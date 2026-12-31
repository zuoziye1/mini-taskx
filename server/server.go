// Package server 负责“记账和排活”：存状态、排队、控制父子顺序、重试、兜底扫描。
// 它不认识任何业务代码，只认识执行器的名字。
package server

import (
	"errors"
	"fmt"
	"log"
	"slices"
	"sync"
	"time"

	"mini-taskx/api"
)

// node 相当于真实 taskx 里 taskx_node 表的一行。
type node struct {
	api.Task
	status    api.Status
	worker    string
	lastBeat  time.Time
	nextRetry time.Time
}

type Server struct {
	mu sync.Mutex
	// nodes 代替数据库，保存全部状态
	nodes map[string]*node
	// order 记录创建顺序，让遍历结果稳定
	order []string
	// queue 代替 Redis，只存放可以执行的任务编号
	queue []string
	seq   int
	// beatTimeout 是多久没心跳就认为机器宕机
	beatTimeout time.Duration
}

func New(beatTimeout time.Duration) *Server {
	return &Server{nodes: make(map[string]*node), beatTimeout: beatTimeout}
}

// Push 创建任务：先记账，再尝试入队。
func (s *Server) Push(req api.PushReq) (api.PushResp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if req.Executor == "" {
		return api.PushResp{}, errors.New("executor 不能为空")
	}
	// 相同编号只创建一次：父任务的 Run 重跑时，不会重复创建子任务
	if _, exists := s.nodes[req.ID]; exists {
		return api.PushResp{ID: req.ID}, nil
	}
	if req.ParentID != "" {
		parent := s.nodes[req.ParentID]
		if parent == nil || parent.status != api.InProcess || parent.Step != api.StepRun {
			return api.PushResp{}, errors.New("只能在父任务的 Run 执行期间添加子任务")
		}
	}
	if req.ID == "" {
		s.seq++
		req.ID = fmt.Sprintf("task-%d", s.seq)
	}

	n := &node{
		Task: api.Task{
			ID:       req.ID,
			ParentID: req.ParentID,
			Executor: req.Executor,
			Params:   req.Params,
			Step:     api.StepRun,
		},
		status: api.Init,
	}
	s.nodes[n.ID] = n
	s.order = append(s.order, n.ID)
	log.Printf("[服务端] 创建 %s，状态 init", n.ID)

	s.enqueue(n, api.StepRun, "可以执行")
	return api.PushResp{ID: n.ID}, nil
}

// Poll 把任务交给来要活的机器。没有“分配”，谁先来谁拿走。
func (s *Server) Poll(req api.PollReq) api.PollResp {
	s.mu.Lock()
	defer s.mu.Unlock()

	var tasks []api.Task
	var rest []string
	for _, id := range s.queue {
		n := s.nodes[id]
		if len(tasks) >= req.Size || !slices.Contains(req.Executors, n.Executor) {
			rest = append(rest, id)
			continue
		}
		if !s.swap(n, api.Ready, api.InProcess, n.Step, req.Worker+" 领取") {
			continue
		}
		n.Attempt++
		n.worker = req.Worker
		n.lastBeat = time.Now()
		n.ExistSubFail = n.Step == api.StepPost && s.existSubFail(n)
		tasks = append(tasks, n.Task)
	}
	s.queue = rest
	return api.PollResp{Tasks: tasks}
}

// Beat 刷新最后心跳时间。
func (s *Server) Beat(req api.BeatReq) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, err := s.leased(req.ID, req.Attempt)
	if err != nil {
		return err
	}
	n.lastBeat = time.Now()
	return nil
}

// Feedback 是调度的核心：根据执行结果，决定下一步谁该入队。
func (s *Server) Feedback(req api.FeedbackReq) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	n, err := s.leased(req.ID, req.Attempt)
	if err != nil {
		return err
	}
	switch {
	case !req.Success:
		s.nack(n, req)
	case n.Step == api.StepRun:
		s.ackRun(n)
	default:
		s.finish(n, api.Success, "Post 成功")
	}
	return nil
}

// ackRun 处理 Run 成功：有子任务就放行子任务，没有就准备执行自己的 Post。
func (s *Server) ackRun(n *node) {
	n.Retry = 0
	children := s.children(n.ID)
	if len(children) == 0 {
		s.enqueue(n, api.StepPost, "Run 成功，没有子任务")
		return
	}
	s.swap(n, api.InProcess, api.WaitSignal, api.StepRun, "Run 成功，等待子任务")
	for _, child := range children {
		s.enqueue(child, api.StepRun, "父任务 Run 已完成，放行")
	}
}

// nack 处理执行失败：还有次数就等待重试，否则最终失败。
func (s *Server) nack(n *node, req api.FeedbackReq) {
	if n.Retry < req.MaxRetry {
		n.Retry++
		delay := time.Duration(req.RetryDelayMs) * time.Millisecond
		n.nextRetry = time.Now().Add(delay)
		s.swap(n, api.InProcess, api.FailRetry, n.Step, fmt.Sprintf("%s，%v 后第 %d 次重试", req.Message, delay, n.Retry))
		return
	}
	// Run 最终失败时，已创建但没放行的子任务不会再执行，一并标记失败
	if n.Step == api.StepRun {
		for _, child := range s.children(n.ID) {
			s.swap(child, api.Init, api.Fail, child.Step, "父任务失败")
		}
	}
	s.finish(n, api.Fail, req.Message+"，重试次数用完")
}

// finish 把任务改成终态，并通知父任务。
func (s *Server) finish(n *node, status api.Status, reason string) {
	s.swap(n, api.InProcess, status, n.Step, reason)
	if parent := s.nodes[n.ParentID]; parent != nil && parent.status == api.WaitSignal {
		s.enqueue(parent, api.StepPost, "子任务全部完结")
	}
}

// enqueue 检查父子依赖，通过后改成 ready 并放进队列。
func (s *Server) enqueue(n *node, step api.Step, reason string) {
	if step == api.StepRun && !s.runLatch(n) {
		return
	}
	if step == api.StepPost && !s.postLatch(n) {
		return
	}
	if s.swap(n, n.status, api.Ready, step, reason) {
		s.queue = append(s.queue, n.ID)
	}
}

// runLatch：父任务的 Run 完成了吗？
func (s *Server) runLatch(n *node) bool {
	parent := s.nodes[n.ParentID]
	return parent == nil || parent.status == api.WaitSignal
}

// postLatch：子任务都完结了吗？
func (s *Server) postLatch(n *node) bool {
	for _, child := range s.children(n.ID) {
		if child.status != api.Success && child.status != api.Fail {
			return false
		}
	}
	return true
}

// Scan 兜底：找出心跳超时和到了重试时间的任务，重新入队。
func (s *Server) Scan() {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := time.Now()
	for _, id := range s.order {
		n := s.nodes[id]
		switch {
		case n.status == api.InProcess && now.Sub(n.lastBeat) > s.beatTimeout:
			s.enqueue(n, n.Step, n.worker+" 心跳超时，重新入队")
		case n.status == api.FailRetry && !now.Before(n.nextRetry):
			s.enqueue(n, n.Step, "到了重试时间")
		}
	}
}

// swap 是唯一修改状态的地方，等价于：
//
//	UPDATE node SET status = to WHERE id = ? AND status = from
//
// 本示例有全局锁，不会真的冲突；换成数据库和多实例后，就靠这个条件保证只有一方成功。
func (s *Server) swap(n *node, from, to api.Status, step api.Step, reason string) bool {
	if n.status != from {
		return false
	}
	log.Printf("[服务端] %s：%s.%s → %s.%s（%s）", n.ID, n.Step, from, step, to, reason)
	n.status = to
	n.Step = step
	return true
}

// leased 检查这次领取是否仍然有效。任务被重新派发后，旧机器的心跳和反馈会被拒绝。
func (s *Server) leased(id string, attempt int) (*node, error) {
	n := s.nodes[id]
	if n == nil {
		return nil, errors.New("任务不存在")
	}
	if n.status != api.InProcess || n.Attempt != attempt {
		return nil, errors.New("任务已不属于这次领取")
	}
	return n, nil
}

func (s *Server) children(id string) []*node {
	var res []*node
	for _, childID := range s.order {
		if n := s.nodes[childID]; n.ParentID == id {
			res = append(res, n)
		}
	}
	return res
}

func (s *Server) existSubFail(n *node) bool {
	return slices.ContainsFunc(s.children(n.ID), func(child *node) bool {
		return child.status == api.Fail
	})
}

// Tree 返回任务树的当前状态。
func (s *Server) Tree(id string) (api.TreeNode, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := s.nodes[id]
	if n == nil {
		return api.TreeNode{}, errors.New("任务不存在")
	}
	return s.tree(n), nil
}

func (s *Server) tree(n *node) api.TreeNode {
	res := api.TreeNode{
		ID:       n.ID,
		Executor: n.Executor,
		Step:     n.Step,
		Status:   n.status,
		Worker:   n.worker,
		Attempt:  n.Attempt,
	}
	for _, child := range s.children(n.ID) {
		res.Children = append(res.Children, s.tree(child))
	}
	return res
}
