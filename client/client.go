// Package client 是嵌入业务进程的 SDK，负责“干活”：要任务、执行、发心跳、汇报结果。
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"mini-taskx/api"
)

// Executor 由业务实现。同一个任务可能执行多次，所以 Run 和 Post 必须幂等。
type Executor interface {
	// Name 是执行器名字，创建任务时用它指定由谁执行
	Name() string
	// Run 执行自己的工作，也可以在这里添加子任务
	Run(ctx context.Context, t *Task) error
	// Post 在所有子任务完结后执行，常用于汇总
	Post(ctx context.Context, t *Task, existSubFail bool) error
}

// Task 是交给业务的任务。
type Task struct {
	api.Task
	client *Client
}

// Bind 把任务参数解析到 v。
func (t *Task) Bind(v any) error {
	return json.Unmarshal(t.Params, v)
}

// AddChild 添加子任务。key 在同一个父任务内唯一，重复添加会被忽略。
func (t *Task) AddChild(ctx context.Context, key, executor string, params any) error {
	_, err := t.client.push(ctx, t.ID+"/"+key, t.ID, executor, params)
	return err
}

type Options struct {
	ServerURL string
	Worker    string
	// Concurrency 是这台机器最多同时执行几个任务
	Concurrency  int
	BeatInterval time.Duration
	MaxRetry     int
	RetryDelay   time.Duration
}

type Client struct {
	opt       Options
	executors map[string]Executor
	http      *http.Client
}

// New 相当于 taskxclient.Setup：登记执行器，名字 → 对象。
func New(opt Options, executors ...Executor) *Client {
	c := &Client{
		opt:       opt,
		executors: make(map[string]Executor),
		http:      &http.Client{Timeout: 10 * time.Second},
	}
	for _, e := range executors {
		c.executors[e.Name()] = e
	}
	return c
}

// Push 创建一个根任务。
func (c *Client) Push(ctx context.Context, executor string, params any) (string, error) {
	return c.push(ctx, "", "", executor, params)
}

// Tree 查询任务树。
func (c *Client) Tree(ctx context.Context, id string) (api.TreeNode, error) {
	var resp api.TreeNode
	err := c.call(ctx, "/tree", api.TreeReq{ID: id}, &resp)
	return resp, err
}

// Start 循环要任务，直到 ctx 结束，并等待手上的任务做完。
func (c *Client) Start(ctx context.Context) {
	names := make([]string, 0, len(c.executors))
	for name := range c.executors {
		names = append(names, name)
	}

	// slots 是并发名额：放进去表示占用，取出来表示归还
	slots := make(chan struct{}, c.opt.Concurrency)
	var running sync.WaitGroup
	defer running.Wait()

	for ctx.Err() == nil {
		// 先占一个名额，全满时会在这里等待
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			return
		}
		// 只有本循环会占名额，所以剩余空位只会变多，不会变少
		free := cap(slots) - len(slots) + 1

		var resp api.PollResp
		err := c.call(ctx, "/poll", api.PollReq{Worker: c.opt.Worker, Executors: names, Size: free}, &resp)
		// 归还试探用的名额，下面按实际领到的数量重新占用
		<-slots
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("[%s] 要任务失败：%v", c.opt.Worker, err)
				sleep(ctx, time.Second)
			}
			continue
		}
		for _, t := range resp.Tasks {
			slots <- struct{}{}
			running.Add(1)
			go func() {
				defer running.Done()
				defer func() { <-slots }()
				// 停机时不打断手上的任务
				c.dispatch(context.WithoutCancel(ctx), t)
			}()
		}
	}
}

// dispatch 执行一个任务：开心跳 → 执行业务 → 汇报结果 → 停心跳。
func (c *Client) dispatch(ctx context.Context, t api.Task) {
	beatCtx, stopBeat := context.WithCancel(ctx)
	defer stopBeat()
	go c.beat(beatCtx, t)

	err := c.execute(ctx, t)
	req := api.FeedbackReq{
		ID:           t.ID,
		Attempt:      t.Attempt,
		Success:      err == nil,
		MaxRetry:     c.opt.MaxRetry,
		RetryDelayMs: c.opt.RetryDelay.Milliseconds(),
	}
	if err != nil {
		req.Message = err.Error()
	}

	// 网络抖动时多试几次；仍然失败就放弃，由服务端的心跳超时兜底
	for i := 0; i < 3; i++ {
		err = c.call(ctx, "/feedback", req, nil)
		var rejected *rejectedError
		if err == nil || errors.As(err, &rejected) {
			break
		}
		sleep(ctx, time.Second)
	}
	if err != nil {
		log.Printf("[%s] 汇报 %s 失败：%v", c.opt.Worker, t.ID, err)
	}
}

// execute 按名字找到业务对象，直接调用它的方法，不经过网络。
func (c *Client) execute(ctx context.Context, t api.Task) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	executor, ok := c.executors[t.Executor]
	if !ok {
		return fmt.Errorf("没有登记执行器 %s", t.Executor)
	}
	task := &Task{Task: t, client: c}
	if t.Step == api.StepPost {
		return executor.Post(ctx, task, t.ExistSubFail)
	}
	return executor.Run(ctx, task)
}

// beat 定时告诉服务端“我还活着”。进程宕机后，这里自然就停了。
func (c *Client) beat(ctx context.Context, t api.Task) {
	ticker := time.NewTicker(c.opt.BeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			err := c.call(ctx, "/beat", api.BeatReq{ID: t.ID, Attempt: t.Attempt}, nil)
			if err != nil && ctx.Err() == nil {
				log.Printf("[%s] %s 心跳失败：%v", c.opt.Worker, t.ID, err)
			}
		}
	}
}

func (c *Client) push(ctx context.Context, id, parentID, executor string, params any) (string, error) {
	raw, err := json.Marshal(params)
	if err != nil {
		return "", err
	}
	var resp api.PushResp
	err = c.call(ctx, "/push", api.PushReq{ID: id, ParentID: parentID, Executor: executor, Params: raw}, &resp)
	return resp.ID, err
}

// rejectedError 表示服务端明确拒绝，重试没有意义。
type rejectedError struct{ message string }

func (e *rejectedError) Error() string { return e.message }

func (c *Client) call(ctx context.Context, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.opt.ServerURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	httpResp, err := c.http.Do(httpReq)
	if err != nil {
		return err
	}
	defer httpResp.Body.Close()
	data, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return err
	}
	if httpResp.StatusCode == http.StatusConflict {
		return &rejectedError{message: strings.TrimSpace(string(data))}
	}
	if httpResp.StatusCode != http.StatusOK {
		return fmt.Errorf("服务端返回 %d：%s", httpResp.StatusCode, data)
	}
	if resp == nil {
		return nil
	}
	return json.Unmarshal(data, resp)
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
