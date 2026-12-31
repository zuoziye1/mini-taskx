// Package api 是服务端和客户端之间的协议，相当于真实 taskx 里的 proto 定义。
package api

import "encoding/json"

type Status string

type Step string

const (
	// Init 已存储，还不能执行
	Init Status = "init"
	// Ready 已入队，等待被领取
	Ready Status = "ready"
	// InProcess 已被某台机器领走
	InProcess Status = "in_process"
	// WaitSignal 自己的 Run 已完成，正在等子任务
	WaitSignal Status = "wait_signal"
	// FailRetry 执行失败，等待重试
	FailRetry Status = "fail_retry"
	// Success 成功（终态）
	Success Status = "success"
	// Fail 最终失败（终态）
	Fail Status = "fail"

	StepRun  Step = "run"
	StepPost Step = "post"
)

// Task 是客户端领到的任务。
type Task struct {
	ID       string          `json:"id"`
	ParentID string          `json:"parentId"`
	Executor string          `json:"executor"`
	Params   json.RawMessage `json:"params"`
	Step     Step            `json:"step"`
	// Attempt 是第几次被领取，用来识别“过期”的心跳和反馈
	Attempt int `json:"attempt"`
	// Retry 是当前步骤已经重试的次数
	Retry int `json:"retry"`
	// ExistSubFail 只在 Post 时有意义：是否有子任务最终失败
	ExistSubFail bool `json:"existSubFail"`
}

type PushReq struct {
	// ID 可以不传；传了就用于去重，重复创建会被忽略
	ID       string          `json:"id"`
	ParentID string          `json:"parentId"`
	Executor string          `json:"executor"`
	Params   json.RawMessage `json:"params"`
}

type PushResp struct {
	ID string `json:"id"`
}

type PollReq struct {
	Worker string `json:"worker"`
	// Executors 是这台机器会干的活
	Executors []string `json:"executors"`
	// Size 是这台机器还能同时干几个
	Size int `json:"size"`
}

type PollResp struct {
	Tasks []Task `json:"tasks"`
}

type BeatReq struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
}

type FeedbackReq struct {
	ID      string `json:"id"`
	Attempt int    `json:"attempt"`
	Success bool   `json:"success"`
	Message string `json:"message"`
	// MaxRetry、RetryDelayMs 由客户端决定，服务端照着执行
	MaxRetry     int   `json:"maxRetry"`
	RetryDelayMs int64 `json:"retryDelayMs"`
}

type TreeReq struct {
	ID string `json:"id"`
}

// TreeNode 用于展示任务的当前状态。
type TreeNode struct {
	ID       string     `json:"id"`
	Executor string     `json:"executor"`
	Step     Step       `json:"step"`
	Status   Status     `json:"status"`
	Worker   string     `json:"worker"`
	Attempt  int        `json:"attempt"`
	Children []TreeNode `json:"children"`
}

type Empty struct{}
