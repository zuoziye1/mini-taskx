package server

import (
	"testing"
	"time"

	"mini-taskx/api"
)

func poll(s *Server, size int) []api.Task {
	return s.Poll(api.PollReq{Worker: "w", Executors: []string{"e"}, Size: size}).Tasks
}

func push(t *testing.T, s *Server, id, parent string) {
	t.Helper()
	if _, err := s.Push(api.PushReq{ID: id, ParentID: parent, Executor: "e"}); err != nil {
		t.Fatal(err)
	}
}

func feedback(t *testing.T, s *Server, task api.Task, success bool, maxRetry int) {
	t.Helper()
	if err := s.Feedback(api.FeedbackReq{ID: task.ID, Attempt: task.Attempt, Success: success, MaxRetry: maxRetry}); err != nil {
		t.Fatal(err)
	}
}

// one 要求此刻恰好能领到一个指定的任务。
func one(t *testing.T, s *Server, id string, step api.Step) api.Task {
	t.Helper()
	tasks := poll(s, 10)
	if len(tasks) != 1 || tasks[0].ID != id || tasks[0].Step != step {
		t.Fatalf("期望只领到 %s.%s，实际 %+v", id, step, tasks)
	}
	return tasks[0]
}

func TestParentChildOrder(t *testing.T) {
	s := New(time.Hour)
	push(t, s, "p", "")
	parent := one(t, s, "p", api.StepRun)
	push(t, s, "c1", "p")
	push(t, s, "c2", "p")
	// 重复添加会被忽略
	push(t, s, "c2", "p")
	if got := poll(s, 10); len(got) != 0 {
		t.Fatalf("父任务 Run 未完成，不应放行子任务：%+v", got)
	}

	feedback(t, s, parent, true, 0)
	children := poll(s, 10)
	if len(children) != 2 {
		t.Fatalf("两个子任务应同时可领，实际 %+v", children)
	}
	feedback(t, s, children[0], true, 0)
	one(t, s, "c1", api.StepPost)
	if err := s.Feedback(api.FeedbackReq{ID: "c1", Attempt: 2, Success: true}); err != nil {
		t.Fatal(err)
	}
	if got := poll(s, 10); len(got) != 0 {
		t.Fatalf("还有子任务未完结，不应执行父任务 Post：%+v", got)
	}

	// c2 最终失败，父任务的 Post 仍会执行，并得知有子任务失败
	feedback(t, s, children[1], false, 0)
	post := one(t, s, "p", api.StepPost)
	if !post.ExistSubFail {
		t.Fatal("应告知父任务有子任务失败")
	}
	feedback(t, s, post, true, 0)
	if tree, _ := s.Tree("p"); tree.Status != api.Success {
		t.Fatalf("父任务应成功，实际 %s", tree.Status)
	}
}

func TestRetryThenFail(t *testing.T) {
	s := New(time.Hour)
	push(t, s, "a", "")
	feedback(t, s, one(t, s, "a", api.StepRun), false, 1)
	s.Scan()
	feedback(t, s, one(t, s, "a", api.StepRun), false, 1)
	if tree, _ := s.Tree("a"); tree.Status != api.Fail {
		t.Fatalf("重试用完应失败，实际 %s", tree.Status)
	}
}

func TestBeatTimeoutRejectsOldWorker(t *testing.T) {
	s := New(time.Minute)
	push(t, s, "a", "")
	old := one(t, s, "a", api.StepRun)
	s.Scan()
	if got := poll(s, 10); len(got) != 0 {
		t.Fatalf("心跳未超时，不应重新派发：%+v", got)
	}

	s.nodes["a"].lastBeat = time.Now().Add(-2 * time.Minute)
	s.Scan()
	current := one(t, s, "a", api.StepRun)
	if err := s.Feedback(api.FeedbackReq{ID: "a", Attempt: old.Attempt, Success: true}); err == nil {
		t.Fatal("旧机器的反馈应被拒绝")
	}
	feedback(t, s, current, true, 0)
}
