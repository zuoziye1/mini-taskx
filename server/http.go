package server

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"mini-taskx/api"
)

const (
	// longPollTimeout 是没有任务时，一次请求最多等多久
	longPollTimeout = 5 * time.Second
	// longPollInterval 是等待期间多久检查一次队列
	longPollInterval = 100 * time.Millisecond
)

// Handler 对外提供接口。真实 taskx 用 gRPC，这里用 HTTP + JSON，方便调试。
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /push", handle(func(_ context.Context, req api.PushReq) (api.PushResp, error) {
		return s.Push(req)
	}))
	mux.HandleFunc("POST /poll", handle(s.longPoll))
	mux.HandleFunc("POST /beat", handle(func(_ context.Context, req api.BeatReq) (api.Empty, error) {
		return api.Empty{}, s.Beat(req)
	}))
	mux.HandleFunc("POST /feedback", handle(func(_ context.Context, req api.FeedbackReq) (api.Empty, error) {
		return api.Empty{}, s.Feedback(req)
	}))
	mux.HandleFunc("POST /tree", handle(func(_ context.Context, req api.TreeReq) (api.TreeNode, error) {
		return s.Tree(req.ID)
	}))
	return mux
}

// longPoll 长轮询：有任务立刻返回，没有就等一会儿，避免客户端空转。
func (s *Server) longPoll(ctx context.Context, req api.PollReq) (api.PollResp, error) {
	ctx, cancel := context.WithTimeout(ctx, longPollTimeout)
	defer cancel()
	ticker := time.NewTicker(longPollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return api.PollResp{}, nil
		}
		if resp := s.Poll(req); len(resp.Tasks) > 0 {
			return resp, nil
		}
		select {
		case <-ctx.Done():
		case <-ticker.C:
		}
	}
}

// RunScanner 定时执行兜底扫描，直到 ctx 结束。
func (s *Server) RunScanner(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.Scan()
		}
	}
}

func handle[Req, Resp any](fn func(context.Context, Req) (Resp, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req Req
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		resp, err := fn(r.Context(), req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}
}
