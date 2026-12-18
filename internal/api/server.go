// Package api 暴露 HTTP 接口：提交任务、查询、取消、SSE 事件流、健康检查。
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/example/agent-gateway/internal/adapter"
	"github.com/example/agent-gateway/internal/config"
	"github.com/example/agent-gateway/internal/core"
	"github.com/example/agent-gateway/internal/session"
)

type Server struct {
	cfgMu    sync.RWMutex
	cfg      config.Config
	cfgPath  string
	mgr      *core.Manager
	reg      *adapter.Registry
	sessions *session.Store // 会话记录（SQLite）；为 nil 表示未启用持久化
	mux      *http.ServeMux
}

func New(cfg config.Config, mgr *core.Manager, reg *adapter.Registry) *Server {
	s := &Server{cfg: cfg, mgr: mgr, reg: reg, mux: http.NewServeMux()}
	s.routes()
	return s
}

// WithSessions 注入会话存储（SQLite）。
func (s *Server) WithSessions(st *session.Store) *Server {
	s.sessions = st
	return s
}

// WithConfigPath 记录配置文件路径：设置接口要能把改动写回文件。
func (s *Server) WithConfigPath(p string) *Server {
	s.cfgPath = p
	return s
}

// cfgPtr 返回当前配置的副本（并发安全）。
func (s *Server) cfgPtr() config.Config {
	s.cfgMu.RLock()
	defer s.cfgMu.RUnlock()
	return s.cfg
}

func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Gateway-Version", "1")
		if !s.publicPath(r.URL.Path) && !s.authorized(r) {
			writeErr(w, http.StatusUnauthorized, "unauthorized: missing or invalid bearer token")
			return
		}
		s.mux.ServeHTTP(w, r)
	})
}

// publicPath 是不需要鉴权的路径：控制台页面本身 + 存活检查。
// 注意 /v1/* 全部需要鉴权，页面里的 fetch/EventSource 会自带 token。
func (s *Server) publicPath(p string) bool {
	switch {
	case p == "/" || p == "/index.html" || p == "/favicon.ico":
		return true
	case strings.HasPrefix(p, "/ui/"):
		return true
	case p == "/healthz":
		return true
	}
	return false
}

func (s *Server) authorized(r *http.Request) bool {
	cfg := s.cfgPtr()
	if cfg.AuthToken == "" {
		return true // 显式未配置 token：仅建议本地开发
	}
	got := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	got = strings.TrimSpace(got)
	if got == "" {
		got = r.URL.Query().Get("token") // SSE 只能靠 query/header 之一，浏览器 EventSource 用 query
	}
	return subtle.ConstantTimeCompare([]byte(got), []byte(cfg.AuthToken)) == 1
}

func (s *Server) routes() {
	// 内置 Web 控制台（页面本身不含敏感数据，token 由页面在上层交互时输入）
	s.mux.Handle("GET /", UIHandler())
	s.mux.Handle("GET /ui/", http.StripPrefix("/ui/", UIHandler()))
	s.mux.HandleFunc("GET /healthz", s.handleHealth)
	s.mux.HandleFunc("GET /v1/agents", s.handleAgents)
	s.mux.HandleFunc("GET /v1/stats", s.handleStats)
	s.mux.HandleFunc("POST /v1/tasks", s.handleSubmit)
	s.mux.HandleFunc("POST /v1/tasks/sync", s.handleSync) // 一次性问答（等终态）
	s.mux.HandleFunc("GET /v1/tasks", s.handleList)
	s.mux.HandleFunc("GET /v1/tasks/{id}", s.handleGet)
	s.mux.HandleFunc("GET /v1/tasks/{id}/events", s.handleEvents)
	s.mux.HandleFunc("GET /v1/tasks/{id}/stream", s.handleStream)
	s.mux.HandleFunc("POST /v1/tasks/{id}/cancel", s.handleCancel)
	s.routesSessions()

	// 对话（聊天）
	s.mux.HandleFunc("POST /v1/chat", s.handleChat)

	// 设置
	s.mux.HandleFunc("GET /v1/settings", s.handleGetSettings)
	s.mux.HandleFunc("PUT /v1/settings", s.handlePutSettings)

	// 智能体管理
	s.mux.HandleFunc("GET /v1/admin/agents", s.handleListAgents)
	s.mux.HandleFunc("PUT /v1/admin/agents", s.handlePutAgent)
	s.mux.HandleFunc("DELETE /v1/admin/agents/{name}", s.handleDeleteAgent)
	s.mux.HandleFunc("POST /v1/admin/agents/{name}/test", s.handleTestAgent)

	s.routesFiles()
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	cfg := s.cfgPtr()
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "agents": s.reg.Names(), "max_concurrent": cfg.MaxConcurrent, "version": 1})
}

func (s *Server) handleAgents(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"agents": s.reg.Names()})
}

func (s *Server) handleStats(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.mgr.Stats())
}

func (s *Server) handleSubmit(w http.ResponseWriter, r *http.Request) {
	var req submitWithFiles
	if err := decodeBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	var written []core.WriteResult
	var err error
	if len(req.Files) > 0 {
		// 带文件提交：先把客户端选中的文件落到会话目录，agent 就能直接读到
		if req.SessionID == "" {
			writeErr(w, http.StatusBadRequest, "session_id is required when files are sent")
			return
		}
		inputs := make([]core.FileInput, 0, len(req.Files))
		for _, f := range req.Files {
			b, err := decodeOne(f)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err.Error())
				return
			}
			inputs = append(inputs, core.FileInput{Path: f.Path, Content: b})
		}
		written, err = s.mgr.WriteFiles(req.SessionID, inputs)
		if err != nil {
			writeErr(w, statusFor(err), err.Error())
			return
		}
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, http.StatusBadRequest, "prompt is required")
		return
	}
	if len(req.Prompt) > 100_000 {
		writeErr(w, http.StatusRequestEntityTooLarge, "prompt too large")
		return
	}
	task, err := s.mgr.Submit(req.SubmitRequest)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	if len(written) > 0 {
		// 回显：这次带进来的文件都写成了什么状态
		task.InputFiles = written
	}
	w.Header().Set("Location", "/v1/tasks/"+task.ID)
	writeJSON(w, http.StatusAccepted, task)
}

// handleSync 是同步阻塞版本：提交并等终态，返回最终输出。方便脚本/一次性调用。
func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	var req core.SubmitRequest
	if err := decodeBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	task, err := s.mgr.Submit(req)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	final, err := s.mgr.Wait(r.Context(), task.ID)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"task_id": task.ID, "status": "still_running"})
		return
	}
	writeJSON(w, http.StatusOK, final)
}

func (s *Server) handleList(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"tasks": s.mgr.List()})
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	t, err := s.mgr.Get(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, t)
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.mgr.Get(id); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	evs, err := s.mgr.Events(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"task_id": id, "events": evs})
}

// handleStream 是 SSE 流：先回放历史，再推增量，任务结束或客户端断开时收尾。
func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if _, err := s.mgr.Get(id); err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	sub, err := s.mgr.Subscribe(id)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	defer sub.Close()
	ch := sub.C

	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // 让 nginx 不要缓冲
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		case ev, ok := <-ch:
			if !ok {
				// 终态：把最终 task 状态作为一个事件发出去，然后关闭流
				if t, err := s.mgr.Get(id); err == nil {
					b, _ := json.Marshal(map[string]any{"type": "final", "task": t})
					fmt.Fprintf(w, "event: final\ndata: %s\n\n", b)
				}
				fmt.Fprint(w, "event: end\ndata: {}\n\n")
				flusher.Flush()
				return
			}
			b, _ := json.Marshal(ev)
			fmt.Fprintf(w, "data: %s\n\n", b)
			flusher.Flush()
		}
	}
}

func (s *Server) handleCancel(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.mgr.Cancel(id); err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"task_id": id, "status": "canceling"})
}

type errBody struct {
	Error string `json:"error"`
}

func writeErr(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, errBody{Error: msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store") // 设置/任务状态不能被浏览器缓存
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func decodeBody(r *http.Request, v any) error {
	defer r.Body.Close()
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return fmt.Errorf("read body: %w", err)
	}
	if len(body) == 0 {
		return errors.New("empty body")
	}
	if ct := r.Header.Get("Content-Type"); ct != "" && !strings.HasPrefix(ct, "application/json") {
		return fmt.Errorf("unsupported content-type %q, want application/json", ct)
	}
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("invalid json: %w", err)
	}
	return nil
}

func statusFor(err error) int {
	switch {
	case errors.Is(err, core.ErrBadPath), errors.Is(err, core.ErrInvalidSession):
		return http.StatusBadRequest
	case errors.Is(err, core.ErrFileTooBig):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, os.ErrNotExist):
		return http.StatusNotFound
	case errors.Is(err, core.ErrUnknownAgent):
		return http.StatusBadRequest
	case errors.Is(err, core.ErrTaskNotFound):
		return http.StatusNotFound
	case errors.Is(err, core.ErrTaskNotActive):
		return http.StatusConflict
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}
