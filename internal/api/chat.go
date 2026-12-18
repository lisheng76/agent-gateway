package api

import (
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/example/agent-gateway/internal/core"
	"github.com/example/agent-gateway/internal/session"
)

// POST /v1/chat —— 面向「跟智能体对话」的便捷接口。
//
// 与 /v1/tasks 的区别：
//   - 语义上是一次对话：默认复用同一个 session_id（多轮上下文靠 continue_args 续接）
//   - 可选带上 files（客户端选中的文件），等价于先上传再提问
//   - stream=true 时返回 SSE，事件格式与 /v1/tasks/{id}/stream 一致
//   - 返回里带上 response（净结果）与 changed_files（agent 改了哪些文件）

type chatReq struct {
	Agent          string     `json:"agent"`
	Prompt         string     `json:"prompt"`
	SessionID      string     `json:"session_id"`
	TimeoutSeconds int        `json:"timeout_seconds"`
	Files          []fileWire `json:"files"`
	Stream         bool       `json:"stream"`
}

type chatResp struct {
	SessionID    string    `json:"session_id"`
	TaskID       string    `json:"task_id"`
	Agent        string    `json:"agent"`
	Status       string    `json:"status"`
	Response     string    `json:"response"`
	Output       string    `json:"output,omitempty"`
	ChangedFiles []string  `json:"changed_files,omitempty"`
	Error        string    `json:"error,omitempty"`
	Events       []any     `json:"events,omitempty"`
	ElapsedMS    int64     `json:"elapsed_ms"`
	FinishedAt   time.Time `json:"finished_at,omitempty"`
}

func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	var req chatReq
	if err := decodeBody(r, &req); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeErr(w, http.StatusBadRequest, "prompt is required")
		return
	}
	if req.SessionID == "" {
		req.SessionID = "sess_" + randomHex(8)
	}

	// 带文件：先落到会话目录（agent 才能读到客户端选中的文件）
	if len(req.Files) > 0 {
		inputs := make([]core.FileInput, 0, len(req.Files))
		for _, f := range req.Files {
			b, err := decodeOne(f)
			if err != nil {
				writeErr(w, http.StatusBadRequest, err.Error())
				return
			}
			inputs = append(inputs, core.FileInput{Path: f.Path, Content: b})
		}
		if _, err := s.mgr.WriteFiles(req.SessionID, inputs); err != nil {
			writeErr(w, statusFor(err), err.Error())
			return
		}
	}

	// 会话记录落库（SQLite）：先建会话 + 写入用户这条消息
	if s.sessions != nil {
		if err := s.sessions.EnsureSession(req.SessionID, req.Agent, req.Prompt); err != nil {
			writeErr(w, http.StatusInternalServerError, "persist session: "+err.Error())
			return
		}
		if _, err := s.sessions.AppendMessage(req.SessionID, session.Message{
			Role: "user", Text: req.Prompt, ChangedFiles: filePaths(req.Files),
		}); err != nil {
			writeErr(w, http.StatusInternalServerError, "persist message: "+err.Error())
			return
		}
	}

	task, err := s.mgr.Submit(core.SubmitRequest{
		Agent: req.Agent, Prompt: req.Prompt, SessionID: req.SessionID,
		TimeoutSeconds: req.TimeoutSeconds,
	})
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}

	if req.Stream {
		s.streamChat(w, r, task.ID, task.SessionID)
		return
	}

	final, err := s.mgr.Wait(r.Context(), task.ID)
	if err != nil {
		writeJSON(w, http.StatusOK, chatResp{SessionID: task.SessionID, TaskID: task.ID, Agent: task.Agent, Status: "running"})
		return
	}
	s.persistAgentReply(final)
	writeJSON(w, http.StatusOK, chatResp{
		SessionID:    final.SessionID,
		TaskID:       final.ID,
		Agent:        final.Agent,
		Status:       string(final.Status),
		Response:     final.Response,
		Output:       final.Output,
		ChangedFiles: final.ChangedFiles,
		Error:        final.Error,
		ElapsedMS:    elapsedMS(final),
	})
}

// streamChat 把任务事件以 SSE 形式推给调用方（复用 Manager.Subscribe）。
func (s *Server) streamChat(w http.ResponseWriter, r *http.Request, taskID, sessionID string) {
	sub, err := s.mgr.Subscribe(taskID)
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	defer sub.Close()
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}
	h := w.Header()
	h.Set("Content-Type", "text/event-stream; charset=utf-8")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no")
	h.Set("X-Gateway-Session", sessionID)
	h.Set("X-Gateway-Task", taskID) // 客户端据此取消任务
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	hb := time.NewTicker(15 * time.Second)
	defer hb.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-hb.C:
			fmt.Fprint(w, ": ping\n\n")
			flusher.Flush()
		case ev, ok := <-sub.C:
			if !ok {
				if t, err := s.mgr.Get(taskID); err == nil {
					s.persistAgentReply(t)
					b, _ := json.Marshal(chatResp{
						SessionID: t.SessionID, TaskID: t.ID, Agent: t.Agent, Status: string(t.Status),
						Response: t.Response, Output: t.Output, ChangedFiles: t.ChangedFiles,
						Error: t.Error, ElapsedMS: elapsedMS(t),
					})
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

// persistAgentReply 把 agent 的最终回复写进 SQLite（对话记录）。
// 文本取 response（净结果），没有则用 output；同时记录改了哪些文件与状态。
func (s *Server) persistAgentReply(t *core.Task) {
	if s.sessions == nil || t == nil {
		return
	}
	text := t.Response
	if strings.TrimSpace(text) == "" {
		text = strings.TrimSpace(t.Output)
	}
	meta := string(t.Status)
	if t.Error != "" {
		meta += " · " + t.Error
	}
	if t.StartedAt != nil && t.FinishedAt != nil {
		meta += " · " + strconv.FormatInt(t.FinishedAt.Sub(*t.StartedAt).Milliseconds(), 10) + "ms"
	}
	if _, err := s.sessions.AppendMessage(t.SessionID, session.Message{
		Role: "agent", Text: text, Meta: meta, TaskID: t.ID, ChangedFiles: t.ChangedFiles,
	}); err != nil {
		// 落库失败不应该影响已经返回给客户端的结果，只记日志
		log.Printf("session persist failed (task %s): %v", t.ID, err)
	}
}

// filePaths 取上传文件里的路径列表（存进用户消息的 changed_files 用途：记录这条消息带了哪些文件）。
func filePaths(files []fileWire) []string {
	if len(files) == 0 {
		return nil
	}
	out := make([]string, 0, len(files))
	for _, f := range files {
		out = append(out, f.Path)
	}
	return out
}
