package api

import (
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/example/agent-gateway/internal/session"
)

// 会话记录接口（数据来自 SQLite）：
//   GET    /v1/sessions              列出会话（按最近更新倒序）
//   GET    /v1/sessions/{sid}        一个会话 + 全部消息
//   PUT    /v1/sessions/{sid}        改标题
//   DELETE /v1/sessions/{sid}        删会话（级联删消息）
//   POST   /v1/sessions/{sid}/messages  手动追加一条消息（一般由 /v1/chat 自动写）
//
// 注意：/v1/sessions/{sid}/files* 是文件通道，与这里不冲突（Go 1.22 mux 按最具体模式匹配）。

func (s *Server) routesSessions() {
	s.mux.HandleFunc("GET /v1/sessions", s.handleListSessions)
	s.mux.HandleFunc("GET /v1/sessions/{sid}", s.handleGetSession)
	s.mux.HandleFunc("PUT /v1/sessions/{sid}", s.handleRenameSession)
	s.mux.HandleFunc("DELETE /v1/sessions/{sid}", s.handleDeleteSession)
	s.mux.HandleFunc("POST /v1/sessions/{sid}/messages", s.handleAppendMessage)
}

func (s *Server) handleListSessions(w http.ResponseWriter, r *http.Request) {
	if s.sessions == nil {
		writeJSON(w, http.StatusOK, map[string]any{"sessions": []session.Session{}, "persistence": false})
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	list, err := s.sessions.ListSessions(limit)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": list, "persistence": true})
}

func (s *Server) handleGetSession(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if !validSessionID(sid) {
		writeErr(w, http.StatusBadRequest, "invalid session id")
		return
	}
	if s.sessions == nil {
		writeErr(w, http.StatusNotImplemented, "session persistence is disabled (no -db)")
		return
	}
	sess, msgs, err := s.sessions.GetSession(sid)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	if sess == nil {
		writeErr(w, http.StatusNotFound, "session not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session": sess, "messages": msgs})
}

func (s *Server) handleRenameSession(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if !validSessionID(sid) {
		writeErr(w, http.StatusBadRequest, "invalid session id")
		return
	}
	if s.sessions == nil {
		writeErr(w, http.StatusNotImplemented, "session persistence is disabled (no -db)")
		return
	}
	var body struct {
		Title string `json:"title"`
	}
	if err := decodeBody(r, &body); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if strings.TrimSpace(body.Title) == "" {
		writeErr(w, http.StatusBadRequest, "title is required")
		return
	}
	if err := s.sessions.RenameSession(sid, body.Title); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeErr(w, http.StatusNotFound, "session not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	sess, _, _ := s.sessions.GetSession(sid)
	writeJSON(w, http.StatusOK, map[string]any{"session": sess})
}

func (s *Server) handleDeleteSession(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if !validSessionID(sid) {
		writeErr(w, http.StatusBadRequest, "invalid session id")
		return
	}
	if s.sessions == nil {
		writeErr(w, http.StatusNotImplemented, "session persistence is disabled (no -db)")
		return
	}
	if err := s.sessions.DeleteSession(sid); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeErr(w, http.StatusNotFound, "session not found")
			return
		}
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	// 顺带把会话工作目录里的文件也删掉，避免孤儿文件
	s.mgr.PurgeSessionFiles(sid)
	writeJSON(w, http.StatusOK, map[string]any{"deleted": sid})
}

func (s *Server) handleAppendMessage(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	if !validSessionID(sid) {
		writeErr(w, http.StatusBadRequest, "invalid session id")
		return
	}
	if s.sessions == nil {
		writeErr(w, http.StatusNotImplemented, "session persistence is disabled (no -db)")
		return
	}
	var m session.Message
	if err := decodeBody(r, &m); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if m.Role == "" {
		m.Role = "user"
	}
	if err := s.sessions.EnsureSession(sid, "", ""); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	seq, err := s.sessions.AppendMessage(sid, m)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"session_id": sid, "seq": seq})
}

// validSessionID 与 core 层的校验规则一致：只允许字母数字、下划线、连字符。
func validSessionID(id string) bool {
	if len(id) == 0 || len(id) > 64 {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '_', r == '-':
		default:
			return false
		}
	}
	return true
}
