package api

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/example/agent-gateway/internal/core"
)

// 会话文件通道：
//   GET  /v1/sessions/{sid}/files           列出会话目录里的文件
//   POST /v1/sessions/{sid}/files           上传/写入文件（JSON + base64，原子写）
//   GET  /v1/sessions/{sid}/files/{path...} 下载单个文件
//   GET  /v1/tasks/{id}/files               该任务所在会话的文件
//   GET  /v1/tasks/{id}/files/{path...}     下载
//
// 另外 POST /v1/tasks 支持在提交时带上 files（"带文件 + prompt" 一次完成），
// 任务终态会在 Task.ChangedFiles 里回传「agent 改了哪些文件」。

func (s *Server) routesFiles() {
	s.mux.HandleFunc("GET /v1/sessions/{sid}/files", s.handleListFiles)
	s.mux.HandleFunc("POST /v1/sessions/{sid}/files", s.handlePutFiles)
	s.mux.HandleFunc("GET /v1/sessions/{sid}/files/{path...}", s.handleGetFile)
	s.mux.HandleFunc("GET /v1/tasks/{id}/files", s.handleTaskFiles)
	s.mux.HandleFunc("GET /v1/tasks/{id}/files/{path...}", s.handleTaskGetFile)
}

type fileWire struct {
	Path     string `json:"path"`
	Content  string `json:"content"`            // base64
	Encoding string `json:"encoding,omitempty"` // "base64"(默认) | "utf8"
}

type putFilesReq struct {
	Files []fileWire `json:"files"`
}

type putFilesResp struct {
	SessionID string             `json:"session_id"`
	Results   []core.WriteResult `json:"results"`
	Files     []core.FileEntry   `json:"files"`
}

func (s *Server) handleListFiles(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	files, err := s.mgr.Files(sid)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"session_id": sid, "files": files})
}

func (s *Server) handlePutFiles(w http.ResponseWriter, r *http.Request) {
	sid := r.PathValue("sid")
	inputs, err := decodeFilePayload(r)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	results, err := s.mgr.WriteFiles(sid, inputs)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	files, _ := s.mgr.Files(sid)
	writeJSON(w, http.StatusOK, putFilesResp{SessionID: sid, Results: results, Files: files})
}

// decodeFilePayload 支持两种上传形式：
//  1. JSON: {"files":[{"path":"a.txt","content":"<base64>"}]}  （encoding 可为 utf8）
//  2. 原始流: PUT/POST body 直接是文件内容，路径放 ?path=x.txt
func decodeFilePayload(r *http.Request) ([]core.FileInput, error) {
	ct := r.Header.Get("Content-Type")
	if !strings.HasPrefix(ct, "application/json") {
		rel := r.URL.Query().Get("path")
		if rel == "" {
			return nil, fmt.Errorf("%w: ?path= required for raw upload", core.ErrBadPath)
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, core.MaxFileBytes+1))
		if err != nil {
			return nil, err
		}
		defer r.Body.Close()
		if len(body) > core.MaxFileBytes {
			return nil, fmt.Errorf("%w: exceeds %d bytes", core.ErrFileTooBig, core.MaxFileBytes)
		}
		return []core.FileInput{{Path: rel, Content: body}}, nil
	}

	var req putFilesReq
	dec := json.NewDecoder(io.LimitReader(r.Body, core.MaxFileBytes*3))
	if err := dec.Decode(&req); err != nil {
		return nil, fmt.Errorf("invalid json: %w", err)
	}
	defer r.Body.Close()
	if len(req.Files) == 0 {
		return nil, fmt.Errorf("%w: files is empty", core.ErrBadPath)
	}
	out := make([]core.FileInput, 0, len(req.Files))
	for _, f := range req.Files {
		var content []byte
		switch strings.ToLower(f.Encoding) {
		case "", "base64":
			b, err := base64.StdEncoding.DecodeString(f.Content)
			if err != nil {
				return nil, fmt.Errorf("file %q: content must be base64 (or set encoding=utf8): %w", f.Path, err)
			}
			content = b
		case "utf8", "text":
			content = []byte(f.Content)
		default:
			return nil, fmt.Errorf("file %q: unknown encoding %q", f.Path, f.Encoding)
		}
		out = append(out, core.FileInput{Path: f.Path, Content: content})
	}
	return out, nil
}

func (s *Server) handleGetFile(w http.ResponseWriter, r *http.Request) {
	s.serveFile(w, r, r.PathValue("sid"), r.PathValue("path"))
}

func (s *Server) handleTaskFiles(w http.ResponseWriter, r *http.Request) {
	t, err := s.mgr.Get(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	files, err := s.mgr.Files(t.SessionID)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"task_id": t.ID, "session_id": t.SessionID,
		"response": t.Response, "changed_files": t.ChangedFiles, "files": files,
	})
}

func (s *Server) handleTaskGetFile(w http.ResponseWriter, r *http.Request) {
	t, err := s.mgr.Get(r.PathValue("id"))
	if err != nil {
		writeErr(w, http.StatusNotFound, err.Error())
		return
	}
	s.serveFile(w, r, t.SessionID, r.PathValue("path"))
}

func (s *Server) serveFile(w http.ResponseWriter, r *http.Request, sid, rel string) {
	b, name, err := s.mgr.ReadFile(sid, rel)
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	etag := fmt.Sprintf(`"%d-%d"`, len(b), crc32sum(b))
	w.Header().Set("ETag", etag)
	w.Header().Set("Cache-Control", "no-cache")
	if r.Header.Get("If-None-Match") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Type", contentTypeOf(name))
	if r.URL.Query().Get("download") == "1" {
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, path.Base(name)))
	}
	http.ServeContent(w, r, name, time.Time{}, strings.NewReader(string(b)))
}

func crc32sum(b []byte) uint32 {
	var h uint32 = 2166136261
	for _, c := range b {
		h ^= uint32(c)
		h *= 16777619
	}
	return h
}

// contentTypeOf 给常见源码/文本类型一个可读的 MIME，浏览器里直接能预览。
func contentTypeOf(name string) string {
	switch strings.ToLower(path.Ext(name)) {
	case ".md", ".markdown":
		return "text/markdown; charset=utf-8"
	case ".json":
		return "application/json; charset=utf-8"
	case ".go":
		return "text/plain; charset=utf-8"
	case ".html", ".htm":
		return "text/html; charset=utf-8"
	case ".css":
		return "text/css; charset=utf-8"
	case ".js":
		return "text/javascript; charset=utf-8"
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".svg":
		return "image/svg+xml"
	case ".pdf":
		return "application/pdf"
	case ".csv":
		return "text/csv; charset=utf-8"
	}
	return "text/plain; charset=utf-8"
}

// statusForFiles 把文件相关错误映射到 HTTP 状态码。
func statusForFiles(err error) int {
	switch {
	case errors.Is(err, core.ErrBadPath):
		return http.StatusBadRequest
	case errors.Is(err, core.ErrFileTooBig):
		return http.StatusRequestEntityTooLarge
	case errors.Is(err, core.ErrInvalidSession):
		return http.StatusBadRequest
	case errors.Is(err, os.ErrNotExist):
		return http.StatusNotFound
	}
	return http.StatusInternalServerError
}

// submitWithFiles 是 POST /v1/tasks 的请求体：在提交任务的同时带上文件。
type submitWithFiles struct {
	core.SubmitRequest
	Files []fileWire `json:"files"`
}

func decodeOne(f fileWire) ([]byte, error) {
	switch strings.ToLower(f.Encoding) {
	case "", "base64":
		b, err := base64.StdEncoding.DecodeString(f.Content)
		if err != nil {
			return nil, fmt.Errorf("file %q: content must be base64 (or set encoding=utf8): %w", f.Path, err)
		}
		return b, nil
	case "utf8", "text":
		return []byte(f.Content), nil
	}
	return nil, fmt.Errorf("file %q: unknown encoding %q", f.Path, f.Encoding)
}
