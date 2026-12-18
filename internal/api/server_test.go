package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/example/agent-gateway/internal/adapter"
	"github.com/example/agent-gateway/internal/config"
	"github.com/example/agent-gateway/internal/core"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Default()
	cfg.WorkspaceRoot = dir
	cfg.AgentsFile = filepath.Join(dir, "agents.json")
	cfg.AuthToken = "secret-token"
	cfg.TimeoutSeconds = 10
	reg := adapter.NewRegistry()
	reg.Register(&adapter.EchoAdapter{})
	store, err := core.NewStore(filepath.Join(dir, "_tasks"))
	if err != nil {
		t.Fatal(err)
	}
	return New(cfg, core.NewManager(cfg, reg, store), reg)
}

func do(t *testing.T, h http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req := httptest.NewRequest(method, path, &buf)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func TestAuthRequired(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	if w := do(t, h, "GET", "/v1/agents", "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("want 401, got %d", w.Code)
	}
	if w := do(t, h, "GET", "/v1/agents", "wrong", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("want 401 for wrong token, got %d", w.Code)
	}
	if w := do(t, h, "GET", "/v1/agents", "secret-token", nil); w.Code != http.StatusOK {
		t.Fatalf("want 200, got %d", w.Code)
	}
}

func TestSubmitValidation(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	if w := do(t, h, "POST", "/v1/tasks", "secret-token", map[string]any{"agent": "echo"}); w.Code != http.StatusBadRequest {
		t.Fatalf("empty prompt: want 400, got %d", w.Code)
	}
	if w := do(t, h, "POST", "/v1/tasks", "secret-token", map[string]any{"agent": "nope", "prompt": "x"}); w.Code != http.StatusBadRequest {
		t.Fatalf("unknown agent: want 400, got %d", w.Code)
	}
}

func TestSyncTask(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	w := do(t, h, "POST", "/v1/tasks/sync", "secret-token", map[string]any{"agent": "echo", "prompt": "hi"})
	if w.Code != http.StatusOK {
		t.Fatalf("want 200, got %d: %s", w.Code, w.Body.String())
	}
	var task core.Task
	if err := json.Unmarshal(w.Body.Bytes(), &task); err != nil {
		t.Fatal(err)
	}
	if task.Status != core.StatusSucceeded || !strings.Contains(task.Output, "hi") {
		t.Fatalf("unexpected task: %+v", task)
	}
}

func TestSSEStream(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	w := do(t, h, "POST", "/v1/tasks", "secret-token", map[string]any{"agent": "echo", "prompt": "stream me"})
	if w.Code != http.StatusAccepted {
		t.Fatalf("submit: %d %s", w.Code, w.Body.String())
	}
	var task core.Task
	_ = json.Unmarshal(w.Body.Bytes(), &task)

	// EventSource 风格：token 走 query
	req := httptest.NewRequest("GET", "/v1/tasks/"+task.ID+"/stream?token=secret-token", nil)
	srv := httptest.NewServer(h)
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/v1/tasks/" + task.ID + "/stream?token=secret-token")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("want SSE content-type, got %q", ct)
	}
	buf := new(bytes.Buffer)
	_, _ = buf.ReadFrom(resp.Body) // 流在任务终态后自行关闭
	body := buf.String()
	if !strings.Contains(body, "event: end") {
		t.Fatalf("stream did not terminate cleanly: %q", body)
	}
	if !strings.Contains(body, `"type":"text"`) {
		t.Fatalf("expected text events in stream: %q", body)
	}
	_ = req
}

func TestStreamBogusTask(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	time.Sleep(10 * time.Millisecond)
	if w := do(t, h, "GET", "/v1/tasks/task_does_not_exist", "secret-token", nil); w.Code != http.StatusNotFound {
		t.Fatalf("want 404, got %d", w.Code)
	}
}

func TestUIServedWithoutAuth(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()

	// 控制台页面本身是公开的（不含敏感数据），否则浏览器打不开
	if w := do(t, h, "GET", "/", "", nil); w.Code != http.StatusOK {
		t.Fatalf("GET / want 200, got %d", w.Code)
	}
	if w := do(t, h, "GET", "/ui/", "", nil); w.Code != http.StatusOK {
		t.Fatalf("GET /ui/ want 200, got %d", w.Code)
	}
	body := do(t, h, "GET", "/", "", nil).Body.String()
	if !strings.Contains(body, "Agent Gateway") {
		t.Fatal("UI html not served from embedded fs")
	}
	// 但数据接口依然必须鉴权
	if w := do(t, h, "GET", "/v1/stats", "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("/v1/stats must stay protected, got %d", w.Code)
	}
}

func TestUIHasNoExternalDeps(t *testing.T) {
	// 预览环境没有网络：确保页面不引用任何外部资源
	s := newTestServer(t)
	body := do(t, s.Handler(), "GET", "/", "", nil).Body.String()
	for _, bad := range []string{"http://", "https://", "//cdn", "fonts.googleapis", "<script src"} {
		if strings.Contains(body, bad) {
			t.Fatalf("UI must be self-contained, found %q", bad)
		}
	}
}

// newTestServerFromConfig 用给定配置构造服务（供 admin_test 复用）。
func newTestServerFromConfig(t *testing.T, cfg config.Config) (*Server, *core.Manager) {
	t.Helper()
	reg := adapter.NewRegistry()
	reg.Register(&adapter.EchoAdapter{})
	if specs, err := config.LoadAgents(cfg.AgentsFile); err == nil {
		for _, sp := range specs {
			if sp.Name == "echo" {
				continue
			}
			reg.Register(adapter.NewExecAdapter(sp))
		}
	}
	store, err := core.NewStore(filepath.Join(cfg.WorkspaceRoot, "_tasks"))
	if err != nil {
		t.Fatal(err)
	}
	mgr := core.NewManager(cfg, reg, store)
	return New(cfg, mgr, reg), mgr
}
