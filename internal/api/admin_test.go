package api

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/example/agent-gateway/internal/config"
)

// newTestServerWithConfig 构造一个带配置文件的服务（设置接口需要能写回文件）。
func newTestServerWithConfig(t *testing.T) (*Server, string) {
	t.Helper()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.json")
	cfg := config.Default()
	cfg.WorkspaceRoot = filepath.Join(dir, "workspaces")
	cfg.AgentsFile = filepath.Join(cfg.WorkspaceRoot, "agents.json")
	cfg.AuthToken = "secret-token"
	cfg.TimeoutSeconds = 10
	cfg.DefaultTimeout = 10e9
	b, _ := json.MarshalIndent(cfg, "", "  ")
	_ = os.WriteFile(cfgPath, b, 0o600)
	_ = os.MkdirAll(cfg.WorkspaceRoot, 0o755)
	_ = os.WriteFile(cfg.AgentsFile, []byte(`[{"name":"echo","command":"echo","prompt_via":"stdin","input_format":"text"}]`), 0o644)

	loaded, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	srv, _ := newTestServerFromConfig(t, loaded)
	srv.WithConfigPath(cfgPath)
	return srv, cfgPath
}

func TestChatBasic(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()

	w := do(t, h, "POST", "/v1/chat", "secret-token", map[string]any{
		"agent": "echo", "prompt": "你好",
	})
	if w.Code != http.StatusOK {
		t.Fatalf("chat: %d %s", w.Code, w.Body.String())
	}
	var resp chatResp
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	if resp.Status != "succeeded" {
		t.Fatalf("status=%s err=%s", resp.Status, resp.Error)
	}
	if resp.Response == "" || resp.SessionID == "" || resp.TaskID == "" {
		t.Fatalf("resp 缺字段: %+v", resp)
	}
	if !strings.Contains(resp.Response, "你好") {
		t.Fatalf("response 没带上 prompt: %q", resp.Response)
	}
}

func TestChatReusesSessionForMultiTurn(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	sid := "sess_multi_chat"
	var ids []string
	for i := 0; i < 2; i++ {
		w := do(t, h, "POST", "/v1/chat", "secret-token", map[string]any{
			"agent": "echo", "prompt": "第 N 轮", "session_id": sid,
		})
		if w.Code != http.StatusOK {
			t.Fatalf("chat %d: %d %s", i, w.Code, w.Body.String())
		}
		var r chatResp
		_ = json.Unmarshal(w.Body.Bytes(), &r)
		if r.SessionID != sid {
			t.Fatalf("session 没复用: %s", r.SessionID)
		}
		ids = append(ids, r.TaskID)
	}
	if ids[0] == ids[1] {
		t.Fatal("两次对话应产生不同任务")
	}
}

func TestChatWithFiles(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	w := do(t, h, "POST", "/v1/chat", "secret-token", map[string]any{
		"agent":      "echo",
		"prompt":     "看看这个文件",
		"session_id": "sess_chat_files",
		"files":      []map[string]any{{"path": "note.md", "content": "# 客户端文件\n", "encoding": "utf8"}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("chat: %d %s", w.Code, w.Body.String())
	}
	// 文件应已落到会话目录
	got := do(t, h, "GET", "/v1/sessions/sess_chat_files/files/note.md", "secret-token", nil)
	if got.Code != http.StatusOK || !strings.Contains(got.Body.String(), "客户端文件") {
		t.Fatalf("文件没落盘: %d %q", got.Code, got.Body.String())
	}
}

func TestChatRejectsEmptyPrompt(t *testing.T) {
	s := newTestServer(t)
	w := do(t, s.Handler(), "POST", "/v1/chat", "secret-token", map[string]any{"agent": "echo", "prompt": "  "})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("want 400, got %d", w.Code)
	}
}

func TestChatRequiresAuth(t *testing.T) {
	s := newTestServer(t)
	w := do(t, s.Handler(), "POST", "/v1/chat", "", map[string]any{"agent": "echo", "prompt": "x"})
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("want 401, got %d", w.Code)
	}
}

func TestSettingsGetHidesToken(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	w := do(t, h, "GET", "/v1/settings", "secret-token", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("settings: %d", w.Code)
	}
	body := w.Body.String()
	if strings.Contains(body, "secret-token") {
		t.Fatal("设置接口不应回显明文 token")
	}
	if !strings.Contains(body, `"auth_token_set":true`) {
		t.Fatalf("应有 auth_token_set 标志: %s", body)
	}
}

func TestPutSettingsValidation(t *testing.T) {
	s, _ := newTestServerWithConfig(t)
	h := s.Handler()
	for _, body := range []map[string]any{
		{"max_concurrent": 0},
		{"max_concurrent": 999},
		{"task_timeout_seconds": 1},
		{"max_output_bytes": 10},
		{"redact_patterns": []string{"("}}, // 非法正则
	} {
		w := do(t, h, "PUT", "/v1/settings", "secret-token", body)
		if w.Code != http.StatusBadRequest {
			t.Errorf("%v 期望 400，得到 %d %s", body, w.Code, w.Body.String())
		}
	}
}

func TestPutSettingsPersists(t *testing.T) {
	s, cfgPath := newTestServerWithConfig(t)
	h := s.Handler()
	w := do(t, h, "PUT", "/v1/settings", "secret-token", map[string]any{
		"max_concurrent":       2,
		"task_timeout_seconds": 30,
		"redact_patterns":      []string{`(?i)secret`},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("put settings: %d %s", w.Code, w.Body.String())
	}
	// 文件里应已写入新值
	b, _ := os.ReadFile(cfgPath)
	var onDisk map[string]any
	_ = json.Unmarshal(b, &onDisk)
	if onDisk["max_concurrent"].(float64) != 2 || onDisk["task_timeout_seconds"].(float64) != 30 {
		t.Fatalf("配置没落盘: %v", onDisk)
	}
	// 重新加载应拿到同样值
	reloaded, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if reloaded.MaxConcurrent != 2 || reloaded.TimeoutSeconds != 30 {
		t.Fatalf("重新加载不一致: %+v", reloaded)
	}
	// 运行时并发真的变了
	if st := s.mgr.Stats(); st.MaxConc != 2 {
		t.Fatalf("运行时并发没变: %d", st.MaxConc)
	}
}

func TestPutSettingsChangesToken(t *testing.T) {
	s, _ := newTestServerWithConfig(t)
	h := s.Handler()
	w := do(t, h, "PUT", "/v1/settings", "secret-token", map[string]any{"new_auth_token": "new-token-123"})
	if w.Code != http.StatusOK {
		t.Fatalf("put: %d %s", w.Code, w.Body.String())
	}
	// 旧 token 应失效，新 token 可用
	if w := do(t, h, "GET", "/v1/settings", "secret-token", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("旧 token 仍然可用: %d", w.Code)
	}
	if w := do(t, h, "GET", "/v1/settings", "new-token-123", nil); w.Code != http.StatusOK {
		t.Fatalf("新 token 不可用: %d", w.Code)
	}
}

func TestAdminAgentsListAndCRUD(t *testing.T) {
	s, _ := newTestServerWithConfig(t)
	h := s.Handler()

	// 列表
	w := do(t, h, "GET", "/v1/admin/agents", "secret-token", nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "echo") {
		t.Fatalf("list agents: %d %s", w.Code, w.Body.String())
	}

	// 新建
	w = do(t, h, "PUT", "/v1/admin/agents", "secret-token", map[string]any{
		"name": "mycli", "command": "echo", "args": []string{"hello"}, "prompt_via": "stdin", "input_format": "text",
	})
	if w.Code != http.StatusOK && w.Code != http.StatusCreated {
		t.Fatalf("create agent: %d %s", w.Code, w.Body.String())
	}

	// 更新（同名覆盖）
	w = do(t, h, "PUT", "/v1/admin/agents", "secret-token", map[string]any{
		"name": "mycli", "command": "echo", "args": []string{"v2"}, "timeout_seconds": 45,
	})
	if w.Code != http.StatusOK {
		t.Fatalf("update agent: %d %s", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), `"v2"`) {
		t.Fatalf("更新没生效: %s", w.Body.String())
	}

	// 校验：带路径的 command 应拒绝
	w = do(t, h, "PUT", "/v1/admin/agents", "secret-token", map[string]any{"name": "evil", "command": "/bin/bash"})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("带路径 command 应 400，得到 %d", w.Code)
	}
	// 校验：非法 prompt_via
	w = do(t, h, "PUT", "/v1/admin/agents", "secret-token", map[string]any{
		"name": "x", "command": "echo", "prompt_via": "nope",
	})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("非法 prompt_via 应 400，得到 %d", w.Code)
	}

	// 删除
	w = do(t, h, "DELETE", "/v1/admin/agents/mycli", "secret-token", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", w.Code, w.Body.String())
	}
	// 内置 echo 不可删
	w = do(t, h, "DELETE", "/v1/admin/agents/echo", "secret-token", nil)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("echo 应不可删除，得到 %d", w.Code)
	}
	// 删除不存在的
	w = do(t, h, "DELETE", "/v1/admin/agents/ghost", "secret-token", nil)
	if w.Code != http.StatusNotFound {
		t.Fatalf("不存在应 404，得到 %d", w.Code)
	}
}

func TestAdminAgentTest(t *testing.T) {
	s, _ := newTestServerWithConfig(t)
	h := s.Handler()
	w := do(t, h, "POST", "/v1/admin/agents/echo/test", "secret-token", map[string]any{"prompt": "ping"})
	if w.Code != http.StatusOK {
		t.Fatalf("test agent: %d %s", w.Code, w.Body.String())
	}
	var r map[string]any
	_ = json.Unmarshal(w.Body.Bytes(), &r)
	if r["status"] != "succeeded" {
		t.Fatalf("试跑没成功: %v", r)
	}
	// 不存在的 agent
	w = do(t, h, "POST", "/v1/admin/agents/nope/test", "secret-token", map[string]any{})
	if w.Code != http.StatusNotFound {
		t.Fatalf("不存在的 agent 应 404，得到 %d", w.Code)
	}
}

func TestAdminRequiresAuth(t *testing.T) {
	s, _ := newTestServerWithConfig(t)
	h := s.Handler()
	for _, tc := range []struct{ method, path string }{
		{"GET", "/v1/admin/agents"},
		{"PUT", "/v1/admin/agents"},
		{"DELETE", "/v1/admin/agents/echo"},
		{"GET", "/v1/settings"},
		{"PUT", "/v1/settings"},
	} {
		if w := do(t, h, tc.method, tc.path, "", nil); w.Code != http.StatusUnauthorized {
			t.Errorf("%s %s 应需鉴权，得到 %d", tc.method, tc.path, w.Code)
		}
	}
}
