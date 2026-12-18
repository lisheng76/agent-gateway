package api

import (
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/example/agent-gateway/internal/session"
)

// newTestServerWithDB 构造带 SQLite 会话库的服务。
func newTestServerWithDB(t *testing.T) *Server {
	t.Helper()
	s := newTestServer(t)
	st, err := session.Open(filepath.Join(t.TempDir(), "sessions.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return s.WithSessions(st)
}

func TestChatPersistsMessages(t *testing.T) {
	s := newTestServerWithDB(t)
	h := s.Handler()
	const tok = "secret-token"

	w := do(t, h, "POST", "/v1/chat", tok, map[string]any{
		"agent": "echo", "prompt": "你好", "session_id": "sess_db1",
	})
	if w.Code != http.StatusOK {
		t.Fatalf("chat: %d %s", w.Code, w.Body.String())
	}

	// 会话记录应含一问一答
	w = do(t, h, "GET", "/v1/sessions/sess_db1", tok, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("get session: %d %s", w.Code, w.Body.String())
	}
	var got struct {
		Session  session.Session   `json:"session"`
		Messages []session.Message `json:"messages"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Messages) != 2 {
		t.Fatalf("期望 2 条消息（user+agent），得到 %d: %+v", len(got.Messages), got.Messages)
	}
	if got.Messages[0].Role != "user" || got.Messages[0].Text != "你好" {
		t.Fatalf("user 消息不对: %+v", got.Messages[0])
	}
	if got.Messages[1].Role != "agent" || got.Messages[1].Text == "" {
		t.Fatalf("agent 回复没落库: %+v", got.Messages[1])
	}
	if got.Session.Title != "你好" || got.Session.Agent != "echo" {
		t.Fatalf("会话元信息不对: %+v", got.Session)
	}
	if got.Session.MessageCount != 2 {
		t.Fatalf("message_count 不对: %d", got.Session.MessageCount)
	}
	// agent 消息应带上 task_id
	if got.Messages[1].TaskID == "" {
		t.Fatal("agent 消息缺 task_id")
	}
}

func TestChatMultiTurnAccumulates(t *testing.T) {
	s := newTestServerWithDB(t)
	h := s.Handler()
	const tok = "secret-token"
	const sid = "sess_db_multi"

	for i := 0; i < 3; i++ {
		w := do(t, h, "POST", "/v1/chat", tok, map[string]any{"agent": "echo", "prompt": "第几轮", "session_id": sid})
		if w.Code != http.StatusOK {
			t.Fatalf("chat %d: %d", i, w.Code)
		}
	}
	w := do(t, h, "GET", "/v1/sessions/"+sid, tok, nil)
	var got struct {
		Messages []session.Message `json:"messages"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &got)
	if len(got.Messages) != 6 {
		t.Fatalf("3 轮应有 6 条消息，得到 %d", len(got.Messages))
	}
	// seq 必须递增
	for i, m := range got.Messages {
		if m.Seq != i+1 {
			t.Fatalf("seq 不连续: 第 %d 条 seq=%d", i, m.Seq)
		}
	}
}

func TestChatStreamPersists(t *testing.T) {
	s := newTestServerWithDB(t)
	h := s.Handler()
	const tok = "secret-token"

	// 流式对话（SSE）：走完流之后应已落库
	w := do(t, h, "POST", "/v1/chat", tok, map[string]any{
		"agent": "echo", "prompt": "流式一轮", "session_id": "sess_db_stream", "stream": true,
	})
	if w.Code != http.StatusOK {
		t.Fatalf("stream chat: %d", w.Code)
	}
	// 等 SSE 写完（上面的 httptest.ResponseRecorder 是同步的）
	w2 := do(t, h, "GET", "/v1/sessions/sess_db_stream", tok, nil)
	if w2.Code != http.StatusOK {
		t.Fatalf("get session: %d %s", w2.Code, w2.Body.String())
	}
	var got struct {
		Messages []session.Message `json:"messages"`
	}
	_ = json.Unmarshal(w2.Body.Bytes(), &got)
	if len(got.Messages) != 2 {
		t.Fatalf("流式对话应落 2 条消息，得到 %d", len(got.Messages))
	}
}

func TestSessionListRenameDelete(t *testing.T) {
	s := newTestServerWithDB(t)
	h := s.Handler()
	const tok = "secret-token"

	_ = do(t, h, "POST", "/v1/chat", tok, map[string]any{"agent": "echo", "prompt": "甲", "session_id": "sess_list_1"})
	_ = do(t, h, "POST", "/v1/chat", tok, map[string]any{"agent": "echo", "prompt": "乙", "session_id": "sess_list_2"})

	// 列表
	w := do(t, h, "GET", "/v1/sessions", tok, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list: %d", w.Code)
	}
	var list struct {
		Sessions    []session.Session `json:"sessions"`
		Persistence bool              `json:"persistence"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &list)
	if !list.Persistence || len(list.Sessions) < 2 {
		t.Fatalf("列表不对: %+v", list)
	}

	// 改名
	w = do(t, h, "PUT", "/v1/sessions/sess_list_1", tok, map[string]any{"title": "新名字"})
	if w.Code != http.StatusOK {
		t.Fatalf("rename: %d %s", w.Code, w.Body.String())
	}
	// 改名：空标题 400 / 不存在 404
	if w := do(t, h, "PUT", "/v1/sessions/sess_list_1", tok, map[string]any{"title": "  "}); w.Code != http.StatusBadRequest {
		t.Fatalf("空标题应 400，得到 %d", w.Code)
	}
	if w := do(t, h, "PUT", "/v1/sessions/nope", tok, map[string]any{"title": "x"}); w.Code != http.StatusNotFound {
		t.Fatalf("不存在应 404，得到 %d", w.Code)
	}

	// 删会话
	w = do(t, h, "DELETE", "/v1/sessions/sess_list_1", tok, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", w.Code, w.Body.String())
	}
	if w := do(t, h, "GET", "/v1/sessions/sess_list_1", tok, nil); w.Code != http.StatusNotFound {
		t.Fatalf("删掉后应 404，得到 %d", w.Code)
	}
	if w := do(t, h, "DELETE", "/v1/sessions/sess_list_1", tok, nil); w.Code != http.StatusNotFound {
		t.Fatalf("重复删应 404，得到 %d", w.Code)
	}
}

func TestSessionBadIDAndAuth(t *testing.T) {
	s := newTestServerWithDB(t)
	h := s.Handler()
	const tok = "secret-token"

	// 非法 session id（含 ../）应 400
	if w := do(t, h, "GET", "/v1/sessions/..%2F..%2Fetc", tok, nil); w.Code != http.StatusBadRequest {
		t.Fatalf("非法 id 应 400，得到 %d", w.Code)
	}
	// 必须鉴权
	for _, tc := range []struct{ m, p string }{
		{"GET", "/v1/sessions"}, {"GET", "/v1/sessions/sess_x"},
		{"PUT", "/v1/sessions/sess_x"}, {"DELETE", "/v1/sessions/sess_x"},
	} {
		if w := do(t, h, tc.m, tc.p, "", nil); w.Code != http.StatusUnauthorized {
			t.Errorf("%s %s 应 401，得到 %d", tc.m, tc.p, w.Code)
		}
	}
}

func TestSessionsWithoutDB(t *testing.T) {
	// 没注入 SQLite 时：列表返回空 + persistence:false，详情返回 501
	s := newTestServer(t)
	h := s.Handler()
	w := do(t, h, "GET", "/v1/sessions", "secret-token", nil)
	if w.Code != http.StatusOK {
		t.Fatalf("list: %d", w.Code)
	}
	if w := do(t, h, "GET", "/v1/sessions/sess_x", "secret-token", nil); w.Code != http.StatusNotImplemented {
		t.Fatalf("无 DB 时应 501，得到 %d", w.Code)
	}
}

func TestDeleteSessionPurgesFiles(t *testing.T) {
	s := newTestServerWithDB(t)
	h := s.Handler()
	const tok = "secret-token"
	const sid = "sess_purge"

	_ = do(t, h, "POST", "/v1/sessions/"+sid+"/files", tok, map[string]any{
		"files": []map[string]any{{"path": "a.txt", "content": b64("x")}},
	})
	// 确认文件在
	if w := do(t, h, "GET", "/v1/sessions/"+sid+"/files/a.txt", tok, nil); w.Code != http.StatusOK {
		t.Fatalf("文件应存在: %d", w.Code)
	}
	// 建会话记录再删
	_ = do(t, h, "POST", "/v1/chat", tok, map[string]any{"agent": "echo", "prompt": "hi", "session_id": sid})
	if w := do(t, h, "DELETE", "/v1/sessions/"+sid, tok, nil); w.Code != http.StatusOK {
		t.Fatalf("delete: %d %s", w.Code, w.Body.String())
	}
	// 会话目录应被清掉
	if w := do(t, h, "GET", "/v1/sessions/"+sid+"/files/a.txt", tok, nil); w.Code == http.StatusOK {
		t.Fatal("删会话后文件仍可读，应已清理")
	}
}
