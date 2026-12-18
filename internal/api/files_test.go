package api

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestSessionFileRoundTrip(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	const tok = "secret-token"

	// 上传（JSON + base64）
	body := map[string]any{"files": []map[string]any{
		{"path": "src/main.go", "content": b64("package main\n")},
		{"path": "notes.md", "content": "# hi\n", "encoding": "utf8"},
	}}
	w := do(t, h, "POST", "/v1/sessions/sess_1/files", tok, body)
	if w.Code != http.StatusOK {
		t.Fatalf("upload: %d %s", w.Code, w.Body.String())
	}
	var up struct {
		Results []struct {
			Path   string `json:"path"`
			Action string `json:"action"`
		} `json:"results"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &up)
	if len(up.Results) != 2 || up.Results[0].Action != "created" {
		t.Fatalf("unexpected results: %+v", up)
	}

	// 列目录
	w = do(t, h, "GET", "/v1/sessions/sess_1/files", tok, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "src/main.go") {
		t.Fatalf("list: %d %s", w.Code, w.Body.String())
	}

	// 下载
	w = do(t, h, "GET", "/v1/sessions/sess_1/files/src/main.go", tok, nil)
	if w.Code != http.StatusOK || w.Body.String() != "package main\n" {
		t.Fatalf("download: %d %q", w.Code, w.Body.String())
	}
}

func TestSessionFileTraversalRejected(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	const tok = "secret-token"

	// 路径穿越：应当 400，且不能读到宿主文件
	for _, p := range []string{"../../go.mod", "..%2F..%2Fgo.mod", "/etc/passwd"} {
		w := do(t, h, "GET", "/v1/sessions/sess_1/files/"+p, tok, nil)
		if w.Code == http.StatusOK {
			t.Fatalf("path %q 竟然能读到内容: %s", p, w.Body.String())
		}
	}
	// 上传时穿越也要拒绝
	w := do(t, h, "POST", "/v1/sessions/sess_1/files", tok, map[string]any{
		"files": []map[string]any{{"path": "../../../pwned.txt", "content": b64("x")}},
	})
	if w.Code != http.StatusBadRequest {
		t.Fatalf("期望 400，得到 %d %s", w.Code, w.Body.String())
	}
	// 非法 session_id
	w = do(t, h, "GET", "/v1/sessions/..%2F..%2Fetc/files", tok, nil)
	if w.Code == http.StatusOK {
		t.Fatalf("非法 session_id 不应成功: %s", w.Body.String())
	}
}

func TestSessionFileAuthRequired(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	if w := do(t, h, "GET", "/v1/sessions/sess_1/files", "", nil); w.Code != http.StatusUnauthorized {
		t.Fatalf("文件接口必须鉴权，得到 %d", w.Code)
	}
}

// 「带文件提交任务」：客户端选中文件 + prompt 一次送进去。
func TestSubmitWithFiles(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	const tok = "secret-token"

	body := map[string]any{
		"agent":      "echo",
		"prompt":     "把这个文件改一改",
		"session_id": "sess_edit1",
		"files": []map[string]any{
			{"path": "app.py", "content": b64("print('v1')\n")},
		},
	}
	w := do(t, h, "POST", "/v1/tasks", tok, body)
	if w.Code != http.StatusAccepted {
		t.Fatalf("submit: %d %s", w.Code, w.Body.String())
	}
	var task struct {
		ID         string `json:"id"`
		SessionID  string `json:"session_id"`
		InputFiles []struct {
			Path   string `json:"path"`
			Action string `json:"action"`
		} `json:"input_files"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &task)
	if task.SessionID != "sess_edit1" || len(task.InputFiles) != 1 || task.InputFiles[0].Path != "app.py" {
		t.Fatalf("unexpected task: %+v", task)
	}

	// 文件确实进了会话目录，且能通过任务维度读到
	w = do(t, h, "GET", "/v1/tasks/"+task.ID+"/files/app.py", tok, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "print('v1')") {
		t.Fatalf("文件没落进会话目录: %d %q", w.Code, w.Body.String())
	}
}

func TestTaskFilesEndpoint(t *testing.T) {
	s := newTestServer(t)
	h := s.Handler()
	const tok = "secret-token"

	// 先提交一个任务（echo 不会改文件）
	w := do(t, h, "POST", "/v1/tasks/sync", tok, map[string]any{"agent": "echo", "prompt": "hi", "session_id": "sess_tf"})
	if w.Code != http.StatusOK {
		t.Fatalf("sync: %d", w.Code)
	}
	var task struct {
		ID        string `json:"id"`
		SessionID string `json:"session_id"`
		Response  string `json:"response"`
		Status    string `json:"status"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &task)
	if task.Response == "" {
		t.Fatal("response 字段应该有内容")
	}

	// 上传一个文件到该会话，再查任务文件列表
	_ = do(t, h, "POST", "/v1/sessions/sess_tf/files", tok, map[string]any{
		"files": []map[string]any{{"path": "out.txt", "content": b64("result")}},
	})
	w = do(t, h, "GET", "/v1/tasks/"+task.ID+"/files", tok, nil)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "out.txt") {
		t.Fatalf("task files: %d %s", w.Code, w.Body.String())
	}
}

func TestUploadRawUpload(t *testing.T) {
	s := newTestServer(t)
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	req, _ := http.NewRequest("POST", srv.URL+"/v1/sessions/sess_raw/files?path=raw.bin", strings.NewReader("binary-ish"))
	req.Header.Set("Authorization", "Bearer secret-token")
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("raw upload: %d", resp.StatusCode)
	}
	// 下载回来验证
	req2, _ := http.NewRequest("GET", srv.URL+"/v1/tasks", nil)
	_ = req2
	w := do(t, s.Handler(), "GET", "/v1/sessions/sess_raw/files/raw.bin", "secret-token", nil)
	if w.Code != http.StatusOK || w.Body.String() != "binary-ish" {
		t.Fatalf("raw roundtrip: %d %q", w.Code, w.Body.String())
	}
}
