package session

import (
	"database/sql"
	"path/filepath"
	"testing"
)

func openTemp(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "sessions.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func TestOpenCreatesSchema(t *testing.T) {
	s := openTemp(t)
	// 表应存在
	var name string
	if err := s.db.QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name='sessions'`).Scan(&name); err != nil {
		t.Fatalf("sessions 表不存在: %v", err)
	}
	if err := s.db.QueryRow(`SELECT name FROM sqlite_master WHERE type='table' AND name='messages'`).Scan(&name); err != nil {
		t.Fatalf("messages 表不存在: %v", err)
	}
}

func TestAppendAndGet(t *testing.T) {
	s := openTemp(t)
	const sid = "sess_abc"
	if err := s.EnsureSession(sid, "fakeagent", "你好"); err != nil {
		t.Fatal(err)
	}
	seq1, err := s.AppendMessage(sid, Message{Role: "user", Text: "你好"})
	if err != nil || seq1 != 1 {
		t.Fatalf("seq1=%d err=%v", seq1, err)
	}
	seq2, err := s.AppendMessage(sid, Message{
		Role: "agent", Text: "回复", Tools: []string{"Read", "Bash"},
		Meta: "succeeded · 900ms", TaskID: "task_1", ChangedFiles: []string{"a.md"},
	})
	if err != nil || seq2 != 2 {
		t.Fatalf("seq2=%d err=%v", seq2, err)
	}

	sess, msgs, err := s.GetSession(sid)
	if err != nil {
		t.Fatal(err)
	}
	if sess == nil || sess.MessageCount != 2 {
		t.Fatalf("会话计数不对: %+v", sess)
	}
	if sess.Title != "你好" || sess.Agent != "fakeagent" {
		t.Fatalf("会话元信息不对: %+v", sess)
	}
	if len(msgs) != 2 || msgs[0].Role != "user" || msgs[1].Role != "agent" {
		t.Fatalf("消息不对: %+v", msgs)
	}
	if len(msgs[1].Tools) != 2 || msgs[1].Tools[1] != "Bash" {
		t.Fatalf("tools 没存住: %+v", msgs[1].Tools)
	}
	if len(msgs[1].ChangedFiles) != 1 || msgs[1].ChangedFiles[0] != "a.md" {
		t.Fatalf("changed_files 没存住: %+v", msgs[1].ChangedFiles)
	}
	if msgs[1].TaskID != "task_1" || msgs[1].Meta == "" {
		t.Fatalf("meta/task_id 没存住: %+v", msgs[1])
	}
	if msgs[0].CreatedAt.IsZero() {
		t.Fatal("created_at 没解析出来")
	}
}

func TestSeqIsPerSession(t *testing.T) {
	s := openTemp(t)
	_ = s.EnsureSession("sess_a", "", "")
	_ = s.EnsureSession("sess_b", "", "")
	a1, _ := s.AppendMessage("sess_a", Message{Role: "user", Text: "a1"})
	b1, _ := s.AppendMessage("sess_b", Message{Role: "user", Text: "b1"})
	a2, _ := s.AppendMessage("sess_a", Message{Role: "user", Text: "a2"})
	if a1 != 1 || b1 != 1 || a2 != 2 {
		t.Fatalf("seq 应按会话独立递增: a1=%d b1=%d a2=%d", a1, b1, a2)
	}
}

func TestEnsureSessionKeepsFirstTitle(t *testing.T) {
	s := openTemp(t)
	_ = s.EnsureSession("sess_t", "echo", "第一句")
	_ = s.EnsureSession("sess_t", "fakeagent", "第二句")
	sess, _, _ := s.GetSession("sess_t")
	if sess.Title != "第一句" {
		t.Fatalf("标题不该被后续轮次覆盖: %q", sess.Title)
	}
	if sess.Agent != "fakeagent" {
		t.Fatalf("agent 应更新为最新的: %q", sess.Agent)
	}
}

func TestListSessionsOrderAndPreview(t *testing.T) {
	s := openTemp(t)
	_ = s.EnsureSession("sess_1", "echo", "第一个")
	_, _ = s.AppendMessage("sess_1", Message{Role: "user", Text: "hello 1"})
	_ = s.EnsureSession("sess_2", "echo", "第二个")
	_, _ = s.AppendMessage("sess_2", Message{Role: "user", Text: "hello 2"})

	list, err := s.ListSessions(10)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("应有 2 个会话: %d", len(list))
	}
	// 最近的排前面
	if list[0].ID != "sess_2" {
		t.Fatalf("排序不对: %v", []string{list[0].ID, list[1].ID})
	}
	if list[0].Preview != "hello 2" || list[0].MessageCount != 1 {
		t.Fatalf("preview/count 不对: %+v", list[0])
	}
}

func TestUpdateMessage(t *testing.T) {
	s := openTemp(t)
	_ = s.EnsureSession("sess_u", "echo", "x")
	seq, _ := s.AppendMessage("sess_u", Message{Role: "agent", Text: "流式中…"})
	if err := s.UpdateMessage("sess_u", seq, Message{Role: "agent", Text: "最终答案", Meta: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	_, msgs, _ := s.GetSession("sess_u")
	if msgs[0].Text != "最终答案" || msgs[0].Meta != "succeeded" {
		t.Fatalf("更新没生效: %+v", msgs[0])
	}
	// 更新不存在的消息应报错
	if err := s.UpdateMessage("sess_u", 99, Message{Role: "agent", Text: "x"}); err == nil {
		t.Fatal("更新不存在的 seq 应报错")
	}
}

func TestRenameAndDelete(t *testing.T) {
	s := openTemp(t)
	_ = s.EnsureSession("sess_r", "echo", "旧标题")
	_, _ = s.AppendMessage("sess_r", Message{Role: "user", Text: "hi"})

	if err := s.RenameSession("sess_r", "新标题"); err != nil {
		t.Fatal(err)
	}
	sess, _, _ := s.GetSession("sess_r")
	if sess.Title != "新标题" {
		t.Fatalf("改名没生效: %q", sess.Title)
	}
	if err := s.RenameSession("sess_r", "  "); err == nil {
		t.Fatal("空标题应被拒绝")
	}
	if err := s.RenameSession("nope", "x"); err != sql.ErrNoRows {
		t.Fatalf("改不存在的会话应返回 ErrNoRows，得到 %v", err)
	}

	// 删除会话应级联删除消息
	if err := s.DeleteSession("sess_r"); err != nil {
		t.Fatal(err)
	}
	var left int
	_ = s.db.QueryRow(`SELECT COUNT(*) FROM messages WHERE session_id='sess_r'`).Scan(&left)
	if left != 0 {
		t.Fatalf("消息没被级联删除，剩 %d 条", left)
	}
	if err := s.DeleteSession("sess_r"); err != sql.ErrNoRows {
		t.Fatalf("删不存在的会话应返回 ErrNoRows，得到 %v", err)
	}
}

func TestValidateRoleAndEmptyID(t *testing.T) {
	s := openTemp(t)
	if _, err := s.AppendMessage("sess_v", Message{Role: "system", Text: "x"}); err == nil {
		t.Fatal("非法 role 应被拒绝")
	}
	if _, err := s.AppendMessage("", Message{Role: "user"}); err == nil {
		t.Fatal("空 session id 应被拒绝")
	}
}

func TestPersistenceAcrossReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "persist.db")
	s1, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	_ = s1.EnsureSession("sess_p", "echo", "持久化")
	_, _ = s1.AppendMessage("sess_p", Message{Role: "user", Text: "重启前"})
	s1.Close()

	// 重新打开（模拟进程重启）
	s2, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	sess, msgs, err := s2.GetSession("sess_p")
	if err != nil || sess == nil {
		t.Fatalf("重开后会话丢了: %v", err)
	}
	if len(msgs) != 1 || msgs[0].Text != "重启前" {
		t.Fatalf("重开后消息丢了: %+v", msgs)
	}
}

func TestStats(t *testing.T) {
	s := openTemp(t)
	_ = s.EnsureSession("s1", "echo", "a")
	_, _ = s.AppendMessage("s1", Message{Role: "user", Text: "1"})
	_, _ = s.AppendMessage("s1", Message{Role: "agent", Text: "2"})
	sess, msgs, bytes, err := s.Stats()
	if err != nil {
		t.Fatal(err)
	}
	if sess != 1 || msgs != 2 || bytes <= 0 {
		t.Fatalf("stats 不对: sessions=%d messages=%d bytes=%d", sess, msgs, bytes)
	}
}

func TestGetMissingSessionReturnsNil(t *testing.T) {
	s := openTemp(t)
	sess, msgs, err := s.GetSession("does_not_exist")
	if err != nil {
		t.Fatalf("不存在的会话不应报错: %v", err)
	}
	if sess != nil || msgs != nil {
		t.Fatal("不存在的会话应返回 nil")
	}
}
