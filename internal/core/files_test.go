package core

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestCleanRelPath(t *testing.T) {
	ok := []string{"a.txt", "dir/b.go", "深/层/文件.md", "a.b.c", "x-y_z/1.txt"}
	for _, p := range ok {
		if _, err := CleanRelPath(p); err != nil {
			t.Errorf("应当接受 %q: %v", p, err)
		}
	}
	bad := []string{"", "/etc/passwd", "../secret", "a/../../b", "a/./../b", "C:\\windows", "a\x00b"}
	for _, p := range bad {
		if _, err := CleanRelPath(p); err == nil {
			t.Errorf("应当拒绝 %q", p)
		}
	}
}

func TestSessionIDValidationBeforeMkdir(t *testing.T) {
	m, _ := newTestManager(t, nil)
	// 这些 session_id 既不能建出目录，也不能逃出 sessions/
	for _, sid := range []string{"../escape", "../../etc", "/abs/path", "a/b", "", "x..y/../../z"} {
		if _, err := m.SessionDir(sid); err == nil {
			t.Errorf("session_id %q 应当被拒绝", sid)
		}
	}
	// 确认没有在 workspace 外面创建东西
	parent := filepath.Dir(m.cfg.WorkspaceRoot)
	if _, err := os.Stat(filepath.Join(parent, "escape")); err == nil {
		t.Fatal("越权目录被创建了")
	}
}

func TestWriteFilesThenListAndRead(t *testing.T) {
	m, _ := newTestManager(t, nil)
	const sid = "sess_files"

	res, err := m.WriteFiles(sid, []FileInput{
		{Path: "hello.txt", Content: []byte("hi")},
		{Path: "deep/nested/a.go", Content: []byte("package a\n")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(res) != 2 || res[0].Action != "created" {
		t.Fatalf("写入结果不对: %+v", res)
	}

	// 目录列表
	files, err := m.Files(sid)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, f := range files {
		if !f.IsDir {
			names = append(names, f.Path)
		}
	}
	if strings.Join(names, ",") != "deep/nested/a.go,hello.txt" {
		t.Fatalf("文件列表不对: %v", names)
	}

	// 读回内容
	b, _, err := m.ReadFile(sid, "deep/nested/a.go")
	if err != nil || string(b) != "package a\n" {
		t.Fatalf("读回内容不对: %q %v", b, err)
	}

	// 同内容重复写 -> unchanged
	res, _ = m.WriteFiles(sid, []FileInput{{Path: "hello.txt", Content: []byte("hi")}})
	if res[0].Action != "unchanged" {
		t.Fatalf("期望 unchanged，得到 %s", res[0].Action)
	}
	// 改内容 -> updated
	res, _ = m.WriteFiles(sid, []FileInput{{Path: "hello.txt", Content: []byte("edited")}})
	if res[0].Action != "updated" {
		t.Fatalf("期望 updated，得到 %s", res[0].Action)
	}
}

func TestWriteFilesRejectsTraversal(t *testing.T) {
	m, _ := newTestManager(t, nil)
	// 先写一个正常文件，再尝试越权路径：应当整体拒绝且不落盘
	_, err := m.WriteFiles("sess_sec", []FileInput{
		{Path: "ok.txt", Content: []byte("fine")},
		{Path: "../../pwned.txt", Content: []byte("bad")},
	})
	if !errors.Is(err, ErrBadPath) {
		t.Fatalf("期望 ErrBadPath，得到 %v", err)
	}
	// 先校验后落盘：ok.txt 也不应该被写入
	if _, _, err := m.ReadFile("sess_sec", "ok.txt"); err == nil {
		t.Fatal("存在非法路径时不应部分写入")
	}
	parent := filepath.Dir(filepath.Dir(m.cfg.WorkspaceRoot))
	if _, err := os.Stat(filepath.Join(parent, "pwned.txt")); err == nil {
		t.Fatal("越权文件被创建了")
	}
}

func TestReadFileRejectsSymlinkAndDirs(t *testing.T) {
	m, _ := newTestManager(t, nil)
	dir, err := m.SessionDir("sess_link")
	if err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(outside, []byte("top secret"), 0o644)
	_ = os.Symlink(outside, filepath.Join(dir, "link.txt"))
	_ = os.MkdirAll(filepath.Join(dir, "subdir"), 0o755)

	if _, _, err := m.ReadFile("sess_link", "link.txt"); err == nil {
		t.Fatal("符号链接不应被跟随")
	}
	if _, _, err := m.ReadFile("sess_link", "subdir"); err == nil {
		t.Fatal("目录不应被当文件读")
	}
}

func TestWriteFilesTooBig(t *testing.T) {
	m, _ := newTestManager(t, nil)
	big := make([]byte, MaxFileBytes+1)
	if _, err := m.WriteFiles("sess_big", []FileInput{{Path: "big.bin", Content: big}}); !errors.Is(err, ErrFileTooBig) {
		t.Fatalf("期望 ErrFileTooBig，得到 %v", err)
	}
}

func TestChangedSinceDetectsAgentEdits(t *testing.T) {
	m, _ := newTestManager(t, nil)
	const sid = "sess_changed"
	if _, err := m.WriteFiles(sid, []FileInput{{Path: "note.md", Content: []byte("v1")}}); err != nil {
		t.Fatal(err)
	}
	before := time.Now()
	time.Sleep(1100 * time.Millisecond) // 让 mtime 明显晚于 before
	if _, err := m.WriteFiles(sid, []FileInput{{Path: "note.md", Content: []byte("v2")}}); err != nil {
		t.Fatal(err)
	}
	changed := m.ChangedSince(sid, before)
	found := false
	for _, c := range changed {
		if c == "note.md" {
			found = true
		}
	}
	if !found {
		t.Fatalf("没检测到 note.md 被改: %v", changed)
	}
}
