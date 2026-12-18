// Package core 实现任务生命周期：排队 -> 沙箱执行 -> 流式事件 -> 终态持久化。
package core

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

type Status string

const (
	StatusQueued    Status = "queued"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	StatusCanceled  Status = "canceled"
	StatusTimeout   Status = "timeout"
)

func (s Status) Terminal() bool {
	return s == StatusSucceeded || s == StatusFailed || s == StatusCanceled || s == StatusTimeout
}

// Task 是对外可见的任务对象。
type Task struct {
	ID         string     `json:"id"`
	Agent      string     `json:"agent"`
	SessionID  string     `json:"session_id,omitempty"`
	Prompt     string     `json:"prompt"`
	Workdir    string     `json:"workdir"`
	Status     Status     `json:"status"`
	CreatedAt  time.Time  `json:"created_at"`
	StartedAt  *time.Time `json:"started_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	ExitCode   int        `json:"exit_code,omitempty"`
	Error      string     `json:"error,omitempty"`
	Output     string     `json:"output,omitempty"`
	EventCount int        `json:"event_count"`

	// Response 是「给调用方回话」的净结果：优先取 stream-json 的 result 事件，
	// 否则回退到整段 stdout。客户端展示对话时读这个字段。
	Response string `json:"response,omitempty"`

	// ChangedFiles 是本次任务期间被 agent 改动过的文件（相对会话目录），
	// 客户端据此把编辑结果同步回自己的文件树。
	ChangedFiles []string `json:"changed_files,omitempty"`

	// InputFiles 是提交任务时随请求一起送进会话目录的文件。
	InputFiles []WriteResult `json:"input_files,omitempty"`
}

// Store 持久化任务快照 + 事件日志（file-backed，可替换为 Redis/Postgres）。
// 每个任务一个目录：<root>/<task_id>/{task.json, events.ndjson}
type Store struct {
	root string
	mu   sync.RWMutex
}

func NewStore(root string) (*Store, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	return &Store{root: root}, nil
}

func (s *Store) taskDir(id string) string { return filepath.Join(s.root, id) }

func (s *Store) SaveTask(t *Task) error {
	dir := s.taskDir(t.ID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(t, "", "  ")
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return os.WriteFile(filepath.Join(dir, "task.json"), b, 0o644)
}

func (s *Store) LoadTask(id string) (*Task, error) {
	b, err := os.ReadFile(filepath.Join(s.taskDir(id), "task.json"))
	if err != nil {
		return nil, err
	}
	var t Task
	if err := json.Unmarshal(b, &t); err != nil {
		return nil, err
	}
	return &t, nil
}

// AppendEvent 追加一条事件（ndjson，追加写）。
// 真实生产环境建议换成消息队列 / Redis Stream，这里用本地文件保证重启后可回放。
type EventLog struct {
	mu sync.Mutex
}

func (e *EventLog) Append(path string, ev json.RawMessage) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(append(ev, '\n'))
	return err
}

func (s *Store) EventsPath(id string) string { return filepath.Join(s.taskDir(id), "events.ndjson") }

func (s *Store) ListTasks() ([]*Task, error) {
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return nil, err
	}
	var out []*Task
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		t, err := s.LoadTask(e.Name())
		if err != nil {
			continue
		}
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}

// Recover 处理网关重启后的“孤儿任务”：上次进程里 running 的任务不会有结果了，标记为 failed。
func (s *Store) Recover() (int, error) {
	tasks, err := s.ListTasks()
	if err != nil {
		return 0, err
	}
	n := 0
	for _, t := range tasks {
		if t.Status == StatusRunning || t.Status == StatusQueued {
			now := time.Now()
			t.Status = StatusFailed
			t.Error = "gateway restarted while task was in flight"
			t.FinishedAt = &now
			if err := s.SaveTask(t); err == nil {
				n++
			}
		}
	}
	return n, nil
}
