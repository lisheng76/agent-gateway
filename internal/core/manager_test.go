package core

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/example/agent-gateway/internal/adapter"
	"github.com/example/agent-gateway/internal/config"
)

// testAdapter：可控的假 agent，用于验证生命周期逻辑（不需要真实 CLI）。
type testAdapter struct {
	name  string
	delay time.Duration
	hang  bool
	fail  bool
}

func (a *testAdapter) Name() string { return a.name }

func (a *testAdapter) Run(ctx context.Context, req *adapter.RunRequest) (*adapter.RunResult, error) {
	res := &adapter.RunResult{}
	emit := func(ev adapter.Event) {
		ev.Seq = len(res.Events)
		res.Events = append(res.Events, ev)
		adapter.Emit(ctx, ev)
	}
	emit(adapter.Event{Type: adapter.EventLog, Text: "start"})
	if a.hang {
		select {
		case <-ctx.Done():
			emit(adapter.Event{Type: adapter.EventError, Err: ctx.Err().Error()})
			return res, ctx.Err()
		case <-time.After(10 * time.Second):
		}
	}
	for i := 0; i < 3; i++ {
		select {
		case <-ctx.Done():
			emit(adapter.Event{Type: adapter.EventError, Err: ctx.Err().Error()})
			return res, ctx.Err()
		case <-time.After(a.delay):
		}
		emit(adapter.Event{Type: adapter.EventText, Text: "chunk"})
	}
	if a.fail {
		res.ExitCode = 2
		emit(adapter.Event{Type: adapter.EventError, Err: "agent exited with code 2"})
		return res, nil
	}
	res.Output = "chunkchunkchunk"
	emit(adapter.Event{Type: adapter.EventResult, Text: "ok"})
	return res, nil
}

func newTestManager(t *testing.T, mut func(*config.Config)) (*Manager, *adapter.Registry) {
	t.Helper()
	dir := t.TempDir()
	cfg := config.Default()
	cfg.WorkspaceRoot = dir
	cfg.AgentsFile = filepath.Join(dir, "agents.json")
	if mut != nil {
		mut(&cfg)
	}
	reg := adapter.NewRegistry()
	reg.Register(&adapter.EchoAdapter{})
	store, err := NewStore(filepath.Join(dir, "_tasks"))
	if err != nil {
		t.Fatal(err)
	}
	return NewManager(cfg, reg, store), reg
}

func TestSubmitEchoSucceeds(t *testing.T) {
	m, _ := newTestManager(t, nil)
	task, err := m.Submit(SubmitRequest{Agent: "echo", Prompt: "hello"})
	if err != nil {
		t.Fatal(err)
	}
	final, err := m.Wait(context.Background(), task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if final.Status != StatusSucceeded {
		t.Fatalf("want succeeded, got %s (%s)", final.Status, final.Error)
	}
	if final.EventCount == 0 {
		t.Fatal("expected events to be recorded")
	}
	if final.Output == "" {
		t.Fatal("expected output")
	}
	if _, err := os.Stat(filepath.Join(m.cfg.WorkspaceRoot, "sessions", task.SessionID)); err != nil {
		t.Fatalf("session workdir not created: %v", err)
	}
}

func TestUnknownAgent(t *testing.T) {
	m, _ := newTestManager(t, nil)
	_, err := m.Submit(SubmitRequest{Agent: "nope", Prompt: "x"})
	if !errors.Is(err, ErrUnknownAgent) {
		t.Fatalf("want ErrUnknownAgent, got %v", err)
	}
}

func TestTimeout(t *testing.T) {
	m, reg := newTestManager(t, func(c *config.Config) { c.TimeoutSeconds = 1 })
	reg.Register(&testAdapter{name: "hang", hang: true})
	task, err := m.Submit(SubmitRequest{Agent: "hang", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	final, _ := m.Wait(context.Background(), task.ID)
	if final.Status != StatusTimeout {
		t.Fatalf("want timeout, got %s", final.Status)
	}
}

func TestCancel(t *testing.T) {
	m, reg := newTestManager(t, func(c *config.Config) { c.TimeoutSeconds = 30 })
	reg.Register(&testAdapter{name: "hang", hang: true})
	task, err := m.Submit(SubmitRequest{Agent: "hang", Prompt: "x"})
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := m.Cancel(task.ID); err != nil {
		t.Fatal(err)
	}
	final, _ := m.Wait(context.Background(), task.ID)
	if final.Status != StatusCanceled {
		t.Fatalf("want canceled, got %s", final.Status)
	}
	// 终态后再取消 -> ErrTaskNotActive
	if err := m.Cancel(task.ID); !errors.Is(err, ErrTaskNotActive) {
		t.Fatalf("want ErrTaskNotActive, got %v", err)
	}
}

func TestNonZeroExitIsFailure(t *testing.T) {
	m, reg := newTestManager(t, nil)
	reg.Register(&testAdapter{name: "failer", delay: time.Millisecond, fail: true})
	task, _ := m.Submit(SubmitRequest{Agent: "failer", Prompt: "x"})
	final, _ := m.Wait(context.Background(), task.ID)
	if final.Status != StatusFailed || final.ExitCode != 2 {
		t.Fatalf("want failed/2, got %s/%d", final.Status, final.ExitCode)
	}
}

func TestRedaction(t *testing.T) {
	m, _ := newTestManager(t, nil)
	if got := m.redactText("api_key=sk-secret-123 done"); got != "[REDACTED] done" {
		t.Fatalf("redaction failed: %q", got)
	}
}

// TestConcurrentSubscribeClose 是回归测试：
// 订阅者取消订阅与任务终态同时发生，曾经会 panic: close of closed channel。
func TestConcurrentSubscribeClose(t *testing.T) {
	m, reg := newTestManager(t, nil)
	reg.Register(&testAdapter{name: "fast", delay: time.Millisecond})
	for round := 0; round < 20; round++ {
		task, err := m.Submit(SubmitRequest{Agent: "fast", Prompt: "x"})
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sub, err := m.Subscribe(task.ID)
				if err != nil {
					return
				}
				defer sub.Close()
				for range sub.C {
					// 消费直到流结束
				}
			}()
		}
		wg.Wait()
		final, _ := m.Wait(context.Background(), task.ID)
		if final.Status != StatusSucceeded {
			t.Fatalf("round %d: %s", round, final.Status)
		}
	}
}

func TestQueueRespectsMaxConcurrent(t *testing.T) {
	m, reg := newTestManager(t, func(c *config.Config) { c.MaxConcurrent = 1 })
	reg.Register(&testAdapter{name: "fast", delay: 50 * time.Millisecond})
	a, _ := m.Submit(SubmitRequest{Agent: "fast", Prompt: "a"})
	b, _ := m.Submit(SubmitRequest{Agent: "fast", Prompt: "b"})
	fa, _ := m.Wait(context.Background(), a.ID)
	fb, _ := m.Wait(context.Background(), b.ID)
	if fa.Status != StatusSucceeded || fb.Status != StatusSucceeded {
		t.Fatalf("want both succeeded: %s %s", fa.Status, fb.Status)
	}
	if st := m.Stats(); st.Total != 2 || st.Succeeded != 2 {
		t.Fatalf("unexpected stats: %+v", st)
	}
	// 验证两者没有并行：两个执行区间 [started, finished] 不能重叠。
	// 注意 max_concurrent=1 只保证互斥，不保证 a 先跑（谁先抢到配额是随机的）。
	if fa.StartedAt != nil && fa.FinishedAt != nil && fb.StartedAt != nil && fb.FinishedAt != nil {
		overlap := fa.StartedAt.Before(*fb.FinishedAt) && fb.StartedAt.Before(*fa.FinishedAt)
		if overlap {
			t.Fatalf("max_concurrent=1 violated: intervals overlap (a %s→%s, b %s→%s)",
				fa.StartedAt.Format("15:04:05.000000"), fa.FinishedAt.Format("15:04:05.000000"),
				fb.StartedAt.Format("15:04:05.000000"), fb.FinishedAt.Format("15:04:05.000000"))
		}
	} else {
		t.Fatalf("missing started_at/finished_at: a=%+v b=%+v", fa, fb)
	}
}

func TestRecoverOrphanTasks(t *testing.T) {
	dir := t.TempDir()
	store, err := NewStore(filepath.Join(dir, "_tasks"))
	if err != nil {
		t.Fatal(err)
	}
	orphan := &Task{ID: "task_orphan", Agent: "echo", Status: StatusRunning}
	if err := store.SaveTask(orphan); err != nil {
		t.Fatal(err)
	}
	n, err := store.Recover()
	if err != nil || n != 1 {
		t.Fatalf("recover: n=%d err=%v", n, err)
	}
	got, _ := store.LoadTask("task_orphan")
	if got.Status != StatusFailed || got.FinishedAt == nil {
		t.Fatalf("orphan not marked failed: %+v", got)
	}
}
