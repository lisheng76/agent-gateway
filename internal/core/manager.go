package core

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/example/agent-gateway/internal/adapter"
	"github.com/example/agent-gateway/internal/config"
)

var (
	ErrUnknownAgent   = errors.New("unknown agent")
	ErrInvalidSession = errors.New("invalid session_id")
	ErrTaskNotFound   = errors.New("task not found")
	ErrTaskNotActive  = errors.New("task not active")
)

// maxReplayEvents 限制订阅时的历史回放条数，避免一个超长任务把内存/带宽打爆。
const maxReplayEvents = 2000

// Manager 管理所有任务：并发配额、超时、取消、事件扇出（多订阅者）。
//
// 并发约定（重要）：
//   - taskState.mu 保护 task 的所有字段、history、subs、closed；
//   - 对订阅 channel 的所有 send 与 close 都必须持有 st.mu，且 send 一律非阻塞
//     （select/default）。这样不可能出现「向已关闭 channel 发送」或阻塞 agent 的慢消费者。
type Manager struct {
	cfgMu    sync.RWMutex
	cfg      config.Config
	registry *adapter.Registry
	store    *Store
	events   *EventLog
	redact   []*regexp.Regexp

	mu       sync.RWMutex
	tasks    map[string]*taskState
	lim      *limiter       // 并发配额；满了就排队（可运行时调整）
	sessions map[string]int // session_id -> 已完成轮数（用于多轮续接判断）
	sessMu   sync.Mutex

	startedAt time.Time
	total     atomic.Int64
	succeeded atomic.Int64
	failed    atomic.Int64
	canceled  atomic.Int64
	timedOut  atomic.Int64
}

type taskState struct {
	task   *Task
	cancel context.CancelFunc
	done   chan struct{}

	mu      sync.Mutex
	history []adapter.Event
	subs    map[int]chan adapter.Event
	subSeq  int
	closed  map[chan adapter.Event]bool
}

func NewManager(cfg config.Config, reg *adapter.Registry, store *Store) *Manager {
	m := &Manager{
		cfg:       cfg,
		registry:  reg,
		store:     store,
		events:    &EventLog{},
		tasks:     map[string]*taskState{},
		sessions:  map[string]int{},
		lim:       newLimiter(cfg.MaxConcurrent),
		startedAt: time.Now().UTC(),
	}
	for _, p := range cfg.RedactPatterns {
		if re, err := regexp.Compile(p); err == nil {
			m.redact = append(m.redact, re)
		}
	}
	if n, err := store.Recover(); err == nil && n > 0 {
		fmt.Fprintf(os.Stderr, "recovered %d orphan task(s) from previous run\n", n)
	}
	return m
}

func newID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + "_" + hex.EncodeToString(b)
}

// ---------- 提交与执行 ----------

// Submit 创建任务并立即开始执行（并发配额满时在后台排队）。
func (m *Manager) Submit(req SubmitRequest) (*Task, error) {
	ag, ok := m.registry.Get(req.Agent)
	if !ok {
		return nil, fmt.Errorf("%w: %s (available: %s)", ErrUnknownAgent, req.Agent, strings.Join(m.registry.Names(), ","))
	}
	task := &Task{
		ID:        newID("task"),
		Agent:     ag.Name(),
		SessionID: req.SessionID,
		Prompt:    req.Prompt,
		Status:    StatusQueued,
		CreatedAt: time.Now().UTC(),
	}
	if task.SessionID == "" {
		task.SessionID = newID("sess")
	}
	workdir, err := m.prepareWorkdir(task.SessionID)
	if err != nil {
		return nil, err
	}
	task.Workdir = workdir

	cfgNow := m.currentConfig()
	timeout := cfgNow.DefaultTimeout
	if timeout <= 0 {
		if cfgNow.TimeoutSeconds > 0 {
			timeout = time.Duration(cfgNow.TimeoutSeconds) * time.Second
		} else {
			timeout = 10 * time.Minute
		}
	}
	if req.TimeoutSeconds > 0 {
		timeout = time.Duration(req.TimeoutSeconds) * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)

	st := &taskState{
		task:   task,
		cancel: cancel,
		done:   make(chan struct{}),
		subs:   map[int]chan adapter.Event{},
		closed: map[chan adapter.Event]bool{},
	}
	m.mu.Lock()
	m.tasks[task.ID] = st
	m.mu.Unlock()
	if err := m.store.SaveTask(task); err != nil {
		cancel()
		return nil, err
	}

	// 同一 session 的第 2 次及以后的任务：走续接（如果适配器支持）
	continueTurn := m.turnFor(task.SessionID) > 0 && adapter.SupportsContinue(ag)

	cp := *task // 必须在启动 goroutine 之前拷贝：run() 会立刻修改 task 字段

	go m.run(ctx, st, ag, req, timeout, continueTurn)
	return &cp, nil
}

func (m *Manager) run(ctx context.Context, st *taskState, ag adapter.Adapter, req SubmitRequest, timeout time.Duration, continueTurn bool) {
	defer close(st.done)
	defer st.cancel()

	var runStarted time.Time
	// 并发配额：满则在此排队（受同一个 ctx 超时约束，排队超时也判 timeout）
	if err := m.lim.acquire(ctx); err != nil {
		m.finish(st, StatusTimeout, -1, "timed out while queued", time.Time{})
		return
	}
	defer m.lim.release()

	now := time.Now().UTC()
	st.update(func(t *Task) {
		t.StartedAt = &now
		t.Status = StatusRunning
	})
	runStarted = time.Now()
	_ = m.store.SaveTask(st.snapshot())

	sink := func(ev adapter.Event) {
		ev.Text = m.redactText(ev.Text)
		m.publish(st, ev)
	}
	runCtx := adapter.WithEventSink(ctx, sink)

	runReq := &adapter.RunRequest{
		TaskID:    st.task.ID,
		Agent:     ag.Name(),
		SessionID: st.task.SessionID,
		Prompt:    req.Prompt,
		Workdir:   st.task.Workdir,
		Env:       sanitizeEnv(os.Environ()), // 最小环境变量，不泄漏宿主机凭证
		Timeout:   int(timeout / time.Second),
	}
	var res *adapter.RunResult
	var err error
	if continueTurn {
		if c, ok := ag.(adapter.Continuable); ok {
			res, err = c.Continue(runCtx, runReq)
		} else {
			res, err = ag.Run(runCtx, runReq)
		}
	} else {
		res, err = ag.Run(runCtx, runReq)
	}
	m.countTurn(st.task.SessionID)
	if res != nil {
		out := m.redactText(truncate(res.Output, m.currentConfig().MaxOutputBytes))
		st.update(func(t *Task) {
			t.Output = out
			t.ExitCode = res.ExitCode
		})
	}
	exitCode := 0
	st.update(func(t *Task) { exitCode = t.ExitCode })

	switch {
	case err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded):
		m.finish(st, StatusTimeout, -1, "task timeout: "+timeout.String(), runStarted)
	case err != nil && errors.Is(ctx.Err(), context.Canceled):
		m.finish(st, StatusCanceled, -1, "canceled by user", runStarted)
	case err != nil:
		m.finish(st, StatusFailed, -1, err.Error(), runStarted)
	case exitCode != 0:
		m.finish(st, StatusFailed, exitCode, fmt.Sprintf("agent exited with code %d", exitCode), runStarted)
	default:
		m.finish(st, StatusSucceeded, 0, "", runStarted)
	}
}

// finish 落终态、关闭所有订阅 channel（只关一次）。
func (m *Manager) finish(st *taskState, status Status, exitCode int, errMsg string, runStarted time.Time) {
	now := time.Now().UTC()
	st.mu.Lock()
	st.task.Status = status
	st.task.ExitCode = exitCode
	st.task.Error = errMsg
	st.task.FinishedAt = &now
	st.task.EventCount = len(st.history)
	// 哪些文件被 agent 改了：用运行起始时间做 mtime 对比
	if !runStarted.IsZero() {
		st.task.ChangedFiles = m.ChangedSince(st.task.SessionID, runStarted)
	}
	// 净结果：优先 stream-json 的 result，其次整段 stdout
	if st.task.Response == "" {
		st.task.Response = strings.TrimSpace(st.task.Output)
	}
	for _, ch := range st.subs {
		if !st.closed[ch] {
			st.closed[ch] = true
			close(ch)
		}
	}
	st.subs = map[int]chan adapter.Event{}
	snap := *st.task
	st.mu.Unlock()

	m.total.Add(1)
	switch status {
	case StatusSucceeded:
		m.succeeded.Add(1)
	case StatusFailed:
		m.failed.Add(1)
	case StatusCanceled:
		m.canceled.Add(1)
	case StatusTimeout:
		m.timedOut.Add(1)
	}
	_ = m.store.SaveTask(&snap)
}

// publish 把事件广播给所有订阅者并落盘。全程持锁 + 非阻塞发送，慢消费者不会拖慢 agent。
func (m *Manager) publish(st *taskState, ev adapter.Event) {
	st.mu.Lock()
	// 只认「协议级」的 result 事件（stream-json 的 result 会带 summary=subtype）。
	// 适配器自己合成的 result（如 "exit 0, 91 bytes"）只是状态，不能当回话内容。
	if ev.Type == adapter.EventResult && ev.Summary != "" && ev.Text != "" {
		st.task.Response = ev.Text
	}
	ev.Seq = len(st.history)
	st.history = append(st.history, ev)
	for _, ch := range st.subs {
		if st.closed[ch] {
			continue
		}
		select {
		case ch <- ev:
		default: // 缓冲区满：丢弃该订阅者的增量（客户端可重连并回放）
		}
	}
	st.mu.Unlock()

	if b, err := json.Marshal(ev); err == nil {
		_ = m.events.Append(m.store.EventsPath(st.task.ID), b)
	}
}

// ---------- 订阅 ----------

// Subscription 是一次事件订阅；C 关闭代表流结束（任务终态或主动 Close）。
type Subscription struct {
	C         <-chan adapter.Event
	closeOnce sync.Once
	doClose   func()
}

func (s *Subscription) Close() { s.closeOnce.Do(s.doClose) }

// Subscribe 订阅任务事件流：先回放历史，再推增量；任务终态时关闭 channel。
func (m *Manager) Subscribe(taskID string) (*Subscription, error) {
	st, err := m.get(taskID)
	if err != nil {
		return nil, err
	}

	st.mu.Lock()
	history := st.history
	if len(history) > maxReplayEvents {
		history = history[len(history)-maxReplayEvents:]
	}
	// 缓冲区按「历史条数 + 余量」分配，保证回放不丢事件
	ch := make(chan adapter.Event, len(history)+256)
	for _, ev := range history {
		ch <- ev // 刚创建的 channel 必然有空位，不会阻塞
	}
	sub := &Subscription{C: ch}
	terminal := st.task.Status.Terminal()
	if terminal {
		st.closed[ch] = true
		close(ch) // 历史已全部入队，直接结束
		st.mu.Unlock()
		sub.doClose = func() {}
		return sub, nil
	}
	st.subSeq++
	id := st.subSeq
	st.subs[id] = ch
	st.mu.Unlock()

	sub.doClose = func() {
		st.mu.Lock()
		delete(st.subs, id)
		if !st.closed[ch] {
			st.closed[ch] = true
			close(ch)
		}
		st.mu.Unlock()
	}
	return sub, nil
}

// ReplayFromLog 从 events.ndjson 回放（进程重启后 SSE 重连也能续上）。
func (m *Manager) ReplayFromLog(taskID string) ([]adapter.Event, error) {
	b, err := os.ReadFile(m.store.EventsPath(taskID))
	if err != nil {
		return nil, err
	}
	var out []adapter.Event
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		if line == "" {
			continue
		}
		var ev adapter.Event
		if err := json.Unmarshal([]byte(line), &ev); err == nil {
			out = append(out, ev)
		}
	}
	return out, nil
}

// ---------- 查询 / 控制 ----------

// update 在锁内修改 task 字段。
func (st *taskState) update(fn func(*Task)) {
	st.mu.Lock()
	defer st.mu.Unlock()
	fn(st.task)
}

// snapshot 返回 task 的线程安全副本。
func (st *taskState) snapshot() *Task {
	st.mu.Lock()
	defer st.mu.Unlock()
	cp := *st.task
	return &cp
}

func (m *Manager) get(id string) (*taskState, error) {
	m.mu.RLock()
	st, ok := m.tasks[id]
	m.mu.RUnlock()
	if !ok {
		return nil, ErrTaskNotFound
	}
	return st, nil
}

func (m *Manager) Get(id string) (*Task, error) {
	st, err := m.get(id)
	if err != nil {
		return nil, err
	}
	return st.snapshot(), nil
}

func (m *Manager) Events(id string) ([]adapter.Event, error) {
	st, err := m.get(id)
	if err != nil {
		return nil, err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	return append([]adapter.Event{}, st.history...), nil
}

func (m *Manager) Cancel(id string) error {
	st, err := m.get(id)
	if err != nil {
		return err
	}
	st.mu.Lock()
	terminal := st.task.Status.Terminal()
	cancel := st.cancel
	st.mu.Unlock()
	if terminal || cancel == nil {
		return ErrTaskNotActive
	}
	cancel() // 取消 ctx -> 适配器杀掉整个进程组
	return nil
}

// Wait 等待任务终态（或 ctx 结束）。
func (m *Manager) Wait(ctx context.Context, id string) (*Task, error) {
	st, err := m.get(id)
	if err != nil {
		return nil, err
	}
	select {
	case <-st.done:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return m.Get(id)
}

func (m *Manager) List() []*Task {
	m.mu.RLock()
	states := make([]*taskState, 0, len(m.tasks))
	for _, st := range m.tasks {
		states = append(states, st)
	}
	m.mu.RUnlock()
	out := make([]*Task, 0, len(states))
	for _, st := range states {
		out = append(out, st.snapshot())
	}
	return out
}

// Stats 运行指标快照。
type Stats struct {
	Total     int64     `json:"total"`
	Succeeded int64     `json:"succeeded"`
	Failed    int64     `json:"failed"`
	Canceled  int64     `json:"canceled"`
	Timeout   int64     `json:"timeout"`
	InFlight  int       `json:"in_flight"`
	Waiting   int       `json:"waiting"`
	MaxConc   int       `json:"max_concurrent"`
	StartedAt time.Time `json:"started_at"`
}

func (m *Manager) Stats() Stats {
	inFlight, limit, waiting := m.lim.stats()
	return Stats{
		Total:     m.total.Load(),
		Succeeded: m.succeeded.Load(),
		Failed:    m.failed.Load(),
		Canceled:  m.canceled.Load(),
		Timeout:   m.timedOut.Load(),
		InFlight:  inFlight,
		MaxConc:   limit,
		Waiting:   waiting,
		StartedAt: m.startedAt,
	}
}

// SessionDir 返回（必要时创建）会话工作目录。
func (m *Manager) SessionDir(sessionID string) (string, error) {
	return m.prepareWorkdir(sessionID)
}

// prepareWorkdir 为会话创建隔离目录：<workspace_root>/sessions/<session_id>
func (m *Manager) prepareWorkdir(sessionID string) (string, error) {
	// 先校验、后建目录：MkdirAll 之前就要挡住 ../ 和绝对路径，
	// 否则 session_id 能在外层目录里创建任意路径。
	if !validSessionID(sessionID) {
		return "", fmt.Errorf("%w: %q", ErrInvalidSession, sessionID)
	}
	dir := filepath.Join(m.cfg.WorkspaceRoot, "sessions", sessionID)
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	root, _ := filepath.Abs(filepath.Join(m.cfg.WorkspaceRoot, "sessions"))
	if !strings.HasPrefix(abs, root+string(filepath.Separator)) {
		return "", errors.New("workdir escapes workspace root")
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return "", err
	}
	return abs, nil
}

// validSessionID 只允许字母数字、下划线、连字符，长度 1..64。
// 这样 session_id 永远只能落在 sessions/ 下面一层，不可能穿越。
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

func (m *Manager) currentConfig() config.Config {
	m.cfgMu.RLock()
	defer m.cfgMu.RUnlock()
	return m.cfg
}

func (m *Manager) redactText(s string) string {
	m.cfgMu.RLock()
	rules := append([]*regexp.Regexp{}, m.redact...)
	m.cfgMu.RUnlock()
	for _, re := range rules {
		s = re.ReplaceAllString(s, "[REDACTED]")
	}
	return s
}

func truncate(s string, max int) string {
	if max <= 0 || len(s) <= max {
		return s
	}
	return s[:max] + fmt.Sprintf("\n...[truncated, %d bytes total]", len(s))
}

// sanitizeEnv 只保留执行 agent 必需的最小环境变量，丢弃宿主机上的云凭证 / API key。
func sanitizeEnv(environ []string) []string {
	keep := map[string]bool{
		"PATH": true, "HOME": true, "USER": true, "LANG": true, "TZ": true,
		"TERM": true, "TMPDIR": true, "SHELL": true,
	}
	var out []string
	for _, kv := range environ {
		k, _, _ := strings.Cut(kv, "=")
		if keep[k] {
			out = append(out, kv)
		}
	}
	return out
}

// SubmitRequest 是提交任务的入参。
type SubmitRequest struct {
	Agent          string `json:"agent"`
	Prompt         string `json:"prompt"`
	SessionID      string `json:"session_id"`
	TimeoutSeconds int    `json:"timeout_seconds"`
}

// ---------- 多轮会话计数 ----------

// turnFor 返回该 session 已经跑过的轮数（0 = 还没跑过，用首轮参数）。
func (m *Manager) turnFor(sessionID string) int {
	m.sessMu.Lock()
	defer m.sessMu.Unlock()
	return m.sessions[sessionID]
}

// countTurn 记录一轮执行（任务终态时调用，成功失败都算一轮：对话历史已经被推进了）。
func (m *Manager) countTurn(sessionID string) {
	m.sessMu.Lock()
	m.sessions[sessionID]++
	m.sessMu.Unlock()
}

// SetConcurrency 运行时调整并发上限（立即生效，排队中的任务会被立刻放行）。
func (m *Manager) SetConcurrency(n int) {
	if n <= 0 {
		return
	}
	m.lim.SetLimit(n)
	m.cfgMu.Lock()
	m.cfg.MaxConcurrent = n
	m.cfgMu.Unlock()
}

// UpdateSettings 更新运行时配置（超时/脱敏/输出上限）。
// 并发数走 SetConcurrency，避免在这里直接改。
func (m *Manager) UpdateSettings(fn func(*config.Config)) {
	m.cfgMu.Lock()
	defer m.cfgMu.Unlock()
	fn(&m.cfg)
	m.redact = m.redact[:0]
	for _, p := range m.cfg.RedactPatterns {
		if re, err := regexp.Compile(p); err == nil {
			m.redact = append(m.redact, re)
		}
	}
}
