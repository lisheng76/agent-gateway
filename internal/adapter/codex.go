package adapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/creack/pty"

	"github.com/example/agent-gateway/internal/config"
)

// ExecAdapter 通过子进程执行一个智能体 CLI，是「接任意 CLI」的主力。
//
// 隔离要点：
//   - SysProcAttr{Setpgid: true}：子进程独立进程组，超时/取消按组杀，不留孤儿；
//   - 环境变量由核心层过滤后传入（最小集合），不继承宿主机全部环境；
//   - 输出按「字节块」消费而非按行，逐 token 吐字的 CLI 也能实时流式。
type ExecAdapter struct {
	spec   config.AgentSpec
	lookup func(string) (string, error)
}

func NewExecAdapter(spec config.AgentSpec) *ExecAdapter {
	return &ExecAdapter{spec: spec, lookup: exec.LookPath}
}

func (a *ExecAdapter) Name() string { return a.spec.Name }

// BuildArgs 渲染参数模板：{{prompt}} / {{session_id}} / {{task_id}} 会被原样替换
// （不做任何 shell 展开，因此 prompt 里的引号、分号、$() 都是普通字符）。
func (a *ExecAdapter) BuildArgs(prompt, sessionID, taskID string) []string {
	repl := strings.NewReplacer(
		"{{prompt}}", prompt,
		"{{session_id}}", sessionID,
		"{{task_id}}", taskID,
	)
	args := make([]string, 0, len(a.spec.Args))
	placed := false
	for _, raw := range a.spec.Args {
		if strings.Contains(raw, "{{prompt}}") {
			placed = true
		}
		args = append(args, repl.Replace(raw))
	}
	if a.spec.PromptVia == "arg" && !placed {
		args = append(args, prompt)
		placed = true
	}
	return args
}

func (a *ExecAdapter) Run(ctx context.Context, req *RunRequest) (*RunResult, error) {
	args := a.BuildArgs(req.Prompt, req.SessionID, req.TaskID)
	if a.spec.Pty {
		return a.runWithPty(ctx, req, args)
	}
	return a.runPlain(ctx, req, args)
}

// runPlain 是最常用的路径：stdin / stdout / stderr 三个管道。
func (a *ExecAdapter) runPlain(ctx context.Context, req *RunRequest, args []string) (*RunResult, error) {
	cmd := exec.Command(a.lookupPath(), args...)
	cmd.Dir = req.Workdir
	cmd.Env = append(append([]string{}, req.Env...), a.spec.Env...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, fmt.Errorf("stdin pipe: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, fmt.Errorf("stderr pipe: %w", err)
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start %s: %w", a.spec.Command, err)
	}

	collector := newCollector(ctx, a.spec.InputFormat)
	feedErr := make(chan error, 1)
	go func() { // 喂 prompt
		defer stdin.Close()
		if a.spec.PromptVia != "stdin" {
			feedErr <- nil
			return
		}
		text := req.Prompt
		if !strings.HasSuffix(text, "\n") {
			text += "\n"
		}
		_, err := io.WriteString(stdin, text)
		feedErr <- err
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); collector.consumeLog(stderr) }() // stderr -> log
	go func() { defer wg.Done(); collector.consume(stdout) }()    // stdout -> text/tool
	return a.wait(ctx, cmd, collector, &wg, feedErr)
}

// runWithPty 用伪终端执行，兼容那些读 /dev/tty、或检测 isatty 才肯干活的 CLI。
// 代价：PTY 会把 stderr 合并进 stdout，且输出带终端转义序列（这里做基础清理）。
func (a *ExecAdapter) runWithPty(ctx context.Context, req *RunRequest, args []string) (*RunResult, error) {
	cmd := exec.Command(a.lookupPath(), args...)
	cmd.Dir = req.Workdir
	cmd.Env = append(append([]string{}, req.Env...), a.spec.Env...)
	cmd.Env = append(cmd.Env, "TERM=xterm-256color")

	// pty.StartWithSize 自己会设 Setsid/Setctty；不要和 Setpgid 混用
	tty, err := pty.StartWithSize(cmd, &pty.Winsize{Rows: 40, Cols: 160})
	if err != nil {
		return nil, fmt.Errorf("pty start %s: %w", a.spec.Command, err)
	}
	defer tty.Close()

	collector := newCollector(ctx, a.spec.InputFormat)
	feedErr := make(chan error, 1)
	go func() {
		if a.spec.PromptVia != "stdin" {
			feedErr <- nil
			return
		}
		text := req.Prompt + "\n"
		_, err := io.WriteString(tty, text)
		feedErr <- err
	}()

	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); collector.consume(tty) }() // PTY 只有一个流
	return a.wait(ctx, cmd, collector, &wg, feedErr)
}

// wait 等待子进程退出；ctx 取消时杀整个进程组。
func (a *ExecAdapter) wait(ctx context.Context, cmd *exec.Cmd, collector *collector, wg *sync.WaitGroup, feedErr <-chan error) (*RunResult, error) {
	res := &RunResult{}
	waitCh := make(chan error, 1)
	go func() { waitCh <- cmd.Wait() }()

	var waitErr error
	select {
	case waitErr = <-waitCh:
	case <-ctx.Done():
		killGroup(cmd, syscall.SIGKILL)
		<-waitCh
		wg.Wait()
		res.ExitCode = -1
		res.Output = collector.snapshot()
		res.Events = collector.events()
		collector.emit(Event{Type: EventError, Err: ctx.Err().Error()})
		return res, ctx.Err()
	}
	wg.Wait()
	<-feedErr

	res.Output = collector.snapshot()
	res.Events = collector.events()
	res.ExitCode = 0
	if waitErr != nil {
		res.ExitCode = exitCode(waitErr)
		collector.emit(Event{Type: EventError, Err: fmt.Sprintf("agent exited with code %d", res.ExitCode)})
		return res, nil
	}
	if collector.sawResult {
		collector.emit(Event{Type: EventResult, Text: fmt.Sprintf("exit 0, %d bytes", len(res.Output))})
	}
	return res, nil
}

func (a *ExecAdapter) lookupPath() string {
	if a.lookup != nil {
		if p, err := a.lookup(a.spec.Command); err == nil {
			return p
		}
	}
	return a.spec.Command
}

// ---------- collector：把任意字节流翻译成统一事件 ----------

// collector 负责消费子进程输出并产生事件。
// 关键设计：按「字节块」读取，而不是 bufio.Scanner 按行读——
// 逐 token 吐字、长时间不换行的 CLI 也能实时流式，不会被攒到换行才推送。
type collector struct {
	ctx         context.Context
	inputFormat string
	mu          sync.Mutex
	out         bytes.Buffer
	evs         []Event
	sawResult   bool
	tail        []byte // stream-json 模式下半行缓冲
}

const maxBufferedOutput = 4 << 20 // 输出内存上限 4MB

func newCollector(ctx context.Context, inputFormat string) *collector {
	return &collector{ctx: ctx, inputFormat: inputFormat}
}

func (c *collector) emit(ev Event) {
	c.mu.Lock()
	ev.Seq = len(c.evs)
	c.evs = append(c.evs, ev)
	c.mu.Unlock()
	Emit(c.ctx, ev)
}

func (c *collector) appendOut(s string) {
	c.mu.Lock()
	if c.out.Len() < maxBufferedOutput {
		c.out.WriteString(s)
	}
	c.mu.Unlock()
}

func (c *collector) snapshot() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.out.String()
}

func (c *collector) events() []Event {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Event{}, c.evs...)
}

func (c *collector) setSawResult() {
	c.mu.Lock()
	c.sawResult = true
	c.mu.Unlock()
}

// consume 消费 stdout（或 PTY 合并流）：按 input_format 解析成 text / tool / result 事件。
func (c *collector) consume(r io.Reader) {
	buf := make([]byte, 16*1024)
	stream := false
	for {
		n, err := r.Read(buf)
		if n > 0 {
			chunk := buf[:n]
			if !stream {
				stream = c.isStreamJSON(chunk)
			}
			if stream {
				c.consumeStreamJSON(chunk)
			} else {
				text := sanitizeTTY(string(chunk))
				c.appendOut(text)
				c.emit(Event{Type: EventText, Text: text})
			}
		}
		if err != nil {
			break
		}
	}
	if stream {
		c.flushTail() // 末尾可能没有换行的最后一行
	}
}

// consumeLog 消费 stderr：一律当作 log 事件。
func (c *collector) consumeLog(r io.Reader) {
	buf := make([]byte, 16*1024)
	var line []byte
	for {
		n, err := r.Read(buf)
		if n > 0 {
			line = append(line, buf[:n]...)
			for {
				i := bytes.IndexByte(line, '\n')
				if i < 0 {
					break
				}
				text := sanitizeTTY(string(line[:i]))
				c.appendOut(text + "\n")
				c.emit(Event{Type: EventLog, Text: text})
				line = line[i+1:]
			}
		}
		if err != nil {
			break
		}
	}
	if len(line) > 0 {
		text := sanitizeTTY(string(line))
		c.appendOut(text + "\n")
		c.emit(Event{Type: EventLog, Text: text})
	}
}

// isStreamJSON 通过首个非空字符判断上游是不是 NDJSON 协议（只在开头判断一次）。
func (c *collector) isStreamJSON(chunk []byte) bool {
	if c.inputFormat != "stream-json" {
		return false
	}
	for _, b := range chunk {
		if b == ' ' || b == '\n' || b == '\r' || b == '\t' {
			continue
		}
		return b == '{'
	}
	return true
}

// consumeStreamJSON 按行解析 NDJSON；跨 chunk 的半行留在 tail 里等下一块。
func (c *collector) consumeStreamJSON(chunk []byte) {
	c.tail = append(c.tail, chunk...)
	for {
		i := bytes.IndexByte(c.tail, '\n')
		if i < 0 {
			break
		}
		c.handleJSONLine(string(c.tail[:i]))
		c.tail = c.tail[i+1:]
	}
}

func (c *collector) flushTail() {
	if len(c.tail) > 0 {
		c.handleJSONLine(string(c.tail))
		c.tail = nil
	}
}

func (c *collector) handleJSONLine(line string) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return
	}
	evs, ok := parseStreamJSON(trimmed)
	if !ok {
		// 不是 JSON 的一行：按普通文本兜底
		c.appendOut(line + "\n")
		c.emit(Event{Type: EventText, Text: line + "\n"})
		return
	}
	for _, e := range evs {
		if e.Type == EventText {
			c.appendOut(e.Text)
		}
		if e.Type == EventResult {
			c.setSawResult()
		}
		c.emit(e)
	}
}

var ansi = func() *strings.Replacer {
	return strings.NewReplacer("\r\n", "\n", "\r", "")
}()

// sanitizeTTY 去掉常见终端控制序列（PTY 输出里会有 \r、光标控制、颜色码）。
func sanitizeTTY(s string) string {
	if !strings.ContainsAny(s, "\r\x1b") {
		return s
	}
	s = ansi.Replace(s)
	if !strings.ContainsRune(s, 0x1b) {
		return s
	}
	var b strings.Builder
	skip := false
	for _, r := range s {
		switch {
		case r == 0x1b:
			skip = true
		case skip && (r >= 0x40 && r <= 0x7e):
			skip = false
		case skip:
			// 参数位，丢弃
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

// ---------- EchoAdapter：内置假 agent，用于本地联调 / 测试，不需要任何外部 CLI ----------

type EchoAdapter struct{}

func (e *EchoAdapter) Name() string { return "echo" }

func (e *EchoAdapter) Run(ctx context.Context, req *RunRequest) (*RunResult, error) {
	res := &RunResult{}
	emit := func(ev Event) {
		ev.Seq = len(res.Events)
		res.Events = append(res.Events, ev)
		Emit(ctx, ev)
	}
	emit(Event{Type: EventLog, Text: "echo agent starting, workdir=" + req.Workdir})
	lines := []string{
		"prompt received: " + req.Prompt,
		"thinking...",
		"done. this is the echo agent output.",
	}
	for i, l := range lines {
		select {
		case <-ctx.Done():
			emit(Event{Type: EventError, Err: ctx.Err().Error()})
			return res, ctx.Err()
		case <-time.After(120 * time.Millisecond):
		}
		emit(Event{Type: EventText, Text: l + "\n"})
		if i == 0 {
			emit(Event{Type: EventTool, Tool: "Read"})
		}
	}
	emit(Event{Type: EventResult, Text: "exit 0 (echo)"})
	res.Output = strings.Join(lines, "\n") + "\n"
	return res, nil
}

// ---------- 进程组 / 退出码工具 ----------

// WithEventSink 把事件回调注入 ctx（核心层用它在执行过程中实时推流）。
func WithEventSink(ctx context.Context, sink func(Event)) context.Context {
	return context.WithValue(ctx, eventSinkCtxKey{}, sink)
}

func killGroup(cmd *exec.Cmd, sig syscall.Signal) {
	if cmd.Process == nil {
		return
	}
	// 负号 = 整个进程组（agent 派生的子进程一起收掉）
	err := syscall.Kill(-cmd.Process.Pid, sig)
	if err != nil && !errors.Is(err, syscall.ESRCH) {
		_ = cmd.Process.Kill()
	}
	_ = cmd.Process.Kill() // 兜底（PTY / 非组长场景）
}

func exitCode(err error) int {
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode()
	}
	if err == nil {
		return 0
	}
	return 1
}

// parseStreamJSON 兼容 Claude Code / Codex / Gemini CLI 风格的 NDJSON 事件流：
//
//	{"type":"assistant","message":{"content":[{"type":"text","text":"..."},{"type":"tool_use","name":"Bash"}]}}
//	{"type":"result","subtype":"success","result":"..."}
//	{"type":"item.completed","item":{"type":"agent_message","text":"..."}}   // Codex 风格
//
// 第二个返回值是 false 表示这一行不是可识别的 JSON 事件，调用方按普通文本兜底。
func parseStreamJSON(line string) ([]Event, bool) {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" || trimmed[0] != '{' {
		return nil, false
	}
	var raw struct {
		Type    string `json:"type"`
		Subtype string `json:"subtype"`
		Result  string `json:"result"`
		Message struct {
			Content []struct {
				Type string `json:"type"`
				Text string `json:"text"`
				Name string `json:"name"`
			} `json:"content"`
		} `json:"message"`
		// Codex CLI 风格：{"type":"item.completed","item":{"type":"agent_message","text":"..."}}
		Item struct {
			Type    string `json:"type"`
			Text    string `json:"text"`
			Name    string `json:"name"`
			Command string `json:"command"`
		} `json:"item"`
	}
	if err := json.Unmarshal([]byte(trimmed), &raw); err != nil {
		return nil, false
	}

	switch raw.Type {
	case "assistant", "message":
		var evs []Event
		for _, c := range raw.Message.Content {
			switch c.Type {
			case "text":
				if c.Text != "" {
					evs = append(evs, Event{Type: EventText, Text: c.Text})
				}
			case "tool_use":
				evs = append(evs, Event{Type: EventTool, Tool: c.Name})
			}
		}
		if len(evs) == 0 {
			return nil, false
		}
		return evs, true
	case "result":
		ev := Event{Type: EventResult, Summary: raw.Subtype}
		if raw.Subtype != "" && raw.Subtype != "success" {
			ev.Type = EventError
			ev.Err = "result subtype: " + raw.Subtype
		}
		if raw.Result != "" {
			ev.Text = raw.Result
		}
		return []Event{ev}, true
	case "item.completed":
		switch raw.Item.Type {
		case "agent_message", "reasoning":
			if raw.Item.Text != "" {
				return []Event{{Type: EventText, Text: raw.Item.Text}}, true
			}
		case "command_execution", "tool_call":
			name := raw.Item.Name
			if name == "" {
				name = raw.Item.Command
			}
			if name == "" {
				name = "command"
			}
			return []Event{{Type: EventTool, Tool: name}}, true
		}
		return nil, false
	case "system", "user", "thread.started", "turn.started", "turn.completed":
		return []Event{{Type: EventLog, Text: trimmed}}, true
	}
	return nil, false
}
