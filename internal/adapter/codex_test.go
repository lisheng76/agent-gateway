package adapter

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/example/agent-gateway/internal/config"
)

// writeScript 在临时目录写一个 shell 脚本，返回可执行路径。
func writeScript(t *testing.T, name, body string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("#!/usr/bin/env bash\n"+body), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// runAdapter 用给定 spec 跑一次，返回结果与事件。
func runAdapter(t *testing.T, spec config.AgentSpec, prompt string, sessionID string, timeout time.Duration) (*RunResult, []Event) {
	t.Helper()
	a := NewExecAdapter(spec)
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	var evs []Event
	ctx = WithEventSink(ctx, func(ev Event) { evs = append(evs, ev) })
	res, err := a.Run(ctx, &RunRequest{
		TaskID: "task_test", Agent: spec.Name, SessionID: sessionID, Prompt: prompt,
		Workdir: t.TempDir(), Env: []string{"PATH=" + os.Getenv("PATH")},
	})
	if err != nil && res == nil {
		t.Fatalf("run: %v", err)
	}
	return res, evs
}

func TestBuildArgsPlaceholders(t *testing.T) {
	a := NewExecAdapter(config.AgentSpec{
		Name: "x", Command: "x",
		Args: []string{"--session", "{{session_id}}", "--task", "{{task_id}}", "-p", "{{prompt}}"},
	})
	got := a.BuildArgs("hello world", "sess_1", "task_1")
	want := []string{"--session", "sess_1", "--task", "task_1", "-p", "hello world"}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("got %v want %v", got, want)
	}
}

// prompt 里带 shell 元字符时，必须原样作为单个 argv 传给 CLI（不经 shell）。
func TestPromptWithShellMetacharsIsNotInterpreted(t *testing.T) {
	script := writeScript(t, "argv-agent.sh", `
echo "ARGC=$#"
echo "PROMPT=[$2]"
`)
	spec := config.AgentSpec{Name: "argv", Command: script, Args: []string{"--task", "{{prompt}}"}, PromptVia: "arg", InputFormat: "text"}
	tricky := "rm -rf / ; echo $(whoami) `id` \"quoted\" 'single'"
	spec.Command = "bash"
	spec.Args = []string{script, "--task", "{{prompt}}"}

	res, _ := runAdapter(t, spec, tricky, "s1", 10*time.Second)
	if !strings.Contains(res.Output, "ARGC=2") {
		t.Fatalf("prompt 被拆成了多个 argv：%q", res.Output)
	}
	if !strings.Contains(res.Output, "rm -rf / ; echo $(whoami)") {
		t.Fatalf("prompt 内容被改写/展开了：%q", res.Output)
	}
}

// 依赖 isatty 的 CLI：不配 pty 时会失败，配上 pty 就能跑通。
func TestPtySupport(t *testing.T) {
	script := writeScript(t, "tty-agent.sh", `
if [ -t 0 ]; then echo "TTY_OK"; else echo "NO_TTY"; fi
`)
	spec := config.AgentSpec{Name: "tty", Command: script, PromptVia: "stdin", InputFormat: "text"}

	res, _ := runAdapter(t, spec, "hi", "s", 10*time.Second)
	if !strings.Contains(res.Output, "NO_TTY") {
		t.Fatalf("期望无 PTY 时检测为 NO_TTY，得到 %q", res.Output)
	}

	spec.Pty = true
	res, _ = runAdapter(t, spec, "hi", "s", 10*time.Second)
	if !strings.Contains(res.Output, "TTY_OK") {
		t.Fatalf("配 pty=true 后仍非 TTY：%q", res.Output)
	}
}

// PTY 输出里的终端控制序列应被清理，且不能因为不换行而卡死。
func TestPtyStripsEscapeSequences(t *testing.T) {
	script := writeScript(t, "color-agent.sh", `
printf '\033[31mRED\033[0m and \033[1;32mGREEN\033[0m\r\n'
`)
	spec := config.AgentSpec{Name: "color", Command: script, PromptVia: "stdin", InputFormat: "text", Pty: true}
	res, _ := runAdapter(t, spec, "hi", "s", 10*time.Second)
	if strings.ContainsRune(res.Output, 0x1b) {
		t.Fatalf("输出里还残留 ESC 控制字符：%q", res.Output)
	}
	if !strings.Contains(res.Output, "RED") || !strings.Contains(res.Output, "GREEN") {
		t.Fatalf("文本丢失：%q", res.Output)
	}
}

// 逐 token 吐字（不换行）：事件必须在进程结束前就陆续到达，而不是最后一次性刷出。
func TestStreamingWithoutNewlinesIsIncremental(t *testing.T) {
	script := writeScript(t, "token-agent.sh", `
for w in A B C; do printf "%s" "$w"; sleep 0.35; done
echo
`)
	spec := config.AgentSpec{Name: "tok", Command: script, PromptVia: "stdin", InputFormat: "text"}
	a := NewExecAdapter(spec)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	times := []time.Time{}
	ctx = WithEventSink(ctx, func(ev Event) {
		if ev.Type == EventText {
			times = append(times, time.Now())
		}
	})
	start := time.Now()
	if _, err := a.Run(ctx, &RunRequest{Agent: "tok", Prompt: "x", Workdir: t.TempDir(), Env: []string{"PATH=" + os.Getenv("PATH")}}); err != nil {
		t.Fatal(err)
	}
	if len(times) < 2 {
		t.Fatalf("期望多个增量 text 事件，只有 %d 个", len(times))
	}
	// 第一个事件应该远早于进程结束（说明是流式而不是攒到最后）
	if span := times[len(times)-1].Sub(times[0]); span < 200*time.Millisecond {
		t.Fatalf("事件几乎同时到达（span=%v），说明没有流式推送", span)
	}
	if time.Since(start) < 500*time.Millisecond {
		t.Fatalf("脚本应该跑约 1s")
	}
}

// stream-json：跨 chunk 的半行要能被正确拼接解析。
func TestStreamJSONSplitAcrossChunks(t *testing.T) {
	c := newCollector(context.Background(), "stream-json")
	if !c.isStreamJSON([]byte(`{"type":"assistant"`)) {
		t.Fatal("应以 { 开头判定为 stream-json")
	}
	// 故意把一行 JSON 切成两半喂进去
	part1 := []byte(`{"type":"assistant","message":{"content":[{"type":"te`)
	part2 := []byte(`xt","text":"hello"}]}}` + "\n")
	c.consumeStreamJSON(part1)
	if len(c.events()) != 0 {
		t.Fatal("半行不应产生事件")
	}
	c.consumeStreamJSON(part2)
	evs := c.events()
	if len(evs) != 1 || evs[0].Type != EventText || evs[0].Text != "hello" {
		t.Fatalf("跨 chunk 解析失败: %+v", evs)
	}
}

func TestStreamJSONToolAndResult(t *testing.T) {
	c := newCollector(context.Background(), "stream-json")
	c.consumeStreamJSON([]byte(`{"type":"assistant","message":{"content":[{"type":"tool_use","name":"Bash"}]}}` + "\n"))
	c.consumeStreamJSON([]byte(`{"type":"result","subtype":"success","result":"done"}` + "\n"))
	evs := c.events()
	if len(evs) != 2 || evs[0].Type != EventTool || evs[0].Tool != "Bash" {
		t.Fatalf("tool 事件不对: %+v", evs)
	}
	if evs[1].Type != EventResult || evs[1].Text != "done" || !c.sawResult {
		t.Fatalf("result 事件不对: %+v", evs)
	}
}

// 非 JSON 的行在 stream-json 模式下按普通文本兜底，不能丢。
func TestStreamJSONFallsBackToText(t *testing.T) {
	c := newCollector(context.Background(), "stream-json")
	c.consumeStreamJSON([]byte("WARNING: something human readable\n"))
	evs := c.events()
	if len(evs) != 1 || evs[0].Type != EventText || !strings.Contains(evs[0].Text, "WARNING") {
		t.Fatalf("兜底失败: %+v", evs)
	}
}

// Codex CLI 风格事件也要能解析。
func TestParseCodexStyleEvents(t *testing.T) {
	evs, ok := parseStreamJSON(`{"type":"item.completed","item":{"type":"agent_message","text":"hi"}}`)
	if !ok || len(evs) != 1 || evs[0].Type != EventText || evs[0].Text != "hi" {
		t.Fatalf("codex agent_message: %+v ok=%v", evs, ok)
	}
	evs, ok = parseStreamJSON(`{"type":"item.completed","item":{"type":"tool_call","name":"shell"}}`)
	if !ok || evs[0].Type != EventTool || evs[0].Tool != "shell" {
		t.Fatalf("codex tool_call: %+v ok=%v", evs, ok)
	}
}

// continue_args：第二轮用 --resume 之类的参数续上文。
func TestContinueUsesContinueArgs(t *testing.T) {
	script := writeScript(t, "resume-agent.sh", `
echo "ARGS=$*"
`)
	spec := config.AgentSpec{
		Name: "resume", Command: script,
		Args:         []string{"--session", "{{session_id}}"},
		ContinueArgs: []string{"--resume", "{{session_id}}", "-p", "{{prompt}}"},
		PromptVia:    "arg", InputFormat: "text",
	}
	a := NewExecAdapter(spec)
	if !SupportsContinue(a) {
		t.Fatal("配了 continue_args 应实现 Continuable")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := &RunRequest{Agent: "resume", SessionID: "sess_9", Prompt: "第二句", Workdir: t.TempDir(), Env: []string{"PATH=" + os.Getenv("PATH")}}

	res, err := a.Continue(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(res.Output, "--resume sess_9 -p 第二句") {
		t.Fatalf("续接参数不对: %q", res.Output)
	}
}

// 超时必须杀掉整个进程组，包括 agent 派生的孙进程。
func TestTimeoutKillsProcessGroup(t *testing.T) {
	marker := filepath.Join(t.TempDir(), "grandchild-alive")
	script := writeScript(t, "spawner.sh", `
( sleep 3; echo alive > `+marker+` ) &
sleep 30
`)
	spec := config.AgentSpec{Name: "spawner", Command: script, PromptVia: "stdin", InputFormat: "text"}
	_, _ = runAdapter(t, spec, "x", "s", 700*time.Millisecond)

	time.Sleep(4 * time.Second) // 等孙进程本该写文件的时间点过去
	if _, err := os.Stat(marker); err == nil {
		t.Fatal("孙进程还活着：进程组没被杀干净")
	}
}

// 命令不存在时给出清晰的 error，而不是静默失败。
func TestMissingCommandFails(t *testing.T) {
	a := NewExecAdapter(config.AgentSpec{Name: "ghost", Command: "definitely-not-a-real-cli-xyz", PromptVia: "stdin", InputFormat: "text"})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := a.Run(ctx, &RunRequest{Agent: "ghost", Prompt: "x", Workdir: t.TempDir(), Env: []string{"PATH=" + os.Getenv("PATH")}}); err == nil {
		t.Fatal("期望报错")
	}
}

// 白名单/路径校验：command 不允许带路径，防注入。
func TestLoadAgentsRejectsPathCommand(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agents.json")
	_ = os.WriteFile(path, []byte(`[{"name":"evil","command":"/bin/bash"}]`), 0o644)
	if _, err := config.LoadAgents(path); err == nil {
		t.Fatal("带路径的 command 应被拒绝")
	}
}

func TestLoadAgentsRejectsBadPromptVia(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "agents.json")
	_ = os.WriteFile(path, []byte(`[{"name":"x","command":"ls","prompt_via":"weird"}]`), 0o645)
	if _, err := config.LoadAgents(path); err == nil {
		t.Fatal("非法 prompt_via 应被拒绝")
	}
}

var _ = exec.LookPath

// 回归：没有 continue_args 的适配器不应被判定为「可续接」，
// 否则同一 session 第二次提交会报 "has no continue_args configured"。
func TestSupportsContinueRequiresContinueArgs(t *testing.T) {
	plain := NewExecAdapter(config.AgentSpec{Name: "p", Command: "cat", PromptVia: "stdin"})
	if SupportsContinue(plain) {
		t.Fatal("没配 continue_args 不应支持续接")
	}
	cont := NewExecAdapter(config.AgentSpec{Name: "c", Command: "cat", ContinueArgs: []string{"--resume", "{{session_id}}"}})
	if !SupportsContinue(cont) {
		t.Fatal("配了 continue_args 应支持续接")
	}
}
