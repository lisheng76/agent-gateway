package adapter

import (
	"context"
	"fmt"
	"strings"
)

// Continuable 是「多轮会话」能力接口。
//
// 有些 CLI 不支持靠同一个 session_id + 固定参数续上文，而是要在第二次调用时
// 追加 `--resume <id>` / `--continue` 之类的参数（Claude Code: -c/--resume，
// Gemini CLI: --resume，Codex: exec resume）。这类适配器实现本接口，
// 核心层会在「同一 session_id 的第 N 次任务」时调用 RunContinue。
type Continuable interface {
	// Continue 用 continue_args 模板执行后续 turn。
	Continue(ctx context.Context, req *RunRequest) (*RunResult, error)
}

// SupportsContinue 返回该适配器是否真的支持多轮续接。
//
// 注意：ExecAdapter 永远实现 Continuable 接口（Go 的接口是静态的），
// 但只有配了 continue_args 才能真的续接。以前这里只看类型断言，
// 导致「同一 session 第二次提交」时没有 continue_args 的 agent 直接报错。
func SupportsContinue(a Adapter) bool {
	c, ok := a.(Continuable)
	if !ok {
		return false
	}
	cc, ok := c.(interface{ CanContinue() bool })
	return ok && cc.CanContinue()
}

// continueArgs 渲染 continue_args 模板：{{session_id}} / {{prompt}} / {{task_id}}。
func (a *ExecAdapter) continueArgs(prompt, sessionID, taskID string) []string {
	repl := strings.NewReplacer(
		"{{prompt}}", prompt,
		"{{session_id}}", sessionID,
		"{{task_id}}", taskID,
	)
	out := make([]string, 0, len(a.spec.ContinueArgs))
	for _, raw := range a.spec.ContinueArgs {
		out = append(out, repl.Replace(raw))
	}
	return out
}

// Continue 实现 Continuable：首轮用 Args，后续 turn 用 ContinueArgs。
func (a *ExecAdapter) Continue(ctx context.Context, req *RunRequest) (*RunResult, error) {
	if len(a.spec.ContinueArgs) == 0 {
		return nil, fmt.Errorf("agent %q has no continue_args configured", a.spec.Name)
	}
	args := a.continueArgs(req.Prompt, req.SessionID, req.TaskID)
	if a.spec.Pty {
		return a.runWithPty(ctx, req, args)
	}
	return a.runPlain(ctx, req, args)
}

// CanContinue 只有配置了 continue_args 才为 true。
func (a *ExecAdapter) CanContinue() bool { return len(a.spec.ContinueArgs) > 0 }
