// Package adapter 定义「智能体 CLI 适配器」抽象：把不同 CLI 的调用方式、输出协议抽象成统一事件流。
package adapter

import (
	"context"
	"io"
	"os/exec"
	"sync"

	"github.com/example/agent-gateway/internal/config"
)

// EventType 是网关对外暴露的统一事件类型。
type EventType string

const (
	EventText   EventType = "text"   // 增量文本
	EventTool   EventType = "tool"   // 工具调用（CLI 上报时）
	EventLog    EventType = "log"    // 供人看的进度日志
	EventResult EventType = "result" // 终态：成功
	EventError  EventType = "error"  // 终态：失败
)

// eventSinkCtxKey 是事件回调在 context 里的 key。
type eventSinkCtxKey struct{}

// Emit 让自定义适配器把事件推给当前订阅者（无订阅者时安全返回 false）。
func Emit(ctx context.Context, ev Event) bool {
	sink, ok := ctx.Value(eventSinkCtxKey{}).(func(Event))
	if !ok || sink == nil {
		return false
	}
	sink(ev)
	return true
}

// Event 是统一事件。网关不关心上游 CLI 的协议差异，只往外吐这几种。
type Event struct {
	Seq     int       `json:"seq"`
	Type    EventType `json:"type"`
	Text    string    `json:"text,omitempty"`
	Tool    string    `json:"tool,omitempty"`
	Summary string    `json:"summary,omitempty"`
	Err     string    `json:"error,omitempty"`
}

// RunRequest 是一次任务执行的输入。
type RunRequest struct {
	TaskID    string
	Agent     string
	SessionID string
	Prompt    string
	Workdir   string
	Env       []string // 已由核心层过滤后的环境变量
	Timeout   int      // 秒；0 表示用适配器默认
	Stdout    io.Writer
	Stderr    io.Writer
}

// RunResult 是适配器执行结果。
type RunResult struct {
	ExitCode int
	Output   string // 完整 stdout（截断后）
	Events   []Event
}

// Adapter 是智能体 CLI 的适配层。
type Adapter interface {
	Name() string
	// Run 执行一次任务。必须响应 ctx 取消（核心层在超时/取消时 cancel ctx 并杀进程组）。
	Run(ctx context.Context, req *RunRequest) (*RunResult, error)
}

// Registry 管理已注册并校验过的适配器。
type Registry struct {
	mu     sync.RWMutex
	byName map[string]Adapter
	order  []string
}

func NewRegistry() *Registry {
	return &Registry{byName: map[string]Adapter{}}
}

func (r *Registry) Register(a Adapter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, existed := r.byName[a.Name()]; !existed {
		r.order = append(r.order, a.Name())
	}
	r.byName[a.Name()] = a
}

// Unregister 移除一个适配器（内置 echo 由调用方控制不删）。
func (r *Registry) Unregister(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.byName[name]; !ok {
		return false
	}
	delete(r.byName, name)
	for i, n := range r.order {
		if n == name {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	return true
}

func (r *Registry) Get(name string) (Adapter, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.byName[name]
	return a, ok
}

func (r *Registry) Names() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]string(nil), r.order...)
}

// Build 根据配置构建适配器：内置 echo + 按 agents.json 构建 exec 适配器，
// 并用 allowed_agents 白名单过滤（未在白名单的适配器不会被注册）。
func Build(cfg config.Config, allowed map[string]bool) (*Registry, error) {
	reg := NewRegistry()
	reg.Register(&EchoAdapter{})

	specs, err := config.LoadAgents(cfg.AgentsFile)
	if err != nil {
		return reg, nil // 没有 agents.json 也能用（只有 echo）
	}
	for _, s := range specs {
		if !allowed[s.Command] && !allowed[s.Name] {
			continue // 白名单按「可执行文件名或适配器名」匹配，未命中则跳过，不注册
		}
		if _, err := exec.LookPath(s.Command); err != nil {
			continue // 机器上没装这个 CLI：跳过
		}
		if s.Name == "echo" {
			continue // echo 是内置演示适配器，不允许被同名 spec 覆盖
		}
		reg.Register(NewExecAdapter(s))
	}
	return reg, nil
}

// ReplaceWith 用新的注册表内容整体替换（原子切换，供热重载使用）。
// 已经拿到旧 Adapter 的在途任务不受影响：它们持有的是接口值，不是注册表。
func (r *Registry) ReplaceWith(other *Registry) {
	other.mu.RLock()
	byName := make(map[string]Adapter, len(other.byName))
	for k, v := range other.byName {
		byName[k] = v
	}
	order := append([]string(nil), other.order...)
	other.mu.RUnlock()

	r.mu.Lock()
	r.byName = byName
	r.order = order
	r.mu.Unlock()
}
