// Package config 定义网关配置，并从 JSON 文件 / 环境变量加载。
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Config struct {
	Listen          string        `json:"listen"`
	AuthToken       string        `json:"auth_token"`
	WorkspaceRoot   string        `json:"workspace_root"`
	MaxConcurrent   int           `json:"max_concurrent"`
	DefaultTimeout  time.Duration `json:"-"`
	TimeoutSeconds  int           `json:"task_timeout_seconds"`
	MaxOutputBytes  int           `json:"max_output_bytes"`
	MaxTurns        int           `json:"max_turns"`
	AllowedAgents   []string      `json:"allowed_agents"`
	AllowedPaths    []string      `json:"allowed_paths"`    // 可读取的文件（相对 workspace）
	AllowedCommands []string      `json:"allowed_commands"` // 只读/安全命令白名单，第一个可执行文件名匹配
	RedactPatterns  []string      `json:"redact_patterns"`  // 输出脱敏正则
	AgentsFile      string        `json:"agents_file"`
	DBFile          string        `json:"db_file"` // 会话记录（SQLite）路径
}

func Default() Config {
	return Config{
		Listen:          "0.0.0.0:8080",
		WorkspaceRoot:   "./workspaces",
		MaxConcurrent:   4,
		TimeoutSeconds:  600,
		MaxOutputBytes:  1 << 20,
		MaxTurns:        8,
		AllowedAgents:   []string{"echo", "claude", "codex", "gemini", "aider"},
		AllowedPaths:    []string{"README.md"},
		AllowedCommands: []string{"ls", "cat", "pwd", "git", "go"},
		RedactPatterns:  []string{`(?i)(api[_-]?key|token|secret)\s*[:=]\s*\S+`},
	}
}

// Load 读取 JSON 配置，并允许环境变量覆盖关键项。
func Load(path string) (Config, error) {
	cfg := Default()
	if path != "" {
		b, err := os.ReadFile(path)
		if err != nil {
			return cfg, fmt.Errorf("read config: %w", err)
		}
		if err := json.Unmarshal(b, &cfg); err != nil {
			return cfg, fmt.Errorf("parse config: %w", err)
		}
	}
	if v := os.Getenv("GATEWAY_TOKEN"); v != "" {
		cfg.AuthToken = v
	}
	if v := os.Getenv("GATEWAY_LISTEN"); v != "" {
		cfg.Listen = v
	}
	if v := os.Getenv("WORKSPACE_ROOT"); v != "" {
		cfg.WorkspaceRoot = v
	}
	if cfg.MaxConcurrent <= 0 {
		cfg.MaxConcurrent = 4
	}
	if cfg.TimeoutSeconds <= 0 {
		cfg.TimeoutSeconds = 600
	}
	if cfg.DefaultTimeout <= 0 {
		cfg.DefaultTimeout = time.Duration(cfg.TimeoutSeconds) * time.Second
	}
	if cfg.MaxOutputBytes <= 0 {
		cfg.MaxOutputBytes = 1 << 20
	}
	cfg.DefaultTimeout = time.Duration(cfg.TimeoutSeconds) * time.Second
	abs, err := filepath.Abs(cfg.WorkspaceRoot)
	if err != nil {
		return cfg, err
	}
	cfg.WorkspaceRoot = abs
	if cfg.AgentsFile == "" {
		cfg.AgentsFile = filepath.Join(cfg.WorkspaceRoot, "agents.json")
	}
	if cfg.DBFile == "" {
		cfg.DBFile = filepath.Join(cfg.WorkspaceRoot, "sessions.db")
	}
	return cfg, nil
}

// AgentSpec 描述一个 agent CLI 适配器（在 workspace 下的 agents.json 中定义）。
type AgentSpec struct {
	Name         string   `json:"name"`
	Command      string   `json:"command"`       // 可执行文件名，必须命中 AllowedAgents
	Args         []string `json:"args"`          // 可包含 {{prompt}} / {{session_id}} / {{task_id}} 占位符
	PromptVia    string   `json:"prompt_via"`    // stdin(默认) | arg
	InputFormat  string   `json:"input_format"`  // text(默认) | stream-json
	Pty          bool     `json:"pty"`           // true: 用伪终端执行，兼容必须交互/需要 TTY 的 CLI
	ContinueArgs []string `json:"continue_args"` // resume 命令里追加的参数模板（支持 {{session_id}} / {{prompt}}）
	Env          []string `json:"env"`
	TimeoutSec   int      `json:"timeout_seconds"`
}

// LoadAgents 从 agents.json 读取适配器列表。
func LoadAgents(path string) ([]AgentSpec, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var agents []AgentSpec
	if err := json.Unmarshal(b, &agents); err != nil {
		return nil, fmt.Errorf("parse agents file: %w", err)
	}
	for i := range agents {
		if agents[i].PromptVia == "" {
			agents[i].PromptVia = "stdin"
		}
		if agents[i].InputFormat == "" {
			agents[i].InputFormat = "text"
		}
		switch agents[i].PromptVia {
		case "stdin", "arg":
		default:
			return nil, fmt.Errorf("agent %q: prompt_via must be stdin or arg, got %q", agents[i].Name, agents[i].PromptVia)
		}
		switch agents[i].InputFormat {
		case "text", "stream-json":
		default:
			return nil, fmt.Errorf("agent %q: input_format must be text or stream-json, got %q", agents[i].Name, agents[i].InputFormat)
		}
		if agents[i].Command == "" {
			return nil, fmt.Errorf("agent[%d]: command required", i)
		}
		if strings.Contains(agents[i].Command, "/") {
			return nil, fmt.Errorf("agent %q: command must be a bare executable name", agents[i].Name)
		}
	}
	return agents, nil
}
