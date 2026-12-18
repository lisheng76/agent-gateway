package api

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/example/agent-gateway/internal/adapter"
	"github.com/example/agent-gateway/internal/config"
	"github.com/example/agent-gateway/internal/core"
)

// 管理接口：设置（运行时配置）与智能体（agents.json）的读写。
//
// 写入策略：先写临时文件再 rename（原子），并且写入前做完整校验；
// 内存中的配置同时更新，不需要重启网关。

// ---------- 设置 ----------

type settingsView struct {
	Listen           string   `json:"listen"`
	WorkspaceRoot    string   `json:"workspace_root"`
	MaxConcurrent    int      `json:"max_concurrent"`
	MaxConcurrentSet bool     `json:"max_concurrent_overridden"`
	TaskTimeoutSec   int      `json:"task_timeout_seconds"`
	MaxOutputBytes   int      `json:"max_output_bytes"`
	AuthTokenSet     bool     `json:"auth_token_set"` // 不回显 token 本身
	AuthTokenMasked  string   `json:"auth_token_masked,omitempty"`
	AllowedAgents    []string `json:"allowed_agents"`
	RedactPatterns   []string `json:"redact_patterns"`
	AgentsFile       string   `json:"agents_file"`
}

func (s *Server) settingsSnapshot() settingsView {
	cfg := s.cfgPtr()
	tok := ""
	if cfg.AuthToken != "" {
		tok = maskToken(cfg.AuthToken)
	}
	return settingsView{
		Listen:           cfg.Listen,
		WorkspaceRoot:    cfg.WorkspaceRoot,
		MaxConcurrent:    cfg.MaxConcurrent,
		MaxConcurrentSet: cfg.MaxConcurrent > 0,
		TaskTimeoutSec:   cfg.TimeoutSeconds,
		MaxOutputBytes:   cfg.MaxOutputBytes,
		AuthTokenSet:     cfg.AuthToken != "",
		AuthTokenMasked:  tok,
		AllowedAgents:    append([]string{}, cfg.AllowedAgents...),
		RedactPatterns:   append([]string{}, cfg.RedactPatterns...),
		AgentsFile:       cfg.AgentsFile,
	}
}

func maskToken(t string) string {
	if len(t) <= 4 {
		return "****"
	}
	return t[:2] + strings.Repeat("*", len(t)-4) + t[len(t)-2:]
}

func (s *Server) handleGetSettings(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.settingsSnapshot())
}

type settingsPatch struct {
	MaxConcurrent  *int      `json:"max_concurrent"`
	TaskTimeoutSec *int      `json:"task_timeout_seconds"`
	MaxOutputBytes *int      `json:"max_output_bytes"`
	RedactPatterns *[]string `json:"redact_patterns"`
	NewAuthToken   *string   `json:"new_auth_token"` // 想改 token 时传；传空字符串表示「清空（不鉴权）」
	AllowedAgents  *[]string `json:"allowed_agents"`
}

func (s *Server) handlePutSettings(w http.ResponseWriter, r *http.Request) {
	var p settingsPatch
	if err := decodeBody(r, &p); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	s.cfgMu.Lock()
	cfg := s.cfg
	old := cfg

	if p.MaxConcurrent != nil {
		if *p.MaxConcurrent < 1 || *p.MaxConcurrent > 64 {
			s.cfgMu.Unlock()
			writeErr(w, http.StatusBadRequest, "max_concurrent must be 1..64")
			return
		}
		cfg.MaxConcurrent = *p.MaxConcurrent
	}
	if p.TaskTimeoutSec != nil {
		if *p.TaskTimeoutSec < 5 || *p.TaskTimeoutSec > 86400 {
			s.cfgMu.Unlock()
			writeErr(w, http.StatusBadRequest, "task_timeout_seconds must be 5..86400")
			return
		}
		cfg.TimeoutSeconds = *p.TaskTimeoutSec
		cfg.DefaultTimeout = timeDuration(*p.TaskTimeoutSec)
	}
	if p.MaxOutputBytes != nil {
		if *p.MaxOutputBytes < 1024 || *p.MaxOutputBytes > 64<<20 {
			s.cfgMu.Unlock()
			writeErr(w, http.StatusBadRequest, "max_output_bytes must be 1024..67108864")
			return
		}
		cfg.MaxOutputBytes = *p.MaxOutputBytes
	}
	if p.RedactPatterns != nil {
		for _, pat := range *p.RedactPatterns {
			if _, err := regexp.Compile(pat); err != nil {
				s.cfgMu.Unlock()
				writeErr(w, http.StatusBadRequest, fmt.Sprintf("invalid redact pattern %q: %v", pat, err))
				return
			}
		}
		cfg.RedactPatterns = append([]string{}, (*p.RedactPatterns)...)
	}
	if p.AllowedAgents != nil {
		cfg.AllowedAgents = append([]string{}, (*p.AllowedAgents)...)
	}
	if p.NewAuthToken != nil {
		cfg.AuthToken = *p.NewAuthToken
	}
	s.cfg = cfg
	s.cfgMu.Unlock()

	// 生效：并发上限实时调整；脱敏规则/超时由下次任务读取新配置
	if p.MaxConcurrent != nil {
		s.mgr.SetConcurrency(*p.MaxConcurrent)
	}
	if err := s.saveConfig(); err != nil {
		// 落盘失败则回滚内存，避免「内存改了但重启丢失」
		s.cfgMu.Lock()
		s.cfg = old
		s.cfgMu.Unlock()
		writeErr(w, http.StatusInternalServerError, "settings applied in memory but failed to persist: "+err.Error())
		return
	}
	writeJSON(w, http.StatusOK, s.settingsSnapshot())
}

// saveConfig 把当前配置写回配置文件（原子写，保留未知字段）。
func (s *Server) saveConfig() error {
	if s.cfgPath == "" {
		return fmt.Errorf("gateway started without -config; settings are in-memory only")
	}
	s.cfgMu.Lock()
	cfg := s.cfg
	s.cfgMu.Unlock()

	// 读回原始 JSON，只覆盖已知字段，保留用户自定义的其他键
	raw := map[string]any{}
	if b, err := os.ReadFile(s.cfgPath); err == nil {
		_ = json.Unmarshal(b, &raw)
	}
	raw["listen"] = cfg.Listen
	// token 为空时不要写进文件：示例配置不该含密钥，且环境变量注入的 token 也不该落盘
	if cfg.AuthToken != "" {
		raw["auth_token"] = cfg.AuthToken
	} else {
		delete(raw, "auth_token")
	}
	raw["workspace_root"] = cfg.WorkspaceRoot
	raw["max_concurrent"] = cfg.MaxConcurrent
	raw["task_timeout_seconds"] = cfg.TimeoutSeconds
	raw["max_output_bytes"] = cfg.MaxOutputBytes
	raw["allowed_agents"] = cfg.AllowedAgents
	raw["redact_patterns"] = cfg.RedactPatterns
	raw["agents_file"] = cfg.AgentsFile
	b, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		return err
	}
	tmp := s.cfgPath + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.cfgPath)
}

// ---------- 智能体管理 ----------

type agentView struct {
	Name         string   `json:"name"`
	Command      string   `json:"command"`
	Args         []string `json:"args"`
	PromptVia    string   `json:"prompt_via"`
	InputFormat  string   `json:"input_format"`
	Pty          bool     `json:"pty"`
	ContinueArgs []string `json:"continue_args,omitempty"`
	Env          []string `json:"env"`
	TimeoutSec   int      `json:"timeout_seconds"`
	// 运行时状态（不在 agents.json 里，计算得到）
	Available  bool   `json:"available"`  // 命令是否在本机存在
	Registered bool   `json:"registered"` // 是否已注册进 Registry
	Builtin    bool   `json:"builtin"`    // 是否是内置 echo
	Path       string `json:"path,omitempty"`
}

func (s *Server) agentViews() []agentView {
	specs := s.loadAgentSpecs()
	regNames := map[string]bool{}
	for _, n := range s.reg.Names() {
		regNames[n] = true
	}
	out := make([]agentView, 0, len(specs)+1)
	seen := map[string]bool{}
	for _, sp := range specs {
		seen[sp.Name] = true
		v := agentViewFromSpec(sp)
		v.Registered = regNames[sp.Name]
		out = append(out, v)
	}
	if !seen["echo"] {
		out = append(out, agentView{Name: "echo", Command: "echo", PromptVia: "stdin", InputFormat: "text",
			Available: true, Registered: regNames["echo"], Builtin: true})
	}
	// 注册表里有但 agents.json 里没有的（比如被手动注册的），也列出来
	for _, n := range s.reg.Names() {
		if !seen[n] && n != "echo" {
			out = append(out, agentView{Name: n, Registered: true})
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func agentViewFromSpec(sp config.AgentSpec) agentView {
	path, err := lookPath(sp.Command)
	return agentView{
		Name: sp.Name, Command: sp.Command, Args: sp.Args,
		PromptVia: sp.PromptVia, InputFormat: sp.InputFormat, Pty: sp.Pty,
		ContinueArgs: sp.ContinueArgs, Env: sp.Env, TimeoutSec: sp.TimeoutSec,
		Available: err == nil, Path: path,
	}
}

func (s *Server) loadAgentSpecs() []config.AgentSpec {
	cfg := s.cfgPtr()
	specs, err := config.LoadAgents(cfg.AgentsFile)
	if err != nil {
		return nil
	}
	return specs
}

func (s *Server) handleListAgents(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"agents": s.agentViews(), "names": s.reg.Names()})
}

// handlePutAgent 新建或更新一个 agent：写 agents.json + 立刻注册。
func (s *Server) handlePutAgent(w http.ResponseWriter, r *http.Request) {
	var sp config.AgentSpec
	if err := decodeBody(r, &sp); err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	if sp.Name == "" || sp.Command == "" {
		writeErr(w, http.StatusBadRequest, "name and command are required")
		return
	}
	if strings.ContainsAny(sp.Name, " /\\\t\n") {
		writeErr(w, http.StatusBadRequest, "name must not contain spaces or slashes")
		return
	}
	if sp.PromptVia == "" {
		sp.PromptVia = "stdin"
	}
	if sp.InputFormat == "" {
		sp.InputFormat = "text"
	}
	if sp.PromptVia != "stdin" && sp.PromptVia != "arg" {
		writeErr(w, http.StatusBadRequest, `prompt_via must be "stdin" or "arg"`)
		return
	}
	if sp.InputFormat != "text" && sp.InputFormat != "stream-json" {
		writeErr(w, http.StatusBadRequest, `input_format must be "text" or "stream-json"`)
		return
	}
	if strings.Contains(sp.Command, "/") {
		writeErr(w, http.StatusBadRequest, "command must be a bare executable name (no path)")
		return
	}
	if sp.TimeoutSec <= 0 {
		sp.TimeoutSec = 300
	}

	specs := s.loadAgentSpecs()
	replaced := false
	for i := range specs {
		if specs[i].Name == sp.Name {
			specs[i] = sp
			replaced = true
		}
	}
	if !replaced {
		specs = append(specs, sp)
	}
	if err := s.saveAgentSpecs(specs); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.reloadRegistry()
	views := s.agentViews()
	for _, v := range views {
		if v.Name == sp.Name {
			writeJSON(w, map[bool]int{true: http.StatusOK, false: http.StatusCreated}[replaced], v)
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"name": sp.Name})
}

func (s *Server) handleDeleteAgent(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	if name == "echo" {
		writeErr(w, http.StatusBadRequest, "echo is built-in and cannot be deleted")
		return
	}
	specs := s.loadAgentSpecs()
	kept := make([]config.AgentSpec, 0, len(specs))
	found := false
	for _, sp := range specs {
		if sp.Name == name {
			found = true
			continue
		}
		kept = append(kept, sp)
	}
	if !found {
		writeErr(w, http.StatusNotFound, "agent not found: "+name)
		return
	}
	if err := s.saveAgentSpecs(kept); err != nil {
		writeErr(w, http.StatusInternalServerError, err.Error())
		return
	}
	s.reloadRegistry()
	writeJSON(w, http.StatusOK, map[string]any{"deleted": name, "agents": s.reg.Names()})
}

// handleTestAgent 用一句话试跑某个 agent，验证它能不能跑通（不做持久化）。
func (s *Server) handleTestAgent(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	var req struct {
		Prompt string `json:"prompt"`
	}
	_ = decodeBody(r, &req)
	if strings.TrimSpace(req.Prompt) == "" {
		req.Prompt = "reply with the single word: pong"
	}
	if _, ok := s.reg.Get(name); !ok {
		writeErr(w, http.StatusNotFound, "agent not registered: "+name)
		return
	}
	task, err := s.mgr.Submit(coreSubmitRequest(name, req.Prompt, "", 30))
	if err != nil {
		writeErr(w, statusFor(err), err.Error())
		return
	}
	final, err := s.mgr.Wait(r.Context(), task.ID)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{"task_id": task.ID, "status": "still_running"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"agent": name, "task_id": final.ID, "status": final.Status,
		"output": final.Output, "error": final.Error, "exit_code": final.ExitCode,
		"elapsed_ms": elapsedMS(final),
	})
}

func (s *Server) saveAgentSpecs(specs []config.AgentSpec) error {
	cfg := s.cfgPtr()
	b, err := json.MarshalIndent(specs, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(cfg.AgentsFile), 0o755); err != nil {
		return err
	}
	tmp := cfg.AgentsFile + ".tmp"
	if err := os.WriteFile(tmp, append(b, '\n'), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, cfg.AgentsFile)
}

// reloadRegistry 按最新的 agents.json 重建适配器注册表。
func (s *Server) reloadRegistry() {
	cfg := s.cfgPtr()
	allowed := map[string]bool{}
	for _, a := range cfg.AllowedAgents {
		allowed[a] = true
	}
	reg, err := adapter.Build(cfg, allowed)
	if err != nil {
		return
	}
	s.reg.ReplaceWith(reg)
}

// ---------- 小工具 ----------

func timeDuration(seconds int) time.Duration { return time.Duration(seconds) * time.Second }

func lookPath(cmd string) (string, error) { return exec.LookPath(cmd) }

func elapsedMS(t *core.Task) int64 {
	if t.StartedAt == nil || t.FinishedAt == nil {
		return 0
	}
	return t.FinishedAt.Sub(*t.StartedAt).Milliseconds()
}

func coreSubmitRequest(agent, prompt, sessionID string, timeoutSec int) core.SubmitRequest {
	return core.SubmitRequest{Agent: agent, Prompt: prompt, SessionID: sessionID, TimeoutSeconds: timeoutSec}
}

// randomHex 生成 n 字节的随机十六进制串（用于自动生成 session_id）。
func randomHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
