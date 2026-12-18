package core

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// 会话文件通道：客户端选中文件 -> 送进会话工作目录 -> 智能体编辑 -> 变更回传。
//
// 安全边界：所有路径都相对「会话工作目录」解析，且必须是干净的相对路径，
// 任何包含 `..` 段、绝对路径、盘符的输入一律拒绝（不依赖 Clean 的副作用）。

var (
	ErrBadPath    = errors.New("invalid file path")
	ErrFileTooBig = errors.New("file too large")
)

const MaxFileBytes = 5 << 20 // 单文件上限 5MB

// FileEntry 是会话目录里的一个文件（给客户端列目录用）。
type FileEntry struct {
	Path    string    `json:"path"`
	Size    int64     `json:"size"`
	ModTime time.Time `json:"mod_time"`
	IsDir   bool      `json:"is_dir,omitempty"`
}

// FileInput 是客户端要写入会话目录的一个文件。
type FileInput struct {
	Path    string
	Content []byte
}

// WriteResult 描述单个文件的写入结果。
type WriteResult struct {
	Path   string `json:"path"`
	Size   int    `json:"size"`
	Action string `json:"action"` // created | updated | unchanged
}

// CleanRelPath 校验并归一化客户端给的相对路径。
// 规则：不允许绝对路径、不允许 `..` 段、不允许空、不允许 NUL 字符。
func CleanRelPath(p string) (string, error) {
	if p == "" || len(p) > 512 || strings.ContainsRune(p, 0) {
		return "", fmt.Errorf("%w: %q", ErrBadPath, p)
	}
	normalized := strings.ReplaceAll(p, "\\", "/")
	if strings.HasPrefix(normalized, "/") {
		return "", fmt.Errorf("%w: absolute path not allowed: %q", ErrBadPath, p)
	}
	if len(normalized) > 1 && normalized[1] == ':' {
		return "", fmt.Errorf("%w: drive letter not allowed: %q", ErrBadPath, p)
	}
	for _, seg := range strings.Split(normalized, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: parent traversal not allowed: %q", ErrBadPath, p)
		}
	}
	clean := path.Clean(normalized)
	if clean == "." || clean == "/" {
		return "", fmt.Errorf("%w: empty path: %q", ErrBadPath, p)
	}
	return clean, nil
}

// resolveInSession 把相对路径解析到会话目录内，并再次校验没有逃逸。
func resolveInSession(sessionDir, rel string) (string, error) {
	clean, err := CleanRelPath(rel)
	if err != nil {
		return "", err
	}
	abs := filepath.Join(sessionDir, filepath.FromSlash(clean))
	root, err := filepath.Abs(sessionDir)
	if err != nil {
		return "", err
	}
	abs, err = filepath.Abs(abs)
	if err != nil {
		return "", err
	}
	if abs != root && !strings.HasPrefix(abs, root+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: escapes session dir: %q", ErrBadPath, rel)
	}
	return abs, nil
}

// Files 列出会话目录下的所有文件（跳过隐藏文件和符号链接）。
func (m *Manager) Files(sessionID string) ([]FileEntry, error) {
	dir, err := m.SessionDir(sessionID)
	if err != nil {
		return nil, err
	}
	var out []FileEntry
	err = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil || rel == "." {
			return nil
		}
		base := filepath.Base(p)
		if strings.HasPrefix(base, ".") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil // 不跟随符号链接，避免读到会话外的东西
		}
		out = append(out, FileEntry{
			Path:    filepath.ToSlash(rel),
			Size:    info.Size(),
			ModTime: info.ModTime().UTC(),
			IsDir:   d.IsDir(),
		})
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// WriteFiles 把客户端文件写进会话目录（原子写入：先写临时文件再 rename）。
// 先全量校验路径，再落盘——避免部分写入后才发现某个路径非法。
func (m *Manager) WriteFiles(sessionID string, files []FileInput) ([]WriteResult, error) {
	dir, err := m.SessionDir(sessionID)
	if err != nil {
		return nil, err
	}
	targets := make([]string, len(files))
	for i, f := range files {
		abs, err := resolveInSession(dir, f.Path)
		if err != nil {
			return nil, err
		}
		if len(f.Content) > MaxFileBytes {
			return nil, fmt.Errorf("%w: %s is %d bytes (max %d)", ErrFileTooBig, f.Path, len(f.Content), MaxFileBytes)
		}
		targets[i] = abs
	}
	results := make([]WriteResult, 0, len(files))
	for i, f := range files {
		abs := targets[i]
		rel, _ := filepath.Rel(dir, abs)
		action := "created"
		if prev, err := os.ReadFile(abs); err == nil {
			if string(prev) == string(f.Content) {
				results = append(results, WriteResult{Path: filepath.ToSlash(rel), Size: len(f.Content), Action: "unchanged"})
				continue
			}
			action = "updated"
		}
		if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
			return results, err
		}
		if err := atomicWrite(abs, f.Content); err != nil {
			return results, err
		}
		results = append(results, WriteResult{Path: filepath.ToSlash(rel), Size: len(f.Content), Action: action})
	}
	return results, nil
}

// ReadFile 读取会话目录里的一个文件（供下载接口用）。
func (m *Manager) ReadFile(sessionID, rel string) ([]byte, string, error) {
	dir, err := m.SessionDir(sessionID)
	if err != nil {
		return nil, "", err
	}
	abs, err := resolveInSession(dir, rel)
	if err != nil {
		return nil, "", err
	}
	info, err := os.Lstat(abs)
	if err != nil {
		return nil, "", err
	}
	if info.Mode()&os.ModeSymlink != 0 || info.IsDir() {
		return nil, "", fmt.Errorf("%w: not a regular file: %q", ErrBadPath, rel)
	}
	b, err := os.ReadFile(abs)
	if err != nil {
		return nil, "", err
	}
	return b, filepath.ToSlash(rel), nil
}

// ChangedSince 返回 since 之后被修改过的文件（相对路径），用于告诉客户端 agent 改了哪些文件。
func (m *Manager) ChangedSince(sessionID string, since time.Time) []string {
	entries, err := m.Files(sessionID)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if e.IsDir {
			continue
		}
		// 文件系统 mtime 精度有限，留 1s 余量以免漏掉同一秒内的写入
		if e.ModTime.After(since.Add(-time.Second)) {
			out = append(out, e.Path)
		}
	}
	return out
}

func atomicWrite(abs string, content []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(abs), ".gwtmp-*")
	if err != nil {
		return err
	}
	name := tmp.Name()
	defer os.Remove(name) // rename 成功后这里 no-op
	if _, err := tmp.Write(content); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(name, abs)
}

// PurgeSessionFiles 删除某个会话的工作目录（删会话记录时顺带清理，避免孤儿文件）。
// 只允许删 sessions/ 下的目录，且 session_id 先经过白名单校验。
func (m *Manager) PurgeSessionFiles(sessionID string) error {
	if !validSessionID(sessionID) {
		return fmt.Errorf("%w: %q", ErrInvalidSession, sessionID)
	}
	base, err := filepath.Abs(filepath.Join(m.cfg.WorkspaceRoot, "sessions"))
	if err != nil {
		return err
	}
	dir, err := filepath.Abs(filepath.Join(base, sessionID))
	if err != nil {
		return err
	}
	if !strings.HasPrefix(dir, base+string(filepath.Separator)) {
		return fmt.Errorf("%w: escapes sessions dir: %q", ErrBadPath, sessionID)
	}
	if err := os.RemoveAll(dir); err != nil {
		return err
	}
	return nil
}
