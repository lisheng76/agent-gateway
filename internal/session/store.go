// Package session 用 SQLite 3 保存对话记录（会话 + 消息）。
//
// 设计要点：
//   - 驱动用纯 Go 的 modernc.org/sqlite，不需要 cgo / gcc，交叉编译和静态编译都省事；
//   - 只开一个连接（SetMaxOpenConns(1)）：SQLite 写是串行的，单连接能避免 SQLITE_BUSY；
//   - WAL + foreign_keys + busy_timeout，读写并发时不容易报锁；
//   - 消息的 seq 在同一个会话内单调递增，客户端可以按 seq 增量拉取。
package session

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db   *sql.DB
	path string
}

// Session 是一个对话会话。ID 与会话工作目录同名（sess_xxx），
// 所以「对话记录」和「工作区文件」天然对应同一个 session。
type Session struct {
	ID           string    `json:"id"`
	Title        string    `json:"title"`
	Agent        string    `json:"agent"`
	CreatedAt    time.Time `json:"created_at"`
	UpdatedAt    time.Time `json:"updated_at"`
	MessageCount int       `json:"message_count"`
	Preview      string    `json:"preview,omitempty"` // 最后一条消息的摘要，给列表用
}

// Message 是一条消息（user / agent）。
type Message struct {
	Seq          int       `json:"seq"`
	Role         string    `json:"role"`
	Text         string    `json:"text"`
	Tools        []string  `json:"tools,omitempty"`
	Meta         string    `json:"meta,omitempty"`
	TaskID       string    `json:"task_id,omitempty"`
	ChangedFiles []string  `json:"changed_files,omitempty"`
	CreatedAt    time.Time `json:"created_at"`
}

// Open 打开（必要时创建）SQLite 数据库并建表。
func Open(path string) (*Store, error) {
	if path == "" {
		return nil, fmt.Errorf("session: empty db path")
	}
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("session: mkdir %s: %w", dir, err)
		}
	}
	// _pragma 在连接建立时执行：WAL 提升并发、外键级联删除、锁等待上限
	dsn := fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)", path)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("session: open: %w", err)
	}
	db.SetMaxOpenConns(1) // SQLite 写串行，单连接最稳
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("session: ping: %w", err)
	}
	s := &Store{db: db, path: path}
	if err := s.migrate(); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate() error {
	const schema = `
CREATE TABLE IF NOT EXISTS sessions (
  id            TEXT PRIMARY KEY,
  title         TEXT NOT NULL DEFAULT '',
  agent         TEXT NOT NULL DEFAULT '',
  created_at    TEXT NOT NULL,
  updated_at    TEXT NOT NULL,
  message_count INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS messages (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id    TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
  seq           INTEGER NOT NULL,
  role          TEXT NOT NULL,
  text          TEXT NOT NULL DEFAULT '',
  tools         TEXT NOT NULL DEFAULT '[]',
  meta          TEXT NOT NULL DEFAULT '',
  task_id       TEXT NOT NULL DEFAULT '',
  changed_files TEXT NOT NULL DEFAULT '[]',
  created_at    TEXT NOT NULL,
  UNIQUE(session_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_messages_session_seq ON messages(session_id, seq);
CREATE INDEX IF NOT EXISTS idx_sessions_updated ON sessions(updated_at DESC);
`
	if _, err := s.db.Exec(schema); err != nil {
		return fmt.Errorf("session: migrate: %w", err)
	}
	return nil
}

// now 用固定格式存时间（SQLite 没原生时间类型，TEXT 存 RFC3339 便于排序和阅读）。
func now() string { return time.Now().UTC().Format(time.RFC3339Nano) }

func parseTime(s string) time.Time {
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t
	}
	return time.Time{}
}

// EnsureSession 创建会话（已存在则只更新 agent / updated_at）。
// title 只在会话还没有标题时写入：会话标题取第一句话，后续轮次不覆盖。
func (s *Store) EnsureSession(id, agent, title string) error {
	if id == "" {
		return fmt.Errorf("session: empty id")
	}
	t := now()
	_, err := s.db.Exec(`
INSERT INTO sessions (id, title, agent, created_at, updated_at)
VALUES (?, ?, ?, ?, ?)
ON CONFLICT(id) DO UPDATE SET
  agent = CASE WHEN excluded.agent != '' THEN excluded.agent ELSE sessions.agent END,
  title = CASE WHEN sessions.title = '' THEN excluded.title ELSE sessions.title END,
  updated_at = excluded.updated_at`,
		id, truncateRunes(title, 80), agent, t, t)
	if err != nil {
		return fmt.Errorf("session: ensure: %w", err)
	}
	return nil
}

// AppendMessage 追加一条消息：seq 自动递增（会话内 1,2,3…），同时更新会话的计数和时间。
func (s *Store) AppendMessage(sessionID string, m Message) (int, error) {
	if sessionID == "" {
		return 0, fmt.Errorf("session: empty session id")
	}
	if m.Role != "user" && m.Role != "agent" {
		return 0, fmt.Errorf("session: bad role %q", m.Role)
	}
	tools, _ := json.Marshal(nonNil(m.Tools))
	changed, _ := json.Marshal(nonNil(m.ChangedFiles))
	t := now()

	tx, err := s.db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	var seq int
	if err := tx.QueryRow(`SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE session_id = ?`, sessionID).Scan(&seq); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`
INSERT INTO messages (session_id, seq, role, text, tools, meta, task_id, changed_files, created_at)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		sessionID, seq, m.Role, m.Text, string(tools), m.Meta, m.TaskID, string(changed), t); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`
UPDATE sessions SET message_count = message_count + 1, updated_at = ? WHERE id = ?`, t, sessionID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return seq, nil
}

// UpdateMessage 改一条消息（例如流式回复落地后补上最终文本/meta）。
func (s *Store) UpdateMessage(sessionID string, seq int, m Message) error {
	tools, _ := json.Marshal(nonNil(m.Tools))
	changed, _ := json.Marshal(nonNil(m.ChangedFiles))
	res, err := s.db.Exec(`
UPDATE messages SET text = ?, tools = ?, meta = ?, changed_files = ?
WHERE session_id = ? AND seq = ?`,
		m.Text, string(tools), m.Meta, string(changed), sessionID, seq)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return fmt.Errorf("session: message not found (sid=%s seq=%d)", sessionID, seq)
	}
	return nil
}

// GetSession 读一个会话的元信息（含全部消息）。
func (s *Store) GetSession(id string) (*Session, []Message, error) {
	var sess Session
	var created, updated string
	err := s.db.QueryRow(`
SELECT id, title, agent, created_at, updated_at, message_count FROM sessions WHERE id = ?`, id).
		Scan(&sess.ID, &sess.Title, &sess.Agent, &created, &updated, &sess.MessageCount)
	if err == sql.ErrNoRows {
		return nil, nil, nil // 不存在：返回 nil,nil,nil（调用方决定 404 还是自动建）
	}
	if err != nil {
		return nil, nil, err
	}
	sess.CreatedAt = parseTime(created)
	sess.UpdatedAt = parseTime(updated)

	rows, err := s.db.Query(`
SELECT seq, role, text, tools, meta, task_id, changed_files, created_at
FROM messages WHERE session_id = ? ORDER BY seq ASC`, id)
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	msgs := []Message{}
	for rows.Next() {
		var m Message
		var tools, changed, ct string
		if err := rows.Scan(&m.Seq, &m.Role, &m.Text, &tools, &m.Meta, &m.TaskID, &changed, &ct); err != nil {
			return nil, nil, err
		}
		_ = json.Unmarshal([]byte(tools), &m.Tools)
		_ = json.Unmarshal([]byte(changed), &m.ChangedFiles)
		m.CreatedAt = parseTime(ct)
		msgs = append(msgs, m)
	}
	return &sess, msgs, rows.Err()
}

// ListSessions 列出会话（按最近更新倒序），带最后一条消息的摘要。
func (s *Store) ListSessions(limit int) ([]Session, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.Query(`
SELECT s.id, s.title, s.agent, s.created_at, s.updated_at, s.message_count,
       COALESCE((SELECT m.text FROM messages m WHERE m.session_id = s.id ORDER BY m.seq DESC LIMIT 1), '')
FROM sessions s ORDER BY s.updated_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Session{}
	for rows.Next() {
		var sess Session
		var created, updated, preview string
		if err := rows.Scan(&sess.ID, &sess.Title, &sess.Agent, &created, &updated, &sess.MessageCount, &preview); err != nil {
			return nil, err
		}
		sess.CreatedAt = parseTime(created)
		sess.UpdatedAt = parseTime(updated)
		sess.Preview = truncateRunes(strings.TrimSpace(preview), 60)
		out = append(out, sess)
	}
	return out, rows.Err()
}

// RenameSession 改标题（空标题表示不允许）。
func (s *Store) RenameSession(id, title string) error {
	title = truncateRunes(strings.TrimSpace(title), 80)
	if title == "" {
		return fmt.Errorf("session: empty title")
	}
	res, err := s.db.Exec(`UPDATE sessions SET title = ?, updated_at = ? WHERE id = ?`, title, now(), id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// DeleteSession 删除会话及其全部消息（外键级联）。
func (s *Store) DeleteSession(id string) error {
	res, err := s.db.Exec(`DELETE FROM sessions WHERE id = ?`, id)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return sql.ErrNoRows
	}
	return nil
}

// Stats 给设置页/健康检查用的小统计。
func (s *Store) Stats() (sessions, messages int, dbBytes int64, err error) {
	if err = s.db.QueryRow(`SELECT COUNT(*) FROM sessions`).Scan(&sessions); err != nil {
		return
	}
	if err = s.db.QueryRow(`SELECT COUNT(*) FROM messages`).Scan(&messages); err != nil {
		return
	}
	if fi, e := os.Stat(s.path); e == nil {
		dbBytes = fi.Size()
	}
	return
}

func nonNil(v []string) []string {
	if v == nil {
		return []string{}
	}
	return v
}

func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n]) + "…"
}
