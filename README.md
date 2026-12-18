# agent-gateway — 智能体 CLI 即服务（CLI-as-a-Service）网关

把 `claude` / `codex` / `gemini` / `aider` 这类智能体 CLI 包装成 **HTTP + SSE 服务**：
客户端（前端、Slack bot、定时任务、其他 agent）提交一个任务，网关负责拉起子进程、
流式回传执行过程、超时与取消、并发配额、审计落盘。

- 几乎零依赖：仅 `github.com/creack/pty`（PTY 支持），`go build` 产出单二进制
- **内置 Web 控制台**：单文件 HTML，`go:embed` 进二进制，无任何 CDN/字体/图片依赖
- 一个进程同时服务多个 agent CLI（适配器在 `agents.json` 里声明式配置）
- 事件统一成 5 种：`log` / `text` / `tool` / `result` / `error`，屏蔽上游 CLI 的协议差异

---

## 1. 快速开始

```bash
cd agent-gateway
go build -o bin/gateway ./cmd/gateway

# 本地联调用假 agent（模仿 Claude Code 的 stream-json 输出）
cp scripts/fake-agent /usr/local/bin/fake-agent && chmod +x /usr/local/bin/fake-agent

GATEWAY_TOKEN=devtoken ./bin/gateway -config config.example.json
# 日志：agent-gateway listening on 0.0.0.0:8080 | agents=[echo fakeagent slow] | db=workspaces/sessions.db
# 会话记录落在 SQLite（纯 Go 驱动，无需 cgo），换 -db 可换库文件位置
```

跑测试（含 `-race`）：

```bash
go test -race ./...
```

## 2. Web 控制台

启动后浏览器打开 **http://localhost:8080/** 即可（页面本身公开，数据接口仍需 token）。
顶部四个标签页：**对话 / 任务 / 智能体 / 设置**。

### 2.1 对话

![对话](docs/ui-chat.png)

- 流式显示 agent 输出（`text` 增量、`⚙ 工具调用` 标签），右下角可勾选「流式」与非流式对比
- **多轮上下文**：同一个对话 = 一个 `session_id`，左侧「新对话」可开多个并行会话；会话标题与消息记录存在服务端 SQLite，换浏览器/换设备照样读得到
- 会话项 hover 出 `✎`（重命名）/ `🗑`（删除）
- 左下「工作区文件」可直接 `＋` 上传客户端文件；点文件跳任务面板看完整预览
- 回复气泡下方显示状态 · 改了哪些文件 · 耗时；可随时「取消」正在跑的任务

### 2.2 任务

原始的「提交任务 → SSE 流式事件」视图：左栏是全量客户端工作区（文件树、预览、`↩ 同步回客户端`），
右栏是执行过程。适合调试和批量提交。

### 2.3 智能体管理

![智能体](docs/ui-agents.png)

- 卡片列出每个 agent：命令与参数、`prompt: stdin/arg`、`输出: text/stream-json`、`pty`、`可续接`、超时
- 状态徽章实时反映：`可用` / `命令不存在`（可执行文件不在本机）/ `内置`（echo 演示用）
- **新建 / 编辑**表单覆盖 `agents.json` 的全部字段：
  名称、可执行文件名、参数（每行一个，支持 `{{prompt}}`/`{{session_id}}`/`{{task_id}}`）、
  prompt 传法、输出格式、续接参数、环境变量、超时、PTY
- **试跑**：用 `pong` 试一句，直接看到 status / 耗时 / 输出，不用手工写 curl
- 保存即生效（写回 `agents.json` + 热重载注册表，不需要重启网关）

### 2.4 设置

![设置](docs/ui-settings.png)

| 项 | 说明 |
|---|---|
| 最大并发数（1–64） | 立即生效；调大时排队中的任务会被立刻放行 |
| 任务默认超时（秒） | 对下一个任务生效 |
| 输出上限（字节） | 对下一个任务生效 |
| 访问控制 | 显示掩码 token（如 `de****en`），可设置新 token；改完浏览器自动换用新 token |
| 输出脱敏规则 | 每行一个正则，保存前逐条校验合法性 |
| 只读信息 | 监听地址、工作区目录、agents 文件、命令白名单 |

保存会**原子写回配置文件**（临时文件 + rename），并在写入前做范围校验（如并发必须 1–64、正则必须能编译）。
落盘失败会把内存中的改动回滚，避免「内存改了但重启就丢」。

## 3. API

所有接口除 `/healthz` 外都需要 `Authorization: Bearer <token>`；SSE（浏览器 `EventSource` 无法设 header）可用 `?token=`。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 存活检查，返回已注册 agent |
| GET | `/v1/agents` | 可用 agent 列表 |
| GET | `/v1/stats` | 运行指标（总数 / 成功 / 失败 / 取消 / 超时 / 当前并发） |
| POST | `/v1/tasks` | 异步提交任务 → `202` + task 对象（含 `Location`） |
| POST | `/v1/tasks/sync` | 同步提交并等终态，直接返回最终结果（适合脚本/一次性问答） |
| GET | `/v1/tasks` | 本次进程内的任务列表 |
| GET | `/v1/tasks/{id}` | 任务详情（状态、输出、退出码、错误） |
| GET | `/v1/tasks/{id}/events` | 事件数组（JSON） |
| GET | `/v1/tasks/{id}/stream` | **SSE 事件流**：先回放历史，再推增量，终态后发 `final` + `end` 并关闭 |
| POST | `/v1/tasks/{id}/cancel` | 取消（杀掉整个子进程组） |
| POST | `/v1/chat` | **对话**：一次问答/多轮，可带 `files`、`stream:true` 走 SSE；问答会写入会话数据库 |
| GET | `/v1/sessions` | 会话列表（`?limit=`，带最后一条消息预览、消息数、`persistence` 标记） |
| GET | `/v1/sessions/{sid}` | 会话详情 + 全部消息（`{session, messages}`） |
| PUT | `/v1/sessions/{sid}` | 重命名会话（`{"title":"..."}`） |
| DELETE | `/v1/sessions/{sid}` | 删除会话：级联删除消息 + 清理该会话工作目录 |
| POST | `/v1/sessions/{sid}/messages` | 直接往会话里追加一条消息（迁移/脚本导入用） |
| GET | `/v1/settings` | 读设置（token 只回掩码） |
| PUT | `/v1/settings` | 改设置，写回配置文件并热生效 |
| GET | `/v1/admin/agents` | 智能体列表（含可用性/注册状态） |
| PUT | `/v1/admin/agents` | 新建或更新一个智能体（写 `agents.json` + 热重载） |
| DELETE | `/v1/admin/agents/{name}` | 删除智能体（内置 `echo` 不可删） |
| POST | `/v1/admin/agents/{name}/test` | 用一句话试跑该智能体 |

### 提交任务

```bash
curl -s -X POST localhost:8080/v1/tasks \
  -H 'Authorization: Bearer devtoken' -H 'Content-Type: application/json' \
  -d '{"agent":"fakeagent","prompt":"找出配置文件里的 api key","timeout_seconds":60}'
```

```json
{
  "id": "task_47acd87abd8f94c5",
  "agent": "fakeagent",
  "session_id": "sess_6a878f801988434d",
  "status": "queued",
  "workdir": "/.../workspaces/sessions/sess_6a878f801988434d",
  "created_at": "2026-12-18T12:11:29Z"
}
```

### 流式消费（SSE）

```bash
curl -N "localhost:8080/v1/tasks/task_47acd87abd8f94c5/stream?token=devtoken"
```

```
data: {"seq":0,"type":"log","text":"{\"type\":\"system\",\"subtype\":\"init\"...}"}
data: {"seq":1,"type":"text","text":"I will read the file."}
data: {"seq":2,"type":"tool","tool":"Read"}
data: {"seq":3,"type":"text","text":"Found fake [REDACTED] in config"}
data: {"seq":4,"type":"result","text":"done: summary of the task","summary":"success"}
event: final
data: {"task":{"status":"succeeded",...}}
event: end
data: {}
```

前缀 `:` 的行是每 15s 的 SSE 心跳注释。

### 前端接入

```js
const task = await fetch('/v1/tasks', {method:'POST', headers:{'Content-Type':'application/json','Authorization':'Bearer devtoken'},
  body: JSON.stringify({agent:'fakeagent', prompt:'hello'})}).then(r=>r.json())

const es = new EventSource(`/v1/tasks/${task.id}/stream?token=devtoken`)
es.onmessage = e => { const ev = JSON.parse(e.data); if (ev.type==='text') append(ev.text) }
es.addEventListener('final', e => { console.log('done', JSON.parse(e.data).task.status); es.close() })
```

### 多轮会话

同一 `session_id` 连续提交就是多轮对话：第 1 轮用 `args`，第 2 轮起用 `continue_args`
（若适配器配了的话），工作目录也复用 `<workspace_root>/sessions/<session_id>`。

```bash
for msg in 第一句 第二句 第三句; do
  curl -s -X POST localhost:8080/v1/tasks/sync -H 'Authorization: Bearer devtoken' \
    -H 'Content-Type: application/json' \
    -d "{\"agent\":\"claude\",\"prompt\":\"$msg\",\"session_id\":\"sess_chat\"}"
done
```

实测（`multi` 测试 agent）：`turns=1 → turns=2 → turns=3`，历史逐轮累积。

### 同步调用

```bash
curl -s -X POST localhost:8080/v1/tasks/sync -H 'Authorization: Bearer devtoken' \
  -H 'Content-Type: application/json' -d '{"agent":"fakeagent","prompt":"hi"}' | jq -r .output
```

### 会话记录存在哪（SQLite）

对话记录不再放浏览器，统一落在网关的 SQLite 3 文件里：

- 默认 `<workspace_root>/sessions.db`，用 `-db` 指定，例：`./gateway -config config.example.json -db /var/lib/gw/sessions.db`
- 驱动是纯 Go 的 [`modernc.org/sqlite`](https://pkg.go.dev/modernc.org/sqlite)，**不需要 cgo**，交叉编译照样出单文件二进制
- 打开参数：WAL 日志 + `foreign_keys=ON` + `busy_timeout=5000`；单连接串行写，避免 `SQLITE_BUSY`
- 两张表：

| 表 | 关键列 |
|---|---|
| `sessions` | `id`(PK) `title` `agent` `created_at` `updated_at` |
| `messages` | `id`(PK) `session_id`(FK→`sessions.id` ON DELETE CASCADE) `seq` `role` `text` `tools` `meta` `task_id` `changed_files` `created_at`，`UNIQUE(session_id, seq)` |

- 落库时机：`POST /v1/chat` 进来先 `EnsureSession` + 写 user 消息；agent 的回复（含 `task_id`、工具调用、改了哪些文件）在终态写入，流式走 SSE 的 `final` 分支
- 标题取第一句话，之后可在控制台或用 `PUT /v1/sessions/{sid}` 改名；删会话会级联删消息，并清掉 `<workspace_root>/sessions/<sid>` 工作目录
- 直接查库：

```bash
# 任意 SQLite 客户端都能打开（sqlite3 CLI、DB Browser、DataGrip 都行）
sqlite3 workspaces/sessions.db 'select id,title,updated_at from sessions order by updated_at desc limit 5;'
sqlite3 workspaces/sessions.db 'select seq,role,substr(text,1,60) from messages where session_id="sess_xxx" order by seq;'
```

- 没配数据库（例如嵌入式调用时没调 `WithSessions`）时，`GET /v1/sessions` 返回 `{"sessions":[],"persistence":false}`，控制台退回本地内存态
- 时间戳按 `RFC3339Nano` 文本存，直观可读，排序仍是字典序 == 时间序

## 4. 适配器：怎么接一个新 CLI

编辑 `workspaces/agents.json`：

```json
[
  {
    "name": "claude",
    "command": "claude",
    "args": ["-p", "--output-format", "stream-json", "--verbose"],
    "prompt_via": "stdin",
    "input_format": "stream-json",
    "env": [],
    "timeout_seconds": 600
  },
  {
    "name": "mycli",
    "command": "mycli",
    "args": ["--task", "{{prompt}}"],
    "prompt_via": "arg",
    "input_format": "text",
    "env": ["MYCLI_HOME=/opt/mycli"],
    "timeout_seconds": 120
  }
]
```

| 字段 | 含义 |
|---|---|
| `command` | 裸可执行名（不允许路径，防注入）；必须在 `allowed_agents` 白名单里 |
| `args` | 参数数组；支持 `{{prompt}}` / `{{session_id}}` / `{{task_id}}` 占位符 |
| `prompt_via` | `stdin`（默认）或 `arg` |
| `input_format` | `text`（每行 → `text` 事件）或 `stream-json`（解析 NDJSON，见下） |
| `pty` | `true` 时用伪终端执行，兼容必须 TTY 的 CLI |
| `continue_args` | 多轮续接时的参数模板，支持 `{{session_id}}` / `{{prompt}}` / `{{task_id}}` |
| `env` | 追加给子进程的环境变量 |

`stream-json` 解析器已兼容 Claude Code / Codex 风格：

- `{"type":"assistant","message":{"content":[{"type":"text",...}]}}` → `text`
- `content: [{"type":"tool_use","name":"Read"}]` → `tool`（工具名）
- `{"type":"result","subtype":"success",...}` → `result`（最终答案）

**扩展点**：需要完全自定义协议时，实现 `adapter.Adapter` 接口（`Name()` / `Run()`），
在 `adapter.Build` 里 `reg.Register(...)` 即可；用 `adapter.Emit(ctx, ev)` 推事件。

### 4.1 能力矩阵：什么类型的 CLI 能接

| CLI 特征 | 支持 | 怎么配 / 限制 |
|---|---|---|
| 单个可执行文件，stdin 读 prompt（`claude -p`、`codex exec`、`gemini -p`、`aider --message`） | ✅ | `prompt_via: "stdin"` |
| prompt 只能走命令行参数（`mycli --task "..."`） | ✅ | `prompt_via: "arg"`，或 `args` 里写 `{{prompt}}`。**不经 shell**，实测验过含 `$(whoami)`、`;`、引号、换行的 prompt 都原样作为**单个** argv 传入 |
| 输出纯文本 / 逐行日志 | ✅ | `input_format: "text"` |
| 输出 NDJSON 事件流（Claude Code、Codex CLI、Gemini CLI） | ✅ | `input_format: "stream-json"`，已适配 `assistant.message.content`、`result`、Codex 的 `item.completed`；解析不了的行按文本兜底 |
| 逐 token 吐字、长时间不换行 | ✅ | 按字节块读取而非按行；实测事件在 0.03s / 0.51s / 1.11s / 1.71s 陆续到达 |
| 需要 TTY / `isatty` / 读 `/dev/tty` | ✅ | `pty: true`（伪终端执行，自动清理 ANSI 转义）。代价：stderr 合并进 stdout |
| 多轮会话，需要 `--resume <id>` / `-c` 续上文 | ✅ | 配 `continue_args: ["--resume", "{{session_id}}", "-p", "{{prompt}}"]`；同一 `session_id` 第 2 次起自动走续接。占位符还有 `{{task_id}}` |
| 只要有进程级隔离就够的 CLI | ✅ | 独立进程组 + 超时杀组（实测**孙进程也会被收掉**） |
| 只能在**容器/远程**里跑的 CLI | ⚠️ | 目前是本地子进程。要 `docker run` / 远程 SSH 得自己实现 `adapter.Adapter`，见下 |
| 需要**交互式多步**（先问一个问题，再根据回答继续） | ❌ | 网关是「一次提交一个 prompt → 等终态」的单向模型。`pty: true` 能让它跑起来，但没有把 stdin 再喂回去的通道（没有交互式 `/v1/tasks/{id}/input`） |
| 需要**浏览器 OAuth 登录**的 CLI | ❌ | 无头环境拿不到浏览器；只能靠 CLI 自己的 API key / token，经 `agents.json` 的 `env` 注入 |
| 需要图形界面 / GUI 自动化 | ❌ | 不在这个网关的范围内 |
| 流式**二进制**或带内联图片的输出 | ⚠️ | 事件模型是 UTF-8 文本；二进制会乱码。图片产出走 workspace 文件更合适 |

**扩展点**：不在上表里的 CLI（远程、容器、特殊协议），实现 `adapter.Adapter` 接口
（`Name()` / `Run()` 两个方法）然后在 `adapter.Build` 里 `reg.Register(...)` 即可；
多轮续接再额外实现 `Continuable`（`Continue(ctx, req)`）。用 `adapter.Emit(ctx, ev)` 推事件。

### 4.2 客户端工作区 ⇄ 智能体：文件双向通道

「客户端选中文件 → 交给 agent 编辑 → 拿回结果」是完整的一条回路，两端都走 HTTP：

```
客户端文件树 ──POST /v1/sessions/{sid}/files──▶ 会话工作目录 ──▶ agent 读写
      ▲                                                              │
      └──── GET /v1/sessions/{sid}/files/{path} ◀── changed_files ◀───┘
```

### 上传（客户端 → 网关）

```bash
# JSON + base64（或 encoding:"utf8"）
curl -X POST localhost:8080/v1/sessions/sess_abc/files \
  -H 'Authorization: Bearer devtoken' -H 'Content-Type: application/json' \
  -d '{"files":[{"path":"README.md","content":"# 项目\n第一版\n","encoding":"utf8"}]}'

# 原始流（适合二进制/大文件），路径放 query
curl -X POST 'localhost:8080/v1/sessions/sess_abc/files?path=img/logo.png' \
  -H 'Authorization: Bearer devtoken' -H 'Content-Type: application/octet-stream' \
  --data-binary @logo.png
```

写入是**原子**的（临时文件 + rename），先校验全部路径再落盘，所以不会出现「写了半个目录」。

### 提交任务时顺便带上文件

```bash
curl -X POST localhost:8080/v1/tasks \
  -H 'Authorization: Bearer devtoken' -H 'Content-Type: application/json' \
  -d '{"agent":"editor","prompt":"编辑 README.md，加一段说明","session_id":"sess_abc",
       "files":[{"path":"README.md","content":"# 项目\n","encoding":"utf8"}]}'
```

`session_id` 是必需的；返回的 task 里 `input_files` 会回显每个文件的写入状态（created/updated/unchanged）。

### 取回（网关 → 客户端）

```bash
curl -H 'Authorization: Bearer devtoken' localhost:8080/v1/sessions/sess_abc/files/README.md
curl -H 'Authorization: Bearer devtoken' 'localhost:8080/v1/sessions/sess_abc/files/README.md?download=1' -O

# 任务维度：一次拿到文件列表 + agent 改了哪些 + 净结果
curl -H 'Authorization: Bearer devtoken' localhost:8080/v1/tasks/<task_id>/files
```

任务对象里新增三个字段：

| 字段 | 含义 |
|---|---|
| `response` | **给调用方回话的净结果**：优先取 stream-json 的 `result` 事件，否则回退整段 stdout |
| `changed_files` | 本次任务期间被 agent 改动过的文件（相对会话目录） |
| `input_files` | 随任务送进来的文件及写入状态 |

### 接口一览

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/v1/sessions/{sid}/files` | 列会话目录（跳过隐藏文件与符号链接） |
| POST | `/v1/sessions/{sid}/files` | 上传/覆盖，JSON 或原始流 |
| GET | `/v1/sessions/{sid}/files/{path...}` | 下载单个文件（`?download=1` 走附件） |
| GET | `/v1/tasks/{id}/files` | 该任务所在会话的文件 + changed_files + response |
| GET | `/v1/tasks/{id}/files/{path...}` | 按任务下载 |

### 安全边界

| 风险 | 处理 |
|---|---|
| 路径穿越 | 拒绝绝对路径、`..` 段、盘符、NUL；解析后再次前缀校验。实测 `../../go.mod`、`/etc/passwd`、`..%2F..%2F` 全部被拒 |
| `session_id` 注入 | 只允许 `[A-Za-z0-9_-]{1,64}`，**先校验再 MkdirAll**（之前顺序反了，`../` 能在 workspace 外建目录，已修） |
| 符号链接逃逸 | 列目录不跟随 symlink，读文件用 `Lstat` 拒绝软链和目录 |
| 超大文件 | 单文件 5MB 上限（`MaxFileBytes`），超限返回 413 |
| 部分写入 | 先校验全部路径后落盘，非法路径导致整批拒绝 |

### Web 控制台

左栏就是「客户端工作区」：`＋ 添加文件` 选本地文件送进会话目录，文件树会标出 `新加入` / `agent 已改`；
点文件看预览；agent 改完后按 `↩ 同步回客户端` 把文件下载回本地。

![工作区](docs/ui-workspace.png)

## 5. 沙箱与安全（重点）

这是「CLI 即服务」能不能上生产的分水岭。当前实现做了这些：

| 风险 | 处理 |
|---|---|
| 进程逃逸 / 孤儿 agent | `SysProcAttr{Setpgid:true}` 独立进程组；超时/取消 `kill(-pgid, SIGKILL)`，实测无残留 |
| 凭证泄漏 | 子进程环境变量**白名单**（PATH/HOME/USER/LANG/TZ/TERM/TMPDIR/SHELL），宿主机 `AWS_*` / `*_API_KEY` 不传入；agent 自己的 key 通过 `agents.json` 的 `env` 显式注入 |
| 输出泄漏密钥 | `redact_patterns` 正则脱敏（落盘与 SSE 都走同一份脱敏后文本） |
| 目录穿越 | 会话目录 `<workspace_root>/sessions/<session_id>`，创建后校验前缀，`workdir escapes workspace root` 直接拒绝 |
| 任意命令执行 | `allowed_agents` 白名单 + `command` 只能是裸名；`allowed_commands` 可作为 agent 内工具的二次约束 |
| 资源打爆 | 并发配额 `max_concurrent`（满则排队）、任务超时、`max_output_bytes` 截断、prompt 大小限制 100KB、历史回放上限 2000 条 |
| 未鉴权访问 | Bearer token 常量时间比较；`/healthz` 除外 |

> **生产上还不够的两件事**：① **操作系统级隔离**——建议把每个任务的子进程放进容器/`bwrap`/nsjail（只读根、独立 netns、内存与 CPU 上限），当前实现是进程级隔离而不是沙箱级；② **网络与文件写权限**——agent 一旦运行就拥有该会话目录的读写权，若允许多租户必须用容器或 cgroups + seccomp 兜底。

## 6. 可靠性设计

| 场景 | 机制 |
|---|---|
| 网关重启 | 任务快照 `workspaces/_tasks/<id>/task.json` + 事件流 `events.ndjson` 落盘；启动时 `Recover()` 把上次 `running/queued` 的孤儿任务标记为 `failed` |
| 慢客户端 / SSE 断线 | 事件扇出为非阻塞发送（缓冲满则丢弃增量），不会拖慢 agent；重连时 `Subscribe` 先回放历史 |
| 并发取消 / 终态竞争 | 所有对订阅 channel 的 send 与 close 都在 `taskState.mu` 内，close 用 `closed map` 保证只关一次（曾出现 `close of closed channel` panic，已由 `TestConcurrentSubscribeClose` 回归覆盖） |
| 多轮会话被并发打断 | 同一 `session_id` 建议串行提交；网关不保证同 session 的并发顺序 |
| 文件回传漏报 | `changed_files` 用 mtime 对比并留 1s 余量；文件系统精度低时宁可多报不漏报 |
| 排队超时 | 排队期间与执行期间共用同一个 `context.WithTimeout`，排队超时也判 `timeout` |
| 停止服务 | `SIGINT/SIGTERM` → `http.Server.Shutdown`（不设 `WriteTimeout`，否则 SSE 会被切断） |

内存态（`tasks map`）目前不淘汰，长时间运行需要加 LRU 或把任务表换成 Redis/Postgres；`Store` 与 `EventLog` 的接口很小，替换成本低。

## 7. 目录结构

```
cmd/gateway/main.go            入口：装配 + 优雅退出
internal/config/config.go      配置 + agents.json（适配器声明）
internal/adapter/adapter.go    Adapter 接口、Registry、事件类型
internal/adapter/codex.go      ExecAdapter（进程组/PTY/字节流/NDJSON 解析）+ EchoAdapter
internal/adapter/continue.go   Continuable：多轮会话续接
internal/core/task.go          Task、Status、Store（落盘 + Recover）
internal/core/manager.go       并发配额、超时、取消、事件扇出、指标
internal/core/files.go         会话文件通道：路径校验、原子写、变更检测
internal/core/limiter.go       可动态调容量的并发闸门
internal/api/files.go          文件上传/下载/任务文件接口
internal/api/server.go         HTTP + SSE 路由与鉴权
internal/api/chat.go           /v1/chat 对话接口（非流式 + SSE），并落库
internal/api/sessions.go       会话 CRUD 接口
internal/session/store.go      SQLite 会话存储（modernc.org/sqlite，纯 Go）
internal/api/admin.go          设置读写、智能体 CRUD 与热重载
internal/api/static.go         go:embed 内置控制台
internal/api/static/index.html 控制台页面（单文件，无外部依赖）
scripts/fake-agent             假 agent（联调用）
```

## 8. 下一步可做的

1. **容器化执行**：`docker run --rm --network none --memory 512m -v <session>:/work -w /work <image> <cli>`
2. **多租户**：token → 租户/配额/允许的 agent 集合（`allowed_agents` 按租户下发）
3. **持久化换后端**：会话已落 SQLite，任务/事件仍在内存 + 落盘；可把 `Store` 接口化接 Redis Stream，SSE 走 `XREAD BLOCK`
4. **成本与审计**：解析 `stream-json` 里的 usage 字段，按任务记 token / 费用；审计日志记录 who/what/when
5. **Webhook 回调**：任务终态 POST 到 `callback_url`，替代长连接轮询
6. **可观测**：`/metrics` Prometheus 指标（任务数、耗时直方图、活跃订阅数）
