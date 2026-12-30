# Keyless Task & Agent Usage Guide (`sightglass` CLI)

Use the installed Sightglass v2 CLI to read WeChat through the local Steward. In Gemini Task or another sandbox, paste either opener below. The task only needs the CLI and the broker socket. Keep Keychain, `keys.json` and the WeChat container outside the task.

## 1. Ready-to-paste opener / 开场模板

**中文**

```text
用本机 <account_home>/.local/bin/sightglass 读微信。按 UID 找账户目录，省略 --home 和 SIGHTGLASS_HOME。只通过 CLI 访问 Steward，避开密钥和微信容器。先跑 sightglass status --diagnostic，确认 broker_online 为 true。若报 socket_connect_blocked，为 Sightglass 命令启用 RequiresNetworkAccess: true。
先用 sightglass sessions --compact 找会话，或 sightglass search "关键词" --compact 找话题。读近况用 sightglass read "$chat_id" --compact，按时间顺序看 messages。同一数组里省略的 sender_id 沿用上一条。刚聊完可加 --refresh。
展开命中用 sightglass read "$chat_id" --around "$focus_msg_id" --compact。正文或引用标了 truncated 时，用承载它的消息 ID 跑 sightglass read "$chat_id" --around "$msg_id" --context 0 取完整内容。变量取自上一步结果。
语音、PDF、文本先用 sightglass resource 的 --view text。看图或文件时，用 --stage-dir 指向任务有权读写的现有绝对目录。
```

**English**

```text
Read WeChat via <account_home>/.local/bin/sightglass. Resolve the account directory by UID and omit --home and SIGHTGLASS_HOME. Run sightglass status --diagnostic and check that broker_online is true. If Gemini Task reports socket_connect_blocked, enable RequiresNetworkAccess: true for Sightglass commands. Keep keys and the WeChat container outside the task.
Find a chat with sightglass sessions --compact or a topic with sightglass search "keywords" --compact. Run sightglass read "$chat_id" --compact and read the messages array in order. A missing sender_id repeats the previous one within that array. Add --refresh for a conversation that just happened.
Expand a hit with sightglass read "$chat_id" --around "$focus_msg_id" --compact. For a truncated message or quote, run sightglass read "$chat_id" --around "$msg_id" --context 0 with the enclosing message ID. Substitute the values from the preceding results.
Try sightglass resource with --view text first for voice, PDFs and text files. For images or files, set --stage-dir to the absolute path of an existing task-writable directory.
```

`<account_home>` is the macOS account directory returned by `pwd.getpwuid(os.geteuid()).pw_dir`. If the sandbox overrides `$HOME`, omit `--home` and `SIGHTGLASS_HOME` so the CLI can find the account's `.sightglass/query.sock`. Set `SIGHTGLASS_SOCKET` to specify the socket explicitly.

沙盒若重设了 `$HOME`，请用当前 UID 对应的账户目录替换 `<account_home>`。省略 `--home` 和 `SIGHTGLASS_HOME` 可自动查找 socket，也可用 `SIGHTGLASS_SOCKET` 指定路径。

## 2. Plain-language workflow / 常用连招

CLI and SSH return full UTF-8 JSONL by default. Use `--compact` for a shorter first pass. Warnings and errors go to stderr.

CLI 和 SSH 默认返回完整记录。仅 `sessions`、`read`、`search` 支持 `--compact`。将下表中的变量替换为前一步返回的值。

| Task / 目标 | Command / 命令 | Result / 读法 |
| --- | --- | --- |
| Recent chats / 最近会话 | `sightglass sessions --compact` | 最近 8 个会话，群摘要带发言人前缀。加 `--unread` 或 `--hours 6` 过滤未读或近几小时会话。 |
| Find by name / 按名字找 | `sightglass contacts --query "友人甲"`<br>`sightglass groups --query "读书群"` | 同名结果分列。`read` 也支持唯一子串匹配，命中多个时仍报 `chat_ambiguous`。 |
| Recent messages / 读近况 | `sightglass read "$chat_id" --compact` | 最近 20 条（单条最多 4,096 字）按时间正序放在一行 JSONL 的 `messages` 数组里。已缓存语音自动带转写文本，加 `--transcribe` 可批量转写当前页未缓存语音。 |
| Search / 搜话题 | `sightglass search "关键词" --compact` | 默认 `--days 30 --scope all --mode auto`（`--days 0` 搜全量历史），覆盖私聊和群聊。最多 5 行，每行一个命中（单条最多 1,024 字），前后各带至多 1 条消息。 |
| Read around a hit / 看命中前后 | `sightglass read "$chat_id" --around "$focus_msg_id" --compact` | 两个 ID 取自同一条命中。默认前后各 3 条，用 `--context 10` 扩大范围。 |
| Full message or quote / 取回完整正文或引用 | `sightglass read "$chat_id" --around "$msg_id" --context 0` | 取一条完整记录。即使加了 `--compact`，`context=0` 单点展开也不会裁剪正文、引用或转发记录。 |
| Filter by speaker / 看某人发言 | `sightglass read "$chat_id" --hours 6 --speaker "友人甲" --compact` | `--speaker 我` 筛选标为 `self` 的记录。`sender_id: "unresolved"` 表示归属待核实。 |

- **Freshness / 时效** — Steward 对 `sessions`/`read`/`search` 默认带 15 秒冷却的非阻塞按需检查；若刚发完消息想立刻强制刷新，可显式加 `--refresh`。
- **Search options / 搜索选项** — `--mode lexical` 使用严格子串 AND 检索。`--rerank` 请求对候选结果重排。`--window 0` 只看命中消息。`--days 0` 搜全量历史。
- **Links / 链接** — 普通读取会隐藏 URL 凭据、查询参数和片段。仅在明确需要且 profile 允许时使用 `--raw-urls`。
- **Senders / 发言人** — 每个 `messages` 数组从头认人。群成员优先按备注 > 群名片 > 昵称显示。连续发言时，显示名和 ID 都相同才会省略重复的 `sender_id`。同名换人和 `unresolved` 会明确给出 ID。
- **Message IDs / 消息定位** — 在精简的阅读和搜索结果里，省略 `kind` 表示普通文本。短文本若省略了 `msg_id`，用它的 `time` 执行 `sightglass read "$chat_id" --around "$time" --compact`，取同一时间那条的 ID。命中本身、同秒消息、附件和截断预览都保留 `msg_id`。
- **Quotes / 引用** — `read --compact` 单条预览 4,096 字，`search --compact` 单条预览 1,024 字，引用预览 256 字。超出时除了 `truncated: true` 与 `omitted_chars`，正文末尾还会直接拼入 `…[+N chars truncated]`。媒体引用显示为 `[video]`、`[image]` 等，位置引用显示店名地址。

### Attachments / 附件

Use the enclosing message’s `msg_id` and the selected attachment’s `index` from `resources`. 用消息的 `msg_id` 和 `resources` 中对应附件的 `index`，默认索引为 `0`。

| Task / 目标 | Command / 命令 |
| --- | --- |
| Voice transcript, PDF, Office or text / 语音转写、PDF、Office（docx/xlsx/pptx）或文本 | `sightglass resource "$msg_id" --index "$index" --view text` |
| Image or first PDF page / 图片或 PDF 首页预览 | `sightglass resource "$msg_id" --index "$index" --view preview --stage-dir "$stage_dir"` |
| Local copy / 文件副本 | `sightglass resource "$msg_id" --index "$index" --view path --stage-dir "$stage_dir"` |

Set `stage_dir` to an existing, task-writable absolute directory owned by the current user. 将 `stage_dir` 设为当前用户拥有、任务可写的现有临时目录的绝对路径。避开符号链接、Sightglass 数据目录和微信账户目录。打开返回的 `path` 即可读取 `0400` 只读副本。图片预览按实际格式命名，例如 JPEG 用 `.jpg`，缩放生成的 PNG 用 `.png`。语音由本机 `SpeechAnalyzer` 转写，结果会缓存。

## 3. Optional MCP bridge / MCP 客户端接入

Register `<account_home>/.local/bin/sightglass-mcp` as a stateless stdio server, optionally pinned with `--profile <name>`. Its five read-only tools are `wechat_status`, `wechat_sessions`, `wechat_read`, `wechat_search` and `wechat_resource`.

`wechat_sessions`、`wechat_read` 和 `wechat_search` 默认精简。传 `compact=false` 可取完整记录。结果在 `items` 中，告警在 `warnings` 中。用命中的 `chat_id` 和 `focus_msg_id` 分别填入 `wechat_read` 的 `chat` 和 `around`。取完整正文或引用时，传入承载消息的 ID。

Sessions, reads and searches default to compact results. For a search hit, pass `chat_id` as `chat` and `focus_msg_id` as `around`. For one full message or quote, call `wechat_read` with the enclosing message ID and `compact=false`. See the [MCP contract](MCP-CONTRACT.md) for all defaults and result shapes.

```json
{"chat":"<chat_id>","around":"<msg_id>","context":0,"compact":false}
```

## 4. Common status & error codes / 常见状态速查

| Signal | Meaning & next step |
| --- | --- |
| `mode: "broker"` and `broker_online: true` | `sightglass status --diagnostic` reached Steward. Check `snapshot.checked_at`, `snapshot.stale` and any `last_refresh_error`. |
| `steward_unavailable` (exit `2`) | The task could not reach Steward. If `details.reason` is `socket_connect_blocked`, macOS Seatbelt blocked the local `AF_UNIX` connection. Retry with `RequiresNetworkAccess: true` / `network-outbound`. Otherwise check the socket path and [Steward LaunchAgent](OPERATIONS.md), then retry `sightglass status --diagnostic`. |
| `chat_ambiguous` | Match the intended chat in `details.candidates` and retry with its `chat_id` (`sgchat_...`). |
| `resource_unavailable` | Check whether the asset is available locally. Sightglass only reads local assets. |
| `resource_decode_failed` | The local asset failed decoding or integrity checks (for example `v2_tail_integrity`). |
| `semantic_degraded` (stderr warning) | Dense retrieval was unavailable. Check `retrieval_mode` for the fallback actually used. |
| Empty stdout, exit `0` | The query returned zero rows. For search, check the time range and `coverage` in the stderr warning before drawing conclusions. |
