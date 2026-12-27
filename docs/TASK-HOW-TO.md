# Keyless Task & Agent Usage Guide (`sightglass` CLI)

This guide is designed to be pasted into—or referenced from—any fresh local agent session or sandboxed task runner (for example Gemini Task) that should read WeChat conversations, search dialogue windows, and inspect images, PDFs, or voice messages **without** touching Keychain, `keys.json`, or raw WeChat databases.

## 1. Ready-to-paste opener / 开场一句话模板

**中文：**

```text
用本机 `<account_home>/.local/bin/sightglass`（stdout 为 UTF-8 JSONL）读取微信记录；在 macOS Seatbelt 沙盒（如 Gemini Task）中运行该命令需开启 `RequiresNetworkAccess: true` / `network-outbound` 权限，因为 macOS Seatbelt 会一并限制本地 `AF_UNIX` domain socket 的 `connect()`。若沙盒挂载了 `~` 但把 `$HOME` 指到隔离目录，只要未显式传 `--home` / `SIGHTGLASS_HOME`，CLI 会自动按当前 UID 账户目录（`pwd.getpwuid`）找到 `<account_home>/.sightglass/query.sock`（`SIGHTGLASS_SOCKET` 仍可作为显式覆盖）。看图或文件时用 `--stage-dir <当前任务可写的绝对临时目录>` 拿 `0400` 只读副本，语音/PDF/文本先试 `--view text`。不要读取 `~/.sightglass/keys.json` 或微信容器目录。
```

**English:**

```text
Read WeChat via `<account_home>/.local/bin/sightglass` (UTF-8 JSONL on stdout). On macOS Seatbelt task runners (such as Gemini Task), enable `RequiresNetworkAccess: true` / `network-outbound` because macOS Seatbelt gates local `AF_UNIX` domain socket `connect()` under `network-outbound`. In sandboxes that mount `~` while overriding `$HOME` and blocking `~/Library`, omitting `--home` / `SIGHTGLASS_HOME` lets the CLI automatically discover `<account_home>/.sightglass/query.sock` via the process UID (`pwd.getpwuid`); `SIGHTGLASS_SOCKET` remains available as an explicit override. Stage images or PDFs into a task-writable absolute temp directory with `--stage-dir <dir>` (`0400` read-only copies), and use `--view text` first for voice transcripts, PDFs, and text files. Never read `~/.sightglass/keys.json` or the WeChat container.
```

## 2. Plain-language workflow / 常用连招

先用 `sightglass sessions --compact` 查看最近 8 个会话，或用 `sightglass search "关键词" --compact` 看前 5 个命中。用命中的 `chat_id` 和 `focus_msg_id` 执行 `sightglass read <chat_id> --around <focus_msg_id> --compact`，可在一行 JSONL 的 `messages` 里看到锚点及前后各 3 条。若正文或引用标有 `truncated`，用 `sightglass read <chat_id> --around <msg_id> --context 0` 取回这条消息。附件沿用消息的 `msg_id` 和 `resources` 里的 `index`。

| What you want / 你怎么说 | Command the agent runs / 背后执行 | Notes / 说明 |
| --- | --- | --- |
| 最近哪些会话在聊、找「友人甲」或「读书群」 | `sightglass sessions --limit 15`<br>`sightglass contacts --query "友人甲"`<br>`sightglass groups --query "读书群"` | 同名联系人/群聊不会合并；遇重名直接取返回的 `sgchat_...` 作为后续选择器。 |
| 跨私聊和群聊搜话题（刚聊完要立刻搜到） | `sightglass search "关键词" --days 30`<br>`sightglass search "关键词" --days 30 --refresh`<br>`sightglass search "口语同义表达" --days 30 --rerank`<br>`sightglass search "精确词组" --days 30 --mode lexical` | 默认 `--scope all` 同时覆盖私聊与群聊。`--refresh` 先触发一次有界快照检查；`--rerank` 开启交叉编码器精排（慢于默认 `hybrid`）；`--mode lexical` 执行严格子串 `AND`。 |
| 展开某条命中的前后完整上下文，或只看某人发言 | `sightglass read <chat_id> --around <focus_msg_id> --context 25`<br>`sightglass read <chat_id> --limit 50`<br>`sightglass read <chat_id> --hours 6 --speaker "友人甲"` | `--speaker 我` 可筛选自己发出的消息；普通输出默认脱敏 URL 凭据/query/fragment，仅在明确需要且 profile 允许时加 `--raw-urls`。 |
| 看语音转写、PDF/文本正文、图片或首页预览 | `sightglass resource <sgmsg_...> --view text`<br>`sightglass resource <sgmsg_...> --view path --stage-dir /tmp/task-stage`<br>`sightglass resource <sgmsg_...> --view preview --stage-dir /tmp/task-stage` | 语音经本地 `SpeechAnalyzer` 转写并缓存；`--view preview` 生成 `<= 1280px` 图片或 PDF 首页 PNG。多附件消息可加 `--index 1` 等。 |

## 3. Optional MCP bridge / MCP 客户端接入

If a host client only supports MCP tools instead of shell commands, register `$HOME/.local/bin/sightglass-mcp` as a stateless stdio server (optionally pinned with `--profile <name>`). It exposes the same keyless path via five read-only tools: `wechat_status`, `wechat_sessions`, `wechat_read`, `wechat_search`, and `wechat_resource`. Sessions, reads and searches default to the CLI's `--compact` view. Set `compact=false` to request full rows. Pass the hit's `chat_id` and `focus_msg_id` to `wechat_read` as `chat` and `around`. See [MCP-CONTRACT.md](MCP-CONTRACT.md).

## 4. Common status & error codes / 常见状态速查

| Signal | Meaning & next step |
| --- | --- |
| `steward_unavailable` (exit `2`) | Steward `query.sock` is offline and the caller lacks access to `keys.json`. If `details.reason == "socket_connect_blocked"`, the sandbox denied `AF_UNIX` `connect()` (`EPERM`)—re-run with `RequiresNetworkAccess: true` / `network-outbound`. Otherwise check `com.indeliblevivi.sightglass.steward` (`sightglass status --diagnostic`). |
| `chat_ambiguous` | Multiple contacts or groups share the same display name. Re-run with the exact `chat_id` (`sgchat_...`) from `details.candidates`. |
| `resource_unavailable` | WeChat has not downloaded the remote asset to local disk (Sightglass never fetches remote URLs or assets implicitly). |
| `resource_decode_failed` | Local V2 `.dat` image or attachment failed integrity checks (for example `v2_tail_integrity`). |
| `semantic_degraded` (stderr warning) | Dense vector index is empty or the embedding endpoint is unreachable; search automatically falls back to `lexical_only`. |
| Empty stdout, exit `0` | Query succeeded with zero matches inside the requested time window (does not prove full-history absence). |
