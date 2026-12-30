<p align="center"><img src="docs/assets/banner.png" alt="Sightglass — 让对话进入视野" width="100%"></p>

[English](README.md) · **简体中文** · [v2 规格](docs/SPEC-V2.md) · [Task 用法](docs/TASK-HOW-TO.md) · [架构](docs/ARCHITECTURE.md) · [MCP 契约](docs/MCP-CONTRACT.md) · [运维](docs/OPERATIONS.md)

# Sightglass

**在自己的 Mac 上读微信，让工具按需取上下文。**

Sightglass v2 是本机优先的 macOS 只读微信阅读工具。你可以一起搜索私聊和群聊，展开命中前后的消息，查看已保存到本机的附件。CLI 输出 JSONL。常驻的 Steward 管理数据库密钥，通过仅限当前用户的 Unix socket（`query.sock`）为本地 shell、沙盒任务、SSH 客户端和可选的五工具 MCP 桥接提供无密钥查询。

## 合成数据快速体验

在 macOS 或 Linux 装好 Git 和 [uv](https://docs.astral.sh/uv/) 即可运行。示例在临时目录中完成，无需微信账号、Keychain 权限、SQLCipher 或模型服务。

```bash
git clone https://github.com/IndelibleVivi/sightglass.git
cd sightglass
uv run --locked --isolated python examples/synthetic_read.py
```

搜「房租」，会找到一条讨论「合租和押金」的消息。示例用固定的八维合成向量让命中结果可复现，还会解码一张生成的图片，并通过无密钥 socket 读取消息。

```json
{
  "schema": "sightglass.v2.synthetic-smoke.v1",
  "broker_mode": "keyless_query_sock",
  "sessions": 2,
  "search_hits": 1,
  "retrieval_mode": "hybrid",
  "query": "房租",
  "match": {
    "sender": "友人甲",
    "text": "周末去聊合租和押金细节"
  },
  "decoded_image_mime": "image/png"
}
```

## 执行模式

Steward 发布 APFS 写时复制加密快照，将解码后的附件存入私有 SHA-256 内容寻址存储，并维护本地检索索引。

<p align="center"><img src="docs/assets/architecture.svg" alt="Sightglass v2 本机架构" width="100%"></p>

| 模式 | 通道 | 密钥与数据库边界 |
| --- | --- | --- |
| Mode A（默认） | `sightglass` → `$SIGHTGLASS_HOME/query.sock` 或 `$SIGHTGLASS_SOCKET`（`0600`，同 UID） | 密钥与读取句柄仅在 Steward 进程内；调用方完全无密钥 |
| Mode B（回退） | 本机 owner shell 在 `flock(LOCK_SH)` 下直读 `db_snapshot/` | 按需将目标分片懒解密至独占 `0700` 临时目录，退出或收到 `SIGTERM`/`SIGHUP` 时清理 |

当 `query.sock` 离线且调用方无权读取 `keys.json`（如沙盒任务）时，`sightglass` 以退出码 `2` 返回 `{"error":"steward_unavailable",...}`。遇到未使用表中的 WCDB 重复溢出页导致 `sqlcipher_export` 失败时，Mode B 会在一次性副本中折叠 `-wal`，并在 SQLCipher 4 解密过程中逐页校验 HMAC。

## 命令行参考

stdout 严格输出 UTF-8 JSONL（无命中时输出零行且退出码 `0`）；错误与告警以单行 JSON 写入 stderr。默认对 URL 剥离凭据、端口、query 与 fragment，仅在授权且显式传入 `--raw-urls` 时放行。

| 命令 | 用途与关键参数 |
| --- | --- |
| `sightglass status` | 快照新鲜度、分片校验状态、微信 bundle 版本（仅诊断）、Broker 状态、CAS 占用与索引覆盖（`--diagnostic`） |
| `sightglass sessions` | 列出最近活跃的私聊与群聊，群摘要带发言人前缀（`--limit 20`、`--kind all\|direct\|group`、`--unread`、`--hours H`、`--refresh`） |
| `sightglass contacts` | 按备注、昵称或原生 ID 查联系人，重名逐条保留不合并（`--query Q`） |
| `sightglass groups` | 按备注、群名或 `@chatroom` ID 查群聊（`--query Q`） |
| `sightglass read <chat>` | 按时间正序输出消息，含 `v6.r2` `Name2Id` 归属、群名片、引用回复、全量 64 条转发 `<recordinfo>`、位置/名片/视频号/转账/红包/拍一拍/笔记解析、已缓存语音转写与附件元数据（`--limit`、`--hours`、`--around`、`--after`、`--before`、`--context 20`、`--speaker`、`--transcribe`、`--raw-urls`、`--refresh`） |
| `sightglass search <query...>` | 对话窗口检索，默认 `--scope all` 同时覆盖私聊与群聊（`--chats`、`--days 30` 且 `0` 代表全量历史、`--after`、`--before`、`--mode auto\|lexical\|hybrid\|semantic`、`--rerank`、`--window 3`、`--limit 30`、`--raw-urls`） |
| `sightglass resource <msg_id>` | 命中私有 SHA-256 CAS，按需解码 V2 `.dat` 图片、提取 PDF/GB18030/`.docx`/`.xlsx`/`.pptx` 文本、用 `SpeechAnalyzer` 转写 SILK 语音，可通过 `--stage-dir DIR` 投递只读副本（`0400`），或用 `--inline` 以 base64 返回预览（`--index 0`、`--view meta\|path\|text\|preview`） |
| `sightglass index` | 构建或增量更新本地 FTS5 与可选 `float16` 向量索引（`--days 90` 且 `0` 代表全量历史、`--after`、`--chats`、`--embed`、`--embed-limit N`、`--rebuild`） |
| `sightglass prune` | 清理超期或超限的 `cas/sha256/` 大文件与失效绑定，完整保留 `cas/transcripts/` 语音转写（仅限 owner；`--max-mb 512`、`--days 30`、`--dry-run`） |
| `sightglass steward` | 启动常驻 APFS 快照发布器、15 秒冷却按需鲜度检查、后台词法同步与 `query.sock` 代理（`--source-root`、`--keys-file`、`--interval 300`、`--once`） |

### Agent 快速阅读

用 `sightglass sessions --compact` 看最近 8 个会话，`sightglass read <chat_id> --compact` 用一行 JSONL 读最近 20 条消息（单条最多 4,096 字），`sightglass search "项目" --compact` 看前 5 个命中（单条最多 1,024 字）及其前后各 1 条消息。发生任何正文或引用裁剪时，除 `truncated: true` 外还会附带 `omitted_chars` 并在文本末尾直接拼入 `…[+N chars truncated]`。用 `sightglass read <chat_id> --around <focus_msg_id> --context 3` 展开某个命中；传入 `--around <msg_id> --context 0` 时，即使带着 `--compact` 或 `compact=true` 也会返回未裁剪的全文、引用与转发记录。

每个精简结果的 `messages` 数组独立解读，省略的 `sender_id` 沿用上一条。短文本若省略了 `msg_id`，把它的 `time` 传给 `--around` 即可找回 ID。搜索命中可直接用 `focus_msg_id` 展开。

CLI 和 SSH 默认逐行输出完整记录。[MCP 桥接](docs/MCP-CONTRACT.md) 的这三个工具默认返回精简结果，传 `compact=false` 恢复原来的逐行结构和数量。两种模式均优先采用显式指定的数量。

## 对话簇混合检索与隐私档位

Sightglass 按对话窗口建索引。消息间隔超过 20 分钟就切开，单个窗口约 8–15 条消息或 800 个字符，相邻窗口重叠 2 条。检索时用倒数排名融合（RRF）合并 FTS5 词法命中和可选的本地 `float16` 向量结果。向量扫描在 Apple Silicon 上使用 Accelerate，也提供可移植实现。

向量索引或编码器不可用时，`auto` 和 `hybrid` 会使用词法检索。显式指定 `semantic` 需要两者都可用。可选的重排步骤失败时，保留此前的排序。向量编码与重排分别配置隐私档位。

| 档位 | 运行位置 | 网络外发 |
| --- | --- | --- |
| Tier 1（默认） | 本机 loopback（MLX / ONNX / `llama.cpp`） | 零外发 |
| Tier 2 | 操作者自建局域网或 tailnet 私有 `/v1/embeddings` / `/v1/rerank` | 仅私网 |
| Tier 3（显式 opt-in） | 外部托管 API | 仅发送 `semantic.egress_allowlist` 精确列出的会话窗口。有合规候选时才发送查询。 |

## 薄适配器

- `sightglass-ssh-readonly --profile <name>` 供 SSH `authorized_keys` `ForceCommand` 使用，不启动 shell，强制绑定非 owner 最小权限 profile，拦截 `steward`/`index`/`prune`/`--home`/`--profile`/`--stage-dir`，拒绝缩写参数，并将 `resource --view` 限制为 `meta`、`text` 或 `preview`。预览以 base64 随结果返回图片字节，不返回 Mac 上的路径。
- `sightglass-mcp` 是不足 200 行的无状态 stdio 桥接，仅暴露 `wechat_status`、`wechat_sessions`、`wechat_read`、`wechat_search`、`wechat_resource` 五个只读工具。

## macOS 本机接入

读取自己的账号需要获准访问微信目录，并自行提供数据库密钥。可选的语音助手面向运行 macOS 26 的 Apple Silicon 设备。

```bash
brew install sqlcipher poppler
uv sync --frozen --extra dev --extra macos-wechat --extra voice
bash scripts/compile-voice-helper.sh   # 可选 SpeechAnalyzer 语音助手
```

生产运行时请将构建好的 wheel 装入**本机内置 APFS 无空格路径**的独立非可编辑 venv（避免外置卷触发 macOS LaunchAgent TCC 拒绝）。`keys.json`（`0600`）、`config.json`（`0600`）、LaunchAgent 与可选 `SightglassSourceAccess.app` 书签租约详见 [运维指南](docs/OPERATIONS.md)。

## 安全边界与许可

Sightglass 对微信库全程 `mode=ro` + `query_only`，零写入、零注入/重签、零隐式抓 URL，真实账号与凭据永不入库。软件采用 `AGPL-3.0-only`，独立文档与图示采用 `CC BY-NC-SA 4.0`（见 [LICENSING.md](LICENSING.md)、[NOTICE.md](NOTICE.md) 与 [WGO 复用说明](docs/WGO-REUSE-MAP.md)）。当前状态见 [current-state.md](docs/current-state.md)。
