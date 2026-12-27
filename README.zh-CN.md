<p align="center"><img src="docs/assets/banner.png" alt="Sightglass — 让对话进入视野" width="100%"></p>

[English](README.md) · **简体中文** · [v2 规格](docs/SPEC-V2.md) · [Task 用法](docs/TASK-HOW-TO.md) · [架构](docs/ARCHITECTURE.md) · [MCP 契约](docs/MCP-CONTRACT.md) · [运维](docs/OPERATIONS.md)

# Sightglass

**一台 Mac 持有源权限，其余一切调用无密钥。**

Sightglass v2 是运行在 macOS 本机的只读微信底座：常驻 Steward 发布 APFS 写时复制加密快照、把附件解入私有 SHA-256 CAS、维护对话簇混合检索索引，并通过仅限本机同 UID 的 `query.sock` 提供无密钥 JSONL 查询。本地 shell、沙盒任务运行器、tailnet SSH 节点与可选 5 工具 MCP 桥接均不接触密钥或原始微信库。

<p align="center"><img src="docs/assets/architecture.svg" alt="Sightglass v2 本机架构" width="100%"></p>

## 执行模式

| 模式 | 通道 | 密钥与数据库边界 |
| --- | --- | --- |
| Mode A（默认） | `sightglass` → `$SIGHTGLASS_HOME/query.sock` 或 `$SIGHTGLASS_SOCKET`（`0600`，同 UID） | 密钥与读取句柄仅在 Steward 进程内；调用方完全无密钥 |
| Mode B（回退） | 本机 owner shell 在 `flock(LOCK_SH)` 下直读 `db_snapshot/` | 按需将目标分片懒解密至独占 `0700` 临时目录，退出或收到 `SIGTERM`/`SIGHUP` 时清理 |

当 `query.sock` 离线且调用方无权读取 `keys.json`（如沙盒任务）时，CLI 直接返回 `{"error":"steward_unavailable",...}`（退出码 `2`），不猜不空返。Mode B 遇到未使用表中的 WCDB 重复溢出页导致 `sqlcipher_export` 失败时，会自动回退至先折叠 `-wal`、逐页校验 HMAC-SHA512 的 SQLCipher 4 AES-256-CBC 解密路径。

## 命令行参考

stdout 严格输出 UTF-8 JSONL（无命中时输出零行且退出码 `0`）；错误与告警以单行 JSON 写入 stderr。默认对 URL 剥离凭据、端口、query 与 fragment，仅在授权且显式传入 `--raw-urls` 时放行。

| 命令 | 用途与关键参数 |
| --- | --- |
| `sightglass status` | 快照新鲜度、分片校验状态、微信 bundle 版本（仅诊断）、Broker 状态、CAS 占用与索引覆盖（`--diagnostic`） |
| `sightglass sessions` | 列出最近活跃的私聊与群聊（`--limit 20`、`--kind all\|direct\|group`、`--refresh`） |
| `sightglass contacts` | 按备注、昵称或原生 ID 查联系人，重名逐条保留不合并（`--query Q`） |
| `sightglass groups` | 按备注、群名或 `@chatroom` ID 查群聊（`--query Q`） |
| `sightglass read <chat>` | 按时间正序输出消息，含 `v6.r2` `Name2Id` 归属、引用回复、有界转发 `<recordinfo>` 与附件元数据（`--limit`、`--hours`、`--around`、`--after`、`--before`、`--context 20`、`--speaker`、`--raw-urls`、`--refresh`） |
| `sightglass search <query...>` | 对话窗口检索，默认 `--scope all` 同时覆盖私聊与群聊（`--chats`、`--days 30`、`--after`、`--before`、`--mode auto\|lexical\|hybrid\|semantic`、`--rerank`、`--window 3`、`--limit 30`、`--raw-urls`） |
| `sightglass resource <msg_id>` | 命中私有 SHA-256 CAS，按需解码 V2 `.dat` 图片、提取 PDF/GB18030 文本、用 `SpeechAnalyzer` 转写 SILK 语音，并可通过 `--stage-dir DIR` 投递只读副本（`0400`）（`--index 0`、`--view meta\|path\|text\|preview`） |
| `sightglass index` | 构建或增量更新本地 FTS5 与可选 `float16` 向量索引（`--days 90`、`--after`、`--chats`、`--embed`、`--embed-limit N`、`--rebuild`） |
| `sightglass steward` | 启动常驻 APFS 快照发布器与 `query.sock` 代理（`--source-root`、`--keys-file`、`--interval 300`、`--once`） |

### Agent 快速阅读

用 `sightglass sessions --compact` 看最近 8 个会话，`sightglass read <chat_id> --compact` 用一行 JSONL 读最近 20 条消息，`sightglass search "项目" --compact` 看前 5 个命中及其前后各 1 条消息。用 `sightglass read <chat_id> --around <focus_msg_id> --context 3` 展开某个命中。只需一条消息或其中的完整引用时，传入这条消息本身的 `msg_id`，把 `--context` 设为 `0`。

每个精简结果的 `messages` 数组独立解读，省略的 `sender_id` 沿用上一条。短文本若省略了 `msg_id`，把它的 `time` 传给 `--around` 即可找回 ID。搜索命中可直接用 `focus_msg_id` 展开。

CLI 和 SSH 默认逐行输出完整记录。[MCP 桥接](docs/MCP-CONTRACT.md) 的这三个工具默认返回精简结果，传 `compact=false` 恢复原来的逐行结构和数量。两种模式均优先采用显式指定的数量。

## 对话簇混合检索与隐私档位

按 20 分钟间隔切分、8–15 条消息（约 800 字）重叠 2 条的对话窗口建索引：词法通道使用中文 1/2/3-gram + ASCII FTS5，稠密通道将归一化 `float16` 向量经 Apple Silicon Accelerate（`vImage` + `cblas_sgemv`）全量扫描（附可移植回退），以 RRF 融合并支持可选交叉编码器重排。向量索引或重排器不可用时明确降级为 `lexical_only`。

| 档位 | 运行位置 | 网络外发 |
| --- | --- | --- |
| Tier 1（默认） | 本机 loopback（MLX / ONNX / `llama.cpp`） | 零外发 |
| Tier 2 | 操作者自建局域网或 tailnet 私有 `/v1/embeddings` / `/v1/rerank` | 仅私网 |
| Tier 3（显式 opt-in） | 外部托管 API | 仅限 `semantic.egress_allowlist` 精确列出的会话 |

## 薄适配器

- `sightglass-ssh-readonly --profile <name>` 供 SSH `authorized_keys` `ForceCommand` 使用，不启动 shell，强制绑定非 owner 最小权限 profile，拦截 `steward`/`index`/`--home`/`--profile`/`--stage-dir`，并将 `resource --view` 限制为 `meta` 或 `text`。
- `sightglass-mcp` 是不足 200 行的无状态 stdio 桥接，仅暴露 `wechat_status`、`wechat_sessions`、`wechat_read`、`wechat_search`、`wechat_resource` 五个只读工具。

## 合成数据快速体验

```bash
git clone https://github.com/IndelibleVivi/sightglass.git
cd sightglass
uv sync --frozen --extra dev
uv run python examples/synthetic_read.py
```

示例无需微信、Keychain 或 `sqlcipher3`，在临时目录解码合成 V2 `.dat` PNG、构建含 8 维 `float16` 向量的对话簇索引，并通过无密钥 `query.sock` 输出 `sightglass.v2.synthetic-smoke.v1`。

## macOS 本机接入

```bash
brew install sqlcipher poppler
uv sync --frozen --extra dev --extra macos-wechat --extra voice
bash scripts/compile-voice-helper.sh   # 可选 SpeechAnalyzer 语音助手
```

生产运行时请将构建好的 wheel 装入**本机内置 APFS 无空格路径**的独立非可编辑 venv（避免外置卷触发 macOS LaunchAgent TCC 拒绝）。`keys.json`（`0600`）、`config.json`（`0600`）、LaunchAgent 与可选 `SightglassSourceAccess.app` 书签租约详见 [运维指南](docs/OPERATIONS.md)。

## 安全边界与许可

Sightglass 对微信库全程 `mode=ro` + `query_only`，零写入、零注入/重签、零隐式抓 URL，真实账号与凭据永不入库。软件采用 `AGPL-3.0-only`，独立文档与图示采用 `CC BY-NC-SA 4.0`（见 [LICENSING.md](LICENSING.md)、[NOTICE.md](NOTICE.md) 与 [WGO 复用说明](docs/WGO-REUSE-MAP.md)）。当前状态见 [current-state.md](docs/current-state.md)。
