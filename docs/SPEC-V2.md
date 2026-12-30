# Sightglass v2 — 本机快照、朴素 CLI 与对话簇混合检索规格

**日期：2026-12-26**
**状态：`main` 采用 v2（`2.0.0.dev0`），`V2-M0`–`V2-M4` 已实施。真机普通模型阅读验收单独记录。**
**前代基线：`0.1.0.dev1`（v0.4 代码与双机同步方案已于 `V2-M4` 退役；历史见 Git 提交记录）**

本文档定义 Sightglass v2 的目标架构、命令行契约、密钥与版本边界、本地检索方案和实施切片。文中出现的会话名与联系人（如“友人甲”“示例乙”“读书群”）均为合成占位。软件与功能性代码沿用 `AGPL-3.0-only` 许可，独立文档与图示沿用 `CC BY-NC-SA 4.0`（见 [LICENSING.md](../LICENSING.md)）；复用任何 WGO 机制或代码时，必须保留 [NOTICE.md](../NOTICE.md) 与 [WGO-REUSE-MAP.md](WGO-REUSE-MAP.md) 的溯源边界。规格本身不授予真实账号访问、密钥读取、部署或外部数据发送权限。

---

## 0. 一句话定义与代际取舍

Sightglass v2 在一台 Mac 上完成微信只读快照、附件解析与对话簇混合检索，通过无密钥 CLI 提供上下文。最初设计估计约 2,500–3,500 行。实现规模超过了这一估算。精简的架构约束是由一台 Mac 持有源数据和索引，CLI、SSH 与 MCP 共用同一条查询路径，适配器保持无状态。

核心判断只有一条：当主要阅读方能够直接在本机执行命令、或在受控隔离环境中调用本机 CLI、或通过 tailnet SSH 访问这台 Mac 时，没有必要在远端 VPS 再维护一份 `window.db` 副本、有序 spool、签名游标与逐条云端向量索引。真正需要长期稳固的，是把 macOS 容器权限、APFS 只读快照、密钥隔离、消息身份归属、附件 CAS 与高召回检索做干净。

### 0.1 退场与保留

| 维度 | v0.4 退场项 | v2 保留与承接项 |
| --- | --- | --- |
| 部署拓扑 | 双机 `Mac Edge + Linux Core`、SSH 远端恢复加密卷、`window.db` v10 副本、64 MiB `EdgeSpool` | 单机 macOS 唯一只读源；跨设备通过受限 SSH `ForceCommand` 直调只读命令，不在远端复制状态 |
| 读取协议 | 13 工具、`replica`/`fresh` 与 `resident`/`recent` 状态矩阵、不可变 delivery 文件、`ack_delivery_id`、30 天 `request_id` 重放账本 | 朴素无状态 `sightglass` CLI（JSONL 输出），以及可选的薄封装无状态 `sightglass-mcp`（5 个工具） |
| 语义检索 | 按单条消息切片、后台向 Cloudflare Vectorize 持续上传与维护远端向量空间 | 按时间簇切分对话窗口，本地 `float16` 向量存储 + 词法候选 + RRF + 查询时重排；外发仅保留逐会话显式 opt-in |
| 版本控制 | `Info.plist` 硬编码 `SUPPORTED_PROFILES`，微信小版本升级即阻断旧分片读取 | 数据面校验（SQLCipher page-1 HMAC 与表结构探测）与密钥提取 profile 解耦 |
| 安全与语义底线 | — | 全程 `mode=ro` + `query_only`，零微信写入、零重签/注入、零隐式抓 URL；私聊同分片 `Name2Id` 映射优先于 `status`；引用回复与有界转发 `<recordinfo>` 解析；V2 `.dat` 图片解码与本地 `SpeechAnalyzer` 语音转写；SHA-256 私有 CAS（`0700`/`0600`）；验收不得使用 Pro 模型替代普通模型 |

### 0.2 与 WGO 的边界

Sightglass v2 承担 macOS 上唯一的微信只读源、加密快照与本地附件 CAS 管家角色。下游知识整理工具（如 `we-groupchat-obsidian`）负责群聊归档、主题演进与 Obsidian 投影，可直接消费 Sightglass 的快照或 CLI 输出，不再各自维护一套重复的微信容器权限、SQLCipher 解密、密钥缓存或图片解码实现。

---

## 1. 双层本机架构：Steward 与无密钥朴素 CLI

```mermaid
flowchart LR
    WC["WeChat Container\n(read-only, TCC protected)"] --> ST["Sightglass Steward\n(sightglass steward)"]
    ST --> SNAP["APFS CoW Snapshot\n~/.sightglass/db_snapshot/"]
    ST --> CAS["SHA-256 CAS\n~/.sightglass/cas/"]
    ST --> IDX["Local Window Index\n~/.sightglass/index/"]
    ST --> SOCK["query.sock\n(owner-only Unix socket)"]
    SOCK --> CLI["sightglass CLI\n(stateless JSONL)"]
    SNAP -. "fallback (owner shell)" .-> CLI
    CLI --> SH["Local Shell / Agents"]
    CLI --> SB["Sandboxed Task Runner\n(no keys / no DB access)"]
    CLI --> SSH["Tailnet SSH ForceCommand\n(sightglass-ssh-readonly)"]
    CLI --> MCP["Optional Thin MCP\n(5 stateless tools)"]
```

### 1.1 Sightglass Steward（`sightglass steward`）

Steward 可通过 [LaunchAgent](OPERATIONS.md) 常驻当前用户的 GUI 会话。它负责访问获准读取的微信目录，管理私有密钥缓存 `keys.json`（`0600`）与 `image_aes_key`。可选的 `SightglassSourceAccess.app` 负责源目录书签授权。

APFS 写时复制加密快照发布在 `~/.sightglass/db_snapshot/`：Steward 按默认 300 秒周期（最低可调至 30 秒，并接受按需 `--refresh` 触发）检查 `contact/contact.db`、`session/session.db`、`message/(biz_)?message_*.db`（含 `message_fts.db`）及其 `-wal` 伴生文件的 `(inode, mtime_ns, size)`。有变化时，它在独立子进程内以 `ulimit -f 0` 运行 `/bin/cp -c`，逐一校验非空文件的 `ATTR_CMNEXT_CLONEID` 与源文件一致（避免静默退化为全量字节拷贝），显式拒绝明文 SQLite 源，最后在 `flock` 保护下通过 `renamex_np(RENAME_SWAP)` 与私有 manifest `.sightglass-snapshot.json` 一并原子发布。整个快照过程对微信库零写入、零 checkpoint 干扰，也不在同卷上制造双份数据块占用。

除了落盘快照，Steward 同时监听仅限当前用户访问的 Unix socket `~/.sightglass/query.sock`，作为无密钥本地查询代理（Keyless Local Query Broker）。所有查询、解密、附件提取与本地索引读取都在 Steward 进程内完成，仅把结构化结果写回 socket。这直接解决了半云端、半本地或严格沙盒化任务运行器（sandboxed task runner）的痛点：任务进程无需读取 macOS Keychain、`keys.json` 或任何原始 `.db` 文件，只要获准调用 `sightglass` CLI 并连接 `query.sock`，就能以无密钥方式稳定读取微信上下文。

### 1.2 `sightglass` 朴素 CLI（双模式解析）

CLI 自身不保存业务状态，按以下顺序选择执行通道：

- **Mode A · 无密钥 Broker 模式（默认）**：当 `~/.sightglass/query.sock` 可达时，CLI 只发送结构化只读请求并流式输出 JSONL，调用方进程零密钥接触；附带 `--refresh` 时，先请求 Steward 执行一次有界快照检查再读。
- **Mode B · 本机快照直读回退**：当 Steward 暂时停止或暂停、且调用方本身拥有当前 macOS 用户的私有目录读取权时，CLI 对 `~/.sightglass/` 加 `flock(LOCK_SH)`，核对 `.sightglass-snapshot.json` manifest，仅把本次查询所需的分片解密到进程独占的 `0700` 临时目录，并在正常退出、`SIGTERM` 或 `SIGHUP` 时确定性清理明文副本。沙盒任务若无权读取 `keys.json`，在 Steward 离线时直接返回 `steward_unavailable`，绝不降级猜测或静默空返回。

### 1.3 跨设备与宿主薄适配

- **Tailnet / SSH `ForceCommand`（`sightglass-ssh-readonly`）**：为远端对等节点（remote peer over tailnet）配置独立 SSH 公钥，在 `authorized_keys` 中绑定 `command="..."` 并开启 `no-pty`、`no-port-forwarding`。该包装脚本不拼接 shell，只接受受约束的只读子命令参数，按命名 caller profile 强制执行会话白名单/黑名单、单次行数上限与 `--raw-urls` 开关。参数只认完整拼写，缩写一律拒绝。`resource` 只开放 `meta`、`text` 与 `preview`，其中 `preview` 固定以 `--inline` 返回 base64 字节，远端拿不到 Mac 本机路径。Mac 离线或休眠时直接返回传输层离线错误，不在远端缓存或冒充最新副本。
- **可选薄封装 MCP（`sightglass-mcp`）**：面向仅支持 MCP 的客户端，保留不超过约 200 行的无状态 stdio 桥接，直接映射 `wechat_status`、`wechat_sessions`、`wechat_read`、`wechat_search`、`wechat_resource` 五个只读工具。桥接层不维护服务端游标、`ack_delivery_id` 或独立数据库，也不含任何 SQL、解析或身份合并逻辑。

---

## 2. 朴素命令行契约

### 2.1 全局 I/O 与错误规则

stdout 严格只输出 UTF-8 JSONL（每行一条完整 JSON 对象）；查询成功但无命中时输出零行且退出码为 `0`。进度信息与调试日志禁止进入 stdout。错误与陈旧告警统一以单行 JSON 对象写入 stderr（例如 `{"error":"<code>","message":"..."}` 或 `{"warning":"snapshot_stale",...}`），失败返回非零退出码。

默认情况下，普通消息与会话摘要输出对 URL 做脱敏（剥离凭据、query 与 fragment）；只有在明确授权且显式传入 `--raw-urls`（且 caller profile 允许）时，才返回观察到的原始 URL。产品绝不访问任何消息内 URL，也不主动下载微信尚未落地本机的远程资源。

### 2.2 子命令接口

下表列出 CLI 的默认完整输出。会话、阅读和搜索也支持下节的 `--compact`。

| 命令 | 关键参数 | 行为与输出契约 |
| --- | --- | --- |
| `sightglass status` | `[--diagnostic]` | 报告快照状态（`published_at`、`checked_at`、`latest_file_at`、`stale`）、分片密钥可读性（`verified_shards`、`unreadable_shards`）、微信 bundle 版本（仅作诊断信息，不阻断已验证分片）、Broker 在线状态、CAS 占用与本地语义索引覆盖范围。 |
| `sightglass sessions` | `[--limit 20] [--kind all\|direct\|group] [--refresh]` | 列出最近活跃的私聊与群聊。每行含稳定 `chat_id`、`kind`（`direct`/`group`）、显示名称 `name`、带时区 ISO-8601 `time` 和脱敏摘要 `summary`。 |
| `sightglass contacts` | `[--query Q]` | 按备注、昵称或原生 ID 检索联系人；不同规范 ID 即使重名也逐条保留，绝不合并。 |
| `sightglass groups` | `[--query Q]` | 按群备注、群名或 `@chatroom` ID 检索群聊；无名群保留稳定编号与原始 ID。 |
| `sightglass read <chat>` | `[--limit 100] [--hours H] [--around TS_OR_MSG_ID] [--after TS] [--before TS] [--context 20] [--speaker WHO] [--raw-urls] [--refresh]` | 按时间正序输出指定会话消息。`--around` 以时间戳或 `sgmsg_...` ID 为锚点向前后各取 `--context` 条，解决大群搜索后无法展开后续讨论的问题；`--speaker` 按已验证成员身份过滤；私聊优先依据同分片 `Name2Id` 映射判断发送方，无法核实时保持未解析状态而不误标为本人。每行固定输出 `time`、`msg_id`、`chat_id`、`chat`、`sender_id`、`sender`、`kind`、`text`，存在时附带 `reply_to`、有界 `forwarded_items` 与 `resources` 数组（绝不丢弃附件元数据）。 |
| `sightglass search <query...>` | `[--scope all\|groups\|direct] [--chats A,B] [--days 30] [--after TS] [--before TS] [--mode auto\|lexical\|hybrid\|semantic] [--rerank] [--window 3] [--limit 30] [--raw-urls]` | **默认 `--scope all`，同时覆盖私聊与群聊**（避免静默漏掉私聊）。返回按相关性排序的命中窗口，每行含 `chat_id`、`chat`、`focus_msg_id`、`window_start`、`window_end`、`score`、`retrieval_mode`、窗口内消息列表以及可直接复用的 `read_around` 建议参数。无结果不等于全历史不存在，stderr 或诊断元数据须保留时间窗与索引覆盖信息。 |
| `sightglass resource <msg_id>` | `[--index 0] [--view meta\|path\|text\|preview] [--stage-dir DIR] [--inline]` | 按消息与序号解析附件。命中私有 CAS（`~/.sightglass/cas/sha256/...`）时直接复用；冷附件由 Steward 按需从 `msg/file`、V2 `.dat`（`msg/attach`）解码或经 macOS `SpeechAnalyzer` 将 SILK 语音转为带标注的文本派生结果。`--stage-dir DIR` 将只读副本克隆或复制到调用方获准访问的沙盒目录，供无家目录权限的任务读取 PDF 或图片。`--inline` 只能与 `--view preview` 同用，不能与 `--stage-dir` 同用：图片或 PDF 首页预览以 `data_base64` 和 `byte_size` 随结果返回（单次不超过 12 MiB），不输出 `path`。 |

### 2.3 精简阅读

CLI 与 SSH 的 `sessions`、`read`、`search` 可传 `--compact`。[MCP 对应工具](MCP-CONTRACT.md) 默认启用精简阅读，传 `compact=false` 可取回上表的完整结构和默认数量。显式传入的 `limit`、`context`、`window` 优先，`context=0` 和 `window=0` 可单独取锚点。客户端在查询前选择数量，收到结果后再精简已授权的字段。两种模式沿用相同的 profile、URL 策略和告警。

- `sessions` 默认取 8 个会话，省略 `raw_id`，保留 `chat_id`。
- `read` 默认取最近 20 条，指定 `around` 时取锚点及前后各 3 条。有结果时以一行 JSONL 返回 `chat_id`、`chat` 和按时间正序排列的 `messages`。
- `search` 默认取前 5 个窗口及命中前后各 1 条消息，保留 `chat_id`、`focus_msg_id`、检索模式和命中本身的 `msg_id`。与首条相同的 `coverage` 只输出一次。零命中时 CLI 仍输出零行。

每个 `messages` 数组独立解读。普通文本省略 `kind`。每条保留 `sender`，连续两条的显示名和已确认的 `sender_id` 都相同时，后一条可省略重复的 ID。`unresolved` 逐条标明。`read --compact` 正文预览前 4,096 字，`search --compact` 预览前 1,024 字，引用预览前 256 字，精简转发保留前 8 条；超出时在对应对象标 `truncated: true` 与 `omitted_chars`，并在 `text` 末尾直接追加 `…[+N chars truncated]`。使用 `around` 与 `context=0` 单点展开时，即使携带 `--compact` 或 `compact=true` 也不再裁剪。

只有与前后两条消息均不同秒的普通短文本可省略 `msg_id`。普通分页保留首尾 ID。`around` 和搜索窗口可借助引擎已读到的窗口外邻居确认边缘时间唯一。指定 `speaker` 时逐条保留 ID。锚点、同秒消息、附件和长消息始终保留 ID。将省略 ID 的消息的 `time` 传给 `around` 可找回对应的 `msg_id`。

完整与精简结果均将引用中的原生媒体 XML 转为 `[video]`、`[image]` 等标签，将撤回和群通知转为可读提示。通话记录输出 `kind: "call"`，`text` 保留微信显示的结果，例如通话时长、已取消或已拒绝，发送方是发起通话的一方；被引用时显示为 `[call]`。暂存图片预览的扩展名按实际输出的 MIME 选择，例如 JPEG 原图用 `.jpg`，缩放得到的 PNG 用 `.png`。微信只存了缩略图的图片标 `variant: "thumbnail"`，原图下载到本机后，下一次读取会自动换成原图并标 `variant: "full"`。

---

## 3. 微信版本演进与密钥生命周期

v0.4 的教训之一，是把“微信应用版本精确匹配”写死在读取入口前，导致每一次常规自动更新（如 `4.1.x → 4.2.x`）都把明明仍能解开的旧分片一并锁死。

v2 严格拆分两层事实：

1. **数据面可读性**：打开每个分片前只做 SQLCipher page-1 HMAC 校验与表结构探测（`PRAGMA table_info`）。只要现有缓存密钥能通过校验且表结构可读，Steward 与 CLI 就继续正常服务，仅在 `status` 中把新的 `CFBundleShortVersionString` / `CFBundleVersion` 记作观测信息。
2. **密钥提取 profile**：与具体微信构建绑定的内存偏移、签名掩码或提取流程，只在出现新分片缺密钥、密钥轮换或 page-1 校验失败时触发。失效分片进入明确的 `key_refresh_required` 状态，不影响其他已验证分片的可读性。

所有数据库密钥与 `image_aes_key` 仍仅存于 macOS Keychain 或 `0600` 私有文件，禁止进入命令行参数、环境变量日志、快照 manifest 或 Git 仓库。

---

## 4. 本机对话簇混合检索与重排

### 4.1 为什么按对话簇切片，而不是逐条消息向量化

即时通讯里的单条消息极短、充满口语指代和情绪气泡（如“哈哈哈”“确实”“看楼上”）。按单条消息建向量不仅让索引体积虚增约 8–10 倍，还会让大量无信息短句挤占召回前排。

v2 默认以**对话窗口（dialogue window）**为最小语义检索单元：在同一会话内按时间排序，相邻消息间隔超过 20 分钟即切开新簇；单簇目标长度为 8–15 条消息（或约 800 字符），超长连续讨论按 2 条消息重叠切分。每段窗口拼接为 `[HH:MM] 发言者: 正文`，同时并入本地观察到的链接域名/标题与附件文件名（不含远程抓取）。每个窗口绑定 `(chat_id, shard_generation, start_msg_id, end_msg_id, recipe_id)`，作为可随时删掉重建的派生索引。

### 4.2 词法、稠密向量与重排链路

- **词法通道**：对窗口文本建立独立的 FTS5 索引，使用中文 1/2/3-gram 与英文、数字和标识符 token。`--mode lexical` 要求每个空格分隔的查询词都在窗口内出现。`hybrid` 与 `auto` 用 n-gram `OR` 扩大召回范围，按 BM25 取最多 100 个候选。
- **稠密通道**：本地索引存于 `~/.sightglass/index/semantic.sqlite` 与 `vectors.f16`。25,000 个 1024 维 `float16` 向量约占 49 MiB。Apple Silicon 通过 Accelerate 做余弦扫描，其他平台可用纯 Python 实现。
- **融合与降级**：`auto` 与 `hybrid` 用倒数排名融合（RRF）合并词法与稠密候选。缺少向量索引或编码器、当前范围没有获准向量或编码请求失败时，采用词法排序（`lexical_only`）。显式 `semantic` 缺少索引或编码器时报 `semantic_unavailable`，范围内无合规向量时返回空结果。
- **重排**：显式传入 `--rerank`，或在 `auto` 下启用 `semantic.rerank_default` 并配置重排器，对前 `top_n` 项中合规的窗口重排。失败时保留原排序。每个命中的 `retrieval_mode` 单独反映是否成功参与重排。

### 4.3 隐私分级（三档可选）

| 档位 | 运行位置 | 网络外发 | 适用范围 |
| --- | --- | --- | --- |
| Tier 1 · 本机推理（默认推荐） | 本机 Apple Silicon（MLX / ONNX / 本地 `llama.cpp`，如 `bge-m3`、`Qwen3-Embedding-0.6B`、`bge-reranker-v2-m3`） | 零外发 | 全部已开启检索的私聊与群聊 |
| Tier 2 · 自建私有端点 | 算力归操作者所有的 OpenAI 兼容 `/v1/embeddings` 或 `/v1/rerank`（loopback 或 tailnet 隧道） | 仅限私有内网 | 明确配置后的会话 |
| Tier 3 · 外部托管 API（严格 opt-in） | 第三方托管模型 | 仅白名单文本与有合规候选的 query | 仅限显式写入 `semantic.egress_allowlist` 的精确会话列表，默认关闭 |

`semantic.embed.tier` 与 `semantic.rerank.tier` 独立生效。Tier 3 按原生 username 或稳定 `chat_id` 精确匹配。查询向量请求需要在当前 profile、会话范围和时间范围内至少有一个获准向量。重排请求只包含前 `top_n` 中获准的窗口，并只在这些窗口原有的位置之间交换顺序。对应步骤缺少合规候选时，连查询本身也留在本地。

`semantic.embed.profile` 可填一个已配置的 caller profile 名称，此后只为该 profile 可读的会话生成向量，后台回填和 `index --embed` 都遵守这一限制。被跳过的会话仍进入词法索引，它们已有的向量在下一次向量编码时解除引用并清零；槽位编号不变，回收文件空间需要 `index --rebuild`。名称写错时停止全部向量编码，并报 `config_invalid`，不会退回为全部编码。

---

## 5. 文档与视觉重制准则

v2 同步收紧仓库的写作与视觉标准：

- **文档**：以人可直接读完的紧凑中英双语说明为准。命令参数、状态码和覆盖边界优先落进简洁表格，不再堆叠数百行重复的运维免责叙事；历史验收按日期和来源记录，不把合成测试绿灯冒充为真实宿主可用。
- **视觉（`V2-M4`）**：保留两片珠光玻璃夹窄缝的原始 `mark.svg` 作为视觉锚点，在合适光学比例下重做封面与架构图。采用日间瓷白/浅纸编辑风格与衬线标题层次，替换 v1 厚重拼板式 `banner.png` 与出现文字穿线的 `architecture.svg`；任何 SVG 交付前必须在常见阅读宽度与灰度下渲染目检，确认零穿线、零裁切。

---

## 6. 实施切片与旧版退场路线

v2 施工按五个可独立验证的切片推进，每片均须以合成加密 SQLCipher 夹具和普通模型（禁止 Pro 替代）验证消费端实际输出正文，而不是仅校验 ID 或状态位：

| 切片 | 范围 | 验收判据 |
| --- | --- | --- |
| `V2-M0` | Steward APFS `cp -c` 加密快照发布器、page-1 解耦分片读取器、无密钥 `query.sock` broker、`sightglass` 基础命令（`status`/`sessions`/`contacts`/`groups`/`read` 尾部） | 合成加密分片上完成零字节克隆、manifest 校验、版本变更不误锁分片、无密钥调用成功与离线明确报错 |
| `V2-M1` | 同分片 `Name2Id` 私聊归属、引用回复/有界转发/链接解析、`--around`/`--after`/`--before`/`--context`/`--speaker` 上下文切片、caller ACL profile | 覆盖同名消歧、同秒排序、私聊不误标本人、URL 默认脱敏与 `--raw-urls` 授权边界 |
| `V2-M2` | `resource` 子命令、SHA-256 私有 CAS、V2 `.dat` 图片解码、macOS `SpeechAnalyzer` SILK 语音转写、冷附件经 Steward 按需物化、`--stage-dir` 沙盒交付 | 合成图片/PDF/文本与 `say` 合成语音端到端可读；沙盒目录交付不泄露密钥或无关附件 |
| `V2-M3` | 对话簇切片器、本地词法 1/2/3-gram + `float16` 向量索引、RRF 融合、`bge-reranker-v2-m3` 同级重排、`sightglass search`（默认 `--scope all`） | 合成语料上验证同义口语召回、私聊不漏搜、未命中不伪造存在、缺索引时显式降级 `lexical_only` |
| `V2-M4` | `sightglass-ssh-readonly` `ForceCommand` 包装、可选 `<200` 行无状态 `sightglass-mcp`、退役 v0.4 `window.db`/`EdgeSpool`/Vectorize 路径、中英 README 与封面/架构图重制 | 普通模型完成端到端真实阅读验收；`uv build` 与 wheel 检查通过；SVG 视觉目检零穿线 |

v0.4 的双机同步实现和旧规格已于 `V2-M4` 退役。前代基线可查 Git 提交 `4534371`。各切片的实现和验收状态见[实施计划](IMPLEMENTATION-PLAN.md)与[当前状态](current-state.md)。
