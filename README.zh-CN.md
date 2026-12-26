<p align="center"><img src="docs/assets/banner.png" alt="Sightglass — 让对话进入视野" width="100%"></p>

**简体中文** · [English](README.md) · [架构](docs/ARCHITECTURE.md) · [操作指南](docs/OPERATIONS.md) · [MCP contract](docs/MCP-CONTRACT.md)

# Sightglass

**让微信留在本机，让 reader 只看到这次需要的现场。**

Sightglass 是一个采用 macOS native source 与 portable core 的实验性 read-only 微信阅读服务。它通过 MCP 向明确授权的客户端提供会话、成员、逐条消息和本地附件，并显式报告 source receipt、读取范围与缺口。Sightglass daemon 不生成摘要。可选 semantic recall 仅在 operator 明确配置并授权外发后使用 Cloudflare Workers AI 与 Vectorize，默认 disabled。

它适合需要查看原始对话、聚焦一个成员、打开消息里的文件，或从已确认的阅读位置继续往下看的 reader。微信数据库与 key 留在 Mac。Local 模式的 admitted state 与 processing 也留在本机；明确配置 Linux core 后，已授权的 Sightglass state 与有界 captured pages/resources 会进入 core。Tool 内容交给连接的客户端，并受该客户端的数据处理规则约束。

> **v2 切片 `V2-M0`–`V2-M3` 已与 v0.4 并存落地（2026-12-26）。** 在 `spec/v2-local-first` 分支上，[Sightglass v2 规格说明](docs/SPEC-V2.md) 定义的 APFS 加密快照 Steward、无密钥 `query.sock` 代理、朴素 `sightglass` CLI、归属/上下文解析、附件 CAS/`--stage-dir` 沙盒投递以及对话簇混合检索（`sightglass search` / `index`）均已落在 `src/sightglass/v2/` 并挂出 `sightglass` 命令入口。后续仍待推进 `V2-M4`（薄适配器、v0.4 退役与文档/视觉重制）；下文 `0.1.0.dev1` 实现暂留至切换完成。

> **开发预览 · `0.1.0.dev1`。** Native source 支持精确的微信 **4.1.13 / build 269602 / arm64** 和 **4.1.15 / build 270115 / arm64** profiles，需要 operator 自行提供并验证数据库 key。Sightglass 不提取这些 key。4.1.15 尚无经过验证的 sticker 解密 offset，这类本地贴纸明确报告 unavailable，普通消息仍可读取。配置真实账号前，先运行 synthetic 示例。公开与许可状态见 [Current state](docs/current-state.md) 和 [Notices](NOTICE.md)。

## 日常看微信

先调用 `wechat_read_inbox()`。默认 `mode="recent"` 从已观察的会话目录列出最近联系的
contacts 和 groups，正文没有缓存的会话也会出现；`kinds=["direct"]` 只看私聊。
选定一项后，沿它的 `read_action` 调用 `wechat_read_messages(mode="recent")`。
后续新回复使用 `mode="updates"`；reader 处理完一页后再 ACK，未 ACK 的重试返回同一份 pending payload。

新的普通 remote recent 和 updates 请求在 Mac edge 已连接时自动获取当前 source 消息，不需要先建
history job、保留整段历史或启用 semantic index。离线时只返回仍可读取的 resident 消息，
明确标注 bounded freshness。没有预览会标为 `latest_state="not_resident"`，不表示这个
contact 没有消息。Inbox 的 `mode="resident"` 则只查看缓存正文的活动。
`include_latest="text"` 仅增加已有 resident preview，并附自己的时间；比目录活动旧的
缓存预览标为 `older_resident`。

## 可选 Mac edge 与 Linux core

可选 remote core 属于开发预览；安装与 production cutover 按
[VPS 迁移操作](docs/VPS-MIGRATION.md)执行。仍使用同一套十三个 tools 与 schema-v10 state。
薄 Mac edge 只拥有 native read-only session 和一个 64 MiB ordered spool；Linux core 独占
`window.db`、reader ACK、immutable deliveries、CAS、processing 与 MCP。Edge 主动建立固定
SSH stdio 连接；Sightglass 没有 public listener，也不开放任意 provider-method RPC。

Edge 保留一份有界的私有连接诊断 snapshot，区分 control 阶段错误，不保存聊天内容、
request ID 或 source 路径。它是已观察状态，不能单独证明连接在线或消息已刷新。

Remote capture 受已 enrollment 的固定会话集合限制。Reader 的 `all_except_denylist`
不会扩大独立的 source-egress grant；新会话需 operator 纳入后才能远端发现和读取。

Native 私聊先使用同 shard 的 sender identity，再解释 status hint；已映射到联系人的
消息不会因 status 被归成自己。其他无法核实的原生 sender mapping 保持 unresolved，
正文仍可读。独立 native self username binding（包括可靠的本人会话归属）仍未完成；
具体边界见 [source identity](docs/SOURCE-ADAPTER.md#stable-source-identity)。

可选的 [macOS source-access helper](docs/SOURCE-ACCESS.md) 可持久只读访问单个
已配置账号目录。它通过明确的系统 picker 和经过认证的 bookmark
交接工作，复用现有 Edge credential，原凭据不会交给 helper。准备阶段只生成新的
shadow config；真实目录授权与重启验收仍是独立 operator 步骤。它默认不启用，普通
package upgrade 也不会安装或授权它。

Core 加密卷由 Mac 持 key 时，可在明确安装后由 Mac 后台恢复任务接住 VPS reboot。
它先通过固定 SSH capability 查询，只有卷未解锁时才读取已有 Keychain item；卷已挂载、
服务被有意停止时保留停机状态。恢复仍需要 Mac 在线且 Keychain 可非交互读取。
安装、维护暂停和手动恢复见
[vault recovery 操作](docs/VPS-MIGRATION.md#mac-held-vault-automatic-recovery)。

macOS 访问另一个 app 的受保护 data container 时，每个新 edge 进程（包括受管重启）
都可能需要 owner 亲自确认 App Data 提示。确认后还要验证实际 handshake 与 fresh
read，见 [操作说明](docs/VPS-MIGRATION.md#owner-activation-与原-tunnel-路由)。

Remote config 默认 `view="replica"`：Mac 离线时，消息、搜索、链接、retrieval、resource
catalog 与 cached bytes 仍从 admitted state 读取。结果明确标注 partial resident coverage
与 bounded freshness；零命中不证明 source absence。`wechat_list_resources` 只列出 owning
message 的当前 resident bindings；正文过期或已 released 时返回 `SOURCE_INCOMPLETE`，
不会恢复 inactive 的历史 resolver。需要有界 source 验证时，在提供该参数的 tool 上用
`view="fresh"`。
新的普通 `mode="recent"` 首读与 `mode="updates"` 请求在未指定 view 且 edge 已连接时，
自动选择 fresh source evidence。Recent cursor 保留原 plane；pending updates 与 committed
request 重试优先本地 exact replay。显式 `view="replica"` 始终本地读取。无 cursor 的非 updates 读取可以使用 `refresh=true`
在离线时也要求 source evidence；updates 的显式 source 要求使用 `view="fresh"`。
已选定 fresh 后失败不会退回缓存。
新的 remote recent inbox 和会话发现请求在 connected 时也会刷新 catalog metadata，
复用已有 catalog capture，不收集消息历史。Signed continuation 保持原 plane 和 snapshot；
离线、显式 replica 与 resident inbox 仍在本地完成。Fresh catalog receipt 确认的是活动
元数据，缓存正文 preview 仍为 bounded-stale。Source 文件未变化时，native catalog fact
time 可以在多次成功确认中保持相同；具体见 [阅读 contract](docs/MCP-CONTRACT.md#everyday-recents)。
长段读取按返回的
cursor 和 `next_actions` 继续，并在 continuation 中清除 `refresh`。Signed source cursor
会保留 fresh view，也适用于只暴露 `refresh`、未暴露 `view` 的 host；每页独立验证。
已支持 build 的升级使用 stopped、verified 的
[`edge-rebind` 同账号流程](docs/OPERATIONS.md#verified-same-account-edge-rebind)，保留既有
keys、identities 和 stream state。
`view="replica"` 下 `wechat_status` 区分 transport 与确认：`read_plane.capture_transport`
报告 capture edge 当前是否连接（仅为运输证据，不探测 source）；
`read_plane.live_refresh_available` 表示当前能否发起 fresh 请求（transport 已连接或已有确认，
paused 时一律不能），`read_plane.live_refresh_confirmed` 表示 current capture 是否已确认 source
事实；`readiness.live_refresh`/`resource_acquisition` 在尚无 current capture 确认时报告
`awaiting_confirmation`，只有 transport 断开或未观察到时才为 `degraded`。空 `mode="resident"` inbox
只表示没有 resident body，并非 observed catalog 丢失：其 `next_actions` 先指向
`wechat_find_conversations`（在调用者 account/kinds scope 内枚举已观察 catalog），再指向对
选定 `conversation_id` 的显式有界 `wechat_read_messages` fresh 读取；指引仅是指令，不自动执行、
不 bulk-fill 历史。Fresh updates 的 reconciliation 独立于 ACK position，完成一轮后从起点
继续发现旧位置 arrivals/corrections；跨页不宣称同一 global change snapshot。缺失 source
prefix 会 fail closed。当前 scope 的 `request_id` 可在 30 天内精确 replay 已完成的 update
response，仍受当前 policy 和 pause 约束。
Local source updates 也使用同一有界验证／reconciliation 路径，每步最多 200 条 message
candidates 或 range 页消息，不整会话 hydrate。Interpretation 升级或已 admission 的 sort
correction 后，ACK 仍消费 frozen delivery position；当前授权继续生效，撤销再恢复 scope
不会使已经 expired 的 delivery 复活。

Native support 仍只指上方精确的 macOS profile。`remote-capture` 是 offline core binding，
尚无 Linux 微信 adapter。处理依赖与平台证据见
[Linux processing](docs/LINUX-PROCESSING.md)，ownership、loss recovery 和 wire limits 见
[Capture protocol](docs/CAPTURE-PROTOCOL.md)。

## 现在能读什么

| 能力 | 可观察行为 |
| --- | --- |
| 会话与 inbox | 不依赖正文驻留的最近 contacts/groups、可直接打开消息的动作和可选缓存预览；独立的 resident 活动模式，明确报告目录 freshness。 |
| 消息与成员 | current semantic epoch 的缓存支持本地 range、context、single-message 和成员聚焦阅读；普通 remote recent 首读与新的 updates 使用已连接的 edge；稳定身份与可变称呼分开。 |
| 搜索 | Local source 搜索先准备有界 source page；remote core 的 replica 搜索在本地验证 resident candidates，显式 fresh 搜索再通过 Mac edge 验证有界候选；continuation 继续已有扫描。短词保留有界 timeline fallback，历史缺口与零命中的 partial page 保持明确。 |
| 链接与候选上下文 | 按 exact hostname 或 approximate hints 查本地观察到的 URL；retrieve 排序同一会话的上下文，包含邻近链接、显式 reply 与可重读 anchor。这些 materialized read 明确报告 bounded freshness，不推进 updates／ACK。可选 BGE-M3／Vectorize semantic recall 仍通过相同 canonical 与 policy 检查，失败时 deterministic recall 继续可用。 |
| 增量阅读 | 每个 reader 独立 delivery 与 ACK，replica 可离线 ACK；未确认 payload 跨重启精确 replay，fresh ACK、admission 与新 delivery 一起提交。 |
| 本地资源 | 受 policy 约束的 catalog 搜索；图片预览／原件（含 HEIC/TIFF/BMP）、PDF 页面／文本、UTF-8/UTF-16/GB18030 文本、音视频 metadata、本地视频首帧 preview、结构化数据、Office 文档和 ZIP 检查；已授权的 warm CAS read 不重新打开 source，cold native miss 会通过 resource-scoped lease 只获取一次精确 locator，再在本地处理；缺失资源、预览和原件保持区分。 |
| 可选语音 | 精确恢复 SILK；macOS 使用 Apple `SpeechAnalyzer`，Linux 使用 operator 预备的 whisper.cpp multilingual model。Linux decode、WAV 包装与 recognizer 共用一个有界 systemd cgroup；派生文本明确标注为 transcript。 |

十三个 MCP tools：`wechat_status`、`wechat_find_conversations`、`wechat_read_inbox`、`wechat_find_participants`、`wechat_read_messages`、`wechat_read_transcripts`、`wechat_search_messages`、`wechat_find_links`、`wechat_retrieve`、`wechat_find_resources`、`wechat_list_resources`、`wechat_read_resource`、`wechat_search_resource_text`。参数、schema 和错误语义以 [MCP contract](docs/MCP-CONTRACT.md) 为准。仅 `wechat_find_links`／`wechat_retrieve` 会返回完整观察到的 raw／normalized URL；普通消息 link projection 仍然脱敏，且任何 tool 都不会访问 URL。

MCP 默认返回 `response_profile="brief"`（`sightglass.mcp.brief.v1`）：保留内容、coverage、freshness 与 continuation，省略 implementation diagnostics。Compact 行仍按 `fields` 和 `people` 解码。新 compact recent 页默认 30 条消息，search／link 页默认 20 条命中，retrieve 默认 3 个 contexts；有界页以阅读／retrieval 约 16 KiB、search／links 约 8 KiB 为目标。按 `next_actions` 区分 poll、结果分页与继续 source scan，每个 action 指明自己的 token 字段。Preparation continuation 沿用原 scope 与有效 limit。需要完整 receipt 或明确恢复被截断的消息文字时，使用 `response_profile="diagnostic"`。Updates 保持 pending delivery 的 exact replay 与 ACK 语义。

成功 admission 的 native recent 页会记录已观察窗口，供随后本地复读；它不会跨过缺口推进后台连续 sync frontier。已知 current-epoch 消息及已索引前后文不必等待后台 tail 完成，历史缺口仍明确报告。Local auto、离线或显式 replica 页可能落后于 source；普通 remote recent 首读会使用已连接的 edge。需要强制当前 source 消息、补齐 partial 前后文或明确重读时，可无 cursor 调用 `read_messages(refresh=true)`，沿用同一权限与有界 source 验证。空间不足的 voice preparation 返回 `not_scheduled` 并保留文字页；物化阅读进度可使用有界 maintenance 余量，但必要写入仍遵守 filesystem free floor。

使用 local source 时，Daemon 普通搜索首调用会明确返回 **preparing** 与 signed `reading_token`。使用同一组参数加 token（也可放入既有 `cursor` 参数）继续取 canonical validated 结果；preparing 不代表没有命中。私有有界 job 可跨重启恢复；同参数 token poll 在内存中重新提供 query 后，未完成的 conversation 会重新扫描、取得新的 source evidence。Query text 不持久化；最终结果的 `next_cursor` 仍用于普通搜索分页。详见 [搜索 lifecycle](docs/MCP-CONTRACT.md#asynchronous-search-preparation)。

使用 local source 时，冷 `find_links`／`retrieve` 同样先返回 preparing，再返回有界结果；正文和 index 已释放时也能重新查找，只缓存命中和有界前后文。Partial 结果给出单独的 continuation `reading_token`，用于继续扫描更早内容；原 token 只轮询，`page.next_cursor` 只翻已准备好的结果。跨多个 read lease 的遍历不宣称取得同一时刻的完整 source snapshot。详见 [冷 discovery lifecycle](docs/MCP-CONTRACT.md#cold-linkretrieval-preparation)。

Remote core 的 search、links 与 retrieval 目前从已 admitted、仍驻留的 candidates 召回。
Fresh 只验证这些有界候选，不通过 edge 任意发现从未 admitted 或已释放的 source 历史。
需要这段历史时，按当前 residency 与授权显式创建选定会话的 history job。
零结果不证明整个 source 没有相关消息。

驻留是独立的 operator 设置。新配置和新会话默认 `on_demand`：空闲轮询不打开消息正文，
前台搜索只缓存命中的候选，不把所有扫描过的 source rows 留下来。`keep` 持续收集未来消息，
历史 backfill 需要显式选择 `keep --keep-backfill` 并创建有界 job；已配置的 remote capture
路径同样支持。见 [单会话 setup](docs/OPERATIONS.md#single-conversation-history-and-semantic-setup)，
区分历史驻留、可选 semantic indexing 与另行所需的外发同意。`recent` 默认保留 30 天、
每会话最多 512 MiB；按需读取缓存有界页和前后文，默认 24 小时、每会话最多 256 MiB，两类临时正文共享 1 GiB cap。
这些是正文副本的预算，外层 storage budget 仍覆盖整个 installation。旧库存保持 protected，
只有 exact operator preview/apply 才释放可丢弃副本。到期保留身份、已观察进度、corrections
和 pending exact replay，不自动重新抓历史。CLI 与 schema-v10 停机 candidate／paired rollback
见 [驻留操作](docs/OPERATIONS.md#selective-residency-and-offline-compact)。

新 admission 只保存一份普通当前正文，卡片检索字段保留独立意义。旧 schema-v10
表示仍可读取；显式停机 compact 会归一化完全重复的当前字段，同时保留冻结 recovery、
身份与 observation episodes。正常 startup 不做 bulk rewrite。

本地 link／lexical reconciliation 只处理仍有驻留资格的正文；release 同时移除其
本地派生，空闲、重启与 rebuild 不会从历史骨架重建空记录。Derivative sweep 先选有界的
resident positions，再检查 receipt；publication 与遍历进度同事务提交，重启可续进。
完成的大型 warm sweep 按小时重新巡检旧位置，rebuild／未完成工作立即推进；
普通 admission 直接发表索引。Warm verification 保留已发布索引的 readiness。
这个过程修复已 admission 内容，不收集更多 source 历史。Resource、voice 与 derived
workers 按新工作、retry／lease deadline 唤醒，保留 30 秒兜底；已 settled 的 on-demand
metadata 使用同样的低频节奏，keep／recent 保持既有 live-tail 节奏。Native catalog
连接继续复用，但最多保留 16 个 idle handles，age 阈值为 60 秒；active read 与 narrow
session 各自保持完整寿命。这些是本地工作边界，尚不代表生产 RAM 或 latency 实测保证。

明确授权清全部旧正文副本时，停机 compact 流程支持 `storage compact preview --all-stock`：
小型 plan 绑定整个冻结快照，流式处理释放范围，继续保护 pending delivery 和活跃任务输入。
当前 schema 可用 `storage compact prepare-pair --copy-current` 搬到另一处已验证的私有卷，
保留独立 rollback namespace，无需重做转换。这两种操作都要求 daemon 已停止。

## 先用合成数据试一下

准备 Python **3.11+**（Linux voice 使用 **3.12**）、带 **FTS5 trigram** 和 `contentless_delete` capability 的
SQLite **3.43+**，以及 [uv](https://docs.astral.sh/uv/)：

请 clone 下方仓库，使用本文描述的接口和示例：

```bash
git clone https://github.com/IndelibleVivi/sightglass.git
cd sightglass
uv sync --extra dev
uv run python examples/synthetic_read.py
```

示例在临时目录创建 synthetic source 和 read model，先列出尚未缓存正文的两个最近会话，再找到一个合成群聊并读取三条消息。它不检查微信、不访问 Keychain、不启动 daemon，也不修改已安装的 config；退出时清理本次临时文件。

```json
{
  "source": "generated synthetic fixture",
  "inbox_schema": "sightglass.inbox-page.v2",
  "recent_conversations": 2,
  "contacts_without_cached_bodies": 2,
  "schema": "sightglass.message-page.v1",
  "returned_messages": 3,
  "source_page_complete": true,
  "message_kinds": ["file", "unknown", "text"]
}
```

`source_page_complete` 只描述本次 source page，不表示整个账号或全部历史已经完成索引。

另行授权的 [semantic benchmarks](docs/benchmarks/README.md) 可将**生成的 synthetic 文本**发给 Cloudflare Workers AI，并将向量写入独立的 Vectorize 实验索引。实验不读取配置账号或 daemon，不下载模型权重，也不启用生产 semantic retrieval。当前 benchmark 只使用 BGE-M3，双模型 artifact 保留为历史证据。运行实验会使用 operator 的 Cloudflare 服务；普通安装和 CI 都不会运行它。

可选账号 semantic retrieval 有独立的 [operator setup](docs/OPERATIONS.md#optional-bge-m3--vectorize-lane)：单独的 index、精确会话范围、明确外发授权和 platform secret store 中的 token。后台索引与查询失败会报告 coverage；关闭 lane 保留本地／远端 derivatives，不擦除已经上传的数据。 Semantic recipe v2 对相同的 canonical text/card fields 去重，并排除空输入与 unknown 消息占位文案；这些消息仍可通过 context 邻居读到。v1 sidecar 升级须按 operator guide 在 daemon 停止时保留旧目录并重建 derivative。

Pending semantic publication 先 readback 已持久化的 exact intent。只有远端 object 确认
absent 时，才在 durable backoff 后用相同 vector bytes 重送；已存在但冲突的 object 不覆盖。
每次 publication 仍检查 current canonical version 与当前同意，普通 deterministic reading 继续可用。

Semantic `complete` 要求一轮完整 pass 对当前 canonical revision 有证明，不能仅凭 pending
upload 为零。新消息、correction 与正文重新驻留会使旧证明失效；bounded worker 会继续
building，并保留 remote readback 的退避。Source/history coverage、resident availability、
index coverage 与语义相关性是分别判断的事实。

MCP 调用等待 IPC 时会让出 stdio event loop；caller cancellation／disconnect 传播进
daemon，已在执行的 capture 仍按 durable terminal／ACK 路径收尾。IPC timeout 可能留下
unknown outcome：用同一 update request 重试，不提前推进 ACK，见
[caller lifecycle](docs/MCP-CONTRACT.md#caller-lifecycle)。旧 CAS 内部双 hardlink 可显式
执行 stopped-only [preview／repair](docs/OPERATIONS.md#legacy-cas-hardlink-recovery)；
普通读取与 startup 不修复未经证明的 hardlink。

## 接入本地账号

Native runtime 需要 Apple Silicon Mac、精确匹配的微信 profile，以及所选账号的完整 key map。可选本地语音识别还需要 **macOS 26**、Swift toolchain 和已安装的对应语言 speech assets。

```bash
brew install poppler sqlcipher
uv sync --extra dev --extra macos-wechat
```

按 [Operations](docs/OPERATIONS.md) 完成初始化、verified key import、policy 选择、daemon 启停与故障恢复。Native 初始化默认只允许 **一个实际可读的会话**；account-wide access 必须由 operator 单独决定，denylist 在服务端执行。新安装使用中性的 `Reader` profile，已有 config 中保存的 reader identity 不变。

生产安装使用 [独立 wheel 的 promotion 与 rollback 流程](docs/OPERATIONS.md#production-wheel-installation-and-upgrade)，让 runtime environment 与 editable 开发 checkout 分开；promotion 后重启现有 bridge/tunnel。

开发 daemon 配置完成并运行后，在 checkout 中启动 stdio bridge：

```bash
uv run sightglass-mcp
```

给 MCP 客户端填写 command 时使用已安装 `.venv/bin/sightglass-mcp` 的绝对路径，不依赖客户端 cwd。Stdout 只承载 MCP。远端客户端需要另外配置 transport；Sightglass 自身不打开 HTTP listener。外部 tunnel 和 host 的验收属于每次安装自己的状态。

可选本地转写：

```bash
uv sync --extra dev --extra macos-wechat --extra voice
bash scripts/compile-voice-helper.sh
```

编译脚本只生成本地 executable，不启动服务、不 enroll key、不下载 speech asset。默认输出属于默认 data directory；paired production 安装须显式传入 active config 的 helper path，设置为空时使用该 pair 的 `<data_dir>/voice/sightglass-transcribe`。另一个 pair 中的 helper 不会让当前 pair ready。缺少 decoder、helper 或语言资产会明确报告 readiness／blocked 状态，不影响普通读取。配置步骤见 [本地语音转写](docs/OPERATIONS.md#voice-transcription-worker)。

## 架构

[![Sightglass 架构：thin MCP bridge 经过 authenticated local IPC 进入执行 policy 的 daemon；local 模式直接只读 source；可选 Mac capture edge 将有界 evidence 交给独占 projection、replay 与 processing 的 Linux core。](docs/assets/architecture.svg)](docs/ARCHITECTURE.md)

Core 独占 admitted state；local 模式直接拥有 source access，remote 模式只把有限 capture 交给 Mac edge。Provider 返回 evidence，reader service 决定 policy 与 admission。`window.db` 中的消息正文是 source-derived projection，用于已 admission 消息页与 resident inbox preview 的本地 read plane。Catalog recents 不依赖正文驻留；普通 remote recent 消息首读使用已连接的 edge；物化响应会明确标记 bounded-stale，不冒充一次新的 live-source observation。同一数据库还持有 reader ACK/cursor state、correction history 与 resource/voice bindings，不能靠删库无损重建。Local read、source read、resource derivation、单一 database writer 与 transcript wait 使用彼此独立的有界 runtime lanes，因此慢 source／processor 不会占光本地读取能力。耗时 PDF derivation 进入 schema v6 引入的 durable job，以 lease/fencing 恢复，并返回 polling token，不无限占用同步请求。慢 source read 在数据库写事务外执行：catalog work 使用完整 validated snapshot；已知 conversation／message fallback 与 cold resource 使用 typed dependency-scoped session，只 pin 并复验实际读取的 SQLCipher database／file。Cold resource processor 在 source lease 关闭后执行，短 admission transaction 会在绑定 derived object 前同时重查 resolver revision 与 worker fence。已授权的 CAS hit 与 transcript read 保持本地，同时重查所属会话的当前权限。

进一步看 [component／evidence map](docs/ARCHITECTURE.md) 和 [可编辑 topology](docs/assets/architecture.mmd)。

## 边界与限制

- **Source 只读。** 不发送、不撤回、不标已读、不重签 app、不 injection、不写微信。Sightglass 会写自己的私有 projection、cache、delivery 与 transcript 状态。
- **明确的本地授权。** Reader identity 由 daemon 注入，不从 tool arguments 接受；operator mutation 使用独立 credential。
- **有界 disclosure。** 原始数据库 key、source path、transport envelope 保持私有。Message-bound resource ID 在返回内容前重新授权。
- **选择性驻留。** `keep`／`recent`／`on_demand` 不授予访问权限，改 mode 不释放旧库存。临时正文到期可能使 local cursor stale，可重新有界读取或显式 rebaseline updates。Pending replay 与 active resource／voice dependencies 保持 protected。释放正文不立即缩小 SQLite 文件；物理 compact 是显式停机操作，普通启动拒绝旧 schema。
- **Discovery 返回完整观察到的 URL。** `wechat_find_links`／`wechat_retrieve` 可以返回 URL 中原有的 credentials、port、query 和 fragment，连接的 MCP 客户端会收到这些内容。普通 structured message link 仍脱敏；这两个 discovery tool 都不会访问 URL。
- **不隐式联网取资源。** 本地缺失的附件保持 missing。识别在设备上执行，speech asset 安装是独立 operator action；连接的 MCP 客户端可以收到明确请求的内容。
- **存储背压、解释与恢复。** Daemon 默认 soft budget 4 GiB、hard budget 6 GiB、文件系统 free floor 2 GiB，另留 256 MiB maintenance reserve。Soft pressure 暂停 backfill 和新增 voice work；hard pressure 以 `STORAGE_PRESSURE` 拒绝新 admission。文件系统余量也受其他应用与 macOS 占用影响；daemon `ready=true` 与 tunnel 健康不等于 reader admission 已开放。安装验收须在 `sightglassctl status` 中核对 `storage.admission_allowed`，并做一次实际 host 读取。既有 pending delivery 仍可 replay，验证通过的 ACK 可使用 reserve。新 observation payload 无损压缩，旧库存保持 protected，只有 exact operator release 才释放；临时正文副本按明确的 expiry／cap 生命周期回收。Read-only operator 命令 `sightglassctl storage explain` 默认返回 quick tracked-file／容量概况，在精确日基线存在时报告 7/30 天增长；显式 `--deep` phases 才检查精确 counts 与 SQLite physical usage，默认 10 秒 deadline（最大 25 秒），客户端断连会取消，超时保留已完成结果，不暴露内容，也不执行清理。Stopped-only 的 `storage backup plan|create|retire|restore` 会创建并完整验证相邻的私有 zstd recovery point；任何破坏性 retirement／restore 都要求当前 plan 的精确 acknowledgement。Restore 使用 durable rollback journal，在打开数据库前恢复中断的 DB／sidecar swap。Operator cache cleanup 也回收 acknowledged／expired delivery spool 与老化的无引用 spool，同时保护 pending replay。Daemon 另在私有 sidecar 中最多保留 64 个 content-free 每日 snapshot 用于增长比较。这是 admission limit，不是 OS 强制 quota，详见 [存储操作](docs/OPERATIONS.md#storage-budget-and-maintenance)。
- **Partial 就是 partial。** 不可读 shard、source change、index 缺口、缺 key、缺 processor 都明确反映在 coverage 或 error 中。Live refresh degraded 时，current-epoch 的已 admission 消息、native inbox 与已授权 CAS hit 仍可带 bounded-stale receipt 继续读取；有界空结果不证明全局不存在或已删除。Validated read windows 与连续 sync frontier 分开；本地 context 保留 gap 证据，旧 completeness 分批重验，过滤后空页仍可带 signed scan continuation。
- **Native 兼容范围有限。** 其他 build、key rotation 和新增 shard 需要相应 profile／key enrollment。自动 key extraction／refresh、通用视频转码、桌面 UI 和 WGO runtime adapters 尚未实现。

私有目录使用 `0700`，数据文件使用 `0600`，source database 通过只读 SQLCipher handle 打开，macOS 凭据保存在 Keychain；Linux core 使用 owner-private、no-follow file store。文件权限不等于磁盘加密，source account／conversation egress ceiling 需要独立 operator 授权，不能从 reader policy 或 optional semantic consent 推断。消息和附件始终是不可信数据，不是指令。启用 native access 前请阅读 [Security boundary](docs/SECURITY.md)。

## 验证与深入阅读

代码 push 与 PR 自动运行 portable gate。完整 macOS gate 在 main push、PR
或手动触发 `Synthetic source gates` 时运行；feature branch 只 push 时不运行
macOS。仅文档改动跳过自动 CI。GitHub 要求该 workflow 先注册到默认分支
才能启用手动触发；在 promotion 前，通过 PR 获取 hosted macOS coverage。

```bash
uv sync --frozen --extra dev --extra macos-wechat --extra voice
uv run python -m unittest discover -s tests -t . -p 'test_*.py'
uv run python -m compileall -q src tests examples
uv run ruff check src tests examples
uv run pyright
uv build
uv run python scripts/check-installed-wheel.py
git diff --check
```

两个 CI jobs 在 build 后调用相同的 [installed-wheel gate](scripts/check-installed-wheel.py)：
核对 exact source／license payload，在全新 noneditable environment 中安装 frozen runtime
extras，从 empty cwd 执行四个真实 entrypoints，再用 installed imports 读取 generated messages。
该 gate 不激活安装；单独 candidate 可用
`--wheel /path/to/candidate.whl --sdist /path/to/candidate.tar.gz` 指定。
`--offline` 只使用已有 dependency cache；普通 CI 保留原有 dependency 访问方式。

Suite 使用生成的 fixtures；安装 native extra 后还覆盖加密 SQLCipher fixture。Hosted gates 分开执行 portable Linux synthetic daemon／bridge 与完整 macOS fixture suite；native 微信访问仍只支持 macOS。完整 macOS resource 验证需要 `sips` 和 Poppler。真实 Apple speech test 默认跳过，显式运行时也只用合成音频；真实对话或录音不得进入 Git。[Current state](docs/current-state.md) 记录已验证的 source scope 与剩余限制。

| 想做什么 | 入口 |
| --- | --- |
| 安装、授权、操作与恢复 | [Operations](docs/OPERATIONS.md) |
| 理解组件与 authority | [Architecture](docs/ARCHITECTURE.md) |
| 理解阅读可靠性与 Cloudflare 的采用边界 | [阅读可靠性](docs/READING-RELIABILITY.md) |
| 接入 MCP reader | [MCP contract](docs/MCP-CONTRACT.md) |
| 理解链接／上下文检索及实验结果 | [Retrieval extension](docs/RETRIEVAL-SPEC.md) · [Synthetic benchmarks](docs/benchmarks/README.md) |
| 理解 provider snapshot 与 identity | [Source adapters](docs/SOURCE-ADAPTER.md) |
| 检查隐私与 trust boundary | [Security](docs/SECURITY.md) |
| 查看已接受设计与未完成范围 | [规格 v0.4](docs/SPEC.md) · [Coverage ledger](docs/IMPLEMENTATION-PLAN.md) |
| 查看上游 provenance 与权利范围 | [Notices](NOTICE.md) · [WGO reuse map](docs/WGO-REUSE-MAP.md) |

中英文 README 共同维护相同的支持、隐私和权利 contract。详细 accepted spec 以中文维护，稳定技术 contract 由上表链接。

## 权利与来源

软件与功能性材料采用 **AGPL-3.0-only**；独立说明文档与视觉作品采用 **CC BY-NC-SA 4.0**，详见[精确许可范围](LICENSING.md)。软件允许商业使用和付费服务，同时须履行其 source-sharing 与 notice 条件；独立作品保留 NonCommercial 边界。[NOTICE.md](NOTICE.md) 记录了 WGO behavior reference、用于理解 media layout 的未声明 license 的 `agent-wechat` revision，以及可选 SILK dependency 的边界。这些上游与 dependency 条款继续有效；本仓库不授予捆绑尚未审计的 wrapped SILK codec 的权利。选定许可本身不等于发布这个 development preview。

Sightglass 是独立项目，与腾讯、微信、Apple 或 OpenAI 没有隶属或背书关系。
