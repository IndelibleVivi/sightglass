<p align="center"><img src="docs/assets/banner.png" alt="Sightglass — Your conversations, in view." width="100%"></p>

**English** · [简体中文](README.zh-CN.md) · [Spec v2](docs/SPEC-V2.md) · [Task how-to](docs/TASK-HOW-TO.md) · [Architecture](docs/ARCHITECTURE.md) · [MCP contract](docs/MCP-CONTRACT.md) · [Operations](docs/OPERATIONS.md)

# Sightglass

**Read WeChat conversations on your Mac. Give your tools the context they need.**

Sightglass v2 is a local-first, read-only WeChat reader for macOS. Search across direct and group chats, open the messages around a hit, and inspect local attachments. The CLI returns JSONL. A resident Steward handles the database keys and serves queries over an owner-only Unix socket (`query.sock`) for local shells, sandboxed tasks, SSH clients and an optional five-tool MCP bridge.

## Try it with synthetic data

With Git and [uv](https://docs.astral.sh/uv/) installed, run this on macOS or Linux. The example runs in a temporary directory and needs no WeChat account, Keychain access, SQLCipher or model service.

```bash
git clone https://github.com/IndelibleVivi/sightglass.git
cd sightglass
uv run --locked --isolated python examples/synthetic_read.py
```

The query “房租” (rent) finds a message about sharing a flat and paying a deposit. The example uses fixed eight-dimensional vectors to make the match reproducible. It also decodes a generated image and reads through the keyless socket.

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

## Execution modes

Steward publishes encrypted copy-on-write APFS snapshots, stores decoded attachments in a private SHA-256 content store, and maintains the local search index.

<p align="center"><img src="docs/assets/architecture.svg" alt="Sightglass v2 local-first architecture" width="100%"></p>

| Mode | Path | Keys & DB access |
| --- | --- | --- |
| Mode A (default) | `sightglass` → `$SIGHTGLASS_HOME/query.sock` or `$SIGHTGLASS_SOCKET` (`0600`, same UID) | Held exclusively inside Steward; caller stays keyless |
| Mode B (fallback) | Owner shell reads `db_snapshot/` under `flock(LOCK_SH)` | Ephemeral `0700` temp decrypt; lazily exports only needed shards and cleans up on exit/`SIGTERM`/`SIGHUP` |

If `query.sock` is offline and the caller cannot read `keys.json` (for example, a sandboxed runner), `sightglass` exits `2` with `{"error":"steward_unavailable",...}`. If `sqlcipher_export` encounters duplicate overflow references in unused WCDB tables, Mode B folds `-wal` frames into a disposable copy and verifies page HMACs during SQLCipher 4 decryption.

## CLI reference

Stdout emits strict UTF-8 JSONL (zero rows and exit `0` when nothing matches). Errors and staleness warnings emit single-line JSON on stderr. Ordinary reads redact URL credentials, ports, queries, and fragments unless `--raw-urls` is explicitly passed and permitted by the caller profile.

| Command | Purpose & key flags |
| --- | --- |
| `sightglass status` | Snapshot freshness, verified/unreadable shards, diagnostic WeChat bundle version, broker state, CAS size, and index coverage (`--diagnostic`) |
| `sightglass sessions` | Recent active direct and group chats with group sender prefixes (`--limit 20`, `--kind all\|direct\|group`, `--unread`, `--hours H`, `--refresh`) |
| `sightglass contacts` | Search contacts by remark, nickname, or native ID without merging homonyms (`--query Q`) |
| `sightglass groups` | Search group chats by remark, title, or `@chatroom` ID (`--query Q`) |
| `sightglass read <chat>` | Chronological messages with `v6.r2` `Name2Id` attribution, group member cards, replies, 64-item full forwarded `<recordinfo>`, daily WeChat app/pay/location/Channels types, cached voice transcripts, and attachments (`--limit`, `--hours`, `--around`, `--after`, `--before`, `--context 20`, `--speaker`, `--transcribe`, `--raw-urls`, `--refresh`) |
| `sightglass search <query...>` | Dialogue-window search, defaulting to `--scope all` so direct chats are never dropped (`--chats`, `--days 30` with `0` for all history, `--after`, `--before`, `--mode auto\|lexical\|hybrid\|semantic`, `--rerank`, `--window 3`, `--limit 30`, `--raw-urls`) |
| `sightglass resource <msg_id>` | Private SHA-256 CAS lookup, V2 `.dat` image decode, PDF/GB18030/`.docx`/`.xlsx`/`.pptx` text extraction, macOS `SpeechAnalyzer` SILK transcription, read-only `--stage-dir DIR` (`0400`) delivery, and base64 `--inline` previews (`--index 0`, `--view meta\|path\|text\|preview`) |
| `sightglass index` | Build or update local dialogue-window FTS5 and optional `float16` vectors (`--days 90` with `0` for all history, `--after`, `--chats`, `--embed`, `--embed-limit N`, `--rebuild`) |
| `sightglass prune` | Evict old or oversized `cas/sha256/` blobs and orphan bindings while keeping `cas/transcripts/` voice transcripts (owner only; `--max-mb 512`, `--days 30`, `--dry-run`) |
| `sightglass steward` | Run the resident APFS snapshot publisher, 15s cooldown opportunistic freshness, background lexical sync, and `query.sock` broker (`--source-root`, `--keys-file`, `--interval 300`, `--once`) |

### Short reads for agents

Use `sightglass sessions --compact` for 8 recent chats, `sightglass read <chat_id> --compact` for 20 messages (up to 4,096 characters each) in one JSONL row, or `sightglass search "project" --compact` for 5 hits (up to 1,024 characters each) with one neighbor on each side. Any clipped text or quote includes `omitted_chars` and an inline `…[+N chars truncated]` tail. Expand a hit with `sightglass read <chat_id> --around <focus_msg_id> --context 3`. Passing `--around <msg_id> --context 0` returns the full message, quote, and forwards even when `--compact` or `compact=true` is set.

Within each compact `messages` array, an omitted `sender_id` repeats the previous one. If a short text omits `msg_id`, pass its `time` to `--around` to recover the ID. Search hits keep `focus_msg_id` for direct follow-up.

CLI and SSH default to full JSONL rows. The [MCP bridge](docs/MCP-CONTRACT.md) defaults to compact results for these three tools. Set `compact=false` for the original per-row format and limits. Explicit limits override either default.

## Dialogue-window hybrid search & privacy

Sightglass indexes overlapping dialogue windows (20-minute gap, 8–15 messages or about 800 characters, two-message overlap). It combines FTS5 keyword matches and optional local `float16` vector results using reciprocal rank fusion. Vector search uses Accelerate on Apple Silicon with a portable fallback.

When the vector index or encoder is unavailable, `auto` and `hybrid` use keyword search. Explicit `semantic` searches require both. If optional reranking fails, the previous ranking stands. Embedding and reranking each have their own privacy tier.

| Tier | Execution | Egress |
| --- | --- | --- |
| Tier 1 (default) | Local loopback inference (MLX / ONNX / `llama.cpp`) | Zero |
| Tier 2 | Operator-owned private LAN or tailnet `/v1/embeddings` or `/v1/rerank` | Private network only |
| Tier 3 (opt-in) | External hosted API | Only windows from exact chats in `semantic.egress_allowlist`. Queries go out only for eligible candidates. |

## Thin adapters

- `sightglass-ssh-readonly --profile <name>` binds SSH `authorized_keys` `ForceCommand` without invoking a shell, enforcing non-owner least-privilege ACLs, blocking `steward`/`index`/`prune`/`--home`/`--profile`/`--stage-dir`, rejecting abbreviated options, and restricting `resource --view` to `meta`, `text` or `preview`. Previews return the image bytes inline as base64 instead of a Mac path.
- `sightglass-mcp` is a stateless stdio bridge (`< 200` lines) exposing five read-only tools: `wechat_status`, `wechat_sessions`, `wechat_read`, `wechat_search`, and `wechat_resource`.

## macOS native setup

Reading your own account requires authorized access to the WeChat directory and operator-supplied database keys. The optional voice helper targets Apple Silicon on macOS 26.

```bash
brew install sqlcipher poppler
uv sync --frozen --extra dev --extra macos-wechat --extra voice
bash scripts/compile-voice-helper.sh   # optional SpeechAnalyzer helper
```

Install production wheels into an isolated non-editable venv on internal APFS (avoid spaces/external volumes in `LaunchAgent` wrappers). See [Operations](docs/OPERATIONS.md) for `keys.json` (`0600`), `config.json` (`0600`), `LaunchAgent` setup, and optional `SightglassSourceAccess.app` bookmark leases.

## Hard boundaries & licensing

Sightglass opens WeChat databases read-only (`mode=ro` and `query_only`). It never injects into or re-signs WeChat, fetches URLs inside messages, or stores real account data or credentials in Git. Software is licensed under `AGPL-3.0-only`. Independent documentation and artwork follow `CC BY-NC-SA 4.0` ([LICENSING.md](LICENSING.md), [NOTICE.md](NOTICE.md), [WGO reuse map](docs/WGO-REUSE-MAP.md)). Development status lives in [Current state](docs/current-state.md).
