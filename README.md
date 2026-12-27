<p align="center"><img src="docs/assets/banner.png" alt="Sightglass — Your conversations, in view." width="100%"></p>

**English** · [简体中文](README.zh-CN.md) · [Spec v2](docs/SPEC-V2.md) · [Task how-to](docs/TASK-HOW-TO.md) · [Architecture](docs/ARCHITECTURE.md) · [MCP contract](docs/MCP-CONTRACT.md) · [Operations](docs/OPERATIONS.md)

# Sightglass

**One macOS steward. Keyless everywhere else.**

Sightglass v2 is a local-first, read-only WeChat foundation for macOS: a resident Steward publishes copy-on-write encrypted APFS snapshots, decodes local attachments into a private SHA-256 CAS, maintains a dialogue-window hybrid search index, and serves keyless JSONL queries over an owner-only Unix socket (`query.sock`). Stateless consumers—local shells, sandboxed task runners, tailnet SSH peers, or an optional 5-tool MCP bridge—never touch keys or raw WeChat databases.

<p align="center"><img src="docs/assets/architecture.svg" alt="Sightglass v2 local-first architecture" width="100%"></p>

## Execution modes

| Mode | Path | Keys & DB access |
| --- | --- | --- |
| Mode A (default) | `sightglass` → `$SIGHTGLASS_HOME/query.sock` or `$SIGHTGLASS_SOCKET` (`0600`, same UID) | Held exclusively inside Steward; caller stays keyless |
| Mode B (fallback) | Owner shell reads `db_snapshot/` under `flock(LOCK_SH)` | Ephemeral `0700` temp decrypt; lazily exports only needed shards and cleans up on exit/`SIGTERM`/`SIGHUP` |

If `query.sock` is offline and the caller cannot read `keys.json` (for example, a sandboxed runner), `sightglass` exits `2` with `{"error":"steward_unavailable",...}` instead of guessing or returning empty results. On macOS, Mode B also includes a page-level HMAC-verified SQLCipher 4 raw decryption fallback when `sqlcipher_export` hits benign WCDB duplicate overflow references in unused tables.

## CLI reference

Stdout emits strict UTF-8 JSONL (zero rows and exit `0` when nothing matches). Errors and staleness warnings emit single-line JSON on stderr. Ordinary reads redact URL credentials, ports, queries, and fragments unless `--raw-urls` is explicitly passed and permitted by the caller profile.

| Command | Purpose & key flags |
| --- | --- |
| `sightglass status` | Snapshot freshness, verified/unreadable shards, diagnostic WeChat bundle version, broker state, CAS size, and index coverage (`--diagnostic`) |
| `sightglass sessions` | Recent active direct and group chats (`--limit 20`, `--kind all\|direct\|group`, `--refresh`) |
| `sightglass contacts` | Search contacts by remark, nickname, or native ID without merging homonyms (`--query Q`) |
| `sightglass groups` | Search group chats by remark, title, or `@chatroom` ID (`--query Q`) |
| `sightglass read <chat>` | Chronological messages with `v6.r2` `Name2Id` attribution, replies, bounded forwarded `<recordinfo>`, and attachments (`--limit`, `--hours`, `--around`, `--after`, `--before`, `--context 20`, `--speaker`, `--raw-urls`, `--refresh`) |
| `sightglass search <query...>` | Dialogue-window search, defaulting to `--scope all` so direct chats are never dropped (`--chats`, `--days 30`, `--after`, `--before`, `--mode auto\|lexical\|hybrid\|semantic`, `--rerank`, `--window 3`, `--limit 30`, `--raw-urls`) |
| `sightglass resource <msg_id>` | Private SHA-256 CAS lookup, V2 `.dat` image decode, PDF/GB18030 text extraction, macOS `SpeechAnalyzer` SILK transcription, and read-only `--stage-dir DIR` (`0400`) delivery (`--index 0`, `--view meta\|path\|text\|preview`) |
| `sightglass index` | Build or update local dialogue-window FTS5 and optional `float16` vectors (`--days 90`, `--after`, `--chats`, `--embed`, `--embed-limit N`, `--rebuild`) |
| `sightglass steward` | Run the resident APFS snapshot publisher and `query.sock` broker (`--source-root`, `--keys-file`, `--interval 300`, `--once`) |

### Short reads for agents

Use `sightglass sessions --compact` for 8 recent chats, `sightglass read <chat_id> --compact` for 20 messages in one JSONL row, or `sightglass search "project" --compact` for 5 hits with one neighbor on each side. Expand a hit with `sightglass read <chat_id> --around <focus_msg_id> --context 3`. For a single full message or quote, use its enclosing message's `msg_id` with `--context 0`.

Within each compact `messages` array, an omitted `sender_id` repeats the previous one. If a short text omits `msg_id`, pass its `time` to `--around` to recover the ID. Search hits keep `focus_msg_id` for direct follow-up.

CLI and SSH default to full JSONL rows. The [MCP bridge](docs/MCP-CONTRACT.md) defaults to compact results for these three tools. Set `compact=false` for the original per-row format and limits. Explicit limits override either default.

## Dialogue-window hybrid search & privacy

Instead of embedding isolated one-line bubbles, Sightglass slices messages into overlapping dialogue windows (20-minute gap break, 8–15 messages / ~800 chars, 2-message overlap) indexed with CJK 1/2/3-gram + ASCII FTS5 tokens and optional normalized `float16` vectors scanned via Apple Silicon Accelerate (`vImage` + `cblas_sgemv`) with portable fallback. Hybrid results fuse lexical and dense ranks with RRF and optional cross-encoder reranking; missing vectors or rerankers degrade explicitly to `lexical_only`.

| Tier | Execution | Egress |
| --- | --- | --- |
| Tier 1 (default) | Local loopback inference (MLX / ONNX / `llama.cpp`) | Zero |
| Tier 2 | Operator-owned private LAN or tailnet `/v1/embeddings` or `/v1/rerank` | Private network only |
| Tier 3 (opt-in) | External hosted API | Only exact chats listed in `semantic.egress_allowlist` |

## Thin adapters

- `sightglass-ssh-readonly --profile <name>` binds SSH `authorized_keys` `ForceCommand` without invoking a shell, enforcing non-owner least-privilege ACLs, blocking `steward`/`index`/`--home`/`--profile`/`--stage-dir`, and restricting `resource --view` to `meta` or `text`.
- `sightglass-mcp` is a stateless stdio bridge (`< 200` lines) exposing five read-only tools: `wechat_status`, `wechat_sessions`, `wechat_read`, `wechat_search`, and `wechat_resource`.

## Try it with synthetic data

```bash
git clone https://github.com/IndelibleVivi/sightglass.git
cd sightglass
uv sync --frozen --extra dev
uv run python examples/synthetic_read.py
```

The smoke script runs portably without WeChat, Keychain, or `sqlcipher3`: it decodes a synthetic V2 `.dat` PNG, indexes two dialogue windows with synthetic 8-dim `float16` vectors, serves keyless `query.sock`, and returns `sightglass.v2.synthetic-smoke.v1`.

## macOS native setup

```bash
brew install sqlcipher poppler
uv sync --frozen --extra dev --extra macos-wechat --extra voice
bash scripts/compile-voice-helper.sh   # optional SpeechAnalyzer helper
```

Install production wheels into an isolated non-editable venv on internal APFS (avoid spaces/external volumes in `LaunchAgent` wrappers). See [Operations](docs/OPERATIONS.md) for `keys.json` (`0600`), `config.json` (`0600`), `LaunchAgent` setup, and optional `SightglassSourceAccess.app` bookmark leases.

## Hard boundaries & licensing

Sightglass never writes to WeChat databases, never injects into or re-signs WeChat, never fetches URLs inside messages, and never stores real account data or credentials in Git. Software is licensed under `AGPL-3.0-only`; independent documentation and artwork follow `CC BY-NC-SA 4.0` ([LICENSING.md](LICENSING.md), [NOTICE.md](NOTICE.md), [WGO reuse map](docs/WGO-REUSE-MAP.md)). Development status lives in [Current state](docs/current-state.md).
