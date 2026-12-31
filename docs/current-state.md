# Current state

Updated 2027-01-01. This page tracks public source and verification status. Private account details, credentials, host paths, and live acceptance receipts belong strictly outside Git.

## Sightglass v2 (`2.0.0.dev0` on `main`)

The default checkout contains `V2-M0` through `V2-M5` ([implementation plan](IMPLEMENTATION-PLAN.md)). One macOS Steward serves stateless clients. The v0.4 daemon, 13-tool catalog, dual-host replica and Cloudflare Vectorize sync retired in `V2-M4`.

### Delivered surface

- **Runtime dependencies:** The MCP bridge uses the base SDK. The macOS extra supplies SQLCipher and the system bindings. Sightglass reads operator-supplied keys through the v2 configuration loader and verifies each shard before use.
- **Console entrypoints (`pyproject.toml`):** `sightglass`, `sightglass-ssh-readonly`, and `sightglass-mcp` (`src/sightglass/v2/mcp.py`, `< 200` lines, 5 stateless tools).
- **Compact reading:** Sessions, reads and search default to [compact results](MCP-CONTRACT.md) over MCP; CLI and SSH opt in with `--compact`. Compact `read` keeps up to 4,096 chars per message (`search`: 1,024; quotes: 256; forwards: 8), appends `…[+N chars truncated]` with `omitted_chars` on clips, and returns full untruncated messages, quotes, and forwards when expanding a single anchor (`around` + `context=0`).
- **Daily triage, freshness & diagnostics:** `sessions --unread`/`--hours` with group sender prefixes, unique-substring `_resolve_chat` (ambiguous names still fail closed with `chat_ambiguous`), 15s cooldown non-blocking opportunistic snapshot checks, background lexical window sync after snapshot refreshes, and `last_embed_error` / `last_index_error` in `status --diagnostic`.
- **Snapshot & query runtime:** APFS CoW `cp -c` / `clonefile` publishing with `ATTR_CMNEXT_CLONEID` checks and lock-guarded `RENAME_SWAP`, version-decoupled page-1 HMAC verification, `Msg_*_SORTSEQ` indexed reads (with `create_time` ordering preserved across backfill skew), `chat_room.ext_buffer` / `stranger` group member card display names (without polluting `contacts`), owner-only `query.sock` broker (Mode A), lazy CoW-staged Mode B fallback with WAL-folded HMAC-verified SQLCipher 4 raw decryption, and volume-UUID bookmark resilience across macOS `st_dev` renumbering in `SightglassSourceAccess`.
- **Messages, attachments & voice:** Rich parsing for locations, contact cards, Channels (`finderFeed`), music, transfers, red packets, pats, notes, large files, safe generic `appmsg` titles, and 64-item full forwards; private SHA-256 `cas/` with owner-only `sightglass prune` (preserving `cas/transcripts/`), V2 `.dat` image decode, PDF/GB18030/`.docx`/`.xlsx`/`.pptx` stdlib text extraction, macOS `SpeechAnalyzer` SILK transcripts hydrated into `read` (plus `read --transcribe` and dirty-chat search resync), `0400` `--stage-dir` sandbox delivery, and base64 `--inline` previews (up to 12 MiB). Images that WeChat stored only as thumbnails report `variant: "thumbnail"` and switch to the original once it is on disk.
- **Call records:** Voice and video call entries read as `kind: "call"` with WeChat's own outcome text, such as a duration, a cancellation or a decline.
- **Restricted SSH:** `sightglass-ssh-readonly` accepts exact option spellings only and serves `resource --view preview` inline, so SSH peers can see images and first PDF pages without receiving local paths or stage directories.
- **Dialogue-window hybrid search:** Incremental overlapping windows, FTS5 CJK 1/2/3-gram and ASCII BM25, normalized `float16` vectors with Accelerate and portable scans, RRF fusion, and optional top-N reranking. Embedding backfill checkpoints each batch, newest first.
- **Semantic privacy:** Embedding and reranking enforce their [privacy tiers](SECURITY.md) independently. Tier 3 skips requests with no eligible candidate. Mixed results keep local-only hits in their original positions. `semantic.embed.profile` can limit embedding to the chats one caller profile may read.
- **Visual & doc reset:** Unchanged `mark.svg` master, new daytime porcelain `banner.svg` + `2172 × 724` `banner.png`, gutter-routed `architecture.svg` (`1280 × 860`) passing `validate_svg.py`, `check_readability.py --embed-width 900`, and rendered PNG visual review, paired with refreshed English/Chinese docs.

### Verification boundaries

- Run `uv run --locked --isolated python examples/synthetic_read.py` with base dependencies to reproduce the [README example](../README.md#try-it-with-synthetic-data). The fixture uses a temporary broker, fixed vectors and synthetic messages.
- [Synthetic source gates](../.github/workflows/synthetic.yml) run the minimal example and portable tests on Linux without `sqlcipher3`. The macOS job runs the full suite including encrypted SQLCipher fixtures and type checks on main, pull requests and manual runs.
- `scripts/check-installed-wheel.py` validates the exact wheel/sdist payload (preserving all 5 license/provenance files and `swift/sightglass-source-access/*`), all 3 console entrypoints, the 5-tool `sightglass-mcp` stdio catalog, and portable `examples/synthetic_read.py` inside a disposable non-editable runtime venv.
- Live macOS activation against a local WeChat store and end-to-end ordinary-model reading acceptance remain separate private operator gates outside Git.
