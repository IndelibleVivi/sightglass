# Current state

Updated: 2026-12-27. This page owns public source, candidate, and verification status. Private account details, credentials, host paths, and live acceptance receipts belong strictly outside Git.

## Sightglass v2 (`2.0.0.dev0` on `spec/v2-local-first`)

All five tranches (`V2-M0`–`V2-M4`) of [SPEC-V2.md](SPEC-V2.md) are implemented, and the retired v0.4 stack (`sightglassd`, `sightglassctl`, `sightglass-pair`, `window.db` v10, `EdgeSpool`, 13-tool daemon, remote Cloudflare Vectorize sync, and obsolete scripts/docs/tests) has been removed from this branch.

### Delivered surface

- **Console entrypoints (`pyproject.toml`):** `sightglass`, `sightglass-ssh-readonly`, and `sightglass-mcp` (`src/sightglass/v2/mcp.py`, `< 200` lines, 5 stateless tools).
- **Compact reading:** Sessions, reads and search default to [compact results](MCP-CONTRACT.md) over MCP. Clients that consume full message rows can send `compact=false`. CLI and SSH opt in with `--compact` and retain full JSONL by default.
- **Snapshot & query runtime:** APFS CoW `cp -c` / `clonefile` publishing with `ATTR_CMNEXT_CLONEID` checks and lock-guarded `RENAME_SWAP`, version-decoupled page-1 HMAC verification, `Msg_*_SORTSEQ` indexed reads (with `create_time` ordering preserved across backfill skew), owner-only `query.sock` broker (Mode A, supporting both explicit `SIGHTGLASS_SOCKET` and automatic `pwd.getpwuid` socket discovery when sandboxes override `$HOME`), and lazy CoW-staged Mode B fallback with WAL-folded HMAC-verified SQLCipher 4 raw decryption when `sqlcipher_export` encounters benign WCDB overflow quirks.
- **Attachments & voice:** Private SHA-256 `cas/`, V2 `.dat` image decode, PDF/GB18030 text extraction, macOS `SpeechAnalyzer` SILK transcripts, and `0400` `--stage-dir` sandbox delivery.
- **Dialogue-window hybrid IR:** 20-minute / 8–15-message / 2-overlap window slicer with generation-independent tail-signature incremental sync and superseded partial-window cleanup, FTS5 CJK 1/2/3-gram + ASCII BM25 (query-time 2/3-gram for multi-char CJK and native top-K heap lookup with filtered fallback), normalized `float16` vectors with Apple Silicon Accelerate SIMD and portable fallback, newest-first per-batch checkpointed `--embed-limit` backfill with Steward `background_batch` drip and `config.json` hot-reload, offline HTTP-to-`lexical_only` degradation, RRF fusion, chunked cross-encoder reranking with configurable `top_n`, and 3-tier egress enforcement.
- **Visual & doc reset:** Unchanged `mark.svg` master, new daytime porcelain `banner.svg` + `2172 × 724` `banner.png`, gutter-routed `architecture.svg` (`1280 × 860`) passing `validate_svg.py`, `check_readability.py --embed-width 900`, and rendered PNG visual review, paired with refreshed English/Chinese docs.

### Verification boundaries

- Automated repository checks run purely on synthetic fixtures (unit tests portable on Linux without `sqlcipher3`; encrypted SQLCipher integration tests on macOS).
- `scripts/check-installed-wheel.py` validates the exact wheel/sdist payload (preserving all 5 license/provenance files and `swift/sightglass-source-access/*`), all 3 console entrypoints, the 5-tool `sightglass-mcp` stdio catalog, and portable `examples/synthetic_read.py` inside a disposable non-editable runtime venv.
- Live macOS activation against a local WeChat store and end-to-end ordinary-model reading acceptance remain separate private operator gates outside Git.
