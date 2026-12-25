# Sightglass — Repo Contract

## Authority, Remote & Licensing

- **Specifications & status:** `docs/SPEC-V2.md` (2026-12-26) is the accepted v2 target specification (design baseline; pre-implementation) for the local-first APFS snapshot, keyless plain-CLI, and dialogue-window hybrid IR redesign. `docs/SPEC.md` (v0.4) and `docs/RETRIEVAL-SPEC.md` (SG-051–059) govern the existing `0.1.0.dev1` codebase on disk until v2 cutover; `docs/IMPLEMENTATION-PLAN.md` owns M0–M7 coverage and the `V2-M0`–`V2-M4` roadmap; `docs/current-state.md` owns public source/candidate/release status. Subsystem contracts live in `docs/SOURCE-ADAPTER.md`, `docs/SOURCE-ACCESS.md`, `docs/MCP-CONTRACT.md`, `docs/SECURITY.md`, `docs/OPERATIONS.md`, and `docs/VPS-MIGRATION.md`.
- **Canonical public history:** `IndelibleVivi/sightglass` is the sole editing and push destination; never resume pushes to former private history or import former private ancestry.
- **Licensing (`LICENSING.md`):** Software/functional material is `AGPL-3.0-only`; independent documentation/diagrams/content are `CC BY-NC-SA 4.0`. Preserve `NOTICE.md` and `docs/WGO-REUSE-MAP.md` before reusing any WGO code.
- **Packaging (`MANIFEST.in`):** Retain Swift/helper/build/contract sources and license files; never bundle runtime state, credentials, real-account data, or the unaudited SILK codec. Production deploys use an isolated non-editable wheel environment, never an editable checkout.

## Package Layout

| Path | Owns |
| --- | --- |
| `src/sightglass/contracts/` | Versioned internal/external data contracts |
| `src/sightglass/source/` | Provider registry, read-only SQLCipher `MacOSWeChatSourceProvider`, WAL-aware sessions, identity & link extraction |
| `src/sightglass/model/` | `window.db` schema (v10+), WAL/busy-timeout/FK invariants, lexical trigram & link stores, backups & compact candidate |
| `src/sightglass/residency/`, `resources/` | `keep`/`recent`/`on_demand` residency policy, content-addressed cache (`0700`/`0600`), bounded decoding |
| `src/sightglass/reader/`, `policy/` | Hydrate, cursors, replica/daily recents, delivery files, server-side reader/conversation ACL |
| `src/sightglass/runtime/`, `voice/`, `semantic/` | Daemon lifecycle, Edge relay/spool, macOS `source_access` bridge, Linux/macOS voice helpers, optional BGE-M3/Vectorize lane |
| `src/sightglass/mcp/` | Thin stdio bridge (`tools.py`, `projection.py`) — zero source SQL, parsing, or identity merging here |
| `swift/` | `sightglass-transcribe` (`SpeechAnalyzer`) & `sightglass-source-access` macOS helpers |
| `docs/assets/` | Paired `README.md` / `README.zh-CN.md`, `architecture.mmd` + hand-authored `architecture.svg`, `mark.svg` & `banner.png` |

## Non-Negotiable Hard Boundaries

- **Zero WeChat mutation & zero network fetch:** Native DB handles must stay `mode=ro` + `query_only`. Never write to WeChat, re-sign/inject apps, implicitly fetch URLs/resources, or open a public listener.
- **Real data & credentials never enter Git:** Keep real accounts, contact labels, message bodies, decoder/signing keys, raw captures, and local paths out of tests, docs, receipts, and Git. Fixtures must be unmistakably synthetic.
- **Key & scope discipline:** Native image decoder keys belong in Keychain / FileSecretStore only (never argv/logs/`window.db`). Native init defaults to a single-conversation allowlist (`all_except_denylist` needs explicit owner consent). Server injects reader identity; never accept it from MCP args.
- **URL egress exception:** Only `find_links` and `retrieve` may project full observed raw/normalized URLs; ordinary message reads omit raw URL, credentials, port, query, and fragment.
- **Optional semantic lane:** BGE-M3 + Vectorize stays disabled by default and requires explicit operator consent for exact source account + conversation list.
- **Identity & cursor integrity:** Link canonical participants only via eligible source keys (never display names/avatars). Signed cursors bind reader/account/conversation/filter/shard-generation scope; never fall back silently on stale cursors or use `UNKNOWN` as `ABSENT`/`PASS`.
- **No Pro model substitution in acceptance tests:** Acceptance runs must use the operator-selected ordinary model and reasoning intensity; if unavailable, report a blocker rather than substituting Pro.

## Verification & CI

- **CI ownership:** GitHub Actions (`.github/workflows/synthetic.yml`) is the sole primary CI owner (portable Linux + full macOS suite, zero real-account jobs). Both jobs run `scripts/check-installed-wheel.py`.
- **Local canonical checks:**
  ```bash
  uv sync --frozen --extra dev --extra macos-wechat --extra voice
  uv run python -m unittest discover -s tests -t . -p 'test_*.py'
  uv run python -m compileall -q src tests
  uv run ruff check src tests
  uv run pyright
  uv build
  uv run python scripts/check-installed-wheel.py
  git diff --check
  ```
- Tests that mutate process-global state in-process (especially `RLIMIT_FSIZE`) must restore it so later file-writing tests do not fail. Real speech/audio tests use `say` synthesis only; never commit real speech/SILK/PCM bytes.

## Documentation Triggers

- Keep `README.md` and `README.zh-CN.md` aligned; update `docs/SOURCE-ADAPTER.md`, `docs/MCP-CONTRACT.md`, `docs/SECURITY.md`, `docs/IMPLEMENTATION-PLAN.md`, and `docs/current-state.md` when their contracts or evidence change. Update `architecture.mmd` + `architecture.svg` together and inspect visually.
