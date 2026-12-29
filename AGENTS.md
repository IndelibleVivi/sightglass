# Sightglass — Repo Contract

## Authority, Remote & Licensing

- **Specifications & status:** `main` follows the v2 specification in `docs/SPEC-V2.md`. `docs/IMPLEMENTATION-PLAN.md` owns milestone status and `docs/current-state.md` owns public source/verification status. Subsystem contracts live in `docs/ARCHITECTURE.md`, `docs/SOURCE-ADAPTER.md`, `docs/SOURCE-ACCESS.md`, `docs/MCP-CONTRACT.md`, `docs/SECURITY.md`, and `docs/OPERATIONS.md`.
- **Canonical public history:** `IndelibleVivi/sightglass` is the sole editing and push destination; never resume pushes to former private history or import former private ancestry.
- **Licensing (`LICENSING.md`):** Software/functional material is `AGPL-3.0-only`; independent documentation/diagrams/content are `CC BY-NC-SA 4.0`. Preserve `LICENSE`, `LICENSE-DOCUMENTATION.md`, `LICENSING.md`, `NOTICE.md`, and `docs/WGO-REUSE-MAP.md`.
- **Packaging (`MANIFEST.in`):** Retain Swift/helper/build/contract sources and license files; never bundle runtime state, credentials, real-account data, or unaudited SILK codecs. Production installs use an isolated non-editable wheel venv on internal APFS (avoid spaces/external volumes for `LaunchAgent` wrappers).

## Package Layout

| Path | Owns |
| --- | --- |
| `src/sightglass/v2/` | Core v2 runtime: `config`, `snapshot`, `engine`, `parser`, `ids`, `url_redaction`, `resources`, `search`, `steward`, `cli`, `ssh_readonly`, `mcp` (`< 200` LOC, 5 tools) |
| `src/sightglass/source/macos_wechat/` | Page-1 HMAC verifier (`keys.py`), `NativeImageIndex`, `NativeVoiceIndex` |
| `src/sightglass/resources/` | MIME sniffing, strict text decoding (`processors.py`), V2 `.dat` image decoder (`v2.py`) |
| `src/sightglass/voice/` | Bounded SILK→PCM decode child and Apple `SpeechAnalyzer` helper wrapper |
| `src/sightglass/runtime/` | Keychain interface (`secrets.py`) and macOS bookmark lease bridge (`source_access.py`) |
| `swift/` | `sightglass-transcribe` (`SpeechAnalyzer`) & `sightglass-source-access` macOS helpers |
| `docs/assets/` | `mark.svg` (unchanged), `banner.svg` + `banner.png`, `architecture.mmd` + `architecture.svg`, `visual-tokens.json` |

## Non-Negotiable Hard Boundaries

- **Zero WeChat mutation & zero network fetch:** Handles against `db_snapshot/` stay `mode=ro` + `query_only = ON`. Mode B folds `-wal` frames solely inside a private disposable `0700` temp copy, never in `db_snapshot/` or WeChat. Never inject/re-sign apps, implicitly fetch URLs, or open a public listener.
- **Real data & credentials never enter Git:** Keep real accounts, contact labels, message bodies, keys, raw captures, and local paths out of tests, docs, receipts, and Git. Fixtures must be unmistakably synthetic.
- **Key, URL & ACL discipline:** Keys belong in Keychain / `0600` `keys.json` only (never argv/logs/manifests). Ordinary reads redact URLs unless `--raw-urls` is passed and permitted by the caller profile. Non-owner profiles default to least-privilege `allowlist`. `sightglass-ssh-readonly` executes no shell and restricts `resource --view` to `meta`/`text`. `sightglass-mcp` pins `home`/`profile` on the server closure.
- **Identity integrity:** Direct chats follow `v6.r2` same-shard `Name2Id` priority over `status=3`; unmapped nonzero `real_sender_id` stays `unresolved`; homonyms are never merged.
- **Semantic privacy:** Embedding and reranking each default to Tier 1 loopback. Tier 2 stays on private networks or tailnet. Tier 3 requires exact chat membership in `semantic.egress_allowlist` and must skip the query when the operation has no eligible candidates.
- **No Pro model substitution in acceptance tests:** Acceptance runs must use the operator-selected ordinary model and reasoning intensity; report a blocker rather than substituting Pro.

## Verification & CI

- **CI ownership:** GitHub Actions (`.github/workflows/synthetic.yml`) runs portable Linux unit tests + isolated wheel check (no `sqlcipher3`) and full macOS suite + `pyright` + isolated wheel check.
- **Local canonical checks:**
  ```bash
  uv run --locked --isolated python examples/synthetic_read.py
  uv run ruff format src tests examples scripts
  uv run ruff check src tests examples scripts
  uv run pyright
  uv run python -m compileall -q src tests examples scripts
  uv run python -m unittest discover -s tests -t . -p 'test_*.py'
  uv build
  uv run python scripts/check-installed-wheel.py
  git diff --check
  ```
- Keep `README.md` and `README.zh-CN.md` aligned; update `architecture.mmd` + `architecture.svg` together and inspect rendered PNGs visually.
