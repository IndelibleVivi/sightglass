# Sightglass v2 Implementation Plan

Authority: [SPEC-V2.md](SPEC-V2.md) (2026-12-26). The retired v0.4 `SG-001`–`SG-062` dual-host ledger (`Mac Edge + Linux Core`, `window.db` v10, `EdgeSpool`, Cloudflare Vectorize sync) is preserved only in Git history prior to `V2-M4`.

## Milestone status (`spec/v2-local-first`)

| Tranche | Scope | Verification evidence | Status |
| --- | --- | --- | --- |
| `V2-M0` | APFS `cp -c` / `clonefile` snapshot publisher, `ATTR_CMNEXT_CLONEID` check, `RENAME_SWAP`, version-decoupled page-1 verifier, keyless `query.sock` broker, Mode B fallback (`sqlcipher_export` + WAL-folded raw SQLCipher 4 fallback), `status`/`sessions`/`contacts`/`groups`/`read` | `tests/unit/test_v2_core.py`, `tests/integration/test_v2_tranches_m0_m2.py` | Implemented & fixture-verified |
| `V2-M1` | `v6.r2` same-shard `Name2Id` direct attribution, quote replies, bounded `<recordinfo>` forwarding (256 KiB / 8 items), `--around`/`--after`/`--before`/`--context`/`--speaker`, homonym disambiguation, default URL redaction, caller ACL profiles | `tests/unit/test_v2_core.py`, `tests/integration/test_v2_tranches_m0_m2.py` | Implemented & fixture-verified |
| `V2-M2` | `resource` subcommand, private SHA-256 `cas/`, V2 `.dat` image decode, PDF/GB18030 text extraction, macOS `SpeechAnalyzer` SILK transcripts, `--stage-dir` (`0400`) sandbox delivery | `tests/unit/test_v2_decoder.py`, `tests/unit/test_voice_decode.py`, `tests/integration/test_v2_tranches_m0_m2.py` | Implemented & fixture-verified |
| `V2-M3` | Dialogue-window slicer (20-min / 8–15 msg / 2 overlap), FTS5 CJK 1/2/3-gram + ASCII BM25, `float16` vectors (Accelerate SIMD + portable fallback), RRF, optional reranker, 3-tier egress gates, `sightglass search` / `index` | `tests/unit/test_v2_search.py`, `tests/integration/test_v2_tranches_m0_m2.py` | Implemented & fixture-verified |
| `V2-M4` | `sightglass-ssh-readonly` `ForceCommand`, `< 200`-line stateless 5-tool `sightglass-mcp`, v0.4 retirement, portable `examples/synthetic_read.py`, CI/wheel gates, daytime porcelain `banner.svg`/`banner.png` & gutter-clean `architecture.svg`, bilingual docs reset | `tests/unit/test_v2_adapters.py`, `scripts/check-installed-wheel.py`, rendered SVG visual QA | Implemented & fixture-verified (ordinary-model live acceptance tracked privately outside Git) |

## Parked / deferred directions

- Default local Tier 1 embedding/reranker weight selection (`bge-m3` / `Qwen3-Embedding-0.6B` / `bge-reranker-v2-m3`) and locked real-corpus recall evaluation.
- Optional native menu-bar UI wrapper around Steward (`sightglass-app`) if GUI status controls are ever wanted beyond the LaunchAgent.
- Real-chat acceptance using an operator-selected ordinary model (never Pro substitution), recorded privately outside Git.
