# Sightglass v2 Architecture

Sightglass v2 collapses the retired v0.4 dual-host (`Mac Edge + Linux Core` / `window.db` / `EdgeSpool` / `Vectorize`) stack into a single macOS-resident read-only Steward with stateless keyless clients. Paired diagrams: [architecture.mmd](assets/architecture.mmd) and [architecture.svg](assets/architecture.svg).

## Package layout (`src/sightglass/`)

| Module | Responsibility |
| --- | --- |
| `v2/config.py` | `$SIGHTGLASS_HOME` layout, `config.json`/`keys.json` (`0600`), `CallerProfile` ACLs, atomic private writes |
| `v2/snapshot.py` | `SnapshotPublisher`: `ulimit -f 0` `/bin/cp -c` (with in-process `clonefile` fallback), `ATTR_CMNEXT_CLONEID` check, plaintext rejection, `renamex_np(RENAME_SWAP)` |
| `v2/engine.py` | Version-decoupled page-1 HMAC/schema probe, cached read-only SQLCipher handles (Mode A), lazy CoW-staged decryption + raw SQLCipher 4 fallback (Mode B), `v6.r2` `Name2Id` attribution, O(limit) SQL reads |
| `v2/parser.py`, `v2/ids.py`, `v2/url_redaction.py` | Zstd decompression, quote replies, bounded `<recordinfo>` forwarding (256 KiB / 8 items), `sgchat_`/`sgmsg_` IDs, default URL redaction |
| `v2/resources.py` | Private SHA-256 `cas/`, V2 `.dat` image decoding, PDF/GB18030 text extraction, macOS `SpeechAnalyzer` SILK transcripts, `0400` `--stage-dir` delivery, bounded base64 `--inline` previews |
| `v2/search.py` | 20-min / 8–15-msg / 2-msg-overlap window slicer, FTS5 CJK 1/2/3-gram + ASCII BM25, `float16` vectors (Accelerate SIMD + portable fallback), RRF, optional reranker, 3-tier egress guard, optional `semantic.embed.profile` chat filter |
| `v2/steward.py` | Periodic snapshot refresh, optional `SourceAccessLease`, owner-only `query.sock` broker (`0600`, peer-UID check) |
| `v2/cli.py`, `v2/ssh_readonly.py`, `v2/mcp.py` | Stateless JSONL CLI, non-shell SSH `ForceCommand`, and `< 200`-line 5-tool stdio MCP bridge |
| `v2/compact.py` | Shared client defaults and [compact projections](MCP-CONTRACT.md) of authorized rows. For context windows, the client can request `time_hints`. The engine checks adjacent timestamps in its existing read and marks eligible neighbors with an internal `_time_anchor` flag. The client consumes the flag before rendering. |
| `runtime/secrets.py`, `runtime/source_access.py` | Keychain interface and macOS bookmark lease protocol v3 |
| `source/macos_wechat/{keys,image_index,media_index}.py` | Page-1 HMAC verifier, `message_resource.db`/`hardlink.db` image index, `media_*.db` voice locator |
| `resources/{processors,v2}.py`, `voice/{apple,decoder,_decode_child,subprocess}.py` | MIME sniffing, strict UTF-8/UTF-16/GB18030 decoder, V2 `.dat` decryptor, bounded SILK child & Swift `SpeechAnalyzer` wrapper |

## Trust & version boundaries

- **Data-plane readability vs. key extraction:** Opening any shard checks only page-1 HMAC-SHA512 and required table columns. WeChat updates (`4.1.x → 4.2.x`) record `wechat_bundle` diagnostically without blocking readable shards.
- **No `-shm` in `db_snapshot/`:** Mode B stages CoW copies into a private `0700` temp directory before running SQLCipher metadata probes or exports; WAL frames stay readable while `db_snapshot/` remains immutable under `flock(LOCK_SH)`.
- **Independent consumers:** Local shells, sandboxed runners, SSH peers, and MCP clients hold zero keys and zero database handles in Mode A.
