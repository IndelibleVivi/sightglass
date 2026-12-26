# Sightglass v2 Source Adapter (macOS WeChat)

Sightglass v2 reads encrypted macOS WeChat 4.x SQLCipher 4 stores strictly read-only (`mode=ro` + `PRAGMA query_only = ON`) through APFS copy-on-write snapshots published into `$SIGHTGLASS_HOME/db_snapshot/`.

## Snapshot & clone contract (`src/sightglass/v2/snapshot.py`)

- Scans `contact/contact.db`, `session/session.db`, `message/(biz_)?message_*.db`, `message/message_fts.db`, `message/message_resource.db`, `hardlink/hardlink.db`, `message/media_*.db`, and companion `-wal` files (never `-shm`).
- Rejects plaintext SQLite headers (`plaintext_source_rejected`).
- Clones files in a child process with `ulimit -f 0` and `/bin/cp -c` (falling back to in-process Darwin `clonefile` when a security-scoped bookmark does not cross `execve`), verifies `ATTR_CMNEXT_CLONEID` equality (`<IQ` 12-byte struct) for every non-empty file, and publishes atomically with `.sightglass-snapshot.json` under `flock` using `renamex_np(RENAME_SWAP)`.

## Version decoupling & Mode B fallback (`src/sightglass/v2/engine.py`)

- Data-plane readability depends only on SQLCipher page-1 HMAC-SHA512 verification (`verify_page1`) and required column probing (`PRAGMA table_info`). `CFBundleShortVersionString` / `CFBundleVersion` are recorded strictly as diagnostics.
- Mode A (Steward) caches read-only SQLCipher handles and invalidates them before `RENAME_SWAP`.
- Mode B (owner direct fallback) stages CoW copies into a private `0700` temp directory so `-shm` files never appear inside `db_snapshot/`. If `sqlcipher_export` fails (for instance on benign WCDB duplicate overflow references in unused tables), `_raw_decrypt_sqlcipher4` folds `-wal` frames on the disposable copy, verifies HMAC-SHA512 on every 4096-byte page, and decrypts page-by-page with AES-256-CBC into a rollback-mode plaintext copy cleaned up on exit/`SIGTERM`/`SIGHUP`.

## Message identity & attribution (`v6.r2` rules)

- Direct chats: exact same-shard `Name2Id` mapping to the peer outranks `status=3`. Unmapped nonzero `real_sender_id` stays `unresolved` unless `self_wxid` matches.
- Group chats: `Name2Id` mapping matched against the `<wxid>:\n` prefix identifies members; mismatches stay `unresolved`.
- Homonym contacts and unnamed groups are never merged. Multi-shard sorting uses `(create_time, sort_seq, shard, rowid)` and collapses identical text duplicate rows sharing `server_id`.
- Auxiliary locators (`NativeImageIndex` via `message_resource.db`/`hardlink.db` and `NativeVoiceIndex` via `media_*.db`) degrade gracefully when keys are absent without failing message reads.
