# Sightglass v2 Operations

## Directory layout (`$SIGHTGLASS_HOME`, default `~/.sightglass`)

All private directories are `0700`; private files (`config.json`, `keys.json`, `query.sock`, CAS objects, index DB) are `0600`.

- `config.json` — `source_root`, `timezone`, optional `self_wxid`, `voice_locale`, `voice_helper_path`, `source_access`, `profiles`, and `semantic`.
- `keys.json` — `{"databases": {"contact/contact.db": {"enc_key": "<hex64>"}, ...}, "image_aes_key": "<hex32>", "image_xor_key": 0}`. Never pass keys via argv or store them in Git or snapshot manifests.
- `db_snapshot/` — APFS CoW encrypted shards, `-wal` companions, and `.sightglass-snapshot.json`.
- `cas/` — Content-addressed SHA-256 blobs, bindings, previews, and derived voice transcripts.
- `index/` — Rebuildable `semantic.sqlite` (FTS5 1/2/3-gram + window metadata) and `vectors.f16`.
- `query.sock` — Owner-only Unix socket served by Steward (`SIGHTGLASS_SOCKET` may point directly to it inside strict sandboxes that deny metadata/read access to `$SIGHTGLASS_HOME`).

## Isolated non-editable wheel install (internal APFS)

Install production runtimes on **internal APFS without spaces in the path and outside `~/Library`** (for example `~/.local/share/sightglass/runtime/releases/v2-local-first`). External removable volumes containing spaces cause `uv` console-script wrappers (`#!/bin/sh`) to fail under macOS LaunchAgent TCC with exit `126`, while placing the venv under `~/Library` blocks sandboxed agent runners that mount `~` yet deny `~/Library`.

```bash
RUNTIME_DIR="$HOME/.local/share/sightglass/runtime/releases/v2-local-first"
mkdir -p "$HOME/.local/share/sightglass" "$RUNTIME_DIR" && chmod 700 "$HOME/.local/share/sightglass" "$RUNTIME_DIR"
uv build
uv export --frozen --no-dev --no-default-groups --extra macos-wechat --extra voice --no-emit-project -o "$RUNTIME_DIR/requirements.txt"
uv venv --python 3.13 "$RUNTIME_DIR/.venv"
CPPFLAGS="-I$(brew --prefix sqlcipher)/include" LDFLAGS="-L$(brew --prefix sqlcipher)/lib" \
  uv pip sync --python "$RUNTIME_DIR/.venv/bin/python" --require-hashes "$RUNTIME_DIR/requirements.txt"
uv pip install --python "$RUNTIME_DIR/.venv/bin/python" --no-deps dist/sightglass-*.whl
```

## LaunchAgent (`com.indeliblevivi.sightglass.steward`)

Invoke Python directly (`ProgramArguments`: `["$RUNTIME_DIR/.venv/bin/python", "-m", "sightglass.v2.cli", "steward"]`), set `LimitLoadToSessionType=Aqua`, `RunAtLoad=true`, `KeepAlive=true`, and logs under `~/.sightglass/logs/`. Symlink `~/.local/bin/{sightglass,sightglass-mcp,sightglass-ssh-readonly}` to the installed venv binaries.

## SSH `ForceCommand`

Add a dedicated peer key in `~/.ssh/authorized_keys`:

```text
command="/path/to/sightglass-ssh-readonly --profile peer",no-pty,no-port-forwarding,no-agent-forwarding,no-X11-forwarding ssh-ed25519 ...
```

Define the `peer` profile under `config.json` `profiles` (non-owner profiles default to `allowlist`, `allow_raw_urls: false`, `max_limit: 200`).

## Optional semantic endpoints

Configure `semantic.embed` (`tier`: `tier1` loopback default, `tier2` LAN/tailnet, or `tier3` with explicit `semantic.egress_allowlist`; supports `query_timeout_seconds`, `max_text_chars`, `background_batch`, and `background_days`) and optional `semantic.rerank` (`top_n`, `batch_size`, `max_text_chars`). Steward hot-reloads `config.json` on `mtime` change without requiring a restart, and embeddings checkpoint newest-first per batch:

```bash
sightglass index --days 90 --embed --embed-limit 10
```

## Verification & troubleshooting

- `sightglass status --diagnostic` reports `mode` (`broker` vs `direct_snapshot`), `broker_online`, `verified_shards`, `unreadable_shards`, `last_refresh_error`, and `semantic_index` counts.
- `key_refresh_required` on a single shard isolates that shard without blocking verified shards.
- `steward_unavailable` means `query.sock` is offline and the caller lacks read access to `keys.json`.
