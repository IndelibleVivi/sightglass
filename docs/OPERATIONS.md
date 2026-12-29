# Sightglass v2 Operations

## Directory layout (`$SIGHTGLASS_HOME`, default `~/.sightglass`)

All private directories are `0700`; private files (`config.json`, `keys.json`, `query.sock`, CAS objects, index DB) are `0600`.

- `config.json` — `source_root`, `timezone`, optional `self_wxid`, `voice_locale`, `voice_helper_path`, `source_access`, `profiles`, and `semantic`.
- `keys.json` — `{"databases": {"contact/contact.db": {"enc_key": "<hex64>"}, ...}, "image_aes_key": "<hex32>", "image_xor_key": 0}`. Never pass keys via argv or store them in Git or snapshot manifests.
- `db_snapshot/` — APFS CoW encrypted shards, `-wal` companions, and `.sightglass-snapshot.json`.
- `cas/` — Content-addressed SHA-256 blobs, bindings, previews, and derived voice transcripts.
- `index/` — Rebuildable `semantic.sqlite` (FTS5 1/2/3-gram + window metadata) and `vectors.f16`.
- `query.sock` — Owner-only Unix socket served by Steward. Set `SIGHTGLASS_SOCKET` in a sandbox to reach a specific socket. Setting it for Steward also overrides its bind path. The synthetic example always uses its own temporary socket and profile.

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

Set `semantic.embed.tier` and `semantic.rerank.tier` independently in `config.json`. Each defaults to `tier1` (loopback). Use `tier2` for an operator-owned LAN or tailnet endpoint. Both tiers require direct connectivity and bypass environment proxies. For `tier3`, put exact native usernames or stable `chat_id` strings in the shared `semantic.egress_allowlist` array. An absent or empty array disables all Tier 3 requests, including query encoding.

- `semantic.embed` supports `query_timeout_seconds`, `max_text_chars`, `background_batch` and `background_days`. Tier 3 query encoding requires an allowed, readable vector within the current filters.
- `semantic.rerank` supports `top_n` (up to 30), `batch_size` and `max_text_chars`. Use `--rerank` for a single search or enable `semantic.rerank_default` for `auto`. Tier 3 skips the request if none of the first `top_n` hits qualify. Other hits keep their original positions.

Steward reloads semantic settings when the modification time of `config.json` changes. Embedding backfill checkpoints each batch, newest first. To process up to ten eligible windows from the last 90 days, run

```bash
sightglass index --days 90 --embed --embed-limit 10
```

## Verification & troubleshooting

- `sightglass status --diagnostic` reports `mode` (`broker` vs `direct_snapshot`), `broker_online`, `verified_shards`, `unreadable_shards`, `last_refresh_error`, and `semantic_index` counts.
- `key_refresh_required` on a single shard isolates that shard without blocking verified shards.
- `steward_unavailable` means `query.sock` is offline and the caller lacks read access to `keys.json`.
- `socket_path_in_use` means Steward found an occupied bind path. Check `SIGHTGLASS_SOCKET` and the running Steward. Startup can reclaim a stale socket owned by the current user after a refused connection.
