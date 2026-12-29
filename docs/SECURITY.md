# Sightglass v2 Security Boundaries

## Hard invariants

- **Zero WeChat mutation:** Every SQLCipher handle opened against `db_snapshot/` stays `mode=ro` with `PRAGMA query_only = ON`. Mode B folds `-wal` frames solely inside a private disposable copy under `0700` temp storage, never in `db_snapshot/` or the WeChat container. Zero app injection or re-signing.
- **No implicit network fetch:** Sightglass never fetches URLs embedded in messages or downloads remote WeChat attachments.
- **Private credentials & Git hygiene:** Database keys and `image_aes_key` live only in macOS Keychain or `0600` `keys.json`. They never enter argv, logs, snapshot manifests, `--stage-dir`, or Git. Real accounts, message bodies, contact labels, and host paths are excluded from tests, docs, and commits.

## Keyless isolation & sandboxing

- `query.sock` is bound `0600` and checks peer UID (`getpeereid` on macOS / `SO_PEERCRED` on Linux). Callers in Mode A receive only projected JSONL records.
- Steward rejects regular files, symlinks and active listeners at its bind path. Shutdown checks the bound socket's device and inode before cleanup.
- `--stage-dir DIR` requires an absolute, user-owned real directory (no symlinks) strictly outside `$SIGHTGLASS_HOME` and the WeChat account directory; staged copies are written `0400`.
- `sightglass-ssh-readonly` executes no shell, strips optional leading `sightglass`, enforces a pinned caller profile (rejecting `owner` unless `--allow-owner`), blocks `steward`, `index`, `--home`, `--profile`, and `--stage-dir`, and limits `resource --view` to `meta`, `text` or `preview`. It parses options by exact spelling, so abbreviations such as `--stage` cannot reach a blocked flag. Remote previews are always forced to `--inline`, which returns base64 bytes (up to 12 MiB) and never a Mac path.
- `sightglass-mcp` pins `home` and `profile` on the server closure and never accepts reader identity from tool arguments.

## URL redaction, ACLs & semantic privacy

- Ordinary reads strip URL credentials, ports, queries, and fragments; `--raw-urls` requires both explicit caller flag and `allow_raw_urls: true` in the caller profile.
- Quoted native media and system notices expose display labels or readable text in both reading modes, including with `--raw-urls`. New search windows use the same parser. Before embedding or reranking, Sightglass also filters native XML fragments from previously indexed text in memory. Existing local index files may still contain older renderings.
- Named non-owner profiles default to `mode: "allowlist"`, `allow_raw_urls: false`, and `max_limit: 200`. Denylists override allowlists.

### Semantic requests

Embedding and reranking each default to `tier1` (loopback). Set `semantic.embed.tier` and `semantic.rerank.tier` independently. Tier 2 permits loopback, private LAN and tailnet endpoints. Tier 1 and Tier 2 connect directly, bypassing environment proxies. Tier 3 permits hosted endpoints only for exact native usernames or stable `chat_id` strings in `semantic.egress_allowlist`. Display names and wildcards grant no access.

For Tier 3, the following rules apply at each step.

- Indexing sends only allowlisted windows. Query encoding requires at least one allowed vector visible to the caller within the requested chat, scope and time filters.
- Reranking sends the query with allowed windows from the first `top_n` hits. Only those positions can change. Local-only hits retain their positions and scores.
- An empty or missing allowlist, or zero eligible candidates for a step, means zero requests for that step. The caller's read permissions still apply to every result.

Each step uses the same configuration for filtering and choosing its endpoint. A configuration reload cannot redirect a previously selected batch to a new destination.

## Acceptance rule

Real-chat acceptance must use the operator-selected ordinary model and reasoning intensity; substituting a Pro model to bypass a failure is prohibited.
