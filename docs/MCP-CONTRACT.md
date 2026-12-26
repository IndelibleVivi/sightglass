# Sightglass v2 MCP Contract

`sightglass-mcp` (`src/sightglass/v2/mcp.py`, `< 200` lines) is an optional stateless stdio bridge over the same `execute_request` path used by the `sightglass` CLI (Mode A `query.sock` first, owner Mode B fallback). It keeps zero server-side cursors, zero `ack_delivery_id`, zero SQL, zero XML parsing, and zero identity merging.

`--home` and `--profile` are pinned at process launch (or via `SIGHTGLASS_HOME` / `SIGHTGLASS_PROFILE`). Neither parameter is ever exposed in any tool schema.

## Tool catalog (5 read-only tools)

| Tool | Parameters | Response shape |
| --- | --- | --- |
| `wechat_status` | `diagnostic: bool = False` | `{"items": [status_obj], "warnings": [...]}` |
| `wechat_sessions` | `limit: int = 20`, `kind: "all" \| "direct" \| "group" = "all"`, `refresh: bool = False` | `{"items": [session_row, ...], "warnings": [...]}` |
| `wechat_read` | `chat: str`, `limit: int = 100`, `hours: float \| None = None`, `around: str \| None = None`, `after: str \| None = None`, `before: str \| None = None`, `context: int = 20`, `speaker: str \| None = None`, `raw_urls: bool = False`, `refresh: bool = False` | `{"items": [message_row, ...], "warnings": [...]}` |
| `wechat_search` | `query: str`, `scope: "all" \| "groups" \| "direct" = "all"`, `chats: list[str] \| None = None`, `days: int = 30`, `after: str \| None = None`, `before: str \| None = None`, `mode: "auto" \| "lexical" \| "hybrid" \| "semantic" = "auto"`, `rerank: bool = False`, `window: int = 3`, `limit: int = 30`, `raw_urls: bool = False`, `refresh: bool = False` | `{"items": [window_hit, ...], "warnings": [...]}` |
| `wechat_resource` | `msg_id: str`, `index: int = 0`, `view: "meta" \| "path" \| "text" \| "preview" = "meta"`, `stage_dir: str \| None = None` | `{"items": [resource_obj], "warnings": [...]}` |

## Error handling & URL policy

- `V2Error` failures raise `RuntimeError` containing a single JSON object: `{"error": "<code>", "message": "...", "details": {...}}`.
- Default output redacts URL credentials, ports, queries, and fragments. Passing `raw_urls=True` requires the pinned caller profile to have `allow_raw_urls: true`.
- When Steward is offline and `keys.json` is unreadable by the MCP process, tools fail closed with `steward_unavailable`.
