# Sightglass v2 MCP Contract

`sightglass-mcp` (`src/sightglass/v2/mcp.py`, `< 200` lines) is an optional stateless stdio bridge over the same `execute_request` path used by the `sightglass` CLI (Mode A `query.sock` first, owner Mode B fallback). It keeps zero server-side cursors, zero `ack_delivery_id`, zero SQL, zero XML parsing, and zero identity merging.

`--home` and `--profile` are pinned at process launch (or via `SIGHTGLASS_HOME` / `SIGHTGLASS_PROFILE`). Neither parameter is ever exposed in any tool schema.

## Tool catalog (5 read-only tools)

| Tool | Parameters | Response shape |
| --- | --- | --- |
| `wechat_status` | `diagnostic: bool = False` | `{"items": [status_obj], "warnings": [...]}` |
| `wechat_sessions` | `limit: int \| None = None`, `kind: "all" \| "direct" \| "group" = "all"`, `unread: bool = False`, `hours: float \| None = None`, `refresh: bool = False`, `compact: bool = True` | `{"items": [session_row, ...], "warnings": [...]}` |
| `wechat_read` | `chat: str`, `limit: int \| None = None`, `hours: float \| None = None`, `around: str \| None = None`, `after: str \| None = None`, `before: str \| None = None`, `context: int \| None = None`, `speaker: str \| None = None`, `transcribe: bool = False`, `raw_urls: bool = False`, `refresh: bool = False`, `compact: bool = True` | `{"items": [chat_page], "warnings": [...]}` |
| `wechat_search` | `query: str`, `scope: "all" \| "groups" \| "direct" = "all"`, `chats: list[str] \| None = None`, `days: int = 30`, `after: str \| None = None`, `before: str \| None = None`, `mode: "auto" \| "lexical" \| "hybrid" \| "semantic" = "auto"`, `rerank: bool = False`, `window: int \| None = None`, `limit: int \| None = None`, `raw_urls: bool = False`, `refresh: bool = False`, `compact: bool = True` | `{"items": [window_hit, ...], "warnings": [...]}` |
| `wechat_resource` | `msg_id: str`, `index: int = 0`, `view: "meta" \| "path" \| "text" \| "preview" = "meta"`, `stage_dir: str \| None = None` | `{"items": [resource_obj], "warnings": [...]}` |

## Compact and full results

The table above shows the default successful shapes. Every tool returns the same object as single-line JSON text and as `structuredContent`. Empty queries return `items: []` with any warnings, including search coverage when available.

The three reading tools default to `compact=true`. For clients that expect the original rows, pass `compact=false` on each call. CLI and SSH default to full rows and accept `--compact` for the same views. An omitted or null size uses the selected default. Explicit sizes, including zero for `context` or `window`, take precedence within the caller's profile limits.

| Tool | Compact default | Full default |
| --- | --- | --- |
| `wechat_sessions` | 8 chats, omit `raw_id` | 20 chats, include `raw_id` |
| `wechat_read` | 20 messages in one chat page, or 3 on each side of `around` | 100 individual message rows, or 20 on each side of `around` |
| `wechat_search` | 5 hits, up to 1 neighbor on each side | 30 hits, up to 3 neighbors on each side |

Read `retrieval_mode` per hit. Only hits successfully scored by the reranker carry the `_reranked` suffix. [Tier 3 eligibility](SECURITY.md#semantic-requests) can leave some hits in their original positions. Preserve the returned order because the scores can come from different ranking stages.

### Following a hit

1. Pick a search hit. Each compact hit contains `chat_id`, `chat`, `kind`, `focus_msg_id`, `retrieval_mode` and `messages`. The first hit carries `coverage`. Later hits omit matching coverage. The focus ID survives even if the search index can no longer resolve the messages. Full hits also include the window bounds, score, coverage and `read_around`.
2. Call `wechat_read` with the hit's `chat_id` as `chat` and `focus_msg_id` as `around`. Each compact page or hit has its own chronological `messages` array. Each message includes `time`, `sender` and `text`. The first includes `sender_id`. An omitted `sender_id` repeats the previous ID within that array. A changed display name, a different ID or an `unresolved` sender always carries an explicit ID. An omitted `kind` means plain text.
3. Use `msg_id` for a precise follow-up. Compact reads and hits can omit it on short plain text when both neighbors establish a unique timestamp. Pass that `time` as `around` to recover the ID. The anchor, search focus, same-second ties, speaker-filtered reads, attachments and truncated previews retain IDs. Regular pages keep both edge IDs. For a window, the engine can check neighbors outside the visible range. Full results carry both IDs on every message.
4. Compact `wechat_read` previews up to 4,096 characters per message and `wechat_search` previews up to 1,024 characters per message; quotes preview up to 256 characters and compact forwards keep up to 8 items. Any clipped message or quote sets `truncated: true`, `omitted_chars`, and appends `…[+N chars truncated]` inline inside `text`. Single-anchor expansion with `around` and `context=0` returns the full message, quote, and forwarded items even when `compact=true`. Pass `transcribe=true` on `wechat_read` to transcribe up to 10 uncached voice messages in place. For attachments, pass `msg_id` and the descriptor's `index` to `wechat_resource`.

```json
{"chat":"<chat_id>","around":"<msg_id>","context":0}
```

Links retain the display URL, authorized raw URL, description and source name when present. Replies, bounded forwards and attachment descriptors stay with their message. Both views render quoted media as labels such as `[video]` and system recalls as notices. For a staged image preview use the returned `path` and `mime`. Small JPEGs can remain JPEGs (`.jpg`), while resized PNGs use `.png`.

## Error handling & URL policy

- `V2Error` failures raise `RuntimeError` containing a single JSON object: `{"error": "<code>", "message": "...", "details": {...}}`.
- Default output redacts URL credentials, ports, queries, and fragments. Passing `raw_urls=True` requires the pinned caller profile to have `allow_raw_urls: true`.
- When Steward is offline and `keys.json` is unreadable by the MCP process, tools fail closed with `steward_unavailable`.
