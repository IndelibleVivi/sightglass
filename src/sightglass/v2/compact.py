"""Client-side reading views over authorized v2 rows. No server-side state."""

from __future__ import annotations

from typing import Any

_DEFAULTS = {
    "sessions": {"limit": 20},
    "read": {"limit": 100, "context": 20},
    "search": {"limit": 30, "window": 3},
}
_COMPACT_DEFAULTS = {
    "sessions": {"limit": 8},
    "read": {"limit": 20, "context": 3},
    "search": {"limit": 5, "window": 1},
}
_READ_TEXT_LIMIT = 4096
_SEARCH_TEXT_LIMIT = 1024
_QUOTE_TEXT_LIMIT = 256
_COMPACT_FORWARDED_LIMIT = 8


def _clip_text(text: str, limit: int | None) -> tuple[str, int]:
    if limit is None or len(text) <= limit:
        return text, 0
    omitted = len(text) - limit
    return f"{text[:limit]}…[+{omitted} chars truncated]", omitted


def query_args(op: str, *, compact: bool, **args: Any) -> dict[str, Any]:
    """Apply display-specific defaults before retrieval, preserving explicit zeroes."""
    defaults = _COMPACT_DEFAULTS if compact else _DEFAULTS
    for key, value in defaults.get(op, {}).items():
        if args.get(key) is None:
            args[key] = value
    if compact and (
        (op == "search" and args["window"] > 0)
        or (op == "read" and args.get("around") and args["context"] > 0 and not args.get("speaker"))
    ):
        args["time_hints"] = True
    return args


def _message(
    row: dict[str, Any],
    *,
    use_time: bool,
    text_limit: int | None = _READ_TEXT_LIMIT,
    quote_limit: int | None = _QUOTE_TEXT_LIMIT,
    forwarded_limit: int | None = _COMPACT_FORWARDED_LIMIT,
) -> dict[str, Any]:
    clipped, omitted = _clip_text(row["text"], text_limit)
    message: dict[str, Any] = {
        "time": row["time"],
        "sender": row["sender"],
        "sender_id": row["sender_id"],
        "text": clipped,
    }
    if omitted > 0:
        message["truncated"] = True
        message["omitted_chars"] = omitted
    if not use_time or row["kind"] != "text" or "truncated" in message or row.get("resources"):
        message["msg_id"] = row["msg_id"]
    if row["kind"] != "text":
        message["kind"] = row["kind"]
    if row.get("derived") is True:
        message["derived"] = True
    if "reply_to" in row:
        quote = row["reply_to"]
        clipped_quote, omitted_quote = _clip_text(quote["text"], quote_limit)
        if omitted_quote > 0:
            message["reply_to"] = {
                **quote,
                "text": clipped_quote,
                "truncated": True,
                "omitted_chars": omitted_quote,
            }
        else:
            message["reply_to"] = quote
    if "resources" in row:
        message["resources"] = row["resources"]
    if "forwarded_items" in row:
        items = row["forwarded_items"]
        if forwarded_limit is not None and len(items) > forwarded_limit:
            message["forwarded_items"] = list(items[:forwarded_limit])
            meta = dict(row.get("forwarded_meta") or {})
            meta["returned_count"] = forwarded_limit
            meta["truncated"] = True
            message["forwarded_meta"] = meta
        else:
            message["forwarded_items"] = items
            if "forwarded_meta" in row:
                message["forwarded_meta"] = row["forwarded_meta"]
    elif "forwarded_meta" in row:
        message["forwarded_meta"] = row["forwarded_meta"]
    if "link" in row:
        link = row["link"]
        message["link"] = {
            key: link[key]
            for key in ("display_url", "url", "description", "source_name")
            if link.get(key)
        }
    return message


def _messages(
    rows: list[dict[str, Any]],
    *,
    anchor: str | None,
    speaker: str | None = None,
    text_limit: int | None = _READ_TEXT_LIMIT,
    quote_limit: int | None = _QUOTE_TEXT_LIMIT,
    forwarded_limit: int | None = _COMPACT_FORWARDED_LIMIT,
    untruncated_focus: bool = False,
) -> list[dict[str, Any]]:
    # Only the engine knows the nearest message for an arbitrary timestamp.
    # Older brokers omit hints, so only use visible neighbors with a known focus.
    known_focus = not anchor or any(row["msg_id"] == anchor for row in rows)
    messages = []
    for i, row in enumerate(rows):
        unique = (
            known_focus
            and 0 < i < len(rows) - 1
            and rows[i - 1]["time"] != row["time"] != rows[i + 1]["time"]
        )
        use_time = (
            not speaker and row["msg_id"] != anchor and (unique or row.get("_time_anchor") is True)
        )
        is_full = untruncated_focus and (len(rows) == 1 or row["msg_id"] == anchor)
        message = _message(
            row,
            use_time=use_time,
            text_limit=None if is_full else text_limit,
            quote_limit=None if is_full else quote_limit,
            forwarded_limit=None if is_full else forwarded_limit,
        )
        if (
            i > 0
            and row["sender_id"] not in ("unresolved", "", None)
            and row["sender_id"] == rows[i - 1]["sender_id"]
            and row["sender"] == rows[i - 1]["sender"]
        ):
            del message["sender_id"]
        messages.append(message)
    return messages


def compact_rows(
    op: str, rows: list[dict[str, Any]], args: dict[str, Any] | None = None
) -> list[dict[str, Any]]:
    """Project query results with stateless anchors for follow-up reads."""
    if not rows:
        return []
    if op == "sessions":
        return [{k: v for k, v in row.items() if k != "raw_id"} for row in rows]
    if op == "read":
        args = args or {}
        single_focus = bool(args.get("around")) and args.get("context") == 0
        return [
            {
                "chat_id": rows[0]["chat_id"],
                "chat": rows[0]["chat"],
                "messages": _messages(
                    rows,
                    anchor=args.get("around"),
                    speaker=args.get("speaker"),
                    text_limit=_READ_TEXT_LIMIT,
                    quote_limit=_QUOTE_TEXT_LIMIT,
                    forwarded_limit=_COMPACT_FORWARDED_LIMIT,
                    untruncated_focus=single_focus,
                ),
            }
        ]
    if op == "search":
        hits = []
        for row in rows:
            hit = {
                key: row[key]
                for key in ("chat_id", "chat", "kind", "focus_msg_id", "retrieval_mode")
            }
            if not hits or row["coverage"] != rows[0]["coverage"]:
                hit["coverage"] = row["coverage"]
            hit["messages"] = _messages(
                row["messages"],
                anchor=row["focus_msg_id"],
                text_limit=_SEARCH_TEXT_LIMIT,
                quote_limit=_QUOTE_TEXT_LIMIT,
                forwarded_limit=_COMPACT_FORWARDED_LIMIT,
            )
            hits.append(hit)
        return hits
    return rows
