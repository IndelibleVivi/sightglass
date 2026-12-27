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


def _message(row: dict[str, Any], *, use_time: bool) -> dict[str, Any]:
    message = {
        "time": row["time"],
        "sender": row["sender"],
        "sender_id": row["sender_id"],
        "text": row["text"][:1024],
    }
    if len(row["text"]) > 1024:
        message["truncated"] = True
    if not use_time or row["kind"] != "text" or "truncated" in message or row.get("resources"):
        message["msg_id"] = row["msg_id"]
    if row["kind"] != "text":
        message["kind"] = row["kind"]
    if "reply_to" in row:
        quote = row["reply_to"]
        message["reply_to"] = quote
        if len(quote["text"]) > 256:
            message["reply_to"] = {**quote, "text": quote["text"][:256], "truncated": True}
    for field in ("resources", "forwarded_items", "forwarded_meta"):
        if field in row:
            message[field] = row[field]
    if "link" in row:
        link = row["link"]
        message["link"] = {
            key: link[key]
            for key in ("display_url", "url", "description", "source_name")
            if link.get(key)
        }
    return message


def _messages(
    rows: list[dict[str, Any]], *, anchor: str | None, speaker: str | None = None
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
        message = _message(row, use_time=use_time)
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
        return [
            {
                "chat_id": rows[0]["chat_id"],
                "chat": rows[0]["chat"],
                "messages": _messages(rows, anchor=args.get("around"), speaker=args.get("speaker")),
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
            hit["messages"] = _messages(row["messages"], anchor=row["focus_msg_id"])
            hits.append(hit)
        return hits
    return rows
