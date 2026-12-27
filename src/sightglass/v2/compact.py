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


def _read_messages(rows: list[dict[str, Any]], args: dict[str, Any]) -> list[dict[str, Any]]:
    # A speaker filter can hide ties. An around window can be asymmetric,
    # so keep exact IDs there too, including on the requested message.
    keep_ids = args.get("speaker") or args.get("around")
    messages = []
    for i, row in enumerate(rows):
        use_time = (
            not keep_ids
            and 0 < i < len(rows) - 1
            and rows[i - 1]["time"] != row["time"] != rows[i + 1]["time"]
        )
        messages.append(_message(row, use_time=use_time))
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
        return [
            {
                "chat_id": rows[0]["chat_id"],
                "chat": rows[0]["chat"],
                "messages": _read_messages(rows, args or {}),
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
            # Keep the focus identifiable even in an asymmetric or one-message window.
            hit["messages"] = [_message(item, use_time=False) for item in row["messages"]]
            hits.append(hit)
        return hits
    return rows
