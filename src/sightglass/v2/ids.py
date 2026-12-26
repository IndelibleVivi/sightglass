"""Deterministic opaque IDs and timezone-aware timestamp parsing for v2."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .errors import V2Error

_EPOCH_RE = re.compile(r"^-?\d+(?:\.\d+)?$")
_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SHARD_REL_RE = re.compile(r"^message/(?:biz_)?message_\d+\.db$")


def chat_id_for(username: str) -> str:
    digest = hashlib.sha256(f"sightglass.v2.chat\0{username}".encode()).hexdigest()[:16]
    return f"sgchat_{digest}"


def unnamed_group_label(chat_id: str) -> str:
    return f"未命名群聊 #{chat_id[-6:]}"


def encode_msg_id(username: str, kind: str, parts: tuple[Any, ...]) -> str:
    payload = json.dumps([1, username, kind, *parts], ensure_ascii=False, separators=(",", ":"))
    encoded = base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii").rstrip("=")
    return f"sgmsg_{encoded}"


def decode_msg_id(token: str) -> tuple[str, str, tuple[Any, ...]]:
    if not isinstance(token, str) or not token.startswith("sgmsg_") or len(token) <= 6:
        raise V2Error("invalid_argument", "invalid msg_id")
    raw = token[6:]
    padded = raw + "=" * (-len(raw) % 4)
    try:
        data = base64.urlsafe_b64decode(padded.encode("ascii"))
        parsed = json.loads(data.decode("utf-8"))
    except (binascii.Error, UnicodeError, ValueError) as exc:
        raise V2Error("invalid_argument", "invalid msg_id") from exc
    if not isinstance(parsed, list) or len(parsed) < 4 or parsed[0] != 1:
        raise V2Error("invalid_argument", "invalid msg_id")
    username = parsed[1]
    kind = parsed[2]
    parts = tuple(parsed[3:])
    if not isinstance(username, str) or not username:
        raise V2Error("invalid_argument", "invalid msg_id")
    if kind == "s":
        if len(parts) != 1 or type(parts[0]) is not int or parts[0] <= 0:
            raise V2Error("invalid_argument", "invalid msg_id")
        return username, kind, parts
    if kind == "l":
        if (
            len(parts) != 3
            or not isinstance(parts[0], str)
            or not _SHARD_REL_RE.fullmatch(parts[0])
            or type(parts[1]) is not int
            or parts[1] <= 0
            or type(parts[2]) is not int
        ):
            raise V2Error("invalid_argument", "invalid msg_id")
        return username, kind, parts
    if kind == "f":
        if (
            len(parts) != 4
            or not isinstance(parts[0], str)
            or not _SHARD_REL_RE.fullmatch(parts[0])
            or type(parts[1]) is not int
            or parts[1] <= 0
            or type(parts[2]) is not int
            or type(parts[3]) is not int
        ):
            raise V2Error("invalid_argument", "invalid msg_id")
        return username, kind, parts
    raise V2Error("invalid_argument", "invalid msg_id")


def resolve_zoneinfo(tz_name: str) -> ZoneInfo:
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError as exc:
        raise V2Error("invalid_argument", f"unknown timezone: {tz_name}") from exc


def parse_timestamp(value: str, tz_name: str) -> int:
    text = str(value or "").strip()
    if not text:
        raise V2Error("invalid_argument", "empty timestamp")
    if _EPOCH_RE.fullmatch(text):
        return int(float(text))
    zone = resolve_zoneinfo(tz_name)
    if _DATE_ONLY_RE.fullmatch(text):
        text = f"{text}T00:00:00"
    normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise V2Error("invalid_argument", f"invalid timestamp: {value}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=zone)
    return int(parsed.timestamp())


def format_timestamp(epoch_seconds: int, tz_name: str) -> str:
    zone = resolve_zoneinfo(tz_name)
    return datetime.fromtimestamp(int(epoch_seconds), zone).isoformat(timespec="seconds")
