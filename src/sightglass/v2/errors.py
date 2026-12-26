"""Structured error and JSONL output helpers for Sightglass v2."""

from __future__ import annotations

import json
import sys
from typing import Any, TextIO


class V2Error(RuntimeError):
    """Structured error emitted as a single JSON line on stderr."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        exit_code: int = 1,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.exit_code = exit_code
        self.details = dict(details) if details else {}

    def as_payload(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"error": self.code, "message": self.message}
        if self.details:
            payload["details"] = self.details
        return payload


def emit_jsonl(obj: dict[str, Any], stream: TextIO | None = None) -> None:
    target = sys.stdout if stream is None else stream
    target.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
    target.flush()


def emit_stderr_error(err: V2Error, stream: TextIO | None = None) -> None:
    target = sys.stderr if stream is None else stream
    target.write(json.dumps(err.as_payload(), ensure_ascii=False, separators=(",", ":")) + "\n")
    target.flush()


def emit_stderr_warning(
    code: str,
    message: str,
    *,
    stream: TextIO | None = None,
    **extra: Any,
) -> None:
    target = sys.stderr if stream is None else stream
    payload: dict[str, Any] = {"warning": code, "message": message, **extra}
    target.write(json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n")
    target.flush()
