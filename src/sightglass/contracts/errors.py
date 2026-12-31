from __future__ import annotations

from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    SERVICE_UNAVAILABLE = "SERVICE_UNAVAILABLE"
    SERVICE_TIMEOUT = "SERVICE_TIMEOUT"
    RESOURCE_UNAVAILABLE = "RESOURCE_UNAVAILABLE"
    RESOURCE_TOO_LARGE = "RESOURCE_TOO_LARGE"
    RESOURCE_DECODE_FAILED = "RESOURCE_DECODE_FAILED"
    RESOURCE_BLOCKED = "RESOURCE_BLOCKED"
    QUERY_INVALID = "QUERY_INVALID"


_DEFAULT_MESSAGES = {
    ErrorCode.SERVICE_UNAVAILABLE: "Sightglass 本地读取服务当前不可用。",
    ErrorCode.SERVICE_TIMEOUT: "Sightglass 本地读取超时，请重试。",
    ErrorCode.QUERY_INVALID: "请求参数或当前里程碑不支持该读取方式。",
}


class SightglassError(RuntimeError):
    def __init__(
        self,
        code: ErrorCode | str,
        message: str | None = None,
        *,
        retryable: bool = False,
        details: dict[str, Any] | None = None,
    ) -> None:
        self.code = ErrorCode(code)
        self.safe_message = message or _DEFAULT_MESSAGES.get(self.code, "Sightglass 请求失败。")
        self.retryable = bool(retryable)
        self.details = dict(details or {})
        super().__init__(self.safe_message)
