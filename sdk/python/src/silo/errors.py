from __future__ import annotations

import re
from dataclasses import dataclass
from enum import StrEnum
from typing import Any


class ErrorCode(StrEnum):
    INVALID_INPUT = "InvalidInput"
    UNAUTHENTICATED = "Unauthenticated"
    FORBIDDEN = "Forbidden"
    NOT_FOUND = "NotFound"
    CONFLICT = "Conflict"
    INCOMPATIBLE = "Incompatible"
    EXHAUSTED = "Exhausted"
    UNAVAILABLE = "Unavailable"
    OUTCOME_UNKNOWN = "OutcomeUnknown"
    INTERNAL = "Internal"


class RecoveryClass(StrEnum):
    RETRYABLE = "Retryable"
    NON_RETRYABLE = "NonRetryable"
    OUTCOME_UNKNOWN = "OutcomeUnknown"


class GuestErrorCode(StrEnum):
    INVALID = "invalid"
    NOT_FOUND = "not_found"
    CONFLICT = "conflict"
    RESOURCE_EXHAUSTED = "resource_exhausted"
    QUIESCED = "quiesced"
    UNAUTHORIZED = "unauthorized"
    INTERNAL = "internal"


class SiloError(Exception):
    """Base error raised by the Silo Python SDK."""


class SiloAPIError(SiloError):
    """Sanitized engine API error matching Go types.APIError."""

    def __init__(
        self,
        code: ErrorCode,
        recovery: RecoveryClass,
        message: str,
        status_code: int,
        *,
        target_id: str = "",
        request_id: str = "",
        retry_after_ms: int = 0,
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.recovery = recovery
        self.message = message
        self.status_code = status_code
        self.target_id = target_id
        self.request_id = request_id
        self.retry_after_ms = retry_after_ms


class SiloTransportError(SiloError):
    """Local transport or protocol framing failure."""


class WorkloadPortRefusedError(SiloError):
    """Raised by open_port when HTTP 101 upgrade carries X-Silo-Port-Status: refused.

    Strictly distinct from engine SiloAPIError values such as NotFound or
    Unavailable.
    """

    def __init__(self, port: int, message: str | None = None) -> None:
        super().__init__(message or f"guest workload port {port} refused")
        self.port = port


class GuestRPCError(SiloError):
    """Structured in-stream workload failure reported by the guest agent."""

    def __init__(
        self,
        code: GuestErrorCode,
        message: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.params = params or {}


class StreamOverflowError(SiloError):
    """Raised when buffered workload stream data exceeds protocol bounds."""


def _recovery(code: ErrorCode) -> RecoveryClass:
    if code in (ErrorCode.UNAVAILABLE, ErrorCode.EXHAUSTED):
        return RecoveryClass.RETRYABLE
    if code == ErrorCode.OUTCOME_UNKNOWN:
        return RecoveryClass.OUTCOME_UNKNOWN
    return RecoveryClass.NON_RETRYABLE


_SUMMARIES = {
    ErrorCode.INVALID_INPUT: "invalid input",
    ErrorCode.UNAUTHENTICATED: "authentication required",
    ErrorCode.FORBIDDEN: "permission denied",
    ErrorCode.NOT_FOUND: "resource not found",
    ErrorCode.CONFLICT: "request conflicts with current state",
    ErrorCode.INCOMPATIBLE: "incompatible resource",
    ErrorCode.EXHAUSTED: "capacity exhausted",
    ErrorCode.UNAVAILABLE: "temporarily unavailable",
    ErrorCode.OUTCOME_UNKNOWN: "operation outcome unknown",
    ErrorCode.INTERNAL: "internal error",
}


def _api_error(status: int, data: dict[str, Any]) -> SiloAPIError:
    def safe_id(name: str) -> str:
        value = data.get(name, "")
        return value if re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value) else ""

    code = ErrorCode(data["code"])
    recovery = _recovery(code)
    delay = data.get("retry_after_ms", 0)
    if data["recovery"] != recovery or type(delay) is not int or not 0 <= delay < 2**64:
        raise SiloTransportError("invalid Silo error response")
    return SiloAPIError(
        code,
        recovery,
        _SUMMARIES[code],
        status,
        request_id=safe_id("request_id"),
        target_id=safe_id("target_id") if code == ErrorCode.OUTCOME_UNKNOWN else "",
        retry_after_ms=delay if recovery == RecoveryClass.RETRYABLE else 0,
    )


def is_api_error(err: BaseException, code: ErrorCode | None = None) -> bool:
    return isinstance(err, SiloAPIError) and (code is None or err.code == code)


def is_retryable(err: BaseException) -> bool:
    return (
        isinstance(err, SiloAPIError)
        and err.recovery == _recovery(err.code) == RecoveryClass.RETRYABLE
    )


def is_outcome_unknown(err: BaseException) -> bool:
    return isinstance(err, SiloAPIError) and (
        err.code == ErrorCode.OUTCOME_UNKNOWN
        or err.recovery == RecoveryClass.OUTCOME_UNKNOWN
    )


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Bounded backoff retry policy.

    Permits retries only when an error has RecoveryClass.RETRYABLE and the
    operation is read-only or carries an explicit Idempotency-Key. Never
    retries RecoveryClass.OUTCOME_UNKNOWN automatically.
    """

    max_attempts: int = 3
    base_delay_ms: int = 100
    max_delay_ms: int = 2000

    def __post_init__(self) -> None:
        if (
            type(self.max_attempts) is not int
            or self.max_attempts < 1
            or any(
                type(ms) is not int or ms < 0
                for ms in (self.base_delay_ms, self.max_delay_ms)
            )
        ):
            raise ValueError("invalid retry policy")

    def can_retry(
        self,
        err: BaseException,
        attempt: int,
        *,
        has_idempotency_key: bool,
        is_read_only: bool,
    ) -> bool:
        """Attempts are indexed from zero, including the initial request."""
        return (
            0 <= attempt < self.max_attempts - 1
            and (is_read_only or has_idempotency_key)
            and is_retryable(err)
        )

    def delay_seconds(self, err: BaseException, attempt: int) -> float:
        hint = err.retry_after_ms if isinstance(err, SiloAPIError) else 0
        return (
            max(0, min(self.max_delay_ms, max(hint, self.base_delay_ms << attempt)))
            / 1000
        )
