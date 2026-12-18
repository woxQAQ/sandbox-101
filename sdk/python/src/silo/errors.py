from __future__ import annotations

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


def is_api_error(err: BaseException, code: ErrorCode | None = None) -> bool:
    raise NotImplementedError("unimplemented")


def is_retryable(err: BaseException) -> bool:
    raise NotImplementedError("unimplemented")


def is_outcome_unknown(err: BaseException) -> bool:
    raise NotImplementedError("unimplemented")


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

    def can_retry(
        self,
        err: BaseException,
        attempt: int,
        *,
        has_idempotency_key: bool,
        is_read_only: bool,
    ) -> bool:
        raise NotImplementedError("unimplemented")

    def delay_seconds(self, err: BaseException, attempt: int) -> float:
        raise NotImplementedError("unimplemented")
