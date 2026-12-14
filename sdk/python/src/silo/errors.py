from __future__ import annotations

from dataclasses import dataclass
from typing import Any


class SiloError(Exception):
    """Base exception for all Silo SDK errors."""


class SiloAPIError(SiloError):
    """Structured HTTP control-plane error preserving Silo's three-state Should-Retry header."""

    def __init__(
        self,
        status_code: int,
        code: str = "",
        message: str = "",
        should_retry: bool | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.status_code = status_code
        self.code = code
        self.message = message
        self.should_retry = should_retry
        self.retry_after = retry_after
        detail = f"{code}: {message}" if code else f"silo HTTP {status_code}"
        super().__init__(detail)


class GuestRPCError(SiloError):
    """Structured guest workload RPC error keyed by error_code."""

    def __init__(self, error_code: str, message: str, params: dict[str, Any] | None = None) -> None:
        self.error_code = error_code or "internal"
        self.message = message
        self.params: dict[str, Any] = dict(params or {})
        super().__init__(f"{self.error_code}: {message}")


class SiloTransportError(SiloError):
    """Transport, framing, or handshake error on an upgraded sandbox-v1 stream."""


class StreamOverflowError(SiloError):
    """Raised on a single multiplexed RPC when its consumer falls behind without stalling peers."""


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Opt-in retry policy enforcing Silo's strict retry safety discipline."""

    max_attempts: int = 3
    base_delay: float = 0.25
    max_delay: float = 5.0

    def can_retry(self, err: SiloAPIError, *, method: str, idempotency_key: str | None) -> bool:
        if err.should_retry is not True:
            return False
        if err.code == "result_unknown":
            return False
        upper = method.upper()
        if upper in ("GET", "HEAD"):
            return True
        return bool(idempotency_key)

    def delay_for(self, attempt: int, retry_after: float | None) -> float:
        if retry_after is not None and retry_after >= 0:
            return min(retry_after, self.max_delay)
        return min(self.base_delay * (2 ** max(0, attempt - 1)), self.max_delay)
