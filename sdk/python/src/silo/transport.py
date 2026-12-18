from __future__ import annotations

import asyncio
from dataclasses import dataclass
import socket
import ssl

UPGRADE_PROTOCOL = "silo-v1"
HEADER_IDEMPOTENCY_KEY = "Idempotency-Key"
HEADER_REQUEST_ID = "X-Request-Id"
HEADER_STREAM_STATUS = "X-Silo-Stream-Status"
HEADER_PORT_STATUS = "X-Silo-Port-Status"
STREAM_STATUS_READY = "ready"
PORT_STATUS_READY = "ready"
PORT_STATUS_REFUSED = "refused"


@dataclass(frozen=True, slots=True)
class TLSOptions:
    ca_file: str | None = None
    cert_file: str | None = None
    key_file: str | None = None
    verify: bool = True
    server_hostname: str | None = None
    ssl_context: ssl.SSLContext | None = None


@dataclass(slots=True)
class UpgradedStream:
    sock: socket.socket
    head: bytes
    headers: dict[str, str]


@dataclass(slots=True)
class AsyncUpgradedStream:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter
    head: bytes
    headers: dict[str, str]


def open_upgrade(
    url: str,
    token: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float | None = None,
    tls: TLSOptions | None = None,
) -> UpgradedStream:
    """Perform a synchronous HTTP/1.1 Upgrade: silo-v1 handshake."""
    raise NotImplementedError("unimplemented")


async def async_open_upgrade(
    url: str,
    token: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float | None = None,
    tls: TLSOptions | None = None,
) -> AsyncUpgradedStream:
    """Perform an asynchronous HTTP/1.1 Upgrade: silo-v1 handshake."""
    raise NotImplementedError("unimplemented")
