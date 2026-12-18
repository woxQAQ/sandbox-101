from __future__ import annotations

import asyncio
import json
import re
import socket
import ssl
import time
from contextlib import contextmanager
from dataclasses import dataclass
from urllib.parse import urlsplit

import h11
import httpx

from .errors import SiloTransportError, WorkloadPortRefusedError, _api_error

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


_MAX_RESPONSE = 32 << 20


@contextmanager
def _exchange():
    try:
        yield
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        RecursionError,
        OverflowError,
        httpx.HTTPError,
        httpx.InvalidURL,
        h11.ProtocolError,
    ):
        raise SiloTransportError("Silo HTTP exchange failed") from None


def _url(value: str, token: str, tls: TLSOptions | None) -> httpx.URL:
    if not token or not token.isascii() or not token.isprintable() or " " in token:
        raise ValueError("invalid capability token")
    if any(c in value for c in "?#\\") or not value.isprintable() or " " in value:
        raise ValueError("invalid Silo URL")
    try:
        url = httpx.URL(value)
        authority = urlsplit(value).netloc
    except (ValueError, httpx.InvalidURL):
        raise ValueError("invalid Silo URL") from None
    if (
        url.scheme not in ("http", "https")
        or not url.host
        or "@" in authority
        or url.port is not None
        and not 1 <= url.port <= 65535
    ):
        raise ValueError("invalid Silo URL")
    if tls and url.scheme != "https":
        raise ValueError("TLS requires HTTPS")
    return url


def _context(tls: TLSOptions | None) -> ssl.SSLContext:
    tls = tls or TLSOptions()
    if tls.key_file and not tls.cert_file:
        raise ValueError("client key requires a certificate")
    if tls.ssl_context is not None:
        if tls.ca_file or tls.cert_file or not tls.verify:
            raise ValueError("configure TLS on the supplied SSL context")
        ctx = tls.ssl_context
    else:
        ctx = ssl.create_default_context(cafile=tls.ca_file)
        if not tls.verify:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        if tls.cert_file:
            ctx.load_cert_chain(tls.cert_file, tls.key_file)
    ctx.set_alpn_protocols(["http/1.1"])
    return ctx


def _remaining(deadline: float | None) -> float | None:
    if deadline is None:
        return None
    left = deadline - time.monotonic()
    if left <= 0:
        raise SiloTransportError("Silo request timed out")
    return left


def _append(body: bytearray, chunk: bytes) -> None:
    if len(body) + len(chunk) > _MAX_RESPONSE:
        raise SiloTransportError("oversized Silo response")
    body.extend(chunk)


def _json(status: int, body: bytearray) -> dict:
    data = json.loads(body)
    if not isinstance(data, dict) or status < 200 or 300 <= status < 400:
        raise SiloTransportError("invalid Silo response")
    if status >= 400:
        raise _api_error(status, data)
    return data


class _Handshake:
    """Share HTTP/1.1 framing across socket and asyncio I/O."""

    def __init__(self, url: httpx.URL, token: str, headers: dict[str, str] | None):
        extra = httpx.Headers(headers or {})
        for name, value in extra.multi_items():
            if (
                name
                in {
                    "authorization",
                    "host",
                    "connection",
                    "upgrade",
                    "content-length",
                    "transfer-encoding",
                    "cookie",
                    "proxy-authorization",
                }
                or not value.isprintable()
                or value.strip() != value
            ):
                raise SiloTransportError("invalid upgrade header")
        extra.update(
            {
                "Connection": "Upgrade",
                "Upgrade": UPGRADE_PROTOCOL,
                "Authorization": "Bearer " + token,
                "Host": url.netloc.decode("ascii"),
            }
        )
        self.conn = h11.Connection(h11.CLIENT, max_incomplete_event_size=65536)
        self.request = self.conn.send(
            h11.Request(method="GET", target=url.raw_path, headers=extra.raw)
        )
        self.conn.send(h11.EndOfMessage())
        port = re.search(rb"/ports/([0-9]+)$", url.raw_path)
        self.port = int(port[1]) if port else None
        self.body = bytearray()
        self.status = 0

    def receive(self, chunk: bytes) -> bool:
        self.conn.receive_data(chunk)
        while True:
            event = self.conn.next_event()
            if event is h11.NEED_DATA:
                return False
            if isinstance(event, h11.InformationalResponse):
                if event.status_code == 101:
                    self._validate(event)
                    self.head = self.conn.trailing_data[0]
                    return True
            elif isinstance(event, h11.Response) and event.status_code >= 400:
                self.status = event.status_code
            elif isinstance(event, h11.Data):
                _append(self.body, event.data)
            elif isinstance(event, h11.EndOfMessage):
                _json(self.status, self.body)
            else:
                raise SiloTransportError("expected HTTP upgrade")

    def _validate(self, event: h11.InformationalResponse) -> None:
        headers = httpx.Headers(event.headers)
        if (
            event.http_version != b"1.1"
            or "upgrade"
            not in {
                v.lower() for v in headers.get_list("connection", split_commas=True)
            }
            or headers.get("upgrade", "").lower() != UPGRADE_PROTOCOL
        ):
            raise SiloTransportError("invalid Silo upgrade")
        if self.port is not None:
            if (
                HEADER_STREAM_STATUS in headers
                and headers[HEADER_STREAM_STATUS] != STREAM_STATUS_READY
            ):
                raise SiloTransportError("invalid workload stream status")
            status = headers.get(HEADER_PORT_STATUS)
            if status == PORT_STATUS_REFUSED:
                raise WorkloadPortRefusedError(self.port)
            if status != PORT_STATUS_READY:
                raise SiloTransportError("workload port not ready")
        elif (
            HEADER_PORT_STATUS in headers
            or headers.get(HEADER_STREAM_STATUS) != STREAM_STATUS_READY
        ):
            raise SiloTransportError("workload stream not ready")
        self.headers = dict(headers)


def open_upgrade(
    url: str,
    token: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float | None = None,
    tls: TLSOptions | None = None,
) -> UpgradedStream:
    """Perform a synchronous HTTP/1.1 Upgrade: silo-v1 handshake."""
    target = _url(url, token, tls)
    deadline = None if timeout is None else time.monotonic() + timeout
    with _exchange():
        handshake = _Handshake(target, token, headers)
        secure = target.scheme == "https"
        ctx = _context(tls) if secure else None
        sock = socket.create_connection(
            (target.raw_host.decode(), target.port or (443 if secure else 80)),
            _remaining(deadline),
        )
        try:
            if ctx:
                sock.settimeout(_remaining(deadline))
                sock = ctx.wrap_socket(
                    sock,
                    server_hostname=tls.server_hostname
                    if tls and tls.server_hostname
                    else target.host,
                )
            sock.settimeout(_remaining(deadline))
            sock.sendall(handshake.request)
            while True:
                sock.settimeout(_remaining(deadline))
                if handshake.receive(sock.recv(16384)):
                    sock.settimeout(None)
                    return UpgradedStream(sock, handshake.head, handshake.headers)
        except BaseException:
            sock.close()
            raise


async def async_open_upgrade(
    url: str,
    token: str,
    *,
    headers: dict[str, str] | None = None,
    timeout: float | None = None,
    tls: TLSOptions | None = None,
) -> AsyncUpgradedStream:
    """Perform an asynchronous HTTP/1.1 Upgrade: silo-v1 handshake."""
    target = _url(url, token, tls)
    with _exchange():
        async with asyncio.timeout(timeout):
            handshake = _Handshake(target, token, headers)
            secure = target.scheme == "https"
            reader, writer = await asyncio.open_connection(
                target.raw_host.decode(),
                target.port or (443 if secure else 80),
                ssl=_context(tls) if secure else None,
                server_hostname=((tls and tls.server_hostname) or target.host)
                if secure
                else None,
            )
            try:
                writer.write(handshake.request)
                await writer.drain()
                while not handshake.receive(await reader.read(16384)):
                    pass
                return AsyncUpgradedStream(
                    reader, writer, handshake.head, handshake.headers
                )
            except BaseException:
                writer.close()
                raise
