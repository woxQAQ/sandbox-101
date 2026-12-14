from __future__ import annotations

import asyncio
import json
import socket
import ssl
from urllib.parse import quote, urlparse

from .errors import SiloAPIError, SiloTransportError

MAX_HEADER_BYTES = 64 << 10


def parse_should_retry(value: str | None) -> bool | None:
    if value is None:
        return None
    normalized = value.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    return None


def parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return float(value.strip())
    except ValueError:
        return None


def build_api_error(status_code: int, headers: dict[str, str], body: bytes) -> SiloAPIError:
    lower_headers = {k.lower(): v for k, v in headers.items()}
    should_retry = parse_should_retry(lower_headers.get("should-retry"))
    retry_after = parse_retry_after(lower_headers.get("retry-after"))
    code = ""
    message = ""
    if body:
        try:
            payload = json.loads(body[: 1 << 20].decode("utf-8"))
            if isinstance(payload, dict):
                code = str(payload.get("code", ""))
                message = str(payload.get("message", ""))
        except (UnicodeDecodeError, json.JSONDecodeError):
            pass
    return SiloAPIError(
        status_code=status_code,
        code=code,
        message=message,
        should_retry=should_retry,
        retry_after=retry_after,
    )


def _prepare_upgrade_request(
    endpoint: str,
    sandbox_id: str,
    token: str,
    tenant: str | None,
) -> tuple[str, int, bool, str, bytes]:
    parsed = urlparse(endpoint)
    if parsed.scheme not in ("http", "https"):
        raise SiloTransportError("HTTP(S) endpoint required")
    use_tls = parsed.scheme == "https"
    host = parsed.hostname
    if not host:
        raise SiloTransportError("endpoint host is required")
    port = parsed.port or (443 if use_tls else 80)
    host_header = parsed.netloc
    base_path = parsed.path.rstrip("/")
    path = f"{base_path}/v1/sandboxes/{quote(sandbox_id, safe='')}/connect"
    lines = [
        f"GET {path} HTTP/1.1",
        f"Host: {host_header}",
        f"Authorization: Bearer {token}",
        "Connection: Upgrade",
        "Upgrade: sandbox-v1",
    ]
    if tenant:
        lines.append(f"X-Tenant-ID: {tenant}")
    raw = ("\r\n".join(lines) + "\r\n\r\n").encode("ascii")
    return host, port, use_tls, host, raw


def _parse_http_response_head(head_bytes: bytes) -> tuple[int, dict[str, str]]:
    text = head_bytes.decode("iso-8859-1")
    lines = text.split("\r\n")
    if not lines:
        raise SiloTransportError("empty HTTP upgrade response")
    parts = lines[0].split(" ", 2)
    if len(parts) < 2 or not parts[0].startswith("HTTP/1."):
        raise SiloTransportError(f"invalid HTTP status line: {lines[0]!r}")
    try:
        status_code = int(parts[1])
    except ValueError as exc:
        raise SiloTransportError(f"invalid HTTP status code: {parts[1]!r}") from exc
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" not in line:
            continue
        k, v = line.split(":", 1)
        headers[k.strip().lower()] = v.strip()
    return status_code, headers


def _make_ssl_context(ssl_context: ssl.SSLContext | None) -> ssl.SSLContext:
    ctx = ssl_context or ssl.create_default_context()
    try:
        ctx.set_alpn_protocols(["http/1.1"])
    except NotImplementedError:
        pass
    return ctx


def open_upgrade_sync(
    endpoint: str,
    sandbox_id: str,
    token: str,
    *,
    tenant: str | None = None,
    timeout: float = 30.0,
    ssl_context: ssl.SSLContext | None = None,
) -> tuple[socket.socket, bytes]:
    host, port, use_tls, server_name, request_bytes = _prepare_upgrade_request(
        endpoint, sandbox_id, token, tenant
    )
    sock: socket.socket = socket.create_connection((host, port), timeout=timeout)
    try:
        if use_tls:
            sock = _make_ssl_context(ssl_context).wrap_socket(sock, server_hostname=server_name)
        sock.sendall(request_bytes)
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = sock.recv(4096)
            if not chunk:
                raise SiloTransportError("EOF during HTTP upgrade handshake")
            buf.extend(chunk)
            if len(buf) > MAX_HEADER_BYTES:
                raise SiloTransportError("HTTP upgrade headers exceed limit")
        split_at = buf.index(b"\r\n\r\n")
        head_raw = bytes(buf[:split_at])
        remainder = bytes(buf[split_at + 4 :])
        status_code, headers = _parse_http_response_head(head_raw)
        if status_code != 101 or headers.get("upgrade", "").lower() != "sandbox-v1":
            body = _read_error_body_sync(sock, headers, remainder)
            sock.close()
            raise build_api_error(status_code, headers, body)
        sock.settimeout(None)
        return sock, remainder
    except Exception:
        try:
            sock.close()
        except OSError:
            pass
        raise


def _read_error_body_sync(sock: socket.socket, headers: dict[str, str], initial: bytes) -> bytes:
    buf = bytearray(initial)
    if "content-length" in headers:
        try:
            want = min(int(headers["content-length"]), 1 << 20)
        except ValueError:
            want = 0
        while len(buf) < want:
            chunk = sock.recv(min(4096, want - len(buf)))
            if not chunk:
                break
            buf.extend(chunk)
        return bytes(buf[:want])
    return bytes(buf)


async def open_upgrade_async(
    endpoint: str,
    sandbox_id: str,
    token: str,
    *,
    tenant: str | None = None,
    timeout: float = 30.0,
    ssl_context: ssl.SSLContext | None = None,
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter, bytes]:
    host, port, use_tls, server_name, request_bytes = _prepare_upgrade_request(
        endpoint, sandbox_id, token, tenant
    )
    tls_ctx = _make_ssl_context(ssl_context) if use_tls else None
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection(
            host,
            port,
            ssl=tls_ctx,
            server_hostname=server_name if use_tls else None,
        ),
        timeout=timeout,
    )
    try:
        writer.write(request_bytes)
        await asyncio.wait_for(writer.drain(), timeout=timeout)
        buf = bytearray()
        while b"\r\n\r\n" not in buf:
            chunk = await asyncio.wait_for(reader.read(4096), timeout=timeout)
            if not chunk:
                raise SiloTransportError("EOF during HTTP upgrade handshake")
            buf.extend(chunk)
            if len(buf) > MAX_HEADER_BYTES:
                raise SiloTransportError("HTTP upgrade headers exceed limit")
        split_at = buf.index(b"\r\n\r\n")
        head_raw = bytes(buf[:split_at])
        remainder = bytes(buf[split_at + 4 :])
        status_code, headers = _parse_http_response_head(head_raw)
        if status_code != 101 or headers.get("upgrade", "").lower() != "sandbox-v1":
            body = await _read_error_body_async(reader, headers, remainder, timeout)
            writer.close()
            raise build_api_error(status_code, headers, body)
        return reader, writer, remainder
    except Exception:
        writer.close()
        raise


async def _read_error_body_async(
    reader: asyncio.StreamReader,
    headers: dict[str, str],
    initial: bytes,
    timeout: float,
) -> bytes:
    buf = bytearray(initial)
    if "content-length" in headers:
        try:
            want = min(int(headers["content-length"]), 1 << 20)
        except ValueError:
            want = 0
        while len(buf) < want:
            chunk = await asyncio.wait_for(reader.read(min(4096, want - len(buf))), timeout=timeout)
            if not chunk:
                break
            buf.extend(chunk)
        return bytes(buf[:want])
    return bytes(buf)
