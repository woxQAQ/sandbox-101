from __future__ import annotations

import asyncio
import base64
import json
import os
import time
from dataclasses import fields, is_dataclass
from enum import StrEnum
from functools import cache
from typing import Any, Generic, TypeVar, get_args, get_origin, get_type_hints
from urllib.parse import quote

import httpx

from .errors import RetryPolicy, SiloAPIError, SiloTransportError
from .transport import (
    HEADER_IDEMPOTENCY_KEY,
    HEADER_REQUEST_ID,
    TLSOptions,
    _append,
    _context,
    _exchange,
    _json,
    _remaining,
    _url,
    async_open_upgrade,
    open_upgrade,
)
from .types import (
    CallOptions,
    ListImagesRequest,
    ListSandboxesRequest,
    ListSnapshotsRequest,
)


def segment(value: str) -> str:
    if value in ("", ".", ".."):
        raise ValueError("invalid resource path")
    return quote(value, safe=":")


def workload_path(sandbox_id: str, port: int) -> str:
    if type(port) is not int or not 1 <= port <= 65535:
        raise ValueError("invalid workload port")
    return f"/v1/sandboxes/{segment(sandbox_id)}/ports/{port}"


def list_query(
    req: ListSandboxesRequest | ListSnapshotsRequest | ListImagesRequest | None,
) -> dict:
    if req is None:
        return {}
    query: dict[str, Any] = {"state": req.states}
    if req.limit:
        query["limit"] = req.limit
    if req.cursor:
        query["cursor"] = req.cursor
    if isinstance(req, ListSnapshotsRequest) and req.source_sandbox_id:
        query["source_sandbox_id"] = req.source_sandbox_id
    if isinstance(req, ListSandboxesRequest):
        if any(not key or "=" in key for key in req.labels):
            raise ValueError("invalid label filter")
        query["label"] = [f"{k}={v}" for k, v in sorted(req.labels.items())]
    return query


def _encode(value: Any) -> Any:
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    return {
        f.name: item
        for f in fields(value)
        if (item := getattr(value, f.name)) is not None
        and item != f.default
        and (item != {} or f.name not in ("labels", "env"))
    }


@cache
def _schema(model: type) -> dict:
    return get_type_hints(model)


def _decode(model: type, data: Any) -> Any:
    if get_origin(model) is list:
        if data is None:
            return []  # Go nil slices encode as null.
        if not isinstance(data, list):
            raise ValueError
        (item,) = get_args(model)
        return [_decode(item, value) for value in data]
    if get_origin(model) is dict:
        if not isinstance(data, dict) or not all(
            isinstance(v, str) for v in data.values()
        ):
            raise ValueError
        return data
    if is_dataclass(model):
        if not isinstance(data, dict):
            raise ValueError
        return model(
            **{
                key: _decode(kind, data[key])
                for key, kind in _schema(model).items()
                if key in data
            }
        )
    if model is bytes:
        return base64.b64decode(data, validate=True)
    if issubclass(model, StrEnum):
        return model(data)
    if type(data) is not model:
        raise ValueError
    return data


class _Call:
    def __init__(
        self,
        endpoint: _Endpoint,
        method: str,
        path: str,
        options: CallOptions | None,
        body: Any = None,
        query: dict | None = None,
    ):
        opts = options or CallOptions()
        self.policy = endpoint.policy
        self.deadline = time.monotonic() + (
            endpoint.timeout if opts.timeout is None else opts.timeout
        )
        self.method = method
        self.url = endpoint.base + path
        self.query = httpx.QueryParams(query)
        self.headers = {}
        if len(opts.idempotency_key) > 256:
            raise ValueError("invalid idempotency key")
        for name, value in (
            (HEADER_IDEMPOTENCY_KEY, opts.idempotency_key),
            (HEADER_REQUEST_ID, opts.request_id),
        ):
            if not value.isascii() or not value.isprintable() or value.strip() != value:
                raise ValueError("invalid request headers")
            if value:
                self.headers[name] = value
        if endpoint.token and path != "/healthz" and method != "UPGRADE":
            self.headers["Authorization"] = "Bearer " + endpoint.token
        self.content = None
        if body is not None:
            self.content = json.dumps(
                body, default=_encode, separators=(",", ":"), allow_nan=False
            ).encode()
            self.headers["Content-Type"] = "application/json"
        self.sni = endpoint.tls and endpoint.tls.server_hostname
        self.attempt = 0

    def request(self) -> httpx.Request:
        extensions = {"timeout": httpx.Timeout(_remaining(self.deadline)).as_dict()}
        if self.sni:
            extensions["sni_hostname"] = self.sni
        return httpx.Request(
            self.method,
            self.url,
            params=self.query,
            headers=self.headers,
            content=self.content,
            extensions=extensions,
        )

    def backoff(self, err: SiloAPIError) -> float:
        if not self.policy.can_retry(
            err,
            self.attempt,
            is_read_only=self.method == "GET",
            has_idempotency_key=HEADER_IDEMPOTENCY_KEY in self.headers,
        ):
            raise err
        delay = self.policy.delay_seconds(err, self.attempt)
        if time.monotonic() + delay >= self.deadline:
            raise SiloTransportError("retry exceeds request timeout") from None
        self.attempt += 1
        return delay


_Transport = TypeVar("_Transport", httpx.HTTPTransport, httpx.AsyncHTTPTransport)


class _Endpoint(Generic[_Transport]):
    transport_type: type[_Transport]

    def __init__(
        self,
        timeout: float,
        *,
        base: str = "",
        token: str = "",
        tls: TLSOptions | None = None,
        policy: RetryPolicy | None = None,
        uds: str | None = None,
        client: httpx.Client | httpx.AsyncClient | None = None,
    ):
        if uds is not None:
            if not os.path.isabs(uds) or "\x00" in uds:
                raise ValueError("expected absolute admin socket path")
            self.base = "http://localhost"
        else:
            self.base = str(_url(base, token, tls)).rstrip("/")
        self.token = token
        self.tls = tls
        self.policy = policy or RetryPolicy()
        self.timeout = timeout
        # Only borrow a custom control transport. Client-level mounts, proxies,
        # cookies, auth and redirect policies must never reroute a Capability.
        supplied = getattr(client, "_transport", None)
        if (
            supplied is None
            or uds is not None
            or isinstance(supplied, (httpx.HTTPTransport, httpx.AsyncHTTPTransport))
        ):
            self.owned = True
            with _exchange():
                self.transport = self.transport_type(
                    uds=uds,
                    trust_env=False,
                    verify=_context(tls) if self.base.startswith("https:") else True,
                    limits=httpx.Limits(max_keepalive_connections=0),
                )
        else:
            self.owned = False
            self.transport = supplied


def _needs_body(status: int, model: type | None) -> bool:
    if status < 200 or 300 <= status < 400:
        raise SiloTransportError("unexpected Silo HTTP status")
    return status >= 400 or model is not None


class HTTP(_Endpoint[httpx.HTTPTransport]):
    transport_type = httpx.HTTPTransport

    def close(self) -> None:
        if self.owned:
            self.transport.close()

    def call(self, method, path, model, options, *, body=None, query=None):
        call = _Call(self, method, path, options, body, query)
        with _exchange():
            while True:
                try:
                    response = self.transport.handle_request(call.request())
                    try:
                        if not _needs_body(response.status_code, model):
                            return None
                        data = bytearray()
                        if not isinstance(response.stream, httpx.SyncByteStream):
                            raise SiloTransportError(
                                "expected a synchronous HTTP stream"
                            )
                        for chunk in response.stream:
                            _remaining(call.deadline)
                            _append(data, chunk)
                        return _decode(model, _json(response.status_code, data))
                    finally:
                        response.close()
                except SiloAPIError as err:
                    time.sleep(call.backoff(err))

    def upgrade(self, path, options):
        call = _Call(self, "UPGRADE", path, options)
        while True:
            try:
                return open_upgrade(
                    call.url,
                    self.token,
                    headers=call.headers,
                    tls=self.tls,
                    timeout=_remaining(call.deadline),
                )
            except SiloAPIError as err:
                time.sleep(call.backoff(err))


class AsyncHTTP(_Endpoint[httpx.AsyncHTTPTransport]):
    transport_type = httpx.AsyncHTTPTransport

    async def aclose(self) -> None:
        if self.owned:
            await self.transport.aclose()

    async def call(self, method, path, model, options, *, body=None, query=None):
        call = _Call(self, method, path, options, body, query)
        with _exchange():
            async with asyncio.timeout(_remaining(call.deadline)):
                while True:
                    try:
                        response = await self.transport.handle_async_request(
                            call.request()
                        )
                        try:
                            if not _needs_body(response.status_code, model):
                                return None
                            data = bytearray()
                            if not isinstance(response.stream, httpx.AsyncByteStream):
                                raise SiloTransportError(
                                    "expected an asynchronous HTTP stream"
                                )
                            async for chunk in response.stream:
                                _append(data, chunk)
                            return _decode(model, _json(response.status_code, data))
                        finally:
                            await response.aclose()
                    except SiloAPIError as err:
                        await asyncio.sleep(call.backoff(err))

    async def upgrade(self, path, options):
        call = _Call(self, "UPGRADE", path, options)
        while True:
            try:
                return await async_open_upgrade(
                    call.url,
                    self.token,
                    headers=call.headers,
                    tls=self.tls,
                    timeout=_remaining(call.deadline),
                )
            except SiloAPIError as err:
                await asyncio.sleep(call.backoff(err))
