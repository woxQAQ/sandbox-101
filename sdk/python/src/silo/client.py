from __future__ import annotations

import asyncio
import ssl
import time
from typing import Any
from urllib.parse import quote

import httpx

from .connection import (
    AsyncPortForwardStream,
    AsyncSandboxConnection,
    PortForwardStream,
    SandboxConnection,
    negotiate_port_forward_async,
    negotiate_port_forward_sync,
)
from .errors import RetryPolicy, SiloAPIError
from .transport import build_api_error, open_upgrade_async, open_upgrade_sync
from .types import (
    Checkpoint,
    ClaimCheckpointRequest,
    ClaimSandboxRequest,
    ConfigureSandboxRequest,
    CreateTemplateRequest,
    CredentialInput,
    CredentialsVersion,
    ForkDelivery,
    ForkRequest,
    PreviewLink,
    Sandbox,
    SandboxDelivery,
    Template,
    Tenant,
)


def _headers(token: str, tenant: str | None, idempotency_key: str | None) -> dict[str, str]:
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    if tenant:
        headers["X-Tenant-ID"] = tenant
    if idempotency_key:
        headers["Idempotency-Key"] = idempotency_key
    return headers


def _check_response(resp: httpx.Response) -> Any:
    if resp.status_code < 200 or resp.status_code >= 300:
        raise build_api_error(resp.status_code, dict(resp.headers), resp.content)
    if resp.status_code == 204 or not resp.content:
        return None
    return resp.json()


class SiloClient:
    """Synchronous Silo control-plane HTTP and sandbox-v1 client."""

    def __init__(
        self,
        endpoint: str,
        token: str,
        *,
        tenant: str | None = None,
        timeout: float = 30.0,
        retry_policy: RetryPolicy | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.token = token
        self.tenant = tenant
        self.timeout = timeout
        self.retry_policy = retry_policy
        self._ssl_context = ssl_context
        self._http = httpx.Client(
            base_url=self.endpoint,
            timeout=timeout,
            follow_redirects=False,
            verify=ssl_context if ssl_context is not None else True,
        )

    def __enter__(self) -> SiloClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def _request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        idempotency_key: str | None = None,
        token: str | None = None,
    ) -> Any:
        attempts = self.retry_policy.max_attempts if self.retry_policy else 1
        use_token = token or self.token
        for attempt in range(1, attempts + 1):
            resp = self._http.request(
                method,
                path,
                json=body if body is not None else None,
                headers=_headers(use_token, self.tenant, idempotency_key),
            )
            try:
                return _check_response(resp)
            except SiloAPIError as err:
                if (
                    self.retry_policy is not None
                    and attempt < attempts
                    and self.retry_policy.can_retry(err, method=method, idempotency_key=idempotency_key)
                ):
                    time.sleep(self.retry_policy.delay_for(attempt, err.retry_after))
                    continue
                raise

    def claim(self, req: ClaimSandboxRequest, *, idempotency_key: str | None = None) -> SandboxDelivery:
        return SandboxDelivery.from_dict(self._request("POST", "/v1/claim", body=req.to_dict(), idempotency_key=idempotency_key))

    def claim_checkpoint(
        self,
        checkpoint_id: str,
        req: ClaimCheckpointRequest | None = None,
        *,
        idempotency_key: str | None = None,
    ) -> SandboxDelivery:
        body = req.to_dict() if req is not None else {}
        return SandboxDelivery.from_dict(
            self._request("POST", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}/claim", body=body, idempotency_key=idempotency_key)
        )

    def list(self) -> list[Sandbox]:
        return [Sandbox.from_dict(s) for s in self._request("GET", "/v1/sandboxes") or []]

    def get(self, sandbox_id: str, *, token: str | None = None) -> Sandbox:
        return Sandbox.from_dict(self._request("GET", f"/v1/sandboxes/{quote(sandbox_id, safe='')}", token=token))

    def configure(self, sandbox_id: str, req: ConfigureSandboxRequest, *, idempotency_key: str | None = None) -> Sandbox:
        return Sandbox.from_dict(
            self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/configure", body=req.to_dict(), idempotency_key=idempotency_key)
        )

    def renew(self, sandbox_id: str, *, ttl_seconds: int = 0, idempotency_key: str | None = None, token: str | None = None) -> Sandbox:
        body = {"ttl_seconds": ttl_seconds} if ttl_seconds else {}
        return Sandbox.from_dict(
            self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/renew", body=body, idempotency_key=idempotency_key, token=token)
        )

    def pause(self, sandbox_id: str, *, idempotency_key: str | None = None) -> Sandbox:
        return Sandbox.from_dict(self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/pause", idempotency_key=idempotency_key))

    def resume(self, sandbox_id: str, *, idempotency_key: str | None = None) -> Sandbox:
        return Sandbox.from_dict(self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/resume", idempotency_key=idempotency_key))

    def release(self, sandbox_id: str, *, idempotency_key: str | None = None, token: str | None = None) -> Sandbox:
        return Sandbox.from_dict(
            self._request("DELETE", f"/v1/sandboxes/{quote(sandbox_id, safe='')}", idempotency_key=idempotency_key, token=token)
        )

    def checkpoint(self, sandbox_id: str, *, ttl_seconds: int = 0, idempotency_key: str | None = None) -> Checkpoint:
        body = {"ttl_seconds": ttl_seconds} if ttl_seconds else {}
        return Checkpoint.from_dict(
            self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/checkpoint", body=body, idempotency_key=idempotency_key)
        )

    def fork(self, sandbox_id: str, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        body = req.to_dict() if req is not None else {}
        return ForkDelivery.from_dict(
            self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/fork", body=body, idempotency_key=idempotency_key)
        )

    def create_template(self, req: CreateTemplateRequest, *, idempotency_key: str | None = None) -> Template:
        return Template.from_dict(self._request("POST", "/v1/templates", body=req.to_dict(), idempotency_key=idempotency_key))

    def templates(self) -> list[Template]:
        return [Template.from_dict(t) for t in self._request("GET", "/v1/templates") or []]

    def get_template(self, template_id: str) -> Template:
        return Template.from_dict(self._request("GET", f"/v1/templates/{quote(template_id, safe='')}"))

    def delete_template(self, template_id: str, *, idempotency_key: str | None = None) -> None:
        self._request("DELETE", f"/v1/templates/{quote(template_id, safe='')}", idempotency_key=idempotency_key)

    def fork_template(self, template_id: str, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        body = req.to_dict() if req is not None else {}
        return ForkDelivery.from_dict(
            self._request("POST", f"/v1/templates/{quote(template_id, safe='')}/fork", body=body, idempotency_key=idempotency_key)
        )

    def checkpoints(self) -> list[Checkpoint]:
        return [Checkpoint.from_dict(c) for c in self._request("GET", "/v1/checkpoints") or []]

    def get_checkpoint(self, checkpoint_id: str) -> Checkpoint:
        return Checkpoint.from_dict(self._request("GET", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}"))

    def delete_checkpoint(self, checkpoint_id: str, *, idempotency_key: str | None = None) -> None:
        self._request("DELETE", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}", idempotency_key=idempotency_key)

    def fork_checkpoint(self, checkpoint_id: str, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        body = req.to_dict() if req is not None else {}
        return ForkDelivery.from_dict(
            self._request("POST", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}/fork", body=body, idempotency_key=idempotency_key)
        )

    def create_credentials(self, credentials: dict[str, CredentialInput]) -> CredentialsVersion:
        body = {"credentials": {k: v.to_dict() for k, v in credentials.items()}}
        return CredentialsVersion.from_dict(self._request("POST", "/v1/credentials", body=body))

    def preview(self, sandbox_id: str, *, port: int, ttl_seconds: int = 300, token: str | None = None) -> PreviewLink:
        return PreviewLink.from_dict(
            self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/preview?port={port}&ttl_seconds={ttl_seconds}", token=token)
        )

    def put_tenant(self, tenant: Tenant) -> Tenant:
        return Tenant.from_dict(self._request("POST", "/v1/tenants", body=tenant.to_dict()))

    def status(self) -> dict[str, Any]:
        return dict(self._request("GET", "/v1/status") or {})

    def drain(self) -> dict[str, Any]:
        return dict(self._request("POST", "/v1/node/drain") or {})

    def connect(self, sandbox_id: str, *, token: str | None = None, max_queue: int = 256) -> SandboxConnection:
        sock, head = open_upgrade_sync(
            self.endpoint,
            sandbox_id,
            token or self.token,
            tenant=self.tenant if token is None else None,
            timeout=self.timeout,
            ssl_context=self._ssl_context,
        )
        return SandboxConnection(sock, head, max_queue=max_queue)

    def port_forward(self, sandbox_id: str, port: int, *, token: str | None = None) -> PortForwardStream:
        sock, head = open_upgrade_sync(
            self.endpoint,
            sandbox_id,
            token or self.token,
            tenant=self.tenant if token is None else None,
            timeout=self.timeout,
            ssl_context=self._ssl_context,
        )
        return negotiate_port_forward_sync(sock, head, port)

    def sandbox(self, sandbox_id: str, *, token: str | None = None, auto_release: bool = False) -> SandboxHandle:
        return SandboxHandle(self, sandbox_id, token=token, auto_release=auto_release)


class SandboxHandle:
    """High-level handle bound to one sandbox ID and optional sandbox capability token."""

    def __init__(self, client: SiloClient, sandbox_id: str, *, token: str | None = None, auto_release: bool = False) -> None:
        self._client = client
        self.id = sandbox_id
        self.token = token
        self.auto_release = auto_release

    def __enter__(self) -> SandboxHandle:
        return self

    def __exit__(self, *_: object) -> None:
        if self.auto_release:
            self.release()

    def connect(self, *, max_queue: int = 256) -> SandboxConnection:
        return self._client.connect(self.id, token=self.token, max_queue=max_queue)

    def port_forward(self, port: int) -> PortForwardStream:
        return self._client.port_forward(self.id, port, token=self.token)

    def preview(self, *, port: int, ttl_seconds: int = 300) -> PreviewLink:
        return self._client.preview(self.id, port=port, ttl_seconds=ttl_seconds, token=self.token)

    def renew(self, *, ttl_seconds: int = 0, idempotency_key: str | None = None) -> Sandbox:
        return self._client.renew(self.id, ttl_seconds=ttl_seconds, idempotency_key=idempotency_key, token=self.token)

    def pause(self, *, idempotency_key: str | None = None) -> Sandbox:
        return self._client.pause(self.id, idempotency_key=idempotency_key)

    def resume(self, *, idempotency_key: str | None = None) -> Sandbox:
        return self._client.resume(self.id, idempotency_key=idempotency_key)

    def checkpoint(self, *, ttl_seconds: int = 0, idempotency_key: str | None = None) -> Checkpoint:
        return self._client.checkpoint(self.id, ttl_seconds=ttl_seconds, idempotency_key=idempotency_key)

    def fork(self, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        return self._client.fork(self.id, req, idempotency_key=idempotency_key)

    def release(self, *, idempotency_key: str | None = None) -> Sandbox:
        return self._client.release(self.id, idempotency_key=idempotency_key, token=self.token)


class AsyncSiloClient:
    """Asynchronous Silo control-plane HTTP and sandbox-v1 client."""

    def __init__(
        self,
        endpoint: str,
        token: str,
        *,
        tenant: str | None = None,
        timeout: float = 30.0,
        retry_policy: RetryPolicy | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        self.endpoint = endpoint.rstrip("/")
        self.token = token
        self.tenant = tenant
        self.timeout = timeout
        self.retry_policy = retry_policy
        self._ssl_context = ssl_context
        self._http = httpx.AsyncClient(
            base_url=self.endpoint,
            timeout=timeout,
            follow_redirects=False,
            verify=ssl_context if ssl_context is not None else True,
        )

    async def __aenter__(self) -> AsyncSiloClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def close(self) -> None:
        await self._http.aclose()

    async def _request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        idempotency_key: str | None = None,
        token: str | None = None,
    ) -> Any:
        attempts = self.retry_policy.max_attempts if self.retry_policy else 1
        use_token = token or self.token
        for attempt in range(1, attempts + 1):
            resp = await self._http.request(
                method,
                path,
                json=body if body is not None else None,
                headers=_headers(use_token, self.tenant, idempotency_key),
            )
            try:
                return _check_response(resp)
            except SiloAPIError as err:
                if (
                    self.retry_policy is not None
                    and attempt < attempts
                    and self.retry_policy.can_retry(err, method=method, idempotency_key=idempotency_key)
                ):
                    await asyncio.sleep(self.retry_policy.delay_for(attempt, err.retry_after))
                    continue
                raise

    async def claim(self, req: ClaimSandboxRequest, *, idempotency_key: str | None = None) -> SandboxDelivery:
        return SandboxDelivery.from_dict(await self._request("POST", "/v1/claim", body=req.to_dict(), idempotency_key=idempotency_key))

    async def claim_checkpoint(
        self,
        checkpoint_id: str,
        req: ClaimCheckpointRequest | None = None,
        *,
        idempotency_key: str | None = None,
    ) -> SandboxDelivery:
        body = req.to_dict() if req is not None else {}
        return SandboxDelivery.from_dict(
            await self._request("POST", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}/claim", body=body, idempotency_key=idempotency_key)
        )

    async def list(self) -> list[Sandbox]:
        return [Sandbox.from_dict(s) for s in await self._request("GET", "/v1/sandboxes") or []]

    async def get(self, sandbox_id: str, *, token: str | None = None) -> Sandbox:
        return Sandbox.from_dict(await self._request("GET", f"/v1/sandboxes/{quote(sandbox_id, safe='')}", token=token))

    async def configure(self, sandbox_id: str, req: ConfigureSandboxRequest, *, idempotency_key: str | None = None) -> Sandbox:
        return Sandbox.from_dict(
            await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/configure", body=req.to_dict(), idempotency_key=idempotency_key)
        )

    async def renew(self, sandbox_id: str, *, ttl_seconds: int = 0, idempotency_key: str | None = None, token: str | None = None) -> Sandbox:
        body = {"ttl_seconds": ttl_seconds} if ttl_seconds else {}
        return Sandbox.from_dict(
            await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/renew", body=body, idempotency_key=idempotency_key, token=token)
        )

    async def pause(self, sandbox_id: str, *, idempotency_key: str | None = None) -> Sandbox:
        return Sandbox.from_dict(await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/pause", idempotency_key=idempotency_key))

    async def resume(self, sandbox_id: str, *, idempotency_key: str | None = None) -> Sandbox:
        return Sandbox.from_dict(await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/resume", idempotency_key=idempotency_key))

    async def release(self, sandbox_id: str, *, idempotency_key: str | None = None, token: str | None = None) -> Sandbox:
        return Sandbox.from_dict(
            await self._request("DELETE", f"/v1/sandboxes/{quote(sandbox_id, safe='')}", idempotency_key=idempotency_key, token=token)
        )

    async def checkpoint(self, sandbox_id: str, *, ttl_seconds: int = 0, idempotency_key: str | None = None) -> Checkpoint:
        body = {"ttl_seconds": ttl_seconds} if ttl_seconds else {}
        return Checkpoint.from_dict(
            await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/checkpoint", body=body, idempotency_key=idempotency_key)
        )

    async def fork(self, sandbox_id: str, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        body = req.to_dict() if req is not None else {}
        return ForkDelivery.from_dict(
            await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/fork", body=body, idempotency_key=idempotency_key)
        )

    async def create_template(self, req: CreateTemplateRequest, *, idempotency_key: str | None = None) -> Template:
        return Template.from_dict(await self._request("POST", "/v1/templates", body=req.to_dict(), idempotency_key=idempotency_key))

    async def templates(self) -> list[Template]:
        return [Template.from_dict(t) for t in await self._request("GET", "/v1/templates") or []]

    async def get_template(self, template_id: str) -> Template:
        return Template.from_dict(await self._request("GET", f"/v1/templates/{quote(template_id, safe='')}"))

    async def delete_template(self, template_id: str, *, idempotency_key: str | None = None) -> None:
        await self._request("DELETE", f"/v1/templates/{quote(template_id, safe='')}", idempotency_key=idempotency_key)

    async def fork_template(self, template_id: str, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        body = req.to_dict() if req is not None else {}
        return ForkDelivery.from_dict(
            await self._request("POST", f"/v1/templates/{quote(template_id, safe='')}/fork", body=body, idempotency_key=idempotency_key)
        )

    async def checkpoints(self) -> list[Checkpoint]:
        return [Checkpoint.from_dict(c) for c in await self._request("GET", "/v1/checkpoints") or []]

    async def get_checkpoint(self, checkpoint_id: str) -> Checkpoint:
        return Checkpoint.from_dict(await self._request("GET", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}"))

    async def delete_checkpoint(self, checkpoint_id: str, *, idempotency_key: str | None = None) -> None:
        await self._request("DELETE", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}", idempotency_key=idempotency_key)

    async def fork_checkpoint(self, checkpoint_id: str, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        body = req.to_dict() if req is not None else {}
        return ForkDelivery.from_dict(
            await self._request("POST", f"/v1/checkpoints/{quote(checkpoint_id, safe='')}/fork", body=body, idempotency_key=idempotency_key)
        )

    async def create_credentials(self, credentials: dict[str, CredentialInput]) -> CredentialsVersion:
        body = {"credentials": {k: v.to_dict() for k, v in credentials.items()}}
        return CredentialsVersion.from_dict(await self._request("POST", "/v1/credentials", body=body))

    async def preview(self, sandbox_id: str, *, port: int, ttl_seconds: int = 300, token: str | None = None) -> PreviewLink:
        return PreviewLink.from_dict(
            await self._request("POST", f"/v1/sandboxes/{quote(sandbox_id, safe='')}/preview?port={port}&ttl_seconds={ttl_seconds}", token=token)
        )

    async def put_tenant(self, tenant: Tenant) -> Tenant:
        return Tenant.from_dict(await self._request("POST", "/v1/tenants", body=tenant.to_dict()))

    async def status(self) -> dict[str, Any]:
        return dict(await self._request("GET", "/v1/status") or {})

    async def drain(self) -> dict[str, Any]:
        return dict(await self._request("POST", "/v1/node/drain") or {})

    async def connect(self, sandbox_id: str, *, token: str | None = None, max_queue: int = 256) -> AsyncSandboxConnection:
        reader, writer, head = await open_upgrade_async(
            self.endpoint,
            sandbox_id,
            token or self.token,
            tenant=self.tenant if token is None else None,
            timeout=self.timeout,
            ssl_context=self._ssl_context,
        )
        return AsyncSandboxConnection(reader, writer, head, max_queue=max_queue)

    async def port_forward(self, sandbox_id: str, port: int, *, token: str | None = None) -> AsyncPortForwardStream:
        reader, writer, head = await open_upgrade_async(
            self.endpoint,
            sandbox_id,
            token or self.token,
            tenant=self.tenant if token is None else None,
            timeout=self.timeout,
            ssl_context=self._ssl_context,
        )
        return await negotiate_port_forward_async(reader, writer, head, port)

    def sandbox(self, sandbox_id: str, *, token: str | None = None, auto_release: bool = False) -> AsyncSandboxHandle:
        return AsyncSandboxHandle(self, sandbox_id, token=token, auto_release=auto_release)


class AsyncSandboxHandle:
    """Async high-level handle bound to one sandbox ID."""

    def __init__(self, client: AsyncSiloClient, sandbox_id: str, *, token: str | None = None, auto_release: bool = False) -> None:
        self._client = client
        self.id = sandbox_id
        self.token = token
        self.auto_release = auto_release

    async def __aenter__(self) -> AsyncSandboxHandle:
        return self

    async def __aexit__(self, *_: object) -> None:
        if self.auto_release:
            await self.release()

    async def connect(self, *, max_queue: int = 256) -> AsyncSandboxConnection:
        return await self._client.connect(self.id, token=self.token, max_queue=max_queue)

    async def port_forward(self, port: int) -> AsyncPortForwardStream:
        return await self._client.port_forward(self.id, port, token=self.token)

    async def preview(self, *, port: int, ttl_seconds: int = 300) -> PreviewLink:
        return await self._client.preview(self.id, port=port, ttl_seconds=ttl_seconds, token=self.token)

    async def renew(self, *, ttl_seconds: int = 0, idempotency_key: str | None = None) -> Sandbox:
        return await self._client.renew(self.id, ttl_seconds=ttl_seconds, idempotency_key=idempotency_key, token=self.token)

    async def pause(self, *, idempotency_key: str | None = None) -> Sandbox:
        return await self._client.pause(self.id, idempotency_key=idempotency_key)

    async def resume(self, *, idempotency_key: str | None = None) -> Sandbox:
        return await self._client.resume(self.id, idempotency_key=idempotency_key)

    async def checkpoint(self, *, ttl_seconds: int = 0, idempotency_key: str | None = None) -> Checkpoint:
        return await self._client.checkpoint(self.id, ttl_seconds=ttl_seconds, idempotency_key=idempotency_key)

    async def fork(self, req: ForkRequest | None = None, *, idempotency_key: str | None = None) -> ForkDelivery:
        return await self._client.fork(self.id, req, idempotency_key=idempotency_key)

    async def release(self, *, idempotency_key: str | None = None) -> Sandbox:
        return await self._client.release(self.id, idempotency_key=idempotency_key, token=self.token)
