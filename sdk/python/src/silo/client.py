from __future__ import annotations

from typing import Self

import httpx

from ._http import HTTP, AsyncHTTP, list_query, segment, workload_path
from .errors import RetryPolicy
from .session import AsyncPortStream, AsyncSession, PortStream, Session
from .transport import TLSOptions
from .types import (
    CallOptions,
    CaptureSnapshotRequest,
    CreateSandboxRequest,
    DeleteSnapshotRequest,
    DestroySandboxRequest,
    ForkSandboxRequest,
    ListSandboxesRequest,
    ListSandboxesResponse,
    ListSnapshotsRequest,
    ListSnapshotsResponse,
    PauseSandboxRequest,
    RenewSandboxRequest,
    ResumeSandboxRequest,
    Sandbox,
    SetEgressRequest,
    Snapshot,
)

_SANDBOXES = "/v1/sandboxes"
_SNAPSHOTS = "/v1/snapshots"


class SiloClient:
    """Synchronous remote TCP client authenticated with an Ed25519 Capability token."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        retry_policy: RetryPolicy | None = None,
        timeout: float = 30.0,
        tls: TLSOptions | None = None,
        http_client: httpx.Client | None = None,
    ) -> None:
        self._http = HTTP(
            timeout,
            base=base_url,
            token=token,
            tls=tls,
            policy=retry_policy,
            client=http_client,
        )

    def close(self) -> None:
        self._http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def healthz(self, options: CallOptions | None = None) -> None:
        return self._http.call("GET", "/healthz", None, options)

    def create_sandbox(
        self,
        req: CreateSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        """Create a sandbox from a ready image digest, remote OCI reference (IfNotPresent), or snapshot."""
        return self._http.call("POST", _SANDBOXES, Sandbox, options, body=req)

    def fork_sandbox(
        self,
        req: ForkSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return self._http.call("POST", _SANDBOXES + "/fork", Sandbox, options, body=req)

    def get_sandbox(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return self._http.call(
            "GET", f"{_SANDBOXES}/{segment(sandbox_id)}", Sandbox, options
        )

    def list_sandboxes(
        self,
        req: ListSandboxesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSandboxesResponse:
        return self._http.call(
            "GET", _SANDBOXES, ListSandboxesResponse, options, query=list_query(req)
        )

    def renew_sandbox(
        self,
        req: RenewSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/renew",
            Sandbox,
            options,
            body=req,
        )

    def set_egress(
        self,
        req: SetEgressRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/egress",
            Sandbox,
            options,
            body=req,
        )

    def capture_snapshot(
        self,
        req: CaptureSnapshotRequest,
        options: CallOptions | None = None,
    ) -> Snapshot:
        return self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/capture",
            Snapshot,
            options,
            body=req,
        )

    def pause_sandbox(
        self,
        req: PauseSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/pause",
            Sandbox,
            options,
            body=req,
        )

    def resume_sandbox(
        self,
        req: ResumeSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/resume",
            Sandbox,
            options,
            body=req,
        )

    def destroy_sandbox(
        self,
        req: DestroySandboxRequest,
        options: CallOptions | None = None,
    ) -> None:
        return self._http.call(
            "DELETE",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}",
            None,
            options,
            query={"expected_revision": req.expected_revision}
            if req.expected_revision
            else {},
        )

    def get_snapshot(
        self,
        snapshot_id: str,
        options: CallOptions | None = None,
    ) -> Snapshot:
        return self._http.call(
            "GET", f"{_SNAPSHOTS}/{segment(snapshot_id)}", Snapshot, options
        )

    def list_snapshots(
        self,
        req: ListSnapshotsRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSnapshotsResponse:
        return self._http.call(
            "GET", _SNAPSHOTS, ListSnapshotsResponse, options, query=list_query(req)
        )

    def delete_snapshot(
        self,
        req: DeleteSnapshotRequest,
        options: CallOptions | None = None,
    ) -> None:
        return self._http.call(
            "DELETE", f"{_SNAPSHOTS}/{segment(req.snapshot_id)}", None, options
        )

    def open_session(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> Session:
        return Session(
            self._http.upgrade(f"{_SANDBOXES}/{segment(sandbox_id)}/session", options)
        )

    def open_port(
        self,
        sandbox_id: str,
        port: int,
        options: CallOptions | None = None,
    ) -> PortStream:
        """Open a raw TCP stream to loopback port inside sandbox_id.

        Raises WorkloadPortRefusedError when the server responds 101 with
        X-Silo-Port-Status: refused.
        """
        return PortStream(self._http.upgrade(workload_path(sandbox_id, port), options))


class AsyncSiloClient:
    """Asynchronous remote TCP client authenticated with an Ed25519 Capability token."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        retry_policy: RetryPolicy | None = None,
        timeout: float = 30.0,
        tls: TLSOptions | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._http = AsyncHTTP(
            timeout,
            base=base_url,
            token=token,
            tls=tls,
            policy=retry_policy,
            client=http_client,
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def healthz(self, options: CallOptions | None = None) -> None:
        return await self._http.call("GET", "/healthz", None, options)

    async def create_sandbox(
        self,
        req: CreateSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call("POST", _SANDBOXES, Sandbox, options, body=req)

    async def fork_sandbox(
        self,
        req: ForkSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call(
            "POST", _SANDBOXES + "/fork", Sandbox, options, body=req
        )

    async def get_sandbox(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call(
            "GET", f"{_SANDBOXES}/{segment(sandbox_id)}", Sandbox, options
        )

    async def list_sandboxes(
        self,
        req: ListSandboxesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSandboxesResponse:
        return await self._http.call(
            "GET", _SANDBOXES, ListSandboxesResponse, options, query=list_query(req)
        )

    async def renew_sandbox(
        self,
        req: RenewSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/renew",
            Sandbox,
            options,
            body=req,
        )

    async def set_egress(
        self,
        req: SetEgressRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/egress",
            Sandbox,
            options,
            body=req,
        )

    async def capture_snapshot(
        self,
        req: CaptureSnapshotRequest,
        options: CallOptions | None = None,
    ) -> Snapshot:
        return await self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/capture",
            Snapshot,
            options,
            body=req,
        )

    async def pause_sandbox(
        self,
        req: PauseSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/pause",
            Sandbox,
            options,
            body=req,
        )

    async def resume_sandbox(
        self,
        req: ResumeSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        return await self._http.call(
            "POST",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}/resume",
            Sandbox,
            options,
            body=req,
        )

    async def destroy_sandbox(
        self,
        req: DestroySandboxRequest,
        options: CallOptions | None = None,
    ) -> None:
        return await self._http.call(
            "DELETE",
            f"{_SANDBOXES}/{segment(req.sandbox_id)}",
            None,
            options,
            query={"expected_revision": req.expected_revision}
            if req.expected_revision
            else {},
        )

    async def get_snapshot(
        self,
        snapshot_id: str,
        options: CallOptions | None = None,
    ) -> Snapshot:
        return await self._http.call(
            "GET", f"{_SNAPSHOTS}/{segment(snapshot_id)}", Snapshot, options
        )

    async def list_snapshots(
        self,
        req: ListSnapshotsRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSnapshotsResponse:
        return await self._http.call(
            "GET", _SNAPSHOTS, ListSnapshotsResponse, options, query=list_query(req)
        )

    async def delete_snapshot(
        self,
        req: DeleteSnapshotRequest,
        options: CallOptions | None = None,
    ) -> None:
        return await self._http.call(
            "DELETE", f"{_SNAPSHOTS}/{segment(req.snapshot_id)}", None, options
        )

    async def open_session(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> AsyncSession:
        return AsyncSession(
            await self._http.upgrade(
                f"{_SANDBOXES}/{segment(sandbox_id)}/session", options
            )
        )

    async def open_port(
        self,
        sandbox_id: str,
        port: int,
        options: CallOptions | None = None,
    ) -> AsyncPortStream:
        """Open a raw TCP stream to loopback port inside sandbox_id.

        Raises WorkloadPortRefusedError when the server responds 101 with
        X-Silo-Port-Status: refused.
        """
        return AsyncPortStream(
            await self._http.upgrade(workload_path(sandbox_id, port), options)
        )
