from __future__ import annotations

import httpx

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
        raise NotImplementedError("unimplemented")

    def close(self) -> None:
        raise NotImplementedError("unimplemented")

    def __enter__(self) -> SiloClient:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def healthz(self, options: CallOptions | None = None) -> None:
        raise NotImplementedError("unimplemented")

    def create_sandbox(
        self,
        req: CreateSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def fork_sandbox(
        self,
        req: ForkSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def get_sandbox(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def list_sandboxes(
        self,
        req: ListSandboxesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSandboxesResponse:
        raise NotImplementedError("unimplemented")

    def renew_sandbox(
        self,
        req: RenewSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def set_egress(
        self,
        req: SetEgressRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def capture_snapshot(
        self,
        req: CaptureSnapshotRequest,
        options: CallOptions | None = None,
    ) -> Snapshot:
        raise NotImplementedError("unimplemented")

    def pause_sandbox(
        self,
        req: PauseSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def resume_sandbox(
        self,
        req: ResumeSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    def destroy_sandbox(
        self,
        req: DestroySandboxRequest,
        options: CallOptions | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")

    def get_snapshot(
        self,
        snapshot_id: str,
        options: CallOptions | None = None,
    ) -> Snapshot:
        raise NotImplementedError("unimplemented")

    def list_snapshots(
        self,
        req: ListSnapshotsRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSnapshotsResponse:
        raise NotImplementedError("unimplemented")

    def delete_snapshot(
        self,
        req: DeleteSnapshotRequest,
        options: CallOptions | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")

    def open_session(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> Session:
        raise NotImplementedError("unimplemented")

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
        raise NotImplementedError("unimplemented")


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
        raise NotImplementedError("unimplemented")

    async def aclose(self) -> None:
        raise NotImplementedError("unimplemented")

    async def __aenter__(self) -> AsyncSiloClient:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

    async def healthz(self, options: CallOptions | None = None) -> None:
        raise NotImplementedError("unimplemented")

    async def create_sandbox(
        self,
        req: CreateSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def fork_sandbox(
        self,
        req: ForkSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def get_sandbox(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def list_sandboxes(
        self,
        req: ListSandboxesRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSandboxesResponse:
        raise NotImplementedError("unimplemented")

    async def renew_sandbox(
        self,
        req: RenewSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def set_egress(
        self,
        req: SetEgressRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def capture_snapshot(
        self,
        req: CaptureSnapshotRequest,
        options: CallOptions | None = None,
    ) -> Snapshot:
        raise NotImplementedError("unimplemented")

    async def pause_sandbox(
        self,
        req: PauseSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def resume_sandbox(
        self,
        req: ResumeSandboxRequest,
        options: CallOptions | None = None,
    ) -> Sandbox:
        raise NotImplementedError("unimplemented")

    async def destroy_sandbox(
        self,
        req: DestroySandboxRequest,
        options: CallOptions | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")

    async def get_snapshot(
        self,
        snapshot_id: str,
        options: CallOptions | None = None,
    ) -> Snapshot:
        raise NotImplementedError("unimplemented")

    async def list_snapshots(
        self,
        req: ListSnapshotsRequest | None = None,
        options: CallOptions | None = None,
    ) -> ListSnapshotsResponse:
        raise NotImplementedError("unimplemented")

    async def delete_snapshot(
        self,
        req: DeleteSnapshotRequest,
        options: CallOptions | None = None,
    ) -> None:
        raise NotImplementedError("unimplemented")

    async def open_session(
        self,
        sandbox_id: str,
        options: CallOptions | None = None,
    ) -> AsyncSession:
        raise NotImplementedError("unimplemented")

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
        raise NotImplementedError("unimplemented")
