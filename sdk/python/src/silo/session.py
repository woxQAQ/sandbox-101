from __future__ import annotations

from collections.abc import AsyncIterator, Iterable, Iterator
from typing import BinaryIO

from .types import (
    CancelRequest,
    ExecRequest,
    ExecResult,
    FileEntry,
    FSPathRequest,
    FSReadRequest,
    FSRenameRequest,
    FSRmRequest,
    FSWriteRequest,
    PTYOpenRequest,
    PTYResizeRequest,
    SessionCreateRequest,
    SessionRemoveRequest,
    WorkloadInfoResponse,
)


class PTYStream:
    """Synchronous interactive PTY stream multiplexed inside Session."""

    @property
    def process_id(self) -> str:
        raise NotImplementedError("unimplemented")

    def read(self, size: int = 65536) -> bytes:
        raise NotImplementedError("unimplemented")

    def write(self, data: bytes | str) -> None:
        raise NotImplementedError("unimplemented")

    def resize(self, cols: int, rows: int) -> None:
        raise NotImplementedError("unimplemented")

    def wait(self, timeout: float | None = None) -> int:
        raise NotImplementedError("unimplemented")

    def close(self) -> None:
        raise NotImplementedError("unimplemented")

    def __iter__(self) -> Iterator[bytes]:
        raise NotImplementedError("unimplemented")

    def __enter__(self) -> PTYStream:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class PortStream:
    """Synchronous raw bidirectional TCP stream returned by SiloClient.open_port."""

    def read(self, size: int = 65536) -> bytes:
        raise NotImplementedError("unimplemented")

    def write(self, data: bytes) -> None:
        raise NotImplementedError("unimplemented")

    def close_write(self) -> None:
        raise NotImplementedError("unimplemented")

    def close(self) -> None:
        raise NotImplementedError("unimplemented")

    def __enter__(self) -> PortStream:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class Session:
    """Synchronous multiplexed protocol.Frame client over an OpenSession stream."""

    def info(self) -> WorkloadInfoResponse:
        raise NotImplementedError("unimplemented")

    def exec(self, req: ExecRequest) -> ExecResult:
        raise NotImplementedError("unimplemented")

    def open_pty(self, req: PTYOpenRequest) -> PTYStream:
        raise NotImplementedError("unimplemented")

    def resize_pty(self, req: PTYResizeRequest) -> None:
        raise NotImplementedError("unimplemented")

    def create_shell_session(self, req: SessionCreateRequest | None = None) -> str:
        raise NotImplementedError("unimplemented")

    def remove_shell_session(self, req: SessionRemoveRequest) -> None:
        raise NotImplementedError("unimplemented")

    def fs_read(self, req: FSReadRequest) -> bytes:
        raise NotImplementedError("unimplemented")

    def fs_write(self, req: FSWriteRequest, data: bytes | BinaryIO | Iterable[bytes]) -> None:
        raise NotImplementedError("unimplemented")

    def fs_stat(self, req: FSPathRequest) -> FileEntry:
        raise NotImplementedError("unimplemented")

    def fs_list(self, req: FSPathRequest) -> list[FileEntry]:
        raise NotImplementedError("unimplemented")

    def fs_mkdir(self, req: FSPathRequest) -> None:
        raise NotImplementedError("unimplemented")

    def fs_rm(self, req: FSRmRequest) -> None:
        raise NotImplementedError("unimplemented")

    def fs_rename(self, req: FSRenameRequest) -> None:
        raise NotImplementedError("unimplemented")

    def cancel(self, req: CancelRequest) -> None:
        raise NotImplementedError("unimplemented")

    def close(self) -> None:
        raise NotImplementedError("unimplemented")

    def __enter__(self) -> Session:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class AsyncPTYStream:
    """Asynchronous interactive PTY stream multiplexed inside AsyncSession."""

    @property
    def process_id(self) -> str:
        raise NotImplementedError("unimplemented")

    async def read(self, size: int = 65536) -> bytes:
        raise NotImplementedError("unimplemented")

    async def write(self, data: bytes | str) -> None:
        raise NotImplementedError("unimplemented")

    async def resize(self, cols: int, rows: int) -> None:
        raise NotImplementedError("unimplemented")

    async def wait(self, timeout: float | None = None) -> int:
        raise NotImplementedError("unimplemented")

    async def close(self) -> None:
        raise NotImplementedError("unimplemented")

    def __aiter__(self) -> AsyncIterator[bytes]:
        raise NotImplementedError("unimplemented")

    async def __aenter__(self) -> AsyncPTYStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class AsyncPortStream:
    """Asynchronous raw bidirectional TCP stream returned by AsyncSiloClient.open_port."""

    async def read(self, size: int = 65536) -> bytes:
        raise NotImplementedError("unimplemented")

    async def write(self, data: bytes) -> None:
        raise NotImplementedError("unimplemented")

    async def close_write(self) -> None:
        raise NotImplementedError("unimplemented")

    async def close(self) -> None:
        raise NotImplementedError("unimplemented")

    async def __aenter__(self) -> AsyncPortStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class AsyncSession:
    """Asynchronous multiplexed protocol.Frame client over an OpenSession stream."""

    async def info(self) -> WorkloadInfoResponse:
        raise NotImplementedError("unimplemented")

    async def exec(self, req: ExecRequest) -> ExecResult:
        raise NotImplementedError("unimplemented")

    async def open_pty(self, req: PTYOpenRequest) -> AsyncPTYStream:
        raise NotImplementedError("unimplemented")

    async def resize_pty(self, req: PTYResizeRequest) -> None:
        raise NotImplementedError("unimplemented")

    async def create_shell_session(self, req: SessionCreateRequest | None = None) -> str:
        raise NotImplementedError("unimplemented")

    async def remove_shell_session(self, req: SessionRemoveRequest) -> None:
        raise NotImplementedError("unimplemented")

    async def fs_read(self, req: FSReadRequest) -> bytes:
        raise NotImplementedError("unimplemented")

    async def fs_write(
        self,
        req: FSWriteRequest,
        data: bytes | Iterable[bytes] | AsyncIterator[bytes],
    ) -> None:
        raise NotImplementedError("unimplemented")

    async def fs_stat(self, req: FSPathRequest) -> FileEntry:
        raise NotImplementedError("unimplemented")

    async def fs_list(self, req: FSPathRequest) -> list[FileEntry]:
        raise NotImplementedError("unimplemented")

    async def fs_mkdir(self, req: FSPathRequest) -> None:
        raise NotImplementedError("unimplemented")

    async def fs_rm(self, req: FSRmRequest) -> None:
        raise NotImplementedError("unimplemented")

    async def fs_rename(self, req: FSRenameRequest) -> None:
        raise NotImplementedError("unimplemented")

    async def cancel(self, req: CancelRequest) -> None:
        raise NotImplementedError("unimplemented")

    async def close(self) -> None:
        raise NotImplementedError("unimplemented")

    async def __aenter__(self) -> AsyncSession:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()
