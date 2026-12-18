from __future__ import annotations

import asyncio
import socket
import ssl
import threading
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from contextlib import suppress
from queue import SimpleQueue
from typing import BinaryIO, Self, cast

from . import _session as rpc
from ._session import Call, Method, Mux, Write, chunks
from .errors import SiloTransportError
from .transport import AsyncUpgradedStream, UpgradedStream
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
from .wire import MAX_CHUNK_BYTES


def _close_socket(sock: socket.socket) -> None:
    with suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    sock.close()


def _source(data: bytes | BinaryIO | Iterable[bytes]) -> Iterator[bytes]:
    if isinstance(data, bytes):
        yield data
    elif hasattr(data, "read"):
        reader = cast(BinaryIO, data)
        while (block := reader.read(MAX_CHUNK_BYTES)) != b"":
            yield block
    else:
        yield from data


async def _async_source(
    data: bytes | Iterable[bytes] | AsyncIterator[bytes],
) -> AsyncIterator[bytes]:
    if isinstance(data, bytes):
        yield data
    elif isinstance(data, AsyncIterator):
        async for block in data:
            yield block
    else:
        # A synchronous iterator may block on disk or another producer.
        source = _source(data)

        def advance() -> bytes | None:
            try:
                block = next(source)
            except StopIteration:
                return None
            if not isinstance(block, bytes):
                raise TypeError("expected a byte chunk")
            return block

        while (block := await asyncio.to_thread(advance)) is not None:
            yield block


def _timeout(req: ExecRequest) -> float | None:
    if 0 < req.timeout_ms <= (2**63 - 1) // 1_000_000:
        return req.timeout_ms / 1000
    return None


class _ExecTimeout(TimeoutError):
    """Local deadline expired before a guest exit status was available."""

    def __init__(self, call: Call) -> None:
        super().__init__("guest execution timed out")
        self.result = ExecResult(
            call.pid, 0, bytes(call.output), bytes(call.stderr), timed_out=True
        )


class PortStream:
    """Raw full-duplex stream, including bytes buffered during HTTP upgrade."""

    def __init__(self, stream: UpgradedStream) -> None:
        self._sock = stream.sock
        self._head = bytearray(stream.head)
        self._write_lock = threading.Lock()
        self._write_closed = False

    def read(self, size: int = 65536) -> bytes:
        if size < 0:
            return b"".join(iter(self.read, b""))
        if self._head:
            data = bytes(self._head[:size])
            del self._head[:size]
            return data
        return self._sock.recv(size)

    def write(self, data: bytes) -> None:
        with self._write_lock:
            if self._write_closed:
                raise SiloTransportError("port write side closed")
            self._sock.sendall(data)

    def close_write(self) -> None:
        with self._write_lock:
            if not self._write_closed:
                if isinstance(self._sock, ssl.SSLSocket):
                    raise SiloTransportError("TLS does not support port half-close")
                self._sock.shutdown(socket.SHUT_WR)
                self._write_closed = True

    def close(self) -> None:
        self._write_closed = True
        _close_socket(self._sock)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class AsyncPortStream:
    """Raw asyncio stream with independent read and write sides."""

    def __init__(self, stream: AsyncUpgradedStream) -> None:
        self._stream = stream
        self._head = bytearray(stream.head)
        self._write_closed = False

    async def read(self, size: int = 65536) -> bytes:
        if size < 0:
            data = bytes(self._head)
            self._head.clear()
            return data + await self._stream.reader.read()
        if self._head:
            data = bytes(self._head[:size])
            del self._head[:size]
            return data
        return await self._stream.reader.read(size)

    async def write(self, data: bytes) -> None:
        if self._write_closed:
            raise SiloTransportError("port write side closed")
        self._stream.writer.write(data)
        await self._stream.writer.drain()

    async def close_write(self) -> None:
        if not self._write_closed:
            if not self._stream.writer.can_write_eof():
                raise SiloTransportError("port transport does not support half-close")
            self._stream.writer.write_eof()
            self._write_closed = True
            await self._stream.writer.drain()

    async def close(self) -> None:
        self._write_closed = True
        self._stream.writer.close()
        with suppress(OSError):
            await self._stream.writer.wait_closed()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class PTYStream:
    """Wait observes exit independently of unread terminal output."""

    def __init__(self, session: Session, call: Call[threading.Condition]) -> None:
        self._session = session
        self._call = call
        self._write_lock = threading.Lock()

    @property
    def process_id(self) -> str:
        return self._call.pid

    def read(self, size: int = 65536) -> bytes:
        if size == 0:
            return b""
        call = self._call
        with call.changed:
            call.changed.wait_for(lambda: call.output or call.done)
            return call.read(size)

    def write(self, data: bytes | str) -> None:
        with self._write_lock:
            for chunk in chunks(data.encode() if isinstance(data, str) else data):
                self._session._send(self._call, chunk)

    def resize(self, cols: int, rows: int) -> None:
        with self._call.changed:
            self._call.require_open()
        self._session.resize_pty(PTYResizeRequest(self.process_id, cols, rows))

    def wait(self, timeout: float | None = None) -> int:
        with self._call.changed:
            if not self._call.changed.wait_for(lambda: self._call.done, timeout):
                raise TimeoutError("PTY still running")
            return self._call.status()

    def close(self) -> None:
        with self._call.changed:
            self._session._mux.finish(
                self._call, SiloTransportError("PTY closed"), cancel=True
            )

    def __iter__(self) -> Iterator[bytes]:
        return iter(self.read, b"")

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


async def _wait(
    call: Call[asyncio.Event], ready: Callable[[], bool] | None = None
) -> None:
    while not call.done and not (ready and ready()):
        call.changed.clear()
        await call.changed.wait()


class AsyncPTYStream:
    """Wait observes exit independently of unread terminal output."""

    def __init__(self, session: AsyncSession, call: Call[asyncio.Event]) -> None:
        self._session = session
        self._call = call
        self._write_lock = asyncio.Lock()

    @property
    def process_id(self) -> str:
        return self._call.pid

    async def read(self, size: int = 65536) -> bytes:
        if size == 0:
            return b""
        await _wait(self._call, lambda: bool(self._call.output))
        return self._call.read(size)

    async def write(self, data: bytes | str) -> None:
        async with self._write_lock:
            for chunk in chunks(data.encode() if isinstance(data, str) else data):
                await self._session._send(self._call, chunk)

    async def resize(self, cols: int, rows: int) -> None:
        self._call.require_open()
        await self._session.resize_pty(PTYResizeRequest(self.process_id, cols, rows))

    async def wait(self, timeout: float | None = None) -> int:
        async with asyncio.timeout(timeout):
            await _wait(self._call)
        return self._call.status()

    async def close(self) -> None:
        self._session._mux.finish(
            self._call, SiloTransportError("PTY closed"), cancel=True
        )

    def __aiter__(self) -> AsyncIterator[bytes]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[bytes]:
        while data := await self.read():
            yield data

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()


class Session:
    """Synchronous multiplexed workload client over an OpenSession stream."""

    def __init__(self, stream: UpgradedStream) -> None:
        self._sock = stream.sock
        self._lock = threading.RLock()
        self._writes: SimpleQueue[Write | None] = SimpleQueue()
        self._mux = Mux(
            lambda: threading.Condition(self._lock),
            threading.Condition.notify_all,
            self._writes.put,
        )
        self._writer = threading.Thread(target=self._write_loop, daemon=True)
        self._reader = threading.Thread(
            target=self._read_loop, args=(stream.head,), daemon=True
        )
        self._writer.start()
        self._reader.start()

    def _read_loop(self, head: bytes) -> None:
        try:
            data = head
            while True:
                if data:
                    with self._lock:
                        self._mux.feed(data)
                data = self._sock.recv(MAX_CHUNK_BYTES)
                if not data:
                    self._shutdown(SiloTransportError("unexpected session EOF"))
                    return
        except (OSError, ValueError, RecursionError, RuntimeError) as exc:
            error = SiloTransportError("workload read failed")
            error.__cause__ = exc
            self._shutdown(error)

    def _write_loop(self) -> None:
        try:
            while (write := self._writes.get()) is not None:
                with self._lock:
                    if not write.begin():
                        del write
                        continue
                self._sock.sendall(write.wire)
                with self._lock:
                    self._mux.written(write)
                del write
        except (OSError, ValueError) as exc:
            error = SiloTransportError("workload write failed")
            error.__cause__ = exc
            self._shutdown(error)

    def _shutdown(self, error: SiloTransportError) -> None:
        with self._lock:
            if self._mux.closed:
                return
            self._mux.shutdown(error)
            self._writes.put(None)
        _close_socket(self._sock)

    def close(self) -> None:
        self._shutdown(SiloTransportError("session closed"))
        self._reader.join()
        self._writer.join()

    def _request(
        self, method: Method, req: object = None, timeout: float | None = None
    ) -> Call:
        with self._lock:
            call = self._mux.start(method, req)
            try:
                if not call.changed.wait_for(
                    lambda: call.done or (method == Method.PTY_OPEN and call.pid),
                    timeout,
                ):
                    self._mux.finish(call, _ExecTimeout(call), cancel=True)
            except BaseException as exc:
                self._mux.finish(call, exc, cancel=True)
                raise
            if method != Method.PTY_OPEN or not call.pid:
                call.check()
            return call

    def _send(self, call: Call, data: bytes = b"", *, eof: bool = False) -> None:
        with self._lock:
            write = self._mux.send(call, data, eof=eof)
            call.changed.wait_for(lambda: write.complete or call.done)
            if not write.complete:
                call.require_open()

    def fs_write(
        self, req: FSWriteRequest, data: bytes | BinaryIO | Iterable[bytes]
    ) -> None:
        # Guest rejection or close can wake the caller even if read() blocks.
        with self._lock:
            call = self._mux.start(Method.FS_WRITE, req)
            try:
                threading.Thread(
                    target=self._upload, args=(call, data), daemon=True
                ).start()
                call.changed.wait_for(lambda: call.done)
                call.check()
            finally:
                self._mux.finish(call)

    def _upload(self, call: Call, data: bytes | BinaryIO | Iterable[bytes]) -> None:
        try:
            for block in _source(data):
                for chunk in chunks(block):
                    self._send(call, chunk)
            self._send(call, eof=True)
        except BaseException as exc:  # noqa: BLE001 - propagate source failures to the waiting caller
            with self._lock:
                self._mux.finish(call, exc)

    def info(self) -> WorkloadInfoResponse:
        return rpc.info(self._request(Method.INFO).params)

    def exec(self, req: ExecRequest) -> ExecResult:
        """Local deadlines raise TimeoutError with partial output in .result."""
        call = self._request(Method.EXEC, req, _timeout(req))
        return call.result(req.detach)

    def open_pty(self, req: PTYOpenRequest) -> PTYStream:
        return PTYStream(self, self._request(Method.PTY_OPEN, req))

    def resize_pty(self, req: PTYResizeRequest) -> None:
        self._request(Method.PTY_RESIZE, req)

    def create_shell_session(self, req: SessionCreateRequest | None = None) -> str:
        return rpc.shell_id(self._request(Method.SESSION_CREATE, req).params)

    def remove_shell_session(self, req: SessionRemoveRequest) -> None:
        self._request(Method.SESSION_REMOVE, req)

    def fs_read(self, req: FSReadRequest) -> bytes:
        return bytes(self._request(Method.FS_READ, req).output)

    def fs_stat(self, req: FSPathRequest) -> FileEntry:
        return rpc.entry(self._request(Method.FS_STAT, req).params)

    def fs_list(self, req: FSPathRequest) -> list[FileEntry]:
        return rpc.entries(self._request(Method.FS_LIST, req).params)

    def fs_mkdir(self, req: FSPathRequest) -> None:
        self._request(Method.FS_MKDIR, req)

    def fs_rm(self, req: FSRmRequest) -> None:
        self._request(Method.FS_RM, req)

    def fs_rename(self, req: FSRenameRequest) -> None:
        self._request(Method.FS_RENAME, req)

    def cancel(self, req: CancelRequest) -> None:
        self._request(Method.CANCEL, req)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()


class AsyncSession:
    """Asyncio multiplexed workload client over an OpenSession stream."""

    def __init__(self, stream: AsyncUpgradedStream) -> None:
        self._stream = stream
        self._writes: asyncio.Queue[Write] = asyncio.Queue()
        self._mux = Mux(asyncio.Event, asyncio.Event.set, self._writes.put_nowait)
        self._writer = asyncio.create_task(self._write_loop())
        self._reader = asyncio.create_task(self._read_loop())

    async def _read_loop(self) -> None:
        try:
            self._mux.feed(self._stream.head)
            while data := await self._stream.reader.read(MAX_CHUNK_BYTES):
                self._mux.feed(data)
            self._shutdown(SiloTransportError("unexpected session EOF"))
        except (OSError, ValueError, RecursionError, RuntimeError) as exc:
            error = SiloTransportError("workload read failed")
            error.__cause__ = exc
            self._shutdown(error)

    async def _write_loop(self) -> None:
        try:
            while True:
                write = await self._writes.get()
                if write.begin():
                    self._stream.writer.write(write.wire)
                    await self._stream.writer.drain()
                    self._mux.written(write)
                del write
        except (OSError, RuntimeError) as exc:
            error = SiloTransportError("workload write failed")
            error.__cause__ = exc
            self._shutdown(error)

    def _shutdown(self, error: SiloTransportError) -> None:
        if self._mux.closed:
            return
        self._mux.shutdown(error)
        for task in (self._reader, self._writer):
            if task is not asyncio.current_task():
                task.cancel()
        # A peer that stopped reading must not hold close() in drain().
        self._stream.writer.transport.abort()
        while not self._writes.empty():
            self._writes.get_nowait()

    async def close(self) -> None:
        self._shutdown(SiloTransportError("session closed"))
        await asyncio.gather(self._reader, self._writer, return_exceptions=True)
        with suppress(OSError):
            await self._stream.writer.wait_closed()

    async def _request(
        self, method: Method, req: object = None, timeout: float | None = None
    ) -> Call:
        call = self._mux.start(method, req)
        try:
            async with asyncio.timeout(timeout):
                await _wait(call, lambda: method == Method.PTY_OPEN and bool(call.pid))
        except TimeoutError:
            self._mux.finish(call, _ExecTimeout(call), cancel=True)
        except BaseException as exc:
            self._mux.finish(call, exc, cancel=True)
            raise
        if method != Method.PTY_OPEN or not call.pid:
            call.check()
        return call

    async def _send(self, call: Call, data: bytes = b"", *, eof: bool = False) -> None:
        write = self._mux.send(call, data, eof=eof)
        await _wait(call, lambda: write.complete)
        if not write.complete:
            call.require_open()

    async def fs_write(
        self,
        req: FSWriteRequest,
        data: bytes | Iterable[bytes] | AsyncIterator[bytes],
    ) -> None:
        call = self._mux.start(Method.FS_WRITE, req)
        upload = asyncio.create_task(self._upload(call, data))
        try:
            await _wait(call)
            call.check()
        finally:
            self._mux.finish(call)
            upload.cancel()
            await asyncio.gather(upload, return_exceptions=True)

    async def _upload(
        self, call: Call, data: bytes | Iterable[bytes] | AsyncIterator[bytes]
    ) -> None:
        try:
            async for block in _async_source(data):
                for chunk in chunks(block):
                    await self._send(call, chunk)
            await self._send(call, eof=True)
        except BaseException as exc:  # noqa: BLE001 - propagate source failures to the waiting caller
            self._mux.finish(call, exc)

    async def info(self) -> WorkloadInfoResponse:
        return rpc.info((await self._request(Method.INFO)).params)

    async def exec(self, req: ExecRequest) -> ExecResult:
        """Local deadlines raise TimeoutError with partial output in .result."""
        call = await self._request(Method.EXEC, req, _timeout(req))
        return call.result(req.detach)

    async def open_pty(self, req: PTYOpenRequest) -> AsyncPTYStream:
        return AsyncPTYStream(self, await self._request(Method.PTY_OPEN, req))

    async def resize_pty(self, req: PTYResizeRequest) -> None:
        await self._request(Method.PTY_RESIZE, req)

    async def create_shell_session(
        self, req: SessionCreateRequest | None = None
    ) -> str:
        return rpc.shell_id((await self._request(Method.SESSION_CREATE, req)).params)

    async def remove_shell_session(self, req: SessionRemoveRequest) -> None:
        await self._request(Method.SESSION_REMOVE, req)

    async def fs_read(self, req: FSReadRequest) -> bytes:
        return bytes((await self._request(Method.FS_READ, req)).output)

    async def fs_stat(self, req: FSPathRequest) -> FileEntry:
        return rpc.entry((await self._request(Method.FS_STAT, req)).params)

    async def fs_list(self, req: FSPathRequest) -> list[FileEntry]:
        return rpc.entries((await self._request(Method.FS_LIST, req)).params)

    async def fs_mkdir(self, req: FSPathRequest) -> None:
        await self._request(Method.FS_MKDIR, req)

    async def fs_rm(self, req: FSRmRequest) -> None:
        await self._request(Method.FS_RM, req)

    async def fs_rename(self, req: FSRenameRequest) -> None:
        await self._request(Method.FS_RENAME, req)

    async def cancel(self, req: CancelRequest) -> None:
        await self._request(Method.CANCEL, req)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()
