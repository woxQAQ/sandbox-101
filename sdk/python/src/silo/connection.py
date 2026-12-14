from __future__ import annotations

import asyncio
import queue
import socket
import threading
from collections.abc import AsyncIterator, Iterator
from typing import Any

from .errors import GuestRPCError, SiloTransportError, StreamOverflowError
from .types import ExecChunk, ExecResult, FileStat
from .wire import CHUNK_SIZE, Frame, FrameDecoder, encode_frame

_DEFAULT_MAX_QUEUE = 256


class _SyncCallSlot:
    def __init__(self, max_queue: int) -> None:
        self.queue: queue.Queue[Frame | Exception] = queue.Queue(maxsize=max_queue)
        self.overflowed = False

    def deliver(self, item: Frame | Exception) -> None:
        if self.overflowed:
            return
        try:
            self.queue.put_nowait(item)
        except queue.Full:
            self.overflowed = True
            # Drain buffered items and enqueue single overflow error without blocking the reader.
            while True:
                try:
                    self.queue.get_nowait()
                except queue.Empty:
                    break
            try:
                self.queue.put_nowait(
                    StreamOverflowError("multiplexed RPC consumer fell behind; open a dedicated connection for large streams")
                )
            except queue.Full:
                pass


class SyncExecProcess:
    """Handle for a foreground or PTY workload process on a SandboxConnection."""

    def __init__(self, conn: SandboxConnection, rpc_id: str, slot: _SyncCallSlot) -> None:
        self._conn = conn
        self._rpc_id = rpc_id
        self._slot = slot
        self.process_id: str = ""
        self.pid: int = 0
        self._exit_code: int | None = None
        self._finished = False

    def _prime(self) -> None:
        item = self._slot.queue.get()
        if isinstance(item, Exception):
            self._finished = True
            raise item
        if item.error:
            self._finished = True
            code = str((item.params or {}).get("error_code", "internal"))
            raise GuestRPCError(code, item.error, item.params)
        params = item.params or {}
        self.process_id = str(params.get("process_id", ""))
        if "pid" in params:
            self.pid = int(params["pid"])
        if item.eof:
            self._finished = True
            if "exit_code" in params:
                self._exit_code = int(params["exit_code"])

    def write_stdin(self, data: bytes, *, eof: bool = False) -> None:
        self._conn.send_continuation(self._rpc_id, data, eof=eof)

    def close_stdin(self) -> None:
        self._conn.send_continuation(self._rpc_id, b"", eof=True)

    def output(self) -> Iterator[ExecChunk]:
        while not self._finished:
            item = self._slot.queue.get()
            if isinstance(item, Exception):
                self._finished = True
                raise item
            if item.error:
                self._finished = True
                code = str((item.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, item.error, item.params)
            params = item.params or {}
            if item.data:
                yield ExecChunk(
                    stream=str(params.get("stream", "stdout")),
                    data=item.data,
                    sequence=int(params.get("sequence", 0)),
                    process_id=str(params.get("process_id", self.process_id)),
                )
            if item.eof:
                self._finished = True
                if "exit_code" in params:
                    self._exit_code = int(params["exit_code"])
                return

    def wait(self) -> int:
        for _ in self.output():
            pass
        if self._exit_code is None:
            raise SiloTransportError("guest omitted exit_code")
        return self._exit_code


class SandboxConnection:
    """Synchronous multiplexed sandbox-v1 connection with non-blocking overflow isolation."""

    def __init__(self, sock: socket.socket, head: bytes = b"", *, max_queue: int = _DEFAULT_MAX_QUEUE) -> None:
        self._sock = sock
        self._max_queue = max_queue
        self._write_lock = threading.Lock()
        self._calls_lock = threading.Lock()
        self._calls: dict[str, _SyncCallSlot] = {}
        self._next_id = 0
        self._closed = False
        self._close_err: Exception | None = None
        self._decoder = FrameDecoder(head)
        self._reader = threading.Thread(target=self._read_loop, name="silo-rpc-reader", daemon=True)
        self._reader.start()

    def __enter__(self) -> SandboxConnection:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def _allocate_call(self) -> tuple[str, _SyncCallSlot]:
        with self._calls_lock:
            if self._closed:
                raise self._close_err or SiloTransportError("connection closed")
            self._next_id += 1
            rpc_id = str(self._next_id)
            slot = _SyncCallSlot(self._max_queue)
            self._calls[rpc_id] = slot
            return rpc_id, slot

    def _send_frame(self, frame: Frame) -> None:
        raw = encode_frame(frame)
        with self._write_lock:
            if self._closed:
                raise self._close_err or SiloTransportError("connection closed")
            try:
                self._sock.sendall(raw)
            except OSError as exc:
                self._fail_all(SiloTransportError(f"write failed: {exc}"))
                raise SiloTransportError(f"write failed: {exc}") from exc

    def send_continuation(self, rpc_id: str, data: bytes, *, eof: bool = False) -> None:
        if not data:
            self._send_frame(Frame(id=rpc_id, eof=eof))
            return
        offset = 0
        while offset < len(data):
            end = min(offset + CHUNK_SIZE, len(data))
            self._send_frame(Frame(id=rpc_id, data=data[offset:end], eof=eof and end == len(data)))
            offset = end

    def _read_loop(self) -> None:
        try:
            for frame in self._decoder.drain():
                self._dispatch(frame)
            while True:
                chunk = self._sock.recv(65536)
                if not chunk:
                    self._fail_all(SiloTransportError("connection closed by peer"))
                    return
                for frame in self._decoder.feed(chunk):
                    self._dispatch(frame)
        except Exception as exc:
            err = exc if isinstance(exc, SiloTransportError) else SiloTransportError(str(exc))
            self._fail_all(err)

    def _dispatch(self, frame: Frame) -> None:
        with self._calls_lock:
            slot = self._calls.get(frame.id)
            if frame.eof or frame.error:
                self._calls.pop(frame.id, None)
        if slot is not None:
            slot.deliver(frame)

    def _fail_all(self, err: Exception) -> None:
        with self._calls_lock:
            if self._closed:
                return
            self._closed = True
            self._close_err = err
            pending = list(self._calls.values())
            self._calls.clear()
        for slot in pending:
            slot.deliver(err)
        try:
            self._sock.close()
        except OSError:
            pass

    def close(self) -> None:
        self._fail_all(SiloTransportError("connection closed"))

    def call(self, method: str, params: dict[str, Any] | None = None, *, data: bytes = b"") -> tuple[dict[str, Any], bytes]:
        rpc_id, slot = self._allocate_call()
        self._send_frame(Frame(id=rpc_id, method=method, params=params, eof=True, data=data))
        buf = bytearray()
        while True:
            item = slot.queue.get()
            if isinstance(item, Exception):
                raise item
            if item.error:
                code = str((item.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, item.error, item.params)
            if item.data:
                buf.extend(item.data)
            if item.eof:
                return dict(item.params or {}), bytes(buf)

    def info(self) -> dict[str, Any]:
        params, _ = self.call("info")
        return params

    def exec(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        session_id: str | None = None,
        stdin: bytes = b"",
        keep_stdin_open: bool = False,
    ) -> SyncExecProcess:
        params: dict[str, Any] = {"command": command}
        if argv is not None:
            params["argv"] = list(argv)
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        if session_id is not None:
            params["session_id"] = session_id
        rpc_id, slot = self._allocate_call()
        self._send_frame(Frame(id=rpc_id, method="exec", params=params, data=stdin, eof=not keep_stdin_open))
        proc = SyncExecProcess(self, rpc_id, slot)
        proc._prime()
        return proc

    def exec_run(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        session_id: str | None = None,
        stdin: bytes = b"",
    ) -> ExecResult:
        proc = self.exec(command, argv=argv, cwd=cwd, env=env, session_id=session_id, stdin=stdin)
        stdout = bytearray()
        stderr = bytearray()
        for chunk in proc.output():
            if chunk.stream == "stderr":
                stderr.extend(chunk.data)
            else:
                stdout.extend(chunk.data)
        code = proc.wait()
        return ExecResult(exit_code=code, stdout=bytes(stdout), stderr=bytes(stderr), process_id=proc.process_id)

    def exec_detached(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"command": command, "detach": True}
        if argv is not None:
            params["argv"] = list(argv)
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        res, _ = self.call("exec", params)
        return res

    def pty_open(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        rows: int = 24,
        cols: int = 80,
    ) -> SyncExecProcess:
        params: dict[str, Any] = {"command": command, "rows": rows, "cols": cols}
        if argv is not None:
            params["argv"] = list(argv)
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        rpc_id, slot = self._allocate_call()
        self._send_frame(Frame(id=rpc_id, method="pty_open", params=params, eof=False))
        proc = SyncExecProcess(self, rpc_id, slot)
        proc._prime()
        return proc

    def pty_resize(self, process_id: str, *, rows: int, cols: int) -> None:
        self.call("pty_resize", {"process_id": process_id, "rows": rows, "cols": cols})

    def proc_ps(self) -> list[dict[str, Any]]:
        params, _ = self.call("proc_ps")
        return list(params.get("processes") or [])

    def proc_kill(self, process_id: str, *, signal: int = 15) -> None:
        self.call("proc_kill", {"process_id": process_id, "signal": signal})

    def cancel(self, process_id: str) -> None:
        self.call("cancel", {"process_id": process_id})

    def proc_logs(self, process_id: str) -> tuple[dict[str, Any], bytes]:
        return self.call("proc_logs", {"process_id": process_id})

    def proc_attach(self, process_id: str) -> SyncExecProcess:
        rpc_id, slot = self._allocate_call()
        self._send_frame(Frame(id=rpc_id, method="proc_attach", params={"process_id": process_id}, eof=True))
        proc = SyncExecProcess(self, rpc_id, slot)
        proc.process_id = process_id
        return proc

    def session_create(self, *, cwd: str | None = None, env: dict[str, str] | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        res, _ = self.call("session_create", params)
        return res

    def session_list(self) -> list[str]:
        res, _ = self.call("session_list")
        return [str(s) for s in res.get("sessions") or []]

    def session_rm(self, session_id: str) -> None:
        self.call("session_rm", {"session_id": session_id})

    def fs_read(self, path: str, *, offset: int | None = None, length: int | None = None) -> bytes:
        params: dict[str, Any] = {"path": path}
        if offset is not None:
            params["offset"] = offset
        if length is not None:
            params["length"] = length
        _, data = self.call("fs_read", params)
        return data

    def fs_write(self, path: str, data: bytes, *, mode: int | None = None) -> int:
        params: dict[str, Any] = {"path": path}
        if mode is not None:
            params["mode"] = mode
        rpc_id, slot = self._allocate_call()
        if len(data) <= CHUNK_SIZE:
            self._send_frame(Frame(id=rpc_id, method="fs_write", params=params, data=data, eof=True))
        else:
            self._send_frame(Frame(id=rpc_id, method="fs_write", params=params, eof=False))
            self.send_continuation(rpc_id, data, eof=True)
        while True:
            item = slot.queue.get()
            if isinstance(item, Exception):
                raise item
            if item.error:
                code = str((item.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, item.error, item.params)
            if item.eof:
                return int((item.params or {}).get("bytes", len(data)))

    def fs_stat(self, path: str) -> FileStat:
        params, _ = self.call("fs_stat", {"path": path})
        return FileStat.from_dict(params)

    def fs_list(self, path: str) -> list[FileStat]:
        params, _ = self.call("fs_list", {"path": path})
        return [FileStat.from_dict(e) for e in params.get("entries") or []]

    def fs_mkdir(self, path: str) -> None:
        self.call("fs_mkdir", {"path": path})

    def fs_rm(self, path: str, *, recursive: bool = True) -> None:
        self.call("fs_rm", {"path": path, "recursive": recursive})

    def fs_rename(self, path: str, destination: str) -> None:
        self.call("fs_rename", {"path": path, "destination": destination})


class PortForwardStream:
    """Dedicated raw duplex TCP stream negotiated via port_forward."""

    def __init__(self, sock: socket.socket, initial: bytes = b"") -> None:
        self._sock = sock
        self._buf = bytearray(initial)

    def __enter__(self) -> PortForwardStream:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def read(self, size: int = 65536) -> bytes:
        if self._buf:
            out = bytes(self._buf[:size])
            del self._buf[:size]
            return out
        return self._sock.recv(size)

    def read_all(self) -> bytes:
        chunks = [bytes(self._buf)] if self._buf else []
        self._buf.clear()
        while True:
            chunk = self._sock.recv(65536)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)

    def write(self, data: bytes) -> None:
        self._sock.sendall(data)

    def close_write(self) -> None:
        self._sock.shutdown(socket.SHUT_WR)

    def close(self) -> None:
        try:
            self._sock.close()
        except OSError:
            pass


def negotiate_port_forward_sync(sock: socket.socket, head: bytes, port: int) -> PortForwardStream:
    decoder = FrameDecoder(head)
    sock.sendall(encode_frame(Frame(id="1", method="port_forward", params={"port": port}, eof=True)))
    while True:
        ready = decoder.pop_one()
        if ready is not None:
            if ready.error:
                sock.close()
                code = str((ready.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, ready.error, ready.params)
            if ready.eof or not (ready.params or {}).get("ready"):
                sock.close()
                raise SiloTransportError("guest rejected port_forward")
            leftover = bytes(decoder._buf)
            return PortForwardStream(sock, leftover)
        chunk = sock.recv(4096)
        if not chunk:
            sock.close()
            raise SiloTransportError("EOF waiting for port_forward ready")
        decoder._buf.extend(chunk)


class _AsyncCallSlot:
    def __init__(self, max_queue: int) -> None:
        self.queue: asyncio.Queue[Frame | Exception] = asyncio.Queue(maxsize=max_queue)
        self.overflowed = False

    def deliver(self, item: Frame | Exception) -> None:
        if self.overflowed:
            return
        try:
            self.queue.put_nowait(item)
        except asyncio.QueueFull:
            self.overflowed = True
            while not self.queue.empty():
                try:
                    self.queue.get_nowait()
                except asyncio.QueueEmpty:
                    break
            try:
                self.queue.put_nowait(
                    StreamOverflowError("multiplexed RPC consumer fell behind; open a dedicated connection for large streams")
                )
            except asyncio.QueueFull:
                pass


class AsyncExecProcess:
    """Async handle for a foreground or PTY workload process."""

    def __init__(self, conn: AsyncSandboxConnection, rpc_id: str, slot: _AsyncCallSlot) -> None:
        self._conn = conn
        self._rpc_id = rpc_id
        self._slot = slot
        self.process_id: str = ""
        self.pid: int = 0
        self._exit_code: int | None = None
        self._finished = False

    async def _prime(self) -> None:
        item = await self._slot.queue.get()
        if isinstance(item, Exception):
            self._finished = True
            raise item
        if item.error:
            self._finished = True
            code = str((item.params or {}).get("error_code", "internal"))
            raise GuestRPCError(code, item.error, item.params)
        params = item.params or {}
        self.process_id = str(params.get("process_id", ""))
        if "pid" in params:
            self.pid = int(params["pid"])
        if item.eof:
            self._finished = True
            if "exit_code" in params:
                self._exit_code = int(params["exit_code"])

    async def write_stdin(self, data: bytes, *, eof: bool = False) -> None:
        await self._conn.send_continuation(self._rpc_id, data, eof=eof)

    async def close_stdin(self) -> None:
        await self._conn.send_continuation(self._rpc_id, b"", eof=True)

    async def output(self) -> AsyncIterator[ExecChunk]:
        while not self._finished:
            item = await self._slot.queue.get()
            if isinstance(item, Exception):
                self._finished = True
                raise item
            if item.error:
                self._finished = True
                code = str((item.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, item.error, item.params)
            params = item.params or {}
            if item.data:
                yield ExecChunk(
                    stream=str(params.get("stream", "stdout")),
                    data=item.data,
                    sequence=int(params.get("sequence", 0)),
                    process_id=str(params.get("process_id", self.process_id)),
                )
            if item.eof:
                self._finished = True
                if "exit_code" in params:
                    self._exit_code = int(params["exit_code"])
                return

    async def wait(self) -> int:
        async for _ in self.output():
            pass
        if self._exit_code is None:
            raise SiloTransportError("guest omitted exit_code")
        return self._exit_code


class AsyncSandboxConnection:
    """Asyncio multiplexed sandbox-v1 connection with non-blocking overflow isolation."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        head: bytes = b"",
        *,
        max_queue: int = _DEFAULT_MAX_QUEUE,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._max_queue = max_queue
        self._write_lock = asyncio.Lock()
        self._calls: dict[str, _AsyncCallSlot] = {}
        self._next_id = 0
        self._closed = False
        self._close_err: Exception | None = None
        self._decoder = FrameDecoder(head)
        self._task = asyncio.create_task(self._read_loop())

    async def __aenter__(self) -> AsyncSandboxConnection:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    def _allocate_call(self) -> tuple[str, _AsyncCallSlot]:
        if self._closed:
            raise self._close_err or SiloTransportError("connection closed")
        self._next_id += 1
        rpc_id = str(self._next_id)
        slot = _AsyncCallSlot(self._max_queue)
        self._calls[rpc_id] = slot
        return rpc_id, slot

    async def _send_frame(self, frame: Frame) -> None:
        raw = encode_frame(frame)
        async with self._write_lock:
            if self._closed:
                raise self._close_err or SiloTransportError("connection closed")
            try:
                self._writer.write(raw)
                await self._writer.drain()
            except OSError as exc:
                self._fail_all(SiloTransportError(f"write failed: {exc}"))
                raise SiloTransportError(f"write failed: {exc}") from exc

    async def send_continuation(self, rpc_id: str, data: bytes, *, eof: bool = False) -> None:
        if not data:
            await self._send_frame(Frame(id=rpc_id, eof=eof))
            return
        offset = 0
        while offset < len(data):
            end = min(offset + CHUNK_SIZE, len(data))
            await self._send_frame(Frame(id=rpc_id, data=data[offset:end], eof=eof and end == len(data)))
            offset = end

    async def _read_loop(self) -> None:
        try:
            for frame in self._decoder.drain():
                self._dispatch(frame)
            while True:
                chunk = await self._reader.read(65536)
                if not chunk:
                    self._fail_all(SiloTransportError("connection closed by peer"))
                    return
                for frame in self._decoder.feed(chunk):
                    self._dispatch(frame)
        except asyncio.CancelledError:
            self._fail_all(SiloTransportError("connection closed"))
        except Exception as exc:
            err = exc if isinstance(exc, SiloTransportError) else SiloTransportError(str(exc))
            self._fail_all(err)

    def _dispatch(self, frame: Frame) -> None:
        slot = self._calls.get(frame.id)
        if frame.eof or frame.error:
            self._calls.pop(frame.id, None)
        if slot is not None:
            slot.deliver(frame)

    def _fail_all(self, err: Exception) -> None:
        if self._closed:
            return
        self._closed = True
        self._close_err = err
        pending = list(self._calls.values())
        self._calls.clear()
        for slot in pending:
            slot.deliver(err)
        self._writer.close()

    async def close(self) -> None:
        self._fail_all(SiloTransportError("connection closed"))
        self._task.cancel()
        try:
            await self._task
        except asyncio.CancelledError:
            pass

    async def call(self, method: str, params: dict[str, Any] | None = None, *, data: bytes = b"") -> tuple[dict[str, Any], bytes]:
        rpc_id, slot = self._allocate_call()
        await self._send_frame(Frame(id=rpc_id, method=method, params=params, eof=True, data=data))
        buf = bytearray()
        while True:
            item = await slot.queue.get()
            if isinstance(item, Exception):
                raise item
            if item.error:
                code = str((item.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, item.error, item.params)
            if item.data:
                buf.extend(item.data)
            if item.eof:
                return dict(item.params or {}), bytes(buf)

    async def info(self) -> dict[str, Any]:
        params, _ = await self.call("info")
        return params

    async def exec(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        session_id: str | None = None,
        stdin: bytes = b"",
        keep_stdin_open: bool = False,
    ) -> AsyncExecProcess:
        params: dict[str, Any] = {"command": command}
        if argv is not None:
            params["argv"] = list(argv)
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        if session_id is not None:
            params["session_id"] = session_id
        rpc_id, slot = self._allocate_call()
        await self._send_frame(Frame(id=rpc_id, method="exec", params=params, data=stdin, eof=not keep_stdin_open))
        proc = AsyncExecProcess(self, rpc_id, slot)
        await proc._prime()
        return proc

    async def exec_run(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        session_id: str | None = None,
        stdin: bytes = b"",
    ) -> ExecResult:
        proc = await self.exec(command, argv=argv, cwd=cwd, env=env, session_id=session_id, stdin=stdin)
        stdout = bytearray()
        stderr = bytearray()
        async for chunk in proc.output():
            if chunk.stream == "stderr":
                stderr.extend(chunk.data)
            else:
                stdout.extend(chunk.data)
        code = await proc.wait()
        return ExecResult(exit_code=code, stdout=bytes(stdout), stderr=bytes(stderr), process_id=proc.process_id)

    async def pty_open(
        self,
        command: str,
        *,
        argv: list[str] | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        rows: int = 24,
        cols: int = 80,
    ) -> AsyncExecProcess:
        params: dict[str, Any] = {"command": command, "rows": rows, "cols": cols}
        if argv is not None:
            params["argv"] = list(argv)
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        rpc_id, slot = self._allocate_call()
        await self._send_frame(Frame(id=rpc_id, method="pty_open", params=params, eof=False))
        proc = AsyncExecProcess(self, rpc_id, slot)
        await proc._prime()
        return proc

    async def pty_resize(self, process_id: str, *, rows: int, cols: int) -> None:
        await self.call("pty_resize", {"process_id": process_id, "rows": rows, "cols": cols})

    async def proc_ps(self) -> list[dict[str, Any]]:
        params, _ = await self.call("proc_ps")
        return list(params.get("processes") or [])

    async def proc_kill(self, process_id: str, *, signal: int = 15) -> None:
        await self.call("proc_kill", {"process_id": process_id, "signal": signal})

    async def cancel(self, process_id: str) -> None:
        await self.call("cancel", {"process_id": process_id})

    async def session_create(self, *, cwd: str | None = None, env: dict[str, str] | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {}
        if cwd is not None:
            params["cwd"] = cwd
        if env is not None:
            params["env"] = dict(env)
        res, _ = await self.call("session_create", params)
        return res

    async def session_list(self) -> list[str]:
        res, _ = await self.call("session_list")
        return [str(s) for s in res.get("sessions") or []]

    async def session_rm(self, session_id: str) -> None:
        await self.call("session_rm", {"session_id": session_id})

    async def fs_read(self, path: str, *, offset: int | None = None, length: int | None = None) -> bytes:
        params: dict[str, Any] = {"path": path}
        if offset is not None:
            params["offset"] = offset
        if length is not None:
            params["length"] = length
        _, data = await self.call("fs_read", params)
        return data

    async def fs_write(self, path: str, data: bytes, *, mode: int | None = None) -> int:
        params: dict[str, Any] = {"path": path}
        if mode is not None:
            params["mode"] = mode
        rpc_id, slot = self._allocate_call()
        if len(data) <= CHUNK_SIZE:
            await self._send_frame(Frame(id=rpc_id, method="fs_write", params=params, data=data, eof=True))
        else:
            await self._send_frame(Frame(id=rpc_id, method="fs_write", params=params, eof=False))
            await self.send_continuation(rpc_id, data, eof=True)
        while True:
            item = await slot.queue.get()
            if isinstance(item, Exception):
                raise item
            if item.error:
                code = str((item.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, item.error, item.params)
            if item.eof:
                return int((item.params or {}).get("bytes", len(data)))

    async def fs_stat(self, path: str) -> FileStat:
        params, _ = await self.call("fs_stat", {"path": path})
        return FileStat.from_dict(params)

    async def fs_list(self, path: str) -> list[FileStat]:
        params, _ = await self.call("fs_list", {"path": path})
        return [FileStat.from_dict(e) for e in params.get("entries") or []]

    async def fs_mkdir(self, path: str) -> None:
        await self.call("fs_mkdir", {"path": path})

    async def fs_rm(self, path: str, *, recursive: bool = True) -> None:
        await self.call("fs_rm", {"path": path, "recursive": recursive})

    async def fs_rename(self, path: str, destination: str) -> None:
        await self.call("fs_rename", {"path": path, "destination": destination})


class AsyncPortForwardStream:
    """Dedicated raw asyncio duplex stream negotiated via port_forward."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, initial: bytes = b"") -> None:
        self._reader = reader
        self._writer = writer
        self._buf = bytearray(initial)

    async def __aenter__(self) -> AsyncPortForwardStream:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.close()

    async def read(self, size: int = 65536) -> bytes:
        if self._buf:
            out = bytes(self._buf[:size])
            del self._buf[:size]
            return out
        return await self._reader.read(size)

    async def read_all(self) -> bytes:
        chunks = [bytes(self._buf)] if self._buf else []
        self._buf.clear()
        while True:
            chunk = await self._reader.read(65536)
            if not chunk:
                break
            chunks.append(chunk)
        return b"".join(chunks)

    async def write(self, data: bytes) -> None:
        self._writer.write(data)
        await self._writer.drain()

    def close_write(self) -> None:
        self._writer.write_eof()

    async def close(self) -> None:
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except OSError:
            pass


async def negotiate_port_forward_async(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    head: bytes,
    port: int,
) -> AsyncPortForwardStream:
    decoder = FrameDecoder(head)
    writer.write(encode_frame(Frame(id="1", method="port_forward", params={"port": port}, eof=True)))
    await writer.drain()
    while True:
        ready = decoder.pop_one()
        if ready is not None:
            if ready.error:
                writer.close()
                code = str((ready.params or {}).get("error_code", "internal"))
                raise GuestRPCError(code, ready.error, ready.params)
            if ready.eof or not (ready.params or {}).get("ready"):
                writer.close()
                raise SiloTransportError("guest rejected port_forward")
            leftover = bytes(decoder._buf)
            return AsyncPortForwardStream(reader, writer, leftover)
        chunk = await reader.read(4096)
        if not chunk:
            writer.close()
            raise SiloTransportError("EOF waiting for port_forward ready")
        decoder._buf.extend(chunk)
