"""Workload call state shared by the blocking and asyncio transports.

Transitions run under the session condition or synchronously on the event loop.
Only the writer touches the socket for output, even after a caller leaves.
"""

from __future__ import annotations

import posixpath
from collections.abc import Callable, Iterator
from dataclasses import MISSING, dataclass, field, fields
from datetime import UTC, datetime
from itertools import count
from typing import Any, Generic, TypeVar

from .errors import (
    GuestErrorCode,
    GuestRPCError,
    SiloTransportError,
    StreamOverflowError,
)
from .types import ExecResult, FileEntry, WorkloadInfoResponse
from .wire import MAX_CHUNK_BYTES, MAX_FRAME_BYTES, Frame, FrameDecoder, encode_frame
from .wire import WorkloadMethod as Method

Signal = TypeVar("Signal")
Params = dict[str, Any]


def chunks(data: bytes) -> Iterator[bytes]:
    if not isinstance(data, bytes):
        raise TypeError("expected a byte chunk")
    for offset in range(0, len(data), MAX_CHUNK_BYTES):
        yield data[offset : offset + MAX_CHUNK_BYTES]


def info(params: Params) -> WorkloadInfoResponse:
    if (
        any(
            type(params.get(k)) is not int
            for k in ("protocol", "processes", "in_flight")
        )
        or any(type(params.get(k)) is not bool for k in ("active", "quiesced"))
        or any(not isinstance(params.get(k), str) for k in ("portal", "sandbox_id"))
    ):
        raise SiloTransportError("invalid workload info")
    return WorkloadInfoResponse(
        **{f.name: params[f.name] for f in fields(WorkloadInfoResponse)}
    )


def shell_id(params: Params) -> str:
    value = params.get("session_id")
    if not isinstance(value, str) or not value:
        raise SiloTransportError("missing guest shell session ID")
    return value


def entry(params: Params) -> FileEntry:
    if (
        not isinstance(params, dict)
        or not isinstance(params.get("path"), str)
        or not isinstance(params.get("directory"), bool)
        or not isinstance(params.get("size"), str)
        or not params["size"].isascii()
        or not params["size"].isdigit()
        or type(params.get("mode")) is not int
        or type(params.get("mtime_seconds")) is not int
    ):
        raise SiloTransportError("invalid guest file metadata")
    try:
        path = params["path"]
        modified = datetime.fromtimestamp(params["mtime_seconds"], UTC)
        return FileEntry(
            name=posixpath.basename(path.rstrip("/")) or "/",
            path=path,
            is_dir=params["directory"],
            size=int(params["size"]),
            mode=params["mode"],
            mod_time=modified.isoformat().replace("+00:00", "Z"),
        )
    except (ValueError, OverflowError, OSError) as exc:
        raise SiloTransportError("invalid guest file metadata") from exc


def entries(params: Params) -> list[FileEntry]:
    items = params.get("entries")
    if not isinstance(items, list):
        raise SiloTransportError("missing guest directory entries")
    return [entry(item) for item in items]


@dataclass(slots=True)
class Call(Generic[Signal]):
    id: str
    method: Method
    changed: Signal
    cancellable: bool
    sent: bool = False
    done: bool = False
    error: BaseException | None = None
    pid: str = ""
    params: Params = field(default_factory=dict)
    output: bytearray = field(default_factory=bytearray)
    stderr: bytearray = field(default_factory=bytearray)

    def receive(self, frame: Frame) -> None:
        params = frame.params or {}
        if frame.error:
            try:
                code = GuestErrorCode(params.get("error_code"))
            except ValueError:
                code = GuestErrorCode.INTERNAL
            raise GuestRPCError(code, frame.error, params)
        if frame.method != self.method:
            raise SiloTransportError("unexpected workload response method")
        pid = params.get("process_id")
        if isinstance(pid, str) and pid:
            if self.pid and pid != self.pid:
                raise SiloTransportError("guest process ID changed")
            if self.method == Method.PTY_OPEN and not self.pid and frame.eof:
                raise SiloTransportError("PTY exited without starting")
            self.pid = pid
        if self.method == Method.PTY_OPEN:
            if not self.pid:
                raise SiloTransportError("missing PTY start event")
            if len(self.output) + len(frame.data) > MAX_FRAME_BYTES:
                raise StreamOverflowError("guest PTY output buffer full")
            self.output.extend(frame.data)
        elif self.method == Method.FS_READ:
            self.output.extend(frame.data)
        elif self.method == Method.EXEC and frame.data:
            stream = params.get("stream")
            if stream not in ("stdout", "stderr"):
                raise SiloTransportError("invalid exec output stream")
            (self.output if stream == "stdout" else self.stderr).extend(frame.data)
        if frame.eof:
            self.params = params

    def check(self) -> None:
        if self.error is not None:
            raise self.error

    def require_open(self) -> None:
        self.check()
        if self.done:
            raise SiloTransportError("workload stream closed")

    def read(self, size: int) -> bytes:
        if not self.output:
            self.check()
            return b""
        if size < 0:
            size = len(self.output)
        data = bytes(self.output[:size])
        del self.output[:size]
        return data

    def status(self) -> int:
        self.check()
        code = self.params.get("exit_code")
        if type(code) is not int:
            raise SiloTransportError("missing or invalid guest exit code")
        return code

    def result(self, detached: bool) -> ExecResult:
        self.check()
        if not self.pid:
            raise SiloTransportError("missing guest process ID")
        timed_out = self.params.get("timed_out", False)
        if type(timed_out) is not bool:
            raise SiloTransportError("invalid guest timeout status")
        return ExecResult(
            self.pid,
            0 if detached else self.status(),
            bytes(self.output),
            bytes(self.stderr),
            timed_out,
        )


@dataclass(slots=True)
class Write:
    wire: bytes
    call: Call | None = None
    complete: bool = False

    def begin(self) -> bool:
        if self.call is not None:
            if self.call.done:
                return False
            self.call.sent = True
        return True


class Mux(Generic[Signal]):
    def __init__(
        self,
        signal: Callable[[], Signal],
        notify: Callable[[Signal], None],
        enqueue: Callable[[Write], None],
    ) -> None:
        self._signal = signal
        self._notify = notify
        self._enqueue = enqueue
        self._decoder = FrameDecoder()
        self._ids = count(1)
        self._pending: dict[str, Call[Signal]] = {}
        self._abandoned: set[str] = set()
        self.closed: SiloTransportError | None = None

    def start(self, method: Method, request: Any = None) -> Call[Signal]:
        if self.closed:
            raise SiloTransportError(str(self.closed)) from self.closed
        # Presence selects shell vs argv execution and file defaults. The guest
        # defaults recursive deletion to true, so false must travel explicitly.
        params = {}
        if request is not None:
            for f in fields(request):
                value = getattr(request, f.name)
                required = f.default is MISSING and f.default_factory is MISSING
                if required or value or f.name == "recursive":
                    params[f.name] = value
        cancellable = method == Method.PTY_OPEN or (
            method == Method.EXEC
            and not params.get("detach")
            and not params.get("session_id")
        )
        call = Call(str(next(self._ids)), method, self._signal(), cancellable)
        eof = method not in (Method.PTY_OPEN, Method.FS_WRITE)
        wire = encode_frame(Frame(call.id, method, params, eof))
        self._pending[call.id] = call
        self._enqueue(Write(wire, call))
        return call

    def send(
        self, call: Call[Signal], data: bytes = b"", *, eof: bool = False
    ) -> Write:
        call.require_open()
        write = Write(encode_frame(Frame(id=call.id, data=data, eof=eof)), call)
        self._enqueue(write)
        return write

    def written(self, write: Write) -> None:
        write.complete = True
        if write.call is not None:
            self._notify(write.call.changed)

    def _cancel(self, pid: str) -> None:
        # Best effort. The reply has its own ID and needs no waiter.
        frame = Frame(str(next(self._ids)), Method.CANCEL, {"process_id": pid}, True)
        self._enqueue(Write(encode_frame(frame)))

    def feed(self, data: bytes) -> None:
        for frame in self._decoder.push(data):
            if frame.id in self._abandoned:
                self._abandoned.remove(frame.id)
                params = frame.params or {}
                pid = params.get("process_id")
                if (
                    params.get("started") is True
                    and not frame.eof
                    and isinstance(pid, str)
                    and pid
                ):
                    self._cancel(pid)
                continue
            call = self._pending.get(frame.id)
            if call is None:
                continue
            try:
                call.receive(frame)
            except GuestRPCError as exc:
                self.finish(call, exc)
            except (SiloTransportError, StreamOverflowError) as exc:
                self.finish(call, exc, cancel=not frame.eof and bool(call.pid))
            else:
                if frame.eof:
                    self.finish(call)
                elif call.method == Method.PTY_OPEN:
                    self._notify(call.changed)

    def finish(
        self,
        call: Call[Signal],
        error: BaseException | None = None,
        *,
        cancel: bool = False,
    ) -> None:
        if call.done:
            return
        del self._pending[call.id]
        call.done = True
        call.error = error
        self._notify(call.changed)
        if cancel and call.cancellable and call.sent:
            if call.pid:
                self._cancel(call.pid)
            else:
                # A slow spawn can assign its process ID after cancellation.
                self._abandoned.add(call.id)

    def shutdown(self, error: SiloTransportError) -> None:
        self.closed = error
        for call in list(self._pending.values()):
            failure = SiloTransportError(str(error))
            failure.__cause__ = error.__cause__
            self.finish(call, failure)
        self._abandoned.clear()
