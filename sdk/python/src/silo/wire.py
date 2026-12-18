from __future__ import annotations

import json
import struct
from dataclasses import dataclass
from enum import StrEnum
from typing import Any

PROTOCOL_VERSION = 1
MAX_FRAME_BYTES = 8 * 1024 * 1024
MAX_CHUNK_BYTES = 64 * 1024
MIN_FRAME_TOTAL_BYTES = 6
MIN_HEADER_BYTES = 2
MAX_REQUEST_ID_LEN = 128
MAX_METHOD_LEN = 128


class WorkloadMethod(StrEnum):
    INFO = "info"
    EXEC = "exec"
    PTY_OPEN = "pty_open"
    PTY_RESIZE = "pty_resize"
    PROC_PS = "proc_ps"
    PROC_KILL = "proc_kill"
    PROC_LOGS = "proc_logs"
    PROC_ATTACH = "proc_attach"
    SESSION_CREATE = "session_create"
    SESSION_LIST = "session_list"
    SESSION_REMOVE = "session_rm"
    FS_READ = "fs_read"
    FS_WRITE = "fs_write"
    FS_STAT = "fs_stat"
    FS_LIST = "fs_list"
    FS_MKDIR = "fs_mkdir"
    FS_RM = "fs_rm"
    FS_RENAME = "fs_rename"
    CANCEL = "cancel"
    PORT_FORWARD = "port_forward"


@dataclass(slots=True)
class Frame:
    id: str = ""
    method: str = ""
    params: dict[str, Any] | None = None
    eof: bool = False
    error: str = ""
    data: bytes = b""


def _validate(frame: Frame, size: int) -> None:
    if (
        not isinstance(frame.id, str)
        or len(frame.id.encode()) > MAX_REQUEST_ID_LEN
        or not isinstance(frame.method, str)
        or len(frame.method.encode()) > MAX_METHOD_LEN
        or not isinstance(frame.params, dict | None)
        or not isinstance(frame.eof, bool)
        or not isinstance(frame.error, str)
    ):
        raise ValueError("invalid frame header fields")
    if not frame.method and size > MAX_CHUNK_BYTES:
        raise ValueError("continuation chunk too large")


def encode_frame(frame: Frame) -> bytes:
    """Encode [4B BE total][4B BE header_len][JSON header][raw data]."""
    _validate(frame, len(frame.data))
    fields = {
        "id": frame.id,
        "method": frame.method,
        "params": frame.params,
        "eof": frame.eof,
        "error": frame.error,
    }
    header = json.dumps(
        {key: value for key, value in fields.items() if value},
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode()
    total = 4 + len(header) + len(frame.data)
    if total > MAX_FRAME_BYTES:
        raise ValueError("frame too large")
    return struct.pack(">II", total, len(header)) + header + frame.data


def _total(raw: bytes | bytearray) -> int:
    (total,) = struct.unpack_from(">I", raw)
    if not MIN_FRAME_TOTAL_BYTES <= total <= MAX_FRAME_BYTES:
        raise ValueError("invalid frame length")
    return total


def _header_size(raw: bytes | bytearray, total: int) -> int:
    (size,) = struct.unpack_from(">I", raw, 4)
    if not MIN_HEADER_BYTES <= size <= total - 4:
        raise ValueError("invalid header length")
    return size


def _reject_constant(value: str) -> None:
    raise ValueError("non-finite JSON number")


def _decode_header(raw: bytes | bytearray, data_size: int) -> Frame:
    if not raw.lstrip(b" \r\n\t").startswith(b"{"):
        raise ValueError("expected JSON object")
    header = json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    frame = Frame(
        id=header.get("id", ""),
        method=header.get("method", ""),
        params=header.get("params"),
        eof=header.get("eof", False),
        error=header.get("error", ""),
    )
    _validate(frame, data_size)
    return frame


def decode_frame_bytes(raw: bytes) -> Frame:
    """Decode exactly one complete frame."""
    if len(raw) < 4 or len(raw) != 4 + _total(raw):
        raise ValueError("incomplete frame or trailing bytes")
    end = 8 + _header_size(raw, len(raw) - 4)
    frame = _decode_header(raw[8:end], len(raw) - end)
    frame.data = bytes(raw[end:])
    return frame


class FrameDecoder:
    """Incremental streaming decoder for back-to-back binary frames."""

    def __init__(self) -> None:
        self.reset()

    def push(self, chunk: bytes) -> list[Frame]:
        frames = []
        remaining = memoryview(chunk)
        while remaining:
            count = min(self._target - len(self._buffer), len(remaining))
            self._buffer.extend(remaining[:count])
            remaining = remaining[count:]
            if len(self._buffer) < self._target:
                break

            if self._target == 4:
                self._total = _total(self._buffer)
                self._target = 8
            elif self._target == 8:
                self._target = 8 + _header_size(self._buffer, self._total)
            elif self._frame is None:
                self._header_end = self._target
                size = self._total + 4 - self._header_end
                self._frame = _decode_header(self._buffer[8:], size)
                self._target += size

            if self._frame is not None and len(self._buffer) == self._target:
                payload = memoryview(self._buffer)[self._header_end :]
                self._frame.data = bytes(payload)
                frames.append(self._frame)
                self.reset()
        return frames

    def reset(self) -> None:
        self._buffer = bytearray()
        self._target = 4
        self._frame: Frame | None = None
