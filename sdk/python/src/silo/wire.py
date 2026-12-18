from __future__ import annotations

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


def encode_frame(frame: Frame) -> bytes:
    """Encode frame into [4B BE total][4B BE header_len][JSON header][raw data]."""
    raise NotImplementedError("unimplemented")


def decode_frame_bytes(raw: bytes) -> Frame:
    """Decode one wire-framed message after validating frame length bounds."""
    raise NotImplementedError("unimplemented")


class FrameDecoder:
    """Incremental streaming decoder for back-to-back binary frames."""

    def push(self, chunk: bytes) -> list[Frame]:
        raise NotImplementedError("unimplemented")

    def reset(self) -> None:
        raise NotImplementedError("unimplemented")
