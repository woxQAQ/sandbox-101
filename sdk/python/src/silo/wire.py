from __future__ import annotations

import json
import struct
from dataclasses import dataclass
from typing import Any

from .errors import SiloTransportError

MAX_FRAME_SIZE = 8 << 20
CHUNK_SIZE = 64 << 10


@dataclass(slots=True)
class Frame:
    id: str = ""
    method: str = ""
    params: dict[str, Any] | None = None
    eof: bool = False
    error: str = ""
    data: bytes = b""


def encode_frame(frame: Frame) -> bytes:
    header_obj: dict[str, Any] = {}
    if frame.id:
        header_obj["id"] = frame.id
    if frame.method:
        header_obj["method"] = frame.method
    if frame.params is not None:
        header_obj["params"] = frame.params
    if frame.eof:
        header_obj["eof"] = True
    if frame.error:
        header_obj["error"] = frame.error
    header_bytes = json.dumps(
        header_obj,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    data = frame.data or b""
    total = 4 + len(header_bytes) + len(data)
    if total < 6 or total > MAX_FRAME_SIZE:
        raise SiloTransportError(f"invalid frame size {total}")
    return struct.pack(">II", total, len(header_bytes)) + header_bytes + data


def decode_frame_bytes(raw: bytes) -> tuple[Frame, int]:
    if len(raw) < 4:
        raise SiloTransportError("truncated frame length prefix")
    (total,) = struct.unpack(">I", raw[:4])
    if total < 6 or total > MAX_FRAME_SIZE:
        raise SiloTransportError(f"invalid frame size {total}")
    needed = 4 + total
    if len(raw) < needed:
        raise SiloTransportError("truncated frame payload")
    (header_len,) = struct.unpack(">I", raw[4:8])
    if header_len < 2 or header_len > total - 4:
        raise SiloTransportError(f"invalid frame header length {header_len}")
    header_slice = raw[8 : 8 + header_len]
    try:
        header = json.loads(header_slice.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SiloTransportError(f"invalid frame JSON header: {exc}") from exc
    if not isinstance(header, dict):
        raise SiloTransportError("frame header must be a JSON object")
    data = bytes(raw[8 + header_len : needed])
    params = header.get("params")
    if params is not None and not isinstance(params, dict):
        raise SiloTransportError("frame params must be an object")
    return (
        Frame(
            id=str(header.get("id", "")),
            method=str(header.get("method", "")),
            params=params,
            eof=bool(header.get("eof", False)),
            error=str(header.get("error", "")),
            data=data,
        ),
        needed,
    )


class FrameDecoder:
    """Incremental byte-stream decoder for length-prefixed sandbox-v1 frames."""

    def __init__(self, initial: bytes = b"") -> None:
        self._buf = bytearray(initial)

    def feed(self, chunk: bytes) -> list[Frame]:
        if chunk:
            self._buf.extend(chunk)
        return self.drain()

    def pop_one(self) -> Frame | None:
        if len(self._buf) < 4:
            return None
        (total,) = struct.unpack(">I", self._buf[:4])
        if total < 6 or total > MAX_FRAME_SIZE:
            raise SiloTransportError(f"invalid frame size {total}")
        needed = 4 + total
        if len(self._buf) < needed:
            return None
        frame, consumed = decode_frame_bytes(bytes(self._buf[:needed]))
        del self._buf[:consumed]
        return frame

    def drain(self) -> list[Frame]:
        frames: list[Frame] = []
        while (frame := self.pop_one()) is not None:
            frames.append(frame)
        return frames

    def has_partial(self) -> bool:
        return len(self._buf) > 0
