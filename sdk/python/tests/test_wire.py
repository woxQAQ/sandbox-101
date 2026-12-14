from __future__ import annotations

import json
from pathlib import Path

import pytest

from silo.errors import SiloTransportError
from silo.wire import Frame, FrameDecoder, decode_frame_bytes, encode_frame

GOLDEN_PATH = Path(__file__).resolve().parents[3] / "protocol" / "testdata" / "wire_v1_golden.json"


def _frame_from_spec(spec: dict) -> Frame:
    return Frame(
        id=spec.get("id", ""),
        method=spec.get("method", ""),
        params=spec.get("params"),
        eof=bool(spec.get("eof", False)),
        error=spec.get("error", ""),
        data=bytes.fromhex(spec.get("data_hex", "")),
    )


def test_shared_golden_wire_vectors() -> None:
    fixture = json.loads(GOLDEN_PATH.read_text(encoding="utf-8"))

    for case in fixture["canonical_encode"]:
        want = bytes.fromhex(case["wire_hex"])
        frame = _frame_from_spec(case["frame"])
        encoded = encode_frame(frame)
        assert encoded == want, f"encode mismatch for {case['name']}"
        decoded, consumed = decode_frame_bytes(want)
        assert consumed == len(want)
        assert decoded == frame, f"decode mismatch for {case['name']}"

    for case in fixture["decode_equivalence"]:
        wire = bytes.fromhex(case["wire_hex"])
        want = _frame_from_spec(case["frame"])
        decoded, consumed = decode_frame_bytes(wire)
        assert consumed == len(wire)
        assert decoded == want, f"decode_equiv mismatch for {case['name']}"

    for case in fixture["invalid_wire"]:
        wire = bytes.fromhex(case["wire_hex"])
        with pytest.raises(SiloTransportError):
            decode_frame_bytes(wire)


def test_incremental_frame_decoder_single_byte_chunks() -> None:
    f1 = Frame(id="1", method="ping", eof=True, data=b"\x00\x01")
    f2 = Frame(id="2", params={"ok": True}, eof=True)
    stream = encode_frame(f1) + encode_frame(f2)
    dec = FrameDecoder()
    got: list[Frame] = []
    for i in range(len(stream)):
        got.extend(dec.feed(stream[i : i + 1]))
    assert got == [f1, f2]
    assert not dec.has_partial()
