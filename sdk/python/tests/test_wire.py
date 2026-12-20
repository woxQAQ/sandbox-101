import json
import struct
from pathlib import Path

import pytest

from silo.wire import (
    MAX_CHUNK_BYTES,
    MAX_FRAME_BYTES,
    Frame,
    FrameDecoder,
    decode_frame_bytes,
    encode_frame,
)

FIXTURE = Path(__file__).resolve().parents[3] / "protocol/testdata/wire_v1_golden.json"
GOLDEN = json.loads(FIXTURE.read_text(encoding="utf-8"))
VALID = GOLDEN["canonical_encode"] + GOLDEN["decode_equivalence"]


def expected(case):
    fields = case["frame"].copy()
    return Frame(data=bytes.fromhex(fields.pop("data_hex", "")), **fields)


@pytest.mark.parametrize("case", VALID, ids=lambda case: case["name"])
def test_shared_wire(case):
    wire = bytes.fromhex(case["wire_hex"])
    frame = expected(case)
    assert decode_frame_bytes(wire) == frame
    if case in GOLDEN["canonical_encode"]:
        assert encode_frame(frame) == wire
    else:
        assert decode_frame_bytes(encode_frame(frame)) == frame


@pytest.mark.parametrize("case", GOLDEN["invalid_wire"], ids=lambda case: case["name"])
def test_invalid_wire(case):
    with pytest.raises(ValueError):
        decode_frame_bytes(bytes.fromhex(case["wire_hex"]))


def test_fragmented_and_coalesced_frames():
    stream = b"".join(bytes.fromhex(case["wire_hex"]) for case in VALID)
    frames = [expected(case) for case in VALID]
    decoder = FrameDecoder()
    assert [f for b in stream for f in decoder.push(bytes([b]))] == frames
    assert decoder.push(stream[:-1]) == frames[:-1]
    assert decoder.push(b"") == []
    assert decoder.push(stream[-1:] + stream) == [frames[-1], *frames]
    with pytest.raises(ValueError):
        decode_frame_bytes(stream)


def test_reject_prefix_before_payload_and_reset_partial_frame():
    decoder = FrameDecoder()
    for prefix in (struct.pack(">I", MAX_FRAME_BYTES + 1), struct.pack(">II", 100, 97)):
        assert decoder.push(prefix[:-1]) == []
        with pytest.raises(ValueError):
            decoder.push(prefix[-1:])
        decoder.reset()
    assert decoder.push(encode_frame(Frame(data=b"partial"))[:-1]) == []
    decoder.reset()
    assert decoder.push(encode_frame(Frame())) == [Frame()]


def wire_header(header, size=0):
    return struct.pack(">II", 4 + len(header) + size, len(header)) + header


@pytest.mark.parametrize(
    "header",
    [
        b"[]",
        b"null",
        b"{}{}",
        b'{"id":"\xff"}',
        b'{"id":1}',
        b'{"method":false}',
        b'{"params":[]}',
        b'{"params":{"n":NaN}}',
        b'{"eof":1}',
        b'{"error":{}}',
    ],
)
def test_invalid_header(header):
    wire = wire_header(header)
    with pytest.raises(ValueError):
        decode_frame_bytes(wire)
    with pytest.raises(ValueError):
        FrameDecoder().push(wire)


@pytest.mark.parametrize("field", ["id", "method"])
def test_utf8_byte_limits(field):
    value = "é" * 64
    frame = Frame(**{field: value})
    assert decode_frame_bytes(encode_frame(frame)) == frame
    with pytest.raises(ValueError):
        encode_frame(Frame(**{field: value + "x"}))
    with pytest.raises(ValueError):
        decode_frame_bytes(wire_header(json.dumps({field: value + "x"}).encode()))


def test_preserve_explicit_param_values():
    params = {"recursive": False, "env": {"EMPTY": ""}, "offset": 0}
    frame = Frame(method="fs_rm", params=params)
    assert decode_frame_bytes(encode_frame(frame)) == frame
    with pytest.raises(ValueError):
        encode_frame(Frame(params={"offset": float("nan")}))


def test_payload_limits_depend_on_method():
    chunk = Frame(data=bytes(MAX_CHUNK_BYTES))
    assert decode_frame_bytes(encode_frame(chunk)) == chunk
    with pytest.raises(ValueError):
        encode_frame(Frame(data=chunk.data + b"x"))
    prefix = wire_header(b"{}", MAX_CHUNK_BYTES + 1)
    with pytest.raises(ValueError):
        FrameDecoder().push(prefix)
    with pytest.raises(ValueError):
        decode_frame_bytes(prefix + chunk.data + b"x")

    request = Frame(method="fs_write")
    request.data = bytes(MAX_FRAME_BYTES + 4 - len(encode_frame(request)))
    assert decode_frame_bytes(encode_frame(request)) == request
    request.data += b"x"
    with pytest.raises(ValueError):
        encode_frame(request)
