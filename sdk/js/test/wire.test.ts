import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import {
  MAX_CHUNK_BYTES,
  MAX_FRAME_BYTES,
  FrameDecoder,
  decodeFrameBytes,
  encodeFrame,
  type Frame,
} from "../src/wire.ts";

interface Vector {
  name: string;
  wire_hex: string;
  frame: Omit<Frame, "data"> & { data_hex?: string };
}

const fixture = new URL("../../../protocol/testdata/wire_v1_golden.json", import.meta.url);
const golden: {
  canonical_encode: Vector[];
  decode_equivalence: Vector[];
  invalid_wire: Omit<Vector, "frame">[];
} = JSON.parse(readFileSync(fixture, "utf8"));
const valid = [...golden.canonical_encode, ...golden.decode_equivalence]
  .filter(v => v.name === "error_frame" || v.name === "multi_key_and_html_chars");
const invalid = golden.invalid_wire.filter(v => v.name === "truncated_payload");

function expected(vector: Vector): Frame {
  const { data_hex, ...fields } = vector.frame;
  return data_hex ? { ...fields, data: new Uint8Array(Buffer.from(data_hex, "hex")) } : fields;
}

for (const vector of valid) {
  test(vector.name, () => {
    const frame = expected(vector);
    assert.deepEqual(decodeFrameBytes(Buffer.from(vector.wire_hex, "hex")), frame);
    if (golden.canonical_encode.includes(vector)) {
      assert.equal(Buffer.from(encodeFrame(frame)).toString("hex"), vector.wire_hex);
    } else {
      assert.deepEqual(decodeFrameBytes(encodeFrame(frame)), frame);
    }
  });
}

for (const vector of invalid) {
  test(vector.name, () => {
    assert.throws(() => decodeFrameBytes(Buffer.from(vector.wire_hex, "hex")));
  });
}

function prefix(total: number, headerSize?: number): Buffer {
  const bytes = Buffer.alloc(headerSize === undefined ? 4 : 8);
  bytes.writeUInt32BE(total);
  if (headerSize !== undefined) bytes.writeUInt32BE(headerSize, 4);
  return bytes;
}

test("reject bad lengths before payload and reset partial frame", () => {
  const decoder = new FrameDecoder();
  for (const bytes of [prefix(MAX_FRAME_BYTES + 1), prefix(100, 97)]) {
    assert.deepEqual(decoder.push(bytes.subarray(0, -1)), []);
    assert.throws(() => decoder.push(bytes.subarray(-1)));
    decoder.reset();
  }
  const partial = encodeFrame({ data: Buffer.from("partial") }).subarray(0, -1);
  assert.deepEqual(decoder.push(partial), []);
  decoder.reset();
  assert.deepEqual(decoder.push(encodeFrame({})), [{}]);
});

function wireHeader(header: Buffer, size = 0): Buffer {
  return Buffer.concat([prefix(4 + header.length + size, header.length), header]);
}

test("reject malformed UTF-8, JSON and invalid header fields", () => {
  const headers = [
    '[]', 'null', '{}{}', '{"id":1}', '{"method":false}', '{"params":[]}',
    '{"params":{"n":NaN}}', '{"eof":1}', '{"error":{}}',
  ].map(value => Buffer.from(value));
  headers.push(Buffer.from('{"id":"\xff"}', "latin1"));
  for (const header of headers) {
    const wire = wireHeader(header);
    assert.throws(() => decodeFrameBytes(wire));
    assert.throws(() => new FrameDecoder().push(wire));
  }
});

for (const field of ["id", "method"] as const) {
  test(`${field} limits count UTF-8 bytes`, () => {
    const value = "é".repeat(64);
    const frame = { [field]: value };
    assert.deepEqual(decodeFrameBytes(encodeFrame(frame)), frame);
    const tooLong = { [field]: value + "x" };
    assert.throws(() => encodeFrame(tooLong));
    assert.throws(() => decodeFrameBytes(wireHeader(Buffer.from(JSON.stringify(tooLong)))));
  });
}

test("payload limits depend on method", () => {
  const chunk = { data: new Uint8Array(MAX_CHUNK_BYTES) };
  assert.deepEqual(decodeFrameBytes(encodeFrame(chunk)), chunk);
  const oversized = new Uint8Array(MAX_CHUNK_BYTES + 1);
  assert.throws(() => encodeFrame({ data: oversized }));
  const header = wireHeader(Buffer.from("{}"), oversized.length);
  assert.throws(() => new FrameDecoder().push(header));
  assert.throws(() => decodeFrameBytes(Buffer.concat([header, oversized])));

  const method = "fs_write";
  const size = MAX_FRAME_BYTES + 4 - encodeFrame({ method }).length;
  const request = { method, data: new Uint8Array(size) };
  assert.deepEqual(decodeFrameBytes(encodeFrame(request)), request);
  assert.throws(() => encodeFrame({ method, data: new Uint8Array(size + 1) }));
});
