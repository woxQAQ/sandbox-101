import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { SiloTransportError } from "../src/errors.ts";
import { FrameDecoder, decodeFrameBytes, encodeFrame, type Frame } from "../src/wire.ts";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const GOLDEN_PATH = path.resolve(__dirname, "../../../protocol/testdata/wire_v1_golden.json");

function fromHex(hex: string): Uint8Array {
  if (!hex) return new Uint8Array(0);
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function toHex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

interface GoldenSpec {
  id?: string;
  method?: string;
  params?: Record<string, unknown>;
  eof?: boolean;
  error?: string;
  data_hex?: string;
}

function toFrame(spec: GoldenSpec): Frame {
  const frame: Frame = {
    id: spec.id ?? "",
    method: spec.method ?? "",
    eof: Boolean(spec.eof),
    error: spec.error ?? "",
    data: fromHex(spec.data_hex ?? ""),
  };
  if (spec.params !== undefined) {
    frame.params = spec.params;
  }
  return frame;
}

test("shared golden wire vectors (Node & Bun)", () => {
  const fixture = JSON.parse(fs.readFileSync(GOLDEN_PATH, "utf-8")) as {
    canonical_encode: Array<{ name: string; frame: GoldenSpec; wire_hex: string }>;
    decode_equivalence: Array<{ name: string; frame: GoldenSpec; wire_hex: string }>;
    invalid_wire: Array<{ name: string; wire_hex: string }>;
  };

  for (const tc of fixture.canonical_encode) {
    const want = fromHex(tc.wire_hex);
    const frame = toFrame(tc.frame);
    const encoded = encodeFrame(frame);
    assert.equal(toHex(encoded), tc.wire_hex, `encode mismatch for ${tc.name}`);
    const { frame: decoded, consumed } = decodeFrameBytes(want);
    assert.equal(consumed, want.length);
    assert.deepEqual(decoded, frame, `decode mismatch for ${tc.name}`);
  }

  for (const tc of fixture.decode_equivalence) {
    const wire = fromHex(tc.wire_hex);
    const want = toFrame(tc.frame);
    const { frame: decoded, consumed } = decodeFrameBytes(wire);
    assert.equal(consumed, wire.length);
    assert.deepEqual(decoded, want, `decode_equiv mismatch for ${tc.name}`);
  }

  for (const tc of fixture.invalid_wire) {
    const wire = fromHex(tc.wire_hex);
    assert.throws(() => decodeFrameBytes(wire), SiloTransportError, `expected error for ${tc.name}`);
  }
});

test("incremental FrameDecoder handles 1-byte chunks", () => {
  const f1: Frame = { id: "1", method: "ping", eof: true, data: new Uint8Array([0, 1]) };
  const f2: Frame = { id: "2", params: { ok: true }, eof: true, data: new Uint8Array(0) };
  const b1 = encodeFrame(f1);
  const b2 = encodeFrame(f2);
  const stream = new Uint8Array(b1.length + b2.length);
  stream.set(b1, 0);
  stream.set(b2, b1.length);

  const dec = new FrameDecoder();
  const got: Frame[] = [];
  for (let i = 0; i < stream.length; i++) {
    got.push(...dec.feed(stream.subarray(i, i + 1)));
  }
  assert.equal(got.length, 2);
  assert.equal(got[0]?.id, "1");
  assert.deepEqual(got[0]?.data, new Uint8Array([0, 1]));
  assert.equal(got[1]?.id, "2");
  assert.deepEqual(got[1]?.params, { ok: true });
  assert.equal(dec.hasPartial(), false);
});
