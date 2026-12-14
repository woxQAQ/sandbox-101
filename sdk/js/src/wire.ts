import { SiloTransportError } from "./errors.ts";

export const MAX_FRAME_SIZE = 8 << 20;
export const CHUNK_SIZE = 64 << 10;

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { fatal: true });

export interface Frame {
  id?: string;
  method?: string;
  params?: Record<string, unknown>;
  eof?: boolean;
  error?: string;
  data?: Uint8Array;
}

export function encodeFrame(frame: Frame): Uint8Array {
  const headerObj: Record<string, unknown> = {};
  if (frame.id) headerObj.id = frame.id;
  if (frame.method) headerObj.method = frame.method;
  if (frame.params !== undefined) headerObj.params = frame.params;
  if (frame.eof) headerObj.eof = true;
  if (frame.error) headerObj.error = frame.error;

  const headerBytes = encoder.encode(JSON.stringify(headerObj));
  const data = frame.data ?? new Uint8Array(0);
  const total = 4 + headerBytes.length + data.length;
  if (total < 6 || total > MAX_FRAME_SIZE) {
    throw new SiloTransportError(`invalid frame size ${total}`);
  }
  const out = new Uint8Array(4 + total);
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  view.setUint32(0, total, false);
  view.setUint32(4, headerBytes.length, false);
  out.set(headerBytes, 8);
  if (data.length > 0) {
    out.set(data, 8 + headerBytes.length);
  }
  return out;
}

export function decodeFrameBytes(raw: Uint8Array): { frame: Frame; consumed: number } {
  if (raw.length < 4) {
    throw new SiloTransportError("truncated frame length prefix");
  }
  const view = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  const total = view.getUint32(0, false);
  if (total < 6 || total > MAX_FRAME_SIZE) {
    throw new SiloTransportError(`invalid frame size ${total}`);
  }
  const needed = 4 + total;
  if (raw.length < needed) {
    throw new SiloTransportError("truncated frame payload");
  }
  const headerLen = view.getUint32(4, false);
  if (headerLen < 2 || headerLen > total - 4) {
    throw new SiloTransportError(`invalid frame header length ${headerLen}`);
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(decoder.decode(raw.subarray(8, 8 + headerLen)));
  } catch (err) {
    throw new SiloTransportError(`invalid frame JSON header: ${String(err)}`);
  }
  if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
    throw new SiloTransportError("frame header must be a JSON object");
  }
  const obj = parsed as Record<string, unknown>;
  if (obj.params !== undefined && (obj.params === null || typeof obj.params !== "object" || Array.isArray(obj.params))) {
    throw new SiloTransportError("frame params must be an object");
  }
  const data = raw.slice(8 + headerLen, needed);
  const frame: Frame = {
    id: typeof obj.id === "string" ? obj.id : "",
    method: typeof obj.method === "string" ? obj.method : "",
    eof: Boolean(obj.eof),
    error: typeof obj.error === "string" ? obj.error : "",
    data,
  };
  if (obj.params !== undefined) {
    frame.params = obj.params as Record<string, unknown>;
  }
  return { frame, consumed: needed };
}

export class FrameDecoder {
  private buf: Uint8Array;

  constructor(initial: Uint8Array = new Uint8Array(0)) {
    this.buf = initial.length > 0 ? initial.slice() : new Uint8Array(0);
  }

  feed(chunk: Uint8Array): Frame[] {
    if (chunk.length > 0) {
      const next = new Uint8Array(this.buf.length + chunk.length);
      next.set(this.buf, 0);
      next.set(chunk, this.buf.length);
      this.buf = next;
    }
    return this.drain();
  }

  popOne(): Frame | null {
    if (this.buf.length < 4) {
      return null;
    }
    const view = new DataView(this.buf.buffer, this.buf.byteOffset, this.buf.byteLength);
    const total = view.getUint32(0, false);
    if (total < 6 || total > MAX_FRAME_SIZE) {
      throw new SiloTransportError(`invalid frame size ${total}`);
    }
    const needed = 4 + total;
    if (this.buf.length < needed) {
      return null;
    }
    const { frame, consumed } = decodeFrameBytes(this.buf.subarray(0, needed));
    this.buf = this.buf.slice(consumed);
    return frame;
  }

  drain(): Frame[] {
    const out: Frame[] = [];
    for (;;) {
      const frame = this.popOne();
      if (frame === null) {
        break;
      }
      out.push(frame);
    }
    return out;
  }

  takeRemainder(): Uint8Array {
    const rest = this.buf;
    this.buf = new Uint8Array(0);
    return rest;
  }

  hasPartial(): boolean {
    return this.buf.length > 0;
  }
}
