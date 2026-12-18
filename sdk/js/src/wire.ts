export const PROTOCOL_VERSION = 1;
export const MAX_FRAME_BYTES = 8 * 1024 * 1024;
export const MAX_CHUNK_BYTES = 64 * 1024;
export const MIN_FRAME_TOTAL_BYTES = 6;
export const MIN_HEADER_BYTES = 2;
export const MAX_REQUEST_ID_LEN = 128;
export const MAX_METHOD_LEN = 128;

export const WorkloadMethod = {
  Info: "info",
  Exec: "exec",
  PTYOpen: "pty_open",
  PTYResize: "pty_resize",
  ProcPS: "proc_ps",
  ProcKill: "proc_kill",
  ProcLogs: "proc_logs",
  ProcAttach: "proc_attach",
  SessionCreate: "session_create",
  SessionList: "session_list",
  SessionRemove: "session_rm",
  FSRead: "fs_read",
  FSWrite: "fs_write",
  FSStat: "fs_stat",
  FSList: "fs_list",
  FSMkdir: "fs_mkdir",
  FSRm: "fs_rm",
  FSRename: "fs_rename",
  Cancel: "cancel",
  PortForward: "port_forward",
} as const;

export type WorkloadMethod = (typeof WorkloadMethod)[keyof typeof WorkloadMethod];

export interface Frame {
  id?: string;
  method?: string;
  params?: Record<string, unknown>;
  eof?: boolean;
  error?: string;
  data?: Uint8Array;
}

const utf8 = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function isObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// Only the five header fields cross the JSON boundary. Data always follows it.
function headerFields(frame: Frame, dataSize: number): Frame {
  const { id = "", method = "", params, eof = false, error = "" } = frame;
  if (typeof id !== "string" || Buffer.byteLength(id) > MAX_REQUEST_ID_LEN) {
    throw new Error("invalid frame id");
  }
  if (typeof method !== "string" || Buffer.byteLength(method) > MAX_METHOD_LEN) {
    throw new Error("invalid frame method");
  }
  if (params != null && !isObject(params)) throw new Error("invalid frame params");
  if (typeof eof !== "boolean" || typeof error !== "string") {
    throw new Error("invalid frame status");
  }
  if (!method && dataSize > MAX_CHUNK_BYTES) throw new Error("continuation chunk too large");

  const header: Frame = {};
  if (id) header.id = id;
  if (method) header.method = method;
  if (params && Object.keys(params).length) header.params = params;
  if (eof) header.eof = eof;
  if (error) header.error = error;
  return header;
}

/** Encode [4B BE total][4B BE header_len][JSON header][raw data]. */
export function encodeFrame(frame: Frame): Uint8Array {
  const { data } = frame;
  const size = data?.length ?? 0;
  const fields = headerFields(frame, size);
  const header = Buffer.from(JSON.stringify(fields, (_, value) => {
    if (typeof value === "number" && !Number.isFinite(value)) {
      throw new Error("non-finite JSON number");
    }
    return value;
  }));
  const total = 4 + header.length + size;
  if (total > MAX_FRAME_BYTES) throw new Error("frame too large");
  const bytes = new Uint8Array(4 + total);
  const prefix = new DataView(bytes.buffer);
  prefix.setUint32(0, total);
  prefix.setUint32(4, header.length);
  bytes.set(header, 8);
  if (data) bytes.set(data, 8 + header.length);
  return bytes;
}

function readTotal(prefix: DataView): number {
  const total = prefix.getUint32(0);
  if (total < MIN_FRAME_TOTAL_BYTES || total > MAX_FRAME_BYTES) {
    throw new Error("invalid frame length");
  }
  return total;
}

function headerEnd(prefix: DataView, total: number): number {
  const size = prefix.getUint32(4);
  if (size < MIN_HEADER_BYTES || size > total - 4) throw new Error("invalid header length");
  return 8 + size;
}

function decodeHeader(bytes: Uint8Array, dataSize: number): Frame {
  const fields: unknown = JSON.parse(utf8.decode(bytes));
  if (!isObject(fields)) throw new Error("expected JSON object");
  return headerFields(fields, dataSize);
}

/** Decode exactly one complete frame. */
export function decodeFrameBytes(bytes: Uint8Array): Frame {
  const prefix = new DataView(bytes.buffer, bytes.byteOffset, bytes.length);
  const total = readTotal(prefix);
  if (bytes.length !== 4 + total) throw new Error("incomplete frame or trailing bytes");
  const end = headerEnd(prefix, total);
  const frame = decodeHeader(bytes.subarray(8, end), bytes.length - end);
  if (end < bytes.length) frame.data = new Uint8Array(bytes.subarray(end));
  return frame;
}

/** Incremental streaming decoder for back-to-back binary frames. */
export class FrameDecoder {
  #buffer = new Uint8Array(8);
  #used = 0;
  #target = 4;
  #total = 0;
  #headerEnd = 0;
  #frame?: Frame;

  push(chunk: Uint8Array): Frame[] {
    const frames: Frame[] = [];
    let offset = 0;
    while (offset < chunk.length) {
      const count = Math.min(this.#target - this.#used, chunk.length - offset);
      const needed = this.#used + count;
      // Grow with received bytes, never with an untrusted length alone.
      if (needed > this.#buffer.length) {
        const capacity = Math.min(MAX_FRAME_BYTES + 4, Math.max(needed, this.#buffer.length * 2));
        const next = new Uint8Array(capacity);
        next.set(this.#buffer.subarray(0, this.#used));
        this.#buffer = next;
      }
      this.#buffer.set(chunk.subarray(offset, offset + count), this.#used);
      offset += count;
      this.#used = needed;
      if (this.#used < this.#target) break;

      if (this.#target === 4) {
        this.#total = readTotal(new DataView(this.#buffer.buffer));
        this.#target = 8;
      } else if (this.#target === 8) {
        this.#headerEnd = headerEnd(new DataView(this.#buffer.buffer), this.#total);
        this.#target = this.#headerEnd;
      } else if (!this.#frame) {
        const size = this.#total + 4 - this.#headerEnd;
        this.#frame = decodeHeader(this.#buffer.subarray(8, this.#headerEnd), size);
        this.#target += size;
      }

      if (this.#frame && this.#used === this.#target) {
        if (this.#used > this.#headerEnd) {
          this.#frame.data = this.#buffer.slice(this.#headerEnd, this.#used);
        }
        frames.push(this.#frame);
        this.reset();
      }
    }
    return frames;
  }

  reset(): void {
    if (this.#buffer.length > MAX_CHUNK_BYTES * 2) this.#buffer = new Uint8Array(8);
    this.#used = 0;
    this.#target = 4;
    this.#frame = undefined;
  }
}
