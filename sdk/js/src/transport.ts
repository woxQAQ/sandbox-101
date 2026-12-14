import net from "node:net";
import tls from "node:tls";
import { SiloAPIError, SiloTransportError } from "./errors.ts";

const MAX_HEADER_BYTES = 64 << 10;
const textEncoder = new TextEncoder();
const latin1Decoder = new TextDecoder("latin1");
const utf8Decoder = new TextDecoder("utf-8");

export interface TLSOptions {
  ca?: string | Uint8Array | Array<string | Uint8Array>;
  cert?: string | Uint8Array;
  key?: string | Uint8Array;
  rejectUnauthorized?: boolean;
  servername?: string;
}

export interface UpgradedSocket {
  readonly socket: net.Socket;
  readonly head: Uint8Array;
}

export function parseShouldRetry(value: string | null | undefined): boolean | null {
  if (!value) return null;
  const v = value.trim().toLowerCase();
  if (v === "true") return true;
  if (v === "false") return false;
  return null;
}

export function parseRetryAfter(value: string | null | undefined): number | null {
  if (!value) return null;
  const n = Number(value.trim());
  return Number.isFinite(n) ? n : null;
}

export function buildAPIError(
  statusCode: number,
  headers: Record<string, string | undefined>,
  body: Uint8Array,
): SiloAPIError {
  const lower: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) {
    if (v !== undefined) lower[k.toLowerCase()] = v;
  }
  const shouldRetry = parseShouldRetry(lower["should-retry"]);
  const retryAfter = parseRetryAfter(lower["retry-after"]);
  let code = "";
  let message = "";
  if (body.length > 0) {
    try {
      const parsed = JSON.parse(utf8Decoder.decode(body.subarray(0, 1 << 20))) as Record<string, unknown>;
      if (parsed && typeof parsed === "object") {
        if (typeof parsed.code === "string") code = parsed.code;
        if (typeof parsed.message === "string") message = parsed.message;
      }
    } catch {
      // Ignore non-JSON error bodies.
    }
  }
  return new SiloAPIError({ statusCode, code, message, shouldRetry, retryAfter });
}

function concatBytes(a: Uint8Array, b: Uint8Array): Uint8Array {
  if (a.length === 0) return b.slice();
  if (b.length === 0) return a;
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

function findHeaderEnd(buf: Uint8Array): number {
  for (let i = 0; i + 3 < buf.length; i++) {
    if (buf[i] === 13 && buf[i + 1] === 10 && buf[i + 2] === 13 && buf[i + 3] === 10) {
      return i;
    }
  }
  return -1;
}

function parseHTTPHead(raw: Uint8Array): { statusCode: number; headers: Record<string, string> } {
  const text = latin1Decoder.decode(raw);
  const lines = text.split("\r\n");
  const statusLine = lines[0] ?? "";
  const parts = statusLine.split(" ");
  if (parts.length < 2 || !parts[0]?.startsWith("HTTP/1.")) {
    throw new SiloTransportError(`invalid HTTP status line: ${statusLine}`);
  }
  const statusCode = Number.parseInt(parts[1] ?? "", 10);
  if (!Number.isFinite(statusCode)) {
    throw new SiloTransportError(`invalid HTTP status code: ${parts[1]}`);
  }
  const headers: Record<string, string> = {};
  for (let i = 1; i < lines.length; i++) {
    const line = lines[i] ?? "";
    const idx = line.indexOf(":");
    if (idx === -1) continue;
    headers[line.slice(0, idx).trim().toLowerCase()] = line.slice(idx + 1).trim();
  }
  return { statusCode, headers };
}

/**
 * Opens an upgraded HTTP/1.1 `sandbox-v1` stream directly over `node:net` /
 * `node:tls` (with `allowHalfOpen: true` and `ALPNProtocols: ["http/1.1"]`).
 * Works identically on Node.js >= 20 and Bun >= 1.2 without relying on
 * `node:http` client `'upgrade'` event quirks.
 */
export async function openUpgrade(opts: {
  endpoint: string;
  sandboxId: string;
  token: string;
  tenant?: string;
  tls?: TLSOptions;
  timeoutMs?: number;
  signal?: AbortSignal;
}): Promise<UpgradedSocket> {
  const url = new URL(opts.endpoint);
  if (url.protocol !== "http:" && url.protocol !== "https:") {
    throw new SiloTransportError("HTTP(S) endpoint required");
  }
  const isTLS = url.protocol === "https:";
  const host = url.hostname;
  const port = url.port ? Number.parseInt(url.port, 10) : isTLS ? 443 : 80;
  const basePath = url.pathname.replace(/\/+$/, "");
  const path = `${basePath}/v1/sandboxes/${encodeURIComponent(opts.sandboxId)}/connect`;
  const lines = [
    `GET ${path} HTTP/1.1`,
    `Host: ${url.host}`,
    `Authorization: Bearer ${opts.token}`,
    "Connection: Upgrade",
    "Upgrade: sandbox-v1",
  ];
  if (opts.tenant) {
    lines.push(`X-Tenant-ID: ${opts.tenant}`);
  }
  const requestBytes = textEncoder.encode(`${lines.join("\r\n")}\r\n\r\n`);

  const socket: net.Socket = isTLS
    ? tls.connect({
        host,
        port,
        allowHalfOpen: true,
        ALPNProtocols: ["http/1.1"],
        servername: opts.tls?.servername ?? host,
        ca: opts.tls?.ca as tls.ConnectionOptions["ca"],
        cert: opts.tls?.cert as tls.ConnectionOptions["cert"],
        key: opts.tls?.key as tls.ConnectionOptions["key"],
        rejectUnauthorized: opts.tls?.rejectUnauthorized ?? true,
      })
    : net.connect({
        host,
        port,
        allowHalfOpen: true,
      });

  return await new Promise<UpgradedSocket>((resolve, reject) => {
    let settled = false;
    let buf = new Uint8Array(0);
    let errorStatus: { statusCode: number; headers: Record<string, string>; wantLen: number } | null = null;

    const timeoutMs = opts.timeoutMs ?? 30_000;
    const timer =
      timeoutMs > 0
        ? setTimeout(() => {
            fail(new SiloTransportError("HTTP upgrade handshake timed out"));
          }, timeoutMs)
        : null;

    const onAbort = () => {
      fail(new SiloTransportError("HTTP upgrade aborted"));
    };
    if (opts.signal) {
      if (opts.signal.aborted) {
        onAbort();
        return;
      }
      opts.signal.addEventListener("abort", onAbort, { once: true });
    }

    const cleanup = () => {
      if (timer) clearTimeout(timer);
      opts.signal?.removeEventListener("abort", onAbort);
      socket.removeListener("connect", onConnect);
      socket.removeListener("secureConnect", onConnect);
      socket.removeListener("data", onData);
      socket.removeListener("error", onError);
      socket.removeListener("end", onEnd);
      socket.removeListener("close", onClose);
    };

    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(err);
    };

    const finishError = () => {
      if (!errorStatus) return;
      const body = errorStatus.wantLen > 0 ? buf.subarray(0, errorStatus.wantLen) : buf;
      fail(buildAPIError(errorStatus.statusCode, errorStatus.headers, body));
    };

    const onConnect = () => {
      socket.write(requestBytes);
    };

    const onData = (chunk: Uint8Array) => {
      const bytes = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
      buf = concatBytes(buf, bytes);
      if (errorStatus) {
        if (errorStatus.wantLen >= 0 && buf.length >= errorStatus.wantLen) {
          finishError();
        }
        return;
      }
      const sep = findHeaderEnd(buf);
      if (sep === -1) {
        if (buf.length > MAX_HEADER_BYTES) {
          fail(new SiloTransportError("HTTP upgrade headers exceed limit"));
        }
        return;
      }
      let parsed: { statusCode: number; headers: Record<string, string> };
      try {
        parsed = parseHTTPHead(buf.subarray(0, sep));
      } catch (err) {
        fail(err instanceof Error ? err : new SiloTransportError(String(err)));
        return;
      }
      const remainder = buf.slice(sep + 4);
      if (parsed.statusCode === 101 && (parsed.headers.upgrade ?? "").toLowerCase() === "sandbox-v1") {
        settled = true;
        cleanup();
        socket.pause();
        resolve({ socket, head: remainder });
        return;
      }
      buf = remainder;
      const cl = parsed.headers["content-length"];
      const wantLen = cl !== undefined ? Math.min(Number.parseInt(cl, 10) || 0, 1 << 20) : -1;
      errorStatus = { statusCode: parsed.statusCode, headers: parsed.headers, wantLen };
      if (wantLen >= 0 && buf.length >= wantLen) {
        finishError();
      }
    };

    const onError = (err: Error) => {
      fail(new SiloTransportError(`upgrade socket error: ${err.message}`));
    };

    const onEnd = () => {
      if (errorStatus) {
        finishError();
      } else {
        fail(new SiloTransportError("EOF during HTTP upgrade handshake"));
      }
    };

    const onClose = () => {
      if (!settled) {
        if (errorStatus) {
          finishError();
        } else {
          fail(new SiloTransportError("socket closed during HTTP upgrade handshake"));
        }
      }
    };

    socket.once(isTLS ? "secureConnect" : "connect", onConnect);
    socket.on("data", onData);
    socket.on("error", onError);
    socket.on("end", onEnd);
    socket.on("close", onClose);
  });
}
