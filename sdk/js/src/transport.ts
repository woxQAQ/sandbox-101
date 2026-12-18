import { request as httpRequest, type IncomingMessage } from "node:http";
import { request as httpsRequest } from "node:https";
import type { Socket } from "node:net";
import { responseError, SiloAPIError, SiloTransportError } from "./errors.ts";

export const UPGRADE_PROTOCOL = "silo-v1";
export const HEADER_IDEMPOTENCY_KEY = "Idempotency-Key";
export const HEADER_REQUEST_ID = "X-Request-Id";
export const HEADER_STREAM_STATUS = "X-Silo-Stream-Status";
export const HEADER_PORT_STATUS = "X-Silo-Port-Status";
export const STREAM_STATUS_READY = "ready";
export const PORT_STATUS_READY = "ready";
export const PORT_STATUS_REFUSED = "refused";

export interface TLSOptions {
  ca?: string | Uint8Array | Array<string | Uint8Array>;
  cert?: string | Uint8Array;
  key?: string | Uint8Array;
  rejectUnauthorized?: boolean;
  servername?: string;
}

export interface UpgradeRequest {
  url: string;
  token: string;
  headers?: Record<string, string>;
  timeoutMs?: number;
  tls?: TLSOptions;
  signal?: AbortSignal;
}

export interface UpgradedStream {
  socket: Socket;
  head: Uint8Array;
  headers: Record<string, string>;
}

/**
 * Performs an HTTP/1.1 Upgrade: silo-v1 handshake for OpenSession or OpenPort
 * and returns the raw hijacked socket, any buffered head bytes, and normalized
 * lowercase response headers.
 */
export async function openUpgrade(req: UpgradeRequest): Promise<UpgradedStream> {
  const url = endpointURL(req.url, req.tls);
  const headers: Record<string, string> = {};
  for (const [name, value] of Object.entries(req.headers ?? {})) {
    if (/^(host|authorization|connection|upgrade|content-length|transfer-encoding|expect)$/i.test(name)) {
      throw new SiloTransportError("Reserved upgrade header");
    }
    headers[name] = value;
  }
  headers.Authorization = authorization(req.token);
  headers.Connection = "Upgrade";
  headers.Upgrade = UPGRADE_PROTOCOL;
  return exchange({
    url, method: "GET", headers, tls: req.tls,
    signal: deadline(req.signal, req.timeoutMs), upgrade: true,
  });
}

export function endpointURL(value: string, tls?: TLSOptions): URL {
  if (!/^https?:\/\/[^/@?#]+(?:[/?]|$)/i.test(value) || /[\\#\s\x00-\x1f]/.test(value) || !URL.canParse(value)) {
    throw new SiloTransportError("Invalid Silo URL");
  }
  const url = new URL(value);
  if (tls && url.protocol !== "https:") throw new SiloTransportError("TLS requires HTTPS");
  return url;
}

export function authorization(token: string): string {
  if (typeof token !== "string" || !/^[!-~]+$/.test(token)) {
    throw new SiloTransportError("Invalid capability token");
  }
  return "Bearer " + token;
}

export function deadline(signal?: AbortSignal, timeoutMs?: number): AbortSignal | undefined {
  if (timeoutMs === undefined || timeoutMs === 0) return signal;
  const timeout = AbortSignal.timeout(timeoutMs);
  return signal ? AbortSignal.any([signal, timeout]) : timeout;
}

function pem(value: string | Uint8Array): string | Buffer {
  return typeof value === "string" ? value : Buffer.from(value);
}

function tlsOptions({ ca, cert, key, servername, rejectUnauthorized = true }: TLSOptions = {}) {
  return {
    ca: Array.isArray(ca) ? ca.map(pem) : ca && pem(ca),
    cert: cert && pem(cert),
    key: key && pem(key),
    servername,
    rejectUnauthorized,
    ALPNProtocols: ["http/1.1"],
  };
}

interface Exchange {
  url: URL;
  method: string;
  headers: Record<string, string>;
  signal?: AbortSignal;
  body?: string;
  socketPath?: string;
  tls?: TLSOptions;
  fetch?: typeof globalThis.fetch;
  upgrade?: boolean;
  discard?: boolean;
}

async function decode(status: number, stream: AsyncIterable<Uint8Array> | null, req: Exchange) {
  const chunks: Buffer[] = [];
  let size = 0;
  if (stream) {
    for await (const chunk of stream) {
      size += chunk.length;
      if (size > 32 * 1024 * 1024) throw new SiloTransportError("Silo response too large");
      chunks.push(Buffer.from(chunk));
    }
  }
  const ok = status >= 200 && status < 300;
  if (ok && req.discard) return;
  // Go encodes nil slices as null, including a sandbox's offline policy.
  const value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks)),
    (key, item) => item === null && ["allowed_hosts", "images", "sandboxes", "snapshots"].includes(key) ? [] : item);
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new SiloTransportError("Invalid Silo response");
  }
  if (!ok) throw responseError(status, value);
  return value;
}

function upgradeHeaders(res: IncomingMessage): Record<string, string> {
  const headers: Record<string, string> = Object.create(null);
  for (let i = 0; i < res.rawHeaders.length; i += 2) {
    const key = res.rawHeaders[i]!.toLowerCase();
    const value = res.rawHeaders[i + 1]!;
    headers[key] = key in headers ? headers[key] + ", " + value : value;
  }
  if (res.statusCode !== 101 || res.httpVersion !== "1.1" ||
      !headers.connection?.toLowerCase().split(",").some(token => token.trim() === "upgrade") ||
      headers.upgrade?.toLowerCase() !== UPGRADE_PROTOCOL) {
    throw new SiloTransportError("Invalid Silo upgrade");
  }
  return headers;
}

// A fresh connection excludes implicit replays of keyed writes on stale sockets.
function direct(req: Exchange): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const secure = req.url.protocol === "https:";
    const request = (secure ? httpsRequest : httpRequest)(req.url, {
      ...(secure ? tlsOptions(req.tls) : {}),
      socketPath: req.socketPath,
      method: req.method,
      agent: false,
      headers: req.headers,
    });
    const abort = () => {
      request.destroy();
      reject(req.signal?.reason);
    };
    const detach = () => req.signal?.removeEventListener("abort", abort);
    req.signal?.addEventListener("abort", abort, { once: true });
    request.once("error", err => {
      detach();
      reject(err);
    });
    request.once("response", res => {
      const status = res.statusCode!;
      if (status < 400 && (req.upgrade || status < 200 || status >= 300)) {
        detach();
        res.destroy();
        reject(new SiloTransportError("Unexpected HTTP response"));
        return;
      }
      decode(status, res, req).then(resolve, reject).finally(detach);
    });
    request.once("upgrade", (res, socket, head) => {
      detach();
      try {
        if (!req.upgrade || req.signal?.aborted) throw new SiloTransportError("Unexpected upgrade");
        const headers = upgradeHeaders(res);
        socket.allowHalfOpen = true;
        resolve({ socket, head, headers });
      } catch (err) {
        socket.destroy();
        reject(err);
      }
    });
    request.end(req.body);
  });
}

export function exchange(req: Exchange & { upgrade: true }): Promise<UpgradedStream>;
export function exchange<T>(req: Exchange): Promise<T>;
export async function exchange(req: Exchange): Promise<unknown> {
  req.signal?.throwIfAborted();
  try {
    if (!req.fetch) return await direct(req);
    const response = await req.fetch(req.url.href, {
      method: req.method, headers: { ...req.headers }, body: req.body,
      signal: req.signal, redirect: "manual",
    });
    return await decode(response.status, response.body, req);
  } catch (err) {
    req.signal?.throwIfAborted();
    if (err instanceof SiloAPIError) throw err;
    throw new SiloTransportError("Silo HTTP exchange failed");
  }
}
