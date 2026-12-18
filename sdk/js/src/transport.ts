import type { Socket } from "node:net";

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
export function openUpgrade(req: UpgradeRequest): Promise<UpgradedStream> {
  throw new Error("unimplemented");
}
