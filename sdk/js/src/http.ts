import { setTimeout as sleep } from "node:timers/promises";
import { RetryPolicy, SiloTransportError } from "./errors.ts";
import {
  authorization, deadline, endpointURL, exchange, HEADER_IDEMPOTENCY_KEY, HEADER_REQUEST_ID,
  openUpgrade, type UpgradedStream,
} from "./transport.ts";
import type { SiloClientOptions } from "./client.ts";
import type { AdminClientOptions } from "./admin.ts";
import type { CallOptions } from "./types.ts";

export function segment(id: string): string {
  if (!id || id === "." || id === "..") throw new SiloTransportError("Invalid resource path");
  return encodeURIComponent(id);
}

interface ListFilters {
  states?: string[];
  limit?: number;
  cursor?: string;
  source_sandbox_id?: string;
  labels?: Record<string, string>;
}

export function listQuery(req: ListFilters = {}): string {
  const query = new URLSearchParams();
  for (const state of req.states ?? []) query.append("state", state);
  if (req.limit) query.set("limit", String(req.limit));
  if (req.cursor) query.set("cursor", req.cursor);
  if (req.source_sandbox_id) query.set("source_sandbox_id", req.source_sandbox_id);
  const labels = req.labels ?? {};
  for (const key of Object.keys(labels).sort()) {
    if (!key || key.includes("=")) throw new SiloTransportError("Invalid label filter");
    query.append("label", `${key}=${labels[key]}`);
  }
  return query.size ? "?" + query : "";
}

function callHeaders({ idempotencyKey = "", requestId = "" }: CallOptions): Record<string, string> {
  for (const value of [idempotencyKey, requestId]) {
    if (value.trim() !== value || /[^ -~]/.test(value)) throw new SiloTransportError("Invalid request header");
  }
  if (idempotencyKey.length > 256) throw new SiloTransportError("Invalid idempotency key");
  const headers: Record<string, string> = {};
  if (idempotencyKey) headers[HEADER_IDEMPOTENCY_KEY] = idempotencyKey;
  if (requestId) headers[HEADER_REQUEST_ID] = requestId;
  return headers;
}

export class Endpoint {
  readonly #base: string;
  readonly #remote?: SiloClientOptions;
  readonly #socketPath?: string;
  readonly #timeoutMs?: number;
  readonly #retry: RetryPolicy;

  constructor(options: SiloClientOptions | AdminClientOptions) {
    this.#timeoutMs = options.timeoutMs;
    if ("socketPath" in options) {
      if (typeof options.socketPath !== "string" || !options.socketPath.startsWith("/") || options.socketPath.includes("\0")) {
        throw new SiloTransportError("Expected absolute admin socket path");
      }
      this.#base = "http://localhost";
      this.#socketPath = options.socketPath;
    } else {
      if (options.baseUrl.includes("?")) throw new SiloTransportError("Invalid base URL");
      this.#base = endpointURL(options.baseUrl, options.tls).href.replace(/\/+$/, "");
      authorization(options.token);
      this.#remote = { ...options };
    }
    this.#retry = this.#remote?.retryPolicy ?? new RetryPolicy();
  }

  async call<T>(method: "GET" | "POST" | "DELETE", path: string, opts?: CallOptions, data?: object): Promise<T> {
    const headers = callHeaders(opts ?? {});
    const url = new URL(this.#base + path);
    let body: string | undefined;
    try {
      body = JSON.stringify(data);
    } catch {
      throw new SiloTransportError("Invalid request body");
    }
    if (body !== undefined) headers["Content-Type"] = "application/json";
    if (this.#remote && path !== "/healthz") headers.Authorization = authorization(this.#remote.token);
    return this.#run(opts?.signal, headers, method === "GET", signal => exchange<T>({
      url, method, headers, body, signal, socketPath: this.#socketPath,
      tls: this.#remote?.tls, fetch: this.#remote?.fetch,
      discard: method === "DELETE" || path === "/healthz",
    }));
  }

  async upgrade(path: string, opts?: CallOptions): Promise<UpgradedStream> {
    const headers = callHeaders(opts ?? {});
    if (!this.#remote) throw new SiloTransportError("Admin sockets do not support upgrades");
    const { token, tls } = this.#remote;
    // Stream admission may wake a sandbox or renew its lease even on GET.
    return this.#run(opts?.signal, headers, false, signal =>
      openUpgrade({ url: this.#base + path, token, tls, headers, signal }));
  }

  async #run<T>(
    caller: AbortSignal | undefined,
    headers: Record<string, string>,
    readOnly: boolean,
    send: (signal?: AbortSignal) => Promise<T>,
  ): Promise<T> {
    const signal = deadline(caller, this.#timeoutMs);
    const keyed = !!headers[HEADER_IDEMPOTENCY_KEY];
    for (let attempt = 0; ; attempt++) {
      signal?.throwIfAborted();
      try {
        return await send(signal);
      } catch (err) {
        if (!this.#retry.canRetry(err, attempt, keyed, readOnly)) throw err;
        try {
          await sleep(this.#retry.delayMs(err, attempt), undefined, { signal });
        } catch (cause) {
          signal?.throwIfAborted();
          throw cause;
        }
      }
    }
  }
}
