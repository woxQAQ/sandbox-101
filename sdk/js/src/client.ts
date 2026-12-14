import https from "node:https";
import { PortForwardStream, SandboxConnection, negotiatePortForward } from "./connection.ts";
import { RetryPolicy, SiloAPIError } from "./errors.ts";
import { buildAPIError, openUpgrade, type TLSOptions } from "./transport.ts";
import type {
  Checkpoint,
  ClaimCheckpointRequest,
  ClaimSandboxRequest,
  ConfigureSandboxRequest,
  CreateTemplateRequest,
  CredentialInput,
  CredentialsVersion,
  ForkDelivery,
  ForkRequest,
  PreviewLink,
  Sandbox,
  SandboxDelivery,
  Template,
  Tenant,
} from "./types.ts";

export interface SiloClientOptions {
  endpoint: string;
  token: string;
  tenant?: string;
  timeoutMs?: number;
  retryPolicy?: RetryPolicy;
  tls?: TLSOptions;
  fetch?: typeof globalThis.fetch;
}

export interface RequestOptions {
  idempotencyKey?: string;
  signal?: AbortSignal;
  token?: string;
}

export class SiloClient {
  readonly endpoint: string;
  readonly token: string;
  readonly tenant?: string;
  readonly timeoutMs: number;
  readonly retryPolicy?: RetryPolicy;
  readonly tls?: TLSOptions;
  private readonly fetchImpl: typeof globalThis.fetch;

  constructor(opts: SiloClientOptions) {
    this.endpoint = opts.endpoint.replace(/\/+$/, "");
    this.token = opts.token;
    this.tenant = opts.tenant;
    this.timeoutMs = opts.timeoutMs ?? 30_000;
    this.retryPolicy = opts.retryPolicy;
    this.tls = opts.tls;
    this.fetchImpl = opts.fetch ?? globalThis.fetch;
  }

  private async request<T>(method: string, path: string, body?: unknown, opts?: RequestOptions): Promise<T> {
    const attempts = this.retryPolicy ? this.retryPolicy.maxAttempts : 1;
    const token = opts?.token ?? this.token;
    const headers: Record<string, string> = {
      Authorization: `Bearer ${token}`,
      "Content-Type": "application/json",
    };
    if (this.tenant && !opts?.token) {
      headers["X-Tenant-ID"] = this.tenant;
    }
    if (opts?.idempotencyKey) {
      headers["Idempotency-Key"] = opts.idempotencyKey;
    }
    const payload = body !== undefined ? JSON.stringify(body) : undefined;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      try {
        return await this.sendOnce<T>(method, path, headers, payload, opts?.signal);
      } catch (err) {
        if (
          err instanceof SiloAPIError &&
          this.retryPolicy &&
          attempt < attempts &&
          this.retryPolicy.canRetry(err, method, opts?.idempotencyKey)
        ) {
          const delay = this.retryPolicy.delayMs(attempt, err.retryAfter);
          await sleep(delay, opts?.signal);
          continue;
        }
        throw err;
      }
    }
    throw new Error("unreachable");
  }

  private async sendOnce<T>(
    method: string,
    path: string,
    headers: Record<string, string>,
    body: string | undefined,
    signal?: AbortSignal,
  ): Promise<T> {
    const url = `${this.endpoint}${path}`;
    if (this.tls && url.startsWith("https://")) {
      return await this.sendHTTPSNode<T>(method, url, headers, body, signal);
    }
    const resp = await this.fetchImpl(url, {
      method,
      headers,
      body,
      redirect: "manual",
      signal,
    });
    const bytes = new Uint8Array(await resp.arrayBuffer());
    if (resp.status < 200 || resp.status >= 300) {
      const respHeaders: Record<string, string> = {};
      resp.headers.forEach((v, k) => {
        respHeaders[k.toLowerCase()] = v;
      });
      throw buildAPIError(resp.status, respHeaders, bytes);
    }
    if (resp.status === 204 || bytes.length === 0) {
      return undefined as T;
    }
    return JSON.parse(new TextDecoder().decode(bytes)) as T;
  }

  private sendHTTPSNode<T>(
    method: string,
    rawUrl: string,
    headers: Record<string, string>,
    body: string | undefined,
    signal?: AbortSignal,
  ): Promise<T> {
    const parsed = new URL(rawUrl);
    return new Promise<T>((resolve, reject) => {
      const req = https.request(
        {
          hostname: parsed.hostname,
          port: parsed.port ? Number.parseInt(parsed.port, 10) : 443,
          path: `${parsed.pathname}${parsed.search}`,
          method,
          headers,
          ca: this.tls?.ca as https.RequestOptions["ca"],
          cert: this.tls?.cert as https.RequestOptions["cert"],
          key: this.tls?.key as https.RequestOptions["key"],
          rejectUnauthorized: this.tls?.rejectUnauthorized ?? true,
          servername: this.tls?.servername ?? parsed.hostname,
          signal,
        },
        (res) => {
          const chunks: Uint8Array[] = [];
          let total = 0;
          res.on("data", (chunk: Uint8Array) => {
            const view = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength).slice();
            chunks.push(view);
            total += view.length;
          });
          res.on("end", () => {
            const joined = new Uint8Array(total);
            let offset = 0;
            for (const c of chunks) {
              joined.set(c, offset);
              offset += c.length;
            }
            const status = res.statusCode ?? 500;
            if (status < 200 || status >= 300) {
              const respHeaders: Record<string, string> = {};
              for (const [k, v] of Object.entries(res.headers)) {
                if (typeof v === "string") respHeaders[k.toLowerCase()] = v;
                else if (Array.isArray(v) && v[0]) respHeaders[k.toLowerCase()] = v[0];
              }
              reject(buildAPIError(status, respHeaders, joined));
              return;
            }
            if (status === 204 || joined.length === 0) {
              resolve(undefined as T);
              return;
            }
            resolve(JSON.parse(new TextDecoder().decode(joined)) as T);
          });
        },
      );
      req.on("error", reject);
      if (body !== undefined) req.write(body);
      req.end();
    });
  }

  claim(req: ClaimSandboxRequest, opts?: RequestOptions): Promise<SandboxDelivery> {
    return this.request<SandboxDelivery>("POST", "/v1/claim", req, opts);
  }

  claimCheckpoint(checkpointId: string, req: ClaimCheckpointRequest = {}, opts?: RequestOptions): Promise<SandboxDelivery> {
    return this.request<SandboxDelivery>("POST", `/v1/checkpoints/${encodeURIComponent(checkpointId)}/claim`, req, opts);
  }

  list(opts?: RequestOptions): Promise<Sandbox[]> {
    return this.request<Sandbox[]>("GET", "/v1/sandboxes", undefined, opts);
  }

  get(sandboxId: string, opts?: RequestOptions): Promise<Sandbox> {
    return this.request<Sandbox>("GET", `/v1/sandboxes/${encodeURIComponent(sandboxId)}`, undefined, opts);
  }

  configure(sandboxId: string, req: ConfigureSandboxRequest, opts?: RequestOptions): Promise<Sandbox> {
    return this.request<Sandbox>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/configure`, req, opts);
  }

  renew(sandboxId: string, ttlSeconds = 0, opts?: RequestOptions): Promise<Sandbox> {
    const body = ttlSeconds ? { ttl_seconds: ttlSeconds } : {};
    return this.request<Sandbox>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/renew`, body, opts);
  }

  pause(sandboxId: string, opts?: RequestOptions): Promise<Sandbox> {
    return this.request<Sandbox>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/pause`, undefined, opts);
  }

  resume(sandboxId: string, opts?: RequestOptions): Promise<Sandbox> {
    return this.request<Sandbox>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/resume`, undefined, opts);
  }

  release(sandboxId: string, opts?: RequestOptions): Promise<Sandbox> {
    return this.request<Sandbox>("DELETE", `/v1/sandboxes/${encodeURIComponent(sandboxId)}`, undefined, opts);
  }

  checkpoint(sandboxId: string, ttlSeconds = 0, opts?: RequestOptions): Promise<Checkpoint> {
    const body = ttlSeconds ? { ttl_seconds: ttlSeconds } : {};
    return this.request<Checkpoint>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/checkpoint`, body, opts);
  }

  fork(sandboxId: string, req: ForkRequest = {}, opts?: RequestOptions): Promise<ForkDelivery> {
    return this.request<ForkDelivery>("POST", `/v1/sandboxes/${encodeURIComponent(sandboxId)}/fork`, req, opts);
  }

  createTemplate(req: CreateTemplateRequest, opts?: RequestOptions): Promise<Template> {
    return this.request<Template>("POST", "/v1/templates", req, opts);
  }

  templates(opts?: RequestOptions): Promise<Template[]> {
    return this.request<Template[]>("GET", "/v1/templates", undefined, opts);
  }

  getTemplate(templateId: string, opts?: RequestOptions): Promise<Template> {
    return this.request<Template>("GET", `/v1/templates/${encodeURIComponent(templateId)}`, undefined, opts);
  }

  deleteTemplate(templateId: string, opts?: RequestOptions): Promise<void> {
    return this.request<void>("DELETE", `/v1/templates/${encodeURIComponent(templateId)}`, undefined, opts);
  }

  forkTemplate(templateId: string, req: ForkRequest = {}, opts?: RequestOptions): Promise<ForkDelivery> {
    return this.request<ForkDelivery>("POST", `/v1/templates/${encodeURIComponent(templateId)}/fork`, req, opts);
  }

  checkpoints(opts?: RequestOptions): Promise<Checkpoint[]> {
    return this.request<Checkpoint[]>("GET", "/v1/checkpoints", undefined, opts);
  }

  getCheckpoint(checkpointId: string, opts?: RequestOptions): Promise<Checkpoint> {
    return this.request<Checkpoint>("GET", `/v1/checkpoints/${encodeURIComponent(checkpointId)}`, undefined, opts);
  }

  deleteCheckpoint(checkpointId: string, opts?: RequestOptions): Promise<void> {
    return this.request<void>("DELETE", `/v1/checkpoints/${encodeURIComponent(checkpointId)}`, undefined, opts);
  }

  forkCheckpoint(checkpointId: string, req: ForkRequest = {}, opts?: RequestOptions): Promise<ForkDelivery> {
    return this.request<ForkDelivery>("POST", `/v1/checkpoints/${encodeURIComponent(checkpointId)}/fork`, req, opts);
  }

  createCredentials(credentials: Record<string, CredentialInput>, opts?: RequestOptions): Promise<CredentialsVersion> {
    return this.request<CredentialsVersion>("POST", "/v1/credentials", { credentials }, opts);
  }

  preview(sandboxId: string, opts: { port: number; ttlSeconds?: number; token?: string; signal?: AbortSignal }): Promise<PreviewLink> {
    const ttl = opts.ttlSeconds ?? 300;
    return this.request<PreviewLink>(
      "POST",
      `/v1/sandboxes/${encodeURIComponent(sandboxId)}/preview?port=${opts.port}&ttl_seconds=${ttl}`,
      undefined,
      { token: opts.token, signal: opts.signal },
    );
  }

  putTenant(tenant: Tenant, opts?: RequestOptions): Promise<Tenant> {
    return this.request<Tenant>("POST", "/v1/tenants", tenant, opts);
  }

  status(opts?: RequestOptions): Promise<Record<string, unknown>> {
    return this.request<Record<string, unknown>>("GET", "/v1/status", undefined, opts);
  }

  drain(opts?: RequestOptions): Promise<Record<string, unknown>> {
    return this.request<Record<string, unknown>>("POST", "/v1/node/drain", undefined, opts);
  }

  async connect(
    sandboxId: string,
    opts?: { token?: string; maxQueue?: number; signal?: AbortSignal },
  ): Promise<SandboxConnection> {
    const { socket, head } = await openUpgrade({
      endpoint: this.endpoint,
      sandboxId,
      token: opts?.token ?? this.token,
      tenant: opts?.token ? undefined : this.tenant,
      tls: this.tls,
      timeoutMs: this.timeoutMs,
      signal: opts?.signal,
    });
    return new SandboxConnection(socket, head, opts?.maxQueue);
  }

  async portForward(
    sandboxId: string,
    port: number,
    opts?: { token?: string; signal?: AbortSignal },
  ): Promise<PortForwardStream> {
    const { socket, head } = await openUpgrade({
      endpoint: this.endpoint,
      sandboxId,
      token: opts?.token ?? this.token,
      tenant: opts?.token ? undefined : this.tenant,
      tls: this.tls,
      timeoutMs: this.timeoutMs,
      signal: opts?.signal,
    });
    return await negotiatePortForward(socket, head, port);
  }

  sandbox(sandboxId: string, opts?: { token?: string; autoRelease?: boolean }): SandboxHandle {
    return new SandboxHandle(this, sandboxId, opts);
  }
}

export class SandboxHandle {
  private readonly client: SiloClient;
  readonly id: string;
  readonly token?: string;
  readonly autoRelease: boolean;

  constructor(client: SiloClient, id: string, opts?: { token?: string; autoRelease?: boolean }) {
    this.client = client;
    this.id = id;
    this.token = opts?.token;
    this.autoRelease = opts?.autoRelease ?? false;
  }

  connect(opts?: { maxQueue?: number; signal?: AbortSignal }): Promise<SandboxConnection> {
    return this.client.connect(this.id, { token: this.token, maxQueue: opts?.maxQueue, signal: opts?.signal });
  }

  portForward(port: number, opts?: { signal?: AbortSignal }): Promise<PortForwardStream> {
    return this.client.portForward(this.id, port, { token: this.token, signal: opts?.signal });
  }

  preview(opts: { port: number; ttlSeconds?: number; signal?: AbortSignal }): Promise<PreviewLink> {
    return this.client.preview(this.id, { ...opts, token: this.token });
  }

  renew(ttlSeconds = 0, opts?: RequestOptions): Promise<Sandbox> {
    return this.client.renew(this.id, ttlSeconds, { ...opts, token: this.token });
  }

  pause(opts?: RequestOptions): Promise<Sandbox> {
    return this.client.pause(this.id, opts);
  }

  resume(opts?: RequestOptions): Promise<Sandbox> {
    return this.client.resume(this.id, opts);
  }

  checkpoint(ttlSeconds = 0, opts?: RequestOptions): Promise<Checkpoint> {
    return this.client.checkpoint(this.id, ttlSeconds, opts);
  }

  fork(req: ForkRequest = {}, opts?: RequestOptions): Promise<ForkDelivery> {
    return this.client.fork(this.id, req, opts);
  }

  release(opts?: RequestOptions): Promise<Sandbox> {
    return this.client.release(this.id, { ...opts, token: this.token });
  }

  async [Symbol.asyncDispose](): Promise<void> {
    if (this.autoRelease) {
      await this.release();
    }
  }
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error("aborted"));
    };
    if (signal) {
      if (signal.aborted) {
        onAbort();
        return;
      }
      signal.addEventListener("abort", onAbort, { once: true });
    }
  });
}
