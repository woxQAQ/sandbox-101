import { PortStream, Session } from "./session.ts";
import { type RetryPolicy, SiloTransportError, WorkloadPortRefusedError } from "./errors.ts";
import {
  HEADER_STREAM_STATUS, HEADER_PORT_STATUS, STREAM_STATUS_READY, PORT_STATUS_READY, PORT_STATUS_REFUSED,
  type TLSOptions,
} from "./transport.ts";
import type {
  CallOptions,
  CaptureSnapshotRequest,
  CreateSandboxRequest,
  DeleteSnapshotRequest,
  DestroySandboxRequest,
  ForkSandboxRequest,
  ListSandboxesRequest,
  ListSandboxesResponse,
  ListSnapshotsRequest,
  ListSnapshotsResponse,
  PauseSandboxRequest,
  RenewSandboxRequest,
  ResumeSandboxRequest,
  Sandbox,
  SetEgressRequest,
  Snapshot,
} from "./types.ts";
import { Endpoint, listQuery, segment } from "./http.ts";

const sandboxes = "/v1/sandboxes";
const snapshots = "/v1/snapshots";

function sandboxPath(id: string): string {
  return sandboxes + "/" + segment(id);
}

export interface SiloClientOptions {
  baseUrl: string;
  token: string;
  retryPolicy?: RetryPolicy;
  timeoutMs?: number;
  tls?: TLSOptions;
  /** Custom control transport owns its TLS configuration. Upgrades always dial directly. */
  fetch?: typeof globalThis.fetch;
}

/**
 * Remote TCP client for Silo's Capability-authenticated control routes and
 * direct OpenSession / OpenPort workload streams.
 */
export class SiloClient {
  readonly #api: Endpoint;

  constructor(options: SiloClientOptions) {
    this.#api = new Endpoint(options);
  }

  async healthz(opts?: CallOptions): Promise<void> {
    return this.#api.call("GET", "/healthz", opts);
  }

  /** Create a sandbox from a ready image digest, remote OCI reference (IfNotPresent), or snapshot. */
  async createSandbox(req: CreateSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    return this.#api.call("POST", sandboxes, opts, req);
  }

  async forkSandbox(req: ForkSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    const { guest, lifecycle, egress } = req;
    return this.#api.call("POST", sandboxes + "/fork", opts, {
      ...req, guest: guest ?? undefined, lifecycle: lifecycle ?? undefined, egress: egress ?? undefined,
    });
  }

  async getSandbox(sandboxId: string, opts?: CallOptions): Promise<Sandbox> {
    return this.#api.call("GET", sandboxPath(sandboxId), opts);
  }

  async listSandboxes(req?: ListSandboxesRequest, opts?: CallOptions): Promise<ListSandboxesResponse> {
    return this.#api.call("GET", sandboxes + listQuery(req), opts);
  }

  async renewSandbox(req: RenewSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    return this.#api.call("POST", sandboxPath(req.sandbox_id) + "/renew", opts, req);
  }

  async setEgress(req: SetEgressRequest, opts?: CallOptions): Promise<Sandbox> {
    return this.#api.call("POST", sandboxPath(req.sandbox_id) + "/egress", opts, req);
  }

  async captureSnapshot(req: CaptureSnapshotRequest, opts?: CallOptions): Promise<Snapshot> {
    return this.#api.call("POST", sandboxPath(req.sandbox_id) + "/capture", opts, req);
  }

  async pauseSandbox(req: PauseSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    return this.#api.call("POST", sandboxPath(req.sandbox_id) + "/pause", opts, req);
  }

  async resumeSandbox(req: ResumeSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    return this.#api.call("POST", sandboxPath(req.sandbox_id) + "/resume", opts, req);
  }

  async destroySandbox(req: DestroySandboxRequest, opts?: CallOptions): Promise<void> {
    const query = req.expected_revision ? "?expected_revision=" + encodeURIComponent(req.expected_revision) : "";
    return this.#api.call("DELETE", sandboxPath(req.sandbox_id) + query, opts);
  }

  async getSnapshot(snapshotId: string, opts?: CallOptions): Promise<Snapshot> {
    return this.#api.call("GET", snapshots + "/" + segment(snapshotId), opts);
  }

  async listSnapshots(req?: ListSnapshotsRequest, opts?: CallOptions): Promise<ListSnapshotsResponse> {
    return this.#api.call("GET", snapshots + listQuery(req), opts);
  }

  async deleteSnapshot(req: DeleteSnapshotRequest, opts?: CallOptions): Promise<void> {
    return this.#api.call("DELETE", snapshots + "/" + segment(req.snapshot_id), opts);
  }

  async openSession(sandboxId: string, opts?: CallOptions): Promise<Session> {
    const stream = await this.#api.upgrade(sandboxPath(sandboxId) + "/session", opts);
    if (stream.headers[HEADER_STREAM_STATUS.toLowerCase()] !== STREAM_STATUS_READY) {
      stream.socket.destroy();
      throw new SiloTransportError("Session not ready");
    }
    return new Session(stream);
  }

  /**
   * Opens a raw TCP stream to loopback port inside sandboxId via
   * GET /v1/sandboxes/{id}/ports/{port} (Upgrade: silo-v1).
   * Throws WorkloadPortRefusedError when the server responds 101 with
   * X-Silo-Port-Status: refused.
   */
  async openPort(sandboxId: string, port: number, opts?: CallOptions): Promise<PortStream> {
    if (!Number.isInteger(port) || port < 1 || port > 65535) throw new RangeError("Invalid workload port");
    const stream = await this.#api.upgrade(sandboxPath(sandboxId) + "/ports/" + port, opts);
    const status = stream.headers[HEADER_PORT_STATUS.toLowerCase()];
    if (status !== PORT_STATUS_READY) {
      stream.socket.destroy();
      if (status === PORT_STATUS_REFUSED) throw new WorkloadPortRefusedError(port);
      throw new SiloTransportError("Port not ready");
    }
    return new PortStream(stream);
  }
}
