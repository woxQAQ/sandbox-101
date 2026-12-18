import type { RetryPolicy } from "./errors.ts";
import type { PortStream, Session } from "./session.ts";
import type { TLSOptions } from "./transport.ts";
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

export interface SiloClientOptions {
  baseUrl: string;
  token: string;
  retryPolicy?: RetryPolicy;
  timeoutMs?: number;
  tls?: TLSOptions;
  fetch?: typeof globalThis.fetch;
}

/**
 * Remote TCP client for Silo's Capability-authenticated control routes and
 * direct OpenSession / OpenPort workload streams.
 */
export class SiloClient {
  constructor(options: SiloClientOptions) {
    throw new Error("unimplemented");
  }

  healthz(opts?: CallOptions): Promise<void> {
    throw new Error("unimplemented");
  }

  createSandbox(req: CreateSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  forkSandbox(req: ForkSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  getSandbox(sandboxId: string, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  listSandboxes(req?: ListSandboxesRequest, opts?: CallOptions): Promise<ListSandboxesResponse> {
    throw new Error("unimplemented");
  }

  renewSandbox(req: RenewSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  setEgress(req: SetEgressRequest, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  captureSnapshot(req: CaptureSnapshotRequest, opts?: CallOptions): Promise<Snapshot> {
    throw new Error("unimplemented");
  }

  pauseSandbox(req: PauseSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  resumeSandbox(req: ResumeSandboxRequest, opts?: CallOptions): Promise<Sandbox> {
    throw new Error("unimplemented");
  }

  destroySandbox(req: DestroySandboxRequest, opts?: CallOptions): Promise<void> {
    throw new Error("unimplemented");
  }

  getSnapshot(snapshotId: string, opts?: CallOptions): Promise<Snapshot> {
    throw new Error("unimplemented");
  }

  listSnapshots(req?: ListSnapshotsRequest, opts?: CallOptions): Promise<ListSnapshotsResponse> {
    throw new Error("unimplemented");
  }

  deleteSnapshot(req: DeleteSnapshotRequest, opts?: CallOptions): Promise<void> {
    throw new Error("unimplemented");
  }

  openSession(sandboxId: string, opts?: CallOptions): Promise<Session> {
    throw new Error("unimplemented");
  }

  /**
   * Opens a raw TCP stream to loopback port inside sandboxId via
   * GET /v1/sandboxes/{id}/ports/{port} (Upgrade: silo-v1).
   * Throws WorkloadPortRefusedError when the server responds 101 with
   * X-Silo-Port-Status: refused.
   */
  openPort(sandboxId: string, port: number, opts?: CallOptions): Promise<PortStream> {
    throw new Error("unimplemented");
  }
}
