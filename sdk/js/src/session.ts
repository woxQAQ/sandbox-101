import type {
  CancelRequest,
  ExecRequest,
  ExecResult,
  FileEntry,
  FSPathRequest,
  FSReadRequest,
  FSRenameRequest,
  FSRmRequest,
  FSWriteRequest,
  PTYOpenRequest,
  PTYResizeRequest,
  SessionCreateRequest,
  SessionRemoveRequest,
  WorkloadInfoResponse,
} from "./types.ts";

/**
 * Interactive PTY stream multiplexed inside an OpenSession connection.
 */
export class PTYStream {
  get processId(): string {
    throw new Error("unimplemented");
  }

  read(signal?: AbortSignal): Promise<Uint8Array | null> {
    throw new Error("unimplemented");
  }

  write(chunk: Uint8Array | string): Promise<void> {
    throw new Error("unimplemented");
  }

  resize(cols: number, rows: number): Promise<void> {
    throw new Error("unimplemented");
  }

  wait(signal?: AbortSignal): Promise<number> {
    throw new Error("unimplemented");
  }

  close(): Promise<void> {
    throw new Error("unimplemented");
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Uint8Array> {
    throw new Error("unimplemented");
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/**
 * Raw bidirectional TCP byte stream returned by SiloClient.openPort with
 * half-close (closeWrite) support.
 */
export class PortStream {
  read(signal?: AbortSignal): Promise<Uint8Array | null> {
    throw new Error("unimplemented");
  }

  write(chunk: Uint8Array): Promise<void> {
    throw new Error("unimplemented");
  }

  closeWrite(): Promise<void> {
    throw new Error("unimplemented");
  }

  close(): Promise<void> {
    throw new Error("unimplemented");
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Uint8Array> {
    throw new Error("unimplemented");
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/**
 * Multiplexed protocol.Frame client over an upgraded GET /v1/sandboxes/{id}/session
 * workload stream.
 */
export class Session {
  info(signal?: AbortSignal): Promise<WorkloadInfoResponse> {
    throw new Error("unimplemented");
  }

  exec(req: ExecRequest, signal?: AbortSignal): Promise<ExecResult> {
    throw new Error("unimplemented");
  }

  openPTY(req: PTYOpenRequest, signal?: AbortSignal): Promise<PTYStream> {
    throw new Error("unimplemented");
  }

  resizePTY(req: PTYResizeRequest, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  createShellSession(req: SessionCreateRequest = {}, signal?: AbortSignal): Promise<string> {
    throw new Error("unimplemented");
  }

  removeShellSession(req: SessionRemoveRequest, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  fsRead(req: FSReadRequest, signal?: AbortSignal): Promise<Uint8Array> {
    throw new Error("unimplemented");
  }

  fsWrite(req: FSWriteRequest, data: Uint8Array | AsyncIterable<Uint8Array>, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  fsStat(req: FSPathRequest, signal?: AbortSignal): Promise<FileEntry> {
    throw new Error("unimplemented");
  }

  fsList(req: FSPathRequest, signal?: AbortSignal): Promise<FileEntry[]> {
    throw new Error("unimplemented");
  }

  fsMkdir(req: FSPathRequest, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  fsRm(req: FSRmRequest, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  fsRename(req: FSRenameRequest, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  cancel(req: CancelRequest, signal?: AbortSignal): Promise<void> {
    throw new Error("unimplemented");
  }

  close(): Promise<void> {
    throw new Error("unimplemented");
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}
