import { posix } from "node:path";
import type { Socket } from "node:net";
import { SiloTransportError, StreamOverflowError } from "./errors.ts";
import { type Call, deferred, interruptible, Mux, writeSocket } from "./mux.ts";
import { deadline, type UpgradedStream } from "./transport.ts";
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
import { MAX_FRAME_BYTES, WorkloadMethod } from "./wire.ts";

// Only a raw port can pause its socket. A stalled PTY must never block
// the other calls sharing its connection.
class Output {
  readonly #socket?: Socket;

  constructor(socket?: Socket) {
    this.#socket = socket;
    socket?.pause();
    socket?.on("data", (chunk: Uint8Array) => this.push(chunk));
  }

  readonly #chunks: Uint8Array[] = [];
  readonly #readers = new Set<(data: Uint8Array | null) => void>();
  #bytes = 0;
  #ended = false;
  #error?: unknown;

  push(chunk: Uint8Array): void {
    if (!chunk.length || this.#ended) return;
    const reader = this.#readers.values().next().value;
    if (reader) return reader(chunk);
    if (!this.#socket && this.#bytes + chunk.length > MAX_FRAME_BYTES) {
      throw new StreamOverflowError("stream output buffer full");
    }
    this.#chunks.push(chunk);
    this.#bytes += chunk.length;
  }

  end(error?: unknown): void {
    if (this.#ended) return;
    this.#ended = true;
    this.#error = error;
    for (const reader of this.#readers) reader(null);
  }

  async read(signal?: AbortSignal): Promise<Uint8Array | null> {
    signal?.throwIfAborted();
    const chunk = this.#chunks.shift();
    if (chunk) {
      this.#bytes -= chunk.length;
      return chunk;
    }
    if (this.#ended) {
      if (this.#error !== undefined) throw this.#error;
      return null;
    }
    return new Promise((resolve, reject) => {
      const remove = () => {
        this.#readers.delete(receive);
        signal?.removeEventListener("abort", abort);
        if (!this.#readers.size) this.#socket?.pause();
      };
      const receive = (data: Uint8Array | null) => {
        remove();
        if (this.#error !== undefined) reject(this.#error);
        else resolve(data);
      };
      const abort = () => {
        remove();
        reject(signal?.reason);
      };
      this.#readers.add(receive);
      signal?.addEventListener("abort", abort, { once: true });
      this.#socket?.resume();
    });
  }
}

function exitCode(params: Record<string, unknown>): number {
  const code = params.exit_code;
  if (typeof code !== "number" || !Number.isSafeInteger(code)) {
    throw new SiloTransportError("missing or invalid guest exit code");
  }
  return code;
}

/** Waiting for exit leaves buffered PTY output available to readers. */
export class PTYStream {
  readonly #mux: Mux;
  readonly #call: Call;
  readonly #output: Output;
  #writes = Promise.resolve();

  constructor(mux: Mux, call: Call, output: Output) {
    this.#mux = mux;
    this.#call = call;
    this.#output = output;
  }

  get processId(): string {
    return this.#call.processId;
  }

  read(signal?: AbortSignal): Promise<Uint8Array | null> {
    return this.#output.read(signal);
  }

  write(chunk: Uint8Array | string): Promise<void> {
    const bytes = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
    const sent = this.#writes.then(() => this.#mux.send(this.#call, bytes));
    this.#writes = sent.catch(() => {});
    return sent;
  }

  async resize(cols: number, rows: number): Promise<void> {
    this.#call.stopped.signal.throwIfAborted();
    await this.#mux.rpc(WorkloadMethod.PTYResize, { process_id: this.processId, cols, rows });
  }

  async wait(signal?: AbortSignal): Promise<number> {
    return exitCode(await interruptible(this.#call.result.promise, signal));
  }

  async close(): Promise<void> {
    this.#mux.abandon(this.#call, new SiloTransportError("PTY closed"));
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Uint8Array> {
    for (let chunk; (chunk = await this.read()) !== null;) yield chunk;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

/** Raw TCP stream. Each direction can reach EOF independently. */
export class PortStream {
  readonly #socket: Socket;
  readonly #output: Output;
  readonly #closed = new AbortController();
  #ending?: Promise<void>;

  constructor({ socket, head }: UpgradedStream) {
    this.#socket = socket;
    socket.allowHalfOpen = true;
    this.#output = new Output(socket);
    this.#output.push(head);
    socket.once("end", () => this.#output.end());
    socket.on("error", (cause) => this.#stop(new SiloTransportError("port socket failed", { cause })));
    socket.once("close", () => this.#stop());
    if (socket.readableEnded) this.#output.end();
    if (socket.destroyed) this.#stop();
  }

  read(signal?: AbortSignal): Promise<Uint8Array | null> {
    return this.#output.read(signal);
  }

  async write(chunk: Uint8Array): Promise<void> {
    if (this.#ending) throw new SiloTransportError("port write side closed");
    await writeSocket(this.#socket, chunk, this.#closed.signal);
  }

  async closeWrite(): Promise<void> {
    if (!this.#ending) {
      this.#closed.signal.throwIfAborted();
      const ended = new Promise<void>((resolve) => this.#socket.end(resolve));
      this.#ending = interruptible(ended, this.#closed.signal);
    }
    await this.#ending;
  }

  #stop(error = new SiloTransportError("port closed")): void {
    this.#closed.abort(error);
    this.#output.end(error);
    this.#socket.destroy();
  }

  async close(): Promise<void> {
    this.#stop();
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Uint8Array> {
    for (let chunk; (chunk = await this.read()) !== null;) yield chunk;
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

function fileEntry(value: unknown): FileEntry {
  if (!value || typeof value !== "object") throw new SiloTransportError("invalid guest file entry");
  const { path, directory, size, mode, mtime_seconds } = value as Record<string, unknown>;
  if (typeof path !== "string" || typeof directory !== "boolean" ||
      typeof size !== "string" || !/^\d+$/.test(size) || !Number.isSafeInteger(Number(size)) ||
      typeof mode !== "number" || !Number.isInteger(mode) || typeof mtime_seconds !== "number") {
    throw new SiloTransportError("invalid guest file metadata");
  }
  return {
    name: posix.basename(path) || "/",
    path,
    isDir: directory,
    size: Number(size),
    mode,
    modTime: new Date(mtime_seconds * 1000).toISOString(),
  };
}

/** Multiplexed workload RPCs on one upgraded OpenSession connection. */
export class Session {
  readonly #mux: Mux;

  constructor(stream: UpgradedStream) {
    this.#mux = new Mux(stream);
  }

  async info(signal?: AbortSignal): Promise<WorkloadInfoResponse> {
    const { protocol, portal, sandbox_id, active, processes, in_flight, quiesced } =
      await this.#mux.rpc(WorkloadMethod.Info, {}, signal);
    if (typeof protocol !== "number" || typeof portal !== "string" || typeof sandbox_id !== "string" ||
        typeof active !== "boolean" || typeof processes !== "number" || typeof in_flight !== "number" ||
        typeof quiesced !== "boolean") throw new SiloTransportError("invalid guest workload info");
    return { protocol, portal, sandbox_id, active, processes, in_flight, quiesced };
  }

  /** A local timeout rejects with TimeoutError and the partial ExecResult in error.result. */
  async exec(req: ExecRequest, signal?: AbortSignal): Promise<ExecResult> {
    const limit = deadline(signal, req.timeout_ms);
    const call = this.#mux.start(WorkloadMethod.Exec, req, limit);
    const stdout: Uint8Array[] = [];
    const stderr: Uint8Array[] = [];
    call.onFrame = ({ params, data }) => {
      if (!data?.length) return;
      if (params?.stream === "stdout") stdout.push(data);
      else if (params?.stream === "stderr") stderr.push(data);
      else throw new SiloTransportError("invalid exec output stream");
    };
    const result = (exitCode: number, timedOut: boolean): ExecResult => ({
      processId: call.processId,
      exitCode,
      stdout: Buffer.concat(stdout),
      stderr: Buffer.concat(stderr),
      timedOut,
    });
    const params = await call.result.promise.catch((error) => {
      // The caller owns its abort reason, which may be shared by many RPCs.
      if (limit?.aborted && error === limit.reason && error !== signal?.reason) {
        throw Object.assign(error, { result: result(0, true) });
      }
      throw error;
    });
    if (!call.processId) throw new SiloTransportError("missing guest process ID");
    return result(req.detach ? 0 : exitCode(params), params.timed_out === true);
  }

  async openPTY(req: PTYOpenRequest, signal?: AbortSignal): Promise<PTYStream> {
    const call = this.#mux.start(WorkloadMethod.PTYOpen, req, signal);
    const started = deferred<void>();
    const output = new Output();
    let ready = false;
    call.onFrame = ({ data, eof }) => {
      if (!ready) {
        if (!call.processId || eof) throw new SiloTransportError("missing guest PTY start event");
        call.detachSignal?.();
        ready = true;
        started.resolve();
      }
      if (data) output.push(data);
    };
    call.result.promise.then(() => output.end(), (error) => {
      if (ready) output.end(error);
      else started.reject(error);
    });
    await started.promise;
    return new PTYStream(this.#mux, call, output);
  }

  async resizePTY(req: PTYResizeRequest, signal?: AbortSignal): Promise<void> {
    await this.#mux.rpc(WorkloadMethod.PTYResize, req, signal);
  }

  async createShellSession(req: SessionCreateRequest = {}, signal?: AbortSignal): Promise<string> {
    const { session_id } = await this.#mux.rpc(WorkloadMethod.SessionCreate, req, signal);
    if (!session_id || typeof session_id !== "string") throw new SiloTransportError("missing guest shell session ID");
    return session_id;
  }

  async removeShellSession(req: SessionRemoveRequest, signal?: AbortSignal): Promise<void> {
    await this.#mux.rpc(WorkloadMethod.SessionRemove, req, signal);
  }

  async fsRead({ path, offset, length }: FSReadRequest, signal?: AbortSignal): Promise<Uint8Array> {
    const params = { path, offset, length: length === 0 ? undefined : length };
    const call = this.#mux.start(WorkloadMethod.FSRead, params, signal);
    const chunks: Uint8Array[] = [];
    call.onFrame = ({ data }) => {
      if (data?.length) chunks.push(data);
    };
    await call.result.promise;
    return Buffer.concat(chunks);
  }

  async fsWrite(req: FSWriteRequest, data: Uint8Array | AsyncIterable<Uint8Array>, signal?: AbortSignal): Promise<void> {
    const call = this.#mux.start(WorkloadMethod.FSWrite, req, signal);
    void this.#mux.upload(call, data);
    await call.result.promise;
  }

  async fsStat(req: FSPathRequest, signal?: AbortSignal): Promise<FileEntry> {
    return fileEntry(await this.#mux.rpc(WorkloadMethod.FSStat, req, signal));
  }

  async fsList(req: FSPathRequest, signal?: AbortSignal): Promise<FileEntry[]> {
    const { entries } = await this.#mux.rpc(WorkloadMethod.FSList, req, signal);
    if (!Array.isArray(entries)) throw new SiloTransportError("missing guest directory entries");
    return entries.map(fileEntry);
  }

  async fsMkdir(req: FSPathRequest, signal?: AbortSignal): Promise<void> {
    await this.#mux.rpc(WorkloadMethod.FSMkdir, req, signal);
  }

  async fsRm({ path, recursive }: FSRmRequest, signal?: AbortSignal): Promise<void> {
    // The guest defaults to recursive deletion when the field is absent.
    if (typeof recursive !== "boolean") throw new TypeError("recursive must be a boolean");
    await this.#mux.rpc(WorkloadMethod.FSRm, { path, recursive }, signal);
  }

  async fsRename(req: FSRenameRequest, signal?: AbortSignal): Promise<void> {
    await this.#mux.rpc(WorkloadMethod.FSRename, req, signal);
  }

  async cancel(req: CancelRequest, signal?: AbortSignal): Promise<void> {
    await this.#mux.rpc(WorkloadMethod.Cancel, req, signal);
  }

  async close(): Promise<void> {
    this.#mux.close();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}
