import type { Socket } from "node:net";
import { GuestErrorCode, GuestRPCError, SiloTransportError } from "./errors.ts";
import type { UpgradedStream } from "./transport.ts";
import { encodeFrame, FrameDecoder, MAX_CHUNK_BYTES, WorkloadMethod, type Frame } from "./wire.ts";

type Params = Record<string, unknown>;

export function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (reason: unknown) => void;
  const promise = new Promise<T>((ok, fail) => {
    resolve = ok;
    reject = fail;
  });
  return { promise, resolve, reject };
}

export function interruptible<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    promise.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
  });
}

// A single socket.write owns the entire encoded frame. Cancellation may stop
// waiting for its callback, but must never truncate a frame on the shared wire.
export function writeSocket(socket: Socket, bytes: Uint8Array, signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  const written = new Promise<void>((resolve, reject) => {
    socket.write(bytes, (cause) => {
      if (cause) reject(new SiloTransportError("socket write failed", { cause }));
      else resolve();
    });
  });
  return interruptible(written, signal);
}

export class Call {
  readonly id: string;
  readonly method: WorkloadMethod;
  readonly result = deferred<Params>();
  readonly stopped = new AbortController();
  processId = "";
  onFrame?: (frame: Frame) => void;
  detachSignal?: () => void;
  readonly cancellable: boolean;

  constructor(id: string, method: WorkloadMethod, params: Params) {
    this.id = id;
    this.method = method;
    this.cancellable = method === WorkloadMethod.PTYOpen ||
      (method === WorkloadMethod.Exec && !params.session_id && !params.detach);
  }

  receive(frame: Frame): void {
    if (frame.error) {
      const code = frame.params?.error_code as GuestErrorCode;
      throw new GuestRPCError(
        Object.values(GuestErrorCode).includes(code) ? code : GuestErrorCode.Internal,
        frame.error, frame.params,
      );
    }
    if (frame.method !== this.method) throw new SiloTransportError("unexpected workload method");
    const pid = frame.params?.process_id;
    if (typeof pid === "string" && pid) {
      if (this.processId && this.processId !== pid) throw new SiloTransportError("guest process ID changed");
      this.processId = pid;
    }
    this.onFrame?.(frame);
  }
}

export class Mux {
  readonly #socket: Socket;
  readonly #decoder = new FrameDecoder();
  // A cancelled spawn retains only its ID until the guest assigns a process.
  readonly #pending = new Map<string, Call | null>();
  #next = 0n;
  #closed?: SiloTransportError;

  constructor({ socket, head }: UpgradedStream) {
    this.#socket = socket;
    socket.on("error", (cause) => this.close(new SiloTransportError("session socket failed", { cause })));
    socket.once("end", () => this.close(new SiloTransportError("unexpected session EOF")));
    socket.once("close", () => this.close());
    if (head.length) this.#read(head);
    socket.on("data", (chunk: Uint8Array) => this.#read(chunk));
    socket.resume();
    if (socket.destroyed || socket.readableEnded) this.close();
  }

  #read(chunk: Uint8Array): void {
    try {
      for (const frame of this.#decoder.push(chunk)) this.#dispatch(frame);
    } catch (cause) {
      this.close(new SiloTransportError("invalid workload frame", { cause }));
    }
  }

  #dispatch(frame: Frame): void {
    if (!frame.id) return;
    const call = this.#pending.get(frame.id);
    if (call === undefined) return;
    if (call === null) {
      this.#pending.delete(frame.id);
      const pid = frame.params?.process_id;
      if (frame.params?.started === true && !frame.eof && typeof pid === "string" && pid) this.#cancel(pid);
      return;
    }
    try {
      call.receive(frame);
    } catch (error) {
      this.abandon(call, error, !frame.eof && !(error instanceof GuestRPCError));
      return;
    }
    if (frame.eof) {
      this.#finish(call, new SiloTransportError("workload stream ended"));
      call.result.resolve(frame.params ?? {});
    }
  }

  start(method: WorkloadMethod, request: object, signal?: AbortSignal): Call {
    signal?.throwIfAborted();
    if (this.#closed) throw this.#closed;
    const params = { ...request };
    const call = new Call(String(++this.#next), method, params);
    const eof = method !== WorkloadMethod.FSWrite && method !== WorkloadMethod.PTYOpen;
    const bytes = encodeFrame({ id: call.id, method, params, eof });
    this.#pending.set(call.id, call);
    if (signal) {
      const abort = () => this.abandon(call, signal.reason);
      signal.addEventListener("abort", abort, { once: true });
      call.detachSignal = () => {
        signal.removeEventListener("abort", abort);
        call.detachSignal = undefined;
      };
    }
    void this.#write(call, bytes).catch(() => {}); // Errors settle the pending call in close().
    return call;
  }

  async rpc(method: WorkloadMethod, request: object, signal?: AbortSignal): Promise<Params> {
    return this.start(method, request, signal).result.promise;
  }

  async #write(call: Call, bytes: Uint8Array): Promise<void> {
    try {
      await writeSocket(this.#socket, bytes, call.stopped.signal);
    } catch (cause) {
      if (!call.stopped.signal.aborted) this.close(new SiloTransportError("session write failed", { cause }));
      throw cause;
    }
  }

  async send(call: Call, data: Uint8Array): Promise<void> {
    call.stopped.signal.throwIfAborted();
    for (let offset = 0; offset < data.length; offset += MAX_CHUNK_BYTES) {
      const chunk = data.subarray(offset, offset + MAX_CHUNK_BYTES);
      await this.#write(call, encodeFrame({ id: call.id, data: chunk }));
    }
  }

  async #pump(call: Call, source: AsyncIterator<Uint8Array>): Promise<void> {
    const { signal } = call.stopped;
    try {
      while (true) {
        signal.throwIfAborted();
        const next = await interruptible(source.next(), signal);
        if (next.done) return;
        if (!(next.value instanceof Uint8Array)) throw new TypeError("expected a byte chunk");
        await this.send(call, next.value);
      }
    } catch (error) {
      // A producer blocked in next() may also block return().
      void source.return?.().catch(() => {});
      throw error;
    }
  }

  async upload(call: Call, data: Uint8Array | AsyncIterable<Uint8Array>): Promise<void> {
    try {
      if (data instanceof Uint8Array) await this.send(call, data);
      else await this.#pump(call, data[Symbol.asyncIterator]());
      // EOF commits the temporary file. A failed or abandoned source must
      // leave it for the guest to discard, even if next() completes later.
      await this.#write(call, encodeFrame({ id: call.id, eof: true }));
    } catch (error) {
      this.abandon(call, error);
    }
  }

  #finish(call: Call, reason: unknown): void {
    this.#pending.delete(call.id);
    call.detachSignal?.();
    call.stopped.abort(reason);
  }

  abandon(call: Call, reason: unknown, cancel = true): void {
    if (this.#pending.get(call.id) !== call) return;
    this.#finish(call, reason);
    call.result.reject(reason);
    if (cancel && call.cancellable) {
      if (call.processId) this.#cancel(call.processId);
      else this.#pending.set(call.id, null);
    }
  }

  #cancel(process_id: string): void {
    void this.rpc(WorkloadMethod.Cancel, { process_id }, AbortSignal.timeout(5000)).catch(() => {});
  }

  close(error = new SiloTransportError("session closed")): void {
    if (this.#closed) return;
    this.#closed = error;
    for (const call of this.#pending.values()) {
      if (call) this.abandon(call, error, false);
    }
    this.#pending.clear();
    this.#socket.destroy();
  }
}
