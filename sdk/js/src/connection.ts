import type net from "node:net";
import { GuestRPCError, SiloTransportError, StreamOverflowError } from "./errors.ts";
import type { ExecChunk, ExecResult, FileStat } from "./types.ts";
import { CHUNK_SIZE, FrameDecoder, encodeFrame, type Frame } from "./wire.ts";

const DEFAULT_MAX_QUEUE = 256;

class BoundedCallQueue {
  private readonly items: Array<Frame | Error> = [];
  private readonly waiters: Array<(item: Frame | Error) => void> = [];
  private readonly maxQueue: number;
  private overflowed = false;

  constructor(maxQueue: number) {
    this.maxQueue = maxQueue;
  }

  deliver(item: Frame | Error): void {
    if (this.overflowed) {
      return;
    }
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter(item);
      return;
    }
    if (this.items.length >= this.maxQueue) {
      this.overflowed = true;
      this.items.length = 0;
      this.items.push(
        new StreamOverflowError(
          "multiplexed RPC consumer fell behind; open a dedicated connection for large streams",
        ),
      );
      return;
    }
    this.items.push(item);
  }

  next(): Promise<Frame | Error> {
    const existing = this.items.shift();
    if (existing !== undefined) {
      return Promise.resolve(existing);
    }
    return new Promise((resolve) => {
      this.waiters.push(resolve);
    });
  }
}

export class ExecProcess {
  private readonly conn: SandboxConnection;
  private readonly rpcId: string;
  private readonly slot: BoundedCallQueue;
  processId = "";
  pid = 0;
  private exitCode: number | null = null;
  private finished = false;

  constructor(conn: SandboxConnection, rpcId: string, slot: BoundedCallQueue) {
    this.conn = conn;
    this.rpcId = rpcId;
    this.slot = slot;
  }

  /** @internal */
  async prime(): Promise<void> {
    const item = await this.slot.next();
    if (item instanceof Error) {
      this.finished = true;
      throw item;
    }
    if (item.error) {
      this.finished = true;
      const code = String(item.params?.error_code ?? "internal");
      throw new GuestRPCError(code, item.error, item.params);
    }
    const params = item.params ?? {};
    if (typeof params.process_id === "string") this.processId = params.process_id;
    if (typeof params.pid === "number") this.pid = params.pid;
    if (item.eof) {
      this.finished = true;
      if (typeof params.exit_code === "number") this.exitCode = params.exit_code;
    }
  }

  async writeStdin(data: Uint8Array, eof = false): Promise<void> {
    await this.conn.sendContinuation(this.rpcId, data, eof);
  }

  async closeStdin(): Promise<void> {
    await this.conn.sendContinuation(this.rpcId, new Uint8Array(0), true);
  }

  async *output(): AsyncIterableIterator<ExecChunk> {
    while (!this.finished) {
      const item = await this.slot.next();
      if (item instanceof Error) {
        this.finished = true;
        throw item;
      }
      if (item.error) {
        this.finished = true;
        const code = String(item.params?.error_code ?? "internal");
        throw new GuestRPCError(code, item.error, item.params);
      }
      const params = item.params ?? {};
      if (item.data && item.data.length > 0) {
        yield {
          stream: typeof params.stream === "string" ? params.stream : "stdout",
          data: item.data,
          sequence: typeof params.sequence === "number" ? params.sequence : 0,
          processId: typeof params.process_id === "string" ? params.process_id : this.processId,
        };
      }
      if (item.eof) {
        this.finished = true;
        if (typeof params.exit_code === "number") this.exitCode = params.exit_code;
        return;
      }
    }
  }

  async wait(): Promise<{ exitCode: number }> {
    for await (const _ of this.output()) {
      // Drain remaining chunks.
    }
    if (this.exitCode === null) {
      throw new SiloTransportError("guest omitted exit_code");
    }
    return { exitCode: this.exitCode };
  }
}

export class SandboxConnection {
  private readonly socket: net.Socket;
  private readonly maxQueue: number;
  private readonly calls = new Map<string, BoundedCallQueue>();
  private readonly decoder: FrameDecoder;
  private nextId = 0;
  private closed = false;
  private closeErr: Error | null = null;
  private writeChain: Promise<void> = Promise.resolve();

  constructor(socket: net.Socket, head: Uint8Array = new Uint8Array(0), maxQueue = DEFAULT_MAX_QUEUE) {
    this.socket = socket;
    this.maxQueue = maxQueue;
    this.decoder = new FrameDecoder(head);
    this.socket.on("data", (chunk: Uint8Array) => {
      try {
        const bytes = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
        for (const frame of this.decoder.feed(bytes)) {
          this.dispatch(frame);
        }
      } catch (err) {
        this.failAll(err instanceof SiloTransportError ? err : new SiloTransportError(String(err)));
      }
    });
    this.socket.on("error", (err) => {
      this.failAll(new SiloTransportError(`socket error: ${err.message}`));
    });
    this.socket.on("end", () => {
      this.failAll(new SiloTransportError("connection closed by peer"));
    });
    this.socket.on("close", () => {
      this.failAll(new SiloTransportError("connection closed"));
    });
    try {
      for (const frame of this.decoder.drain()) {
        this.dispatch(frame);
      }
    } catch (err) {
      this.failAll(err instanceof SiloTransportError ? err : new SiloTransportError(String(err)));
    }
    this.socket.resume();
  }

  /** @internal */
  allocateCall(): { rpcId: string; slot: BoundedCallQueue } {
    if (this.closed) {
      throw this.closeErr ?? new SiloTransportError("connection closed");
    }
    this.nextId += 1;
    const rpcId = String(this.nextId);
    const slot = new BoundedCallQueue(this.maxQueue);
    this.calls.set(rpcId, slot);
    return { rpcId, slot };
  }

  /** @internal */
  sendFrame(frame: Frame): Promise<void> {
    const raw = encodeFrame(frame);
    const op = this.writeChain.then(
      () =>
        new Promise<void>((resolve, reject) => {
          if (this.closed) {
            reject(this.closeErr ?? new SiloTransportError("connection closed"));
            return;
          }
          this.socket.write(raw, (err) => {
            if (err) {
              const wrapped = new SiloTransportError(`write failed: ${err.message}`);
              this.failAll(wrapped);
              reject(wrapped);
              return;
            }
            resolve();
          });
        }),
    );
    this.writeChain = op.catch(() => {});
    return op;
  }

  async sendContinuation(rpcId: string, data: Uint8Array, eof = false): Promise<void> {
    if (data.length === 0) {
      await this.sendFrame({ id: rpcId, eof });
      return;
    }
    for (let offset = 0; offset < data.length; ) {
      const end = Math.min(offset + CHUNK_SIZE, data.length);
      await this.sendFrame({
        id: rpcId,
        data: data.subarray(offset, end),
        eof: eof && end === data.length,
      });
      offset = end;
    }
  }

  private dispatch(frame: Frame): void {
    const id = frame.id ?? "";
    const slot = this.calls.get(id);
    if (frame.eof || frame.error) {
      this.calls.delete(id);
    }
    slot?.deliver(frame);
  }

  private failAll(err: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.closeErr = err;
    for (const slot of this.calls.values()) {
      slot.deliver(err);
    }
    this.calls.clear();
    this.socket.destroy();
  }

  async close(): Promise<void> {
    this.failAll(new SiloTransportError("connection closed"));
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }

  async call(
    method: string,
    params?: Record<string, unknown>,
    data?: Uint8Array,
  ): Promise<{ params: Record<string, unknown>; data: Uint8Array }> {
    const { rpcId, slot } = this.allocateCall();
    await this.sendFrame({ id: rpcId, method, params, data, eof: true });
    const chunks: Uint8Array[] = [];
    let totalLen = 0;
    for (;;) {
      const item = await slot.next();
      if (item instanceof Error) {
        throw item;
      }
      if (item.error) {
        const code = String(item.params?.error_code ?? "internal");
        throw new GuestRPCError(code, item.error, item.params);
      }
      if (item.data && item.data.length > 0) {
        chunks.push(item.data);
        totalLen += item.data.length;
      }
      if (item.eof) {
        return { params: item.params ?? {}, data: joinChunks(chunks, totalLen) };
      }
    }
  }

  async info(): Promise<Record<string, unknown>> {
    return (await this.call("info")).params;
  }

  async exec(opts: {
    command: string;
    argv?: string[];
    cwd?: string;
    env?: Record<string, string>;
    sessionId?: string;
    stdin?: Uint8Array;
    keepStdinOpen?: boolean;
  }): Promise<ExecProcess> {
    const params: Record<string, unknown> = { command: opts.command };
    if (opts.argv !== undefined) params.argv = opts.argv;
    if (opts.cwd !== undefined) params.cwd = opts.cwd;
    if (opts.env !== undefined) params.env = opts.env;
    if (opts.sessionId !== undefined) params.session_id = opts.sessionId;
    const { rpcId, slot } = this.allocateCall();
    await this.sendFrame({
      id: rpcId,
      method: "exec",
      params,
      data: opts.stdin,
      eof: !opts.keepStdinOpen,
    });
    const proc = new ExecProcess(this, rpcId, slot);
    await proc.prime();
    return proc;
  }

  async execRun(opts: {
    command: string;
    argv?: string[];
    cwd?: string;
    env?: Record<string, string>;
    sessionId?: string;
    stdin?: Uint8Array;
  }): Promise<ExecResult> {
    const proc = await this.exec(opts);
    const outChunks: Uint8Array[] = [];
    const errChunks: Uint8Array[] = [];
    let outLen = 0;
    let errLen = 0;
    for await (const chunk of proc.output()) {
      if (chunk.stream === "stderr") {
        errChunks.push(chunk.data);
        errLen += chunk.data.length;
      } else {
        outChunks.push(chunk.data);
        outLen += chunk.data.length;
      }
    }
    const { exitCode } = await proc.wait();
    return {
      exitCode,
      stdout: joinChunks(outChunks, outLen),
      stderr: joinChunks(errChunks, errLen),
      processId: proc.processId,
    };
  }

  async ptyOpen(opts: {
    command: string;
    argv?: string[];
    cwd?: string;
    env?: Record<string, string>;
    rows?: number;
    cols?: number;
  }): Promise<ExecProcess> {
    const params: Record<string, unknown> = {
      command: opts.command,
      rows: opts.rows ?? 24,
      cols: opts.cols ?? 80,
    };
    if (opts.argv !== undefined) params.argv = opts.argv;
    if (opts.cwd !== undefined) params.cwd = opts.cwd;
    if (opts.env !== undefined) params.env = opts.env;
    const { rpcId, slot } = this.allocateCall();
    await this.sendFrame({ id: rpcId, method: "pty_open", params, eof: false });
    const proc = new ExecProcess(this, rpcId, slot);
    await proc.prime();
    return proc;
  }

  async ptyResize(processId: string, rows: number, cols: number): Promise<void> {
    await this.call("pty_resize", { process_id: processId, rows, cols });
  }

  async procPs(): Promise<Array<Record<string, unknown>>> {
    const res = await this.call("proc_ps");
    return (res.params.processes as Array<Record<string, unknown>> | undefined) ?? [];
  }

  async procKill(processId: string, signal = 15): Promise<void> {
    await this.call("proc_kill", { process_id: processId, signal });
  }

  async cancel(processId: string): Promise<void> {
    await this.call("cancel", { process_id: processId });
  }

  async sessionCreate(opts?: { cwd?: string; env?: Record<string, string> }): Promise<Record<string, unknown>> {
    const params: Record<string, unknown> = {};
    if (opts?.cwd !== undefined) params.cwd = opts.cwd;
    if (opts?.env !== undefined) params.env = opts.env;
    return (await this.call("session_create", params)).params;
  }

  async sessionList(): Promise<string[]> {
    const res = await this.call("session_list");
    return ((res.params.sessions as string[] | undefined) ?? []).map(String);
  }

  async sessionRm(sessionId: string): Promise<void> {
    await this.call("session_rm", { session_id: sessionId });
  }

  async fsRead(path: string, opts?: { offset?: number; length?: number }): Promise<Uint8Array> {
    const params: Record<string, unknown> = { path };
    if (opts?.offset !== undefined) params.offset = opts.offset;
    if (opts?.length !== undefined) params.length = opts.length;
    return (await this.call("fs_read", params)).data;
  }

  async fsWrite(path: string, data: Uint8Array, opts?: { mode?: number }): Promise<bigint> {
    const params: Record<string, unknown> = { path };
    if (opts?.mode !== undefined) params.mode = opts.mode;
    const { rpcId, slot } = this.allocateCall();
    if (data.length <= CHUNK_SIZE) {
      await this.sendFrame({ id: rpcId, method: "fs_write", params, data, eof: true });
    } else {
      await this.sendFrame({ id: rpcId, method: "fs_write", params, eof: false });
      await this.sendContinuation(rpcId, data, true);
    }
    for (;;) {
      const item = await slot.next();
      if (item instanceof Error) throw item;
      if (item.error) {
        const code = String(item.params?.error_code ?? "internal");
        throw new GuestRPCError(code, item.error, item.params);
      }
      if (item.eof) {
        return BigInt(String(item.params?.bytes ?? data.length));
      }
    }
  }

  async fsStat(path: string): Promise<FileStat> {
    const res = await this.call("fs_stat", { path });
    return parseFileStat(res.params);
  }

  async fsList(path: string): Promise<FileStat[]> {
    const res = await this.call("fs_list", { path });
    const entries = (res.params.entries as Array<Record<string, unknown>> | undefined) ?? [];
    return entries.map(parseFileStat);
  }

  async fsMkdir(path: string): Promise<void> {
    await this.call("fs_mkdir", { path });
  }

  async fsRm(path: string, recursive = true): Promise<void> {
    await this.call("fs_rm", { path, recursive });
  }

  async fsRename(path: string, destination: string): Promise<void> {
    await this.call("fs_rename", { path, destination });
  }
}

export class PortForwardStream {
  readonly socket: net.Socket;
  private readonly chunks: Uint8Array[] = [];
  private ended = false;
  private err: Error | null = null;
  private waiters: Array<() => void> = [];

  constructor(socket: net.Socket, initial: Uint8Array = new Uint8Array(0)) {
    this.socket = socket;
    if (initial.length > 0) {
      this.chunks.push(initial.slice());
    }
    this.socket.on("data", (chunk: Uint8Array) => {
      this.chunks.push(new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength).slice());
      this.wake();
    });
    this.socket.on("end", () => {
      this.ended = true;
      this.wake();
    });
    this.socket.on("error", (err) => {
      this.err = new SiloTransportError(`port forward error: ${err.message}`);
      this.ended = true;
      this.wake();
    });
    this.socket.on("close", () => {
      this.ended = true;
      this.wake();
    });
    this.socket.resume();
  }

  private wake(): void {
    const pending = this.waiters;
    this.waiters = [];
    for (const fn of pending) fn();
  }

  async read(): Promise<Uint8Array | null> {
    for (;;) {
      const next = this.chunks.shift();
      if (next !== undefined) return next;
      if (this.err) throw this.err;
      if (this.ended) return null;
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }

  async readAll(): Promise<Uint8Array> {
    const out: Uint8Array[] = [];
    let total = 0;
    for (;;) {
      const chunk = await this.read();
      if (chunk === null) break;
      out.push(chunk);
      total += chunk.length;
    }
    return joinChunks(out, total);
  }

  write(data: Uint8Array): Promise<void> {
    return new Promise((resolve, reject) => {
      this.socket.write(data, (err) => {
        if (err) reject(new SiloTransportError(`port forward write failed: ${err.message}`));
        else resolve();
      });
    });
  }

  closeWrite(): Promise<void> {
    return new Promise((resolve) => {
      this.socket.end(() => resolve());
    });
  }

  async close(): Promise<void> {
    this.socket.destroy();
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close();
  }
}

export async function negotiatePortForward(
  socket: net.Socket,
  head: Uint8Array,
  port: number,
): Promise<PortForwardStream> {
  const decoder = new FrameDecoder(head);
  await new Promise<void>((resolve, reject) => {
    socket.write(
      encodeFrame({ id: "1", method: "port_forward", params: { port }, eof: true }),
      (err) => (err ? reject(new SiloTransportError(err.message)) : resolve()),
    );
  });

  const ready = await new Promise<Frame & { _leftover?: Uint8Array }>((resolve, reject) => {
    let pendingHead = head.slice();
    let settled = false;

    const cleanup = () => {
      socket.removeListener("data", onChunk);
      socket.removeListener("end", onEnd);
      socket.removeListener("error", onError);
    };

    const pushAndTry = (merged: Uint8Array) => {
      const localDec = new FrameDecoder(merged);
      try {
        const frame = localDec.popOne();
        const rest = localDec.takeRemainder();
        if (frame !== null) {
          settled = true;
          cleanup();
          socket.pause();
          resolve(Object.assign(frame, { _leftover: rest }));
          return;
        }
        pendingHead = rest;
      } catch (err) {
        settled = true;
        cleanup();
        socket.destroy();
        reject(err instanceof Error ? err : new SiloTransportError(String(err)));
      }
    };

    const onChunk = (chunk: Uint8Array) => {
      const bytes = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
      const merged = new Uint8Array(pendingHead.length + bytes.length);
      merged.set(pendingHead, 0);
      merged.set(bytes, pendingHead.length);
      pendingHead = new Uint8Array(0);
      pushAndTry(merged);
    };

    const onEnd = () => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(new SiloTransportError("EOF waiting for port_forward ready"));
    };

    const onError = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(new SiloTransportError(`port_forward handshake error: ${err.message}`));
    };

    if (pendingHead.length > 0) {
      const init = pendingHead;
      pendingHead = new Uint8Array(0);
      pushAndTry(init);
      if (settled) return;
    }

    socket.on("data", onChunk);
    socket.on("end", onEnd);
    socket.on("error", onError);
    socket.resume();
  });

  if (ready.error) {
    socket.destroy();
    const code = String(ready.params?.error_code ?? "internal");
    throw new GuestRPCError(code, ready.error, ready.params);
  }
  if (ready.eof || ready.params?.ready !== true) {
    socket.destroy();
    throw new SiloTransportError("guest rejected port_forward");
  }
  const leftover = (ready as Frame & { _leftover?: Uint8Array })._leftover ?? new Uint8Array(0);
  return new PortForwardStream(socket, leftover);
}

function parseFileStat(m: Record<string, unknown>): FileStat {
  return {
    path: String(m.path ?? ""),
    size: BigInt(String(m.size ?? "0")),
    mode: Number(m.mode ?? 0),
    uid: Number(m.uid ?? 0),
    gid: Number(m.gid ?? 0),
    mtimeSeconds: Number(m.mtime_seconds ?? 0),
    directory: Boolean(m.directory),
    symlink: Boolean(m.symlink),
  };
}

function joinChunks(chunks: Uint8Array[], totalLen: number): Uint8Array {
  if (chunks.length === 0) return new Uint8Array(0);
  if (chunks.length === 1) return chunks[0]!;
  const out = new Uint8Array(totalLen);
  let offset = 0;
  for (const c of chunks) {
    out.set(c, offset);
    offset += c.length;
  }
  return out;
}
