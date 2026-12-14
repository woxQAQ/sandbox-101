import assert from "node:assert/strict";
import net from "node:net";
import test from "node:test";

import {
  FrameDecoder,
  RetryPolicy,
  SiloAPIError,
  SiloClient,
  StreamOverflowError,
  encodeFrame,
  openUpgrade,
} from "../src/index.ts";

const textEncoder = new TextEncoder();
const textDecoder = new TextDecoder("utf-8");

function concat(a: Uint8Array, b: Uint8Array): Uint8Array {
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return out;
}

function findHeaderSep(buf: Uint8Array): number {
  for (let i = 0; i + 3 < buf.length; i++) {
    if (buf[i] === 13 && buf[i + 1] === 10 && buf[i + 2] === 13 && buf[i + 3] === 10) return i;
  }
  return -1;
}

class FakeSiloServer {
  readonly server: net.Server;
  url = "";
  claimAttempts = 0;
  stickyHead = false;
  readonly files = new Map<string, Uint8Array>();
  private readonly sockets = new Set<net.Socket>();

  constructor() {
    this.server = net.createServer({ allowHalfOpen: true }, (socket) => {
      this.sockets.add(socket);
      socket.once("close", () => this.sockets.delete(socket));
      this.handleSocket(socket);
    });
  }

  async start(): Promise<void> {
    await new Promise<void>((resolve) => {
      this.server.listen(0, "127.0.0.1", () => resolve());
    });
    const addr = this.server.address() as net.AddressInfo;
    this.url = `http://127.0.0.1:${addr.port}`;
  }

  async close(): Promise<void> {
    for (const s of this.sockets) {
      s.destroy();
    }
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  private handleSocket(socket: net.Socket): void {
    let buf = new Uint8Array(0);
    let upgraded = false;
    let reqMeta: { method: string; path: string; headers: Record<string, string>; contentLen: number } | null = null;

    const sendHTTP = (status: number, payload: unknown, extra: Record<string, string> = {}) => {
      const body = payload === undefined ? new Uint8Array(0) : textEncoder.encode(JSON.stringify(payload));
      const lines = [
        `HTTP/1.1 ${status} OK`,
        "Content-Type: application/json",
        `Content-Length: ${body.length}`,
        "Connection: close",
        ...Object.entries(extra).map(([k, v]) => `${k}: ${v}`),
      ];
      socket.end(concat(textEncoder.encode(`${lines.join("\r\n")}\r\n\r\n`), body));
    };

    const handleHTTP = (method: string, path: string, headers: Record<string, string>, body: Uint8Array) => {
      if (method === "POST" && path === "/v1/claim") {
        this.claimAttempts += 1;
        if (headers["idempotency-key"] === "retry-me" && this.claimAttempts === 1) {
          sendHTTP(429, { code: "resource_exhausted", message: "busy" }, { "Should-Retry": "true", "Retry-After": "0.01" });
          return;
        }
        if (headers["idempotency-key"] === "unknown-outcome") {
          sendHTTP(503, { code: "result_unknown", message: "uncertain" }, { "Should-Retry": "false" });
          return;
        }
        if (headers["idempotency-key"] === "unclassified-500") {
          sendHTTP(500, { code: "internal", message: "boom" });
          return;
        }
        const parsed = JSON.parse(textDecoder.decode(body)) as Record<string, unknown>;
        sendHTTP(201, {
          sandbox: {
            id: "sb-1",
            tenant_id: "t1",
            state: "running",
            image: parsed.image ?? "img",
            shape: parsed.shape ?? { vcpus: 1, memory_mib: 128, disk_mib: 64 },
            deadline: "2030-01-01T00:00:00Z",
            paused_until: "0001-01-01T00:00:00Z",
            ttl_seconds: 300,
            on_expire: "kill",
            auto_renew: false,
            metadata: parsed.metadata ?? {},
            policy: parsed.policy ?? { mode: "none" },
            config_revision: 1,
            creation_epoch: "ep-1",
            created_at: "2026-01-01T00:00:00Z",
          },
          token: "sb_tok_1",
        });
        return;
      }
      if (method === "POST" && path.includes("/preview")) {
        sendHTTP(200, { url: "/preview/signed.sig/" });
        return;
      }
      sendHTTP(404, { code: "not_found", message: "not found" }, { "Should-Retry": "false" });
    };

    const startUpgrade = (initial: Uint8Array) => {
      upgraded = true;
      const respHead = textEncoder.encode("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: sandbox-v1\r\n\r\n");
      if (this.stickyHead) {
        socket.end(concat(respHead, textEncoder.encode("STICKY_HEAD_BYTES")));
        return;
      }
      socket.write(respHead);
      const dec = new FrameDecoder(initial);
      const writeBufs = new Map<string, { target: string; chunks: Uint8Array[] }>();
      let portForwardMode = false;
      let pfIncoming: Uint8Array[] = [];

      const handleFrames = (frames: ReturnType<FrameDecoder["drain"]>) => {
        for (const frame of frames) {
          if (frame.method === "port_forward") {
            portForwardMode = true;
            // Glue ready frame + raw banner in a single write to verify popOne leftover handling.
            socket.write(
              concat(
                encodeFrame({ id: frame.id, method: "port_forward", params: { ready: true }, eof: false }),
                textEncoder.encode("banner:"),
              ),
            );
            return;
          }
          if (frame.method === "info") {
            socket.write(encodeFrame({ id: frame.id, method: "info", params: { protocol: 1, active: true }, eof: true }));
          } else if (frame.method === "flood") {
            for (let i = 0; i < 12; i++) {
              socket.write(
                encodeFrame({
                  id: frame.id,
                  method: "flood",
                  params: { stream: "stdout", sequence: i },
                  data: new Uint8Array(16).fill(120),
                  eof: false,
                }),
              );
            }
            socket.write(encodeFrame({ id: frame.id, method: "flood", params: { exit_code: 0 }, eof: true }));
          } else if (frame.method === "exec") {
            socket.write(encodeFrame({ id: frame.id, method: "exec", params: { started: true, process_id: "p1", pid: 123 }, eof: false }));
            socket.write(encodeFrame({ id: frame.id, method: "exec", params: { stream: "stdout", sequence: 1 }, data: textEncoder.encode("hello\n"), eof: false }));
            socket.write(encodeFrame({ id: frame.id, method: "exec", params: { exit_code: 0, process_id: "p1" }, eof: true }));
          } else if (frame.method === "fs_write") {
            const target = String(frame.params?.path ?? "");
            const chunks = frame.data && frame.data.length > 0 ? [frame.data] : [];
            if (frame.eof) {
              const joined = joinAll(chunks);
              this.files.set(target, joined);
              socket.write(encodeFrame({ id: frame.id, method: "fs_write", params: { bytes: String(joined.length) }, eof: true }));
            } else {
              writeBufs.set(frame.id ?? "", { target, chunks });
            }
          } else if (!frame.method && writeBufs.has(frame.id ?? "")) {
            const entry = writeBufs.get(frame.id ?? "")!;
            if (frame.data && frame.data.length > 0) entry.chunks.push(frame.data);
            if (frame.eof) {
              writeBufs.delete(frame.id ?? "");
              const joined = joinAll(entry.chunks);
              this.files.set(entry.target, joined);
              socket.write(encodeFrame({ id: frame.id, method: "fs_write", params: { bytes: String(joined.length) }, eof: true }));
            }
          } else if (frame.method === "fs_read") {
            const target = String(frame.params?.path ?? "");
            const data = this.files.get(target) ?? new Uint8Array(0);
            socket.write(encodeFrame({ id: frame.id, method: "fs_read", data, eof: false }));
            socket.write(encodeFrame({ id: frame.id, method: "fs_read", params: { bytes: String(data.length) }, eof: true }));
          } else if (frame.method === "fs_stat") {
            const target = String(frame.params?.path ?? "");
            socket.write(
              encodeFrame({
                id: frame.id,
                method: "fs_stat",
                params: {
                  path: target,
                  size: "9007199254740995",
                  mode: 420,
                  uid: 1000,
                  gid: 1000,
                  mtime_seconds: 1700000000,
                  directory: false,
                  symlink: false,
                },
                eof: true,
              }),
            );
          }
        }
      };

      socket.removeAllListeners("data");
      socket.on("data", (chunk: Uint8Array) => {
        const bytes = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength).slice();
        if (portForwardMode) {
          pfIncoming.push(bytes);
          return;
        }
        handleFrames(dec.feed(bytes));
      });
      socket.on("end", () => {
        if (portForwardMode) {
          socket.end(concat(textEncoder.encode("echo:"), joinAll(pfIncoming)));
        } else {
          socket.end();
        }
      });
      handleFrames(dec.drain());
    };

    socket.on("data", (chunk: Uint8Array) => {
      if (upgraded) return;
      const bytes = new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength);
      buf = concat(buf, bytes);
      if (!reqMeta) {
        const sep = findHeaderSep(buf);
        if (sep === -1) return;
        const headText = textDecoder.decode(buf.subarray(0, sep));
        const lines = headText.split("\r\n");
        const [method = "", path = ""] = (lines[0] ?? "").split(" ");
        const headers: Record<string, string> = {};
        for (let i = 1; i < lines.length; i++) {
          const line = lines[i] ?? "";
          const idx = line.indexOf(":");
          if (idx !== -1) headers[line.slice(0, idx).trim().toLowerCase()] = line.slice(idx + 1).trim();
        }
        const rest = buf.slice(sep + 4);
        if (path.endsWith("/connect") && (headers.upgrade ?? "").toLowerCase() === "sandbox-v1") {
          startUpgrade(rest);
          return;
        }
        const contentLen = Number.parseInt(headers["content-length"] ?? "0", 10) || 0;
        reqMeta = { method, path, headers, contentLen };
        buf = rest;
      }
      if (reqMeta && buf.length >= reqMeta.contentLen) {
        handleHTTP(reqMeta.method, reqMeta.path, reqMeta.headers, buf.subarray(0, reqMeta.contentLen));
      }
    });
  }
}

function joinAll(chunks: Uint8Array[]): Uint8Array {
  let len = 0;
  for (const c of chunks) len += c.length;
  const out = new Uint8Array(len);
  let off = 0;
  for (const c of chunks) {
    out.set(c, off);
    off += c.length;
  }
  return out;
}

test("SiloClient control retries, sandbox-v1 upgrade, overflow isolation, and port_forward half-close", async () => {
  const srv = new FakeSiloServer();
  await srv.start();
  try {
    const client = new SiloClient({
      endpoint: srv.url,
      token: "tenant_tok",
      retryPolicy: new RetryPolicy({ maxAttempts: 3, baseDelayMs: 10 }),
    });

    // Retry on 429 Should-Retry: true with Idempotency-Key.
    const delivery = await client.claim(
      {
        image: "team/guest:v1",
        shape: { vcpus: 1, memory_mib: 128, disk_mib: 64 },
        metadata: { env: "test" },
        policy: { mode: "none" },
      },
      { idempotencyKey: "retry-me" },
    );
    assert.equal(delivery.sandbox.id, "sb-1");
    assert.deepEqual(delivery.sandbox.metadata, { env: "test" });
    assert.equal(srv.claimAttempts, 2);

    // result_unknown must NEVER retry.
    srv.claimAttempts = 0;
    await assert.rejects(
      () =>
        client.claim(
          { image: "img", shape: { vcpus: 1, memory_mib: 128, disk_mib: 64 }, policy: { mode: "none" } },
          { idempotencyKey: "unknown-outcome" },
        ),
      (err: unknown) => {
        assert.ok(err instanceof SiloAPIError);
        assert.equal(err.code, "result_unknown");
        assert.equal(err.shouldRetry, false);
        return true;
      },
    );
    assert.equal(srv.claimAttempts, 1);

    // Unclassified 500 preserves shouldRetry=null and never retries.
    srv.claimAttempts = 0;
    await assert.rejects(
      () =>
        client.claim(
          { image: "img", shape: { vcpus: 1, memory_mib: 128, disk_mib: 64 }, policy: { mode: "none" } },
          { idempotencyKey: "unclassified-500" },
        ),
      (err: unknown) => {
        assert.ok(err instanceof SiloAPIError);
        assert.equal(err.shouldRetry, null);
        return true;
      },
    );
    assert.equal(srv.claimAttempts, 1);

    // Preview URL.
    const preview = await client.sandbox("sb-1", { token: delivery.token }).preview({ port: 8000 });
    assert.equal(preview.url, "/preview/signed.sig/");

    // Multi-chunk fsWrite (>64 KiB) + fsRead + BigInt fsStat + execRun.
    const big = new Uint8Array(70 * 1024).fill(65);
    const conn = await client.connect("sb-1");
    try {
      assert.equal((await conn.info()).active, true);
      const written = await conn.fsWrite("/home/sandbox/big.bin", big, { mode: 0o644 });
      assert.equal(written, BigInt(big.length));
      assert.deepEqual(await conn.fsRead("/home/sandbox/big.bin"), big);
      const st = await conn.fsStat("/home/sandbox/big.bin");
      assert.equal(st.size, 9007199254740995n);
      const execRes = await conn.execRun({ command: "echo hi" });
      assert.equal(execRes.exitCode, 0);
      assert.equal(textDecoder.decode(execRes.stdout), "hello\n");
    } finally {
      await conn.close();
    }

    // Overflow on RPC #1 must NOT stall RPC #2 (info) on the same connection.
    const conn2 = await client.connect("sb-1", { maxQueue: 2 });
    try {
      const { rpcId, slot } = conn2.allocateCall();
      await conn2.sendFrame({ id: rpcId, method: "flood", eof: true });
      assert.equal((await conn2.info()).active, true);
      let sawOverflow = false;
      for (;;) {
        const item = await slot.next();
        if (item instanceof Error) {
          assert.ok(item instanceof StreamOverflowError);
          sawOverflow = true;
          break;
        }
      }
      assert.equal(sawOverflow, true);
    } finally {
      await conn2.close();
    }

    // Sticky 101 + head bytes in same TCP packet must be preserved intact.
    srv.stickyHead = true;
    const upgraded = await openUpgrade({ endpoint: srv.url, sandboxId: "sb-1", token: "tenant_tok" });
    upgraded.socket.destroy();
    assert.equal(textDecoder.decode(upgraded.head), "STICKY_HEAD_BYTES");
    srv.stickyHead = false;

    // Dedicated portForward with glued ready+banner and TCP half-close (allowHalfOpen).
    const pf = await client.portForward("sb-1", 8080);
    try {
      await pf.write(textEncoder.encode("js-ping"));
      await pf.closeWrite();
      const resp = await pf.readAll();
      assert.equal(textDecoder.decode(resp), "banner:echo:js-ping");
    } finally {
      await pf.close();
    }
  } finally {
    await srv.close();
  }
});
