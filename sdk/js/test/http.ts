import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { createServer as tcpServer, type Server } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { createServer as tlsServer } from "node:tls";
import { AdminClient } from "../src/admin.ts";
import { SiloClient } from "../src/client.ts";
import { isOutcomeUnknown, isRetryable, RetryPolicy, SiloAPIError, SiloTransportError, WorkloadPortRefusedError } from "../src/errors.ts";

async function listen(server: Server): Promise<string> {
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  return `127.0.0.1:${address.port}`;
}

const unavailable = JSON.stringify({ code: "Unavailable", recovery: "Retryable" });
const retryPolicy = new RetryPolicy({ baseDelayMs: 1 });

test("only keyed writes replay and OutcomeUnknown retains the reconciliation target", async () => {
  const attempts: Array<[string | undefined, string]> = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const data of req) body += data;
    attempts.push([req.headers["idempotency-key"] as string | undefined, body]);
    if (attempts.length === 1) res.writeHead(503).end(unavailable);
    else res.writeHead(504).end(JSON.stringify({
      code: "OutcomeUnknown", recovery: "OutcomeUnknown", target_id: "box", request_id: "trace",
      message: "Authorization: secret",
    }));
  });
  try {
    const client = new SiloClient({ baseUrl: "http://" + await listen(server), token: "cap", retryPolicy });
    const req = { sandbox_id: "box", ttl_seconds: 60, expected_revision: 4 };
    await assert.rejects(client.renewSandbox(req), isRetryable);
    assert.equal(attempts.length, 1);
    attempts.length = 0;
    await assert.rejects(client.renewSandbox(req, { idempotencyKey: "key" }), err => {
      assert(err instanceof SiloAPIError && isOutcomeUnknown(err) && !isRetryable(err));
      assert.equal(err.targetId, "box");
      assert.equal(err.requestId, "trace");
      assert.doesNotMatch(err.message, /secret/);
      return true;
    });
    assert.deepEqual(attempts, [["key", JSON.stringify(req)], ["key", JSON.stringify(req)]]);
  } finally {
    server.close();
  }
});

const imageTag = "registry.example.org:5000/team/base:v2";

test("admin imports a registry tag and a host .tar.zst path over the Unix socket", async () => {
  const dir = mkdtempSync(join(tmpdir(), "silo-"));
  const socketPath = join(dir, "admin.sock");
  const digest = "sha256:" + "a".repeat(64);
  const requests: unknown[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    requests.push([req.method, req.url, JSON.parse(body)]);
    res.end(JSON.stringify({ digest, state: "ready" }));
  });
  try {
    server.listen(socketPath);
    await once(server, "listening");
    const admin = new AdminClient({ socketPath, timeoutMs: 3000 });
    const references = [imageTag, "/srv/images/base.tar.zst"];
    for (const reference of references) {
      const image = await admin.importImage({ reference });
      assert.equal(image.digest, digest);
    }
    assert.deepEqual(requests, references.map(reference => ["POST", "/v1/admin/images", { reference }]));
  } finally {
    server.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("create sends the image tag and returns the resolved manifest digest", async () => {
  const digest = "sha256:" + "b".repeat(64);
  const requests: unknown[] = [];
  const server = createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    requests.push([req.method, req.url, JSON.parse(body).source]);
    res.end(JSON.stringify({ id: "box", source: { kind: "image", id: digest } }));
  });
  try {
    const client = new SiloClient({ baseUrl: "http://" + await listen(server), token: "cap" });
    const box = await client.createSandbox({
      source: { kind: "image", id: imageTag }, ttl_seconds: 300,
      shape: { vcpus: 1, memory_mib: 384, disk_mib: 128 }, lifecycle: { on_expire: "destroy" },
    });
    assert.deepEqual(requests, [["POST", "/v1/sandboxes", { kind: "image", id: imageTag }]]);
    assert.deepEqual(box.source, { kind: "image", id: digest });
  } finally {
    server.close();
  }
});

test("admin uses the Unix socket and retries read-only requests", async () => {
  const dir = mkdtempSync(join(tmpdir(), "silo-"));
  const socketPath = join(dir, "admin.sock");
  const paths: string[] = [];
  const server = createServer((req, res) => {
    paths.push(req.url!);
    if (paths.length === 1) res.writeHead(503).end(unavailable);
    else res.end('{"healthy":true}');
  });
  try {
    server.listen(socketPath);
    await once(server, "listening");
    const admin = new AdminClient({ socketPath, timeoutMs: 3000 });
    assert.equal((await admin.getNodeStatus()).healthy, true);
    assert.deepEqual(paths, ["/v1/admin/status", "/v1/admin/status"]);
  } finally {
    server.close();
    rmSync(dir, { recursive: true, force: true });
  }
});

test("a contradictory recovery class cannot trigger a replay through custom fetch", async () => {
  let attempts = 0;
  let redirect: string | undefined;
  const client = new SiloClient({
    baseUrl: "https://node", token: "cap", retryPolicy,
    fetch: async (_url, init) => {
      attempts++;
      redirect = init?.redirect;
      return Response.json({ code: "OutcomeUnknown", recovery: "Retryable" }, { status: 503 });
    },
  });
  await assert.rejects(client.getSandbox("box"), SiloTransportError);
  assert.equal(attempts, 1);
  assert.equal(redirect, "manual");
});

test("a stalled upgrade is cancelled without replaying the keyed admission", async () => {
  let attempts = 0;
  const server = tcpServer(socket => {
    socket.on("error", () => socket.destroy());
    socket.once("data", () => attempts++);
  });
  try {
    const client = new SiloClient({
      baseUrl: "http://" + await listen(server), token: "cap", timeoutMs: 150, retryPolicy,
    });
    await assert.rejects(client.openSession("box", { idempotencyKey: "key" }), { name: "TimeoutError" });
    assert.equal(attempts, 1);
  } finally {
    server.close();
  }
});

const switching = "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: silo-v1\r\n";

test("redirects cannot forward the capability on control or upgrade requests", async () => {
  const requests: string[] = [];
  const server = tcpServer(socket => socket.once("data", data => {
    requests.push(data.toString());
    socket.end("HTTP/1.1 307 Temporary Redirect\r\nLocation: /elsewhere\r\nContent-Length: 0\r\n\r\n");
  }));
  try {
    const client = new SiloClient({ baseUrl: "http://" + await listen(server), token: "cap" });
    await assert.rejects(client.getSandbox("box"), SiloTransportError);
    await assert.rejects(client.openSession("box"), SiloTransportError);
    assert.equal(requests.length, 2);
    for (const request of requests) assert.match(request, /authorization: Bearer cap/i);
  } finally {
    server.close();
  }
});

test("stream admission has side effects and only a valid upgrade can report port refusal", async () => {
  const busy = `HTTP/1.1 503 Service Unavailable\r\nContent-Length: ${unavailable.length}\r\n\r\n${unavailable}`;
  const refused = switching + "X-Silo-Port-Status: refused\r\n\r\n";
  const replies = [busy, busy, refused, refused.replace("silo-v1", "other"),
    switching + "X-Silo-Stream-Status: ready\r\nX-Silo-Stream-Status: ready\r\n\r\n"];
  const server = tcpServer(socket => socket.once("data", () => socket.end(replies.shift() ?? "")));
  try {
    const client = new SiloClient({ baseUrl: "http://" + await listen(server), token: "cap", retryPolicy });
    await assert.rejects(client.openSession("box"), isRetryable);
    await assert.rejects(client.openPort("box", 80, { idempotencyKey: "key" }), WorkloadPortRefusedError);
    await assert.rejects(client.openPort("box", 80), SiloTransportError);
    await assert.rejects(client.openSession("box"), SiloTransportError);
    assert.equal(replies.length, 0);
  } finally {
    server.close();
  }
});

test("TLS verifies peers before sending credentials and preserves upgrade head and half-close", async () => {
  const pem = execFileSync("openssl", ["req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
    "-nodes", "-keyout", "-", "-out", "-", "-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
    { encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
  const cert = pem.slice(pem.indexOf("-----BEGIN CERTIFICATE"));
  const requests: string[] = [];
  const server = tlsServer({ key: pem, cert, allowHalfOpen: true }, socket => {
    socket.once("data", data => {
      requests.push(data.toString());
      if (!/upgrade: silo-v1/i.test(data.toString())) {
        socket.end('HTTP/1.1 200 OK\r\nContent-Length: 12\r\n\r\n{"id":"box"}');
        return;
      }
      socket.write(switching + "X-Silo-Port-Status: ready\r\n\r\nhead");
      let tail = "";
      socket.on("data", chunk => tail += chunk);
      socket.on("end", () => socket.end(tail));
    });
  });
  try {
    const options = { baseUrl: "https://" + await listen(server), token: "cap", timeoutMs: 3000 };
    const untrusted = new SiloClient(options);
    await assert.rejects(untrusted.getSandbox("box"), SiloTransportError);
    await assert.rejects(untrusted.openPort("box", 80), SiloTransportError);
    const wrongName = new SiloClient({ ...options, tls: { ca: cert, servername: "wrong.invalid" } });
    await assert.rejects(wrongName.openPort("box", 80), SiloTransportError);
    assert.equal(requests.length, 0);
    const client = new SiloClient({ ...options, tls: { ca: cert, servername: "localhost" } });
    assert.equal((await client.getSandbox("box")).id, "box");
    const controller = new AbortController();
    const port = await client.openPort("box", 80, { signal: controller.signal });
    controller.abort();
    try {
      await port.write(Buffer.from("tail"));
      await port.closeWrite();
      const chunks: Uint8Array[] = [];
      const signal = AbortSignal.timeout(3000);
      for (let chunk; (chunk = await port.read(signal)) !== null;) chunks.push(chunk);
      assert.equal(Buffer.concat(chunks).toString(), "headtail");
    } finally {
      await port.close();
    }
  } finally {
    server.close();
  }
});
