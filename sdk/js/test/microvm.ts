import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import {
  AdminClient, GuestErrorCode, GuestRPCError, SiloClient, WorkloadPortRefusedError, isAPIError, isOutcomeUnknown,
  isRetryable, mintCapability, sealSecretBundleForNamespace,
  type Action, type CreateSandboxRequest, type EgressPublicKey, type Session,
} from "../src/index.ts";

const root = process.env.SILO_E2E_ROOT!;
const admin = new AdminClient({ socketPath: `${root}/admin.sock` });
const actions: Action[] = [
  "sandbox:create", "sandbox:read", "sandbox:fork", "sandbox:renew", "sandbox:set_egress",
  "sandbox:capture", "sandbox:pause", "sandbox:resume", "sandbox:destroy", "snapshot:read",
  "snapshot:delete", "session:open", "port:open",
];

function business(ns: string, act = actions) {
  const token = mintCapability(readFileSync(`${root}/seed`), {
    kid: "e2e", ns, act, exp: new Date(Date.now() + 300_000).toISOString(),
  });
  return new SiloClient({ baseUrl: process.env.SILO_SDK_URL!, token });
}

const client = business("sdk");

function policy(key: EgressPublicKey, ns: string) {
  const host = "upstream.test";
  const blob = sealSecretBundleForNamespace(key, ns, { rules: [
    { host, kind: "header", header: "Authorization", value: process.env.SILO_SDK_HEADER! },
    { host, kind: "placeholder", placeholder: "TOKEN_SLOT", value: process.env.SILO_SDK_TOKEN! },
  ] });
  return { allowed_hosts: [host], sealed_blob: Buffer.from(blob).toString("base64") };
}

async function files(session: Session) {
  const directory = "/workspace/sdk";
  const path = `${directory}/data`;
  const data = Buffer.alloc(150_000, "\0abc");
  await session.fsMkdir({ path: directory });
  await session.fsWrite({ path, mode: 0o600 }, data);
  const [stat, content] = await Promise.all([session.fsStat({ path }), session.fsRead({ path })]);
  assert.equal(stat.size, data.length);
  assert.ok(data.equals(content));

  // @ts-expect-error JavaScript callers can omit recursive.
  await assert.rejects(session.fsRm({ path: directory }), TypeError);
  // @ts-expect-error A string must never authorize recursive deletion.
  await assert.rejects(session.fsRm({ path: directory, recursive: "true" }), TypeError);
  await assert.rejects(session.fsRm({ path: directory, recursive: false }),
    (err: unknown) => err instanceof GuestRPCError && err.code === GuestErrorCode.Conflict);
  const offset = 123;
  assert.ok(data.subarray(offset).equals(await session.fsRead({ path, offset, length: 0 })));
  await session.fsRename({ path, destination: path + "2" });
  const entries = await session.fsList({ path: directory });
  assert.deepEqual(entries.map(e => e.name), ["data2"]);
  await session.fsRm({ path: directory, recursive: true });
  await assert.rejects(session.fsStat({ path: directory }),
    (err: unknown) => err instanceof GuestRPCError && err.code === GuestErrorCode.NotFound);
}

async function ports(session: Session, sid: string) {
  await assert.rejects(client.openPort(sid, 8181),
    (err: unknown) => err instanceof WorkloadPortRefusedError && err.port === 8181);
  const pty = await session.openPTY({ command: "/usr/bin/fixture", argv: ["echo"], cols: 80, rows: 24 });
  try {
    await pty.resize(90, 30);
    let banner = "";
    while (!banner.includes("\n")) {
      const chunk = await pty.read();
      assert.ok(chunk);
      banner += Buffer.from(chunk).toString();
    }
    assert.equal(banner.trim(), "READY");
    const stream = await client.openPort(sid, 8181);
    try {
      await stream.write(Buffer.from("ping\0"));
      await stream.closeWrite();
      const received = [];
      for await (const chunk of stream) received.push(chunk);
      assert.equal(Buffer.concat(received).toString(), "ping\x0030 90\n");
    } finally {
      await stream.close();
    }
    assert.equal(await pty.wait(), 0);
  } finally {
    await pty.close();
  }
}

async function workload(sid: string) {
  const session = await client.openSession(sid);
  try {
    const shell = await session.createShellSession({ env: { VALUE: "inside" } });
    const [info, result] = await Promise.all([
      session.info(), session.exec({ command: 'printf %s "$VALUE"', session_id: shell }),
    ]);
    assert.equal(info.sandbox_id, sid);
    assert.equal(result.exitCode, 0);
    assert.equal(Buffer.from(result.stdout).toString(), "inside");
    await session.removeShellSession({ session_id: shell });
    const probe = await session.exec({ command: "/usr/bin/fixture", argv: ["reflect"] });
    assert.equal(probe.exitCode, 0);
    assert.match(Buffer.from(probe.stdout).toString(), /body=\[REDACTED\]$/);
    await files(session);
    await ports(session, sid);
  } finally {
    await session.close();
  }
}

async function exercise() {
  await client.healthz();
  const status = await admin.getNodeStatus();
  assert.ok(status.healthy);
  const image = await admin.importImage({ reference: process.env.SILO_SDK_IMAGE! });
  assert.deepEqual(await admin.getImage(image.digest), image);
  assert.deepEqual((await admin.listImages({ states: ["ready"] })).images, [image]);
  const labels = { project: "a=b+c", region: "a&b" };
  const req: CreateSandboxRequest = {
    source: { kind: "image", id: image.digest }, labels, ttl_seconds: 300,
    shape: { vcpus: 1, memory_mib: 384, disk_mib: 128 }, lifecycle: { on_expire: "destroy" },
  };
  const options = { idempotencyKey: "create" };
  const parent = await client.createSandbox(req, options);
  assert.deepEqual(parent.allowed_hosts, []);
  assert.deepEqual((await client.listSnapshots()).snapshots, []);
  assert.deepEqual(await client.createSandbox(req, options), parent);
  const sandbox_id = parent.id;
  await assert.rejects(business("other").getSandbox(sandbox_id), (e: unknown) => isAPIError(e, "NotFound"));
  await assert.rejects(business("sdk", ["sandbox:read"]).openSession(sandbox_id),
    (e: unknown) => isAPIError(e, "Forbidden"));
  const renewed = await client.renewSandbox({ sandbox_id, ttl_seconds: 600, expected_revision: parent.revision });
  await assert.rejects(client.destroySandbox({ sandbox_id, expected_revision: parent.revision }),
    (e: unknown) => isAPIError(e, "Conflict"));
  await assert.rejects(client.setEgress({ sandbox_id, expected_revision: renewed.revision,
    egress: policy(status.egress_public_key, "other") }), (e: unknown) => isAPIError(e, "InvalidInput"));
  const active = await client.setEgress({ sandbox_id, expected_revision: renewed.revision,
    egress: policy(status.egress_public_key, "sdk") });
  const child = await client.forkSandbox({ parent_sandbox_id: sandbox_id, ttl_seconds: 300 });
  const page = await client.listSandboxes({ labels, states: ["paused", "running"] });
  assert.deepEqual(page.sandboxes, [active]);
  await workload(child.id);
  await client.destroySandbox({ sandbox_id: child.id, expected_revision: child.revision });
  const snap = await client.captureSnapshot({ sandbox_id });
  assert.deepEqual(await client.getSnapshot(snap.id), snap);
  assert.deepEqual((await client.listSnapshots({ source_sandbox_id: sandbox_id })).snapshots, [snap]);
  await client.deleteSnapshot({ snapshot_id: snap.id });
  const paused = await client.pauseSandbox({ sandbox_id, expected_revision: active.revision });
  const resumed = await client.resumeSandbox({ sandbox_id, expected_revision: paused.revision });
  assert.equal(resumed.state, "running");
  assert.equal(resumed.revision, active.revision + 2);
  assert.ok((await admin.setDraining({ draining: true })).draining);
  writeFileSync(`${root}/sandbox`, sandbox_id);
}

async function recover(target: string) {
  const sandbox_id = readFileSync(`${root}/sandbox`, "utf8");
  await assert.rejects(client.captureSnapshot({ sandbox_id }, { idempotencyKey: "crash" }),
    (e: unknown) => isAPIError(e, "OutcomeUnknown") && isOutcomeUnknown(e) && !isRetryable(e) && e.targetId === target);
  const parent = await client.getSandbox(sandbox_id);
  await client.destroySandbox({ sandbox_id, expected_revision: parent.revision });
  await admin.deleteImage({ digest: parent.source.id });
}

const target = process.env.SILO_SDK_TARGET;
if (target) await recover(target);
else await exercise();
