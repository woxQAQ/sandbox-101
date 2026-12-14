import assert from "node:assert/strict";
import path from "node:path";

import { SiloClient } from "../../../sdk/js/src/index.ts";

const endpoint = process.env.SILO_ENDPOINT!;
const token = process.env.SILO_TOKEN!;
const sandboxId = process.env.SILO_SANDBOX_ID!;
const filePath = path.join(process.env.SILO_WORK_DIR!, `native-js-${process.versions.bun ? "bun" : "node"}.bin`);

const client = new SiloClient({ endpoint, token });
const conn = await client.connect(sandboxId);
try {
  const info = await conn.info();
  assert.equal(info.portal, "workload");

  const res = await conn.execRun({ command: "printf 'js-out'; printf 'js-err' >&2" });
  assert.equal(res.exitCode, 0);
  assert.equal(new TextDecoder().decode(res.stdout), "js-out");
  assert.equal(new TextDecoder().decode(res.stderr), "js-err");

  const data = new Uint8Array(70 * 1024).fill(42);
  assert.equal(await conn.fsWrite(filePath, data, { mode: 0o644 }), BigInt(data.length));
  assert.deepEqual(await conn.fsRead(filePath), data);
  assert.equal((await conn.fsStat(filePath)).size, BigInt(data.length));
} finally {
  await conn.close();
}
