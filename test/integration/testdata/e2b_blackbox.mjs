import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { Sandbox } from "e2b";

const workDir = process.env.SILO_WORK_DIR;
const hasBash = fs.existsSync("/bin/bash");
const shell = hasBash ? ["/bin/bash", "-l", "-c"] : ["/bin/sh", "-c"];

const sbx = await Sandbox.create("base", {
  timeoutMs: 180_000,
  metadata: { suite: "js-blackbox" },
  envs: { E2B_JS: "yes" },
});
assert.equal(await sbx.isRunning(), true);

await sbx.setTimeout(90_000);
const res = await sbx.commands.run("printf 'js-cmd-out'; printf 'js-cmd-err' >&2", { shell });
assert.equal(res.exitCode, 0);
assert.equal(res.stdout, "js-cmd-out");
assert.equal(res.stderr, "js-cmd-err");

const bg = await sbx.commands.run('while read line; do printf "%s\\n" "$line"; done', {
  shell,
  stdin: true,
  background: true,
});
await sbx.commands.sendStdin(bg.pid, "js-stdin-ok\n");
await sbx.commands.closeStdin(bg.pid);
const bgRes = await bg.wait();
assert.equal(bgRes.exitCode, 0);
assert.ok(bgRes.stdout.includes("js-stdin-ok"), bgRes.stdout);

const f1 = path.join(workDir, "js-hello.txt");
const f2 = path.join(workDir, "js-renamed.txt");
await sbx.files.write(f1, "js-e2b-body");
assert.equal(await sbx.files.read(f1), "js-e2b-body");
const info = await sbx.files.getInfo(f1);
assert.equal(info.size, "js-e2b-body".length);
assert.equal(info.mode & 0o777, 0o644);
await sbx.files.rename(f1, f2);
assert.equal(await sbx.files.exists(f2), true);
await sbx.files.remove(f2);
assert.equal(await sbx.files.exists(f2), false);

if (hasBash) {
  let ptyOut = "";
  const pty = await sbx.pty.create({
    cols: 80,
    rows: 24,
    onData: (data) => {
      ptyOut += new TextDecoder().decode(data);
    },
  });
  await sbx.pty.resize(pty.pid, { cols: 100, rows: 30 });
  await sbx.pty.sendInput(pty.pid, new TextEncoder().encode("echo JS_PTY_OK\nexit\n"));
  assert.equal((await pty.wait()).exitCode, 0);
  assert.ok(ptyOut.includes("JS_PTY_OK"), ptyOut);
}

assert.equal(await sbx.kill(), true);
assert.equal(await Sandbox.kill(sbx.sandboxId), false);
