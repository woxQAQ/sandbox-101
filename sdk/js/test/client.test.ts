import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import test from "node:test";
import { fileURLToPath } from "node:url";
import "./http.ts";

test("native SDK on KVM and capture recovery after daemon restart", { timeout: 240_000 }, () => {
  const result = spawnSync("go", [
    "test", "-count=1", "-overlay=../sdk/python/tests/testdata/overlay.json",
    "node_test.go", "image_test.go", "egress_test.go", "lifecycle_test.go",
  ], {
    cwd: fileURLToPath(new URL("../../../e2e/", import.meta.url)),
    env: {
      ...process.env,
      SILO_SDK_RUNTIME: process.execPath,
      SILO_SDK_CASE: fileURLToPath(new URL("./microvm.ts", import.meta.url)),
    },
    stdio: "inherit",
  });
  if (result.error) throw result.error;
  assert.equal(result.status, 0);
});
