import assert from "node:assert/strict";
import { mkdir, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { resolveRustCliPath } from "../drivers/rust-standalone.mjs";

test("resolveRustCliPath reuses PI_CONFORMANCE_RUST_BIN without calling build", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "pi-rust-cli-env-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const prebuilt = join(root, "prebuilt-pi");
  await writeFile(prebuilt, "fake-binary");

  let buildCalls = 0;
  const resolved = await resolveRustCliPath({
    repositoryRoot: root,
    env: { PI_CONFORMANCE_RUST_BIN: prebuilt },
    build: async () => {
      buildCalls += 1;
    },
  });

  assert.equal(buildCalls, 0);
  assert.equal(resolved, await realpath(prebuilt));
});

test("resolveRustCliPath fails fast when PI_CONFORMANCE_RUST_BIN points to a missing path", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "pi-rust-cli-missing-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const missing = join(root, "does-not-exist");

  let buildCalls = 0;
  await assert.rejects(
    resolveRustCliPath({
      repositoryRoot: root,
      env: { PI_CONFORMANCE_RUST_BIN: missing },
      build: async () => {
        buildCalls += 1;
      },
    }),
    /PI_CONFORMANCE_RUST_BIN/,
  );
  assert.equal(buildCalls, 0);
});

test("resolveRustCliPath falls back to build when PI_CONFORMANCE_RUST_BIN is unset or whitespace", async (t) => {
  const root = await mkdtemp(join(tmpdir(), "pi-rust-cli-fallback-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const binaryName = process.platform === "win32" ? "pi.exe" : "pi";
  const builtPath = join(root, "target", "debug", binaryName);

  for (const env of [{}, { PI_CONFORMANCE_RUST_BIN: "   " }]) {
    let buildCalls = 0;
    const resolved = await resolveRustCliPath({
      repositoryRoot: root,
      env,
      build: async (cwd) => {
        assert.equal(cwd, root);
        buildCalls += 1;
        await mkdir(join(root, "target", "debug"), { recursive: true });
        await writeFile(builtPath, "built-binary");
      },
    });
    assert.equal(buildCalls, 1);
    assert.equal(resolved, await realpath(builtPath));
  }
});
