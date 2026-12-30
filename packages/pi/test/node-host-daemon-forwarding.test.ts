import assert from "node:assert/strict";
import { chmodSync, mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";

import { PiNodeHost } from "../src/index.js";
import { detectNativeDaemonSubcommand } from "../src/host/node-host.js";
import type { NativeBinding } from "../src/host/native-binding.js";
import { CompatibilityResolver } from "../src/runtime/compatibility-resolver.js";
import { ExtensionHost } from "../src/runtime/extension-host.js";

test("forwards daemon, approve, and reject directly to native binary without booting ExtensionHost", async () => {
  if (process.platform === "win32") return;

  const dir = mkdtempSync(join(tmpdir(), "pi-node-daemon-forward-"));
  const markerPath = join(dir, "forwarded-args.json");
  const fakeBin = join(dir, "fake-pi");
  writeFileSync(
    fakeBin,
    `#!/bin/sh\nprintf '%s\\n' "$@" > "${markerPath}"\nexit 0\n`,
    "utf8",
  );
  chmodSync(fakeBin, 0o755);

  const prevBin = process.env.PI_RS_NATIVE_BIN;
  process.env.PI_RS_NATIVE_BIN = fakeBin;
  try {
    for (const args of [
      ["daemon", "status", "--json"],
      ["approve", "appr-123"],
      ["reject", "appr-456", "--reason", "not now"],
    ]) {
      let bindingCalled = false;
      let extensionDispatched = false;
      const customExtHost = new ExtensionHost();
      const origDispatch = customExtHost.dispatch.bind(customExtHost);
      customExtHost.dispatch = async (op, ctx) => {
        extensionDispatched = true;
        return origDispatch(op, ctx);
      };
      const mockBinding: NativeBinding = {
        runPi: async () => {
          bindingCalled = true;
          return 99;
        },
      };

      const host = new PiNodeHost({
        arguments: args,
        extensionHost: customExtHost,
        nativeBinding: mockBinding,
      });
      const code = await host.runWithExitCode();
      assert.equal(code, 0);
      assert.equal(
        bindingCalled,
        false,
        `expected native binary forwarding instead of NAPI runPi for ${args.join(" ")}`,
      );
      assert.equal(extensionDispatched, false);
    }
  } finally {
    if (prevBin === undefined) delete process.env.PI_RS_NATIVE_BIN;
    else process.env.PI_RS_NATIVE_BIN = prevBin;
    rmSync(dir, { recursive: true, force: true });
  }
});

test("falls back to NAPI runPi without initializing ExtensionHost when no standalone native binary exists", async () => {
  const prevBin = process.env.PI_RS_NATIVE_BIN;
  const prevScript = process.env.PI_CLI_SCRIPT_ENTRYPOINT;
  process.env.PI_RS_NATIVE_BIN = "";
  delete process.env.PI_CLI_SCRIPT_ENTRYPOINT;
  try {
    let seenArgs: string[] = [];
    let seenScriptEntrypoint: string | undefined;
    const mockBinding: NativeBinding = {
      runPi: async (args) => {
        seenArgs = args;
        seenScriptEntrypoint = process.env.PI_CLI_SCRIPT_ENTRYPOINT;
        return 0;
      },
    };
    const host = new PiNodeHost({
      arguments: ["daemon", "status"],
      nativeBinding: mockBinding,
    });
    const code = await host.runWithExitCode();
    assert.equal(code, 0);
    assert.deepEqual(seenArgs, ["daemon", "status"]);
    if (process.argv[1]) {
      assert.equal(seenScriptEntrypoint, process.argv[1]);
    }
  } finally {
    if (prevBin === undefined) delete process.env.PI_RS_NATIVE_BIN;
    else process.env.PI_RS_NATIVE_BIN = prevBin;
    if (prevScript === undefined) delete process.env.PI_CLI_SCRIPT_ENTRYPOINT;
    else process.env.PI_CLI_SCRIPT_ENTRYPOINT = prevScript;
  }
});

test("runs bare and --takeover attach via NAPI runPi with lazy ExtensionHost ready for Ctrl-T takeover", async () => {
  if (process.platform === "win32") return;

  const dir = mkdtempSync(join(tmpdir(), "pi-node-attach-takeover-"));
  const fakeBin = join(dir, "fake-pi");
  writeFileSync(fakeBin, "#!/bin/sh\nexit 42\n", "utf8");
  chmodSync(fakeBin, 0o755);

  const prevBin = process.env.PI_RS_NATIVE_BIN;
  process.env.PI_RS_NATIVE_BIN = fakeBin;
  try {
    for (const args of [
      ["--agent-dir", "/tmp/pi-agent", "attach", "sess-1"],
      ["attach", "sess-1", "--takeover"],
    ]) {
      let seenArgs: string[] = [];
      let capturedCallback: Parameters<NativeBinding["runPi"]>[1] | undefined;
      let lazyHostBeforeTakeover: unknown;
      const mockBinding: NativeBinding = {
        runPi: async (runArgs, callback) => {
          seenArgs = runArgs;
          capturedCallback = callback;
          lazyHostBeforeTakeover = (
            host as unknown as { _extensionHost?: ExtensionHost }
          )._extensionHost;
          return 0;
        },
      };
      const host = new PiNodeHost({
        arguments: args,
        nativeBinding: mockBinding,
      });
      const code = await host.runWithExitCode();
      assert.equal(code, 0);
      assert.deepEqual(seenArgs, args);
      assert.equal(
        lazyHostBeforeTakeover,
        undefined,
        `ExtensionHost must remain uninitialized during attach until takeover dispatches (${args.join(" ")})`,
      );
      assert.equal(typeof capturedCallback, "function");

      // Simulate Ctrl-T / --takeover invoking the JS callback and verify lazy ExtensionHost boots on demand.
      await assert.rejects(() => capturedCallback!("__unknown_op_probe__"));
      assert.ok(
        (host as unknown as { _extensionHost?: ExtensionHost })._extensionHost instanceof
          ExtensionHost,
        "ExtensionHost should lazily instantiate when Ctrl-T local takeover dispatches an operation",
      );
    }
  } finally {
    if (prevBin === undefined) delete process.env.PI_RS_NATIVE_BIN;
    else process.env.PI_RS_NATIVE_BIN = prevBin;
    rmSync(dir, { recursive: true, force: true });
  }
});

test("PiNodeHost fast-paths zero-extension lifecycle dispatches without booting ExtensionHost", async () => {
  let capturedCallback: Parameters<NativeBinding["runPi"]>[1] | undefined;
  const mockBinding: NativeBinding = {
    runPi: async (_args, callback) => {
      capturedCallback = callback;
      return 0;
    },
  };
  const host = new PiNodeHost({
    arguments: ["--no-extensions"],
    nativeBinding: mockBinding,
  });
  assert.equal(await host.runWithExitCode(), 0);
  assert.equal(typeof capturedCallback, "function");

  const trustJson = await capturedCallback!(
    JSON.stringify({
      type: "evaluateProjectTrust",
      request: { extensionPaths: [], mode: "tui" },
    }),
  );
  assert.deepEqual(JSON.parse(trustJson), { remember: false, errors: [] });

  const genJson = await capturedCallback!(
    JSON.stringify({
      type: "prepareGeneration",
      request: {
        projectTrusted: true,
        extensionPaths: [],
        mode: "tui",
        flagValues: {},
        mcpServerMutations: [],
      },
    }),
  );
  const manifest = JSON.parse(genJson) as { generationId: string; agentPlugins: unknown[] };
  assert.match(manifest.generationId, /^js-empty-/);
  assert.deepEqual(manifest.agentPlugins, []);

  const hooksJson = await capturedCallback!(
    JSON.stringify({
      type: "snapshotHooks",
      generationId: manifest.generationId,
      hook: "context",
    }),
  );
  assert.deepEqual(JSON.parse(hooksJson), { callbacks: [] });

  assert.equal(
    (host as unknown as { _extensionHost?: ExtensionHost })._extensionHost,
    undefined,
    "zero-extension startup must not boot ExtensionHost",
  );

  // Boot ExtensionHost on a real non-empty operation, then retire the earlier empty generation cleanly.
  await assert.rejects(() => capturedCallback!("__force_boot__"));
  assert.ok(
    (host as unknown as { _extensionHost?: ExtensionHost })._extensionHost instanceof ExtensionHost,
  );
  const retireJson = await capturedCallback!(
    JSON.stringify({
      type: "retireGeneration",
      generationId: manifest.generationId,
    }),
  );
  assert.equal(retireJson, "null");
});

test("CompatibilityResolver evaluates virtual module loaders lazily and memoizes them", () => {
  const require = createRequire(import.meta.url);
  let piLoads = 0;
  let tuiLoads = 0;
  const piMod = { marker: "pi" };
  const tuiMod = { marker: "tui" };

  const resolver = new CompatibilityResolver(require, {
    pi: () => {
      piLoads += 1;
      return piMod;
    },
    tui: () => {
      tuiLoads += 1;
      return tuiMod;
    },
  });

  // Checking membership (what jiti does on every import) must not load either module.
  assert.equal("@earendil-works/pi-coding-agent" in resolver.virtualModules, true);
  assert.equal("@mariozechner/pi-tui" in resolver.virtualModules, true);
  assert.equal(piLoads, 0);
  assert.equal(tuiLoads, 0);

  // Accessing a pi entrypoint loads only pi once and leaves pi-tui untouched.
  assert.equal(resolver.virtualModules["@earendil-works/pi-coding-agent"], piMod);
  assert.equal(resolver.virtualModules["@mariozechner/pi-ai"], piMod);
  assert.equal(piLoads, 1);
  assert.equal(tuiLoads, 0);

  // Accessing a tui entrypoint loads tui once.
  assert.equal(resolver.virtualModules["@earendil-works/pi-tui"], tuiMod);
  assert.equal(resolver.virtualModules["@mariozechner/pi-tui"], tuiMod);
  assert.equal(tuiLoads, 1);
});

test("runs daemon run and start via NAPI runPi with lazy ExtensionHost while keeping status/approve/reject fast-pathed", async () => {
  if (process.platform === "win32") return;

  const dir = mkdtempSync(join(tmpdir(), "pi-node-daemon-js-host-"));
  const fakeBin = join(dir, "fake-pi");
  writeFileSync(fakeBin, "#!/bin/sh\nexit 77\n", "utf8");
  chmodSync(fakeBin, 0o755);

  const prevBin = process.env.PI_RS_NATIVE_BIN;
  process.env.PI_RS_NATIVE_BIN = fakeBin;
  try {
    for (const args of [
      ["daemon", "run", "--no-supervisor"],
      ["daemon", "start", "--json"],
      ["--agent-dir", "/tmp/agent", "daemon", "run"],
      ["daemon", "--agent-dir", "/tmp/agent", "run"],
      ["daemon", "--cwd", "/tmp/ws", "start"],
    ]) {
      let seenArgs: string[] = [];
      let capturedCallback: Parameters<NativeBinding["runPi"]>[1] | undefined;
      const mockBinding: NativeBinding = {
        runPi: async (runArgs, callback) => {
          seenArgs = runArgs;
          capturedCallback = callback;
          return 0;
        },
      };
      const host = new PiNodeHost({
        arguments: args,
        nativeBinding: mockBinding,
      });
      const code = await host.runWithExitCode();
      assert.equal(code, 0, `expected NAPI runPi instead of native binary for ${args.join(" ")}`);
      assert.deepEqual(seenArgs, args);
      assert.equal(typeof capturedCallback, "function");

      // Fast-path empty generation dispatch must succeed without throwing "disabled".
      const genJson = await capturedCallback!(
        JSON.stringify({
          type: "prepareGeneration",
          request: {
            projectTrusted: true,
            extensionPaths: [],
            mode: "print",
            flagValues: {},
            mcpServerMutations: [],
          },
        }),
      );
      const manifest = JSON.parse(genJson) as { generationId: string; agentPlugins: unknown[] };
      assert.match(manifest.generationId, /^js-empty-/);
      assert.deepEqual(manifest.agentPlugins, []);
    }
  } finally {
    if (prevBin === undefined) delete process.env.PI_RS_NATIVE_BIN;
    else process.env.PI_RS_NATIVE_BIN = prevBin;
    rmSync(dir, { recursive: true, force: true });
  }
});

test("detectNativeDaemonSubcommand consumes --permission-mode and --mcp-server values without misclassifying prompts", () => {
  assert.equal(
    detectNativeDaemonSubcommand(["--permission-mode", "auto", "daemon", "status"]),
    "daemon",
  );
  assert.equal(
    detectNativeDaemonSubcommand(["--permission-mode", "daemon", "hello"]),
    undefined,
  );
  assert.equal(
    detectNativeDaemonSubcommand(["--mcp-server", 'demo={"command":"echo"}', "daemon", "status"]),
    "daemon",
  );
  assert.equal(
    detectNativeDaemonSubcommand(["--mcp-server", "daemon", "hello"]),
    undefined,
  );
});

test("PiNodeHost scrubs process.env.PI_API_KEY_OVERRIDE before NAPI runPi and forwards captured override cleanly", async () => {
  const prevOverride = process.env.PI_API_KEY_OVERRIDE;
  try {
    process.env.PI_API_KEY_OVERRIDE = "  sk-js-host-override-secret  ";
    const setterCalls: Array<string | undefined> = [];
    let seenRunPiOverride: string | undefined;
    let envInsideRunPi: string | undefined = "sentinel";

    const mockBinding: NativeBinding = {
      setScrubbedApiKeyOverride: (value) => {
        setterCalls.push(value);
      },
      runPi: async (_args, _callback, apiKeyOverride) => {
        envInsideRunPi = process.env.PI_API_KEY_OVERRIDE;
        seenRunPiOverride = apiKeyOverride;
        return 0;
      },
    };

    const host = new PiNodeHost({
      arguments: ["attach", "sess-1", "--takeover"],
      nativeBinding: mockBinding,
    });
    // Scrubbed synchronously on construction before NAPI loads.
    assert.equal("PI_API_KEY_OVERRIDE" in process.env, false);

    const code = await host.runWithExitCode();
    assert.equal(code, 0);
    assert.equal(envInsideRunPi, undefined);
    assert.equal(seenRunPiOverride, "sk-js-host-override-secret");
    assert.deepEqual(setterCalls, ["sk-js-host-override-secret", undefined]);

    // Subsequent host instance without PI_API_KEY_OVERRIDE must not inherit the previous run's key.
    let nextOverride: string | undefined = "unexpected";
    const nextHost = new PiNodeHost({
      arguments: ["attach", "sess-2", "--takeover"],
      nativeBinding: {
        runPi: async (_args, _cb, apiKeyOverride) => {
          nextOverride = apiKeyOverride;
          return 0;
        },
      },
    });
    assert.equal(await nextHost.runWithExitCode(), 0);
    assert.equal(nextOverride, undefined);
  } finally {
    if (prevOverride === undefined) delete process.env.PI_API_KEY_OVERRIDE;
    else process.env.PI_API_KEY_OVERRIDE = prevOverride;
  }
});

test("PiNodeHost scrubs process.env.PI_API_KEY_OVERRIDE while re-attaching it only to delegated native binary env", async () => {
  if (process.platform === "win32") return;

  const dir = mkdtempSync(join(tmpdir(), "pi-node-scrub-spawn-"));
  const envOut = join(dir, "captured-override.txt");
  const fakeBin = join(dir, "fake-pi");
  writeFileSync(
    fakeBin,
    `#!/bin/sh\nprintf '%s' "\${PI_API_KEY_OVERRIDE:-missing}" > "${envOut}"\nexit 0\n`,
    "utf8",
  );
  chmodSync(fakeBin, 0o755);

  const prevBin = process.env.PI_RS_NATIVE_BIN;
  const prevOverride = process.env.PI_API_KEY_OVERRIDE;
  process.env.PI_RS_NATIVE_BIN = fakeBin;
  process.env.PI_API_KEY_OVERRIDE = "sk-delegated-native-secret";
  try {
    const host = new PiNodeHost({
      arguments: ["daemon", "status"],
    });
    assert.equal("PI_API_KEY_OVERRIDE" in process.env, false);

    const code = await host.runWithExitCode();
    assert.equal(code, 0);
    assert.equal("PI_API_KEY_OVERRIDE" in process.env, false);
    const { readFileSync } = await import("node:fs");
    assert.equal(readFileSync(envOut, "utf8"), "sk-delegated-native-secret");
  } finally {
    if (prevBin === undefined) delete process.env.PI_RS_NATIVE_BIN;
    else process.env.PI_RS_NATIVE_BIN = prevBin;
    if (prevOverride === undefined) delete process.env.PI_API_KEY_OVERRIDE;
    else process.env.PI_API_KEY_OVERRIDE = prevOverride;
    rmSync(dir, { recursive: true, force: true });
  }
});
