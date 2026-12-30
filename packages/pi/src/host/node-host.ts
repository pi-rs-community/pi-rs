import { spawnSync } from "node:child_process";
import { accessSync, constants, statSync } from "node:fs";
import { join } from "node:path";

import { setActiveNativeBinding, type NativeBinding, type NativeExtensionContext, type NativeHookBridge } from "../protocol/native-types.js";
import type { ExtensionHost } from "../runtime/extension-host.js";
import { WORKSPACE_DIR } from "../shared/package-info.js";
import { loadNativeBinding } from "./native-binding.js";

export interface PiNodeHostOptions {
  arguments?: string[];
  extensionHost?: ExtensionHost;
  nativeBinding?: NativeBinding;
}

type NativeDaemonSubcommand = "daemon" | "attach" | "approve" | "reject";

const NATIVE_DAEMON_SUBCOMMANDS: ReadonlySet<string> = new Set<NativeDaemonSubcommand>([
  "daemon",
  "attach",
  "approve",
  "reject",
]);

const TOP_LEVEL_LONG_VALUE_OPTIONS: ReadonlySet<string> = new Set([
  "mode",
  "acp-permission-timeout",
  "permission-mode",
  "cwd",
  "workspace",
  "add-dir",
  "session",
  "session-dir",
  "session-id",
  "name",
  "model",
  "thinking",
  "base-url",
  "api-key",
  "provider",
  "agent-dir",
  "plugin",
  "extension",
  "mcp-server",
  "tools",
  "skill",
  "prompt-template",
]);

const TOP_LEVEL_SHORT_VALUE_OPTIONS: ReadonlySet<string> = new Set([
  "-n",
  "-e",
  "-t",
]);

const DAEMON_JS_HOST_ACTIONS: ReadonlySet<string> = new Set(["run", "start", "restart"]);

function scrubProcessApiKeyOverride(): string | undefined {
  const raw = process.env.PI_API_KEY_OVERRIDE;
  if (raw !== undefined) {
    delete process.env.PI_API_KEY_OVERRIDE;
  }
  const trimmed = raw?.trim();
  return trimmed && trimmed.length > 0 ? trimmed : undefined;
}

// Scrub `PI_API_KEY_OVERRIDE` immediately on the main JS thread when `node-host` loads,
// before `loadNativeBinding()` initializes NAPI/Tokio threads or any extension spawns children.
let startupScrubbedApiKeyOverride = scrubProcessApiKeyOverride();

function consumeScrubbedApiKeyOverride(): string | undefined {
  const live = scrubProcessApiKeyOverride();
  if (live !== undefined) {
    startupScrubbedApiKeyOverride = undefined;
    return live;
  }
  const captured = startupScrubbedApiKeyOverride;
  startupScrubbedApiKeyOverride = undefined;
  return captured;
}

export function detectNativeDaemonSubcommand(
  arguments_: readonly string[],
): NativeDaemonSubcommand | undefined {
  let consumesNext = false;
  for (let i = 0; i < arguments_.length; i += 1) {
    const arg = arguments_[i]!;
    if (consumesNext) {
      consumesNext = false;
      continue;
    }
    if (arg === "--" || arg === "-p" || arg === "--print" || arg === "--json" || arg === "--acp") {
      return undefined;
    }
    if (arg.startsWith("--")) {
      const eqIdx = arg.indexOf("=");
      const flagName = eqIdx === -1 ? arg.slice(2) : arg.slice(2, eqIdx);
      if (eqIdx === -1 && TOP_LEVEL_LONG_VALUE_OPTIONS.has(flagName)) {
        consumesNext = true;
      }
      continue;
    }
    if (TOP_LEVEL_SHORT_VALUE_OPTIONS.has(arg)) {
      consumesNext = true;
      continue;
    }
    if (arg.startsWith("-")) {
      continue;
    }
    if (!NATIVE_DAEMON_SUBCOMMANDS.has(arg)) return undefined;
    if (arg === "attach" && arguments_.slice(i + 1).includes("--takeover")) {
      return undefined;
    }
    if (arg === "daemon") {
      let actionConsumesNext = false;
      let action: string | undefined;
      for (let j = i + 1; j < arguments_.length; j += 1) {
        const token = arguments_[j]!;
        if (actionConsumesNext) {
          actionConsumesNext = false;
          continue;
        }
        if (token === "--") break;
        if (token.startsWith("--")) {
          const eqIdx = token.indexOf("=");
          const flagName = eqIdx === -1 ? token.slice(2) : token.slice(2, eqIdx);
          if (eqIdx === -1 && TOP_LEVEL_LONG_VALUE_OPTIONS.has(flagName)) {
            actionConsumesNext = true;
          }
          continue;
        }
        if (TOP_LEVEL_SHORT_VALUE_OPTIONS.has(token)) {
          actionConsumesNext = true;
          continue;
        }
        if (token.startsWith("-")) {
          continue;
        }
        action = token;
        break;
      }
      if (action !== undefined && DAEMON_JS_HOST_ACTIONS.has(action)) {
        return undefined;
      }
    }
    return arg as NativeDaemonSubcommand;
  }
  return undefined;
}

function isExecutableFile(candidate: string): boolean {
  try {
    if (!statSync(candidate).isFile()) return false;
    if (process.platform !== "win32") {
      accessSync(candidate, constants.X_OK);
    }
    return true;
  } catch {
    return false;
  }
}

function resolveNativePiBinary(hasExplicitBinding: boolean): string | undefined {
  const envOverride = process.env.PI_RS_NATIVE_BIN;
  if (envOverride !== undefined) {
    const trimmed = envOverride.trim();
    if (trimmed.length === 0) return undefined;
    if (!isExecutableFile(trimmed)) {
      throw new Error(`PI_RS_NATIVE_BIN does not exist or is not executable: ${trimmed}`);
    }
    return trimmed;
  }

  if (hasExplicitBinding) {
    return undefined;
  }

  const binaryName = process.platform === "win32" ? "pi.exe" : "pi";
  const candidates = [
    join(WORKSPACE_DIR, "target", "release", binaryName),
    join(WORKSPACE_DIR, "target", "debug", binaryName),
  ];
  for (const candidate of candidates) {
    if (isExecutableFile(candidate)) return candidate;
  }
  return undefined;
}

let activeNodeHostRuns = 0;
let offlineNodeHostRunActive = false;

function offlineMode(arguments_: string[]): boolean {
  return arguments_.includes("--offline") || /^(1|true|yes)$/i.test(process.env.PI_OFFLINE ?? "");
}

function beginNodeHostRun(offline: boolean): () => void {
  if ((offline && activeNodeHostRuns > 0) || (!offline && offlineNodeHostRunActive)) {
    throw new Error(
      "PiNodeHost cannot overlap offline and other runs because PI_OFFLINE and " +
        "PI_SKIP_VERSION_CHECK are process-wide",
    );
  }
  activeNodeHostRuns += 1;
  if (offline) offlineNodeHostRunActive = true;

  let active = true;
  return () => {
    if (!active) return;
    active = false;
    activeNodeHostRuns -= 1;
    if (offline) offlineNodeHostRunActive = false;
  };
}

async function withNodeHostEnvironment<T>(
  arguments_: string[],
  run: () => Promise<T>,
): Promise<T> {
  const offline = offlineMode(arguments_);
  const finish = beginNodeHostRun(offline);
  const previousOffline = process.env.PI_OFFLINE;
  const previousSkipVersionCheck = process.env.PI_SKIP_VERSION_CHECK;
  try {
    if (offline) {
      process.env.PI_OFFLINE = "1";
      process.env.PI_SKIP_VERSION_CHECK = "1";
    }
    return await run();
  } finally {
    if (offline) {
      if (previousOffline === undefined) delete process.env.PI_OFFLINE;
      else process.env.PI_OFFLINE = previousOffline;
      if (previousSkipVersionCheck === undefined) delete process.env.PI_SKIP_VERSION_CHECK;
      else process.env.PI_SKIP_VERSION_CHECK = previousSkipVersionCheck;
    }
    finish();
  }
}

const VALID_HOST_MODES: ReadonlySet<string> = new Set(["tui", "print", "json", "rpc"]);

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

export class PiNodeHost {
  readonly arguments: string[];
  readonly nativeBinding?: NativeBinding;
  private _extensionHost?: ExtensionHost;
  #apiKeyOverride?: string;
  #emptyGeneration = 0;
  readonly #emptyGenerations = new Set<string>();

  constructor(options: PiNodeHostOptions = {}) {
    this.#apiKeyOverride = consumeScrubbedApiKeyOverride();
    this.arguments = options.arguments ?? process.argv.slice(2);
    this._extensionHost = options.extensionHost;
    this.nativeBinding = options.nativeBinding;
  }

  async loadExtensionHost(): Promise<ExtensionHost> {
    if (!this._extensionHost) {
      const { ExtensionHost: ExtensionHostClass } = await import("../runtime/extension-host.js");
      this._extensionHost ??= new ExtensionHostClass();
    }
    return this._extensionHost;
  }

  #tryFastEmptyDispatch(rawOperation: string): string | undefined {
    let parsed: unknown;
    try {
      parsed = JSON.parse(rawOperation);
    } catch {
      return undefined;
    }
    if (!isPlainObject(parsed)) return undefined;
    const type = parsed["type"];

    // Handle lifecycle operations for fast-pathed empty generations even if a
    // later reload booted the real ExtensionHost.
    if (type === "retireGeneration") {
      const generationId = parsed["generationId"];
      if (typeof generationId === "string" && this.#emptyGenerations.delete(generationId)) {
        return "null";
      }
      return undefined;
    }
    if (type === "snapshotHooks") {
      const generationId = parsed["generationId"];
      if (
        typeof generationId === "string"
        && typeof parsed["hook"] === "string"
        && this.#emptyGenerations.has(generationId)
      ) {
        return '{"callbacks":[]}';
      }
      return undefined;
    }

    // If a real ExtensionHost was injected or already booted, route everything else to it.
    if (this._extensionHost) return undefined;

    if (type === "evaluateProjectTrust") {
      const request = parsed["request"];
      if (
        isPlainObject(request)
        && Array.isArray(request["extensionPaths"])
        && request["extensionPaths"].length === 0
        && (request["mode"] === undefined
          || (typeof request["mode"] === "string" && VALID_HOST_MODES.has(request["mode"])))
      ) {
        return '{"remember":false,"errors":[]}';
      }
      return undefined;
    }

    if (type === "prepareGeneration") {
      const request = parsed["request"];
      if (!isPlainObject(request)) return undefined;
      const extensionPaths = request["extensionPaths"];
      const flagValues = request["flagValues"];
      const mcpServerMutations = request["mcpServerMutations"];
      if (
        !Array.isArray(extensionPaths)
        || extensionPaths.length > 0
        || typeof request["projectTrusted"] !== "boolean"
        || typeof request["mode"] !== "string"
        || !VALID_HOST_MODES.has(request["mode"])
        || (flagValues !== undefined && (!isPlainObject(flagValues) || Object.keys(flagValues).length > 0))
        || (mcpServerMutations !== undefined && (!Array.isArray(mcpServerMutations) || mcpServerMutations.length > 0))
      ) {
        return undefined;
      }
      const generationId = `js-empty-${++this.#emptyGeneration}`;
      this.#emptyGenerations.add(generationId);
      return JSON.stringify({
        generationId,
        dynamicHooks: true,
        activeHookMask: 0,
        agentPlugins: [],
        providerPlugins: [],
        providerRegistrations: [],
        mcpServerRegistrations: [],
        sessionPlugins: [],
        discoveredResources: {
          skillPaths: [],
          promptPaths: [],
          themePaths: [],
        },
        diagnostics: [],
      });
    }

    return undefined;
  }

  async #dispatchOperation(
    operation: string,
    context?: NativeExtensionContext,
    hookBridge?: NativeHookBridge,
  ): Promise<string> {
    const fastResult = this.#tryFastEmptyDispatch(operation);
    if (fastResult !== undefined) return fastResult;
    const host = await this.loadExtensionHost();
    return host.dispatch(operation, context, hookBridge);
  }

  async run(): Promise<void> {
    const code = await this.runWithExitCode();
    if (code !== 0) throw new Error(`Pi command exited with status ${code}`);
  }

  async runWithExitCode(): Promise<number> {
    const apiKeyOverride = consumeScrubbedApiKeyOverride() ?? this.#apiKeyOverride;
    this.#apiKeyOverride = apiKeyOverride;
    return withNodeHostEnvironment(this.arguments, async () => {
      const nativeSubcommand = detectNativeDaemonSubcommand(this.arguments);
      if (nativeSubcommand !== undefined && nativeSubcommand !== "attach") {
        const binary = resolveNativePiBinary(this.nativeBinding !== undefined);
        if (binary !== undefined) {
          const childEnv =
            apiKeyOverride !== undefined
              ? { ...process.env, PI_API_KEY_OVERRIDE: apiKeyOverride }
              : process.env;
          const spawned = spawnSync(binary, this.arguments, {
            stdio: "inherit",
            env: childEnv,
          });
          if (spawned.error) throw spawned.error;
          return spawned.status ?? 1;
        }

        const previousEntrypoint = process.env.PI_CLI_SCRIPT_ENTRYPOINT;
        if (process.argv[1]) {
          process.env.PI_CLI_SCRIPT_ENTRYPOINT = process.argv[1];
        }
        let loadedBinding: NativeBinding | undefined;
        try {
          loadedBinding = this.nativeBinding ?? loadNativeBinding();
          loadedBinding.setScrubbedApiKeyOverride?.(apiKeyOverride);
          const code = await loadedBinding.runPi(
            this.arguments,
            async () => {
              throw new Error(
                `JavaScript ExtensionHost is disabled for native subcommand '${nativeSubcommand}'`,
              );
            },
            apiKeyOverride,
          );
          return code ?? 0;
        } finally {
          loadedBinding?.setScrubbedApiKeyOverride?.(undefined);
          if (previousEntrypoint === undefined) delete process.env.PI_CLI_SCRIPT_ENTRYPOINT;
          else process.env.PI_CLI_SCRIPT_ENTRYPOINT = previousEntrypoint;
        }
      }

      const rpc = this.arguments.some(
        (argument, index) =>
          argument === "--jsonrpc" ||
          argument === "--mode=rpc" ||
          argument === "--mode=jsonrpc" ||
          argument === "--mode=jsonrpc-mux" ||
          (argument === "--mode" &&
            (this.arguments[index + 1] === "rpc" ||
              this.arguments[index + 1] === "jsonrpc" ||
              this.arguments[index + 1] === "jsonrpc-mux")),
      );
      // Replace Node's default terminating handlers before Rust installs its chained
      // signal handlers. RpcSignals owns graceful disposal and repeated-signal exit.
      const deferToNative = (): void => {};
      const signals: NodeJS.Signals[] =
        rpc && process.platform !== "win32" ? ["SIGTERM", "SIGHUP"] : [];
      for (const signal of signals) process.on(signal, deferToNative);
      const originalWrite = process.stdout.write;
      const diagnosticsWrite = process.stderr.write.bind(process.stderr);
      // Rust owns the protocol descriptor. Extension logging follows Pi's stderr policy.
      if (rpc) process.stdout.write = diagnosticsWrite;
      const previousEntrypoint = process.env.PI_CLI_SCRIPT_ENTRYPOINT;
      if (process.argv[1]) {
        process.env.PI_CLI_SCRIPT_ENTRYPOINT = process.argv[1];
      }
      let loadedBinding: NativeBinding | undefined;
      try {
        loadedBinding = this.nativeBinding ?? loadNativeBinding();
        loadedBinding.setScrubbedApiKeyOverride?.(apiKeyOverride);
        setActiveNativeBinding(loadedBinding);
        const code = await loadedBinding.runPi(
          this.arguments,
          (operation, context, hookBridge) =>
            this.#dispatchOperation(operation, context, hookBridge),
          apiKeyOverride,
        );
        return code ?? 0;
      } finally {
        loadedBinding?.setScrubbedApiKeyOverride?.(undefined);
        setActiveNativeBinding(undefined);
        if (previousEntrypoint === undefined) delete process.env.PI_CLI_SCRIPT_ENTRYPOINT;
        else process.env.PI_CLI_SCRIPT_ENTRYPOINT = previousEntrypoint;
        for (const signal of signals) process.off(signal, deferToNative);
        if (rpc && process.stdout.write === diagnosticsWrite) process.stdout.write = originalWrite;
      }
    });
  }
}
