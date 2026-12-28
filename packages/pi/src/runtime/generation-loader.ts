import { realpathSync } from "node:fs";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, isAbsolute, join, resolve } from "node:path";

import { z } from "zod";

import type {
  ExtensionDiagnostic,
  GenerationManifest,
  GenerationRequest,
  ProjectTrustOutcome,
  ProjectTrustRequest,
  ProviderPluginManifest,
  SessionPluginManifest,
} from "../protocol/extension.js";
import { McpServerRegistry } from "../protocol/mcp-servers.js";
import { withAgentDir } from "../shared/agent-dir.js";
import { isRecord, parseJson, parseWithSchema } from "../shared/validation.js";
import { CompatibilityResolver } from "./compatibility-resolver.js";
import { createExtensionEventBus, type ExtensionEventBus } from "./event-bus.js";
import { createExtensionApi, createTrustProbeApi } from "./extension-api-factory.js";
import { createExtensionContext } from "./extension-context.js";
import { ExtensionRuntime } from "./extension-runtime.js";
import {
  callableSchema,
  callDynamic,
  callbackErrorMessage,
  commandSourceInfo,
  extensionId,
  type Contribution,
  type GenerationState,
  type HostGenerationCallbacks,
} from "./generation-state.js";
import { GenerationHookRegistry } from "./hook-registry.js";
import { LazyExtensionUI, preloadExtensionUIIfNeeded } from "./lazy-ui.js";
import { providerModelSchema } from "./provider-stream.js";
import { RegistrationPlanner, type UnplannedAgentPluginManifest } from "./registration.js";

const IS_COMPILED_JS = import.meta.url.endsWith(".js");
const require = createRequire(import.meta.url);

function canonicalizeExtensionPath(path: string): string {
  try {
    return realpathSync(path);
  } catch {
    return path;
  }
}

const projectTrustResultSchema = z.looseObject({
  trusted: z.enum(["yes", "no", "undecided"]),
  remember: z.boolean().optional(),
});
const resourcesDiscoverResultSchema = z.looseObject({
  skillPaths: z.array(z.string()).optional(),
  promptPaths: z.array(z.string()).optional(),
  themePaths: z.array(z.string()).optional(),
});

interface ExtensionLoaderDeps {
  createJiti: typeof import("jiti").createJiti;
  compatibilityResolver: CompatibilityResolver;
}

let cachedLoaderDeps: Promise<ExtensionLoaderDeps> | undefined;

/**
 * Lazily loads `jiti` when JavaScript extensions are actually present.
 * Under compiled Node 22 (`.js`), `@earendil-works/pi-tui` and `compat/` are
 * deferred even further via memoized getters backed by `require(esm)` (which
 * shares Node's unified ESM module cache) so lightweight extensions that never
 * import Pi SDK/TUI helpers at runtime skip loading `typebox` and `pi-tui`.
 * Under `tsx` (`.ts`), both are preloaded via ESM `import()` to keep module
 * singleton identity aligned with `tsx`'s ESM loader.
 */
function loadExtensionLoaderDeps(): Promise<ExtensionLoaderDeps> {
  if (IS_COMPILED_JS) {
    cachedLoaderDeps ??= import("jiti").then(({ createJiti }) => ({
      createJiti,
      compatibilityResolver: new CompatibilityResolver(require, {
        pi: () => require("../compat/index.js") as object,
        tui: () => require("@earendil-works/pi-tui") as object,
      }),
    }));
    return cachedLoaderDeps;
  }

  cachedLoaderDeps ??= Promise.all([
    import("jiti"),
    import("@earendil-works/pi-tui"),
    import("../compat/index.js"),
  ]).then(([{ createJiti }, piTui, compatibilityApi]) => ({
    createJiti,
    compatibilityResolver: new CompatibilityResolver(require, {
      pi: compatibilityApi,
      tui: piTui,
    }),
  }));
  return cachedLoaderDeps;
}

export async function evaluateProjectTrust(request: ProjectTrustRequest): Promise<ProjectTrustOutcome> {
  const errors: ProjectTrustOutcome["errors"] = [];
  if (request.extensionPaths.length === 0) {
    return { remember: false, errors };
  }

  const { createJiti, compatibilityResolver } = await loadExtensionLoaderDeps();
  const controller = new AbortController();
  const runInAgentDir = <T>(callback: () => T): T => withAgentDir(request.agentDir, callback);
  const baseContext = createExtensionContext({
    payload: { cwd: request.cwd },
    mode: request.mode,
    projectTrusted: false,
    signal: controller.signal,
    command: false,
    assertActive: () => undefined,
  });
  const trustContext = {
    cwd: request.cwd,
    mode: request.mode === "tui" ? "interactive" : request.mode,
    hasUI: false,
    ui: baseContext.ui,
  };

  for (const path of request.extensionPaths) {
    const handlers: ((event: Record<string, unknown>, ctx: typeof trustContext) => unknown)[] = [];
    const api = createTrustProbeApi(path, handlers);

    try {
      const jiti = createJiti(import.meta.url, {
        alias: compatibilityResolver.aliases,
        virtualModules: compatibilityResolver.virtualModules,
        moduleCache: false,
        interopDefault: true,
      });
      const importTarget = canonicalizeExtensionPath(path);
      const imported = await runInAgentDir(() => jiti.import<unknown>(importTarget, { default: true }));
      const factory = parseWithSchema(callableSchema, imported, `Extension default export (${path})`);
      await runInAgentDir(() => callDynamic(factory, undefined, [api]));
    } catch (error) {
      errors.push({ path, message: callbackErrorMessage(error) });
      continue;
    }

    for (const handler of [...handlers]) {
      try {
        const rawResult = await runInAgentDir(() =>
          handler({ type: "project_trust", cwd: request.cwd }, trustContext),
        );
        if (rawResult === undefined || rawResult === null) continue;
        const parsed = projectTrustResultSchema.safeParse(rawResult);
        if (!parsed.success) {
          errors.push({
            path,
            message: `pi.on("project_trust") returned an invalid result: ${z.prettifyError(parsed.error)}`,
          });
          continue;
        }
        if (parsed.data.trusted === "undecided") continue;
        return {
          decision: parsed.data.trusted,
          remember: parsed.data.remember ?? false,
          errors,
        };
      } catch (error) {
        errors.push({ path, message: callbackErrorMessage(error) });
      }
    }
  }

  return { remember: false, errors };
}

export async function prepareGeneration(
  generationId: string,
  request: GenerationRequest,
  host: HostGenerationCallbacks,
): Promise<GenerationManifest> {
  const extensions = request.extensionPaths.map((path, index) => ({ id: extensionId(index, path), path }));
  const runtime = new ExtensionRuntime(request.cwd, () => {
    host.requireGeneration(generationId);
  });
  const configuredThemePaths = Array.isArray(request.settings["themes"])
    ? request.settings["themes"].filter((entry): entry is string => typeof entry === "string")
    : [];
  const configuredThemeName = typeof request.settings["theme"] === "string" ? request.settings["theme"] : undefined;
  const state: GenerationState = {
    ui: new LazyExtensionUI({
      agentDir: request.agentDir,
      cwd: request.cwd,
      projectTrusted: request.projectTrusted,
      extraThemePaths: configuredThemePaths,
      themeName: configuredThemeName,
      outputPad: request.outputPad,
      showImages: request.showImages,
    }),
    callbacks: new Map(),
    active: new Map(),
    events: createExtensionEventBus(),
    mode: request.mode,
    projectTrusted: request.projectTrusted,
    workspace: request.workspace,
    settings: structuredClone(request.settings),
    runtime,
    flagValues: new Map(Object.entries(request.flagValues)),
    registeredFlags: new Map(),
    initializing: true,
    providerRegistrations: [],
    providerCallbacks: new Map(),
    resourcesDiscoverHooks: [],
    mcpServers: new McpServerRegistry(),
    streams: new Map(),
    nextCallbackId: 0,
    hooks: new GenerationHookRegistry(
      extensions.map((extension) => extension.id),
      (activeHookMask, hookRevision) => {
        if (!state.initializing) {
          host.notifyHooksChanged?.(generationId, activeHookMask, hookRevision);
        }
      },
    ),
    sources: new Map(extensions.map((extension) => [extension.id, extension.path])),
    registrations: new RegistrationPlanner(),
  };
  host.registerGeneration(generationId, state);

  try {
    const agentPlugins: UnplannedAgentPluginManifest[] = [];
    const providerPlugins: ProviderPluginManifest[] = [];
    const sessionPlugins: SessionPluginManifest[] = [];
    const diagnostics: ExtensionDiagnostic[] = [];
    const loadedExtensionIds = new Set<string>();

    if (extensions.length > 0) {
      const [{ createJiti, compatibilityResolver }] = await Promise.all([
        loadExtensionLoaderDeps(),
        preloadExtensionUIIfNeeded(),
      ]);
      for (const { id, path } of extensions) {
        const contribution: Contribution = {
          tools: [],
          commands: [],
          agentHooks: [],
          providerHooks: [],
          sessionHooks: [],
        };
        const callbackKeysSnapshot = new Set(state.callbacks.keys());
        const registeredFlagsSnapshot = new Map(state.registeredFlags);
        const flagValuesSnapshot = new Map(state.flagValues);
        const providerRegistrationsSnapshot = [...state.providerRegistrations];
        const providerCallbacksSnapshot = new Map(state.providerCallbacks);
        const resourcesDiscoverHooksSnapshot = [...state.resourcesDiscoverHooks];
        const mcpServersSnapshot = state.mcpServers.snapshot();
        const uiSnapshot = state.ui.snapshotRegistrations();
        const diagnosticsLength = diagnostics.length;
        let loading = true;
        const loadingEventUnsubscribers: (() => void)[] = [];
        const trackedEvents: ExtensionEventBus = {
          emit: (channel, data) => state.events.emit(channel, data),
          on: (channel, handler) => {
            const unsubscribe = state.events.on(channel, handler);
            if (loading) loadingEventUnsubscribers.push(unsubscribe);
            return unsubscribe;
          },
          clear: () => state.events.clear(),
        };
        const api = createExtensionApi({
          host,
          generationId,
          pluginId: id,
          path,
          contribution,
          diagnostics,
          sourceInfo: commandSourceInfo(path, request),
          mcpServersChanged: request.mcpServersChanged,
          events: trackedEvents,
        });
        const jiti = createJiti(import.meta.url, {
          alias: compatibilityResolver.aliases,
          virtualModules: compatibilityResolver.virtualModules,
          moduleCache: false,
          interopDefault: true,
        });
        try {
          const importTarget = canonicalizeExtensionPath(path);
          const imported = await state.ui.run(() => jiti.import<unknown>(importTarget, { default: true }));
          const factory = parseWithSchema(callableSchema, imported, `Extension default export (${path})`);
          await state.ui.run(() => callDynamic(factory, undefined, [api]));
          loading = false;
          loadingEventUnsubscribers.length = 0;
        } catch (error) {
          loading = false;
          for (const unsubscribe of loadingEventUnsubscribers) {
            try {
              unsubscribe();
            } catch {
              // Ignore faulty cleanup while rolling back a failed extension load.
            }
          }
          loadingEventUnsubscribers.length = 0;
          for (const callbackId of [...state.callbacks.keys()]) {
            if (!callbackKeysSnapshot.has(callbackId)) {
              state.callbacks.delete(callbackId);
            }
          }
          state.hooks.removePlugin(id);
          state.registrations.releasePlugin(id);
          state.registeredFlags.clear();
          for (const [name, type] of registeredFlagsSnapshot) {
            state.registeredFlags.set(name, type);
          }
          state.flagValues.clear();
          for (const [name, value] of flagValuesSnapshot) {
            state.flagValues.set(name, value);
          }
          state.providerRegistrations.splice(
            0,
            state.providerRegistrations.length,
            ...providerRegistrationsSnapshot,
          );
          state.providerCallbacks.clear();
          for (const [name, bundle] of providerCallbacksSnapshot) {
            state.providerCallbacks.set(name, bundle);
          }
          state.resourcesDiscoverHooks.splice(
            0,
            state.resourcesDiscoverHooks.length,
            ...resourcesDiscoverHooksSnapshot,
          );
          state.mcpServers.restore(mcpServersSnapshot);
          state.ui.restoreRegistrations(uiSnapshot);
          state.sources.delete(id);
          diagnostics.length = diagnosticsLength;
          const message = callbackErrorMessage(error);
          if (request.reason === "reload") {
            if (message.includes(path)) throw error;
            throw new Error(`Failed to load extension "${path}": ${message}`, { cause: error });
          }
          diagnostics.push({
            pluginId: id,
            path,
            feature: "load",
            status: "error",
            message: message.includes(path) ? message : `Failed to load extension "${path}": ${message}`,
          });
          continue;
        }
        loadedExtensionIds.add(id);
        agentPlugins.push({
          id,
          tools: contribution.tools,
          commands: contribution.commands,
          hooks: contribution.agentHooks,
        });
        providerPlugins.push({ id, hooks: contribution.providerHooks });
        if (contribution.sessionHooks.length) {
          sessionPlugins.push({ id, hooks: contribution.sessionHooks });
        }
      }
    }

    const unknownFlags = [...state.flagValues.keys()].filter((name) => !state.registeredFlags.has(name));
    if (unknownFlags.length > 0) {
      throw new Error(
        `Unknown JavaScript extension flag${unknownFlags.length === 1 ? "" : "s"}: ${unknownFlags
          .map((name) => `--${name}`)
          .join(", ")}`,
      );
    }

    for (const mutation of request.mcpServerMutations) {
      const owner = extensions.find((extension) => extension.path === mutation.extensionPath);
      if (!owner) {
        throw new Error(`stale MCP server mutation for extension ${mutation.extensionPath}`);
      }
      if (!loadedExtensionIds.has(owner.id)) {
        continue;
      }
      if (mutation.type === "register") {
        state.mcpServers.register(owner.id, owner.path, mutation.name, mutation.config);
      } else {
        state.mcpServers.unregister(mutation.name, owner.path);
      }
    }

    state.initializing = false;

    const discoveredSkillPaths: string[] = [];
    const discoveredPromptPaths: string[] = [];
    const discoveredThemePaths: string[] = [];
    const appendUniquePaths = (target: string[], entries: readonly string[] | undefined, baseDir: string): void => {
      if (!entries?.length) return;
      for (const rawPath of entries) {
        const resolved = isAbsolute(rawPath) || rawPath.startsWith("~") ? rawPath : resolve(baseDir, rawPath);
        if (!target.includes(resolved)) target.push(resolved);
      }
    };
    for (const subscription of [...state.resourcesDiscoverHooks]) {
      const controller = new AbortController();
      const ctx = host.extensionContext({ cwd: request.cwd }, generationId, controller.signal, undefined, false);
      try {
        const rawResult = await state.ui.run(() =>
          subscription.handler({ type: "resources_discover", cwd: request.cwd, reason: request.reason }, ctx),
        );
        if (rawResult !== undefined && rawResult !== null) {
          const parsed = parseWithSchema(
            resourcesDiscoverResultSchema,
            rawResult,
            `pi.on("resources_discover") result (${subscription.path})`,
          );
          const extensionBaseDir = dirname(subscription.path);
          appendUniquePaths(discoveredSkillPaths, parsed.skillPaths, extensionBaseDir);
          appendUniquePaths(discoveredPromptPaths, parsed.promptPaths, extensionBaseDir);
          appendUniquePaths(discoveredThemePaths, parsed.themePaths, extensionBaseDir);
        }
      } catch (error) {
        diagnostics.push({
          pluginId: subscription.pluginId,
          path: subscription.path,
          feature: 'pi.on("resources_discover")',
          status: "error",
          message: callbackErrorMessage(error),
        });
      } finally {
        controller.abort();
      }
    }
    if (discoveredThemePaths.length > 0) {
      state.ui.setExtraThemePaths(discoveredThemePaths);
    }

    let storedAuth: Record<string, unknown> = {};
    try {
      const rawAuth = await readFile(join(request.agentDir, "auth.json"), "utf8");
      const parsedAuth = parseJson(rawAuth, "auth.json");
      if (isRecord(parsedAuth)) storedAuth = parsedAuth;
    } catch {
      storedAuth = {};
    }

    for (const registration of state.providerRegistrations) {
      const bundle = state.providerCallbacks.get(registration.name);
      const rawCredential = storedAuth[registration.name];
      const storedCredential = isRecord(rawCredential) ? rawCredential : undefined;
      const oauthCredentials =
        storedCredential && storedCredential["type"] === "oauth"
          ? (() => {
              const { type: _ignored, ...rest } = storedCredential;
              return rest;
            })()
          : undefined;

      if (!request.offline && bundle?.refreshModels) {
        const controller = new AbortController();
        let publishedModels: unknown[] | undefined;
        try {
          const refreshResult = await state.ui.run(() =>
            callDynamic(bundle.refreshModels!, undefined, [
              {
                credential: storedCredential,
                stored: undefined,
                allowNetwork: true,
                force: false,
                signal: controller.signal,
                baseUrl: typeof registration.config.baseUrl === "string" ? registration.config.baseUrl : undefined,
                publish: async (publication: unknown) => {
                  if (isRecord(publication) && Array.isArray(publication.models)) {
                    publishedModels = publication.models;
                  }
                  return true;
                },
              },
            ]),
          );
          const refreshedModels = Array.isArray(refreshResult) ? refreshResult : publishedModels;
          if (Array.isArray(refreshedModels)) {
            registration.config.models = refreshedModels.map((entry) =>
              parseWithSchema(providerModelSchema, entry, `pi.registerProvider refreshModels model (${bundle.path})`),
            );
          }
        } catch (error) {
          diagnostics.push({
            pluginId: bundle.pluginId,
            path: bundle.path,
            feature: "pi.registerProvider.refreshModels",
            status: "error",
            message: callbackErrorMessage(error),
          });
        } finally {
          controller.abort();
        }
      }

      if (oauthCredentials && bundle?.modifyModels) {
        try {
          const currentModels = Array.isArray(registration.config.models) ? registration.config.models : [];
          const modified = await state.ui.run(() =>
            callDynamic(bundle.modifyModels!, undefined, [currentModels, oauthCredentials]),
          );
          if (Array.isArray(modified)) {
            registration.config.models = modified.map((entry) =>
              parseWithSchema(providerModelSchema, entry, `pi.registerProvider oauth.modifyModels (${bundle.path})`),
            );
          }
        } catch (error) {
          diagnostics.push({
            pluginId: bundle.pluginId,
            path: bundle.path,
            feature: "pi.registerProvider.oauth.modifyModels",
            status: "error",
            message: callbackErrorMessage(error),
          });
        }
      }
    }

    return {
      generationId,
      dynamicHooks: true,
      activeHookMask: state.hooks.activeHookMask(),
      agentPlugins: state.registrations.plan(agentPlugins),
      providerPlugins,
      providerRegistrations: state.providerRegistrations,
      mcpServerRegistrations: state.mcpServers.list(),
      sessionPlugins,
      discoveredResources: {
        skillPaths: discoveredSkillPaths,
        promptPaths: discoveredPromptPaths,
        themePaths: discoveredThemePaths,
      },
      diagnostics,
    };
  } catch (error) {
    host.retireGeneration(generationId);
    throw error;
  }
}
