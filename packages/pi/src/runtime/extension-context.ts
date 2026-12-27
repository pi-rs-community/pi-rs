import { z } from "zod";

import { AgentSession } from "../compat/agent-session.js";
import type {
  PiExtensionCommandContext,
  PiExtensionContext,
  PiModelRegistry,
  PiReadonlySessionManager,
} from "../protocol/api.js";
import type { HostMode } from "../protocol/extension.js";
import { NativeBridgeClient, type NativeOperation } from "../protocol/native-client.js";
import type { NativeExtensionContext } from "../protocol/native-types.js";
import { isRecord } from "../shared/validation.js";
import { createInactiveExtensionUI } from "../ui/inactive-ui.js";
import type { LazyExtensionUI } from "./lazy-ui.js";

const anySchema = z.unknown();
const optionalString = z.string().nullable().transform((v) => v ?? undefined);
const optionalRecord = z.looseObject({}).nullable().transform((v) => v ?? undefined);
const replacementSchema = z.strictObject({ cancelled: z.boolean() });
const contextUsageSchema = z
  .strictObject({ tokens: z.number().nullable(), contextWindow: z.number(), percent: z.number().nullable() })
  .nullable()
  .transform((v) => v ?? undefined);
const pendingMessagesSchema = z.strictObject({ steering: z.array(z.string()), followUp: z.array(z.string()) });

export interface ExtensionContextOptions {
  ui?: Pick<LazyExtensionUI, "bind" | "forContext">;
  payload: Record<string, unknown>;
  nativeContext?: NativeExtensionContext;
  mode: HostMode;
  projectTrusted: boolean;
  signal: AbortSignal;
  uiSignal?: AbortSignal;
  command: boolean;
  assertActive(): void;
}

interface NewSessionOptions {
  parentSession?: string;
  setup?: (sessionManager: PiReadonlySessionManager) => unknown | Promise<unknown>;
  withSession?: (context: PiExtensionCommandContext) => unknown | Promise<unknown>;
}
interface ReplacementOptions {
  withSession?: (context: PiExtensionCommandContext) => unknown | Promise<unknown>;
}
interface ForkOptions extends ReplacementOptions {
  position?: "before" | "at";
}
interface NavigateTreeOptions {
  summarize?: boolean;
  customInstructions?: string;
  replaceInstructions?: boolean;
  label?: string;
}

export function createExtensionContext(
  options: ExtensionContextOptions,
): PiExtensionContext | PiExtensionCommandContext {
  const client = new NativeBridgeClient(options.nativeContext, {
    label: "native extension context",
    missingNativeMessage: (op) => `${op} requires the native Pi extension context`,
    assertActive: options.assertActive,
  });
  const payloadSession = isRecord(options.payload.session) ? options.payload.session : undefined;
  const fallbackCwd =
    typeof options.payload.cwd === "string"
      ? options.payload.cwd
      : typeof payloadSession?.cwd === "string"
        ? payloadSession.cwd
        : process.cwd();
  const query = <T>(op: NativeOperation, schema: z.ZodType<T>, fallback: () => T): T =>
    client.query(op, schema, fallback);
  const notify = (op: NativeOperation): void => client.notify(op);
  const request = <T>(op: NativeOperation, schema: z.ZodType<T>): Promise<T> => client.request(op, schema);
  const hasUI = () => query({ type: "hasUi" }, z.boolean(), () => false);
  const inactiveUI = createInactiveExtensionUI((message, level) => notify({ type: "uiNotify", message, level }));

  const sessionManager: PiReadonlySessionManager = {
    getCwd: () => query({ type: "sessionCwd" }, z.string(), () => fallbackCwd),
    getSessionDir: () => query({ type: "sessionDir" }, z.string(), () => ""),
    getSessionId: () => query({ type: "sessionId" }, z.string(), () => ""),
    getSessionFile: () => query({ type: "sessionFile" }, optionalString, () => undefined),
    getLeafId: () => query({ type: "sessionLeafId" }, z.string().nullable(), () => null),
    getLeafEntry: () => normalizeSessionEntry(query({ type: "sessionLeafEntry" }, anySchema, () => undefined)),
    getEntry: (id) => normalizeSessionEntry(query({ type: "sessionEntry", id }, anySchema, () => undefined)),
    getLabel: (id) => query({ type: "sessionLabel", id }, optionalString, () => undefined),
    getBranch: (fromId) =>
      query({ type: "sessionBranch", ...(fromId === undefined ? {} : { fromId }) }, z.array(anySchema), () => []).map(
        normalizeSessionEntry,
      ),
    buildContextEntries: () =>
      query({ type: "sessionContextEntries" }, z.array(anySchema), () => []).map(normalizeSessionEntry),
    getHeader: () => normalizeSessionHeader(query({ type: "sessionHeader" }, anySchema, () => null)),
    getEntries: () => query({ type: "sessionEntries" }, z.array(anySchema), () => []).map(normalizeSessionEntry),
    getTree: () => query({ type: "sessionTree" }, z.array(anySchema), () => []).map(normalizeSessionTreeNode),
    getSessionName: () => query({ type: "sessionName" }, optionalString, () => undefined),
    appendCustomEntry: (customType, data) => notify({ type: "appendEntry", customType, data }),
    appendCustomMessageEntry: (customType, content, display, details) =>
      notify({ type: "sendMessage", message: { customType, content, display, details }, options: { triggerTurn: false } }),
    appendSessionInfo: (name) => notify({ type: "setSessionName", name: name ?? "" }),
    setLabel: (entryId, label) => notify({ type: "setLabel", entryId, label }),
  };

  const models = (available: boolean) =>
    query({ type: available ? "availableModels" : "models" }, z.array(z.looseObject({})), () => []);
  const modelRegistry: PiModelRegistry = {
    getAll: () => models(false),
    getAvailable: () => models(true),
    find: (provider, modelId) => models(false).find((m) => m.provider === provider && m.id === modelId),
    hasConfiguredAuth: (model) => models(true).some((c) => c.provider === model.provider && c.id === model.id),
    getProviderDisplayName: (provider) => query({ type: "providerDisplayName", provider }, z.string(), () => provider),
    isUsingOAuth: (modelOrProvider) => {
      const provider =
        typeof modelOrProvider === "string"
          ? modelOrProvider
          : typeof modelOrProvider?.provider === "string"
            ? modelOrProvider.provider
            : "";
      return provider ? query({ type: "isUsingOAuth", provider }, z.boolean(), () => false) : false;
    },
    getApiKeyForProvider: async (provider) =>
      options.nativeContext ? request({ type: "getApiKeyForProvider", provider }, optionalString) : undefined,
    getApiKeyAndHeaders: async (model) => {
      const provider = typeof model?.provider === "string" ? model.provider : "";
      if (!provider) return { ok: false, error: "Model is missing provider" };
      const headers: Record<string, string> = {};
      if (isRecord(model.headers)) {
        for (const [k, v] of Object.entries(model.headers)) if (typeof v === "string") headers[k] = v;
      }
      try {
        const apiKey = options.nativeContext
          ? await request({ type: "getApiKeyForProvider", provider }, optionalString)
          : undefined;
        if (model.authHeader === true && !apiKey) return { ok: false, error: `No API key found for "${provider}"` };
        return { ok: true, ...(apiKey ? { apiKey } : {}), ...(Object.keys(headers).length ? { headers } : {}) };
      } catch (error) {
        return { ok: false, error: error instanceof Error ? error.message : String(error) };
      }
    },
    refreshModels: async (provider) => {
      if (options.nativeContext) {
        await request({ type: "refreshModels", ...(provider === undefined ? {} : { provider }) }, z.null());
      }
    },
  };

  const liveSession = new AgentSession({
    getContextUsage: () => query({ type: "contextUsage" }, contextUsageSchema, () => undefined),
    getAvailableThinkingLevels: () =>
      query({ type: "availableThinkingLevels" }, z.array(z.string()), () => ["off", "minimal", "low", "medium", "high"]),
    getThinkingLevel: () => query({ type: "thinkingLevel" }, z.string().optional(), () => undefined),
    setThinkingLevel: (level) => notify({ type: "setThinkingLevel", level }),
    getPendingMessages: () => query({ type: "pendingMessages" }, pendingMessagesSchema, () => ({ steering: [], followUp: [] })),
    prompt: async (text) => notify({ type: "sendUserMessage", content: text, options: {} }),
  });

  const context: Record<string, unknown> = {
    ...options.payload,
    get ui() {
      if (!options.ui || !hasUI()) return inactiveUI;
      if (options.nativeContext) options.ui.bind(options.nativeContext);
      return options.ui.forContext(options.uiSignal ?? options.signal);
    },
    sessionManager,
    modelRegistry,
    signal: options.signal,
    isIdle: () => query({ type: "isIdle" }, z.boolean(), () => true),
    isProjectTrusted: () => query({ type: "isProjectTrusted" }, z.boolean(), () => options.projectTrusted),
    abort: () => notify({ type: "abort" }),
    hasPendingMessages: () => query({ type: "hasPendingMessages" }, z.boolean(), () => false),
    shutdown: () => notify({ type: "shutdown" }),
    getContextUsage: () => liveSession.getContextUsage(),
    compact: (opts?: { customInstructions?: string }) =>
      notify({ type: "compact", ...(opts?.customInstructions === undefined ? {} : { customInstructions: opts.customInstructions }) }),
    getSystemPrompt: () => query({ type: "systemPrompt" }, z.string(), () => ""),
  };

  const lazyGetters: Record<string, () => unknown> = {
    workspace: () =>
      query({ type: "workspace" }, anySchema, () =>
        options.payload.workspace ?? {
          roots: [{ id: "primary", name: "primary", path: fallbackCwd, ownership: { kind: "external" } }],
          primaryRoot: "primary",
          executionDir: fallbackCwd,
        },
      ),
    cwd: () => query({ type: "cwd" }, z.string(), () => fallbackCwd),
    mode: () => { options.assertActive(); return options.mode; },
    hasUI: () => { options.assertActive(); return hasUI(); },
    model: () => query({ type: "model" }, optionalRecord, () => undefined),
    scopedModels: () => query({ type: "scopedModels" }, z.array(z.looseObject({})), () => []),
    thinkingLevel: () => query({ type: "thinkingLevel" }, z.string().optional(), () => undefined),
  };
  for (const [key, getter] of Object.entries(lazyGetters)) {
    Object.defineProperty(context, key, { enumerable: true, get: getter });
  }

  if (!options.command) return context as unknown as PiExtensionContext;
  const cmd = context as unknown as PiExtensionCommandContext;
  cmd.getSystemPromptOptions = () => query({ type: "systemPromptOptions" }, z.looseObject({}), () => ({ cwd: fallbackCwd }));
  cmd.waitForIdle = async () => { await request({ type: "waitForIdle" }, z.null()); };
  cmd.newSession = async (opts?: NewSessionOptions) => {
    const res = await request({ type: "newSession", ...(opts?.parentSession === undefined ? {} : { parentSession: opts.parentSession }) }, replacementSchema);
    if (!res.cancelled) { await opts?.setup?.(sessionManager); await opts?.withSession?.(cmd); }
    return res;
  };
  cmd.fork = async (entryId: string, opts?: ForkOptions) => {
    const res = await request({ type: "fork", entryId, position: opts?.position ?? "before" }, replacementSchema);
    if (!res.cancelled) await opts?.withSession?.(cmd);
    return res;
  };
  cmd.navigateTree = (targetId: string, opts?: NavigateTreeOptions) =>
    request(
      {
        type: "navigateTree",
        targetId,
        summarize: opts?.summarize ?? false,
        ...(opts?.customInstructions === undefined ? {} : { customInstructions: opts.customInstructions }),
        replaceInstructions: opts?.replaceInstructions ?? false,
        ...(opts?.label === undefined ? {} : { label: opts.label }),
      },
      replacementSchema,
    );
  cmd.switchSession = async (sessionPath: string, opts?: ReplacementOptions) => {
    const res = await request({ type: "switchSession", sessionPath }, replacementSchema);
    if (!res.cancelled) await opts?.withSession?.(cmd);
    return res;
  };
  cmd.reload = async () => { await request({ type: "reload" }, z.null()); };
  cmd.sendMessage = async (message: unknown, sendOptions?: unknown) => { await request({ type: "sendMessage", message, options: sendOptions }, z.null()); };
  cmd.sendUserMessage = async (content: unknown, sendOptions?: unknown) => { await request({ type: "sendUserMessage", content, options: sendOptions }, z.null()); };
  return cmd;
}

function normalizeSessionEntry(value: unknown): unknown | undefined {
  if (!isRecord(value)) return undefined;
  const entry = { ...value };
  delete entry.seq;
  if (typeof entry.timestamp === "number") entry.timestamp = new Date(entry.timestamp).toISOString();
  return entry;
}

function normalizeSessionHeader(value: unknown): unknown | null {
  if (!isRecord(value)) return null;
  if (value.kind !== "header") return value;
  return {
    type: "session",
    version: 3,
    id: value.id,
    timestamp: typeof value.createdAt === "number" ? new Date(value.createdAt).toISOString() : value.createdAt,
    cwd: value.cwd,
  };
}

function normalizeSessionTreeNode(value: unknown): unknown {
  if (!isRecord(value)) return value;
  return {
    ...value,
    entry: normalizeSessionEntry(value.entry),
    children: Array.isArray(value.children) ? value.children.map(normalizeSessionTreeNode) : [],
  };
}
