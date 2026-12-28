import { z } from "zod";

import { getAgentDir } from "../shared/agent-dir.js";
import { isRecord, parseJson } from "../shared/validation.js";
import type {
  AgentPluginManifest,
  CommandManifest,
  ContextHookBatchInvocation,
  ExtensionDiagnostic,
  GenerationManifest,
  GenerationRequest as GeneratedGenerationRequest,
  HookManifest,
  HostMode,
  HostOperation as GeneratedHostOperation,
  Invocation,
  InvocationKind,
  McpServerRegistrationManifest,
  ProjectTrustOutcome,
  ProjectTrustRequest,
  ProviderPluginManifest,
  ProviderRegistrationManifest,
  SessionPluginManifest,
  StreamHookBatchInvocation as GeneratedStreamHookBatchInvocation,
  ToolExecutionMode,
  ToolManifest,
  HookBatchInvocation,
} from "./generated.js";

export type GenerationRequest = Omit<GeneratedGenerationRequest, "outputPad" | "flagValues"> & {
  outputPad: 0 | 1;
  flagValues: Record<string, boolean | string>;
};

export type {
  AgentPluginManifest,
  CommandManifest,
  ContextHookBatchInvocation,
  ExtensionDiagnostic,
  GenerationManifest,
  HookBatchInvocation,
  HookManifest,
  HostMode,
  Invocation,
  InvocationKind,
  McpServerRegistrationManifest,
  ProjectTrustOutcome,
  ProjectTrustRequest,
  ProviderPluginManifest,
  ProviderRegistrationManifest,
  SessionPluginManifest,
  ToolExecutionMode,
  ToolManifest,
};

export type StreamUpdate =
  | { type: "start"; metadata: Record<string, unknown> }
  | {
      type: "metadata";
      patch: {
        usage?: Record<string, unknown> | null;
        responseModel: string | null;
        responseId: string | null;
        diagnostics: unknown[] | null;
        deferred: Record<string, unknown> | null;
        rawStopReason: string | null;
        endTurn: boolean | null;
      };
    }
  | {
      type: "contentMetadata";
      contentIndex: number;
      metadata: { type: "thinking"; redacted: boolean | null } | { type: "toolCall"; namespace: string | null };
    }
  | { type: "textStart"; contentIndex: number }
  | { type: "textDelta"; contentIndex: number; delta: string }
  | { type: "textEnd"; contentIndex: number; textSignature: string | null }
  | { type: "thinkingStart"; contentIndex: number }
  | { type: "thinkingDelta"; contentIndex: number; delta: string }
  | { type: "thinkingEnd"; contentIndex: number; thinkingSignature: string | null }
  | { type: "toolCallStart"; contentIndex: number; id: string; name: string }
  | { type: "toolCallDelta"; contentIndex: number; argumentsDelta: string }
  | { type: "toolCallEnd"; contentIndex: number; thoughtSignature: string | null }
  | {
      type: "done";
      reason: "stop" | "pending" | "length" | "toolUse" | "error" | "aborted" | "deferred";
      usage: Record<string, unknown>;
    };

export type StreamHookBatchInvocation = Omit<GeneratedStreamHookBatchInvocation, "update"> & {
  update: StreamUpdate;
};

export type HostOperation =
  | Exclude<GeneratedHostOperation, { type: "invokeStreamHookBatch" } | { type: "prepareGeneration" }>
  | { type: "prepareGeneration"; request: GenerationRequest }
  | { type: "invokeStreamHookBatch"; invocation: StreamHookBatchInvocation };

export const toolExecutionModeSchema = z.enum(["parallel", "sequential"]);
export const toolNamespaceSchema = z.strictObject({
  name: z.string(),
  aliases: z.array(z.string()).optional(),
  description: z.string().optional(),
  instructions: z.string().optional(),
});

export { isRecord, parseJson };

const VALID_MODES = new Set<string>(["tui", "print", "json", "rpc"]);
const VALID_INVOCATION_KINDS = new Set<string>([
  "tool", "toolPrepareArguments", "command", "agentHook", "providerHook",
  "providerStream", "providerRefreshModels", "providerOAuth", "sessionHook", "userBash",
]);
const ALLOWED_GEN_REQ_KEYS = new Set<string>([
  "projectTrusted", "agentDir", "extensionPaths", "outputPad", "showImages",
  "mode", "cwd", "workspace", "flagValues", "mcpServerMutations",
  "mcpServersChanged", "reason", "offline", "settings",
]);
const VALID_OPS = new Set<string>([
  "prepareGeneration",
  "evaluateProjectTrust",
  "snapshotHooks",
  "invoke",
  "invokeHookBatch",
  "invokeContextHookBatch",
  "invokeStreamHookBatch",
  "releaseStream",
  "cancel",
  "retireGeneration",
]);

function expectObject(value: unknown, label: string): Record<string, unknown> {
  if (!isRecord(value)) throw new Error(`Invalid pi-rs host operation: expected object at ${label}`);
  return value;
}

function expectString(value: unknown, label: string): string {
  if (typeof value !== "string") throw new Error(`Invalid pi-rs host operation: expected string at ${label}`);
  return value;
}

export function parseGenerationManifest(rawManifest: string): GenerationManifest {
  const obj = expectObject(parseJson(rawManifest, "generation manifest"), "generation manifest");
  expectString(obj.generationId, "generationId");
  const res = isRecord(obj.discoveredResources) ? obj.discoveredResources : {};
  return {
    generationId: obj.generationId as string,
    dynamicHooks: typeof obj.dynamicHooks === "boolean" ? obj.dynamicHooks : false,
    ...(typeof obj.activeHookMask === "number" ? { activeHookMask: obj.activeHookMask } : {}),
    agentPlugins: Array.isArray(obj.agentPlugins) ? (obj.agentPlugins as AgentPluginManifest[]) : [],
    providerPlugins: Array.isArray(obj.providerPlugins) ? (obj.providerPlugins as ProviderPluginManifest[]) : [],
    providerRegistrations: Array.isArray(obj.providerRegistrations)
      ? (obj.providerRegistrations as ProviderRegistrationManifest[])
      : [],
    mcpServerRegistrations: Array.isArray(obj.mcpServerRegistrations)
      ? (obj.mcpServerRegistrations as McpServerRegistrationManifest[])
      : [],
    sessionPlugins: Array.isArray(obj.sessionPlugins) ? (obj.sessionPlugins as SessionPluginManifest[]) : [],
    discoveredResources: {
      skillPaths: Array.isArray(res.skillPaths) ? (res.skillPaths as string[]) : [],
      promptPaths: Array.isArray(res.promptPaths) ? (res.promptPaths as string[]) : [],
      themePaths: Array.isArray(res.themePaths) ? (res.themePaths as string[]) : [],
    },
    diagnostics: Array.isArray(obj.diagnostics) ? (obj.diagnostics as ExtensionDiagnostic[]) : [],
  };
}

export function parseHostOperation(rawOperation: string): HostOperation {
  const obj = expectObject(parseJson(rawOperation, "pi-rs host operation"), "root");
  const type = expectString(obj.type, "type");
  if (!VALID_OPS.has(type)) throw new Error(`Invalid pi-rs host operation: unknown type "${type}"`);
  if (type === "prepareGeneration") {
    const req = expectObject(obj.request, "request");
    for (const key of Object.keys(req)) {
      if (!ALLOWED_GEN_REQ_KEYS.has(key)) throw new Error(`Invalid pi-rs host operation: Unrecognized key: "${key}" at request`);
    }
    if (typeof req.projectTrusted !== "boolean" || !Array.isArray(req.extensionPaths) || !VALID_MODES.has(String(req.mode))) {
      throw new Error("Invalid pi-rs host operation: malformed prepareGeneration request");
    }
    return {
      type: "prepareGeneration",
      request: {
        projectTrusted: req.projectTrusted,
        agentDir: typeof req.agentDir === "string" ? req.agentDir : getAgentDir(),
        extensionPaths: req.extensionPaths as string[],
        outputPad: req.outputPad === 0 ? 0 : 1,
        showImages: typeof req.showImages === "boolean" ? req.showImages : true,
        mode: req.mode as HostMode,
        cwd: typeof req.cwd === "string" ? req.cwd : process.cwd(),
        ...(req.workspace !== undefined ? { workspace: req.workspace } : {}),
        flagValues: isRecord(req.flagValues) ? (req.flagValues as Record<string, boolean | string>) : {},
        mcpServerMutations: Array.isArray(req.mcpServerMutations)
          ? (req.mcpServerMutations as GenerationRequest["mcpServerMutations"])
          : [],
        mcpServersChanged: typeof req.mcpServersChanged === "boolean" ? req.mcpServersChanged : false,
        reason: req.reason === "reload" ? "reload" : "startup",
        offline: typeof req.offline === "boolean" ? req.offline : false,
        settings: isRecord(req.settings) ? req.settings : {},
      },
    };
  }
  if (type === "evaluateProjectTrust") {
    const req = expectObject(obj.request, "request");
    if (!Array.isArray(req.extensionPaths)) {
      throw new Error("Invalid pi-rs host operation: malformed evaluateProjectTrust request");
    }
    const mode = req.mode === undefined ? "print" : String(req.mode);
    if (!VALID_MODES.has(mode)) throw new Error(`Invalid pi-rs host operation: invalid mode "${mode}"`);
    return {
      type: "evaluateProjectTrust",
      request: {
        agentDir: typeof req.agentDir === "string" ? req.agentDir : getAgentDir(),
        cwd: typeof req.cwd === "string" ? req.cwd : process.cwd(),
        extensionPaths: req.extensionPaths as string[],
        mode: mode as HostMode,
      },
    };
  }
  if (type === "retireGeneration" || type === "snapshotHooks" || type === "releaseStream") {
    expectString(obj.generationId, "generationId");
    if (type === "snapshotHooks") expectString(obj.hook, "hook");
    if (type === "releaseStream") expectString(obj.streamId, "streamId");
  } else if (type === "cancel") {
    expectString(obj.invocationId, "invocationId");
  } else if (type === "invoke") {
    const inv = expectObject(obj.invocation, "invocation");
    if (typeof inv.kind !== "string" || !VALID_INVOCATION_KINDS.has(inv.kind)) {
      throw new Error("Invalid pi-rs host operation: invalid value at invocation.kind");
    }
    expectString(inv.invocationId, "invocation.invocationId");
    expectString(inv.generationId, "invocation.generationId");
    expectString(inv.callbackId, "invocation.callbackId");
    expectObject(inv.payload, "invocation.payload");
  } else if (type === "invokeHookBatch" || type === "invokeContextHookBatch" || type === "invokeStreamHookBatch") {
    const inv = expectObject(obj.invocation, "invocation");
    expectString(inv.invocationId, "invocation.invocationId");
    expectString(inv.generationId, "invocation.generationId");
  }
  return obj as unknown as HostOperation;
}
