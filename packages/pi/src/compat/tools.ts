import { spawn } from "node:child_process";
import { mkdir, readdir, readFile, stat, writeFile } from "node:fs/promises";
import { dirname, isAbsolute, join, relative, resolve } from "node:path";

import { Type, type Static, type TSchema } from "typebox";

import type { PiExtensionContext, PiToolDefinition, PiToolResult } from "../protocol/api.js";
import { getActiveNativeBinding } from "../protocol/native-types.js";
import { generateDiffString, truncateHead, truncateTail, withFileMutationQueue } from "./helpers.js";
import { getShellConfig } from "./ui-and-system.js";

export type CompatToolUpdateCallback<TDetails = unknown> = (
  result: Pick<PiToolResult, "content"> & { details?: TDetails },
) => void;

export interface CompatToolDefinition<TParams extends TSchema = TSchema, TDetails = unknown>
  extends Omit<PiToolDefinition<Static<TParams>>, "parameters" | "execute">
{
  parameters: TParams;
  execute(
    toolCallId: string,
    input: Static<TParams>,
    signal?: AbortSignal,
    update?: CompatToolUpdateCallback<TDetails>,
    context?: PiExtensionContext,
  ): Promise<PiToolResult & { details?: TDetails }>;
}

export interface CompatAgentTool<TParams extends TSchema = TSchema, TDetails = unknown> {
  name: string;
  label?: string;
  description?: string;
  parameters: TParams;
  promptSnippet?: string;
  promptGuidelines?: string[];
  prepareArguments?: (input: Static<TParams>, context?: PiExtensionContext) => Static<TParams> | Promise<Static<TParams>>;
  execute(
    toolCallId: string,
    input: Static<TParams>,
    signal?: AbortSignal,
    update?: CompatToolUpdateCallback<TDetails>,
    context?: PiExtensionContext,
  ): Promise<PiToolResult & { details?: TDetails }>;
}

export function wrapToolDefinition<TParams extends TSchema, TDetails = unknown>(
  d: CompatToolDefinition<TParams, TDetails>,
): CompatAgentTool<TParams, TDetails> {
  return {
    name: d.name, label: d.label, description: d.description, parameters: d.parameters,
    promptSnippet: d.promptSnippet, promptGuidelines: d.promptGuidelines, prepareArguments: d.prepareArguments,
    execute: (id, params, signal, onUpdate, ctx) => d.execute(id, params, signal, onUpdate, ctx),
  };
}

export function wrapToolDefinitions(defs: readonly CompatToolDefinition<TSchema, unknown>[]): CompatAgentTool<TSchema, unknown>[] {
  return defs.map((d) => wrapToolDefinition(d));
}

export type ToolName = "read" | "bash" | "powershell" | "edit" | "write" | "grep" | "find" | "ls";
export const allToolNames: Set<ToolName> = new Set(["read", "bash", "powershell", "edit", "write", "grep", "find", "ls"]);

const readSchema = Type.Object({ path: Type.String(), offset: Type.Optional(Type.Number()), limit: Type.Optional(Type.Number()) });
const writeSchema = Type.Object({ path: Type.String(), content: Type.String() });
const editSchema = Type.Object({
  path: Type.String(),
  oldText: Type.Optional(Type.String()),
  newText: Type.Optional(Type.String()),
  edits: Type.Optional(Type.Array(Type.Object({ oldText: Type.String(), newText: Type.String() }))),
});
const bashSchema = Type.Object({ command: Type.String(), timeout: Type.Optional(Type.Number()) });
const lsSchema = Type.Object({ path: Type.Optional(Type.String()), limit: Type.Optional(Type.Number()) });
const findSchema = Type.Object({ pattern: Type.String(), path: Type.Optional(Type.String()), limit: Type.Optional(Type.Number()) });
const grepSchema = Type.Object({
  pattern: Type.String(), path: Type.Optional(Type.String()), glob: Type.Optional(Type.String()),
  ignoreCase: Type.Optional(Type.Boolean()), literal: Type.Optional(Type.Boolean()), limit: Type.Optional(Type.Number()),
});

export type ReadToolInput = Static<typeof readSchema>;
export type WriteToolInput = Static<typeof writeSchema>;
export type EditToolInput = Static<typeof editSchema>;
export type BashToolInput = Static<typeof bashSchema>;
export type PowerShellToolInput = BashToolInput;
export type LsToolInput = Static<typeof lsSchema>;
export type FindToolInput = Static<typeof findSchema>;
export type GrepToolInput = Static<typeof grepSchema>;

export interface ReadToolDetails { truncation?: unknown; }
export interface EditToolDetails { diff: string; firstChangedLine: number | undefined; }
export interface BashToolDetails { truncation?: unknown; fullOutputPath?: string; }
export type PowerShellToolDetails = BashToolDetails;
export interface LsToolDetails { truncation?: unknown; entryLimitReached?: number; }
export interface FindToolDetails { truncation?: unknown; resultLimitReached?: number; }
export interface GrepToolDetails { truncation?: unknown; matchLimitReached?: number; linesTruncated?: boolean; }

export interface ReadOperations { readFile(path: string): Promise<Buffer>; access?(path: string): Promise<void>; }
export interface WriteOperations { writeFile(path: string, content: string): Promise<void>; mkdir(dir: string): Promise<void>; }
export interface EditOperations { readFile(path: string): Promise<Buffer>; writeFile(path: string, content: string): Promise<void>; access?(path: string): Promise<void>; }
export interface BashSpawnContext { command: string; cwd: string; env: NodeJS.ProcessEnv; }
export type BashSpawnHook = (context: BashSpawnContext) => BashSpawnContext;
export type PowerShellSpawnContext = BashSpawnContext;
export type PowerShellSpawnHook = BashSpawnHook;
export interface BashOperations {
  exec(command: string, cwd: string, options: { onData: (data: Buffer) => void; signal?: AbortSignal; timeout?: number; env?: NodeJS.ProcessEnv }): Promise<{ exitCode: number | null }>;
}
export type PowerShellOperations = BashOperations;
export interface LsOperations { readdir(path: string): Promise<string[]>; stat(path: string): Promise<{ isDirectory(): boolean }>; exists(path: string): Promise<boolean>; }
export interface FindOperations { glob?(pattern: string, cwd: string, options: { limit: number }): Promise<string[]>; exists?(path: string): Promise<boolean>; }
export interface GrepOperations { isDirectory?(path: string): Promise<boolean>; readFile?(path: string): Promise<string>; }

export interface ReadToolOptions { autoResizeImages?: boolean; operations?: ReadOperations; }
export interface WriteToolOptions { operations?: WriteOperations; }
export interface EditToolOptions { operations?: EditOperations; }
export interface BashToolOptions { operations?: BashOperations; commandPrefix?: string; spawnHook?: BashSpawnHook; }
export type PowerShellToolOptions = BashToolOptions;
export interface LsToolOptions { operations?: LsOperations; }
export interface FindToolOptions { operations?: FindOperations; }
export interface GrepToolOptions { operations?: GrepOperations; }
export interface ToolsOptions {
  read?: ReadToolOptions; bash?: BashToolOptions; powershell?: PowerShellToolOptions;
  write?: WriteToolOptions; edit?: EditToolOptions; grep?: GrepToolOptions; find?: FindToolOptions; ls?: LsToolOptions;
}

const resolveToolPath = (cwd: string, p?: string) => (!p ? resolve(cwd) : isAbsolute(p) ? p : resolve(cwd, p));
const textResult = <D = undefined>(text: string, details?: D): PiToolResult & { details?: D } => ({
  content: [{ type: "text", text }],
  ...(details !== undefined ? { details } : {}),
});

async function tryNativeTool<D>(cwd: string, toolName: ToolName, input: unknown): Promise<(PiToolResult & { details?: D }) | undefined> {
  const binding = getActiveNativeBinding();
  if (!binding?.executeCodingTool) return undefined;
  return JSON.parse(await binding.executeCodingTool(cwd, toolName, JSON.stringify(input))) as PiToolResult & { details?: D };
}

function globToRegExp(pattern: string): RegExp {
  const esc = pattern.replace(/[.+^$|()[\]\\]/g, "\\$&").replace(/\*\*\//g, "(?:.*/)?").replace(/\*\*/g, ".*").replace(/\*/g, "[^/]*").replace(/\?/g, "[^/]");
  return new RegExp(`^${esc}$`);
}

async function walkFiles(dir: string, root: string, out: string[], limit: number): Promise<void> {
  if (out.length >= limit) return;
  for (const entry of (await readdir(dir, { withFileTypes: true })).sort((a, b) => a.name.localeCompare(b.name))) {
    if (entry.name === ".git" || entry.name === "node_modules") continue;
    const full = join(dir, entry.name);
    if (entry.isDirectory()) await walkFiles(full, root, out, limit);
    else if (entry.isFile()) out.push(relative(root, full).replaceAll("\\", "/"));
    if (out.length >= limit) return;
  }
}

export function createLocalBashOperations(shellPath?: string): BashOperations {
  return {
    exec: (command, cwd, opts) => new Promise((resolvePromise, reject) => {
      const { shell, args } = shellPath ? { shell: shellPath, args: ["-c"] } : getShellConfig();
      const child = spawn(shell, [...args, command], { cwd, env: opts.env ?? process.env, stdio: ["ignore", "pipe", "pipe"] });
      const onAbort = () => { child.kill("SIGTERM"); };
      opts.signal?.addEventListener("abort", onAbort, { once: true });
      const timer = opts.timeout ? setTimeout(() => child.kill("SIGTERM"), opts.timeout * 1000) : undefined;
      child.stdout.on("data", (d: Buffer) => opts.onData(d));
      child.stderr.on("data", (d: Buffer) => opts.onData(d));
      child.on("error", (err) => { if (timer) clearTimeout(timer); reject(err); });
      child.on("close", (code) => {
        if (timer) clearTimeout(timer);
        opts.signal?.removeEventListener("abort", onAbort);
        resolvePromise({ exitCode: code });
      });
    }),
  };
}

export function createLocalPowerShellOperations(shellPath?: string): PowerShellOperations {
  return createLocalBashOperations(shellPath);
}

export function createReadToolDefinition(cwd: string, options?: ReadToolOptions): CompatToolDefinition<typeof readSchema, ReadToolDetails> {
  return {
    name: "read", label: "read", description: "Read file contents", parameters: readSchema,
    async execute(_id, input, signal) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations) { const native = await tryNativeTool<ReadToolDetails>(cwd, "read", input); if (native) return native; }
      const target = resolveToolPath(cwd, input.path);
      const raw = (options?.operations ? await options.operations.readFile(target) : await readFile(target)).toString("utf8");
      const lines = raw.split("\n");
      const start = Math.max(0, (input.offset ?? 1) - 1);
      const sliced = (input.limit !== undefined ? lines.slice(start, start + input.limit) : lines.slice(start)).join("\n");
      const tr = truncateHead(sliced);
      return textResult(tr.content, tr.truncated ? { truncation: tr } : {});
    },
  };
}
export const createReadTool = (cwd: string, options?: ReadToolOptions) => wrapToolDefinition(createReadToolDefinition(cwd, options));

export function createWriteToolDefinition(cwd: string, options?: WriteToolOptions): CompatToolDefinition<typeof writeSchema, undefined> {
  return {
    name: "write", label: "write", description: "Write file contents", parameters: writeSchema,
    async execute(_id, input, signal) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations) { const native = await tryNativeTool<undefined>(cwd, "write", input); if (native) return native; }
      const target = resolveToolPath(cwd, input.path);
      await withFileMutationQueue(target, async () => {
        if (options?.operations) { await options.operations.mkdir(dirname(target)); await options.operations.writeFile(target, input.content); }
        else { await mkdir(dirname(target), { recursive: true }); await writeFile(target, input.content, "utf8"); }
      });
      return textResult(`Wrote ${Buffer.byteLength(input.content, "utf8")} bytes to ${input.path}`);
    },
  };
}
export const createWriteTool = (cwd: string, options?: WriteToolOptions) => wrapToolDefinition(createWriteToolDefinition(cwd, options));

export function createEditToolDefinition(cwd: string, options?: EditToolOptions): CompatToolDefinition<typeof editSchema, EditToolDetails> {
  return {
    name: "edit", label: "edit", description: "Edit file text", parameters: editSchema,
    async execute(_id, input, signal) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations) { const native = await tryNativeTool<EditToolDetails>(cwd, "edit", input); if (native) return native; }
      const target = resolveToolPath(cwd, input.path);
      return withFileMutationQueue(target, async () => {
        const before = (options?.operations ? await options.operations.readFile(target) : await readFile(target)).toString("utf8");
        const edits = input.edits ?? (input.oldText !== undefined && input.newText !== undefined ? [{ oldText: input.oldText, newText: input.newText }] : []);
        let after = before;
        for (const e of edits) {
          const idx = after.indexOf(e.oldText);
          if (idx === -1) throw new Error(`Could not find target text in ${input.path}`);
          after = after.slice(0, idx) + e.newText + after.slice(idx + e.oldText.length);
        }
        if (options?.operations) await options.operations.writeFile(target, after);
        else await writeFile(target, after, "utf8");
        const diff = generateDiffString(before, after);
        return textResult(`Edited ${input.path}`, diff);
      });
    },
  };
}
export const createEditTool = (cwd: string, options?: EditToolOptions) => wrapToolDefinition(createEditToolDefinition(cwd, options));

function makeShellDef(name: "bash" | "powershell", cwd: string, options?: BashToolOptions): CompatToolDefinition<typeof bashSchema, BashToolDetails> {
  return {
    name, label: name, description: `Run ${name} command`, parameters: bashSchema,
    async execute(_id, input, signal, onUpdate) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations && !options?.spawnHook && !options?.commandPrefix && !onUpdate && !signal) {
        const native = await tryNativeTool<BashToolDetails>(cwd, name, input);
        if (native) return native;
      }
      const ops = options?.operations ?? createLocalBashOperations();
      const baseCmd = options?.commandPrefix ? `${options.commandPrefix}\n${input.command}` : input.command;
      const ctx = options?.spawnHook ? options.spawnHook({ command: baseCmd, cwd, env: { ...process.env } }) : { command: baseCmd, cwd, env: process.env };
      const chunks: Buffer[] = [];
      const { exitCode } = await ops.exec(ctx.command, ctx.cwd, {
        signal, timeout: input.timeout, env: ctx.env,
        onData: (chunk) => { chunks.push(chunk); onUpdate?.({ content: [{ type: "text", text: Buffer.concat(chunks).toString("utf8") }] }); },
      });
      const tr = truncateTail(Buffer.concat(chunks).toString("utf8"));
      if (exitCode !== null && exitCode !== 0) throw new Error(`${tr.content}\nCommand exited with code ${exitCode}`.trim());
      return textResult(tr.content, tr.truncated ? { truncation: tr } : {});
    },
  };
}
export const createBashToolDefinition = (cwd: string, options?: BashToolOptions) => makeShellDef("bash", cwd, options);
export const createBashTool = (cwd: string, options?: BashToolOptions) => wrapToolDefinition(createBashToolDefinition(cwd, options));
export const createPowerShellToolDefinition = (cwd: string, options?: PowerShellToolOptions) => makeShellDef("powershell", cwd, options);
export const createPowerShellTool = (cwd: string, options?: PowerShellToolOptions) => wrapToolDefinition(createPowerShellToolDefinition(cwd, options));

export function createLsToolDefinition(cwd: string, options?: LsToolOptions): CompatToolDefinition<typeof lsSchema, LsToolDetails> {
  return {
    name: "ls", label: "ls", description: "List directory entries", parameters: lsSchema,
    async execute(_id, input, signal) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations) { const native = await tryNativeTool<LsToolDetails>(cwd, "ls", input); if (native) return native; }
      const target = resolveToolPath(cwd, input.path);
      const limit = input.limit ?? 500;
      const names = (options?.operations ? await options.operations.readdir(target) : await readdir(target)).sort((a, b) => a.localeCompare(b));
      const lines: string[] = [];
      for (const name of names.slice(0, limit)) {
        const st = options?.operations ? await options.operations.stat(join(target, name)) : await stat(join(target, name));
        lines.push(st.isDirectory() ? `${name}/` : name);
      }
      return textResult(lines.join("\n") || "(empty directory)", names.length > limit ? { entryLimitReached: limit } : {});
    },
  };
}
export const createLsTool = (cwd: string, options?: LsToolOptions) => wrapToolDefinition(createLsToolDefinition(cwd, options));

export function createFindToolDefinition(cwd: string, options?: FindToolOptions): CompatToolDefinition<typeof findSchema, FindToolDetails> {
  return {
    name: "find", label: "find", description: "Find files matching glob", parameters: findSchema,
    async execute(_id, input, signal) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations) { const native = await tryNativeTool<FindToolDetails>(cwd, "find", input); if (native) return native; }
      const root = resolveToolPath(cwd, input.path);
      const limit = input.limit ?? 1000;
      const files: string[] = [];
      if (options?.operations?.glob) files.push(...(await options.operations.glob(input.pattern, root, { limit })));
      else {
        const all: string[] = [];
        await walkFiles(root, root, all, limit * 4);
        const re = globToRegExp(input.pattern.includes("/") ? input.pattern : `**/${input.pattern}`);
        for (const f of all) if (re.test(f) || globToRegExp(input.pattern).test(f.split("/").at(-1) ?? f)) files.push(f);
      }
      return textResult(files.slice(0, limit).join("\n") || "No files found", files.length > limit ? { resultLimitReached: limit } : {});
    },
  };
}
export const createFindTool = (cwd: string, options?: FindToolOptions) => wrapToolDefinition(createFindToolDefinition(cwd, options));

export function createGrepToolDefinition(cwd: string, options?: GrepToolOptions): CompatToolDefinition<typeof grepSchema, GrepToolDetails> {
  return {
    name: "grep", label: "grep", description: "Search file contents", parameters: grepSchema,
    async execute(_id, input, signal) {
      if (signal?.aborted) throw new Error("Operation aborted");
      if (!options?.operations) { const native = await tryNativeTool<GrepToolDetails>(cwd, "grep", input); if (native) return native; }
      const root = resolveToolPath(cwd, input.path);
      const limit = input.limit ?? 100;
      const re = new RegExp(input.literal ? input.pattern.replace(/[.*+?^${}()|[\]\\]/g, "\\$&") : input.pattern, input.ignoreCase ? "i" : "");
      const files: string[] = [];
      const rootStat = await stat(root);
      if (rootStat.isFile()) files.push(root);
      else await walkFiles(root, root, files, 5000);
      const globRe = input.glob ? globToRegExp(input.glob) : undefined;
      const hits: string[] = [];
      for (const rel of files) {
        if (globRe && !globRe.test(rel) && !globRe.test(rel.split("/").at(-1) ?? rel)) continue;
        const full = rootStat.isFile() ? rel : join(root, rel);
        const text = options?.operations?.readFile ? await options.operations.readFile(full) : await readFile(full, "utf8");
        const lines = text.split("\n");
        for (let i = 0; i < lines.length && hits.length < limit; i += 1) {
          if (re.test(lines[i]!)) hits.push(`${rootStat.isFile() ? rel : rel}:${i + 1}: ${lines[i]}`);
        }
        if (hits.length >= limit) break;
      }
      return textResult(hits.join("\n") || "No matches found", hits.length >= limit ? { matchLimitReached: limit } : {});
    },
  };
}
export const createGrepTool = (cwd: string, options?: GrepToolOptions) => wrapToolDefinition(createGrepToolDefinition(cwd, options));

export function createToolDefinition(toolName: ToolName, cwd: string, options?: ToolsOptions): CompatToolDefinition<TSchema, unknown> {
  const map: Record<ToolName, () => CompatToolDefinition<TSchema, unknown>> = {
    read: () => createReadToolDefinition(cwd, options?.read) as CompatToolDefinition<TSchema, unknown>,
    bash: () => createBashToolDefinition(cwd, options?.bash) as CompatToolDefinition<TSchema, unknown>,
    powershell: () => createPowerShellToolDefinition(cwd, options?.powershell) as CompatToolDefinition<TSchema, unknown>,
    edit: () => createEditToolDefinition(cwd, options?.edit) as CompatToolDefinition<TSchema, unknown>,
    write: () => createWriteToolDefinition(cwd, options?.write) as CompatToolDefinition<TSchema, unknown>,
    grep: () => createGrepToolDefinition(cwd, options?.grep) as CompatToolDefinition<TSchema, unknown>,
    find: () => createFindToolDefinition(cwd, options?.find) as CompatToolDefinition<TSchema, unknown>,
    ls: () => createLsToolDefinition(cwd, options?.ls) as CompatToolDefinition<TSchema, unknown>,
  };
  return map[toolName]();
}
export const createTool = (toolName: ToolName, cwd: string, options?: ToolsOptions) => wrapToolDefinition(createToolDefinition(toolName, cwd, options));
export const createCodingTools = (cwd: string, options?: ToolsOptions): CompatAgentTool<TSchema, unknown>[] =>
  (["read", "bash", "edit", "write"] as const).map((t) => createTool(t, cwd, options));
export const createReadOnlyTools = (cwd: string, options?: ToolsOptions): CompatAgentTool<TSchema, unknown>[] =>
  (["read", "grep", "find", "ls"] as const).map((t) => createTool(t, cwd, options));
