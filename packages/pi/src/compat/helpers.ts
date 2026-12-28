import { randomBytes } from "node:crypto";
import { basename, extname, resolve } from "node:path";

// ---- Truncation, formatting & per-file mutation queue ----

export const DEFAULT_MAX_LINES = 2000;
export const DEFAULT_MAX_BYTES = 50 * 1024;
export const GREP_MAX_LINE_LENGTH = 500;

export interface TruncationResult {
  content: string;
  truncated: boolean;
  truncatedBy: "lines" | "bytes" | null;
  totalLines: number;
  totalBytes: number;
  outputLines: number;
  outputBytes: number;
  lastLinePartial: boolean;
  firstLineExceedsLimit: boolean;
  maxLines: number;
  maxBytes: number;
}

export interface TruncationOptions {
  maxLines?: number;
  maxBytes?: number;
}

export function sliceHead(text: string, maxUnits: number): string {
  return maxUnits <= 0 ? "" : text.slice(0, maxUnits);
}

export function sliceTail(text: string, maxUnits: number): string {
  return maxUnits <= 0 ? "" : text.slice(-maxUnits);
}

export function formatSize(bytes: number): string {
  if (bytes < 1024) return `${bytes}B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)}KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)}MB`;
}

export function truncateHead(content: string, options: TruncationOptions = {}): TruncationResult {
  const maxLines = options.maxLines ?? DEFAULT_MAX_LINES;
  const maxBytes = options.maxBytes ?? DEFAULT_MAX_BYTES;
  const totalBytes = Buffer.byteLength(content, "utf8");
  const lines = content.split("\n");
  const totalLines = lines.length;
  if (totalLines <= maxLines && totalBytes <= maxBytes) {
    return {
      content, truncated: false, truncatedBy: null, totalLines, totalBytes,
      outputLines: totalLines, outputBytes: totalBytes,
      lastLinePartial: false, firstLineExceedsLimit: false, maxLines, maxBytes,
    };
  }
  if (Buffer.byteLength(lines[0] ?? "", "utf8") > maxBytes) {
    return {
      content: "", truncated: true, truncatedBy: "bytes", totalLines, totalBytes,
      outputLines: 0, outputBytes: 0, lastLinePartial: false, firstLineExceedsLimit: true, maxLines, maxBytes,
    };
  }
  const out: string[] = [];
  let bytes = 0;
  let truncatedBy: "lines" | "bytes" = "lines";
  for (let i = 0; i < lines.length && i < maxLines; i += 1) {
    const line = lines[i]!;
    const add = Buffer.byteLength(line, "utf8") + (i > 0 ? 1 : 0);
    if (bytes + add > maxBytes) { truncatedBy = "bytes"; break; }
    out.push(line);
    bytes += add;
  }
  if (out.length >= maxLines && bytes <= maxBytes) truncatedBy = "lines";
  const text = out.join("\n");
  return {
    content: text, truncated: true, truncatedBy, totalLines, totalBytes,
    outputLines: out.length, outputBytes: Buffer.byteLength(text, "utf8"),
    lastLinePartial: false, firstLineExceedsLimit: false, maxLines, maxBytes,
  };
}

export function truncateTail(content: string, options: TruncationOptions = {}): TruncationResult {
  const maxLines = options.maxLines ?? DEFAULT_MAX_LINES;
  const maxBytes = options.maxBytes ?? DEFAULT_MAX_BYTES;
  const totalBytes = Buffer.byteLength(content, "utf8");
  const lines = content.split("\n");
  const totalLines = lines.length;
  if (totalLines <= maxLines && totalBytes <= maxBytes) {
    return {
      content, truncated: false, truncatedBy: null, totalLines, totalBytes,
      outputLines: totalLines, outputBytes: totalBytes,
      lastLinePartial: false, firstLineExceedsLimit: false, maxLines, maxBytes,
    };
  }
  const out: string[] = [];
  let bytes = 0;
  let truncatedBy: "lines" | "bytes" = "lines";
  let lastLinePartial = false;
  for (let i = lines.length - 1; i >= 0 && out.length < maxLines; i -= 1) {
    const line = lines[i]!;
    const add = Buffer.byteLength(line, "utf8") + (out.length > 0 ? 1 : 0);
    if (bytes + add > maxBytes) {
      truncatedBy = "bytes";
      if (out.length === 0) {
        const buf = Buffer.from(line, "utf8");
        out.unshift(buf.subarray(Math.max(0, buf.length - maxBytes)).toString("utf8"));
        lastLinePartial = true;
      }
      break;
    }
    out.unshift(line);
    bytes += add;
  }
  const text = out.join("\n");
  return {
    content: text, truncated: true, truncatedBy, totalLines, totalBytes,
    outputLines: out.length, outputBytes: Buffer.byteLength(text, "utf8"),
    lastLinePartial, firstLineExceedsLimit: false, maxLines, maxBytes,
  };
}

export function truncateLine(line: string, maxChars = GREP_MAX_LINE_LENGTH): { text: string; wasTruncated: boolean } {
  return line.length <= maxChars ? { text: line, wasTruncated: false } : { text: `${line.slice(0, maxChars)}... [truncated]`, wasTruncated: true };
}

export function formatReadLineRange(offset: unknown, limit: unknown): string {
  const o = typeof offset === "number" && Number.isFinite(offset) && offset >= 1 ? Math.floor(offset) : undefined;
  const l = typeof limit === "number" && Number.isFinite(limit) && limit >= 1 ? Math.floor(limit) : undefined;
  if (o === undefined && l === undefined) return "";
  if (o !== undefined && l === undefined) return `:${o}`;
  if (o === undefined && l !== undefined) return `:1-${l}`;
  return `:${o}-${o! + l! - 1}`;
}

const fileQueues = new Map<string, Promise<unknown>>();
export async function withFileMutationQueue<T>(filePath: string, fn: () => Promise<T>): Promise<T> {
  const key = resolve(filePath);
  const prev = fileQueues.get(key) ?? Promise.resolve();
  const next = prev.catch(() => {}).then(fn);
  fileQueues.set(key, next);
  try { return await next; } finally { if (fileQueues.get(key) === next) fileQueues.delete(key); }
}

// ---- Diff, syntax highlighting & YAML frontmatter ----

export interface EditDiffResult { diff: string; firstChangedLine: number | undefined; }
export interface RenderDiffOptions { filePath?: string; }
export interface ParsedFrontmatter<T extends Record<string, unknown> = Record<string, unknown>> {
  frontmatter: T;
  body: string;
}

type DiffOp = { kind: "=" | "-" | "+"; line: string; oldNum?: number; newNum?: number };

function diffLines(oldLines: string[], newLines: string[]): DiffOp[] {
  const m = oldLines.length;
  const n = newLines.length;
  let head = 0;
  while (head < m && head < n && oldLines[head] === newLines[head]) head += 1;
  let tail = 0;
  while (tail < m - head && tail < n - head && oldLines[m - 1 - tail] === newLines[n - 1 - tail]) tail += 1;
  const a = oldLines.slice(head, m - tail);
  const b = newLines.slice(head, n - tail);
  const ops: DiffOp[] = [];
  for (let i = 0; i < head; i += 1) ops.push({ kind: "=", line: oldLines[i]!, oldNum: i + 1, newNum: i + 1 });
  if (a.length * b.length <= 250_000) {
    const dp = Array.from({ length: a.length + 1 }, () => new Uint32Array(b.length + 1));
    for (let i = a.length - 1; i >= 0; i -= 1) {
      for (let j = b.length - 1; j >= 0; j -= 1) {
        dp[i]![j] = a[i] === b[j] ? dp[i + 1]![j + 1]! + 1 : Math.max(dp[i + 1]![j]!, dp[i]![j + 1]!);
      }
    }
    let i = 0, j = 0;
    while (i < a.length && j < b.length) {
      if (a[i] === b[j]) { ops.push({ kind: "=", line: a[i]!, oldNum: head + i + 1, newNum: head + j + 1 }); i += 1; j += 1; }
      else if (dp[i + 1]![j]! >= dp[i]![j + 1]!) { ops.push({ kind: "-", line: a[i]!, oldNum: head + i + 1 }); i += 1; }
      else { ops.push({ kind: "+", line: b[j]!, newNum: head + j + 1 }); j += 1; }
    }
    while (i < a.length) { ops.push({ kind: "-", line: a[i]!, oldNum: head + i + 1 }); i += 1; }
    while (j < b.length) { ops.push({ kind: "+", line: b[j]!, newNum: head + j + 1 }); j += 1; }
  } else {
    a.forEach((line, i) => ops.push({ kind: "-", line, oldNum: head + i + 1 }));
    b.forEach((line, j) => ops.push({ kind: "+", line, newNum: head + j + 1 }));
  }
  for (let k = 0; k < tail; k += 1) {
    const oi = m - tail + k, ni = n - tail + k;
    ops.push({ kind: "=", line: oldLines[oi]!, oldNum: oi + 1, newNum: ni + 1 });
  }
  return ops;
}

export function generateDiffString(oldContent: string, newContent: string, contextLines = 4): EditDiffResult {
  const ops = diffLines(oldContent.replace(/\r\n/g, "\n").split("\n"), newContent.replace(/\r\n/g, "\n").split("\n"));
  const changed = ops.map((op, i) => (op.kind === "=" ? -1 : i)).filter((i) => i >= 0);
  if (changed.length === 0) return { diff: "", firstChangedLine: undefined };
  const firstChangedLine = ops[changed[0]!]!.newNum ?? ops[changed[0]!]!.oldNum;
  const maxNum = Math.max(1, ...ops.map((o) => o.newNum ?? o.oldNum ?? 1));
  const width = String(maxNum).length;
  const include = new Set<number>();
  for (const idx of changed) {
    for (let k = Math.max(0, idx - contextLines); k <= Math.min(ops.length - 1, idx + contextLines); k += 1) include.add(k);
  }
  const out: string[] = [];
  let prev = -1;
  for (const idx of [...include].sort((x, y) => x - y)) {
    if (prev >= 0 && idx > prev + 1) out.push(` ${" ".repeat(width)} ...`);
    const op = ops[idx]!;
    const num = String(op.kind === "-" ? op.oldNum : op.newNum ?? op.oldNum).padStart(width, " ");
    out.push(`${op.kind === "=" ? " " : op.kind}${num} ${op.line}`);
    prev = idx;
  }
  return { diff: out.join("\n"), firstChangedLine };
}

export function generateUnifiedPatch(fileName: string, oldContent: string, newContent: string, contextLines = 3): string {
  const split = (s: string) => { const n = s.replace(/\r\n/g, "\n"); return n.endsWith("\n") ? n.slice(0, -1).split("\n") : n.split("\n"); };
  const ops = diffLines(split(oldContent), split(newContent));
  const changed = ops.map((op, i) => (op.kind === "=" ? -1 : i)).filter((i) => i >= 0);
  if (changed.length === 0) return "";
  const ranges: [number, number][] = [];
  for (const idx of changed) {
    const lo = Math.max(0, idx - contextLines), hi = Math.min(ops.length - 1, idx + contextLines);
    const last = ranges.at(-1);
    if (last && lo <= last[1] + 1) last[1] = Math.max(last[1], hi);
    else ranges.push([lo, hi]);
  }
  const out = [`--- ${fileName}`, `+++ ${fileName}`];
  for (const [lo, hi] of ranges) {
    const slice = ops.slice(lo, hi + 1);
    const oldStart = slice.find((o) => o.oldNum !== undefined)?.oldNum ?? 1;
    const newStart = slice.find((o) => o.newNum !== undefined)?.newNum ?? 1;
    const oldCount = slice.filter((o) => o.kind !== "+").length;
    const newCount = slice.filter((o) => o.kind !== "-").length;
    out.push(`@@ -${oldStart},${oldCount} +${newStart},${newCount} @@`);
    for (const op of slice) out.push(`${op.kind === "=" ? " " : op.kind}${op.line}`);
  }
  return out.join("\n");
}

export function renderDiff(diffText: string, _options: RenderDiffOptions = {}): string {
  const lines = diffText.split("\n");
  const out: string[] = [];
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i]!;
    const next = lines[i + 1];
    if (line.startsWith("-") && next?.startsWith("+")) {
      const m1 = line.match(/^(-[ \d]* )(.*)$/), m2 = next.match(/^(\+[ \d]* )(.*)$/);
      if (m1 && m2) {
        const a = m1[2]!, b = m2[2]!;
        let p = 0; while (p < a.length && p < b.length && a[p] === b[p]) p += 1;
        let s = 0; while (s < a.length - p && s < b.length - p && a[a.length - 1 - s] === b[b.length - 1 - s]) s += 1;
        const wrap = (txt: string, col: string) =>
          `\x1b[${col}m${txt.slice(0, p)}\x1b[7m${txt.slice(p, txt.length - s)}\x1b[27m${txt.slice(txt.length - s)}\x1b[0m`;
        out.push(`\x1b[31m${m1[1]}\x1b[0m${wrap(a, "31")}`, `\x1b[32m${m2[1]}\x1b[0m${wrap(b, "32")}`);
        i += 1;
        continue;
      }
    }
    if (line.startsWith("+")) out.push(`\x1b[32m${line}\x1b[0m`);
    else if (line.startsWith("-")) out.push(`\x1b[31m${line}\x1b[0m`);
    else out.push(`\x1b[2m${line}\x1b[0m`);
  }
  return out.join("\n");
}

const LANG_BY_EXT: Readonly<Record<string, string>> = {
  ".ts": "typescript", ".tsx": "typescript", ".mts": "typescript", ".cts": "typescript",
  ".js": "javascript", ".jsx": "javascript", ".mjs": "javascript", ".cjs": "javascript",
  ".rs": "rust", ".py": "python", ".go": "go", ".json": "json", ".yaml": "yaml", ".yml": "yaml",
  ".toml": "toml", ".md": "markdown", ".sh": "bash", ".bash": "bash", ".zsh": "bash",
  ".sql": "sql", ".html": "html", ".css": "css", ".c": "c", ".h": "c", ".cpp": "cpp", ".java": "java",
};
const LANG_BY_BASE: Readonly<Record<string, string>> = { dockerfile: "dockerfile", makefile: "makefile" };

export function getLanguageFromPath(filePath: string): string | undefined {
  const base = basename(filePath).toLowerCase();
  if (LANG_BY_BASE[base]) return LANG_BY_BASE[base];
  const ext = extname(base);
  return ext ? LANG_BY_EXT[ext] : undefined;
}

const KEYWORDS = /\b(async|await|break|case|catch|class|const|continue|default|else|enum|export|extends|false|fn|for|from|function|if|impl|import|in|interface|let|match|mod|mut|new|null|pub|return|static|struct|super|switch|this|throw|trait|true|try|type|typeof|undefined|use|var|void|while|yield)\b/g;

export function highlightCode(code: string, _lang?: string): string[] {
  return code.split("\n").map((line) =>
    line
      .replace(/(\/\/.*$|#.*$)/g, "\x1b[90m$1\x1b[0m")
      .replace(/(["'`])(?:\\.|(?!\1).)*\1/g, "\x1b[33m$&\x1b[0m")
      .replace(KEYWORDS, "\x1b[34m$1\x1b[0m")
      .replace(/\b(\d+(?:\.\d+)?)\b/g, "\x1b[32m$1\x1b[0m"),
  );
}

function parseYamlScalar(raw: string): unknown {
  const t = raw.trim();
  if (t === "true") return true;
  if (t === "false") return false;
  if (t === "null" || t === "~") return null;
  if (/^-?\d+(?:\.\d+)?$/.test(t)) return Number(t);
  if ((t.startsWith('"') && t.endsWith('"')) || (t.startsWith("'") && t.endsWith("'"))) return t.slice(1, -1);
  if (t.startsWith("[") && t.endsWith("]")) {
    const inner = t.slice(1, -1).trim();
    return inner ? inner.split(",").map((part) => parseYamlScalar(part)) : [];
  }
  return t;
}

function parseSimpleYaml(src: string): Record<string, unknown> {
  const root: Record<string, unknown> = {};
  const lines = src.split("\n");
  let i = 0;
  while (i < lines.length) {
    const line = lines[i]!;
    if (!line.trim() || line.trim().startsWith("#")) { i += 1; continue; }
    const m = line.match(/^([^:\s][^:]*?)\s*:\s*(.*)$/);
    if (!m) { i += 1; continue; }
    const key = m[1]!.trim(), rest = m[2]!.trim();
    if (rest.length > 0) { root[key] = parseYamlScalar(rest); i += 1; continue; }
    i += 1;
    const block: string[] = [];
    while (i < lines.length && (/^\s+/.test(lines[i]!) || lines[i]!.trim() === "")) {
      if (lines[i]!.trim()) block.push(lines[i]!);
      i += 1;
    }
    if (block.length > 0 && block[0]!.trim().startsWith("- ")) {
      root[key] = block.map((b) => parseYamlScalar(b.trim().slice(2)));
    } else if (block.length > 0) {
      const minIndent = Math.min(...block.map((b) => b.match(/^\s*/)?.[0].length ?? 0));
      root[key] = parseSimpleYaml(block.map((b) => b.slice(minIndent)).join("\n"));
    } else {
      root[key] = null;
    }
  }
  return root;
}

export function parseFrontmatter<T extends Record<string, unknown> = Record<string, unknown>>(content: string): ParsedFrontmatter<T> {
  const normalized = content.replace(/^\uFEFF/, "").replace(/\r\n/g, "\n");
  const m = normalized.match(/^---\n([\s\S]*?)\n---(?:\n+|$)([\s\S]*)$/);
  if (!m) return { frontmatter: {} as T, body: normalized };
  return { frontmatter: parseSimpleYaml(m[1]!) as T, body: m[2]! };
}

export function stripFrontmatter(content: string): string {
  return parseFrontmatter(content).body;
}

// ---- Messages, AI stream, compaction & skill formatting ----

let lastUuidMs = 0;
let lastUuidSeq = 0;
export function uuidv7(timestampMs = Date.now()): string {
  const ms = Math.max(0, Math.floor(timestampMs));
  if (ms === lastUuidMs) lastUuidSeq += 1;
  else { lastUuidMs = ms; lastUuidSeq = 0; }
  const b = randomBytes(16);
  let t = BigInt(ms);
  for (let i = 5; i >= 0; i -= 1) { b[i] = Number(t & 0xffn); t >>= 8n; }
  b[6] = 0x70 | ((lastUuidSeq >> 8) & 0x0f);
  b[7] = lastUuidSeq & 0xff;
  b[8] = (b[8]! & 0x3f) | 0x80;
  const h = b.toString("hex");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}

export interface ContentBlockLike { type: string; text?: string; thinking?: string; name?: string; arguments?: unknown; }
export function contentText(content: string | readonly ContentBlockLike[], separator = "\n"): string {
  if (typeof content === "string") return content;
  return content.filter((b) => b.type === "text" && typeof b.text === "string").map((b) => b.text!).join(separator);
}

export interface ModelCostRates { cost?: { input?: number; output?: number; cacheRead?: number; cacheWrite?: number; cacheWrite1h?: number }; }
export interface UsageLike {
  input?: number; output?: number; cacheRead?: number; cacheWrite?: number; cacheWrite1h?: number; totalTokens?: number;
  cost?: { input: number; output: number; cacheRead: number; cacheWrite: number; total: number };
}

export function calculateCost(model: ModelCostRates, usage: UsageLike): UsageLike["cost"] {
  const r = model.cost ?? {};
  const input = ((usage.input ?? 0) * (r.input ?? 0)) / 1e6;
  const output = ((usage.output ?? 0) * (r.output ?? 0)) / 1e6;
  const cacheRead = ((usage.cacheRead ?? 0) * (r.cacheRead ?? 0)) / 1e6;
  const cw1h = usage.cacheWrite1h ?? 0;
  const cw5m = Math.max(0, (usage.cacheWrite ?? 0) - cw1h);
  const cw1hRate = r.cacheWrite1h ?? (r.input ?? 0) * 2;
  const cacheWrite = (cw5m * (r.cacheWrite ?? 0) + cw1h * cw1hRate) / 1e6;
  const total = input + output + cacheRead + cacheWrite;
  usage.cost = { input, output, cacheRead, cacheWrite, total };
  return usage.cost;
}

export class EventStream<T, R = T> implements AsyncIterable<T> {
  readonly #queue: T[] = [];
  readonly #waiters: ((r: IteratorResult<T>) => void)[] = [];
  #done = false;
  #resolveResult!: (value: R) => void;
  readonly #result: Promise<R>;
  readonly #isComplete: (event: T) => boolean;
  readonly #extractResult: (event: T) => R;

  constructor(isComplete: (event: T) => boolean, extractResult: (event: T) => R) {
    this.#isComplete = isComplete;
    this.#extractResult = extractResult;
    this.#result = new Promise<R>((resolve) => { this.#resolveResult = resolve; });
  }
  push(event: T): void {
    if (this.#done) return;
    const complete = this.#isComplete(event);
    const waiter = this.#waiters.shift();
    if (waiter) waiter({ value: event, done: false });
    else this.#queue.push(event);
    if (complete) { this.#done = true; this.#resolveResult(this.#extractResult(event)); this.end(); }
  }
  end(result?: R): void {
    this.#done = true;
    if (result !== undefined) this.#resolveResult(result);
    while (this.#waiters.length > 0) this.#waiters.shift()!({ value: undefined as never, done: true });
  }
  result(): Promise<R> { return this.#result; }
  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: () => {
        if (this.#queue.length > 0) return Promise.resolve({ value: this.#queue.shift()!, done: false });
        if (this.#done) return Promise.resolve({ value: undefined as never, done: true });
        return new Promise((resolve) => this.#waiters.push(resolve));
      },
    };
  }
}

export interface AssistantMessageLike extends Record<string, unknown> {
  role: "assistant"; content: ContentBlockLike[]; durationMs?: number;
}
export type AssistantMessageEventLike = Record<string, unknown> & {
  type: string; message?: AssistantMessageLike; error?: AssistantMessageLike;
};

export class AssistantMessageEventStream extends EventStream<AssistantMessageEventLike, AssistantMessageLike> {
  constructor() {
    const startedAt = Date.now();
    super(
      (e) => e.type === "done" || e.type === "error",
      (e) => {
        const msg = (e.message ?? e.error ?? { role: "assistant", content: [] }) as AssistantMessageLike;
        return { ...msg, durationMs: msg.durationMs ?? Date.now() - startedAt };
      },
    );
  }
}

export function createAssistantMessageEventStream(): AssistantMessageEventStream {
  return new AssistantMessageEventStream();
}

export const COMPACTION_SUMMARY_PREFIX = "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
export const COMPACTION_SUMMARY_SUFFIX = "\n</summary>";
export const BRANCH_SUMMARY_PREFIX = "The following is a summary of a branch that this conversation came back from:\n\n<summary>\n";
export const BRANCH_SUMMARY_SUFFIX = "</summary>";

export interface BashExecutionMessageLike {
  command: string; output: string; exitCode?: number; cancelled?: boolean; truncated?: boolean;
  fullOutputPath?: string; excludeFromContext?: boolean; timestamp?: number;
}

export function bashTruncationNote(fullOutputPath?: string): string {
  return fullOutputPath ? `[Output truncated. Full output: ${fullOutputPath}]` : "[Output truncated]";
}

export function bashExecutionToText(msg: BashExecutionMessageLike): string {
  let text = `Ran \`${msg.command}\`\n\`\`\`\n${msg.output}\n\`\`\``;
  if (msg.cancelled) text += "\n(Command cancelled)";
  else if (msg.exitCode !== undefined && msg.exitCode !== 0) text += `\nCommand exited with code ${msg.exitCode}`;
  if (msg.truncated) text += `\n${bashTruncationNote(msg.fullOutputPath)}`;
  return text;
}

export type AgentMessageLike = Record<string, unknown> & { role: string };

export function convertToLlm(messages: readonly AgentMessageLike[]): AgentMessageLike[] {
  const out: AgentMessageLike[] = [];
  for (const m of messages) {
    if (m.role === "bashExecution") {
      if (m.excludeFromContext === true) continue;
      out.push({ role: "user", content: [{ type: "text", text: bashExecutionToText(m as unknown as BashExecutionMessageLike) }], timestamp: m.timestamp });
    } else if (m.role === "custom") {
      const content = typeof m.content === "string" ? [{ type: "text", text: m.content }] : m.content;
      out.push({ role: "user", content, timestamp: m.timestamp });
    } else if (m.role === "compactionSummary") {
      out.push({ role: "user", content: [{ type: "text", text: `${COMPACTION_SUMMARY_PREFIX}${String(m.summary ?? "")}${COMPACTION_SUMMARY_SUFFIX}` }], timestamp: m.timestamp });
    } else if (m.role === "branchSummary") {
      out.push({ role: "user", content: [{ type: "text", text: `${BRANCH_SUMMARY_PREFIX}${String(m.summary ?? "")}\n${BRANCH_SUMMARY_SUFFIX}` }], timestamp: m.timestamp });
    } else if (m.role === "user" || m.role === "assistant" || m.role === "toolResult") {
      out.push(m);
    }
  }
  return out;
}

export function serializeConversation(messages: readonly AgentMessageLike[]): string {
  const parts: string[] = [];
  for (const m of messages) {
    if (m.role === "user") parts.push(`[User]: ${contentText(m.content as never)}`);
    else if (m.role === "assistant") {
      const blocks = Array.isArray(m.content) ? (m.content as ContentBlockLike[]) : [];
      const txt = contentText(blocks);
      if (txt) parts.push(`[Assistant]: ${txt}`);
      const calls = blocks.filter((b) => b.type === "toolCall").map((b) => {
        const args = b.arguments && typeof b.arguments === "object"
          ? Object.entries(b.arguments as Record<string, unknown>).map(([k, v]) => `${k}=${JSON.stringify(v)}`).join(", ")
          : "";
        return `${b.name ?? "tool"}(${args})`;
      });
      if (calls.length > 0) parts.push(`[Assistant tool calls]: ${calls.join("; ")}`);
    } else if (m.role === "toolResult") parts.push(`[Tool result]: ${contentText(m.content as never)}`);
  }
  return parts.join("\n\n");
}

export interface CompactionSettings { enabled: boolean; reserveTokens: number; keepRecentTokens: number; }
export const DEFAULT_COMPACTION_SETTINGS: CompactionSettings = { enabled: true, reserveTokens: 16384, keepRecentTokens: 20000 };

export function calculateContextTokens(usage: UsageLike): number {
  return usage.totalTokens ?? ((usage.input ?? 0) + (usage.output ?? 0) + (usage.cacheRead ?? 0) + (usage.cacheWrite ?? 0));
}

export function getLastAssistantUsage(entries: readonly Record<string, unknown>[]): UsageLike | undefined {
  for (let i = entries.length - 1; i >= 0; i -= 1) {
    const entry = entries[i];
    const msg = entry?.type === "message" ? (entry.message as Record<string, unknown> | undefined) : entry;
    if (msg?.role === "assistant" && msg.usage && msg.stopReason !== "aborted" && msg.stopReason !== "error") {
      return msg.usage as UsageLike;
    }
  }
  return undefined;
}

export function shouldCompact(contextTokens: number, contextWindow: number, settings: CompactionSettings): boolean {
  return settings.enabled && contextTokens > contextWindow - settings.reserveTokens;
}

export function estimateTokens(message: AgentMessageLike): number {
  const c = message.content;
  const chars = typeof c === "string"
    ? c.length
    : Array.isArray(c)
      ? (c as ContentBlockLike[]).reduce((sum, b) => sum + (b.text?.length ?? b.thinking?.length ?? (b.arguments ? JSON.stringify(b.arguments).length : 0)), 0)
      : 0;
  return Math.ceil(chars / 4);
}

export interface ContextUsageEstimate { tokens: number; usageTokens: number; trailingTokens: number; lastUsageIndex: number | null; }
export function estimateContextTokens(messages: readonly AgentMessageLike[]): ContextUsageEstimate {
  let lastUsageIndex: number | null = null;
  let usageTokens = 0;
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    const m = messages[i]!;
    if (m.role === "assistant" && m.usage && m.stopReason !== "aborted" && m.stopReason !== "error") {
      lastUsageIndex = i;
      usageTokens = calculateContextTokens(m.usage as UsageLike);
      break;
    }
  }
  const trailing = messages.slice(lastUsageIndex === null ? 0 : lastUsageIndex + 1).reduce((s, m) => s + estimateTokens(m), 0);
  return { tokens: usageTokens + trailing, usageTokens, trailingTokens: trailing, lastUsageIndex };
}

export interface SkillLike { name: string; description: string; filePath: string; disableModelInvocation?: boolean; }
export function formatSkillsForPrompt(skills: readonly SkillLike[]): string {
  const esc = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const visible = skills.filter((s) => !s.disableModelInvocation);
  if (visible.length === 0) return "";
  return `<available_skills>\n${visible.map((s) => `  <skill>\n    <name>${esc(s.name)}</name>\n    <description>${esc(s.description)}</description>\n    <location>${esc(s.filePath)}</location>\n  </skill>`).join("\n")}\n</available_skills>`;
}

export interface ParsedSkillBlock { name: string; location: string; content: string; userMessage?: string; }
export function parseSkillBlock(text: string): ParsedSkillBlock | null {
  const m = text.match(/^<skill name="([^"]+)" location="([^"]+)">\n([\s\S]*?)\n<\/skill>(?:\n\n([\s\S]*))?$/);
  if (!m) return null;
  return { name: m[1]!, location: m[2]!, content: m[3]!, ...(m[4] ? { userMessage: m[4] } : {}) };
}
