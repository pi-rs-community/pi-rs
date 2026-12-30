export type ParseResult<T> = { success: true; data: T } | { success: false; error: Error };

export interface StructuralGuard<T> {
  parse(value: unknown): T;
  safeParse(value: unknown): ParseResult<T>;
}

export function createGuard<T>(parse: (value: unknown) => T): StructuralGuard<T> {
  return {
    parse,
    safeParse(value: unknown): ParseResult<T> {
      try {
        return { success: true, data: parse(value) };
      } catch (error) {
        return { success: false, error: error instanceof Error ? error : new Error(String(error)) };
      }
    },
  };
}

export function expectRecord(value: unknown, label = "object"): Record<string, unknown> {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Error(`Invalid ${label}: expected object`);
  }
  return value as Record<string, unknown>;
}

export function assertOnlyKeys(obj: Record<string, unknown>, allowed: ReadonlySet<string>, label: string): void {
  for (const key of Object.keys(obj)) {
    if (!allowed.has(key)) {
      throw new Error(`Invalid ${label}: unexpected key '${key}'`);
    }
  }
}

export function expectString(value: unknown, label: string, minLength = 0): string {
  if (typeof value !== "string") throw new Error(`Invalid ${label}: expected string`);
  if (value.length < minLength) throw new Error(`Too small: ${label} must have length >= ${minLength}`);
  return value;
}

export function expectBoolean(value: unknown, label: string): boolean {
  if (typeof value !== "boolean") throw new Error(`Invalid ${label}: expected boolean`);
  return value;
}

export function expectInt(value: unknown, label: string, min = 0, max = Number.MAX_SAFE_INTEGER): number {
  if (typeof value !== "number" || !Number.isInteger(value)) {
    throw new Error(`Invalid ${label}: expected integer`);
  }
  if (value < min) throw new Error(`Too small: ${label} must be >= ${min}`);
  if (value > max) throw new Error(`Too big: ${label} must be <= ${max}`);
  return value;
}

const SEMANTIC_COLORS = [
  "text", "muted", "dim", "accent", "info", "success", "warning", "error",
  "border", "borderAccent", "borderMuted", "thinkingText", "toolTitle", "toolOutput",
  "customMessageLabel", "customMessageText", "toolPendingBg", "toolSuccessBg", "toolErrorBg",
  "customMessageBg", "selectedBg", "bashMode", "mdHeading", "mdLink", "mdLinkUrl",
  "mdCode", "mdCodeBlock", "mdQuote", "mdListBullet", "toolDiffAdded", "toolDiffRemoved",
  "toolDiffContext", "syntaxComment", "syntaxKeyword", "syntaxFunction", "syntaxVariable",
  "syntaxString", "syntaxNumber", "syntaxType", "syntaxOperator", "syntaxPunctuation",
] as const;
const SEMANTIC_COLOR_SET = new Set<string>(SEMANTIC_COLORS);

/** Built-in semantic theme colors mapped by each frontend to its active palette. */
export type SemanticColor = (typeof SEMANTIC_COLORS)[number];

/** Color reference supporting semantic tokens, theme-customizable slots, and explicit RGB. */
export type StyleColor =
  | { type: "semantic"; color: SemanticColor }
  | { type: "slot"; key: string; fallback: SemanticColor }
  | { type: "rgb"; r: number; g: number; b: number };

export interface StyleModifiers {
  bold?: boolean;
  italic?: boolean;
  dim?: boolean;
  underline?: boolean;
  strikethrough?: boolean;
}

export interface ViewStyle {
  fg?: StyleColor;
  bg?: StyleColor;
  modifiers?: StyleModifiers;
}

export interface ViewSpan {
  text: string;
  style?: ViewStyle;
}

export interface ViewLine {
  spans: ViewSpan[];
}

export type StatusIcon =
  | { kind: "spinner"; style?: ViewStyle }
  | { kind: "symbol"; glyph: string; style?: ViewStyle };

export type FrameStyle =
  | { kind: "plain" }
  | { kind: "boxed"; bg?: StyleColor }
  | { kind: "rail"; color: StyleColor }
  | { kind: "bordered"; title?: string; color: StyleColor };

export interface TreeNode {
  icon?: StatusIcon;
  label: ViewLine;
  body?: ViewBlock[];
  children?: TreeNode[];
}

export type ViewBlock =
  | { type: "line"; spans: ViewSpan[] }
  | { type: "paragraph"; text: string; style?: ViewStyle; maxLines?: number; tail?: boolean }
  | { type: "markdown"; text: string; maxLines?: number }
  | { type: "code"; code: string; language?: string; startLine?: number; maxLines?: number }
  | {
      type: "diff";
      diff: string;
      firstChangedLine?: number;
      filePath?: string;
      maxLines?: number;
      contextLines?: number;
      split?: boolean;
      splitMinWidth?: number;
      showExpandHint?: boolean;
    }
  | { type: "tree"; nodes: TreeNode[] }
  | { type: "image"; mimeType: string; data: string; alt?: string }
  | { type: "keyValues"; entries: [string, string][] };

export interface Presentation {
  frame: FrameStyle;
  icon?: StatusIcon;
  header: ViewLine;
  body?: ViewBlock[];
  footer?: ViewLine;
  collapsible?: boolean;
}

export type PresentationDensity = "compact" | "comfortable";
export type PresentationIconSet = "unicode" | "ascii" | "nerd";

export interface PresentationPreferences {
  density: PresentationDensity;
  iconSet: PresentationIconSet;
}

function parseSemanticColor(value: unknown): SemanticColor {
  if (typeof value !== "string" || !SEMANTIC_COLOR_SET.has(value)) {
    throw new Error(`Invalid semanticColor: ${String(value)}`);
  }
  return value as SemanticColor;
}

function parseStyleColor(value: unknown): StyleColor {
  const obj = expectRecord(value, "styleColor");
  if (obj.type === "semantic") {
    assertOnlyKeys(obj, new Set(["type", "color"]), "styleColor.semantic");
    return { type: "semantic", color: parseSemanticColor(obj.color) };
  }
  if (obj.type === "slot") {
    assertOnlyKeys(obj, new Set(["type", "key", "fallback"]), "styleColor.slot");
    return { type: "slot", key: expectString(obj.key, "slot.key", 1), fallback: parseSemanticColor(obj.fallback) };
  }
  if (obj.type === "rgb") {
    assertOnlyKeys(obj, new Set(["type", "r", "g", "b"]), "styleColor.rgb");
    return {
      type: "rgb",
      r: expectInt(obj.r, "rgb.r", 0, 255),
      g: expectInt(obj.g, "rgb.g", 0, 255),
      b: expectInt(obj.b, "rgb.b", 0, 255),
    };
  }
  throw new Error(`Invalid styleColor.type: ${String(obj.type)}`);
}

const MODIFIER_KEYS = new Set(["bold", "italic", "dim", "underline", "strikethrough"]);
function parseViewStyle(value: unknown): ViewStyle {
  const obj = expectRecord(value, "viewStyle");
  assertOnlyKeys(obj, new Set(["fg", "bg", "modifiers"]), "viewStyle");
  let modifiers: StyleModifiers | undefined;
  if (obj.modifiers !== undefined) {
    const m = expectRecord(obj.modifiers, "styleModifiers");
    assertOnlyKeys(m, MODIFIER_KEYS, "styleModifiers");
    for (const k of Object.keys(m)) if (m[k] !== undefined) expectBoolean(m[k], `modifiers.${k}`);
    modifiers = m as StyleModifiers;
  }
  return {
    ...(obj.fg !== undefined ? { fg: parseStyleColor(obj.fg) } : {}),
    ...(obj.bg !== undefined ? { bg: parseStyleColor(obj.bg) } : {}),
    ...(modifiers !== undefined ? { modifiers } : {}),
  };
}

function parseViewSpan(value: unknown): ViewSpan {
  const obj = expectRecord(value, "viewSpan");
  assertOnlyKeys(obj, new Set(["text", "style"]), "viewSpan");
  return {
    text: expectString(obj.text, "viewSpan.text"),
    ...(obj.style !== undefined ? { style: parseViewStyle(obj.style) } : {}),
  };
}

function parseViewLine(value: unknown): ViewLine {
  const obj = expectRecord(value, "viewLine");
  assertOnlyKeys(obj, new Set(["spans"]), "viewLine");
  if (!Array.isArray(obj.spans)) throw new Error("Invalid viewLine.spans");
  return { spans: obj.spans.map(parseViewSpan) };
}

function parseStatusIcon(value: unknown): StatusIcon {
  const obj = expectRecord(value, "statusIcon");
  if (obj.kind === "spinner") {
    assertOnlyKeys(obj, new Set(["kind", "style"]), "statusIcon.spinner");
    return { kind: "spinner", ...(obj.style !== undefined ? { style: parseViewStyle(obj.style) } : {}) };
  }
  if (obj.kind === "symbol") {
    assertOnlyKeys(obj, new Set(["kind", "glyph", "style"]), "statusIcon.symbol");
    return {
      kind: "symbol",
      glyph: expectString(obj.glyph, "statusIcon.glyph"),
      ...(obj.style !== undefined ? { style: parseViewStyle(obj.style) } : {}),
    };
  }
  throw new Error(`Invalid statusIcon.kind: ${String(obj.kind)}`);
}

function parseFrameStyle(value: unknown): FrameStyle {
  const obj = expectRecord(value, "frameStyle");
  if (obj.kind === "plain") {
    assertOnlyKeys(obj, new Set(["kind"]), "frameStyle.plain");
    return { kind: "plain" };
  }
  if (obj.kind === "boxed") {
    assertOnlyKeys(obj, new Set(["kind", "bg"]), "frameStyle.boxed");
    return { kind: "boxed", ...(obj.bg !== undefined ? { bg: parseStyleColor(obj.bg) } : {}) };
  }
  if (obj.kind === "rail") {
    assertOnlyKeys(obj, new Set(["kind", "color"]), "frameStyle.rail");
    return { kind: "rail", color: parseStyleColor(obj.color) };
  }
  if (obj.kind === "bordered") {
    assertOnlyKeys(obj, new Set(["kind", "title", "color"]), "frameStyle.bordered");
    return {
      kind: "bordered",
      ...(obj.title !== undefined ? { title: expectString(obj.title, "frameStyle.title") } : {}),
      color: parseStyleColor(obj.color),
    };
  }
  throw new Error(`Invalid frameStyle.kind: ${String(obj.kind)}`);
}

function parseTreeNode(value: unknown): TreeNode {
  const obj = expectRecord(value, "treeNode");
  assertOnlyKeys(obj, new Set(["icon", "label", "body", "children"]), "treeNode");
  if (obj.body !== undefined && !Array.isArray(obj.body)) throw new Error("Invalid treeNode.body");
  if (obj.children !== undefined && !Array.isArray(obj.children)) throw new Error("Invalid treeNode.children");
  return {
    ...(obj.icon !== undefined ? { icon: parseStatusIcon(obj.icon) } : {}),
    label: parseViewLine(obj.label),
    ...(obj.body !== undefined ? { body: obj.body.map(parseViewBlock) } : {}),
    ...(obj.children !== undefined ? { children: obj.children.map(parseTreeNode) } : {}),
  };
}

function parseViewBlock(value: unknown): ViewBlock {
  const obj = expectRecord(value, "viewBlock");
  switch (obj.type) {
    case "line":
      assertOnlyKeys(obj, new Set(["type", "spans"]), "viewBlock.line");
      if (!Array.isArray(obj.spans)) throw new Error("Invalid viewBlock.line.spans");
      return { type: "line", spans: obj.spans.map(parseViewSpan) };
    case "paragraph":
      assertOnlyKeys(obj, new Set(["type", "text", "style", "maxLines", "tail"]), "viewBlock.paragraph");
      return {
        type: "paragraph",
        text: expectString(obj.text, "paragraph.text"),
        ...(obj.style !== undefined ? { style: parseViewStyle(obj.style) } : {}),
        ...(obj.maxLines !== undefined ? { maxLines: expectInt(obj.maxLines, "paragraph.maxLines") } : {}),
        ...(obj.tail !== undefined ? { tail: expectBoolean(obj.tail, "paragraph.tail") } : {}),
      };
    case "markdown":
      assertOnlyKeys(obj, new Set(["type", "text", "maxLines"]), "viewBlock.markdown");
      return {
        type: "markdown",
        text: expectString(obj.text, "markdown.text"),
        ...(obj.maxLines !== undefined ? { maxLines: expectInt(obj.maxLines, "markdown.maxLines") } : {}),
      };
    case "code":
      assertOnlyKeys(obj, new Set(["type", "code", "language", "startLine", "maxLines"]), "viewBlock.code");
      return {
        type: "code",
        code: expectString(obj.code, "code.code"),
        ...(obj.language !== undefined ? { language: expectString(obj.language, "code.language") } : {}),
        ...(obj.startLine !== undefined ? { startLine: expectInt(obj.startLine, "code.startLine") } : {}),
        ...(obj.maxLines !== undefined ? { maxLines: expectInt(obj.maxLines, "code.maxLines") } : {}),
      };
    case "diff":
      assertOnlyKeys(
        obj,
        new Set([
          "type", "diff", "firstChangedLine", "filePath", "maxLines",
          "contextLines", "split", "splitMinWidth", "showExpandHint",
        ]),
        "viewBlock.diff",
      );
      return {
        type: "diff",
        diff: expectString(obj.diff, "diff.diff"),
        ...(obj.firstChangedLine !== undefined ? { firstChangedLine: expectInt(obj.firstChangedLine, "diff.firstChangedLine") } : {}),
        ...(obj.filePath !== undefined ? { filePath: expectString(obj.filePath, "diff.filePath") } : {}),
        ...(obj.maxLines !== undefined ? { maxLines: expectInt(obj.maxLines, "diff.maxLines") } : {}),
        ...(obj.contextLines !== undefined ? { contextLines: expectInt(obj.contextLines, "diff.contextLines") } : {}),
        ...(obj.split !== undefined ? { split: expectBoolean(obj.split, "diff.split") } : {}),
        ...(obj.splitMinWidth !== undefined ? { splitMinWidth: expectInt(obj.splitMinWidth, "diff.splitMinWidth") } : {}),
        ...(obj.showExpandHint !== undefined ? { showExpandHint: expectBoolean(obj.showExpandHint, "diff.showExpandHint") } : {}),
      };
    case "tree":
      assertOnlyKeys(obj, new Set(["type", "nodes"]), "viewBlock.tree");
      if (!Array.isArray(obj.nodes)) throw new Error("Invalid tree.nodes");
      return { type: "tree", nodes: obj.nodes.map(parseTreeNode) };
    case "image":
      assertOnlyKeys(obj, new Set(["type", "mimeType", "data", "alt"]), "viewBlock.image");
      return {
        type: "image",
        mimeType: expectString(obj.mimeType, "image.mimeType"),
        data: expectString(obj.data, "image.data"),
        ...(obj.alt !== undefined ? { alt: expectString(obj.alt, "image.alt") } : {}),
      };
    case "keyValues":
      assertOnlyKeys(obj, new Set(["type", "entries"]), "viewBlock.keyValues");
      if (!Array.isArray(obj.entries)) throw new Error("Invalid keyValues.entries");
      return {
        type: "keyValues",
        entries: obj.entries.map((item) => {
          if (!Array.isArray(item) || item.length !== 2) throw new Error("Invalid keyValues tuple");
          return [expectString(item[0], "keyValues.key"), expectString(item[1], "keyValues.val")];
        }),
      };
    default:
      throw new Error(`Invalid viewBlock.type: ${String(obj.type)}`);
  }
}

export const presentationSchema = createGuard<Presentation>((value) => {
  const obj = expectRecord(value, "presentation");
  assertOnlyKeys(obj, new Set(["frame", "icon", "header", "body", "footer", "collapsible"]), "presentation");
  if (obj.body !== undefined && !Array.isArray(obj.body)) throw new Error("Invalid presentation.body");
  return {
    frame: parseFrameStyle(obj.frame),
    ...(obj.icon !== undefined ? { icon: parseStatusIcon(obj.icon) } : {}),
    header: parseViewLine(obj.header),
    ...(obj.body !== undefined ? { body: obj.body.map(parseViewBlock) } : {}),
    ...(obj.footer !== undefined ? { footer: parseViewLine(obj.footer) } : {}),
    ...(obj.collapsible !== undefined ? { collapsible: expectBoolean(obj.collapsible, "presentation.collapsible") } : {}),
  };
});

/** Lightweight O(1) structural guard for Rust-originated `PresentationPreferences`. */
export const presentationPreferencesSchema = createGuard<PresentationPreferences>((value) => {
  const obj = expectRecord(value, "presentationPreferences");
  const density = obj.density === undefined ? "comfortable" : obj.density;
  const iconSet = obj.iconSet === undefined ? "unicode" : obj.iconSet;
  if (density !== "compact" && density !== "comfortable") throw new Error("Invalid density");
  if (iconSet !== "unicode" && iconSet !== "ascii" && iconSet !== "nerd") throw new Error("Invalid iconSet");
  return { density, iconSet };
});

export interface ToolPresentationContext {
  toolCallId: string;
  toolName: string;
  args: Record<string, unknown>;
  fallbackDetail?: string;
  fallbackOutput?: string;
  renderResult?: Record<string, unknown>;
  preview?: Record<string, unknown>;
  isPending: boolean;
  isRunning: boolean;
  isPartial: boolean;
  isError: boolean;
  errorMessage?: string;
  durationMs?: number;
  cwd: string;
  expanded: boolean;
  expandHint: string;
  width: number;
  activity?: Record<string, unknown>;
  preferences: PresentationPreferences;
}

export interface MessagePresentationContext {
  customType: string;
  entry: Record<string, unknown>;
  fallback: string;
  expanded: boolean;
  expandHint: string;
  width: number;
  preferences: PresentationPreferences;
}

export type ToolPresentFn = (
  ctx: ToolPresentationContext,
  next: () => Presentation | undefined,
) => Presentation | undefined;

export type MessagePresentFn = (
  ctx: MessagePresentationContext,
  next: () => Presentation | undefined,
) => Presentation | undefined;

/** Middleware-style JS tool presenter participating in Pi's Presentation IR chain. */
export interface ToolPresenter {
  /** Tool names to match, `"*"` for all tools, or a predicate function. */
  matches: string | readonly string[] | ((toolName: string) => boolean);
  present: ToolPresentFn;
}

/** Middleware-style JS custom-message presenter participating in Pi's Presentation IR chain. */
export interface MessagePresenter {
  /** Custom message types to match, `"*"` for all custom messages, or a predicate function. */
  matches: string | readonly string[] | ((customType: string) => boolean);
  present: MessagePresentFn;
}
