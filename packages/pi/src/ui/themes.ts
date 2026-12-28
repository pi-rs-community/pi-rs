import { readdirSync, readFileSync, statSync } from "node:fs";
import { basename, extname, isAbsolute, join, resolve } from "node:path";

import { colorToHex, parseColor } from "@earendil-works/pi-tui";

import type { ThemeInfo } from "../protocol/ui-types.js";
import { PiTheme, piTheme } from "./component-adapter.js";

export type { ThemeInfo };

export interface ThemeDiscoveryOptions {
  agentDir?: string;
  cwd?: string;
  projectTrusted?: boolean;
  extraThemePaths?: readonly string[];
}

// Compact [dark, light] palette pairs matching pi-tui-kit built-in themes.
const PALETTE_PAIRS: Readonly<Record<string, readonly [string, string]>> = {
  accent: ["#cf88d6", "#9f3aa8"], border: ["#687ae0", "#3c54d4"], borderAccent: ["#c87cd0", "#aa48b3"],
  borderMuted: ["#7d7f93", "#a0a2b2"], success: ["#68dbab", "#1da16d"], error: ["#e77c69", "#d43d22"],
  warning: ["#d8ea6b", "#a3bd00"], muted: ["#a5a7b8", "#6d7082"], dim: ["#86889b", "#8c8ea1"],
  text: ["#e2e3e8", "#41434a"], thinkingText: ["#9ca0b5", "#808398"], selectedBg: ["#293257", "#e3e5ee"],
  userMessageBg: ["#293257", "#e3e5ee"], userMessageText: ["#e2e3e8", "#41434a"],
  customMessageBg: ["#4e2853", "#efe1f0"], customMessageText: ["#a5a7b8", "#6d7082"],
  customMessageLabel: ["#cf88d6", "#9f3aa8"], toolPendingBg: ["#393a43", "#ececf0"],
  toolSuccessBg: ["#245644", "#dcf0e7"], toolErrorBg: ["#5d2d23", "#f4dfd9"],
  toolTitle: ["#e2e3e8", "#41434a"], toolOutput: ["#a5a7b8", "#6d7082"], mdHeading: ["#d8ea6b", "#a3bd00"],
  mdLink: ["#7b8ce0", "#2d45c8"], mdLinkUrl: ["#a5a7b8", "#6d7082"], mdCode: ["#cf88d6", "#9f3aa8"],
  mdCodeBlock: ["#68dbab", "#1da16d"], mdCodeBlockBorder: ["#a5a7b8", "#6d7082"],
  mdQuote: ["#a5a7b8", "#6d7082"], mdQuoteBorder: ["#a5a7b8", "#6d7082"], mdHr: ["#a5a7b8", "#6d7082"],
  mdListBullet: ["#cf88d6", "#9f3aa8"], toolDiffAdded: ["#68dbab", "#1da16d"],
  toolDiffRemoved: ["#e77c69", "#d43d22"], toolDiffContext: ["#a5a7b8", "#6d7082"],
  syntaxComment: ["#a5a7b8", "#6d7082"], syntaxKeyword: ["#7b8ce0", "#2d45c8"],
  syntaxFunction: ["#d8ea6b", "#a3bd00"], syntaxVariable: ["#68b5db", "#1c7aa6"],
  syntaxString: ["#e5d56b", "#a88f00"], syntaxNumber: ["#68dbab", "#1da16d"],
  syntaxType: ["#cf88d6", "#9f3aa8"], syntaxOperator: ["#a5a7b8", "#6d7082"],
  syntaxPunctuation: ["#a5a7b8", "#6d7082"], thinkingOff: ["#73758a", "#9b9daf"],
  thinkingMinimal: ["#727b9e", "#7d88b0"], thinkingLow: ["#6073ba", "#4e64bf"],
  thinkingMedium: ["#8668c9", "#7250c2"], thinkingHigh: ["#be68c9", "#a33db0"],
  thinkingXhigh: ["#e368a1", "#cf347a"], thinkingMax: ["#ff7440", "#eb4c10"],
  bashMode: ["#6ee0b8", "#1da16d"],
};

const BG_TOKENS = new Set([
  "selectedBg", "searchMatchBg", "userMessageBg", "customMessageBg",
  "toolPendingBg", "toolSuccessBg", "toolErrorBg",
]);

function splitPalette(colors: Readonly<Record<string, string | number>>): {
  foreground: Record<string, string | number>;
  background: Record<string, string | number>;
} {
  const foreground: Record<string, string | number> = {};
  const background: Record<string, string | number> = {};
  for (const [k, v] of Object.entries(colors)) (BG_TOKENS.has(k) ? background : foreground)[k] = v;
  return { foreground, background };
}

function buildBuiltin(name: "dark" | "light"): PiTheme {
  const idx = name === "dark" ? 0 : 1;
  const colors: Record<string, string> = {};
  for (const [k, pair] of Object.entries(PALETTE_PAIRS)) colors[k] = pair[idx];
  const { foreground, background } = splitPalette(colors);
  return new PiTheme(foreground, background, undefined, { name });
}

const BUILTIN_DARK = buildBuiltin("dark");
const BUILTIN_LIGHT = buildBuiltin("light");

function scanThemeDir(dir: string, out: Map<string, ThemeInfo>): void {
  try {
    for (const entry of readdirSync(dir).sort()) {
      if (extname(entry).toLowerCase() !== ".json") continue;
      const fullPath = join(dir, entry);
      try {
        if (!statSync(fullPath).isFile()) continue;
      } catch {
        continue;
      }
      const name = basename(entry, extname(entry));
      if (name) out.set(name.toLowerCase(), { name, path: fullPath });
    }
  } catch {}
}

/** Discover built-in and custom JSON themes (preserving Rust theme precedence). */
export function discoverThemes(options: ThemeDiscoveryOptions = {}): ThemeInfo[] {
  const discovered = new Map<string, ThemeInfo>();
  if (options.agentDir) scanThemeDir(join(options.agentDir, "themes"), discovered);
  if (options.projectTrusted && options.cwd) scanThemeDir(join(options.cwd, ".pi", "themes"), discovered);
  for (const configured of options.extraThemePaths ?? []) {
    const resolved = isAbsolute(configured) ? configured : resolve(options.cwd ?? process.cwd(), configured);
    try {
      const st = statSync(resolved);
      if (st.isDirectory()) scanThemeDir(resolved, discovered);
      else if (st.isFile() && extname(resolved).toLowerCase() === ".json") {
        const name = basename(resolved, extname(resolved));
        if (name) discovered.set(name.toLowerCase(), { name, path: resolved });
      }
    } catch {}
  }
  const result: ThemeInfo[] = [
    { name: "system", path: undefined },
    { name: "dark", path: undefined },
    { name: "light", path: undefined },
  ];
  const seen = new Set(result.map((e) => e.name));
  for (const [key, info] of discovered) if (!seen.has(key)) { seen.add(key); result.push(info); }
  return result;
}

function resolveColor(raw: unknown, vars: Record<string, unknown>, depth = 0): string | number | undefined {
  if (depth > 16 || raw == null || raw === "") return undefined;
  if (typeof raw === "number" && Number.isInteger(raw) && raw >= 0 && raw <= 255) return raw;
  if (typeof raw !== "string") return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  if (Object.hasOwn(vars, trimmed)) return resolveColor(vars[trimmed], vars, depth + 1);
  if (/^#[\da-f]{6}$/i.test(trimmed)) return trimmed;
  if (/^\d+$/.test(trimmed)) {
    const idx = Number(trimmed);
    if (Number.isInteger(idx) && idx >= 0 && idx <= 255) return idx;
  }
  try {
    const parsed = parseColor(trimmed);
    return parsed ? colorToHex(parsed) : undefined;
  } catch {
    return undefined;
  }
}

export function loadThemeFromFile(filePath: string, fallbackName?: string): PiTheme | undefined {
  try {
    const doc = JSON.parse(readFileSync(filePath, "utf8").replace(/^\uFEFF/, "")) as Record<string, unknown>;
    if (!doc || typeof doc !== "object" || Array.isArray(doc)) return undefined;
    const asObj = (v: unknown) => (v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : {});
    const vars = asObj(doc.vars);
    const resolved: Record<string, string | number> = {};
    for (const [k, v] of [...Object.entries(asObj(doc.colors)), ...Object.entries(asObj(doc.slots))]) {
      const color = resolveColor(v, vars);
      if (color !== undefined) resolved[k] = color;
    }
    const { foreground, background } = splitPalette(resolved);
    const name = typeof doc.name === "string" && doc.name.trim() ? doc.name.trim() : (fallbackName ?? basename(filePath, extname(filePath)));
    return new PiTheme(foreground, background, undefined, { name });
  } catch {
    return undefined;
  }
}

export function resolveThemeByName(name: string, options: ThemeDiscoveryOptions = {}): PiTheme | undefined {
  const key = name.trim().toLowerCase();
  if (!key) return undefined;
  if (key === "system") return piTheme;
  if (key === "dark") return BUILTIN_DARK;
  if (key === "light") return BUILTIN_LIGHT;
  const match = discoverThemes(options).find((e) => e.path && e.name.toLowerCase() === key);
  return match?.path ? loadThemeFromFile(match.path, match.name) : undefined;
}
