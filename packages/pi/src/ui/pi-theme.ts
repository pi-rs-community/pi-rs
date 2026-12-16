import type { SettingsListTheme } from "@earendil-works/pi-tui";

import type { PiThemeContract } from "../protocol/ui-types.js";

const foregrounds: Record<string, number> = {
  accent: 36, border: 36, borderAccent: 36, borderMuted: 90, bashMode: 33,
  thinkingOff: 90, thinkingMinimal: 90, thinkingLow: 34, thinkingMedium: 36, thinkingHigh: 35, thinkingXhigh: 31,
  success: 32, error: 31, warning: 33,
  muted: 90, dim: 90, text: 39, toolTitle: 36, toolOutput: 39, userMessageText: 39,
  customMessageText: 39, customMessageLabel: 36, mdHeading: 36, mdLink: 34, mdLinkUrl: 90,
  mdCode: 33, mdCodeBlock: 39, mdCodeBlockBorder: 90, mdQuote: 90, mdQuoteBorder: 90, mdHr: 90,
  mdListBullet: 36, toolDiffAdded: 32, toolDiffRemoved: 31, toolDiffContext: 90,
  syntaxComment: 90, syntaxKeyword: 35, syntaxFunction: 34, syntaxVariable: 39,
  syntaxString: 32, syntaxNumber: 33, syntaxType: 36, syntaxOperator: 39, syntaxPunctuation: 90,
};

type ColorValue = string | number;
function color(value: ColorValue | undefined, background: boolean, fallback: number): string {
  if (typeof value === "number" && Number.isInteger(value) && value >= 0 && value <= 255) return `\x1b[${background ? 48 : 38};5;${value}m`;
  if (typeof value === "string" && /^#[\da-f]{6}$/i.test(value)) {
    const rgb = [1, 3, 5].map(offset => Number.parseInt(value.slice(offset, offset + 2), 16));
    return `\x1b[${background ? 48 : 38};2;${rgb.join(";")}m`;
  }
  return `\x1b[${fallback}m`;
}

/** Pi theme formatting, using terminal palette colors by default. */
export class PiTheme implements PiThemeContract {
  readonly name: string;
  constructor(private readonly foreground: Record<string, ColorValue> = {}, private readonly background: Record<string, ColorValue> = {}, _mode?: unknown, options: { name?: string } = {}) {
    this.name = options.name ?? "system";
  }
  fg(token: string, text: string): string { return `${this.getFgAnsi(token)}${text}\x1b[39m`; }
  bg(token: string, text: string): string { return `${this.getBgAnsi(token)}${text}\x1b[49m`; }
  getFgAnsi(token: string): string { return color(this.foreground[token], false, foregrounds[token] ?? 39); }
  getBgAnsi(token: string): string { return color(this.background[token], true, 49); }
  bold(text: string): string { return `\x1b[1m${text}\x1b[22m`; }
  dim(text: string): string { return `\x1b[2m${text}\x1b[22m`; }
  italic(text: string): string { return `\x1b[3m${text}\x1b[23m`; }
  underline(text: string): string { return `\x1b[4m${text}\x1b[24m`; }
  inverse(text: string): string { return `\x1b[7m${text}\x1b[27m`; }
  strikethrough(text: string): string { return `\x1b[9m${text}\x1b[29m`; }
  getBashModeBorderColor(): (text: string) => string { return (text: string) => this.fg("bashMode", text); }
  getThinkingBorderColor(level: string): (text: string) => string {
    const token = level === "minimal" ? "thinkingMinimal"
      : level === "low" ? "thinkingLow"
        : level === "medium" ? "thinkingMedium"
          : level === "high" ? "thinkingHigh"
            : level === "xhigh" || level === "max" ? "thinkingXhigh"
              : "borderMuted";
    return (text: string) => this.fg(token, text);
  }
}

export const piTheme = new PiTheme();

/** The second renderCall argument serves both the new context and the old Theme contract. */
export function withPiTheme<T extends object>(context: T): T & PiTheme {
  return Object.assign(Object.create(piTheme), context) as T & PiTheme;
}

export function getSelectListTheme() {
  return { selectedPrefix: (s: string) => piTheme.fg("accent", s), selectedText: (s: string) => piTheme.fg("accent", s), description: (s: string) => piTheme.fg("muted", s), scrollInfo: (s: string) => piTheme.fg("muted", s), noMatch: (s: string) => piTheme.fg("muted", s) };
}

export function getEditorTheme() {
  return { borderColor: (s: string) => piTheme.fg("borderMuted", s), selectList: getSelectListTheme() };
}

export function getSettingsListTheme(): SettingsListTheme {
  return {
    label: (text, selected) => selected ? piTheme.fg("accent", text) : text,
    value: (text, selected) => piTheme.fg(selected ? "accent" : "muted", text),
    description: text => piTheme.fg("dim", text),
    cursor: piTheme.fg("accent", "→ "),
    hint: text => piTheme.fg("dim", text),
  };
}

export function getMarkdownTheme() {
  return {
    heading: (s: string) => piTheme.fg("mdHeading", s), link: (s: string) => piTheme.fg("mdLink", s), linkUrl: (s: string) => piTheme.fg("mdLinkUrl", s),
    code: (s: string) => piTheme.fg("mdCode", s), codeBlock: (s: string) => piTheme.fg("mdCodeBlock", s), codeBlockBorder: (s: string) => piTheme.fg("mdCodeBlockBorder", s),
    quote: (s: string) => piTheme.fg("mdQuote", s), quoteBorder: (s: string) => piTheme.fg("mdQuoteBorder", s), hr: (s: string) => piTheme.fg("mdHr", s), listBullet: (s: string) => piTheme.fg("mdListBullet", s),
    bold: (s: string) => piTheme.bold(s), italic: (s: string) => piTheme.italic(s), underline: (s: string) => piTheme.underline(s), strikethrough: (s: string) => piTheme.strikethrough(s),
    highlightCode: (code: string) => code.split("\n"),
  };
}
