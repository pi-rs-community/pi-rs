import {
  assertOnlyKeys,
  createGuard,
  expectBoolean,
  expectInt,
  expectRecord,
  expectString,
  presentationPreferencesSchema,
  type PresentationPreferences,
} from "./presentation.js";

export type UiTone = "default" | "accent" | "muted" | "success" | "warning" | "error";
export interface UiCompletion { value: string; label: string; description?: string }
export interface UiMultiSelectOption {
  label: string; searchText: string; category?: string; detailLines: string[]; readOnly: boolean; sortValues: string[][];
}
export interface UiMultiSelectAction { id: string; key: string; label: string; enabled: boolean; confirmation?: string }
export interface UiMultiSelectRequest {
  title: string; options: UiMultiSelectOption[]; actions: UiMultiSelectAction[]; categories: [string, string][];
  sortModes: [string, boolean][]; initiallySelected: number[]; initialQuery: string;
  initialActiveCategories: string[]; initialSortMode: number; summaryLines: string[];
}
export interface UiMultiSelectResponse {
  selected: number[]; actionId: string; query: string; activeCategories: string[]; sortMode: number;
}
export type UiNode = { id: string } & (
  | { type: "text"; text: string; tone?: UiTone }
  | { type: "custom"; lines: string[]; interactive?: boolean; mouse?: boolean; instanceId?: string; keyRelease?: boolean; cursor?: [number, number] | null }
  | { type: "markdown"; text: string }
  | { type: "link"; text: string; url: string }
  | { type: "column" | "row"; children: UiNode[]; gap?: number }
  | { type: "panel"; title?: string; child: UiNode }
  | { type: "scroll"; child: UiNode; height: number }
  | { type: "spacer"; height?: number }
  | { type: "select"; options: string[]; initialSelected?: number }
  | { type: "multiSelect"; request: UiMultiSelectRequest }
  | { type: "input"; initialValue?: string; placeholder?: string; completions?: UiCompletion[] }
  | { type: "editor"; initialValue?: string; placeholder?: string; height?: number; completions?: UiCompletion[] }
  | { type: "button"; text: string }
  | { type: "progress"; text: string }
  | { type: "image"; data: string; mimeType: string; alt: string; width: number; height: number }
);

const TONES = new Set<string>(["default", "accent", "muted", "success", "warning", "error"]);
const RESERVED_MULTI_SELECT_KEYS = new Set([" ", "/", "a", "n", "s", "f"]);
const APP_ACTIONS = [
  "clear", "interrupt", "exit", "paste", "copy", "followUp", "dequeue",
  "newSession", "tree", "fork", "resume",
  "modelSelect", "modelCycleForward", "modelCycleBackward",
  "thinkingCycle", "thinkingToggle", "thinkingSave", "toolsExpand",
] as const;
const APP_ACTION_SET = new Set<string>(APP_ACTIONS);

const expectCells = (value: unknown, label: string): number => expectInt(value, label, 0, 65535);
const expectStringArray = (value: unknown, label: string): string[] => {
  if (!Array.isArray(value)) throw new Error(`Invalid ${label}: expected array`);
  return value.map((v, i) => expectString(v, `${label}[${i}]`));
};

function parseCompletions(value: unknown): UiCompletion[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) throw new Error("Invalid completions");
  return value.map((item) => {
    const obj = expectRecord(item, "completion");
    assertOnlyKeys(obj, new Set(["value", "label", "description"]), "completion");
    return {
      value: expectString(obj.value, "completion.value"),
      label: expectString(obj.label, "completion.label"),
      ...(obj.description !== undefined ? { description: expectString(obj.description, "completion.description") } : {}),
    };
  });
}

export const uiMultiSelectRequestSchema = createGuard<UiMultiSelectRequest>((value) => {
  const obj = expectRecord(value, "multiSelectRequest");
  assertOnlyKeys(
    obj,
    new Set([
      "title", "options", "actions", "categories", "sortModes",
      "initiallySelected", "initialQuery", "initialActiveCategories", "initialSortMode", "summaryLines",
    ]),
    "multiSelectRequest",
  );
  if (!Array.isArray(obj.options) || !Array.isArray(obj.actions) || !Array.isArray(obj.categories) || !Array.isArray(obj.sortModes)) {
    throw new Error("Invalid multiSelectRequest arrays");
  }
  const categories: [string, string][] = obj.categories.map((pair) => {
    if (!Array.isArray(pair) || pair.length !== 2) throw new Error("Invalid category tuple");
    return [expectString(pair[0], "category.id"), expectString(pair[1], "category.label")];
  });
  const categorySet = new Set<string>();
  for (const [cid] of categories) {
    if (!cid.trim() || categorySet.has(cid)) throw new Error(`Invalid or duplicate multi-select category: ${cid}`);
    categorySet.add(cid);
  }
  const options: UiMultiSelectOption[] = obj.options.map((opt) => {
    const o = expectRecord(opt, "multiSelectOption");
    assertOnlyKeys(o, new Set(["label", "searchText", "category", "detailLines", "readOnly", "sortValues"]), "multiSelectOption");
    const category = o.category !== undefined ? expectString(o.category, "option.category") : undefined;
    if (category !== undefined && !categorySet.has(category)) throw new Error("Multi-select option category is not registered");
    const sortValues = o.sortValues === undefined
      ? []
      : (Array.isArray(o.sortValues) ? o.sortValues.map((sv) => expectStringArray(sv, "sortValues")) : (() => { throw new Error("Invalid sortValues"); })());
    return {
      label: expectString(o.label, "option.label"),
      searchText: expectString(o.searchText, "option.searchText"),
      ...(category !== undefined ? { category } : {}),
      detailLines: o.detailLines === undefined ? [] : expectStringArray(o.detailLines, "detailLines"),
      readOnly: o.readOnly === undefined ? false : expectBoolean(o.readOnly, "option.readOnly"),
      sortValues,
    };
  });
  const actionIds = new Set<string>();
  const actionKeys = new Set<string>();
  const actions: UiMultiSelectAction[] = obj.actions.map((act) => {
    const a = expectRecord(act, "multiSelectAction");
    assertOnlyKeys(a, new Set(["id", "key", "label", "enabled", "confirmation"]), "multiSelectAction");
    const aid = expectString(a.id, "action.id");
    const key = expectString(a.key, "action.key", 1);
    if (key.length !== 1) throw new Error("Invalid action.key length");
    if (!aid.trim() || actionIds.has(aid)) throw new Error(`Invalid or duplicate multi-select action: ${aid}`);
    if (actionKeys.has(key)) throw new Error(`Duplicate multi-select action key: ${key}`);
    if (RESERVED_MULTI_SELECT_KEYS.has(key)) throw new Error(`Multi-select action key is reserved by the control: ${key}`);
    actionIds.add(aid);
    actionKeys.add(key);
    return {
      id: aid,
      key,
      label: expectString(a.label, "action.label"),
      enabled: a.enabled === undefined ? true : expectBoolean(a.enabled, "action.enabled"),
      ...(a.confirmation !== undefined ? { confirmation: expectString(a.confirmation, "action.confirmation") } : {}),
    };
  });
  const sortModes: [string, boolean][] = obj.sortModes.map((pair) => {
    if (!Array.isArray(pair) || pair.length !== 2) throw new Error("Invalid sortMode tuple");
    return [expectString(pair[0], "sortMode.label"), expectBoolean(pair[1], "sortMode.asc")];
  });
  const initiallySelected = obj.initiallySelected === undefined
    ? []
    : (Array.isArray(obj.initiallySelected)
      ? obj.initiallySelected.map((idx) => {
          const n = expectInt(idx, "initiallySelected");
          if (n >= options.length) throw new Error("Multi-select initial selection is out of range");
          return n;
        })
      : (() => { throw new Error("Invalid initiallySelected"); })());
  const initialActiveCategories = obj.initialActiveCategories === undefined
    ? []
    : expectStringArray(obj.initialActiveCategories, "initialActiveCategories");
  if (initialActiveCategories.some((c) => !categorySet.has(c))) {
    throw new Error("Multi-select initial category is not registered");
  }
  const initialSortMode = obj.initialSortMode === undefined ? 0 : expectInt(obj.initialSortMode, "initialSortMode");
  if ((sortModes.length === 0 && initialSortMode !== 0) || (sortModes.length > 0 && initialSortMode >= sortModes.length)) {
    throw new Error("Multi-select initial sort mode is out of range");
  }
  return {
    title: expectString(obj.title, "multiSelect.title"),
    options,
    actions,
    categories,
    sortModes,
    initiallySelected,
    initialQuery: obj.initialQuery === undefined ? "" : expectString(obj.initialQuery, "initialQuery"),
    initialActiveCategories,
    initialSortMode,
    summaryLines: obj.summaryLines === undefined ? [] : expectStringArray(obj.summaryLines, "summaryLines"),
  };
});

/** Lightweight O(1) structural guard for Rust-originated `UiMultiSelectResponse`. */
export const uiMultiSelectResponseSchema = createGuard<UiMultiSelectResponse>((value) => {
  const obj = expectRecord(value, "multiSelectResponse");
  if (!Array.isArray(obj.selected) || !Array.isArray(obj.activeCategories)) {
    throw new Error("Invalid multiSelectResponse");
  }
  return {
    selected: obj.selected.map((v) => expectInt(v, "selected")),
    actionId: expectString(obj.actionId, "actionId"),
    query: expectString(obj.query, "query"),
    activeCategories: obj.activeCategories.map((v) => expectString(v, "activeCategory")),
    sortMode: expectInt(obj.sortMode, "sortMode"),
  };
});

function parseUiNodeInner(value: unknown, ids: Set<string>): UiNode {
  const obj = expectRecord(value, "uiNode");
  const nodeId = expectString(obj.id, "uiNode.id", 1);
  if (ids.has(nodeId)) throw new Error(`Duplicate UI node id: ${nodeId}`);
  ids.add(nodeId);
  switch (obj.type) {
    case "text": {
      assertOnlyKeys(obj, new Set(["id", "type", "text", "tone"]), "uiNode.text");
      const tone = obj.tone === undefined ? "default" : expectString(obj.tone, "tone");
      if (!TONES.has(tone)) throw new Error(`Invalid tone: ${tone}`);
      return { id: nodeId, type: "text", text: expectString(obj.text, "text"), tone: tone as UiTone };
    }
    case "custom": {
      assertOnlyKeys(obj, new Set(["id", "type", "lines", "interactive", "mouse", "instanceId", "keyRelease", "cursor"]), "uiNode.custom");
      let cursor: [number, number] | null | undefined;
      if (obj.cursor === null) cursor = null;
      else if (obj.cursor !== undefined) {
        if (!Array.isArray(obj.cursor) || obj.cursor.length !== 2) throw new Error("Invalid cursor");
        cursor = [expectCells(obj.cursor[0], "cursor[0]"), expectCells(obj.cursor[1], "cursor[1]")];
      }
      return {
        id: nodeId,
        type: "custom",
        lines: expectStringArray(obj.lines, "custom.lines"),
        interactive: obj.interactive === undefined ? false : expectBoolean(obj.interactive, "interactive"),
        mouse: obj.mouse === undefined ? false : expectBoolean(obj.mouse, "mouse"),
        instanceId: obj.instanceId === undefined ? "" : expectString(obj.instanceId, "instanceId"),
        keyRelease: obj.keyRelease === undefined ? false : expectBoolean(obj.keyRelease, "keyRelease"),
        ...(cursor !== undefined ? { cursor } : {}),
      };
    }
    case "markdown":
      assertOnlyKeys(obj, new Set(["id", "type", "text"]), "uiNode.markdown");
      return { id: nodeId, type: "markdown", text: expectString(obj.text, "markdown.text") };
    case "link":
      assertOnlyKeys(obj, new Set(["id", "type", "text", "url"]), "uiNode.link");
      return { id: nodeId, type: "link", text: expectString(obj.text, "link.text"), url: expectString(obj.url, "link.url") };
    case "column":
    case "row":
      assertOnlyKeys(obj, new Set(["id", "type", "children", "gap"]), `uiNode.${obj.type}`);
      if (!Array.isArray(obj.children)) throw new Error("Invalid children");
      return {
        id: nodeId,
        type: obj.type,
        children: obj.children.map((child) => parseUiNodeInner(child, ids)),
        gap: obj.gap === undefined ? 0 : expectCells(obj.gap, "gap"),
      };
    case "panel":
      assertOnlyKeys(obj, new Set(["id", "type", "title", "child"]), "uiNode.panel");
      return {
        id: nodeId,
        type: "panel",
        title: obj.title === undefined ? "" : expectString(obj.title, "panel.title"),
        child: parseUiNodeInner(obj.child, ids),
      };
    case "scroll":
      assertOnlyKeys(obj, new Set(["id", "type", "child", "height"]), "uiNode.scroll");
      return {
        id: nodeId,
        type: "scroll",
        child: parseUiNodeInner(obj.child, ids),
        height: expectCells(obj.height, "scroll.height"),
      };
    case "spacer":
      assertOnlyKeys(obj, new Set(["id", "type", "height"]), "uiNode.spacer");
      return { id: nodeId, type: "spacer", height: obj.height === undefined ? 1 : expectCells(obj.height, "spacer.height") };
    case "select":
      assertOnlyKeys(obj, new Set(["id", "type", "options", "initialSelected"]), "uiNode.select");
      return {
        id: nodeId,
        type: "select",
        options: expectStringArray(obj.options, "select.options"),
        initialSelected: obj.initialSelected === undefined ? 0 : expectInt(obj.initialSelected, "initialSelected"),
      };
    case "multiSelect":
      assertOnlyKeys(obj, new Set(["id", "type", "request"]), "uiNode.multiSelect");
      return { id: nodeId, type: "multiSelect", request: uiMultiSelectRequestSchema.parse(obj.request) };
    case "input":
      assertOnlyKeys(obj, new Set(["id", "type", "initialValue", "placeholder", "completions"]), "uiNode.input");
      return {
        id: nodeId,
        type: "input",
        initialValue: obj.initialValue === undefined ? "" : expectString(obj.initialValue, "initialValue"),
        placeholder: obj.placeholder === undefined ? "" : expectString(obj.placeholder, "placeholder"),
        completions: parseCompletions(obj.completions),
      };
    case "editor":
      assertOnlyKeys(obj, new Set(["id", "type", "initialValue", "placeholder", "height", "completions"]), "uiNode.editor");
      return {
        id: nodeId,
        type: "editor",
        initialValue: obj.initialValue === undefined ? "" : expectString(obj.initialValue, "initialValue"),
        placeholder: obj.placeholder === undefined ? "" : expectString(obj.placeholder, "placeholder"),
        height: obj.height === undefined ? 6 : expectCells(obj.height, "editor.height"),
        completions: parseCompletions(obj.completions),
      };
    case "button":
      assertOnlyKeys(obj, new Set(["id", "type", "text"]), "uiNode.button");
      return { id: nodeId, type: "button", text: expectString(obj.text, "button.text") };
    case "progress":
      assertOnlyKeys(obj, new Set(["id", "type", "text"]), "uiNode.progress");
      return { id: nodeId, type: "progress", text: expectString(obj.text, "progress.text") };
    case "image":
      assertOnlyKeys(obj, new Set(["id", "type", "data", "mimeType", "alt", "width", "height"]), "uiNode.image");
      return {
        id: nodeId,
        type: "image",
        data: expectString(obj.data, "image.data"),
        mimeType: expectString(obj.mimeType, "image.mimeType"),
        alt: expectString(obj.alt, "image.alt"),
        width: expectCells(obj.width, "image.width"),
        height: expectCells(obj.height, "image.height"),
      };
    default:
      throw new Error(`Invalid uiNode.type: ${String(obj.type)}`);
  }
}

export const uiNodeSchema = createGuard<UiNode>((value) => parseUiNodeInner(value, new Set()));

export type Placement = "header" | "aboveEditor" | "belowEditor" | "footer" | "editor" | "overlay";
export type UiOverlayPosition = { type: "cells" | "percent"; value: number };
export type UiOverlayAnchor = "top-left" | "top-center" | "top-right" | "left-center" | "center" | "right-center" | "bottom-left" | "bottom-center" | "bottom-right";
export interface UiOverlayOptions {
  width?: number; maxHeight?: number; modal?: boolean; anchor?: UiOverlayAnchor;
  offsetX?: number; offsetY?: number; row?: UiOverlayPosition; col?: UiOverlayPosition;
  margin?: { top: number; right: number; bottom: number; left: number };
  hidden?: boolean; nonCapturing?: boolean;
}
export interface UiRegion { id: string; placement: Placement; root: UiNode; overlay?: UiOverlayOptions }

export interface UiSnapshot {
  columns: number;
  rows: number;
  editorText: string;
  toolsExpanded: boolean;
  isRunning: boolean;
  transcript: { index: number; fingerprint: string; payload: Record<string, unknown> }[];
  transcriptWidth: number;
  areas: { placement: Placement; row: number; column: number; width: number; height: number }[];
  regions: { owner: string; regionId: string; focused: boolean; bounds: { row: number; col: number; width: number; height: number } | null }[];
  presentationPreferences?: PresentationPreferences;
}

function expectFiniteNumber(value: unknown, label: string): number {
  if (typeof value !== "number" || !Number.isFinite(value)) {
    throw new Error(`Invalid ${label}: expected finite number`);
  }
  return value;
}

function expectOptionalArray<T>(value: unknown, label: string): T[] {
  if (value === undefined) return [];
  if (!Array.isArray(value)) {
    throw new Error(`Invalid ${label}: expected array`);
  }
  return value as T[];
}

const MOUSE_EVENT_TYPES = new Set<string>(["press", "release", "move", "drag", "click", "wheel"]);
const MOUSE_BUTTONS = new Set<string>(["left", "middle", "right", "none"]);

function parseUiMouseEvent(value: unknown): UiMouseEvent {
  const obj = expectRecord(value, "uiMouseEvent");
  if (typeof obj.type !== "string" || !MOUSE_EVENT_TYPES.has(obj.type)) {
    throw new Error("Invalid uiMouseEvent.type");
  }
  if (typeof obj.button !== "string" || !MOUSE_BUTTONS.has(obj.button)) {
    throw new Error("Invalid uiMouseEvent.button");
  }
  if (obj.wheelDelta !== undefined && obj.wheelDelta !== null) {
    expectFiniteNumber(obj.wheelDelta, "uiMouseEvent.wheelDelta");
  }
  if (obj.clickCount !== undefined && obj.clickCount !== null) {
    expectFiniteNumber(obj.clickCount, "uiMouseEvent.clickCount");
  }
  return {
    type: obj.type as UiMouseEvent["type"],
    button: obj.button as UiMouseEvent["button"],
    x: expectFiniteNumber(obj.x, "uiMouseEvent.x"),
    y: expectFiniteNumber(obj.y, "uiMouseEvent.y"),
    screenX: expectFiniteNumber(obj.screenX, "uiMouseEvent.screenX"),
    screenY: expectFiniteNumber(obj.screenY, "uiMouseEvent.screenY"),
    width: expectFiniteNumber(obj.width, "uiMouseEvent.width"),
    height: expectFiniteNumber(obj.height, "uiMouseEvent.height"),
    shift: expectBoolean(obj.shift, "uiMouseEvent.shift"),
    alt: expectBoolean(obj.alt, "uiMouseEvent.alt"),
    ctrl: expectBoolean(obj.ctrl, "uiMouseEvent.ctrl"),
    ...(obj.wheelDelta !== undefined ? { wheelDelta: obj.wheelDelta as number | null } : {}),
    ...(obj.clickCount !== undefined ? { clickCount: obj.clickCount as number | null } : {}),
  };
}

function parseUiInteraction(value: unknown): UiInteraction {
  const inner = expectRecord(value, "uiInteraction");
  switch (inner.type) {
    case "change":
    case "submit":
      return {
        type: inner.type,
        ...(inner.value !== undefined ? { value: inner.value } : {}),
      };
    case "activate":
    case "cancel":
      return { type: inner.type };
    case "shortcut":
      return { type: "shortcut", key: expectString(inner.key, "shortcut.key") };
    case "customInput":
      return { type: "customInput", data: expectString(inner.data, "customInput.data") };
    case "customMouse":
      if (inner.target !== undefined && inner.target !== null) {
        expectInt(inner.target, "customMouse.target");
      }
      return {
        type: "customMouse",
        id: expectFiniteNumber(inner.id, "customMouse.id"),
        instanceId: expectString(inner.instanceId, "customMouse.instanceId"),
        ...(inner.target !== undefined ? { target: inner.target as number | null } : {}),
        event: parseUiMouseEvent(inner.event),
      };
    default:
      throw new Error(`Invalid uiInteraction.type: ${String(inner.type)}`);
  }
}

/** Lightweight O(1) structural guard for Rust-originated `UiSnapshot` frames. */
export const uiSnapshotSchema = createGuard<UiSnapshot>((value) => {
  const obj = expectRecord(value, "uiSnapshot");
  const columns = expectFiniteNumber(obj.columns, "uiSnapshot.columns");
  const rows = expectFiniteNumber(obj.rows, "uiSnapshot.rows");
  const prefs = obj.presentationPreferences !== undefined
    ? presentationPreferencesSchema.parse(obj.presentationPreferences)
    : undefined;
  return {
    columns,
    rows,
    editorText: expectString(obj.editorText, "uiSnapshot.editorText"),
    toolsExpanded: expectBoolean(obj.toolsExpanded, "uiSnapshot.toolsExpanded"),
    isRunning: obj.isRunning === undefined ? false : expectBoolean(obj.isRunning, "uiSnapshot.isRunning"),
    transcript: expectOptionalArray(obj.transcript, "uiSnapshot.transcript"),
    transcriptWidth:
      obj.transcriptWidth === undefined
        ? 0
        : expectFiniteNumber(obj.transcriptWidth, "uiSnapshot.transcriptWidth"),
    areas: expectOptionalArray(obj.areas, "uiSnapshot.areas"),
    regions: expectOptionalArray(obj.regions, "uiSnapshot.regions"),
    ...(prefs !== undefined ? { presentationPreferences: prefs } : {}),
  };
});

export interface UiMouseEvent {
  type: "press" | "release" | "move" | "drag" | "click" | "wheel";
  button: "left" | "middle" | "right" | "none";
  x: number;
  y: number;
  screenX: number;
  screenY: number;
  width: number;
  height: number;
  shift: boolean;
  alt: boolean;
  ctrl: boolean;
  wheelDelta?: number | null;
  clickCount?: number | null;
}

export interface UiMouseResult {
  handled: boolean;
  capture: boolean;
  focus: boolean;
  render?: boolean | null;
  target?: number | null;
  cancelled: boolean;
}

function parseUiMouseResult(value: unknown): UiMouseResult {
  const obj = expectRecord(value, "uiMouseResult");
  assertOnlyKeys(obj, new Set(["handled", "capture", "focus", "render", "target", "cancelled"]), "uiMouseResult");
  if (obj.render !== undefined && obj.render !== null) expectBoolean(obj.render, "mouseResult.render");
  if (obj.target !== undefined && obj.target !== null) expectInt(obj.target, "mouseResult.target");
  return {
    handled: obj.handled === undefined ? false : expectBoolean(obj.handled, "mouseResult.handled"),
    capture: obj.capture === undefined ? false : expectBoolean(obj.capture, "mouseResult.capture"),
    focus: obj.focus === undefined ? false : expectBoolean(obj.focus, "mouseResult.focus"),
    ...(obj.render !== undefined ? { render: obj.render as boolean | null } : {}),
    ...(obj.target !== undefined ? { target: obj.target as number | null } : {}),
    cancelled: obj.cancelled === undefined ? false : expectBoolean(obj.cancelled, "mouseResult.cancelled"),
  };
}

export type UiInteraction =
  | { type: "change"; value?: unknown }
  | { type: "submit"; value?: unknown }
  | { type: "activate" }
  | { type: "cancel" }
  | { type: "shortcut"; key: string }
  | { type: "customInput"; data: string }
  | { type: "customMouse"; id: number; instanceId: string; target?: number | null; event: UiMouseEvent };

export type UiEvent =
  | { type: "hostResult"; id: number; result: string | null; error: string | null; snapshot: UiSnapshot }
  | { type: "refresh"; snapshot: UiSnapshot }
  | { type: "interaction"; regionId: string; nodeId: string; revision: number; event: UiInteraction; snapshot: UiSnapshot }
  | { type: "closed" };
export type UiComponentEvent = Extract<UiEvent, { type: "interaction" }>;

/** Lightweight O(1) structural guard for Rust-originated `UiEvent` frames. */
export const uiEventSchema = createGuard<UiEvent>((value) => {
  const obj = expectRecord(value, "uiEvent");
  switch (obj.type) {
    case "closed":
      return { type: "closed" };
    case "refresh":
      return { type: "refresh", snapshot: uiSnapshotSchema.parse(obj.snapshot) };
    case "hostResult": {
      const id = expectFiniteNumber(obj.id, "hostResult.id");
      if (obj.result !== null && typeof obj.result !== "string") throw new Error("Invalid hostResult.result");
      if (obj.error !== null && typeof obj.error !== "string") throw new Error("Invalid hostResult.error");
      return {
        type: "hostResult",
        id,
        result: obj.result,
        error: obj.error,
        snapshot: uiSnapshotSchema.parse(obj.snapshot),
      };
    }
    case "interaction":
      return {
        type: "interaction",
        regionId: expectString(obj.regionId, "interaction.regionId"),
        nodeId: expectString(obj.nodeId, "interaction.nodeId"),
        revision: expectInt(obj.revision, "interaction.revision"),
        event: parseUiInteraction(obj.event),
        snapshot: uiSnapshotSchema.parse(obj.snapshot),
      };
    default:
      throw new Error(`Invalid uiEvent.type: ${String(obj.type)}`);
  }
});

export type UiAppAction = (typeof APP_ACTIONS)[number];
export type UiHostOperation =
  | { type: "clipboard"; text: string }
  | { type: "externalEditor"; text: string; command?: string | null }
  | { type: "suspend" };

export type UiCommand =
  | {
      channel: "surface";
      command:
        | { type: "wake" }
        | { type: "close" }
        | { type: "focus"; regionId: string; nodeId: string }
        | { type: "unfocus"; regionId: string; target?: { type: "app" } | { type: "region"; regionId: string } | null }
        | { type: "mouseResult"; id: number; result: UiMouseResult };
    }
  | {
      channel: "product";
      command:
        | { type: "appAction"; action: UiAppAction }
        | { type: "editorText"; text: string; append: boolean }
        | { type: "toolsExpanded"; expanded: boolean }
        | { type: "title"; title: string }
        | { type: "theme"; name: string }
        | { type: "progress"; active: boolean }
        | { type: "programStatus"; state: string; text?: string | null; progress?: number | null }
        | { type: "submit"; text: string };
    }
  | { channel: "host"; command: { id: number; operation: UiHostOperation } };

function parseHostOperation(value: unknown): UiHostOperation {
  const op = expectRecord(value, "uiHostOperation");
  switch (op.type) {
    case "clipboard":
      assertOnlyKeys(op, new Set(["type", "text"]), "hostOperation.clipboard");
      return { type: "clipboard", text: expectString(op.text, "clipboard.text") };
    case "externalEditor":
      assertOnlyKeys(op, new Set(["type", "text", "command"]), "hostOperation.externalEditor");
      if (op.command !== undefined && op.command !== null) expectString(op.command, "externalEditor.command");
      return {
        type: "externalEditor",
        text: expectString(op.text, "externalEditor.text"),
        ...(op.command !== undefined ? { command: op.command as string | null } : {}),
      };
    case "suspend":
      assertOnlyKeys(op, new Set(["type"]), "hostOperation.suspend");
      return { type: "suspend" };
    default:
      throw new Error(`Invalid hostOperation.type: ${String(op.type)}`);
  }
}

export const uiCommandSchema = createGuard<UiCommand>((value) => {
  const env = expectRecord(value, "uiCommand");
  assertOnlyKeys(env, new Set(["channel", "command"]), "uiCommand");
  const cmd = expectRecord(env.command, "uiCommand.command");
  if (env.channel === "surface") {
    switch (cmd.type) {
      case "wake":
      case "close":
        assertOnlyKeys(cmd, new Set(["type"]), `surface.${cmd.type}`);
        return { channel: "surface", command: { type: cmd.type } };
      case "focus":
        assertOnlyKeys(cmd, new Set(["type", "regionId", "nodeId"]), "surface.focus");
        return {
          channel: "surface",
          command: { type: "focus", regionId: expectString(cmd.regionId, "regionId"), nodeId: expectString(cmd.nodeId, "nodeId") },
        };
      case "unfocus": {
        assertOnlyKeys(cmd, new Set(["type", "regionId", "target"]), "surface.unfocus");
        let target: { type: "app" } | { type: "region"; regionId: string } | null | undefined;
        if (cmd.target === null) target = null;
        else if (cmd.target !== undefined) {
          const t = expectRecord(cmd.target, "unfocus.target");
          if (t.type === "app") {
            assertOnlyKeys(t, new Set(["type"]), "unfocus.target.app");
            target = { type: "app" };
          } else if (t.type === "region") {
            assertOnlyKeys(t, new Set(["type", "regionId"]), "unfocus.target.region");
            target = { type: "region", regionId: expectString(t.regionId, "target.regionId") };
          } else {
            throw new Error(`Invalid unfocus target: ${String(t.type)}`);
          }
        }
        return {
          channel: "surface",
          command: {
            type: "unfocus",
            regionId: expectString(cmd.regionId, "regionId"),
            ...(target !== undefined ? { target } : {}),
          },
        };
      }
      case "mouseResult":
        assertOnlyKeys(cmd, new Set(["type", "id", "result"]), "surface.mouseResult");
        return {
          channel: "surface",
          command: { type: "mouseResult", id: expectInt(cmd.id, "mouseResult.id"), result: parseUiMouseResult(cmd.result) },
        };
      default:
        throw new Error(`Invalid surface command: ${String(cmd.type)}`);
    }
  }
  if (env.channel === "product") {
    switch (cmd.type) {
      case "appAction": {
        assertOnlyKeys(cmd, new Set(["type", "action"]), "product.appAction");
        const action = expectString(cmd.action, "appAction.action");
        if (!APP_ACTION_SET.has(action)) throw new Error(`Invalid appAction: ${action}`);
        return { channel: "product", command: { type: "appAction", action: action as UiAppAction } };
      }
      case "editorText":
        assertOnlyKeys(cmd, new Set(["type", "text", "append"]), "product.editorText");
        return {
          channel: "product",
          command: { type: "editorText", text: expectString(cmd.text, "text"), append: expectBoolean(cmd.append, "append") },
        };
      case "toolsExpanded":
        assertOnlyKeys(cmd, new Set(["type", "expanded"]), "product.toolsExpanded");
        return { channel: "product", command: { type: "toolsExpanded", expanded: expectBoolean(cmd.expanded, "expanded") } };
      case "title":
        assertOnlyKeys(cmd, new Set(["type", "title"]), "product.title");
        return { channel: "product", command: { type: "title", title: expectString(cmd.title, "title") } };
      case "theme":
        assertOnlyKeys(cmd, new Set(["type", "name"]), "product.theme");
        return { channel: "product", command: { type: "theme", name: expectString(cmd.name, "name") } };
      case "progress":
        assertOnlyKeys(cmd, new Set(["type", "active"]), "product.progress");
        return { channel: "product", command: { type: "progress", active: expectBoolean(cmd.active, "active") } };
      case "programStatus":
        assertOnlyKeys(cmd, new Set(["type", "state", "text", "progress"]), "product.programStatus");
        if (cmd.text !== undefined && cmd.text !== null) expectString(cmd.text, "programStatus.text");
        if (cmd.progress !== undefined && cmd.progress !== null) expectInt(cmd.progress, "programStatus.progress", 0, 255);
        return {
          channel: "product",
          command: {
            type: "programStatus",
            state: expectString(cmd.state, "programStatus.state"),
            ...(cmd.text !== undefined ? { text: cmd.text as string | null } : {}),
            ...(cmd.progress !== undefined ? { progress: cmd.progress as number | null } : {}),
          },
        };
      case "submit":
        assertOnlyKeys(cmd, new Set(["type", "text"]), "product.submit");
        return { channel: "product", command: { type: "submit", text: expectString(cmd.text, "submit.text") } };
      default:
        throw new Error(`Invalid product command: ${String(cmd.type)}`);
    }
  }
  if (env.channel === "host") {
    assertOnlyKeys(cmd, new Set(["id", "operation"]), "host.command");
    return {
      channel: "host",
      command: { id: expectInt(cmd.id, "host.id"), operation: parseHostOperation(cmd.operation) },
    };
  }
  throw new Error(`Invalid uiCommand.channel: ${String(env.channel)}`);
});
