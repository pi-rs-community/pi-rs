import { createRequire } from "node:module";

import type { PiExtensionUI } from "../protocol/api.js";
import type { NativeExtensionContext } from "../protocol/native-types.js";
import { getAgentDir, withAgentDir } from "../shared/agent-dir.js";
import type { ExtensionUI, ExtensionUIOptions, ExtensionUIRegistrationSnapshot } from "../ui/extension-ui.js";

const IS_COMPILED_JS = import.meta.url.endsWith(".js");
const require = createRequire(import.meta.url);

type ExtensionUIConstructor = typeof ExtensionUI;
let cachedExtensionUIClass: ExtensionUIConstructor | undefined;

/**
 * Under `tsx` (running `.ts` sources directly in tests), preload `ExtensionUI`
 * via ESM `import()` so its singleton `@earendil-works/pi-tui` references match
 * test imports. Under compiled Node 22 (`.js`), `require(esm)` shares the same
 * unified ESM module registry and loads `ExtensionUI` synchronously on first use.
 */
export async function preloadExtensionUIIfNeeded(): Promise<void> {
  if (IS_COMPILED_JS || cachedExtensionUIClass) return;
  const mod = await import("../ui/extension-ui.js");
  cachedExtensionUIClass = mod.ExtensionUI;
}

function loadExtensionUIClass(): ExtensionUIConstructor {
  if (!cachedExtensionUIClass) {
    if (!IS_COMPILED_JS) {
      throw new Error("ExtensionUI must be preloaded before synchronous materialization under tsx");
    }
    const mod = require("../ui/extension-ui.js") as { ExtensionUI: ExtensionUIConstructor };
    cachedExtensionUIClass = mod.ExtensionUI;
  }
  return cachedExtensionUIClass;
}

/**
 * Lightweight generation-scoped facade that defers loading `ExtensionUI` and
 * `@earendil-works/pi-tui` until an extension actually accesses interactive UI,
 * shortcuts, or custom transcript renderers.
 */
export class LazyExtensionUI {
  readonly #agentDir: string;
  readonly #options: ExtensionUIOptions;
  readonly #extraThemePaths: string[];
  #instance?: ExtensionUI;
  #boundNative?: NativeExtensionContext;
  #retired = false;

  constructor(options: ExtensionUIOptions = {}) {
    this.#agentDir = options.agentDir ?? getAgentDir();
    this.#extraThemePaths = [...(options.extraThemePaths ?? [])];
    this.#options = {
      ...options,
      agentDir: this.#agentDir,
      extraThemePaths: this.#extraThemePaths,
    };
  }

  run<T>(callback: () => T): T {
    return withAgentDir(this.#agentDir, callback);
  }

  get nativeContext(): NativeExtensionContext | undefined {
    return this.#instance ? this.#instance.nativeContext : this.#boundNative;
  }

  setExtraThemePaths(paths: readonly string[]): void {
    if (this.#instance) {
      this.#instance.setExtraThemePaths(paths);
      return;
    }
    const seen = new Set(this.#extraThemePaths);
    for (const candidate of paths) {
      if (candidate && !seen.has(candidate)) {
        seen.add(candidate);
        this.#extraThemePaths.push(candidate);
      }
    }
  }

  bind(native: NativeExtensionContext): void {
    if (this.#retired) throw new Error("Extension UI generation retired");
    this.#boundNative = native;
    this.#instance?.bind(native);
  }

  activate(): void {
    this.#instance?.activate();
  }

  retire(): void {
    this.#retired = true;
    this.#instance?.retire();
  }

  forContext(signal: AbortSignal): PiExtensionUI {
    return this.#materialize().forContext(signal);
  }

  registerShortcut(key: string, handler: () => Promise<void>): void {
    this.#materialize().registerShortcut(key, handler);
  }

  snapshotRegistrations(): ExtensionUIRegistrationSnapshot | undefined {
    return this.#instance?.snapshotRegistrations();
  }

  restoreRegistrations(snapshot: ExtensionUIRegistrationSnapshot | undefined): void {
    if (!this.#instance) return;
    if (snapshot) {
      this.#instance.restoreRegistrations(snapshot);
    } else {
      this.#instance.clearRegistrations();
    }
  }

  get transcript(): ExtensionUI["transcript"] {
    return this.#materialize().transcript;
  }

  #materialize(): ExtensionUI {
    if (this.#retired) throw new Error("Extension UI generation retired");
    if (!this.#instance) {
      const ExtensionUIClass = loadExtensionUIClass();
      const instance = new ExtensionUIClass({
        ...this.#options,
        extraThemePaths: this.#extraThemePaths,
      });
      if (this.#boundNative) {
        instance.bind(this.#boundNative);
      }
      this.#instance = instance;
    }
    return this.#instance;
  }
}
