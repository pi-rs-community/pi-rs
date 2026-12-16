const PI_PACKAGE_SCOPES = [
  "@earendil-works",
  "@mariozechner",
] as const;

const PI_COMPATIBILITY_ENTRYPOINTS = [
  "pi-coding-agent",
  "pi-agent-core",
  "pi-ai/providers/all",
  "pi-ai/compat",
  "pi-ai/oauth",
  "pi-ai",
] as const;

const TYPEBOX_PACKAGE_NAMES = ["typebox", "@sinclair/typebox"] as const;
const TYPEBOX_PACKAGE_SUBPATHS = [
  "/compile",
  "/error",
  "/format",
  "/guard",
  "/schema",
  "/system",
  "/type",
  "/value",
  "",
] as const;

export type LazyModule = object | (() => object);

export interface CompatibilityModules {
  pi: LazyModule;
  tui: LazyModule;
}

function memoizeModule(source: LazyModule): () => object {
  if (typeof source !== "function") return () => source;
  let cached: object | undefined;
  return () => {
    if (cached !== undefined) return cached;
    const loaded = source();
    cached = loaded;
    return loaded;
  };
}

/** Resolves extension peers to the runtimes owned by the host. */
export class CompatibilityResolver {
  readonly aliases: Readonly<Record<string, string>>;
  readonly virtualModules: Readonly<Record<string, object>>;

  constructor(require: NodeRequire, modules: CompatibilityModules) {
    // Share host SDK helpers so callbacks retain the owning generation context.
    // Virtual modules are defined as memoized getters so heavy compatibility
    // modules (typebox, pi-tui) are only loaded if an extension actually
    // imports one of these packages at runtime.
    const getPi = memoizeModule(modules.pi);
    const getTui = memoizeModule(modules.tui);
    const virtualModules: Record<string, object> = Object.create(null) as Record<string, object>;
    const defineVirtual = (specifier: string, getter: () => object): void => {
      Object.defineProperty(virtualModules, specifier, {
        enumerable: true,
        configurable: false,
        get: getter,
      });
    };

    defineVirtual("@pi-rs/cli", getPi);
    for (const scope of PI_PACKAGE_SCOPES) {
      defineVirtual(`${scope}/pi-tui`, getTui);
      for (const entrypoint of PI_COMPATIBILITY_ENTRYPOINTS) {
        defineVirtual(`${scope}/${entrypoint}`, getPi);
      }
    }
    this.virtualModules = Object.freeze(virtualModules);
    const entries: [string, string][] = [
      ...TYPEBOX_PACKAGE_NAMES.flatMap((packageName) =>
        TYPEBOX_PACKAGE_SUBPATHS.map(
          (subpath): [string, string] => [
            `${packageName}${subpath}`,
            require.resolve(`typebox${subpath}`),
          ],
        ),
      ),
    ];

    // Jiti aliases are prefix mappings. Subpaths must precede package roots or
    // `@sinclair/typebox/value` becomes `<root entry>/value`.
    entries.sort(([left], [right]) => right.length - left.length);
    this.aliases = Object.freeze(Object.fromEntries(entries));
  }
}
