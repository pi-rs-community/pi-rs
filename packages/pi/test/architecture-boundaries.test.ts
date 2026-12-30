import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import { dirname, join, normalize, relative } from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { parseHostOperation } from "../src/protocol/extension.js";
import { presentationSchema } from "../src/protocol/presentation.js";
import { uiEventSchema, uiSnapshotSchema, type UiMultiSelectRequest } from "../src/protocol/ui-frame.js";
import { withAgentDir } from "../src/shared/agent-dir.js";
import { ExtensionUI } from "../src/ui/extension-ui.js";
import { createInactiveExtensionUI } from "../src/ui/inactive-ui.js";

const SRC_ROOT = fileURLToPath(new URL("../src/", import.meta.url));

type Layer = "shared" | "protocol" | "ui" | "compat" | "runtime" | "host" | "root";

interface ModuleImports {
  staticInternal: string[];
  runtimeStaticInternal: string[];
  dynamicInternal: string[];
  staticExternal: string[];
  runtimeStaticExternal: string[];
}

function collectSourceFiles(directory: string): string[] {
  const results: string[] = [];
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const fullPath = join(directory, entry.name);
    if (entry.isDirectory()) {
      results.push(...collectSourceFiles(fullPath));
    } else if (entry.name.endsWith(".ts")) {
      results.push(fullPath);
    }
  }
  return results.sort();
}

function layerOf(relPath: string): Layer {
  const top = relPath.split("/")[0];
  if (
    top === "shared"
    || top === "protocol"
    || top === "ui"
    || top === "compat"
    || top === "runtime"
    || top === "host"
  ) {
    return top;
  }
  return "root";
}

function resolveInternal(fromRel: string, specifier: string): string {
  const normalized = normalize(join(dirname(fromRel), specifier.replace(/\.js$/, ".ts"))).replaceAll("\\", "/");
  return normalized;
}

function parseModuleImports(relPath: string, source: string): ModuleImports {
  const staticInternal: string[] = [];
  const runtimeStaticInternal: string[] = [];
  const dynamicInternal: string[] = [];
  const staticExternal: string[] = [];
  const runtimeStaticExternal: string[] = [];

  // Match static import / export-from statements (including multiline and `import type`).
  const staticRe = /(?:^|\n)\s*(?:import|export)\s+(type\s+)?(?:[\s\S]*?\s+from\s+)?["']([^"']+)["']/g;
  let match: RegExpExecArray | null;
  while ((match = staticRe.exec(source)) !== null) {
    const isTypeOnly = Boolean(match[1]);
    const spec = match[2];
    if (!spec) continue;
    if (spec.startsWith(".")) {
      const resolved = resolveInternal(relPath, spec);
      staticInternal.push(resolved);
      if (!isTypeOnly) runtimeStaticInternal.push(resolved);
    } else {
      staticExternal.push(spec);
      if (!isTypeOnly) runtimeStaticExternal.push(spec);
    }
  }

  // Match inline type imports (`import("./foo.js")`) and runtime dynamic `import(...)`.
  const dynamicRe = /\bimport\(\s*["']([^"']+)["']\s*\)/g;
  while ((match = dynamicRe.exec(source)) !== null) {
    const spec = match[1];
    if (!spec) continue;
    if (spec.startsWith(".")) dynamicInternal.push(resolveInternal(relPath, spec));
  }

  return {
    staticInternal: [...new Set(staticInternal)],
    runtimeStaticInternal: [...new Set(runtimeStaticInternal)],
    dynamicInternal: [...new Set(dynamicInternal)],
    staticExternal: [...new Set(staticExternal)],
    runtimeStaticExternal: [...new Set(runtimeStaticExternal)],
  };
}

function loadSourceGraph(): Map<string, ModuleImports> {
  const graph = new Map<string, ModuleImports>();
  for (const fullPath of collectSourceFiles(SRC_ROOT)) {
    const relPath = relative(SRC_ROOT, fullPath).replaceAll("\\", "/");
    graph.set(relPath, parseModuleImports(relPath, readFileSync(fullPath, "utf8")));
  }
  return graph;
}

function transitiveStaticDeps(
  graph: Map<string, ModuleImports>,
  start: string,
  runtimeOnly = false,
): { internal: Set<string>; external: Set<string> } {
  const internal = new Set<string>();
  const external = new Set<string>();
  const queue = [start];
  while (queue.length > 0) {
    const current = queue.pop()!;
    const entry = graph.get(current);
    if (!entry) continue;
    const extList = runtimeOnly ? entry.runtimeStaticExternal : entry.staticExternal;
    const intList = runtimeOnly ? entry.runtimeStaticInternal : entry.staticInternal;
    for (const ext of extList) external.add(ext);
    for (const next of intList) {
      if (!internal.has(next)) {
        internal.add(next);
        queue.push(next);
      }
    }
  }
  return { internal, external };
}

test("packages/pi/src has zero circular dependencies across static and dynamic imports", () => {
  const graph = loadSourceGraph();
  assert.ok(graph.size > 0, "expected packages/pi/src modules");

  const visited = new Set<string>();
  const stack = new Set<string>();
  const cycles: string[][] = [];

  function dfs(node: string, trail: string[]): void {
    visited.add(node);
    stack.add(node);
    const entry = graph.get(node);
    if (entry) {
      for (const next of [...entry.staticInternal, ...entry.dynamicInternal]) {
        assert.ok(graph.has(next), `broken internal import ${node} -> ${next}`);
        if (stack.has(next)) {
          cycles.push([...trail.slice(trail.indexOf(next)), next]);
        } else if (!visited.has(next)) {
          dfs(next, [...trail, next]);
        }
      }
    }
    stack.delete(node);
  }

  for (const node of graph.keys()) {
    if (!visited.has(node)) dfs(node, [node]);
  }
  assert.deepEqual(cycles, [], `circular dependencies detected: ${JSON.stringify(cycles)}`);
});

test("packages/pi/src enforces the 6-layer unidirectional dependency DAG", () => {
  const graph = loadSourceGraph();
  const allowedStaticLayers: Record<Layer, ReadonlySet<Layer>> = {
    shared: new Set(["shared"]),
    protocol: new Set(["shared", "protocol"]),
    ui: new Set(["shared", "protocol", "ui"]),
    compat: new Set(["shared", "protocol", "ui", "compat"]),
    runtime: new Set(["shared", "protocol", "ui", "runtime"]),
    host: new Set(["shared", "protocol", "runtime", "host"]),
    root: new Set(["shared", "protocol", "ui", "runtime", "host", "root"]),
  };

  const violations: string[] = [];
  for (const [from, imports] of graph) {
    const fromLayer = layerOf(from);
    for (const to of imports.staticInternal) {
      const toLayer = layerOf(to);
      // Runtime may statically import only the lightweight zero-typebox AgentSession shim.
      if (fromLayer === "runtime" && to === "compat/agent-session.ts") continue;
      if (!allowedStaticLayers[fromLayer].has(toLayer)) {
        violations.push(`${from} (${fromLayer}) -static-> ${to} (${toLayer})`);
      }
    }
    for (const to of imports.dynamicInternal) {
      const toLayer = layerOf(to);
      if (fromLayer === "runtime" && to === "compat/index.ts") continue;
      if (!allowedStaticLayers[fromLayer].has(toLayer)) {
        violations.push(`${from} (${fromLayer}) -dynamic-> ${to} (${toLayer})`);
      }
    }
  }

  assert.deepEqual(violations, [], `layer boundary violations:\n${violations.join("\n")}`);
});

test("cold-start host entrypoints do not eagerly pull compat, typebox, jiti, zod, or pi-tui", () => {
  const graph = loadSourceGraph();

  const bindingDeps = transitiveStaticDeps(graph, "host/native-binding.ts");
  for (const forbidden of ["zod", "jiti", "typebox", "@earendil-works/pi-tui"]) {
    assert.equal(bindingDeps.external.has(forbidden), false, `native-binding.ts must not statically depend on ${forbidden}`);
  }
  assert.equal(
    [...bindingDeps.internal].some((dep) => dep.startsWith("compat/") || dep.startsWith("ui/") || dep.startsWith("runtime/")),
    false,
    `native-binding.ts must depend only on shared/ and protocol/native-types.ts; got ${[...bindingDeps.internal].join(", ")}`,
  );

  // CLI entrypoint (`bin/pi.ts` -> `host/node-host.ts`) must not eagerly import
  // ExtensionHost, zod, pi-tui, jiti, or typebox at runtime before a JS extension is needed.
  const nodeHostRuntimeDeps = transitiveStaticDeps(graph, "host/node-host.ts", true);
  for (const forbidden of ["zod", "jiti", "typebox", "@earendil-works/pi-tui"]) {
    assert.equal(
      nodeHostRuntimeDeps.external.has(forbidden),
      false,
      `host/node-host.ts must not eagerly import ${forbidden} at runtime`,
    );
  }
  assert.equal(
    [...nodeHostRuntimeDeps.internal].some(
      (dep) => dep.startsWith("runtime/") || dep.startsWith("ui/") || dep.startsWith("compat/"),
    ),
    false,
    `host/node-host.ts must lazy-load runtime/, ui/, and compat/ at runtime; got ${[...nodeHostRuntimeDeps.internal].join(", ")}`,
  );

  // ExtensionHost itself must not eagerly pull @earendil-works/pi-tui, jiti, typebox,
  // ui/extension-ui.ts, or compat/index.ts until an extension uses them.
  const extensionHostRuntimeDeps = transitiveStaticDeps(graph, "runtime/extension-host.ts", true);
  for (const forbidden of ["jiti", "typebox", "@earendil-works/pi-tui"]) {
    assert.equal(
      extensionHostRuntimeDeps.external.has(forbidden),
      false,
      `runtime/extension-host.ts must not eagerly import ${forbidden} at runtime`,
    );
  }
  assert.equal(
    extensionHostRuntimeDeps.internal.has("ui/extension-ui.ts"),
    false,
    "runtime/extension-host.ts must lazy-load ui/extension-ui.ts",
  );

  const rootDeps = transitiveStaticDeps(graph, "index.ts");
  assert.equal(rootDeps.external.has("jiti"), false, "index.ts must lazy-load jiti");
  assert.equal(rootDeps.external.has("typebox"), false, "index.ts must lazy-load typebox");
  assert.equal(
    [...rootDeps.internal].some((dep) => dep === "compat/index.ts" || dep.startsWith("compat/tools/")),
    false,
    "index.ts must not statically import compat/index.ts or compat/tools/*",
  );
});

test("protocol defaults for agentDir and cwd evaluate lazily at parse time", () => {
  const dynamicAgentDir = "/tmp/pi-rs-lazy-agent-dir-check";
  const parsedGeneration = withAgentDir(dynamicAgentDir, () =>
    parseHostOperation(
      JSON.stringify({
        type: "prepareGeneration",
        request: {
          projectTrusted: false,
          extensionPaths: [],
          mode: "print",
        },
      }),
    ),
  );
  assert.equal(parsedGeneration.type, "prepareGeneration");
  assert.equal(parsedGeneration.request.agentDir, dynamicAgentDir);

  const parsedTrust = withAgentDir(dynamicAgentDir, () =>
    parseHostOperation(
      JSON.stringify({
        type: "evaluateProjectTrust",
        request: {
          extensionPaths: [],
        },
      }),
    ),
  );
  assert.equal(parsedTrust.type, "evaluateProjectTrust");
  assert.equal(parsedTrust.request.agentDir, dynamicAgentDir);
});

test("inactive UI implements multiSelect and ExtensionUI.forContext forwards abort signal to multiSelect", async () => {
  const sampleRequest: UiMultiSelectRequest = {
    title: "Select items",
    options: [],
    actions: [{ id: "apply", key: "x", label: "Apply", enabled: true }],
    categories: [],
    sortModes: [],
    initiallySelected: [],
    initialQuery: "",
    initialActiveCategories: [],
    initialSortMode: 0,
    summaryLines: [],
  };

  const inactive = createInactiveExtensionUI(() => {});
  assert.equal(await inactive.multiSelect(sampleRequest), undefined);

  const ui = new ExtensionUI();
  const controller = new AbortController();
  controller.abort();
  const scoped = ui.forContext(controller.signal);
  assert.equal(await scoped.multiSelect(sampleRequest), undefined);
  ui.retire();
});

test("protocol presentation and ui-frame guards stay zero-zod and reject malformed frames", () => {
  const graph = loadSourceGraph();
  for (const mod of ["protocol/presentation.ts", "protocol/ui-frame.ts"]) {
    const entry = graph.get(mod);
    assert.ok(entry, `expected ${mod} in source graph`);
    assert.equal(entry.staticExternal.includes("zod"), false, `${mod} must not import zod`);
  }

  assert.equal(
    presentationSchema.safeParse({
      frame: { kind: "plain" },
      header: { spans: [{ text: "ok" }] },
    }).success,
    true,
  );
  assert.equal(
    presentationSchema.safeParse({ frame: "invalid", header: {} }).success,
    false,
  );
  assert.equal(
    uiSnapshotSchema.safeParse({ revision: -1 }).success,
    false,
  );
  const validSnapshot = {
    columns: 80,
    rows: 24,
    editorText: "",
    toolsExpanded: false,
    isRunning: false,
    transcript: [],
    transcriptWidth: 80,
    areas: [],
    regions: [],
  };
  assert.equal(uiSnapshotSchema.safeParse(validSnapshot).success, true);
  assert.equal(
    uiSnapshotSchema.safeParse({ ...validSnapshot, columns: Number.NaN }).success,
    false,
  );
  assert.equal(
    uiSnapshotSchema.safeParse({ ...validSnapshot, rows: Number.POSITIVE_INFINITY }).success,
    false,
  );
  assert.equal(
    uiSnapshotSchema.safeParse({ ...validSnapshot, transcriptWidth: Number.NaN }).success,
    false,
  );
  assert.equal(
    uiSnapshotSchema.safeParse({ ...validSnapshot, transcript: "not-an-array" }).success,
    false,
  );
  assert.equal(
    uiSnapshotSchema.safeParse({
      ...validSnapshot,
      presentationPreferences: { density: null },
    }).success,
    false,
  );
  assert.equal(uiEventSchema.safeParse({ type: "closed" }).success, true);
  assert.equal(uiEventSchema.safeParse({ type: "viewport" }).success, false);
  assert.equal(
    uiEventSchema.safeParse({
      type: "hostResult",
      id: Number.NaN,
      result: "ok",
      error: null,
      snapshot: validSnapshot,
    }).success,
    false,
  );
  assert.equal(
    uiEventSchema.safeParse({
      type: "interaction",
      regionId: "r1",
      nodeId: "n1",
      revision: 1,
      event: { type: "unknownInteraction" },
      snapshot: validSnapshot,
    }).success,
    false,
  );
  assert.equal(
    uiEventSchema.safeParse({
      type: "interaction",
      regionId: "r1",
      nodeId: "n1",
      revision: 1,
      event: { type: "shortcut" },
      snapshot: validSnapshot,
    }).success,
    false,
  );
  assert.equal(
    uiEventSchema.safeParse({
      type: "interaction",
      regionId: "r1",
      nodeId: "n1",
      revision: 1,
      event: { type: "shortcut", key: "ctrl+p" },
      snapshot: validSnapshot,
    }).success,
    true,
  );
});
