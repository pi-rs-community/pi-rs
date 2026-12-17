import { execFile } from "node:child_process";
import { realpath } from "node:fs/promises";
import { join } from "node:path";
import { promisify } from "node:util";

import { sha256File } from "./artifacts.mjs";
import { createProductDriver } from "./product.mjs";

const execFileAsync = promisify(execFile);

async function defaultBuildRustCli(repositoryRoot) {
  await execFileAsync("cargo", ["build", "--locked", "-p", "pi-cli"], {
    cwd: repositoryRoot,
  });
}

export async function resolveRustCliPath({
  repositoryRoot,
  env = process.env,
  build = defaultBuildRustCli,
}) {
  const configured = env.PI_CONFORMANCE_RUST_BIN?.trim();
  if (configured) {
    try {
      return await realpath(configured);
    } catch (error) {
      throw new Error(
        `PI_CONFORMANCE_RUST_BIN points to an unreadable path (${configured}): ${error.message}`,
      );
    }
  }
  await build(repositoryRoot);
  const binaryName = process.platform === "win32" ? "pi.exe" : "pi";
  return realpath(join(repositoryRoot, "target", "debug", binaryName));
}

export async function createRustStandaloneDriver({ repositoryRoot, rustCli }) {
  return createProductDriver({
    endpoint: "rust-standalone",
    sourceRoot: repositoryRoot,
    launch: "direct",
    artifact: rustCli,
    publicArgvPrefix: ["<rust-cli>"],
  });
}

export async function resolveRustStandaloneDriver({
  repositoryRoot,
  env = process.env,
  build = defaultBuildRustCli,
}) {
  const path = await resolveRustCliPath({ repositoryRoot, env, build });
  return createRustStandaloneDriver({
    repositoryRoot,
    rustCli: { path, sha256: await sha256File(path) },
  });
}
