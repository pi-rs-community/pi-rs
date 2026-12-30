//! Lightweight `Environment` metadata readers replacing `pi-workspace` and `pi-coding-tools`.

use std::path::PathBuf;

use pi_core::Environment;
use serde::Deserialize;

const WORKSPACE_METADATA_KEY: &str = "pi-rs.workspace";
const AGENT_DIR_ENV_KEY: &str = "pi-rs.agent-dir";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WorkspaceExecutionDir {
    execution_dir: PathBuf,
}

pub(crate) fn agent_dir(env: &Environment) -> Option<PathBuf> {
    env.metadata::<PathBuf>(AGENT_DIR_ENV_KEY).ok().flatten()
}

pub(crate) fn cwd(env: &Environment) -> Option<PathBuf> {
    let raw = env.metadata_raw(WORKSPACE_METADATA_KEY)?;
    serde_json::from_str::<WorkspaceExecutionDir>(raw.get())
        .ok()
        .map(|ws| ws.execution_dir)
}

pub(crate) fn require_cwd(env: &Environment) -> Result<PathBuf, &'static str> {
    cwd(env).ok_or("coding workspace is not attached to the active environment")
}
