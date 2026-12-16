//! Wire projection helpers translating domain-neutral [`pi_core::Environment`]
//! metadata and raw session headers into the JavaScript extension protocol shape.
//!
//! Keeps `pi-js-plugin` free of direct Coding crate dependencies while preserving
//! byte-compatible `cwd`, `workspace`, `sessionCwd`, and `isProjectTrusted` fields
//! for `packages/pi`.

use std::sync::{Arc, LazyLock, Mutex};

use pi_core::Environment;
use serde_json::value::RawValue;
use serde_json::{Value, json};

/// Durable/runtime environment metadata key storing the serialized workspace spec.
pub const WORKSPACE_METADATA_KEY: &str = "pi-rs.workspace";

/// Runtime-only environment metadata key storing the Coding host's project trust flag.
pub const PROJECT_TRUSTED_ENV_KEY: &str = "pi-rs.project-trusted";

/// Cached JS wire projection of [`WORKSPACE_METADATA_KEY`] containing both the
/// projected `executionDir` string (`cwd`) and the stripped `WorkspaceSpec` JSON value.
#[derive(Clone)]
pub(crate) struct ProjectedEnvWorkspace {
    pub(crate) cwd: Arc<str>,
    pub(crate) workspace: Value,
}

const WORKSPACE_PROJECTION_CACHE_CAP: usize = 8;

static EMPTY_WORKSPACE_PROJECTION: LazyLock<ProjectedEnvWorkspace> =
    LazyLock::new(|| ProjectedEnvWorkspace {
        cwd: Arc::from(""),
        workspace: json!({
            "roots": [],
            "primaryRootId": "",
            "executionDir": "",
        }),
    });

type WorkspaceProjectionCacheEntry = (Arc<RawValue>, ProjectedEnvWorkspace);

static WORKSPACE_PROJECTION_CACHE: LazyLock<Mutex<Vec<WorkspaceProjectionCacheEntry>>> =
    LazyLock::new(|| Mutex::new(Vec::with_capacity(WORKSPACE_PROJECTION_CACHE_CAP)));

fn parse_workspace_projection(raw: &RawValue) -> ProjectedEnvWorkspace {
    if let Ok(mut value) = serde_json::from_str::<Value>(raw.get()) {
        let cwd = value
            .get("executionDir")
            .and_then(Value::as_str)
            .map(Arc::<str>::from)
            .unwrap_or_else(|| Arc::from(""));
        if let Some(object) = value.as_object_mut() {
            object.remove("schemaVersion");
        }
        return ProjectedEnvWorkspace {
            cwd,
            workspace: value,
        };
    }
    EMPTY_WORKSPACE_PROJECTION.clone()
}

/// Projects `env`'s workspace metadata into both `cwd` and the JS `WorkspaceSpec`
/// JSON shape in a single cached lookup.
pub(crate) fn env_workspace_projection(env: &Environment) -> ProjectedEnvWorkspace {
    let Some(raw) = env.metadata_raw(WORKSPACE_METADATA_KEY) else {
        return EMPTY_WORKSPACE_PROJECTION.clone();
    };
    {
        let cache = WORKSPACE_PROJECTION_CACHE
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some((_, projected)) = cache
            .iter()
            .rev()
            .find(|(cached, _)| Arc::ptr_eq(cached, raw) || cached.get() == raw.get())
        {
            return projected.clone();
        }
    }
    let projected = parse_workspace_projection(raw.as_ref());
    let mut cache = WORKSPACE_PROJECTION_CACHE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !cache
        .iter()
        .any(|(cached, _)| Arc::ptr_eq(cached, raw) || cached.get() == raw.get())
    {
        if cache.len() >= WORKSPACE_PROJECTION_CACHE_CAP {
            cache.remove(0);
        }
        cache.push((Arc::clone(raw), projected.clone()));
    }
    projected
}

/// Projects `env`'s workspace metadata into the JS `WorkspaceSpec` JSON shape
/// (`{ roots, primaryRootId, executionDir }`), falling back to an empty virtual shape
/// when no Coding workspace metadata is attached.
pub(crate) fn env_workspace_value(env: &Environment) -> Value {
    env_workspace_projection(env).workspace
}

/// Projects `env`'s execution directory (`executionDir`) string for JS callbacks.
pub(crate) fn env_cwd_string(env: &Environment) -> String {
    env_workspace_projection(env).cwd.to_string()
}

/// Projects `env`'s runtime project-trust flag (`false` when absent).
pub(crate) fn env_project_trusted(env: &Environment) -> bool {
    env.metadata::<bool>(PROJECT_TRUSTED_ENV_KEY)
        .ok()
        .flatten()
        .unwrap_or(false)
}

/// Extracts the top-level `"cwd"` wire field from a raw Pi v4 session header.
pub(crate) fn header_cwd_string(raw_header: &RawValue) -> String {
    serde_json::from_str::<Value>(raw_header.get())
        .ok()
        .and_then(|value| value.get("cwd").and_then(Value::as_str).map(str::to_owned))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projects_workspace_cwd_and_trust_from_environment_metadata() {
        let env = Environment::builder()
            .metadata(
                WORKSPACE_METADATA_KEY,
                &json!({
                    "schemaVersion": 1,
                    "roots": [{"id": "primary", "label": "app", "path": "/app", "ownership": "external"}],
                    "primaryRootId": "primary",
                    "executionDir": "/app",
                }),
            )
            .unwrap()
            .metadata(PROJECT_TRUSTED_ENV_KEY, &true)
            .unwrap()
            .build();

        assert_eq!(env_cwd_string(&env), "/app");
        assert!(env_project_trusted(&env));
        let workspace = env_workspace_value(&env);
        assert_eq!(workspace["executionDir"], "/app");
        assert!(workspace.get("schemaVersion").is_none());
    }

    #[test]
    fn empty_environment_and_pure_header_fall_back_cleanly() {
        let env = Environment::empty();
        assert_eq!(env_cwd_string(&env), "");
        assert!(!env_project_trusted(&env));
        assert_eq!(
            env_workspace_value(&env),
            json!({"roots": [], "primaryRootId": "", "executionDir": ""})
        );

        let header =
            serde_json::value::to_raw_value(&json!({"kind": "header", "cwd": "/repo"})).unwrap();
        assert_eq!(header_cwd_string(&header), "/repo");
    }
}
