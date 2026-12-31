use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use pi_coding_tools::support::{execution, json_value, resolve_to_cwd};
use pi_core::{ToolCallId, ToolResult, ToolSpec};
use pi_plugin::{Tool, ToolContext, ToolError, ToolUpdateSink};
use pi_workspace::{CodingContextExt, WorkspaceSnapshot, attach_coding_environment};
use serde_json::{Value, value::RawValue};

use crate::config::canonical_or_lexical;

/// Enforces workspace root path resolution and optional symlink-safe root confinement.
#[derive(Debug, Clone)]
pub struct WorkspacePathGuard {
    explicit_snapshot: Option<WorkspaceSnapshot>,
    confine_to_roots: bool,
}

impl WorkspacePathGuard {
    pub fn new(snapshot: WorkspaceSnapshot, confine_to_roots: bool) -> Self {
        Self {
            explicit_snapshot: Some(snapshot),
            confine_to_roots,
        }
    }

    pub fn from_optional(
        explicit_snapshot: Option<WorkspaceSnapshot>,
        confine_to_roots: bool,
    ) -> Self {
        Self {
            explicit_snapshot,
            confine_to_roots,
        }
    }

    pub fn explicit_snapshot(&self) -> Option<&WorkspaceSnapshot> {
        self.explicit_snapshot.as_ref()
    }

    pub fn is_confined(&self) -> bool {
        self.confine_to_roots
    }

    /// Validates `requested` against `active_snapshot` when `confine_to_roots` is active.
    pub fn check_path_in(
        &self,
        active_snapshot: &WorkspaceSnapshot,
        requested: &str,
    ) -> Result<PathBuf, ToolError> {
        let lexical = resolve_to_cwd(active_snapshot.cwd(), requested)?;
        if !self.confine_to_roots {
            return Ok(lexical);
        }

        let effective = resolve_canonical_with_nonexistent_tail(&lexical)?;
        let allowed_roots: Vec<PathBuf> = active_snapshot
            .roots()
            .iter()
            .map(|root| canonical_or_lexical(&root.path))
            .collect();

        if allowed_roots.iter().any(|root| effective.starts_with(root)) {
            Ok(effective)
        } else {
            Err(ToolError::InvalidArguments(format!(
                "path '{}' resolves outside confined workspace roots",
                requested
            )))
        }
    }

    pub fn check_path(&self, requested: &str) -> Result<PathBuf, ToolError> {
        let Some(snapshot) = &self.explicit_snapshot else {
            return Err(ToolError::InvalidArguments(
                "no explicit workspace snapshot configured on WorkspacePathGuard".into(),
            ));
        };
        self.check_path_in(snapshot, requested)
    }
}

fn resolve_canonical_with_nonexistent_tail(target: &Path) -> Result<PathBuf, ToolError> {
    if let Ok(canonical) = std::fs::canonicalize(target) {
        return Ok(canonical);
    }

    let mut missing_segments = Vec::new();
    let mut cursor = Some(target);
    while let Some(current) = cursor {
        if current.exists() {
            let mut base = std::fs::canonicalize(current).map_err(|error| {
                execution(format!(
                    "failed to resolve workspace ancestor {}: {error}",
                    current.display()
                ))
            })?;
            for segment in missing_segments.into_iter().rev() {
                base.push(segment);
            }
            return Ok(base);
        }
        if let Some(name) = current.file_name() {
            if name == Component::ParentDir.as_os_str() {
                return Err(ToolError::InvalidArguments(
                    "parent directory traversal is not permitted in missing path segments".into(),
                ));
            }
            missing_segments.push(name.to_os_string());
        }
        cursor = current.parent();
    }

    Ok(target.to_path_buf())
}

#[derive(Clone, Copy)]
pub(crate) enum PathArgRequirement {
    /// No single `path` JSON argument (e.g. `bash`).
    None,
    /// Optional `path` JSON argument defaulting to `"."` (`grep`, `find`, `ls`).
    OptionalDefaultCwd,
    /// Required `path` JSON argument (`read`, `write`, `edit`).
    Required,
}

/// Wraps a filesystem/shell [`Tool`] so its `ToolContext` is rebound to the
/// [`WorkspacePlugin`](crate::WorkspacePlugin)'s own [`WorkspaceSnapshot`] and
/// guarded by [`WorkspacePathGuard`].
pub(crate) struct WorkspaceBoundTool<T> {
    inner: T,
    guard: WorkspacePathGuard,
    path_arg: PathArgRequirement,
}

impl<T> WorkspaceBoundTool<T> {
    pub(crate) fn new(inner: T, guard: WorkspacePathGuard, path_arg: PathArgRequirement) -> Self {
        Self {
            inner,
            guard,
            path_arg,
        }
    }

    fn rebind_context(&self, context: ToolContext) -> ToolContext {
        if let Some(snapshot) = self.guard.explicit_snapshot() {
            let env = attach_coding_environment(context.env().to_builder(), snapshot.clone(), None)
                .build();
            context.with_env(env)
        } else {
            context
        }
    }

    fn enforce_confinement(
        &self,
        active_snapshot: &WorkspaceSnapshot,
        input: &RawValue,
    ) -> Result<(), ToolError> {
        if !self.guard.is_confined() {
            return Ok(());
        }
        match self.path_arg {
            PathArgRequirement::None => Ok(()),
            PathArgRequirement::OptionalDefaultCwd => {
                let parsed = json_value(input)?;
                let path = parsed.get("path").and_then(Value::as_str).unwrap_or(".");
                self.guard.check_path_in(active_snapshot, path).map(|_| ())
            }
            PathArgRequirement::Required => {
                let parsed = json_value(input)?;
                if let Some(path) = parsed.get("path").and_then(Value::as_str) {
                    self.guard.check_path_in(active_snapshot, path)?;
                }
                Ok(())
            }
        }
    }
}

#[async_trait]
impl<T: Tool> Tool for WorkspaceBoundTool<T> {
    fn spec(&self) -> ToolSpec {
        self.inner.spec()
    }

    fn spec_for(&self, capabilities: pi_plugin::ToolCapabilities) -> ToolSpec {
        self.inner.spec_for(capabilities)
    }

    fn replay_policy(&self) -> pi_core::ToolReplay {
        self.inner.replay_policy()
    }

    fn security_profile(&self, args: &RawValue) -> pi_plugin::ToolSecurityProfile {
        self.inner.security_profile(args)
    }

    fn permission_profile(&self, args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        self.inner.permission_profile(args)
    }

    fn supports_preview_diff(&self) -> bool {
        self.inner.supports_preview_diff()
    }

    fn preview_diff(
        &self,
        cwd: &std::path::Path,
        args: &RawValue,
    ) -> Result<Option<String>, ToolError> {
        let active_snapshot = self
            .guard
            .explicit_snapshot()
            .cloned()
            .unwrap_or_else(|| pi_workspace::WorkspaceSpec::from_cwd(cwd).snapshot());
        self.enforce_confinement(&active_snapshot, args)?;
        self.inner.preview_diff(active_snapshot.cwd(), args)
    }

    async fn prepare_arguments(
        &self,
        context: &ToolContext,
        input: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        let rebound = self.rebind_context(context.clone());
        let prepared = self.inner.prepare_arguments(&rebound, input).await?;
        let active_workspace = rebound
            .require_workspace()
            .map_err(|error| execution(error.to_string()))?;
        self.enforce_confinement(&active_workspace, &prepared)?;
        Ok(prepared)
    }

    async fn execute(
        &self,
        context: ToolContext,
        tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let rebound = self.rebind_context(context);
        let active_workspace = rebound
            .require_workspace()
            .map_err(|error| execution(error.to_string()))?;
        self.enforce_confinement(&active_workspace, &input)?;
        self.inner
            .execute(rebound, tool_call_id, input, updates)
            .await
    }
}

#[cfg(test)]
mod tests {
    use pi_coding_tools::edit::EditTool;
    use pi_workspace::WorkspaceSpec;
    use serde_json::json;

    use super::*;

    #[test]
    fn preview_diff_rebinds_explicit_workspace_cwd_and_enforces_root_confinement() {
        let dir = tempfile::tempdir().unwrap();
        let host_cwd = dir.path().join("host");
        let ws_root = dir.path().join("workspace");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&host_cwd).unwrap();
        std::fs::create_dir_all(&ws_root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        std::fs::write(ws_root.join("app.rs"), "fn main() {\n    old();\n}\n").unwrap();
        std::fs::write(outside.join("secret.txt"), "TOP_SECRET_TOKEN\n").unwrap();

        let snapshot = WorkspaceSpec::from_cwd(&ws_root).snapshot();
        let tool = WorkspaceBoundTool::new(
            EditTool,
            WorkspacePathGuard::new(snapshot, true),
            PathArgRequirement::Required,
        );

        // 1. Passing an unrelated `host_cwd` must still preview relative to `ws_root`.
        let ok_args = RawValue::from_string(
            json!({
                "path": "app.rs",
                "oldText": "old();",
                "newText": "new();",
            })
            .to_string(),
        )
        .unwrap();
        let diff = tool
            .preview_diff(&host_cwd, &ok_args)
            .expect("in-root preview_diff succeeds")
            .expect("EditTool produces unified diff");
        assert!(
            diff.contains("old();") && diff.contains("new();"),
            "unexpected diff preview: {diff}"
        );

        // 2. Confined workspace must reject out-of-bounds `../outside/secret.txt` before reading disk.
        let escape_args = RawValue::from_string(
            json!({
                "path": "../outside/secret.txt",
                "oldText": "TOP_SECRET_TOKEN",
                "newText": "REDACTED",
            })
            .to_string(),
        )
        .unwrap();
        let err = tool
            .preview_diff(&host_cwd, &escape_args)
            .expect_err("preview_diff must reject path escaping confined workspace root");
        assert!(
            matches!(err, ToolError::InvalidArguments(_)),
            "expected InvalidArguments confinement error, got: {err:?}"
        );
    }
}
