use std::collections::BTreeSet;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use pi::session::{PiSession, SessionGenerationOverlay};
use pi_coding::{Config, expand_tilde_path, load_offline_model_catalog};
use pi_core::ModelCost;
use pi_daemon_kernel::DaemonError;
use pi_plugin::channel::{ChannelLogLevel, ChannelLogSink};
use pi_plugin::{
    AgentPluginContext, BeforeAgentStartEvent, BeforeAgentStartPatch, Plugin, PluginError,
    PluginId, SessionExecutionOrigin, ToolCallBlock, ToolCallEvent, ToolCallPatch,
};
use pi_plugin_memory_wiki::InboxSnapshot;
use serde_json::Value;

pub(super) const ANALYZER_ALLOWED_TOOLS: &[&str] = &["read", "ls", "find", "grep", "write"];

pub(super) fn organizer_allowed_tools(has_hashline: bool) -> Vec<String> {
    let mut tools = vec![
        "read".to_owned(),
        "ls".to_owned(),
        "find".to_owned(),
        "grep".to_owned(),
        "write".to_owned(),
        "edit".to_owned(),
    ];
    if has_hashline {
        tools.push("hashline_edit".to_owned());
    }
    tools
}

fn extract_tool_path(parsed: &Value) -> Option<&str> {
    parsed
        .get("path")
        .or_else(|| parsed.get("file_path"))
        .and_then(Value::as_str)
}

fn clean_raw_path(raw: &str) -> Option<String> {
    let mut cleaned = raw.trim();
    if let Some(rest) = cleaned.strip_prefix('@') {
        cleaned = rest.trim();
    }
    if let Some(rest) = cleaned.strip_prefix("file://") {
        cleaned = rest.strip_prefix("localhost").unwrap_or(rest);
    }
    cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return None;
    }
    Some(cleaned.to_owned())
}

fn normalize_lexical(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                if !out.pop() {
                    out.push(comp.as_os_str());
                }
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

/// Resolves `raw` relative to canonical `base_cwd` into a physical path, resolving the deepest
/// existing ancestor via `canonicalize` so symlinks outside or inside the sandbox cannot escape.
fn resolve_physical_target(base_cwd: &Path, raw: &str) -> Result<PathBuf, String> {
    let cleaned = clean_raw_path(raw).ok_or_else(|| "empty path argument".to_owned())?;
    let expanded = expand_tilde_path(&cleaned);
    let candidate = if expanded.is_absolute() {
        expanded
    } else {
        base_cwd.join(expanded)
    };
    let lexical = normalize_lexical(&candidate);

    let mut tail = Vec::new();
    let mut cursor = lexical.as_path();
    loop {
        match fs::symlink_metadata(cursor) {
            Ok(_) => {
                let canon = fs::canonicalize(cursor).map_err(|err| {
                    format!("failed canonicalizing `{}`: {err}", cursor.display())
                })?;
                let mut resolved = canon;
                for part in tail.into_iter().rev() {
                    resolved.push(part);
                }
                return Ok(resolved);
            }
            Err(_) => {
                let Some(name) = cursor.file_name() else {
                    return Ok(lexical);
                };
                tail.push(name.to_os_string());
                let Some(parent) = cursor.parent() else {
                    return Ok(lexical);
                };
                cursor = parent;
            }
        }
    }
}

/// Ensures no existing path component strictly underneath `canonical_root` is a symbolic link.
fn verify_no_symlink_under(canonical_root: &Path, target: &Path) -> Result<(), String> {
    let Ok(rel) = target.strip_prefix(canonical_root) else {
        return Err(format!(
            "path `{}` escapes sandbox root `{}`",
            target.display(),
            canonical_root.display()
        ));
    };
    let mut probe = canonical_root.to_path_buf();
    for comp in rel.components() {
        match comp {
            Component::Normal(part) => {
                probe.push(part);
                if let Ok(meta) = fs::symlink_metadata(&probe)
                    && meta.file_type().is_symlink()
                {
                    return Err(format!(
                        "symbolic link `{}` is forbidden inside Dreaming sandbox",
                        probe.display()
                    ));
                }
            }
            Component::CurDir => {}
            _ => {
                return Err(format!(
                    "disallowed path traversal component inside `{}`",
                    target.display()
                ));
            }
        }
    }
    Ok(())
}

/// Zero-shell confinement plugin for Phase 1 `transcript-analyzer` ephemeral sessions.
struct AnalyzerSandboxPlugin {
    canonical_workspace_dir: PathBuf,
    canonical_candidates_dir: PathBuf,
    allowed_candidate_path: PathBuf,
}

#[pi_plugin::plugin]
impl Plugin for AnalyzerSandboxPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("pi.daemon.dreaming.analyzer-sandbox")
    }

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        let guard = format!(
            "You are running inside an isolated zero-shell Dreaming Phase 1 (`transcript-analyzer`) sandbox.\n\
             - Available tools: `read`, `ls`, `find`, `grep`, `write` (no shell, network, or external notifications).\n\
             - Reads are confined to Staging workspace `{}` (and `{}` for multi-chunk merges).\n\
             - Writes are confined strictly to `{}`.",
            self.canonical_workspace_dir.display(),
            self.allowed_candidate_path.display(),
            self.allowed_candidate_path.display(),
        );
        if let Some(state) = event.prompt_state {
            let next = state.with_transient_transform(
                "dreaming:analyzer-sandbox",
                true,
                Arc::new(move |_| guard.clone()),
            );
            return Ok(BeforeAgentStartPatch {
                prompt_state: Some(next),
                ..BeforeAgentStartPatch::default()
            });
        }
        Ok(BeforeAgentStartPatch {
            system_prompt: Some(guard),
            ..BeforeAgentStartPatch::default()
        })
    }

    async fn tool_call(
        &self,
        _context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        let tool_name = event.tool_call.name.as_str();
        if !ANALYZER_ALLOWED_TOOLS.contains(&tool_name) {
            return Ok(block_tool(format!(
                "Tool `{tool_name}` is prohibited in the zero-shell Dreaming Analyzer sandbox."
            )));
        }

        let parsed: Value = match serde_json::from_str(event.validated_args.get()) {
            Ok(v) => v,
            Err(err) => {
                return Ok(block_tool(format!(
                    "Invalid JSON arguments for `{tool_name}`: {err}"
                )));
            }
        };

        let raw_path = match tool_name {
            "write" => match extract_tool_path(&parsed) {
                Some(p) => p,
                None => return Ok(block_tool("`write` requires an explicit `path` argument.")),
            },
            "read" => match extract_tool_path(&parsed) {
                Some(p) => p,
                None => return Ok(block_tool("`read` requires an explicit `path` argument.")),
            },
            "ls" | "find" | "grep" => extract_tool_path(&parsed).unwrap_or("."),
            _ => unreachable!(),
        };

        let resolved = match resolve_physical_target(&self.canonical_workspace_dir, raw_path) {
            Ok(p) => p,
            Err(reason) => return Ok(block_tool(reason)),
        };

        match tool_name {
            "write" => {
                if resolved != self.allowed_candidate_path {
                    return Ok(block_tool(format!(
                        "Dreaming Analyzer `write` is confined strictly to `{}`; refused `{raw_path}`.",
                        self.allowed_candidate_path.display()
                    )));
                }
                if let Err(reason) =
                    verify_no_symlink_under(&self.canonical_candidates_dir, &resolved)
                {
                    return Ok(block_tool(reason));
                }
            }
            "read" => {
                let in_workspace = resolved.starts_with(&self.canonical_workspace_dir)
                    && verify_no_symlink_under(&self.canonical_workspace_dir, &resolved).is_ok();
                let is_self_candidate = resolved == self.allowed_candidate_path
                    && verify_no_symlink_under(&self.canonical_candidates_dir, &resolved).is_ok();
                if !in_workspace && !is_self_candidate {
                    return Ok(block_tool(format!(
                        "Dreaming Analyzer `read` is confined to Staging workspace `{}` (or its own candidate file); refused `{raw_path}`.",
                        self.canonical_workspace_dir.display()
                    )));
                }
            }
            "ls" | "find" | "grep" => {
                if !resolved.starts_with(&self.canonical_workspace_dir)
                    || verify_no_symlink_under(&self.canonical_workspace_dir, &resolved).is_err()
                {
                    return Ok(block_tool(format!(
                        "Dreaming Analyzer `{tool_name}` is confined to Staging workspace `{}`; refused `{raw_path}`.",
                        self.canonical_workspace_dir.display()
                    )));
                }
            }
            _ => unreachable!(),
        }

        Ok(ToolCallPatch::default())
    }
}

/// Zero-shell confinement plugin for Phase 2/3 `memory-organizer` ephemeral sessions.
struct OrganizerSandboxPlugin {
    canonical_workspace_dir: PathBuf,
    canonical_candidates_dir: PathBuf,
    canonical_inbox_dir: PathBuf,
    allowed_inbox_files: BTreeSet<PathBuf>,
    allowed_tools: Vec<String>,
}

impl OrganizerSandboxPlugin {
    fn is_allowed_workspace_write(&self, resolved: &Path) -> Result<(), String> {
        verify_no_symlink_under(&self.canonical_workspace_dir, resolved)?;
        let rel = resolved
            .strip_prefix(&self.canonical_workspace_dir)
            .map_err(|_| "path escaped Staging workspace".to_owned())?;
        let mut comps = rel.components();
        let Some(first) = comps.next() else {
            return Err("cannot overwrite Staging workspace root directory".to_owned());
        };
        let first_str = first.as_os_str().to_str().unwrap_or("");
        if first_str == "index.md" && comps.next().is_none() {
            return Ok(());
        }
        if first_str == "pages" && comps.next().is_some() {
            return Ok(());
        }
        Err(format!(
            "Dreaming Organizer may only write `index.md` or files under `pages/**` inside Staging workspace; refused `{}`",
            rel.display()
        ))
    }
}

#[pi_plugin::plugin]
impl Plugin for OrganizerSandboxPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("pi.daemon.dreaming.organizer-sandbox")
    }

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        let guard = format!(
            "You are running inside an isolated zero-shell Dreaming Phase 2 (`memory-organizer`) sandbox.\n\
             - Available tools: {} (no shell, network, or external notifications).\n\
             - Reads are confined to Staging workspace `{}`, candidates `{}`, and the Phase 0 snapshotted `inbox-notes/` files.\n\
             - Writes/edits are confined strictly to `{}/index.md` and `{}/pages/**`.",
            self.allowed_tools.join(", "),
            self.canonical_workspace_dir.display(),
            self.canonical_candidates_dir.display(),
            self.canonical_workspace_dir.display(),
            self.canonical_workspace_dir.display(),
        );
        if let Some(state) = event.prompt_state {
            let next = state.with_transient_transform(
                "dreaming:organizer-sandbox",
                true,
                Arc::new(move |_| guard.clone()),
            );
            return Ok(BeforeAgentStartPatch {
                prompt_state: Some(next),
                ..BeforeAgentStartPatch::default()
            });
        }
        Ok(BeforeAgentStartPatch {
            system_prompt: Some(guard),
            ..BeforeAgentStartPatch::default()
        })
    }

    async fn tool_call(
        &self,
        _context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        let tool_name = event.tool_call.name.as_str();
        if !self
            .allowed_tools
            .iter()
            .any(|allowed| allowed == tool_name)
        {
            return Ok(block_tool(format!(
                "Tool `{tool_name}` is prohibited in the zero-shell Dreaming Organizer sandbox."
            )));
        }

        let parsed: Value = match serde_json::from_str(event.validated_args.get()) {
            Ok(v) => v,
            Err(err) => {
                return Ok(block_tool(format!(
                    "Invalid JSON arguments for `{tool_name}`: {err}"
                )));
            }
        };

        let is_mutating = matches!(tool_name, "write" | "edit" | "hashline_edit");
        let raw_path = if is_mutating || tool_name == "read" {
            match extract_tool_path(&parsed) {
                Some(p) => p,
                None => {
                    return Ok(block_tool(format!(
                        "`{tool_name}` requires an explicit `path` argument."
                    )));
                }
            }
        } else {
            extract_tool_path(&parsed).unwrap_or(".")
        };

        let resolved = match resolve_physical_target(&self.canonical_workspace_dir, raw_path) {
            Ok(p) => p,
            Err(reason) => return Ok(block_tool(reason)),
        };

        if is_mutating {
            if let Err(reason) = self.is_allowed_workspace_write(&resolved) {
                return Ok(block_tool(reason));
            }
            return Ok(ToolCallPatch::default());
        }

        let in_workspace = resolved.starts_with(&self.canonical_workspace_dir)
            && verify_no_symlink_under(&self.canonical_workspace_dir, &resolved).is_ok();
        let in_candidates = resolved.starts_with(&self.canonical_candidates_dir)
            && verify_no_symlink_under(&self.canonical_candidates_dir, &resolved).is_ok();

        if tool_name == "read" {
            let in_inbox_snapshot = self.allowed_inbox_files.contains(&resolved)
                && verify_no_symlink_under(&self.canonical_inbox_dir, &resolved).is_ok();
            if !in_workspace && !in_candidates && !in_inbox_snapshot {
                return Ok(block_tool(format!(
                    "Dreaming Organizer `read` is confined to Staging workspace, candidates, and Phase 0 snapshotted inbox-notes; refused `{raw_path}`."
                )));
            }
        } else if !in_workspace && !in_candidates {
            return Ok(block_tool(format!(
                "Dreaming Organizer `{tool_name}` is confined to Staging workspace and candidates; refused `{raw_path}`."
            )));
        }

        Ok(ToolCallPatch::default())
    }
}

fn block_tool(reason: impl Into<String>) -> ToolCallPatch {
    ToolCallPatch {
        arguments: None,
        block: Some(ToolCallBlock {
            reason: reason.into(),
            terminate: false,
        }),
    }
}

/// Builds a zero-shell ephemeral [`SessionGenerationOverlay`] for a Phase 1 Analyzer worker.
pub(super) fn build_analyzer_overlay(
    workspace_dir: &Path,
    candidates_dir: &Path,
    candidate_filename: &str,
) -> Result<(SessionGenerationOverlay, PathBuf), DaemonError> {
    let canonical_workspace_dir = fs::canonicalize(workspace_dir)?;
    let canonical_candidates_dir = fs::canonicalize(candidates_dir)?;
    let allowed_candidate_path = canonical_candidates_dir.join(candidate_filename);

    let ws_clone = canonical_workspace_dir.clone();
    let cand_dir_clone = canonical_candidates_dir.clone();
    let cand_path_clone = allowed_candidate_path.clone();

    let overlay = SessionGenerationOverlay::new()
        .with_execution_origin(SessionExecutionOrigin::Subagent)
        .with_allowed_tools(
            ANALYZER_ALLOWED_TOOLS
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
        )
        .with_plugin(move || {
            Arc::new(AnalyzerSandboxPlugin {
                canonical_workspace_dir: ws_clone.clone(),
                canonical_candidates_dir: cand_dir_clone.clone(),
                allowed_candidate_path: cand_path_clone.clone(),
            })
        });

    Ok((overlay, allowed_candidate_path))
}

/// Builds a zero-shell ephemeral [`SessionGenerationOverlay`] for a Phase 2/3 Organizer worker.
pub(super) fn build_organizer_overlay(
    workspace_dir: &Path,
    candidates_dir: &Path,
    inbox_dir: &Path,
    inbox_snapshot: &InboxSnapshot,
    has_hashline: bool,
) -> Result<SessionGenerationOverlay, DaemonError> {
    let canonical_workspace_dir = fs::canonicalize(workspace_dir)?;
    let canonical_candidates_dir = fs::canonicalize(candidates_dir)?;
    let canonical_inbox_dir = if inbox_dir.is_dir() {
        fs::canonicalize(inbox_dir)?
    } else {
        inbox_dir.to_path_buf()
    };

    let allowed_inbox_files: BTreeSet<PathBuf> = inbox_snapshot
        .entries
        .iter()
        .map(|entry| canonical_inbox_dir.join(&entry.filename))
        .collect();
    let allowed_tools = organizer_allowed_tools(has_hashline);
    let allowed_for_plugin = allowed_tools.clone();

    let overlay = SessionGenerationOverlay::new()
        .with_execution_origin(SessionExecutionOrigin::Subagent)
        .with_allowed_tools(allowed_tools)
        .with_plugin(move || {
            Arc::new(OrganizerSandboxPlugin {
                canonical_workspace_dir: canonical_workspace_dir.clone(),
                canonical_candidates_dir: canonical_candidates_dir.clone(),
                canonical_inbox_dir: canonical_inbox_dir.clone(),
                allowed_inbox_files: allowed_inbox_files.clone(),
                allowed_tools: allowed_for_plugin.clone(),
            })
        });

    Ok(overlay)
}

/// Resolves an optional `analyzerModel` / `organizerModel` override (`provider/id` or `id`)
/// against the offline model catalog and applies it via `set_model_with_hooks`, logging a
/// warning and falling back to the session's default model if absent or unavailable.
pub(super) async fn apply_optional_dream_model(
    session: &PiSession,
    config: &Config,
    configured_model: Option<&str>,
    role_label: &str,
    log_sink: Option<&Arc<dyn ChannelLogSink>>,
) {
    let Some(raw) = configured_model.map(str::trim).filter(|s| !s.is_empty()) else {
        return;
    };
    let catalog = load_offline_model_catalog(config);
    let matched = if let Some((prov, id)) = raw.split_once('/') {
        catalog
            .entries
            .iter()
            .find(|e| e.provider == prov && e.id == id)
    } else {
        catalog.entries.iter().find(|e| e.id == raw)
    };

    let Some(entry) = matched else {
        if let Some(sink) = log_sink {
            sink.log(
                ChannelLogLevel::Warn,
                "daemon.dream",
                &format!(
                    "configured {role_label} model `{raw}` not found in offline catalog; falling back to default model"
                ),
            );
        }
        return;
    };

    if let Err(err) = session
        .current()
        .set_model_with_hooks(entry.provider.clone().into(), entry.id.clone().into())
        .await
        && let Some(sink) = log_sink
    {
        sink.log(
            ChannelLogLevel::Warn,
            "daemon.dream",
            &format!(
                "failed switching {role_label} session to `{}/{}`: {err}; using default model",
                entry.provider, entry.id
            ),
        );
    }
}

/// Best-effort lookup of `(provider, model_id, Option<ModelCost>)` from `<agent_dir>/models.json`
/// for Phase 0 zero-HTTP budget pre-flight checking.
pub(super) fn lookup_preflight_model_cost(
    agent_dir: &Path,
    provider_id: &str,
    model_id: &str,
) -> Option<ModelCost> {
    let raw = fs::read_to_string(agent_dir.join("models.json")).ok()?;
    let doc: Value = serde_json::from_str(&raw).ok()?;
    let models = doc
        .get("providers")?
        .get(provider_id)?
        .get("models")?
        .as_array()?;
    let model = models
        .iter()
        .find(|m| m.get("id").and_then(Value::as_str) == Some(model_id))?;
    let cost = model.get("cost")?;
    Some(ModelCost {
        input: cost.get("input").and_then(Value::as_f64).unwrap_or(0.0),
        output: cost.get("output").and_then(Value::as_f64).unwrap_or(0.0),
        cache_read: cost.get("cacheRead").and_then(Value::as_f64).unwrap_or(0.0),
        cache_write: cost
            .get("cacheWrite")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        ..ModelCost::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_clean_raw_path_and_resolve_physical_target_handle_file_uri_and_at_prefix() {
        assert_eq!(
            clean_raw_path("file:///tmp/ws/pages/a.md").as_deref(),
            Some("/tmp/ws/pages/a.md")
        );
        assert_eq!(
            clean_raw_path("file://localhost/tmp/ws/pages/a.md").as_deref(),
            Some("/tmp/ws/pages/a.md")
        );
        assert_eq!(
            clean_raw_path("@/tmp/ws/pages/a.md").as_deref(),
            Some("/tmp/ws/pages/a.md")
        );
        assert_eq!(
            clean_raw_path("@file:///tmp/ws/pages/a.md").as_deref(),
            Some("/tmp/ws/pages/a.md")
        );

        let dir = tempfile::tempdir().unwrap();
        let ws = fs::canonicalize(dir.path()).unwrap().join("ws");
        let outside = fs::canonicalize(dir.path()).unwrap().join("outside");
        fs::create_dir_all(ws.join("pages")).unwrap();
        fs::create_dir_all(&outside).unwrap();

        let inside_uri = format!("file://{}/pages/note.md", ws.display());
        let resolved_inside = resolve_physical_target(&ws, &inside_uri).unwrap();
        assert!(
            resolved_inside.starts_with(&ws),
            "file:// inside workspace must resolve inside ws, got {}",
            resolved_inside.display()
        );

        let outside_uri = format!("@file://{}/secret.md", outside.display());
        let resolved_outside = resolve_physical_target(&ws, &outside_uri).unwrap();
        assert!(
            !resolved_outside.starts_with(&ws),
            "@file:// outside workspace must resolve outside ws, got {}",
            resolved_outside.display()
        );
    }
}
