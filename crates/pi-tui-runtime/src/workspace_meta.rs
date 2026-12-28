//! Domain-neutral workspace metadata, message-text, and session option helpers.
//!
//! Reads the standard `"pi-rs.workspace"` / `"pi-rs.workspace-preset"` JSON metadata keys
//! without depending on `pi-coding`.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_core::{ContentBlock, Environment, Message};
use pi_session::CreateSessionOptions;
use pi_session_jsonl::{JsonlJournal, SyncPolicy};
use serde_json::value::RawValue;
use serde_json::{Map, Value};

const WORKSPACE_METADATA_KEY: &str = "pi-rs.workspace";
const WORKSPACE_PRESET_METADATA_KEY: &str = "pi-rs.workspace-preset";
const WORKSPACES_FILE_NAME: &str = "workspaces.json";

/// Extracts the execution directory from [`Environment`] metadata (`pi-rs.workspace` or `cwd`).
pub fn env_cwd(env: &Environment) -> PathBuf {
    if let Ok(Some(workspace)) = env.metadata::<Value>(WORKSPACE_METADATA_KEY)
        && let Some(dir) = extract_workspace_dir(&workspace)
    {
        return dir;
    }
    if let Ok(Some(cwd)) = env.metadata::<String>("cwd")
        && !cwd.is_empty()
    {
        return PathBuf::from(cwd);
    }
    PathBuf::from(".")
}

fn extract_workspace_dir(workspace: &Value) -> Option<PathBuf> {
    if let Some(dir) = workspace
        .get("executionDir")
        .or_else(|| workspace.get("cwd"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    {
        return Some(PathBuf::from(dir));
    }
    workspace
        .get("roots")
        .and_then(Value::as_array)
        .and_then(|roots| roots.first())
        .and_then(|root| root.get("path"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

/// Extracts the execution directory from a persisted [`pi_session::SessionHeader`]
/// (checking top-level wire `"cwd"` in `header.extra` and `"pi-rs.workspace"` in `header.metadata`).
pub fn header_cwd(header: &pi_session::SessionHeader) -> Option<PathBuf> {
    if let Some(raw) = header.extra.get("cwd")
        && let Ok(cwd) = serde_json::from_str::<String>(raw.get())
        && !cwd.is_empty()
    {
        return Some(PathBuf::from(cwd));
    }
    let raw = header.metadata.as_ref()?;
    let meta: Value = serde_json::from_str(raw.get()).ok()?;
    if let Some(ws) = meta.get(WORKSPACE_METADATA_KEY)
        && let Some(dir) = extract_workspace_dir(ws)
    {
        return Some(dir);
    }
    meta.get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

/// Parses optional `(workspace_preset_name, workspace_spec_json)` from a session header metadata object.
pub fn parse_workspace_preset_metadata(
    metadata: Option<&Arc<RawValue>>,
) -> (Option<String>, Option<Value>) {
    let Some(raw) = metadata else {
        return (None, None);
    };
    let Ok(meta) = serde_json::from_str::<Value>(raw.get()) else {
        return (None, None);
    };
    let preset = meta
        .get(WORKSPACE_PRESET_METADATA_KEY)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .or_else(|| {
            meta.get(WORKSPACE_METADATA_KEY)
                .and_then(|ws| ws.get("preset"))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToString::to_string)
        });
    let workspace = meta.get(WORKSPACE_METADATA_KEY).cloned();
    (preset, workspace)
}

/// Builds a [`pi_settings::SettingsContext`] scoped to `cwd` + optional `workspace_preset`.
pub fn workspace_settings_context(
    agent_dir: &Path,
    cwd: &Path,
    workspace_preset: Option<&str>,
    project_trusted: bool,
) -> pi_settings::SettingsContext {
    let context = pi_settings::SettingsContext::new(cwd, project_trusted);
    let Some(preset_name) = workspace_preset
        .map(str::trim)
        .filter(|name| !name.is_empty())
    else {
        return context;
    };
    let workspaces_path = agent_dir.join(WORKSPACES_FILE_NAME);
    let overlay = std::fs::read_to_string(&workspaces_path)
        .ok()
        .and_then(|raw| serde_json::from_str::<Value>(&strip_jsonc_comments(&raw)).ok())
        .and_then(|root| resolve_preset_settings_overlay(&root, preset_name))
        .unwrap_or_default();
    context.with_workspace_overlay(workspaces_path, overlay)
}

fn resolve_preset_settings_overlay(root: &Value, preset_name: &str) -> Option<Map<String, Value>> {
    let find_in_array = |entries: &[Value], target: &str| -> Option<Map<String, Value>> {
        let entry = if target == "default" {
            entries
                .iter()
                .find(|item| item.get("default").and_then(Value::as_bool) == Some(true))
                .or_else(|| {
                    entries
                        .iter()
                        .find(|item| item.get("name").and_then(Value::as_str) == Some("default"))
                })
        } else {
            entries
                .iter()
                .find(|item| item.get("name").and_then(Value::as_str) == Some(target))
        }?;
        entry.get("settings").and_then(Value::as_object).cloned()
    };

    if let Some(entries) = root.as_array() {
        return find_in_array(entries, preset_name);
    }
    if let Some(obj) = root.as_object() {
        let resolved_name = if preset_name == "default" {
            obj.get("default")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(preset_name)
        } else {
            preset_name
        };
        if let Some(workspaces) = obj.get("workspaces") {
            if let Some(entries) = workspaces.as_array() {
                return find_in_array(entries, resolved_name);
            }
            if let Some(map) = workspaces.as_object() {
                return map
                    .get(resolved_name)
                    .and_then(|preset| preset.get("settings"))
                    .and_then(Value::as_object)
                    .cloned();
            }
        }
        return obj
            .get(resolved_name)
            .and_then(|preset| preset.get("settings"))
            .and_then(Value::as_object)
            .cloned();
    }
    None
}

fn strip_jsonc_comments(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut in_string = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_string {
            out.push(b as char);
            if b == b'\\' && i + 1 < bytes.len() {
                i += 1;
                out.push(bytes[i] as char);
            } else if b == b'"' {
                in_string = false;
            }
            i += 1;
            continue;
        }
        if b == b'"' {
            in_string = true;
            out.push('"');
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        if let Some(ch) = input[i..].chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

/// Constructs [`CreateSessionOptions`] targeting an explicit JSONL file path while preserving
/// workspace metadata from `env`.
pub fn jsonl_session_options_from_env(
    requested_path: impl AsRef<Path>,
    env: &Environment,
) -> Result<CreateSessionOptions, String> {
    let journal = JsonlJournal::deferred_with_sync_policy(
        requested_path.as_ref().to_path_buf(),
        SyncPolicy::Boundary,
    )
    .map_err(|err| err.to_string())?;
    let mut options = CreateSessionOptions::journal(Box::new(journal));
    let mut meta = Map::new();
    if let Ok(Some(workspace)) = env.metadata::<Value>(WORKSPACE_METADATA_KEY) {
        let cwd = workspace
            .get("executionDir")
            .and_then(Value::as_str)
            .unwrap_or(".")
            .to_string();
        meta.insert("cwd".to_string(), Value::String(cwd));
        meta.insert(WORKSPACE_METADATA_KEY.to_string(), workspace);
    } else {
        let cwd = env_cwd(env);
        meta.insert("cwd".to_string(), Value::String(cwd.display().to_string()));
    }
    options = options.metadata(meta);
    Ok(options)
}

/// Concatenates plain text blocks of an assistant [`Message`].
pub fn assistant_text(message: &Message) -> Option<String> {
    let Message::Assistant(message) = message else {
        return None;
    };
    Some(
        message
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
    )
}

/// Parses an interactive `!cmd` or `!!cmd` (excluded from model context) shell invocation.
pub fn shell_command(input: &str) -> Option<(String, bool)> {
    let excluded = input.starts_with("!!");
    let command = if excluded {
        input.strip_prefix("!!")?
    } else {
        input.strip_prefix('!')?
    }
    .trim();
    (!command.is_empty()).then(|| (command.to_string(), excluded))
}
