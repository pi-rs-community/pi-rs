use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fmt;
use std::path::{Path, PathBuf};

use pi_core::ThinkingLevel;
use pi_js_plugin::package_manager::ResolveRequest as JsResolveRequest;
use serde_json::Value;

use crate::Features;

/// Environment variable supplying in-memory ephemeral MCP server definitions
/// (JSON object `{"name": {...}}` or JSON array `[{"name": "...", "config": {...}}]`).
/// Never written to disk; ideal for session-scoped local bridges carrying bearer tokens.
pub const EPHEMERAL_MCP_SERVERS_ENV: &str = "PI_EPHEMERAL_MCP_SERVERS";

/// One in-memory ephemeral MCP server definition supplied via `--mcp-server` or
/// `PI_EPHEMERAL_MCP_SERVERS`. Redacts its raw config payload in `Debug` output so
/// session bearer tokens or auth headers never leak into diagnostic logs.
#[derive(Clone, PartialEq, Eq)]
pub struct EphemeralMcpServer {
    pub name: String,
    pub config_json: String,
}

impl EphemeralMcpServer {
    pub fn new(name: impl Into<String>, config_json: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            config_json: config_json.into(),
        }
    }
}

impl fmt::Debug for EphemeralMcpServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EphemeralMcpServer")
            .field("name", &self.name)
            .field("config_json", &"<redacted>")
            .finish()
    }
}

/// Parses one `--mcp-server <NAME>=<JSON>` CLI specification.
pub fn parse_ephemeral_mcp_spec(spec: &str) -> Result<EphemeralMcpServer, String> {
    let Some((raw_name, raw_json)) = spec.split_once('=') else {
        return Err("invalid `--mcp-server` value: expected `<NAME>=<JSON_OBJECT>`".to_owned());
    };
    let name = raw_name.trim();
    if name.is_empty() {
        return Err("invalid `--mcp-server` value: server name must not be empty".to_owned());
    }
    let parsed: Value = serde_json::from_str(raw_json)
        .map_err(|err| format!("invalid `--mcp-server` JSON for `{name}`: {err}"))?;
    if !parsed.is_object() {
        return Err(format!(
            "invalid `--mcp-server` JSON for `{name}`: expected a JSON object"
        ));
    }
    Ok(EphemeralMcpServer::new(name, raw_json.trim()))
}

/// Parses `PI_EPHEMERAL_MCP_SERVERS` JSON into in-memory server definitions.
///
/// Accepts either:
/// - a map `{ "<name>": { ...config... } }` (or `{ "mcpServers": { "<name>": { ... } } }`), or
/// - an array `[ { "name": "<name>", "config": { ... } } ]`.
pub fn parse_ephemeral_mcp_env(raw: &str) -> Result<Vec<EphemeralMcpServer>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    let value: Value = serde_json::from_str(trimmed)
        .map_err(|err| format!("invalid `{EPHEMERAL_MCP_SERVERS_ENV}` JSON: {err}"))?;
    match value {
        Value::Object(mut map) => {
            let entries = match map.remove("mcpServers") {
                Some(Value::Object(inner)) if map.is_empty() => inner,
                Some(other) if map.is_empty() => {
                    return Err(format!(
                        "invalid `{EPHEMERAL_MCP_SERVERS_ENV}`: `mcpServers` must be an object, got {}",
                        json_kind_label(&other)
                    ));
                }
                Some(other) => {
                    map.insert("mcpServers".to_owned(), other);
                    map
                }
                None => map,
            };
            let mut result = Vec::with_capacity(entries.len());
            for (name, config) in entries {
                let trimmed_name = name.trim();
                if trimmed_name.is_empty() {
                    return Err(format!(
                        "invalid `{EPHEMERAL_MCP_SERVERS_ENV}`: server name must not be empty"
                    ));
                }
                if !config.is_object() {
                    return Err(format!(
                        "invalid `{EPHEMERAL_MCP_SERVERS_ENV}` entry `{trimmed_name}`: expected a JSON object"
                    ));
                }
                let encoded = serde_json::to_string(&config)
                    .map_err(|err| format!("failed to encode `{trimmed_name}` config: {err}"))?;
                result.push(EphemeralMcpServer::new(trimmed_name, encoded));
            }
            Ok(result)
        }
        Value::Array(items) => {
            let mut result = Vec::with_capacity(items.len());
            for (idx, item) in items.into_iter().enumerate() {
                let Some(mut obj) = item.as_object().cloned() else {
                    return Err(format!(
                        "invalid `{EPHEMERAL_MCP_SERVERS_ENV}` entry #{idx}: expected an object"
                    ));
                };
                let name = obj
                    .remove("name")
                    .and_then(|v| v.as_str().map(str::trim).map(ToOwned::to_owned))
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        format!(
                            "invalid `{EPHEMERAL_MCP_SERVERS_ENV}` entry #{idx}: missing non-empty `name`"
                        )
                    })?;
                let config = match obj.remove("config") {
                    Some(cfg) if cfg.is_object() => cfg,
                    Some(_) => {
                        return Err(format!(
                            "invalid `{EPHEMERAL_MCP_SERVERS_ENV}` entry `{name}`: `config` must be an object"
                        ));
                    }
                    None => Value::Object(obj),
                };
                let encoded = serde_json::to_string(&config)
                    .map_err(|err| format!("failed to encode `{name}` config: {err}"))?;
                result.push(EphemeralMcpServer::new(name, encoded));
            }
            Ok(result)
        }
        other => Err(format!(
            "invalid `{EPHEMERAL_MCP_SERVERS_ENV}`: expected JSON object or array, got {}",
            json_kind_label(&other)
        )),
    }
}

fn json_kind_label(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Product host configuration shared by every Pi presentation adapter.
///
/// Holds caller-supplied ceilings, paths, and explicit overrides. Per-generation
/// settings snapshots, scoped resource paths, and diagnostics are resolved
/// separately into [`crate::host::settings::GenerationSettings`] without mutating
/// this host configuration.
#[derive(Debug, Clone)]
pub struct Config {
    /// Host ceiling for first-party runtime features; settings may disable allowed features.
    pub features: Features,
    pub cwd: PathBuf,
    /// Complete environment for direct runtime composition; managed sessions supply their own saved spec.
    pub workspace: Option<pi_workspace::WorkspaceSnapshot>,
    pub agent_dir: PathBuf,
    pub session_path: PathBuf,
    pub model: Option<String>,
    pub thinking: Option<ThinkingLevel>,
    pub system_prompt: Option<String>,
    pub fallback_model: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub provider: String,
    pub requested_provider: Option<String>,
    pub trust_override: Option<bool>,
    pub native_plugins: Vec<PathBuf>,
    /// Whether to automatically discover native `cdylib` plugins under `<agent_dir>/plugins` and
    /// trusted `<cwd>/.pi/plugins` (disable for isolated sandboxes such as daemon Guest sessions).
    pub discover_native_plugins: bool,
    pub extensions: Vec<String>,
    pub discover_extensions: bool,
    /// Whether to discover `SYSTEM.md`, `APPEND_SYSTEM.md`, and `AGENTS.md`/`CLAUDE.md` prompt
    /// resources from `<agent_dir>` / `<cwd>` (disable for isolated zero-private sandboxes).
    pub discover_prompt_resources: bool,
    /// CLI-level ceiling that keeps every registered tool inactive for this run.
    pub disable_tools: bool,
    pub selected_tools: Option<Vec<String>>,
    /// Skip startup operations that may access the network.
    pub offline: bool,
    /// Explicit skill files/directories (`--skill`), retained independently of discovered settings on reload.
    pub explicit_skill_paths: Vec<PathBuf>,
    /// Whether to automatically discover default, settings, configured-package, and Hermes skills (`--no-skills` / `-ns`).
    pub discover_skills: bool,
    /// Explicit prompt template files/directories (`--prompt-template`), retained independently of discovered settings on reload.
    pub explicit_prompt_paths: Vec<PathBuf>,
    /// Whether to automatically discover default, settings, and configured-package prompt templates (`--no-prompt-templates` / `-np`).
    pub discover_prompt_templates: bool,
    /// Selected named preset in `<agent_dir>/workspaces.json` (`--workspace <name>`).
    pub workspace_preset: Option<String>,
    /// Additional workspace root directories supplied explicitly (`--add-dir <dir>`).
    pub additional_dirs: Vec<PathBuf>,
    /// Whether to load `<agent_dir>/workspaces.json`.
    pub load_workspace_config: bool,
    /// ACP clients supply their own transient MCP servers instead of local files.
    pub load_mcp_config: bool,
    /// In-memory ephemeral MCP servers injected via `--mcp-server` or `PI_EPHEMERAL_MCP_SERVERS`.
    /// Never persisted to disk.
    pub ephemeral_mcp_servers: Vec<EphemeralMcpServer>,
    /// Controls whether local JSONL session journals call `sync_data()` on every
    /// commit (`Strict`) or only at external side-effect / turn boundaries (`Boundary`).
    pub session_sync_policy: pi_session_store::SyncPolicy,
    pub extension_flag_values: BTreeMap<String, serde_json::Value>,
}

impl Config {
    pub fn new(cwd: PathBuf, agent_dir: PathBuf) -> Self {
        let provider = "openai-compatible".to_string();
        let api_key = std::env::var("OPENAI_API_KEY")
            .ok()
            .filter(|key| !key.trim().is_empty());
        let fallback_model = std::env::var("OPENAI_MODEL")
            .ok()
            .filter(|model| !model.trim().is_empty())
            .unwrap_or_else(|| "gpt-4o-mini".to_string());
        let base_url = std::env::var("OPENAI_BASE_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())
            .unwrap_or_else(|| "https://api.openai.com/v1".to_string());
        let session_path = agent_dir
            .join("sessions")
            .join(format!("{}.jsonl", uuid::Uuid::now_v7()));
        Self {
            features: Features::default(),
            workspace: None,
            cwd,
            agent_dir,
            session_path,
            model: None,
            thinking: None,
            system_prompt: None,
            fallback_model,
            base_url,
            api_key,
            provider,
            requested_provider: None,
            trust_override: None,
            native_plugins: Vec::new(),
            discover_native_plugins: true,
            extensions: Vec::new(),
            discover_extensions: true,
            discover_prompt_resources: true,
            disable_tools: false,
            selected_tools: None,
            offline: false,
            explicit_skill_paths: Vec::new(),
            discover_skills: true,
            explicit_prompt_paths: Vec::new(),
            discover_prompt_templates: true,
            workspace_preset: None,
            additional_dirs: Vec::new(),
            load_workspace_config: true,
            load_mcp_config: true,
            ephemeral_mcp_servers: Vec::new(),
            session_sync_policy: pi_session_store::SyncPolicy::Boundary,
            extension_flag_values: BTreeMap::new(),
        }
    }

    /// Intersects the host ceiling with one generation's resolved feature settings.
    pub fn effective_features(&self, settings: &pi_settings::SettingsValues) -> Features {
        let requested = settings.features;
        Features {
            hashline: self.features.hashline && requested.hashline,
            memory: self.features.memory && requested.memory,
            subagents: self.features.subagents && requested.subagents,
            skills: self.features.skills && requested.skills,
            prompt_templates: self.features.prompt_templates && requested.prompt_templates,
            session_transfer: self.features.session_transfer && requested.session_transfer,
        }
    }

    pub fn javascript_resolve_request(&self, project_trusted: bool) -> JsResolveRequest {
        JsResolveRequest {
            cwd: self.cwd.clone(),
            agent_dir: self.agent_dir.clone(),
            project_trusted,
            explicit_sources: self.extensions.clone(),
            discover_extensions: self.discover_extensions,
            offline: self.offline,
        }
    }

    /// Builds a [`pi_settings::SettingsContext`] reflecting `cwd`, `project_trusted`, and any
    /// active `workspace_preset` when `load_workspace_config` is enabled.
    pub fn settings_context(&self, project_trusted: bool) -> pi_settings::SettingsContext {
        if !self.load_workspace_config {
            return pi_settings::SettingsContext::new(&self.cwd, project_trusted);
        }
        crate::host::workspace_settings_context(
            &self.agent_dir,
            &self.cwd,
            self.workspace_preset.as_deref(),
            project_trusted,
        )
    }

    /// Resolve startup skill paths once so later sessions keep the same explicit resources.
    pub fn set_skill_paths(&mut self, paths: impl IntoIterator<Item = String>) {
        let cwd = pi_core::path::absolute_from_current_dir(&self.cwd);
        self.explicit_skill_paths = paths
            .into_iter()
            .map(|path| cwd.join(expand_tilde_path(&path)))
            .collect();
    }

    /// Resolve startup prompt template paths once so later sessions keep the same explicit resources.
    pub fn set_prompt_paths(&mut self, paths: impl IntoIterator<Item = String>) {
        let cwd = pi_core::path::absolute_from_current_dir(&self.cwd);
        self.explicit_prompt_paths = paths
            .into_iter()
            .map(|path| cwd.join(expand_tilde_path(&path)))
            .collect();
    }

    /// Applies a startup-only global session directory unless the adapter
    /// already selected an explicit session path.
    pub fn apply_session_dir_setting(&mut self, session_dir: Option<&str>, explicit: bool) {
        if explicit {
            return;
        }
        let Some(session_dir) = session_dir.filter(|path| !path.trim().is_empty()) else {
            return;
        };
        let directory = expand_tilde_path(session_dir);
        let file_name = self.session_path.file_name().map_or_else(
            || OsString::from(format!("{}.jsonl", uuid::Uuid::now_v7())),
            OsString::from,
        );
        self.session_path = directory.join(file_name);
    }
}

pub fn default_agent_dir() -> Option<PathBuf> {
    std::env::var_os("PI_AGENT_DIR")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| pi_core::path::user_home_dir().map(|home| home.join(".pi").join("agent")))
}

pub fn expand_tilde_path(path: &str) -> PathBuf {
    pi_core::path::expand_tilde(Path::new(path))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ephemeral_mcp_parsing_and_debug_redaction() {
        let parsed = parse_ephemeral_mcp_spec(
            r#"pie_browser={"url":"http://127.0.0.1:4242/mcp","headers":{"Authorization":"Bearer secret-token"},"exposure":"direct"}"#,
        )
        .unwrap();
        assert_eq!(parsed.name, "pie_browser");
        let debug_text = format!("{parsed:?}");
        assert!(debug_text.contains("pie_browser"));
        assert!(!debug_text.contains("secret-token"));
        assert!(debug_text.contains("<redacted>"));

        assert!(parse_ephemeral_mcp_spec("missing-equals").is_err());
        assert!(parse_ephemeral_mcp_spec("= {}").is_err());
        assert!(parse_ephemeral_mcp_spec("foo=[]").is_err());

        let from_map = parse_ephemeral_mcp_env(
            r#"{"pie_browser":{"url":"http://127.0.0.1:9000/mcp","exposure":"direct"}}"#,
        )
        .unwrap();
        assert_eq!(from_map.len(), 1);
        assert_eq!(from_map[0].name, "pie_browser");

        let from_wrapped = parse_ephemeral_mcp_env(
            r#"{"mcpServers":{"pie_browser":{"url":"http://127.0.0.1:9000/mcp"}}}"#,
        )
        .unwrap();
        assert_eq!(from_wrapped.len(), 1);
        assert_eq!(from_wrapped[0].name, "pie_browser");

        let from_array = parse_ephemeral_mcp_env(
            r#"[{"name":"pie_browser","config":{"url":"http://127.0.0.1:9000/mcp"}}]"#,
        )
        .unwrap();
        assert_eq!(from_array.len(), 1);
        assert_eq!(from_array[0].name, "pie_browser");
    }

    #[test]
    fn default_agent_dir_and_expand_tilde_path_use_windows_userprofile_when_home_unset() {
        const CHILD_ENV: &str = "PI_CODING_CONFIG_USERPROFILE_CHILD";
        if std::env::var_os(CHILD_ENV).is_some() {
            let expected_home = PathBuf::from(r"C:\Users\dev");
            assert_eq!(
                default_agent_dir(),
                Some(expected_home.join(".pi").join("agent"))
            );
            assert_eq!(expand_tilde_path("~"), expected_home);
            assert_eq!(
                expand_tilde_path("~/sessions"),
                expected_home.join("sessions")
            );
            assert_eq!(
                expand_tilde_path(r"~\sessions"),
                expected_home.join("sessions")
            );
            return;
        }

        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "host::config::tests::default_agent_dir_and_expand_tilde_path_use_windows_userprofile_when_home_unset",
                "--nocapture",
            ])
            .env(CHILD_ENV, "1")
            .env_remove("PI_AGENT_DIR")
            .env_remove("HOME")
            .env_remove("HOMEDRIVE")
            .env_remove("HOMEPATH")
            .env("USERPROFILE", r"C:\Users\dev")
            .output()
            .expect("spawn child test process");
        assert!(
            output.status.success(),
            "child process failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
