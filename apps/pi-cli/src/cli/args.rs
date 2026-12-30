use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::path::PathBuf;
use std::sync::OnceLock;

use clap::{CommandFactory, Parser, Subcommand, ValueEnum};

#[derive(Debug, Parser)]
#[command(name = "pi", version, about = "Pi coding agent for the terminal")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<CliCommand>,

    /// Initial prompt. With --print, runs once and exits.
    #[arg(value_name = "PROMPT", trailing_var_arg = true)]
    pub prompt: Vec<String>,

    /// Run one prompt and print only the final assistant text.
    #[arg(short = 'p', long)]
    pub print: bool,

    /// Emit newline-delimited product events.
    #[arg(long)]
    pub json: bool,

    /// Output/control mode compatible with Pi: text, json, rpc (legacy v1), jsonrpc (JSON-RPC 2.0), or jsonrpc-mux (multi-session JSON-RPC 2.0 stdio server).
    #[arg(long, value_enum)]
    pub mode: Option<OutputMode>,

    /// Opt in to unified JSON-RPC 2.0 control plane framing over stdio (alias for `--mode jsonrpc`).
    #[arg(long, conflicts_with = "rpc_v1_compat")]
    pub jsonrpc: bool,

    /// Explicitly select legacy pi-rpc v1 flat JSON framing (default for `--mode rpc`; kept for compatibility).
    #[arg(long)]
    pub rpc_v1_compat: bool,

    /// Serve Agent Client Protocol stable v1 over stdin/stdout.
    #[arg(
        long,
        conflicts_with_all = ["print", "json", "mode", "session", "session_id", "prompt"]
    )]
    pub acp: bool,

    /// Ask the ACP client for permission before each tool call (including MCP tools).
    #[arg(long, requires = "acp")]
    pub acp_permissions: bool,

    /// Maximum seconds to wait for each ACP tool permission response.
    #[arg(long, requires = "acp_permissions", default_value_t = 300,
        value_parser = clap::value_parser!(u64).range(1..=86400))]
    pub acp_permission_timeout: u64,

    /// Tool permission mode (`default`, `accept-edits`, `auto`, `plan`, `dont-ask`, or `bypass`).
    /// Defaults to `settings.json` `permissions.defaultMode` or `bypass`.
    #[arg(long, value_name = "MODE")]
    pub permission_mode: Option<String>,

    /// Use the terminal alternate screen. This is the default.
    #[arg(long)]
    pub fullscreen: bool,

    /// Use main-screen mode instead of the default alternate screen.
    #[arg(long)]
    pub no_fullscreen: bool,

    /// Working directory override (defaults to current directory, or preset cwd when --workspace is set).
    #[arg(long, global = true)]
    pub cwd: Option<PathBuf>,

    /// Load a named multi-root workspace from <agent-dir>/workspaces.json.
    #[arg(long, value_name = "NAME")]
    pub workspace: Option<String>,

    /// Add an extra directory root to the active workspace. May be repeated.
    #[arg(long = "add-dir", value_name = "DIR")]
    pub additional_dirs: Vec<PathBuf>,

    /// Open an exact JSONL session path; creates it when absent.
    #[arg(long)]
    pub session: Option<PathBuf>,

    /// Continue the most recent session for the current directory.
    #[arg(
        short = 'c',
        long = "continue",
        conflicts_with_all = ["session", "session_id", "acp"]
    )]
    pub continue_session: bool,

    /// Opt in to replaying Safe in-flight tools and resuming an interrupted run on open.
    #[arg(long, conflicts_with_all = ["acp", "no_session"])]
    pub resume_run: bool,

    /// Keep this session in memory without writing conversation history.
    #[arg(long, conflicts_with = "acp")]
    pub no_session: bool,

    /// Directory for new sessions and session-ID lookup, including ACP sessions.
    #[arg(long)]
    pub session_dir: Option<String>,

    /// Use an exact project session ID, creating it when missing.
    #[arg(long, conflicts_with = "session")]
    pub session_id: Option<String>,

    /// Set the session display name.
    #[arg(short = 'n', long)]
    pub name: Option<String>,

    /// Initial model override. When omitted, models.json owns catalog selection.
    #[arg(long)]
    pub model: Option<String>,

    /// Initial reasoning level override.
    #[arg(long, value_enum)]
    pub thinking: Option<ThinkingLevelArg>,

    #[arg(
        long,
        env = "OPENAI_BASE_URL",
        default_value = "https://api.openai.com/v1"
    )]
    pub base_url: String,

    /// API key override. The default OpenAI-compatible provider also reads OPENAI_API_KEY.
    #[arg(long, hide_env_values = true)]
    pub api_key: Option<String>,

    /// Provider override paired with --model. Defaults to openai-compatible
    /// only when the registered model catalog cannot select a model.
    #[arg(long)]
    pub provider: Option<String>,

    /// Root for global skills and sessions (default: PI_AGENT_DIR or ~/.pi/agent).
    #[arg(long, env = "PI_AGENT_DIR", global = true)]
    pub agent_dir: Option<PathBuf>,

    /// Load a native plugin from a dynamic library or pi-plugin.toml. May be repeated.
    #[arg(long = "plugin", value_name = "PATH")]
    pub native_plugins: Vec<PathBuf>,

    /// Load a local, npm, or git JavaScript/TypeScript extension source. May be repeated.
    #[arg(short = 'e', long = "extension", value_name = "SOURCE")]
    pub extensions: Vec<String>,

    /// Disable automatic JavaScript/TypeScript extension discovery and built-in extensions.
    #[arg(long)]
    pub no_extensions: bool,

    /// Disable configured MCP servers for this run.
    #[arg(long)]
    pub no_mcp: bool,

    /// Inject an in-memory ephemeral MCP server (`NAME=JSON`) without writing to disk. May be repeated.
    #[arg(long = "mcp-server", value_name = "NAME=JSON")]
    pub mcp_servers: Vec<String>,

    /// Disable every tool for this run.
    #[arg(long)]
    pub no_tools: bool,

    /// Comma-separated allowlist of tool names to enable for this run.
    #[arg(
        short = 't',
        long = "tools",
        value_name = "TOOLS",
        value_delimiter = ','
    )]
    pub tools: Option<Vec<String>>,

    /// Disable startup network operations.
    #[arg(long)]
    pub offline: bool,

    /// Load skills from a Markdown file or directory. May be repeated.
    #[arg(long = "skill", value_name = "PATH")]
    pub skills: Vec<String>,

    /// Disable automatic skill discovery and loading.
    #[arg(long)]
    pub no_skills: bool,

    /// Load prompt templates from a Markdown file or directory. May be repeated.
    #[arg(long = "prompt-template", value_name = "PATH")]
    pub prompt_templates: Vec<String>,

    /// Disable automatic prompt template discovery and loading.
    #[arg(long)]
    pub no_prompt_templates: bool,

    /// Trust project-local settings and resources without prompting.
    #[arg(short = 'a', long, conflicts_with = "no_approve", global = true)]
    pub approve: bool,

    /// Do not trust project-local settings or resources.
    #[arg(long, conflicts_with = "approve", global = true)]
    pub no_approve: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum OutputMode {
    Text,
    Json,
    Rpc,
    Jsonrpc,
    #[value(name = "jsonrpc-mux")]
    JsonrpcMux,
}

impl OutputMode {
    pub const fn is_rpc(self) -> bool {
        matches!(self, Self::Rpc | Self::Jsonrpc)
    }

    pub const fn is_mux(self) -> bool {
        matches!(self, Self::JsonrpcMux)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ThinkingLevelArg {
    Off,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

impl From<ThinkingLevelArg> for pi_core::ThinkingLevel {
    fn from(value: ThinkingLevelArg) -> Self {
        match value {
            ThinkingLevelArg::Off => Self::Off,
            ThinkingLevelArg::Minimal => Self::Minimal,
            ThinkingLevelArg::Low => Self::Low,
            ThinkingLevelArg::Medium => Self::Medium,
            ThinkingLevelArg::High => Self::High,
            ThinkingLevelArg::Xhigh => Self::XHigh,
            ThinkingLevelArg::Max => Self::Max,
        }
    }
}

#[derive(Debug, Clone, Subcommand)]
pub enum CliCommand {
    /// Configure and inspect MCP servers without starting a session.
    #[command(disable_help_flag = true)]
    Mcp {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        arguments: Vec<String>,
    },
    /// Inspect runtime health, native ABI compatibility, storage, auth readiness, and recent error spans.
    Doctor {
        /// Render the diagnostic report as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Maintain the Hermes-managed skill library.
    Curator {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        arguments: Vec<String>,
    },
    Auth {
        #[command(subcommand)]
        command: AuthCommand,
    },
    /// Create, package, publish, install and manage native plugins.
    Plugin {
        #[command(subcommand)]
        command: PluginCommand,
    },
    /// Install and configure a JavaScript extension package.
    Install {
        source: String,
        /// Store the package in the current project's .pi directory.
        #[arg(short = 'l', long = "local")]
        local: bool,
    },
    /// Remove a configured JavaScript extension package.
    #[command(alias = "uninstall")]
    Remove {
        source: String,
        /// Remove the package from the current project's .pi directory.
        #[arg(short = 'l', long = "local")]
        local: bool,
    },
    /// List configured JavaScript extension packages.
    List,
    /// Update configured JavaScript extension packages.
    Update {
        /// Update the configured package matching this source.
        source: Option<String>,
        /// Update every configured extension package.
        #[arg(long)]
        extensions: bool,
        /// Update one configured extension package.
        #[arg(long = "extension", value_name = "SOURCE")]
        extension: Option<String>,
        /// Request a pi-rs self-update (not yet implemented).
        #[arg(long = "self")]
        self_update: bool,
        /// Request a model catalog refresh (not handled by the JS package manager).
        #[arg(long)]
        models: bool,
        /// Request all update targets (not yet implemented).
        #[arg(long)]
        all: bool,
        /// Force a self-update check. Has no effect on extension updates.
        #[arg(long)]
        force: bool,
    },
    /// Inspect and maintain the unified read-only Wiki memory library and Dreaming runs (works with or without a running daemon).
    Memory {
        #[command(subcommand)]
        command: MemoryCommand,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum MemoryCommand {
    /// Inspect active terminal memory provider, published Wiki revision, pending inbox-notes, and Dreaming state.
    Status {
        /// Render status as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Run a three-phase Wiki Dreaming consolidation pass (delegates to daemon if online, runs offline otherwise).
    Dream {
        /// Run even when no new incremental session activity exists, or supersede an existing pending review run.
        #[arg(long)]
        force: bool,
        /// Optional topical focus directive passed to Phase 1 Analyzers and the Phase 2 Organizer.
        #[arg(long, value_name = "TEXT")]
        focus: Option<String>,
        /// Run full Map/Reduce + Phase 3 verification in Staging without publishing or advancing committed cursors.
        #[arg(long)]
        dry_run: bool,
        /// Render Dreaming report as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Atomically publish a staged `pending_review` Dreaming run into a new immutable Wiki revision.
    Apply {
        /// Staging run ID to publish (`dream-...`).
        run_id: String,
        /// Render result as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Discard a staged `pending_review` Dreaming run and advance committed cursors past it.
    Discard {
        /// Staging run ID to discard (`dream-...`).
        run_id: String,
        /// Render result as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// List published immutable Wiki revisions (newest first).
    History {
        /// Render revision history as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
    /// Atomically roll back `current-revision.json` to an earlier verified Wiki revision.
    Rollback {
        /// Optional target revision number (defaults to the immediately preceding revision).
        target_revision: Option<u64>,
        /// Render result as machine-readable JSON.
        #[arg(long)]
        json: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum AuthCommand {
    /// Check the selected provider, model, or configured default without sending a model request.
    Check {
        #[arg(long)]
        provider: Option<String>,
        #[arg(long)]
        model: Option<String>,
        #[arg(long)]
        json: bool,
        /// Include the resolved credential in the output.
        #[arg(long)]
        credentials: bool,
        /// Inspect stored OAuth credentials without refreshing them.
        #[arg(long)]
        no_refresh: bool,
    },
    /// Store an API key or an existing OAuth access token.
    Login {
        /// Provider ID. Omit it to select from built-in and models.json providers.
        provider: Option<String>,
        /// Store an API key. When omitted, the secret is prompted without echo.
        #[arg(long, conflicts_with = "oauth_token")]
        api_key: bool,
        /// Run the provider's browser/device OAuth flow.
        #[arg(long, conflicts_with_all = ["api_key", "oauth_token", "token"])]
        oauth: bool,
        /// Store an existing OAuth access token. Currently supported by anthropic.
        #[arg(long, conflicts_with_all = ["api_key", "oauth"])]
        oauth_token: bool,
        /// Secret value. Prefer the hidden prompt to avoid shell history and process listings.
        #[arg(long, hide = true)]
        token: Option<String>,
        /// OAuth refresh token, retained for future automatic refresh support.
        #[arg(long, hide = true, requires = "oauth_token")]
        refresh_token: Option<String>,
        /// OAuth expiry as Unix epoch milliseconds.
        #[arg(long, requires = "oauth_token")]
        expires: Option<f64>,
    },
    /// Remove a stored provider credential.
    Logout { provider: String },
    /// Show configured credential types without printing secrets.
    Status { provider: Option<String> },
}

#[derive(Debug, Clone, Subcommand)]
pub enum PluginCommand {
    /// Create a native plugin crate and release workflow.
    New {
        path: PathBuf,
        /// Plugin/crate name (defaults to the destination directory name).
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = "plugin")]
        kind: pi_plugin_manager::authoring::PluginKind,
        /// Local pi-rs checkout or pi-plugin crate.
        #[arg(long, conflicts_with = "sdk_rev")]
        sdk: Option<PathBuf>,
        /// Exact SDK commit; defaults to the commit used to build this host.
        #[arg(long)]
        sdk_rev: Option<String>,
    },
    /// Build and verify a native plugin for this host's target.
    Package {
        #[arg(long, default_value = "Cargo.toml")]
        manifest_path: PathBuf,
        #[arg(short, long, default_value = "dist")]
        output: PathBuf,
        /// Cargo compilation cache, separate from the release output.
        #[arg(long)]
        target_dir: Option<PathBuf>,
        /// Require the existing Cargo.lock without updating dependency resolution.
        #[arg(long)]
        locked: bool,
        /// Build with the dev profile (release is the default).
        #[arg(long)]
        debug: bool,
    },
    /// Verify all checksums and this host's native binary compatibility.
    Verify {
        #[arg(default_value = "dist")]
        path: PathBuf,
        /// Only check bundle structure and checksums; do not load native code.
        #[arg(long)]
        integrity_only: bool,
    },
    /// Merge release bundles produced on separate native runners.
    Merge {
        #[arg(required = true, num_args = 1..)]
        bundles: Vec<PathBuf>,
        #[arg(short, long, default_value = "release")]
        output: PathBuf,
    },
    /// Publish a verified release through an authenticated GitHub CLI.
    Publish {
        #[command(subcommand)]
        destination: PluginPublishCommand,
    },
    /// Print a static registry JSON fragment for a verified local bundle.
    RegistryEntry {
        #[arg(default_value = "dist")]
        bundle: PathBuf,
        #[arg(long)]
        manifest_url: String,
    },
    /// Resolve, verify, and install a native plugin package.
    Install {
        /// Local package path, release manifest URL, GitHub release, or registry source.
        source: String,
        /// Install into the current project's .pi directory.
        #[arg(short = 'l', long = "local")]
        local: bool,
        /// Semver requirement applied to the requested plugin.
        #[arg(long)]
        version: Option<String>,
        /// Static registry index URL; also read from PI_PLUGIN_REGISTRY.
        #[arg(long, env = "PI_PLUGIN_REGISTRY")]
        registry: Option<String>,
    },
    /// List plugins recorded in plugins.lock.
    List {
        /// List the current project's plugins instead of global plugins.
        #[arg(short = 'l', long = "local")]
        local: bool,
    },
    /// Reconcile plugins.json into plugins.lock and the local package store.
    Sync {
        /// Reconcile the current project's plugins instead of global plugins.
        #[arg(short = 'l', long = "local")]
        local: bool,
        /// Static registry index URL; also read from PI_PLUGIN_REGISTRY.
        #[arg(long, env = "PI_PLUGIN_REGISTRY")]
        registry: Option<String>,
    },
    /// Remove an installed plugin.
    Remove {
        id: String,
        /// Remove from the current project's .pi directory.
        #[arg(short = 'l', long = "local")]
        local: bool,
    },
}

#[derive(Debug, Clone, Subcommand)]
pub enum PluginPublishCommand {
    Github {
        #[arg(long, default_value = "dist")]
        bundle: PathBuf,
        #[arg(long)]
        repo: String,
        /// Existing vX.Y.Z tag matching the plugin version.
        #[arg(long)]
        tag: String,
        /// Leave the release as a draft after uploading.
        #[arg(long)]
        draft: bool,
    },
}

impl Cli {
    pub fn acp_options(&self, sessions_dir: PathBuf) -> pi_acp::AcpOptions {
        let options = pi_acp::AcpOptions::new(std::sync::Arc::new(
            pi_session_store::JsonlSessionRepo::new(sessions_dir),
        ));
        if self.acp_permissions {
            options.request_tool_permissions(std::time::Duration::from_secs(
                self.acp_permission_timeout,
            ))
        } else {
            options
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn parse_pi() -> Self {
        Self::parse_from(std::env::args_os().map(normalize_pi_arg))
    }

    pub fn try_parse_pi_from(arguments: Vec<String>) -> Result<Self, clap::Error> {
        Self::try_parse_from(
            std::iter::once(OsString::from("pi"))
                .chain(arguments.into_iter().map(OsString::from))
                .map(normalize_pi_arg),
        )
    }

    pub fn fullscreen_enabled(&self) -> bool {
        self.fullscreen || !self.no_fullscreen
    }
}

pub fn normalize_pi_arg(argument: OsString) -> OsString {
    if argument == "-na" {
        OsString::from("--no-approve")
    } else if argument == "-ne" {
        OsString::from("--no-extensions")
    } else if argument == "-np" {
        OsString::from("--no-prompt-templates")
    } else if argument == "-ns" {
        OsString::from("--no-skills")
    } else if argument == "-nt" {
        OsString::from("--no-tools")
    } else {
        argument
    }
}

pub(crate) struct BuiltinFlagSchema {
    pub(crate) subcommands: BTreeSet<String>,
    pub(crate) long_options: BTreeSet<String>,
    pub(crate) long_value_options: BTreeSet<String>,
    pub(crate) short_value_options: BTreeSet<String>,
}

impl BuiltinFlagSchema {
    pub(crate) fn global() -> &'static Self {
        static SCHEMA: OnceLock<BuiltinFlagSchema> = OnceLock::new();
        SCHEMA.get_or_init(Self::from_clap)
    }

    fn from_clap() -> Self {
        let command = Cli::command();
        let mut subcommands = BTreeSet::new();
        for sub in command.get_subcommands() {
            subcommands.insert(sub.get_name().to_string());
            for alias in sub.get_all_aliases() {
                subcommands.insert(alias.to_string());
            }
        }
        let mut long_options = BTreeSet::from(["help".to_string(), "version".to_string()]);
        let mut long_value_options = BTreeSet::new();
        let mut short_value_options = BTreeSet::new();
        for arg in command.get_arguments() {
            let takes_values = arg.get_action().takes_values();
            if let Some(long) = arg.get_long() {
                long_options.insert(long.to_string());
                if takes_values {
                    long_value_options.insert(long.to_string());
                }
            }
            for alias in arg.get_all_aliases().into_iter().flatten() {
                long_options.insert(alias.to_string());
                if takes_values {
                    long_value_options.insert(alias.to_string());
                }
            }
            if takes_values {
                if let Some(short) = arg.get_short() {
                    short_value_options.insert(format!("-{short}"));
                }
                for alias in arg.get_all_short_aliases().into_iter().flatten() {
                    short_value_options.insert(format!("-{alias}"));
                }
            }
        }
        Self {
            subcommands,
            long_options,
            long_value_options,
            short_value_options,
        }
    }
}

/// Extracts unknown `--extension-flag` arguments registered by JS/TS extensions while
/// preserving every built-in option, value-bearing flag, and subcommand derived from [`Cli`].
pub fn split_extension_flags(
    arguments: Vec<String>,
) -> (Vec<String>, BTreeMap<String, serde_json::Value>) {
    let schema = BuiltinFlagSchema::global();
    let forces_prompt = arguments
        .iter()
        .take_while(|argument| argument.as_str() != "--")
        .any(|argument| matches!(argument.as_str(), "-p" | "--print" | "--json"));
    let mut consumes_next = false;
    let subcommand = arguments.iter().enumerate().find_map(|(index, argument)| {
        if consumes_next {
            consumes_next = false;
            return None;
        }
        if argument == "--" {
            return Some(false);
        }
        if let Some(long) = argument.strip_prefix("--") {
            let (name, has_value) = long
                .split_once('=')
                .map_or((long, false), |(name, _)| (name, true));
            consumes_next = !has_value && schema.long_value_options.contains(name);
            return None;
        }
        if schema.short_value_options.contains(argument.as_str()) {
            consumes_next = true;
            return None;
        }
        if argument.starts_with('-') {
            return None;
        }
        // MCP, doctor, memory, and daemon control commands carry their own `--json` flag that
        // belongs to the subcommand parser, not top-level prompt output mode.
        let is_daemon_json_subcommand =
            matches!(argument.as_str(), "daemon" | "approve" | "reject");
        let json_bearing_subcommand = (matches!(argument.as_str(), "mcp" | "doctor" | "memory")
            || is_daemon_json_subcommand)
            && !arguments[..index]
                .iter()
                .any(|arg| matches!(arg.as_str(), "-p" | "--print" | "--json"));
        Some(json_bearing_subcommand || (!forces_prompt && schema.subcommands.contains(argument)))
    });
    if subcommand == Some(true) {
        return (arguments, BTreeMap::new());
    }

    let mut cli_arguments = Vec::with_capacity(arguments.len());
    let mut values = BTreeMap::new();
    let mut positional_only = false;
    let mut consumes_next = false;
    let mut arguments = arguments.into_iter().peekable();
    while let Some(argument) = arguments.next() {
        if consumes_next {
            consumes_next = false;
            cli_arguments.push(argument);
            continue;
        }
        if positional_only || argument == "--" {
            positional_only = true;
            cli_arguments.push(argument);
            continue;
        }
        let Some(long) = argument.strip_prefix("--") else {
            consumes_next = schema.short_value_options.contains(argument.as_str());
            if !argument.starts_with('-') {
                positional_only = true;
            }
            cli_arguments.push(argument);
            continue;
        };
        let (name, explicit) = long
            .split_once('=')
            .map_or((long, None), |(name, value)| (name, Some(value)));
        if schema.long_options.contains(name) {
            consumes_next = explicit.is_none() && schema.long_value_options.contains(name);
            cli_arguments.push(argument);
            continue;
        }
        let value = explicit.map_or_else(
            || {
                arguments
                    .next_if(|next| !next.starts_with('-') && !next.starts_with('@'))
                    .map_or(serde_json::Value::Bool(true), serde_json::Value::String)
            },
            |value| serde_json::Value::String(value.to_string()),
        );
        values.insert(name.to_string(), value);
    }
    (cli_arguments, values)
}

#[cfg(test)]
mod flag_schema_sync_tests {
    use super::*;

    fn extract_ts_string_set(source: &str, const_name: &str) -> BTreeSet<String> {
        let marker = format!("const {const_name}");
        let start = source
            .find(&marker)
            .unwrap_or_else(|| panic!("missing `{marker}` in packages/pi/src/host/node-host.ts"));
        let rest = &source[start..];
        let set_open = rest
            .find("new Set([")
            .unwrap_or_else(|| panic!("missing `new Set([` for `{const_name}`"));
        let after_open = &rest[set_open + "new Set([".len()..];
        let set_close = after_open
            .find("])")
            .unwrap_or_else(|| panic!("missing `])` for `{const_name}`"));
        let body = &after_open[..set_close];

        let mut items = BTreeSet::new();
        for line in body.lines() {
            let trimmed = line.trim().trim_end_matches(',');
            if trimmed.is_empty() || trimmed.starts_with("//") {
                continue;
            }
            let unquoted = trimmed
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or_else(|| {
                    panic!(
                        "expected double-quoted string literal in `{const_name}`, got `{trimmed}`"
                    )
                });
            items.insert(unquoted.to_owned());
        }
        items
    }

    #[test]
    fn node_host_top_level_value_option_sets_match_clap_cli_schema() {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .and_then(|p| p.parent())
            .expect("workspace root")
            .to_path_buf();
        let node_host_path = workspace_root.join("packages/pi/src/host/node-host.ts");
        let source = std::fs::read_to_string(&node_host_path)
            .unwrap_or_else(|err| panic!("failed reading {}: {err}", node_host_path.display()));

        let ts_long = extract_ts_string_set(&source, "TOP_LEVEL_LONG_VALUE_OPTIONS");
        let ts_short = extract_ts_string_set(&source, "TOP_LEVEL_SHORT_VALUE_OPTIONS");
        let schema = BuiltinFlagSchema::global();

        assert_eq!(
            ts_long, schema.long_value_options,
            "TOP_LEVEL_LONG_VALUE_OPTIONS in packages/pi/src/host/node-host.ts drifted from Cli::command()"
        );
        assert_eq!(
            ts_short, schema.short_value_options,
            "TOP_LEVEL_SHORT_VALUE_OPTIONS in packages/pi/src/host/node-host.ts drifted from Cli::command()"
        );
    }
}
