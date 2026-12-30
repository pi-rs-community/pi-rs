use std::path::PathBuf;
use std::sync::RwLock;

use pi_js_plugin::package_manager::PackageManager as JsPackageManager;
use pi_session::OpenedJournal;
use pi_session_store::{ExactSessionIdResolution, JsonlSessionRepo};
use pi_settings::SettingsManager;

use super::Cli;

pub type AppConfig = pi_coding::Config;

static SCRUBBED_API_KEY_OVERRIDE: RwLock<Option<String>> = RwLock::new(None);

fn normalize_api_key_override(api_key: Option<String>) -> Option<String> {
    api_key
        .map(|val| val.trim().to_owned())
        .filter(|val| !val.is_empty())
}

/// Replaces the in-memory scrubbed `PI_API_KEY_OVERRIDE` value and returns the previous value.
pub fn replace_scrubbed_api_key_override(api_key: Option<String>) -> Option<String> {
    let normalized = normalize_api_key_override(api_key);
    let mut guard = SCRUBBED_API_KEY_OVERRIDE
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    std::mem::replace(&mut *guard, normalized)
}

/// Populates or clears the in-memory scrubbed `PI_API_KEY_OVERRIDE` value without mutating
/// process-wide OS environment variables.
pub fn set_scrubbed_api_key_override(api_key: Option<String>) {
    let _ = replace_scrubbed_api_key_override(api_key);
}

/// Captures `PI_API_KEY_OVERRIDE` into process-local memory and removes it from the process
/// environment so child shell/tool processes never inherit it.
///
/// # Safety
/// Must be called on the main thread before spawning the Tokio runtime or any background threads.
pub unsafe fn scrub_api_key_override_env() {
    let captured =
        normalize_api_key_override(std::env::var(pi_coding::PI_API_KEY_OVERRIDE_ENV).ok());
    // SAFETY: caller guarantees single-threaded startup before any worker threads exist.
    unsafe {
        std::env::remove_var(pi_coding::PI_API_KEY_OVERRIDE_ENV);
    }
    set_scrubbed_api_key_override(captured);
}

pub(crate) fn current_api_key_override() -> Option<String> {
    normalize_api_key_override(std::env::var(pi_coding::PI_API_KEY_OVERRIDE_ENV).ok()).or_else(
        || {
            SCRUBBED_API_KEY_OVERRIDE
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone()
        },
    )
}

pub struct PreparedSessionLaunch {
    pub startup_name: Option<String>,
    pub create_session_id: Option<String>,
    pub resumed_journal: Option<OpenedJournal>,
}

pub fn resolve_app_config(cli: &Cli) -> Result<AppConfig, String> {
    let agent_dir = cli
        .agent_dir
        .clone()
        .or_else(pi_coding::default_agent_dir)
        .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_string())?;
    let workspace_preset = cli
        .workspace
        .as_deref()
        .map(str::trim)
        .map(|name| {
            (!name.is_empty())
                .then(|| name.to_string())
                .ok_or_else(|| "--workspace requires a non-empty preset name".to_string())
        })
        .transpose()?;
    let (workspace_preset, cwd) = match (&cli.cwd, &workspace_preset) {
        (Some(explicit_cwd), Some(preset_name)) => {
            let cwd = std::fs::canonicalize(explicit_cwd).map_err(|error| {
                format!("cannot access cwd {}: {error}", explicit_cwd.display())
            })?;
            let canonical_name = pi_coding::resolve_workspace_preset_name(&agent_dir, preset_name)
                .unwrap_or_else(|_| preset_name.clone());
            (Some(canonical_name), cwd)
        }
        (Some(explicit_cwd), None) => (
            None,
            std::fs::canonicalize(explicit_cwd).map_err(|error| {
                format!("cannot access cwd {}: {error}", explicit_cwd.display())
            })?,
        ),
        (None, Some(preset_name)) => {
            let (canonical_name, cwd) =
                pi_coding::resolve_workspace_preset(&agent_dir, preset_name)?;
            (Some(canonical_name), cwd)
        }
        (None, None) => (
            None,
            std::fs::canonicalize(".").map_err(|error| format!("cannot access cwd .: {error}"))?,
        ),
    };
    let mut additional_dirs = Vec::with_capacity(cli.additional_dirs.len());
    for dir in &cli.additional_dirs {
        let candidate = if dir.is_absolute() {
            dir.clone()
        } else {
            cwd.join(dir)
        };
        let resolved = std::fs::canonicalize(&candidate)
            .map_err(|error| format!("cannot access --add-dir {}: {error}", dir.display()))?;
        if !resolved.is_dir() {
            return Err(format!("--add-dir is not a directory: {}", dir.display()));
        }
        additional_dirs.push(resolved);
    }
    let mut config = AppConfig::new(cwd, agent_dir);
    config.workspace_preset = workspace_preset;
    config.additional_dirs = additional_dirs;
    if let Some(session_path) = &cli.session {
        config.session_path.clone_from(session_path);
    }
    config.apply_session_dir_setting(cli.session_dir.as_deref(), cli.session.is_some());
    config.model = cli.model.clone().filter(|model| !model.trim().is_empty());
    config.thinking = cli.thinking.map(Into::into);
    config.base_url.clone_from(&cli.base_url);
    config.requested_provider = cli
        .provider
        .clone()
        .filter(|provider| !provider.trim().is_empty());
    config.provider = config
        .requested_provider
        .clone()
        .unwrap_or_else(|| "openai-compatible".to_string());
    config.api_key = cli
        .api_key
        .clone()
        .filter(|key| !key.trim().is_empty())
        .or_else(current_api_key_override)
        .or_else(|| {
            (config.provider == "openai-compatible")
                .then(|| std::env::var("OPENAI_API_KEY").ok())
                .flatten()
                .filter(|key| !key.trim().is_empty())
        });
    config.trust_override = cli
        .approve
        .then_some(true)
        .or(cli.no_approve.then_some(false));
    config.native_plugins.clone_from(&cli.native_plugins);
    config.extensions.clone_from(&cli.extensions);
    config.discover_extensions = !cli.no_extensions;
    // MCP is a built-in extension in the Pi product. Explicit -e sources remain
    // independent when automatic/built-in extensions are disabled.
    config.load_mcp_config = !cli.no_mcp && !cli.no_extensions;
    let ephemeral_env = std::env::var(pi_coding::EPHEMERAL_MCP_SERVERS_ENV).ok();
    config.ephemeral_mcp_servers =
        resolve_ephemeral_mcp_servers(ephemeral_env.as_deref(), &cli.mcp_servers)?;
    config.disable_tools = cli.no_tools;
    config.selected_tools = cli.tools.as_ref().map(|tools| {
        tools
            .iter()
            .map(|name| name.trim().to_string())
            .filter(|name| !name.is_empty())
            .collect()
    });
    config.offline = cli.offline
        || std::env::var("PI_OFFLINE").is_ok_and(|value| {
            value == "1" || value.eq_ignore_ascii_case("true") || value.eq_ignore_ascii_case("yes")
        });
    config.discover_skills = !cli.no_skills;
    config.set_skill_paths(cli.skills.iter().cloned());
    config.discover_prompt_templates = !cli.no_prompt_templates;
    config.set_prompt_paths(cli.prompt_templates.iter().cloned());
    Ok(config)
}

pub fn resolve_ephemeral_mcp_servers(
    env_raw: Option<&str>,
    cli_specs: &[String],
) -> Result<Vec<pi_coding::EphemeralMcpServer>, String> {
    let mut servers = match env_raw {
        Some(raw) => pi_coding::parse_ephemeral_mcp_env(raw)?,
        None => Vec::new(),
    };
    for spec in cli_specs {
        let parsed = pi_coding::parse_ephemeral_mcp_spec(spec)?;
        servers.retain(|existing| existing.name != parsed.name);
        servers.push(parsed);
    }
    Ok(servers)
}

pub async fn prepare_session_launch(
    cli: &Cli,
    config: &mut AppConfig,
    session_dir_override: Option<&str>,
) -> Result<PreparedSessionLaunch, String> {
    let startup_name = cli
        .name
        .as_deref()
        .map(str::trim)
        .map(|name| {
            (!name.is_empty())
                .then(|| name.to_string())
                .ok_or_else(|| "--name requires a non-empty value".to_string())
        })
        .transpose()?;
    let initial_create_session_id = cli.no_session.then(|| cli.session_id.clone()).flatten();
    let session_id = cli.session_id.clone();
    let no_session = cli.no_session;
    let continue_session = cli.continue_session;
    let acp = cli.acp;
    let has_explicit_session = cli.session.is_some();
    let owned_session_dir_override = session_dir_override.map(str::to_owned);
    let mut session_path = config.session_path.clone();
    let agent_dir = config.agent_dir.clone();
    let cwd = config.cwd.clone();
    let workspace_preset = config.workspace_preset.clone();

    let (session_path, create_session_id, session_exists) =
        tokio::task::spawn_blocking(move || {
            let mut create_session_id = initial_create_session_id;
            if let Some(session_id) = &session_id
                && !no_session
            {
                let sessions_root = session_path
                    .parent()
                    .map_or_else(|| agent_dir.join("sessions"), PathBuf::from);
                let resolution = if let Some(preset) = workspace_preset.as_deref() {
                    if owned_session_dir_override
                        .as_deref()
                        .is_some_and(|path| !path.trim().is_empty())
                    {
                        JsonlSessionRepo::resolve_exact_id_in_directory(
                            &sessions_root,
                            &cwd,
                            session_id,
                        )
                    } else {
                        let bucket = pi_coding::workspace_session_directory_name(preset);
                        JsonlSessionRepo::new(sessions_root)
                            .resolve_exact_id_in_bucket(&bucket, &cwd, session_id)
                    }
                } else {
                    JsonlSessionRepo::new(sessions_root).resolve_exact_id(&cwd, session_id)
                }
                .map_err(|error| error.to_string())?;
                match resolution {
                    ExactSessionIdResolution::Existing(metadata) => {
                        session_path = metadata.path;
                    }
                    ExactSessionIdResolution::New { id, path, .. } => {
                        session_path = path;
                        create_session_id = Some(id);
                    }
                }
            } else if continue_session && !no_session {
                let probe_target = if owned_session_dir_override
                    .as_deref()
                    .is_some_and(|path| !path.trim().is_empty())
                {
                    let sessions_root = session_path
                        .parent()
                        .map_or_else(|| agent_dir.join("sessions"), PathBuf::from);
                    JsonlSessionRepo::allocate_new_in_directory(&sessions_root, &cwd)
                        .map_err(|error| error.to_string())?
                } else {
                    let repo = JsonlSessionRepo::new(agent_dir.join("sessions"));
                    if let Some(preset) = workspace_preset.as_deref() {
                        let bucket = pi_coding::workspace_session_directory_name(preset);
                        repo.allocate_new_in_bucket(&bucket, &cwd)
                    } else {
                        repo.allocate_new(&cwd)
                    }
                    .map_err(|error| error.to_string())?
                };
                if let Some(recent_path) = pi_tui_runtime::most_recent_session_path(
                    &probe_target.path,
                    &cwd,
                    workspace_preset.as_deref(),
                ) {
                    session_path = recent_path;
                } else {
                    session_path = probe_target.path;
                    create_session_id = Some(probe_target.id);
                }
            } else if !acp
                && !no_session
                && !has_explicit_session
                && owned_session_dir_override
                    .as_deref()
                    .is_none_or(|path| path.trim().is_empty())
            {
                let repo = JsonlSessionRepo::new(agent_dir.join("sessions"));
                let target = if let Some(preset) = workspace_preset.as_deref() {
                    let bucket = pi_coding::workspace_session_directory_name(preset);
                    repo.allocate_new_in_bucket(&bucket, &cwd)
                } else {
                    repo.allocate_new(&cwd)
                }
                .map_err(|error| error.to_string())?;
                session_path = target.path;
                create_session_id = Some(target.id);
            }
            let session_exists = !acp && !no_session && session_path.exists();
            Ok::<_, String>((session_path, create_session_id, session_exists))
        })
        .await
        .map_err(|error| format!("session launch preparation task failed: {error}"))??;

    let use_sqlite_default = !acp
        && !no_session
        && !has_explicit_session
        && cli
            .session_dir
            .as_deref()
            .or(session_dir_override)
            .is_none_or(|path| path.trim().is_empty());

    config.session_path = session_path;
    let mut sqlite_resumed = None;
    if use_sqlite_default
        && (cli.session_id.is_some() || cli.continue_session)
        && (config.agent_dir.join("sessions.db").exists()
            || config.agent_dir.join("sessions").exists())
    {
        use pi_session::SessionRepository;
        let repo = pi_coding::SqliteSessionRepo::open_with_lease_owner(
            config.agent_dir.join("sessions.db"),
            Some(&config.agent_dir.join("sessions")),
            pi_coding::LeaseHolderKind::Cli,
            "cli",
            60_000,
        )
        .map_err(|err| err.to_string())?;
        if let Some(ref exact_id) = cli.session_id {
            match repo.open(exact_id).await {
                Ok(opened) => {
                    sqlite_resumed = Some(opened);
                }
                Err(pi_session::HistoryError::NotFound(_)) => {}
                Err(err) => return Err(err.to_string()),
            }
        } else if cli.continue_session {
            let summaries = repo.list().await.map_err(|err| err.to_string())?;
            let target_cwd = comparable_cwd(&config.cwd);
            let target_preset = config.workspace_preset.as_deref();
            let matched = summaries.into_iter().find(|summary| {
                let (preset, _) =
                    pi_coding::parse_workspace_preset_metadata(summary.metadata.as_deref());
                if target_preset.is_some() {
                    preset.as_deref() == target_preset
                } else {
                    preset.is_none()
                        && summary
                            .wire_fields
                            .get(pi_coding::WORKSPACE_WIRE_CWD_KEY)
                            .and_then(|raw| serde_json::from_str::<PathBuf>(raw.get()).ok())
                            .is_some_and(|saved_cwd: PathBuf| {
                                comparable_cwd(saved_cwd.as_path()) == target_cwd
                            })
                }
            });
            if let Some(summary) = matched
                && let Some(ref key) = summary.storage_key
            {
                let opened = repo.open(key).await.map_err(|err| err.to_string())?;
                sqlite_resumed = Some(opened);
            }
        }
    }

    let resumed_journal = if let Some(opened) = sqlite_resumed {
        adopt_resumed_opened_journal(opened, cli, config).await?
    } else if session_exists {
        let opened = pi_session_store::open_jsonl_journal_with_sync_policy(
            &config.session_path,
            config.session_sync_policy,
        )
        .await
        .map_err(|error| error.to_string())?;
        adopt_resumed_opened_journal(opened, cli, config).await?
    } else {
        None
    };
    Ok(PreparedSessionLaunch {
        startup_name,
        create_session_id: if resumed_journal.is_some() {
            None
        } else {
            create_session_id
        },
        resumed_journal,
    })
}

fn comparable_cwd(path: &std::path::Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

async fn adopt_resumed_opened_journal(
    opened: pi_session::OpenedJournal,
    cli: &Cli,
    config: &mut AppConfig,
) -> Result<Option<pi_session::OpenedJournal>, String> {
    use pi_coding::SessionHeaderWorkspaceExt;
    let resumed_cwd = opened
        .header()
        .cwd()
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "resumed session header does not contain a cwd".to_string())?;
    config.cwd = tokio::task::spawn_blocking(move || {
        std::fs::canonicalize(&resumed_cwd).map_err(|error| {
            format!(
                "cannot access resumed session cwd {}: {error}",
                resumed_cwd.display()
            )
        })
    })
    .await
    .map_err(|error| format!("resumed cwd canonicalization task failed: {error}"))??;
    if cli.workspace.is_none() {
        let (saved_preset, _) =
            pi_coding::parse_workspace_preset_metadata(opened.header().metadata.as_deref());
        config.workspace_preset = saved_preset;
    }
    Ok(Some(opened))
}

pub(crate) const JS_HOST_EXEC_GUARD_ENV: &str = "PI_RS_JS_HOST_EXEC";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsHostExecPlan {
    pub program: PathBuf,
    pub args: Vec<String>,
    pub entrypoint: PathBuf,
}

impl JsHostExecPlan {
    pub fn with_forwarded_args(mut self, arguments: &[String]) -> Self {
        self.args.extend(arguments.iter().cloned());
        self
    }
}

fn discover_js_host_entrypoint(explicit_entrypoint: Option<&std::path::Path>) -> Option<PathBuf> {
    let exe = std::env::current_exe().ok();
    discover_js_host_entrypoint_for_exe(explicit_entrypoint, exe.as_deref())
}

fn discover_js_host_entrypoint_for_exe(
    explicit_entrypoint: Option<&std::path::Path>,
    current_exe: Option<&std::path::Path>,
) -> Option<PathBuf> {
    if let Some(path) = explicit_entrypoint {
        return path.is_file().then(|| path.to_path_buf());
    }
    for env_key in ["PI_JS_HOST_BIN", "PI_CLI_SCRIPT_ENTRYPOINT"] {
        if let Ok(raw) = std::env::var(env_key) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                let candidate = PathBuf::from(trimmed);
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
    }
    if let Some(exe) = current_exe {
        let mut exe_dirs = Vec::new();
        if let Ok(canon) = std::fs::canonicalize(exe)
            && let Some(dir) = canon.parent()
        {
            exe_dirs.push(dir.to_path_buf());
        }
        if let Some(dir) = exe.parent() {
            let owned = dir.to_path_buf();
            if !exe_dirs.contains(&owned) {
                exe_dirs.push(owned);
            }
        }
        for exe_dir in exe_dirs {
            for rel in [
                "pi.js",
                "../lib/pi/pi.js",
                "../lib/pi/dist/bin/pi.js",
                "../dist/bin/pi.js",
                "../cli/dist/bin/pi.js",
                "../../@pi-rs/cli/dist/bin/pi.js",
            ] {
                let candidate = exe_dir.join(rel);
                if candidate.is_file() {
                    return Some(candidate);
                }
            }
        }
        for ancestor in exe.ancestors().skip(1).take(4) {
            let candidate = ancestor.join("packages/pi/dist/bin/pi.js");
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

fn node_program_available(program: &std::path::Path) -> bool {
    if program.components().count() > 1 {
        return program.is_file();
    }
    let Some(path_env) = std::env::var_os("PATH") else {
        return false;
    };
    for dir in std::env::split_paths(&path_env) {
        let candidate = dir.join(program);
        if candidate.is_file() {
            return true;
        }
        #[cfg(windows)]
        {
            if candidate.with_extension("exe").is_file() {
                return true;
            }
        }
    }
    false
}

pub fn resolve_js_host_exec_plan(
    config: &AppConfig,
    project_trusted: bool,
    host_available: bool,
    settings: &SettingsManager,
    explicit_entrypoint: Option<&std::path::Path>,
    recursion_guarded: bool,
) -> Option<JsHostExecPlan> {
    if host_available
        || recursion_guarded
        || !javascript_host_required(config, project_trusted, settings)
    {
        return None;
    }
    let entrypoint = discover_js_host_entrypoint(explicit_entrypoint)?;
    let program = std::env::var_os("PI_NODE_BIN")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("node"));
    Some(JsHostExecPlan {
        program,
        args: vec![entrypoint.to_string_lossy().into_owned()],
        entrypoint,
    })
}

/// Zero-dependency argv forwarder for opt-in Always-On daemon commands (`daemon`, `attach`,
/// `approve`, `reject`): `execvp`s sibling/`PATH` `pi-daemon` when installed, or returns an
/// actionable opt-in installation hint when `pi-daemon` is absent.
pub(crate) fn try_forward_daemon_argv(arguments: &[String]) -> Option<Result<i32, String>> {
    let subcommand_idx = detect_daemon_subcommand_index(arguments)?;
    let subcommand = arguments[subcommand_idx].as_str();
    let daemon_bin = match resolve_pi_daemon_binary() {
        Ok(Some(bin)) => bin,
        Ok(None) => {
            return Some(Err(
                "pi-daemon is not installed. Install @pi-rs/daemon (or run `./scripts/install-local-pi.sh --with-daemon`) to use background daemon, schedule, attach, approve, reject, and remote gateway commands."
                    .to_string(),
            ));
        }
        Err(err) => return Some(Err(err)),
    };

    let mut forwarded = Vec::with_capacity(arguments.len());
    for (idx, arg) in arguments.iter().enumerate() {
        if idx == subcommand_idx && subcommand == "daemon" {
            continue;
        }
        forwarded.push(arg);
    }

    let mut cmd = std::process::Command::new(&daemon_bin);
    cmd.args(&forwarded);
    if let Some(key) = current_api_key_override() {
        cmd.env(pi_coding::PI_API_KEY_OVERRIDE_ENV, key);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = cmd.exec();
        Some(Err(format!(
            "failed to exec `{}`: {error}",
            daemon_bin.display()
        )))
    }
    #[cfg(not(unix))]
    {
        match cmd.status() {
            Ok(status) => Some(Ok(status.code().unwrap_or(1))),
            Err(error) => Some(Err(format!(
                "failed to launch `{}`: {error}",
                daemon_bin.display()
            ))),
        }
    }
}

pub(crate) fn detect_daemon_subcommand_index(arguments: &[String]) -> Option<usize> {
    let schema = super::args::BuiltinFlagSchema::global();
    let mut consumes_next = false;
    for (idx, arg) in arguments.iter().enumerate() {
        if consumes_next {
            consumes_next = false;
            continue;
        }
        if matches!(arg.as_str(), "--" | "-p" | "--print" | "--json" | "--acp") {
            return None;
        }
        if let Some(long) = arg.strip_prefix("--") {
            let (name, has_eq) = long
                .split_once('=')
                .map_or((long, false), |(n, _)| (n, true));
            if !has_eq && schema.long_value_options.contains(name) {
                consumes_next = true;
            }
            continue;
        }
        if schema.short_value_options.contains(arg.as_str()) {
            consumes_next = true;
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        return matches!(arg.as_str(), "daemon" | "attach" | "approve" | "reject").then_some(idx);
    }
    None
}

fn resolve_pi_daemon_binary() -> Result<Option<PathBuf>, String> {
    if let Some(override_bin) = std::env::var_os("PI_DAEMON_BIN") {
        let p = PathBuf::from(override_bin);
        if !p.as_os_str().is_empty() {
            if p.is_file() {
                return Ok(Some(p));
            }
            return Err(format!("PI_DAEMON_BIN does not exist: {}", p.display()));
        }
    }
    let bin_name = if cfg!(windows) {
        "pi-daemon.exe"
    } else {
        "pi-daemon"
    };
    if let Ok(exe) = std::env::current_exe() {
        for candidate_exe in [std::fs::canonicalize(&exe).ok(), Some(exe)]
            .into_iter()
            .flatten()
        {
            if let Some(dir) = candidate_exe.parent() {
                let sibling = dir.join(bin_name);
                if sibling.is_file() {
                    return Ok(Some(sibling));
                }
            }
        }
    }
    if let Some(path_env) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_env) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let candidate = dir.join(bin_name);
            if candidate.is_file() {
                return Ok(Some(candidate));
            }
        }
    }
    Ok(None)
}

/// Resolves a Node JS host re-exec plan for `pi --mode jsonrpc-mux` so desktop/IDE
/// hosts transparently get JS/TS extension support whenever Node and `pi.js` are present
/// and `--no-extensions` was not passed, while gracefully falling back to pure native mux
/// when Node or `pi.js` is absent.
pub(crate) fn resolve_mux_js_host_exec_plan(
    no_extensions: bool,
    host_available: bool,
    recursion_guarded: bool,
) -> Option<JsHostExecPlan> {
    if no_extensions || host_available || recursion_guarded {
        return None;
    }
    let entrypoint = discover_js_host_entrypoint(None)?;
    let program = std::env::var_os("PI_NODE_BIN")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("node"));
    if !node_program_available(&program) {
        return None;
    }
    Some(JsHostExecPlan {
        program,
        args: vec![entrypoint.to_string_lossy().into_owned()],
        entrypoint,
    })
}

pub(crate) fn try_exec_js_host(plan: &JsHostExecPlan) -> Result<i32, String> {
    let mut command = std::process::Command::new(&plan.program);
    command.args(&plan.args).env(JS_HOST_EXEC_GUARD_ENV, "1");
    if let Some(key) = current_api_key_override() {
        command.env(pi_coding::PI_API_KEY_OVERRIDE_ENV, key);
    }
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let error = command.exec();
        Err(format!(
            "failed to exec JavaScript host `{}` with `{}`: {error}",
            plan.program.display(),
            plan.entrypoint.display()
        ))
    }
    #[cfg(not(unix))]
    {
        let status = command.status().map_err(|error| {
            format!(
                "failed to launch JavaScript host `{}` with `{}`: {error}",
                plan.program.display(),
                plan.entrypoint.display()
            )
        })?;
        Ok(status.code().unwrap_or(1))
    }
}

pub fn ensure_javascript_host_available(
    config: &AppConfig,
    project_trusted: bool,
    host_available: bool,
    settings: &SettingsManager,
) -> Result<(), String> {
    if host_available || !javascript_host_required(config, project_trusted, settings) {
        return Ok(());
    }
    Err(
        "JavaScript/TypeScript extensions are active for this run, but this executable uses the native-only Rust adapter.\n\
From a pi-rs source checkout, run `./scripts/pi-dev ...`; installed users should run the `@pi-rs/cli` npm launcher.\n\
Pass `--no-extensions` to disable configured and automatic extensions; explicit `-e`/`--extension` sources must also be removed."
            .to_string(),
    )
}

pub fn javascript_host_required(
    config: &AppConfig,
    project_trusted: bool,
    settings: &SettingsManager,
) -> bool {
    JsPackageManager::with_settings_context(
        config.javascript_resolve_request(project_trusted),
        settings.clone(),
        config.settings_context(project_trusted),
    )
    .requires_javascript_host()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovers_npm_sibling_cli_js_entrypoint_from_platform_package_exe() {
        let dir = tempfile::tempdir().unwrap();
        let platform_exe = dir.path().join("node_modules/@pi-rs/cli-darwin-arm64/pi");
        let cli_js = dir.path().join("node_modules/@pi-rs/cli/dist/bin/pi.js");
        std::fs::create_dir_all(platform_exe.parent().unwrap()).unwrap();
        std::fs::create_dir_all(cli_js.parent().unwrap()).unwrap();
        std::fs::write(&platform_exe, "#!/bin/sh\n").unwrap();
        std::fs::write(&cli_js, "// pi.js\n").unwrap();

        let found = discover_js_host_entrypoint_for_exe(None, Some(&platform_exe));
        assert_eq!(
            found.map(|p| std::fs::canonicalize(&p).unwrap_or(p)),
            Some(std::fs::canonicalize(&cli_js).unwrap())
        );
    }

    #[test]
    fn detect_daemon_subcommand_index_uses_builtin_flag_schema() {
        let args = |items: &[&str]| items.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        assert_eq!(
            detect_daemon_subcommand_index(&args(&[
                "--permission-mode",
                "auto",
                "daemon",
                "status"
            ])),
            Some(2)
        );
        assert_eq!(
            detect_daemon_subcommand_index(&args(&["--permission-mode", "daemon", "hello"])),
            None
        );
        assert_eq!(
            detect_daemon_subcommand_index(&args(&[
                "--mcp-server",
                "demo={\"command\":\"echo\"}",
                "daemon",
                "status"
            ])),
            Some(2)
        );
        assert_eq!(
            detect_daemon_subcommand_index(&args(&["--mcp-server", "daemon", "hello"])),
            None
        );
    }

    #[test]
    fn set_scrubbed_api_key_override_populates_resolve_app_config_without_ambient_env() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path().join("agent");
        let cwd = dir.path().join("project");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();

        let previous = replace_scrubbed_api_key_override(Some("  sk-from-js-host  ".to_owned()));
        struct ResetGuard(Option<String>);
        impl Drop for ResetGuard {
            fn drop(&mut self) {
                set_scrubbed_api_key_override(self.0.take());
            }
        }
        let _reset = ResetGuard(previous);

        assert!(std::env::var_os(pi_coding::PI_API_KEY_OVERRIDE_ENV).is_none());

        let cli = Cli::try_parse_pi_from(vec![
            "--agent-dir".to_owned(),
            agent_dir.to_string_lossy().into_owned(),
            "--cwd".to_owned(),
            cwd.to_string_lossy().into_owned(),
            "--provider".to_owned(),
            "anthropic".to_owned(),
        ])
        .unwrap();
        let config = resolve_app_config(&cli).unwrap();
        assert_eq!(config.api_key.as_deref(), Some("sk-from-js-host"));
    }
}
