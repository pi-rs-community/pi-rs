#![warn(unreachable_pub)]

mod cli;
mod commands;
mod markdown;
mod modes;
mod tui;

use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::sync::Arc;

use cli::{
    AuthCommand, Cli, CliCommand, OutputMode, ensure_javascript_host_available,
    evaluate_noninteractive_project_trust, javascript_host_required, prepare_session_launch,
    resolve_app_config, resolve_project_trust_with_js_host, split_extension_flags,
};
use commands::curator::CuratorDispatch;
use modes::{
    CliMode, CliShutdown, InteractiveRequestReceivers, finish_run, input::resolve_input,
    rpc::RpcSignals, run_mode_with_shutdown,
};
use pi_coding::ProductSessionFactory;
use pi_js_plugin::JsPluginHost;
use pi_plugin::PresentationMode;
use pi_session::{PluginContextBinding, SessionManager};
use pi_settings::SettingsManager;

/// Runs the product using the process argument vector and only native Rust plugins.
pub async fn run_from_env() -> Result<(), String> {
    completed_with_exit_code(run_from_env_with_exit_code().await?)
}

/// Runs the native CLI and preserves command-specific process exit codes.
pub async fn run_from_env_with_exit_code() -> Result<i32, String> {
    run_with_exit_code(Cli::parse_pi(), None, BTreeMap::new()).await
}

/// Runs the product as a Node-hosted application. `arguments` excludes the
/// executable name, matching `process.argv.slice(2)`.
pub async fn run_with_js_host(
    arguments: Vec<String>,
    js_host: Arc<dyn JsPluginHost>,
) -> Result<(), String> {
    completed_with_exit_code(run_with_js_host_and_exit_code(arguments, js_host).await?)
}

/// Node-hosted CLI entry point preserving readiness command exit codes.
pub async fn run_with_js_host_and_exit_code(
    arguments: Vec<String>,
    js_host: Arc<dyn JsPluginHost>,
) -> Result<i32, String> {
    let (arguments, extension_flag_values) = split_extension_flags(arguments);
    let cli = match Cli::try_parse_pi_from(arguments) {
        Ok(cli) => cli,
        Err(error)
            if matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) =>
        {
            print!("{error}");
            return Ok(0);
        }
        Err(error) => return Err(error.to_string()),
    };
    run_with_exit_code(cli, Some(js_host), extension_flag_values).await
}

fn completed_with_exit_code(code: i32) -> Result<(), String> {
    match code {
        0 => Ok(()),
        1 => Err("authentication is not ready".into()),
        2 => Err("authentication configuration is invalid".into()),
        code => Err(format!("command exited with status {code}")),
    }
}

async fn run_with_exit_code(
    #[cfg_attr(not(feature = "daemon"), allow(unused_mut))] mut cli: Cli,
    js_host: Option<Arc<dyn JsPluginHost>>,
    extension_flag_values: BTreeMap<String, serde_json::Value>,
) -> Result<i32, String> {
    // Workspace deliberately uses rustls's `ring` provider to avoid native `aws-lc-sys`/cmake builds.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    if let Some(CliCommand::Doctor { json }) = &cli.command {
        return commands::doctor::run(&cli, *json).await;
    }
    #[cfg(feature = "daemon")]
    if let Some(CliCommand::Daemon { command }) = &cli.command {
        return commands::daemon::run_daemon(&cli, command).await;
    }
    #[cfg(not(feature = "daemon"))]
    if let Some(subcommand) = match &cli.command {
        Some(CliCommand::Daemon { .. }) => Some("daemon"),
        Some(CliCommand::Approve { .. }) => Some("approve"),
        Some(CliCommand::Reject { .. }) => Some("reject"),
        Some(CliCommand::Attach { .. }) => Some("attach"),
        _ => None,
    } {
        return Err(daemon_feature_disabled_error(subcommand));
    }
    if let Some(CliCommand::Memory { command }) = &cli.command {
        return commands::memory::run_memory(&cli, command).await;
    }
    #[cfg(feature = "daemon")]
    if let Some(CliCommand::Approve {
        approval_id,
        session,
        json,
    }) = &cli.command
    {
        return commands::daemon::run_approve(&cli, approval_id, *session, *json).await;
    }
    #[cfg(feature = "daemon")]
    if let Some(CliCommand::Reject {
        approval_id,
        reason,
        silent,
        json,
    }) = &cli.command
    {
        return commands::daemon::run_reject(&cli, approval_id, reason.as_deref(), *silent, *json)
            .await;
    }
    #[cfg(feature = "daemon")]
    if let Some(CliCommand::Attach { target, takeover }) = cli.command.clone() {
        match modes::attach::run_attach(&cli, target.as_deref(), takeover).await? {
            modes::attach::AttachExit::Detached => return Ok(0),
            modes::attach::AttachExit::Takeover(resume_target) => {
                cli.command = None;
                cli.prompt.clear();
                cli.workspace = None;
                cli.session_id = None;
                cli.session = Some(resume_target.session_jsonl_path);
                cli.cwd = Some(resume_target.worktree_cwd);
            }
        }
    }
    if let Some(CliCommand::Auth {
        command: command @ AuthCommand::Check { .. },
    }) = &cli.command
    {
        return commands::auth::check(&resolve_app_config(&cli)?, command).await;
    }
    if let Some(CliCommand::Mcp { arguments }) = &cli.command {
        let config = resolve_app_config(&cli)?;
        let settings = SettingsManager::new(&config.agent_dir);
        let (_project_trust, trusted) = evaluate_noninteractive_project_trust(
            &config.agent_dir,
            &config.cwd,
            config.trust_override,
            &settings,
        )?;
        return commands::mcp::run(
            arguments,
            &commands::mcp::McpCommandContext {
                cwd: config.cwd,
                agent_dir: config.agent_dir,
                project_trusted: trusted,
            },
        )
        .await;
    }
    let signals = (cli.mode == Some(OutputMode::Rpc))
        .then(RpcSignals::new)
        .transpose()?;
    run(cli, js_host, extension_flag_values, signals.as_ref()).await?;
    Ok(signals.as_ref().map_or(0, RpcSignals::exit_code))
}

async fn run(
    mut cli: Cli,
    js_host: Option<Arc<dyn JsPluginHost>>,
    extension_flag_values: BTreeMap<String, serde_json::Value>,
    rpc_signals: Option<&RpcSignals>,
) -> Result<(), String> {
    let mut config = resolve_app_config(&cli)?;
    config.extension_flag_values = extension_flag_values;
    let settings = SettingsManager::new(&config.agent_dir);
    let startup_settings = settings.load(&config.settings_context(false));
    let configured_session_dir =
        pi_coding::resolve_configured_session_dir(&startup_settings, &config.cwd);
    let configured_session_dir_str = configured_session_dir
        .as_deref()
        .map(|path| path.to_string_lossy().into_owned());
    config.apply_session_dir_setting(
        configured_session_dir_str.as_deref(),
        cli.session.is_some() || cli.session_dir.is_some(),
    );

    let curator_command = if let Some(CliCommand::Curator { arguments }) = &cli.command {
        match commands::curator::dispatch(&cli, &config, &settings, arguments).await? {
            CuratorDispatch::CompletedLocal => return Ok(()),
            CuratorDispatch::SessionCommand(command) => {
                cli.print = true;
                Some(command)
            }
        }
    } else {
        None
    };

    // Plugin, credential, and package management work without starting a model session.
    if let Some(CliCommand::Plugin { command }) = &cli.command {
        return commands::plugin::run(&cli, &config, command, &settings).await;
    }
    if let Some(CliCommand::Auth { command }) = &cli.command {
        return commands::auth::run(&config.agent_dir, command).await;
    }
    if let Some(
        command @ (CliCommand::Install { .. }
        | CliCommand::Remove { .. }
        | CliCommand::List
        | CliCommand::Update { .. }),
    ) = &cli.command
    {
        return commands::package::run(&cli, &config, command, &settings).await;
    }

    let startup_cwd = config.cwd.clone();
    let session_dir_override = cli
        .session_dir
        .as_deref()
        .or(configured_session_dir_str.as_deref());
    let launch = prepare_session_launch(&cli, &mut config, session_dir_override).await?;
    let stdin_is_terminal = std::io::stdin().is_terminal();
    let interactive =
        CliMode::requested_presentation(&cli, stdin_is_terminal) == PresentationMode::Tui;
    let trust = resolve_project_trust_with_js_host(
        &cli,
        &config,
        interactive,
        &settings,
        js_host.as_deref(),
    )
    .await?;

    let input = if let Some(command) = &curator_command {
        Some(pi_session::SessionInput::new(command.clone()))
    } else if cli.acp || cli.mode == Some(OutputMode::Rpc) {
        None
    } else {
        let auto_resize = settings
            .load(&config.settings_context(trust.trusted()))
            .effective()
            .images
            .auto_resize;
        let arguments = cli.prompt.clone();
        // Startup @files are relative to the invocation's --cwd (or --workspace preset cwd),
        // even when a resumed session restores a different working directory.
        let cwd = cli.cwd.clone().unwrap_or_else(|| {
            if cli.workspace.is_some() {
                startup_cwd
            } else {
                std::path::PathBuf::from(".")
            }
        });
        tokio::task::spawn_blocking(move || {
            resolve_input(&arguments, &cwd, stdin_is_terminal, auto_resize)
        })
        .await
        .map_err(|error| format!("input processing task failed: {error}"))??
    };

    let cli_mode = CliMode::resolve(&cli, input, stdin_is_terminal)?;
    if matches!(cli_mode, CliMode::Acp) {
        if javascript_host_required(&config, trust.trusted(), &settings) {
            return Err(
                "ACP sessions currently support native Rust plugins and client-provided MCP servers, but not JavaScript/TypeScript extensions. Pass --no-extensions and remove explicit -e/--extension sources for this run."
                    .to_string(),
            );
        }
    } else {
        ensure_javascript_host_available(&config, trust.trusted(), js_host.is_some(), &settings)?;
    }

    let cwd = config.cwd.clone();
    let agent_dir = config.agent_dir.clone();
    if !cli.no_session || agent_dir.exists() {
        pi_coding::spawn_sync_agent_schemas(agent_dir.clone());
    }
    let session_path = config.session_path.clone();
    let plugin_context_binding = PluginContextBinding::new();
    // ACP owns transient per-session MCP configuration, even when its list is empty.
    // Preserve the CLI's --no-mcp / --no-extensions ceiling in every other mode.
    config.load_mcp_config &= !matches!(cli_mode, CliMode::Acp);

    let (plugin_ui, mut plugin_surface_requests) = tui::extensions::PluginUiService::channel();
    let ui_settings = settings.load(&config.settings_context(trust.trusted()));
    plugin_surface_requests.theme = ui_settings.effective().theme.clone();
    plugin_surface_requests.external_editor = ui_settings.effective().external_editor.clone();
    plugin_surface_requests.show_images = ui_settings.effective().terminal.show_images;
    let rpc_connection = matches!(cli_mode, CliMode::Rpc).then(pi_rpc::ui::RpcConnection::stdio);
    let json_events =
        matches!(cli_mode, CliMode::Json { .. }).then(modes::json::JsonEventStream::new);
    let rpc_ui = rpc_connection
        .as_ref()
        .map(|connection| connection.ui_bridge());
    let plugin_ui: Arc<dyn pi_session::PluginUiBridge> = match &rpc_connection {
        Some(connection) => connection.ui_bridge(),
        None => Arc::new(plugin_ui),
    };

    let permission_controller = build_interactive_permission_controller(
        &cli,
        &ui_settings.effective().permissions,
        &cli_mode,
        settings.clone(),
        rpc_ui.clone(),
    )?;

    let initial_workspace = if !matches!(cli_mode, CliMode::Acp) && launch.resumed_journal.is_none()
    {
        Some(pi_coding::load_coding_workspace(&config)?)
    } else {
        None
    };

    let sync_policy = config.session_sync_policy;
    let (tui_overlay_launcher, tui_overlays, tui_repaint) =
        tui::ratatui_host::tui_overlay_channel();
    let mut factory = ProductSessionFactory::new(config, trust.service.clone(), settings)
        .with_plugin_context(cli_mode.presentation_mode(), plugin_context_binding.clone())
        .with_plugin_ui_bridge(plugin_ui)
        .with_permission_controller(Arc::clone(&permission_controller));
    if matches!(cli_mode, CliMode::Tui { .. }) {
        factory = factory
            .with_mcp_oauth_host(Arc::new(commands::mcp_oauth::NativeMcpOAuthHost::default()))
            .with_tui_overlay_launcher(tui_overlay_launcher);
    }
    if let Some(bridge) = rpc_ui.clone() {
        factory = factory.with_generation_binding(move |generation| {
            // Managed child generations have their own observers; only the RPC
            // frontend's user session publishes directly on this connection.
            if generation.catalog().execution_origin() == pi_plugin::SessionExecutionOrigin::User {
                bridge.bind_generation(generation);
            }
        });
    }
    if let Some(stream) = json_events.clone() {
        factory = factory.with_generation_binding(move |generation| {
            // Managed child generations have their own observers; only the JSON
            // frontend's user session emits NDJSON on stdout.
            if generation.catalog().execution_origin() == pi_plugin::SessionExecutionOrigin::User {
                stream.bind_generation(generation);
            }
        });
    }
    if let Some(js_host) = js_host {
        factory = factory.with_js_plugin_host(js_host);
    }
    let sessions = SessionManager::new(factory);

    if matches!(cli_mode, CliMode::Acp) {
        return modes::acp::run_acp_stdio(
            &cli,
            sessions,
            &session_path,
            &agent_dir,
            trust.requests,
            plugin_context_binding,
        )
        .await;
    }

    let startup = async {
        if let Some(opened) = launch.resumed_journal {
            sessions
                .open_session(
                    pi_session::SessionSource::Opened(opened),
                    Default::default(),
                )
                .await
                .map_err(|error| error.to_string())
        } else {
            use pi_coding::CreateSessionOptionsWorkspaceExt;
            let mut options = if cli.no_session {
                pi_session::CreateSessionOptions::ephemeral()
            } else {
                let session_path = session_path.clone();
                tokio::task::spawn_blocking(move || {
                    pi_coding::jsonl_session_options_with_sync_policy(&session_path, sync_policy)
                })
                .await
                .map_err(|error| format!("session setup task failed: {error}"))?
                .map_err(|error| error.to_string())?
            }
            .session_id(launch.create_session_id);
            if let Some(workspace) = initial_workspace {
                options = options
                    .with_workspace(&workspace.spec)
                    .map_err(|error| error.to_string())?;
                if let Some(metadata) = workspace.session_metadata() {
                    options = options.metadata(metadata);
                }
            } else {
                options = options.with_cwd(&cwd).map_err(|error| error.to_string())?;
            }
            sessions
                .create_session(options)
                .await
                .map_err(|error| error.to_string())
        }
    };
    let session = if matches!(cli_mode.presentation_mode(), PresentationMode::Tui) {
        tui::extensions::during_startup(
            startup,
            &mut plugin_surface_requests,
            cli.fullscreen_enabled(),
        )
        .await
    } else {
        startup.await
    };
    if session.is_err()
        && let Some(ui) = &rpc_ui
    {
        let _ = ui.flush().await;
    }
    let session = session?;
    if !matches!(cli_mode.presentation_mode(), PresentationMode::Tui) {
        for line in format_non_tui_plugin_diagnostics(session.runtime_inventory().diagnostics()) {
            eprintln!("{line}");
        }
    }

    let result = async {
        if curator_command.is_some()
            && !session
                .catalog()
                .command_specs()
                .iter()
                .any(|spec| spec.name == "curator")
        {
            return Err(
                "Curator consolidation requires the Hermes memory provider to be enabled.".into(),
            );
        }
        if let Some(name) = launch.startup_name {
            session
                .config()
                .set_name(Some(name))
                .await
                .map_err(|error| error.to_string())?;
        }
        run_mode_with_shutdown(
            cli_mode,
            session,
            cli.fullscreen_enabled(),
            trust.service,
            InteractiveRequestReceivers {
                project_trust: trust.requests,
                plugin_surface: plugin_surface_requests,
                tui_overlays,
                tui_repaint,
                rpc_connection,
                json_events,
                permissions: Some(permission_controller),
            },
            agent_dir,
            CliShutdown {
                binding: Some(plugin_context_binding),
                rpc_signals,
            },
        )
        .await
    }
    .await;

    if let Some(signals) = rpc_signals {
        signals.begin_shutdown();
    }
    let shutdown = sessions.shutdown().await.map_err(|error| error.to_string());
    let flushed = match rpc_ui {
        Some(_) if rpc_signals.is_some_and(|signals| signals.exit_code() == 143) => Ok(()),
        Some(ui) => ui.flush().await,
        None => Ok(()),
    };
    finish_run(finish_run(result, shutdown), flushed)
}

#[doc(hidden)]
pub mod bench_support {
    pub use crate::tui::bench_support::*;
}

fn build_interactive_permission_controller(
    cli: &Cli,
    settings_perms: &pi_settings::PermissionsSettings,
    cli_mode: &CliMode,
    settings: SettingsManager,
    rpc_ui: Option<Arc<pi_rpc::ui::RpcUiBridge>>,
) -> Result<Arc<pi_permissions::InteractivePermissionController>, String> {
    let settings_mode = match settings_perms.default_mode.as_deref() {
        Some(raw) => Some(raw.parse::<pi_permissions::OwnerPermissionMode>()?),
        None => None,
    };
    let cli_override = match cli.permission_mode.as_deref() {
        Some(raw) => Some(raw.parse::<pi_permissions::OwnerPermissionMode>()?),
        None => None,
    };
    // Preserve backward-compatible CLI default (`bypass`) when neither `--permission-mode`
    // nor `settings.json` `permissions.defaultMode` is explicitly configured.
    let initial_mode = cli_override
        .or(settings_mode)
        .unwrap_or(pi_permissions::OwnerPermissionMode::Bypass);
    let initial_rules = pi_permissions::PermissionRuleSet {
        deny: settings_perms.deny.clone(),
        ask: settings_perms.ask.clone(),
        allow: settings_perms.allow.clone(),
    };
    let fail_closed_without_ui = !matches!(cli_mode, CliMode::Tui { .. } | CliMode::Rpc);
    let mut controller =
        pi_permissions::InteractivePermissionController::new(initial_mode, initial_rules)
            .with_rule_store(Arc::new(SettingsPermissionRuleStore(settings)))
            .with_fail_closed_without_ui(fail_closed_without_ui);
    if let Some(bridge) = rpc_ui {
        controller = controller.with_approver(bridge);
    }
    Ok(Arc::new(controller))
}

struct SettingsPermissionRuleStore(SettingsManager);

impl pi_permissions::InteractiveRuleStore for SettingsPermissionRuleStore {
    fn add_rule(
        &self,
        bucket: pi_permissions::PermissionRuleBucket,
        rule: &str,
    ) -> Result<bool, String> {
        self.0
            .add_global_permission_rule(bucket.as_str(), rule)
            .map_err(|error| error.to_string())
    }

    fn remove_rule(
        &self,
        bucket: pi_permissions::PermissionRuleBucket,
        rule: &str,
    ) -> Result<bool, String> {
        self.0
            .remove_global_permission_rule(bucket.as_str(), rule)
            .map_err(|error| error.to_string())
    }
}

fn format_non_tui_plugin_diagnostics(
    diagnostics: &[pi_session::StartupResourceDiagnostic],
) -> Vec<String> {
    diagnostics
        .iter()
        .filter(|diag| {
            matches!(
                diag.category.as_str(),
                "Extension issues" | "Native plugin issues"
            )
        })
        .map(|diag| {
            let suffix = diag
                .loser
                .as_deref()
                .filter(|path| !diag.message.contains(path))
                .map(|path| format!(" ({path})"))
                .unwrap_or_default();
            format!("[{}] {}{suffix}", diag.category, diag.message)
        })
        .collect()
}

#[cfg(not(feature = "daemon"))]
fn daemon_feature_disabled_error(subcommand: &str) -> String {
    format!(
        "the `{subcommand}` subcommand is not enabled in this build (compiled without Cargo feature `daemon`). \
         Rebuild `pi` with `cargo build --release -p pi-cli --features daemon` (or point `PI_RS_NATIVE_BIN` to a daemon-enabled `pi` binary). \
         To send `{subcommand}` as a literal prompt instead, separate it with `--` (e.g. `pi -- {subcommand} ...`)."
    )
}

#[cfg(test)]
mod diagnostic_tests {
    use super::format_non_tui_plugin_diagnostics;
    use pi_session::StartupResourceDiagnostic;

    #[test]
    fn formats_only_plugin_and_extension_issues_without_repeating_paths() {
        let lines = format_non_tui_plugin_diagnostics(&[
            StartupResourceDiagnostic {
                category: "Skill warnings".to_string(),
                message: "ignored warning".to_string(),
                winner: None,
                loser: Some("/tmp/skill/SKILL.md".to_string()),
            },
            StartupResourceDiagnostic {
                category: "Extension issues".to_string(),
                message: "Failed to load extension \"/tmp/ext.ts\": Cannot find module 'x'"
                    .to_string(),
                winner: None,
                loser: Some("/tmp/ext.ts".to_string()),
            },
            StartupResourceDiagnostic {
                category: "Native plugin issues".to_string(),
                message: "failed to initialize".to_string(),
                winner: None,
                loser: Some("/tmp/plugin.dylib".to_string()),
            },
        ]);
        assert_eq!(
            lines,
            vec![
                "[Extension issues] Failed to load extension \"/tmp/ext.ts\": Cannot find module 'x'",
                "[Native plugin issues] failed to initialize (/tmp/plugin.dylib)",
            ]
        );
    }

    #[cfg(not(feature = "daemon"))]
    #[tokio::test]
    async fn daemon_subcommands_fail_fast_without_creating_sessions_when_feature_disabled() {
        let agent_dir = tempfile::tempdir().expect("temp agent dir");
        let agent_dir_str = agent_dir.path().to_string_lossy().into_owned();

        for (subcommand, args) in [
            (
                "daemon",
                vec![
                    "--agent-dir",
                    agent_dir_str.as_str(),
                    "--no-extensions",
                    "daemon",
                    "status",
                    "--json",
                ],
            ),
            (
                "approve",
                vec!["--agent-dir", agent_dir_str.as_str(), "approve", "appr-1"],
            ),
            (
                "reject",
                vec![
                    "--agent-dir",
                    agent_dir_str.as_str(),
                    "reject",
                    "appr-1",
                    "--reason",
                    "nope",
                ],
            ),
            (
                "attach",
                vec![
                    "--agent-dir",
                    agent_dir_str.as_str(),
                    "attach",
                    "latest",
                    "--takeover",
                ],
            ),
        ] {
            let cli = crate::cli::Cli::try_parse_pi_from(
                args.into_iter().map(String::from).collect(),
            )
            .expect("parse reserved daemon subcommand");
            let err = crate::run_with_exit_code(cli, None, std::collections::BTreeMap::new())
                .await
                .expect_err("must fail fast when daemon feature is disabled");
            assert!(
                err.contains(subcommand) && err.contains("--features daemon"),
                "unexpected error for `{subcommand}`: {err}"
            );
        }

        assert!(
            !agent_dir.path().join("sessions").exists(),
            "disabled daemon subcommands must never create session files"
        );
    }
}
