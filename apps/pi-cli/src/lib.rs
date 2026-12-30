#![cfg_attr(any(test, feature = "test-support"), warn(unreachable_pub))]

mod cli;
mod commands;
mod modes;

use std::collections::BTreeMap;
use std::io::IsTerminal;
use std::sync::Arc;

use cli::{
    AuthCommand, Cli, CliCommand, JS_HOST_EXEC_GUARD_ENV, OutputMode,
    ensure_javascript_host_available, evaluate_noninteractive_project_trust,
    prepare_session_launch, resolve_app_config, resolve_js_host_exec_plan,
    resolve_mux_js_host_exec_plan, resolve_project_trust_with_js_host, split_extension_flags,
    try_exec_js_host, try_forward_daemon_argv,
};
pub use cli::{
    replace_scrubbed_api_key_override, scrub_api_key_override_env, set_scrubbed_api_key_override,
};
use commands::curator::CuratorDispatch;
use modes::{
    CliMode, CliShutdown, InteractiveRequestReceivers, finish_run, input::resolve_input,
    rpc::RpcSignals, run_mode_with_shutdown,
};
pub use pi_coding::PI_API_KEY_OVERRIDE_ENV;
use pi_coding::ProductSessionFactory;
use pi_js_plugin::JsPluginHost;
use pi_plugin::PresentationMode;
use pi_session::{PluginContextBinding, SessionManager};
use pi_settings::SettingsManager;

/// Runs the product using the process argument vector and only native Rust plugins.
pub async fn run_from_env() -> Result<(), String> {
    let arguments: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    let is_auth_check = is_auth_check_arguments(&arguments, false);
    completed_with_exit_code(
        run_from_args_with_exit_code(arguments).await?,
        is_auth_check,
    )
}

pub use pi_coding::execute_compat_tool;

/// Runs the native CLI and preserves command-specific process exit codes.
pub async fn run_from_env_with_exit_code() -> Result<i32, String> {
    let arguments: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    run_from_args_with_exit_code(arguments).await
}

/// Runs the native CLI from an explicit argument vector (`argv[1..]`) and preserves exit codes.
/// Used by both standalone `pi` and the thin native launcher via `pi_rs_native_main`.
pub async fn run_from_args_with_exit_code(arguments: Vec<String>) -> Result<i32, String> {
    if let Some(result) = try_forward_daemon_argv(&arguments) {
        return result;
    }
    let raw_arguments = arguments.clone();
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
        Err(error) => {
            eprint!("{error}");
            return Ok(error.exit_code());
        }
    };
    run_with_exit_code(&raw_arguments, cli, None, BTreeMap::new()).await
}

/// Runs the product as a Node-hosted application. `arguments` excludes the
/// executable name, matching `process.argv.slice(2)`.
pub async fn run_with_js_host(
    arguments: Vec<String>,
    js_host: Arc<dyn JsPluginHost>,
) -> Result<(), String> {
    let is_auth_check = is_auth_check_arguments(&arguments, true);
    completed_with_exit_code(
        run_with_js_host_and_exit_code(arguments, js_host).await?,
        is_auth_check,
    )
}

/// Node-hosted CLI entry point preserving readiness command exit codes.
pub async fn run_with_js_host_and_exit_code(
    arguments: Vec<String>,
    js_host: Arc<dyn JsPluginHost>,
) -> Result<i32, String> {
    if let Some(result) = try_forward_daemon_argv(&arguments) {
        return result;
    }
    let raw_arguments = arguments.clone();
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
    run_with_exit_code(&raw_arguments, cli, Some(js_host), extension_flag_values).await
}

fn is_auth_check_arguments(arguments: &[String], split_extensions: bool) -> bool {
    let candidate = if split_extensions {
        split_extension_flags(arguments.to_vec()).0
    } else {
        arguments.to_vec()
    };
    matches!(
        Cli::try_parse_pi_from(candidate),
        Ok(Cli {
            command: Some(CliCommand::Auth {
                command: AuthCommand::Check { .. },
            }),
            ..
        })
    )
}

fn completed_with_exit_code(code: i32, is_auth_check: bool) -> Result<(), String> {
    match code {
        0 => Ok(()),
        1 if is_auth_check => Err("authentication is not ready".into()),
        2 if is_auth_check => Err("authentication configuration is invalid".into()),
        code => Err(format!("command exited with status {code}")),
    }
}

async fn run_with_exit_code(
    raw_arguments: &[String],
    cli: Cli,
    js_host: Option<Arc<dyn JsPluginHost>>,
    extension_flag_values: BTreeMap<String, serde_json::Value>,
) -> Result<i32, String> {
    // Workspace deliberately uses rustls's `ring` provider to avoid native `aws-lc-sys`/cmake builds.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    if let Some(CliCommand::Doctor { json }) = &cli.command {
        return commands::doctor::run(&cli, *json).await;
    }
    if let Some(CliCommand::Memory { command }) = &cli.command {
        return commands::memory::run_memory(&cli, command).await;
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
    if cli.command.is_none() && cli.mode == Some(OutputMode::JsonrpcMux) {
        if cli.rpc_v1_compat {
            return Err("--mode jsonrpc-mux cannot be combined with --rpc-v1-compat".to_string());
        }
        if js_host.is_none()
            && let Some(plan) = resolve_mux_js_host_exec_plan(
                cli.no_extensions,
                false,
                std::env::var_os(JS_HOST_EXEC_GUARD_ENV).is_some(),
            )
            .map(|plan| plan.with_forwarded_args(raw_arguments))
        {
            return try_exec_js_host(&plan);
        }
        let signals = RpcSignals::new()?;
        let outcome =
            modes::mux::run_stdio_mux(&cli, js_host, extension_flag_values, Some(&signals)).await;
        signals.begin_shutdown();
        let _ = pi_shell::cleanup_persisted_temp_logs();
        outcome?;
        return Ok(signals.exit_code());
    }
    let signals = (cli.jsonrpc || cli.mode.is_some_and(OutputMode::is_rpc))
        .then(RpcSignals::new)
        .transpose()?;
    run(
        raw_arguments,
        cli,
        js_host,
        extension_flag_values,
        signals.as_ref(),
    )
    .await
}

async fn run(
    raw_arguments: &[String],
    mut cli: Cli,
    js_host: Option<Arc<dyn JsPluginHost>>,
    extension_flag_values: BTreeMap<String, serde_json::Value>,
    rpc_signals: Option<&RpcSignals>,
) -> Result<i32, String> {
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
            CuratorDispatch::CompletedLocal => return Ok(0),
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
        commands::plugin::run(&cli, &config, command, &settings).await?;
        return Ok(0);
    }
    if let Some(CliCommand::Auth { command }) = &cli.command {
        commands::auth::run(&config.agent_dir, command).await?;
        return Ok(0);
    }
    if let Some(
        command @ (CliCommand::Install { .. }
        | CliCommand::Remove { .. }
        | CliCommand::List
        | CliCommand::Update { .. }),
    ) = &cli.command
    {
        commands::package::run(&cli, &config, command, &settings).await?;
        return Ok(0);
    }

    // Native-first zero-Node fast path: if JS extensions are already required (global,
    // explicit `-e`, or previously-trusted project), hand off BEFORE acquiring any
    // SQLite session lease or prompting interactively for trust.
    if js_host.is_none() {
        let pre_trusted = evaluate_noninteractive_project_trust(
            &config.agent_dir,
            &config.cwd,
            config.trust_override,
            &settings,
        )
        .map(|(_, trusted)| trusted)
        .unwrap_or(false);
        if let Some(plan) = resolve_js_host_exec_plan(
            &config,
            pre_trusted,
            false,
            &settings,
            None,
            std::env::var_os(JS_HOST_EXEC_GUARD_ENV).is_some(),
        )
        .map(|plan| plan.with_forwarded_args(raw_arguments))
        {
            return try_exec_js_host(&plan);
        }
    }

    let startup_cwd = config.cwd.clone();
    let session_dir_override = cli
        .session_dir
        .as_deref()
        .or(configured_session_dir_str.as_deref());
    let use_explicit_jsonl =
        cli.session.is_some() || session_dir_override.is_some_and(|path| !path.trim().is_empty());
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
    let ui_settings = if trust.trusted() {
        settings.load(&config.settings_context(true))
    } else {
        startup_settings
    };

    let input = if let Some(command) = &curator_command {
        Some(pi_session::SessionInput::new(command.clone()))
    } else if cli.acp || cli.jsonrpc || cli.mode.is_some_and(OutputMode::is_rpc) {
        None
    } else {
        let auto_resize = ui_settings.effective().images.auto_resize;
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
    if js_host.is_none()
        && let Some(plan) = resolve_js_host_exec_plan(
            &config,
            trust.trusted(),
            false,
            &settings,
            None,
            std::env::var_os(JS_HOST_EXEC_GUARD_ENV).is_some(),
        )
        .map(|plan| plan.with_forwarded_args(raw_arguments))
    {
        // Drop `launch` before spawning Node (critical on Windows so any resumed
        // SQLite session lease is released prior to child process startup).
        drop(launch);
        return try_exec_js_host(&plan);
    }
    ensure_javascript_host_available(&config, trust.trusted(), js_host.is_some(), &settings)?;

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

    let (plugin_ui, mut plugin_surface_requests) =
        pi_tui_runtime::extensions::PluginUiService::channel();
    plugin_surface_requests.theme = ui_settings.effective().theme.clone();
    plugin_surface_requests.external_editor = ui_settings.effective().external_editor.clone();
    plugin_surface_requests.show_images = ui_settings.effective().terminal.show_images;
    let rpc_connection = matches!(cli_mode, CliMode::Rpc)
        .then(|| pi_rpc::ui::RpcConnection::stdio_with_mode(stdio_rpc_protocol_mode(&cli)));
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

    let initial_settings_seed = Some(modes::InitialSettingsSeed {
        cwd: config.cwd.clone(),
        workspace_preset: config.workspace_preset.clone(),
        project_trusted: trust.trusted(),
        snapshot: ui_settings,
    });
    let sync_policy = config.session_sync_policy;
    let (tui_overlay_launcher, tui_overlays, tui_repaint) =
        pi_tui_runtime::ratatui_host::tui_overlay_channel();
    let mut factory = ProductSessionFactory::new(config, trust.service.clone(), settings)
        .with_explicit_jsonl_persistence(use_explicit_jsonl)
        .with_plugin_context(cli_mode.presentation_mode(), plugin_context_binding.clone())
        .with_plugin_ui_bridge(plugin_ui)
        .with_permission_controller(Arc::clone(&permission_controller));
    if matches!(cli_mode, CliMode::Tui { .. }) {
        factory = factory
            .with_mcp_oauth_host(Arc::new(pi_coding::NativeMcpOAuthHost::default()))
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
        modes::acp::run_acp_stdio(
            &cli,
            sessions,
            &session_path,
            &agent_dir,
            trust.requests,
            plugin_context_binding,
        )
        .await?;
        return Ok(0);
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
            } else if use_explicit_jsonl {
                let session_path = session_path.clone();
                tokio::task::spawn_blocking(move || {
                    pi_coding::jsonl_session_options_with_sync_policy(&session_path, sync_policy)
                })
                .await
                .map_err(|error| format!("session setup task failed: {error}"))?
                .map_err(|error| error.to_string())?
            } else {
                pi_session::CreateSessionOptions::repository()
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
        pi_tui_runtime::extensions::during_startup(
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
                initial_settings: initial_settings_seed,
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
    let _ = pi_shell::cleanup_persisted_temp_logs();
    let flushed = match rpc_ui {
        Some(_) if rpc_signals.is_some_and(|signals| signals.exit_code() == 143) => Ok(()),
        Some(ui) => ui.flush().await,
        None => Ok(()),
    };
    finish_run(finish_run(result, shutdown), flushed)?;
    Ok(rpc_signals.map_or(0, RpcSignals::exit_code))
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod bench_support {
    pub use pi_tui_runtime::bench_support::*;
}

#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_support {
    pub use crate::cli::{
        AppConfig, AuthCommand, Cli, CliCommand, JsHostExecPlan, MemoryCommand, OutputMode,
        PluginCommand, PluginPublishCommand, PreparedSessionLaunch, ResolvedProjectTrust,
        ensure_javascript_host_available, evaluate_noninteractive_project_trust,
        javascript_host_required, normalize_pi_arg, prepare_session_launch, resolve_app_config,
        resolve_ephemeral_mcp_servers, resolve_js_host_exec_plan,
        resolve_project_trust_with_js_host, split_extension_flags,
    };
    pub use crate::modes::{CliMode, CodingToolPreviewProvider, finish_run, input, json, print};
}

fn build_interactive_permission_controller(
    cli: &Cli,
    settings_perms: &pi_settings::PermissionsSettings,
    cli_mode: &CliMode,
    settings: SettingsManager,
    rpc_ui: Option<Arc<pi_rpc::ui::RpcUiBridge>>,
) -> Result<Arc<pi_agent::permissions::InteractivePermissionController>, String> {
    let settings_mode = match settings_perms.default_mode.as_deref() {
        Some(raw) => Some(raw.parse::<pi_agent::permissions::OwnerPermissionMode>()?),
        None => None,
    };
    let cli_override = match cli.permission_mode.as_deref() {
        Some(raw) => Some(raw.parse::<pi_agent::permissions::OwnerPermissionMode>()?),
        None => None,
    };
    // Preserve backward-compatible CLI default (`bypass`) when neither `--permission-mode`
    // nor `settings.json` `permissions.defaultMode` is explicitly configured.
    let initial_mode = cli_override
        .or(settings_mode)
        .unwrap_or(pi_agent::permissions::OwnerPermissionMode::Bypass);
    let initial_rules = pi_agent::permissions::PermissionRuleSet {
        deny: settings_perms.deny.clone(),
        ask: settings_perms.ask.clone(),
        allow: settings_perms.allow.clone(),
    };
    let fail_closed_without_ui = !matches!(cli_mode, CliMode::Tui { .. } | CliMode::Rpc);
    let mut controller =
        pi_agent::permissions::InteractivePermissionController::new(initial_mode, initial_rules)
            .with_rule_store(Arc::new(pi_coding::SettingsPermissionRuleStore(settings)))
            .with_fail_closed_without_ui(fail_closed_without_ui);
    if let Some(bridge) = rpc_ui {
        controller = controller.with_approver(bridge);
    }
    Ok(Arc::new(controller))
}

fn stdio_rpc_protocol_mode(cli: &Cli) -> pi_rpc::v1_compat::RpcProtocolMode {
    if cli.mode == Some(OutputMode::Jsonrpc) || cli.jsonrpc {
        pi_rpc::v1_compat::RpcProtocolMode::JsonRpc
    } else {
        pi_rpc::v1_compat::RpcProtocolMode::V1Compat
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

#[cfg(test)]
mod diagnostic_tests {
    use super::{format_non_tui_plugin_diagnostics, stdio_rpc_protocol_mode};
    use crate::cli::{Cli, OutputMode};
    use crate::modes::CliMode;
    use clap::Parser;
    use pi_plugin::PresentationMode;
    use pi_rpc::v1_compat::RpcProtocolMode;
    use pi_session::StartupResourceDiagnostic;

    #[test]
    fn stdio_mode_rpc_defaults_to_legacy_v1_and_explicit_v2_opts_in() {
        let legacy_default =
            Cli::try_parse_from(["pi", "--mode", "rpc"]).expect("parse --mode rpc");
        assert_eq!(legacy_default.mode, Some(OutputMode::Rpc));
        assert_eq!(
            stdio_rpc_protocol_mode(&legacy_default),
            RpcProtocolMode::V1Compat
        );
        assert_eq!(
            CliMode::requested_presentation(&legacy_default, true),
            PresentationMode::Rpc
        );
        assert!(matches!(
            CliMode::resolve(&legacy_default, None, true),
            Ok(CliMode::Rpc)
        ));

        let legacy_explicit = Cli::try_parse_from(["pi", "--mode", "rpc", "--rpc-v1-compat"])
            .expect("parse v1 compat");
        assert_eq!(
            stdio_rpc_protocol_mode(&legacy_explicit),
            RpcProtocolMode::V1Compat
        );

        let conflicting_flags =
            Cli::try_parse_from(["pi", "--mode", "rpc", "--jsonrpc", "--rpc-v1-compat"]);
        assert!(conflicting_flags.is_err());

        let conflicting_mode_and_flag =
            Cli::try_parse_from(["pi", "--mode", "jsonrpc", "--rpc-v1-compat"])
                .expect("mode + compat parses before resolve");
        assert!(CliMode::resolve(&conflicting_mode_and_flag, None, true).is_err());

        let jsonrpc_by_mode =
            Cli::try_parse_from(["pi", "--mode", "jsonrpc"]).expect("parse --mode jsonrpc");
        assert_eq!(
            stdio_rpc_protocol_mode(&jsonrpc_by_mode),
            RpcProtocolMode::JsonRpc
        );
        assert!(matches!(
            CliMode::resolve(&jsonrpc_by_mode, None, true),
            Ok(CliMode::Rpc)
        ));

        let jsonrpc_by_flag = Cli::try_parse_from(["pi", "--jsonrpc"]).expect("parse --jsonrpc");
        assert_eq!(
            stdio_rpc_protocol_mode(&jsonrpc_by_flag),
            RpcProtocolMode::JsonRpc
        );
        assert!(matches!(
            CliMode::resolve(&jsonrpc_by_flag, None, true),
            Ok(CliMode::Rpc)
        ));
    }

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

    struct DummyJsHost;

    #[async_trait::async_trait]
    impl pi_js_plugin::JsCallbackDispatcher for DummyJsHost {
        async fn invoke(
            &self,
            _invocation: pi_js_plugin::JsInvocation,
            _context: pi_plugin::PluginContextHandle,
        ) -> Result<serde_json::Value, pi_js_plugin::JsCallbackError> {
            Err(pi_js_plugin::JsCallbackError::new("unused"))
        }
    }

    #[async_trait::async_trait]
    impl pi_js_plugin::JsPluginHost for DummyJsHost {
        async fn prepare_generation(
            &self,
            _request: pi_js_plugin::JsGenerationRequest,
        ) -> Result<pi_js_plugin::JsGenerationManifest, pi_js_plugin::JsCallbackError> {
            Err(pi_js_plugin::JsCallbackError::new(
                "unused in subcommand exit test",
            ))
        }
    }

    #[tokio::test]
    async fn non_auth_command_nonzero_exit_does_not_report_auth_readiness_error() {
        let dir = tempfile::tempdir().unwrap();
        let agent_dir = dir.path().join("agent");
        let cwd = dir.path().join("project");
        std::fs::create_dir_all(&agent_dir).unwrap();
        std::fs::create_dir_all(&cwd).unwrap();

        let err = super::run_with_js_host(
            vec![
                "--agent-dir".into(),
                agent_dir.to_string_lossy().into_owned(),
                "--cwd".into(),
                cwd.to_string_lossy().into_owned(),
                "mcp".into(),
                "unknown-subcommand".into(),
            ],
            std::sync::Arc::new(DummyJsHost),
        )
        .await
        .expect_err("unknown mcp subcommand should return non-zero exit error");

        assert!(
            !err.contains("authentication is not ready")
                && !err.contains("authentication configuration is invalid"),
            "non-auth subcommand exit must not map to auth check message: {err}"
        );
    }
}
