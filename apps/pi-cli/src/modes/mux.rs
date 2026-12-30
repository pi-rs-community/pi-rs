//! Parent-bound multi-session JSON-RPC 2.0 stdio server (`pi --mode jsonrpc-mux`).
//!
//! Isolates the JSON-RPC protocol `stdout` file descriptor from POSIX `fd 1` before booting
//! `CodingSessionPool` or loading any JS/TS extensions so stray `console.log` or raw `fd 1`
//! writes are routed to `stderr` instead of corrupting NDJSON framing.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use pi_coding::mux::{
    CodingMuxDispatcher, CodingSessionPool, CodingSessionPoolOptions, TransportTrust,
};
use pi_js_plugin::JsPluginHost;
use pi_rpc::jsonrpc::RuntimeMode;
use pi_settings::SettingsManager;

use crate::cli::{Cli, resolve_app_config};
use crate::modes::rpc::RpcSignals;

const SIGNAL_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(1400);

#[cfg(unix)]
struct StdoutProtocolGuard {
    saved_stdout: rustix::fd::OwnedFd,
}

#[cfg(unix)]
impl Drop for StdoutProtocolGuard {
    fn drop(&mut self) {
        let _ = rustix::stdio::dup2_stdout(&self.saved_stdout);
    }
}

#[cfg(unix)]
fn claim_isolated_protocol_stdout()
-> Result<(pi_rpc::NonblockingSafeFdWriter, StdoutProtocolGuard), String> {
    let proto_fd = rustix::io::dup(rustix::stdio::stdout())
        .map_err(|err| format!("failed to duplicate protocol stdout fd: {err}"))?;
    let saved_stdout = rustix::io::dup(&proto_fd)
        .map_err(|err| format!("failed to save original stdout fd: {err}"))?;
    rustix::stdio::dup2_stdout(rustix::stdio::stderr())
        .map_err(|err| format!("failed to redirect fd 1 to stderr for mux isolation: {err}"))?;
    Ok((
        pi_rpc::NonblockingSafeFdWriter::new(proto_fd),
        StdoutProtocolGuard { saved_stdout },
    ))
}

pub(crate) async fn run_stdio_mux(
    cli: &Cli,
    js_host: Option<Arc<dyn JsPluginHost>>,
    extension_flag_values: BTreeMap<String, serde_json::Value>,
    rpc_signals: Option<&RpcSignals>,
) -> Result<(), String> {
    #[cfg(unix)]
    let (protocol_stdout, _stdout_guard) = claim_isolated_protocol_stdout()?;
    #[cfg(not(unix))]
    let protocol_stdout = tokio::io::stdout();

    let mut config = resolve_app_config(cli)?;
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

    if config.agent_dir.exists() {
        pi_coding::spawn_sync_agent_schemas(config.agent_dir.clone());
    }

    let mut options = CodingSessionPoolOptions::local_mux(config);
    options.settings = Some(settings);
    options.js_plugin_host = js_host;

    let pool = Arc::new(CodingSessionPool::open(options).map_err(|err| err.to_string())?);
    let dispatcher = CodingMuxDispatcher::new(
        Arc::clone(&pool),
        TransportTrust::LocalTrusted,
        RuntimeMode::Mux,
    );

    let serve = dispatcher.serve_stdio_mux(tokio::io::stdin(), protocol_stdout);
    let outcome = tokio::select! {
        res = serve => res.map_err(|err| err.to_string()),
        () = async {
            match rpc_signals {
                Some(signals) => signals.wait().await,
                None => std::future::pending().await,
            }
        } => {
            let _ = tokio::time::timeout(SIGNAL_SHUTDOWN_TIMEOUT, pool.shutdown_all()).await;
            Ok(())
        }
    };
    outcome
}
