use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_contract::FrozenRegistries;
use pi_tui_runtime::{AttachExit, RpcClientSessionPort, run_attached};

/// Connection options for `pi attach`.
#[derive(Debug, Clone)]
pub struct AttachOptions {
    /// Local daemon agent directory (socket lives at `<agent_dir>/daemon/daemon.sock`).
    pub agent_dir: PathBuf,
    /// Optional explicit WebSocket URL (`ws://...` or `wss://...`) instead of local `daemon.sock`.
    pub remote_ws_url: Option<String>,
    /// Optional Bearer token when connecting to a Remote Gateway `WSS /v1/ws`.
    pub bearer_token: Option<String>,
    /// Optional target session ID, prefix, `latest`, or `<channel>:<conversation>[:<thread>]`.
    pub target: Option<String>,
    /// Immediately release the daemon lease and return [`AttachExit::Takeover`] for local resume.
    pub takeover: bool,
    /// Use Ratatui fullscreen alternate screen mode.
    pub fullscreen: bool,
}

/// Attaches the unified [`pi_tui_runtime`] TUI to a live daemon session over multiplexed JSON-RPC 2.0
/// (`daemon.sock` or Remote Gateway `WSS /v1/ws`), supporting both background channel sessions and
/// interactive daemon sessions plus SQLite lease `--takeover`.
pub async fn run_attach(
    options: &AttachOptions,
    registries: Arc<FrozenRegistries>,
) -> Result<AttachExit, String> {
    let port = if let Some(ref ws_url) = options.remote_ws_url {
        RpcClientSessionPort::connect_ws(ws_url, options.bearer_token.as_deref()).await?
    } else if let Some(target) = options.target.as_deref()
        && (target.starts_with("ws://") || target.starts_with("wss://"))
    {
        RpcClientSessionPort::connect_ws(target, options.bearer_token.as_deref()).await?
    } else {
        #[cfg(unix)]
        {
            let socket_path = daemon_socket_path(&options.agent_dir);
            if !socket_path.exists() {
                return Err(format!(
                    "daemon is not running (socket {} not found); start it with `pi daemon start`",
                    socket_path.display()
                ));
            }
            RpcClientSessionPort::connect_unix(&socket_path).await?
        }
        #[cfg(not(unix))]
        {
            return Err("local Unix socket attach is only supported on Unix platforms".to_owned());
        }
    };

    let target_session = options
        .target
        .as_deref()
        .filter(|t| !t.starts_with("ws://") && !t.starts_with("wss://"));

    run_attached(
        Arc::new(port),
        target_session,
        options.takeover,
        options.fullscreen,
        options.agent_dir.clone(),
        Some(registries),
    )
    .await
}

/// Resolves the canonical `daemon.sock` path under `agent_dir`.
pub fn daemon_socket_path(agent_dir: &Path) -> PathBuf {
    agent_dir.join("daemon").join("daemon.sock")
}
