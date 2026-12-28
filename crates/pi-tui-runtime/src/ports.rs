//! Domain-neutral runtime ports decoupling [`crate`] (`pi-tui-runtime`) from `pi-coding` and `pi-daemon`.
//!
//! - [`SessionPort`]: unified async session transport implemented by [`LocalSessionPort`]
//!   (in-process [`pi_session::Session`]) and [`RpcClientSessionPort`] (multiplexed `pi-rpc` v2
//!   over `daemon.sock` Unix sockets or Remote Gateway `WSS /v1/ws`).
//! - [`TrustPort`]: project-trust policy & prompt adapter.
//! - [`AuthPort`] & [`AuthPrompter`]: provider login/logout & OAuth credential status adapter.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use futures::{SinkExt, StreamExt};
use pi_core::Message;
use pi_rpc::jsonrpc::{
    CONTROL_PLANE_PROTOCOL_VERSION, IncomingJsonRpc, InitializeParams, JsonRpcError, JsonRpcId,
    PeerInfo, decode_jsonrpc_notification_to_event_frame, encode_notification_ndjson,
    encode_request_ndjson, encode_success_ndjson, parse_incoming_jsonrpc,
};
use pi_rpc::schema::{RpcEventFrame, RpcSessionDescriptor, RpcStreamEvent, session_event_to_v2};
use pi_session::{Session, SessionInput, SessionUpdate};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use crate::host::{extensions::SurfaceReceiver, ratatui_host::TuiOverlayReceiver};

// ─────────────────────────────────────────────────────────────────────────────
// Project Trust Port
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrustOption {
    pub label: String,
}

#[derive(Debug)]
pub struct TrustPromptRequest {
    pub cwd: PathBuf,
    pub options: Vec<TrustOption>,
    pub response: oneshot::Sender<Option<usize>>,
}

/// Domain-neutral project-trust adapter injected by the CLI host.
pub trait TrustPort: Send + Sync {
    fn is_trusted(&self, cwd: &Path) -> bool;
    fn manual_options(&self, cwd: &Path) -> Result<Vec<TrustOption>, String>;
    fn apply_option(&self, cwd: &Path, option_index: usize) -> Result<bool, String>;
}

/// Default permissive trust port used when running standalone or attached to a remote daemon.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopTrustPort;

impl TrustPort for NoopTrustPort {
    fn is_trusted(&self, _cwd: &Path) -> bool {
        true
    }

    fn manual_options(&self, _cwd: &Path) -> Result<Vec<TrustOption>, String> {
        Ok(Vec::new())
    }

    fn apply_option(&self, _cwd: &Path, _option_index: usize) -> Result<bool, String> {
        Ok(true)
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Auth Port
// ─────────────────────────────────────────────────────────────────────────────

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthProviderInfo {
    pub id: String,
    pub supports_oauth: bool,
    pub stored_kind: Option<&'static str>,
}

/// Interactive prompt abstraction shared between CLI stdio (`pi auth login`) and the
/// inline TUI `/login` dialog.
#[async_trait]
pub trait AuthPrompter: Send + Sync {
    fn is_interactive(&self) -> bool {
        true
    }
    async fn show_info(&self, message: &str);
    async fn show_auth_url(&self, url: &str, instructions: Option<&str>);
    async fn show_device_code(&self, verification_uri: &str, user_code: &str);
    async fn prompt_select(&self, title: &str, options: &[&str]) -> Result<usize, String>;
    async fn prompt_input(
        &self,
        message: &str,
        placeholder: Option<&str>,
        secret: bool,
    ) -> Result<String, String>;
}

/// Domain-neutral credential & login adapter injected by the CLI host.
#[async_trait]
pub trait AuthPort: Send + Sync {
    fn is_oauth_authenticated(&self, agent_dir: Option<&Path>, provider: &str) -> bool;
    fn login_provider_catalog(&self, agent_dir: &Path) -> Result<Vec<AuthProviderInfo>, String>;
    fn logout_provider_catalog(&self, agent_dir: &Path) -> Result<Vec<AuthProviderInfo>, String>;
    fn run_logout(&self, agent_dir: &Path, provider: &str) -> Result<String, String>;
    async fn run_login(
        &self,
        agent_dir: &Path,
        provider: &str,
        prompter: &dyn AuthPrompter,
    ) -> Result<String, String>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct NoopAuthPort;

#[async_trait]
impl AuthPort for NoopAuthPort {
    fn is_oauth_authenticated(&self, _agent_dir: Option<&Path>, _provider: &str) -> bool {
        false
    }

    fn login_provider_catalog(&self, _agent_dir: &Path) -> Result<Vec<AuthProviderInfo>, String> {
        Ok(Vec::new())
    }

    fn logout_provider_catalog(&self, _agent_dir: &Path) -> Result<Vec<AuthProviderInfo>, String> {
        Ok(Vec::new())
    }

    fn run_logout(&self, _agent_dir: &Path, _provider: &str) -> Result<String, String> {
        Err("auth backend unavailable".to_string())
    }

    async fn run_login(
        &self,
        _agent_dir: &Path,
        _provider: &str,
        _prompter: &dyn AuthPrompter,
    ) -> Result<String, String> {
        Err("auth backend unavailable".to_string())
    }
}

/// Opens an `http://` or `https://` URL in the OS default browser.
pub fn open_browser(url: &str) -> Result<(), String> {
    if !url.starts_with("http://") && !url.starts_with("https://") {
        return Err(format!("refusing to open non-http(s) URL: {url}"));
    }
    #[cfg(target_os = "macos")]
    let status = std::process::Command::new("open")
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
    #[cfg(target_os = "windows")]
    let status = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
    #[cfg(all(unix, not(target_os = "macos")))]
    let status = std::process::Command::new("xdg-open")
        .arg(url)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();

    match status {
        Ok(code) if code.success() => Ok(()),
        Ok(code) => Err(format!("browser opener exited with {code}")),
        Err(error) => Err(error.to_string()),
    }
}

// ─────────────────────────────────────────────────────────────────────────────
// Interactive Startup Seed & Channels
// ─────────────────────────────────────────────────────────────────────────────

pub struct InitialSettingsSeed {
    pub cwd: PathBuf,
    pub workspace_preset: Option<String>,
    pub project_trusted: bool,
    pub snapshot: pi_settings::SettingsSnapshot,
}

pub struct TuiRuntimeChannels {
    pub project_trust: mpsc::UnboundedReceiver<TrustPromptRequest>,
    pub plugin_surface: SurfaceReceiver,
    pub tui_overlays: TuiOverlayReceiver,
    pub tui_repaint: Arc<Notify>,
    pub initial_settings: Option<InitialSettingsSeed>,
}

// ─────────────────────────────────────────────────────────────────────────────
// Unified SessionPort (LocalSessionPort + RpcClientSessionPort over pi-rpc v2)
// ─────────────────────────────────────────────────────────────────────────────

/// Summary of a reachable session returned by [`SessionPort::list_sessions`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionSummary {
    pub session_id: String,
    pub name: Option<String>,
    pub cwd: Option<PathBuf>,
    pub workspace_preset: Option<String>,
    pub branch: Option<String>,
    pub is_running: bool,
    pub pending_approvals: usize,
    pub updated_at_ms: i64,
}

/// Linearizable initial session snapshot returned by [`SessionPort::subscribe`].
#[derive(Debug, Clone, PartialEq)]
pub struct RemoteSessionSnapshot {
    pub session_id: String,
    pub epoch: u64,
    pub seq: u64,
    pub cwd: PathBuf,
    pub workspace_preset: Option<String>,
    pub branch: Option<String>,
    pub worktree_path: Option<PathBuf>,
    pub session_path: Option<PathBuf>,
    pub is_running: bool,
    pub provider: String,
    pub model: String,
    pub thinking: String,
    pub session_name: Option<String>,
    pub messages: Vec<Message>,
    pub pending_approvals: Vec<Value>,
}

/// Resolved local takeover target returned when releasing a daemon session lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionTakeoverTarget {
    pub session_id: String,
    pub cwd: PathBuf,
    pub worktree_path: Option<PathBuf>,
    pub branch: Option<String>,
    pub storage_key: Option<String>,
}

/// Approval decision dispatched through [`SessionPort::resolve_approval`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalDecisionInput {
    AllowOnce,
    AllowSession,
    AllowAlways { rule: Option<String> },
    Reject { reason: Option<String> },
    Dismiss { reason: Option<String> },
    Revise { instruction: String },
}

/// Unified asynchronous session transport driving both local in-process TUI sessions and
/// remote `pi attach` sessions over `pi-rpc` v2 (`daemon.sock` or `WSS /v1/ws`).
#[async_trait]
pub trait SessionPort: Send + Sync {
    async fn list_sessions(&self) -> Result<Vec<SessionSummary>, String>;

    async fn subscribe(
        &self,
        session_id: &str,
    ) -> Result<
        (
            RemoteSessionSnapshot,
            mpsc::UnboundedReceiver<RpcEventFrame>,
        ),
        String,
    > {
        self.subscribe_from(session_id, None).await
    }

    async fn subscribe_from(
        &self,
        session_id: &str,
        from_seq: Option<u64>,
    ) -> Result<
        (
            RemoteSessionSnapshot,
            mpsc::UnboundedReceiver<RpcEventFrame>,
        ),
        String,
    >;

    async fn unsubscribe(&self, session_id: &str) -> Result<(), String>;

    async fn send_prompt(&self, session_id: &str, text: &str, steer: bool) -> Result<(), String>;

    async fn abort(&self, session_id: &str) -> Result<(), String>;

    async fn resolve_approval(
        &self,
        session_id: &str,
        approval_id: &str,
        decision: ApprovalDecisionInput,
    ) -> Result<(), String>;

    async fn release_lease(&self, session_id: &str) -> Result<SessionTakeoverTarget, String>;
}

// ── LocalSessionPort ────────────────────────────────────────────────────────

/// [`SessionPort`] backed directly by an in-process [`pi_session::Session`].
#[derive(Clone)]
pub struct LocalSessionPort {
    session: Session,
}

impl LocalSessionPort {
    pub fn new(session: Session) -> Self {
        Self { session }
    }

    pub fn session(&self) -> &Session {
        &self.session
    }

    pub const fn name_marker() -> &'static str {
        "local"
    }
}

#[async_trait]
impl SessionPort for LocalSessionPort {
    async fn list_sessions(&self) -> Result<Vec<SessionSummary>, String> {
        let obs = self.session.observe();
        let snap = obs.snapshot();
        let cwd = crate::workspace_meta::env_cwd(self.session.catalog().env());
        Ok(vec![SessionSummary {
            session_id: self.session.id(),
            name: snap.name.clone(),
            cwd: Some(cwd),
            workspace_preset: crate::workspace_meta::parse_workspace_preset_metadata(
                self.session.history().header().metadata.as_ref(),
            )
            .0,
            branch: None,
            is_running: snap.agent.is_running,
            pending_approvals: 0,
            updated_at_ms: chrono::Utc::now().timestamp_millis(),
        }])
    }

    async fn subscribe_from(
        &self,
        _session_id: &str,
        _from_seq: Option<u64>,
    ) -> Result<
        (
            RemoteSessionSnapshot,
            mpsc::UnboundedReceiver<RpcEventFrame>,
        ),
        String,
    > {
        let mut obs = self.session.observe();
        let snap = obs.snapshot().clone();
        let version = obs.version();
        let cwd = crate::workspace_meta::env_cwd(self.session.catalog().env());
        let session_id = self.session.id();
        let (workspace_preset, _) = crate::workspace_meta::parse_workspace_preset_metadata(
            self.session.history().header().metadata.as_ref(),
        );
        let initial = RemoteSessionSnapshot {
            session_id: session_id.clone(),
            epoch: version.epoch,
            seq: version.revision,
            cwd,
            workspace_preset,
            branch: None,
            worktree_path: None,
            session_path: self.session.location().file_path().map(Path::to_path_buf),
            is_running: snap.agent.is_running,
            provider: snap.agent.provider_id.to_string(),
            model: snap.agent.model_id.to_string(),
            thinking: snap.agent.thinking_level.as_str().to_string(),
            session_name: snap.name.clone(),
            messages: snap.agent.messages.iter().cloned().collect(),
            pending_approvals: Vec::new(),
        };

        let (tx, rx) = mpsc::unbounded_channel();
        let sid_arc: Arc<str> = Arc::from(session_id.as_str());
        let stream_id: Arc<str> = Arc::from("local");
        tokio::spawn(async move {
            let mut seq = version.revision;
            while let Some(update) = obs.recv().await {
                if let SessionUpdate::Event { event, .. } = update
                    && let Some(v2) = session_event_to_v2(&event, &stream_id)
                {
                    seq = seq.saturating_add(1);
                    if tx
                        .send(RpcEventFrame {
                            session_id: Arc::clone(&sid_arc),
                            epoch: version.epoch,
                            seq,
                            event: v2,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
            }
        });
        Ok((initial, rx))
    }

    async fn unsubscribe(&self, _session_id: &str) -> Result<(), String> {
        Ok(())
    }

    async fn send_prompt(&self, _session_id: &str, text: &str, steer: bool) -> Result<(), String> {
        let input = SessionInput::new(text.to_string());
        if steer {
            self.session
                .steer(input)
                .await
                .map(|_| ())
                .map_err(|err| err.to_string())
        } else {
            self.session
                .prompt(input)
                .await
                .map(|_| ())
                .map_err(|err| err.to_string())
        }
    }

    async fn abort(&self, _session_id: &str) -> Result<(), String> {
        self.session.abort();
        Ok(())
    }

    async fn resolve_approval(
        &self,
        _session_id: &str,
        _approval_id: &str,
        _decision: ApprovalDecisionInput,
    ) -> Result<(), String> {
        Ok(())
    }

    async fn release_lease(&self, _session_id: &str) -> Result<SessionTakeoverTarget, String> {
        let cwd = crate::workspace_meta::env_cwd(self.session.catalog().env());
        Ok(SessionTakeoverTarget {
            session_id: self.session.id(),
            cwd,
            worktree_path: None,
            branch: None,
            storage_key: self.session.location().storage_key().map(str::to_owned),
        })
    }
}

// ── RpcClientSessionPort (multiplexed JSON-RPC 2.0 over Unix socket or WSS) ─

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, JsonRpcError>>>>>;
type SubscriberMap = Arc<Mutex<HashMap<String, mpsc::UnboundedSender<RpcEventFrame>>>>;
type PendingServerRequests = Arc<Mutex<HashMap<String, (String, JsonRpcId)>>>;

const RPC_CLIENT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const RPC_CLIENT_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Multiplexed JSON-RPC 2.0 client [`SessionPort`] connecting over `daemon.sock` (Unix NDJSON)
/// or Remote Gateway `WSS /v1/ws` (WebSocket JSON text frames).
#[derive(Clone)]
pub struct RpcClientSessionPort {
    outbound_tx: mpsc::UnboundedSender<String>,
    pending: PendingMap,
    subscribers: SubscriberMap,
    pending_server_requests: PendingServerRequests,
    next_id: Arc<AtomicU64>,
}

const MAX_RPC_UNIX_LINE_BYTES: usize = 16 * 1024 * 1024;

#[cfg(unix)]
async fn read_bounded_rpc_line<R: tokio::io::AsyncBufRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> std::io::Result<Option<String>> {
    let mut buf = Vec::new();
    loop {
        buf.clear();
        loop {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if buf.is_empty() {
                    return Ok(None);
                }
                break;
            }
            if let Some(newline_pos) = available.iter().position(|&b| b == b'\n') {
                let take_len = newline_pos + 1;
                if buf.len().saturating_add(take_len) > max_bytes {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("RPC frame exceeds maximum size ({max_bytes} bytes)"),
                    ));
                }
                buf.extend_from_slice(&available[..newline_pos]);
                reader.consume(take_len);
                break;
            }
            let chunk_len = available.len();
            if buf.len().saturating_add(chunk_len) > max_bytes {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("RPC frame exceeds maximum size ({max_bytes} bytes)"),
                ));
            }
            buf.extend_from_slice(available);
            reader.consume(chunk_len);
        }
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
        if buf.is_empty() {
            continue;
        }
        return String::from_utf8(buf)
            .map(Some)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err));
    }
}

/// Exchanges a device bearer token for a one-time `/v1/ws` ticket over plain HTTP (`ws://`).
async fn exchange_ws_ticket_over_http(ws_url: &str, bearer_token: &str) -> Result<String, String> {
    let parsed =
        url::Url::parse(ws_url).map_err(|err| format!("invalid websocket URL {ws_url}: {err}"))?;
    if parsed.scheme() != "ws" {
        return Err(
            "passing a raw device bearer token to wss:// requires a one-time ws ticket (`wst_...`) or `?ticket=` query parameter"
                .to_owned(),
        );
    }
    let host = parsed
        .host_str()
        .ok_or_else(|| format!("websocket URL {ws_url} has no host"))?;
    let port = parsed.port_or_known_default().unwrap_or(80);
    let mut stream = tokio::net::TcpStream::connect((host, port))
        .await
        .map_err(|err| format!("failed connecting to {host}:{port} for ws-ticket: {err}"))?;
    let host_header = if parsed.port().is_some() {
        format!("{host}:{port}")
    } else {
        host.to_owned()
    };
    let http_req = format!(
        "POST /v1/auth/ws-ticket HTTP/1.1\r\nHost: {host_header}\r\nAuthorization: Bearer {bearer_token}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream
        .write_all(http_req.as_bytes())
        .await
        .map_err(|err| format!("failed requesting /v1/auth/ws-ticket: {err}"))?;
    stream
        .flush()
        .await
        .map_err(|err| format!("failed flushing /v1/auth/ws-ticket request: {err}"))?;

    use tokio::io::AsyncReadExt as _;
    let mut resp_bytes = Vec::new();
    stream
        .take(64 * 1024)
        .read_to_end(&mut resp_bytes)
        .await
        .map_err(|err| format!("failed reading /v1/auth/ws-ticket response: {err}"))?;
    let resp_text = String::from_utf8(resp_bytes)
        .map_err(|err| format!("invalid UTF-8 in /v1/auth/ws-ticket response: {err}"))?;
    let (head, body) = resp_text
        .split_once("\r\n\r\n")
        .ok_or_else(|| "malformed HTTP response from /v1/auth/ws-ticket".to_owned())?;
    let status_line = head.lines().next().unwrap_or("");
    if !status_line.contains(" 200 ") {
        return Err(format!(
            "failed minting one-time WS ticket from /v1/auth/ws-ticket: {status_line} ({})",
            body.trim()
        ));
    }
    let json_body: Value = serde_json::from_str(body.trim())
        .map_err(|err| format!("invalid JSON from /v1/auth/ws-ticket: {err}"))?;
    json_body
        .get("ticket")
        .and_then(Value::as_str)
        .filter(|t| !t.is_empty())
        .map(ToOwned::to_owned)
        .ok_or_else(|| "missing `ticket` field in /v1/auth/ws-ticket response".to_owned())
}

impl RpcClientSessionPort {
    /// Connects to a local daemon Unix domain socket speaking multiplexed JSON-RPC 2.0 NDJSON.
    #[cfg(unix)]
    pub async fn connect_unix(socket_path: impl AsRef<Path>) -> Result<Self, String> {
        let stream = tokio::net::UnixStream::connect(socket_path.as_ref())
            .await
            .map_err(|err| {
                format!(
                    "failed to connect to daemon socket {}: {err}",
                    socket_path.as_ref().display()
                )
            })?;
        let (read_half, mut write_half) = stream.into_split();
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<String>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let subscribers: SubscriberMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_server_requests: PendingServerRequests = Arc::new(Mutex::new(HashMap::new()));

        tokio::spawn(async move {
            while let Some(mut line) = outbound_rx.recv().await {
                if !line.ends_with('\n') {
                    line.push('\n');
                }
                if write_half.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                let _ = write_half.flush().await;
            }
        });

        let pending_reader = Arc::clone(&pending);
        let subs_reader = Arc::clone(&subscribers);
        let srv_reqs_reader = Arc::clone(&pending_server_requests);
        tokio::spawn(async move {
            let mut reader = BufReader::new(read_half);
            while let Ok(Some(line)) =
                read_bounded_rpc_line(&mut reader, MAX_RPC_UNIX_LINE_BYTES).await
            {
                dispatch_incoming_jsonrpc(
                    line.as_bytes(),
                    &pending_reader,
                    &subs_reader,
                    &srv_reqs_reader,
                );
            }
            pending_reader
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            subs_reader
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            srv_reqs_reader
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        });

        let port = Self {
            outbound_tx,
            pending,
            subscribers,
            pending_server_requests,
            next_id: Arc::new(AtomicU64::new(1)),
        };
        port.initialize_handshake().await?;
        Ok(port)
    }

    /// Connects to a Remote Gateway WebSocket (`ws://` or `wss://` `/v1/ws`) speaking JSON-RPC 2.0.
    ///
    /// `token_or_ticket` accepts either a one-time WebSocket ticket (`wst_...`, sent directly in
    /// `Sec-WebSocket-Protocol: pi-ticket.<t>`) or a device bearer token (exchanged via
    /// `POST /v1/auth/ws-ticket` before upgrading). URLs already carrying `?ticket=...` are
    /// upgraded directly.
    pub async fn connect_ws(url: &str, token_or_ticket: Option<&str>) -> Result<Self, String> {
        let has_query_ticket = url::Url::parse(url)
            .ok()
            .is_some_and(|u| u.query_pairs().any(|(k, v)| k == "ticket" && !v.is_empty()));
        let ticket = match token_or_ticket.map(str::trim).filter(|t| !t.is_empty()) {
            Some(_) if has_query_ticket => None,
            Some(tok) if tok.starts_with("wst_") => Some(tok.to_owned()),
            Some(bearer) => Some(exchange_ws_ticket_over_http(url, bearer).await?),
            None => None,
        };

        let mut req = url
            .into_client_request()
            .map_err(|err| format!("invalid websocket URL {url}: {err}"))?;
        if let Some(ticket) = ticket {
            let subprotocol = format!("pi-ticket.{ticket}")
                .parse()
                .map_err(|err| format!("invalid Sec-WebSocket-Protocol header: {err}"))?;
            req.headers_mut()
                .insert("Sec-WebSocket-Protocol", subprotocol);
        }
        let (ws_stream, _) = tokio_tungstenite::connect_async(req)
            .await
            .map_err(|err| format!("failed to connect websocket {url}: {err}"))?;
        let (mut ws_sink, mut ws_rx) = ws_stream.split();
        let (outbound_tx, mut outbound_rx) = mpsc::unbounded_channel::<String>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let subscribers: SubscriberMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_server_requests: PendingServerRequests = Arc::new(Mutex::new(HashMap::new()));

        tokio::spawn(async move {
            while let Some(payload) = outbound_rx.recv().await {
                let trimmed = payload.trim_end_matches('\n').to_owned();
                if ws_sink.send(WsMessage::Text(trimmed.into())).await.is_err() {
                    break;
                }
            }
        });

        let pending_reader = Arc::clone(&pending);
        let subs_reader = Arc::clone(&subscribers);
        let srv_reqs_reader = Arc::clone(&pending_server_requests);
        tokio::spawn(async move {
            while let Some(Ok(msg)) = ws_rx.next().await {
                if let WsMessage::Text(text) = msg {
                    dispatch_incoming_jsonrpc(
                        text.as_bytes(),
                        &pending_reader,
                        &subs_reader,
                        &srv_reqs_reader,
                    );
                }
            }
            pending_reader
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            subs_reader
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            srv_reqs_reader
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
        });

        let port = Self {
            outbound_tx,
            pending,
            subscribers,
            pending_server_requests,
            next_id: Arc::new(AtomicU64::new(1)),
        };
        port.initialize_handshake().await?;
        Ok(port)
    }

    async fn initialize_handshake(&self) -> Result<(), String> {
        let params = serde_json::to_value(InitializeParams {
            protocol_version: CONTROL_PLANE_PROTOCOL_VERSION,
            client_info: Some(PeerInfo {
                name: "pi-tui-attach".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
            }),
            capabilities: Some(json!({ "bidirectionalRequests": true })),
            auth: None,
        })
        .map_err(|err| format!("failed encoding initialize params: {err}"))?;
        let _ = self
            .send_request_with_timeout("initialize", params, RPC_CLIENT_HANDSHAKE_TIMEOUT)
            .await?;
        let notif_bytes = encode_notification_ndjson("initialized", &json!({}))
            .map_err(|err| format!("failed encoding initialized notification: {err}"))?;
        let notif_str = String::from_utf8(notif_bytes)
            .map_err(|err| format!("invalid UTF-8 notification: {err}"))?;
        self.outbound_tx
            .send(notif_str)
            .map_err(|_| "JSON-RPC connection closed during initialize handshake".to_owned())?;
        Ok(())
    }

    async fn send_request(&self, method: &str, params: Value) -> Result<Value, String> {
        self.send_request_with_timeout(method, params, RPC_CLIENT_REQUEST_TIMEOUT)
            .await
    }

    async fn send_request_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, String> {
        let id_str = format!("req-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        let rpc_id = JsonRpcId::from(id_str.as_str());
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(id_str.clone(), tx);

        let encoded_bytes = encode_request_ndjson(&rpc_id, method, &params)
            .map_err(|err| format!("failed to serialize JSON-RPC request `{method}`: {err}"))?;
        let encoded = String::from_utf8(encoded_bytes)
            .map_err(|err| format!("invalid UTF-8 in JSON-RPC request `{method}`: {err}"))?;
        if self.outbound_tx.send(encoded).is_err() {
            self.pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&id_str);
            return Err("JSON-RPC connection closed".to_string());
        }
        let response = match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => return Err("JSON-RPC connection closed before response".to_string()),
            Err(_) => {
                self.pending
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&id_str);
                return Err(format!(
                    "JSON-RPC request `{method}` timed out after {}s",
                    timeout.as_secs()
                ));
            }
        };
        response.map_err(|err| format!("JSON-RPC error ({}): {}", err.code, err.message))
    }
}

fn dispatch_incoming_jsonrpc(
    raw: &[u8],
    pending: &PendingMap,
    subscribers: &SubscriberMap,
    pending_server_requests: &PendingServerRequests,
) {
    match parse_incoming_jsonrpc(raw) {
        IncomingJsonRpc::Response { id, result } => {
            let key = id.as_key_str();
            if let Some(tx) = pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(key.as_ref())
            {
                let _ = tx.send(result);
            }
        }
        IncomingJsonRpc::Notification(notif) => {
            if notif.method == "$/cancelRequest" {
                let id_key = notif
                    .params
                    .get("id")
                    .and_then(|v| match v {
                        Value::String(s) => Some(s.clone()),
                        Value::Number(n) => n.as_u64().map(|u| u.to_string()),
                        _ => None,
                    })
                    .unwrap_or_default();
                if !id_key.is_empty()
                    && let Some((sid, _)) = pending_server_requests
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .remove(&id_key)
                {
                    let subs = subscribers
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(tx) = subs.get(&sid) {
                        let _ = tx.send(RpcEventFrame {
                            session_id: Arc::from(sid.as_str()),
                            epoch: 0,
                            seq: 0,
                            event: RpcStreamEvent::ApprovalResolved {
                                approval: json!({
                                    "id": id_key,
                                    "approvalId": id_key,
                                }),
                            },
                        });
                    }
                }
                return;
            }
            if let Ok(Some(frame)) = decode_jsonrpc_notification_to_event_frame(&notif) {
                let subs = subscribers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(tx) = subs.get(frame.session_id.as_ref()) {
                    let _ = tx.send(frame);
                }
            }
        }
        IncomingJsonRpc::Request(srv_req) => {
            let p = &srv_req.params;
            let Some(sid) = p.get("sessionId").and_then(Value::as_str) else {
                return;
            };
            let epoch = p.get("epoch").and_then(Value::as_u64).unwrap_or(0);
            let seq = p.get("seq").and_then(Value::as_u64).unwrap_or(0);
            let id_key = srv_req.id.as_key_str().into_owned();

            match srv_req.method.as_str() {
                "permission/request" => {
                    pending_server_requests
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(id_key.clone(), (sid.to_owned(), srv_req.id));
                    let mut approval = p
                        .get("payload")
                        .and_then(Value::as_object)
                        .cloned()
                        .unwrap_or_default();
                    approval.insert("id".to_owned(), Value::String(id_key.clone()));
                    approval.insert("approvalId".to_owned(), Value::String(id_key));
                    if let Some(tool) = p.get("toolName").and_then(Value::as_str) {
                        approval.insert("toolName".to_owned(), Value::String(tool.to_owned()));
                    }
                    if let Some(summary) = p.get("summary").and_then(Value::as_str) {
                        approval.insert("summary".to_owned(), Value::String(summary.to_owned()));
                    }
                    let subs = subscribers
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(tx) = subs.get(sid) {
                        let _ = tx.send(RpcEventFrame {
                            session_id: Arc::from(sid),
                            epoch,
                            seq,
                            event: RpcStreamEvent::ApprovalRequested {
                                approval: Value::Object(approval),
                            },
                        });
                    }
                }
                "ui/request" => {
                    pending_server_requests
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .insert(id_key.clone(), (sid.to_owned(), srv_req.id));
                    let dialog_method = p
                        .get("dialogMethod")
                        .and_then(Value::as_str)
                        .unwrap_or("dialog")
                        .to_owned();
                    let payload = p.get("payload").cloned().unwrap_or(Value::Null);
                    let subs = subscribers
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(tx) = subs.get(sid) {
                        let _ = tx.send(RpcEventFrame {
                            session_id: Arc::from(sid),
                            epoch,
                            seq,
                            event: RpcStreamEvent::UiRequest {
                                request_id: Arc::from(id_key.as_str()),
                                method: dialog_method,
                                payload,
                            },
                        });
                    }
                }
                _ => {}
            }
        }
        IncomingJsonRpc::Invalid { .. } | IncomingJsonRpc::UnmatchedErrorResponse(_) => {}
    }
}

#[async_trait]
impl SessionPort for RpcClientSessionPort {
    async fn list_sessions(&self) -> Result<Vec<SessionSummary>, String> {
        let val = self.send_request("session/list", json!({})).await?;
        let raw_sessions = val
            .get("sessions")
            .cloned()
            .ok_or_else(|| format!("missing `sessions` field in session/list response: {val}"))?;
        let sessions: Vec<RpcSessionDescriptor> = serde_json::from_value(raw_sessions)
            .map_err(|err| format!("invalid `sessions` payload in session/list: {err}"))?;
        Ok(sessions
            .into_iter()
            .map(|s| SessionSummary {
                session_id: s.session_id.to_string(),
                name: s.name,
                cwd: s.cwd.map(PathBuf::from),
                workspace_preset: s.workspace_preset,
                branch: None,
                is_running: !s.is_idle,
                pending_approvals: 0,
                updated_at_ms: s.updated_at_ms,
            })
            .collect())
    }

    async fn subscribe_from(
        &self,
        session_id: &str,
        from_seq: Option<u64>,
    ) -> Result<
        (
            RemoteSessionSnapshot,
            mpsc::UnboundedReceiver<RpcEventFrame>,
        ),
        String,
    > {
        let (tx, rx) = mpsc::unbounded_channel();
        self.subscribers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(session_id.to_string(), tx.clone());

        let mut params = json!({ "sessionId": session_id });
        if let Some(seq) = from_seq {
            params["fromSeqExclusive"] = json!(seq);
        }
        let val = match self.send_request("session/subscribe", params).await {
            Ok(val) => val,
            Err(err) => {
                self.subscribers
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(session_id);
                return Err(err);
            }
        };

        let resolved_id = val
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or(session_id)
            .to_owned();
        let epoch = val.get("epoch").and_then(Value::as_u64).unwrap_or(0);
        let seq = val
            .get("seq")
            .or_else(|| val.get("currentSeq"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let snapshot = val.get("snapshot").unwrap_or(&val);

        if resolved_id != session_id {
            let mut subs = self
                .subscribers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            subs.remove(session_id);
            subs.insert(resolved_id.clone(), tx);
        }
        let parsed = parse_remote_snapshot(&resolved_id, epoch, seq, snapshot);
        Ok((parsed, rx))
    }

    async fn unsubscribe(&self, session_id: &str) -> Result<(), String> {
        self.subscribers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(session_id);
        let _ = self
            .send_request("session/unsubscribe", json!({ "sessionId": session_id }))
            .await?;
        Ok(())
    }

    async fn send_prompt(&self, session_id: &str, text: &str, steer: bool) -> Result<(), String> {
        let method = if steer { "turn/steer" } else { "turn/prompt" };
        let _ = self
            .send_request(
                method,
                json!({
                    "sessionId": session_id,
                    "message": text,
                }),
            )
            .await?;
        Ok(())
    }

    async fn abort(&self, session_id: &str) -> Result<(), String> {
        let _ = self
            .send_request("turn/abort", json!({ "sessionId": session_id }))
            .await?;
        Ok(())
    }

    async fn resolve_approval(
        &self,
        session_id: &str,
        approval_id: &str,
        decision: ApprovalDecisionInput,
    ) -> Result<(), String> {
        // 1. If `approval_id` corresponds to a live Server -> Client `permission/request`,
        //    answer it directly with a standard JSON-RPC 2.0 Response.
        let maybe_srv_req = self
            .pending_server_requests
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(approval_id);
        if let Some((_sid, srv_id)) = maybe_srv_req {
            let result_val = match decision {
                ApprovalDecisionInput::AllowOnce => json!({ "decision": "allow_once" }),
                ApprovalDecisionInput::AllowSession => json!({ "decision": "allow_session" }),
                ApprovalDecisionInput::AllowAlways { rule } => {
                    json!({ "decision": "allow_always", "rule": rule })
                }
                ApprovalDecisionInput::Reject { reason } => {
                    json!({ "decision": "deny", "reason": reason })
                }
                ApprovalDecisionInput::Dismiss { reason } => {
                    json!({ "decision": "dismiss", "reason": reason })
                }
                ApprovalDecisionInput::Revise { instruction } => {
                    json!({ "decision": "revise", "instruction": instruction })
                }
            };
            let resp_bytes = encode_success_ndjson(&srv_id, &result_val)
                .map_err(|err| format!("failed encoding permission JSON-RPC response: {err}"))?;
            let resp_str = String::from_utf8(resp_bytes)
                .map_err(|err| format!("invalid UTF-8 in permission JSON-RPC response: {err}"))?;
            self.outbound_tx
                .send(resp_str)
                .map_err(|_| "JSON-RPC connection closed".to_owned())?;
            return Ok(());
        }

        // 2. Otherwise resolve persisted daemon / detached interactive approval via `daemon/*`.
        let (method, params) = match decision {
            ApprovalDecisionInput::AllowOnce => (
                "daemon/approve",
                json!({
                    "sessionId": session_id,
                    "approvalId": approval_id,
                    "sessionWide": false,
                }),
            ),
            ApprovalDecisionInput::AllowSession => (
                "daemon/approve",
                json!({
                    "sessionId": session_id,
                    "approvalId": approval_id,
                    "sessionWide": true,
                }),
            ),
            ApprovalDecisionInput::AllowAlways { rule } => (
                "daemon/approve",
                json!({
                    "sessionId": session_id,
                    "approvalId": approval_id,
                    "sessionWide": true,
                    "rule": rule,
                }),
            ),
            ApprovalDecisionInput::Reject { reason } => (
                "daemon/reject",
                json!({
                    "sessionId": session_id,
                    "approvalId": approval_id,
                    "reason": reason,
                    "wake": true,
                }),
            ),
            ApprovalDecisionInput::Dismiss { reason } => (
                "daemon/reject",
                json!({
                    "sessionId": session_id,
                    "approvalId": approval_id,
                    "reason": reason,
                    "wake": false,
                }),
            ),
            ApprovalDecisionInput::Revise { instruction } => (
                "daemon/revise",
                json!({
                    "sessionId": session_id,
                    "approvalId": approval_id,
                    "instruction": instruction,
                }),
            ),
        };
        let _ = self.send_request(method, params).await?;
        Ok(())
    }

    async fn release_lease(&self, session_id: &str) -> Result<SessionTakeoverTarget, String> {
        let val = self
            .send_request("session/releaseLease", json!({ "sessionId": session_id }))
            .await?;
        let released_id = val
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or(session_id)
            .to_owned();
        let cwd = val
            .get("cwd")
            .and_then(Value::as_str)
            .map(PathBuf::from)
            .ok_or_else(|| format!("missing `cwd` in session/releaseLease response: {val}"))?;
        let worktree_path = val
            .get("worktreePath")
            .and_then(Value::as_str)
            .map(PathBuf::from);
        let branch = val
            .get("branch")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let storage_key = val
            .get("storageKey")
            .or_else(|| val.get("sessionJsonlPath"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        Ok(SessionTakeoverTarget {
            session_id: released_id,
            cwd,
            worktree_path,
            branch,
            storage_key,
        })
    }
}

pub(crate) fn parse_remote_snapshot_public(
    session_id: &str,
    epoch: u64,
    seq: u64,
    value: &Value,
) -> RemoteSessionSnapshot {
    parse_remote_snapshot(session_id, epoch, seq, value)
}

fn parse_remote_snapshot(
    session_id: &str,
    epoch: u64,
    seq: u64,
    value: &Value,
) -> RemoteSessionSnapshot {
    let cwd = value
        .get("cwd")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    let workspace_preset = value
        .get("workspace")
        .or_else(|| value.get("workspacePreset"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let branch = value
        .get("branch")
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let worktree_path = value
        .get("worktreePath")
        .and_then(Value::as_str)
        .map(PathBuf::from);
    let session_path = value
        .get("sessionJsonlPath")
        .or_else(|| value.get("sessionPath"))
        .and_then(Value::as_str)
        .map(PathBuf::from);
    let is_running = value
        .get("isRunning")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let provider = value
        .get("provider")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let model = value
        .get("model")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let thinking = value
        .get("thinking")
        .and_then(Value::as_str)
        .unwrap_or("off")
        .to_string();
    let session_name = value
        .get("sessionName")
        .or_else(|| value.get("name"))
        .and_then(Value::as_str)
        .map(ToString::to_string);
    let messages: Vec<Message> = value
        .get("messages")
        .and_then(|m| serde_json::from_value(m.clone()).ok())
        .unwrap_or_default();
    let pending_approvals = value
        .get("pendingApprovals")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();

    RemoteSessionSnapshot {
        session_id: session_id.to_string(),
        epoch,
        seq,
        cwd,
        workspace_preset,
        branch,
        worktree_path,
        session_path,
        is_running,
        provider,
        model,
        thinking,
        session_name,
        messages,
        pending_approvals,
    }
}
