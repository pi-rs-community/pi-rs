//! Unified `axum` HTTPS/WSS Remote Gateway v1 hosted inside `pi-daemon`.
//!
//! Exposes pairing, short-lived one-time WebSocket tickets, scoped REST endpoints
//! (projects, sessions, root-confined Git/files, blobs, approvals, models), and
//! multiplexed `/v1/ws` live session streaming with `epoch + fromSeqExclusive` replay.

pub mod bonjour;
pub mod protocol;
pub mod tls_auto;
pub mod workspace_api;
pub mod ws;
mod ws_workspace;

pub use bonjour::BonjourAdvertisement;
pub use tls_auto::{ensure_self_signed_tls, generate_self_signed_p256_pem};

use std::collections::HashMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use axum::body::Body;
use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, DefaultBodyLimit, Path as AxumPath, Query, State};
use axum::http::{Extensions, HeaderMap, StatusCode, header};
use axum::response::Response;
use axum::routing::{delete, get, post};
use axum::serve::IncomingStream;
use axum::{Json, Router};
use base64::Engine as _;
use pi_coding::load_offline_model_catalog;
use pi_daemon_store::{
    AuthenticatedRemoteDevice, DaemonError, OwnerPermissionMode, RemoteAuthService,
    RemoteGatewayRuntimeInfo, RemoteScope, build_remote_pairing_uri,
};
use pi_rpc::schema::RpcEventFrame;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, broadcast, mpsc, watch};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

use crate::interactive::{
    CreateInteractiveSessionRequest, InteractiveSessionManager, SessionProfile,
};
use crate::remote::protocol::{
    ApiErrorBody, ApprovalsListResponse, BlobUploadJsonRequest, DeleteSessionResponse,
    DevicesListResponse, FileContentQuery, FileSearchQuery, FileSearchResponse, FileTreeQuery,
    GitBranchChangesQuery, GitBranchChangesResponse, GitBranchesResponse, GitCommitRequest,
    GitDiffQuery, GitHunkRequest, GitWorktreesResponse, HostInfoResponse, IssuePairRequest,
    ModelsResponse, OpenSessionResponse, ProjectsResponse, PromoteSessionResponse,
    RedeemPairRequest, RedeemPairResponse, SessionsResponse, UnifiedApprovalItem, WsTicketResponse,
};
use crate::remote::workspace_api::{
    REMOTE_BLOB_TTL, canonicalize_allowed_roots, discover_projects, git_apply_hunk,
    git_branch_changes, git_branches, git_commit, git_diff, git_status, git_worktrees,
    is_canonical_path_allowed, list_file_tree, load_blob, prune_expired_blobs, read_file_content,
    resolve_allowed_workspace_root, resolve_prospective_target_canonical, save_blob, search_files,
    validate_workspace_preset_allowed,
};
use crate::remote::ws::{ActiveWsRegistry, ws_handler};

pub use workspace_api::{MAX_BLOBS_PER_COMMAND, MAX_EXPANDED_BLOB_BYTES, MAX_TOTAL_BLOB_DIR_BYTES};

/// Wire protocol version advertised by `/v1/host/info`.
pub const REMOTE_PROTOCOL_VERSION: u32 = 2;

const IDLE_SWEEP_INTERVAL: Duration = Duration::from_secs(30);
/// 28 MiB body limit on `/v1/blobs` (covers 20 MiB raw payload base64-encoded to ~27 MiB).
const BLOB_UPLOAD_BODY_LIMIT_BYTES: usize = 28 * 1024 * 1024;
/// Maximum concurrent in-flight TLS handshakes accepted by [`RustlsTcpListener`].
const MAX_CONCURRENT_TLS_HANDSHAKES: usize = 64;
/// Per-IP token bucket parameters for `POST /v1/auth/pair/redeem`.
const PAIR_REDEEM_BUCKET_CAPACITY: f64 = 10.0;
const PAIR_REDEEM_REFILL_PER_SEC: f64 = 10.0 / 60.0;
const PAIR_REDEEM_MAX_TRACKED_IPS: usize = 4_096;

#[derive(Debug, Clone)]
struct TokenBucket {
    tokens: f64,
    last_refill: Instant,
}

/// Per-IP token-bucket rate limiter protecting `POST /v1/auth/pair/redeem` from brute-force floods.
#[derive(Debug, Default)]
pub struct PairRedeemRateLimiter {
    buckets: Mutex<HashMap<IpAddr, TokenBucket>>,
}

impl PairRedeemRateLimiter {
    pub fn allow(&self, ip: IpAddr) -> bool {
        let now = Instant::now();
        let mut map = self
            .buckets
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if map.len() >= PAIR_REDEEM_MAX_TRACKED_IPS && !map.contains_key(&ip) {
            map.retain(|_, bucket| {
                now.duration_since(bucket.last_refill) < Duration::from_secs(300)
            });
            if map.len() >= PAIR_REDEEM_MAX_TRACKED_IPS {
                // Fail closed for untracked IPs while saturated so IP-spray attacks
                // can never reset active rate-limit buckets.
                return false;
            }
        }
        let bucket = map.entry(ip).or_insert_with(|| TokenBucket {
            tokens: PAIR_REDEEM_BUCKET_CAPACITY,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens =
            (bucket.tokens + elapsed * PAIR_REDEEM_REFILL_PER_SEC).min(PAIR_REDEEM_BUCKET_CAPACITY);
        bucket.last_refill = now;
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

/// Optional TLS certificate/key pair for serving native HTTPS/WSS directly.
#[derive(Debug, Clone)]
pub struct RemoteTlsConfig {
    pub cert_pem_path: PathBuf,
    pub key_pem_path: PathBuf,
}

/// Configuration for binding and running [`RemoteGateway`].
#[derive(Debug, Clone)]
pub struct RemoteGatewayConfig {
    pub bind_addr: SocketAddr,
    pub advertised_routes: Vec<String>,
    pub allowed_roots: Vec<PathBuf>,
    pub blobs_dir: PathBuf,
    pub tls: Option<RemoteTlsConfig>,
    pub advertise_bonjour: bool,
}

impl RemoteGatewayConfig {
    pub fn loopback_ephemeral(agent_dir: &Path) -> Self {
        Self {
            bind_addr: SocketAddr::from(([127, 0, 0, 1], 0)),
            advertised_routes: Vec::new(),
            allowed_roots: Vec::new(),
            blobs_dir: agent_dir.join("daemon").join("remote-blobs"),
            tls: None,
            advertise_bonjour: false,
        }
    }
}

/// Shared state injected into every `axum` handler in the Remote Gateway.
pub struct RemoteGatewayState {
    pub auth: RemoteAuthService,
    pub interactive: Arc<InteractiveSessionManager>,
    pub active_ws: Arc<ActiveWsRegistry>,
    pub blobs_dir: PathBuf,
    pub allowed_roots: Vec<PathBuf>,
    pub runtime_info: RemoteGatewayRuntimeInfo,
    pub daemon_live_events_tx: Option<broadcast::Sender<Arc<RpcEventFrame>>>,
    pub pair_rate_limiter: Arc<PairRedeemRateLimiter>,
    pub shutdown_rx: watch::Receiver<bool>,
}

/// Handle to a spawned [`RemoteGateway`] background server.
pub struct RemoteGatewayHandle {
    runtime_info: RemoteGatewayRuntimeInfo,
    active_ws: Arc<ActiveWsRegistry>,
    interactive: Arc<InteractiveSessionManager>,
    shutdown_tx: watch::Sender<bool>,
    server_task: Option<tokio::task::JoinHandle<()>>,
    evict_task: tokio::task::JoinHandle<()>,
    cache_invalidation_task: Option<tokio::task::JoinHandle<()>>,
    bonjour: Option<BonjourAdvertisement>,
}

impl RemoteGatewayHandle {
    pub fn local_addr(&self) -> SocketAddr {
        self.runtime_info.listen_addr
    }

    pub fn runtime_info(&self) -> RemoteGatewayRuntimeInfo {
        self.runtime_info.clone()
    }

    pub fn interactive(&self) -> &Arc<InteractiveSessionManager> {
        &self.interactive
    }

    pub fn active_ws_registry(&self) -> Arc<ActiveWsRegistry> {
        Arc::clone(&self.active_ws)
    }

    /// Immediately closes any open WebSocket connections belonging to a revoked device.
    pub fn revoke_device_connections(&self, device_id: &str) -> usize {
        self.active_ws.revoke_device(device_id)
    }

    /// Awaits unexpected exit or panic of the underlying HTTP/WS server task so supervisors
    /// can monitor gateway liveness alongside the main daemon engine loop.
    pub async fn wait_server_exit(&mut self) -> Result<(), tokio::task::JoinError> {
        match self.server_task.take() {
            Some(task) => task.await,
            None => std::future::pending().await,
        }
    }

    /// Signals graceful gateway shutdown and closes all active interactive sessions & sockets.
    pub async fn shutdown(mut self) {
        if let Some(bonjour) = self.bonjour {
            bonjour.stop();
        }
        let _ = self.shutdown_tx.send(true);
        self.active_ws.shutdown_all();
        self.interactive.shutdown_all().await;
        self.evict_task.abort();
        if let Some(task) = self.cache_invalidation_task {
            task.abort();
        }
        if let Some(server_task) = self.server_task.take() {
            let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
        }
    }
}

/// Builder / launcher for the `pi-daemon` Remote Gateway v1 HTTP+WSS server.
pub struct RemoteGateway;

impl RemoteGateway {
    /// Binds the TCP (or TLS) listener and spawns the `axum` server and idle-eviction loop.
    pub async fn spawn(
        config: RemoteGatewayConfig,
        auth: RemoteAuthService,
        interactive: Arc<InteractiveSessionManager>,
        daemon_live_events_tx: Option<broadcast::Sender<Arc<RpcEventFrame>>>,
    ) -> Result<RemoteGatewayHandle, DaemonError> {
        fs::create_dir_all(&config.blobs_dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            let _ = fs::set_permissions(&config.blobs_dir, fs::Permissions::from_mode(0o700));
        }
        let startup_blobs_dir = config.blobs_dir.clone();
        let _ = tokio::task::spawn_blocking(move || {
            prune_expired_blobs(&startup_blobs_dir, SystemTime::now(), REMOTE_BLOB_TTL)
        })
        .await;

        let tls_bundle = match &config.tls {
            Some(tls_cfg) => Some(load_tls_acceptor(tls_cfg)?),
            None => None,
        };

        let tcp_listener = TcpListener::bind(config.bind_addr).await?;
        let local_addr = tcp_listener.local_addr()?;
        let scheme = if tls_bundle.is_some() {
            "https"
        } else {
            "http"
        };
        let cert_spki_fingerprint = tls_bundle.as_ref().map(|(_, fp)| fp.clone());
        let routes = if config.advertised_routes.is_empty() {
            vec![format!("{scheme}://{local_addr}")]
        } else {
            config.advertised_routes.clone()
        };

        let runtime_info = RemoteGatewayRuntimeInfo {
            listen_addr: local_addr,
            scheme: scheme.to_owned(),
            cert_spki_fingerprint: cert_spki_fingerprint.clone(),
            routes,
        };

        let bonjour = if config.advertise_bonjour {
            let service_name = std::env::var("HOSTNAME")
                .or_else(|_| std::env::var("COMPUTERNAME"))
                .unwrap_or_else(|_| "pi-daemon".to_owned());
            let auth_for_host = auth.clone();
            let now_ms = pi_core::time::unix_timestamp_ms();
            let host_id = tokio::task::spawn_blocking(move || auth_for_host.ensure_host_id(now_ms))
                .await
                .map_err(|err| {
                    DaemonError::Io(std::io::Error::other(format!(
                        "ensure_host_id task failed: {err}"
                    )))
                })??;
            BonjourAdvertisement::start(
                &service_name,
                local_addr.port(),
                &host_id,
                scheme,
                cert_spki_fingerprint.as_deref(),
            )
        } else {
            None
        };

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let active_ws = Arc::new(ActiveWsRegistry::default());
        let blobs_dir_for_gc = config.blobs_dir.clone();
        let state = Arc::new(RemoteGatewayState {
            auth,
            interactive: Arc::clone(&interactive),
            active_ws: Arc::clone(&active_ws),
            blobs_dir: config.blobs_dir,
            allowed_roots: config.allowed_roots,
            runtime_info: runtime_info.clone(),
            daemon_live_events_tx: daemon_live_events_tx.clone(),
            pair_rate_limiter: Arc::new(PairRedeemRateLimiter::default()),
            shutdown_rx: shutdown_rx.clone(),
        });

        let router = build_router(state);

        let mut serve_shutdown = shutdown_rx.clone();
        let graceful = async move {
            while !*serve_shutdown.borrow_and_update() {
                if serve_shutdown.changed().await.is_err() {
                    break;
                }
            }
        };

        let server_task = match tls_bundle {
            Some((acceptor, _)) => {
                let tls_listener = RustlsTcpListener::new(tcp_listener, acceptor, local_addr);
                tokio::spawn(async move {
                    let _ = axum::serve(
                        tls_listener,
                        router.into_make_service_with_connect_info::<PeerSocketAddr>(),
                    )
                    .with_graceful_shutdown(graceful)
                    .await;
                })
            }
            None => tokio::spawn(async move {
                let _ = axum::serve(
                    tcp_listener,
                    router.into_make_service_with_connect_info::<PeerSocketAddr>(),
                )
                .with_graceful_shutdown(graceful)
                .await;
            }),
        };

        let cache_invalidation_task = daemon_live_events_tx.as_ref().map(|live_tx| {
            let mut live_rx = live_tx.subscribe();
            let mut inv_shutdown = shutdown_rx.clone();
            let inv_interactive = Arc::clone(&interactive);
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = inv_shutdown.changed() => {
                            if *inv_shutdown.borrow() {
                                break;
                            }
                        }
                        ev = live_rx.recv() => {
                            match ev {
                                Ok(frame) => {
                                    inv_interactive.publish_background_event(&frame).await;
                                    if matches!(
                                        frame.event,
                                        pi_rpc::schema::RpcStreamEvent::RunStarted { .. }
                                            | pi_rpc::schema::RpcStreamEvent::RunFinished { .. }
                                            | pi_rpc::schema::RpcStreamEvent::AgentEnd { .. }
                                            | pi_rpc::schema::RpcStreamEvent::AgentSettled { .. }
                                            | pi_rpc::schema::RpcStreamEvent::SessionInfoChanged { .. }
                                    ) {
                                        inv_interactive.invalidate_discovered_projects_cache().await;
                                    }
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => {
                                    inv_interactive.invalidate_discovered_projects_cache().await;
                                }
                                Err(broadcast::error::RecvError::Closed) => break,
                            }
                        }
                    }
                }
            })
        });

        let evict_interactive = Arc::clone(&interactive);
        let active_notify = interactive.active_session_notify();
        let mut evict_shutdown = shutdown_rx;
        let evict_task = tokio::spawn(async move {
            let _ = evict_interactive.background_hubs().evict_idle();
            let mut next_blob_gc = tokio::time::Instant::now() + REMOTE_BLOB_TTL;
            loop {
                let has_sessions = evict_interactive.active_session_count().await > 0;
                let next_evict =
                    has_sessions.then(|| tokio::time::Instant::now() + IDLE_SWEEP_INTERVAL);
                let wake_at = match next_evict {
                    Some(ev) => ev.min(next_blob_gc),
                    None => next_blob_gc,
                };
                tokio::select! {
                    _ = evict_shutdown.changed() => {
                        if *evict_shutdown.borrow() {
                            break;
                        }
                    }
                    () = active_notify.notified(), if !has_sessions => {}
                    () = tokio::time::sleep_until(wake_at) => {
                        if evict_interactive.active_session_count().await > 0 {
                            let _ = evict_interactive.evict_idle_sessions().await;
                        }
                        if tokio::time::Instant::now() >= next_blob_gc {
                            let dir = blobs_dir_for_gc.clone();
                            let _ = tokio::task::spawn_blocking(move || {
                                prune_expired_blobs(&dir, SystemTime::now(), REMOTE_BLOB_TTL)
                            })
                            .await;
                            next_blob_gc = tokio::time::Instant::now() + REMOTE_BLOB_TTL;
                        }
                    }
                }
            }
        });

        Ok(RemoteGatewayHandle {
            runtime_info,
            active_ws,
            interactive,
            shutdown_tx,
            server_task: Some(server_task),
            evict_task,
            cache_invalidation_task,
            bonjour,
        })
    }
}

/// Builds the full `axum::Router` for Remote Gateway v1 (exposed for in-process router tests too).
pub fn build_router(state: Arc<RemoteGatewayState>) -> Router {
    Router::new()
        .route("/v1/health", get(health_handler))
        .route("/v1/host/info", get(host_info_handler))
        .route("/v1/auth/pair/redeem", post(pair_redeem_handler))
        .route("/v1/auth/pair/issue", post(pair_issue_handler))
        .route("/v1/auth/ws-ticket", post(ws_ticket_handler))
        .route("/v1/auth/devices", get(devices_list_handler))
        .route(
            "/v1/auth/devices/{device_id}",
            delete(device_revoke_handler),
        )
        .route("/v1/projects", get(projects_list_handler))
        .route(
            "/v1/sessions",
            get(sessions_list_handler).post(sessions_create_handler),
        )
        .route("/v1/sessions/{session_id}", delete(session_delete_handler))
        .route(
            "/v1/sessions/{session_id}/takeover",
            post(session_takeover_handler),
        )
        .route(
            "/v1/sessions/{session_id}/promote",
            post(session_promote_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/status",
            get(git_status_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/diff",
            get(git_diff_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/branches",
            get(git_branches_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/branch-changes",
            get(git_branch_changes_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/hunk",
            post(git_hunk_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/commit",
            post(git_commit_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/git/worktrees",
            get(git_worktrees_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/files/tree",
            get(files_tree_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/files/content",
            get(files_content_handler),
        )
        .route(
            "/v1/workspaces/{workspace_id}/files/search",
            get(files_search_handler),
        )
        .route(
            "/v1/blobs",
            post(blob_upload_handler).layer(DefaultBodyLimit::max(BLOB_UPLOAD_BODY_LIMIT_BYTES)),
        )
        .route("/v1/blobs/{blob_id}", get(blob_download_handler))
        .route("/v1/approvals", get(approvals_list_handler))
        .route("/v1/models", get(models_list_handler))
        .route("/v1/ws", get(ws_handler))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// Auth & Scope Helpers
// ---------------------------------------------------------------------------

type ApiResult<T> = Result<T, (StatusCode, Json<ApiErrorBody>)>;

fn api_error(
    status: StatusCode,
    code: &'static str,
    message: impl Into<String>,
) -> (StatusCode, Json<ApiErrorBody>) {
    (status, Json(ApiErrorBody::new(code, message)))
}

fn daemon_err_to_api(err: DaemonError) -> (StatusCode, Json<ApiErrorBody>) {
    match err {
        DaemonError::InvalidInput(msg) => api_error(StatusCode::BAD_REQUEST, "invalid_input", msg),
        DaemonError::InsecurePath(msg) => api_error(StatusCode::FORBIDDEN, "insecure_path", msg),
        DaemonError::PermissionDenied(msg) => api_error(StatusCode::FORBIDDEN, "forbidden", msg),
        other => api_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            other.to_string(),
        ),
    }
}

async fn run_blocking_api<T, F>(label: &'static str, f: F) -> ApiResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, DaemonError> + Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|join_err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                format!("{label} task failed: {join_err}"),
            )
        })?
        .map_err(daemon_err_to_api)
}

async fn require_bearer(
    headers: &HeaderMap,
    state: &RemoteGatewayState,
    required_scope: Option<RemoteScope>,
) -> ApiResult<AuthenticatedRemoteDevice> {
    let raw = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "))
        .ok_or_else(|| {
            api_error(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "missing Bearer authorization header",
            )
        })?
        .to_owned();
    let now_ms = pi_core::time::unix_timestamp_ms();
    let auth_service = state.auth.clone();
    let auth = run_blocking_api("bearer auth", move || {
        auth_service.authenticate_bearer(&raw, now_ms)
    })
    .await?
    .ok_or_else(|| {
        api_error(
            StatusCode::UNAUTHORIZED,
            "invalid_token",
            "device token is invalid, expired, or revoked",
        )
    })?;
    if let Some(scope) = required_scope
        && !auth.has_scope(scope)
    {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            format!("missing required scope `{scope:?}`"),
        ));
    }
    Ok(auth)
}

async fn build_host_info(state: &RemoteGatewayState) -> ApiResult<HostInfoResponse> {
    let now_ms = pi_core::time::unix_timestamp_ms();
    let auth_service = state.auth.clone();
    let host_id =
        run_blocking_api("host info", move || auth_service.ensure_host_id(now_ms)).await?;
    let hostname = std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| "pi-host".to_owned());
    let mut capabilities = vec![
        "remote_transport".to_owned(),
        "interactive_rpc".to_owned(),
        "ws_multiplex".to_owned(),
        "seq_replay".to_owned(),
        "git_read".to_owned(),
        "git_branch_review".to_owned(),
        "git_write".to_owned(),
        "files_read".to_owned(),
        "blobs".to_owned(),
        "isolated_sidecar".to_owned(),
    ];
    if state.interactive.daemon_runner().is_some() {
        capabilities.push("daemon_background_sync".to_owned());
    }
    Ok(HostInfoResponse {
        host_id,
        hostname,
        os: std::env::consts::OS.to_owned(),
        arch: std::env::consts::ARCH.to_owned(),
        server_version: env!("CARGO_PKG_VERSION").to_owned(),
        protocol_version: REMOTE_PROTOCOL_VERSION,
        capabilities,
        cert_spki_fingerprint: state.runtime_info.cert_spki_fingerprint.clone(),
        routes: state.runtime_info.routes.clone(),
    })
}

// ---------------------------------------------------------------------------
// Route Handlers
// ---------------------------------------------------------------------------

async fn health_handler() -> Json<Value> {
    Json(json!({ "ok": true, "protocolVersion": REMOTE_PROTOCOL_VERSION }))
}

async fn host_info_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<HostInfoResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::HostRead)).await?;
    let info = build_host_info(&state).await?;
    Ok(Json(info))
}

async fn pair_redeem_handler(
    extensions: Extensions,
    State(state): State<Arc<RemoteGatewayState>>,
    Json(req): Json<RedeemPairRequest>,
) -> ApiResult<Json<RedeemPairResponse>> {
    let peer_ip = extensions
        .get::<ConnectInfo<PeerSocketAddr>>()
        .map(|ConnectInfo(PeerSocketAddr(addr))| addr.ip())
        .or_else(|| {
            extensions
                .get::<ConnectInfo<SocketAddr>>()
                .map(|ConnectInfo(addr)| addr.ip())
        })
        .unwrap_or(IpAddr::V4(Ipv4Addr::LOCALHOST));
    if !state.pair_rate_limiter.allow(peer_ip) {
        return Err(api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "too many pairing redemption attempts; try again shortly",
        ));
    }
    let now_ms = pi_core::time::unix_timestamp_ms();
    let auth_service = state.auth.clone();
    let paired = run_blocking_api("pair redeem", move || {
        auth_service.redeem_pairing_code(&req.code, &req.device_name, req.platform, now_ms)
    })
    .await?
    .ok_or_else(|| {
        api_error(
            StatusCode::UNAUTHORIZED,
            "invalid_pairing_code",
            "pairing code is invalid, expired, or locked out",
        )
    })?;
    let host_info = build_host_info(&state).await?;
    Ok(Json(RedeemPairResponse {
        host_id: paired.host_id,
        device: paired.device,
        device_token: paired.device_token,
        host_info,
    }))
}

async fn pair_issue_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
    Json(req): Json<IssuePairRequest>,
) -> ApiResult<Json<Value>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::AdminPair)).await?;
    let now_ms = pi_core::time::unix_timestamp_ms();
    let auth_service = state.auth.clone();
    let role = req.role;
    let issued = run_blocking_api("pair issue", move || {
        auth_service.issue_pairing_code(role, now_ms)
    })
    .await?;
    let pairing_uri = build_remote_pairing_uri(
        &issued.host_id,
        &issued.code,
        issued.expires_at_ms,
        Some(&state.runtime_info),
    );
    Ok(Json(json!({
        "hostId": issued.host_id,
        "code": issued.code,
        "role": issued.role,
        "issuedAtMs": issued.issued_at_ms,
        "expiresAtMs": issued.expires_at_ms,
        "pairingUri": pairing_uri,
    })))
}

async fn ws_ticket_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<WsTicketResponse>> {
    let auth = require_bearer(&headers, &state, None).await?;
    let now_ms = pi_core::time::unix_timestamp_ms();
    let grant = state.auth.mint_ws_ticket(&auth, now_ms).map_err(|err| {
        api_error(
            StatusCode::TOO_MANY_REQUESTS,
            "ticket_limit_reached",
            err.to_string(),
        )
    })?;
    Ok(Json(WsTicketResponse {
        ticket: grant.ticket,
        expires_at_ms: grant.expires_at_ms,
        device_id: grant.device_id,
        scopes: grant.scopes,
    }))
}

#[derive(Debug, Default, Deserialize)]
struct DevicesListQuery {
    #[serde(default)]
    include_revoked: bool,
}

async fn devices_list_handler(
    headers: HeaderMap,
    Query(query): Query<DevicesListQuery>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<DevicesListResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::HostRead)).await?;
    let auth_service = state.auth.clone();
    let include_revoked = query.include_revoked;
    let devices = run_blocking_api("devices list", move || {
        auth_service.list_devices(include_revoked)
    })
    .await?;
    Ok(Json(DevicesListResponse { devices }))
}

async fn device_revoke_handler(
    headers: HeaderMap,
    AxumPath(device_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<Value>> {
    let auth = require_bearer(&headers, &state, None).await?;
    if auth.device_id != device_id && !auth.has_scope(RemoteScope::AdminPair) {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "revoking another device requires `admin:pair` scope",
        ));
    }
    let now_ms = pi_core::time::unix_timestamp_ms();
    let auth_service = state.auth.clone();
    let device_id_for_revoke = device_id.clone();
    let revoked = run_blocking_api("device revoke", move || {
        auth_service.revoke_device(&device_id_for_revoke, now_ms)
    })
    .await?;
    let disconnected = if revoked {
        state.active_ws.revoke_device(&device_id)
    } else {
        0
    };
    Ok(Json(json!({
        "deviceId": device_id,
        "revoked": revoked,
        "disconnectedSockets": disconnected,
    })))
}

async fn projects_list_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<ProjectsResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::HostRead)).await?;
    let projects = discover_projects(&state.interactive, &state.allowed_roots).await;
    Ok(Json(ProjectsResponse { projects }))
}

async fn sessions_list_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<SessionsResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionRead)).await?;
    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut sessions = state
        .interactive
        .list_unified_sessions_confined(now_ms, &state.allowed_roots)
        .await
        .map_err(daemon_err_to_api)?;
    if !state.allowed_roots.is_empty() {
        let allowed_roots = state.allowed_roots.clone();
        let agent_dir = state.interactive.base_config().agent_dir.clone();
        let prefiltered = tokio::task::spawn_blocking(move || {
            let canonical_allowed = canonicalize_allowed_roots(&allowed_roots);
            let mut candidates = Vec::with_capacity(sessions.len());
            for summary in sessions {
                let cwd_allowed = fs::canonicalize(&summary.cwd).is_ok_and(|canonical_cwd| {
                    is_canonical_path_allowed(&canonical_cwd, &allowed_roots, &canonical_allowed)
                });
                if !cwd_allowed {
                    continue;
                }
                if let Some(preset) = summary
                    .workspace_preset
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    && workspace_api::validate_workspace_preset_allowed(
                        &agent_dir,
                        preset,
                        &allowed_roots,
                        &canonical_allowed,
                    )
                    .is_err()
                {
                    continue;
                }
                candidates.push(summary);
            }
            candidates
        })
        .await
        .map_err(|join_err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                format!("sessions filter task failed: {join_err}"),
            )
        })?;
        let mut allowed_sessions = Vec::with_capacity(prefiltered.len());
        for summary in prefiltered {
            if state
                .interactive
                .ensure_session_allowed(&summary.session_id, &state.allowed_roots, false)
                .await
                .is_err()
            {
                continue;
            }
            allowed_sessions.push(summary);
        }
        sessions = allowed_sessions;
    }
    Ok(Json(SessionsResponse { sessions }))
}

async fn sessions_create_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
    Json(mut req): Json<CreateInteractiveSessionRequest>,
) -> ApiResult<Json<OpenSessionResponse>> {
    let auth = require_bearer(&headers, &state, Some(RemoteScope::SessionWrite)).await?;
    if req
        .permission_mode
        .is_some_and(|mode| mode != OwnerPermissionMode::Default)
        && !auth.has_scope(RemoteScope::PermissionMode)
    {
        return Err(api_error(
            StatusCode::FORBIDDEN,
            "forbidden",
            "non-default permissionMode requires scope `permission:mode`",
        ));
    }

    if !state.allowed_roots.is_empty() {
        let allowed_roots = state.allowed_roots.clone();
        let agent_dir = state.interactive.base_config().agent_dir.clone();
        let req_cwd = req.cwd.clone();
        let req_extras = req.additional_directories.clone();
        let req_preset = req.workspace_preset.clone();
        let (canonical_cwd, canonical_extras) = tokio::task::spawn_blocking(move || {
            let canonical_allowed = canonicalize_allowed_roots(&allowed_roots);
            let canonical_cwd = fs::canonicalize(&req_cwd).map_err(|err| {
                api_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_cwd",
                    format!("project directory unavailable: {err}"),
                )
            })?;
            if !canonical_cwd.is_dir() {
                return Err(api_error(
                    StatusCode::BAD_REQUEST,
                    "invalid_cwd",
                    "requested cwd is not a directory",
                ));
            }
            if !is_canonical_path_allowed(&canonical_cwd, &allowed_roots, &canonical_allowed) {
                return Err(api_error(
                    StatusCode::FORBIDDEN,
                    "root_not_allowed",
                    "requested cwd is outside the host's configured allowed_roots",
                ));
            }

            let mut canonical_extras = Vec::with_capacity(req_extras.len());
            for extra_dir in &req_extras {
                let abs_extra = if extra_dir.is_absolute() {
                    extra_dir.clone()
                } else {
                    canonical_cwd.join(extra_dir)
                };
                let prospective =
                    resolve_prospective_target_canonical(&abs_extra).map_err(daemon_err_to_api)?;
                if !is_canonical_path_allowed(&prospective, &allowed_roots, &canonical_allowed) {
                    return Err(api_error(
                        StatusCode::FORBIDDEN,
                        "root_not_allowed",
                        "additional_directories entry is outside the host's configured allowed_roots",
                    ));
                }
                let canonical_extra = fs::canonicalize(&abs_extra).map_err(|err| {
                    api_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_additional_directory",
                        format!("additional directory unavailable: {err}"),
                    )
                })?;
                if !canonical_extra.is_dir() {
                    return Err(api_error(
                        StatusCode::BAD_REQUEST,
                        "invalid_additional_directory",
                        "additional directory is not a directory",
                    ));
                }
                if !is_canonical_path_allowed(&canonical_extra, &allowed_roots, &canonical_allowed)
                {
                    return Err(api_error(
                        StatusCode::FORBIDDEN,
                        "root_not_allowed",
                        "additional_directories entry is outside the host's configured allowed_roots",
                    ));
                }
                canonical_extras.push(canonical_extra);
            }

            if let Some(ref preset_name) = req_preset {
                validate_workspace_preset_allowed(
                    &agent_dir,
                    preset_name,
                    &allowed_roots,
                    &canonical_allowed,
                )
                .map_err(|err| match err {
                    DaemonError::PermissionDenied(msg) => {
                        api_error(StatusCode::FORBIDDEN, "root_not_allowed", msg)
                    }
                    other => daemon_err_to_api(other),
                })?;
            }

            Ok((canonical_cwd, canonical_extras))
        })
        .await
        .map_err(|join_err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                format!("session confinement task failed: {join_err}"),
            )
        })??;

        // Pin validated canonical paths so symlink swaps cannot redirect `create_session`.
        req.cwd = canonical_cwd;
        req.additional_directories = canonical_extras;
    }
    let entry = state
        .interactive
        .create_session(req)
        .await
        .map_err(daemon_err_to_api)?;
    let (epoch, seq, snapshot) = entry
        .snapshot()
        .await
        .map_err(|err| daemon_err_to_api(crate::interactive::mux_err_to_daemon(err)))?;
    Ok(Json(OpenSessionResponse {
        session_id: entry.session_id().to_owned(),
        epoch,
        seq,
        snapshot,
    }))
}

async fn session_delete_handler(
    headers: HeaderMap,
    AxumPath(session_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<DeleteSessionResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionWrite)).await?;
    state
        .interactive
        .ensure_session_allowed(&session_id, &state.allowed_roots, true)
        .await
        .map_err(daemon_err_to_api)?;
    let deleted = state
        .interactive
        .delete_session(&session_id)
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(DeleteSessionResponse {
        session_id,
        deleted,
    }))
}

async fn session_takeover_handler(
    headers: HeaderMap,
    AxumPath(session_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<OpenSessionResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionWrite)).await?;
    let entry = state
        .interactive
        .takeover_background_session_confined(&session_id, &state.allowed_roots)
        .await
        .map_err(daemon_err_to_api)?;
    let (epoch, seq, snapshot) = entry
        .snapshot()
        .await
        .map_err(|err| daemon_err_to_api(crate::interactive::mux_err_to_daemon(err)))?;
    Ok(Json(OpenSessionResponse {
        session_id: entry.session_id().to_owned(),
        epoch,
        seq,
        snapshot,
    }))
}

async fn session_promote_handler(
    headers: HeaderMap,
    AxumPath(session_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<PromoteSessionResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionWrite)).await?;
    state
        .interactive
        .ensure_session_allowed(&session_id, &state.allowed_roots, false)
        .await
        .map_err(daemon_err_to_api)?;
    let promoted = state
        .interactive
        .promote_sidecar_session(&session_id)
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(PromoteSessionResponse {
        session_id: promoted.session_id,
        session_kind: promoted.session_kind,
        jsonl_path: promoted.jsonl_path,
    }))
}

async fn git_status_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<crate::remote::protocol::GitStatusResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let status = git_status(&workspace_id, &root)
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(status))
}

async fn git_diff_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    Query(query): Query<GitDiffQuery>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<crate::remote::protocol::GitDiffResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let scope = query.scope.as_deref().unwrap_or("uncommitted");
    let diff = git_diff(
        &workspace_id,
        &root,
        scope,
        query.file.as_deref(),
        query.base.as_deref(),
        query.max_bytes,
    )
    .await
    .map_err(daemon_err_to_api)?;
    Ok(Json(diff))
}

async fn git_branches_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<GitBranchesResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let resp = git_branches(&workspace_id, &root)
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(resp))
}

async fn git_branch_changes_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    Query(query): Query<GitBranchChangesQuery>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<GitBranchChangesResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let resp = git_branch_changes(&workspace_id, &root, query.base.as_deref())
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(resp))
}

async fn git_hunk_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
    Json(req): Json<GitHunkRequest>,
) -> ApiResult<Json<Value>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitWrite)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    git_apply_hunk(&root, &req.action, &req.patch)
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(json!({ "ok": true })))
}

async fn git_commit_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
    Json(req): Json<GitCommitRequest>,
) -> ApiResult<Json<crate::remote::protocol::GitCommitResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitWrite)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let res = git_commit(&root, &req.message, req.stage_all)
        .await
        .map_err(daemon_err_to_api)?;
    Ok(Json(res))
}

async fn git_worktrees_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<GitWorktreesResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::GitRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let worktrees = git_worktrees(&root).await.map_err(daemon_err_to_api)?;
    Ok(Json(GitWorktreesResponse { worktrees }))
}

async fn files_tree_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    Query(query): Query<FileTreeQuery>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<crate::remote::protocol::FileTreeResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::FilesRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let rel_path = query.path;
    let max_depth = query.max_depth.unwrap_or(2);
    let max_entries = query.max_entries.unwrap_or(500);
    let tree = run_blocking_api("files tree", move || {
        list_file_tree(
            &workspace_id,
            &root,
            rel_path.as_deref(),
            max_depth,
            max_entries,
        )
    })
    .await?;
    Ok(Json(tree))
}

async fn files_content_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    Query(query): Query<FileContentQuery>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<crate::remote::protocol::FileContentResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::FilesRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let content = read_file_content(
        &workspace_id,
        &root,
        &query.path,
        query.start_line,
        query.end_line,
        query.max_bytes,
    )
    .await
    .map_err(daemon_err_to_api)?;
    Ok(Json(content))
}

async fn files_search_handler(
    headers: HeaderMap,
    AxumPath(workspace_id): AxumPath<String>,
    Query(query): Query<FileSearchQuery>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<FileSearchResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::FilesRead)).await?;
    let root =
        resolve_allowed_workspace_root(&state.interactive, &state.allowed_roots, &workspace_id)
            .await
            .map_err(daemon_err_to_api)?;
    let q_for_search = query.q.clone();
    let limit = query.limit.unwrap_or(50);
    let matches = run_blocking_api("files search", move || {
        search_files(&root, &q_for_search, limit)
    })
    .await?;
    Ok(Json(FileSearchResponse {
        workspace_id,
        query: query.q,
        matches,
    }))
}

async fn blob_upload_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
    Json(req): Json<BlobUploadJsonRequest>,
) -> ApiResult<Json<crate::remote::protocol::BlobUploadResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionWrite)).await?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(req.data_base64.trim())
        .map_err(|err| api_error(StatusCode::BAD_REQUEST, "invalid_base64", err.to_string()))?;
    let blobs_dir = state.blobs_dir.clone();
    let mime_type = req.mime_type;
    let uploaded = tokio::task::spawn_blocking(move || save_blob(&blobs_dir, &bytes, &mime_type))
        .await
        .map_err(|join_err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                format!("blob save task failed: {join_err}"),
            )
        })?
        .map_err(daemon_err_to_api)?;
    Ok(Json(uploaded))
}

async fn blob_download_handler(
    headers: HeaderMap,
    AxumPath(blob_id): AxumPath<String>,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Response> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionRead)).await?;
    let blobs_dir = state.blobs_dir.clone();
    let (mime, bytes) =
        run_blocking_api("blob load", move || load_blob(&blobs_dir, &blob_id)).await?;
    let response = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, mime)
        .body(Body::from(bytes))
        .map_err(|err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "response_build_failed",
                err.to_string(),
            )
        })?;
    Ok(response)
}

async fn approvals_list_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<ApprovalsListResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::SessionRead)).await?;
    let now_ms = pi_core::time::unix_timestamp_ms();
    let mut approvals = Vec::new();

    // 1. Background Always-On daemon pending approvals.
    if let Some(runner) = state.interactive.daemon_runner().cloned() {
        let bg_list = tokio::task::spawn_blocking(move || {
            runner.approvals().list_pending_approvals(None, now_ms)
        })
        .await
        .ok()
        .and_then(Result::ok);
        if let Some(bg_list) = bg_list {
            for item in bg_list {
                if !state.allowed_roots.is_empty()
                    && state
                        .interactive
                        .ensure_session_allowed(&item.session_id, &state.allowed_roots, false)
                        .await
                        .is_err()
                {
                    continue;
                }
                approvals.push(UnifiedApprovalItem {
                    id: item.approval_id.clone(),
                    session_id: item.session_id.clone(),
                    profile: SessionProfile::Background,
                    kind: "daemon_approval".to_owned(),
                    payload: serde_json::to_value(item).unwrap_or(Value::Null),
                });
            }
        }
    }

    // 2. Live interactive sessions' pending permission & extension UI prompts.
    let sessions = state
        .interactive
        .list_unified_sessions(now_ms)
        .await
        .map_err(daemon_err_to_api)?;
    for summary in sessions {
        if summary.profile != SessionProfile::Interactive || !summary.in_memory {
            continue;
        }
        if !state.allowed_roots.is_empty()
            && state
                .interactive
                .ensure_session_allowed(&summary.session_id, &state.allowed_roots, false)
                .await
                .is_err()
        {
            continue;
        }
        if let Some(entry) = state
            .interactive
            .get_live_session(&summary.session_id)
            .await
        {
            let pending = entry.ui_bridge().pending_requests_snapshot();
            for perm in pending.permissions {
                let id = perm["id"].as_str().unwrap_or_default().to_owned();
                approvals.push(UnifiedApprovalItem {
                    id,
                    session_id: summary.session_id.clone(),
                    profile: SessionProfile::Interactive,
                    kind: "permission_request".to_owned(),
                    payload: perm,
                });
            }
            for dialog in pending.extension_ui {
                let id = dialog["id"].as_str().unwrap_or_default().to_owned();
                approvals.push(UnifiedApprovalItem {
                    id,
                    session_id: summary.session_id.clone(),
                    profile: SessionProfile::Interactive,
                    kind: "extension_ui_request".to_owned(),
                    payload: dialog,
                });
            }
        }
    }

    Ok(Json(ApprovalsListResponse { approvals }))
}

async fn models_list_handler(
    headers: HeaderMap,
    State(state): State<Arc<RemoteGatewayState>>,
) -> ApiResult<Json<ModelsResponse>> {
    let _auth = require_bearer(&headers, &state, Some(RemoteScope::HostRead)).await?;
    let base_cfg = state.interactive.base_config().clone();
    let snapshot = tokio::task::spawn_blocking(move || load_offline_model_catalog(&base_cfg))
        .await
        .map_err(|join_err| {
            api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                format!("model catalog load task failed: {join_err}"),
            )
        })?;
    let models = json!(
        snapshot
            .entries
            .into_iter()
            .map(|e| json!({
                "provider": e.provider,
                "id": e.id,
                "name": e.name,
                "reasoning": e.reasoning,
            }))
            .collect::<Vec<_>>()
    );
    Ok(Json(ModelsResponse { models }))
}

// ---------------------------------------------------------------------------
// Optional Native Rustls Listener
// ---------------------------------------------------------------------------

struct RustlsTcpListener {
    local_addr: SocketAddr,
    ready_rx: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl RustlsTcpListener {
    fn new(listener: TcpListener, acceptor: TlsAcceptor, local_addr: SocketAddr) -> Self {
        let (ready_tx, ready_rx) = mpsc::channel(MAX_CONCURRENT_TLS_HANDSHAKES);
        let handshake_permits = Arc::new(Semaphore::new(MAX_CONCURRENT_TLS_HANDSHAKES));
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok(permit) = Arc::clone(&handshake_permits).acquire_owned().await else {
                    break;
                };
                let (tcp_stream, addr) = match listener.accept().await {
                    Ok(pair) => pair,
                    Err(_) => {
                        drop(permit);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let _ = tcp_stream.set_nodelay(true);
                let acceptor = acceptor.clone();
                let ready_tx = ready_tx.clone();
                // Perform bounded concurrent TLS handshakes so slow/stalled clients
                // cannot exhaust file descriptors or spawn unbounded tasks.
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Ok(Ok(tls_stream)) =
                        tokio::time::timeout(Duration::from_secs(10), acceptor.accept(tcp_stream))
                            .await
                    {
                        let _ = ready_tx.send((tls_stream, addr)).await;
                    }
                });
            }
        });
        Self {
            local_addr,
            ready_rx,
            accept_task,
        }
    }
}

impl Drop for RustlsTcpListener {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

impl axum::serve::Listener for RustlsTcpListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.ready_rx.recv().await {
            Some(pair) => pair,
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

#[derive(Debug, Clone, Copy)]
struct PeerSocketAddr(SocketAddr);

impl Connected<IncomingStream<'_, RustlsTcpListener>> for PeerSocketAddr {
    fn connect_info(target: IncomingStream<'_, RustlsTcpListener>) -> Self {
        Self(*target.remote_addr())
    }
}

impl Connected<IncomingStream<'_, TcpListener>> for PeerSocketAddr {
    fn connect_info(target: IncomingStream<'_, TcpListener>) -> Self {
        Self(*target.remote_addr())
    }
}

fn load_tls_acceptor(cfg: &RemoteTlsConfig) -> Result<(TlsAcceptor, String), DaemonError> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(&cfg.cert_pem_path)
        .map_err(|err| {
            DaemonError::InvalidInput(format!(
                "failed reading TLS cert {}: {err}",
                cfg.cert_pem_path.display()
            ))
        })?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|err| DaemonError::InvalidInput(format!("invalid TLS cert PEM: {err}")))?;
    let leaf = certs.first().ok_or_else(|| {
        DaemonError::InvalidInput("TLS certificate file contained no certificates".to_owned())
    })?;
    let fp = tls_auto::extract_spki_sha256_fingerprint(leaf.as_ref())?;

    let key = PrivateKeyDer::from_pem_file(&cfg.key_pem_path).map_err(|err| {
        DaemonError::InvalidInput(format!(
            "failed reading TLS private key {}: {err}",
            cfg.key_pem_path.display()
        ))
    })?;

    #[allow(deprecated)]
    let crypto_provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_config = rustls::ServerConfig::builder_with_provider(crypto_provider)
        .with_safe_default_protocol_versions()
        .map_err(|err| DaemonError::InvalidInput(format!("TLS protocol setup failed: {err}")))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|err| DaemonError::InvalidInput(format!("TLS cert/key mismatch: {err}")))?;

    Ok((TlsAcceptor::from(Arc::new(server_config)), fp))
}
