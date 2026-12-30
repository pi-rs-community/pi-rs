#![forbid(unsafe_code)]
#![warn(unreachable_pub)]

//! Always-On Daemon domain (`pi-daemon`), unifying [`pi_daemon_store`] with the
//! [`pi_coding`] host runner, event-driven zero-wake [`DaemonRuntime`], unified
//! `pi-rpc` v2 [`SessionPool`], and hardened HTTPS/WSS [`RemoteGateway`].

pub mod cli_host;
pub mod host;
pub mod interactive;
pub mod mux;
pub mod remote;
pub mod runtime;
pub mod session_pool;

pub use host::{
    ActiveDaemonSessionInfo, CodingDaemonSessionRunner, CodingTimerSource,
    DEFAULT_DAEMON_SESSION_IDLE_TTL, DaemonClaimOutcome, DaemonSessionRunner, DreamRunRequest,
    ManagedWorktree, ManagedWorktreeService, WORKSPACE_ENTER_TOOL_NAME, WikiDreamActionResult,
    WikiDreamStatusSnapshot, WorkspaceEnterMode, WorkspaceEnterTool, apply_staging_run_in_store,
    auto_classifier_config_from_settings, build_wiki_status_snapshot, discard_staging_run_in_store,
    permission_config_from_settings, rollback_wiki_in_store,
};
pub use interactive::{
    CreateInteractiveSessionRequest, DEFAULT_INTERACTIVE_IDLE_TTL, ForkOrCloneResult,
    InteractiveSessionEntry, InteractiveSessionManager, InteractiveSessionSearchHit,
    InteractiveSessionSearchRequest, InteractiveSessionSearchResponse,
    InteractiveSessionSearchSessionHits, InteractiveSessionSnapshot, MAX_RING_BYTES,
    MAX_RING_EVENTS, PromoteSessionResult, SequencedRpcEvent, SessionBroadcastHub, SessionHubEvent,
    SessionKind, SessionProfile, SubscribePlan, SubscriberGuard, UnifiedSessionSummary,
};
pub use pi_daemon_store::*;
pub use remote::{
    BonjourAdvertisement, PairRedeemRateLimiter, REMOTE_PROTOCOL_VERSION, RemoteGateway,
    RemoteGatewayConfig, RemoteGatewayHandle, RemoteGatewayState, RemoteTlsConfig,
    ensure_self_signed_tls, generate_self_signed_p256_pem,
};
pub use runtime::{
    BoundDaemonRuntime, DaemonControlContext, DaemonReloadController, DaemonRuntime,
    DaemonRuntimeConfig, DaemonSessionHost, HostClaimOutcome, LiveEventSink, SpawnedDaemonRuntime,
    StagedDaemonReload,
    ipc::{
        DaemonDreamActionReport, DaemonDreamReport, DaemonDreamStatusReport, DaemonHandoffReport,
        DaemonIpcClient, DaemonPairReport, DaemonReloadReport, DaemonSessionEventStream,
        DaemonSessionSummary, DaemonStatusReport, DaemonSteerReport, DaemonWikiRevisionSummary,
        DaemonWorktreeInfo, SessionLeaseRelease, UnifiedSessionSnapshotV2,
    },
    supervisor::{
        DEFAULT_HEALTHY_RESET_WINDOW, EXIT_ALREADY_RUNNING, EXIT_FATAL_STORAGE, EXIT_INSECURE_PATH,
        EXIT_INVALID_INPUT, SupervisorOptions, WorkerExit, exit_code_for_daemon_error,
        run_supervisor, run_supervisor_with_options,
    },
    webhook_channel::{
        LOCAL_WEBHOOK_CHANNEL_ID, LocalWebhookChannelPlugin, LocalWebhookOptions,
        WebhookInboundRequest,
    },
};
pub use session_pool::SessionPool;
