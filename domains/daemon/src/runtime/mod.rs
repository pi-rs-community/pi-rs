//! Always-On daemon runtime coordinator, Unix IPC server/client, supervisor, and loopback webhook channel.

pub mod ipc;
mod progress_bridge;
pub mod supervisor;
#[cfg(test)]
mod tests;
pub mod webhook_channel;

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use notify::{RecursiveMode, Watcher};
use pi_channel_sdk::{
    ChannelLogLevel, ChannelLogSink, ChannelPluginDriver, ChannelPluginFactory,
    ChannelRuntimeContext, ControlAction, ControlReply, ControlToast, ControlToastLevel,
    InboundEnvelope, InboundKind, InboxAdmitError, InboxReceipt, InboxSink, OutboundLevel,
    ReplyPolicy, ThreadKey,
};
use pi_daemon_store::{
    AdmitOutcome, ApprovalService, DEFAULT_RETENTION_MS, DaemonError, DaemonLogWriter, DaemonStore,
    DreamOutcomeStatus, DreamingState, DurableInbox, DurableOutbox, GlobalTimerTicker, InboxClaim,
    InboxQueueCounts, MidRunPromptMode, OutboxDispatcher, OutboxEnqueueRequest, OutboxStatusCounts,
    OutboxTarget, OwnerPrecheckOutcome, PairingService, PermissionConfig, PrivateDaemonDir,
    RemoteAuthService, RemoteGatewayRuntimeInfo, RulePersister, SignalConfig, SignalDispatch,
    SignalExecutionPolicy, SignalOutputTarget, SignalRouter, TimerRunOutcome,
    inbox::pairing::require_non_empty,
};
use pi_js_plugin::JsPluginHost;
use pi_plugin::{AbortHandle, AbortSignal, PrepareContext};
use pi_rpc::schema::RpcEventFrame;
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use tokio::net::UnixListener;
use tokio::sync::{Notify, broadcast, mpsc};
use tokio::task::JoinSet;
use uuid::Uuid;

#[cfg(unix)]
use self::ipc::server::handle_ipc_connection;
use self::ipc::{
    DaemonDreamActionReport, DaemonDreamReport, DaemonDreamStatusReport, DaemonHandoffReport,
    DaemonSessionSummary, DaemonWikiRevisionSummary, DaemonWorktreeInfo, SessionLeaseRelease,
    UnifiedSessionSnapshotV2,
};
use self::progress_bridge::{AbortOnDrop, run_live_progress_bridge};
use self::webhook_channel::LocalWebhookChannelPlugin;
use crate::remote::workspace_api::prune_expired_blobs;
use crate::remote::ws::ActiveWsRegistry;
use crate::session_pool::SessionPool;

const CONTROL_ACTION_TIMEOUT: Duration = Duration::from_millis(2_500);
const CONTROL_DEDUPE_TTL_MS: i64 = 60_000;
const CONTROL_DEDUPE_MAX_ENTRIES: usize = 512;
const CONTROL_TIMEOUT_TOAST_MESSAGE: &str = "控制指令处理超时，请稍后重试";
const DEFAULT_GC_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);
const REMOTE_BLOB_TTL: Duration = Duration::from_secs(24 * 60 * 60);

/// Callback invoked whenever a running session emits a unified `pi-rpc` v2 [`RpcEventFrame`].
pub type LiveEventSink = Arc<dyn Fn(Arc<RpcEventFrame>) + Send + Sync>;

/// Staged reload artifacts returned by [`DaemonReloadController::stage_reload`].
#[derive(Default)]
pub struct StagedDaemonReload {
    pub channel_factories: Option<Vec<ChannelPluginFactory>>,
    pub signal_config: Option<SignalConfig>,
}

/// Unified transactional reload controller replacing the legacy loose reload closures.
pub trait DaemonReloadController: Send + Sync {
    fn stage_reload(&self, prepare: &PrepareContext) -> Result<StagedDaemonReload, String>;
    fn commit_reload(&self) {}
}

/// Live daemon runtime snapshot supplied to [`DaemonSessionHost::handle_control_action`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DaemonControlContext {
    pub started_at_ms: i64,
    pub channel_generation: u64,
    pub active_channels: Vec<String>,
    pub default_owner_route: Option<ThreadKey>,
    pub inbox_counts: InboxQueueCounts,
    pub outbox_counts: OutboxStatusCounts,
}

/// Execution summary returned by [`DaemonSessionHost::execute_claim`].
#[derive(Debug, Clone)]
pub struct HostClaimOutcome {
    pub claim_id: String,
    pub thread: ThreadKey,
    pub session_id: String,
    pub session_jsonl_path: Option<PathBuf>,
    pub active_cwd: PathBuf,
    pub active_workspace: Option<String>,
    pub deferred_for_approval: bool,
    pub diagnostics: Vec<String>,
}

/// Domain-neutral host port connecting [`DaemonEngine`] to domain session execution
/// (such as `pi_coding::CodingDaemonSessionRunner`) without violating the inward dependency DAG.
#[async_trait]
pub trait DaemonSessionHost: Send + Sync {
    fn set_live_event_sink(&self, _sink: Option<LiveEventSink>) {}

    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError>;

    async fn evict_idle_sessions(&self) -> usize;

    fn active_in_memory_session_count(&self) -> usize;

    fn thread_for_session(&self, session_id: &str) -> Option<ThreadKey>;

    async fn list_sessions(&self, now_ms: i64) -> Result<Vec<DaemonSessionSummary>, DaemonError>;

    async fn session_snapshot_v2(
        &self,
        target: &str,
        now_ms: i64,
    ) -> Result<UnifiedSessionSnapshotV2, DaemonError>;

    async fn steer_or_resolve_idle_session(
        &self,
        target: &str,
        text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError>;

    /// Effective policy controlling how Owner prompts arriving while a thread is busy are handled.
    fn mid_run_prompt_mode(&self) -> MidRunPromptMode {
        MidRunPromptMode::Batch
    }

    /// Optional idle-thread prompt coalescing debounce window in milliseconds (`0` disables wait).
    fn prompt_debounce_ms(&self) -> u64 {
        0
    }

    /// Attempts to inject an authorized Owner prompt or `/steer` directly into an active in-flight
    /// run on `thread`. Returns `Ok(true)` only when delivered into a live non-idle session;
    /// `Ok(false)` instructs [`NotifyingInboxSink`] to enqueue into [`DurableInbox`] normally.
    async fn try_steer_active_thread(
        &self,
        _thread: &ThreadKey,
        _envelope: &InboundEnvelope,
    ) -> Result<bool, DaemonError> {
        Ok(false)
    }

    async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError>;

    async fn release_session_lease(&self, target: &str)
    -> Result<SessionLeaseRelease, DaemonError>;

    async fn handoff_session(
        &self,
        thread: &ThreadKey,
        session_id_or_path: &str,
    ) -> Result<DaemonHandoffReport, DaemonError>;

    fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError>;

    fn prune_worktrees(&self, max_idle_ms: i64) -> Result<Vec<DaemonWorktreeInfo>, DaemonError>;

    async fn reload_host(&self) -> Result<Vec<String>, DaemonError> {
        Ok(Vec::new())
    }

    async fn handle_control_action(
        &self,
        _thread: &ThreadKey,
        _action: ControlAction,
        _ctx: &DaemonControlContext,
        _now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        Ok(ControlReply {
            toast: Some(ControlToast {
                level: ControlToastLevel::Info,
                message: "Control action is not supported by this host".to_owned(),
            }),
            updated_panel: None,
            fallback_markdown: Some("Control action is not supported by this host.".to_owned()),
        })
    }

    async fn run_dream(
        &self,
        _force: bool,
        _now_ms: i64,
    ) -> Result<DaemonDreamReport, DaemonError> {
        Ok(DaemonDreamReport {
            status: DreamOutcomeStatus::SkippedNoActivity,
            session_id: None,
            reviewed_sessions: 0,
            pruned_checkpoints: 0,
            summary: None,
            state: DreamingState::default(),
            run_id: None,
            published_revision: None,
            diff_preview: None,
            added_pages: Vec::new(),
            modified_pages: Vec::new(),
            removed_pages: Vec::new(),
        })
    }

    async fn run_dream_with_options(
        &self,
        force: bool,
        _focus: Option<String>,
        _dry_run: bool,
        now_ms: i64,
    ) -> Result<DaemonDreamReport, DaemonError> {
        self.run_dream(force, now_ms).await
    }

    fn dream_status(&self) -> Result<DaemonDreamStatusReport, DaemonError> {
        Ok(DaemonDreamStatusReport {
            current_revision: None,
            page_count: 0,
            pending_inbox_notes: 0,
            pending_review_run_id: None,
            pending_review_summary: None,
            unanalyzed_sessions: 0,
            analyzed_pending_reduce_sessions: 0,
            publish_mode: "auto".to_owned(),
            dreaming: self.dreaming_state()?.unwrap_or_default(),
        })
    }

    async fn dream_apply(
        &self,
        _run_id: &str,
        _now_ms: i64,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        Err(DaemonError::InvalidInput(
            "dream_apply is not supported by this daemon host".to_owned(),
        ))
    }

    async fn dream_discard(
        &self,
        _run_id: &str,
        _now_ms: i64,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        Err(DaemonError::InvalidInput(
            "dream_discard is not supported by this daemon host".to_owned(),
        ))
    }

    fn dream_history(&self) -> Result<Vec<DaemonWikiRevisionSummary>, DaemonError> {
        Ok(Vec::new())
    }

    async fn dream_rollback(
        &self,
        _target_revision: Option<u64>,
        _now_ms: i64,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        Err(DaemonError::InvalidInput(
            "dream_rollback is not supported by this daemon host".to_owned(),
        ))
    }

    fn dreaming_state(&self) -> Result<Option<DreamingState>, DaemonError> {
        Ok(None)
    }

    fn should_run_idle_dream(
        &self,
        _now_ms: i64,
        _active_runs: usize,
        _last_ordinary_activity_ms: i64,
    ) -> Result<bool, DaemonError> {
        Ok(false)
    }

    /// Optional exact next epoch millisecond when an idle Dreaming pass becomes eligible,
    /// allowing the zero-wake scheduler to sleep via `sleep_until` instead of polling.
    fn next_idle_dream_at_ms(
        &self,
        _now_ms: i64,
        _last_ordinary_activity_ms: i64,
    ) -> Result<Option<i64>, DaemonError> {
        Ok(None)
    }

    async fn poll_idle_dream(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<Option<DaemonDreamReport>, DaemonError> {
        if self.should_run_idle_dream(now_ms, active_runs, last_ordinary_activity_ms)? {
            self.run_dream(false, now_ms).await.map(Some)
        } else {
            Ok(None)
        }
    }

    async fn shutdown(&self) -> Result<(), DaemonError>;
}

/// Configuration and owned/shared service handles for [`DaemonRuntime`].
#[derive(Clone)]
pub struct DaemonRuntimeConfig {
    pub max_concurrent_runs: usize,
    pub idle_check_interval: Duration,
    pub progress_throttle_interval: Duration,
    pub channel_drain_timeout: Duration,
    pub gc_interval: Duration,
    pub retention_ms: i64,
    pub prepare_context: PrepareContext,
    pub reload_controller: Option<Arc<dyn DaemonReloadController>>,
    pub webhook_channel: Option<Arc<LocalWebhookChannelPlugin>>,
    pub webhook_channels: Option<Arc<Mutex<Vec<Weak<LocalWebhookChannelPlugin>>>>>,
    pub remote_gateway_info: Option<RemoteGatewayRuntimeInfo>,
    pub active_ws: Option<Arc<ActiveWsRegistry>>,
    pub interactive_sessions: Option<Arc<crate::interactive::InteractiveSessionManager>>,
    pub remote_auth: Option<RemoteAuthService>,
    pub permission_config: Option<Arc<RwLock<PermissionConfig>>>,
    pub rule_persister: Option<RulePersister>,
    pub signal_router: Option<Arc<SignalRouter>>,
    pub session_pool: Option<Arc<SessionPool>>,
    pub js_host: Option<Arc<dyn JsPluginHost>>,
    pub mcp_oauth_host: Option<Arc<dyn pi_mcp::McpOAuthHost>>,
    pub log_writer: Option<Arc<DaemonLogWriter>>,
    pub blobs_dir: Option<PathBuf>,
}

impl std::fmt::Debug for DaemonRuntimeConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DaemonRuntimeConfig")
            .field("max_concurrent_runs", &self.max_concurrent_runs)
            .field("idle_check_interval", &self.idle_check_interval)
            .field(
                "progress_throttle_interval",
                &self.progress_throttle_interval,
            )
            .field("channel_drain_timeout", &self.channel_drain_timeout)
            .field("gc_interval", &self.gc_interval)
            .field("has_signal_router", &self.signal_router.is_some())
            .field("has_session_pool", &self.session_pool.is_some())
            .field("has_log_writer", &self.log_writer.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for DaemonRuntimeConfig {
    fn default() -> Self {
        Self {
            max_concurrent_runs: 4,
            idle_check_interval: Duration::from_secs(30),
            progress_throttle_interval: Duration::from_millis(300),
            channel_drain_timeout: Duration::from_secs(5),
            gc_interval: DEFAULT_GC_INTERVAL,
            retention_ms: DEFAULT_RETENTION_MS,
            prepare_context: PrepareContext::default(),
            reload_controller: None,
            webhook_channel: None,
            webhook_channels: None,
            remote_gateway_info: None,
            active_ws: None,
            interactive_sessions: None,
            remote_auth: None,
            permission_config: None,
            rule_persister: None,
            signal_router: None,
            session_pool: None,
            js_host: None,
            mcp_oauth_host: None,
            log_writer: None,
            blobs_dir: None,
        }
    }
}

#[derive(Debug, Default)]
struct ControlDedupeCache {
    entries: HashMap<(String, String), (String, i64)>,
    order: VecDeque<(String, String)>,
}

impl ControlDedupeCache {
    fn prune_expired(&mut self, now_ms: i64) {
        self.entries
            .retain(|_, (_, expires_at)| *expires_at > now_ms);
        self.order.retain(|key| self.entries.contains_key(key));
    }

    fn lookup_or_reserve(
        &mut self,
        channel_id: &str,
        dedupe_key: &str,
        new_receipt_id: &str,
        now_ms: i64,
    ) -> Option<String> {
        self.prune_expired(now_ms);
        let key = (channel_id.to_owned(), dedupe_key.to_owned());
        if let Some((existing_receipt_id, _)) = self.entries.get(&key) {
            return Some(existing_receipt_id.clone());
        }
        while self.entries.len() >= CONTROL_DEDUPE_MAX_ENTRIES {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            } else {
                break;
            }
        }
        let expires_at = now_ms.saturating_add(CONTROL_DEDUPE_TTL_MS);
        self.order.push_back(key.clone());
        self.entries
            .insert(key, (new_receipt_id.to_owned(), expires_at));
        None
    }

    fn remove(&mut self, channel_id: &str, dedupe_key: &str) {
        let key = (channel_id.to_owned(), dedupe_key.to_owned());
        if self.entries.remove(&key).is_some() {
            self.order.retain(|existing| existing != &key);
        }
    }
}

fn is_six_digit_digits(raw: &str) -> bool {
    raw.len() == 6 && raw.bytes().all(|b| b.is_ascii_digit())
}

pub(super) fn log_daemon_event(
    log_writer: &Option<Arc<DaemonLogWriter>>,
    level: ChannelLogLevel,
    component: &str,
    message: &str,
) {
    if let Some(writer) = log_writer {
        writer.write_entry_async(level, component, message);
    }
}

pub(super) struct NotifyingInboxSink {
    pub(super) inbox: DurableInbox,
    pub(super) outbox: DurableOutbox,
    pub(super) host: Arc<dyn DaemonSessionHost>,
    pub(super) wake_notify: Arc<Notify>,
    pub(super) started_at_ms: i64,
    pub(super) channel_driver: Arc<ChannelPluginDriver>,
    pub(super) log_writer: Option<Arc<DaemonLogWriter>>,
    pub(super) signal_router: Option<Arc<SignalRouter>>,
    control_dedupe: Mutex<ControlDedupeCache>,
    steer_dedupe: Mutex<ControlDedupeCache>,
}

impl NotifyingInboxSink {
    pub(super) fn new(
        inbox: DurableInbox,
        outbox: DurableOutbox,
        host: Arc<dyn DaemonSessionHost>,
        wake_notify: Arc<Notify>,
        started_at_ms: i64,
        channel_driver: Arc<ChannelPluginDriver>,
        log_writer: Option<Arc<DaemonLogWriter>>,
    ) -> Self {
        Self {
            inbox,
            outbox,
            host,
            wake_notify,
            started_at_ms,
            channel_driver,
            log_writer,
            signal_router: None,
            control_dedupe: Mutex::new(ControlDedupeCache::default()),
            steer_dedupe: Mutex::new(ControlDedupeCache::default()),
        }
    }

    pub(super) fn with_optional_signal_router(mut self, router: Option<Arc<SignalRouter>>) -> Self {
        self.signal_router = router;
        self
    }

    pub(super) async fn admit_with_now_ms(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<InboxReceipt, InboxAdmitError> {
        if matches!(
            envelope.kind,
            InboundKind::Control {
                action: ControlAction::Command { .. } | ControlAction::PanelAction { .. }
            }
        ) {
            return self.admit_sync_control(envelope, now_ms).await;
        }

        if matches!(envelope.kind, InboundKind::ObservedSignal { .. }) {
            return self.admit_observed_signal(envelope, now_ms);
        }

        // Fast-path live steer for explicit `/steer <text>` (`ControlAction::Steer`) and for
        // Owner `InboundKind::Prompt` when the user selected `MidRunPromptMode::Steer`.
        let (is_explicit_steer, maybe_steer_envelope) = match &envelope.kind {
            InboundKind::Control {
                action: ControlAction::Steer { text },
            } => {
                let trimmed = text.trim();
                if trimmed.is_empty() {
                    return Err(InboxAdmitError::Rejected(
                        "steer text must not be empty".to_owned(),
                    ));
                }
                let mut prompt_env = envelope.clone();
                prompt_env.kind = InboundKind::Prompt {
                    text: trimmed.to_owned(),
                    attachments: Vec::new(),
                    workspace_hint: None,
                    reply_policy: ReplyPolicy::Conversational,
                };
                (true, Some(prompt_env))
            }
            InboundKind::Prompt { text, .. }
                if self.host.mid_run_prompt_mode() == MidRunPromptMode::Steer
                    && !is_six_digit_digits(text.trim()) =>
            {
                (false, Some(envelope.clone()))
            }
            _ => (false, None),
        };

        let mut envelope = envelope;
        if let Some(mut steer_env) = maybe_steer_envelope {
            let channel_id = require_non_empty(&steer_env.thread.channel_id, "thread.channel_id")
                .map_err(|err| InboxAdmitError::Rejected(err.to_string()))?
                .to_owned();
            let conversation_id =
                require_non_empty(&steer_env.thread.conversation_id, "thread.conversation_id")
                    .map_err(|err| InboxAdmitError::Rejected(err.to_string()))?
                    .to_owned();
            let thread_id = steer_env
                .thread
                .thread_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned);
            let normalized_thread = ThreadKey {
                channel_id: channel_id.clone(),
                conversation_id,
                thread_id,
            };
            let sender_id = require_non_empty(
                &steer_env.sender.external_user_id,
                "sender.external_user_id",
            )
            .map_err(|err| InboxAdmitError::Rejected(err.to_string()))?
            .to_owned();
            let dedupe_key = steer_env
                .dedupe_key
                .as_deref()
                .map(str::trim)
                .filter(|k| !k.is_empty())
                .map(str::to_owned);

            match self.inbox.precheck_owner_and_dedupe(
                &channel_id,
                &sender_id,
                dedupe_key.as_deref(),
                now_ms,
            ) {
                Ok(OwnerPrecheckOutcome::NotOwner) => {
                    if !is_explicit_steer {
                        return self.admit_guest_bot_mention_if_eligible(envelope, now_ms);
                    }
                    return Ok(InboxReceipt::ignored());
                }
                Ok(OwnerPrecheckOutcome::Deduplicated { receipt_id }) => {
                    return Ok(InboxReceipt {
                        receipt_id,
                        deduplicated: true,
                        coalesced: false,
                        ignored: false,
                        sync_reply: None,
                    });
                }
                Ok(OwnerPrecheckOutcome::Authorized) => {
                    // Guard against concurrent duplicate webhook retries while `try_steer` awaits.
                    let in_flight_receipt = Uuid::now_v7().to_string();
                    if let Some(ref key) = dedupe_key {
                        let duplicate = self
                            .steer_dedupe
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .lookup_or_reserve(&channel_id, key, &in_flight_receipt, now_ms);
                        if let Some(existing_receipt_id) = duplicate {
                            return Ok(InboxReceipt {
                                receipt_id: existing_receipt_id,
                                deduplicated: true,
                                coalesced: false,
                                ignored: false,
                                sync_reply: None,
                            });
                        }
                    }

                    steer_env.thread = normalized_thread.clone();
                    steer_env.sender.external_user_id = sender_id;
                    steer_env.sender.is_verified_owner = true;
                    steer_env.received_at_ms.get_or_insert(now_ms);

                    let steered = match self
                        .host
                        .try_steer_active_thread(&normalized_thread, &steer_env)
                        .await
                    {
                        Ok(steered) => steered,
                        Err(err) => {
                            if let Some(ref key) = dedupe_key {
                                self.steer_dedupe
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                                    .remove(&channel_id, key);
                            }
                            log_daemon_event(
                                &self.log_writer,
                                ChannelLogLevel::Warn,
                                "daemon.steer",
                                &format!(
                                    "live steer failed on thread={normalized_thread}; falling back to durable queue: {err}"
                                ),
                            );
                            false
                        }
                    };

                    if steered {
                        let outcome = self
                            .inbox
                            .record_steered_delivery(steer_env, now_ms)
                            .map_err(|err| InboxAdmitError::Storage(err.to_string()))?;
                        log_daemon_event(
                            &self.log_writer,
                            ChannelLogLevel::Info,
                            "daemon.steer",
                            &format!(
                                "delivered live steer (explicit={is_explicit_steer}) on thread={normalized_thread}"
                            ),
                        );
                        return Ok(outcome.to_receipt());
                    }

                    // Not steered (thread idle / cold boot / handoff): release in-flight reservation
                    // and fall through to durable queue admission. For explicit `/steer`, preserve
                    // the normalized `Prompt` envelope so it runs immediately instead of being lost.
                    if let Some(ref key) = dedupe_key {
                        self.steer_dedupe
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&channel_id, key);
                    }
                    if is_explicit_steer {
                        envelope = steer_env;
                    }
                }
                Err(DaemonError::InvalidInput(msg)) => {
                    return Err(InboxAdmitError::Rejected(msg));
                }
                Err(err) => {
                    return Err(InboxAdmitError::Storage(err.to_string()));
                }
            }
        }

        let reply_to_message_id = envelope
            .external_message_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let interrupt_thread_target = matches!(
            envelope.kind,
            InboundKind::Control {
                action: ControlAction::Interrupt
            }
        )
        .then(|| {
            let trimmed_channel = envelope.thread.channel_id.trim();
            let trimmed_conversation = envelope.thread.conversation_id.trim();
            match envelope
                .thread
                .thread_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
            {
                Some(thread_id) => {
                    ThreadKey::thread(trimmed_channel, trimmed_conversation, thread_id).to_string()
                }
                None => ThreadKey::new(trimmed_channel, trimmed_conversation).to_string(),
            }
        });
        let guest_candidate = if self.signal_router.is_some() {
            prompt_to_guest_signal_envelope(&envelope)
        } else {
            None
        };
        let prompt_debounce_ms = if is_explicit_steer {
            0
        } else {
            self.host.prompt_debounce_ms()
        };
        let outcome =
            match self
                .inbox
                .admit_with_prompt_debounce(envelope, prompt_debounce_ms, now_ms)
            {
                Ok(outcome) => outcome,
                Err(DaemonError::InvalidInput(message)) => {
                    return Err(InboxAdmitError::Rejected(message));
                }
                Err(error) => return Err(InboxAdmitError::Storage(error.to_string())),
            };
        if matches!(outcome, AdmitOutcome::Dropped { .. })
            && let Some(guest_env) = guest_candidate
        {
            return self.admit_guest_bot_mention_signal(guest_env, now_ms);
        }
        if let Some(target) = interrupt_thread_target
            && matches!(outcome, AdmitOutcome::Queued { .. })
        {
            // Abort any active in-flight run on this thread immediately instead of waiting
            // behind the per-thread claim lock in `DurableInbox`.
            let _ = self.host.interrupt_session(&target).await;
        }
        if let AdmitOutcome::Paired {
            ref channel_id,
            ref owner_user_id,
            ref default_route,
            ..
        } = outcome
        {
            log_daemon_event(
                &self.log_writer,
                ChannelLogLevel::Info,
                "daemon.lifecycle",
                &format!("owner pairing confirmed for channel={channel_id}"),
            );
            let mut req = OutboxEnqueueRequest::to_thread(
                default_route.clone(),
                OutboundLevel::DirectReply,
                format!(
                    "Owner pairing confirmed for channel `{channel_id}` (owner `{owner_user_id}`).\n\n\
                     Available shortcuts:\n\
                     - `/panel` — open the interactive daemon control panel\n\
                     - `/help` — list all daemon control commands\n\
                     - `/stop` — interrupt the active run in this thread\n\
                     - `/adopt <session_id>` — bind this thread to an existing Pi session"
                ),
            )
            .with_title("Owner Pairing Confirmed");
            if let Some(msg_id) = reply_to_message_id {
                req = req.with_reply_to_message_id(msg_id);
            }
            let _ = self.outbox.enqueue(req, now_ms);
        }
        let receipt = outcome.to_receipt();
        if !receipt.ignored && !receipt.deduplicated {
            self.wake_notify.notify_one();
        }
        Ok(receipt)
    }

    async fn admit_sync_control(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<InboxReceipt, InboxAdmitError> {
        let channel_id = require_non_empty(&envelope.thread.channel_id, "thread.channel_id")
            .map_err(|err| InboxAdmitError::Rejected(err.to_string()))?
            .to_owned();
        let conversation_id =
            require_non_empty(&envelope.thread.conversation_id, "thread.conversation_id")
                .map_err(|err| InboxAdmitError::Rejected(err.to_string()))?
                .to_owned();
        let thread_id = envelope
            .thread
            .thread_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let normalized_thread = ThreadKey {
            channel_id: channel_id.clone(),
            conversation_id,
            thread_id,
        };
        let sender_id =
            require_non_empty(&envelope.sender.external_user_id, "sender.external_user_id")
                .map_err(|err| InboxAdmitError::Rejected(err.to_string()))?
                .to_owned();
        let reply_to_message_id = envelope
            .external_message_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let dedupe_key = envelope
            .dedupe_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned);

        let (normalized_action, is_panel_action, audit_label) = match envelope.kind {
            InboundKind::Control {
                action: ControlAction::Command { command },
            } => {
                let trimmed = command.trim();
                if trimmed.is_empty() {
                    return Err(InboxAdmitError::Rejected(
                        "control command must not be empty".to_owned(),
                    ));
                }
                let verb = trimmed.split_whitespace().next().unwrap_or("/");
                (
                    ControlAction::Command {
                        command: trimmed.to_owned(),
                    },
                    false,
                    format!("command:{verb}"),
                )
            }
            InboundKind::Control {
                action: ControlAction::PanelAction { action_id, value },
            } => {
                let trimmed_id = action_id.trim();
                if trimmed_id.is_empty() {
                    return Err(InboxAdmitError::Rejected(
                        "panel action_id must not be empty".to_owned(),
                    ));
                }
                let trimmed_val = value.map(|v| v.trim().to_owned()).filter(|v| !v.is_empty());
                (
                    ControlAction::PanelAction {
                        action_id: trimmed_id.to_owned(),
                        value: trimmed_val,
                    },
                    true,
                    format!("panel:{trimmed_id}"),
                )
            }
            _ => unreachable!("admit_sync_control only handles Command and PanelAction"),
        };

        // 1. Verify Owner strictly against SQLite `owner_pairings`.
        let is_owner = self
            .inbox
            .pairing()
            .is_owner(&channel_id, &sender_id)
            .map_err(|err| InboxAdmitError::Storage(err.to_string()))?;
        if !is_owner {
            log_daemon_event(
                &self.log_writer,
                ChannelLogLevel::Warn,
                "daemon.control",
                &format!("ignored non-owner {audit_label} on channel={channel_id}"),
            );
            return Ok(InboxReceipt::ignored());
        }

        // 2. Check 60s bounded in-memory TTL `dedupe_key` map.
        let receipt_id = Uuid::now_v7().to_string();
        if let Some(ref key) = dedupe_key {
            let duplicate = self
                .control_dedupe
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .lookup_or_reserve(&channel_id, key, &receipt_id, now_ms);
            if let Some(existing_receipt_id) = duplicate {
                return Ok(InboxReceipt {
                    receipt_id: existing_receipt_id,
                    deduplicated: true,
                    coalesced: false,
                    ignored: false,
                    sync_reply: None,
                });
            }
        }

        let release_dedupe_on_err = |key_opt: &Option<String>| {
            if let Some(key) = key_opt {
                self.control_dedupe
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&channel_id, key);
            }
        };

        // 3. Build `DaemonControlContext` from live engine state.
        let default_owner_route = match self.inbox.pairing().default_owner_route() {
            Ok(route) => route,
            Err(err) => {
                release_dedupe_on_err(&dedupe_key);
                return Err(InboxAdmitError::Storage(err.to_string()));
            }
        };
        let inbox_counts = match self.inbox.queue_counts() {
            Ok(counts) => counts,
            Err(err) => {
                release_dedupe_on_err(&dedupe_key);
                return Err(InboxAdmitError::Storage(err.to_string()));
            }
        };
        let outbox_counts = match self.outbox.status_counts() {
            Ok(counts) => counts,
            Err(err) => {
                release_dedupe_on_err(&dedupe_key);
                return Err(InboxAdmitError::Storage(err.to_string()));
            }
        };
        let ctx = DaemonControlContext {
            started_at_ms: self.started_at_ms,
            channel_generation: self.channel_driver.generation(),
            active_channels: self.channel_driver.channel_ids(),
            default_owner_route,
            inbox_counts,
            outbox_counts,
        };

        // 4. Execute synchronously on host within 2.5s timeout.
        let reply = match tokio::time::timeout(
            CONTROL_ACTION_TIMEOUT,
            self.host
                .handle_control_action(&normalized_thread, normalized_action, &ctx, now_ms),
        )
        .await
        {
            Ok(Ok(reply)) => {
                log_daemon_event(
                    &self.log_writer,
                    ChannelLogLevel::Info,
                    "daemon.control",
                    &format!("handled {audit_label} on channel={channel_id}"),
                );
                reply
            }
            Err(_elapsed) => {
                log_daemon_event(
                    &self.log_writer,
                    ChannelLogLevel::Warn,
                    "daemon.control",
                    &format!("timed out {audit_label} after 2500ms on channel={channel_id}"),
                );
                ControlReply {
                    toast: Some(ControlToast {
                        level: ControlToastLevel::Warning,
                        message: CONTROL_TIMEOUT_TOAST_MESSAGE.to_owned(),
                    }),
                    updated_panel: None,
                    fallback_markdown: Some(CONTROL_TIMEOUT_TOAST_MESSAGE.to_owned()),
                }
            }
            Ok(Err(err)) => {
                release_dedupe_on_err(&dedupe_key);
                log_daemon_event(
                    &self.log_writer,
                    ChannelLogLevel::Error,
                    "daemon.control",
                    &format!("failed {audit_label} on channel={channel_id}: {err}"),
                );
                return Err(match err {
                    DaemonError::InvalidInput(msg) => InboxAdmitError::Rejected(msg),
                    other => InboxAdmitError::Storage(other.to_string()),
                });
            }
        };

        // 5. Return synchronous receipt (`PanelAction`) or enqueue Outbox card (`Command`).
        if is_panel_action {
            return Ok(InboxReceipt::accepted(receipt_id).with_sync_reply(reply));
        }

        let fallback_body = reply
            .fallback_markdown
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                reply.updated_panel.as_ref().and_then(|panel| {
                    let summary = panel.summary_markdown.trim();
                    if !summary.is_empty() {
                        Some(summary.to_owned())
                    } else {
                        let title = panel.title.trim();
                        (!title.is_empty()).then(|| title.to_owned())
                    }
                })
            })
            .or_else(|| {
                reply
                    .toast
                    .as_ref()
                    .map(|toast| toast.message.trim().to_owned())
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or_else(|| "Control command executed.".to_owned());

        let mut req = OutboxEnqueueRequest::to_thread(
            normalized_thread,
            OutboundLevel::DirectReply,
            fallback_body,
        );
        if let Some(ref panel) = reply.updated_panel {
            let title = panel.title.trim();
            if !title.is_empty() {
                req = req.with_title(title);
            }
        }
        if let Some(panel) = reply.updated_panel {
            req = req.with_control_panel(panel);
        }
        if let Some(msg_id) = reply_to_message_id {
            req = req.with_reply_to_message_id(msg_id);
        }
        if let Err(err) = self.outbox.enqueue(req, now_ms) {
            release_dedupe_on_err(&dedupe_key);
            return Err(match err {
                DaemonError::InvalidInput(msg) => InboxAdmitError::Rejected(msg),
                other => InboxAdmitError::Storage(other.to_string()),
            });
        }
        self.wake_notify.notify_one();
        Ok(InboxReceipt::accepted(receipt_id))
    }

    fn admit_observed_signal(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<InboxReceipt, InboxAdmitError> {
        let Some(ref router) = self.signal_router else {
            let outcome = match DurableInbox::admit(&self.inbox, envelope, now_ms) {
                Ok(outcome) => outcome,
                Err(DaemonError::InvalidInput(message)) => {
                    return Err(InboxAdmitError::Rejected(message));
                }
                Err(error) => return Err(InboxAdmitError::Storage(error.to_string())),
            };
            return Ok(outcome.to_receipt());
        };

        let route_outcome = match router.route_observed_signal(envelope, now_ms) {
            Ok(outcome) => outcome,
            Err(DaemonError::InvalidInput(message)) => {
                return Err(InboxAdmitError::Rejected(message));
            }
            Err(error) => return Err(InboxAdmitError::Storage(error.to_string())),
        };

        if let Some(ref rule_id) = route_outcome.matched_rule_id {
            let status_label = match &route_outcome.admit_outcome {
                AdmitOutcome::Queued { .. } => "queued",
                AdmitOutcome::Coalesced { .. } => "coalesced",
                AdmitOutcome::Deduplicated { .. } => "deduplicated",
                AdmitOutcome::Dropped { .. } => "dropped",
                AdmitOutcome::Paired { .. } => "paired",
            };
            log_daemon_event(
                &self.log_writer,
                ChannelLogLevel::Info,
                "daemon.signals",
                &format!(
                    "routed observed signal rule={rule_id} dispatch={:?} outcome={status_label}",
                    route_outcome.dispatch
                ),
            );
        }

        let receipt = route_outcome.admit_outcome.to_receipt();
        if (!receipt.ignored && !receipt.deduplicated) || route_outcome.cap_reminder_enqueued {
            self.wake_notify.notify_one();
        }
        Ok(receipt)
    }

    fn admit_guest_bot_mention_if_eligible(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<InboxReceipt, InboxAdmitError> {
        let Some(guest_env) = prompt_to_guest_signal_envelope(&envelope) else {
            return Ok(InboxReceipt::ignored());
        };
        self.admit_guest_bot_mention_signal(guest_env, now_ms)
    }

    fn admit_guest_bot_mention_signal(
        &self,
        guest_env: InboundEnvelope,
        now_ms: i64,
    ) -> Result<InboxReceipt, InboxAdmitError> {
        let Some(ref router) = self.signal_router else {
            return Ok(InboxReceipt::ignored());
        };
        let route_outcome = match router.route_guest_bot_mention(guest_env, now_ms) {
            Ok(outcome) => outcome,
            Err(DaemonError::InvalidInput(message)) => {
                return Err(InboxAdmitError::Rejected(message));
            }
            Err(error) => return Err(InboxAdmitError::Storage(error.to_string())),
        };
        if let Some(ref rule_id) = route_outcome.matched_rule_id {
            let status_label = match &route_outcome.admit_outcome {
                AdmitOutcome::Queued { .. } => "queued",
                AdmitOutcome::Coalesced { .. } => "coalesced",
                AdmitOutcome::Deduplicated { .. } => "deduplicated",
                AdmitOutcome::Dropped { .. } => "dropped",
                AdmitOutcome::Paired { .. } => "paired",
            };
            log_daemon_event(
                &self.log_writer,
                ChannelLogLevel::Info,
                "daemon.signals",
                &format!(
                    "routed guest @bot mention rule={rule_id} dispatch={:?} outcome={status_label}",
                    route_outcome.dispatch
                ),
            );
        }
        let mut receipt = route_outcome.admit_outcome.to_receipt();
        if !receipt.ignored {
            // Prefix guest-routed receipt IDs so channels supporting `follow_up_without_mention`
            // never register a non-Owner Guest thread as an Owner interactive thread.
            receipt.receipt_id = format!("guest-signal:{}", receipt.receipt_id);
        }
        if (!receipt.ignored && !receipt.deduplicated) || route_outcome.cap_reminder_enqueued {
            self.wake_notify.notify_one();
        }
        Ok(receipt)
    }
}

fn prompt_to_guest_signal_envelope(envelope: &InboundEnvelope) -> Option<InboundEnvelope> {
    // Guest fallback only applies to group threads (`thread_id.is_some()`), never P2P DMs.
    envelope
        .thread
        .thread_id
        .as_deref()
        .map(str::trim)
        .filter(|tid| !tid.is_empty())?;
    let InboundKind::Prompt { text, .. } = &envelope.kind else {
        return None;
    };
    let trimmed = text.trim();
    if trimmed.is_empty() || is_six_digit_digits(trimmed) {
        return None;
    }
    let sender_id = envelope.sender.external_user_id.trim();
    if sender_id.is_empty() {
        return None;
    }
    let mut sender = envelope.sender.clone();
    sender.is_verified_owner = false;
    let mut guest_env = InboundEnvelope::new(
        envelope.thread.clone(),
        sender,
        InboundKind::ObservedSignal {
            title: None,
            body: trimmed.to_owned(),
            sender_is_bot: false,
            sender_ids: vec![sender_id.to_owned()],
            message_type: Some("text".to_owned()),
            source_label: None,
        },
    );
    guest_env.dedupe_key = envelope.dedupe_key.clone();
    guest_env.external_message_id = envelope.external_message_id.clone();
    guest_env.received_at_ms = envelope.received_at_ms;
    Some(guest_env)
}

#[async_trait]
impl InboxSink for NotifyingInboxSink {
    async fn admit(&self, envelope: InboundEnvelope) -> Result<InboxReceipt, InboxAdmitError> {
        self.admit_with_now_ms(envelope, pi_core::time::unix_timestamp_ms())
            .await
    }
}

/// Unlinks `daemon.sock` while [`PrivateDaemonDir`] still holds `daemon.lock` (guaranteed by
/// struct field declaration order).
#[derive(Debug)]
#[cfg_attr(not(unix), allow(dead_code))]
struct SocketFileCleanupGuard {
    socket_path: PathBuf,
}

impl Drop for SocketFileCleanupGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

#[cfg_attr(not(unix), allow(dead_code))]
pub(super) struct EngineSharedState {
    pub(super) started_at_ms: i64,
    pub(super) last_ordinary_activity_ms: AtomicI64,
    pub(super) socket_path: PathBuf,
    pub(super) pairing: PairingService,
    pub(super) remote_auth: RemoteAuthService,
    pub(super) inbox: DurableInbox,
    pub(super) outbox: DurableOutbox,
    pub(super) outbox_dispatcher: OutboxDispatcher,
    pub(super) approvals: ApprovalService,
    pub(super) channel_driver: Arc<ChannelPluginDriver>,
    pub(super) host: Arc<dyn DaemonSessionHost>,
    pub(super) timer_ticker: Option<GlobalTimerTicker>,
    pub(super) options: DaemonRuntimeConfig,
    pub(super) remote_gateway_info: RwLock<Option<RemoteGatewayRuntimeInfo>>,
    pub(super) active_ws: RwLock<Option<Arc<ActiveWsRegistry>>>,
    pub(super) interactive_sessions:
        RwLock<Option<Arc<crate::interactive::InteractiveSessionManager>>>,
    pub(super) reload_lock: tokio::sync::Mutex<()>,
    pub(super) wake_notify: Arc<Notify>,
    pub(super) live_events_tx: broadcast::Sender<Arc<RpcEventFrame>>,
    pub(super) background_hubs: RwLock<Arc<pi_coding::mux::BackgroundHubRegistry>>,
    pub(super) stop_handle: AbortHandle,
    pub(super) stop_signal: AbortSignal,
}

impl EngineSharedState {
    pub(super) fn shared_background_hubs(&self) -> Arc<pi_coding::mux::BackgroundHubRegistry> {
        Arc::clone(
            &self
                .background_hubs
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    pub(super) fn background_hub_for_session(
        &self,
        session_id: &str,
    ) -> Arc<crate::interactive::SessionBroadcastHub> {
        self.shared_background_hubs().hub_for_session(session_id)
    }

    pub(super) fn publish_background_live_event(&self, event: Arc<RpcEventFrame>) {
        let (hub, seq) = self
            .shared_background_hubs()
            .publish_stream_event(&event.session_id, event.event.clone());
        let stamped = Arc::new(RpcEventFrame {
            session_id: Arc::clone(&event.session_id),
            epoch: hub.epoch(),
            seq,
            event: event.event.clone(),
        });
        let _ = self.live_events_tx.send(stamped);
    }

    pub(super) fn channel_runtime_context(&self) -> ChannelRuntimeContext {
        let sink: Arc<dyn InboxSink> = Arc::new(
            NotifyingInboxSink::new(
                self.inbox.clone(),
                self.outbox.clone(),
                Arc::clone(&self.host),
                Arc::clone(&self.wake_notify),
                self.started_at_ms,
                Arc::clone(&self.channel_driver),
                self.options.log_writer.clone(),
            )
            .with_optional_signal_router(self.options.signal_router.clone()),
        );
        let mut ctx =
            ChannelRuntimeContext::new(sink).with_env(self.options.prepare_context.env().clone());
        if let Some(ref writer) = self.options.log_writer {
            ctx = ctx.with_log_sink(Arc::clone(writer) as Arc<dyn ChannelLogSink>);
        }
        ctx
    }
}

struct ClaimSettlementGuard {
    claim: InboxClaim,
    state: Arc<EngineSharedState>,
    settled: bool,
}

impl ClaimSettlementGuard {
    fn new(claim: InboxClaim, state: Arc<EngineSharedState>) -> Self {
        Self {
            claim,
            state,
            settled: false,
        }
    }

    fn is_timer_wake(&self) -> bool {
        !self.claim.envelopes.is_empty()
            && self
                .claim
                .envelopes
                .iter()
                .all(|env| matches!(env.kind, InboundKind::TimerWake { .. }))
    }

    fn settle_ok(&mut self, session_id: &str, now_ms: i64) -> Result<(), DaemonError> {
        let complete_res = self
            .state
            .inbox
            .complete_claim(&self.claim.claim_id, now_ms);
        if let Some(ref ticker) = self.state.timer_ticker {
            let _ = ticker.settle_claim(
                &self.claim,
                TimerRunOutcome::completed(now_ms, Some(session_id.to_owned()), String::new()),
            );
        }
        self.settled = true;
        complete_res
    }

    fn settle_timed_out(&mut self, now_ms: i64, timeout_secs: u64) -> Result<(), DaemonError> {
        let complete_res = self
            .state
            .inbox
            .complete_claim(&self.claim.claim_id, now_ms);
        if let Some(ref ticker) = self.state.timer_ticker {
            let _ = ticker.settle_claim(
                &self.claim,
                TimerRunOutcome::timed_out(
                    now_ms,
                    None,
                    format!("scheduled job timed out after {timeout_secs}s"),
                ),
            );
        }
        self.settled = true;
        complete_res
    }

    fn settle_err(&mut self, err: &DaemonError, now_ms: i64) -> Result<(), DaemonError> {
        if let Some(ref ticker) = self.state.timer_ticker {
            let _ = ticker.settle_claim(
                &self.claim,
                TimerRunOutcome::failed(now_ms, None, err.to_string()),
            );
        }
        if err.is_fatal_storage() {
            self.settled = true;
            return Ok(());
        }
        let res = if self.state.stop_signal.is_aborted() && !self.is_timer_wake() {
            self.state
                .inbox
                .release_claim_for_recovery(&self.claim.claim_id, now_ms)
                .map(|_| ())
        } else {
            self.state
                .inbox
                .complete_claim(&self.claim.claim_id, now_ms)
        };
        self.settled = true;
        res
    }
}

impl Drop for ClaimSettlementGuard {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let now_ms = pi_core::time::unix_timestamp_ms();
        if let Some(ref ticker) = self.state.timer_ticker {
            let _ = ticker.settle_claim(
                &self.claim,
                TimerRunOutcome::failed(now_ms, None, "claim execution panicked or aborted"),
            );
        }
        if self.state.stop_signal.is_aborted() && !self.is_timer_wake() {
            let _ = self
                .state
                .inbox
                .release_claim_for_recovery(&self.claim.claim_id, now_ms);
        } else {
            let _ = self
                .state
                .inbox
                .complete_claim(&self.claim.claim_id, now_ms);
        }
        self.state.wake_notify.notify_one();
    }
}

/// Handle to a spawned background [`DaemonRuntime`] task.
pub struct SpawnedDaemonRuntime {
    stop_handle: AbortHandle,
    join_handle: tokio::task::JoinHandle<Result<(), DaemonError>>,
}

impl SpawnedDaemonRuntime {
    pub fn request_stop(&self) {
        self.stop_handle.abort();
    }

    pub async fn stop_and_join(self) -> Result<(), DaemonError> {
        self.stop_handle.abort();
        self.join_handle
            .await
            .map_err(|err| DaemonError::TransientStorage(format!("daemon task panicked: {err}")))?
    }
}

/// Exclusive lock-holding, `daemon.sock`-bound [`DaemonRuntime`] ready to serve.
pub struct BoundDaemonRuntime {
    #[cfg(unix)]
    listener: UnixListener,
    recovered_claims: usize,
    state: Arc<EngineSharedState>,
    // Field drop order is significant: `socket_cleanup` unlinks `daemon.sock` BEFORE `daemon_dir`
    // releases the exclusive OS advisory lock on `daemon.lock`.
    socket_cleanup: SocketFileCleanupGuard,
    daemon_dir: PrivateDaemonDir,
}

impl std::fmt::Debug for BoundDaemonRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BoundDaemonRuntime")
            .field("socket_path", &self.state.socket_path)
            .field("recovered_claims", &self.recovered_claims)
            .field("agent_dir", &self.daemon_dir.agent_dir())
            .finish_non_exhaustive()
    }
}

impl BoundDaemonRuntime {
    pub fn socket_path(&self) -> &Path {
        &self.state.socket_path
    }

    pub fn recovered_claims(&self) -> usize {
        self.recovered_claims
    }

    pub fn stop_handle(&self) -> AbortHandle {
        self.state.stop_handle.clone()
    }

    pub fn live_events_sender(&self) -> broadcast::Sender<Arc<RpcEventFrame>> {
        self.state.live_events_tx.clone()
    }

    pub fn attach_remote_gateway(
        &self,
        info: RemoteGatewayRuntimeInfo,
        active_ws: Arc<ActiveWsRegistry>,
    ) {
        *self
            .state
            .remote_gateway_info
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(info);
        *self
            .state
            .active_ws
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(active_ws);
    }

    pub fn detach_remote_gateway(&self) {
        *self
            .state
            .remote_gateway_info
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        *self
            .state
            .active_ws
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    pub fn attach_interactive_sessions(
        &self,
        manager: Arc<crate::interactive::InteractiveSessionManager>,
    ) {
        let target_hubs = Arc::clone(manager.background_hubs());
        {
            let mut hubs_guard = self
                .state
                .background_hubs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            target_hubs.absorb_missing_from(&hubs_guard);
            *hubs_guard = target_hubs;
        }
        *self
            .state
            .interactive_sessions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(manager);
    }

    pub fn spawn(self) -> SpawnedDaemonRuntime {
        let stop_handle = self.state.stop_handle.clone();
        SpawnedDaemonRuntime {
            stop_handle,
            join_handle: tokio::spawn(async move { self.run().await }),
        }
    }

    pub async fn run(self) -> Result<(), DaemonError> {
        let Self {
            #[cfg(unix)]
            listener,
            recovered_claims,
            state,
            socket_cleanup,
            daemon_dir,
        } = self;

        // Tap a lossless unbounded channel BEFORE wiring the host sink so initial `RunStarted`
        // and terminal `ApprovalRequested` / `RunFinished` frames can never be dropped by
        // broadcast lag while per-run progress actors await external channel HTTP requests.
        let (progress_tx, progress_rx) = mpsc::unbounded_channel::<Arc<RpcEventFrame>>();
        let (bridge_stop_handle, bridge_stop_signal) = AbortHandle::new();
        let _bridge_stop_guard = AbortOnDrop(bridge_stop_handle.clone());
        let progress_bridge_task = tokio::spawn(run_live_progress_bridge(
            Arc::clone(&state),
            progress_rx,
            bridge_stop_signal,
        ));

        // Wire live session events from the host into both per-run progress actors and
        // our unified `pi-rpc` v2 `SessionBroadcastHub` + broadcast channel for `daemon.sock` and `WSS /v1/ws`.
        let state_for_host = Arc::clone(&state);
        state.host.set_live_event_sink(Some(Arc::new(move |event| {
            let _ = progress_tx.send(Arc::clone(&event));
            state_for_host.publish_background_live_event(event);
        })));

        // Start inbound `ChannelPlugin` listeners (`local-webhook`, Feishu, etc.).
        state
            .channel_driver
            .start_all(state.channel_runtime_context())
            .await;

        log_daemon_event(
            &state.options.log_writer,
            ChannelLogLevel::Info,
            "daemon.lifecycle",
            &format!(
                "daemon runtime started (channel_generation={}, active_channels=[{}], recovered_claims={recovered_claims})",
                state.channel_driver.generation(),
                state.channel_driver.channel_ids().join(",")
            ),
        );

        if recovered_claims > 0 {
            state.wake_notify.notify_one();
        }

        // Start filesystem watcher on schedule directories so newly added/edited schedule jobs
        // wake the zero-poll scheduler immediately without periodic directory polling.
        let timers_dirty = Arc::new(AtomicBool::new(false));
        let mut schedule_watcher = start_schedule_dir_watcher(
            state.timer_ticker.as_ref(),
            Arc::clone(&timers_dirty),
            Arc::clone(&state.wake_notify),
        );

        // Spawn concurrent NDJSON IPC accept loop over `daemon.sock`.
        #[cfg(unix)]
        let ipc_accept_task = {
            let ipc_state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut client_tasks = JoinSet::new();
                loop {
                    tokio::select! {
                        () = ipc_state.stop_signal.wait() => {
                            break;
                        }
                        accepted = listener.accept() => {
                            match accepted {
                                Ok((stream, _addr)) => {
                                    let conn_state = Arc::clone(&ipc_state);
                                    client_tasks.spawn(async move {
                                        let _ = handle_ipc_connection(stream, conn_state).await;
                                    });
                                }
                                Err(_) if ipc_state.stop_signal.is_aborted() => break,
                                Err(_) => {
                                    tokio::time::sleep(Duration::from_millis(20)).await;
                                }
                            }
                        }
                        Some(_) = client_tasks.join_next(), if !client_tasks.is_empty() => {}
                    }
                }
                let _ = tokio::time::timeout(Duration::from_secs(2), async {
                    while client_tasks.join_next().await.is_some() {}
                })
                .await;
            })
        };
        #[cfg(not(unix))]
        let ipc_accept_task = tokio::spawn(async {});

        // Zero-wake event-driven scheduler loop: ZERO fixed polling intervals while idle!
        // Wakes ONLY on reactive `store.wake_notify()`, active run/dream completions,
        // schedule filesystem notifications, or the earliest concrete deadline via `sleep_until`.
        let max_concurrent = state.options.max_concurrent_runs.max(1);
        let mut active_runs: JoinSet<Result<(), DaemonError>> = JoinSet::new();
        let mut active_dream: Option<tokio::task::JoinHandle<()>> = None;

        let mut loop_error: Option<DaemonError> = None;
        let mut run_timers = state.timer_ticker.is_some();
        let mut run_inbox = true;
        let mut run_outbox = true;
        let mut run_idle = true;

        let mut pending_inbox_deadline: Option<tokio::time::Instant> = None;
        let mut pending_outbox_deadline: Option<tokio::time::Instant> = None;
        let mut pending_timer_deadline: Option<tokio::time::Instant> = None;
        let mut pending_idle_deadline: Option<tokio::time::Instant> = None;
        let mut next_gc_deadline =
            tokio::time::Instant::now() + state.options.gc_interval.max(Duration::from_secs(60));

        loop {
            if state.stop_signal.is_aborted() {
                break;
            }

            // Register the wake waiter BEFORE scanning SQLite so any `notify_one()` fired
            // concurrently during inbox/outbox/timer scans cannot be lost before `select!`.
            let wake_fut = state.wake_notify.notified();
            tokio::pin!(wake_fut);
            wake_fut.as_mut().enable();

            if timers_dirty.swap(false, Ordering::AcqRel) {
                if let Some(ref mut watcher) = schedule_watcher {
                    watcher.rearm_newly_created_roots();
                }
                if state.timer_ticker.is_some() {
                    run_timers = true;
                }
            }

            if run_timers {
                run_timers = false;
                pending_timer_deadline = None;
                if let Some(ref ticker) = state.timer_ticker {
                    let ticker = ticker.clone();
                    let now_ms = pi_core::time::unix_timestamp_ms();
                    let tick_result = tokio::task::spawn_blocking(move || {
                        let report = ticker.tick_once(now_ms)?;
                        let next_due = ticker.next_due_at_ms(now_ms).ok().flatten();
                        Ok::<_, DaemonError>((report, next_due))
                    })
                    .await
                    .map_err(|err| {
                        DaemonError::TransientStorage(format!(
                            "timer tick blocking task failed: {err}"
                        ))
                    });
                    match tick_result {
                        Ok(Ok((report, next_due))) => {
                            if report.enqueued > 0 {
                                run_inbox = true;
                            }
                            pending_timer_deadline = next_due.map(deadline_from_epoch_ms);
                        }
                        Ok(Err(err)) if err.is_fatal_storage() => {
                            loop_error = Some(err);
                            break;
                        }
                        Ok(Err(_)) | Err(_) => {}
                    }
                }
            }

            if run_inbox {
                run_inbox = false;
                while active_runs.len() < max_concurrent && !state.stop_signal.is_aborted() {
                    let inbox = state.inbox.clone();
                    let claim_now = pi_core::time::unix_timestamp_ms();
                    let claimed = tokio::task::spawn_blocking(move || {
                        inbox.claim_next_ready(claim_now, max_concurrent)
                    })
                    .await
                    .map_err(|err| {
                        DaemonError::TransientStorage(format!(
                            "inbox claim blocking task failed: {err}"
                        ))
                    });
                    let claim_result = match claimed {
                        Ok(res) => res,
                        Err(err) => Err(err),
                    };
                    match claim_result {
                        Ok(Some(claim)) => {
                            if let Some(ref signal_policy) = claim.signal_policy
                                && signal_policy.dispatch == SignalDispatch::Forward
                            {
                                let finish_now = pi_core::time::unix_timestamp_ms();
                                let forward_res = handle_signal_forward_claim(
                                    &state,
                                    &claim,
                                    signal_policy,
                                    finish_now,
                                );
                                match settle_signal_forward_claim_result(
                                    &state,
                                    &claim,
                                    signal_policy,
                                    forward_res,
                                    finish_now,
                                ) {
                                    Ok(true) => {
                                        run_outbox = true;
                                        continue;
                                    }
                                    Ok(false) => {
                                        run_outbox = true;
                                        break;
                                    }
                                    Err(err) => {
                                        loop_error = Some(err);
                                        break;
                                    }
                                }
                            }

                            let is_ordinary = !pi_daemon_store::is_dream_thread(&claim.thread);
                            if is_ordinary {
                                update_max_timestamp(&state.last_ordinary_activity_ms, claim_now);
                            }
                            let run_state = Arc::clone(&state);
                            active_runs.spawn(async move {
                                let timer_deadline_secs = claim
                                    .envelopes
                                    .iter()
                                    .filter_map(|env| match env.kind {
                                        InboundKind::TimerWake {
                                            timeout_seconds: Some(secs),
                                            ..
                                        } if secs > 0 => Some(secs),
                                        _ => None,
                                    })
                                    .min();
                                let mut settle_guard = ClaimSettlementGuard::new(
                                    claim.clone(),
                                    Arc::clone(&run_state),
                                );
                                let exec_outcome = match timer_deadline_secs {
                                    Some(secs) => {
                                        // Allow the host up to +5s grace to abort and settle its own turn cleanly.
                                        tokio::time::timeout(
                                            Duration::from_secs(secs.saturating_add(5)),
                                            run_state.host.execute_claim(claim),
                                        )
                                        .await
                                        .map_err(|_| secs)
                                    }
                                    None => Ok(run_state.host.execute_claim(claim).await),
                                };
                                let finish_now = pi_core::time::unix_timestamp_ms();
                                if is_ordinary {
                                    update_max_timestamp(
                                        &run_state.last_ordinary_activity_ms,
                                        finish_now,
                                    );
                                }
                                let (settle_res, res) = match exec_outcome {
                                    Ok(Ok(outcome)) => (
                                        settle_guard.settle_ok(&outcome.session_id, finish_now),
                                        Ok(outcome),
                                    ),
                                    Ok(Err(err)) => {
                                        let sr = settle_guard.settle_err(&err, finish_now);
                                        (sr, Err(err))
                                    }
                                    Err(secs) => (
                                        settle_guard.settle_timed_out(finish_now, secs),
                                        Err(DaemonError::TransientStorage(format!(
                                            "scheduled job timed out after {secs}s"
                                        ))),
                                    ),
                                };
                                let _ = run_state
                                    .outbox_dispatcher
                                    .dispatch_due(&run_state.channel_driver, finish_now)
                                    .await;
                                run_state.wake_notify.notify_one();
                                if let Err(settle_err) = settle_res
                                    && settle_err.is_fatal_storage()
                                {
                                    return Err(settle_err);
                                }
                                match res {
                                    Ok(_) => Ok(()),
                                    Err(err) if err.is_fatal_storage() => Err(err),
                                    Err(_) => Ok(()),
                                }
                            });
                        }
                        Ok(None) => break,
                        Err(err) if err.is_fatal_storage() => {
                            loop_error = Some(err);
                            break;
                        }
                        Err(_) => break,
                    }
                }
                if loop_error.is_some() {
                    break;
                }
                let inbox = state.inbox.clone();
                let next_ready =
                    tokio::task::spawn_blocking(move || inbox.next_pending_ready_at_ms())
                        .await
                        .ok()
                        .and_then(Result::ok)
                        .flatten();
                pending_inbox_deadline = next_ready.map(deadline_from_epoch_ms);
            }

            if run_outbox {
                run_outbox = false;
                let dispatch_now = pi_core::time::unix_timestamp_ms();
                if let Err(err) = state
                    .outbox_dispatcher
                    .dispatch_due(&state.channel_driver, dispatch_now)
                    .await
                    && err.is_fatal_storage()
                {
                    loop_error = Some(err);
                    break;
                }
                let outbox = state.outbox.clone();
                let next_due = tokio::task::spawn_blocking(move || outbox.next_due_at_ms())
                    .await
                    .ok()
                    .and_then(Result::ok)
                    .flatten();
                pending_outbox_deadline = next_due.map(deadline_from_epoch_ms);
            }

            if run_idle {
                run_idle = false;
                pending_idle_deadline = None;
                let _ = state.shared_background_hubs().evict_idle();
                if state.host.active_in_memory_session_count() > 0 {
                    let _ = state.host.evict_idle_sessions().await;
                }

                if active_dream
                    .as_ref()
                    .is_some_and(tokio::task::JoinHandle::is_finished)
                    && let Some(handle) = active_dream.take()
                {
                    let _ = handle.await;
                }
                if active_runs.is_empty()
                    && active_dream.is_none()
                    && !state.stop_signal.is_aborted()
                {
                    let dream_now_ms = pi_core::time::unix_timestamp_ms();
                    let last_activity_ms = state.last_ordinary_activity_ms.load(Ordering::Acquire);
                    if state
                        .host
                        .should_run_idle_dream(dream_now_ms, 0, last_activity_ms)
                        .unwrap_or(false)
                    {
                        let dream_state = Arc::clone(&state);
                        active_dream = Some(tokio::spawn(async move {
                            let recheck_now_ms = pi_core::time::unix_timestamp_ms();
                            let recheck_activity_ms = dream_state
                                .last_ordinary_activity_ms
                                .load(Ordering::Acquire);
                            match dream_state
                                .host
                                .poll_idle_dream(recheck_now_ms, 0, recheck_activity_ms)
                                .await
                            {
                                Ok(Some(report)) => {
                                    log_daemon_event(
                                        &dream_state.options.log_writer,
                                        ChannelLogLevel::Info,
                                        "daemon.dream",
                                        &format!(
                                            "idle dream finished (status={:?}, reviewed_sessions={}, pruned_checkpoints={})",
                                            report.status,
                                            report.reviewed_sessions,
                                            report.pruned_checkpoints
                                        ),
                                    );
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    log_daemon_event(
                                        &dream_state.options.log_writer,
                                        ChannelLogLevel::Warn,
                                        "daemon.dream",
                                        &format!("idle dream failed: {err}"),
                                    );
                                }
                            }
                            dream_state.wake_notify.notify_one();
                        }));
                    } else if let Ok(Some(next_dream_ms)) = state
                        .host
                        .next_idle_dream_at_ms(dream_now_ms, last_activity_ms)
                    {
                        pending_idle_deadline = Some(deadline_from_epoch_ms(next_dream_ms));
                    }
                }
                // Arm idle eviction check ONLY while at least one session is loaded in memory.
                if state.host.active_in_memory_session_count() > 0 {
                    let evict_at = tokio::time::Instant::now()
                        + state
                            .options
                            .idle_check_interval
                            .max(Duration::from_millis(10));
                    pending_idle_deadline = Some(match pending_idle_deadline {
                        Some(existing) => existing.min(evict_at),
                        None => evict_at,
                    });
                }
            }

            let next_deadline = [
                pending_inbox_deadline,
                pending_outbox_deadline,
                pending_timer_deadline,
                pending_idle_deadline,
                Some(next_gc_deadline),
            ]
            .into_iter()
            .flatten()
            .min();

            tokio::select! {
                () = state.stop_signal.wait() => break,
                () = &mut wake_fut => {
                    run_inbox = true;
                    run_outbox = true;
                    if state.host.active_in_memory_session_count() > 0 {
                        run_idle = true;
                    }
                }
                Some(joined) = active_runs.join_next(), if !active_runs.is_empty() => {
                    run_inbox = true;
                    run_outbox = true;
                    if active_runs.is_empty() {
                        run_idle = true;
                    }
                    if let Ok(Err(err)) = joined
                        && err.is_fatal_storage()
                    {
                        loop_error = Some(err);
                        break;
                    }
                }
                _ = async {
                    match active_dream.as_mut() {
                        Some(handle) => {
                            let _ = handle.await;
                        }
                        None => std::future::pending::<()>().await,
                    }
                }, if active_dream.is_some() => {
                    active_dream = None;
                    run_inbox = true;
                    run_outbox = true;
                    run_idle = true;
                }
                () = async {
                    match next_deadline {
                        Some(deadline) => tokio::time::sleep_until(deadline).await,
                        None => std::future::pending::<()>().await,
                    }
                }, if next_deadline.is_some() => {
                    let now = tokio::time::Instant::now();
                    if pending_inbox_deadline.is_some_and(|d| now >= d) {
                        pending_inbox_deadline = None;
                        run_inbox = true;
                    }
                    if pending_outbox_deadline.is_some_and(|d| now >= d) {
                        pending_outbox_deadline = None;
                        run_outbox = true;
                    }
                    if pending_timer_deadline.is_some_and(|d| now >= d) {
                        pending_timer_deadline = None;
                        run_timers = true;
                    }
                    if pending_idle_deadline.is_some_and(|d| now >= d) {
                        pending_idle_deadline = None;
                        run_idle = true;
                    }
                    if now >= next_gc_deadline {
                        let store = state.inbox.store().clone();
                        let retention_ms = state.options.retention_ms;
                        let blobs_dir = state.options.blobs_dir.clone();
                        let gc_now_ms = pi_core::time::unix_timestamp_ms();
                        let _ = tokio::task::spawn_blocking(move || {
                            let _ = store.prune_terminal_rows(gc_now_ms, retention_ms);
                            if let Some(dir) = blobs_dir {
                                let _ = prune_expired_blobs(&dir, SystemTime::now(), REMOTE_BLOB_TTL);
                            }
                        })
                        .await;
                        next_gc_deadline = tokio::time::Instant::now()
                            + state.options.gc_interval.max(Duration::from_secs(60));
                    }
                }
            }
        }

        // Graceful shutdown sequence:
        // 1. Signal stop and drain inbound channel connections.
        state.stop_handle.abort();
        state
            .channel_driver
            .shutdown(state.options.channel_drain_timeout)
            .await;

        // 2. Drain in-flight runs (and any active Dreaming pass) up to `channel_drain_timeout` and perform a final Outbox flush.
        let _ = tokio::time::timeout(state.options.channel_drain_timeout, async {
            while active_runs.join_next().await.is_some() {}
        })
        .await;
        active_runs.abort_all();
        if let Some(handle) = active_dream.take() {
            let abort_handle = handle.abort_handle();
            if tokio::time::timeout(state.options.channel_drain_timeout, handle)
                .await
                .is_err()
            {
                abort_handle.abort();
            }
        }

        let _ = state
            .outbox_dispatcher
            .dispatch_due(&state.channel_driver, pi_core::time::unix_timestamp_ms())
            .await;

        // 3. Tear down live host sessions and wait for IPC accept loop and progress bridge to finish.
        state.host.set_live_event_sink(None);
        bridge_stop_handle.abort();
        let host_shutdown_res = state.host.shutdown().await;
        let _ = ipc_accept_task.await;
        let _ = progress_bridge_task.await;

        // 4. Unlink `daemon.sock` BEFORE releasing `daemon.lock`.
        log_daemon_event(
            &state.options.log_writer,
            ChannelLogLevel::Info,
            "daemon.lifecycle",
            "daemon runtime stopped",
        );
        if let Some(ref writer) = state.options.log_writer {
            writer.flush();
        }
        drop(socket_cleanup);
        drop(daemon_dir);

        if let Some(err) = loop_error {
            return Err(err);
        }
        host_shutdown_res
    }
}

fn deadline_from_epoch_ms(target_epoch_ms: i64) -> tokio::time::Instant {
    let now_ms = pi_core::time::unix_timestamp_ms();
    let wait_ms = u64::try_from(target_epoch_ms.saturating_sub(now_ms).max(0)).unwrap_or(0);
    tokio::time::Instant::now() + Duration::from_millis(wait_ms)
}

struct ScheduleDirWatcher {
    watcher: notify::RecommendedWatcher,
    pending_roots: Vec<PathBuf>,
}

impl ScheduleDirWatcher {
    fn rearm_newly_created_roots(&mut self) {
        self.pending_roots.retain(|root| {
            if root.exists() {
                // Keep in pending list only if watch registration failed transiently.
                self.watcher
                    .watch(root, RecursiveMode::NonRecursive)
                    .is_err()
            } else {
                true
            }
        });
    }
}

fn start_schedule_dir_watcher(
    timer_ticker: Option<&GlobalTimerTicker>,
    timers_dirty: Arc<AtomicBool>,
    wake_notify: Arc<Notify>,
) -> Option<ScheduleDirWatcher> {
    let ticker = timer_ticker?;
    let roots = ticker.watch_roots();
    if roots.is_empty() {
        return None;
    }
    let mut watcher = notify::recommended_watcher(move |_res: notify::Result<notify::Event>| {
        // Wake on both normal FS events and watcher overflow/rescan errors so no job is missed.
        timers_dirty.store(true, Ordering::Release);
        wake_notify.notify_one();
    })
    .ok()?;
    let mut watched_any = false;
    let mut pending_roots = Vec::new();
    for root in roots {
        if root.exists() {
            if watcher.watch(&root, RecursiveMode::NonRecursive).is_ok() {
                watched_any = true;
            } else {
                pending_roots.push(root);
            }
        } else {
            pending_roots.push(root.clone());
            // Watch the closest existing ancestor so directory creation wakes us to re-arm `root`.
            let mut ancestor = root.parent();
            while let Some(parent) = ancestor {
                if parent.exists() {
                    if watcher.watch(parent, RecursiveMode::NonRecursive).is_ok() {
                        watched_any = true;
                    }
                    break;
                }
                ancestor = parent.parent();
            }
        }
    }
    watched_any.then_some(ScheduleDirWatcher {
        watcher,
        pending_roots,
    })
}

/// Single-owner Always-On daemon runtime composition root (`daemon.lock`, `state.db`,
/// `daemon.sock`, `ChannelPluginDriver`, `DurableInbox`, `GlobalTimerTicker`, `OutboxDispatcher`,
/// `ApprovalService`, `SessionPool`, `SignalRouter`, and `DaemonSessionHost`).
pub struct DaemonRuntime;

impl DaemonRuntime {
    /// Acquires `<agent_dir>/daemon/daemon.lock` FIRST via [`PrivateDaemonDir::open`], opens
    /// `state.db`, reclaims any stale `daemon.sock` file left behind by an abnormal `SIGKILL`,
    /// binds `daemon.sock` with `0600` permissions, and recovers orphaned `Running` Inbox claims.
    pub fn bind<B>(
        agent_dir: &Path,
        options: DaemonRuntimeConfig,
        build: B,
    ) -> Result<BoundDaemonRuntime, DaemonError>
    where
        B: FnOnce(
            &DaemonStore,
        ) -> Result<
            (
                Arc<ChannelPluginDriver>,
                Arc<dyn DaemonSessionHost>,
                Option<GlobalTimerTicker>,
            ),
            DaemonError,
        >,
    {
        let daemon_dir = PrivateDaemonDir::open(agent_dir)?;
        let store = DaemonStore::open(&daemon_dir)?;
        let (channel_driver, host, timer_ticker) = build(&store)?;
        Self::bind_with_dir(
            daemon_dir,
            store,
            channel_driver,
            host,
            timer_ticker,
            options,
        )
    }

    /// Binds `daemon.sock` and recovers orphaned claims using an already-locked [`PrivateDaemonDir`].
    pub fn bind_with_dir(
        daemon_dir: PrivateDaemonDir,
        store: DaemonStore,
        channel_driver: Arc<ChannelPluginDriver>,
        host: Arc<dyn DaemonSessionHost>,
        timer_ticker: Option<GlobalTimerTicker>,
        options: DaemonRuntimeConfig,
    ) -> Result<BoundDaemonRuntime, DaemonError> {
        #[cfg(not(unix))]
        {
            let _ = (
                daemon_dir,
                store,
                channel_driver,
                host,
                timer_ticker,
                options,
            );
            Err(ipc::unsupported_unix_ipc_error())
        }
        #[cfg(unix)]
        {
            let sock_path = daemon_dir.reclaim_stale_socket()?;
            let listener = UnixListener::bind(&sock_path)?;
            let socket_cleanup = SocketFileCleanupGuard {
                socket_path: sock_path.clone(),
            };
            daemon_dir.enforce_socket_permissions()?;

            let now_ms = pi_core::time::unix_timestamp_ms();
            let wake_notify = store.wake_notify();
            let pairing = PairingService::new(store.clone());
            let inbox = DurableInbox::new(store.clone(), pairing.clone());
            let outbox = DurableOutbox::new(store.clone(), pairing.clone());
            let outbox_dispatcher = OutboxDispatcher::new(outbox.clone())
                .with_optional_log_writer(options.log_writer.clone());
            let mut approvals = ApprovalService::new(store, outbox.clone());
            if let Some(ref persister) = options.rule_persister {
                approvals = approvals.with_rule_persister(Arc::clone(persister));
            }

            let recovered_claims = inbox.recover_orphaned_claims(now_ms)?;

            let (stop_handle, stop_signal) = AbortHandle::new();
            let (live_events_tx, _) = broadcast::channel(512);
            let remote_auth = options
                .remote_auth
                .clone()
                .unwrap_or_else(|| RemoteAuthService::new(inbox.store().clone()));
            let initial_remote_info = options.remote_gateway_info.clone();
            let initial_active_ws = options.active_ws.clone();
            let initial_interactive_sessions = options.interactive_sessions.clone();
            let initial_background_hubs = initial_interactive_sessions
                .as_ref()
                .map(|mgr| Arc::clone(mgr.background_hubs()))
                .unwrap_or_else(|| Arc::new(pi_coding::mux::BackgroundHubRegistry::new()));
            let state = Arc::new(EngineSharedState {
                started_at_ms: now_ms,
                last_ordinary_activity_ms: AtomicI64::new(now_ms),
                socket_path: sock_path,
                pairing,
                remote_auth,
                inbox,
                outbox,
                outbox_dispatcher,
                approvals,
                channel_driver,
                host,
                timer_ticker,
                options,
                remote_gateway_info: RwLock::new(initial_remote_info),
                active_ws: RwLock::new(initial_active_ws),
                interactive_sessions: RwLock::new(initial_interactive_sessions),
                reload_lock: tokio::sync::Mutex::new(()),
                wake_notify,
                live_events_tx,
                background_hubs: RwLock::new(initial_background_hubs),
                stop_handle,
                stop_signal,
            });

            Ok(BoundDaemonRuntime {
                listener,
                recovered_claims,
                state,
                socket_cleanup,
                daemon_dir,
            })
        }
    }
}

fn settle_signal_forward_claim_result(
    state: &EngineSharedState,
    claim: &InboxClaim,
    signal_policy: &SignalExecutionPolicy,
    result: Result<(), DaemonError>,
    finish_now: i64,
) -> Result<bool, DaemonError> {
    let Err(err) = result else {
        return Ok(true);
    };
    if err.is_fatal_storage() {
        return Err(err);
    }
    log_daemon_event(
        &state.options.log_writer,
        ChannelLogLevel::Warn,
        "daemon.signals",
        &format!(
            "failed forwarding signal batch for rule={}: {err}",
            signal_policy.rule_id
        ),
    );
    if matches!(err, DaemonError::InvalidInput(_)) {
        if let Err(complete_err) = state.inbox.complete_claim(&claim.claim_id, finish_now)
            && complete_err.is_fatal_storage()
        {
            return Err(complete_err);
        }
        Ok(true)
    } else {
        if let Err(release_err) = state
            .inbox
            .release_claim_for_recovery(&claim.claim_id, finish_now)
            && release_err.is_fatal_storage()
        {
            return Err(release_err);
        }
        Ok(false)
    }
}

fn handle_signal_forward_claim(
    state: &EngineSharedState,
    claim: &InboxClaim,
    policy: &SignalExecutionPolicy,
    now_ms: i64,
) -> Result<(), DaemonError> {
    let (title, body) = render_forwarded_signal_card(policy, &claim.envelopes);
    let target = match policy.output_target {
        SignalOutputTarget::OwnerDm => OutboxTarget::DefaultOwner,
        SignalOutputTarget::SourceThread => OutboxTarget::thread(policy.source_thread.clone()),
    };

    let mut request = OutboxEnqueueRequest::new(target, policy.forward_level, body);
    if let Some(title) = title {
        request = request.with_title(title);
    }
    if let Some(ref ckey) = policy.coalesce_key {
        request = request.with_topic_key(ckey.clone());
    }
    if policy.output_target == SignalOutputTarget::SourceThread
        && let Some(msg_id) = claim
            .envelopes
            .last()
            .and_then(|env| env.external_message_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        request = request.with_reply_to_message_id(msg_id.to_owned());
    }

    state.outbox.enqueue(request, now_ms)?;
    state.inbox.complete_claim(&claim.claim_id, now_ms)?;
    state.wake_notify.notify_one();

    log_daemon_event(
        &state.options.log_writer,
        ChannelLogLevel::Info,
        "daemon.signals",
        &format!(
            "forwarded {} signal(s) for rule={} level={:?} (0 LLM calls)",
            claim.envelopes.len(),
            policy.rule_id,
            policy.forward_level
        ),
    );
    Ok(())
}

const MAX_FORWARDED_BATCH_ITEMS: usize = 20;
const MAX_FORWARDED_ITEM_BODY_BYTES: usize = 2_048;

fn render_forwarded_signal_card(
    policy: &SignalExecutionPolicy,
    envelopes: &[InboundEnvelope],
) -> (Option<String>, String) {
    let source_display = policy
        .source_label
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            envelopes.iter().find_map(|env| match &env.kind {
                InboundKind::ObservedSignal { source_label, .. } => source_label
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
                _ => None,
            })
        })
        .unwrap_or_else(|| {
            format!(
                "{}:{}",
                policy.source_thread.channel_id, policy.source_thread.conversation_id
            )
        });

    let count = envelopes.len();
    let title = if count == 1 {
        match envelopes.first().map(|e| &e.kind) {
            Some(InboundKind::ObservedSignal {
                title: Some(sig_title),
                ..
            }) if !sig_title.trim().is_empty() => {
                Some(format!("[{}] {}", policy.rule_id, sig_title.trim()))
            }
            _ => Some(format!(
                "Signal forwarded: {} ({})",
                policy.rule_id, source_display
            )),
        }
    } else {
        Some(format!("[{}] {} coalesced signals", policy.rule_id, count))
    };

    let mut lines = vec![
        format!("- **Rule**: `{}`", policy.rule_id),
        format!(
            "- **Source**: {source_display} (`{}:{}`)",
            policy.source_thread.channel_id, policy.source_thread.conversation_id
        ),
    ];
    if let Some(ref ckey) = policy.coalesce_key {
        lines.push(format!("- **Group key**: `{ckey}`"));
    }
    if count > 1 {
        lines.push(format!("- **Coalesced**: {count} signals"));
    }

    if count == 0 {
        lines.push(String::new());
        lines.push("Signal rule triggered with an empty envelope batch.".to_owned());
        return (title, lines.join("\n"));
    }

    if count == 1 {
        let env = &envelopes[0];
        let sender = envelope_sender_display(env);
        lines.push(format!("- **Sender**: {sender}"));
        let (sig_title, sig_body) = extract_signal_title_and_body(env);
        if let Some(t) = sig_title {
            lines.push(String::new());
            lines.push(format!("### {t}"));
        } else {
            lines.push(String::new());
        }
        lines.push(truncate_utf8_snippet(
            &sig_body,
            MAX_FORWARDED_ITEM_BODY_BYTES,
        ));
        return (title, lines.join("\n"));
    }

    for (idx, env) in envelopes.iter().take(MAX_FORWARDED_BATCH_ITEMS).enumerate() {
        let sender = envelope_sender_display(env);
        let (sig_title, sig_body) = extract_signal_title_and_body(env);
        let heading = sig_title.unwrap_or_else(|| format!("From {sender}"));
        lines.push(String::new());
        lines.push(format!("### {}. {}", idx + 1, heading));
        if let Some(ref msg_id) = env
            .external_message_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            lines.push(format!("- **Sender**: {sender} (`{msg_id}`)"));
        } else {
            lines.push(format!("- **Sender**: {sender}"));
        }
        lines.push(truncate_utf8_snippet(
            &sig_body,
            MAX_FORWARDED_ITEM_BODY_BYTES,
        ));
    }
    if count > MAX_FORWARDED_BATCH_ITEMS {
        lines.push(String::new());
        lines.push(format!(
            "_(+{} additional signal(s) omitted)_",
            count - MAX_FORWARDED_BATCH_ITEMS
        ));
    }

    (title, lines.join("\n"))
}

fn envelope_sender_display(env: &InboundEnvelope) -> &str {
    env.sender
        .display_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(env.sender.external_user_id.as_str())
}

fn extract_signal_title_and_body(env: &InboundEnvelope) -> (Option<String>, String) {
    match &env.kind {
        InboundKind::ObservedSignal { title, body, .. } => {
            let clean_title = title
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            (clean_title, body.trim().to_owned())
        }
        other => (None, format!("{other:?}")),
    }
}

fn truncate_utf8_snippet(raw: &str, max_bytes: usize) -> String {
    let trimmed = raw.trim();
    if trimmed.len() <= max_bytes {
        return trimmed.to_owned();
    }
    let truncated = crate::memory::truncate_utf8_at_char_boundary(trimmed, max_bytes).trim_end();
    format!("{truncated}...")
}

fn update_max_timestamp(target: &AtomicI64, candidate_ms: i64) {
    let mut prev = target.load(Ordering::Acquire);
    while candidate_ms > prev {
        match target.compare_exchange_weak(prev, candidate_ms, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => break,
            Err(actual) => prev = actual,
        }
    }
}
