//! Unified session-scoped background task registry (`shell` and `codemode`),
//! AI control tool (`bg_task`), slash commands (`/tasks`, `/bg`), and completion presenter.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use pi_core::{
    AbortHandle, AbortSignal, CustomMessageContent, CustomMessageInput, PluginId, ToolCallId,
    ToolExecutionMode, ToolResult, ToolSpec,
};
use pi_plugin::{
    ActivityId, ActivitySnapshot, ActivityStatus, Command, CommandContext, CommandError,
    CommandOutcome, CommandSpec, FrameStyle, MessagePresentationContext, MessagePresenter,
    NoticeLevel, PluginError, Presentation, RegisterContext, ScopeContext, SemanticColor,
    SendMessageOptions, SessionContext, SessionPluginContext, SessionShutdownEvent,
    SessionShutdownReason, SessionStartEvent, StyleColor, Tool, ToolContext, ToolError,
    ToolUpdateSink, ViewBlock, ViewLine, ViewSpan, ViewStyle,
};
use serde_json::{Value, json, value::RawValue};
use tokio::task::JoinHandle;

use crate::support::{execution, invalid, json_value, raw_json, require_str, spec};

pub const DEFAULT_STARTUP_PROBE: Duration = Duration::from_millis(1_500);
pub const DEFAULT_MAX_CONCURRENT_BACKGROUND_TASKS: usize = 8;
pub const INITIAL_TAIL_MAX_LINES: usize = 20;
pub const INITIAL_TAIL_MAX_BYTES: usize = 2 * 1024;
pub const PREVIEW_TAIL_MAX_LINES: usize = 10;
pub const PREVIEW_TAIL_MAX_BYTES: usize = 1024;
pub const SETTLED_TAIL_MAX_LINES: usize = 30;
pub const SETTLED_TAIL_MAX_BYTES: usize = 4 * 1024;
pub const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
pub const BACKGROUND_TASK_SETTLED_CUSTOM_TYPE: &str = "background_task_settled";

/// Contract for a session-managed background task (`"shell"` or `"codemode"`).
pub trait ManagedBackgroundTask: Send + Sync {
    fn id(&self) -> &str;
    fn kind(&self) -> &str;
    fn output_path(&self) -> &Path;
    fn snapshot(&self) -> BackgroundTaskSnapshot;
    fn stop(&self, suppress_wakeup: bool);
}

/// Completion delivery seam so alternate hosts (e.g. isolated subagent registries or daemon
/// inboxes) can route settled notifications without rewriting [`BackgroundTaskRegistry`].
#[async_trait]
pub trait CompletionDispatcher: Send + Sync {
    async fn deliver_settled(
        &self,
        _session_id: &str,
        session: &SessionContext,
        message: CustomMessageInput,
        options: SendMessageOptions,
    ) -> Result<(), String>;
}

struct UserSessionDispatcher;

#[async_trait]
impl CompletionDispatcher for UserSessionDispatcher {
    async fn deliver_settled(
        &self,
        _session_id: &str,
        session: &SessionContext,
        message: CustomMessageInput,
        options: SendMessageOptions,
    ) -> Result<(), String> {
        session
            .send_message(message, options)
            .await
            .map_err(|error| error.to_string())
    }
}

/// Read-only metadata snapshot of a managed background task (`"shell"` or `"codemode"`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundTaskSnapshot {
    pub id: String,
    pub linked_tool_call_id: ToolCallId,
    /// Activity kind (`"shell"` or `"codemode"`).
    pub kind: String,
    /// Human-readable subtype (e.g. `"bash"`, `"powershell"`, `"codemode"`).
    pub subkind: String,
    /// Command line or script summary displayed in `/tasks`, `bg_task`, and notifications.
    pub summary: String,
    pub status: ActivityStatus,
    pub started_at_ms: u64,
    pub updated_at_ms: u64,
    pub output_path: PathBuf,
    pub preview_tail: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    /// Optional kind-specific JSON object merged into `ActivitySnapshot.detail` and `bg_task`.
    pub extra_detail: Option<Value>,
}

/// Parameters supplied when registering a newly detached background task.
#[derive(Debug, Clone)]
pub struct BackgroundTaskSpec {
    pub linked_tool_call_id: ToolCallId,
    pub kind: String,
    pub subkind: String,
    pub summary: String,
    pub started_at_ms: u64,
    pub output_path: PathBuf,
    pub initial_tail: String,
    pub preview_tail: String,
    pub extra_detail: Option<Value>,
}

/// Terminal outcome passed to [`BackgroundTaskHandle::finish`].
#[derive(Debug, Clone)]
pub struct BackgroundTaskOutcome {
    pub status: ActivityStatus,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
    pub preview_tail: String,
    pub settled_tail: String,
    pub extra_detail: Option<Value>,
    pub settled_summary_lines: Option<String>,
}

/// Registration receipt returned when a task detaches into background.
pub struct RegisteredBackgroundTask {
    pub task_id: String,
    pub output_path: PathBuf,
    pub initial_tail: String,
    pub cancel_signal: AbortSignal,
    pub handle: BackgroundTaskHandle,
}

/// Detailed status payload returned by `bg_task(action: "status")` and `/tasks log`.
#[derive(Debug, Clone)]
pub struct BackgroundTaskStatus {
    pub snapshot: BackgroundTaskSnapshot,
    pub elapsed_secs: u64,
    pub tail: String,
}

struct ManagedTaskEntry {
    seq: u64,
    snapshot: BackgroundTaskSnapshot,
    kill_handle: AbortHandle,
    suppressed_wakeup: bool,
    worker: Option<JoinHandle<()>>,
    scope_relay: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct SessionBackgroundState {
    scope: Option<ScopeContext>,
    fallback_session: Option<SessionContext>,
    next_id: u64,
    reserved_slots: usize,
    tasks: BTreeMap<String, ManagedTaskEntry>,
}

/// RAII capacity slot reservation preventing TOCTOU races between checking the concurrency cap
/// and registering a detached background task.
pub struct SlotReservation {
    inner: Arc<RegistryInner>,
    session_id: String,
    consumed: bool,
}

impl Drop for SlotReservation {
    fn drop(&mut self) {
        if self.consumed {
            return;
        }
        let mut sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = sessions.get_mut(&self.session_id) {
            entry.reserved_slots = entry.reserved_slots.saturating_sub(1);
        }
    }
}

struct RegistryInner {
    sessions: Mutex<BTreeMap<String, SessionBackgroundState>>,
    dispatcher: Arc<dyn CompletionDispatcher>,
    startup_probe: Duration,
    max_concurrent: usize,
}

/// Handle passed to a spawned background task worker (`shell` or `codemode`) to publish
/// live progress updates and settle its task cleanly across `/reload` boundaries.
#[derive(Clone)]
pub struct BackgroundTaskHandle {
    inner: Arc<RegistryInner>,
    session_id: String,
    task_id: String,
    kind: String,
    output_path: PathBuf,
    scope: Option<ScopeContext>,
}

impl BackgroundTaskHandle {
    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    pub fn session_id(&self) -> &str {
        &self.session_id
    }

    pub fn scope(&self) -> Option<&ScopeContext> {
        self.scope.as_ref()
    }

    /// Attaches the worker [`JoinHandle`] so `stop_task` and non-`Reload` shutdown can await
    /// bounded teardown.
    pub fn attach_worker(&self, worker: JoinHandle<()>) {
        let mut sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = sessions.get_mut(&self.session_id)
            && let Some(task) = entry.tasks.get_mut(&self.task_id)
        {
            task.worker = Some(worker);
        }
    }

    /// Resolves the live generation's [`SessionContext`] via `LiveRuntimeScope`, seamlessly
    /// waiting across `/reload` windows and returning `None` once the scope is closed.
    pub async fn resolve_live_session(&self) -> Option<SessionContext> {
        resolve_live_session(&self.inner, &self.session_id, self.scope.as_ref()).await
    }

    /// Updates the task snapshot and publishes the updated [`ActivitySnapshot`] to the live
    /// generation (waiting across `/reload` if needed).
    pub async fn update_progress(&self, preview_tail: Option<String>, extra_detail: Option<Value>) {
        let updated = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(entry) = sessions.get_mut(&self.session_id) else {
                return;
            };
            let Some(task) = entry.tasks.get_mut(&self.task_id) else {
                return;
            };
            let mut changed = false;
            if let Some(preview) = preview_tail
                && task.snapshot.preview_tail != preview
            {
                task.snapshot.preview_tail = preview;
                changed = true;
            }
            if let Some(detail) = extra_detail
                && task.snapshot.extra_detail.as_ref() != Some(&detail)
            {
                task.snapshot.extra_detail = Some(detail);
                changed = true;
            }
            if !changed {
                return;
            }
            task.snapshot.updated_at_ms = unix_now_ms();
            activity_snapshot(&task.snapshot)
        };
        if let Some(session) = self.resolve_live_session().await {
            let _ = session.publish_activity(updated);
        }
    }

    /// Synchronous best-effort progress update suitable for blocking/non-async callbacks
    /// (such as shell chunk readers).
    pub fn update_progress_best_effort(
        &self,
        preview_tail: Option<String>,
        extra_detail: Option<Value>,
    ) {
        let (updated, fallback) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(entry) = sessions.get_mut(&self.session_id) else {
                return;
            };
            let Some(task) = entry.tasks.get_mut(&self.task_id) else {
                return;
            };
            let mut changed = false;
            if let Some(preview) = preview_tail
                && task.snapshot.preview_tail != preview
            {
                task.snapshot.preview_tail = preview;
                changed = true;
            }
            if let Some(detail) = extra_detail
                && task.snapshot.extra_detail.as_ref() != Some(&detail)
            {
                task.snapshot.extra_detail = Some(detail);
                changed = true;
            }
            if !changed {
                return;
            }
            task.snapshot.updated_at_ms = unix_now_ms();
            (
                activity_snapshot(&task.snapshot),
                entry.fallback_session.clone(),
            )
        };

        if let Some(scope) = self.scope.clone() {
            if let Ok(handle) = tokio::runtime::Handle::try_current() {
                handle.spawn(async move {
                    if let Ok(parts) = scope.resolve_live().await {
                        let _ = parts.session.publish_activity(updated);
                    }
                });
            }
        } else if let Some(session) = fallback {
            let _ = session.publish_activity(updated);
        }
    }

    /// Marks the task settled, publishes its terminal [`ActivitySnapshot`], and dispatches a
    /// bounded `background_task_settled` completion message unless wakeup was suppressed.
    pub async fn finish(&self, outcome: BackgroundTaskOutcome) {
        let now = unix_now_ms();
        let (activity, notification) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(entry) = sessions.get_mut(&self.session_id) else {
                return;
            };
            let Some(task) = entry.tasks.get_mut(&self.task_id) else {
                return;
            };
            if let Some(relay) = task.scope_relay.take() {
                relay.abort();
            }
            task.snapshot.status = outcome.status;
            task.snapshot.exit_code = outcome.exit_code;
            task.snapshot.timed_out = outcome.timed_out;
            task.snapshot.updated_at_ms = now;
            if !outcome.preview_tail.is_empty() {
                task.snapshot.preview_tail = outcome.preview_tail;
            }
            if let Some(extra) = outcome.extra_detail {
                task.snapshot.extra_detail = Some(extra);
            }
            let snap = task.snapshot.clone();
            let suppressed_wakeup = task.suppressed_wakeup;
            let activity = activity_snapshot(&snap);
            let notification = if suppressed_wakeup {
                None
            } else {
                let mut remaining: Vec<(u64, String)> = entry
                    .tasks
                    .values()
                    .filter(|t| t.snapshot.status.is_in_flight())
                    .map(|t| (t.seq, t.snapshot.id.clone()))
                    .collect();
                remaining.sort_by_key(|(seq, _)| *seq);
                let remaining_running: Vec<String> =
                    remaining.into_iter().map(|(_, id)| id).collect();
                Some(build_settled_notification(
                    &snap,
                    &outcome.settled_tail,
                    outcome.settled_summary_lines.as_deref(),
                    &remaining_running,
                ))
            };
            (activity, notification)
        };

        let Some(session) = self.resolve_live_session().await else {
            return;
        };
        let _ = session.publish_activity(activity.clone());

        if let Some((message, options)) = notification {
            let delivered = self
                .inner
                .dispatcher
                .deliver_settled(&self.session_id, &session, message.clone(), options.clone())
                .await;
            if delivered.is_err()
                && let Some(scope) = self.scope.as_ref()
                && let Ok(parts) = scope.resolve_live().await
            {
                let _ = parts.session.publish_activity(activity);
                let _ = self
                    .inner
                    .dispatcher
                    .deliver_settled(&self.session_id, &parts.session, message, options)
                    .await;
            }
        }
    }
}

impl ManagedBackgroundTask for BackgroundTaskHandle {
    fn id(&self) -> &str {
        &self.task_id
    }

    fn kind(&self) -> &str {
        &self.kind
    }

    fn output_path(&self) -> &Path {
        &self.output_path
    }

    fn snapshot(&self) -> BackgroundTaskSnapshot {
        let sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        sessions
            .get(&self.session_id)
            .and_then(|entry| entry.tasks.get(&self.task_id))
            .map(|task| task.snapshot.clone())
            .unwrap_or_else(|| BackgroundTaskSnapshot {
                id: self.task_id.clone(),
                linked_tool_call_id: ToolCallId::new(""),
                kind: self.kind.clone(),
                subkind: self.kind.clone(),
                summary: String::new(),
                status: ActivityStatus::Interrupted,
                started_at_ms: 0,
                updated_at_ms: 0,
                output_path: self.output_path.clone(),
                preview_tail: String::new(),
                exit_code: None,
                timed_out: false,
                extra_detail: None,
            })
    }

    fn stop(&self, suppress_wakeup: bool) {
        let mut sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = sessions.get_mut(&self.session_id)
            && let Some(task) = entry.tasks.get_mut(&self.task_id)
        {
            if suppress_wakeup {
                task.suppressed_wakeup = true;
            }
            if task.snapshot.status.is_in_flight() {
                task.snapshot.status = ActivityStatus::Interrupting;
                task.snapshot.updated_at_ms = unix_now_ms();
            }
            task.kill_handle.abort();
        }
    }
}

/// Generation-surviving owner of session-scoped background tasks (`shell` and `codemode`).
///
/// Owned by `ProductSessionFactory` as an `Arc<BackgroundTaskRegistry>` so `/reload`
/// keeps running tasks alive via `LiveRuntimeScope` while `Quit`/`New`/`Resume`/`Fork`
/// cleanly terminates all active background work.
pub struct BackgroundTaskRegistry {
    inner: Arc<RegistryInner>,
}

impl std::fmt::Debug for BackgroundTaskRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BackgroundTaskRegistry")
            .field("startup_probe", &self.inner.startup_probe)
            .field("max_concurrent", &self.inner.max_concurrent)
            .finish()
    }
}

impl Default for BackgroundTaskRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for BackgroundTaskRegistry {
    fn drop(&mut self) {
        let mut sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (_, mut entry) in std::mem::take(&mut *sessions) {
            for (_, mut task) in entry.tasks {
                task.suppressed_wakeup = true;
                task.kill_handle.abort();
                if let Some(relay) = task.scope_relay.take() {
                    relay.abort();
                }
                if let Some(worker) = task.worker.take() {
                    worker.abort();
                }
            }
            entry.scope = None;
            entry.fallback_session = None;
        }
    }
}

impl BackgroundTaskRegistry {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher: Arc::new(UserSessionDispatcher),
                startup_probe: DEFAULT_STARTUP_PROBE,
                max_concurrent: DEFAULT_MAX_CONCURRENT_BACKGROUND_TASKS,
            }),
        }
    }

    pub fn with_startup_probe(self, startup_probe: Duration) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher: Arc::clone(&self.inner.dispatcher),
                startup_probe,
                max_concurrent: self.inner.max_concurrent,
            }),
        }
    }

    pub fn with_max_concurrent(self, max_concurrent: usize) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher: Arc::clone(&self.inner.dispatcher),
                startup_probe: self.inner.startup_probe,
                max_concurrent: max_concurrent.max(1),
            }),
        }
    }

    pub fn with_dispatcher(self, dispatcher: Arc<dyn CompletionDispatcher>) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher,
                startup_probe: self.inner.startup_probe,
                max_concurrent: self.inner.max_concurrent,
            }),
        }
    }

    pub fn startup_probe_duration(&self) -> Duration {
        self.inner.startup_probe
    }

    pub fn has_capacity(&self, session_id: &str) -> bool {
        let sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let active = sessions
            .get(session_id)
            .map(|state| {
                state
                    .tasks
                    .values()
                    .filter(|task| task.snapshot.status.is_in_flight())
                    .count()
                    + state.reserved_slots
            })
            .unwrap_or(0);
        active < self.inner.max_concurrent
    }

    pub fn try_reserve_slot(&self, session_id: &str) -> Result<SlotReservation, String> {
        let mut sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = sessions.entry(session_id.to_string()).or_default();
        let active = entry
            .tasks
            .values()
            .filter(|task| task.snapshot.status.is_in_flight())
            .count();
        if active + entry.reserved_slots >= self.inner.max_concurrent {
            return Err(format!(
                "Background task concurrency limit reached ({} active tasks). Stop an existing task with bg_task before starting another.",
                self.inner.max_concurrent
            ));
        }
        entry.reserved_slots += 1;
        Ok(SlotReservation {
            inner: Arc::clone(&self.inner),
            session_id: session_id.to_string(),
            consumed: false,
        })
    }

    /// Binds a live generation's [`SessionContext`]. When the host provides a
    /// [`ScopeContext`], `/reload` continuity and activity inheritance are handled
    /// natively by `LiveRuntimeScope`; otherwise falls back to direct session binding
    /// for standalone/mock test harnesses.
    pub fn bind_session(&self, session_id: &str, session: SessionContext) {
        let upgraded = session.upgrade_to_scope().ok();
        let fallback_activities = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = sessions.entry(session_id.to_string()).or_default();
            if let Some(scope) = upgraded {
                entry.scope = Some(scope);
                entry.fallback_session = None;
                Vec::new()
            } else {
                entry.fallback_session = Some(session.clone());
                let mut ordered: Vec<&ManagedTaskEntry> = entry.tasks.values().collect();
                ordered.sort_by_key(|task| task.seq);
                ordered
                    .into_iter()
                    .map(|task| activity_snapshot(&task.snapshot))
                    .collect()
            }
        };
        for activity in fallback_activities {
            let _ = session.publish_activity(activity);
        }
    }

    /// Handles generation retirement: preserves tasks across `Reload`, terminates task workers
    /// and clears state on `Quit | New | Resume | Fork`.
    pub async fn handle_session_shutdown(&self, session_id: &str, reason: SessionShutdownReason) {
        if reason == SessionShutdownReason::Reload {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = sessions.get_mut(session_id)
                && entry.scope.is_none()
            {
                entry.fallback_session = None;
            }
            return;
        }

        let (fallback_session, activity_ids, handles) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(mut entry) = sessions.remove(session_id) else {
                return;
            };
            let mut activity_ids = Vec::with_capacity(entry.tasks.len());
            let mut handles = Vec::new();
            for (id, task) in &mut entry.tasks {
                task.suppressed_wakeup = true;
                task.kill_handle.abort();
                if let Some(relay) = task.scope_relay.take() {
                    relay.abort();
                }
                activity_ids.push(ActivityId::new(id.clone()));
                if let Some(worker) = task.worker.take() {
                    handles.push(worker);
                }
            }
            (entry.fallback_session.take(), activity_ids, handles)
        };

        for worker in handles {
            let _ = tokio::time::timeout(STOP_WAIT_TIMEOUT, worker).await;
        }
        if let Some(session) = fallback_session {
            for id in activity_ids {
                let _ = session.clear_activity(id);
            }
        }
    }

    /// Registers a detached task consuming an existing [`SlotReservation`], publishes its
    /// initial [`ActivitySnapshot`], and returns a [`RegisteredBackgroundTask`] whose
    /// `cancel_signal` fires on manual/tool stop OR non-`Reload` scope close.
    pub fn register_task(
        &self,
        session_id: &str,
        session: &SessionContext,
        spec: BackgroundTaskSpec,
        mut reservation: SlotReservation,
    ) -> RegisteredBackgroundTask {
        let now = unix_now_ms();
        let upgraded_scope = session.upgrade_to_scope().ok();
        let (kill_handle, cancel_signal) = AbortHandle::new();

        let (task_id, snapshot, effective_scope) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = sessions.entry(session_id.to_string()).or_default();
            reservation.consumed = true;
            entry.reserved_slots = entry.reserved_slots.saturating_sub(1);

            if let Some(scope) = upgraded_scope {
                entry.scope = Some(scope);
                entry.fallback_session = None;
            } else if entry.scope.is_none() && entry.fallback_session.is_none() {
                entry.fallback_session = Some(session.clone());
            }
            let effective_scope = entry.scope.clone();

            let scope_relay = effective_scope.as_ref().and_then(|scope| {
                let scope_signal = scope.scope_signal();
                let relay_kill = kill_handle.clone();
                if scope_signal.is_aborted() {
                    relay_kill.abort();
                    return None;
                }
                tokio::runtime::Handle::try_current().ok().map(|rt| {
                    rt.spawn(async move {
                        scope_signal.wait().await;
                        relay_kill.abort();
                    })
                })
            });

            entry.next_id += 1;
            let seq = entry.next_id;
            let task_id = format!("bg-{seq}");
            let snapshot = BackgroundTaskSnapshot {
                id: task_id.clone(),
                linked_tool_call_id: spec.linked_tool_call_id,
                kind: spec.kind,
                subkind: spec.subkind,
                summary: spec.summary,
                status: ActivityStatus::Running,
                started_at_ms: spec.started_at_ms,
                updated_at_ms: now,
                output_path: spec.output_path.clone(),
                preview_tail: spec.preview_tail,
                exit_code: None,
                timed_out: false,
                extra_detail: spec.extra_detail,
            };
            entry.tasks.insert(
                task_id.clone(),
                ManagedTaskEntry {
                    seq,
                    snapshot: snapshot.clone(),
                    kill_handle,
                    suppressed_wakeup: false,
                    worker: None,
                    scope_relay,
                },
            );
            (task_id, snapshot, effective_scope)
        };

        let _ = session.publish_activity(activity_snapshot(&snapshot));

        let handle = BackgroundTaskHandle {
            inner: Arc::clone(&self.inner),
            session_id: session_id.to_string(),
            task_id: task_id.clone(),
            kind: snapshot.kind,
            output_path: spec.output_path.clone(),
            scope: effective_scope,
        };

        RegisteredBackgroundTask {
            task_id,
            output_path: spec.output_path,
            initial_tail: spec.initial_tail,
            cancel_signal,
            handle,
        }
    }

    pub fn list_tasks(&self, session_id: &str) -> Vec<BackgroundTaskSnapshot> {
        let sessions = self
            .inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        sessions
            .get(session_id)
            .map(|entry| {
                let mut ordered: Vec<&ManagedTaskEntry> = entry.tasks.values().collect();
                ordered.sort_by_key(|task| task.seq);
                ordered
                    .into_iter()
                    .map(|task| task.snapshot.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    pub async fn task_status(
        &self,
        session_id: &str,
        task_id: &str,
        tail_lines: usize,
    ) -> Option<BackgroundTaskStatus> {
        let snapshot = {
            let sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            sessions
                .get(session_id)?
                .tasks
                .get(task_id)?
                .snapshot
                .clone()
        };
        let end_ms = if snapshot.status.is_in_flight() {
            unix_now_ms()
        } else {
            snapshot.updated_at_ms
        };
        let elapsed_secs = end_ms.saturating_sub(snapshot.started_at_ms) / 1_000;
        let tail = read_log_tail_async(
            snapshot.output_path.clone(),
            tail_lines,
            SETTLED_TAIL_MAX_BYTES,
        )
        .await
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| snapshot.preview_tail.clone());
        Some(BackgroundTaskStatus {
            snapshot,
            elapsed_secs,
            tail,
        })
    }

    /// Stops a running background task and suppresses any AI completion wakeup turn.
    pub async fn stop_task(&self, session_id: &str, task_id: &str) -> Result<bool, String> {
        let (kill_handle, worker, interrupting_activity, scope, fallback) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(entry) = sessions.get_mut(session_id) else {
                return Err(format!("Unknown background task `{task_id}`"));
            };
            let Some(task) = entry.tasks.get_mut(task_id) else {
                return Err(format!("Unknown background task `{task_id}`"));
            };
            if !task.snapshot.status.is_in_flight() {
                return Ok(false);
            }
            task.suppressed_wakeup = true;
            task.snapshot.status = ActivityStatus::Interrupting;
            task.snapshot.updated_at_ms = unix_now_ms();
            if let Some(relay) = task.scope_relay.take() {
                relay.abort();
            }
            (
                task.kill_handle.clone(),
                task.worker.take(),
                activity_snapshot(&task.snapshot),
                entry.scope.clone(),
                entry.fallback_session.clone(),
            )
        };

        if let Some(scope) = scope {
            if let Ok(parts) = scope.resolve_live().await {
                let _ = parts.session.publish_activity(interrupting_activity);
            }
        } else if let Some(session) = fallback {
            let _ = session.publish_activity(interrupting_activity);
        }

        kill_handle.abort();
        if let Some(worker) = worker {
            let _ = tokio::time::timeout(STOP_WAIT_TIMEOUT, worker).await;
        }
        Ok(true)
    }
}

async fn resolve_live_session(
    inner: &Arc<RegistryInner>,
    session_id: &str,
    handle_scope: Option<&ScopeContext>,
) -> Option<SessionContext> {
    let (scope, fallback) = {
        let sessions = inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = sessions.get(session_id);
        let scope = entry
            .and_then(|e| e.scope.clone())
            .or_else(|| handle_scope.cloned());
        let fallback = entry.and_then(|e| e.fallback_session.clone());
        (scope, fallback)
    };
    if let Some(scope) = scope {
        return scope.resolve_live().await.ok().map(|parts| parts.session);
    }
    fallback
}

fn build_settled_notification(
    snapshot: &BackgroundTaskSnapshot,
    tail: &str,
    summary_lines: Option<&str>,
    remaining_running: &[String],
) -> (CustomMessageInput, SendMessageOptions) {
    let elapsed_ms = snapshot
        .updated_at_ms
        .saturating_sub(snapshot.started_at_ms);
    let elapsed_display = format_elapsed_ms(elapsed_ms);
    let status_summary = match snapshot.status {
        ActivityStatus::Completed => match snapshot.exit_code {
            Some(code) => format!("completed (exit code {code})"),
            None => "completed".to_string(),
        },
        ActivityStatus::TimedOut => "timed out".to_string(),
        ActivityStatus::Interrupted => "stopped".to_string(),
        _ => match snapshot.exit_code {
            Some(code) => format!("failed (exit code {code})"),
            None => "failed".to_string(),
        },
    };
    let short_summary = truncate_single_line(&snapshot.summary, 120);
    let subject_label = if snapshot.kind == "codemode" {
        "Script"
    } else {
        "Command"
    };
    let mut text = format!(
        "Background {} task {} {} after {}.\n{}: {}\nLog file: {}",
        snapshot.subkind,
        snapshot.id,
        status_summary,
        elapsed_display,
        subject_label,
        short_summary,
        snapshot.output_path.display()
    );
    if let Some(extra) = summary_lines
        && !extra.trim().is_empty()
    {
        text.push('\n');
        text.push_str(extra.trim());
    }
    if !remaining_running.is_empty() {
        let count = remaining_running.len();
        let noun = if count == 1 { "task" } else { "tasks" };
        text.push_str(&format!(
            "\nOther background {noun} still running ({count}): {}.",
            remaining_running.join(", ")
        ));
    }
    if !tail.trim().is_empty() {
        text.push_str("\n\nRecent output (tail):\n");
        text.push_str(tail.trim_end());
    }
    let mut detail_obj = json!({
        "taskId": snapshot.id,
        "kind": snapshot.kind,
        "subkind": snapshot.subkind,
        "command": snapshot.summary,
        "status": activity_status_wire(snapshot.status),
        "exitCode": snapshot.exit_code,
        "timedOut": snapshot.timed_out,
        "elapsedMs": elapsed_ms,
        "outputPath": snapshot.output_path,
        "previewTail": tail,
    });
    if !remaining_running.is_empty() {
        detail_obj["remainingRunning"] = json!(remaining_running);
    }
    if snapshot.kind == "shell" {
        detail_obj["shell"] = json!(snapshot.subkind);
    }
    if let (Some(map), Some(Value::Object(extra))) =
        (detail_obj.as_object_mut(), &snapshot.extra_detail)
    {
        for (k, v) in extra {
            map.insert(k.clone(), v.clone());
        }
    }
    let details = raw_json(detail_obj);
    (
        CustomMessageInput {
            custom_type: BACKGROUND_TASK_SETTLED_CUSTOM_TYPE.into(),
            content: CustomMessageContent::Text(text),
            display: true,
            details: Some(details),
        },
        SendMessageOptions {
            trigger_turn: Some(true),
            deliver_as: None,
        },
    )
}

pub fn activity_snapshot(snapshot: &BackgroundTaskSnapshot) -> ActivitySnapshot {
    let status_bar_label = if snapshot.kind == "codemode" {
        codemode_status_bar_label(snapshot)
    } else {
        let short_cmd = truncate_single_line(&snapshot.summary, 36);
        format!("{}: {}", snapshot.id, short_cmd)
    };
    let mut detail_obj = json!({
        "taskId": snapshot.id,
        "kind": snapshot.kind,
        "command": snapshot.summary,
        "outputPath": snapshot.output_path,
        "previewTail": snapshot.preview_tail,
        "exitCode": snapshot.exit_code,
        "timedOut": snapshot.timed_out,
    });
    if snapshot.kind == "shell" {
        detail_obj["shell"] = json!(snapshot.subkind);
    }
    if let (Some(map), Some(Value::Object(extra))) =
        (detail_obj.as_object_mut(), &snapshot.extra_detail)
    {
        for (k, v) in extra {
            map.insert(k.clone(), v.clone());
        }
    }
    ActivitySnapshot {
        id: ActivityId::new(snapshot.id.clone()),
        parent_id: None,
        linked_tool_call_id: Some(snapshot.linked_tool_call_id.clone()),
        kind: snapshot.kind.clone(),
        status: snapshot.status,
        status_bar_label: Some(status_bar_label),
        status_bar_compact_label: Some(snapshot.id.clone()),
        started_at_ms: Some(snapshot.started_at_ms),
        updated_at_ms: Some(snapshot.updated_at_ms),
        detail: Some(raw_json(detail_obj)),
    }
}

fn codemode_status_bar_label(snapshot: &BackgroundTaskSnapshot) -> String {
    let running = snapshot
        .extra_detail
        .as_ref()
        .and_then(|d| d.get("runningCalls"))
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_str);
    let completed = snapshot
        .extra_detail
        .as_ref()
        .and_then(|d| d.get("completedCalls"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let total = snapshot
        .extra_detail
        .as_ref()
        .and_then(|d| d.get("totalCalls"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    match (running, total > 0) {
        (Some(name), true) => format!(
            "{}: codemode ({name} · {completed}/{total} calls)",
            snapshot.id
        ),
        (Some(name), false) => format!("{}: codemode ({name})", snapshot.id),
        (None, true) => format!("{}: codemode ({completed}/{total} calls)", snapshot.id),
        (None, false) => format!("{}: codemode", snapshot.id),
    }
}

pub fn activity_status_wire(status: ActivityStatus) -> &'static str {
    match status {
        ActivityStatus::Queued => "queued",
        ActivityStatus::Starting => "starting",
        ActivityStatus::Running => "running",
        ActivityStatus::Suspending => "suspending",
        ActivityStatus::Suspended => "suspended",
        ActivityStatus::Interrupting => "interrupting",
        ActivityStatus::Completed => "completed",
        ActivityStatus::Failed => "failed",
        ActivityStatus::Interrupted => "interrupted",
        ActivityStatus::TimedOut => "timed_out",
    }
}

/// First-party plugin that registers `bg_task`, `/tasks`, `/bg`, `BackgroundTaskSettledPresenter`,
/// and session lifecycle binding for a shared [`BackgroundTaskRegistry`].
pub struct BackgroundTasksPlugin {
    registry: Arc<BackgroundTaskRegistry>,
}

impl BackgroundTasksPlugin {
    pub fn new(registry: Arc<BackgroundTaskRegistry>) -> Self {
        Self { registry }
    }
}

#[pi_plugin::plugin]
impl pi_plugin::Plugin for BackgroundTasksPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("background-tasks")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_tool(Arc::new(BackgroundTaskTool::new(Arc::clone(
            &self.registry,
        ))))?;
        context.register_command(Arc::new(TasksCommand::new(
            Arc::clone(&self.registry),
            "tasks",
        )))?;
        context.register_command(Arc::new(TasksCommand::new(
            Arc::clone(&self.registry),
            "bg",
        )))?;
        context.register_message_presenter(Arc::new(BackgroundTaskSettledPresenter));
        Ok(())
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        _event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        self.registry
            .bind_session(&context.identity().id, context.session.clone());
        Ok(())
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        self.registry
            .handle_session_shutdown(&context.identity().id, event.reason)
            .await;
        Ok(())
    }
}

/// Unified AI management tool (`bg_task`) for listing, inspecting, or stopping session
/// background tasks (`shell` and `codemode`).
pub struct BackgroundTaskTool {
    registry: Arc<BackgroundTaskRegistry>,
}

impl BackgroundTaskTool {
    pub fn new(registry: Arc<BackgroundTaskRegistry>) -> Self {
        Self { registry }
    }
}

#[async_trait]
impl Tool for BackgroundTaskTool {
    fn permission_profile(&self, args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        match crate::support::extract_raw_str_arg(args, "action").as_deref() {
            Some("stop") => pi_plugin::ToolPermissionProfile::owner_preauthorized_state()
                .with_rule_name("BgTask"),
            _ => pi_plugin::ToolPermissionProfile::read_only().with_rule_name("BgTask"),
        }
    }

    fn spec(&self) -> ToolSpec {
        let mut tool = spec(
            "bg_task",
            "Inspect or stop background tasks (shell commands or codemode scripts) in this session. Actions: `list` (show all background tasks), `status` (return live state, elapsed time, log file path, and recent output tail for `task_id`), `stop` (terminate a running `task_id`). Prefer reading `output_path` with `read` for deep log analysis; do not poll in a loop because completions notify you automatically.",
            json!({
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "enum": ["list", "status", "stop"],
                        "description": "Operation to perform"
                    },
                    "task_id": {
                        "type": "string",
                        "description": "Background task id (e.g. bg-1). Required for status and stop."
                    },
                    "tail_lines": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 200,
                        "description": "Number of trailing log lines to return for status (default 40)."
                    }
                },
                "required": ["action"],
                "additionalProperties": false
            }),
        );
        tool.execution_mode = ToolExecutionMode::Parallel;
        tool.prompt_snippet = Some(
            "List, inspect, or stop background tasks (`bg-1`, ...) for shell and codemode"
                .to_string(),
        );
        tool
    }

    async fn execute(
        &self,
        context: ToolContext,
        _id: ToolCallId,
        input: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let input = json_value(&input)?;
        let action = require_str(&input, "action")?;
        let session_id = context
            .session
            .id()
            .map_err(|error| execution(format!("session unavailable: {error}")))?;
        match action {
            "list" => {
                let tasks = self.registry.list_tasks(&session_id);
                if tasks.is_empty() {
                    return Ok(ToolResult::text("No background tasks in this session."));
                }
                let now = unix_now_ms();
                let mut lines = Vec::with_capacity(tasks.len());
                let mut json_tasks = Vec::with_capacity(tasks.len());
                for task in &tasks {
                    let end = if task.status.is_in_flight() {
                        now
                    } else {
                        task.updated_at_ms
                    };
                    let elapsed = format_elapsed_ms(end.saturating_sub(task.started_at_ms));
                    let short = truncate_single_line(&task.summary, 80);
                    lines.push(format!(
                        "{} [{}] ({}, {}) — {} | log: {}",
                        task.id,
                        activity_status_wire(task.status),
                        task.subkind,
                        elapsed,
                        short,
                        task.output_path.display()
                    ));
                    let mut entry = json!({
                        "taskId": task.id,
                        "kind": task.kind,
                        "subkind": task.subkind,
                        "status": activity_status_wire(task.status),
                        "command": task.summary,
                        "exitCode": task.exit_code,
                        "timedOut": task.timed_out,
                        "outputPath": task.output_path,
                    });
                    if task.kind == "shell" {
                        entry["shell"] = json!(task.subkind);
                    }
                    json_tasks.push(entry);
                }
                let mut result = ToolResult::text(lines.join("\n"));
                result.details = Some(raw_json(json!({ "tasks": json_tasks })));
                Ok(result)
            }
            "status" => {
                let task_id = require_str(&input, "task_id")?;
                let tail_lines = input
                    .get("tail_lines")
                    .and_then(Value::as_u64)
                    .map(|n| n.clamp(1, 200) as usize)
                    .unwrap_or(40);
                let Some(status) = self
                    .registry
                    .task_status(&session_id, task_id, tail_lines)
                    .await
                else {
                    return Err(invalid(format!("Unknown background task `{task_id}`")));
                };
                let subject_label = if status.snapshot.kind == "codemode" {
                    "Script"
                } else {
                    "Command"
                };
                let mut text = format!(
                    "Task {} ({}) — {} ({})\n{}: {}\nLog file: {}",
                    status.snapshot.id,
                    status.snapshot.subkind,
                    activity_status_wire(status.snapshot.status),
                    format_elapsed_ms(status.elapsed_secs * 1_000),
                    subject_label,
                    truncate_single_line(&status.snapshot.summary, 120),
                    status.snapshot.output_path.display(),
                );
                if let Some(code) = status.snapshot.exit_code {
                    text.push_str(&format!("\nExit code: {code}"));
                }
                if !status.tail.trim().is_empty() {
                    text.push_str("\n\nRecent output:\n");
                    text.push_str(status.tail.trim_end());
                } else {
                    text.push_str("\n\n(no output yet)");
                }
                let mut details = json!({
                    "taskId": status.snapshot.id,
                    "kind": status.snapshot.kind,
                    "subkind": status.snapshot.subkind,
                    "status": activity_status_wire(status.snapshot.status),
                    "elapsedSecs": status.elapsed_secs,
                    "exitCode": status.snapshot.exit_code,
                    "timedOut": status.snapshot.timed_out,
                    "outputPath": status.snapshot.output_path,
                });
                if let (Some(map), Some(Value::Object(extra))) =
                    (details.as_object_mut(), &status.snapshot.extra_detail)
                {
                    for (k, v) in extra {
                        map.insert(k.clone(), v.clone());
                    }
                }
                let mut result = ToolResult::text(text);
                result.details = Some(raw_json(details));
                Ok(result)
            }
            "stop" => {
                let task_id = require_str(&input, "task_id")?;
                let stopped = self
                    .registry
                    .stop_task(&session_id, task_id)
                    .await
                    .map_err(invalid)?;
                let message = if stopped {
                    format!("Stopped background task {task_id}.")
                } else {
                    format!("Background task {task_id} is already finished.")
                };
                let mut result = ToolResult::text(message);
                result.details = Some(raw_json(json!({
                    "taskId": task_id,
                    "stopped": stopped,
                })));
                Ok(result)
            }
            other => Err(invalid(format!(
                "Invalid action `{other}`: expected one of list, status, stop"
            ))),
        }
    }
}

/// Zero-token slash command (`/tasks` and `/bg` alias) for user & Starline popover control.
pub struct TasksCommand {
    registry: Arc<BackgroundTaskRegistry>,
    name: &'static str,
}

impl TasksCommand {
    pub fn new(registry: Arc<BackgroundTaskRegistry>, name: &'static str) -> Self {
        Self { registry, name }
    }
}

#[async_trait]
impl Command for TasksCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: self.name.into(),
            description: "List, inspect logs of, or stop background tasks".into(),
            argument_hint: Some("[list | stop <id> | log <id>]".into()),
        }
    }

    async fn execute(
        &self,
        context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        let session_id = context.session.id()?;
        let parts: Vec<&str> = arguments.split_whitespace().collect();
        match parts.as_slice() {
            [] | ["list"] => {
                let tasks = self.registry.list_tasks(&session_id);
                if tasks.is_empty() {
                    let _ = context
                        .ui
                        .notify(NoticeLevel::Info, "No background tasks.".to_string());
                } else {
                    let now = unix_now_ms();
                    let summary = tasks
                        .iter()
                        .map(|t| {
                            let end = if t.status.is_in_flight() {
                                now
                            } else {
                                t.updated_at_ms
                            };
                            format!(
                                "{} [{}] ({}) {} ({})",
                                t.id,
                                activity_status_wire(t.status),
                                t.subkind,
                                truncate_single_line(&t.summary, 48),
                                format_elapsed_ms(end.saturating_sub(t.started_at_ms))
                            )
                        })
                        .collect::<Vec<_>>()
                        .join("\n");
                    let _ = context.ui.notify(NoticeLevel::Info, summary);
                }
                Ok(CommandOutcome::Handled)
            }
            ["stop", task_id] => {
                let stopped = self
                    .registry
                    .stop_task(&session_id, task_id)
                    .await
                    .map_err(CommandError::InvalidArguments)?;
                let msg = if stopped {
                    format!("Stopped background task {task_id}")
                } else {
                    format!("Background task {task_id} is already finished")
                };
                let _ = context.ui.notify(NoticeLevel::Info, msg);
                Ok(CommandOutcome::Handled)
            }
            ["log", task_id] => {
                let Some(status) = self.registry.task_status(&session_id, task_id, 40).await else {
                    return Err(CommandError::InvalidArguments(format!(
                        "Unknown background task `{task_id}`"
                    )));
                };
                let mut msg = format!(
                    "{} [{}] ({}) · {}",
                    status.snapshot.id,
                    activity_status_wire(status.snapshot.status),
                    format_elapsed_ms(status.elapsed_secs * 1_000),
                    status.snapshot.output_path.display()
                );
                if !status.tail.trim().is_empty() {
                    msg.push('\n');
                    msg.push_str(status.tail.trim_end());
                }
                let _ = context.ui.notify(NoticeLevel::Info, msg);
                Ok(CommandOutcome::Handled)
            }
            _ => Err(CommandError::InvalidArguments(format!(
                "Usage: /{} [list | stop <id> | log <id>]",
                self.name
            ))),
        }
    }
}

/// Presenter for `background_task_settled` custom completion messages (`shell` and `codemode`).
pub struct BackgroundTaskSettledPresenter;

impl MessagePresenter for BackgroundTaskSettledPresenter {
    fn matches_custom_type(&self, custom_type: &str) -> bool {
        custom_type == BACKGROUND_TASK_SETTLED_CUSTOM_TYPE
    }

    fn present_custom_message(
        &self,
        ctx: &MessagePresentationContext<'_>,
        _next: &dyn Fn() -> Option<Presentation>,
    ) -> Option<Presentation> {
        let details = ctx.details();
        let task_id = details
            .and_then(|d| d.get("taskId"))
            .and_then(Value::as_str)
            .unwrap_or("bg");
        let subkind = details
            .and_then(|d| d.get("subkind"))
            .and_then(Value::as_str);
        let status = details
            .and_then(|d| d.get("status"))
            .and_then(Value::as_str)
            .unwrap_or("completed");
        let command = details
            .and_then(|d| d.get("command"))
            .and_then(Value::as_str)
            .unwrap_or("");
        let elapsed = details
            .and_then(|d| d.get("elapsedMs"))
            .and_then(Value::as_u64)
            .map(format_elapsed_ms);
        let output_path = details
            .and_then(|d| d.get("outputPath"))
            .and_then(Value::as_str);
        let preview_tail = details
            .and_then(|d| d.get("previewTail"))
            .and_then(Value::as_str)
            .unwrap_or("");

        let (badge_color, bg_color) = match status {
            "completed" => (SemanticColor::Success, SemanticColor::ToolSuccessBg),
            "timed_out" | "failed" => (SemanticColor::Error, SemanticColor::ToolErrorBg),
            _ => (SemanticColor::Warning, SemanticColor::CustomMessageBg),
        };

        let mut header_spans = vec![
            ViewSpan::styled(
                format!("{task_id} "),
                ViewStyle::semantic(SemanticColor::ToolTitle).bold(),
            ),
            ViewSpan::styled(status.to_string(), ViewStyle::semantic(badge_color)),
        ];
        if let Some(subkind) = subkind {
            header_spans.push(ViewSpan::styled(
                format!(" · {subkind}"),
                ViewStyle::semantic(SemanticColor::Muted),
            ));
        }
        if let Some(elapsed) = elapsed {
            header_spans.push(ViewSpan::styled(
                format!(" · {elapsed}"),
                ViewStyle::semantic(SemanticColor::Muted),
            ));
        }
        if !command.is_empty() {
            header_spans.push(ViewSpan::styled(
                format!(" · {}", truncate_single_line(command, 60)),
                ViewStyle::semantic(SemanticColor::Muted),
            ));
        }

        let mut body = Vec::new();
        if !preview_tail.trim().is_empty() {
            body.push(ViewBlock::Paragraph {
                text: preview_tail.trim().to_string(),
                style: ViewStyle::semantic(SemanticColor::ToolOutput),
                max_lines: (!ctx.expanded).then_some(5),
                tail: !ctx.expanded,
            });
        }
        if let Some(path) = output_path {
            body.push(ViewBlock::Line(ViewLine::new(vec![ViewSpan::styled(
                format!("Log: {path}"),
                ViewStyle::semantic(SemanticColor::Dim),
            )])));
        }

        Some(Presentation {
            frame: FrameStyle::Boxed {
                bg: Some(StyleColor::semantic(bg_color)),
            },
            icon: None,
            header: ViewLine::new(header_spans),
            body,
            footer: None,
            collapsible: true,
        })
    }
}

pub fn bound_tail(text: &str, max_lines: usize, max_bytes: usize) -> String {
    if text.is_empty() || max_lines == 0 || max_bytes == 0 {
        return String::new();
    }
    let normalized = text.replace('\r', "");
    let lines: Vec<&str> = normalized.lines().collect();
    let line_slice = if lines.len() > max_lines {
        &lines[lines.len() - max_lines..]
    } else {
        &lines[..]
    };
    let joined = line_slice.join("\n");
    if joined.len() <= max_bytes {
        return joined;
    }
    let mut start = joined.len() - max_bytes;
    while start < joined.len() && !joined.is_char_boundary(start) {
        start += 1;
    }
    joined[start..].to_string()
}

pub async fn read_log_tail_async(
    path: PathBuf,
    max_lines: usize,
    max_bytes: usize,
) -> Option<String> {
    tokio::task::spawn_blocking(move || read_log_tail(&path, max_lines, max_bytes))
        .await
        .ok()
        .flatten()
}

pub fn read_log_tail(path: &Path, max_lines: usize, max_bytes: usize) -> Option<String> {
    let mut file = std::fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let window = u64::try_from(max_bytes.saturating_mul(4).max(4096)).unwrap_or(u64::MAX);
    let to_read = if len > window {
        file.seek(SeekFrom::End(-(window as i64))).ok()?;
        window as usize
    } else {
        len as usize
    };
    let mut bytes = Vec::with_capacity(to_read);
    file.take(to_read as u64).read_to_end(&mut bytes).ok()?;
    let mut start = 0usize;
    if len > window {
        while start < bytes.len() && (bytes[start] & 0xc0) == 0x80 {
            start += 1;
        }
    }
    let text = String::from_utf8_lossy(&bytes[start..]);
    Some(bound_tail(&text, max_lines, max_bytes))
}

pub fn truncate_single_line(text: &str, max_chars: usize) -> String {
    let single: String = text
        .chars()
        .map(|ch| {
            if matches!(ch, '\r' | '\n' | '\t') {
                ' '
            } else {
                ch
            }
        })
        .collect();
    let trimmed = single.trim();
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_string();
    }
    let prefix: String = trimmed.chars().take(max_chars.saturating_sub(1)).collect();
    format!("{prefix}…")
}

pub fn format_elapsed_ms(ms: u64) -> String {
    let secs = ms / 1_000;
    if secs < 60 {
        format!("{secs}s")
    } else {
        let mins = secs / 60;
        let rem = secs % 60;
        format!("{mins}m {rem}s")
    }
}

pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settled_notification_includes_remaining_running_tasks_when_present() {
        let snapshot = BackgroundTaskSnapshot {
            id: "bg-4".into(),
            linked_tool_call_id: ToolCallId::new("tc-4"),
            kind: "shell".into(),
            subkind: "bash".into(),
            summary: "python3 analyze.py".into(),
            status: ActivityStatus::Completed,
            started_at_ms: 1_000,
            updated_at_ms: 40_000,
            output_path: PathBuf::from("/tmp/pi-bash-4.log"),
            preview_tail: "ok".into(),
            exit_code: Some(0),
            timed_out: false,
            extra_detail: None,
        };
        let remaining = vec!["bg-5".to_string(), "bg-6".to_string()];
        let (msg, _) = build_settled_notification(&snapshot, "ok", None, &remaining);
        let CustomMessageContent::Text(text) = msg.content else {
            panic!("expected text content");
        };
        assert!(
            text.contains("Other background tasks still running (2): bg-5, bg-6."),
            "missing remaining-tasks note in text: {text}"
        );
        let details: Value = serde_json::from_str(msg.details.unwrap().get()).unwrap();
        assert_eq!(details["remainingRunning"], json!(["bg-5", "bg-6"]));

        let (solo_msg, _) = build_settled_notification(&snapshot, "ok", None, &[]);
        let CustomMessageContent::Text(solo_text) = solo_msg.content else {
            panic!("expected text content");
        };
        assert!(!solo_text.contains("still running"));
        let solo_details: Value = serde_json::from_str(solo_msg.details.unwrap().get()).unwrap();
        assert!(solo_details.get("remainingRunning").is_none());
    }
}
