use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use pi_core::{
    AbortHandle, CustomMessageContent, CustomMessageInput, ToolCallId, ToolExecutionMode,
    ToolResult, ToolSpec,
};
use pi_plugin::{
    ActivityId, ActivitySnapshot, ActivityStatus, Command, CommandContext, CommandError,
    CommandOutcome, CommandSpec, FrameStyle, MessagePresentationContext, MessagePresenter,
    NoticeLevel, Presentation, SemanticColor, SendMessageOptions, SessionContext,
    SessionShutdownReason, StyleColor, Tool, ToolContext, ToolError, ToolUpdateSink, ViewBlock,
    ViewLine, ViewSpan, ViewStyle,
};
use pi_shell::DetachedShell;
use pi_tool_support::{execution, invalid, json_value, raw_json, require_str, spec};
use serde_json::{Value, json, value::RawValue};
use tokio::task::JoinHandle;

pub const DEFAULT_STARTUP_PROBE: Duration = Duration::from_millis(1_500);
pub const DEFAULT_MAX_CONCURRENT_BACKGROUND_TASKS: usize = 8;
const INITIAL_TAIL_MAX_LINES: usize = 20;
const INITIAL_TAIL_MAX_BYTES: usize = 2 * 1024;
const PREVIEW_TAIL_MAX_LINES: usize = 10;
const PREVIEW_TAIL_MAX_BYTES: usize = 1024;
const SETTLED_TAIL_MAX_LINES: usize = 30;
const SETTLED_TAIL_MAX_BYTES: usize = 4 * 1024;
const STOP_WAIT_TIMEOUT: Duration = Duration::from_secs(2);

/// Reserved completion dispatch abstraction so Phase 2 can route background completions into
/// `IsolatedSessionRegistry` (`SuspendKind::AwaitingExternal`) or `domains/daemon` Inbox signals
/// without rewriting `BackgroundShellRuntime`.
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

/// Read-only metadata snapshot of a managed background shell task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackgroundTaskSnapshot {
    pub id: String,
    pub linked_tool_call_id: ToolCallId,
    pub shell_kind: String,
    pub command: String,
    pub status: ActivityStatus,
    pub started_at_ms: u64,
    pub updated_at_ms: u64,
    pub output_path: PathBuf,
    pub preview_tail: String,
    pub exit_code: Option<i32>,
    pub timed_out: bool,
}

/// Registration receipt returned immediately when a foreground shell detaches into background.
#[derive(Debug, Clone)]
pub struct BackgroundTaskRegistration {
    pub task_id: String,
    pub output_path: PathBuf,
    pub initial_tail: String,
}

/// Detailed status payload returned by `shell_task(action: "status")`.
#[derive(Debug, Clone)]
pub struct BackgroundTaskStatus {
    pub snapshot: BackgroundTaskSnapshot,
    pub elapsed_secs: u64,
    pub tail: String,
}

#[derive(Clone)]
struct PendingNotification {
    message: CustomMessageInput,
    options: SendMessageOptions,
}

struct ManagedTask {
    seq: u64,
    snapshot: BackgroundTaskSnapshot,
    kill_handle: AbortHandle,
    suppressed_wakeup: bool,
    worker: Option<JoinHandle<()>>,
}

#[derive(Default)]
struct SessionBackgroundState {
    session_ctx: Option<SessionContext>,
    next_id: u64,
    reserved_slots: usize,
    tasks: BTreeMap<String, ManagedTask>,
    pending_notifications: Vec<PendingNotification>,
}

/// RAII capacity slot reservation preventing TOCTOU races between checking the concurrency cap
/// and registering a detached shell process.
pub struct SlotReservation {
    inner: Arc<RuntimeInner>,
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

struct RuntimeInner {
    sessions: Mutex<BTreeMap<String, SessionBackgroundState>>,
    dispatcher: Arc<dyn CompletionDispatcher>,
    startup_probe: Duration,
    max_concurrent: usize,
}

/// Generation-surviving owner of session-scoped background shell processes.
///
/// Owned by `ProductSessionFactory` as an `Arc<BackgroundShellRuntime>` (mirroring
/// `SubagentRuntime`) so `/reload` keeps running shells alive while `Quit`/`New`/`Resume`/`Fork`
/// cleanly terminates their process trees.
pub struct BackgroundShellRuntime {
    inner: Arc<RuntimeInner>,
}

impl std::fmt::Debug for BackgroundShellRuntime {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BackgroundShellRuntime")
            .field("startup_probe", &self.inner.startup_probe)
            .field("max_concurrent", &self.inner.max_concurrent)
            .finish()
    }
}

impl Default for BackgroundShellRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for BackgroundShellRuntime {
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
                if let Some(worker) = task.worker.take() {
                    worker.abort();
                }
            }
            entry.session_ctx = None;
        }
    }
}

impl BackgroundShellRuntime {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RuntimeInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher: Arc::new(UserSessionDispatcher),
                startup_probe: DEFAULT_STARTUP_PROBE,
                max_concurrent: DEFAULT_MAX_CONCURRENT_BACKGROUND_TASKS,
            }),
        }
    }

    pub fn with_startup_probe(self, startup_probe: Duration) -> Self {
        Self {
            inner: Arc::new(RuntimeInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher: Arc::clone(&self.inner.dispatcher),
                startup_probe,
                max_concurrent: self.inner.max_concurrent,
            }),
        }
    }

    pub fn with_max_concurrent(self, max_concurrent: usize) -> Self {
        Self {
            inner: Arc::new(RuntimeInner {
                sessions: Mutex::new(BTreeMap::new()),
                dispatcher: Arc::clone(&self.inner.dispatcher),
                startup_probe: self.inner.startup_probe,
                max_concurrent: max_concurrent.max(1),
            }),
        }
    }

    pub fn with_dispatcher(self, dispatcher: Arc<dyn CompletionDispatcher>) -> Self {
        Self {
            inner: Arc::new(RuntimeInner {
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
                "Background shell concurrency limit reached ({} active tasks). Stop an existing task with shell_task before starting another.",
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

    /// Binds a live generation's [`SessionContext`], republishes all retained background
    /// activities (for `/reload`), and flushes any completion notifications buffered during reload.
    pub async fn bind_session(&self, session_id: &str, session: SessionContext) {
        let (activities, pending) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = sessions.entry(session_id.to_string()).or_default();
            entry.session_ctx = Some(session.clone());
            let mut ordered: Vec<&ManagedTask> = entry.tasks.values().collect();
            ordered.sort_by_key(|task| task.seq);
            let activities: Vec<ActivitySnapshot> = ordered
                .into_iter()
                .map(|task| activity_snapshot(&task.snapshot))
                .collect();
            let pending = std::mem::take(&mut entry.pending_notifications);
            (activities, pending)
        };
        for activity in activities {
            let _ = session.publish_activity(activity);
        }
        for notification in pending {
            deliver_or_requeue(&self.inner, session_id, session.clone(), notification).await;
        }
    }

    /// Handles generation retirement: preserves tasks across `Reload`, terminates process trees
    /// and removes activities on `Quit | New | Resume | Fork`.
    pub async fn handle_session_shutdown(&self, session_id: &str, reason: SessionShutdownReason) {
        if reason == SessionShutdownReason::Reload {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = sessions.get_mut(session_id) {
                entry.session_ctx = None;
            }
            return;
        }

        let (session_ctx, activity_ids, handles) = {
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
                activity_ids.push(ActivityId::new(id.clone()));
                if let Some(worker) = task.worker.take() {
                    handles.push(worker);
                }
            }
            (entry.session_ctx.take(), activity_ids, handles)
        };

        for worker in handles {
            let _ = tokio::time::timeout(STOP_WAIT_TIMEOUT, worker).await;
        }
        if let Some(session) = session_ctx {
            for id in activity_ids {
                let _ = session.clear_activity(id);
            }
        }
    }

    /// Registers a freshly detached [`DetachedShell`] consuming an existing [`SlotReservation`],
    /// publishes its live [`ActivitySnapshot`], and spawns a worker task driving it to completion.
    #[allow(clippy::too_many_arguments)]
    pub fn register_detached(
        &self,
        session_id: &str,
        session: SessionContext,
        linked_tool_call_id: ToolCallId,
        shell_kind: &str,
        command: String,
        detached: Box<DetachedShell>,
        mut reservation: SlotReservation,
    ) -> BackgroundTaskRegistration {
        let now = unix_now_ms();
        let output_path = detached.output_path().to_path_buf();
        let raw_snapshot = detached.output_snapshot();
        let initial_tail = bound_tail(
            &raw_snapshot,
            INITIAL_TAIL_MAX_LINES,
            INITIAL_TAIL_MAX_BYTES,
        );
        let preview_tail = bound_tail(
            &raw_snapshot,
            PREVIEW_TAIL_MAX_LINES,
            PREVIEW_TAIL_MAX_BYTES,
        );
        let (kill_handle, cancel_signal) = AbortHandle::new();

        let (task_id, snapshot) = {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let entry = sessions.entry(session_id.to_string()).or_default();
            reservation.consumed = true;
            entry.reserved_slots = entry.reserved_slots.saturating_sub(1);
            if entry.session_ctx.is_none() {
                entry.session_ctx = Some(session.clone());
            }
            entry.next_id += 1;
            let seq = entry.next_id;
            let task_id = format!("bg-{seq}");
            let snapshot = BackgroundTaskSnapshot {
                id: task_id.clone(),
                linked_tool_call_id,
                shell_kind: shell_kind.to_string(),
                command,
                status: ActivityStatus::Running,
                started_at_ms: now
                    .saturating_sub(u64::try_from(detached.elapsed().as_millis()).unwrap_or(0)),
                updated_at_ms: now,
                output_path: output_path.clone(),
                preview_tail,
                exit_code: None,
                timed_out: false,
            };
            entry.tasks.insert(
                task_id.clone(),
                ManagedTask {
                    seq,
                    snapshot: snapshot.clone(),
                    kill_handle,
                    suppressed_wakeup: false,
                    worker: None,
                },
            );
            (task_id, snapshot)
        };

        let _ = session.publish_activity(activity_snapshot(&snapshot));

        let inner = Arc::clone(&self.inner);
        let worker_session_id = session_id.to_string();
        let worker_task_id = task_id.clone();
        let worker = tokio::spawn(async move {
            run_background_worker(
                inner,
                worker_session_id,
                worker_task_id,
                detached,
                cancel_signal,
            )
            .await;
        });

        {
            let mut sessions = self
                .inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = sessions.get_mut(session_id)
                && let Some(task) = entry.tasks.get_mut(&task_id)
            {
                task.worker = Some(worker);
            }
        }

        BackgroundTaskRegistration {
            task_id,
            output_path,
            initial_tail,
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
                let mut ordered: Vec<&ManagedTask> = entry.tasks.values().collect();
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

    /// Stops a running background shell task and suppresses any AI completion wakeup turn.
    pub async fn stop_task(&self, session_id: &str, task_id: &str) -> Result<bool, String> {
        let (kill_handle, worker) = {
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
            if let Some(session) = &entry.session_ctx {
                let _ = session.publish_activity(activity_snapshot(&task.snapshot));
            }
            (task.kill_handle.clone(), task.worker.take())
        };

        kill_handle.abort();
        if let Some(worker) = worker {
            let _ = tokio::time::timeout(STOP_WAIT_TIMEOUT, worker).await;
        }
        Ok(true)
    }
}

async fn deliver_or_requeue(
    inner: &Arc<RuntimeInner>,
    session_id: &str,
    session: SessionContext,
    notification: PendingNotification,
) {
    if inner
        .dispatcher
        .deliver_settled(
            session_id,
            &session,
            notification.message.clone(),
            notification.options.clone(),
        )
        .await
        .is_ok()
    {
        return;
    }

    // Delivery failed (commonly because `/reload` retired the cloned `SessionContext` mid-flight).
    // Re-lock: if the session still exists, either buffer while unbound or retry once against a
    // replacement generation bound during the race.
    let retry_session = {
        let mut sessions = inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = sessions.get_mut(session_id) else {
            return;
        };
        match entry.session_ctx.clone() {
            None => {
                entry.pending_notifications.push(notification);
                return;
            }
            Some(replacement) => replacement,
        }
    };

    if inner
        .dispatcher
        .deliver_settled(
            session_id,
            &retry_session,
            notification.message.clone(),
            notification.options.clone(),
        )
        .await
        .is_err()
    {
        let mut sessions = inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = sessions.get_mut(session_id)
            && entry.session_ctx.is_none()
        {
            entry.pending_notifications.push(notification);
        }
    }
}

async fn run_background_worker(
    inner: Arc<RuntimeInner>,
    session_id: String,
    task_id: String,
    detached: Box<DetachedShell>,
    cancel_signal: pi_core::AbortSignal,
) {
    let update_inner = Arc::clone(&inner);
    let update_session_id = session_id.clone();
    let update_task_id = task_id.clone();

    let outcome = detached
        .run_to_completion(cancel_signal, move |progress| {
            let preview = bound_tail(
                &progress.output_tail,
                PREVIEW_TAIL_MAX_LINES,
                PREVIEW_TAIL_MAX_BYTES,
            );
            let mut sessions = update_inner
                .sessions
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(entry) = sessions.get_mut(&update_session_id)
                && let Some(task) = entry.tasks.get_mut(&update_task_id)
            {
                let changed = task.snapshot.preview_tail != preview;
                task.snapshot.preview_tail = preview;
                task.snapshot.updated_at_ms = unix_now_ms();
                if changed && let Some(session) = &entry.session_ctx {
                    let _ = session.publish_activity(activity_snapshot(&task.snapshot));
                }
            }
        })
        .await;

    let now = unix_now_ms();
    let (status, exit_code, timed_out, final_tail_raw) = match outcome {
        Ok(result) => {
            let status = if result.cancelled {
                ActivityStatus::Interrupted
            } else if result.timed_out {
                ActivityStatus::TimedOut
            } else if result.exit_code == Some(0) {
                ActivityStatus::Completed
            } else {
                ActivityStatus::Failed
            };
            (status, result.exit_code, result.timed_out, result.output)
        }
        Err(error) => (ActivityStatus::Failed, None, false, error.to_string()),
    };

    let settled_tail = bound_tail(
        &final_tail_raw,
        SETTLED_TAIL_MAX_LINES,
        SETTLED_TAIL_MAX_BYTES,
    );
    let preview_tail = bound_tail(
        &final_tail_raw,
        PREVIEW_TAIL_MAX_LINES,
        PREVIEW_TAIL_MAX_BYTES,
    );

    let delivery = {
        let mut sessions = inner
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(entry) = sessions.get_mut(&session_id) else {
            return;
        };
        let Some(task) = entry.tasks.get_mut(&task_id) else {
            return;
        };
        task.snapshot.status = status;
        task.snapshot.exit_code = exit_code;
        task.snapshot.timed_out = timed_out;
        task.snapshot.updated_at_ms = now;
        if !preview_tail.is_empty() {
            task.snapshot.preview_tail = preview_tail;
        }
        let snap = task.snapshot.clone();
        let activity = activity_snapshot(&snap);
        if let Some(session) = &entry.session_ctx {
            let _ = session.publish_activity(activity);
        }
        if task.suppressed_wakeup {
            None
        } else {
            let notification = build_settled_notification(&snap, &settled_tail);
            match entry.session_ctx.clone() {
                Some(session) => Some((session, notification)),
                None => {
                    entry.pending_notifications.push(notification);
                    None
                }
            }
        }
    };

    if let Some((session, notification)) = delivery {
        deliver_or_requeue(&inner, &session_id, session, notification).await;
    }
}

fn build_settled_notification(
    snapshot: &BackgroundTaskSnapshot,
    tail: &str,
) -> PendingNotification {
    let elapsed_ms = snapshot
        .updated_at_ms
        .saturating_sub(snapshot.started_at_ms);
    let elapsed_display = format_elapsed_ms(elapsed_ms);
    let status_summary = match snapshot.status {
        ActivityStatus::Completed => "completed (exit code 0)".to_string(),
        ActivityStatus::TimedOut => "timed out".to_string(),
        ActivityStatus::Interrupted => "stopped".to_string(),
        _ => match snapshot.exit_code {
            Some(code) => format!("failed (exit code {code})"),
            None => "failed".to_string(),
        },
    };
    let short_cmd = truncate_single_line(&snapshot.command, 120);
    let mut text = format!(
        "Background {} task {} {} after {}.\nCommand: {}\nLog file: {}",
        snapshot.shell_kind,
        snapshot.id,
        status_summary,
        elapsed_display,
        short_cmd,
        snapshot.output_path.display()
    );
    if !tail.trim().is_empty() {
        text.push_str("\n\nRecent output (tail):\n");
        text.push_str(tail.trim_end());
    }
    let details = raw_json(json!({
        "taskId": snapshot.id,
        "shell": snapshot.shell_kind,
        "command": snapshot.command,
        "status": activity_status_wire(snapshot.status),
        "exitCode": snapshot.exit_code,
        "timedOut": snapshot.timed_out,
        "elapsedMs": elapsed_ms,
        "outputPath": snapshot.output_path,
        "previewTail": tail,
    }));
    PendingNotification {
        message: CustomMessageInput {
            custom_type: "shell_task_settled".into(),
            content: CustomMessageContent::Text(text),
            display: true,
            details: Some(details),
        },
        options: SendMessageOptions {
            trigger_turn: Some(true),
            deliver_as: None,
        },
    }
}

fn activity_snapshot(snapshot: &BackgroundTaskSnapshot) -> ActivitySnapshot {
    let short_cmd = truncate_single_line(&snapshot.command, 36);
    ActivitySnapshot {
        id: ActivityId::new(snapshot.id.clone()),
        parent_id: None,
        linked_tool_call_id: Some(snapshot.linked_tool_call_id.clone()),
        kind: "shell".to_string(),
        status: snapshot.status,
        status_bar_label: Some(format!("{}: {}", snapshot.id, short_cmd)),
        status_bar_compact_label: Some(snapshot.id.clone()),
        started_at_ms: Some(snapshot.started_at_ms),
        updated_at_ms: Some(snapshot.updated_at_ms),
        detail: Some(raw_json(json!({
            "taskId": snapshot.id,
            "shell": snapshot.shell_kind,
            "command": snapshot.command,
            "outputPath": snapshot.output_path,
            "previewTail": snapshot.preview_tail,
            "exitCode": snapshot.exit_code,
            "timedOut": snapshot.timed_out,
        }))),
    }
}

fn activity_status_wire(status: ActivityStatus) -> &'static str {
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

/// Compact management tool (`shell_task`) for listing, checking, or stopping session background
/// shell tasks.
pub struct ShellTaskTool {
    runtime: Arc<BackgroundShellRuntime>,
}

impl ShellTaskTool {
    pub fn new(runtime: Arc<BackgroundShellRuntime>) -> Self {
        Self { runtime }
    }
}

#[async_trait]
impl Tool for ShellTaskTool {
    fn spec(&self) -> ToolSpec {
        let mut tool = spec(
            "shell_task",
            "Inspect or stop background shell tasks in this session. Actions: `list` (show all background tasks), `status` (return live state, elapsed time, log file path, and recent output tail for `task_id`), `stop` (terminate a running `task_id`). Prefer reading `output_path` with `read` for deep log analysis; do not poll in a loop because completions notify you automatically.",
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
        tool.prompt_snippet =
            Some("List, inspect, or stop background shell tasks (`bg-1`, ...)".to_string());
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
                let tasks = self.runtime.list_tasks(&session_id);
                if tasks.is_empty() {
                    return Ok(ToolResult::text(
                        "No background shell tasks in this session.",
                    ));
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
                    let short = truncate_single_line(&task.command, 80);
                    lines.push(format!(
                        "{} [{}] ({}, {}) — {} | log: {}",
                        task.id,
                        activity_status_wire(task.status),
                        task.shell_kind,
                        elapsed,
                        short,
                        task.output_path.display()
                    ));
                    json_tasks.push(json!({
                        "taskId": task.id,
                        "shell": task.shell_kind,
                        "status": activity_status_wire(task.status),
                        "command": task.command,
                        "exitCode": task.exit_code,
                        "timedOut": task.timed_out,
                        "outputPath": task.output_path,
                    }));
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
                    .runtime
                    .task_status(&session_id, task_id, tail_lines)
                    .await
                else {
                    return Err(invalid(format!("Unknown background task `{task_id}`")));
                };
                let mut text = format!(
                    "Task {} ({}) — {} ({})\nCommand: {}\nLog file: {}",
                    status.snapshot.id,
                    status.snapshot.shell_kind,
                    activity_status_wire(status.snapshot.status),
                    format_elapsed_ms(status.elapsed_secs * 1_000),
                    truncate_single_line(&status.snapshot.command, 120),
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
                let mut result = ToolResult::text(text);
                result.details = Some(raw_json(json!({
                    "taskId": status.snapshot.id,
                    "status": activity_status_wire(status.snapshot.status),
                    "elapsedSecs": status.elapsed_secs,
                    "exitCode": status.snapshot.exit_code,
                    "timedOut": status.snapshot.timed_out,
                    "outputPath": status.snapshot.output_path,
                })));
                Ok(result)
            }
            "stop" => {
                let task_id = require_str(&input, "task_id")?;
                let stopped = self
                    .runtime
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
    runtime: Arc<BackgroundShellRuntime>,
    name: &'static str,
}

impl TasksCommand {
    pub fn new(runtime: Arc<BackgroundShellRuntime>, name: &'static str) -> Self {
        Self { runtime, name }
    }
}

#[async_trait]
impl Command for TasksCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: self.name.into(),
            description: "List, inspect logs of, or stop background shell tasks".into(),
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
                let tasks = self.runtime.list_tasks(&session_id);
                if tasks.is_empty() {
                    let _ = context
                        .ui
                        .notify(NoticeLevel::Info, "No background shell tasks.".to_string());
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
                                "{} [{}] {} ({})",
                                t.id,
                                activity_status_wire(t.status),
                                truncate_single_line(&t.command, 48),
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
                    .runtime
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
                let Some(status) = self.runtime.task_status(&session_id, task_id, 40).await else {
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

/// Presenter for `shell_task_settled` custom completion messages.
pub struct ShellTaskSettledPresenter;

impl MessagePresenter for ShellTaskSettledPresenter {
    fn matches_custom_type(&self, custom_type: &str) -> bool {
        custom_type == "shell_task_settled"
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

pub(crate) fn format_background_tool_result(
    reg: &BackgroundTaskRegistration,
    shell_kind: &str,
    command: &str,
) -> ToolResult {
    let mut text = format!(
        "Command moved to background as {} (still running).\nLog file: {}",
        reg.task_id,
        reg.output_path.display()
    );
    if !reg.initial_tail.trim().is_empty() {
        text.push_str("\n\nRecent output:\n");
        text.push_str(reg.initial_tail.trim_end());
    }
    text.push_str(&format!(
        "\n\nYou will be notified automatically when {} finishes. Do not poll with sleep; inspect the log file with read or use shell_task if the user asks for status or wants to stop it.",
        reg.task_id
    ));
    let mut result = ToolResult::text(text);
    result.details = Some(raw_json(json!({
        "background": true,
        "taskId": reg.task_id,
        "shell": shell_kind,
        "command": command,
        "status": "running",
        "outputPath": reg.output_path,
    })));
    result.structured_content = Some(raw_json(json!({
        "background": true,
        "task_id": reg.task_id,
        "status": "running",
        "output_path": reg.output_path,
        "output": reg.initial_tail,
    })));
    result
}

pub(crate) fn bound_tail(text: &str, max_lines: usize, max_bytes: usize) -> String {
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

async fn read_log_tail_async(path: PathBuf, max_lines: usize, max_bytes: usize) -> Option<String> {
    tokio::task::spawn_blocking(move || read_log_tail(&path, max_lines, max_bytes))
        .await
        .ok()
        .flatten()
}

fn read_log_tail(path: &Path, max_lines: usize, max_bytes: usize) -> Option<String> {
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

fn truncate_single_line(text: &str, max_chars: usize) -> String {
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

fn format_elapsed_ms(ms: u64) -> String {
    let secs = ms / 1_000;
    if secs < 60 {
        format!("{secs}s")
    } else {
        let mins = secs / 60;
        let rem = secs % 60;
        format!("{mins}m {rem}s")
    }
}

fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use pi_core::{AbortHandle, ContentBlock, DetachHandle, ToolCallId};
    use pi_plugin::{
        ActivityId, ActivitySnapshot, ActivityStatus, Command, CustomMessageInput,
        ModelsContextAccess, PluginContextEpoch, PluginContextError, PluginContextScope,
        SendMessageOptions, SessionContextAccess, SessionExecutionOrigin, SessionShutdownReason,
        Tool, ToolContext, ToolUpdateSink, UiContextAccess,
    };
    use serde_json::json;

    #[derive(Default)]
    struct MockSessionState {
        activities: Mutex<Vec<ActivitySnapshot>>,
        removed_activities: Mutex<Vec<ActivityId>>,
        sent_messages: Mutex<Vec<(CustomMessageInput, SendMessageOptions)>>,
        notices: Mutex<Vec<(NoticeLevel, String)>>,
        fail_send_message: AtomicBool,
        origin: Mutex<SessionExecutionOrigin>,
    }

    struct MockSessionAccess {
        id: String,
        state: Arc<MockSessionState>,
    }

    impl ModelsContextAccess for MockSessionAccess {
        fn model_selection(&self) -> Result<Option<pi_core::ModelSelection>, PluginContextError> {
            Ok(None)
        }

        fn thinking_level(&self) -> Result<Option<pi_core::ThinkingLevel>, PluginContextError> {
            Ok(None)
        }
    }
    impl UiContextAccess for MockSessionAccess {
        fn ui_notify(&self, level: NoticeLevel, message: String) -> Result<(), PluginContextError> {
            self.state.notices.lock().unwrap().push((level, message));
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl SessionContextAccess for MockSessionAccess {
        fn session_id(&self) -> Result<String, PluginContextError> {
            Ok(self.id.clone())
        }

        fn session_file(&self) -> Result<Option<PathBuf>, PluginContextError> {
            Ok(None)
        }

        fn execution_origin(&self) -> Result<SessionExecutionOrigin, PluginContextError> {
            Ok(*self.state.origin.lock().unwrap())
        }

        fn publish_activity(
            &self,
            _scope: PluginContextScope,
            activity: ActivitySnapshot,
        ) -> Result<(), PluginContextError> {
            self.state.activities.lock().unwrap().push(activity);
            Ok(())
        }

        fn clear_activity(
            &self,
            _scope: PluginContextScope,
            id: ActivityId,
        ) -> Result<(), PluginContextError> {
            self.state.removed_activities.lock().unwrap().push(id);
            Ok(())
        }

        async fn send_message(
            &self,
            message: CustomMessageInput,
            options: SendMessageOptions,
        ) -> Result<(), PluginContextError> {
            if self.state.fail_send_message.load(Ordering::Acquire) {
                return Err(PluginContextError::Unbound);
            }
            self.state
                .sent_messages
                .lock()
                .unwrap()
                .push((message, options));
            Ok(())
        }
    }

    struct BoundTestSession {
        _epoch: PluginContextEpoch,
        parts: pi_plugin::ContextParts,
        state: Arc<MockSessionState>,
    }

    fn mock_session(cwd: &Path, id: &str, origin: SessionExecutionOrigin) -> BoundTestSession {
        let state = Arc::new(MockSessionState {
            origin: Mutex::new(origin),
            ..Default::default()
        });
        let access: Arc<dyn pi_plugin::PluginContext> = Arc::new(MockSessionAccess {
            id: id.to_string(),
            state: Arc::clone(&state),
        });
        let env =
            pi_tool_support::workspace_environment(pi_tool_support::WorkspaceSpec::from_cwd(cwd));
        let epoch = PluginContextEpoch::with_env(access, env);
        let parts = epoch.context();
        BoundTestSession {
            _epoch: epoch,
            parts,
            state,
        }
    }

    fn bound_tool_context(
        bound: &BoundTestSession,
        abort_signal: pi_core::AbortSignal,
        detach_signal: pi_core::DetachSignal,
        nested: bool,
    ) -> ToolContext {
        ToolContext::with_plugin_context(abort_signal, bound.parts.clone())
            .with_detach_signal(detach_signal)
            .with_nested(nested)
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn background_true_fast_failure_returns_synchronously_without_spawning_task() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            Arc::new(BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(500)));
        let bound = mock_session(dir.path(), "sess-fast-fail", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-fast-fail", bound.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);

        let result = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-fast-fail"),
            pi_tool_support::raw_json(
                json!({"command":"echo boom >&2; exit 2", "background": true}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();

        assert!(result.is_error);
        assert!(bound.state.activities.lock().unwrap().is_empty());
        assert!(runtime.list_tasks("sess-fast-fail").is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn background_true_long_command_detaches_publishes_activity_and_pushes_bounded_completion()
     {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            Arc::new(BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(120)));
        let bound = mock_session(dir.path(), "sess-bg-long", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-bg-long", bound.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);

        let cmd = "sleep 0.25; i=0; while [ $i -lt 120 ]; do printf 'out-line-%03d-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\\n' $i; i=$((i+1)); done";
        let result = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-bg-long"),
            pi_tool_support::raw_json(json!({"command": cmd, "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();

        assert!(!result.is_error);
        let details: Value = serde_json::from_str(result.details.as_ref().unwrap().get()).unwrap();
        assert_eq!(details["taskId"], "bg-1");
        assert_eq!(details["background"], true);
        let log_path = details["outputPath"].as_str().unwrap().to_string();
        assert!(Path::new(&log_path).exists());

        for _ in 0..80 {
            if !bound.state.sent_messages.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let sent = bound.state.sent_messages.lock().unwrap().clone();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0.custom_type, "shell_task_settled");
        assert_eq!(sent[0].1.trigger_turn, Some(true));
        let body = match &sent[0].0.content {
            CustomMessageContent::Text(text) => text.clone(),
            _ => panic!("expected text content"),
        };
        assert!(body.contains("bg-1"));
        assert!(body.contains("out-line-119"));
        assert!(
            body.len() <= 5 * 1024,
            "notification must stay bounded: len={}",
            body.len()
        );
        let activities = bound.state.activities.lock().unwrap().clone();
        assert!(activities.iter().any(|a| {
            a.kind == "shell"
                && a.status == ActivityStatus::Running
                && a.linked_tool_call_id == Some(ToolCallId::new("call-bg-long"))
        }));
        assert!(
            activities
                .iter()
                .any(|a| a.kind == "shell" && a.status == ActivityStatus::Completed)
        );
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn mid_execution_detach_signal_moves_sync_command_to_background() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Arc::new(BackgroundShellRuntime::new());
        let bound = mock_session(dir.path(), "sess-detach", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-detach", bound.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let (detach_handle, detach_signal) = DetachHandle::new();
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, detach_signal, false);

        let trigger = detach_handle.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            trigger.detach();
        });

        let result = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-detach"),
            pi_tool_support::raw_json(
                json!({"command":"printf 'hello\\n'; sleep 0.35; printf 'bye\\n'"}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();

        assert!(!result.is_error);
        let details: Value = serde_json::from_str(result.details.as_ref().unwrap().get()).unwrap();
        assert_eq!(details["taskId"], "bg-1");
        let log_path = details["outputPath"].as_str().unwrap().to_string();

        let tool = ShellTaskTool::new(Arc::clone(&runtime));
        let status_ctx =
            bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let status_res = tool
            .execute(
                status_ctx,
                ToolCallId::new("call-status"),
                pi_tool_support::raw_json(json!({"action":"status","task_id":"bg-1"})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
        let status_text = match &status_res.content[0] {
            ContentBlock::Text(t) => t.text.as_str(),
            _ => "",
        };
        assert!(status_text.contains("bg-1"));

        for _ in 0..80 {
            if !bound.state.sent_messages.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(bound.state.sent_messages.lock().unwrap().len(), 1);
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn user_or_tool_stop_kills_process_tree_and_suppresses_ai_wakeup() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            Arc::new(BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(80)));
        let bound = mock_session(dir.path(), "sess-stop", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-stop", bound.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-stop-target"),
            pi_tool_support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let details: Value = serde_json::from_str(res.details.as_ref().unwrap().get()).unwrap();
        let log_path = details["outputPath"].as_str().unwrap().to_string();

        let cmd = TasksCommand::new(Arc::clone(&runtime), "tasks");
        assert_eq!(cmd.spec().name, "tasks");
        let stopped = runtime.stop_task("sess-stop", "bg-1").await.unwrap();
        assert!(stopped);
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(
            bound.state.sent_messages.lock().unwrap().is_empty(),
            "manual stop must suppress AI wakeup"
        );
        assert!(
            bound
                .state
                .activities
                .lock()
                .unwrap()
                .iter()
                .any(|a| a.id.as_str() == "bg-1" && a.status == ActivityStatus::Interrupted)
        );
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn reload_preserves_running_task_and_flushes_buffered_completion_after_rebind() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            Arc::new(BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(80)));
        let bound1 = mock_session(dir.path(), "sess-reload", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-reload", bound1.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let ctx = bound_tool_context(&bound1, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-reload"),
            pi_tool_support::raw_json(
                json!({"command":"sleep 0.25; echo reloaded-ok", "background": true}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let details: Value = serde_json::from_str(res.details.as_ref().unwrap().get()).unwrap();
        let log_path = details["outputPath"].as_str().unwrap().to_string();

        runtime
            .handle_session_shutdown("sess-reload", SessionShutdownReason::Reload)
            .await;
        tokio::time::sleep(Duration::from_millis(450)).await;
        assert!(bound1.state.sent_messages.lock().unwrap().is_empty());

        let bound2 = mock_session(dir.path(), "sess-reload", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-reload", bound2.parts.session.clone())
            .await;
        assert_eq!(bound2.state.sent_messages.lock().unwrap().len(), 1);
        assert_eq!(
            bound2.state.sent_messages.lock().unwrap()[0].0.custom_type,
            "shell_task_settled"
        );

        runtime
            .handle_session_shutdown("sess-reload", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn concurrency_cap_and_nested_or_non_user_guards_reject_background_true() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Arc::new(
            BackgroundShellRuntime::new()
                .with_startup_probe(Duration::from_millis(50))
                .with_max_concurrent(1),
        );
        let user_bound = mock_session(dir.path(), "sess-cap", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-cap", user_bound.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));

        let nested_ctx = bound_tool_context(
            &user_bound,
            AbortHandle::new().1,
            DetachHandle::new().1,
            true,
        );
        let nested_err = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            nested_ctx,
            ToolCallId::new("nested-bg"),
            pi_tool_support::raw_json(json!({"command":"sleep 5", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap_err();
        assert!(nested_err.to_string().contains("nested"));

        let sub_bound = mock_session(dir.path(), "sess-sub", SessionExecutionOrigin::Subagent);
        let sub_ctx = bound_tool_context(
            &sub_bound,
            AbortHandle::new().1,
            DetachHandle::new().1,
            false,
        );
        let sub_err = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            sub_ctx,
            ToolCallId::new("sub-bg"),
            pi_tool_support::raw_json(json!({"command":"sleep 5", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap_err();
        assert!(sub_err.to_string().contains("interactive user"));

        let first_ctx = bound_tool_context(
            &user_bound,
            AbortHandle::new().1,
            DetachHandle::new().1,
            false,
        );
        let first = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            first_ctx,
            ToolCallId::new("cap-1"),
            pi_tool_support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let log_path = serde_json::from_str::<Value>(first.details.as_ref().unwrap().get())
            .unwrap()["outputPath"]
            .as_str()
            .unwrap()
            .to_string();

        let second_ctx = bound_tool_context(
            &user_bound,
            AbortHandle::new().1,
            DetachHandle::new().1,
            false,
        );
        let cap_err = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            second_ctx,
            ToolCallId::new("cap-2"),
            pi_tool_support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap_err();
        assert!(cap_err.to_string().contains("limit"));

        runtime
            .handle_session_shutdown("sess-cap", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_runtime_kills_running_background_process_trees() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("child.pid");
        let bound = mock_session(dir.path(), "sess-drop", SessionExecutionOrigin::User);
        let log_path = {
            let runtime = Arc::new(
                BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(80)),
            );
            runtime
                .bind_session("sess-drop", bound.parts.session.clone())
                .await;
            let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
                .with_background_tasks(true, Arc::clone(&runtime));
            let ctx =
                bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
            let cmd = format!("sleep 30 & echo $! > {}; wait", pid_file.display());
            let res = crate::execute_shell_tool(
                &options,
                None,
                "bash",
                None,
                ctx,
                ToolCallId::new("call-drop"),
                pi_tool_support::raw_json(json!({"command": cmd, "background": true})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
            let log = serde_json::from_str::<Value>(res.details.as_ref().unwrap().get()).unwrap()
                ["outputPath"]
                .as_str()
                .unwrap()
                .to_string();
            // Wait for pid_file to appear before dropping runtime without session_shutdown.
            for _ in 0..40 {
                if std::fs::read_to_string(&pid_file)
                    .ok()
                    .and_then(|s| s.trim().parse::<i32>().ok())
                    .is_some()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            drop(options);
            drop(runtime);
            log
        };

        let pid = std::fs::read_to_string(&pid_file)
            .expect("child pid recorded")
            .trim()
            .parse::<i32>()
            .expect("valid pid");
        let mut alive = true;
        for _ in 0..40 {
            let status = std::process::Command::new("kill")
                .args(["-0", &pid.to_string()])
                .status();
            if !status.is_ok_and(|s| s.success()) {
                alive = false;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let _ = std::fs::remove_file(log_path);
        assert!(
            !alive,
            "dropping BackgroundShellRuntime must terminate managed process trees (pid {pid} still alive)"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn deliver_settled_failure_during_reload_requeues_and_delivers_after_rebind() {
        let dir = tempfile::tempdir().unwrap();
        let runtime =
            Arc::new(BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(80)));
        let bound1 = mock_session(dir.path(), "sess-race", SessionExecutionOrigin::User);
        // Simulate a retired/unbound generation whose send_message fails right as task finishes.
        bound1
            .state
            .fail_send_message
            .store(true, Ordering::Release);
        runtime
            .bind_session("sess-race", bound1.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let ctx = bound_tool_context(&bound1, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-race"),
            pi_tool_support::raw_json(
                json!({"command":"sleep 0.2; echo raced", "background": true}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let log_path = serde_json::from_str::<Value>(res.details.as_ref().unwrap().get()).unwrap()
            ["outputPath"]
            .as_str()
            .unwrap()
            .to_string();

        // Simulate reload unbinding right around task completion.
        runtime
            .handle_session_shutdown("sess-race", SessionShutdownReason::Reload)
            .await;
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert!(bound1.state.sent_messages.lock().unwrap().is_empty());

        // Rebind healthy generation: requeued notification must deliver cleanly!
        let bound2 = mock_session(dir.path(), "sess-race", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-race", bound2.parts.session.clone())
            .await;

        {
            let msgs = bound2.state.sent_messages.lock().unwrap();
            assert_eq!(
                msgs.len(),
                1,
                "requeued notification must deliver after rebind"
            );
            assert_eq!(msgs[0].0.custom_type, "shell_task_settled");
        }
        runtime
            .handle_session_shutdown("sess-race", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn capacity_full_ctrl_b_notifies_user_and_keeps_command_running_foreground() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Arc::new(
            BackgroundShellRuntime::new()
                .with_startup_probe(Duration::from_millis(80))
                .with_max_concurrent(1),
        );
        let bound = mock_session(dir.path(), "sess-cap-ctrlb", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-cap-ctrlb", bound.parts.session.clone())
            .await;

        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        // Fill the single slot.
        let ctx1 = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let first = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx1,
            ToolCallId::new("slot-1"),
            pi_tool_support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let log_path = serde_json::from_str::<Value>(first.details.as_ref().unwrap().get())
            .unwrap()["outputPath"]
            .as_str()
            .unwrap()
            .to_string();

        // Run a second command foreground and trigger Ctrl+B while capacity is full:
        // must warn user, NOT acknowledge detach, and let the command complete synchronously.
        let (detach_handle, detach_signal) = DetachHandle::new();
        let ctx2 = bound_tool_context(&bound, AbortHandle::new().1, detach_signal.clone(), false);
        let trigger = detach_handle.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            trigger.detach();
        });
        let second = crate::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx2,
            ToolCallId::new("slot-2"),
            pi_tool_support::raw_json(json!({"command":"sleep 0.25; echo finished_sync"})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        assert!(!second.is_error);
        assert!(
            !detach_signal.was_acknowledged(),
            "capacity-refused Ctrl+B must not acknowledge detach"
        );
        let text: String = second
            .content
            .iter()
            .filter_map(|b| match b {
                ContentBlock::Text(t) => Some(t.text.as_str()),
                _ => None,
            })
            .collect();
        assert!(
            text.contains("finished_sync"),
            "second command must finish cleanly foreground: {text}"
        );
        assert!(
            bound
                .state
                .notices
                .lock()
                .unwrap()
                .iter()
                .any(|(lvl, msg)| *lvl == NoticeLevel::Warning && msg.contains("limit")),
            "user must receive a Warning notice explaining the concurrency cap"
        );

        runtime
            .handle_session_shutdown("sess-cap-ctrlb", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn display_command_overrides_wrapper_and_read_log_tail_seeks_large_file() {
        let dir = tempfile::tempdir().unwrap();
        // Verify seek-based read_log_tail reads only the tail of a large file cleanly.
        let large_log = dir.path().join("large.log");
        let mut content = String::new();
        for i in 0..5_000 {
            content.push_str(&format!("line-{i:05}-padding-padding-padding\n"));
        }
        std::fs::write(&large_log, &content).unwrap();
        let tail = read_log_tail(&large_log, 5, 1024).expect("tail read");
        assert!(tail.contains("line-04999"));
        assert!(!tail.contains("line-00000"));
        assert_eq!(tail.lines().count(), 5);

        // Verify display_command overrides executed wrapper script in task metadata and activities.
        let runtime =
            Arc::new(BackgroundShellRuntime::new().with_startup_probe(Duration::from_millis(80)));
        let bound = mock_session(dir.path(), "sess-display", SessionExecutionOrigin::User);
        runtime
            .bind_session("sess-display", bound.parts.session.clone())
            .await;
        let options = crate::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&runtime));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::execute_shell_tool(
            &options,
            None,
            "powershell",
            Some("Get-Process"),
            ctx,
            ToolCallId::new("call-ps"),
            pi_tool_support::raw_json(json!({
                "command": "echo internal_wrapper_prefix; sleep 5",
                "background": true
            })),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let details: Value = serde_json::from_str(res.details.as_ref().unwrap().get()).unwrap();
        assert_eq!(details["command"], "Get-Process");
        let tasks = runtime.list_tasks("sess-display");
        assert_eq!(tasks[0].command, "Get-Process");
        let log_path = details["outputPath"].as_str().unwrap().to_string();
        runtime
            .handle_session_shutdown("sess-display", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }
}
