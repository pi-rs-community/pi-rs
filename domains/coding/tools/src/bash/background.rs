//! Shell-specific worker adapter integrating `pi_shell::DetachedShell` with the unified
//! [`crate::support::background::BackgroundTaskRegistry`].

use std::path::PathBuf;
use std::sync::Arc;

use crate::support::background::{
    BackgroundTaskOutcome, BackgroundTaskRegistry, BackgroundTaskSpec, INITIAL_TAIL_MAX_BYTES,
    INITIAL_TAIL_MAX_LINES, PREVIEW_TAIL_MAX_BYTES, PREVIEW_TAIL_MAX_LINES, SETTLED_TAIL_MAX_BYTES,
    SETTLED_TAIL_MAX_LINES, SlotReservation, bound_tail, unix_now_ms,
};
use crate::support::raw_json;
use pi_contract::{ActivityStatus, SessionContext};
use pi_core::{ToolCallId, ToolResult};
use pi_shell::DetachedShell;
use serde_json::json;

/// Registration receipt returned immediately when a foreground shell detaches into background.
#[derive(Debug, Clone)]
pub struct BackgroundTaskRegistration {
    pub task_id: String,
    pub output_path: PathBuf,
    pub initial_tail: String,
}

/// Registers a freshly detached [`DetachedShell`] into the shared [`BackgroundTaskRegistry`],
/// consuming an existing [`SlotReservation`], publishing its live `ActivitySnapshot`, and
/// spawning a worker task driving it to completion.
#[allow(clippy::too_many_arguments)]
pub fn register_detached_shell(
    registry: &Arc<BackgroundTaskRegistry>,
    session_id: &str,
    session: &SessionContext,
    linked_tool_call_id: ToolCallId,
    shell_kind: &str,
    command: String,
    detached: Box<DetachedShell>,
    reservation: SlotReservation,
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
    let started_at_ms =
        now.saturating_sub(u64::try_from(detached.elapsed().as_millis()).unwrap_or(0));

    let registered = registry.register_task(
        session_id,
        session,
        BackgroundTaskSpec {
            linked_tool_call_id,
            kind: "shell".to_string(),
            subkind: shell_kind.to_string(),
            summary: command,
            started_at_ms,
            output_path,
            initial_tail,
            preview_tail,
            extra_detail: None,
        },
        reservation,
    );

    let handle = registered.handle.clone();
    let cancel_signal = registered.cancel_signal;
    let worker = tokio::spawn(async move {
        let progress_handle = handle.clone();
        let outcome = detached
            .run_to_completion(cancel_signal, move |progress| {
                let preview = bound_tail(
                    &progress.output_tail,
                    PREVIEW_TAIL_MAX_LINES,
                    PREVIEW_TAIL_MAX_BYTES,
                );
                progress_handle.update_progress_best_effort(Some(preview), None);
            })
            .await;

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

        handle
            .finish(BackgroundTaskOutcome {
                status,
                exit_code,
                timed_out,
                preview_tail,
                settled_tail,
                extra_detail: None,
                settled_summary_lines: None,
            })
            .await;
    });
    registered.handle.attach_worker(worker);

    BackgroundTaskRegistration {
        task_id: registered.task_id,
        output_path: registered.output_path,
        initial_tail: registered.initial_tail,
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
        "\n\nYou will be notified automatically when {} finishes. Do not poll with sleep; inspect the log file with read or use bg_task if the user asks for status or wants to stop it.",
        reg.task_id
    ));
    let mut result = ToolResult::text(text);
    result.details = Some(raw_json(json!({
        "background": true,
        "taskId": reg.task_id,
        "kind": "shell",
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

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use crate::support::background::{
        BACKGROUND_TASK_SETTLED_CUSTOM_TYPE, BackgroundTaskRegistry, BackgroundTaskTool,
        TasksCommand, read_log_tail,
    };
    use pi_contract::{
        ActivityId, ActivitySnapshot, ActivityStatus, Command, ContextParts, ModelsContextAccess,
        NoticeLevel, PluginContextEpoch, PluginContextError, PluginContextResult,
        PluginContextScope, ScopeContext, ScopeContextAccess, SendMessageOptions,
        SessionContextAccess, SessionExecutionOrigin, SessionShutdownReason, Tool, ToolContext,
        ToolUpdateSink, UiContextAccess,
    };
    use pi_core::{
        AbortHandle, AbortSignal, ContentBlock, CustomMessageContent, CustomMessageInput,
        DetachHandle, ToolCallId,
    };
    use serde_json::{Value, json};
    use tokio::sync::watch;

    #[derive(Clone)]
    enum MockScopePhase {
        Live(ContextParts),
        Reloading,
        Closed,
    }

    struct MockScopeAccess {
        id: u64,
        phase: watch::Sender<MockScopePhase>,
        abort: AbortHandle,
        signal: AbortSignal,
    }

    impl MockScopeAccess {
        fn new(id: u64, initial: ContextParts) -> Arc<Self> {
            let (phase, _) = watch::channel(MockScopePhase::Live(initial));
            let (abort, signal) = AbortHandle::new();
            Arc::new(Self {
                id,
                phase,
                abort,
                signal,
            })
        }

        fn enter_reloading(&self) {
            self.phase.send_replace(MockScopePhase::Reloading);
        }

        fn enter_live(&self, parts: ContextParts) {
            self.phase.send_replace(MockScopePhase::Live(parts));
        }

        fn close(&self) {
            self.phase.send_replace(MockScopePhase::Closed);
            self.abort.abort();
        }
    }

    #[async_trait::async_trait]
    impl ScopeContextAccess for MockScopeAccess {
        fn scope_id(&self) -> u64 {
            self.id
        }

        fn scope_signal(&self) -> AbortSignal {
            self.signal.child()
        }

        async fn resolve_live(&self, timeout: Duration) -> PluginContextResult<ContextParts> {
            let mut rx = self.phase.subscribe();
            let deadline = tokio::time::Instant::now() + timeout;
            loop {
                let current = rx.borrow_and_update().clone();
                match current {
                    MockScopePhase::Live(parts) => return Ok(parts),
                    MockScopePhase::Closed => return Err(PluginContextError::Retired),
                    MockScopePhase::Reloading => {
                        match tokio::time::timeout_at(deadline, rx.changed()).await {
                            Ok(Ok(())) => continue,
                            Ok(Err(_)) => return Err(PluginContextError::Retired),
                            Err(_) => {
                                return Err(PluginContextError::Failed(
                                    "mock reload timeout".into(),
                                ));
                            }
                        }
                    }
                }
            }
        }
    }

    #[derive(Default)]
    struct MockSessionState {
        activities: Mutex<Vec<ActivitySnapshot>>,
        removed_activities: Mutex<Vec<ActivityId>>,
        sent_messages: Mutex<Vec<(CustomMessageInput, SendMessageOptions)>>,
        notices: Mutex<Vec<(NoticeLevel, String)>>,
        fail_send_message: AtomicBool,
        origin: Mutex<SessionExecutionOrigin>,
        scope: Mutex<Option<ScopeContext>>,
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

        fn upgrade_to_scope(
            &self,
            _scope: PluginContextScope,
        ) -> PluginContextResult<ScopeContext> {
            self.state
                .scope
                .lock()
                .unwrap()
                .clone()
                .ok_or_else(|| PluginContextError::Unavailable("no mock scope".into()))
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
            _stop: Option<pi_core::AbortSignal>,
        ) -> Result<(), PluginContextError> {
            if self.state.fail_send_message.load(Ordering::Acquire) {
                return Err(PluginContextError::Retired);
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
        parts: ContextParts,
        state: Arc<MockSessionState>,
    }

    fn mock_session(cwd: &Path, id: &str, origin: SessionExecutionOrigin) -> BoundTestSession {
        let state = Arc::new(MockSessionState {
            origin: Mutex::new(origin),
            ..Default::default()
        });
        let access: Arc<dyn pi_contract::PluginContext> = Arc::new(MockSessionAccess {
            id: id.to_string(),
            state: Arc::clone(&state),
        });
        let env =
            crate::support::workspace_environment(crate::support::WorkspaceSpec::from_cwd(cwd));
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
        abort_signal: AbortSignal,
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
        let registry =
            Arc::new(BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(500)));
        let bound = mock_session(dir.path(), "sess-fast-fail", SessionExecutionOrigin::User);
        registry.bind_session("sess-fast-fail", bound.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);

        let result = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-fast-fail"),
            crate::support::raw_json(
                json!({"command":"echo boom >&2; exit 2", "background": true}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();

        assert!(result.is_error);
        assert!(bound.state.activities.lock().unwrap().is_empty());
        assert!(registry.list_tasks("sess-fast-fail").is_empty());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn background_true_long_command_detaches_publishes_activity_and_pushes_bounded_completion()
     {
        let dir = tempfile::tempdir().unwrap();
        let registry =
            Arc::new(BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(120)));
        let bound = mock_session(dir.path(), "sess-bg-long", SessionExecutionOrigin::User);
        registry.bind_session("sess-bg-long", bound.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);

        let cmd = "sleep 0.25; i=0; while [ $i -lt 120 ]; do printf 'out-line-%03d-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\\n' $i; i=$((i+1)); done";
        let result = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-bg-long"),
            crate::support::raw_json(json!({"command": cmd, "background": true})),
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
        assert_eq!(sent[0].0.custom_type, BACKGROUND_TASK_SETTLED_CUSTOM_TYPE);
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
        let registry = Arc::new(BackgroundTaskRegistry::new());
        let bound = mock_session(dir.path(), "sess-detach", SessionExecutionOrigin::User);
        registry.bind_session("sess-detach", bound.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let (detach_handle, detach_signal) = DetachHandle::new();
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, detach_signal, false);

        let trigger = detach_handle.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            trigger.detach();
        });

        let result = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-detach"),
            crate::support::raw_json(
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

        let tool = BackgroundTaskTool::new(Arc::clone(&registry));
        let status_ctx =
            bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let status_res = tool
            .execute(
                status_ctx,
                ToolCallId::new("call-status"),
                crate::support::raw_json(json!({"action":"status","task_id":"bg-1"})),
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
        let registry =
            Arc::new(BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(80)));
        let bound = mock_session(dir.path(), "sess-stop", SessionExecutionOrigin::User);
        registry.bind_session("sess-stop", bound.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-stop-target"),
            crate::support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let details: Value = serde_json::from_str(res.details.as_ref().unwrap().get()).unwrap();
        let log_path = details["outputPath"].as_str().unwrap().to_string();

        let cmd = TasksCommand::new(Arc::clone(&registry), "tasks");
        assert_eq!(cmd.spec().name, "tasks");
        let stopped = registry.stop_task("sess-stop", "bg-1").await.unwrap();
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
    async fn reload_preserves_running_task_and_delivers_completion_across_scope_barrier() {
        let dir = tempfile::tempdir().unwrap();
        let registry =
            Arc::new(BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(80)));
        let bound1 = mock_session(dir.path(), "sess-reload", SessionExecutionOrigin::User);
        let scope_access = MockScopeAccess::new(42, bound1.parts.clone());
        let scope = ScopeContext::new(Arc::clone(&scope_access) as Arc<dyn ScopeContextAccess>);
        *bound1.state.scope.lock().unwrap() = Some(scope.clone());
        registry.bind_session("sess-reload", bound1.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx = bound_tool_context(&bound1, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-reload"),
            crate::support::raw_json(
                json!({"command":"sleep 0.2; echo reloaded-ok", "background": true}),
            ),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let details: Value = serde_json::from_str(res.details.as_ref().unwrap().get()).unwrap();
        let log_path = details["outputPath"].as_str().unwrap().to_string();

        // Enter Reloading barrier while the task completes inside the reload window.
        scope_access.enter_reloading();
        registry
            .handle_session_shutdown("sess-reload", SessionShutdownReason::Reload)
            .await;
        tokio::time::sleep(Duration::from_millis(350)).await;
        assert!(bound1.state.sent_messages.lock().unwrap().is_empty());

        // Publish G2 onto the LiveRuntimeScope: waiting completion must wake and deliver to G2.
        let bound2 = mock_session(dir.path(), "sess-reload", SessionExecutionOrigin::User);
        *bound2.state.scope.lock().unwrap() = Some(scope);
        registry.bind_session("sess-reload", bound2.parts.session.clone());
        scope_access.enter_live(bound2.parts.clone());

        for _ in 0..80 {
            if !bound2.state.sent_messages.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(bound2.state.sent_messages.lock().unwrap().len(), 1);
        assert_eq!(
            bound2.state.sent_messages.lock().unwrap()[0].0.custom_type,
            BACKGROUND_TASK_SETTLED_CUSTOM_TYPE
        );

        scope_access.close();
        registry
            .handle_session_shutdown("sess-reload", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn concurrency_cap_and_nested_or_non_user_guards_reject_background_true() {
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(
            BackgroundTaskRegistry::new()
                .with_startup_probe(Duration::from_millis(50))
                .with_max_concurrent(1),
        );
        let user_bound = mock_session(dir.path(), "sess-cap", SessionExecutionOrigin::User);
        registry.bind_session("sess-cap", user_bound.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));

        let nested_ctx = bound_tool_context(
            &user_bound,
            AbortHandle::new().1,
            DetachHandle::new().1,
            true,
        );
        let nested_err = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            nested_ctx,
            ToolCallId::new("nested-bg"),
            crate::support::raw_json(json!({"command":"sleep 5", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap_err();
        let nested_msg = nested_err.to_string();
        assert!(nested_msg.contains("nested"), "{nested_msg}");
        assert!(nested_msg.contains("codemode"), "{nested_msg}");

        let sub_bound = mock_session(dir.path(), "sess-sub", SessionExecutionOrigin::Subagent);
        let sub_ctx = bound_tool_context(
            &sub_bound,
            AbortHandle::new().1,
            DetachHandle::new().1,
            false,
        );
        let sub_err = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            sub_ctx,
            ToolCallId::new("sub-bg"),
            crate::support::raw_json(json!({"command":"sleep 5", "background": true})),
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
        let first = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            first_ctx,
            ToolCallId::new("cap-1"),
            crate::support::raw_json(json!({"command":"sleep 30", "background": true})),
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
        let cap_err = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            second_ctx,
            ToolCallId::new("cap-2"),
            crate::support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap_err();
        assert!(cap_err.to_string().contains("limit"));

        registry
            .handle_session_shutdown("sess-cap", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_registry_kills_running_background_process_trees() {
        let dir = tempfile::tempdir().unwrap();
        let pid_file = dir.path().join("child.pid");
        let bound = mock_session(dir.path(), "sess-drop", SessionExecutionOrigin::User);
        let log_path = {
            let registry = Arc::new(
                BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(80)),
            );
            registry.bind_session("sess-drop", bound.parts.session.clone());
            let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
                .with_background_tasks(true, Arc::clone(&registry));
            let ctx =
                bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
            let cmd = format!("sleep 30 & echo $! > {}; wait", pid_file.display());
            let res = crate::bash::execute_shell_tool(
                &options,
                None,
                "bash",
                None,
                ctx,
                ToolCallId::new("call-drop"),
                crate::support::raw_json(json!({"command": cmd, "background": true})),
                ToolUpdateSink::channel().0,
            )
            .await
            .unwrap();
            let log = serde_json::from_str::<Value>(res.details.as_ref().unwrap().get()).unwrap()
                ["outputPath"]
                .as_str()
                .unwrap()
                .to_string();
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
            drop(registry);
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
            "dropping BackgroundTaskRegistry must terminate managed process trees (pid {pid} still alive)"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn deliver_settled_retries_on_scope_when_generation_retires_mid_delivery() {
        let dir = tempfile::tempdir().unwrap();
        let registry =
            Arc::new(BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(80)));
        let bound1 = mock_session(dir.path(), "sess-race", SessionExecutionOrigin::User);
        bound1
            .state
            .fail_send_message
            .store(true, Ordering::Release);
        let bound2 = mock_session(dir.path(), "sess-race", SessionExecutionOrigin::User);
        let scope_access = MockScopeAccess::new(99, bound1.parts.clone());
        let scope = ScopeContext::new(Arc::clone(&scope_access) as Arc<dyn ScopeContextAccess>);
        *bound1.state.scope.lock().unwrap() = Some(scope.clone());
        *bound2.state.scope.lock().unwrap() = Some(scope);
        registry.bind_session("sess-race", bound1.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx = bound_tool_context(&bound1, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx,
            ToolCallId::new("call-race"),
            crate::support::raw_json(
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

        // Transition scope to Reloading before command completes, then publish G2.
        scope_access.enter_reloading();
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(bound1.state.sent_messages.lock().unwrap().is_empty());

        registry.bind_session("sess-race", bound2.parts.session.clone());
        scope_access.enter_live(bound2.parts.clone());

        for _ in 0..80 {
            if !bound2.state.sent_messages.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        {
            let msgs = bound2.state.sent_messages.lock().unwrap();
            assert_eq!(
                msgs.len(),
                1,
                "completion must deliver onto G2 via ScopeContext"
            );
            assert_eq!(msgs[0].0.custom_type, BACKGROUND_TASK_SETTLED_CUSTOM_TYPE);
        }
        scope_access.close();
        registry
            .handle_session_shutdown("sess-race", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn capacity_full_ctrl_b_notifies_user_and_keeps_command_running_foreground() {
        let dir = tempfile::tempdir().unwrap();
        let registry = Arc::new(
            BackgroundTaskRegistry::new()
                .with_startup_probe(Duration::from_millis(80))
                .with_max_concurrent(1),
        );
        let bound = mock_session(dir.path(), "sess-cap-ctrlb", SessionExecutionOrigin::User);
        registry.bind_session("sess-cap-ctrlb", bound.parts.session.clone());

        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx1 = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let first = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx1,
            ToolCallId::new("slot-1"),
            crate::support::raw_json(json!({"command":"sleep 30", "background": true})),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let log_path = serde_json::from_str::<Value>(first.details.as_ref().unwrap().get())
            .unwrap()["outputPath"]
            .as_str()
            .unwrap()
            .to_string();

        let (detach_handle, detach_signal) = DetachHandle::new();
        let ctx2 = bound_tool_context(&bound, AbortHandle::new().1, detach_signal.clone(), false);
        let trigger = detach_handle.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            trigger.detach();
        });
        let second = crate::bash::execute_shell_tool(
            &options,
            None,
            "bash",
            None,
            ctx2,
            ToolCallId::new("slot-2"),
            crate::support::raw_json(json!({"command":"sleep 0.25; echo finished_sync"})),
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

        registry
            .handle_session_shutdown("sess-cap-ctrlb", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn display_command_overrides_wrapper_and_read_log_tail_seeks_large_file() {
        let dir = tempfile::tempdir().unwrap();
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

        let registry =
            Arc::new(BackgroundTaskRegistry::new().with_startup_probe(Duration::from_millis(80)));
        let bound = mock_session(dir.path(), "sess-display", SessionExecutionOrigin::User);
        registry.bind_session("sess-display", bound.parts.session.clone());
        let options = crate::bash::BashToolOptions::new(Some("/bin/sh".into()), None)
            .with_background_tasks(true, Arc::clone(&registry));
        let ctx = bound_tool_context(&bound, AbortHandle::new().1, DetachHandle::new().1, false);
        let res = crate::bash::execute_shell_tool(
            &options,
            None,
            "powershell",
            Some("Get-Process"),
            ctx,
            ToolCallId::new("call-ps"),
            crate::support::raw_json(json!({
                "command": "echo internal_wrapper_prefix; sleep 5",
                "background": true
            })),
            ToolUpdateSink::channel().0,
        )
        .await
        .unwrap();
        let details: Value = serde_json::from_str(res.details.as_ref().unwrap().get()).unwrap();
        assert_eq!(details["command"], "Get-Process");
        let tasks = registry.list_tasks("sess-display");
        assert_eq!(tasks[0].summary, "Get-Process");
        let log_path = details["outputPath"].as_str().unwrap().to_string();
        registry
            .handle_session_shutdown("sess-display", SessionShutdownReason::Quit)
            .await;
        let _ = std::fs::remove_file(log_path);
    }

    #[test]
    fn configured_bash_nested_spec_omits_background() {
        let registry = Arc::new(BackgroundTaskRegistry::new());
        let options = crate::bash::BashToolOptions::default().with_background_tasks(true, registry);
        let (_, registries) = pi_contract::RegistriesBuilder::new()
            .register_plugins(vec![Arc::new(crate::bash::ConfiguredBashPlugin::new(
                options,
            ))])
            .unwrap();

        let top_level = registries.tool_spec("bash").expect("bash top-level spec");
        let top_params: Value = serde_json::from_str(top_level.parameters.get()).unwrap();
        assert!(top_params["properties"].get("background").is_some());
        assert!(
            top_level
                .prompt_guidelines
                .iter()
                .any(|line| line.contains("background=true"))
        );

        let nested = registries
            .nested_tool_spec("bash")
            .expect("bash nested spec");
        let nested_params: Value = serde_json::from_str(nested.parameters.get()).unwrap();
        assert!(nested_params["properties"].get("background").is_none());
        assert!(nested_params["properties"].get("command").is_some());
        assert!(
            !nested
                .prompt_guidelines
                .iter()
                .any(|line| line.contains("background=true"))
        );

        let tool = registries.tool("bash").expect("bash tool");
        let sync_spec = tool.spec_for(pi_contract::ToolCapabilities::NONE);
        let sync_params: Value = serde_json::from_str(sync_spec.parameters.get()).unwrap();
        assert!(sync_params["properties"].get("background").is_none());
        let bg_spec = tool.spec_for(pi_contract::ToolCapabilities::DETACH_BACKGROUND);
        let bg_params: Value = serde_json::from_str(bg_spec.parameters.get()).unwrap();
        assert!(bg_params["properties"].get("background").is_some());
    }
}
