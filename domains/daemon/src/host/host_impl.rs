use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::UNIX_EPOCH;

use async_trait::async_trait;
use pi::session::{
    AgentSessionEvent, PromptOutcome, ReplayOptions, ResumeOutcome, SessionInput,
    SessionObservation, SessionUpdate,
};
use pi_channel_sdk::{
    ControlAction, ControlReply, InboundEnvelope, InboundKind, OutboundLevel, ThreadKey,
};
use pi_core::{AgentEvent, ContentBlock, ImageContent, Message, StopReason, StreamEvent};
use pi_daemon_store::{
    AccessProfile, DREAM_SESSION_FILENAME, DaemonError, DreamingState, FinalizeRunOutcome,
    InboxClaim, MidRunPromptMode, OutboxEnqueueRequest, OutboxTarget, RunOutboxContext,
    SignalExecutionPolicy, SignalHandoffMetadata, SignalOutputTarget, SignalReplyPolicy,
    TIMER_CHANNEL_ID, TaskCheckpoint, TimerRunOutcome, effective_chain_depth_for_claim,
    is_dream_thread, resume_prompt_for_approval_resolution,
};
use pi_rpc::schema::{RpcEventFrame, RpcStreamEvent};
use pi_workspace::ManagedWorktree;
use serde_json::{Value, json};
use tokio::sync::oneshot;

use super::guest_sandbox::{GuestTurnGuard, GuestTurnSnapshot, render_guest_user_prompt};
use super::wakeup_prompt::{
    is_background_timer_or_alert_claim, load_validated_signal_playbook, render_coalesced_alerts,
    render_coalesced_prompts, render_inbound_envelope, render_signal_wake_prompt,
};
use super::workspace_tool::{
    DaemonSessionState, PersistedDaemonWorkspaceState, read_persisted_workspace_state,
    write_persisted_workspace_state,
};
use super::{
    CachedSessionKind, DaemonClaimOutcome, DaemonSessionRunner, DreamRunRequest,
    canonicalize_workspace_spec,
};
use crate::runtime::ipc::{
    DaemonDreamActionReport, DaemonDreamReport, DaemonDreamStatusReport, DaemonHandoffReport,
    DaemonSessionSummary, DaemonWikiRevisionSummary, DaemonWorktreeInfo, SessionLeaseRelease,
    UnifiedSessionSnapshotV2,
};
use crate::runtime::{DaemonControlContext, DaemonSessionHost, HostClaimOutcome, LiveEventSink};

const SYNTHETIC_CLOCK_CEILING_MS: i64 = 1_000_000_000_000;

struct LiveObserverGuard {
    stop_tx: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl LiveObserverGuard {
    async fn finish(mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.handle.await;
    }
}

fn spawn_live_event_forwarder(
    mut observation: SessionObservation,
    session_id: String,
    sink: LiveEventSink,
) -> LiveObserverGuard {
    let (stop_tx, mut stop_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    break;
                }
                maybe_update = observation.recv() => {
                    let Some(update) = maybe_update else {
                        break;
                    };
                    if let SessionUpdate::Event { event, .. } = update {
                        forward_session_event(&session_id, event, &sink);
                    }
                }
            }
        }
    });
    LiveObserverGuard {
        stop_tx: Some(stop_tx),
        handle,
    }
}

fn emit_rpc_event(sink: &LiveEventSink, session_id: &str, event: RpcStreamEvent) {
    sink(Arc::new(RpcEventFrame {
        session_id: Arc::from(session_id),
        epoch: 0,
        seq: 0,
        event,
    }));
}

fn forward_session_event(session_id: &str, event: AgentSessionEvent, sink: &LiveEventSink) {
    let AgentSessionEvent::Agent(agent_event) = event else {
        return;
    };
    match *agent_event {
        AgentEvent::MessageUpdate { update, .. } => match update.as_ref() {
            StreamEvent::TextDelta {
                content_index,
                delta,
            } if !delta.is_empty() => {
                emit_rpc_event(
                    sink,
                    session_id,
                    RpcStreamEvent::TextDelta {
                        stream_id: Arc::from("bg"),
                        content_index: *content_index,
                        delta: delta.clone(),
                    },
                );
            }
            StreamEvent::ThinkingStart { content_index } => {
                emit_rpc_event(
                    sink,
                    session_id,
                    RpcStreamEvent::ThinkingStart {
                        stream_id: Arc::from("bg"),
                        content_index: *content_index,
                    },
                );
            }
            StreamEvent::ThinkingDelta {
                content_index,
                delta,
            } if !delta.is_empty() => {
                emit_rpc_event(
                    sink,
                    session_id,
                    RpcStreamEvent::ThinkingDelta {
                        stream_id: Arc::from("bg"),
                        content_index: *content_index,
                        delta: delta.clone(),
                    },
                );
            }
            _ => {}
        },
        AgentEvent::MessageEnd { message } => {
            emit_rpc_event(
                sink,
                session_id,
                RpcStreamEvent::MessageEnd {
                    message: serde_json::to_value(&message).unwrap_or(Value::Null),
                },
            );
        }
        AgentEvent::ToolExecutionStart {
            tool_call_id,
            tool_name,
            args,
        } => {
            emit_rpc_event(
                sink,
                session_id,
                RpcStreamEvent::ToolExecutionStart {
                    tool_call_id: tool_call_id.to_string(),
                    tool_name,
                    args: serde_json::from_str(args.get()).unwrap_or(Value::Null),
                },
            );
        }
        AgentEvent::ToolExecutionEnd {
            tool_call_id,
            tool_name,
            result,
            is_error,
            duration_ms,
        } => {
            let mut preview = String::new();
            for block in &result.content {
                if let ContentBlock::Text(text) = block {
                    if !preview.is_empty() {
                        preview.push('\n');
                    }
                    preview.push_str(&text.text);
                }
            }
            if preview.chars().count() > 400 {
                preview = format!("{}...", preview.chars().take(400).collect::<String>());
            }
            emit_rpc_event(
                sink,
                session_id,
                RpcStreamEvent::ToolExecutionEnd {
                    tool_call_id: tool_call_id.to_string(),
                    tool_name,
                    result: json!({ "outputPreview": preview }),
                    is_error,
                    duration_ms,
                },
            );
        }
        _ => {}
    }
}

fn to_worktree_info(wt: ManagedWorktree) -> DaemonWorktreeInfo {
    DaemonWorktreeInfo {
        workspace_name: wt.workspace_name,
        session_id: wt.session_id,
        short_session_id: wt.short_session_id,
        repo_root: wt.repo_root,
        worktree_path: wt.worktree_path,
        branch: wt.branch,
        base_ref: wt.base_ref,
        base_commit: wt.base_commit,
        created_at_ms: wt.created_at_ms,
        last_accessed_at_ms: wt.last_accessed_at_ms,
    }
}

fn file_mtime_ms(path: &Path) -> Option<i64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let dur = modified.duration_since(UNIX_EPOCH).ok()?;
    i64::try_from(dur.as_millis()).ok()
}

fn extract_run_finish_error(outcome: &PromptOutcome) -> Option<String> {
    let PromptOutcome::Agent(agent_outcome) = outcome else {
        return None;
    };
    let assistant = agent_outcome
        .new_messages
        .iter()
        .rev()
        .find_map(|msg| match msg {
            Message::Assistant(assistant) => Some(assistant),
            _ => None,
        })?;
    match assistant.stop_reason {
        StopReason::Aborted => Some("run interrupted".to_owned()),
        StopReason::Error => Some(
            assistant
                .error_message
                .clone()
                .unwrap_or_else(|| "provider error".to_owned()),
        ),
        _ => None,
    }
}

pub(super) fn extract_assistant_text(
    outcome: &PromptOutcome,
    deferred_for_approval: bool,
) -> Option<String> {
    if deferred_for_approval {
        return None;
    }
    let PromptOutcome::Agent(agent_outcome) = outcome else {
        return None;
    };
    let assistant = agent_outcome
        .new_messages
        .iter()
        .rev()
        .find_map(|msg| match msg {
            Message::Assistant(assistant) => Some(assistant),
            _ => None,
        })?;
    let text = assistant
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let trimmed = text.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn resolve_claim_now_ms(claim_ts_ms: i64) -> i64 {
    if claim_ts_ms > 0 && claim_ts_ms < SYNTHETIC_CLOCK_CEILING_MS {
        claim_ts_ms
    } else {
        pi_core::time::unix_timestamp_ms().max(claim_ts_ms)
    }
}

fn advance_claim_now_ms(start_now_ms: i64) -> i64 {
    if start_now_ms > 0 && start_now_ms < SYNTHETIC_CLOCK_CEILING_MS {
        start_now_ms
    } else {
        pi_core::time::unix_timestamp_ms().max(start_now_ms)
    }
}

struct SignalRunStateGuard {
    state: Arc<DaemonSessionState>,
    chain_depth: u32,
    cleared: bool,
}

impl SignalRunStateGuard {
    fn new(state: Arc<DaemonSessionState>, chain_depth: u32) -> Self {
        Self {
            state,
            chain_depth,
            cleared: false,
        }
    }

    fn clear(&mut self) {
        self.state.set_signal_policy(None);
        self.state.set_run_context(None, self.chain_depth);
        self.state.set_current_user_prompt(None);
        self.cleared = true;
    }
}

impl Drop for SignalRunStateGuard {
    fn drop(&mut self) {
        if !self.cleared {
            self.state.set_signal_policy(None);
            self.state.set_run_context(None, self.chain_depth);
            self.state.set_current_user_prompt(None);
        }
    }
}

fn build_signal_run_context(
    policy: &SignalExecutionPolicy,
    signal_thread: &ThreadKey,
    target: OutboxTarget,
    reply_to_message_id: Option<String>,
    now_ms: i64,
) -> RunOutboxContext {
    let mut ctx = match policy.reply_policy {
        SignalReplyPolicy::AlwaysReport => RunOutboxContext::conversational(signal_thread.clone()),
        SignalReplyPolicy::SilentUnlessActionable => {
            RunOutboxContext::silent_unless_actionable().with_source_thread(signal_thread.clone())
        }
    };
    ctx = ctx
        .with_target(target)
        .with_access_profile(AccessProfile::owner_background())
        .with_now_ms(now_ms);
    if let Some(msg_id) = reply_to_message_id {
        ctx = ctx.with_reply_to_message_id(msg_id);
    }
    ctx
}

fn resolve_signal_approval_outbox_target(
    persisted_target: Option<&OutboxTarget>,
    policy: &SignalExecutionPolicy,
) -> OutboxTarget {
    let candidate = persisted_target
        .cloned()
        .unwrap_or_else(|| match policy.output_target {
            SignalOutputTarget::OwnerDm => OutboxTarget::DefaultOwner,
            SignalOutputTarget::SourceThread => OutboxTarget::thread(policy.source_thread.clone()),
        });
    match candidate {
        OutboxTarget::Thread { ref thread }
            if matches!(thread.channel_id.as_str(), "signal" | "signal-forward")
                || thread.channel_id == TIMER_CHANNEL_ID =>
        {
            OutboxTarget::DefaultOwner
        }
        other => other,
    }
}

struct ActiveClaimGuard {
    counter: Option<Arc<AtomicUsize>>,
}

impl ActiveClaimGuard {
    fn acquire(counter: &Arc<AtomicUsize>, track: bool) -> Self {
        if track {
            counter.fetch_add(1, Ordering::AcqRel);
            Self {
                counter: Some(Arc::clone(counter)),
            }
        } else {
            Self { counter: None }
        }
    }
}

impl Drop for ActiveClaimGuard {
    fn drop(&mut self) {
        if let Some(ref counter) = self.counter {
            counter.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

impl DaemonSessionRunner {
    /// Claims the next ready [`InboxClaim`] (if any) and executes it immediately.
    pub async fn execute_next_ready(
        &self,
        now_ms: i64,
        max_active: usize,
    ) -> Result<Option<DaemonClaimOutcome>, DaemonError> {
        let Some(claim) = self.inbox.claim_next_ready(now_ms, max_active)? else {
            return Ok(None);
        };
        self.execute_claim(claim).await.map(Some)
    }

    /// Executes a claimed [`InboxClaim`] against the thread's cached or resumed [`pi::session::Session`],
    /// finalizing Outbox delivery/silence, completing the Inbox lease, and settling any timer leases.
    pub async fn execute_claim(
        &self,
        claim: InboxClaim,
    ) -> Result<DaemonClaimOutcome, DaemonError> {
        let _claim_guard = ActiveClaimGuard::acquire(
            &self.active_ordinary_claims,
            !is_dream_thread(&claim.thread),
        );
        let _ = self.evict_idle_sessions().await;
        let result = self.execute_claim_inner(&claim).await;
        if let Err(ref error) = result
            && let Some(ref ticker) = self.timer_ticker
        {
            let now_ms = pi_core::time::unix_timestamp_ms();
            let _ = ticker.settle_claim(
                &claim,
                TimerRunOutcome::failed(now_ms, None, error.to_string()),
            );
        }
        result
    }

    async fn execute_claim_inner(
        &self,
        claim: &InboxClaim,
    ) -> Result<DaemonClaimOutcome, DaemonError> {
        let now_ms = resolve_claim_now_ms(claim.claimed_at_ms);
        let chain_depth = match &self.timer_ticker {
            Some(ticker) => ticker.observe_claim_chain_depth(claim),
            None => effective_chain_depth_for_claim(claim),
        };

        let is_pure_timer_claim = !claim.envelopes.is_empty()
            && claim
                .envelopes
                .iter()
                .all(|env| matches!(env.kind, InboundKind::TimerWake { .. }));
        if is_pure_timer_claim {
            let timer_source = self.timer_source();
            let already_settled_or_unknown = claim.recovered_from_crash
                || claim.envelopes.iter().any(|env| {
                    match (&env.kind, env.external_message_id.as_deref()) {
                        (InboundKind::TimerWake { job_id, .. }, Some(run_id)) => {
                            timer_source.is_settled_or_unknown_run(job_id, run_id)
                        }
                        _ => false,
                    }
                });
            if already_settled_or_unknown {
                self.inbox.complete_claim(&claim.claim_id, now_ms)?;
                return Ok(DaemonClaimOutcome {
                    claim_id: claim.claim_id.clone(),
                    thread: claim.thread.clone(),
                    session_id: String::new(),
                    session_file: None,
                    active_cwd: self.home_dir.clone(),
                    active_workspace: None,
                    assistant_text: None,
                    finalize_outcome: FinalizeRunOutcome::SilentRun,
                    diagnostics: Vec::new(),
                    deferred_for_approval: false,
                });
            }
        }

        let mut timer_timeout_seconds: Option<u64> = None;
        let mut timer_direct_workspace: Option<pi_workspace::WorkspaceSpec> = None;
        let mut timer_options: Option<pi_plugin::IsolatedSessionOptions> = None;
        if is_pure_timer_claim {
            for env in &claim.envelopes {
                if let InboundKind::TimerWake {
                    ref workspace_hint,
                    timeout_seconds,
                    ref cwd,
                    ref workspace,
                    ref options,
                    ..
                } = env.kind
                {
                    if let Some(secs) = timeout_seconds.filter(|&s| s > 0) {
                        timer_timeout_seconds =
                            Some(timer_timeout_seconds.map_or(secs, |cur| cur.min(secs)));
                    }
                    if workspace_hint
                        .as_deref()
                        .map(str::trim)
                        .is_none_or(str::is_empty)
                        && timer_direct_workspace.is_none()
                    {
                        timer_direct_workspace = workspace
                            .as_ref()
                            .and_then(|raw| {
                                serde_json::from_value::<pi_workspace::WorkspaceSpec>(raw.clone())
                                    .ok()
                            })
                            .or_else(|| {
                                cwd.as_deref()
                                    .filter(|p| !p.as_os_str().is_empty())
                                    .map(pi_workspace::WorkspaceSpec::from_cwd)
                            });
                    }
                    if timer_options.is_none()
                        && let Some(ref opts) = *options
                    {
                        timer_options = Some((**opts).clone());
                    }
                }
            }
        }

        // Handle pure out-of-band `Control` actions (`Interrupt` / `AdoptSession`) before booting an LLM turn.
        if claim.envelopes.len() == 1
            && let InboundKind::Control { ref action } = claim.envelopes[0].kind
        {
            match action {
                ControlAction::Interrupt => {
                    let maybe_cached = self
                        .cache
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get(&claim.thread)
                        .cloned();
                    let (session_id, session_file, active_cwd, active_workspace) =
                        if let Some(entry) = maybe_cached {
                            entry.session.abort();
                            let (cwd, ws) = match &entry.kind {
                                CachedSessionKind::Standard { state, .. } => {
                                    (state.active_cwd(), state.active_workspace_name())
                                }
                                CachedSessionKind::Guest { .. } => {
                                    (self.guest_sandbox_dir.clone(), None)
                                }
                            };
                            (
                                entry.session.id(),
                                entry.session.location().file_path().map(Path::to_path_buf),
                                cwd,
                                ws,
                            )
                        } else {
                            (String::new(), None, self.home_dir.clone(), None)
                        };
                    self.inbox.complete_claim(&claim.claim_id, now_ms)?;
                    return Ok(DaemonClaimOutcome {
                        claim_id: claim.claim_id.clone(),
                        thread: claim.thread.clone(),
                        session_id,
                        session_file,
                        active_cwd,
                        active_workspace,
                        assistant_text: None,
                        finalize_outcome: FinalizeRunOutcome::SilentRun,
                        diagnostics: Vec::new(),
                        deferred_for_approval: false,
                    });
                }
                ControlAction::AdoptSession { session_id } => {
                    let target_path = self.resolve_adoptable_session_path(session_id).await?;
                    let adopted_id = self.adopt_session(&claim.thread, &target_path).await?;
                    self.inbox.complete_claim(&claim.claim_id, now_ms)?;
                    return Ok(DaemonClaimOutcome {
                        claim_id: claim.claim_id.clone(),
                        thread: claim.thread.clone(),
                        session_id: adopted_id,
                        session_file: Some(target_path),
                        active_cwd: self.home_dir.clone(),
                        active_workspace: None,
                        assistant_text: None,
                        finalize_outcome: FinalizeRunOutcome::SilentRun,
                        diagnostics: Vec::new(),
                        deferred_for_approval: false,
                    });
                }
                ControlAction::Steer { .. }
                | ControlAction::Command { .. }
                | ControlAction::PanelAction { .. } => {}
            }
        }

        // Pre-turn Owner DM quote-reply Transfer & Detach hook:
        // Only trigger on verified Owner `InboundKind::Prompt` replies targeting an unconsumed
        // signal card (`thread_id == Some(card_msg_id)`), NEVER on `ApprovalDecision` or `Control`.
        // Serialize on the old signal thread's turn gate first and drop it before locking the DM
        // thread gate so two `thread_turn_gate` locks are never held simultaneously.
        if claim.signal_policy.is_none()
            && !claim.envelopes.is_empty()
            && !claim.envelopes.iter().any(|env| {
                matches!(
                    env.kind,
                    InboundKind::ApprovalDecision { .. } | InboundKind::Control { .. }
                )
            })
            && claim.envelopes.iter().any(|env| {
                matches!(env.kind, InboundKind::Prompt { .. })
                    && (env.sender.is_verified_owner
                        || self
                            .pairing
                            .is_owner(&claim.thread.channel_id, &env.sender.external_user_id)
                            .unwrap_or(false))
            })
            && let Some(card_msg_id) = claim
                .thread
                .thread_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
            && let Some(initial_handoff) = self.signal_rules.lookup_handoff(
                &claim.thread.channel_id,
                &claim.thread.conversation_id,
                card_msg_id,
            )?
        {
            let old_turn_guard = self
                .thread_turn_gate(&initial_handoff.signal_thread)
                .lock_owned()
                .await;
            let displaced = if let Some(fresh_handoff) = self.signal_rules.lookup_handoff(
                &claim.thread.channel_id,
                &claim.thread.conversation_id,
                card_msg_id,
            )? {
                self.transfer_signal_handoff_to_dm_thread_inner(
                    &claim.thread,
                    &fresh_handoff,
                    now_ms,
                )?
            } else {
                None
            };
            drop(old_turn_guard);
            if let Some(displaced) = displaced {
                self.close_cached_session(&displaced).await;
            }
        }

        // Dedicated zero-private ephemeral Guest sandbox execution path:
        // Never touches `DaemonSessionState`, Owner Wiki, `USER.md`/`SOUL.md`/`instructions.md`,
        // `ApprovalGatePlugin`, `SignalHandoffMetadata`, `.jsonl`, `.thread.json`, or `.workspace.json`.
        if let Some(ref sig_policy) = claim.signal_policy
            && sig_policy.isolation.is_guest()
        {
            return self.execute_guest_claim(claim, sig_policy, now_ms).await;
        }

        // Resolve any `ApprovalDecision` envelopes, minting `ApprovalGrant`s and locating the
        // exact target session thread (supporting both same-thread and cross-thread Owner DM
        // approvals as well as signal-ceiling re-hydration).
        let mut target_thread = claim.thread.clone();
        let mut target_access_profile = claim.access_profile.clone();
        let mut active_signal_policy = claim.signal_policy.clone();
        let mut has_approval_decision = false;
        let mut approval_session_id: Option<String> = None;
        let claim_reply_to_message_id = claim.envelopes.iter().rev().find_map(|env| {
            env.external_message_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
        });
        let mut run_ctx = if let Some(ref sig_policy) = active_signal_policy {
            target_access_profile = AccessProfile::owner_background();
            let (resolved_target, reply_to_id) = match sig_policy.output_target {
                SignalOutputTarget::OwnerDm => (OutboxTarget::DefaultOwner, None),
                SignalOutputTarget::SourceThread => (
                    OutboxTarget::thread(sig_policy.source_thread.clone()),
                    claim_reply_to_message_id.clone(),
                ),
            };
            build_signal_run_context(
                sig_policy,
                &target_thread,
                resolved_target,
                reply_to_id,
                now_ms,
            )
        } else {
            RunOutboxContext::from_claim(claim).with_now_ms(now_ms)
        };
        let mut resolved_approval_prompts: Vec<Option<String>> = vec![None; claim.envelopes.len()];

        for (idx, envelope) in claim.envelopes.iter().enumerate() {
            if let InboundKind::ApprovalDecision {
                approval_id,
                decision,
                actor_id,
            } = &envelope.kind
            {
                has_approval_decision = true;
                let resolution = self.approvals.resolve_or_load_for_claim(
                    approval_id,
                    decision.clone(),
                    actor_id,
                    &claim.event_id,
                    claim.recovered_from_crash,
                    now_ms,
                )?;
                approval_session_id = Some(resolution.approval.session_id.clone());
                if let Some(bound_thread) = self
                    .lookup_thread_for_session_id(&resolution.approval.session_id)
                    .or_else(|| resolution.approval.thread.clone())
                {
                    target_thread = bound_thread.clone();
                    if let Some(ref sig_policy) = resolution.approval.signal_policy {
                        active_signal_policy = Some(sig_policy.clone());
                        target_access_profile = AccessProfile::owner_background();
                        let resolved_target = resolve_signal_approval_outbox_target(
                            resolution.approval.output_target.as_ref(),
                            sig_policy,
                        );
                        run_ctx = build_signal_run_context(
                            sig_policy,
                            &bound_thread,
                            resolved_target,
                            None,
                            now_ms,
                        );
                    } else {
                        target_access_profile = AccessProfile::owner();
                        if bound_thread.channel_id == TIMER_CHANNEL_ID {
                            run_ctx = RunOutboxContext::silent_unless_actionable()
                                .with_source_thread(bound_thread)
                                .with_now_ms(now_ms);
                        } else {
                            run_ctx =
                                RunOutboxContext::conversational(bound_thread).with_now_ms(now_ms);
                        }
                    }
                } else if let Some(ref sig_policy) = resolution.approval.signal_policy {
                    active_signal_policy = Some(sig_policy.clone());
                    target_access_profile = AccessProfile::owner_background();
                    let resolved_target = resolve_signal_approval_outbox_target(
                        resolution.approval.output_target.as_ref(),
                        sig_policy,
                    );
                    run_ctx = build_signal_run_context(
                        sig_policy,
                        &claim.thread,
                        resolved_target,
                        None,
                        now_ms,
                    );
                } else if claim.thread.channel_id != TIMER_CHANNEL_ID {
                    run_ctx =
                        RunOutboxContext::conversational(claim.thread.clone()).with_now_ms(now_ms);
                }
                if let Some(ref ws) = resolution.approval.workspace {
                    run_ctx = run_ctx.with_workspace(ws.clone());
                }
                resolved_approval_prompts[idx] =
                    Some(resume_prompt_for_approval_resolution(&resolution));
            }
        }

        // Hold the per-thread turn gate from before `render_inbound_envelope` and
        // `acquire_session_for_thread` through completion so `/panel` model/workspace switches
        // cannot race with cold-boot, pending overrides, or `reload()`.
        //
        // For `ApprovalDecision` resumes, lock-then-recheck `lookup_thread_for_session_id`
        // (holding at most one `thread_turn_gate` lock at any instant) in case a concurrent DM
        // quote-reply Transfer & Detach moved the target session from `signal:*` to `dm_thread`
        // between resolution lookup and gate acquisition.
        const MAX_THREAD_MOVE_RETRIES: usize = 4;
        let mut _thread_turn_guard = self.thread_turn_gate(&target_thread).lock_owned().await;
        if let Some(ref sid) = approval_session_id {
            let mut converged = false;
            for _ in 0..MAX_THREAD_MOVE_RETRIES {
                match self.lookup_thread_for_session_id(sid) {
                    Some(moved_thread) if moved_thread != target_thread => {
                        drop(_thread_turn_guard);
                        target_thread = moved_thread;
                        if target_thread.channel_id != TIMER_CHANNEL_ID {
                            run_ctx = run_ctx.with_source_thread(target_thread.clone());
                        }
                        _thread_turn_guard =
                            self.thread_turn_gate(&target_thread).lock_owned().await;
                    }
                    _ => {
                        converged = true;
                        break;
                    }
                }
            }
            if !converged {
                return Err(DaemonError::TransientStorage(format!(
                    "session `{sid}` moved threads repeatedly while acquiring turn gate"
                )));
            }
        }

        let is_pure_signal_batch = !claim.envelopes.is_empty()
            && claim
                .envelopes
                .iter()
                .all(|env| matches!(env.kind, InboundKind::ObservedSignal { .. }));

        let is_pure_prompt_batch = claim.envelopes.len() > 1
            && claim
                .envelopes
                .iter()
                .all(|env| matches!(env.kind, InboundKind::Prompt { .. }));

        let mut prompt_sections = Vec::new();
        let mut inbound_images: Vec<ImageContent> = Vec::new();
        if !has_approval_decision
            && is_pure_signal_batch
            && let Some(ref sig_policy) = active_signal_policy
        {
            prompt_sections.push(render_signal_wake_prompt(
                sig_policy,
                &claim.envelopes,
                &self.base_config.agent_dir,
            )?);
        } else if !has_approval_decision && is_pure_prompt_batch {
            let (rendered, mut images) = render_coalesced_prompts(&claim.envelopes).await;
            prompt_sections.push(rendered);
            inbound_images.append(&mut images);
        } else {
            for (idx, envelope) in claim.envelopes.iter().enumerate() {
                if let Some(approval_prompt) = resolved_approval_prompts[idx].take() {
                    prompt_sections.push(approval_prompt);
                } else {
                    let (rendered, mut images) = render_inbound_envelope(envelope).await;
                    prompt_sections.push(rendered);
                    inbound_images.append(&mut images);
                }
            }
        }

        let allow_claim_reply_to = active_signal_policy.as_ref().is_none_or(|sig| {
            !has_approval_decision && sig.output_target == SignalOutputTarget::SourceThread
        });
        if allow_claim_reply_to
            && run_ctx.reply_to_message_id().is_none()
            && target_thread == claim.thread
            && let Some(ref msg_id) = claim_reply_to_message_id
        {
            run_ctx = run_ctx.with_reply_to_message_id(msg_id.clone());
        }
        run_ctx = run_ctx
            .with_allowed_attachment_roots(vec![
                self.home_dir.clone(),
                self.base_config
                    .agent_dir
                    .join("daemon")
                    .join("attachments"),
                std::env::temp_dir(),
            ])
            .with_agent_dir(self.base_config.agent_dir.clone());

        if claim.envelopes.len() > 1
            && claim
                .envelopes
                .iter()
                .all(|env| matches!(env.kind, InboundKind::Alert { .. }))
        {
            prompt_sections = vec![render_coalesced_alerts(&claim.envelopes)];
        }

        let prompt_text = prompt_sections.join("\n\n");
        let use_subagent_origin =
            is_background_timer_or_alert_claim(claim) || active_signal_policy.is_some();

        if let Some(ref direct_spec) = timer_direct_workspace {
            let canonical_spec = canonicalize_workspace_spec(direct_spec);
            let sidecar_path = self.workspace_sidecar_path_for_thread(&target_thread);
            let has_named_preset = read_persisted_workspace_state(&sidecar_path)
                .ok()
                .flatten()
                .and_then(|ws| ws.workspace_name)
                .is_some();
            if !has_named_preset {
                let persisted = PersistedDaemonWorkspaceState {
                    workspace_name: None,
                    mode: None,
                    active_cwd: canonical_spec.cwd().to_path_buf(),
                    source_repo_root: None,
                    spec: canonical_spec,
                    confine_to_roots: false,
                    worktree: None,
                    allowlisted_build_commands: Vec::new(),
                };
                let _ = write_persisted_workspace_state(&sidecar_path, &persisted);
            }
        }

        let mut cached = self
            .acquire_session_for_thread(
                &target_thread,
                &target_access_profile,
                &run_ctx,
                chain_depth,
                use_subagent_origin,
                active_signal_policy.clone(),
            )
            .await?;

        self.sync_cached_signal_model(&target_thread, &mut cached, active_signal_policy.as_ref())
            .await;

        let (cached_state, cached_jsonl_path) = match &cached.kind {
            CachedSessionKind::Standard { state, jsonl_path } => {
                (Arc::clone(state), jsonl_path.clone())
            }
            CachedSessionKind::Guest { .. } => {
                return Err(DaemonError::InvalidInput(
                    "guest session unexpectedly returned for standard claim".to_owned(),
                ));
            }
        };

        let session_id = cached.session.id();
        cached_state.set_session_id_hint(session_id.clone());
        if cached_state.active_workspace_name().is_none()
            && let Some(direct_spec) = timer_direct_workspace
        {
            cached_state.apply_direct_workspace(direct_spec);
        }
        if let Some(ref opts) = timer_options {
            if !cached.manual_model_override
                && let Some(ref model) = opts.model
            {
                let _ = cached
                    .session
                    .config()
                    .set_model_with_hooks(model.provider.clone(), model.model_id.clone())
                    .await;
            }
            if let Some(thinking) = opts.thinking_level {
                let _ = cached.session.config().set_thinking_level(thinking).await;
            }
            if let Some(ref tools) = opts.active_tools {
                const DAEMON_EXCLUSIVE_TOOLS: &[&str] = &[
                    "outbox_send",
                    "workspace_enter",
                    "checkpoint_save",
                    "wiki_note_save",
                    "channel_thread_context",
                    "schedule",
                ];
                let registered: std::collections::HashSet<String> = cached
                    .session
                    .catalog()
                    .tool_specs()
                    .into_iter()
                    .map(|spec| spec.name)
                    .collect();
                let mut merged: Vec<String> = Vec::new();
                for name in tools
                    .iter()
                    .map(String::as_str)
                    .chain(DAEMON_EXCLUSIVE_TOOLS.iter().copied())
                {
                    if registered.contains(name) && !merged.iter().any(|existing| existing == name)
                    {
                        merged.push(name.to_owned());
                    }
                }
                let _ = cached.session.config().set_active_tools(merged).await;
            }
        }
        run_ctx = run_ctx
            .with_allowed_attachment_roots(cached_state.allowed_attachment_roots())
            .with_agent_dir(self.base_config.agent_dir.clone());
        if let Some(ref sig_policy) = active_signal_policy
            && !sig_policy.isolation.is_guest()
            && sig_policy.output_target == SignalOutputTarget::OwnerDm
            && target_thread.channel_id == "signal"
        {
            run_ctx = run_ctx
                .with_source_session_id(session_id.clone())
                .with_signal_handoff(SignalHandoffMetadata {
                    signal_thread: target_thread.clone(),
                    rule_id: sig_policy.rule_id.clone(),
                    coalesce_key: sig_policy.coalesce_key.clone(),
                });
        }

        cached_state.set_signal_policy(active_signal_policy.clone());
        cached_state.set_background_wake(use_subagent_origin);
        cached_state.set_run_context(Some(run_ctx.clone()), chain_depth);
        let mut state_cleanup_guard =
            SignalRunStateGuard::new(Arc::clone(&cached_state), chain_depth);
        if cached.last_target != *run_ctx.target() {
            cached
                .session
                .reload()
                .await
                .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
            cached.last_target = run_ctx.target().clone();
            self.update_cached_target(&target_thread, run_ctx.target().clone());
        }

        let approvals_before = self.approvals.list_approvals(Some(&session_id))?.len();
        let active_live_sink = self
            .live_event_sink
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();

        let run_reply_to_message_id = run_ctx.reply_to_message_id().map(str::to_owned);
        let observer_guard = active_live_sink.as_ref().map(|sink| {
            emit_rpc_event(
                sink,
                &session_id,
                RpcStreamEvent::RunStarted {
                    claim_id: Some(claim.claim_id.clone()),
                    thread: serde_json::to_value(&target_thread).ok(),
                    reply_to_message_id: run_reply_to_message_id.clone(),
                },
            );
            spawn_live_event_forwarder(
                cached.session.observe(),
                session_id.clone(),
                Arc::clone(sink),
            )
        });

        cached_state.set_current_user_prompt(Some(prompt_text.clone()));
        let session_input = if inbound_images.is_empty() {
            SessionInput::new(prompt_text)
        } else {
            SessionInput::new(prompt_text).with_images(inbound_images)
        };
        let mut circuit_broken_recovery: Option<(String, u32)> = None;
        let run_turn = async {
            let mut prompt_result = if claim.recovered_from_crash
                && !has_approval_decision
                && cached.session.pending_recovery().is_some()
            {
                match cached
                    .session
                    .resume_interrupted(ReplayOptions::default())
                    .await
                {
                    Ok(ResumeOutcome::Completed(Some(agent_outcome))) => {
                        Ok(PromptOutcome::Agent(agent_outcome))
                    }
                    Ok(ResumeOutcome::Completed(None)) => Ok(PromptOutcome::Handled),
                    Ok(ResumeOutcome::NothingToResume) => {
                        cached.session.prompt(session_input).await
                    }
                    Ok(ResumeOutcome::CircuitBroken { run_id, attempts }) => {
                        circuit_broken_recovery = Some((run_id, attempts));
                        Ok(PromptOutcome::Handled)
                    }
                    Err(err) => Err(err),
                }
            } else {
                cached.session.prompt(session_input).await
            };

            // Residual steer reconciliation: if a live `steer` arrived just as the final non-tool turn
            // finished (missing the active loop's steer drain), drain the stranded queue right here
            // before ending the claim so the user's steer message is never orphaned.
            const MAX_RESIDUAL_STEER_CONTINUATIONS: usize = 2;
            for _ in 0..MAX_RESIDUAL_STEER_CONTINUATIONS {
                let Ok(ref outcome) = prompt_result else {
                    break;
                };
                if extract_run_finish_error(outcome).is_some() {
                    break;
                }
                let approvals_now = self
                    .approvals
                    .list_approvals(Some(&session_id))
                    .map(|a| a.len())
                    .unwrap_or(approvals_before);
                if approvals_now > approvals_before {
                    break;
                }
                if !cached.session.has_pending_messages() {
                    break;
                }
                let Ok(cleared) = cached.session.queue().clear().await else {
                    break;
                };
                let residual_texts: Vec<String> = cleared
                    .steering
                    .into_iter()
                    .chain(cleared.follow_up)
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
                    .collect();
                if residual_texts.is_empty() {
                    break;
                }
                let follow_text = residual_texts.join("\n\n");
                cached_state.append_steered_user_prompt(&follow_text);
                prompt_result = cached.session.prompt(SessionInput::new(follow_text)).await;
            }
            prompt_result
        };

        let timed_prompt_result = match timer_timeout_seconds {
            Some(secs) => tokio::time::timeout(std::time::Duration::from_secs(secs), run_turn)
                .await
                .map_err(|_| secs),
            None => Ok(run_turn.await),
        };

        let prompt_result = match timed_prompt_result {
            Ok(res) => res,
            Err(secs) => {
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    cached.session.abort_and_wait(),
                )
                .await;
                if let Some(guard) = observer_guard {
                    guard.finish().await;
                }
                let timeout_msg = format!("scheduled job timed out after {secs}s");
                if let Some(ref sink) = active_live_sink {
                    emit_rpc_event(
                        sink,
                        &session_id,
                        RpcStreamEvent::RunFinished {
                            claim_id: Some(claim.claim_id.clone()),
                            deferred_for_approval: false,
                            error: Some(timeout_msg.clone()),
                        },
                    );
                }
                let timeout_now_ms = advance_claim_now_ms(now_ms);
                state_cleanup_guard.clear();
                self.touch_cached_session(&target_thread, &session_id, &cached_jsonl_path);
                self.inbox.complete_claim(&claim.claim_id, timeout_now_ms)?;
                if let Some(ref ticker) = self.timer_ticker {
                    ticker.settle_claim(
                        claim,
                        TimerRunOutcome::timed_out(
                            timeout_now_ms,
                            Some(session_id.clone()),
                            timeout_msg,
                        ),
                    )?;
                }
                return Ok(DaemonClaimOutcome {
                    claim_id: claim.claim_id.clone(),
                    thread: target_thread,
                    session_id,
                    session_file: cached
                        .session
                        .location()
                        .file_path()
                        .map(Path::to_path_buf)
                        .or(Some(cached_jsonl_path)),
                    active_cwd: cached_state.active_cwd(),
                    active_workspace: cached_state.active_workspace_name(),
                    assistant_text: None,
                    finalize_outcome: FinalizeRunOutcome::SilentRun,
                    diagnostics: Vec::new(),
                    deferred_for_approval: false,
                });
            }
        };

        if let Some(guard) = observer_guard {
            guard.finish().await;
        }

        let prompt_outcome = match prompt_result {
            Ok(outcome) => outcome,
            Err(err) => {
                let err_msg = format!("session run failed: {err}");
                if let Some(ref sink) = active_live_sink {
                    emit_rpc_event(
                        sink,
                        &session_id,
                        RpcStreamEvent::RunFinished {
                            claim_id: Some(claim.claim_id.clone()),
                            deferred_for_approval: false,
                            error: Some(err_msg.clone()),
                        },
                    );
                }
                return Err(DaemonError::TransientStorage(err_msg));
            }
        };

        let all_approvals_after = match self.approvals.list_approvals(Some(&session_id)) {
            Ok(approvals) => approvals,
            Err(err) => {
                if let Some(ref sink) = active_live_sink {
                    emit_rpc_event(
                        sink,
                        &session_id,
                        RpcStreamEvent::RunFinished {
                            claim_id: Some(claim.claim_id.clone()),
                            deferred_for_approval: false,
                            error: Some(err.to_string()),
                        },
                    );
                }
                return Err(err);
            }
        };
        let deferred_for_approval = all_approvals_after.len() > approvals_before;
        let finish_error = if deferred_for_approval {
            None
        } else {
            extract_run_finish_error(&prompt_outcome)
        };
        if let Some(ref sink) = active_live_sink {
            for approval in all_approvals_after.iter().skip(approvals_before) {
                emit_rpc_event(
                    sink,
                    &session_id,
                    RpcStreamEvent::ApprovalRequested {
                        approval: serde_json::to_value(approval).unwrap_or(Value::Null),
                    },
                );
            }
            emit_rpc_event(
                sink,
                &session_id,
                RpcStreamEvent::RunFinished {
                    claim_id: Some(claim.claim_id.clone()),
                    deferred_for_approval,
                    error: finish_error,
                },
            );
        }
        if deferred_for_approval {
            // Ensure `finalize_run_output` sees the `ApprovalRequest` Outbox card even when
            // `ApprovalGatePlugin` used an earlier generation's `default_run_context`.
            if run_ctx.explicit_send_count() == 0 {
                run_ctx.record_explicit_send();
            }
            if let Some(newest_pending) = all_approvals_after.last() {
                let active_ws = cached_state
                    .active_workspace_name()
                    .or_else(|| run_ctx.workspace().map(str::to_owned));
                let checkpoint = match active_ws {
                    Some(ws) => TaskCheckpoint::for_workspace(
                        ws,
                        newest_pending.summary.clone(),
                        Some(format!("owner approval {}", newest_pending.approval_id)),
                        now_ms,
                    ),
                    None => TaskCheckpoint::global(
                        newest_pending.summary.clone(),
                        Some(format!("owner approval {}", newest_pending.approval_id)),
                        now_ms,
                    ),
                };
                let _ = self.outbox.save_task_checkpoint(&checkpoint);
            }
        }

        let mut assistant_text = extract_assistant_text(&prompt_outcome, deferred_for_approval);
        let finalize_now_ms = advance_claim_now_ms(now_ms);
        let effective_finalize_ctx = cached_state
            .effective_run_context()
            .unwrap_or_else(|| run_ctx.clone());
        if let Some((broken_run_id, attempts)) = circuit_broken_recovery {
            let digest = format!(
                "⚠️ Interrupted background task (`{broken_run_id}`) exceeded the crash-recovery restart limit ({attempts} consecutive attempts) and was halted to prevent a crash loop. Send a new message to continue."
            );
            let _ = self.outbox.enqueue_for_run(
                &effective_finalize_ctx,
                OutboxEnqueueRequest::new(
                    effective_finalize_ctx.target().clone(),
                    OutboundLevel::Urgent,
                    digest.clone(),
                ),
                finalize_now_ms,
            )?;
            assistant_text = Some(digest);
        }
        let finalize_outcome = self.outbox.finalize_run_output(
            &effective_finalize_ctx,
            assistant_text.as_deref(),
            finalize_now_ms,
        )?;

        state_cleanup_guard.clear();
        self.touch_cached_session(&target_thread, &session_id, &cached_jsonl_path);

        let diagnostics = if !cached.diagnostics_reported.swap(true, Ordering::AcqRel) {
            cached
                .session
                .runtime_inventory()
                .diagnostics()
                .iter()
                .map(|diag| diag.message.clone())
                .collect()
        } else {
            Vec::new()
        };

        self.inbox
            .complete_claim(&claim.claim_id, finalize_now_ms)?;
        if let Some(ref ticker) = self.timer_ticker {
            ticker.settle_claim(
                claim,
                TimerRunOutcome::completed(
                    finalize_now_ms,
                    Some(session_id.clone()),
                    assistant_text.clone().unwrap_or_default(),
                ),
            )?;
        }

        Ok(DaemonClaimOutcome {
            claim_id: claim.claim_id.clone(),
            thread: target_thread,
            session_id,
            session_file: cached
                .session
                .location()
                .file_path()
                .map(Path::to_path_buf)
                .or(Some(cached_jsonl_path)),
            active_cwd: cached_state.active_cwd(),
            active_workspace: cached_state.active_workspace_name(),
            assistant_text,
            finalize_outcome,
            diagnostics,
            deferred_for_approval,
        })
    }

    async fn execute_guest_claim(
        &self,
        claim: &InboxClaim,
        sig_policy: &SignalExecutionPolicy,
        now_ms: i64,
    ) -> Result<DaemonClaimOutcome, DaemonError> {
        let target_thread = claim.thread.clone();
        let _thread_turn_guard = self.thread_turn_gate(&target_thread).lock_owned().await;

        let claim_reply_to_message_id = claim.envelopes.iter().rev().find_map(|env| {
            env.external_message_id
                .as_deref()
                .map(str::trim)
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
        });
        let (resolved_target, reply_to_id) = match sig_policy.output_target {
            SignalOutputTarget::OwnerDm => (OutboxTarget::DefaultOwner, None),
            SignalOutputTarget::SourceThread => (
                OutboxTarget::thread(sig_policy.source_thread.clone()),
                claim_reply_to_message_id,
            ),
        };
        let run_ctx = build_signal_run_context(
            sig_policy,
            &target_thread,
            resolved_target,
            reply_to_id,
            now_ms,
        );

        // Preload and validate any configured public Guest `playbook.file` BEFORE acquiring the
        // session or sending a single token to the LLM, so missing/insecure/oversized playbooks
        // fail closed instead of tripping `PluginDriver::before_agent_start` error swallowing.
        let preloaded_playbook_file = if let Some(file) = sig_policy
            .playbook
            .as_ref()
            .and_then(|pb| pb.file.as_deref())
        {
            Some(load_validated_signal_playbook(
                &self.base_config.agent_dir,
                file,
            )?)
        } else {
            None
        };

        let prompt_text = render_guest_user_prompt(sig_policy, &claim.envelopes);

        let mut cached = self
            .acquire_guest_session_for_thread(&target_thread, sig_policy, &run_ctx)
            .await?;
        self.sync_cached_signal_model(&target_thread, &mut cached, Some(sig_policy))
            .await;

        let guest_state = cached
            .guest_state()
            .cloned()
            .ok_or_else(|| DaemonError::InvalidInput("expected guest session state".to_owned()))?;
        let turn_snapshot = GuestTurnSnapshot::from_claim_envelopes(
            sig_policy,
            &claim.envelopes,
            now_ms,
            preloaded_playbook_file,
        );
        guest_state.begin_turn(turn_snapshot);
        let mut turn_guard = GuestTurnGuard::new(Arc::clone(&guest_state));

        let session_id = cached.session.id();
        let prompt_outcome = cached
            .session
            .prompt(SessionInput::new(prompt_text))
            .await
            .map_err(|err| {
                DaemonError::TransientStorage(format!("guest session run failed: {err}"))
            })?;

        let assistant_text = extract_assistant_text(&prompt_outcome, false);
        let finalize_now_ms = advance_claim_now_ms(now_ms);
        let finalize_outcome = self.outbox.finalize_run_output(
            &run_ctx,
            assistant_text.as_deref(),
            finalize_now_ms,
        )?;

        turn_guard.clear();
        self.touch_cached_guest_session(&target_thread);

        let diagnostics = if !cached.diagnostics_reported.swap(true, Ordering::AcqRel) {
            cached
                .session
                .runtime_inventory()
                .diagnostics()
                .iter()
                .map(|diag| diag.message.clone())
                .collect()
        } else {
            Vec::new()
        };

        self.inbox
            .complete_claim(&claim.claim_id, finalize_now_ms)?;

        Ok(DaemonClaimOutcome {
            claim_id: claim.claim_id.clone(),
            thread: target_thread,
            session_id,
            session_file: None,
            active_cwd: self.guest_sandbox_dir.clone(),
            active_workspace: None,
            assistant_text,
            finalize_outcome,
            diagnostics,
            deferred_for_approval: false,
        })
    }

    fn collect_known_sessions(
        &self,
        now_ms: i64,
    ) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        let mut by_session_id: BTreeMap<String, DaemonSessionSummary> = BTreeMap::new();
        let pending_approvals = self.approvals.list_pending_approvals(None, now_ms)?;

        // 1. Persisted `.thread.json` session bindings on disk (includes sleeping / evicted sessions).
        if let Ok(entries) = fs::read_dir(&self.sessions_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                let Some(file_name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !file_name.ends_with(".thread.json") {
                    continue;
                }
                let Some(binding) = self.load_thread_binding_by_path(&path) else {
                    continue;
                };
                if binding.session_id.trim().is_empty()
                    || is_dream_thread(&binding.thread)
                    || binding.jsonl_path.file_name().and_then(|n| n.to_str())
                        == Some(DREAM_SESSION_FILENAME)
                {
                    continue;
                }

                let sidecar_path = self.workspace_sidecar_path_for_thread(&binding.thread);
                let persisted_ws = read_persisted_workspace_state(&sidecar_path).ok().flatten();
                let (workspace, cwd, worktree_path, branch) = match persisted_ws {
                    Some(ws) => (
                        ws.workspace_name,
                        ws.active_cwd,
                        ws.worktree.as_ref().map(|wt| wt.worktree_path.clone()),
                        ws.worktree.map(|wt| wt.branch),
                    ),
                    None => (None, self.home_dir.clone(), None, None),
                };

                let updated_at_ms = file_mtime_ms(&binding.jsonl_path)
                    .or_else(|| file_mtime_ms(&path))
                    .unwrap_or(now_ms);
                let pending_count = pending_approvals
                    .iter()
                    .filter(|appr| appr.session_id == binding.session_id)
                    .count();

                by_session_id.insert(
                    binding.session_id.clone(),
                    DaemonSessionSummary {
                        session_id: binding.session_id,
                        thread: binding.thread,
                        workspace,
                        cwd,
                        worktree_path,
                        branch,
                        session_jsonl_path: binding.jsonl_path,
                        is_running: false,
                        in_memory: false,
                        pending_approvals: pending_count,
                        updated_at_ms,
                    },
                );
            }
        }

        // 2. Overlay live in-memory cached sessions.
        let cached_entries: Vec<_> = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .cloned()
            .collect();

        for cached in cached_entries {
            let CachedSessionKind::Standard {
                ref state,
                ref jsonl_path,
            } = cached.kind
            else {
                continue;
            };
            if is_dream_thread(&cached.thread)
                || jsonl_path.file_name().and_then(|n| n.to_str()) == Some(DREAM_SESSION_FILENAME)
            {
                continue;
            }
            let sid = cached.session.id();
            let ws_state = state
                .workspace
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clone();
            let jsonl_path = cached
                .session
                .location()
                .file_path()
                .map(Path::to_path_buf)
                .unwrap_or_else(|| jsonl_path.clone());
            let updated_at_ms = file_mtime_ms(&jsonl_path).unwrap_or(now_ms);
            let pending_count = pending_approvals
                .iter()
                .filter(|appr| appr.session_id == sid)
                .count();

            by_session_id.insert(
                sid.clone(),
                DaemonSessionSummary {
                    session_id: sid,
                    thread: cached.thread,
                    workspace: ws_state.workspace_name,
                    cwd: ws_state.snapshot.cwd().to_path_buf(),
                    worktree_path: ws_state
                        .worktree
                        .as_ref()
                        .map(|wt| wt.worktree_path.clone()),
                    branch: ws_state.worktree.map(|wt| wt.branch),
                    session_jsonl_path: jsonl_path,
                    is_running: !cached.session.is_idle(),
                    in_memory: true,
                    pending_approvals: pending_count,
                    updated_at_ms,
                },
            );
        }

        let mut list: Vec<DaemonSessionSummary> = by_session_id.into_values().collect();
        list.sort_by(|left, right| {
            right
                .updated_at_ms
                .cmp(&left.updated_at_ms)
                .then_with(|| left.session_id.cmp(&right.session_id))
        });
        Ok(list)
    }

    fn resolve_target_summary(
        &self,
        target: &str,
        now_ms: i64,
    ) -> Result<DaemonSessionSummary, DaemonError> {
        let trimmed = target.trim();
        let all = self.collect_known_sessions(now_ms)?;
        if all.is_empty() {
            return Err(DaemonError::InvalidInput(
                "no daemon sessions exist yet".to_owned(),
            ));
        }
        if trimmed.is_empty() || trimmed == "latest" {
            return Ok(all[0].clone());
        }
        if let Some(exact) = all.iter().find(|s| s.session_id == trimmed) {
            return Ok(exact.clone());
        }
        if let Some(by_thread) = all.iter().find(|s| s.thread.to_string() == trimmed) {
            return Ok(by_thread.clone());
        }
        let prefix_matches: Vec<&DaemonSessionSummary> = all
            .iter()
            .filter(|s| s.session_id.starts_with(trimmed))
            .collect();
        match prefix_matches.as_slice() {
            [single] => Ok((*single).clone()),
            [] => Err(DaemonError::InvalidInput(format!(
                "unknown daemon session target: {trimmed:?}"
            ))),
            _ => Err(DaemonError::InvalidInput(format!(
                "ambiguous daemon session prefix {trimmed:?} matches {} sessions",
                prefix_matches.len()
            ))),
        }
    }
}

#[async_trait]
impl DaemonSessionHost for DaemonSessionRunner {
    fn set_live_event_sink(&self, sink: Option<LiveEventSink>) {
        *self
            .live_event_sink
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = sink;
    }

    async fn execute_claim(&self, claim: InboxClaim) -> Result<HostClaimOutcome, DaemonError> {
        let outcome = DaemonSessionRunner::execute_claim(self, claim).await?;
        Ok(HostClaimOutcome {
            claim_id: outcome.claim_id,
            thread: outcome.thread,
            session_id: outcome.session_id,
            session_jsonl_path: outcome.session_file,
            active_cwd: outcome.active_cwd,
            active_workspace: outcome.active_workspace,
            deferred_for_approval: outcome.deferred_for_approval,
            diagnostics: outcome.diagnostics,
        })
    }

    async fn evict_idle_sessions(&self) -> usize {
        DaemonSessionRunner::evict_idle_sessions(self).await
    }

    fn active_in_memory_session_count(&self) -> usize {
        self.cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    fn thread_for_session(&self, session_id: &str) -> Option<ThreadKey> {
        self.lookup_thread_for_session_id(session_id)
    }

    async fn list_sessions(&self, now_ms: i64) -> Result<Vec<DaemonSessionSummary>, DaemonError> {
        self.collect_known_sessions(now_ms)
    }

    async fn session_snapshot_v2(
        &self,
        target: &str,
        now_ms: i64,
    ) -> Result<UnifiedSessionSnapshotV2, DaemonError> {
        let summary = self.resolve_target_summary(target, now_ms)?;
        let maybe_cached = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&summary.thread)
            .cloned();

        let messages = if let Some(ref cached) = maybe_cached {
            Arc::unwrap_or_clone(cached.session.snapshot().agent.messages)
        } else if summary.session_jsonl_path.is_file() {
            let jsonl_path = summary.session_jsonl_path.clone();
            tokio::task::spawn_blocking(move || {
                let doc = pi_session_store::read_jsonl(&jsonl_path)
                    .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
                doc.context()
                    .map(|ctx| ctx.runtime_messages())
                    .map_err(|err| DaemonError::TransientStorage(err.to_string()))
            })
            .await
            .map_err(|err| {
                DaemonError::TransientStorage(format!(
                    "session_snapshot_v2 blocking task failed: {err}"
                ))
            })??
        } else {
            Vec::new()
        };

        let pending_approvals = self
            .approvals
            .list_pending_approvals(Some(&summary.session_id), now_ms)?;

        Ok(UnifiedSessionSnapshotV2 {
            session_id: summary.session_id,
            epoch: 0,
            seq: 0,
            thread: summary.thread,
            workspace: summary.workspace,
            cwd: summary.cwd,
            worktree_path: summary.worktree_path,
            branch: summary.branch,
            session_jsonl_path: summary.session_jsonl_path,
            is_running: summary.is_running,
            in_memory: summary.in_memory,
            messages,
            pending_approvals,
        })
    }

    async fn steer_or_resolve_idle_session(
        &self,
        target: &str,
        text: &str,
    ) -> Result<(String, ThreadKey, bool), DaemonError> {
        let summary = self.resolve_target_summary(target, pi_core::time::unix_timestamp_ms())?;
        let maybe_cached = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&summary.thread)
            .cloned();

        if let Some(cached) = maybe_cached
            && !cached.session.is_idle()
        {
            cached
                .session
                .steer(text.to_owned())
                .await
                .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
            return Ok((summary.session_id, summary.thread, true));
        }
        Ok((summary.session_id, summary.thread, false))
    }

    fn mid_run_prompt_mode(&self) -> MidRunPromptMode {
        DaemonSessionRunner::mid_run_prompt_mode(self)
    }

    fn prompt_debounce_ms(&self) -> u64 {
        DaemonSessionRunner::prompt_debounce_ms(self)
    }

    async fn try_steer_active_thread(
        &self,
        thread: &ThreadKey,
        envelope: &InboundEnvelope,
    ) -> Result<bool, DaemonError> {
        // Never bypass Owner DM quote-reply Transfer & Detach for unconsumed signal cards.
        if let Some(card_msg_id) = thread
            .thread_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            && self
                .signal_rules
                .lookup_handoff(&thread.channel_id, &thread.conversation_id, card_msg_id)?
                .is_some()
        {
            return Ok(false);
        }

        let maybe_cached = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(thread)
            .cloned();

        let Some(cached) = maybe_cached else {
            return Ok(false);
        };
        let Some(cached_state) = cached.standard_state() else {
            return Ok(false);
        };
        if cached.session.is_idle() {
            return Ok(false);
        }

        let (text, images) = render_inbound_envelope(envelope).await;
        if text.trim().is_empty() && images.is_empty() {
            return Ok(false);
        }
        let input = if images.is_empty() {
            SessionInput::new(text.clone())
        } else {
            SessionInput::new(text.clone()).with_images(images)
        };
        cached
            .session
            .steer(input)
            .await
            .map_err(|err| DaemonError::TransientStorage(err.to_string()))?;
        cached_state.append_steered_user_prompt(&text);
        Ok(true)
    }

    async fn interrupt_session(&self, target: &str) -> Result<(String, bool), DaemonError> {
        let trimmed = target.trim();
        if !trimmed.is_empty() && trimmed != "latest" {
            let cached_entries: Vec<_> = self
                .cache
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .values()
                .cloned()
                .collect();
            if let Some((session_id, cached)) = cached_entries.into_iter().find_map(|cached| {
                let sid = cached.session.id();
                (sid == trimmed || cached.thread.to_string() == trimmed).then_some((sid, cached))
            }) {
                let was_running = !cached.session.is_idle();
                cached.session.abort();
                return Ok((session_id, was_running));
            }
        }

        let summary = self.resolve_target_summary(target, pi_core::time::unix_timestamp_ms())?;
        let maybe_cached = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&summary.thread)
            .cloned();

        if let Some(cached) = maybe_cached {
            let was_running = !cached.session.is_idle();
            cached.session.abort();
            return Ok((summary.session_id, was_running));
        }
        Ok((summary.session_id, false))
    }

    async fn release_session_lease(
        &self,
        target: &str,
    ) -> Result<SessionLeaseRelease, DaemonError> {
        let summary = self.resolve_target_summary(target, pi_core::time::unix_timestamp_ms())?;
        let maybe_cached = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&summary.thread)
            .cloned();

        if let Some(cached) = maybe_cached {
            cached.session.abort_and_wait().await;
            let _ = DaemonSessionRunner::release_session_lease(self, &summary.thread).await;
        }

        let final_jsonl_path = if summary.session_jsonl_path.exists() {
            summary.session_jsonl_path
        } else {
            PathBuf::from(&summary.session_jsonl_path)
        };

        Ok(SessionLeaseRelease {
            session_id: summary.session_id,
            thread: summary.thread,
            session_jsonl_path: final_jsonl_path,
            cwd: summary.cwd,
            worktree_path: summary.worktree_path,
            branch: summary.branch,
        })
    }

    async fn handoff_session(
        &self,
        thread: &ThreadKey,
        session_id_or_path: &str,
    ) -> Result<DaemonHandoffReport, DaemonError> {
        let target_path = self
            .resolve_adoptable_session_path(session_id_or_path)
            .await?;
        let canonical = fs::canonicalize(&target_path).unwrap_or(target_path);
        let session_id = self.adopt_session(thread, &canonical).await?;
        Ok(DaemonHandoffReport {
            session_id,
            thread: thread.clone(),
            session_jsonl_path: canonical,
        })
    }

    fn list_worktrees(&self) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        self.worktrees
            .list()
            .map(|list| list.into_iter().map(to_worktree_info).collect())
            .map_err(DaemonError::InvalidInput)
    }

    fn prune_worktrees(&self, max_idle_ms: i64) -> Result<Vec<DaemonWorktreeInfo>, DaemonError> {
        self.worktrees
            .prune_clean_idle(max_idle_ms)
            .map(|list| list.into_iter().map(to_worktree_info).collect())
            .map_err(DaemonError::InvalidInput)
    }

    async fn reload_host(&self) -> Result<Vec<String>, DaemonError> {
        DaemonSessionRunner::reload_host(self).await
    }

    async fn handle_control_action(
        &self,
        thread: &ThreadKey,
        action: ControlAction,
        ctx: &DaemonControlContext,
        now_ms: i64,
    ) -> Result<ControlReply, DaemonError> {
        DaemonSessionRunner::handle_control_action(self, thread, action, ctx, now_ms).await
    }

    async fn run_dream(&self, force: bool, now_ms: i64) -> Result<DaemonDreamReport, DaemonError> {
        DaemonSessionRunner::run_dream(self, force, now_ms).await
    }

    async fn run_dream_with_options(
        &self,
        force: bool,
        focus: Option<String>,
        dry_run: bool,
        now_ms: i64,
    ) -> Result<DaemonDreamReport, DaemonError> {
        DaemonSessionRunner::run_dream_with_request(
            self,
            DreamRunRequest {
                force,
                focus,
                dry_run,
            },
            now_ms,
        )
        .await
    }

    fn dream_status(&self) -> Result<DaemonDreamStatusReport, DaemonError> {
        let snap = DaemonSessionRunner::wiki_dream_status(self)?;
        Ok(DaemonDreamStatusReport {
            current_revision: snap.current_revision,
            page_count: snap.page_count,
            pending_inbox_notes: snap.pending_inbox_notes,
            pending_review_run_id: snap.pending_review_run_id,
            pending_review_summary: snap.pending_review_summary,
            unanalyzed_sessions: snap.unanalyzed_sessions,
            analyzed_pending_reduce_sessions: snap.analyzed_pending_reduce_sessions,
            publish_mode: snap.publish_mode.as_str().to_owned(),
            dreaming: snap.dreaming_state,
        })
    }

    async fn dream_apply(
        &self,
        run_id: &str,
        now_ms: i64,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        let res = DaemonSessionRunner::apply_dream_run(self, run_id, now_ms).await?;
        Ok(DaemonDreamActionReport {
            action: res.action,
            run_id: res.run_id,
            revision: res.revision,
            message: res.message,
        })
    }

    async fn dream_discard(
        &self,
        run_id: &str,
        now_ms: i64,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        let res = DaemonSessionRunner::discard_dream_run(self, run_id, now_ms).await?;
        Ok(DaemonDreamActionReport {
            action: res.action,
            run_id: res.run_id,
            revision: res.revision,
            message: res.message,
        })
    }

    fn dream_history(&self) -> Result<Vec<DaemonWikiRevisionSummary>, DaemonError> {
        let manifests = DaemonSessionRunner::wiki_dream_history(self)?;
        Ok(manifests
            .into_iter()
            .map(|m| DaemonWikiRevisionSummary {
                revision: m.revision,
                parent_revision: m.parent_revision,
                run_id: m.run_id,
                page_count: m.page_count,
                published_at_ms: m.published_at_ms,
                sha256: m.sha256,
            })
            .collect())
    }

    async fn dream_rollback(
        &self,
        target_revision: Option<u64>,
        now_ms: i64,
    ) -> Result<DaemonDreamActionReport, DaemonError> {
        let res = DaemonSessionRunner::rollback_wiki(self, target_revision, now_ms).await?;
        Ok(DaemonDreamActionReport {
            action: res.action,
            run_id: res.run_id,
            revision: res.revision,
            message: res.message,
        })
    }

    fn dreaming_state(&self) -> Result<Option<DreamingState>, DaemonError> {
        DaemonSessionRunner::dreaming_state(self)
    }

    fn should_run_idle_dream(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<bool, DaemonError> {
        DaemonSessionRunner::should_run_idle_dream(
            self,
            now_ms,
            active_runs,
            last_ordinary_activity_ms,
        )
    }

    fn next_idle_dream_at_ms(
        &self,
        now_ms: i64,
        last_ordinary_activity_ms: i64,
    ) -> Result<Option<i64>, DaemonError> {
        DaemonSessionRunner::next_idle_dream_at_ms(self, now_ms, last_ordinary_activity_ms)
    }

    async fn poll_idle_dream(
        &self,
        now_ms: i64,
        active_runs: usize,
        last_ordinary_activity_ms: i64,
    ) -> Result<Option<DaemonDreamReport>, DaemonError> {
        DaemonSessionRunner::poll_idle_dream(self, now_ms, active_runs, last_ordinary_activity_ms)
            .await
    }

    async fn shutdown(&self) -> Result<(), DaemonError> {
        DaemonSessionRunner::shutdown(self).await
    }
}
