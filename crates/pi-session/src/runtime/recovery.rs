use std::collections::HashSet;
use std::sync::Arc;

use pi_agent::PiRuntime;
use pi_agent::{AgentLoopOutcome, AgentLoopStop, ToolCallRecoveryPlan};
use pi_contract::FrozenRegistries;
use pi_core::{
    AgentContext, AssistantMessage, ContentBlock, Message, ModelId, ProviderId, StopReason,
    TextContent, ToolCallId, ToolReplay, ToolResultMessage,
};
use serde::{Deserialize, Serialize};

use super::activity::{ActivityGuard, ActivityPhase, RecoveredQueue};
use super::context::ContextActivation;
use super::{CompactionActivation, Generation};
use crate::{
    AgentMessage, CompactionReason, EntryOrder, LaneOperationState, LaneRecordEntry, MAIN_LANE,
    NewLaneRecord, OperationError, OperationIntent, OperationKind, OperationOutcome,
    ProvisionedEntry, RecordQuery, SessionEntry, SessionError, SessionStore, StepKind,
    next_unique_id, now_ms,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplayOptions {
    pub restart_limit: u32,
}

impl Default for ReplayOptions {
    fn default() -> Self {
        Self { restart_limit: 5 }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub enum PendingRecoveryPhase {
    ModelStep,
    DeferredPoll {
        provider: ProviderId,
        model_id: ModelId,
        handle_id: String,
    },
    ToolBatch,
    Compaction,
    Navigation,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingToolSummary {
    pub tool_index: usize,
    pub tool_call_id: ToolCallId,
    pub tool_name: String,
    pub started: bool,
    pub result_exists: bool,
    pub can_replay_safely: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingRecoverySummary {
    pub run_id: String,
    pub kind: OperationKind,
    pub phase: PendingRecoveryPhase,
    pub unresolved_tools: Vec<PendingToolSummary>,
    pub consecutive_restarts: u32,
}

#[derive(Debug, Clone)]
pub enum ResumeOutcome {
    NothingToResume,
    Completed(Option<AgentLoopOutcome>),
    CircuitBroken { run_id: String, attempts: u32 },
}

/// Phase 1 (`open_session`): commits accepted `pending_writes` in a single `LaneState::step`
/// batch (at most 1 `reduce_lane_operation` pass total) with zero provider or tool I/O.
pub(super) async fn prepare_phase_one_recovery(
    log: &SessionStore,
    runtime: &PiRuntime,
    mut plan: SessionRecoveryPlan,
) -> Result<
    (
        RecoveredQueue,
        Option<PendingRecoverySummary>,
        Option<crate::LaneState>,
    ),
    SessionError,
> {
    if !plan.pending_writes.is_empty() {
        if let Some(lane_state) = plan.lane_state.take() {
            let timestamp_ms = now_ms();
            let (stepped_lane, _) = log
                .commit_with(move |session_state| {
                    let (next_lane, mutations, _) = lane_state
                        .step_at_seq(
                            session_state.sequence(),
                            timestamp_ms,
                            crate::LaneAction::CommitPendingWrites,
                        )
                        .map_err(|err| crate::HistoryError::InvalidPayload(err.to_string()))?;
                    let batch = session_state.validate(mutations.into_vec())?;
                    Ok((next_lane, batch))
                })
                .await?;
            plan.operation = stepped_lane.operation.clone();
            plan.lane_state = Some(stepped_lane);
            plan.pending_writes.clear();
        } else {
            for target in std::mem::take(&mut plan.pending_writes) {
                log.append_entry(target, MAIN_LANE).await?;
            }
        }
    }

    let records = log.find_records(&RecordQuery {
        order: EntryOrder::OldestFirst,
        ..RecordQuery::default()
    })?;

    let Some(operation) = plan.operation else {
        let recovered = RecoveredQueue::recover(log, &records, Vec::new()).await?;
        return Ok((recovered, None, plan.lane_state));
    };

    let started_seq = plan.started_seq.unwrap_or(0);
    let anchor_seq = compute_recovery_anchor_seq(log, started_seq)?;
    let consecutive_restarts =
        log.consecutive_recovery_attempts(MAIN_LANE, &operation.id, anchor_seq)?;
    let recovered = RecoveredQueue::recover_idle_next_run(log, &records, &operation)?;
    let summary = summarize_operation(&operation, consecutive_restarts, &runtime.registries());
    Ok((recovered, Some(summary), plan.lane_state))
}

/// Read-only recovery preparation shared by generation configuration and journal repair.
/// Only interrupted sessions require the reducer's complete document view.
#[derive(Default)]
pub(crate) struct SessionRecoveryPlan {
    pub(crate) lane_state: Option<crate::LaneState>,
    pub(crate) pending_writes: Vec<ProvisionedEntry>,
    pub(crate) operation: Option<LaneOperationState>,
    pub(crate) started_seq: Option<u64>,
    #[cfg(test)]
    pub(crate) reduction_passes: usize,
}

impl SessionRecoveryPlan {
    pub(crate) fn prepare(log: &SessionStore) -> Result<Self, SessionError> {
        let open_operations = log.find_open_operations(MAIN_LANE, None)?;
        let Some(started) = open_operations.first() else {
            return Ok(Self::default());
        };
        // Reducer recovery runs at most once per interrupted session open; settled
        // sessions never materialize a SessionDocument during startup.
        let document = log.shared_document()?;
        let branch = document.branch()?;
        let (state, _) = crate::history::reduce_lane_operation(
            &crate::RecordLogSlice {
                lane: MAIN_LANE.to_string(),
                open_operations: open_operations.clone(),
                records: document
                    .records
                    .iter()
                    .filter(|record| record.lane == MAIN_LANE)
                    .cloned()
                    .collect(),
                entries: document.entries.clone(),
            },
            document
                .lanes
                .iter()
                .find(|lane| lane.lane == MAIN_LANE)
                .and_then(|lane| lane.leaf_id.as_deref()),
            &branch
                .iter()
                .filter(|entry| entry.seq > started.seq)
                .map(|entry| (*entry).clone())
                .collect::<Vec<_>>(),
        )
        .map_err(|error| {
            SessionError::invalid_payload(format!("invalid interrupted operation log: {error}"))
        })?;
        Ok(match state.operation.clone() {
            Some(operation) => Self {
                lane_state: Some(state),
                pending_writes: operation.pending_writes.clone(),
                operation: Some(operation),
                started_seq: Some(started.seq),
                #[cfg(test)]
                reduction_passes: 1,
            },
            None => Self::default(),
        })
    }

    pub(crate) fn configuration(
        &self,
        log: &SessionStore,
    ) -> Result<crate::RestoredSessionConfiguration, SessionError> {
        let mut active_tools = log.selected_active_tools()?;
        let header = log.header();
        let mut historical_selected_tool_names = header.initial_active_tools()?.unwrap_or_default();
        for record in log.find_entries(&crate::EntryQuery {
            entry_type: Some(crate::SessionEntryType::ActiveToolsChange),
            order: EntryOrder::OldestFirst,
            ..Default::default()
        })? {
            if let SessionEntry::ActiveToolsChange(change) = record.entry.as_ref() {
                historical_selected_tool_names.extend(change.active_tool_names.iter().cloned());
            }
        }
        for target in &self.pending_writes {
            if let SessionEntry::ActiveToolsChange(change) = target.entry.as_ref() {
                active_tools = Some(change.active_tool_names.clone());
                historical_selected_tool_names.extend(change.active_tool_names.iter().cloned());
            }
        }
        let mut seen = HashSet::new();
        historical_selected_tool_names.retain(|name| seen.insert(name.clone()));
        Ok(crate::RestoredSessionConfiguration {
            historical_selected_tool_names,
            active_tools: active_tools.map_or(
                crate::RestoredToolSelection::RuntimeDefault,
                crate::RestoredToolSelection::Selected,
            ),
        })
    }
}

pub(crate) fn compute_recovery_anchor_seq(
    log: &SessionStore,
    started_seq: u64,
) -> Result<u64, SessionError> {
    let max_entry_seq = log
        .branch_entries()?
        .iter()
        .filter(|entry| {
            !matches!(
                entry.entry.as_ref(),
                SessionEntry::ModelChange(_)
                    | SessionEntry::ThinkingLevelChange(_)
                    | SessionEntry::ActiveToolsChange(_)
            )
        })
        .map(|entry| entry.seq)
        .max()
        .unwrap_or(started_seq);
    Ok(started_seq.max(max_entry_seq))
}

fn summarize_operation(
    operation: &LaneOperationState,
    consecutive_restarts: u32,
    registries: &FrozenRegistries,
) -> PendingRecoverySummary {
    let phase = match operation.kind {
        OperationKind::Compaction => PendingRecoveryPhase::Compaction,
        OperationKind::Navigation => PendingRecoveryPhase::Navigation,
        OperationKind::Run => {
            if let Some(deferred) = &operation.deferred {
                PendingRecoveryPhase::DeferredPoll {
                    provider: deferred.provider.clone(),
                    model_id: deferred.model_id.clone(),
                    handle_id: deferred.id.clone(),
                }
            } else if operation
                .tool_batch
                .as_ref()
                .is_some_and(|batch| batch.unresolved)
            {
                PendingRecoveryPhase::ToolBatch
            } else if operation
                .step
                .as_ref()
                .is_some_and(|step| step.kind == StepKind::Compaction)
            {
                PendingRecoveryPhase::Compaction
            } else {
                PendingRecoveryPhase::ModelStep
            }
        }
    };

    let unresolved_tools = operation
        .tool_batch
        .as_ref()
        .map(|batch| {
            batch
                .calls
                .iter()
                .filter(|call| !call.result_exists)
                .map(|call| {
                    let can_replay_safely = match &call.started {
                        Some(started) => match started.record.as_ref() {
                            LaneRecordEntry::ToolStarted { replay, .. } => {
                                *replay == ToolReplay::Safe
                                    && registries.tool(&call.tool_call.name).is_some_and(|tool| {
                                        tool.replay_policy() == ToolReplay::Safe
                                    })
                            }
                            _ => false,
                        },
                        None => !batch.truncated,
                    };
                    PendingToolSummary {
                        tool_index: call.tool_index,
                        tool_call_id: call.tool_call.id.clone(),
                        tool_name: call.tool_call.name.clone(),
                        started: call.started.is_some(),
                        result_exists: call.result_exists,
                        can_replay_safely,
                    }
                })
                .collect()
        })
        .unwrap_or_default();

    PendingRecoverySummary {
        run_id: operation.id.clone(),
        kind: operation.kind,
        phase,
        unresolved_tools,
        consecutive_restarts,
    }
}

fn interrupted_tool_result_entry(
    tool_call_id: ToolCallId,
    tool_name: String,
    reason: String,
) -> Result<Arc<SessionEntry>, SessionError> {
    let message = Message::tool_result(ToolResultMessage {
        duration_ms: None,
        tool_call_id,
        tool_name,
        content: vec![ContentBlock::Text(TextContent::new(reason))],
        details: Some(pi_core::json::parse_raw_value(b"{}").expect("static JSON is valid")),
        usage: None,
        added_tool_names: None,
        is_error: true,
        timestamp_ms: now_ms(),
    });
    let wire = AgentMessage::from_message(message)?;
    Ok(Arc::new(SessionEntry::message(wire)))
}

impl Generation {
    /// Returns the read-only summary of an interrupted operation awaiting explicit
    /// [`Self::resume_interrupted`] or [`Self::abandon_interrupted`], if any.
    pub(crate) fn pending_recovery(&self) -> Option<PendingRecoverySummary> {
        self.events.snapshot_arc().pending_recovery.clone()
    }

    pub(super) fn clear_pending_recovery(&self) {
        if self.events.snapshot_arc().pending_recovery.is_some() {
            self.events.set_pending_recovery(None);
        }
    }

    /// Explicitly closes a pending interrupted operation without re-executing any
    /// tools or provider requests, persisting interrupted `ToolResult` entries for
    /// unresolved tool calls so no dangling `toolCall` remains in the v4 journal.
    pub async fn abandon_interrupted(&self) -> Result<bool, SessionError> {
        let _operation = self.activity.begin(ActivityPhase::Updating).await;
        self.ensure_open()?;
        self.abandon_interrupted_locked().await
    }

    pub(crate) async fn abandon_interrupted_locked(&self) -> Result<bool, SessionError> {
        let has_pending = self.pending_recovery().is_some();
        if !has_pending
            && self
                .log
                .find_open_operations(MAIN_LANE, Some(1))?
                .is_empty()
        {
            return Ok(false);
        }

        let plan = SessionRecoveryPlan::prepare(&self.log)?;
        for target in plan.pending_writes {
            self.log.append_entry(target, MAIN_LANE).await?;
        }
        let Some(op) = plan.operation else {
            self.clear_pending_recovery();
            return Ok(false);
        };

        if let Some(handle) = &op.deferred {
            self.runtime.cancel_deferred_best_effort(handle).await;
        }

        self.persist_unresolved_tool_errors(&op, |name, started| {
            if started {
                format!(
                    "Tool \"{name}\" was interrupted before recording a result and may have partially run. Continue without assuming it succeeded."
                )
            } else {
                format!("Tool \"{name}\" was not executed because the previous run was interrupted.")
            }
        })
        .await?;

        self.activity
            .absorb_abandoned_operation_queues(op.missing_initial_messages)
            .await?;

        self.log
            .append_record(NewLaneRecord {
                id: next_unique_id("recovery"),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::OperationFinished {
                    run_id: op.id,
                    outcome: OperationOutcome::Aborted,
                    error: Some(OperationError {
                        code: "interrupted".to_string(),
                        message: "operation was interrupted before completion".to_string(),
                    }),
                    suspend_reason: None,
                }),
            })
            .await?;
        self.clear_pending_recovery();
        Ok(true)
    }

    async fn persist_unresolved_tool_errors(
        &self,
        op: &LaneOperationState,
        format_reason: impl Fn(&str, bool) -> String,
    ) -> Result<(), SessionError> {
        let Some(batch) = &op.tool_batch else {
            return Ok(());
        };
        if !batch.unresolved {
            return Ok(());
        }
        let mut provisioned_entries = Vec::new();
        for call in &batch.calls {
            if call.result_exists {
                continue;
            }
            let (id, started) = match &call.started {
                Some(record) => match record.record.as_ref() {
                    LaneRecordEntry::ToolStarted {
                        result_entry_id, ..
                    } => (result_entry_id.clone(), true),
                    _ => (next_unique_id("entry"), false),
                },
                None => (next_unique_id("entry"), false),
            };
            let entry = interrupted_tool_result_entry(
                call.tool_call.id.clone(),
                call.tool_call.name.clone(),
                format_reason(&call.tool_call.name, started),
            )?;
            provisioned_entries.push(ProvisionedEntry { id, entry });
        }
        if !provisioned_entries.is_empty() {
            let committed = self
                .log
                .append_provisioned_batch_records(provisioned_entries)
                .await?;
            let context = self.context_updates.current()?;
            self.context_updates.activate_and_publish(
                &context,
                &committed,
                ContextActivation::KeepConfiguration,
                crate::EntryAppendOrigin::Agent,
            )?;
        }
        Ok(())
    }

    /// Explicitly resumes an interrupted operation using opt-in dual-end `Safe`
    /// tool replay and crash-loop circuit breaking.
    #[cfg(test)]
    pub(crate) async fn resume_interrupted(
        &self,
        options: ReplayOptions,
    ) -> Result<ResumeOutcome, SessionError> {
        let operation = self.begin_submission_gate(ActivityPhase::Running).await;
        self.resume_interrupted_locked(operation, options).await
    }

    pub(crate) async fn resume_interrupted_locked(
        &self,
        _operation: ActivityGuard<'_>,
        options: ReplayOptions,
    ) -> Result<ResumeOutcome, SessionError> {
        self.ensure_open()?;

        let mut plan = SessionRecoveryPlan::prepare(&self.log)?;
        if !plan.pending_writes.is_empty() {
            if let Some(lane_state) = plan.lane_state.take() {
                let timestamp_ms = now_ms();
                let (stepped_lane, _) = self
                    .log
                    .commit_with(move |session_state| {
                        let (next_lane, mutations, _) = lane_state
                            .step_at_seq(
                                session_state.sequence(),
                                timestamp_ms,
                                crate::LaneAction::CommitPendingWrites,
                            )
                            .map_err(|err| crate::HistoryError::InvalidPayload(err.to_string()))?;
                        let batch = session_state.validate(mutations.into_vec())?;
                        Ok((next_lane, batch))
                    })
                    .await?;
                plan.operation = stepped_lane.operation.clone();
                plan.lane_state = Some(stepped_lane);
                plan.pending_writes.clear();
            } else {
                for target in std::mem::take(&mut plan.pending_writes) {
                    self.log.append_entry(target, MAIN_LANE).await?;
                }
            }
        }
        let Some(op) = plan.operation else {
            self.clear_pending_recovery();
            return Ok(ResumeOutcome::NothingToResume);
        };
        let started_seq = plan.started_seq.unwrap_or(0);
        let anchor_seq = compute_recovery_anchor_seq(&self.log, started_seq)?;
        let consecutive = self
            .log
            .consecutive_recovery_attempts(MAIN_LANE, &op.id, anchor_seq)?;

        if consecutive >= options.restart_limit {
            let limit = options.restart_limit;
            self.persist_unresolved_tool_errors(&op, |name, _| {
                format!(
                    "Tool \"{name}\" was aborted because recovery exceeded the restart limit ({limit})."
                )
            })
            .await?;
            self.activity
                .absorb_abandoned_operation_queues(op.missing_initial_messages)
                .await?;
            let run_id = op.id;
            self.log
                .append_record(NewLaneRecord {
                    id: next_unique_id("recovery-circuit-break"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::OperationFinished {
                        run_id: run_id.clone(),
                        outcome: OperationOutcome::Failed,
                        error: Some(OperationError {
                            code: "restart_limit".to_string(),
                            message: format!(
                                "interrupted operation exceeded restart limit ({limit})"
                            ),
                        }),
                        suspend_reason: None,
                    }),
                })
                .await?;
            self.clear_pending_recovery();
            return Ok(ResumeOutcome::CircuitBroken {
                run_id,
                attempts: consecutive,
            });
        }

        // Persist the attempt marker BEFORE running any potentially crashing tool or provider step.
        self.log
            .record_recovery_attempt(MAIN_LANE, &op.id, anchor_seq, consecutive.saturating_add(1))
            .await?;
        self.clear_pending_recovery();

        match &op.intent {
            OperationIntent::Compaction {
                custom_instructions,
                result_entry_id,
            } => {
                if self.log.get_entry(result_entry_id).is_none() {
                    let _ = self
                        .activity
                        .record_step_attempt_for_run(
                            &op.id,
                            StepKind::Compaction,
                            Some(CompactionReason::Manual),
                        )
                        .await?;
                    self.resume_standalone_compaction_locked(
                        &op.id,
                        custom_instructions.clone(),
                        result_entry_id.clone(),
                    )
                    .await?;
                } else {
                    self.log
                        .append_record(NewLaneRecord {
                            id: next_unique_id("compaction-finish"),
                            lane: MAIN_LANE.to_string(),
                            record: Arc::new(LaneRecordEntry::OperationFinished {
                                run_id: op.id.clone(),
                                outcome: OperationOutcome::Completed,
                                error: None,
                                suspend_reason: None,
                            }),
                        })
                        .await?;
                }
                Ok(ResumeOutcome::Completed(None))
            }
            OperationIntent::Navigation {
                target_id,
                summarize,
                custom_instructions,
                label,
                summary_entry_id,
            } => {
                if *summarize
                    && let Some(summary_id) = summary_entry_id
                    && self.log.get_entry(summary_id).is_none()
                    && let Some(leaf) = target_id.as_deref()
                {
                    let _ = self
                        .activity
                        .record_step_attempt_for_run(&op.id, StepKind::BranchSummary, None)
                        .await?;
                    self.resume_standalone_branch_summary_locked(
                        &op.id,
                        leaf,
                        custom_instructions.clone(),
                        label.clone(),
                        summary_id.clone(),
                    )
                    .await?;
                } else {
                    if self.log.leaf_id() != *target_id {
                        let context = self.log.context_at_with_options(
                            target_id.as_deref(),
                            self.context_updates.options(),
                        )?;
                        self.context_updates
                            .checkout(target_id.as_deref(), &context)
                            .await?;
                    }
                    self.log
                        .append_record(NewLaneRecord {
                            id: next_unique_id("navigation-finish"),
                            lane: MAIN_LANE.to_string(),
                            record: Arc::new(LaneRecordEntry::OperationFinished {
                                run_id: op.id.clone(),
                                outcome: OperationOutcome::Completed,
                                error: None,
                                suspend_reason: None,
                            }),
                        })
                        .await?;
                }
                Ok(ResumeOutcome::Completed(None))
            }
            OperationIntent::Run { .. } => self.resume_run_operation_locked(op).await,
        }
    }

    async fn resume_standalone_compaction_locked(
        &self,
        op_id: &str,
        custom_instructions: Option<String>,
        result_entry_id: String,
    ) -> Result<(), SessionError> {
        let completed = self
            .run_compaction_with_provisioned_id_locked(
                CompactionReason::Manual,
                false,
                custom_instructions,
                CompactionActivation::Immediate,
                Some(result_entry_id),
            )
            .await;
        let (outcome, error) = match &completed {
            Ok(_) => (OperationOutcome::Completed, None),
            Err(SessionError::Cancelled(_)) => (OperationOutcome::Aborted, None),
            Err(err) => (
                OperationOutcome::Failed,
                Some(OperationError {
                    code: "compaction_failed".to_string(),
                    message: err.to_string(),
                }),
            ),
        };
        self.log
            .append_record(NewLaneRecord {
                id: next_unique_id("compaction-finish"),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::OperationFinished {
                    run_id: op_id.to_string(),
                    outcome,
                    error,
                    suspend_reason: None,
                }),
            })
            .await?;
        completed.map(|_| ())
    }

    async fn resume_standalone_branch_summary_locked(
        &self,
        op_id: &str,
        leaf_id: &str,
        custom_instructions: Option<String>,
        label: Option<String>,
        summary_entry_id: String,
    ) -> Result<(), SessionError> {
        let completed = self
            .summarize_branch_with_provisioned_id_locked(
                leaf_id,
                custom_instructions,
                false,
                label,
                summary_entry_id,
            )
            .await;
        let (outcome, error) = match &completed {
            Ok(_) => (OperationOutcome::Completed, None),
            Err(SessionError::Cancelled(_)) => (OperationOutcome::Aborted, None),
            Err(err) => (
                OperationOutcome::Failed,
                Some(OperationError {
                    code: "navigation_summary_failed".to_string(),
                    message: err.to_string(),
                }),
            ),
        };
        self.log
            .append_record(NewLaneRecord {
                id: next_unique_id("navigation-finish"),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::OperationFinished {
                    run_id: op_id.to_string(),
                    outcome,
                    error,
                    suspend_reason: None,
                }),
            })
            .await?;
        completed.map(|_| ())
    }

    async fn resume_run_operation_locked(
        &self,
        op: LaneOperationState,
    ) -> Result<ResumeOutcome, SessionError> {
        let run_id = op.id.clone();
        if !op.missing_initial_messages.is_empty() {
            let committed = self
                .log
                .append_provisioned_batch_records(op.missing_initial_messages.clone())
                .await?;
            if !self.log.is_materialized() {
                self.log.materialize().await?;
            }
            let context = self.context_updates.current()?;
            self.context_updates.activate_and_publish(
                &context,
                &committed,
                ContextActivation::KeepConfiguration,
                crate::EntryAppendOrigin::Agent,
            )?;
        }

        self.activity
            .resume_existing_run(&op, self.runtime.generation(), self.runtime.agent())
            .await?;

        let recorded: Result<AgentLoopOutcome, SessionError> = if let Some(handle) = op.deferred {
            let (abort, _agent_cancel) = self.activity.begin_agent_cancellation();
            self.runtime
                .resume_deferred_activity_with_abort(handle, abort)
                .await
                .map_err(SessionError::from)
        } else if let Some(tool_batch) = &op.tool_batch
            && tool_batch.unresolved
        {
            match self.build_tool_batch_recovery(&run_id, tool_batch) {
                Ok((assistant, plans)) => {
                    let (abort, _agent_cancel) = self.activity.begin_agent_cancellation();
                    self.runtime
                        .resume_tool_batch_activity_with_abort(assistant, plans, abort)
                        .await
                        .map_err(SessionError::from)
                }
                Err(err) => Err(err),
            }
        } else {
            // ModelStep continuation: omit a trailing failed/aborted assistant before re-invoking.
            let last_msg = self.runtime.agent().state().messages.last().cloned();
            match last_msg {
                Some(Message::Assistant(assistant))
                    if matches!(
                        assistant.stop_reason,
                        StopReason::Error | StopReason::Aborted
                    ) =>
                {
                    self.context_updates
                        .omit_failed_assistant(&assistant)
                        .await?;
                    let (abort, _agent_cancel) = self.activity.begin_agent_cancellation();
                    self.runtime
                        .continue_run_with_abort(abort)
                        .await
                        .map_err(SessionError::from)
                }
                Some(Message::Assistant(_))
                    if op.step.is_none()
                        && op.pending_steer.is_empty()
                        && op.pending_follow_up.is_empty() =>
                {
                    let state = self.runtime.agent().state();
                    Ok(AgentLoopOutcome {
                        new_messages: Vec::new(),
                        final_context: AgentContext {
                            system_prompt: state.system_prompt,
                            messages: state.messages.as_ref().clone(),
                            active_tools: state.active_tools,
                        },
                        stop: AgentLoopStop::Completed,
                        suspend_reason: None,
                    })
                }
                _ => {
                    let (abort, _agent_cancel) = self.activity.begin_agent_cancellation();
                    self.runtime
                        .continue_run_with_abort(abort)
                        .await
                        .map_err(SessionError::from)
                }
            }
        };

        let mut result = match recorded {
            Ok(outcome) => self.finish_prompt_locked(outcome).await,
            Err(error) => Err(error),
        };
        if let Err(original) = &result
            && let Err(recovery) = self.restore_discovery_selection_after_failure()
        {
            result = Err(SessionError::Runtime(format!(
                "{original}; restoring the saved tool selection failed: {recovery}"
            )));
        }
        if let Err(error) = self.context_updates.reconcile()
            && result.is_ok()
        {
            result = Err(error);
        }
        let effective_suspended = self.effective_suspended_reason(&result);
        let finish_result = self
            .activity
            .finish_run(
                self.runtime.agent(),
                &run_id,
                &result,
                effective_suspended.as_ref(),
            )
            .await;
        if let Some(reason) = &effective_suspended {
            self.events
                .publish_session_suspended(reason.clone(), Some(run_id.clone()));
        }
        self.emit_agent_settled(run_id, effective_suspended).await;
        match (result, finish_result) {
            (Ok(outcome), Ok(())) => Ok(ResumeOutcome::Completed(Some(outcome))),
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
        }
    }

    fn build_tool_batch_recovery(
        &self,
        run_id: &str,
        tool_batch: &crate::ToolBatchState,
    ) -> Result<(AssistantMessage, Vec<ToolCallRecoveryPlan>), SessionError> {
        let assistant_record = self
            .log
            .get_entry(&tool_batch.assistant_entry_id)
            .ok_or_else(|| {
                SessionError::invalid_entry(format!(
                    "missing assistant entry {} for interrupted tool batch",
                    tool_batch.assistant_entry_id
                ))
            })?;
        let SessionEntry::Message(msg_entry) = assistant_record.entry.as_ref() else {
            return Err(SessionError::invalid_entry(
                "interrupted tool batch does not point to a message entry",
            ));
        };
        let Some(Message::Assistant(assistant_arc)) = msg_entry.message.as_standard() else {
            return Err(SessionError::invalid_entry(
                "interrupted tool batch does not point to an assistant message",
            ));
        };
        let assistant = assistant_arc.as_ref().clone();

        let branch = self.log.branch_entries()?;
        let registries = self.runtime.registries();
        let mut plans = Vec::with_capacity(tool_batch.calls.len());

        for call in &tool_batch.calls {
            if call.result_exists {
                let result_record = call
                    .started
                    .as_ref()
                    .and_then(|started| match started.record.as_ref() {
                        LaneRecordEntry::ToolStarted {
                            result_entry_id, ..
                        } => self.log.get_entry(result_entry_id),
                        _ => None,
                    })
                    .or_else(|| {
                        branch
                            .iter()
                            .find(|entry| {
                                if entry.seq <= assistant_record.seq {
                                    return false;
                                }
                                let SessionEntry::Message(m) = entry.entry.as_ref() else {
                                    return false;
                                };
                                matches!(
                                    m.message.as_standard(),
                                    Some(Message::ToolResult(tr)) if tr.tool_call_id == call.tool_call.id
                                )
                            })
                            .cloned()
                    })
                    .ok_or_else(|| {
                        SessionError::invalid_entry(format!(
                            "missing settled tool result for {} in run {run_id}",
                            call.tool_call.id
                        ))
                    })?;
                let SessionEntry::Message(m) = result_record.entry.as_ref() else {
                    return Err(SessionError::invalid_entry(
                        "settled tool result is not a message entry",
                    ));
                };
                let Some(Message::ToolResult(tr)) = m.message.as_standard() else {
                    return Err(SessionError::invalid_entry(
                        "settled tool result is not a ToolResult message",
                    ));
                };
                plans.push(ToolCallRecoveryPlan::AlreadySettled {
                    message: tr.as_ref().clone(),
                    terminate: call.terminate.unwrap_or(false),
                });
            } else if tool_batch.truncated {
                plans.push(ToolCallRecoveryPlan::FailInterrupted {
                    call: call.tool_call.clone(),
                    effective_args: call.tool_call.arguments.clone(),
                    reason: "Tool call was truncated because the response hit max_tokens"
                        .to_string(),
                });
            } else if let Some(started_record) = &call.started {
                let LaneRecordEntry::ToolStarted {
                    effective_args,
                    replay,
                    ..
                } = started_record.record.as_ref()
                else {
                    return Err(SessionError::invalid_payload(
                        "tool batch started slot does not hold ToolStarted",
                    ));
                };
                let is_dual_safe = *replay == ToolReplay::Safe
                    && registries
                        .tool(&call.tool_call.name)
                        .is_some_and(|tool| tool.replay_policy() == ToolReplay::Safe);
                if is_dual_safe {
                    plans.push(ToolCallRecoveryPlan::ReplaySafe {
                        call: call.tool_call.clone(),
                        effective_args: Arc::clone(effective_args),
                    });
                } else {
                    plans.push(ToolCallRecoveryPlan::FailInterrupted {
                        call: call.tool_call.clone(),
                        effective_args: Arc::clone(effective_args),
                        reason: format!(
                            "Tool \"{}\" was interrupted and may have partially run. Inspect current state before retrying.",
                            call.tool_call.name
                        ),
                    });
                }
            } else {
                plans.push(ToolCallRecoveryPlan::ExecuteFresh {
                    call: call.tool_call.clone(),
                });
            }
        }

        Ok((assistant, plans))
    }
}
