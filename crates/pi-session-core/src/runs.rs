//! Pure projection of durable [`LaneRecord`] operation logs into chronological
//! [`RunSummary`] timelines for RPC clients and UIs.

use std::collections::{BTreeMap, HashMap, HashSet};

use pi_core::SuspendReason;
use serde::{Deserialize, Serialize};

use crate::{
    LaneRecordEntry, MAIN_LANE, OperationIntent, OperationKind, OperationOutcome, SessionDocument,
    UsageAttribution,
};

/// Lifecycle status of a projected durable session operation/run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunOutcome {
    Running,
    Completed,
    Suspended,
    Aborted,
    Failed,
    Declined,
}

impl From<OperationOutcome> for RunOutcome {
    fn from(outcome: OperationOutcome) -> Self {
        match outcome {
            OperationOutcome::Completed => Self::Completed,
            OperationOutcome::Suspended => Self::Suspended,
            OperationOutcome::Aborted => Self::Aborted,
            OperationOutcome::Failed => Self::Failed,
            OperationOutcome::Declined => Self::Declined,
        }
    }
}

/// Chronological summary of one durable run/operation reconstructed purely from
/// persisted [`LaneRecordEntry`] records in a [`SessionDocument`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunSummary {
    pub run_id: String,
    pub lane: String,
    pub kind: OperationKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_leaf_id: Option<String>,
    pub started_at: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<i64>,
    pub outcome: RunOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspend_reason: Option<SuspendReason>,
    #[serde(default)]
    pub entry_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub tool_start_times: BTreeMap<String, i64>,
}

/// Summarizes persisted lane records in `document` into ordered [`RunSummary`]
/// values. Passing `lane = Some(MAIN_LANE)` restricts the result to the
/// main conversation lane; `None` includes all lanes.
pub fn summarize_runs(document: &SessionDocument, lane: Option<&str>) -> Vec<RunSummary> {
    let mut runs: Vec<RunSummary> = Vec::new();
    let mut index_by_id: HashMap<String, usize> = HashMap::new();
    let mut seen_entries_by_run: Vec<HashSet<String>> = Vec::new();

    let push_entry_id =
        |runs: &mut [RunSummary], seen: &mut [HashSet<String>], idx: usize, entry_id: &str| {
            if !entry_id.is_empty() && seen[idx].insert(entry_id.to_owned()) {
                runs[idx].entry_ids.push(entry_id.to_owned());
            }
        };

    for record in &document.records {
        if let Some(expected_lane) = lane
            && record.lane != expected_lane
        {
            continue;
        }
        match record.record.as_ref() {
            LaneRecordEntry::OperationStarted {
                source_leaf_id,
                intent,
            } => {
                let idx = if let Some(&existing) = index_by_id.get(&record.id) {
                    existing
                } else {
                    let idx = runs.len();
                    index_by_id.insert(record.id.clone(), idx);
                    runs.push(RunSummary {
                        run_id: record.id.clone(),
                        lane: record.lane.clone(),
                        kind: intent.kind(),
                        source_leaf_id: source_leaf_id.clone(),
                        started_at: record.timestamp_ms,
                        finished_at: None,
                        outcome: RunOutcome::Running,
                        suspend_reason: None,
                        entry_ids: Vec::new(),
                        tool_start_times: BTreeMap::new(),
                    });
                    seen_entries_by_run.push(HashSet::new());
                    idx
                };
                match intent {
                    OperationIntent::Run {
                        initial_messages, ..
                    } => {
                        for message in initial_messages {
                            push_entry_id(&mut runs, &mut seen_entries_by_run, idx, &message.id);
                        }
                    }
                    OperationIntent::Compaction {
                        result_entry_id, ..
                    } => {
                        push_entry_id(&mut runs, &mut seen_entries_by_run, idx, result_entry_id);
                    }
                    OperationIntent::Navigation {
                        summary_entry_id: Some(id),
                        ..
                    } => {
                        push_entry_id(&mut runs, &mut seen_entries_by_run, idx, id);
                    }
                    OperationIntent::Navigation {
                        summary_entry_id: None,
                        ..
                    } => {}
                }
            }
            LaneRecordEntry::StepAttempt {
                run_id,
                result_entry_id,
                ..
            } => {
                if let Some(&idx) = index_by_id.get(run_id) {
                    push_entry_id(&mut runs, &mut seen_entries_by_run, idx, result_entry_id);
                }
            }
            LaneRecordEntry::ToolStarted {
                run_id,
                assistant_entry_id,
                tool_call_id,
                result_entry_id,
                ..
            } => {
                if let Some(&idx) = index_by_id.get(run_id) {
                    push_entry_id(&mut runs, &mut seen_entries_by_run, idx, assistant_entry_id);
                    push_entry_id(&mut runs, &mut seen_entries_by_run, idx, result_entry_id);
                    runs[idx]
                        .tool_start_times
                        .entry(tool_call_id.clone())
                        .or_insert(record.timestamp_ms);
                }
            }
            LaneRecordEntry::QueueEnqueued {
                run_id: Some(run_id),
                target,
                ..
            }
            | LaneRecordEntry::WriteDeferred { run_id, target } => {
                if let Some(&idx) = index_by_id.get(run_id) {
                    push_entry_id(&mut runs, &mut seen_entries_by_run, idx, &target.id);
                }
            }
            LaneRecordEntry::OperationFinished {
                run_id,
                outcome,
                suspend_reason,
                ..
            } => {
                if let Some(&idx) = index_by_id.get(run_id) {
                    runs[idx].finished_at = Some(record.timestamp_ms);
                    runs[idx].outcome = RunOutcome::from(*outcome);
                    runs[idx].suspend_reason = suspend_reason.clone();
                }
            }
            LaneRecordEntry::Usage(usage) => {
                let pair = match &usage.attribution {
                    UsageAttribution::Assistant {
                        run_id, entry_id, ..
                    }
                    | UsageAttribution::Compaction {
                        run_id, entry_id, ..
                    }
                    | UsageAttribution::BranchSummary {
                        run_id, entry_id, ..
                    }
                    | UsageAttribution::DeferredFetch {
                        run_id, entry_id, ..
                    }
                    | UsageAttribution::Tool {
                        run_id, entry_id, ..
                    } => Some((run_id.as_str(), entry_id.as_str())),
                    UsageAttribution::Adjustment { .. } | UsageAttribution::Hook { .. } => None,
                };
                if let Some((run_id, entry_id)) = pair
                    && let Some(&idx) = index_by_id.get(run_id)
                {
                    push_entry_id(&mut runs, &mut seen_entries_by_run, idx, entry_id);
                }
            }
            LaneRecordEntry::AbortRequested { .. }
            | LaneRecordEntry::QueueEnqueued { run_id: None, .. }
            | LaneRecordEntry::QueueCancelled { .. }
            | LaneRecordEntry::RecoveryAttempt { .. }
            | LaneRecordEntry::CacheWarm { .. } => {}
        }
    }

    runs
}

/// Convenience helper summarizing runs on the default [`MAIN_LANE`].
pub fn summarize_main_lane_runs(document: &SessionDocument) -> Vec<RunSummary> {
    summarize_runs(document, Some(MAIN_LANE))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pi_core::{
        CustomMessage, CustomMessageContent, Message, ToolReplay, UserMessage,
        session::{AgentMessage, ProvisionedEntry, SessionEntry},
    };

    use super::*;
    use crate::{LaneRecord, SessionHeader, SessionStats, StepKind};

    fn make_record(
        id: &str,
        seq: u64,
        timestamp_ms: i64,
        entry: LaneRecordEntry,
    ) -> Arc<LaneRecord> {
        Arc::new(LaneRecord {
            id: id.to_owned(),
            seq,
            lane: MAIN_LANE.to_owned(),
            timestamp_ms,
            record: Arc::new(entry),
        })
    }

    #[test]
    fn projects_multi_run_timeline_with_exact_durations_and_tool_starts() {
        let user_entry = ProvisionedEntry {
            id: "entry-user-1".to_owned(),
            entry: Arc::new(SessionEntry::message(
                AgentMessage::from_message(Message::User(Arc::new(UserMessage::text(
                    "review", 1_000,
                ))))
                .unwrap(),
            )),
        };
        let subagent_entry = ProvisionedEntry {
            id: "entry-sub-1".to_owned(),
            entry: Arc::new(SessionEntry::custom_message(CustomMessage {
                custom_type: "agent_settled".to_owned(),
                content: CustomMessageContent::Text("reviewer finished".to_owned()),
                display: true,
                details: None,
                timestamp_ms: 500_000,
            })),
        };
        let document = SessionDocument {
            header: SessionHeader::new("sess-1"),
            entries: Vec::new(),
            records: vec![
                make_record(
                    "run-1",
                    1,
                    1_000,
                    LaneRecordEntry::OperationStarted {
                        source_leaf_id: None,
                        intent: OperationIntent::Run {
                            original_prompt: Vec::new(),
                            initial_messages: vec![user_entry],
                            system_prompt_override: None,
                            resume_data: None,
                        },
                    },
                ),
                make_record(
                    "step-1",
                    2,
                    2_000,
                    LaneRecordEntry::StepAttempt {
                        run_id: "run-1".to_owned(),
                        step: StepKind::Assistant,
                        attempt: 1,
                        result_entry_id: "entry-asst-1".to_owned(),
                        compaction_reason: None,
                    },
                ),
                make_record(
                    "tool-1",
                    3,
                    3_500,
                    LaneRecordEntry::ToolStarted {
                        run_id: "run-1".to_owned(),
                        assistant_entry_id: "entry-asst-1".to_owned(),
                        tool_index: 0,
                        tool_call_id: "call-read-1".to_owned(),
                        tool_name: "read".to_owned(),
                        effective_args: crate::test_raw_json(serde_json::json!({})),
                        result_entry_id: "entry-tool-1".to_owned(),
                        replay: ToolReplay::Safe,
                    },
                ),
                make_record(
                    "step-2",
                    4,
                    9_000,
                    LaneRecordEntry::StepAttempt {
                        run_id: "run-1".to_owned(),
                        step: StepKind::Assistant,
                        attempt: 1,
                        result_entry_id: "entry-asst-2".to_owned(),
                        compaction_reason: None,
                    },
                ),
                make_record(
                    "fin-1",
                    5,
                    12_000,
                    LaneRecordEntry::OperationFinished {
                        run_id: "run-1".to_owned(),
                        outcome: OperationOutcome::Completed,
                        error: None,
                        suspend_reason: None,
                    },
                ),
                // Later async subagent wake-up run after a long idle gap:
                make_record(
                    "run-2",
                    6,
                    500_000,
                    LaneRecordEntry::OperationStarted {
                        source_leaf_id: Some("entry-asst-2".to_owned()),
                        intent: OperationIntent::Run {
                            original_prompt: Vec::new(),
                            initial_messages: vec![subagent_entry],
                            system_prompt_override: None,
                            resume_data: None,
                        },
                    },
                ),
                make_record(
                    "step-3",
                    7,
                    502_000,
                    LaneRecordEntry::StepAttempt {
                        run_id: "run-2".to_owned(),
                        step: StepKind::Assistant,
                        attempt: 1,
                        result_entry_id: "entry-asst-3".to_owned(),
                        compaction_reason: None,
                    },
                ),
                make_record(
                    "fin-2",
                    8,
                    506_000,
                    LaneRecordEntry::OperationFinished {
                        run_id: "run-2".to_owned(),
                        outcome: OperationOutcome::Completed,
                        error: None,
                        suspend_reason: None,
                    },
                ),
            ],
            lanes: Vec::new(),
            log: Vec::new(),
            name: None,
            labels: HashMap::new(),
            stats: SessionStats::default(),
        };

        let runs = summarize_main_lane_runs(&document);
        assert_eq!(runs.len(), 2);

        assert_eq!(runs[0].run_id, "run-1");
        assert_eq!(runs[0].kind, OperationKind::Run);
        assert_eq!(runs[0].started_at, 1_000);
        assert_eq!(runs[0].finished_at, Some(12_000));
        assert_eq!(runs[0].outcome, RunOutcome::Completed);
        assert_eq!(
            runs[0].entry_ids,
            vec![
                "entry-user-1",
                "entry-asst-1",
                "entry-tool-1",
                "entry-asst-2"
            ]
        );
        assert_eq!(runs[0].tool_start_times.get("call-read-1"), Some(&3_500));

        assert_eq!(runs[1].run_id, "run-2");
        assert_eq!(runs[1].source_leaf_id.as_deref(), Some("entry-asst-2"));
        assert_eq!(runs[1].started_at, 500_000);
        assert_eq!(runs[1].finished_at, Some(506_000));
        assert_eq!(runs[1].outcome, RunOutcome::Completed);
        assert_eq!(runs[1].entry_ids, vec!["entry-sub-1", "entry-asst-3"]);
    }

    #[test]
    fn suspended_operation_finished_round_trips_and_projects_run_summary() {
        let reason = SuspendReason::user_paused("Paused before next step").with_suspend_id("sp-1");
        let start = make_record(
            "run-susp",
            1,
            10_000,
            LaneRecordEntry::OperationStarted {
                source_leaf_id: None,
                intent: OperationIntent::Run {
                    original_prompt: Vec::new(),
                    initial_messages: Vec::new(),
                    system_prompt_override: None,
                    resume_data: None,
                },
            },
        );
        let finish = make_record(
            "fin-susp",
            2,
            20_000,
            LaneRecordEntry::OperationFinished {
                run_id: "run-susp".to_owned(),
                outcome: OperationOutcome::Suspended,
                error: None,
                suspend_reason: Some(reason.clone()),
            },
        );
        let header = SessionHeader::new("sess-susp");
        let text = crate::codec::encode_session_jsonl(
            &header,
            &[
                crate::SessionMutation::Record {
                    record: start.clone(),
                },
                crate::SessionMutation::Record {
                    record: finish.clone(),
                },
            ],
        )
        .unwrap();
        assert!(text.contains("\"outcome\":\"suspended\""));
        assert!(text.contains("\"suspendReason\""));

        let decoded = crate::codec::decode_jsonl_slice(text.as_bytes()).unwrap();
        let document = decoded.into_document();
        assert_eq!(document.records.len(), 2);
        assert_eq!(document.records[1], finish);

        let runs = summarize_main_lane_runs(&document);
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].outcome, RunOutcome::Suspended);
        assert_eq!(runs[0].suspend_reason, Some(reason));
    }
}
