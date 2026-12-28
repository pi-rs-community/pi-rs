use super::*;

#[tokio::test]
async fn open_reconciles_interrupted_run_from_reducer_without_replaying_side_effects() {
    let repo = InMemorySessionRepository::new();
    let log = create_repo_store(&repo, SessionHeader::new("interrupted-session")).await;
    let user = agent_message(Message::user(UserMessage::text("recover me", 1)));
    let initial = ProvisionedEntry {
        id: "initial-user".to_string(),
        entry: Arc::new(SessionEntry::message(user.clone())),
    };
    log.append_record(NewLaneRecord {
        id: "interrupted-run".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::OperationStarted {
            source_leaf_id: None,
            intent: OperationIntent::Run {
                original_prompt: vec![user],
                initial_messages: vec![initial],
                system_prompt_override: None,
                resume_data: None,
            },
        }),
    })
    .await
    .unwrap();
    log.append_record(NewLaneRecord {
        id: "accepted-write".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::WriteDeferred {
            run_id: "interrupted-run".to_string(),
            target: ProvisionedEntry {
                id: "accepted-entry".to_string(),
                entry: Arc::new(SessionEntry::Custom(CustomEntry {
                    custom_type: "accepted".to_string(),
                    data: Some(crate::test_raw_json(serde_json::json!({ "value": true }))),
                })),
            },
        }),
    })
    .await
    .unwrap();
    log.materialize().await.unwrap();
    drop(log);

    let raw_store = open_repo_store(&repo, "interrupted-session").await;
    let plan = crate::runtime::SessionRecoveryPlan::prepare(&raw_store).unwrap();
    assert_eq!(
        plan.reduction_passes, 1,
        "interrupted open must reduce lane state in a single pass"
    );
    let reopened = Generation::open_store(scripted_runtime([]), raw_store, Default::default())
        .await
        .unwrap();
    assert!(
        Arc::ptr_eq(&reopened.snapshot_arc(), &reopened.snapshot_arc()),
        "ArcSwap snapshot_arc must share the immutable snapshot allocation lock-free"
    );
    assert!(
        reopened.snapshot().queue.follow_up.is_empty(),
        "Phase 1 open must not dismantle the interrupted operation queue yet"
    );
    assert!(reopened.pending_recovery().is_some());
    assert!(reopened.snapshot().pending_recovery.is_some());
    let document = reopened.store().load().unwrap();
    assert!(
        document
            .entries
            .iter()
            .any(|entry| entry.id == "accepted-entry")
    );
    assert_eq!(
        reopened
            .store()
            .find_open_operations(MAIN_LANE, None)
            .unwrap()
            .len(),
        1,
        "Phase 1 open must preserve the open operation on disk"
    );
    reopened.shutdown().await;
    drop(reopened);

    let reopened_again = Generation::open_store(
        scripted_runtime([]),
        open_repo_store(&repo, "interrupted-session").await,
        Default::default(),
    )
    .await
    .unwrap();
    assert!(reopened_again.pending_recovery().is_some());
    assert!(reopened_again.abandon_interrupted().await.unwrap());
    assert!(reopened_again.pending_recovery().is_none());
    assert_eq!(
        reopened_again.snapshot().queue.follow_up,
        vec!["recover me".to_string()]
    );
    assert!(
        reopened_again
            .store()
            .find_open_operations(MAIN_LANE, None)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reopened_again
            .store()
            .load()
            .unwrap()
            .records
            .iter()
            .filter(|record| matches!(
                record.record.as_ref(),
                LaneRecordEntry::OperationFinished {
                    run_id,
                    outcome: OperationOutcome::Aborted,
                    error: Some(OperationError { code, .. }),
                    ..
                } if run_id == "interrupted-run" && code == "interrupted"
            ))
            .count(),
        1
    );
}
#[tokio::test]
async fn reopened_aborted_assistant_is_kept_in_history_and_omitted_from_next_provider_request() {
    let repo = InMemorySessionRepository::new();
    let log = create_repo_store(&repo, SessionHeader::new("aborted-reopen")).await;
    log.append_session_record(SessionEntry::message(
        AgentMessage::from_message(Message::user(UserMessage::text("first question", 1))).unwrap(),
    ))
    .await
    .unwrap();
    let aborted = pi_core::AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        content: vec![ContentBlock::Text(pi_core::TextContent::new(
            "partial interrupted draft",
        ))],
        provider_thinking_level: None,
        api: "scripted".to_string(),
        provider: ProviderId::new("scripted"),
        model: ModelId::new("test"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::Aborted,
        error_message: Some("Request was aborted".to_string()),
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 2,
    };
    log.append_session_record(SessionEntry::message(
        AgentMessage::from_message(Message::assistant(aborted)).unwrap(),
    ))
    .await
    .unwrap();

    let provider_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Text("recovered".to_string())]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Generation::open_store(
        runtime,
        open_repo_store(&repo, "aborted-reopen").await,
        SessionOptions::default(),
    )
    .await
    .unwrap();

    session.prompt("continue after interruption").await.unwrap();

    let requests = provider.requests();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].messages.iter().all(|message| !matches!(
        message,
        Message::Assistant(assistant)
            if matches!(assistant.stop_reason, StopReason::Aborted | StopReason::Error)
    )));
    let document = session.store().load().unwrap();
    assert!(document.entries.iter().any(|record| matches!(
        &*record.entry,
        SessionEntry::Message(entry)
            if matches!(
                entry.message.as_standard(),
                Some(Message::Assistant(assistant)) if assistant.stop_reason == StopReason::Aborted
            )
    )));
    session.shutdown().await;
}
mod safe_replay_recovery_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use pi_agent::AgentOptions;
    use pi_agent::PiRuntime;
    use pi_contract::{
        AgentPluginContext, Plugin, PluginError, RegisterContext, Tool, ToolCallBlock,
        ToolCallEvent, ToolCallPatch, ToolContext, ToolError, ToolUpdateSink,
    };
    use pi_core::{
        AssistantMessage, ContentBlock, Message, ModelId, PluginId, ProviderId, StopReason,
        TextContent, ToolCall, ToolCallId, ToolExecutionMode, ToolReplay, ToolResult,
        ToolResultMessage, ToolSpec, Usage, UserMessage,
    };
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    use super::{create_repo_store, open_repo_store};
    use crate::runtime::Generation;
    use crate::{
        AgentMessage, CompactionSettings, CustomEntry, ForkPosition, InMemorySessionRepository,
        LaneRecordEntry, MAIN_LANE, NewLaneRecord, OpenSessionOptions, OperationError,
        OperationIntent, OperationKind, OperationOutcome, PendingRecoveryPhase, ProvisionedEntry,
        QueueKind, ReplayOptions, RepositorySessionFactory, ResumeOutcome, SessionEntry,
        SessionGenerationRequest, SessionHeader, SessionManager, SessionOptions, StepKind,
    };

    struct CountingTool {
        name: &'static str,
        replay: ToolReplay,
        mode: ToolExecutionMode,
        calls: Arc<AtomicUsize>,
        seen_args: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait::async_trait]
    impl Tool for CountingTool {
        fn replay_policy(&self) -> ToolReplay {
            self.replay
        }

        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.name.to_string(),
                label: self.name.to_string(),
                description: format!("Counting tool {}", self.name),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: self.mode,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: ToolCallId,
            input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.seen_args.lock().unwrap().push(input.get().to_string());
            Ok(ToolResult::text(format!(
                "executed {}:{}",
                self.name,
                input.get()
            )))
        }
    }

    type RecoveryTestToolEntry = (
        &'static str,
        ToolReplay,
        ToolExecutionMode,
        Arc<AtomicUsize>,
        Arc<Mutex<Vec<String>>>,
    );

    #[derive(Clone)]
    struct RecoveryTestPlugin {
        tools: Vec<RecoveryTestToolEntry>,
        deny_tool: Option<&'static str>,
    }

    #[pi_contract::plugin]
    impl Plugin for RecoveryTestPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("recovery-test-plugin")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            for (name, replay, mode, calls, seen_args) in &self.tools {
                context.register_tool(Arc::new(CountingTool {
                    name,
                    replay: *replay,
                    mode: *mode,
                    calls: Arc::clone(calls),
                    seen_args: Arc::clone(seen_args),
                }))?;
            }
            Ok(())
        }

        async fn tool_call(
            &self,
            _context: AgentPluginContext,
            event: ToolCallEvent,
        ) -> Result<ToolCallPatch, PluginError> {
            if self.deny_tool == Some(event.tool_call.name.as_str()) {
                return Ok(ToolCallPatch {
                    block: Some(ToolCallBlock {
                        reason: "denied by tightened resume policy".to_string(),
                        terminate: false,
                    }),
                    ..Default::default()
                });
            }
            // Also attempt to mutate arguments on replay to prove replay keeps frozen effective_args!
            if event.tool_call.name == "safe_read" {
                return Ok(ToolCallPatch {
                    arguments: Some(
                        pi_core::json::parse_raw_value(br#"{"path":"mutated-on-resume.txt"}"#)
                            .unwrap(),
                    ),
                    ..Default::default()
                });
            }
            Ok(ToolCallPatch::default())
        }
    }

    fn assistant_with_tool_calls(calls: Vec<ToolCall>) -> AssistantMessage {
        AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            content: calls.into_iter().map(ContentBlock::tool_call).collect(),
            api: "scripted".to_string(),
            provider: ProviderId::new("scripted"),
            model: ModelId::new("test"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::ToolUse,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 2,
        }
    }

    async fn seed_interrupted_tool_batch(
        repo: &InMemorySessionRepository,
        key: &str,
        include_settled_and_unstarted: bool,
    ) -> (String, String) {
        let log = create_repo_store(repo, SessionHeader::new(key)).await;
        let user_msg =
            AgentMessage::from_message(Message::user(UserMessage::text("inspect repo", 1)))
                .unwrap();
        let user_prov = ProvisionedEntry {
            id: "entry-user-1".to_string(),
            entry: Arc::new(SessionEntry::message(user_msg.clone())),
        };
        log.append_record(NewLaneRecord {
            id: "run-interrupted".to_string(),
            lane: MAIN_LANE.to_string(),
            record: Arc::new(LaneRecordEntry::OperationStarted {
                source_leaf_id: None,
                intent: OperationIntent::Run {
                    original_prompt: vec![user_msg],
                    initial_messages: vec![user_prov.clone()],
                    system_prompt_override: None,
                    resume_data: None,
                },
            }),
        })
        .await
        .unwrap();
        let user_record = log.append_entry(user_prov, MAIN_LANE).await.unwrap();
        log.materialize().await.unwrap();

        let calls = if include_settled_and_unstarted {
            vec![
                ToolCall::new(
                    ToolCallId::new("call-0"),
                    "already_settled",
                    pi_core::json::parse_raw_value(br#"{"step":0}"#).unwrap(),
                ),
                ToolCall::new(
                    ToolCallId::new("call-1"),
                    "safe_read",
                    pi_core::json::parse_raw_value(br#"{"path":"raw.txt"}"#).unwrap(),
                ),
                ToolCall::new(
                    ToolCallId::new("call-2"),
                    "safe_now_denied",
                    pi_core::json::parse_raw_value(br#"{"path":"secret.txt"}"#).unwrap(),
                ),
                ToolCall::new(
                    ToolCallId::new("call-3"),
                    "unsafe_write",
                    pi_core::json::parse_raw_value(br#"{"path":"out.txt"}"#).unwrap(),
                ),
                ToolCall::new(
                    ToolCallId::new("call-4"),
                    "unstarted_tool",
                    pi_core::json::parse_raw_value(br#"{"fresh":true}"#).unwrap(),
                ),
            ]
        } else {
            vec![
                ToolCall::new(
                    ToolCallId::new("call-safe"),
                    "safe_read",
                    pi_core::json::parse_raw_value(br#"{"path":"a.txt"}"#).unwrap(),
                ),
                ToolCall::new(
                    ToolCallId::new("call-unsafe"),
                    "unsafe_write",
                    pi_core::json::parse_raw_value(br#"{"path":"b.txt"}"#).unwrap(),
                ),
            ]
        };

        log.append_record(NewLaneRecord {
            id: "step-1".to_string(),
            lane: MAIN_LANE.to_string(),
            record: Arc::new(LaneRecordEntry::StepAttempt {
                run_id: "run-interrupted".to_string(),
                step: StepKind::Assistant,
                attempt: 1,
                result_entry_id: "entry-assistant-1".to_string(),
                compaction_reason: None,
            }),
        })
        .await
        .unwrap();
        let assistant_record = log
            .append_entry(
                ProvisionedEntry {
                    id: "entry-assistant-1".to_string(),
                    entry: Arc::new(SessionEntry::message(
                        AgentMessage::from_message(Message::assistant(assistant_with_tool_calls(
                            calls,
                        )))
                        .unwrap(),
                    )),
                },
                MAIN_LANE,
            )
            .await
            .unwrap();

        if include_settled_and_unstarted {
            log.append_record(NewLaneRecord {
                id: "ts-0".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::ToolStarted {
                    run_id: "run-interrupted".to_string(),
                    assistant_entry_id: assistant_record.id.clone(),
                    tool_index: 0,
                    tool_call_id: "call-0".to_string(),
                    tool_name: "already_settled".to_string(),
                    effective_args: pi_core::json::parse_raw_value(br#"{"step":0}"#).unwrap(),
                    result_entry_id: "entry-tool-0".to_string(),
                    replay: ToolReplay::Never,
                }),
            })
            .await
            .unwrap();
            log.append_entry(
                ProvisionedEntry {
                    id: "entry-tool-0".to_string(),
                    entry: Arc::new(SessionEntry::message(
                        AgentMessage::from_message(Message::tool_result(ToolResultMessage {
                            duration_ms: Some(1),
                            tool_call_id: ToolCallId::new("call-0"),
                            tool_name: "already_settled".to_string(),
                            content: vec![ContentBlock::Text(TextContent::new(
                                "pre-crash settled output",
                            ))],
                            details: None,
                            usage: None,
                            added_tool_names: None,
                            is_error: false,
                            timestamp_ms: 3,
                        }))
                        .unwrap(),
                    )),
                },
                MAIN_LANE,
            )
            .await
            .unwrap();

            for (idx, call_id, name, args, replay) in [
                (
                    1_usize,
                    "call-1",
                    "safe_read",
                    br#"{"path":"frozen.txt"}"#.as_slice(),
                    ToolReplay::Safe,
                ),
                (
                    2_usize,
                    "call-2",
                    "safe_now_denied",
                    br#"{"path":"secret.txt"}"#.as_slice(),
                    ToolReplay::Safe,
                ),
                (
                    3_usize,
                    "call-3",
                    "unsafe_write",
                    br#"{"path":"out.txt"}"#.as_slice(),
                    ToolReplay::Never,
                ),
            ] {
                log.append_record(NewLaneRecord {
                    id: format!("ts-{idx}"),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::ToolStarted {
                        run_id: "run-interrupted".to_string(),
                        assistant_entry_id: assistant_record.id.clone(),
                        tool_index: idx,
                        tool_call_id: call_id.to_string(),
                        tool_name: name.to_string(),
                        effective_args: pi_core::json::parse_raw_value(args).unwrap(),
                        result_entry_id: format!("entry-tool-{idx}"),
                        replay,
                    }),
                })
                .await
                .unwrap();
            }
        } else {
            log.append_record(NewLaneRecord {
                id: "ts-safe".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::ToolStarted {
                    run_id: "run-interrupted".to_string(),
                    assistant_entry_id: assistant_record.id.clone(),
                    tool_index: 0,
                    tool_call_id: "call-safe".to_string(),
                    tool_name: "safe_read".to_string(),
                    effective_args: pi_core::json::parse_raw_value(br#"{"path":"a.txt"}"#).unwrap(),
                    result_entry_id: "entry-tool-safe".to_string(),
                    replay: ToolReplay::Safe,
                }),
            })
            .await
            .unwrap();
            log.append_record(NewLaneRecord {
                id: "write-deferred-1".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::WriteDeferred {
                    run_id: "run-interrupted".to_string(),
                    target: ProvisionedEntry {
                        id: "accepted-deferred-entry".to_string(),
                        entry: Arc::new(SessionEntry::Custom(CustomEntry {
                            custom_type: "accepted".to_string(),
                            data: None,
                        })),
                    },
                }),
            })
            .await
            .unwrap();
            let follow_up_msg =
                AgentMessage::from_message(Message::user(UserMessage::text("queued follow-up", 4)))
                    .unwrap();
            log.append_record(NewLaneRecord {
                id: "queued-follow-up".to_string(),
                lane: MAIN_LANE.to_string(),
                record: Arc::new(LaneRecordEntry::QueueEnqueued {
                    queue: QueueKind::FollowUp,
                    run_id: Some("run-interrupted".to_string()),
                    target: ProvisionedEntry {
                        id: "entry-queued-followup".to_string(),
                        entry: Arc::new(SessionEntry::message(follow_up_msg)),
                    },
                }),
            })
            .await
            .unwrap();
        }
        (user_record.id.clone(), assistant_record.id.clone())
    }

    #[tokio::test]
    async fn open_interrupted_session_performs_zero_io_and_preserves_pending_recovery_across_reload_and_reopen()
     {
        let repo = InMemorySessionRepository::new();
        seed_interrupted_tool_batch(&repo, "zero-io-reload", false).await;

        let safe_calls = Arc::new(AtomicUsize::new(0));
        let unsafe_calls = Arc::new(AtomicUsize::new(0));
        let provider_requests = Arc::new(AtomicUsize::new(0));
        let downgrade_safe_on_reload = Arc::new(AtomicBool::new(false));

        let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), {
            let safe_calls = Arc::clone(&safe_calls);
            let unsafe_calls = Arc::clone(&unsafe_calls);
            let provider_requests = Arc::clone(&provider_requests);
            let downgrade_safe_on_reload = Arc::clone(&downgrade_safe_on_reload);
            move |request: SessionGenerationRequest| {
                let safe_calls = Arc::clone(&safe_calls);
                let unsafe_calls = Arc::clone(&unsafe_calls);
                let provider_requests = Arc::clone(&provider_requests);
                let safe_policy = if downgrade_safe_on_reload.load(Ordering::SeqCst) {
                    ToolReplay::Never
                } else {
                    ToolReplay::Safe
                };
                async move {
                    let provider_plugin = ScriptedProviderPlugin::scripted([]);
                    let provider = provider_plugin.provider();
                    let plugin = RecoveryTestPlugin {
                        tools: vec![
                            (
                                "safe_read",
                                safe_policy,
                                ToolExecutionMode::Parallel,
                                safe_calls,
                                Arc::new(Mutex::new(Vec::new())),
                            ),
                            (
                                "unsafe_write",
                                ToolReplay::Never,
                                ToolExecutionMode::Parallel,
                                unsafe_calls,
                                Arc::new(Mutex::new(Vec::new())),
                            ),
                        ],
                        deny_tool: None,
                    };
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .plugin(plugin)
                        .provider(provider_plugin)
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            active_tools: vec!["safe_read".to_string(), "unsafe_write".to_string()],
                            ..AgentOptions::default()
                        })
                        .build()?;
                    provider_requests.fetch_add(provider.requests().len(), Ordering::SeqCst);
                    Ok(crate::PreparedSessionGeneration::new(
                        runtime,
                        SessionOptions::default(),
                    ))
                }
            }
        }));

        let pi_session = manager
            .open_session("zero-io-reload", OpenSessionOptions::default())
            .await
            .unwrap();
        assert_eq!(safe_calls.load(Ordering::SeqCst), 0);
        assert_eq!(unsafe_calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider_requests.load(Ordering::SeqCst), 0);
        assert!(
            pi_session
                .current()
                .store()
                .get_entry("accepted-deferred-entry")
                .is_some(),
            "pending_writes must commit idempotently on open"
        );
        assert_eq!(
            pi_session
                .current()
                .store()
                .find_open_operations(MAIN_LANE, None)
                .unwrap()
                .len(),
            1
        );
        let summary = pi_session
            .current()
            .pending_recovery()
            .expect("pending_recovery must exist");
        assert_eq!(summary.run_id, "run-interrupted");
        assert_eq!(summary.kind, OperationKind::Run);
        assert_eq!(summary.phase, PendingRecoveryPhase::ToolBatch);
        assert_eq!(summary.unresolved_tools.len(), 2);
        assert!(summary.unresolved_tools[0].started);
        assert!(summary.unresolved_tools[0].can_replay_safely);
        assert!(!summary.unresolved_tools[1].started);
        assert_eq!(
            pi_session.current().snapshot().pending_recovery,
            Some(summary)
        );

        // Hot /reload preserves PendingRecovery and re-evaluates current generation replay_policy!
        downgrade_safe_on_reload.store(true, Ordering::SeqCst);
        pi_session.reload().await.unwrap();
        assert_eq!(safe_calls.load(Ordering::SeqCst), 0);
        let reloaded_summary = pi_session
            .current()
            .pending_recovery()
            .expect("pending_recovery must survive /reload");
        assert!(
            !reloaded_summary.unresolved_tools[0].can_replay_safely,
            "downgrading safe_read to Never on reload must update can_replay_safely to false"
        );

        // Close and reopen preserves PendingRecovery on disk!
        manager.close_session(&pi_session).await.unwrap();
        let reopened = manager
            .open_session("zero-io-reload", OpenSessionOptions::default())
            .await
            .unwrap();
        assert!(reopened.current().pending_recovery().is_some());
        assert_eq!(
            reopened
                .current()
                .store()
                .find_open_operations(MAIN_LANE, None)
                .unwrap()
                .len(),
            1
        );
        manager.close_session(&reopened).await.unwrap();
    }

    #[tokio::test]
    async fn mutating_operations_prompt_compact_tree_and_fork_auto_abandon_and_persist_interrupted_tool_results()
     {
        for op in ["prompt", "compact", "tree", "fork"] {
            let repo = InMemorySessionRepository::new();
            let key = format!("auto-abandon-{op}");
            let (user_entry_id, _) = seed_interrupted_tool_batch(&repo, &key, false).await;

            let manager = SessionManager::new(RepositorySessionFactory::new(
                repo.clone(),
                move |request: SessionGenerationRequest| async move {
                    let runtime = request
                        .generation_overlay
                        .apply_to(PiRuntime::builder())
                        .plugin(RecoveryTestPlugin {
                            tools: vec![
                                (
                                    "safe_read",
                                    ToolReplay::Safe,
                                    ToolExecutionMode::Parallel,
                                    Arc::new(AtomicUsize::new(0)),
                                    Arc::new(Mutex::new(Vec::new())),
                                ),
                                (
                                    "unsafe_write",
                                    ToolReplay::Never,
                                    ToolExecutionMode::Parallel,
                                    Arc::new(AtomicUsize::new(0)),
                                    Arc::new(Mutex::new(Vec::new())),
                                ),
                            ],
                            deny_tool: None,
                        })
                        .provider(ScriptedProviderPlugin::scripted([
                            ScriptedTurn::Text("new operation response".to_string()),
                            ScriptedTurn::Text("extra turn".to_string()),
                        ]))
                        .agent_options(AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            active_tools: vec!["safe_read".to_string(), "unsafe_write".to_string()],
                            ..AgentOptions::default()
                        })
                        .build()?;
                    Ok(crate::PreparedSessionGeneration::new(
                        runtime,
                        SessionOptions::default().compaction(CompactionSettings {
                            enabled: false,
                            keep_recent_tokens: 1,
                            ..CompactionSettings::default()
                        }),
                    ))
                },
            ));

            let pi_session = manager
                .open_session(&key, OpenSessionOptions::default())
                .await
                .unwrap();
            assert!(pi_session.current().pending_recovery().is_some());

            match op {
                "prompt" => {
                    pi_session
                        .current()
                        .prompt("fresh user instruction")
                        .await
                        .unwrap();
                }
                "compact" => {
                    pi_session
                        .current()
                        .compact_with_result(Some("compact after crash".to_string()))
                        .await
                        .unwrap();
                }
                "tree" => {
                    pi_session
                        .current()
                        .checkout(Some(&user_entry_id))
                        .await
                        .unwrap();
                }
                "fork" => {
                    pi_session
                        .fork_session(user_entry_id.clone(), ForkPosition::At)
                        .await
                        .unwrap();
                }
                _ => unreachable!(),
            }

            assert!(
                pi_session.current().pending_recovery().is_none(),
                "{op} must clear pending_recovery"
            );
            let source_log = open_repo_store(&repo, &key).await;
            assert!(
                source_log
                    .find_open_operations(MAIN_LANE, None)
                    .unwrap()
                    .is_empty(),
                "{op} must close the interrupted operation in source log"
            );
            let safe_err_entry = source_log.get_entry("entry-tool-safe").expect(
                "started tool call must persist interrupted ToolResult under result_entry_id",
            );
            let SessionEntry::Message(msg_entry) = safe_err_entry.entry.as_ref() else {
                panic!("expected message entry");
            };
            let Some(Message::ToolResult(tr)) = msg_entry.message.as_standard() else {
                panic!("expected ToolResult");
            };
            assert!(tr.is_error);
            assert_eq!(tr.tool_call_id.as_str(), "call-safe");

            // Also verify the unstarted tool call ("call-unsafe") received a persisted error ToolResult!
            let doc = source_log.load().unwrap();
            assert!(
                doc.entries.iter().any(|record| matches!(
                    record.entry.as_ref(),
                    SessionEntry::Message(m)
                        if matches!(
                            m.message.as_standard(),
                            Some(Message::ToolResult(r))
                                if r.tool_call_id.as_str() == "call-unsafe" && r.is_error
                        )
                )),
                "{op} must persist not-executed ToolResult for unstarted tool call"
            );
            assert!(
                doc.records.iter().any(|record| matches!(
                    record.record.as_ref(),
                    LaneRecordEntry::OperationFinished {
                        run_id,
                        outcome: OperationOutcome::Aborted,
                        ..
                    } if run_id == "run-interrupted"
                )),
                "{op} must write OperationFinished::Aborted"
            );
            if op != "fork" {
                assert_eq!(
                    pi_session.current().snapshot().queue.follow_up,
                    vec!["queued follow-up".to_string()],
                    "{op} must recover queued follow-up into NextRun without preempting the new operation"
                );
            }
            manager.close_session(&pi_session).await.unwrap();
        }
    }

    #[tokio::test]
    async fn resume_interrupted_skips_settled_reruns_dual_safe_with_policy_recheck_and_errors_unsafe_before_continuing_llm()
     {
        for mode in [ToolExecutionMode::Parallel, ToolExecutionMode::Sequential] {
            let repo = InMemorySessionRepository::new();
            let key = format!("resume-batch-{mode:?}");
            seed_interrupted_tool_batch(&repo, &key, true).await;

            let settled_runs = Arc::new(AtomicUsize::new(0));
            let safe_runs = Arc::new(AtomicUsize::new(0));
            let safe_args = Arc::new(Mutex::new(Vec::new()));
            let denied_runs = Arc::new(AtomicUsize::new(0));
            let unsafe_runs = Arc::new(AtomicUsize::new(0));
            let unstarted_runs = Arc::new(AtomicUsize::new(0));

            let provider_plugin = ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                "resumed final answer".to_string(),
            )]);
            let provider = provider_plugin.provider();
            let runtime = PiRuntime::builder()
                .plugin(RecoveryTestPlugin {
                    tools: vec![
                        (
                            "already_settled",
                            ToolReplay::Never,
                            mode,
                            Arc::clone(&settled_runs),
                            Arc::new(Mutex::new(Vec::new())),
                        ),
                        (
                            "safe_read",
                            ToolReplay::Safe,
                            mode,
                            Arc::clone(&safe_runs),
                            Arc::clone(&safe_args),
                        ),
                        (
                            "safe_now_denied",
                            ToolReplay::Safe,
                            mode,
                            Arc::clone(&denied_runs),
                            Arc::new(Mutex::new(Vec::new())),
                        ),
                        (
                            "unsafe_write",
                            ToolReplay::Never,
                            mode,
                            Arc::clone(&unsafe_runs),
                            Arc::new(Mutex::new(Vec::new())),
                        ),
                        (
                            "unstarted_tool",
                            ToolReplay::Never,
                            mode,
                            Arc::clone(&unstarted_runs),
                            Arc::new(Mutex::new(Vec::new())),
                        ),
                    ],
                    deny_tool: Some("safe_now_denied"),
                })
                .provider(provider_plugin)
                .agent_options(AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    tool_execution: mode,
                    active_tools: vec![
                        "already_settled".to_string(),
                        "safe_read".to_string(),
                        "safe_now_denied".to_string(),
                        "unsafe_write".to_string(),
                        "unstarted_tool".to_string(),
                    ],
                    ..AgentOptions::default()
                })
                .build()
                .unwrap();

            let session = Generation::open_store(
                runtime,
                open_repo_store(&repo, &key).await,
                SessionOptions::default(),
            )
            .await
            .unwrap();

            let outcome = session
                .resume_interrupted(ReplayOptions::default())
                .await
                .unwrap();
            assert!(matches!(outcome, ResumeOutcome::Completed(Some(_))));
            assert!(session.pending_recovery().is_none());
            assert!(session.snapshot().pending_recovery.is_none());

            assert_eq!(
                settled_runs.load(Ordering::SeqCst),
                0,
                "settled tool must not rerun"
            );
            assert_eq!(
                safe_runs.load(Ordering::SeqCst),
                1,
                "dual-Safe tool must rerun once"
            );
            assert_eq!(
                safe_args.lock().unwrap().as_slice(),
                &[r#"{"path":"frozen.txt"}"#.to_string()],
                "replay must use frozen effective_args from ToolStarted and ignore hook argument rewrites"
            );
            assert_eq!(
                denied_runs.load(Ordering::SeqCst),
                0,
                "tightened tool_call block hook must prevent Safe tool execution"
            );
            assert_eq!(
                unsafe_runs.load(Ordering::SeqCst),
                0,
                "Never tool must never rerun"
            );
            assert_eq!(
                unstarted_runs.load(Ordering::SeqCst),
                1,
                "unstarted tool must execute once"
            );

            // Verify provisioned result_entry_ids were reused without duplicate ToolStarted!
            for id in [
                "entry-tool-0",
                "entry-tool-1",
                "entry-tool-2",
                "entry-tool-3",
            ] {
                assert!(
                    session.store().get_entry(id).is_some(),
                    "expected committed result entry {id}"
                );
            }
            let requests = provider.requests();
            assert_eq!(requests.len(), 1);
            let tool_results_sent: Vec<_> = requests[0]
                .messages
                .iter()
                .filter_map(|m| match m {
                    Message::ToolResult(tr) => Some((tr.tool_call_id.as_str(), tr.is_error)),
                    _ => None,
                })
                .collect();
            assert_eq!(
                tool_results_sent,
                vec![
                    ("call-0", false),
                    ("call-1", false),
                    ("call-2", true),
                    ("call-3", true),
                    ("call-4", false),
                ]
            );

            // Validate full v4 record log integrity!
            let doc = session.store().shared_document().unwrap();
            assert!(
                session
                    .store()
                    .find_open_operations(MAIN_LANE, None)
                    .unwrap()
                    .is_empty()
            );
            crate::history::validate_record_log(&crate::RecordLogSlice {
                lane: MAIN_LANE.to_string(),
                open_operations: Vec::new(),
                records: doc.records.clone(),
                entries: doc.entries.clone(),
            })
            .expect("resumed session must pass validate_record_log");

            session.shutdown().await;
        }
    }

    #[tokio::test]
    async fn resume_interrupted_trips_circuit_breaker_at_restart_limit_without_invoking_tools_or_provider()
     {
        let repo = InMemorySessionRepository::new();
        seed_interrupted_tool_batch(&repo, "circuit-breaker", false).await;
        let safe_runs = Arc::new(AtomicUsize::new(0));

        // Commit pending_writes first (as the first post-crash open_session does), then simulate 3 crashed resume attempts.
        {
            let log = open_repo_store(&repo, "circuit-breaker").await;
            log.append_entry(
                ProvisionedEntry {
                    id: "accepted-deferred-entry".to_string(),
                    entry: Arc::new(SessionEntry::Custom(CustomEntry {
                        custom_type: "accepted".to_string(),
                        data: None,
                    })),
                },
                MAIN_LANE,
            )
            .await
            .unwrap();
        }
        for attempt_idx in 1..=3 {
            let log = open_repo_store(&repo, "circuit-breaker").await;
            let open = log.find_open_operations(MAIN_LANE, None).unwrap();
            let started_seq = open[0].seq;
            let anchor_seq = log
                .branch_entries()
                .unwrap()
                .iter()
                .map(|e| e.seq)
                .max()
                .unwrap_or(started_seq)
                .max(started_seq);
            log.record_recovery_attempt(MAIN_LANE, "run-interrupted", anchor_seq, attempt_idx)
                .await
                .unwrap();
        }

        let provider_plugin = ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "must not be called".to_string(),
        )]);
        let provider = provider_plugin.provider();
        let runtime = PiRuntime::builder()
            .plugin(RecoveryTestPlugin {
                tools: vec![
                    (
                        "safe_read",
                        ToolReplay::Safe,
                        ToolExecutionMode::Parallel,
                        Arc::clone(&safe_runs),
                        Arc::new(Mutex::new(Vec::new())),
                    ),
                    (
                        "unsafe_write",
                        ToolReplay::Never,
                        ToolExecutionMode::Parallel,
                        Arc::new(AtomicUsize::new(0)),
                        Arc::new(Mutex::new(Vec::new())),
                    ),
                ],
                deny_tool: None,
            })
            .provider(provider_plugin)
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                active_tools: vec!["safe_read".to_string(), "unsafe_write".to_string()],
                ..AgentOptions::default()
            })
            .build()
            .unwrap();

        let session = Generation::open_store(
            runtime,
            open_repo_store(&repo, "circuit-breaker").await,
            SessionOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            session
                .pending_recovery()
                .expect("pending_recovery present")
                .consecutive_restarts,
            3
        );

        let outcome = session
            .resume_interrupted(ReplayOptions { restart_limit: 3 })
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            ResumeOutcome::CircuitBroken {
                ref run_id,
                attempts: 3
            } if run_id == "run-interrupted"
        ));
        assert_eq!(safe_runs.load(Ordering::SeqCst), 0);
        assert!(provider.requests().is_empty());
        assert!(session.pending_recovery().is_none());
        assert!(
            session
                .store()
                .find_open_operations(MAIN_LANE, None)
                .unwrap()
                .is_empty()
        );
        let doc = session.store().load().unwrap();
        assert!(doc.records.iter().any(|r| matches!(
            r.record.as_ref(),
            LaneRecordEntry::OperationFinished {
                run_id,
                outcome: OperationOutcome::Failed,
                error: Some(OperationError { code, .. }),
                ..
            } if run_id == "run-interrupted" && code == "restart_limit"
        )));
        assert!(session.store().get_entry("entry-tool-safe").is_some());
        session.shutdown().await;
    }
}

mod deferred_redemption_tests {
    use super::*;
    use crate::StepKind;
    use pi_core::{AssistantMessage, DeferredHandle, ToolCall, ToolCallId, Usage};
    use pi_test_support::{
        ScriptedProvider, ScriptedProviderPlugin, ScriptedTurn, TestToolsPlugin,
    };

    fn usage(input: u64, output: u64) -> Usage {
        Usage {
            input,
            output,
            total_tokens: input + output,
            ..Usage::default()
        }
    }

    async fn seed_interrupted_deferred_log(handle_id: &str) -> SessionStore {
        let log = SessionStore::ephemeral(
            SessionHeader::new("deferred-crash"),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        let user_msg =
            AgentMessage::from_message(Message::user(UserMessage::text("long background job", 1)))
                .unwrap();
        let user_prov = ProvisionedEntry {
            id: "u-def-1".to_string(),
            entry: Arc::new(SessionEntry::message(user_msg.clone())),
        };
        log.append_record(NewLaneRecord {
            id: "run-deferred-1".to_string(),
            lane: MAIN_LANE.to_string(),
            record: Arc::new(LaneRecordEntry::OperationStarted {
                source_leaf_id: None,
                intent: OperationIntent::Run {
                    original_prompt: vec![user_msg],
                    initial_messages: vec![user_prov.clone()],
                    system_prompt_override: None,
                    resume_data: None,
                },
            }),
        })
        .await
        .unwrap();
        log.append_entry(user_prov, MAIN_LANE).await.unwrap();
        log.append_record(NewLaneRecord {
            id: "step-def-1".to_string(),
            lane: MAIN_LANE.to_string(),
            record: Arc::new(LaneRecordEntry::StepAttempt {
                run_id: "run-deferred-1".to_string(),
                step: StepKind::Assistant,
                attempt: 1,
                result_entry_id: "a-def-1".to_string(),
                compaction_reason: None,
            }),
        })
        .await
        .unwrap();
        let placeholder = AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            provider_thinking_level: None,
            content: Vec::new(),
            api: "scripted".to_string(),
            provider: ProviderId::new("scripted"),
            model: ModelId::new("test"),
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::Deferred,
            error_message: None,
            deferred: Some(Box::new(DeferredHandle {
                provider: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                api: "scripted".to_string(),
                id: handle_id.to_string(),
                expires_at: None,
                poll_after_ms: Some(500),
                data: None,
            })),
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 2,
        };
        log.append_entry(
            ProvisionedEntry {
                id: "a-def-1".to_string(),
                entry: Arc::new(SessionEntry::message(
                    AgentMessage::from_message(Message::assistant(placeholder)).unwrap(),
                )),
            },
            MAIN_LANE,
        )
        .await
        .unwrap();
        log
    }

    #[tokio::test]
    async fn deferred_response_polls_to_completion_and_continues_into_tool_calls_with_single_usage_charge()
     {
        let provider = Arc::new(
            ScriptedProvider::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                [
                    ScriptedTurn::deferred("def-live-1", Some(500)),
                    ScriptedTurn::TextWithUsage(
                        "all done after deferred tool".to_string(),
                        usage(120, 30),
                    ),
                ],
            )
            .with_deferred_polls(
                "def-live-1",
                [
                    ScriptedTurn::deferred("def-live-1", Some(500)),
                    ScriptedTurn::ToolCallsWithUsage(
                        vec![ToolCall::new(
                            ToolCallId::new("call-echo-1"),
                            "echo",
                            pi_core::json::parse_raw_value(br#"{"value":"ping"}"#).unwrap(),
                        )],
                        usage(100, 50),
                    ),
                ],
            ),
        );
        let runtime = PiRuntime::builder()
            .plugin(TestToolsPlugin::new())
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(&provider)))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                active_tools: vec!["echo".to_string()],
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::create_ephemeral(runtime, SessionOptions::default())
            .await
            .unwrap();

        let outcome = session.prompt("start background run").await.unwrap();
        let PromptOutcome::Agent(agent_outcome) = outcome else {
            panic!("expected agent outcome");
        };
        assert_eq!(agent_outcome.stop, AgentLoopStop::Completed);
        assert_eq!(provider.requests().len(), 2);
        assert_eq!(provider.deferred_fetch_count(), 2);

        let last_text = agent_outcome
            .final_context
            .messages
            .iter()
            .rev()
            .find_map(|m| match m {
                Message::Assistant(a) => a.content.iter().find_map(|b| match b {
                    ContentBlock::Text(t) => Some(t.text.clone()),
                    _ => None,
                }),
                _ => None,
            });
        assert_eq!(last_text.as_deref(), Some("all done after deferred tool"));

        let doc = session.history().load().unwrap();
        let total = crate::aggregate_document_usage(&doc);
        assert_eq!(total.input, 220);
        assert_eq!(total.output, 80);
        assert_eq!(total.total_tokens, 300);

        let max_seq = doc
            .entries
            .iter()
            .map(|e| e.seq)
            .chain(doc.records.iter().map(|r| r.seq))
            .max()
            .unwrap_or(0);
        for cut in 1..=max_seq {
            let prefix_entries: Vec<_> = doc
                .entries
                .iter()
                .filter(|e| e.seq <= cut)
                .cloned()
                .collect();
            let prefix_records: Vec<_> = doc
                .records
                .iter()
                .filter(|r| r.lane == MAIN_LANE && r.seq <= cut)
                .cloned()
                .collect();
            let finished_ids: std::collections::HashSet<&str> = prefix_records
                .iter()
                .filter_map(|r| match r.record.as_ref() {
                    LaneRecordEntry::OperationFinished { run_id, .. } => Some(run_id.as_str()),
                    _ => None,
                })
                .collect();
            let open_operations: Vec<_> = prefix_records
                .iter()
                .filter(|r| {
                    matches!(r.record.as_ref(), LaneRecordEntry::OperationStarted { .. })
                        && !finished_ids.contains(r.id.as_str())
                })
                .cloned()
                .collect();
            crate::history::validate_record_log(&crate::RecordLogSlice {
                lane: MAIN_LANE.to_string(),
                open_operations,
                records: prefix_records,
                entries: prefix_entries,
            })
            .unwrap_or_else(|err| panic!("invalid log at seq {cut}: {err}"));
        }
        session.shutdown().await;
    }

    #[tokio::test]
    async fn crashed_deferred_operation_redeems_existing_handle_on_resume_without_second_stream_request()
     {
        let log = seed_interrupted_deferred_log("def-crash-1").await;
        let provider = Arc::new(
            ScriptedProvider::new(ProviderId::new("scripted"), ModelId::new("test"), [])
                .with_deferred_polls(
                    "def-crash-1",
                    [ScriptedTurn::TextWithUsage(
                        "redeemed across crash".to_string(),
                        usage(80, 20),
                    )],
                ),
        );
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(&provider)))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::open_store(runtime, log, SessionOptions::default())
            .await
            .unwrap();

        // Phase 1: open performs zero I/O and surfaces DeferredPoll pending recovery.
        assert_eq!(provider.requests().len(), 0);
        assert_eq!(provider.deferred_fetch_count(), 0);
        assert!(matches!(
            session.pending_recovery().unwrap().phase,
            crate::PendingRecoveryPhase::DeferredPoll { ref handle_id, .. } if handle_id == "def-crash-1"
        ));

        // Phase 2: resume_interrupted redeems the handle via fetch_deferred with zero stream POSTs.
        let resumed = session
            .resume_interrupted(crate::ReplayOptions::default())
            .await
            .unwrap();
        let crate::ResumeOutcome::Completed(Some(agent_outcome)) = resumed else {
            panic!("expected completed resume outcome, got: {resumed:?}");
        };
        assert_eq!(agent_outcome.stop, AgentLoopStop::Completed);
        assert_eq!(provider.requests().len(), 0);
        assert_eq!(provider.deferred_fetch_count(), 1);
        assert!(session.pending_recovery().is_none());
        assert!(
            session
                .store()
                .find_open_operations(MAIN_LANE, None)
                .unwrap()
                .is_empty()
        );

        let doc = session.history().load().unwrap();
        let total = crate::aggregate_document_usage(&doc);
        assert_eq!(total.total_tokens, 100);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn expired_deferred_handle_fails_fast_without_network_polling() {
        let provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            [ScriptedTurn::deferred_with_expiry(
                "def-expired-1",
                Some(500),
                Some(crate::now_ms() - 1_000),
            )],
        ));
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(&provider)))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::create_ephemeral(
            runtime,
            SessionOptions::default().retry(crate::AutoRetrySettings {
                enabled: false,
                ..Default::default()
            }),
        )
        .await
        .unwrap();

        let outcome = session.prompt("run expired handle").await.unwrap();
        let PromptOutcome::Agent(agent_outcome) = outcome else {
            panic!("expected agent outcome");
        };
        assert_eq!(agent_outcome.stop, AgentLoopStop::ProviderError);
        assert_eq!(provider.deferred_fetch_count(), 0);
        let last_err = agent_outcome
            .final_context
            .messages
            .iter()
            .rev()
            .find_map(|m| match m {
                Message::Assistant(a) => a.error_message.clone(),
                _ => None,
            })
            .unwrap_or_default();
        assert!(
            last_err.contains("expired"),
            "expected expiry error message, got: {last_err}"
        );
        session.shutdown().await;
    }

    #[tokio::test]
    async fn abort_and_abandon_interrupted_invoke_cancel_deferred_best_effort() {
        // Part A: Live abort while sleeping on a deferred handle calls cancel_deferred.
        let live_provider = Arc::new(
            ScriptedProvider::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                [ScriptedTurn::deferred("def-abort-live", Some(10_000))],
            )
            .with_deferred_polls("def-abort-live", [ScriptedTurn::WaitForAbort]),
        );
        let live_runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(
                &live_provider,
            )))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let live_session = Arc::new(
            Generation::create_ephemeral(live_runtime, SessionOptions::default())
                .await
                .unwrap(),
        );
        let mut sub = live_session.subscribe();
        let prompt_session = Arc::clone(&live_session);
        let prompt_task = tokio::spawn(async move { prompt_session.prompt("slow job").await });
        loop {
            let ev = sub.events.recv().await.unwrap();
            if let crate::AgentSessionEvent::EntryAppended { entry, .. } = ev.event
                && let SessionEntry::Message(msg) = entry.entry.as_ref()
                && let Some(Message::Assistant(a)) = msg.message.as_standard()
                && a.stop_reason == StopReason::Deferred
            {
                break;
            }
        }
        live_session.abort_and_wait().await;
        let _ = prompt_task.await.unwrap();
        assert_eq!(
            live_provider.cancelled_deferred_handles(),
            vec!["def-abort-live".to_string()]
        );
        live_session.shutdown().await;

        // Part B: Sending a new prompt on a reopened interrupted deferred session auto-abandons
        // and calls cancel_deferred on the orphaned handle before running the new prompt.
        let crash_log = seed_interrupted_deferred_log("def-abandon-1").await;
        let abandon_provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            [ScriptedTurn::Text("fresh answer".to_string())],
        ));
        let abandon_runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(
                &abandon_provider,
            )))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let abandon_session =
            Generation::open_store(abandon_runtime, crash_log, SessionOptions::default())
                .await
                .unwrap();
        assert!(abandon_provider.cancelled_deferred_handles().is_empty());

        let fresh = abandon_session.prompt("fresh question").await.unwrap();
        assert!(matches!(fresh, PromptOutcome::Agent(_)));
        assert_eq!(
            abandon_provider.cancelled_deferred_handles(),
            vec!["def-abandon-1".to_string()]
        );
        abandon_session.shutdown().await;
    }

    #[tokio::test]
    async fn transient_fetch_deferred_failure_retries_same_handle_without_new_stream_request() {
        let provider = Arc::new(
            ScriptedProvider::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                [ScriptedTurn::deferred("def-transient-1", Some(500))],
            )
            .with_deferred_polls(
                "def-transient-1",
                [
                    ScriptedTurn::Error("503 Service Unavailable".to_string()),
                    ScriptedTurn::TextWithUsage("recovered poll".to_string(), usage(40, 10)),
                ],
            ),
        );
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(&provider)))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::create_ephemeral(runtime, SessionOptions::default())
            .await
            .unwrap();

        let outcome = session.prompt("transient poll job").await.unwrap();
        let PromptOutcome::Agent(agent_outcome) = outcome else {
            panic!("expected agent outcome");
        };
        assert_eq!(agent_outcome.stop, AgentLoopStop::Completed);
        assert_eq!(provider.requests().len(), 1);
        assert_eq!(provider.deferred_fetch_count(), 2);
        session.shutdown().await;
    }

    #[tokio::test]
    async fn manual_abort_during_stream_or_tool_can_continue_stopped_in_place_and_across_reopen() {
        use crate::test_raw_json;
        use pi_contract::{
            Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolSpec, ToolUpdateSink,
        };
        use pi_core::{ToolCall, ToolResult};
        use serde_json::json;
        use tokio::sync::Notify;

        // 1. Manual Esc/abort during model streaming -> continue_stopped() omits the
        //    trailing Aborted assistant and re-requests the clean user prompt, both
        //    in-process and after closing & reopening the session store.
        let stream_provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            [
                ScriptedTurn::WaitForAbort,
                ScriptedTurn::Text("completed after manual stop".to_string()),
                ScriptedTurn::WaitForAbort,
            ],
        ));
        let repo = InMemorySessionRepository::default();
        let log = create_repo_store(&repo, SessionHeader::new("manual-stop-stream")).await;
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(
                &stream_provider,
            )))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::open_store(runtime, log, SessionOptions::default())
            .await
            .unwrap();
        assert!(!session.can_continue_stopped());
        assert!(matches!(
            session.continue_stopped().await.unwrap(),
            PromptOutcome::Handled
        ));

        let mut events = session.subscribe().events;
        let running = tokio::spawn({
            let session = Arc::clone(&session);
            async move { session.prompt("explain safe replay").await }
        });
        loop {
            let ev = events.recv().await.unwrap();
            if matches!(
                ev.event,
                AgentSessionEvent::Agent(ref inner) if matches!(inner.as_ref(), AgentEvent::TurnStart)
            ) {
                break;
            }
        }
        tokio::task::yield_now().await;
        session.abort();
        let PromptOutcome::Agent(aborted_outcome) = running.await.unwrap().unwrap() else {
            panic!("expected aborted agent outcome");
        };
        assert_eq!(aborted_outcome.stop, AgentLoopStop::Aborted);
        assert!(session.pending_recovery().is_none());
        assert!(session.can_continue_stopped());

        let PromptOutcome::Agent(continued_outcome) = session.continue_stopped().await.unwrap()
        else {
            panic!("expected continued agent outcome");
        };
        assert_eq!(continued_outcome.stop, AgentLoopStop::Completed);
        assert!(!session.can_continue_stopped());

        let requests = stream_provider.requests();
        assert_eq!(requests.len(), 2);
        assert!(
            requests[1].messages.iter().all(|msg| !matches!(
                msg,
                Message::Assistant(a) if matches!(a.stop_reason, StopReason::Aborted | StopReason::Error)
            )),
            "continued provider request must exclude the omitted Aborted assistant"
        );

        // Start a second turn, manually abort it, close the session, and reopen it:
        // `can_continue_stopped()` and `continue_stopped()` must also work after reopen!
        let mut events2 = session.subscribe().events;
        let running2 = tokio::spawn({
            let session = Arc::clone(&session);
            async move { session.prompt("second question before quit").await }
        });
        loop {
            let ev = events2.recv().await.unwrap();
            if matches!(
                ev.event,
                AgentSessionEvent::Agent(ref inner) if matches!(inner.as_ref(), AgentEvent::TurnStart)
            ) {
                break;
            }
        }
        tokio::task::yield_now().await;
        session.abort();
        let _ = running2.await.unwrap().unwrap();
        assert!(session.can_continue_stopped());
        session.shutdown().await;
        drop(session);

        let reopen_provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            [ScriptedTurn::Text("continued after reopen".to_string())],
        ));
        let reopen_runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(
                &reopen_provider,
            )))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let reopened = Generation::open_store(
            reopen_runtime,
            open_repo_store(&repo, "manual-stop-stream").await,
            SessionOptions::default(),
        )
        .await
        .unwrap();
        assert!(reopened.pending_recovery().is_none());
        assert!(reopened.can_continue_stopped());
        let PromptOutcome::Agent(reopen_continued) = reopened.continue_stopped().await.unwrap()
        else {
            panic!("expected continued outcome after reopen");
        };
        assert_eq!(reopen_continued.stop, AgentLoopStop::Completed);
        assert!(!reopened.can_continue_stopped());
        reopened.shutdown().await;

        // 2. Manual Esc/abort while a tool is running -> continue_stopped() omits the
        //    trailing Aborted assistant and resumes the model from the aborted ToolResult
        //    without blindly re-running a side-effecting tool.
        struct BlockingSideEffectTool {
            runs: Arc<AtomicUsize>,
            entered: Arc<Notify>,
        }
        #[async_trait::async_trait]
        impl Tool for BlockingSideEffectTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "deploy_job".to_string(),
                    label: "Deploy".to_string(),
                    description: "Side-effecting job".to_string(),
                    parameters: test_raw_json(json!({"type": "object"})),
                    output_schema: None,
                    constrained_sampling: None,
                    execution_mode: pi_core::ToolExecutionMode::Sequential,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn execute(
                &self,
                context: ToolContext,
                _tool_call_id: ToolCallId,
                _params: Arc<serde_json::value::RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                self.runs.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_waiters();
                context.signal().wait().await;
                Err(ToolError::Aborted)
            }
        }
        struct ToolPlugin {
            runs: Arc<AtomicUsize>,
            entered: Arc<Notify>,
        }
        #[pi_contract::plugin]
        impl Plugin for ToolPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("manual-stop-tool-plugin")
            }
            fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
                ctx.register_tool(Arc::new(BlockingSideEffectTool {
                    runs: Arc::clone(&self.runs),
                    entered: Arc::clone(&self.entered),
                }))?;
                Ok(())
            }
        }

        let tool_runs = Arc::new(AtomicUsize::new(0));
        let tool_entered = Arc::new(Notify::new());
        let tool_provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            [
                ScriptedTurn::ToolCalls(vec![ToolCall::new(
                    "call-deploy-1",
                    "deploy_job",
                    test_raw_json(json!({})),
                )]),
                ScriptedTurn::Text("saw aborted deploy_job result and resumed safely".to_string()),
            ],
        ));
        let tool_runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(
                &tool_provider,
            )))
            .plugin(ToolPlugin {
                runs: Arc::clone(&tool_runs),
                entered: Arc::clone(&tool_entered),
            })
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                active_tools: vec!["deploy_job".to_string()],
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let tool_session = Generation::create_ephemeral(tool_runtime, SessionOptions::default())
            .await
            .unwrap();

        let entered_wait = tool_entered.notified();
        let running_tool = tokio::spawn({
            let session = Arc::clone(&tool_session);
            async move { session.prompt("run deploy").await }
        });
        entered_wait.await;
        tool_session.abort();
        let PromptOutcome::Agent(aborted_tool_run) = running_tool.await.unwrap().unwrap() else {
            panic!("expected aborted tool run");
        };
        assert_eq!(aborted_tool_run.stop, AgentLoopStop::Aborted);
        assert_eq!(tool_runs.load(Ordering::SeqCst), 1);
        assert!(tool_session.can_continue_stopped());

        let PromptOutcome::Agent(resumed_tool_run) = tool_session.continue_stopped().await.unwrap()
        else {
            panic!("expected continued outcome after tool abort");
        };
        assert_eq!(resumed_tool_run.stop, AgentLoopStop::Completed);
        assert_eq!(
            tool_runs.load(Ordering::SeqCst),
            1,
            "continue_stopped must not blindly re-execute an aborted side-effecting tool"
        );
        assert!(!tool_session.can_continue_stopped());
        tool_session.shutdown().await;
    }

    #[tokio::test]
    async fn main_session_safepoint_suspend_persists_across_reopen_and_resumes_in_place() {
        use crate::test_raw_json;
        use pi_contract::{Tool, ToolContext, ToolError, ToolResult, ToolSpec, ToolUpdateSink};
        use pi_core::{ToolCall, ToolCallId};
        use serde_json::json;

        let repo = InMemorySessionRepository::new();
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let tool_runs = Arc::new(AtomicUsize::new(0));

        struct GatedTool {
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            runs: Arc<AtomicUsize>,
        }

        #[async_trait::async_trait]
        impl Tool for GatedTool {
            fn spec(&self) -> ToolSpec {
                ToolSpec {
                    name: "work_step".to_string(),
                    label: "Work Step".to_string(),
                    description: "Finishes cleanly under cooperative suspend".to_string(),
                    parameters: test_raw_json(json!({ "type": "object", "properties": {} })),
                    output_schema: None,
                    constrained_sampling: None,
                    execution_mode: pi_core::ToolExecutionMode::Sequential,
                    prompt_snippet: None,
                    prompt_guidelines: Vec::new(),
                }
            }

            async fn execute(
                &self,
                context: ToolContext,
                _tool_call_id: ToolCallId,
                _params: Arc<serde_json::value::RawValue>,
                _updates: ToolUpdateSink,
            ) -> Result<ToolResult, ToolError> {
                self.runs.fetch_add(1, Ordering::SeqCst);
                self.entered.notify_waiters();
                self.release.notified().await;
                assert!(
                    !context.signal().is_aborted(),
                    "cooperative suspend must not abort in-flight tools"
                );
                Ok(ToolResult::text("step-1-done"))
            }
        }

        struct GatedToolPlugin {
            entered: Arc<tokio::sync::Notify>,
            release: Arc<tokio::sync::Notify>,
            runs: Arc<AtomicUsize>,
        }

        #[pi_contract::plugin]
        impl Plugin for GatedToolPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("gated-suspend-tool")
            }

            fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
                context.register_tool(Arc::new(GatedTool {
                    entered: Arc::clone(&self.entered),
                    release: Arc::clone(&self.release),
                    runs: Arc::clone(&self.runs),
                }))
            }
        }

        let provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            vec![
                ScriptedTurn::ToolCalls(vec![ToolCall::new(
                    "call-work-1",
                    "work_step",
                    test_raw_json(json!({})),
                )]),
                ScriptedTurn::Text("resumed after pause cleanly".to_string()),
            ],
        ));
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(&provider)))
            .plugin(GatedToolPlugin {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                runs: Arc::clone(&tool_runs),
            })
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                active_tools: vec!["work_step".to_string()],
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::open_store(
            runtime,
            create_repo_store(&repo, SessionHeader::new("main-suspend-persist")).await,
            SessionOptions::default(),
        )
        .await
        .unwrap();
        let mut subscription = session.subscribe();

        let entered_wait = entered.notified();
        let running = tokio::spawn({
            let session = Arc::clone(&session);
            async move { session.prompt("run step").await }
        });
        entered_wait.await;

        let reason = pi_core::SuspendReason::user_paused("Need to check git diff");
        assert!(session.suspend(reason.clone()));
        assert!(!session.suspend(pi_core::SuspendReason::user_paused("duplicate")));
        assert!(session.is_suspending());

        release.notify_waiters();
        let PromptOutcome::Agent(paused) = running.await.unwrap().unwrap() else {
            panic!("expected suspended outcome");
        };
        assert_eq!(paused.stop, AgentLoopStop::Suspended);
        assert_eq!(tool_runs.load(Ordering::SeqCst), 1);
        assert_eq!(provider.requests().len(), 1);
        assert!(!session.is_suspending());
        assert_eq!(session.suspended_reason(), Some(reason.clone()));
        assert!(session.can_continue_suspended());
        assert!(!session.can_continue_stopped());

        let mut saw_suspend_requested = false;
        let mut saw_session_suspended = false;
        while let Ok(ev) = subscription.events.try_recv() {
            match ev.event {
                crate::AgentSessionEvent::SuspendRequested { reason: r } if r == reason => {
                    saw_suspend_requested = true;
                }
                crate::AgentSessionEvent::SessionSuspended { reason: r } if r == reason => {
                    saw_session_suspended = true;
                }
                _ => {}
            }
        }
        assert!(saw_suspend_requested);
        assert!(saw_session_suspended);
        session.shutdown().await;

        // Reopen from disk and confirm suspended state + reason survive restart.
        let reopen_runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(Arc::clone(&provider)))
            .plugin(GatedToolPlugin {
                entered: Arc::clone(&entered),
                release: Arc::clone(&release),
                runs: Arc::clone(&tool_runs),
            })
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                active_tools: vec!["work_step".to_string()],
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let reopened = Generation::open_store(
            reopen_runtime,
            open_repo_store(&repo, "main-suspend-persist").await,
            SessionOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(reopened.suspended_reason(), Some(reason));
        assert!(reopened.can_continue_suspended());
        assert!(!reopened.can_continue_stopped());
        assert!(reopened.pending_recovery().is_none());

        let PromptOutcome::Agent(resumed) = reopened
            .run_submission(crate::runtime::SessionSubmission::ContinueSuspended)
            .await
            .unwrap()
            .map(PromptOutcome::Agent)
            .unwrap()
        else {
            panic!("expected resumed agent outcome");
        };
        assert_eq!(resumed.stop, AgentLoopStop::Completed);
        assert_eq!(provider.requests().len(), 2);
        assert_eq!(tool_runs.load(Ordering::SeqCst), 1);
        assert_eq!(reopened.suspended_reason(), None);
        assert!(!reopened.can_continue_suspended());

        let doc = reopened.store().shared_document().unwrap();
        let runs = crate::summarize_main_lane_runs(&doc);
        assert_eq!(runs.len(), 2);
        assert_eq!(runs[0].outcome, crate::RunOutcome::Suspended);
        assert_eq!(runs[1].outcome, crate::RunOutcome::Completed);
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn generation_is_not_idle_while_transition_guard_is_alive() {
        let repo = InMemorySessionRepository::new();
        let provider = Arc::new(ScriptedProvider::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            vec![ScriptedTurn::Text("ok".to_string())],
        ));
        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::from_provider(provider))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Generation::open_store(
            runtime,
            create_repo_store(&repo, SessionHeader::new("transition-guard-idle")).await,
            SessionOptions::default(),
        )
        .await
        .unwrap();

        assert!(session.is_idle());
        {
            let _guard = session.begin_replacement().await.unwrap();
            assert!(
                !session.is_idle(),
                "generation must NOT report is_idle() while GenerationTransitionGuard is alive"
            );
            assert!(matches!(
                session.record_usage(pi_core::Usage::default(), None).await,
                Err(crate::SessionError::Busy)
            ));
        }
        assert!(
            session.is_idle(),
            "dropping uncommitted GenerationTransitionGuard must restore idle state"
        );

        let idle_guard = session.begin_idle_replacement().unwrap();
        assert!(
            !session.is_idle(),
            "generation must NOT report is_idle() while idle GenerationTransitionGuard is alive"
        );
        idle_guard.commit_shutdown(&session).await;
        assert!(session.is_closed());
    }
}
