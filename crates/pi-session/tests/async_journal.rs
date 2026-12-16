use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_agent::AgentOptions;
use pi_core::{
    ContentBlock, Message, ModelId, PluginId, ProviderId, ToolCall, ToolCallId, ToolExecutionMode,
    ToolResult, ToolSpec, UserMessage,
};
use pi_plugin::{
    Command, CommandContext, CommandError, CommandOutcome, CommandSpec, Plugin, PluginContext,
    PresentationMode, RegisterContext, Tool, ToolContext, ToolError, ToolUpdateSink,
};
use pi_runtime::PiRuntime;
use pi_session::{
    HistoryError, PiPluginContext, PluginContextBinding, Session, SessionEntry, SessionHeader,
    SessionJournal, SessionLocation, SessionMutation, SessionOptions, SessionPersistenceConfig,
    SessionStore,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tokio::sync::oneshot;

struct JournalGate {
    entered: oneshot::Sender<Vec<SessionMutation>>,
    release: oneshot::Receiver<Result<(), HistoryError>>,
}

struct DelayedJournalState {
    location: SessionLocation,
    materialized: AtomicBool,
    committed: Mutex<Vec<SessionMutation>>,
    fail_next_materialize: AtomicBool,
    fail_next_append: AtomicBool,
    yield_on_write: AtomicBool,
    gates: Mutex<VecDeque<JournalGate>>,
    tool_result_gate: Mutex<Option<JournalGate>>,
    custom_type_gate: Mutex<Option<(String, JournalGate)>>,
}

#[derive(Clone)]
struct DelayedJournalController {
    state: Arc<DelayedJournalState>,
}

struct DelayedJournal {
    state: Arc<DelayedJournalState>,
}

impl DelayedJournal {
    fn new(id: &str) -> (Self, DelayedJournalController) {
        let state = Arc::new(DelayedJournalState {
            location: SessionLocation::Memory {
                key: format!("delayed://{id}"),
            },
            materialized: AtomicBool::new(false),
            committed: Mutex::new(Vec::new()),
            fail_next_materialize: AtomicBool::new(false),
            fail_next_append: AtomicBool::new(false),
            yield_on_write: AtomicBool::new(false),
            gates: Mutex::new(VecDeque::new()),
            tool_result_gate: Mutex::new(None),
            custom_type_gate: Mutex::new(None),
        });
        (
            Self {
                state: Arc::clone(&state),
            },
            DelayedJournalController { state },
        )
    }
}

impl DelayedJournalController {
    fn arm_gate(
        &self,
    ) -> (
        oneshot::Receiver<Vec<SessionMutation>>,
        oneshot::Sender<Result<(), HistoryError>>,
    ) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        self.state.gates.lock().unwrap().push_back(JournalGate {
            entered: entered_tx,
            release: release_rx,
        });
        (entered_rx, release_tx)
    }

    fn arm_tool_result_gate(
        &self,
    ) -> (
        oneshot::Receiver<Vec<SessionMutation>>,
        oneshot::Sender<Result<(), HistoryError>>,
    ) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.state.tool_result_gate.lock().unwrap() = Some(JournalGate {
            entered: entered_tx,
            release: release_rx,
        });
        (entered_rx, release_tx)
    }

    fn arm_custom_type_gate(
        &self,
        custom_type: &str,
    ) -> (
        oneshot::Receiver<Vec<SessionMutation>>,
        oneshot::Sender<Result<(), HistoryError>>,
    ) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        *self.state.custom_type_gate.lock().unwrap() = Some((
            custom_type.to_string(),
            JournalGate {
                entered: entered_tx,
                release: release_rx,
            },
        ));
        (entered_rx, release_tx)
    }

    fn fail_next_materialize(&self) {
        self.state
            .fail_next_materialize
            .store(true, Ordering::Release);
    }

    fn fail_next_append(&self) {
        self.state.fail_next_append.store(true, Ordering::Release);
    }

    fn set_yield_on_write(&self, enabled: bool) {
        self.state.yield_on_write.store(enabled, Ordering::Release);
    }

    fn committed(&self) -> Vec<SessionMutation> {
        self.state.committed.lock().unwrap().clone()
    }

    fn is_materialized(&self) -> bool {
        self.state.materialized.load(Ordering::Acquire)
    }
}

fn batch_contains_tool_result(batch: &[SessionMutation]) -> bool {
    batch.iter().any(|mutation| {
        matches!(
            mutation,
            SessionMutation::Entry { record, .. }
                if matches!(
                    record.entry.as_ref(),
                    SessionEntry::Message(entry) if entry.message.role() == "toolResult"
                )
        )
    })
}

fn batch_contains_custom_type(batch: &[SessionMutation], target: &str) -> bool {
    batch.iter().any(|mutation| {
        matches!(
            mutation,
            SessionMutation::Entry { record, .. }
                if matches!(
                    record.entry.as_ref(),
                    SessionEntry::Custom(custom) if custom.custom_type == target
                )
        )
    })
}

impl DelayedJournal {
    async fn await_matching_gate(&self, batch: &[SessionMutation]) -> Result<(), HistoryError> {
        if self.state.yield_on_write.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
        let matching_tool_gate = if batch_contains_tool_result(batch) {
            self.state.tool_result_gate.lock().unwrap().take()
        } else {
            None
        };
        let matching_custom_gate = {
            let mut slot = self.state.custom_type_gate.lock().unwrap();
            if slot
                .as_ref()
                .is_some_and(|(target, _)| batch_contains_custom_type(batch, target))
            {
                slot.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        let gate = matching_tool_gate
            .or(matching_custom_gate)
            .or_else(|| self.state.gates.lock().unwrap().pop_front());
        if let Some(gate) = gate {
            let _ = gate.entered.send(batch.to_vec());
            if let Ok(result) = gate.release.await {
                result?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl SessionJournal for DelayedJournal {
    fn location(&self) -> &SessionLocation {
        &self.state.location
    }

    fn is_materialized(&self) -> bool {
        self.state.materialized.load(Ordering::Acquire)
    }

    async fn materialize(
        &mut self,
        _header: &SessionHeader,
        backlog: &[SessionMutation],
    ) -> Result<bool, HistoryError> {
        if self.is_materialized() {
            return Ok(false);
        }
        self.await_matching_gate(backlog).await?;
        if self
            .state
            .fail_next_materialize
            .swap(false, Ordering::AcqRel)
        {
            return Err(HistoryError::Storage(
                "injected materialize failure".to_string(),
            ));
        }
        self.state
            .committed
            .lock()
            .unwrap()
            .extend(backlog.iter().cloned());
        self.state.materialized.store(true, Ordering::Release);
        Ok(true)
    }

    async fn append(&mut self, batch: &[SessionMutation]) -> Result<(), HistoryError> {
        if !self.is_materialized() {
            return Err(HistoryError::Storage(
                "append called before materialize".to_string(),
            ));
        }
        self.await_matching_gate(batch).await?;
        if self.state.fail_next_append.swap(false, Ordering::AcqRel) {
            return Err(HistoryError::Storage("injected append failure".to_string()));
        }
        self.state
            .committed
            .lock()
            .unwrap()
            .extend(batch.iter().cloned());
        Ok(())
    }
}

#[tokio::test]
async fn commit_survives_caller_cancellation() {
    let (journal, controller) = DelayedJournal::new("cancel-safe");
    let log = SessionStore::deferred(
        SessionHeader::new("cancel-safe"),
        Box::new(journal),
        tokio::runtime::Handle::current(),
    )
    .unwrap();

    let (mut entered, release) = controller.arm_gate();
    {
        let commit = log.append_message(Message::User(UserMessage::text("must survive drop", 1)));
        tokio::pin!(commit);
        let received = tokio::select! {
            _ = &mut commit => panic!("commit must wait on journal gate"),
            received = &mut entered => received.unwrap(),
        };
        assert_eq!(received.len(), 1);
        // Dropping `commit` cancels the caller future while journal I/O is in flight.
    }

    // Write-ahead invariant: memory has not advanced while journal ack is pending.
    assert_eq!(log.sequence(), 0);
    assert!(!log.is_materialized());

    // Release journal I/O and verify the spawned commit task finishes applying to memory.
    release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while log.sequence() < 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    assert!(log.is_materialized());
    assert!(controller.is_materialized());
    assert_eq!(log.sequence(), 1);
    assert_eq!(log.load().unwrap().messages().len(), 1);
    assert_eq!(controller.committed().len(), 1);
}

#[tokio::test]
async fn reads_do_not_wait_for_journal_io() {
    let (journal, controller) = DelayedJournal::new("nonblocking-reads");
    let log = SessionStore::deferred(
        SessionHeader::new("nonblocking-reads"),
        Box::new(journal),
        tokio::runtime::Handle::current(),
    )
    .unwrap();

    log.append_message(Message::User(UserMessage::text("first", 1)))
        .await
        .unwrap();
    assert_eq!(log.sequence(), 1);

    let (entered, release) = controller.arm_gate();
    let writer = tokio::spawn({
        let log = log.clone();
        async move {
            log.append_message(Message::User(UserMessage::text("second", 2)))
                .await
        }
    });

    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();

    // Writer is paused inside DelayedJournal::append; synchronous readers must NOT block.
    assert_eq!(log.sequence(), 1);
    assert_eq!(log.load().unwrap().messages().len(), 1);
    assert_eq!(log.shared_document().unwrap().messages().len(), 1);
    assert_eq!(log.branch_entries().unwrap().len(), 1);
    assert_eq!(log.context().unwrap().messages.len(), 1);
    assert_eq!(log.stats().message_count, 1);

    release.send(Ok(())).unwrap();
    writer.await.unwrap().unwrap();
    assert_eq!(log.sequence(), 2);
    assert_eq!(log.load().unwrap().messages().len(), 2);
}

#[tokio::test]
async fn failed_append_leaves_state_unchanged_and_retryable() {
    let (journal, controller) = DelayedJournal::new("write-ahead-rollback");
    let log = SessionStore::deferred(
        SessionHeader::new("write-ahead-rollback"),
        Box::new(journal),
        tokio::runtime::Handle::current(),
    )
    .unwrap();

    // Failed materialize leaves deferred session unmaterialized and empty.
    controller.fail_next_materialize();
    let err = log
        .append_message(Message::User(UserMessage::text("first", 1)))
        .await
        .unwrap_err();
    assert!(matches!(err, HistoryError::Storage(_)));
    assert!(!log.is_materialized());
    assert_eq!(log.sequence(), 0);
    assert!(log.load().unwrap().entries.is_empty());
    assert!(controller.committed().is_empty());

    // Retry materialize succeeds cleanly.
    let first_id = log
        .append_message(Message::User(UserMessage::text("first", 1)))
        .await
        .unwrap();
    assert!(log.is_materialized());
    assert_eq!(log.sequence(), 1);
    assert!(log.get_entry(&first_id).is_some());

    // Failed append leaves in-memory state untouched.
    controller.fail_next_append();
    let err = log
        .append_message(Message::User(UserMessage::text("second", 2)))
        .await
        .unwrap_err();
    assert!(matches!(err, HistoryError::Storage(_)));
    assert_eq!(log.sequence(), 1);
    assert_eq!(log.load().unwrap().messages().len(), 1);
    assert_eq!(controller.committed().len(), 1);

    // Retry append succeeds cleanly with sequence 2.
    let second_id = log
        .append_message(Message::User(UserMessage::text("second", 2)))
        .await
        .unwrap();
    assert_eq!(log.sequence(), 2);
    assert_eq!(log.load().unwrap().messages().len(), 2);
    assert_eq!(controller.committed().len(), 2);
    assert!(log.get_entry(&second_id).is_some());
}

#[tokio::test]
async fn concurrent_commits_are_serialized_in_order() {
    let (journal, controller) = DelayedJournal::new("concurrent");
    controller.set_yield_on_write(true);
    let log = SessionStore::deferred(
        SessionHeader::new("concurrent"),
        Box::new(journal),
        tokio::runtime::Handle::current(),
    )
    .unwrap();

    log.append_message(Message::User(UserMessage::text("seed", 1)))
        .await
        .unwrap();

    let mut tasks = Vec::new();
    for index in 0..16 {
        let log = log.clone();
        tasks.push(tokio::spawn(async move {
            log.append_custom_entry(format!("item-{index}"), None).await
        }));
    }
    let mut committed_ids = Vec::new();
    for task in tasks {
        committed_ids.push(task.await.unwrap().unwrap());
    }
    assert_eq!(committed_ids.len(), 16);

    assert_eq!(log.sequence(), 17);
    let durable = controller.committed();
    assert_eq!(durable.len(), 17);
    let durable_seqs: Vec<u64> = durable.iter().map(SessionMutation::seq).collect();
    assert_eq!(durable_seqs, (1..=17).collect::<Vec<_>>());

    let doc = log.load().unwrap();
    assert_eq!(doc.entries.len(), 17);
    let durable_entry_ids: Vec<&str> = durable
        .iter()
        .map(|mutation| match mutation {
            SessionMutation::Entry { record, .. } => record.id.as_str(),
            other => panic!("unexpected mutation: {other:?}"),
        })
        .collect();
    let memory_entry_ids: Vec<&str> = doc.entries.iter().map(|entry| entry.id.as_str()).collect();
    assert_eq!(memory_entry_ids, durable_entry_ids);
}

struct EchoTool;

#[async_trait]
impl Tool for EchoTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "echo_tool".into(),
            label: "Echo Tool".into(),
            description: "echoes input".into(),
            parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Sequential,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }

    async fn execute(
        &self,
        _context: ToolContext,
        _call_id: ToolCallId,
        _input: Arc<serde_json::value::RawValue>,
        _updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        Ok(ToolResult::text("tool-output"))
    }
}

struct EchoToolPlugin;

#[pi_plugin::plugin]
impl Plugin for EchoToolPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("echo-tool-plugin")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_tool(Arc::new(EchoTool))?;
        Ok(())
    }
}

#[tokio::test]
async fn tool_result_durable_before_next_provider_request() {
    let (journal, controller) = DelayedJournal::new("tool-result-durable");
    let (tool_result_entered, tool_result_release) = controller.arm_tool_result_gate();

    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::ToolCalls(vec![ToolCall::new(
            "call-1",
            "echo_tool",
            pi_core::json::parse_raw_value(b"{}").unwrap(),
        )]),
        ScriptedTurn::Text("final answer".into()),
    ]);
    let provider = provider_plugin.provider();

    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .plugin(EchoToolPlugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let session = Session::create_standalone(
        runtime,
        SessionPersistenceConfig::Journal(Box::new(journal)),
        SessionOptions::default(),
    )
    .await
    .unwrap();

    let prompt_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("run tool").await }
    });

    // Wait until the tool result commit enters DelayedJournal::append and blocks there.
    let pending_batch = tokio::time::timeout(Duration::from_secs(2), tool_result_entered)
        .await
        .unwrap()
        .unwrap();
    assert!(batch_contains_tool_result(&pending_batch));

    // Yield and wait briefly: the second provider request MUST NOT fire while tool result I/O is pending.
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        provider.requests().len(),
        1,
        "next provider request must wait until the tool result is durably committed"
    );

    // Release the tool result commit; now the second provider request proceeds.
    tool_result_release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), prompt_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(provider.requests().len(), 2);
    let durable = controller.committed();
    assert!(batch_contains_tool_result(&durable));
    assert!(durable.iter().any(|mutation| {
        matches!(
            mutation,
            SessionMutation::Entry { record, .. }
                if matches!(
                    record.entry.as_ref(),
                    SessionEntry::Message(entry)
                        if matches!(
                            entry.message.as_standard(),
                            Some(Message::Assistant(msg))
                                if msg.content.iter().any(|b| matches!(b, ContentBlock::ToolCall(_)))
                        )
                )
        )
    }));
}

struct CheckpointCommand {
    controller: DelayedJournalController,
    after_append: Arc<AtomicUsize>,
    saw_durable_after_await: Arc<AtomicBool>,
}

#[async_trait]
impl Command for CheckpointCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: "checkpoint".into(),
            description: "append custom entry".into(),
            argument_hint: None,
        }
    }

    async fn execute(
        &self,
        context: CommandContext,
        _arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        context
            .session
            .append_entry(
                "plugin.checkpoint",
                Some(pi_core::json::parse_raw_value(br#"{"ok":true}"#).unwrap()),
            )
            .await
            .map_err(|err| CommandError::Execution(err.to_string()))?;
        let durable = batch_contains_custom_type(&self.controller.committed(), "plugin.checkpoint");
        self.saw_durable_after_await
            .store(durable, Ordering::Release);
        self.after_append.fetch_add(1, Ordering::Release);
        Ok(CommandOutcome::Handled)
    }
}

struct CheckpointPlugin {
    controller: DelayedJournalController,
    after_append: Arc<AtomicUsize>,
    saw_durable_after_await: Arc<AtomicBool>,
}

#[pi_plugin::plugin]
impl Plugin for CheckpointPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("checkpoint-plugin")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_command(Arc::new(CheckpointCommand {
            controller: self.controller.clone(),
            after_append: Arc::clone(&self.after_append),
            saw_durable_after_await: Arc::clone(&self.saw_durable_after_await),
        }))?;
        Ok(())
    }
}

#[tokio::test]
async fn plugin_append_entry_awaits_durable_commit() {
    let (journal, controller) = DelayedJournal::new("plugin-append");
    let after_append = Arc::new(AtomicUsize::new(0));
    let saw_durable_after_await = Arc::new(AtomicBool::new(false));

    let plugin_context = Arc::new(PiPluginContext::new(
        PresentationMode::Print,
        PluginContextBinding::new(),
    ));
    let context_trait: Arc<dyn PluginContext> = plugin_context.clone();
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "seed".into(),
        )]))
        .plugin(CheckpointPlugin {
            controller: controller.clone(),
            after_append: Arc::clone(&after_append),
            saw_durable_after_await: Arc::clone(&saw_durable_after_await),
        })
        .plugin_context(context_trait)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let manager =
        pi_session::SessionManager::new(move |_: pi_session::SessionGenerationRequest| {
            let runtime = runtime.clone();
            let plugin_context = plugin_context.clone();
            async move {
                Ok(
                    pi_session::PreparedSessionGeneration::new(runtime, SessionOptions::default())
                        .bind_plugin_context(plugin_context),
                )
            }
        });
    let session = manager
        .create_session(pi_session::CreateSessionOptions::journal(Box::new(journal)))
        .await
        .unwrap();

    // First materialize the session so custom entries append directly to DelayedJournal::append.
    session.prompt("materialize").await.unwrap();
    assert!(session.history().is_materialized());

    let (entered, release) = controller.arm_custom_type_gate("plugin.checkpoint");
    let cmd_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("/checkpoint").await }
    });

    // Wait until plugin's append_entry enters DelayedJournal::append.
    tokio::time::timeout(Duration::from_secs(2), entered)
        .await
        .unwrap()
        .unwrap();

    // Plugin MUST still be suspended at append_entry().await while journal I/O is blocked.
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert_eq!(after_append.load(Ordering::Acquire), 0);

    // Release journal I/O; plugin resumes and observes the entry already durable.
    release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), cmd_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert_eq!(after_append.load(Ordering::Acquire), 1);
    assert!(saw_durable_after_await.load(Ordering::Acquire));
    manager.shutdown().await.unwrap();
}

struct SharedTurnEndGate {
    armed: Arc<AtomicBool>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[pi_plugin::plugin]
impl Plugin for SharedTurnEndGate {
    fn id(&self) -> PluginId {
        PluginId::new("shared-turn-end-gate")
    }

    async fn turn_end(
        &self,
        _context: pi_plugin::AgentPluginContext,
        _event: pi_plugin::TurnEndEvent,
    ) -> Result<pi_plugin::BoundaryResult, pi_plugin::PluginError> {
        if self.armed.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(pi_plugin::BoundaryResult::default())
    }
}

#[tokio::test]
async fn live_edit_queue_reorder_under_delayed_journal_does_not_cause_early_loop_exit() {
    let (journal, controller) = DelayedJournal::new("live-reorder-no-early-exit");
    let turn_end_entered = Arc::new(tokio::sync::Notify::new());
    let turn_end_release = Arc::new(tokio::sync::Notify::new());
    let arm_flag = Arc::new(AtomicBool::new(false));

    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("seed".into()),
        ScriptedTurn::Text("turn-1".into()),
        ScriptedTurn::Text("turn-2".into()),
        ScriptedTurn::Text("turn-3".into()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .plugin(SharedTurnEndGate {
            armed: Arc::clone(&arm_flag),
            entered: Arc::clone(&turn_end_entered),
            release: Arc::clone(&turn_end_release),
        })
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let session = Session::create_standalone(
        runtime,
        SessionPersistenceConfig::Journal(Box::new(journal)),
        SessionOptions::default(),
    )
    .await
    .unwrap();
    session.prompt("materialize").await.unwrap();
    assert!(session.history().is_materialized());

    // Arm turn_end gate so Turn 1 pauses right before `drain_steering`/`drain_follow_up`.
    arm_flag.store(true, Ordering::Release);
    let prompt_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("start").await }
    });
    tokio::time::timeout(Duration::from_secs(2), turn_end_entered.notified())
        .await
        .unwrap();

    // Enqueue two live follow-up messages while Turn 1 is paused at turn_end.
    session.follow_up("first").await.unwrap();
    session.follow_up("second").await.unwrap();
    let items = session.snapshot().queue.items;
    assert_eq!(items.len(), 2);
    let first_id = items[0].entry_id.clone();
    let second_id = items[1].entry_id.clone();

    // Pause DelayedJournal on the reorder batch (`move_item`), then release turn_end so
    // `run_agent_loop` hits `drain_steering`/`drain_follow_up` while the reorder I/O is pending.
    let (reorder_entered, reorder_release) = controller.arm_gate();
    let move_task = tokio::spawn({
        let session = session.clone();
        async move { session.queue().move_item(&second_id, Some(&first_id)).await }
    });
    tokio::time::timeout(Duration::from_secs(2), reorder_entered)
        .await
        .unwrap()
        .unwrap();

    turn_end_release.notify_one();
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        !prompt_task.is_finished(),
        "run_agent_loop must wait on queue_edit_gate instead of exiting early during live reorder"
    );

    // Release the reorder journal write; both live follow-ups must execute in reordered order.
    reorder_release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), move_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), prompt_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    assert!(session.snapshot().queue.items.is_empty());
    let requests = provider.requests();
    assert_eq!(
        requests.len(),
        4,
        "expected materialize + start + 2 reordered follow-up turns"
    );
    let last_user_text = |req: &pi_plugin::ProviderRequest| -> String {
        req.messages
            .iter()
            .rev()
            .find_map(|msg| match msg {
                Message::User(user) => user.content.first().and_then(|block| match block {
                    ContentBlock::Text(text) => Some(text.text.clone()),
                    _ => None,
                }),
                _ => None,
            })
            .unwrap()
    };
    assert_eq!(last_user_text(&requests[1]), "start");
    assert_eq!(last_user_text(&requests[2]), "second");
    assert_eq!(last_user_text(&requests[3]), "first");
}

#[tokio::test]
async fn dropping_queue_mutation_futures_mid_journal_io_keeps_agent_and_activity_in_sync() {
    let (journal, controller) = DelayedJournal::new("cancel-safe-queue-ops");
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("seed".into()),
        ScriptedTurn::WaitForAbort,
    ]);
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

    let session = Session::create_standalone(
        runtime,
        SessionPersistenceConfig::Journal(Box::new(journal)),
        SessionOptions::default(),
    )
    .await
    .unwrap();
    session.prompt("materialize").await.unwrap();

    let run_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("wait").await }
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while provider.requests().len() < 2 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // 1. Drop live `follow_up` caller future mid-journal-I/O; spawned task must finish
    //    committing to SessionStore + ActivityState + Agent.
    let (enq_entered, enq_release) = controller.arm_gate();
    {
        let mut fut = Box::pin(session.follow_up("first-dropped-caller"));
        tokio::select! {
            _ = &mut fut => panic!("follow_up completed before journal release"),
            entered = enq_entered => { entered.unwrap(); }
        }
        // Drop `fut` while journal append is still blocked.
    }
    enq_release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while session.snapshot().queue.follow_up != ["first-dropped-caller"] {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Enqueue a second item normally so we can test a dropped live `move_item`.
    session.follow_up("second-item").await.unwrap();
    let items = session.snapshot().queue.items;
    assert_eq!(items.len(), 2);
    let id1 = items[0].entry_id.clone();
    let id2 = items[1].entry_id.clone();

    // 2. Drop live `move_item` caller future mid-journal-I/O; reorder must still commit
    //    to SessionStore, Agent, and ActivityState.
    let (move_entered, move_release) = controller.arm_gate();
    {
        let queue = session.queue();
        let mut fut = Box::pin(queue.move_item(&id2, Some(&id1)));
        tokio::select! {
            _ = &mut fut => panic!("move_item completed before journal release"),
            entered = move_entered => { entered.unwrap(); }
        }
    }
    move_release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while session.snapshot().queue.follow_up != ["second-item", "first-dropped-caller"] {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // 3. Drop live `clear` caller future mid-journal-I/O; both Agent and ActivityState
    //    must still clear cleanly once the durable cancellation commits.
    let (clear_entered, clear_release) = controller.arm_gate();
    {
        let queue = session.queue();
        let mut fut = Box::pin(queue.clear());
        tokio::select! {
            _ = &mut fut => panic!("clear completed before journal release"),
            entered = clear_entered => { entered.unwrap(); }
        }
    }
    clear_release.send(Ok(())).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while !session.snapshot().queue.items.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Abort and finish the run: neither Agent nor ActivityState should retain ghost items.
    session.abort();
    tokio::time::timeout(Duration::from_secs(2), run_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(session.snapshot().queue.items.is_empty());

    // Replay the committed JSONL log and confirm zero pending queue items survive recovery.
    let encoded = session.history().encode_jsonl().unwrap();
    let decoded = pi_session::decode_jsonl_bytes(Arc::from(encoded.into_bytes())).unwrap();
    let replayed_log = SessionStore::from_ephemeral_state(
        decoded.header,
        decoded.state.into_state(),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let reopened = Session::open_store(
        PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([]))
            .build()
            .unwrap(),
        replayed_log,
        SessionOptions::default(),
    )
    .await
    .unwrap();
    assert!(reopened.snapshot().queue.items.is_empty());
}

#[tokio::test]
async fn materialize_fast_paths_ephemeral_and_already_materialized_logs_without_waiting_on_writer()
{
    let executor = tokio::runtime::Handle::current();
    let ephemeral =
        SessionStore::ephemeral(SessionHeader::new("ephemeral-fast-path"), executor.clone())
            .unwrap();
    assert!(!ephemeral.is_persistent());
    assert!(!ephemeral.materialize().await.unwrap());
    assert!(!ephemeral.is_materialized());

    let (journal, controller) = DelayedJournal::new("already-materialized-fast-path");
    let log = SessionStore::deferred(
        SessionHeader::new("already-materialized-fast-path"),
        Box::new(journal),
        executor,
    )
    .unwrap();
    assert!(log.materialize().await.unwrap());
    assert!(log.is_materialized());

    // Hold the writer lock inside an in-flight append and prove `materialize()`
    // returns `Ok(false)` immediately without blocking on the writer mutex.
    let (append_entered, append_release) = controller.arm_gate();
    let append_task = tokio::spawn({
        let log = log.clone();
        async move { log.append_custom_entry("blocked-write", None).await }
    });
    tokio::time::timeout(Duration::from_secs(2), append_entered)
        .await
        .unwrap()
        .unwrap();

    let already = tokio::time::timeout(Duration::from_millis(200), log.materialize())
        .await
        .expect("materialize() on an already-materialized log must not wait on writer lock")
        .unwrap();
    assert!(!already);

    append_release.send(Ok(())).unwrap();
    append_task.await.unwrap().unwrap();
}

#[tokio::test]
async fn abort_during_async_operation_start_append_skips_provider_and_finishes_aborted() {
    let (journal, controller) = DelayedJournal::new("abort-during-op-start");
    let log = SessionStore::deferred(
        SessionHeader::new("abort-during-op-start"),
        Box::new(journal),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    log.materialize().await.unwrap();

    let provider = ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
        "provider must not run after abort".into(),
    )]);
    let requests = provider.provider();
    let runtime = PiRuntime::builder().provider(provider).build().unwrap();
    let session = Session::open_store(runtime, log, SessionOptions::default())
        .await
        .unwrap();

    // Pause the async `OperationStarted` journal append inside `begin_text()`,
    // then call `session.abort()` before `Agent::run` has started.
    let (op_start_entered, op_start_release) = controller.arm_gate();
    let run_task = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("cancel before provider").await }
    });
    tokio::time::timeout(Duration::from_secs(2), op_start_entered)
        .await
        .unwrap()
        .unwrap();

    assert!(!session.is_idle());
    session.abort();
    op_start_release.send(Ok(())).unwrap();

    let outcome = tokio::time::timeout(Duration::from_secs(2), run_task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let pi_session::PromptOutcome::Agent(agent_outcome) = outcome else {
        panic!("expected aborted agent outcome after OperationStarted committed, got {outcome:?}");
    };
    assert_eq!(agent_outcome.stop, pi_agent::AgentLoopStop::Aborted);
    assert!(
        requests.requests().is_empty(),
        "abort during async OperationStarted append must never invoke the provider"
    );
    assert!(session.is_idle());
    assert!(
        session
            .history()
            .find_open_operations(pi_session::MAIN_LANE, None)
            .unwrap()
            .is_empty(),
        "aborted operation must commit OperationFinished cleanly"
    );
}
