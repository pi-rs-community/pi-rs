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
    SessionJournal, SessionLocation, SessionLog, SessionMutation, SessionOptions,
    SessionPersistenceConfig,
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
    let log = SessionLog::deferred(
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
    let log = SessionLog::deferred(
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
    let log = SessionLog::deferred(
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
    let log = SessionLog::deferred(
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
