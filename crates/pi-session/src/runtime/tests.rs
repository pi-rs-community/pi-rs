use crate::OperationIntent;
#[path = "admission_tests.rs"]
mod admission_tests;
#[path = "navigation_tests.rs"]
mod navigation_tests;
#[path = "queue_tests.rs"]
mod queue_tests;
fn generic_system_prompt() -> SystemPrompt {
    SystemPrompt::dynamic(|_: &pi_core::Environment| {
        Ok(pi_runtime::PreparedSystemPrompt::new(
            |_: pi_runtime::PromptContext<'_>| {
                Ok(pi_runtime::PromptOutput::new(
                    "Assist with the user's task.",
                ))
            },
        ))
    })
}

use async_trait::async_trait;
use pi_agent::{AgentLoopStop, AgentOptions};
use pi_core::{
    AgentEvent, ContentBlock, CustomMessage, CustomMessageContent, Message, PluginId,
    ResponseMetadata, StreamEvent, TextContent, Usage, UserMessage,
};
use pi_plugin::{
    AgentPluginContext, AgentSettledEvent, BeforeAgentStartEvent, BeforeAgentStartPatch, Command,
    CommandContext, CommandError, CommandOutcome, CommandSpec, MessageEndEvent, MessageEndPatch,
    Plugin, PluginError, RegisterContext,
};
use pi_runtime::SystemPrompt;
use pi_test_support::TestToolsPlugin;
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

use super::compaction::prepare_compaction;
use super::navigation::{branch_summary_input_messages, tree_preparation};
use super::options::AutoRetrySettings;
use super::shell::SessionShellExecutor;
use super::{AgentSession, PromptOutcome, SessionInput, ShellExecutionOptions};
use crate::{
    ActiveToolsEntry, AgentMessage, CompactionEntry, CompactionSettings, CustomEntry,
    InMemorySessionRepository, LaneRecordEntry, MAIN_LANE, ModelChangeEntry, NewLaneRecord,
    QueueKind, SessionBeforeCompactEvent, SessionBeforeTreeEvent, SessionCompactEvent,
    SessionEntry, SessionError, SessionRepository, SessionShutdownEvent, SessionStore,
    ThinkingLevelEntry, now_ms,
};
use crate::{
    AgentSessionEvent, AgentSessionOptions, EntryOrder, EntryQuery, GenericCompactionPolicy,
    OperationError, OperationOutcome, ProvisionedEntry, SUMMARIZATION_SYSTEM_PROMPT,
    SessionBeforeCompactResult, SessionBeforeTreeResult, SessionEntryType, SessionHeader,
    SessionPluginContext, SessionStartEvent, SessionStartReason,
};
use pi_core::{ImageContent, ModelId, ProviderId, StopReason, ThinkingLevel};
use pi_runtime::PiRuntime;
use pi_shell::{ShellChunk, ShellRequest, ShellResult};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

fn agent_message(message: Message) -> AgentMessage {
    AgentMessage::from_message(message).unwrap()
}

fn message_entry(message: Message) -> SessionEntry {
    SessionEntry::message(agent_message(message))
}

fn text_turn_with_usage(text: &str, total_tokens: u64) -> ScriptedTurn {
    ScriptedTurn::Events(vec![
        StreamEvent::Start {
            metadata: ResponseMetadata::new(
                "scripted".into(),
                "test".into(),
                "scripted",
                now_ms().saturating_add(60_000),
            ),
        },
        StreamEvent::TextStart { content_index: 0 },
        StreamEvent::TextDelta {
            content_index: 0,
            delta: text.to_string(),
        },
        StreamEvent::TextEnd {
            content_index: 0,
            text_signature: None,
        },
        StreamEvent::Done {
            reason: StopReason::Stop,
            usage: Usage {
                input: total_tokens,
                total_tokens,
                ..Usage::default()
            },
        },
    ])
}

struct PersistMessageEndReplacement;

struct FailingAgentSettledPlugin;

struct BlockingAgentSettledPlugin {
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

struct CountingAgentLifecyclePlugin {
    ends: Arc<AtomicUsize>,
    settled: Arc<AtomicUsize>,
}

#[pi_plugin::plugin]
impl Plugin for FailingAgentSettledPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("failing-agent-settled")
    }

    async fn agent_settled(
        &self,
        _context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        Err(PluginError::Hook {
            source_path: None,
            plugin_id: self.id(),
            hook: "agent_settled",
            message: "intentional settled failure".to_string(),
        })
    }
}

#[pi_plugin::plugin]
impl Plugin for BlockingAgentSettledPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("blocking-agent-settled")
    }

    async fn agent_settled(
        &self,
        _context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[pi_plugin::plugin]
impl Plugin for CountingAgentLifecyclePlugin {
    fn id(&self) -> PluginId {
        PluginId::new("counting-agent-lifecycle")
    }

    async fn agent_end(
        &self,
        _context: AgentPluginContext,
        _event: pi_plugin::AgentEndEvent,
    ) -> Result<(), PluginError> {
        self.ends.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn agent_settled(
        &self,
        _context: AgentPluginContext,
        _event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        self.settled.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[pi_plugin::plugin]
impl Plugin for PersistMessageEndReplacement {
    fn id(&self) -> PluginId {
        PluginId::new("persist-message-end-replacement")
    }

    async fn message_end(
        &self,
        _context: AgentPluginContext,
        event: MessageEndEvent,
    ) -> Result<MessageEndPatch, PluginError> {
        let message = match event.message {
            Message::User(mut user) => {
                user.content = vec![ContentBlock::Text(TextContent::new("persisted user"))];
                Message::User(user)
            }
            Message::Assistant(assistant) => {
                let mut assistant = (*assistant).clone();
                assistant.content =
                    vec![ContentBlock::Text(TextContent::new("persisted assistant"))];
                Message::assistant(assistant)
            }
            message => message,
        };
        Ok(MessageEndPatch {
            message: Some(message),
        })
    }
}

struct ToggleableFailBackend {
    inner: Box<dyn crate::SessionJournalBackend>,
    fail_writes: Arc<std::sync::atomic::AtomicBool>,
}

impl crate::SessionJournalBackend for ToggleableFailBackend {
    fn append_mutations(
        &mut self,
        mutations: &[crate::SessionMutation],
    ) -> Result<(), crate::HistoryError> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(crate::HistoryError::Storage(
                "injected write failure".to_string(),
            ));
        }
        self.inner.append_mutations(mutations)
    }

    fn materialize(&mut self, header: &SessionHeader) -> Result<bool, crate::HistoryError> {
        self.inner.materialize(header)
    }

    fn is_materialized(&self) -> bool {
        self.inner.is_materialized()
    }

    fn load(&mut self) -> Result<crate::LoadedSessionJournal, crate::HistoryError> {
        self.inner.load()
    }

    fn storage_key(&self) -> Option<String> {
        self.inner.storage_key()
    }

    fn session_file(&self) -> Option<&std::path::Path> {
        self.inner.session_file()
    }

    fn modified_at_ms(&self) -> Result<Option<f64>, crate::HistoryError> {
        self.inner.modified_at_ms()
    }

    fn fork_staged(
        &self,
        header: &SessionHeader,
        mutations: &[crate::SessionMutation],
    ) -> Result<Option<crate::StagedSessionFork>, crate::HistoryError> {
        self.inner.fork_staged(header, mutations)
    }

    fn allocate_sibling_backend_spec(
        &self,
        new_session_id: &str,
    ) -> Result<Option<crate::SessionBackendSpec>, crate::HistoryError> {
        self.inner.allocate_sibling_backend_spec(new_session_id)
    }

    fn spawn_isolated_backend_spec(
        &self,
        child_session_id: &str,
    ) -> Result<Option<crate::SessionBackendSpec>, crate::HistoryError> {
        self.inner.spawn_isolated_backend_spec(child_session_id)
    }

    fn open_isolated_child(&self, locator: &str) -> Result<SessionStore, crate::HistoryError> {
        self.inner.open_isolated_child(locator)
    }

    fn validate_isolated_child_locator(
        &self,
        locator: &str,
    ) -> Result<String, crate::HistoryError> {
        self.inner.validate_isolated_child_locator(locator)
    }

    fn retire_for_rollback(&mut self) {
        self.inner.retire_for_rollback();
    }
}

fn fail_toggle_backend_spec(
    repo: &InMemorySessionRepository,
    session_id: &str,
    fail_writes: Arc<std::sync::atomic::AtomicBool>,
) -> crate::SessionBackendSpec {
    let base = repo.create_backend_spec(session_id).unwrap();
    let storage_key = base.storage_key().map(str::to_owned);
    let mut spec = crate::SessionBackendSpec::new(move || {
        Ok(ToggleableFailBackend {
            inner: base.build()?,
            fail_writes: Arc::clone(&fail_writes),
        })
    });
    if let Some(key) = storage_key {
        spec = spec.with_storage_key(key);
    }
    spec
}

fn scripted_runtime(turns: impl IntoIterator<Item = ScriptedTurn>) -> PiRuntime {
    PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted(turns))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap()
}

#[tokio::test]
async fn settled_open_restores_the_selected_context() {
    let repo = InMemorySessionRepository::new();
    let runtime = scripted_runtime([]);
    let state = runtime.agent().state();
    let store = repo
        .create_store(SessionHeader::new("settled-session"))
        .unwrap();
    store
        .append_batch([
            SessionEntry::ModelChange(ModelChangeEntry {
                provider: state.provider_id,
                model_id: state.model_id,
            }),
            SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
                thinking_level: state.thinking_level.as_str().to_string(),
            }),
            SessionEntry::ActiveToolsChange(ActiveToolsEntry {
                active_tool_names: state.active_tools,
            }),
            message_entry(Message::User(UserMessage::text("remember me", 1))),
        ])
        .unwrap();
    drop(store);

    let session = AgentSession::open_store(
        runtime,
        repo.open("settled-session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    assert_eq!(session.runtime().agent().state().messages.len(), 1);
    assert_eq!(
        session
            .history()
            .context()
            .unwrap()
            .runtime_messages()
            .len(),
        1
    );
}

#[tokio::test]
async fn initial_model_fallback_is_reported_to_the_frontend() {
    let session = AgentSession::create_ephemeral(
        scripted_runtime([]),
        AgentSessionOptions::default()
            .initial_model_fallback_message(Some("using fallback model".to_string())),
    )
    .await
    .unwrap();

    let mut subscription = session.subscribe();
    let event = subscription.events.recv().await.unwrap();
    assert!(matches!(
        event.event,
        AgentSessionEvent::PluginNotice {
            message,
            level: crate::NoticeLevel::Warning,
        } if message == "using fallback model"
    ));
}

#[tokio::test]
async fn extension_messages_and_entries_update_live_and_resumed_session_state() {
    let repo = InMemorySessionRepository::new();
    let provider_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let custom = CustomMessage {
        custom_type: "fixture-context".to_string(),
        content: CustomMessageContent::Text("remember this".to_string()),
        display: true,
        details: Some(crate::test_raw_json(
            serde_json::json!({"source": "extension"}),
        )),
        timestamp_ms: now_ms(),
    };

    let custom_id = session.append_custom_message(custom.clone()).unwrap();
    session
        .set_session_name(Some("  Core\r\n\n session  ".to_string()))
        .unwrap();
    assert_eq!(session.snapshot().name.as_deref(), Some("Core  session"));
    assert!(
        session
            .runtime()
            .agent()
            .state()
            .messages
            .iter()
            .any(|message| matches!(message, Message::Custom(value) if value.as_ref() == &custom))
    );
    let state_id = session
        .append_custom_entry(
            "fixture-state",
            Some(crate::test_raw_json(serde_json::json!({"count": 1}))),
        )
        .unwrap();
    session
        .set_label(&custom_id, Some("checkpoint".to_string()))
        .unwrap();
    session.prompt("continue").await.unwrap();

    assert!(provider.requests()[0].messages.iter().any(|message| {
        matches!(message, Message::User(user)
            if user.content.iter().any(|block| matches!(block,
                ContentBlock::Text(text) if text.text == "remember this")))
    }));
    let document = session.store().load().unwrap();
    assert_eq!(document.name.as_deref(), Some("Core  session"));
    assert_eq!(
        document.labels.get(&custom_id).map(String::as_str),
        Some("checkpoint")
    );
    assert!(document.entries.iter().any(|record| {
        record.id == state_id
            && matches!(record.entry.as_ref(), SessionEntry::Custom(entry)
                if entry.custom_type == "fixture-state")
    }));

    let queued = Message::custom(CustomMessage {
        custom_type: "fixture-next".to_string(),
        content: CustomMessageContent::Text("next run".to_string()),
        display: false,
        details: None,
        timestamp_ms: now_ms(),
    });
    session.enqueue_message(queued, QueueKind::NextRun).unwrap();
    drop(session);

    let resumed_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Text("resumed".to_string())]);
    let resumed_provider = resumed_plugin.provider();
    let resumed_runtime = PiRuntime::builder()
        .provider(resumed_plugin)
        .build()
        .unwrap();
    let reopened = AgentSession::open_store(
        resumed_runtime,
        repo.open("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(reopened.snapshot().queue.follow_up, vec!["next run"]);
    reopened.prompt("continue again").await.unwrap();
    let requests = resumed_provider.requests();
    assert!(requests[0].messages.iter().any(|message| {
        matches!(message, Message::User(user)
                if user.content.iter().any(|block| matches!(block,
                    ContentBlock::Text(text) if text.text == "remember this")))
    }));
}

#[tokio::test]
async fn session_preserves_an_explicit_agent_message_converter() {
    let plugin = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(plugin)
        .agent_options(AgentOptions {
            convert_to_llm: pi_agent::ConvertToLlm::new(|messages| async move {
                messages
                    .into_iter()
                    .filter(|message| !matches!(message, Message::Custom(_)))
                    .collect()
            }),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let custom = CustomMessage {
        custom_type: "notification".to_string(),
        content: CustomMessageContent::Text("internal notification".to_string()),
        display: false,
        details: None,
        timestamp_ms: 1,
    };
    session.append_custom_message(custom.clone()).unwrap();
    let stored = session.runtime().agent().state().messages[0].clone();
    session.prompt("hello").await.unwrap();

    let requests = provider.requests();
    assert!(matches!(&requests[0].messages[..], [Message::User(user)]
        if matches!(&user.content[..], [ContentBlock::Text(text)] if text.text == "hello")));
    assert_eq!(session.runtime().agent().state().messages[0], stored);
}

#[tokio::test]
async fn new_session_options_preserve_the_parent_session_id() {
    let repo = InMemorySessionRepository::new();
    let session = AgentSession::create_with_spec(
        scripted_runtime([]),
        repo.create_backend_spec("child").unwrap(),
        AgentSessionOptions {
            parent_session_id: Some("parent-id".to_string()),
            ..AgentSessionOptions::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(
        session.store().header().parent_session_id.as_deref(),
        Some("parent-id")
    );
    assert!(!session.history().is_materialized());
    assert!(repo.open("child").is_err());
}

#[tokio::test]
async fn new_session_options_preserve_an_exact_session_id_without_materializing() {
    let repo = InMemorySessionRepository::new();
    let session = AgentSession::create_with_spec(
        scripted_runtime([]),
        repo.create_backend_spec("botmux-session").unwrap(),
        AgentSessionOptions {
            session_id: Some("botmux-session".to_string()),
            ..AgentSessionOptions::default()
        },
    )
    .await
    .unwrap();

    assert_eq!(session.store().header().id, "botmux-session");
    session
        .set_name(Some("BotMux task".to_string()))
        .await
        .unwrap();
    assert_eq!(session.store().name().as_deref(), Some("BotMux task"));
    assert!(!session.history().is_materialized());
    assert!(repo.open("botmux-session").is_err());
}

#[tokio::test]
async fn summarized_tree_navigation_uses_a_standalone_provider_completion() {
    let plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("root answer".to_string()),
        ScriptedTurn::Text("branch answer".to_string()),
        ScriptedTurn::Text("## Goal\nPreserve the branch".to_string()),
    ]);
    let provider = plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    session.prompt("root").await.unwrap();
    let target = session.store().leaf_id().unwrap();
    session.prompt("branch work").await.unwrap();

    let summary_id = session
        .summarize_branch_and_checkout(
            &target,
            Some("Focus on decisions".to_string()),
            false,
            Some("abandoned work".to_string()),
        )
        .await
        .unwrap();
    let requests = provider.requests();
    assert_eq!(requests[2].max_output_tokens, None);
    assert!(requests[2].tools.is_empty());
    assert!(matches!(&requests[2].messages[..], [Message::User(user)]
        if matches!(&user.content[..], [ContentBlock::Text(text)]
            if text.text.starts_with("<conversation>\n[User]: branch work\n\n[Assistant]: branch answer\n</conversation>\n\n")
                && text.text.ends_with("Additional focus: Focus on decisions"))));
    let document = session.store().load().unwrap();
    assert_eq!(
        document.labels.get(&summary_id).map(String::as_str),
        Some("abandoned work")
    );
    assert!(document.entries.iter().any(|record| {
        record.id == summary_id
            && matches!(record.entry.as_ref(), SessionEntry::BranchSummary(summary)
                if summary.summary.starts_with(
                    "The user explored a different conversation branch"
                ) && summary.summary.contains("Preserve the branch"))
    }));
}

#[tokio::test]
async fn truncated_branch_summary_is_rejected_without_changing_the_branch() {
    let ScriptedTurn::Events(mut events) = text_turn_with_usage("unfinished checkpoint", 1) else {
        unreachable!("fixture yields events");
    };
    for event in &mut events {
        if let pi_core::StreamEvent::Done { reason, .. } = event {
            *reason = StopReason::Length;
        }
    }
    let session = AgentSession::create_ephemeral(
        scripted_runtime([
            ScriptedTurn::Text("root answer".to_string()),
            ScriptedTurn::Text("branch answer".to_string()),
            ScriptedTurn::Events(events),
        ]),
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("root").await.unwrap();
    let target = session.store().leaf_id().unwrap();
    session.prompt("branch work").await.unwrap();
    let previous_leaf = session.store().leaf_id();
    let error = session
        .summarize_branch_and_checkout(&target, None, false, None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains(
        "Branch summarization failed: generation hit the token cap and the summary is incomplete"
    ));
    assert_eq!(session.store().leaf_id(), previous_leaf);
    assert!(
        !session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| matches!(record.entry.as_ref(), SessionEntry::BranchSummary(_)))
    );
    session.shutdown().await;
}

struct ExpandingCommandPlugin;

struct BeforeStartInjectionPlugin;

#[test]
fn tree_preparation_collects_only_the_abandoned_branch_in_chronological_order() {
    let repo = InMemorySessionRepository::new();
    let store = repo.create_store(SessionHeader::new("session")).unwrap();
    let root = store
        .append_message(Message::User(UserMessage::text("root", 1)))
        .unwrap();
    let common = store
        .append_message(Message::User(UserMessage::text("common", 2)))
        .unwrap();
    let abandoned = [
        store
            .append_message(Message::User(UserMessage::text("abandoned one", 3)))
            .unwrap(),
        store
            .append_message(Message::User(UserMessage::text("abandoned two", 4)))
            .unwrap(),
    ];
    store.create_lane("target", Some(&common)).unwrap();
    let target = store
        .append_to_lane(
            message_entry(Message::User(UserMessage::text("target", 5))),
            "target",
        )
        .unwrap();

    let preparation = tree_preparation(&store.load().unwrap(), Some(&target), true).unwrap();
    assert_eq!(
        preparation.common_ancestor_id.as_deref(),
        Some(common.as_str())
    );
    assert_eq!(
        preparation
            .entries_to_summarize
            .iter()
            .map(|entry| entry.id.as_str())
            .collect::<Vec<_>>(),
        abandoned.iter().map(String::as_str).collect::<Vec<_>>()
    );
    assert!(
        !preparation
            .entries_to_summarize
            .iter()
            .any(|entry| entry.id == root)
    );
    assert!(preparation.user_wants_summary);

    let empty_log = repo.create_store(SessionHeader::new("empty")).unwrap();
    empty_log.create_lane("target", None).unwrap();
    let only_target = empty_log
        .append_to_lane(
            message_entry(Message::User(UserMessage::text("target", 1))),
            "target",
        )
        .unwrap();
    let empty = tree_preparation(&empty_log.load().unwrap(), Some(&only_target), true).unwrap();
    assert!(empty.entries_to_summarize.is_empty());
    assert!(empty.common_ancestor_id.is_none());
}

#[test]
fn branch_summary_reserve_keeps_newest_messages_within_model_budget() {
    let selected = branch_summary_input_messages(
        vec![
            agent_message(Message::User(UserMessage::text("old ".repeat(200), 1))),
            agent_message(Message::User(UserMessage::text("new", 2))),
        ],
        100,
        90,
    );

    assert_eq!(selected.len(), 1);
    assert!(matches!(
        selected[0].as_standard(),
        Some(Message::User(user))
            if matches!(&user.content[0], ContentBlock::Text(text) if text.text == "new")
    ));
}

#[pi_plugin::plugin]
impl Plugin for BeforeStartInjectionPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("before-start-injection")
    }

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        Ok(BeforeAgentStartPatch {
            prompt_state: None,
            prompt_contributions: Vec::new(),
            system_prompt: Some(format!("{}|injected", event.system_prompt)),
            messages: vec![Message::custom(CustomMessage {
                custom_type: "fixture-context".to_string(),
                content: CustomMessageContent::Text("injected context".to_string()),
                display: false,
                details: Some(crate::test_raw_json(
                    serde_json::json!({"source": "fixture"}),
                )),
                timestamp_ms: 1,
            })],
        })
    }
}

#[pi_plugin::plugin]
impl Plugin for ExpandingCommandPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("expanding-command")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_command(Arc::new(ExpandingCommand))
    }
}

#[tokio::test]
async fn before_agent_start_custom_messages_follow_the_user_and_persist_as_custom_entries() {
    let repo = InMemorySessionRepository::new();
    let scripted = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = scripted.provider();
    let runtime = PiRuntime::builder()
        .plugin(BeforeStartInjectionPlugin)
        .provider(scripted)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("before-start").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    session.prompt("hello").await.unwrap();

    let requests = provider.requests();
    assert!(requests[0].system_prompt.ends_with("|injected"));
    assert!(matches!(
        &requests[0].messages[..2],
        [Message::User(user), Message::User(injected)]
            if matches!(&user.content[0], ContentBlock::Text(text) if text.text == "hello")
                && matches!(&injected.content[0], ContentBlock::Text(text) if text.text == "injected context")
    ));

    let document = repo.read_document("before-start").unwrap();
    let branch = document.branch().unwrap();
    let conversation = branch
        .into_iter()
        .filter(|record| {
            matches!(
                record.entry.as_ref(),
                SessionEntry::Message(_) | SessionEntry::CustomMessage(_)
            )
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        conversation[0].entry.as_ref(),
        SessionEntry::Message(message) if message.message.role() == "user"
    ));
    assert!(matches!(
        conversation[1].entry.as_ref(),
        SessionEntry::CustomMessage(message)
            if message.custom_type == "fixture-context"
                && message.details.as_ref().is_some_and(|details| {
                    serde_json::from_str::<serde_json::Value>(details.get()).unwrap()
                        == serde_json::json!({"source": "fixture"})
                })
    ));
    assert!(matches!(
        &session.runtime().agent().state().messages[1],
        Message::Custom(message) if message.custom_type == "fixture-context"
    ));
}

#[tokio::test]
async fn session_input_images_reach_the_provider_and_persist() {
    let repo = InMemorySessionRepository::new();
    let scripted = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".to_string())]);
    let provider = scripted.provider();
    let runtime = PiRuntime::builder()
        .provider(scripted)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("multimodal").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let image = ImageContent {
        data: "aW1hZ2U=".to_string(),
        mime_type: "image/png".to_string(),
    };

    session
        .prompt(SessionInput::new("inspect").with_images([image.clone()]))
        .await
        .unwrap();

    assert!(matches!(
        &provider.requests()[0].messages[0],
        Message::User(user)
            if matches!(&user.content[..], [ContentBlock::Text(text), ContentBlock::Image(actual)]
                if text.text == "inspect" && actual == &image)
    ));
    let document = repo.read_document("multimodal").unwrap();
    assert!(matches!(
        document.messages()[0].as_standard(),
        Some(Message::User(user))
            if matches!(&user.content[..], [ContentBlock::Text(text), ContentBlock::Image(actual)]
                if text.text == "inspect" && actual == &image)
    ));
}

#[tokio::test]
async fn message_end_replacements_are_the_messages_persisted_and_restored() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(PersistMessageEndReplacement)
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "provider assistant".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    session.prompt("submitted user").await.unwrap();
    drop(session);

    let document = repo.read_document("session").unwrap();
    let messages = document.context().unwrap().runtime_messages();
    assert!(matches!(&messages[0], Message::User(user)
        if matches!(&user.content[0], ContentBlock::Text(text)
            if text.text == "persisted user")));
    assert!(matches!(&messages[1], Message::Assistant(assistant)
        if matches!(&assistant.content[0], ContentBlock::Text(text)
            if text.text == "persisted assistant")));

    let reopened = AgentSession::open_store(
        scripted_runtime([]),
        repo.open("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.runtime().agent().state().messages.as_ref(),
        &messages
    );
}

#[tokio::test]
async fn agent_settled_hooks_finish_before_the_product_event_and_isolate_failures() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let runtime = PiRuntime::builder()
        .plugin(FailingAgentSettledPlugin)
        .plugin(BlockingAgentSettledPlugin {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        })
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let mut subscription = session.subscribe();

    let submit = {
        let session = session.clone();
        tokio::spawn(async move { session.prompt("hello").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    while let Ok(event) = subscription.events.try_recv() {
        assert!(!matches!(
            event.event,
            AgentSessionEvent::AgentSettled { .. }
        ));
    }

    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(1), submit)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut saw_settled = false;
    while let Ok(event) = subscription.events.try_recv() {
        saw_settled |= matches!(event.event, AgentSessionEvent::AgentSettled { .. });
    }
    assert!(saw_settled);
    assert!(
        session
            .runtime()
            .plugin_diagnostics()
            .iter()
            .any(|diagnostic| {
                diagnostic.plugin_id == PluginId::new("failing-agent-settled")
                    && diagnostic.hook.as_str() == "agent_settled"
                    && diagnostic.message.contains("intentional settled failure")
            })
    );
}

struct ExpandingCommand;

struct ExplicitCommandPlugin(Arc<AtomicUsize>);
struct ExplicitCommand(Arc<AtomicUsize>);

#[pi_plugin::plugin]
impl Plugin for ExplicitCommandPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("explicit-command")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        context.register_command(Arc::new(ExplicitCommand(Arc::clone(&self.0))))
    }
}

#[async_trait]
impl Command for ExplicitCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: "ui-action".into(),
            description: "Execute a plugin action".into(),
            argument_hint: None,
        }
    }

    async fn execute(
        &self,
        _context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(if arguments == "transform" {
            CommandOutcome::TransformInput("/ui-action literal model input".into())
        } else {
            CommandOutcome::Handled
        })
    }
}

fn explicit_command_runtime(calls: Arc<AtomicUsize>, turn: ScriptedTurn) -> PiRuntime {
    PiRuntime::builder()
        .plugin(ExplicitCommandPlugin(calls))
        .provider(ScriptedProviderPlugin::scripted([turn]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap()
}

#[tokio::test]
async fn explicit_commands_run_immediately_during_active_turn_without_queuing_or_prompting() {
    let calls = Arc::new(AtomicUsize::new(0));
    let session = AgentSession::create_ephemeral(
        explicit_command_runtime(Arc::clone(&calls), ScriptedTurn::WaitForAbort),
        Default::default(),
    )
    .await
    .unwrap();
    let running = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("parent working").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        session.invoke_command("ui-action", "stop child"),
    )
    .await
    .expect("a control must not wait for the parent turn")
    .unwrap();
    assert!(matches!(outcome, PromptOutcome::Handled));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(session.snapshot().queue.steering.is_empty());
    assert!(
        session
            .invoke_command("missing", "never prompt this")
            .await
            .is_err()
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(session.snapshot().agent.messages.len(), 1);

    let outcome = session
        .invoke_command("ui-action", "transform")
        .await
        .unwrap();
    assert!(matches!(outcome, PromptOutcome::Queued { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(session.snapshot().queue.steering, ["/ui-action transform"]);
    session.abort();
    running.await.unwrap().unwrap();
    session.shutdown().await;
    assert!(matches!(
        session.invoke_command("ui-action", "stop child").await,
        Err(SessionError::Closed)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn explicit_command_transform_runs_once_and_unknown_idle_command_is_not_model_input() {
    let repo = InMemorySessionRepository::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let session = AgentSession::create_with_spec(
        explicit_command_runtime(Arc::clone(&calls), ScriptedTurn::Text("done".into())),
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(
        session
            .invoke_command("missing", "never prompt this")
            .await
            .is_err()
    );
    assert!(session.snapshot().agent.messages.is_empty());
    assert!(!session.history().is_materialized());
    assert!(repo.open("session").is_err());
    session
        .invoke_command("ui-action", "transform")
        .await
        .unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("session").is_ok());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let document = session.store().load().unwrap();
    let user = document
        .messages()
        .into_iter()
        .find(|message| message.role() == "user")
        .unwrap();
    assert_eq!(user.display_text(), Some("/ui-action transform"));
    assert!(matches!(user.as_standard(), Some(Message::User(message))
        if matches!(&message.content[0], ContentBlock::Text(text) if text.text == "/ui-action literal model input")));
    session.shutdown().await;
}

#[async_trait]
impl Command for ExpandingCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: "review".to_string(),
            description: "Expand a review request".to_string(),
            argument_hint: Some("[focus]".to_string()),
        }
    }

    async fn execute(
        &self,
        _context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        Ok(CommandOutcome::TransformInput(format!(
            "Run the private review prompt for {}",
            arguments.trim()
        )))
    }
}

#[tokio::test]
async fn transformed_command_persists_model_text_and_original_display_text() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(ExpandingCommandPlugin)
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    session.prompt("/review accessibility").await.unwrap();

    let document = repo.read_document("session").unwrap();
    let user = document
        .messages()
        .into_iter()
        .find(|message| message.role() == "user")
        .unwrap();
    assert!(matches!(
        user.as_standard(),
        Some(Message::User(message))
            if matches!(&message.content[0], ContentBlock::Text(text)
                if text.text == "Run the private review prompt for accessibility")
    ));
    assert_eq!(user.display_text(), Some("/review accessibility"));
}

#[tokio::test]
async fn transformed_command_publishes_the_original_text_to_product_frontends() {
    let runtime = PiRuntime::builder()
        .plugin(ExpandingCommandPlugin)
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let mut subscription = session.subscribe();

    session.prompt("/review accessibility").await.unwrap();

    let displayed = std::iter::from_fn(|| subscription.events.try_recv().ok()).find_map(|event| {
        match event.event {
            crate::AgentSessionEvent::Agent(event) => match *event {
                AgentEvent::MessageStart {
                    message: Message::User(user),
                } => Some(
                    user.content
                        .iter()
                        .filter_map(|block| match block {
                            ContentBlock::Text(text) => Some(text.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                _ => None,
            },
            _ => None,
        }
    });
    assert_eq!(displayed.as_deref(), Some("/review accessibility"));
}

#[tokio::test]
async fn queued_command_restores_the_original_text_after_process_recovery() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(ExpandingCommandPlugin)
        .provider(ScriptedProviderPlugin::scripted([
            ScriptedTurn::WaitForAbort,
        ]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("queued-command").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let running = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("first").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    session.steer("/review accessibility").await.unwrap();
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["/review accessibility".to_string()]
    );
    session.abort();
    running.await.unwrap().unwrap();
    session.shutdown().await;
    drop(session);

    let reopened = AgentSession::open_store(
        scripted_runtime([]),
        repo.open("queued-command").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.snapshot().queue.follow_up,
        vec!["/review accessibility".to_string()]
    );
}

#[tokio::test]
async fn new_session_is_saved_only_after_the_first_conversation_message() {
    let repo = InMemorySessionRepository::new();
    let session = AgentSession::create_with_spec(
        scripted_runtime([ScriptedTurn::Text("first answer".to_string())]),
        repo.create_backend_spec("session").unwrap(),
        AgentSessionOptions::default().shell_executor(Arc::new(FixtureShellExecutor)),
    )
    .await
    .unwrap();

    assert!(!session.history().is_materialized());
    assert!(repo.open("session").is_err());
    session
        .execute_shell("printf shell-only", ShellExecutionOptions::default())
        .await
        .unwrap();
    assert!(!session.history().is_materialized());
    assert!(repo.open("session").is_err());
    assert_eq!(
        session.snapshot().agent.messages.as_ref(),
        &session.history().context().unwrap().runtime_messages()
    );
    assert!(!session.snapshot().agent.messages.is_empty());

    // Materializes on the first user message (matching Legacy Pi PR #10000) so the prompt
    // survives in persistence even if the first turn never finishes.
    session
        .activity
        .message_ended(&Message::User(UserMessage::text("user first", 1)), None)
        .unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("session").is_ok());

    session.prompt("hello").await.unwrap();

    assert!(session.history().is_materialized());
    assert!(repo.open("session").is_ok());
    let document = repo.read_document("session").unwrap();
    assert!(document.messages().iter().any(|message| {
        matches!(
            message.as_standard(),
            Some(Message::User(user))
                if matches!(
                    &user.content[0],
                    ContentBlock::Text(text) if text.text == "hello"
                )
        )
    }));
    assert!(
        document
            .messages()
            .iter()
            .any(|message| { matches!(message.as_standard(), Some(Message::Assistant(_))) })
    );
}

#[tokio::test]
async fn generic_session_requires_an_explicit_shell_executor() {
    let repo = InMemorySessionRepository::new();
    let session = AgentSession::create_with_spec(
        scripted_runtime([]),
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let before = session.store().load().unwrap().entries.len();
    let error = session
        .execute_shell("ignored", ShellExecutionOptions::default())
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("shell execution is not configured")
    );
    assert_eq!(session.store().load().unwrap().entries.len(), before);
    assert!(session.snapshot().bash.is_none());
    assert!(!session.history().is_materialized());
    assert!(repo.open("session").is_err());
}

struct FixtureShellExecutor;

#[async_trait::async_trait]
impl SessionShellExecutor for FixtureShellExecutor {
    async fn execute(&self, request: ShellRequest) -> Result<ShellResult, pi_shell::ShellError> {
        if let Some(on_chunk) = request.on_chunk {
            on_chunk(ShellChunk {
                stream: pi_shell::ShellStream::Stdout,
                text: "shell-only".to_string(),
            });
        }
        Ok(ShellResult {
            output: "shell-only".to_string(),
            exit_code: Some(0),
            cancelled: false,
            timed_out: false,
            shell_exit_after: None,
            truncated: false,
            truncation: None,
            full_output_path: None,
        })
    }
}

struct LifecyclePlugin {
    value: usize,
    contexts: Arc<Mutex<Vec<SessionPluginContext>>>,
    events: Arc<Mutex<Vec<String>>>,
    cancel_tree: bool,
    replace_compaction: bool,
}

impl LifecyclePlugin {
    fn record(&self, event: impl Into<String>) {
        self.events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(event.into());
    }

    fn record_context(&self, context: &SessionPluginContext) {
        self.contexts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(context.clone());
    }
}

#[pi_plugin::plugin]
impl Plugin for LifecyclePlugin {
    fn id(&self) -> PluginId {
        PluginId::new("lifecycle")
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        self.record_context(context);
        self.record(format!("start:{}:{:?}", self.value, event.reason));
        Ok(())
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        self.record_context(context);
        self.record(format!("shutdown:{}:{:?}", self.value, event.reason));
        Ok(())
    }

    async fn session_before_tree(
        &self,
        context: &SessionPluginContext,
        _event: &SessionBeforeTreeEvent,
    ) -> Result<Option<SessionBeforeTreeResult>, PluginError> {
        self.record_context(context);
        self.record(format!("before_tree:{}", self.value));
        Ok(self.cancel_tree.then_some(SessionBeforeTreeResult {
            cancel: true,
            ..SessionBeforeTreeResult::default()
        }))
    }

    async fn session_before_compact(
        &self,
        context: &SessionPluginContext,
        event: &SessionBeforeCompactEvent,
    ) -> Result<Option<SessionBeforeCompactResult>, PluginError> {
        self.record_context(context);
        self.record(format!("before_compact:{}", self.value));
        if !self.replace_compaction {
            return Ok(None);
        }
        let compaction = CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "extension summary".to_string(),
            retained_tail: event.preparation.retained_tail.clone(),
            tokens_before: event.preparation.tokens_before,
            details: None,
            usage: None,
        };
        Ok(Some(SessionBeforeCompactResult {
            cancel: false,
            compaction: Some(compaction),
        }))
    }

    async fn session_compact(
        &self,
        context: &SessionPluginContext,
        event: &SessionCompactEvent,
    ) -> Result<(), PluginError> {
        self.record_context(context);
        self.record(format!(
            "compact:{}:{}:{}",
            self.value, event.compaction_entry.summary, event.from_extension
        ));
        Ok(())
    }
}

#[tokio::test]
async fn isolated_seed_is_deferred_and_does_not_bill_ancestor_responses() {
    let repo = InMemorySessionRepository::new();
    let runtime = |tokens| {
        PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([text_turn_with_usage(
                "answer", tokens,
            )]))
            .agent_options(AgentOptions {
                provider_id: "scripted".into(),
                model_id: "test".into(),
                ..Default::default()
            })
            .build()
            .unwrap()
    };
    let parent = AgentSession::create_with_spec(
        runtime(100),
        repo.create_backend_spec("parent").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    parent.prompt("parent request").await.unwrap();
    let small = AgentSession::prepare_create_with_persistence(
        runtime(7),
        crate::SessionPersistenceConfig::Backend(repo.create_backend_spec("too-small").unwrap()),
        AgentSessionOptions {
            context_window: Some(1),
            ..Default::default()
        },
    )
    .unwrap();
    let error = small
        .session()
        .initialize_isolated_context(parent.isolated_context_seed(None).unwrap())
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("compact the parent or use fresh")
    );
    assert!(!small.session().history().is_materialized());
    assert!(repo.open("too-small").is_err());
    assert!(
        small
            .session()
            .store()
            .append_session_record(SessionEntry::Custom(CustomEntry {
                custom_type: crate::history::ISOLATED_CONTEXT_TYPE.into(),
                data: Some(crate::test_raw_json(
                    serde_json::json!({"messages": "corrupt"}),
                )),
            }))
            .is_err()
    );
    assert!(
        small
            .session()
            .store()
            .load()
            .unwrap()
            .context()
            .unwrap()
            .messages
            .is_empty()
    );
    let prepared = AgentSession::prepare_create_with_persistence(
        runtime(7),
        crate::SessionPersistenceConfig::Backend(repo.create_backend_spec("child").unwrap()),
        AgentSessionOptions::default(),
    )
    .unwrap();
    let child = prepared.session();
    child
        .initialize_isolated_context(parent.isolated_context_seed(None).unwrap())
        .unwrap();
    assert!(!child.history().is_materialized());
    assert!(repo.open("child").is_err());
    assert_eq!(
        crate::aggregate_document_usage(&child.store().load().unwrap()).total_tokens,
        0
    );
    assert_eq!(child.runtime().agent().state().messages.len(), 2);
    assert_eq!(child.snapshot().agent.messages.len(), 2);
    let document = child.store().load().unwrap();
    let context = document.context().unwrap();
    let inherited_estimate =
        crate::estimate_session_context_tokens(&document.entries, &context.messages).unwrap();
    assert_eq!(inherited_estimate.usage_tokens, 0);
    assert!(
        crate::current_session_context_tokens(&document.entries, &context.messages)
            .unwrap()
            .is_none()
    );
    assert!(
        prepare_compaction(
            &document.entries,
            CompactionSettings::default(),
            &Default::default(),
            &GenericCompactionPolicy,
        )
        .unwrap()
        .is_none()
    );
    let child = prepared
        .activate(SessionStartEvent {
            reason: SessionStartReason::Startup,
            previous_session_file: None,
        })
        .await;
    let pi_session::PromptOutcome::Agent(outcome) = child.prompt("child request").await.unwrap()
    else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.new_messages.len(), 2);
    assert!(child.history().is_materialized());
    assert!(repo.open("child").is_ok());
    let document = repo.read_document("child").unwrap();
    let context = document.context().unwrap();
    let preparation = prepare_compaction(
        &document.entries,
        CompactionSettings {
            keep_recent_tokens: 1,
            ..Default::default()
        },
        &Default::default(),
        &GenericCompactionPolicy,
    )
    .unwrap()
    .unwrap();
    let compacted_messages = preparation
        .messages_to_summarize
        .iter()
        .chain(&preparation.turn_prefix_messages)
        .chain(&preparation.retained_tail)
        .collect::<Vec<_>>();
    assert_eq!(
        compacted_messages,
        context.messages.iter().collect::<Vec<_>>()
    );
    assert_eq!(document.context().unwrap().messages.len(), 4);
    assert_eq!(crate::aggregate_document_usage(&document).total_tokens, 7);
    assert_eq!(
        crate::aggregate_document_usage(&parent.store().load().unwrap()).total_tokens,
        100
    );
    child.shutdown().await;
    parent.shutdown().await;
}

#[tokio::test]
async fn create_records_only_v4_configuration_and_messages() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    let pi_session::PromptOutcome::Agent(outcome) = session.prompt("hello").await.unwrap() else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.new_messages.len(), 2);
    let document = session.store().load().unwrap();
    assert_eq!(document.header.version, 4);
    assert_eq!(document.messages().len(), 2);
    assert_eq!(document.context().unwrap().thinking_level, "high");

    let values = repo
        .open("session")
        .unwrap()
        .encode_jsonl()
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(values[0]["version"], 4);
    assert_eq!(values[1]["type"], "model_change");
    assert_eq!(values[2]["type"], "thinking_level_change");
    assert_eq!(
        values[0]["metadata"]["pi-rs.initialToolSelection"],
        serde_json::json!({"schemaVersion": 1, "activeToolNames": []})
    );
    assert!(
        values
            .iter()
            .all(|value| value["type"] != "active_tools_change")
    );
}

#[tokio::test]
async fn prompt_emits_typed_product_run_and_provider_request_spans() {
    let sink = Arc::new(pi_telemetry::InMemoryTelemetrySink::default());
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            telemetry: pi_telemetry::TelemetryContext::new(sink.clone()),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();

    session.prompt("trace me").await.unwrap();

    let records = sink.records();
    assert_eq!(records.len(), 4);
    assert!(matches!(
        &records[0],
        pi_telemetry::TelemetryRecord::Start { name, attributes, .. }
            if name == "pi.harness.run"
                && attributes["pi.operation.kind"] == "run"
                && attributes["pi.operation.recovery"] == false
    ));
    assert!(matches!(
        &records[1],
        pi_telemetry::TelemetryRecord::Start { name, .. } if name == "pi.ai.request"
    ));
    assert!(matches!(
        &records[2],
        pi_telemetry::TelemetryRecord::End { name, .. } if name == "pi.ai.request"
    ));
    assert!(matches!(
        &records[3],
        pi_telemetry::TelemetryRecord::End { name, attributes, status, .. }
            if name == "pi.harness.run"
                && attributes["pi.operation.outcome"] == "completed"
                && *status == pi_telemetry::SpanStatus::Ok
    ));
}

#[tokio::test]
async fn durable_queue_revisions_survive_abort_and_process_recovery() {
    let repo = InMemorySessionRepository::new();
    let session = AgentSession::create_with_spec(
        scripted_runtime([ScriptedTurn::WaitForAbort]),
        repo.create_backend_spec("queued-session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();
    let running = {
        let session = Arc::clone(&session);
        tokio::spawn(async move { session.prompt("first").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), async {
        while !session.snapshot().agent.is_running {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let queued_image = ImageContent {
        data: "cXVldWVk".to_string(),
        mime_type: "image/webp".to_string(),
    };
    let queued = session
        .steer(SessionInput::new("keep this draft").with_images([queued_image.clone()]))
        .await
        .unwrap();
    assert!(matches!(
        queued,
        PromptOutcome::Queued {
            kind: QueueKind::Steer,
            ..
        }
    ));
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["keep this draft".to_string()]
    );
    let document = session.store().load().unwrap();
    let queued_message = document.records.iter().find_map(|record| {
        let LaneRecordEntry::QueueEnqueued { target, .. } = record.record.as_ref() else {
            return None;
        };
        let SessionEntry::Message(message) = target.entry.as_ref() else {
            return None;
        };
        message.message.as_standard()
    });
    assert!(matches!(
        queued_message,
        Some(Message::User(user))
            if matches!(&user.content[..], [ContentBlock::Text(text), ContentBlock::Image(actual)]
                if text.text == "keep this draft" && actual == &queued_image)
    ));
    session.abort();
    let outcome = running.await.unwrap().unwrap();
    assert!(matches!(outcome, PromptOutcome::Agent(_)));
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["keep this draft".to_string()]
    );

    let mut revisions = Vec::new();
    let mut saw_queue = false;
    let mut saw_settled = false;
    while let Ok(event) = subscription.events.try_recv() {
        if event.revision <= subscription.snapshot.revision {
            continue;
        }
        revisions.push(event.revision);
        saw_queue |= matches!(event.event, crate::AgentSessionEvent::QueueUpdate { .. });
        saw_settled |= matches!(event.event, crate::AgentSessionEvent::AgentSettled { .. });
    }
    assert!(revisions.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(saw_queue && saw_settled);
    session.shutdown().await;
    drop(session);

    let reopened = AgentSession::open_store(
        scripted_runtime([]),
        repo.open("queued-session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        reopened.snapshot().queue.follow_up,
        vec!["keep this draft".to_string()]
    );
    let restored = reopened.clear_queue().unwrap();
    assert_eq!(restored.follow_up, vec!["keep this draft".to_string()]);
    assert!(reopened.snapshot().queue.follow_up.is_empty());
    let document = reopened.store().load().unwrap();
    crate::validate_record_log(&crate::RecordLogSlice {
        lane: MAIN_LANE.to_string(),
        open_operations: reopened
            .store()
            .find_open_operations(MAIN_LANE, None)
            .unwrap(),
        records: document.records,
        entries: document.entries,
    })
    .unwrap();
}

#[tokio::test]
async fn clearing_multiple_queue_items_is_durable_and_failed_clears_publish_no_update() {
    for fail in [false, true] {
        let repo = InMemorySessionRepository::new();
        let fail_writes = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let session = AgentSession::create_with_spec(
            scripted_runtime([ScriptedTurn::Text("saved".into())]),
            fail_toggle_backend_spec(&repo, "queue", Arc::clone(&fail_writes)),
            Default::default(),
        )
        .await
        .unwrap();
        session.prompt("start").await.unwrap();
        for index in 0..4 {
            session
                .enqueue_message(
                    Message::User(UserMessage::text(format!("queued-{index}"), index)),
                    QueueKind::NextRun,
                )
                .unwrap();
        }
        let before = session.snapshot().queue.clone();
        let before_clear = session.store().encode_jsonl().unwrap().into_bytes();
        let mut updates = session.subscribe();
        if fail {
            fail_writes.store(true, Ordering::Release);
        }
        let result = session.clear_queue();
        let queue_updates = std::iter::from_fn(|| updates.events.try_recv().ok())
            .filter(|update| matches!(update.event, crate::AgentSessionEvent::QueueUpdate { .. }))
            .count();
        if fail {
            assert!(result.is_err());
            assert_eq!(session.snapshot().queue.follow_up, before.follow_up);
            assert_eq!(queue_updates, 0);
        } else {
            assert_eq!(result.unwrap().follow_up, before.follow_up);
            assert!(session.snapshot().queue.follow_up.is_empty());
            assert_eq!(queue_updates, 1);
            let cancellations = session
                .store()
                .load()
                .unwrap()
                .records
                .into_iter()
                .filter(|record| {
                    matches!(
                        record.record.as_ref(),
                        LaneRecordEntry::QueueCancelled { .. }
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(cancellations.len(), 4);
            assert!(
                cancellations
                    .windows(2)
                    .all(|pair| pair[0].seq + 1 == pair[1].seq)
            );
            // One write is not a filesystem transaction. Recovery must accept
            // only the complete records preceding a torn batch suffix.
            let committed = session.store().encode_jsonl().unwrap().into_bytes();
            let mut prefix = before_clear;
            prefix.extend(
                committed[prefix.len()..]
                    .split_inclusive(|byte| *byte == b'\n')
                    .take(2)
                    .flatten(),
            );
            prefix.extend_from_slice(b"{\"kind\":\"record\",\"seq\":");
            let decoded = crate::decode_jsonl_bytes(Arc::from(prefix)).unwrap();
            assert!(matches!(
                decoded.tail_repair,
                crate::JsonlTailRepair::TruncateTo(_)
            ));
            let partial_store = SessionStore::from_decoded(decoded, 0.0, None).unwrap();
            let partial =
                AgentSession::open_store(scripted_runtime([]), partial_store, Default::default())
                    .await
                    .unwrap();
            assert_eq!(partial.snapshot().queue.follow_up, before.follow_up[2..]);
            assert_eq!(
                partial.clear_queue().unwrap().follow_up,
                before.follow_up[2..]
            );
            partial.shutdown().await;
        }
        let restored = AgentSession::open_store(
            scripted_runtime([]),
            repo.open("queue").unwrap(),
            Default::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            restored.snapshot().queue.follow_up.len(),
            if fail { 4 } else { 0 }
        );
        restored.shutdown().await;
        session.shutdown().await;
    }
}

#[tokio::test]
async fn open_reconciles_interrupted_run_from_reducer_without_replaying_side_effects() {
    let repo = InMemorySessionRepository::new();
    let store = repo
        .create_store(SessionHeader::new("interrupted-session"))
        .unwrap();
    let user = agent_message(Message::User(UserMessage::text("recover me", 1)));
    let initial = ProvisionedEntry {
        id: "initial-user".to_string(),
        entry: Arc::new(SessionEntry::message(user.clone())),
    };
    store
        .append_record(NewLaneRecord {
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
        .unwrap();
    store
        .append_record(NewLaneRecord {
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
        .unwrap();
    drop(store);

    let reopened = AgentSession::open_store(
        scripted_runtime([]),
        repo.open("interrupted-session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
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

    let reopened_again = AgentSession::open_store(
        scripted_runtime([]),
        repo.open("interrupted-session").unwrap(),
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
                } if run_id == "interrupted-run" && code == "interrupted"
            ))
            .count(),
        1
    );
}

#[tokio::test]
async fn open_and_checkout_restore_the_selected_v4_branch() {
    let repo = InMemorySessionRepository::new();
    let runtime = PiRuntime::builder()
        .plugin(TestToolsPlugin::new())
        .provider(ScriptedProviderPlugin::scripted([
            ScriptedTurn::Text("first answer".to_string()),
            ScriptedTurn::Text("abandoned answer".to_string()),
        ]))
        .agent_options(AgentOptions {
            active_tools: vec!["echo".to_string()],
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("session").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    session.prompt("first").await.unwrap();
    let first_assistant = session
        .store()
        .find_entries(&EntryQuery {
            entry_type: Some(SessionEntryType::Message),
            order: EntryOrder::OldestFirst,
            ..EntryQuery::default()
        })
        .unwrap()
        .into_iter()
        .find(|record| {
            matches!(
                record.entry.as_ref(),
                SessionEntry::Message(message)
                    if matches!(message.message.as_standard(), Some(Message::Assistant(_)))
            )
        })
        .unwrap()
        .id
        .clone();
    session.prompt("abandoned").await.unwrap();
    let context = session.checkout(Some(&first_assistant)).await.unwrap();
    assert_eq!(context.messages.len(), 3);
    assert_eq!(
        pi_core::SystemMessage::current_tools(
            context
                .messages
                .iter()
                .filter_map(AgentMessage::as_standard)
        )[0]
        .name,
        "echo"
    );

    drop(session);
    let runtime = PiRuntime::builder()
        .plugin(TestToolsPlugin::new())
        .provider(ScriptedProviderPlugin::scripted([]))
        .agent_options(AgentOptions {
            active_tools: vec!["echo".to_string()],
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let reopened =
        AgentSession::open_store(runtime, repo.open("session").unwrap(), Default::default())
            .await
            .unwrap();
    assert_eq!(reopened.runtime().agent().state().messages.len(), 3);
    assert_eq!(
        reopened.store().leaf_id().as_deref(),
        Some(first_assistant.as_str())
    );
}

#[tokio::test]
async fn compaction_uses_persisted_retained_tail() {
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    session
        .store()
        .append_message(Message::User(UserMessage::text("old", 1)))
        .unwrap();
    session
        .append_compaction(CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "short".to_string(),
            retained_tail: vec![agent_message(Message::User(UserMessage::text(
                "retained", 2,
            )))],
            tokens_before: 100,
            details: None,
            usage: None,
        })
        .await
        .unwrap();
    let messages = &session.runtime().agent().state().messages;
    assert_eq!(messages.len(), 2);
    assert!(matches!(&messages[0], Message::User(user)
        if matches!(&user.content[0], ContentBlock::Text(text) if text.text.contains("short"))));
}

#[tokio::test]
async fn lifecycle_hooks_can_replace_compaction_and_cancel_tree_navigation() {
    let builder = PiRuntime::builder().provider(ScriptedProviderPlugin::scripted([]));
    let contexts = Arc::new(Mutex::new(Vec::new()));
    let events = Arc::new(Mutex::new(Vec::new()));
    let runtime = builder
        .plugin(LifecyclePlugin {
            value: 1,
            contexts,
            events: Arc::clone(&events),
            cancel_tree: true,
            replace_compaction: true,
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, AgentSessionOptions::default())
        .await
        .unwrap();
    let leaf = session
        .store()
        .append_message(Message::User(UserMessage::text("branch", 1)))
        .unwrap();

    let error = session.checkout(None).await.unwrap_err();
    assert!(matches!(error, SessionError::Cancelled(_)));
    assert_eq!(session.store().leaf_id().as_deref(), Some(leaf.as_str()));

    session
        .append_compaction(CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "default summary".to_string(),
            retained_tail: Vec::new(),
            tokens_before: 10,
            details: None,
            usage: None,
        })
        .await
        .unwrap();
    let document = session.store().load().unwrap();
    assert!(document.entries.iter().any(|record| {
        matches!(
            record.entry.as_ref(),
            SessionEntry::Compaction(entry) if entry.summary == "extension summary"
        )
    }));
    assert_eq!(
        *events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        vec![
            "start:1:Startup".to_string(),
            "before_tree:1".to_string(),
            "before_compact:1".to_string(),
            "compact:1:extension summary:true".to_string(),
        ]
    );
}

#[tokio::test]
async fn new_session_preserves_a_custom_model_outside_the_catalog() {
    struct Catalog;

    #[pi_plugin::provider_plugin]
    impl pi_plugin::ProviderPlugin for Catalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("catalog")
        }

        fn register(
            &self,
            context: &mut pi_plugin::ProviderRegisterContext<'_>,
        ) -> pi_plugin::Result<()> {
            context.register_model(pi_core::ModelSpec::new(
                "scripted",
                "registered",
                "Registered",
                "test",
            ))
        }
    }

    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(Catalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("unlisted"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let state = session.runtime().agent().state();

    assert_eq!(state.provider_id.as_str(), "scripted");
    assert_eq!(state.model_id.as_str(), "unlisted");
}

#[tokio::test]
async fn active_context_window_tracks_catalog_model_switches() {
    struct Catalog;

    #[pi_plugin::provider_plugin]
    impl pi_plugin::ProviderPlugin for Catalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("catalog")
        }

        fn register(
            &self,
            context: &mut pi_plugin::ProviderRegisterContext<'_>,
        ) -> pi_plugin::Result<()> {
            let mut small = pi_core::ModelSpec::new("scripted", "small", "Small", "test");
            small.context_window = 100;
            context.register_model(small)?;
            let mut large = pi_core::ModelSpec::new("scripted", "large", "Large", "test");
            large.context_window = 1_000;
            context.register_model(large)
        }
    }

    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(Catalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("small"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();

    assert_eq!(session.active_context_window(), Some(100));
    session
        .set_model(ProviderId::new("scripted"), ModelId::new("large"))
        .unwrap();
    assert_eq!(session.active_context_window(), Some(1_000));
}

#[tokio::test]
async fn thinking_changes_and_model_switches_clamp_to_catalog_capabilities() {
    struct Catalog;

    #[pi_plugin::provider_plugin]
    impl pi_plugin::ProviderPlugin for Catalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("thinking-catalog")
        }

        fn register(
            &self,
            context: &mut pi_plugin::ProviderRegisterContext<'_>,
        ) -> pi_plugin::Result<()> {
            let mut sparse = pi_core::ModelSpec::new("scripted", "sparse", "Sparse", "test");
            sparse.reasoning = true;
            sparse.thinking_level_map.insert("off".to_string(), None);
            sparse
                .thinking_level_map
                .insert("minimal".to_string(), None);
            sparse.thinking_level_map.insert("low".to_string(), None);
            sparse.thinking_level_map.insert("medium".to_string(), None);
            context.register_model(sparse)?;
            context.register_model(pi_core::ModelSpec::new(
                "scripted", "plain", "Plain", "test",
            ))
        }
    }

    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(Catalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("sparse"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();

    session.set_thinking_level(ThinkingLevel::Low).unwrap();
    assert_eq!(
        session.runtime().agent().state().thinking_level,
        ThinkingLevel::High
    );

    session
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .unwrap();
    assert_eq!(
        session.runtime().agent().state().thinking_level,
        ThinkingLevel::Off
    );
    let document = session.store().load().unwrap();
    let thinking_entries = document
        .entries
        .iter()
        .filter_map(|record| match record.entry.as_ref() {
            SessionEntry::ThinkingLevelChange(entry) => Some(entry.thinking_level.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(thinking_entries, ["high", "off"]);
}

#[tokio::test]
async fn manual_compaction_uses_an_isolated_tool_free_completion() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("answer".to_string()),
        ScriptedTurn::Text("## Original Request\nKeep going".to_string()),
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
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();

    session.prompt("do the work").await.unwrap();
    let compaction = session.compact(None).await.unwrap();

    assert!(compaction.summary.contains("Keep going"));
    assert!(!compaction.retained_tail.is_empty());
    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].tools.is_empty());
    assert_eq!(requests[1].system_prompt, SUMMARIZATION_SYSTEM_PROMPT);
    assert_eq!(requests[1].max_output_tokens, None);
    assert!(
        session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| matches!(record.entry.as_ref(), SessionEntry::Compaction(_)))
    );
}

#[tokio::test]
async fn manual_compaction_uses_active_model_reasoning_without_a_reserve_based_output_cap() {
    struct LimitedCatalog;

    #[pi_plugin::provider_plugin]
    impl pi_plugin::ProviderPlugin for LimitedCatalog {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("limited-catalog")
        }

        fn register(
            &self,
            context: &mut pi_plugin::ProviderRegisterContext<'_>,
        ) -> pi_plugin::Result<()> {
            let mut model = pi_core::ModelSpec::new("scripted", "limited", "Limited", "test");
            model.reasoning = false;
            model.max_tokens = 32;
            context.register_model(model)
        }
    }

    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("answer".to_string()),
        ScriptedTurn::Text("## Original Request\nKeep going".to_string()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .provider(provider_plugin)
        .provider(LimitedCatalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("limited"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().compaction(CompactionSettings {
            reserve_tokens: 1_000,
            keep_recent_tokens: 1,
            enabled: true,
        }),
    )
    .await
    .unwrap();

    session.prompt("do the work").await.unwrap();
    session.compact(None).await.unwrap();

    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].max_output_tokens, Some(32));
    assert_eq!(requests[1].thinking_level, ThinkingLevel::Off);
}

#[tokio::test]
async fn threshold_compaction_runs_after_a_completed_turn() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        text_turn_with_usage("large answer", 200),
        ScriptedTurn::Text("threshold summary".to_string()),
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
    let settings = CompactionSettings {
        reserve_tokens: 10,
        keep_recent_tokens: 1,
        ..CompactionSettings::default()
    };
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default()
            .compaction(settings)
            .context_window(100),
    )
    .await
    .unwrap();

    let pi_session::PromptOutcome::Agent(outcome) = session.prompt("large request").await.unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::Completed);
    assert_eq!(provider.requests().len(), 2);
    assert!(
        session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| {
                matches!(
                    record.entry.as_ref(),
                    SessionEntry::Compaction(entry) if entry.summary.contains("threshold summary")
                )
            })
    );
}

#[tokio::test]
async fn overflow_compaction_drops_the_failed_assistant_and_retries_once() {
    let agent_ends = Arc::new(AtomicUsize::new(0));
    let agent_settled = Arc::new(AtomicUsize::new(0));
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("previous answer".to_string()),
        ScriptedTurn::Error("context length exceeded".to_string()),
        ScriptedTurn::Text("overflow summary".to_string()),
        ScriptedTurn::Text("failed turn prefix summary".to_string()),
        ScriptedTurn::Text("recovered answer".to_string()),
    ]);
    let provider = provider_plugin.provider();
    let runtime = PiRuntime::builder()
        .plugin(CountingAgentLifecyclePlugin {
            ends: Arc::clone(&agent_ends),
            settled: Arc::clone(&agent_settled),
        })
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();

    session.prompt("previous request").await.unwrap();
    let pi_session::PromptOutcome::Agent(outcome) =
        session.prompt("recover this request").await.unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::Completed);
    // Current Pi closes the omitted recovery suffix: history + turn-prefix summaries.
    assert_eq!(provider.requests().len(), 5);
    assert_eq!(agent_ends.load(Ordering::SeqCst), 3);
    assert_eq!(agent_settled.load(Ordering::SeqCst), 2);
    assert!(
        matches!(outcome.final_context.messages.last(), Some(Message::Assistant(message))
        if matches!(&message.content[0], ContentBlock::Text(text) if text.text == "recovered answer"))
    );
    let document = session.store().load().unwrap();
    let compaction = document
        .entries
        .iter()
        .find_map(|record| match record.entry.as_ref() {
            SessionEntry::Compaction(entry) => Some(entry),
            _ => None,
        });
    assert!(compaction.is_some());
    assert!(compaction.unwrap().retained_tail.iter().all(|message| {
        !matches!(message.as_standard(), Some(Message::Assistant(assistant)) if assistant.stop_reason == StopReason::Error)
    }));
}

#[tokio::test]
async fn transient_provider_failure_retries_without_reprojecting_failed_assistant() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Error("Connection closed.".to_string()),
        ScriptedTurn::Text("recovered".to_string()),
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
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().retry(AutoRetrySettings {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 0,
        }),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();

    let pi_session::PromptOutcome::Agent(outcome) = session.prompt("recover this").await.unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::Completed);
    let requests = provider.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].messages.iter().all(|message| {
        !matches!(message, Message::Assistant(assistant) if assistant.stop_reason == StopReason::Error)
    }));
    let messages = session
        .store()
        .load()
        .unwrap()
        .entries
        .iter()
        .filter_map(|record| match record.entry.as_ref() {
            SessionEntry::Message(message) => message.message.as_standard(),
            _ => None,
        })
        .cloned()
        .collect::<Vec<_>>();
    assert!(messages.iter().any(|message| {
        matches!(message, Message::Assistant(assistant) if assistant.stop_reason == StopReason::Error)
    }));
    assert!(messages.iter().any(|message| {
        matches!(message, Message::Assistant(assistant) if assistant.stop_reason == StopReason::Stop)
    }));

    let mut starts = Vec::new();
    let mut ends = Vec::new();
    let mut agent_ends = Vec::new();
    while let Ok(event) = subscription.events.try_recv() {
        match event.event {
            AgentSessionEvent::AgentEnd { will_retry, .. } => {
                agent_ends.push(will_retry);
            }
            AgentSessionEvent::AutoRetryStart {
                attempt,
                max_attempts,
                delay_ms,
                ..
            } => starts.push((attempt, max_attempts, delay_ms)),
            AgentSessionEvent::AutoRetryEnd {
                success, attempt, ..
            } => ends.push((success, attempt)),
            _ => {}
        }
    }
    assert_eq!(starts, vec![(1, 3, 0)]);
    assert_eq!(ends, vec![(true, 1)]);
    assert_eq!(agent_ends, vec![true, false]);
    assert!(session.snapshot().auto_retry.is_none());
}

#[tokio::test]
async fn quota_failure_is_not_retried() {
    for message in [
        "429 insufficient_quota: check billing",
        "HTTP 429 Too Many Requests\n{\"error\":{\"code\":\"subscription_sharing_usage_limit_exceeded\"}}",
        "HTTP 429 Too Many Requests\n{\"error\":{\"code\":\"1308\"}}",
    ] {
        assert_failure_is_not_retried(message).await;
    }
}

#[tokio::test]
async fn invalid_key_with_status_digits_in_request_id_is_not_retried() {
    assert_failure_is_not_retried(
        "HTTP 401 Unauthorized\n{\"error\":\"invalid_api_key\",\"request_id\":\"req500abc\"}",
    )
    .await;
}

async fn assert_failure_is_not_retried(message: &str) {
    let provider_plugin =
        ScriptedProviderPlugin::scripted([ScriptedTurn::Error(message.to_string())]);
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
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().retry(AutoRetrySettings {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 0,
        }),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();

    let pi_session::PromptOutcome::Agent(outcome) = session
        .prompt("do not retry terminal failure")
        .await
        .unwrap()
    else {
        panic!("expected an agent run");
    };

    assert_eq!(outcome.stop, AgentLoopStop::ProviderError);
    assert_eq!(provider.requests().len(), 1);
    assert!(
        !std::iter::from_fn(|| subscription.events.try_recv().ok()).any(|event| {
            matches!(
                event.event,
                AgentSessionEvent::AutoRetryStart { .. } | AgentSessionEvent::AutoRetryEnd { .. }
            )
        })
    );
}

#[tokio::test]
async fn abort_cancels_retry_backoff_without_starting_another_provider_call() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Error("connection lost".to_string()),
        ScriptedTurn::Text("must not run".to_string()),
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
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().retry(AutoRetrySettings {
            enabled: true,
            max_retries: 3,
            base_delay_ms: 30_000,
        }),
    )
    .await
    .unwrap();
    let mut subscription = session.subscribe();
    let prompting = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("cancel retry").await }
    });

    loop {
        let event = subscription.events.recv().await.unwrap();
        if matches!(event.event, AgentSessionEvent::AutoRetryStart { .. }) {
            break;
        }
    }
    assert!(session.snapshot().auto_retry.is_some());
    session.abort();

    let pi_session::PromptOutcome::Agent(outcome) = prompting.await.unwrap().unwrap() else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.stop, AgentLoopStop::ProviderError);
    assert_eq!(provider.requests().len(), 1);
    assert!(session.snapshot().auto_retry.is_none());
    let retry_end = loop {
        let event = subscription.events.recv().await.unwrap();
        if let AgentSessionEvent::AutoRetryEnd {
            success,
            attempt,
            final_error,
        } = event.event
        {
            break (success, attempt, final_error);
        }
    };
    assert_eq!(retry_end, (false, 1, Some("Retry cancelled".to_string())));
}

#[tokio::test]
async fn manual_compaction_can_be_aborted_without_waiting_for_the_operation_gate() {
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("answer".to_string()),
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
    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().compaction(CompactionSettings {
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();
    session.prompt("work").await.unwrap();

    let compacting = {
        let session = session.clone();
        tokio::spawn(async move { session.compact(None).await })
    };
    for _ in 0..100 {
        if provider.requests().len() == 2 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(provider.requests().len(), 2);
    session.abort_compaction();

    let error = compacting.await.unwrap().unwrap_err();
    assert!(matches!(
        error,
        SessionError::Cancelled("session compaction")
    ));
    assert!(
        !session
            .store()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| matches!(record.entry.as_ref(), SessionEntry::Compaction(_)))
    );
}

#[tokio::test]
async fn context_budget_uses_session_limits_and_clears_after_compaction_and_restore() {
    let repo = InMemorySessionRepository::new();
    let runtime = scripted_runtime([ScriptedTurn::Text("answer".into())]);
    let session = AgentSession::create_with_spec(
        runtime,
        repo.create_backend_spec("context-budget").unwrap(),
        AgentSessionOptions {
            context_window: Some(100_000),
            compaction: CompactionSettings {
                reserve_tokens: 7_000,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(session.context_budget().is_none());
    assert!(!session.history().is_materialized());
    assert!(repo.open("context-budget").is_err());
    session.prompt("hello").await.unwrap();
    assert!(session.history().is_materialized());
    assert!(repo.open("context-budget").is_ok());
    let budget = session.context_budget().unwrap();
    assert_eq!(budget.context_window, Some(100_000));
    assert_eq!(budget.reserve_tokens, 7_000);
    assert_eq!(
        budget.free_tokens,
        Some(93_000 - budget.request.estimated_tokens)
    );
    session.compaction_settings.write().unwrap().reserve_tokens = 200_000;
    assert_eq!(session.context_budget().unwrap().free_tokens, Some(0));
    session.set_auto_compaction_enabled(false);
    let unreserved = session.context_budget().unwrap();
    assert_eq!(unreserved.reserve_tokens, 0);
    assert_eq!(
        unreserved.free_tokens,
        Some(100_000 - budget.request.estimated_tokens)
    );
    session
        .append_compaction(CompactionEntry {
            first_kept_entry_id: None,
            from_hook: None,
            system_message: None,
            retained_entry_ids: Vec::new(),
            summary: "short summary".into(),
            retained_tail: Vec::new(),
            tokens_before: 100,
            details: None,
            usage: None,
        })
        .await
        .unwrap();
    assert!(session.context_budget().is_none());
    session.shutdown().await;
    let reopened = AgentSession::open_store(
        scripted_runtime([]),
        repo.open("context-budget").unwrap(),
        Default::default(),
    )
    .await
    .unwrap();
    assert!(reopened.context_budget().is_none());
    reopened.shutdown().await;
}

#[tokio::test]
async fn reopened_aborted_assistant_is_kept_in_history_and_omitted_from_next_provider_request() {
    let repo = InMemorySessionRepository::new();
    let store = repo
        .create_store(SessionHeader::new("aborted-reopen"))
        .unwrap();
    store
        .append_session_record(SessionEntry::message(
            AgentMessage::from_message(Message::User(UserMessage::text("first question", 1)))
                .unwrap(),
        ))
        .unwrap();
    let aborted = pi_core::AssistantMessage {
        duration_ms: None,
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
    store
        .append_session_record(SessionEntry::message(
            AgentMessage::from_message(Message::assistant(aborted)).unwrap(),
        ))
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
    let session = AgentSession::open_store(
        runtime,
        repo.open("aborted-reopen").unwrap(),
        AgentSessionOptions::default(),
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

#[tokio::test]
async fn live_run_records_step_attempts_and_tool_started_intents_with_matching_provisioned_entry_ids()
 {
    use pi_core::{ToolCall, ToolCallId, ToolExecutionMode, ToolReplay, ToolResult, ToolSpec};
    use pi_plugin::{
        AgentPluginContext, Plugin, PluginError, RegisterContext, Tool, ToolCallBlock,
        ToolCallEvent, ToolCallPatch, ToolContext, ToolError, ToolUpdateSink,
    };
    use std::sync::Mutex;

    struct SafeInspectTool {
        observed_in_flight: Arc<Mutex<Vec<(String, String, ToolReplay)>>>,
        shared_store: Arc<Mutex<Option<SessionStore>>>,
    }

    #[async_trait::async_trait]
    impl Tool for SafeInspectTool {
        fn replay_policy(&self) -> ToolReplay {
            ToolReplay::Safe
        }

        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "safe_inspect".to_string(),
                label: "Safe Inspect".to_string(),
                description: "Read-only inspection".to_string(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            tool_call_id: ToolCallId,
            input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            let store = self
                .shared_store
                .lock()
                .unwrap()
                .clone()
                .expect("store attached");
            let records = store.find_records(&Default::default()).unwrap();
            let started = records
                .iter()
                .find_map(|record| match record.record.as_ref() {
                    LaneRecordEntry::ToolStarted {
                        tool_call_id: id,
                        effective_args,
                        replay,
                        result_entry_id,
                        ..
                    } if id == tool_call_id.as_str() => {
                        assert!(
                            store.get_entry(result_entry_id).is_none(),
                            "ToolStarted must be durable before ToolResult entry commits"
                        );
                        Some((id.clone(), effective_args.get().to_string(), *replay))
                    }
                    _ => None,
                })
                .expect("ToolStarted record must already be persisted while Tool::execute runs");
            self.observed_in_flight.lock().unwrap().push(started);
            Ok(ToolResult::text(format!("inspected {}", input.get())))
        }
    }

    struct PlainTool(&'static str);

    #[async_trait::async_trait]
    impl Tool for PlainTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: self.0.to_string(),
                label: self.0.to_string(),
                description: self.0.to_string(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _tool_call_id: ToolCallId,
            _input: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::text(format!("ran {}", self.0)))
        }
    }

    struct IntentProbePlugin {
        observed_in_flight: Arc<Mutex<Vec<(String, String, ToolReplay)>>>,
        shared_store: Arc<Mutex<Option<SessionStore>>>,
    }

    #[pi_plugin::plugin]
    impl Plugin for IntentProbePlugin {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("intent-probe")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
            context.register_tool(Arc::new(SafeInspectTool {
                observed_in_flight: Arc::clone(&self.observed_in_flight),
                shared_store: Arc::clone(&self.shared_store),
            }))?;
            context.register_tool(Arc::new(PlainTool("blocked_tool")))?;
            context.register_tool(Arc::new(PlainTool("never_mutate")))?;
            Ok(())
        }

        async fn tool_call(
            &self,
            _context: AgentPluginContext,
            event: ToolCallEvent,
        ) -> Result<ToolCallPatch, PluginError> {
            if event.tool_call.name == "safe_inspect" {
                return Ok(ToolCallPatch {
                    arguments: Some(
                        pi_core::json::parse_raw_value(br#"{"path":"patched.txt"}"#).unwrap(),
                    ),
                    ..Default::default()
                });
            }
            if event.tool_call.name == "blocked_tool" {
                return Ok(ToolCallPatch {
                    block: Some(ToolCallBlock {
                        reason: "policy denied".to_string(),
                        terminate: false,
                    }),
                    ..Default::default()
                });
            }
            Ok(ToolCallPatch::default())
        }
    }

    let observed_in_flight = Arc::new(Mutex::new(Vec::new()));
    let shared_store = Arc::new(Mutex::new(None));
    let provider_plugin = ScriptedProviderPlugin::scripted([
        ScriptedTurn::ToolCalls(vec![
            ToolCall::new(
                ToolCallId::new("call-safe"),
                "safe_inspect",
                pi_core::json::parse_raw_value(br#"{"path":"raw.txt"}"#).unwrap(),
            ),
            ToolCall::new(
                ToolCallId::new("call-blocked"),
                "blocked_tool",
                pi_core::json::parse_raw_value(br#"{}"#).unwrap(),
            ),
            ToolCall::new(
                ToolCallId::new("call-never"),
                "never_mutate",
                pi_core::json::parse_raw_value(br#"{"cmd":"echo"}"#).unwrap(),
            ),
        ]),
        ScriptedTurn::Text("all settled".to_string()),
        ScriptedTurn::Text("compacted summary".to_string()),
        ScriptedTurn::Text("branch summary".to_string()),
    ]);
    let runtime = PiRuntime::builder()
        .plugin(IntentProbePlugin {
            observed_in_flight: Arc::clone(&observed_in_flight),
            shared_store: Arc::clone(&shared_store),
        })
        .provider(provider_plugin)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            active_tools: vec![
                "safe_inspect".to_string(),
                "blocked_tool".to_string(),
                "never_mutate".to_string(),
            ],
            ..AgentOptions::default()
        })
        .build()
        .unwrap();

    let session = AgentSession::create_ephemeral(
        runtime,
        AgentSessionOptions::default().compaction(CompactionSettings {
            enabled: false,
            keep_recent_tokens: 1,
            ..CompactionSettings::default()
        }),
    )
    .await
    .unwrap();
    *shared_store.lock().unwrap() = Some(session.store().clone());

    session.prompt("run tools").await.unwrap();

    assert_eq!(
        observed_in_flight.lock().unwrap().as_slice(),
        &[(
            "call-safe".to_string(),
            r#"{"path":"patched.txt"}"#.to_string(),
            ToolReplay::Safe,
        )]
    );

    let document = session.store().shared_document().unwrap();
    let step_attempts: Vec<_> = document
        .records
        .iter()
        .filter_map(|record| match record.record.as_ref() {
            LaneRecordEntry::StepAttempt {
                step,
                attempt,
                result_entry_id,
                ..
            } => Some((record.seq, *step, *attempt, result_entry_id.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(step_attempts.len(), 2, "expected 2 assistant StepAttempts");
    for (step_seq, step, attempt, result_entry_id) in &step_attempts {
        assert_eq!(*step, crate::StepKind::Assistant);
        assert_eq!(*attempt, 1);
        let assistant_entry = session
            .store()
            .get_entry(result_entry_id)
            .expect("StepAttempt result_entry_id must commit as an entry");
        assert!(
            *step_seq < assistant_entry.seq,
            "StepAttempt must precede its committed Assistant entry"
        );
    }

    let tool_starts: Vec<_> = document
        .records
        .iter()
        .filter_map(|record| match record.record.as_ref() {
            LaneRecordEntry::ToolStarted {
                tool_index,
                tool_call_id,
                tool_name,
                effective_args,
                result_entry_id,
                replay,
                ..
            } => Some((
                record.seq,
                *tool_index,
                tool_call_id.clone(),
                tool_name.clone(),
                effective_args.get().to_string(),
                result_entry_id.clone(),
                *replay,
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        tool_starts.len(),
        2,
        "blocked/Immediate tool calls must not emit ToolStarted"
    );
    assert_eq!(tool_starts[0].1, 0);
    assert_eq!(tool_starts[0].2, "call-safe");
    assert_eq!(tool_starts[0].4, r#"{"path":"patched.txt"}"#);
    assert_eq!(tool_starts[0].6, ToolReplay::Safe);
    assert_eq!(tool_starts[1].1, 2);
    assert_eq!(tool_starts[1].2, "call-never");
    assert_eq!(tool_starts[1].6, ToolReplay::Never);

    for (start_seq, _, tool_call_id, _, _, result_entry_id, _) in &tool_starts {
        let result_entry = session
            .store()
            .get_entry(result_entry_id)
            .expect("ToolStarted result_entry_id must commit as a ToolResult entry");
        assert!(
            *start_seq < result_entry.seq,
            "ToolStarted for {tool_call_id} must precede its committed ToolResult entry"
        );
    }

    // Exercise standalone Compaction and Navigation BranchSummary step attempts too.
    let first_user_id = document
        .entries
        .iter()
        .find(|entry| {
            matches!(
                entry.entry.as_ref(),
                SessionEntry::Message(m) if matches!(m.message.as_standard(), Some(Message::User(_)))
            )
        })
        .expect("user entry exists")
        .id
        .clone();
    session
        .compact_with_result(Some("focus".to_string()))
        .await
        .unwrap();
    session
        .summarize_branch_and_checkout(&first_user_id, None, false, None)
        .await
        .unwrap();

    let document = session.store().shared_document().unwrap();
    assert!(
        document.records.iter().any(|record| matches!(
            record.record.as_ref(),
            LaneRecordEntry::StepAttempt {
                step: crate::StepKind::Compaction,
                result_entry_id,
                ..
            } if session.store().get_entry(result_entry_id).is_some()
        )),
        "standalone compaction must record StepAttempt matching committed CompactionEntry"
    );
    assert!(
        document.records.iter().any(|record| matches!(
            record.record.as_ref(),
            LaneRecordEntry::StepAttempt {
                step: crate::StepKind::BranchSummary,
                result_entry_id,
                ..
            } if session.store().get_entry(result_entry_id).is_some()
        )),
        "branch summarization must record StepAttempt matching committed BranchSummaryEntry"
    );

    // Verify validate_record_log passes at EVERY prefix cut point of the session mutation log!
    let max_seq = session.store().sequence();
    for cut_seq in 1..=max_seq {
        let prefix_records: Vec<_> = document
            .records
            .iter()
            .filter(|r| r.lane == MAIN_LANE && r.seq <= cut_seq)
            .cloned()
            .collect();
        let prefix_entries: Vec<_> = document
            .entries
            .iter()
            .filter(|e| e.seq <= cut_seq)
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
        .unwrap_or_else(|err| panic!("validate_record_log failed at cut_seq={cut_seq}: {err}"));
    }

    session.shutdown().await;
}

mod safe_replay_recovery_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use pi_agent::AgentOptions;
    use pi_core::{
        AssistantMessage, ContentBlock, Message, ModelId, PluginId, ProviderId, StopReason,
        TextContent, ToolCall, ToolCallId, ToolExecutionMode, ToolReplay, ToolResult,
        ToolResultMessage, ToolSpec, Usage, UserMessage,
    };
    use pi_plugin::{
        AgentPluginContext, Plugin, PluginError, RegisterContext, Tool, ToolCallBlock,
        ToolCallEvent, ToolCallPatch, ToolContext, ToolError, ToolUpdateSink,
    };
    use pi_runtime::PiRuntime;
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    use crate::{
        AgentMessage, AgentSession, AgentSessionOptions, CompactionSettings, CustomEntry,
        ForkPosition, InMemorySessionRepository, LaneRecordEntry, MAIN_LANE, MultiSessionManager,
        NewLaneRecord, OpenSessionOptions, OperationError, OperationIntent, OperationKind,
        OperationOutcome, PendingRecoveryPhase, ProvisionedEntry, QueueKind, ReplayOptions,
        RepositorySessionFactory, ResumeOutcome, SessionEntry, SessionGenerationRequest,
        SessionHeader, SessionRepository, StepKind,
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

    #[pi_plugin::plugin]
    impl Plugin for RecoveryTestPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("recovery-test-plugin")
        }

        fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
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
            thinking_level: None,
            content: calls.into_iter().map(ContentBlock::ToolCall).collect(),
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

    fn seed_interrupted_tool_batch(
        repo: &InMemorySessionRepository,
        key: &str,
        include_settled_and_unstarted: bool,
    ) -> (String, String) {
        let store = repo.create_store(SessionHeader::new(key)).unwrap();
        let user_msg =
            AgentMessage::from_message(Message::User(UserMessage::text("inspect repo", 1)))
                .unwrap();
        let user_prov = ProvisionedEntry {
            id: "entry-user-1".to_string(),
            entry: Arc::new(SessionEntry::message(user_msg.clone())),
        };
        store
            .append_record(NewLaneRecord {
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
            .unwrap();
        let user_record = store.append_entry(user_prov, MAIN_LANE).unwrap();
        store.materialize().unwrap();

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

        store
            .append_record(NewLaneRecord {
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
            .unwrap();
        let assistant_record = store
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
            .unwrap();

        if include_settled_and_unstarted {
            store
                .append_record(NewLaneRecord {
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
                .unwrap();
            store
                .append_entry(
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
                store
                    .append_record(NewLaneRecord {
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
                    .unwrap();
            }
        } else {
            store
                .append_record(NewLaneRecord {
                    id: "ts-safe".to_string(),
                    lane: MAIN_LANE.to_string(),
                    record: Arc::new(LaneRecordEntry::ToolStarted {
                        run_id: "run-interrupted".to_string(),
                        assistant_entry_id: assistant_record.id.clone(),
                        tool_index: 0,
                        tool_call_id: "call-safe".to_string(),
                        tool_name: "safe_read".to_string(),
                        effective_args: pi_core::json::parse_raw_value(br#"{"path":"a.txt"}"#)
                            .unwrap(),
                        result_entry_id: "entry-tool-safe".to_string(),
                        replay: ToolReplay::Safe,
                    }),
                })
                .unwrap();
            store
                .append_record(NewLaneRecord {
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
                .unwrap();
            let follow_up_msg =
                AgentMessage::from_message(Message::User(UserMessage::text("queued follow-up", 4)))
                    .unwrap();
            store
                .append_record(NewLaneRecord {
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
                .unwrap();
        }
        (user_record.id.clone(), assistant_record.id.clone())
    }

    #[tokio::test]
    async fn open_interrupted_session_performs_zero_io_and_preserves_pending_recovery_across_reload_and_reopen()
     {
        let repo = InMemorySessionRepository::new();
        seed_interrupted_tool_batch(&repo, "zero-io-reload", false);

        let safe_calls = Arc::new(AtomicUsize::new(0));
        let unsafe_calls = Arc::new(AtomicUsize::new(0));
        let provider_requests = Arc::new(AtomicUsize::new(0));
        let downgrade_safe_on_reload = Arc::new(AtomicBool::new(false));

        let manager = MultiSessionManager::new(RepositorySessionFactory::new(repo.clone(), {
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
                        AgentSessionOptions::default(),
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
            let (user_entry_id, _) = seed_interrupted_tool_batch(&repo, &key, false);

            let manager = MultiSessionManager::new(RepositorySessionFactory::new(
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
                        AgentSessionOptions::default().compaction(CompactionSettings {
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
            let source_store = repo.open(&key).unwrap();
            assert!(
                source_store
                    .find_open_operations(MAIN_LANE, None)
                    .unwrap()
                    .is_empty(),
                "{op} must close the interrupted operation in source store"
            );
            let safe_err_entry = source_store.get_entry("entry-tool-safe").expect(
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
            let doc = source_store.load().unwrap();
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
            seed_interrupted_tool_batch(&repo, &key, true);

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

            let session = AgentSession::open_store(
                runtime,
                repo.open(&key).unwrap(),
                AgentSessionOptions::default(),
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
        seed_interrupted_tool_batch(&repo, "circuit-breaker", false);
        let safe_runs = Arc::new(AtomicUsize::new(0));

        // Commit pending_writes first (as the first post-crash open_session does), then simulate 3 crashed resume attempts.
        {
            let store = repo.open("circuit-breaker").unwrap();
            store
                .append_entry(
                    ProvisionedEntry {
                        id: "accepted-deferred-entry".to_string(),
                        entry: Arc::new(SessionEntry::Custom(CustomEntry {
                            custom_type: "accepted".to_string(),
                            data: None,
                        })),
                    },
                    MAIN_LANE,
                )
                .unwrap();
        }
        for attempt_idx in 1..=3 {
            let store = repo.open("circuit-breaker").unwrap();
            let open = store.find_open_operations(MAIN_LANE, None).unwrap();
            let started_seq = open[0].seq;
            let anchor_seq = store
                .branch_entries()
                .unwrap()
                .iter()
                .map(|e| e.seq)
                .max()
                .unwrap_or(started_seq)
                .max(started_seq);
            store
                .record_recovery_attempt(MAIN_LANE, "run-interrupted", anchor_seq, attempt_idx)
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

        let session = AgentSession::open_store(
            runtime,
            repo.open("circuit-breaker").unwrap(),
            AgentSessionOptions::default(),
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

    fn seed_interrupted_deferred_store(handle_id: &str) -> SessionStore {
        let store = SessionStore::ephemeral(SessionHeader::new("deferred-crash")).unwrap();
        let user_msg =
            AgentMessage::from_message(Message::User(UserMessage::text("long background job", 1)))
                .unwrap();
        let user_prov = ProvisionedEntry {
            id: "u-def-1".to_string(),
            entry: Arc::new(SessionEntry::message(user_msg.clone())),
        };
        store
            .append_record(NewLaneRecord {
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
            .unwrap();
        store.append_entry(user_prov, MAIN_LANE).unwrap();
        store
            .append_record(NewLaneRecord {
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
            .unwrap();
        let placeholder = AssistantMessage {
            duration_ms: None,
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
            deferred: Some(DeferredHandle {
                provider: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                api: "scripted".to_string(),
                id: handle_id.to_string(),
                expires_at: None,
                poll_after_ms: Some(500),
                data: None,
            }),
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 2,
        };
        store
            .append_entry(
                ProvisionedEntry {
                    id: "a-def-1".to_string(),
                    entry: Arc::new(SessionEntry::message(
                        AgentMessage::from_message(Message::assistant(placeholder)).unwrap(),
                    )),
                },
                MAIN_LANE,
            )
            .unwrap();
        store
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
        let session = AgentSession::create_ephemeral(runtime, AgentSessionOptions::default())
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
        let store = seed_interrupted_deferred_store("def-crash-1");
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
        let session = AgentSession::open_store(runtime, store, AgentSessionOptions::default())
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
        let session = AgentSession::create_ephemeral(
            runtime,
            AgentSessionOptions::default().retry(crate::AutoRetrySettings {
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
            AgentSession::create_ephemeral(live_runtime, AgentSessionOptions::default())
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
        let crash_store = seed_interrupted_deferred_store("def-abandon-1");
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
            AgentSession::open_store(abandon_runtime, crash_store, AgentSessionOptions::default())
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
        let session = AgentSession::create_ephemeral(runtime, AgentSessionOptions::default())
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
        use pi_core::{ToolCall, ToolResult};
        use pi_plugin::{
            Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolSpec, ToolUpdateSink,
        };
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
        let store = repo
            .create_store(SessionHeader::new("manual-stop-stream"))
            .unwrap();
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
        let session = AgentSession::open_store(runtime, store, AgentSessionOptions::default())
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
        let reopened = AgentSession::open_store(
            reopen_runtime,
            repo.open("manual-stop-stream").unwrap(),
            AgentSessionOptions::default(),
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
        #[pi_plugin::plugin]
        impl Plugin for ToolPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("manual-stop-tool-plugin")
            }
            fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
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
        let tool_session =
            AgentSession::create_ephemeral(tool_runtime, AgentSessionOptions::default())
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
}
