use crate::OperationIntent;
#[path = "../admission_tests.rs"]
mod admission_tests;
#[path = "../navigation_tests.rs"]
mod navigation_tests;
#[path = "../queue_tests.rs"]
mod queue_tests;

mod compaction;
mod configuration;
mod events;
mod lifecycle;
mod navigation;
mod prompt;
mod provider_errors;
mod queue_delivery;
mod recovery;
pub(super) fn generic_system_prompt() -> SystemPrompt {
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
use pi_contract::{
    AgentPluginContext, AgentSettledEvent, BeforeAgentStartEvent, BeforeAgentStartPatch, Command,
    CommandContext, CommandError, CommandOutcome, CommandSpec, MessageEndEvent, MessageEndPatch,
    Plugin, PluginError, RegisterContext,
};
use pi_core::{
    AgentEvent, ContentBlock, CustomMessage, CustomMessageContent, Message, PluginId,
    ResponseMetadata, StreamEvent, TextContent, Usage, UserMessage,
};
use pi_runtime::SystemPrompt;
use pi_test_support::TestToolsPlugin;
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

use super::compaction::prepare_compaction;
use super::navigation::{branch_summary_input_messages, tree_preparation};
use super::options::AutoRetrySettings;
use super::shell::SessionShellExecutor;
use super::{Generation, PromptOutcome, SessionInput, ShellExecutionOptions};
use crate::{
    ActiveToolsEntry, AgentMessage, CompactionEntry, CompactionSettings, CustomEntry,
    InMemorySessionRepository, LaneRecordEntry, MAIN_LANE, ModelChangeEntry, NewLaneRecord,
    QueueKind, SessionBeforeCompactEvent, SessionBeforeTreeEvent, SessionCompactEvent,
    SessionEntry, SessionError, SessionJournal, SessionLocation, SessionMutation,
    SessionRepository, SessionShutdownEvent, SessionStore, ThinkingLevelEntry, now_ms,
};
use crate::{
    AgentSessionEvent, EntryOrder, EntryQuery, GenericCompactionPolicy, OperationError,
    OperationOutcome, ProvisionedEntry, SUMMARIZATION_SYSTEM_PROMPT, SessionBeforeCompactResult,
    SessionBeforeTreeResult, SessionEntryType, SessionHeader, SessionOptions, SessionPluginContext,
    SessionStartEvent, SessionStartReason,
};
use pi_core::{ImageContent, ModelId, ProviderId, StopReason, ThinkingLevel};
use pi_runtime::PiRuntime;
use pi_shell::{ShellChunk, ShellRequest, ShellResult};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn agent_message(message: Message) -> AgentMessage {
    AgentMessage::from_message(message).unwrap()
}

pub(super) fn message_entry(message: Message) -> SessionEntry {
    SessionEntry::message(agent_message(message))
}

pub(super) fn text_turn_with_usage(text: &str, total_tokens: u64) -> ScriptedTurn {
    ScriptedTurn::Events(vec![
        StreamEvent::start(ResponseMetadata::new(
            "scripted".into(),
            "test".into(),
            "scripted",
            now_ms().saturating_add(60_000),
        )),
        StreamEvent::TextStart { content_index: 0 },
        StreamEvent::TextDelta {
            content_index: 0,
            delta: text.to_string(),
        },
        StreamEvent::TextEnd {
            content_index: 0,
            text_signature: None,
        },
        StreamEvent::done(
            StopReason::Stop,
            Usage {
                input: total_tokens,
                total_tokens,
                ..Usage::default()
            },
        ),
    ])
}

pub(super) struct PersistMessageEndReplacement;

pub(super) struct FailingAgentSettledPlugin;

pub(super) struct BlockingAgentSettledPlugin {
    pub(super) entered: Arc<tokio::sync::Notify>,
    pub(super) release: Arc<tokio::sync::Notify>,
}

pub(super) struct CountingAgentLifecyclePlugin {
    pub(super) ends: Arc<AtomicUsize>,
    pub(super) settled: Arc<AtomicUsize>,
}

#[pi_contract::plugin]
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

#[pi_contract::plugin]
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

#[pi_contract::plugin]
impl Plugin for CountingAgentLifecyclePlugin {
    fn id(&self) -> PluginId {
        PluginId::new("counting-agent-lifecycle")
    }

    async fn agent_end(
        &self,
        _context: AgentPluginContext,
        _event: pi_contract::AgentEndEvent,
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

#[pi_contract::plugin]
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
                Arc::make_mut(&mut user).content =
                    vec![ContentBlock::Text(TextContent::new("persisted user"))];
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

pub(super) struct ToggleableFailJournal {
    inner: Box<dyn SessionJournal>,
    fail_writes: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl SessionJournal for ToggleableFailJournal {
    fn location(&self) -> &SessionLocation {
        self.inner.location()
    }

    fn is_materialized(&self) -> bool {
        self.inner.is_materialized()
    }

    async fn materialize(
        &mut self,
        header: &SessionHeader,
        mutations: &[SessionMutation],
    ) -> Result<bool, crate::HistoryError> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(crate::HistoryError::Storage(
                "injected write failure".to_string(),
            ));
        }
        self.inner.materialize(header, mutations).await
    }

    async fn append(
        &mut self,
        mutations: &[SessionMutation],
        durability: crate::CommitDurability,
    ) -> Result<(), crate::HistoryError> {
        if self.fail_writes.load(Ordering::Acquire) {
            return Err(crate::HistoryError::Storage(
                "injected write failure".to_string(),
            ));
        }
        self.inner.append(mutations, durability).await
    }

    async fn sync(&mut self) -> Result<(), crate::HistoryError> {
        self.inner.sync().await
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, crate::HistoryError> {
        self.inner.modified_at_ms().await
    }
}

pub(super) async fn fail_toggle_journal(
    repo: &InMemorySessionRepository,
    session_id: &str,
    fail_writes: Arc<std::sync::atomic::AtomicBool>,
) -> Box<dyn SessionJournal> {
    let inner = repo.create(&SessionHeader::new(session_id)).await.unwrap();
    Box::new(ToggleableFailJournal { inner, fail_writes })
}

pub(super) async fn open_repo_store(
    repo: &InMemorySessionRepository,
    locator: &str,
) -> SessionStore {
    SessionStore::from_opened(
        repo.open(locator).await.unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap()
}

pub(super) async fn create_repo_store(
    repo: &InMemorySessionRepository,
    header: SessionHeader,
) -> SessionStore {
    let journal = repo.create(&header).await.unwrap();
    SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap()
}

pub(super) fn scripted_runtime(turns: impl IntoIterator<Item = ScriptedTurn>) -> PiRuntime {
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
pub(super) struct ExpandingCommandPlugin;

pub(super) struct BeforeStartInjectionPlugin;
#[pi_contract::plugin]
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

#[pi_contract::plugin]
impl Plugin for ExpandingCommandPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("expanding-command")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        context.register_command(Arc::new(ExpandingCommand))
    }
}
pub(super) struct ExpandingCommand;

pub(super) struct ExplicitCommandPlugin(pub(super) Arc<AtomicUsize>);
pub(super) struct ExplicitCommand(pub(super) Arc<AtomicUsize>);

#[pi_contract::plugin]
impl Plugin for ExplicitCommandPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("explicit-command")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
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

pub(super) fn explicit_command_runtime(calls: Arc<AtomicUsize>, turn: ScriptedTurn) -> PiRuntime {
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
pub(super) struct FixtureShellExecutor;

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

pub(super) struct LifecyclePlugin {
    pub(super) value: usize,
    pub(super) contexts: Arc<Mutex<Vec<SessionPluginContext>>>,
    pub(super) events: Arc<Mutex<Vec<String>>>,
    pub(super) cancel_tree: bool,
    pub(super) replace_compaction: bool,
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

#[pi_contract::plugin]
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

#[test]
fn runtime_module_does_not_reference_management() {
    use std::path::{Path, PathBuf};

    fn collect_non_test_runtime_sources(dir: &Path, out: &mut Vec<PathBuf>) {
        let mut entries = std::fs::read_dir(dir)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", dir.display()))
            .map(|entry| entry.expect("dir entry"))
            .collect::<Vec<_>>();
        entries.sort_by_key(|entry| entry.path());
        for entry in entries {
            let path = entry.path();
            let file_name = entry.file_name();
            let name = file_name.to_string_lossy();
            if path.is_dir() {
                if name == "tests" {
                    continue;
                }
                collect_non_test_runtime_sources(&path, out);
            } else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
                if name == "tests.rs" || name.ends_with("_tests.rs") {
                    continue;
                }
                out.push(path);
            }
        }
    }

    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let runtime_dir = manifest_dir.join("src/runtime");
    let mut files = Vec::new();
    collect_non_test_runtime_sources(&runtime_dir, &mut files);
    assert!(
        !files.is_empty(),
        "expected non-test Rust sources under {}",
        runtime_dir.display()
    );

    let forbidden = [
        "crate::management",
        "management::",
        "WeakSession",
        "SessionManager",
        "SessionSlot",
        "ManagedOwnerLatch",
    ];

    let mut violations = Vec::new();
    for path in files {
        let content = std::fs::read_to_string(&path)
            .unwrap_or_else(|error| panic!("failed to read {}: {error}", path.display()));
        let relative = path.strip_prefix(&manifest_dir).unwrap_or(&path);
        for (index, line) in content.lines().enumerate() {
            for token in forbidden {
                if line.contains(token) {
                    violations.push(format!(
                        "{}:{} contains `{token}`: {}",
                        relative.display(),
                        index + 1,
                        line.trim()
                    ));
                }
            }
        }
    }

    assert!(
        violations.is_empty(),
        "src/runtime must not reference management types or modules:\n{}",
        violations.join("\n")
    );
}
