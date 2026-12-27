use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pi_agent::AgentOptions;
use pi_coding_tools::find::FindPlugin;
use pi_coding_tools::grep::GrepPlugin;
use pi_coding_tools::ls::LsPlugin;
use pi_coding_tools::read::ReadPlugin;
use pi_contract::{PluginContext, PresentationMode};
use pi_core::{ContentBlock, ModelId, ModelSpec, PluginId, ProviderId, ToolCallId, ToolResult};
use pi_plugin_subagents::{SubagentLoaderOptions, SubagentRuntime, SubagentsPlugin};
use pi_provider_core::{ProviderPlugin, ProviderRegisterContext};
use pi_runtime::PiRuntime;
use pi_session::{
    InMemorySessionRepository, PiPluginContext, PluginContextBinding, PreparedSessionGeneration,
    RepositorySessionFactory, Session, SessionError, SessionGenerationFactory,
    SessionGenerationRequest, SessionManager, SessionOptions, SessionRepository,
};
use pi_test_support::{ScriptedProvider, ScriptedProviderPlugin, ScriptedTurn, raw_json_value};
use pi_workspace::{WorkspaceSpec, workspace_environment};

trait TestCreateSessionOptionsWorkspaceExt: Sized {
    fn with_cwd(self, cwd: impl Into<std::path::PathBuf>)
    -> Result<Self, pi_session::HistoryError>;
}

impl TestCreateSessionOptionsWorkspaceExt for pi_session::CreateSessionOptions {
    fn with_cwd(
        mut self,
        cwd: impl Into<std::path::PathBuf>,
    ) -> Result<Self, pi_session::HistoryError> {
        let cwd = cwd.into();
        let encoded_cwd = pi_workspace::encode_wire_cwd(&cwd)
            .map_err(|e| pi_session::HistoryError::InvalidPayload(e.to_string()))?;
        self.wire_fields.insert(
            pi_workspace::WORKSPACE_WIRE_CWD_KEY.to_string(),
            encoded_cwd,
        );
        Ok(self)
    }
}

use serde_json::{Value, json};

type RecordedRuntimes = Arc<Mutex<std::collections::HashMap<String, PiRuntime>>>;

#[derive(Clone)]
struct TestSession {
    session: Session,
    runtimes: RecordedRuntimes,
}

impl std::ops::Deref for TestSession {
    type Target = Session;
    fn deref(&self) -> &Self::Target {
        &self.session
    }
}

type RecordedProviders = Arc<Mutex<Vec<(usize, Arc<ScriptedProvider>)>>>;

struct TestModelCatalogPlugin;

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for TestModelCatalogPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("test-model-catalog")
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
        let mut model = ModelSpec::new("scripted", "test", "Test", "scripted");
        model.reasoning = true;
        context.register_model(model)
    }
}

#[derive(Clone, Default)]
struct AbortSettlementGate {
    used: Arc<AtomicBool>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[pi_contract::plugin]
impl pi_contract::Plugin for AbortSettlementGate {
    fn id(&self) -> PluginId {
        PluginId::new("abort-settlement-gate")
    }

    async fn agent_settled(
        &self,
        _context: pi_contract::AgentPluginContext,
        event: pi_contract::AgentSettledEvent,
    ) -> Result<(), pi_contract::PluginError> {
        if event.aborted && !self.used.swap(true, Ordering::AcqRel) {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct TestFactory {
    subagents: SubagentRuntime,
    binding: PluginContextBinding,
    providers: RecordedProviders,
    runtimes: RecordedRuntimes,
    root_turns: Vec<ScriptedTurn>,
    child_turns: Vec<ScriptedTurn>,
    agent_paths: Vec<PathBuf>,
    settle_abort: Option<(usize, AbortSettlementGate)>,
    grandchild_turns: Option<Vec<ScriptedTurn>>,
}

impl TestFactory {
    fn new(child_turns: impl IntoIterator<Item = ScriptedTurn>) -> Self {
        Self {
            subagents: SubagentRuntime::default(),
            binding: PluginContextBinding::new(),
            providers: Arc::new(Mutex::new(Vec::new())),
            runtimes: Arc::default(),
            root_turns: Vec::new(),
            child_turns: child_turns.into_iter().collect(),
            agent_paths: Vec::new(),
            settle_abort: None,
            grandchild_turns: None,
        }
    }

    fn with_root_turns(mut self, turns: impl IntoIterator<Item = ScriptedTurn>) -> Self {
        self.root_turns = turns.into_iter().collect();
        self
    }
}

#[async_trait]
impl SessionGenerationFactory for TestFactory {
    fn session_registered(&self, session: &Session) {
        self.binding.bind(session.clone());
    }

    async fn prepare_generation(
        &self,
        request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        let initial_state = request.initial_state;
        let workspace = pi_workspace::decode_workspace_from_header_parts(
            request.header_metadata.as_deref(),
            &request.header_wire_fields,
        )
        .map_err(|error| SessionError::Runtime(error.to_string()))?
        .unwrap_or_else(|| WorkspaceSpec::from_cwd("/"));
        let cwd = workspace.cwd().to_path_buf();
        let depth = request
            .storage_key
            .as_deref()
            .unwrap_or_default()
            .split('/')
            .filter(|component| *component == "isolated")
            .count();
        let turns = if depth == 0 {
            self.root_turns.clone()
        } else if depth > 1 {
            self.grandchild_turns
                .clone()
                .unwrap_or_else(|| self.child_turns.clone())
        } else {
            self.child_turns.clone()
        };
        let provider_plugin = ScriptedProviderPlugin::scripted(turns);
        self.providers
            .lock()
            .unwrap()
            .push((depth, provider_plugin.provider()));
        let plugin_context = Arc::new(PiPluginContext::new(
            PresentationMode::Print,
            self.binding.clone(),
        ));
        let context_access: Arc<dyn PluginContext> = plugin_context.clone();
        let mut loader_options = SubagentLoaderOptions::new(&cwd, &cwd);
        loader_options.additional_paths = self.agent_paths.clone();
        let subagents = SubagentsPlugin::load(self.subagents.clone(), loader_options)
            .map_err(|error| SessionError::Runtime(error.to_string()))?;
        let (provider_id, model_id, thinking_level, active_tools) =
            initial_state.as_ref().map_or_else(
                || {
                    (
                        ProviderId::new("scripted"),
                        ModelId::new("test"),
                        pi_core::ThinkingLevel::Off,
                        [
                            "read",
                            "grep",
                            "find",
                            "ls",
                            "spawn_agent",
                            "send_message",
                            "followup_task",
                            "wait_agent",
                            "interrupt_agent",
                            "list_agents",
                        ]
                        .map(str::to_string)
                        .to_vec(),
                    )
                },
                |state| {
                    (
                        state.model.provider.clone(),
                        state.model.model_id.clone(),
                        state.thinking_level,
                        state.active_tools.clone(),
                    )
                },
            );
        let mut builder = request.generation_overlay.apply_to(PiRuntime::builder());
        if let Some((gate_depth, gate)) = &self.settle_abort
            && *gate_depth == depth
        {
            builder = builder.plugin(gate.clone());
        }
        let runtime = builder
            .env(workspace_environment(workspace))
            .plugin_context(context_access)
            .provider(provider_plugin)
            .provider(TestModelCatalogPlugin)
            .plugin(subagents)
            .plugin(ReadPlugin)
            .plugin(GrepPlugin)
            .plugin(FindPlugin)
            .plugin(LsPlugin)
            .agent_options(AgentOptions {
                provider_id,
                model_id,
                thinking_level,
                active_tools,
                ..AgentOptions::default()
            })
            .build()?;
        let options = SessionOptions::default();
        let captured = runtime.clone();
        let runtimes = Arc::clone(&self.runtimes);
        Ok(PreparedSessionGeneration::new(runtime, options)
            .bind_plugin_context(plugin_context)
            .bind_generation(move |generation| {
                runtimes
                    .lock()
                    .unwrap()
                    .insert(generation.id().to_owned(), captured);
            }))
    }
}

async fn invoke(root: &TestSession, name: &str, input: Value) -> pi_core::ToolResult {
    try_invoke(root, name, input)
        .await
        .unwrap_or_else(|error| panic!("tool {name} failed: {error}"))
}

async fn try_invoke(
    root: &TestSession,
    name: &str,
    input: Value,
) -> Result<pi_core::ToolResult, pi_contract::ToolError> {
    // The fixture retains its composed runtime; production Session exposes no mutable owner.
    let runtime = root
        .runtimes
        .lock()
        .unwrap()
        .get(&root.id())
        .unwrap()
        .clone();
    let tool = runtime
        .agent()
        .runtime()
        .registries()
        .tool(name)
        .unwrap_or_else(|| panic!("missing tool {name}"));
    let (_, signal) = pi_core::AbortHandle::new();
    let context = pi_contract::ToolContext::with_plugin_context(
        signal,
        pi_contract::ContextParts::new(root.plugin_context(pi_contract::PluginContextScope::Base)),
    );
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        tool.execute(
            context,
            ToolCallId::new(format!("test-{name}")),
            raw_json_value(&input),
            pi_contract::ToolUpdateSink::channel().0,
        ),
    )
    .await
    .unwrap_or_else(|_| panic!("tool {name} must settle"))
}

fn tool_text(result: &ToolResult) -> String {
    result
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn tool_details(result: &ToolResult) -> Value {
    serde_json::from_str(result.details.as_ref().unwrap().get()).unwrap()
}

async fn root_in_repo(
    repo: &InMemorySessionRepository,
    factory: TestFactory,
    directory: &tempfile::TempDir,
) -> (SessionManager, TestSession, String) {
    let runtimes = Arc::clone(&factory.runtimes);
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory));
    let root = manager
        .create_session(
            pi_session::CreateSessionOptions::repository()
                .session_id("parent".to_string())
                .with_cwd(directory.path())
                .unwrap(),
        )
        .await
        .unwrap();
    let storage_key = root.location().storage_key().unwrap().to_string();
    (
        manager,
        TestSession {
            session: root,
            runtimes,
        },
        storage_key,
    )
}

async fn root(
    factory: TestFactory,
    directory: &tempfile::TempDir,
) -> (SessionManager, TestSession) {
    let repo = InMemorySessionRepository::new();
    let (manager, session, _) = root_in_repo(&repo, factory, directory).await;
    (manager, session)
}

fn assert_no_desktop_widgets(root: &Session) {
    let document = root.history().load().unwrap();
    assert!(
        document
            .entries
            .iter()
            .all(|entry| { serde_json::to_value(entry).unwrap()["customType"] != "pi.ui.widget" })
    );
}

fn joined_reports(root: &Session) -> Vec<Value> {
    root.history()
        .load()
        .unwrap()
        .entries
        .iter()
        .filter_map(|entry| {
            let value = serde_json::to_value(entry).unwrap();
            if value["type"] == "custom_message" && value["customType"] == "agent_settled" {
                Some(value)
            } else if value["type"] == "message"
                && value["message"]["role"] == "custom"
                && value["message"]["customType"] == "agent_settled"
            {
                Some(value["message"].clone())
            } else {
                None
            }
        })
        .collect()
}

async fn wait_for_agent_state(root: &TestSession, agent_id: &str, expected: &str) -> Value {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let snapshot = invoke(root, "list_agents", json!({})).await;
        if let Some(agent) = tool_details(&snapshot)["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|agent| agent["id"] == agent_id)
            && agent["state"] == expected
        {
            return agent.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "agent {agent_id} did not reach {expected}: {:?}",
            snapshot.details
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn native_commands_preserve_agent_control_without_desktop_state() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root) = root(
        TestFactory::new([
            ScriptedTurn::WaitForAbort,
            ScriptedTurn::Text("follow-up result".into()),
        ]),
        &directory,
    )
    .await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"review task"}),
    )
    .await;
    let id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let started = wait_for_agent_state(&root, &id, "running").await;
    assert_eq!(started["childSessionId"], tool_details(&spawn)["sessionId"]);

    let stopped = root
        .prompt(pi_session::SessionInput::new(format!(
            "/subagents:interrupt {}",
            json!({"target":id}),
        )))
        .await
        .unwrap();
    assert!(matches!(stopped, pi_session::PromptOutcome::Handled));
    invoke(
        &root,
        "wait_agent",
        json!({"targets":[id],"timeoutMs":2000}),
    )
    .await;
    wait_for_agent_state(&root, &id, "interrupted").await;

    let followed_up = root
        .prompt(pi_session::SessionInput::new(format!(
            "/subagents:followup {}",
            json!({"target":id,"task":"continue"}),
        )))
        .await
        .unwrap();
    assert!(matches!(followed_up, pi_session::PromptOutcome::Handled));
    invoke(
        &root,
        "wait_agent",
        json!({"targets":[id],"timeoutMs":2000}),
    )
    .await;
    let completed = wait_for_agent_state(&root, &id, "idle").await;
    assert_eq!(completed["childSessionId"], started["childSessionId"]);
    assert_no_desktop_widgets(&root);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_commands_reject_foreign_agents_and_reload_restores_ownership() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root) = root(
        TestFactory::new([ScriptedTurn::WaitForAbort, ScriptedTurn::WaitForAbort]),
        &directory,
    )
    .await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"wait"}),
    )
    .await;
    let id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let other_journal = InMemorySessionRepository::new()
        .create(&pi_session::SessionHeader::new("other"))
        .await
        .unwrap();
    let other = manager
        .create_session(
            pi_session::CreateSessionOptions::journal(other_journal)
                .session_id("other".to_string())
                .with_cwd(directory.path())
                .unwrap(),
        )
        .await
        .unwrap();
    let error = other
        .prompt(pi_session::SessionInput::new(format!(
            "/subagents:interrupt {}",
            json!({"target":id}),
        )))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("not a direct child"));
    root.reload().await.unwrap();
    let restored = wait_for_agent_state(&root, &id, "interrupted").await;
    assert_eq!(restored["id"], id);
    root.prompt(pi_session::SessionInput::new(format!(
        "/subagents:followup {}",
        json!({"target":id,"task":"continue"}),
    )))
    .await
    .unwrap();
    invoke(&root, "interrupt_agent", json!({"target":id})).await;
    wait_for_agent_state(&root, &id, "interrupted").await;
    assert_no_desktop_widgets(&root);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn spawn_wait_message_and_followup_reuse_one_agent_session() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([
        ScriptedTurn::Text("first review".into()),
        ScriptedTurn::Text("second review".into()),
    ]);
    let providers = factory.providers.clone();
    let (manager, root) = root(factory, &directory).await;

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"review once"}),
    )
    .await;
    let details = tool_details(&spawn);
    let agent_id = details["agentId"].as_str().unwrap().to_string();
    let isolated_session_id = details["isolatedSessionId"].as_str().unwrap().to_string();
    let spawned_session_id = details["sessionId"].as_str().unwrap().to_string();
    assert!(!agent_id.is_empty());
    assert!(!isolated_session_id.is_empty());
    let spawn_text = tool_text(&spawn);
    assert!(spawn_text.contains(&format!("Agent ID: {agent_id}")));
    assert!(spawn_text.contains(&format!("Child session ID: {spawned_session_id}")));

    let first = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"mode":"all","timeoutMs":2000}),
    )
    .await;
    assert_eq!(tool_details(&first)["agents"][0]["state"], "idle");
    assert_eq!(
        tool_details(&first)["agents"][0]["lastReport"]["summary"],
        "first review"
    );
    assert_eq!(
        tool_details(&first)["agents"][0]["lastReport"]["outcome"],
        "succeeded"
    );
    let first_text = tool_text(&first);
    assert!(first_text.contains(&format!("Agent ID: {agent_id}")));
    assert!(first_text.contains(&format!("Child session ID: {spawned_session_id}")));
    assert!(first_text.contains("State: idle"));
    assert!(first_text.contains("Outcome: succeeded"));
    assert!(first_text.contains("Summary: first review"));
    let child_session_id = tool_details(&first)["agents"][0]["childSessionId"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(spawned_session_id, child_session_id);

    let sent = invoke(
        &root,
        "send_message",
        json!({"target":agent_id,"message":"preserve this context"}),
    )
    .await;
    assert_eq!(tool_details(&sent)["acceptedAs"], "mailbox");
    let sent_text = tool_text(&sent);
    assert!(sent_text.contains(&format!("Target: {agent_id}")));
    assert!(sent_text.contains("Delivery: mailbox"));
    let follow = invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"review again"}),
    )
    .await;
    assert_eq!(tool_details(&follow)["started"], true);
    let follow_text = tool_text(&follow);
    assert!(follow_text.contains(&format!("Agent ID: {agent_id}")));
    assert!(follow_text.contains("Follow-up started a new turn"));
    let second = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"mode":"all","timeoutMs":2000}),
    )
    .await;
    assert_eq!(
        tool_details(&second)["agents"][0]["lastReport"]["summary"],
        "second review"
    );
    assert_eq!(
        tool_details(&second)["agents"][0]["childSessionId"],
        child_session_id
    );
    let child_provider = providers
        .lock()
        .unwrap()
        .iter()
        .find(|(depth, _)| *depth == 1)
        .unwrap()
        .1
        .clone();
    assert_eq!(child_provider.requests().len(), 2);
    assert!(
        format!("{:?}", child_provider.requests()[1].messages).contains("preserve this context")
    );

    let list = invoke(&root, "list_agents", json!({})).await;
    assert_eq!(tool_details(&list)["agents"].as_array().unwrap().len(), 1);
    let list_text = tool_text(&list);
    assert!(list_text.contains(&format!("Agent ID: {agent_id}")));
    assert!(list_text.contains(&format!("Child session ID: {child_session_id}")));
    assert!(list_text.contains("State: idle"));
    assert!(list_text.contains("Summary: second review"));
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn child_message_sent_before_parent_wait_is_not_lost() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([ScriptedTurn::WaitForAbort])
        .with_root_turns([ScriptedTurn::WaitForAbort]);
    let providers = Arc::clone(&factory.providers);
    let (manager, root) = root(factory, &directory).await;

    let running_root = root.session.clone();
    let root_turn = tokio::spawn(async move { running_root.prompt("hold parent open").await });
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    while !root.snapshot().agent.is_running
        || !providers
            .lock()
            .unwrap()
            .iter()
            .any(|(depth, provider)| *depth == 0 && !provider.requests().is_empty())
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "parent turn did not start"
        );
        tokio::task::yield_now().await;
    }

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"hold child open","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let child_session_id = tool_details(&spawn)["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let child = manager
        .sessions()
        .into_iter()
        .find(|session| session.id() == child_session_id)
        .expect("spawned child session");

    let sent = invoke(
        &TestSession {
            session: child.clone(),
            runtimes: Arc::clone(&root.runtimes),
        },
        "send_message",
        json!({"target":"parent","message":"CHILD_READY"}),
    )
    .await;
    let event_id = tool_details(&sent)["eventRecordId"]
        .as_str()
        .unwrap()
        .to_string();
    let event_seq = tool_details(&sent)["eventRecordSeq"].as_u64().unwrap();

    // This deliberately begins after send_message has returned. The old
    // process-local waiter split routed the message away from wait_agent and
    // timed out here.
    let waited = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"mode":"any","timeoutMs":200}),
    )
    .await;
    let details = tool_details(&waited);
    assert!(format!("{:?}", waited.content).contains("CHILD_READY"));
    assert_eq!(details["state"], "ready");
    assert_eq!(details["messages"][0]["id"], event_id);
    assert_eq!(details["messages"][0]["sequence"], event_seq);
    assert_eq!(details["messages"][0]["from"], agent_id);
    assert_eq!(details["messages"][0]["message"], "CHILD_READY");
    let repeated = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"mode":"any","timeoutMs":0}),
    )
    .await;
    assert_eq!(tool_details(&repeated)["timedOut"], true);

    let record = root
        .history()
        .load()
        .unwrap()
        .entries
        .into_iter()
        .find(|record| record.id == event_id)
        .expect("durable collaboration event");
    let record = serde_json::to_value(record).unwrap();
    assert_eq!(record["seq"], event_seq);
    assert_eq!(record["customType"], "pi.subagents.event");
    assert_eq!(record["data"]["kind"], "message");
    assert_eq!(record["data"]["recipientSessionId"], root.id());

    invoke(&root, "interrupt_agent", json!({"target":agent_id})).await;
    root.abort();
    root_turn.await.unwrap().unwrap();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn child_message_to_an_idle_parent_is_durable_before_projection() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([ScriptedTurn::WaitForAbort])
        .with_root_turns([ScriptedTurn::WaitForAbort]);
    let (manager, root) = root(factory, &directory).await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"hold child open","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let child_session_id = tool_details(&spawn)["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let child = manager
        .sessions()
        .into_iter()
        .find(|session| session.id() == child_session_id)
        .expect("spawned child session");

    assert!(!root.snapshot().agent.is_running);
    let sent = invoke(
        &TestSession {
            session: child.clone(),
            runtimes: Arc::clone(&root.runtimes),
        },
        "send_message",
        json!({"target":"parent","message":"WAKE_IDLE_PARENT"}),
    )
    .await;
    let event_id = tool_details(&sent)["eventRecordId"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(
        root.history()
            .load()
            .unwrap()
            .entries
            .iter()
            .any(|record| record.id == event_id)
    );

    invoke(&root, "interrupt_agent", json!({"target":agent_id})).await;
    root.abort();
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn parent_message_sent_before_child_wait_is_not_lost() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root) = root(TestFactory::new([ScriptedTurn::WaitForAbort]), &directory).await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"hold child open","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let child_session_id = tool_details(&spawn)["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let child = manager
        .sessions()
        .into_iter()
        .find(|session| session.id() == child_session_id)
        .expect("spawned child session");

    let sent = invoke(
        &root,
        "send_message",
        json!({"target":agent_id,"message":"PARENT_READY"}),
    )
    .await;
    let event_id = tool_details(&sent)["eventRecordId"]
        .as_str()
        .unwrap()
        .to_string();

    let waited = invoke(
        &TestSession {
            session: child.clone(),
            runtimes: Arc::clone(&root.runtimes),
        },
        "wait_agent",
        json!({"targets":["parent"],"mode":"any","timeoutMs":200}),
    )
    .await;
    let details = tool_details(&waited);
    assert!(format!("{:?}", waited.content).contains("PARENT_READY"));
    assert_eq!(details["state"], "ready");
    assert_eq!(details["messages"][0]["id"], event_id);
    assert_eq!(details["messages"][0]["from"], "parent");
    assert_eq!(details["messages"][0]["message"], "PARENT_READY");

    invoke(&root, "interrupt_agent", json!({"target":agent_id})).await;
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupt_stops_only_the_active_turn_and_agent_remains_reusable() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([
        ScriptedTurn::WaitForAbort,
        ScriptedTurn::WaitForAbort,
        ScriptedTurn::Text("recovered follow-up".into()),
    ]);
    let (manager, root) = root(factory, &directory).await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"wait"}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    let sent = invoke(
        &root,
        "send_message",
        json!({"target":agent_id,"message":"steer while active"}),
    )
    .await;
    assert_eq!(tool_details(&sent)["acceptedAs"], "steer");
    let cancellation = invoke(&root, "interrupt_agent", json!({"target":agent_id})).await;
    assert!(tool_text(&cancellation).contains(&format!("Agent ID: {agent_id}")));
    let interrupted = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"timeoutMs":2000}),
    )
    .await;
    assert_eq!(
        tool_details(&interrupted)["agents"][0]["state"],
        "interrupted"
    );
    assert!(tool_text(&interrupted).contains("State: interrupted"));

    let follow = invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"continue"}),
    )
    .await;
    assert_eq!(tool_details(&follow)["started"], true);
    let followup_message = invoke(
        &root,
        "send_message",
        json!({"target":agent_id,"message":"steer the follow-up"}),
    )
    .await;
    assert_eq!(tool_details(&followup_message)["acceptedAs"], "steer");
    invoke(&root, "interrupt_agent", json!({"target":agent_id})).await;
    let second_interrupted = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"timeoutMs":2000}),
    )
    .await;
    assert_eq!(
        tool_details(&second_interrupted)["agents"][0]["state"],
        "interrupted"
    );
    let final_follow = invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"finish"}),
    )
    .await;
    assert_eq!(tool_details(&final_follow)["started"], true);
    let recovered = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"timeoutMs":2000}),
    )
    .await;
    assert_eq!(tool_details(&recovered)["agents"][0]["state"], "idle");
    assert_eq!(
        tool_details(&recovered)["agents"][0]["lastReport"]["summary"],
        "recovered follow-up"
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn wait_any_is_a_race_and_wait_all_is_a_barrier() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root) = root(TestFactory::new([ScriptedTurn::WaitForAbort]), &directory).await;
    let (left, right) = tokio::join!(
        invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":"left"}),
        ),
        invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":"right"}),
        )
    );
    let left_id = tool_details(&left)["agentId"].as_str().unwrap().to_string();
    let right_id = tool_details(&right)["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    invoke(&root, "interrupt_agent", json!({"target":left_id})).await;
    let raced = invoke(
        &root,
        "wait_agent",
        json!({"targets":[left_id,right_id],"mode":"any","timeoutMs":2000}),
    )
    .await;
    assert_eq!(tool_details(&raced)["state"], "ready");
    let states = tool_details(&raced)["agents"]
        .as_array()
        .unwrap()
        .iter()
        .map(|agent| agent["state"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert!(states.iter().any(|state| state == "interrupted"));
    assert!(states.iter().any(|state| state == "running"));

    invoke(&root, "interrupt_agent", json!({"target":right_id})).await;
    let barrier = invoke(
        &root,
        "wait_agent",
        json!({"targets":[left_id,right_id],"mode":"all","timeoutMs":2000}),
    )
    .await;
    assert_eq!(tool_details(&barrier)["state"], "ready");
    assert!(
        tool_details(&barrier)["agents"]
            .as_array()
            .unwrap()
            .iter()
            .all(|agent| agent["state"] == "interrupted")
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn completed_reports_are_bounded_before_entering_the_parent_context() {
    let directory = tempfile::tempdir().unwrap();
    let result = "result-".repeat(4_000);
    let (manager, root) = root(
        TestFactory::new([ScriptedTurn::Text(result.clone())]),
        &directory,
    )
    .await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"return a large report"}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    let completed = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"mode":"all","timeoutMs":2000}),
    )
    .await;
    let report = &tool_details(&completed)["agents"][0]["lastReport"];
    let summary = report["summary"].as_str().unwrap();
    assert_eq!(report["truncated"], true);
    assert!(summary.ends_with('…'));
    assert!(summary.len() < result.len());
    assert!(summary.len() <= 16 * 1024);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn profile_without_model_or_thinking_inherits_the_parent_selection() {
    let directory = tempfile::tempdir().unwrap();
    let agent_root = directory.path().join("agents");
    std::fs::create_dir_all(&agent_root).unwrap();
    std::fs::write(
        agent_root.join("inherited.md"),
        "---\nname: inherited\ndescription: Profile with no runtime selection\ntools: read\n---\nComplete the task.",
    )
    .unwrap();
    let mut factory = TestFactory::new([ScriptedTurn::Text("done".into())]);
    factory.agent_paths.push(agent_root);
    let (manager, root) = root(factory, &directory).await;
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({
            "agent":"inherited",
            "task":"inherit the current runtime selection",
            "detached":true
        }),
    )
    .await;
    let child_session_id = tool_details(&spawn)["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let child = manager
        .sessions()
        .into_iter()
        .find(|session| session.id() == child_session_id)
        .expect("spawned child session");
    let agent = child.snapshot().agent;
    assert_eq!(
        (agent.provider_id, agent.model_id),
        (ProviderId::new("scripted"), ModelId::new("test"))
    );
    assert_eq!(agent.thinking_level, pi_core::ThinkingLevel::Off);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn spawn_fork_turns_keeps_only_the_requested_recent_parent_turns() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([ScriptedTurn::Text("child result".into())]).with_root_turns([
        ScriptedTurn::Text("answer one".into()),
        ScriptedTurn::Text("answer two".into()),
        ScriptedTurn::Text("answer three".into()),
    ]);
    let providers = Arc::clone(&factory.providers);
    let (manager, root) = root(factory, &directory).await;
    root.prompt("user one").await.unwrap();
    root.prompt("user two").await.unwrap();
    root.prompt("user three").await.unwrap();

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({
            "agent":"reviewer",
            "task":"use recent context",
            "fork_turns":"2",
            "detached":true
        }),
    )
    .await;
    let id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    wait_for_agent_state(&root, &id, "idle").await;

    let child_request = providers
        .lock()
        .unwrap()
        .iter()
        .filter(|(depth, _)| *depth == 1)
        .find_map(|(_, provider)| provider.requests().into_iter().next())
        .expect("child provider request");
    let messages = serde_json::to_string(&child_request.messages).unwrap();
    assert!(!messages.contains("user one"));
    assert!(!messages.contains("answer one"));
    assert!(messages.contains("user two"));
    assert!(messages.contains("answer two"));
    assert!(messages.contains("user three"));
    assert!(messages.contains("answer three"));
    assert!(messages.contains("use recent context"));
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn completed_reports_join_the_parent_context_unless_detached() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root) = root(
        TestFactory::new([
            ScriptedTurn::Text("joined result".into()),
            ScriptedTurn::Text("detached result".into()),
        ]),
        &directory,
    )
    .await;
    let joined = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"join this result"}),
    )
    .await;
    let joined_id = tool_details(&joined)["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let reports = joined_reports(&root);
        if let Some(report) = reports.first() {
            assert_eq!(report["details"]["agentId"], joined_id);
            assert_eq!(report["details"]["report"]["summary"], "joined result");
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "completed report did not join the parent context: agents={:?}, entries={:?}",
            invoke(&root, "list_agents", json!({})).await.details,
            root.history().load().unwrap().entries
        );
        tokio::task::yield_now().await;
    }

    let detached = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"do not join this result","detached":true}),
    )
    .await;
    let detached_id = tool_details(&detached)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let snapshot = invoke(&root, "list_agents", json!({})).await;
        let snapshot_details = tool_details(&snapshot);
        let detached = snapshot_details["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|agent| agent["id"] == detached_id)
            .unwrap();
        if detached["state"] == "idle" {
            assert_eq!(detached["detached"], true);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "detached agent did not settle"
        );
        tokio::task::yield_now().await;
    }
    tokio::task::yield_now().await;
    assert_eq!(joined_reports(&root).len(), 1);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn launches_over_the_root_concurrency_limit_queue_and_start_fifo() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root) = root(TestFactory::new([ScriptedTurn::WaitForAbort]), &directory).await;
    let mut ids = Vec::new();
    for index in 0..10 {
        let spawn = invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":format!("task {index}")}),
        )
        .await;
        ids.push(
            tool_details(&spawn)["agentId"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    let snapshot = invoke(&root, "list_agents", json!({})).await;
    assert_eq!(tool_details(&snapshot)["agents"][8]["state"], "queued");
    assert_eq!(tool_details(&snapshot)["agents"][9]["state"], "queued");

    invoke(&root, "interrupt_agent", json!({"target":ids[0]})).await;
    invoke(
        &root,
        "wait_agent",
        json!({"targets":[ids[0]],"mode":"all","timeoutMs":2000}),
    )
    .await;

    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let snapshot = invoke(&root, "list_agents", json!({})).await;
        if tool_details(&snapshot)["agents"][8]["state"] == "running"
            && tool_details(&snapshot)["agents"][9]["state"] == "queued"
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "queued agent did not start"
        );
        tokio::task::yield_now().await;
    }

    invoke(&root, "interrupt_agent", json!({"target":ids[1]})).await;
    invoke(
        &root,
        "wait_agent",
        json!({"targets":[ids[1]],"mode":"all","timeoutMs":2000}),
    )
    .await;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let snapshot = invoke(&root, "list_agents", json!({})).await;
        if tool_details(&snapshot)["agents"][9]["state"] == "running" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "second queued agent did not start in FIFO order"
        );
        tokio::task::yield_now().await;
    }

    for id in &ids[2..] {
        invoke(&root, "interrupt_agent", json!({"target":id})).await;
    }
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn process_restart_reattaches_completed_agent_for_a_new_turn() {
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let (manager, root, parent_key) = root_in_repo(
        &repo,
        TestFactory::new([ScriptedTurn::Text("before restart".into())]),
        &directory,
    )
    .await;
    root.prompt("initialize persisted parent").await.unwrap();
    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"finish once","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let child_session_id = tool_details(&spawn)["sessionId"]
        .as_str()
        .unwrap()
        .to_string();
    let first = invoke(
        &root,
        "wait_agent",
        json!({"targets":[agent_id],"mode":"all","timeoutMs":2000}),
    )
    .await;
    assert_eq!(
        tool_details(&first)["agents"][0]["lastReport"]["summary"],
        "before restart"
    );
    manager.shutdown().await.unwrap();
    drop(root);

    let factory = TestFactory::new([ScriptedTurn::Text("after restart".into())]);
    let providers = factory.providers.clone();
    let runtimes = Arc::clone(&factory.runtimes);
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory));
    let root = TestSession {
        session: manager
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes,
    };
    let restored = wait_for_agent_state(&root, &agent_id, "idle").await;
    assert_eq!(restored["childSessionId"], child_session_id);
    assert_eq!(restored["lastReport"]["summary"], "before restart");
    assert_eq!(
        providers
            .lock()
            .unwrap()
            .iter()
            .filter(|(depth, _)| *depth > 0)
            .map(|(_, provider)| provider.requests().len())
            .sum::<usize>(),
        0,
        "reattaching an idle child must not start a provider turn"
    );

    invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"continue safely"}),
    )
    .await;
    let completed = wait_for_agent_state(&root, &agent_id, "idle").await;
    assert_eq!(completed["childSessionId"], child_session_id);
    assert_eq!(completed["lastReport"]["summary"], "after restart");
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn process_restart_interrupts_running_turn_but_replays_queued_launches_only() {
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let (manager, root, parent_key) = root_in_repo(
        &repo,
        TestFactory::new([ScriptedTurn::WaitForAbort]),
        &directory,
    )
    .await;
    root.prompt("initialize persisted parent").await.unwrap();
    let mut ids = Vec::new();
    for index in 0..9 {
        let spawn = invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":format!("restart task {index}"),"detached":true}),
        )
        .await;
        ids.push(
            tool_details(&spawn)["agentId"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    let before = invoke(&root, "list_agents", json!({})).await;
    assert_eq!(tool_details(&before)["agents"][0]["state"], "running");
    assert_eq!(tool_details(&before)["agents"][8]["state"], "queued");

    // Drop without lifecycle shutdown to leave the last durable running/queued
    // checkpoints exactly as a terminated process would.
    drop(root);
    drop(manager);
    tokio::task::yield_now().await;

    let factory = TestFactory::new([ScriptedTurn::Text("recovered queued task".into())]);
    let providers = factory.providers.clone();
    let runtimes = Arc::clone(&factory.runtimes);
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory));
    let root = TestSession {
        session: manager
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes,
    };
    let interrupted = wait_for_agent_state(&root, &ids[0], "interrupted").await;
    assert_eq!(interrupted["lastReport"]["outcome"], "interrupted");
    assert!(
        interrupted["lastReport"]["summary"]
            .as_str()
            .unwrap()
            .contains("No tool call was replayed")
    );
    let queued = wait_for_agent_state(&root, &ids[8], "idle").await;
    assert_eq!(queued["lastReport"]["summary"], "recovered queued task");
    assert_eq!(
        providers
            .lock()
            .unwrap()
            .iter()
            .filter(|(depth, _)| *depth > 0)
            .map(|(_, provider)| provider.requests().len())
            .sum::<usize>(),
        1,
        "only the never-started queued launch may execute after restart"
    );
    manager.shutdown().await.unwrap();
}

#[test]
fn old_workflow_and_supervisor_tools_are_not_registered() {
    let runtime = PiRuntime::builder()
        .plugin(SubagentsPlugin::default())
        .build()
        .unwrap();
    for old in [
        "subagent",
        "subagent_workflow",
        "contact_supervisor",
        "subagent_supervisor",
        "bg_wait",
    ] {
        assert!(
            runtime.tool_specs().iter().all(|tool| tool.name != old),
            "{old}"
        );
    }
}

#[tokio::test]
async fn followup_task_preserves_narrowed_child_skills_across_turns_and_restart() {
    use pi_plugin_skills::{SkillLoaderOptions, SkillsPlugin};
    use pi_plugin_subagents::SubagentSkillPromptProjector;

    #[derive(Clone)]
    struct SkillTestFactory {
        subagents: SubagentRuntime,
        binding: PluginContextBinding,
        providers: RecordedProviders,
        runtimes: RecordedRuntimes,
        agent_dir: PathBuf,
        turns_by_call: Arc<Mutex<Vec<ScriptedTurn>>>,
    }

    #[async_trait]
    impl SessionGenerationFactory for SkillTestFactory {
        fn session_registered(&self, session: &Session) {
            self.binding.bind(session.clone());
        }

        async fn prepare_generation(
            &self,
            request: SessionGenerationRequest,
        ) -> Result<PreparedSessionGeneration, SessionError> {
            let initial_state = request.initial_state;
            let workspace = pi_workspace::decode_workspace_from_header_parts(
                request.header_metadata.as_deref(),
                &request.header_wire_fields,
            )
            .map_err(|error| SessionError::Runtime(error.to_string()))?
            .unwrap_or_else(|| WorkspaceSpec::from_cwd(&self.agent_dir));
            let cwd = workspace.cwd().to_path_buf();
            let depth = request
                .storage_key
                .as_deref()
                .unwrap_or_default()
                .split('/')
                .filter(|component| *component == "isolated")
                .count();
            let turns = if depth == 0 {
                vec![ScriptedTurn::Text("parent".into())]
            } else {
                self.turns_by_call.lock().unwrap().clone()
            };
            let provider_plugin = ScriptedProviderPlugin::scripted(turns);
            self.providers
                .lock()
                .unwrap()
                .push((depth, provider_plugin.provider()));
            let plugin_context = Arc::new(PiPluginContext::new(
                PresentationMode::Print,
                self.binding.clone(),
            ));
            let context_access: Arc<dyn PluginContext> = plugin_context.clone();
            let loader_options = SubagentLoaderOptions::new(&cwd, &self.agent_dir);
            let subagents = SubagentsPlugin::load(self.subagents.clone(), loader_options)
                .map_err(|error| SessionError::Runtime(error.to_string()))?;
            let mut skill_options = SkillLoaderOptions::new(&cwd, &self.agent_dir);
            skill_options.include_defaults = false;
            let skills = SkillsPlugin::load_with_prompt_projector(
                skill_options,
                Arc::new(SubagentSkillPromptProjector::new(self.subagents.clone())),
            );
            let (provider_id, model_id, thinking_level, active_tools) =
                initial_state.as_ref().map_or_else(
                    || {
                        (
                            ProviderId::new("scripted"),
                            ModelId::new("test"),
                            pi_core::ThinkingLevel::Off,
                            vec![
                                "read".to_string(),
                                "grep".to_string(),
                                "spawn_agent".to_string(),
                                "followup_task".to_string(),
                                "wait_agent".to_string(),
                                "list_agents".to_string(),
                            ],
                        )
                    },
                    |state| {
                        (
                            state.model.provider.clone(),
                            state.model.model_id.clone(),
                            state.thinking_level,
                            state.active_tools.clone(),
                        )
                    },
                );
            let runtime = request
                .generation_overlay
                .apply_to(PiRuntime::builder())
                .env(workspace_environment(workspace))
                .plugin_context(context_access)
                .provider(provider_plugin)
                .provider(TestModelCatalogPlugin)
                .plugin(skills)
                .plugin(subagents)
                .plugin(ReadPlugin)
                .plugin(GrepPlugin)
                .system_prompt(pi_runtime::SystemPrompt::Final(
                    "You are a coding assistant.\n\n<cwd>\n/repo\n</cwd>".into(),
                ))
                .agent_options(AgentOptions {
                    provider_id,
                    model_id,
                    thinking_level,
                    active_tools,
                    ..AgentOptions::default()
                })
                .build()?;
            let captured = runtime.clone();
            let runtimes = Arc::clone(&self.runtimes);
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(plugin_context)
                    .bind_generation(move |generation| {
                        runtimes
                            .lock()
                            .unwrap()
                            .insert(generation.id().to_owned(), captured);
                    }),
            )
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let parent_skill_dir = agent_dir.join("skills/parent-only-skill");
    std::fs::create_dir_all(&parent_skill_dir).unwrap();
    std::fs::write(
        parent_skill_dir.join("SKILL.md"),
        "---\nname: parent-only-skill\ndescription: Parent global skill\n---\nParent body.",
    )
    .unwrap();
    let private_skill_dir = directory.path().join("private-skills/child-private-skill");
    std::fs::create_dir_all(&private_skill_dir).unwrap();
    std::fs::write(
        private_skill_dir.join("SKILL.md"),
        "---\nname: child-private-skill\ndescription: Child private skill\n---\nChild body.",
    )
    .unwrap();
    let agents_dir = agent_dir.join("agents");
    std::fs::create_dir_all(&agents_dir).unwrap();
    std::fs::write(
        agents_dir.join("specialist.md"),
        format!(
            "---\nname: specialist\ndescription: Narrow skill child\ntools: read, grep\ninheritSkills: false\nskills: child-private-skill\nskillPath: {}\n---\nUse your narrow skill.",
            directory.path().join("private-skills").display()
        ),
    )
    .unwrap();

    let repo = InMemorySessionRepository::new();
    let factory = SkillTestFactory {
        subagents: SubagentRuntime::default(),
        binding: PluginContextBinding::new(),
        providers: Arc::default(),
        runtimes: Arc::default(),
        agent_dir: agent_dir.clone(),
        turns_by_call: Arc::new(Mutex::new(vec![
            ScriptedTurn::Text("turn one".into()),
            ScriptedTurn::Text("turn two".into()),
        ])),
    };
    let providers = Arc::clone(&factory.providers);
    let runtimes = Arc::clone(&factory.runtimes);
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory));
    let root = TestSession {
        session: manager
            .create_session(
                pi_session::CreateSessionOptions::repository()
                    .session_id("skill-parent".to_string())
                    .with_cwd(directory.path())
                    .unwrap(),
            )
            .await
            .unwrap(),
        runtimes,
    };
    let parent_key = root.location().storage_key().unwrap().to_string();
    root.prompt("initialize persisted parent").await.unwrap();

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"specialist","task":"first check","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    wait_for_agent_state(&root, &agent_id, "idle").await;

    invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"second check"}),
    )
    .await;
    wait_for_agent_state(&root, &agent_id, "idle").await;

    let child_prompts_before_restart: Vec<String> = providers
        .lock()
        .unwrap()
        .iter()
        .filter(|(depth, _)| *depth > 0)
        .flat_map(|(_, provider)| {
            provider
                .requests()
                .into_iter()
                .map(|request| request.system_prompt)
        })
        .collect();
    assert_eq!(child_prompts_before_restart.len(), 2);
    for prompt in &child_prompts_before_restart {
        assert!(!prompt.contains("parent-only-skill"), "{prompt}");
        assert!(prompt.contains("child-private-skill"), "{prompt}");
        assert!(prompt.contains("<cwd>\n/repo\n</cwd>"), "{prompt}");
    }
    assert_eq!(
        child_prompts_before_restart[0],
        child_prompts_before_restart[1]
    );

    manager.shutdown().await.unwrap();
    drop(root);

    let restart_factory = SkillTestFactory {
        subagents: SubagentRuntime::default(),
        binding: PluginContextBinding::new(),
        providers: Arc::default(),
        runtimes: Arc::default(),
        agent_dir,
        turns_by_call: Arc::new(Mutex::new(vec![ScriptedTurn::Text("turn three".into())])),
    };
    let restart_providers = Arc::clone(&restart_factory.providers);
    let restart_runtimes = Arc::clone(&restart_factory.runtimes);
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), restart_factory));
    let root = TestSession {
        session: manager
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes: restart_runtimes,
    };
    wait_for_agent_state(&root, &agent_id, "idle").await;
    invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"third check after restart"}),
    )
    .await;
    wait_for_agent_state(&root, &agent_id, "idle").await;

    let child_prompts_after_restart: Vec<String> = restart_providers
        .lock()
        .unwrap()
        .iter()
        .filter(|(depth, _)| *depth > 0)
        .flat_map(|(_, provider)| {
            provider
                .requests()
                .into_iter()
                .map(|request| request.system_prompt)
        })
        .collect();
    assert_eq!(child_prompts_after_restart.len(), 1);
    assert_eq!(
        child_prompts_after_restart[0],
        child_prompts_before_restart[0]
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn v2_checkpoints_omit_repeated_profile_bodies_and_read_legacy_v1_checkpoints() {
    let directory = tempfile::tempdir().unwrap();
    let (manager, root_session) = root(
        TestFactory::new([
            ScriptedTurn::Text("first done".into()),
            ScriptedTurn::Text("second done".into()),
        ]),
        &directory,
    )
    .await;
    root_session
        .prompt("initialize persisted parent")
        .await
        .unwrap();
    let spawn = invoke(
        &root_session,
        "spawn_agent",
        json!({"agent":"reviewer","task":"inspect once","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    wait_for_agent_state(&root_session, &agent_id, "idle").await;
    invoke(
        &root_session,
        "followup_task",
        json!({"target":agent_id,"task":"inspect twice"}),
    )
    .await;
    wait_for_agent_state(&root_session, &agent_id, "idle").await;

    let checkpoints: Vec<Value> = root_session
        .history()
        .load()
        .unwrap()
        .entries
        .into_iter()
        .filter_map(|record| {
            let value = serde_json::to_value(record).ok()?;
            (value.get("customType").and_then(Value::as_str) == Some("pi.subagents.agent"))
                .then(|| value["data"].clone())
        })
        .collect();
    assert!(checkpoints.len() >= 4);
    assert_eq!(checkpoints[0]["version"], 2);
    assert_eq!(checkpoints[0]["kind"], "init");
    assert!(checkpoints[0]["agent"]["profile"]["instructions"].is_string());
    let init_bytes = serde_json::to_string(&checkpoints[0]).unwrap().len();
    for update in &checkpoints[1..] {
        assert_eq!(update["version"], 2);
        assert_eq!(update["kind"], "update");
        assert!(update.get("agent").is_none());
        assert!(update["patch"].get("profile").is_none());
        let update_bytes = serde_json::to_string(update).unwrap().len();
        assert!(
            update_bytes < init_bytes / 2,
            "expected slim delta ({update_bytes} bytes vs init {init_bytes} bytes)"
        );
    }
    let init_agent = checkpoints[0]["agent"].clone();
    manager.shutdown().await.unwrap();
    drop(root_session);

    // Verify legacy v1 full-snapshot checkpoints remain readable across restart.
    let legacy_dir = tempfile::tempdir().unwrap();
    let legacy_repo = InMemorySessionRepository::new();
    let (legacy_manager, legacy_root, _) = root_in_repo(
        &legacy_repo,
        TestFactory::new([ScriptedTurn::Text("unused".into())]),
        &legacy_dir,
    )
    .await;
    let legacy_session = legacy_manager
        .create_session(
            pi_session::CreateSessionOptions::repository()
                .session_id("legacy-v1".to_string())
                .with_cwd(legacy_dir.path())
                .unwrap(),
        )
        .await
        .unwrap();
    let legacy_key = legacy_session.location().storage_key().unwrap().to_string();
    legacy_session
        .prompt("materialize legacy root")
        .await
        .unwrap();
    let mut v1_agent = init_agent;
    v1_agent["id"] = json!("legacy-agent-1");
    v1_agent["rootSessionId"] = json!(legacy_session.id());
    v1_agent["parentSessionId"] = json!(legacy_session.id());
    v1_agent["childSessionId"] = Value::Null;
    v1_agent["childPath"] = Value::Null;
    v1_agent["state"] = json!("idle");
    v1_agent["task"] = json!("legacy task");
    v1_agent["lastReport"] = json!({
        "turnId": "legacy-turn",
        "outcome": "succeeded",
        "summary": "legacy v1 summary",
        "truncated": false,
        "usage": {
            "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
            "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
        }
    });
    legacy_session
        .navigation()
        .append_custom_record(
            "pi.subagents.agent",
            Some(raw_json_value(&json!({
                "version": 1,
                "rootSessionId": legacy_session.id(),
                "agentId": "legacy-agent-1",
                "agent": v1_agent,
            }))),
        )
        .await
        .unwrap();
    drop(legacy_root);
    legacy_manager.shutdown().await.unwrap();

    let reopen_factory = TestFactory::new([ScriptedTurn::Text("after v1".into())]);
    let reopen_runtimes = Arc::clone(&reopen_factory.runtimes);
    let reopen_manager = SessionManager::new(RepositorySessionFactory::new(
        legacy_repo.clone(),
        reopen_factory,
    ));
    let reopened = TestSession {
        session: reopen_manager
            .open_session(&legacy_key, Default::default())
            .await
            .unwrap(),
        runtimes: reopen_runtimes,
    };
    let recovered = wait_for_agent_state(&reopened, "legacy-agent-1", "idle").await;
    assert_eq!(recovered["lastReport"]["summary"], "legacy v1 summary");
    reopen_manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn pause_and_resume_agent_covers_queued_and_running_safepoint_and_interrupt() {
    let directory = tempfile::tempdir().unwrap();
    let sample_file = directory.path().join("notes.txt");
    std::fs::write(&sample_file, "hello from disk\n").unwrap();

    // Test 1: Queued agent can be paused immediately, surfaced by wait_agent, and resumed.
    let (manager, root1) = root(
        TestFactory::new([
            ScriptedTurn::WaitForAbort,
            ScriptedTurn::Text("resumed queued".into()),
        ]),
        &directory,
    )
    .await;
    let mut ids = Vec::new();
    for index in 0..9 {
        let spawn = invoke(
            &root1,
            "spawn_agent",
            json!({"agent":"reviewer","task":format!("slot task {index}"),"detached":true}),
        )
        .await;
        ids.push(
            tool_details(&spawn)["agentId"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    let queued_id = ids[8].clone();
    let paused = invoke(
        &root1,
        "pause_agent",
        json!({"target":queued_id,"reason":"wait for foreground edits"}),
    )
    .await;
    assert_eq!(tool_details(&paused)["agent"]["state"], "suspended");
    assert_eq!(
        tool_details(&paused)["agent"]["suspendReason"]["summary"],
        "wait for foreground edits"
    );

    // wait_agent returns immediately for a suspended child instead of blocking until timeout.
    let waited = invoke(
        &root1,
        "wait_agent",
        json!({"targets":[queued_id],"mode":"all","timeoutMs":500}),
    )
    .await;
    assert_eq!(tool_details(&waited)["agents"][0]["state"], "suspended");

    // Activity snapshot is in-flight but NOT spinning.
    let paused_activity = root1
        .snapshot()
        .activities
        .into_iter()
        .find(|a| a.id.as_str() == queued_id)
        .expect("paused activity published");
    assert_eq!(
        paused_activity.status,
        pi_contract::ActivityStatus::Suspended
    );
    assert!(paused_activity.status.is_in_flight());
    assert!(!paused_activity.status.is_spinning());

    // Interrupting a suspended child settles it cleanly to interrupted.
    let interrupted = invoke(&root1, "interrupt_agent", json!({"target":queued_id})).await;
    assert_eq!(tool_details(&interrupted)["agent"]["state"], "interrupted");
    manager.shutdown().await.unwrap();

    // Test 2: Running child paused via /subagents:suspend stops at safepoint and /subagents:resume continues in place.
    let child_turns = vec![
        ScriptedTurn::ToolCalls(vec![pi_core::ToolCall::new(
            "call-wait-parent",
            "wait_agent",
            raw_json_value(&json!({"targets":["parent"],"mode":"any","timeoutMs":5000})),
        )]),
        ScriptedTurn::Text("resumed after tool safepoint".into()),
    ];
    let (manager2, root2) = root(TestFactory::new(child_turns), &directory).await;
    let spawn = invoke(
        &root2,
        "spawn_agent",
        json!({"agent":"reviewer","task":"wait for parent signal","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait until the child is actively running its `wait_agent` tool call.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let active = root2
            .snapshot()
            .activities
            .into_iter()
            .find(|a| a.id.as_str() == agent_id);
        if active.as_ref().is_some_and(|a| {
            a.status == pi_contract::ActivityStatus::Running
                && a.status_bar_label
                    .as_deref()
                    .is_some_and(|label| label.contains("wait_agent"))
        }) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for child wait_agent tool to start"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }

    root2
        .prompt(format!(
            r#"/subagents:suspend {{"target":"{agent_id}","reason":"inspecting before turn 2"}}"#
        ))
        .await
        .unwrap();
    // Unblock the child's wait_agent tool so it reaches the safepoint cleanly without aborting.
    invoke(
        &root2,
        "send_message",
        json!({"target":agent_id,"message":"proceed to safepoint"}),
    )
    .await;

    let suspended = wait_for_agent_state(&root2, &agent_id, "suspended").await;
    let child_session_id = suspended["childSessionId"].as_str().unwrap().to_string();
    assert_eq!(
        suspended["suspendReason"]["summary"],
        "inspecting before turn 2"
    );

    root2
        .prompt(format!(r#"/subagents:resume {{"target":"{agent_id}"}}"#))
        .await
        .unwrap();
    let completed = wait_for_agent_state(&root2, &agent_id, "idle").await;
    assert_eq!(completed["childSessionId"], child_session_id);
    assert_eq!(
        completed["lastReport"]["summary"],
        "resumed after tool safepoint"
    );
    manager2.shutdown().await.unwrap();
}

fn sample_usage(
    input: u64,
    output: u64,
    cache_read: u64,
    cache_write: u64,
    cost: f64,
) -> pi_core::Usage {
    pi_core::Usage {
        input,
        output,
        cache_read,
        cache_write,
        cache_write_1h: None,
        reasoning: None,
        image_output: None,
        total_tokens: input + output + cache_read + cache_write,
        cost: pi_core::UsageCost {
            total_from_provider: Some(true),
            input: cost * 0.1,
            output: cost * 0.2,
            cache_read: cost * 0.1,
            cache_write: cost * 0.6,
            total: cost,
        },
    }
}

async fn wait_for_child_provider_requests(providers: &RecordedProviders, expected: usize) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let count: usize = providers
            .lock()
            .unwrap()
            .iter()
            .filter(|(depth, _)| *depth > 0)
            .map(|(_, provider)| provider.requests().len())
            .sum();
        if count >= expected {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {expected} child provider requests (got {count})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

async fn wait_for_parent_tokens(root: &TestSession, expected_min: u64) -> pi_core::Usage {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let doc = root.history().load().unwrap();
        let usage = pi_session::aggregate_document_usage(&doc);
        if usage.total_tokens >= expected_min {
            return usage;
        }
        if tokio::time::Instant::now() >= deadline {
            return usage;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn process_restart_reconciles_interrupted_child_usage_into_parent_once() {
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let root_usage = sample_usage(10, 5, 0, 0, 0.01);
    let child_usage = sample_usage(3, 200, 1_000, 5_000, 0.075);

    let factory = TestFactory::new([
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "call-1",
                "ls",
                raw_json_value(&json!({})),
            )],
            child_usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
    ])
    .with_root_turns([ScriptedTurn::TextWithUsage(
        "initialized".into(),
        root_usage.clone(),
    )]);
    let providers = factory.providers.clone();
    let (manager, root, parent_key) = root_in_repo(&repo, factory, &directory).await;
    root.prompt("initialize persisted parent").await.unwrap();

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"inspect code","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    // Wait until step 1 completed (persisting child_usage) and step 2 entered WaitForAbort.
    wait_for_child_provider_requests(&providers, 2).await;

    // Hard process crash: drop without lifecycle shutdown.
    drop(root);
    drop(manager);
    tokio::task::yield_now().await;

    // Restart #1: recovery must reconcile persisted child usage into parent and agent snapshot.
    let factory2 = TestFactory::new([]);
    let runtimes2 = Arc::clone(&factory2.runtimes);
    let manager2 = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory2));
    let root2 = TestSession {
        session: manager2
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes: runtimes2,
    };

    let expected_total = root_usage.total_tokens + child_usage.total_tokens;
    let parent_usage = wait_for_parent_tokens(&root2, expected_total).await;
    assert_eq!(parent_usage.total_tokens, expected_total);
    assert_eq!(parent_usage.cache_write, child_usage.cache_write);
    assert!(
        (parent_usage.cost.total - (root_usage.cost.total + child_usage.cost.total)).abs() < 1e-9
    );

    let recovered = wait_for_agent_state(&root2, &agent_id, "interrupted").await;
    assert_eq!(recovered["usage"]["totalTokens"], child_usage.total_tokens);
    assert_eq!(
        recovered["lastReport"]["usage"]["totalTokens"],
        child_usage.total_tokens
    );
    manager2.shutdown().await.unwrap();

    // Restart #2: must be idempotent and never double-count the reconciled child usage.
    let factory3 = TestFactory::new([]);
    let runtimes3 = Arc::clone(&factory3.runtimes);
    let manager3 = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory3));
    let root3 = TestSession {
        session: manager3
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes: runtimes3,
    };
    let _ = wait_for_agent_state(&root3, &agent_id, "interrupted").await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let parent_usage_after_second_restart =
        pi_session::aggregate_document_usage(&root3.history().load().unwrap());
    assert_eq!(
        parent_usage_after_second_restart.total_tokens,
        expected_total
    );
    assert!(
        (parent_usage_after_second_restart.cost.total
            - (root_usage.cost.total + child_usage.cost.total))
            .abs()
            < 1e-9
    );
    manager3.shutdown().await.unwrap();
}

#[tokio::test]
async fn graceful_shutdown_records_completed_steps_of_aborted_subagent_into_parent() {
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let root_usage = sample_usage(12, 8, 0, 0, 0.02);
    let child_usage = sample_usage(3, 300, 2_000, 4_000, 0.06);

    let factory = TestFactory::new([
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "call-1",
                "ls",
                raw_json_value(&json!({})),
            )],
            child_usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
    ])
    .with_root_turns([ScriptedTurn::TextWithUsage(
        "initialized".into(),
        root_usage.clone(),
    )]);
    let providers = factory.providers.clone();
    let (manager, root, parent_key) = root_in_repo(&repo, factory, &directory).await;
    root.prompt("initialize persisted parent").await.unwrap();

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"inspect before quit","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    wait_for_child_provider_requests(&providers, 2).await;

    // Graceful shutdown while subagent is in step 2: completed step 1 must be recorded to parent!
    manager.shutdown().await.unwrap();

    let expected_total = root_usage.total_tokens + child_usage.total_tokens;
    let persisted_doc = repo.read_document(&parent_key).await.unwrap();
    let persisted_usage = pi_session::aggregate_document_usage(&persisted_doc);
    assert_eq!(
        persisted_usage.total_tokens, expected_total,
        "graceful shutdown must persist completed subagent step usage into parent journal"
    );
    assert!(
        (persisted_usage.cost.total - (root_usage.cost.total + child_usage.cost.total)).abs()
            < 1e-9
    );

    // Reopening must not double-count.
    let factory2 = TestFactory::new([]);
    let runtimes2 = Arc::clone(&factory2.runtimes);
    let manager2 = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory2));
    let root2 = TestSession {
        session: manager2
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes: runtimes2,
    };
    let _ = wait_for_agent_state(&root2, &agent_id, "interrupted").await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let usage_after_reopen = pi_session::aggregate_document_usage(&root2.history().load().unwrap());
    assert_eq!(usage_after_reopen.total_tokens, expected_total);
    manager2.shutdown().await.unwrap();
}

#[tokio::test]
async fn recovery_backfills_parent_usage_when_checkpoint_saved_without_usage_record() {
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let root_usage = sample_usage(10, 5, 0, 0, 0.01);
    let child_usage = sample_usage(3, 250, 1_500, 3_500, 0.05);

    let factory = TestFactory::new([
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "call-1",
                "ls",
                raw_json_value(&json!({})),
            )],
            child_usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
    ])
    .with_root_turns([ScriptedTurn::TextWithUsage(
        "initialized".into(),
        root_usage.clone(),
    )]);
    let providers = factory.providers.clone();
    let (manager, root, parent_key) = root_in_repo(&repo, factory, &directory).await;
    root.prompt("initialize persisted parent").await.unwrap();

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"checkpoint without usage record","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    wait_for_child_provider_requests(&providers, 2).await;

    // Extract childSessionId and childPath from the existing checkpoint, then append a
    // synthetic settled checkpoint that carries agent.usage while the parent journal has
    // zero UsageAttribution::Adjustment records (reproducing a crash between checkpoint_agent
    // and parent.record_usage).
    let (child_session_id, child_path) = root
        .history()
        .load()
        .unwrap()
        .entries
        .iter()
        .rev()
        .find_map(|entry| {
            let value = serde_json::to_value(entry).unwrap();
            if value.get("customType").and_then(Value::as_str) != Some("pi.subagents.agent") {
                return None;
            }
            let patch = value.pointer("/data/patch")?;
            let id = patch.get("childSessionId")?.as_str()?.to_string();
            let path = patch.get("childPath")?.as_str()?.to_string();
            Some((id, path))
        })
        .expect("child checkpoint must have bound child session and path");
    root.navigation()
        .append_custom_record(
            "pi.subagents.agent",
            Some(raw_json_value(&json!({
                "version": 2,
                "rootSessionId": root.id(),
                "agentId": agent_id,
                "kind": "update",
                "patch": {
                    "childSessionId": child_session_id,
                    "childPath": child_path,
                    "state": "interrupted",
                    "lastReport": {
                        "turnId": "turn-1",
                        "outcome": "interrupted",
                        "summary": "Agent completed without a textual response.",
                        "truncated": false,
                        "usage": child_usage,
                    },
                    "usage": child_usage,
                    "updatedAt": 1,
                }
            }))),
        )
        .await
        .unwrap();

    assert_eq!(
        pi_session::aggregate_document_usage(&root.history().load().unwrap()).total_tokens,
        root_usage.total_tokens,
        "precondition: parent journal has checkpointed agent.usage but 0 usage adjustment records"
    );

    drop(root);
    drop(manager);
    tokio::task::yield_now().await;

    let factory2 = TestFactory::new([]);
    let runtimes2 = Arc::clone(&factory2.runtimes);
    let manager2 = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory2));
    let root2 = TestSession {
        session: manager2
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes: runtimes2,
    };

    let expected_total = root_usage.total_tokens + child_usage.total_tokens;
    let recovered_usage = wait_for_parent_tokens(&root2, expected_total).await;
    assert_eq!(recovered_usage.total_tokens, expected_total);
    assert!(
        (recovered_usage.cost.total - (root_usage.cost.total + child_usage.cost.total)).abs()
            < 1e-9
    );
    manager2.shutdown().await.unwrap();
}

#[tokio::test]
async fn process_restart_reconciles_interrupted_followup_delta_without_double_counting_prior_turn()
{
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let root_usage = sample_usage(10, 5, 0, 0, 0.01);
    let turn1_usage = sample_usage(3, 100, 0, 1_000, 0.02);
    let turn2_step1_usage = sample_usage(3, 150, 1_000, 2_000, 0.04);

    let factory = TestFactory::new([
        ScriptedTurn::TextWithUsage("turn 1 done".into(), turn1_usage.clone()),
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "call-2",
                "ls",
                raw_json_value(&json!({})),
            )],
            turn2_step1_usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
    ])
    .with_root_turns([ScriptedTurn::TextWithUsage(
        "initialized".into(),
        root_usage.clone(),
    )]);
    let providers = factory.providers.clone();
    let (manager, root, parent_key) = root_in_repo(&repo, factory, &directory).await;
    root.prompt("initialize persisted parent").await.unwrap();

    let spawn = invoke(
        &root,
        "spawn_agent",
        json!({"agent":"reviewer","task":"turn 1","detached":true}),
    )
    .await;
    let agent_id = tool_details(&spawn)["agentId"]
        .as_str()
        .unwrap()
        .to_string();
    let _ = wait_for_agent_state(&root, &agent_id, "idle").await;

    invoke(
        &root,
        "followup_task",
        json!({"target":agent_id,"task":"turn 2"}),
    )
    .await;
    wait_for_child_provider_requests(&providers, 3).await;

    // Hard crash during turn 2 step 2.
    drop(root);
    drop(manager);
    tokio::task::yield_now().await;

    let factory2 = TestFactory::new([]);
    let runtimes2 = Arc::clone(&factory2.runtimes);
    let manager2 = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory2));
    let root2 = TestSession {
        session: manager2
            .open_session(&parent_key, Default::default())
            .await
            .unwrap(),
        runtimes: runtimes2,
    };

    let expected_total =
        root_usage.total_tokens + turn1_usage.total_tokens + turn2_step1_usage.total_tokens;
    let parent_usage = wait_for_parent_tokens(&root2, expected_total).await;
    assert_eq!(parent_usage.total_tokens, expected_total);
    assert!(
        (parent_usage.cost.total
            - (root_usage.cost.total + turn1_usage.cost.total + turn2_step1_usage.cost.total))
            .abs()
            < 1e-9
    );

    let recovered = wait_for_agent_state(&root2, &agent_id, "interrupted").await;
    assert_eq!(
        recovered["usage"]["totalTokens"],
        turn1_usage.total_tokens + turn2_step1_usage.total_tokens
    );
    assert_eq!(
        recovered["lastReport"]["usage"]["totalTokens"],
        turn2_step1_usage.total_tokens
    );
    manager2.shutdown().await.unwrap();
}

#[tokio::test]
async fn parent_abort_interrupts_active_and_queued_subagents_without_waking_parent() {
    let directory = tempfile::tempdir().unwrap();
    let child_step_usage = sample_usage(3, 120, 0, 500, 0.015);
    let spawn_calls = (0..9)
        .map(|index| {
            pi_core::ToolCall::new(
                format!("spawn-{index}"),
                "spawn_agent",
                raw_json_value(&json!({
                    "agent": "reviewer",
                    "task": format!("parallel check {index}"),
                })),
            )
        })
        .collect::<Vec<_>>();

    let factory = TestFactory::new([
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "child-ls",
                "ls",
                raw_json_value(&json!({})),
            )],
            child_step_usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
        ScriptedTurn::Text("followup after parent abort succeeded".into()),
    ])
    .with_root_turns([
        ScriptedTurn::ToolCalls(spawn_calls),
        ScriptedTurn::WaitForAbort,
        ScriptedTurn::Text("explicit next user turn".into()),
        ScriptedTurn::Text("handled followup report".into()),
    ]);
    let providers = factory.providers.clone();
    let (manager, root) = root(factory, &directory).await;

    let parent_turn = tokio::spawn({
        let root = root.clone();
        async move { root.prompt("kick off subagents").await }
    });

    // Wait until the parent has spawned all 9 subagents (8 running + 1 queued) and is
    // actively blocked on its second provider call, and at least one child has completed
    // its first metered step before blocking on `WaitForAbort`.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    let agent_ids = loop {
        let root_requests = providers
            .lock()
            .unwrap()
            .iter()
            .filter(|(depth, _)| *depth == 0)
            .map(|(_, provider)| provider.requests().len())
            .sum::<usize>();
        let child_requests = providers
            .lock()
            .unwrap()
            .iter()
            .filter(|(depth, _)| *depth > 0)
            .map(|(_, provider)| provider.requests().len())
            .sum::<usize>();
        let listed = tool_details(&invoke(&root, "list_agents", json!({})).await);
        let agents = listed["agents"].as_array().unwrap();
        let running = agents
            .iter()
            .filter(|agent| agent["state"] == "running")
            .count();
        let queued = agents
            .iter()
            .filter(|agent| agent["state"] == "queued")
            .count();
        if root_requests >= 2 && child_requests >= 9 && running == 8 && queued == 1 {
            break agents
                .iter()
                .map(|agent| agent["id"].as_str().unwrap().to_string())
                .collect::<Vec<_>>();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for parent + subagents (root_requests={root_requests}, child_requests={child_requests}, running={running}, queued={queued})"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };

    // Abort the parent session (same path as RPC `abort` / Pie Stop / TUI Esc).
    root.abort_and_wait().await;
    parent_turn.await.unwrap().unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // All 9 subagents (8 running + 1 queued) must settle to `interrupted` without
    // injecting `agent_settled` reports or waking the aborted parent into another turn.
    for id in &agent_ids {
        wait_for_agent_state(&root, id, "interrupted").await;
    }
    assert!(
        joined_reports(&root).is_empty(),
        "aborted subagents must not emit agent_settled reports to an aborted parent: {:?}",
        joined_reports(&root)
    );
    let root_requests_after_abort = providers
        .lock()
        .unwrap()
        .iter()
        .filter(|(depth, _)| *depth == 0)
        .map(|(_, provider)| provider.requests().len())
        .sum::<usize>();
    assert_eq!(
        root_requests_after_abort, 2,
        "parent must not start a new provider turn after abort"
    );
    assert!(
        !root.snapshot().agent.is_running,
        "parent session must remain idle after abort"
    );
    let recorded_usage = wait_for_parent_tokens(&root, child_step_usage.total_tokens).await;
    assert!(
        recorded_usage.total_tokens >= child_step_usage.total_tokens,
        "partial usage from aborted subagents must still be recorded on parent"
    );

    // Subsequent explicit user turns and child follow-ups must still work normally.
    let next_outcome = root.prompt("continue with a new request").await.unwrap();
    assert!(matches!(next_outcome, pi_session::PromptOutcome::Agent(_)));
    let root_requests_after_next = providers
        .lock()
        .unwrap()
        .iter()
        .filter(|(depth, _)| *depth == 0)
        .map(|(_, provider)| provider.requests().len())
        .sum::<usize>();
    assert_eq!(root_requests_after_next, 3);

    // Reusing one of the interrupted (previously launched) children via followup_task succeeds.
    let reusable_id = tool_details(&invoke(&root, "list_agents", json!({})).await)["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|agent| agent["childSessionId"].is_string())
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();
    invoke(
        &root,
        "followup_task",
        json!({"target": reusable_id, "task": "resume after abort"}),
    )
    .await;
    let settled = wait_for_agent_state(&root, &reusable_id, "idle").await;
    assert_eq!(
        settled["lastReport"]["summary"],
        "followup after parent abort succeeded"
    );
    let report_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        let reports = joined_reports(&root);
        if reports.len() == 1 {
            assert_eq!(reports[0]["details"]["agentId"], reusable_id);
            break;
        }
        assert!(
            tokio::time::Instant::now() < report_deadline,
            "expected post-abort followup to join parent context cleanly"
        );
        tokio::task::yield_now().await;
    }
    root.wait_for_idle().await;

    manager.shutdown().await.unwrap();
}

#[derive(Clone, Default)]
struct AdmissionCheckpointGate {
    agent: Arc<Mutex<Option<String>>>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl AdmissionCheckpointGate {
    fn arm(&self, agent: &str) {
        *self.agent.lock().unwrap() = Some(agent.to_owned());
    }

    async fn wait_for_write(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(2), self.entered.notified())
            .await
            .expect("agent's Starting checkpoint must reach the real journal");
    }
}

struct AdmissionGatedJournal {
    inner: Box<dyn pi_session::SessionJournal>,
    gate: AdmissionCheckpointGate,
}

#[async_trait]
impl pi_session::SessionJournal for AdmissionGatedJournal {
    fn location(&self) -> &pi_session::SessionLocation {
        self.inner.location()
    }

    fn is_materialized(&self) -> bool {
        self.inner.is_materialized()
    }

    async fn materialize(
        &mut self,
        header: &pi_session::SessionHeader,
        backlog: &[pi_session::SessionMutation],
    ) -> Result<bool, pi_session::HistoryError> {
        self.inner.materialize(header, backlog).await
    }

    async fn append(
        &mut self,
        batch: &[pi_session::SessionMutation],
        durability: pi_session::CommitDurability,
    ) -> Result<(), pi_session::HistoryError> {
        let block = {
            let mut agent = self.gate.agent.lock().unwrap();
            let block = agent.as_ref().is_some_and(|id| {
                batch.iter().any(|mutation| {
                    let pi_session::SessionMutation::Entry { record, .. } = mutation else {
                        return false;
                    };
                    let pi_session::SessionEntry::Custom(entry) = record.entry.as_ref() else {
                        return false;
                    };
                    if entry.custom_type != "pi.subagents.agent" {
                        return false;
                    }
                    let data: Value =
                        serde_json::from_str(entry.data.as_ref().unwrap().get()).unwrap();
                    data["agentId"] == *id && data["patch"]["state"] == "starting"
                })
            });
            if block {
                agent.take();
            }
            block
        };
        if block {
            self.gate.entered.notify_one();
            self.gate.release.notified().await;
        }
        self.inner.append(batch, durability).await
    }

    async fn sync(&mut self) -> Result<(), pi_session::HistoryError> {
        self.inner.sync().await
    }
}

async fn root_with_admission_gate(
    factory: TestFactory,
    directory: &tempfile::TempDir,
) -> (SessionManager, TestSession, AdmissionCheckpointGate) {
    let runtimes = Arc::clone(&factory.runtimes);
    let repo = InMemorySessionRepository::new();
    let journal = repo
        .create(&pi_session::SessionHeader::new("parent"))
        .await
        .unwrap();
    let gate = AdmissionCheckpointGate::default();
    let manager = SessionManager::new(RepositorySessionFactory::new(repo, factory));
    let session = manager
        .create_session(
            pi_session::CreateSessionOptions::journal(Box::new(AdmissionGatedJournal {
                inner: journal,
                gate: gate.clone(),
            }))
            .with_cwd(directory.path())
            .unwrap(),
        )
        .await
        .unwrap();
    // Materialize the root before arming append gates (deferred journals buffer checkpoints).
    session.prompt("materialize root").await.unwrap();
    (manager, TestSession { session, runtimes }, gate)
}

#[tokio::test]
async fn stop_cancels_a_queued_launch_after_fifo_admission_but_before_host_launch() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([ScriptedTurn::WaitForAbort])
        .with_root_turns([ScriptedTurn::Text("root".into())]);
    let providers = factory.providers.clone();
    let (manager, root, gate) = root_with_admission_gate(factory, &directory).await;
    let mut ids = Vec::new();
    for index in 0..9 {
        let result = invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":format!("old work {index}"),"detached":true}),
        )
        .await;
        ids.push(
            tool_details(&result)["agentId"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    wait_for_agent_state(&root, &ids[8], "queued").await;
    gate.arm(&ids[8]);
    invoke(&root, "interrupt_agent", json!({"target": ids[0]})).await;
    gate.wait_for_write().await;
    root.abort();
    gate.release.notify_one();
    wait_for_agent_state(&root, &ids[8], "interrupted").await;
    assert_eq!(
        providers
            .lock()
            .unwrap()
            .iter()
            .filter(|(depth, _)| *depth == 1)
            .count(),
        8
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn stop_rejects_reserved_follow_up_and_resume_before_host_admission() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([
        ScriptedTurn::ToolCalls(vec![pi_core::ToolCall::new(
            "wait-for-parent",
            "wait_agent",
            raw_json_value(&json!({"targets":["parent"],"mode":"any","timeoutMs":5000})),
        )]),
        ScriptedTurn::Text("resumed after Stop".into()),
        ScriptedTurn::Text("next follow-up".into()),
    ])
    .with_root_turns([ScriptedTurn::Text("root".into())]);
    let providers = factory.providers.clone();
    let (manager, root, gate) = root_with_admission_gate(factory, &directory).await;
    let spawn = tool_details(
        &invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":"pause before Stop","detached":true}),
        )
        .await,
    );
    let id = spawn["agentId"].as_str().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while !root.snapshot().activities.iter().any(|activity| {
            activity.id.as_str() == id
                && activity
                    .status_bar_label
                    .as_deref()
                    .is_some_and(|label| label.contains("wait_agent"))
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    invoke(&root, "pause_agent", json!({"target":id})).await;
    invoke(
        &root,
        "send_message",
        json!({"target":id,"message":"reach the safepoint"}),
    )
    .await;
    wait_for_agent_state(&root, id, "suspended").await;

    for (tool, args, state, provider_requests) in [
        ("resume_agent", json!({"target":id}), "suspended", 1),
        (
            "followup_task",
            json!({"target":id,"task":"stale follow-up"}),
            "idle",
            2,
        ),
    ] {
        gate.arm(id);
        let request = tokio::spawn({
            let root = root.clone();
            async move { try_invoke(&root, tool, args).await }
        });
        gate.wait_for_write().await;
        root.abort();
        gate.release.notify_one();
        let result = request.await.unwrap();
        assert!(result.is_err(), "pre-Stop {tool} must be rejected");
        wait_for_agent_state(&root, id, state).await;
        assert_eq!(
            providers
                .lock()
                .unwrap()
                .iter()
                .filter(|(depth, _)| *depth == 1)
                .map(|(_, p)| p.requests().len())
                .sum::<usize>(),
            provider_requests
        );
        // The child remains reusable by independent work submitted after the cutoff.
        // Explicitly interrupt another reserved request while its admission checkpoint
        // is parked, then race Stop with completion of that same journal write.
        gate.arm(id);
        let args = if tool == "resume_agent" {
            json!({"target":id})
        } else {
            json!({"target":id,"task":"interrupted at checkpoint"})
        };
        let request = tokio::spawn({
            let root = root.clone();
            async move { try_invoke(&root, tool, args).await }
        });
        gate.wait_for_write().await;
        let interrupt = tokio::spawn({
            let root = root.clone();
            let id = id.to_string();
            async move { invoke(&root, "interrupt_agent", json!({"target":id})).await }
        });
        wait_for_agent_state(&root, id, "interrupting").await;
        root.abort();
        gate.release.notify_one();
        assert!(request.await.unwrap().is_err());
        interrupt.await.unwrap();
        wait_for_agent_state(&root, id, "interrupted").await;
        assert_eq!(
            providers
                .lock()
                .unwrap()
                .iter()
                .filter(|(depth, _)| *depth == 1)
                .map(|(_, p)| p.requests().len())
                .sum::<usize>(),
            provider_requests
        );
        // An explicit interrupt settles instead of returning the old Suspended/Idle
        // state; a new follow-up still obtains the released slot and same child.
        invoke(
            &root,
            "followup_task",
            json!({"target":id,"task":"fresh work"}),
        )
        .await;
        wait_for_agent_state(&root, id, "idle").await;
    }
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn stopped_grandchild_usage_reaches_root_before_its_parent_turn_settles() {
    let directory = tempfile::tempdir().unwrap();
    let nested_profile = directory.path().join("nested.md");
    std::fs::write(
        &nested_profile,
        "---\nname: nested\ndescription: delegate one leaf\nallowNestedSubagents: true\ntools: spawn_agent, wait_agent, read, grep, find, ls\n---\nDelegate once.",
    ).unwrap();
    let usage = sample_usage(7, 9, 0, 0, 0.02);
    let gate = AbortSettlementGate::default();
    let mut factory = TestFactory::new([
        ScriptedTurn::ToolCalls(vec![pi_core::ToolCall::new(
            "delegate-leaf",
            "spawn_agent",
            raw_json_value(&json!({"agent":"reviewer","task":"metered leaf","detached":true})),
        )]),
        ScriptedTurn::WaitForAbort,
    ])
    .with_root_turns([ScriptedTurn::WaitForAbort]);
    factory.agent_paths.push(directory.path().to_path_buf());
    factory.grandchild_turns = Some(vec![
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "metered-ls",
                "ls",
                raw_json_value(&json!({})),
            )],
            usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
    ]);
    factory.settle_abort = Some((2, gate.clone()));
    let providers = factory.providers.clone();
    let (manager, root) = root(factory, &directory).await;
    let root_turn = tokio::spawn({
        let root = root.clone();
        async move { root.prompt("wait for the nested tree").await.unwrap() }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while providers.lock().unwrap()[0].1.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let middle = tool_details(
        &invoke(
            &root,
            "spawn_agent",
            json!({"agent":"nested","task":"delegate to a leaf","detached":true}),
        )
        .await,
    );
    let middle_id = middle["agentId"].as_str().unwrap();
    wait_for_child_provider_requests(&providers, 4).await;

    // The leaf's Stop is real but its hook has not returned; moving virtual time
    // past the old grace period must not allow its parent's usage sample yet.
    tokio::time::pause();
    let stop = tokio::spawn({
        let root = root.clone();
        async move { root.abort_and_wait().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_secs(3)).await;
    let snapshot = tool_details(&invoke(&root, "list_agents", json!({})).await);
    assert_eq!(
        snapshot["agents"]
            .as_array()
            .unwrap()
            .iter()
            .find(|agent| agent["id"] == middle_id)
            .unwrap()["state"],
        "running"
    );
    gate.release.notify_one();
    stop.await.unwrap();
    root_turn.await.unwrap();
    assert_eq!(
        pi_session::aggregate_document_usage(&root.history().load().unwrap()).total_tokens,
        usage.total_tokens
    );
    assert!(joined_reports(&root).is_empty());
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn idle_stop_does_not_let_late_child_settlement_cancel_new_queued_work() {
    let directory = tempfile::tempdir().unwrap();
    let usage = sample_usage(4, 5, 0, 0, 0.02);
    let mut factory = TestFactory::new([
        ScriptedTurn::ToolCallsWithUsage(
            vec![pi_core::ToolCall::new(
                "metered-ls",
                "ls",
                raw_json_value(&json!({})),
            )],
            usage.clone(),
        ),
        ScriptedTurn::WaitForAbort,
    ]);
    let gate = AbortSettlementGate::default();
    factory.settle_abort = Some((1, gate.clone()));
    let providers = factory.providers.clone();
    let (manager, root) = root(factory, &directory).await;
    let old = tool_details(
        &invoke(
            &root,
            "spawn_agent",
            json!({"agent":"reviewer","task":"old work"}),
        )
        .await,
    );
    let old_id = old["agentId"].as_str().unwrap();
    wait_for_child_provider_requests(&providers, 2).await;

    root.abort();
    tokio::time::timeout(std::time::Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    assert!(!root.snapshot().agent.is_running);
    // The old turn still holds an active slot until its settlement hook exits.
    let mut fresh = Value::Null;
    for index in 0..8 {
        fresh = tool_details(&invoke(&root, "spawn_agent", json!({"agent":"reviewer","task":format!("post-Stop work {index}"),"detached":true})).await);
    }
    assert_eq!(fresh["state"], "queued");
    gate.release.notify_one();
    wait_for_agent_state(&root, old_id, "interrupted").await;
    wait_for_agent_state(&root, fresh["agentId"].as_str().unwrap(), "running").await;
    assert_eq!(
        wait_for_parent_tokens(&root, usage.total_tokens)
            .await
            .total_tokens,
        usage.total_tokens
    );
    assert!(joined_reports(&root).is_empty());
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn detached_report_dispatch_cannot_start_a_parent_turn_after_stop() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([])
        .with_root_turns([ScriptedTurn::Text("must not run for the old report".into())]);
    let providers = factory.providers.clone();
    let (manager, root) = root(factory, &directory).await;
    let context =
        pi_contract::ContextParts::new(root.plugin_context(pi_contract::PluginContextScope::Base));
    // On this current-thread runtime the spawned dispatcher cannot run until we yield.
    context
        .session
        .send_message(
            pi_contract::CustomMessageInput {
                custom_type: "agent_settled".into(),
                content: pi_core::CustomMessageContent::Text("stale report".into()),
                display: true,
                details: None,
            },
            pi_contract::SendMessageOptions {
                trigger_turn: Some(true),
                deliver_as: None,
            },
        )
        .await
        .unwrap();
    root.abort();
    // A new explicit turn is admissible and must be the only provider request.
    tokio::task::yield_now().await;
    root.prompt("new work after Stop").await.unwrap();
    root.wait_for_idle().await;
    assert_eq!(providers.lock().unwrap()[0].1.requests().len(), 1);
    assert!(joined_reports(&root).is_empty());
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn idle_parent_abort_interrupts_running_and_queued_subagents_without_waking_parent() {
    let directory = tempfile::tempdir().unwrap();
    let factory = TestFactory::new([ScriptedTurn::WaitForAbort])
        .with_root_turns([ScriptedTurn::Text("must never wake idle parent".into())]);
    let providers = factory.providers.clone();
    let (manager, root) = root(factory, &directory).await;

    let mut ids = Vec::new();
    for index in 0..9 {
        let spawn = invoke(
            &root,
            "spawn_agent",
            json!({"agent": "reviewer", "task": format!("idle bg task {index}")}),
        )
        .await;
        ids.push(
            tool_details(&spawn)["agentId"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }

    assert!(!root.snapshot().agent.is_running);
    root.abort_and_wait().await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    for id in &ids {
        wait_for_agent_state(&root, id, "interrupted").await;
    }
    assert!(
        joined_reports(&root).is_empty(),
        "externally aborted subagents must not emit agent_settled reports: {:?}",
        joined_reports(&root)
    );
    let root_requests = providers
        .lock()
        .unwrap()
        .iter()
        .filter(|(depth, _)| *depth == 0)
        .map(|(_, provider)| provider.requests().len())
        .sum::<usize>();
    assert_eq!(
        root_requests, 0,
        "idle parent must not be woken by aborted background subagents"
    );

    manager.shutdown().await.unwrap();
}
