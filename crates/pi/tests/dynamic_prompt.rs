use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use pi::{
    AgentHarness, AgentHarnessBuilder, CreateSessionOptions, Environment,
    InMemorySessionRepository, ModelSelection, PreparedSystemPrompt, PromptContext, PromptOutput,
    SessionRepository, SessionState, SessionStore, SystemPrompt,
};
use pi_test_support::{
    ScriptedProvider, ScriptedProviderPlugin, ScriptedTurn, TestToolsPlugin, raw_json_value,
};
use serde_json::json;

const POLICY_DIR_KEY: &str = "domain.policyDir";

#[derive(Clone, Debug, PartialEq, Eq)]
struct Rendered {
    policy: String,
    tools: Vec<String>,
    policy_dir: PathBuf,
}

#[derive(Clone, Default)]
struct Domain {
    prepares: Arc<AtomicUsize>,
    registrations: Arc<AtomicUsize>,
    rendered: Arc<Mutex<Vec<Rendered>>>,
    providers: Arc<Mutex<Vec<Arc<ScriptedProvider>>>>,
}

impl Domain {
    fn builder(&self) -> AgentHarnessBuilder {
        let source = self.clone();
        let registrations = Arc::clone(&self.registrations);
        let providers = Arc::clone(&self.providers);
        AgentHarness::builder(ModelSelection::new("scripted", "test"), "static fallback")
            .system_prompt(SystemPrompt::dynamic(move |env: &Environment| {
                source.prepares.fetch_add(1, Ordering::SeqCst);
                let policy_dir = env
                    .metadata::<PathBuf>(POLICY_DIR_KEY)
                    .map_err(|error| error.to_string())?
                    .ok_or_else(|| "missing domain.policyDir metadata".to_string())?;
                // Domain-owned IO: the SDK does not choose a filename or discover this resource.
                let policy = std::fs::read_to_string(policy_dir.join("policy.txt"))
                    .map_err(|error| error.to_string())?;
                if policy == "invalid-prepare" {
                    return Err("policy preparation failed".into());
                }
                let prepared_dir = policy_dir.clone();
                let rendered = Arc::clone(&source.rendered);
                let mut prepared = PreparedSystemPrompt::new(move |context: PromptContext<'_>| {
                    let live_dir = context
                        .env
                        .metadata::<PathBuf>(POLICY_DIR_KEY)
                        .map_err(|error| error.to_string())?
                        .ok_or_else(|| "missing domain.policyDir metadata".to_string())?;
                    assert_eq!(live_dir, prepared_dir);
                    let tools = context
                        .active_tools
                        .iter()
                        .map(|tool| tool.name.clone())
                        .collect::<Vec<_>>();
                    if policy == "invalid-render" {
                        return Err("policy render failed".into());
                    }
                    if policy == "echo-only" && tools != ["echo"] {
                        return Err("policy permits only echo".into());
                    }
                    if policy == "delay-only" && tools != ["delay"] {
                        return Err("policy permits only delay".into());
                    }
                    if policy == "requires-delay" && !tools.iter().any(|tool| tool == "delay") {
                        return Err("policy requires delay".into());
                    }
                    if policy != "allow-empty" && tools.is_empty() {
                        return Err(
                            "this policy requires selected tools on its first render".into()
                        );
                    }
                    rendered.lock().unwrap().push(Rendered {
                        policy: policy.clone(),
                        tools: tools.clone(),
                        policy_dir: prepared_dir.clone(),
                    });
                    Ok(PromptOutput {
                        system_prompt: format!(
                            "{policy}; tools={}; dir={}",
                            tools.join(","),
                            live_dir.display()
                        ),
                        options: Some(raw_json_value(&json!({"policy": policy, "tools": tools}))),
                        ..Default::default()
                    })
                });
                prepared.resource_options = Some(raw_json_value(
                    &json!({"policyFile": policy_dir.join("policy.txt")}),
                ));
                Ok(prepared)
            }))
            .plugin_factory(move || {
                registrations.fetch_add(1, Ordering::SeqCst);
                TestToolsPlugin::new()
            })
            .provider_factory(move || {
                let plugin = ScriptedProviderPlugin::scripted(
                    (0..5).map(|_| ScriptedTurn::Text("Domain response".into())),
                );
                providers.lock().unwrap().push(plugin.provider());
                plugin
            })
    }

    fn requests(&self, generation: usize) -> Vec<pi_plugin::ProviderRequest> {
        self.providers.lock().unwrap()[generation].requests()
    }
}

fn policy(root: &Path, content: &str) {
    std::fs::write(root.join("policy.txt"), content).unwrap();
}

fn create_in_policy_dir(policy_dir: &Path, id: &str) -> CreateSessionOptions {
    CreateSessionOptions::repository()
        .session_id(id.to_string())
        .metadata_entry(POLICY_DIR_KEY, &policy_dir)
        .unwrap()
}

async fn create_materialized_log(
    repo: &InMemorySessionRepository,
    header: pi_session::SessionHeader,
) -> SessionStore {
    let journal = repo.create(&header).await.unwrap();
    let log = SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
    log.materialize().await.unwrap();
    log
}

async fn encode_repo_session(repo: &InMemorySessionRepository, id: &str) -> String {
    let opened = repo.open(id).await.unwrap();
    SessionState::from_loaded(&opened.loaded)
        .unwrap()
        .encode_jsonl(&opened.loaded.header)
        .unwrap()
}

fn legacy_header(id: &str, policy_dir: &Path) -> pi_session::SessionHeader {
    let mut header = pi_session::SessionHeader::new(id);
    header
        .set_metadata_value(POLICY_DIR_KEY, Some(&policy_dir))
        .unwrap();
    header
}

#[tokio::test]
async fn first_render_uses_registered_tools_or_the_exact_explicit_selection() {
    let directory = tempfile::tempdir().unwrap();
    policy(directory.path(), "version-1");
    for selection in [
        None,
        Some(vec!["echo".into(), "delay".into(), "echo".into()]),
    ] {
        let repo = InMemorySessionRepository::new();
        let domain = Domain::default();
        let builder = domain.builder().session_repository(repo.clone());
        let harness = match selection {
            Some(tools) => builder.active_tools(tools).build(),
            None => builder.build(),
        };
        let session = harness
            .sessions()
            .create_session(create_in_policy_dir(directory.path(), "session"))
            .await
            .unwrap();
        let expected = session.snapshot().agent.active_tools;
        assert!(!expected.is_empty());
        assert_eq!(domain.rendered.lock().unwrap()[0].tools, expected);
        assert_eq!(domain.rendered.lock().unwrap().len(), 1);
        let options: serde_json::Value =
            serde_json::from_str(session.catalog().prompt_options().unwrap().get()).unwrap();
        assert_eq!(options["tools"], json!(expected));
        assert_eq!(domain.prepares.load(Ordering::SeqCst), 1);
        assert_eq!(domain.registrations.load(Ordering::SeqCst), 1);
        if expected.len() == 2 {
            assert_eq!(expected, ["echo", "delay"]);
        }
        session.prompt("Use the configured policy.").await.unwrap();
        assert_eq!(
            domain.requests(0)[0]
                .tools
                .iter()
                .map(|tool| tool.name.clone())
                .collect::<Vec<_>>(),
            expected
        );
        harness.sessions().shutdown().await.unwrap();
    }

    policy(directory.path(), "allow-empty");
    let repo = InMemorySessionRepository::new();
    let domain = Domain::default();
    let harness = domain
        .builder()
        .session_repository(repo.clone())
        .active_tools(Vec::new())
        .build();
    let session = harness
        .sessions()
        .create_session(create_in_policy_dir(directory.path(), "empty"))
        .await
        .unwrap();
    assert!(session.snapshot().agent.active_tools.is_empty());
    assert!(domain.rendered.lock().unwrap()[0].tools.is_empty());
    harness.sessions().shutdown().await.unwrap();
}

#[tokio::test]
async fn frozen_prompt_inputs_survive_tool_changes_and_turns_until_reload() {
    let directory = tempfile::tempdir().unwrap();
    policy(directory.path(), "version-1");
    let repo = InMemorySessionRepository::new();
    let domain = Domain::default();
    let harness = domain.builder().session_repository(repo.clone()).build();
    let session = harness
        .sessions()
        .create_session(create_in_policy_dir(directory.path(), "session"))
        .await
        .unwrap();
    session.prompt("First question.").await.unwrap();
    policy(directory.path(), "echo-only");
    session.config().set_active_tools(["echo"]).await.unwrap();
    session.prompt("Second question.").await.unwrap();
    session.prompt("Third question.").await.unwrap();
    assert_eq!(domain.prepares.load(Ordering::SeqCst), 1);
    for request in domain.requests(0) {
        assert!(request.system_prompt.starts_with("version-1;"));
    }
    let options: serde_json::Value =
        serde_json::from_str(session.catalog().prompt_options().unwrap().get()).unwrap();
    assert_eq!(options["tools"], json!(["echo"]));

    session.reload().await.unwrap();
    assert_eq!(domain.prepares.load(Ordering::SeqCst), 2);
    assert_eq!(domain.registrations.load(Ordering::SeqCst), 2);
    assert_eq!(session.snapshot().agent.active_tools, ["echo"]);
    session.prompt("Question after reload.").await.unwrap();
    assert!(
        domain.requests(1)[0]
            .system_prompt
            .starts_with("echo-only; tools=echo;")
    );
    let child = session
        .children()
        .launch(pi_plugin::IsolatedSessionRequest::new(
            pi_core::CustomMessageContent::Text("Inherit the selected domain capability.".into()),
        ))
        .await
        .unwrap();
    session.children().wait(&child).await.unwrap();
    assert!(
        domain.requests(2)[0]
            .system_prompt
            .starts_with("echo-only; tools=echo;")
    );
    harness.sessions().shutdown().await.unwrap();
}

#[tokio::test]
async fn failed_preparation_or_render_preserves_the_live_session_and_journal() {
    let directory = tempfile::tempdir().unwrap();
    policy(directory.path(), "version-1");
    let repo = InMemorySessionRepository::new();
    let domain = Domain::default();
    let harness = domain.builder().session_repository(repo.clone()).build();
    let session = harness
        .sessions()
        .create_session(create_in_policy_dir(directory.path(), "session"))
        .await
        .unwrap();
    session.prompt("Start.").await.unwrap();
    session.config().set_active_tools(["echo"]).await.unwrap();
    for invalid in ["invalid-prepare", "invalid-render"] {
        let previous = session.current_generation();
        let saved = encode_repo_session(&repo, "session").await;
        let prompt = session.snapshot().agent.system_prompt.clone();
        policy(directory.path(), invalid);
        assert!(session.reload().await.is_err());
        assert!(previous.ptr_eq(&session.current_generation()));
        assert_eq!(encode_repo_session(&repo, "session").await, saved);
        assert_eq!(session.snapshot().agent.system_prompt, prompt);
        assert_eq!(session.snapshot().agent.active_tools, ["echo"]);
        session
            .prompt("Continue with the valid generation.")
            .await
            .unwrap();
    }
    assert!(
        domain
            .requests(0)
            .iter()
            .all(|request| request.system_prompt.starts_with("version-1;"))
    );
    harness.sessions().shutdown().await.unwrap();

    policy(directory.path(), "echo-only");
    let domain = Domain::default();
    let harness = domain.builder().session_repository(repo.clone()).build();
    let session = harness
        .sessions()
        .open_session("session", Default::default())
        .await
        .unwrap();
    let saved = encode_repo_session(&repo, "session").await;
    let prompt = session.snapshot().agent.system_prompt.clone();
    assert!(session.config().set_active_tools(["delay"]).await.is_err());
    assert_eq!(encode_repo_session(&repo, "session").await, saved);
    assert_eq!(session.snapshot().agent.system_prompt, prompt);
    assert_eq!(session.snapshot().agent.active_tools, ["echo"]);
    harness.sessions().shutdown().await.unwrap();
}

#[tokio::test]
async fn resume_prepares_current_domain_resources_in_the_saved_environment_and_restores_tools() {
    let directory = tempfile::tempdir().unwrap();
    let orders = directory.path().join("orders");
    std::fs::create_dir(&orders).unwrap();
    policy(&orders, "version-1");
    let repo = InMemorySessionRepository::new();
    let domain = Domain::default();
    let harness = domain.builder().session_repository(repo.clone()).build();
    let session = harness
        .sessions()
        .create_session(create_in_policy_dir(&orders, "session"))
        .await
        .unwrap();
    let id = session.history().id().to_owned();
    session.config().set_active_tools(["echo"]).await.unwrap();
    session.prompt("Persist this conversation.").await.unwrap();
    harness.sessions().shutdown().await.unwrap();

    policy(&orders, "echo-only");
    let current_domain = Domain::default();
    let resumed_harness = current_domain
        .builder()
        .session_repository(repo.clone())
        .build();
    let resumed = resumed_harness
        .sessions()
        .open_session("session", Default::default())
        .await
        .unwrap();
    assert_eq!(resumed.history().id(), id);
    assert_eq!(
        resumed
            .catalog()
            .env()
            .metadata::<PathBuf>(POLICY_DIR_KEY)
            .unwrap(),
        Some(orders.clone())
    );
    assert_eq!(resumed.snapshot().agent.active_tools, ["echo"]);
    assert!(
        current_domain
            .rendered
            .lock()
            .unwrap()
            .iter()
            .all(|rendered| rendered.policy_dir == orders && rendered.policy == "echo-only")
    );
    assert_eq!(current_domain.prepares.load(Ordering::SeqCst), 1);
    resumed
        .prompt("Use the current domain policy.")
        .await
        .unwrap();
    assert!(
        current_domain.requests(0)[0]
            .system_prompt
            .starts_with("echo-only; tools=echo;")
    );
    resumed_harness.sessions().shutdown().await.unwrap();
}

#[tokio::test]
async fn unknown_explicit_tools_fail_before_first_render_and_persistence() {
    let directory = tempfile::tempdir().unwrap();
    policy(directory.path(), "version-1");
    let repo = InMemorySessionRepository::new();
    let domain = Domain::default();
    let harness = domain
        .builder()
        .session_repository(repo.clone())
        .active_tools(vec!["unknown".into()])
        .build();
    let result = harness
        .sessions()
        .create_session(create_in_policy_dir(directory.path(), "session"))
        .await;
    assert!(result.err().unwrap().to_string().contains("unknown"));
    assert!(domain.rendered.lock().unwrap().is_empty());
    assert!(repo.open("session").await.is_err());
}

#[tokio::test]
async fn legacy_journal_without_tool_selection_renders_defaults_and_additions_together() {
    let directory = tempfile::tempdir().unwrap();
    policy(directory.path(), "requires-delay");
    let repo = InMemorySessionRepository::new();
    let log = create_materialized_log(&repo, legacy_header("legacy-tools", directory.path())).await;
    assert!(log.context().unwrap().active_tool_names.is_none());
    drop(log);
    let domain = Domain::default();
    let harness = domain
        .builder()
        .session_repository(repo.clone())
        .active_tools(vec!["echo".into()])
        .session_options(
            pi_session::SessionOptions::default()
                .additional_active_tools(vec!["delay".into(), "removed-addition".into()]),
        )
        .build();
    let session = harness
        .sessions()
        .open_session("legacy-tools", Default::default())
        .await
        .unwrap();
    assert_eq!(session.snapshot().agent.active_tools, ["echo", "delay"]);
    assert!(
        domain
            .rendered
            .lock()
            .unwrap()
            .iter()
            .all(|rendered| rendered.tools == ["echo", "delay"])
    );
    session
        .prompt("Use both configured capabilities.")
        .await
        .unwrap();
    assert_eq!(
        domain.requests(0)[0]
            .tools
            .iter()
            .map(|tool| tool.name.as_str())
            .collect::<Vec<_>>(),
        ["echo", "delay"]
    );
    harness.sessions().shutdown().await.unwrap();
}

#[tokio::test]
async fn legacy_journal_keeps_explicit_caller_tools_strict_before_first_render() {
    let directory = tempfile::tempdir().unwrap();
    policy(directory.path(), "requires-delay");
    let repo = InMemorySessionRepository::new();
    let log =
        create_materialized_log(&repo, legacy_header("legacy-unknown", directory.path())).await;
    let saved = log.encode_jsonl().unwrap();
    drop(log);
    let domain = Domain::default();
    let harness = domain
        .builder()
        .session_repository(repo.clone())
        .active_tools(vec!["unknown-explicit".into()])
        .session_options(
            pi_session::SessionOptions::default().additional_active_tools(vec!["delay".into()]),
        )
        .build();
    let result = harness
        .sessions()
        .open_session("legacy-unknown", Default::default())
        .await;
    assert!(
        result
            .err()
            .unwrap()
            .to_string()
            .contains("unknown-explicit")
    );
    assert!(domain.rendered.lock().unwrap().is_empty());
    assert_eq!(encode_repo_session(&repo, "legacy-unknown").await, saved);
    harness.sessions().shutdown().await.unwrap();
}

#[tokio::test]
async fn accepted_recovery_writes_determine_first_render_without_mutating_a_rejected_journal() {
    use pi_session::{
        ActiveToolsEntry, LaneRecordEntry, MAIN_LANE, NewLaneRecord, OperationIntent,
        ProvisionedEntry, SessionEntry,
    };

    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let log =
        create_materialized_log(&repo, legacy_header("interrupted-tools", directory.path())).await;
    let anchor = log
        .append_session_record(SessionEntry::ActiveToolsChange(ActiveToolsEntry {
            active_tool_names: vec!["echo".into()],
        }))
        .await
        .unwrap();
    log.append_record(NewLaneRecord {
        id: "interrupted-run".into(),
        lane: MAIN_LANE.into(),
        record: LaneRecordEntry::OperationStarted {
            source_leaf_id: Some(anchor.id.clone()),
            intent: OperationIntent::Run {
                original_prompt: Vec::new(),
                initial_messages: Vec::new(),
                system_prompt_override: None,
                resume_data: None,
            },
        }
        .into(),
    })
    .await
    .unwrap();
    log.append_record(NewLaneRecord {
        id: "accepted-selection".into(),
        lane: MAIN_LANE.into(),
        record: LaneRecordEntry::WriteDeferred {
            run_id: "interrupted-run".into(),
            target: ProvisionedEntry {
                id: "recovered-selection".into(),
                entry: SessionEntry::ActiveToolsChange(ActiveToolsEntry {
                    active_tool_names: vec!["delay".into()],
                })
                .into(),
            },
        }
        .into(),
    })
    .await
    .unwrap();
    let saved = log.encode_jsonl().unwrap();
    drop(log);

    policy(directory.path(), "invalid-render");
    let domain = Domain::default();
    let harness = domain.builder().session_repository(repo.clone()).build();
    assert!(
        harness
            .sessions()
            .open_session("interrupted-tools", Default::default())
            .await
            .is_err()
    );
    assert_eq!(encode_repo_session(&repo, "interrupted-tools").await, saved);
    assert!(harness.sessions().sessions().is_empty());
    let unchanged =
        SessionState::from_loaded(&repo.open("interrupted-tools").await.unwrap().loaded).unwrap();
    assert!(unchanged.get_entry("recovered-selection").is_none());
    assert_eq!(
        unchanged
            .find_open_operations(MAIN_LANE, None)
            .unwrap()
            .len(),
        1
    );
    drop(unchanged);

    policy(directory.path(), "delay-only");
    let session = harness
        .sessions()
        .open_session("interrupted-tools", Default::default())
        .await
        .unwrap();
    assert_eq!(session.snapshot().agent.active_tools, ["delay"]);
    assert_eq!(domain.rendered.lock().unwrap().len(), 1);
    assert!(
        domain
            .rendered
            .lock()
            .unwrap()
            .iter()
            .all(|rendered| rendered.tools == ["delay"])
    );
    assert!(session.history().get_entry("recovered-selection").is_some());
    assert!(session.pending_recovery().is_some());
    assert_eq!(
        session
            .history()
            .find_open_operations(MAIN_LANE, None)
            .unwrap()
            .len(),
        1
    );
    // Reopening performs no provider work and commits the already-accepted write only once;
    // explicit abandonment settles the open operation record.
    assert!(domain.requests(1).is_empty());
    assert!(session.abandon_interrupted().await.unwrap());
    assert!(
        session
            .history()
            .find_open_operations(MAIN_LANE, None)
            .unwrap()
            .is_empty()
    );
    harness.sessions().shutdown().await.unwrap();
}
