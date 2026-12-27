//! Pi command behavior exercised through the public RPC dispatch boundary.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use pi_agent::AgentOptions;
use pi_contract::{
    Command, CommandContext, CommandError, CommandOutcome, CommandSpec, Plugin, RegisterContext,
};
use pi_core::{ModelSpec, PluginId, ThinkingLevel};
use pi_plugin_prompts::{PromptTemplateLoaderOptions, PromptTemplatesPlugin};
use pi_plugin_skills::{SkillLoaderOptions, SkillsPlugin};
use pi_provider_core::{ProviderPlugin, ProviderRegisterContext};
use pi_rpc::rpc::dispatch;
use pi_runtime::PiRuntime;
use pi_session::{
    AgentMessage, CompactionSettings, CreateSessionOptions, InMemorySessionRepository,
    ModelSwitchPolicy, OpenSessionOptions, PreparedSessionGeneration, RepositorySessionFactory,
    Session, SessionEntry, SessionGenerationRequest, SessionHeader, SessionManager, SessionOptions,
    SessionRepository, SessionSetting, SessionSettingsWriter, SessionStore,
};
use pi_test_support::{ScriptedProviderPlugin, raw_json_value};
use serde_json::{Value, json};

#[derive(Clone)]
struct Models(Vec<ModelSpec>);

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for Models {
    fn id(&self) -> PluginId {
        PluginId::new("rpc-catalog")
    }
    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
        for model in &self.0 {
            context.register_model(model.clone())?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct Preferences(Mutex<Vec<SessionSetting>>);
impl SessionSettingsWriter for Preferences {
    fn write(&self, setting: SessionSetting) -> Result<(), String> {
        self.0.lock().unwrap().push(setting);
        Ok(())
    }
}

#[derive(Default)]
struct CatalogCommands;

#[pi_contract::plugin]
impl Plugin for CatalogCommands {
    fn id(&self) -> PluginId {
        PluginId::new("rpc-commands")
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        context.register_command(Arc::new(NamedCommand("zeta")))?;
        context.register_command(Arc::new(NamedCommand("alpha")))?;
        Ok(())
    }
}

struct NamedCommand(&'static str);

#[async_trait::async_trait]
impl Command for NamedCommand {
    fn spec(&self) -> CommandSpec {
        CommandSpec {
            name: self.0.into(),
            description: self.0.into(),
            argument_hint: None,
        }
    }

    async fn execute(&self, _: CommandContext, _: String) -> Result<CommandOutcome, CommandError> {
        Ok(CommandOutcome::Handled)
    }
}

fn models(names: &[&str]) -> Vec<ModelSpec> {
    names
        .iter()
        .map(|name| {
            let mut model = ModelSpec::new("scripted", *name, *name, "scripted");
            model.reasoning = true;
            model
        })
        .collect()
}

fn make_manager(
    models: Vec<ModelSpec>,
    policy: ModelSwitchPolicy,
    preferences: Arc<Preferences>,
) -> SessionManager {
    manager_with_repo_and_plugin(
        InMemorySessionRepository::new(),
        models,
        policy,
        preferences,
        None,
    )
}

fn manager_with_plugin(
    models: Vec<ModelSpec>,
    policy: ModelSwitchPolicy,
    preferences: Arc<Preferences>,
    plugin: Option<Arc<dyn Plugin>>,
) -> SessionManager {
    manager_with_repo_and_plugin(
        InMemorySessionRepository::new(),
        models,
        policy,
        preferences,
        plugin,
    )
}

fn manager_with_repo_and_plugin(
    repo: InMemorySessionRepository,
    models: Vec<ModelSpec>,
    policy: ModelSwitchPolicy,
    preferences: Arc<Preferences>,
    plugin: Option<Arc<dyn Plugin>>,
) -> SessionManager {
    SessionManager::new(RepositorySessionFactory::new(
        repo,
        move |request: SessionGenerationRequest| {
            let models = models.clone();
            let policy = policy.clone();
            let preferences = preferences.clone();
            let plugin = plugin.clone();
            async move {
                let cwd = request
                    .header_wire_fields
                    .get("cwd")
                    .and_then(|raw| serde_json::from_str::<PathBuf>(raw.get()).ok())
                    .unwrap_or_else(|| {
                        request
                            .session_file
                            .as_deref()
                            .and_then(Path::parent)
                            .unwrap_or_else(|| Path::new("."))
                            .to_path_buf()
                    });
                let mut builder = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted([]))
                    .provider(Models(models.clone()))
                    .plugin(PromptTemplatesPlugin::load(
                        PromptTemplateLoaderOptions::new(&cwd, cwd.join("agent")),
                    ))
                    .plugin(SkillsPlugin::load(SkillLoaderOptions::new(
                        &cwd,
                        cwd.join("agent"),
                    )))
                    .plugin(CatalogCommands)
                    .agent_options(AgentOptions {
                        provider_id: "scripted".into(),
                        model_id: models[0].id.clone(),
                        thinking_level: ThinkingLevel::Medium,
                        ..AgentOptions::default()
                    });
                if let Some(plugin) = plugin {
                    builder = builder.plugin_arc(plugin);
                }
                let runtime = builder.build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default()
                        .compaction(CompactionSettings {
                            enabled: false,
                            keep_recent_tokens: 1,
                            ..CompactionSettings::default()
                        })
                        .model_switch(policy)
                        .settings_writer(preferences),
                ))
            }
        },
    ))
}

struct SessionControls {
    cancel: bool,
}

struct TreeSummary;

#[pi_contract::plugin]
impl Plugin for TreeSummary {
    fn id(&self) -> PluginId {
        PluginId::new("rpc-tree-summary")
    }

    async fn session_before_tree(
        &self,
        _: &pi_contract::SessionPluginContext,
        event: &pi_contract::SessionBeforeTreeEvent,
    ) -> Result<Option<pi_contract::SessionBeforeTreeResult>, pi_contract::PluginError> {
        if !event.preparation.user_wants_summary {
            return Ok(None);
        }
        assert_eq!(
            event.preparation.custom_instructions.as_deref(),
            Some("Return the durable branch checkpoint.")
        );
        Ok(Some(pi_contract::SessionBeforeTreeResult {
            summary: Some(pi_contract::SessionTreeSummary {
                summary: "generated branch checkpoint".into(),
                details: Some(Arc::from(
                    serde_json::value::to_raw_value(&json!({"source":"rpc-test"})).unwrap(),
                )),
                usage: None,
            }),
            ..Default::default()
        }))
    }
}

struct NameObserver {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

#[pi_contract::plugin]
impl Plugin for NameObserver {
    fn id(&self) -> PluginId {
        PluginId::new("rpc-name-observer")
    }

    async fn session_info_changed(
        &self,
        _: &pi_contract::SessionPluginContext,
        _: &pi_contract::SessionInfoChangedEvent,
    ) -> Result<(), pi_contract::PluginError> {
        self.started.notify_one();
        self.release.notified().await;
        Ok(())
    }
}

#[tokio::test]
async fn session_name_response_does_not_wait_for_extension_observers() {
    let directory = tempfile::tempdir().unwrap();
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let manager = manager_with_plugin(
        models(&["a"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
        Some(Arc::new(NameObserver {
            started: started.clone(),
            release: release.clone(),
        })),
    );
    let session = create(&manager, directory.path()).await;
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        request(
            &session,
            json!({"type":"set_session_name", "name":"available immediately"}),
        ),
    )
    .await
    .unwrap();
    assert_eq!(response["success"], true);
    assert_eq!(
        success(&session, json!({"type":"get_state"})).await["sessionName"],
        "available immediately"
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    release.notify_one();
    manager.shutdown().await.unwrap();
}

#[pi_contract::plugin]
impl Plugin for SessionControls {
    fn id(&self) -> PluginId {
        PluginId::new("rpc-session-controls")
    }

    async fn session_before_switch(
        &self,
        _: &pi_contract::SessionPluginContext,
        _: &pi_contract::SessionBeforeSwitchEvent,
    ) -> Result<Option<pi_contract::SessionBeforeSwitchResult>, pi_contract::PluginError> {
        Ok(Some(pi_contract::SessionBeforeSwitchResult {
            cancel: self.cancel,
        }))
    }

    async fn session_before_fork(
        &self,
        _: &pi_contract::SessionPluginContext,
        _: &pi_contract::SessionBeforeForkEvent,
    ) -> Result<Option<pi_contract::SessionBeforeForkResult>, pi_contract::PluginError> {
        Ok(Some(pi_contract::SessionBeforeForkResult {
            cancel: self.cancel,
            skip_conversation_restore: false,
        }))
    }

    async fn session_before_compact(
        &self,
        _: &pi_contract::SessionPluginContext,
        event: &pi_contract::SessionBeforeCompactEvent,
    ) -> Result<Option<pi_contract::SessionBeforeCompactResult>, pi_contract::PluginError> {
        Ok(Some(pi_contract::SessionBeforeCompactResult {
            cancel: self.cancel,
            compaction: (!self.cancel).then(|| pi_session::CompactionEntry {
                first_kept_entry_id: None,
                from_hook: None,
                system_message: None,
                retained_entry_ids: Vec::new(),
                retained_tail: event.preparation.retained_tail.clone(),
                summary: event
                    .custom_instructions
                    .clone()
                    .unwrap_or_else(|| "summary".into()),
                tokens_before: event.preparation.tokens_before,
                details: Some(raw_json_value(&json!({"from":"plugin"}))),
                usage: None,
            }),
        }))
    }
}

#[tokio::test]
async fn session_cancellation_and_manual_compaction_match_rpc_responses() {
    for cancel in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let repo = InMemorySessionRepository::new();
        let manager = manager_with_repo_and_plugin(
            repo.clone(),
            models(&["a"]),
            ModelSwitchPolicy::default(),
            Arc::default(),
            Some(Arc::new(SessionControls { cancel })),
        );
        let empty = create(&manager, directory.path()).await;
        assert_eq!(
            request(&empty, json!({"type":"compact"})).await["error"],
            "Nothing to compact (session too small)"
        );
        let log = create_materialized_log(&repo, "control-history").await;
        let session_locator = log.storage_key().unwrap().to_string();
        append(
            &log,
            json!({"role":"user","content":"first question","timestamp":1}),
        )
        .await;
        append(&log, assistant("first answer", "stop")).await;
        let last_user = append(
            &log,
            json!({"role":"user","content":"second question","timestamp":3}),
        )
        .await;
        append(&log, assistant("second answer", "stop")).await;
        let session = manager
            .open_session(
                pi_session::SessionSource::Store(log),
                OpenSessionOptions::default(),
            )
            .await
            .unwrap();
        let before = session.history().header().id;
        let mut events = session.subscribe_run();
        let compact = request(
            &session,
            json!({"type":"compact", "customInstructions":"requested summary"}),
        )
        .await;
        let mut wire_events = Vec::new();
        let mut native_compaction_entry = false;
        let generation = session.current_generation();
        while let Ok(event) = events.events.try_recv() {
            if let pi_session::AgentSessionEvent::EntryAppended { entry, origin } = &event.event
                && matches!(entry.entry.as_ref(), SessionEntry::Compaction(_))
            {
                native_compaction_entry = true;
                assert_eq!(*origin, pi_session::EntryAppendOrigin::Compaction);
            }
            if let Some(event) = pi_rpc::json_wire::session_event_json(
                event.event,
                &generation,
                event.run_id.as_deref(),
            )
            .unwrap()
            {
                wire_events.push(event);
            }
        }
        assert!(
            wire_events
                .iter()
                .all(|event| event["type"] != "entry_appended")
        );
        if cancel {
            assert_eq!(compact["error"], "Compaction cancelled");
            for command in [
                json!({"type":"fork", "entryId":last_user}),
                json!({"type":"clone"}),
                json!({"type":"new_session"}),
                json!({"type":"switch_session", "sessionPath":session_locator}),
            ] {
                assert_eq!(success(&session, command).await, json!({"cancelled":true}));
                assert_eq!(session.history().header().id, before);
            }
        } else {
            assert_eq!(compact["success"], true, "{compact}");
            assert!(native_compaction_entry);
            let ended = wire_events
                .iter()
                .find(|event| event["type"] == "compaction_end")
                .unwrap();
            assert_eq!(ended["result"], compact["data"]);
            assert_eq!(compact["data"]["summary"], "requested summary");
            assert_eq!(compact["data"]["details"], json!({"from":"plugin"}));
            assert!(
                compact["data"]["estimatedTokensAfter"]
                    .as_u64()
                    .is_some_and(|tokens| tokens > 0),
                "{compact}"
            );
            assert!(compact["data"]["firstKeptEntryId"].is_string());
            assert_eq!(
                request(&session, json!({"type":"compact"})).await["error"],
                "Already compacted"
            );
        }
        manager.shutdown().await.unwrap();
    }
}

fn export_html(_: &Session, output: Option<&str>) -> Result<PathBuf, String> {
    Ok(PathBuf::from(output.unwrap_or("session.html")))
}

async fn request(session: &Session, command: Value) -> Value {
    dispatch(session, command, export_html).await.unwrap()
}

async fn success(session: &Session, command: Value) -> Value {
    let response = request(session, command).await;
    assert_eq!(response["success"], true, "{response}");
    response["data"].clone()
}

async fn create(manager: &SessionManager, cwd: &Path) -> Session {
    manager
        .create_session(
            CreateSessionOptions::ephemeral()
                .wire_field("cwd", &cwd)
                .unwrap(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn model_commands_respect_scope_thinking_defaults_and_single_choice() {
    let directory = tempfile::tempdir().unwrap();
    let policy = ModelSwitchPolicy {
        scope_patterns: vec!["scripted/a".into(), "scripted/b:low".into()],
        default_thinking_level: Some(ThinkingLevel::High),
        model_thinking_levels: [("scripted/b".into(), ThinkingLevel::Medium)].into(),
    };
    let manager = make_manager(models(&["a", "b", "c"]), policy, Arc::default());
    let session = create(&manager, directory.path()).await;
    assert_eq!(
        success(&session, json!({"type":"get_available_models"})).await["models"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
    let next = success(&session, json!({"type":"cycle_model"})).await;
    assert_eq!(next["model"]["id"], "b");
    assert_eq!(next["thinkingLevel"], "low");
    assert_eq!(next["isScoped"], true);
    assert_eq!(
        success(&session, json!({"type":"cycle_model"})).await["thinkingLevel"],
        "high"
    );
    success(
        &session,
        json!({"type":"set_model","provider":"scripted","modelId":"b"}),
    )
    .await;
    assert_eq!(
        success(&session, json!({"type":"get_state"})).await["thinkingLevel"],
        "medium"
    );
    let missing = request(
        &session,
        json!({"type":"set_model","id":"missing","provider":"scripted","modelId":"unknown"}),
    )
    .await;
    assert_eq!(
        missing,
        json!({"type":"response","id":"missing","command":"set_model","success":false,"error":"Model not found: scripted/unknown"})
    );
    success(
        &session,
        json!({"type":"set_thinking_level","level":"high"}),
    )
    .await;
    assert_eq!(
        success(&session, json!({"type":"cycle_thinking_level"})).await["level"],
        "off"
    );
    assert_eq!(
        success(&session, json!({"type":"get_available_thinking_levels"})).await["levels"],
        json!(["off", "minimal", "low", "medium", "high"])
    );
    manager.shutdown().await.unwrap();

    let single = make_manager(
        models(&["only"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
    );
    let session = create(&single, directory.path()).await;
    assert_eq!(
        success(&session, json!({"type":"cycle_model"})).await,
        Value::Null
    );
    single.shutdown().await.unwrap();

    let unmatched = make_manager(
        models(&["a", "b"]),
        ModelSwitchPolicy {
            scope_patterns: vec!["missing/*".into()],
            ..ModelSwitchPolicy::default()
        },
        Arc::default(),
    );
    let session = create(&unmatched, directory.path()).await;
    let cycle = success(&session, json!({"type":"cycle_model"})).await;
    assert_eq!(cycle["model"]["id"], "b");
    assert_eq!(cycle["isScoped"], false);
    unmatched.shutdown().await.unwrap();
}

#[tokio::test]
async fn command_catalog_preserves_resource_kind_and_file_provenance() {
    let directory = tempfile::tempdir().unwrap();
    let prompt_root = directory.path().join(".pi/prompts");
    let skill_root = directory.path().join(".pi/skills/review");
    std::fs::create_dir_all(&prompt_root).unwrap();
    std::fs::create_dir_all(&skill_root).unwrap();
    std::fs::write(
        prompt_root.join("explain.md"),
        "---\ndescription: Explain code\n---\nExplain $1",
    )
    .unwrap();
    std::fs::write(
        skill_root.join("SKILL.md"),
        "---\nname: review\ndescription: Review code\n---\nReview code carefully.",
    )
    .unwrap();
    let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
    let session = create(&manager, directory.path()).await;
    let result = success(&session, json!({"type":"get_commands"})).await;
    let commands = result["commands"].as_array().unwrap();
    assert_eq!(
        commands
            .iter()
            .take(4)
            .map(|command| command["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["zeta", "alpha", "explain", "skill:review"]
    );
    for (name, source, path, base) in [
        (
            "explain",
            "prompt",
            prompt_root.join("explain.md"),
            prompt_root.clone(),
        ),
        (
            "skill:review",
            "skill",
            skill_root.join("SKILL.md"),
            directory.path().join(".pi/skills"),
        ),
    ] {
        let command = commands
            .iter()
            .find(|command| command["name"] == name)
            .unwrap();
        assert_eq!(command["source"], source);
        assert_eq!(
            command["sourceInfo"],
            json!({"path":path,"source":"local","scope":"project","origin":"top-level","baseDir":base})
        );
    }
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_commands_exposes_cross_source_extension_and_prompt_with_source_info() {
    let directory = tempfile::tempdir().unwrap();
    let prompt_root = directory.path().join(".pi/prompts");
    std::fs::create_dir_all(&prompt_root).unwrap();
    // `alpha` collides by name with CatalogCommands' Extension command `alpha`.
    std::fs::write(
        prompt_root.join("alpha.md"),
        "---\ndescription: Alpha prompt template\n---\nAlpha $1",
    )
    .unwrap();

    let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
    let session = create(&manager, directory.path()).await;
    let result = success(&session, json!({"type":"get_commands"})).await;
    let commands = result["commands"].as_array().unwrap();

    let alpha_entries: Vec<&Value> = commands
        .iter()
        .filter(|command| command["name"] == "alpha")
        .collect();
    assert_eq!(alpha_entries.len(), 2);
    assert_eq!(alpha_entries[0]["source"], "extension");
    assert_eq!(alpha_entries[1]["source"], "prompt");
    assert_eq!(
        alpha_entries[1]["sourceInfo"],
        json!({
            "path": prompt_root.join("alpha.md"),
            "source": "local",
            "scope": "project",
            "origin": "top-level",
            "baseDir": prompt_root,
        })
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn session_metadata_has_stable_entry_identity_and_label_timestamp() {
    let directory = tempfile::tempdir().unwrap();
    let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
    let session = create(&manager, directory.path()).await;
    let mut events = session.subscribe_run().events;
    success(
        &session,
        json!({"type":"set_session_name", "name":"checkpoint"}),
    )
    .await;
    let entries = success(&session, json!({"type":"get_entries"})).await;
    let name_entry = entries["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["type"] == "session_info")
        .unwrap()
        .clone();
    let name_id = name_entry["id"].as_str().unwrap();
    assert_eq!(name_entry["name"], "checkpoint");
    assert_eq!(entries["leafId"], name_id);
    let event = events.try_recv().unwrap();
    let pi_session::AgentSessionEvent::EntryAppended { entry, .. } = event.event else {
        panic!("metadata must publish an entry")
    };
    assert_eq!(entry.id, name_id);
    session
        .navigation()
        .set_label(name_id, Some("bookmark".into()))
        .await
        .unwrap();
    let labels = success(&session, json!({"type":"get_entries", "since":name_id})).await;
    let label_entry = &labels["entries"][0];
    assert_eq!(label_entry["type"], "label");
    assert_eq!(label_entry["parentId"], name_id);
    assert_eq!(label_entry["targetId"], name_id);
    assert_eq!(label_entry["label"], "bookmark");
    let tree = success(&session, json!({"type":"get_tree"})).await;
    fn find_node<'a>(nodes: &'a Value, id: &str) -> Option<&'a Value> {
        nodes.as_array()?.iter().find_map(|node| {
            if node["entry"]["id"] == id {
                Some(node)
            } else {
                find_node(&node["children"], id)
            }
        })
    }
    let node = find_node(&tree["tree"], name_id).unwrap();
    assert_eq!(node["label"], "bookmark");
    assert_eq!(node["labelTimestamp"], label_entry["timestamp"]);
    session.navigation().set_label(name_id, None).await.unwrap();
    let tree = success(&session, json!({"type":"get_tree"})).await;
    let node = find_node(&tree["tree"], name_id).unwrap();
    assert!(node.get("label").is_none());
    assert!(node.get("labelTimestamp").is_none());
    let persisted = session.history().load().unwrap();
    assert!(persisted.entries.iter().any(|record| record.id == name_id));
    assert!(
        persisted
            .entries
            .iter()
            .any(|record| record.id == label_entry["id"].as_str().unwrap())
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn native_tree_navigation_and_labels_use_public_rpc_commands() {
    let log = SessionStore::ephemeral(
        SessionHeader::new("rpc-tree"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    append(
        &log,
        json!({"role":"user","content":"root question","timestamp":1}),
    )
    .await;
    let root = append(&log, assistant("root answer", "stop")).await;
    append(
        &log,
        json!({"role":"user","content":"branch work","timestamp":3}),
    )
    .await;
    let branch = append(&log, assistant("branch answer", "stop")).await;
    let manager = manager_with_plugin(
        models(&["a"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
        Some(Arc::new(TreeSummary)),
    );
    let session = manager
        .open_session(
            pi_session::SessionSource::Store(log),
            OpenSessionOptions::default(),
        )
        .await
        .unwrap();

    assert_eq!(
        success(
            &session,
            json!({"type":"navigate_tree","entryId":root,"summarize":false})
        )
        .await,
        json!({"cancelled":false})
    );
    let checked_out = success(&session, json!({"type":"get_tree"})).await;
    assert_eq!(checked_out["leafId"], root);
    assert_eq!(
        success(
            &session,
            json!({"type":"set_label","entryId":root,"label":"bookmark"})
        )
        .await,
        Value::Null
    );
    let labelled = success(&session, json!({"type":"get_tree"})).await;
    assert!(labelled["tree"].to_string().contains("bookmark"));

    success(
        &session,
        json!({"type":"navigate_tree","entryId":branch,"summarize":false}),
    )
    .await;
    assert_eq!(
        success(
            &session,
            json!({
                "type":"navigate_tree",
                "entryId":root,
                "summarize":true,
                "customInstructions":"Return the durable branch checkpoint.",
                "label":"summary bookmark"
            })
        )
        .await,
        json!({"cancelled":false})
    );
    let entries = success(&session, json!({"type":"get_entries"})).await;
    assert!(entries["entries"].as_array().unwrap().iter().any(|entry| {
        entry["type"] == "branch_summary"
            && entry["summary"] == "generated branch checkpoint"
            && entry["parentId"] == root
    }));
    assert!(
        entries["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| { entry["type"] == "label" && entry["label"] == "summary bookmark" })
    );

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn preference_commands_persist_through_the_product_writer_and_return_empty_success() {
    let directory = tempfile::tempdir().unwrap();
    let preferences = Arc::new(Preferences::default());
    let manager = make_manager(
        models(&["a"]),
        ModelSwitchPolicy::default(),
        preferences.clone(),
    );
    let session = create(&manager, directory.path()).await;
    for command in [
        json!({"type":"set_steering_mode","mode":"all"}),
        json!({"type":"set_follow_up_mode","mode":"all"}),
        json!({"type":"set_auto_compaction","enabled":true}),
        json!({"type":"set_auto_retry","enabled":false}),
        json!({"type":"abort_retry"}),
        json!({"type":"abort_bash"}),
    ] {
        let response = request(&session, command.clone()).await;
        assert_eq!(
            response,
            json!({"type":"response","command":command["type"],"success":true})
        );
    }
    assert_eq!(preferences.0.lock().unwrap().len(), 4);
    let state = success(&session, json!({"type":"get_state"})).await;
    assert_eq!(state["steeringMode"], "all");
    assert_eq!(state["followUpMode"], "all");
    assert_eq!(state["autoCompactionEnabled"], true);
    assert_eq!(state["autoRetryEnabled"], false);
    assert_eq!(
        request(&session, json!({"type":"set_auto_retry","enabled":true})).await,
        json!({"type":"response","command":"set_auto_retry","success":true})
    );
    assert_eq!(
        success(&session, json!({"type":"get_state"})).await["autoRetryEnabled"],
        true
    );
    assert_eq!(
        success(&session, json!({"type":"clear_queue"})).await,
        json!({"steering":[],"followUp":[]})
    );
    manager.shutdown().await.unwrap();
}

fn assistant(text: &str, reason: &str) -> Value {
    json!({"role":"assistant","content":[{"type":"text","text":text}],"api":"scripted","provider":"scripted","model":"a","usage":pi_core::Usage::default(),"stopReason":reason,"timestamp":2})
}

async fn create_materialized_log(repo: &InMemorySessionRepository, id: &str) -> SessionStore {
    let header = SessionHeader::new(id);
    let journal = repo.create(&header).await.unwrap();
    let log = SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
    log.materialize().await.unwrap();
    log
}

async fn append(log: &SessionStore, message: Value) -> String {
    let message: AgentMessage = serde_json::from_value(message).unwrap();
    log.append_session_record(SessionEntry::message(message))
        .await
        .unwrap()
        .id
        .clone()
}

#[tokio::test]
async fn history_queries_preserve_messages_labels_and_last_reply_semantics() {
    let log = SessionStore::ephemeral(
        SessionHeader::new("rpc-history"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let user = json!({"role":"user","content":"first","timestamp":1,"futureField":{"keep":true}});
    let user_id = append(&log, user.clone()).await;
    append(
        &log,
        json!({"role":"user","content":[{"type":"image","data":"YWJj","mimeType":"image/png"}],"timestamp":1}),
    )
    .await;
    append(&log, assistant("previous", "stop")).await;
    append(&log, assistant("  partial reply\n", "aborted")).await;
    let hidden_bash = json!({"role":"bashExecution","command":"pwd","output":"/repo","exitCode":0,"cancelled":false,"truncated":false,"excludeFromContext":true,"timestamp":2});
    append(&log, hidden_bash.clone()).await;
    let opaque =
        json!({"role":"futureRole", "content":"opaque", "future":{"retained":true}, "timestamp":2});
    append(&log, opaque.clone()).await;
    let last_id = append(&log, assistant("", "error")).await;
    log.set_label(&user_id, Some("first turn".into()))
        .await
        .unwrap();
    let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
    let session = manager
        .open_session(
            pi_session::SessionSource::Store(log),
            OpenSessionOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        success(&session, json!({"type":"get_last_assistant_text"})).await,
        json!({"text":"partial reply"})
    );
    let messages = success(&session, json!({"type":"get_messages"})).await;
    assert_eq!(messages["messages"][0], user);
    assert!(
        messages["messages"]
            .as_array()
            .unwrap()
            .contains(&hidden_bash)
    );
    assert!(messages["messages"].as_array().unwrap().contains(&opaque));
    assert_eq!(
        success(&session, json!({"type":"get_state"})).await["messageCount"],
        7
    );
    assert_eq!(
        success(&session, json!({"type":"get_fork_messages"})).await,
        json!({"messages":[{"entryId":user_id,"text":"first"}]})
    );
    let entries = success(&session, json!({"type":"get_entries","since":last_id})).await;
    assert!(
        entries["entries"]
            .as_array()
            .unwrap()
            .iter()
            .all(|entry| entry["id"] != last_id)
    );
    let tree = success(&session, json!({"type":"get_tree"})).await;
    assert_eq!(tree["tree"][0]["label"], "first turn");
    let stats = success(&session, json!({"type":"get_session_stats"})).await;
    assert_eq!(stats["userMessages"], 2);
    assert_eq!(stats["assistantMessages"], 3);
    assert_eq!(stats["totalMessages"], 7);
    let error = request(
        &session,
        json!({"type":"get_entries","since":"missing","id":"entries"}),
    )
    .await;
    assert_eq!(error["id"], "entries");
    assert_eq!(error["error"], "Entry not found: missing");
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn session_controls_clone_non_message_entries_and_fork_only_user_messages() {
    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let manager = manager_with_repo_and_plugin(
        repo.clone(),
        models(&["a"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
        None,
    );
    let session = create(&manager, directory.path()).await;
    assert_eq!(
        success(&session, json!({"type":"get_last_assistant_text"})).await,
        json!({})
    );
    assert_eq!(
        success(
            &session,
            json!({"type":"export_html","outputPath":"report.html"})
        )
        .await,
        json!({"path":"report.html"})
    );
    assert_eq!(
        request(&session, json!({"type":"set_session_name","name":" \n "})).await["success"],
        false
    );
    success(
        &session,
        json!({"type":"set_session_name","name":"  example  "}),
    )
    .await;
    assert_eq!(
        success(&session, json!({"type":"get_state"})).await["sessionName"],
        "example"
    );
    let log = create_materialized_log(&repo, "rpc-saved").await;
    let saved_locator = log.storage_key().unwrap().to_string();
    let user = append(
        &log,
        json!({"role":"user","content":"fork text","timestamp":1}),
    )
    .await;
    let assistant = append(&log, assistant("reply", "stop")).await;
    log.append_session_record(SessionEntry::ModelChange(pi_session::ModelChangeEntry {
        provider: "scripted".into(),
        model_id: "a".into(),
    }))
    .await
    .unwrap();
    assert_eq!(
        success(
            &session,
            json!({"type":"switch_session","sessionPath":saved_locator})
        )
        .await,
        json!({"cancelled":false})
    );
    assert_eq!(
        success(&session, json!({"type":"clone"})).await,
        json!({"cancelled":false})
    );
    assert_eq!(
        request(&session, json!({"type":"fork","entryId":assistant})).await["error"],
        "Invalid entry ID for forking"
    );
    assert_eq!(
        request(&session, json!({"type":"fork","entryId":"missing"})).await["error"],
        "Invalid entry ID for forking"
    );
    assert_eq!(
        success(&session, json!({"type":"fork","entryId":user})).await,
        json!({"text":"fork text","cancelled":false})
    );
    assert_eq!(
        success(
            &session,
            json!({"type":"new_session","parentSession":"parent.jsonl"})
        )
        .await,
        json!({"cancelled":false})
    );
    let metadata = session.history().header().metadata.unwrap();
    let metadata: Value = serde_json::from_str(metadata.get()).unwrap();
    assert_eq!(metadata["pi.coding-agent.parentSession"], "parent.jsonl");
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn configuration_stays_in_history_and_native_updates_without_extra_rpc_entry_events() {
    let directory = tempfile::tempdir().unwrap();
    let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
    let session = create(&manager, directory.path()).await;
    let generation = session.current_generation();
    let mut native = session.subscribe_run();
    let before = success(&session, json!({"type":"get_entries"})).await;
    success(
        &session,
        json!({"type":"set_model","provider":"scripted","modelId":"a"}),
    )
    .await;
    let event = native.events.recv().await.unwrap();
    let pi_session::AgentSessionEvent::EntryAppended { entry, origin } = &event.event else {
        panic!("native update missing: {:?}", event.event);
    };
    assert_eq!(*origin, pi_session::EntryAppendOrigin::Configuration);
    assert!(matches!(entry.entry.as_ref(), SessionEntry::ModelChange(_)));
    let model_record = entry.clone();
    let after = success(&session, json!({"type":"get_entries"})).await;
    assert_eq!(
        after["entries"].as_array().unwrap().len(),
        before["entries"].as_array().unwrap().len() + 1
    );
    assert_eq!(
        after["entries"].as_array().unwrap().last().unwrap()["id"],
        entry.id
    );
    assert_eq!(
        pi_rpc::json_wire::session_event_json(event.event, &generation, event.run_id.as_deref())
            .unwrap(),
        None
    );
    // The adapter must use provenance, not a blanket model_change payload filter.
    let explicit = pi_session::AgentSessionEvent::EntryAppended {
        entry: model_record,
        origin: pi_session::EntryAppendOrigin::Explicit,
    };
    assert_eq!(
        pi_rpc::json_wire::session_event_json(explicit, &generation, None)
            .unwrap()
            .unwrap()["entry"]["type"],
        "model_change"
    );

    let id = session
        .navigation()
        .append_custom_entry("explicit", Some(raw_json_value(&json!({"keep":false}))))
        .await
        .unwrap();
    let event = native.events.recv().await.unwrap();
    let wire =
        pi_rpc::json_wire::session_event_json(event.event, &generation, event.run_id.as_deref())
            .unwrap()
            .unwrap();
    assert_eq!(wire["type"], "entry_appended");
    assert_eq!(wire["entry"]["id"], id);
    assert_eq!(wire["entry"]["data"], json!({"keep":false}));
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn custom_message_provenance_keeps_history_and_emits_only_message_lifecycle() {
    let directory = tempfile::tempdir().unwrap();
    let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
    let session = create(&manager, directory.path()).await;
    let generation = session.current_generation();
    let mut native = session.subscribe_run();
    let message = pi_core::CustomMessageInput {
        custom_type: "fixture".into(),
        content: pi_core::CustomMessageContent::Text("hello".into()),
        display: false,
        details: Some(raw_json_value(&json!({"kept":false}))),
    }
    .into_message(42);
    let id = session
        .navigation()
        .append_custom_message(message)
        .await
        .unwrap();
    let mut wires = Vec::new();
    let mut entries = Vec::new();
    while let Ok(event) = native.events.try_recv() {
        if let pi_session::AgentSessionEvent::EntryAppended { entry, .. } = &event.event {
            entries.push(entry.id.clone());
        }
        if let Some(wire) =
            pi_rpc::json_wire::session_event_json(event.event, &generation, event.run_id.as_deref())
                .unwrap()
        {
            wires.push(wire);
        }
    }
    assert_eq!(
        entries,
        std::slice::from_ref(&id),
        "native history update remains visible"
    );
    assert_eq!(
        wires
            .iter()
            .map(|v| v["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["message_start", "message_end"]
    );
    assert_eq!(wires[0]["message"], wires[1]["message"]);
    assert_eq!(wires[1]["message"]["details"], json!({"kept":false}));
    let history = success(&session, json!({"type":"get_entries"})).await;
    assert!(
        history["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["id"] == id && entry["type"] == "custom_message")
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn shell_message_provenance_keeps_history_without_an_extra_entry_notification() {
    struct Shell;
    #[pi_contract::plugin]
    impl Plugin for Shell {
        fn id(&self) -> PluginId {
            PluginId::new("shell-fixture")
        }
        async fn user_bash(
            &self,
            _: &pi_contract::SessionPluginContext,
            _: &pi_contract::UserBashEvent,
        ) -> Result<Option<pi_contract::UserBashOverride>, pi_contract::PluginError> {
            Ok(Some(pi_contract::UserBashOverride::Result(
                pi_contract::UserBashResult {
                    output: "fixture output".into(),
                    exit_code: Some(0),
                    cancelled: false,
                    truncated: false,
                    full_output_path: None,
                },
            )))
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let manager = manager_with_plugin(
        models(&["a"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
        Some(Arc::new(Shell)),
    );
    let session = create(&manager, directory.path()).await;
    let generation = session.current_generation();
    let mut native = session.subscribe_run();
    assert_eq!(
        success(&session, json!({"type":"bash", "command":"fixture"})).await["output"],
        "fixture output"
    );
    let mut entries = Vec::new();
    while let Ok(event) = native.events.try_recv() {
        if let pi_session::AgentSessionEvent::EntryAppended { entry, .. } = &event.event {
            entries.push(entry.id.clone());
        }
        assert_ne!(
            pi_rpc::json_wire::session_event_json(
                event.event,
                &generation,
                event.run_id.as_deref()
            )
            .unwrap()
            .map(|value| value["type"].clone()),
            Some(json!("entry_appended"))
        );
    }
    assert_eq!(entries.len(), 1);
    let history = success(&session, json!({"type":"get_entries"})).await;
    assert!(
        history["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["id"] == entries[0] && entry["message"]["role"] == "bashExecution")
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn bash_hook_error_response_uses_the_raw_typed_message() {
    struct FailingShell;
    #[pi_contract::plugin]
    impl Plugin for FailingShell {
        fn id(&self) -> PluginId {
            PluginId::new("js-adapter")
        }
        async fn user_bash(
            &self,
            _: &pi_contract::SessionPluginContext,
            _: &pi_contract::UserBashEvent,
        ) -> Result<Option<pi_contract::UserBashOverride>, pi_contract::PluginError> {
            Err(pi_contract::PluginError::Hook {
                plugin_id: PluginId::new("fixture"),
                hook: "user_bash",
                source_path: Some("fixture.mjs".into()),
                message: "bash boom".into(),
            })
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let manager = manager_with_plugin(
        models(&["a"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
        Some(Arc::new(FailingShell)),
    );
    let session = create(&manager, directory.path()).await;
    let result = request(&session, json!({"type":"bash","command":"must not run"})).await;
    assert_eq!(result["error"], "bash boom");
    let diagnostics = session.catalog().plugin_diagnostics();
    assert_eq!(diagnostics.len(), 1);
    assert!(
        diagnostics[0]
            .message
            .contains("fixture failed in user_bash")
    );
    manager.shutdown().await.unwrap();
}

struct HeldRun {
    entered: Arc<tokio::sync::Notify>,
}

#[pi_contract::plugin]
impl Plugin for HeldRun {
    fn id(&self) -> PluginId {
        PluginId::new("rpc-held-run")
    }

    async fn agent_start(
        &self,
        context: pi_contract::AgentPluginContext,
        _: pi_contract::AgentStartEvent,
    ) -> Result<(), pi_contract::PluginError> {
        self.entered.notify_one();
        context.signal().wait().await;
        Ok(())
    }
}

#[tokio::test]
async fn busy_prompt_returns_the_raw_error_without_changing_contextual_display() {
    let directory = tempfile::tempdir().unwrap();
    let entered = Arc::new(tokio::sync::Notify::new());
    let manager = manager_with_plugin(
        models(&["a"]),
        ModelSwitchPolicy::default(),
        Arc::default(),
        Some(Arc::new(HeldRun {
            entered: entered.clone(),
        })),
    );
    let session = create(&manager, directory.path()).await;
    assert_eq!(
        success(&session, json!({"type":"prompt", "message":"held"})).await,
        json!({"disposition":"started"})
    );
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    let response = request(&session, json!({"type":"prompt", "message":"not queued"})).await;
    let contextual = session
        .prompt_with_streaming_behavior_and_receipt("not queued either", None, |_| {})
        .await
        .unwrap_err();
    success(&session, json!({"type":"abort"})).await;
    manager.shutdown().await.unwrap();

    let expected = "Agent is already processing. Specify streamingBehavior ('steer' or 'followUp') to queue the message.";
    assert_eq!(response["success"], false);
    assert_eq!(response["error"], expected);
    assert_eq!(
        contextual.to_string(),
        format!("runtime operation failed: {expected}")
    );
}

#[tokio::test]
async fn all_model_response_surfaces_preserve_optional_catalog_metadata() {
    let directory = tempfile::tempdir().unwrap();
    let catalog = models(&["a", "b"])
        .into_iter()
        .map(|model| {
            let mut value = serde_json::to_value(model).unwrap();
            value["promptCache"] = json!({"short":30.0,"long":300.0});
            value["samplingParamsByThinkingLevel"] =
                json!({"off":{"temperature":0,"custom":null},"high":{}});
            serde_json::from_value(value).unwrap()
        })
        .collect();
    let manager = make_manager(catalog, ModelSwitchPolicy::default(), Arc::default());
    let session = create(&manager, directory.path()).await;
    let assert_metadata = |model: &Value| {
        assert_eq!(model["promptCache"], json!({"short":30.0,"long":300.0}));
        assert_eq!(
            model["samplingParamsByThinkingLevel"],
            json!({"off":{"temperature":0,"custom":null},"high":{}})
        );
    };
    assert_metadata(&success(&session, json!({"type":"get_state"})).await["model"]);
    for model in success(&session, json!({"type":"get_available_models"})).await["models"]
        .as_array()
        .unwrap()
    {
        assert_metadata(model);
    }
    assert_metadata(
        &success(
            &session,
            json!({"type":"set_model","provider":"scripted","modelId":"b"}),
        )
        .await,
    );
    assert_metadata(&success(&session, json!({"type":"cycle_model"})).await["model"]);
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn last_assistant_text_matches_executed_legacy_oracle() {
    let corpus: Value =
        serde_json::from_str(include_str!("../fixtures/rpc-last-text.json")).unwrap();
    for case in corpus["cases"].as_array().unwrap() {
        let log = SessionStore::ephemeral(
            SessionHeader::new("last-text"),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        for input in case["messages"].as_array().unwrap() {
            let mut message = assistant("", input["stopReason"].as_str().unwrap());
            message["content"] = input["content"].clone();
            append(&log, message).await;
        }
        let manager = make_manager(models(&["a"]), ModelSwitchPolicy::default(), Arc::default());
        let session = manager
            .open_session(
                pi_session::SessionSource::Store(log),
                OpenSessionOptions::default(),
            )
            .await
            .unwrap();
        assert_eq!(
            success(&session, json!({"type":"get_last_assistant_text"})).await,
            case["expected"],
            "legacy case: {}",
            case["name"],
        );
        manager.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn rpc_get_state_reports_pending_recovery_and_resume_interrupted_streams_completion() {
    use pi_contract::{Tool, ToolContext, ToolError, ToolSpec, ToolUpdateSink};
    use pi_core::{ToolCallId, ToolReplay, ToolResult};
    use pi_session::{
        LaneRecordEntry, MAIN_LANE, NewLaneRecord, OperationIntent, ProvisionedEntry, StepKind,
    };
    use pi_test_support::ScriptedTurn;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct RpcSafeEcho(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Tool for RpcSafeEcho {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "safe_echo".to_string(),
                label: "Safe Echo".to_string(),
                description: "Safe echo".to_string(),
                parameters: raw_json_value(
                    &json!({"type": "object", "properties": {"v": {"type": "string"}}}),
                ),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: pi_core::ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }
        fn replay_policy(&self) -> ToolReplay {
            ToolReplay::Safe
        }
        async fn execute(
            &self,
            _ctx: ToolContext,
            _id: ToolCallId,
            params: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            let parsed: Value = serde_json::from_str(params.get()).unwrap_or_default();
            Ok(ToolResult::text(
                parsed
                    .get("v")
                    .and_then(Value::as_str)
                    .unwrap_or("replayed")
                    .to_string(),
            ))
        }
    }

    struct RpcRecoveryTools(Arc<AtomicUsize>);
    #[pi_contract::plugin]
    impl Plugin for RpcRecoveryTools {
        fn id(&self) -> PluginId {
            PluginId::new("rpc-recovery-tools")
        }
        fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            context.register_tool(Arc::new(RpcSafeEcho(Arc::clone(&self.0))))?;
            Ok(())
        }
    }

    let safe_runs = Arc::new(AtomicUsize::new(0));
    let safe_runs_for_factory = Arc::clone(&safe_runs);
    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        move |_request: SessionGenerationRequest| {
            let safe_runs = Arc::clone(&safe_runs_for_factory);
            async move {
                let runtime = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "RPC resumed cleanly".to_string(),
                    )]))
                    .provider(Models(models(&["a"])))
                    .plugin(RpcRecoveryTools(safe_runs))
                    .agent_options(AgentOptions {
                        provider_id: "scripted".into(),
                        model_id: "a".into(),
                        thinking_level: ThinkingLevel::Off,
                        active_tools: vec!["safe_echo".to_string()],
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        },
    ));

    // 1. Settled session must omit `pendingRecovery` so v3 RPC `get_state` shape stays intact.
    let settled = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let settled_state = success(&settled, json!({"type": "get_state"})).await;
    assert!(
        settled_state.get("pendingRecovery").is_none(),
        "settled session must omit pendingRecovery: {settled_state}"
    );
    manager.shutdown().await.unwrap();

    // 2. Build an interrupted v4 log with a `ToolReplay::Safe` in-flight tool call.
    let log = SessionStore::ephemeral(
        SessionHeader::new("rpc-interrupted"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let user_entry: SessionEntry = serde_json::from_value(json!({
        "type": "message",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": "check safe_echo"}],
            "timestamp": 100
        }
    }))
    .unwrap();
    let user_msg = match &user_entry {
        SessionEntry::Message(entry) => entry.message.clone(),
        _ => unreachable!(),
    };
    let user_prov = ProvisionedEntry {
        id: "u1".to_string(),
        entry: Arc::new(user_entry),
    };
    log.append_record(NewLaneRecord {
        id: "run-rpc-1".to_string(),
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
        id: "step-rpc-1".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::StepAttempt {
            run_id: "run-rpc-1".to_string(),
            step: StepKind::Assistant,
            attempt: 1,
            result_entry_id: "a1".to_string(),
            compaction_reason: None,
        }),
    })
    .await
    .unwrap();
    let assistant_entry: SessionEntry = serde_json::from_value(json!({
        "type": "message",
        "message": {
            "role": "assistant",
            "content": [{
                "type": "toolCall",
                "id": "call-safe-1",
                "name": "safe_echo",
                "arguments": {"v": "hello-rpc"}
            }],
            "api": "scripted",
            "provider": "scripted",
            "model": "a",
            "usage": {
                "input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2,
                "cost": {"input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0}
            },
            "stopReason": "toolUse",
            "timestamp": 103
        }
    }))
    .unwrap();
    log.append_entry(
        ProvisionedEntry {
            id: "a1".to_string(),
            entry: Arc::new(assistant_entry),
        },
        MAIN_LANE,
    )
    .await
    .unwrap();
    log.append_record(NewLaneRecord {
        id: "ts-rpc-1".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::ToolStarted {
            run_id: "run-rpc-1".to_string(),
            assistant_entry_id: "a1".to_string(),
            tool_index: 0,
            tool_call_id: "call-safe-1".to_string(),
            tool_name: "safe_echo".to_string(),
            effective_args: raw_json_value(&json!({"v": "hello-rpc"})),
            replay: ToolReplay::Safe,
            result_entry_id: "tr1".to_string(),
        }),
    })
    .await
    .unwrap();

    let manager2 = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        {
            let safe_runs = Arc::clone(&safe_runs);
            move |_request: SessionGenerationRequest| {
                let safe_runs = Arc::clone(&safe_runs);
                async move {
                    let runtime = PiRuntime::builder()
                        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                            "RPC resumed cleanly".to_string(),
                        )]))
                        .provider(Models(models(&["a"])))
                        .plugin(RpcRecoveryTools(safe_runs))
                        .agent_options(AgentOptions {
                            provider_id: "scripted".into(),
                            model_id: "a".into(),
                            thinking_level: ThinkingLevel::Off,
                            active_tools: vec!["safe_echo".to_string()],
                            ..AgentOptions::default()
                        })
                        .build()?;
                    Ok(PreparedSessionGeneration::new(
                        runtime,
                        SessionOptions::default(),
                    ))
                }
            }
        },
    ));
    let resumed = manager2
        .open_session(
            pi_session::SessionSource::Store(log.clone()),
            OpenSessionOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(safe_runs.load(Ordering::SeqCst), 0);

    let pending_state = success(&resumed, json!({"type": "get_state"})).await;
    assert_eq!(pending_state["pendingRecovery"]["runId"], "run-rpc-1");
    assert_eq!(
        pending_state["pendingRecovery"]["phase"]["type"],
        "tool_batch"
    );
    assert_eq!(
        pending_state["pendingRecovery"]["unresolvedTools"][0]["toolName"],
        "safe_echo"
    );
    assert_eq!(
        pending_state["pendingRecovery"]["unresolvedTools"][0]["canReplaySafely"],
        true
    );

    let mut sub = resumed.subscribe_run();
    let resume_resp = success(&resumed, json!({"type": "resume_interrupted"})).await;
    assert_eq!(resume_resp["status"], "completed");
    assert_eq!(safe_runs.load(Ordering::SeqCst), 1);

    let mut saw_settled = false;
    while let Ok(ev) = sub.events.try_recv() {
        if matches!(
            ev.event,
            pi_session::AgentSessionEvent::AgentSettled { aborted: false }
        ) {
            saw_settled = true;
        }
    }
    assert!(
        saw_settled,
        "resume_interrupted must stream session completion events"
    );
    assert_eq!(
        success(&resumed, json!({"type": "get_last_assistant_text"})).await["text"],
        "RPC resumed cleanly"
    );
    let post_state = success(&resumed, json!({"type": "get_state"})).await;
    assert!(post_state.get("pendingRecovery").is_none());
    manager2.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_session_stats_exposes_context_budget_before_after_and_on_restore() {
    use pi_test_support::ScriptedTurn;

    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo.clone(),
        move |_request: SessionGenerationRequest| async move {
            let runtime = PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                    "budget reply".to_string(),
                )]))
                .provider(Models(models(&["a"])))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "a".into(),
                    thinking_level: ThinkingLevel::Off,
                    system_prompt: "You are a concise coding assistant.".to_string(),
                    ..AgentOptions::default()
                })
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default()
                    .context_window(100_000)
                    .compaction(CompactionSettings {
                        enabled: true,
                        reserve_tokens: 7_000,
                        ..CompactionSettings::default()
                    }),
            ))
        },
    ));
    let session = create(&manager, directory.path()).await;

    let before = success(&session, json!({"type": "get_session_stats"})).await;
    let before_budget = before
        .get("contextBudget")
        .expect("fresh session should expose live estimated contextBudget");
    assert_eq!(before_budget["contextWindow"], 100_000);
    assert_eq!(before_budget["reserveTokens"], 7_000);
    let before_categories = before_budget["request"]["categories"]
        .as_array()
        .expect("categories should be an array");
    assert!(
        before_categories.iter().any(|entry| {
            entry["category"] == "systemPrompt" && entry["tokens"].as_u64().unwrap_or(0) > 0
        }),
        "fresh session should attribute systemPrompt tokens: {before_categories:?}"
    );
    assert!(
        before_categories
            .iter()
            .any(|entry| entry["category"] == "messages" && entry["tokens"] == 0),
        "fresh session should start with 0 message tokens: {before_categories:?}"
    );

    session.prompt("hello context budget").await.unwrap();

    let after = success(&session, json!({"type": "get_session_stats"})).await;
    let budget = after
        .get("contextBudget")
        .expect("get_session_stats should expose contextBudget after a model request");
    assert_eq!(budget["contextWindow"], 100_000);
    assert_eq!(budget["reserveTokens"], 7_000);
    let estimated = budget["request"]["estimatedTokens"]
        .as_u64()
        .expect("estimatedTokens should be present");
    assert!(estimated > 0);
    assert_eq!(budget["freeTokens"], 100_000 - 7_000 - estimated);
    let categories = budget["request"]["categories"]
        .as_array()
        .expect("categories should be an array");
    assert!(
        categories.iter().any(|entry| {
            entry["category"] == "messages" && entry["tokens"].as_u64().unwrap_or(0) > 0
        }),
        "messages category should report non-zero tokens: {categories:?}"
    );

    manager.shutdown().await.unwrap();

    // Open a persisted/restored store without sending any model turn: live
    // fallback must still expose systemPrompt + historical messages immediately.
    let restored_log = SessionStore::ephemeral(
        SessionHeader::new("rpc-budget-restore"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    append(
        &restored_log,
        json!({"role": "user", "content": "restored question for budget", "timestamp": 1}),
    )
    .await;
    append(
        &restored_log,
        assistant("restored answer for budget", "stop"),
    )
    .await;
    let manager2 = SessionManager::new(RepositorySessionFactory::new(
        repo.clone(),
        move |_request: SessionGenerationRequest| async move {
            let runtime = PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted([]))
                .provider(Models(models(&["a"])))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "a".into(),
                    thinking_level: ThinkingLevel::Off,
                    system_prompt: "You are a concise coding assistant.".to_string(),
                    ..AgentOptions::default()
                })
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default()
                    .context_window(100_000)
                    .compaction(CompactionSettings {
                        enabled: true,
                        reserve_tokens: 7_000,
                        ..CompactionSettings::default()
                    }),
            ))
        },
    ));
    let reopened = manager2
        .open_session(
            pi_session::SessionSource::Store(restored_log),
            OpenSessionOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        reopened.context_budget().is_none(),
        "exact request-time context_budget stays None after restore"
    );
    let restored_stats = success(&reopened, json!({"type": "get_session_stats"})).await;
    let restored_budget = restored_stats
        .get("contextBudget")
        .expect("restored session should immediately expose live contextBudget");
    let restored_categories = restored_budget["request"]["categories"]
        .as_array()
        .expect("restored categories should be an array");
    assert!(
        restored_categories.iter().any(|entry| {
            entry["category"] == "messages" && entry["tokens"].as_u64().unwrap_or(0) > 0
        }),
        "restored session should include historical messages in live contextBudget: {restored_categories:?}"
    );
    manager2.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_runs_and_persisted_messages_expose_run_boundaries_and_normalized_phase() {
    let directory = tempfile::tempdir().unwrap();
    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        move |_req: SessionGenerationRequest| async move {
            let runtime = PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted([
                    pi_test_support::ScriptedTurn::Text("first answer".into()),
                    pi_test_support::ScriptedTurn::Text("second answer".into()),
                ]))
                .provider(Models(models(&["a"])))
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "a".into(),
                    thinking_level: ThinkingLevel::Off,
                    ..AgentOptions::default()
                })
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        },
    ));
    let session = create(&manager, directory.path()).await;

    let state = success(&session, json!({"type": "get_state"})).await;
    assert_eq!(state["capabilities"]["runs"], true);

    // Do not drain the queue until both runs have settled. The live generation
    // no longer identifies the run that published any individual event.
    let generation = session.current_generation();
    let mut events = session.subscribe_run().events;
    session.prompt("hello").await.unwrap();
    session.prompt("follow up").await.unwrap();

    let all_runs = success(&session, json!({"type": "get_runs"})).await;
    let runs = all_runs["runs"].as_array().expect("runs array");
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0]["kind"], "run");
    assert_eq!(runs[0]["outcome"], "completed");
    assert!(runs[0]["startedAt"].as_i64().is_some());
    assert!(runs[0]["finishedAt"].as_i64().is_some());
    assert!(!runs[0]["entryIds"].as_array().unwrap().is_empty());

    let first_run_id = runs[0]["runId"].as_str().unwrap().to_string();
    let second_run_id = runs[1]["runId"].as_str().unwrap().to_string();
    assert_ne!(first_run_id, second_run_id);

    let mut observed = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let Some(wire) =
            pi_rpc::json_wire::session_event_json(event.event, &generation, event.run_id.as_deref())
                .unwrap()
            && let Some(kind @ ("agent_start" | "agent_end" | "agent_settled")) =
                wire["type"].as_str()
        {
            observed.push((kind.to_owned(), wire["runId"].clone()));
        }
    }
    let expected: Vec<_> = [&first_run_id, &second_run_id]
        .into_iter()
        .flat_map(|run_id| {
            ["agent_start", "agent_end", "agent_settled"]
                .map(|kind| (kind.to_owned(), json!(run_id)))
        })
        .collect();
    assert_eq!(
        observed, expected,
        "buffered events retain their originating run"
    );

    let delta_runs = success(&session, json!({"type": "get_runs", "since": first_run_id})).await;
    let delta = delta_runs["runs"].as_array().unwrap();
    assert_eq!(delta.len(), 1);
    assert_eq!(delta[0]["runId"], second_run_id);

    let messages = success(&session, json!({"type": "get_messages"})).await;
    let assistant_phases: Vec<&str> = messages["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["role"] == "assistant")
        .filter_map(|m| m["content"][0]["phase"].as_str())
        .collect();
    assert_eq!(assistant_phases, vec!["final_answer", "final_answer"]);

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn suspend_and_continue_suspended_round_trip_over_rpc_and_get_state() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pi_contract::{
        Plugin, PluginId, RegisterContext, Tool, ToolContext, ToolError, ToolResult, ToolSpec,
        ToolUpdateSink,
    };
    use pi_core::{ToolCall, ToolCallId, ToolExecutionMode};
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let tool_runs = Arc::new(AtomicUsize::new(0));

    struct PauseableTool {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        runs: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Tool for PauseableTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "pause_step".to_string(),
                label: "Pause Step".to_string(),
                description: "Long step for RPC suspend testing".to_string(),
                parameters: Arc::from(
                    serde_json::value::RawValue::from_string(r#"{"type":"object"}"#.to_string())
                        .unwrap(),
                ),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Sequential,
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
            assert!(!context.signal().is_aborted());
            Ok(ToolResult::text("tool-ok"))
        }
    }

    struct PausePlugin {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        runs: Arc<AtomicUsize>,
    }

    #[pi_contract::plugin]
    impl Plugin for PausePlugin {
        fn id(&self) -> PluginId {
            PluginId::new("rpc-pause-plugin")
        }
        fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            ctx.register_tool(Arc::new(PauseableTool {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
                runs: Arc::clone(&self.runs),
            }))
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let entered_for_factory = Arc::clone(&entered);
    let release_for_factory = Arc::clone(&release);
    let runs_for_factory = Arc::clone(&tool_runs);
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo,
        move |_request: SessionGenerationRequest| {
            let entered = Arc::clone(&entered_for_factory);
            let release = Arc::clone(&release_for_factory);
            let runs = Arc::clone(&runs_for_factory);
            async move {
                let runtime = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted([
                        ScriptedTurn::ToolCalls(vec![ToolCall::new(
                            "call-rpc-pause-1",
                            "pause_step",
                            Arc::from(
                                serde_json::value::RawValue::from_string("{}".to_string()).unwrap(),
                            ),
                        )]),
                        ScriptedTurn::Text("continued cleanly via RPC".to_string()),
                    ]))
                    .provider(Models(models(&["a"])))
                    .plugin(PausePlugin {
                        entered,
                        release,
                        runs,
                    })
                    .agent_options(AgentOptions {
                        provider_id: "scripted".into(),
                        model_id: "a".into(),
                        active_tools: vec!["pause_step".to_string()],
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        },
    ));
    let session = create(&manager, directory.path()).await;
    let generation = session.current_generation();
    let mut sub = session.subscribe_run();

    let initial_state = success(&session, json!({"type": "get_state"})).await;
    assert_eq!(initial_state["capabilities"]["suspend"], true);
    assert_eq!(initial_state["isSuspending"], false);
    assert_eq!(initial_state["isSuspended"], false);

    let entered_wait = entered.notified();
    let prompt_resp = success(
        &session,
        json!({"type": "prompt", "message": "do pauseable work"}),
    )
    .await;
    assert_eq!(prompt_resp["disposition"], "started");
    entered_wait.await;

    let suspend_resp = success(
        &session,
        json!({"type": "suspend", "reason": "Checking changes"}),
    )
    .await;
    assert_eq!(suspend_resp["accepted"], true);
    assert_eq!(suspend_resp["isSuspending"], true);

    release.notify_waiters();
    session.wait_for_idle().await;

    let paused_state = success(&session, json!({"type": "get_state"})).await;
    assert_eq!(paused_state["isStreaming"], false);
    assert_eq!(paused_state["isSuspending"], false);
    assert_eq!(paused_state["isSuspended"], true);
    assert_eq!(paused_state["suspendReason"]["kind"], "user_paused");
    assert_eq!(paused_state["suspendReason"]["summary"], "Checking changes");
    assert_eq!(paused_state["canContinueStopped"], false);

    let mut saw_suspend_requested = false;
    let mut saw_session_suspended = false;
    while let Ok(ev) = sub.events.try_recv() {
        if let Some(wire) =
            pi_rpc::json_wire::session_event_json(ev.event, &generation, ev.run_id.as_deref())
                .unwrap()
        {
            if wire["type"] == "suspend_requested" {
                assert_eq!(wire["reason"]["summary"], "Checking changes");
                saw_suspend_requested = true;
            }
            if wire["type"] == "session_suspended" {
                assert_eq!(wire["reason"]["summary"], "Checking changes");
                saw_session_suspended = true;
            }
        }
    }
    assert!(saw_suspend_requested);
    assert!(saw_session_suspended);

    let runs_while_paused = success(&session, json!({"type": "get_runs"})).await;
    assert_eq!(runs_while_paused["runs"][0]["outcome"], "suspended");
    assert_eq!(
        runs_while_paused["runs"][0]["suspendReason"]["summary"],
        "Checking changes"
    );

    let cont_resp = success(&session, json!({"type": "continue_suspended"})).await;
    assert_eq!(cont_resp["status"], "started");
    session.wait_for_idle().await;

    assert_eq!(tool_runs.load(Ordering::SeqCst), 1);
    assert_eq!(
        success(&session, json!({"type": "get_last_assistant_text"})).await["text"],
        "continued cleanly via RPC"
    );
    let final_state = success(&session, json!({"type": "get_state"})).await;
    assert_eq!(final_state["isSuspended"], false);
    assert!(final_state.get("suspendReason").is_none());

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn get_state_reports_is_streaming_during_slow_before_agent_start_and_allows_abort() {
    use pi_contract::{
        AgentPluginContext, BeforeAgentStartEvent, BeforeAgentStartPatch, Plugin, PluginError,
        PluginId,
    };
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());

    struct SlowBeforeAgentStartPlugin {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[pi_contract::plugin]
    impl Plugin for SlowBeforeAgentStartPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("slow-before-agent-start-rpc")
        }

        async fn before_agent_start(
            &self,
            context: AgentPluginContext,
            _event: BeforeAgentStartEvent,
        ) -> Result<BeforeAgentStartPatch, PluginError> {
            self.entered.notify_waiters();
            tokio::select! {
                () = self.release.notified() => {}
                () = context.signal().wait() => {}
            }
            Ok(BeforeAgentStartPatch::default())
        }
    }

    let directory = tempfile::tempdir().unwrap();
    let repo = InMemorySessionRepository::new();
    let entered_for_factory = Arc::clone(&entered);
    let release_for_factory = Arc::clone(&release);
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo,
        move |_request: SessionGenerationRequest| {
            let entered = Arc::clone(&entered_for_factory);
            let release = Arc::clone(&release_for_factory);
            async move {
                let runtime = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                        "should not reach model after abort".to_string(),
                    )]))
                    .provider(Models(models(&["a"])))
                    .plugin(SlowBeforeAgentStartPlugin { entered, release })
                    .agent_options(AgentOptions {
                        provider_id: "scripted".into(),
                        model_id: "a".into(),
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        },
    ));
    let session = create(&manager, directory.path()).await;

    let entered_wait = entered.notified();
    let prompt_resp = success(
        &session,
        json!({"type": "prompt", "message": "slow hook test"}),
    )
    .await;
    assert_eq!(prompt_resp["disposition"], "started");
    entered_wait.await;

    // Even before `agent_start` has been emitted, `get_state` must report
    // `isStreaming: true` so clients never reset back to idle during hooks.
    let mid_hook_state = success(&session, json!({"type": "get_state"})).await;
    assert_eq!(mid_hook_state["isStreaming"], true);

    // Aborting during `before_agent_start` cancels promptly without waiting
    // for the model response.
    let _ = success(&session, json!({"type": "abort"})).await;
    session.wait_for_idle().await;

    let settled_state = success(&session, json!({"type": "get_state"})).await;
    assert_eq!(settled_state["isStreaming"], false);

    manager.shutdown().await.unwrap();
}
