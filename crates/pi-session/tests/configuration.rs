use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use pi_agent::AgentOptions;
use pi_core::{
    Environment, ModelId, ModelSpec, PluginId, ProviderId, ResponseMetadata, StopReason,
    StreamEvent, ThinkingLevel, Usage,
};
use pi_plugin::{ProviderPlugin, ProviderRegisterContext};
use pi_runtime::{
    PiRuntime, PiRuntimeBuilder, PreparedSystemPrompt, PromptContext, PromptOutput, SystemPrompt,
};
use pi_session::{
    ActiveToolsEntry, AgentSessionEvent, AgentSessionSnapshot, CompactionSettings, HistoryError,
    InMemorySessionRepository, LoadedSessionJournal, ModelChangeEntry, OpenedJournal,
    PreparedSessionGeneration, RepositorySessionFactory, Session, SessionDocument, SessionEntry,
    SessionError, SessionGenerationRequest, SessionHeader, SessionJournal, SessionLocation,
    SessionManager, SessionMutation, SessionOptions, SessionPersistenceConfig, SessionRepository,
    SessionStore, ThinkingLevelEntry, encode_session_jsonl,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn, TestToolsPlugin};
use serde_json::json;

struct ConfigurationCatalog;

#[pi_plugin::provider_plugin]
impl ProviderPlugin for ConfigurationCatalog {
    fn id(&self) -> PluginId {
        PluginId::new("configuration-catalog")
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_plugin::Result<()> {
        let mut reasoning = ModelSpec::new("scripted", "reasoning", "Reasoning", "scripted");
        reasoning.reasoning = true;
        context.register_model(reasoning)?;
        context.register_model(ModelSpec::new("scripted", "plain", "Plain", "scripted"))
    }
}

fn runtime_builder(provider: ScriptedProviderPlugin) -> PiRuntimeBuilder {
    PiRuntime::builder()
        .provider(provider)
        .provider(ConfigurationCatalog)
        .plugin(TestToolsPlugin::new())
        .agent_options(AgentOptions {
            model_id: ModelId::new("reasoning"),
            thinking_level: ThinkingLevel::High,
            active_tools: vec!["echo".into()],
            ..AgentOptions::default()
        })
        .system_prompt(SystemPrompt::dynamic(|_: &Environment| {
            Ok(PreparedSystemPrompt::new(|context: PromptContext<'_>| {
                let tools = context
                    .active_tools
                    .iter()
                    .map(|tool| tool.name.as_str())
                    .collect::<Vec<_>>();
                if tools.contains(&"fail") {
                    return Err("fixture prompt rendering failed".into());
                }
                Ok(PromptOutput {
                    system_prompt: tools.join(","),
                    options: Some(Arc::from(
                        serde_json::value::to_raw_value(&json!({ "tools": tools })).unwrap(),
                    )),
                    ..Default::default()
                })
            }))
        }))
}

fn options() -> SessionOptions {
    SessionOptions::default().compaction(CompactionSettings {
        enabled: false,
        ..CompactionSettings::default()
    })
}

async fn saved_log(repo: &InMemorySessionRepository, id: &str) {
    let header = SessionHeader::new(id);
    let journal = repo.create(&header).await.unwrap();
    let log = SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
    log.append_batch([
        SessionEntry::ModelChange(ModelChangeEntry {
            provider: ProviderId::new("scripted"),
            model_id: ModelId::new("reasoning"),
        }),
        SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
            thinking_level: "high".into(),
        }),
        SessionEntry::ActiveToolsChange(ActiveToolsEntry {
            active_tool_names: vec!["echo".into()],
        }),
    ])
    .await
    .unwrap();
    log.materialize().await.unwrap();
}

#[tokio::test]
async fn initial_tool_selection_survives_resume_without_a_synthetic_history_change() {
    let repo = InMemorySessionRepository::new();
    for (name, selected) in [("empty", vec![]), ("selected", vec!["delay".to_string()])] {
        let runtime = runtime_builder(ScriptedProviderPlugin::scripted([ScriptedTurn::Events(
            vec![
                StreamEvent::Start {
                    metadata: ResponseMetadata::new(
                        ProviderId::new("scripted"),
                        ModelId::new("reasoning"),
                        "scripted",
                        1,
                    ),
                },
                StreamEvent::TextStart { content_index: 0 },
                StreamEvent::TextDelta {
                    content_index: 0,
                    delta: "done".into(),
                },
                StreamEvent::TextEnd {
                    content_index: 0,
                    text_signature: None,
                },
                StreamEvent::Done {
                    reason: StopReason::Stop,
                    usage: Usage::default(),
                },
            ],
        )]))
        .build()
        .unwrap();
        runtime.set_active_tools(selected.clone()).unwrap();
        let session = Session::create_standalone(
            runtime,
            SessionPersistenceConfig::Journal(
                repo.create(&SessionHeader::new(name)).await.unwrap(),
            ),
            options(),
        )
        .await
        .unwrap();
        let initial = session.history().load().unwrap();
        assert_eq!(
            initial.entries.len(),
            2,
            "new history contains only initial model and thinking selections"
        );
        assert!(
            initial
                .entries
                .iter()
                .all(|record| !matches!(record.entry.as_ref(), SessionEntry::ActiveToolsChange(_)))
        );
        assert_eq!(
            initial.context().unwrap().active_tool_names,
            Some(selected.clone())
        );
        assert!(
            !session.history().is_materialized(),
            "initial configuration keeps persistence lazy"
        );

        session.prompt("hello").await.unwrap();
        let before = session.history().load().unwrap();
        session.close().await.unwrap();
        let runtime = runtime_builder(ScriptedProviderPlugin::scripted([]))
            .build()
            .unwrap();
        assert_eq!(runtime.active_tools(), ["echo"]);
        let resumed = Session::open_standalone(runtime, repo.open(name).await.unwrap(), options())
            .await
            .unwrap();
        assert_eq!(resumed.snapshot().agent.active_tools, selected);
        let after = resumed.history().load().unwrap();
        assert_eq!(
            after.entries, before.entries,
            "resume adds no redundant change"
        );
        assert_eq!(after.context().unwrap().active_tool_names, Some(selected));
        resumed.close().await.unwrap();
    }
}

struct Observation {
    snapshot: AgentSessionSnapshot,
    document: Arc<SessionDocument>,
    prompt_options: Option<String>,
}

impl Observation {
    fn capture(session: &Session) -> Self {
        Self {
            snapshot: session.snapshot(),
            document: session.history().shared_document().unwrap(),
            prompt_options: session
                .catalog()
                .prompt_options()
                .map(|options| options.get().to_string()),
        }
    }

    fn assert_unchanged(&self, session: &Session) {
        let current = session.snapshot();
        assert_eq!(current.revision, self.snapshot.revision);
        assert_eq!(
            current.agent.system_prompt,
            self.snapshot.agent.system_prompt
        );
        assert_eq!(current.agent.provider_id, self.snapshot.agent.provider_id);
        assert_eq!(current.agent.model_id, self.snapshot.agent.model_id);
        assert_eq!(
            current.agent.thinking_level,
            self.snapshot.agent.thinking_level
        );
        assert_eq!(current.agent.active_tools, self.snapshot.agent.active_tools);
        assert!(Arc::ptr_eq(
            &current.agent.messages,
            &self.snapshot.agent.messages
        ));
        assert_eq!(
            session
                .catalog()
                .prompt_options()
                .map(|options| options.get().to_string()),
            self.prompt_options
        );
        assert!(Arc::ptr_eq(
            &session.history().shared_document().unwrap(),
            &self.document,
        ));
    }
}

#[tokio::test]
async fn invalid_selection_or_prompt_render_leaves_configuration_journal_and_events_unchanged() {
    let repo = InMemorySessionRepository::new();
    let runtime = runtime_builder(ScriptedProviderPlugin::scripted([]))
        .build()
        .unwrap();
    let session = Session::create_standalone(
        runtime,
        SessionPersistenceConfig::Journal(
            repo.create(&SessionHeader::new("session")).await.unwrap(),
        ),
        options(),
    )
    .await
    .unwrap();
    let before = Observation::capture(&session);
    let mut events = session.subscribe_run().events;

    let error = session
        .config()
        .set_model(ProviderId::new("missing"), ModelId::new("plain"))
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing"), "{error}");
    before.assert_unchanged(&session);

    let error = session
        .config()
        .set_active_tools(["delay", "missing"])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("missing"));
    before.assert_unchanged(&session);

    let error = session
        .config()
        .set_active_tools(["delay", "fail"])
        .await
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("fixture prompt rendering failed")
    );
    before.assert_unchanged(&session);
    assert!(events.try_recv().is_err());
    assert!(session.is_idle());
    assert!(!session.history().is_materialized());

    session
        .config()
        .set_active_tools(["delay", "echo", "delay"])
        .await
        .unwrap();
    assert_eq!(session.snapshot().agent.active_tools, ["delay", "echo"]);
    assert_eq!(session.snapshot().agent.system_prompt, "delay,echo");
    assert_eq!(
        session.catalog().prompt_options().unwrap().get(),
        r#"{"tools":["delay","echo"]}"#
    );
}

struct FaultyInMemoryJournal {
    header: SessionHeader,
    location: SessionLocation,
    materialized: bool,
    mutations: Arc<Mutex<Vec<SessionMutation>>>,
    fail_writes: Arc<AtomicBool>,
}

impl FaultyInMemoryJournal {
    fn new(
        header: SessionHeader,
        materialized: bool,
        mutations: Arc<Mutex<Vec<SessionMutation>>>,
        fail_writes: Arc<AtomicBool>,
    ) -> Self {
        let location = SessionLocation::Memory {
            key: format!("memory://faulty/{}", header.id),
        };
        Self {
            header,
            location,
            materialized,
            mutations,
            fail_writes,
        }
    }

    fn loaded(&self) -> LoadedSessionJournal {
        LoadedSessionJournal {
            header: self.header.clone(),
            mutations: self.mutations.lock().unwrap().clone(),
            modified_at_ms: Some(self.header.created_at as f64),
        }
    }
}

#[async_trait]
impl SessionJournal for FaultyInMemoryJournal {
    fn location(&self) -> &SessionLocation {
        &self.location
    }

    fn is_materialized(&self) -> bool {
        self.materialized
    }

    async fn materialize(
        &mut self,
        _header: &SessionHeader,
        mutations: &[SessionMutation],
    ) -> Result<bool, HistoryError> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(HistoryError::Io(std::io::Error::other(
                "simulated journal write failure",
            )));
        }
        if self.materialized {
            return Ok(false);
        }
        self.materialized = true;
        self.mutations
            .lock()
            .unwrap()
            .extend(mutations.iter().cloned());
        Ok(true)
    }

    async fn append(&mut self, mutations: &[SessionMutation]) -> Result<(), HistoryError> {
        if self.fail_writes.load(Ordering::SeqCst) {
            return Err(HistoryError::Io(std::io::Error::other(
                "simulated journal write failure",
            )));
        }
        self.mutations
            .lock()
            .unwrap()
            .extend(mutations.iter().cloned());
        Ok(())
    }

    async fn modified_at_ms(&self) -> Result<Option<f64>, HistoryError> {
        Ok(Some(self.header.created_at as f64))
    }
}

#[tokio::test]
async fn journal_open_failure_rolls_back_every_configuration_setter_and_releases_guards() {
    let header = SessionHeader::new("configuration-write");
    let mutations = Arc::new(Mutex::new(Vec::new()));
    let fail_writes = Arc::new(AtomicBool::new(false));
    let seed_log = SessionStore::deferred(
        header.clone(),
        Box::new(FaultyInMemoryJournal::new(
            header.clone(),
            true,
            Arc::clone(&mutations),
            Arc::clone(&fail_writes),
        )),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    seed_log
        .append_batch([
            SessionEntry::ModelChange(ModelChangeEntry {
                provider: ProviderId::new("scripted"),
                model_id: ModelId::new("reasoning"),
            }),
            SessionEntry::ThinkingLevelChange(ThinkingLevelEntry {
                thinking_level: "high".into(),
            }),
            SessionEntry::ActiveToolsChange(ActiveToolsEntry {
                active_tool_names: vec!["echo".into()],
            }),
        ])
        .await
        .unwrap();
    drop(seed_log);

    let runtime = runtime_builder(ScriptedProviderPlugin::scripted([]))
        .build()
        .unwrap();
    let journal = FaultyInMemoryJournal::new(
        header.clone(),
        true,
        Arc::clone(&mutations),
        Arc::clone(&fail_writes),
    );
    let opened = OpenedJournal {
        loaded: journal.loaded(),
        journal: Box::new(journal),
    };
    let session = Session::open_standalone(runtime, opened, options())
        .await
        .unwrap();
    let before = Observation::capture(&session);
    let mut events = session.subscribe_run().events;
    let original_bytes = encode_session_jsonl(&header, &mutations.lock().unwrap()).unwrap();
    fail_writes.store(true, Ordering::SeqCst);

    assert!(matches!(
        session
            .config()
            .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
            .await,
        Err(SessionError::Io(_))
    ));
    before.assert_unchanged(&session);
    assert!(matches!(
        session.config().set_active_tools(["delay"]).await,
        Err(SessionError::Io(_))
    ));
    before.assert_unchanged(&session);
    assert!(matches!(
        session
            .config()
            .set_thinking_level(ThinkingLevel::Low)
            .await,
        Err(SessionError::Io(_))
    ));
    before.assert_unchanged(&session);
    assert!(events.try_recv().is_err());
    assert!(session.is_idle());
    assert_eq!(
        encode_session_jsonl(&header, &mutations.lock().unwrap()).unwrap(),
        original_bytes
    );

    fail_writes.store(false, Ordering::SeqCst);
    session
        .config()
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .await
        .unwrap();
    let after = session.snapshot();
    assert_eq!(after.agent.model_id.as_str(), "plain");
    assert_eq!(after.agent.thinking_level, ThinkingLevel::Off);
    assert_eq!(
        session.history().load().unwrap().entries.len(),
        before.document.entries.len() + 2
    );
    let reopen_journal = FaultyInMemoryJournal::new(header, true, mutations, fail_writes);
    let reopened = SessionStore::from_opened(
        OpenedJournal {
            loaded: reopen_journal.loaded(),
            journal: Box::new(reopen_journal),
        },
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    assert_eq!(
        reopened.load().unwrap().entries.len(),
        before.document.entries.len() + 2
    );
}

#[tokio::test]
async fn model_and_thinking_commit_in_order_with_immediate_snapshot_reload_and_resume() {
    let repo = InMemorySessionRepository::new();
    saved_log(&repo, "configuration-reload").await;
    let manager = SessionManager::new(RepositorySessionFactory::new(
        repo.clone(),
        |_request: SessionGenerationRequest| async move {
            let runtime = runtime_builder(ScriptedProviderPlugin::scripted([]))
                .build()
                .unwrap();
            Ok(PreparedSessionGeneration::new(runtime, options()))
        },
    ));
    let session = manager
        .open_session("configuration-reload", Default::default())
        .await
        .unwrap();
    let before = Observation::capture(&session);
    let before_generation = session.current_generation();
    let mut events = session.subscribe_run().events;
    session
        .config()
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .await
        .unwrap();

    let after = session.snapshot();
    assert_eq!(after.agent.model_id.as_str(), "plain");
    assert_eq!(after.agent.thinking_level, ThinkingLevel::Off);
    let document = session.history().load().unwrap();
    let changes = &document.entries[before.document.entries.len()..];
    assert_eq!(changes.len(), 2);
    assert!(
        matches!(changes[0].entry.as_ref(), SessionEntry::ModelChange(entry) if entry.model_id.as_str() == "plain")
    );
    assert!(
        matches!(changes[1].entry.as_ref(), SessionEntry::ThinkingLevelChange(entry) if entry.thinking_level == "off")
    );
    assert!(
        matches!(events.try_recv().unwrap().event, AgentSessionEvent::EntryAppended { entry, .. } if entry.id == changes[0].id)
    );
    assert!(
        matches!(events.try_recv().unwrap().event, AgentSessionEvent::EntryAppended { entry, .. } if entry.id == changes[1].id)
    );
    assert!(matches!(
        events.try_recv().unwrap().event,
        AgentSessionEvent::ThinkingLevelChanged {
            level: ThinkingLevel::Off
        }
    ));
    assert!(events.try_recv().is_err());

    let unchanged = Observation::capture(&session);
    session
        .config()
        .set_thinking_level(ThinkingLevel::High)
        .await
        .unwrap();
    unchanged.assert_unchanged(&session);
    assert!(events.try_recv().is_err());
    session
        .config()
        .set_model(ProviderId::new("scripted"), ModelId::new("reasoning"))
        .await
        .unwrap();
    assert_eq!(
        session.history().load().unwrap().entries.len(),
        document.entries.len() + 1
    );
    assert!(
        matches!(events.try_recv().unwrap().event, AgentSessionEvent::EntryAppended { entry, .. } if matches!(entry.entry.as_ref(), SessionEntry::ModelChange(_)))
    );
    assert!(events.try_recv().is_err());
    session
        .config()
        .set_thinking_level(ThinkingLevel::Low)
        .await
        .unwrap();
    session
        .config()
        .set_active_tools(["delay", "echo", "delay"])
        .await
        .unwrap();
    let expected = session.snapshot().agent;

    session.reload().await.unwrap();
    assert!(before_generation.is_closed());
    assert_eq!(session.snapshot().agent.model_id, expected.model_id);
    assert_eq!(
        session.snapshot().agent.thinking_level,
        expected.thinking_level
    );
    assert_eq!(session.snapshot().agent.active_tools, expected.active_tools);
    assert_eq!(
        session.snapshot().agent.system_prompt,
        expected.system_prompt
    );
    manager.shutdown().await.unwrap();

    let runtime = runtime_builder(ScriptedProviderPlugin::scripted([]))
        .build()
        .unwrap();
    let resumed = Session::open_standalone(
        runtime,
        repo.open("configuration-reload").await.unwrap(),
        options(),
    )
    .await
    .unwrap();
    assert_eq!(resumed.snapshot().agent.model_id, expected.model_id);
    assert_eq!(
        resumed.snapshot().agent.thinking_level,
        expected.thinking_level
    );
    assert_eq!(resumed.snapshot().agent.active_tools, expected.active_tools);
    assert_eq!(
        resumed.snapshot().agent.system_prompt,
        expected.system_prompt
    );
}

#[tokio::test]
async fn streaming_accepts_model_selection_and_closed_sessions_reject_configuration() {
    let provider = ScriptedProviderPlugin::scripted([ScriptedTurn::WaitForAbort]);
    let requests = provider.provider();
    let runtime = runtime_builder(provider).build().unwrap();
    let session = Session::ephemeral(runtime, options()).await.unwrap();
    let running = session.clone();
    let run = tokio::spawn(async move { running.prompt("wait for cancellation").await });
    tokio::time::timeout(Duration::from_secs(2), async {
        while requests.requests().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    let before = Observation::capture(&session);
    let mut events = session.subscribe_run().events;
    assert!(matches!(
        session.config().set_active_tools(["delay"]).await,
        Err(SessionError::Busy)
    ));
    before.assert_unchanged(&session);
    assert!(events.try_recv().is_err());

    session
        .config()
        .set_thinking_level(ThinkingLevel::Low)
        .await
        .unwrap();
    assert_eq!(session.snapshot().agent.thinking_level, ThinkingLevel::Low);
    session
        .config()
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .await
        .unwrap();
    let after = session.snapshot();
    assert_eq!(after.agent.model_id.as_str(), "plain");
    assert_eq!(after.agent.thinking_level, ThinkingLevel::Off);
    assert_eq!(after.agent.active_tools, before.snapshot.agent.active_tools);
    assert!(after.agent.is_running);
    assert!(Arc::ptr_eq(
        &after.agent.messages,
        &before.snapshot.agent.messages
    ));
    assert_eq!(
        session.history().load().unwrap().entries.len(),
        before.document.entries.len() + 3
    );
    session
        .config()
        .set_name(Some("streaming session".into()))
        .await
        .unwrap();
    assert_eq!(
        session.snapshot().name.as_deref(),
        Some("streaming session")
    );
    let leaf = session.history().leaf_id().unwrap();
    session
        .navigation()
        .set_label(&leaf, Some("live bookmark".into()))
        .await
        .unwrap();
    assert_eq!(
        session
            .history()
            .load()
            .unwrap()
            .labels
            .get(&leaf)
            .map(String::as_str),
        Some("live bookmark")
    );

    session.abort();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    session.close().await.unwrap();
    let before = Observation::capture(&session);
    let mut events = session.subscribe_run().events;
    assert!(matches!(
        session
            .config()
            .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
            .await,
        Err(SessionError::Closed)
    ));
    assert!(matches!(
        session
            .config()
            .set_thinking_level(ThinkingLevel::Low)
            .await,
        Err(SessionError::Closed)
    ));
    assert!(matches!(
        session.config().set_active_tools(["delay"]).await,
        Err(SessionError::Closed)
    ));
    before.assert_unchanged(&session);
    assert!(events.try_recv().is_err());
}
