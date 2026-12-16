use std::sync::{Arc, Mutex};

use pi_agent::AgentOptions;
use pi_core::{ModelId, PluginId, ProviderId, Usage};
use pi_plugin::Plugin;
use pi_plugin::{PluginContext, PresentationMode};
use pi_runtime::PiRuntime;
use pi_session::{
    InMemorySessionRepository, LaneRecordEntry, PiPluginContext, PluginContextBinding, PluginError,
    PreparedSessionGeneration, RepositorySessionFactory, Session, SessionError,
    SessionGenerationFactory, SessionGenerationRequest, SessionHeader, SessionManager,
    SessionOptions, SessionPluginContext, SessionRepository, SessionShutdownEvent,
    SessionStartEvent,
};
use pi_test_support::ScriptedProviderPlugin;
use serde_json::value::RawValue;
use serde_json::{Value, json};

fn raw_json(value: Value) -> Arc<RawValue> {
    Arc::from(serde_json::value::to_raw_value(&value).unwrap())
}

#[derive(Clone, Default)]
struct CheckpointFactory {
    checkpoint: bool,
    starts: Arc<Mutex<Vec<Vec<Value>>>>,
    pause_shutdown: Option<Arc<tokio::sync::Notify>>,
}

struct CheckpointPlugin(CheckpointFactory);

#[pi_plugin::plugin]
impl Plugin for CheckpointPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("checkpoint-fixture")
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        _event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        self.0.starts.lock().unwrap().push(
            context
                .session
                .entries()?
                .into_iter()
                .map(|entry| serde_json::from_str(entry.get()).unwrap())
                .collect(),
        );
        Ok(())
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        _event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        if self.0.checkpoint {
            context
                .session
                .append_entry("checkpoint-fixture", Some(raw_json(json!({"saved": true}))))
                .await?;
        }
        context
            .session
            .record_usage(
                Usage {
                    input: 7,
                    total_tokens: 7,
                    ..Usage::default()
                },
                Some(raw_json(json!({"source": "shutdown-fixture"}))),
            )
            .await?;
        if let Some(entered) = &self.0.pause_shutdown {
            entered.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl SessionGenerationFactory for CheckpointFactory {
    async fn prepare_generation(
        &self,
        _request: SessionGenerationRequest,
    ) -> Result<PreparedSessionGeneration, SessionError> {
        let access = Arc::new(PiPluginContext::new(
            PresentationMode::Print,
            PluginContextBinding::new(),
        ));
        let runtime = PiRuntime::builder()
            .plugin(CheckpointPlugin(self.clone()))
            .provider(ScriptedProviderPlugin::scripted([]))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .plugin_context(access.clone() as Arc<dyn PluginContext>)
            .build()?;
        let options = SessionOptions::default();
        Ok(PreparedSessionGeneration::new(runtime, options).bind_plugin_context(access))
    }
}

async fn fixture_session(
    manager: &SessionManager,
    repo: &InMemorySessionRepository,
    id: &str,
    materialized: bool,
) -> Session {
    let header = SessionHeader::new(id);
    if materialized {
        let mut journal = repo.create(&header).await.unwrap();
        journal.materialize(&header, &[]).await.unwrap();
        let log =
            pi_session::SessionStore::deferred(header, journal, tokio::runtime::Handle::current())
                .unwrap();
        manager
            .open_session(pi_session::SessionSource::Store(log), Default::default())
            .await
            .unwrap()
    } else {
        manager
            .create_session(pi_session::CreateSessionOptions::journal(
                repo.create(&header).await.unwrap(),
            ))
            .await
            .unwrap()
    }
}

#[tokio::test]
async fn shutdown_checkpoint_is_available_when_reopening() {
    let repo = InMemorySessionRepository::new();
    let factory = CheckpointFactory {
        checkpoint: true,
        ..CheckpointFactory::default()
    };
    let manager = SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
    let session = fixture_session(&manager, &repo, "checkpoint-session", true).await;
    manager.close_session(&session).await.unwrap();
    let _reopened = manager
        .open_session("checkpoint-session", Default::default())
        .await
        .unwrap();
    assert!(factory.starts.lock().unwrap()[1].iter().any(|entry| {
        entry["customType"] == "checkpoint-fixture" && entry["data"]["saved"] == true
    }));
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn reload_retains_shutdown_records_and_continuous_log_sequences() {
    for materialized in [false, true] {
        let repo = InMemorySessionRepository::new();
        let manager = SessionManager::new(RepositorySessionFactory::new(
            repo.clone(),
            CheckpointFactory::default(),
        ));
        let session = fixture_session(&manager, &repo, "checkpoint-session", materialized).await;
        session.reload().await.unwrap();
        assert_eq!(
            session
                .history()
                .load()
                .unwrap()
                .records
                .iter()
                .filter(|record| { matches!(record.record.as_ref(), LaneRecordEntry::Usage(_)) })
                .count(),
            1,
            "the replacement must include final plugin writes (materialized={materialized})",
        );
        session
            .navigation()
            .append_custom_entry("after-reload", None)
            .await
            .unwrap();
        assert_eq!(session.history().is_materialized(), materialized);
        if materialized {
            repo.open("checkpoint-session")
                .await
                .expect("reload must not reuse an already written sequence");
        }
        manager.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn reload_start_sees_the_previous_plugins_shutdown_checkpoint() {
    for materialized in [false, true] {
        let repo = InMemorySessionRepository::new();
        let factory = CheckpointFactory {
            checkpoint: true,
            ..CheckpointFactory::default()
        };
        let manager =
            SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
        let session = fixture_session(&manager, &repo, "checkpoint-session", materialized).await;
        session.reload().await.unwrap();
        assert!(
            factory.starts.lock().unwrap()[1]
                .iter()
                .any(|entry| { entry["customType"] == "checkpoint-fixture" }),
            "new plugin must read previous checkpoint (materialized={materialized})"
        );
        assert_eq!(session.history().is_materialized(), materialized);
        manager.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn cancelled_shutdown_retires_the_plugin_context_after_its_final_write() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let binding = PluginContextBinding::new();
    let access = Arc::new(PiPluginContext::new(
        PresentationMode::Print,
        binding.clone(),
    ));
    let runtime = PiRuntime::builder()
        .plugin(CheckpointPlugin(CheckpointFactory {
            checkpoint: true,
            pause_shutdown: Some(entered.clone()),
            ..CheckpointFactory::default()
        }))
        .provider(ScriptedProviderPlugin::scripted([]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .plugin_context(access as Arc<dyn PluginContext>)
        .build()
        .unwrap();
    let session = Session::ephemeral(runtime, SessionOptions::default())
        .await
        .unwrap();
    binding.bind(session.clone());
    let retained = pi_plugin::CommandContextParts::new(
        session.plugin_context(pi_plugin::PluginContextScope::Command),
    );
    let shutdown = tokio::spawn({
        let session = session.clone();
        async move { session.close().await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert!(
        session
            .navigation()
            .append_custom_entry("external-write", None)
            .await
            .is_err()
    );
    shutdown.abort();
    assert!(shutdown.await.unwrap_err().is_cancelled());
    assert!(session.is_closed());
    assert!(
        retained
            .session
            .append_entry("retired-write", None)
            .await
            .is_err()
    );
    session.close().await.unwrap();
    let entries = session.history().load().unwrap().entries;
    assert_eq!(
        entries
            .iter()
            .filter(|entry| matches!(
                entry.entry.as_ref(),
                pi_session::SessionEntry::Custom(custom) if custom.custom_type == "checkpoint-fixture"
            ))
            .count(),
        1
    );
}

#[tokio::test]
async fn resuming_the_current_file_keeps_shutdown_writes_and_sequence_ownership() {
    for alias in [false, true] {
        let repo = InMemorySessionRepository::new();
        let factory = CheckpointFactory {
            checkpoint: true,
            ..CheckpointFactory::default()
        };
        let manager =
            SessionManager::new(RepositorySessionFactory::new(repo.clone(), factory.clone()));
        let session = fixture_session(&manager, &repo, "checkpoint-session", true).await;
        let target = if alias {
            "checkpoint-session".to_string()
        } else {
            InMemorySessionRepository::storage_key_for("checkpoint-session")
        };
        session.resume_session(target).await.unwrap();
        assert!(
            factory.starts.lock().unwrap()[1]
                .iter()
                .any(|entry| { entry["customType"] == "checkpoint-fixture" }),
            "same-file resume must include shutdown checkpoint (alias={alias})"
        );
        session
            .navigation()
            .append_custom_entry("after-resume", None)
            .await
            .unwrap();
        repo.open("checkpoint-session").await.unwrap();
        manager.shutdown().await.unwrap();
    }
}
