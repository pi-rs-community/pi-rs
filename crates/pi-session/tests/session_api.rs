use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use pi_agent::AgentOptions;
use pi_core::{ModelId, ModelSpec, PluginId, ProviderId, ThinkingLevel};
use pi_plugin::{
    CustomMessageContent, InputStreamingBehavior, IsolatedSessionRequest, NewSessionOptions,
    ProviderPlugin, ProviderRegisterContext,
};
use pi_runtime::PiRuntime;
use pi_session::{
    AgentSessionEvent, CreateSessionOptions, ForkPosition, NoticeLevel, PreparedSessionGeneration,
    PromptOutcome, Session, SessionEntry, SessionError, SessionGenerationRequest, SessionLocation,
    SessionManager, SessionManagerError, SessionOptions,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

struct ApiCatalog;

#[pi_plugin::provider_plugin]
impl ProviderPlugin for ApiCatalog {
    fn id(&self) -> PluginId {
        PluginId::new("session-api-catalog")
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_plugin::Result<()> {
        let mut reasoning = ModelSpec::new("scripted", "reasoning", "Reasoning", "scripted");
        reasoning.reasoning = true;
        context.register_model(reasoning)?;
        context.register_model(ModelSpec::new("scripted", "plain", "Plain", "scripted"))
    }
}

fn scripted_runtime(turns: impl IntoIterator<Item = ScriptedTurn>) -> PiRuntime {
    PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted(turns))
        .provider(ApiCatalog)
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("reasoning"),
            thinking_level: ThinkingLevel::High,
            ..AgentOptions::default()
        })
        .build()
        .unwrap()
}

fn reloadable_manager() -> (SessionManager, Arc<AtomicU64>) {
    let builds = Arc::new(AtomicU64::new(0));
    let builds_for_factory = Arc::clone(&builds);
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let builds = Arc::clone(&builds_for_factory);
        async move {
            let gen_num = builds.fetch_add(1, Ordering::AcqRel) + 1;
            let runtime = scripted_runtime([ScriptedTurn::Text(format!("reply gen {gen_num}"))]);
            Ok::<_, SessionError>(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    (manager, builds)
}

#[tokio::test]
async fn ephemeral_session_prompt_round_trip() {
    let session = Session::ephemeral(
        scripted_runtime([ScriptedTurn::Text("hello back".into())]),
        SessionOptions::default(),
    )
    .await
    .unwrap();

    assert_eq!(session.location(), SessionLocation::Ephemeral);
    assert!(session.is_idle());
    assert!(!session.is_closed());

    let outcome = session.prompt("hello").await.unwrap();
    let PromptOutcome::Agent(agent_outcome) = outcome else {
        panic!("expected agent outcome, got {outcome:?}");
    };
    let reply = agent_outcome
        .new_messages
        .iter()
        .find_map(|message| match message {
            pi_core::Message::Assistant(assistant) => Some(
                assistant
                    .content
                    .iter()
                    .filter_map(|block| match block {
                        pi_core::ContentBlock::Text(text) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect::<String>(),
            ),
            _ => None,
        })
        .unwrap();
    assert_eq!(reply, "hello back");
    assert!(session.is_idle());

    let document = session.history().load().unwrap();
    assert_eq!(document.messages().len(), 2);

    session.close().await.unwrap();
    assert!(session.is_closed());
    // Closing an already closed standalone session is idempotent.
    session.close().await.unwrap();
}

#[tokio::test]
async fn config_set_model_records_model_then_thinking_change() {
    let session = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();

    assert_eq!(session.snapshot().agent.model_id, ModelId::new("reasoning"));
    assert_eq!(session.snapshot().agent.thinking_level, ThinkingLevel::High);

    let initial_len = session.history().branch_entries().unwrap().len();
    session
        .config()
        .set_model(ProviderId::new("scripted"), ModelId::new("plain"))
        .await
        .unwrap();

    let snapshot = session.snapshot();
    assert_eq!(snapshot.agent.model_id, ModelId::new("plain"));
    assert_eq!(snapshot.agent.thinking_level, ThinkingLevel::Off);

    let entries = session.history().branch_entries().unwrap();
    assert_eq!(entries.len(), initial_len + 2);
    match entries[initial_len].entry.as_ref() {
        SessionEntry::ModelChange(change) => {
            assert_eq!(change.provider, ProviderId::new("scripted"));
            assert_eq!(change.model_id, ModelId::new("plain"));
        }
        other => panic!("expected ModelChange first, got {other:?}"),
    }
    match entries[initial_len + 1].entry.as_ref() {
        SessionEntry::ThinkingLevelChange(change) => {
            assert_eq!(change.thinking_level, "off");
        }
        other => panic!("expected ThinkingLevelChange second, got {other:?}"),
    }
}

#[tokio::test]
async fn queue_clear_returns_snapshot() {
    let session = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();

    session
        .queue_user_input("first queued", InputStreamingBehavior::Steer)
        .await
        .unwrap();
    session
        .queue_user_input("second queued", InputStreamingBehavior::FollowUp)
        .await
        .unwrap();
    assert!(session.has_pending_messages());

    let cleared = session.queue().clear().await.unwrap();
    let cleared_texts: Vec<&str> = cleared
        .items
        .iter()
        .map(|item| item.text.as_str())
        .collect();
    assert_eq!(cleared_texts, vec!["first queued", "second queued"]);
    assert!(!session.has_pending_messages());
    assert!(session.snapshot().queue.items.is_empty());
}

#[tokio::test]
async fn history_view_reads_current_generation_after_reload() {
    let (manager, builds) = reloadable_manager();
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    session.prompt("turn one").await.unwrap();
    let before_gen = session.current_generation();
    let before_messages = session.history().load().unwrap().messages().len();
    assert_eq!(before_messages, 2);
    assert_eq!(builds.load(Ordering::Acquire), 1);

    session.reload().await.unwrap();
    assert_eq!(builds.load(Ordering::Acquire), 2);
    assert!(!before_gen.ptr_eq(&session.current_generation()));

    // History view reads from the active generation after reload and sees new writes.
    assert_eq!(session.history().load().unwrap().messages().len(), 2);
    let custom_id = session
        .navigation()
        .append_custom_entry("after-reload", None)
        .await
        .unwrap();
    assert!(session.history().get_entry(&custom_id).is_some());

    session.prompt("turn two").await.unwrap();
    let doc = session.history().load().unwrap();
    assert_eq!(doc.messages().len(), 4);
    assert!(doc.entries.iter().any(|record| record.id == custom_id));

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn subscribe_run_stays_pinned_after_reload() {
    let (manager, _) = reloadable_manager();
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let mut pinned = session.subscribe_run();
    session.notify_plugin("before reload".into(), NoticeLevel::Info);

    let first = tokio::time::timeout(Duration::from_secs(2), pinned.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        first.event,
        AgentSessionEvent::PluginNotice { ref message, .. } if message == "before reload"
    ));

    session.reload().await.unwrap();

    let mut fresh = session.subscribe_run();
    session.notify_plugin("after reload".into(), NoticeLevel::Info);

    // The fresh subscription on the new generation observes the post-reload notice.
    let next_fresh = tokio::time::timeout(Duration::from_secs(2), fresh.events.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        next_fresh.event,
        AgentSessionEvent::PluginNotice { ref message, .. } if message == "after reload"
    ));

    // The pre-reload subscription stayed pinned to the retired generation and never sees it.
    let pinned_result =
        tokio::time::timeout(Duration::from_millis(100), pinned.events.recv()).await;
    if let Ok(Ok(event)) = pinned_result {
        panic!("pinned subscription must not see post-reload event: {event:?}");
    }

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn reload_on_ephemeral_without_manager_is_unsupported() {
    let session = Session::ephemeral(scripted_runtime([]), SessionOptions::default())
        .await
        .unwrap();

    assert!(matches!(
        session.reload().await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session.new_session(NewSessionOptions::default()).await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session
            .replace_session(CreateSessionOptions::ephemeral())
            .await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session.resume_session("missing").await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session.fork_session("entry-1", ForkPosition::At).await,
        Err(SessionManagerError::Standalone)
    ));
    assert!(matches!(
        session
            .children()
            .launch(IsolatedSessionRequest::new(CustomMessageContent::Text(
                "child".into()
            )))
            .await,
        Err(SessionManagerError::Standalone)
    ));

    session.close().await.unwrap();
}
