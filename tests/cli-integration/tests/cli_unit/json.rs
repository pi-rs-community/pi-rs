use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use pi_core::{ModelId, ProviderId};
use pi_session::{
    CreateSessionOptions, PreparedSessionGeneration, SessionGenerationRequest, SessionManager,
    SessionOptions,
};

use pi_cli::test_support::json::{JsonEventStream, run_json_with_emitter};

#[tokio::test]
async fn run_json_with_generation_binding_captures_all_events_across_stale_refresh() {
    let stale = Arc::new(AtomicBool::new(true));
    let generations = Arc::new(AtomicUsize::new(0));
    let event_stream = JsonEventStream::new();
    let manager = SessionManager::new({
        let stale = Arc::clone(&stale);
        let generations = Arc::clone(&generations);
        let event_stream = event_stream.clone();
        move |_request: SessionGenerationRequest| {
            let stale = Arc::clone(&stale);
            let generations = Arc::clone(&generations);
            let event_stream = event_stream.clone();
            async move {
                let generation = generations.fetch_add(1, Ordering::SeqCst);
                let turn_text = if generation == 0 {
                    "stale answer"
                } else {
                    "refreshed json answer"
                };
                let runtime = pi_agent::PiRuntime::builder()
                    .provider(pi_test_support::ScriptedProviderPlugin::scripted([
                        pi_test_support::ScriptedTurn::Text(turn_text.to_string()),
                    ]))
                    .agent_options(pi_agent::AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..pi_agent::AgentOptions::default()
                    })
                    .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                    .build()?;
                let options = if generation == 0 {
                    let stale_flag = Arc::clone(&stale);
                    SessionOptions::default().generation_freshness(Arc::new(move || {
                        Ok(stale_flag.load(Ordering::SeqCst))
                    }))
                } else {
                    SessionOptions::default()
                };
                Ok(PreparedSessionGeneration::new(runtime, options)
                    .bind_generation(move |generation| event_stream.bind_generation(&generation)))
            }
        }
    });
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    assert_eq!(generations.load(Ordering::SeqCst), 1);

    let mut emitted = Vec::new();
    run_json_with_emitter(
        session,
        Some("hello".into()),
        false,
        Some(event_stream),
        &mut |value| {
            emitted.push(value);
        },
    )
    .await
    .expect("json mode should survive stale-generation refresh");

    assert_eq!(generations.load(Ordering::SeqCst), 2);
    let types: Vec<&str> = emitted
        .iter()
        .filter_map(|value| value.get("type").and_then(|v| v.as_str()))
        .collect();
    assert_eq!(types.first().copied(), Some("session"));
    assert!(
        types.contains(&"agent_start"),
        "expected agent_start after refresh, got types: {types:?}"
    );
    assert!(
        types.contains(&"agent_end"),
        "expected agent_end after refresh, got types: {types:?}"
    );
    assert!(
        emitted
            .iter()
            .any(|value| value.to_string().contains("refreshed json answer")),
        "expected refreshed assistant text in emitted JSON events: {emitted:?}"
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn run_json_observe_fallback_survives_stale_generation_refresh() {
    let stale = Arc::new(AtomicBool::new(true));
    let generations = Arc::new(AtomicUsize::new(0));
    let manager = SessionManager::new({
        let stale = Arc::clone(&stale);
        let generations = Arc::clone(&generations);
        move |_request: SessionGenerationRequest| {
            let stale = Arc::clone(&stale);
            let generations = Arc::clone(&generations);
            async move {
                let generation = generations.fetch_add(1, Ordering::SeqCst);
                let runtime = pi_agent::PiRuntime::builder()
                    .provider(pi_test_support::ScriptedProviderPlugin::scripted([
                        pi_test_support::ScriptedTurn::Text("refreshed fallback".to_string()),
                    ]))
                    .agent_options(pi_agent::AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..pi_agent::AgentOptions::default()
                    })
                    .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                    .build()?;
                let options = if generation == 0 {
                    let stale_flag = Arc::clone(&stale);
                    SessionOptions::default().generation_freshness(Arc::new(move || {
                        Ok(stale_flag.load(Ordering::SeqCst))
                    }))
                } else {
                    SessionOptions::default()
                };
                Ok(PreparedSessionGeneration::new(runtime, options))
            }
        }
    });
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let mut emitted = Vec::new();
    run_json_with_emitter(session, Some("hello".into()), false, None, &mut |value| {
        emitted.push(value);
    })
    .await
    .expect("observe fallback should not fail on stale-generation refresh");
    assert_eq!(generations.load(Ordering::SeqCst), 2);
    assert_eq!(emitted[0]["type"], "session");
    manager.shutdown().await.unwrap();
}
