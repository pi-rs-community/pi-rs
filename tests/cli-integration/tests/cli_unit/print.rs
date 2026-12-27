use std::sync::Arc;

use pi_core::{AssistantMessage, ContentBlock, Message, StopReason, TextContent};

use pi_cli::test_support::print::{print_agent_outcome, run_print_with_sinks};

fn assistant(stop_reason: StopReason, text: &str, error_message: Option<&str>) -> Message {
    let mut message: AssistantMessage = serde_json::from_value(serde_json::json!({
        "content": [],
        "api": "openai-completions",
        "provider": "fixture",
        "model": "fixture-model",
        "usage": pi_core::Usage::default(),
        "stopReason": "stop",
        "timestamp": 0,
    }))
    .unwrap();
    if !text.is_empty() {
        message
            .content
            .push(ContentBlock::Text(TextContent::new(text)));
    }
    message.stop_reason = stop_reason;
    message.error_message = error_message.map(str::to_string);
    Message::Assistant(Arc::new(message))
}

#[test]
fn print_agent_outcome_returns_error_for_failed_or_aborted_assistant_message() {
    let error = print_agent_outcome(&[assistant(
        StopReason::Error,
        "",
        Some("HTTP 500 provider failure"),
    )])
    .unwrap_err();
    assert_eq!(error, "HTTP 500 provider failure");

    let aborted = print_agent_outcome(&[assistant(StopReason::Aborted, "", None)]).unwrap_err();
    assert_eq!(aborted, "Request aborted");
}

#[test]
fn print_agent_outcome_returns_text_for_successful_assistant_message() {
    let text = print_agent_outcome(&[assistant(StopReason::Stop, "final answer", None)])
        .unwrap()
        .unwrap();
    assert_eq!(text, "final answer");
}

#[tokio::test]
async fn run_print_survives_stale_generation_refresh_during_prompt() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use pi_core::{ModelId, ProviderId};
    use pi_session::{
        CreateSessionOptions, PreparedSessionGeneration, SessionGenerationRequest, SessionManager,
        SessionOptions,
    };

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
                let turn_text = if generation == 0 {
                    "stale answer"
                } else {
                    "refreshed print answer"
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
                Ok(PreparedSessionGeneration::new(runtime, options))
            }
        }
    });
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    assert_eq!(generations.load(Ordering::SeqCst), 1);

    let mut outputs = Vec::new();
    let mut notices = Vec::new();
    run_print_with_sinks(
        session,
        Some("hello".into()),
        false,
        &mut |text| outputs.push(text.to_string()),
        &mut |notice| notices.push(notice),
    )
    .await
    .expect("print mode should survive stale-generation refresh");

    assert_eq!(generations.load(Ordering::SeqCst), 2);
    assert_eq!(outputs, vec!["refreshed print answer"]);
    assert!(notices.is_empty());
    manager.shutdown().await.unwrap();
}
