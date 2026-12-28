use super::*;
use pi_core::{AssistantMessage, ModelSpec};
use pi_provider_core::{ProviderErrorClass, ProviderPlugin, ProviderRegisterContext};

const CUSTOM_OVERFLOW: &str = "vendor says the window is full";

struct ClassifyingProvider;

#[async_trait]
impl pi_provider_core::Provider for ClassifyingProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("classifying")
    }

    fn classify_error(&self, error: &str) -> ProviderErrorClass {
        if error == CUSTOM_OVERFLOW {
            ProviderErrorClass::ContextOverflow
        } else {
            pi_provider_core::classify_provider_error_message(error)
        }
    }
}

struct ClassifyingProviderPlugin;

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for ClassifyingProviderPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("classifying-provider")
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
        context.register_provider(Arc::new(ClassifyingProvider))?;
        context.register_model(ModelSpec::new(
            "classifying",
            "model",
            "Classifying",
            "openai-completions",
        ))
    }
}

fn failed_assistant(provider: &str, error: &str) -> AssistantMessage {
    AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: Vec::new(),
        api: "openai-completions".to_string(),
        provider: ProviderId::new(provider),
        model: ModelId::new("model"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: Usage::default(),
        stop_reason: StopReason::Error,
        error_message: Some(error.to_owned()),
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 0,
    }
}

async fn session() -> Arc<Generation> {
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .provider(ClassifyingProviderPlugin)
        .build()
        .unwrap();
    Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap()
}

#[tokio::test]
async fn session_uses_registered_provider_error_classifier() {
    let session = session().await;
    // Agent's typed ProviderError prefix is removed before the provider sees the text.
    let message = failed_assistant(
        "classifying",
        &format!("provider failed: {CUSTOM_OVERFLOW}"),
    );
    assert_eq!(
        pi_provider_core::classify_provider_error_message(CUSTOM_OVERFLOW),
        ProviderErrorClass::Other
    );
    assert_eq!(
        session.classify_assistant_error(&message),
        ProviderErrorClass::ContextOverflow
    );
    let mut stopped = message.clone();
    stopped.stop_reason = StopReason::Stop;
    assert_eq!(
        session.classify_assistant_error(&stopped),
        ProviderErrorClass::Other
    );
    session.shutdown().await;
}

#[tokio::test]
async fn unregistered_provider_falls_back_to_default_classifier() {
    let session = session().await;
    for (error, expected) in [
        (CUSTOM_OVERFLOW, ProviderErrorClass::Other),
        ("400 status code (no body)", ProviderErrorClass::Other),
        ("413(no body)", ProviderErrorClass::Other),
        (
            "provider failed: 413 status code (no body)",
            ProviderErrorClass::ContextOverflow,
        ),
        (
            "provider protocol error: prompt is too long",
            ProviderErrorClass::ContextOverflow,
        ),
        (
            "provider failed: 503 service unavailable",
            ProviderErrorClass::Transient,
        ),
    ] {
        assert_eq!(
            session.classify_assistant_error(&failed_assistant("unregistered", error)),
            expected,
            "{error}"
        );
    }
    session.shutdown().await;
}
