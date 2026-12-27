//! Window-based (implicit) context-overflow signals, kept in sync with Pi
//! `packages/ai/src/utils/overflow.ts` `isContextOverflow` cases 2 and 3.
//! Explicit provider error text is classified by the producing provider
//! (`Provider::classify_error`); recovery policy stays in Session.
use pi_core::{AssistantMessage, StopReason};

/// Silent overflow (successful stop with usage above the window) and
/// length-stop overflow (zero output with the window filled).
pub(super) fn is_implicit_context_overflow(
    message: &AssistantMessage,
    context_window: Option<u64>,
) -> bool {
    let Some(window) = context_window.filter(|window| *window > 0) else {
        return false;
    };
    let input = message.usage.input.saturating_add(message.usage.cache_read);
    match message.stop_reason {
        StopReason::Stop => input > window,
        StopReason::Length if message.usage.output == 0 => input as f64 >= window as f64 * 0.99,
        _ => false,
    }
}

pub(super) fn is_recoverable_length(message: &AssistantMessage, desired_max_output: u64) -> bool {
    message.stop_reason == StopReason::Length
        && desired_max_output > 0
        && message.usage.output < desired_max_output
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_plugin_openai::{OpenAiCompatibleConfig, OpenAiCompatibleProvider};
    use pi_provider_core::{Provider, ProviderErrorClass};

    // Pi's `isContextOverflow`: explicit error classification, then window signals.
    // Vendor-specific cases are classified by an OpenAI-compatible provider registered
    // under the message's provider id, as a generation would route them.
    fn is_context_overflow(message: &AssistantMessage, context_window: Option<u64>) -> bool {
        let explicit = message.stop_reason == StopReason::Error
            && message.error_message.as_deref().is_some_and(|error| {
                let mut config = OpenAiCompatibleConfig::new("https://example.invalid/v1", "k");
                config.provider_id = message.provider.clone();
                OpenAiCompatibleProvider::new(config)
                    .unwrap()
                    .classify_error(error)
                    == ProviderErrorClass::ContextOverflow
            });
        explicit || is_implicit_context_overflow(message, context_window)
    }

    #[test]
    fn matches_current_typescript_overflow_oracle() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/compaction-current-oracle.json"
        ))
        .unwrap();
        for case in fixture["overflow"].as_array().unwrap() {
            let message: AssistantMessage =
                serde_json::from_value(case["message"].clone()).unwrap();
            assert_eq!(
                is_context_overflow(&message, case["contextWindow"].as_u64()),
                case["isContextOverflow"].as_bool().unwrap(),
                "{case}"
            );
            assert_eq!(
                is_recoverable_length(&message, case["desiredMaxOutput"].as_u64().unwrap()),
                case["isRecoverableLength"].as_bool().unwrap(),
                "{case}"
            );
        }
    }
}
