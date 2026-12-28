//! Provider-specific failure classification for OpenAI-compatible endpoints.
use std::sync::LazyLock;

use pi_provider_core::{ProviderErrorClass, classify_provider_error_message_with};

// Pi `packages/ai/src/utils/overflow.ts` CEREBRAS_BODYLESS_OVERFLOW_PATTERN, verbatim.
static CEREBRAS_BODYLESS_OVERFLOW: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r"(?i)^4(?:00|13)\s*(?:status code)?\s*\(no body\)")
        .expect("constant Cerebras overflow pattern")
});

/// Classifies failure text for an OpenAI-compatible provider id.
///
/// Applies Pi's provider-neutral tables plus Pi's Cerebras rule: Cerebras
/// reports context overflow as a bodyless HTTP 400/413. Like Pi, the rule is
/// keyed on the provider id, not on the endpoint host.
pub fn classify_openai_compatible_error(provider: &str, error: &str) -> ProviderErrorClass {
    classify_provider_error_message_with(error, |error| {
        provider == "cerebras" && CEREBRAS_BODYLESS_OVERFLOW.is_match(error)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        OpenAiCompatibleConfig, OpenAiCompatibleProvider, OpenAiResponsesCompatibleProvider,
    };
    use pi_core::ProviderId;
    use pi_provider_core::Provider;

    fn provider(id: &str) -> OpenAiCompatibleProvider {
        let mut config = OpenAiCompatibleConfig::new("https://api.cerebras.ai/v1", "key");
        config.provider_id = ProviderId::new(id);
        OpenAiCompatibleProvider::new(config).unwrap()
    }

    fn responses_provider(id: &str) -> OpenAiResponsesCompatibleProvider {
        let mut config = OpenAiCompatibleConfig::new("https://api.cerebras.ai/v1", "key");
        config.provider_id = ProviderId::new(id);
        OpenAiResponsesCompatibleProvider::new(config).unwrap()
    }

    #[test]
    fn cerebras_provider_classifies_bodyless_413_as_overflow() {
        for cerebras in [
            &provider("cerebras") as &dyn Provider,
            &responses_provider("cerebras"),
        ] {
            for message in [
                "400 status code (no body)",
                "413 status code (no body)",
                "413(no body)",
                "400 (no body)",
            ] {
                assert_eq!(
                    cerebras.classify_error(message),
                    ProviderErrorClass::ContextOverflow,
                    "{message}"
                );
            }
            // Pi's non-overflow exclusions still win over the Cerebras rule.
            assert_eq!(
                cerebras.classify_error("400 (no body) rate limit"),
                ProviderErrorClass::Transient
            );
            assert_eq!(
                cerebras.classify_error("503 service unavailable"),
                ProviderErrorClass::Transient
            );
        }
    }

    #[test]
    fn non_cerebras_provider_keeps_generic_classification() {
        // Pi keys the bodyless rule on the provider id, not the endpoint host.
        for other in [
            &provider("openai-compatible") as &dyn Provider,
            &responses_provider("openai-compatible"),
        ] {
            assert_eq!(
                other.classify_error("400 status code (no body)"),
                ProviderErrorClass::Other
            );
            assert_eq!(
                other.classify_error("413(no body)"),
                ProviderErrorClass::Other
            );
            assert_eq!(
                other.classify_error("413 status code (no body)"),
                ProviderErrorClass::ContextOverflow
            );
            assert_eq!(
                other.classify_error("prompt is too long"),
                ProviderErrorClass::ContextOverflow
            );
        }
        assert_eq!(
            classify_openai_compatible_error("openai-compatible", "400 (no body)"),
            ProviderErrorClass::Other
        );
    }
}
