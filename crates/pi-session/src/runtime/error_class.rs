//! Provider-owned classification of failed assistant turns.
//!
//! Session owns the recovery policy (compaction, bounded retry); the failure
//! category comes from the provider that produced the message.
use pi_contract::ProviderError;
use pi_core::{AssistantMessage, StopReason};
use pi_provider_core::ProviderFrozenRegistriesExt;
use pi_provider_core::{ProviderErrorClass, classify_provider_error_message};

use super::Generation;

impl Generation {
    /// Classifies a failed assistant message through the current generation's
    /// `Provider::classify_error` for `message.provider`, falling back to Pi's
    /// provider-neutral tables when that provider is not registered.
    /// Non-error messages are [`ProviderErrorClass::Other`].
    pub(crate) fn classify_assistant_error(
        &self,
        message: &AssistantMessage,
    ) -> ProviderErrorClass {
        if message.stop_reason != StopReason::Error {
            return ProviderErrorClass::Other;
        }
        let Some(error) = message.error_message.as_deref() else {
            return ProviderErrorClass::Other;
        };
        // Agent's typed ProviderError adds a Rust diagnostic prefix. Classify the
        // original provider text so anchored status/exclusion rules retain their meaning.
        let error = ProviderError::strip_display_prefix(error);
        self.runtime
            .registries()
            .model_runtime()
            .provider(&message.provider)
            .map_or_else(
                || classify_provider_error_message(error),
                |provider| provider.classify_error(error),
            )
    }
}
