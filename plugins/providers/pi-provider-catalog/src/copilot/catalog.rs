use std::sync::{Arc, OnceLock};

use pi_core::ModelSpec;

pub(crate) fn github_copilot_shared_models() -> &'static [Arc<ModelSpec>] {
    static CATALOG: OnceLock<Vec<Arc<ModelSpec>>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let mut models: Vec<ModelSpec> =
            serde_json::from_str(include_str!("../data/github-copilot.json"))
                .expect("checked-in github-copilot chat catalog");
        for model in &mut models {
            if model.api == "anthropic-messages"
                && let Some(cache) = model.prompt_cache.as_deref_mut()
            {
                cache.budget_thinking_invalidates_replay = true;
            }
        }
        models.into_iter().map(Arc::new).collect()
    })
}

/// Generated from the current checked-in Pi catalog with scripts/sync-provider-catalogs.py.
pub fn github_copilot_models() -> Vec<ModelSpec> {
    github_copilot_shared_models()
        .iter()
        .map(|model| (**model).clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    const ANTHROPIC_MESSAGES_API: &str = "anthropic-messages";
    const OPENAI_COMPLETIONS_API: &str = "openai-completions";
    const OPENAI_RESPONSES_API: &str = "openai-responses";

    #[test]
    fn catalog_spans_all_three_copilot_protocols() {
        let models = github_copilot_models();
        assert!(
            models
                .iter()
                .any(|model| model.api == ANTHROPIC_MESSAGES_API)
        );
        assert!(
            models
                .iter()
                .any(|model| model.api == OPENAI_COMPLETIONS_API)
        );
        assert!(models.iter().any(|model| model.api == OPENAI_RESPONSES_API));
        assert!(
            models
                .iter()
                .any(|model| model.id.as_str() == "gpt-5.6-sol")
        );
    }
}
