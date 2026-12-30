use std::sync::{Arc, OnceLock};

use pi_core::ModelSpec;

/// Returns the cached built-in OpenRouter model specs as shared handles.
pub fn openrouter_shared_models() -> Arc<[Arc<ModelSpec>]> {
    static CATALOG: OnceLock<Arc<[Arc<ModelSpec>]>> = OnceLock::new();
    Arc::clone(CATALOG.get_or_init(|| {
        use std::io::Read;
        let compressed = include_bytes!(concat!(env!("OUT_DIR"), "/openrouter.json.gz"));
        let mut json = Vec::with_capacity(240 * 1024);
        flate2::read::GzDecoder::new(&compressed[..])
            .read_to_end(&mut json)
            .expect("decompress checked-in openrouter chat catalog");
        let mut models: Vec<ModelSpec> =
            serde_json::from_slice(&json).expect("checked-in openrouter chat catalog");
        for model in &mut models {
            if model.api == "anthropic-messages"
                && let Some(cache) = model.prompt_cache.as_deref_mut()
            {
                cache.budget_thinking_invalidates_replay = true;
            }
        }
        models.into_iter().map(Arc::new).collect()
    }))
}

/// Generated from the current checked-in Pi catalog with scripts/sync-provider-catalogs.py.
pub fn openrouter_models() -> Vec<ModelSpec> {
    openrouter_shared_models()
        .iter()
        .map(|model| (**model).clone())
        .collect()
}
