use std::sync::{Arc, OnceLock};

use pi_core::ModelSpec;

pub(crate) fn amazon_bedrock_shared_models() -> &'static [Arc<ModelSpec>] {
    static CATALOG: OnceLock<Vec<Arc<ModelSpec>>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        use std::io::Read;
        let compressed = include_bytes!(concat!(env!("OUT_DIR"), "/amazon-bedrock.json.gz"));
        let mut json = Vec::with_capacity(96 * 1024);
        flate2::read::GzDecoder::new(&compressed[..])
            .read_to_end(&mut json)
            .expect("decompress checked-in amazon-bedrock chat catalog");
        let models: Vec<ModelSpec> =
            serde_json::from_slice(&json).expect("checked-in amazon-bedrock chat catalog");
        models.into_iter().map(Arc::new).collect()
    })
}

/// Generated from the current checked-in Pi catalog with scripts/sync-provider-catalogs.py.
pub fn amazon_bedrock_models() -> Vec<ModelSpec> {
    amazon_bedrock_shared_models()
        .iter()
        .map(|model| (**model).clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bedrock::BEDROCK_CONVERSE_STREAM_API;

    #[test]
    fn catalog_includes_claude_nova_and_open_models() {
        let models = amazon_bedrock_models();
        assert!(
            models
                .iter()
                .any(|model| model.id.as_str().starts_with("anthropic."))
        );
        assert!(
            models
                .iter()
                .any(|model| model.id.as_str().starts_with("amazon.nova"))
        );
        assert!(
            models
                .iter()
                .any(|model| model.id.as_str().starts_with("openai."))
        );
        assert!(
            models
                .iter()
                .all(|model| model.api == BEDROCK_CONVERSE_STREAM_API)
        );
    }
}
