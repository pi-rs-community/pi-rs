use std::sync::{Arc, OnceLock};

use pi_core::ModelSpec;

pub(crate) fn azure_openai_shared_models() -> &'static [Arc<ModelSpec>] {
    static CATALOG: OnceLock<Vec<Arc<ModelSpec>>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let mut models: Vec<ModelSpec> = serde_json::from_str(include_str!("../data/azure.json"))
            .expect("checked-in Azure chat catalog");
        for model in &mut models {
            model.provider = crate::azure::AZURE_PROVIDER_ID.into();
        }
        models.into_iter().map(Arc::new).collect()
    })
}

pub(crate) fn azure_canonical_and_compat_shared_models() -> &'static [Arc<ModelSpec>] {
    static ALL_MODELS: OnceLock<Vec<Arc<ModelSpec>>> = OnceLock::new();
    ALL_MODELS.get_or_init(|| {
        let base = azure_openai_shared_models();
        let mut all = Vec::with_capacity(base.len() * 2);
        for model in base {
            let mut canonical = (**model).clone();
            canonical.provider = "azure".into();
            all.push(Arc::new(canonical));
            all.push(Arc::clone(model));
        }
        all
    })
}

/// Generated from the current checked-in Pi catalog with scripts/sync-provider-catalogs.py.
pub fn azure_openai_models() -> Vec<ModelSpec> {
    azure_openai_shared_models()
        .iter()
        .map(|model| (**model).clone())
        .collect()
}
