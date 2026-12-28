use std::sync::{Arc, OnceLock};

use pi_core::ModelSpec;

pub(crate) fn google_shared_models() -> &'static [Arc<ModelSpec>] {
    static CATALOG: OnceLock<Vec<Arc<ModelSpec>>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let models: Vec<ModelSpec> = serde_json::from_str(include_str!("../data/google.json"))
            .expect("checked-in google chat catalog");
        models.into_iter().map(Arc::new).collect()
    })
}

/// Generated from the current checked-in Pi catalog with scripts/sync-provider-catalogs.py.
pub fn google_models() -> Vec<ModelSpec> {
    google_shared_models()
        .iter()
        .map(|model| (**model).clone())
        .collect()
}
