//! Optional, domain-neutral settings persistence port for [`crate::StarlinePlugin`], backed by the
//! shared layered JSON settings store in [`pi_tui_support::store`].

use std::path::PathBuf;

use pi_core::Environment;
use pi_tui_support::store::{FileScopedJsonStore, InMemoryScopedJsonStore};
use serde_json::Value;

pub use pi_tui_support::store::{
    ScopedSettingsStore as StarlineSettingsStore, SettingsScopeInfo as StarlineSettingsScopeInfo,
};

pub(crate) fn merge_settings_values(
    base: Option<&Value>,
    overlay: Option<&Value>,
) -> Option<Value> {
    pi_tui_support::store::merge_json_values(base, overlay)
}

/// Thread-safe in-memory [`StarlineSettingsStore`] for programmable embedders and tests.
#[derive(Debug)]
pub struct InMemoryStarlineSettingsStore(InMemoryScopedJsonStore);

impl Default for InMemoryStarlineSettingsStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryStarlineSettingsStore {
    pub fn new() -> Self {
        Self(InMemoryScopedJsonStore::new("starline"))
    }

    pub fn with_scopes(self, scopes: Vec<StarlineSettingsScopeInfo>) -> Self {
        Self(self.0.with_scopes(scopes))
    }

    pub fn with_value(self, value: Value) -> Self {
        Self(self.0.with_value(value))
    }

    pub fn with_scoped_value(self, scope: impl Into<String>, value: Value) -> Self {
        Self(self.0.with_scoped_value(scope, value))
    }
}

impl StarlineSettingsStore for InMemoryStarlineSettingsStore {
    fn get_effective(&self) -> Result<Option<Value>, String> {
        self.0.get_effective()
    }

    fn patch_default(&self, patch: Value) -> Result<(), String> {
        self.0.patch_default(patch)
    }

    fn scopes(&self) -> Vec<StarlineSettingsScopeInfo> {
        self.0.scopes()
    }

    fn get_in_scope(&self, scope: &str) -> Result<Option<Value>, String> {
        self.0.get_in_scope(scope)
    }

    fn patch_in_scope(&self, scope: &str, patch: Value) -> Result<(), String> {
        self.0.patch_in_scope(scope, patch)
    }
}

/// Standalone file-backed [`StarlineSettingsStore`] persisting global settings to
/// `<agent_dir>/starline.json` and trusted project overrides to `<cwd>/.pi/starline.json`.
#[derive(Debug, Clone)]
pub struct FileStarlineSettingsStore(FileScopedJsonStore);

impl FileStarlineSettingsStore {
    pub fn new(
        global_path: Option<PathBuf>,
        project_path: Option<PathBuf>,
        project_trusted: bool,
    ) -> Self {
        Self(FileScopedJsonStore::new(
            "starline",
            "starline.json",
            global_path,
            project_path,
            project_trusted,
        ))
    }

    pub fn from_env(env: &Environment) -> Option<Self> {
        FileScopedJsonStore::from_env(env, "starline", "starline.json").map(Self)
    }
}

impl StarlineSettingsStore for FileStarlineSettingsStore {
    fn get_effective(&self) -> Result<Option<Value>, String> {
        self.0.get_effective()
    }

    fn patch_default(&self, patch: Value) -> Result<(), String> {
        self.0.patch_default(patch)
    }

    fn scopes(&self) -> Vec<StarlineSettingsScopeInfo> {
        self.0.scopes()
    }

    fn get_in_scope(&self, scope: &str) -> Result<Option<Value>, String> {
        self.0.get_in_scope(scope)
    }

    fn patch_in_scope(&self, scope: &str, patch: Value) -> Result<(), String> {
        self.0.patch_in_scope(scope, patch)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;
    use crate::{StarlineIconMode, StarlinePlugin, StarlineSegment};

    #[test]
    fn file_starline_store_skips_untrusted_malformed_project_file_and_merges_when_trusted() {
        let dir = tempfile::tempdir().unwrap();
        let agent_file = dir.path().join("agent").join("starline.json");
        let project_file = dir.path().join("repo").join(".pi").join("starline.json");
        std::fs::create_dir_all(agent_file.parent().unwrap()).unwrap();
        std::fs::create_dir_all(project_file.parent().unwrap()).unwrap();
        std::fs::write(
            &agent_file,
            r#"{"enabled": true, "icons": {"mode": "ascii"}}"#,
        )
        .unwrap();
        std::fs::write(&project_file, "{broken").unwrap();

        let untrusted = FileStarlineSettingsStore::new(
            Some(agent_file.clone()),
            Some(project_file.clone()),
            false,
        );
        assert_eq!(
            untrusted.get_effective().unwrap(),
            Some(json!({"enabled": true, "icons": {"mode": "ascii"}}))
        );
        let err = untrusted
            .patch_in_scope("project", json!({"showEditorHint": true}))
            .unwrap_err();
        assert!(err.contains("project trust"), "{err}");
        let untrusted_scopes = untrusted.scopes();
        let project_scope = untrusted_scopes
            .iter()
            .find(|scope| scope.id == "project")
            .unwrap();
        assert!(!project_scope.writable);

        std::fs::write(&project_file, r#"{"showEditorHint": true}"#).unwrap();
        let trusted = FileStarlineSettingsStore::new(Some(agent_file), Some(project_file), true);
        assert_eq!(
            trusted.get_effective().unwrap(),
            Some(json!({
                "enabled": true,
                "icons": {"mode": "ascii"},
                "showEditorHint": true
            }))
        );
        let scopes = trusted.scopes();
        assert_eq!(scopes.len(), 2);
        assert!(
            scopes[0]
                .location
                .as_deref()
                .is_some_and(|loc| loc.ends_with("starline.json")),
            "{:?}",
            scopes[0].location
        );
        assert_eq!(scopes[1].location.as_deref(), Some(".pi/starline.json"));
    }

    #[test]
    fn file_starline_store_omitted_enabled_stays_disabled_for_builtin_but_preserves_other_fields() {
        let dir = tempfile::tempdir().unwrap();
        let agent_file = dir.path().join("agent").join("starline.json");
        std::fs::create_dir_all(agent_file.parent().unwrap()).unwrap();
        std::fs::write(
            &agent_file,
            r#"{"icons": {"mode": "ascii"}, "pill": {"segments": ["model", "git"]}}"#,
        )
        .unwrap();

        let store = FileStarlineSettingsStore::new(Some(agent_file), None, false);
        let plugin = StarlinePlugin::from_store(Arc::new(store)).unwrap();
        assert!(!plugin.config().enabled);
        assert_eq!(plugin.config().icon_mode, StarlineIconMode::Ascii);
        assert_eq!(
            plugin.config().segments,
            vec![StarlineSegment::Model, StarlineSegment::Git]
        );
    }

    #[test]
    fn file_starline_store_treats_whitespace_as_empty_and_rejects_non_object_json() {
        let dir = tempfile::tempdir().unwrap();
        let agent_file = dir.path().join("agent").join("starline.json");
        std::fs::create_dir_all(agent_file.parent().unwrap()).unwrap();

        std::fs::write(&agent_file, "   \n\t ").unwrap();
        let empty_store = FileStarlineSettingsStore::new(Some(agent_file.clone()), None, false);
        assert_eq!(empty_store.get_effective().unwrap(), None);

        for invalid in ["null", "[]", "true", "\"ascii\""] {
            std::fs::write(&agent_file, invalid).unwrap();
            let err = empty_store.get_effective().unwrap_err();
            assert!(
                err.contains("starline.json") && err.contains("object"),
                "expected path-attributed object error for {invalid}, got: {err}"
            );
        }
    }
}
