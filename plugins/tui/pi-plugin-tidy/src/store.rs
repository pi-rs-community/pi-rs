//! Optional, domain-neutral settings persistence port for [`crate::TidyPlugin`], backed by the
//! shared layered JSON settings store in [`pi_tui_support::store`].

use std::path::PathBuf;

use pi_core::Environment;
use pi_tui_support::store::{FileScopedJsonStore, InMemoryScopedJsonStore};
use serde_json::Value;

pub use pi_tui_support::store::{
    ScopedSettingsStore as TidySettingsStore, SettingsScopeInfo as TidySettingsScopeInfo,
};

pub(crate) fn merge_settings_values(
    base: Option<&Value>,
    overlay: Option<&Value>,
) -> Option<Value> {
    pi_tui_support::store::merge_json_values(base, overlay)
}

#[cfg(feature = "ratatui")]
pub(crate) fn apply_settings_patch(
    base: Option<&Value>,
    patch: Value,
) -> Result<Option<Value>, String> {
    pi_tui_support::store::apply_json_patch(base, patch, "tidy")
}

/// Thread-safe in-memory [`TidySettingsStore`] for programmable embedders and tests.
#[derive(Debug)]
pub struct InMemoryTidySettingsStore(InMemoryScopedJsonStore);

impl Default for InMemoryTidySettingsStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryTidySettingsStore {
    pub fn new() -> Self {
        Self(InMemoryScopedJsonStore::new("tidy"))
    }

    pub fn with_scopes(self, scopes: Vec<TidySettingsScopeInfo>) -> Self {
        Self(self.0.with_scopes(scopes))
    }

    pub fn with_value(self, value: Value) -> Self {
        Self(self.0.with_value(value))
    }

    pub fn with_scoped_value(self, scope: impl Into<String>, value: Value) -> Self {
        Self(self.0.with_scoped_value(scope, value))
    }
}

impl TidySettingsStore for InMemoryTidySettingsStore {
    fn get_effective(&self) -> Result<Option<Value>, String> {
        self.0.get_effective()
    }

    fn patch_default(&self, patch: Value) -> Result<(), String> {
        self.0.patch_default(patch)
    }

    fn scopes(&self) -> Vec<TidySettingsScopeInfo> {
        self.0.scopes()
    }

    fn get_in_scope(&self, scope: &str) -> Result<Option<Value>, String> {
        self.0.get_in_scope(scope)
    }

    fn patch_in_scope(&self, scope: &str, patch: Value) -> Result<(), String> {
        self.0.patch_in_scope(scope, patch)
    }
}

/// Standalone file-backed [`TidySettingsStore`] persisting global settings to
/// `<agent_dir>/tidy.json` and trusted project overrides to `<cwd>/.pi/tidy.json`.
#[derive(Debug, Clone)]
pub struct FileTidySettingsStore(FileScopedJsonStore);

impl FileTidySettingsStore {
    pub fn new(
        global_path: Option<PathBuf>,
        project_path: Option<PathBuf>,
        project_trusted: bool,
    ) -> Self {
        Self(FileScopedJsonStore::new(
            "tidy",
            "tidy.json",
            global_path,
            project_path,
            project_trusted,
        ))
    }

    pub fn from_env(env: &Environment) -> Option<Self> {
        FileScopedJsonStore::from_env(env, "tidy", "tidy.json").map(Self)
    }
}

impl TidySettingsStore for FileTidySettingsStore {
    fn get_effective(&self) -> Result<Option<Value>, String> {
        self.0.get_effective()
    }

    fn patch_default(&self, patch: Value) -> Result<(), String> {
        self.0.patch_default(patch)
    }

    fn scopes(&self) -> Vec<TidySettingsScopeInfo> {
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
    use super::*;
    use serde_json::json;

    #[test]
    fn in_memory_tidy_store_patches_merges_and_enforces_read_only_scopes() {
        let store = InMemoryTidySettingsStore::new()
            .with_scopes(vec![
                TidySettingsScopeInfo::writable("global", "global")
                    .with_location("~/.pi/agent/tidy.json")
                    .with_default(true),
                TidySettingsScopeInfo::writable("project", "project")
                    .with_location(".pi/tidy.json"),
                TidySettingsScopeInfo::read_only(
                    "workspace",
                    "workspace",
                    "workspace settings are read-only",
                ),
            ])
            .with_scoped_value("global", json!({"enabled": true, "style": "rail"}))
            .with_scoped_value("project", json!({"style": "frame"}));

        assert_eq!(
            store.get_effective().unwrap(),
            Some(json!({"enabled": true, "style": "frame"}))
        );
        store
            .patch_in_scope("project", json!({"icons": false, "style": null}))
            .unwrap();
        assert_eq!(
            store.get_in_scope("project").unwrap(),
            Some(json!({"icons": false}))
        );
        assert_eq!(
            store.get_effective().unwrap(),
            Some(json!({"enabled": true, "style": "rail", "icons": false}))
        );

        let err = store
            .patch_in_scope("workspace", json!({"icons": true}))
            .unwrap_err();
        assert!(err.contains("read-only"), "{err}");
    }

    #[test]
    fn file_tidy_store_skips_untrusted_malformed_project_file_and_merges_when_trusted() {
        let dir = tempfile::tempdir().unwrap();
        let agent_file = dir.path().join("agent").join("tidy.json");
        let project_file = dir.path().join("repo").join(".pi").join("tidy.json");
        std::fs::create_dir_all(agent_file.parent().unwrap()).unwrap();
        std::fs::create_dir_all(project_file.parent().unwrap()).unwrap();
        std::fs::write(&agent_file, r#"{"enabled": true, "style": "frame"}"#).unwrap();
        std::fs::write(&project_file, "{not-json").unwrap();

        let untrusted =
            FileTidySettingsStore::new(Some(agent_file.clone()), Some(project_file.clone()), false);
        assert_eq!(
            untrusted.get_effective().unwrap(),
            Some(json!({"enabled": true, "style": "frame"}))
        );
        let err = untrusted
            .patch_in_scope("project", json!({"icons": false}))
            .unwrap_err();
        assert!(err.contains("project trust"), "{err}");
        let untrusted_scopes = untrusted.scopes();
        let project_scope = untrusted_scopes
            .iter()
            .find(|scope| scope.id == "project")
            .unwrap();
        assert!(!project_scope.writable);

        std::fs::write(&project_file, r#"{"icons": false}"#).unwrap();
        let trusted = FileTidySettingsStore::new(Some(agent_file), Some(project_file), true);
        assert_eq!(
            trusted.get_effective().unwrap(),
            Some(json!({"enabled": true, "style": "frame", "icons": false}))
        );
        let scopes = trusted.scopes();
        assert_eq!(scopes.len(), 2);
        assert!(
            scopes[0]
                .location
                .as_deref()
                .is_some_and(|loc| loc.ends_with("tidy.json")),
            "{:?}",
            scopes[0].location
        );
        assert_eq!(scopes[1].location.as_deref(), Some(".pi/tidy.json"));
    }

    #[test]
    fn file_tidy_store_defaults_plugin_disabled_when_missing() {
        let dir = tempfile::tempdir().unwrap();
        let store = FileTidySettingsStore::new(
            Some(dir.path().join("agent").join("tidy.json")),
            Some(dir.path().join("repo").join(".pi").join("tidy.json")),
            true,
        );
        let plugin = crate::TidyPlugin::from_store(std::sync::Arc::new(store)).unwrap();
        assert!(!plugin.config().enabled);
    }

    #[test]
    fn file_tidy_store_treats_whitespace_as_empty_and_rejects_non_object_json() {
        let dir = tempfile::tempdir().unwrap();
        let agent_file = dir.path().join("agent").join("tidy.json");
        std::fs::create_dir_all(agent_file.parent().unwrap()).unwrap();

        std::fs::write(&agent_file, "   \n\t ").unwrap();
        let empty_store = FileTidySettingsStore::new(Some(agent_file.clone()), None, false);
        assert_eq!(empty_store.get_effective().unwrap(), None);

        for invalid in ["null", "[]", "42", "\"rail\""] {
            std::fs::write(&agent_file, invalid).unwrap();
            let err = empty_store.get_effective().unwrap_err();
            assert!(
                err.contains("tidy.json") && err.contains("object"),
                "expected path-attributed object error for {invalid}, got: {err}"
            );
        }
    }
}
