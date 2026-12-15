//! Layered, domain-neutral JSON settings store shared across TUI plugins.
//!
//! Supports arbitrary host-provided scopes (such as `global`, `project`, `workspace`) with
//! deterministic precedence merging (`lowest < highest`), sparse JSON Merge Patch updates,
//! project-trust gating, and atomic temp-file writes for standalone file-backed stores.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, Ordering};

use pi_core::Environment;
use serde_json::{Map, Value};

const PROJECT_TRUST_REQUIRED_MESSAGE: &str =
    "project settings require project trust; run `/trust` and `/reload` first";

static ATOMIC_WRITE_SEQ: AtomicU64 = AtomicU64::new(0);

/// Metadata describing one settings scope exposed by a [`ScopedSettingsStore`].
///
/// Scopes are ordered from lowest precedence (index 0) to highest precedence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsScopeInfo {
    /// Stable, case-insensitive scope identifier (for example `"global"` or `"project"`).
    pub id: String,
    /// Human-readable display label.
    pub label: String,
    /// Optional human-readable storage location shown in overlay footers and notices.
    pub location: Option<String>,
    /// Whether this scope currently accepts writes.
    pub writable: bool,
    /// Human-readable explanation when `writable` is `false`.
    pub unavailable_reason: Option<String>,
    /// Whether this scope is the host's default write scope when no higher-precedence
    /// writable scope already defines plugin settings.
    pub is_default: bool,
}

impl SettingsScopeInfo {
    pub fn writable(id: impl Into<String>, label: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            location: None,
            writable: true,
            unavailable_reason: None,
            is_default: false,
        }
    }

    pub fn read_only(
        id: impl Into<String>,
        label: impl Into<String>,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            id: id.into(),
            label: label.into(),
            location: None,
            writable: false,
            unavailable_reason: Some(reason.into()),
            is_default: false,
        }
    }

    pub fn with_location(mut self, location: impl Into<String>) -> Self {
        self.location = Some(location.into());
        self
    }

    pub fn with_default(mut self, is_default: bool) -> Self {
        self.is_default = is_default;
        self
    }
}

/// Deep-merges two JSON settings values (`base < overlay`).
pub fn merge_json_values(base: Option<&Value>, overlay: Option<&Value>) -> Option<Value> {
    match (base, overlay) {
        (None, None) => None,
        (Some(value), None) => Some(value.clone()),
        (None, Some(value)) => Some(value.clone()),
        (Some(Value::Object(base_obj)), Some(Value::Object(overlay_obj))) => {
            let mut merged = base_obj.clone();
            for (key, value) in overlay_obj {
                let next = match (merged.get(key), value) {
                    (Some(Value::Object(_)), Value::Object(_)) => {
                        merge_json_values(merged.get(key), Some(value))
                            .unwrap_or_else(|| value.clone())
                    }
                    _ => value.clone(),
                };
                merged.insert(key.clone(), next);
            }
            Some(Value::Object(merged))
        }
        (Some(_), Some(value)) => Some(value.clone()),
    }
}

/// Applies one sparse JSON patch onto an optional base object.
///
/// - Passing `Value::Null` clears the entire object (`Ok(None)`).
/// - Object keys set to `Value::Null` are removed; nested objects merge recursively.
/// - Non-object base values return an error naming `label`.
pub fn apply_json_patch(
    base: Option<&Value>,
    patch: Value,
    label: &str,
) -> Result<Option<Value>, String> {
    match patch {
        Value::Null => Ok(None),
        Value::Object(incoming) => {
            let mut existing = match base {
                None => Map::new(),
                Some(Value::Object(obj)) => obj.clone(),
                Some(_) => {
                    return Err(format!("{label} settings value is not a JSON object"));
                }
            };
            for (key, value) in incoming {
                if value.is_null() {
                    existing.remove(&key);
                } else if let (Some(Value::Object(_)), Value::Object(_)) =
                    (existing.get(&key), &value)
                {
                    match apply_json_patch(existing.get(&key), value, label)? {
                        Some(merged) => {
                            existing.insert(key, merged);
                        }
                        None => {
                            existing.remove(&key);
                        }
                    }
                } else {
                    existing.insert(key, value);
                }
            }
            Ok(Some(Value::Object(existing)))
        }
        other => Ok(Some(other)),
    }
}

/// Optional persistence adapter injected into TUI plugins by hosts that persist settings across
/// generations.
pub trait ScopedSettingsStore: Send + Sync {
    /// Returns the effective merged JSON value across all active scopes.
    fn get_effective(&self) -> Result<Option<Value>, String>;

    /// Atomically patches the host's default writable scope.
    fn patch_default(&self, patch: Value) -> Result<(), String>;

    /// Lists layered scopes ordered from lowest precedence to highest precedence.
    fn scopes(&self) -> Vec<SettingsScopeInfo> {
        vec![SettingsScopeInfo::writable("default", "default").with_default(true)]
    }

    /// Reads the raw JSON value stored directly in one named scope without merging lower scopes.
    fn get_in_scope(&self, scope: &str) -> Result<Option<Value>, String> {
        let scopes = self.scopes();
        if scopes.len() == 1 && scopes[0].id.eq_ignore_ascii_case(scope) {
            self.get_effective()
        } else {
            Err(format!("unknown settings scope `{scope}`"))
        }
    }

    /// Atomically patches the named scope.
    fn patch_in_scope(&self, scope: &str, patch: Value) -> Result<(), String> {
        let scopes = self.scopes();
        if scopes.len() == 1 && scopes[0].id.eq_ignore_ascii_case(scope) {
            self.patch_default(patch)
        } else {
            Err(format!("unknown settings scope `{scope}`"))
        }
    }
}

/// Thread-safe in-memory [`ScopedSettingsStore`] for programmable embedders and tests.
#[derive(Debug)]
pub struct InMemoryScopedJsonStore {
    label: String,
    scopes: Vec<SettingsScopeInfo>,
    scoped_values: RwLock<BTreeMap<String, Value>>,
}

impl Default for InMemoryScopedJsonStore {
    fn default() -> Self {
        Self::new("plugin")
    }
}

impl InMemoryScopedJsonStore {
    pub fn new(label: impl Into<String>) -> Self {
        Self {
            label: label.into(),
            scopes: vec![SettingsScopeInfo::writable("default", "default").with_default(true)],
            scoped_values: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn with_scopes(mut self, scopes: Vec<SettingsScopeInfo>) -> Self {
        if !scopes.is_empty() {
            self.scopes = scopes;
        }
        self
    }

    fn default_scope_id(&self) -> String {
        self.scopes
            .iter()
            .find(|scope| scope.is_default)
            .or_else(|| self.scopes.first())
            .map(|scope| scope.id.clone())
            .unwrap_or_else(|| "default".to_string())
    }

    fn find_scope(&self, scope: &str) -> Option<&SettingsScopeInfo> {
        self.scopes
            .iter()
            .find(|candidate| candidate.id.eq_ignore_ascii_case(scope))
    }

    pub fn with_value(self, value: Value) -> Self {
        let default_scope = self.default_scope_id();
        self.with_scoped_value(default_scope, value)
    }

    pub fn with_scoped_value(self, scope: impl Into<String>, value: Value) -> Self {
        let scope_id = scope.into();
        let canonical = self
            .find_scope(&scope_id)
            .map(|info| info.id.clone())
            .unwrap_or(scope_id);
        if let Ok(mut guard) = self.scoped_values.write() {
            guard.insert(canonical, value);
        }
        self
    }
}

impl ScopedSettingsStore for InMemoryScopedJsonStore {
    fn get_effective(&self) -> Result<Option<Value>, String> {
        let guard = self
            .scoped_values
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut merged: Option<Value> = None;
        for scope in &self.scopes {
            if let Some(value) = guard.get(&scope.id) {
                merged = merge_json_values(merged.as_ref(), Some(value));
            }
        }
        Ok(merged)
    }

    fn patch_default(&self, patch: Value) -> Result<(), String> {
        let default_scope = self.default_scope_id();
        self.patch_in_scope(&default_scope, patch)
    }

    fn scopes(&self) -> Vec<SettingsScopeInfo> {
        self.scopes.clone()
    }

    fn get_in_scope(&self, scope: &str) -> Result<Option<Value>, String> {
        let Some(info) = self.find_scope(scope) else {
            return Err(format!("unknown settings scope `{scope}`"));
        };
        let guard = self
            .scoped_values
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(guard.get(&info.id).cloned())
    }

    fn patch_in_scope(&self, scope: &str, patch: Value) -> Result<(), String> {
        let Some(info) = self.find_scope(scope) else {
            return Err(format!("unknown settings scope `{scope}`"));
        };
        if !info.writable {
            return Err(info
                .unavailable_reason
                .clone()
                .unwrap_or_else(|| format!("settings scope `{}` is read-only", info.label)));
        }
        let mut guard = self
            .scoped_values
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let next = apply_json_patch(guard.get(&info.id), patch, &self.label)?;
        match next {
            None => {
                guard.remove(&info.id);
            }
            Some(value) => {
                guard.insert(info.id.clone(), value);
            }
        }
        Ok(())
    }
}

/// Standalone file-backed [`ScopedSettingsStore`] for built-in and native `cdylib` TUI plugins.
///
/// Persists global settings to `<agent_dir>/<file_name>` and trusted project overrides to
/// `<cwd>/.pi/<file_name>` using atomic temporary-file renames.
#[derive(Debug, Clone)]
pub struct FileScopedJsonStore {
    label: String,
    file_name: String,
    global_path: Option<PathBuf>,
    project_path: Option<PathBuf>,
    project_trusted: bool,
}

impl FileScopedJsonStore {
    pub fn new(
        label: impl Into<String>,
        file_name: impl Into<String>,
        global_path: Option<PathBuf>,
        project_path: Option<PathBuf>,
        project_trusted: bool,
    ) -> Self {
        Self {
            label: label.into(),
            file_name: file_name.into(),
            global_path,
            project_path,
            project_trusted,
        }
    }

    pub fn from_env(
        env: &Environment,
        label: impl Into<String>,
        file_name: impl Into<String>,
    ) -> Option<Self> {
        let file_name = file_name.into();
        let agent_dir: Option<PathBuf> = env.metadata("pi-rs.agent-dir").ok().flatten();
        let cwd: Option<PathBuf> = env
            .metadata::<Value>("pi-rs.workspace")
            .ok()
            .flatten()
            .and_then(|value| {
                value
                    .get("executionDir")
                    .and_then(Value::as_str)
                    .map(PathBuf::from)
            });
        let project_trusted: bool = env
            .metadata("pi-rs.project-trusted")
            .ok()
            .flatten()
            .unwrap_or(false);
        if agent_dir.is_none() && cwd.is_none() {
            return None;
        }
        let global_path = agent_dir.map(|dir| dir.join(&file_name));
        let project_path = cwd.map(|dir| dir.join(".pi").join(&file_name));
        Some(Self {
            label: label.into(),
            file_name,
            global_path,
            project_path,
            project_trusted,
        })
    }

    fn read_json(path: &Path) -> Result<Option<Value>, String> {
        match std::fs::read_to_string(path) {
            Ok(raw) => {
                if raw.trim().is_empty() {
                    return Ok(None);
                }
                let value = serde_json::from_str::<Value>(&raw)
                    .map_err(|error| format!("failed to parse {}: {error}", path.display()))?;
                if !value.is_object() {
                    return Err(format!(
                        "failed to parse {}: top-level JSON value must be an object",
                        path.display()
                    ));
                }
                Ok(Some(value))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(format!("failed to read {}: {error}", path.display())),
        }
    }

    fn write_json(path: &Path, value: Option<Value>) -> Result<(), String> {
        match value {
            None => match std::fs::remove_file(path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(format!("failed to remove {}: {error}", path.display())),
            },
            Some(value) => {
                let parent = path.parent().unwrap_or_else(|| Path::new("."));
                std::fs::create_dir_all(parent)
                    .map_err(|error| format!("failed to create {}: {error}", parent.display()))?;
                let encoded = serde_json::to_string_pretty(&value)
                    .map_err(|error| format!("failed to encode {}: {error}", path.display()))?;
                let seq = ATOMIC_WRITE_SEQ.fetch_add(1, Ordering::Relaxed);
                let file_stem = path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or("settings.json");
                let tmp_path =
                    parent.join(format!(".{file_stem}.{}.{seq}.tmp", std::process::id()));
                if let Err(error) = std::fs::write(&tmp_path, format!("{encoded}\n")) {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(format!("failed to write {}: {error}", path.display()));
                }
                if let Err(error) = std::fs::rename(&tmp_path, path) {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(format!("failed to write {}: {error}", path.display()));
                }
                Ok(())
            }
        }
    }

    fn display_project_path(&self, path: &Path) -> String {
        if path.ends_with(Path::new(".pi").join(&self.file_name)) {
            return format!(".pi/{}", self.file_name);
        }
        path.display().to_string()
    }
}

impl ScopedSettingsStore for FileScopedJsonStore {
    fn get_effective(&self) -> Result<Option<Value>, String> {
        let global = match &self.global_path {
            Some(path) => Self::read_json(path)?,
            None => None,
        };
        let project = match (&self.project_path, self.project_trusted) {
            (Some(path), true) => Self::read_json(path)?,
            _ => None,
        };
        Ok(merge_json_values(global.as_ref(), project.as_ref()))
    }

    fn patch_default(&self, patch: Value) -> Result<(), String> {
        self.patch_in_scope("global", patch)
    }

    fn scopes(&self) -> Vec<SettingsScopeInfo> {
        let mut scopes = Vec::new();
        if let Some(path) = &self.global_path {
            scopes.push(
                SettingsScopeInfo::writable("global", "global")
                    .with_location(display_global_path(path))
                    .with_default(true),
            );
        }
        if let Some(path) = &self.project_path {
            let scope = if self.project_trusted {
                SettingsScopeInfo::writable("project", "project")
            } else {
                SettingsScopeInfo::read_only("project", "project", PROJECT_TRUST_REQUIRED_MESSAGE)
            };
            scopes.push(scope.with_location(self.display_project_path(path)));
        }
        scopes
    }

    fn get_in_scope(&self, scope: &str) -> Result<Option<Value>, String> {
        match scope.trim().to_ascii_lowercase().as_str() {
            "global" => match &self.global_path {
                Some(path) => Self::read_json(path),
                None => Err(format!(
                    "global {} settings path is unavailable",
                    self.label
                )),
            },
            "project" => match (&self.project_path, self.project_trusted) {
                (Some(path), true) => Self::read_json(path),
                (Some(_), false) => Ok(None),
                (None, _) => Err(format!(
                    "project {} settings path is unavailable",
                    self.label
                )),
            },
            _ => Err(format!("unknown settings scope `{scope}`")),
        }
    }

    fn patch_in_scope(&self, scope: &str, patch: Value) -> Result<(), String> {
        let path = match scope.trim().to_ascii_lowercase().as_str() {
            "global" => self
                .global_path
                .as_deref()
                .ok_or_else(|| format!("global {} settings path is unavailable", self.label))?,
            "project" => {
                if !self.project_trusted {
                    return Err(PROJECT_TRUST_REQUIRED_MESSAGE.to_string());
                }
                self.project_path
                    .as_deref()
                    .ok_or_else(|| format!("project {} settings path is unavailable", self.label))?
            }
            _ => return Err(format!("unknown settings scope `{scope}`")),
        };
        let existing = Self::read_json(path)?;
        let next = apply_json_patch(existing.as_ref(), patch, &self.label)?;
        Self::write_json(path, next)
    }
}

fn display_global_path(path: &Path) -> String {
    let home = std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from);
    if let Some(home) = home
        && let Ok(rel) = path.strip_prefix(&home)
    {
        return format!("~/{}", rel.display());
    }
    path.display().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn in_memory_store_patches_merges_deeply_and_enforces_read_only_scopes() {
        let store = InMemoryScopedJsonStore::new("demo")
            .with_scopes(vec![
                SettingsScopeInfo::writable("global", "global")
                    .with_location("~/.pi/agent/demo.json")
                    .with_default(true),
                SettingsScopeInfo::writable("project", "project").with_location(".pi/demo.json"),
                SettingsScopeInfo::read_only(
                    "workspace",
                    "workspace",
                    "workspace settings are read-only",
                ),
            ])
            .with_scoped_value(
                "global",
                json!({"enabled": true, "icons": {"mode": "unicode", "color": "dim"}}),
            )
            .with_scoped_value("project", json!({"icons": {"mode": "ascii"}}));

        assert_eq!(
            store.get_effective().unwrap(),
            Some(json!({"enabled": true, "icons": {"mode": "ascii", "color": "dim"}}))
        );
        store
            .patch_in_scope("project", json!({"icons": {"mode": null}, "extra": 1}))
            .unwrap();
        assert_eq!(
            store.get_in_scope("project").unwrap(),
            Some(json!({"icons": {}, "extra": 1}))
        );
        let err = store
            .patch_in_scope("workspace", json!({"enabled": false}))
            .unwrap_err();
        assert!(err.contains("read-only"), "{err}");
    }

    #[test]
    fn file_store_skips_untrusted_project_and_writes_atomically() {
        let dir = tempfile::tempdir().unwrap();
        let agent_file = dir.path().join("agent").join("demo.json");
        let project_file = dir.path().join("repo").join(".pi").join("demo.json");
        std::fs::create_dir_all(project_file.parent().unwrap()).unwrap();
        std::fs::write(&project_file, "{malformed").unwrap();

        let untrusted = FileScopedJsonStore::new(
            "demo",
            "demo.json",
            Some(agent_file.clone()),
            Some(project_file.clone()),
            false,
        );
        untrusted
            .patch_default(json!({"enabled": true, "style": "rail"}))
            .unwrap();
        assert_eq!(
            untrusted.get_effective().unwrap(),
            Some(json!({"enabled": true, "style": "rail"}))
        );
        assert!(
            untrusted
                .patch_in_scope("project", json!({"style": "frame"}))
                .unwrap_err()
                .contains("project trust")
        );

        std::fs::write(&project_file, "  \n\t ").unwrap();
        let trusted = FileScopedJsonStore::new(
            "demo",
            "demo.json",
            Some(agent_file),
            Some(project_file.clone()),
            true,
        );
        assert_eq!(trusted.get_in_scope("project").unwrap(), None);
        trusted
            .patch_in_scope("project", json!({"style": "frame"}))
            .unwrap();
        assert_eq!(
            trusted.get_effective().unwrap(),
            Some(json!({"enabled": true, "style": "frame"}))
        );
        assert_eq!(
            trusted.scopes()[1].location.as_deref(),
            Some(".pi/demo.json")
        );
    }
}
