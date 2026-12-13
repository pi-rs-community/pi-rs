use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::WikiMemoryError;
use crate::fs_guard::{
    expand_tilde, read_config_file_nofollow, resolve_safe_store_dir, user_home_dir,
};

pub const WIKI_MEMORY_PROVIDER_ID: &str = "wiki";
pub const HERMES_MEMORY_PROVIDER_ID: &str = "hermes";

pub const MAX_MEMORY_CONFIG_BYTES: usize = 256 * 1024;
pub const DEFAULT_MAX_INDEX_BYTES: usize = 4_096;
pub const MIN_INDEX_BYTES: usize = 512;
pub const MAX_INDEX_BYTES: usize = 32_768;
pub const DEFAULT_MAX_INBOX_NOTES_PROMPT_BYTES: usize = 2_048;
pub const MIN_INBOX_NOTES_PROMPT_BYTES: usize = 256;
pub const MAX_INBOX_NOTES_PROMPT_BYTES: usize = 16_384;
pub const DEFAULT_DREAMING_INTERVAL_MS: i64 = 86_400_000;
pub const DEFAULT_DREAMING_MIN_IDLE_MS: i64 = 300_000;
pub const DEFAULT_MIN_SESSIONS: usize = 3;
pub const DEFAULT_MAX_PARALLEL_ANALYZERS: usize = 3;
pub const MIN_PARALLEL_ANALYZERS: usize = 1;
pub const MAX_PARALLEL_ANALYZERS: usize = 8;
pub const DEFAULT_MAX_BYTES_PER_SESSION_CHUNK: usize = 65_536;
pub const MIN_BYTES_PER_SESSION_CHUNK: usize = 4_096;
pub const MAX_BYTES_PER_SESSION_CHUNK: usize = 524_288;
pub const DEFAULT_MAX_SNAPSHOTS: usize = 10;
pub const MIN_SNAPSHOTS: usize = 2;

const MS_PER_HOUR: i64 = 3_600_000;
const MS_PER_MINUTE: i64 = 60_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PublishMode {
    #[default]
    Auto,
    Review,
}

impl PublishMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Review => "review",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SessionSourceKind {
    Daemon,
    Interactive,
}

impl SessionSourceKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Daemon => "daemon",
            Self::Interactive => "interactive",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WikiDreamingConfig {
    pub enabled: bool,
    pub session_sources: Vec<SessionSourceKind>,
    pub extra_session_roots: Vec<PathBuf>,
    pub interval_ms: i64,
    pub min_idle_ms: i64,
    pub min_sessions: usize,
    pub max_parallel_analyzers: usize,
    pub max_bytes_per_session_chunk: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub analyzer_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organizer_model: Option<String>,
    pub publish_mode: PublishMode,
    pub max_snapshots: usize,
}

impl Default for WikiDreamingConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            session_sources: vec![SessionSourceKind::Daemon, SessionSourceKind::Interactive],
            extra_session_roots: Vec::new(),
            interval_ms: DEFAULT_DREAMING_INTERVAL_MS,
            min_idle_ms: DEFAULT_DREAMING_MIN_IDLE_MS,
            min_sessions: DEFAULT_MIN_SESSIONS,
            max_parallel_analyzers: DEFAULT_MAX_PARALLEL_ANALYZERS,
            max_bytes_per_session_chunk: DEFAULT_MAX_BYTES_PER_SESSION_CHUNK,
            analyzer_model: None,
            organizer_model: None,
            publish_mode: PublishMode::Auto,
            max_snapshots: DEFAULT_MAX_SNAPSHOTS,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WikiMemoryConfig {
    pub store_dir: PathBuf,
    pub max_index_bytes: usize,
    pub max_inbox_notes_prompt_bytes: usize,
    pub allow_online_inbox_notes: bool,
    pub dreaming: WikiDreamingConfig,
}

impl WikiMemoryConfig {
    pub fn default_for_agent_dir(agent_dir: &Path) -> Result<Self, WikiMemoryError> {
        Ok(Self {
            store_dir: resolve_safe_store_dir(agent_dir, None)?,
            max_index_bytes: DEFAULT_MAX_INDEX_BYTES,
            max_inbox_notes_prompt_bytes: DEFAULT_MAX_INBOX_NOTES_PROMPT_BYTES,
            allow_online_inbox_notes: true,
            dreaming: WikiDreamingConfig::default(),
        })
    }
}

/// Explicitly present legacy `channels.json` `daemon.dreaming` overrides (preserving sub-hour ms precision).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyDreamingFallback {
    pub enabled: Option<bool>,
    pub interval_ms: Option<i64>,
    pub min_idle_ms: Option<i64>,
}

/// Result of reading `<agent_dir>/memory.json` for interactive terminal (`domains/coding`) startup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemoryProfileSelection {
    pub terminal_enabled: bool,
    pub provider: String,
    pub has_explicit_wiki_block: bool,
    pub wiki: Option<WikiMemoryConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct RawRecallDocument {
    max_records: Option<usize>,
    token_budget: Option<usize>,
    #[serde(rename = "timeoutMs")]
    _timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct RawMemoryConfigDocument {
    version: u32,
    enabled: bool,
    provider: String,
    providers: BTreeMap<String, Value>,
    recall: RawRecallDocument,
}

impl Default for RawMemoryConfigDocument {
    fn default() -> Self {
        Self {
            version: 1,
            enabled: true,
            provider: WIKI_MEMORY_PROVIDER_ID.to_owned(),
            providers: BTreeMap::new(),
            recall: RawRecallDocument::default(),
        }
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct RawWikiDreamingConfig {
    enabled: Option<bool>,
    session_sources: Option<Vec<SessionSourceKind>>,
    extra_session_roots: Option<Vec<PathBuf>>,
    interval_hours: Option<i64>,
    interval_ms: Option<i64>,
    min_idle_minutes: Option<i64>,
    min_idle_ms: Option<i64>,
    min_sessions: Option<usize>,
    max_parallel_analyzers: Option<usize>,
    max_bytes_per_session_chunk: Option<usize>,
    analyzer_model: Option<String>,
    organizer_model: Option<String>,
    publish_mode: Option<PublishMode>,
    max_snapshots: Option<usize>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct RawWikiProviderConfig {
    store_dir: Option<PathBuf>,
    max_index_bytes: Option<usize>,
    max_inbox_notes_prompt_bytes: Option<usize>,
    allow_online_inbox_notes: Option<bool>,
    dreaming: Option<RawWikiDreamingConfig>,
}

fn read_memory_document(agent_dir: &Path) -> Result<RawMemoryConfigDocument, WikiMemoryError> {
    let path = agent_dir.join("memory.json");
    let Some(bytes) = read_config_file_nofollow(&path, MAX_MEMORY_CONFIG_BYTES, "memory.json")?
    else {
        return Ok(RawMemoryConfigDocument::default());
    };
    let raw = String::from_utf8(bytes).map_err(|err| {
        WikiMemoryError::InvalidConfig(format!(
            "memory.json at {} is not valid UTF-8: {err}",
            path.display()
        ))
    })?;
    let doc: RawMemoryConfigDocument = serde_json::from_str(&raw).map_err(|err| {
        WikiMemoryError::InvalidConfig(format!(
            "failed to parse memory.json at {}: {err}",
            path.display()
        ))
    })?;
    if doc.version != 1 {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "invalid memory.json at {}: unsupported version {}; expected 1",
            path.display(),
            doc.version
        )));
    }
    if doc.provider.trim().is_empty() {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "invalid memory.json at {}: provider must not be empty",
            path.display()
        )));
    }
    if doc.recall.max_records == Some(0) {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "invalid memory.json at {}: recall.maxRecords must be positive",
            path.display()
        )));
    }
    if doc.recall.token_budget == Some(0) {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "invalid memory.json at {}: recall.tokenBudget must be positive",
            path.display()
        )));
    }
    Ok(doc)
}

fn resolve_wiki_provider_config(
    agent_dir: &Path,
    raw_value: Option<&Value>,
    legacy_fallback: Option<&LegacyDreamingFallback>,
) -> Result<WikiMemoryConfig, WikiMemoryError> {
    let raw: RawWikiProviderConfig = match raw_value {
        Some(value) if !value.is_null() => {
            serde_json::from_value(value.clone()).map_err(|err| {
                WikiMemoryError::InvalidConfig(format!(
                    "invalid providers.wiki configuration: {err}"
                ))
            })?
        }
        _ => RawWikiProviderConfig::default(),
    };

    let store_dir = resolve_safe_store_dir(agent_dir, raw.store_dir.as_deref())?;
    let max_index_bytes = raw.max_index_bytes.unwrap_or(DEFAULT_MAX_INDEX_BYTES);
    if !(MIN_INDEX_BYTES..=MAX_INDEX_BYTES).contains(&max_index_bytes) {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.maxIndexBytes ({max_index_bytes}) must be within {MIN_INDEX_BYTES}..={MAX_INDEX_BYTES}"
        )));
    }

    let max_inbox_notes_prompt_bytes = raw
        .max_inbox_notes_prompt_bytes
        .unwrap_or(DEFAULT_MAX_INBOX_NOTES_PROMPT_BYTES);
    if !(MIN_INBOX_NOTES_PROMPT_BYTES..=MAX_INBOX_NOTES_PROMPT_BYTES)
        .contains(&max_inbox_notes_prompt_bytes)
    {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.maxInboxNotesPromptBytes ({max_inbox_notes_prompt_bytes}) must be within {MIN_INBOX_NOTES_PROMPT_BYTES}..={MAX_INBOX_NOTES_PROMPT_BYTES}"
        )));
    }

    let allow_online_inbox_notes = raw.allow_online_inbox_notes.unwrap_or(true);
    let raw_dream = raw.dreaming.unwrap_or_default();

    let enabled = raw_dream
        .enabled
        .or_else(|| legacy_fallback.and_then(|fb| fb.enabled))
        .unwrap_or(true);

    let mut session_sources = Vec::new();
    for src in raw_dream
        .session_sources
        .unwrap_or_else(|| vec![SessionSourceKind::Daemon, SessionSourceKind::Interactive])
    {
        if !session_sources.contains(&src) {
            session_sources.push(src);
        }
    }
    if session_sources.is_empty() {
        return Err(WikiMemoryError::InvalidConfig(
            "providers.wiki.dreaming.sessionSources must not be empty".to_owned(),
        ));
    }

    let home = user_home_dir();
    let mut extra_session_roots = Vec::new();
    for root in raw_dream.extra_session_roots.unwrap_or_default() {
        if root.as_os_str().is_empty() {
            return Err(WikiMemoryError::InvalidConfig(
                "providers.wiki.dreaming.extraSessionRoots entries must not be empty".to_owned(),
            ));
        }
        let expanded = expand_tilde(&root, home.as_deref());
        let resolved = if expanded.is_absolute() {
            expanded
        } else {
            agent_dir.join(expanded)
        };
        if !extra_session_roots.contains(&resolved) {
            extra_session_roots.push(resolved);
        }
    }

    let interval_ms = if let Some(ms) = raw_dream.interval_ms {
        ms
    } else if let Some(hours) = raw_dream.interval_hours {
        hours.checked_mul(MS_PER_HOUR).ok_or_else(|| {
            WikiMemoryError::InvalidConfig(
                "providers.wiki.dreaming.intervalHours overflows i64 milliseconds".to_owned(),
            )
        })?
    } else if let Some(ms) = legacy_fallback.and_then(|fb| fb.interval_ms) {
        ms
    } else {
        DEFAULT_DREAMING_INTERVAL_MS
    };
    if interval_ms <= 0 {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.dreaming interval must be positive (got {interval_ms} ms)"
        )));
    }

    let min_idle_ms = if let Some(ms) = raw_dream.min_idle_ms {
        ms
    } else if let Some(mins) = raw_dream.min_idle_minutes {
        mins.checked_mul(MS_PER_MINUTE).ok_or_else(|| {
            WikiMemoryError::InvalidConfig(
                "providers.wiki.dreaming.minIdleMinutes overflows i64 milliseconds".to_owned(),
            )
        })?
    } else if let Some(ms) = legacy_fallback.and_then(|fb| fb.min_idle_ms) {
        ms
    } else {
        DEFAULT_DREAMING_MIN_IDLE_MS
    };
    if min_idle_ms < 0 {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.dreaming minIdle must be non-negative (got {min_idle_ms} ms)"
        )));
    }

    let min_sessions = raw_dream.min_sessions.unwrap_or(DEFAULT_MIN_SESSIONS);
    if min_sessions < 1 {
        return Err(WikiMemoryError::InvalidConfig(
            "providers.wiki.dreaming.minSessions must be >= 1".to_owned(),
        ));
    }

    let max_parallel_analyzers = raw_dream
        .max_parallel_analyzers
        .unwrap_or(DEFAULT_MAX_PARALLEL_ANALYZERS);
    if !(MIN_PARALLEL_ANALYZERS..=MAX_PARALLEL_ANALYZERS).contains(&max_parallel_analyzers) {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.dreaming.maxParallelAnalyzers ({max_parallel_analyzers}) must be within {MIN_PARALLEL_ANALYZERS}..={MAX_PARALLEL_ANALYZERS}"
        )));
    }

    let max_bytes_per_session_chunk = raw_dream
        .max_bytes_per_session_chunk
        .unwrap_or(DEFAULT_MAX_BYTES_PER_SESSION_CHUNK);
    if !(MIN_BYTES_PER_SESSION_CHUNK..=MAX_BYTES_PER_SESSION_CHUNK)
        .contains(&max_bytes_per_session_chunk)
    {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.dreaming.maxBytesPerSessionChunk ({max_bytes_per_session_chunk}) must be within {MIN_BYTES_PER_SESSION_CHUNK}..={MAX_BYTES_PER_SESSION_CHUNK}"
        )));
    }

    let max_snapshots = raw_dream.max_snapshots.unwrap_or(DEFAULT_MAX_SNAPSHOTS);
    if max_snapshots < MIN_SNAPSHOTS {
        return Err(WikiMemoryError::InvalidConfig(format!(
            "providers.wiki.dreaming.maxSnapshots ({max_snapshots}) must be >= {MIN_SNAPSHOTS}"
        )));
    }

    let clean_model =
        |opt: Option<String>| opt.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());

    Ok(WikiMemoryConfig {
        store_dir,
        max_index_bytes,
        max_inbox_notes_prompt_bytes,
        allow_online_inbox_notes,
        dreaming: WikiDreamingConfig {
            enabled,
            session_sources,
            extra_session_roots,
            interval_ms,
            min_idle_ms,
            min_sessions,
            max_parallel_analyzers,
            max_bytes_per_session_chunk,
            analyzer_model: clean_model(raw_dream.analyzer_model),
            organizer_model: clean_model(raw_dream.organizer_model),
            publish_mode: raw_dream.publish_mode.unwrap_or_default(),
            max_snapshots,
        },
    })
}

/// Returns `true` when `<agent_dir>/memory.json` explicitly defines `providers.wiki.dreaming`.
pub fn memory_json_has_explicit_wiki_dreaming(agent_dir: &Path) -> Result<bool, WikiMemoryError> {
    let doc = read_memory_document(agent_dir)?;
    Ok(doc
        .providers
        .get(WIKI_MEMORY_PROVIDER_ID)
        .and_then(Value::as_object)
        .and_then(|obj| obj.get("dreaming"))
        .is_some_and(|val| !val.is_null()))
}

/// Loads `<agent_dir>/memory.json` for interactive terminal (`domains/coding`) provider selection.
///
/// Validates `providers.wiki` fail-fast whenever `provider == "wiki"` OR `providers.wiki` is
/// explicitly present in `memory.json`.
pub fn load_memory_profile_for_terminal(
    agent_dir: &Path,
) -> Result<MemoryProfileSelection, WikiMemoryError> {
    let doc = read_memory_document(agent_dir)?;
    let explicit_wiki = doc
        .providers
        .get(WIKI_MEMORY_PROVIDER_ID)
        .filter(|value| !value.is_null());
    let has_explicit_wiki_block = explicit_wiki.is_some();
    let wiki = if doc.provider == WIKI_MEMORY_PROVIDER_ID || has_explicit_wiki_block {
        Some(resolve_wiki_provider_config(
            agent_dir,
            explicit_wiki,
            None,
        )?)
    } else {
        None
    };

    Ok(MemoryProfileSelection {
        terminal_enabled: doc.enabled,
        provider: doc.provider,
        has_explicit_wiki_block,
        wiki,
    })
}

/// Loads `WikiMemoryConfig` for Always-On `pi-daemon` and offline `pi memory` CLI.
///
/// Top-level `memory.json` `"enabled": false` only disables interactive terminal injection and
/// does NOT disable Daemon Wiki or Dreaming; Daemon Dreaming is governed by
/// `providers.wiki.dreaming.enabled` with optional explicit-presence fallback from `channels.json`.
pub fn load_wiki_config_for_daemon(
    agent_dir: &Path,
    legacy_fallback: Option<&LegacyDreamingFallback>,
) -> Result<WikiMemoryConfig, WikiMemoryError> {
    let doc = read_memory_document(agent_dir)?;
    let explicit_wiki = doc
        .providers
        .get(WIKI_MEMORY_PROVIDER_ID)
        .filter(|value| !value.is_null());
    resolve_wiki_provider_config(agent_dir, explicit_wiki, legacy_fallback)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_terminal_disabled_does_not_disable_daemon_wiki_and_preserves_legacy_ms_fallback() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("memory.json"),
            r#"{"version":1,"enabled":false}"#,
        )
        .unwrap();

        let term = load_memory_profile_for_terminal(dir.path()).unwrap();
        assert!(!term.terminal_enabled);
        assert_eq!(term.provider, "wiki");
        assert!(term.wiki.is_some());

        let fallback = LegacyDreamingFallback {
            enabled: Some(true),
            interval_ms: Some(120_000),
            min_idle_ms: Some(5_000),
        };
        let daemon_cfg = load_wiki_config_for_daemon(dir.path(), Some(&fallback)).unwrap();
        assert!(daemon_cfg.dreaming.enabled);
        assert_eq!(daemon_cfg.dreaming.interval_ms, 120_000);
        assert_eq!(daemon_cfg.dreaming.min_idle_ms, 5_000);
    }

    #[test]
    fn test_missing_or_partial_memory_json_defaults_terminal_provider_to_wiki() {
        let dir = tempfile::tempdir().unwrap();
        let missing = load_memory_profile_for_terminal(dir.path()).unwrap();
        assert!(missing.terminal_enabled);
        assert_eq!(missing.provider, "wiki");
        assert!(missing.wiki.is_some());

        std::fs::write(
            dir.path().join("memory.json"),
            r#"{"version":1,"providers":{"hermes":{"memoryCharLimit":99}}}"#,
        )
        .unwrap();
        let partial = load_memory_profile_for_terminal(dir.path()).unwrap();
        assert!(partial.terminal_enabled);
        assert_eq!(partial.provider, "wiki");
        assert!(partial.wiki.is_some());
    }

    #[test]
    fn test_config_rejects_out_of_range_values_and_validates_explicit_wiki_block_under_hermes() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("memory.json"),
            r#"{"version":1,"enabled":true,"provider":"hermes","providers":{"wiki":{"maxIndexBytes":128}}}"#,
        )
        .unwrap();
        assert!(load_memory_profile_for_terminal(dir.path()).is_err());

        std::fs::write(
            dir.path().join("memory.json"),
            r#"{"version":1,"enabled":true,"provider":"wiki","providers":{"wiki":{"dreaming":{"maxParallelAnalyzers":9,"maxSnapshots":1}}}}"#,
        )
        .unwrap();
        assert!(load_memory_profile_for_terminal(dir.path()).is_err());
    }

    #[test]
    fn test_hours_minutes_and_explicit_ms_precedence() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("memory.json"),
            r#"{
                "version": 1,
                "enabled": true,
                "provider": "wiki",
                "providers": {
                    "wiki": {
                        "dreaming": {
                            "intervalHours": 12,
                            "minIdleMinutes": 10,
                            "publishMode": "review",
                            "sessionSources": ["interactive"]
                        }
                    }
                }
            }"#,
        )
        .unwrap();
        let sel = load_memory_profile_for_terminal(dir.path()).unwrap();
        let wiki = sel.wiki.unwrap();
        assert_eq!(wiki.dreaming.interval_ms, 12 * 3_600_000);
        assert_eq!(wiki.dreaming.min_idle_ms, 10 * 60_000);
        assert_eq!(wiki.dreaming.publish_mode, PublishMode::Review);
        assert_eq!(
            wiki.dreaming.session_sources,
            vec![SessionSourceKind::Interactive]
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_memory_json_allows_0664_and_rejects_world_writable_and_symlinks() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.json");
        std::fs::write(&path, r#"{"version":1,"enabled":true,"provider":"wiki"}"#).unwrap();

        // Standard Linux `umask 0002` creates `0664` — must be accepted for `memory.json`.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o664)).unwrap();
        let sel = load_memory_profile_for_terminal(dir.path()).unwrap();
        assert_eq!(sel.provider, "wiki");

        // World-writable `0666` must still be rejected.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
        assert!(load_memory_profile_for_terminal(dir.path()).is_err());

        // Symlinked `memory.json` must still be rejected.
        let outside = dir.path().join("outside.json");
        std::fs::write(
            &outside,
            r#"{"version":1,"enabled":true,"provider":"wiki"}"#,
        )
        .unwrap();
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&outside, &path).unwrap();
        assert!(load_memory_profile_for_terminal(dir.path()).is_err());
    }
}
