//! Plugin-owned construction and `memory.json` profile selection for Hermes.

use std::collections::BTreeMap;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex};

use pi_contract::{PrepareContext, PrepareError};
use serde::Deserialize;
use serde_json::Value;

use crate::hermes::HermesMemoryPlugin;
use crate::hermes::config::HermesMemoryConfig;
use crate::hermes::core_memory::CoreMemoryStore;
use crate::hermes::env;
use crate::hermes::providers::{ExternalMemoryProvider, MemoryCoordinator};
use crate::hermes::review::{ReviewScheduler, execution::HermesRuns};

const PROVIDER_ID: &str = "hermes";
const WIKI_PROVIDER_ID: &str = "wiki";
const MAX_CONFIG_BYTES: usize = 256 * 1024;

/// User configuration overrides. Hermes reads its own profile when an override is absent.
#[derive(Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct HermesMemoryOptions {
    /// Legacy option retained for JSON compatibility (session search is now provided
    /// orthogonally by `pi-plugin-session-search` over `pi-session-sqlite`).
    pub session_roots: Option<Vec<PathBuf>>,
    /// Optional programmatically injected external memory provider (takes precedence
    /// over JSON `externalProvider` HTTP configuration).
    #[serde(skip)]
    pub external_provider: Option<Arc<dyn ExternalMemoryProvider>>,
}

impl fmt::Debug for HermesMemoryOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HermesMemoryOptions")
            .field("session_roots", &self.session_roots)
            .field(
                "external_provider",
                &self
                    .external_provider
                    .as_ref()
                    .map(|provider| provider.id()),
            )
            .finish()
    }
}

pub(super) fn prepare(
    context: &PrepareContext,
    options: HermesMemoryOptions,
) -> Result<Option<HermesMemoryPlugin>, PrepareError> {
    let agent_dir = env::agent_dir(context.env()).ok_or_else(|| {
        PrepareError::initialization(
            "Hermes memory requires a Coding host agent_dir in PrepareContext environment",
        )
    })?;
    let _cwd = env::require_cwd(context.env())
        .map_err(|error| PrepareError::initialization(error.to_string()))?;
    let document = read_document(&agent_dir)?;
    if !document.enabled || document.provider == WIKI_PROVIDER_ID {
        return Ok(None);
    }
    if document.provider != PROVIDER_ID {
        return Err(PrepareError::InvalidOptions(format!(
            "memory.json selects unknown provider {}; registered providers: {PROVIDER_ID}, {WIKI_PROVIDER_ID}",
            document.provider
        )));
    }
    if let Some(raw_hermes) = document.providers.get(PROVIDER_ID) {
        let Some(obj) = raw_hermes.as_object() else {
            return Err(PrepareError::InvalidOptions(
                "memory.json providers.hermes must be a JSON object".into(),
            ));
        };
        if let Some(roots) = obj.get("sessionRoots").and_then(Value::as_array)
            && roots
                .iter()
                .any(|v| v.as_str().map(str::trim).unwrap_or("").is_empty())
        {
            return Err(PrepareError::InvalidOptions(
                "memory.json providers.hermes.sessionRoots entries must be non-empty paths".into(),
            ));
        }
    }
    let provider_document =
        HermesMemoryConfig::load_document(&agent_dir, document.providers.get(PROVIDER_ID));
    let config = HermesMemoryConfig::from_document(&agent_dir, provider_document.as_ref());
    let coordinator = MemoryCoordinator::from_options_and_config(
        options.external_provider,
        config.external_provider.as_ref(),
    )
    .map_err(|error| {
        PrepareError::initialization(format!(
            "memory provider {PROVIDER_ID} failed to initialize external provider: {error}"
        ))
    })?;
    let core_memory = CoreMemoryStore::load(&agent_dir, config.clone()).map_err(|error| {
        PrepareError::initialization(format!(
            "memory provider {PROVIDER_ID} failed to initialize: {error}"
        ))
    })?;
    Ok(Some(HermesMemoryPlugin {
        core_memory: Arc::new(core_memory),
        coordinator: Arc::new(coordinator),
        review: Arc::new(ReviewScheduler::default()),
        config,
        runs: Arc::new(HermesRuns::default()),
        foreground_runs: Mutex::new(Default::default()),
        external_sync: Mutex::new(None),
        config_warning_emitted: AtomicBool::new(false),
    }))
}

impl HermesMemoryPlugin {
    /// Reads only profile selection without opening stores or starting background work.
    pub fn configured_enabled(agent_dir: &Path) -> Result<bool, PrepareError> {
        let document = read_document(agent_dir)?;
        Ok(document.enabled && document.provider == PROVIDER_ID)
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct MemoryRecallDocument {
    max_records: Option<usize>,
    token_budget: Option<usize>,
    #[serde(rename = "timeoutMs")]
    _timeout_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
struct MemoryConfigDocument {
    version: u32,
    enabled: bool,
    provider: String,
    providers: BTreeMap<String, Value>,
    recall: MemoryRecallDocument,
}

impl Default for MemoryConfigDocument {
    fn default() -> Self {
        Self {
            version: 1,
            enabled: true,
            provider: WIKI_PROVIDER_ID.to_string(),
            providers: BTreeMap::new(),
            recall: MemoryRecallDocument::default(),
        }
    }
}

fn read_document(agent_dir: &Path) -> Result<MemoryConfigDocument, PrepareError> {
    let path = agent_dir.join("memory.json");
    let raw = match std::fs::read_to_string(&path) {
        Ok(raw) => raw,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(MemoryConfigDocument::default());
        }
        Err(error) => {
            return Err(PrepareError::InvalidOptions(format!(
                "failed to read memory.json at {}: {error}",
                path.display()
            )));
        }
    };
    let invalid = |message: String| {
        PrepareError::InvalidOptions(format!(
            "invalid memory.json at {}: {message}",
            path.display()
        ))
    };
    if raw.len() > MAX_CONFIG_BYTES {
        return Err(invalid(format!(
            "configuration exceeds {MAX_CONFIG_BYTES} bytes"
        )));
    }
    let document: MemoryConfigDocument = serde_json::from_str(&raw).map_err(|error| {
        PrepareError::InvalidOptions(format!(
            "failed to parse memory.json at {}: {error}",
            path.display()
        ))
    })?;
    if document.version != 1 {
        return Err(invalid(format!(
            "unsupported version {}; expected 1",
            document.version
        )));
    }
    if document.provider.trim().is_empty() {
        return Err(invalid("provider must not be empty".to_string()));
    }
    if document.recall.max_records == Some(0) {
        return Err(invalid("recall.maxRecords must be positive".to_string()));
    }
    if document.recall.token_budget == Some(0) {
        return Err(invalid("recall.tokenBudget must be positive".to_string()));
    }
    Ok(document)
}
