//! Hermes configuration and prompt constants.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use pi_core::ThinkingLevel;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub(crate) const ENTRY_DELIMITER: &str = "\n§\n";
pub(crate) const MEMORY_FILE: &str = "MEMORY.md";
pub(crate) const USER_FILE: &str = "USER.md";
pub(crate) const STANDING_FILE: &str = "STANDING.md";
pub(crate) const SOUL_FILE: &str = "SOUL.md";
pub(crate) const DEFAULT_HERMES_MEMORY_SUBDIR: &str = "hermes";
pub(crate) const LEGACY_HERMES_MEMORY_DIR: &str = "pi-hermes-memory";
pub(crate) const DEFAULT_MEMORY_CHAR_LIMIT: usize = 2_200;
pub(crate) const DEFAULT_USER_CHAR_LIMIT: usize = 1_375;
pub(crate) const DEFAULT_NUDGE_INTERVAL: u64 = 10;
pub(crate) const DEFAULT_FLUSH_MIN_TURNS: u64 = 6;
pub(crate) const DEFAULT_CONSOLIDATION_TIMEOUT_MS: u64 = 180_000;
pub(crate) const DEFAULT_EXTERNAL_PREFETCH_TIMEOUT_MS: u64 = 8_000;
pub(crate) const DEFAULT_EXTERNAL_SYNC_TIMEOUT_MS: u64 = 10_000;
pub(crate) const STANDING_MAX_ENTRIES: usize = 20;
pub(crate) const STANDING_MAX_CHARS: usize = 2_000;

pub(crate) fn char_len(value: &str) -> usize {
    value.chars().count()
}

pub(crate) fn char_prefix(value: &str, maximum: usize) -> String {
    value.chars().take(maximum).collect()
}

pub(crate) const MEMORY_TOOL_DESCRIPTION: &str = "Save durable user preferences and environment facts across sessions. Use action add, replace, remove, or an atomic operations array. Target is memory (default) or user. replace/remove identify an entry by a short unique old_text substring. If capacity is exceeded, consolidate overlapping entries and retry in the same turn. Do not store task progress or secrets. Successful writes are durable but do not change this session's frozen memory prompt.";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum MemoryOverflowStrategy {
    #[default]
    Reject,
    FifoEvict,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum MemoryNotificationMode {
    Off,
    #[default]
    On,
    Verbose,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ExternalToolConfig {
    pub(crate) name: String,
    #[serde(default)]
    pub(crate) label: Option<String>,
    pub(crate) description: String,
    #[serde(default = "default_external_tool_parameters")]
    pub(crate) parameters: Value,
}

fn default_external_tool_parameters() -> Value {
    serde_json::json!({ "type": "object", "properties": {} })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExternalProviderConfig {
    pub(crate) id: String,
    pub(crate) base_url: String,
    pub(crate) api_key_env: Option<String>,
    pub(crate) prefetch_timeout_ms: u64,
    pub(crate) sync_timeout_ms: u64,
    pub(crate) allow_subagent_prefetch: bool,
    pub(crate) headers: BTreeMap<String, String>,
    pub(crate) tools: Vec<ExternalToolConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CompactionConfig {
    pub(crate) threshold_ratio: Option<u8>,
    pub(crate) protect_first: usize,
    pub(crate) protect_last: usize,
    pub(crate) tail_token_budget: Option<u64>,
    pub(crate) summary_max_tokens: Option<u64>,
    pub(crate) max_ineffective_attempts: u8,
    pub(crate) fail_open: bool,
}

impl Default for CompactionConfig {
    fn default() -> Self {
        Self {
            threshold_ratio: None,
            protect_first: 2,
            protect_last: 8,
            tail_token_budget: None,
            summary_max_tokens: None,
            max_ineffective_attempts: 2,
            fail_open: true,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct HermesMemoryConfig {
    pub(crate) memory_char_limit: usize,
    pub(crate) user_char_limit: usize,
    pub(crate) nudge_interval: u64,
    pub(crate) review_enabled: bool,
    pub(crate) review_extra_tools: Vec<String>,
    pub(crate) review_max_input_tokens: Option<u64>,
    pub(crate) memory_notifications: MemoryNotificationMode,
    pub(crate) flush_on_compact: bool,
    pub(crate) flush_on_shutdown: bool,
    pub(crate) flush_min_turns: u64,
    pub(crate) memory_dir: Option<PathBuf>,
    pub(crate) llm_model_override: Option<String>,
    pub(crate) llm_thinking_override: Option<ThinkingLevel>,
    pub(crate) memory_overflow_strategy: MemoryOverflowStrategy,
    pub(crate) consolidation_timeout_ms: u64,
    pub(crate) standing_instructions_enabled: bool,
    pub(crate) write_approval: bool,
    pub(crate) background_delete_gate: bool,
    pub(crate) soul_path: Option<PathBuf>,
    pub(crate) compaction: CompactionConfig,
    pub(crate) external_provider: Option<ExternalProviderConfig>,
}

impl Default for HermesMemoryConfig {
    fn default() -> Self {
        Self {
            memory_char_limit: DEFAULT_MEMORY_CHAR_LIMIT,
            user_char_limit: DEFAULT_USER_CHAR_LIMIT,
            nudge_interval: DEFAULT_NUDGE_INTERVAL,
            review_enabled: true,
            review_extra_tools: Vec::new(),
            review_max_input_tokens: Some(600_000),
            memory_notifications: MemoryNotificationMode::On,
            flush_on_compact: false,
            flush_on_shutdown: false,
            flush_min_turns: DEFAULT_FLUSH_MIN_TURNS,
            memory_dir: None,
            llm_model_override: None,
            llm_thinking_override: None,
            memory_overflow_strategy: MemoryOverflowStrategy::Reject,
            consolidation_timeout_ms: DEFAULT_CONSOLIDATION_TIMEOUT_MS,
            standing_instructions_enabled: false,
            write_approval: false,
            background_delete_gate: true,
            soul_path: None,
            compaction: CompactionConfig::default(),
            external_provider: None,
        }
    }
}

impl HermesMemoryConfig {
    pub(crate) fn load_profile(agent_dir: &Path) -> Self {
        let memory: Option<Value> = std::fs::read(agent_dir.join("memory.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        let provider = memory
            .as_ref()
            .and_then(|m| m.get("providers")?.get("hermes"));
        let doc = Self::load_document(agent_dir, provider);
        Self::from_document(agent_dir, doc.as_ref())
    }

    pub(crate) fn load_document(agent_dir: &Path, provider_value: Option<&Value>) -> Option<Value> {
        match std::fs::read_to_string(agent_dir.join("hermes-memory-config.json")) {
            Ok(raw) => serde_json::from_str::<Value>(&raw).ok(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => provider_value.cloned(),
            Err(_) => None,
        }
    }

    pub(crate) fn from_document(_agent_dir: &Path, value: Option<&Value>) -> Self {
        value
            .and_then(Value::as_object)
            .map_or_else(Self::default, Self::from_object)
    }

    fn from_object(obj: &Map<String, Value>) -> Self {
        let mut cfg = Self::default();
        let u64_val = |k| obj.get(k).and_then(Value::as_u64);
        let usize_val = |k| u64_val(k).and_then(|v| usize::try_from(v).ok());
        let bool_val = |k| obj.get(k).and_then(Value::as_bool);
        let str_val = |k| {
            obj.get(k)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        };
        macro_rules! set {
            ($dst:expr, $val:expr) => {
                if let Some(v) = $val {
                    $dst = v;
                }
            };
        }
        set!(cfg.memory_char_limit, usize_val("memoryCharLimit"));
        set!(cfg.user_char_limit, usize_val("userCharLimit"));
        set!(cfg.nudge_interval, u64_val("nudgeInterval"));
        set!(cfg.review_enabled, bool_val("reviewEnabled"));
        set!(cfg.flush_on_compact, bool_val("flushOnCompact"));
        set!(cfg.flush_on_shutdown, bool_val("flushOnShutdown"));
        set!(cfg.flush_min_turns, u64_val("flushMinTurns"));
        set!(
            cfg.consolidation_timeout_ms,
            u64_val("consolidationTimeoutMs")
        );
        set!(
            cfg.standing_instructions_enabled,
            bool_val("standingInstructionsEnabled")
        );
        set!(cfg.write_approval, bool_val("writeApproval"));
        set!(cfg.background_delete_gate, bool_val("backgroundDeleteGate"));
        if let Some(arr) = obj.get("reviewExtraTools").and_then(Value::as_array) {
            cfg.review_extra_tools = arr
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
        }
        if let Some(v) = obj.get("reviewMaxInputTokens").and_then(Value::as_i64) {
            cfg.review_max_input_tokens = (v > 0).then_some(v as u64);
        }
        if let Some(v) = obj.get("memoryNotifications") {
            cfg.memory_notifications = parse_notification_mode(v);
        }
        if str_val("memoryOverflowStrategy") == Some("fifo-evict") {
            cfg.memory_overflow_strategy = MemoryOverflowStrategy::FifoEvict;
        }
        cfg.memory_dir = str_val("memoryDir").and_then(normalize_memory_dir);
        cfg.llm_model_override = str_val("llmModelOverride").map(str::to_string);
        cfg.llm_thinking_override = str_val("llmThinkingOverride").and_then(parse_thinking);
        cfg.soul_path = str_val("soulPath").and_then(normalize_memory_dir);
        if let Some(c) = obj.get("compaction").and_then(Value::as_object) {
            parse_compaction_config(c, &mut cfg.compaction);
        }
        if let Some(ext) = obj.get("externalProvider").and_then(Value::as_object) {
            cfg.external_provider = parse_external_provider(ext);
        }
        cfg
    }

    pub(crate) fn default_global_dir(agent_dir: &Path) -> PathBuf {
        agent_dir.join("memory").join(DEFAULT_HERMES_MEMORY_SUBDIR)
    }

    pub(crate) fn global_dir(&self, agent_dir: &Path) -> PathBuf {
        let default_dir = Self::default_global_dir(agent_dir);
        let Some(configured) = self.memory_dir.as_ref() else {
            return default_dir;
        };
        let resolved = if configured.is_absolute() {
            configured.clone()
        } else {
            agent_dir.join(configured)
        };
        if resolved == agent_dir.join("memory")
            || resolved == agent_dir.join(LEGACY_HERMES_MEMORY_DIR)
        {
            default_dir
        } else {
            resolved
        }
    }

    pub(crate) fn should_migrate_extension_root(&self, agent_dir: &Path) -> bool {
        self.memory_dir.as_ref().is_none_or(|configured| {
            let resolved = if configured.is_absolute() {
                configured.clone()
            } else {
                agent_dir.join(configured)
            };
            resolved == agent_dir.join("memory")
                || resolved == agent_dir.join(LEGACY_HERMES_MEMORY_DIR)
                || resolved == Self::default_global_dir(agent_dir)
        })
    }

    pub(crate) fn consolidation_timeout_warning(&self) -> Option<String> {
        (self.consolidation_timeout_ms < DEFAULT_CONSOLIDATION_TIMEOUT_MS).then(|| {
            format!(
                "⚠️ consolidationTimeoutMs is set to {}ms, below the {}ms default. Consolidation spawns a child agent turn and is routinely killed mid-run at lower values.",
                self.consolidation_timeout_ms, DEFAULT_CONSOLIDATION_TIMEOUT_MS
            )
        })
    }
}

fn parse_compaction_config(obj: &Map<String, Value>, target: &mut CompactionConfig) {
    let u64_val = |k| obj.get(k).and_then(Value::as_u64);
    if let Some(r) = u64_val("thresholdRatio").filter(|v| (10..=95).contains(v)) {
        target.threshold_ratio = Some(r as u8);
    }
    if let Some(v) = u64_val("protectFirst").and_then(|v| usize::try_from(v).ok()) {
        target.protect_first = v;
    }
    if let Some(v) = u64_val("protectLast").and_then(|v| usize::try_from(v).ok()) {
        target.protect_last = v;
    }
    if let Some(v) = u64_val("tailTokenBudget").filter(|v| *v > 0) {
        target.tail_token_budget = Some(v);
    }
    if let Some(v) = u64_val("summaryMaxTokens").filter(|v| *v > 0) {
        target.summary_max_tokens = Some(v);
    }
    if let Some(v) = u64_val("maxIneffectiveAttempts").filter(|v| (1..=10).contains(v)) {
        target.max_ineffective_attempts = v as u8;
    }
    if let Some(v) = obj.get("failOpen").and_then(Value::as_bool) {
        target.fail_open = v;
    }
}

fn parse_external_provider(obj: &Map<String, Value>) -> Option<ExternalProviderConfig> {
    if !obj
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or("http")
        .eq_ignore_ascii_case("http")
    {
        return None;
    }
    let s_tr = |k| {
        obj.get(k)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    };
    let base_url = s_tr("baseUrl")?.to_string();
    let headers = obj
        .get("headers")
        .and_then(Value::as_object)
        .map(|map| {
            map.iter()
                .filter_map(|(k, v)| {
                    let k = k.trim();
                    (!k.is_empty())
                        .then(|| v.as_str().map(|s| (k.to_string(), s.to_string())))
                        .flatten()
                })
                .collect()
        })
        .unwrap_or_default();
    let tools = obj
        .get("tools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| serde_json::from_value::<ExternalToolConfig>(item.clone()).ok())
                .filter(|t| !t.name.trim().is_empty() && !t.description.trim().is_empty())
                .collect()
        })
        .unwrap_or_default();
    Some(ExternalProviderConfig {
        id: s_tr("id").unwrap_or("external-http").to_string(),
        base_url,
        api_key_env: s_tr("apiKeyEnv").map(str::to_string),
        prefetch_timeout_ms: obj
            .get("prefetchTimeoutMs")
            .and_then(Value::as_u64)
            .filter(|v| *v > 0)
            .unwrap_or(DEFAULT_EXTERNAL_PREFETCH_TIMEOUT_MS),
        sync_timeout_ms: obj
            .get("syncTimeoutMs")
            .and_then(Value::as_u64)
            .filter(|v| *v > 0)
            .unwrap_or(DEFAULT_EXTERNAL_SYNC_TIMEOUT_MS),
        allow_subagent_prefetch: obj
            .get("allowSubagentPrefetch")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        headers,
        tools,
    })
}

fn normalize_memory_dir(value: &str) -> Option<PathBuf> {
    if value == "~" {
        std::env::var_os("HOME").map(PathBuf::from)
    } else if let Some(suffix) = value.strip_prefix("~/") {
        std::env::var_os("HOME").map(|h| PathBuf::from(h).join(suffix))
    } else {
        Some(PathBuf::from(value))
    }
}

fn parse_thinking(value: &str) -> Option<ThinkingLevel> {
    match value {
        "off" => Some(ThinkingLevel::Off),
        "minimal" => Some(ThinkingLevel::Minimal),
        "low" => Some(ThinkingLevel::Low),
        "medium" => Some(ThinkingLevel::Medium),
        "high" => Some(ThinkingLevel::High),
        "xhigh" => Some(ThinkingLevel::XHigh),
        "max" => Some(ThinkingLevel::Max),
        _ => None,
    }
}

fn parse_notification_mode(value: &Value) -> MemoryNotificationMode {
    match value {
        Value::Bool(false) => MemoryNotificationMode::Off,
        Value::String(v) if v.trim().eq_ignore_ascii_case("off") => MemoryNotificationMode::Off,
        Value::String(v) if v.trim().eq_ignore_ascii_case("verbose") => {
            MemoryNotificationMode::Verbose
        }
        _ => MemoryNotificationMode::On,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_upstream() {
        let config = HermesMemoryConfig::default();
        assert_eq!(config.memory_char_limit, 2_200);
        assert_eq!(config.user_char_limit, 1_375);
        assert_eq!(config.review_max_input_tokens, Some(600_000));
        assert_eq!(config.nudge_interval, 10);
        assert_eq!(config.consolidation_timeout_ms, 180_000);
        assert_eq!(config.memory_notifications, MemoryNotificationMode::On);
        assert!(!config.write_approval);
        assert!(config.background_delete_gate);
    }

    #[test]
    fn memory_notification_mode_accepts_hermes_modes_and_boolean_compatibility() {
        for (value, expected) in [
            (serde_json::json!("off"), MemoryNotificationMode::Off),
            (serde_json::json!("on"), MemoryNotificationMode::On),
            (
                serde_json::json!("verbose"),
                MemoryNotificationMode::Verbose,
            ),
            (serde_json::json!(false), MemoryNotificationMode::Off),
            (serde_json::json!(true), MemoryNotificationMode::On),
            (serde_json::json!("unknown"), MemoryNotificationMode::On),
        ] {
            let config = HermesMemoryConfig::from_object(
                serde_json::json!({"memoryNotifications": value})
                    .as_object()
                    .unwrap(),
            );
            assert_eq!(config.memory_notifications, expected);
        }
    }

    #[test]
    fn invalid_and_unknown_values_are_ignored_individually() {
        let config = HermesMemoryConfig::from_object(
            serde_json::json!({
                "unknown": true,
                "memoryMode": "wrong",
                "reviewRecentMessages": -1,
                "memoryCharLimit": 1234,
                "correctionWeakPatterns": []
            })
            .as_object()
            .unwrap(),
        );
        assert_eq!(config.memory_char_limit, 1_234);
    }

    #[test]
    fn warns_only_when_consolidation_timeout_is_below_upstream_default() {
        let mut config = HermesMemoryConfig {
            consolidation_timeout_ms: 60_000,
            ..HermesMemoryConfig::default()
        };
        assert!(config.consolidation_timeout_warning().is_some());
        config.consolidation_timeout_ms = DEFAULT_CONSOLIDATION_TIMEOUT_MS;
        assert!(config.consolidation_timeout_warning().is_none());
        config.consolidation_timeout_ms = 300_000;
        assert!(config.consolidation_timeout_warning().is_none());
    }

    #[test]
    fn global_dir_defaults_and_redirects_legacy_roots_to_memory_hermes() {
        let agent = Path::new("/tmp/agent");
        let expected = agent.join("memory").join("hermes");
        assert_eq!(HermesMemoryConfig::default().global_dir(agent), expected);
        assert!(HermesMemoryConfig::default().should_migrate_extension_root(agent));
        for legacy in ["memory", "pi-hermes-memory", "memory/hermes"] {
            let cfg = HermesMemoryConfig::from_object(
                serde_json::json!({ "memoryDir": legacy })
                    .as_object()
                    .unwrap(),
            );
            assert_eq!(cfg.global_dir(agent), expected, "legacy={legacy}");
            assert!(cfg.should_migrate_extension_root(agent));
        }
        let custom = HermesMemoryConfig::from_object(
            serde_json::json!({ "memoryDir": "custom-hermes" })
                .as_object()
                .unwrap(),
        );
        assert_eq!(custom.global_dir(agent), agent.join("custom-hermes"));
        assert!(!custom.should_migrate_extension_root(agent));
    }
}
