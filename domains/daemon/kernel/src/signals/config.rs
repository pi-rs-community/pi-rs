use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use pi_plugin::channel::{InboundEnvelope, InboundKind, OutboundLevel, ThreadKey};
use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};

use super::policy::{
    SignalDispatch, SignalExecutionPolicy, SignalIsolation, SignalOutputTarget, SignalPlaybook,
    SignalReplyPolicy, SignalWorkspaceAccess,
};
use crate::permissions::shell_classifier::{
    has_command_substitution, has_unquoted_shell_compound_ops, strip_safe_dev_null_redirections,
};
use crate::storage::fs_guard::read_private_file_bounded;
use crate::{DaemonError, OwnerPermissionMode, PermissionRule};

/// Default configuration file name inside `<agent_dir>/`.
pub const SIGNALS_CONFIG_FILE_NAME: &str = "signals.json";

/// Maximum accepted byte size for `<agent_dir>/signals.json` (1 MiB).
pub const MAX_SIGNALS_CONFIG_BYTES: u64 = 1024 * 1024;

/// Maximum accepted byte length for any compiled regex pattern in `signals.json` (10 KiB).
pub const MAX_SIGNAL_REGEX_BYTES: usize = 10 * 1024;

/// Default burst coalescing window in seconds.
pub const DEFAULT_SIGNAL_COALESCE_WINDOW_SECONDS: u64 = 15;

/// Default per-rule daily wake/trigger ceiling when `limits.maxWakesPerDay` is omitted.
pub const DEFAULT_SIGNAL_MAX_WAKES_PER_DAY: u32 = 50;

const CURRENT_SIGNALS_SCHEMA_VERSION: u32 = 1;
const MAX_SIGNAL_WINDOW_SECONDS: u64 = 86_400;
const MAX_SIGNAL_COOLDOWN_SECONDS: u64 = 30 * 86_400;

const fn default_schema_version() -> u32 {
    CURRENT_SIGNALS_SCHEMA_VERSION
}

const fn default_true() -> bool {
    true
}

/// Source channel and conversation matched by a [`SignalRule`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalSource {
    pub channel: String,
    pub conversation_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// Sender category accepted by a [`SignalMatch`] filter.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum SignalSenderKind {
    BotOnly,
    HumanOnly,
    #[default]
    Any,
}

/// Zero-token inbound signal filter evaluated prior to queuing or LLM execution.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalMatch {
    pub sender_kind: SignalSenderKind,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sender_ids: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub keywords_any: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub keywords_all: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub regex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exclude_regex: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub guest_mention_bot: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub allow_match_all: bool,
}

impl SignalMatch {
    /// Returns `true` when at least one positive filter restricts which messages match.
    pub fn has_positive_filter(&self) -> bool {
        self.sender_kind != SignalSenderKind::Any
            || !self.sender_ids.is_empty()
            || !self.keywords_any.is_empty()
            || !self.keywords_all.is_empty()
            || self.regex.is_some()
            || self.guest_mention_bot
    }
}

/// Resolved burst-coalescing parameters for a [`SignalRule`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalCoalesce {
    pub window_seconds: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_regex: Option<String>,
}

impl Default for SignalCoalesce {
    fn default() -> Self {
        Self {
            window_seconds: DEFAULT_SIGNAL_COALESCE_WINDOW_SECONDS,
            key_regex: None,
        }
    }
}

/// Optional overlay for [`SignalCoalesce`] in presets and unmerged JSON rules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalCoalesceOverlay {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key_regex: Option<String>,
}

/// Resolved orthogonal hard permission ceiling for a [`SignalRule`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalCeiling {
    #[serde(default, skip_serializing_if = "SignalIsolation::is_standard")]
    pub isolation: SignalIsolation,
    pub permission_mode: OwnerPermissionMode,
    pub workspace_access: SignalWorkspaceAccess,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_deny: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_ask: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allow_read_only: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalate_to_rule: Option<String>,
    pub reply_policy: SignalReplyPolicy,
    pub output_target: SignalOutputTarget,
}

impl Default for SignalCeiling {
    fn default() -> Self {
        Self {
            isolation: SignalIsolation::Standard,
            permission_mode: OwnerPermissionMode::Plan,
            workspace_access: SignalWorkspaceAccess::None,
            workspace: None,
            extra_deny: Vec::new(),
            extra_ask: Vec::new(),
            allow_read_only: Vec::new(),
            model: None,
            escalate_to_rule: None,
            reply_policy: SignalReplyPolicy::SilentUnlessActionable,
            output_target: SignalOutputTarget::OwnerDm,
        }
    }
}

/// Optional overlay for [`SignalCeiling`] in presets and unmerged JSON rules.
///
/// Supports tightening overlays (`extraDeny`/`extraAsk`), strictly validated read-only tool
/// allowlists (`allowReadOnly`), Guest sandbox isolation (`isolation: "guest"`, `escalateToRule`),
/// and optional per-rule model override (`model`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalCeilingOverlay {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub isolation: Option<SignalIsolation>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub permission_mode: Option<OwnerPermissionMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_access: Option<SignalWorkspaceAccess>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub extra_deny: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub extra_ask: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub allow_read_only: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub escalate_to_rule: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_policy: Option<SignalReplyPolicy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub output_target: Option<SignalOutputTarget>,
}

/// Resolved rate-limiting and daily budget guardrails for a [`SignalRule`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalLimits {
    pub cooldown_seconds: u64,
    pub max_wakes_per_day: u32,
}

impl Default for SignalLimits {
    fn default() -> Self {
        Self {
            cooldown_seconds: 0,
            max_wakes_per_day: DEFAULT_SIGNAL_MAX_WAKES_PER_DAY,
        }
    }
}

/// Optional overlay for [`SignalLimits`] in presets and unmerged JSON rules.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalLimitsOverlay {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cooldown_seconds: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_wakes_per_day: Option<u32>,
}

/// Reusable configuration template referenced via `SignalRule.preset`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
pub struct SignalPreset {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dispatch: Option<SignalDispatch>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub forward_level: Option<OutboundLevel>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coalesce: Option<SignalCoalesceOverlay>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ceiling: Option<SignalCeilingOverlay>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limits: Option<SignalLimitsOverlay>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub playbook: Option<SignalPlaybook>,
}

#[derive(Debug, Clone, Default)]
struct CompiledRuleRegexes {
    regex: Option<Regex>,
    exclude_regex: Option<Regex>,
    key_regex: Option<Regex>,
}

/// Validated, preset-merged, precompiled signal routing rule.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalRule {
    pub id: String,
    pub enabled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preset: Option<String>,
    pub source: SignalSource,
    #[serde(rename = "match")]
    pub matcher: SignalMatch,
    pub coalesce: SignalCoalesce,
    pub dispatch: SignalDispatch,
    pub forward_level: OutboundLevel,
    pub ceiling: SignalCeiling,
    pub limits: SignalLimits,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playbook: Option<SignalPlaybook>,
    #[serde(skip)]
    compiled: CompiledRuleRegexes,
}

impl PartialEq for SignalRule {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
            && self.enabled == other.enabled
            && self.preset == other.preset
            && self.source == other.source
            && self.matcher == other.matcher
            && self.coalesce == other.coalesce
            && self.dispatch == other.dispatch
            && self.forward_level == other.forward_level
            && self.ceiling == other.ceiling
            && self.limits == other.limits
            && self.playbook == other.playbook
    }
}

impl Eq for SignalRule {}

impl SignalRule {
    /// Evaluates `self.matcher` against an [`InboundEnvelope`] carrying [`InboundKind::ObservedSignal`].
    pub fn match_observed_signal(&self, envelope: &InboundEnvelope) -> Result<(), &'static str> {
        self.match_observed_signal_with_origin(envelope, false)
    }

    /// Evaluates `self.matcher` against an [`InboundEnvelope`] carrying [`InboundKind::ObservedSignal`],
    /// enforcing strict channel-origin separation for `guestMentionBot: true` rules.
    pub fn match_observed_signal_with_origin(
        &self,
        envelope: &InboundEnvelope,
        is_guest_bot_mention: bool,
    ) -> Result<(), &'static str> {
        let InboundKind::ObservedSignal {
            title,
            body,
            sender_is_bot,
            sender_ids,
            ..
        } = &envelope.kind
        else {
            return Err("inbound event is not ObservedSignal");
        };
        self.match_parts_with_origin(
            *sender_is_bot,
            Some(envelope.sender.external_user_id.as_str()),
            sender_ids,
            title.as_deref(),
            body,
            is_guest_bot_mention,
        )
    }

    pub fn match_parts(
        &self,
        sender_is_bot: bool,
        sender_ext_id: Option<&str>,
        sender_ids: &[String],
        title: Option<&str>,
        body: &str,
    ) -> Result<(), &'static str> {
        self.match_parts_with_origin(sender_is_bot, sender_ext_id, sender_ids, title, body, false)
    }

    pub fn match_parts_with_origin(
        &self,
        sender_is_bot: bool,
        sender_ext_id: Option<&str>,
        sender_ids: &[String],
        title: Option<&str>,
        body: &str,
        is_guest_bot_mention: bool,
    ) -> Result<(), &'static str> {
        if self.matcher.guest_mention_bot && !is_guest_bot_mention {
            return Err("rule requires non-owner group @bot mention (`guestMentionBot: true`)");
        }
        if !self.matcher.guest_mention_bot && is_guest_bot_mention {
            return Err(
                "non-owner group @bot mention only matches rules with `guestMentionBot: true`",
            );
        }
        match self.matcher.sender_kind {
            SignalSenderKind::BotOnly if !sender_is_bot => {
                return Err("senderKind requires botOnly");
            }
            SignalSenderKind::HumanOnly if sender_is_bot => {
                return Err("senderKind requires humanOnly");
            }
            _ => {}
        }

        if !self.matcher.sender_ids.is_empty() {
            let ext_trimmed = sender_ext_id.map(str::trim).filter(|s| !s.is_empty());
            let id_matched = self.matcher.sender_ids.iter().any(|allowed| {
                ext_trimmed == Some(allowed.as_str())
                    || sender_ids.iter().any(|sid| sid.trim() == allowed)
            });
            if !id_matched {
                return Err("senderIds did not match");
            }
        }

        let haystack = combine_signal_haystack(title, body);
        let haystack_lower = haystack.to_lowercase();

        if !self.matcher.keywords_any.is_empty()
            && !self
                .matcher
                .keywords_any
                .iter()
                .any(|kw| haystack_lower.contains(&kw.to_lowercase()))
        {
            return Err("keywordsAny did not match");
        }

        if !self.matcher.keywords_all.is_empty()
            && !self
                .matcher
                .keywords_all
                .iter()
                .all(|kw| haystack_lower.contains(&kw.to_lowercase()))
        {
            return Err("keywordsAll did not match");
        }

        if let Some(ref re) = self.compiled.regex
            && !re.is_match(&haystack)
        {
            return Err("regex did not match");
        }

        if let Some(ref exclude_re) = self.compiled.exclude_regex
            && exclude_re.is_match(&haystack)
        {
            return Err("excluded by excludeRegex");
        }

        Ok(())
    }

    /// Computes the burst coalesce key (`signal:<rule_id>:<group1>`, per-thread key for
    /// `isolation: guest` when `keyRegex` is omitted, or `signal:<rule_id>`).
    pub fn extract_coalesce_key(&self, envelope: &InboundEnvelope) -> String {
        let extracted = match &envelope.kind {
            InboundKind::ObservedSignal { title, body, .. } => {
                self.extract_coalesce_key_from_parts(title.as_deref(), body)
            }
            _ => format!("signal:{}", self.id),
        };
        if self.ceiling.isolation.is_guest() && self.compiled.key_regex.is_none() {
            let thread_anchor = envelope
                .thread
                .thread_id
                .as_deref()
                .or(envelope.external_message_id.as_deref())
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(anchor) = thread_anchor {
                return format!("signal:{}:{anchor}", self.id);
            }
        }
        extracted
    }

    pub fn extract_coalesce_key_from_parts(&self, title: Option<&str>, body: &str) -> String {
        if let Some(ref key_re) = self.compiled.key_regex {
            let haystack = combine_signal_haystack(title, body);
            if let Some(captures) = key_re.captures(&haystack)
                && let Some(group1) = captures
                    .get(1)
                    .map(|m| m.as_str().trim())
                    .filter(|s| !s.is_empty())
            {
                return format!("signal:{}:{}", self.id, group1);
            }
        }
        format!("signal:{}", self.id)
    }

    pub fn build_execution_policy(
        &self,
        source_thread: ThreadKey,
        envelope_source_label: Option<&str>,
        coalesce_key: String,
        coalesce_bucket_id: Option<String>,
    ) -> SignalExecutionPolicy {
        let source_label = self.source.label.clone().or_else(|| {
            envelope_source_label
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        });
        SignalExecutionPolicy {
            rule_id: self.id.clone(),
            source_label,
            source_thread,
            dispatch: self.dispatch,
            forward_level: self.forward_level,
            isolation: self.ceiling.isolation,
            permission_mode: self.ceiling.permission_mode,
            workspace_access: self.ceiling.workspace_access,
            allowed_workspace: self.ceiling.workspace.clone(),
            extra_deny: self.ceiling.extra_deny.clone(),
            extra_ask: self.ceiling.extra_ask.clone(),
            allow_read_only: self.ceiling.allow_read_only.clone(),
            model: self.ceiling.model.clone(),
            escalate_to_rule: self.ceiling.escalate_to_rule.clone(),
            reply_policy: self.ceiling.reply_policy,
            output_target: self.ceiling.output_target,
            playbook: self.playbook.clone(),
            coalesce_key: Some(coalesce_key),
            coalesce_bucket_id,
        }
    }
}

/// Input sample for offline [`SignalConfig::test_rule`] evaluation.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SignalTestInput {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub body: String,
    pub sender_is_bot: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub sender_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub guest_mention_bot: bool,
}

/// Offline diagnostic evaluation result produced by [`SignalConfig::test_rule`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalTestResult {
    pub rule_id: String,
    pub enabled: bool,
    pub matched: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reject_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_key: Option<String>,
    pub dispatch: SignalDispatch,
    pub forward_level: OutboundLevel,
    pub ceiling: SignalCeiling,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playbook: Option<SignalPlaybook>,
}

/// Validated `<agent_dir>/signals.json` configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawSignalConfig")]
pub struct SignalConfig {
    pub schema: u32,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub presets: BTreeMap<String, SignalPreset>,
    #[serde(default)]
    pub rules: Vec<SignalRule>,
}

impl Default for SignalConfig {
    fn default() -> Self {
        Self::empty()
    }
}

impl SignalConfig {
    pub fn empty() -> Self {
        Self {
            schema: CURRENT_SIGNALS_SCHEMA_VERSION,
            presets: BTreeMap::new(),
            rules: Vec::new(),
        }
    }

    pub fn from_json_str(raw: &str) -> Result<Self, DaemonError> {
        let parsed: RawSignalConfig = serde_json::from_str(raw).map_err(|err| {
            DaemonError::InvalidInput(format!(
                "invalid signals.json at line {}, column {}: {err}",
                err.line(),
                err.column()
            ))
        })?;
        Self::try_from(parsed)
    }

    /// Returns deduplicated, sorted `conversation_id`s of enabled rules bound to `channel_id`.
    pub fn watch_conversations_for_channel(&self, channel_id: &str) -> Vec<String> {
        let target = channel_id.trim();
        if target.is_empty() {
            return Vec::new();
        }
        self.rules
            .iter()
            .filter(|rule| rule.enabled && rule.source.channel == target)
            .map(|rule| rule.source.conversation_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn rule(&self, rule_id: &str) -> Option<&SignalRule> {
        let trimmed = rule_id.trim();
        self.rules.iter().find(|rule| rule.id == trimmed)
    }

    /// Returns the first enabled rule matching `envelope`'s source thread and `ObservedSignal` payload.
    pub fn find_first_matching_rule(&self, envelope: &InboundEnvelope) -> Option<&SignalRule> {
        self.find_first_matching_rule_with_origin(envelope, false)
    }

    /// Returns the first enabled rule matching `envelope`'s source thread and `ObservedSignal`
    /// payload for the specified channel origin (`is_guest_bot_mention`).
    pub fn find_first_matching_rule_with_origin(
        &self,
        envelope: &InboundEnvelope,
        is_guest_bot_mention: bool,
    ) -> Option<&SignalRule> {
        let channel = envelope.thread.channel_id.trim();
        let conversation = envelope.thread.conversation_id.trim();
        self.rules.iter().find(|rule| {
            rule.enabled
                && rule.source.channel == channel
                && rule.source.conversation_id == conversation
                && rule
                    .match_observed_signal_with_origin(envelope, is_guest_bot_mention)
                    .is_ok()
        })
    }

    /// Offline, side-effect-free evaluation of a single rule against `sample`.
    pub fn test_rule(
        &self,
        rule_id: &str,
        sample: &SignalTestInput,
    ) -> Result<SignalTestResult, DaemonError> {
        let trimmed = rule_id.trim();
        let rule = self
            .rule(trimmed)
            .ok_or_else(|| DaemonError::InvalidInput(format!("unknown signal rule `{trimmed}`")))?;

        let (matched, reject_reason, coalesce_key) = if !rule.enabled {
            (
                false,
                Some("rule is disabled (`enabled: false`)".to_owned()),
                None,
            )
        } else {
            match rule.match_parts_with_origin(
                sample.sender_is_bot,
                None,
                &sample.sender_ids,
                sample.title.as_deref(),
                &sample.body,
                sample.guest_mention_bot,
            ) {
                Ok(()) => {
                    let key = if rule.ceiling.isolation.is_guest()
                        && rule.coalesce.key_regex.is_none()
                    {
                        format!("signal:{}:<thread_id>", rule.id)
                    } else {
                        rule.extract_coalesce_key_from_parts(sample.title.as_deref(), &sample.body)
                    };
                    (true, None, Some(key))
                }
                Err(reason) => (false, Some(reason.to_owned()), None),
            }
        };

        Ok(SignalTestResult {
            rule_id: rule.id.clone(),
            enabled: rule.enabled,
            matched,
            reject_reason,
            coalesce_key,
            dispatch: rule.dispatch,
            forward_level: rule.forward_level,
            ceiling: rule.ceiling.clone(),
            playbook: rule.playbook.clone(),
        })
    }
}

/// Loads and validates `<agent_dir>/signals.json` if present.
///
/// Enforces regular non-symlink file, Unix `0600` (`mode & 0o077 == 0`), `O_NOFOLLOW` with
/// `(dev, ino)` verification, `<= 1 MiB`, `deny_unknown_fields`, preset shallow-merge with union
/// `extraDeny`/`extraAsk`, precompiled `<= 10 KiB` regexes, and non-empty match on `dispatch: wake`
/// unless `allowMatchAll: true`.
pub fn load_signals_config(agent_dir: &Path) -> Result<Option<SignalConfig>, DaemonError> {
    let path = agent_dir.join(SIGNALS_CONFIG_FILE_NAME);
    let Some(raw) = read_private_file_bounded(&path, MAX_SIGNALS_CONFIG_BYTES, "signals config")?
    else {
        return Ok(None);
    };
    let cfg = SignalConfig::from_json_str(&raw).map_err(|err| match err {
        DaemonError::InvalidInput(msg) => {
            DaemonError::InvalidInput(format!("{} ({})", msg, path.display()))
        }
        other => other,
    })?;
    Ok(Some(cfg))
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct RawSignalMatch {
    sender_kind: SignalSenderKind,
    sender_ids: Vec<String>,
    keywords_any: Vec<String>,
    keywords_all: Vec<String>,
    regex: Option<String>,
    exclude_regex: Option<String>,
    guest_mention_bot: Option<bool>,
    allow_match_all: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawSignalRule {
    id: String,
    #[serde(default = "default_true")]
    enabled: bool,
    #[serde(default)]
    preset: Option<String>,
    source: SignalSource,
    #[serde(rename = "match", default)]
    matcher: RawSignalMatch,
    #[serde(default)]
    allow_match_all: Option<bool>,
    #[serde(default)]
    coalesce: Option<SignalCoalesceOverlay>,
    #[serde(default)]
    dispatch: Option<SignalDispatch>,
    #[serde(default)]
    forward_level: Option<OutboundLevel>,
    #[serde(default)]
    ceiling: Option<SignalCeilingOverlay>,
    #[serde(default)]
    limits: Option<SignalLimitsOverlay>,
    #[serde(default)]
    playbook: Option<SignalPlaybook>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RawSignalConfig {
    #[serde(default = "default_schema_version")]
    schema: u32,
    #[serde(default)]
    presets: BTreeMap<String, SignalPreset>,
    #[serde(default)]
    rules: Vec<RawSignalRule>,
}

impl TryFrom<RawSignalConfig> for SignalConfig {
    type Error = DaemonError;

    fn try_from(raw: RawSignalConfig) -> Result<Self, Self::Error> {
        if raw.schema != CURRENT_SIGNALS_SCHEMA_VERSION {
            return Err(DaemonError::InvalidInput(format!(
                "unsupported signals.json schema version {} (expected {CURRENT_SIGNALS_SCHEMA_VERSION})",
                raw.schema
            )));
        }

        let mut validated_presets = BTreeMap::new();
        for (name, preset) in raw.presets {
            let trimmed_name = name.trim().to_owned();
            if trimmed_name.is_empty() {
                return Err(DaemonError::InvalidInput(
                    "signal preset name must not be empty".to_owned(),
                ));
            }
            if validated_presets.contains_key(&trimmed_name) {
                return Err(DaemonError::InvalidInput(format!(
                    "duplicate signal preset `{trimmed_name}`"
                )));
            }
            let validated = validate_preset(&trimmed_name, preset)?;
            validated_presets.insert(trimmed_name, validated);
        }

        let mut seen_rule_ids = HashSet::new();
        let mut rules = Vec::with_capacity(raw.rules.len());
        for raw_rule in raw.rules {
            let rule = build_validated_rule(raw_rule, &validated_presets)?;
            if !seen_rule_ids.insert(rule.id.clone()) {
                return Err(DaemonError::InvalidInput(format!(
                    "duplicate signal rule id `{}`",
                    rule.id
                )));
            }
            rules.push(rule);
        }

        validate_cross_rule_references(&rules)?;

        Ok(SignalConfig {
            schema: CURRENT_SIGNALS_SCHEMA_VERSION,
            presets: validated_presets,
            rules,
        })
    }
}

fn validate_preset(name: &str, mut preset: SignalPreset) -> Result<SignalPreset, DaemonError> {
    if let Some(ref coalesce) = preset.coalesce {
        if let Some(window) = coalesce.window_seconds
            && window > MAX_SIGNAL_WINDOW_SECONDS
        {
            return Err(DaemonError::InvalidInput(format!(
                "signal preset `{name}` coalesce.windowSeconds ({window}) exceeds max {MAX_SIGNAL_WINDOW_SECONDS}"
            )));
        }
        if let Some(ref pattern) = coalesce.key_regex {
            let _ = compile_signal_regex(pattern, &format!("preset `{name}` coalesce.keyRegex"))?;
        }
    }
    if let Some(ref mut ceiling) = preset.ceiling {
        ceiling.workspace = normalize_optional_non_empty(
            ceiling.workspace.take(),
            &format!("preset `{name}` ceiling.workspace"),
        )?;
        ceiling.extra_deny =
            validate_permission_rules(&ceiling.extra_deny, &format!("preset `{name}` extraDeny"))?;
        ceiling.extra_ask =
            validate_permission_rules(&ceiling.extra_ask, &format!("preset `{name}` extraAsk"))?;
        ceiling.allow_read_only = validate_signal_allow_readonly_rules(
            &ceiling.allow_read_only,
            &format!("preset `{name}` allowReadOnly"),
        )?;
        ceiling.model = validate_signal_model(
            ceiling.model.take(),
            &format!("preset `{name}` ceiling.model"),
        )?;
        ceiling.escalate_to_rule = normalize_optional_non_empty(
            ceiling.escalate_to_rule.take(),
            &format!("preset `{name}` ceiling.escalateToRule"),
        )?;
    }
    if let Some(ref limits) = preset.limits
        && let Some(cd) = limits.cooldown_seconds
        && cd > MAX_SIGNAL_COOLDOWN_SECONDS
    {
        return Err(DaemonError::InvalidInput(format!(
            "signal preset `{name}` limits.cooldownSeconds ({cd}) exceeds max {MAX_SIGNAL_COOLDOWN_SECONDS}"
        )));
    }
    if let Some(pb) = preset.playbook.take() {
        preset.playbook = normalize_playbook(pb, &format!("preset `{name}` playbook"))?;
    }
    Ok(preset)
}

fn build_validated_rule(
    raw: RawSignalRule,
    presets: &BTreeMap<String, SignalPreset>,
) -> Result<SignalRule, DaemonError> {
    let id = validate_rule_id(&raw.id)?;
    let source = validate_source(raw.source, &id)?;

    let preset_name = normalize_optional_non_empty(raw.preset, &format!("rule `{id}` preset"))?;
    let preset = match preset_name.as_deref() {
        Some(name) => Some(presets.get(name).ok_or_else(|| {
            DaemonError::InvalidInput(format!("rule `{id}` references unknown preset `{name}`"))
        })?),
        None => None,
    };

    let dispatch = raw
        .dispatch
        .or_else(|| preset.and_then(|p| p.dispatch))
        .unwrap_or(SignalDispatch::Wake);
    let forward_level = raw
        .forward_level
        .or_else(|| preset.and_then(|p| p.forward_level))
        .unwrap_or(OutboundLevel::Digest);

    // Coalesce merge (scalar override)
    let preset_coalesce = preset.and_then(|p| p.coalesce.as_ref());
    let rule_coalesce = raw.coalesce.as_ref();
    let window_seconds = rule_coalesce
        .and_then(|c| c.window_seconds)
        .or_else(|| preset_coalesce.and_then(|c| c.window_seconds))
        .unwrap_or(DEFAULT_SIGNAL_COALESCE_WINDOW_SECONDS);
    if window_seconds > MAX_SIGNAL_WINDOW_SECONDS {
        return Err(DaemonError::InvalidInput(format!(
            "rule `{id}` coalesce.windowSeconds ({window_seconds}) exceeds max {MAX_SIGNAL_WINDOW_SECONDS}"
        )));
    }
    let key_regex_raw = rule_coalesce
        .and_then(|c| c.key_regex.clone())
        .or_else(|| preset_coalesce.and_then(|c| c.key_regex.clone()));
    let compiled_key_regex = match key_regex_raw.as_deref() {
        Some(pattern) => Some(compile_signal_regex(
            pattern,
            &format!("rule `{id}` coalesce.keyRegex"),
        )?),
        None => None,
    };

    // Ceiling merge (scalars override, extraDeny & extraAsk & allowReadOnly union)
    let preset_ceiling = preset.and_then(|p| p.ceiling.as_ref());
    let rule_ceiling = raw.ceiling.as_ref();
    let defaults = SignalCeiling::default();
    let isolation = rule_ceiling
        .and_then(|c| c.isolation)
        .or_else(|| preset_ceiling.and_then(|c| c.isolation))
        .unwrap_or(defaults.isolation);
    let permission_mode = rule_ceiling
        .and_then(|c| c.permission_mode)
        .or_else(|| preset_ceiling.and_then(|c| c.permission_mode))
        .unwrap_or(defaults.permission_mode);
    let workspace_access = rule_ceiling
        .and_then(|c| c.workspace_access)
        .or_else(|| preset_ceiling.and_then(|c| c.workspace_access))
        .unwrap_or(defaults.workspace_access);
    let rule_ws = match rule_ceiling.and_then(|c| c.workspace.clone()) {
        Some(ws) => Some(require_non_empty_owned(
            &ws,
            &format!("rule `{id}` ceiling.workspace"),
        )?),
        None => None,
    };
    let workspace = rule_ws.or_else(|| preset_ceiling.and_then(|c| c.workspace.clone()));
    let rule_model = validate_signal_model(
        rule_ceiling.and_then(|c| c.model.clone()),
        &format!("rule `{id}` ceiling.model"),
    )?;
    let model = rule_model.or_else(|| preset_ceiling.and_then(|c| c.model.clone()));
    let rule_escalate_to = normalize_optional_non_empty(
        rule_ceiling.and_then(|c| c.escalate_to_rule.clone()),
        &format!("rule `{id}` ceiling.escalateToRule"),
    )?;
    let escalate_to_rule =
        rule_escalate_to.or_else(|| preset_ceiling.and_then(|c| c.escalate_to_rule.clone()));
    let explicit_reply_policy = rule_ceiling
        .and_then(|c| c.reply_policy)
        .or_else(|| preset_ceiling.and_then(|c| c.reply_policy));
    let explicit_output_target = rule_ceiling
        .and_then(|c| c.output_target)
        .or_else(|| preset_ceiling.and_then(|c| c.output_target));
    let reply_policy = explicit_reply_policy.unwrap_or(if isolation.is_guest() {
        SignalReplyPolicy::AlwaysReport
    } else {
        defaults.reply_policy
    });
    let output_target = explicit_output_target.unwrap_or(if isolation.is_guest() {
        SignalOutputTarget::SourceThread
    } else {
        defaults.output_target
    });

    let preset_deny = preset_ceiling
        .map(|c| c.extra_deny.as_slice())
        .unwrap_or(&[]);
    let rule_deny = rule_ceiling.map(|c| c.extra_deny.as_slice()).unwrap_or(&[]);
    let extra_deny = union_permission_rules(
        preset_deny,
        &validate_permission_rules(rule_deny, &format!("rule `{id}` extraDeny"))?,
    );

    let preset_ask = preset_ceiling
        .map(|c| c.extra_ask.as_slice())
        .unwrap_or(&[]);
    let rule_ask = rule_ceiling.map(|c| c.extra_ask.as_slice()).unwrap_or(&[]);
    let extra_ask = union_permission_rules(
        preset_ask,
        &validate_permission_rules(rule_ask, &format!("rule `{id}` extraAsk"))?,
    );

    let preset_allow_ro = preset_ceiling
        .map(|c| c.allow_read_only.as_slice())
        .unwrap_or(&[]);
    let rule_allow_ro = rule_ceiling
        .map(|c| c.allow_read_only.as_slice())
        .unwrap_or(&[]);
    let allow_read_only = union_permission_rules(
        preset_allow_ro,
        &validate_signal_allow_readonly_rules(
            rule_allow_ro,
            &format!("rule `{id}` allowReadOnly"),
        )?,
    );

    // Limits merge
    let preset_limits = preset.and_then(|p| p.limits.as_ref());
    let rule_limits = raw.limits.as_ref();
    let limit_defaults = SignalLimits::default();
    let cooldown_seconds = rule_limits
        .and_then(|l| l.cooldown_seconds)
        .or_else(|| preset_limits.and_then(|l| l.cooldown_seconds))
        .unwrap_or(limit_defaults.cooldown_seconds);
    if cooldown_seconds > MAX_SIGNAL_COOLDOWN_SECONDS {
        return Err(DaemonError::InvalidInput(format!(
            "rule `{id}` limits.cooldownSeconds ({cooldown_seconds}) exceeds max {MAX_SIGNAL_COOLDOWN_SECONDS}"
        )));
    }
    let max_wakes_per_day = rule_limits
        .and_then(|l| l.max_wakes_per_day)
        .or_else(|| preset_limits.and_then(|l| l.max_wakes_per_day))
        .unwrap_or(limit_defaults.max_wakes_per_day);

    // Playbook shallow merge
    let preset_pb = preset.and_then(|p| p.playbook.as_ref());
    let rule_pb = match raw.playbook {
        Some(pb) => normalize_playbook(pb, &format!("rule `{id}` playbook"))?,
        None => None,
    };
    let merged_pb = SignalPlaybook {
        skill: rule_pb
            .as_ref()
            .and_then(|p| p.skill.clone())
            .or_else(|| preset_pb.and_then(|p| p.skill.clone())),
        file: rule_pb
            .as_ref()
            .and_then(|p| p.file.clone())
            .or_else(|| preset_pb.and_then(|p| p.file.clone())),
        instructions: rule_pb
            .as_ref()
            .and_then(|p| p.instructions.clone())
            .or_else(|| preset_pb.and_then(|p| p.instructions.clone())),
    };
    let playbook = (!merged_pb.is_empty()).then_some(merged_pb);

    // Match validation & compilation
    let sender_ids = validate_non_empty_list(
        &raw.matcher.sender_ids,
        &format!("rule `{id}` match.senderIds"),
    )?;
    let keywords_any = validate_non_empty_list(
        &raw.matcher.keywords_any,
        &format!("rule `{id}` match.keywordsAny"),
    )?;
    let keywords_all = validate_non_empty_list(
        &raw.matcher.keywords_all,
        &format!("rule `{id}` match.keywordsAll"),
    )?;
    let compiled_regex = match raw.matcher.regex.as_deref() {
        Some(pattern) => Some(compile_signal_regex(
            pattern,
            &format!("rule `{id}` match.regex"),
        )?),
        None => None,
    };
    let compiled_exclude_regex = match raw.matcher.exclude_regex.as_deref() {
        Some(pattern) => Some(compile_signal_regex(
            pattern,
            &format!("rule `{id}` match.excludeRegex"),
        )?),
        None => None,
    };
    let guest_mention_bot = raw.matcher.guest_mention_bot.unwrap_or(false);
    let allow_match_all =
        raw.matcher.allow_match_all.unwrap_or(false) || raw.allow_match_all.unwrap_or(false);

    let matcher = SignalMatch {
        sender_kind: raw.matcher.sender_kind,
        sender_ids,
        keywords_any,
        keywords_all,
        regex: raw.matcher.regex,
        exclude_regex: raw.matcher.exclude_regex,
        guest_mention_bot,
        allow_match_all,
    };

    if matcher.guest_mention_bot {
        if matcher.sender_kind == SignalSenderKind::BotOnly {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` cannot combine `match.guestMentionBot: true` with `senderKind: botOnly`"
            )));
        }
        if !isolation.is_guest() {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` sets `match.guestMentionBot: true` and MUST set `ceiling.isolation: \"guest\"`"
            )));
        }
    }

    if isolation.is_guest() {
        if dispatch != SignalDispatch::Wake {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` requires `dispatch: \"wake\"`"
            )));
        }
        if permission_mode != OwnerPermissionMode::Plan {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` requires `ceiling.permissionMode: \"plan\"`"
            )));
        }
        if workspace_access != SignalWorkspaceAccess::None || workspace.is_some() {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` forbids workspace access (`workspaceAccess` must be `none` and `workspace` must be unset)"
            )));
        }
        if !allow_read_only.is_empty() {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` forbids `ceiling.allowReadOnly`"
            )));
        }
        if reply_policy != SignalReplyPolicy::AlwaysReport {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` requires `ceiling.replyPolicy: \"alwaysReport\"` (guest sandbox disables `outbox_send`)"
            )));
        }
        if output_target != SignalOutputTarget::SourceThread {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` requires `ceiling.outputTarget: \"sourceThread\"`"
            )));
        }
        if playbook
            .as_ref()
            .and_then(|pb| pb.skill.as_deref())
            .is_some()
        {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{id}` with `ceiling.isolation: \"guest\"` forbids `playbook.skill` (use public `playbook.file` or `playbook.instructions`)"
            )));
        }
    } else if escalate_to_rule.is_some() {
        return Err(DaemonError::InvalidInput(format!(
            "signal rule `{id}` sets `ceiling.escalateToRule`, which is only permitted when `ceiling.isolation: \"guest\"`"
        )));
    }

    if dispatch == SignalDispatch::Wake
        && !matcher.has_positive_filter()
        && !matcher.allow_match_all
    {
        return Err(DaemonError::InvalidInput(format!(
            "signal rule `{id}` has empty match filter on dispatch=wake; add a match filter or set `allowMatchAll: true`"
        )));
    }

    Ok(SignalRule {
        id,
        enabled: raw.enabled,
        preset: preset_name,
        source,
        matcher,
        coalesce: SignalCoalesce {
            window_seconds,
            key_regex: key_regex_raw,
        },
        dispatch,
        forward_level,
        ceiling: SignalCeiling {
            isolation,
            permission_mode,
            workspace_access,
            workspace,
            extra_deny,
            extra_ask,
            allow_read_only,
            model,
            escalate_to_rule,
            reply_policy,
            output_target,
        },
        limits: SignalLimits {
            cooldown_seconds,
            max_wakes_per_day,
        },
        playbook,
        compiled: CompiledRuleRegexes {
            regex: compiled_regex,
            exclude_regex: compiled_exclude_regex,
            key_regex: compiled_key_regex,
        },
    })
}

fn validate_signal_model(raw: Option<String>, field: &str) -> Result<Option<String>, DaemonError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(DaemonError::InvalidInput(format!(
            "{field} must not be empty when specified"
        )));
    }
    if trimmed
        .chars()
        .any(|ch| ch.is_whitespace() || ch.is_control())
    {
        return Err(DaemonError::InvalidInput(format!(
            "{field} (`{trimmed}`) must not contain whitespace or control characters"
        )));
    }
    let Some((provider, model_id)) = trimmed.split_once('/') else {
        return Err(DaemonError::InvalidInput(format!(
            "{field} (`{trimmed}`) must use `<provider>/<model_id>` format"
        )));
    };
    if provider.is_empty() || model_id.is_empty() {
        return Err(DaemonError::InvalidInput(format!(
            "{field} (`{trimmed}`) must have non-empty `<provider>` and `<model_id>`"
        )));
    }
    Ok(Some(trimmed.to_owned()))
}

fn validate_cross_rule_references(rules: &[SignalRule]) -> Result<(), DaemonError> {
    for rule in rules {
        let Some(target_id) = rule.ceiling.escalate_to_rule.as_deref() else {
            continue;
        };
        if target_id == rule.id {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{}` `ceiling.escalateToRule` cannot reference itself",
                rule.id
            )));
        }
        let Some(target) = rules.iter().find(|candidate| candidate.id == target_id) else {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{}` `ceiling.escalateToRule` references unknown rule `{target_id}`",
                rule.id
            )));
        };
        if !target.enabled {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{}` `ceiling.escalateToRule` target `{target_id}` must be enabled",
                rule.id
            )));
        }
        if target.ceiling.isolation.is_guest() {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{}` `ceiling.escalateToRule` target `{target_id}` must not be a guest rule",
                rule.id
            )));
        }
        if target.dispatch != SignalDispatch::Wake {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{}` `ceiling.escalateToRule` target `{target_id}` must use `dispatch: \"wake\"`",
                rule.id
            )));
        }
        if target.ceiling.output_target != SignalOutputTarget::OwnerDm {
            return Err(DaemonError::InvalidInput(format!(
                "signal rule `{}` `ceiling.escalateToRule` target `{target_id}` must use `ceiling.outputTarget: \"ownerDm\"`",
                rule.id
            )));
        }
    }
    Ok(())
}

fn validate_rule_id(raw: &str) -> Result<String, DaemonError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DaemonError::InvalidInput(
            "signal rule `id` must not be empty".to_owned(),
        ));
    }
    if matches!(trimmed, "." | "..")
        || trimmed
            .chars()
            .any(|ch| ch.is_whitespace() || ch.is_control() || matches!(ch, '/' | '\\' | '\0'))
    {
        return Err(DaemonError::InvalidInput(format!(
            "signal rule `id` (`{trimmed}`) must not be `.` or `..` or contain whitespace, control characters, or path separators"
        )));
    }
    Ok(trimmed.to_owned())
}

fn validate_source(mut source: SignalSource, rule_id: &str) -> Result<SignalSource, DaemonError> {
    source.channel =
        require_non_empty_owned(&source.channel, &format!("rule `{rule_id}` source.channel"))?;
    source.conversation_id = require_non_empty_owned(
        &source.conversation_id,
        &format!("rule `{rule_id}` source.conversationId"),
    )?;
    source.label = source
        .label
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    Ok(source)
}

fn require_non_empty_owned(raw: &str, field: &str) -> Result<String, DaemonError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DaemonError::InvalidInput(format!(
            "{field} must not be empty"
        )));
    }
    Ok(trimmed.to_owned())
}

fn normalize_optional_non_empty(
    raw: Option<String>,
    field: &str,
) -> Result<Option<String>, DaemonError> {
    match raw {
        Some(value) => require_non_empty_owned(&value, field).map(Some),
        None => Ok(None),
    }
}

fn validate_non_empty_list(items: &[String], field: &str) -> Result<Vec<String>, DaemonError> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let trimmed = require_non_empty_owned(item, field)?;
        if !out.iter().any(|existing| existing == &trimmed) {
            out.push(trimmed);
        }
    }
    Ok(out)
}

fn validate_permission_rules(rules: &[String], field: &str) -> Result<Vec<String>, DaemonError> {
    let mut out = Vec::with_capacity(rules.len());
    for raw in rules {
        let trimmed = require_non_empty_owned(raw, field)?;
        if PermissionRule::parse(&trimmed).is_none() {
            return Err(DaemonError::InvalidInput(format!(
                "invalid permission rule `{trimmed}` in {field}"
            )));
        }
        if !out.iter().any(|existing| existing == &trimmed) {
            out.push(trimmed);
        }
    }
    Ok(out)
}

fn union_permission_rules(preset_rules: &[String], rule_rules: &[String]) -> Vec<String> {
    let mut out = Vec::with_capacity(preset_rules.len() + rule_rules.len());
    for rule in preset_rules.iter().chain(rule_rules.iter()) {
        if !out.iter().any(|existing| existing == rule) {
            out.push(rule.clone());
        }
    }
    out
}

fn validate_signal_allow_readonly_rules(
    rules: &[String],
    field: &str,
) -> Result<Vec<String>, DaemonError> {
    const FORBIDDEN_TOOLS_NORMALIZED: &[&str] = &[
        "write",
        "edit",
        "hashlineedit",
        "applypatch",
        "codemode",
        "schedule",
        "outboxsend",
        "wikinotesave",
        "workspaceenter",
        "spawnagent",
        "sendmessage",
        "followuptask",
        "checkpointsave",
        "interruptagent",
        "memory",
        "powershell",
    ];
    const FORBIDDEN_SHELL_EXECUTORS: &[&str] = &[
        "sh",
        "bash",
        "zsh",
        "dash",
        "fish",
        "ksh",
        "csh",
        "tcsh",
        "pwsh",
        "powershell",
        "cmd",
        "cmd.exe",
        "env",
        "exec",
        "eval",
        "xargs",
        "command",
        "builtin",
        "nohup",
        "time",
    ];

    let mut out = Vec::with_capacity(rules.len());
    for raw in rules {
        let trimmed = require_non_empty_owned(raw, field)?;
        let Some(parsed) = PermissionRule::parse(&trimmed) else {
            return Err(DaemonError::InvalidInput(format!(
                "invalid permission rule `{trimmed}` in {field}"
            )));
        };

        let tool_lower = parsed.tool_pattern.to_ascii_lowercase();
        let tool_normalized = tool_lower.replace(['_', '-'], "");
        if FORBIDDEN_TOOLS_NORMALIZED.contains(&tool_normalized.as_str()) {
            return Err(DaemonError::InvalidInput(format!(
                "tool `{}` is forbidden in {field} (`{trimmed}`); allowReadOnly only permits read-only tools",
                parsed.tool_pattern
            )));
        }

        if parsed.tool_pattern.contains('*') || parsed.tool_pattern.contains('?') {
            let valid_mcp_prefix = parsed
                .tool_pattern
                .strip_prefix("mcp__")
                .and_then(|rest| rest.split_once("__"))
                .is_some_and(|(server, _tool)| {
                    !server.is_empty() && !server.contains('*') && !server.contains('?')
                });
            if !valid_mcp_prefix {
                return Err(DaemonError::InvalidInput(format!(
                    "overly broad wildcard tool `{}` is forbidden in {field} (`{trimmed}`); specify a concrete tool or `mcp__<server>__*`",
                    parsed.tool_pattern
                )));
            }
        }

        if tool_lower == "bash" {
            let Some(spec) = parsed.specifier.as_deref().map(str::trim) else {
                return Err(DaemonError::InvalidInput(format!(
                    "`{trimmed}` in {field} must specify a concrete read-only command prefix (bare `{}` or `(*)` is forbidden)",
                    parsed.tool_pattern
                )));
            };
            if spec.is_empty() || spec.starts_with('*') || spec.starts_with('?') {
                return Err(DaemonError::InvalidInput(format!(
                    "`{trimmed}` in {field} must begin with a concrete command name (leading wildcards are forbidden)"
                )));
            }
            if has_unquoted_shell_compound_ops(spec)
                || has_command_substitution(spec)
                || strip_safe_dev_null_redirections(spec).is_none()
            {
                return Err(DaemonError::InvalidInput(format!(
                    "`{trimmed}` in {field} must not contain shell compound operators, command substitutions, comments, ANSI-C quoting, or redirections"
                )));
            }
            let raw_first = spec.split_whitespace().next().unwrap_or_default();
            if raw_first.contains(['\'', '"', '\\']) {
                return Err(DaemonError::InvalidInput(format!(
                    "`{trimmed}` in {field} must specify an unquoted, unescaped executable name (`{raw_first}`)"
                )));
            }
            let first_clean = raw_first.strip_suffix(":*").unwrap_or(raw_first);
            let exe_name = first_clean
                .rsplit(['/', '\\'])
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            if exe_name.is_empty()
                || exe_name.contains('*')
                || exe_name.contains('?')
                || exe_name.contains('=')
                || FORBIDDEN_SHELL_EXECUTORS.contains(&exe_name.as_str())
            {
                return Err(DaemonError::InvalidInput(format!(
                    "`{trimmed}` in {field} uses a forbidden or non-concrete executable `{raw_first}`"
                )));
            }
        }

        if !out.iter().any(|existing| existing == &trimmed) {
            out.push(trimmed);
        }
    }
    Ok(out)
}

fn normalize_playbook(
    pb: SignalPlaybook,
    field: &str,
) -> Result<Option<SignalPlaybook>, DaemonError> {
    let skill = pb
        .skill
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let file = match pb.file {
        Some(raw_file) => {
            let trimmed = raw_file.trim();
            if trimmed.is_empty() {
                None
            } else {
                validate_playbook_relative_path(trimmed, field)?;
                Some(trimmed.to_owned())
            }
        }
        None => None,
    };
    let instructions = pb
        .instructions
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let normalized = SignalPlaybook {
        skill,
        file,
        instructions,
    };
    Ok((!normalized.is_empty()).then_some(normalized))
}

fn validate_playbook_relative_path(raw: &str, field: &str) -> Result<(), DaemonError> {
    if raw.starts_with('/')
        || raw.starts_with('\\')
        || raw.ends_with('/')
        || raw.ends_with('\\')
        || raw.contains('\\')
        || raw.contains('\0')
    {
        return Err(DaemonError::InvalidInput(format!(
            "{field}.file `{raw}` must be a relative path without leading/trailing slashes or backslashes"
        )));
    }
    for segment in raw.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(DaemonError::InvalidInput(format!(
                "{field}.file `{raw}` must not contain empty, `.`, or `..` segments"
            )));
        }
    }
    Ok(())
}

fn compile_signal_regex(pattern: &str, field: &str) -> Result<Regex, DaemonError> {
    if pattern.is_empty() {
        return Err(DaemonError::InvalidInput(format!(
            "{field} must not be an empty regex pattern"
        )));
    }
    if pattern.len() > MAX_SIGNAL_REGEX_BYTES {
        return Err(DaemonError::InvalidInput(format!(
            "{field} exceeds maximum length of {MAX_SIGNAL_REGEX_BYTES} bytes (got {} bytes)",
            pattern.len()
        )));
    }
    RegexBuilder::new(pattern)
        .size_limit(10 * 1024 * 1024)
        .build()
        .map_err(|err| DaemonError::InvalidInput(format!("invalid regex in {field}: {err}")))
}

fn combine_signal_haystack(title: Option<&str>, body: &str) -> String {
    match title.map(str::trim).filter(|t| !t.is_empty()) {
        Some(t) => format!("{t}\n{body}"),
        None => body.to_owned(),
    }
}
