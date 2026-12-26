//! Shared declarative permission policy, risk detection, shell classification,
//! and online async interactive approval gating for `pi-rs` (CLI, TUI, RPC,
//! `--print`, and `pi-daemon`).

pub mod interactive;
pub mod risk;
pub mod rules;
pub mod shell_classifier;

pub use interactive::{
    INTERACTIVE_PERMISSION_GATE_PLUGIN_ID, InteractiveApprovalDecision, InteractiveApprovalPrompt,
    InteractiveApprovalRequest, InteractiveApprovalRisk, InteractivePermissionController,
    InteractivePermissionGate, InteractiveRuleStore,
};
pub use risk::{
    DeterministicPolicyOutcome, InteractivePolicyEvaluator, PolicyDecision,
    detect_builtin_high_risk, finalize_ask, find_protected_daemon_config_mention,
    intersect_permission_mode, is_core_readonly_builtin, is_mutating_file_tool,
    is_owner_always_allowed_builtin, is_owner_readonly_first_party_builtin,
    is_protected_daemon_config_path, is_sensitive_credential_path, suggest_allow_rule,
    summarize_snippet,
};
pub use rules::{
    AutoClassifierConfig, CompiledPermissionRules, DEFAULT_AUTO_CLASSIFIER_TIMEOUT_MS,
    OwnerPermissionMode, PermissionConfig, PermissionRule, PermissionRuleBucket,
    PermissionRuleCounts, PermissionRuleSet, canonical_args_hash, canonical_args_hash_str,
    canonical_json_string, canonicalize_rule_tool_name, extract_file_paths, match_allow_rules,
    match_restrict_rules, normalize_path_for_match, wildcard_match,
};
pub use shell_classifier::is_safe_readonly_shell_command;
