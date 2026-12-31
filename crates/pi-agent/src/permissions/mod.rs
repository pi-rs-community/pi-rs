//! Shared declarative permission policy, risk detection, single-pass `ShellLexer`,
//! shell classification, and online async interactive approval gating for `pi-rs`.

pub mod interactive;
pub mod policy;
pub mod risk;
pub mod rules;
pub mod shell_classifier;
pub mod shell_lexer;

pub use interactive::{
    INTERACTIVE_PERMISSION_GATE_PLUGIN_ID, InteractiveApprovalDecision, InteractiveApprovalPrompt,
    InteractiveApprovalRequest, InteractiveApprovalRisk, InteractivePermissionController,
    InteractivePermissionGate, InteractiveRuleStore,
};
pub use policy::{PermissionDecision, PermissionExecutionTarget, PermissionPolicy};
pub use risk::{
    DeterministicPolicyOutcome, InteractivePolicyEvaluator, PolicyDecision,
    detect_builtin_high_risk, detect_builtin_high_risk_with_profile, finalize_ask,
    find_protected_daemon_config_mention, intersect_permission_mode,
    is_protected_daemon_config_path, is_sensitive_credential_path, pascal_case_rule_name,
    suggest_allow_rule, suggest_allow_rule_with_profile, summarize_snippet,
};
pub use rules::{
    AutoClassifierConfig, CompiledPermissionRules, DEFAULT_AUTO_CLASSIFIER_TIMEOUT_MS,
    OwnerPermissionMode, PermissionConfig, PermissionRule, PermissionRuleBucket,
    PermissionRuleCounts, PermissionRuleSet, canonical_args_hash, canonical_args_hash_str,
    canonical_json_string, canonicalize_rule_tool_name, extract_file_paths, extract_home_from_env,
    match_allow_rules, match_allow_rules_with_home, match_restrict_rules,
    match_restrict_rules_with_home, normalize_path_for_match, wildcard_match,
};
pub use shell_classifier::{
    has_command_substitution, has_unquoted_shell_compound_ops, is_safe_readonly_shell_command,
};
pub use shell_lexer::{ShellLexError, ShellLexer, ShellOperator, ShellToken};
