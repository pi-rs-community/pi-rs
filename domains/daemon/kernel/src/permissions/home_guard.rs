use std::path::{Component, Path, PathBuf};

use serde_json::Value;

use super::rules::{canonicalize_rule_tool_name, extract_file_paths};
use super::shell_classifier::{
    basename_of, extract_command_substitutions, is_env_assignment_token,
    is_safe_readonly_shell_command, is_tail_follow_flag, loose_shell_words,
    split_shell_outside_quotes, unwrap_command_program,
};
use crate::{DaemonHomeMemory, DaemonHomePathKind};

const MAX_SHELL_ANALYSIS_DEPTH: u8 = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ProtectedHomeTarget {
    Instructions,
    Playbooks,
    SignalsConfig,
    PersonalNotes,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ProtectedGuardScope {
    instructions: bool,
    playbooks: bool,
    signals_config: bool,
    personal_notes: bool,
}

impl ProtectedGuardScope {
    const INSTRUCTIONS_ONLY: Self = Self {
        instructions: true,
        playbooks: false,
        signals_config: false,
        personal_notes: false,
    };

    const fn background_wake(personal_notes_readonly: bool) -> Self {
        Self {
            instructions: true,
            playbooks: true,
            signals_config: true,
            personal_notes: personal_notes_readonly,
        }
    }
}

pub(super) fn is_structured_file_tool(tool: &str) -> bool {
    matches!(
        canonicalize_rule_tool_name(tool).as_str(),
        "read" | "write" | "edit" | "hashline_edit" | "apply_patch" | "grep" | "find" | "ls"
    )
}

pub(super) fn is_mutating_file_tool(tool: &str) -> bool {
    matches!(
        canonicalize_rule_tool_name(tool).as_str(),
        "write" | "edit" | "hashline_edit" | "apply_patch"
    )
}

pub(super) fn is_personal_notes_file_call(
    home: &DaemonHomeMemory,
    base_cwd: &Path,
    tool_name: &str,
    canonical_args: &Value,
) -> bool {
    if !is_structured_file_tool(tool_name) {
        return false;
    }
    let canonical = canonicalize_rule_tool_name(tool_name);
    let paths = extract_file_paths(canonical.as_str(), canonical_args);
    if paths.is_empty() {
        return matches!(canonical.as_str(), "grep" | "find" | "ls")
            && home.classify_tool_path(base_cwd, ".") == DaemonHomePathKind::PersonalNotes;
    }
    paths
        .iter()
        .all(|path| home.classify_tool_path(base_cwd, path) == DaemonHomePathKind::PersonalNotes)
}

pub(super) fn tool_mutates_daemon_instructions(
    home: &DaemonHomeMemory,
    base_cwd: &Path,
    tool_name: &str,
    canonical_args: &Value,
) -> bool {
    tool_mutates_protected_scope(
        home,
        base_cwd,
        tool_name,
        canonical_args,
        ProtectedGuardScope::INSTRUCTIONS_ONLY,
    )
    .is_some()
}

pub(super) fn tool_mutates_background_protected(
    home: &DaemonHomeMemory,
    base_cwd: &Path,
    tool_name: &str,
    canonical_args: &Value,
    personal_notes_readonly: bool,
) -> Option<ProtectedHomeTarget> {
    tool_mutates_protected_scope(
        home,
        base_cwd,
        tool_name,
        canonical_args,
        ProtectedGuardScope::background_wake(personal_notes_readonly),
    )
}

fn tool_mutates_protected_scope(
    home: &DaemonHomeMemory,
    base_cwd: &Path,
    tool_name: &str,
    canonical_args: &Value,
    scope: ProtectedGuardScope,
) -> Option<ProtectedHomeTarget> {
    let canonical = canonicalize_rule_tool_name(tool_name);
    match canonical.as_str() {
        "write" | "edit" | "hashline_edit" | "apply_patch" => {
            extract_file_paths(canonical.as_str(), canonical_args)
                .into_iter()
                .find_map(|path| {
                    candidate_matches_scope(Some((home, base_cwd)), None, &path, scope)
                })
        }
        "bash" | "powershell" => canonical_args
            .get("command")
            .and_then(Value::as_str)
            .and_then(|cmd| {
                shell_mutates_target_inner(
                    Some((home, base_cwd)),
                    canonical == "powershell",
                    cmd,
                    scope,
                    0,
                )
            }),
        _ => None,
    }
}

pub(super) fn tool_targets_instructions_md_stateless(
    tool_name: &str,
    canonical_args: &Value,
) -> bool {
    let canonical = canonicalize_rule_tool_name(tool_name);
    match canonical.as_str() {
        "write" | "edit" | "hashline_edit" | "apply_patch" => {
            extract_file_paths(canonical.as_str(), canonical_args)
                .into_iter()
                .any(|path| is_stateless_instructions_path(&path))
        }
        "bash" | "powershell" => canonical_args
            .get("command")
            .and_then(Value::as_str)
            .is_some_and(|cmd| {
                shell_mutates_target_inner(
                    None,
                    canonical == "powershell",
                    cmd,
                    ProtectedGuardScope::INSTRUCTIONS_ONLY,
                    0,
                )
                .is_some()
            }),
        _ => false,
    }
}

fn shell_mutates_target_inner(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    is_powershell: bool,
    cmd: &str,
    scope: ProtectedGuardScope,
    depth: u8,
) -> Option<ProtectedHomeTarget> {
    if depth > MAX_SHELL_ANALYSIS_DEPTH {
        return None;
    }
    if !is_powershell && is_safe_readonly_shell_command(cmd) {
        return None;
    }

    let mut current_cwd = home_ctx.map(|(_, base)| base.to_path_buf());
    for chain in split_shell_outside_quotes(cmd, &[";", "&&", "||", "\n"]) {
        if let Some(mutates) = paren_group_mutates_target(
            home_ctx,
            current_cwd.as_deref(),
            is_powershell,
            &chain,
            scope,
            depth,
        ) {
            if let Some(target) = mutates {
                return Some(target);
            }
            continue;
        }

        if let Some(target) = chain_or_stages_mutate_target(
            home_ctx,
            current_cwd.as_deref(),
            is_powershell,
            &chain,
            scope,
            depth,
        ) {
            return Some(target);
        }

        // Update persistent cwd for `cd` / `pushd` (including `{ cd dir; ...; }`) after
        // checking the chain's own redirections / substitutions.
        if let Some((home, _)) = home_ctx
            && let Some(ref mut cwd) = current_cwd
            && !chain.contains('|')
            && let Some(next_dir) = extract_cd_target(&chain)
            && let Some(resolved_dir) = resolve_cd_dir(home, cwd, &next_dir)
        {
            *cwd = resolved_dir;
        }
    }

    extract_command_substitutions(cmd)
        .into_iter()
        .find_map(|sub| shell_mutates_target_inner(home_ctx, false, &sub, scope, depth + 1))
}

fn paren_group_mutates_target(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    is_powershell: bool,
    segment: &str,
    scope: ProtectedGuardScope,
    depth: u8,
) -> Option<Option<ProtectedHomeTarget>> {
    let (inner, trailing) = extract_outer_paren_group(segment)?;
    if depth >= MAX_SHELL_ANALYSIS_DEPTH {
        return Some(None);
    }
    let sub_ctx = home_ctx.map(|(h, base)| (h, current_cwd.unwrap_or(base)));
    if let Some(target) =
        shell_mutates_target_inner(sub_ctx, is_powershell, inner, scope, depth + 1)
    {
        return Some(Some(target));
    }
    if !trailing.trim().is_empty()
        && let Some(target) = chain_or_stages_mutate_target(
            home_ctx,
            current_cwd,
            is_powershell,
            trailing,
            scope,
            depth + 1,
        )
    {
        return Some(Some(target));
    }
    Some(None)
}

fn chain_or_stages_mutate_target(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    is_powershell: bool,
    chain: &str,
    scope: ProtectedGuardScope,
    depth: u8,
) -> Option<ProtectedHomeTarget> {
    if depth > MAX_SHELL_ANALYSIS_DEPTH {
        return None;
    }
    let pipe_stages = split_shell_outside_quotes(chain, &["|"]);
    let chain_has_interpreter = pipe_stages.iter().any(|stage| {
        let words = clean_stage_words(stage);
        unwrap_command_program(&words)
            .is_some_and(|(prog, _)| is_interpreter_or_shell_program(prog))
    });

    for stage in &pipe_stages {
        if let Some(mutates) =
            paren_group_mutates_target(home_ctx, current_cwd, is_powershell, stage, scope, depth)
        {
            if let Some(target) = mutates {
                return Some(target);
            }
            continue;
        }

        let words = clean_stage_words(stage);
        let stage_cwd = resolve_stage_cwd(home_ctx, current_cwd, &words);
        let effective_cwd = stage_cwd.as_deref().or(current_cwd);

        for target in extract_output_redirection_targets(stage) {
            if let Some(hit) = candidate_matches_scope(home_ctx, effective_cwd, &target, scope) {
                return Some(hit);
            }
        }

        if chain_has_interpreter {
            if let Some(hit) = interpreter_chain_mutates_target(
                home_ctx,
                effective_cwd,
                chain,
                &pipe_stages,
                scope,
                depth,
            ) {
                return Some(hit);
            }
            continue;
        }

        if is_powershell {
            if !is_readonly_powershell_stage(stage)
                && let Some(hit) =
                    stage_or_chain_fragments_match(home_ctx, effective_cwd, stage, scope)
            {
                return Some(hit);
            }
            continue;
        }

        let Some((prog, args)) = unwrap_command_program(&words) else {
            continue;
        };
        if is_readonly_bash_stage(prog, args, stage) {
            continue;
        }
        if matches!(prog, "cp" | "install") {
            if let Some(hit) =
                copy_like_stage_targets_protected(prog, home_ctx, effective_cwd, args, scope)
            {
                return Some(hit);
            }
            continue;
        }
        if matches!(prog, "mv" | "rsync" | "ln") {
            if let Some(hit) =
                copy_like_stage_targets_protected(prog, home_ctx, effective_cwd, args, scope)
                    .or_else(|| {
                        stage_or_chain_fragments_match(home_ctx, effective_cwd, stage, scope)
                    })
            {
                return Some(hit);
            }
            continue;
        }
        if prog == "sed"
            && let Some(hit) = sed_stage_targets_protected(home_ctx, effective_cwd, args, scope)
        {
            return Some(hit);
        }
        if let Some(hit) = stage_or_chain_fragments_match(home_ctx, effective_cwd, stage, scope) {
            return Some(hit);
        }
    }

    None
}

fn interpreter_chain_mutates_target(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    chain: &str,
    pipe_stages: &[String],
    scope: ProtectedGuardScope,
    depth: u8,
) -> Option<ProtectedHomeTarget> {
    if let Some(hit) = stage_or_chain_fragments_match(home_ctx, current_cwd, chain, scope) {
        return Some(hit);
    }
    let home_dir_mentioned = match (home_ctx, current_cwd) {
        (Some((home, base_cwd)), _) => {
            let cwd = current_cwd.unwrap_or(base_cwd);
            split_chain_fragments(chain).any(|frag| {
                !frag.is_empty() && dir_is_daemon_home(Some((home, base_cwd)), Some(cwd), frag)
            })
        }
        _ => false,
    };
    if home_dir_mentioned {
        for frag in split_chain_fragments(chain) {
            if scope.instructions && is_stateless_instructions_path(frag) {
                return Some(ProtectedHomeTarget::Instructions);
            }
            if scope.playbooks && is_stateless_playbooks_fragment(frag) {
                return Some(ProtectedHomeTarget::Playbooks);
            }
            if scope.personal_notes && is_stateless_personal_notes_fragment(frag) {
                return Some(ProtectedHomeTarget::PersonalNotes);
            }
        }
    }
    if scope.signals_config
        && let Some((home, base_cwd)) = home_ctx
    {
        let cwd = current_cwd.unwrap_or(base_cwd);
        let agent_dir_mentioned = split_chain_fragments(chain).any(|frag| {
            !frag.is_empty() && dir_is_agent_dir(Some((home, base_cwd)), Some(cwd), frag)
        });
        if agent_dir_mentioned
            && split_chain_fragments(chain).any(|frag| is_stateless_basename(frag, "signals.json"))
        {
            return Some(ProtectedHomeTarget::SignalsConfig);
        }
    }
    for stage in pipe_stages {
        let words = clean_stage_words(stage);
        let stage_cwd = resolve_stage_cwd(home_ctx, current_cwd, &words);
        let effective_cwd = stage_cwd.as_deref().or(current_cwd);
        let Some((prog, args)) = unwrap_command_program(&words) else {
            continue;
        };
        if matches!(
            prog.to_ascii_lowercase().as_str(),
            "sh" | "bash" | "zsh" | "dash" | "ksh" | "ash" | "fish"
        ) {
            for idx in 0..args.len() {
                if (args[idx] == "-c"
                    || (args[idx].starts_with('-')
                        && !args[idx].starts_with("--")
                        && args[idx].contains('c')))
                    && let Some(script) = args.get(idx + 1)
                {
                    let scoped_ctx = home_ctx.map(|(h, base)| (h, effective_cwd.unwrap_or(base)));
                    if let Some(hit) =
                        shell_mutates_target_inner(scoped_ctx, false, script, scope, depth + 1)
                    {
                        return Some(hit);
                    }
                }
            }
        } else if prog.eq_ignore_ascii_case("eval") && !args.is_empty() {
            let joined = args.join(" ");
            let scoped_ctx = home_ctx.map(|(h, base)| (h, effective_cwd.unwrap_or(base)));
            if let Some(hit) =
                shell_mutates_target_inner(scoped_ctx, false, &joined, scope, depth + 1)
            {
                return Some(hit);
            }
        }
    }
    None
}

fn split_chain_fragments(text: &str) -> impl Iterator<Item = &str> {
    text.split(|ch: char| {
        ch.is_whitespace()
            || matches!(
                ch,
                '\'' | '"'
                    | '('
                    | ')'
                    | '['
                    | ']'
                    | '{'
                    | '}'
                    | ','
                    | ';'
                    | '='
                    | '<'
                    | '>'
                    | '|'
                    | '&'
                    | '`'
            )
    })
}

fn candidate_matches_scope(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    candidate: &str,
    scope: ProtectedGuardScope,
) -> Option<ProtectedHomeTarget> {
    match home_ctx {
        Some((home, base_cwd)) => {
            let cwd = current_cwd.unwrap_or(base_cwd);
            let check_in_dir = |dir: &Path| -> Option<ProtectedHomeTarget> {
                match home.classify_tool_path(dir, candidate) {
                    DaemonHomePathKind::Instructions if scope.instructions => {
                        Some(ProtectedHomeTarget::Instructions)
                    }
                    DaemonHomePathKind::Playbooks if scope.playbooks => {
                        Some(ProtectedHomeTarget::Playbooks)
                    }
                    DaemonHomePathKind::PersonalNotes if scope.personal_notes => {
                        Some(ProtectedHomeTarget::PersonalNotes)
                    }
                    _ => (scope.signals_config && home.is_signals_config_tool_path(dir, candidate))
                        .then_some(ProtectedHomeTarget::SignalsConfig),
                }
            };
            check_in_dir(cwd)
                .or_else(|| (cwd != base_cwd).then(|| check_in_dir(base_cwd)).flatten())
        }
        None => (scope.instructions && is_stateless_instructions_path(candidate))
            .then_some(ProtectedHomeTarget::Instructions),
    }
}

fn is_stateless_basename(raw: &str, expected_basename: &str) -> bool {
    let trimmed = raw
        .trim()
        .trim_matches(['\'', '"'])
        .trim_start_matches('@')
        .trim();
    if trimmed.is_empty() {
        return false;
    }
    let normalized = trimmed.replace('\\', "/");
    let stripped = normalized.trim_end_matches('/');
    basename_of(stripped).eq_ignore_ascii_case(expected_basename)
}

fn is_stateless_instructions_path(raw: &str) -> bool {
    is_stateless_basename(raw, "instructions.md")
}

fn is_stateless_playbooks_fragment(raw: &str) -> bool {
    let normalized = raw
        .trim()
        .trim_matches(['\'', '"'])
        .trim_start_matches('@')
        .trim()
        .replace('\\', "/");
    let lower = normalized.trim_matches('/').to_ascii_lowercase();
    lower == "playbooks"
        || lower.starts_with("playbooks/")
        || lower.contains("/playbooks/")
        || lower.ends_with("/playbooks")
}

fn is_stateless_personal_notes_fragment(raw: &str) -> bool {
    if is_stateless_basename(raw, "index.md") {
        return true;
    }
    let normalized = raw
        .trim()
        .trim_matches(['\'', '"'])
        .trim_start_matches('@')
        .trim()
        .replace('\\', "/");
    let lower = normalized.trim_matches('/').to_ascii_lowercase();
    lower == "notes"
        || lower.starts_with("notes/")
        || lower.contains("/notes/")
        || lower.ends_with("/notes")
}

fn stage_or_chain_fragments_match(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    text: &str,
    scope: ProtectedGuardScope,
) -> Option<ProtectedHomeTarget> {
    for fragment in split_chain_fragments(text) {
        if !fragment.is_empty()
            && let Some(hit) = candidate_matches_scope(home_ctx, current_cwd, fragment, scope)
        {
            return Some(hit);
        }
    }
    None
}

fn is_interpreter_or_shell_program(prog: &str) -> bool {
    let lower = prog.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "sh" | "bash"
            | "zsh"
            | "dash"
            | "ksh"
            | "ash"
            | "fish"
            | "pwsh"
            | "powershell"
            | "python"
            | "python2"
            | "python3"
            | "node"
            | "nodejs"
            | "deno"
            | "bun"
            | "ruby"
            | "perl"
            | "php"
            | "lua"
            | "awk"
            | "gawk"
            | "nawk"
            | "eval"
            | "xargs"
    ) || lower.starts_with("python3.")
}

fn is_readonly_bash_stage(prog: &str, args: &[String], stage: &str) -> bool {
    if !extract_output_redirection_targets(stage).is_empty()
        || super::shell_classifier::has_command_substitution(stage)
    {
        return false;
    }
    match prog {
        "cat" | "head" | "grep" | "ls" | "wc" | "stat" | "file" | "md5" | "sha256sum"
        | "shasum" | "diff" | "cmp" | "pwd" | "echo" | "printf" => true,
        "tail" => !args.iter().any(|arg| is_tail_follow_flag(arg)),
        "rg" => !args.iter().any(|arg| {
            arg == "--pre"
                || arg.starts_with("--pre=")
                || arg == "--pre-glob"
                || arg.starts_with("--pre-glob=")
                || arg == "--hostname-bin"
                || arg.starts_with("--hostname-bin=")
        }),
        _ => false,
    }
}

fn sed_stage_targets_protected(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    args: &[String],
    scope: ProtectedGuardScope,
) -> Option<ProtectedHomeTarget> {
    args.iter().find_map(|arg| {
        arg.split([';', '\n']).find_map(|cmd_part| {
            let trimmed = cmd_part.trim();
            trimmed.match_indices(['w', 'W']).find_map(|(pos, _)| {
                let after = trimmed[pos + 1..].trim();
                (!after.is_empty())
                    .then(|| candidate_matches_scope(home_ctx, current_cwd, after, scope))
                    .flatten()
            })
        })
    })
}

fn is_readonly_powershell_stage(stage: &str) -> bool {
    if !extract_output_redirection_targets(stage).is_empty() {
        return false;
    }
    let words = loose_shell_words(stage);
    let Some(first) = words.first() else {
        return false;
    };
    matches!(
        first.to_ascii_lowercase().as_str(),
        "get-content"
            | "gc"
            | "type"
            | "select-string"
            | "sls"
            | "get-item"
            | "gi"
            | "get-childitem"
            | "gci"
            | "test-path"
            | "measure-object"
    )
}

fn copy_like_stage_targets_protected(
    prog: &str,
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    args: &[String],
    scope: ProtectedGuardScope,
) -> Option<ProtectedHomeTarget> {
    let supports_dash_t_dir = prog != "rsync";
    let mut non_flags = Vec::new();
    let mut target_dirs = Vec::new();
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if supports_dash_t_dir && (arg == "-t" || arg == "--target-directory") {
            if let Some(dir) = iter.next() {
                target_dirs.push(dir.as_str());
            }
        } else if let Some(dir) = arg.strip_prefix("--target-directory=") {
            target_dirs.push(dir);
        } else if supports_dash_t_dir
            && let Some(dir) = arg.strip_prefix("-t")
            && !dir.is_empty()
        {
            target_dirs.push(dir);
        } else if !arg.starts_with('-') {
            non_flags.push(arg.as_str());
        }
    }
    let check_dir_overwrite = |dst: &str, srcs: &[&str]| -> Option<ProtectedHomeTarget> {
        if let Some(hit) = candidate_matches_scope(home_ctx, current_cwd, dst, scope) {
            return Some(hit);
        }
        if dir_is_daemon_home(home_ctx, current_cwd, dst) {
            if scope.instructions && srcs.iter().any(|s| is_stateless_instructions_path(s)) {
                return Some(ProtectedHomeTarget::Instructions);
            }
            if scope.playbooks && srcs.iter().any(|s| is_stateless_playbooks_fragment(s)) {
                return Some(ProtectedHomeTarget::Playbooks);
            }
            if scope.personal_notes && srcs.iter().any(|s| is_stateless_personal_notes_fragment(s))
            {
                return Some(ProtectedHomeTarget::PersonalNotes);
            }
        }
        if scope.signals_config
            && dir_is_agent_dir(home_ctx, current_cwd, dst)
            && srcs
                .iter()
                .any(|s| is_stateless_basename(s, "signals.json"))
        {
            return Some(ProtectedHomeTarget::SignalsConfig);
        }
        None
    };

    if let Some(hit) = target_dirs
        .iter()
        .find_map(|dir| check_dir_overwrite(dir, &non_flags))
    {
        return Some(hit);
    }
    let (&dst, srcs) = non_flags.split_last()?;
    check_dir_overwrite(dst, srcs)
}

fn dir_is_daemon_home(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    dir: &str,
) -> bool {
    let Some((home, base_cwd)) = home_ctx else {
        return false;
    };
    let cwd = current_cwd.unwrap_or(base_cwd);
    home.resolve_tool_physical_path(cwd, dir).is_some_and(|p| {
        p == home.home_dir() || std::fs::canonicalize(home.home_dir()).ok().as_ref() == Some(&p)
    })
}

fn dir_is_agent_dir(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    dir: &str,
) -> bool {
    let Some((home, base_cwd)) = home_ctx else {
        return false;
    };
    let Some(agent_dir) = home.canonical_agent_dir() else {
        return false;
    };
    let cwd = current_cwd.unwrap_or(base_cwd);
    home.resolve_tool_physical_path(cwd, dir)
        .is_some_and(|p| p == agent_dir)
}

fn clean_stage_words(stage: &str) -> Vec<String> {
    let mut words = loose_shell_words(stage);
    while words
        .first()
        .is_some_and(|w| matches!(w.as_str(), "{" | "("))
    {
        words.remove(0);
    }
    while words
        .last()
        .is_some_and(|w| matches!(w.as_str(), "}" | ")" | ";"))
    {
        words.pop();
    }
    if let Some(first) = words.first_mut()
        && let Some(stripped) = first.strip_prefix('{')
        && !stripped.contains(['}', ','])
    {
        *first = stripped.to_owned();
    }
    words
}

fn extract_outer_paren_group(input: &str) -> Option<(&str, &str)> {
    let trimmed = input.trim_start();
    let trimmed = trimmed
        .strip_prefix('{')
        .map(str::trim_start)
        .unwrap_or(trimmed);
    if !trimmed.starts_with('(') {
        return None;
    }
    let bytes = trimmed.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut idx = 0usize;
    while idx < bytes.len() {
        let ch = bytes[idx];
        if in_single {
            if ch == b'\'' {
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_double {
            if ch == b'\\' {
                idx = (idx + 2).min(bytes.len());
                continue;
            }
            if ch == b'"' {
                in_double = false;
            }
            idx += 1;
            continue;
        }
        match ch {
            b'\'' => {
                in_single = true;
                idx += 1;
            }
            b'"' => {
                in_double = true;
                idx += 1;
            }
            b'\\' => {
                idx = (idx + 2).min(bytes.len());
            }
            b'(' => {
                depth += 1;
                idx += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    let inner = trimmed[1..idx].trim();
                    let trailing = trimmed[idx + 1..].trim();
                    return Some((inner, trailing));
                }
                idx += 1;
            }
            _ => idx += 1,
        }
    }
    None
}

fn extract_env_chdir(words: &[String]) -> Option<String> {
    let mut idx = 0;
    while idx < words.len() {
        let token = words[idx].as_str();
        if is_env_assignment_token(token) {
            idx += 1;
            continue;
        }
        match basename_of(token) {
            "command" | "builtin" | "exec" | "nohup" | "time" => {
                idx += 1;
                while idx < words.len() && words[idx].starts_with('-') {
                    idx += 1;
                }
            }
            "env" => {
                idx += 1;
                let mut found = None;
                while idx < words.len() {
                    let arg = words[idx].as_str();
                    if arg == "-C" || arg == "--chdir" {
                        if let Some(dir) = words.get(idx + 1) {
                            found = Some(dir.clone());
                        }
                        idx += 2;
                    } else if let Some(dir) = arg.strip_prefix("--chdir=") {
                        found = Some(dir.to_owned());
                        idx += 1;
                    } else if let Some(dir) = arg.strip_prefix("-C")
                        && !dir.is_empty()
                    {
                        found = Some(dir.to_owned());
                        idx += 1;
                    } else if arg == "-u" || arg == "--unset" || arg == "-S" {
                        idx += 2;
                    } else if arg.starts_with('-') || is_env_assignment_token(arg) {
                        idx += 1;
                    } else {
                        break;
                    }
                }
                return found;
            }
            _ => return None,
        }
    }
    None
}

fn resolve_stage_cwd(
    home_ctx: Option<(&DaemonHomeMemory, &Path)>,
    current_cwd: Option<&Path>,
    words: &[String],
) -> Option<PathBuf> {
    let (home, base_cwd) = home_ctx?;
    let effective_base = current_cwd.unwrap_or(base_cwd);
    if let Some(dir) = extract_env_chdir(words)
        && let Some(resolved) = resolve_cd_dir(home, effective_base, &dir)
    {
        return Some(resolved);
    }
    Some(effective_base.to_path_buf())
}

fn extract_cd_target(chain: &str) -> Option<String> {
    let words = clean_stage_words(chain);
    let (prog, args) = unwrap_command_program(&words)?;
    if !matches!(prog, "cd" | "pushd") {
        return None;
    }
    args.iter()
        .rfind(|a| !a.starts_with('-') && !(prog == "pushd" && a.starts_with('+')))
        .cloned()
}

fn resolve_cd_dir(home: &DaemonHomeMemory, cwd: &Path, target: &str) -> Option<PathBuf> {
    let trimmed = target.trim();
    if trimmed.is_empty() || trimmed == "-" {
        return None;
    }
    if let Some(resolved) = home.resolve_tool_physical_path(cwd, trimmed) {
        return Some(resolved);
    }
    let candidate = Path::new(trimmed);
    let joined = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        cwd.join(candidate)
    };
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                let _ = out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    Some(std::fs::canonicalize(&out).unwrap_or(out))
}

fn extract_output_redirection_targets(stage: &str) -> Vec<String> {
    let bytes = stage.as_bytes();
    let mut targets = Vec::new();
    let mut in_single = false;
    let mut in_double = false;
    let mut idx = 0;
    while idx < bytes.len() {
        let ch = bytes[idx];
        if in_single {
            if ch == b'\'' {
                in_single = false;
            }
            idx += 1;
            continue;
        }
        if in_double {
            if ch == b'\\' {
                idx = (idx + 2).min(bytes.len());
                continue;
            }
            if ch == b'"' {
                in_double = false;
            }
            idx += 1;
            continue;
        }
        match ch {
            b'\'' => {
                in_single = true;
                idx += 1;
            }
            b'"' => {
                in_double = true;
                idx += 1;
            }
            b'\\' => {
                idx = (idx + 2).min(bytes.len());
            }
            b'>' => {
                idx += 1;
                let mut had_modifier = false;
                if idx < bytes.len() && matches!(bytes[idx], b'>' | b'|') {
                    had_modifier = true;
                    idx += 1;
                }
                if !had_modifier && idx < bytes.len() && bytes[idx] == b'&' {
                    let after_amp = idx + 1;
                    let mut p = after_amp;
                    while p < bytes.len() && bytes[p].is_ascii_whitespace() {
                        p += 1;
                    }
                    let is_boundary = |pos: usize| {
                        pos == bytes.len()
                            || bytes[pos].is_ascii_whitespace()
                            || matches!(bytes[pos], b';' | b'|' | b'&' | b'>' | b'<' | b')')
                    };
                    let fd_end = if p < bytes.len() && bytes[p] == b'-' && is_boundary(p + 1) {
                        Some(p + 1)
                    } else if p < bytes.len() && bytes[p].is_ascii_digit() {
                        let mut q = p;
                        while q < bytes.len() && bytes[q].is_ascii_digit() {
                            q += 1;
                        }
                        is_boundary(q).then_some(q)
                    } else {
                        None
                    };
                    if let Some(end) = fd_end {
                        idx = end;
                        continue;
                    }
                    idx = after_amp;
                }
                while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
                    idx += 1;
                }
                let word_start = idx;
                let mut w_single = false;
                let mut w_double = false;
                while idx < bytes.len() {
                    let b = bytes[idx];
                    if w_single {
                        if b == b'\'' {
                            w_single = false;
                        }
                        idx += 1;
                    } else if w_double {
                        if b == b'\\' {
                            idx = (idx + 2).min(bytes.len());
                            continue;
                        }
                        if b == b'"' {
                            w_double = false;
                        }
                        idx += 1;
                    } else if b.is_ascii_whitespace()
                        || matches!(b, b';' | b'|' | b'&' | b'>' | b'<')
                    {
                        break;
                    } else if b == b'\'' {
                        w_single = true;
                        idx += 1;
                    } else if b == b'"' {
                        w_double = true;
                        idx += 1;
                    } else if b == b'\\' {
                        idx = (idx + 2).min(bytes.len());
                    } else {
                        idx += 1;
                    }
                }
                if idx > word_start {
                    let raw_word = &stage[word_start..idx];
                    if let Some(parsed) = loose_shell_words(raw_word).into_iter().next()
                        && parsed != "/dev/null"
                    {
                        targets.push(parsed);
                    }
                }
            }
            _ => idx += 1,
        }
    }
    targets
}
