use super::rules::wildcard_match;
use super::shell_lexer::{ShellLexer, ShellOperator, ShellToken};

/// Maximum number of `&&`-chained read-only commands permitted in a single shell invocation.
const MAX_READONLY_CHAIN_SEGMENTS: usize = 8;

/// Fail-closed static classifier for single or `&&`-chained read-only diagnostic shell commands.
///
/// Powered by the single-pass [`ShellLexer`] (including ANSI-C `$'...'` quoting parity).
/// Allows `&&`-chained sequences only when every segment independently passes single-command
/// read-only validation (bounded to 8 segments). Rejects single `&`, `&&&`, `;`, pipes, `||`,
/// non-`/dev/null` redirections, subshells, process substitutions, command/variable expansions,
/// leading environment assignments, path-qualified binaries, and mutating/spawning/blocking flags.
pub fn is_safe_readonly_shell_command(cmd: &str) -> bool {
    let Ok(tokens) = ShellLexer::tokenize(cmd) else {
        return false;
    };
    if tokens.is_empty() {
        return false;
    }

    let mut segments: Vec<Vec<&ShellToken>> = Vec::new();
    let mut current: Vec<&ShellToken> = Vec::new();

    for token in &tokens {
        match token {
            ShellToken::Operator {
                op: ShellOperator::AndIf,
                ..
            } => {
                if current.is_empty() {
                    return false;
                }
                segments.push(std::mem::take(&mut current));
                if segments.len() >= MAX_READONLY_CHAIN_SEGMENTS {
                    return false;
                }
            }
            ShellToken::Word { .. } | ShellToken::SafeNullRedirect { .. } => {
                current.push(token);
            }
            // Reject comments, non-/dev/null redirections, subshells, process substitutions,
            // and any other operator (`||`, `|`, `;`, `&`, `\n`).
            _ => return false,
        }
    }
    if current.is_empty() {
        return false;
    }
    segments.push(current);

    segments
        .into_iter()
        .all(|seg| is_safe_readonly_token_segment(&seg))
}

pub fn matches_allowlisted_build_command(cmd: &str, allowlist: &[String]) -> bool {
    let Some(cmd_tokens) = tokenize_simple_shell_words(cmd) else {
        return false;
    };
    if cmd_tokens.is_empty() || cmd_tokens[0].contains('=') {
        return false;
    }

    allowlist.iter().any(|allowed| {
        tokenize_simple_shell_words(allowed).is_some_and(|allowed_tokens| {
            !allowed_tokens.is_empty()
                && !allowed_tokens[0].contains('=')
                && allowed_tokens == cmd_tokens
        })
    })
}

pub fn suggest_safe_bash_allow_rule(cmd: &str) -> Option<String> {
    let cleaned = strip_safe_dev_null_redirections(cmd)?;
    let tokens = tokenize_simple_shell_words(&cleaned)?;
    let (program, args) = tokens.split_first()?;
    if program.is_empty()
        || program.contains('=')
        || program.contains('/')
        || program.contains('\\')
        || program.contains(['(', ')', '*'])
    {
        return None;
    }

    if matches!(
        program.as_str(),
        "cargo"
            | "git"
            | "npm"
            | "pnpm"
            | "yarn"
            | "bun"
            | "go"
            | "docker"
            | "gh"
            | "rustup"
            | "uv"
            | "pip"
            | "pip3"
            | "brew"
            | "mise"
            | "just"
            | "make"
    ) {
        let sub = args
            .iter()
            .find(|arg| !arg.starts_with('-'))
            .map(String::as_str)?;
        if sub.is_empty() || sub.contains(['/', '\\', '(', ')', '*', ' ', '\t']) {
            return None;
        }
        if (program == "git" && matches!(sub, "push" | "reset" | "clean"))
            || matches!(sub, "publish" | "delete" | "destroy" | "merge")
        {
            return None;
        }
        return Some(format!("Bash({program} {sub} *)"));
    }

    if matches!(
        program.as_str(),
        "pytest"
            | "vitest"
            | "jest"
            | "eslint"
            | "prettier"
            | "tsc"
            | "ruff"
            | "mypy"
            | "curl"
            | "jq"
            | "rg"
            | "find"
            | "ls"
            | "cat"
            | "head"
            | "tail"
            | "wc"
            | "grep"
            | "diff"
            | "tree"
            | "mkdir"
            | "touch"
            | "cp"
            | "mv"
    ) {
        return if args.is_empty() {
            Some(format!("Bash({program})"))
        } else {
            Some(format!("Bash({program} *)"))
        };
    }

    None
}

pub fn extract_git_subcommand(args: &[String]) -> Option<(&str, &[String])> {
    let mut idx = 0;
    while idx < args.len() {
        match args[idx].as_str() {
            "-C" | "-c" | "--git-dir" | "--work-tree" | "--namespace" | "--config-env" => {
                idx += 2;
            }
            flag if flag.starts_with('-') => {
                idx += 1;
            }
            sub => return Some((sub, &args[idx + 1..])),
        }
    }
    None
}

pub fn unwrap_command_program(words: &[String]) -> Option<(&str, &[String])> {
    let mut idx = 0;
    while idx < words.len() {
        let token = words[idx].as_str();
        if is_env_assignment_token(token) {
            idx += 1;
            continue;
        }
        let base = basename_of(token);
        match base {
            "command" | "builtin" | "exec" | "nohup" | "time" => {
                idx += 1;
                while idx < words.len() && words[idx].starts_with('-') {
                    idx += 1;
                }
            }
            "env" => {
                idx += 1;
                while idx < words.len() {
                    if matches!(
                        words[idx].as_str(),
                        "-u" | "--unset" | "-C" | "--chdir" | "-S"
                    ) {
                        idx += 2;
                    } else if words[idx].starts_with('-') || is_env_assignment_token(&words[idx]) {
                        idx += 1;
                    } else {
                        break;
                    }
                }
            }
            _ => return Some((base, &words[idx + 1..])),
        }
    }
    None
}

pub fn is_env_assignment_token(token: &str) -> bool {
    let Some((key, _)) = token.split_once('=') else {
        return false;
    };
    !key.is_empty()
        && key
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        && !key.as_bytes()[0].is_ascii_digit()
}

pub fn basename_of(path: &str) -> &str {
    path.rsplit(['/', '\\']).next().unwrap_or(path)
}

pub fn bash_matches_restrict_pattern(cmd: &str, pattern: &str) -> bool {
    let trimmed = cmd.trim();
    if bash_single_matches_pattern(trimmed, pattern) {
        return true;
    }
    extract_shell_segments(trimmed)
        .into_iter()
        .any(|seg| bash_single_matches_pattern(&seg, pattern))
}

pub fn bash_matches_allow_pattern(cmd: &str, pattern: &str) -> bool {
    let pattern_has_compound = has_unquoted_shell_compound_ops(pattern);
    if pattern_has_compound {
        return bash_single_matches_pattern(cmd.trim(), pattern);
    }

    let Some(cleaned) = strip_safe_dev_null_redirections(cmd) else {
        return false;
    };
    if has_unquoted_shell_compound_ops(&cleaned) || has_command_substitution(&cleaned) {
        return false;
    }
    bash_single_matches_pattern(cleaned.trim(), pattern)
}

fn bash_single_matches_pattern(cmd: &str, pattern: &str) -> bool {
    let cmd = cmd.trim();
    let pat = pattern.trim();
    if cmd.is_empty() || pat.is_empty() {
        return false;
    }
    if let Some(prefix) = pat.strip_suffix(":*") {
        let prefix = prefix.trim_end();
        return matches_word_boundary_prefix(cmd, prefix);
    }
    if let Some(prefix) = pat.strip_suffix(" *")
        && !prefix.contains('*')
        && !prefix.contains('?')
    {
        return matches_word_boundary_prefix(cmd, prefix.trim_end());
    }
    wildcard_match(pat, cmd)
}

fn matches_word_boundary_prefix(text: &str, prefix: &str) -> bool {
    if prefix.is_empty() {
        return true;
    }
    if text == prefix {
        return true;
    }
    text.strip_prefix(prefix)
        .is_some_and(|rest| rest.starts_with(char::is_whitespace))
}

/// Returns `true` if `cmd` has any unquoted shell compound operator, redirection, comment,
/// subshell, command/process substitution, or malformed quote/escape.
pub fn has_unquoted_shell_compound_ops(cmd: &str) -> bool {
    let Ok(tokens) = ShellLexer::tokenize(cmd) else {
        return true;
    };
    tokens.iter().any(|token| match token {
        ShellToken::Word { substitutions, .. } => !substitutions.is_empty(),
        ShellToken::Operator { .. }
        | ShellToken::Redirect { .. }
        | ShellToken::SafeNullRedirect { .. }
        | ShellToken::Subshell { .. }
        | ShellToken::ProcessSub { .. }
        | ShellToken::Comment { .. } => true,
    })
}

/// Returns `true` if `cmd` contains any `$(...)`, `` `...` ``, `<(...)`, or `>(...)` substitution.
pub fn has_command_substitution(cmd: &str) -> bool {
    !extract_command_substitutions(cmd).is_empty()
}

/// Extracts every top-level command segment split on `&&`, `||`, `;`, `|`, `\n` plus any nested
/// `$(...)`, `` `...` ``, `<(...)`, `>(...)`, or `(...)` subshells.
pub fn extract_shell_segments(cmd: &str) -> Vec<String> {
    let mut results = Vec::new();
    let mut queue = vec![cmd.to_owned()];
    let mut visited = 0usize;
    while let Some(current) = queue.pop() {
        visited += 1;
        if visited > 64 {
            break;
        }
        for sub in extract_command_substitutions(&current) {
            queue.push(sub);
        }
        for part in split_shell_outside_quotes(&current, &["&&", "||", ";", "|", "\n"]) {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                results.push(trimmed.to_owned());
            }
        }
    }
    results
}

pub fn split_shell_outside_quotes(cmd: &str, delimiters: &[&str]) -> Vec<String> {
    let tokens = ShellLexer::tokenize_lossy(cmd);
    let mut parts = Vec::new();
    let mut start = 0usize;

    for token in &tokens {
        if let ShellToken::Operator { span, op } = token {
            let matches_delim = delimiters.iter().any(|d| {
                matches!(
                    (*d, op),
                    ("&&", ShellOperator::AndIf)
                        | ("||", ShellOperator::OrIf)
                        | ("|", ShellOperator::Pipe)
                        | (";", ShellOperator::Semi)
                        | ("&", ShellOperator::Amp)
                        | ("\n", ShellOperator::Newline)
                )
            });
            if matches_delim {
                if let Some(piece) = cmd.get(start..span.start) {
                    let trimmed = piece.trim();
                    if !trimmed.is_empty() {
                        parts.push(trimmed.to_owned());
                    }
                }
                start = span.end;
            }
        }
    }

    if let Some(tail) = cmd.get(start..) {
        let trimmed = tail.trim();
        if !trimmed.is_empty() {
            parts.push(trimmed.to_owned());
        }
    }
    parts
}

pub fn extract_command_substitutions(cmd: &str) -> Vec<String> {
    let tokens = ShellLexer::tokenize_lossy(cmd);
    let mut found = Vec::new();
    for token in tokens {
        match token {
            ShellToken::Word { substitutions, .. } => {
                for sub in substitutions {
                    if !sub.is_empty() {
                        found.push(sub);
                    }
                }
            }
            ShellToken::ProcessSub { inner, .. } => {
                if !inner.is_empty() {
                    found.push(inner);
                }
            }
            ShellToken::Subshell { inner, .. } => {
                for nested in extract_command_substitutions(&inner) {
                    found.push(nested);
                }
            }
            _ => {}
        }
    }
    found
}

pub fn loose_shell_words(segment: &str) -> Vec<String> {
    let mut words = Vec::new();
    for token in ShellLexer::tokenize_lossy(segment) {
        match token {
            ShellToken::Word { value, .. } => {
                if !value.is_empty() {
                    words.push(value);
                }
            }
            ShellToken::Subshell { inner, .. } => {
                words.extend(loose_shell_words(&inner));
            }
            _ => {}
        }
    }
    words
}

fn is_safe_readonly_token_segment(tokens: &[&ShellToken]) -> bool {
    let mut words = Vec::new();
    for token in tokens {
        match token {
            ShellToken::SafeNullRedirect { .. } => {}
            ShellToken::Word {
                value,
                has_unquoted_glob_or_brace,
                has_unquoted_var_expansion,
                substitutions,
                ..
            } => {
                if *has_unquoted_glob_or_brace
                    || *has_unquoted_var_expansion
                    || !substitutions.is_empty()
                {
                    return false;
                }
                words.push(value.clone());
            }
            _ => return false,
        }
    }
    is_safe_readonly_words(&words)
}

fn is_safe_readonly_words(tokens: &[String]) -> bool {
    let Some((program, args)) = tokens.split_first() else {
        return false;
    };
    if program.is_empty()
        || program.contains('=')
        || program.contains('/')
        || program.contains('\\')
    {
        return false;
    }

    match program.as_str() {
        "pwd" => args.iter().all(|arg| matches!(arg.as_str(), "-L" | "-P")),
        "whoami" => args.is_empty(),
        "uname" => args.iter().all(|arg| {
            arg == "--all"
                || (arg.starts_with('-')
                    && arg.len() > 1
                    && arg[1..].chars().all(|ch| {
                        matches!(ch, 'a' | 's' | 'r' | 'm' | 'n' | 'v' | 'p' | 'i' | 'o')
                    }))
        }),
        "date" => !args
            .iter()
            .any(|arg| arg == "-s" || arg.starts_with("-s") || arg.starts_with("--set")),
        "ls" | "cat" | "head" | "wc" => true,
        "tail" => !args.iter().any(|arg| is_tail_follow_flag(arg)),
        "rg" => !args.iter().any(|arg| {
            arg == "--pre"
                || arg.starts_with("--pre=")
                || arg == "--pre-glob"
                || arg.starts_with("--pre-glob=")
                || arg == "--hostname-bin"
                || arg.starts_with("--hostname-bin=")
                || arg == "--search-zip"
                || (arg.starts_with('-')
                    && !arg.starts_with("--")
                    && arg[1..].chars().any(|ch| ch == 'z'))
        }),
        "grep" => true,
        "find" => !args.iter().any(|arg| is_dangerous_find_arg(arg)),
        "git" => is_safe_readonly_git_invocation(args),
        _ => false,
    }
}

pub fn is_tail_follow_flag(arg: &str) -> bool {
    if arg == "--follow" || arg.starts_with("--follow=") {
        return true;
    }
    if arg.starts_with('-') && !arg.starts_with("--") {
        return arg[1..].chars().any(|ch| ch == 'f' || ch == 'F');
    }
    false
}

fn is_dangerous_find_arg(arg: &str) -> bool {
    matches!(
        arg,
        "-exec"
            | "-execdir"
            | "-ok"
            | "-okdir"
            | "-delete"
            | "-fls"
            | "-fprint"
            | "-fprint0"
            | "-fprintf"
    ) || arg.starts_with("-exec")
        || arg.starts_with("-ok")
        || arg.starts_with("-delete")
        || arg.starts_with("-fprint")
        || arg.starts_with("-fls")
}

fn is_safe_readonly_git_invocation(args: &[String]) -> bool {
    let mut idx = 0;
    while idx < args.len() {
        match args[idx].as_str() {
            "--no-pager" | "--no-optional-locks" => {
                idx += 1;
            }
            "-C" => {
                let Some(dir) = args.get(idx + 1) else {
                    return false;
                };
                if dir.trim().is_empty() {
                    return false;
                }
                idx += 2;
            }
            flag if flag.starts_with('-') => {
                return false;
            }
            _ => break,
        }
    }

    let Some(subcommand) = args.get(idx).map(String::as_str) else {
        return false;
    };
    let rest = &args[idx + 1..];

    match subcommand {
        "status" | "rev-parse" => true,
        "diff" | "log" | "show" => !rest.iter().any(|arg| {
            (arg.starts_with('-') && !arg.starts_with("--") && arg[1..].chars().any(|ch| ch == 'o'))
                || arg == "--output"
                || arg.starts_with("--output=")
                || arg == "--ext-diff"
                || arg == "--no-index"
        }),
        "branch" => rest.iter().all(|arg| {
            matches!(
                arg.as_str(),
                "--show-current"
                    | "-a"
                    | "--all"
                    | "-r"
                    | "--remotes"
                    | "-v"
                    | "-vv"
                    | "--verbose"
                    | "--list"
            )
        }),
        _ => false,
    }
}

/// Strips only harmless standalone `/dev/null` output redirections (`>/dev/null`, `1>/dev/null`,
/// `2>/dev/null`, `&>/dev/null`, `>>/dev/null`, and `2>&1`) outside quotes using [`ShellLexer`],
/// failing closed on any other redirection, comment, or unterminated quote.
pub fn strip_safe_dev_null_redirections(cmd: &str) -> Option<String> {
    let tokens = ShellLexer::tokenize(cmd).ok()?;
    let mut out = String::with_capacity(cmd.len());
    let mut cursor = 0usize;
    for token in tokens {
        match token {
            ShellToken::SafeNullRedirect { span } => {
                out.push_str(&cmd[cursor..span.start]);
                out.push(' ');
                cursor = span.end;
            }
            ShellToken::Word {
                has_ansi_c_quote: true,
                ..
            }
            | ShellToken::Redirect { .. }
            | ShellToken::Comment { .. }
            | ShellToken::Operator {
                op: ShellOperator::Amp,
                ..
            } => return None,
            _ => {}
        }
    }
    out.push_str(&cmd[cursor..]);
    Some(out)
}

pub fn tokenize_simple_shell_words(cmd: &str) -> Option<Vec<String>> {
    let trimmed = cmd.trim();
    if trimmed.is_empty() {
        return None;
    }
    let tokens = ShellLexer::tokenize(trimmed).ok()?;
    let mut words = Vec::with_capacity(tokens.len());
    for token in tokens {
        match token {
            ShellToken::Word {
                value,
                has_unquoted_glob_or_brace,
                has_unquoted_var_expansion,
                substitutions,
                ..
            } => {
                if has_unquoted_glob_or_brace
                    || has_unquoted_var_expansion
                    || !substitutions.is_empty()
                {
                    return None;
                }
                words.push(value);
            }
            _ => return None,
        }
    }
    (!words.is_empty()).then_some(words)
}
