//! Built-in slash command metadata, help rendering, and slash/`@file` completion queries.

use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use pi_contract::{
    CommandCatalogEntry, CommandSource, CommandSourceInfo, CommandSourceScope, CommandSpec,
};
use pi_core::ModelSpec;

use crate::tui::session_catalog::{SessionChoice, compact_path, format_session_age, unix_time_ms};
use crate::tui::state::App;

const WORKSPACE_FILES_CACHE_TTL: Duration = Duration::from_secs(3);
static EMPTY_SUGGESTIONS: LazyLock<Arc<Vec<CommandSuggestion>>> =
    LazyLock::new(|| Arc::new(Vec::new()));

#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::tui) struct CommandSuggestion {
    pub(in crate::tui) invocation: String,
    pub(in crate::tui) label: Option<String>,
    pub(in crate::tui) description: String,
    pub(in crate::tui) argument_hint: Option<String>,
    pub(in crate::tui) apply_on_enter: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::tui) struct BuiltinSlashCommand {
    pub(in crate::tui) invocation: &'static str,
    pub(in crate::tui) argument_hint: Option<&'static str>,
    pub(in crate::tui) completion_description: &'static str,
    pub(in crate::tui) help_description: &'static str,
}

/// Single source of truth for all built-in TUI slash commands.
///
/// Order is preserved in `command_suggestions` (with `/new` first and `/resume`
/// second to match interactive selector defaults). Both completion suggestions
/// and `/help` render from this table so built-in command metadata cannot drift.
pub(in crate::tui) const BUILTIN_SLASH_COMMANDS: &[BuiltinSlashCommand] = &[
    BuiltinSlashCommand {
        invocation: "/new",
        argument_hint: Some("[path]"),
        completion_description: "new session",
        help_description: "start a new session",
    },
    BuiltinSlashCommand {
        invocation: "/resume",
        argument_hint: Some("[query|path]"),
        completion_description: "list or open sessions",
        help_description: "list or open sessions",
    },
    BuiltinSlashCommand {
        invocation: "/pause",
        argument_hint: Some("[reason]"),
        completion_description: "pause active run at safepoint",
        help_description: "pause the active run cleanly after the current step",
    },
    BuiltinSlashCommand {
        invocation: "/continue",
        argument_hint: None,
        completion_description: "continue paused or interrupted run",
        help_description: "continue a paused, interrupted, or stopped run",
    },
    BuiltinSlashCommand {
        invocation: "/reload",
        argument_hint: None,
        completion_description: "reload all plugins/resources",
        help_description: "reload all plugins and resources",
    },
    BuiltinSlashCommand {
        invocation: "/trust",
        argument_hint: None,
        completion_description: "change trust for this project",
        help_description: "change trust for this project",
    },
    BuiltinSlashCommand {
        invocation: "/login",
        argument_hint: Some("[provider]"),
        completion_description: "configure provider authentication",
        help_description: "configure provider authentication",
    },
    BuiltinSlashCommand {
        invocation: "/logout",
        argument_hint: None,
        completion_description: "remove provider authentication",
        help_description: "remove a stored provider credential",
    },
    BuiltinSlashCommand {
        invocation: "/model",
        argument_hint: Some("[provider/model|id]"),
        completion_description: "list or change model",
        help_description: "list or change model",
    },
    BuiltinSlashCommand {
        invocation: "/thinking",
        argument_hint: Some("<level>"),
        completion_description: "off|minimal|low|medium|high|xhigh",
        help_description: "change the thinking level",
    },
    BuiltinSlashCommand {
        invocation: "/settings",
        argument_hint: None,
        completion_description: "open settings menu",
        help_description: "open interactive settings menu",
    },
    BuiltinSlashCommand {
        invocation: "/theme",
        argument_hint: Some("[name]"),
        completion_description: "select or preview color theme",
        help_description: "select or preview color theme",
    },
    BuiltinSlashCommand {
        invocation: "/hotkeys",
        argument_hint: None,
        completion_description: "show keyboard shortcuts",
        help_description: "show keyboard shortcuts",
    },
    BuiltinSlashCommand {
        invocation: "/scoped-models",
        argument_hint: None,
        completion_description: "enable/disable models for Ctrl+P cycling",
        help_description: "enable/disable models for Ctrl+P cycling",
    },
    BuiltinSlashCommand {
        invocation: "/compact",
        argument_hint: Some("[instructions]"),
        completion_description: "compact context",
        help_description: "compact the context",
    },
    BuiltinSlashCommand {
        invocation: "/fork",
        argument_hint: None,
        completion_description: "fork from a previous user message",
        help_description: "fork from a previous user message",
    },
    BuiltinSlashCommand {
        invocation: "/clone",
        argument_hint: None,
        completion_description: "clone the session at its current position",
        help_description: "clone the session at its current position",
    },
    BuiltinSlashCommand {
        invocation: "/tree",
        argument_hint: None,
        completion_description: "navigate the current session tree",
        help_description: "navigate the current session tree",
    },
    BuiltinSlashCommand {
        invocation: "/name",
        argument_hint: Some("[name]"),
        completion_description: "set or show session name",
        help_description: "set or show the session name",
    },
    BuiltinSlashCommand {
        invocation: "/session",
        argument_hint: None,
        completion_description: "show session info and stats",
        help_description: "show session info and stats",
    },
    BuiltinSlashCommand {
        invocation: "/copy",
        argument_hint: None,
        completion_description: "copy last assistant message",
        help_description: "copy the last assistant message",
    },
    BuiltinSlashCommand {
        invocation: "/clear",
        argument_hint: None,
        completion_description: "clear display",
        help_description: "clear the display",
    },
    BuiltinSlashCommand {
        invocation: "/help",
        argument_hint: None,
        completion_description: "show commands",
        help_description: "show this command list",
    },
    BuiltinSlashCommand {
        invocation: "/quit",
        argument_hint: None,
        completion_description: "exit",
        help_description: "exit",
    },
];

pub(in crate::tui) fn command_suggestions(
    input: &str,
    command_specs: &[CommandSpec],
) -> Vec<CommandSuggestion> {
    command_suggestions_with_catalog(input, command_specs, &[])
}

pub(in crate::tui) fn command_suggestions_with_catalog(
    input: &str,
    command_specs: &[CommandSpec],
    command_catalog: &[CommandCatalogEntry],
) -> Vec<CommandSuggestion> {
    command_suggestions_with_options(input, command_specs, command_catalog, true)
}

pub(in crate::tui) fn command_suggestions_with_options(
    input: &str,
    command_specs: &[CommandSpec],
    command_catalog: &[CommandCatalogEntry],
    include_skill_commands: bool,
) -> Vec<CommandSuggestion> {
    let Some(prefix) = command_query(input) else {
        return Vec::new();
    };
    let mut suggestions = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    for builtin in BUILTIN_SLASH_COMMANDS {
        if builtin.invocation.starts_with(prefix) {
            seen.insert(builtin.invocation.to_string());
            suggestions.push(CommandSuggestion {
                invocation: builtin.invocation.to_string(),
                label: None,
                description: builtin.completion_description.to_string(),
                argument_hint: builtin.argument_hint.map(str::to_string),
                apply_on_enter: false,
            });
        }
    }
    let catalog_map: HashMap<&str, &CommandCatalogEntry> = if command_catalog.is_empty() {
        HashMap::new()
    } else {
        let rank = |source: CommandSource| match source {
            CommandSource::Extension => 0u8,
            CommandSource::Skill => 1u8,
            CommandSource::Prompt => 2u8,
        };
        let mut map: HashMap<&str, &CommandCatalogEntry> =
            HashMap::with_capacity(command_catalog.len());
        for entry in command_catalog {
            map.entry(entry.spec.name.as_str())
                .and_modify(|existing| {
                    if rank(entry.metadata.source) < rank(existing.metadata.source) {
                        *existing = entry;
                    }
                })
                .or_insert(entry);
        }
        map
    };
    for spec in command_specs {
        let invocation = format!("/{}", spec.name);
        if !invocation.starts_with(prefix) || seen.contains(&invocation) {
            continue;
        }
        let winning = catalog_map.get(spec.name.as_str()).copied();
        if !include_skill_commands
            && winning.map_or_else(
                || spec.name.starts_with("skill:"),
                |entry| entry.metadata.source == CommandSource::Skill,
            )
        {
            continue;
        }
        let source_info = winning.map(|entry| &entry.metadata.source_info);
        seen.insert(invocation.clone());
        suggestions.push(CommandSuggestion {
            invocation,
            label: None,
            description: prefix_autocomplete_description(&spec.description, source_info),
            argument_hint: spec.argument_hint.clone(),
            apply_on_enter: false,
        });
    }
    suggestions
}

pub(in crate::tui) fn autocomplete_source_tag(source_info: &CommandSourceInfo) -> Option<String> {
    // Built-in extension commands are untagged, matching legacy/pi interactive-mode.ts.
    if source_info.source == "builtin" {
        return None;
    }

    let scope_prefix = match source_info.scope {
        CommandSourceScope::User => "u",
        CommandSourceScope::Project => "p",
        CommandSourceScope::Temporary => "t",
    };
    let source = source_info.source.trim();
    if matches!(source, "" | "auto" | "local" | "cli" | "inline") {
        return Some(scope_prefix.to_string());
    }
    if source.starts_with("npm:") {
        return Some(format!("{scope_prefix}:{source}"));
    }
    if let Some(git_tag) = parse_git_source_tag(source) {
        return Some(format!("{scope_prefix}:git:{git_tag}"));
    }
    Some(scope_prefix.to_string())
}

fn parse_git_source_tag(source: &str) -> Option<String> {
    let trimmed = source.trim();
    let has_git_prefix = trimmed.starts_with("git:");
    let raw = if has_git_prefix {
        trimmed["git:".len()..].trim()
    } else {
        trimmed
    };
    let has_protocol = raw.starts_with("https://")
        || raw.starts_with("http://")
        || raw.starts_with("ssh://")
        || raw.starts_with("git://");
    if !has_git_prefix && !has_protocol {
        return None;
    }

    let without_proto = raw
        .strip_prefix("https://")
        .or_else(|| raw.strip_prefix("http://"))
        .or_else(|| raw.strip_prefix("ssh://"))
        .or_else(|| raw.strip_prefix("git://"))
        .unwrap_or(raw);
    let without_proto = without_proto.strip_prefix("git@").unwrap_or(without_proto);

    let (repo_part, git_ref) = if let Some((repo, r)) = without_proto.split_once('#') {
        (repo, (!r.is_empty()).then_some(r))
    } else if let Some((repo, r)) = without_proto.rsplit_once('@')
        && repo.contains('/')
        && !r.contains('/')
        && !r.is_empty()
    {
        (repo, Some(r))
    } else {
        (without_proto, None)
    };

    let normalized = if let Some((host, path)) = repo_part.split_once(':')
        && !host.contains('/')
    {
        format!("{host}/{path}")
    } else {
        repo_part.to_string()
    };
    let normalized = normalized.trim_end_matches('/').trim_end_matches(".git");
    if !normalized.contains('/') {
        return None;
    }
    Some(match git_ref {
        Some(git_ref) => format!("{normalized}@{git_ref}"),
        None => normalized.to_string(),
    })
}

fn prefix_autocomplete_description(
    description: &str,
    source_info: Option<&CommandSourceInfo>,
) -> String {
    let Some(tag) = source_info.and_then(autocomplete_source_tag) else {
        return description.to_string();
    };
    if description.is_empty() {
        format!("[{tag}]")
    } else {
        format!("[{tag}] {description}")
    }
}

pub(in crate::tui) fn builtin_help_text(command_specs: &[CommandSpec]) -> String {
    let mut lines = BUILTIN_SLASH_COMMANDS
        .iter()
        .map(|builtin| {
            let command = match builtin.argument_hint {
                Some(hint) => format!("{} {hint}", builtin.invocation),
                None => builtin.invocation.to_string(),
            };
            format!("- `{command}` — {}", builtin.help_description)
        })
        .collect::<Vec<_>>();
    lines.push("- `!cmd` — run a shell command and include its output".to_string());
    lines.push("- `!!cmd` — run a shell command without including its output".to_string());

    for spec in command_specs {
        let prefix = format!("/{}", spec.name);
        if BUILTIN_SLASH_COMMANDS
            .iter()
            .any(|builtin| builtin.invocation == prefix)
        {
            continue;
        }
        let command = spec
            .argument_hint
            .as_deref()
            .map_or(prefix.clone(), |hint| format!("{prefix} {hint}"));
        lines.push(format!("- `{command}` — {}", spec.description));
    }
    lines
        .into_iter()
        .fold("Commands\n\n".to_string(), |mut help, line| {
            help.push_str(&line);
            help.push('\n');
            help
        })
}

pub(in crate::tui) fn command_argument<'a>(input: &'a str, command: &str) -> Option<&'a str> {
    let input = input.trim();
    let rest = input.strip_prefix(command)?;
    (rest.is_empty() || rest.starts_with(char::is_whitespace)).then(|| rest.trim())
}

pub(in crate::tui) fn move_command_selection(app: &mut App, delta: i8) {
    let count = cached_suggestions_for_app(app).len();
    let selection = app.composer.command_palette.get_mut();
    selection.reconcile_len(count);
    if delta < 0 {
        selection.previous();
    } else {
        selection.next();
    }
}

pub(in crate::tui) fn selected_command(app: &App) -> Option<CommandSuggestion> {
    let suggestions = cached_suggestions_for_app(app);
    let index = app
        .composer
        .command_palette
        .borrow()
        .selected()
        .unwrap_or_default()
        .min(suggestions.len().checked_sub(1)?);
    suggestions.get(index).cloned()
}

pub(in crate::tui) fn complete_selected_command(app: &mut App) -> bool {
    if let Some(suggestion) = selected_command(app) {
        let mut input = suggestion.invocation;
        if suggestion.argument_hint.is_some() {
            input.push(' ');
        }
        app.composer.input.set_text(input);
        app.composer.dismissed_completion = None;
        app.composer.history.reset_navigation();
        app.composer.command_palette.get_mut().reset();
        return true;
    }
    complete_file_path_in_input(app)
}

pub(in crate::tui) fn complete_selected_command_for_enter(app: &mut App) -> bool {
    let Some(suggestion) = selected_command(app) else {
        return false;
    };
    if app.composer.input.text().trim() == suggestion.invocation {
        return false;
    }
    let apply_on_enter = suggestion.apply_on_enter;
    if !complete_selected_command(app) {
        return false;
    }
    !apply_on_enter
}

pub(in crate::tui) fn command_query(input: &str) -> Option<&str> {
    let prefix = input.trim();
    if prefix.starts_with('/') && !prefix.contains(char::is_whitespace) {
        Some(prefix)
    } else {
        None
    }
}

pub(in crate::tui) fn model_query(input: &str) -> Option<&str> {
    let input = input.trim();
    let rest = input.strip_prefix("/model")?;
    if rest.is_empty() {
        Some("")
    } else if rest.starts_with(char::is_whitespace) {
        Some(rest.trim())
    } else {
        None
    }
}

pub(in crate::tui) fn resume_query(input: &str) -> Option<&str> {
    let input = input.trim();
    let rest = input.strip_prefix("/resume")?;
    if rest.is_empty() {
        Some("")
    } else if rest.starts_with(char::is_whitespace) {
        Some(rest.trim())
    } else {
        None
    }
}

pub(in crate::tui) fn at_file_query(input: &str) -> Option<(&str, &str)> {
    // Match trailing `@<token>` separated by start-of-string or whitespace.
    if input.ends_with(char::is_whitespace) {
        return None;
    }
    let token_start = input
        .rfind(char::is_whitespace)
        .map(|idx| idx + 1)
        .unwrap_or(0);
    let token = &input[token_start..];
    let query = token.strip_prefix('@')?;
    Some((&input[..token_start], query))
}

fn cached_workspace_files(app: &App, include_hidden: bool) -> Arc<Vec<(String, String, bool)>> {
    let now = Instant::now();
    let stale_reuse = {
        let guard = app.caches.workspace_files.borrow();
        if let Some(cached) = guard.as_ref()
            && cached.cwd == app.session.cwd
            && cached.include_hidden == include_hidden
        {
            if now.saturating_duration_since(cached.captured_at) < WORKSPACE_FILES_CACHE_TTL {
                return Arc::clone(&cached.entries);
            }
            Some(Arc::clone(&cached.entries))
        } else {
            None
        }
    };
    if let Some(tx) = app.host.background_scan_tx.clone()
        && let Ok(rt) = tokio::runtime::Handle::try_current()
    {
        let already_in_flight = app
            .host
            .workspace_scan_in_flight
            .borrow()
            .as_ref()
            .is_some_and(|(cwd, hidden, _)| *cwd == app.session.cwd && *hidden == include_hidden);
        if !already_in_flight {
            let request_id = app
                .host
                .workspace_scan_request_id
                .get()
                .wrapping_add(1)
                .max(1);
            app.host.workspace_scan_request_id.set(request_id);
            let cwd = app.session.cwd.clone();
            *app.host.workspace_scan_in_flight.borrow_mut() =
                Some((cwd.clone(), include_hidden, request_id));
            rt.spawn_blocking(move || {
                let root = std::path::Path::new(&cwd);
                let mut entries = Vec::new();
                if root.is_dir() {
                    let mut visited = 0usize;
                    collect_workspace_files(
                        root,
                        root,
                        0,
                        include_hidden,
                        &mut visited,
                        &mut entries,
                    );
                }
                let _ = tx.send(crate::tui::state::BackgroundScanResult::WorkspaceFiles {
                    request_id,
                    cwd,
                    include_hidden,
                    entries: Arc::new(entries),
                });
            });
        }
        return stale_reuse.unwrap_or_else(|| Arc::new(Vec::new()));
    }
    let root = std::path::Path::new(&app.session.cwd);
    let mut entries = Vec::new();
    if root.is_dir() {
        let mut visited = 0usize;
        collect_workspace_files(root, root, 0, include_hidden, &mut visited, &mut entries);
    }
    let entries = Arc::new(entries);
    *app.caches.workspace_files.borrow_mut() = Some(crate::tui::state::WorkspaceFilesCache {
        cwd: app.session.cwd.clone(),
        include_hidden,
        captured_at: now,
        entries: Arc::clone(&entries),
    });
    entries
}

fn at_file_suggestions(app: &App, prefix: &str, query: &str) -> Vec<CommandSuggestion> {
    let include_hidden = query.starts_with('.');
    let query_lower = query.to_ascii_lowercase();
    let inventory = cached_workspace_files(app, include_hidden);
    let mut candidates: Vec<(i32, usize)> = Vec::new();
    for (idx, (rel, rel_lower, _)) in inventory.iter().enumerate() {
        if let Some(score) = fuzzy_path_score(rel, rel_lower, &query_lower) {
            candidates.push((score, idx));
        }
    }
    candidates.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| inventory[a.1].0.cmp(&inventory[b.1].0))
    });
    candidates.truncate(30);
    candidates
        .into_iter()
        .map(|(_, idx)| {
            let (rel, _, is_dir) = &inventory[idx];
            let suffix = if *is_dir { "/" } else { "" };
            let display = format!("{rel}{suffix}");
            let needs_quotes = display.contains(' ');
            let completed = if needs_quotes {
                format!("{prefix}@\"{display}\" ")
            } else {
                format!("{prefix}@{display} ")
            };
            CommandSuggestion {
                invocation: completed,
                label: Some(display),
                description: if *is_dir {
                    "directory".to_string()
                } else {
                    String::new()
                },
                argument_hint: None,
                apply_on_enter: false,
            }
        })
        .collect()
}

fn collect_workspace_files(
    root: &std::path::Path,
    dir: &std::path::Path,
    depth: usize,
    include_hidden: bool,
    visited: &mut usize,
    out: &mut Vec<(String, String, bool)>,
) {
    const MAX_DEPTH: usize = 5;
    const MAX_VISITED: usize = 2_500;
    const MAX_COLLECTED: usize = 1_500;
    if depth > MAX_DEPTH || *visited >= MAX_VISITED || out.len() >= MAX_COLLECTED {
        return;
    }
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        if *visited >= MAX_VISITED || out.len() >= MAX_COLLECTED {
            break;
        }
        *visited += 1;
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if matches!(
            name_str.as_ref(),
            ".git" | "node_modules" | "target" | ".next" | "dist"
        ) {
            continue;
        }
        if !include_hidden && name_str.starts_with('.') {
            continue;
        }
        let path = entry.path();
        let is_dir = match entry.file_type() {
            Ok(ft) if ft.is_symlink() => path.is_dir(),
            Ok(ft) => ft.is_dir(),
            Err(_) => path.is_dir(),
        };
        if let Ok(rel) = path.strip_prefix(root) {
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            let rel_lower = rel_str.to_ascii_lowercase();
            out.push((rel_str, rel_lower, is_dir));
        }
        if is_dir {
            collect_workspace_files(root, &path, depth + 1, include_hidden, visited, out);
        }
    }
}

fn fuzzy_path_score(candidate: &str, cand_lower: &str, query_lower: &str) -> Option<i32> {
    if query_lower.is_empty() {
        return Some(100 - candidate.matches('/').count() as i32 * 5);
    }
    if let Some(pos) = cand_lower.find(query_lower) {
        let filename_bonus = cand_lower
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with(query_lower));
        return Some(200 - pos as i32 + if filename_bonus { 50 } else { 0 });
    }
    // Subsequence fuzzy match
    let mut qi = query_lower.chars().peekable();
    let mut score = 50i32;
    for ch in cand_lower.chars() {
        if qi.peek() == Some(&ch) {
            qi.next();
            score += 4;
        }
    }
    qi.peek()
        .is_none()
        .then_some(score - candidate.len() as i32)
}

fn complete_file_path_in_input(app: &mut App) -> bool {
    let input = app.composer.input.text();
    if input.is_empty() || input.ends_with(char::is_whitespace) {
        return false;
    }
    let token_start = input
        .rfind(char::is_whitespace)
        .map(|idx| idx + 1)
        .unwrap_or(0);
    let token = &input[token_start..];
    if !(token.contains('/') || token.starts_with('.') || token.starts_with('~')) {
        return false;
    }
    let expanded = if let Some(rest) = token.strip_prefix("~/")
        && let Ok(home) = std::env::var("HOME")
    {
        std::path::PathBuf::from(home).join(rest)
    } else if std::path::Path::new(token).is_absolute() {
        std::path::PathBuf::from(token)
    } else {
        std::path::Path::new(&app.session.cwd).join(token)
    };
    let (dir, partial) = if token.ends_with('/') {
        (expanded.as_path(), "")
    } else {
        (
            expanded
                .parent()
                .unwrap_or_else(|| std::path::Path::new(".")),
            expanded
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or_default(),
        )
    };
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    let mut matches: Vec<(String, bool)> = entries
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name().to_string_lossy().to_string();
            if !partial.starts_with('.') && name.starts_with('.') {
                return None;
            }
            name.starts_with(partial)
                .then(|| (name, entry.path().is_dir()))
        })
        .collect();
    matches.sort_by(|a, b| a.0.cmp(&b.0));
    let Some((first_name, is_dir)) = matches.first() else {
        return false;
    };
    let dir_prefix = match token.rfind('/') {
        Some(idx) => &token[..=idx],
        None => "",
    };
    let completed = if matches.len() == 1 {
        let suffix = if *is_dir { "/" } else { " " };
        format!("{}{dir_prefix}{first_name}{suffix}", &input[..token_start])
    } else {
        // Common prefix among matches
        let mut common = first_name.clone();
        for (other, _) in &matches[1..] {
            let shared_len = common
                .chars()
                .zip(other.chars())
                .take_while(|(a, b)| a == b)
                .map(|(ch, _)| ch.len_utf8())
                .sum();
            common.truncate(shared_len);
        }
        if common.len() <= partial.len() {
            return false;
        }
        format!("{}{dir_prefix}{common}", &input[..token_start])
    };
    app.composer.input.set_text(completed);
    true
}

fn completion_catalog_fingerprint(app: &App) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    app.session.command_specs.len().hash(&mut h);
    for spec in &app.session.command_specs {
        spec.name.hash(&mut h);
    }
    app.session.command_catalog.len().hash(&mut h);
    app.session.command_completions.len().hash(&mut h);
    for entry in &app.session.command_completions {
        entry.name.hash(&mut h);
        entry.items.len().hash(&mut h);
        if let Some(first) = entry.items.first() {
            first.value.hash(&mut h);
        }
        if let Some(last) = entry.items.last() {
            last.value.hash(&mut h);
        }
    }
    app.session.model_specs.len().hash(&mut h);
    if let Some(first) = app.session.model_specs.first() {
        first.provider.as_str().hash(&mut h);
        first.id.as_str().hash(&mut h);
    }
    if let Some(last) = app.session.model_specs.last() {
        last.provider.as_str().hash(&mut h);
        last.id.as_str().hash(&mut h);
    }
    app.session.session_choices.len().hash(&mut h);
    if let Some(first) = app.session.session_choices.first() {
        first.id.hash(&mut h);
    }
    if let Some(last) = app.session.session_choices.last() {
        last.id.hash(&mut h);
    }
    h.finish()
}

pub(in crate::tui) fn cached_suggestions_for_app(app: &App) -> Arc<Vec<CommandSuggestion>> {
    // Fast path for normal typing: if draft doesn't start with '/' and its last line cannot
    // contain an `@file` token, zero allocations and zero scans are needed.
    if app.composer.input.first_non_whitespace_char() != Some('/')
        && !app.composer.input.last_line_may_have_at_query()
    {
        return Arc::clone(&EMPTY_SUGGESTIONS);
    }

    let input = app.composer.input.text_arc();
    if app.composer.dismissed_completion.as_deref() == Some(input.as_ref()) {
        return Arc::clone(&EMPTY_SUGGESTIONS);
    }

    let key = crate::tui::state::SuggestionsCacheKey {
        input_revision: app.composer.input.revision(),
        input_text: Arc::clone(&input),
        cwd: app.session.cwd.clone(),
        dismissed_completion: app.composer.dismissed_completion.clone(),
        enable_skill_commands: app.host.ui_settings.enable_skill_commands,
        provider: app.session.provider.clone(),
        model: app.session.model.clone(),
        epoch: app.session.epoch,
        catalog_fingerprint: completion_catalog_fingerprint(app),
    };
    let now = Instant::now();
    if let Some(cached) = app.caches.suggestions.borrow().as_ref()
        && cached.key == key
        && (!cached.is_file_query
            || now.saturating_duration_since(cached.captured_at) < WORKSPACE_FILES_CACHE_TTL)
    {
        return Arc::clone(&cached.suggestions);
    }

    let mut is_file_query = false;
    let computed = if let Some((prefix, query)) = at_file_query(&input) {
        is_file_query = true;
        at_file_suggestions(app, prefix, query)
    } else if input.trim().starts_with("/model ")
        && let Some(query) = model_query(&input)
    {
        model_suggestions(
            query,
            &app.session.model_specs,
            app.session.provider.as_str(),
            app.session.model.as_str(),
        )
    } else if input.trim().starts_with("/resume ")
        && let Some(query) = resume_query(&input)
    {
        resume_suggestions(query, &app.session.session_choices)
    } else {
        let arguments = argument_suggestions(app, &input);
        if !arguments.is_empty() {
            arguments
        } else {
            command_suggestions_with_options(
                &input,
                &app.session.command_specs,
                &app.session.command_catalog,
                app.host.ui_settings.enable_skill_commands,
            )
        }
    };
    let result = if computed.is_empty() {
        Arc::clone(&EMPTY_SUGGESTIONS)
    } else {
        Arc::new(computed)
    };
    *app.caches.suggestions.borrow_mut() = Some(crate::tui::state::SuggestionsCacheEntry {
        key,
        captured_at: now,
        is_file_query,
        suggestions: Arc::clone(&result),
    });
    result
}

#[cfg(test)]
pub(in crate::tui) fn suggestions_for_app(app: &App) -> Vec<CommandSuggestion> {
    cached_suggestions_for_app(app).as_ref().clone()
}

pub(in crate::tui) fn argument_suggestions(app: &App, input: &str) -> Vec<CommandSuggestion> {
    let Some((name, prefix)) = input
        .trim_start()
        .strip_prefix('/')
        .and_then(|input| input.split_once(char::is_whitespace))
    else {
        return Vec::new();
    };
    let Some(completions) = app
        .session
        .command_completions
        .iter()
        .find(|entry| entry.name == name)
    else {
        return Vec::new();
    };
    completions
        .matching(prefix)
        .into_iter()
        .map(|item| CommandSuggestion {
            invocation: format!("/{name} {}", item.value),
            label: Some(item.label.clone()),
            description: item.description.clone().unwrap_or_default(),
            argument_hint: None,
            // Choosing metadata completes the draft; only a subsequent Enter executes it.
            apply_on_enter: false,
        })
        .collect()
}

pub(in crate::tui) fn completion_panel_visible(app: &App) -> bool {
    if app.composer.input.first_non_whitespace_char() != Some('/')
        && !app.composer.input.last_line_may_have_at_query()
    {
        return false;
    }
    let input = app.composer.input.text_arc();
    app.composer.dismissed_completion.as_deref() != Some(input.as_ref())
        && (command_query(&input).is_some()
            || model_query(&input).is_some()
            || resume_query(&input).is_some()
            || at_file_query(&input).is_some()
            || !argument_suggestions(app, &input).is_empty())
}

pub(in crate::tui) fn resume_suggestions(
    query: &str,
    choices: &[SessionChoice],
) -> Vec<CommandSuggestion> {
    let query = query.to_lowercase();
    let terms = query.split_whitespace().collect::<Vec<_>>();
    let now_ms = unix_time_ms();
    choices
        .iter()
        .filter(|choice| {
            let searchable = format!(
                "{} {} {} {} {}",
                choice.id,
                choice.name.as_deref().unwrap_or_default(),
                choice.first_message,
                choice.cwd.display(),
                choice.path.display()
            )
            .to_lowercase();
            terms.iter().all(|term| searchable.contains(term))
        })
        .map(|choice| {
            let label = choice
                .name
                .clone()
                .unwrap_or_else(|| choice.first_message.clone());
            let current = if choice.current { " (current)" } else { "" };
            CommandSuggestion {
                invocation: format!("/resume {}", choice.path.display()),
                label: Some(format!("{label}{current}")),
                description: format!(
                    "{} · {} · {}",
                    choice.id,
                    format_session_age(choice.modified_at_ms, now_ms),
                    compact_path(&choice.cwd.to_string_lossy())
                ),
                argument_hint: None,
                apply_on_enter: true,
            }
        })
        .collect()
}

pub(in crate::tui) fn model_suggestions(
    query: &str,
    model_specs: &[ModelSpec],
    current_provider: &str,
    current_model: &str,
) -> Vec<CommandSuggestion> {
    let query = query.to_lowercase();
    let terms = query.split_whitespace().collect::<Vec<_>>();
    let mut models = model_specs
        .iter()
        .filter(|model| {
            let searchable =
                format!("{}/{} {}", model.provider, model.id, model.name).to_lowercase();
            terms.iter().all(|term| searchable.contains(term))
        })
        .collect::<Vec<_>>();
    models.sort_by_key(|model| {
        !(model.provider.as_str() == current_provider && model.id.as_str() == current_model)
    });
    models
        .into_iter()
        .map(|model| {
            let current =
                model.provider.as_str() == current_provider && model.id.as_str() == current_model;
            CommandSuggestion {
                invocation: format!("/model {}/{}", model.provider, model.id),
                label: None,
                description: if current {
                    format!("{} · current", model.name)
                } else {
                    model.name.clone()
                },
                argument_hint: None,
                apply_on_enter: true,
            }
        })
        .collect()
}

pub(in crate::tui) fn incomplete_command_status(
    input: &str,
    command_specs: &[CommandSpec],
) -> Option<&'static str> {
    let prefix = command_query(input)?;
    let suggestions = command_suggestions(prefix, command_specs);
    if suggestions
        .iter()
        .any(|suggestion| suggestion.invocation == prefix)
    {
        None
    } else if suggestions.is_empty() {
        Some("No matching commands")
    } else {
        Some("Choose a command · ↑↓ select · Tab complete")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builtin_slash_commands_drive_both_suggestions_and_help_without_drift() {
        let suggestions = command_suggestions("/", &[]);
        let help = builtin_help_text(&[]);

        assert_eq!(suggestions.len(), BUILTIN_SLASH_COMMANDS.len());
        assert_eq!(suggestions[0].invocation, "/new");
        assert_eq!(suggestions[1].invocation, "/resume");

        for (suggestion, spec) in suggestions.iter().zip(BUILTIN_SLASH_COMMANDS) {
            assert_eq!(suggestion.invocation, spec.invocation);
            assert_eq!(suggestion.argument_hint.as_deref(), spec.argument_hint);
            let expected_cmd = match spec.argument_hint {
                Some(hint) => format!("`{} {hint}`", spec.invocation),
                None => format!("`{}`", spec.invocation),
            };
            assert!(
                help.contains(&expected_cmd),
                "missing {expected_cmd} in /help output"
            );
        }
    }
}
