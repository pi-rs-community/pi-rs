//! Filtering, sorting, and tree/thread flattening for bottom-pane selectors.

use std::collections::{HashMap, HashSet};

use pi_plugin::ratatui::chrome::selector_query_matches;

use pi_settings::TreeFilterModeSetting;

use crate::tui::session_catalog::{SessionChoice, SessionEntryChoice};
use crate::tui::settings_view;
use crate::tui::state::{App, ResumeSortMode};

// ============================================================================
// Filtered & Tree Data Views
// ============================================================================

pub(super) fn filtered_models(app: &App) -> Vec<(usize, &pi_core::ModelSpec)> {
    let query = &app.modal.selector().query;
    let scoped = app.host.ui_settings.enabled_models.as_deref();
    let use_scoped = !app.modal.selector().model_scope_all && scoped.is_some();
    app.session
        .model_specs
        .iter()
        .enumerate()
        .filter(|(_, model)| {
            if use_scoped && let Some(enabled) = scoped {
                let key = format!("{}/{}", model.provider, model.id);
                if !enabled
                    .iter()
                    .any(|pat| pat == &key || pat == model.id.as_str())
                {
                    return false;
                }
            }
            let hay = format!("{} {} {}", model.provider, model.id, model.name);
            selector_query_matches(&hay, query)
        })
        .collect()
}

pub(super) struct FlatSessionRow<'a> {
    pub(super) choice: &'a SessionChoice,
    pub(super) prefix: String,
}

pub(super) fn filtered_sessions(app: &App) -> Vec<FlatSessionRow<'_>> {
    let query = &app.modal.selector().query;
    let named_only = app.modal.selector().resume_named_only;
    let mut matching: Vec<&SessionChoice> = app
        .session
        .session_choices
        .iter()
        .filter(|choice| {
            if named_only && choice.name.as_deref().is_none_or(|n| n.trim().is_empty()) {
                return false;
            }
            let hay = format!(
                "{} {} {} {} {} {}",
                choice.id,
                choice.name.as_deref().unwrap_or_default(),
                choice.workspace_preset.as_deref().unwrap_or_default(),
                choice.first_message,
                choice.cwd.display(),
                choice.path.display()
            );
            selector_query_matches(&hay, query)
        })
        .collect();

    match app.modal.selector().resume_sort {
        ResumeSortMode::Recent => {
            matching.sort_by(|a, b| {
                b.modified_at_ms
                    .cmp(&a.modified_at_ms)
                    .then_with(|| a.id.cmp(&b.id))
            });
            matching
                .into_iter()
                .map(|choice| FlatSessionRow {
                    choice,
                    prefix: String::new(),
                })
                .collect()
        }
        ResumeSortMode::Fuzzy => {
            let q = query.trim().to_ascii_lowercase();
            matching.sort_by(|a, b| {
                let score = |c: &SessionChoice| -> u8 {
                    let name = c.name.as_deref().unwrap_or("").to_ascii_lowercase();
                    if !q.is_empty() && name.contains(&q) {
                        0
                    } else if !q.is_empty() && c.first_message.to_ascii_lowercase().contains(&q) {
                        1
                    } else {
                        2
                    }
                };
                score(a)
                    .cmp(&score(b))
                    .then_with(|| b.modified_at_ms.cmp(&a.modified_at_ms))
            });
            matching
                .into_iter()
                .map(|choice| FlatSessionRow {
                    choice,
                    prefix: String::new(),
                })
                .collect()
        }
        ResumeSortMode::Threaded => build_threaded_session_rows(&matching),
    }
}

pub(super) fn build_threaded_session_rows<'a>(
    sessions: &[&'a SessionChoice],
) -> Vec<FlatSessionRow<'a>> {
    let by_id: HashSet<&str> = sessions.iter().map(|s| s.id.as_str()).collect();
    let mut children_by_parent: HashMap<Option<&str>, Vec<&'a SessionChoice>> = HashMap::new();
    for &session in sessions {
        let parent = session
            .parent_session_id
            .as_deref()
            .filter(|pid| by_id.contains(pid) && *pid != session.id.as_str());
        children_by_parent.entry(parent).or_default().push(session);
    }
    for group in children_by_parent.values_mut() {
        group.sort_by(|a, b| {
            b.modified_at_ms
                .cmp(&a.modified_at_ms)
                .then_with(|| a.id.cmp(&b.id))
        });
    }
    let mut rows = Vec::with_capacity(sessions.len());
    let mut visited = HashSet::new();
    fn visit<'a>(
        node: &'a SessionChoice,
        prefix: String,
        child_gutter: String,
        children_by_parent: &HashMap<Option<&str>, Vec<&'a SessionChoice>>,
        visited: &mut HashSet<&'a str>,
        out: &mut Vec<FlatSessionRow<'a>>,
    ) {
        if !visited.insert(node.id.as_str()) {
            return;
        }
        out.push(FlatSessionRow {
            choice: node,
            prefix,
        });
        if let Some(children) = children_by_parent.get(&Some(node.id.as_str())) {
            for (idx, &child) in children.iter().enumerate() {
                let last = idx + 1 == children.len();
                let connector = if last { "└─ " } else { "├─ " };
                let next_gutter = if last {
                    format!("{child_gutter}   ")
                } else {
                    format!("{child_gutter}│  ")
                };
                visit(
                    child,
                    format!("{child_gutter}{connector}"),
                    next_gutter,
                    children_by_parent,
                    visited,
                    out,
                );
            }
        }
    }

    if let Some(roots) = children_by_parent.get(&None) {
        for &root in roots {
            visit(
                root,
                String::new(),
                String::new(),
                &children_by_parent,
                &mut visited,
                &mut rows,
            );
        }
    }
    for &session in sessions {
        if !visited.contains(session.id.as_str()) {
            rows.push(FlatSessionRow {
                choice: session,
                prefix: String::new(),
            });
        }
    }
    rows
}

pub(super) struct FlatTreeRow<'a> {
    pub(super) choice: &'a SessionEntryChoice,
    pub(super) connector_prefix: String,
    pub(super) has_children: bool,
    pub(super) folded: bool,
}

pub(super) fn entry_matches_tree_filter(
    entry: &SessionEntryChoice,
    filter: TreeFilterModeSetting,
) -> bool {
    match filter {
        TreeFilterModeSetting::All => true,
        TreeFilterModeSetting::Default => {
            !matches!(entry.role.as_str(), "model" | "thinking" | "other")
        }
        TreeFilterModeSetting::NoTools => {
            !matches!(entry.role.as_str(), "tool" | "model" | "thinking" | "other")
        }
        TreeFilterModeSetting::UserOnly => entry.role == "user",
        TreeFilterModeSetting::LabeledOnly => entry.label_tag.is_some(),
    }
}

pub(super) fn flattened_tree_rows(app: &App) -> Vec<FlatTreeRow<'_>> {
    let entries = &app.session.tree_choices;
    if entries.is_empty() {
        return Vec::new();
    }
    let query = &app.modal.selector().query;
    let filter = app.modal.selector().tree_filter;
    let folded = &app.modal.selector().tree_folded;

    let by_id: HashSet<&str> = entries.iter().map(|e| e.id.as_str()).collect();
    let mut children: HashMap<Option<&str>, Vec<&SessionEntryChoice>> = HashMap::new();
    for entry in entries {
        let parent = entry
            .parent_id
            .as_deref()
            .filter(|pid| by_id.contains(pid) && *pid != entry.id.as_str());
        children.entry(parent).or_default().push(entry);
    }

    let mut flat = Vec::with_capacity(entries.len());
    let mut visited = HashSet::new();

    #[allow(clippy::too_many_arguments)]
    fn walk<'a>(
        entry: &'a SessionEntryChoice,
        prefix: String,
        child_gutter: String,
        children: &HashMap<Option<&str>, Vec<&'a SessionEntryChoice>>,
        folded: &HashSet<String>,
        filter: TreeFilterModeSetting,
        query: &str,
        visited: &mut HashSet<&'a str>,
        out: &mut Vec<FlatTreeRow<'a>>,
    ) {
        if !visited.insert(entry.id.as_str()) {
            return;
        }
        let kids = children
            .get(&Some(entry.id.as_str()))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let is_folded = !kids.is_empty() && folded.contains(&entry.id);
        let matches_filter = entry_matches_tree_filter(entry, filter);
        let hay = format!(
            "{} {} {} {}",
            entry.role,
            entry.label,
            entry.label_tag.as_deref().unwrap_or_default(),
            entry.description
        );
        let matches_query = selector_query_matches(&hay, query);
        if matches_filter && matches_query {
            out.push(FlatTreeRow {
                choice: entry,
                connector_prefix: prefix,
                has_children: !kids.is_empty(),
                folded: is_folded,
            });
        }
        if is_folded {
            return;
        }
        let multi_branch = kids.len() > 1;
        for (idx, &kid) in kids.iter().enumerate() {
            let last = idx + 1 == kids.len();
            let (next_prefix, next_gutter) = if multi_branch {
                let conn = if last { "└─ " } else { "├─ " };
                let gutter = if last {
                    format!("{child_gutter}   ")
                } else {
                    format!("{child_gutter}│  ")
                };
                (format!("{child_gutter}{conn}"), gutter)
            } else {
                (child_gutter.clone(), child_gutter.clone())
            };
            walk(
                kid,
                next_prefix,
                next_gutter,
                children,
                folded,
                filter,
                query,
                visited,
                out,
            );
        }
    }

    let roots = children.get(&None).map(Vec::as_slice).unwrap_or(&[]);
    let multi_roots = roots.len() > 1;
    for (idx, &root) in roots.iter().enumerate() {
        let last = idx + 1 == roots.len();
        let (prefix, gutter) = if multi_roots {
            let conn = if last { "└─ " } else { "├─ " };
            let gutter = if last { "   " } else { "│  " };
            (conn.to_string(), gutter.to_string())
        } else {
            (String::new(), String::new())
        };
        walk(
            root,
            prefix,
            gutter,
            &children,
            folded,
            filter,
            query,
            &mut visited,
            &mut flat,
        );
    }
    flat
}

pub(super) fn filtered_forks(app: &App) -> Vec<&SessionEntryChoice> {
    let query = &app.modal.selector().query;
    app.session
        .fork_choices
        .iter()
        .filter(|choice| {
            let hay = format!("{} {}", choice.label, choice.description);
            selector_query_matches(&hay, query)
        })
        .collect()
}

pub(super) fn filtered_login_providers(app: &App) -> Vec<&crate::commands::auth::AuthProviderInfo> {
    let query = &app.modal.selector().query;
    app.session
        .login_providers
        .iter()
        .filter(|provider| selector_query_matches(&provider.id, query))
        .collect()
}

pub(super) fn filtered_logout_providers(
    app: &App,
) -> Vec<&crate::commands::auth::AuthProviderInfo> {
    let query = &app.modal.selector().query;
    app.session
        .logout_providers
        .iter()
        .filter(|provider| selector_query_matches(&provider.id, query))
        .collect()
}

pub(super) fn filtered_setting_rows(app: &App) -> Vec<settings_view::SettingRowKind> {
    let query = &app.modal.selector().query;
    settings_view::SettingRowKind::ALL
        .iter()
        .copied()
        .filter(|row| {
            let hay = format!(
                "{} {} {}",
                row.label(),
                row.description(),
                app.host
                    .ui_settings
                    .value_label(*row, &app.session.thinking)
            );
            selector_query_matches(&hay, query)
        })
        .collect()
}

pub(super) fn filtered_themes(app: &App) -> Vec<&String> {
    let query = &app.modal.selector().query;
    let current_appearance = app.viewport.appearance.get();
    let mut matches: Vec<&String> = app
        .host
        .available_themes
        .iter()
        .filter(|name| {
            let desc = crate::tui::theme::builtin_theme_description(name).unwrap_or("Custom theme");
            selector_query_matches(&format!("{name} {desc}"), query)
        })
        .collect();
    matches.sort_by_key(|name| {
        if name.eq_ignore_ascii_case(crate::tui::theme::SYSTEM_THEME_NAME) {
            0u8
        } else {
            match crate::tui::theme::builtin_theme_appearance(name) {
                Some(appearance) if appearance == current_appearance => 1,
                None => 2,
                Some(_) => 3,
            }
        }
    });
    matches
}

pub(super) fn filtered_hotkeys(app: &App) -> Vec<(String, String)> {
    let query = &app.modal.selector().query;
    app.host
        .keybindings
        .hotkey_rows()
        .into_iter()
        .filter(|(keys, desc)| selector_query_matches(&format!("{keys} {desc}"), query))
        .collect()
}

pub(super) fn filtered_scoped_models(app: &App) -> Vec<(usize, &(String, String, bool))> {
    let query = &app.modal.selector().query;
    app.modal
        .scoped_models_picker
        .items
        .iter()
        .enumerate()
        .filter(|(_, (key, name, _))| selector_query_matches(&format!("{key} {name}"), query))
        .collect()
}
