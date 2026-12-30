//! Session picker, tree, and fork catalog discovery for `/resume`, `/tree`, and `/fork`.

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use pi_core::Message;
use pi_session::{EntryOrder, EntryQuery, Session, SessionEntry};

use crate::transcript::user_text;
use crate::workspace_meta::{assistant_text, header_cwd, parse_workspace_preset_metadata};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionChoice {
    pub path: PathBuf,
    pub id: String,
    pub parent_session_id: Option<String>,
    pub cwd: PathBuf,
    pub workspace_preset: Option<String>,
    pub name: Option<String>,
    pub first_message: String,
    pub message_count: u64,
    pub modified_at_ms: u64,
    pub current: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionEntryChoice {
    pub id: String,
    pub parent_id: Option<String>,
    pub role: String,
    pub label_tag: Option<String>,
    pub seq: u64,
    pub is_active_path: bool,
    pub label: String,
    pub description: String,
    pub current: bool,
}

pub fn session_entry_choices(
    session: &Session,
) -> (Vec<SessionEntryChoice>, Vec<SessionEntryChoice>) {
    let current = session.history().leaf_id();
    let (records, labels) = match session.history().load() {
        Ok(document) => {
            let mut entries = document.entries;
            entries.sort_by_key(|record| record.seq);
            (entries, document.labels)
        }
        Err(_) => (
            session
                .history()
                .find_entries(&EntryQuery {
                    order: EntryOrder::OldestFirst,
                    ..EntryQuery::default()
                })
                .unwrap_or_default(),
            HashMap::new(),
        ),
    };

    let parent_by_id: HashMap<&str, Option<&str>> = records
        .iter()
        .map(|record| (record.id.as_str(), record.parent_id.as_deref()))
        .collect();
    let mut active_path = HashSet::<String>::new();
    let mut cursor = current.as_deref();
    while let Some(id) = cursor {
        if !active_path.insert(id.to_string()) {
            break;
        }
        cursor = parent_by_id.get(id).copied().flatten();
    }

    let mut tree = Vec::new();
    let mut forks = Vec::new();
    for record in records {
        let (role, label) = match record.entry.as_ref() {
            SessionEntry::Message(entry) => {
                let role_str = match entry.message.role() {
                    "user" => "user",
                    "assistant" => "assistant",
                    "toolResult" | "tool" => "tool",
                    other => other,
                };
                let text = entry
                    .message
                    .as_standard()
                    .map(message_choice_text)
                    .unwrap_or_else(|| format!("{} message", entry.message.role()));
                (role_str.to_string(), text)
            }
            SessionEntry::CustomMessage(message) => {
                ("custom".to_string(), message.custom_type.clone())
            }
            SessionEntry::ModelChange(change) => (
                "model".to_string(),
                format!("Model: {}/{}", change.provider, change.model_id),
            ),
            SessionEntry::ThinkingLevelChange(change) => (
                "thinking".to_string(),
                format!("Thinking: {}", change.thinking_level),
            ),
            SessionEntry::ActiveToolsChange(_) => {
                ("other".to_string(), "Active tools changed".to_string())
            }
            SessionEntry::Compaction(_) => {
                ("compaction".to_string(), "Compaction summary".to_string())
            }
            SessionEntry::BranchSummary(_) => ("branch".to_string(), "Branch summary".to_string()),
            SessionEntry::Custom(change) => ("custom".to_string(), change.custom_type.clone()),
            SessionEntry::ContextEdit(_) => ("other".to_string(), "Context edited".to_string()),
        };
        let id = record.id.clone();
        let choice = SessionEntryChoice {
            current: current.as_deref() == Some(id.as_str()),
            is_active_path: active_path.contains(&id),
            parent_id: record.parent_id.clone(),
            label_tag: labels.get(&id).cloned(),
            seq: record.seq,
            role,
            id,
            label,
            description: format!("entry {}", record.seq),
        };
        if choice.role == "user" {
            forks.push(choice.clone());
        }
        tree.push(choice);
    }
    (tree, forks)
}

fn message_choice_text(message: &Message) -> String {
    match message {
        Message::System(_) => "System instructions".into(),
        Message::User(message) => user_text(&message.content),
        Message::Assistant(_) => {
            assistant_text(message).unwrap_or_else(|| "Assistant message".to_string())
        }
        Message::ToolResult(message) => format!("Tool result: {}", message.tool_name),
        Message::Custom(message) => format!("{} message", message.custom_type),
    }
}

fn compact_path_with_home(path: &str, home: Option<&Path>) -> String {
    let Some(home) = home.and_then(Path::to_str).filter(|h| !h.is_empty()) else {
        return path.to_string();
    };
    let home_trimmed = home.trim_end_matches(['/', '\\']);
    if home_trimmed.is_empty() {
        return path.to_string();
    }
    path.strip_prefix(home_trimmed)
        .filter(|suffix| suffix.is_empty() || suffix.starts_with(['/', '\\']))
        .map_or_else(|| path.to_string(), |suffix| format!("~{suffix}"))
}

pub fn compact_path(path: &str) -> String {
    let home = pi_core::path::user_home_dir();
    compact_path_with_home(path, home.as_deref())
}

pub fn discover_session_choices(current_path: &Path, current_cwd: &Path) -> Vec<SessionChoice> {
    discover_session_choices_for_workspace(current_path, current_cwd, None, false)
}

#[allow(dead_code)]
pub fn discover_session_choices_with_scope(
    current_path: &Path,
    current_cwd: &Path,
    all_folders: bool,
) -> Vec<SessionChoice> {
    discover_session_choices_for_workspace(current_path, current_cwd, None, all_folders)
}

const PARALLEL_SESSION_DISCOVER_MIN_FILES: usize = 16;
const PARALLEL_SESSION_DISCOVER_MAX_WORKERS: usize = 12;
const PARALLEL_SESSION_DISCOVER_TILE_SIZE: usize = 8;

pub fn discover_session_choices_for_workspace(
    current_path: &Path,
    current_cwd: &Path,
    current_workspace_preset: Option<&str>,
    all_folders: bool,
) -> Vec<SessionChoice> {
    let root = session_catalog_root(current_path);
    let paths = session_catalog_paths(&root);
    if paths.is_empty() {
        return Vec::new();
    }
    let current_path = canonical_path(current_path);
    let current_cwd = canonical_path(current_cwd);
    let tile_count = paths.len().div_ceil(PARALLEL_SESSION_DISCOVER_TILE_SIZE);
    let workers = if paths.len() >= PARALLEL_SESSION_DISCOVER_MIN_FILES {
        std::thread::available_parallelism()
            .map_or(1, usize::from)
            .clamp(1, PARALLEL_SESSION_DISCOVER_MAX_WORKERS)
            .min(tile_count)
    } else {
        1
    };

    let mut choices = if workers <= 1 {
        let mut canonical_cache = HashMap::<PathBuf, PathBuf>::new();
        let mut header_buf = Vec::with_capacity(512);
        let mut body_buf = Vec::new();
        paths
            .iter()
            .filter_map(|path| {
                summarize_session_choice(
                    path,
                    &current_path,
                    &current_cwd,
                    current_workspace_preset,
                    all_folders,
                    &mut canonical_cache,
                    &mut header_buf,
                    &mut body_buf,
                )
            })
            .collect::<Vec<_>>()
    } else {
        let next_tile = AtomicUsize::new(0);
        let collected = Mutex::new(Vec::<SessionChoice>::new());
        std::thread::scope(|scope| {
            let run_worker = || {
                let mut canonical_cache = HashMap::<PathBuf, PathBuf>::new();
                let mut header_buf = Vec::with_capacity(512);
                let mut body_buf = Vec::new();
                let mut local = Vec::new();
                loop {
                    let tile_idx = next_tile.fetch_add(1, Ordering::Relaxed);
                    if tile_idx >= tile_count {
                        break;
                    }
                    let start = tile_idx * PARALLEL_SESSION_DISCOVER_TILE_SIZE;
                    let end = (start + PARALLEL_SESSION_DISCOVER_TILE_SIZE).min(paths.len());
                    for path in &paths[start..end] {
                        if let Some(choice) = summarize_session_choice(
                            path,
                            &current_path,
                            &current_cwd,
                            current_workspace_preset,
                            all_folders,
                            &mut canonical_cache,
                            &mut header_buf,
                            &mut body_buf,
                        ) {
                            local.push(choice);
                        }
                    }
                }
                if !local.is_empty() {
                    collected
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .extend(local);
                }
            };
            let mut handles = Vec::with_capacity(workers - 1);
            for _ in 1..workers {
                handles.push(scope.spawn(run_worker));
            }
            run_worker();
            for handle in handles {
                handle.join().expect("session catalog worker panicked");
            }
        });
        collected
            .into_inner()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    };
    choices.sort_by(|left, right| {
        right
            .modified_at_ms
            .cmp(&left.modified_at_ms)
            .then_with(|| left.id.cmp(&right.id))
    });
    choices
}

pub async fn rename_session_file(path: &Path, new_name: Option<String>) -> Result<(), String> {
    let opened = pi_session_store::open_jsonl_journal(path)
        .await
        .map_err(|error| error.to_string())?;
    let log = pi_session::SessionStore::from_opened(opened, tokio::runtime::Handle::current())
        .map_err(|error| error.to_string())?;
    log.set_name(new_name)
        .await
        .map_err(|error| error.to_string())
}

pub async fn delete_session_file(path: &Path) -> Result<(), String> {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || std::fs::remove_file(&path))
        .await
        .map_err(|error| format!("session delete task failed: {error}"))?
        .map_err(|error| error.to_string())
}

fn canonical_path_cached(path: &Path, cache: &mut HashMap<PathBuf, PathBuf>) -> PathBuf {
    if let Some(cached) = cache.get(path) {
        return cached.clone();
    }
    let resolved = canonical_path(path);
    cache.insert(path.to_path_buf(), resolved.clone());
    resolved
}

#[derive(serde::Deserialize)]
struct FactNameSummaryLine {
    fact: Option<String>,
    name: Option<String>,
}

#[derive(serde::Deserialize)]
struct UserEntryMessageLine {
    message: Message,
}

#[derive(serde::Deserialize)]
struct FallbackSummaryLine {
    kind: String,
    #[serde(rename = "type")]
    entry_type: Option<String>,
    fact: Option<String>,
    name: Option<String>,
    message: Option<Message>,
}

fn read_first_line_and_leftover(
    file: &mut std::fs::File,
    header_buf: &mut Vec<u8>,
    leftover_buf: &mut Vec<u8>,
) -> Option<()> {
    header_buf.clear();
    leftover_buf.clear();
    let mut chunk = [0_u8; 512];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => {
                let slice = &chunk[..read];
                if let Some(pos) = slice.iter().position(|&b| b == b'\n') {
                    header_buf.extend_from_slice(&slice[..pos]);
                    if pos + 1 < read {
                        leftover_buf.extend_from_slice(&slice[pos + 1..]);
                    }
                    break;
                }
                header_buf.extend_from_slice(slice);
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    }
    if header_buf.ends_with(b"\r") {
        header_buf.pop();
    }
    (!header_buf.is_empty()).then_some(())
}

#[allow(clippy::too_many_arguments)]
fn summarize_session_choice(
    path: &Path,
    current_path: &Path,
    current_cwd: &Path,
    current_workspace_preset: Option<&str>,
    all_folders: bool,
    canonical_cache: &mut HashMap<PathBuf, PathBuf>,
    header_buf: &mut Vec<u8>,
    body_buf: &mut Vec<u8>,
) -> Option<SessionChoice> {
    let mut file = std::fs::File::open(path).ok()?;
    read_first_line_and_leftover(&mut file, header_buf, body_buf)?;
    let header_line = std::str::from_utf8(header_buf).ok()?;
    let header: pi_session::SessionHeader = serde_json::from_str(header_line).ok()?;
    let header_cwd = header_cwd(&header)?;
    let (header_preset, _) = parse_workspace_preset_metadata(header.metadata.as_ref());
    if !all_folders {
        let matches_scope = match current_workspace_preset {
            Some(active) => header_preset.as_deref() == Some(active),
            None => {
                header_preset.is_none()
                    && canonical_path_cached(&header_cwd, canonical_cache) == current_cwd
            }
        };
        if !matches_scope {
            return None;
        }
    }

    let metadata = file.metadata().ok();
    let modified_at_ms = metadata
        .as_ref()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        });
    if let Some(len) = metadata
        .as_ref()
        .and_then(|m| usize::try_from(m.len()).ok())
        && body_buf.capacity() < len
    {
        body_buf.reserve(len - body_buf.len());
    }
    let _ = file.read_to_end(body_buf);

    let mut message_count = 0u64;
    let mut first_message: Option<String> = None;
    let mut name: Option<String> = None;

    for raw_line in body_buf.split(|&b| b == b'\n') {
        let Ok(line) = std::str::from_utf8(raw_line) else {
            break;
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with(r#"{"kind":"entry","#) {
            let head_end = trimmed
                .find(r#""message":{"#)
                .or_else(|| trimmed.find(r#""data":{"#))
                .unwrap_or_else(|| trimmed.floor_char_boundary(256));
            let head = &trimmed[..head_end];
            if head.contains(r#""type":"message""#) {
                message_count = message_count.saturating_add(1);
                if first_message.is_none()
                    && let Some(message_start) = trimmed.find(r#""message":{"#)
                    && trimmed[message_start
                        ..trimmed.floor_char_boundary(message_start.saturating_add(128))]
                        .contains(r#""role":"user""#)
                    && let Ok(parsed) = serde_json::from_str::<UserEntryMessageLine>(trimmed)
                {
                    first_message = normalized_user_summary(&parsed.message);
                }
                continue;
            }
            if head.contains(r#""type":"#) {
                continue;
            }
        } else if trimmed.starts_with(r#"{"kind":"fact","#) {
            if let Ok(parsed) = serde_json::from_str::<FactNameSummaryLine>(trimmed)
                && parsed.fact.as_deref() == Some("name")
            {
                name = parsed.name;
            }
            continue;
        } else if trimmed.starts_with(r#"{"kind":"record","#)
            || trimmed.starts_with(r#"{"kind":"lane","#)
        {
            continue;
        }

        let Ok(parsed) = serde_json::from_str::<FallbackSummaryLine>(trimmed) else {
            continue;
        };
        if parsed.kind == "entry" && parsed.entry_type.as_deref() == Some("message") {
            message_count = message_count.saturating_add(1);
            if first_message.is_none()
                && let Some(message) = parsed.message.as_ref()
            {
                first_message = normalized_user_summary(message);
            }
        } else if parsed.kind == "fact" && parsed.fact.as_deref() == Some("name") {
            name = parsed.name;
        }
    }

    Some(SessionChoice {
        current: canonical_path_cached(path, canonical_cache) == current_path,
        path: path.to_path_buf(),
        id: header.id,
        parent_session_id: header.parent_session_id,
        cwd: header_cwd,
        workspace_preset: header_preset,
        name: name.and_then(|value| {
            let trimmed = value.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        }),
        first_message: first_message.unwrap_or_else(|| "(no messages)".to_string()),
        message_count,
        modified_at_ms,
    })
}

fn normalized_user_summary(message: &Message) -> Option<String> {
    let Message::User(user) = message else {
        return None;
    };
    let text = user_text(&user.content);
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    (!text.is_empty()).then_some(text)
}

pub fn session_catalog_root(current_path: &Path) -> PathBuf {
    let parent = current_path.parent().unwrap_or_else(|| Path::new("."));
    let encoded_cwd_directory = parent
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with("--") && name.ends_with("--"));
    if encoded_cwd_directory {
        parent.parent().unwrap_or(parent).to_path_buf()
    } else {
        parent.to_path_buf()
    }
}

pub fn session_catalog_paths(root: &Path) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(root) else {
        return Vec::new();
    };
    let mut paths = Vec::new();
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        match entry.file_type().ok() {
            Some(ft) if ft.is_file() => {
                if path.extension() == Some(OsStr::new("jsonl")) {
                    paths.push(path);
                }
            }
            Some(ft) if ft.is_dir() => {
                collect_dir_jsonl_paths(&path, &mut paths);
            }
            _ => {
                if is_jsonl_file(&path) {
                    paths.push(path);
                } else if path.is_dir() {
                    collect_dir_jsonl_paths(&path, &mut paths);
                }
            }
        }
    }
    paths
}

fn collect_dir_jsonl_paths(dir: &Path, paths: &mut Vec<PathBuf>) {
    let Ok(children) = std::fs::read_dir(dir) else {
        return;
    };
    for child in children.filter_map(Result::ok) {
        let path = child.path();
        if path.extension() != Some(OsStr::new("jsonl")) {
            continue;
        }
        let is_file = match child.file_type().ok() {
            Some(ft) if ft.is_file() => true,
            Some(ft) if ft.is_dir() => false,
            _ => path.is_file(),
        };
        if is_file {
            paths.push(path);
        }
    }
}

pub fn is_jsonl_file(path: &Path) -> bool {
    path.extension() == Some(OsStr::new("jsonl")) && path.is_file()
}

pub fn canonical_path(path: &Path) -> PathBuf {
    std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf())
}

pub fn format_session_age(modified_at_ms: u64, now_ms: u64) -> String {
    let elapsed_ms = now_ms.saturating_sub(modified_at_ms);
    let minutes = elapsed_ms / 60_000;
    let hours = elapsed_ms / 3_600_000;
    let days = elapsed_ms / 86_400_000;
    if minutes < 1 {
        "now".to_string()
    } else if minutes < 60 {
        format!("{minutes}m")
    } else if hours < 24 {
        format!("{hours}h")
    } else if days < 7 {
        format!("{days}d")
    } else if days < 30 {
        format!("{}w", days / 7)
    } else if days < 365 {
        format!("{}mo", days / 30)
    } else {
        format!("{}y", days / 365)
    }
}

pub fn unix_time_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |duration| {
            u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
        })
}

#[cfg(test)]
mod tests {
    use super::compact_path_with_home;
    use std::path::Path;

    #[test]
    fn compact_path_supports_unix_and_windows_home_roots() {
        assert_eq!(
            compact_path_with_home("/Users/dev/project", Some(Path::new("/Users/dev"))),
            "~/project"
        );
        assert_eq!(
            compact_path_with_home("/Users/dev", Some(Path::new("/Users/dev/"))),
            "~"
        );
        assert_eq!(
            compact_path_with_home(r"C:\Users\dev\project", Some(Path::new(r"C:\Users\dev"))),
            r"~\project"
        );
        assert_eq!(
            compact_path_with_home(r"C:\Users\dev", Some(Path::new(r"C:\Users\dev\"))),
            "~"
        );
        assert_eq!(
            compact_path_with_home(r"C:\Users\dev2\project", Some(Path::new(r"C:\Users\dev"))),
            r"C:\Users\dev2\project"
        );
        assert_eq!(
            compact_path_with_home("/etc/hosts", Some(Path::new("/"))),
            "/etc/hosts"
        );
    }
}
