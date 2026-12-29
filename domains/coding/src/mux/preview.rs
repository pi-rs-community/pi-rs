//! Lightweight session preview scanning, JSONL discovery, and search snippet helpers
//! shared by `CodingSessionPool` and `pi-daemon`.

use std::collections::HashSet;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use pi::session::{Session, SessionDocument, SessionEntry, SessionRecord, SessionSummary};
use pi_core::{ContentBlock, Message};
use serde_json::Value;

const DREAM_SESSION_FILENAME: &str = "dream.jsonl";
const PREVIEW_HEAD_BYTES: usize = 512 * 1024;
const PREVIEW_TAIL_BYTES: usize = 128 * 1024;
const MAX_FIRST_USER_PREVIEW_CHARS: usize = 120;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct JsonlSummaryPreview {
    pub(crate) name: Option<String>,
    pub(crate) first_user_message: Option<String>,
    pub(crate) workspace_preset: Option<String>,
}

pub fn discover_jsonl_files(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    let mut visited = HashSet::new();
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_symlink() {
                continue;
            }
            if meta.is_dir() {
                if path.file_name().and_then(|n| n.to_str()) == Some("isolated") {
                    continue;
                }
                if visited.insert(path.clone()) {
                    stack.push(path);
                }
            } else if meta.is_file()
                && path.extension().and_then(|e| e.to_str()) == Some("jsonl")
                && path.file_name().and_then(|n| n.to_str()) != Some(DREAM_SESSION_FILENAME)
            {
                out.push(path);
            }
        }
    }
    out
}

pub fn file_mtime_ms(path: &Path) -> Option<i64> {
    let modified = fs::metadata(path).ok()?.modified().ok()?;
    let dur = modified.duration_since(UNIX_EPOCH).ok()?;
    i64::try_from(dur.as_millis()).ok()
}

pub(crate) fn extract_summary_cwd(sum: &SessionSummary) -> Option<String> {
    sum.wire_fields
        .get("cwd")
        .and_then(|raw| serde_json::from_str::<String>(raw.get()).ok())
}

pub(crate) fn extract_doc_preview_and_stats(doc: &SessionDocument) -> (Option<String>, usize, u64) {
    let mut first_user: Option<String> = None;
    let mut msg_count = 0usize;
    let mut approx_bytes = 0u64;
    for rec in &doc.entries {
        if let SessionEntry::Message(m) = rec.entry.as_ref() {
            msg_count += 1;
            if let Some(std_msg) = m.message.as_standard() {
                let text: String = match std_msg {
                    Message::User(u) => u
                        .content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    Message::Assistant(a) => a
                        .content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    Message::ToolResult(t) => t
                        .content
                        .iter()
                        .filter_map(|b| match b {
                            ContentBlock::Text(txt) => Some(txt.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                    _ => String::new(),
                };
                approx_bytes = approx_bytes.saturating_add(text.len() as u64);
                if first_user.is_none() && matches!(std_msg, Message::User(_)) {
                    let trimmed = text.trim();
                    if !trimmed.is_empty() {
                        first_user = Some(trimmed.chars().take(160).collect());
                    }
                }
            }
        }
    }
    (first_user, msg_count, approx_bytes.max(1))
}

pub(crate) fn user_entry_text(record: &SessionRecord) -> Option<String> {
    let SessionEntry::Message(m) = record.entry.as_ref() else {
        return None;
    };
    let Message::User(u) = m.message.as_standard()? else {
        return None;
    };
    let text = u
        .content
        .iter()
        .filter_map(|b| match b {
            ContentBlock::Text(t) => Some(t.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    (!text.is_empty()).then_some(text)
}

pub(crate) fn is_git_worktree_dir(dir: &Path) -> bool {
    dir.join(".git").is_file()
}

pub(crate) fn find_case_insensitive_span(
    haystack: &str,
    lower_needle: &str,
) -> Option<(usize, usize)> {
    if lower_needle.is_empty() {
        return None;
    }
    let lowered = haystack.to_lowercase();
    let lower_pos = lowered.find(lower_needle)?;
    if lowered.len() == haystack.len() {
        return Some((lower_pos, lower_pos + lower_needle.len()));
    }
    let char_offset = lowered[..lower_pos].chars().count();
    let needle_chars = lower_needle.chars().count();
    let start = haystack
        .char_indices()
        .nth(char_offset)
        .map_or(0, |(idx, _)| idx);
    let end = haystack
        .char_indices()
        .nth(char_offset + needle_chars)
        .map_or(haystack.len(), |(idx, _)| idx);
    Some((start, end))
}

pub(crate) fn clip_search_excerpt(
    line: &str,
    match_start: usize,
    match_end: usize,
    max_chars: usize,
) -> (String, usize, usize) {
    let total_chars = line.chars().count();
    if total_chars <= max_chars {
        return (line.to_owned(), match_start, match_end);
    }
    let start_char = line[..match_start].chars().count();
    let window_start_char = start_char.saturating_sub(max_chars / 3);
    let window_end_char = (window_start_char + max_chars).min(total_chars);
    let byte_start = line
        .char_indices()
        .nth(window_start_char)
        .map_or(0, |(i, _)| i);
    let byte_end = line
        .char_indices()
        .nth(window_end_char)
        .map_or(line.len(), |(i, _)| i);
    let slice = &line[byte_start..byte_end];
    let adj_start = match_start.saturating_sub(byte_start).min(slice.len());
    let adj_end = match_end.saturating_sub(byte_start).min(slice.len());
    (slice.to_owned(), adj_start, adj_end)
}

pub(crate) fn scan_jsonl_summary_preview(path: &Path) -> JsonlSummaryPreview {
    let Ok(mut file) = fs::File::open(path) else {
        return JsonlSummaryPreview::default();
    };
    let Ok(size_u64) = file.metadata().map(|m| m.len()) else {
        return JsonlSummaryPreview::default();
    };
    if size_u64 == 0 {
        return JsonlSummaryPreview::default();
    }

    let (head_bytes, tail_bytes) = if size_u64 <= (PREVIEW_HEAD_BYTES + PREVIEW_TAIL_BYTES) as u64 {
        let mut all = Vec::with_capacity(size_u64 as usize);
        if file.read_to_end(&mut all).is_err() {
            return JsonlSummaryPreview::default();
        }
        (all, Vec::new())
    } else {
        let mut head = vec![0u8; PREVIEW_HEAD_BYTES];
        let n = file.read(&mut head).unwrap_or(0);
        head.truncate(n);
        if head.last() != Some(&b'\n')
            && let Some(pos) = head.iter().rposition(|&b| b == b'\n')
        {
            head.truncate(pos);
        }

        let tail_start = size_u64.saturating_sub(PREVIEW_TAIL_BYTES as u64);
        let read_start = tail_start.saturating_sub(1);
        let mut tail = Vec::new();
        if file.seek(SeekFrom::Start(read_start)).is_ok()
            && file.read_to_end(&mut tail).is_ok()
            && !tail.is_empty()
        {
            let starts_at_boundary = tail_start == 0 || tail[0] == b'\n';
            if tail_start > 0 {
                tail.remove(0);
            }
            if !starts_at_boundary {
                if let Some(pos) = tail.iter().position(|&b| b == b'\n') {
                    tail.drain(..=pos);
                } else {
                    tail.clear();
                }
            }
        }
        (head, tail)
    };

    let mut preview = JsonlSummaryPreview::default();
    for line in head_bytes.split(|&b| b == b'\n') {
        ingest_preview_line(line, false, &mut preview);
    }
    for line in tail_bytes.split(|&b| b == b'\n') {
        ingest_preview_line(line, true, &mut preview);
    }
    preview
}

fn ingest_preview_line(line: &[u8], is_tail: bool, preview: &mut JsonlSummaryPreview) {
    if line.is_empty() || line.iter().all(|b| b.is_ascii_whitespace()) {
        return;
    }
    if is_tail
        && preview.first_user_message.is_some()
        && !bytes_contain(line, b"\"fact\"")
        && !bytes_contain(line, b"\"session_info\"")
    {
        return;
    }

    let Ok(value) = serde_json::from_slice::<Value>(line) else {
        return;
    };

    if let Some(kind) = value.get("kind").and_then(Value::as_str) {
        match kind {
            "header" => {
                if preview.workspace_preset.is_none()
                    && let Some(preset) = value
                        .get("metadata")
                        .and_then(|m| m.get("pi-rs.workspace-preset"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                {
                    preview.workspace_preset = Some(preset.to_owned());
                }
            }
            "entry" => {
                if preview.first_user_message.is_none()
                    && value.get("type").and_then(Value::as_str) == Some("message")
                {
                    let is_main_lane = value
                        .get("lane")
                        .and_then(Value::as_str)
                        .is_none_or(|lane| lane == "main");
                    if is_main_lane
                        && let Some(msg) = value.get("message")
                        && msg.get("role").and_then(Value::as_str) == Some("user")
                        && let Some(text) = extract_user_message_preview(msg)
                    {
                        preview.first_user_message = Some(text);
                    }
                }
            }
            "fact" if value.get("fact").and_then(Value::as_str) == Some("name") => {
                preview.name = value
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
            }
            _ => {}
        }
        return;
    }

    match value.get("type").and_then(Value::as_str) {
        Some("session_info") => {
            if let Some(name) = value
                .get("name")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                preview.name = Some(name.to_owned());
            }
        }
        Some("message") => {
            if preview.first_user_message.is_none()
                && let Some(msg) = value.get("message")
                && msg.get("role").and_then(Value::as_str) == Some("user")
                && let Some(text) = extract_user_message_preview(msg)
            {
                preview.first_user_message = Some(text);
            }
        }
        _ => {}
    }
}

pub(crate) fn first_user_message_from_session(session: &Session) -> Option<String> {
    let messages = session.context_messages().ok()?;
    for msg in &messages {
        if let Some(display) = msg.display_text()
            && let Some(cleaned) = clean_prompt_preview(display)
        {
            return Some(cleaned);
        }
        if let Some(Message::User(user)) = msg.as_standard() {
            let mut parts = Vec::new();
            for block in &user.content {
                if let ContentBlock::Text(text) = block
                    && !text.text.trim().is_empty()
                {
                    parts.push(text.text.as_str());
                }
            }
            if !parts.is_empty()
                && let Some(cleaned) = clean_prompt_preview(&parts.join("\n"))
            {
                return Some(cleaned);
            }
        }
    }
    None
}

fn extract_user_message_preview(message: &Value) -> Option<String> {
    if let Some(display) = message
        .get("piRs")
        .and_then(|v| v.get("displayText"))
        .and_then(Value::as_str)
        && let Some(cleaned) = clean_prompt_preview(display)
    {
        return Some(cleaned);
    }

    let content = message.get("content")?;
    if let Some(raw) = content.as_str() {
        return clean_prompt_preview(raw);
    }
    if let Some(blocks) = content.as_array() {
        let mut parts = Vec::new();
        for block in blocks {
            let kind = block.get("type").and_then(Value::as_str);
            if (kind.is_none() || kind == Some("text"))
                && let Some(text) = block.get("text").and_then(Value::as_str)
                && !text.trim().is_empty()
            {
                parts.push(text);
            }
        }
        if !parts.is_empty() {
            return clean_prompt_preview(&parts.join("\n"));
        }
    }
    None
}

fn clean_prompt_preview(raw: &str) -> Option<String> {
    let mut rest = raw.trim_start();
    let mut fallback_preview: Option<String> = None;

    while rest.starts_with("<pie-context") {
        let Some(open_end) = rest.find('>') else {
            break;
        };
        let open_tag = &rest[..open_end];
        if let Some(attr) = extract_xml_attr(open_tag, "preview")
            && !attr.is_empty()
        {
            fallback_preview = Some(attr);
        }
        let after_open = &rest[open_end + 1..];
        let Some(close_rel) = after_open.find("</pie-context>") else {
            break;
        };
        rest = after_open[close_rel + "</pie-context>".len()..].trim_start();
    }

    let candidate = if !rest.trim().is_empty() {
        rest
    } else if let Some(ref preview) = fallback_preview {
        preview.as_str()
    } else {
        raw
    };

    single_line_snippet(candidate, MAX_FIRST_USER_PREVIEW_CHARS)
}

fn extract_xml_attr(open_tag: &str, name: &str) -> Option<String> {
    let needle = format!("{name}=\"");
    let start = open_tag.find(&needle)? + needle.len();
    let rest = &open_tag[start..];
    let end = rest.find('"')?;
    let raw = &rest[..end];
    Some(
        raw.replace("&#10;", " ")
            .replace("&#13;", " ")
            .replace("&quot;", "\"")
            .replace("&lt;", "<")
            .replace("&gt;", ">")
            .replace("&amp;", "&"),
    )
}

fn single_line_snippet(raw: &str, max_chars: usize) -> Option<String> {
    let mut out = String::new();
    let mut count = 0usize;
    let mut pending_space = false;

    for ch in raw.chars() {
        if ch.is_whitespace() {
            if !out.is_empty() {
                pending_space = true;
            }
            continue;
        }
        if ch.is_control() {
            continue;
        }
        if pending_space {
            if count + 1 >= max_chars {
                out.push('…');
                return Some(out);
            }
            out.push(' ');
            count += 1;
            pending_space = false;
        }
        if count >= max_chars {
            out.push('…');
            return Some(out);
        }
        out.push(ch);
        count += 1;
    }

    if out.is_empty() { None } else { Some(out) }
}

fn bytes_contain(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn scans_v4_header_preset_first_user_message_and_latest_name_fact() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.jsonl");
        let lines = [
            json!({
                "kind": "header",
                "version": 4,
                "id": "sess-1",
                "createdAt": 1000,
                "cwd": "/tmp",
                "metadata": { "pi-rs.workspace-preset": "my-preset" }
            })
            .to_string(),
            json!({
                "kind": "entry",
                "seq": 1,
                "id": "e1",
                "timestamp": 1001,
                "type": "message",
                "message": {
                    "role": "user",
                    "content": [{ "type": "text", "text": "<pie-context preview=\"ignored\">meta</pie-context>\nHello   world\nsecond line" }]
                }
            })
            .to_string(),
            json!({
                "kind": "fact",
                "seq": 2,
                "fact": "name",
                "name": "First Name"
            })
            .to_string(),
            json!({
                "kind": "fact",
                "seq": 3,
                "fact": "name",
                "name": "Final Name"
            })
            .to_string(),
        ];
        fs::write(&path, lines.join("\n") + "\n").unwrap();

        let preview = scan_jsonl_summary_preview(&path);
        assert_eq!(preview.workspace_preset.as_deref(), Some("my-preset"));
        assert_eq!(
            preview.first_user_message.as_deref(),
            Some("Hello world second line")
        );
        assert_eq!(preview.name.as_deref(), Some("Final Name"));
    }

    #[test]
    fn respects_pirs_display_text_and_null_name_clear() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s2.jsonl");
        let lines = [
            json!({"kind": "header", "version": 4, "id": "sess-2", "createdAt": 1000}).to_string(),
            json!({
                "kind": "entry",
                "seq": 1,
                "id": "e1",
                "timestamp": 1001,
                "type": "message",
                "message": {
                    "role": "user",
                    "content": "<pie-context preview=\"fallback\">raw</pie-context>",
                    "piRs": { "displayText": "Clean Display Title" }
                }
            })
            .to_string(),
            json!({"kind": "fact", "seq": 2, "fact": "name", "name": "Temp"}).to_string(),
            json!({"kind": "fact", "seq": 3, "fact": "name", "name": null}).to_string(),
        ];
        fs::write(&path, lines.join("\n") + "\n").unwrap();

        let preview = scan_jsonl_summary_preview(&path);
        assert_eq!(
            preview.first_user_message.as_deref(),
            Some("Clean Display Title")
        );
        assert_eq!(preview.name, None);
    }

    #[test]
    fn skips_isolated_subagent_dirs_and_strips_control_chars() {
        let dir = tempfile::tempdir().unwrap();
        let main_file = dir.path().join("main.jsonl");
        let isolated_dir = dir.path().join("isolated");
        fs::create_dir_all(&isolated_dir).unwrap();
        let isolated_file = isolated_dir.join("child.jsonl");
        fs::write(&main_file, "{}\n").unwrap();
        fs::write(&isolated_file, "{}\n").unwrap();

        let found = discover_jsonl_files(dir.path());
        assert_eq!(found, vec![main_file]);
        assert_eq!(
            clean_prompt_preview("hi\u{0007}\u{001b} there"),
            Some("hi there".to_owned())
        );
    }
}
