use std::collections::HashSet;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use super::{MAX_FILENAME_BYTES, MAX_MESSAGE_ID_BYTES, MAX_PRESERVED_EXT_BYTES};

/// Sanitizes an untrusted Feishu `message_id` into a guaranteed single normal path segment.
pub(crate) fn sanitize_message_id_segment(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut cleaned = String::with_capacity(trimmed.len().min(MAX_MESSAGE_ID_BYTES));
    for ch in trimmed.chars() {
        if cleaned.len() >= MAX_MESSAGE_ID_BYTES {
            break;
        }
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            cleaned.push(ch);
        } else {
            cleaned.push('_');
        }
    }
    while cleaned.contains("..") {
        cleaned = cleaned.replace("..", "_");
    }
    let cleaned = cleaned.trim_matches(|c| c == '.' || c == '_').to_owned();

    let suffix = if cleaned != trimmed || cleaned.is_empty() {
        Some(format!("{:08x}", fnv1a_hash(trimmed.as_bytes())))
    } else {
        None
    };

    let candidate = match (cleaned.is_empty(), suffix) {
        (true, Some(hash)) => format!("msg_{hash}"),
        (true, None) => "msg_unknown".to_owned(),
        (false, Some(hash)) => format!("{cleaned}_{hash}"),
        (false, None) => cleaned,
    };

    assert_single_normal_segment(&candidate, "msg_unknown")
}

/// Sanitizes an untrusted filename into a guaranteed single normal path segment without traversal.
pub(crate) fn sanitize_filename_segment(raw: &str, fallback: &str) -> String {
    let last_part = raw
        .trim()
        .split(['/', '\\'])
        .rfind(|part| !part.trim().is_empty() && *part != "." && *part != "..")
        .unwrap_or("");

    let mut cleaned = String::with_capacity(last_part.len().min(MAX_FILENAME_BYTES));
    for ch in last_part.chars() {
        if ch == '\0' || ch == '/' || ch == '\\' || ch == ':' || ch == '"' || ch.is_control() {
            cleaned.push('_');
        } else {
            cleaned.push(ch);
        }
    }
    while cleaned.contains("..") {
        cleaned = cleaned.replace("..", "_");
    }
    let mut cleaned = cleaned.trim_start_matches('.').trim().to_owned();
    if cleaned.len() > MAX_FILENAME_BYTES {
        cleaned = truncate_preserving_ext(&cleaned, MAX_FILENAME_BYTES);
    }

    assert_single_normal_segment(&cleaned, fallback)
}

fn truncate_utf8_bytes(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = 0;
    for (idx, ch) in s.char_indices() {
        let next = idx + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    &s[..end]
}

pub(super) fn truncate_preserving_ext(name: &str, max_bytes: usize) -> String {
    if name.len() <= max_bytes {
        return name.to_owned();
    }
    if let Some((stem, ext)) = name.rsplit_once('.')
        && !stem.is_empty()
        && !ext.is_empty()
        && ext.len() <= MAX_PRESERVED_EXT_BYTES
    {
        let keep_stem_bytes = max_bytes.saturating_sub(ext.len() + 1);
        if keep_stem_bytes > 0 {
            let truncated_stem = truncate_utf8_bytes(stem, keep_stem_bytes)
                .trim_end_matches(|c: char| c == '.' || c.is_whitespace());
            if !truncated_stem.is_empty() {
                return format!("{truncated_stem}.{ext}");
            }
        }
    }
    truncate_utf8_bytes(name, max_bytes)
        .trim_end_matches(|c: char| c == '.' || c.is_whitespace())
        .to_owned()
}

fn assert_single_normal_segment(candidate: &str, fallback: &str) -> String {
    let is_safe = |value: &str| -> bool {
        if value.is_empty()
            || value == "."
            || value == ".."
            || value.contains("..")
            || value.contains('/')
            || value.contains('\\')
            || value.contains('\0')
        {
            return false;
        }
        let mut comps = Path::new(value).components();
        matches!(comps.next(), Some(Component::Normal(_))) && comps.next().is_none()
    };

    if is_safe(candidate) {
        candidate.to_owned()
    } else if is_safe(fallback) {
        fallback.to_owned()
    } else {
        "attachment".to_owned()
    }
}

pub(super) fn reserve_unique_filename(
    claimed: &Arc<Mutex<HashSet<String>>>,
    candidate: &str,
    index: usize,
) -> String {
    let mut guard = claimed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard.insert(candidate.to_owned()) {
        return candidate.to_owned();
    }

    let (stem, ext) = match candidate.rsplit_once('.') {
        Some((s, e)) if !s.is_empty() && !e.is_empty() => (s, Some(e)),
        _ => (candidate, None),
    };

    let mut suffix = index.max(1);
    loop {
        let next = match ext {
            Some(ext) => format!("{stem}_{suffix}.{ext}"),
            None => format!("{stem}_{suffix}"),
        };
        if guard.insert(next.clone()) {
            return next;
        }
        suffix += 1;
    }
}

pub(super) fn persist_private_attachment(
    root_dir: &Path,
    msg_dir: &Path,
    file_name: &str,
    bytes: &[u8],
) -> std::io::Result<PathBuf> {
    pi_channel_sdk::kit::persist_private_file(root_dir, msg_dir, file_name, bytes)
}

pub(super) fn system_time_to_unix_ms(time: SystemTime) -> Option<i64> {
    let duration = time.duration_since(UNIX_EPOCH).ok()?;
    i64::try_from(duration.as_millis()).ok()
}

fn fnv1a_hash(bytes: &[u8]) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in bytes {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}
