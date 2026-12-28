//! Diff context trimmer supporting numbered Pi display diffs and standard unified diffs.

/// Default context lines written by Pi's edit tool.
pub const PI_DIFF_CONTEXT: usize = 4;

fn is_change_row(row: &str) -> bool {
    row.starts_with('+') || row.starts_with('-')
}

fn is_skip_row(row: &str) -> bool {
    let trimmed = row.trim_start_matches(' ');
    row.starts_with(' ') && trimmed == "..."
}

fn numbered_width(row: &str) -> Option<usize> {
    let bytes = row.as_bytes();
    if bytes.is_empty() || !matches!(bytes[0], b' ' | b'+' | b'-') {
        return None;
    }
    let rest = &row[1..];
    let space_idx = rest.find(' ')?;
    let num_field = &rest[..space_idx];
    let trimmed = num_field.trim_start_matches(' ');
    if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        Some(num_field.len())
    } else {
        None
    }
}

fn is_unified_header_row(row: &str) -> bool {
    row.starts_with("@@")
        || row.starts_with("---")
        || row.starts_with("+++")
        || row.starts_with("diff ")
        || row.starts_with("index ")
}

fn is_unified_change_row(row: &str) -> bool {
    (row.starts_with('+') && !row.starts_with("+++"))
        || (row.starts_with('-') && !row.starts_with("---"))
}

/// Trims a numbered Pi display diff or standard unified diff to keep at most `context` unchanged
/// rows on each side of every change, replacing omitted stretches with a `...` skip marker.
pub fn trim_diff_context(diff: &str, context: usize) -> String {
    let rows: Vec<&str> = diff.split('\n').collect();
    if let Some(width) = rows.iter().find_map(|row| numbered_width(row)) {
        if !rows.iter().any(|row| is_change_row(row)) {
            return diff.to_string();
        }
        let skip = format!(" {} ...", " ".repeat(width));
        let mut out: Vec<String> = Vec::with_capacity(rows.len());
        let mut index = 0usize;
        while index < rows.len() {
            if is_change_row(rows[index]) {
                out.push(rows[index].to_string());
                index += 1;
                continue;
            }
            let start = index;
            while index < rows.len() && !is_change_row(rows[index]) {
                index += 1;
            }
            let run = &rows[start..index];
            let lines: Vec<&str> = run
                .iter()
                .copied()
                .filter(|row| !is_skip_row(row))
                .collect();
            let skipped = lines.len() < run.len();
            let after = if start > 0 { context } else { 0 };
            let before = if index < rows.len() { context } else { 0 };
            if !skipped && lines.len() <= after + before {
                for line in lines {
                    out.push(line.to_string());
                }
                continue;
            }
            for line in lines.iter().take(after) {
                out.push((*line).to_string());
            }
            out.push(skip.clone());
            let tail_start = lines.len().saturating_sub(before).max(after);
            for line in &lines[tail_start..] {
                out.push((*line).to_string());
            }
        }
        return out.join("\n");
    }

    if !rows.iter().any(|row| is_unified_change_row(row)) {
        return diff.to_string();
    }
    let mut out: Vec<String> = Vec::with_capacity(rows.len());
    let mut index = 0usize;
    let mut seen_change_in_hunk = false;
    while index < rows.len() {
        let row = rows[index];
        if is_unified_header_row(row) {
            seen_change_in_hunk = false;
            out.push(row.to_string());
            index += 1;
            continue;
        }
        if is_unified_change_row(row) {
            seen_change_in_hunk = true;
            out.push(row.to_string());
            index += 1;
            continue;
        }
        if !row.starts_with(' ') {
            out.push(row.to_string());
            index += 1;
            continue;
        }
        let start = index;
        while index < rows.len() && rows[index].starts_with(' ') {
            index += 1;
        }
        let has_following_change = index < rows.len() && is_unified_change_row(rows[index]);
        let run = &rows[start..index];
        let after = if seen_change_in_hunk { context } else { 0 };
        let before = if has_following_change { context } else { 0 };
        if run.len() <= after + before {
            for line in run {
                out.push((*line).to_string());
            }
            continue;
        }
        for line in run.iter().take(after) {
            out.push((*line).to_string());
        }
        if seen_change_in_hunk && has_following_change {
            out.push(" ...".to_string());
        }
        let tail_start = run.len().saturating_sub(before).max(after);
        for line in &run[tail_start..] {
            out.push((*line).to_string());
        }
    }
    out.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trims_numbered_pi_diff_context() {
        let diff = [
            " 1 ctx1", " 2 ctx2", " 3 ctx3", " 4 ctx4", "-5 old", "+5 new", " 6 ctx6", " 7 ctx7",
            " 8 ctx8", " 9 ctx9",
        ]
        .join("\n");

        assert_eq!(
            trim_diff_context(&diff, 1),
            ["   ...", " 4 ctx4", "-5 old", "+5 new", " 6 ctx6", "   ..."].join("\n")
        );
        assert_eq!(
            trim_diff_context(&diff, 0),
            ["   ...", "-5 old", "+5 new", "   ..."].join("\n")
        );
        assert_eq!(trim_diff_context(&diff, 4), diff);
    }

    #[test]
    fn trims_standard_unified_diff_context() {
        let diff = [
            "@@ -1,9 +1,9 @@",
            " ctx1",
            " ctx2",
            " ctx3",
            "-old",
            "+new",
            " ctx4",
            " ctx5",
            " ctx6",
        ]
        .join("\n");
        let trimmed = trim_diff_context(&diff, 1);
        assert_eq!(
            trimmed,
            ["@@ -1,9 +1,9 @@", " ctx3", "-old", "+new", " ctx4"].join("\n")
        );
    }
}
