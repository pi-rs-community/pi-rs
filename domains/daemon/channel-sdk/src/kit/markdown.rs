//! Markdown fence-aware message chunker.
//!
//! Splits long Markdown payloads to fit channel UTF-8 byte limits while keeping
//! fenced code blocks syntactically balanced across every emitted chunk: any
//! open ```` ```lang ```` or `~~~lang` fence is closed cleanly at the end of a
//! chunk and reopened with the same fence marker and info string on the next.

#[derive(Debug, Clone)]
struct OpenFence {
    marker: char,
    count: usize,
    open_line: String,
    close_line: String,
}

/// Splits Markdown text into UTF-8 and fenced-code-block safe chunks, each `<= max_bytes`.
pub fn chunk_markdown_with_fences(body: &str, max_bytes: usize) -> Vec<String> {
    let max_bytes = max_bytes.max(1);
    if body.len() <= max_bytes {
        return vec![body.to_owned()];
    }

    let mut chunks: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut open_fence: Option<OpenFence> = None;
    let mut current_has_fence_body = false;
    // Byte offset in `current` where `\n<open_line>` was appended after preceding prose.
    let mut fence_open_offset: Option<usize> = None;

    for raw_line in body.split('\n') {
        let line = raw_line.trim_end_matches('\r');

        // 1. Opening a fenced code block while outside any fence.
        if open_fence.is_none()
            && let Some(mut new_fence) = parse_opening_fence(line)
        {
            let close_len = new_fence.close_line.len();
            // Reserve space for `\n` + max UTF-8 scalar (4 bytes) + `\n` + closing fence so the
            // first code line can always place at least one multi-byte character without overflow.
            let min_body_and_close = 1 + 4 + 1 + close_len;

            if let Some(max_open_len) = max_bytes.checked_sub(min_body_and_close)
                && max_open_len >= close_len
            {
                if new_fence.open_line.len() > max_open_len {
                    let trimmed_open = new_fence.open_line.trim_start();
                    new_fence.open_line =
                        truncate_utf8_prefix_exact(trimmed_open, max_open_len).to_owned();
                }

                let min_fence_block_bytes = new_fence.open_line.len() + min_body_and_close;
                if !current.is_empty() && current.len() + 1 + min_fence_block_bytes > max_bytes {
                    chunks.push(std::mem::take(&mut current));
                }

                if !current.is_empty() {
                    fence_open_offset = Some(current.len());
                    current.push('\n');
                } else {
                    fence_open_offset = None;
                }
                current.push_str(&new_fence.open_line);
                open_fence = Some(new_fence);
                current_has_fence_body = false;
                continue;
            }
            // Pathological tiny `max_bytes` smaller than minimal balanced fence overhead:
            // fall through to plain UTF-8 splitting without entering an unclosable fence state.
            if !current.is_empty() {
                chunks.push(std::mem::take(&mut current));
            }
        }

        // 2. Closing a currently open fenced code block.
        if let Some(ref fence) = open_fence
            && is_closing_fence(line, fence)
        {
            let sep = usize::from(!current.is_empty());
            if current.len() + sep + line.len() <= max_bytes {
                if !current.is_empty() {
                    current.push('\n');
                }
                current.push_str(line);
            } else {
                if !current.is_empty() && current.len() + 1 + fence.close_line.len() <= max_bytes {
                    current.push('\n');
                    current.push_str(&fence.close_line);
                }
                chunks.push(std::mem::take(&mut current));
            }
            open_fence = None;
            current_has_fence_body = false;
            fence_open_offset = None;
            continue;
        }

        // 3. Regular line (inside or outside a fenced code block).
        let close_reserve = open_fence
            .as_ref()
            .map_or(0, |fence| 1 + fence.close_line.len());
        let sep = usize::from(!current.is_empty());

        if current.len() + sep + line.len() + close_reserve <= max_bytes {
            if !current.is_empty() {
                current.push('\n');
            }
            current.push_str(line);
            if open_fence.is_some() {
                current_has_fence_body = true;
            }
            continue;
        }

        if let Some(ref fence) = open_fence
            && !current_has_fence_body
            && let Some(prose_len) = fence_open_offset.take()
        {
            chunks.push(current[..prose_len].to_owned());
            current = fence.open_line.clone();
            if current.len() + 1 + line.len() + close_reserve <= max_bytes {
                current.push('\n');
                current.push_str(line);
                current_has_fence_body = true;
                continue;
            }
        } else if !current.is_empty() && (open_fence.is_none() || current_has_fence_body) {
            flush_chunk(
                &mut chunks,
                &mut current,
                &open_fence,
                &mut current_has_fence_body,
            );
            fence_open_offset = None;
            let sep_after = usize::from(!current.is_empty());
            if current.len() + sep_after + line.len() + close_reserve <= max_bytes {
                if !current.is_empty() {
                    current.push('\n');
                }
                current.push_str(line);
                if open_fence.is_some() {
                    current_has_fence_body = true;
                }
                continue;
            }
        }

        // 4. Single line exceeds chunk budget: split along UTF-8 boundaries (preferring whitespace).
        let mut offset = 0usize;
        while offset < line.len() {
            let rem = &line[offset..];
            let first_char_len = rem.chars().next().map_or(0, char::len_utf8);
            let sep_now = usize::from(!current.is_empty());
            let active_close_reserve = open_fence
                .as_ref()
                .map_or(0, |fence| 1 + fence.close_line.len());
            let overhead = current.len() + sep_now + active_close_reserve;

            if overhead + first_char_len > max_bytes {
                if let Some(ref fence) = open_fence
                    && !current_has_fence_body
                    && let Some(prose_len) = fence_open_offset.take()
                {
                    chunks.push(current[..prose_len].to_owned());
                    current = fence.open_line.clone();
                    continue;
                }
                if !current.is_empty() && (open_fence.is_none() || current_has_fence_body) {
                    flush_chunk(
                        &mut chunks,
                        &mut current,
                        &open_fence,
                        &mut current_has_fence_body,
                    );
                    fence_open_offset = None;
                    continue;
                }
                if !current.is_empty() || open_fence.is_some() {
                    current.clear();
                    open_fence = None;
                    current_has_fence_body = false;
                    fence_open_offset = None;
                    continue;
                }
            }

            let avail = max_bytes.saturating_sub(overhead);
            let piece = split_utf8_prefix_prefer_whitespace(rem, avail);
            if piece.is_empty() {
                break;
            }

            if !current.is_empty() {
                current.push('\n');
            }
            current.push_str(piece);
            if open_fence.is_some() {
                current_has_fence_body = true;
            }
            offset += piece.len();

            if offset < line.len() {
                if open_fence.is_some() {
                    flush_chunk(
                        &mut chunks,
                        &mut current,
                        &open_fence,
                        &mut current_has_fence_body,
                    );
                    fence_open_offset = None;
                } else {
                    chunks.push(std::mem::take(&mut current));
                }
            }
        }
    }

    if !current.is_empty() {
        chunks.push(current);
    } else if chunks.is_empty() {
        chunks.push(String::new());
    }

    chunks
}

fn flush_chunk(
    chunks: &mut Vec<String>,
    current: &mut String,
    open_fence: &Option<OpenFence>,
    current_has_fence_body: &mut bool,
) {
    if current.is_empty() {
        return;
    }
    if let Some(fence) = open_fence {
        if !*current_has_fence_body {
            return;
        }
        current.push('\n');
        current.push_str(&fence.close_line);
        chunks.push(std::mem::take(current));
        current.push_str(&fence.open_line);
        *current_has_fence_body = false;
    } else {
        chunks.push(std::mem::take(current));
    }
}

fn parse_opening_fence(line: &str) -> Option<OpenFence> {
    let leading_spaces = line.bytes().take_while(|&b| b == b' ').count();
    if leading_spaces > 3 {
        return None;
    }
    let rest = &line[leading_spaces..];
    let marker = rest.chars().next()?;
    if marker != '`' && marker != '~' {
        return None;
    }
    let count = rest.chars().take_while(|&c| c == marker).count();
    if count < 3 {
        return None;
    }
    let info = &rest[count..];
    if marker == '`' && info.contains('`') {
        return None;
    }
    Some(OpenFence {
        marker,
        count,
        open_line: line.to_owned(),
        close_line: marker.to_string().repeat(count),
    })
}

fn is_closing_fence(line: &str, open: &OpenFence) -> bool {
    let leading_spaces = line.bytes().take_while(|&b| b == b' ').count();
    if leading_spaces > 3 {
        return false;
    }
    let rest = &line[leading_spaces..];
    let count = rest.chars().take_while(|&c| c == open.marker).count();
    count >= open.count && rest[count..].chars().all(|c| c == ' ' || c == '\t')
}

fn truncate_utf8_prefix_exact(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes.min(s.len());
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

fn split_utf8_prefix_prefer_whitespace(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut hard_end = max_bytes.min(s.len());
    while hard_end > 0 && !s.is_char_boundary(hard_end) {
        hard_end -= 1;
    }
    if hard_end == 0 {
        let first_len = s.chars().next().map_or(0, char::len_utf8);
        return &s[..first_len];
    }
    let candidate = &s[..hard_end];
    if let Some((idx, ch)) = candidate
        .char_indices()
        .rev()
        .find(|(idx, ch)| *idx >= hard_end / 2 && ch.is_whitespace())
    {
        let end = idx + ch.len_utf8();
        if end > 0 && end <= hard_end {
            return &s[..end];
        }
    }
    candidate
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn closes_and_reopens_fenced_code_blocks_across_chunks() {
        let md = "Intro\n```rust\nlet a = 1;\nlet b = 2;\nlet c = 3;\nlet d = 4;\n```\nOutro\n";
        let chunks = chunk_markdown_with_fences(md, 42);
        assert!(chunks.len() >= 2, "expected split chunks: {chunks:?}");
        for chunk in &chunks {
            assert!(
                chunk.len() <= 42,
                "chunk exceeded max_bytes (len={}): {chunk:?}",
                chunk.len()
            );
            let fence_count = chunk
                .lines()
                .filter(|line| line.trim_start().starts_with("```"))
                .count();
            assert_eq!(
                fence_count % 2,
                0,
                "every chunk must have balanced fences: {chunk:?}"
            );
        }
        assert!(chunks.iter().skip(1).any(|c| c.starts_with("```rust\n")));
    }

    #[test]
    fn preserves_utf8_boundaries_on_long_cjk_lines() {
        let md = "你好世界".repeat(40);
        let chunks = chunk_markdown_with_fences(&md, 48);
        assert!(chunks.len() > 2);
        let rejoined: String = chunks.concat();
        assert_eq!(rejoined, md);
    }
}
