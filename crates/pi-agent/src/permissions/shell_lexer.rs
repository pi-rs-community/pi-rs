//! Single-pass shell token stream used by all permission & shell-safety classifiers.
//!
//! Unifies quoting (single `'...'`, ANSI-C `$'...'` with `\'` escapes, double `"..."`,
//! locale `$"..."`, backslash `\` escapes), comments (`#`), compound operators
//! (`&&`, `||`, `|`, `;`, `&`, `\n`), redirections (including safe `/dev/null` forms),
//! subshells `(...)`, and nested command/process substitutions (`$(...)`, `` `...` ``,
//! `<(...)`, `>(...)`) into one fail-closed lexer.

use std::ops::Range;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellLexError {
    UnterminatedSingleQuote,
    UnterminatedAnsiSingleQuote,
    UnterminatedDoubleQuote,
    UnterminatedBacktick,
    UnterminatedParen,
    TrailingBackslash,
    ControlCharacter(char),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShellOperator {
    /// `&&`
    AndIf,
    /// `||`
    OrIf,
    /// `|`
    Pipe,
    /// `;`
    Semi,
    /// `&` (background or malformed `&&&`)
    Amp,
    /// Unquoted `\n` or `\r`
    Newline,
}

impl ShellOperator {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AndIf => "&&",
            Self::OrIf => "||",
            Self::Pipe => "|",
            Self::Semi => ";",
            Self::Amp => "&",
            Self::Newline => "\n",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellToken {
    Word {
        span: Range<usize>,
        value: String,
        has_unquoted_glob_or_brace: bool,
        has_unquoted_var_expansion: bool,
        substitutions: Vec<String>,
    },
    Operator {
        span: Range<usize>,
        op: ShellOperator,
    },
    SafeNullRedirect {
        span: Range<usize>,
    },
    Redirect {
        span: Range<usize>,
    },
    Subshell {
        span: Range<usize>,
        inner: String,
    },
    ProcessSub {
        span: Range<usize>,
        inner: String,
    },
    Comment {
        span: Range<usize>,
    },
}

pub struct ShellLexer;

impl ShellLexer {
    /// Lexes `cmd` in one pass, failing closed on unterminated quotes, trailing backslashes,
    /// NUL/control bytes, or unbalanced subshell/substitution parentheses.
    pub fn tokenize(cmd: &str) -> Result<Vec<ShellToken>, ShellLexError> {
        for ch in cmd.chars() {
            if ch == '\0' || (ch.is_control() && !matches!(ch, '\t' | '\n' | '\r')) {
                return Err(ShellLexError::ControlCharacter(ch));
            }
        }
        Self::lex_internal(cmd, true)
    }

    /// Best-effort single-pass scan used for high-risk / `deny` / `ask` inspection on
    /// arbitrary (potentially malformed) command strings so malformed quotes never hide
    /// embedded `$(...)` or compound segments.
    pub fn tokenize_lossy(cmd: &str) -> Vec<ShellToken> {
        Self::lex_internal(cmd, false).unwrap_or_default()
    }

    fn lex_internal(cmd: &str, strict: bool) -> Result<Vec<ShellToken>, ShellLexError> {
        let bytes = cmd.as_bytes();
        let mut tokens = Vec::new();
        let mut idx = 0usize;

        let mut word_start: Option<usize> = None;
        let mut word_buf = String::new();
        let mut has_glob = false;
        let mut has_var = false;
        let mut word_subs: Vec<String> = Vec::new();

        let flush_word = |tokens: &mut Vec<ShellToken>,
                          end: usize,
                          word_start: &mut Option<usize>,
                          word_buf: &mut String,
                          has_glob: &mut bool,
                          has_var: &mut bool,
                          word_subs: &mut Vec<String>| {
            if let Some(start) = word_start.take() {
                tokens.push(ShellToken::Word {
                    span: start..end,
                    value: std::mem::take(word_buf),
                    has_unquoted_glob_or_brace: std::mem::replace(has_glob, false),
                    has_unquoted_var_expansion: std::mem::replace(has_var, false),
                    substitutions: std::mem::take(word_subs),
                });
            }
        };

        while idx < bytes.len() {
            let b = bytes[idx];

            // Horizontal whitespace ends any open word.
            if matches!(b, b' ' | b'\t') {
                flush_word(
                    &mut tokens,
                    idx,
                    &mut word_start,
                    &mut word_buf,
                    &mut has_glob,
                    &mut has_var,
                    &mut word_subs,
                );
                idx += 1;
                continue;
            }

            // Newlines act as command separators.
            if matches!(b, b'\n' | b'\r') {
                flush_word(
                    &mut tokens,
                    idx,
                    &mut word_start,
                    &mut word_buf,
                    &mut has_glob,
                    &mut has_var,
                    &mut word_subs,
                );
                let start = idx;
                if b == b'\r' && idx + 1 < bytes.len() && bytes[idx + 1] == b'\n' {
                    idx += 2;
                } else {
                    idx += 1;
                }
                tokens.push(ShellToken::Operator {
                    span: start..idx,
                    op: ShellOperator::Newline,
                });
                continue;
            }

            // `#` at word boundary begins a comment to end of line.
            if b == b'#' && word_start.is_none() {
                let start = idx;
                while idx < bytes.len() && !matches!(bytes[idx], b'\n' | b'\r') {
                    idx += 1;
                }
                tokens.push(ShellToken::Comment { span: start..idx });
                continue;
            }

            // Safe `/dev/null` redirection at word boundary (`>/dev/null`, `2>/dev/null`, `&>/dev/null`, `2>&1`, etc.).
            if word_start.is_none()
                && let Some(after) = match_safe_null_redirection(cmd, idx)
            {
                tokens.push(ShellToken::SafeNullRedirect { span: idx..after });
                idx = after;
                continue;
            }

            // Process substitution `<(...)` or `>(...)`.
            if matches!(b, b'<' | b'>') && idx + 1 < bytes.len() && bytes[idx + 1] == b'(' {
                flush_word(
                    &mut tokens,
                    idx,
                    &mut word_start,
                    &mut word_buf,
                    &mut has_glob,
                    &mut has_var,
                    &mut word_subs,
                );
                let start = idx;
                match find_closing_paren(cmd, idx + 2, 0) {
                    Some(close) => {
                        let inner = cmd[idx + 2..close].trim().to_owned();
                        idx = close + 1;
                        tokens.push(ShellToken::ProcessSub {
                            span: start..idx,
                            inner,
                        });
                    }
                    None if strict => return Err(ShellLexError::UnterminatedParen),
                    None => {
                        let inner = cmd[idx + 2..].trim().to_owned();
                        tokens.push(ShellToken::ProcessSub {
                            span: start..bytes.len(),
                            inner,
                        });
                        idx = bytes.len();
                    }
                }
                continue;
            }

            // Unquoted compound operators & redirections.
            match b {
                b';' => {
                    flush_word(
                        &mut tokens,
                        idx,
                        &mut word_start,
                        &mut word_buf,
                        &mut has_glob,
                        &mut has_var,
                        &mut word_subs,
                    );
                    tokens.push(ShellToken::Operator {
                        span: idx..idx + 1,
                        op: ShellOperator::Semi,
                    });
                    idx += 1;
                    continue;
                }
                b'|' => {
                    flush_word(
                        &mut tokens,
                        idx,
                        &mut word_start,
                        &mut word_buf,
                        &mut has_glob,
                        &mut has_var,
                        &mut word_subs,
                    );
                    if idx + 1 < bytes.len() && bytes[idx + 1] == b'|' {
                        tokens.push(ShellToken::Operator {
                            span: idx..idx + 2,
                            op: ShellOperator::OrIf,
                        });
                        idx += 2;
                    } else {
                        tokens.push(ShellToken::Operator {
                            span: idx..idx + 1,
                            op: ShellOperator::Pipe,
                        });
                        idx += 1;
                    }
                    continue;
                }
                b'&' => {
                    // Check `&>` combined redirection when not matched by safe /dev/null above.
                    if word_start.is_none() && idx + 1 < bytes.len() && bytes[idx + 1] == b'>' {
                        let end = if idx + 2 < bytes.len() && bytes[idx + 2] == b'>' {
                            idx + 3
                        } else {
                            idx + 2
                        };
                        tokens.push(ShellToken::Redirect { span: idx..end });
                        idx = end;
                        continue;
                    }
                    flush_word(
                        &mut tokens,
                        idx,
                        &mut word_start,
                        &mut word_buf,
                        &mut has_glob,
                        &mut has_var,
                        &mut word_subs,
                    );
                    if idx + 1 < bytes.len() && bytes[idx + 1] == b'&' {
                        if idx + 2 < bytes.len() && bytes[idx + 2] == b'&' {
                            // `&&&` is not a valid `&&` chain; emit `Amp` so strict chains reject it.
                            tokens.push(ShellToken::Operator {
                                span: idx..idx + 1,
                                op: ShellOperator::Amp,
                            });
                            idx += 1;
                        } else {
                            tokens.push(ShellToken::Operator {
                                span: idx..idx + 2,
                                op: ShellOperator::AndIf,
                            });
                            idx += 2;
                        }
                    } else {
                        tokens.push(ShellToken::Operator {
                            span: idx..idx + 1,
                            op: ShellOperator::Amp,
                        });
                        idx += 1;
                    }
                    continue;
                }
                b'<' | b'>' => {
                    // Leading fd digit like `1>` or `2>` when word_buf is only digits.
                    if word_start.is_some() && word_buf.bytes().all(|d| d.is_ascii_digit()) {
                        let start = word_start.take().unwrap();
                        word_buf.clear();
                        has_glob = false;
                        has_var = false;
                        word_subs.clear();
                        let end = advance_redirect_op(bytes, idx);
                        tokens.push(ShellToken::Redirect { span: start..end });
                        idx = end;
                    } else {
                        flush_word(
                            &mut tokens,
                            idx,
                            &mut word_start,
                            &mut word_buf,
                            &mut has_glob,
                            &mut has_var,
                            &mut word_subs,
                        );
                        let end = advance_redirect_op(bytes, idx);
                        tokens.push(ShellToken::Redirect { span: idx..end });
                        idx = end;
                    }
                    continue;
                }
                b'(' => {
                    flush_word(
                        &mut tokens,
                        idx,
                        &mut word_start,
                        &mut word_buf,
                        &mut has_glob,
                        &mut has_var,
                        &mut word_subs,
                    );
                    let start = idx;
                    match find_closing_paren(cmd, idx + 1, 0) {
                        Some(close) => {
                            let inner = cmd[idx + 1..close].trim().to_owned();
                            idx = close + 1;
                            tokens.push(ShellToken::Subshell {
                                span: start..idx,
                                inner,
                            });
                        }
                        None if strict => return Err(ShellLexError::UnterminatedParen),
                        None => {
                            let inner = cmd[idx + 1..].trim().to_owned();
                            tokens.push(ShellToken::Subshell {
                                span: start..bytes.len(),
                                inner,
                            });
                            idx = bytes.len();
                        }
                    }
                    continue;
                }
                b')' => {
                    if strict {
                        return Err(ShellLexError::UnterminatedParen);
                    }
                    flush_word(
                        &mut tokens,
                        idx,
                        &mut word_start,
                        &mut word_buf,
                        &mut has_glob,
                        &mut has_var,
                        &mut word_subs,
                    );
                    idx += 1;
                    continue;
                }
                _ => {}
            }

            // Everything below contributes to a word token.
            if word_start.is_none() {
                word_start = Some(idx);
            }

            match b {
                b'\'' => {
                    idx += 1;
                    let start_lit = idx;
                    while idx < bytes.len() && bytes[idx] != b'\'' {
                        idx += 1;
                    }
                    if idx >= bytes.len() {
                        if strict {
                            return Err(ShellLexError::UnterminatedSingleQuote);
                        }
                        word_buf.push_str(&cmd[start_lit..]);
                        break;
                    }
                    word_buf.push_str(&cmd[start_lit..idx]);
                    idx += 1;
                }
                b'$' if idx + 1 < bytes.len() && bytes[idx + 1] == b'\'' => {
                    // ANSI-C `$'...'` quoting: `\'` and `\\` are escaped inside the string!
                    idx += 2;
                    let mut closed = false;
                    while idx < bytes.len() {
                        if bytes[idx] == b'\'' {
                            idx += 1;
                            closed = true;
                            break;
                        }
                        if bytes[idx] == b'\\' {
                            idx += 1;
                            if idx >= bytes.len() {
                                if strict {
                                    return Err(ShellLexError::UnterminatedAnsiSingleQuote);
                                }
                                break;
                            }
                            let esc = cmd[idx..].chars().next().unwrap();
                            idx += esc.len_utf8();
                            match esc {
                                'n' => word_buf.push('\n'),
                                'r' => word_buf.push('\r'),
                                't' => word_buf.push('\t'),
                                '\'' => word_buf.push('\''),
                                '"' => word_buf.push('"'),
                                '\\' => word_buf.push('\\'),
                                '0' => word_buf.push('\0'),
                                other => word_buf.push(other),
                            }
                        } else {
                            let ch = cmd[idx..].chars().next().unwrap();
                            word_buf.push(ch);
                            idx += ch.len_utf8();
                        }
                    }
                    if !closed && strict {
                        return Err(ShellLexError::UnterminatedAnsiSingleQuote);
                    }
                }
                b'"' | b'$' if b == b'"' || (idx + 1 < bytes.len() && bytes[idx + 1] == b'"') => {
                    idx += if b == b'$' { 2 } else { 1 };
                    let mut closed = false;
                    while idx < bytes.len() {
                        let db = bytes[idx];
                        if db == b'"' {
                            idx += 1;
                            closed = true;
                            break;
                        }
                        if db == b'\\' {
                            idx += 1;
                            if idx >= bytes.len() {
                                if strict {
                                    return Err(ShellLexError::UnterminatedDoubleQuote);
                                }
                                break;
                            }
                            let esc = cmd[idx..].chars().next().unwrap();
                            idx += esc.len_utf8();
                            if matches!(esc, '"' | '\\' | '$' | '`' | '\n') {
                                if esc != '\n' {
                                    word_buf.push(esc);
                                }
                            } else {
                                word_buf.push('\\');
                                word_buf.push(esc);
                            }
                            continue;
                        }
                        if db == b'$' && idx + 1 < bytes.len() && bytes[idx + 1] == b'(' {
                            has_var = true;
                            match find_closing_paren(cmd, idx + 2, 0) {
                                Some(close) => {
                                    let inner = cmd[idx + 2..close].trim();
                                    if !inner.is_empty() {
                                        word_subs.push(inner.to_owned());
                                    }
                                    word_buf.push_str(&cmd[idx..=close]);
                                    idx = close + 1;
                                }
                                None if strict => return Err(ShellLexError::UnterminatedParen),
                                None => {
                                    let inner = cmd[idx + 2..].trim();
                                    if !inner.is_empty() {
                                        word_subs.push(inner.to_owned());
                                    }
                                    word_buf.push_str(&cmd[idx..]);
                                    idx = bytes.len();
                                }
                            }
                            continue;
                        }
                        if db == b'`' {
                            has_var = true;
                            match find_closing_backtick(bytes, idx + 1) {
                                Some(close) => {
                                    let inner = cmd[idx + 1..close].trim();
                                    if !inner.is_empty() {
                                        word_subs.push(inner.to_owned());
                                    }
                                    word_buf.push_str(&cmd[idx..=close]);
                                    idx = close + 1;
                                }
                                None if strict => return Err(ShellLexError::UnterminatedBacktick),
                                None => {
                                    let inner = cmd[idx + 1..].trim();
                                    if !inner.is_empty() {
                                        word_subs.push(inner.to_owned());
                                    }
                                    word_buf.push_str(&cmd[idx..]);
                                    idx = bytes.len();
                                }
                            }
                            continue;
                        }
                        if db == b'$'
                            && idx + 1 < bytes.len()
                            && !bytes[idx + 1].is_ascii_whitespace()
                            && bytes[idx + 1] != b'"'
                        {
                            has_var = true;
                        }
                        let ch = cmd[idx..].chars().next().unwrap();
                        word_buf.push(ch);
                        idx += ch.len_utf8();
                    }
                    if !closed && strict {
                        return Err(ShellLexError::UnterminatedDoubleQuote);
                    }
                }
                b'\\' => {
                    idx += 1;
                    if idx >= bytes.len() {
                        if strict {
                            return Err(ShellLexError::TrailingBackslash);
                        }
                        break;
                    }
                    let esc = cmd[idx..].chars().next().unwrap();
                    idx += esc.len_utf8();
                    if esc != '\n' {
                        word_buf.push(esc);
                    }
                }
                b'$' if idx + 1 < bytes.len() && bytes[idx + 1] == b'(' => {
                    has_var = true;
                    match find_closing_paren(cmd, idx + 2, 0) {
                        Some(close) => {
                            let inner = cmd[idx + 2..close].trim();
                            if !inner.is_empty() {
                                word_subs.push(inner.to_owned());
                            }
                            word_buf.push_str(&cmd[idx..=close]);
                            idx = close + 1;
                        }
                        None if strict => return Err(ShellLexError::UnterminatedParen),
                        None => {
                            let inner = cmd[idx + 2..].trim();
                            if !inner.is_empty() {
                                word_subs.push(inner.to_owned());
                            }
                            word_buf.push_str(&cmd[idx..]);
                            idx = bytes.len();
                        }
                    }
                }
                b'`' => {
                    has_var = true;
                    match find_closing_backtick(bytes, idx + 1) {
                        Some(close) => {
                            let inner = cmd[idx + 1..close].trim();
                            if !inner.is_empty() {
                                word_subs.push(inner.to_owned());
                            }
                            word_buf.push_str(&cmd[idx..=close]);
                            idx = close + 1;
                        }
                        None if strict => return Err(ShellLexError::UnterminatedBacktick),
                        None => {
                            let inner = cmd[idx + 1..].trim();
                            if !inner.is_empty() {
                                word_subs.push(inner.to_owned());
                            }
                            word_buf.push_str(&cmd[idx..]);
                            idx = bytes.len();
                        }
                    }
                }
                b'$' => {
                    has_var = true;
                    word_buf.push('$');
                    idx += 1;
                }
                b'{' | b'}' | b'*' | b'?' | b'[' | b']' => {
                    has_glob = true;
                    word_buf.push(b as char);
                    idx += 1;
                }
                _ => {
                    let ch = cmd[idx..].chars().next().unwrap();
                    word_buf.push(ch);
                    idx += ch.len_utf8();
                }
            }
        }

        flush_word(
            &mut tokens,
            bytes.len(),
            &mut word_start,
            &mut word_buf,
            &mut has_glob,
            &mut has_var,
            &mut word_subs,
        );
        Ok(tokens)
    }
}

fn advance_redirect_op(bytes: &[u8], start: usize) -> usize {
    let b = bytes[start];
    let mut end = start + 1;
    if end < bytes.len() && bytes[end] == b {
        end += 1;
        if b == b'<' && end < bytes.len() && bytes[end] == b'<' {
            end += 1;
        }
    } else if end < bytes.len() && bytes[end] == b'&' {
        end += 1;
    }
    end
}

pub(crate) fn match_safe_null_redirection(cmd: &str, start: usize) -> Option<usize> {
    let rest = &cmd[start..];
    if let Some(after_merge) = rest.strip_prefix("2>&1") {
        if after_merge.is_empty()
            || after_merge.as_bytes()[0].is_ascii_whitespace()
            || matches!(after_merge.as_bytes()[0], b';' | b'|' | b'&')
        {
            return Some(start + 4);
        }
        return None;
    }

    let mut pos = start;
    let bytes = cmd.as_bytes();
    if pos < bytes.len() && matches!(bytes[pos], b'1' | b'2' | b'&') {
        if pos + 1 < bytes.len() && bytes[pos + 1] == b'>' {
            pos += 1;
        } else {
            return None;
        }
    }
    if pos >= bytes.len() || bytes[pos] != b'>' {
        return None;
    }
    pos += 1;
    if pos < bytes.len() && bytes[pos] == b'>' {
        pos += 1;
    }
    while pos < bytes.len() && matches!(bytes[pos], b' ' | b'\t') {
        pos += 1;
    }
    let target = "/dev/null";
    if !cmd[pos..].starts_with(target) {
        return None;
    }
    pos += target.len();
    if pos == bytes.len()
        || bytes[pos].is_ascii_whitespace()
        || matches!(bytes[pos], b';' | b'|' | b'&')
    {
        Some(pos)
    } else {
        None
    }
}

fn find_closing_paren(cmd: &str, content_start: usize, depth: u8) -> Option<usize> {
    const MAX_PAREN_DEPTH: u8 = 32;
    if depth > MAX_PAREN_DEPTH {
        return None;
    }
    let bytes = cmd.as_bytes();
    let mut in_single = false;
    let mut in_ansi_single = false;
    let mut in_double = false;
    let mut j = content_start;
    while j < bytes.len() {
        let b = bytes[j];
        if in_ansi_single {
            if b == b'\\' {
                j = (j + 2).min(bytes.len());
                continue;
            }
            if b == b'\'' {
                in_ansi_single = false;
            }
            j += 1;
            continue;
        }
        if in_single {
            if b == b'\'' {
                in_single = false;
            }
            j += 1;
            continue;
        }
        if b == b'\\' {
            j = (j + 2).min(bytes.len());
            continue;
        }
        if in_double {
            if b == b'"' {
                in_double = false;
                j += 1;
            } else if b == b'$' && j + 1 < bytes.len() && bytes[j + 1] == b'(' {
                let end = find_closing_paren(cmd, j + 2, depth + 1)?;
                j = end + 1;
            } else if b == b'`' {
                j = find_closing_backtick(bytes, j + 1).map_or(j + 1, |end| end + 1);
            } else {
                j += 1;
            }
            continue;
        }
        match b {
            b'\'' => {
                in_single = true;
                j += 1;
            }
            b'"' => {
                in_double = true;
                j += 1;
            }
            b'$' if j + 1 < bytes.len() && bytes[j + 1] == b'\'' => {
                in_ansi_single = true;
                j += 2;
            }
            b'$' if j + 1 < bytes.len() && bytes[j + 1] == b'"' => {
                in_double = true;
                j += 2;
            }
            b'#' if j == content_start
                || bytes[j - 1].is_ascii_whitespace()
                || matches!(bytes[j - 1], b';' | b'|' | b'&' | b'(' | b'\n') =>
            {
                while j < bytes.len() && bytes[j] != b'\n' {
                    j += 1;
                }
            }
            b'`' => {
                j = find_closing_backtick(bytes, j + 1).map_or(j + 1, |end| end + 1);
            }
            b'$' | b'<' | b'>' if j + 1 < bytes.len() && bytes[j + 1] == b'(' => {
                let end = find_closing_paren(cmd, j + 2, depth + 1)?;
                j = end + 1;
            }
            b'(' => {
                let end = find_closing_paren(cmd, j + 1, depth + 1)?;
                j = end + 1;
            }
            b')' => return Some(j),
            _ => j += 1,
        }
    }
    None
}

fn find_closing_backtick(bytes: &[u8], content_start: usize) -> Option<usize> {
    let mut j = content_start;
    while j < bytes.len() {
        if bytes[j] == b'\\' {
            j = (j + 2).min(bytes.len());
            continue;
        }
        if bytes[j] == b'`' {
            return Some(j);
        }
        j += 1;
    }
    None
}
