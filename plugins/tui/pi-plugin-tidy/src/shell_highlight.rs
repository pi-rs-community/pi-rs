//! Thin shell/bash syntax highlighter backed directly by [`pi_markdown::highlight_line`].
//!
//! Replaces the duplicated 767-line hand-rolled shell lexer previously in `bash_highlight.rs`.

use pi_markdown::{Carry, Lang, TokenClass, highlight_line};
use pi_tui_sdk::style::Style;
use pi_tui_sdk::text::Span;
use pi_tui_sdk::{ThemeToken, TuiTheme};

/// Matches Pi's `COLLAPSED_ARGS_CHARS` so collapsed bash headers match every other tool.
pub const COLLAPSED_COMMAND_CHARS: usize = 100;

/// Collapsed single-line representation of a possibly multi-line shell command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollapsedCommand {
    pub head: String,
    pub hidden_lines: usize,
    pub truncated_chars: bool,
}

/// Reduces a possibly multi-line command to the first line capped at `max_chars` characters.
pub fn collapse_bash_command(command: &str, max_chars: usize) -> CollapsedCommand {
    let mut lines = command.split('\n');
    let first = lines.next().unwrap_or("").trim_end();
    let hidden_lines = lines.count();
    let char_count = first.chars().count();
    if char_count > max_chars {
        let take = max_chars.saturating_sub(1);
        let prefix: String = first.chars().take(take).collect();
        CollapsedCommand {
            head: format!("{prefix}…"),
            hidden_lines,
            truncated_chars: true,
        }
    } else {
        CollapsedCommand {
            head: first.to_string(),
            hidden_lines,
            truncated_chars: false,
        }
    }
}

fn token_style(class: TokenClass, theme: &dyn TuiTheme) -> Style {
    match class {
        TokenClass::Keyword => theme.fg(ThemeToken::SyntaxKeyword),
        TokenClass::Literal | TokenClass::Number => theme.fg(ThemeToken::SyntaxNumber),
        TokenClass::String => theme.fg(ThemeToken::SyntaxString),
        TokenClass::Comment => theme.fg(ThemeToken::SyntaxComment),
        TokenClass::Type => theme.fg(ThemeToken::SyntaxType),
        TokenClass::Function => theme.fg(ThemeToken::SyntaxFunction),
        TokenClass::Meta => theme.fg(ThemeToken::SyntaxVariable),
        TokenClass::Added => theme.fg(ThemeToken::ToolDiffAdded),
        TokenClass::Removed => theme.fg(ThemeToken::ToolDiffRemoved),
    }
}

/// Highlights a single-line shell command into Ratatui [`Span`]s using [`pi_markdown::highlight_line`].
pub fn highlight_shell_spans(command: &str, theme: &dyn TuiTheme) -> Vec<Span<'static>> {
    let base = theme.fg(ThemeToken::ToolOutput);
    let (spans, _) = highlight_line(Lang::Shell, command, Carry::None, base, |class| {
        token_style(class, theme)
    });
    spans
}

/// Highlights a multi-line shell command line-by-line, threading [`Carry`] state across lines.
pub fn highlight_shell_lines(command: &str, theme: &dyn TuiTheme) -> Vec<Vec<Span<'static>>> {
    let base = theme.fg(ThemeToken::ToolOutput);
    let mut carry = Carry::None;
    let mut out = Vec::new();
    for line in command.split('\n') {
        let (spans, next_carry) = highlight_line(Lang::Shell, line, carry, base, |class| {
            token_style(class, theme)
        });
        carry = next_carry;
        out.push(spans);
    }
    if out.is_empty() {
        out.push(Vec::new());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_tui_sdk::DefaultTuiTheme;

    #[test]
    fn collapse_bash_command_counts_hidden_lines_and_truncates_chars() {
        let collapsed = collapse_bash_command("echo hello\nsecond\nthird", 100);
        assert_eq!(collapsed.head, "echo hello");
        assert_eq!(collapsed.hidden_lines, 2);
        assert!(!collapsed.truncated_chars);

        let long = "a".repeat(120);
        let trunc = collapse_bash_command(&long, 10);
        assert_eq!(trunc.head.chars().count(), 10);
        assert!(trunc.head.ends_with('…'));
        assert!(trunc.truncated_chars);
    }

    #[test]
    fn highlight_shell_lines_preserves_text_via_pi_markdown() {
        let theme = DefaultTuiTheme::default();
        let lines = highlight_shell_lines("if [ -f \"$HOME/a\" ]; then\n  echo \"ok\"\nfi", &theme);
        assert_eq!(lines.len(), 3);
        let rejoined: Vec<String> = lines
            .into_iter()
            .map(|row| row.into_iter().map(|s| s.content.into_owned()).collect())
            .collect();
        assert_eq!(
            rejoined.join("\n"),
            "if [ -f \"$HOME/a\" ]; then\n  echo \"ok\"\nfi"
        );
    }
}
