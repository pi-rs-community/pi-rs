//! Host-owned slash-command lexer and parser shared across external channel adapters.

/// Canonical host slash command recognized across daemon messaging channels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SlashCommandKind {
    Status,
    Help,
    Sessions,
    Workspace,
    Approve,
    Reject,
    Revise,
    Steer,
    Interrupt,
    Control,
    Custom(String),
}

/// Parsed slash command with normalized lowercase command name, tokenized arguments, and raw tail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSlashCommand {
    pub kind: SlashCommandKind,
    pub name: String,
    pub args: Vec<String>,
    pub raw_args: String,
}

/// Parses leading `/command [args...]` text into a [`ParsedSlashCommand`].
///
/// Returns `None` for normal prose, bare `/`, or paths like `/usr/bin/env`.
pub fn parse_slash_command(input: &str) -> Option<ParsedSlashCommand> {
    let trimmed = input.trim();
    let rest = trimmed.strip_prefix('/')?;
    if rest.is_empty() {
        return None;
    }

    let split_idx = rest.find(|c: char| c.is_whitespace()).unwrap_or(rest.len());
    let raw_name = &rest[..split_idx];
    // Reject filesystem paths like `/tmp/foo` or empty tokens.
    if raw_name.is_empty()
        || raw_name.contains('/')
        || !raw_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | ':'))
    {
        return None;
    }

    let name = raw_name.to_ascii_lowercase();
    let raw_args = rest[split_idx..].trim().to_owned();
    let args = tokenize_args(&raw_args);
    let kind = match name.as_str() {
        "status" => SlashCommandKind::Status,
        "help" => SlashCommandKind::Help,
        "sessions" => SlashCommandKind::Sessions,
        "workspace" | "ws" => SlashCommandKind::Workspace,
        "approve" => SlashCommandKind::Approve,
        "reject" | "deny" => SlashCommandKind::Reject,
        "revise" => SlashCommandKind::Revise,
        "steer" => SlashCommandKind::Steer,
        "interrupt" | "stop" | "abort" => SlashCommandKind::Interrupt,
        "control" | "panel" => SlashCommandKind::Control,
        _ => SlashCommandKind::Custom(name.clone()),
    };

    Some(ParsedSlashCommand {
        kind,
        name,
        args,
        raw_args,
    })
}

fn tokenize_args(raw: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut escaped = false;

    for ch in raw.chars() {
        if escaped {
            current.push(ch);
            escaped = false;
            continue;
        }
        if let Some(q) = quote {
            if ch == '\\' && q == '"' {
                escaped = true;
            } else if ch == q {
                quote = None;
            } else {
                current.push(ch);
            }
            continue;
        }
        match ch {
            '"' | '\'' => quote = Some(ch),
            '\\' => escaped = true,
            c if c.is_whitespace() => {
                if !current.is_empty() {
                    tokens.push(std::mem::take(&mut current));
                }
            }
            other => current.push(other),
        }
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    tokens
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_known_and_quoted_slash_commands() {
        let cmd = parse_slash_command("  /Revise apr-1 \"use dry-run flag\"  ").unwrap();
        assert_eq!(cmd.kind, SlashCommandKind::Revise);
        assert_eq!(cmd.name, "revise");
        assert_eq!(cmd.args, vec!["apr-1", "use dry-run flag"]);
        assert_eq!(cmd.raw_args, "apr-1 \"use dry-run flag\"");

        assert!(parse_slash_command("hello world").is_none());
        assert!(parse_slash_command("/usr/local/bin/pi").is_none());
        assert!(parse_slash_command("/").is_none());
    }
}
