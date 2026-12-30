use pi_channel_sdk::kit::{SlashCommandKind, parse_slash_command};
use pi_channel_sdk::{ControlAction, InboundAttachment, InboundKind, ReplyPolicy};

pub(super) fn build_inbound_kind(
    text: String,
    attachments: Vec<InboundAttachment>,
    notes: Vec<String>,
) -> Option<InboundKind> {
    let trimmed = text.trim();

    if attachments.is_empty() && notes.is_empty() {
        if let Some(action) = parse_control_shortcut(trimmed) {
            return Some(InboundKind::Control { action });
        }
        if trimmed.is_empty() {
            return None;
        }
        return Some(InboundKind::Prompt {
            text: trimmed.to_owned(),
            attachments,
            workspace_hint: None,
            reply_policy: ReplyPolicy::Conversational,
        });
    }

    let mut final_text = trimmed.to_owned();
    if !notes.is_empty() {
        if !final_text.is_empty() {
            final_text.push_str("\n\n");
        }
        final_text.push_str(&notes.join("\n"));
    }

    Some(InboundKind::Prompt {
        text: final_text,
        attachments,
        workspace_hint: None,
        reply_policy: ReplyPolicy::Conversational,
    })
}

const PANEL_SLASH_COMMANDS: &[&str] = &[
    "/panel",
    "/status",
    "/mode",
    "/steer-mode",
    "/model",
    "/workspace",
    "/budget",
    "/dream",
    "/approvals",
    "/jobs",
    "/signals",
    "/help",
];

pub(super) fn parse_control_shortcut(trimmed: &str) -> Option<ControlAction> {
    if trimmed == "/stop" {
        return Some(ControlAction::Interrupt);
    }
    let parsed = parse_slash_command(trimmed)?;
    let slash_name = format!("/{}", parsed.name);
    if parsed.kind == SlashCommandKind::Steer {
        if !parsed.raw_args.is_empty() {
            return Some(ControlAction::Steer {
                text: parsed.raw_args,
            });
        }
        return Some(ControlAction::Command {
            command: "/steer-mode".to_owned(),
        });
    }
    if trimmed.starts_with("/adopt ")
        && parsed.args.len() == 1
        && !parsed.args[0].is_empty()
        && !trimmed.contains('"')
        && !trimmed.contains('\'')
    {
        return Some(ControlAction::AdoptSession {
            session_id: parsed.args[0].clone(),
        });
    }
    if PANEL_SLASH_COMMANDS.contains(&slash_name.as_str()) {
        return Some(ControlAction::Command {
            command: trimmed.to_owned(),
        });
    }
    None
}
