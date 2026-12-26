//! Terminal program status (OSC 7501) and program resume (OSC 7577) protocols.
//!
//! Matches `legacy/pi`'s `program-status.ts`, `program-status-reporter.ts`,
//! `program-resume.ts`, and `program-resume-reporter.ts`.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use pi_core::{AgentEvent, Message, StopReason};
use pi_session::{AgentSessionEvent, CompactionReason};
use sha2::{Digest as _, Sha256};

/// Default application identifier reported in OSC 7501 sequences.
pub(in crate::tui) const APP_NAME: &str = "pi";

/// OSC 7501 capability query. A supporting terminal replies with `\x1b]7501;?...`.
pub(in crate::tui) const PROGRAM_STATUS_QUERY: &str = "\x1b]7501;?\x1b\\";

/// Environment variable overriding OSC 7501 feature detection (`1` always, `0` never).
pub(in crate::tui) const PROGRAM_STATUS_ENV: &str = "PI_PROGRAM_STATUS";

/// Environment variable through which the terminal passes its OSC 7577 authentication token.
pub(in crate::tui) const PROGRAM_RESUME_TOKEN_ENV: &str = "OSC7577_TOKEN";

/// Decoded `msg` limit (its base64 encoding stays under the 2732-byte spec limit).
const MAX_MESSAGE_BYTES: usize = 2048;

/// Maximum OSC 7577 sequence length accepted by terminals.
const MAX_RESUME_SEQUENCE_BYTES: usize = 2048;

/// Maximum OSC 7577 `argv` elements.
const MAX_RESUME_ARGV_ELEMENTS: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) enum ProgramStatusState {
    Idle,
    Working,
    Blocked,
    Done,
    Error,
    Clear,
}

impl ProgramStatusState {
    pub(in crate::tui) const fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Working => "working",
            Self::Blocked => "blocked",
            Self::Done => "done",
            Self::Error => "error",
            Self::Clear => "clear",
        }
    }

    pub(in crate::tui) fn parse(raw: &str) -> Option<Self> {
        match raw {
            "idle" => Some(Self::Idle),
            "working" => Some(Self::Working),
            "blocked" => Some(Self::Blocked),
            "done" | "success" => Some(Self::Done),
            "error" => Some(Self::Error),
            "clear" => Some(Self::Clear),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::tui) enum BlockedKind {
    Permission,
    Question,
    Auth,
}

impl BlockedKind {
    pub(in crate::tui) const fn as_str(self) -> &'static str {
        match self {
            Self::Permission => "permission",
            Self::Question => "question",
            Self::Auth => "auth",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct BlockedStatus {
    pub(in crate::tui) kind: BlockedKind,
    pub(in crate::tui) message: String,
}

impl BlockedStatus {
    pub(in crate::tui) fn from_dialog(kind: BlockedKind, title: &str) -> Self {
        let first = title.split(['\r', '\n']).next().unwrap_or_default().trim();
        Self {
            kind,
            message: first.to_owned(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct ProgramStatus {
    pub(in crate::tui) state: ProgramStatusState,
    pub(in crate::tui) app: Option<String>,
    pub(in crate::tui) kind: Option<BlockedKind>,
    pub(in crate::tui) message: Option<String>,
    pub(in crate::tui) progress: Option<u8>,
}

impl ProgramStatus {
    pub(in crate::tui) fn new(state: ProgramStatusState) -> Self {
        Self {
            state,
            app: Some(APP_NAME.to_owned()),
            kind: None,
            message: None,
            progress: None,
        }
    }

    pub(in crate::tui) fn clear() -> Self {
        Self {
            state: ProgramStatusState::Clear,
            app: None,
            kind: None,
            message: None,
            progress: None,
        }
    }
}

/// Returns true if `sequence` is a terminal's reply to [`PROGRAM_STATUS_QUERY`].
pub(in crate::tui) fn is_program_status_reply(sequence: &str) -> bool {
    let Some(rest) = sequence.strip_prefix("\x1b]7501;?") else {
        return false;
    };
    let Some(body) = rest
        .strip_suffix('\x07')
        .or_else(|| rest.strip_suffix("\x1b\\"))
    else {
        return false;
    };
    !body.bytes().any(|b| b == 0x07 || b == 0x1b)
}

fn is_valid_app_name(app: &str) -> bool {
    let len = app.len();
    (1..=32).contains(&len)
        && app
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'+' | b'-'))
}

fn replace_control_characters(text: &str) -> String {
    text.chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect()
}

fn truncate_utf8(text: &str, max_bytes: usize) -> &str {
    if text.len() <= max_bytes {
        return text;
    }
    let mut end = 0;
    for (idx, ch) in text.char_indices() {
        let next = idx + ch.len_utf8();
        if next > max_bytes {
            break;
        }
        end = next;
    }
    &text[..end]
}

fn first_error_line(text: Option<&str>) -> String {
    text.and_then(|value| value.split(['\r', '\n']).next())
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .unwrap_or("Error")
        .to_owned()
}

/// Encode an OSC 7501 status report.
pub(in crate::tui) fn format_program_status(status: &ProgramStatus) -> String {
    let mut pairs = Vec::with_capacity(5);
    pairs.push(format!("state={}", status.state.as_str()));
    if status.state != ProgramStatusState::Clear {
        if let Some(app) = status.app.as_deref().filter(|a| is_valid_app_name(a)) {
            pairs.push(format!("app={app}"));
        }
        if status.state == ProgramStatusState::Blocked
            && let Some(kind) = status.kind
        {
            pairs.push(format!("kind={}", kind.as_str()));
        }
        if let Some(raw_message) = status.message.as_deref() {
            let sanitized = replace_control_characters(raw_message);
            let trimmed = sanitized.trim();
            let truncated = truncate_utf8(trimmed, MAX_MESSAGE_BYTES);
            if !truncated.is_empty() {
                let encoded = BASE64_STANDARD.encode(truncated.as_bytes());
                pairs.push(format!("msg={encoded}"));
            }
        }
        if matches!(
            status.state,
            ProgramStatusState::Working | ProgramStatusState::Blocked
        ) && let Some(progress) = status.progress
        {
            pairs.push(format!("progress={}", progress.min(100)));
        }
    }
    format!("\x1b]7501;{}\x1b\\", pairs.join(":"))
}

/// Interactive-mode OSC 7501 state machine matching `legacy/pi`'s `ProgramStatusReporter`.
pub(in crate::tui) struct ProgramStatusReporter {
    session_name: Option<String>,
    run_active: bool,
    compacting: bool,
    run_result: ProgramStatus,
    resting_status: ProgramStatus,
    /// Open dialogs by source in open order; the most recent one is reported.
    blocked: Vec<(String, BlockedStatus)>,
    last_reported: Option<ProgramStatus>,
}

impl Default for ProgramStatusReporter {
    fn default() -> Self {
        Self {
            session_name: None,
            run_active: false,
            compacting: false,
            run_result: ProgramStatus::new(ProgramStatusState::Done),
            resting_status: ProgramStatus::new(ProgramStatusState::Idle),
            blocked: Vec::new(),
            last_reported: None,
        }
    }
}

impl ProgramStatusReporter {
    pub(in crate::tui) fn new(session_name: Option<String>) -> Self {
        Self {
            session_name,
            ..Self::default()
        }
    }

    pub(in crate::tui) fn set_session_name(
        &mut self,
        name: Option<String>,
    ) -> Option<ProgramStatus> {
        if self.session_name == name {
            return None;
        }
        self.session_name = name;
        self.take_if_changed()
    }

    pub(in crate::tui) fn handle_session_event(
        &mut self,
        event: &AgentSessionEvent,
    ) -> Option<ProgramStatus> {
        match event {
            AgentSessionEvent::Agent(agent_event) => match agent_event.as_ref() {
                AgentEvent::AgentStart => {
                    self.run_active = true;
                    self.run_result = ProgramStatus::new(ProgramStatusState::Done);
                }
                AgentEvent::MessageEnd {
                    message: Message::Assistant(assistant),
                } => {
                    self.run_result = if assistant.stop_reason == StopReason::Error {
                        ProgramStatus {
                            state: ProgramStatusState::Error,
                            app: Some(APP_NAME.to_owned()),
                            kind: None,
                            message: Some(first_error_line(assistant.error_message.as_deref())),
                            progress: None,
                        }
                    } else {
                        ProgramStatus::new(ProgramStatusState::Done)
                    };
                }
                _ => return None,
            },
            AgentSessionEvent::CompactionStart { .. } => {
                self.compacting = true;
            }
            AgentSessionEvent::CompactionEnd {
                reason,
                aborted,
                error_message,
                ..
            } => {
                self.compacting = false;
                if self.run_active {
                    if *aborted {
                        self.run_result = ProgramStatus::new(ProgramStatusState::Idle);
                    } else if let Some(error) = error_message.as_deref() {
                        self.run_result = ProgramStatus {
                            state: ProgramStatusState::Error,
                            app: Some(APP_NAME.to_owned()),
                            kind: None,
                            message: Some(first_error_line(Some(error))),
                            progress: None,
                        };
                    }
                } else if *aborted {
                    self.resting_status = ProgramStatus::new(ProgramStatusState::Idle);
                } else if *reason == CompactionReason::Manual {
                    self.resting_status = if let Some(error) = error_message.as_deref() {
                        ProgramStatus {
                            state: ProgramStatusState::Error,
                            app: Some(APP_NAME.to_owned()),
                            kind: None,
                            message: Some(first_error_line(Some(error))),
                            progress: None,
                        }
                    } else {
                        ProgramStatus::new(ProgramStatusState::Done)
                    };
                }
            }
            AgentSessionEvent::AgentSettled { aborted } => {
                self.run_active = false;
                self.resting_status = if *aborted {
                    ProgramStatus::new(ProgramStatusState::Idle)
                } else {
                    self.run_result.clone()
                };
            }
            AgentSessionEvent::SessionInfoChanged { name } => {
                self.session_name.clone_from(name);
            }
            _ => return None,
        }
        self.take_if_changed()
    }

    /// Report `blocked` for a dialog source until cleared with `None`.
    pub(in crate::tui) fn set_blocked(
        &mut self,
        source: &str,
        status: Option<BlockedStatus>,
    ) -> Option<ProgramStatus> {
        self.blocked.retain(|(existing, _)| existing != source);
        if let Some(status) = status {
            self.blocked.push((source.to_owned(), status));
        }
        self.take_if_changed()
    }

    /// Reset transient run state (for example on session replacement).
    pub(in crate::tui) fn reset(&mut self, session_name: Option<String>) -> Option<ProgramStatus> {
        self.session_name = session_name;
        self.run_active = false;
        self.compacting = false;
        self.run_result = ProgramStatus::new(ProgramStatusState::Done);
        self.resting_status = ProgramStatus::new(ProgramStatusState::Idle);
        self.take_if_changed()
    }

    /// Compute the current status and return it if it differs from the last reported status.
    pub(in crate::tui) fn take_if_changed(&mut self) -> Option<ProgramStatus> {
        let next = self.current_status();
        if self.last_reported.as_ref() == Some(&next) {
            return None;
        }
        self.last_reported = Some(next.clone());
        Some(next)
    }

    pub(in crate::tui) fn current_status(&self) -> ProgramStatus {
        if let Some((_, blocked)) = self.blocked.last() {
            return ProgramStatus {
                state: ProgramStatusState::Blocked,
                app: Some(APP_NAME.to_owned()),
                kind: Some(blocked.kind),
                message: (!blocked.message.is_empty()).then(|| blocked.message.clone()),
                progress: None,
            };
        }
        if self.compacting {
            return ProgramStatus {
                state: ProgramStatusState::Working,
                app: Some(APP_NAME.to_owned()),
                kind: None,
                message: Some("Compacting context".to_owned()),
                progress: None,
            };
        }
        let mut status = if self.run_active {
            ProgramStatus::new(ProgramStatusState::Working)
        } else {
            self.resting_status.clone()
        };
        status.app = Some(APP_NAME.to_owned());
        if matches!(
            status.state,
            ProgramStatusState::Working | ProgramStatusState::Done
        ) {
            status.message = self.session_name.clone();
        }
        status
    }
}

/// Command reported via OSC 7577 so a terminal (such as `herdr-core`) can recover a session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::tui) struct ProgramResumeCommand {
    pub(in crate::tui) argv: Vec<String>,
    pub(in crate::tui) cwd: Option<String>,
}

/// Sender identity for an OSC 7577 report.
#[derive(Clone, Copy, Debug)]
pub(in crate::tui) struct ProgramResumeSender<'a> {
    pub(in crate::tui) token: &'a str,
    pub(in crate::tui) pid: u32,
    pub(in crate::tui) time_secs: u64,
}

fn is_reportable_text(text: &str) -> bool {
    !text.chars().any(char::is_control)
}

fn is_reportable_command(command: &ProgramResumeCommand) -> bool {
    let Some(program) = command.argv.first() else {
        return false;
    };
    if command.argv.len() > MAX_RESUME_ARGV_ELEMENTS {
        return false;
    }
    let is_bare_name = !program.is_empty()
        && !program.starts_with('-')
        && !program.contains('/')
        && !program.contains('\\');
    if !is_bare_name && !Path::new(program).is_absolute() {
        return false;
    }
    if let Some(cwd) = command.cwd.as_deref()
        && (!Path::new(cwd).is_absolute() || !is_reportable_text(cwd))
    {
        return false;
    }
    command.argv.iter().all(|arg| is_reportable_text(arg))
}

fn format_resume_report(pairs: &[String], sender: ProgramResumeSender<'_>) -> String {
    let mut fields = Vec::with_capacity(pairs.len() + 2);
    fields.push(format!("pid={}", sender.pid));
    fields.push(format!("time={}", sender.time_secs));
    fields.extend(pairs.iter().cloned());
    let body = fields.join(":");
    let mut hasher = Sha256::new();
    hasher.update(body.as_bytes());
    hasher.update(b":");
    hasher.update(sender.token.as_bytes());
    let digest = hasher.finalize();
    let mut mac = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write as _;
        let _ = write!(mac, "{byte:02x}");
    }
    format!("\x1b]7577;{body}:mac={mac}\x1b\\")
}

/// Encode an OSC 7577 resume command, or `None` if it cannot be carried by the protocol.
pub(in crate::tui) fn format_program_resume(
    command: &ProgramResumeCommand,
    sender: ProgramResumeSender<'_>,
) -> Option<String> {
    if !is_reportable_command(command) {
        return None;
    }
    let encoded_argv: Vec<String> = command
        .argv
        .iter()
        .map(|arg| BASE64_STANDARD.encode(arg.as_bytes()))
        .collect();
    let mut pairs = vec![format!("argv={}", encoded_argv.join(","))];
    if let Some(cwd) = command.cwd.as_deref() {
        pairs.push(format!("cwd={}", BASE64_STANDARD.encode(cwd.as_bytes())));
    }
    let sequence = format_resume_report(&pairs, sender);
    (sequence.len() <= MAX_RESUME_SEQUENCE_BYTES).then_some(sequence)
}

/// Encode an OSC 7577 clear report (sent when the user explicitly quits).
pub(in crate::tui) fn format_program_resume_clear(sender: ProgramResumeSender<'_>) -> String {
    format_resume_report(&["clear=1".to_owned()], sender)
}

/// Build an OSC 7577 resume command for a persisted session file.
pub(in crate::tui) fn build_program_resume_command(
    session_file: Option<&Path>,
    cwd: &Path,
) -> Option<ProgramResumeCommand> {
    let path = session_file?;
    if !path.exists() {
        return None;
    }
    let session_str = path.to_str()?.to_owned();
    let cwd_str = cwd.to_str()?.to_owned();
    Some(ProgramResumeCommand {
        argv: vec![APP_NAME.to_owned(), "--session".to_owned(), session_str],
        cwd: Some(cwd_str),
    })
}

/// Tracks OSC 7577 resume command reporting for the current interactive session.
pub(in crate::tui) struct ProgramResumeReporter {
    token: String,
    reported: Option<ProgramResumeCommand>,
}

impl ProgramResumeReporter {
    pub(in crate::tui) fn from_env() -> Option<Self> {
        let token = std::env::var(PROGRAM_RESUME_TOKEN_ENV)
            .ok()
            .filter(|value| !value.is_empty())?;
        Some(Self::new(token))
    }

    pub(in crate::tui) fn new(token: String) -> Self {
        Self {
            token,
            reported: None,
        }
    }

    pub(in crate::tui) fn report(
        &mut self,
        command: Option<ProgramResumeCommand>,
    ) -> Option<String> {
        if command == self.reported {
            return None;
        }
        Some(self.encode(command))
    }

    pub(in crate::tui) fn report_if_none(
        &mut self,
        command: Option<ProgramResumeCommand>,
    ) -> Option<String> {
        if self.reported.is_some() {
            return None;
        }
        self.report(command)
    }

    pub(in crate::tui) fn report_again(
        &mut self,
        command: Option<ProgramResumeCommand>,
    ) -> Option<String> {
        if command.is_none() && self.reported.is_none() {
            return None;
        }
        Some(self.encode(command))
    }

    pub(in crate::tui) fn clear(&mut self) -> Option<String> {
        self.reported.as_ref()?;
        Some(self.encode(None))
    }

    fn encode(&mut self, command: Option<ProgramResumeCommand>) -> String {
        let time_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let sender = ProgramResumeSender {
            token: &self.token,
            pid: std::process::id(),
            time_secs,
        };
        let sequence = command
            .as_ref()
            .and_then(|cmd| format_program_resume(cmd, sender))
            .unwrap_or_else(|| format_program_resume_clear(sender));
        self.reported = command;
        sequence
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pi_core::{AssistantMessage, ContentBlock, ModelId, ProviderId, Usage};

    fn assistant_message(stop_reason: StopReason, error_message: Option<&str>) -> Message {
        Message::assistant(AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            content: vec![ContentBlock::Text(pi_core::TextContent::new("ok"))],
            api: "test".into(),
            provider: ProviderId::new("test"),
            model: ModelId::new("test-model"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason,
            error_message: error_message.map(str::to_owned),
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 0,
        })
    }

    #[test]
    fn osc7501_reply_detection_accepts_bel_and_st() {
        assert!(is_program_status_reply("\x1b]7501;?\x1b\\"));
        assert!(is_program_status_reply(
            "\x1b]7501;?:states=idle,working,done,blocked,error:kinds=permission,question,auth\x1b\\"
        ));
        assert!(is_program_status_reply("\x1b]7501;?:states=idle\x07"));
        assert!(!is_program_status_reply("\x1b]7501;state=idle\x1b\\"));
        assert!(!is_program_status_reply("\x1b]10;rgb:00/00/00\x07"));
    }

    #[test]
    fn format_program_status_base64_encodes_msg_and_handles_states() {
        let working = ProgramStatus {
            state: ProgramStatusState::Working,
            app: Some("pi".into()),
            kind: Some(BlockedKind::Permission), // ignored unless blocked
            message: Some("Hello\nWorld".into()),
            progress: Some(42),
        };
        let expected_msg = BASE64_STANDARD.encode("Hello World");
        assert_eq!(
            format_program_status(&working),
            format!("\x1b]7501;state=working:app=pi:msg={expected_msg}:progress=42\x1b\\")
        );

        let blocked = ProgramStatus {
            state: ProgramStatusState::Blocked,
            app: Some("pi".into()),
            kind: Some(BlockedKind::Auth),
            message: Some("Log in to Anthropic".into()),
            progress: None,
        };
        let expected_auth = BASE64_STANDARD.encode("Log in to Anthropic");
        assert_eq!(
            format_program_status(&blocked),
            format!("\x1b]7501;state=blocked:app=pi:kind=auth:msg={expected_auth}\x1b\\")
        );

        assert_eq!(
            format_program_status(&ProgramStatus::clear()),
            "\x1b]7501;state=clear\x1b\\"
        );
    }

    #[test]
    fn reporter_tracks_lifecycle_errors_and_blocked_stack() {
        let mut reporter = ProgramStatusReporter::new(Some("my-session".into()));
        let initial = reporter.take_if_changed().unwrap();
        assert_eq!(initial.state, ProgramStatusState::Idle);
        assert_eq!(initial.app.as_deref(), Some("pi"));
        assert_eq!(initial.message, None);
        assert!(reporter.take_if_changed().is_none());

        let working = reporter
            .handle_session_event(&AgentSessionEvent::Agent(Box::new(AgentEvent::AgentStart)))
            .unwrap();
        assert_eq!(working.state, ProgramStatusState::Working);
        assert_eq!(working.message.as_deref(), Some("my-session"));

        assert!(
            reporter
                .handle_session_event(&AgentSessionEvent::Agent(Box::new(
                    AgentEvent::MessageEnd {
                        message: assistant_message(StopReason::Error, Some("boom\ndetails")),
                    }
                )))
                .is_none()
        );

        let err = reporter
            .handle_session_event(&AgentSessionEvent::AgentSettled { aborted: false })
            .unwrap();
        assert_eq!(err.state, ProgramStatusState::Error);
        assert_eq!(err.message.as_deref(), Some("boom"));

        let blocked = reporter
            .set_blocked(
                "trust-prompt",
                Some(BlockedStatus::from_dialog(
                    BlockedKind::Permission,
                    "Trust project?\n/tmp/repo",
                )),
            )
            .unwrap();
        assert_eq!(blocked.state, ProgramStatusState::Blocked);
        assert_eq!(blocked.kind, Some(BlockedKind::Permission));
        assert_eq!(blocked.message.as_deref(), Some("Trust project?"));

        let unblocked = reporter.set_blocked("trust-prompt", None).unwrap();
        assert_eq!(unblocked.state, ProgramStatusState::Error);
    }

    #[test]
    fn osc7577_formats_valid_command_with_sha256_mac_and_clears() {
        let cmd = ProgramResumeCommand {
            argv: vec!["pi".into(), "--session".into(), "/tmp/s.jsonl".into()],
            cwd: Some("/tmp/repo".into()),
        };
        let sender = ProgramResumeSender {
            token: "secret-token",
            pid: 1234,
            time_secs: 1_700_000_000,
        };
        let seq = format_program_resume(&cmd, sender).expect("valid command");
        let body = format!(
            "pid=1234:time=1700000000:argv={},{},{}:cwd={}",
            BASE64_STANDARD.encode("pi"),
            BASE64_STANDARD.encode("--session"),
            BASE64_STANDARD.encode("/tmp/s.jsonl"),
            BASE64_STANDARD.encode("/tmp/repo"),
        );
        let mut hasher = Sha256::new();
        hasher.update(format!("{body}:secret-token").as_bytes());
        let expected_mac = hasher
            .finalize()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        assert_eq!(seq, format!("\x1b]7577;{body}:mac={expected_mac}\x1b\\"));

        let clear = format_program_resume_clear(sender);
        assert!(clear.starts_with("\x1b]7577;pid=1234:time=1700000000:clear=1:mac="));
        assert!(clear.ends_with("\x1b\\"));

        // Relative program path must be rejected.
        let invalid = ProgramResumeCommand {
            argv: vec!["./pi".into()],
            cwd: Some("/tmp/repo".into()),
        };
        assert!(format_program_resume(&invalid, sender).is_none());
    }

    #[test]
    fn resume_reporter_deduplicates_and_clears() {
        let mut reporter = ProgramResumeReporter::new("tok".into());
        let cmd = ProgramResumeCommand {
            argv: vec!["pi".into(), "--session".into(), "/tmp/a.jsonl".into()],
            cwd: Some("/tmp".into()),
        };
        assert!(reporter.report_if_none(Some(cmd.clone())).is_some());
        assert!(reporter.report_if_none(Some(cmd.clone())).is_none());
        assert!(reporter.report(Some(cmd.clone())).is_none());
        assert!(reporter.report_again(Some(cmd)).is_some());
        assert!(reporter.clear().is_some());
        assert!(reporter.clear().is_none());
    }
}
