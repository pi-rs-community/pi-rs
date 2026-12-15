use pi_core::{Message, StopReason};
use pi_session::{
    AgentSessionEvent, PiSession, PromptOutcome, ReplayOptions, ResumeOutcome,
    RevisionedAgentSessionEvent, SessionInput, ShellExecutionOptions,
};

use super::{assistant_text, shell_command};

pub(crate) async fn run_print(
    session_handle: PiSession,
    input: Option<SessionInput>,
    resume_run: bool,
) -> Result<(), String> {
    let session = session_handle.current();
    if resume_run && session.pending_recovery().is_some() {
        let mut subscription = session.subscribe();
        let resumption = session.resume_interrupted(ReplayOptions::default());
        tokio::pin!(resumption);
        let outcome = loop {
            tokio::select! {
                result = &mut resumption => {
                    let outcome = result.map_err(|error| error.to_string())?;
                    while let Ok(event) = subscription.events.try_recv() {
                        print_extension_notice(&subscription, event);
                    }
                    break outcome;
                }
                event = subscription.events.recv() => match event {
                    Ok(event) => print_extension_notice(&subscription, event),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        subscription.snapshot = session.snapshot();
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err("session event stream closed during print recovery".to_string());
                    }
                }
            }
        };
        match outcome {
            ResumeOutcome::Completed(Some(agent_outcome)) => {
                if input.is_none()
                    && let Some(text) = print_agent_outcome(&agent_outcome.new_messages)?
                {
                    print!("{text}");
                    if !text.ends_with('\n') {
                        println!();
                    }
                }
            }
            ResumeOutcome::Completed(None) | ResumeOutcome::NothingToResume => {}
            ResumeOutcome::CircuitBroken { attempts, .. } => {
                return Err(format!(
                    "Interrupted operation exceeded restart limit ({attempts} attempts)"
                ));
            }
        }
    } else if resume_run && (session.has_pending_messages() || session.can_continue_stopped()) {
        let mut subscription = session.subscribe();
        let continuation = async {
            if session.has_pending_messages() {
                session.run_next_queued().await
            } else {
                session.continue_stopped().await
            }
        };
        tokio::pin!(continuation);
        let outcome = loop {
            tokio::select! {
                result = &mut continuation => {
                    let outcome = result.map_err(|error| error.to_string())?;
                    while let Ok(event) = subscription.events.try_recv() {
                        print_extension_notice(&subscription, event);
                    }
                    break outcome;
                }
                event = subscription.events.recv() => match event {
                    Ok(event) => print_extension_notice(&subscription, event),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                        subscription.snapshot = session.snapshot();
                    }
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                        return Err("session event stream closed during print continuation".to_string());
                    }
                }
            }
        };
        if input.is_none()
            && let PromptOutcome::Agent(agent_outcome) = outcome
            && let Some(text) = print_agent_outcome(&agent_outcome.new_messages)?
        {
            print!("{text}");
            if !text.ends_with('\n') {
                println!();
            }
        }
    }
    let Some(input) = input else {
        return Ok(());
    };
    if let Some((command, excluded)) = input
        .images()
        .is_empty()
        .then(|| shell_command(input.text()))
        .flatten()
    {
        let result = session
            .execute_shell(
                command,
                ShellExecutionOptions {
                    exclude_from_context: excluded,
                    ..ShellExecutionOptions::default()
                },
            )
            .await
            .map_err(|error| error.to_string())?;
        print!("{}", result.output);
        if !result.output.ends_with('\n') {
            println!();
        }
        return Ok(());
    }
    let mut subscription = session.subscribe();
    let submission = session.prompt(input);
    tokio::pin!(submission);
    let outcome = loop {
        tokio::select! {
            result = &mut submission => {
                let outcome = result.map_err(|error| error.to_string())?;
                while let Ok(event) = subscription.events.try_recv() {
                    print_extension_notice(&subscription, event);
                }
                break outcome;
            }
            event = subscription.events.recv() => match event {
                Ok(event) => print_extension_notice(&subscription, event),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    subscription.snapshot = session.snapshot();
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return Err("session event stream closed during print submission".to_string());
                }
            }
        }
    };
    match outcome {
        PromptOutcome::Agent(outcome) => {
            if let Some(text) = print_agent_outcome(&outcome.new_messages)? {
                print!("{text}");
                if !text.ends_with('\n') {
                    println!();
                }
            }
        }
        PromptOutcome::Handled => {}
        PromptOutcome::Queued { .. } => {
            return Err("print mode cannot leave a queued prompt".to_string());
        }
        _ => return Err("unsupported submission outcome".to_string()),
    }
    Ok(())
}

fn print_extension_notice(
    subscription: &pi_session::AgentSessionSubscription,
    event: RevisionedAgentSessionEvent,
) {
    if event.revision <= subscription.snapshot.revision {
        return;
    }
    if let AgentSessionEvent::PluginNotice { message, .. } = event.event {
        println!("{message}");
    }
}

fn print_agent_outcome(messages: &[Message]) -> Result<Option<String>, String> {
    let Some(Message::Assistant(last)) = messages
        .iter()
        .rev()
        .find(|message| matches!(message, Message::Assistant(_)))
    else {
        return Ok(None);
    };
    if matches!(last.stop_reason, StopReason::Error | StopReason::Aborted) {
        let fallback = if last.stop_reason == StopReason::Aborted {
            "Request aborted"
        } else {
            "Request failed"
        };
        let message = last
            .error_message
            .as_deref()
            .map(str::trim)
            .filter(|text| !text.is_empty())
            .unwrap_or(fallback);
        return Err(message.to_string());
    }
    Ok(assistant_text(&Message::Assistant(last.clone())))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pi_core::{AssistantMessage, ContentBlock, Message, StopReason, TextContent};

    use super::print_agent_outcome;

    fn assistant(stop_reason: StopReason, text: &str, error_message: Option<&str>) -> Message {
        let mut message: AssistantMessage = serde_json::from_value(serde_json::json!({
            "content": [],
            "api": "openai-completions",
            "provider": "fixture",
            "model": "fixture-model",
            "usage": pi_core::Usage::default(),
            "stopReason": "stop",
            "timestamp": 0,
        }))
        .unwrap();
        if !text.is_empty() {
            message.content.push(ContentBlock::Text(TextContent {
                text: text.to_string(),
                text_signature: None,
            }));
        }
        message.stop_reason = stop_reason;
        message.error_message = error_message.map(str::to_string);
        Message::Assistant(Arc::new(message))
    }

    #[test]
    fn print_agent_outcome_returns_error_for_failed_or_aborted_assistant_message() {
        let error = print_agent_outcome(&[assistant(
            StopReason::Error,
            "",
            Some("HTTP 500 provider failure"),
        )])
        .unwrap_err();
        assert_eq!(error, "HTTP 500 provider failure");

        let aborted = print_agent_outcome(&[assistant(StopReason::Aborted, "", None)]).unwrap_err();
        assert_eq!(aborted, "Request aborted");
    }

    #[test]
    fn print_agent_outcome_returns_text_for_successful_assistant_message() {
        let text = print_agent_outcome(&[assistant(StopReason::Stop, "final answer", None)])
            .unwrap()
            .unwrap();
        assert_eq!(text, "final answer");
    }
}
