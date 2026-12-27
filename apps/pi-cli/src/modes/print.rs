use std::future::Future;

use pi_core::{Message, StopReason};
use pi_session::{
    AgentSessionEvent, PromptOutcome, ReplayOptions, ResumeOutcome, Session, SessionError,
    SessionInput, SessionUpdate, ShellExecutionOptions,
};

use super::{assistant_text, poll_observation_now, shell_command};

pub async fn run_print(
    session: Session,
    input: Option<SessionInput>,
    resume_run: bool,
) -> Result<(), String> {
    run_print_with_sinks(
        session,
        input,
        resume_run,
        &mut |text| {
            print!("{text}");
            if !text.ends_with('\n') {
                println!();
            }
        },
        &mut |notice| {
            println!("{notice}");
        },
    )
    .await
}

pub async fn run_print_with_sinks(
    session: Session,
    input: Option<SessionInput>,
    resume_run: bool,
    on_output: &mut impl FnMut(&str),
    on_notice: &mut impl FnMut(String),
) -> Result<(), String> {
    if resume_run && session.pending_recovery().is_some() {
        let outcome = run_observed_print_op(
            &session,
            session.resume_interrupted(ReplayOptions::default()),
            on_notice,
        )
        .await?;
        match outcome {
            ResumeOutcome::Completed(Some(agent_outcome)) => {
                if input.is_none()
                    && let Some(text) = print_agent_outcome(&agent_outcome.new_messages)?
                {
                    on_output(&text);
                }
            }
            ResumeOutcome::Completed(None) | ResumeOutcome::NothingToResume => {}
            ResumeOutcome::CircuitBroken { attempts, .. } => {
                return Err(format!(
                    "Interrupted operation exceeded restart limit ({attempts} attempts)"
                ));
            }
        }
    } else if resume_run
        && (session.can_continue_suspended()
            || session.has_pending_messages()
            || session.can_continue_stopped())
    {
        let outcome = run_observed_print_op(
            &session,
            async {
                if session.can_continue_suspended() {
                    session.continue_suspended().await
                } else if session.has_pending_messages() {
                    session.run_next_queued().await
                } else {
                    session.continue_stopped().await
                }
            },
            on_notice,
        )
        .await?;
        if input.is_none()
            && let PromptOutcome::Agent(agent_outcome) = outcome
            && let Some(text) = print_agent_outcome(&agent_outcome.new_messages)?
        {
            on_output(&text);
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
        on_output(&result.output);
        return Ok(());
    }
    let outcome = run_observed_print_op(&session, session.prompt(input), on_notice).await?;
    match outcome {
        PromptOutcome::Agent(outcome) => {
            if let Some(text) = print_agent_outcome(&outcome.new_messages)? {
                on_output(&text);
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

async fn run_observed_print_op<T>(
    session: &Session,
    operation: impl Future<Output = Result<T, SessionError>>,
    on_notice: &mut impl FnMut(String),
) -> Result<T, String> {
    let mut observation = session.observe_lossless();
    tokio::pin!(operation);
    let mut observation_open = true;
    loop {
        tokio::select! {
            biased;
            update = observation.recv(), if observation_open => match update {
                Some(SessionUpdate::Event { event, .. }) => handle_print_event(event, on_notice),
                Some(SessionUpdate::Reset { .. }) => {}
                None => observation_open = false,
            },
            result = &mut operation => {
                let outcome = result.map_err(|error| error.to_string())?;
                while observation_open {
                    match poll_observation_now(&mut observation).await {
                        Some(Some(SessionUpdate::Event { event, .. })) => {
                            handle_print_event(event, on_notice);
                        }
                        Some(Some(SessionUpdate::Reset { .. })) => {}
                        Some(None) => observation_open = false,
                        None => break,
                    }
                }
                return Ok(outcome);
            }
        }
    }
}

fn handle_print_event(event: AgentSessionEvent, on_notice: &mut impl FnMut(String)) {
    if let AgentSessionEvent::PluginNotice { message, .. } = event {
        on_notice(message);
    }
}

pub fn print_agent_outcome(messages: &[Message]) -> Result<Option<String>, String> {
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
