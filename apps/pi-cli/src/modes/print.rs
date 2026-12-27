use std::future::Future;

use pi_core::{Message, StopReason};
use pi_session::{
    AgentSessionEvent, PromptOutcome, ReplayOptions, ResumeOutcome, Session, SessionError,
    SessionInput, SessionUpdate, ShellExecutionOptions,
};

use super::{assistant_text, poll_observation_now, shell_command};

pub(crate) async fn run_print(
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

async fn run_print_with_sinks(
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
            message
                .content
                .push(ContentBlock::Text(TextContent::new(text)));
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

    #[tokio::test]
    async fn run_print_survives_stale_generation_refresh_during_prompt() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

        use pi_core::{ModelId, ProviderId};
        use pi_session::{
            CreateSessionOptions, PreparedSessionGeneration, SessionGenerationRequest,
            SessionManager, SessionOptions,
        };

        let stale = Arc::new(AtomicBool::new(true));
        let generations = Arc::new(AtomicUsize::new(0));
        let manager = SessionManager::new({
            let stale = Arc::clone(&stale);
            let generations = Arc::clone(&generations);
            move |_request: SessionGenerationRequest| {
                let stale = Arc::clone(&stale);
                let generations = Arc::clone(&generations);
                async move {
                    let generation = generations.fetch_add(1, Ordering::SeqCst);
                    let turn_text = if generation == 0 {
                        "stale answer"
                    } else {
                        "refreshed print answer"
                    };
                    let runtime = pi_agent::PiRuntime::builder()
                        .provider(pi_test_support::ScriptedProviderPlugin::scripted([
                            pi_test_support::ScriptedTurn::Text(turn_text.to_string()),
                        ]))
                        .agent_options(pi_agent::AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..pi_agent::AgentOptions::default()
                        })
                        .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                        .build()?;
                    let options = if generation == 0 {
                        let stale_flag = Arc::clone(&stale);
                        SessionOptions::default().generation_freshness(Arc::new(move || {
                            Ok(stale_flag.load(Ordering::SeqCst))
                        }))
                    } else {
                        SessionOptions::default()
                    };
                    Ok(PreparedSessionGeneration::new(runtime, options))
                }
            }
        });
        let session = manager
            .create_session(CreateSessionOptions::ephemeral())
            .await
            .unwrap();
        assert_eq!(generations.load(Ordering::SeqCst), 1);

        let mut outputs = Vec::new();
        let mut notices = Vec::new();
        super::run_print_with_sinks(
            session,
            Some("hello".into()),
            false,
            &mut |text| outputs.push(text.to_string()),
            &mut |notice| notices.push(notice),
        )
        .await
        .expect("print mode should survive stale-generation refresh");

        assert_eq!(generations.load(Ordering::SeqCst), 2);
        assert_eq!(outputs, vec!["refreshed print answer"]);
        assert!(notices.is_empty());
        manager.shutdown().await.unwrap();
    }
}
