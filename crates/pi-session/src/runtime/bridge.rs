//! Ordered translation of Agent observations into durable product events.
use std::sync::Arc;

use pi_agent::EventError;
use pi_core::{AgentEvent, ContentBlock, Message, UserMessage};

use super::Generation;
use super::run::will_retry_after_agent_end;

pub(super) fn attach(session: &Arc<Generation>) {
    session.runtime.agent().set_intent_sink(Some(
        Arc::clone(&session.activity) as Arc<dyn pi_agent::ToolIntentSink>
    ));
    let events = Arc::clone(&session.events);
    let agent = session.runtime.agent().downgrade();
    let activity = Arc::clone(&session.activity);
    let retry_settings = Arc::clone(&session.config.retry_settings);
    // Weak: the Agent stores this listener, and the session owns the Agent.
    let classifier = Arc::downgrade(session);
    session.runtime.agent().subscribe(Arc::new(
        move |event: AgentEvent, signal: pi_core::AbortSignal| {
            let events = Arc::clone(&events);
            let agent = agent.clone();
            let activity = Arc::clone(&activity);
            let retry_settings = Arc::clone(&retry_settings);
            let classifier = classifier.clone();
            async move {
                if matches!(event, AgentEvent::MessageUpdate { .. }) {
                    if !events.publish_agent_message_update(event, || agent.state()) {
                        return Ok(());
                    }
                    events
                        .wait_for_ring_capacity(&signal)
                        .await
                        .map_err(EventError)?;
                    return Ok(());
                }
                if matches!(event, AgentEvent::ToolExecutionUpdate { .. }) {
                    if !agent.is_alive() {
                        return Ok(());
                    }
                    events.publish_tool_execution_update(event);
                    events
                        .wait_for_ring_capacity(&signal)
                        .await
                        .map_err(EventError)?;
                    return Ok(());
                }
                let Some(state) = agent.state() else {
                    return Ok(());
                };
                if let AgentEvent::MessageStart { message } = &event {
                    activity.message_started(message, &agent).await;
                }
                let display = activity.display_text(&event);
                let committed = if let AgentEvent::MessageEnd { message } = &event {
                    let discovered = matches!(message, Message::ToolResult(result)
                        if !result.is_error && result.added_tool_names.as_ref().is_some_and(|names| !names.is_empty()));
                    let captures_selection = discovered || matches!(message, Message::System(_) | Message::Assistant(_));
                    Some(
                        activity
                            .message_ended(
                                message,
                                captures_selection.then_some(state.active_tools.as_slice()),
                            )
                            .await
                            .map_err(|error| EventError(error.to_string()))?,
                    )
                } else {
                    None
                };
                let configuration_state = committed
                    .as_ref()
                    .and_then(|committed| committed.configuration.as_ref())
                    .map(|_| state.clone());
                // Snapshot the originating run before the event can be queued
                // for consumers. Deltas are already correlated by stream/call.
                let run_id = if matches!(event, AgentEvent::ToolExecutionUpdate { .. }) {
                    None
                } else {
                    activity.run_id()
                };
                match project_product_user_event(event, display.as_deref()) {
                    AgentEvent::AgentEnd { messages } => {
                        let settings = *retry_settings
                            .read()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        let will_retry = classifier.upgrade().is_some_and(|session| {
                            will_retry_after_agent_end(
                                &messages,
                                settings,
                                activity.retry_attempt(),
                                |message| session.classify_assistant_error(message),
                            )
                        });
                        events.publish_agent_end(messages, will_retry, state, run_id);
                    }
                    event => events.publish_agent(event, state, run_id),
                }
                if let Some(committed) = committed {
                    if let Some(queue) = committed.queue {
                        events.publish_queue(queue);
                    }
                    events.publish_entry(committed.entry, crate::EntryAppendOrigin::Agent);
                    if let Some(configuration) = committed.configuration {
                        events.publish_initialized_context(
                            configuration,
                            configuration_state.expect("cloned when configuration is present"),
                            crate::EntryAppendOrigin::Configuration,
                        );
                    }
                }
                events
                    .wait_for_ring_capacity(&signal)
                    .await
                    .map_err(EventError)?;
                Ok(())
            }
        },
    ));
}

fn project_product_user_event(event: AgentEvent, display_text: Option<&str>) -> AgentEvent {
    let Some(display_text) = display_text else {
        return event;
    };
    let display_message = |message: Message| match message {
        Message::User(user) => {
            let mut displayed = UserMessage::text(display_text, user.timestamp_ms);
            displayed.content.extend(
                user.content
                    .iter()
                    .filter(|block| matches!(block, ContentBlock::Image(_)))
                    .cloned(),
            );
            Message::user(displayed)
        }
        other => other,
    };
    match event {
        AgentEvent::MessageStart { message } => AgentEvent::MessageStart {
            message: display_message(message),
        },
        AgentEvent::MessageEnd { message } => AgentEvent::MessageEnd {
            message: display_message(message),
        },
        other => other,
    }
}
