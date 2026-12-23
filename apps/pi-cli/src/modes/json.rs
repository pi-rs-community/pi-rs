use std::sync::{Arc, Mutex};

use pi_rpc::json_wire::{session_event_json, session_header_json};
use pi_session::{
    AgentSessionEvent, GenerationHandle, ReplayOptions, ResumeOutcome, RevisionedAgentSessionEvent,
    Session, SessionError, SessionEventObserver, SessionEventObserverGuard, SessionInput,
    SessionObservation, SessionResetReason, SessionUpdate, ShellExecutionOptions,
    WeakGenerationHandle,
};
use serde_json::Value;
use tokio::sync::mpsc;

use super::{poll_observation_now, shell_command};

type BoundEventSender = mpsc::UnboundedSender<(GenerationHandle, RevisionedAgentSessionEvent)>;

#[derive(Default)]
struct JsonEventStreamState {
    sender: Option<BoundEventSender>,
    subscriptions: Vec<(WeakGenerationHandle, Option<SessionEventObserverGuard>)>,
}

/// Generation-bound synchronous event collector for `--json` mode.
///
/// Bound via `ProductSessionFactory::with_generation_binding` before `session_start`
/// so stale-generation refreshes never drop early post-refresh events (`agent_start`,
/// `turn_start`, `message_start`) before an async `SessionObservation` switches over.
/// Remains silent until [`run_json`] emits the session header and arms it.
#[derive(Clone, Default)]
pub(crate) struct JsonEventStream {
    state: Arc<Mutex<JsonEventStreamState>>,
}

impl JsonEventStream {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn bind_generation(&self, generation: &GenerationHandle) {
        let weak = generation.downgrade();
        let mut removed = Vec::new();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state
                .subscriptions
                .iter()
                .any(|(current, _)| current.ptr_eq(&weak))
            {
                return;
            }
            state.subscriptions.retain_mut(|(current, guard)| {
                let live = current
                    .upgrade()
                    .is_some_and(|generation| !generation.is_closed());
                if !live {
                    removed.push(guard.take());
                }
                live
            });
            state.subscriptions.push((weak.clone(), None));
        }
        drop(removed);
        let observer = Arc::new(JsonGenerationObserver {
            generation: weak.clone(),
            state: Arc::clone(&self.state),
        });
        let mut guard = Some(generation.observe_events(observer));
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((_, slot)) = state
                .subscriptions
                .iter_mut()
                .find(|(current, _)| current.ptr_eq(&weak))
            {
                *slot = guard.take();
            }
        }
        drop(guard);
    }

    fn arm(
        &self,
        current: &GenerationHandle,
    ) -> (
        JsonEventStreamGuard,
        mpsc::UnboundedReceiver<(GenerationHandle, RevisionedAgentSessionEvent)>,
    ) {
        self.bind_generation(current);
        let (tx, rx) = mpsc::unbounded_channel();
        {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.sender = Some(tx);
        }
        (
            JsonEventStreamGuard {
                state: Arc::clone(&self.state),
            },
            rx,
        )
    }
}

struct JsonEventStreamGuard {
    state: Arc<Mutex<JsonEventStreamState>>,
}

impl Drop for JsonEventStreamGuard {
    fn drop(&mut self) {
        let removed = {
            let mut state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.sender = None;
            std::mem::take(&mut state.subscriptions)
        };
        // Never drop observer guards under our mutex.
        drop(removed);
    }
}

struct JsonGenerationObserver {
    generation: WeakGenerationHandle,
    state: Arc<Mutex<JsonEventStreamState>>,
}

#[async_trait::async_trait]
impl SessionEventObserver for JsonGenerationObserver {
    fn on_event(&self, event: &RevisionedAgentSessionEvent) -> Result<(), String> {
        let sender = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .sender
            .clone();
        if let Some(sender) = sender
            && let Some(generation) = self.generation.upgrade()
        {
            let _ = sender.send((generation, event.clone()));
        }
        Ok(())
    }
}

pub(crate) async fn run_json(
    session: Session,
    input: Option<SessionInput>,
    resume_run: bool,
    event_stream: Option<JsonEventStream>,
) -> Result<(), String> {
    run_json_with_emitter(session, input, resume_run, event_stream, &mut emit).await
}

async fn run_json_with_emitter(
    session: Session,
    input: Option<SessionInput>,
    resume_run: bool,
    event_stream: Option<JsonEventStream>,
    emit_fn: &mut impl FnMut(Value),
) -> Result<(), String> {
    let worker = async {
        if resume_run {
            if session.can_continue_suspended() {
                let _ = session.continue_suspended().await?;
            } else if session.pending_recovery().is_some() {
                if let ResumeOutcome::CircuitBroken { attempts, .. } =
                    session.resume_interrupted(ReplayOptions::default()).await?
                {
                    return Err(SessionError::Runtime(format!(
                        "Interrupted operation exceeded restart limit ({attempts} attempts)"
                    )));
                }
            } else if session.has_pending_messages() {
                let _ = session.run_next_queued().await?;
            } else if session.can_continue_stopped() {
                let _ = session.continue_stopped().await?;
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
            session
                .execute_shell(
                    command,
                    ShellExecutionOptions {
                        exclude_from_context: excluded,
                        ..ShellExecutionOptions::default()
                    },
                )
                .await
                .map(|_| ())
        } else {
            session.prompt(input).await.map(|_| ())
        }
    };

    if let Some(stream) = event_stream {
        let (_guard, mut events) = stream.arm(&session.current_generation());
        emit_fn(session_header_json(&session.history().header())?);
        tokio::pin!(worker);
        loop {
            tokio::select! {
                biased;
                Some((generation, event)) = events.recv() => {
                    emit_wire_event(&generation, event.event, event.run_id.as_deref(), emit_fn)?;
                }
                result = &mut worker => {
                    result.map_err(|error| error.to_string())?;
                    while let Ok((generation, event)) = events.try_recv() {
                        emit_wire_event(&generation, event.event, event.run_id.as_deref(), emit_fn)?;
                    }
                    break;
                }
            }
        }
        return Ok(());
    }

    let mut observation = session.observe();
    emit_fn(session_header_json(&session.history().header())?);
    tokio::pin!(worker);
    let mut observation_open = true;
    loop {
        tokio::select! {
            biased;
            update = observation.recv(), if observation_open => match update {
                Some(update) => handle_json_update(update, &observation, emit_fn)?,
                None => observation_open = false,
            },
            result = &mut worker => {
                result.map_err(|error| error.to_string())?;
                while observation_open {
                    match poll_observation_now(&mut observation).await {
                        Some(Some(update)) => {
                            handle_json_update(update, &observation, emit_fn)?;
                        }
                        Some(None) => observation_open = false,
                        None => break,
                    }
                }
                break;
            }
        }
    }
    Ok(())
}

fn handle_json_update(
    update: SessionUpdate,
    observation: &SessionObservation,
    emit_fn: &mut impl FnMut(Value),
) -> Result<(), String> {
    match update {
        SessionUpdate::Event { event, run_id, .. } => emit_wire_event(
            &observation.current_generation(),
            event,
            run_id.as_deref(),
            emit_fn,
        ),
        SessionUpdate::Reset {
            reason: SessionResetReason::Replacement,
            ..
        } => Ok(()),
        SessionUpdate::Reset {
            reason: SessionResetReason::Lagged { .. },
            ..
        } => Err("session event stream lagged during JSON output".to_string()),
    }
}

fn emit_wire_event(
    generation: &GenerationHandle,
    event: AgentSessionEvent,
    run_id: Option<&str>,
    emit_fn: &mut impl FnMut(Value),
) -> Result<(), String> {
    if let Some(value) = session_event_json(event, generation, run_id)? {
        emit_fn(value);
    }
    Ok(())
}

fn emit(value: Value) {
    println!(
        "{}",
        serde_json::to_string(&value).expect("JSON event serialization")
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use pi_core::{ModelId, ProviderId};
    use pi_session::{
        CreateSessionOptions, PreparedSessionGeneration, SessionGenerationRequest, SessionManager,
        SessionOptions,
    };

    use super::{JsonEventStream, run_json_with_emitter};

    #[tokio::test]
    async fn run_json_with_generation_binding_captures_all_events_across_stale_refresh() {
        let stale = Arc::new(AtomicBool::new(true));
        let generations = Arc::new(AtomicUsize::new(0));
        let event_stream = JsonEventStream::new();
        let manager = SessionManager::new({
            let stale = Arc::clone(&stale);
            let generations = Arc::clone(&generations);
            let event_stream = event_stream.clone();
            move |_request: SessionGenerationRequest| {
                let stale = Arc::clone(&stale);
                let generations = Arc::clone(&generations);
                let event_stream = event_stream.clone();
                async move {
                    let generation = generations.fetch_add(1, Ordering::SeqCst);
                    let turn_text = if generation == 0 {
                        "stale answer"
                    } else {
                        "refreshed json answer"
                    };
                    let runtime = pi_runtime::PiRuntime::builder()
                        .provider(pi_test_support::ScriptedProviderPlugin::scripted([
                            pi_test_support::ScriptedTurn::Text(turn_text.to_string()),
                        ]))
                        .agent_options(pi_agent::AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..pi_agent::AgentOptions::default()
                        })
                        .system_prompt(pi_runtime::SystemPrompt::Final("test".into()))
                        .build()?;
                    let options = if generation == 0 {
                        let stale_flag = Arc::clone(&stale);
                        SessionOptions::default().generation_freshness(Arc::new(move || {
                            Ok(stale_flag.load(Ordering::SeqCst))
                        }))
                    } else {
                        SessionOptions::default()
                    };
                    Ok(
                        PreparedSessionGeneration::new(runtime, options).bind_generation(
                            move |generation| event_stream.bind_generation(&generation),
                        ),
                    )
                }
            }
        });
        let session = manager
            .create_session(CreateSessionOptions::ephemeral())
            .await
            .unwrap();
        assert_eq!(generations.load(Ordering::SeqCst), 1);

        let mut emitted = Vec::new();
        run_json_with_emitter(
            session,
            Some("hello".into()),
            false,
            Some(event_stream),
            &mut |value| {
                emitted.push(value);
            },
        )
        .await
        .expect("json mode should survive stale-generation refresh");

        assert_eq!(generations.load(Ordering::SeqCst), 2);
        let types: Vec<&str> = emitted
            .iter()
            .filter_map(|value| value.get("type").and_then(|v| v.as_str()))
            .collect();
        assert_eq!(types.first().copied(), Some("session"));
        assert!(
            types.contains(&"agent_start"),
            "expected agent_start after refresh, got types: {types:?}"
        );
        assert!(
            types.contains(&"agent_end"),
            "expected agent_end after refresh, got types: {types:?}"
        );
        assert!(
            emitted
                .iter()
                .any(|value| value.to_string().contains("refreshed json answer")),
            "expected refreshed assistant text in emitted JSON events: {emitted:?}"
        );
        manager.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn run_json_observe_fallback_survives_stale_generation_refresh() {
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
                    let runtime = pi_runtime::PiRuntime::builder()
                        .provider(pi_test_support::ScriptedProviderPlugin::scripted([
                            pi_test_support::ScriptedTurn::Text("refreshed fallback".to_string()),
                        ]))
                        .agent_options(pi_agent::AgentOptions {
                            provider_id: ProviderId::new("scripted"),
                            model_id: ModelId::new("test"),
                            ..pi_agent::AgentOptions::default()
                        })
                        .system_prompt(pi_runtime::SystemPrompt::Final("test".into()))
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
        let mut emitted = Vec::new();
        run_json_with_emitter(session, Some("hello".into()), false, None, &mut |value| {
            emitted.push(value);
        })
        .await
        .expect("observe fallback should not fail on stale-generation refresh");
        assert_eq!(generations.load(Ordering::SeqCst), 2);
        assert_eq!(emitted[0]["type"], "session");
        manager.shutdown().await.unwrap();
    }
}
