use std::sync::{Arc, Mutex};

use pi_rpc::json_wire::{session_event_json, session_header_json};
use pi_session::{
    AgentSessionEvent, CursorDeliveryMode, GenerationHandle, ReplayOptions, ResumeOutcome, Session,
    SessionError, SessionEventCursor, SessionInput, SessionStreamPayload, SessionStreamUpdate,
    ShellExecutionOptions,
};
use serde_json::Value;

use super::shell_command;

const JSON_MODE_HIGH_WATERMARK: usize = 2_048;

/// Cross-generation `EventRingBuffer` cursor collector for `--json` mode.
///
/// Bound via `ProductSessionFactory::with_generation_binding` before initial
/// `session_start` so startup diagnostics/notices and stale-generation refreshes
/// flow through the session's shared `EventRingBuffer` without manual per-generation
/// observer re-registration.
#[derive(Clone, Default)]
pub struct JsonEventStream {
    cursor: Arc<Mutex<Option<SessionEventCursor>>>,
}

impl JsonEventStream {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn bind_generation(&self, generation: &GenerationHandle) {
        let mut slot = self
            .cursor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(
                generation.subscribe(CursorDeliveryMode::LosslessBackpressured {
                    high_watermark: JSON_MODE_HIGH_WATERMARK,
                }),
            );
        }
    }

    fn take_or_subscribe(&self, session: &Session) -> SessionEventCursor {
        if let Some(mut cursor) = self
            .cursor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            // Remain silent until `run_json` emits the session header and arms streaming;
            // startup plugin diagnostics are already reported on stderr before `run_json`.
            while cursor.try_recv().is_some() {}
            cursor
        } else {
            session.subscribe(CursorDeliveryMode::LosslessBackpressured {
                high_watermark: JSON_MODE_HIGH_WATERMARK,
            })
        }
    }
}

pub async fn run_json(
    session: Session,
    input: Option<SessionInput>,
    resume_run: bool,
    event_stream: Option<JsonEventStream>,
) -> Result<(), String> {
    run_json_with_emitter(session, input, resume_run, event_stream, &mut emit).await
}

pub async fn run_json_with_emitter(
    session: Session,
    input: Option<SessionInput>,
    resume_run: bool,
    event_stream: Option<JsonEventStream>,
    emit_fn: &mut impl FnMut(Value),
) -> Result<(), String> {
    let mut cursor = match event_stream {
        Some(stream) => stream.take_or_subscribe(&session),
        None => session.subscribe(CursorDeliveryMode::LosslessBackpressured {
            high_watermark: JSON_MODE_HIGH_WATERMARK,
        }),
    };
    let mut fallback_generation = session.current_generation();
    emit_fn(session_header_json(&session.history().header())?);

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

    tokio::pin!(worker);
    let mut cursor_open = true;
    loop {
        tokio::select! {
            biased;
            update = cursor.recv(), if cursor_open => match update {
                Some(update) => handle_stream_update(update, &mut fallback_generation, emit_fn)?,
                None => cursor_open = false,
            },
            result = &mut worker => {
                result.map_err(|error| error.to_string())?;
                while let Some(update) = cursor.try_recv() {
                    handle_stream_update(update, &mut fallback_generation, emit_fn)?;
                }
                break;
            }
        }
    }
    Ok(())
}

fn handle_stream_update(
    update: SessionStreamUpdate,
    fallback_generation: &mut GenerationHandle,
    emit_fn: &mut impl FnMut(Value),
) -> Result<(), String> {
    match update {
        SessionStreamUpdate::Event(ev) => {
            if let Some(g) = ev.generation.as_ref().and_then(|w| w.upgrade()) {
                *fallback_generation = g;
            }
            match &ev.payload {
                SessionStreamPayload::Event(event) => emit_wire_event(
                    fallback_generation,
                    event.clone(),
                    ev.run_id.as_deref(),
                    emit_fn,
                ),
                SessionStreamPayload::GenerationChanged { .. } => Ok(()),
            }
        }
        SessionStreamUpdate::Reset { .. } => {
            Err("session event stream lagged during JSON output".to_string())
        }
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
