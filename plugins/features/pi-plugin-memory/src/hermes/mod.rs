
//! Slimmed, first-class Hermes durable memory plugin (`"provider": "hermes"` in `memory.json`).

mod commands;
mod config;
mod core_memory;
pub mod curator;
mod env;
mod model;
mod preparation;
mod presentation;
mod providers;
mod review;
mod tools;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pi_contract::{
    AgentEndEvent, AgentPluginContext, AgentSettledEvent, AgentStartEvent, BeforeAgentStartEvent,
    BeforeAgentStartPatch, MessageEndEvent, MessageEndPatch, NoticeLevel, Plugin, PluginError,
    RegisterContext, SessionExecutionOrigin, ToolCallBlock, ToolCallEvent, ToolCallPatch,
    TurnEndEvent,
};
use pi_core::{AbortHandle, PluginId, RunId};
use pi_session::{
    SessionBeforeCompactEvent, SessionPluginContext, SessionShutdownEvent, SessionShutdownReason,
    SessionStartEvent,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Value, value::RawValue};

use crate::hermes::config::HermesMemoryConfig;
use crate::hermes::core_memory::CoreMemoryStore;
use crate::hermes::providers::{
    MemoryCoordinator, PreCompressPayload, PrefetchInput, ProviderInitContext, SessionEndPayload,
    TurnSyncPayload,
};
use crate::hermes::review::{
    ReviewScheduler,
    execution::{HermesRunLease, HermesRunState, HermesRuns},
    flush, transport,
};

pub use curator::{
    ManagedSkillRoots, discover_managed_skill_roots, has_trust_requiring_project_skills,
    managed_skill_roots,
};
pub use preparation::HermesMemoryOptions;
pub use presentation::HermesMemoryPresenter;
pub use providers::{
    ExternalMemoryProvider, ExternalToolSpec, PreCompressPayload as ExternalPreCompressPayload,
    PrefetchInput as ExternalPrefetchInput, ProviderError,
    ProviderInitContext as ExternalProviderInitContext,
    SessionEndPayload as ExternalSessionEndPayload, TurnSyncPayload as ExternalTurnSyncPayload,
};

pub const HERMES_MEMORY_PLUGIN_ID: &str = "memory-hermes";

pub(crate) fn parse_json<T: DeserializeOwned>(raw: &RawValue) -> serde_json::Result<T> {
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de.disable_recursion_limit();
    let value = T::deserialize(&mut de)?;
    de.end()?;
    Ok(value)
}

pub(crate) fn raw_json<T: Serialize>(value: &T) -> Arc<RawValue> {
    Arc::from(serde_json::value::to_raw_value(value).expect("JSON values serialize as raw JSON"))
}

pub struct HermesMemoryPlugin {
    core_memory: Arc<CoreMemoryStore>,
    coordinator: Arc<MemoryCoordinator>,
    review: Arc<ReviewScheduler>,
    config: HermesMemoryConfig,
    runs: Arc<HermesRuns>,
    foreground_runs: Mutex<HashMap<RunId, (Option<String>, HermesRunLease)>>,
    external_sync: Mutex<Option<(AbortHandle, tokio::task::JoinHandle<()>)>>,
    config_warning_emitted: AtomicBool,
}

#[pi_contract::plugin]
impl Plugin for HermesMemoryPlugin {
    type Options = HermesMemoryOptions;

    fn prepare(
        context: &pi_contract::PrepareContext,
        options: Self::Options,
    ) -> pi_contract::PrepareResult<Option<Self>> {
        preparation::prepare(context, options)
    }

    fn id(&self) -> PluginId {
        PluginId::new(HERMES_MEMORY_PLUGIN_ID)
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
        commands::register(
            context,
            commands::CommandServices {
                core_memory: Arc::clone(&self.core_memory),
                coordinator: Arc::clone(&self.coordinator),
            },
        )?;
        tools::register(
            context,
            Arc::clone(&self.core_memory),
            Arc::clone(&self.coordinator),
            Arc::clone(&self.runs),
        )
    }

    async fn agent_start(
        &self,
        context: AgentPluginContext,
        _: AgentStartEvent,
    ) -> Result<(), PluginError> {
        let lease = self
            .runs
            .attach(
                context.run_id().clone(),
                Arc::new(HermesRunState::default()),
            )
            .map_err(|e| hook_error(self, "agent_start", e))?;
        self.foreground_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(context.run_id().clone(), (context.session.id().ok(), lease));
        Ok(())
    }

    async fn agent_end(
        &self,
        context: AgentPluginContext,
        _: AgentEndEvent,
    ) -> Result<(), PluginError> {
        self.foreground_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(context.run_id());
        Ok(())
    }

    async fn before_agent_start(
        &self,
        context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        let session_id = context.session.id()?;
        self.review.cancel_review_nonblocking(&session_id);
        if let Some((abort, _)) = self
            .external_sync
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            abort.abort();
        }
        let cwd = env::require_cwd(context.env())
            .map_err(|e| hook_error(self, "before_agent_start", e))?;
        let is_subagent = context.session.execution_origin()? == SessionExecutionOrigin::Subagent;
        let mut contributions = self.core_memory.prompt_contributions();
        if let Some(ext) = self.coordinator.cached_system_contribution() {
            contributions.push(ext);
        }
        let mut session_addition = contributions
            .iter()
            .map(|p| p.text.as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        let mut turn_prefetch = None;
        if self.coordinator.has_external()
            && let Some(user_prompt) = latest_user_prompt(&event.input_messages)
        {
            let input = PrefetchInput {
                session_id,
                user_prompt,
                cwd,
                is_subagent,
            };
            let sig = context.signal().clone();
            if let Some((block, warning)) = tokio::select! {
                outcome = self.coordinator.prefetch_contribution(&input) => Some(outcome),
                () = sig.wait() => None,
            } {
                if let Some(w) = warning {
                    context.report_hook_error("external_memory_prefetch", w);
                }
                if let Some(b) = block {
                    turn_prefetch = (!b.text.is_empty()).then(|| b.text.clone());
                    contributions.push(b);
                }
            }
        }
        if (!session_addition.is_empty() || turn_prefetch.is_some()) && is_subagent {
            if !session_addition.is_empty() {
                session_addition.push_str("\n\n");
            }
            session_addition.push_str("This inherited memory context is read-only in this subagent. Durable memory changes belong to the parent session.");
        }
        if session_addition.is_empty() && turn_prefetch.is_none() {
            return Ok(BeforeAgentStartPatch::default());
        }
        if let Some(state) = &event.prompt_state {
            if state.is_explicitly_forced() {
                return Ok(BeforeAgentStartPatch::default());
            }
            let mut next = if session_addition.is_empty() {
                state.clone()
            } else {
                state.with_transient_suffix(session_addition)
            };
            if let Some(prefetch) = turn_prefetch {
                next = next.with_transient_turn_section("memory_prefetch", prefetch);
            }
            return Ok(BeforeAgentStartPatch {
                prompt_state: Some(next),
                prompt_contributions: contributions,
                ..BeforeAgentStartPatch::default()
            });
        }
        if let Some(prefetch) = turn_prefetch {
            if !session_addition.is_empty() {
                session_addition.push_str("\n\n");
            }
            session_addition.push_str(&prefetch);
        }
        Ok(BeforeAgentStartPatch {
            prompt_contributions: contributions,
            system_prompt: Some(format!("{}\n\n{session_addition}", event.system_prompt)),
            ..BeforeAgentStartPatch::default()
        })
    }

    async fn tool_call(
        &self,
        context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        if event.tool_call.name == "memory"
            && context.session.execution_origin()? == SessionExecutionOrigin::Subagent
        {
            return Ok(ToolCallPatch {
                block: Some(ToolCallBlock {
                    reason: "Subagents inherit memory as read-only context; durable memory changes must be performed by the parent session.".into(),
                    terminate: false,
                }),
                ..ToolCallPatch::default()
            });
        }
        Ok(ToolCallPatch::default())
    }

    async fn message_end(
        &self,
        context: AgentPluginContext,
        event: MessageEndEvent,
    ) -> Result<MessageEndPatch, PluginError> {
        if matches!(event.message, pi_core::Message::User(_))
            && context.session.execution_origin()? == SessionExecutionOrigin::User
        {
            let active = context
                .session
                .active_tools()?
                .iter()
                .any(|t| t == "memory");
            self.review
                .record_user_turn(context.session.id()?, self.config.nudge_interval, active);
        }
        Ok(MessageEndPatch::default())
    }

    async fn turn_end(
        &self,
        context: AgentPluginContext,
        event: TurnEndEvent,
    ) -> Result<pi_contract::BoundaryResult, PluginError> {
        if context.session.execution_origin()? != SessionExecutionOrigin::User {
            return Ok(pi_contract::BoundaryResult::default());
        }
        let final_reply =
            event.message.tool_calls().is_empty()
                && event.message.error_message.is_none()
                && !matches!(
                    event.message.stop_reason,
                    pi_core::StopReason::Aborted | pi_core::StopReason::Error
                )
                && event.message.content.iter().any(
                    |b| matches!(b, pi_core::ContentBlock::Text(t) if !t.text.trim().is_empty()),
                );
        self.review
            .record_assistant_turn(context.session.id()?, final_reply);
        Ok(pi_contract::BoundaryResult::default())
    }

    async fn agent_settled(
        &self,
        context: AgentPluginContext,
        event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        if context.session.execution_origin()? != SessionExecutionOrigin::User {
            return Ok(());
        }
        if !event.aborted && self.coordinator.has_external() {
            self.schedule_external_turn_sync(&context);
        }
        let session_id = context.session.id()?;
        if !self
            .review
            .take_due_review(&session_id, self.config.review_enabled)
        {
            return Ok(());
        }
        let memory = true;
        let Some((signal, completion)) = self.review.begin_review(session_id) else {
            return Ok(());
        };
        let (config, runs) = (self.config.clone(), Arc::clone(&self.runs));
        tokio::spawn(async move {
            let _completion = completion;
            match transport::run_review(
                &context.session,
                &context.models,
                &config,
                runs,
                &transport::review_prompt(memory),
                signal,
                Duration::from_secs(120),
            )
            .await
            {
                Ok(outcome) => {
                    for err in
                        transport::finish_review(&context.session, &context.ui, &config, &outcome)
                            .await
                    {
                        context.report_hook_error("background_review", err);
                    }
                }
                Err(err) => context.report_hook_error("background_review", err),
            }
        });
        Ok(())
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        _: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        if !self.config_warning_emitted.swap(true, Ordering::Relaxed)
            && let Some(warning) = self.config.consolidation_timeout_warning()
        {
            let _ = context.ui.notify(NoticeLevel::Warning, warning);
        }
        let cwd =
            env::require_cwd(context.env()).map_err(|e| PluginError::Failure(e.to_string()))?;
        let core_memory = Arc::clone(&self.core_memory);
        tokio::task::spawn_blocking(move || core_memory.start_session())
            .await
            .map_err(|e| PluginError::Failure(format!("memory start sync failed: {e}")))?
            .map_err(|e| PluginError::Failure(e.to_string()))?;
        if self.coordinator.has_external() {
            let init = ProviderInitContext {
                session_id: context.identity().id.clone(),
                cwd,
                agent_dir: self.core_memory.agent_dir().to_path_buf(),
                is_subagent: context.session.execution_origin()?
                    == SessionExecutionOrigin::Subagent,
            };
            if let Some(warning) = self.coordinator.on_session_start(&init).await {
                let _ = context.ui.notify(NoticeLevel::Warning, warning);
            }
        }
        let turns = context
            .session
            .snapshot()
            .map(|snap| {
                snapshot_messages(&snap)
                    .filter(|(role, _)| role == "user")
                    .count() as u64
            })
            .unwrap_or(0);
        self.review.hydrate_session(
            context.identity().id.clone(),
            turns,
            self.config.nudge_interval,
        );
        Ok(())
    }

    async fn session_before_compact(
        &self,
        context: &SessionPluginContext,
        event: &SessionBeforeCompactEvent,
    ) -> Result<Option<pi_session::SessionBeforeCompactResult>, PluginError> {
        self.stop_session_work(&context.identity().id).await;
        if self.coordinator.has_external()
            && let Ok(snap) = context.session.snapshot()
        {
            let recent: Vec<_> = snapshot_messages(&snap)
                .map(|(r, t)| format!("{r}: {t}"))
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .take(12)
                .rev()
                .collect();
            let payload = PreCompressPayload {
                session_id: context.identity().id.clone(),
                cwd: env::cwd(context.env()).unwrap_or_default(),
                message_count: snap.branch().len(),
                recent_messages: recent,
            };
            if let Some(warning) = self.coordinator.on_pre_compress(&payload).await {
                let _ = context.ui.notify(NoticeLevel::Warning, warning);
            }
        }
        if self.config.flush_on_compact
            && context.session.execution_origin()? == SessionExecutionOrigin::User
            && let Ok(snap) = context.session.snapshot()
        {
            let turns = self.review.user_turns(&context.identity().id);
            flush::flush_if_due(
                context,
                &snap,
                Arc::clone(&self.runs),
                &self.config,
                turns,
                Some(event.signal.clone()),
                Duration::from_secs(30),
            )
            .await;
        }
        Ok(None)
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        let id = &context.identity().id;
        self.stop_session_work(id).await;
        if self.coordinator.has_external() {
            let reason = match event.reason {
                SessionShutdownReason::Quit => "quit",
                SessionShutdownReason::Reload => "reload",
                SessionShutdownReason::New => "new",
                SessionShutdownReason::Resume => "resume",
                SessionShutdownReason::Fork => "fork",
            };
            let _ = self
                .coordinator
                .on_session_end(&SessionEndPayload {
                    session_id: id.clone(),
                    cwd: env::cwd(context.env()).unwrap_or_default(),
                    reason: reason.to_string(),
                })
                .await;
        }
        if self.config.flush_on_shutdown
            && event.reason != SessionShutdownReason::Reload
            && context.session.execution_origin()? == SessionExecutionOrigin::User
            && let Ok(snap) = context.session.snapshot()
        {
            let turns = self.review.user_turns(id);
            flush::flush_if_due(
                context,
                &snap,
                Arc::clone(&self.runs),
                &self.config,
                turns,
                None,
                Duration::from_secs(10),
            )
            .await;
        }
        self.review.remove_session(id);
        self.foreground_runs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|_, (sid, _)| sid.as_deref() != Some(id.as_str()));
        Ok(())
    }
}

impl HermesMemoryPlugin {
    async fn stop_session_work(&self, session_id: &str) {
        let ext = self
            .external_sync
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        let ext_fut = async {
            if let Some((abort, handle)) = ext {
                abort.abort();
                let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
            }
        };
        tokio::join!(self.review.cancel_review(session_id), ext_fut);
    }

    fn schedule_external_turn_sync(&self, context: &AgentPluginContext) {
        let (Ok(session_id), Ok(snap)) = (context.session.id(), context.session.snapshot()) else {
            return;
        };
        let (mut user, mut assistant) = (None, None);
        for (role, text) in snapshot_messages(&snap)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            if assistant.is_none() && role == "assistant" {
                assistant = Some(text);
            } else if assistant.is_some() && role == "user" {
                user = Some(text);
                break;
            }
        }
        let (Some(user_message), Some(assistant_message)) = (user, assistant) else {
            return;
        };
        let payload = TurnSyncPayload {
            session_id,
            user_message,
            assistant_message,
            cwd: env::cwd(context.env()).unwrap_or_default(),
        };
        let (coordinator, ctx) = (Arc::clone(&self.coordinator), context.clone());
        let (abort, sig) = AbortHandle::new();
        let task = tokio::spawn(async move {
            let warning = tokio::select! {
                outcome = coordinator.sync_turn(&payload) => outcome,
                () = sig.wait() => None,
            };
            if let Some(w) = warning {
                ctx.report_hook_error("external_memory_sync", w);
            }
        });
        if let Some((prev, _)) = self
            .external_sync
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .replace((abort, task))
        {
            prev.abort();
        }
    }
}

pub(crate) fn hook_error(
    plugin: &impl Plugin,
    hook: &'static str,
    error: impl std::fmt::Display,
) -> PluginError {
    PluginError::Hook {
        source_path: None,
        plugin_id: Plugin::id(plugin),
        hook,
        message: error.to_string(),
    }
}

fn latest_user_prompt(messages: &[pi_core::Message]) -> Option<String> {
    messages.iter().rev().find_map(|msg| match msg {
        pi_core::Message::User(u) => {
            let text = u
                .content
                .iter()
                .filter_map(|b| match b {
                    pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            let t = text.trim();
            (!t.is_empty()).then(|| t.to_string())
        }
        _ => None,
    })
}

fn snapshot_messages(
    snapshot: &pi_contract::SessionSnapshot,
) -> impl Iterator<Item = (String, String)> + '_ {
    snapshot.branch().iter().filter_map(|entry| {
        let msg = parse_json::<Value>(entry.raw())
            .ok()?
            .get("message")?
            .clone();
        let role = msg.get("role")?.as_str()?.to_string();
        let text = msg
            .get("content")
            .and_then(Value::as_str)
            .map(|s| s.trim().to_string())
            .or_else(|| {
                msg.get("content").and_then(Value::as_array).map(|blocks| {
                    blocks
                        .iter()
                        .filter(|b| b.get("type").and_then(Value::as_str) == Some("text"))
                        .filter_map(|b| b.get("text").and_then(Value::as_str))
                        .collect::<Vec<_>>()
                        .join("\n")
                        .trim()
                        .to_string()
                })
            })
            .unwrap_or_default();
        (!text.is_empty()).then_some((role, text))
    })
}

#[cfg(test)]
mod tests;
