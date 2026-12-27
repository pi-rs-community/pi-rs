//! Async session command execution and prompt submission effects.

use std::time::Instant;

use pi_agent::AgentLoopStop;
use pi_core::{ContextBudget, ContextCategory, ModelId, ProviderId};
use pi_session::{
    ForkPosition, PromptOutcome, Session, SessionInput, SessionReplacement, ShellExecutionOptions,
    aggregate_document_usage, compute_cache_waste, format_cache_warming_status,
};

use super::registry::builtin_help_text;
use crate::modes::shell_command;
use crate::tui::state::App;

pub(in crate::tui) enum EffectMode {
    Submit,
    FollowUp,
}

pub(in crate::tui) struct EffectDone {
    pub(in crate::tui) epoch: u64,
    pub(in crate::tui) status: Result<String, String>,
    pub(in crate::tui) refresh_transcript: bool,
}

pub(in crate::tui) fn spawn_reload_effect(
    app: &mut App,
    session: &Session,
    sender: &tokio::sync::mpsc::UnboundedSender<EffectDone>,
) {
    spawn_effect(
        app,
        session.clone(),
        "/reload",
        EffectMode::Submit,
        sender.clone(),
    );
}

pub(in crate::tui) fn spawn_effect(
    app: &mut App,
    session: Session,
    input: impl Into<SessionInput>,
    mode: EffectMode,
    sender: tokio::sync::mpsc::UnboundedSender<EffectDone>,
) {
    let input = input.into();
    // Commands may only open UI or update settings. Their actual agent work, if
    // any, starts the indicator through runtime events instead of submission.
    let is_continue = input.images().is_empty() && input.text().trim() == "/continue";
    if !input.text().trim_start().starts_with('/') || !input.images().is_empty() {
        app.transcript.awaiting_assistant = true;
        app.transcript.working_started_at = Some(Instant::now());
        app.status = "Working...".to_string();
    } else if is_continue
        && (app.session.suspended.is_some()
            || session.can_continue_suspended()
            || app.session.pending_recovery.is_some()
            || session.has_pending_messages()
            || session.can_continue_stopped())
    {
        app.transcript.awaiting_assistant = true;
        app.transcript.working_started_at = Some(Instant::now());
        app.status = if app.session.suspended.is_some() || session.can_continue_suspended() {
            "Resuming paused run...".to_string()
        } else {
            "Resuming interrupted run...".to_string()
        };
    }
    let epoch = app.session.epoch;
    tokio::spawn(async move {
        let is_tree = input.images().is_empty() && input.text().starts_with("/tree ");
        let status = run_effect(&session, input, mode).await;
        let refresh_transcript = is_tree || (is_continue && status.is_err());
        let _ = sender.send(EffectDone {
            epoch,
            status,
            refresh_transcript,
        });
    });
}

pub(in crate::tui) async fn run_effect(
    session: &Session,
    input: impl Into<SessionInput>,
    mode: EffectMode,
) -> Result<String, String> {
    let submission = input.into();
    // Image-bearing startup input must go through the same session pipeline as
    // text and must never be interpreted as a local command.
    if !submission.images().is_empty() {
        return submit_session_input(session, submission, mode).await;
    }
    let input = submission.text();
    if input == "/clone" {
        let leaf = session
            .history()
            .leaf_id()
            .ok_or_else(|| "Nothing to clone yet".to_string())?;
        session
            .fork_session(leaf, ForkPosition::At)
            .await
            .map_err(|error| error.to_string())?;
        return Ok("Cloned to new session".to_string());
    }
    if let Some(entry_id) = input.strip_prefix("/fork ").map(str::trim) {
        session
            .fork_session(entry_id, ForkPosition::Before)
            .await
            .map_err(|error| error.to_string())?;
        return Ok("Forked to new session".to_string());
    }
    if let Some(entry_id) = input.strip_prefix("/tree ").map(str::trim) {
        session
            .navigation()
            .checkout(Some(entry_id))
            .await
            .map_err(|error| error.to_string())?;
        return Ok("Navigated to selected point".to_string());
    }
    if input == "/reload" {
        session.reload().await.map_err(|error| error.to_string())?;
        let plugin_issues = session
            .runtime_inventory()
            .diagnostics()
            .iter()
            .filter(|diag| {
                matches!(
                    diag.category.as_str(),
                    "Extension issues" | "Native plugin issues"
                )
            })
            .count();
        if plugin_issues > 0 {
            let noun = if plugin_issues == 1 {
                "issue"
            } else {
                "issues"
            };
            return Ok(format!(
                "Reloaded session generation ({plugin_issues} plugin/extension {noun})"
            ));
        }
        return Ok("Reloaded complete session generation".to_string());
    }
    if input == "/pause" || input.starts_with("/pause ") {
        let reason_arg = input.strip_prefix("/pause").map(str::trim).unwrap_or("");
        let summary = if reason_arg.is_empty() {
            "Paused by user"
        } else {
            reason_arg
        };
        return if session.suspend(pi_core::SuspendReason::user_paused(summary)) {
            Ok("Pausing after current step...".to_string())
        } else if session.is_suspending() {
            Ok("Pause already requested; waiting for safepoint...".to_string())
        } else if session.suspended_reason().is_some() {
            Ok("Session is already paused (/continue to resume)".to_string())
        } else {
            Ok("No active run to pause".to_string())
        };
    }
    if input == "/continue" {
        if session.can_continue_suspended() {
            let outcome = session
                .continue_suspended()
                .await
                .map_err(|error| error.to_string())?;
            return Ok(match outcome {
                PromptOutcome::Handled => "No paused run to continue".to_string(),
                other => prompt_outcome_status(other),
            });
        }
        if session.pending_recovery().is_some() {
            return match session
                .resume_interrupted(pi_session::ReplayOptions::default())
                .await
                .map_err(|error| error.to_string())?
            {
                pi_session::ResumeOutcome::Completed(Some(outcome)) => {
                    Ok(agent_stop_status(outcome.stop))
                }
                pi_session::ResumeOutcome::Completed(None) => Ok("Ready".to_string()),
                pi_session::ResumeOutcome::NothingToResume => {
                    Ok("No interrupted run to continue".to_string())
                }
                pi_session::ResumeOutcome::CircuitBroken { attempts, .. } => Err(format!(
                    "Interrupted operation exceeded restart limit ({attempts} attempts)"
                )),
            };
        }
        if session.has_pending_messages() {
            let outcome = session
                .run_next_queued()
                .await
                .map_err(|error| error.to_string())?;
            return Ok(prompt_outcome_status(outcome));
        }
        if session.can_continue_stopped() {
            let outcome = session
                .continue_stopped()
                .await
                .map_err(|error| error.to_string())?;
            return Ok(match outcome {
                PromptOutcome::Handled => "No interrupted run to continue".to_string(),
                other => prompt_outcome_status(other),
            });
        }
        return Ok("No interrupted run to continue".to_string());
    }
    if let Some(arguments) = input.strip_prefix("/compact")
        && (arguments.is_empty() || arguments.starts_with(char::is_whitespace))
    {
        let instructions = arguments.trim();
        session
            .compaction()
            .compact((!instructions.is_empty()).then(|| instructions.to_string()))
            .await
            .map_err(|error| error.to_string())?;
        return Ok("Compaction complete".to_string());
    }
    if let Some(arguments) = input.strip_prefix("/name")
        && (arguments.is_empty() || arguments.starts_with(char::is_whitespace))
    {
        let requested = arguments.trim();
        if requested.is_empty() {
            return session
                .history()
                .name()
                .map(|name| format!("Session name: {name}"))
                .ok_or_else(|| "usage: /name <name>".to_string());
        }
        session
            .config()
            .set_name(Some(requested.to_string()))
            .await
            .map_err(|error| error.to_string())?;
        return Ok(format!("Session name set: {requested}"));
    }
    if input == "/session" {
        let summary = session
            .history()
            .summary()
            .await
            .map_err(|error| error.to_string())?;
        let stats = session.history().stats();
        let document = session
            .history()
            .load()
            .map_err(|error| error.to_string())?;
        let usage = aggregate_document_usage(&document);
        let cache_waste = compute_cache_waste(&document, |provider, model| {
            session
                .catalog()
                .model(&ProviderId::new(provider), &ModelId::new(model))
                .map(|spec| spec.cost.cache_read)
        });
        let warming_mode = session.cache_warming_mode();
        let warming_status = session.cache_warming_status();
        let now_ms = chrono::Utc::now().timestamp_millis();
        let warming_line = format!(
            "\nCache warming: {} ({})",
            warming_mode.as_str(),
            format_cache_warming_status(&warming_status, now_ms),
        );
        let warming_economics = warming_status
            .decision
            .as_ref()
            .filter(|decision| decision.economics_available)
            .map(|decision| {
                format!(
                    "\n  Miss penalty: ${:.3} | Refresh cost: ${:.3}",
                    decision.miss_cost, decision.warm_cost
                )
            })
            .unwrap_or_default();
        let cache_waste_line = if cache_waste.missed_tokens > 0 {
            let miss_label = if cache_waste.miss_count == 1 {
                "1 miss".to_string()
            } else {
                format!("{} misses", cache_waste.miss_count)
            };
            if cache_waste.missed_cost >= 0.0001 {
                format!(
                    "\nCache re-billed: ${:.3} ({} tokens, {miss_label})",
                    cache_waste.missed_cost, cache_waste.missed_tokens
                )
            } else {
                format!(
                    "\nCache re-billed: {} tokens ({miss_label})",
                    cache_waste.missed_tokens
                )
            }
        } else {
            String::new()
        };
        let name = session
            .history()
            .name()
            .map(|name| format!("Name: {name}\n"))
            .unwrap_or_default();
        let context = context_budget_text(session.context_budget().as_ref());
        let file = summary
            .session_file
            .as_ref()
            .map(|path| path.display().to_string())
            .or_else(|| summary.storage_key.clone())
            .unwrap_or_else(|| "ephemeral (in-memory)".to_string());
        return Ok(format!(
            "Session Info\n\n{name}File: {}\nID: {}\nMessages: {}\nTokens: {} total ({} cached, {} uncached)\nCost: ${:.3}{cache_waste_line}{warming_line}{warming_economics}{context}",
            file,
            summary.id,
            stats.message_count,
            usage.total_tokens,
            usage.cache_read,
            usage.input.saturating_add(usage.cache_write),
            usage.cost.total,
        ));
    }
    if input == "/help" {
        return Ok(builtin_help_text(&session.catalog().command_specs()));
    }
    if let Some(arguments) = input.strip_prefix("/new")
        && (arguments.is_empty() || arguments.starts_with(char::is_whitespace))
    {
        use pi_coding::{CodingContextExt, CreateSessionOptionsWorkspaceExt};
        let requested = arguments.trim();
        let next = if requested.is_empty() {
            session
                .new_session(pi_contract::NewSessionOptions::default())
                .await
                .map_err(|error| error.to_string())?
        } else {
            let mut options = pi_coding::jsonl_session_options_with_sync_policy(
                requested,
                pi_coding::SyncPolicy::Boundary,
            )
            .map_err(|error| error.to_string())?;
            if let Some(workspace) = session.catalog().env().workspace() {
                options = options
                    .with_workspace(workspace.spec())
                    .map_err(|error| error.to_string())?;
            }
            session
                .replace_session(options)
                .await
                .map_err(|error| error.to_string())?
        };
        return match next {
            SessionReplacement::Replaced => {
                let location = session.location();
                let target = location
                    .file_path()
                    .map(|path| path.display().to_string())
                    .or_else(|| location.storage_key().map(str::to_owned))
                    .unwrap_or_else(|| session.id());
                Ok(format!("Created {target}"))
            }
            SessionReplacement::Cancelled => Ok("New session cancelled".to_string()),
        };
    }
    if input == "/resume" {
        return Err("no resumable sessions found; pass /resume <session.jsonl>".to_string());
    }
    if let Some(path) = input.strip_prefix("/resume ").map(str::trim) {
        if path.is_empty() {
            return Err("usage: /resume <session.jsonl>".to_string());
        }
        session
            .resume_session(path)
            .await
            .map_err(|error| error.to_string())?;
        return Ok(format!("Resumed {path}"));
    }
    if input == "/model" {
        let state = session.snapshot().agent;
        let models = session.catalog().available_models();
        if models.is_empty() {
            return Ok(format!(
                "Current model: {}/{} · no catalog models loaded",
                state.provider_id, state.model_id
            ));
        }
        let choices = models
            .into_iter()
            .map(|model| {
                let selected = model.provider == state.provider_id && model.id == state.model_id;
                format!(
                    "{}{}/{} ({})",
                    if selected { "› " } else { "  " },
                    model.provider,
                    model.id,
                    model.name
                )
            })
            .collect::<Vec<_>>()
            .join(" · ");
        return Ok(format!("Models: {choices}"));
    }
    if let Some(model) = input.strip_prefix("/model ").map(str::trim) {
        if model.is_empty() {
            return Err("usage: /model <provider/model|model-id>".to_string());
        }
        let current_provider = session.snapshot().agent.provider_id;
        let runtime = session.catalog();
        let registered = runtime.resolve_model_reference(&current_provider, model);
        if let Some(registered) = &registered
            && !runtime.provider_is_available(&registered.provider)
        {
            return Err(format!(
                "provider {} is not configured for this generation",
                registered.provider
            ));
        }
        let resolved = runtime.resolve_available_model_reference(&current_provider, model);
        let (provider, model_id) = if let Some(model) = resolved {
            (model.provider, model.id)
        } else if let Some((provider, model_id)) = model.split_once('/') {
            let provider = ProviderId::new(provider);
            if session.catalog().provider_is_available(&provider) {
                (provider, ModelId::new(model_id))
            } else {
                (current_provider, ModelId::new(model))
            }
        } else {
            (current_provider, ModelId::new(model))
        };
        session
            .config()
            .set_model(provider.clone(), model_id.clone())
            .await
            .map_err(|error| error.to_string())?;
        return Ok(format!("Model: {provider}/{model_id}"));
    }
    if let Some(level) = input.strip_prefix("/thinking ").map(str::trim) {
        let level = level.parse().map_err(|error: String| error)?;
        session
            .config()
            .set_thinking_level(level)
            .await
            .map_err(|error| error.to_string())?;
        return Ok(format!(
            "Thinking: {}",
            session.snapshot().agent.thinking_level.as_str()
        ));
    }
    if let Some((command, excluded)) = shell_command(input) {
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
        return Ok(match result.exit_code {
            Some(code) => format!("Shell exited {code}"),
            None if result.cancelled => "Shell cancelled".to_string(),
            None => "Shell ended".to_string(),
        });
    }
    submit_session_input(session, submission, mode).await
}

async fn submit_session_input(
    session: &Session,
    input: SessionInput,
    mode: EffectMode,
) -> Result<String, String> {
    let outcome = match mode {
        EffectMode::Submit => session.prompt(input).await,
        EffectMode::FollowUp => session.follow_up(input).await,
    }
    .map_err(|error| error.to_string())?;
    Ok(prompt_outcome_status(outcome))
}

fn agent_stop_status(stop: AgentLoopStop) -> String {
    match stop {
        AgentLoopStop::Completed => "Ready".to_string(),
        AgentLoopStop::Aborted => "Stopped".to_string(),
        AgentLoopStop::Suspended => "Suspended".to_string(),
        AgentLoopStop::ProviderError => "Provider error".to_string(),
        AgentLoopStop::MaxToolIterations => "Tool limit reached".to_string(),
        AgentLoopStop::TerminatedByTools => "Stopped by tool".to_string(),
    }
}

fn prompt_outcome_status(outcome: PromptOutcome) -> String {
    match outcome {
        PromptOutcome::Agent(outcome) => agent_stop_status(outcome.stop),
        PromptOutcome::Handled => "Ready".to_string(),
        PromptOutcome::Queued { kind, .. } => format!("Queued {kind:?}"),
        _ => "Ready".to_string(),
    }
}

fn context_budget_text(budget: Option<&ContextBudget>) -> String {
    let Some(budget) = budget else {
        return "\n\nContext breakdown: unavailable until the next model request".into();
    };
    let mut text = format!(
        "\n\nLast model request (estimated): {} tokens · {}",
        budget.request.estimated_tokens, budget.request.model
    );
    for usage in &budget.request.categories {
        let label = match usage.category {
            ContextCategory::Messages => "Messages",
            ContextCategory::McpTools => "MCP tools",
            ContextCategory::SystemTools => "System tools",
            ContextCategory::SystemPrompt => "System prompt",
            ContextCategory::Skills => "Skills",
            ContextCategory::MemoryFiles => "Memory files",
        };
        let percent = budget
            .context_window
            .map(|window| format!(" ({:.1}%)", usage.tokens as f64 / window as f64 * 100.0))
            .unwrap_or_default();
        text.push_str(&format!("\n{label}: {}{percent}", usage.tokens));
    }
    text.push_str(&format!(
        "\nAutocompact buffer (reserved): {}\nFree space: {}\nUndeclared MCP tools (schemas excluded): {}",
        budget.reserve_tokens,
        budget
            .free_tokens
            .map_or_else(|| "unknown".into(), |tokens| tokens.to_string()),
        budget.request.undeclared_mcp_tools.len()
    ));
    text
}
