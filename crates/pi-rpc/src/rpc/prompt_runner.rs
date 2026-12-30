//! Prompt admission, continuation receipts, and interactive `bash` policy authorization.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pi_agent::permissions::{
    InteractivePermissionController, OwnerPermissionMode, PermissionRuleBucket,
};
use pi_core::{ImageContent, ModelSpec, ThinkingLevel};
use pi_session::{PromptDisposition, Session, SessionInput};
use serde_json::{Value, json};

use super::PromptReceipt;
use crate::output::RpcOutput;
use crate::schema::RpcStreamingBehavior;

pub(super) async fn apply_prompt_sticky_overrides(
    session: &Session,
    permissions: Option<&InteractivePermissionController>,
    event_output: Option<&RpcOutput>,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
    model: Option<String>,
    thinking_level: Option<ThinkingLevel>,
    permission_mode: Option<OwnerPermissionMode>,
) -> Result<(), String> {
    // 1. Validate all overrides up front so invalid requests never partially mutate state.
    if permission_mode.is_some() && permissions.is_none() {
        return Err("Permission engine is not enabled for this session".to_owned());
    }
    let resolved_model = if let Some(raw_model) = model
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        let available = session.catalog().available_models();
        let exact = available
            .iter()
            .find(|spec| format!("{}/{}", spec.provider, spec.id) == raw_model)
            .or_else(|| {
                let (prov, mid) = raw_model.split_once('/')?;
                available
                    .iter()
                    .find(|spec| spec.provider.as_str() == prov && spec.id.as_str() == mid)
            });
        let matched = if let Some(spec) = exact {
            Some(spec)
        } else {
            let id_matches: Vec<&ModelSpec> = available
                .iter()
                .filter(|spec| spec.id.as_str() == raw_model)
                .collect();
            if id_matches.len() == 1 {
                Some(id_matches[0])
            } else if id_matches.len() > 1 {
                return Err(format!(
                    "Ambiguous model `{raw_model}`; specify `provider/modelId`"
                ));
            } else {
                None
            }
        };
        let Some(spec) = matched else {
            return Err(format!("Model not found: {raw_model}"));
        };
        Some((spec.provider.clone(), spec.id.clone()))
    } else {
        None
    };

    // 2. Apply in dependency order (permissionMode -> model -> thinkingLevel) with
    // full rollback and deferred notification so runtime failures never leave partial
    // mutations or emit spurious `permissionModeChanged` events.
    let applied_permission = if let (Some(mode), Some(ctrl)) = (permission_mode, permissions) {
        let previous = ctrl.set_mode(mode);
        Some((ctrl, previous, mode))
    } else {
        None
    };

    let mut applied_previous_model = None;
    if let Some((provider, model_id)) = resolved_model {
        let current = session.snapshot().agent;
        if current.provider_id != provider || current.model_id != model_id {
            if let Err(error) = session
                .config()
                .set_model_with_hooks(provider, model_id)
                .await
            {
                if let Some((ctrl, previous, _)) = applied_permission {
                    ctrl.set_mode(previous);
                }
                return Err(error.to_string());
            }
            applied_previous_model = Some((current.provider_id, current.model_id));
        }
    }

    if let Some(level) = thinking_level
        && let Err(error) = session.config().set_thinking_level(level).await
    {
        if let Some((ctrl, previous, _)) = applied_permission {
            ctrl.set_mode(previous);
        }
        if let Some((prev_provider, prev_model_id)) = applied_previous_model {
            let _ = session
                .config()
                .set_model_with_hooks(prev_provider, prev_model_id)
                .await;
        }
        return Err(error.to_string());
    }

    if let Some((_, previous, mode)) = applied_permission
        && previous != mode
        && let Some(output) = event_output
    {
        if output.protocol_mode() == crate::v1_compat::RpcProtocolMode::JsonRpc {
            if let Some(b) = ui_bridge {
                let _ = b.drain_pending_events();
            }
            let (sid, epoch, seq) = ui_bridge.map_or_else(
                || (Arc::from(session.id()), 0, 0),
                |b| b.current_session_identity_and_next_seq(),
            );
            if let Ok(bytes) = crate::jsonrpc::encode_notification_ndjson(
                "session/permissionModeChanged",
                &json!({
                    "sessionId": sid,
                    "epoch": epoch,
                    "seq": seq,
                    "mode": mode.as_str(),
                    "previousMode": previous.as_str(),
                }),
            ) {
                let _ = output.enqueue_raw_nowait(bytes);
            }
        } else {
            let _ = output.enqueue(json!({
                "type": "permission_mode_changed",
                "mode": mode.as_str(),
                "previousMode": previous.as_str(),
            }));
        }
    }

    Ok(())
}

pub(super) async fn authorize_rpc_bash(
    session: &Session,
    command: &str,
    request_wire_id: Option<&str>,
    permissions: &InteractivePermissionController,
    ui_bridge: Option<&crate::ui::RpcUiBridge>,
) -> Result<(), String> {
    let mode = permissions.mode();
    let rules = permissions.rules();
    if mode == OwnerPermissionMode::Bypass && rules.deny.is_empty() {
        return Ok(());
    }

    let canonical_args = json!({ "command": command });
    let (decision, is_high_risk) = pi_agent::permissions::InteractivePolicyEvaluator::new()
        .with_environment(session.catalog().env())
        .evaluate(mode, &rules, "bash", &canonical_args);

    match decision {
        pi_agent::permissions::PolicyDecision::Allow => Ok(()),
        pi_agent::permissions::PolicyDecision::Deny { reason } => Err(reason),
        pi_agent::permissions::PolicyDecision::DeferForApproval { summary } => {
            if !is_high_risk && permissions.has_session_grant("bash") {
                return Ok(());
            }
            let Some(bridge) = ui_bridge else {
                return Err(format!(
                    "Approval required in non-interactive mode (fail-closed): {summary}"
                ));
            };
            let suggested_rule = pi_agent::permissions::suggest_allow_rule("bash", &canonical_args);
            let request = pi_agent::permissions::InteractiveApprovalRequest {
                request_id: uuid::Uuid::now_v7().to_string(),
                tool_call_id: request_wire_id
                    .map(ToOwned::to_owned)
                    .unwrap_or_else(|| format!("rpc-bash-{}", uuid::Uuid::now_v7())),
                tool_name: "bash".to_owned(),
                args: canonical_args,
                summary,
                risk: if is_high_risk {
                    pi_agent::permissions::InteractiveApprovalRisk::High
                } else {
                    pi_agent::permissions::InteractiveApprovalRisk::Medium
                },
                mode,
                suggested_rule: suggested_rule.clone(),
                is_subagent: false,
                source_session_id: Some(session.id().to_string()),
            };
            let (_abort_handle, signal) = pi_core::AbortHandle::new();
            let response =
                pi_agent::permissions::InteractiveApprovalPrompt::prompt(bridge, request, signal)
                    .await;
            match response {
                pi_agent::permissions::InteractiveApprovalDecision::AllowOnce => Ok(()),
                pi_agent::permissions::InteractiveApprovalDecision::AllowSession => {
                    if !is_high_risk {
                        permissions.grant_session_tool("bash");
                    }
                    Ok(())
                }
                pi_agent::permissions::InteractiveApprovalDecision::AllowAlways { rule } => {
                    let chosen_rule = rule
                        .as_deref()
                        .map(str::trim)
                        .filter(|r| !r.is_empty())
                        .map(ToOwned::to_owned)
                        .or(suggested_rule);
                    if let Some(rule_to_save) = chosen_rule {
                        let _ =
                            permissions.add_rule(PermissionRuleBucket::Allow, &rule_to_save, true);
                    }
                    Ok(())
                }
                pi_agent::permissions::InteractiveApprovalDecision::Reject { reason } => {
                    let msg = reason
                        .as_deref()
                        .map(str::trim)
                        .filter(|r| !r.is_empty())
                        .map(|r| format!("Tool `bash` rejected by user: {r}"))
                        .unwrap_or_else(|| "Tool `bash` rejected by user.".to_owned());
                    Err(msg)
                }
            }
        }
    }
}

pub(super) async fn start_prompt(
    session: Session,
    message: String,
    images: Vec<ImageContent>,
    streaming_behavior: Option<RpcStreamingBehavior>,
    receipt: Option<PromptReceipt>,
) -> Result<PromptDisposition, String> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let accepted = Arc::new(AtomicBool::new(false));
    let admitted = accepted.clone();
    let running = tokio::spawn(async move {
        session
            .prompt_with_streaming_behavior_and_receipt(
                session_input(message, images),
                streaming_behavior.map(Into::into),
                move |disposition| {
                    admitted.store(true, Ordering::Release);
                    if let Some(receipt) = receipt {
                        receipt(disposition);
                    }
                    let _ = sender.send(disposition);
                },
            )
            .await
    });
    // Admission belongs to this request. A disconnected client must not leave
    // an unacknowledged command or input hook running in a detached task.
    let mut pending = PendingPrompt {
        task: Some(running.abort_handle()),
        accepted,
    };
    match receiver.await {
        Ok(disposition) => {
            // Once admitted, the session owns settlement and cancellation.
            pending.task.take();
            Ok(disposition)
        }
        Err(_) => running
            .await
            .map_err(|error| error.to_string())?
            .map(|outcome| outcome.disposition())
            .map_err(session_error_message),
    }
}

pub(super) async fn start_continuation(
    session: Session,
    stopped_turn: bool,
    receipt: Option<PromptReceipt>,
) -> Result<bool, String> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    let accepted = Arc::new(AtomicBool::new(false));
    let admitted = accepted.clone();
    let running = tokio::spawn(async move {
        let on_admitted = move || {
            admitted.store(true, Ordering::Release);
            if let Some(receipt) = receipt {
                receipt(PromptDisposition::Started);
            }
            let _ = sender.send(true);
        };
        if stopped_turn {
            session.continue_stopped_on_admission(on_admitted).await
        } else {
            session.continue_suspended_on_admission(on_admitted).await
        }
    });
    let mut pending = PendingPrompt {
        task: Some(running.abort_handle()),
        accepted,
    };
    match receiver.await {
        Ok(started) => {
            pending.task.take();
            Ok(started)
        }
        Err(_) => match running
            .await
            .map_err(|error| error.to_string())?
            .map_err(session_error_message)?
        {
            pi_session::PromptOutcome::Agent(_) => Ok(true),
            _ => Ok(false),
        },
    }
}

struct PendingPrompt {
    task: Option<tokio::task::AbortHandle>,
    accepted: Arc<AtomicBool>,
}

impl Drop for PendingPrompt {
    fn drop(&mut self) {
        if !self.accepted.load(Ordering::Acquire)
            && let Some(task) = self.task.take()
        {
            task.abort();
        }
    }
}

pub(super) fn disposition_json(disposition: PromptDisposition) -> Value {
    json!({"disposition": match disposition {
        PromptDisposition::Started => "started",
        PromptDisposition::Handled => "handled",
        PromptDisposition::Queued => "queued",
    }})
}

pub(super) async fn queue_message(
    session: &Session,
    text: String,
    images: Vec<ImageContent>,
    behavior: RpcStreamingBehavior,
) -> Result<PromptDisposition, String> {
    let input = session_input(text, images);
    session
        .queue_user_input(input, behavior.into())
        .await
        .map(|outcome| outcome.disposition())
        .map_err(session_error_message)
}

pub(super) fn session_error_message(error: pi_session::SessionError) -> String {
    match error {
        pi_session::SessionError::Plugin(error) => error.diagnostic_message(),
        pi_session::SessionError::Runtime(message) => message,
        other => other.to_string(),
    }
}

fn session_input(text: String, images: Vec<ImageContent>) -> SessionInput {
    let input = SessionInput::new(text).with_source(pi_plugin::InputSource::Rpc);
    if images.is_empty() {
        input
    } else {
        input.with_images(images)
    }
}
