//! Direct typed projection from [`SchemaClientMethod`] onto canonical [`RpcCommand`].

use std::sync::Arc;

use serde_json::Value;

use super::{JsonRpcError, JsonRpcErrorCode, MappedRpcCommand, SchemaClientMethod};
use crate::schema::RpcCommand;

fn opt_sid(sid: Option<String>) -> Option<Arc<str>> {
    sid.and_then(|s| (!s.is_empty()).then(|| Arc::from(s)))
}

impl SchemaClientMethod {
    /// Returns `true` when `method` is one of the session/turn/model/tree/permission
    /// operations projected directly onto [`RpcCommand`].
    pub fn is_rpc_command_method(method: &str) -> bool {
        matches!(
            method,
            "session/create"
                | "session/subscribe"
                | "session/unsubscribe"
                | "session/releaseLease"
                | "session/new"
                | "session/switch"
                | "session/open"
                | "session/getState"
                | "session/setName"
                | "session/getMessages"
                | "session/getEntries"
                | "session/getRuns"
                | "session/getStats"
                | "session/getInspect"
                | "session/getCommands"
                | "session/getLastAssistantText"
                | "session/exportHtml"
                | "session/compact"
                | "session/setAutoCompaction"
                | "session/setAutoRetry"
                | "session/abortRetry"
                | "session/resumeInterrupted"
                | "session/abandonInterrupted"
                | "turn/prompt"
                | "turn/steer"
                | "turn/followUp"
                | "turn/abort"
                | "turn/clearQueue"
                | "turn/setSteeringMode"
                | "turn/setFollowUpMode"
                | "turn/suspend"
                | "turn/continueSuspended"
                | "turn/continueStopped"
                | "turn/bash"
                | "turn/abortBash"
                | "model/list"
                | "model/set"
                | "model/cycle"
                | "model/listThinkingLevels"
                | "model/setThinkingLevel"
                | "model/cycleThinkingLevel"
                | "tree/get"
                | "tree/navigate"
                | "tree/fork"
                | "tree/clone"
                | "tree/getForkMessages"
                | "tree/setLabel"
                | "permission/getMode"
                | "permission/setMode"
                | "permission/getRules"
                | "permission/addRule"
                | "permission/removeRule"
        )
    }

    /// Parses `(method, params)` through [`SchemaClientMethod`] and projects it into [`RpcCommand`].
    pub fn parse_rpc_command(
        method: &str,
        params: &Value,
    ) -> Result<MappedRpcCommand, JsonRpcError> {
        if !Self::is_rpc_command_method(method) {
            return Ok(None);
        }
        let envelope = serde_json::json!({
            "method": method,
            "params": params,
        });
        let parsed: Self = serde_json::from_value(envelope).map_err(|err| {
            JsonRpcError::new(
                JsonRpcErrorCode::InvalidParams,
                format!("invalid params for `{method}`: {err}"),
            )
        })?;
        Ok(parsed.into_rpc_command())
    }

    /// Projects a typed [`SchemaClientMethod`] directly into `(session_id, RpcCommand)`.
    pub fn into_rpc_command(self) -> MappedRpcCommand {
        match self {
            Self::SessionCreate {
                cwd,
                workspace_preset,
                name,
                ..
            } => Some((
                None,
                RpcCommand::CreateSession {
                    cwd,
                    workspace_preset,
                    name,
                },
            )),
            Self::SessionSubscribe {
                session_id,
                from_seq_exclusive,
                ..
            } => Some((
                opt_sid(session_id),
                RpcCommand::SubscribeSession {
                    from_seq: from_seq_exclusive,
                },
            )),
            Self::SessionUnsubscribe { session_id } => {
                Some((opt_sid(session_id), RpcCommand::UnsubscribeSession {}))
            }
            Self::SessionReleaseLease { session_id } => {
                Some((opt_sid(session_id), RpcCommand::ReleaseSessionLease {}))
            }
            Self::SessionNew {
                session_id,
                parent_session,
            } => Some((
                opt_sid(session_id),
                RpcCommand::NewSession { parent_session },
            )),
            Self::SessionOpen {
                session_id,
                locator,
            } => Some((
                opt_sid(session_id),
                RpcCommand::SwitchSession {
                    session_path: locator,
                },
            )),
            Self::SessionSwitch {
                session_id,
                session_path,
            } => Some((
                opt_sid(session_id),
                RpcCommand::SwitchSession { session_path },
            )),
            Self::SessionGetState { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetState {}))
            }
            Self::SessionSetName { session_id, name } => {
                Some((opt_sid(session_id), RpcCommand::SetSessionName { name }))
            }
            Self::SessionGetMessages { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetMessages {}))
            }
            Self::SessionGetEntries { session_id, since } => {
                Some((opt_sid(session_id), RpcCommand::GetEntries { since }))
            }
            Self::SessionGetRuns { session_id, since } => {
                Some((opt_sid(session_id), RpcCommand::GetRuns { since }))
            }
            Self::SessionGetStats { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetSessionStats {}))
            }
            Self::SessionGetInspect { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetSessionInspect {}))
            }
            Self::SessionGetCommands { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetCommands {}))
            }
            Self::SessionGetLastAssistantText { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetLastAssistantText {}))
            }
            Self::SessionExportHtml {
                session_id,
                output_path,
            } => Some((opt_sid(session_id), RpcCommand::ExportHtml { output_path })),
            Self::SessionCompact {
                session_id,
                custom_instructions,
            } => Some((
                opt_sid(session_id),
                RpcCommand::Compact {
                    custom_instructions,
                },
            )),
            Self::SessionSetAutoCompaction {
                session_id,
                enabled,
            } => Some((
                opt_sid(session_id),
                RpcCommand::SetAutoCompaction { enabled },
            )),
            Self::SessionSetAutoRetry {
                session_id,
                enabled,
            } => Some((opt_sid(session_id), RpcCommand::SetAutoRetry { enabled })),
            Self::SessionAbortRetry { session_id } => {
                Some((opt_sid(session_id), RpcCommand::AbortRetry {}))
            }
            Self::SessionResumeInterrupted {
                session_id,
                restart_limit,
            } => Some((
                opt_sid(session_id),
                RpcCommand::ResumeInterrupted { restart_limit },
            )),
            Self::SessionAbandonInterrupted { session_id } => {
                Some((opt_sid(session_id), RpcCommand::AbandonInterrupted {}))
            }
            Self::TurnPrompt {
                session_id,
                message,
                images,
                streaming_behavior,
                model,
                thinking_level,
                permission_mode,
            } => Some((
                opt_sid(session_id),
                RpcCommand::Prompt {
                    message,
                    images,
                    streaming_behavior,
                    model,
                    thinking_level,
                    permission_mode,
                },
            )),
            Self::TurnSteer {
                session_id,
                message,
                images,
            } => Some((opt_sid(session_id), RpcCommand::Steer { message, images })),
            Self::TurnFollowUp {
                session_id,
                message,
                images,
            } => Some((
                opt_sid(session_id),
                RpcCommand::FollowUp { message, images },
            )),
            Self::TurnAbort { session_id } => Some((opt_sid(session_id), RpcCommand::Abort {})),
            Self::TurnClearQueue { session_id } => {
                Some((opt_sid(session_id), RpcCommand::ClearQueue {}))
            }
            Self::TurnSetSteeringMode { session_id, mode } => {
                Some((opt_sid(session_id), RpcCommand::SetSteeringMode { mode }))
            }
            Self::TurnSetFollowUpMode { session_id, mode } => {
                Some((opt_sid(session_id), RpcCommand::SetFollowUpMode { mode }))
            }
            Self::TurnSuspend { session_id, reason } => {
                Some((opt_sid(session_id), RpcCommand::Suspend { reason }))
            }
            Self::TurnContinueSuspended { session_id } => {
                Some((opt_sid(session_id), RpcCommand::ContinueSuspended {}))
            }
            Self::TurnContinueStopped { session_id } => {
                Some((opt_sid(session_id), RpcCommand::ContinueStopped {}))
            }
            Self::TurnBash {
                session_id,
                command,
                exclude_from_context,
            } => Some((
                opt_sid(session_id),
                RpcCommand::Bash {
                    id: None,
                    command,
                    exclude_from_context,
                },
            )),
            Self::TurnAbortBash { session_id } => {
                Some((opt_sid(session_id), RpcCommand::AbortBash {}))
            }
            Self::ModelList { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetAvailableModels {}))
            }
            Self::ModelSet {
                session_id,
                provider,
                model_id,
            } => Some((
                opt_sid(session_id),
                RpcCommand::SetModel { provider, model_id },
            )),
            Self::ModelCycle { session_id } => {
                Some((opt_sid(session_id), RpcCommand::CycleModel {}))
            }
            Self::ModelListThinkingLevels { session_id } => Some((
                opt_sid(session_id),
                RpcCommand::GetAvailableThinkingLevels {},
            )),
            Self::ModelSetThinkingLevel { session_id, level } => {
                Some((opt_sid(session_id), RpcCommand::SetThinkingLevel { level }))
            }
            Self::ModelCycleThinkingLevel { session_id } => {
                Some((opt_sid(session_id), RpcCommand::CycleThinkingLevel {}))
            }
            Self::TreeGet { session_id } => Some((opt_sid(session_id), RpcCommand::GetTree {})),
            Self::TreeNavigate {
                session_id,
                entry_id,
                summarize,
                custom_instructions,
                replace_instructions,
                label,
            } => Some((
                opt_sid(session_id),
                RpcCommand::NavigateTree {
                    entry_id,
                    summarize,
                    custom_instructions,
                    replace_instructions,
                    label,
                },
            )),
            Self::TreeFork {
                session_id,
                entry_id,
            } => Some((opt_sid(session_id), RpcCommand::Fork { entry_id })),
            Self::TreeClone { session_id } => {
                Some((opt_sid(session_id), RpcCommand::CloneSession {}))
            }
            Self::TreeGetForkMessages { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetForkMessages {}))
            }
            Self::TreeSetLabel {
                session_id,
                entry_id,
                label,
            } => Some((
                opt_sid(session_id),
                RpcCommand::SetLabel { entry_id, label },
            )),
            Self::PermissionGetMode { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetPermissionMode {}))
            }
            Self::PermissionSetMode { session_id, mode } => {
                Some((opt_sid(session_id), RpcCommand::SetPermissionMode { mode }))
            }
            Self::PermissionGetRules { session_id } => {
                Some((opt_sid(session_id), RpcCommand::GetPermissionRules {}))
            }
            Self::PermissionAddRule {
                session_id,
                bucket,
                rule,
                persist,
            } => Some((
                opt_sid(session_id),
                RpcCommand::AddPermissionRule {
                    bucket,
                    rule,
                    persist,
                },
            )),
            Self::PermissionRemoveRule {
                session_id,
                bucket,
                rule,
                persist,
            } => Some((
                opt_sid(session_id),
                RpcCommand::RemovePermissionRule {
                    bucket,
                    rule,
                    persist,
                },
            )),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn session_open_preserves_optional_session_id_in_projected_rpc_command() {
        let mapped = SchemaClientMethod::parse_rpc_command(
            "session/open",
            &json!({
                "sessionId": "mux-session-1",
                "locator": "/tmp/target-session.jsonl",
            }),
        )
        .expect("parse session/open")
        .expect("mapped RpcCommand");
        assert_eq!(mapped.0.as_deref(), Some("mux-session-1"));
        assert!(matches!(
            mapped.1,
            RpcCommand::SwitchSession { ref session_path }
                if session_path == "/tmp/target-session.jsonl"
        ));
    }
}
