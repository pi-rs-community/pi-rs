use std::path::PathBuf;

use pi_contract::{
    CompactOptions, ForkOptions, ForkPosition, NavigateTreeOptions, NewSessionOptions, NoticeLevel,
    SendMessageOptions, SendUserMessageOptions,
};
pub use pi_contract::{
    MessageDelivery, PluginContextError, PluginContextHandle, PluginContextReplacement,
    PluginContextScope, PresentationMode,
};
use pi_core::{CustomMessageContent, CustomMessageInput, ModelId, ProviderId, ThinkingLevel};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use std::sync::Arc;

/// JavaScript-only wire query decoded at the NAPI boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ExtensionContextQuery {
    Mode,
    HasUi,
    UiSnapshot,
    Cwd,
    Workspace,
    IsProjectTrusted,
    Model,
    ScopedModels,
    Models,
    AvailableModels,
    ProviderDisplayName { provider: String },
    IsUsingOAuth { provider: String },
    ThinkingLevel,
    AvailableThinkingLevels,
    IsIdle,
    HasPendingMessages,
    PendingMessages,
    ContextUsage,
    SystemPrompt,
    SystemPromptOptions,
    RenderSystemPrompt { options: Value },
    SessionCwd,
    SessionDir,
    SessionId,
    SessionFile,
    SessionLeafId,
    SessionLeafEntry,
    SessionEntry { id: String },
    SessionLabel { id: String },
    SessionBranch { from_id: Option<String> },
    SessionContextEntries,
    SessionHeader,
    SessionEntries,
    SessionTree,
    SessionName,
    ActiveTools,
    AllTools,
    Commands,
}

/// JavaScript-only fire-and-forget operation decoded at the NAPI boundary.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ExtensionContextNotification {
    UiNotification {
        notification: pi_contract::UiNotification,
    },
    UiCommand {
        owner: String,
        command: pi_contract::UiCommand,
    },
    Abort,
    Compact {
        #[serde(default)]
        custom_instructions: Option<String>,
    },
    Shutdown,
    UiNotify {
        message: String,
        level: NoticeLevel,
    },
    SendMessage {
        message: CustomMessageInput,
        #[serde(default)]
        options: SendMessageOptions,
    },
    SendUserMessage {
        content: CustomMessageContent,
        #[serde(default)]
        options: SendUserMessageOptions,
    },
    AppendEntry {
        custom_type: String,
        #[serde(default)]
        data: Option<Value>,
    },
    SetSessionName {
        name: String,
    },
    SetLabel {
        entry_id: String,
        #[serde(default)]
        label: Option<String>,
    },
    SetActiveTools {
        tool_names: Vec<String>,
    },
    SetThinkingLevel {
        level: String,
    },
    RegisterProvider {
        name: String,
        config: Value,
    },
    UnregisterProvider {
        name: String,
    },
    RegisterMcpServer {
        extension_path: String,
        name: String,
        config: Value,
    },
    UnregisterMcpServer {
        extension_path: String,
        name: String,
    },
}

/// JavaScript-only awaited operation decoded at the NAPI boundary.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum ExtensionContextRequest {
    UiDialog {
        request: pi_contract::UiDialogRequest,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    UiConfirm {
        title: String,
        message: String,
    },
    UiExchange {
        frame: pi_contract::UiSurfaceFrame,
    },
    WaitForIdle,
    SendMessage {
        message: CustomMessageInput,
        #[serde(default)]
        options: SendMessageOptions,
    },
    SendUserMessage {
        content: CustomMessageContent,
        #[serde(default)]
        options: SendUserMessageOptions,
    },
    NewSession {
        #[serde(default)]
        parent_session: Option<String>,
    },
    Fork {
        entry_id: String,
        #[serde(default)]
        position: ForkPosition,
    },
    NavigateTree {
        target_id: String,
        #[serde(default)]
        summarize: bool,
        #[serde(default)]
        custom_instructions: Option<String>,
        #[serde(default)]
        replace_instructions: bool,
        #[serde(default)]
        label: Option<String>,
    },
    SwitchSession {
        session_path: PathBuf,
    },
    Reload,
    SetModel {
        provider: String,
        model_id: String,
    },
    GetApiKeyForProvider {
        provider: String,
    },
    RefreshModels {
        #[serde(default)]
        provider: Option<String>,
    },
}

pub fn execute_context_query(
    context: &PluginContextHandle,
    query: ExtensionContextQuery,
) -> Result<Value, PluginContextError> {
    let access = context.access_for_adapter()?;
    match query {
        ExtensionContextQuery::Mode => value(access.mode()?),
        ExtensionContextQuery::HasUi => value(access.has_ui()?),
        ExtensionContextQuery::UiSnapshot => value(access.ui_surface_snapshot()?),
        ExtensionContextQuery::Cwd => Ok(Value::String(crate::projection::env_cwd_string(
            context.env(),
        ))),
        ExtensionContextQuery::Workspace => {
            Ok(crate::projection::env_workspace_value(context.env()))
        }
        ExtensionContextQuery::IsProjectTrusted => Ok(Value::Bool(
            crate::projection::env_project_trusted(context.env()),
        )),
        ExtensionContextQuery::Model => value(access.model()?),
        ExtensionContextQuery::ScopedModels => value(access.scoped_models()?),
        ExtensionContextQuery::Models => value(access.models()?),
        ExtensionContextQuery::AvailableModels => value(access.available_models()?),
        ExtensionContextQuery::ProviderDisplayName { provider } => {
            value(access.provider_display_name(&ProviderId::new(provider))?)
        }
        ExtensionContextQuery::IsUsingOAuth { provider } => {
            value(access.is_using_oauth(&ProviderId::new(provider))?)
        }
        ExtensionContextQuery::ThinkingLevel => value(access.thinking_level()?),
        ExtensionContextQuery::AvailableThinkingLevels => {
            let levels = match access.model()? {
                Some(model) => model.supported_thinking_levels(),
                None => vec![
                    ThinkingLevel::Off,
                    ThinkingLevel::Minimal,
                    ThinkingLevel::Low,
                    ThinkingLevel::Medium,
                    ThinkingLevel::High,
                    ThinkingLevel::XHigh,
                ],
            };
            value(levels)
        }
        ExtensionContextQuery::IsIdle => value(access.is_idle()?),
        ExtensionContextQuery::HasPendingMessages => value(access.has_pending_messages()?),
        ExtensionContextQuery::PendingMessages => {
            let (steering, follow_up) = access.pending_messages()?;
            Ok(json!({
                "steering": steering,
                "followUp": follow_up,
            }))
        }
        ExtensionContextQuery::ContextUsage => value(access.context_usage()?),
        ExtensionContextQuery::SystemPrompt => value(access.system_prompt()?),
        ExtensionContextQuery::SystemPromptOptions => {
            raw_value(access.system_prompt_options(context.scope())?)
        }
        ExtensionContextQuery::RenderSystemPrompt { options } => {
            value(access.render_system_prompt(value_raw(&options)?)?)
        }
        ExtensionContextQuery::SessionCwd => Ok(Value::String(
            crate::projection::header_cwd_string(&access.session_header()?),
        )),
        ExtensionContextQuery::SessionDir => value(access.session_dir()?),
        ExtensionContextQuery::SessionId => value(access.session_id()?),
        ExtensionContextQuery::SessionFile => value(access.session_file()?),
        ExtensionContextQuery::SessionLeafId => value(access.session_leaf_id()?),
        ExtensionContextQuery::SessionLeafEntry => value(access.session_leaf_entry()?),
        ExtensionContextQuery::SessionEntry { id } => value(access.session_entry(&id)?),
        ExtensionContextQuery::SessionLabel { id } => value(access.session_label(&id)?),
        ExtensionContextQuery::SessionBranch { from_id } => {
            value(access.session_branch(from_id.as_deref())?)
        }
        ExtensionContextQuery::SessionContextEntries => value(access.session_context_entries()?),
        ExtensionContextQuery::SessionHeader => raw_value(access.session_header()?),
        ExtensionContextQuery::SessionEntries => value(access.session_entries()?),
        ExtensionContextQuery::SessionTree => value(access.session_tree()?),
        ExtensionContextQuery::SessionName => value(access.session_name()?),
        ExtensionContextQuery::ActiveTools => value(access.active_tools()?),
        ExtensionContextQuery::AllTools => Ok(Value::Array(
            access
                .all_tool_infos()?
                .into_iter()
                .map(|info| {
                    let mut object = serde_json::Map::from_iter([
                        ("name".to_string(), json!(info.spec.name)),
                        ("label".to_string(), json!(info.spec.label)),
                        ("description".to_string(), json!(info.spec.description)),
                        ("parameters".to_string(), json!(info.spec.parameters)),
                        ("promptSnippet".to_string(), json!(info.spec.prompt_snippet)),
                        (
                            "promptGuidelines".to_string(),
                            json!(info.spec.prompt_guidelines),
                        ),
                        (
                            "exposure".to_string(),
                            json!(match info.discovery.exposure {
                                pi_contract::ToolExposure::Direct => "direct",
                                pi_contract::ToolExposure::Deferred => "deferred",
                            }),
                        ),
                    ]);
                    if let Some(namespace) = info.discovery.namespace {
                        object.insert("namespace".to_string(), json!(namespace));
                    }
                    Value::Object(object)
                })
                .collect(),
        )),
        ExtensionContextQuery::Commands => Ok(Value::Array(
            access
                .commands()?
                .into_iter()
                .map(|command| {
                    json!({
                        "name": command.name,
                        "description": command.description,
                        "argumentHint": command.argument_hint,
                    })
                })
                .collect(),
        )),
    }
}

/// Executes a synchronous extension-context notification directly on the caller
/// thread without entering an async runtime.
///
/// Returns `Ok(None)` when the notification was handled synchronously, or
/// `Ok(Some(notification))` when the variant requires async execution via
/// [`execute_context_notification`].
pub fn try_execute_sync_context_notification(
    context: &PluginContextHandle,
    notification: ExtensionContextNotification,
) -> Result<Option<ExtensionContextNotification>, PluginContextError> {
    let access = context.access_for_adapter()?;
    match notification {
        ExtensionContextNotification::UiNotification { notification } => {
            access.ui_notification(notification)?;
            Ok(None)
        }
        ExtensionContextNotification::UiCommand { owner, command } => {
            access.ui_command(owner, command)?;
            Ok(None)
        }
        ExtensionContextNotification::Abort => {
            access.abort()?;
            Ok(None)
        }
        ExtensionContextNotification::Compact {
            custom_instructions,
        } => {
            access.compact(CompactOptions {
                custom_instructions,
            })?;
            Ok(None)
        }
        ExtensionContextNotification::Shutdown => {
            access.shutdown()?;
            Ok(None)
        }
        ExtensionContextNotification::UiNotify { message, level } => {
            access.ui_notify(level, message)?;
            Ok(None)
        }
        ExtensionContextNotification::RegisterProvider { name, config } => {
            access.register_provider(name, value_raw(&config)?)?;
            Ok(None)
        }
        ExtensionContextNotification::UnregisterProvider { name } => {
            access.unregister_provider(name)?;
            Ok(None)
        }
        ExtensionContextNotification::RegisterMcpServer {
            extension_path,
            name,
            config,
        } => {
            access.register_mcp_server(extension_path, name, value_raw(&config)?)?;
            Ok(None)
        }
        ExtensionContextNotification::UnregisterMcpServer {
            extension_path,
            name,
        } => {
            access.unregister_mcp_server(extension_path, name)?;
            Ok(None)
        }
        other => Ok(Some(other)),
    }
}

pub async fn execute_context_notification(
    context: &PluginContextHandle,
    notification: ExtensionContextNotification,
) -> Result<(), PluginContextError> {
    let Some(notification) = try_execute_sync_context_notification(context, notification)? else {
        return Ok(());
    };
    let access = context.access_for_adapter()?;
    match notification {
        ExtensionContextNotification::SendMessage { message, options } => {
            access.send_message(message, options, None).await
        }
        ExtensionContextNotification::SendUserMessage { content, options } => {
            access.send_user_message(content, options).await
        }
        ExtensionContextNotification::AppendEntry { custom_type, data } => {
            access
                .append_entry(custom_type, data.as_ref().map(value_raw).transpose()?)
                .await
        }
        ExtensionContextNotification::SetSessionName { name } => {
            access.set_session_name(name).await
        }
        ExtensionContextNotification::SetLabel { entry_id, label } => {
            access.set_label(entry_id, label).await
        }
        ExtensionContextNotification::SetActiveTools { tool_names } => {
            access.set_active_tools(tool_names).await
        }
        ExtensionContextNotification::SetThinkingLevel { level } => {
            access
                .set_thinking_level(
                    level
                        .parse::<ThinkingLevel>()
                        .map_err(PluginContextError::Invalid)?,
                )
                .await
        }
        ExtensionContextNotification::UiNotification { .. }
        | ExtensionContextNotification::UiCommand { .. }
        | ExtensionContextNotification::Abort
        | ExtensionContextNotification::Compact { .. }
        | ExtensionContextNotification::Shutdown
        | ExtensionContextNotification::UiNotify { .. }
        | ExtensionContextNotification::RegisterProvider { .. }
        | ExtensionContextNotification::UnregisterProvider { .. }
        | ExtensionContextNotification::RegisterMcpServer { .. }
        | ExtensionContextNotification::UnregisterMcpServer { .. } => {
            unreachable!("synchronous notifications are handled above")
        }
    }
}

pub struct ExtensionContextRequestOutput {
    pub value: Value,
    pub replacement: Option<PluginContextHandle>,
}

pub async fn execute_context_request(
    context: &PluginContextHandle,
    request: ExtensionContextRequest,
) -> Result<ExtensionContextRequestOutput, PluginContextError> {
    let access = context.access_for_adapter()?;
    match request {
        ExtensionContextRequest::UiDialog {
            request,
            timeout_ms,
        } => Ok(request_output(value(
            access.ui_dialog(request, timeout_ms).await?,
        )?)),
        ExtensionContextRequest::UiConfirm { title, message } => Ok(request_output(value(
            access.ui_confirm(title, message).await?.unwrap_or(false),
        )?)),
        ExtensionContextRequest::UiExchange { frame } => Ok(request_output(value(
            access.ui_surface_exchange(frame).await?,
        )?)),
        ExtensionContextRequest::WaitForIdle => {
            access.wait_for_idle(context.scope()).await?;
            Ok(request_output(Value::Null))
        }
        ExtensionContextRequest::SendMessage { message, options } => {
            access
                .send_message_and_wait(context.scope(), message, options)
                .await?;
            Ok(request_output(Value::Null))
        }
        ExtensionContextRequest::SendUserMessage { content, options } => {
            access
                .send_user_message_and_wait(context.scope(), content, options)
                .await?;
            Ok(request_output(Value::Null))
        }
        ExtensionContextRequest::NewSession { parent_session } => replacement_output(
            access
                .new_session(
                    context.scope(),
                    NewSessionOptions {
                        parent_session,
                        ..NewSessionOptions::default()
                    },
                )
                .await?,
        ),
        ExtensionContextRequest::Fork { entry_id, position } => replacement_output(
            access
                .fork(context.scope(), entry_id, ForkOptions { position })
                .await?,
        ),
        ExtensionContextRequest::NavigateTree {
            target_id,
            summarize,
            custom_instructions,
            replace_instructions,
            label,
        } => Ok(request_output(json!({
            "cancelled": access
                .navigate_tree(
                    context.scope(),
                    target_id,
                    NavigateTreeOptions {
                        summarize,
                        custom_instructions,
                        replace_instructions,
                        label,
                    },
                )
                .await?,
        }))),
        ExtensionContextRequest::SwitchSession { session_path } => {
            replacement_output(access.switch_session(context.scope(), session_path).await?)
        }
        ExtensionContextRequest::Reload => reload_output(access.reload(context.scope()).await?),
        ExtensionContextRequest::SetModel { provider, model_id } => Ok(request_output(value(
            access
                .set_model(
                    context.scope(),
                    ProviderId::new(provider),
                    ModelId::new(model_id),
                )
                .await?,
        )?)),
        ExtensionContextRequest::GetApiKeyForProvider { provider } => Ok(request_output(value(
            access
                .api_key_for_provider(ProviderId::new(provider))
                .await?,
        )?)),
        ExtensionContextRequest::RefreshModels { provider } => {
            let replacement = access
                .refresh_provider_models(context.scope(), provider.map(ProviderId::new))
                .await?;
            Ok(ExtensionContextRequestOutput {
                value: Value::Null,
                replacement,
            })
        }
    }
}

fn request_output(value: Value) -> ExtensionContextRequestOutput {
    ExtensionContextRequestOutput {
        value,
        replacement: None,
    }
}

fn replacement_output(
    replacement: PluginContextReplacement,
) -> Result<ExtensionContextRequestOutput, PluginContextError> {
    Ok(ExtensionContextRequestOutput {
        value: json!({ "cancelled": replacement.cancelled }),
        replacement: replacement.context,
    })
}

fn reload_output(
    replacement: PluginContextReplacement,
) -> Result<ExtensionContextRequestOutput, PluginContextError> {
    if replacement.cancelled {
        return Err(PluginContextError::Failed(
            "session reload unexpectedly reported cancellation".to_string(),
        ));
    }
    let context = replacement.context.ok_or_else(|| {
        PluginContextError::Failed("session reload did not return a product context".to_string())
    })?;
    Ok(ExtensionContextRequestOutput {
        value: Value::Null,
        replacement: Some(context),
    })
}

fn value<T: Serialize>(value: T) -> Result<Value, PluginContextError> {
    serde_json::to_value(value).map_err(|error| PluginContextError::Failed(error.to_string()))
}

fn value_raw(value: &Value) -> Result<Arc<RawValue>, PluginContextError> {
    let bytes =
        serde_json::to_vec(value).map_err(|error| PluginContextError::Failed(error.to_string()))?;
    pi_core::json::parse_raw_value(&bytes)
        .map_err(|error| PluginContextError::Failed(error.to_string()))
}

fn raw_value(value: Arc<RawValue>) -> Result<Value, PluginContextError> {
    crate::deserialize_json(value.get().as_bytes())
        .map_err(|error| PluginContextError::Failed(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;

    use pi_contract::{
        ModelsContextAccess, PluginContext, PluginContextEpoch, SessionContextAccess,
        UiContextAccess,
    };

    use super::*;

    struct ReplacementContext {
        old: Mutex<Option<PluginContextEpoch>>,
    }

    struct ReplacementTarget;

    impl ModelsContextAccess for ReplacementContext {}
    impl UiContextAccess for ReplacementContext {}

    #[async_trait]
    impl SessionContextAccess for ReplacementContext {
        async fn new_session(
            &self,
            scope: PluginContextScope,
            _options: NewSessionOptions,
        ) -> Result<PluginContextReplacement, PluginContextError> {
            self.old.lock().unwrap().take().unwrap().retire();
            let target: Arc<dyn PluginContext> = Arc::new(ReplacementTarget);
            Ok(PluginContextReplacement {
                cancelled: false,
                context: Some(PluginContextEpoch::new(target).handle(scope)),
            })
        }

        async fn reload(
            &self,
            scope: PluginContextScope,
        ) -> Result<PluginContextReplacement, PluginContextError> {
            self.old.lock().unwrap().take().unwrap().retire();
            let target: Arc<dyn PluginContext> = Arc::new(ReplacementTarget);
            Ok(PluginContextReplacement {
                cancelled: false,
                context: Some(PluginContextEpoch::new(target).handle(scope)),
            })
        }
    }

    impl ModelsContextAccess for ReplacementTarget {}

    #[async_trait]
    impl SessionContextAccess for ReplacementTarget {}

    impl UiContextAccess for ReplacementTarget {
        fn mode(&self) -> Result<PresentationMode, PluginContextError> {
            Ok(PresentationMode::Json)
        }
    }

    #[test]
    fn context_operations_keep_the_pi_javascript_tags() {
        assert_eq!(
            serde_json::to_value(ExtensionContextQuery::SessionEntry {
                id: "entry-1".to_string(),
            })
            .unwrap(),
            json!({ "type": "sessionEntry", "id": "entry-1" })
        );
        assert_eq!(
            serde_json::to_value(ExtensionContextRequest::SwitchSession {
                session_path: PathBuf::from("session.jsonl"),
            })
            .unwrap(),
            json!({ "type": "switchSession", "sessionPath": "session.jsonl" })
        );
        assert_eq!(
            serde_json::to_value(ExtensionContextNotification::UiNotify {
                message: "Extension notice".to_string(),
                level: NoticeLevel::Warning,
            })
            .unwrap(),
            json!({
                "type": "uiNotify",
                "message": "Extension notice",
                "level": "warning",
            })
        );
        assert_eq!(
            serde_json::to_value(ExtensionContextNotification::RegisterMcpServer {
                extension_path: "/extensions/example.ts".to_string(),
                name: "docs".to_string(),
                config: json!({"command":"fixture"}),
            })
            .unwrap(),
            json!({
                "type": "registerMcpServer",
                "extensionPath": "/extensions/example.ts",
                "name": "docs",
                "config": {"command":"fixture"},
            })
        );
    }

    struct DialogContext {
        requests: Mutex<Vec<(pi_contract::UiDialogRequest, Option<u64>)>>,
    }

    impl ModelsContextAccess for DialogContext {}
    impl SessionContextAccess for DialogContext {}

    #[async_trait]
    impl UiContextAccess for DialogContext {
        async fn ui_dialog(
            &self,
            request: pi_contract::UiDialogRequest,
            timeout_ms: Option<u64>,
        ) -> Result<Option<pi_contract::UiDialogResponse>, PluginContextError> {
            self.requests
                .lock()
                .unwrap()
                .push((request.clone(), timeout_ms));
            Ok(Some(match request {
                pi_contract::UiDialogRequest::Confirm { .. } => {
                    pi_contract::UiDialogResponse::Confirmed(true)
                }
                pi_contract::UiDialogRequest::Select { options, .. } => {
                    pi_contract::UiDialogResponse::Value(options[1].clone())
                }
                pi_contract::UiDialogRequest::Input { .. } => {
                    pi_contract::UiDialogResponse::Value(String::new())
                }
                pi_contract::UiDialogRequest::Editor { .. } => {
                    pi_contract::UiDialogResponse::Cancelled
                }
            }))
        }
    }

    #[tokio::test]
    async fn semantic_dialog_requests_keep_typed_results_across_the_javascript_boundary() {
        let access = Arc::new(DialogContext {
            requests: Mutex::default(),
        });
        let epoch = PluginContextEpoch::new(access.clone());
        let handle = epoch.handle(PluginContextScope::Base);
        for (request, expected) in [
            (
                json!({"method":"confirm","title":"Continue?","message":"x"}),
                json!({"type":"confirmed","value":true}),
            ),
            (
                json!({"method":"select","title":"Pick","options":["one","two"]}),
                json!({"type":"value","value":"two"}),
            ),
            (
                json!({"method":"input","title":"Name","placeholder":"optional"}),
                json!({"type":"value","value":""}),
            ),
            (
                json!({"method":"editor","title":"Notes","prefill":"line one\nline two"}),
                json!({"type":"cancelled"}),
            ),
        ] {
            let decoded: ExtensionContextRequest = serde_json::from_value(json!({
                "type":"uiDialog", "request":request, "timeoutMs":250
            }))
            .unwrap();
            let result = execute_context_request(&handle, decoded).await.unwrap();
            assert_eq!(result.value, expected);
            assert!(result.replacement.is_none());
        }
        assert_eq!(access.requests.lock().unwrap().len(), 4);
        assert!(
            access
                .requests
                .lock()
                .unwrap()
                .iter()
                .all(|(_, timeout)| *timeout == Some(250))
        );

        let unsupported = PluginContextEpoch::new(Arc::new(ReplacementTarget));
        let request = ExtensionContextRequest::UiDialog {
            request: pi_contract::UiDialogRequest::Input {
                title: "Name".into(),
                placeholder: None,
            },
            timeout_ms: None,
        };
        assert_eq!(
            execute_context_request(
                &unsupported.handle(PluginContextScope::Base),
                request.clone()
            )
            .await
            .unwrap()
            .value,
            Value::Null
        );
        epoch.retire();
        assert!(matches!(
            execute_context_request(&handle, request).await,
            Err(PluginContextError::Retired)
        ));
    }

    #[tokio::test]
    async fn replacement_requests_return_the_new_runtime_context_handle() {
        let access = Arc::new(ReplacementContext {
            old: Mutex::new(None),
        });
        let plugin_access: Arc<dyn PluginContext> = access.clone();
        let old = PluginContextEpoch::new(plugin_access);
        *access.old.lock().unwrap() = Some(old.clone());
        let handle = old.handle(PluginContextScope::Command);

        let output = execute_context_request(
            &handle,
            ExtensionContextRequest::NewSession {
                parent_session: None,
            },
        )
        .await
        .unwrap();

        assert_eq!(output.value, json!({ "cancelled": false }));
        assert!(matches!(
            execute_context_query(&handle, ExtensionContextQuery::Mode),
            Err(PluginContextError::Retired)
        ));
        assert_eq!(
            execute_context_query(&output.replacement.unwrap(), ExtensionContextQuery::Mode,)
                .unwrap(),
            json!("json")
        );
    }

    #[tokio::test]
    async fn reload_requests_return_the_new_runtime_context_handle() {
        let access = Arc::new(ReplacementContext {
            old: Mutex::new(None),
        });
        let plugin_access: Arc<dyn PluginContext> = access.clone();
        let old = PluginContextEpoch::new(plugin_access);
        *access.old.lock().unwrap() = Some(old.clone());
        let handle = old.handle(PluginContextScope::Command);

        let output = execute_context_request(&handle, ExtensionContextRequest::Reload)
            .await
            .unwrap();

        assert_eq!(output.value, Value::Null);
        assert!(matches!(
            execute_context_query(&handle, ExtensionContextQuery::Mode),
            Err(PluginContextError::Retired)
        ));
        assert_eq!(
            execute_context_query(
                &output
                    .replacement
                    .expect("reload must hand off the replacement context"),
                ExtensionContextQuery::Mode,
            )
            .unwrap(),
            json!("json")
        );
    }

    #[test]
    fn context_queries_project_tool_exposure_available_thinking_levels_and_pending_messages() {
        struct QueryFixture {
            model: Option<pi_core::ModelSpec>,
        }

        impl ModelsContextAccess for QueryFixture {
            fn model(&self) -> pi_contract::PluginContextResult<Option<pi_core::ModelSpec>> {
                Ok(self.model.clone())
            }
        }

        #[async_trait]
        impl SessionContextAccess for QueryFixture {
            fn all_tool_infos(
                &self,
            ) -> pi_contract::PluginContextResult<Vec<pi_contract::ToolInfo>> {
                Ok(vec![
                    pi_contract::ToolInfo {
                        spec: pi_core::ToolSpec {
                            name: "read".into(),
                            label: "read".into(),
                            description: "Read file".into(),
                            parameters: crate::raw_from_value(&json!({"type":"object"})).unwrap(),
                            output_schema: None,
                            constrained_sampling: None,
                            execution_mode: pi_core::ToolExecutionMode::Parallel,
                            prompt_snippet: None,
                            prompt_guidelines: Vec::new(),
                        },
                        discovery: pi_contract::ToolDiscovery {
                            origin: pi_contract::ToolOrigin::Local,
                            exposure: pi_contract::ToolExposure::Direct,
                            namespace: None,
                        },
                        replay: pi_contract::ToolReplay::Safe,
                    },
                    pi_contract::ToolInfo {
                        spec: pi_core::ToolSpec {
                            name: "mcp__docs__search".into(),
                            label: "mcp__docs__search".into(),
                            description: "Search docs".into(),
                            parameters: crate::raw_from_value(&json!({"type":"object"})).unwrap(),
                            output_schema: None,
                            constrained_sampling: None,
                            execution_mode: pi_core::ToolExecutionMode::Parallel,
                            prompt_snippet: None,
                            prompt_guidelines: Vec::new(),
                        },
                        discovery: pi_contract::ToolDiscovery {
                            origin: pi_contract::ToolOrigin::Mcp,
                            exposure: pi_contract::ToolExposure::Deferred,
                            namespace: Some(pi_contract::ToolNamespace {
                                name: "mcp__docs".into(),
                                aliases: Vec::new(),
                                description: Some("Docs server".into()),
                                instructions: None,
                            }),
                        },
                        replay: pi_contract::ToolReplay::Never,
                    },
                ])
            }

            fn pending_messages(
                &self,
            ) -> pi_contract::PluginContextResult<(Vec<String>, Vec<String>)> {
                Ok((
                    vec!["steer-1".into()],
                    vec!["follow-1".into(), "follow-2".into()],
                ))
            }
        }

        impl UiContextAccess for QueryFixture {}

        let mut reasoning_model = pi_core::ModelSpec::new(
            "anthropic",
            "claude-sonnet-4-5",
            "Claude Sonnet 4.5",
            "anthropic-messages",
        );
        reasoning_model.reasoning = true;
        reasoning_model
            .thinking_level_map
            .insert("xhigh".into(), Some("max".into()));

        let epoch = PluginContextEpoch::new(Arc::new(QueryFixture {
            model: Some(reasoning_model),
        }));
        let handle = epoch.handle(PluginContextScope::Command);

        let tools = execute_context_query(&handle, ExtensionContextQuery::AllTools).unwrap();
        assert_eq!(tools[0]["name"], "read");
        assert_eq!(tools[0]["exposure"], "direct");
        assert!(tools[0].get("namespace").is_none());
        assert_eq!(tools[1]["name"], "mcp__docs__search");
        assert_eq!(tools[1]["exposure"], "deferred");
        assert_eq!(tools[1]["namespace"]["name"], "mcp__docs");

        let levels =
            execute_context_query(&handle, ExtensionContextQuery::AvailableThinkingLevels).unwrap();
        assert_eq!(
            levels,
            json!(["off", "minimal", "low", "medium", "high", "xhigh"])
        );

        let pending =
            execute_context_query(&handle, ExtensionContextQuery::PendingMessages).unwrap();
        assert_eq!(
            pending,
            json!({
                "steering": ["steer-1"],
                "followUp": ["follow-1", "follow-2"],
            })
        );
    }

    #[tokio::test]
    async fn async_context_notifications_await_session_and_model_mutations() {
        #[derive(Default)]
        struct AsyncRecordingContext {
            events: Mutex<Vec<String>>,
        }

        #[async_trait]
        impl ModelsContextAccess for AsyncRecordingContext {
            async fn set_thinking_level(
                &self,
                level: ThinkingLevel,
            ) -> Result<(), PluginContextError> {
                tokio::task::yield_now().await;
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("thinking:{}", level.as_str()));
                Ok(())
            }
        }

        #[async_trait]
        impl SessionContextAccess for AsyncRecordingContext {
            async fn send_message(
                &self,
                message: CustomMessageInput,
                _options: SendMessageOptions,
                _stop: Option<pi_core::AbortSignal>,
            ) -> Result<(), PluginContextError> {
                tokio::task::yield_now().await;
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("send_message:{}", message.custom_type));
                Ok(())
            }

            async fn send_user_message(
                &self,
                _content: CustomMessageContent,
                _options: SendUserMessageOptions,
            ) -> Result<(), PluginContextError> {
                tokio::task::yield_now().await;
                self.events
                    .lock()
                    .unwrap()
                    .push("send_user_message".to_string());
                Ok(())
            }

            async fn append_entries(
                &self,
                entries: Vec<pi_contract::CustomEntryInput>,
            ) -> Result<Vec<String>, PluginContextError> {
                tokio::task::yield_now().await;
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("append:{}", entries[0].custom_type));
                Ok(vec!["entry-1".to_string()])
            }

            async fn set_session_name(&self, name: String) -> Result<(), PluginContextError> {
                tokio::task::yield_now().await;
                self.events.lock().unwrap().push(format!("name:{name}"));
                Ok(())
            }

            async fn set_label(
                &self,
                entry_id: String,
                label: Option<String>,
            ) -> Result<(), PluginContextError> {
                tokio::task::yield_now().await;
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("label:{entry_id}:{}", label.unwrap_or_default()));
                Ok(())
            }

            async fn set_active_tools(
                &self,
                tool_names: Vec<String>,
            ) -> Result<(), PluginContextError> {
                tokio::task::yield_now().await;
                self.events
                    .lock()
                    .unwrap()
                    .push(format!("tools:{}", tool_names.join(",")));
                Ok(())
            }
        }

        impl UiContextAccess for AsyncRecordingContext {}

        let access = Arc::new(AsyncRecordingContext::default());
        let epoch = PluginContextEpoch::new(access.clone());
        let handle = epoch.handle(PluginContextScope::Command);

        for notification in [
            ExtensionContextNotification::SendMessage {
                message: CustomMessageInput {
                    custom_type: "note".into(),
                    content: CustomMessageContent::Text("hi".into()),
                    display: true,
                    details: None,
                },
                options: SendMessageOptions::default(),
            },
            ExtensionContextNotification::SendUserMessage {
                content: CustomMessageContent::Text("user".into()),
                options: SendUserMessageOptions::default(),
            },
            ExtensionContextNotification::AppendEntry {
                custom_type: "custom.audit".into(),
                data: Some(json!({"ok": true})),
            },
            ExtensionContextNotification::SetSessionName {
                name: "renamed".into(),
            },
            ExtensionContextNotification::SetLabel {
                entry_id: "e1".into(),
                label: Some("checkpoint".into()),
            },
            ExtensionContextNotification::SetActiveTools {
                tool_names: vec!["read".into(), "edit".into()],
            },
            ExtensionContextNotification::SetThinkingLevel {
                level: "high".into(),
            },
        ] {
            execute_context_notification(&handle, notification)
                .await
                .unwrap();
        }

        assert_eq!(
            *access.events.lock().unwrap(),
            vec![
                "send_message:note",
                "send_user_message",
                "append:custom.audit",
                "name:renamed",
                "label:e1:checkpoint",
                "tools:read,edit",
                "thinking:high",
            ]
        );
    }
}
