//! Provider hook plugin adapter for JavaScript extensions.

use std::sync::Arc;

use pi_contract::PluginError;
use pi_core::PluginId;
use pi_provider_core::{
    AfterProviderResponseEvent, BeforeProviderHeadersEvent, BeforeProviderRequestEvent,
    ProviderPlugin, ProviderPluginContext,
};
use serde_json::value::RawValue;
use serde_json::{Value, json};

use super::plugin::JsAgentHook;
use crate::generation::{JsGenerationLease, JsInvokeError};
use crate::manifest::JsInvocationKind;
use crate::raw_from_value;

pub(crate) struct JsProviderPlugin {
    pub(crate) id: PluginId,
    pub(crate) hooks: Vec<JsAgentHook>,
    pub(crate) dynamic_hooks: bool,
    pub(crate) lease: Arc<JsGenerationLease>,
}

impl JsProviderPlugin {
    async fn hook_snapshot(&self, name: &'static str) -> Result<Vec<JsAgentHook>, PluginError> {
        if self.dynamic_hooks {
            if !self.lease.is_hook_active(name) {
                return Ok(Vec::new());
            }
            match self.lease.snapshot_hooks(name).await {
                Ok(Some(snapshot)) => {
                    return Ok(snapshot
                        .iter()
                        .map(|hook| JsAgentHook {
                            source_path: hook.source_path.clone(),
                            plugin_id: PluginId::new(hook.plugin_id.clone()),
                            name: name.to_string(),
                            callback_id: hook.callback_id.clone(),
                        })
                        .collect());
                }
                Ok(None) => {}
                Err(error) => {
                    return Err(PluginError::Failure(format!(
                        "cannot snapshot JavaScript {name} hooks: {error}"
                    )));
                }
            }
        }
        Ok(self
            .hooks
            .iter()
            .filter(|hook| hook.name == name)
            .cloned()
            .collect())
    }
}

#[pi_provider_core::provider_plugin]
impl ProviderPlugin for JsProviderPlugin {
    fn id(&self) -> PluginId {
        self.id.clone()
    }

    async fn before_provider_request(
        &self,
        context: ProviderPluginContext,
        event: BeforeProviderRequestEvent,
    ) -> Result<Option<Arc<RawValue>>, PluginError> {
        let original = event.payload;
        let mut payload = original.clone();
        let hooks = self.hook_snapshot("before_provider_request").await?;
        let projected_workspace =
            (!hooks.is_empty()).then(|| crate::projection::env_workspace_projection(context.env()));
        for hook in &hooks {
            let callback_context = context
                .for_adapter_plugin(hook.plugin_id.clone())
                .with_diagnostic_source(hook.source_path.clone());
            let result = match self
                .lease
                .invoke(
                    &hook.callback_id,
                    JsInvocationKind::ProviderHook,
                    json!({
                        "hook": "before_provider_request",
                        "context": provider_hook_context_with(
                            &callback_context,
                            projected_workspace
                                .as_ref()
                                .expect("non-empty provider request hooks"),
                        ),
                        "event": {
                            "type": "before_provider_request",
                            "payload": payload,
                        },
                    }),
                    callback_context.plugin_context_handle(),
                    Some(callback_context.signal()),
                )
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    let message = match error {
                        JsInvokeError::Aborted => "JavaScript hook was aborted".to_string(),
                        JsInvokeError::Callback(error) => error.message,
                    };
                    callback_context.report_hook_error("before_provider_request", message);
                    continue;
                }
            };
            if !result.is_null() {
                payload = raw_from_value(&result).map_err(PluginError::Failure)?;
            }
        }
        Ok((payload.get() != original.get()).then_some(payload))
    }

    async fn before_provider_headers(
        &self,
        context: ProviderPluginContext,
        event: BeforeProviderHeadersEvent,
    ) -> Result<Option<std::collections::BTreeMap<String, Option<String>>>, PluginError> {
        let original = event.headers;
        let mut headers = original.clone();
        let hooks = self.hook_snapshot("before_provider_headers").await?;
        let projected_workspace =
            (!hooks.is_empty()).then(|| crate::projection::env_workspace_projection(context.env()));
        for hook in &hooks {
            let callback_context = context
                .for_adapter_plugin(hook.plugin_id.clone())
                .with_diagnostic_source(hook.source_path.clone());
            let result = match self
                .lease
                .invoke(
                    &hook.callback_id,
                    JsInvocationKind::ProviderHook,
                    json!({
                        "hook": "before_provider_headers",
                        "context": provider_hook_context_with(
                            &callback_context,
                            projected_workspace
                                .as_ref()
                                .expect("non-empty provider header hooks"),
                        ),
                        "event": {
                            "type": "before_provider_headers",
                            "headers": headers,
                        },
                    }),
                    callback_context.plugin_context_handle(),
                    Some(callback_context.signal()),
                )
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    report_provider_invoke_error(
                        &callback_context,
                        "before_provider_headers",
                        error,
                    );
                    continue;
                }
            };
            match serde_json::from_value(result) {
                Ok(replacement) => headers = replacement,
                Err(error) => callback_context.report_hook_error(
                    "before_provider_headers",
                    format!("invalid JavaScript header result: {error}"),
                ),
            }
        }
        Ok((headers != original).then_some(headers))
    }

    async fn after_provider_response(
        &self,
        context: ProviderPluginContext,
        event: AfterProviderResponseEvent,
    ) -> Result<(), PluginError> {
        let hooks = self.hook_snapshot("after_provider_response").await?;
        let projected_workspace =
            (!hooks.is_empty()).then(|| crate::projection::env_workspace_projection(context.env()));
        for hook in &hooks {
            let callback_context = context
                .for_adapter_plugin(hook.plugin_id.clone())
                .with_diagnostic_source(hook.source_path.clone());
            if let Err(error) = self
                .lease
                .invoke(
                    &hook.callback_id,
                    JsInvocationKind::ProviderHook,
                    json!({
                        "hook": "after_provider_response",
                        "context": provider_hook_context_with(
                            &callback_context,
                            projected_workspace
                                .as_ref()
                                .expect("non-empty provider response hooks"),
                        ),
                        "event": {
                            "type": "after_provider_response",
                            "status": event.status,
                            "headers": event.headers,
                        },
                    }),
                    callback_context.plugin_context_handle(),
                    Some(callback_context.signal()),
                )
                .await
            {
                report_provider_invoke_error(&callback_context, "after_provider_response", error);
            }
        }
        Ok(())
    }
}

fn provider_hook_context_with(
    context: &ProviderPluginContext,
    projected: &crate::projection::ProjectedEnvWorkspace,
) -> Value {
    json!({
        "pluginId": context.plugin_id().as_str(),
        "generation": context.generation(),
        "providerId": context.provider_id().as_str(),
        "modelId": context.model_id().as_str(),
        "cwd": projected.cwd.as_ref(),
        "workspace": &projected.workspace,
    })
}

fn report_provider_invoke_error(
    context: &ProviderPluginContext,
    hook: &'static str,
    error: JsInvokeError,
) {
    let message = match error {
        JsInvokeError::Aborted => "JavaScript hook was aborted".to_string(),
        JsInvokeError::Callback(error) => error.message,
    };
    context.report_hook_error(hook, message);
}
