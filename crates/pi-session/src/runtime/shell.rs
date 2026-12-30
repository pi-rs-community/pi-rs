use super::activity::ActivityPhase;
use super::context::ContextActivation;
use super::{Generation, ShellExecutionOptions};
use crate::{AgentMessage, SessionEntry, SessionError, next_unique_id, now_ms};
use async_trait::async_trait;
use pi_core::AbortHandle;
use pi_plugin::{UserBashEvent, UserBashOperations, UserBashOverride, UserBashRequest};
use pi_shell::{ShellChunk, ShellError, ShellRequest, ShellResult};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Optional execution adapter supplied by the product generation.
///
/// The session owns cancellation, operation ordering, events and persistence.
/// The adapter owns how a submitted command executes and its product defaults.
/// Opening or replaying a session never calls this adapter.
#[async_trait]
pub trait SessionShellExecutor: Send + Sync {
    /// Optional default working directory used when [`ShellExecutionOptions::cwd`] is omitted.
    fn default_cwd(&self) -> Option<&Path> {
        None
    }

    async fn execute(&self, request: ShellRequest) -> Result<ShellResult, ShellError>;
}

impl Generation {
    pub async fn execute_shell(
        &self,
        command: impl Into<String>,
        options: ShellExecutionOptions,
    ) -> Result<ShellResult, SessionError> {
        let _operation = self.activity.begin(ActivityPhase::Shell).await;
        self.ensure_open()?;
        if self.activity.accepts_live_messages() {
            return Err(SessionError::Busy);
        }
        let command = command.into();
        if command.trim().is_empty() {
            return Err(SessionError::invalid_payload(
                "shell command cannot be empty",
            ));
        }
        let request_id = options.id.clone();
        let id = options.id.unwrap_or_else(|| next_unique_id("bash"));
        let (abort, signal) = AbortHandle::new();
        self.activity.register_shell(id.clone(), abort)?;
        self.events
            .publish_bash_start(id.clone(), command.clone(), options.exclude_from_context);
        let events = Arc::clone(&self.events);
        let update_id = id.clone();
        let effective_cwd = options.cwd.clone().or_else(|| {
            self.config
                .shell_executor
                .as_deref()
                .and_then(|executor| executor.default_cwd().map(Path::to_path_buf))
        });
        let execution = async {
            let replacement = self
                .plugin_driver()
                .user_bash(
                    self.session_dispatch_context(),
                    &UserBashEvent {
                        command: command.clone(),
                        exclude_from_context: options.exclude_from_context,
                        cwd: effective_cwd.clone(),
                        signal: signal.clone(),
                    },
                )
                .await?;
            if let Some(UserBashOverride::Result(result)) = replacement {
                return Ok(ShellResult {
                    output: result.output,
                    exit_code: result.exit_code,
                    cancelled: result.cancelled,
                    timed_out: false,
                    shell_exit_after: None,
                    truncated: result.truncated,
                    truncation: None,
                    full_output_path: result.full_output_path,
                });
            }
            let request = ShellRequest {
                command: command.clone(),
                cwd: effective_cwd.unwrap_or_else(|| PathBuf::from(".")),
                timeout: options.timeout,
                shell_path: options.shell_path,
                abort_signal: signal,
                on_chunk: Some(Arc::new(move |chunk: ShellChunk| {
                    events.publish_bash_update(
                        update_id.clone(),
                        request_id.clone(),
                        chunk.stream,
                        chunk.text,
                    );
                })),
            };
            let temp_scope = self
                .scope_context()
                .and_then(|scope| scope.temp_artifact_scope());
            if let Some(UserBashOverride::Operations(operations)) = replacement {
                let adapter = PluginShellOperations(operations);
                let fut = pi_shell::execute_with_operations(request, &adapter);
                return match temp_scope {
                    Some(scope) => pi_shell::scope_temp_artifacts(scope, fut).await,
                    None => fut.await,
                }
                .map_err(|error| SessionError::Runtime(error.to_string()));
            }
            let executor = self.config.shell_executor.as_ref().ok_or_else(|| {
                SessionError::invalid_payload("shell execution is not configured for this session")
            })?;
            let fut = executor.execute(request);
            match temp_scope {
                Some(scope) => pi_shell::scope_temp_artifacts(scope, fut).await,
                None => fut.await,
            }
            .map_err(|error| SessionError::Runtime(error.to_string()))
        }
        .await;
        self.activity.clear_shell(&id);
        let result = match execution {
            Ok(result) => result,
            Err(error) => {
                self.events
                    .publish_bash_end(id, None, Some(error.to_string()));
                return Err(error);
            }
        };
        let message = AgentMessage::custom(
            crate::raw_json::document(&serde_json::json!({
                "role": "bashExecution",
                "command": command,
                "output": result.output.clone(),
                "exitCode": result.exit_code,
                "cancelled": result.cancelled,
                "truncated": result.truncated,
                "fullOutputPath": result.full_output_path,
                "timestamp": now_ms(),
                "excludeFromContext": options.exclude_from_context,
            }))
            .map_err(SessionError::invalid_payload)?,
        )?;
        let entry = SessionEntry::message(message);
        if let Err(error) = self
            .context_updates
            .append_from(
                entry,
                ContextActivation::Restore,
                crate::EntryAppendOrigin::Shell,
            )
            .await
        {
            self.events
                .publish_bash_end(id, Some(result), Some(error.to_string()));
            return Err(error);
        }
        self.events.publish_bash_end(id, Some(result.clone()), None);
        Ok(result)
    }

    pub fn abort_shell(&self) {
        self.activity.abort_shell();
    }
}

struct PluginShellOperations(Arc<dyn UserBashOperations>);

#[async_trait::async_trait]
impl pi_shell::ShellOperations for PluginShellOperations {
    async fn execute(
        &self,
        request: pi_shell::ShellOperationsRequest,
    ) -> Result<Option<i32>, pi_shell::ShellError> {
        self.0
            .execute(UserBashRequest {
                command: request.command,
                cwd: request.cwd,
                signal: request.signal,
                on_data: request.on_data,
            })
            .await
            .map_err(|error| pi_shell::ShellError::Process(error.to_string()))
    }
}
