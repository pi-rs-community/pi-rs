//! Execution frontends (`tui`, `print`, `json`, `rpc`, `acp`) over `SessionManager` / `Session`.

pub(crate) mod acp;
pub mod input;
pub mod json;
pub(crate) mod mux;
pub mod print;
pub(crate) mod rpc;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_coding::{ProjectTrustEvaluation, ProjectTrustPromptRequest, ProjectTrustService};
use pi_core::{ContentBlock, Message};
use pi_plugin::PresentationMode;
use pi_session::{PluginContextBinding, Session, SessionInput, SessionObservation, SessionUpdate};
use tokio::sync::mpsc;

use crate::cli::{Cli, OutputMode};

pub(crate) use pi_tui_runtime::InitialSettingsSeed;

pub(crate) struct InteractiveRequestReceivers {
    pub(crate) project_trust: mpsc::UnboundedReceiver<ProjectTrustPromptRequest>,
    pub(crate) plugin_surface: pi_tui_runtime::extensions::SurfaceReceiver,
    pub(crate) tui_overlays: pi_tui_runtime::ratatui_host::TuiOverlayReceiver,
    pub(crate) tui_repaint: Arc<tokio::sync::Notify>,
    pub(crate) rpc_connection: Option<pi_rpc::ui::RpcConnection>,
    pub(crate) json_events: Option<json::JsonEventStream>,
    pub(crate) permissions: Option<Arc<pi_agent::permissions::InteractivePermissionController>>,
    pub(crate) initial_settings: Option<InitialSettingsSeed>,
}

pub(crate) struct CliShutdown<'a> {
    pub(crate) binding: Option<PluginContextBinding>,
    pub(crate) rpc_signals: Option<&'a rpc::RpcSignals>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum CliMode {
    Tui {
        initial_prompt: Option<SessionInput>,
        resume_run: bool,
    },
    Print {
        input: Option<SessionInput>,
        resume_run: bool,
    },
    Json {
        input: Option<SessionInput>,
        resume_run: bool,
    },
    Rpc,
    Acp,
}

impl CliMode {
    pub(crate) fn requested_presentation(cli: &Cli, stdin_is_terminal: bool) -> PresentationMode {
        if cli.acp
            || cli.jsonrpc
            || cli.mode.is_some_and(OutputMode::is_rpc)
            || cli.mode.is_some_and(OutputMode::is_mux)
        {
            PresentationMode::Rpc
        } else if cli.json || cli.mode == Some(OutputMode::Json) {
            PresentationMode::Json
        } else if cli.print || cli.mode == Some(OutputMode::Text) || !stdin_is_terminal {
            PresentationMode::Print
        } else {
            PresentationMode::Tui
        }
    }

    pub fn resolve(
        cli: &Cli,
        input: Option<SessionInput>,
        stdin_is_terminal: bool,
    ) -> Result<Self, String> {
        if cli.acp {
            return Ok(Self::Acp);
        }
        if cli.jsonrpc || cli.mode.is_some_and(OutputMode::is_rpc) {
            if cli.mode == Some(OutputMode::Jsonrpc) && cli.rpc_v1_compat {
                return Err("--mode jsonrpc cannot be combined with --rpc-v1-compat".to_string());
            }
            if cli.prompt.iter().any(|argument| argument.starts_with('@')) {
                return Err("@file arguments are not supported in RPC mode".to_string());
            }
            return Ok(Self::Rpc);
        }
        if Self::requested_presentation(cli, stdin_is_terminal) == PresentationMode::Json {
            if input.is_none() && !cli.resume_run {
                let error = if cli.json {
                    "--json requires a prompt or stdin"
                } else {
                    "JSON mode requires a prompt or stdin"
                };
                return Err(error.to_string());
            }
            return Ok(Self::Json {
                input,
                resume_run: cli.resume_run,
            });
        }
        if Self::requested_presentation(cli, stdin_is_terminal) == PresentationMode::Print {
            if input.is_none() && !cli.resume_run {
                let error = if cli.print || !stdin_is_terminal {
                    "--print requires a prompt or stdin"
                } else {
                    "text mode requires a prompt or stdin"
                };
                return Err(error.to_string());
            }
            return Ok(Self::Print {
                input,
                resume_run: cli.resume_run,
            });
        }
        Ok(Self::Tui {
            initial_prompt: input,
            resume_run: cli.resume_run,
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn is_interactive(&self) -> bool {
        matches!(self, Self::Tui { .. })
    }

    pub fn presentation_mode(&self) -> PresentationMode {
        match self {
            Self::Tui { .. } => PresentationMode::Tui,
            Self::Print { .. } => PresentationMode::Print,
            Self::Json { .. } => PresentationMode::Json,
            Self::Rpc | Self::Acp => PresentationMode::Rpc,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_mode_with_shutdown(
    mode: CliMode,
    session: Session,
    fullscreen: bool,
    project_trust: ProjectTrustService,
    interactive_requests: InteractiveRequestReceivers,
    agent_dir: PathBuf,
    shutdown: CliShutdown<'_>,
) -> Result<(), String> {
    let CliShutdown {
        binding: shutdown,
        rpc_signals,
    } = shutdown;
    if matches!(mode, CliMode::Rpc) {
        let connection = interactive_requests
            .rpc_connection
            .ok_or_else(|| "RPC connection unavailable".to_string())?;
        return rpc::run_rpc_with_shutdown(
            session,
            connection,
            shutdown,
            rpc_signals,
            interactive_requests.permissions,
        )
        .await;
    }
    if let Some(shutdown) = shutdown {
        let abort_session = session.clone();
        tokio::select! {
            result = run_mode(
                mode,
                session,
                fullscreen,
                project_trust,
                interactive_requests,
                agent_dir,
            ) => result,
            () = shutdown.wait_for_shutdown() => {
                abort_session.abort();
                Ok(())
            }
        }
    } else {
        run_mode(
            mode,
            session,
            fullscreen,
            project_trust,
            interactive_requests,
            agent_dir,
        )
        .await
    }
}

pub struct CodingToolPreviewProvider {
    source: PreviewRegistrySource,
}

enum PreviewRegistrySource {
    LiveSession(Session),
    #[cfg(any(test, feature = "test-support"))]
    Fixed(Arc<pi_plugin::FrozenRegistries>),
}

impl CodingToolPreviewProvider {
    pub(crate) fn for_session(session: Session) -> Self {
        Self {
            source: PreviewRegistrySource::LiveSession(session),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn from_registries(registries: Arc<pi_plugin::FrozenRegistries>) -> Self {
        Self {
            source: PreviewRegistrySource::Fixed(registries),
        }
    }

    fn lookup_tool(&self, tool_name: &str) -> Option<Arc<dyn pi_plugin::Tool>> {
        match &self.source {
            PreviewRegistrySource::LiveSession(session) => {
                session.catalog().registries().tool(tool_name)
            }
            #[cfg(any(test, feature = "test-support"))]
            PreviewRegistrySource::Fixed(registries) => registries.tool(tool_name),
        }
    }
}

impl pi_tui_runtime::ToolPreviewProvider for CodingToolPreviewProvider {
    fn supports_tool(&self, tool_name: &str) -> bool {
        self.lookup_tool(tool_name)
            .is_some_and(|tool| tool.supports_preview_diff())
    }

    fn compute_preview(
        &self,
        tool_name: &str,
        cwd: &std::path::Path,
        args: &serde_json::Value,
    ) -> Option<Result<String, String>> {
        let tool = self.lookup_tool(tool_name)?;
        if !tool.supports_preview_diff() {
            return None;
        }
        let raw_args = serde_json::value::to_raw_value(args).ok()?;
        match tool.preview_diff(cwd, &raw_args) {
            Ok(Some(diff)) => Some(Ok(diff)),
            Ok(None) => None,
            Err(
                pi_plugin::ToolError::Execution(msg) | pi_plugin::ToolError::InvalidArguments(msg),
            ) => Some(Err(msg)),
            Err(other) => Some(Err(other.to_string())),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_mode(
    mode: CliMode,
    session: Session,
    fullscreen: bool,
    project_trust: ProjectTrustService,
    interactive_requests: InteractiveRequestReceivers,
    agent_dir: PathBuf,
) -> Result<(), String> {
    match mode {
        CliMode::Json { input, resume_run } => {
            json::run_json(session, input, resume_run, interactive_requests.json_events).await
        }
        CliMode::Rpc => {
            let connection = interactive_requests
                .rpc_connection
                .ok_or_else(|| "RPC connection unavailable".to_string())?;
            rpc::run_rpc(session, connection, interactive_requests.permissions).await
        }
        CliMode::Acp => Err("ACP mode must start before creating a CLI session".to_string()),
        CliMode::Print { input, resume_run } => print::run_print(session, input, resume_run).await,
        CliMode::Tui {
            initial_prompt,
            resume_run,
        } => {
            let mut raw_trust_rx = interactive_requests.project_trust;
            let (trust_tx, trust_rx) =
                mpsc::unbounded_channel::<pi_tui_runtime::TrustPromptRequest>();
            tokio::spawn(async move {
                while let Some(req) = raw_trust_rx.recv().await {
                    let options = req
                        .options
                        .into_iter()
                        .map(|opt| pi_tui_runtime::TrustOption { label: opt.label })
                        .collect();
                    let (resp_tx, resp_rx) = tokio::sync::oneshot::channel::<Option<usize>>();
                    if trust_tx
                        .send(pi_tui_runtime::TrustPromptRequest {
                            cwd: req.cwd,
                            options,
                            response: resp_tx,
                        })
                        .is_err()
                    {
                        break;
                    }
                    let selected = resp_rx.await.ok().flatten();
                    let _ = req.response.send(selected);
                }
            });

            let channels = pi_tui_runtime::TuiRuntimeChannels {
                project_trust: trust_rx,
                plugin_surface: interactive_requests.plugin_surface,
                tui_overlays: interactive_requests.tui_overlays,
                tui_repaint: interactive_requests.tui_repaint,
                initial_settings: interactive_requests.initial_settings,
            };
            let hooks = pi_tui_runtime::TuiHostHooks {
                tool_preview_provider: Some(Arc::new(CodingToolPreviewProvider::for_session(
                    session.clone(),
                ))),
                auth_port: Some(Arc::new(CodingAuthPortAdapter)),
            };
            pi_tui_runtime::run(
                session,
                fullscreen,
                initial_prompt,
                resume_run,
                Arc::new(CodingTrustPortAdapter(project_trust)),
                channels,
                agent_dir,
                hooks,
            )
            .await
        }
    }
}

struct CodingTrustPortAdapter(ProjectTrustService);

impl pi_tui_runtime::TrustPort for CodingTrustPortAdapter {
    fn is_trusted(&self, cwd: &Path) -> bool {
        matches!(
            self.0.evaluate_resource_access(cwd),
            Ok(ProjectTrustEvaluation::Known(true))
        )
    }

    fn manual_options(&self, cwd: &Path) -> Result<Vec<pi_tui_runtime::TrustOption>, String> {
        self.0
            .manual_options(cwd)
            .map(|opts| {
                opts.into_iter()
                    .map(|opt| pi_tui_runtime::TrustOption { label: opt.label })
                    .collect()
            })
            .map_err(|error| error.to_string())
    }

    fn apply_option(&self, cwd: &Path, option_index: usize) -> Result<bool, String> {
        let options = self
            .0
            .manual_options(cwd)
            .map_err(|error| error.to_string())?;
        let Some(option) = options.get(option_index) else {
            return Err(format!("invalid trust option index {option_index}"));
        };
        let trusted = self
            .0
            .apply_option(cwd, option)
            .map_err(|error| error.to_string())?;
        self.0
            .remember(cwd, trusted)
            .map_err(|error| error.to_string())?;
        Ok(trusted)
    }
}

struct CodingAuthPrompterBridge<'a>(&'a dyn pi_tui_runtime::AuthPrompter);

#[async_trait::async_trait]
impl pi_coding::AuthPrompter for CodingAuthPrompterBridge<'_> {
    fn is_interactive(&self) -> bool {
        self.0.is_interactive()
    }

    async fn show_info(&self, message: &str) {
        self.0.show_info(message).await;
    }

    async fn show_auth_url(&self, url: &str, instructions: Option<&str>) {
        self.0.show_auth_url(url, instructions).await;
    }

    async fn show_device_code(&self, verification_uri: &str, user_code: &str) {
        self.0.show_device_code(verification_uri, user_code).await;
    }

    async fn prompt_select(&self, title: &str, options: &[&str]) -> Result<usize, String> {
        self.0.prompt_select(title, options).await
    }

    async fn prompt_input(
        &self,
        message: &str,
        placeholder: Option<&str>,
        secret: bool,
    ) -> Result<String, String> {
        self.0.prompt_input(message, placeholder, secret).await
    }
}

struct CodingAuthPortAdapter;

#[async_trait::async_trait]
impl pi_tui_runtime::AuthPort for CodingAuthPortAdapter {
    fn is_oauth_authenticated(&self, agent_dir: Option<&Path>, provider: &str) -> bool {
        pi_coding::is_oauth_authenticated(agent_dir, provider)
    }

    fn login_provider_catalog(
        &self,
        agent_dir: &Path,
    ) -> Result<Vec<pi_tui_runtime::AuthProviderInfo>, String> {
        Ok(pi_coding::login_provider_catalog(agent_dir)?
            .into_iter()
            .map(|info| pi_tui_runtime::AuthProviderInfo {
                id: info.id,
                supports_oauth: info.supports_oauth,
                stored_kind: info.stored_kind,
            })
            .collect())
    }

    fn logout_provider_catalog(
        &self,
        agent_dir: &Path,
    ) -> Result<Vec<pi_tui_runtime::AuthProviderInfo>, String> {
        Ok(pi_coding::logout_provider_catalog(agent_dir)?
            .into_iter()
            .map(|info| pi_tui_runtime::AuthProviderInfo {
                id: info.id,
                supports_oauth: info.supports_oauth,
                stored_kind: info.stored_kind,
            })
            .collect())
    }

    async fn run_login(
        &self,
        agent_dir: &Path,
        provider: &str,
        prompter: &dyn pi_tui_runtime::AuthPrompter,
    ) -> Result<String, String> {
        pi_coding::run_login_with_prompter(agent_dir, provider, &CodingAuthPrompterBridge(prompter))
            .await
    }

    fn run_logout(&self, agent_dir: &Path, provider: &str) -> Result<String, String> {
        pi_coding::run_logout(agent_dir, provider)
    }
}

pub(super) async fn poll_observation_now(
    observation: &mut SessionObservation,
) -> Option<Option<SessionUpdate>> {
    let mut next = std::pin::pin!(observation.recv());
    std::future::poll_fn(|cx| {
        std::task::Poll::Ready(match std::future::Future::poll(next.as_mut(), cx) {
            std::task::Poll::Ready(update) => Some(update),
            std::task::Poll::Pending => None,
        })
    })
    .await
}

pub fn finish_run(result: Result<(), String>, shutdown: Result<(), String>) -> Result<(), String> {
    match (result, shutdown) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(error), Err(shutdown_error)) => Err(format!(
            "{error}\nmulti-session shutdown also failed: {shutdown_error}"
        )),
    }
}

pub(crate) fn assistant_text(message: &Message) -> Option<String> {
    let Message::Assistant(message) = message else {
        return None;
    };
    Some(
        message
            .content
            .iter()
            .filter_map(|block| match block {
                ContentBlock::Text(text) => Some(text.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(""),
    )
}

pub(crate) fn shell_command(input: &str) -> Option<(String, bool)> {
    let excluded = input.starts_with("!!");
    let command = if excluded {
        input.strip_prefix("!!")?
    } else {
        input.strip_prefix('!')?
    }
    .trim();
    (!command.is_empty()).then(|| (command.to_string(), excluded))
}
