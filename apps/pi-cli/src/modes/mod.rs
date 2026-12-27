//! Execution frontends (`tui`, `print`, `json`, `rpc`, `acp`) over `SessionManager` / `Session`.

pub(crate) mod acp;
#[cfg(feature = "daemon")]
pub(crate) mod attach;
pub(crate) mod input;
pub(crate) mod json;
pub(crate) mod print;
pub(crate) mod rpc;

use std::path::PathBuf;

use pi_coding::{ProjectTrustPromptRequest, ProjectTrustService};
use pi_contract::PresentationMode;
use pi_core::{ContentBlock, Message};
use pi_session::{PluginContextBinding, Session, SessionInput, SessionObservation, SessionUpdate};
use tokio::sync::mpsc;

use crate::cli::{Cli, OutputMode};
use crate::tui;

pub(crate) struct InitialSettingsSeed {
    pub(crate) cwd: PathBuf,
    pub(crate) workspace_preset: Option<String>,
    pub(crate) project_trusted: bool,
    pub(crate) snapshot: pi_settings::SettingsSnapshot,
}

pub(crate) struct InteractiveRequestReceivers {
    pub(crate) project_trust: mpsc::UnboundedReceiver<ProjectTrustPromptRequest>,
    pub(crate) plugin_surface: tui::extensions::SurfaceReceiver,
    pub(crate) tui_overlays: tui::ratatui_host::TuiOverlayReceiver,
    pub(crate) tui_repaint: std::sync::Arc<tokio::sync::Notify>,
    pub(crate) rpc_connection: Option<pi_rpc::ui::RpcConnection>,
    pub(crate) json_events: Option<json::JsonEventStream>,
    pub(crate) permissions:
        Option<std::sync::Arc<pi_agent::permissions::InteractivePermissionController>>,
    pub(crate) initial_settings: Option<InitialSettingsSeed>,
}

pub(crate) struct CliShutdown<'a> {
    pub(crate) binding: Option<PluginContextBinding>,
    pub(crate) rpc_signals: Option<&'a rpc::RpcSignals>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CliMode {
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
        if cli.acp || cli.mode == Some(OutputMode::Rpc) {
            PresentationMode::Rpc
        } else if cli.json || cli.mode == Some(OutputMode::Json) {
            PresentationMode::Json
        } else if cli.print || cli.mode == Some(OutputMode::Text) || !stdin_is_terminal {
            PresentationMode::Print
        } else {
            PresentationMode::Tui
        }
    }

    pub(crate) fn resolve(
        cli: &Cli,
        input: Option<SessionInput>,
        stdin_is_terminal: bool,
    ) -> Result<Self, String> {
        if cli.acp {
            return Ok(Self::Acp);
        }
        if cli.mode == Some(OutputMode::Rpc) {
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

    #[cfg(test)]
    fn is_interactive(&self) -> bool {
        matches!(self, Self::Tui { .. })
    }

    pub(crate) fn presentation_mode(&self) -> PresentationMode {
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

enum PreviewRegistrySource {
    LiveSession(Session),
    #[cfg(test)]
    Fixed(std::sync::Arc<pi_contract::FrozenRegistries>),
}

pub(crate) struct CodingToolPreviewProvider {
    source: PreviewRegistrySource,
}

impl CodingToolPreviewProvider {
    pub(crate) fn for_session(session: Session) -> Self {
        Self {
            source: PreviewRegistrySource::LiveSession(session),
        }
    }

    #[cfg(test)]
    pub(crate) fn from_registries(
        registries: std::sync::Arc<pi_contract::FrozenRegistries>,
    ) -> Self {
        Self {
            source: PreviewRegistrySource::Fixed(registries),
        }
    }

    fn lookup_tool(&self, tool_name: &str) -> Option<std::sync::Arc<dyn pi_contract::Tool>> {
        match &self.source {
            PreviewRegistrySource::LiveSession(session) => {
                session.catalog().registries().tool(tool_name)
            }
            #[cfg(test)]
            PreviewRegistrySource::Fixed(registries) => registries.tool(tool_name),
        }
    }
}

impl tui::ToolPreviewProvider for CodingToolPreviewProvider {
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
                pi_contract::ToolError::Execution(msg)
                | pi_contract::ToolError::InvalidArguments(msg),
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
            let hooks = tui::TuiHostHooks {
                tool_preview_provider: Some(std::sync::Arc::new(
                    CodingToolPreviewProvider::for_session(session.clone()),
                )),
            };
            tui::run(
                session,
                fullscreen,
                initial_prompt,
                resume_run,
                project_trust,
                interactive_requests,
                agent_dir,
                hooks,
            )
            .await
        }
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

pub(crate) fn finish_run(
    result: Result<(), String>,
    shutdown: Result<(), String>,
) -> Result<(), String> {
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

#[cfg(test)]
mod tests {
    use pi_contract::PresentationMode;

    use super::{CliMode, finish_run};
    use crate::cli::Cli;

    fn cli(arguments: &[&str]) -> Cli {
        Cli::try_parse_pi_from(
            arguments
                .iter()
                .map(|argument| (*argument).to_string())
                .collect(),
        )
        .unwrap()
    }

    #[test]
    fn resolves_each_frontend_through_one_mode_boundary() {
        let tui = CliMode::resolve(&cli(&[]), None, true).unwrap();
        assert_eq!(
            tui,
            CliMode::Tui {
                initial_prompt: None,
                resume_run: false,
            }
        );
        assert!(tui.is_interactive());
        assert_eq!(tui.presentation_mode(), PresentationMode::Tui);

        let print = CliMode::resolve(&cli(&[]), Some("piped".into()), false).unwrap();
        assert_eq!(
            print,
            CliMode::Print {
                input: Some("piped".into()),
                resume_run: false,
            }
        );
        assert!(!print.is_interactive());
        assert_eq!(print.presentation_mode(), PresentationMode::Print);

        let json =
            CliMode::resolve(&cli(&["--print", "--json"]), Some("prompt".into()), true).unwrap();
        assert_eq!(json.presentation_mode(), PresentationMode::Json);

        let rpc = CliMode::resolve(&cli(&["--mode", "rpc"]), None, true).unwrap();
        assert_eq!(rpc, CliMode::Rpc);
        assert!(!rpc.is_interactive());
        assert_eq!(rpc.presentation_mode(), PresentationMode::Rpc);

        let acp = CliMode::resolve(&cli(&["--acp"]), None, false).unwrap();
        assert_eq!(acp, CliMode::Acp);
        assert!(!acp.is_interactive());
        assert_eq!(acp.presentation_mode(), PresentationMode::Rpc);
    }

    #[test]
    fn noninteractive_frontends_require_input_before_application_startup() {
        assert_eq!(
            CliMode::resolve(&cli(&["--json"]), None, true),
            Err("--json requires a prompt or stdin".to_string())
        );
        assert_eq!(
            CliMode::resolve(&cli(&["--print"]), None, true),
            Err("--print requires a prompt or stdin".to_string())
        );
        assert_eq!(
            CliMode::resolve(&cli(&[]), None, false),
            Err("--print requires a prompt or stdin".to_string())
        );
        assert_eq!(
            CliMode::resolve(&cli(&["--mode", "json"]), None, true),
            Err("JSON mode requires a prompt or stdin".to_string())
        );
        assert_eq!(
            CliMode::resolve(&cli(&["--mode", "text"]), None, true),
            Err("text mode requires a prompt or stdin".to_string())
        );
    }

    #[test]
    fn frontend_error_stays_primary_when_shutdown_also_fails() {
        assert_eq!(
            finish_run(
                Err("frontend failed".to_string()),
                Err("shutdown failed".to_string())
            ),
            Err("frontend failed\nmulti-session shutdown also failed: shutdown failed".to_string())
        );
        assert_eq!(
            finish_run(Ok(()), Err("shutdown failed".to_string())),
            Err("shutdown failed".to_string())
        );
    }
}
