//! Thin daemon CLI subcommand definitions (`args`) and `pi attach` launcher (`attach`)
//! over multiplexed JSON-RPC 2.0 [`pi_tui_runtime::RpcClientSessionPort`].

pub mod args;
pub mod attach;

pub use args::{
    DaemonCommand, DaemonDevicesCommand, DaemonDreamSubcommand, DaemonServiceCommand,
    DaemonSignalsCommand, DaemonWorktreeCommand,
};
pub use attach::{AttachOptions, daemon_socket_path, run_attach};
pub use pi_daemon_store::{
    DaemonDevicesAction, DaemonDreamAction, DaemonHostCommand, DaemonServiceAction,
    DaemonSignalsAction, DaemonWorktreeAction,
};
pub use pi_tui_runtime::{AttachExit, SessionTakeoverTarget};

/// Host-side execution port implemented by `pi-daemon-bin` (`pi-daemon::cli_host`).
#[async_trait::async_trait]
pub trait DaemonHostDispatcher: Send + Sync {
    async fn run_daemon(&self, command: &DaemonHostCommand) -> Result<i32, String>;
    async fn run_approve(
        &self,
        approval_id: &str,
        session_wide: bool,
        json: bool,
    ) -> Result<i32, String>;
    async fn run_reject(
        &self,
        approval_id: &str,
        reason: Option<&str>,
        silent: bool,
        json: bool,
    ) -> Result<i32, String>;
}

/// Dispatches a parsed [`DaemonCommand`] through `dispatcher`.
pub async fn dispatch_daemon_command(
    command: &DaemonCommand,
    dispatcher: &dyn DaemonHostDispatcher,
) -> Result<i32, String> {
    let host_cmd = DaemonHostCommand::from(command);
    dispatcher.run_daemon(&host_cmd).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Debug, Parser)]
    struct TestCli {
        #[command(subcommand)]
        command: DaemonCommand,
    }

    #[test]
    fn parses_daemon_subcommands_and_converts_to_host_actions() {
        let parsed = TestCli::try_parse_from(["daemon", "dream", "status", "--json"]).unwrap();
        let host = DaemonHostCommand::from(&parsed.command);
        assert_eq!(
            host,
            DaemonHostCommand::Dream {
                subcommand: Some(DaemonDreamAction::Status { json: true }),
                force: false,
                focus: None,
                dry_run: false,
                json: false,
            }
        );

        let parsed = TestCli::try_parse_from([
            "daemon",
            "signals",
            "test",
            "oncall",
            "--text",
            "SEV1 outage",
            "--sender-bot",
            "--guest-mention-bot",
            "--json",
        ])
        .unwrap();
        let host = DaemonHostCommand::from(&parsed.command);
        assert_eq!(
            host,
            DaemonHostCommand::Signals {
                command: DaemonSignalsAction::Test {
                    rule_id: "oncall".to_owned(),
                    text: "SEV1 outage".to_owned(),
                    title: None,
                    sender_bot: true,
                    sender_ids: Vec::new(),
                    guest_mention_bot: true,
                    json: true,
                }
            }
        );

        let parsed_logs = TestCli::try_parse_from(["daemon", "logs", "-n", "42", "-f"]).unwrap();
        assert_eq!(
            DaemonHostCommand::from(&parsed_logs.command),
            DaemonHostCommand::Logs {
                lines: 42,
                follow: true
            }
        );

        let parsed_doc =
            TestCli::try_parse_from(["daemon", "doctor", "--online", "--json"]).unwrap();
        assert_eq!(
            DaemonHostCommand::from(&parsed_doc.command),
            DaemonHostCommand::Doctor {
                online: true,
                json: true
            }
        );

        let parsed_svc = TestCli::try_parse_from([
            "daemon",
            "service",
            "install",
            "--permission-mode",
            "bypass",
            "--idle-ttl-ms",
            "60000",
            "--json",
        ])
        .unwrap();
        assert_eq!(
            DaemonHostCommand::from(&parsed_svc.command),
            DaemonHostCommand::Service {
                command: DaemonServiceAction::Install {
                    permission_mode: Some("bypass".to_owned()),
                    idle_ttl_ms: Some(60_000),
                    json: true
                }
            }
        );

        let parsed_pair =
            TestCli::try_parse_from(["daemon", "pair", "--device", "--role", "approver", "--json"])
                .unwrap();
        assert!(matches!(
            DaemonHostCommand::from(&parsed_pair.command),
            DaemonHostCommand::Pair {
                device: true,
                role,
                allow_admin_pair: false,
                json: true,
                ..
            } if role == "approver"
        ));

        let parsed_admin_pair =
            TestCli::try_parse_from(["daemon", "pair", "--device", "--allow-admin-pair", "--json"])
                .unwrap();
        assert!(matches!(
            DaemonHostCommand::from(&parsed_admin_pair.command),
            DaemonHostCommand::Pair {
                device: true,
                role,
                allow_admin_pair: true,
                json: true,
                ..
            } if role == "owner"
        ));

        let parsed_dev =
            TestCli::try_parse_from(["daemon", "devices", "revoke", "dev_123", "--json"]).unwrap();
        assert!(matches!(
            DaemonHostCommand::from(&parsed_dev.command),
            DaemonHostCommand::Devices {
                command: Some(DaemonDevicesAction::Revoke {
                    device_id,
                    json: true
                }),
                ..
            } if device_id == "dev_123"
        ));
    }
}
