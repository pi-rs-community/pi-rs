use pi_contract::PresentationMode;

use pi_cli::test_support::Cli;
use pi_cli::test_support::{CliMode, finish_run};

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

    let json = CliMode::resolve(&cli(&["--print", "--json"]), Some("prompt".into()), true).unwrap();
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
