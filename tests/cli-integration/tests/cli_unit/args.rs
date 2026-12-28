use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::PathBuf;

use clap::{CommandFactory, Parser};
use serde_json::json;

use pi_cli::test_support::{
    AuthCommand, Cli, CliCommand, OutputMode, PluginCommand, normalize_pi_arg,
    split_extension_flags,
};

#[test]
fn help_never_renders_the_api_key_value() {
    let help = Cli::command().render_long_help().to_string();
    if let Ok(secret) = std::env::var("OPENAI_API_KEY")
        && !secret.is_empty()
    {
        assert!(!help.contains(&secret));
    }
    assert!(help.contains("OPENAI_API_KEY"));
}

#[test]
fn no_session_is_a_builtin_rpc_option() {
    let cli = Cli::try_parse_from(["pi", "--mode", "rpc", "--no-session"])
        .expect("Pi model discovery uses an ephemeral RPC session");
    assert!(cli.no_session);
    assert_eq!(cli.mode, Some(OutputMode::Rpc));
    let cli = Cli::try_parse_from(["pi", "--no-session", "--session", "existing.jsonl"]).unwrap();
    assert!(cli.no_session);
    assert_eq!(
        cli.session.as_deref(),
        Some(std::path::Path::new("existing.jsonl"))
    );
    let cli = Cli::try_parse_from(["pi", "--no-session", "--session-id", "probe-id"]).unwrap();
    assert_eq!(cli.session_id.as_deref(), Some("probe-id"));
}

#[test]
fn fullscreen_is_default_and_can_be_disabled_explicitly() {
    assert!(Cli::try_parse_from(["pi"]).unwrap().fullscreen_enabled());
    assert!(
        Cli::try_parse_from(["pi", "--fullscreen"])
            .unwrap()
            .fullscreen_enabled()
    );
    assert!(
        !Cli::try_parse_from(["pi", "--no-fullscreen"])
            .unwrap()
            .fullscreen_enabled()
    );
}

#[test]
fn mcp_preserves_management_arguments_without_becoming_a_prompt() {
    let help = Cli::try_parse_from(["pi", "mcp", "--help"]).unwrap();
    assert!(matches!(help.command, Some(CliCommand::Mcp { arguments }) if arguments == ["--help"]));
    let add = Cli::try_parse_from([
        "pi", "mcp", "add", "files", "--env", "A=1", "--", "npx", "-y", "server",
    ])
    .unwrap();
    assert!(matches!(
        add.command,
        Some(CliCommand::Mcp { arguments })
            if arguments == ["add", "files", "--env", "A=1", "--", "npx", "-y", "server"]
    ));
    assert!(add.prompt.is_empty());
    let list = Cli::try_parse_from(["pi", "mcp", "list", "--json"]).unwrap();
    assert!(matches!(
        list.command,
        Some(CliCommand::Mcp { arguments }) if arguments == ["list", "--json"]
    ));
}

#[test]
fn curator_preserves_maintenance_flags_as_subcommand_arguments() {
    let scoped =
        Cli::try_parse_from(["pi", "curator", "run", "--scope", "project", "--dry-run"]).unwrap();
    assert!(
        matches!(scoped.command, Some(CliCommand::Curator { arguments }) if arguments == ["run", "--scope", "project", "--dry-run"])
    );
    let cli = Cli::try_parse_from(["pi", "curator", "run", "--dry-run", "--consolidate"]).unwrap();
    assert!(
        matches!(cli.command, Some(CliCommand::Curator { arguments })
        if arguments == ["run", "--dry-run", "--consolidate"])
    );
    let cli = Cli::try_parse_from(["pi", "curator", "rollback", "--id", "snapshot-123"]).unwrap();
    assert!(
        matches!(cli.command, Some(CliCommand::Curator { arguments })
        if arguments == ["rollback", "--id", "snapshot-123"])
    );
}

#[test]
fn acp_is_a_dedicated_stdio_mode() {
    assert!(Cli::try_parse_from(["pi", "--acp"]).unwrap().acp);
    assert!(Cli::try_parse_from(["pi", "--acp", "--print", "hello"]).is_err());
    assert!(Cli::try_parse_from(["pi", "--acp", "--mode", "rpc"]).is_err());
    assert!(Cli::try_parse_from(["pi", "--acp", "--session", "old.jsonl"]).is_err());
    assert!(Cli::try_parse_from(["pi", "--acp", "hello"]).is_err());
}

#[test]
fn acp_permission_flags_reach_the_server_and_require_acp_mode() {
    let plain = Cli::try_parse_from(["pi", "--acp"]).unwrap();
    assert_eq!(
        plain
            .acp_options(PathBuf::from("sessions"))
            .tool_permission_timeout,
        None
    );
    let enabled = Cli::try_parse_from([
        "pi",
        "--acp",
        "--acp-permissions",
        "--acp-permission-timeout",
        "42",
    ])
    .unwrap();
    assert_eq!(
        enabled
            .acp_options(PathBuf::from("sessions"))
            .tool_permission_timeout,
        Some(std::time::Duration::from_secs(42))
    );
    assert!(Cli::try_parse_from(["pi", "--acp-permissions"]).is_err());
    assert!(Cli::try_parse_from(["pi", "--acp", "--acp-permission-timeout", "42"]).is_err());
    assert!(
        Cli::try_parse_from([
            "pi",
            "--acp",
            "--acp-permissions",
            "--acp-permission-timeout",
            "0"
        ])
        .is_err()
    );
}

#[test]
fn botmux_session_identity_and_name_flags_match_pi() {
    let parsed = Cli::try_parse_from([
        "pi",
        "--session-id",
        "018f4f7c-example",
        "--name",
        "BotMux task",
    ])
    .unwrap();
    assert_eq!(parsed.session_id.as_deref(), Some("018f4f7c-example"));
    assert_eq!(parsed.name.as_deref(), Some("BotMux task"));
    assert_eq!(
        Cli::try_parse_from(["pi", "-n", "short"])
            .unwrap()
            .name
            .as_deref(),
        Some("short")
    );
    assert!(
        Cli::try_parse_from(["pi", "--session", "old.jsonl", "--session-id", "new-id"]).is_err()
    );
}

#[test]
fn explicit_trust_flags_are_mutually_exclusive() {
    assert!(Cli::try_parse_from(["pi", "--approve", "--no-approve"]).is_err());
    assert!(Cli::try_parse_from(["pi", "-a"]).unwrap().approve);
    assert!(
        Cli::try_parse_from(["pi", "--no-approve"])
            .unwrap()
            .no_approve
    );
    assert_eq!(normalize_pi_arg(OsString::from("-na")), "--no-approve");
}

#[test]
fn native_plugin_paths_preserve_cli_order() {
    let cli = Cli::try_parse_from([
        "pi",
        "--plugin",
        "first/pi-plugin.toml",
        "--plugin",
        "second/plugin.dylib",
    ])
    .unwrap();
    assert_eq!(
        cli.native_plugins,
        [
            PathBuf::from("first/pi-plugin.toml"),
            PathBuf::from("second/plugin.dylib")
        ]
    );
}

#[test]
fn native_author_commands_parse_without_becoming_prompts() {
    let new = Cli::try_parse_from([
        "pi", "plugin", "new", "hello", "--kind", "provider", "--sdk", "/sdk",
    ])
    .unwrap();
    assert!(matches!(
        new.command,
        Some(CliCommand::Plugin {
            command: PluginCommand::New {
                kind: pi_plugin_manager::authoring::PluginKind::Provider,
                ..
            }
        })
    ));
    assert!(new.prompt.is_empty());
    for args in [
        vec![
            "pi",
            "plugin",
            "package",
            "--locked",
            "--output",
            "dist-next",
        ],
        vec!["pi", "plugin", "verify", "dist", "--integrity-only"],
        vec![
            "pi", "plugin", "merge", "mac", "linux", "--output", "release",
        ],
        vec![
            "pi",
            "plugin",
            "publish",
            "github",
            "--repo",
            "owner/repo",
            "--tag",
            "v1.0.0",
            "--draft",
        ],
        vec![
            "pi",
            "plugin",
            "registry-entry",
            "dist",
            "--manifest-url",
            "https://example.com/release.json",
        ],
    ] {
        let cli = Cli::try_parse_from(args).unwrap();
        assert!(matches!(cli.command, Some(CliCommand::Plugin { .. })));
        assert!(cli.prompt.is_empty());
    }
    assert!(Cli::try_parse_from(["pi", "plugin", "new", "hello", "--kind", "unknown"]).is_err());
    assert!(
        Cli::try_parse_from([
            "pi",
            "plugin",
            "new",
            "hello",
            "--sdk",
            "/sdk",
            "--sdk-rev",
            "abc"
        ])
        .is_err()
    );
}

#[test]
fn javascript_extension_paths_and_discovery_flags_match_pi_cli_shape() {
    let cli = Cli::try_parse_from([
        "pi",
        "-e",
        "first.ts",
        "--extension",
        "npm:example-extension@1.0.0",
        "--no-extensions",
    ])
    .unwrap();

    assert_eq!(
        cli.extensions,
        [
            "first.ts".to_string(),
            "npm:example-extension@1.0.0".to_string()
        ]
    );
    assert!(cli.no_extensions);
    assert_eq!(normalize_pi_arg(OsString::from("-ne")), "--no-extensions");
}

#[test]
fn auth_check_accepts_sikemux_probe() {
    let result = Cli::try_parse_from(["pi", "auth", "check", "--json"]);
    assert!(result.is_ok(), "Sikemux auth probe must parse: {result:?}");
}

#[test]
fn auth_commands_parse_without_becoming_prompts() {
    let login = Cli::try_parse_from([
        "pi",
        "auth",
        "login",
        "anthropic",
        "--oauth-token",
        "--refresh-token",
        "refresh",
        "--expires",
        "123",
    ])
    .unwrap();
    assert!(matches!(
        login.command,
        Some(CliCommand::Auth {
            command: AuthCommand::Login {
                ref provider,
                oauth: false,
                oauth_token: true,
                ref refresh_token,
                expires: Some(123.0),
                ..
            }
        }) if provider.as_deref() == Some("anthropic") && refresh_token.as_deref() == Some("refresh")
    ));
    assert!(login.prompt.is_empty());

    let logout = Cli::try_parse_from(["pi", "auth", "logout", "xai"]).unwrap();
    assert!(matches!(
        logout.command,
        Some(CliCommand::Auth {
            command: AuthCommand::Logout { ref provider }
        }) if provider == "xai"
    ));
}

#[test]
fn native_plugin_package_commands_parse_without_becoming_prompts() {
    let cli = Cli::try_parse_from([
        "pi",
        "plugin",
        "install",
        "registry:frontend-check@^1",
        "--registry",
        "https://plugins.example/index.json",
        "--local",
        "--approve",
    ])
    .unwrap();
    assert!(matches!(
        cli.command,
        Some(CliCommand::Plugin {
            command: PluginCommand::Install {
                local: true,
                registry: Some(ref registry),
                ..
            }
        }) if registry == "https://plugins.example/index.json"
    ));
    assert!(cli.approve);
    assert!(cli.prompt.is_empty());
}

#[test]
fn javascript_package_commands_match_pi_cli_shape() {
    let install =
        Cli::try_parse_from(["pi", "install", "npm:example@^1", "--local", "--approve"]).unwrap();
    assert!(matches!(
        install.command,
        Some(CliCommand::Install {
            ref source,
            local: true
        }) if source == "npm:example@^1"
    ));
    assert!(install.prompt.is_empty());

    let remove = Cli::try_parse_from(["pi", "uninstall", "npm:example"]).unwrap();
    assert!(matches!(remove.command, Some(CliCommand::Remove { .. })));

    let update = Cli::try_parse_from([
        "pi",
        "update",
        "--extension",
        "git:github.com/example/pi-extension",
    ])
    .unwrap();
    assert!(matches!(
        update.command,
        Some(CliCommand::Update {
            extension: Some(ref source),
            ..
        }) if source == "git:github.com/example/pi-extension"
    ));

    let list = Cli::try_parse_from(["pi", "list", "--no-approve"]).unwrap();
    assert!(matches!(list.command, Some(CliCommand::List)));
}

#[test]
fn mcp_arguments_reach_the_management_parser_through_the_node_entrypoint() {
    for arguments in [
        vec![
            "mcp",
            "add",
            "docs",
            "--url",
            "https://example.invalid/mcp",
            "--exposure",
            "hidden",
        ],
        vec!["--cwd", ".", "mcp", "list", "--json"],
        vec![
            "mcp",
            "add",
            "docs",
            "--",
            "node",
            "server.js",
            "--port",
            "123",
        ],
    ] {
        let input = arguments.into_iter().map(String::from).collect::<Vec<_>>();
        let (arguments, flags) = split_extension_flags(input.clone());
        assert_eq!(arguments, input);
        assert!(flags.is_empty());
        assert!(matches!(
            Cli::try_parse_pi_from(arguments).unwrap().command,
            Some(CliCommand::Mcp { .. })
        ));
    }
}

#[test]
fn node_adapter_extracts_extension_flags_without_stealing_builtin_options_or_prompts() {
    let (arguments, values) = split_extension_flags(vec![
        "--fixture-enabled".to_string(),
        "--print".to_string(),
        "--fixture-mode=safe".to_string(),
        "hello".to_string(),
    ]);
    assert_eq!(arguments, vec!["--print", "hello"]);
    assert_eq!(values.get("fixture-mode"), Some(&json!("safe")));
    assert_eq!(values.get("fixture-enabled"), Some(&json!(true)));

    let (rpc, values) = split_extension_flags(vec![
        "--mode".to_string(),
        "rpc".to_string(),
        "--fixture-enabled".to_string(),
    ]);
    assert_eq!(rpc, vec!["--mode", "rpc"]);
    assert_eq!(values.get("fixture-enabled"), Some(&json!(true)));

    let (no_mcp, values) = split_extension_flags(vec![
        "--no-mcp".to_string(),
        "--fixture-enabled".to_string(),
    ]);
    assert_eq!(no_mcp, vec!["--no-mcp"]);
    assert_eq!(values.get("fixture-enabled"), Some(&json!(true)));

    let (arguments, values) = split_extension_flags(vec![
        "--fixture-mode".to_string(),
        "safe".to_string(),
        "--print".to_string(),
        "hello".to_string(),
    ]);
    assert_eq!(arguments, vec!["--print", "hello"]);
    assert_eq!(values.get("fixture-mode"), Some(&json!("safe")));

    let (prompt_named_like_subcommand, values) = split_extension_flags(vec![
        "--fixture-enabled".to_string(),
        "--print".to_string(),
        "list".to_string(),
    ]);
    assert_eq!(prompt_named_like_subcommand, vec!["--print", "list"]);
    assert_eq!(values.get("fixture-enabled"), Some(&json!(true)));

    let (package_command, values) = split_extension_flags(vec![
        "--cwd".to_string(),
        ".".to_string(),
        "install".to_string(),
        "source".to_string(),
        "--local".to_string(),
    ]);
    assert_eq!(
        package_command,
        vec!["--cwd", ".", "install", "source", "--local"]
    );
    assert!(values.is_empty());

    let (escaped, values) =
        split_extension_flags(vec!["--".to_string(), "--literal-prompt".to_string()]);
    assert_eq!(escaped, vec!["--", "--literal-prompt"]);
    assert!(values.is_empty());

    let (botmux, values) = split_extension_flags(vec![
        "--session-id".to_string(),
        "botmux-id".to_string(),
        "--name".to_string(),
        "BotMux task".to_string(),
        "prompt".to_string(),
    ]);
    assert_eq!(
        botmux,
        [
            "--session-id",
            "botmux-id",
            "--name",
            "BotMux task",
            "prompt"
        ]
    );
    assert!(values.is_empty());
}

#[test]
fn node_adapter_preserves_tools_allowlist_and_doctor_subcommand() {
    for tools_args in [
        vec!["--fixture-enabled", "--tools", "read,grep", "inspect"],
        vec!["--fixture-enabled", "--tools=read,grep", "inspect"],
        vec!["--fixture-enabled", "-t", "read,grep", "inspect"],
    ] {
        let input = tools_args.into_iter().map(String::from).collect();
        let (arguments, values) = split_extension_flags(input);
        assert_eq!(
            values,
            BTreeMap::from([("fixture-enabled".into(), json!(true))])
        );
        let parsed = Cli::try_parse_pi_from(arguments).unwrap();
        assert_eq!(
            parsed.tools,
            Some(vec!["read".to_string(), "grep".to_string()])
        );
        assert_eq!(parsed.prompt, ["inspect"]);
    }

    for doctor_args in [
        vec!["doctor", "--json"],
        vec!["--cwd", ".", "doctor", "--json"],
    ] {
        let input = doctor_args
            .into_iter()
            .map(String::from)
            .collect::<Vec<_>>();
        let (arguments, values) = split_extension_flags(input.clone());
        assert_eq!(arguments, input);
        assert!(values.is_empty());
        assert!(matches!(
            Cli::try_parse_pi_from(arguments).unwrap().command,
            Some(CliCommand::Doctor { json: true })
        ));
    }
}

#[test]
fn node_adapter_preserves_no_session_before_native_session_resolution() {
    let input = [
        "--mode",
        "rpc",
        "--no-session",
        "--session",
        "existing.jsonl",
        "--fixture-enabled",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    let (arguments, values) = split_extension_flags(input);
    assert_eq!(
        values,
        BTreeMap::from([("fixture-enabled".into(), json!(true))])
    );
    let cli = Cli::try_parse_pi_from(arguments).unwrap();
    assert!(cli.no_session);
    assert_eq!(
        cli.session.as_deref(),
        Some(std::path::Path::new("existing.jsonl"))
    );
}

#[test]
fn node_adapter_preserves_explicit_skill_paths_for_native_parsing() {
    let input = [
        "--mode",
        "rpc",
        "--skill",
        "install",
        "--skill=library with spaces/SKILL.md",
        "--fixture-enabled",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    let (arguments, values) = split_extension_flags(input);
    assert_eq!(
        values,
        BTreeMap::from([("fixture-enabled".into(), json!(true))])
    );
    let cli = Cli::try_parse_pi_from(arguments).unwrap();
    assert_eq!(cli.skills, ["install", "library with spaces/SKILL.md"]);
    assert!(cli.prompt.is_empty());
    assert!(Cli::try_parse_pi_from(vec!["--skill".into()]).is_err());
}

#[test]
fn node_adapter_preserves_acp_permission_options_for_native_parsing() {
    for timeout in [
        vec!["--acp-permission-timeout", "17"],
        vec!["--acp-permission-timeout=17"],
    ] {
        let arguments = ["--acp", "--acp-permissions"]
            .into_iter()
            .chain(timeout)
            .chain([
                "--session-dir",
                "investigation-sessions",
                "--fixture-enabled",
                "--no-extensions",
                "--no-approve",
            ])
            .map(str::to_string)
            .collect();
        let (arguments, values) = split_extension_flags(arguments);
        assert_eq!(
            values,
            BTreeMap::from([("fixture-enabled".into(), json!(true))])
        );
        let cli = Cli::try_parse_pi_from(arguments).unwrap();
        assert!(cli.acp);
        assert!(cli.acp_permissions);
        assert_eq!(cli.acp_permission_timeout, 17);
        assert_eq!(cli.session_dir.as_deref(), Some("investigation-sessions"));
        assert!(cli.no_extensions);
        assert!(cli.no_approve);
    }
}

#[test]
fn prompt_template_flags_and_np_alias_parse_and_survive_extension_flag_splitting() {
    let input = [
        "--mode",
        "rpc",
        "-np",
        "--prompt-template",
        "install",
        "--prompt-template=templates with spaces/review.md",
        "--fixture-enabled",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    let (arguments, values) = split_extension_flags(input);
    assert_eq!(
        values,
        BTreeMap::from([("fixture-enabled".into(), json!(true))])
    );
    let cli = Cli::try_parse_pi_from(arguments).unwrap();
    assert!(cli.no_prompt_templates);
    assert_eq!(
        cli.prompt_templates,
        ["install", "templates with spaces/review.md"]
    );
    assert!(cli.prompt.is_empty());

    let long_flag = Cli::try_parse_pi_from(vec!["--no-prompt-templates".into()]).unwrap();
    assert!(long_flag.no_prompt_templates);
    assert!(Cli::try_parse_pi_from(vec!["--prompt-template".into()]).is_err());
}

#[test]
fn skill_flags_and_ns_alias_parse_and_survive_extension_flag_splitting() {
    let input = [
        "--mode",
        "rpc",
        "-ns",
        "--skill",
        "install",
        "--skill=library with spaces/SKILL.md",
        "--fixture-enabled",
    ]
    .into_iter()
    .map(str::to_string)
    .collect();
    let (arguments, values) = split_extension_flags(input);
    assert_eq!(
        values,
        BTreeMap::from([("fixture-enabled".into(), json!(true))])
    );
    let cli = Cli::try_parse_pi_from(arguments).unwrap();
    assert!(cli.no_skills);
    assert_eq!(cli.skills, ["install", "library with spaces/SKILL.md"]);
    assert!(cli.prompt.is_empty());

    let long_flag = Cli::try_parse_pi_from(vec!["--no-skills".into()]).unwrap();
    assert!(long_flag.no_skills);
}

#[test]
fn test_cli_parses_daemon_dream_and_memory_subcommands() {
    use pi_cli::test_support::MemoryCommand;
    use pi_daemon_cli::{DaemonCommand, DaemonDreamSubcommand};

    let parse = |args: &[&str]| {
        let (kept, ext) = split_extension_flags(args.iter().map(|s| (*s).to_owned()).collect());
        assert!(
            ext.is_empty(),
            "unexpected extension flags for {args:?}: {ext:?}"
        );
        Cli::try_parse_pi_from(kept).expect("parse cli")
    };

    {
        assert!(matches!(
            parse(&["daemon", "dream", "--force", "--focus", "rust build", "--dry-run", "--json"])
                .command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Dream {
                    subcommand: None,
                    force: true,
                    focus: Some(ref f),
                    dry_run: true,
                    json: true,
                }
            }) if f == "rust build"
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "status", "--json"]).command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Dream {
                    subcommand: Some(DaemonDreamSubcommand::Status { json: true }),
                    ..
                }
            })
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "apply", "run-1"]).command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Dream {
                    subcommand: Some(DaemonDreamSubcommand::Apply { ref run_id, json: false }),
                    ..
                }
            }) if run_id == "run-1"
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "discard", "run-1"]).command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Dream {
                    subcommand: Some(DaemonDreamSubcommand::Discard { ref run_id, json: false }),
                    ..
                }
            }) if run_id == "run-1"
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "history"]).command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Dream {
                    subcommand: Some(DaemonDreamSubcommand::History { json: false }),
                    ..
                }
            })
        ));
        assert!(matches!(
            parse(&["daemon", "dream", "rollback", "3"]).command,
            Some(CliCommand::Daemon {
                command: DaemonCommand::Dream {
                    subcommand: Some(DaemonDreamSubcommand::Rollback {
                        target_revision: Some(3),
                        json: false
                    }),
                    ..
                }
            })
        ));
    }

    assert!(matches!(
        parse(&["memory", "status", "--json"]).command,
        Some(CliCommand::Memory {
            command: MemoryCommand::Status { json: true }
        })
    ));
    assert!(matches!(
        parse(&["memory", "dream", "--force", "--focus", "pulse", "--dry-run", "--json"])
            .command,
        Some(CliCommand::Memory {
            command: MemoryCommand::Dream {
                force: true,
                focus: Some(ref f),
                dry_run: true,
                json: true,
            }
        }) if f == "pulse"
    ));
    assert!(matches!(
        parse(&["memory", "apply", "run-2", "--json"]).command,
        Some(CliCommand::Memory {
            command: MemoryCommand::Apply { ref run_id, json: true }
        }) if run_id == "run-2"
    ));
    assert!(matches!(
        parse(&["memory", "discard", "run-2"]).command,
        Some(CliCommand::Memory {
            command: MemoryCommand::Discard { ref run_id, json: false }
        }) if run_id == "run-2"
    ));
    assert!(matches!(
        parse(&["memory", "history", "--json"]).command,
        Some(CliCommand::Memory {
            command: MemoryCommand::History { json: true }
        })
    ));
    assert!(matches!(
        parse(&["memory", "rollback", "2", "--json"]).command,
        Some(CliCommand::Memory {
            command: MemoryCommand::Rollback {
                target_revision: Some(2),
                json: true
            }
        })
    ));
}
