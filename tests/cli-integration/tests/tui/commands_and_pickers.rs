use super::*;

struct NoopOpenAiCompatibleProvider;

#[async_trait::async_trait]
impl pi_provider_core::Provider for NoopOpenAiCompatibleProvider {
    fn id(&self) -> ProviderId {
        ProviderId::new("openai-compatible")
    }

    fn availability(&self) -> pi_provider_core::ProviderAvailability {
        pi_provider_core::ProviderAvailability::MissingCredentials
    }

    async fn stream(
        &self,
        _request: pi_provider_core::ProviderRequest,
        _context: pi_provider_core::ProviderCallContext,
        _signal: pi_core::AbortSignal,
    ) -> Result<pi_provider_core::ProviderStream, pi_contract::ProviderError> {
        Err(pi_contract::ProviderError::Failure(
            "noop test provider".to_string(),
        ))
    }
}

struct NoopOpenAiCompatiblePlugin;

#[pi_provider_core::provider_plugin]
impl pi_provider_core::ProviderPlugin for NoopOpenAiCompatiblePlugin {
    fn id(&self) -> pi_core::PluginId {
        pi_core::PluginId::new("openai-compatible-provider")
    }

    fn register(
        &self,
        context: &mut pi_provider_core::ProviderRegisterContext<'_>,
    ) -> pi_contract::Result<()> {
        context.register_provider(Arc::new(NoopOpenAiCompatibleProvider))
    }
}

#[test]
fn trust_prompt_replaces_chat_and_applies_the_selected_option() {
    let directory = tempfile::tempdir().unwrap();
    let project = directory.path().join("project");
    std::fs::create_dir_all(project.join(".pi/skills")).unwrap();
    let (service, _) = ProjectTrustService::new(
        &directory.path().join("agent"),
        None,
        true,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let mut app = demo_app();
    app.modal.trust_prompt = Some(TrustPromptState {
        cwd: project.clone(),
        options: trust_port(service.clone())
            .manual_options(&project)
            .unwrap(),
        selected: 0,
        response: None,
    });

    let screen = render_app(&app, 100, 24);

    assert!(screen.contains("Trust project folder?"));
    assert!(screen.contains("→ Trust"));
    assert!(!screen.contains("把插件 reload"));
    assert!(handle_trust_prompt_key(
        KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
        &mut app,
        &trust_port(service.clone()),
    ));
    assert!(app.modal.trust_prompt.is_none());
    assert!(app.host.ui_settings.project_trusted);
    assert_eq!(
        service.evaluate(&project).unwrap(),
        pi_coding::ProjectTrustEvaluation::Known(true)
    );
}

#[test]
fn bracketed_paste_routes_to_active_search_and_bottom_pane_without_leaking_to_composer() {
    let mut app = demo_app();
    app.composer.input.clear();
    app.transcript.items.push(TranscriptItem::Notice(
        "searchable alpha beta token".to_string(),
    ));
    app.viewport
        .last_transcript_area
        .set(Rect::new(0, 0, 80, 20));

    // 1. Active transcript search captures paste and updates matches without touching composer.
    app.viewport.search.open();
    assert!(!can_paste_to_composer(&app));
    assert!(super::controller::handle_paste(&mut app, "alpha\nbeta"));
    assert_eq!(app.viewport.search.query, "alpha beta");
    assert_eq!(app.viewport.search.matches.len(), 1);
    assert!(app.composer.input.is_empty());
    app.viewport.search.close();

    // 2. Searchable bottom-pane picker captures paste into selector query without touching composer.
    app.session.model_specs = vec![ModelSpec::new(
        "openai",
        "gpt-5-mini",
        "GPT-5 Mini",
        "openai",
    )];
    app.push_bottom_view(BottomPaneView::Model);
    assert!(super::controller::handle_paste(&mut app, "gpt-5"));
    assert_eq!(app.modal.selector().query, "gpt-5");
    assert!(app.composer.input.is_empty());
    app.pop_bottom_view();

    // 3. Inline `/resume` rename captures paste into rename draft.
    app.push_bottom_view(BottomPaneView::Resume);
    app.modal.selector_mut().resume_renaming =
        Some((std::path::PathBuf::from("/tmp/s.jsonl"), "my-".to_string()));
    assert!(super::controller::handle_paste(&mut app, "session"));
    assert_eq!(
        app.modal
            .selector()
            .resume_renaming
            .as_ref()
            .map(|(_, d)| d.as_str()),
        Some("my-session")
    );
    assert!(app.composer.input.is_empty());
    app.pop_bottom_view();

    // 4. Plain idle state pastes into composer as normal.
    assert!(super::controller::handle_paste(&mut app, "hello world"));
    assert_eq!(app.composer.input.text(), "hello world");
}

#[test]
fn unix_color_report_classifier_allows_sgr_mouse_coalescing() {
    assert!(!super::terminal::is_color_or_scheme_report(None));
    assert!(!super::terminal::is_color_or_scheme_report(Some(
        "\x1b[<35;12;8M"
    )));
    assert!(super::terminal::is_color_or_scheme_report(Some(
        "\x1b[?997;1n"
    )));
    assert!(super::terminal::is_color_or_scheme_report(Some(
        "\x1b]11;rgb:1e1e/1e1e/2e2e\x07"
    )));
}

#[test]
fn multiline_command_results_are_added_to_the_transcript() {
    let mut app = demo_app();

    app.update(AppMessage::EffectCompleted(EffectDone {
        epoch: app.session.epoch,
        status: Ok("Session Info\n\nID: session-1".to_string()),
        refresh_transcript: false,
    }));

    assert_eq!(
        app.transcript.items.last(),
        Some(&TranscriptItem::Notice(
            "Session Info\n\nID: session-1".to_string()
        ))
    );
    assert_eq!(app.status, "Ready");
}

#[test]
fn common_session_commands_are_suggested_with_pi_compatible_arguments() {
    let plugin_commands = [
        CommandSpec {
            name: "export".to_string(),
            description: "Export session".to_string(),
            argument_hint: Some("[file]".to_string()),
        },
        CommandSpec {
            name: "import".to_string(),
            description: "Import session".to_string(),
            argument_hint: Some("<file.jsonl>".to_string()),
        },
        CommandSpec {
            name: "share".to_string(),
            description: "Share session".to_string(),
            argument_hint: None,
        },
    ];
    let suggestions = command_suggestions("/", &plugin_commands);

    let compact = suggestions
        .iter()
        .find(|suggestion| suggestion.invocation == "/compact")
        .unwrap();
    assert_eq!(compact.argument_hint.as_deref(), Some("[instructions]"));
    assert!(suggestions.iter().any(|item| item.invocation == "/name"));
    assert!(suggestions.iter().any(|item| item.invocation == "/session"));
    assert!(suggestions.iter().any(|item| item.invocation == "/copy"));
    assert!(suggestions.iter().any(|item| item.invocation == "/fork"));
    assert!(suggestions.iter().any(|item| item.invocation == "/clone"));
    assert!(suggestions.iter().any(|item| item.invocation == "/tree"));
    assert!(suggestions.iter().any(|item| item.invocation == "/export"));
    assert!(suggestions.iter().any(|item| item.invocation == "/import"));
    assert!(suggestions.iter().any(|item| item.invocation == "/share"));
}

#[test]
fn help_text_is_a_readable_multiline_command_list() {
    let help = builtin_help_text(&[]);

    assert!(help.starts_with("Commands\n\n"));
    assert!(help.lines().any(|line| line.starts_with("- `/new [path]`")));
    assert!(help.lines().any(|line| line.starts_with("- `/help`")));
    assert!(help.lines().any(|line| line.starts_with("- `!cmd`")));
    assert!(help.lines().count() > 10);
}

#[tokio::test]
async fn image_attachments_reach_provider_and_storage_in_each_frontend() {
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    for mode in ["tui", "print", "json"] {
        let directory = tempfile::tempdir().unwrap();
        let png = pi_media::image::encode_rgba_png(1, 1, vec![1, 2, 3, 255]).unwrap();
        std::fs::write(directory.path().join("a.png"), png).unwrap();
        let input = pi_cli::test_support::input::prepare_input(
            &["@a.png".to_string(), "inspect".to_string()],
            None,
            directory.path(),
            &pi_media::image::ImagePolicy::default(),
        )
        .unwrap()
        .unwrap();
        let image = input.images()[0].clone();
        let plugin = Arc::new(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]));
        let provider = plugin.provider();
        let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
            let plugin = plugin.clone();
            async move {
                let runtime = pi_agent::PiRuntime::builder()
                    .provider_arc(plugin)
                    .agent_options(pi_agent::AgentOptions {
                        provider_id: ProviderId::new("scripted"),
                        model_id: ModelId::new("test"),
                        ..pi_agent::AgentOptions::default()
                    })
                    .system_prompt(pi_agent::SystemPrompt::Final("test".to_string()))
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        });
        let path = directory.path().join("session.jsonl");
        let session = sessions
            .create_session(
                pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                    pi_coding::jsonl_session_options(&path).unwrap(),
                    directory.path(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert!(!path.exists());
        match mode {
            "tui" => {
                run_effect(&session, input, EffectMode::Submit)
                    .await
                    .unwrap();
            }
            "print" => pi_cli::test_support::print::run_print(session.clone(), Some(input), false)
                .await
                .unwrap(),
            "json" => {
                pi_cli::test_support::json::run_json(session.clone(), Some(input), false, None)
                    .await
                    .unwrap()
            }
            _ => unreachable!(),
        }
        let requests = provider.requests();
        assert_eq!(requests.len(), 1, "{mode}");
        assert!(matches!(&requests[0].messages[0], Message::User(user) if
            user.content.iter().any(|block| matches!(block, ContentBlock::Image(actual) if actual == &image))));
        assert!(
            std::fs::read_to_string(&path)
                .unwrap()
                .contains(&image.data)
        );
        let document = session.history().load().unwrap();
        assert!(
            matches!(document.messages()[0].as_standard(), Some(Message::User(user)) if
            user.content.iter().any(|block| matches!(block, ContentBlock::Image(actual) if actual == &image)))
        );
        sessions.shutdown().await.unwrap();
    }
}

#[test]
fn image_path_paste_edits_at_cursor_and_respects_focused_views() {
    let mut app = demo_app();
    app.composer.input.set_text("look: ");
    assert!(can_paste_to_composer(&app));
    paste_into_composer(&mut app, "/tmp/pi-clipboard-test.png");
    assert_eq!(
        app.composer.input.text(),
        "look: /tmp/pi-clipboard-test.png"
    );
    app.push_bottom_view(BottomPaneView::Model);
    assert!(!can_paste_to_composer(&app));
    app.pop_bottom_view();
    assert!(can_paste_to_composer(&app));
}

#[tokio::test]
async fn name_and_session_commands_use_the_active_session_log() {
    let directory = tempfile::tempdir().unwrap();
    let sessions = SessionManager::new(|_request: SessionGenerationRequest| async move {
        let pi_runtime = pi_agent::PiRuntime::builder()
            .provider(NoopOpenAiCompatiblePlugin)
            .agent_options(pi_agent::AgentOptions {
                provider_id: ProviderId::new("openai-compatible"),
                ..pi_agent::AgentOptions::default()
            })
            .system_prompt(pi_agent::SystemPrompt::Final("test".to_string()))
            .build()?;
        Ok(PreparedSessionGeneration::new(
            pi_runtime,
            SessionOptions::default(),
        ))
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let named = run_effect(
        &session,
        "/name release polish".to_string(),
        EffectMode::Submit,
    )
    .await
    .unwrap();
    let info = run_effect(&session, "/session".to_string(), EffectMode::Submit)
        .await
        .unwrap();

    assert_eq!(named, "Session name set: release polish");
    assert_eq!(session.history().name().as_deref(), Some("release polish"));
    assert!(info.contains("Session Info"));
    assert!(info.contains("Name: release polish"));
    assert!(info.contains("Messages: 0"));
    sessions.shutdown().await.unwrap();
}

#[test]
fn copy_command_copies_the_last_completed_assistant_message() {
    let mut app = demo_app();
    app.transcript.items.push(TranscriptItem::Assistant {
        thinking: String::new(),
        text: "latest answer".to_string(),
        segments: Vec::new(),
        streaming: false,
        error: None,
    });
    let mut clipboard = RecordingClipboard::default();

    assert!(handle_copy_command(&mut app, &mut clipboard));

    assert_eq!(clipboard.text.as_deref(), Some("latest answer"));
    assert_eq!(app.status, "Copied last assistant message to clipboard");
}

#[test]
fn vertical_navigation_prefers_command_suggestions_over_input_history() {
    let mut app = demo_app();
    app.composer.input.set_text("/h");
    app.composer.history.record("historic prompt");

    assert!(handle_vertical_navigation(KeyCode::Down, &mut app));
    assert_eq!(app.composer.input.text(), "/h");
    assert!(!app.composer.history.is_browsing());
}

#[tokio::test]
async fn slash_commands_do_not_show_working_before_agent_execution() {
    struct Commands;
    #[pi_contract::plugin]
    impl pi_contract::Plugin for Commands {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("command-feedback")
        }
        fn register(
            &self,
            context: &mut pi_contract::RegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            context.register_command(Arc::new(LocalCommand(false)))?;
            context.register_command(Arc::new(LocalCommand(true)))
        }
    }
    struct LocalCommand(bool);
    #[async_trait::async_trait]
    impl pi_contract::Command for LocalCommand {
        fn spec(&self) -> CommandSpec {
            CommandSpec {
                name: if self.0 { "ask" } else { "inspect" }.into(),
                description: "Command feedback fixture".into(),
                argument_hint: None,
            }
        }
        async fn execute(
            &self,
            _: pi_contract::CommandContext,
            _: String,
        ) -> Result<pi_contract::CommandOutcome, pi_contract::CommandError> {
            Ok(if self.0 {
                pi_contract::CommandOutcome::TransformInput("hello".into())
            } else {
                pi_contract::CommandOutcome::Handled
            })
        }
    }
    let directory = tempfile::tempdir().unwrap();
    let plugin = Arc::new(pi_test_support::ScriptedProviderPlugin::scripted(
        (0..5).map(|_| pi_test_support::ScriptedTurn::Text("done".into())),
    ));
    let provider = plugin.provider();
    let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
        let plugin = plugin.clone();
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider_arc(plugin)
                .plugin(Commands)
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &directory.path().join("agent"),
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    for from_editor in [true, false] {
        for (input, starts_agent) in [
            ("/help", false),
            ("/session", false),
            ("/inspect", false),
            ("/ask", true),
            ("hello", true),
        ] {
            let mut app = App::new(&session, &session.snapshot());
            let mut events = session.subscribe_run().events;
            let requests_before = provider.requests().len();
            if from_editor {
                app.composer.input.set_text(input);
                submit_editor(
                    &mut app,
                    &session,
                    &trust_port(trust.clone()),
                    &sender,
                    &mut clipboard,
                    EffectMode::Submit,
                );
            } else {
                spawn_effect(
                    &mut app,
                    session.clone(),
                    input,
                    EffectMode::Submit,
                    sender.clone(),
                );
            }
            let screen = render_app(&app, 100, 24);
            let immediate_feedback = input == "hello";
            assert_eq!(
                screen.contains("Working"),
                immediate_feedback,
                "{input}, from_editor={from_editor}:\n{screen}"
            );
            assert_eq!(
                app.transcript.awaiting_assistant, immediate_feedback,
                "{input}"
            );
            assert_eq!(app.has_active_animation(), immediate_feedback, "{input}");
            let done = tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                .await
                .unwrap()
                .unwrap();
            assert!(done.status.is_ok(), "{:?}", done.status);
            let mut saw_agent_start = false;
            while let Ok(event) = events.try_recv() {
                let is_start = matches!(
                    &event.event,
                    AgentSessionEvent::Agent(event) if matches!(event.as_ref(), AgentEvent::AgentStart)
                );
                app.apply_session_event(event.event);
                if is_start {
                    saw_agent_start = true;
                    assert!(
                        render_app(&app, 100, 24).contains("Working"),
                        "{input} should show actual agent work"
                    );
                    assert!(app.has_active_animation());
                }
            }
            assert_eq!(saw_agent_start, starts_agent, "{input}");
            assert_eq!(
                provider.requests().len() - requests_before,
                usize::from(starts_agent),
                "{input}"
            );
            app.update(AppMessage::EffectCompleted(done));
            app.sync_snapshot(&session.snapshot());
            assert!(!render_app(&app, 100, 24).contains("Working..."), "{input}");
        }
    }

    let mut app = App::new(&session, &session.snapshot());
    app.apply_agent_event(AgentEvent::AgentStart);
    let started_at = app.transcript.working_started_at;
    let status = app.status.clone();
    app.composer.input.set_text("/help");
    submit_editor(
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
        EffectMode::Submit,
    );
    assert_eq!(
        app.transcript.working_started_at, started_at,
        "commands must not restart an existing timer"
    );
    assert_eq!(app.status, status);
    assert!(app.has_active_animation());
    assert!(receiver.recv().await.unwrap().status.is_ok());

    let mut app = App::new(&session, &session.snapshot());
    let prompt = SessionInput::new("/help").with_images([pi_core::ImageContent {
        data: "fixture".into(),
        mime_type: "image/png".into(),
    }]);
    spawn_effect(
        &mut app,
        session.clone(),
        prompt,
        EffectMode::Submit,
        sender.clone(),
    );
    assert!(render_app(&app, 100, 24).contains("Working"));
    assert!(receiver.recv().await.unwrap().status.is_ok());
    assert_eq!(
        provider.requests().len(),
        5,
        "image-bearing startup input remains a prompt"
    );
    sessions.shutdown().await.unwrap();
}

#[test]
fn bottom_pane_view_replaces_the_composer_without_losing_its_draft() {
    let mut app = demo_app();
    app.composer.input.set_text("draft that must survive");
    app.session.model_specs = vec![ModelSpec::new("custom", "alpha", "Alpha", "test")];
    app.push_bottom_view(BottomPaneView::Model);

    let areas = ui_areas(Rect::new(0, 0, 80, 20), &app);
    let screen = render_app(&app, 80, 20);

    assert!(areas.context.is_empty());
    // Footer remains visible underneath inline DynamicBorder selectors (matching legacy/pi).
    assert!(!areas.footer.is_empty());
    assert!(screen.contains("Select model"));
    assert!(screen.contains("Search models..."));
    assert!(!screen.contains("draft that must survive"));
    app.pop_bottom_view();
    assert_eq!(app.composer.input.text(), "draft that must survive");
}

#[test]
fn login_and_logout_commands_open_provider_specific_pickers() {
    let mut app = demo_app();
    app.session.login_providers = vec![
        AuthProviderInfo {
            id: "anthropic".to_string(),
            supports_oauth: true,
            stored_kind: Some("oauth"),
        },
        AuthProviderInfo {
            id: "private-gateway".to_string(),
            supports_oauth: false,
            stored_kind: None,
        },
    ];
    app.session.logout_providers = vec![app.session.login_providers[0].clone()];

    assert!(activate_bottom_view_for_command(&mut app, "/login"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Login));
    let login = render_app(&app, 90, 20);
    assert!(login.contains("Select provider to configure"));
    assert!(login.contains("anthropic"));
    assert!(login.contains("[subscription/API key]"));
    assert!(login.contains("oauth configured"));
    assert!(login.contains("private-gateway"));
    assert!(login.contains("[API key]"));
    assert!(login.contains("not configured"));

    app.pop_bottom_view();
    assert!(activate_bottom_view_for_command(&mut app, "/logout"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Logout));
    let logout = render_app(&app, 90, 20);
    assert!(logout.contains("Select provider to log out"));
    assert!(logout.contains("stored oauth"));
}

#[test]
fn auth_commands_only_queue_known_or_stored_providers() {
    let mut app = demo_app();
    app.session.login_providers = vec![AuthProviderInfo {
        id: "openai-codex".to_string(),
        supports_oauth: true,
        stored_kind: None,
    }];
    app.session.logout_providers = vec![AuthProviderInfo {
        id: "anthropic".to_string(),
        supports_oauth: true,
        stored_kind: Some("oauth"),
    }];

    assert_eq!(
        auth_request_for_input(&app, "/login OPENAI-CODEX").unwrap(),
        Some(AuthRequest {
            operation: AuthOperation::Login,
            provider: "openai-codex".to_string(),
        })
    );
    assert_eq!(
        auth_request_for_input(&app, "/logout anthropic").unwrap(),
        Some(AuthRequest {
            operation: AuthOperation::Logout,
            provider: "anthropic".to_string(),
        })
    );
    assert_eq!(
        auth_request_for_input(&app, "/logout openai-codex").unwrap_err(),
        "No stored credential for openai-codex"
    );
    assert_eq!(auth_request_for_input(&app, "/login").unwrap(), None);
}

#[test]
fn auth_commands_are_discoverable_from_completion_and_help() {
    let suggestions = command_suggestions("/log", &[]);
    assert_eq!(
        suggestions
            .iter()
            .map(|suggestion| suggestion.invocation.as_str())
            .collect::<Vec<_>>(),
        vec!["/login", "/logout"]
    );
    let help = builtin_help_text(&[]);
    assert!(help.contains("`/login [provider]`"));
    assert!(help.contains("`/logout`"));
}

#[test]
fn selected_completion_row_uses_pi_arrow_and_theme_accent() {
    let mut app = demo_app();
    app.composer.input.set_text("/");
    let backend = TestBackend::new(80, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    let palette = UiPalette::from_background(Some(RgbColor::new(255, 255, 255)));

    terminal.draw(|frame| draw(frame, &app, palette)).unwrap();
    let active_theme = app.active_theme(palette.terminal_appearance);
    let expected_accent = active_theme.fg_color(theme::FgToken::Accent).unwrap();

    let buffer = terminal.backend().buffer();
    let (arrow_x, selected_y) =
        find_buffer_position(buffer, 80, 20, "→ /new").expect("selected command with arrow");
    let (selected_x, _) = find_buffer_position(buffer, 80, 20, "/new").expect("selected command");
    let (description_x, description_y) =
        find_buffer_position(buffer, 80, 20, "new session").expect("selected description");
    let (plain_x, plain_y) =
        find_buffer_position(buffer, 80, 20, "/resume").expect("plain command");

    assert_eq!(buffer[(arrow_x, selected_y)].fg, expected_accent);
    assert_eq!(buffer[(selected_x, selected_y)].fg, expected_accent);
    assert_eq!(buffer[(description_x, description_y)].fg, expected_accent);
    assert!(
        !buffer[(selected_x, selected_y)]
            .modifier
            .contains(Modifier::BOLD),
        "legacy/pi autocomplete selection uses theme Accent without bold"
    );
    assert_ne!(buffer[(plain_x, plain_y)].fg, expected_accent);
}

#[test]
fn skill_palette_never_shortens_the_skill_name_with_an_ellipsis() {
    let mut app = demo_app();
    app.session.command_specs = vec![CommandSpec {
        name: "skill:a-very-long-skill-name".to_string(),
        description: "A description that may be shortened instead".to_string(),
        argument_hint: Some("[task]".to_string()),
    }];
    app.composer.input.set_text("/skill:");

    let screen = render_app(&app, 42, 12);

    assert!(screen.contains("/skill:a-very-long-skill-name"));
    assert!(!screen.contains("/skill:a-very-long-s…"));
}

#[test]
fn skill_prefix_exposes_discovered_skill_commands() {
    let specs = vec![CommandSpec {
        name: "skill:code-review".to_string(),
        description: "Review the current changes".to_string(),
        argument_hint: Some("[task]".to_string()),
    }];
    let suggestions = command_suggestions("/skill:", &specs);
    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0].invocation, "/skill:code-review");
    assert_eq!(suggestions[0].description, "Review the current changes");

    let mut app = demo_app();
    app.composer.input.set_text("/skill:");
    let screen = render_app(&app, 100, 24);
    assert!(screen.contains("/skill:code-review"));
    assert!(screen.contains("Review changes against repository standards"));
    assert!(!screen.contains("↑↓ select"));
    complete_selected_command(&mut app);
    assert_eq!(app.composer.input.text(), "/skill:code-review ");
}

#[test]
fn command_selection_moves_and_wraps() {
    let mut app = demo_app();
    app.composer.input.set_text("/");
    let suggestion_count =
        command_suggestions(&app.composer.input.text(), &app.session.command_specs).len();

    move_command_selection(&mut app, -1);
    assert_eq!(
        app.composer.command_palette.borrow().selected(),
        Some(suggestion_count - 1)
    );

    move_command_selection(&mut app, 1);
    assert_eq!(app.composer.command_palette.borrow().selected(), Some(0));

    move_command_selection(&mut app, 1);
    assert_eq!(app.composer.command_palette.borrow().selected(), Some(1));
}

#[test]
fn completion_uses_the_selected_command() {
    let mut app = demo_app();
    app.composer.input.set_text("/");
    let suggestions = suggestions_for_app(&app);
    let reload = suggestions
        .iter()
        .position(|suggestion| suggestion.invocation == "/reload")
        .unwrap();
    app.composer
        .command_palette
        .get_mut()
        .reconcile_len(suggestions.len());
    app.composer.command_palette.get_mut().select(reload);

    assert!(complete_selected_command(&mut app));
    assert_eq!(app.composer.input.text(), "/reload");
    assert_eq!(app.composer.command_palette.borrow().selected(), Some(0));
}

#[test]
fn command_panel_scrolls_to_keep_the_selection_visible() {
    let mut app = demo_app();
    app.session.command_specs = (0..12)
        .map(|index| CommandSpec {
            name: format!("custom:command-{index}"),
            description: format!("Custom command number {index}"),
            argument_hint: None,
        })
        .collect();
    app.composer.input.set_text("/custom:");
    app.composer.command_palette.get_mut().reconcile_len(12);
    app.composer.command_palette.get_mut().select(8);

    let screen = render_app(&app, 100, 24);

    assert!(screen.contains("→ /custom:command-8"));
    assert!(!screen.contains("/custom:command-0"));
    assert!(screen.contains("(9/12)"));
    assert!(!screen.contains("↑↓ select"));
}

#[test]
fn at_file_autocomplete_and_tab_path_completion_resolve_workspace_files() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(dir.path().join("src")).unwrap();
    std::fs::write(dir.path().join("src/main.rs"), "fn main() {}\n").unwrap();
    std::fs::write(dir.path().join("README.md"), "# Demo\n").unwrap();

    let mut app = demo_app();
    app.session.cwd = dir.path().display().to_string();
    app.composer.input.set_text("check @mai");
    let suggestions = suggestions_for_app(&app);
    assert!(
        suggestions
            .iter()
            .any(|s| s.label.as_deref() == Some("src/main.rs"))
    );
    assert!(complete_selected_command(&mut app));
    assert_eq!(app.composer.input.text(), "check @src/main.rs ");

    app.composer.input.set_text("read src/ma");
    assert!(complete_selected_command(&mut app));
    assert_eq!(app.composer.input.text(), "read src/main.rs ");
}

#[tokio::test]
async fn app_reads_skill_commands_from_the_active_runtime_generation() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = pi_agent::PiRuntime::builder()
        .provider(NoopOpenAiCompatiblePlugin)
        .plugin(pi_plugin_skills::SkillsPlugin::from_skills([
            pi_plugin_skills::SkillInfo::from_file(
                "runtime-skill",
                "Loaded by the active runtime",
                directory.path().join("runtime-skill/SKILL.md"),
                "runtime body",
            ),
        ]))
        .agent_options(pi_agent::AgentOptions {
            provider_id: pi_core::ProviderId::new("openai-compatible"),
            ..pi_agent::AgentOptions::default()
        })
        .build()
        .unwrap();
    let session = Session::create_standalone(
        runtime,
        pi_session::SessionPersistenceConfig::Journal(Box::new(
            pi_session_jsonl::JsonlJournal::deferred(directory.path().join("session.jsonl"))
                .unwrap(),
        )),
        Default::default(),
    )
    .await
    .unwrap();

    let app = App::new(&session, &session.snapshot());
    let suggestions = command_suggestions("/skill:", &app.session.command_specs);

    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0].invocation, "/skill:runtime-skill");
    assert_eq!(suggestions[0].description, "Loaded by the active runtime");
    session.close().await.unwrap();
}

#[test]
fn slash_command_autocomplete_prefixes_non_builtin_source_tags_like_legacy_pi() {
    let mut app = demo_app();
    let specs = vec![
        CommandSpec {
            name: "proj".to_string(),
            description: "Project review".to_string(),
            argument_hint: Some("<file>".to_string()),
        },
        CommandSpec {
            name: "user-cmd".to_string(),
            description: "User helper".to_string(),
            argument_hint: None,
        },
        CommandSpec {
            name: "cli-cmd".to_string(),
            description: String::new(),
            argument_hint: None,
        },
        CommandSpec {
            name: "pkg-npm".to_string(),
            description: "From npm".to_string(),
            argument_hint: None,
        },
        CommandSpec {
            name: "pkg-git".to_string(),
            description: "From git".to_string(),
            argument_hint: None,
        },
        CommandSpec {
            name: "features".to_string(),
            description: "Built-in plugin command".to_string(),
            argument_hint: None,
        },
    ];
    let catalog = vec![
        pi_contract::CommandCatalogEntry {
            spec: specs[0].clone(),
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Prompt,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/repo/.pi/prompts/proj.md".to_string(),
                    source: "auto".to_string(),
                    scope: pi_contract::CommandSourceScope::Project,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some("/repo/.pi".to_string()),
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: specs[1].clone(),
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Prompt,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/home/.pi/agent/prompts/user-cmd.md".to_string(),
                    source: "auto".to_string(),
                    scope: pi_contract::CommandSourceScope::User,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some("/home/.pi/agent".to_string()),
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: specs[2].clone(),
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Prompt,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/tmp/cli-cmd.md".to_string(),
                    source: "cli".to_string(),
                    scope: pi_contract::CommandSourceScope::Temporary,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some("/tmp".to_string()),
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: specs[3].clone(),
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Prompt,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/pkg/prompts/pkg-npm.md".to_string(),
                    source: "npm:@acme/prompts".to_string(),
                    scope: pi_contract::CommandSourceScope::User,
                    origin: pi_contract::CommandSourceOrigin::Package,
                    base_dir: Some("/pkg".to_string()),
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: specs[4].clone(),
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Prompt,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/git/prompts/pkg-git.md".to_string(),
                    source: "git:github.com/acme/prompts@v1".to_string(),
                    scope: pi_contract::CommandSourceScope::Project,
                    origin: pi_contract::CommandSourceOrigin::Package,
                    base_dir: Some("/git".to_string()),
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: specs[5].clone(),
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Extension,
                source_info: pi_contract::CommandSourceInfo {
                    path: "builtin:features".to_string(),
                    source: "builtin".to_string(),
                    scope: pi_contract::CommandSourceScope::Temporary,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: None,
                    changelog_path: None,
                },
            },
        },
    ];
    app.session.command_specs = specs;
    app.session.command_catalog = catalog;
    app.composer.input.set_text("/");

    let suggestions = suggestions_for_app(&app);
    let desc = |invocation: &str| {
        suggestions
            .iter()
            .find(|s| s.invocation == invocation)
            .unwrap()
            .description
            .clone()
    };

    // Built-in TUI commands and built-in Rust plugin commands stay untagged.
    assert_eq!(desc("/new"), "new session");
    assert_eq!(desc("/features"), "Built-in plugin command");
    // Non-builtin commands show [p], [u], [t], [u:npm:...], [p:git:...].
    assert_eq!(desc("/proj"), "[p] Project review");
    assert_eq!(desc("/user-cmd"), "[u] User helper");
    assert_eq!(desc("/cli-cmd"), "[t]");
    assert_eq!(desc("/pkg-npm"), "[u:npm:@acme/prompts] From npm");
    assert_eq!(
        desc("/pkg-git"),
        "[p:git:github.com/acme/prompts@v1] From git"
    );

    // Rendering /proj shows both the [p] source tag and completes with argument-hint trailing space.
    app.composer.input.set_text("/proj");
    let screen = render_app(&app, 100, 20);
    assert!(screen.contains("/proj"));
    assert!(screen.contains("[p] Project review"));
    assert!(complete_selected_command(&mut app));
    assert_eq!(app.composer.input.text(), "/proj ");
}

#[test]
fn enable_skill_commands_setting_only_toggles_interactive_autocomplete_visibility() {
    let mut app = demo_app();
    let skill_spec = CommandSpec {
        name: "skill:code-review".to_string(),
        description: "Review code".to_string(),
        argument_hint: Some("[task]".to_string()),
    };
    let ext_skill_spec = CommandSpec {
        name: "skill:ext-owned".to_string(),
        description: "Extension command with skill prefix".to_string(),
        argument_hint: None,
    };
    let prompt_spec = CommandSpec {
        name: "check".to_string(),
        description: "Prompt template".to_string(),
        argument_hint: None,
    };
    app.session.command_specs = vec![
        skill_spec.clone(),
        ext_skill_spec.clone(),
        prompt_spec.clone(),
    ];
    app.session.command_catalog = vec![
        pi_contract::CommandCatalogEntry {
            spec: skill_spec,
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Skill,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/project/.pi/skills/code-review/SKILL.md".to_string(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::Project,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some("/project/.pi/skills".to_string()),
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: ext_skill_spec,
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Extension,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/project/.pi/extensions/ext.ts".to_string(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::Project,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: None,
                    changelog_path: None,
                },
            },
        },
        pi_contract::CommandCatalogEntry {
            spec: prompt_spec,
            metadata: pi_contract::CommandMetadata {
                source: pi_contract::CommandSource::Prompt,
                source_info: pi_contract::CommandSourceInfo {
                    path: "/project/.pi/prompts/check.md".to_string(),
                    source: "local".to_string(),
                    scope: pi_contract::CommandSourceScope::Project,
                    origin: pi_contract::CommandSourceOrigin::TopLevel,
                    base_dir: Some("/project/.pi/prompts".to_string()),
                    changelog_path: None,
                },
            },
        },
    ];

    app.composer.input.set_text("/skill:");
    app.host.ui_settings.enable_skill_commands = true;
    let enabled_names: Vec<String> = suggestions_for_app(&app)
        .into_iter()
        .map(|s| s.invocation)
        .collect();
    assert_eq!(
        enabled_names,
        vec!["/skill:code-review", "/skill:ext-owned"]
    );

    // Toggling off hides CommandSource::Skill immediately while keeping Extension commands visible.
    app.host.ui_settings.enable_skill_commands = false;
    let disabled_names: Vec<String> = suggestions_for_app(&app)
        .into_iter()
        .map(|s| s.invocation)
        .collect();
    assert_eq!(disabled_names, vec!["/skill:ext-owned"]);

    app.composer.input.set_text("/check");
    assert!(
        suggestions_for_app(&app)
            .iter()
            .any(|s| s.invocation == "/check")
    );
}

#[test]
fn live_usage_counts_entries_and_detached_adjustments_once() {
    let mut app = demo_app();
    app.session.session_tokens = 0;
    let mut tool_usage = billed_usage(20, 5, 6, 7);
    tool_usage.total_tokens = 0;
    app.apply_session_event(AgentSessionEvent::EntryAppended {
        origin: pi_session::EntryAppendOrigin::Agent,
        entry: Arc::new(SessionRecord {
            id: "tool-entry".to_string(),
            seq: 1,
            parent_id: None,
            timestamp_ms: 2,
            entry: Arc::new(SessionEntry::message(agent_message(Message::tool_result(
                pi_core::ToolResultMessage {
                    duration_ms: None,
                    tool_call_id: ToolCallId::new("metered-call"),
                    tool_name: "metered".to_string(),
                    content: vec![ContentBlock::Text(pi_core::TextContent::new("result"))],
                    details: None,
                    usage: Some(Box::new(tool_usage)),
                    added_tool_names: None,
                    is_error: false,
                    timestamp_ms: 2,
                },
            )))),
            raw: None,
        }),
    });
    let compaction = CompactionEntry {
        first_kept_entry_id: None,
        from_hook: None,
        system_message: None,
        retained_entry_ids: Vec::new(),
        summary: "summary".to_string(),
        retained_tail: Vec::new(),
        tokens_before: 1_000,
        details: None,
        usage: Some(billed_usage(30, 8, 9, 10)),
    };
    app.apply_session_event(AgentSessionEvent::EntryAppended {
        origin: pi_session::EntryAppendOrigin::Explicit,
        entry: Arc::new(SessionRecord {
            id: "compaction-entry".to_string(),
            seq: 2,
            parent_id: Some("tool-entry".to_string()),
            timestamp_ms: 3,
            entry: Arc::new(SessionEntry::compaction(compaction.clone())),
            raw: None,
        }),
    });
    app.apply_session_event(AgentSessionEvent::CompactionEnd {
        estimated_tokens_after: None,
        reason: pi_session::CompactionReason::Manual,
        result: Some(Arc::new(SessionRecord {
            id: "compaction-entry".to_string(),
            seq: 2,
            parent_id: Some("tool-entry".to_string()),
            timestamp_ms: 3,
            entry: Arc::new(SessionEntry::compaction(compaction)),
            raw: None,
        })),
        aborted: false,
        will_retry: false,
        error_message: None,
    });
    app.apply_session_event(AgentSessionEvent::UsageRecorded {
        usage: billed_usage(2, 3, 4, 5),
    });

    assert_eq!(app.session.session_tokens, 109);
    assert_eq!(app.session.context_tokens, None);
    app.composer.input.clear();
    app.session.queue = QueueSnapshot::default();
    let screen = render_app(&app, 100, 14);
    assert!(screen.contains("? (auto)"), "{screen}");
}

#[test]
fn usage_recorded_session_event_forwards_tui_lifecycle_event_to_regions() {
    use pi_tui_sdk::{
        TuiHost, TuiLayoutEnv, TuiLifecycleEvent, TuiOverlayLauncher, TuiPlugin,
        TuiRegionPlacement, TuiRegionWidget, TuiRegisterContext, TuiRegistryBuilder,
        buffer::Buffer, layout::Rect,
    };
    use std::sync::Mutex;

    struct UsageObserverRegion {
        recorded: Arc<Mutex<Vec<pi_core::Usage>>>,
    }

    impl TuiRegionWidget for UsageObserverRegion {
        fn id(&self) -> &str {
            "test.usage-observer"
        }

        fn placement(&self) -> TuiRegionPlacement {
            TuiRegionPlacement::Footer
        }

        fn desired_height(&self, _width: u16, _env: &TuiLayoutEnv<'_>, _host: &dyn TuiHost) -> u16 {
            0
        }

        fn render(
            &self,
            _area: Rect,
            _buf: &mut Buffer,
            _env: &TuiLayoutEnv<'_>,
            _host: &dyn TuiHost,
        ) {
        }

        fn on_tui_event(&self, event: TuiLifecycleEvent<'_>, _now_ms: i64) {
            if let TuiLifecycleEvent::UsageRecorded(usage) = event {
                self.recorded.lock().unwrap().push(usage.clone());
            }
        }
    }

    struct UsageObserverPlugin {
        recorded: Arc<Mutex<Vec<pi_core::Usage>>>,
    }

    impl TuiPlugin for UsageObserverPlugin {
        fn register_tui(&self, ctx: &mut TuiRegisterContext<'_>) -> pi_contract::Result<()> {
            ctx.register_tui_region(Arc::new(UsageObserverRegion {
                recorded: Arc::clone(&self.recorded),
            }));
            Ok(())
        }
    }

    let recorded = Arc::new(Mutex::new(Vec::new()));
    let mut builder = TuiRegistryBuilder::new();
    builder
        .register_plugin(
            pi_core::PluginId::new("test-usage-observer"),
            &UsageObserverPlugin {
                recorded: Arc::clone(&recorded),
            },
            TuiOverlayLauncher::unavailable(),
        )
        .unwrap();
    let mut app = demo_app();
    app.host.tui_registry = Arc::new(builder.freeze());

    let delta = billed_usage(3, 4, 5, 6);
    app.apply_session_event(AgentSessionEvent::UsageRecorded {
        usage: delta.clone(),
    });

    let seen = recorded.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].total_tokens, delta.total_tokens);
}

#[tokio::test]
async fn resumed_app_restores_all_entry_usage_and_unknown_compacted_context() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("session.jsonl");
    let opened = pi_session_jsonl::create_jsonl_journal(
        &path,
        pi_coding::SessionHeaderWorkspaceExt::with_cwd(
            SessionHeader::new("usage-resume"),
            directory.path(),
        )
        .unwrap(),
        &[],
    )
    .await
    .unwrap();
    let log =
        pi_session::SessionStore::from_opened(opened, tokio::runtime::Handle::current()).unwrap();
    let assistant = Message::assistant(pi_core::AssistantMessage {
        duration_ms: None,
        ttft_ms: None,
        thinking_level: None,
        provider_thinking_level: None,
        content: vec![ContentBlock::Text(pi_core::TextContent::new("answer"))],
        api: "openai-completions".to_string(),
        provider: ProviderId::new("openai-compatible"),
        model: ModelId::new("default"),
        response_model: None,
        response_id: None,
        diagnostics: None,
        usage: billed_usage(10, 2, 3, 4),
        stop_reason: StopReason::Stop,
        error_message: None,
        deferred: None,
        raw_stop_reason: None,
        end_turn: None,
        timestamp_ms: 2,
    });
    log.append_message(Message::user(pi_core::UserMessage::text("hello", 1)))
        .await
        .unwrap();
    log.append_message(assistant.clone()).await.unwrap();
    log.append_message(Message::tool_result(pi_core::ToolResultMessage {
        duration_ms: None,
        tool_call_id: ToolCallId::new("metered-call"),
        tool_name: "metered".to_string(),
        content: vec![ContentBlock::Text(pi_core::TextContent::new("result"))],
        details: None,
        usage: Some(Box::new(billed_usage(20, 5, 6, 7))),
        added_tool_names: None,
        is_error: false,
        timestamp_ms: 3,
    }))
    .await
    .unwrap();
    log.append(SessionEntry::compaction(CompactionEntry {
        first_kept_entry_id: None,
        from_hook: None,
        system_message: None,
        retained_entry_ids: Vec::new(),
        summary: "summary".to_string(),
        retained_tail: vec![agent_message(assistant.clone())],
        tokens_before: 10_000,
        details: None,
        usage: Some(billed_usage(30, 8, 9, 10)),
    }))
    .await
    .unwrap();
    drop(log);

    let runtime = pi_agent::PiRuntime::builder()
        .provider(NoopOpenAiCompatiblePlugin)
        .agent_options(pi_agent::AgentOptions {
            provider_id: ProviderId::new("openai-compatible"),
            ..pi_agent::AgentOptions::default()
        })
        .system_prompt(pi_agent::SystemPrompt::Final("test".to_string()))
        .build()
        .unwrap();
    let session = Session::open_standalone(
        runtime,
        pi_session_jsonl::open_jsonl_journal(&path).await.unwrap(),
        Default::default(),
    )
    .await
    .unwrap();

    let mut app = App::new(&session, &session.snapshot());

    assert_eq!(app.session.session_tokens, 114);
    assert_eq!(app.session.context_tokens, None);
    let mut stale_snapshot = session.snapshot();
    stale_snapshot.agent.messages = Arc::new(vec![assistant]);
    app.sync_snapshot(&stale_snapshot);
    assert_eq!(app.session.context_tokens, None);
    session.close().await.unwrap();
}

#[tokio::test]
async fn model_command_opens_models_from_the_active_runtime_registry() {
    let directory = tempfile::tempdir().unwrap();
    let models_path = directory.path().join("models.json");
    std::fs::write(
        &models_path,
        r#"{
          "providers": {
            "custom": {
              "baseUrl": "https://example.invalid/v1",
              "api": "openai-completions",
              "apiKey": "test-key",
              "models": [
                { "id": "alpha", "name": "Alpha Registered" },
                { "id": "beta", "name": "Beta Registered" }
              ]
            }
          }
        }"#,
    )
    .unwrap();
    let runtime = pi_agent::PiRuntime::builder()
        .provider(
            pi_coding::ModelsPlugin::load(pi_coding::ModelsPluginOptions::new(&models_path))
                .unwrap(),
        )
        .agent_options(pi_agent::AgentOptions {
            provider_id: ProviderId::new("custom"),
            model_id: ModelId::new("alpha"),
            ..pi_agent::AgentOptions::default()
        })
        .system_prompt(pi_agent::SystemPrompt::Final("test".to_string()))
        .build()
        .unwrap();
    let session = Session::create_standalone(
        runtime,
        pi_session::SessionPersistenceConfig::Journal(Box::new(
            pi_session_jsonl::JsonlJournal::deferred(directory.path().join("session.jsonl"))
                .unwrap(),
        )),
        Default::default(),
    )
    .await
    .unwrap();
    let mut app = App::new(&session, &session.snapshot());
    app.composer.input.set_text("/model");
    assert!(activate_bottom_view_for_command(&mut app, "/model"));

    let screen = render_app(&app, 100, 24);

    assert!(screen.contains("Select model"));
    assert!(screen.contains("custom/alpha"));
    assert!(screen.contains("Alpha Registered"));
    assert!(screen.contains("custom/beta"));
    assert!(screen.contains("Beta Registered"));
    assert!(screen.contains("Model Name:"));
    assert!(screen.contains("enter"));
    assert!(screen.contains("esc"));
    session.close().await.unwrap();
}

#[tokio::test]
async fn resume_catalog_discovers_session_information_for_the_current_cwd() {
    let directory = tempfile::tempdir().unwrap();
    let sessions = directory.path().join("sessions");
    let cwd = directory.path().join("workspace");
    let other_cwd = directory.path().join("other-workspace");
    std::fs::create_dir_all(&sessions).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&other_cwd).unwrap();

    let current_path = sessions.join("current.jsonl");
    let current_opened = pi_session_jsonl::create_jsonl_journal(
        &current_path,
        pi_coding::SessionHeaderWorkspaceExt::with_cwd(
            pi_session::SessionHeader::new("current"),
            &cwd,
        )
        .unwrap(),
        &[],
    )
    .await
    .unwrap();
    let current =
        pi_session::SessionStore::from_opened(current_opened, tokio::runtime::Handle::current())
            .unwrap();
    current
        .append_message(Message::user(pi_core::UserMessage::text(
            "Current conversation",
            0,
        )))
        .await
        .unwrap();

    let previous_path = sessions.join("previous.jsonl");
    let previous_opened = pi_session_jsonl::create_jsonl_journal(
        &previous_path,
        pi_coding::SessionHeaderWorkspaceExt::with_cwd(
            pi_session::SessionHeader::new("previous"),
            &cwd,
        )
        .unwrap(),
        &[],
    )
    .await
    .unwrap();
    let previous =
        pi_session::SessionStore::from_opened(previous_opened, tokio::runtime::Handle::current())
            .unwrap();
    previous
        .append_message(Message::user(pi_core::UserMessage::text(
            "Fix the resume selector",
            0,
        )))
        .await
        .unwrap();
    previous
        .set_name(Some("Resume polish".to_string()))
        .await
        .unwrap();

    pi_session_jsonl::create_jsonl_journal(
        sessions.join("other.jsonl"),
        pi_coding::SessionHeaderWorkspaceExt::with_cwd(
            pi_session::SessionHeader::new("other"),
            &other_cwd,
        )
        .unwrap(),
        &[],
    )
    .await
    .unwrap();

    let choices = discover_session_choices(&current_path, &cwd);

    assert_eq!(choices.len(), 2);
    assert!(choices.iter().any(|choice| choice.current));
    let previous = choices
        .iter()
        .find(|choice| choice.id == "previous")
        .unwrap();
    assert_eq!(previous.name.as_deref(), Some("Resume polish"));
    assert_eq!(previous.first_message, "Fix the resume selector");
    assert_eq!(previous.message_count, 1);
    assert_eq!(previous.path, previous_path);
}

#[tokio::test]
async fn resume_session_catalog_isolates_same_cwd_workspace_presets_and_shows_all_on_toggle() {
    use pi_tui_runtime::session_catalog::discover_session_choices_for_workspace;

    let temp = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(temp.path()).unwrap();
    let cwd = root.join("repo");
    let sessions = root.join("agent/sessions");
    let review_dir = sessions.join("--workspace-review--");
    let impl_dir = sessions.join("--workspace-impl--");
    let cwd_dir = sessions.join("--plain-repo--");
    for dir in [&cwd, &review_dir, &impl_dir, &cwd_dir] {
        std::fs::create_dir_all(dir).unwrap();
    }

    let review_path = review_dir.join("review.jsonl");
    let impl_path = impl_dir.join("impl.jsonl");
    let plain_path = cwd_dir.join("plain.jsonl");

    let write_session = |path: PathBuf, id: String, preset: Option<&'static str>| {
        let cwd = cwd.clone();
        async move {
            let mut header = pi_coding::SessionHeaderWorkspaceExt::with_cwd(
                pi_session::SessionHeader::new(id),
                &cwd,
            )
            .unwrap();
            if let Some(preset) = preset {
                let encoded = std::sync::Arc::from(
                    serde_json::value::to_raw_value(&serde_json::json!(preset)).unwrap(),
                );
                header
                    .set_metadata_field("pi-rs.workspace-preset", Some(encoded))
                    .unwrap();
            }
            drop(
                pi_session_jsonl::create_jsonl_journal(path, header, &[])
                    .await
                    .unwrap(),
            );
        }
    };
    write_session(review_path.clone(), "s-review".into(), Some("review")).await;
    write_session(impl_path.clone(), "s-impl".into(), Some("impl")).await;
    write_session(plain_path.clone(), "s-plain".into(), None).await;

    let review_only =
        discover_session_choices_for_workspace(&review_path, &cwd, Some("review"), false);
    assert_eq!(review_only.len(), 1);
    assert_eq!(review_only[0].id, "s-review");
    assert_eq!(review_only[0].workspace_preset.as_deref(), Some("review"));

    let impl_only = discover_session_choices_for_workspace(&impl_path, &cwd, Some("impl"), false);
    assert_eq!(impl_only.len(), 1);
    assert_eq!(impl_only[0].id, "s-impl");

    let plain_only = discover_session_choices_for_workspace(&plain_path, &cwd, None, false);
    assert_eq!(plain_only.len(), 1);
    assert_eq!(plain_only[0].id, "s-plain");
    assert_eq!(plain_only[0].workspace_preset, None);

    let all = discover_session_choices_for_workspace(&review_path, &cwd, Some("review"), true);
    assert_eq!(all.len(), 3);
}

#[test]
fn resume_command_lists_filters_and_applies_session_information() {
    let mut app = demo_app();
    app.session.session_choices = vec![
        SessionChoice {
            path: PathBuf::from("/tmp/sessions/resume polish.jsonl"),
            id: "resume-polish".to_string(),
            parent_session_id: None,
            cwd: PathBuf::from("/workspace/project"),
            workspace_preset: None,
            name: Some("Resume polish".to_string()),
            first_message: "Improve the session picker".to_string(),
            message_count: 12,
            modified_at_ms: unix_time_ms(),
            current: false,
        },
        SessionChoice {
            path: PathBuf::from("/tmp/sessions/older.jsonl"),
            id: "older".to_string(),
            parent_session_id: None,
            cwd: PathBuf::from("/workspace/project"),
            workspace_preset: None,
            name: None,
            first_message: "Older conversation".to_string(),
            message_count: 4,
            modified_at_ms: 0,
            current: true,
        },
    ];
    app.composer.input.set_text("/resume");
    assert!(activate_bottom_view_for_command(&mut app, "/resume"));

    let screen = render_app(&app, 100, 24);

    assert!(screen.contains("Resume Session"));
    assert!(screen.contains("Resume polish"));
    assert!(screen.contains("Older conversation (current)"));
    assert!(screen.contains("12 msgs"));
    assert!(screen.contains("enter"));
    assert!(screen.contains("esc"));

    app.pop_bottom_view();
    app.composer.input.set_text("/resume polish");
    let suggestions = suggestions_for_app(&app);
    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0].label.as_deref(), Some("Resume polish"));
    assert!(
        suggestions[0]
            .description
            .starts_with("resume-polish · now · ")
    );
    assert!(!suggestions[0].description.contains("msgs"));
    assert!(!complete_selected_command_for_enter(&mut app));
    assert_eq!(
        app.composer.input.text(),
        "/resume /tmp/sessions/resume polish.jsonl"
    );
}

#[test]
fn thinking_command_opens_an_option_picker_for_the_current_model() {
    let mut app = demo_app();
    let mut model = ModelSpec::new("openai-compatible", "gpt-5.6-sol", "GPT", "test");
    model.reasoning = true;
    model
        .thinking_level_map
        .insert("max".to_string(), Some("max".to_string()));
    app.session.model_specs = vec![model];
    app.composer.input.set_text("/thinking");

    assert!(activate_bottom_view_for_command(&mut app, "/thinking"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Thinking));
    assert_eq!(app.modal.selection().borrow().selected(), Some(4));

    let screen = render_app(&app, 80, 20);
    assert!(screen.contains("Select Thinking Level"));
    assert!(screen.contains("No reasoning"));
    assert!(screen.contains("Deep reasoning (~16k tokens)"));
    assert!(screen.contains("Maximum reasoning"));
    assert!(!screen.contains("Extra-high reasoning"));
}

#[test]
fn non_reasoning_model_only_offers_thinking_off() {
    let mut app = demo_app();
    app.session.model_specs = vec![ModelSpec::new(
        "openai-compatible",
        "gpt-5.6-sol",
        "GPT",
        "test",
    )];

    let choices = app.thinking_choices();

    assert_eq!(choices, vec![THINKING_CHOICES[0]]);
}

#[test]
fn model_selector_filters_and_applies_the_selected_registered_model() {
    let mut app = demo_app();
    app.session.provider = "custom".to_string();
    app.session.model = "alpha".to_string();
    app.session.model_specs = vec![
        ModelSpec::new("custom", "alpha", "Alpha Registered", "openai-completions"),
        ModelSpec::new("custom", "beta", "Beta Registered", "openai-completions"),
    ];
    app.composer.input.set_text("/model beta");

    let suggestions = suggestions_for_app(&app);

    assert_eq!(suggestions.len(), 1);
    assert_eq!(suggestions[0].invocation, "/model custom/beta");
    assert!(suggestions[0].apply_on_enter);
    assert!(!complete_selected_command_for_enter(&mut app));
    assert_eq!(app.composer.input.text(), "/model custom/beta");
}

#[test]
fn unmatched_command_query_uses_the_generic_empty_state() {
    let mut app = demo_app();
    app.session.command_specs.clear();
    app.composer.input.set_text("/missing");
    let screen = render_app(&app, 80, 20);
    assert!(screen.contains("No matching commands"));
    assert!(!screen.contains("skill"));
    assert_eq!(
        incomplete_command_status(&app.composer.input.text(), &app.session.command_specs),
        Some("No matching commands")
    );
}

#[test]
fn command_submission_feedback_is_generic_for_every_registered_prefix() {
    let specs = vec![CommandSpec {
        name: "custom:deploy".to_string(),
        description: "Deploy the project".to_string(),
        argument_hint: None,
    }];

    assert_eq!(
        incomplete_command_status("/custom:", &specs),
        Some("Choose a command · ↑↓ select · Tab complete")
    );
    assert_eq!(incomplete_command_status("/custom:deploy", &specs), None);
}

#[tokio::test]
async fn pi_hotkeys_theme_preview_and_settings_picker_persist_and_revert_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    let cwd = dir.path().join("project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    let sessions = pi_session::SessionManager::new(
        |_request: pi_session::SessionGenerationRequest| async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider(pi_test_support::ScriptedProviderPlugin::scripted(
                    std::iter::empty::<pi_test_support::ScriptedTurn>(),
                ))
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(pi_session::PreparedSessionGeneration::new(
                runtime,
                pi_session::SessionOptions::default(),
            ))
        },
    );
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(cwd.join("session.jsonl")).unwrap(),
                &cwd,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (project_trust, _) = ProjectTrustService::new(
        &agent_dir,
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    let mut app = App::new(&session, &session.snapshot());
    app.host.agent_dir = Some(agent_dir.clone());
    app.viewport.appearance.set(TerminalAppearance::Dark);
    app.transcript
        .items
        .replace_all(vec![TranscriptItem::Assistant {
            thinking: "Deep internal chain of thought".to_string(),
            text: "Visible final answer".to_string(),
            segments: Vec::new(),
            streaming: false,
            error: None,
        }]);
    app.composer.input.clear();
    app.session.queue = QueueSnapshot::default();

    // 1. Ctrl+T hides thinking blocks and persists hideThinkingBlock: true.
    assert!(render_app(&app, 90, 14).contains("Deep internal chain of thought"));
    {
        let mut ui = KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 10,
        };
        handle_key(
            KeyEvent::new(KeyCode::Char('t'), KeyModifiers::CONTROL),
            &mut app,
            &session,
            &trust_port(project_trust.clone()),
            &sender,
            &mut ui,
        )
        .await;
    }
    assert!(app.transcript.hide_thinking_block);
    let hidden_screen = render_app(&app, 90, 14);
    assert!(!hidden_screen.contains("Deep internal chain of thought"));
    assert!(hidden_screen.contains("Thinking..."));
    let saved = std::fs::read_to_string(agent_dir.join("settings.json")).unwrap();
    assert!(saved.contains("\"hideThinkingBlock\": true"), "{saved}");

    // 2. /theme previews live on Down and reverts on Esc without persisting.
    assert!(activate_bottom_view_for_command(&mut app, "/theme"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Theme));
    let original_theme = app.host.ui_settings.theme_name.clone();
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Down, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(project_trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert_ne!(app.host.ui_settings.theme_name, original_theme);
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(project_trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.active_bottom_view(), None);
    assert_eq!(app.host.ui_settings.theme_name, original_theme);

    // 3. /settings toggles Hide thinking back to false and updates settings.json.
    assert!(activate_bottom_view_for_command(&mut app, "/settings"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Settings));
    // Move to row index 2 (HideThinking: Theme=0, ThinkingLevel=1, HideThinking=2)
    for _ in 0..2 {
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Down, KeyModifiers::NONE),
            &mut app,
            &session,
            &trust_port(project_trust.clone()),
            &sender,
            &mut clipboard,
        )
        .await;
    }
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(project_trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert!(!app.transcript.hide_thinking_block);
    let saved_after = std::fs::read_to_string(agent_dir.join("settings.json")).unwrap();
    assert!(
        !saved_after.contains("\"hideThinkingBlock\": true"),
        "{saved_after}"
    );
}

#[tokio::test]
async fn resume_scanner_handles_multibyte_cjk_at_128_and_256_byte_boundaries() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = std::fs::canonicalize(directory.path()).unwrap();
    let sessions = cwd.join("sessions");
    let current_path = sessions.join("current.jsonl");

    // Test every padding length 0..80 so multi-byte UTF-8 ('吗', 3 bytes) lands directly on
    // both the `message_start + 128` slice boundary and the `256` head slice boundary.
    for pad in 0..80 {
        let candidate_path = sessions.join(format!("cjk-{pad}.jsonl"));
        let opened = pi_session_jsonl::create_jsonl_journal(
            &candidate_path,
            pi_coding::SessionHeaderWorkspaceExt::with_cwd(
                pi_session::SessionHeader::new(format!("cjk-{pad}")),
                &cwd,
            )
            .unwrap(),
            &[],
        )
        .await
        .unwrap();
        let log = pi_session::SessionStore::from_opened(opened, tokio::runtime::Handle::current())
            .unwrap();
        let prefix = "a".repeat(pad);
        let cjk_prompt = format!("{prefix}tui 这部分的功能OK吗？diff信息为啥不在tui中展示呢？");
        log.append_message(Message::system(pi_core::SystemMessage::text(
            format!("{prefix}系统提示词检查吗？"),
            1,
        )))
        .await
        .unwrap();
        log.append_message(Message::user(pi_core::UserMessage::text(&cjk_prompt, 2)))
            .await
            .unwrap();
        drop(log);
        use std::io::Write as _;
        let mut raw = std::fs::OpenOptions::new()
            .append(true)
            .open(&candidate_path)
            .unwrap();
        writeln!(
            raw,
            r#"{{"kind":"entry","id":"lbl-{pad}","seq":3,"timestamp":"2026-01-01T00:00:00Z","type":"label","label":"{prefix}标签内容正常吗？测试256字节切片边界对齐"}}"#
        )
        .unwrap();
    }

    let choices = discover_session_choices(&current_path, &cwd);
    assert_eq!(choices.len(), 80);
    assert!(
        choices
            .iter()
            .all(|choice| choice.first_message.contains("OK吗？"))
    );
}

#[test]
fn light_theme_applies_to_transcript_markdown_even_when_terminal_palette_is_unknown() {
    let mut app = demo_app();
    app.transcript.show_startup_header = false;
    app.transcript
        .items
        .replace_all(vec![TranscriptItem::Assistant {
            thinking: String::new(),
            text: concat!(
                "这条。保留文件里的其他绑定：\n\n",
                "```json\n{\n  \"key\": \"shift+enter\"\n}\n```\n\n",
                "保存后，在 VS Code 的集成终端里试一下。"
            )
            .to_string(),
            segments: Vec::new(),
            streaming: false,
            error: None,
        }]);
    app.composer.input.clear();
    app.session.queue = QueueSnapshot::default();

    // Simulate a terminal (such as macOS Terminal.app) that does not answer OSC 11 or set COLORFGBG.
    let unknown_palette = UiPalette::from_background(None);
    assert_eq!(
        unknown_palette.terminal_appearance,
        TerminalAppearance::Dark
    );

    // 1. Default `system` theme on an unknown terminal must use terminal-default foreground
    //    (`Color::Reset`) and no opaque dark code card so both light and dark profiles stay readable.
    app.set_theme_by_name("system", unknown_palette.terminal_appearance);
    let mut terminal = Terminal::new(TestBackend::new(90, 20)).unwrap();
    terminal
        .draw(|frame| draw(frame, &app, unknown_palette))
        .unwrap();
    let sys_buf = terminal.backend().buffer();
    let (prose_x, prose_y) =
        find_buffer_position(sys_buf, 90, 20, "保").expect("assistant prose rendered");
    let (code_x, code_y) =
        find_buffer_position(sys_buf, 90, 20, "\"shift+enter\"").expect("code block rendered");
    assert_eq!(
        sys_buf[(prose_x, prose_y)].fg,
        Color::Reset,
        "system theme without reported terminal background must use Color::Reset instead of near-white RGB"
    );
    assert_eq!(
        sys_buf[(code_x, code_y)].bg,
        Color::Reset,
        "system theme without reported terminal background must not paint an opaque black code card"
    );

    // 2. Selecting `/theme light` paints its light canvas and code-block surface even when
    //    `unknown_palette.terminal_appearance` is Dark; disabling `themeBackground` restores
    //    transparent `Color::Reset` surfaces.
    app.set_theme_by_name("light", app.viewport.appearance.get());
    let builtin_light = theme::Theme::builtin_light();
    terminal
        .draw(|frame| draw(frame, &app, unknown_palette))
        .unwrap();
    let light_buf = terminal.backend().buffer();
    let (prose_x, prose_y) =
        find_buffer_position(light_buf, 90, 20, "保").expect("assistant prose rendered");
    let (code_x, code_y) =
        find_buffer_position(light_buf, 90, 20, "\"shift+enter\"").expect("code block rendered");
    assert_eq!(
        Some(light_buf[(prose_x, prose_y)].fg),
        builtin_light.fg_color(theme::FgToken::Text),
        "light theme prose must use builtin_light Text color"
    );
    assert_eq!(
        Some(light_buf[(prose_x, prose_y)].bg),
        builtin_light.canvas_bg(),
        "named light theme fills canvas with its pageBg surface when themeBackground is enabled"
    );
    assert_eq!(
        Some(light_buf[(code_x, code_y)].bg),
        builtin_light.code_block_bg(),
        "named light theme fills code block with its code surface when themeBackground is enabled"
    );
    assert_eq!(
        Some(light_buf[(code_x, code_y)].fg),
        builtin_light.fg_color(theme::FgToken::SyntaxString),
        "light theme syntax string must follow Theme::builtin_light"
    );

    // Disabling `theme_background` restores transparent `Color::Reset` canvas & code surfaces.
    app.host.ui_settings.theme_background = false;
    app.host.theme_revision = app.host.theme_revision.wrapping_add(1);
    terminal
        .draw(|frame| draw(frame, &app, unknown_palette))
        .unwrap();
    let transparent_light_buf = terminal.backend().buffer();
    assert_eq!(transparent_light_buf[(prose_x, prose_y)].bg, Color::Reset);
    assert_eq!(transparent_light_buf[(code_x, code_y)].bg, Color::Reset);
    app.host.ui_settings.theme_background = true;
    app.host.theme_revision = app.host.theme_revision.wrapping_add(1);

    // 3. `host::theme("system")` must not overwrite an OSC-11 detected palette, and
    //    switching `/theme dark` -> `/theme system` must restore the detected Light appearance
    //    with transparent `Color::Reset` canvas and code surfaces.
    assert_eq!(extensions::host::theme("system"), None);
    let light_detected = UiPalette::from_background(Some(RgbColor::new(255, 255, 255)));
    let builtin_dark = theme::Theme::builtin_dark();
    app.set_theme_by_name("dark", light_detected.terminal_appearance);
    terminal
        .draw(|frame| draw(frame, &app, light_detected))
        .unwrap();
    let dark_buf = terminal.backend().buffer();
    assert_eq!(
        Some(dark_buf[(code_x, code_y)].fg),
        builtin_dark.fg_color(theme::FgToken::SyntaxString)
    );
    assert_eq!(
        Some(dark_buf[(code_x, code_y)].bg),
        builtin_dark.code_block_bg()
    );

    app.set_theme_by_name("system", light_detected.terminal_appearance);
    terminal
        .draw(|frame| draw(frame, &app, light_detected))
        .unwrap();
    let restored_buf = terminal.backend().buffer();
    let adaptive_light = app.active_theme(light_detected.terminal_appearance);
    assert_eq!(
        Some(restored_buf[(prose_x, prose_y)].fg),
        adaptive_light.fg_color(theme::FgToken::Text)
    );
    assert_eq!(restored_buf[(prose_x, prose_y)].bg, Color::Reset);
    assert_eq!(restored_buf[(code_x, code_y)].bg, Color::Reset);
}

#[tokio::test]
async fn execute_app_action_dispatches_model_thinking_and_tools_actions() {
    let directory = tempfile::tempdir().unwrap();
    let plugin = Arc::new(pi_test_support::ScriptedProviderPlugin::scripted([
        pi_test_support::ScriptedTurn::Text("ok".into()),
    ]));
    let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
        let plugin = plugin.clone();
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider_arc(plugin)
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &directory.path().join("agent"),
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();
    let mut app = App::new(&session, &session.snapshot());

    assert!(!app.transcript.tools_expanded);
    assert!(
        controller::execute_app_action(
            keybindings::AppAction::ToolsExpand,
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut clipboard,
        )
        .await
    );
    assert!(app.transcript.tools_expanded);
    assert_eq!(app.status, "Tool output: expanded");

    assert!(!app.transcript.hide_thinking_block);
    assert!(
        controller::execute_app_action(
            keybindings::AppAction::ThinkingToggle,
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut clipboard,
        )
        .await
    );
    assert!(app.transcript.hide_thinking_block);

    assert!(
        controller::execute_app_action(
            keybindings::AppAction::ModelSelect,
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut clipboard,
        )
        .await
    );
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Model));
    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn keybindings_json_overrides_apply_to_followup_clear_exit_and_interrupt() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::write(
        agent_dir.join("keybindings.json"),
        r#"{
            "app.message.followUp": "ctrl+q",
            "app.clear": "alt+c",
            "app.exit": "alt+q",
            "app.interrupt": "alt+x"
        }"#,
    )
    .unwrap();

    let sessions = pi_session::SessionManager::new(
        |_request: pi_session::SessionGenerationRequest| async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider(pi_test_support::ScriptedProviderPlugin::scripted(
                    std::iter::empty::<pi_test_support::ScriptedTurn>(),
                ))
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(pi_session::PreparedSessionGeneration::new(
                runtime,
                pi_session::SessionOptions::default(),
            ))
        },
    );
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &agent_dir,
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();
    let mut app = App::new(&session, &session.snapshot());
    app.host.keybindings = keybindings::KeybindingsManager::load(Some(&agent_dir));
    app.composer.input.set_text("queued follow up");

    // 1. Custom app.clear (Alt+C) clears the composer; default Ctrl+C must no longer clear it.
    {
        let mut ui = KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 12,
        };
        handle_key(
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::CONTROL),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut ui,
        )
        .await;
    }
    assert_eq!(app.composer.input.text(), "queued follow up");
    {
        let mut ui = KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 12,
        };
        handle_key(
            KeyEvent::new(KeyCode::Char('c'), KeyModifiers::ALT),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut ui,
        )
        .await;
    }
    assert!(
        app.composer.input.is_empty(),
        "custom app.clear should clear composer"
    );

    // 2. Custom app.message.followUp (Ctrl+Q) submits a FollowUp effect.
    app.composer.input.set_text("follow up prompt");
    {
        let mut ui = KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 12,
        };
        handle_key(
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::CONTROL),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut ui,
        )
        .await;
    }
    assert!(
        app.composer.input.is_empty(),
        "custom app.message.followUp (Ctrl+Q) should submit composer"
    );
    let _ = receiver.try_recv();

    // 3. Custom app.interrupt (Alt+X) requests abort.
    app.transcript.awaiting_assistant = true;
    {
        let mut ui = KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 12,
        };
        handle_key(
            KeyEvent::new(KeyCode::Char('x'), KeyModifiers::ALT),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut ui,
        )
        .await;
    }
    assert_eq!(app.status, "Abort requested");

    // 4. Custom app.exit (Alt+Q) quits when editor is empty.
    app.quit = false;
    {
        let mut ui = KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 12,
        };
        handle_key(
            KeyEvent::new(KeyCode::Char('q'), KeyModifiers::ALT),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut ui,
        )
        .await;
    }
    assert!(app.quit, "custom app.exit (Alt+Q) should quit when empty");

    sessions.shutdown().await.unwrap();
}

#[test]
fn wsl_search_ctrl_f_and_custom_scoped_models_save_dispatch_cleanly() {
    let mut app = demo_app();
    app.host.keybindings =
        keybindings::KeybindingsManager::for_platform(keybindings::KeybindingPlatform {
            is_macos: false,
            is_windows: false,
            is_wsl: true,
        });
    assert!(!app.viewport.search.active);
    assert!(controller::handle_search_key(
        KeyEvent::new(KeyCode::Char('f'), KeyModifiers::CONTROL),
        &mut app,
    ));
    assert!(
        app.viewport.search.active,
        "WSL default Ctrl+F should open search"
    );
    assert!(controller::handle_search_key(
        KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        &mut app,
    ));
    assert!(!app.viewport.search.active);
}

#[test]
fn phase5_selectors_support_dynamic_border_search_scope_and_inline_trust() {
    let directory = tempfile::tempdir().unwrap();
    let project = directory.path().join("project");
    std::fs::create_dir_all(project.join(".pi/skills")).unwrap();
    let (service, _) = ProjectTrustService::new(
        &directory.path().join("agent"),
        None,
        true,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();

    // 1. Inline /trust keeps transcript + footer visible and uses DynamicBorder.
    let mut app = demo_app();
    app.modal.trust_prompt = Some(TrustPromptState {
        cwd: project.clone(),
        options: trust_port(service.clone())
            .manual_options(&project)
            .unwrap(),
        selected: 0,
        response: None,
    });
    app.push_bottom_view(BottomPaneView::Trust);
    let areas = ui_areas(Rect::new(0, 0, 100, 24), &app);
    assert!(!areas.transcript.is_empty());
    assert!(!areas.footer.is_empty());
    let trust_screen = render_app(&app, 100, 24);
    assert!(trust_screen.contains("Project trust"));
    assert!(trust_screen.contains("───"));
    assert!(trust_screen.contains("→ "));
    app.pop_bottom_view();
    app.modal.trust_prompt = None;

    // 2. /model scope toggle, fuzzy search, and Model Name detail.
    app.session.model_specs = vec![
        ModelSpec::new(
            "anthropic",
            "claude-sonnet-4",
            "Claude Sonnet 4",
            "anthropic",
        ),
        ModelSpec::new("openai", "gpt-5", "GPT-5", "openai"),
    ];
    app.host.ui_settings.enabled_models = Some(vec!["anthropic/claude-sonnet-4".to_string()]);
    assert!(activate_bottom_view_for_command(&mut app, "/model"));
    app.modal.selector_mut().model_scope_all = false;
    let scoped = render_app(&app, 100, 24);
    assert!(scoped.contains("Scope:"));
    assert!(scoped.contains("anthropic/claude-sonnet-4"));
    assert!(!scoped.contains("openai/gpt-5"));
    app.modal.selector_mut().model_scope_all = true;
    app.modal.selector_mut().query = "gpt".to_string();
    let filtered = render_app(&app, 100, 24);
    assert!(filtered.contains("openai/gpt-5"));
    assert!(filtered.contains("Model Name: GPT-5"));
    assert!(!filtered.contains("anthropic/claude-sonnet-4"));
    app.pop_bottom_view();

    // 3. /settings fuzzy search + 2-column alignment + description row.
    app.modal.selector_mut().reset_transient();
    assert!(activate_bottom_view_for_command(&mut app, "/settings"));
    app.modal.selector_mut().query = "scrollbar".to_string();
    let settings_screen = render_app(&app, 100, 24);
    assert!(settings_screen.contains("Fullscreen scrollbar"));
    assert!(settings_screen.contains("───"));
    app.pop_bottom_view();

    // 4. /tree connectors, folding glyph, filter modes, and label display.
    app.modal.selector_mut().reset_transient();
    app.session.tree_choices = vec![
        SessionEntryChoice {
            id: "u1".to_string(),
            parent_id: None,
            role: "user".to_string(),
            label_tag: Some("checkpoint".to_string()),
            seq: 1,
            is_active_path: true,
            current: false,
            label: "First question".to_string(),
            description: "user".to_string(),
        },
        SessionEntryChoice {
            id: "a1".to_string(),
            parent_id: Some("u1".to_string()),
            role: "assistant".to_string(),
            label_tag: None,
            seq: 2,
            is_active_path: true,
            current: true,
            label: "First answer".to_string(),
            description: "assistant".to_string(),
        },
        SessionEntryChoice {
            id: "a2".to_string(),
            parent_id: Some("u1".to_string()),
            role: "assistant".to_string(),
            label_tag: None,
            seq: 3,
            is_active_path: false,
            current: false,
            label: "Branch answer".to_string(),
            description: "assistant".to_string(),
        },
    ];
    app.push_bottom_view(BottomPaneView::Tree);
    let tree_screen = render_app(&app, 100, 24);
    assert!(tree_screen.contains("[checkpoint]"));
    assert!(tree_screen.contains("First question"));
    assert!(tree_screen.contains("├─") || tree_screen.contains("└─"));
    assert!(tree_screen.contains("Filter:"));
    // Folding root hides its children and shows collapsed ⊞ indicator.
    app.modal
        .selector_mut()
        .tree_folded
        .insert("u1".to_string());
    let folded_screen = render_app(&app, 100, 24);
    assert!(folded_screen.contains("⊞"));
    assert!(!folded_screen.contains("Branch answer"));
    app.pop_bottom_view();
}

#[test]
fn phase5_extension_standard_dialog_mounts_inline_in_editor_with_dynamic_border() {
    let frame = pi_contract::UiSurfaceFrame {
        owner: "ext".into(),
        revision: 1,
        regions: vec![pi_contract::UiRegion {
            id: "dialog".into(),
            placement: pi_contract::UiRegionPlacement::Editor,
            overlay: None,
            root: pi_contract::UiNode::new(
                "dialog",
                pi_contract::UiNodeKind::Panel {
                    title: "Pick target".into(),
                    child: Box::new(pi_contract::UiNode::new(
                        "body",
                        pi_contract::UiNodeKind::Column {
                            gap: 1,
                            children: vec![
                                pi_contract::UiNode::text("description", "Choose an option below"),
                                pi_contract::UiNode::new(
                                    "value",
                                    pi_contract::UiNodeKind::Select {
                                        options: vec!["Alpha".into(), "Beta".into()],
                                        initial_selected: 0,
                                    },
                                ),
                            ],
                        },
                    )),
                },
            ),
        }],
        ..Default::default()
    };

    let mut app = demo_app();
    let (tx, _rx) = tokio::sync::oneshot::channel();
    app.host
        .extension_surface
        .exchange(frame, tx, &pi_contract::UiSurfaceSnapshot::default());
    let screen = render_app(&app, 80, 24);
    assert!(screen.contains("Pick target"));
    assert!(screen.contains("→ Alpha"));
    assert!(screen.contains("───"));
    // Inline editor dialog must not draw a rounded box corner.
    assert!(!screen.contains("╭"));
}

#[tokio::test]
async fn dream_slash_command_supports_completion_help_and_controller_dispatch() {
    use pi_coding::{Config as CodingConfig, ProductSessionFactory};
    use pi_settings::SettingsManager;

    let directory = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let agent_dir = root.join("agent");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::write(
        agent_dir.join("settings.json"),
        r#"{ "features": { "memory": true } }"#,
    )
    .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &agent_dir,
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let mut cfg = CodingConfig::new(root.clone(), agent_dir.clone());
    cfg.offline = true;
    cfg.discover_extensions = false;
    cfg.load_mcp_config = false;
    let sessions = SessionManager::new(ProductSessionFactory::new(
        cfg,
        trust.clone(),
        SettingsManager::new(&agent_dir),
    ));
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(root.join("session.jsonl")).unwrap(),
                &root,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let mut app = App::new(&session, &session.snapshot());

    let suggestions = command_suggestions("/", &app.session.command_specs);
    assert!(
        suggestions.iter().any(|item| item.invocation == "/dream"),
        "/dream must appear in root slash command suggestions via WikiMemoryPlugin"
    );
    let help = builtin_help_text(&app.session.command_specs);
    assert!(
        help.contains("/dream"),
        "/dream must appear in /help output via WikiMemoryPlugin"
    );

    app.composer.input.set_text("/dream dr");
    assert!(completion_panel_visible(&app));
    let sub_suggestions = suggestions_for_app(&app);
    assert_eq!(sub_suggestions.len(), 1);
    assert_eq!(sub_suggestions[0].invocation, "/dream dry-run");

    // Controller `submit_editor` routes `/dream` through generic plugin command dispatch.
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    app.composer.input.set_text("/dream unknown-arg");
    submit_editor(
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
        EffectMode::Submit,
    );
    assert!(app.composer.input.text().is_empty());
    let done = receiver.recv().await.expect("plugin command effect result");
    let err = done
        .status
        .expect_err("invalid /dream argument should surface usage error");
    assert!(err.contains("usage:"), "unexpected error: {err}");

    // Valid `/dream status` executes cleanly through `WikiMemoryPlugin`'s `DreamService`.
    let mut events = session.subscribe_run();
    app.composer.input.set_text("/dream status");
    submit_editor(
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
        EffectMode::Submit,
    );
    let status_done = receiver.recv().await.expect("dream status effect result");
    let status_label = status_done
        .status
        .expect("valid /dream status should succeed");
    assert_eq!(status_label, "Ready");
    let mut saw_wiki_notice = false;
    while let Ok(envelope) = events.events.try_recv() {
        if let AgentSessionEvent::PluginNotice { message, .. } = envelope.event
            && message.contains("Wiki Memory & Dreaming Status")
            && message.contains("Current Wiki:")
        {
            saw_wiki_notice = true;
            break;
        }
    }
    assert!(
        saw_wiki_notice,
        "expected /dream status to emit a PluginNotice containing `Wiki Memory & Dreaming Status`"
    );
}

#[tokio::test]
async fn coding_session_registers_dream_command_via_session_only_trust_and_workspace_preset() {
    use pi_coding::{Config as CodingConfig, ProductSessionFactory};
    use pi_session::PromptOutcome;
    use pi_settings::SettingsManager;

    let directory = tempfile::tempdir().unwrap();
    let root = std::fs::canonicalize(directory.path()).unwrap();
    let agent_dir = root.join("agent");
    let startup_cwd = root.join("startup");
    let switched_cwd = root.join("switched-project");
    std::fs::create_dir_all(&agent_dir).unwrap();
    std::fs::create_dir_all(&startup_cwd).unwrap();
    std::fs::create_dir_all(switched_cwd.join(".pi")).unwrap();
    std::fs::write(
        switched_cwd.join(".pi/settings.json"),
        r#"{ "features": { "memory": true } }"#,
    )
    .unwrap();
    std::fs::write(
        agent_dir.join("workspaces.json"),
        serde_json::json!([
            {
                "name": "switched",
                "primaryRoot": switched_cwd,
                "settings": {
                    "features": { "memory": true }
                }
            }
        ])
        .to_string(),
    )
    .unwrap();

    // Session-only trust (`remember` records trust in memory only without writing `trust.json`).
    let (trusted_service, _) = ProjectTrustService::new(
        &agent_dir,
        None,
        true,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    trusted_service.remember(&switched_cwd, true).unwrap();
    assert!(
        !agent_dir.join("trust.json").exists(),
        "session-only trust must remain in memory without writing trust.json"
    );

    // Case A: Base `Config` points at `startup_cwd`, while session opens at `switched_cwd`.
    // Session-only trust activates `.pi/settings.json` (`features.memory: true`) and registers
    // `WikiMemoryPlugin` with `/dream`.
    let mut base_cfg = CodingConfig::new(startup_cwd.clone(), agent_dir.clone());
    base_cfg.offline = true;
    base_cfg.discover_extensions = false;
    base_cfg.load_mcp_config = false;
    let trusted_sessions = SessionManager::new(ProductSessionFactory::new(
        base_cfg.clone(),
        trusted_service,
        SettingsManager::new(&agent_dir),
    ));
    let trusted_session = trusted_sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(root.join("trusted-session.jsonl")).unwrap(),
                &switched_cwd,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        trusted_session
            .catalog()
            .command_specs()
            .iter()
            .any(|cmd| cmd.name == "dream"),
        "expected session-only trust + switched cwd to register /dream via WikiMemoryPlugin"
    );
    let mut trusted_events = trusted_session.subscribe_run();
    let outcome = trusted_session
        .prompt("/dream status")
        .await
        .expect("/dream status should succeed");
    assert!(matches!(outcome, PromptOutcome::Handled));
    let mut saw_status_notice = false;
    while let Ok(envelope) = trusted_events.events.try_recv() {
        if let AgentSessionEvent::PluginNotice { message, .. } = envelope.event
            && message.contains("Wiki Memory & Dreaming Status")
            && message.contains("Current Wiki:")
        {
            saw_status_notice = true;
            break;
        }
    }
    assert!(
        saw_status_notice,
        "expected /dream status to emit Wiki status notice"
    );

    // Case B: Active workspace preset (`Some("switched")`) activates `workspaces.json` inline
    // `settings.features.memory = true` even when project trust is false.
    let (untrusted_service, _) = ProjectTrustService::new(
        &agent_dir,
        None,
        false,
        pi_settings::DefaultProjectTrust::Never,
    )
    .unwrap();
    let mut preset_cfg = base_cfg.clone();
    preset_cfg.workspace_preset = Some("switched".to_owned());
    let preset_workspace = pi_coding::load_coding_workspace(&preset_cfg).unwrap();
    let preset_sessions = SessionManager::new(ProductSessionFactory::new(
        preset_cfg,
        untrusted_service.clone(),
        SettingsManager::new(&agent_dir),
    ));
    let preset_session = preset_sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_workspace(
                pi_coding::jsonl_session_options(root.join("preset-session.jsonl")).unwrap(),
                &preset_workspace.spec,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        preset_session
            .catalog()
            .command_specs()
            .iter()
            .any(|cmd| cmd.name == "dream"),
        "expected active workspace preset to register /dream via WikiMemoryPlugin"
    );

    // Case C: Untrusted session without workspace preset has `features.memory = false`, so
    // `WikiMemoryPlugin` is not attached and `/dream` must not be registered.
    let disabled_sessions = SessionManager::new(ProductSessionFactory::new(
        base_cfg,
        untrusted_service,
        SettingsManager::new(&agent_dir),
    ));
    let disabled_session = disabled_sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(root.join("disabled-session.jsonl")).unwrap(),
                &switched_cwd,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert!(
        !disabled_session
            .catalog()
            .command_specs()
            .iter()
            .any(|cmd| cmd.name == "dream"),
        "expected /dream to be absent when WikiMemoryPlugin is not enabled"
    );
}

#[tokio::test]
async fn resume_run_cli_mode_and_tui_continue_banner_resume_interrupted_session() {
    use pi_agent::AgentOptions;
    use pi_agent::PiRuntime;
    use pi_contract::{
        Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolSpec, ToolUpdateSink,
    };
    use pi_core::{PluginId, ThinkingLevel, ToolReplay, ToolResult};
    use pi_provider_core::{ProviderPlugin, ProviderRegisterContext};
    use pi_session::{
        InMemorySessionRepository, LaneRecordEntry, MAIN_LANE, NewLaneRecord, OpenSessionOptions,
        OperationIntent, ProvisionedEntry, RepositorySessionFactory, SessionStore, StepKind,
    };
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};

    // 1. CLI `--continue --resume-run --print` parses cleanly, whereas `--continue --print` without
    //    prompt or `--resume-run` refuses to auto-replay.
    let parsed_resume = pi_cli::test_support::Cli::try_parse_pi_from(vec![
        "--continue".to_string(),
        "--resume-run".to_string(),
        "--print".to_string(),
    ])
    .expect("--continue --resume-run --print should parse");
    let resolved_resume = pi_cli::test_support::CliMode::resolve(&parsed_resume, None, true)
        .expect("--continue --resume-run --print should resolve without prompt");
    assert!(matches!(
        resolved_resume,
        pi_cli::test_support::CliMode::Print { .. }
    ));

    let parsed_plain = pi_cli::test_support::Cli::try_parse_pi_from(vec![
        "--continue".to_string(),
        "--print".to_string(),
    ])
    .expect("--continue --print should parse");
    let plain_err = pi_cli::test_support::CliMode::resolve(&parsed_plain, None, true).unwrap_err();
    assert!(plain_err.contains("requires a prompt"));

    // 2. `/continue` appears in slash command autocomplete and `/help`.
    let suggestions = command_suggestions("/cont", &[]);
    assert!(
        suggestions
            .iter()
            .any(|item| item.invocation == "/continue"),
        "expected /continue in slash command suggestions, got: {suggestions:?}"
    );
    assert!(builtin_help_text(&[]).contains("/continue"));

    // 3. TUI renders the pending-recovery banner above the composer and `/continue` resumes safely.
    struct TuiSafeRead(Arc<AtomicUsize>);
    #[async_trait::async_trait]
    impl Tool for TuiSafeRead {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "read".to_string(),
                label: "Read".to_string(),
                description: "Safe read".to_string(),
                parameters: raw_json(json!({"type": "object"})),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: pi_core::ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }
        fn replay_policy(&self) -> ToolReplay {
            ToolReplay::Safe
        }
        async fn execute(
            &self,
            _ctx: ToolContext,
            _id: ToolCallId,
            _params: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(ToolResult::text("readme ok"))
        }
    }
    struct TuiTools(Arc<AtomicUsize>);
    #[pi_contract::plugin]
    impl Plugin for TuiTools {
        fn id(&self) -> PluginId {
            PluginId::new("tui-safe-tools")
        }
        fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            ctx.register_tool(Arc::new(TuiSafeRead(Arc::clone(&self.0))))?;
            Ok(())
        }
    }
    struct TuiModel;
    #[pi_provider_core::provider_plugin]
    impl ProviderPlugin for TuiModel {
        fn id(&self) -> PluginId {
            PluginId::new("tui-model")
        }
        fn register(&self, ctx: &mut ProviderRegisterContext<'_>) -> pi_contract::Result<()> {
            ctx.register_model(ModelSpec::new("scripted", "m1", "M1", "scripted"))?;
            Ok(())
        }
    }

    let log = SessionStore::ephemeral(
        SessionHeader::new("tui-interrupted"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let user_entry: SessionEntry = serde_json::from_value(json!({
        "type": "message",
        "message": {
            "role": "user",
            "content": [{"type": "text", "text": "read README"}],
            "timestamp": 100
        }
    }))
    .unwrap();
    let user_msg = match &user_entry {
        SessionEntry::Message(entry) => entry.message.clone(),
        _ => unreachable!(),
    };
    let user_prov = ProvisionedEntry {
        id: "u1".to_string(),
        entry: Arc::new(user_entry),
    };
    log.append_record(NewLaneRecord {
        id: "run-tui-1".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::OperationStarted {
            source_leaf_id: None,
            intent: OperationIntent::Run {
                original_prompt: vec![user_msg],
                initial_messages: vec![user_prov.clone()],
                system_prompt_override: None,
                resume_data: None,
            },
        }),
    })
    .await
    .unwrap();
    log.append_entry(user_prov, MAIN_LANE).await.unwrap();
    log.append_record(NewLaneRecord {
        id: "step-tui-1".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::StepAttempt {
            run_id: "run-tui-1".to_string(),
            step: StepKind::Assistant,
            attempt: 1,
            result_entry_id: "a1".to_string(),
            compaction_reason: None,
        }),
    })
    .await
    .unwrap();
    let assistant_entry: SessionEntry = serde_json::from_value(json!({
        "type": "message",
        "message": {
            "role": "assistant",
            "content": [{
                "type": "toolCall",
                "id": "call-read-1",
                "name": "read",
                "arguments": {"path": "README.md"}
            }],
            "api": "scripted",
            "provider": "scripted",
            "model": "m1",
            "usage": {
                "input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2,
                "cost": {"input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0}
            },
            "stopReason": "toolUse",
            "timestamp": 103
        }
    }))
    .unwrap();
    log.append_entry(
        ProvisionedEntry {
            id: "a1".to_string(),
            entry: Arc::new(assistant_entry),
        },
        MAIN_LANE,
    )
    .await
    .unwrap();
    log.append_record(NewLaneRecord {
        id: "ts-tui-1".to_string(),
        lane: MAIN_LANE.to_string(),
        record: Arc::new(LaneRecordEntry::ToolStarted {
            run_id: "run-tui-1".to_string(),
            assistant_entry_id: "a1".to_string(),
            tool_index: 0,
            tool_call_id: "call-read-1".to_string(),
            tool_name: "read".to_string(),
            effective_args: raw_json(json!({"path": "README.md"})),
            replay: ToolReplay::Safe,
            result_entry_id: "tr1".to_string(),
        }),
    })
    .await
    .unwrap();

    let read_runs = Arc::new(AtomicUsize::new(0));
    let read_runs_for_factory = Arc::clone(&read_runs);
    let manager = SessionManager::new(RepositorySessionFactory::new(
        InMemorySessionRepository::new(),
        move |_req: SessionGenerationRequest| {
            let read_runs = Arc::clone(&read_runs_for_factory);
            async move {
                let runtime = PiRuntime::builder()
                    .provider(ScriptedProviderPlugin::scripted([
                        ScriptedTurn::Text("TUI continued cleanly".to_string()),
                        ScriptedTurn::WaitForAbort,
                        ScriptedTurn::Text("TUI continued after manual stop".to_string()),
                    ]))
                    .provider(TuiModel)
                    .plugin(TuiTools(read_runs))
                    .agent_options(AgentOptions {
                        provider_id: "scripted".into(),
                        model_id: "m1".into(),
                        thinking_level: ThinkingLevel::Off,
                        active_tools: vec!["read".to_string()],
                        ..AgentOptions::default()
                    })
                    .build()?;
                Ok(PreparedSessionGeneration::new(
                    runtime,
                    SessionOptions::default(),
                ))
            }
        },
    ));
    let session = manager
        .open_session(
            pi_session::SessionSource::Store(log),
            OpenSessionOptions::default(),
        )
        .await
        .unwrap();
    let mut app = App::new(&session, &session.snapshot());
    let screen = render_app(&app, 100, 24);
    assert!(
        screen.contains("/continue") && screen.contains("read"),
        "expected pending-recovery banner above composer mentioning /continue and read, got:\n{screen}"
    );
    assert_eq!(read_runs.load(Ordering::SeqCst), 0);

    let status = run_effect(&session, "/continue", EffectMode::Submit)
        .await
        .expect("/continue should succeed");
    assert!(!status.is_empty());
    assert_eq!(read_runs.load(Ordering::SeqCst), 1);

    app.sync_snapshot(&session.snapshot());
    let screen_after = render_app(&app, 100, 24);
    assert!(
        !screen_after.contains("/continue to resume"),
        "pending-recovery banner should clear after /continue completes:\n{screen_after}"
    );

    // 4. Manual Esc/abort (`session.abort()`) settles the turn as Stopped (`pending_recovery == None`),
    //    and `/continue` resumes the manually stopped turn in place.
    let mut sub = session.subscribe_run().events;
    let manual_prompt = tokio::spawn({
        let sess = session.clone();
        async move { run_effect(&sess, "follow up question", EffectMode::Submit).await }
    });
    loop {
        let ev = sub.recv().await.unwrap();
        if matches!(
            ev.event,
            AgentSessionEvent::Agent(ref inner) if matches!(inner.as_ref(), AgentEvent::TurnStart)
        ) {
            break;
        }
    }
    tokio::task::yield_now().await;
    session.abort();
    let stopped_status = manual_prompt
        .await
        .unwrap()
        .expect("aborted prompt settles");
    assert_eq!(stopped_status, "Stopped");
    assert!(session.pending_recovery().is_none());
    assert!(session.can_continue_stopped());

    let manual_continue_status = run_effect(&session, "/continue", EffectMode::Submit)
        .await
        .expect("/continue after manual stop should succeed");
    assert_eq!(manual_continue_status, "Ready");
    assert!(!session.can_continue_stopped());
    assert_eq!(
        run_effect(&session, "/continue", EffectMode::Submit)
            .await
            .unwrap(),
        "No interrupted run to continue"
    );
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn tui_pause_and_continue_banner_round_trip() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pi_agent::AgentOptions;
    use pi_contract::{
        Plugin, RegisterContext, Tool, ToolContext, ToolError, ToolResult, ToolSpec, ToolUpdateSink,
    };
    use pi_core::{PluginId, ToolCall, ToolCallId, ToolExecutionMode};
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let runs = Arc::new(AtomicUsize::new(0));

    struct PauseableTuiTool {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        runs: Arc<AtomicUsize>,
    }

    #[async_trait::async_trait]
    impl Tool for PauseableTuiTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "pause_check".to_string(),
                label: "Pause Check".to_string(),
                description: "Gated tool for TUI /pause testing".to_string(),
                parameters: Arc::from(
                    serde_json::value::RawValue::from_string(r#"{"type":"object"}"#.to_string())
                        .unwrap(),
                ),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Sequential,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            context: ToolContext,
            _tool_call_id: ToolCallId,
            _params: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.runs.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_waiters();
            self.release.notified().await;
            assert!(!context.signal().is_aborted());
            Ok(ToolResult::text("step-complete"))
        }
    }

    struct PauseableTuiPlugin {
        entered: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
        runs: Arc<AtomicUsize>,
    }

    #[pi_contract::plugin]
    impl Plugin for PauseableTuiPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("tui-pause-test-plugin")
        }
        fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_contract::Result<()> {
            ctx.register_tool(Arc::new(PauseableTuiTool {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
                runs: Arc::clone(&self.runs),
            }))
        }
    }

    let _directory = tempfile::tempdir().unwrap();
    let entered_factory = Arc::clone(&entered);
    let release_factory = Arc::clone(&release);
    let runs_factory = Arc::clone(&runs);
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let entered = Arc::clone(&entered_factory);
        let release = Arc::clone(&release_factory);
        let runs = Arc::clone(&runs_factory);
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted([
                    ScriptedTurn::ToolCalls(vec![ToolCall::new(
                        "call-tui-pause-1",
                        "pause_check",
                        Arc::from(
                            serde_json::value::RawValue::from_string("{}".to_string()).unwrap(),
                        ),
                    )]),
                    ScriptedTurn::Text("resumed after TUI pause".to_string()),
                ]))
                .plugin(PauseableTuiPlugin {
                    entered,
                    release,
                    runs,
                })
                .agent_options(AgentOptions {
                    provider_id: "scripted".into(),
                    model_id: "test".into(),
                    active_tools: vec!["pause_check".to_string()],
                    ..AgentOptions::default()
                })
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    let session = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let entered_wait = entered.notified();
    let prompt_task = tokio::spawn({
        let sess = session.clone();
        async move { run_effect(&sess, "run pauseable step", EffectMode::Submit).await }
    });
    entered_wait.await;

    let pause_status = run_effect(&session, "/pause Reviewing diff", EffectMode::Submit)
        .await
        .expect("/pause should succeed");
    assert_eq!(pause_status, "Pausing after current step...");
    assert!(session.is_suspending());

    release.notify_waiters();
    let settled_status = prompt_task.await.unwrap().expect("paused run settles");
    assert_eq!(settled_status, "Suspended");
    assert!(session.can_continue_suspended());
    assert_eq!(
        session.suspended_reason().map(|r| r.summary),
        Some("Reviewing diff".to_string())
    );

    let snapshot = session.snapshot();
    let app = App::new(&session, &snapshot);
    let screen = render_app(&app, 100, 24);
    assert!(
        screen.contains("Paused: Reviewing diff") && screen.contains("/continue"),
        "expected paused banner above composer, got:\n{screen}"
    );

    let resume_status = run_effect(&session, "/continue", EffectMode::Submit)
        .await
        .expect("/continue should resume paused run");
    assert_eq!(resume_status, "Ready");
    assert!(!session.can_continue_suspended());
    assert_eq!(runs.load(Ordering::SeqCst), 1);

    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn settings_to_theme_push_and_pop_preserves_settings_selection_scroll_and_query() {
    let directory = tempfile::tempdir().unwrap();
    let plugin = Arc::new(pi_test_support::ScriptedProviderPlugin::scripted(
        std::iter::empty(),
    ));
    let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
        let plugin = plugin.clone();
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider_arc(plugin)
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &directory.path().join("agent"),
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    let mut app = demo_app();
    assert!(activate_bottom_view_for_command(&mut app, "/settings"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Settings));

    // Filter settings down to rows matching "th" ("Theme" and "Thinking level") and pick row 0.
    for ch in ['t', 'h'] {
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut clipboard,
        )
        .await;
    }
    assert_eq!(app.modal.selector().query, "th");
    // Move down to row 1 (Thinking level) and simulate a non-zero scroll offset on Settings.
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Down, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    let saved_selection = app.modal.selection().borrow().selected();
    assert_eq!(saved_selection, Some(1));

    // Press Enter on Thinking level -> pushes nested Thinking picker without wiping Settings.
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Thinking));
    assert!(app.modal.selector().query.is_empty());

    // Press Esc -> pops Thinking picker and restores Settings's exact query & selection!
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Settings));
    assert_eq!(app.modal.selector().query, "th");
    assert_eq!(app.modal.selection().borrow().selected(), Some(1));
}

#[tokio::test]
async fn picker_selection_dispatches_without_clobbering_composer_draft_or_history() {
    let directory = tempfile::tempdir().unwrap();
    let plugin = Arc::new(pi_test_support::ScriptedProviderPlugin::scripted(
        std::iter::empty(),
    ));
    let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
        let plugin = plugin.clone();
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider_arc(plugin)
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &directory.path().join("agent"),
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    let mut app = demo_app();
    app.session.model_specs = vec![ModelSpec::new("openai", "gpt-5", "GPT-5", "openai")];
    app.composer.input.set_text("unfinished user prompt");
    app.composer.history.entries.clear();

    assert!(activate_bottom_view_for_command(&mut app, "/model"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Model));

    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;

    assert_eq!(app.active_bottom_view(), None);
    assert_eq!(app.composer.input.text(), "unfinished user prompt");
    assert!(
        app.composer.history.entries.is_empty(),
        "picker selection must not pollute composer input history"
    );
    let _ = receiver
        .recv()
        .await
        .expect("model switch effect dispatched");
}

#[tokio::test]
async fn theme_command_and_picker_support_builtin_presets_pairs_and_description_filter() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    std::fs::create_dir_all(&agent_dir).unwrap();
    let plugin = Arc::new(pi_test_support::ScriptedProviderPlugin::scripted(
        std::iter::empty(),
    ));
    let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
        let plugin = plugin.clone();
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider_arc(plugin)
                .agent_options(pi_agent::AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    ..pi_agent::AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("test".into()))
                .build()?;
            Ok(PreparedSessionGeneration::new(
                runtime,
                SessionOptions::default(),
            ))
        }
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(directory.path().join("session.jsonl")).unwrap(),
                directory.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (trust, _) = ProjectTrustService::new(
        &agent_dir,
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();

    let mut app = demo_app();
    app.host.agent_dir = Some(agent_dir);
    app.viewport.appearance.set(TerminalAppearance::Dark);
    app.refresh_available_themes();

    // 1. Direct `/theme <builtin>` switches and persists canonical preset name.
    app.composer.input.set_text("/theme vesper");
    submit_editor(
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
        EffectMode::Submit,
    );
    assert_eq!(app.host.ui_settings.theme_name, "vesper");
    assert_eq!(app.status, "Theme: vesper");
    assert_eq!(app.active_theme(TerminalAppearance::Dark).name, "vesper");

    // 2. `/theme <light>/<dark>` auto-pair resolves according to terminal appearance.
    app.composer.input.set_text("/theme paper-light/vesper");
    submit_editor(
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
        EffectMode::Submit,
    );
    assert_eq!(app.host.ui_settings.theme_name, "paper-light/vesper");
    assert_eq!(app.active_theme(TerminalAppearance::Dark).name, "vesper");
    app.on_terminal_colors_changed(
        pi_tui_runtime::system_theme::TerminalColors::default(),
        TerminalAppearance::Light,
    );
    assert_eq!(
        app.active_theme(TerminalAppearance::Light).name,
        "paper-light"
    );

    // 3. Invalid pair is rejected without overwriting the active theme.
    app.composer
        .input
        .set_text("/theme paper-light/nonexistent-theme");
    submit_editor(
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
        EffectMode::Submit,
    );
    assert_eq!(app.status, "Unknown theme: paper-light/nonexistent-theme");
    assert_eq!(app.host.ui_settings.theme_name, "paper-light/vesper");

    // 4. `/theme` picker orders matching-appearance presets directly after `system`.
    app.set_theme_by_name("system", TerminalAppearance::Dark);
    app.viewport.appearance.set(TerminalAppearance::Dark);
    assert!(activate_bottom_view_for_command(&mut app, "/theme"));
    assert_eq!(app.active_bottom_view(), Some(BottomPaneView::Theme));
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Down, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(
        app.host.ui_settings.theme_name, "vesper",
        "dark terminal should list curated dark presets before light presets"
    );
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Esc, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;

    app.viewport.appearance.set(TerminalAppearance::Light);
    assert!(activate_bottom_view_for_command(&mut app, "/theme"));
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Down, KeyModifiers::NONE),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(
        app.host.ui_settings.theme_name, "paper-light",
        "light terminal should list light presets directly after system"
    );

    // 5. `/theme` picker filters by preset description (e.g. "amber") and shows preset summary.
    for ch in "amber".chars() {
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE),
            &mut app,
            &session,
            &trust_port(trust.clone()),
            &sender,
            &mut clipboard,
        )
        .await;
    }
    let backend = TestBackend::new(90, 20);
    let mut terminal = Terminal::new(backend).unwrap();
    terminal
        .draw(|frame| draw(frame, &app, UiPalette::from_background(None)))
        .unwrap();
    let buf = terminal.backend().buffer();
    assert!(
        find_buffer_position(buf, 90, 20, "vesper").is_some(),
        "expected amber filter to match vesper preset"
    );
    assert!(
        find_buffer_position(buf, 90, 20, "tokyo-night").is_none(),
        "expected amber filter to exclude tokyo-night"
    );
}

#[test]
fn named_theme_paints_canvas_and_tidy_code_surfaces_and_respects_theme_background_toggle() {
    use pi_plugin_tidy::{TidyCollapseTurns, TidyConfig, TidyPlugin};

    let mut app = demo_app();
    let tidy = TidyPlugin::new(TidyConfig {
        enabled: true,
        collapse_turns: TidyCollapseTurns::Off,
        ..TidyConfig::default()
    });
    let mut builder = pi_tui_sdk::TuiRegistryBuilder::new();
    builder
        .register_plugin(
            pi_core::PluginId::new("tidy"),
            &tidy,
            pi_tui_sdk::TuiOverlayLauncher::unavailable(),
        )
        .expect("register tidy plugin");
    app.transcript.show_startup_header = false;
    app.host.tui_registry = Arc::new(builder.freeze());
    app.transcript.items.replace_all(vec![
        TranscriptItem::User("show code".into()),
        TranscriptItem::Assistant {
            thinking: String::new(),
            text: "Use `cargo test`:\n\n```rust\nfn main() {}\n```".into(),
            segments: Vec::new(),
            streaming: false,
            error: None,
        },
    ]);

    let dark_palette = UiPalette::from_background(Some(RgbColor::new(12, 12, 12)));
    let mut terminal = Terminal::new(TestBackend::new(80, 18)).unwrap();

    // Named dark theme (`vesper`) paints canvas, tidy code-block surface, and inline-code capsule.
    app.set_theme_by_name("vesper", TerminalAppearance::Dark);
    let vesper = app.active_theme(TerminalAppearance::Dark);
    terminal
        .draw(|frame| draw(frame, &app, dark_palette))
        .unwrap();
    let buf = terminal.backend().buffer();
    let (inline_x, inline_y) =
        find_buffer_position(buf, 80, 18, "cargo test").expect("inline code rendered");
    let (code_x, code_y) =
        find_buffer_position(buf, 80, 18, "fn main").expect("tidy code block rendered");
    assert_eq!(Some(buf[(0, 0)].bg), vesper.canvas_bg());
    assert_eq!(Some(buf[(inline_x, inline_y)].bg), vesper.inline_code_bg());
    assert_eq!(Some(buf[(code_x, code_y)].bg), vesper.code_block_bg());

    // Named light theme (`paper-light`) stays fully legible even on a dark terminal.
    app.set_theme_by_name("paper-light", TerminalAppearance::Dark);
    let paper = app.active_theme(TerminalAppearance::Dark);
    terminal
        .draw(|frame| draw(frame, &app, dark_palette))
        .unwrap();
    let light_buf = terminal.backend().buffer();
    assert_eq!(Some(light_buf[(0, 0)].bg), paper.canvas_bg());
    assert_eq!(
        Some(light_buf[(0, 0)].fg),
        paper.fg_color(theme::FgToken::Text)
    );
    assert_eq!(
        Some(light_buf[(inline_x, inline_y)].bg),
        paper.inline_code_bg()
    );
    assert_eq!(Some(light_buf[(code_x, code_y)].bg), paper.code_block_bg());

    // Disabling `themeBackground` returns canvas, tidy code blocks, and inline code to Reset.
    app.host.ui_settings.theme_background = false;
    app.host.theme_revision = app.host.theme_revision.wrapping_add(1);
    terminal
        .draw(|frame| draw(frame, &app, dark_palette))
        .unwrap();
    let reset_buf = terminal.backend().buffer();
    assert_eq!(reset_buf[(0, 0)].bg, Color::Reset);
    assert_eq!(reset_buf[(inline_x, inline_y)].bg, Color::Reset);
    assert_eq!(reset_buf[(code_x, code_y)].bg, Color::Reset);
}

#[test]
fn cache_miss_and_warming_notices_respect_notice_settings_and_coalesce() {
    let mut app = demo_app();
    app.session.provider = "anthropic".to_string();
    app.session.model = "claude-sonnet-4-6".to_string();
    let mut model = pi_core::ModelSpec::new(
        "anthropic",
        "claude-sonnet-4-6",
        "Claude Sonnet 4.6",
        "anthropic-messages",
    );
    model.cost.cache_read = 0.30;
    app.session.model_specs = vec![model];

    let assistant_record = |id: &str, seq: u64, ts: i64, cache_read: u64, cache_write: u64| {
        let msg = pi_core::AssistantMessage {
            content: Vec::new(),
            api: "anthropic-messages".to_string(),
            provider: pi_core::ProviderId::new("anthropic"),
            model: pi_core::ModelId::new("claude-sonnet-4-6"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: pi_core::Usage {
                input: 0,
                output: 10,
                cache_read,
                cache_write,
                total_tokens: 10 + cache_read + cache_write,
                cost: pi_core::UsageCost {
                    cache_read: cache_read as f64 * 0.30 / 1_000_000.0,
                    cache_write: cache_write as f64 * 3.75 / 1_000_000.0,
                    total: (cache_read as f64 * 0.30 + cache_write as f64 * 3.75) / 1_000_000.0,
                    ..pi_core::UsageCost::default()
                },
                ..pi_core::Usage::default()
            },
            stop_reason: pi_core::StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            timestamp_ms: ts,
        };
        Arc::new(pi_session::SessionRecord {
            id: id.to_string(),
            parent_id: None,
            timestamp_ms: ts,
            seq,
            entry: Arc::new(pi_session::SessionEntry::Message(
                pi_session::MessageEntry {
                    message: pi_session::AgentMessage::from_message(pi_core::Message::Assistant(
                        Arc::new(msg),
                    ))
                    .unwrap(),
                    terminate: false,
                },
            )),
            raw: None,
        })
    };

    // Notices default to off: neither cache miss nor warm events emit transcript notices.
    assert!(!app.host.ui_settings.notices.cache_misses);
    assert!(!app.host.ui_settings.notices.cache_warming);
    app.apply_session_event(AgentSessionEvent::EntryAppended {
        entry: assistant_record("e1", 1, 10_000, 0, 50_000),
        origin: pi_session::EntryAppendOrigin::Agent,
    });
    app.apply_session_event(AgentSessionEvent::EntryAppended {
        entry: assistant_record("e2", 2, 400_000, 0, 51_000),
        origin: pi_session::EntryAppendOrigin::Agent,
    });
    app.apply_session_event(AgentSessionEvent::CacheWarmed {
        usage: pi_core::Usage {
            cache_read: 51_000,
            output: 1,
            total_tokens: 51_001,
            cost: pi_core::UsageCost {
                total: 0.05,
                ..pi_core::UsageCost::default()
            },
            ..pi_core::Usage::default()
        },
        note: None,
    });
    assert!(
        !app.transcript
            .items
            .iter()
            .any(|item| matches!(item, TranscriptItem::Notice(_)))
    );

    // Enabling notices surfaces significant cache misses and coalesces consecutive warm notices.
    app.host.ui_settings.notices.cache_misses = true;
    app.host.ui_settings.notices.cache_warming = true;
    app.apply_session_event(AgentSessionEvent::EntryAppended {
        entry: assistant_record("e3", 3, 900_000, 0, 52_000),
        origin: pi_session::EntryAppendOrigin::Agent,
    });
    let miss_notice = app
        .transcript
        .items
        .iter()
        .find_map(|item| match item {
            TranscriptItem::Notice(text) => Some(text.as_str()),
            _ => None,
        })
        .expect("expected cache miss notice");
    assert!(miss_notice.contains("Cache miss"), "{miss_notice}");
    assert!(
        miss_notice.contains("51.0k tokens re-billed"),
        "{miss_notice}"
    );

    app.apply_session_event(AgentSessionEvent::CacheWarmed {
        usage: pi_core::Usage {
            cache_read: 52_000,
            output: 1,
            total_tokens: 52_001,
            cost: pi_core::UsageCost {
                total: 0.05,
                ..pi_core::UsageCost::default()
            },
            ..pi_core::Usage::default()
        },
        note: None,
    });
    app.apply_session_event(AgentSessionEvent::CacheWarmed {
        usage: pi_core::Usage {
            cache_read: 52_000,
            output: 1,
            total_tokens: 52_001,
            cost: pi_core::UsageCost {
                total: 0.05,
                ..pi_core::UsageCost::default()
            },
            ..pi_core::Usage::default()
        },
        note: None,
    });
    let warm_notices: Vec<&str> = app
        .transcript
        .items
        .iter()
        .filter_map(|item| match item {
            TranscriptItem::Notice(text) if text.starts_with("Cache warmed") => Some(text.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(warm_notices, vec!["Cache warmed: $0.100"]);
}

#[tokio::test]
async fn session_command_reports_cache_warming_status() {
    let dir = tempfile::tempdir().unwrap();
    let sessions = SessionManager::new(|_request: SessionGenerationRequest| async move {
        let pi_runtime = pi_agent::PiRuntime::builder()
            .provider(NoopOpenAiCompatiblePlugin)
            .agent_options(pi_agent::AgentOptions {
                provider_id: ProviderId::new("openai-compatible"),
                ..pi_agent::AgentOptions::default()
            })
            .system_prompt(pi_agent::SystemPrompt::Final("test".to_string()))
            .build()?;
        Ok(PreparedSessionGeneration::new(
            pi_runtime,
            SessionOptions::default().cache_warming(pi_session::CacheWarmingMode::Idle),
        ))
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(dir.path().join("session.jsonl")).unwrap(),
                dir.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let info = run_effect(&session, "/session".to_string(), EffectMode::Submit)
        .await
        .unwrap();
    assert!(info.contains("Session Info"), "{info}");
    assert!(info.contains("Cache warming: idle (Inactive"), "{info}");
    sessions.shutdown().await.unwrap();
}

#[tokio::test]
async fn bottom_pane_inputs_support_option_and_command_backspace() {
    let dir = tempfile::tempdir().unwrap();
    let agent_dir = dir.path().join("agent");
    std::fs::create_dir_all(&agent_dir).unwrap();
    let sessions = SessionManager::new(|_request: SessionGenerationRequest| async move {
        let pi_runtime = pi_agent::PiRuntime::builder()
            .provider(NoopOpenAiCompatiblePlugin)
            .agent_options(pi_agent::AgentOptions {
                provider_id: ProviderId::new("openai-compatible"),
                ..pi_agent::AgentOptions::default()
            })
            .system_prompt(pi_agent::SystemPrompt::Final("test".to_string()))
            .build()?;
        Ok(PreparedSessionGeneration::new(
            pi_runtime,
            SessionOptions::default(),
        ))
    });
    let session = sessions
        .create_session(
            pi_coding::CreateSessionOptionsWorkspaceExt::with_cwd(
                pi_coding::jsonl_session_options(dir.path().join("session.jsonl")).unwrap(),
                dir.path(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    let (project_trust, _) = ProjectTrustService::new(
        &agent_dir,
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let trust = trust_port(project_trust);
    let (sender, _rx) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();
    let mut app = demo_app();

    // 1. Generic selector search supports Option+Backspace (delete word) and Command+Backspace (clear).
    assert!(activate_bottom_view_for_command(&mut app, "/theme"));
    for ch in "paper light dark".chars() {
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE),
            &mut app,
            &session,
            &trust,
            &sender,
            &mut clipboard,
        )
        .await;
    }
    assert_eq!(app.modal.selector().query, "paper light dark");

    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.modal.selector().query, "paper light ");

    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::SUPER),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.modal.selector().query, "");

    // 2. Inline `/resume` rename draft supports Option+Backspace and Command+Backspace.
    app.pop_bottom_view();
    assert!(activate_bottom_view_for_command(&mut app, "/resume"));
    app.modal.selector_mut().resume_renaming = Some((
        std::path::PathBuf::from("/tmp/session.jsonl"),
        "alpha beta gamma".to_string(),
    ));
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(
        app.modal
            .selector()
            .resume_renaming
            .as_ref()
            .map(|(_, draft)| draft.as_str()),
        Some("alpha beta ")
    );
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::SUPER),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(
        app.modal
            .selector()
            .resume_renaming
            .as_ref()
            .map(|(_, draft)| draft.as_str()),
        Some("")
    );

    // 3. `/tree` view keeps Ctrl+U as the UserOnly filter shortcut while supporting
    //    Option+Backspace and Command+Backspace on its search query.
    app.modal.selector_mut().resume_renaming = None;
    app.pop_bottom_view();
    app.push_bottom_view(BottomPaneView::Tree);
    for ch in "one/two".chars() {
        handle_bottom_pane_view_key(
            KeyEvent::new(KeyCode::Char(ch), KeyModifiers::NONE),
            &mut app,
            &session,
            &trust,
            &sender,
            &mut clipboard,
        )
        .await;
    }
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(
        app.modal.selector().tree_filter,
        pi_settings::TreeFilterModeSetting::UserOnly
    );
    assert_eq!(app.modal.selector().query, "one/two");

    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.modal.selector().query, "one/");
    handle_bottom_pane_view_key(
        KeyEvent::new(KeyCode::Backspace, KeyModifiers::SUPER),
        &mut app,
        &session,
        &trust,
        &sender,
        &mut clipboard,
    )
    .await;
    assert_eq!(app.modal.selector().query, "");

    sessions.shutdown().await.unwrap();
}
