use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

struct DetachProbeTool {
    started: Arc<Notify>,
    detached: Arc<AtomicBool>,
    aborted: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl pi_contract::Tool for DetachProbeTool {
    fn spec(&self) -> pi_core::ToolSpec {
        pi_core::ToolSpec {
            name: "detach_probe".to_string(),
            label: "Detach Probe".to_string(),
            description: "Waits until detached or aborted.".to_string(),
            parameters: raw_json(serde_json::json!({
                "type": "object",
                "properties": {}
            })),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: pi_core::ToolExecutionMode::Sequential,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }
    }

    async fn execute(
        &self,
        context: pi_contract::ToolContext,
        _tool_call_id: ToolCallId,
        _args: Arc<serde_json::value::RawValue>,
        _updates: pi_contract::ToolUpdateSink,
    ) -> Result<pi_core::ToolResult, pi_contract::ToolError> {
        self.started.notify_one();
        tokio::select! {
            _ = context.detach_signal().wait() => {
                context.detach_signal().acknowledge_detached();
                self.detached.store(true, Ordering::SeqCst);
                Ok(pi_core::ToolResult::text("detached to bg-1"))
            }
            _ = context.signal().wait() => {
                self.aborted.store(true, Ordering::SeqCst);
                Err(pi_contract::ToolError::Aborted)
            }
        }
    }
}

struct DetachProbePlugin {
    started: Arc<Notify>,
    detached: Arc<AtomicBool>,
    aborted: Arc<AtomicBool>,
}

#[pi_contract::plugin]
impl pi_contract::Plugin for DetachProbePlugin {
    fn id(&self) -> pi_core::PluginId {
        pi_core::PluginId::new("detach-probe-test")
    }

    fn register(&self, ctx: &mut pi_contract::RegisterContext<'_>) -> pi_contract::Result<()> {
        ctx.register_tool(Arc::new(DetachProbeTool {
            started: Arc::clone(&self.started),
            detached: Arc::clone(&self.detached),
            aborted: Arc::clone(&self.aborted),
        }))?;
        Ok(())
    }
}

#[tokio::test]
async fn background_task_ctrl_b_detaches_without_clearing_queued_steering_or_aborting() {
    let directory = tempfile::tempdir().unwrap();
    let started = Arc::new(Notify::new());
    let detached = Arc::new(AtomicBool::new(false));
    let aborted = Arc::new(AtomicBool::new(false));

    let provider = Arc::new(pi_test_support::ScriptedProviderPlugin::scripted([
        pi_test_support::ScriptedTurn::ToolCalls(vec![pi_core::ToolCall {
            id: ToolCallId::new("call-probe-1"),
            name: "detach_probe".to_string(),
            arguments: raw_json(serde_json::json!({})),
            namespace: None,
            thought_signature: None,
        }]),
        pi_test_support::ScriptedTurn::Text("answered steering".into()),
    ]));

    let started_for_plugin = Arc::clone(&started);
    let detached_for_plugin = Arc::clone(&detached);
    let aborted_for_plugin = Arc::clone(&aborted);
    let sessions = SessionManager::new(move |_request: SessionGenerationRequest| {
        let provider = Arc::clone(&provider);
        let started = Arc::clone(&started_for_plugin);
        let detached = Arc::clone(&detached_for_plugin);
        let aborted = Arc::clone(&aborted_for_plugin);
        async move {
            let runtime = pi_agent::PiRuntime::builder()
                .provider_arc(provider)
                .plugin(DetachProbePlugin {
                    started,
                    detached,
                    aborted,
                })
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

    // When idle, Ctrl+B reports no backgroundable task.
    controller::handle_key(
        KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 20,
        },
    )
    .await;
    assert_eq!(app.status, "No backgroundable task running");

    // Start a blocking tool run and queue steering.
    let prompt_session = session.clone();
    let prompt_task = tokio::spawn(async move {
        prompt_session
            .prompt(SessionInput::from("run probe"))
            .await
            .unwrap()
    });
    started.notified().await;

    session.steer("进度如何了").await.unwrap();
    app.session.is_running = true;
    app.session.queue = QueueSnapshot {
        steering: vec!["进度如何了".to_string()],
        ..QueueSnapshot::default()
    };

    // Press Ctrl+B: detaches running tool without aborting or clearing queued steering.
    controller::handle_key(
        KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 20,
        },
    )
    .await;
    assert_eq!(app.status, "Moving active task to background...");
    assert_eq!(app.session.queue.steering, vec!["进度如何了"]);

    let outcome = tokio::time::timeout(Duration::from_secs(5), prompt_task)
        .await
        .expect("prompt should finish after Ctrl+B detach")
        .unwrap();
    let pi_session::PromptOutcome::Agent(agent_outcome) = outcome else {
        panic!("expected agent prompt outcome");
    };
    assert!(detached.load(Ordering::SeqCst));
    assert!(!aborted.load(Ordering::SeqCst));
    assert!(
        agent_outcome.final_context.messages.iter().any(|msg| {
            matches!(
                msg,
                Message::User(u)
                    if u.content.iter().any(|block| matches!(block, ContentBlock::Text(t) if t.text == "进度如何了"))
            )
        }),
        "queued steering should drain right after Ctrl+B detach"
    );
}

#[test]
fn background_task_queued_steer_panel_shows_ctrl_b_hint_while_running() {
    let mut app = demo_app();
    app.host.keybindings =
        keybindings::KeybindingsManager::for_platform(keybindings::KeybindingPlatform {
            is_macos: true,
            is_windows: false,
            is_wsl: false,
        });
    app.composer.input.clear();
    app.session.is_running = true;
    app.session.queue = QueueSnapshot {
        steering: vec!["进度如何了".to_string()],
        ..QueueSnapshot::default()
    };

    let running_screen = render_app(&app, 110, 24);
    assert!(
        running_screen.contains("Option+Up to edit all queued messages"),
        "expected dequeue hint in running screen:\n{running_screen}"
    );
    assert!(
        running_screen.contains("Ctrl+B to background running task"),
        "expected Ctrl+B hint while steering is queued during an active run:\n{running_screen}"
    );

    // When idle (not running), omit the Ctrl+B backgrounding hint.
    app.session.is_running = false;
    let idle_screen = render_app(&app, 110, 24);
    assert!(
        !idle_screen.contains("Ctrl+B to background running task"),
        "should not show Ctrl+B hint when session is idle:\n{idle_screen}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn ctrl_b_backgrounds_blocking_bash_and_unblocks_queued_steer() {
    use pi_agent::AgentOptions;
    use pi_coding::CreateSessionOptionsWorkspaceExt;
    use pi_coding_tools::bash::{
        BackgroundTaskRegistry, BackgroundTasksPlugin, BashToolOptions, ConfiguredBashPlugin,
    };
    use pi_contract::{ActivityStatus, PluginContext, PresentationMode};
    use pi_core::ToolCall;
    use pi_session::{
        PiPluginContext, PluginContextBinding, SessionError, SessionGenerationFactory,
    };
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

    struct TestModelCatalogPlugin;

    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for TestModelCatalogPlugin {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("bg-e2e-model-catalog")
        }

        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            context.register_model(ModelSpec::new("scripted", "test", "Test", "scripted"))
        }
    }

    #[derive(Clone)]
    struct BackgroundBashFactory {
        sessions_root: PathBuf,
        binding: PluginContextBinding,
        registry: Arc<BackgroundTaskRegistry>,
        provider: Arc<ScriptedProviderPlugin>,
    }

    #[async_trait::async_trait]
    impl SessionGenerationFactory for BackgroundBashFactory {
        fn session_repository(&self) -> Option<Arc<dyn pi_session::SessionRepository>> {
            Some(Arc::new(pi_session_jsonl::JsonlSessionRepo::new(
                &self.sessions_root,
            )))
        }

        fn session_registered(&self, session: &Session) {
            self.binding.bind(session.clone());
        }

        async fn prepare_generation(
            &self,
            request: SessionGenerationRequest,
        ) -> Result<PreparedSessionGeneration, SessionError> {
            let plugin_context = Arc::new(PiPluginContext::new(
                PresentationMode::Tui,
                self.binding.clone(),
            ));
            let context_access: Arc<dyn PluginContext> = plugin_context.clone();
            let bash_plugin = ConfiguredBashPlugin::new(
                BashToolOptions::new(Some(PathBuf::from("/bin/sh")), None)
                    .with_background_tasks(true, Arc::clone(&self.registry)),
            );
            let bg_plugin = BackgroundTasksPlugin::new(Arc::clone(&self.registry));
            let runtime = request
                .generation_overlay
                .apply_to(pi_agent::PiRuntime::builder())
                .env(pi_coding::workspace_environment(
                    pi_coding::WorkspaceSpec::from_cwd(&self.sessions_root),
                ))
                .plugin_context(context_access)
                .provider_arc(self.provider.clone())
                .provider(TestModelCatalogPlugin)
                .plugin(bash_plugin)
                .plugin(bg_plugin)
                .agent_options(AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    active_tools: vec!["bash".into(), "bg_task".into()],
                    ..AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("e2e test".into()))
                .build()
                .map_err(|err| SessionError::Runtime(err.to_string()))?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(plugin_context),
            )
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(ScriptedProviderPlugin::scripted([
        ScriptedTurn::ToolCalls(vec![ToolCall {
            id: ToolCallId::new("call-gh-watch"),
            name: "bash".to_string(),
            arguments: raw_json(serde_json::json!({
                "command": "echo step1; sleep 1.2; echo step2"
            })),
            namespace: None,
            thought_signature: None,
        }]),
        ScriptedTurn::Text("已收到进度询问，bg-1 仍在后台运行。".to_string()),
        ScriptedTurn::Text("后台任务 bg-1 已完成并输出 step2。".to_string()),
    ]));

    let bg_registry = Arc::new(BackgroundTaskRegistry::new());
    let factory = BackgroundBashFactory {
        sessions_root: dir.path().to_path_buf(),
        binding: PluginContextBinding::default(),
        registry: Arc::clone(&bg_registry),
        provider: Arc::clone(&provider),
    };
    let manager = SessionManager::new(factory);
    let session = manager
        .create_session(
            pi_coding::jsonl_session_options(dir.path().join("session.jsonl"))
                .unwrap()
                .with_cwd(dir.path())
                .unwrap(),
        )
        .await
        .unwrap();

    let (trust, _) = ProjectTrustService::new(
        &dir.path().join("agent"),
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();
    let mut app = App::new(&session, &session.snapshot());
    app.host.keybindings =
        keybindings::KeybindingsManager::for_platform(keybindings::KeybindingPlatform {
            is_macos: true,
            is_windows: false,
            is_wsl: false,
        });

    let mut subscription = session.subscribe_run();
    let prompt_session = session.clone();
    let prompt_task = tokio::spawn(async move {
        prompt_session
            .prompt(SessionInput::from("监控他"))
            .await
            .unwrap()
    });

    // Wait until the foreground `bash` tool starts and produces initial output ("step1").
    let start_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let mut saw_bash_running = false;
    while tokio::time::Instant::now() < start_deadline {
        if let Ok(Ok(rev)) =
            tokio::time::timeout(Duration::from_millis(50), subscription.events.recv()).await
        {
            if let AgentSessionEvent::Agent(ev) = &rev.event
                && matches!(
                    ev.as_ref(),
                    AgentEvent::ToolExecutionUpdate { tool_name, .. }
                        | AgentEvent::ToolExecutionStart { tool_name, .. }
                        if tool_name == "bash"
                )
            {
                saw_bash_running = true;
            }
            app.apply_session_event(rev.event);
            if saw_bash_running {
                tokio::time::sleep(Duration::from_millis(120)).await;
                break;
            }
        }
    }
    assert!(saw_bash_running, "expected foreground bash tool to start");

    // User queues Steering while bash is blocking foreground.
    session.steer("进度如何了").await.unwrap();
    let steer_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < steer_deadline && app.session.queue.steering.is_empty() {
        if let Ok(Ok(rev)) =
            tokio::time::timeout(Duration::from_millis(50), subscription.events.recv()).await
        {
            app.apply_session_event(rev.event);
        }
    }
    assert_eq!(app.session.queue.steering, vec!["进度如何了"]);
    let blocked_screen = render_app(&app, 110, 24);
    assert!(
        blocked_screen.contains("Elapsed") && blocked_screen.contains("Ctrl+B to background"),
        "expected running bash card to show Elapsed + Ctrl+B hint:\n{blocked_screen}"
    );
    assert!(
        blocked_screen
            .replace(' ', "")
            .contains("Steering:进度如何了"),
        "expected queued steer visible:\n{blocked_screen}"
    );
    assert!(
        blocked_screen.contains("Ctrl+B to background running task"),
        "expected Ctrl+B hint visible while steering is queued:\n{blocked_screen}"
    );

    // Press Ctrl+B through real key handling: bash detaches into bg-1 and queued steering drains immediately.
    let detach_started = Instant::now();
    controller::handle_key(
        KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 20,
        },
    )
    .await;
    assert_eq!(app.status, "Moving active task to background...");

    let outcome = tokio::time::timeout(Duration::from_secs(5), prompt_task)
        .await
        .expect("Turn 1+2 should settle quickly after Ctrl+B detach")
        .unwrap();
    let detach_to_settle = detach_started.elapsed();
    let pi_session::PromptOutcome::Agent(agent_outcome) = outcome else {
        panic!("expected agent prompt outcome");
    };

    // Zero dangling tool calls: bash settled with bg-1 handoff result, and steering drained into Turn 2.
    let mut tool_call_ids = Vec::new();
    let mut tool_result_ids = Vec::new();
    let mut saw_bg1_result = false;
    let mut saw_steering_user_msg = false;
    for msg in &agent_outcome.final_context.messages {
        match msg {
            Message::Assistant(assistant) => {
                for block in &assistant.content {
                    if let ContentBlock::ToolCall(call) = block {
                        tool_call_ids.push(call.id.clone());
                    }
                }
            }
            Message::ToolResult(result) => {
                tool_result_ids.push(result.tool_call_id.clone());
                if !result.is_error
                    && result.content.iter().any(
                        |block| matches!(block, ContentBlock::Text(t) if t.text.contains("bg-1")),
                    )
                {
                    saw_bg1_result = true;
                }
            }
            Message::User(user) => {
                if user
                    .content
                    .iter()
                    .any(|block| matches!(block, ContentBlock::Text(t) if t.text == "进度如何了"))
                {
                    saw_steering_user_msg = true;
                }
            }
            Message::System(_) | Message::Custom(_) => {}
        }
    }
    assert_eq!(
        tool_call_ids, tool_result_ids,
        "no dangling tool calls allowed"
    );
    assert!(
        saw_bg1_result,
        "bash should have returned settled bg-1 handoff result"
    );
    assert!(
        saw_steering_user_msg,
        "queued steering should have drained immediately into Turn 2"
    );
    assert!(
        detach_to_settle < Duration::from_millis(900),
        "Turn 1+2 should finish before the 1.2s sleep completes (took {detach_to_settle:?})"
    );

    // Drain events until bg-1 transitions through Running -> Completed and background_task_settled wakes Turn 3.
    let mut saw_running_bg1 = session.snapshot().activities.iter().any(|a| {
        a.id.as_str() == "bg-1" && a.kind == "shell" && a.status == ActivityStatus::Running
    });
    let mut saw_completed_bg1 = false;
    let mut saw_settled_turn3 = false;
    let finish_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < finish_deadline {
        while let Ok(rev) = subscription.events.try_recv() {
            if let AgentSessionEvent::ActivityUpdated { ref activity } = rev.event
                && activity.id.as_str() == "bg-1"
                && activity.kind == "shell"
            {
                if activity.status == ActivityStatus::Running {
                    saw_running_bg1 = true;
                } else if activity.status == ActivityStatus::Completed {
                    saw_completed_bg1 = true;
                }
            }
            app.apply_session_event(rev.event);
        }

        let snap = session.snapshot();
        if snap
            .activities
            .iter()
            .any(|a| a.id.as_str() == "bg-1" && a.status == ActivityStatus::Completed)
        {
            saw_completed_bg1 = true;
        }
        if let Ok(history) = session.history().load() {
            let has_settled_msg =
                history
                    .entries
                    .iter()
                    .any(|record| match record.entry.as_ref() {
                        SessionEntry::CustomMessage(cm) => {
                            cm.custom_type == "background_task_settled"
                        }
                        SessionEntry::Message(m) => {
                            serde_json::to_value(&m.message)
                                .ok()
                                .and_then(|v| {
                                    v.get("customType")
                                        .and_then(serde_json::Value::as_str)
                                        .map(str::to_string)
                                })
                                .as_deref()
                                == Some("background_task_settled")
                        }
                        _ => false,
                    });
            let has_turn3_reply = history.entries.iter().any(|record| {
                matches!(
                    record.entry.as_ref(),
                    SessionEntry::Message(m)
                        if matches!(
                            m.message.as_standard(),
                            Some(Message::Assistant(a))
                                if a.content.iter().any(|b| matches!(b, ContentBlock::Text(t) if t.text.contains("后台任务 bg-1 已完成")))
                        )
                )
            });
            if has_settled_msg && has_turn3_reply {
                saw_settled_turn3 = true;
            }
        }
        if saw_completed_bg1 && saw_settled_turn3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    assert!(
        saw_running_bg1,
        "expected bg-1 to be observed Running while Turn 2 ran"
    );
    assert!(
        saw_completed_bg1,
        "expected bg-1 activity to reach Completed"
    );
    assert!(
        saw_settled_turn3,
        "expected background_task_settled completion notification to wake Turn 3; entries={:?}, notices={:?}",
        session.history().load().map(|doc| {
            doc.entries
                .iter()
                .map(|r| match r.entry.as_ref() {
                    SessionEntry::Message(m) => format!("msg:{}", m.message.role()),
                    SessionEntry::CustomMessage(cm) => format!("custom:{}", cm.custom_type),
                    other => format!("{other:?}"),
                })
                .collect::<Vec<_>>()
        }),
        app.status
    );

    // Live TUI card for bash reflects the completed background shell activity.
    let final_screen = render_app(&app, 110, 28);
    assert!(
        final_screen.contains("bg-1"),
        "expected live shell card to show bg-1:\n{final_screen}"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn ctrl_b_backgrounds_codemode_survives_reload_and_rebinds_to_g2() {
    use pi_agent::AgentOptions;
    use pi_coding::CreateSessionOptionsWorkspaceExt;
    use pi_coding_tools::bash::{BackgroundTaskRegistry, BackgroundTasksPlugin};
    use pi_contract::{
        ActivityStatus, PluginContext, PresentationMode, Tool, ToolContext, ToolError,
        ToolUpdateSink,
    };
    use pi_core::{ToolCall, ToolExecutionMode, ToolResult, ToolSpec};
    use pi_plugin_codemode::{CodemodeOptions, ConfiguredCodemodePlugin};
    use pi_session::{
        PiPluginContext, PluginContextBinding, SessionError, SessionGenerationFactory,
    };
    use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    struct TestModelCatalogPlugin;

    #[pi_provider_core::provider_plugin]
    impl pi_provider_core::ProviderPlugin for TestModelCatalogPlugin {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("cm-bg-e2e-catalog")
        }

        fn register(
            &self,
            context: &mut pi_provider_core::ProviderRegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            context.register_model(ModelSpec::new("scripted", "test", "Test", "scripted"))
        }
    }

    struct GateStepTool {
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl Tool for GateStepTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "gate_step".into(),
                label: "gate_step".into(),
                description: "blocks until released".into(),
                parameters: raw_json(serde_json::json!({"type":"object","properties":{}})),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            context: ToolContext,
            _id: ToolCallId,
            _args: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            self.entered.notify_waiters();
            tokio::select! {
                biased;
                () = context.signal().wait() => Err(ToolError::Aborted),
                () = self.release.notified() => Ok(ToolResult::text("gate-released")),
            }
        }
    }

    struct VersionTagTool {
        generation: usize,
    }

    #[async_trait::async_trait]
    impl Tool for VersionTagTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                name: "version_tag".into(),
                label: "version_tag".into(),
                description: "returns current generation tag".into(),
                parameters: raw_json(serde_json::json!({"type":"object","properties":{}})),
                output_schema: None,
                constrained_sampling: None,
                execution_mode: ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        async fn execute(
            &self,
            _context: ToolContext,
            _id: ToolCallId,
            _args: Arc<serde_json::value::RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            Ok(ToolResult::text(format!("gen-{}", self.generation)))
        }
    }

    struct TestToolsPlugin {
        generation: usize,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[pi_contract::plugin]
    impl pi_contract::Plugin for TestToolsPlugin {
        fn id(&self) -> pi_core::PluginId {
            pi_core::PluginId::new("cm-e2e-tools")
        }

        fn register(
            &self,
            context: &mut pi_contract::RegisterContext<'_>,
        ) -> pi_contract::Result<()> {
            context.register_tool(Arc::new(GateStepTool {
                entered: Arc::clone(&self.entered),
                release: Arc::clone(&self.release),
            }))?;
            context.register_tool(Arc::new(VersionTagTool {
                generation: self.generation,
            }))?;
            Ok(())
        }
    }

    #[derive(Clone)]
    struct BackgroundCodemodeFactory {
        sessions_root: PathBuf,
        binding: PluginContextBinding,
        registry: Arc<BackgroundTaskRegistry>,
        provider: Arc<ScriptedProviderPlugin>,
        gen_counter: Arc<AtomicUsize>,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl SessionGenerationFactory for BackgroundCodemodeFactory {
        fn session_repository(&self) -> Option<Arc<dyn pi_session::SessionRepository>> {
            Some(Arc::new(pi_session_jsonl::JsonlSessionRepo::new(
                &self.sessions_root,
            )))
        }

        fn session_registered(&self, session: &Session) {
            self.binding.bind(session.clone());
        }

        async fn prepare_generation(
            &self,
            request: SessionGenerationRequest,
        ) -> Result<PreparedSessionGeneration, SessionError> {
            let generation = self.gen_counter.fetch_add(1, Ordering::AcqRel) + 1;
            let plugin_context = Arc::new(PiPluginContext::new(
                PresentationMode::Tui,
                self.binding.clone(),
            ));
            let context_access: Arc<dyn PluginContext> = plugin_context.clone();
            let cm_plugin = ConfiguredCodemodePlugin::new(
                CodemodeOptions::default().with_background_tasks(true, Arc::clone(&self.registry)),
            );
            let bg_plugin = BackgroundTasksPlugin::new(Arc::clone(&self.registry));
            let runtime = request
                .generation_overlay
                .apply_to(pi_agent::PiRuntime::builder())
                .env(pi_coding::workspace_environment(
                    pi_coding::WorkspaceSpec::from_cwd(&self.sessions_root),
                ))
                .plugin_context(context_access)
                .provider_arc(self.provider.clone())
                .provider(TestModelCatalogPlugin)
                .plugin(TestToolsPlugin {
                    generation,
                    entered: Arc::clone(&self.entered),
                    release: Arc::clone(&self.release),
                })
                .plugin(cm_plugin)
                .plugin(bg_plugin)
                .agent_options(AgentOptions {
                    provider_id: ProviderId::new("scripted"),
                    model_id: ModelId::new("test"),
                    active_tools: vec![
                        "codemode".into(),
                        "gate_step".into(),
                        "version_tag".into(),
                        "bg_task".into(),
                    ],
                    ..AgentOptions::default()
                })
                .system_prompt(pi_agent::SystemPrompt::Final("cm e2e".into()))
                .build()
                .map_err(|err| SessionError::Runtime(err.to_string()))?;
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(plugin_context),
            )
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let script = r#"
        await tools.gate_step({});
        const tag = await tools.version_tag({});
        console.log("rebound:" + tag);
        store("rebound_tag", tag);
        return tag;
    "#;
    let provider = Arc::new(ScriptedProviderPlugin::scripted([
        ScriptedTurn::ToolCalls(vec![ToolCall {
            id: ToolCallId::new("call-cm-bg"),
            name: "codemode".to_string(),
            arguments: raw_json(serde_json::json!({ "code": script })),
            namespace: None,
            thought_signature: None,
        }]),
        ScriptedTurn::Text("codemode 已转后台 bg-1。".to_string()),
        ScriptedTurn::Text("后台 codemode 已跨 reload 在 gen-2 完成。".to_string()),
    ]));

    let registry = Arc::new(BackgroundTaskRegistry::new());
    let factory = BackgroundCodemodeFactory {
        sessions_root: dir.path().to_path_buf(),
        binding: PluginContextBinding::default(),
        registry: Arc::clone(&registry),
        provider: Arc::clone(&provider),
        gen_counter: Arc::new(AtomicUsize::new(0)),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    };
    let manager = SessionManager::new(factory);
    let session = manager
        .create_session(
            pi_coding::jsonl_session_options(dir.path().join("cm-session.jsonl"))
                .unwrap()
                .with_cwd(dir.path())
                .unwrap(),
        )
        .await
        .unwrap();

    let (trust, _) = ProjectTrustService::new(
        &dir.path().join("agent"),
        Some(false),
        false,
        pi_settings::DefaultProjectTrust::Ask,
    )
    .unwrap();
    let (sender, _receiver) = tokio::sync::mpsc::unbounded_channel();
    let mut clipboard = RecordingClipboard::default();
    let mut app = App::new(&session, &session.snapshot());
    app.host.keybindings =
        keybindings::KeybindingsManager::for_platform(keybindings::KeybindingPlatform {
            is_macos: true,
            is_windows: false,
            is_wsl: false,
        });

    let mut subscription = session.subscribe_run();
    let prompt_session = session.clone();
    let prompt_task = tokio::spawn(async move {
        prompt_session
            .prompt(pi_session::SessionInput::new("运行监控脚本"))
            .await
    });

    // Wait for codemode's nested `gate_step` tool to be running and pump TUI events into `app`!
    tokio::time::timeout(Duration::from_secs(5), entered.notified())
        .await
        .expect("codemode script must reach gate_step");
    let sync_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < sync_deadline && !app.session.is_running {
        if let Ok(Ok(rev)) =
            tokio::time::timeout(Duration::from_millis(50), subscription.events.recv()).await
        {
            app.apply_session_event(rev.event);
        }
    }
    assert!(
        app.session.is_running,
        "expected TUI app to observe running codemode turn"
    );

    controller::handle_key(
        KeyEvent::new(KeyCode::Char('b'), KeyModifiers::CONTROL),
        &mut app,
        &session,
        &trust_port(trust.clone()),
        &sender,
        &mut KeyUi {
            clipboard: &mut clipboard,
            transcript_viewport_height: 20,
        },
    )
    .await;
    assert_eq!(app.status, "Moving active task to background...");

    // Turn 1 settles promptly while codemode continues running in background as bg-1.
    tokio::time::timeout(Duration::from_secs(5), prompt_task)
        .await
        .expect("Turn 1 must settle immediately after Ctrl+B")
        .unwrap()
        .unwrap();
    assert!(session.snapshot().activities.iter().any(|a| {
        a.id.as_str() == "bg-1" && a.kind == "codemode" && a.status == ActivityStatus::Running
    }));

    // Perform a live `/reload` while bg-1 codemode is still running!
    session.reload().await.unwrap();
    // Activity must be inherited across reload onto G2 with zero flicker.
    assert!(
        session.snapshot().activities.iter().any(|a| {
            a.id.as_str() == "bg-1" && a.kind == "codemode" && a.status == ActivityStatus::Running
        }),
        "G2 snapshot must inherit running codemode activity across /reload"
    );

    // Subscribe to G2 and release gate_step: next nested tool (`version_tag`) must run on G2 ("gen-2"),
    // persist `store("rebound_tag", "gen-2")`, and deliver `background_task_settled` waking Turn 2!
    let mut g2_sub = session.subscribe_run();
    release.notify_waiters();

    let mut saw_completed = false;
    let mut saw_store_gen2 = false;
    let mut saw_turn2_wakeup = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    while tokio::time::Instant::now() < deadline {
        while let Ok(rev) = g2_sub.events.try_recv() {
            app.apply_session_event(rev.event);
        }
        if session
            .snapshot()
            .activities
            .iter()
            .any(|a| a.id.as_str() == "bg-1" && a.status == ActivityStatus::Completed)
        {
            saw_completed = true;
        }
        if let Ok(history) = session.history().load() {
            for record in &history.entries {
                match record.entry.as_ref() {
                    SessionEntry::Custom(custom)
                        if custom.custom_type == "codemode-store"
                            && custom
                                .data
                                .as_ref()
                                .is_some_and(|d| d.get().contains("gen-2")) =>
                    {
                        saw_store_gen2 = true;
                    }
                    SessionEntry::Message(m)
                        if matches!(
                            m.message.as_standard(),
                            Some(Message::Assistant(a))
                                if a.content.iter().any(|b| matches!(b, ContentBlock::Text(t) if t.text.contains("gen-2 完成")))
                        ) =>
                    {
                        saw_turn2_wakeup = true;
                    }
                    _ => {}
                }
            }
        }
        if saw_completed && saw_store_gen2 && saw_turn2_wakeup {
            break;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
    }

    assert!(saw_completed, "expected bg-1 codemode to complete on G2");
    assert!(
        saw_store_gen2,
        "expected detached codemode to rebind nested version_tag to G2 ('gen-2') and persist codemode-store"
    );
    assert!(
        saw_turn2_wakeup,
        "expected background_task_settled to wake Turn 2 on G2"
    );

    // Clean up temp log file created by bg-1.
    for task in registry.list_tasks(&session.id()) {
        let _ = std::fs::remove_file(&task.output_path);
    }
    manager.shutdown().await.unwrap();
}
