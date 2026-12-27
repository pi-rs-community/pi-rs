use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use pi_contract::{
    AgentBeforeSettleEvent, AgentPluginContext, AgentSettledEvent, BoundaryResult,
    CommandContextParts, InputContext, InputEvent, InputPatch, MessageDelivery, Plugin,
    PluginContext, PluginContextScope, PluginError, PresentationMode, SendMessageOptions,
    SendUserMessageOptions,
};
use pi_core::{CustomMessageContent, CustomMessageInput, Message, PluginId, UserMessage};
use pi_runtime::PiRuntime;
use pi_session::{
    AgentSessionEvent, InMemorySessionRepository, LaneRecordEntry, PiPluginContext,
    PluginContextBinding, PreparedSessionGeneration, PromptOutcome, Session,
    SessionGenerationRequest, SessionManager, SessionOptions, SessionRepository,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use tokio::sync::Notify;

async fn session(
    provider: ScriptedProviderPlugin,
    plugin: impl Plugin + 'static,
) -> (SessionManager, Session) {
    let repo = InMemorySessionRepository::new();
    let access = Arc::new(PiPluginContext::new(
        PresentationMode::Print,
        PluginContextBinding::new(),
    ));
    let context: Arc<dyn PluginContext> = access.clone();
    let runtime = PiRuntime::builder()
        .provider(provider)
        .plugin(plugin)
        .plugin_context(context)
        .build()
        .unwrap();
    let options = pi_session::CreateSessionOptions::journal(
        repo.create(&pi_session::SessionHeader::new("session"))
            .await
            .unwrap(),
    );
    let manager = SessionManager::new(move |_: SessionGenerationRequest| {
        let runtime = runtime.clone();
        let access = access.clone();
        async move {
            Ok(
                PreparedSessionGeneration::new(runtime, SessionOptions::default())
                    .bind_plugin_context(access),
            )
        }
    });
    let session = manager.create_session(options).await.unwrap();
    (manager, session)
}

struct BlockingSettlement {
    before: bool,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[pi_contract::plugin]
impl Plugin for BlockingSettlement {
    fn id(&self) -> PluginId {
        PluginId::new("blocking-settlement")
    }

    async fn agent_before_settle(
        &self,
        context: AgentPluginContext,
        _: AgentBeforeSettleEvent,
    ) -> Result<BoundaryResult, PluginError> {
        assert!(!context.session.is_idle()?);
        if self.before {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(BoundaryResult::default())
    }

    async fn agent_settled(
        &self,
        context: AgentPluginContext,
        _: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        assert!(!context.session.is_idle()?);
        if !self.before {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn session_and_plugin_wait_cover_both_settlement_phases() {
    for before in [true, false] {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let (_manager, session) = session(
            ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".into())]),
            BlockingSettlement {
                before,
                entered: entered.clone(),
                release: release.clone(),
            },
        )
        .await;
        let mut events = session.subscribe_run().events;
        let command = CommandContextParts::new(session.plugin_context(PluginContextScope::Command));
        let running = session.clone();
        let run = tokio::spawn(async move { running.prompt("start").await });
        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .unwrap();
        assert!(!session.is_idle());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), session.wait_for_idle())
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), command.session.wait_for_idle())
                .await
                .is_err()
        );
        assert!(
            !std::iter::from_fn(|| events.try_recv().ok())
                .any(|event| matches!(event.event, AgentSessionEvent::AgentSettled { .. }))
        );
        release.notify_one();
        tokio::time::timeout(Duration::from_secs(2), run)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        session.wait_for_idle().await;
        command.session.wait_for_idle().await.unwrap();
        assert!(session.is_idle());
        assert_eq!(
            std::iter::from_fn(|| events.try_recv().ok())
                .filter(|event| matches!(event.event, AgentSessionEvent::AgentSettled { .. }))
                .count(),
            1
        );
    }
}

struct BoundaryDelivery {
    calls: AtomicUsize,
    settled: Arc<AtomicUsize>,
}

#[pi_contract::plugin]
impl Plugin for BoundaryDelivery {
    fn id(&self) -> PluginId {
        PluginId::new("boundary-delivery")
    }

    async fn agent_before_settle(
        &self,
        context: AgentPluginContext,
        _: AgentBeforeSettleEvent,
    ) -> Result<BoundaryResult, PluginError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            let handle = context.plugin_context_handle();
            let access = handle.access_for_adapter()?;
            access
                .send_message(
                    CustomMessageInput {
                        custom_type: "follow-up".into(),
                        content: CustomMessageContent::Text("custom continuation".into()),
                        display: false,
                        details: None,
                    },
                    SendMessageOptions {
                        trigger_turn: Some(true),
                        deliver_as: Some(MessageDelivery::FollowUp),
                    },
                    None,
                )
                .await?;
            access
                .send_user_message(
                    CustomMessageContent::Text("user continuation".into()),
                    SendUserMessageOptions {
                        deliver_as: Some(MessageDelivery::Steer),
                        expand_prompt_templates: false,
                    },
                )
                .await?;
        }
        Ok(BoundaryResult::default())
    }

    async fn agent_settled(
        &self,
        _: AgentPluginContext,
        _: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        self.settled.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn plugin_messages_during_before_settle_continue_the_current_activity() {
    let provider = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("initial".into()),
        ScriptedTurn::Text("steered".into()),
        ScriptedTurn::Text("followed up".into()),
    ]);
    let requests = provider.provider();
    let settled = Arc::new(AtomicUsize::new(0));
    let (_manager, session) = session(
        provider,
        BoundaryDelivery {
            calls: AtomicUsize::new(0),
            settled: settled.clone(),
        },
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), session.prompt("start"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(settled.load(Ordering::SeqCst), 1);
    let requests = requests.requests();
    assert_eq!(requests.len(), 3);
    let second = serde_json::to_string(&requests[1].messages).unwrap();
    let third = serde_json::to_string(&requests[2].messages).unwrap();
    assert!(second.contains("user continuation"));
    assert!(!second.contains("custom continuation"));
    assert!(third.contains("custom continuation"));
    assert!(session.is_idle());
    assert!(!session.has_pending_messages());
}

#[tokio::test]
async fn custom_delivery_waits_for_activity_and_busy_user_delivery_is_rejected() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let provider = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".into())]);
    let requests = provider.provider();
    let (manager, session) = session(
        provider,
        BlockingSettlement {
            before: true,
            entered: entered.clone(),
            release: release.clone(),
        },
    )
    .await;
    let context = session.plugin_context(PluginContextScope::Command);
    let access = context.access_for_adapter().unwrap();
    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("start").await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert!(matches!(
        access
            .send_user_message_and_wait(
                PluginContextScope::Command,
                CustomMessageContent::Text("unadmitted".into()),
                SendUserMessageOptions::default(),
            )
            .await,
        Err(pi_contract::PluginContextError::Invalid(_))
    ));
    let delivery = access.send_message_and_wait(
        PluginContextScope::Command,
        CustomMessageInput {
            custom_type: "after-activity".into(),
            content: CustomMessageContent::Text("saved context".into()),
            display: true,
            details: None,
        },
        SendMessageOptions {
            trigger_turn: Some(false),
            deliver_as: None,
        },
    );
    tokio::pin!(delivery);
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut delivery)
            .await
            .is_err()
    );
    assert!(!session.history().load().unwrap().entries.iter().any(|record|
        matches!(record.entry.as_ref(), pi_session::SessionEntry::CustomMessage(message) if message.custom_type == "after-activity")
    ));
    release.notify_one();
    run.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(2), delivery)
        .await
        .unwrap()
        .unwrap();
    let history = session.history().load().unwrap();
    assert!(matches!(history.entries.last().unwrap().entry.as_ref(),
        pi_session::SessionEntry::CustomMessage(message) if message.custom_type == "after-activity"
    ));
    assert_eq!(requests.requests().len(), 1);
    assert!(session.is_idle());
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn background_delivery_reports_failure_when_its_generation_closes() {
    let entered = Arc::new(Notify::new());
    let (manager, session) = session(
        ScriptedProviderPlugin::scripted([ScriptedTurn::Text("done".into())]),
        CancelBoundary(entered.clone()),
    )
    .await;
    let mut events = session.subscribe_run().events;
    let context = session.plugin_context(PluginContextScope::Command);
    let access = context.access_for_adapter().unwrap();
    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("start").await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    access
        .send_message(
            CustomMessageInput {
                custom_type: "retired-write".into(),
                content: CustomMessageContent::Text("must not append".into()),
                display: false,
                details: None,
            },
            SendMessageOptions {
                trigger_turn: Some(false),
                deliver_as: None,
            },
            None,
        )
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), manager.shutdown())
        .await
        .unwrap()
        .unwrap();
    run.await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if matches!(
                events.recv().await.unwrap().event,
                AgentSessionEvent::PluginNotice {
                    level: pi_session::NoticeLevel::Error,
                    ..
                }
            ) {
                break;
            }
        }
    })
    .await
    .unwrap();
    assert!(!session.history().load().unwrap().entries.iter().any(|record|
        matches!(record.entry.as_ref(), pi_session::SessionEntry::CustomMessage(message) if message.custom_type == "retired-write")
    ));
    assert!(context.access_for_adapter().is_err());
}

struct ImageInputProbe(Arc<std::sync::Mutex<Vec<pi_core::ImageContent>>>);

#[pi_contract::plugin]
impl Plugin for ImageInputProbe {
    fn id(&self) -> PluginId {
        PluginId::new("image-input-probe")
    }

    async fn input(&self, _: InputContext, event: InputEvent) -> Result<InputPatch, PluginError> {
        *self.0.lock().unwrap() = event.images.unwrap_or_default();
        Ok(InputPatch::Continue)
    }
}

#[tokio::test]
async fn preprocessed_plugin_user_delivery_preserves_images_through_history_and_provider() {
    let images = Arc::new(std::sync::Mutex::new(Vec::new()));
    let provider = ScriptedProviderPlugin::scripted([ScriptedTurn::Text("seen".into())]);
    let requests = provider.provider();
    let (manager, session) = session(provider, ImageInputProbe(images.clone())).await;
    let image = pi_core::ImageContent {
        data: "aW1hZ2U=".into(),
        mime_type: "image/png".into(),
    };
    session
        .plugin_context(PluginContextScope::Command)
        .access_for_adapter()
        .unwrap()
        .send_user_message_and_wait(
            PluginContextScope::Command,
            CustomMessageContent::Blocks(vec![
                pi_core::ContentBlock::Text(pi_core::TextContent::new("inspect")),
                pi_core::ContentBlock::Image(image.clone()),
            ]),
            SendUserMessageOptions {
                deliver_as: None,
                expand_prompt_templates: true,
            },
        )
        .await
        .unwrap();
    assert_eq!(*images.lock().unwrap(), vec![image.clone()]);
    assert!(
        matches!(&requests.requests()[0].messages[0], Message::User(user)
        if user.content.contains(&pi_core::ContentBlock::Image(image.clone())))
    );
    let document = session.history().load().unwrap();
    assert!(
        matches!(document.messages()[0].as_standard(), Some(Message::User(user))
        if user.content.contains(&pi_core::ContentBlock::Image(image)))
    );
    manager.shutdown().await.unwrap();
}

struct CountSettlement(Arc<AtomicUsize>);

#[pi_contract::plugin]
impl Plugin for CountSettlement {
    fn id(&self) -> PluginId {
        PluginId::new("count-settlement")
    }
    async fn input(&self, _: InputContext, event: InputEvent) -> Result<InputPatch, PluginError> {
        match event.text.as_str() {
            "handled" => Ok(InputPatch::Handled),
            "error" => Err(PluginError::Failure("input failed".into())),
            _ => Ok(InputPatch::Continue),
        }
    }
    async fn agent_settled(
        &self,
        _: AgentPluginContext,
        _: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(PluginError::Failure("settled diagnostic".into()))
    }
}

#[tokio::test]
async fn prompt_and_structured_messages_share_completion_and_release_failed_admission() {
    let settled = Arc::new(AtomicUsize::new(0));
    let (_manager, session) = session(
        ScriptedProviderPlugin::scripted((0..3).map(|_| ScriptedTurn::Text("done".into()))),
        CountSettlement(settled.clone()),
    )
    .await;
    assert!(matches!(
        session.prompt("handled").await.unwrap(),
        PromptOutcome::Handled
    ));
    assert!(session.is_idle());
    assert_eq!(settled.load(Ordering::SeqCst), 0);
    assert!(
        session
            .history()
            .shared_document()
            .unwrap()
            .records
            .is_empty()
    );
    // Input hook failures are diagnostic and leave input runnable, matching Pi.
    session.prompt("error").await.unwrap();
    assert!(session.run_messages(Vec::new()).await.is_err());
    assert!(session.is_idle());
    session.prompt("prompt").await.unwrap();
    // The same text would be intercepted by the input hook through `prompt`.
    session
        .run_messages(vec![Message::user(UserMessage::text("handled", 1))])
        .await
        .unwrap();
    assert_eq!(settled.load(Ordering::SeqCst), 3);
    assert!(session.is_idle());
    let document = session.history().shared_document().unwrap();
    assert_eq!(
        document
            .records
            .iter()
            .filter(|record| {
                matches!(
                    record.record.as_ref(),
                    LaneRecordEntry::OperationStarted { .. }
                )
            })
            .count(),
        3
    );
    assert_eq!(
        document
            .records
            .iter()
            .filter(|record| {
                matches!(
                    record.record.as_ref(),
                    LaneRecordEntry::OperationFinished { .. }
                )
            })
            .count(),
        3
    );
}

struct CancelBoundary(Arc<Notify>);

#[pi_contract::plugin]
impl Plugin for CancelBoundary {
    fn id(&self) -> PluginId {
        PluginId::new("cancel-boundary")
    }

    async fn agent_before_settle(
        &self,
        context: AgentPluginContext,
        _: AgentBeforeSettleEvent,
    ) -> Result<BoundaryResult, PluginError> {
        self.0.notify_one();
        context.signal().wait().await;
        Ok(BoundaryResult {
            continue_run: Some(true),
            ..BoundaryResult::default()
        })
    }
}

#[tokio::test]
async fn reload_cancels_the_product_activity_after_the_agent_has_finished() {
    let entered = Arc::new(Notify::new());
    let provider = Arc::new(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
        "done".into(),
    )]));
    let requests = provider.provider();
    let factory_entered = entered.clone();
    let manager = SessionManager::new(move |_request: SessionGenerationRequest| {
        let entered = factory_entered.clone();
        let provider = provider.clone();
        async move {
            Ok(PreparedSessionGeneration::new(
                PiRuntime::builder()
                    .provider_arc(provider)
                    .plugin(CancelBoundary(entered))
                    .build()
                    .unwrap(),
                SessionOptions::default(),
            ))
        }
    });
    let managed = manager
        .create_session(pi_session::CreateSessionOptions::ephemeral())
        .await
        .unwrap();
    let old = managed.current_generation();
    let running = managed.clone();
    let run = tokio::spawn(async move { running.prompt("start").await });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert!(!managed.is_idle());
    tokio::time::timeout(Duration::from_secs(2), managed.reload())
        .await
        .unwrap()
        .unwrap();
    let pi_session::PromptOutcome::Agent(outcome) = run.await.unwrap().unwrap() else {
        panic!("expected an agent run");
    };
    assert_eq!(outcome.stop, pi_agent::AgentLoopStop::Aborted);
    assert!(old.is_closed());
    assert!(managed.is_idle());
    assert_eq!(requests.requests().len(), 1);
    manager.shutdown().await.unwrap();
}

struct BlockingInput {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[pi_contract::plugin]
impl Plugin for BlockingInput {
    fn id(&self) -> PluginId {
        PluginId::new("blocking-input")
    }

    async fn input(&self, context: InputContext, _: InputEvent) -> Result<InputPatch, PluginError> {
        assert!(!context.session.is_idle()?);
        self.entered.notify_one();
        self.release.notified().await;
        Ok(InputPatch::Continue)
    }
}

#[tokio::test]
async fn abort_during_preparation_does_not_start_a_provider_run() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let provider = ScriptedProviderPlugin::scripted([]);
    let requests = provider.provider();
    let (_manager, session) = session(
        provider,
        BlockingInput {
            entered: entered.clone(),
            release: release.clone(),
        },
    )
    .await;
    let running = session.clone();
    let run = tokio::spawn(async move { running.prompt("start").await });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();
    assert!(!session.is_idle());
    session.abort();
    release.notify_one();
    assert!(matches!(
        run.await.unwrap(),
        Err(pi_session::SessionError::Cancelled("session input"))
    ));
    assert!(requests.requests().is_empty());
    assert!(session.is_idle());
    assert!(!session.history().is_materialized());
    assert!(
        session
            .history()
            .shared_document()
            .unwrap()
            .records
            .is_empty()
    );
}

struct CrossSourceCommandPlugin {
    ext_invocations: Arc<AtomicUsize>,
    rewrite_trigger: bool,
}

struct TestSourceCommand {
    name: &'static str,
    source: pi_contract::CommandSource,
    outcome: pi_contract::CommandOutcome,
    invocations: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl pi_contract::Command for TestSourceCommand {
    fn spec(&self) -> pi_contract::CommandSpec {
        pi_contract::CommandSpec {
            name: self.name.to_string(),
            description: format!("{:?} {}", self.source, self.name),
            argument_hint: None,
        }
    }

    fn metadata(&self) -> Option<pi_contract::CommandMetadata> {
        Some(pi_contract::CommandMetadata {
            source: self.source,
            source_info: pi_contract::CommandSourceInfo {
                path: format!("/{}", self.name),
                source: "local".to_string(),
                scope: pi_contract::CommandSourceScope::User,
                origin: pi_contract::CommandSourceOrigin::TopLevel,
                base_dir: None,
                changelog_path: None,
            },
        })
    }

    async fn execute(
        &self,
        _context: pi_contract::CommandContext,
        arguments: String,
    ) -> Result<pi_contract::CommandOutcome, pi_contract::CommandError> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        Ok(match &self.outcome {
            pi_contract::CommandOutcome::Handled => pi_contract::CommandOutcome::Handled,
            pi_contract::CommandOutcome::TransformInput(prefix) => {
                pi_contract::CommandOutcome::TransformInput(format!("{prefix}:{arguments}"))
            }
        })
    }
}

#[pi_contract::plugin]
impl Plugin for CrossSourceCommandPlugin {
    fn id(&self) -> PluginId {
        PluginId::new("cross-source-commands")
    }

    fn register(&self, context: &mut pi_contract::RegisterContext<'_>) -> pi_contract::Result<()> {
        // Register Prompt BEFORE Extension under the same name to verify order independence.
        context.register_command(Arc::new(TestSourceCommand {
            name: "review",
            source: pi_contract::CommandSource::Prompt,
            outcome: pi_contract::CommandOutcome::TransformInput("prompt-review".into()),
            invocations: Arc::new(AtomicUsize::new(0)),
        }))?;
        context.register_command(Arc::new(TestSourceCommand {
            name: "review",
            source: pi_contract::CommandSource::Extension,
            outcome: pi_contract::CommandOutcome::Handled,
            invocations: Arc::clone(&self.ext_invocations),
        }))?;
        context.register_command(Arc::new(TestSourceCommand {
            name: "brief",
            source: pi_contract::CommandSource::Prompt,
            outcome: pi_contract::CommandOutcome::TransformInput("expanded-brief".into()),
            invocations: Arc::new(AtomicUsize::new(0)),
        }))?;
        Ok(())
    }

    async fn input(
        &self,
        _context: InputContext,
        event: InputEvent,
    ) -> Result<InputPatch, PluginError> {
        if self.rewrite_trigger && event.text == "rewrite-me" {
            return Ok(InputPatch::Transform {
                text: "/brief topic".to_string(),
                images: event.images,
            });
        }
        Ok(InputPatch::Continue)
    }
}

#[tokio::test]
async fn cross_source_extension_and_prompt_commands_follow_pi_precedence() {
    let ext_invocations = Arc::new(AtomicUsize::new(0));
    let provider = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("first".into()),
        ScriptedTurn::Text("second".into()),
    ]);
    let requests = provider.provider();
    let (_manager, session) = session(
        provider,
        CrossSourceCommandPlugin {
            ext_invocations: Arc::clone(&ext_invocations),
            rewrite_trigger: true,
        },
    )
    .await;

    // 1. Both Extension and Prompt commands are present in catalog.
    let catalog = session.catalog().command_catalog();
    assert!(
        catalog.iter().any(|e| e.spec.name == "review"
            && e.metadata.source == pi_contract::CommandSource::Extension)
    );
    assert!(catalog.iter().any(
        |e| e.spec.name == "review" && e.metadata.source == pi_contract::CommandSource::Prompt
    ));

    // 2. prompt("/review") hits Extension command and does not invoke provider or prompt template.
    assert!(matches!(
        session.prompt("/review").await.unwrap(),
        PromptOutcome::Handled
    ));
    assert_eq!(ext_invocations.load(Ordering::SeqCst), 1);
    assert!(requests.requests().is_empty());

    // 3. queue_user_input("/review") rejects queueing because an Extension command shares the name.
    let err = session
        .queue_user_input("/review", pi_contract::InputStreamingBehavior::Steer)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cannot be queued"));

    // 4. Input hook transforming text into "/brief topic" expands the Prompt template afterwards.
    session.prompt("rewrite-me").await.unwrap();
    let first_user = requests.requests()[0]
        .messages
        .iter()
        .find_map(|m| match m {
            Message::User(u) => Some(
                u.content
                    .iter()
                    .filter_map(|b| match b {
                        pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join(""),
            ),
            _ => None,
        })
        .unwrap();
    assert_eq!(first_user, "expanded-brief:topic");

    // 5. Pure Prompt template can be queued via queue_user_input and expands before queueing.
    let queued = session
        .queue_user_input(
            "/brief queued",
            pi_contract::InputStreamingBehavior::FollowUp,
        )
        .await
        .unwrap();
    assert!(matches!(queued, PromptOutcome::Queued { .. }));
    let snapshot = session.queue().clear().await.unwrap();
    assert_eq!(snapshot.follow_up, vec!["expanded-brief:queued"]);
}

struct BlockFirstSettlement {
    calls: AtomicUsize,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[pi_contract::plugin]
impl Plugin for BlockFirstSettlement {
    fn id(&self) -> PluginId {
        PluginId::new("block-first-settlement")
    }

    async fn agent_before_settle(
        &self,
        _context: AgentPluginContext,
        _: AgentBeforeSettleEvent,
    ) -> Result<BoundaryResult, PluginError> {
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(BoundaryResult::default())
    }
}

#[tokio::test]
async fn custom_notifications_stay_out_of_user_queue_coalesce_and_survive_clear_queue() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let provider = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("initial".into()),
        ScriptedTurn::Text("handled both".into()),
    ]);
    let requests = provider.provider();
    let (manager, session) = session(
        provider,
        BlockFirstSettlement {
            calls: AtomicUsize::new(0),
            entered: entered.clone(),
            release: release.clone(),
        },
    )
    .await;
    let mut updates = session.subscribe_run();
    let context = session.plugin_context(PluginContextScope::Command);
    let access = context.access_for_adapter().unwrap();

    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("start").await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    // Two background task completion notifications arrive while the session is busy.
    for (id, body) in [("bg-4", "bg-4 completed"), ("bg-5", "bg-5 completed")] {
        access
            .send_message(
                CustomMessageInput {
                    custom_type: "background_task_settled".into(),
                    content: CustomMessageContent::Text(body.into()),
                    display: true,
                    details: None,
                },
                SendMessageOptions {
                    trigger_turn: Some(true),
                    deliver_as: None,
                },
                None,
            )
            .await
            .unwrap_or_else(|err| panic!("failed to send {id}: {err}"));
    }

    // System notifications must not appear in the user-visible steering queue,
    // while `has_pending_messages` still reflects pending agent work.
    assert!(session.snapshot().queue.steering.is_empty());
    assert!(session.snapshot().queue.follow_up.is_empty());
    assert!(session.snapshot().queue.items.is_empty());
    assert!(session.has_pending_messages());

    // Queue a user steering message, verify only the user message is visible,
    // and clear the user queue — system notifications must survive untouched.
    session.steer("user steer").await.unwrap();
    assert_eq!(session.snapshot().queue.steering, vec!["user steer"]);
    let cleared = session.queue().clear().await.unwrap();
    assert_eq!(cleared.steering, vec!["user steer"]);
    assert!(session.snapshot().queue.steering.is_empty());
    assert!(session.has_pending_messages());

    // Verify no QueueUpdate ever leaked the custom notification text.
    while let Ok(update) = updates.events.try_recv() {
        if let AgentSessionEvent::QueueUpdate {
            steering,
            follow_up,
            items,
            ..
        } = update.event
        {
            assert!(
                steering
                    .iter()
                    .all(|s| !s.contains("bg-4") && !s.contains("bg-5")),
                "custom notification leaked into steering queue_update: {steering:?}"
            );
            assert!(
                follow_up
                    .iter()
                    .all(|s| !s.contains("bg-4") && !s.contains("bg-5")),
                "custom notification leaked into follow_up queue_update: {follow_up:?}"
            );
            assert!(
                items
                    .iter()
                    .all(|item| !item.text.contains("bg-4") && !item.text.contains("bg-5")),
                "custom notification leaked into queue_update items: {items:?}"
            );
        }
    }

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Both background notifications must coalesce into a single continuation turn
    // even under default OneAtATime steering mode, and the cleared user steer is absent.
    let recorded = requests.requests();
    assert_eq!(recorded.len(), 2);
    let second = serde_json::to_string(&recorded[1].messages).unwrap();
    assert!(second.contains("bg-4 completed"));
    assert!(second.contains("bg-5 completed"));
    assert!(!second.contains("user steer"));
    assert!(session.is_idle());
    assert!(!session.has_pending_messages());
    manager.shutdown().await.unwrap();
}

#[tokio::test]
async fn edit_queue_reorders_user_steering_while_preserving_custom_notifications() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let provider = ScriptedProviderPlugin::scripted([
        ScriptedTurn::Text("initial".into()),
        ScriptedTurn::Text("turn two".into()),
        ScriptedTurn::Text("turn three".into()),
    ]);
    let requests = provider.provider();
    let (manager, session) = session(
        provider,
        BlockFirstSettlement {
            calls: AtomicUsize::new(0),
            entered: entered.clone(),
            release: release.clone(),
        },
    )
    .await;
    let context = session.plugin_context(PluginContextScope::Command);
    let access = context.access_for_adapter().unwrap();

    let run = tokio::spawn({
        let session = session.clone();
        async move { session.prompt("start").await }
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .unwrap();

    access
        .send_message(
            CustomMessageInput {
                custom_type: "background_task_settled".into(),
                content: CustomMessageContent::Text("bg-1 settled".into()),
                display: true,
                details: None,
            },
            SendMessageOptions {
                trigger_turn: Some(true),
                deliver_as: None,
            },
            None,
        )
        .await
        .unwrap();
    session.steer("first steer").await.unwrap();
    session.steer("second steer").await.unwrap();

    let items = session.snapshot().queue.items;
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].text, "first steer");
    assert_eq!(items[1].text, "second steer");

    // Reorder the user steering items while a custom notification is pending.
    session
        .queue()
        .move_item(&items[1].entry_id, Some(&items[0].entry_id))
        .await
        .unwrap();
    assert_eq!(
        session.snapshot().queue.steering,
        vec!["second steer", "first steer"]
    );

    release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), run)
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    let recorded = requests.requests();
    assert_eq!(recorded.len(), 3);
    let second = serde_json::to_string(&recorded[1].messages).unwrap();
    assert!(second.contains("bg-1 settled"));
    assert!(second.contains("second steer"));
    assert!(!second.contains("first steer"));
    let third = serde_json::to_string(&recorded[2].messages).unwrap();
    assert!(third.contains("first steer"));
    manager.shutdown().await.unwrap();
}
