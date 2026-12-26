//! Interface tests for generation-bound plugin capabilities.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use super::*;
use crate::{
    AbortHandle, AssistantMessage, ContentBlock, CustomMessageContent, Message, ModelId,
    ProviderId, StopReason, TextContent, Usage, UserMessage,
};
use async_trait::async_trait;
use pi_core::json::parse_raw_value;
use serde_json::value::RawValue;

struct StaticAccess {
    notices: Mutex<Vec<(NoticeLevel, String)>>,
    confirmations: Mutex<Vec<(String, String)>>,
}

#[async_trait]
impl UiContextAccess for StaticAccess {
    fn mode(&self) -> PluginContextResult<PresentationMode> {
        Ok(PresentationMode::Tui)
    }

    fn ui_notify(&self, level: NoticeLevel, message: String) -> PluginContextResult<()> {
        self.notices.lock().unwrap().push((level, message));
        Ok(())
    }

    fn has_ui(&self) -> PluginContextResult<bool> {
        Ok(true)
    }
    fn ui_command(&self, _owner: String, _command: crate::UiCommand) -> PluginContextResult<()> {
        Ok(())
    }
    async fn ui_surface_exchange(
        &self,
        frame: crate::UiSurfaceFrame,
    ) -> PluginContextResult<crate::UiSurfaceEvent> {
        let pi_plugin::UiNodeKind::Panel { title, child } = &frame.regions[0].root.kind else {
            panic!("expected dialog panel");
        };
        let pi_plugin::UiNodeKind::Column { children, .. } = &child.kind else {
            panic!("expected dialog content");
        };
        let pi_plugin::UiNodeKind::Text { text: message, .. } = &children[0].kind else {
            panic!("expected confirmation description");
        };
        self.confirmations
            .lock()
            .unwrap()
            .push((title.into(), message.into()));
        Ok(pi_plugin::UiSurfaceEvent::Interaction {
            region_id: "dialog".into(),
            node_id: "value".into(),
            event: pi_plugin::UiInteraction::Submit {
                value: parse_raw_value(b"0").unwrap(),
            },
            snapshot: pi_plugin::UiSurfaceSnapshot::default(),
            revision: frame.revision,
        })
    }
}

impl ModelsContextAccess for StaticAccess {}

#[async_trait]
impl SessionContextAccess for StaticAccess {
    fn session_snapshot(&self) -> PluginContextResult<SessionSnapshot> {
        let entry = SessionEntryView::new(
            "entry-1".to_string(),
            None,
            42,
            SessionEntryKind::Custom,
            parse_raw_value(br#"{"id":"entry-1","type":"custom","future":true}"#).unwrap(),
        )
        .expect("fixture entry raw value is within the plugin depth bound");
        Ok(SessionSnapshot::new(
            "session-1".to_string(),
            PathBuf::from("/sessions"),
            Some(PathBuf::from("/sessions/session-1.jsonl")),
            Some("demo".to_string()),
            Some("entry-1".to_string()),
            vec![entry.clone()],
            vec![entry],
            BTreeMap::from([("entry-1".to_string(), "checkpoint".to_string())]),
            parse_raw_value(br#"{"id":"session-1","future":true}"#).unwrap(),
        ))
    }

    fn session_name(&self) -> PluginContextResult<Option<String>> {
        Ok(Some("demo".to_string()))
    }

    fn session_entries(&self) -> PluginContextResult<Vec<Arc<RawValue>>> {
        Ok(vec![parse_raw_value(br#"{"id":"entry-1"}"#).unwrap()])
    }

    async fn complete(
        &self,
        _scope: PluginContextScope,
        request: DirectCompletionRequest,
        signal: crate::AbortSignal,
    ) -> PluginContextResult<AssistantMessage> {
        assert_eq!(request.system_prompt, "review");
        assert_eq!(request.messages.len(), 1);
        assert!(!signal.is_aborted());
        Ok(AssistantMessage {
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            content: vec![ContentBlock::Text(TextContent::new("{\"operations\":[]}"))],
            api: "test".to_string(),
            provider: ProviderId::new("test"),
            model: ModelId::new("test"),
            provider_thinking_level: None,
            response_model: None,
            response_id: None,
            diagnostics: None,
            usage: Usage::default(),
            stop_reason: StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            timestamp_ms: 0,
        })
    }

    async fn launch_isolated_session(
        &self,
        _scope: PluginContextScope,
        _request: IsolatedSessionRequest,
        _stops: Vec<pi_core::AbortSignal>,
    ) -> PluginContextResult<IsolatedSessionId> {
        Ok(IsolatedSessionId::new("isolated-1"))
    }

    async fn wait_for_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
    ) -> PluginContextResult<IsolatedSessionOutcome> {
        assert_eq!(id.as_str(), "isolated-1");
        Ok(IsolatedSessionOutcome {
            session_id: "child-session".to_string(),
            messages: Vec::new(),
            stop: IsolatedSessionStop::Completed,
            usage: Usage::default(),
        })
    }

    fn abort_isolated_session(
        &self,
        _scope: PluginContextScope,
        id: IsolatedSessionId,
    ) -> PluginContextResult<()> {
        assert_eq!(id.as_str(), "isolated-1");
        Ok(())
    }

    async fn new_session(
        &self,
        scope: PluginContextScope,
        _options: NewSessionOptions,
    ) -> PluginContextResult<PluginContextReplacement> {
        let access: Arc<dyn PluginContext> = Arc::new(StaticAccess {
            notices: Mutex::new(Vec::new()),
            confirmations: Mutex::new(Vec::new()),
        });
        Ok(PluginContextReplacement {
            cancelled: false,
            context: Some(PluginContextEpoch::new(access).handle(scope)),
        })
    }
}

fn access() -> Arc<StaticAccess> {
    Arc::new(StaticAccess {
        notices: Mutex::new(Vec::new()),
        confirmations: Mutex::new(Vec::new()),
    })
}

#[tokio::test]
async fn retired_model_operations_reject_before_validating_requests() {
    let epoch = PluginContextEpoch::new(access());
    let context = epoch.context();
    let command = epoch.command_context();
    epoch.retire();
    let (_, signal) = AbortHandle::new();
    let classifier = crate::ClassifierContext {
        state: Default::default(),
        images: Vec::new(),
        questions: Default::default(),
    };
    assert!(matches!(
        context
            .models
            .classify(
                ProviderId::new("test"),
                ModelId::new("test"),
                classifier,
                crate::ClassifierOptions::default(),
                signal.clone()
            )
            .await,
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        command
            .models
            .generate_images(
                ProviderId::new("test"),
                ModelId::new("test"),
                crate::ImagesContext { input: vec![] },
                crate::ImagesOptions::default(),
                signal
            )
            .await,
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        context.models.models_of_type(crate::ModelType::Image, None),
        Err(PluginContextError::Retired)
    ));
}

struct ReplacingAccess {
    old: Mutex<Option<PluginContextEpoch>>,
    next: PluginContextEpoch,
}

#[async_trait]
impl UiContextAccess for ReplacingAccess {}
impl ModelsContextAccess for ReplacingAccess {}

#[async_trait]
impl SessionContextAccess for ReplacingAccess {
    async fn new_session(
        &self,
        scope: PluginContextScope,
        _options: NewSessionOptions,
    ) -> PluginContextResult<PluginContextReplacement> {
        self.old.lock().unwrap().take().unwrap().retire();
        Ok(PluginContextReplacement {
            cancelled: false,
            context: Some(self.next.handle(scope)),
        })
    }

    async fn reload(
        &self,
        scope: PluginContextScope,
    ) -> PluginContextResult<PluginContextReplacement> {
        self.old.lock().unwrap().take().unwrap().retire();
        Ok(PluginContextReplacement {
            cancelled: false,
            context: Some(self.next.handle(scope)),
        })
    }
}

#[tokio::test]
async fn typed_context_calls_the_plugin_contract_without_json_round_trips() {
    let access = access();
    let trait_access: Arc<dyn PluginContext> = access.clone();
    let env = crate::Environment::builder()
        .metadata("app.tenant", &"acme")
        .unwrap()
        .build();
    let epoch = PluginContextEpoch::with_env(trait_access, env);
    let context = epoch.context();

    assert_eq!(context.ui.mode().unwrap(), PresentationMode::Tui);
    assert_eq!(
        context
            .session
            .env()
            .metadata::<String>("app.tenant")
            .unwrap()
            .as_deref(),
        Some("acme")
    );
    assert_eq!(context.session.name().unwrap().as_deref(), Some("demo"));
    assert_eq!(context.session.entries().unwrap().len(), 1);
    let snapshot = context.session.snapshot().unwrap();
    assert_eq!(snapshot.name(), Some("demo"));
    assert_eq!(snapshot.leaf().unwrap().id(), "entry-1");
    assert_eq!(snapshot.leaf().unwrap().kind(), &SessionEntryKind::Custom);
    assert_eq!(snapshot.label("entry-1"), Some("checkpoint"));
    assert_eq!(
        snapshot.raw_header().get().as_bytes(),
        br#"{"id":"session-1","future":true}"#
    );
    assert_eq!(
        snapshot.leaf().unwrap().raw().get().as_bytes(),
        br#"{"id":"entry-1","type":"custom","future":true}"#
    );

    let (_, signal) = AbortHandle::new();
    let direct = context
        .session
        .complete(
            DirectCompletionRequest {
                system_prompt: "review".to_string(),
                messages: vec![Message::user(UserMessage::text("history", 1))],
                model: None,
                thinking_level: None,
                max_output_tokens: Some(256),
            },
            signal,
        )
        .await
        .unwrap();
    assert!(matches!(
        direct.content.first(),
        Some(ContentBlock::Text(text)) if text.text == "{\"operations\":[]}"
    ));

    let isolated = context
        .session
        .launch_isolated_session(IsolatedSessionRequest::new(CustomMessageContent::Text(
            "inspect".to_string(),
        )))
        .await
        .unwrap();
    assert_eq!(isolated.id().as_str(), "isolated-1");
    isolated.abort().unwrap();
    assert_eq!(isolated.wait().await.unwrap().session_id, "child-session");

    context.ui.notify(NoticeLevel::Info, "ready").unwrap();
    assert_eq!(
        access.notices.lock().unwrap().as_slice(),
        &[(NoticeLevel::Info, "ready".to_string())]
    );
    assert!(
        context
            .ui
            .confirm("Replace session?", "The active session will change.")
            .await
            .unwrap()
    );
    assert_eq!(
        access.confirmations.lock().unwrap().as_slice(),
        &[(
            "Replace session?".to_string(),
            "The active session will change.".to_string()
        )]
    );

    let SessionReplacement::Replaced(replacement) = epoch
        .command_context()
        .session
        .create(NewSessionOptions::default())
        .await
        .unwrap()
    else {
        panic!("expected a replacement context");
    };
    assert_eq!(replacement.ui.mode().unwrap(), PresentationMode::Tui);
}

#[tokio::test]
async fn replacement_handoff_survives_old_epoch_retirement() {
    let next_access: Arc<dyn PluginContext> = access();
    let next = PluginContextEpoch::new(next_access);
    let access = Arc::new(ReplacingAccess {
        old: Mutex::new(None),
        next,
    });
    let old_access: Arc<dyn PluginContext> = access.clone();
    let old = PluginContextEpoch::new(old_access);
    *access.old.lock().unwrap() = Some(old.clone());
    let stale = old.context();

    let SessionReplacement::Replaced(replacement) = old
        .command_context()
        .session
        .create(NewSessionOptions::default())
        .await
        .unwrap()
    else {
        panic!("expected a replacement context");
    };

    assert!(matches!(stale.ui.mode(), Err(PluginContextError::Retired)));
    assert_eq!(replacement.ui.mode().unwrap(), PresentationMode::Tui);
}

#[tokio::test]
async fn reload_handoff_survives_old_epoch_retirement() {
    let next_access: Arc<dyn PluginContext> = access();
    let next = PluginContextEpoch::new(next_access);
    let access = Arc::new(ReplacingAccess {
        old: Mutex::new(None),
        next,
    });
    let old_access: Arc<dyn PluginContext> = access.clone();
    let old = PluginContextEpoch::new(old_access);
    *access.old.lock().unwrap() = Some(old.clone());
    let stale = old.context();

    let replacement = old.command_context().session.reload().await.unwrap();

    assert!(matches!(stale.ui.mode(), Err(PluginContextError::Retired)));
    assert_eq!(replacement.ui.mode().unwrap(), PresentationMode::Tui);
}

#[tokio::test]
async fn retired_epoch_rejects_stored_native_contexts() {
    let access: Arc<dyn PluginContext> = access();
    let epoch = PluginContextEpoch::new(access);
    let context = epoch.context();
    assert_eq!(context.ui.mode().unwrap(), PresentationMode::Tui);

    epoch.retire();
    assert!(matches!(
        context.session.set_active_tools(vec!["read".into()]).await,
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        context.session.tool_reaches_tools("codemode"),
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        epoch
            .command_context()
            .session
            .set_active_tools(vec![])
            .await,
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        epoch
            .command_context()
            .session
            .tool_reaches_tools("codemode"),
        Err(PluginContextError::Retired)
    ));
    assert!(matches!(
        context.ui.mode(),
        Err(PluginContextError::Retired)
    ));
}

#[tokio::test]
async fn async_write_capabilities_yield_and_complete_through_wrappers() {
    struct AsyncWriteAccess {
        events: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl UiContextAccess for AsyncWriteAccess {}

    #[async_trait]
    impl ModelsContextAccess for AsyncWriteAccess {
        async fn set_thinking_level(&self, level: crate::ThinkingLevel) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events
                .lock()
                .unwrap()
                .push(format!("thinking:{level:?}"));
            Ok(())
        }
    }

    #[async_trait]
    impl SessionContextAccess for AsyncWriteAccess {
        async fn append_entries(
            &self,
            entries: Vec<CustomEntryInput>,
        ) -> PluginContextResult<Vec<String>> {
            tokio::task::yield_now().await;
            let ids = entries
                .iter()
                .enumerate()
                .map(|(index, entry)| {
                    self.events
                        .lock()
                        .unwrap()
                        .push(format!("append:{}", entry.custom_type));
                    format!("id-{index}")
                })
                .collect();
            Ok(ids)
        }

        async fn append_entry_with_receipt(
            &self,
            entry: CustomEntryInput,
        ) -> PluginContextResult<CustomEntryReceipt> {
            tokio::task::yield_now().await;
            self.events
                .lock()
                .unwrap()
                .push(format!("receipt:{}", entry.custom_type));
            Ok(CustomEntryReceipt {
                id: "receipt-1".to_string(),
                sequence: 7,
                timestamp_ms: 123,
            })
        }

        async fn record_usage(
            &self,
            _usage: Usage,
            _details: Option<Arc<RawValue>>,
        ) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events.lock().unwrap().push("usage".to_string());
            Ok(())
        }

        async fn set_session_name(&self, name: String) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events.lock().unwrap().push(format!("name:{name}"));
            Ok(())
        }

        async fn set_label(
            &self,
            entry_id: String,
            label: Option<String>,
        ) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events
                .lock()
                .unwrap()
                .push(format!("label:{entry_id}:{label:?}"));
            Ok(())
        }

        async fn set_active_tools(&self, tool_names: Vec<String>) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events
                .lock()
                .unwrap()
                .push(format!("tools:{}", tool_names.join(",")));
            Ok(())
        }

        async fn send_message(
            &self,
            message: crate::CustomMessageInput,
            _options: SendMessageOptions,
            _stop: Option<pi_core::AbortSignal>,
        ) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events
                .lock()
                .unwrap()
                .push(format!("send_message:{}", message.custom_type));
            Ok(())
        }

        async fn send_user_message(
            &self,
            _content: CustomMessageContent,
            _options: SendUserMessageOptions,
        ) -> PluginContextResult<()> {
            tokio::task::yield_now().await;
            self.events.lock().unwrap().push("send_user".to_string());
            Ok(())
        }

        async fn send_to_isolated_session(
            &self,
            _scope: PluginContextScope,
            id: IsolatedSessionId,
            _content: CustomMessageContent,
        ) -> PluginContextResult<IsolatedMessageReceipt> {
            tokio::task::yield_now().await;
            self.events
                .lock()
                .unwrap()
                .push(format!("isolated_send:{}", id.as_str()));
            Ok(IsolatedMessageReceipt {
                accepted_as: IsolatedMessageDelivery::Mailbox,
                turn_id: None,
            })
        }

        async fn send_custom_to_isolated_session(
            &self,
            _scope: PluginContextScope,
            id: IsolatedSessionId,
            message: crate::CustomMessageInput,
        ) -> PluginContextResult<IsolatedMessageReceipt> {
            tokio::task::yield_now().await;
            self.events.lock().unwrap().push(format!(
                "isolated_custom:{}:{}",
                id.as_str(),
                message.custom_type
            ));
            Ok(IsolatedMessageReceipt {
                accepted_as: IsolatedMessageDelivery::Steer,
                turn_id: Some(IsolatedSessionTurnId::new("turn-1")),
            })
        }
    }

    let access = Arc::new(AsyncWriteAccess {
        events: Mutex::new(Vec::new()),
    });
    let epoch = PluginContextEpoch::new(access.clone());
    let context = epoch.context();

    context.session.append_entry("note", None).await.unwrap();
    let receipt = context
        .session
        .append_entry_with_receipt("marker", None)
        .await
        .unwrap();
    assert_eq!(receipt.id, "receipt-1");
    let ids = context
        .session
        .append_entries(vec![CustomEntryInput {
            custom_type: "batch".to_string(),
            data: None,
        }])
        .await
        .unwrap();
    assert_eq!(ids, vec!["id-0".to_string()]);
    context
        .session
        .record_usage(Usage::default(), None)
        .await
        .unwrap();
    context
        .session
        .set_active_tools(vec!["read".to_string()])
        .await
        .unwrap();
    context
        .session
        .send_message(
            crate::CustomMessageInput {
                custom_type: "notice".to_string(),
                content: CustomMessageContent::Text("hello".to_string()),
                display: true,
                details: None,
            },
            SendMessageOptions::default(),
        )
        .await
        .unwrap();

    let isolated = context
        .session
        .isolated_session_handle(IsolatedSessionId::new("child-1"));
    let iso_receipt = isolated
        .send_message(CustomMessageContent::Text("ping".to_string()))
        .await
        .unwrap();
    assert_eq!(iso_receipt.accepted_as, IsolatedMessageDelivery::Mailbox);
    let iso_custom = isolated
        .send_custom_message(crate::CustomMessageInput {
            custom_type: "custom-iso".to_string(),
            content: CustomMessageContent::Text("payload".to_string()),
            display: true,
            details: None,
        })
        .await
        .unwrap();
    assert_eq!(iso_custom.accepted_as, IsolatedMessageDelivery::Steer);

    let adapter = context
        .session
        .handle_for_adapter()
        .access_for_adapter()
        .unwrap();
    adapter
        .set_session_name("renamed".to_string())
        .await
        .unwrap();
    adapter
        .set_label("e1".to_string(), Some("mark".to_string()))
        .await
        .unwrap();
    adapter
        .send_user_message(
            CustomMessageContent::Text("user".to_string()),
            SendUserMessageOptions::default(),
        )
        .await
        .unwrap();
    adapter
        .set_thinking_level(crate::ThinkingLevel::High)
        .await
        .unwrap();

    assert_eq!(
        *access.events.lock().unwrap(),
        vec![
            "append:note",
            "receipt:marker",
            "append:batch",
            "usage",
            "tools:read",
            "send_message:notice",
            "isolated_send:child-1",
            "isolated_custom:child-1:custom-iso",
            "name:renamed",
            "label:e1:Some(\"mark\")",
            "send_user",
            "thinking:High",
        ]
    );
}

#[test]
fn epoch_retirement_releases_presentation_once() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct SurfaceAccess(AtomicUsize);
    impl UiContextAccess for SurfaceAccess {
        fn ui_retire(&self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    impl ModelsContextAccess for SurfaceAccess {}
    #[async_trait]
    impl SessionContextAccess for SurfaceAccess {}
    let access = Arc::new(SurfaceAccess(AtomicUsize::new(0)));
    let epoch = PluginContextEpoch::new(access.clone());
    epoch.retire();
    epoch.retire();
    assert_eq!(access.0.load(Ordering::SeqCst), 1);
}
