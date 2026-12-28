use super::*;

#[tokio::test]
async fn initial_model_fallback_is_reported_to_the_frontend() {
    let session = Generation::create_ephemeral(
        scripted_runtime([]),
        SessionOptions::default()
            .initial_model_fallback_message(Some("using fallback model".to_string())),
    )
    .await
    .unwrap();

    let mut subscription = session.subscribe();
    let event = subscription.events.recv().await.unwrap();
    assert!(matches!(
        event.event,
        AgentSessionEvent::PluginNotice {
            message,
            level: crate::NoticeLevel::Warning,
        } if message == "using fallback model"
    ));
}
#[tokio::test]
async fn agent_settled_hooks_finish_before_the_product_event_and_isolate_failures() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let runtime = PiRuntime::builder()
        .plugin(FailingAgentSettledPlugin)
        .plugin(BlockingAgentSettledPlugin {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        })
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let mut subscription = session.subscribe();

    let submit = {
        let session = session.clone();
        tokio::spawn(async move { session.prompt("hello").await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(1), entered.notified())
        .await
        .unwrap();
    while let Ok(event) = subscription.events.try_recv() {
        assert!(!matches!(
            event.event,
            AgentSessionEvent::AgentSettled { .. }
        ));
    }

    release.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(1), submit)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let mut saw_settled = false;
    while let Ok(event) = subscription.events.try_recv() {
        saw_settled |= matches!(event.event, AgentSessionEvent::AgentSettled { .. });
    }
    assert!(saw_settled);
    assert!(
        session
            .runtime()
            .plugin_diagnostics()
            .iter()
            .any(|diagnostic| {
                diagnostic.plugin_id == PluginId::new("failing-agent-settled")
                    && diagnostic.hook.as_str() == "agent_settled"
                    && diagnostic.message.contains("intentional settled failure")
            })
    );
}
#[tokio::test]
async fn transformed_command_publishes_the_original_text_to_product_frontends() {
    let runtime = PiRuntime::builder()
        .plugin(ExpandingCommandPlugin)
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            provider_id: ProviderId::new("scripted"),
            model_id: ModelId::new("test"),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();
    let mut subscription = session.subscribe();

    session.prompt("/review accessibility").await.unwrap();

    let displayed = std::iter::from_fn(|| subscription.events.try_recv().ok()).find_map(|event| {
        match event.event {
            crate::AgentSessionEvent::Agent(event) => match *event {
                AgentEvent::MessageStart {
                    message: Message::User(user),
                } => Some(
                    user.content
                        .iter()
                        .filter_map(|block| match block {
                            ContentBlock::Text(text) => Some(text.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                ),
                _ => None,
            },
            _ => None,
        }
    });
    assert_eq!(displayed.as_deref(), Some("/review accessibility"));
}
#[tokio::test]
async fn prompt_emits_typed_product_run_and_provider_request_spans() {
    let sink = Arc::new(pi_telemetry::InMemoryTelemetrySink::default());
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
            "done".to_string(),
        )]))
        .agent_options(AgentOptions {
            telemetry: pi_telemetry::TelemetryContext::new(sink.clone()),
            ..AgentOptions::default()
        })
        .system_prompt(generic_system_prompt())
        .build()
        .unwrap();
    let session = Generation::create_ephemeral(runtime, Default::default())
        .await
        .unwrap();

    session.prompt("trace me").await.unwrap();

    let records = sink.records();
    assert_eq!(records.len(), 8, "{records:?}");
    assert!(matches!(
        &records[0],
        pi_telemetry::TelemetryRecord::Start { name, attributes, .. }
            if name == "pi.harness.run"
                && attributes["pi.operation.kind"] == "run"
                && attributes["pi.operation.recovery"] == false
    ));
    assert!(matches!(
        &records[1],
        pi_telemetry::TelemetryRecord::Start { name, .. } if name == "pi.harness.turn"
    ));
    assert!(matches!(
        &records[2],
        pi_telemetry::TelemetryRecord::Start { name, .. } if name == "pi.harness.step"
    ));
    assert!(matches!(
        &records[3],
        pi_telemetry::TelemetryRecord::Start { name, .. } if name == "pi.ai.request"
    ));
    assert!(matches!(
        &records[4],
        pi_telemetry::TelemetryRecord::End { name, .. } if name == "pi.ai.request"
    ));
    assert!(matches!(
        &records[5],
        pi_telemetry::TelemetryRecord::End { name, .. } if name == "pi.harness.step"
    ));
    assert!(matches!(
        &records[6],
        pi_telemetry::TelemetryRecord::End { name, .. } if name == "pi.harness.turn"
    ));
    assert!(matches!(
        &records[7],
        pi_telemetry::TelemetryRecord::End { name, attributes, status, .. }
            if name == "pi.harness.run"
                && attributes["pi.operation.outcome"] == "completed"
                && *status == pi_telemetry::SpanStatus::Ok
    ));
}
