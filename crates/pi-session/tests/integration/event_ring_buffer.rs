use std::sync::Arc;
use std::time::Duration;

use pi_agent::{AgentOptions, PiRuntime};
use pi_core::{ModelId, ProviderId};
use pi_session::{
    AgentSessionEvent, CreateSessionOptions, CursorDeliveryMode, NoticeLevel,
    PreparedSessionGeneration, SessionGenerationRequest, SessionManager, SessionOptions,
    SessionResetReason, SessionStreamPayload, SessionStreamUpdate,
};
use pi_test_support::ScriptedProviderPlugin;

fn test_manager() -> SessionManager {
    SessionManager::new(|request: SessionGenerationRequest| async move {
        let runtime = request
            .generation_overlay
            .apply_to(PiRuntime::builder())
            .provider(ScriptedProviderPlugin::scripted([]))
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()?;
        Ok(PreparedSessionGeneration::new(
            runtime,
            SessionOptions::default(),
        ))
    })
}

#[tokio::test]
async fn lossless_cursor_delivers_10k_burst_without_lag_error_while_ui_cursor_resets() {
    let manager = test_manager();
    let session = manager
        .create_session(CreateSessionOptions::ephemeral())
        .await
        .unwrap();

    let mut lossless = session.subscribe(CursorDeliveryMode::LosslessBackpressured {
        high_watermark: 1_024,
    });
    let mut ui = session.subscribe(CursorDeliveryMode::LossyUiReset);

    // Slow lossless consumer running concurrently while 10,000 events + a generation reload fire.
    let consumer = tokio::spawn(async move {
        let mut seen_notices = Vec::with_capacity(10_000);
        let mut saw_generation_changed = false;
        let mut prev_seq = 0u64;
        while seen_notices.len() < 10_000 || !saw_generation_changed {
            let update = tokio::time::timeout(Duration::from_secs(10), lossless.recv())
                .await
                .expect("lossless cursor timed out")
                .expect("lossless cursor closed prematurely");
            match update {
                SessionStreamUpdate::Event(ev) => {
                    assert!(
                        ev.seq > prev_seq,
                        "expected strictly monotonic seq: {} <= {}",
                        ev.seq,
                        prev_seq
                    );
                    prev_seq = ev.seq;
                    match &ev.payload {
                        SessionStreamPayload::Event(AgentSessionEvent::PluginNotice {
                            message,
                            ..
                        }) => {
                            if let Some(idx) = message.strip_prefix("burst:") {
                                seen_notices.push(idx.parse::<usize>().unwrap());
                            }
                        }
                        SessionStreamPayload::GenerationChanged { .. } => {
                            assert!(ev.epoch >= 1);
                            saw_generation_changed = true;
                        }
                        _ => {}
                    }
                    if seen_notices.len() % 512 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
                SessionStreamUpdate::Reset { reason, .. } => {
                    panic!("LosslessBackpressured cursor must never lag/reset, got {reason:?}");
                }
            }
        }
        seen_notices
    });

    for i in 0..5_000usize {
        session
            .notify_plugin_async(format!("burst:{i}"), NoticeLevel::Info)
            .await;
    }
    session.reload().await.unwrap();
    for i in 5_000..10_000usize {
        session
            .notify_plugin_async(format!("burst:{i}"), NoticeLevel::Info)
            .await;
    }

    let seen = consumer.await.unwrap();
    assert_eq!(seen.len(), 10_000);
    for (expected, actual) in seen.into_iter().enumerate() {
        assert_eq!(actual, expected, "out-of-order or dropped lossless event");
    }

    // Meanwhile the paused LossyUiReset cursor was lapped by >4,096 slots and must emit a clean Reset
    // carrying the latest epoch and Arc<AgentSessionSnapshot>.
    let ui_update = ui
        .try_recv()
        .expect("paused UI cursor should immediately yield Reset");
    match ui_update {
        SessionStreamUpdate::Reset {
            epoch,
            reason: SessionResetReason::Lagged { missed_events },
            snapshot,
            ..
        } => {
            assert_eq!(epoch, 1);
            assert!(missed_events > 0);
            assert!(Arc::ptr_eq(&snapshot, &session.snapshot_arc()));
        }
        other => panic!("expected Lagged Reset on UI cursor, got {other:?}"),
    }

    // Verify `wait_for_data_after` never loses a wakeup when an event is published BEFORE awaiting.
    let ring = Arc::clone(ui.ring());
    let seen_seq = ring.head_seq();
    session
        .notify_plugin_async("post-burst".into(), NoticeLevel::Info)
        .await;
    tokio::time::timeout(
        std::time::Duration::from_millis(100),
        ring.wait_for_data_after(seen_seq),
    )
    .await
    .expect("wait_for_data_after must return immediately when head_seq already advanced");

    manager.shutdown().await.unwrap();
}
