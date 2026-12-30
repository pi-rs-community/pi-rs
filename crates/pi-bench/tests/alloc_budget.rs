use std::sync::Arc;

use pi_agent::{AgentOptions, PiRuntime, StreamAssembler};
use pi_bench::{CountingAlloc, measure_allocations};
use pi_core::{ModelId, ProviderId, ResponseMetadata, StopReason, StreamEvent, Usage};
use pi_session::{CompactionSettings, CursorDeliveryMode, Session, SessionHeader, SessionOptions};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc::new();

#[test]
fn streaming_token_delta_without_hooks_stays_within_allocation_budget() {
    const DELTAS: usize = 1_000;

    // 1. Hot-path StreamAssembler steady-state budget: <= 2 heap allocations per TextDelta.
    let mut assembler = StreamAssembler::default();
    assembler
        .push(StreamEvent::start(ResponseMetadata::new(
            ProviderId::new("scripted"),
            ModelId::new("test"),
            "scripted",
            1,
        )))
        .unwrap();
    assembler
        .push(StreamEvent::TextStart { content_index: 0 })
        .unwrap();

    // Seed buffer growth with 256 warm-up tokens so steady-state reallocations don't skew delta count.
    for i in 0..256 {
        let _ = assembler
            .push(StreamEvent::TextDelta {
                content_index: 0,
                delta: format!("warm{i:04} "),
            })
            .unwrap();
    }
    let deltas: Vec<StreamEvent> = (0..DELTAS)
        .map(|i| StreamEvent::TextDelta {
            content_index: 0,
            delta: format!("tok{i:04} "),
        })
        .collect();

    let (updates, stats) = measure_allocations(|| {
        let mut count = 0usize;
        for ev in deltas {
            let update = assembler.push(ev).unwrap();
            if update.update.is_some() {
                count += 1;
            }
        }
        count
    });
    assert_eq!(updates, DELTAS);
    let allocs_per_delta = stats.alloc_count as f64 / DELTAS as f64;
    assert!(
        stats.alloc_count > 0,
        "CountingAlloc must observe real allocations: {stats:?}"
    );
    assert!(
        allocs_per_delta <= 2.0,
        "StreamAssembler exceeded <= 2 allocs/delta budget ({allocs_per_delta:.2}/delta): {stats:?}"
    );

    // 2. End-to-end Session streaming with attached live RPC (lossless) + TUI (lossy) ring cursors.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("alloc-stream.jsonl");
        let opened =
            pi_session_store::create_jsonl_journal(&path, SessionHeader::new("alloc-stream"), &[])
                .await
                .unwrap();

        let mut events = vec![
            StreamEvent::start(ResponseMetadata::new(
                ProviderId::new("scripted"),
                ModelId::new("test"),
                "scripted",
                1,
            )),
            StreamEvent::TextStart { content_index: 0 },
        ];
        events.extend((0..DELTAS).map(|i| StreamEvent::TextDelta {
            content_index: 0,
            delta: format!("d{i} "),
        }));
        events.extend([
            StreamEvent::TextEnd {
                content_index: 0,
                text_signature: None,
            },
            StreamEvent::done(StopReason::Stop, Usage::default()),
        ]);

        let runtime = PiRuntime::builder()
            .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Events(
                events,
            )]))
            .agent_options(AgentOptions::default())
            .build()
            .unwrap();
        let session = Session::open_standalone(
            runtime,
            opened,
            SessionOptions::default().compaction(CompactionSettings {
                enabled: false,
                ..CompactionSettings::default()
            }),
        )
        .await
        .unwrap();

        let mut rpc_cursor = session.subscribe(CursorDeliveryMode::LosslessBackpressured {
            high_watermark: 2_048,
        });
        let mut tui_cursor = session.subscribe(CursorDeliveryMode::LossyUiReset);

        let rpc_task = tokio::spawn(async move {
            let mut count = 0usize;
            while let Some(item) = rpc_cursor.recv().await {
                if let pi_session::SessionStreamUpdate::Event(ev) = item {
                    match &ev.payload {
                        pi_session::SessionStreamPayload::Event(
                            pi_session::AgentSessionEvent::Agent(agent_ev),
                        ) if matches!(
                            agent_ev.as_ref(),
                            pi_core::AgentEvent::MessageUpdate { .. }
                        ) =>
                        {
                            count += 1;
                        }
                        pi_session::SessionStreamPayload::Event(
                            pi_session::AgentSessionEvent::AgentEnd { .. },
                        ) => break,
                        _ => {}
                    }
                }
            }
            count
        });
        let tui_task = tokio::spawn(async move {
            let mut count = 0usize;
            while let Some(item) = tui_cursor.recv().await {
                if let pi_session::SessionStreamUpdate::Event(ev) = item {
                    match &ev.payload {
                        pi_session::SessionStreamPayload::Event(
                            pi_session::AgentSessionEvent::Agent(agent_ev),
                        ) if matches!(
                            agent_ev.as_ref(),
                            pi_core::AgentEvent::MessageUpdate { .. }
                        ) =>
                        {
                            count += 1;
                        }
                        pi_session::SessionStreamPayload::Event(
                            pi_session::AgentSessionEvent::AgentEnd { .. },
                        ) => break,
                        _ => {}
                    }
                }
            }
            count
        });

        let (prompt_res, session_stats) = measure_allocations(|| {
            tokio::task::block_in_place(|| {
                tokio::runtime::Handle::current().block_on(session.prompt("stream"))
            })
        });
        assert!(prompt_res.is_ok(), "prompt failed: {prompt_res:?}");
        let rpc_updates = rpc_task.await.unwrap();
        let tui_updates = tui_task.await.unwrap();
        assert!(
            rpc_updates >= DELTAS,
            "RPC cursor missed MessageUpdate deltas: {rpc_updates} < {DELTAS}"
        );
        assert!(
            tui_updates > 0,
            "TUI cursor received 0 MessageUpdate deltas"
        );
        // Zero-clone Arc fanout keeps full end-to-end session + dual-cursor peak live memory small.
        assert!(
            session_stats.peak_live_bytes < 16 * 1024 * 1024,
            "excessive peak live bytes during 1000-token stream: {session_stats:?}"
        );
        let _ = Arc::new(session.close().await);
    });
}
