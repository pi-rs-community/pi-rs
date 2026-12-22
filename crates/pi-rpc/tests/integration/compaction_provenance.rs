//! Exact current-Pi source cut IDs survive generation, persistence, forks and RPC.
use pi_agent::AgentOptions;
use pi_core::{ModelId, ProviderId};
use pi_rpc::json_wire::{session_document_entries_json, session_event_json};
use pi_runtime::PiRuntime;
use pi_session::{
    AgentMessage, AgentSessionEvent, ForkOptions, InMemorySessionRepository, Session, SessionEntry,
    SessionHeader, SessionOptions, SessionRecord, SessionRepository, SessionStore,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn, raw_json_value};
use serde_json::{Value, json};

#[tokio::test]
async fn current_oracle_invisible_cut_survives_live_persisted_rpc_replay_and_fork() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../pi-session/tests/fixtures/compaction-current-oracle.json"
    ))
    .unwrap();
    for name in [
        "metadata-before-turn-start",
        "recovery-two-turn-split",
        "repeated-compaction-retains-invisible-metadata-cut",
        "repeated-compaction-retains-omitted-recovery-cut",
    ] {
        let case = fixture["cases"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == name)
            .unwrap();
        let summary = fixture["summaries"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == name)
            .unwrap();
        let boundary = summary["firstKeptEntryId"].as_str().unwrap();
        assert_eq!(summary["persistedFirstKeptEntryId"], boundary);
        let repo = InMemorySessionRepository::new();
        let header = SessionHeader::new(name);
        let journal = repo.create(&header).await.unwrap();
        let log =
            SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
        log.materialize().await.unwrap();
        let records: Vec<SessionRecord> =
            serde_json::from_str(&serde_json::to_string(&case["rustEntries"]).unwrap()).unwrap();
        for mut record in records {
            if let SessionEntry::Message(message) = std::sync::Arc::make_mut(&mut record.entry)
                && message.message.role() == "assistant"
            {
                let mut value = serde_json::to_value(&message.message).unwrap();
                value["provider"] = json!("scripted");
                value["model"] = json!("test");
                message.message = AgentMessage::custom(raw_json_value(&value)).unwrap();
            }
            log.append_entry(record.provisioned(), pi_session::MAIN_LANE)
                .await
                .unwrap();
        }
        drop(log);
        let plugin = ScriptedProviderPlugin::scripted(
            summary["requests"]
                .as_array()
                .unwrap()
                .iter()
                .map(|_| ScriptedTurn::Text("summary".into())),
        );
        let runtime = PiRuntime::builder()
            .provider(plugin)
            .agent_options(AgentOptions {
                provider_id: ProviderId::new("scripted"),
                model_id: ModelId::new("test"),
                ..AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Session::open_standalone(
            runtime,
            repo.open(name).await.unwrap(),
            SessionOptions::default()
                .compaction(serde_json::from_value(case["settings"].clone()).unwrap()),
        )
        .await
        .unwrap();
        let mut events = session.subscribe_run();
        let generated = session.compaction().compact(None).await.unwrap();
        assert_eq!(generated.first_kept_entry_id.as_deref(), Some(boundary));
        // Neither invisible cut is recoverable by matching the first retained snapshot.
        assert_ne!(
            generated
                .retained_entry_ids
                .first()
                .and_then(Option::as_deref),
            Some(boundary)
        );
        let mut end = None;
        let generation = session.current_generation();
        while let Ok(event) = events.events.try_recv() {
            if matches!(&event.event, AgentSessionEvent::CompactionEnd { .. }) {
                end =
                    session_event_json(event.event, &generation, event.run_id.as_deref()).unwrap();
            }
        }
        assert_eq!(end.unwrap()["result"]["firstKeptEntryId"], boundary);
        let live_context = session.history().context().unwrap().messages;
        let document = session.history().load().unwrap();
        let checkpoint = document.entries.last().unwrap();
        assert_eq!(
            serde_json::to_value(checkpoint).unwrap()["firstKeptEntryId"],
            boundary
        );
        assert_eq!(
            session_document_entries_json(&document)
                .unwrap()
                .last()
                .unwrap()["firstKeptEntryId"],
            boundary
        );
        session.close().await.unwrap();

        let opened = repo.open(name).await.unwrap();
        let (opened_header, replayed) = opened.into_state().unwrap();
        let document = replayed.document(&opened_header);
        assert_eq!(
            replayed.context(&opened_header).unwrap().messages,
            live_context
        );
        assert_eq!(
            session_document_entries_json(&document)
                .unwrap()
                .last()
                .unwrap()["firstKeptEntryId"],
            boundary
        );
        // Native forks preserve original entry IDs (only sequence numbers are reassigned).
        for (index, options) in [
            ForkOptions::Tree,
            ForkOptions::Branch {
                entry_id: None,
                position: None,
            },
        ]
        .into_iter()
        .enumerate()
        {
            let (fork_header, _, fork_state) = replayed
                .prepare_fork(
                    &opened_header,
                    SessionHeader::new(format!("fork-{index}")),
                    &options,
                )
                .unwrap()
                .into_parts();
            let document = fork_state.document(&fork_header);
            assert_eq!(
                fork_state.context(&fork_header).unwrap().messages,
                live_context
            );
            assert!(document.entries.iter().any(|record| record.id == boundary));
            assert_eq!(
                session_document_entries_json(&document)
                    .unwrap()
                    .last()
                    .unwrap()["firstKeptEntryId"],
                boundary
            );
        }
    }
}
