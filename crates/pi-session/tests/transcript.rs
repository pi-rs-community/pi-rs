use std::sync::Arc;

use pi_core::{CustomMessageContent, Message, Usage, UserMessage};
use pi_session::{
    ActiveToolsEntry, AgentMessage, CompactionEntry, CustomMessageEntry, ForkOptions, ForkPosition,
    ISOLATED_CONTEXT_TYPE, InMemorySessionRepository, MAIN_LANE, SessionContextBuildOptions,
    SessionEntry, SessionHeader, SessionRepository, SessionStore, aggregate_document_usage,
    decode_jsonl_bytes, decode_jsonl_transcript_bytes,
};
use serde_json::{Value, json};

fn raw_json(value: Value) -> Arc<serde_json::value::RawValue> {
    Arc::from(serde_json::value::to_raw_value(&value).unwrap())
}

fn assert_projection_matches_bytes(bytes: &[u8]) {
    let raw: Arc<[u8]> = Arc::from(bytes);
    let full = decode_jsonl_bytes(Arc::clone(&raw))
        .unwrap()
        .into_document();
    let transcript = decode_jsonl_transcript_bytes(raw).unwrap();
    assert_eq!(transcript.header, full.header);
    assert_eq!(transcript.name, full.name);
    assert_eq!(transcript.context, full.context().unwrap());
    assert_eq!(transcript.usage, aggregate_document_usage(&full));
    assert_eq!(
        transcript
            .branch
            .iter()
            .map(|entry| &entry.id)
            .collect::<Vec<_>>(),
        full.branch()
            .unwrap()
            .iter()
            .map(|entry| &entry.id)
            .collect::<Vec<_>>()
    );
}

fn assert_projection_matches(log: &SessionStore) {
    let encoded = log.encode_jsonl().unwrap();
    assert_projection_matches_bytes(encoded.as_bytes());
}

#[tokio::test]
async fn initial_tools_preserve_absence_empty_and_selection_across_projection_and_fork() {
    let repo = InMemorySessionRepository::new();
    let handle = tokio::runtime::Handle::current();
    for (name, initial) in [
        ("old-v4", None),
        ("empty", Some(vec![])),
        ("restricted", Some(vec!["read".to_string()])),
    ] {
        let mut header = SessionHeader::new(name);
        if let Some(tools) = &initial {
            header.metadata = Some(raw_json(json!({
                "pi-rs.initialToolSelection": {"schemaVersion": 1, "activeToolNames": tools}
            })));
        }
        let journal = repo.create(&header).await.unwrap();
        let log = SessionStore::deferred(header, journal, handle.clone()).unwrap();
        let root = log
            .append_message(Message::user(UserMessage::text("hello", 1)))
            .await
            .unwrap();
        let original = log.encode_jsonl().unwrap();
        let original_bytes: Arc<[u8]> = Arc::from(original.as_bytes());
        assert_eq!(log.context().unwrap().active_tool_names, initial);
        assert_eq!(
            decode_jsonl_transcript_bytes(Arc::clone(&original_bytes))
                .unwrap()
                .context
                .active_tool_names,
            initial
        );
        assert_eq!(
            decode_jsonl_bytes(original_bytes)
                .unwrap()
                .into_document()
                .context()
                .unwrap()
                .active_tool_names,
            initial
        );
        assert_eq!(
            log.encode_jsonl().unwrap(),
            original,
            "read never upgrades old journals"
        );

        for tools in [vec!["write".to_string()], vec![]] {
            log.append(SessionEntry::ActiveToolsChange(ActiveToolsEntry {
                active_tool_names: tools.clone(),
            }))
            .await
            .unwrap();
            assert_eq!(log.context().unwrap().active_tool_names, Some(tools));
            assert_projection_matches(&log);
        }
        assert_eq!(
            log.context_at_with_options(Some(&root), &SessionContextBuildOptions::default())
                .unwrap()
                .active_tool_names,
            initial
        );
        let document = log.load().unwrap();
        assert_eq!(
            document
                .context_at_with_options(Some(&root), &SessionContextBuildOptions::default())
                .unwrap()
                .active_tool_names,
            initial
        );
        for (kind, options, expected) in [
            (
                "branch",
                ForkOptions::Branch {
                    entry_id: Some(root.clone()),
                    position: Some(ForkPosition::At),
                },
                initial.clone(),
            ),
            ("tree", ForkOptions::Tree, Some(vec![])),
        ] {
            let prepared = log
                .prepare_fork(SessionHeader::new(format!("{name}-{kind}")), &options)
                .unwrap();
            let staged = repo.fork(prepared).await.unwrap();
            let (opened, guard) = staged.into_parts();
            assert!(opened.is_prevalidated());
            guard.commit();
            let fork = SessionStore::from_opened(opened, handle.clone()).unwrap();
            assert_eq!(fork.context().unwrap().active_tool_names, expected);
            assert_eq!(
                fork.context_at_with_options(Some(&root), &SessionContextBuildOptions::default())
                    .unwrap()
                    .active_tool_names,
                initial
            );
            assert_projection_matches(&fork);
        }
    }
}

#[tokio::test]
async fn malformed_initial_tool_metadata_is_rejected_without_rewriting_the_journal() {
    let handle = tokio::runtime::Handle::current();
    for (index, value) in [
        json!(null),
        json!({"schemaVersion": 2, "activeToolNames": []}),
        json!({"schemaVersion": 1}),
        json!({"schemaVersion": 1, "activeToolNames": null}),
        json!({"schemaVersion": 1, "activeToolNames": [1]}),
    ]
    .into_iter()
    .enumerate()
    {
        let mut header = SessionHeader::new(format!("invalid-{index}"));
        header.metadata = Some(raw_json(json!({"pi-rs.initialToolSelection": value})));
        let bytes = format!("{}\n", serde_json::to_string(&header).unwrap());
        let raw: Arc<[u8]> = Arc::from(bytes.as_bytes());
        assert!(SessionStore::ephemeral(header, handle.clone()).is_err());
        assert!(decode_jsonl_bytes(Arc::clone(&raw)).is_err());
        assert!(decode_jsonl_transcript_bytes(raw).is_err());
    }
}

#[tokio::test]
async fn transcript_omits_opaque_state_but_preserves_displayed_messages_and_wire_extensions() {
    let log = SessionStore::ephemeral(
        SessionHeader::new("test"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let opaque = json!({"instructions": "large state ".repeat(100_000)});
    log.append_custom_entry("extension.state", Some(raw_json(opaque.clone())))
        .await
        .unwrap();
    let wire = json!({
        "role": "user", "timestamp": 2,
        "content": [{"type": "text", "text": "hello", "futureField": true}],
        "futureMessage": {"kept": true}
    });
    log.append_message(AgentMessage::custom(raw_json(wire.clone())).unwrap())
        .await
        .unwrap();
    log.append(SessionEntry::CustomMessage(Box::new(CustomMessageEntry {
        custom_type: "extension.notice".into(),
        content: CustomMessageContent::Text("visible notice".into()),
        display: true,
        details: Some(raw_json(json!({"kept": "details"}))),
    })))
    .await
    .unwrap();
    log.set_name(Some("saved name".into())).await.unwrap();
    let before = log.encode_jsonl().unwrap();

    assert_projection_matches(&log);
    let raw: Arc<[u8]> = Arc::from(before.as_bytes());
    let transcript = decode_jsonl_transcript_bytes(Arc::clone(&raw)).unwrap();
    assert!(
        matches!(transcript.branch[0].entry.as_ref(), SessionEntry::Custom(entry) if entry.data.is_none())
    );
    assert_eq!(
        serde_json::to_value(&transcript.context.messages[0]).unwrap(),
        wire
    );
    assert_eq!(transcript.context.runtime_messages().len(), 2);
    assert_eq!(log.encode_jsonl().unwrap(), before);
    let full = decode_jsonl_bytes(raw).unwrap().into_document();
    assert!(
        matches!(full.entries[0].entry.as_ref(), SessionEntry::Custom(entry) if entry.data.as_ref().is_some_and(|data| serde_json::from_str::<Value>(data.get()).unwrap() == opaque))
    );
}

#[tokio::test]
async fn transcript_preserves_branch_compaction_and_native_inherited_context() {
    let log = SessionStore::ephemeral(
        SessionHeader::new("test"),
        tokio::runtime::Handle::current(),
    )
    .unwrap();
    let seed = log
        .append_custom_entry(
            ISOLATED_CONTEXT_TYPE,
            Some(raw_json(json!({
                "parentSessionId": "parent", "messages": [{"role": "user", "content": "inherited", "timestamp": 1}]
            }))),
        )
        .await
        .unwrap();
    log.append_message(Message::user(UserMessage::text("abandoned branch", 2)))
        .await
        .unwrap();
    log.branch(Some(&seed)).await.unwrap();
    log.append_message(Message::user(UserMessage::text("selected branch", 3)))
        .await
        .unwrap();
    assert_projection_matches(&log);
    assert_eq!(
        decode_jsonl_transcript_bytes(Arc::from(log.encode_jsonl().unwrap().into_bytes()))
            .unwrap()
            .context
            .runtime_messages()
            .len(),
        2
    );
    log.append(SessionEntry::compaction(CompactionEntry {
        first_kept_entry_id: None,
        from_hook: None,
        system_message: None,
        summary: "summary".into(),
        retained_tail: vec![
            AgentMessage::from_message(Message::user(UserMessage::text("retained", 3))).unwrap(),
        ],
        retained_entry_ids: vec![],
        tokens_before: 100,
        details: None,
        usage: Some(Usage {
            input: 10,
            output: 5,
            total_tokens: 15,
            ..Usage::default()
        }),
    }))
    .await
    .unwrap();
    log.append_custom_entry(
        "extension.state",
        Some(raw_json(json!({"ignored": "after summary"}))),
    )
    .await
    .unwrap();
    log.append_record(pi_session::NewLaneRecord {
        id: "adjustment".into(),
        lane: MAIN_LANE.into(),
        record: Arc::new(pi_session::LaneRecordEntry::Usage(
            pi_session::UsageRecord {
                usage: pi_session::SessionUsage {
                    input: 2,
                    total_tokens: 2,
                    ..Default::default()
                },
                attribution: pi_session::UsageAttribution::Adjustment {
                    run_id: None,
                    entry_id: None,
                    details: None,
                },
            },
        )),
    })
    .await
    .unwrap();
    assert_projection_matches(&log);
    assert_eq!(
        decode_jsonl_transcript_bytes(Arc::from(log.encode_jsonl().unwrap().into_bytes()))
            .unwrap()
            .usage
            .total_tokens,
        17
    );
}

#[test]
fn transcript_validates_custom_entry_structure_and_ignores_only_a_torn_final_append() {
    let header = serde_json::to_string(&SessionHeader::new("test")).unwrap();
    // Sorted keys also exercise alternate field ordering in the fast reader.
    let valid = json!({"kind": "entry", "type": "custom", "customType": "extension.state",
        "seq": 1, "id": "one", "parentId": null, "lane": "main", "timestamp": 1,
        "data": {"nested": [1, {"large": "some state"}]}});
    for change in [
        json!({"seq": 2}),
        json!({"parentId": "missing"}),
        json!({"lane": null}),
        json!({"customType": 42}),
        json!({"timestamp": -1}),
        json!({"type": "unknown"}),
    ] {
        let mut invalid = valid.clone();
        invalid
            .as_object_mut()
            .unwrap()
            .extend(change.as_object().unwrap().clone());
        let bytes = format!("{header}\n{invalid}\n");
        let raw: Arc<[u8]> = Arc::from(bytes.into_bytes());
        assert!(decode_jsonl_bytes(Arc::clone(&raw)).is_err(), "{change}");
        assert!(decode_jsonl_transcript_bytes(raw).is_err(), "{change}");
    }
    for tail in ["", "\n", "\n{\"kind\":\"entry\",\"data\":{"] {
        let bytes = format!("{header}\n{valid}{tail}");
        assert_projection_matches_bytes(bytes.as_bytes());
    }
    let duplicate = format!("{header}\n{valid}\n{valid}\n");
    assert!(decode_jsonl_transcript_bytes(Arc::from(duplicate.into_bytes())).is_err());
    let invalid_middle = format!("{header}\n{{\"data\":{{\n{valid}\n");
    assert!(decode_jsonl_transcript_bytes(Arc::from(invalid_middle.into_bytes())).is_err());
}

#[tokio::test]
async fn transcript_preserves_context_edits_and_configuration_across_parallel_replay() {
    let repo = InMemorySessionRepository::new();
    let header = SessionHeader::new("test");
    let journal = repo.create(&header).await.unwrap();
    let log = SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
    let target = log
        .append_message(Message::user(UserMessage::text("original", 1)))
        .await
        .unwrap();
    for _ in 0..2_100 {
        log.append_custom_entry(
            "extension.state",
            Some(raw_json(json!({"data": "x".repeat(600)}))),
        )
        .await
        .unwrap();
    }
    log.append(SessionEntry::context_edit(pi_session::ContextEditEntry {
        target_id: target,
        replacement: Some(pi_session::ContextEditReplacement {
            content: CustomMessageContent::Text("edited".into()),
        }),
    }))
    .await
    .unwrap();
    log.append(SessionEntry::ModelChange(pi_session::ModelChangeEntry {
        provider: pi_core::ProviderId::new("provider"),
        model_id: pi_core::ModelId::new("model"),
    }))
    .await
    .unwrap();
    log.append(SessionEntry::ThinkingLevelChange(
        pi_session::ThinkingLevelEntry {
            thinking_level: "high".into(),
        },
    ))
    .await
    .unwrap();
    log.append(SessionEntry::ActiveToolsChange(
        pi_session::ActiveToolsEntry {
            active_tool_names: vec!["read".into()],
        },
    ))
    .await
    .unwrap();
    log.materialize().await.unwrap();
    assert_projection_matches(&log);
    let transcript =
        decode_jsonl_transcript_bytes(Arc::from(log.encode_jsonl().unwrap().into_bytes())).unwrap();
    assert!(
        transcript
            .branch
            .iter()
            .all(|record| match record.entry.as_ref() {
                SessionEntry::Custom(custom) => custom.data.is_none(),
                _ => true,
            })
    );
    assert_eq!(transcript.context.thinking_level, "high");
    assert_eq!(
        transcript.context.active_tool_names,
        Some(vec!["read".into()])
    );
    assert!(
        matches!(&transcript.context.runtime_messages()[0], Message::User(message)
        if message.content == UserMessage::text("edited", 1).content)
    );
}
