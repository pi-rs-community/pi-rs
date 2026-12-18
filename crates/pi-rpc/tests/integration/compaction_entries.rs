use pi_rpc::json_wire::session_document_entries_json;
use pi_session::{BranchSummaryEntry, CompactionEntry, SessionEntry, SessionHeader, SessionState};
use serde_json::{Value, json};

#[test]
fn history_projection_preserves_compaction_metadata_and_retain_none_identity() {
    let fixture: Value = serde_json::from_str(include_str!(
        "../../../pi-session/tests/fixtures/rpc-compaction-oracle.json"
    ))
    .unwrap();
    let raw = &fixture["imported"]["entry"];
    let header = SessionHeader::new("fixture");
    let mut state = SessionState::new();
    let payload: CompactionEntry = serde_json::from_value(raw.clone()).unwrap();
    // Preserve the imported record identity: its retain-none marker is self-referential.
    let (record, batch) = state
        .prepare_append_provisioned_entry(
            pi_session::ProvisionedEntry {
                id: raw["id"].as_str().unwrap().into(),
                entry: SessionEntry::compaction(payload).into(),
            },
            pi_session::MAIN_LANE,
        )
        .unwrap();
    state.apply(batch);
    let document = state.document(&header);
    let projected = session_document_entries_json(&document).unwrap();
    let entry = projected
        .iter()
        .find(|entry| entry["id"] == record.id)
        .unwrap();
    let mut system = raw["systemMessage"].clone();
    system["timestamp"] = json!(record.timestamp_ms);
    assert_eq!(entry.get("fromHook"), Some(&json!(false)));
    assert_eq!(entry["systemMessage"], system);
    // Pi persists the compaction's own ID when no old entry is retained. Its
    // runtime compact result may still return null; the two shapes are distinct.
    assert_eq!(entry["firstKeptEntryId"], record.id);
    assert!(entry.get("estimatedTokensAfter").is_none());

    for from_hook in [None, Some(false), Some(true)] {
        let (record, batch) = state
            .prepare_append_session_record(
                SessionEntry::branch_summary(BranchSummaryEntry {
                    from_hook,
                    from_id: record.id.clone(),
                    summary: "branch".into(),
                    details: None,
                    usage: None,
                }),
                pi_session::MAIN_LANE,
            )
            .unwrap();
        state.apply(batch);
        let projected = session_document_entries_json(&state.document(&header)).unwrap();
        let entry = projected
            .iter()
            .find(|entry| entry["id"] == record.id)
            .unwrap();
        assert_eq!(
            entry.get("fromHook").cloned(),
            from_hook.map(|value| json!(value))
        );
    }
}
