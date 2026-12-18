use std::sync::Arc;

use pi_session::{
    CompactionEntry, CustomEntry, InMemorySessionRepository, ProvisionedEntry, SessionEntry,
    SessionHeader, SessionRepository, SessionStore, decode_jsonl_bytes,
};
use serde_json::json;

fn checkpoint(boundary: Option<&str>) -> CompactionEntry {
    serde_json::from_value(json!({
        "summary":"checkpoint", "retainedTail":[], "tokensBefore":5,
        "firstKeptEntryId":boundary,
    }))
    .unwrap()
}

fn metadata() -> SessionEntry {
    SessionEntry::Custom(CustomEntry {
        custom_type: "metadata".into(),
        data: None,
    })
}

async fn open_encoded(repo: &InMemorySessionRepository, id: &str) -> String {
    SessionStore::from_opened(
        repo.open(id).await.unwrap(),
        tokio::runtime::Handle::current(),
    )
    .unwrap()
    .encode_jsonl()
    .unwrap()
}

#[tokio::test]
async fn compaction_boundary_must_be_on_selected_branch_before_single_or_batch_append() {
    let repo = InMemorySessionRepository::new();
    let header = SessionHeader::new("provenance");
    let journal = repo.create(&header).await.unwrap();
    let log = SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
    log.materialize().await.unwrap();
    let root = log.append_session_record(metadata()).await.unwrap();
    let foreign = log.append_session_record(metadata()).await.unwrap();
    log.branch(Some(&root.id)).await.unwrap();
    log.append_session_record(metadata()).await.unwrap();
    for id in [&foreign.id, "missing"] {
        let before = open_encoded(&repo, "provenance").await;
        let count = log.load().unwrap().entries.len();
        let error = log
            .append_session_record(SessionEntry::compaction(checkpoint(Some(id))))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not an ancestor"), "{error}");
        let error = log
            .append_batch([metadata(), SessionEntry::compaction(checkpoint(Some(id)))])
            .await
            .unwrap_err();
        assert!(error.to_string().contains("not an ancestor"), "{error}");
        assert_eq!(log.load().unwrap().entries.len(), count);
        assert_eq!(open_encoded(&repo, "provenance").await, before);
    }
    log.append_batch([
        metadata(),
        SessionEntry::compaction(checkpoint(Some(&root.id))),
    ])
    .await
    .unwrap();
    let before = open_encoded(&repo, "provenance").await;
    let replayed = decode_jsonl_bytes(Arc::from(before.clone().into_bytes()))
        .unwrap()
        .into_document();
    assert_eq!(replayed.entries, log.load().unwrap().entries);
    assert_eq!(
        repo.read_document("provenance").await.unwrap().entries,
        log.load().unwrap().entries
    );
    assert_eq!(
        open_encoded(&repo, "provenance").await,
        before,
        "replay must not rewrite history"
    );
}

#[tokio::test]
async fn old_checkpoint_omission_and_imported_retain_none_self_identity_are_lossless() {
    let repo = InMemorySessionRepository::new();
    let header = SessionHeader::new("provenance");
    let journal = repo.create(&header).await.unwrap();
    let log = SessionStore::deferred(header, journal, tokio::runtime::Handle::current()).unwrap();
    log.materialize().await.unwrap();
    let old: CompactionEntry = serde_json::from_value(json!({
        "summary":"old", "retainedTail":[], "tokensBefore":5,
    }))
    .unwrap();
    assert_eq!(old.first_kept_entry_id, None);
    assert!(
        serde_json::to_value(&old)
            .unwrap()
            .get("firstKeptEntryId")
            .is_none()
    );
    log.append_session_record(SessionEntry::compaction(old))
        .await
        .unwrap();
    let own = log
        .append_entry(
            ProvisionedEntry {
                id: "self".into(),
                entry: Arc::new(SessionEntry::compaction(checkpoint(Some("self")))),
            },
            pi_session::MAIN_LANE,
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&own).unwrap()["firstKeptEntryId"],
        "self"
    );
    let mut invalid = checkpoint(Some("invalid-self"));
    invalid.retained_tail.push(
        pi_session::AgentMessage::custom(Arc::from(
            serde_json::value::to_raw_value(&json!({
                "role":"user", "content":"retained", "timestamp":1,
            }))
            .unwrap(),
        ))
        .unwrap(),
    );
    assert!(
        log.append_entry(
            ProvisionedEntry {
                id: "invalid-self".into(),
                entry: Arc::new(SessionEntry::compaction(invalid)),
            },
            pi_session::MAIN_LANE
        )
        .await
        .is_err()
    );
    let encoded = open_encoded(&repo, "provenance").await;
    let replayed = decode_jsonl_bytes(Arc::from(encoded.into_bytes()))
        .unwrap()
        .into_document();
    assert_eq!(
        serde_json::to_value(replayed.entries.last().unwrap()).unwrap()["firstKeptEntryId"],
        "self"
    );
}
