use std::sync::Arc;

use pi_core::session::{AgentMessage, SessionEntry, SessionRecord};
use serde_json::json;

#[test]
fn replayed_standard_message_immediately_releases_shared_replay_bytes_and_preserves_wire_fields() {
    let expected = json!({
        "role": "user",
        "content": [{"type": "text", "text": "hello"}],
        "timestamp": 1,
        "piRs": {"displayText": "original input"},
        "unknown": [1, 2, 3]
    });
    let mut bytes = vec![b' '; 1024 * 1024];
    let start = bytes.len();
    bytes.extend(serde_json::to_vec(&expected).unwrap());
    let range = start..bytes.len();
    let source = Arc::<[u8]>::from(bytes);
    let weak_source = Arc::downgrade(&source);
    let replayed = AgentMessage::from_shared_raw_json(source.clone(), range).unwrap();

    assert!(!replayed.has_raw_backing());
    assert_eq!(replayed.display_text(), Some("original input"));
    assert_eq!(serde_json::to_value(&replayed).unwrap(), expected);
    drop(source);
    assert!(
        weak_source.upgrade().is_none(),
        "standard AgentMessage must not retain the shared 1 MiB replay buffer"
    );
    assert_eq!(serde_json::to_value(&replayed).unwrap(), expected);
}

#[test]
fn shared_record_immediately_releases_a_deep_original_replay_buffer() {
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let deep = format!("{}0{}", "[".repeat(512), "]".repeat(512));
            let expected = format!(
                r#"{{"role":"user","content":[{{"type":"text","text":"retained"}}],"timestamp":2,"deepUnknown":{deep},"unknown":{{"preserved":true}}}}"#
            );
            let mut bytes = vec![b' '; 1024 * 1024];
            let start = bytes.len();
            bytes.extend(expected.as_bytes());
            let range = start..bytes.len();
            let source = Arc::<[u8]>::from(bytes);
            let weak_source = Arc::downgrade(&source);
            let message = AgentMessage::from_shared_raw_json(Arc::clone(&source), range).unwrap();
            let record = Arc::new(SessionRecord {
                id: "entry-1".into(),
                seq: 1,
                parent_id: None,
                timestamp_ms: 2,
                entry: Arc::new(SessionEntry::message(message)),
                raw: None,
            });

            drop(source);
            assert!(weak_source.upgrade().is_none());

            let SessionEntry::Message(message_entry) = record.entry.as_ref() else {
                panic!("the record must remain a message entry");
            };
            assert!(!message_entry.message.has_raw_backing());
            assert_eq!(
                serde_json::to_string(&message_entry.message).unwrap(),
                expected
            );
        })
        .unwrap()
        .join()
        .unwrap();
}
