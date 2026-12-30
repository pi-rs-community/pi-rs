use pi_core::{Message, UserMessage};
use pi_session_core::{
    AgentMessage, MAIN_LANE, SessionEntry, SessionHeader, SessionMutation, SessionRecord,
};
use pi_session_store::{
    decode_header_line, decode_jsonl_slice, decode_jsonl_transcript_slice, encode_header_line,
    encode_mutation_line,
};
use proptest::prelude::*;
use std::sync::Arc;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    #[test]
    fn jsonl_codec_never_panics_on_arbitrary_bytes(bytes in prop::collection::vec(any::<u8>(), 0..1024)) {
        let _ = decode_jsonl_slice(&bytes);
        let _ = decode_jsonl_transcript_slice(&bytes);
        let _ = decode_header_line(&bytes, 1);
    }

    #[test]
    fn jsonl_valid_session_header_and_user_message_round_trip(
        id in "[a-zA-Z0-9_-]{1,32}",
        body in any::<String>(),
        ts in 0i64..10_000_000_000i64,
    ) {
        let mut header = SessionHeader::new(id.clone());
        header.created_at = ts;
        let record = SessionRecord {
            id: "msg-1".to_string(),
            seq: 1,
            parent_id: None,
            timestamp_ms: ts,
            entry: Arc::new(SessionEntry::message(
                AgentMessage::from_message(Message::user(UserMessage::text(body, ts))).unwrap(),
            )),
            raw: None,
        };
        let mutation = SessionMutation::Entry {
            lane: Some(MAIN_LANE.to_string()),
            record: Arc::new(record),
        };
        let mut encoded = encode_header_line(&header).unwrap();
        encoded.extend_from_slice(&encode_mutation_line(&mutation, 2).unwrap());

        let decoded = decode_jsonl_slice(&encoded).expect("valid encoded jsonl must decode");
        assert_eq!(decoded.header.id, id);
        assert_eq!(decoded.state.as_state().stats().message_count, 1);
    }
}
