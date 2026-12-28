use super::*;

#[test]
fn pbbp2_frame_roundtrips_all_nine_fields_including_varints_and_repeated_headers() {
    let mut frame = Pbbp2Frame {
        seq_id: 0x1234_5678_9abc_def0,
        log_id: 9_876_543_210,
        service: -42,
        method: FRAME_METHOD_DATA,
        headers: vec![
            Pbbp2Header {
                key: HEADER_TYPE.to_owned(),
                value: MESSAGE_TYPE_EVENT.to_owned(),
            },
            Pbbp2Header {
                key: HEADER_MESSAGE_ID.to_owned(),
                value: "msg-roundtrip-1".to_owned(),
            },
            Pbbp2Header {
                key: HEADER_SUM.to_owned(),
                value: "2".to_owned(),
            },
        ],
        payload_encoding: "utf-8".to_owned(),
        payload_type: "application/json".to_owned(),
        payload: br#"{"event":"im.message.receive_v1","seq":1}"#.to_vec(),
        log_id_new: "log-new-uuid-0001".to_owned(),
    };

    assert_eq!(frame.header(HEADER_TYPE), Some(MESSAGE_TYPE_EVENT));
    frame.set_header(HEADER_SUM, "3");
    assert_eq!(frame.header(HEADER_SUM), Some("3"));
    frame.set_header(HEADER_BIZ_RT, "17");
    assert_eq!(frame.header(HEADER_BIZ_RT), Some("17"));
    assert_eq!(frame.headers.len(), 4);

    let encoded = frame.encode();
    // Verify exact protobuf tag bytes for fields 1..=9 are encoded on wire:
    // 1:varint=0x08, 2:varint=0x10, 3:varint=0x18, 4:varint=0x20,
    // 5:len=0x2a, 6:len=0x32, 7:len=0x3a, 8:len=0x42, 9:len=0x4a.
    assert_eq!(encoded[0], 0x08, "field 1 (seq_id) tag must be 0x08");
    for expected_tag in [0x08_u8, 0x10, 0x18, 0x20, 0x2a, 0x32, 0x3a, 0x42, 0x4a] {
        assert!(
            encoded.contains(&expected_tag),
            "encoded bytes missing expected protobuf tag 0x{expected_tag:02x}"
        );
    }

    let decoded = Pbbp2Frame::decode(&encoded).expect("decode 9-field pbbp2 frame");
    assert_eq!(decoded, frame);

    // Append unknown fields across all standard wire types (0=varint, 1=64-bit, 2=len, 5=32-bit)
    // and verify decoder skips them cleanly.
    let mut with_unknowns = encoded.clone();
    // field 15, wire type 0 (varint): (15 << 3) | 0 = 0x78, value 150 = [0x96, 0x01]
    with_unknowns.extend_from_slice(&[0x78, 0x96, 0x01]);
    // field 16, wire type 1 (64-bit): (16 << 3) | 1 = 0x81, 0x01 + 8 bytes
    with_unknowns.extend_from_slice(&[0x81, 0x01, 1, 2, 3, 4, 5, 6, 7, 8]);
    // field 17, wire type 2 (len-delimited): (17 << 3) | 2 = 0x8a, 0x01, len=3, "xyz"
    with_unknowns.extend_from_slice(&[0x8a, 0x01, 0x03, b'x', b'y', b'z']);
    // field 18, wire type 5 (32-bit): (18 << 3) | 5 = 0x95, 0x01 + 4 bytes
    with_unknowns.extend_from_slice(&[0x95, 0x01, 0xaa, 0xbb, 0xcc, 0xdd]);

    let decoded_with_unknowns =
        Pbbp2Frame::decode(&with_unknowns).expect("skip unknown wire types cleanly");
    assert_eq!(decoded_with_unknowns, frame);

    // Zero-valued control ping frame still encodes required fields 1..=4 for Feishu proto2 compatibility.
    let ping = Pbbp2Frame {
        seq_id: 0,
        log_id: 0,
        service: 0,
        method: FRAME_METHOD_CONTROL,
        headers: vec![Pbbp2Header {
            key: HEADER_TYPE.to_owned(),
            value: MESSAGE_TYPE_PING.to_owned(),
        }],
        ..Pbbp2Frame::default()
    };
    let ping_encoded = ping.encode();
    assert_eq!(
        &ping_encoded[..8],
        &[0x08, 0x00, 0x10, 0x00, 0x18, 0x00, 0x20, 0x00]
    );
    assert_eq!(Pbbp2Frame::decode(&ping_encoded).unwrap(), ping);

    // Truncated wire buffer returns error instead of panicking.
    assert!(Pbbp2Frame::decode(&encoded[..encoded.len() - 3]).is_err());
}

#[test]
fn set_header_deduplicates_duplicate_keys_and_matches_header_lookup() {
    let mut frame = Pbbp2Frame {
        seq_id: 7,
        log_id: 9,
        service: 42,
        method: FRAME_METHOD_DATA,
        headers: vec![
            Pbbp2Header {
                key: HEADER_TYPE.to_owned(),
                value: MESSAGE_TYPE_EVENT.to_owned(),
            },
            Pbbp2Header {
                key: HEADER_MESSAGE_ID.to_owned(),
                value: "msg-dup-1".to_owned(),
            },
            Pbbp2Header {
                key: HEADER_TYPE.to_owned(),
                value: MESSAGE_TYPE_CARD.to_owned(),
            },
            Pbbp2Header {
                key: HEADER_BIZ_RT.to_owned(),
                value: "1".to_owned(),
            },
            Pbbp2Header {
                key: HEADER_BIZ_RT.to_owned(),
                value: "2".to_owned(),
            },
        ],
        ..Pbbp2Frame::default()
    };

    assert_eq!(frame.header(HEADER_TYPE), Some(MESSAGE_TYPE_CARD));
    assert_eq!(frame.header(HEADER_BIZ_RT), Some("2"));

    frame.set_header(HEADER_TYPE, MESSAGE_TYPE_PONG);
    frame.set_header(HEADER_BIZ_RT, "42");

    assert_eq!(frame.header(HEADER_TYPE), Some(MESSAGE_TYPE_PONG));
    assert_eq!(frame.header(HEADER_BIZ_RT), Some("42"));
    assert_eq!(frame.header(HEADER_MESSAGE_ID), Some("msg-dup-1"));
    assert_eq!(
        frame
            .headers
            .iter()
            .filter(|header| header.key == HEADER_TYPE)
            .count(),
        1
    );
    assert_eq!(
        frame
            .headers
            .iter()
            .filter(|header| header.key == HEADER_BIZ_RT)
            .count(),
        1
    );
    assert_eq!(frame.headers.len(), 3);

    let roundtripped = Pbbp2Frame::decode(&frame.encode()).expect("decode deduplicated frame");
    assert_eq!(roundtripped, frame);
    assert_eq!(roundtripped.header(HEADER_TYPE), Some(MESSAGE_TYPE_PONG));
    assert_eq!(roundtripped.header(HEADER_BIZ_RT), Some("42"));
}

#[test]
fn fragment_assembler_reassembles_out_of_order_chunks_and_evicts_expired_partials() {
    let mut assembler = FragmentAssembler::new(Duration::from_secs(10));
    let t0 = Instant::now();

    // Single-fragment pass-through.
    assert_eq!(
        assembler.push("single", 1, 0, b"solo".to_vec(), t0),
        Some(b"solo".to_vec())
    );
    assert_eq!(assembler.len(), 0);

    // Out-of-order 3-part assembly with a duplicate chunk.
    assert_eq!(assembler.push("m1", 3, 2, b"-three".to_vec(), t0), None);
    assert_eq!(assembler.push("m1", 3, 0, b"one".to_vec(), t0), None);
    // Duplicate seq 2 must not count toward completion.
    assert_eq!(assembler.push("m1", 3, 2, b"-three".to_vec(), t0), None);
    assert_eq!(assembler.len(), 1);
    let assembled = assembler.push("m1", 3, 1, b"-two".to_vec(), t0);
    assert_eq!(assembled, Some(b"one-two-three".to_vec()));
    assert_eq!(assembler.len(), 0);

    // Partial message evicted once TTL elapses.
    assert_eq!(assembler.push("stale-1", 2, 0, b"part0".to_vec(), t0), None);
    assert_eq!(assembler.len(), 1);
    assert_eq!(assembler.evict_expired(t0 + Duration::from_secs(5)), 0);
    assert_eq!(assembler.len(), 1);

    let after_ttl = t0 + Duration::from_secs(11);
    // Pushing another message after TTL evicts `stale-1`.
    assert_eq!(
        assembler.push("fresh-1", 2, 0, b"hello".to_vec(), after_ttl),
        None
    );
    assert_eq!(assembler.len(), 1);
    // Late second fragment for `stale-1` starts fresh instead of combining with evicted chunk 0.
    assert_eq!(
        assembler.push("stale-1", 2, 1, b"part1".to_vec(), after_ttl),
        None
    );
    assert_eq!(assembler.len(), 2);
}
