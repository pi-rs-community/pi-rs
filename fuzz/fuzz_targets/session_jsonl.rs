#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = pi_session_jsonl::decode_jsonl_slice(data);
    let _ = pi_session_jsonl::decode_jsonl_transcript_slice(data);
    let _ = pi_session_jsonl::decode_header_line(data, 1);
});
