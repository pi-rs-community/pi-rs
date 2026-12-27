//! Property-based state-machine invariants for Pi v4 session journals, torn-tail
//! crash recovery, fork preservation, and strict tool_call/tool_result pairing
//! across provider and runtime projections.

use std::collections::HashSet;
use std::sync::Arc;

use pi_core::{ContentBlock, Message, ModelSpec, PluginId, StopReason, ToolCall};
use pi_runtime::PiRuntime;
use pi_session::{
    AgentMessage, AutoRetrySettings, CompactionEntry, ForkOptions, JsonlTailRepair, MAIN_LANE,
    Session, SessionEntry, SessionHeader, SessionOptions, SessionStore, decode_jsonl_bytes,
};
use pi_test_support::{ScriptedProviderPlugin, ScriptedTurn};
use proptest::prelude::*;
use serde_json::{Value, json};

fn custom_wire_message(value: Value) -> AgentMessage {
    AgentMessage::custom(Arc::from(serde_json::value::to_raw_value(&value).unwrap())).unwrap()
}

fn assert_strict_projected_tool_pairing(messages: &[Message]) {
    let mut expected_tool_ids: Vec<String> = Vec::new();
    let mut seen_results: HashSet<String> = HashSet::new();

    for message in messages {
        match message {
            Message::System(_) if !expected_tool_ids.is_empty() => {
                panic!(
                    "system message interleaved inside pending tool batch: {expected_tool_ids:?}"
                );
            }
            Message::ToolResult(result) => {
                let id = result.tool_call_id.as_str().to_string();
                if expected_tool_ids.contains(&id) {
                    assert!(
                        seen_results.insert(id.clone()),
                        "duplicate tool_result for {id}"
                    );
                    if seen_results.len() == expected_tool_ids.len() {
                        expected_tool_ids.clear();
                        seen_results.clear();
                    }
                }
            }
            Message::Assistant(assistant) => {
                assert!(
                    expected_tool_ids.is_empty(),
                    "dangling tool_calls before next assistant message: expected {expected_tool_ids:?}, got only {seen_results:?}"
                );
                if !matches!(
                    assistant.stop_reason,
                    StopReason::Error | StopReason::Aborted
                ) {
                    for block in &assistant.content {
                        if let ContentBlock::ToolCall(call) = block {
                            expected_tool_ids.push(call.id.as_str().to_string());
                        }
                    }
                }
            }
            _ => {
                assert!(
                    expected_tool_ids.is_empty(),
                    "dangling tool_calls before non-tool message: expected {expected_tool_ids:?}, got only {seen_results:?}"
                );
            }
        }
    }
    assert!(
        expected_tool_ids.is_empty(),
        "dangling tool_calls at end of projected context: expected {expected_tool_ids:?}, got only {seen_results:?}"
    );
}

#[derive(Debug, Clone)]
enum StoreOp {
    UserMessage {
        tag: u32,
    },
    ToolTurn {
        call_count: usize,
    },
    BranchBack {
        steps_back: usize,
    },
    Compact,
    TearTail {
        cut_last_line_ratio: u8,
        strip_newline_only: bool,
    },
}

fn arb_store_op() -> impl Strategy<Value = StoreOp> {
    prop_oneof![
        (1u32..10_000).prop_map(|tag| StoreOp::UserMessage { tag }),
        (1usize..=3).prop_map(|call_count| StoreOp::ToolTurn { call_count }),
        (1usize..=4).prop_map(|steps_back| StoreOp::BranchBack { steps_back }),
        Just(StoreOp::Compact),
        (1u8..=99, any::<bool>()).prop_map(|(cut_last_line_ratio, strip_newline_only)| {
            StoreOp::TearTail {
                cut_last_line_ratio,
                strip_newline_only,
            }
        }),
    ]
}

fn tear_last_jsonl_line(bytes: &[u8], ratio: u8, strip_newline_only: bool) -> Vec<u8> {
    let trimmed = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    let Some(last_nl) = trimmed.iter().rposition(|&b| b == b'\n') else {
        // Never tear the mandatory line-1 session header itself.
        return bytes.to_vec();
    };
    let line_start = last_nl + 1;
    let line_len = trimmed.len().saturating_sub(line_start);
    if line_len == 0 {
        return bytes.to_vec();
    }
    if strip_newline_only {
        trimmed.to_vec()
    } else {
        let keep_in_line = ((line_len * usize::from(ratio)) / 100).min(line_len - 1);
        if keep_in_line == 0 {
            return bytes.to_vec();
        }
        trimmed[..line_start + keep_in_line].to_vec()
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    #[test]
    fn journal_survives_arbitrary_branch_compact_fork_and_torn_tail_sequences(
        ops in prop::collection::vec(arb_store_op(), 1..=20),
    ) {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let handle = rt.handle().clone();
        rt.block_on(async move {
            let mut log = SessionStore::ephemeral(SessionHeader::new("prop-session"), handle.clone()).unwrap();
            let mut committed_leaves: Vec<String> = Vec::new();
            let mut turn_seq = 0usize;

            for op in ops {
                match op {
                    StoreOp::UserMessage { tag } => {
                        let id = log
                            .append_message(custom_wire_message(json!({
                                "role": "user",
                                "content": format!("msg-{tag}"),
                                "timestamp": 1_700_000_000_000i64 + i64::from(tag),
                                "xUnknownExtension": { "tag": tag, "nested": [true, "ok"] }
                            })))
                            .await
                            .unwrap();
                        committed_leaves.push(id);
                    }
                    StoreOp::ToolTurn { call_count } => {
                        turn_seq += 1;
                        let mut content = Vec::with_capacity(call_count);
                        let mut call_ids = Vec::with_capacity(call_count);
                        for idx in 0..call_count {
                            let call_id = format!("call-{turn_seq}-{idx}");
                            call_ids.push(call_id.clone());
                            content.push(json!({
                                "type": "toolCall",
                                "id": call_id,
                                "name": "echo",
                                "arguments": { "index": idx }
                            }));
                        }
                        let assistant_id = log
                            .append_message(custom_wire_message(json!({
                                "role": "assistant",
                                "content": content,
                                "api": "openai-completions",
                                "provider": "scripted",
                                "model": "test",
                                "usage": {
                                    "input": 10,
                                    "output": 5,
                                    "cacheRead": 0,
                                    "cacheWrite": 0,
                                    "totalTokens": 15,
                                    "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
                                },
                                "stopReason": "toolUse",
                                "timestamp": 1_700_000_000_100i64 + turn_seq as i64
                            })))
                            .await
                            .unwrap();
                        committed_leaves.push(assistant_id);
                        for call_id in call_ids {
                            let id = log
                                .append_message(custom_wire_message(json!({
                                    "role": "toolResult",
                                    "toolCallId": call_id,
                                    "toolName": "echo",
                                    "content": [{ "type": "text", "text": "done" }],
                                    "isError": false,
                                    "timestamp": 1_700_000_000_200i64 + turn_seq as i64
                                })))
                                .await
                                .unwrap();
                            committed_leaves.push(id);
                        }
                    }
                    StoreOp::BranchBack { steps_back } => {
                        if !committed_leaves.is_empty() {
                            let target_idx = committed_leaves.len().saturating_sub(steps_back);
                            let target = committed_leaves[target_idx].clone();
                            if log.get_entry(&target).is_some() {
                                log.branch(Some(&target)).await.unwrap();
                            }
                        }
                    }
                    StoreOp::Compact => {
                        let _ = log.append(SessionEntry::compaction(CompactionEntry {
                            first_kept_entry_id: None,
                            from_hook: None,
                            system_message: None,
                            retained_entry_ids: Vec::new(),
                            summary: format!("compacted-{turn_seq}"),
                            retained_tail: Vec::new(),
                            tokens_before: 128,
                            details: None,
                            usage: None,
                        })).await.map(|id| committed_leaves.push(id));
                    }
                    StoreOp::TearTail { cut_last_line_ratio, strip_newline_only } => {
                        let encoded = log.encode_jsonl().unwrap();
                        let torn = tear_last_jsonl_line(
                            encoded.as_bytes(),
                            cut_last_line_ratio,
                            strip_newline_only,
                        );
                        let raw: Arc<[u8]> = Arc::from(torn);
                        // Read-only decode must tolerate torn tail and produce a valid document.
                        let decoded = decode_jsonl_bytes(Arc::clone(&raw)).unwrap();
                        let _doc = decode_jsonl_bytes(raw).unwrap().into_document();

                        // Reopen from decoded state so subsequent appends produce valid JSONL.
                        log = SessionStore::from_ephemeral_state(
                            decoded.header,
                            decoded.state.into_state(),
                            handle.clone(),
                        )
                        .unwrap();
                        let post_repair_id = log
                            .append_message(custom_wire_message(json!({
                                "role": "user",
                                "content": "post-repair",
                                "timestamp": 1_700_000_999_999i64,
                                "xUnknownExtension": { "recovered": true }
                            })))
                            .await
                            .unwrap();
                        committed_leaves.push(post_repair_id);
                        let repaired_encoded = log.encode_jsonl().unwrap();
                        let repaired_decoded =
                            decode_jsonl_bytes(Arc::from(repaired_encoded.into_bytes())).unwrap();
                        assert_eq!(repaired_decoded.tail_repair, JsonlTailRepair::None);
                    }
                }

                let ctx = log.context().unwrap();
                assert_strict_projected_tool_pairing(&ctx.provider_messages());
                assert_strict_projected_tool_pairing(&ctx.runtime_messages());
            }

            // Verify fork preserves valid pairing and unknown wire extensions.
            let mut fork_header = SessionHeader::new("forked-session");
            fork_header.parent_session_id = Some(log.id().to_string());
            let (fork_header, _, fork_state) = log
                .prepare_fork(fork_header, &ForkOptions::default())
                .unwrap()
                .into_parts();
            let forked = SessionStore::from_ephemeral_state(fork_header, fork_state, handle).unwrap();
            let forked_ctx = forked.context().unwrap();
            assert_strict_projected_tool_pairing(&forked_ctx.provider_messages());
            assert_strict_projected_tool_pairing(&forked_ctx.runtime_messages());

            for msg in &forked_ctx.messages {
                let raw = serde_json::to_value(msg).unwrap();
                if raw.get("content").and_then(Value::as_str) == Some("post-repair") {
                    assert_eq!(&raw["xUnknownExtension"], &json!({ "recovered": true }));
                }
            }
        });
    }
}

struct Catalog;

#[pi_provider_core::provider_plugin]
impl pi_provider_core::ProviderPlugin for Catalog {
    fn id(&self) -> PluginId {
        PluginId::new("prop-catalog")
    }

    fn register(
        &self,
        context: &mut pi_provider_core::ProviderRegisterContext<'_>,
    ) -> pi_contract::Result<()> {
        let mut model = ModelSpec::new("scripted", "test", "Test", "scripted");
        model.context_window = 100_000;
        model.max_tokens = 256;
        context.register_model(model)
    }
}

#[tokio::test]
async fn crashed_mid_tool_batch_reduces_idempotently_and_never_leaves_dangling_tool_calls() {
    let complete_bytes = {
        let plugin = ScriptedProviderPlugin::scripted([
            ScriptedTurn::ToolCalls(vec![ToolCall::new(
                "call-1",
                "echo",
                Arc::from(serde_json::value::to_raw_value(&json!({"text": "hi"})).unwrap()),
            )]),
            ScriptedTurn::Text("all done".into()),
        ]);
        let runtime = PiRuntime::builder()
            .provider(plugin)
            .provider(Catalog)
            .plugin(pi_test_support::TestToolsPlugin::new())
            .build()
            .unwrap();
        let session = Session::ephemeral(
            runtime,
            SessionOptions::default().retry(AutoRetrySettings {
                enabled: false,
                ..AutoRetrySettings::default()
            }),
        )
        .await
        .unwrap();
        session.prompt("run tool").await.unwrap();
        let encoded = session.history().encode_jsonl().unwrap().into_bytes();
        session.close().await.unwrap();
        encoded
    };

    let newline_positions: Vec<usize> = complete_bytes
        .iter()
        .enumerate()
        .filter_map(|(idx, &b)| (b == b'\n').then_some(idx + 1))
        .collect();
    assert!(newline_positions.len() >= 4);

    for &boundary in newline_positions.iter().skip(1) {
        let mut truncated = complete_bytes[..boundary].to_vec();
        truncated.extend_from_slice(br#"{"seq":999999,"kind":"entry"#);
        let decoded = decode_jsonl_bytes(Arc::from(truncated)).unwrap();
        let log = SessionStore::from_ephemeral_state(
            decoded.header,
            decoded.state.into_state(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();

        let build_runtime = || {
            PiRuntime::builder()
                .provider(ScriptedProviderPlugin::scripted([ScriptedTurn::Text(
                    "resumed turn".into(),
                )]))
                .provider(Catalog)
                .plugin(pi_test_support::TestToolsPlugin::new())
                .build()
                .unwrap()
        };

        let reopened = Session::open_store(build_runtime(), log, SessionOptions::default())
            .await
            .unwrap();
        assert_strict_projected_tool_pairing(&reopened.snapshot().agent.messages);

        // Follow-up prompt after crash recovery must succeed cleanly.
        reopened.prompt("continue after crash").await.unwrap();
        assert_strict_projected_tool_pairing(&reopened.snapshot().agent.messages);
        let recovered_jsonl = reopened.history().encode_jsonl().unwrap();
        reopened.close().await.unwrap();

        // Reopening a second time must observe zero open operations (idempotent recovery).
        let decoded_again = decode_jsonl_bytes(Arc::from(recovered_jsonl.into_bytes())).unwrap();
        let log = SessionStore::from_ephemeral_state(
            decoded_again.header,
            decoded_again.state.into_state(),
            tokio::runtime::Handle::current(),
        )
        .unwrap();
        assert!(
            log.find_open_operations(MAIN_LANE, None)
                .unwrap()
                .is_empty()
        );
        let ctx = log.context().unwrap();
        assert_strict_projected_tool_pairing(&ctx.provider_messages());
        assert_strict_projected_tool_pairing(&ctx.runtime_messages());
    }
}
