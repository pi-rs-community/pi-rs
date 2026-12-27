use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use pi_channel_sdk::{
    ApprovalAction, ChannelRuntimeContext, ControlPanel, ControlPanelButton, ControlPanelRow,
    ControlSelectOption, InboundEnvelope, InboundKind, InboxAdmitError, InboxReceipt, InboxSink,
    LiveProgressTarget, OutboundActionButton, OutboundButtonStyle, OutboundDelivery, OutboundLevel,
    RunProgressStage, RunProgressView, ThreadKey,
};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::*;
use crate::FeishuOptions;
use crate::auth::FeishuAuthClient;
use crate::inbound::FeishuInboundRouter;
use crate::media::FeishuAttachmentStore;
use crate::ws::proto::MESSAGE_TYPE_CARD;

#[derive(Default)]
struct CaptureInbox {
    items: Mutex<Vec<InboundEnvelope>>,
}

impl InboxSink for CaptureInbox {
    fn admit<'life0, 'async_trait>(
        &'life0 self,
        envelope: InboundEnvelope,
    ) -> Pin<Box<dyn Future<Output = Result<InboxReceipt, InboxAdmitError>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            self.items.lock().await.push(envelope);
            Ok(InboxReceipt::accepted("rcpt-card-roundtrip"))
        })
    }
}

fn collect_elements_by_tag<'a>(node: &'a Value, tag: &str, out: &mut Vec<&'a Value>) {
    match node {
        Value::Object(map) => {
            if map.get("tag").and_then(Value::as_str) == Some(tag) {
                out.push(node);
            }
            for value in map.values() {
                collect_elements_by_tag(value, tag, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_elements_by_tag(item, tag, out);
            }
        }
        _ => {}
    }
}

fn button_callback_value(button: &Value) -> Option<&Value> {
    button
        .get("behaviors")
        .and_then(Value::as_array)
        .and_then(|behaviors| {
            behaviors.iter().find_map(|b| {
                (b.get("type").and_then(Value::as_str) == Some("callback"))
                    .then(|| b.get("value"))
                    .flatten()
            })
        })
        .or_else(|| button.get("value"))
}

fn assert_balanced_fences(chunk: &str) {
    let mut open: Option<(char, usize)> = None;
    for raw_line in chunk.lines() {
        let trimmed = raw_line.trim_start_matches(' ');
        if let Some((ch, count)) = open {
            let run = trimmed.chars().take_while(|&c| c == ch).count();
            if run >= count && trimmed[run..].trim().is_empty() {
                open = None;
            }
        } else if let Some(first) = trimmed.chars().next()
            && (first == '`' || first == '~')
        {
            let run = trimmed.chars().take_while(|&c| c == first).count();
            if run >= 3 && (first == '~' || !trimmed[run..].contains('`')) {
                open = Some((first, run));
            }
        }
    }
    assert!(
        open.is_none(),
        "chunk ended with unclosed code fence {open:?}:\n{chunk}"
    );
}

#[test]
fn split_markdown_chunks_respects_28kb_utf8_and_fenced_code_blocks() {
    // 1. Multi-byte CJK prose + fenced Rust code block exceeding 28KB.
    let mut doc = String::new();
    for i in 0..120 {
        doc.push_str(&format!(
            "第 {i} 段：这是一段包含中文字符与表情 🚀 的系统诊断说明，用来验证 UTF-8 多字节边界切分不会被截断。\n\n"
        ));
    }
    doc.push_str("```rust\n");
    for i in 0..700 {
        doc.push_str(&format!(
            "fn check_step_{i:04}() -> &'static str {{ \"步骤 {i}：验证围栏代码块跨分片平衡 ✅\" }}\n"
        ));
    }
    doc.push_str("```\n\n");
    for i in 0..40 {
        doc.push_str(&format!("收尾总结段落 {i}：所有检查均已记录。\n"));
    }

    assert!(
        doc.len() > MAX_CARD_MARKDOWN_BYTES * 2,
        "test fixture should exceed 2x 28KB, got {} bytes",
        doc.len()
    );

    let chunks = split_markdown_chunks(&doc, MAX_CARD_MARKDOWN_BYTES);
    assert!(
        chunks.len() >= 3,
        "expected at least 3 chunks, got {}",
        chunks.len()
    );

    let mut rust_fence_openings = 0usize;
    for (idx, chunk) in chunks.iter().enumerate() {
        assert!(!chunk.is_empty(), "chunk {idx} must not be empty");
        assert!(
            chunk.len() <= MAX_CARD_MARKDOWN_BYTES,
            "chunk {idx} exceeded 28KB limit: {} > {}",
            chunk.len(),
            MAX_CARD_MARKDOWN_BYTES
        );
        assert_balanced_fences(chunk);
        if chunk.contains("```rust") {
            rust_fence_openings += 1;
        }
    }
    assert!(
        rust_fence_openings >= 2,
        "fenced rust code block crossing chunk boundary must reopen with ```rust in next chunk"
    );
    assert!(chunks.first().unwrap().contains("第 0 段"));
    assert!(chunks.last().unwrap().contains("收尾总结段落 39"));

    // 2. Pathological single line without whitespace containing multi-byte CJK + emoji > 28KB.
    let giant_cjk_line = "汉🚀".repeat(6_000); // 7 bytes * 6000 = 42,000 bytes, zero spaces/newlines
    let cjk_chunks = split_markdown_chunks(&giant_cjk_line, MAX_CARD_MARKDOWN_BYTES);
    assert!(cjk_chunks.len() >= 2);
    for chunk in &cjk_chunks {
        assert!(chunk.len() <= MAX_CARD_MARKDOWN_BYTES);
    }
    assert_eq!(cjk_chunks.concat(), giant_cjk_line);

    // 3. Pathological single huge line inside a tilde code fence (~~~python).
    let fenced_huge_line = format!("~~~python\n{}\n~~~", "变量值_".repeat(5_000));
    let tilde_chunks = split_markdown_chunks(&fenced_huge_line, MAX_CARD_MARKDOWN_BYTES);
    assert!(tilde_chunks.len() >= 2);
    for chunk in &tilde_chunks {
        assert!(chunk.len() <= MAX_CARD_MARKDOWN_BYTES);
        assert_balanced_fences(chunk);
        assert!(chunk.starts_with("~~~python\n"));
    }
}

#[test]
fn split_markdown_chunks_never_overflows_or_leaves_unclosed_fences_at_exact_boundaries() {
    // 1. Prose + fence right at 28KB boundary with 4-byte emoji first char.
    let cases = vec![
        (
            "emoji-at-28658",
            format!("{}\n```rust\n🚀hello\n```", "a".repeat(28_658)),
            MAX_CARD_MARKDOWN_BYTES,
        ),
        (
            "emoji-and-more-at-28658",
            format!("{}\n```rust\n🚀\n```\nmore", "a".repeat(28_658)),
            MAX_CARD_MARKDOWN_BYTES,
        ),
        (
            "cjk-at-28657",
            format!("{}\n```rust\n中文\n```", "a".repeat(28_657)),
            MAX_CARD_MARKDOWN_BYTES,
        ),
        (
            "cjk-at-28658",
            format!("{}\n```rust\n中文\n```", "a".repeat(28_658)),
            MAX_CARD_MARKDOWN_BYTES,
        ),
        (
            "prose-then-80-byte-code-line-near-boundary",
            format!(
                "{}\n```rust\n{}\n```",
                "a".repeat(28_650),
                "let value = compute_something_meaningful_without_splitting(); // 80 bytes approx!!"
            ),
            MAX_CARD_MARKDOWN_BYTES,
        ),
        (
            "long-info-string-small-budget",
            format!("```{}\nhello 🚀 world\n```", "lang".repeat(25)),
            40,
        ),
        (
            "tiny-budget-multibyte-fence",
            format!("```rust\n{}\n```", "🚀中文abc".repeat(8)),
            24,
        ),
    ];

    for (label, doc, limit) in cases {
        let chunks = split_markdown_chunks(&doc, limit);
        assert!(!chunks.is_empty(), "[{label}] must produce chunks");
        for (idx, chunk) in chunks.iter().enumerate() {
            assert!(
                chunk.len() <= limit,
                "[{label}] chunk {idx} exceeded limit: {} > {limit}\nchunk: {chunk:?}",
                chunk.len()
            );
            assert_balanced_fences(chunk);
        }
    }

    // Specifically verify prose + 80-byte code line flushes prose first so the 80-byte code line stays intact!
    let code_line =
        "let value = compute_something_meaningful_without_splitting(); // 80 bytes approx!!";
    let doc = format!("{}\n```rust\n{code_line}\n```", "a".repeat(28_650));
    let chunks = split_markdown_chunks(&doc, MAX_CARD_MARKDOWN_BYTES);
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0], "a".repeat(28_650));
    assert!(
        chunks[1].contains(code_line),
        "80-byte code line should stay intact in chunk 2, got: {:?}",
        chunks[1]
    );
}

#[tokio::test]
async fn approval_card_includes_approve_reject_and_revise_form_with_structured_callback_values() {
    let thread = ThreadKey::thread("feishu", "oc_grp_42", "om_root_99");
    let delivery = OutboundDelivery::new(
        "del-appr-1",
        thread.clone(),
        OutboundLevel::ApprovalRequest,
        "**Approval Required** (`appr-77`)\n\n- **Tool**: `bash`\n- **Reason**: Run migration",
    )
    .with_title("Approval required: bash")
    .with_approval_id("appr-77")
    .with_actions(vec![
        OutboundActionButton {
            id: "approve:appr-77".to_owned(),
            label: "Approve".to_owned(),
            style: OutboundButtonStyle::Primary,
            approval_id: Some("appr-77".to_owned()),
            action: Some(ApprovalAction::Approve),
        },
        OutboundActionButton {
            id: "reject:appr-77".to_owned(),
            label: "Reject".to_owned(),
            style: OutboundButtonStyle::Danger,
            approval_id: Some("appr-77".to_owned()),
            action: Some(ApprovalAction::Reject { reason: None }),
        },
    ]);

    let card = build_approval_card_json(&delivery, &delivery.body);
    assert_eq!(card["schema"], "2.0");
    assert_eq!(card["config"]["update_multi"], true);

    let mut buttons = Vec::new();
    collect_elements_by_tag(&card, "button", &mut buttons);
    let mut forms = Vec::new();
    collect_elements_by_tag(&card, "form", &mut forms);
    assert_eq!(
        forms.len(),
        1,
        "approval card must embed a revise form: {card}"
    );

    let mut inputs = Vec::new();
    collect_elements_by_tag(forms[0], "input", &mut inputs);
    assert!(
        inputs
            .iter()
            .any(|inp| inp.get("name").and_then(Value::as_str) == Some("revise_instruction")),
        "revise form must include input named `revise_instruction`: {card}"
    );

    let mut form_buttons = Vec::new();
    collect_elements_by_tag(forms[0], "button", &mut form_buttons);
    let submit_btn = form_buttons
        .iter()
        .find(|btn| btn.get("form_action_type").and_then(Value::as_str) == Some("submit"))
        .expect("revise form must contain a button with form_action_type=submit");

    let approve_val = buttons
        .iter()
        .filter_map(|btn| button_callback_value(btn))
        .find(|val| val["decision"] == "approve")
        .expect("approval card must have Approve button callback value");
    let reject_val = buttons
        .iter()
        .filter_map(|btn| button_callback_value(btn))
        .find(|val| val["decision"] == "reject")
        .expect("approval card must have Reject button callback value");
    let revise_val = button_callback_value(submit_btn)
        .expect("revise form submit button must carry callback value");

    for (expected_decision, val) in [
        ("approve", approve_val),
        ("reject", reject_val),
        ("revise", revise_val),
    ] {
        assert_eq!(val["kind"], "approval");
        assert_eq!(val["approval_id"], "appr-77");
        assert_eq!(val["decision"], expected_decision);
        assert_eq!(val["channel_id"], "feishu");
        assert_eq!(val["conversation_id"], "oc_grp_42");
        assert_eq!(val["thread_id"], "om_root_99");
    }

    // Round-trip every generated button value through FeishuInboundRouter::handle_ws_data_frame!
    let options = FeishuOptions {
        domain: "http://127.0.0.1:9".to_owned(),
        app_id: "cli_roundtrip".to_owned(),
        app_secret: Some("sec_roundtrip".to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let store = FeishuAttachmentStore::from_options(&options);
    let router = FeishuInboundRouter::new(options, auth, store);
    let inbox = Arc::new(CaptureInbox::default());
    let runtime = ChannelRuntimeContext::new(inbox.clone());

    let cases = vec![
        ("ev_rt_approve", approve_val.clone(), Value::Null),
        ("ev_rt_reject", reject_val.clone(), Value::Null),
        (
            "ev_rt_revise",
            revise_val.clone(),
            json!({ "revise_instruction": "Run dry-run first" }),
        ),
    ];

    for (event_id, value, form_value) in cases {
        let mut action = json!({ "tag": "button", "value": value });
        if !form_value.is_null() {
            action["form_value"] = form_value;
        }
        let raw = serde_json::to_vec(&json!({
            "schema": "2.0",
            "header": { "event_id": event_id, "event_type": "card.action.trigger" },
            "event": {
                "operator": { "open_id": "ou_owner_1" },
                "action": action,
                "context": { "open_message_id": "om_card_1", "open_chat_id": "oc_grp_42" }
            }
        }))
        .unwrap();

        let outcome = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &raw, &runtime)
            .await;
        let data = outcome.data_json.expect("sync card response");
        assert_eq!(
            data["toast"]["type"], "success",
            "card callback for {event_id} must round-trip cleanly: {data}"
        );
        assert_eq!(data["card"]["data"]["schema"], "2.0");
    }

    let admitted = inbox.items.lock().await;
    assert_eq!(admitted.len(), 3);
    assert_eq!(admitted[0].thread, thread);
    assert_eq!(
        admitted[0].kind,
        InboundKind::ApprovalDecision {
            approval_id: "appr-77".to_owned(),
            decision: ApprovalAction::Approve,
            actor_id: "ou_owner_1".to_owned(),
        }
    );
    assert_eq!(
        admitted[1].kind,
        InboundKind::ApprovalDecision {
            approval_id: "appr-77".to_owned(),
            decision: ApprovalAction::Reject { reason: None },
            actor_id: "ou_owner_1".to_owned(),
        }
    );
    assert_eq!(
        admitted[2].kind,
        InboundKind::ApprovalDecision {
            approval_id: "appr-77".to_owned(),
            decision: ApprovalAction::Revise {
                instruction: "Run dry-run first".to_owned()
            },
            actor_id: "ou_owner_1".to_owned(),
        }
    );

    // Verify a 2-button delivery (e.g. `bash`) does NOT render `approve_session`.
    assert!(
        buttons
            .iter()
            .filter_map(|btn| button_callback_value(btn))
            .all(|val| val["decision"] != "approve_session"),
        "2-button approval delivery must not emit approve_session button"
    );
}

#[tokio::test]
async fn approval_card_renders_session_wide_button_when_offered_and_roundtrips_callback() {
    let thread = ThreadKey::new("feishu", "oc_dm_session_btn");
    let delivery = OutboundDelivery::new(
        "del-appr-sess",
        thread.clone(),
        OutboundLevel::ApprovalRequest,
        "**Approval Required** (`appr-88`)\n\n- **Tool**: `spawn_agent`",
    )
    .with_title("Approval required: spawn_agent")
    .with_approval_id("appr-88")
    .with_actions(vec![
        OutboundActionButton {
            id: "approve:appr-88".to_owned(),
            label: "Approve".to_owned(),
            style: OutboundButtonStyle::Primary,
            approval_id: Some("appr-88".to_owned()),
            action: Some(ApprovalAction::Approve),
        },
        OutboundActionButton {
            id: "approve-session:appr-88".to_owned(),
            label: "Always Allow: SpawnAgent(scout)".to_owned(),
            style: OutboundButtonStyle::Secondary,
            approval_id: Some("appr-88".to_owned()),
            action: Some(ApprovalAction::ApproveForSession),
        },
        OutboundActionButton {
            id: "reject:appr-88".to_owned(),
            label: "Reject".to_owned(),
            style: OutboundButtonStyle::Danger,
            approval_id: Some("appr-88".to_owned()),
            action: Some(ApprovalAction::Reject { reason: None }),
        },
    ]);

    let card = build_approval_card_json(&delivery, &delivery.body);
    let mut buttons = Vec::new();
    collect_elements_by_tag(&card, "button", &mut buttons);
    let session_btn = buttons
        .iter()
        .find(|btn| {
            button_callback_value(btn).and_then(|v| v.get("decision").and_then(Value::as_str))
                == Some("approve_session")
        })
        .expect("3-button approval card must render approve_session button");
    assert_eq!(session_btn["text"]["content"], "📌 记住: SpawnAgent(scout)");

    let session_val = button_callback_value(session_btn).unwrap().clone();
    let options = FeishuOptions {
        domain: "http://127.0.0.1:9".to_owned(),
        app_id: "cli_roundtrip".to_owned(),
        app_secret: Some("sec_roundtrip".to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let store = FeishuAttachmentStore::from_options(&options);
    let router = FeishuInboundRouter::new(options, auth, store);
    let inbox = Arc::new(CaptureInbox::default());
    let runtime = ChannelRuntimeContext::new(inbox.clone());

    let raw = serde_json::to_vec(&json!({
        "schema": "2.0",
        "header": { "event_id": "ev_rt_sess_88", "event_type": "card.action.trigger" },
        "event": {
            "operator": { "open_id": "ou_owner_1" },
            "action": { "tag": "button", "value": session_val },
            "context": { "open_message_id": "om_card_88", "open_chat_id": "oc_dm_session_btn" }
        }
    }))
    .unwrap();

    let outcome = router
        .handle_ws_data_frame(MESSAGE_TYPE_CARD, &raw, &runtime)
        .await;
    let data = outcome.data_json.expect("sync card response");
    assert_eq!(data["toast"]["type"], "success");
    assert!(
        data["card"]["data"]["header"]["title"]["content"]
            .as_str()
            .unwrap_or_default()
            .contains("已记住规则")
    );

    let admitted = inbox.items.lock().await;
    assert_eq!(admitted.len(), 1);
    assert_eq!(
        admitted[0].kind,
        InboundKind::ApprovalDecision {
            approval_id: "appr-88".to_owned(),
            decision: ApprovalAction::ApproveForSession,
            actor_id: "ou_owner_1".to_owned(),
        }
    );
}

#[test]
fn streaming_progress_card_and_final_reply_card_embed_images_and_toggle_stop_button() {
    let target = LiveProgressTarget {
        thread: ThreadKey::thread("feishu", "oc_chat_1", "om_root_1"),
        external_message_id: Some("om_user_1".to_owned()),
        run_id: "run-1".to_owned(),
    };
    let running_view = RunProgressView {
        stage: RunProgressStage::StreamingResponse,
        headline: Some("Drafting reply".to_owned()),
        assistant_preview: Some("Hello world".to_owned()),
        elapsed_ms: 1_200,
        total_tokens: 345,
        interrupt_action_id: Some("run-1".to_owned()),
        ..RunProgressView::default()
    };

    let live_card = build_streaming_progress_card_json(&target, &running_view, true);
    assert_eq!(live_card["schema"], "2.0");
    assert_eq!(live_card["config"]["streaming_mode"], true);
    assert_eq!(live_card["config"]["update_multi"], true);

    let mut live_buttons = Vec::new();
    collect_elements_by_tag(&live_card, "button", &mut live_buttons);
    assert_eq!(
        live_buttons.len(),
        1,
        "running progress card must include Stop button"
    );
    let interrupt_val = button_callback_value(live_buttons[0]).expect("interrupt callback value");
    assert_eq!(interrupt_val["kind"], "interrupt");
    assert_eq!(interrupt_val["channel_id"], "feishu");
    assert_eq!(interrupt_val["conversation_id"], "oc_chat_1");
    assert_eq!(interrupt_val["thread_id"], "om_root_1");

    let mut terminal_view = running_view;
    terminal_view.stage = RunProgressStage::Completed;
    let done_card = build_streaming_progress_card_json(&target, &terminal_view, false);
    assert_eq!(done_card["config"]["streaming_mode"], false);
    let mut done_buttons = Vec::new();
    collect_elements_by_tag(&done_card, "button", &mut done_buttons);
    assert!(
        done_buttons.is_empty(),
        "terminal progress card must omit Stop button"
    );

    let delivery = OutboundDelivery::new(
        "del-final-1",
        target.thread,
        OutboundLevel::DirectReply,
        "All tests pass.",
    );
    let images = vec![EmbeddedCardImage {
        img_key: "img_v3_chart_1".to_owned(),
        alt: "chart.png".to_owned(),
    }];
    let final_card = build_final_reply_card_json(&delivery, &delivery.body, &images);
    assert_eq!(final_card["schema"], "2.0");
    assert_eq!(final_card["config"]["update_multi"], true);
    let mut imgs = Vec::new();
    collect_elements_by_tag(&final_card, "img", &mut imgs);
    assert_eq!(imgs.len(), 1);
    assert_eq!(imgs[0]["img_key"], "img_v3_chart_1");
}

#[test]
fn build_control_panel_card_json_renders_schema_2_column_set_and_select_static() {
    let thread = ThreadKey::thread("feishu", "oc_grp_panel", "om_root_panel");
    let panel = ControlPanel {
        title: "🎛️ Pi 控制面板".to_owned(),
        badge: Some("auto（配置默认）".to_owned()),
        summary_markdown: "- **权限模式**：`auto`（配置默认）".to_owned(),
        rows: vec![
            ControlPanelRow::Buttons {
                label: Some("权限模式".to_owned()),
                buttons: vec![
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("plan".to_owned()),
                        label: "Plan".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("default".to_owned()),
                        label: "Default".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("acceptEdits".to_owned()),
                        label: "AcceptEdits".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("auto".to_owned()),
                        label: "Auto".to_owned(),
                        style: OutboundButtonStyle::Primary,
                        active: true,
                    },
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("dontAsk".to_owned()),
                        label: "DontAsk".to_owned(),
                        style: OutboundButtonStyle::Secondary,
                        active: false,
                    },
                    ControlPanelButton {
                        action_id: "panel:mode".to_owned(),
                        value: Some("bypass".to_owned()),
                        label: "Bypass".to_owned(),
                        style: OutboundButtonStyle::Danger,
                        active: false,
                    },
                ],
            },
            ControlPanelRow::Select {
                action_id: "panel:model".to_owned(),
                label: Some("切换模型".to_owned()),
                placeholder: "选择会话模型".to_owned(),
                selected_value: Some("openai/gpt-5".to_owned()),
                options: vec![
                    ControlSelectOption {
                        label: "openai/gpt-5".to_owned(),
                        value: "openai/gpt-5".to_owned(),
                    },
                    ControlSelectOption {
                        label: "anthropic/claude-sonnet".to_owned(),
                        value: "anthropic/claude-sonnet".to_owned(),
                    },
                ],
            },
        ],
    };

    let card = build_control_panel_card_json(&thread, &panel);
    assert_eq!(card["schema"], "2.0");
    assert_eq!(card["config"]["update_multi"], true);
    assert_eq!(card["header"]["title"]["content"], "🎛️ Pi 控制面板");
    assert_eq!(
        card["header"]["text_tag_list"][0]["text"]["content"],
        "auto（配置默认）"
    );

    let mut column_sets = Vec::new();
    collect_elements_by_tag(&card, "column_set", &mut column_sets);
    assert_eq!(
        column_sets.len(),
        2,
        "6 buttons must be chunked into 2 column_set rows of 3: {card}"
    );
    for row in &column_sets {
        let cols = row["columns"].as_array().expect("columns array");
        assert_eq!(cols.len(), 3, "each column_set row must have 3 columns");
    }

    let mut buttons = Vec::new();
    collect_elements_by_tag(&card, "button", &mut buttons);
    assert_eq!(buttons.len(), 6);
    let active_btn = buttons
        .iter()
        .find(|btn| {
            button_callback_value(btn).and_then(|v| v.get("value").and_then(Value::as_str))
                == Some("auto")
        })
        .expect("active Auto button");
    assert_eq!(active_btn["type"], "primary");
    assert_eq!(active_btn["text"]["content"], "✓ Auto");

    let bypass_btn = buttons
        .iter()
        .find(|btn| {
            button_callback_value(btn).and_then(|v| v.get("value").and_then(Value::as_str))
                == Some("bypass")
        })
        .expect("bypass button");
    assert_eq!(bypass_btn["type"], "danger");
    let cb = button_callback_value(bypass_btn).expect("callback value");
    assert_eq!(cb["kind"], "panel");
    assert_eq!(cb["action_id"], "panel:mode");
    assert_eq!(cb["channel_id"], "feishu");
    assert_eq!(cb["conversation_id"], "oc_grp_panel");
    assert_eq!(cb["thread_id"], "om_root_panel");

    let mut selects = Vec::new();
    collect_elements_by_tag(&card, "select_static", &mut selects);
    assert_eq!(selects.len(), 1);
    let sel = selects[0];
    assert_eq!(sel["initial_option"], "openai/gpt-5");
    assert_eq!(sel["placeholder"]["tag"], "plain_text");
    assert_eq!(sel["placeholder"]["content"], "选择会话模型");
    let opts = sel["options"].as_array().expect("select options");
    assert_eq!(opts.len(), 2);
    assert_eq!(opts[0]["text"]["tag"], "plain_text");
    assert_eq!(opts[0]["text"]["content"], "openai/gpt-5");
    assert_eq!(opts[0]["value"], "openai/gpt-5");
    let sel_cb = &sel["behaviors"][0]["value"];
    assert_eq!(sel_cb["kind"], "panel");
    assert_eq!(sel_cb["action_id"], "panel:model");
    assert_eq!(sel_cb["channel_id"], "feishu");
    assert_eq!(sel_cb["conversation_id"], "oc_grp_panel");
    assert_eq!(sel_cb["thread_id"], "om_root_panel");
}
