use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use pi_channel_sdk::ThreadKey;
use pi_contract::AbortHandle;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Mutex;

use super::*;
use crate::FeishuOptions;

#[derive(Clone, Default)]
struct MockContextState {
    message_hits: Arc<AtomicUsize>,
    queries: Arc<Mutex<Vec<HashMap<String, String>>>>,
}

async fn spawn_mock_context_server(state: MockContextState) -> String {
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": "t-ctx-tok",
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/im/v1/messages",
            get(
                |State(state): State<MockContextState>,
                 Query(params): Query<HashMap<String, String>>| async move {
                    state.message_hits.fetch_add(1, Ordering::SeqCst);
                    state.queries.lock().await.push(params.clone());

                    let container_type = params
                        .get("container_id_type")
                        .map(String::as_str)
                        .unwrap_or_default();
                    let page_token = params.get("page_token").map(String::as_str);

                    if container_type == "thread" {
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "code": 0,
                                "msg": "ok",
                                "data": {
                                    "has_more": false,
                                    "items": [
                                        {
                                            "message_id": "om_t4",
                                            "thread_id": "omt_99",
                                            "msg_type": "interactive",
                                            "create_time": "1730000004000",
                                            "deleted": false,
                                            "sender": { "id": "cli_bot_1", "id_type": "app_id", "sender_type": "app" },
                                            "body": {
                                                "content": json!({
                                                    "title": "Simplified Reply",
                                                    "elements": [[
                                                        { "tag": "text", "text": "Merged fix in " },
                                                        { "tag": "a", "text": "PR #42", "href": "https://example.com/pr/42" }
                                                    ]]
                                                }).to_string()
                                            }
                                        },
                                        {
                                            "message_id": "om_t3",
                                            "thread_id": "omt_99",
                                            "msg_type": "interactive",
                                            "create_time": "1730000003000",
                                            "deleted": false,
                                            "sender": { "id": "cli_bot_1", "id_type": "app_id", "sender_type": "app" },
                                            "body": {
                                                "content": json!({
                                                    "schema": "2.0",
                                                    "header": { "title": { "tag": "plain_text", "content": "Summary" } },
                                                    "body": {
                                                        "elements": [
                                                            { "tag": "markdown", "content": "Patched auth retry." },
                                                            {
                                                                "tag": "div",
                                                                "fields": [
                                                                    { "text": { "tag": "lark_md", "content": "**Status**: Green" } }
                                                                ]
                                                            }
                                                        ]
                                                    }
                                                }).to_string()
                                            }
                                        },
                                        {
                                            "message_id": "om_t2",
                                            "thread_id": "omt_99",
                                            "msg_type": "text",
                                            "create_time": "1730000002000",
                                            "deleted": false,
                                            "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                            "body": { "content": "{\"text\":\"follow up in omt thread\"}" }
                                        },
                                        {
                                            "message_id": "om_t1",
                                            "thread_id": "omt_99",
                                            "msg_type": "text",
                                            "create_time": "1730000001000",
                                            "deleted": false,
                                            "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
                                            "body": { "content": "{\"text\":\"root of omt thread\"}" }
                                        }
                                    ]
                                }
                            })),
                        );
                    }

                    // container_id_type=chat with pagination (newest first = ByCreateTimeDesc).
                    let payload: Value = if page_token.is_none() {
                        json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "has_more": true,
                                "page_token": "page-2",
                                "items": [
                                    {
                                        "message_id": "om_other_chat_msg",
                                        "msg_type": "text",
                                        "create_time": "1730000005000",
                                        "deleted": false,
                                        "sender": { "id": "ou_charlie", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"unrelated topic\"}" }
                                    },
                                    {
                                        "message_id": "om_deleted",
                                        "root_id": "om_root_1",
                                        "msg_type": "text",
                                        "create_time": "1730000004500",
                                        "deleted": true,
                                        "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"deleted\"}" }
                                    },
                                    {
                                        "message_id": "om_reply_3",
                                        "root_id": "om_root_1",
                                        "msg_type": "post",
                                        "create_time": "1730000004000",
                                        "deleted": false,
                                        "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                        "body": {
                                            "content": json!({
                                                "title": "Build Error",
                                                "content": [[
                                                    { "tag": "text", "text": "See " },
                                                    { "tag": "a", "text": "CI log", "href": "https://ci.example/1" }
                                                ]]
                                            }).to_string()
                                        }
                                    },
                                    {
                                        "message_id": "om_reply_2",
                                        "root_id": "om_root_1",
                                        "msg_type": "text",
                                        "create_time": "1730000003000",
                                        "deleted": false,
                                        "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
                                        "mentions": [
                                            { "key": "@_user_1", "id": "ou_carol", "id_type": "open_id", "name": "Carol" }
                                        ],
                                        "body": { "content": "{\"text\":\"@_user_1 please check\"}" }
                                    }
                                ]
                            }
                        })
                    } else {
                        json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "has_more": false,
                                "items": [
                                    {
                                        "message_id": "om_reply_1",
                                        "root_id": "om_root_1",
                                        "msg_type": "text",
                                        "create_time": "1730000002000",
                                        "deleted": false,
                                        "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"first reply\"}" }
                                    },
                                    {
                                        "message_id": "om_root_1",
                                        "msg_type": "text",
                                        "create_time": "1730000001000",
                                        "deleted": false,
                                        "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"root question\"}" }
                                    }
                                ]
                            }
                        })
                    };
                    (StatusCode::OK, Json(payload))
                },
            ),
        )
        .with_state(state);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}")
}

#[tokio::test]
async fn read_thread_context_fetches_and_parses_text_and_post_messages_respecting_limit() {
    let state = MockContextState::default();
    let base_url = spawn_mock_context_server(state.clone()).await;
    let options = FeishuOptions {
        domain: base_url,
        app_id: "cli_ctx_test".to_owned(),
        app_secret: Some("sec_ctx_test".to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let (_abort, signal) = AbortHandle::new();

    // 1. limit == 0 returns empty without hitting HTTP.
    let empty = fetch_thread_context(
        &auth,
        &ThreadKey::thread("feishu", "oc_grp_1", "om_root_1"),
        0,
        signal.clone(),
    )
    .await
    .expect("limit 0");
    assert!(empty.is_empty());
    assert_eq!(state.message_hits.load(Ordering::SeqCst), 0);

    // 2. Threaded om_root_1 fetches across pages, skips deleted/unrelated, respects limit=3,
    //    and returns oldest-to-newest chronological order.
    let msgs = fetch_thread_context(
        &auth,
        &ThreadKey::thread("feishu", "oc_grp_1", "om_root_1"),
        3,
        signal.clone(),
    )
    .await
    .expect("fetch thread context with limit=3");
    assert_eq!(msgs.len(), 3);
    assert_eq!(msgs[0].external_message_id, "om_reply_1");
    assert_eq!(msgs[0].sender.external_user_id, "ou_bob");
    assert_eq!(msgs[0].text, "first reply");
    assert_eq!(msgs[0].timestamp_ms, Some(1_730_000_002_000));

    assert_eq!(msgs[1].external_message_id, "om_reply_2");
    assert_eq!(msgs[1].sender.external_user_id, "ou_alice");
    assert_eq!(msgs[1].text, "@Carol please check");
    assert_eq!(msgs[1].timestamp_ms, Some(1_730_000_003_000));

    assert_eq!(msgs[2].external_message_id, "om_reply_3");
    assert_eq!(msgs[2].sender.external_user_id, "ou_bob");
    assert!(msgs[2].text.contains("Build Error"));
    assert!(msgs[2].text.contains("CI log (https://ci.example/1)"));
    assert_eq!(msgs[2].timestamp_ms, Some(1_730_000_004_000));

    // 3. Explicit Feishu `omt_*` thread id queries `container_id_type=thread`.
    let omt_msgs = fetch_thread_context(
        &auth,
        &ThreadKey::thread("feishu", "oc_grp_1", "omt_99"),
        10,
        signal,
    )
    .await
    .expect("fetch omt thread context");
    assert_eq!(omt_msgs.len(), 4);
    assert_eq!(omt_msgs[0].external_message_id, "om_t1");
    assert_eq!(omt_msgs[1].external_message_id, "om_t2");
    assert_eq!(omt_msgs[2].external_message_id, "om_t3");
    assert!(omt_msgs[2].text.contains("Summary"));
    assert!(omt_msgs[2].text.contains("Patched auth retry."));
    assert!(omt_msgs[2].text.contains("**Status**: Green"));
    assert_eq!(omt_msgs[3].external_message_id, "om_t4");
    assert!(omt_msgs[3].text.contains("Simplified Reply"));
    assert!(
        omt_msgs[3]
            .text
            .contains("Merged fix in PR #42 (https://example.com/pr/42)")
    );

    let queries = state.queries.lock().await;
    assert_eq!(
        queries[0].get("container_id_type").map(String::as_str),
        Some("chat")
    );
    assert_eq!(
        queries[0].get("container_id").map(String::as_str),
        Some("oc_grp_1")
    );
    assert_eq!(
        queries[0].get("sort_type").map(String::as_str),
        Some("ByCreateTimeDesc")
    );
    let last_q = queries.last().unwrap();
    assert_eq!(
        last_q.get("container_id_type").map(String::as_str),
        Some("thread")
    );
    assert_eq!(
        last_q.get("container_id").map(String::as_str),
        Some("omt_99")
    );
}

#[tokio::test]
async fn standalone_top_level_group_message_falls_back_to_preceding_chat_messages_and_stops_early()
{
    #[derive(Clone, Default)]
    struct StandaloneState {
        message_hits: Arc<AtomicUsize>,
        member_hits: Arc<AtomicUsize>,
        member_status: Arc<std::sync::atomic::AtomicU16>,
        member_api_code: Arc<std::sync::atomic::AtomicI64>,
    }

    let state = StandaloneState {
        message_hits: Arc::new(AtomicUsize::new(0)),
        member_hits: Arc::new(AtomicUsize::new(0)),
        member_status: Arc::new(std::sync::atomic::AtomicU16::new(200)),
        member_api_code: Arc::new(std::sync::atomic::AtomicI64::new(0)),
    };

    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": "t-standalone-tok",
                        "expire": 7200
                    })),
                )
            }),
        )
        .route(
            "/open-apis/im/v1/messages",
            get(
                |State(st): State<StandaloneState>,
                 Query(params): Query<HashMap<String, String>>| async move {
                    st.message_hits.fetch_add(1, Ordering::SeqCst);
                    let page_token = params.get("page_token").map(String::as_str);
                    let payload = if page_token.is_none() {
                        json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "has_more": true,
                                "page_token": "page-2",
                                "items": [
                                    {
                                        "message_id": "om_m6",
                                        "msg_type": "text",
                                        "create_time": "1730000006000",
                                        "deleted": false,
                                        "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"@Owner what is the status?\"}" }
                                    },
                                    {
                                        "message_id": "om_m5",
                                        "msg_type": "text",
                                        "create_time": "1730000005000",
                                        "deleted": false,
                                        "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"We just deployed build 42\"}" }
                                    },
                                    {
                                        "message_id": "om_m4",
                                        "msg_type": "text",
                                        "create_time": "1730000004000",
                                        "deleted": false,
                                        "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"Checking staging now\"}" }
                                    },
                                    {
                                        "message_id": "om_m3",
                                        "msg_type": "text",
                                        "create_time": "1730000003000",
                                        "deleted": false,
                                        "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"Earlier context msg 3\"}" }
                                    },
                                    {
                                        "message_id": "om_m2",
                                        "msg_type": "text",
                                        "create_time": "1730000002000",
                                        "deleted": false,
                                        "sender": { "id": "ou_alice", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"Earlier context msg 2\"}" }
                                    }
                                ]
                            }
                        })
                    } else {
                        json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "has_more": false,
                                "items": [
                                    {
                                        "message_id": "om_m1",
                                        "msg_type": "text",
                                        "create_time": "1730000001000",
                                        "deleted": false,
                                        "sender": { "id": "ou_bob", "id_type": "open_id", "sender_type": "user" },
                                        "body": { "content": "{\"text\":\"Ancient msg 1\"}" }
                                    }
                                ]
                            }
                        })
                    };
                    (StatusCode::OK, Json(payload))
                },
            ),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members",
            get(|State(st): State<StandaloneState>| async move {
                st.member_hits.fetch_add(1, Ordering::SeqCst);
                let status = StatusCode::from_u16(st.member_status.load(Ordering::SeqCst))
                    .unwrap_or(StatusCode::OK);
                let code = st.member_api_code.load(Ordering::SeqCst);
                if status != StatusCode::OK || code != 0 {
                    return (
                        status,
                        Json(json!({
                            "code": code,
                            "msg": "missing im:chat.members:read scope"
                        })),
                    );
                }
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "has_more": false,
                            "items": [
                                { "member_id": "ou_alice", "name": "爱丽丝" },
                                { "member_id": "ou_bob", "name": "鲍勃" }
                            ]
                        }
                    })),
                )
            }),
        )
        .with_state(state.clone());

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: format!("http://{addr}"),
        app_id: "cli_ctx_test".to_owned(),
        app_secret: Some("sec_ctx_test".to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let members = crate::members::ChatMemberNameCache::new();
    let (_abort, signal) = AbortHandle::new();

    // 1. Standalone top-level message `om_m6` with limit=4 falls back to `[m3, m4, m5, m6]`,
    //    stops pagination after page 1 (`message_hits == 1`), and resolves display names.
    let msgs = fetch_thread_context_with_members(
        &auth,
        &members,
        &ThreadKey::thread("feishu", "oc_grp_1", "om_m6"),
        4,
        signal.clone(),
    )
    .await
    .expect("standalone fallback fetch");
    assert_eq!(msgs.len(), 4);
    assert_eq!(
        msgs.iter()
            .map(|m| m.external_message_id.as_str())
            .collect::<Vec<_>>(),
        vec!["om_m3", "om_m4", "om_m5", "om_m6"]
    );
    assert_eq!(msgs[0].sender.display_name.as_deref(), Some("鲍勃"));
    assert_eq!(msgs[3].sender.display_name.as_deref(), Some("爱丽丝"));
    assert_eq!(
        state.message_hits.load(Ordering::SeqCst),
        1,
        "must stop pagination early once limit messages at/before standalone anchor are buffered"
    );
    assert_eq!(state.member_hits.load(Ordering::SeqCst), 1);

    // 2. Missing anchor `om_missing` returns empty without leaking unrelated chat history.
    let missing = fetch_thread_context_with_members(
        &auth,
        &members,
        &ThreadKey::thread("feishu", "oc_grp_1", "om_missing"),
        4,
        signal.clone(),
    )
    .await
    .expect("missing anchor returns empty");
    assert!(missing.is_empty());

    // 3. Missing member-read scope (403 / 99991672) degrades gracefully and negative-caches.
    state.member_status.store(403, Ordering::SeqCst);
    state.member_api_code.store(99_991_672, Ordering::SeqCst);
    let denied_members = crate::members::ChatMemberNameCache::new();
    let before_member_hits = state.member_hits.load(Ordering::SeqCst);
    let degraded = fetch_thread_context_with_members(
        &auth,
        &denied_members,
        &ThreadKey::thread("feishu", "oc_grp_denied", "om_m6"),
        2,
        signal.clone(),
    )
    .await
    .expect("missing member scope must not fail thread context");
    assert_eq!(degraded.len(), 2);
    assert_eq!(degraded[1].sender.display_name, None);
    assert_eq!(
        state.member_hits.load(Ordering::SeqCst),
        before_member_hits + 1
    );

    // Second call hits negative cache: 0 additional `/members` requests.
    let degraded_again = fetch_thread_context_with_members(
        &auth,
        &denied_members,
        &ThreadKey::thread("feishu", "oc_grp_denied", "om_m6"),
        2,
        signal,
    )
    .await
    .expect("negative-cached scope fallback");
    assert_eq!(degraded_again.len(), 2);
    assert_eq!(
        state.member_hits.load(Ordering::SeqCst),
        before_member_hits + 1
    );
}

#[test]
fn extract_interactive_card_title_and_body_handles_schema_2_and_legacy_simplified_cards() {
    let schema_2 = json!({
        "schema": "2.0",
        "header": {
            "title": { "tag": "plain_text", "content": "Pulse P0 Alert" }
        },
        "body": {
            "elements": [
                { "tag": "markdown", "content": "5xx rate > 5% on `service_core`" },
                {
                    "tag": "div",
                    "fields": [
                        { "text": { "tag": "lark_md", "content": "**Region**: prod-us" } }
                    ]
                },
                {
                    "tag": "column_set",
                    "columns": [
                        {
                            "tag": "column",
                            "elements": [
                                { "tag": "markdown", "content": "alert_id=inc_99" }
                            ]
                        }
                    ]
                }
            ]
        }
    })
    .to_string();

    let (s2_title, s2_body) =
        extract_interactive_card_title_and_body(&schema_2).expect("schema 2.0 card parses");
    assert_eq!(s2_title.as_deref(), Some("Pulse P0 Alert"));
    assert!(s2_body.contains("5xx rate > 5% on `service_core`"));
    assert!(s2_body.contains("**Region**: prod-us"));
    assert!(s2_body.contains("alert_id=inc_99"));
    assert!(!s2_body.contains("Pulse P0 Alert"));
    let s2_text = extract_interactive_card_text(&schema_2).expect("schema 2.0 combined text");
    assert!(s2_text.starts_with("Pulse P0 Alert\n"));
    assert!(s2_text.contains("**Region**: prod-us"));

    let legacy_simplified = json!({
        "title": "P0 Alert",
        "elements": [[
            { "tag": "text", "text": "5xx spike" },
            { "tag": "a", "text": "Pulse", "href": "https://pulse.example/1" }
        ]]
    })
    .to_string();

    let (legacy_title, legacy_body) = extract_interactive_card_title_and_body(&legacy_simplified)
        .expect("legacy simplified card parses");
    assert_eq!(legacy_title.as_deref(), Some("P0 Alert"));
    assert!(legacy_body.contains("5xx spike"));
    assert!(legacy_body.contains("Pulse (https://pulse.example/1)"));
    assert!(!legacy_body.contains("P0 Alert"));
    let legacy_text =
        extract_interactive_card_text(&legacy_simplified).expect("legacy combined text");
    assert!(legacy_text.starts_with("P0 Alert\n"));
    assert!(legacy_text.contains("Pulse (https://pulse.example/1)"));

    let no_title = json!({
        "elements": [
            { "tag": "markdown", "content": "Pipeline FAILED on main" }
        ]
    })
    .to_string();
    assert_eq!(
        extract_interactive_card_title_and_body(&no_title),
        Some((None, "Pipeline FAILED on main".to_owned()))
    );

    let empty_content_i18n_fallback = json!({
        "schema": "2.0",
        "header": {
            "title": {
                "tag": "plain_text",
                "content": "   ",
                "i18n": { "en_us": "Fallback i18n Title" }
            }
        },
        "body": {
            "elements": [{ "tag": "markdown", "content": "Body text" }]
        }
    })
    .to_string();
    assert_eq!(
        extract_interactive_card_title_and_body(&empty_content_i18n_fallback),
        Some((
            Some("Fallback i18n Title".to_owned()),
            "Body text".to_owned()
        ))
    );

    let empty_header_legacy_fallback = json!({
        "header": { "title": { "content": "" } },
        "title": "Legacy Title Fallback",
        "elements": [{ "tag": "markdown", "content": "Body text 2" }]
    })
    .to_string();
    assert_eq!(
        extract_interactive_card_title_and_body(&empty_header_legacy_fallback),
        Some((
            Some("Legacy Title Fallback".to_owned()),
            "Body text 2".to_owned()
        ))
    );

    assert_eq!(extract_interactive_card_title_and_body("{}"), None);
    assert_eq!(extract_interactive_card_title_and_body("not-json"), None);
}
