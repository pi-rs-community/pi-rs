use super::*;

use std::sync::atomic::{AtomicUsize, Ordering};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;

#[test]
fn safe_path_segment_rejects_dot_traversal_and_special_chars() {
    assert!(is_safe_path_segment("oc_12345"));
    assert!(!is_safe_path_segment(""));
    assert!(!is_safe_path_segment("."));
    assert!(!is_safe_path_segment(".."));
    assert!(!is_safe_path_segment("oc/evil"));
    assert!(!is_safe_path_segment("oc?x=1"));
    assert!(!is_safe_path_segment("oc#frag"));
}

#[tokio::test]
async fn member_cache_handles_per_chat_isolation_incremental_page_commit_ttl_and_eviction() {
    #[derive(Clone, Default)]
    struct MockState {
        chat_a_hits: Arc<AtomicUsize>,
        chat_b_hits: Arc<AtomicUsize>,
        chat_b_version: Arc<AtomicUsize>,
    }

    let state = MockState::default();
    let app = Router::new()
        .route(
            "/open-apis/auth/v3/tenant_access_token/internal",
            post(|| async {
                Json(json!({
                    "code": 0,
                    "msg": "ok",
                    "tenant_access_token": "t-members-unit",
                    "expire": 7200
                }))
            }),
        )
        .route(
            "/open-apis/im/v1/chats/{chat_id}/members",
            get(
                |State(st): State<MockState>,
                 Path(chat_id): Path<String>,
                 Query(params): Query<HashMap<String, String>>| async move {
                    if chat_id == "oc_slow_paged" {
                        st.chat_a_hits.fetch_add(1, Ordering::SeqCst);
                        if params.get("page_token").map(String::as_str) == Some("p2") {
                            tokio::time::sleep(Duration::from_millis(500)).await;
                            return (
                                StatusCode::OK,
                                Json(json!({
                                    "code": 0,
                                    "data": {
                                        "has_more": false,
                                        "items": [
                                            { "member_id": "ou_p2", "name": "二页成员" }
                                        ]
                                    }
                                })),
                            );
                        }
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "code": 0,
                                "data": {
                                    "has_more": true,
                                    "page_token": "p2",
                                    "items": [
                                        { "member_id": "ou_p1", "name": "一页成员" }
                                    ]
                                }
                            })),
                        );
                    }

                    if chat_id == "oc_fast_ttl" {
                        st.chat_b_hits.fetch_add(1, Ordering::SeqCst);
                        let v = st.chat_b_version.load(Ordering::SeqCst);
                        if v == 2 {
                            tokio::time::sleep(Duration::from_millis(250)).await;
                        }
                        let name = if v == 0 { "旧名字" } else { "新名字" };
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "code": 0,
                                "data": {
                                    "has_more": false,
                                    "items": [
                                        { "member_id": "ou_alice", "name": name }
                                    ]
                                }
                            })),
                        );
                    }

                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "data": {
                                "has_more": false,
                                "items": [
                                    { "member_id": "ou_other", "name": "其他群成员" }
                                ]
                            }
                        })),
                    )
                },
            ),
        )
        .with_state(state.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = crate::FeishuOptions {
        domain: format!("http://{addr}"),
        app_id: "cli_mem_test".to_owned(),
        app_secret: Some("sec_mem_test".to_owned()),
        ..crate::FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();

    // 1. Page-1 incremental commit + per-chat lock isolation:
    //    Start warming `oc_slow_paged` (page 1 fast, page 2 takes 500ms). While it is blocked
    //    on page 2, resolving `oc_fast_ttl` with an 80ms timeout MUST still succeed (proving
    //    per-chat locks don't contend across chats), AND `ou_p1` from page 1 MUST already be
    //    committed even if the `oc_slow_paged` resolve timed out at 120ms.
    let cache = ChatMemberNameCache::with_ttl(Duration::from_millis(450), 2);
    let (slow_res, fast_res) = tokio::join!(
        cache.resolve_name(
            &auth,
            "oc_slow_paged",
            "ou_p1",
            Some(Duration::from_millis(120)),
            None,
        ),
        async {
            tokio::time::sleep(Duration::from_millis(25)).await;
            cache
                .resolve_name(
                    &auth,
                    "oc_fast_ttl",
                    "ou_alice",
                    Some(Duration::from_millis(80)),
                    None,
                )
                .await
        }
    );
    assert_eq!(
        slow_res.as_deref(),
        Some("一页成员"),
        "page-1 member must be preserved even when page-2 exceeds WS timeout"
    );
    assert_eq!(
        fast_res.as_deref(),
        Some("旧名字"),
        "slow refresh in chat A must not block fast chat B"
    );

    // Repeat lookup for `ou_p1` within TTL hits fresh cache with 0 extra HTTP requests.
    let hits_before_repeat = state.chat_a_hits.load(Ordering::SeqCst);
    assert_eq!(
        cache
            .resolve_name(
                &auth,
                "oc_slow_paged",
                "ou_p1",
                Some(Duration::from_millis(50)),
                None,
            )
            .await
            .as_deref(),
        Some("一页成员")
    );
    assert_eq!(state.chat_a_hits.load(Ordering::SeqCst), hits_before_repeat);

    // 2. Positive TTL expiration refreshes updated display name.
    state.chat_b_version.store(1, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(480)).await;
    let refreshed = cache
        .resolve_name(
            &auth,
            "oc_fast_ttl",
            "ou_alice",
            Some(Duration::from_millis(200)),
            None,
        )
        .await;
    assert_eq!(
        refreshed.as_deref(),
        Some("新名字"),
        "expired positive cache entry must refresh after TTL"
    );

    // 3. Expired positive entry whose refresh times out falls back to stale name.
    state.chat_b_version.store(2, Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(480)).await;
    let stale_fallback = cache
        .resolve_name(
            &auth,
            "oc_fast_ttl",
            "ou_alice",
            Some(Duration::from_millis(40)),
            None,
        )
        .await;
    assert_eq!(
        stale_fallback.as_deref(),
        Some("新名字"),
        "timed-out refresh of expired entry must retain stale display name"
    );

    // 4. Capacity eviction (`max_chats == 2`): adding a 3rd chat evicts the oldest (`oc_slow_paged`).
    assert_eq!(
        cache
            .resolve_name(&auth, "oc_third", "ou_other", None, None)
            .await
            .as_deref(),
        Some("其他群成员")
    );
    assert_eq!(cache.lookup_cached("oc_slow_paged", "ou_p1"), None);
}
