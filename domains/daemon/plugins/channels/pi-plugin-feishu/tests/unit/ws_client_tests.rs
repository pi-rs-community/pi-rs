use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant, SystemTime};

use axum::extract::ws::{Message as AxumWsMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use pi_channel_sdk::{ChannelLogLevel, ChannelLogSink};
use pi_contract::AbortHandle;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

use super::transport::{SendOutcome, drain_and_close, send_ws_or_cancel};
use super::*;
use crate::FeishuOptions;
use crate::ws::proto::{
    FRAME_METHOD_CONTROL, FRAME_METHOD_DATA, HEADER_BIZ_RT, HEADER_MESSAGE_ID, HEADER_SEQ,
    HEADER_SUM, HEADER_TYPE, MESSAGE_TYPE_CARD, MESSAGE_TYPE_EVENT, MESSAGE_TYPE_PING,
    MESSAGE_TYPE_PONG, Pbbp2Frame, Pbbp2Header,
};

const WS_APP_ID: &str = "cli_ws_test_001";
const WS_APP_SECRET: &str = "sec_ws_test_secret_001";

#[derive(Clone)]
struct MockWsServerState {
    ws_base_url: String,
    endpoint_hits: Arc<AtomicUsize>,
    conn2_ready: Arc<Notify>,
    conn2_saw_drain_ack: Arc<AtomicBool>,
    conn2_saw_close: Arc<AtomicBool>,
    conn2_closed_notify: Arc<Notify>,
    conn1_done_ack: Arc<Mutex<Option<String>>>,
}

#[derive(Deserialize)]
struct WsQuery {
    service_id: i32,
    conn: usize,
}

async fn handle_mock_ws(mut socket: WebSocket, query: WsQuery, state: MockWsServerState) {
    assert_eq!(query.service_id, 42);
    if query.conn == 1 {
        // 1. Wait for client's first pbbp2 ping and reply with pong containing updated ClientConfig.
        let ping_frame = loop {
            let Some(Ok(msg)) = socket.recv().await else {
                panic!("conn 1 closed before receiving ping");
            };
            if let AxumWsMessage::Binary(bytes) = msg {
                let frame = Pbbp2Frame::decode(&bytes).expect("decode ping frame");
                if frame.method == FRAME_METHOD_CONTROL
                    && frame.header(HEADER_TYPE) == Some(MESSAGE_TYPE_PING)
                {
                    break frame;
                }
            }
        };
        assert_eq!(ping_frame.service, 42);

        let pong_payload = serde_json::to_vec(&json!({
            "ReconnectCount": -1,
            "ReconnectInterval": 0,
            "ReconnectNonce": 0,
            "PingInterval": 0.2
        }))
        .unwrap();
        let pong = Pbbp2Frame {
            seq_id: ping_frame.seq_id,
            log_id: ping_frame.log_id,
            service: 42,
            method: FRAME_METHOD_CONTROL,
            headers: vec![Pbbp2Header {
                key: HEADER_TYPE.to_owned(),
                value: MESSAGE_TYPE_PONG.to_owned(),
            }],
            payload: pong_payload,
            ..Pbbp2Frame::default()
        };
        socket
            .send(AxumWsMessage::Binary(pong.encode().into()))
            .await
            .expect("send pong");

        // 2. Push a 2-fragment method=1 "event" frame out-of-order (seq=1 then seq=0).
        let event_json = br#"{"schema":"2.0","header":{"event_type":"im.message.receive_v1"},"event":{"text":"hello"}}"#;
        let split_at = event_json.len() / 2;
        let frag1 = Pbbp2Frame {
            seq_id: 101,
            log_id: 201,
            service: 42,
            method: FRAME_METHOD_DATA,
            headers: vec![
                Pbbp2Header {
                    key: HEADER_TYPE.to_owned(),
                    value: MESSAGE_TYPE_EVENT.to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_MESSAGE_ID.to_owned(),
                    value: "msg-frag-1".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SUM.to_owned(),
                    value: "2".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SEQ.to_owned(),
                    value: "1".to_owned(),
                },
            ],
            payload: event_json[split_at..].to_vec(),
            ..Pbbp2Frame::default()
        };
        let frag0 = Pbbp2Frame {
            seq_id: 102,
            log_id: 202,
            service: 42,
            method: FRAME_METHOD_DATA,
            headers: vec![
                Pbbp2Header {
                    key: HEADER_TYPE.to_owned(),
                    value: MESSAGE_TYPE_EVENT.to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_MESSAGE_ID.to_owned(),
                    value: "msg-frag-1".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SUM.to_owned(),
                    value: "2".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SEQ.to_owned(),
                    value: "0".to_owned(),
                },
            ],
            payload: event_json[..split_at].to_vec(),
            ..Pbbp2Frame::default()
        };
        let event_sent_at = Instant::now();
        socket
            .send(AxumWsMessage::Binary(frag1.encode().into()))
            .await
            .expect("send event fragment 1");
        socket
            .send(AxumWsMessage::Binary(frag0.encode().into()))
            .await
            .expect("send event fragment 0");

        // Receive event ACK (< 3s) with biz_rt header and {"code": 200}.
        let event_ack = loop {
            let msg = tokio::time::timeout(Duration::from_secs(3), socket.recv())
                .await
                .expect("event ACK timeout")
                .expect("ws open")
                .expect("ws frame");
            if let AxumWsMessage::Binary(bytes) = msg {
                let frame = Pbbp2Frame::decode(&bytes).expect("decode event ack");
                if frame.method == FRAME_METHOD_DATA {
                    break frame;
                }
            }
        };
        assert!(event_sent_at.elapsed() < Duration::from_secs(3));
        assert_eq!(event_ack.seq_id, 102);
        assert!(event_ack.header(HEADER_BIZ_RT).is_some());
        let ack_json: Value = serde_json::from_slice(&event_ack.payload).expect("ack json");
        assert_eq!(ack_json["code"], 200);

        // 3. Push a method=1 "card" frame and assert <3s ACK carries biz_rt + base64 data.
        let card_frame = Pbbp2Frame {
            seq_id: 103,
            log_id: 203,
            service: 42,
            method: FRAME_METHOD_DATA,
            headers: vec![
                Pbbp2Header {
                    key: HEADER_TYPE.to_owned(),
                    value: MESSAGE_TYPE_CARD.to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_MESSAGE_ID.to_owned(),
                    value: "msg-card-1".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SUM.to_owned(),
                    value: "1".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SEQ.to_owned(),
                    value: "0".to_owned(),
                },
            ],
            payload: br#"{"action":{"value":{"kind":"approval"}}}"#.to_vec(),
            ..Pbbp2Frame::default()
        };
        let card_sent_at = Instant::now();
        socket
            .send(AxumWsMessage::Binary(card_frame.encode().into()))
            .await
            .expect("send card frame");

        let card_ack = loop {
            let msg = tokio::time::timeout(Duration::from_secs(3), socket.recv())
                .await
                .expect("card ACK timeout")
                .expect("ws open")
                .expect("ws frame");
            if let AxumWsMessage::Binary(bytes) = msg {
                let frame = Pbbp2Frame::decode(&bytes).expect("decode card ack");
                if frame.method == FRAME_METHOD_DATA {
                    break frame;
                }
            }
        };
        assert!(card_sent_at.elapsed() < Duration::from_secs(3));
        assert_eq!(card_ack.seq_id, 103);
        assert!(card_ack.header(HEADER_BIZ_RT).is_some());
        let card_ack_json: Value =
            serde_json::from_slice(&card_ack.payload).expect("card ack json");
        assert_eq!(card_ack_json["code"], 200);
        let encoded_data = card_ack_json["data"]
            .as_str()
            .expect("card ack must include base64 data");
        let decoded_data_bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded_data)
            .expect("valid base64 card data");
        let decoded_data: Value =
            serde_json::from_slice(&decoded_data_bytes).expect("valid card data json");
        assert_eq!(decoded_data["toast"]["type"], "success");
        *state.conn1_done_ack.lock().await = Some("ok".to_owned());

        // 4. Stop answering pongs -> client must detect 2 * PingInterval staleness and disconnect.
        while let Some(Ok(msg)) = socket.recv().await {
            if matches!(msg, AxumWsMessage::Close(_)) {
                break;
            }
        }
    } else {
        // Reconnected session: wait for client's ping to confirm run_ws_session is active,
        // push one in-flight event frame, and verify cancel drains its ACK before WS Close.
        loop {
            let Some(Ok(msg)) = socket.recv().await else {
                return;
            };
            if let AxumWsMessage::Binary(bytes) = msg
                && let Ok(frame) = Pbbp2Frame::decode(&bytes)
                && frame.method == FRAME_METHOD_CONTROL
                && frame.header(HEADER_TYPE) == Some(MESSAGE_TYPE_PING)
            {
                break;
            }
        }

        let drain_frame = Pbbp2Frame {
            seq_id: 201,
            log_id: 301,
            service: 42,
            method: FRAME_METHOD_DATA,
            headers: vec![
                Pbbp2Header {
                    key: HEADER_TYPE.to_owned(),
                    value: MESSAGE_TYPE_EVENT.to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_MESSAGE_ID.to_owned(),
                    value: "msg-drain-1".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SUM.to_owned(),
                    value: "1".to_owned(),
                },
                Pbbp2Header {
                    key: HEADER_SEQ.to_owned(),
                    value: "0".to_owned(),
                },
            ],
            payload: br#"{"event":{"text":"drain-me"}}"#.to_vec(),
            ..Pbbp2Frame::default()
        };
        socket
            .send(AxumWsMessage::Binary(drain_frame.encode().into()))
            .await
            .expect("send drain event frame");

        while let Some(Ok(msg)) = socket.recv().await {
            match msg {
                AxumWsMessage::Binary(bytes) => {
                    if let Ok(frame) = Pbbp2Frame::decode(&bytes)
                        && frame.method == FRAME_METHOD_DATA
                        && frame.seq_id == 201
                    {
                        state.conn2_saw_drain_ack.store(true, Ordering::SeqCst);
                    }
                }
                AxumWsMessage::Close(_) => {
                    state.conn2_saw_close.store(true, Ordering::SeqCst);
                    state.conn2_closed_notify.notify_one();
                    break;
                }
                _ => {}
            }
        }
    }
}

#[test]
fn client_config_parses_feishu_integer_seconds_and_service_id() {
    let patch: WsClientConfigPatch = serde_json::from_value(json!({
        "ReconnectCount": -1,
        "ReconnectInterval": 120,
        "ReconnectNonce": 30,
        "PingInterval": 120
    }))
    .expect("parse real Feishu ClientConfig");
    let mut cfg = WsClientConfig::default();
    cfg.apply_patch(&patch);
    assert_eq!(cfg.reconnect_count, -1);
    assert_eq!(cfg.ping_interval(), Duration::from_secs(120));

    let url =
        Url::parse("wss://msg-frontier.feishu.cn/ws/v2?fpid=1&service_id=33554678&device_id=9")
            .unwrap();
    assert_eq!(parse_service_id(&url), 33_554_678);
}

#[tokio::test]
async fn ws_client_handshakes_pings_dispatches_event_and_card_frames_reconnects_on_stale_pong_and_drains_on_cancel()
 {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock WS server");
    let addr = listener.local_addr().expect("mock WS addr");
    let base_url = format!("http://{addr}");
    let state = MockWsServerState {
        ws_base_url: format!("ws://{addr}"),
        endpoint_hits: Arc::new(AtomicUsize::new(0)),
        conn2_ready: Arc::new(Notify::new()),
        conn2_saw_drain_ack: Arc::new(AtomicBool::new(false)),
        conn2_saw_close: Arc::new(AtomicBool::new(false)),
        conn2_closed_notify: Arc::new(Notify::new()),
        conn1_done_ack: Arc::new(Mutex::new(None)),
    };

    let app = Router::new()
        .route(
            "/callback/ws/endpoint",
            post(
                |State(state): State<MockWsServerState>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    assert_eq!(
                        headers.get("locale").and_then(|v| v.to_str().ok()),
                        Some("zh")
                    );
                    assert_eq!(body["AppID"], WS_APP_ID);
                    assert_eq!(body["AppSecret"], WS_APP_SECRET);
                    let hit = state.endpoint_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "URL": format!("{}/ws?service_id=42&conn={hit}", state.ws_base_url),
                                "ClientConfig": {
                                    "ReconnectCount": -1,
                                    "ReconnectInterval": 0,
                                    "ReconnectNonce": 0,
                                    "PingInterval": 0.25
                                }
                            }
                        })),
                    )
                },
            ),
        )
        .route(
            "/ws",
            get(
                |ws: WebSocketUpgrade,
                 Query(query): Query<WsQuery>,
                 State(state): State<MockWsServerState>| async move {
                    ws.on_upgrade(move |socket| handle_mock_ws(socket, query, state))
                        .into_response()
                },
            ),
        )
        .with_state(state.clone());

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: base_url,
        app_id: WS_APP_ID.to_owned(),
        app_secret: Some(WS_APP_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).expect("build auth client");
    let (abort_handle, cancel) = AbortHandle::new();

    let dispatched = Arc::new(Mutex::new(Vec::<(String, Vec<u8>)>::new()));
    let dispatched_clone = Arc::clone(&dispatched);
    let drain_started = Arc::clone(&state.conn2_ready);

    let loop_task = tokio::spawn(async move {
        run_feishu_ws_loop(auth, None, cancel, move |frame| {
            let dispatched = Arc::clone(&dispatched_clone);
            let drain_started = Arc::clone(&drain_started);
            async move {
                if frame.message_id.as_deref() == Some("msg-drain-1") {
                    drain_started.notify_one();
                    tokio::time::sleep(Duration::from_millis(60)).await;
                }
                dispatched
                    .lock()
                    .await
                    .push((frame.frame_type.clone(), frame.payload.clone()));
                if frame.frame_type == MESSAGE_TYPE_CARD {
                    WsDataDispatchOutcome::ok_with_data(json!({
                        "toast": { "type": "success", "content": "approved" }
                    }))
                } else {
                    WsDataDispatchOutcome::ok()
                }
            }
        })
        .await
    });

    // Wait until stale pong detection triggers a fresh /callback/ws/endpoint reconnect
    // and the in-flight handler on connection #2 has started.
    tokio::time::timeout(Duration::from_secs(5), state.conn2_ready.notified())
        .await
        .expect("client must detect stale pong and reconnect with fresh endpoint");

    assert_eq!(state.endpoint_hits.load(Ordering::SeqCst), 2);
    assert_eq!(state.conn1_done_ack.lock().await.as_deref(), Some("ok"));

    // Trigger graceful cancel drain while msg-drain-1 handler is still in flight.
    abort_handle.abort();
    let exit = tokio::time::timeout(Duration::from_secs(3), loop_task)
        .await
        .expect("ws loop must exit promptly on cancel")
        .expect("ws loop task join");
    assert!(
        exit.is_ok(),
        "ws loop must exit cleanly on cancel: {exit:?}"
    );

    tokio::time::timeout(Duration::from_secs(2), state.conn2_closed_notify.notified())
        .await
        .expect("server must receive WebSocket Close frame on cancel");
    assert!(
        state.conn2_saw_drain_ack.load(Ordering::SeqCst),
        "cancel drain must flush in-flight ACK before closing WebSocket"
    );
    assert!(
        state.conn2_saw_close.load(Ordering::SeqCst),
        "cancel drain must send a WebSocket Close frame"
    );

    let seen = dispatched.lock().await;
    assert_eq!(seen.len(), 3);
    assert_eq!(seen[0].0, MESSAGE_TYPE_EVENT);
    let parsed_event: Value = serde_json::from_slice(&seen[0].1).unwrap();
    assert_eq!(parsed_event["event"]["text"], "hello");
    assert_eq!(seen[1].0, MESSAGE_TYPE_CARD);
    assert_eq!(seen[2].0, MESSAGE_TYPE_EVENT);
}

struct MockTestSink {
    mode: MockSinkMode,
    buffered: Vec<WsMessage>,
    flushed: Vec<WsMessage>,
    poll_attempts: Arc<AtomicUsize>,
}

enum MockSinkMode {
    Healthy,
    AlwaysError,
    AlwaysPending,
    StallAfterFlushes(usize),
    BlockReadyUntil(Arc<AtomicBool>),
    BlockFlushUntil(Arc<AtomicBool>),
}

impl MockTestSink {
    fn new(mode: MockSinkMode) -> Self {
        Self {
            mode,
            buffered: Vec::new(),
            flushed: Vec::new(),
            poll_attempts: Arc::new(AtomicUsize::new(0)),
        }
    }
}

impl futures::Sink<WsMessage> for MockTestSink {
    type Error = &'static str;

    fn poll_ready(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.poll_attempts.fetch_add(1, Ordering::SeqCst);
        match &self.mode {
            MockSinkMode::Healthy | MockSinkMode::BlockFlushUntil(_) => {
                std::task::Poll::Ready(Ok(()))
            }
            MockSinkMode::StallAfterFlushes(limit) => {
                if self.flushed.len() < *limit {
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }
            MockSinkMode::AlwaysError => std::task::Poll::Ready(Err("sink broken")),
            MockSinkMode::AlwaysPending => std::task::Poll::Pending,
            MockSinkMode::BlockReadyUntil(flag) => {
                if flag.load(Ordering::SeqCst) {
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }
        }
    }

    fn start_send(mut self: std::pin::Pin<&mut Self>, item: WsMessage) -> Result<(), Self::Error> {
        self.buffered.push(item);
        Ok(())
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.poll_attempts.fetch_add(1, Ordering::SeqCst);
        match &self.mode {
            MockSinkMode::Healthy | MockSinkMode::BlockReadyUntil(_) => {
                let drained = std::mem::take(&mut self.buffered);
                self.flushed.extend(drained);
                std::task::Poll::Ready(Ok(()))
            }
            MockSinkMode::StallAfterFlushes(limit) => {
                if self.flushed.len() < *limit || self.buffered.is_empty() {
                    let drained = std::mem::take(&mut self.buffered);
                    self.flushed.extend(drained);
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }
            MockSinkMode::AlwaysError => std::task::Poll::Ready(Err("sink broken")),
            MockSinkMode::AlwaysPending => std::task::Poll::Pending,
            MockSinkMode::BlockFlushUntil(flag) => {
                if flag.load(Ordering::SeqCst) {
                    let drained = std::mem::take(&mut self.buffered);
                    self.flushed.extend(drained);
                    std::task::Poll::Ready(Ok(()))
                } else {
                    std::task::Poll::Pending
                }
            }
        }
    }

    fn poll_close(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

#[tokio::test]
async fn drain_and_close_flushes_popped_ack_before_close_and_strictly_bounds_stalled_or_broken_sinks()
 {
    // Case A: Pre-aborted cancel on a popped ACK preserves it and flushes [ack1, ack2, Close].
    {
        let (abort_handle, cancel) = AbortHandle::new();
        abort_handle.abort();
        let mut sink = MockTestSink::new(MockSinkMode::Healthy);
        let ack1 = WsMessage::Binary(b"ack-1".to_vec().into());
        let ack2 = WsMessage::Binary(b"ack-2".to_vec().into());

        let outcome = send_ws_or_cancel(&mut sink, ack1.clone(), WS_SEND_TIMEOUT, &cancel).await;
        let unsent = match outcome {
            SendOutcome::Cancelled { unsent } => unsent,
            _ => panic!("expected Cancelled outcome with preserved unsent ACK"),
        };
        assert_eq!(unsent.as_ref(), Some(&ack1));

        let (tx, mut rx) = mpsc::channel(4);
        tx.send(ack2.clone()).await.unwrap();
        drop(tx);
        let mut in_flight = JoinSet::new();
        drain_and_close(
            &mut sink,
            unsent,
            &mut rx,
            &mut in_flight,
            Duration::from_millis(500),
        )
        .await;

        assert_eq!(sink.flushed, vec![ack1, ack2, WsMessage::Close(None)]);
    }

    // Case B: Cancel while `poll_ready` is pending preserves `unsent` without dropping.
    {
        let (abort_handle, cancel) = AbortHandle::new();
        let ready_gate = Arc::new(AtomicBool::new(false));
        let mut sink = MockTestSink::new(MockSinkMode::BlockReadyUntil(Arc::clone(&ready_gate)));
        let ack = WsMessage::Binary(b"ack-backpressured".to_vec().into());

        let abort_clone = abort_handle.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            abort_clone.abort();
        });

        let outcome = send_ws_or_cancel(&mut sink, ack.clone(), WS_SEND_TIMEOUT, &cancel).await;
        let unsent = match outcome {
            SendOutcome::Cancelled { unsent } => unsent,
            _ => panic!("expected Cancelled outcome while poll_ready pending"),
        };
        assert_eq!(unsent.as_ref(), Some(&ack));

        ready_gate.store(true, Ordering::SeqCst);
        let (_tx, mut rx) = mpsc::channel(1);
        drop(_tx);
        let mut in_flight = JoinSet::new();
        drain_and_close(
            &mut sink,
            unsent,
            &mut rx,
            &mut in_flight,
            Duration::from_millis(500),
        )
        .await;
        assert_eq!(sink.flushed, vec![ack, WsMessage::Close(None)]);
    }

    // Case C: Cancel mid-flush after `start_send` returns `unsent: None` and flushes once without duplicating.
    {
        let (abort_handle, cancel) = AbortHandle::new();
        let flush_gate = Arc::new(AtomicBool::new(false));
        let mut sink = MockTestSink::new(MockSinkMode::BlockFlushUntil(Arc::clone(&flush_gate)));
        let ack = WsMessage::Binary(b"ack-buffered".to_vec().into());

        let abort_clone = abort_handle.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            abort_clone.abort();
        });

        let outcome = send_ws_or_cancel(&mut sink, ack.clone(), WS_SEND_TIMEOUT, &cancel).await;
        let unsent = match outcome {
            SendOutcome::Cancelled { unsent } => unsent,
            _ => panic!("expected Cancelled outcome during flush"),
        };
        assert!(
            unsent.is_none(),
            "item already buffered in sink must not be duplicated"
        );

        flush_gate.store(true, Ordering::SeqCst);
        let (_tx, mut rx) = mpsc::channel(1);
        drop(_tx);
        let mut in_flight = JoinSet::new();
        drain_and_close(
            &mut sink,
            unsent,
            &mut rx,
            &mut in_flight,
            Duration::from_millis(500),
        )
        .await;
        assert_eq!(sink.flushed, vec![ack, WsMessage::Close(None)]);
    }

    // Case D: Broken sink with 10 queued messages breaks immediately on first error.
    {
        let mut sink = MockTestSink::new(MockSinkMode::AlwaysError);
        let (tx, mut rx) = mpsc::channel(16);
        for idx in 0..10 {
            tx.send(WsMessage::Binary(format!("msg-{idx}").into_bytes().into()))
                .await
                .unwrap();
        }
        drop(tx);
        let mut in_flight = JoinSet::new();
        let started = Instant::now();
        drain_and_close(
            &mut sink,
            Some(WsMessage::Binary(b"popped".to_vec().into())),
            &mut rx,
            &mut in_flight,
            Duration::from_secs(2),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_millis(200),
            "broken sink must abort drain immediately, took {:?}",
            started.elapsed()
        );
        assert_eq!(
            sink.poll_attempts.load(Ordering::SeqCst),
            1,
            "broken sink must stop after first send failure instead of iterating queue"
        );
    }

    // Case E: Stalled sink with queued messages stays strictly bounded by `drain_timeout`.
    {
        let mut sink = MockTestSink::new(MockSinkMode::AlwaysPending);
        let (tx, mut rx) = mpsc::channel(8);
        for idx in 0..5 {
            tx.send(WsMessage::Binary(
                format!("stalled-{idx}").into_bytes().into(),
            ))
            .await
            .unwrap();
        }
        drop(tx);
        let mut in_flight = JoinSet::new();
        let drain_timeout = Duration::from_millis(120);
        let started = Instant::now();
        drain_and_close(
            &mut sink,
            Some(WsMessage::Binary(b"stalled-popped".to_vec().into())),
            &mut rx,
            &mut in_flight,
            drain_timeout,
        )
        .await;
        let elapsed = started.elapsed();
        assert!(
            elapsed >= drain_timeout && elapsed < Duration::from_millis(400),
            "stalled sink must terminate strictly at drain_timeout ({drain_timeout:?}), took {elapsed:?}"
        );
    }

    // Case F: Sink accepts 1st queued ACK then stalls inside drain loop -> stays bounded by `drain_timeout`.
    {
        let mut sink = MockTestSink::new(MockSinkMode::StallAfterFlushes(1));
        let (tx, mut rx) = mpsc::channel(8);
        for idx in 0..5 {
            tx.send(WsMessage::Binary(
                format!("loop-stalled-{idx}").into_bytes().into(),
            ))
            .await
            .unwrap();
        }
        drop(tx);
        let mut in_flight = JoinSet::new();
        let drain_timeout = Duration::from_millis(120);
        let started = Instant::now();
        drain_and_close(&mut sink, None, &mut rx, &mut in_flight, drain_timeout).await;
        let elapsed = started.elapsed();
        assert_eq!(sink.flushed.len(), 1);
        assert!(
            elapsed >= drain_timeout && elapsed < Duration::from_millis(400),
            "mid-loop stalled sink must terminate strictly at drain_timeout ({drain_timeout:?}), took {elapsed:?}"
        );
    }
}

#[derive(Clone, Default)]
struct CaptureWsLogSink {
    entries: Arc<StdMutex<Vec<(ChannelLogLevel, String, String)>>>,
}

impl CaptureWsLogSink {
    fn snapshot(&self) -> Vec<(ChannelLogLevel, String, String)> {
        self.entries.lock().unwrap().clone()
    }
}

impl ChannelLogSink for CaptureWsLogSink {
    fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
        self.entries
            .lock()
            .unwrap()
            .push((level, component.to_owned(), message.to_owned()));
    }
}

#[tokio::test]
async fn pong_timeout_triggers_early_reconnect_and_refetches_endpoint() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let ws_base_url = format!("ws://{addr}");
    let endpoint_hits = Arc::new(AtomicUsize::new(0));
    let conn2_ready = Arc::new(Notify::new());
    let pings_seen = Arc::new(AtomicUsize::new(0));

    #[derive(Clone)]
    struct PongTimeoutState {
        ws_base_url: String,
        endpoint_hits: Arc<AtomicUsize>,
        conn2_ready: Arc<Notify>,
        pings_seen: Arc<AtomicUsize>,
    }

    let state = PongTimeoutState {
        ws_base_url,
        endpoint_hits: Arc::clone(&endpoint_hits),
        conn2_ready: Arc::clone(&conn2_ready),
        pings_seen: Arc::clone(&pings_seen),
    };

    let app = Router::new()
        .route(
            "/callback/ws/endpoint",
            post(|State(st): State<PongTimeoutState>| async move {
                let hit = st.endpoint_hits.fetch_add(1, Ordering::SeqCst) + 1;
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": format!("{}/ws?service_id=7&conn={hit}", st.ws_base_url),
                            "ClientConfig": {
                                "ReconnectCount": -1,
                                "ReconnectInterval": 120.0,
                                "ReconnectNonce": 30.0,
                                "PingInterval": 10.0
                            }
                        }
                    })),
                )
            }),
        )
        .route(
            "/ws",
            get(
                |ws: WebSocketUpgrade,
                 Query(q): Query<WsQuery>,
                 State(st): State<PongTimeoutState>| async move {
                    ws.on_upgrade(move |mut socket| async move {
                        if q.conn >= 2 {
                            st.conn2_ready.notify_one();
                        }
                        while let Some(Ok(msg)) = socket.recv().await {
                            match msg {
                                AxumWsMessage::Binary(bytes) => {
                                    if let Ok(frame) = Pbbp2Frame::decode(&bytes)
                                        && frame.method == FRAME_METHOD_CONTROL
                                        && frame.header(HEADER_TYPE) == Some(MESSAGE_TYPE_PING)
                                    {
                                        // Drop ping without sending pong!
                                        st.pings_seen.fetch_add(1, Ordering::SeqCst);
                                    }
                                }
                                AxumWsMessage::Close(_) => break,
                                _ => {}
                            }
                        }
                    })
                    .into_response()
                },
            ),
        )
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: base_url,
        app_id: WS_APP_ID.to_owned(),
        app_secret: Some(WS_APP_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let sink = Arc::new(CaptureWsLogSink::default());
    let log_sink: Arc<dyn ChannelLogSink> = Arc::clone(&sink) as Arc<dyn ChannelLogSink>;
    let heartbeat = FeishuWsHeartbeatOptions {
        pong_timeout: Duration::from_millis(80),
        ..FeishuWsHeartbeatOptions::default()
    };
    let (abort_handle, cancel) = AbortHandle::new();

    let started = Instant::now();
    let loop_task = tokio::spawn(run_feishu_ws_loop_with_options(
        auth,
        Some(log_sink),
        heartbeat,
        cancel,
        |_| async { WsDataDispatchOutcome::ok() },
    ));

    tokio::time::timeout(Duration::from_secs(1), conn2_ready.notified())
        .await
        .expect("client must reconnect and refetch /callback/ws/endpoint in < 1s");

    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_secs(1),
        "early pong timeout must reconnect in < 1s instead of waiting 20s, took {elapsed:?}"
    );
    assert!(endpoint_hits.load(Ordering::SeqCst) >= 2);
    assert!(pings_seen.load(Ordering::SeqCst) >= 1);

    abort_handle.abort();
    let exit = tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .expect("loop shutdown")
        .expect("join");
    assert!(exit.is_ok());

    let logs = sink.snapshot();
    assert!(
        logs.iter()
            .any(|(_, comp, msg)| { comp == "feishu.ws" && msg.contains("ping pong timeout") }),
        "expected [feishu.ws] ping pong timeout log, got: {logs:?}"
    );
    assert!(
        logs.iter().all(|(_, _, msg)| !msg.contains(WS_APP_SECRET)),
        "logs must never leak app_secret"
    );
}

#[tokio::test]
async fn wall_clock_jump_triggers_immediate_probe_ping_and_reconnect_when_unanswered() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let ws_base_url = format!("ws://{addr}");
    let endpoint_hits = Arc::new(AtomicUsize::new(0));
    let conn1_pings = Arc::new(AtomicUsize::new(0));
    let conn2_ready = Arc::new(Notify::new());

    #[derive(Clone)]
    struct WakeJumpState {
        ws_base_url: String,
        endpoint_hits: Arc<AtomicUsize>,
        conn1_pings: Arc<AtomicUsize>,
        conn2_ready: Arc<Notify>,
    }

    let state = WakeJumpState {
        ws_base_url,
        endpoint_hits: Arc::clone(&endpoint_hits),
        conn1_pings: Arc::clone(&conn1_pings),
        conn2_ready: Arc::clone(&conn2_ready),
    };

    let app = Router::new()
        .route(
            "/callback/ws/endpoint",
            post(|State(st): State<WakeJumpState>| async move {
                let hit = st.endpoint_hits.fetch_add(1, Ordering::SeqCst) + 1;
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": format!("{}/ws?service_id=9&conn={hit}", st.ws_base_url),
                            "ClientConfig": {
                                "ReconnectCount": -1,
                                "ReconnectInterval": 120.0,
                                "ReconnectNonce": 30.0,
                                "PingInterval": 60.0
                            }
                        }
                    })),
                )
            }),
        )
        .route(
            "/ws",
            get(
                |ws: WebSocketUpgrade,
                 Query(q): Query<WsQuery>,
                 State(st): State<WakeJumpState>| async move {
                    ws.on_upgrade(move |mut socket| async move {
                        if q.conn >= 2 {
                            st.conn2_ready.notify_one();
                        }
                        while let Some(Ok(msg)) = socket.recv().await {
                            match msg {
                                AxumWsMessage::Binary(bytes) => {
                                    if let Ok(frame) = Pbbp2Frame::decode(&bytes)
                                        && frame.method == FRAME_METHOD_CONTROL
                                        && frame.header(HEADER_TYPE) == Some(MESSAGE_TYPE_PING)
                                    {
                                        let ping_idx = if q.conn == 1 {
                                            st.conn1_pings.fetch_add(1, Ordering::SeqCst) + 1
                                        } else {
                                            1
                                        };
                                        // Answer only the initial ping on conn 1 (and conn 2);
                                        // drop the wake-jump probe ping so pong_timeout fires.
                                        if ping_idx == 1 {
                                            let pong = Pbbp2Frame {
                                                seq_id: frame.seq_id,
                                                log_id: frame.log_id,
                                                service: frame.service,
                                                method: FRAME_METHOD_CONTROL,
                                                headers: vec![Pbbp2Header {
                                                    key: HEADER_TYPE.to_owned(),
                                                    value: MESSAGE_TYPE_PONG.to_owned(),
                                                }],
                                                ..Pbbp2Frame::default()
                                            };
                                            let _ = socket
                                                .send(AxumWsMessage::Binary(pong.encode().into()))
                                                .await;
                                        }
                                    }
                                }
                                AxumWsMessage::Close(_) => break,
                                _ => {}
                            }
                        }
                    })
                    .into_response()
                },
            ),
        )
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: base_url,
        app_id: WS_APP_ID.to_owned(),
        app_secret: Some(WS_APP_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let sink = Arc::new(CaptureWsLogSink::default());
    let log_sink: Arc<dyn ChannelLogSink> = Arc::clone(&sink) as Arc<dyn ChannelLogSink>;

    let base_clock = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let clock_checks = Arc::new(AtomicUsize::new(0));
    let clock_checks_clone = Arc::clone(&clock_checks);
    let heartbeat = FeishuWsHeartbeatOptions {
        wake_check_interval: Duration::from_millis(20),
        wake_jump_threshold: Duration::from_secs(15),
        pong_timeout: Duration::from_millis(80),
        wall_clock: Arc::new(move || {
            let n = clock_checks_clone.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 1 {
                base_clock
            } else {
                base_clock + Duration::from_secs(30)
            }
        }),
    };

    let (abort_handle, cancel) = AbortHandle::new();
    let started = Instant::now();
    let loop_task = tokio::spawn(run_feishu_ws_loop_with_options(
        auth,
        Some(log_sink),
        heartbeat,
        cancel,
        |_| async { WsDataDispatchOutcome::ok() },
    ));

    tokio::time::timeout(Duration::from_secs(1), conn2_ready.notified())
        .await
        .expect("wall-clock jump probe must reconnect within < 1s when unanswered");
    assert!(started.elapsed() < Duration::from_secs(1));
    assert!(
        conn1_pings.load(Ordering::SeqCst) >= 2,
        "wall-clock jump must trigger an immediate probe ping even with PingInterval=60s"
    );
    assert!(endpoint_hits.load(Ordering::SeqCst) >= 2);

    abort_handle.abort();
    let exit = tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .expect("loop shutdown")
        .expect("join");
    assert!(exit.is_ok());

    let logs = sink.snapshot();
    assert!(
        logs.iter().any(|(lvl, comp, msg)| {
            *lvl == ChannelLogLevel::Warn
                && comp == "feishu.ws"
                && msg.contains("wall-clock jump detected; probing connection")
        }),
        "expected Warn wall-clock jump log, got: {logs:?}"
    );
}

#[tokio::test]
async fn valid_data_frame_clears_pending_pong_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base_url = format!("http://{addr}");
    let ws_base_url = format!("ws://{addr}");
    let endpoint_hits = Arc::new(AtomicUsize::new(0));
    let saw_data_ack = Arc::new(Notify::new());
    let saw_probe_pong = Arc::new(Notify::new());

    #[derive(Clone)]
    struct ClearDeadlineState {
        ws_base_url: String,
        endpoint_hits: Arc<AtomicUsize>,
        saw_data_ack: Arc<Notify>,
        saw_probe_pong: Arc<Notify>,
    }

    let state = ClearDeadlineState {
        ws_base_url,
        endpoint_hits: Arc::clone(&endpoint_hits),
        saw_data_ack: Arc::clone(&saw_data_ack),
        saw_probe_pong: Arc::clone(&saw_probe_pong),
    };

    let app = Router::new()
        .route(
            "/callback/ws/endpoint",
            post(|State(st): State<ClearDeadlineState>| async move {
                let hit = st.endpoint_hits.fetch_add(1, Ordering::SeqCst) + 1;
                (
                    StatusCode::OK,
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "data": {
                            "URL": format!("{}/ws?service_id=11&conn={hit}", st.ws_base_url),
                            "ClientConfig": {
                                "ReconnectCount": -1,
                                "ReconnectInterval": 0,
                                "ReconnectNonce": 0,
                                "PingInterval": 10.0
                            }
                        }
                    })),
                )
            }),
        )
        .route(
            "/ws",
            get(
                |ws: WebSocketUpgrade, State(st): State<ClearDeadlineState>| async move {
                    ws.on_upgrade(move |mut socket| async move {
                        // 1. Wait for initial ping (arms pong_deadline = 80ms),
                        // DO NOT send pong — instead send a valid FRAME_METHOD_DATA frame!
                        while let Some(Ok(msg)) = socket.recv().await {
                            if let AxumWsMessage::Binary(bytes) = msg
                                && let Ok(frame) = Pbbp2Frame::decode(&bytes)
                                && frame.method == FRAME_METHOD_CONTROL
                                && frame.header(HEADER_TYPE) == Some(MESSAGE_TYPE_PING)
                            {
                                break;
                            }
                        }

                        let data_frame = Pbbp2Frame {
                            seq_id: 501,
                            log_id: 601,
                            service: 11,
                            method: FRAME_METHOD_DATA,
                            headers: vec![
                                Pbbp2Header {
                                    key: HEADER_TYPE.to_owned(),
                                    value: MESSAGE_TYPE_EVENT.to_owned(),
                                },
                                Pbbp2Header {
                                    key: HEADER_MESSAGE_ID.to_owned(),
                                    value: "msg-clear-deadline".to_owned(),
                                },
                                Pbbp2Header {
                                    key: HEADER_SUM.to_owned(),
                                    value: "1".to_owned(),
                                },
                                Pbbp2Header {
                                    key: HEADER_SEQ.to_owned(),
                                    value: "0".to_owned(),
                                },
                            ],
                            payload: br#"{"event":{"text":"alive"}}"#.to_vec(),
                            ..Pbbp2Frame::default()
                        };
                        socket
                            .send(AxumWsMessage::Binary(data_frame.encode().into()))
                            .await
                            .unwrap();

                        // 2. Acknowledge the data frame, then answer any subsequent probe ping with PONG.
                        while let Some(Ok(msg)) = socket.recv().await {
                            match msg {
                                AxumWsMessage::Binary(bytes) => {
                                    if let Ok(frame) = Pbbp2Frame::decode(&bytes) {
                                        if frame.method == FRAME_METHOD_DATA && frame.seq_id == 501
                                        {
                                            st.saw_data_ack.notify_one();
                                        } else if frame.method == FRAME_METHOD_CONTROL
                                            && frame.header(HEADER_TYPE) == Some(MESSAGE_TYPE_PING)
                                        {
                                            let pong = Pbbp2Frame {
                                                seq_id: frame.seq_id,
                                                log_id: frame.log_id,
                                                service: frame.service,
                                                method: FRAME_METHOD_CONTROL,
                                                headers: vec![Pbbp2Header {
                                                    key: HEADER_TYPE.to_owned(),
                                                    value: MESSAGE_TYPE_PONG.to_owned(),
                                                }],
                                                ..Pbbp2Frame::default()
                                            };
                                            let _ = socket
                                                .send(AxumWsMessage::Binary(pong.encode().into()))
                                                .await;
                                            st.saw_probe_pong.notify_one();
                                        }
                                    }
                                }
                                AxumWsMessage::Close(_) => break,
                                _ => {}
                            }
                        }
                    })
                    .into_response()
                },
            ),
        )
        .with_state(state);

    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let options = FeishuOptions {
        domain: base_url,
        app_id: WS_APP_ID.to_owned(),
        app_secret: Some(WS_APP_SECRET.to_owned()),
        ..FeishuOptions::default()
    };
    let auth = FeishuAuthClient::from_options(&options).unwrap();
    let base_clock = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    let allow_jump = Arc::new(AtomicBool::new(false));
    let jumped_once = Arc::new(AtomicBool::new(false));
    let allow_jump_clock = Arc::clone(&allow_jump);
    let jumped_once_clock = Arc::clone(&jumped_once);
    let heartbeat = FeishuWsHeartbeatOptions {
        wake_check_interval: Duration::from_millis(20),
        wake_jump_threshold: Duration::from_secs(15),
        pong_timeout: Duration::from_millis(80),
        wall_clock: Arc::new(move || {
            if allow_jump_clock.load(Ordering::SeqCst) || jumped_once_clock.load(Ordering::SeqCst) {
                jumped_once_clock.store(true, Ordering::SeqCst);
                base_clock + Duration::from_secs(30)
            } else {
                base_clock
            }
        }),
    };
    let (abort_handle, cancel) = AbortHandle::new();

    let loop_task = tokio::spawn(run_feishu_ws_loop_with_options(
        auth,
        None,
        heartbeat,
        cancel,
        |_| async { WsDataDispatchOutcome::ok() },
    ));

    tokio::time::timeout(Duration::from_secs(1), saw_data_ack.notified())
        .await
        .expect("data frame ACK must arrive");

    // Wait longer than 2 * pong_timeout (80ms) -> valid data frame cleared pong_deadline.
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert_eq!(
        endpoint_hits.load(Ordering::SeqCst),
        1,
        "valid data frame must clear pending pong_deadline and keep connection alive"
    );

    // Now trigger a wake-jump probe ping and reply with PONG -> must also clear pong_deadline.
    allow_jump.store(true, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(1), saw_probe_pong.notified())
        .await
        .expect("probe ping must be sent and answered with pong");
    tokio::time::sleep(Duration::from_millis(160)).await;
    assert_eq!(
        endpoint_hits.load(Ordering::SeqCst),
        1,
        "pong must clear pending pong_deadline and keep connection alive"
    );

    abort_handle.abort();
    let exit = tokio::time::timeout(Duration::from_secs(2), loop_task)
        .await
        .expect("loop shutdown")
        .expect("join");
    assert!(exit.is_ok());
}

#[tokio::test]
async fn immediate_reconnect_failure_falls_back_to_reconnect_delay_backoff() {
    // Case A: ReconnectImmediate triggers immediate /callback/ws/endpoint hit #2, which fails;
    // subsequent retries must honor ReconnectInterval backoff instead of spin-hammering.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let ws_base_url = format!("ws://{addr}");
        let endpoint_hits = Arc::new(AtomicUsize::new(0));
        let hit2_seen = Arc::new(Notify::new());

        #[derive(Clone)]
        struct EndpointFailState {
            ws_base_url: String,
            endpoint_hits: Arc<AtomicUsize>,
            hit2_seen: Arc<Notify>,
        }

        let state = EndpointFailState {
            ws_base_url,
            endpoint_hits: Arc::clone(&endpoint_hits),
            hit2_seen: Arc::clone(&hit2_seen),
        };

        let app = Router::new()
            .route(
                "/callback/ws/endpoint",
                post(|State(st): State<EndpointFailState>| async move {
                    let hit = st.endpoint_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    if hit >= 2 {
                        st.hit2_seen.notify_one();
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({ "code": 500, "msg": "simulated endpoint failure" })),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "URL": format!("{}/ws?service_id=15&conn={hit}", st.ws_base_url),
                                "ClientConfig": {
                                    "ReconnectCount": -1,
                                    "ReconnectInterval": 2.0,
                                    "ReconnectNonce": 0.0,
                                    "PingInterval": 10.0
                                }
                            }
                        })),
                    )
                }),
            )
            .route(
                "/ws",
                get(|ws: WebSocketUpgrade| async move {
                    ws.on_upgrade(|mut socket| async move {
                        while let Some(Ok(msg)) = socket.recv().await {
                            if matches!(msg, AxumWsMessage::Close(_)) {
                                break;
                            }
                        }
                    })
                    .into_response()
                }),
            )
            .with_state(state);

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let options = FeishuOptions {
            domain: base_url,
            app_id: WS_APP_ID.to_owned(),
            app_secret: Some(WS_APP_SECRET.to_owned()),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let sink = Arc::new(CaptureWsLogSink::default());
        let log_sink: Arc<dyn ChannelLogSink> = Arc::clone(&sink) as Arc<dyn ChannelLogSink>;
        let heartbeat = FeishuWsHeartbeatOptions {
            pong_timeout: Duration::from_millis(80),
            ..FeishuWsHeartbeatOptions::default()
        };
        let (abort_handle, cancel) = AbortHandle::new();

        let started = Instant::now();
        let loop_task = tokio::spawn(run_feishu_ws_loop_with_options(
            auth,
            Some(log_sink),
            heartbeat,
            cancel,
            |_| async { WsDataDispatchOutcome::ok() },
        ));

        tokio::time::timeout(Duration::from_millis(500), hit2_seen.notified())
            .await
            .expect("immediate reconnect must attempt endpoint hit #2 without 2s delay");
        assert!(started.elapsed() < Duration::from_millis(500));

        // Wait 300ms inside the 2000ms backoff window: hit count must stay at 2 (no spin loop).
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            endpoint_hits.load(Ordering::SeqCst),
            2,
            "failed immediate reconnect must back off via ReconnectInterval instead of spinning"
        );

        abort_handle.abort();
        let exit = tokio::time::timeout(Duration::from_secs(1), loop_task)
            .await
            .expect("backoff sleep must abort promptly on cancel")
            .expect("join");
        assert!(exit.is_ok());

        let logs = sink.snapshot();
        assert!(
            logs.iter().any(|(lvl, comp, msg)| {
                *lvl == ChannelLogLevel::Warn
                    && comp == "feishu.ws"
                    && msg.contains("endpoint handshake failed; retrying in 2000ms")
            }),
            "expected 2000ms backoff log after failed immediate reconnect, got: {logs:?}"
        );
    }

    // Case B: ReconnectImmediate hits WS connect failure when ReconnectCount = 1 ->
    // consecutive_reconnects increments to 2 > 1 and terminates immediately with Error.
    {
        let dead_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_listener.local_addr().unwrap();
        drop(dead_listener);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}");
        let ws_base_url = format!("ws://{addr}");
        let endpoint_hits = Arc::new(AtomicUsize::new(0));

        #[derive(Clone)]
        struct ConnectFailState {
            ws_base_url: String,
            dead_ws_url: String,
            endpoint_hits: Arc<AtomicUsize>,
        }

        let state = ConnectFailState {
            ws_base_url,
            dead_ws_url: format!("ws://{dead_addr}/ws?service_id=16"),
            endpoint_hits: Arc::clone(&endpoint_hits),
        };

        let app = Router::new()
            .route(
                "/callback/ws/endpoint",
                post(|State(st): State<ConnectFailState>| async move {
                    let hit = st.endpoint_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    let url = if hit == 1 {
                        format!("{}/ws?service_id=16&conn=1", st.ws_base_url)
                    } else {
                        st.dead_ws_url.clone()
                    };
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "URL": url,
                                "ClientConfig": {
                                    "ReconnectCount": 1,
                                    "ReconnectInterval": 2.0,
                                    "ReconnectNonce": 0.0,
                                    "PingInterval": 10.0
                                }
                            }
                        })),
                    )
                }),
            )
            .route(
                "/ws",
                get(|ws: WebSocketUpgrade| async move {
                    ws.on_upgrade(|mut socket| async move {
                        while let Some(Ok(msg)) = socket.recv().await {
                            if matches!(msg, AxumWsMessage::Close(_)) {
                                break;
                            }
                        }
                    })
                    .into_response()
                }),
            )
            .with_state(state);

        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let options = FeishuOptions {
            domain: base_url,
            app_id: WS_APP_ID.to_owned(),
            app_secret: Some(WS_APP_SECRET.to_owned()),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let sink = Arc::new(CaptureWsLogSink::default());
        let log_sink: Arc<dyn ChannelLogSink> = Arc::clone(&sink) as Arc<dyn ChannelLogSink>;
        let heartbeat = FeishuWsHeartbeatOptions {
            pong_timeout: Duration::from_millis(80),
            ..FeishuWsHeartbeatOptions::default()
        };
        let (_abort, cancel) = AbortHandle::new();

        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            run_feishu_ws_loop_with_options(auth, Some(log_sink), heartbeat, cancel, |_| async {
                WsDataDispatchOutcome::ok()
            }),
        )
        .await
        .expect("ReconnectCount=1 with failing immediate connect must terminate < 1s");

        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(endpoint_hits.load(Ordering::SeqCst), 2);
        let err = result.expect_err("exceeding ReconnectCount=1 must return error");
        assert!(
            err.to_string().contains("connect failed"),
            "unexpected error: {err:?}"
        );
    }
}
