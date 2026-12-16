use std::collections::hash_map::RandomState;
use std::fmt;
use std::future::Future;
use std::hash::{BuildHasher, Hasher};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use base64::Engine as _;
use futures::{SinkExt, StreamExt};
use pi_plugin::channel::{ChannelLogLevel, ChannelLogSink};
use pi_plugin::{AbortSignal, PluginError};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use url::Url;

use crate::auth::{FeishuApiError, FeishuAuthClient, parse_retry_after_ms};
use crate::ws_proto::{
    FRAME_METHOD_CONTROL, FRAME_METHOD_DATA, FragmentAssembler, HEADER_BIZ_RT, HEADER_MESSAGE_ID,
    HEADER_SEQ, HEADER_SUM, HEADER_TRACE_ID, HEADER_TYPE, MESSAGE_TYPE_CARD, MESSAGE_TYPE_EVENT,
    MESSAGE_TYPE_PING, MESSAGE_TYPE_PONG, Pbbp2Frame, Pbbp2Header,
};

const DEFAULT_RECONNECT_COUNT: i32 = -1;
const DEFAULT_RECONNECT_INTERVAL_SECS: f64 = 120.0;
const DEFAULT_RECONNECT_NONCE_SECS: f64 = 30.0;
const DEFAULT_PING_INTERVAL_SECS: f64 = 120.0;
const INITIAL_HANDSHAKE_RETRY_SECS: f64 = 5.0;
const MIN_PING_INTERVAL_SECS: f64 = 0.05;
const MAX_CONFIG_INTERVAL_SECS: f64 = 3_600.0;
const WS_SEND_TIMEOUT: Duration = Duration::from_secs(5);
const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(1);
const CANCEL_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);
const OUTBOUND_QUEUE_CAPACITY: usize = 256;
const MAX_IN_FLIGHT_HANDLERS: usize = 128;

const DEFAULT_WAKE_CHECK_INTERVAL: Duration = Duration::from_secs(5);
const DEFAULT_WAKE_JUMP_THRESHOLD: Duration = Duration::from_secs(15);
const DEFAULT_PONG_TIMEOUT: Duration = Duration::from_secs(15);

pub(crate) type WallClockFn = Arc<dyn Fn() -> SystemTime + Send + Sync>;

/// Crate-internal heartbeat & sleep/network wake detection parameters for the Feishu WS session.
#[derive(Clone)]
pub(crate) struct FeishuWsHeartbeatOptions {
    pub wake_check_interval: Duration,
    pub wake_jump_threshold: Duration,
    pub pong_timeout: Duration,
    pub wall_clock: WallClockFn,
}

impl Default for FeishuWsHeartbeatOptions {
    fn default() -> Self {
        Self {
            wake_check_interval: DEFAULT_WAKE_CHECK_INTERVAL,
            wake_jump_threshold: DEFAULT_WAKE_JUMP_THRESHOLD,
            pong_timeout: DEFAULT_PONG_TIMEOUT,
            wall_clock: Arc::new(SystemTime::now),
        }
    }
}

impl fmt::Debug for FeishuWsHeartbeatOptions {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeishuWsHeartbeatOptions")
            .field("wake_check_interval", &self.wake_check_interval)
            .field("wake_jump_threshold", &self.wake_jump_threshold)
            .field("pong_timeout", &self.pong_timeout)
            .field("wall_clock", &"<fn>")
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WsDataFrame {
    pub frame_type: String,
    pub message_id: Option<String>,
    pub trace_id: Option<String>,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct WsDataDispatchOutcome {
    pub code: i32,
    pub data_json: Option<Value>,
}

impl WsDataDispatchOutcome {
    pub(crate) fn ok() -> Self {
        Self {
            code: 200,
            data_json: None,
        }
    }

    pub(crate) fn ok_with_data(data: Value) -> Self {
        Self {
            code: 200,
            data_json: Some(data),
        }
    }

    pub(crate) fn error(code: i32) -> Self {
        Self {
            code,
            data_json: None,
        }
    }
}

#[derive(Debug, Clone)]
struct WsClientConfig {
    reconnect_count: i32,
    reconnect_interval_secs: f64,
    reconnect_nonce_secs: f64,
    ping_interval_secs: f64,
}

impl Default for WsClientConfig {
    fn default() -> Self {
        Self {
            reconnect_count: DEFAULT_RECONNECT_COUNT,
            reconnect_interval_secs: DEFAULT_RECONNECT_INTERVAL_SECS,
            reconnect_nonce_secs: DEFAULT_RECONNECT_NONCE_SECS,
            ping_interval_secs: DEFAULT_PING_INTERVAL_SECS,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct WsClientConfigPatch {
    #[serde(rename = "ReconnectCount")]
    reconnect_count: Option<i32>,
    #[serde(rename = "ReconnectInterval")]
    reconnect_interval_secs: Option<f64>,
    #[serde(rename = "ReconnectNonce")]
    reconnect_nonce_secs: Option<f64>,
    #[serde(rename = "PingInterval")]
    ping_interval_secs: Option<f64>,
}

impl WsClientConfig {
    fn apply_patch(&mut self, patch: &WsClientConfigPatch) {
        if let Some(count) = patch.reconnect_count {
            self.reconnect_count = count;
        }
        if let Some(interval) = patch.reconnect_interval_secs
            && interval.is_finite()
            && interval >= 0.0
        {
            self.reconnect_interval_secs = interval;
        }
        if let Some(nonce) = patch.reconnect_nonce_secs
            && nonce.is_finite()
            && nonce >= 0.0
        {
            self.reconnect_nonce_secs = nonce;
        }
        if let Some(ping) = patch.ping_interval_secs
            && ping.is_finite()
            && ping > 0.0
        {
            self.ping_interval_secs = ping;
        }
    }

    fn ping_interval(&self) -> Duration {
        let secs = if self.ping_interval_secs.is_finite() && self.ping_interval_secs > 0.0 {
            self.ping_interval_secs
                .clamp(MIN_PING_INTERVAL_SECS, MAX_CONFIG_INTERVAL_SECS)
        } else {
            DEFAULT_PING_INTERVAL_SECS
        };
        Duration::from_secs_f64(secs)
    }

    fn reconnect_delay(&self) -> Duration {
        let base_secs =
            if self.reconnect_interval_secs.is_finite() && self.reconnect_interval_secs >= 0.0 {
                self.reconnect_interval_secs.min(MAX_CONFIG_INTERVAL_SECS)
            } else {
                DEFAULT_RECONNECT_INTERVAL_SECS
            };
        let nonce_secs =
            if self.reconnect_nonce_secs.is_finite() && self.reconnect_nonce_secs >= 0.0 {
                self.reconnect_nonce_secs.min(MAX_CONFIG_INTERVAL_SECS)
            } else {
                DEFAULT_RECONNECT_NONCE_SECS
            };
        Duration::from_secs_f64(base_secs) + jitter_duration(Duration::from_secs_f64(nonce_secs))
    }
}

pub(crate) struct WsEndpoint {
    pub url: String,
    pub service_id: i32,
    pub client_config: Option<WsClientConfigPatch>,
}

enum SessionExit {
    Cancelled,
    Reconnect,
    ReconnectImmediate,
}

fn log_ws(
    log_sink: Option<&Arc<dyn ChannelLogSink>>,
    client: &FeishuAuthClient,
    level: ChannelLogLevel,
    message: &str,
) {
    if let Some(sink) = log_sink {
        let redacted = client.redact_text(message, None);
        sink.log(level, "feishu.ws", &redacted);
    }
}

fn format_duration_compact(duration: Duration) -> String {
    let secs = duration.as_secs_f64();
    if secs >= 1.0 && secs.fract().abs() < 1e-6 {
        format!("{:.0}s", secs)
    } else if secs >= 1.0 {
        format!("{secs:.2}s")
    } else {
        format!("{}ms", duration.as_millis())
    }
}

/// Runs the Feishu outbound WebSocket long-connection loop until `cancel` is signalled.
pub(crate) async fn run_feishu_ws_loop<H, Fut>(
    client: FeishuAuthClient,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
    cancel: AbortSignal,
    handler: H,
) -> Result<(), PluginError>
where
    H: Fn(WsDataFrame) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WsDataDispatchOutcome> + Send + 'static,
{
    run_feishu_ws_loop_with_options(
        client,
        log_sink,
        FeishuWsHeartbeatOptions::default(),
        cancel,
        handler,
    )
    .await
}

/// Runs the Feishu outbound WebSocket loop with explicit heartbeat & wake-detection options.
pub(crate) async fn run_feishu_ws_loop_with_options<H, Fut>(
    client: FeishuAuthClient,
    log_sink: Option<Arc<dyn ChannelLogSink>>,
    heartbeat: FeishuWsHeartbeatOptions,
    cancel: AbortSignal,
    handler: H,
) -> Result<(), PluginError>
where
    H: Fn(WsDataFrame) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WsDataDispatchOutcome> + Send + 'static,
{
    // Workspace deliberately uses rustls's `ring` provider to avoid native `aws-lc-sys`/cmake builds.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let handler = Arc::new(handler);

    let mut config = WsClientConfig::default();
    let mut has_server_config = false;
    let mut consecutive_reconnects: u32 = 0;

    loop {
        if cancel.is_aborted() {
            return Ok(());
        }

        let endpoint = match fetch_ws_endpoint(&client, &cancel).await {
            Ok(endpoint) => endpoint,
            Err(FeishuApiError::Aborted) => return Ok(()),
            Err(error) => {
                consecutive_reconnects = consecutive_reconnects.saturating_add(1);
                let redacted_err = client.redact_text(&error.to_string(), None);
                if reconnect_limit_exceeded(&config, consecutive_reconnects) {
                    log_ws(
                        log_sink.as_ref(),
                        &client,
                        ChannelLogLevel::Error,
                        &format!(
                            "endpoint handshake failed; reconnect limit exceeded: {redacted_err}"
                        ),
                    );
                    return Err(PluginError::Failure(redacted_err));
                }
                let delay = if has_server_config {
                    config.reconnect_delay()
                } else {
                    Duration::from_secs_f64(INITIAL_HANDSHAKE_RETRY_SECS)
                };
                log_ws(
                    log_sink.as_ref(),
                    &client,
                    ChannelLogLevel::Warn,
                    &format!(
                        "endpoint handshake failed; retrying in {}ms: {redacted_err}",
                        delay.as_millis()
                    ),
                );
                if sleep_or_cancel(delay, &cancel).await {
                    return Ok(());
                }
                continue;
            }
        };

        if let Some(ref patch) = endpoint.client_config {
            config.apply_patch(patch);
            has_server_config = true;
        }

        let ws_connect = tokio::select! {
            _ = cancel.wait() => return Ok(()),
            result = connect_async(&endpoint.url) => result,
        };

        let (ws_stream, _) = match ws_connect {
            Ok(pair) => pair,
            Err(error) => {
                consecutive_reconnects = consecutive_reconnects.saturating_add(1);
                let redacted_err = client.redact_text(&error.to_string(), None);
                if reconnect_limit_exceeded(&config, consecutive_reconnects) {
                    log_ws(
                        log_sink.as_ref(),
                        &client,
                        ChannelLogLevel::Error,
                        &format!(
                            "websocket connect failed; reconnect limit exceeded: {redacted_err}"
                        ),
                    );
                    return Err(PluginError::Failure(format!(
                        "Feishu WebSocket connect failed: {redacted_err}"
                    )));
                }
                let delay = config.reconnect_delay();
                log_ws(
                    log_sink.as_ref(),
                    &client,
                    ChannelLogLevel::Warn,
                    &format!(
                        "websocket connect failed; retrying in {}ms: {redacted_err}",
                        delay.as_millis()
                    ),
                );
                if sleep_or_cancel(delay, &cancel).await {
                    return Ok(());
                }
                continue;
            }
        };

        consecutive_reconnects = 0;
        log_ws(
            log_sink.as_ref(),
            &client,
            ChannelLogLevel::Info,
            &format!(
                "connected (service_id={}, ping={})",
                endpoint.service_id,
                format_duration_compact(config.ping_interval())
            ),
        );
        match run_ws_session(
            ws_stream,
            endpoint.service_id,
            &mut config,
            &client,
            log_sink.as_ref(),
            &heartbeat,
            &cancel,
            &handler,
        )
        .await
        {
            SessionExit::Cancelled => return Ok(()),
            exit @ (SessionExit::Reconnect | SessionExit::ReconnectImmediate) => {
                if cancel.is_aborted() {
                    return Ok(());
                }
                consecutive_reconnects = consecutive_reconnects.saturating_add(1);
                if reconnect_limit_exceeded(&config, consecutive_reconnects) {
                    let msg = "Feishu WebSocket reconnect limit exceeded";
                    log_ws(log_sink.as_ref(), &client, ChannelLogLevel::Error, msg);
                    return Err(PluginError::Failure(msg.to_owned()));
                }
                let immediate =
                    matches!(exit, SessionExit::ReconnectImmediate) && consecutive_reconnects == 1;
                let delay = if immediate {
                    Duration::ZERO
                } else {
                    config.reconnect_delay()
                };
                log_ws(
                    log_sink.as_ref(),
                    &client,
                    ChannelLogLevel::Info,
                    &format!(
                        "reconnecting via /callback/ws/endpoint after {}ms (attempt={consecutive_reconnects})",
                        delay.as_millis()
                    ),
                );
                if sleep_or_cancel(delay, &cancel).await {
                    return Ok(());
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_frame_or_exit<S>(
    ws_sink: &mut S,
    msg: WsMessage,
    unsent_on_cancel: bool,
    cancel: &AbortSignal,
    out_tx: &mut Option<mpsc::Sender<WsMessage>>,
    out_rx: &mut mpsc::Receiver<WsMessage>,
    in_flight: &mut JoinSet<()>,
    log_sink: Option<&Arc<dyn ChannelLogSink>>,
    client: &FeishuAuthClient,
    fail_msg: &str,
) -> Result<(), SessionExit>
where
    S: futures::Sink<WsMessage> + Unpin,
{
    match send_ws_or_cancel(ws_sink, msg, WS_SEND_TIMEOUT, cancel).await {
        SendOutcome::Sent => Ok(()),
        SendOutcome::Failed => {
            log_ws(log_sink, client, ChannelLogLevel::Warn, fail_msg);
            Err(SessionExit::Reconnect)
        }
        SendOutcome::Cancelled { unsent } => {
            log_ws(
                log_sink,
                client,
                ChannelLogLevel::Info,
                "draining and closing websocket on shutdown",
            );
            drop(out_tx.take());
            let pending = if unsent_on_cancel { unsent } else { None };
            drain_and_close(ws_sink, pending, out_rx, in_flight, CANCEL_DRAIN_TIMEOUT).await;
            Err(SessionExit::Cancelled)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ws_session<H, Fut>(
    ws_stream: WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
    service_id: i32,
    config: &mut WsClientConfig,
    client: &FeishuAuthClient,
    log_sink: Option<&Arc<dyn ChannelLogSink>>,
    heartbeat: &FeishuWsHeartbeatOptions,
    cancel: &AbortSignal,
    handler: &Arc<H>,
) -> SessionExit
where
    H: Fn(WsDataFrame) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = WsDataDispatchOutcome> + Send + 'static,
{
    let (mut ws_sink, mut ws_source) = ws_stream.split();
    let (tx, mut out_rx) = mpsc::channel::<WsMessage>(OUTBOUND_QUEUE_CAPACITY);
    let mut out_tx = Some(tx);
    let mut in_flight: JoinSet<()> = JoinSet::new();
    let handler_permits = Arc::new(Semaphore::new(MAX_IN_FLIGHT_HANDLERS));
    let mut fragments = FragmentAssembler::default();

    if cancel.is_aborted() {
        log_ws(
            log_sink,
            client,
            ChannelLogLevel::Info,
            "draining and closing websocket on shutdown",
        );
        drop(out_tx.take());
        drain_and_close(
            &mut ws_sink,
            None,
            &mut out_rx,
            &mut in_flight,
            CANCEL_DRAIN_TIMEOUT,
        )
        .await;
        return SessionExit::Cancelled;
    }

    let mut ping_interval = config.ping_interval();
    let mut last_pong_at = Instant::now();
    // Send an initial ping immediately upon connect so blackholed sockets fail fast via `pong_timeout`.
    let mut next_ping_at = last_pong_at;
    let mut stale_deadline = last_pong_at + ping_interval.saturating_mul(2);
    let mut pong_deadline: Option<Instant> = None;

    let mut last_wall_clock = (heartbeat.wall_clock)();
    let wake_check_interval = heartbeat.wake_check_interval.max(Duration::from_millis(1));
    let pong_timeout = heartbeat.pong_timeout.max(Duration::from_millis(1));
    let mut wake_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + wake_check_interval,
        wake_check_interval,
    );
    wake_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        let ping_sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(next_ping_at));
        let stale_sleep = tokio::time::sleep_until(tokio::time::Instant::from_std(stale_deadline));
        let pong_timeout_sleep = async {
            match pong_deadline {
                Some(deadline) => {
                    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
                }
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            _ = cancel.wait() => {
                log_ws(
                    log_sink,
                    client,
                    ChannelLogLevel::Info,
                    "draining and closing websocket on shutdown",
                );
                drop(out_tx.take());
                drain_and_close(
                    &mut ws_sink,
                    None,
                    &mut out_rx,
                    &mut in_flight,
                    CANCEL_DRAIN_TIMEOUT,
                )
                .await;
                return SessionExit::Cancelled;
            }
            () = pong_timeout_sleep => {
                log_ws(
                    log_sink,
                    client,
                    ChannelLogLevel::Warn,
                    "ping pong timeout; reconnecting",
                );
                let _ = send_ws_message(&mut ws_sink, WsMessage::Close(None), WS_CLOSE_TIMEOUT).await;
                return SessionExit::ReconnectImmediate;
            }
            () = stale_sleep => {
                log_ws(
                    log_sink,
                    client,
                    ChannelLogLevel::Warn,
                    "connection stale (2 * PingInterval elapsed without pong); reconnecting",
                );
                let _ = send_ws_message(&mut ws_sink, WsMessage::Close(None), WS_CLOSE_TIMEOUT).await;
                return SessionExit::Reconnect;
            }
            _ = wake_tick.tick() => {
                let now_wall = (heartbeat.wall_clock)();
                let jumped = now_wall
                    .duration_since(last_wall_clock)
                    .is_ok_and(|elapsed| elapsed > heartbeat.wake_jump_threshold);
                last_wall_clock = now_wall;
                if jumped {
                    log_ws(
                        log_sink,
                        client,
                        ChannelLogLevel::Warn,
                        "wall-clock jump detected; probing connection",
                    );
                    let ping_frame = build_ping_frame(service_id);
                    if let Err(exit) = send_frame_or_exit(
                        &mut ws_sink,
                        WsMessage::Binary(ping_frame.encode().into()),
                        false,
                        cancel,
                        &mut out_tx,
                        &mut out_rx,
                        &mut in_flight,
                        log_sink,
                        client,
                        "websocket probe ping failed; reconnecting",
                    )
                    .await
                    {
                        return exit;
                    }
                    next_ping_at = arm_pong_deadline(
                        &mut pong_deadline,
                        pong_timeout,
                        ping_interval,
                    );
                }
            }
            () = ping_sleep => {
                let ping_frame = build_ping_frame(service_id);
                if let Err(exit) = send_frame_or_exit(
                    &mut ws_sink,
                    WsMessage::Binary(ping_frame.encode().into()),
                    false,
                    cancel,
                    &mut out_tx,
                    &mut out_rx,
                    &mut in_flight,
                    log_sink,
                    client,
                    "websocket ping send failed; reconnecting",
                )
                .await
                {
                    return exit;
                }
                next_ping_at = arm_pong_deadline(
                    &mut pong_deadline,
                    pong_timeout,
                    ping_interval,
                );
            }
            Some(outgoing) = out_rx.recv() => {
                if let Err(exit) = send_frame_or_exit(
                    &mut ws_sink,
                    outgoing,
                    true,
                    cancel,
                    &mut out_tx,
                    &mut out_rx,
                    &mut in_flight,
                    log_sink,
                    client,
                    "websocket outbound ACK send failed; reconnecting",
                )
                .await
                {
                    return exit;
                }
            }
            Some(_) = in_flight.join_next(), if !in_flight.is_empty() => {}
            incoming = ws_source.next() => {
                match incoming {
                    Some(Ok(WsMessage::Binary(bytes))) => {
                        let Ok(frame) = Pbbp2Frame::decode(&bytes) else {
                            continue;
                        };
                        match frame.method {
                            FRAME_METHOD_CONTROL => {
                                match frame.header(HEADER_TYPE) {
                                    Some(MESSAGE_TYPE_PONG) => {
                                        last_pong_at = Instant::now();
                                        pong_deadline = None;
                                        if !frame.payload.is_empty()
                                            && let Ok(patch) = serde_json::from_slice::<WsClientConfigPatch>(&frame.payload)
                                        {
                                            config.apply_patch(&patch);
                                            ping_interval = config.ping_interval();
                                        }
                                        next_ping_at = last_pong_at + ping_interval;
                                        stale_deadline = last_pong_at + ping_interval.saturating_mul(2);
                                    }
                                    Some(MESSAGE_TYPE_PING) => {
                                        let mut pong = frame;
                                        pong.set_header(HEADER_TYPE, MESSAGE_TYPE_PONG);
                                        if let Err(exit) = send_frame_or_exit(
                                            &mut ws_sink,
                                            WsMessage::Binary(pong.encode().into()),
                                            false,
                                            cancel,
                                            &mut out_tx,
                                            &mut out_rx,
                                            &mut in_flight,
                                            log_sink,
                                            client,
                                            "websocket pong reply failed; reconnecting",
                                        )
                                        .await
                                        {
                                            return exit;
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            FRAME_METHOD_DATA => {
                                let now = Instant::now();
                                pong_deadline = None;
                                stale_deadline = now + ping_interval.saturating_mul(2);

                                let frame_type = frame.header(HEADER_TYPE).unwrap_or_default().to_owned();
                                let message_id = frame.header(HEADER_MESSAGE_ID).map(str::to_owned);
                                let trace_id = frame.header(HEADER_TRACE_ID).map(str::to_owned);
                                let sum = frame.header_usize(HEADER_SUM).unwrap_or(1);
                                let seq = frame.header_usize(HEADER_SEQ).unwrap_or(0);

                                let assembled = fragments.push(
                                    message_id.as_deref().unwrap_or_default(),
                                    sum,
                                    seq,
                                    frame.payload,
                                    now,
                                );
                                let Some(payload) = assembled else {
                                    continue;
                                };

                                let mut reply_template = Pbbp2Frame {
                                    seq_id: frame.seq_id,
                                    log_id: frame.log_id,
                                    service: frame.service,
                                    method: frame.method,
                                    headers: frame.headers,
                                    payload_encoding: frame.payload_encoding,
                                    payload_type: frame.payload_type,
                                    payload: Vec::new(),
                                    log_id_new: frame.log_id_new,
                                };
                                let Some(tx) = out_tx.as_ref().cloned() else {
                                    continue;
                                };
                                let Ok(permit) = Arc::clone(&handler_permits).try_acquire_owned() else {
                                    reply_template.set_header(HEADER_BIZ_RT, "0");
                                    reply_template.payload =
                                        encode_ack_payload(&WsDataDispatchOutcome::error(503));
                                    let _ = tx.try_send(WsMessage::Binary(
                                        reply_template.encode().into(),
                                    ));
                                    continue;
                                };
                                let handler = Arc::clone(handler);
                                in_flight.spawn(async move {
                                    let _permit = permit;
                                    let started = Instant::now();
                                    let outcome = match frame_type.as_str() {
                                        MESSAGE_TYPE_EVENT | MESSAGE_TYPE_CARD => {
                                            handler(WsDataFrame {
                                                frame_type,
                                                message_id,
                                                trace_id,
                                                payload,
                                            })
                                            .await
                                        }
                                        _ => WsDataDispatchOutcome::ok(),
                                    };
                                    let biz_rt_ms = started.elapsed().as_millis().to_string();
                                    reply_template.set_header(HEADER_BIZ_RT, biz_rt_ms);
                                    reply_template.payload = encode_ack_payload(&outcome);
                                    let _ = tx
                                        .send(WsMessage::Binary(reply_template.encode().into()))
                                        .await;
                                });
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(WsMessage::Ping(data))) => {
                        if let Err(exit) = send_frame_or_exit(
                            &mut ws_sink,
                            WsMessage::Pong(data),
                            false,
                            cancel,
                            &mut out_tx,
                            &mut out_rx,
                            &mut in_flight,
                            log_sink,
                            client,
                            "websocket protocol pong failed; reconnecting",
                        )
                        .await
                        {
                            return exit;
                        }
                    }
                    Some(Ok(WsMessage::Pong(_) | WsMessage::Text(_) | WsMessage::Frame(_))) => {}
                    Some(Ok(WsMessage::Close(_))) => {
                        log_ws(
                            log_sink,
                            client,
                            ChannelLogLevel::Info,
                            "websocket closed by peer; reconnecting",
                        );
                        let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_sink.close()).await;
                        return SessionExit::Reconnect;
                    }
                    Some(Err(err)) => {
                        log_ws(
                            log_sink,
                            client,
                            ChannelLogLevel::Warn,
                            &format!("websocket read error; reconnecting: {err}"),
                        );
                        let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_sink.close()).await;
                        return SessionExit::Reconnect;
                    }
                    None => {
                        log_ws(
                            log_sink,
                            client,
                            ChannelLogLevel::Warn,
                            "websocket stream ended; reconnecting",
                        );
                        let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_sink.close()).await;
                        return SessionExit::Reconnect;
                    }
                }
            }
        }
    }
}

fn arm_pong_deadline(
    pong_deadline: &mut Option<Instant>,
    pong_timeout: Duration,
    ping_interval: Duration,
) -> Instant {
    let now = Instant::now();
    let effective_timeout = pong_timeout
        .min(ping_interval)
        .max(Duration::from_millis(1));
    let candidate = now + effective_timeout;
    *pong_deadline = Some(pong_deadline.map_or(candidate, |prev| prev.min(candidate)));
    now + ping_interval
}

enum SendOutcome {
    Sent,
    Failed,
    /// Cancelled before `start_send` consumed the item (`Some(msg)` must still be sent)
    /// or during `flush` after `start_send` buffered it (`None`; sink must be flushed).
    Cancelled {
        unsent: Option<WsMessage>,
    },
}

async fn send_ws_message<S>(ws_sink: &mut S, msg: WsMessage, timeout: Duration) -> bool
where
    S: futures::Sink<WsMessage> + Unpin,
{
    matches!(
        tokio::time::timeout(timeout, ws_sink.send(msg)).await,
        Ok(Ok(()))
    )
}

async fn send_ws_or_cancel<S>(
    ws_sink: &mut S,
    msg: WsMessage,
    timeout: Duration,
    cancel: &AbortSignal,
) -> SendOutcome
where
    S: futures::Sink<WsMessage> + Unpin,
{
    if cancel.is_aborted() {
        return SendOutcome::Cancelled { unsent: Some(msg) };
    }
    let deadline = tokio::time::Instant::now() + timeout;

    let ready = tokio::select! {
        biased;
        _ = cancel.wait() => {
            return SendOutcome::Cancelled { unsent: Some(msg) };
        }
        res = tokio::time::timeout_at(
            deadline,
            futures::future::poll_fn(|cx| std::pin::Pin::new(&mut *ws_sink).poll_ready(cx)),
        ) => res,
    };
    match ready {
        Ok(Ok(())) => {}
        _ => return SendOutcome::Failed,
    }

    if std::pin::Pin::new(&mut *ws_sink).start_send(msg).is_err() {
        return SendOutcome::Failed;
    }

    let flushed = tokio::select! {
        biased;
        _ = cancel.wait() => {
            return SendOutcome::Cancelled { unsent: None };
        }
        res = tokio::time::timeout_at(deadline, ws_sink.flush()) => res,
    };
    match flushed {
        Ok(Ok(())) => SendOutcome::Sent,
        _ => SendOutcome::Failed,
    }
}

async fn drain_and_close<S>(
    ws_sink: &mut S,
    pending_outgoing: Option<WsMessage>,
    out_rx: &mut mpsc::Receiver<WsMessage>,
    in_flight: &mut JoinSet<()>,
    drain_timeout: Duration,
) where
    S: futures::Sink<WsMessage> + Unpin,
{
    let drain_deadline = tokio::time::Instant::now() + drain_timeout;
    let mut sink_healthy = true;

    if let Some(message) = pending_outgoing {
        let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() || !send_ws_message(ws_sink, message, remaining).await {
            sink_healthy = false;
        }
    } else {
        let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero()
            || !matches!(
                tokio::time::timeout(remaining, ws_sink.flush()).await,
                Ok(Ok(()))
            )
        {
            sink_healthy = false;
        }
    }

    if sink_healthy {
        loop {
            let remaining = drain_deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let sleep = tokio::time::sleep_until(drain_deadline);
            tokio::select! {
                biased;
                () = sleep => break,
                msg = out_rx.recv() => {
                    match msg {
                        Some(message) => {
                            let send_budget = drain_deadline
                                .saturating_duration_since(tokio::time::Instant::now());
                            if send_budget.is_zero()
                                || !send_ws_message(ws_sink, message, send_budget).await
                            {
                                sink_healthy = false;
                                break;
                            }
                        }
                        None => break,
                    }
                }
                Some(_) = in_flight.join_next(), if !in_flight.is_empty() => {}
            }
        }
    }

    in_flight.abort_all();
    if sink_healthy {
        let _ = send_ws_message(ws_sink, WsMessage::Close(None), WS_CLOSE_TIMEOUT).await;
        let _ = tokio::time::timeout(WS_CLOSE_TIMEOUT, ws_sink.flush()).await;
    }
}

pub(crate) async fn fetch_ws_endpoint(
    client: &FeishuAuthClient,
    cancel: &AbortSignal,
) -> Result<WsEndpoint, FeishuApiError> {
    let request = client
        .http()
        .post(client.api_url("/callback/ws/endpoint"))
        .header("locale", "zh")
        .json(&json!({
            "AppID": client.app_id(),
            "AppSecret": client.app_secret(),
        }));

    let response = tokio::select! {
        _ = cancel.wait() => return Err(FeishuApiError::Aborted),
        res = request.send() => res.map_err(|error| client.map_reqwest_error(error, None))?,
    };

    let status = response.status();
    let retry_after_ms = parse_retry_after_ms(response.headers());
    let bytes = tokio::select! {
        _ = cancel.wait() => return Err(FeishuApiError::Aborted),
        res = response.bytes() => res.map_err(|error| client.map_reqwest_error(error, None))?,
    };

    let payload = client.parse_feishu_json_response(status, retry_after_ms, &bytes, None)?;
    let data = payload.get("data").ok_or_else(|| {
        FeishuApiError::Decode("Feishu /callback/ws/endpoint response missing `data`".to_owned())
    })?;
    let url = data
        .get("URL")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            FeishuApiError::Decode(
                "Feishu /callback/ws/endpoint response missing non-empty `data.URL`".to_owned(),
            )
        })?
        .to_owned();

    let parsed_url = Url::parse(&url).map_err(|error| {
        FeishuApiError::Decode(format!(
            "Feishu /callback/ws/endpoint returned invalid URL: {error}"
        ))
    })?;
    if !matches!(parsed_url.scheme(), "ws" | "wss") {
        return Err(FeishuApiError::Decode(format!(
            "Feishu /callback/ws/endpoint returned unsupported scheme `{}`",
            parsed_url.scheme()
        )));
    }

    let service_id = parse_service_id(&parsed_url);
    let client_config = data
        .get("ClientConfig")
        .filter(|value| !value.is_null())
        .map(|value| serde_json::from_value::<WsClientConfigPatch>(value.clone()))
        .transpose()
        .map_err(|error| {
            FeishuApiError::Decode(format!(
                "Feishu /callback/ws/endpoint invalid ClientConfig: {error}"
            ))
        })?;

    Ok(WsEndpoint {
        url,
        service_id,
        client_config,
    })
}

fn parse_service_id(url: &Url) -> i32 {
    url.query_pairs()
        .find(|(key, _)| key == "service_id")
        .and_then(|(_, value)| value.parse::<i32>().ok())
        .unwrap_or(0)
}

fn build_ping_frame(service_id: i32) -> Pbbp2Frame {
    Pbbp2Frame {
        seq_id: 0,
        log_id: 0,
        service: service_id,
        method: FRAME_METHOD_CONTROL,
        headers: vec![Pbbp2Header {
            key: HEADER_TYPE.to_owned(),
            value: MESSAGE_TYPE_PING.to_owned(),
        }],
        payload_encoding: String::new(),
        payload_type: String::new(),
        payload: Vec::new(),
        log_id_new: String::new(),
    }
}

fn encode_ack_payload(outcome: &WsDataDispatchOutcome) -> Vec<u8> {
    let body = if let Some(ref data) = outcome.data_json {
        let encoded_bytes = serde_json::to_vec(data).unwrap_or_default();
        let encoded_b64 = base64::engine::general_purpose::STANDARD.encode(encoded_bytes);
        json!({
            "code": outcome.code,
            "data": encoded_b64,
        })
    } else {
        json!({
            "code": outcome.code,
        })
    };
    serde_json::to_vec(&body).unwrap_or_else(|_| br#"{"code":200}"#.to_vec())
}

fn reconnect_limit_exceeded(config: &WsClientConfig, attempts: u32) -> bool {
    config.reconnect_count >= 0 && attempts > config.reconnect_count as u32
}

async fn sleep_or_cancel(delay: Duration, cancel: &AbortSignal) -> bool {
    if delay.is_zero() {
        return cancel.is_aborted();
    }
    tokio::select! {
        _ = cancel.wait() => true,
        () = tokio::time::sleep(delay) => false,
    }
}

fn jitter_duration(max_nonce: Duration) -> Duration {
    let max_ms = u64::try_from(max_nonce.as_millis()).unwrap_or(u64::MAX);
    if max_ms == 0 {
        return Duration::ZERO;
    }
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(max_ms);
    let sample = hasher.finish();
    Duration::from_millis(sample % max_ms.saturating_add(1))
}

#[cfg(test)]
mod tests {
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
    use pi_plugin::AbortHandle;
    use pi_plugin::channel::{ChannelLogLevel, ChannelLogSink};
    use serde::Deserialize;
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::sync::{Mutex, Notify};

    use super::*;
    use crate::FeishuOptions;
    use crate::ws_proto::{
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

        fn start_send(
            mut self: std::pin::Pin<&mut Self>,
            item: WsMessage,
        ) -> Result<(), Self::Error> {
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

            let outcome =
                send_ws_or_cancel(&mut sink, ack1.clone(), WS_SEND_TIMEOUT, &cancel).await;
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
            let mut sink =
                MockTestSink::new(MockSinkMode::BlockReadyUntil(Arc::clone(&ready_gate)));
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
            let mut sink =
                MockTestSink::new(MockSinkMode::BlockFlushUntil(Arc::clone(&flush_gate)));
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
                                                    .send(AxumWsMessage::Binary(
                                                        pong.encode().into(),
                                                    ))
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
                                            if frame.method == FRAME_METHOD_DATA
                                                && frame.seq_id == 501
                                            {
                                                st.saw_data_ack.notify_one();
                                            } else if frame.method == FRAME_METHOD_CONTROL
                                                && frame.header(HEADER_TYPE)
                                                    == Some(MESSAGE_TYPE_PING)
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
                                                    .send(AxumWsMessage::Binary(
                                                        pong.encode().into(),
                                                    ))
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
                if allow_jump_clock.load(Ordering::SeqCst)
                    || jumped_once_clock.load(Ordering::SeqCst)
                {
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
                run_feishu_ws_loop_with_options(
                    auth,
                    Some(log_sink),
                    heartbeat,
                    cancel,
                    |_| async { WsDataDispatchOutcome::ok() },
                ),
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
}
