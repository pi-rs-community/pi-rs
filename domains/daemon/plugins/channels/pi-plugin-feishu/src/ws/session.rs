use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use pi_channel_sdk::{ChannelLogLevel, ChannelLogSink};
use pi_contract::AbortSignal;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::proto::{
    FRAME_METHOD_CONTROL, FRAME_METHOD_DATA, FragmentAssembler, HEADER_BIZ_RT, HEADER_MESSAGE_ID,
    HEADER_SEQ, HEADER_SUM, HEADER_TRACE_ID, HEADER_TYPE, MESSAGE_TYPE_CARD, MESSAGE_TYPE_EVENT,
    MESSAGE_TYPE_PING, MESSAGE_TYPE_PONG, Pbbp2Frame,
};
use super::transport::{
    SendOutcome, build_ping_frame, drain_and_close, encode_ack_payload, send_ws_message,
    send_ws_or_cancel,
};
use super::{
    CANCEL_DRAIN_TIMEOUT, FeishuWsHeartbeatOptions, MAX_IN_FLIGHT_HANDLERS,
    OUTBOUND_QUEUE_CAPACITY, SessionExit, WS_CLOSE_TIMEOUT, WS_SEND_TIMEOUT, WsClientConfig,
    WsClientConfigPatch, WsDataDispatchOutcome, WsDataFrame, log_ws,
};
use crate::auth::FeishuAuthClient;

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
pub(super) async fn run_ws_session<H, Fut>(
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
