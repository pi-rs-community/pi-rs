use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher, Hasher};
use std::time::Duration;

use base64::Engine as _;
use futures::SinkExt;
use pi_contract::AbortSignal;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use url::Url;

use super::proto::{FRAME_METHOD_CONTROL, HEADER_TYPE, MESSAGE_TYPE_PING, Pbbp2Frame, Pbbp2Header};
use super::{
    WS_CLOSE_TIMEOUT, WsClientConfig, WsClientConfigPatch, WsDataDispatchOutcome, WsEndpoint,
};
use crate::auth::{FeishuApiError, FeishuAuthClient, parse_retry_after_ms};

pub(super) enum SendOutcome {
    Sent,
    Failed,
    /// Cancelled before `start_send` consumed the item (`Some(msg)` must still be sent)
    /// or during `flush` after `start_send` buffered it (`None`; sink must be flushed).
    Cancelled {
        unsent: Option<WsMessage>,
    },
}

pub(super) async fn send_ws_message<S>(ws_sink: &mut S, msg: WsMessage, timeout: Duration) -> bool
where
    S: futures::Sink<WsMessage> + Unpin,
{
    matches!(
        tokio::time::timeout(timeout, ws_sink.send(msg)).await,
        Ok(Ok(()))
    )
}

pub(super) async fn send_ws_or_cancel<S>(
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

pub(super) async fn drain_and_close<S>(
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

pub(super) fn parse_service_id(url: &Url) -> i32 {
    url.query_pairs()
        .find(|(key, _)| key == "service_id")
        .and_then(|(_, value)| value.parse::<i32>().ok())
        .unwrap_or(0)
}

pub(super) fn build_ping_frame(service_id: i32) -> Pbbp2Frame {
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

pub(super) fn encode_ack_payload(outcome: &WsDataDispatchOutcome) -> Vec<u8> {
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

pub(super) fn reconnect_limit_exceeded(config: &WsClientConfig, attempts: u32) -> bool {
    config.reconnect_count >= 0 && attempts > config.reconnect_count as u32
}

pub(super) async fn sleep_or_cancel(delay: Duration, cancel: &AbortSignal) -> bool {
    if delay.is_zero() {
        return cancel.is_aborted();
    }
    tokio::select! {
        _ = cancel.wait() => true,
        () = tokio::time::sleep(delay) => false,
    }
}

pub(super) fn jitter_duration(max_nonce: Duration) -> Duration {
    let max_ms = u64::try_from(max_nonce.as_millis()).unwrap_or(u64::MAX);
    if max_ms == 0 {
        return Duration::ZERO;
    }
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_u64(max_ms);
    let sample = hasher.finish();
    Duration::from_millis(sample % max_ms.saturating_add(1))
}
