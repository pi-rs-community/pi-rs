pub(crate) mod proto;
mod session;
mod transport;

pub(crate) use transport::fetch_ws_endpoint;
#[cfg(test)]
use transport::parse_service_id;

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use pi_channel_sdk::{ChannelLogLevel, ChannelLogSink};
use pi_contract::{AbortSignal, PluginError};
use serde::Deserialize;
use serde_json::Value;
use tokio_tungstenite::connect_async;

use self::session::run_ws_session;
use self::transport::{
    jitter_duration as ws_jitter_duration, reconnect_limit_exceeded as ws_reconnect_limit_exceeded,
    sleep_or_cancel,
};
use crate::auth::{FeishuApiError, FeishuAuthClient};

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
        Duration::from_secs_f64(base_secs) + ws_jitter_duration(Duration::from_secs_f64(nonce_secs))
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
                if ws_reconnect_limit_exceeded(&config, consecutive_reconnects) {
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
                if ws_reconnect_limit_exceeded(&config, consecutive_reconnects) {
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
                if ws_reconnect_limit_exceeded(&config, consecutive_reconnects) {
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

#[cfg(test)]
#[path = "../../tests/unit/ws_client_tests.rs"]
mod tests;
