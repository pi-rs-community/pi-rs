mod client;

use std::fmt;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pi_channel_sdk::ChannelDeliveryError;
use reqwest::StatusCode;
use reqwest::header::{HeaderMap, RETRY_AFTER};
use serde_json::Value;
use tokio::sync::{Mutex, RwLock};
use url::Url;

use crate::FeishuOptions;

/// Proactive refresh lead window before token expiry (5 minutes).
pub(crate) const TOKEN_REFRESH_LEAD_TIME: Duration = Duration::from_secs(5 * 60);
const DEFAULT_TOKEN_EXPIRE_SECS: u64 = 7_200;
const MAX_TOKEN_EXPIRE_SECS: u64 = 30 * 24 * 3_600;
const MAX_ERROR_BODY_SCAN_BYTES: usize = 8 * 1024;
const MAX_ERROR_PREVIEW_CHARS: usize = 256;
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// Feishu Open Platform invalid/expired tenant_access_token codes.
pub(crate) const FEISHU_CODE_TOKEN_INVALID_1: i64 = 99_991_663;
pub(crate) const FEISHU_CODE_TOKEN_INVALID_2: i64 = 99_991_668;
/// Feishu Open Platform rate-limit codes.
pub(crate) const FEISHU_CODE_RATE_LIMITED_1: i64 = 99_991_400;
pub(crate) const FEISHU_CODE_RATE_LIMITED_2: i64 = 230_020;

#[derive(Debug, thiserror::Error)]
pub(crate) enum FeishuApiError {
    #[error("feishu configuration error: {0}")]
    Config(String),
    #[error("feishu HTTP transport error (status {status:?}): {message}")]
    Http {
        status: Option<u16>,
        message: String,
        retry_after_ms: Option<u64>,
    },
    #[error("feishu API error (code {code}, status {http_status}): {msg}")]
    Api {
        code: i64,
        msg: String,
        http_status: u16,
        retry_after_ms: Option<u64>,
    },
    #[error("feishu response decode error: {0}")]
    Decode(String),
    #[error("feishu operation aborted")]
    Aborted,
}

impl FeishuApiError {
    pub(crate) fn is_token_invalid(&self) -> bool {
        match self {
            Self::Api {
                code, http_status, ..
            } => {
                *http_status == 401
                    || *code == FEISHU_CODE_TOKEN_INVALID_1
                    || *code == FEISHU_CODE_TOKEN_INVALID_2
            }
            Self::Http {
                status: Some(401), ..
            } => true,
            _ => false,
        }
    }

    pub(crate) fn is_rate_limited(&self) -> bool {
        match self {
            Self::Api {
                code, http_status, ..
            } => {
                *http_status == 429
                    || *code == FEISHU_CODE_RATE_LIMITED_1
                    || *code == FEISHU_CODE_RATE_LIMITED_2
            }
            Self::Http {
                status: Some(429), ..
            } => true,
            _ => false,
        }
    }

    pub(crate) fn retry_after_ms(&self) -> Option<u64> {
        match self {
            Self::Api { retry_after_ms, .. } | Self::Http { retry_after_ms, .. } => *retry_after_ms,
            _ => None,
        }
    }

    pub(crate) fn to_delivery_error(&self) -> ChannelDeliveryError {
        match self {
            Self::Aborted => ChannelDeliveryError::Aborted,
            err if err.is_rate_limited() => {
                ChannelDeliveryError::retryable(err.to_string(), err.retry_after_ms())
            }
            Self::Http {
                status: None | Some(408) | Some(500..=599),
                retry_after_ms,
                ..
            } => ChannelDeliveryError::retryable(self.to_string(), *retry_after_ms),
            Self::Api {
                http_status: 408 | 500..=599,
                retry_after_ms,
                ..
            } => ChannelDeliveryError::retryable(self.to_string(), *retry_after_ms),
            _ => ChannelDeliveryError::permanent(self.to_string()),
        }
    }

    pub(crate) fn api_code(&self) -> Option<i64> {
        match self {
            Self::Api { code, .. } => Some(*code),
            _ => None,
        }
    }

    pub(crate) fn http_status(&self) -> Option<u16> {
        match self {
            Self::Api { http_status, .. } => Some(*http_status),
            Self::Http { status, .. } => *status,
            _ => None,
        }
    }
}

struct CachedToken {
    token: String,
    refresh_at: Instant,
}

impl fmt::Debug for CachedToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CachedToken")
            .field("token", &"<redacted>")
            .field("refresh_at", &self.refresh_at)
            .finish()
    }
}

struct AuthClientInner {
    http: reqwest::Client,
    base_url: String,
    app_id: String,
    app_secret: String,
    refresh_lead_time: Duration,
    token_cache: RwLock<Option<CachedToken>>,
    refresh_lock: Mutex<()>,
    bot_open_id_cache: RwLock<Option<String>>,
    bot_info_lock: Mutex<()>,
}

/// Shared Feishu Open Platform auth client, single-flight token cache, and bot identity cache.
#[derive(Clone)]
pub(crate) struct FeishuAuthClient {
    inner: Arc<AuthClientInner>,
}

impl fmt::Debug for FeishuAuthClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeishuAuthClient")
            .field("base_url", &self.inner.base_url)
            .field("app_id", &self.inner.app_id)
            .field("app_secret", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl FeishuAuthClient {
    pub(crate) fn from_options(options: &FeishuOptions) -> Result<Self, FeishuApiError> {
        let app_id = options.app_id.trim();
        if app_id.is_empty() {
            return Err(FeishuApiError::Config(
                "Feishu appId must not be empty".to_owned(),
            ));
        }
        let base_url = options
            .resolve_base_url()
            .map_err(|error| FeishuApiError::Config(error.to_string()))?;
        let app_secret = options
            .resolve_app_secret()
            .map_err(|error| FeishuApiError::Config(error.to_string()))?;

        // Workspace deliberately uses rustls's `ring` provider to avoid native `aws-lc-sys`/cmake builds.
        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let mut builder = reqwest::Client::builder()
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(HTTP_REQUEST_TIMEOUT)
            .pool_idle_timeout(Duration::from_secs(60));
        if is_loopback_base_url(&base_url) {
            builder = builder.no_proxy();
        }
        let http = builder.build().map_err(|error| FeishuApiError::Http {
            status: None,
            message: format!("failed to build Feishu HTTP client: {error}"),
            retry_after_ms: None,
        })?;

        Ok(Self {
            inner: Arc::new(AuthClientInner {
                http,
                base_url,
                app_id: app_id.to_owned(),
                app_secret,
                refresh_lead_time: TOKEN_REFRESH_LEAD_TIME,
                token_cache: RwLock::new(None),
                refresh_lock: Mutex::new(()),
                bot_open_id_cache: RwLock::new(None),
                bot_info_lock: Mutex::new(()),
            }),
        })
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.inner.http
    }

    pub(crate) fn base_url(&self) -> &str {
        &self.inner.base_url
    }

    pub(crate) fn app_id(&self) -> &str {
        &self.inner.app_id
    }

    pub(crate) fn app_secret(&self) -> &str {
        &self.inner.app_secret
    }

    pub(crate) fn api_url(&self, path: &str) -> String {
        if path.starts_with('/') {
            format!("{}{path}", self.inner.base_url)
        } else {
            format!("{}/{path}", self.inner.base_url)
        }
    }

    /// Redacts `app_secret`, any explicit bearer token, and any cached token from diagnostic text.
    pub(crate) fn redact_text(&self, raw: &str, token: Option<&str>) -> String {
        let mut sanitized = redact_secrets_in_text(
            raw,
            &[self.inner.app_secret.as_str(), token.unwrap_or_default()],
        );
        if let Ok(guard) = self.inner.token_cache.try_read()
            && let Some(cached) = guard.as_ref()
            && !cached.token.is_empty()
        {
            sanitized = sanitized.replace(&cached.token, "<redacted>");
        }
        sanitized
    }

    pub(crate) fn map_reqwest_error(
        &self,
        error: reqwest::Error,
        token: Option<&str>,
    ) -> FeishuApiError {
        FeishuApiError::Http {
            status: error.status().map(|s| s.as_u16()),
            message: self.redact_text(&error.to_string(), token),
            retry_after_ms: None,
        }
    }

    pub(crate) fn parse_feishu_json_response(
        &self,
        status: StatusCode,
        retry_after_ms: Option<u64>,
        body: &[u8],
        token: Option<&str>,
    ) -> Result<Value, FeishuApiError> {
        let parsed: Value = match serde_json::from_slice(body) {
            Ok(value) => value,
            Err(error) => {
                if !status.is_success() {
                    let scan = &body[..body.len().min(MAX_ERROR_BODY_SCAN_BYTES)];
                    let redacted = self.redact_text(&String::from_utf8_lossy(scan), token);
                    let preview: String = redacted.chars().take(MAX_ERROR_PREVIEW_CHARS).collect();
                    return Err(FeishuApiError::Http {
                        status: Some(status.as_u16()),
                        message: preview,
                        retry_after_ms,
                    });
                }
                return Err(FeishuApiError::Decode(self.redact_text(
                    &format!("invalid Feishu JSON response: {error}"),
                    token,
                )));
            }
        };

        let code = parsed.get("code").and_then(Value::as_i64);
        let msg = parsed
            .get("msg")
            .and_then(Value::as_str)
            .unwrap_or_default();

        if !status.is_success() {
            let api_code = code.unwrap_or(i64::from(status.as_u16()));
            let message = if msg.is_empty() {
                status.canonical_reason().unwrap_or("HTTP error")
            } else {
                msg
            };
            return Err(FeishuApiError::Api {
                code: api_code,
                msg: self.redact_text(message, token),
                http_status: status.as_u16(),
                retry_after_ms,
            });
        }

        if let Some(code) = code
            && code != 0
        {
            return Err(FeishuApiError::Api {
                code,
                msg: self.redact_text(msg, token),
                http_status: status.as_u16(),
                retry_after_ms,
            });
        }

        Ok(parsed)
    }
}

pub(crate) fn redact_secrets_in_text(raw: &str, secrets: &[&str]) -> String {
    let mut sanitized = raw.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            sanitized = sanitized.replace(secret, "<redacted>");
        }
    }
    sanitized
}

pub(crate) fn parse_retry_after_ms(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    raw.parse::<u64>()
        .ok()
        .map(|secs| secs.saturating_mul(1_000))
}

fn extract_bot_open_id(payload: &Value) -> Option<String> {
    payload
        .get("bot")
        .and_then(|bot| bot.get("open_id"))
        .or_else(|| {
            payload
                .get("data")
                .and_then(|data| data.get("bot"))
                .and_then(|bot| bot.get("open_id"))
        })
        .or_else(|| payload.get("data").and_then(|data| data.get("open_id")))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn is_loopback_base_url(base_url: &str) -> bool {
    let Ok(parsed) = Url::parse(base_url) else {
        return false;
    };
    let Some(host) = parsed.host_str() else {
        return false;
    };
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    let trimmed = host.trim_start_matches('[').trim_end_matches(']');
    trimmed.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

#[cfg(test)]
#[path = "../../tests/unit/auth_tests.rs"]
mod tests;
