use std::time::Duration;

use pi_core::time::unix_timestamp_ms_u64 as now_ms;
use pi_core::{AbortHandle, AbortSignal};
use pi_provider_core::{HttpTransport, ReqwestTransport, oauth_post_form, oauth_post_json};
use serde::Deserialize;

const CLIENT_ID: &str = "app_EMoamEEZ73f0CkXaXp7hrann";
const USER_CODE_URL: &str = "https://auth.openai.com/api/accounts/deviceauth/usercode";
const DEVICE_TOKEN_URL: &str = "https://auth.openai.com/api/accounts/deviceauth/token";
const VERIFICATION_URI: &str = "https://auth.openai.com/codex/device";
const TOKEN_URL: &str = "https://auth.openai.com/oauth/token";
const DEVICE_REDIRECT_URI: &str = "https://auth.openai.com/deviceauth/callback";
const TIMEOUT_SECONDS: u64 = 15 * 60;
const MAX_RESPONSE_BYTES: usize = 256 * 1_024;

#[derive(Clone)]
pub struct DeviceAuthorization {
    pub device_auth_id: String,
    pub user_code: String,
    pub verification_uri: String,
    pub interval_seconds: u64,
    pub expires_in_seconds: u64,
}

impl std::fmt::Debug for DeviceAuthorization {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeviceAuthorization")
            .field("device_auth_id", &"[REDACTED]")
            .field("user_code", &self.user_code)
            .field("verification_uri", &self.verification_uri)
            .field("interval_seconds", &self.interval_seconds)
            .field("expires_in_seconds", &self.expires_in_seconds)
            .finish()
    }
}

#[derive(Clone)]
pub struct OAuthCredential {
    pub access: String,
    pub refresh: String,
    pub expires: u64,
}

impl std::fmt::Debug for OAuthCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OAuthCredential")
            .field("access", &"[REDACTED]")
            .field("refresh", &"[REDACTED]")
            .field("expires", &self.expires)
            .finish()
    }
}

#[derive(Deserialize)]
struct DeviceResponse {
    device_auth_id: String,
    user_code: String,
    #[serde(deserialize_with = "deserialize_interval")]
    interval: u64,
}

#[derive(Deserialize)]
struct DeviceTokenResponse {
    authorization_code: String,
    code_verifier: String,
}

#[derive(Deserialize)]
pub(crate) struct TokenResponse {
    pub(crate) access_token: String,
    pub(crate) refresh_token: String,
    pub(crate) expires_in: u64,
    #[allow(dead_code)]
    pub(crate) id_token: Option<String>,
}

#[derive(Debug, Deserialize, Default)]
struct ErrorResponse {
    error: Option<ErrorCode>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ErrorCode {
    Text(String),
    Object { code: Option<String> },
}

impl ErrorCode {
    fn code(&self) -> Option<&str> {
        match self {
            Self::Text(value) => Some(value),
            Self::Object { code } => code.as_deref(),
        }
    }
}

pub async fn start_device_authorization() -> Result<DeviceAuthorization, String> {
    let transport = ReqwestTransport::new();
    let (_, signal) = AbortHandle::new();
    start_device_authorization_with_transport(&transport, signal).await
}

pub async fn start_device_authorization_with_transport(
    transport: &dyn HttpTransport,
    signal: AbortSignal,
) -> Result<DeviceAuthorization, String> {
    let payload = serde_json::json!({"client_id": CLIENT_ID});
    let (status, bytes) = oauth_post_json(
        transport,
        USER_CODE_URL,
        &[],
        &payload,
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("OpenAI Codex device authorization failed: {error}"))?;
    if !(200..300).contains(&status) {
        return Err(failure("device authorization", status));
    }
    let value: DeviceResponse = serde_json::from_slice(&bytes)
        .map_err(|error| format!("invalid OpenAI Codex device response: {error}"))?;
    if value.device_auth_id.trim().is_empty() || value.user_code.trim().is_empty() {
        return Err("invalid OpenAI Codex device response fields".to_string());
    }
    Ok(DeviceAuthorization {
        device_auth_id: value.device_auth_id,
        user_code: value.user_code,
        verification_uri: VERIFICATION_URI.to_string(),
        interval_seconds: value.interval.max(1),
        expires_in_seconds: TIMEOUT_SECONDS,
    })
}

pub async fn poll_device_authorization(
    authorization: &DeviceAuthorization,
) -> Result<OAuthCredential, String> {
    let transport = ReqwestTransport::new();
    let (_, signal) = AbortHandle::new();
    poll_device_authorization_with_transport(authorization, &transport, signal).await
}

pub async fn poll_device_authorization_with_transport(
    authorization: &DeviceAuthorization,
    transport: &dyn HttpTransport,
    signal: AbortSignal,
) -> Result<OAuthCredential, String> {
    let deadline =
        tokio::time::Instant::now() + Duration::from_secs(authorization.expires_in_seconds);
    let mut interval = Duration::from_secs(authorization.interval_seconds.max(1));
    loop {
        tokio::select! {
            _ = signal.wait() => return Err("OpenAI Codex device authorization aborted".to_string()),
            () = tokio::time::sleep(interval) => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("OpenAI Codex device code expired".to_string());
        }
        let payload = serde_json::json!({
            "device_auth_id": authorization.device_auth_id,
            "user_code": authorization.user_code
        });
        let (status, bytes) = oauth_post_json(
            transport,
            DEVICE_TOKEN_URL,
            &[],
            &payload,
            MAX_RESPONSE_BYTES,
            signal.clone(),
        )
        .await
        .map_err(|error| format!("OpenAI Codex device polling failed: {error}"))?;
        if (200..300).contains(&status) {
            let code: DeviceTokenResponse = serde_json::from_slice(&bytes)
                .map_err(|error| format!("invalid OpenAI Codex device token response: {error}"))?;
            return exchange_code(
                &code.authorization_code,
                &code.code_verifier,
                transport,
                signal,
            )
            .await;
        }
        let error: ErrorResponse = serde_json::from_slice(&bytes).unwrap_or_default();
        match error.error.as_ref().and_then(ErrorCode::code) {
            Some("deviceauth_authorization_pending") | None if matches!(status, 403 | 404) => {}
            Some("slow_down") => interval += Duration::from_secs(5),
            Some(code) => return Err(format!("OpenAI Codex device authorization failed: {code}")),
            None => return Err(failure("device polling", status)),
        }
    }
}

pub async fn refresh(refresh_token: &str) -> Result<OAuthCredential, String> {
    let transport = ReqwestTransport::new();
    let (_, signal) = AbortHandle::new();
    refresh_with_transport(refresh_token, &transport, signal).await
}

pub async fn refresh_with_transport(
    refresh_token: &str,
    transport: &dyn HttpTransport,
    signal: AbortSignal,
) -> Result<OAuthCredential, String> {
    Ok(
        refresh_tokens_with_transport(refresh_token, transport, signal)
            .await?
            .into(),
    )
}

pub(crate) async fn refresh_tokens(refresh_token: &str) -> Result<TokenResponse, String> {
    let transport = ReqwestTransport::new();
    let (_, signal) = AbortHandle::new();
    refresh_tokens_with_transport(refresh_token, &transport, signal).await
}

pub(crate) async fn refresh_tokens_with_transport(
    refresh_token: &str,
    transport: &dyn HttpTransport,
    signal: AbortSignal,
) -> Result<TokenResponse, String> {
    let (status, bytes) = oauth_post_form(
        transport,
        TOKEN_URL,
        &[],
        &[
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token),
            ("client_id", CLIENT_ID),
        ],
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("OpenAI Codex token refresh failed: {error}"))?;
    parse_tokens_bytes(status, &bytes, "refresh")
}

async fn exchange_code(
    code: &str,
    verifier: &str,
    transport: &dyn HttpTransport,
    signal: AbortSignal,
) -> Result<OAuthCredential, String> {
    let (status, bytes) = oauth_post_form(
        transport,
        TOKEN_URL,
        &[],
        &[
            ("grant_type", "authorization_code"),
            ("client_id", CLIENT_ID),
            ("code", code),
            ("code_verifier", verifier),
            ("redirect_uri", DEVICE_REDIRECT_URI),
        ],
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("OpenAI Codex token exchange failed: {error}"))?;
    Ok(parse_tokens_bytes(status, &bytes, "exchange")?.into())
}

fn parse_tokens_bytes(status: u16, bytes: &[u8], operation: &str) -> Result<TokenResponse, String> {
    if !(200..300).contains(&status) {
        return Err(failure(&format!("token {operation}"), status));
    }
    let value: TokenResponse = serde_json::from_slice(bytes)
        .map_err(|error| format!("invalid OpenAI Codex token response: {error}"))?;
    if value.access_token.trim().is_empty()
        || value.refresh_token.trim().is_empty()
        || value.expires_in == 0
    {
        return Err("invalid OpenAI Codex token response fields".to_string());
    }
    Ok(value)
}

impl From<TokenResponse> for OAuthCredential {
    fn from(value: TokenResponse) -> Self {
        Self {
            access: value.access_token,
            refresh: value.refresh_token,
            expires: now_ms().saturating_add(value.expires_in.saturating_mul(1_000)),
        }
    }
}

fn failure(action: &str, status: u16) -> String {
    format!("OpenAI Codex OAuth {action} failed (HTTP {status})")
}

fn deserialize_interval<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value {
        Number(u64),
        Text(String),
    }
    match Value::deserialize(deserializer)? {
        Value::Number(value) => Ok(value),
        Value::Text(value) => value.parse().map_err(serde::de::Error::custom),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_string_device_poll_interval() {
        let value: DeviceResponse =
            serde_json::from_str(r#"{"device_auth_id":"id","user_code":"code","interval":"5"}"#)
                .unwrap();
        assert_eq!(value.interval, 5);
    }
}
