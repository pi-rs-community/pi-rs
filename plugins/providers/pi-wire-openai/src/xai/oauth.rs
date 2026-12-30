use std::time::Duration;

use pi_core::time::unix_timestamp_ms_u64 as now_ms;
use pi_core::{AbortHandle, AbortSignal};
use pi_provider_core::{HttpTransport, ReqwestTransport, oauth_post_form};
use reqwest::Url;
use serde::Deserialize;

const CLIENT_ID: &str = "b1a00492-073a-47ea-816f-4c329264a828";
const SCOPE: &str = "openid profile email offline_access grok-cli:access api:access";
const DEVICE_CODE_URL: &str = "https://auth.x.ai/oauth2/device/code";
const TOKEN_URL: &str = "https://auth.x.ai/oauth2/token";
const DEFAULT_TOKEN_LIFETIME_SECONDS: u64 = 3_600;
const REFRESH_SKEW_MS: u64 = 5 * 60 * 1_000;
const MAX_RESPONSE_BYTES: usize = 256 * 1_024;

#[derive(Clone)]
pub struct DeviceAuthorization {
    pub device_code: String,
    pub user_code: String,
    pub verification_uri: String,
    pub verification_uri_complete: Option<String>,
    pub interval_seconds: u64,
    pub expires_in_seconds: u64,
}

impl std::fmt::Debug for DeviceAuthorization {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DeviceAuthorization")
            .field("device_code", &"[REDACTED]")
            .field("user_code", &self.user_code)
            .field("verification_uri", &self.verification_uri)
            .field(
                "verification_uri_complete",
                &self
                    .verification_uri_complete
                    .as_ref()
                    .map(|_| "[REDACTED]"),
            )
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
struct DeviceCodeResponse {
    device_code: String,
    user_code: String,
    verification_uri: String,
    verification_uri_complete: Option<String>,
    interval: Option<u64>,
    expires_in: u64,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: Option<u64>,
}

#[derive(Debug, Deserialize, Default)]
struct OAuthErrorResponse {
    error: Option<String>,
    error_description: Option<String>,
    interval: Option<u64>,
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
    let (status, bytes) = oauth_post_form(
        transport,
        DEVICE_CODE_URL,
        &[],
        &[
            ("client_id", CLIENT_ID),
            ("scope", SCOPE),
            ("referrer", "pi"),
        ],
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("xAI device authorization request failed: {error}"))?;
    if !(200..300).contains(&status) {
        return Err(oauth_failure("device authorization", status, &bytes));
    }
    let response: DeviceCodeResponse = serde_json::from_slice(&bytes)
        .map_err(|error| format!("xAI device authorization returned invalid JSON: {error}"))?;
    validate_nonempty("device_code", &response.device_code)?;
    validate_nonempty("user_code", &response.user_code)?;
    let verification_uri = validate_verification_uri(&response.verification_uri)?;
    let verification_uri_complete = response
        .verification_uri_complete
        .as_deref()
        .map(validate_verification_uri)
        .transpose()?;
    if response.expires_in == 0 {
        return Err("invalid xAI OAuth response field: expires_in".to_string());
    }
    Ok(DeviceAuthorization {
        device_code: response.device_code,
        user_code: response.user_code,
        verification_uri,
        verification_uri_complete,
        interval_seconds: response.interval.filter(|value| *value > 0).unwrap_or(5),
        expires_in_seconds: response.expires_in,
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
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_secs(authorization.expires_in_seconds);
    let mut interval = Duration::from_secs(authorization.interval_seconds.max(1));
    loop {
        tokio::select! {
            _ = signal.wait() => return Err("xAI device authorization aborted".to_string()),
            () = tokio::time::sleep(interval) => {}
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("xAI device code expired".to_string());
        }
        let (status, bytes) = oauth_post_form(
            transport,
            TOKEN_URL,
            &[],
            &[
                ("grant_type", "urn:ietf:params:oauth:grant-type:device_code"),
                ("client_id", CLIENT_ID),
                ("device_code", authorization.device_code.as_str()),
            ],
            MAX_RESPONSE_BYTES,
            signal.clone(),
        )
        .await
        .map_err(|error| format!("xAI device token polling failed: {error}"))?;
        if (200..300).contains(&status) {
            return parse_token_response(&bytes, None);
        }
        let error: OAuthErrorResponse = serde_json::from_slice(&bytes).unwrap_or_default();
        match error.error.as_deref() {
            Some("authorization_pending") => {}
            Some("slow_down") => {
                interval =
                    Duration::from_secs(error.interval.unwrap_or(interval.as_secs() + 5).max(1));
            }
            Some("access_denied" | "authorization_denied") => {
                return Err("xAI device authorization was denied".to_string());
            }
            Some("expired_token") => return Err("xAI device code expired".to_string()),
            _ => return Err(oauth_failure("device token polling", status, &bytes)),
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
    validate_nonempty("refresh_token", refresh_token)?;
    let (status, bytes) = oauth_post_form(
        transport,
        TOKEN_URL,
        &[],
        &[
            ("grant_type", "refresh_token"),
            ("client_id", CLIENT_ID),
            ("refresh_token", refresh_token),
        ],
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("xAI token refresh request failed: {error}"))?;
    if !(200..300).contains(&status) {
        return Err(oauth_failure("token refresh", status, &bytes));
    }
    parse_token_response(&bytes, Some(refresh_token))
}

fn parse_token_response(
    bytes: &[u8],
    previous_refresh_token: Option<&str>,
) -> Result<OAuthCredential, String> {
    let response: TokenResponse = serde_json::from_slice(bytes)
        .map_err(|error| format!("xAI token response returned invalid JSON: {error}"))?;
    validate_nonempty("access_token", &response.access_token)?;
    let refresh = response
        .refresh_token
        .or_else(|| previous_refresh_token.map(str::to_string))
        .ok_or_else(|| "invalid xAI OAuth response field: refresh_token".to_string())?;
    validate_nonempty("refresh_token", &refresh)?;
    let lifetime = response
        .expires_in
        .unwrap_or(DEFAULT_TOKEN_LIFETIME_SECONDS)
        .max(1);
    Ok(OAuthCredential {
        access: response.access_token,
        refresh,
        expires: now_ms()
            .saturating_add(lifetime.saturating_mul(1_000))
            .saturating_sub(REFRESH_SKEW_MS),
    })
}

fn validate_verification_uri(raw: &str) -> Result<String, String> {
    let url = Url::parse(raw)
        .map_err(|_| "untrusted verification URI in xAI OAuth response".to_string())?;
    if url.scheme() != "https" || url.host_str() != Some("auth.x.ai") {
        return Err("untrusted verification URI in xAI OAuth response".to_string());
    }
    Ok(url.to_string())
}

fn validate_nonempty(field: &str, value: &str) -> Result<(), String> {
    if value.trim().is_empty() {
        Err(format!("invalid xAI OAuth response field: {field}"))
    } else {
        Ok(())
    }
}

fn oauth_failure(action: &str, status: u16, bytes: &[u8]) -> String {
    let body: OAuthErrorResponse = serde_json::from_slice(bytes).unwrap_or_default();
    let detail = [body.error, body.error_description]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(": ");
    if detail.is_empty() {
        format!("xAI OAuth {action} failed (HTTP {status})")
    } else {
        format!("xAI OAuth {action} failed (HTTP {status}): {detail}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_xai_verification_urls() {
        assert!(validate_verification_uri("file:///tmp/token").is_err());
        assert!(validate_verification_uri("https://example.com/login").is_err());
        assert!(validate_verification_uri("https://auth.x.ai/device").is_ok());
    }

    #[test]
    fn token_response_preserves_rotated_or_previous_refresh_token() {
        let credential = parse_token_response(
            br#"{"access_token":"access","expires_in":3600}"#,
            Some("old-refresh"),
        )
        .unwrap();
        assert_eq!(credential.refresh, "old-refresh");
        assert!(credential.expires > now_ms());
    }
}
