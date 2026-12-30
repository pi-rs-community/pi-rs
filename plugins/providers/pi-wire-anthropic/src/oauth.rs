use base64::Engine;
use pi_core::AbortHandle;
use pi_core::time::unix_timestamp_ms_u64 as now_ms;
use pi_provider_core::{HttpTransport, ReqwestTransport, oauth_post_json};
use rand::Rng;
use reqwest::Url;
use serde::Deserialize;
use sha2::{Digest, Sha256};

const CLIENT_ID: &str = "9d1c250a-e61b-44d9-88ed-5944d1962f5e";
const AUTHORIZE_URL: &str = "https://claude.ai/oauth/authorize";
const TOKEN_URL: &str = "https://platform.claude.com/v1/oauth/token";
const REDIRECT_URI: &str = "http://localhost:53692/callback";
const SCOPES: &str = "org:create_api_key user:profile user:inference user:sessions:claude_code user:mcp_servers user:file_upload";
const REFRESH_SKEW_MS: u64 = 5 * 60 * 1_000;
const MAX_RESPONSE_BYTES: usize = 256 * 1_024;

#[derive(Clone)]
pub struct OAuthStart {
    pub url: String,
    pub verifier: String,
}

impl std::fmt::Debug for OAuthStart {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OAuthStart")
            .field("url", &self.url)
            .field("verifier", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone)]
pub struct OAuthCredential {
    pub access: String,
    pub refresh: String,
    pub expires: u64,
}

pub type AnthropicOAuthToken = OAuthCredential;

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
struct TokenResponse {
    access_token: String,
    refresh_token: Option<String>,
    expires_in: u64,
}

pub fn start_oauth() -> Result<OAuthStart, String> {
    let mut random = [0_u8; 32];
    rand::rng().fill_bytes(&mut random);
    let verifier = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(random);
    let challenge = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(Sha256::digest(verifier.as_bytes()));
    let mut url = Url::parse(AUTHORIZE_URL).map_err(|error| error.to_string())?;
    url.query_pairs_mut()
        .append_pair("code", "true")
        .append_pair("client_id", CLIENT_ID)
        .append_pair("response_type", "code")
        .append_pair("redirect_uri", REDIRECT_URI)
        .append_pair("scope", SCOPES)
        .append_pair("code_challenge", &challenge)
        .append_pair("code_challenge_method", "S256")
        .append_pair("state", &verifier);
    Ok(OAuthStart {
        url: url.to_string(),
        verifier,
    })
}

pub async fn complete_oauth(input: &str, verifier: &str) -> Result<OAuthCredential, String> {
    let transport = ReqwestTransport::new();
    let (_, signal) = AbortHandle::new();
    complete_oauth_with_transport(input, verifier, &transport, signal).await
}

pub async fn complete_oauth_with_transport(
    input: &str,
    verifier: &str,
    transport: &dyn HttpTransport,
    signal: pi_core::AbortSignal,
) -> Result<OAuthCredential, String> {
    let (code, state) = parse_authorization_input(input)?;
    if state.as_deref().is_some_and(|state| state != verifier) {
        return Err("Anthropic OAuth state mismatch".to_string());
    }
    let payload = serde_json::json!({
        "grant_type": "authorization_code",
        "client_id": CLIENT_ID,
        "code": code,
        "state": state.unwrap_or_else(|| verifier.to_string()),
        "redirect_uri": REDIRECT_URI,
        "code_verifier": verifier
    });
    let (status, bytes) = oauth_post_json(
        transport,
        TOKEN_URL,
        &[],
        &payload,
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("Anthropic token exchange failed: {error}"))?;
    parse_response_bytes(status, &bytes, None, "exchange")
}

pub async fn refresh(refresh_token: &str) -> Result<OAuthCredential, String> {
    let transport = ReqwestTransport::new();
    let (_, signal) = AbortHandle::new();
    refresh_with_transport(refresh_token, &transport, signal).await
}

pub async fn refresh_with_transport(
    refresh_token: &str,
    transport: &dyn HttpTransport,
    signal: pi_core::AbortSignal,
) -> Result<OAuthCredential, String> {
    if refresh_token.trim().is_empty() {
        return Err("Anthropic OAuth refresh token is empty".to_string());
    }
    let payload = serde_json::json!({
        "grant_type": "refresh_token",
        "client_id": CLIENT_ID,
        "refresh_token": refresh_token
    });
    let (status, bytes) = oauth_post_json(
        transport,
        TOKEN_URL,
        &[],
        &payload,
        MAX_RESPONSE_BYTES,
        signal,
    )
    .await
    .map_err(|error| format!("Anthropic token refresh failed: {error}"))?;
    parse_response_bytes(status, &bytes, Some(refresh_token), "refresh")
}

fn parse_response_bytes(
    status: u16,
    bytes: &[u8],
    previous_refresh: Option<&str>,
    operation: &str,
) -> Result<OAuthCredential, String> {
    if !(200..300).contains(&status) {
        return Err(format!(
            "Anthropic token {operation} failed (HTTP {status})"
        ));
    }
    let token: TokenResponse = serde_json::from_slice(bytes)
        .map_err(|error| format!("invalid Anthropic token response: {error}"))?;
    if token.access_token.trim().is_empty() || token.expires_in == 0 {
        return Err("invalid Anthropic token response fields".to_string());
    }
    let refresh = token
        .refresh_token
        .or_else(|| previous_refresh.map(str::to_string))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "Anthropic token response is missing refresh_token".to_string())?;
    Ok(OAuthCredential {
        access: token.access_token,
        refresh,
        expires: now_ms()
            .saturating_add(token.expires_in.saturating_mul(1_000))
            .saturating_sub(REFRESH_SKEW_MS),
    })
}

fn parse_authorization_input(input: &str) -> Result<(String, Option<String>), String> {
    let input = input.trim();
    if input.is_empty() {
        return Err("missing Anthropic authorization code".to_string());
    }
    if let Ok(url) = Url::parse(input) {
        let code = url
            .query_pairs()
            .find_map(|(key, value)| (key == "code").then(|| value.into_owned()))
            .ok_or_else(|| "callback URL is missing code".to_string())?;
        let state = url
            .query_pairs()
            .find_map(|(key, value)| (key == "state").then(|| value.into_owned()));
        return Ok((code, state));
    }
    if let Some((code, state)) = input.split_once('#') {
        return Ok((code.to_string(), Some(state.to_string())));
    }
    Ok((input.to_string(), None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_uses_pkce_and_expected_identity() {
        let start = start_oauth().unwrap();
        let url = Url::parse(&start.url).unwrap();
        assert_eq!(url.host_str(), Some("claude.ai"));
        assert!(
            url.query_pairs()
                .any(|(key, value)| key == "state" && value == start.verifier)
        );
        assert!(
            url.query_pairs()
                .any(|(key, value)| key == "code_challenge" && !value.is_empty())
        );
    }

    #[test]
    fn callback_state_is_parsed() {
        assert_eq!(
            parse_authorization_input("http://localhost:53692/callback?code=abc&state=state")
                .unwrap(),
            ("abc".to_string(), Some("state".to_string()))
        );
    }

    #[test]
    fn debug_format_redacts_secrets() {
        let cred = OAuthCredential {
            access: "sk-ant-oat-secret-access".to_string(),
            refresh: "sk-ant-ort-secret-refresh".to_string(),
            expires: 99_999,
        };
        let dbg = format!("{cred:?}");
        assert!(dbg.contains("[REDACTED]"), "got: {dbg}");
        assert!(!dbg.contains("sk-ant-oat-secret-access"), "got: {dbg}");
        assert!(!dbg.contains("sk-ant-ort-secret-refresh"), "got: {dbg}");

        let start = OAuthStart {
            url: "https://claude.ai/oauth/authorize".to_string(),
            verifier: "pkce-verifier-secret".to_string(),
        };
        let start_dbg = format!("{start:?}");
        assert!(start_dbg.contains("[REDACTED]"), "got: {start_dbg}");
        assert!(
            !start_dbg.contains("pkce-verifier-secret"),
            "got: {start_dbg}"
        );
    }
}
