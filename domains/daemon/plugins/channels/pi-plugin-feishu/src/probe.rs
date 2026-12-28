use std::time::Instant;

use pi_contract::AbortSignal;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::auth::{FeishuApiError, FeishuAuthClient, redact_secrets_in_text};
use crate::config::FeishuOptions;
use crate::ws::fetch_ws_endpoint;

/// Outcome of a single connectivity check step executed by [`probe_connectivity`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeishuProbeStep {
    pub name: String,
    pub ok: bool,
    pub latency_ms: u64,
    pub detail: String,
}

/// Redacted online connectivity diagnostic report produced by [`probe_connectivity`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FeishuProbeReport {
    pub ok: bool,
    pub base_url: String,
    pub bot_open_id: Option<String>,
    pub steps: Vec<FeishuProbeStep>,
}

fn sanitize_probe_base_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Ok(mut parsed) = Url::parse(trimmed) {
        if !parsed.username().is_empty() || parsed.password().is_some() {
            let _ = parsed.set_username("");
            let _ = parsed.set_password(None);
        }
        return parsed.as_str().trim_end_matches('/').to_owned();
    }
    redact_url_userinfo_in_text(trimmed)
}

fn redact_url_userinfo_in_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut cursor = 0;
    while let Some(rel_idx) = raw[cursor..].find("://") {
        let authority_start = cursor + rel_idx + 3;
        let rest = &raw[authority_start..];
        let authority_end_rel = rest
            .find(|ch: char| ch.is_ascii_whitespace() || matches!(ch, '/' | '?' | '#' | '`'))
            .unwrap_or(rest.len());
        let authority = &rest[..authority_end_rel];
        if let Some(at_idx) = authority.rfind('@') {
            out.push_str(&raw[cursor..authority_start]);
            out.push_str("<redacted>@");
            cursor = authority_start + at_idx + 1;
        } else {
            out.push_str(&raw[cursor..authority_start]);
            cursor = authority_start;
        }
    }
    out.push_str(&raw[cursor..]);
    out
}

/// Probes Feishu Open Platform connectivity (`tenant_access_token`, `bot/v3/info`, and
/// `/callback/ws/endpoint`) with all secrets and bearer tokens redacted from outputs.
pub async fn probe_connectivity(options: &FeishuOptions, cancel: AbortSignal) -> FeishuProbeReport {
    let raw_domain = options.domain.trim();
    let base_url = options
        .resolve_base_url()
        .unwrap_or_else(|_| sanitize_probe_base_url(raw_domain));

    let auth = match FeishuAuthClient::from_options(options) {
        Ok(client) => client,
        Err(err) => {
            let inline_secret = options.app_secret.as_deref().unwrap_or_default();
            let resolved_secret = options.resolve_app_secret().unwrap_or_default();
            let mut detail = redact_secrets_in_text(
                &err.to_string(),
                &[inline_secret, resolved_secret.as_str()],
            );
            if !raw_domain.is_empty() && raw_domain != base_url {
                detail = detail.replace(raw_domain, &base_url);
            }
            detail = redact_url_userinfo_in_text(&detail);
            return FeishuProbeReport {
                ok: false,
                base_url,
                bot_open_id: None,
                steps: vec![FeishuProbeStep {
                    name: "tenant_access_token".to_owned(),
                    ok: false,
                    latency_ms: 0,
                    detail,
                }],
            };
        }
    };

    let mut steps = Vec::with_capacity(3);

    // Step 1: Acquire tenant_access_token.
    let token_started = Instant::now();
    let obtained_token = match auth.tenant_access_token_with_cancel(Some(&cancel)).await {
        Ok(token) => {
            let latency_ms = elapsed_ms(&token_started);
            steps.push(FeishuProbeStep {
                name: "tenant_access_token".to_owned(),
                ok: true,
                latency_ms,
                detail: "acquired tenant_access_token".to_owned(),
            });
            token
        }
        Err(err) => {
            let latency_ms = elapsed_ms(&token_started);
            steps.push(FeishuProbeStep {
                name: "tenant_access_token".to_owned(),
                ok: false,
                latency_ms,
                detail: format_probe_api_error(&auth, None, "tenant_access_token", &err),
            });
            return FeishuProbeReport {
                ok: false,
                base_url,
                bot_open_id: None,
                steps,
            };
        }
    };

    // Step 2: Query GET /open-apis/bot/v3/info to extract bot_open_id and check bot permissions.
    let bot_started = Instant::now();
    let mut bot_open_id = None;
    if cancel.is_aborted() {
        steps.push(FeishuProbeStep {
            name: "bot_info".to_owned(),
            ok: false,
            latency_ms: 0,
            detail: "probe cancelled".to_owned(),
        });
    } else {
        match auth.bot_open_id_with_cancel(Some(&cancel)).await {
            Ok(Some(open_id)) => {
                let latency_ms = elapsed_ms(&bot_started);
                bot_open_id = Some(open_id.clone());
                steps.push(FeishuProbeStep {
                    name: "bot_info".to_owned(),
                    ok: true,
                    latency_ms,
                    detail: auth
                        .redact_text(&format!("bot_open_id={open_id}"), Some(&obtained_token)),
                });
            }
            Ok(None) => {
                let latency_ms = elapsed_ms(&bot_started);
                steps.push(FeishuProbeStep {
                    name: "bot_info".to_owned(),
                    ok: false,
                    latency_ms,
                    detail: "bot/v3/info response missing bot.open_id; verify Bot capability is enabled on the Feishu app".to_owned(),
                });
            }
            Err(err) => {
                let latency_ms = elapsed_ms(&bot_started);
                steps.push(FeishuProbeStep {
                    name: "bot_info".to_owned(),
                    ok: false,
                    latency_ms,
                    detail: format_probe_api_error(&auth, Some(&obtained_token), "bot_info", &err),
                });
            }
        }
    }

    // Step 3: Probe POST /callback/ws/endpoint for long-connection handshake readiness.
    let ws_started = Instant::now();
    if cancel.is_aborted() {
        steps.push(FeishuProbeStep {
            name: "ws_endpoint".to_owned(),
            ok: false,
            latency_ms: 0,
            detail: "probe cancelled".to_owned(),
        });
    } else {
        match fetch_ws_endpoint(&auth, &cancel).await {
            Ok(endpoint) => {
                let latency_ms = elapsed_ms(&ws_started);
                steps.push(FeishuProbeStep {
                    name: "ws_endpoint".to_owned(),
                    ok: true,
                    latency_ms,
                    detail: auth.redact_text(
                        &format!("ws endpoint ready (service_id={})", endpoint.service_id),
                        Some(&obtained_token),
                    ),
                });
            }
            Err(err) => {
                let latency_ms = elapsed_ms(&ws_started);
                steps.push(FeishuProbeStep {
                    name: "ws_endpoint".to_owned(),
                    ok: false,
                    latency_ms,
                    detail: format_probe_api_error(
                        &auth,
                        Some(&obtained_token),
                        "ws_endpoint",
                        &err,
                    ),
                });
            }
        }
    }

    let ok = !steps.is_empty() && steps.iter().all(|step| step.ok);
    FeishuProbeReport {
        ok,
        base_url,
        bot_open_id,
        steps,
    }
}

fn elapsed_ms(started: &Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

fn format_probe_api_error(
    auth: &FeishuAuthClient,
    token: Option<&str>,
    step: &str,
    err: &FeishuApiError,
) -> String {
    if matches!(err, FeishuApiError::Aborted) {
        return "probe cancelled".to_owned();
    }
    let base = auth.redact_text(&err.to_string(), token);
    let is_scope_error = err.http_status() == Some(403)
        || err
            .api_code()
            .is_some_and(|code| matches!(code, 99_991_671 | 99_991_672 | 99_991_679))
        || base.to_ascii_lowercase().contains("scope")
        || base.to_ascii_lowercase().contains("permission");

    let hint = if is_scope_error {
        " — verify missing Feishu app scope/permission and Bot capability in Open Platform"
    } else if step == "tenant_access_token"
        && matches!(
            err,
            FeishuApiError::Api { .. }
                | FeishuApiError::Http {
                    status: Some(400 | 401),
                    ..
                }
        )
    {
        " — verify Feishu appId and appSecret/appSecretEnv"
    } else if matches!(err, FeishuApiError::Http { status: None, .. }) {
        " — check network connectivity and Feishu domain/base URL"
    } else {
        ""
    };

    auth.redact_text(&format!("{base}{hint}"), token)
}
