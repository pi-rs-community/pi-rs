use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use pi_contract::AbortSignal;
use reqwest::Method;
use serde_json::{Value, json};
use url::Url;

use super::{
    CachedToken, DEFAULT_TOKEN_EXPIRE_SECS, FeishuApiError, FeishuAuthClient,
    MAX_TOKEN_EXPIRE_SECS, extract_bot_open_id, parse_retry_after_ms,
};

impl FeishuAuthClient {
    /// Returns a cached `tenant_access_token`, single-flight refreshing 5 minutes before expiry.
    pub(crate) async fn tenant_access_token(&self) -> Result<String, FeishuApiError> {
        {
            let guard = self.inner.token_cache.read().await;
            if let Some(cached) = guard.as_ref()
                && Instant::now() < cached.refresh_at
            {
                return Ok(cached.token.clone());
            }
        }

        let _refresh_guard = self.inner.refresh_lock.lock().await;
        {
            let guard = self.inner.token_cache.read().await;
            if let Some(cached) = guard.as_ref()
                && Instant::now() < cached.refresh_at
            {
                return Ok(cached.token.clone());
            }
        }

        let fresh = self.fetch_tenant_access_token().await?;
        let token = fresh.token.clone();
        *self.inner.token_cache.write().await = Some(fresh);
        Ok(token)
    }

    /// Returns a cached `tenant_access_token`, respecting an optional [`AbortSignal`].
    pub(crate) async fn tenant_access_token_with_cancel(
        &self,
        cancel: Option<&AbortSignal>,
    ) -> Result<String, FeishuApiError> {
        if cancel.is_some_and(AbortSignal::is_aborted) {
            return Err(FeishuApiError::Aborted);
        }
        match cancel {
            Some(sig) => tokio::select! {
                _ = sig.wait() => Err(FeishuApiError::Aborted),
                res = self.tenant_access_token() => res,
            },
            None => self.tenant_access_token().await,
        }
    }

    /// Invalidates the cached token only if it still matches `stale` (compare-and-clear).
    pub(crate) async fn invalidate_token(&self, stale: &str) {
        let mut guard = self.inner.token_cache.write().await;
        if guard.as_ref().is_some_and(|cached| cached.token == stale) {
            *guard = None;
        }
    }

    /// Executes an authenticated operation with single-shot invalidation & refresh on 401 / `99991663` / `99991668`.
    pub(crate) async fn with_bearer_retry<T, F, Fut>(&self, mut op: F) -> Result<T, FeishuApiError>
    where
        F: FnMut(String) -> Fut,
        Fut: Future<Output = Result<T, FeishuApiError>>,
    {
        let token = self.tenant_access_token().await?;
        match op(token.clone()).await {
            Ok(value) => Ok(value),
            Err(error) if error.is_token_invalid() => {
                self.invalidate_token(&token).await;
                let refreshed = self.tenant_access_token().await?;
                op(refreshed)
                    .await
                    .map_err(|err| self.redact_api_error(err, Some(&token)))
            }
            Err(error) => Err(error),
        }
    }

    fn redact_api_error(&self, error: FeishuApiError, token: Option<&str>) -> FeishuApiError {
        match error {
            FeishuApiError::Config(msg) => FeishuApiError::Config(self.redact_text(&msg, token)),
            FeishuApiError::Http {
                status,
                message,
                retry_after_ms,
            } => FeishuApiError::Http {
                status,
                message: self.redact_text(&message, token),
                retry_after_ms,
            },
            FeishuApiError::Api {
                code,
                msg,
                http_status,
                retry_after_ms,
            } => FeishuApiError::Api {
                code,
                msg: self.redact_text(&msg, token),
                http_status,
                retry_after_ms,
            },
            FeishuApiError::Decode(msg) => FeishuApiError::Decode(self.redact_text(&msg, token)),
            FeishuApiError::Aborted => FeishuApiError::Aborted,
        }
    }

    /// Executes an authenticated JSON REST call with single-shot token refresh retry and optional cancellation.
    pub(crate) async fn request_json(
        &self,
        method: Method,
        url: Url,
        body: Option<&Value>,
        cancel: Option<&AbortSignal>,
    ) -> Result<Value, FeishuApiError> {
        if cancel.is_some_and(AbortSignal::is_aborted) {
            return Err(FeishuApiError::Aborted);
        }
        let body_bytes = match body {
            Some(value) => Some(Arc::new(serde_json::to_vec(value).map_err(|err| {
                FeishuApiError::Decode(format!("failed to serialize Feishu request JSON: {err}"))
            })?)),
            None => None,
        };
        let fut = self.with_bearer_retry(|token| {
            let client = self.clone();
            let method = method.clone();
            let url = url.clone();
            let body_bytes = body_bytes.clone();
            async move {
                let mut req = client.http().request(method, url).bearer_auth(&token);
                if let Some(bytes) = body_bytes {
                    req = req
                        .header(
                            reqwest::header::CONTENT_TYPE,
                            "application/json; charset=utf-8",
                        )
                        .body((*bytes).clone());
                }

                let response = req
                    .send()
                    .await
                    .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;

                let status = response.status();
                let retry_after_ms = parse_retry_after_ms(response.headers());
                let bytes = response
                    .bytes()
                    .await
                    .map_err(|err| client.map_reqwest_error(err, Some(&token)))?;
                client.parse_feishu_json_response(status, retry_after_ms, &bytes, Some(&token))
            }
        });

        match cancel {
            Some(sig) => tokio::select! {
                _ = sig.wait() => Err(FeishuApiError::Aborted),
                res = fut => res,
            },
            None => fut.await,
        }
    }

    /// Probes and caches the bot's own `open_id` via `GET /open-apis/bot/v3/info`.
    pub(crate) async fn bot_open_id(&self) -> Result<Option<String>, FeishuApiError> {
        {
            let guard = self.inner.bot_open_id_cache.read().await;
            if let Some(open_id) = guard.as_ref() {
                return Ok(Some(open_id.clone()));
            }
        }

        let _probe_guard = self.inner.bot_info_lock.lock().await;
        {
            let guard = self.inner.bot_open_id_cache.read().await;
            if let Some(open_id) = guard.as_ref() {
                return Ok(Some(open_id.clone()));
            }
        }

        let payload = self
            .with_bearer_retry(|token| {
                let client = self.clone();
                async move {
                    let response = client
                        .http()
                        .get(client.api_url("/open-apis/bot/v3/info"))
                        .bearer_auth(&token)
                        .send()
                        .await
                        .map_err(|error| client.map_reqwest_error(error, Some(&token)))?;
                    let status = response.status();
                    let retry_after_ms = parse_retry_after_ms(response.headers());
                    let bytes = response
                        .bytes()
                        .await
                        .map_err(|error| client.map_reqwest_error(error, Some(&token)))?;
                    client.parse_feishu_json_response(status, retry_after_ms, &bytes, Some(&token))
                }
            })
            .await?;

        let open_id = extract_bot_open_id(&payload);
        if let Some(ref open_id) = open_id {
            *self.inner.bot_open_id_cache.write().await = Some(open_id.clone());
        }
        Ok(open_id)
    }

    /// Probes the bot's own `open_id` via `GET /open-apis/bot/v3/info`, respecting an optional [`AbortSignal`].
    pub(crate) async fn bot_open_id_with_cancel(
        &self,
        cancel: Option<&AbortSignal>,
    ) -> Result<Option<String>, FeishuApiError> {
        if cancel.is_some_and(AbortSignal::is_aborted) {
            return Err(FeishuApiError::Aborted);
        }
        match cancel {
            Some(sig) => tokio::select! {
                _ = sig.wait() => Err(FeishuApiError::Aborted),
                res = self.bot_open_id() => res,
            },
            None => self.bot_open_id().await,
        }
    }

    /// Returns the currently cached `bot_open_id` without issuing network I/O.
    pub(crate) async fn cached_bot_open_id(&self) -> Option<String> {
        self.inner.bot_open_id_cache.read().await.clone()
    }

    async fn fetch_tenant_access_token(&self) -> Result<CachedToken, FeishuApiError> {
        let response = self
            .inner
            .http
            .post(self.api_url("/open-apis/auth/v3/tenant_access_token/internal"))
            .json(&json!({
                "app_id": self.inner.app_id,
                "app_secret": self.inner.app_secret,
            }))
            .send()
            .await
            .map_err(|error| self.map_reqwest_error(error, None))?;

        let status = response.status();
        let retry_after_ms = parse_retry_after_ms(response.headers());
        let bytes = response
            .bytes()
            .await
            .map_err(|error| self.map_reqwest_error(error, None))?;
        let payload = self.parse_feishu_json_response(status, retry_after_ms, &bytes, None)?;

        let token = payload
            .get("tenant_access_token")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| {
                FeishuApiError::Decode(
                    "Feishu tenant_access_token response missing non-empty tenant_access_token"
                        .to_owned(),
                )
            })?
            .to_owned();

        let expire_secs = payload
            .get("expire")
            .and_then(Value::as_u64)
            .unwrap_or(DEFAULT_TOKEN_EXPIRE_SECS)
            .min(MAX_TOKEN_EXPIRE_SECS);
        let refresh_after =
            Duration::from_secs(expire_secs).saturating_sub(self.inner.refresh_lead_time);
        let refresh_at = Instant::now() + refresh_after;

        Ok(CachedToken { token, refresh_at })
    }
}
