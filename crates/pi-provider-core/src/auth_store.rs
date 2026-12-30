use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, RwLock};

use pi_core::ProviderId;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use super::auth_source::{OAuthRefreshFuture, needs_oauth_refresh};

struct RedactedMapKeys<'a, V>(&'a BTreeMap<String, V>);

impl<V> std::fmt::Debug for RedactedMapKeys<'_, V> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_map()
            .entries(self.0.keys().map(|key| (key, &"[REDACTED]")))
            .finish()
    }
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StoredCredential {
    ApiKey {
        #[serde(default)]
        key: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        env: BTreeMap<String, String>,
        #[serde(flatten)]
        extra: BTreeMap<String, serde_json::Value>,
    },
    Oauth {
        access: String,
        refresh: String,
        expires: f64,
        #[serde(flatten)]
        extra: BTreeMap<String, serde_json::Value>,
    },
}

impl std::fmt::Debug for StoredCredential {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ApiKey { key, env, extra } => formatter
                .debug_struct("StoredCredential::ApiKey")
                .field("key", &key.as_ref().map(|_| "[REDACTED]"))
                .field("env", &RedactedMapKeys(env))
                .field("extra", &RedactedMapKeys(extra))
                .finish(),
            Self::Oauth { expires, extra, .. } => formatter
                .debug_struct("StoredCredential::Oauth")
                .field("access", &"[REDACTED]")
                .field("refresh", &"[REDACTED]")
                .field("expires", expires)
                .field("extra", &RedactedMapKeys(extra))
                .finish(),
        }
    }
}

impl StoredCredential {
    pub fn api_key(key: impl Into<String>) -> Self {
        Self::ApiKey {
            key: Some(key.into()),
            env: BTreeMap::new(),
            extra: BTreeMap::new(),
        }
    }

    pub fn oauth(access: impl Into<String>, refresh: impl Into<String>, expires: f64) -> Self {
        Self::Oauth {
            access: access.into(),
            refresh: refresh.into(),
            expires,
            extra: BTreeMap::new(),
        }
    }

    pub fn secret(&self) -> Option<&str> {
        match self {
            Self::ApiKey { key, .. } => key.as_deref(),
            Self::Oauth { access, .. } => Some(access.as_str()),
        }
        .map(str::trim)
        .filter(|value| !value.is_empty())
    }

    pub fn is_oauth(&self) -> bool {
        matches!(self, Self::Oauth { .. })
    }

    pub fn extra_string(&self, name: &str) -> Option<&str> {
        let extra = match self {
            Self::ApiKey { extra, .. } | Self::Oauth { extra, .. } => extra,
        };
        extra.get(name).and_then(serde_json::Value::as_str)
    }

    pub fn extra_strings(&self, name: &str) -> Option<Vec<String>> {
        let extra = match self {
            Self::ApiKey { extra, .. } | Self::Oauth { extra, .. } => extra,
        };
        extra
            .get(name)?
            .as_array()?
            .iter()
            .map(|value| value.as_str().map(str::to_string))
            .collect()
    }

    pub fn environment(&self) -> Option<&BTreeMap<String, String>> {
        match self {
            Self::ApiKey { env, .. } => Some(env),
            Self::Oauth { .. } => None,
        }
    }

    pub fn kind(&self) -> &'static str {
        if self.is_oauth() { "oauth" } else { "api_key" }
    }
}

/// Converts JSON credential metadata into `RawValue` entries expected by `ProviderCredential`.
pub fn raw_metadata(
    metadata: &BTreeMap<String, serde_json::Value>,
) -> BTreeMap<String, Arc<RawValue>> {
    metadata
        .iter()
        .map(|(key, value)| {
            (
                key.clone(),
                Arc::from(
                    serde_json::value::to_raw_value(value)
                        .expect("credential metadata values serialize as JSON"),
                ),
            )
        })
        .collect()
}

/// Storage and single-flight OAuth refresh port implemented by programmable in-process
/// stores ([`CredentialStore`]) and host-provided persistence adapters (such as Coding's
/// `auth.json` file store).
#[async_trait::async_trait]
pub trait CredentialRepository: Send + Sync {
    fn read_all(&self) -> Result<BTreeMap<String, StoredCredential>, String>;

    fn read(&self, provider: &str) -> Result<Option<StoredCredential>, String> {
        Ok(self.read_all()?.remove(provider))
    }

    async fn resolve_or_refresh(
        &self,
        provider: &str,
        signal: &pi_core::AbortSignal,
        refresh: Box<dyn FnOnce(StoredCredential) -> OAuthRefreshFuture + Send>,
    ) -> Result<Option<StoredCredential>, String>;
}

/// Programmable credential container with single-flight OAuth rotation.
#[derive(Clone, Default)]
pub struct CredentialStore {
    inner: Arc<CredentialStoreInner>,
}

#[derive(Default)]
struct CredentialStoreInner {
    credentials: RwLock<BTreeMap<String, StoredCredential>>,
    refresh_locks: RwLock<HashMap<ProviderId, Arc<tokio::sync::Mutex<()>>>>,
}

impl CredentialStoreInner {
    fn refresh_lock_for(&self, provider: &str) -> Arc<tokio::sync::Mutex<()>> {
        if let Some(existing) = self
            .refresh_locks
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(provider)
            .cloned()
        {
            return existing;
        }
        let mut guard = self
            .refresh_locks
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard
            .entry(ProviderId::new(provider))
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }
}

impl std::fmt::Debug for CredentialStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let providers = self
            .inner
            .credentials
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        formatter
            .debug_struct("CredentialStore")
            .field("providers", &providers)
            .finish()
    }
}

impl From<BTreeMap<String, StoredCredential>> for CredentialStore {
    fn from(credentials: BTreeMap<String, StoredCredential>) -> Self {
        Self {
            inner: Arc::new(CredentialStoreInner {
                credentials: RwLock::new(credentials),
                refresh_locks: RwLock::new(HashMap::new()),
            }),
        }
    }
}

impl CredentialStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_api_key(self, provider: impl Into<String>, api_key: impl Into<String>) -> Self {
        self.with_credential(provider, StoredCredential::api_key(api_key))
    }

    pub fn with_credential(
        self,
        provider: impl Into<String>,
        credential: StoredCredential,
    ) -> Self {
        self.insert(provider, credential);
        self
    }

    pub fn insert(&self, provider: impl Into<String>, credential: StoredCredential) {
        self.inner
            .credentials
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(provider.into(), credential);
    }

    pub fn remove(&self, provider: &str) -> Option<StoredCredential> {
        self.inner
            .credentials
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(provider)
    }

    pub fn clear(&self) {
        self.inner
            .credentials
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
        self.inner
            .refresh_locks
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }

    pub fn into_repository(self) -> Arc<dyn CredentialRepository> {
        Arc::new(self)
    }
}

#[async_trait::async_trait]
impl CredentialRepository for CredentialStore {
    fn read_all(&self) -> Result<BTreeMap<String, StoredCredential>, String> {
        Ok(self
            .inner
            .credentials
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone())
    }

    fn read(&self, provider: &str) -> Result<Option<StoredCredential>, String> {
        Ok(self
            .inner
            .credentials
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(provider)
            .cloned())
    }

    async fn resolve_or_refresh(
        &self,
        provider: &str,
        signal: &pi_core::AbortSignal,
        refresh: Box<dyn FnOnce(StoredCredential) -> OAuthRefreshFuture + Send>,
    ) -> Result<Option<StoredCredential>, String> {
        let credential = self.read(provider)?;
        if !needs_oauth_refresh(credential.as_ref()) {
            return Ok(credential);
        }
        let provider_lock = self.inner.refresh_lock_for(provider);
        let _guard = tokio::select! {
            _ = signal.wait() => return Err("credential lock wait aborted".into()),
            guard = provider_lock.lock() => guard,
        };
        if signal.is_aborted() {
            return Err("credential lock wait aborted".into());
        }
        let current = self.read(provider)?;
        if !needs_oauth_refresh(current.as_ref()) {
            return Ok(current);
        }
        let current = current.expect("refresh requires a stored OAuth credential");
        let refreshed = tokio::time::timeout(std::time::Duration::from_secs(60), refresh(current))
            .await
            .map_err(|_| format!("{provider} OAuth refresh timed out"))??;
        self.insert(provider.to_owned(), refreshed.clone());
        Ok(Some(refreshed))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn concurrent_refreshes_for_distinct_providers_do_not_block_each_other_while_same_provider_single_flights()
     {
        let store = CredentialStore::new()
            .with_credential("anthropic", StoredCredential::oauth("old-a", "ref-a", 0.0))
            .with_credential(
                "openai-codex",
                StoredCredential::oauth("old-b", "ref-b", 0.0),
            );
        let repo = store.into_repository();

        let a_entered = Arc::new(tokio::sync::Notify::new());
        let a_release = Arc::new(tokio::sync::Notify::new());
        let a_calls = Arc::new(AtomicUsize::new(0));

        // Caller 1 starts refreshing `anthropic` and holds at `a_release`.
        let repo_a1 = Arc::clone(&repo);
        let a_entered_1 = Arc::clone(&a_entered);
        let a_release_1 = Arc::clone(&a_release);
        let a_calls_1 = Arc::clone(&a_calls);
        let task_a1 = tokio::spawn(async move {
            let (_, sig) = pi_core::AbortHandle::new();
            repo_a1
                .resolve_or_refresh(
                    "anthropic",
                    &sig,
                    Box::new(move |_| {
                        Box::pin(async move {
                            a_calls_1.fetch_add(1, Ordering::SeqCst);
                            a_entered_1.notify_waiters();
                            a_release_1.notified().await;
                            Ok(StoredCredential::oauth(
                                "new-a",
                                "ref-a2",
                                9_999_999_999_999.0,
                            ))
                        })
                    }),
                )
                .await
        });

        a_entered.notified().await;

        // Caller 2 on a DIFFERENT provider (`openai-codex`) must complete immediately without waiting for `anthropic`!
        let (_, sig_b) = pi_core::AbortHandle::new();
        let refreshed_b = tokio::time::timeout(
            Duration::from_millis(200),
            repo.resolve_or_refresh(
                "openai-codex",
                &sig_b,
                Box::new(|_| {
                    Box::pin(async {
                        Ok(StoredCredential::oauth(
                            "new-b",
                            "ref-b2",
                            9_999_999_999_999.0,
                        ))
                    })
                }),
            ),
        )
        .await
        .expect("distinct provider refresh must not block on another provider's refresh lock")
        .unwrap()
        .unwrap();
        assert_eq!(refreshed_b.secret(), Some("new-b"));

        // Caller 3 on the SAME provider (`anthropic`) must single-flight behind Caller 1 and reuse its refreshed token!
        let repo_a2 = Arc::clone(&repo);
        let a_calls_2 = Arc::clone(&a_calls);
        let task_a2 = tokio::spawn(async move {
            let (_, sig) = pi_core::AbortHandle::new();
            repo_a2
                .resolve_or_refresh(
                    "anthropic",
                    &sig,
                    Box::new(move |_| {
                        Box::pin(async move {
                            a_calls_2.fetch_add(1, Ordering::SeqCst);
                            Ok(StoredCredential::oauth(
                                "dup-a",
                                "ref-dup",
                                9_999_999_999_999.0,
                            ))
                        })
                    }),
                )
                .await
        });
        tokio::task::yield_now().await;
        a_release.notify_waiters();

        let res_a1 = task_a1.await.unwrap().unwrap().unwrap();
        let res_a2 = task_a2.await.unwrap().unwrap().unwrap();
        assert_eq!(res_a1.secret(), Some("new-a"));
        assert_eq!(res_a2.secret(), Some("new-a"));
        assert_eq!(
            a_calls.load(Ordering::SeqCst),
            1,
            "same provider must refresh once"
        );
    }

    #[test]
    fn debug_format_redacts_secrets() {
        let mut api_cred = StoredCredential::api_key("sk-test-secret");
        if let StoredCredential::ApiKey { env, extra, .. } = &mut api_cred {
            env.insert(
                "GOOGLE_CLOUD_ACCESS_TOKEN".into(),
                "ya29.secret-env-token".into(),
            );
            extra.insert(
                "sessionToken".into(),
                serde_json::Value::String("extra-secret-token".into()),
            );
        }
        let api_dbg = format!("{api_cred:?}");
        assert!(api_dbg.contains("[REDACTED]"), "got: {api_dbg}");
        assert!(!api_dbg.contains("sk-test-secret"), "got: {api_dbg}");
        assert!(!api_dbg.contains("ya29.secret-env-token"), "got: {api_dbg}");
        assert!(!api_dbg.contains("extra-secret-token"), "got: {api_dbg}");
        assert!(api_dbg.contains("GOOGLE_CLOUD_ACCESS_TOKEN"));

        let oauth_cred = StoredCredential::oauth("sk-test-secret", "refresh-test-secret", 12345.0);
        let oauth_dbg = format!("{oauth_cred:?}");
        assert!(oauth_dbg.contains("[REDACTED]"), "got: {oauth_dbg}");
        assert!(!oauth_dbg.contains("sk-test-secret"), "got: {oauth_dbg}");
        assert!(
            !oauth_dbg.contains("refresh-test-secret"),
            "got: {oauth_dbg}"
        );
    }
}
