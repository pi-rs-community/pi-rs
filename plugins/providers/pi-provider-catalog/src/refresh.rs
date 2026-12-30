//! Account-scoped catalog refresh for OpenRouter and Radius OAuth gateways (pure HTTP, zero disk).
//!
//! Uses non-blocking stale-while-revalidate (SWR) whenever a baseline or cached catalog already
//! exists so online startup never blocks on remote HTTP round-trips or 15s network timeouts.
//! Custom Radius gateways with no baseline or cached models still refresh synchronously once.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use pi_provider_core::{AuthCredentialSource, StoredCredential};

use super::BuiltinProviderSet;
use super::config::ProviderCatalogConfig;
use super::oauth::BuiltinOAuthRefresher;

const CATALOG_SWR_TTL: Duration = Duration::from_secs(300);
const MAX_SWR_CACHE_ENTRIES: usize = 16;

type OpenRouterCatalogCache = HashMap<u64, (Instant, Arc<[Arc<pi_core::ModelSpec>]>)>;

#[derive(Default)]
struct OpenRouterSwrState {
    entries: OpenRouterCatalogCache,
    in_flight: HashSet<u64>,
    last_errors: HashMap<u64, String>,
}

#[derive(Default)]
struct RadiusSwrState {
    entries: HashMap<u64, (Instant, Vec<pi_core::AnyModelSpec>)>,
    in_flight: HashSet<u64>,
    last_errors: HashMap<u64, String>,
}

struct InFlightGuard<S: 'static> {
    state: &'static Mutex<S>,
    remove_fn: fn(&mut S, u64),
    key: u64,
}

impl<S: 'static> InFlightGuard<S> {
    fn new(state: &'static Mutex<S>, remove_fn: fn(&mut S, u64), key: u64) -> Self {
        Self {
            state,
            remove_fn,
            key,
        }
    }
}

impl<S: 'static> Drop for InFlightGuard<S> {
    fn drop(&mut self) {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (self.remove_fn)(&mut guard, self.key);
    }
}

fn remove_radius_in_flight(state: &mut RadiusSwrState, key: u64) {
    state.in_flight.remove(&key);
}

fn remove_openrouter_in_flight(state: &mut OpenRouterSwrState, key: u64) {
    state.in_flight.remove(&key);
}

fn redact_refresh_error(error: &str, secret: &str) -> String {
    let trimmed = secret.trim();
    if trimmed.is_empty() {
        error.to_owned()
    } else {
        error.replace(trimmed, "<redacted>")
    }
}

fn openrouter_swr() -> &'static Mutex<OpenRouterSwrState> {
    static STATE: OnceLock<Mutex<OpenRouterSwrState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(OpenRouterSwrState::default()))
}

fn radius_swr() -> &'static Mutex<RadiusSwrState> {
    static STATE: OnceLock<Mutex<RadiusSwrState>> = OnceLock::new();
    STATE.get_or_init(|| Mutex::new(RadiusSwrState::default()))
}

fn cache_fingerprint(parts: &[&str]) -> u64 {
    let mut hasher = std::hash::DefaultHasher::new();
    for part in parts {
        part.hash(&mut hasher);
        0xffu8.hash(&mut hasher);
    }
    hasher.finish()
}

fn chat_models_from_all(all: &[pi_core::AnyModelSpec]) -> Vec<pi_core::ModelSpec> {
    all.iter()
        .filter_map(|m| match m {
            pi_core::AnyModelSpec::Chat(chat) => Some(chat.clone()),
            _ => None,
        })
        .collect()
}

impl BuiltinProviderSet {
    pub(super) async fn refresh_radius_catalogs(
        &mut self,
        config: &ProviderCatalogConfig,
    ) -> Vec<String> {
        use pi_provider_core::CredentialSource;

        let offline = config.is_effectively_offline();
        let models = self
            .models_snapshot
            .as_ref()
            .expect("catalog refresh follows model snapshot preparation");
        for (id, name, base_url) in models.radius_oauth_providers() {
            let gateway = crate::gateways::radius::gateway_from_base_url(&base_url);
            let legacy = legacy_radius_gateway_config(&self.stored_credentials, id.as_str());
            let initial = crate::gateways::radius::resolve_radius_models(
                id.as_str(),
                &gateway,
                config.radius_cached_models.get(id.as_str()).cloned(),
                legacy.as_ref(),
            );
            let initial_all = crate::gateways::radius::resolve_radius_dynamic_all_models(
                id.as_str(),
                config.radius_cached_all_models.get(id.as_str()).cloned(),
                legacy.as_ref(),
            );
            self.radius_catalogs
                .insert(id.to_string(), (name, gateway, initial));
            self.radius_dynamic_all.insert(id.to_string(), initial_all);
        }
        if offline {
            return Vec::new();
        }
        let models = models.clone();

        let radius_gateways = self.radius_gateway_map();
        let default_radius_gateway = config
            .lookup_env(crate::gateways::radius::ENV_RADIUS_GATEWAY)
            .map(|url| crate::gateways::radius::normalize_radius_gateway_url(&url));
        let refresher = Arc::new(
            BuiltinOAuthRefresher::new(radius_gateways, default_radius_gateway)
                .with_transport(Arc::clone(&self.transport)),
        );
        let (_, signal) = pi_core::AbortHandle::new();
        let mut warnings = Vec::new();
        let entries = self
            .radius_catalogs
            .iter()
            .map(|(id, (name, gateway, fallback))| {
                let fallback_all = self.radius_dynamic_all.get(id).cloned().flatten();
                (
                    id.clone(),
                    name.clone(),
                    gateway.clone(),
                    fallback.clone(),
                    fallback_all,
                )
            })
            .collect::<Vec<_>>();
        for (id, name, gateway, mut fallback, mut fallback_all) in entries {
            let route = match models
                .catalog_request_config(&pi_core::ProviderId::new(&id), &signal)
                .await
            {
                Ok(route) => route,
                Err(error) => {
                    warnings.push(error);
                    continue;
                }
            };
            let key = match route.api_key {
                Some(key) => Some(key),
                None => match AuthCredentialSource::new(config.credentials.clone(), &id)
                    .with_explicit_key(config.selected_api_key(&id))
                    .with_environment(
                        vec![(
                            "RADIUS_API_KEY".into(),
                            pi_provider_core::CredentialKind::ApiKey,
                        )],
                        config.env_lookup.clone(),
                    )
                    .with_refresher(refresher.clone())
                    .resolve(&signal)
                    .await
                {
                    Ok(cred) => cred.map(|value| value.secret),
                    Err(error) => {
                        warnings.push(error.to_string());
                        continue;
                    }
                },
            };
            let Some(key_secret) = key.as_deref().map(str::trim).filter(|k| !k.is_empty()) else {
                continue;
            };

            let swr_key = cache_fingerprint(&[&id, &gateway, key_secret]);
            let now = Instant::now();
            let mut swr_fresh = false;
            {
                let mut guard = radius_swr()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(prev_err) = guard.last_errors.remove(&swr_key) {
                    warnings.push(format!(
                        "Radius background catalog refresh failed: {prev_err}"
                    ));
                }
                if let Some((fetched_at, cached_all)) = guard.entries.get(&swr_key) {
                    let chats = chat_models_from_all(cached_all);
                    if !chats.is_empty() || !cached_all.is_empty() {
                        fallback = chats;
                        fallback_all = Some(cached_all.clone());
                    }
                    swr_fresh = now.saturating_duration_since(*fetched_at) < CATALOG_SWR_TTL;
                }
            }

            let has_usable_catalog =
                !fallback.is_empty() || fallback_all.as_ref().is_some_and(|v| !v.is_empty());

            if has_usable_catalog {
                self.radius_dynamic_all
                    .insert(id.clone(), fallback_all.clone());
                self.radius_catalogs
                    .insert(id.clone(), (name, gateway.clone(), fallback));
                if !swr_fresh && tokio::runtime::Handle::try_current().is_ok() {
                    let in_flight_guard = {
                        let mut guard = radius_swr()
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.in_flight.insert(swr_key).then(|| {
                            InFlightGuard::new(radius_swr(), remove_radius_in_flight, swr_key)
                        })
                    };
                    if let Some(in_flight_guard) = in_flight_guard {
                        let bg_id = id;
                        let bg_gateway = gateway;
                        let bg_key = key_secret.to_owned();
                        let bg_headers = route.headers;
                        let bg_proxy = config.http_proxy.clone();
                        let bg_writer = config.radius_cache_writer.clone();
                        tokio::spawn(async move {
                            let _in_flight_guard = in_flight_guard;
                            let fetched = crate::gateways::radius::fetch_radius_catalog_all_models(
                                &bg_id,
                                &bg_gateway,
                                Some(&bg_key),
                                &bg_headers,
                                bg_proxy.as_deref(),
                                false,
                                None,
                            )
                            .await;
                            let mut guard = radius_swr()
                                .lock()
                                .unwrap_or_else(std::sync::PoisonError::into_inner);
                            match fetched {
                                Ok((Some(all_models), true)) => {
                                    guard.last_errors.remove(&swr_key);
                                    if guard.entries.len() >= MAX_SWR_CACHE_ENTRIES {
                                        guard.entries.clear();
                                    }
                                    guard
                                        .entries
                                        .insert(swr_key, (Instant::now(), all_models.clone()));
                                    drop(guard);
                                    if let Some(writer) = bg_writer {
                                        writer(bg_id, all_models);
                                    }
                                }
                                Ok(_) => {
                                    guard.last_errors.remove(&swr_key);
                                }
                                Err(err) => {
                                    if guard.last_errors.len() >= MAX_SWR_CACHE_ENTRIES {
                                        guard.last_errors.clear();
                                    }
                                    guard
                                        .last_errors
                                        .insert(swr_key, redact_refresh_error(&err, &bg_key));
                                }
                            }
                        });
                    }
                }
                continue;
            }

            // Custom Radius gateway with no cached/baseline catalog yet: fetch synchronously so
            // its dynamic models are available immediately on first bootstrap.
            match crate::gateways::radius::fetch_radius_catalog_all_models(
                &id,
                &gateway,
                Some(key_secret),
                &route.headers,
                config.http_proxy.as_deref(),
                offline,
                fallback_all,
            )
            .await
            {
                Ok((Some(all_models), true)) => {
                    let chat_models = chat_models_from_all(&all_models);
                    {
                        let mut guard = radius_swr()
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        if guard.entries.len() >= MAX_SWR_CACHE_ENTRIES {
                            guard.entries.clear();
                        }
                        guard
                            .entries
                            .insert(swr_key, (Instant::now(), all_models.clone()));
                    }
                    self.refreshed_radius
                        .insert(id.clone(), chat_models.clone());
                    self.refreshed_radius_all
                        .insert(id.clone(), all_models.clone());
                    self.radius_dynamic_all.insert(id.clone(), Some(all_models));
                    self.radius_catalogs
                        .insert(id, (name, gateway, chat_models));
                }
                Ok((fallback_all, false)) => {
                    self.radius_dynamic_all.insert(id.clone(), fallback_all);
                    self.radius_catalogs.insert(id, (name, gateway, fallback));
                }
                Ok((None, true)) => {
                    self.radius_catalogs.insert(id, (name, gateway, fallback));
                }
                Err(error) => warnings.push(error),
            }
        }
        warnings
    }

    pub(super) async fn refresh_openrouter(
        &mut self,
        config: &ProviderCatalogConfig,
    ) -> Result<Option<String>, String> {
        use pi_provider_core::CredentialSource;
        if config.is_effectively_offline() {
            return Ok(None);
        }
        let (_, signal) = pi_core::AbortHandle::new();
        let models = self
            .models_snapshot
            .as_ref()
            .expect("catalog refresh follows model snapshot preparation");
        let route = models
            .catalog_request_config(&"openrouter".into(), &signal)
            .await?;
        let refresher = Arc::new(
            BuiltinOAuthRefresher::new(self.radius_gateway_map(), None)
                .with_transport(Arc::clone(&self.transport)),
        );
        let key = match route.api_key {
            Some(key) => Some(key),
            None => AuthCredentialSource::new(config.credentials.clone(), "openrouter")
                .with_explicit_key(config.selected_api_key("openrouter"))
                .with_environment(
                    vec![(
                        "OPENROUTER_API_KEY".into(),
                        pi_provider_core::CredentialKind::ApiKey,
                    )],
                    config.env_lookup.clone(),
                )
                .with_refresher(refresher)
                .resolve(&signal)
                .await
                .map_err(|error| error.to_string())?
                .map(|value| value.secret),
        };
        let Some(key) = key else {
            return Ok(None);
        };
        let base_url = route
            .base_url
            .as_deref()
            .unwrap_or(crate::openrouter::OPENROUTER_BASE_URL)
            .to_owned();
        let swr_key = cache_fingerprint(&[&base_url, &key]);
        let now = Instant::now();
        let mut swr_fresh = false;
        let mut previous_warning = None;
        {
            let mut guard = openrouter_swr()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(prev_err) = guard.last_errors.remove(&swr_key) {
                previous_warning = Some(format!(
                    "OpenRouter background catalog refresh failed: {prev_err}"
                ));
            }
            if let Some((fetched_at, cached)) = guard.entries.get(&swr_key) {
                self.openrouter_catalog = Arc::clone(cached);
                swr_fresh = now.saturating_duration_since(*fetched_at) < CATALOG_SWR_TTL;
            }
        }
        if swr_fresh || tokio::runtime::Handle::try_current().is_err() {
            return Ok(previous_warning);
        }
        let in_flight_guard = {
            let mut guard = openrouter_swr()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .in_flight
                .insert(swr_key)
                .then(|| InFlightGuard::new(openrouter_swr(), remove_openrouter_in_flight, swr_key))
        };
        if let Some(in_flight_guard) = in_flight_guard {
            let baseline_shared = Arc::clone(&self.openrouter_catalog);
            let bg_headers = route.headers;
            let bg_proxy = config.http_proxy.clone();
            tokio::spawn(async move {
                let _in_flight_guard = in_flight_guard;
                let baseline = baseline_shared
                    .iter()
                    .map(|model| (**model).clone())
                    .collect();
                let refreshed = crate::openrouter::refresh_account_catalog(
                    &base_url,
                    &key,
                    &bg_headers,
                    bg_proxy.as_deref(),
                    baseline,
                )
                .await;
                let mut guard = openrouter_swr()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match refreshed {
                    Ok(models) => {
                        guard.last_errors.remove(&swr_key);
                        if guard.entries.len() >= MAX_SWR_CACHE_ENTRIES {
                            guard.entries.clear();
                        }
                        let shared: Arc<[Arc<pi_core::ModelSpec>]> =
                            models.into_iter().map(Arc::new).collect();
                        guard.entries.insert(swr_key, (Instant::now(), shared));
                    }
                    Err(err) => {
                        if guard.last_errors.len() >= MAX_SWR_CACHE_ENTRIES {
                            guard.last_errors.clear();
                        }
                        guard
                            .last_errors
                            .insert(swr_key, redact_refresh_error(&err, &key));
                    }
                }
            });
        }
        Ok(previous_warning)
    }
}

pub(super) fn legacy_radius_gateway_config(
    stored: &BTreeMap<String, StoredCredential>,
    provider: &str,
) -> Option<serde_json::Value> {
    let (StoredCredential::ApiKey { extra, .. } | StoredCredential::Oauth { extra, .. }) =
        stored.get(provider)?;
    extra.get("gatewayConfig").cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;

    struct EmptyCredentials;

    #[async_trait::async_trait]
    impl pi_provider_core::CredentialRepository for EmptyCredentials {
        fn read_all(&self) -> Result<BTreeMap<String, StoredCredential>, String> {
            Ok(BTreeMap::new())
        }

        async fn resolve_or_refresh(
            &self,
            _provider: &str,
            _signal: &pi_core::AbortSignal,
            _refresh: Box<
                dyn FnOnce(StoredCredential) -> pi_provider_core::OAuthRefreshFuture + Send,
            >,
        ) -> Result<Option<StoredCredential>, String> {
            Ok(None)
        }
    }

    #[test]
    fn aborted_openrouter_swr_refresh_cleans_up_in_flight_via_drop_guard() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stalling listener");
        let addr = listener.local_addr().unwrap();
        let base_url = format!("http://{addr}/v1");
        let api_key = "sk-test-swr-abort-guard";
        let swr_key = cache_fingerprint(&[&base_url, api_key]);
        openrouter_swr()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .in_flight
            .remove(&swr_key);

        let (accepted_tx, accepted_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server_thread = std::thread::spawn(move || {
            if let Ok((_stream, _peer)) = listener.accept() {
                let _ = accepted_tx.send(());
                let _ = release_rx.recv_timeout(Duration::from_secs(5));
            }
        });

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let mut config = ProviderCatalogConfig::new(Arc::new(EmptyCredentials));
            config.models_document = Some((
                "test-models.json".to_owned(),
                serde_json::json!({
                    "providers": {
                        "openrouter": {
                            "baseUrl": base_url,
                            "apiKey": api_key
                        }
                    }
                })
                .to_string(),
            ));
            let mut providers = BuiltinProviderSet::prepare(&config).unwrap();
            providers.models_snapshot = Some(
                crate::models::ModelsPlugin::load_with_transport(
                    providers.model_options(&config),
                    providers.transport.clone(),
                )
                .unwrap(),
            );
            providers.refresh_openrouter(&config).await.unwrap();
            for _ in 0..50 {
                if accepted_rx.try_recv().is_ok() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });

        assert!(
            openrouter_swr()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .in_flight
                .contains(&swr_key),
            "in_flight should track the active SWR refresh before abort"
        );

        // Shut down the runtime immediately so the parked background SWR future is cancelled/dropped.
        rt.shutdown_background();
        let _ = release_tx.send(());
        let _ = server_thread.join();

        assert!(
            !openrouter_swr()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .in_flight
                .contains(&swr_key),
            "Drop guard must remove swr_key from in_flight when the background refresh task is aborted"
        );
    }
}
