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
}

#[derive(Default)]
struct RadiusSwrState {
    entries: HashMap<u64, (Instant, Vec<pi_core::AnyModelSpec>)>,
    in_flight: HashSet<u64>,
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
            let gateway = pi_plugin_gateways::radius::gateway_from_base_url(&base_url);
            let legacy = legacy_radius_gateway_config(&self.stored_credentials, id.as_str());
            let initial = pi_plugin_gateways::radius::resolve_radius_models(
                id.as_str(),
                &gateway,
                config.radius_cached_models.get(id.as_str()).cloned(),
                legacy.as_ref(),
            );
            let initial_all = pi_plugin_gateways::radius::resolve_radius_dynamic_all_models(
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
            .lookup_env(pi_plugin_gateways::radius::ENV_RADIUS_GATEWAY)
            .map(|url| pi_plugin_gateways::radius::normalize_radius_gateway_url(&url));
        let refresher = Arc::new(BuiltinOAuthRefresher::new(
            radius_gateways,
            default_radius_gateway,
        ));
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
                let guard = radius_swr()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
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
                    let should_spawn = {
                        let mut guard = radius_swr()
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        guard.in_flight.insert(swr_key)
                    };
                    if should_spawn {
                        let bg_id = id;
                        let bg_gateway = gateway;
                        let bg_key = key_secret.to_owned();
                        let bg_headers = route.headers;
                        let bg_proxy = config.http_proxy.clone();
                        let bg_writer = config.radius_cache_writer.clone();
                        tokio::spawn(async move {
                            let fetched =
                                pi_plugin_gateways::radius::fetch_radius_catalog_all_models(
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
                            guard.in_flight.remove(&swr_key);
                            if let Ok((Some(all_models), true)) = fetched {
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
                        });
                    }
                }
                continue;
            }

            // Custom Radius gateway with no cached/baseline catalog yet: fetch synchronously so
            // its dynamic models are available immediately on first bootstrap.
            match pi_plugin_gateways::radius::fetch_radius_catalog_all_models(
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
    ) -> Result<(), String> {
        use pi_provider_core::CredentialSource;
        if config.is_effectively_offline() {
            return Ok(());
        }
        let (_, signal) = pi_core::AbortHandle::new();
        let models = self
            .models_snapshot
            .as_ref()
            .expect("catalog refresh follows model snapshot preparation");
        let route = models
            .catalog_request_config(&"openrouter".into(), &signal)
            .await?;
        let refresher = Arc::new(BuiltinOAuthRefresher::new(self.radius_gateway_map(), None));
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
            return Ok(());
        };
        let base_url = route
            .base_url
            .as_deref()
            .unwrap_or(pi_plugin_openrouter::OPENROUTER_BASE_URL)
            .to_owned();
        let swr_key = cache_fingerprint(&[&base_url, &key]);
        let now = Instant::now();
        let mut swr_fresh = false;
        {
            let guard = openrouter_swr()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((fetched_at, cached)) = guard.entries.get(&swr_key) {
                self.openrouter_catalog = Arc::clone(cached);
                swr_fresh = now.saturating_duration_since(*fetched_at) < CATALOG_SWR_TTL;
            }
        }
        if swr_fresh || tokio::runtime::Handle::try_current().is_err() {
            return Ok(());
        }
        let should_spawn = {
            let mut guard = openrouter_swr()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.in_flight.insert(swr_key)
        };
        if should_spawn {
            let baseline_shared = Arc::clone(&self.openrouter_catalog);
            let bg_headers = route.headers;
            let bg_proxy = config.http_proxy.clone();
            tokio::spawn(async move {
                let baseline = baseline_shared
                    .iter()
                    .map(|model| (**model).clone())
                    .collect();
                let refreshed = pi_plugin_openrouter::refresh_account_catalog(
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
                guard.in_flight.remove(&swr_key);
                if let Ok(models) = refreshed {
                    if guard.entries.len() >= MAX_SWR_CACHE_ENTRIES {
                        guard.entries.clear();
                    }
                    let shared: Arc<[Arc<pi_core::ModelSpec>]> =
                        models.into_iter().map(Arc::new).collect();
                    guard.entries.insert(swr_key, (Instant::now(), shared));
                }
            });
        }
        Ok(())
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
