use std::collections::{HashMap, HashSet};
use std::sync::{Arc, OnceLock};

use crate::{
    CoreError, FrozenRegistries, ModelId, ModelSpec, PluginContextEpoch, PluginId, Provider,
    ProviderAvailability, ProviderId, ProviderPlugin, ProviderPluginDriver, RegistriesBuilder,
    Result,
};
use pi_contract::{Plugin, PluginDriver};

#[cfg(test)]
mod tests;

/// Feature-independent extension slot storing [`ModelRuntime`] inside [`FrozenRegistries`].
pub const MODEL_RUNTIME_SLOT: &str = "pi.provider.model_runtime.v1";

type ModelKey = (ProviderId, ModelId);

#[derive(Default)]
pub struct ModelCatalogBuilder {
    pub(crate) providers: HashMap<ProviderId, (PluginId, Arc<dyn Provider>)>,
    pub(crate) provider_order: Vec<ProviderId>,
    pub(crate) provider_overrides: HashSet<ProviderId>,
    pub(crate) models: HashMap<(ProviderId, ModelId), (PluginId, Arc<ModelSpec>)>,
    pub(crate) model_order: Vec<(ProviderId, ModelId)>,
    pub(crate) model_overrides: HashSet<(ProviderId, ModelId)>,
    pub(crate) model_catalog_replacements: HashSet<ProviderId>,
    pub(crate) typed_models:
        HashMap<(crate::ModelType, ProviderId, ModelId), (PluginId, Arc<crate::AnyModelSpec>)>,
    pub(crate) typed_model_order: Vec<(crate::ModelType, ProviderId, ModelId)>,
    pub(crate) typed_catalog_replacements: HashSet<(crate::ModelType, ProviderId)>,
    pub(crate) prebuilt: Option<Arc<ModelRuntime>>,
}

impl ModelCatalogBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Installs an already-frozen immutable [`ModelRuntime`] directly into this builder,
    /// avoiding redundant provider and model re-registration across cached generations.
    pub fn install_prebuilt(&mut self, runtime: Arc<ModelRuntime>) -> Result<()> {
        if !self.providers.is_empty()
            || !self.models.is_empty()
            || !self.typed_models.is_empty()
            || self.prebuilt.is_some()
        {
            return Err(CoreError::DuplicateProvider(
                "prebuilt-model-runtime".to_string(),
            ));
        }
        self.prebuilt = Some(runtime);
        Ok(())
    }

    pub fn register_provider(
        &mut self,
        owner: PluginId,
        provider: Arc<dyn Provider>,
    ) -> Result<()> {
        let id = provider.id();
        if self.providers.contains_key(&id) {
            return Err(CoreError::DuplicateProvider(id.to_string()));
        }
        self.provider_order.push(id.clone());
        self.providers.insert(id, (owner, provider));
        Ok(())
    }

    pub fn provider_ids(&self) -> &[ProviderId] {
        &self.provider_order
    }

    pub fn provider(&self, id: &ProviderId) -> Option<Arc<dyn Provider>> {
        self.providers
            .get(id)
            .map(|(_, provider)| Arc::clone(provider))
    }

    pub fn register_provider_override(
        &mut self,
        owner: PluginId,
        provider: Arc<dyn Provider>,
    ) -> Result<()> {
        let id = provider.id();
        if !self.provider_overrides.insert(id.clone()) {
            return Err(CoreError::DuplicateProviderOverride(id.to_string()));
        }
        if !self.providers.contains_key(&id) {
            self.provider_order.push(id.clone());
        }
        self.providers.insert(id, (owner, provider));
        Ok(())
    }

    pub fn register_model(&mut self, owner: PluginId, model: ModelSpec) -> Result<()> {
        self.register_shared_model(owner, Arc::new(model))
    }

    pub fn register_shared_model(&mut self, owner: PluginId, model: Arc<ModelSpec>) -> Result<()> {
        if !self.providers.contains_key(&model.provider) {
            return Err(CoreError::ModelProviderNotFound {
                provider: model.provider.to_string(),
                model: model.id.to_string(),
            });
        }
        let key = (model.provider.clone(), model.id.clone());
        if self.models.contains_key(&key) {
            return Err(CoreError::DuplicateModel(format!(
                "{}/{}",
                model.provider, model.id
            )));
        }
        self.model_order.push(key.clone());
        self.models.insert(key, (owner, model));
        Ok(())
    }

    pub fn register_shared_models(
        &mut self,
        owner: &PluginId,
        models: &[Arc<ModelSpec>],
    ) -> Result<()> {
        self.models.reserve(models.len());
        self.model_order.reserve(models.len());
        for model in models {
            self.register_shared_model(owner.clone(), Arc::clone(model))?;
        }
        Ok(())
    }

    pub fn models_for_provider(&self, provider: &ProviderId) -> Vec<ModelSpec> {
        self.model_order
            .iter()
            .filter(|(candidate, _)| candidate == provider)
            .filter_map(|key| self.models.get(key).map(|(_, model)| (**model).clone()))
            .collect()
    }

    pub fn register_model_override(&mut self, owner: PluginId, model: ModelSpec) -> Result<()> {
        let key = (model.provider.clone(), model.id.clone());
        let display = format!("{}/{}", model.provider, model.id);
        if !self.models.contains_key(&key) {
            return Err(CoreError::ModelOverrideTargetNotFound(display));
        }
        if !self.model_overrides.insert(key.clone()) {
            return Err(CoreError::DuplicateModelOverride(display));
        }
        self.models.insert(key, (owner, Arc::new(model)));
        Ok(())
    }

    pub fn replace_provider_models(
        &mut self,
        owner: PluginId,
        provider: ProviderId,
        models: Vec<ModelSpec>,
    ) -> Result<()> {
        if !self.providers.contains_key(&provider) {
            return Err(CoreError::ProviderNotFound(provider.to_string()));
        }
        if !self.model_catalog_replacements.insert(provider.clone()) {
            return Err(CoreError::DuplicateModelCatalogReplacement(
                provider.to_string(),
            ));
        }
        let mut seen = HashSet::new();
        for model in &models {
            if model.provider != provider {
                return Err(CoreError::ModelProviderNotFound {
                    provider: model.provider.to_string(),
                    model: model.id.to_string(),
                });
            }
            if !seen.insert(model.id.clone()) {
                return Err(CoreError::DuplicateModel(format!(
                    "{}/{}",
                    provider, model.id
                )));
            }
        }
        self.models
            .retain(|(candidate, _), _| candidate != &provider);
        self.model_order
            .retain(|(candidate, _)| candidate != &provider);
        self.model_overrides
            .retain(|(candidate, _)| candidate != &provider);
        self.models.reserve(models.len());
        self.model_order.reserve(models.len());
        for model in models {
            let key = (provider.clone(), model.id.clone());
            self.model_order.push(key.clone());
            self.models.insert(key, (owner.clone(), Arc::new(model)));
        }
        Ok(())
    }

    pub fn freeze(self) -> ModelRuntime {
        ModelRuntime::new(
            self.providers,
            self.models,
            self.typed_models,
            self.provider_order,
            self.model_order,
            self.typed_model_order,
        )
    }

    pub fn install_into(self, registries: &mut RegistriesBuilder) {
        let runtime = if self.providers.is_empty()
            && self.models.is_empty()
            && self.typed_models.is_empty()
            && let Some(prebuilt) = self.prebuilt
        {
            prebuilt
        } else {
            Arc::new(self.freeze())
        };
        registries.register_extension(
            PluginId::new("pi-provider-core"),
            MODEL_RUNTIME_SLOT,
            runtime,
        );
    }
}

pub trait ProviderRegistriesBuilderExt {
    fn register_plugin_sets(
        self,
        plugins: Vec<Arc<dyn Plugin>>,
        provider_plugins: Vec<Arc<dyn ProviderPlugin>>,
    ) -> Result<(PluginDriver, ProviderPluginDriver, FrozenRegistries)>;

    fn register_plugin_sets_with_context(
        self,
        plugins: Vec<Arc<dyn Plugin>>,
        provider_plugins: Vec<Arc<dyn ProviderPlugin>>,
        context_epoch: PluginContextEpoch,
    ) -> Result<(PluginDriver, ProviderPluginDriver, FrozenRegistries)>;
}

impl ProviderRegistriesBuilderExt for RegistriesBuilder {
    fn register_plugin_sets(
        self,
        plugins: Vec<Arc<dyn Plugin>>,
        provider_plugins: Vec<Arc<dyn ProviderPlugin>>,
    ) -> Result<(PluginDriver, ProviderPluginDriver, FrozenRegistries)> {
        self.register_plugin_sets_with_context(
            plugins,
            provider_plugins,
            PluginContextEpoch::unavailable(),
        )
    }

    fn register_plugin_sets_with_context(
        mut self,
        plugins: Vec<Arc<dyn Plugin>>,
        provider_plugins: Vec<Arc<dyn ProviderPlugin>>,
        context_epoch: PluginContextEpoch,
    ) -> Result<(PluginDriver, ProviderPluginDriver, FrozenRegistries)> {
        let plugin_driver = PluginDriver::new_with_context(plugins, context_epoch.clone())?;
        plugin_driver.register_all(&mut self)?;
        let provider_plugin_driver =
            ProviderPluginDriver::new_with_context(provider_plugins, context_epoch)?;
        let mut catalog = ModelCatalogBuilder::new();
        provider_plugin_driver.register_all(&mut catalog)?;
        catalog.install_into(&mut self);
        Ok((plugin_driver, provider_plugin_driver, self.freeze()))
    }
}

pub trait ProviderFrozenRegistriesExt {
    fn model_runtime(&self) -> &ModelRuntime;
    fn provider(&self, id: &ProviderId) -> Option<Arc<dyn Provider>>;
    fn provider_name(&self, id: &ProviderId) -> Option<String>;
    fn has_providers(&self) -> bool;
    fn model(&self, provider: &ProviderId, id: &ModelId) -> Option<&ModelSpec>;
    fn model_specs(&self) -> Vec<ModelSpec>;
    fn provider_owner(&self, id: &ProviderId) -> Option<&PluginId>;
    fn model_owner(&self, provider: &ProviderId, id: &ModelId) -> Option<&PluginId>;
}

impl ProviderFrozenRegistriesExt for FrozenRegistries {
    fn model_runtime(&self) -> &ModelRuntime {
        static EMPTY: OnceLock<ModelRuntime> = OnceLock::new();
        self.extension_ref_for_slot::<ModelRuntime>(MODEL_RUNTIME_SLOT)
            .unwrap_or_else(|| EMPTY.get_or_init(ModelRuntime::empty))
    }

    fn provider(&self, id: &ProviderId) -> Option<Arc<dyn Provider>> {
        self.model_runtime().provider(id)
    }

    fn provider_name(&self, id: &ProviderId) -> Option<String> {
        self.model_runtime().provider_name(id)
    }

    fn has_providers(&self) -> bool {
        self.model_runtime().has_providers()
    }

    fn model(&self, provider: &ProviderId, id: &ModelId) -> Option<&ModelSpec> {
        self.model_runtime().model(provider, id)
    }

    fn model_specs(&self) -> Vec<ModelSpec> {
        self.model_runtime().models()
    }

    fn provider_owner(&self, id: &ProviderId) -> Option<&PluginId> {
        self.model_runtime().provider_owner(id)
    }

    fn model_owner(&self, provider: &ProviderId, id: &ModelId) -> Option<&PluginId> {
        self.model_runtime().model_owner(provider, id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderStatus {
    pub provider: ProviderId,
    pub availability: ProviderAvailability,
}

type ProviderModelsMap = HashMap<ProviderId, HashMap<ModelId, (PluginId, Arc<ModelSpec>)>>;
type TypedProviderModelsMap =
    HashMap<ProviderId, HashMap<ModelId, (PluginId, Arc<crate::AnyModelSpec>)>>;
type TypedModelsMap = HashMap<crate::ModelType, TypedProviderModelsMap>;

/// Read-only provider and model snapshot for one runtime generation.
#[derive(Clone)]
pub struct ModelRuntime {
    providers: HashMap<ProviderId, (PluginId, Arc<dyn Provider>)>,
    models: ProviderModelsMap,
    typed_models: TypedModelsMap,
    provider_order: Vec<ProviderId>,
    model_order: Vec<ModelKey>,
    typed_model_order: Vec<(crate::ModelType, ProviderId, ModelId)>,
}

impl ModelRuntime {
    pub fn empty() -> Self {
        Self::new(
            HashMap::new(),
            HashMap::new(),
            HashMap::new(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
    }

    pub(crate) fn new(
        providers: HashMap<ProviderId, (PluginId, Arc<dyn Provider>)>,
        models: HashMap<ModelKey, (PluginId, Arc<ModelSpec>)>,
        typed_models: HashMap<
            (crate::ModelType, ProviderId, ModelId),
            (PluginId, Arc<crate::AnyModelSpec>),
        >,
        provider_order: Vec<ProviderId>,
        model_order: Vec<ModelKey>,
        typed_model_order: Vec<(crate::ModelType, ProviderId, ModelId)>,
    ) -> Self {
        let mut models_by_provider: ProviderModelsMap = HashMap::with_capacity(providers.len());
        for ((provider, id), entry) in models {
            models_by_provider
                .entry(provider)
                .or_default()
                .insert(id, entry);
        }
        let mut typed_by_kind: TypedModelsMap = HashMap::new();
        for ((kind, provider, id), entry) in typed_models {
            typed_by_kind
                .entry(kind)
                .or_default()
                .entry(provider)
                .or_default()
                .insert(id, entry);
        }
        Self {
            providers,
            models: models_by_provider,
            typed_models: typed_by_kind,
            provider_order,
            model_order,
            typed_model_order,
        }
    }

    pub fn provider_ids(&self) -> &[ProviderId] {
        &self.provider_order
    }

    pub fn provider(&self, id: &ProviderId) -> Option<Arc<dyn Provider>> {
        self.providers
            .get(id)
            .map(|(_, provider)| Arc::clone(provider))
    }

    pub fn provider_name(&self, id: &ProviderId) -> Option<String> {
        self.providers.get(id).map(|(_, provider)| provider.name())
    }

    pub fn has_providers(&self) -> bool {
        !self.providers.is_empty()
    }

    pub fn provider_owner(&self, id: &ProviderId) -> Option<&PluginId> {
        self.providers.get(id).map(|(owner, _)| owner)
    }

    pub fn model(&self, provider: &ProviderId, id: &ModelId) -> Option<&ModelSpec> {
        self.models
            .get(provider)?
            .get(id)
            .map(|(_, model)| model.as_ref())
    }

    pub fn model_owner(&self, provider: &ProviderId, id: &ModelId) -> Option<&PluginId> {
        self.models.get(provider)?.get(id).map(|(owner, _)| owner)
    }

    pub fn models(&self) -> Vec<ModelSpec> {
        let mut models = self
            .models
            .values()
            .flat_map(|by_id| by_id.values())
            .map(|(_, model)| (**model).clone())
            .collect::<Vec<_>>();
        models.sort_by(|left, right| {
            left.provider
                .cmp(&right.provider)
                .then_with(|| left.id.cmp(&right.id))
        });
        models
    }

    pub fn available_model_refs(&self) -> Vec<&ModelSpec> {
        let mut models = Vec::new();
        for (provider_id, by_id) in &self.models {
            let Some((_, provider)) = self.providers.get(provider_id) else {
                continue;
            };
            if !provider.availability().is_available() {
                continue;
            }
            for (_, model) in by_id.values() {
                if provider.chat_model_availability(model).is_available() {
                    models.push(model.as_ref());
                }
            }
        }
        models.sort_by(|left, right| {
            left.provider
                .cmp(&right.provider)
                .then_with(|| left.id.cmp(&right.id))
        });
        models
    }

    pub fn available_models(&self) -> Vec<ModelSpec> {
        self.available_model_refs().into_iter().cloned().collect()
    }

    pub fn model_of_type(
        &self,
        model_type: crate::ModelType,
        provider: &ProviderId,
        id: &ModelId,
    ) -> Option<crate::AnyModelSpec> {
        if model_type == crate::ModelType::Chat {
            return self
                .model(provider, id)
                .cloned()
                .map(crate::AnyModelSpec::Chat);
        }
        self.typed_models
            .get(&model_type)?
            .get(provider)?
            .get(id)
            .map(|(_, model)| (**model).clone())
    }

    pub fn models_of_type(
        &self,
        model_type: crate::ModelType,
        provider: Option<&ProviderId>,
    ) -> Vec<crate::AnyModelSpec> {
        self.provider_order
            .iter()
            .filter(|candidate| provider.is_none_or(|provider| *candidate == provider))
            .flat_map(|provider| {
                if model_type == crate::ModelType::Chat {
                    let Some(by_id) = self.models.get(provider) else {
                        return Vec::new();
                    };
                    self.model_order
                        .iter()
                        .filter(|(candidate, _)| candidate == provider)
                        .filter_map(|(_, id)| {
                            by_id
                                .get(id)
                                .map(|(_, model)| crate::AnyModelSpec::Chat((**model).clone()))
                        })
                        .collect::<Vec<_>>()
                } else {
                    let Some(by_id) = self
                        .typed_models
                        .get(&model_type)
                        .and_then(|by_provider| by_provider.get(provider))
                    else {
                        return Vec::new();
                    };
                    self.typed_model_order
                        .iter()
                        .filter(|(kind, candidate, _)| *kind == model_type && candidate == provider)
                        .filter_map(|(_, _, id)| by_id.get(id).map(|(_, model)| (**model).clone()))
                        .collect()
                }
            })
            .collect()
    }

    pub fn available_models_of_type(
        &self,
        model_type: crate::ModelType,
        provider: Option<&ProviderId>,
    ) -> Vec<crate::AnyModelSpec> {
        let mut results = Vec::new();
        for candidate in self
            .provider_order
            .iter()
            .filter(|candidate| provider.is_none_or(|provider| *candidate == provider))
        {
            let Some((_, implementation)) = self.providers.get(candidate) else {
                continue;
            };
            if model_type == crate::ModelType::Chat {
                let Some(by_id) = self.models.get(candidate) else {
                    continue;
                };
                for (provider_key, id) in &self.model_order {
                    if provider_key != candidate {
                        continue;
                    }
                    if let Some((_, model)) = by_id.get(id)
                        && implementation.chat_model_availability(model).is_available()
                    {
                        results.push(crate::AnyModelSpec::Chat((**model).clone()));
                    }
                }
            } else {
                let Some(by_id) = self
                    .typed_models
                    .get(&model_type)
                    .and_then(|by_provider| by_provider.get(candidate))
                else {
                    continue;
                };
                for (kind, provider_key, id) in &self.typed_model_order {
                    if *kind != model_type || provider_key != candidate {
                        continue;
                    }
                    if let Some((_, model)) = by_id.get(id)
                        && implementation.model_availability(model).is_available()
                    {
                        results.push((**model).clone());
                    }
                }
            }
        }
        results
    }

    /// Authenticates providers once per query, then applies their filters to the
    /// canonical frozen catalog. Provider checks run concurrently, in registration
    /// order; a cancelled query drops every outstanding check.
    pub async fn query_available_models_of_type(
        &self,
        model_type: crate::ModelType,
        provider: Option<&ProviderId>,
        signal: crate::AbortSignal,
    ) -> std::result::Result<Vec<crate::AnyModelSpec>, crate::ProviderError> {
        if signal.is_aborted() {
            return Err(crate::ProviderError::Aborted);
        }
        let checks = self
            .provider_order
            .iter()
            .filter(|id| provider.is_none_or(|selected| *id == selected))
            .filter_map(|id| {
                self.providers
                    .get(id)
                    .map(|(_, implementation)| (id, implementation))
            })
            .map(|(id, implementation)| {
                let signal = signal.clone();
                async move {
                    // Authentication precedes the requested type filter, as in Pi.
                    let models = [
                        crate::ModelType::Chat,
                        crate::ModelType::Classifier,
                        crate::ModelType::Image,
                    ]
                    .into_iter()
                    .flat_map(|kind| self.models_of_type(kind, Some(id)))
                    .collect();
                    let available = implementation
                        .filter_available_models(models, signal)
                        .await?;
                    let identities = available
                        .into_iter()
                        .map(|model| {
                            (
                                model.model_type(),
                                model.provider().clone(),
                                model.id().clone(),
                            )
                        })
                        .collect::<std::collections::HashSet<_>>();
                    Ok::<_, crate::ProviderError>(
                        self.models_of_type(model_type, Some(id))
                            .into_iter()
                            .filter(|model| {
                                identities.contains(&(
                                    model_type,
                                    model.provider().clone(),
                                    model.id().clone(),
                                ))
                            })
                            .collect::<Vec<_>>(),
                    )
                }
            });
        match futures::future::select(
            Box::pin(signal.wait()),
            Box::pin(futures::future::try_join_all(checks)),
        )
        .await
        {
            futures::future::Either::Left(_) => Err(crate::ProviderError::Aborted),
            futures::future::Either::Right((result, _)) => {
                Ok(result?.into_iter().flatten().collect())
            }
        }
    }

    pub fn resolve_available_reference(
        &self,
        current_provider: &ProviderId,
        reference: &str,
    ) -> Option<ModelSpec> {
        let model = self.resolve_reference(current_provider, reference)?;
        self.model_is_available(&model).then_some(model)
    }

    fn model_is_available(&self, model: &ModelSpec) -> bool {
        self.providers
            .get(&model.provider)
            .is_some_and(|(_, provider)| {
                provider.availability().is_available()
                    && provider.chat_model_availability(model).is_available()
            })
    }

    pub fn provider_statuses(&self) -> Vec<ProviderStatus> {
        let mut statuses = self
            .providers
            .iter()
            .map(|(provider, (_, implementation))| ProviderStatus {
                provider: provider.clone(),
                availability: implementation.availability(),
            })
            .collect::<Vec<_>>();
        statuses.sort_by(|left, right| left.provider.cmp(&right.provider));
        statuses
    }

    /// Resolves an id, `provider/id`, or unique display name against this
    /// immutable snapshot. The current provider wins when model ids contain
    /// slashes of their own.
    pub fn resolve_reference(
        &self,
        current_provider: &ProviderId,
        reference: &str,
    ) -> Option<ModelSpec> {
        let direct = ModelId::new(reference);
        if let Some(model) = self.model(current_provider, &direct) {
            return Some(model.clone());
        }
        if let Some((provider, id)) = reference.split_once('/') {
            let provider = ProviderId::new(provider);
            let id = ModelId::new(id);
            if let Some(model) = self.model(&provider, &id) {
                return Some(model.clone());
            }
        }
        let mut matches = self
            .models
            .values()
            .flat_map(|by_id| by_id.values())
            .map(|(_, model)| model.as_ref())
            .filter(|model| model.id.as_str() == reference || model.name == reference);
        let first = matches.next()?.clone();
        matches.next().is_none().then_some(first)
    }
}
