//! Thin [`DreamSessionHost`] implementation connecting `pi-coding`'s `ProductSessionFactory`,
//! `MultiSessionManager`, offline model catalog, and `BudgetService` to the domain-neutral
//! `pi-plugin-memory` three-phase Dreaming orchestrator.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use pi::MultiSessionManager;
use pi::session::{
    CreateSessionOptions, PiSession, PluginContextBinding, SessionGenerationOverlay,
};
use pi_core::ModelCost;
use pi_plugin::PresentationMode;
use pi_plugin_budget::{BudgetCheckRequest, BudgetService};
use pi_plugin_memory::{
    DreamExecutionHint, DreamHostFactory, DreamRunRequest, DreamService, DreamSessionHost,
    WikiDreamRunOutput, WikiMemoryError, WikiMemoryStore, load_wiki_memory_config,
};
use pi_settings::SettingsManager;
use pi_workspace::CreateSessionOptionsWorkspaceExt;
use serde_json::Value;

use crate::{Config, ProductSessionFactory, ProjectTrustService, load_offline_model_catalog};

/// Warning sink callback for optional Dreaming model-resolution diagnostics.
pub type DreamWarningSink = Arc<dyn Fn(&str) + Send + Sync>;

/// Connects `pi-coding` ephemeral session creation, offline model catalog lookup, and zero-HTTP
/// budget preflight checks to `pi-plugin-memory`'s [`DreamSessionHost`].
#[derive(Clone)]
pub struct CodingDreamSessionHost {
    agent_dir: PathBuf,
    model_catalog_config: Config,
    owner_manager: MultiSessionManager,
    budget_service: Arc<BudgetService>,
    default_provider: String,
    default_model: Option<String>,
    has_hashline: bool,
    warn_sink: Option<DreamWarningSink>,
}

impl CodingDreamSessionHost {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        agent_dir: PathBuf,
        model_catalog_config: Config,
        owner_manager: MultiSessionManager,
        budget_service: Arc<BudgetService>,
        default_provider: String,
        default_model: Option<String>,
        has_hashline: bool,
        warn_sink: Option<DreamWarningSink>,
    ) -> Self {
        Self {
            agent_dir,
            model_catalog_config,
            owner_manager,
            budget_service,
            default_provider,
            default_model,
            has_hashline,
            warn_sink,
        }
    }

    /// Constructs a standalone native-only [`CodingDreamSessionHost`] from `config` rooted at
    /// `store_dir` (used by interactive Coding `/dream`, Coding Auto-Dream, and offline `pi memory`).
    pub fn from_config(mut config: Config, store_dir: &Path) -> Result<Self, WikiMemoryError> {
        config.features.memory = false;
        fs::create_dir_all(&config.agent_dir)?;

        let settings = SettingsManager::new(&config.agent_dir);
        let initial_settings = settings.load(&config.settings_context(false));
        let has_hashline = config
            .effective_features(initial_settings.effective())
            .hashline;
        let default_trust = initial_settings.default_project_trust();
        let (project_trust, _trust_rx) = ProjectTrustService::new(
            &config.agent_dir,
            config.trust_override,
            false,
            default_trust,
        )
        .map_err(|err| WikiMemoryError::InvalidConfig(err.to_string()))?;

        let budget_service = BudgetService::from_agent_dir(&config.agent_dir);
        let mut owner_config = config.clone();
        owner_config.cwd = store_dir.to_path_buf();
        owner_config.workspace = None;
        owner_config.workspace_preset = None;
        owner_config.additional_dirs.clear();

        let factory = ProductSessionFactory::new(owner_config.clone(), project_trust, settings)
            .with_daemon_native_only(true)
            .with_budget_service(Arc::clone(&budget_service))
            .with_budget_origin_override("dream")
            .with_plugin_context(PresentationMode::Print, PluginContextBinding::new());
        let owner_manager = MultiSessionManager::new(factory);

        Ok(Self {
            agent_dir: config.agent_dir,
            default_provider: owner_config.provider.clone(),
            default_model: owner_config.model.clone(),
            model_catalog_config: owner_config,
            owner_manager,
            budget_service,
            has_hashline,
            warn_sink: None,
        })
    }
}

#[async_trait]
impl DreamSessionHost for CodingDreamSessionHost {
    fn has_hashline(&self) -> bool {
        self.has_hashline
    }

    fn preflight_budget_rejection(&self) -> Option<String> {
        let model_id = self.default_model.as_deref().unwrap_or("");
        let model_cost =
            lookup_preflight_model_cost(&self.agent_dir, &self.default_provider, model_id)?;
        let req = BudgetCheckRequest {
            provider_id: self.default_provider.clone(),
            model_id: model_id.to_owned(),
            model_cost: Some(model_cost),
        };
        self.budget_service
            .check_pre_flight(&req)
            .err()
            .map(|rej| rej.reason)
    }

    async fn create_ephemeral_session(
        &self,
        overlay: SessionGenerationOverlay,
        workspace_dir: &Path,
    ) -> Result<PiSession, WikiMemoryError> {
        let create_opts = CreateSessionOptions::ephemeral()
            .overlay(overlay)
            .with_cwd(workspace_dir)
            .map_err(|err| WikiMemoryError::InvalidConfig(err.to_string()))?;
        self.owner_manager
            .create_session(create_opts)
            .await
            .map_err(|err| WikiMemoryError::InvalidConfig(err.to_string()))
    }

    async fn close_session(&self, session: &PiSession) {
        let _ = self.owner_manager.close_session(session).await;
    }

    async fn apply_optional_model(
        &self,
        session: &PiSession,
        configured_model: &str,
        role_label: &str,
    ) {
        let raw = configured_model.trim();
        if raw.is_empty() {
            return;
        }
        let catalog = load_offline_model_catalog(&self.model_catalog_config);
        let matched = if let Some((prov, id)) = raw.split_once('/') {
            catalog
                .entries
                .iter()
                .find(|e| e.provider == prov && e.id == id)
        } else {
            catalog.entries.iter().find(|e| e.id == raw)
        };

        let Some(entry) = matched else {
            if let Some(ref sink) = self.warn_sink {
                sink(&format!(
                    "configured {role_label} model `{raw}` not found in offline catalog; falling back to default model"
                ));
            }
            return;
        };

        if let Err(err) = session
            .current()
            .set_model_with_hooks(entry.provider.clone().into(), entry.id.clone().into())
            .await
            && let Some(ref sink) = self.warn_sink
        {
            sink(&format!(
                "failed switching {role_label} session to `{}/{}`: {err}; using default model",
                entry.provider, entry.id
            ));
        }
    }
}

/// Lazy [`DreamHostFactory`] constructing a [`CodingDreamSessionHost`] on demand from a
/// session's live [`DreamExecutionHint`] (cwd, workspace preset, trust, provider/model).
#[derive(Clone)]
pub struct CodingDreamHostFactory {
    base_config: Config,
    project_trust: Option<ProjectTrustService>,
}

impl CodingDreamHostFactory {
    pub fn new(base_config: Config, project_trust: Option<ProjectTrustService>) -> Self {
        Self {
            base_config,
            project_trust,
        }
    }

    fn resolve_config(&self, hint: &DreamExecutionHint) -> Config {
        let mut cfg = self.base_config.clone();
        if let Some(ref cwd) = hint.cwd {
            cfg.cwd = cwd.clone();
        }
        if let Some(ref preset) = hint.workspace_preset {
            cfg.workspace_preset = Some(preset.clone());
        }
        if cfg.trust_override.is_none() {
            cfg.trust_override = hint.project_trusted.or_else(|| {
                self.project_trust.as_ref().map(|trust| {
                    matches!(
                        trust.evaluate_resource_access(&cfg.cwd),
                        Ok(crate::ProjectTrustEvaluation::Known(true))
                    )
                })
            });
        }
        if let Some(ref provider) = hint.active_provider
            && !provider.trim().is_empty()
        {
            cfg.provider = provider.clone();
        }
        if let Some(ref model) = hint.active_model
            && !model.trim().is_empty()
        {
            cfg.model = Some(model.clone());
        }
        cfg
    }
}

impl DreamHostFactory for CodingDreamHostFactory {
    fn build_session_host(
        &self,
        store_dir: &Path,
        hint: &DreamExecutionHint,
    ) -> Result<Arc<dyn DreamSessionHost>, WikiMemoryError> {
        let cfg = self.resolve_config(hint);
        Ok(Arc::new(CodingDreamSessionHost::from_config(
            cfg, store_dir,
        )?))
    }
}

/// Builds a domain-neutral [`DreamService`] backed by [`CodingDreamHostFactory`] for a Coding
/// host (`WikiMemoryPlugin`, CLI `pi memory`, Desktop, RPC, ACP, or SDK embedders).
pub fn build_coding_dream_service(
    config: Config,
    project_trust: Option<ProjectTrustService>,
    store: Arc<WikiMemoryStore>,
) -> Arc<DreamService> {
    let agent_dir = config.agent_dir.clone();
    let factory = Arc::new(CodingDreamHostFactory::new(config, project_trust));
    Arc::new(DreamService::new(agent_dir, store, factory))
}

/// Runs the three-phase Wiki Dreaming orchestrator directly via `pi-coding` and [`DreamService`]
/// without any dependency on `pi-daemon`.
pub async fn run_coding_wiki_dream(
    config: Config,
    req: DreamRunRequest,
    active_session_ids: BTreeSet<String>,
    now_ms: i64,
) -> Result<WikiDreamRunOutput, WikiMemoryError> {
    let agent_dir = config.agent_dir.clone();
    fs::create_dir_all(&agent_dir)?;

    let wiki_cfg = load_wiki_memory_config(&agent_dir, None)?;
    let wiki_store = Arc::new(WikiMemoryStore::open(wiki_cfg)?);
    let service = build_coding_dream_service(config, None, wiki_store);
    let outcome = service
        .run(
            req,
            &DreamExecutionHint::default(),
            &active_session_ids,
            false,
            now_ms,
        )
        .await?;
    Ok(outcome.output)
}

fn lookup_preflight_model_cost(
    agent_dir: &Path,
    provider_id: &str,
    model_id: &str,
) -> Option<ModelCost> {
    let raw = fs::read_to_string(agent_dir.join("models.json")).ok()?;
    let doc: Value = serde_json::from_str(&raw).ok()?;
    let models = doc
        .get("providers")?
        .get(provider_id)?
        .get("models")?
        .as_array()?;
    let model = models
        .iter()
        .find(|m| m.get("id").and_then(Value::as_str) == Some(model_id))?;
    let cost = model.get("cost")?;
    Some(ModelCost {
        input: cost.get("input").and_then(Value::as_f64).unwrap_or(0.0),
        output: cost.get("output").and_then(Value::as_f64).unwrap_or(0.0),
        cache_read: cost.get("cacheRead").and_then(Value::as_f64).unwrap_or(0.0),
        cache_write: cost
            .get("cacheWrite")
            .and_then(Value::as_f64)
            .unwrap_or(0.0),
        ..ModelCost::default()
    })
}
