//! Generation-local runtime state maintained directly by [`crate::StarlinePlugin`]'s
//! `Plugin` lifecycle hooks (zero Ratatui dependencies).

#[cfg(feature = "ratatui")]
mod pickers;
mod snapshot;
#[cfg(test)]
pub(crate) mod test_support;

#[cfg(feature = "ratatui")]
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use pi_contract::{ContextUsage, ModelsContext, SessionContext};
use pi_core::{ContextBudget, Message, ModelSpec, ThinkingLevel};

use crate::config::StarlineConfig;
use crate::context_breakdown::{
    LiveContextInputs, StarlineContextBreakdown, breakdown_from_budget, breakdown_from_live,
};
use crate::probes::ProbeManager;

#[cfg(feature = "ratatui")]
pub(crate) use pickers::{ModelPickerChoices, ThinkingPickerChoices};
pub(crate) use snapshot::now_epoch_ms;
pub use snapshot::{StarlineSessionSnapshot, TpsSample};

use snapshot::{add_usage_inplace, cache_hit_rate};

const MAX_TPS_SAMPLES: usize = 32;

#[derive(Default)]
struct BoundContexts {
    session: Option<SessionContext>,
    models: Option<ModelsContext>,
}

/// Thread-safe state shared between [`crate::StarlinePlugin`]'s `Plugin` hooks, `/starline`,
/// and (when `features = ["ratatui"]`) TUI widgets.
pub(crate) struct StarlineRuntimeState {
    /// Single source of truth for effective live configuration (copy-on-write `Arc`).
    config: RwLock<Arc<StarlineConfig>>,
    contexts: RwLock<BoundContexts>,
    /// Copy-on-write snapshot so render frames take a cheap `Arc::clone` without deep copies.
    snapshot: RwLock<Arc<StarlineSessionSnapshot>>,
    turn_output_tokens: AtomicU64,
    #[cfg(feature = "ratatui")]
    fast_git_branch: RwLock<(String, Option<String>)>,
    /// Revision-keyed cache avoiding per-frame context JSONL parsing and tool schema scanning.
    breakdown_cache: RwLock<Option<(u64, Option<Arc<StarlineContextBreakdown>>)>>,
    probes: Arc<ProbeManager>,
    revision: AtomicU64,
}

impl StarlineRuntimeState {
    pub(crate) fn new(initial_config: Arc<StarlineConfig>) -> Self {
        Self {
            config: RwLock::new(initial_config),
            contexts: RwLock::new(BoundContexts::default()),
            snapshot: RwLock::new(Arc::new(StarlineSessionSnapshot::default())),
            turn_output_tokens: AtomicU64::new(0),
            #[cfg(feature = "ratatui")]
            fast_git_branch: RwLock::new((String::new(), None)),
            breakdown_cache: RwLock::new(None),
            probes: ProbeManager::new(),
            revision: AtomicU64::new(1),
        }
    }

    pub(crate) fn config(&self) -> Arc<StarlineConfig> {
        Arc::clone(
            &self
                .config
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    pub(crate) fn set_config(&self, next: StarlineConfig) {
        *self
            .config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::new(next);
        self.bump();
    }

    pub(crate) fn with_config_mut(&self, f: impl FnOnce(&mut StarlineConfig)) {
        let mut guard = self
            .config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(Arc::make_mut(&mut guard));
        drop(guard);
        self.bump();
    }

    #[cfg(feature = "ratatui")]
    pub(crate) fn probes(&self) -> &Arc<ProbeManager> {
        &self.probes
    }

    #[cfg(feature = "ratatui")]
    pub(crate) fn revision(&self) -> u64 {
        self.revision
            .load(Ordering::Relaxed)
            .wrapping_add(self.probes.revision())
    }

    fn bump(&self) {
        self.revision.fetch_add(1, Ordering::Relaxed);
    }

    fn invalidate_breakdown_cache(&self) {
        *self
            .breakdown_cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    #[cfg(feature = "ratatui")]
    fn invalidate_fast_git_branch(&self) {
        let mut guard = self
            .fast_git_branch
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.0.clear();
        guard.1 = None;
    }

    fn mutate_snapshot(&self, f: impl FnOnce(&mut StarlineSessionSnapshot)) {
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        f(Arc::make_mut(&mut guard));
    }

    pub(crate) fn snapshot(&self) -> Arc<StarlineSessionSnapshot> {
        Arc::clone(
            &self
                .snapshot
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    fn bound_contexts(&self) -> (Option<SessionContext>, Option<ModelsContext>) {
        let guard = self
            .contexts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (guard.session.clone(), guard.models.clone())
    }

    /// Reads live `(steering, follow_up)` queued messages directly from the bound `SessionContext`.
    #[cfg(feature = "ratatui")]
    pub(crate) fn pending_messages(&self) -> (Vec<String>, Vec<String>) {
        let session = self
            .contexts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .session
            .clone();
        session
            .and_then(|ctx| ctx.pending_messages().ok())
            .unwrap_or_default()
    }

    fn context_budget(session: Option<&SessionContext>) -> Option<ContextBudget> {
        session.and_then(|ctx| ctx.context_budget().ok().flatten())
    }

    /// Computes (or serves from the revision-keyed cache) a complete per-module context
    /// breakdown for both TUI rendering and headless/programmable inspection.
    ///
    /// Uses Pi's latest request-time `ContextBudget` when present (reconciled against measured
    /// provider tokens), and falls back to live estimation from `SessionContext` (`system_prompt`,
    /// active tool schemas, `context_entries`) so the breakdown is available even before turn 1,
    /// after `/resume`, `/reload`, or compaction.
    pub(crate) fn context_breakdown(&self) -> Option<Arc<StarlineContextBreakdown>> {
        let rev = self.revision.load(Ordering::Relaxed);
        {
            let guard = self
                .breakdown_cache
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((cached_rev, cached)) = guard.as_ref()
                && *cached_rev == rev
            {
                return cached.clone();
            }
        }

        let computed = self.compute_context_breakdown().map(Arc::new);
        *self
            .breakdown_cache
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((rev, computed.clone()));
        computed
    }

    fn compute_context_breakdown(&self) -> Option<StarlineContextBreakdown> {
        let snap = self.snapshot();
        let (session_opt, models_opt) = self.bound_contexts();

        let live_usage = session_opt
            .as_ref()
            .and_then(|ctx| ctx.context_usage().ok().flatten());
        let measured_tokens = live_usage
            .as_ref()
            .and_then(|cu| cu.tokens)
            .filter(|&t| t > 0)
            .or_else(|| snap.context_tokens.filter(|&t| t > 0));
        let fallback_window = live_usage
            .as_ref()
            .map(|cu| cu.context_window)
            .filter(|&w| w > 0)
            .or_else(|| snap.context_window.filter(|&w| w > 0))
            .or_else(|| {
                models_opt
                    .as_ref()
                    .and_then(|m| m.current().ok().flatten())
                    .map(|m| m.context_window)
                    .filter(|&w| w > 0)
            });

        if let Some(budget) = Self::context_budget(session_opt.as_ref()) {
            return Some(breakdown_from_budget(
                &budget,
                measured_tokens,
                fallback_window,
            ));
        }

        if let Some(ctx) = session_opt {
            let system_prompt = ctx.system_prompt().unwrap_or_default();
            let all_tools = ctx.tools().unwrap_or_default();
            let active_tools = ctx.active_tools().unwrap_or_default();
            let context_entries = ctx.context_entries().unwrap_or_default();
            let breakdown = breakdown_from_live(LiveContextInputs {
                system_prompt: &system_prompt,
                all_tools: &all_tools,
                active_tools: &active_tools,
                context_entries: &context_entries,
                measured_tokens,
                context_window: fallback_window,
                reserve_tokens: 0,
            });
            if breakdown.total > 0 || breakdown.context_window.is_some() {
                return Some(breakdown);
            }
        }

        if measured_tokens.is_some() || fallback_window.is_some() {
            return Some(breakdown_from_live(LiveContextInputs {
                system_prompt: "",
                all_tools: &[],
                active_tools: &[],
                context_entries: &[],
                measured_tokens,
                context_window: fallback_window,
                reserve_tokens: 0,
            }));
        }

        None
    }

    /// Reads the selectable model choices for the Model pill popover (`scoped` first, else
    /// `available` capped at 8 with `more` overflow count, always including the active model).
    #[cfg(feature = "ratatui")]
    pub(crate) fn model_choices(&self) -> ModelPickerChoices {
        let snap = self.snapshot();
        let (_, models_opt) = self.bound_contexts();
        pickers::collect_model_choices(models_opt.as_ref(), &snap)
    }

    /// Reads the thinking levels supported by the active model for the Thinking pill popover.
    #[cfg(feature = "ratatui")]
    pub(crate) fn thinking_choices(&self) -> ThinkingPickerChoices {
        let snap = self.snapshot();
        let (_, models_opt) = self.bound_contexts();
        pickers::collect_thinking_choices(models_opt.as_ref(), &snap)
    }

    /// Fast, non-blocking `.git/HEAD` branch lookup cached per `cwd` for instant first-frame
    /// display before the async `git status` probe completes (and invalidated on session start,
    /// tool completion, and turn settle so branch switches stay visible even with git probes off).
    #[cfg(feature = "ratatui")]
    pub(crate) fn fast_git_branch(&self, cwd: &str) -> Option<String> {
        if cwd.trim().is_empty() {
            return None;
        }
        {
            let guard = self
                .fast_git_branch
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.0 == cwd {
                return guard.1.clone();
            }
        }
        let branch = pi_tui_kit::detect_git_branch(Path::new(cwd));
        let mut guard = self
            .fast_git_branch
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = (cwd.to_string(), branch.clone());
        branch
    }

    pub(crate) fn on_session_start(
        &self,
        session: SessionContext,
        models: ModelsContext,
        env_workspace_preset: Option<String>,
        git_probe_enabled: bool,
        runtime_probe_enabled: bool,
    ) {
        let model = models.current().ok().flatten();
        let thinking = models.thinking_level().ok().flatten();
        let session_name = session.name().ok().flatten();
        let header_workspace_preset = session
            .header()
            .ok()
            .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw.get()).ok())
            .and_then(|val| {
                val.get("pi-rs.workspace")
                    .and_then(|ws| ws.get("preset").or_else(|| ws.get("name")))
                    .and_then(serde_json::Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned)
            });
        let workspace_preset = env_workspace_preset.or(header_workspace_preset);
        let context_usage = session.context_usage().ok().flatten();
        let usage = session.usage().unwrap_or_default();
        let cwd = session
            .directory()
            .ok()
            .map(|p| p.display().to_string())
            .unwrap_or_default();

        {
            let mut ctxs = self
                .contexts
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ctxs.session = Some(session);
            ctxs.models = Some(models);
        }

        let latest_cache_hit_rate = cache_hit_rate(&usage);

        self.mutate_snapshot(|snap| {
            if let Some(m) = model {
                snap.provider = m.provider.to_string();
                snap.model = m.id.to_string();
                snap.context_window = Some(m.context_window);
            }
            if let Some(level) = thinking {
                snap.thinking = level.as_str().to_string();
            }
            snap.session_name = session_name;
            snap.workspace_preset = workspace_preset;
            snap.usage = usage;
            snap.latest_cache_hit_rate = latest_cache_hit_rate;
            if let Some(cu) = context_usage {
                snap.context_tokens = cu.tokens;
                if cu.context_window > 0 {
                    snap.context_window = Some(cu.context_window);
                }
            } else {
                snap.context_tokens = None;
            }
            snap.is_compacting = false;
            snap.working_started_at_ms = None;
        });
        self.turn_output_tokens.store(0, Ordering::Relaxed);
        #[cfg(feature = "ratatui")]
        self.invalidate_fast_git_branch();

        if !cwd.is_empty() {
            if git_probe_enabled {
                self.probes.maybe_refresh_git(&cwd, true);
            }
            if runtime_probe_enabled {
                self.probes.maybe_refresh_runtime(&cwd);
            }
        }
        self.bump();
    }

    pub(crate) fn on_model_select(&self, model: &ModelSpec, thinking: Option<ThinkingLevel>) {
        self.mutate_snapshot(|snap| {
            snap.provider = model.provider.to_string();
            snap.model = model.id.to_string();
            snap.context_window = Some(model.context_window);
            if let Some(level) = thinking {
                snap.thinking = level.as_str().to_string();
            }
        });
        self.bump();
    }

    pub(crate) fn on_thinking_select(&self, level: ThinkingLevel) {
        self.mutate_snapshot(|snap| {
            snap.thinking = level.as_str().to_string();
        });
        self.bump();
    }

    pub(crate) fn on_session_info_changed(&self, name: Option<String>) {
        self.mutate_snapshot(|snap| {
            snap.session_name = name;
        });
        self.bump();
    }

    pub(crate) fn on_compaction_start(&self) {
        self.mutate_snapshot(|snap| {
            snap.is_compacting = true;
        });
        self.bump();
    }

    pub(crate) fn on_compaction_end(&self, context_usage: Option<ContextUsage>) {
        let authoritative_usage = self.canonical_session_usage();
        self.mutate_snapshot(|snap| {
            snap.is_compacting = false;
            snap.context_tokens = context_usage.and_then(|cu| cu.tokens);
            if let Some(usage) = authoritative_usage {
                snap.usage = usage;
            }
        });
        self.bump();
    }

    pub(crate) fn on_compaction_failed(&self) {
        self.mutate_snapshot(|snap| {
            snap.is_compacting = false;
        });
        self.bump();
    }

    pub(crate) fn on_session_tree(&self, session: &SessionContext) {
        let context_usage = session.context_usage().ok().flatten();
        let usage = session.usage().unwrap_or_default();
        let latest_cache_hit_rate = cache_hit_rate(&usage);
        self.mutate_snapshot(|snap| {
            snap.usage = usage;
            snap.latest_cache_hit_rate = latest_cache_hit_rate;
            if let Some(cu) = context_usage {
                snap.context_tokens = cu.tokens;
                if cu.context_window > 0 {
                    snap.context_window = Some(cu.context_window);
                }
            } else {
                snap.context_tokens = None;
            }
        });
        self.bump();
    }

    pub(crate) fn on_session_shutdown(&self) {
        {
            let mut ctxs = self
                .contexts
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            ctxs.session = None;
            ctxs.models = None;
        }
        self.bump();
    }

    #[cfg(feature = "ratatui")]
    pub(crate) fn on_usage_recorded(&self, delta: &pi_core::Usage) {
        let authoritative_usage = self.canonical_session_usage();
        self.mutate_snapshot(|snap| {
            if let Some(usage) = authoritative_usage {
                snap.usage = usage;
            } else {
                add_usage_inplace(&mut snap.usage, delta);
            }
        });
        self.bump();
    }

    fn canonical_session_usage(&self) -> Option<pi_core::Usage> {
        let session = self
            .contexts
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .session
            .clone()?;
        session.usage().ok()
    }

    pub(crate) fn on_agent_start(&self, now_ms: i64) {
        self.mutate_snapshot(|snap| {
            snap.working_started_at_ms = Some(now_ms);
        });
        self.turn_output_tokens.store(0, Ordering::Relaxed);
        self.bump();
    }

    pub(crate) fn on_message_end(
        &self,
        message: &Message,
        context_usage: Option<ContextUsage>,
        now_ms: i64,
    ) {
        let Message::Assistant(assistant) = message else {
            if let Message::ToolResult(tool_result) = message
                && let Some(usage) = tool_result.usage.as_deref()
            {
                self.mutate_snapshot(|snap| {
                    add_usage_inplace(&mut snap.usage, usage);
                });
                self.bump();
            }
            self.invalidate_breakdown_cache();
            return;
        };
        let turn_tokens = self
            .turn_output_tokens
            .fetch_add(assistant.usage.output, Ordering::Relaxed)
            .saturating_add(assistant.usage.output);

        self.mutate_snapshot(|snap| {
            add_usage_inplace(&mut snap.usage, &assistant.usage);
            if let Some(rate) = cache_hit_rate(&assistant.usage) {
                snap.latest_cache_hit_rate = Some(rate);
            }
            if let Some(cu) = context_usage {
                snap.context_tokens = cu.tokens;
                if cu.context_window > 0 {
                    snap.context_window = Some(cu.context_window);
                }
            }
            if let Some(start) = snap.working_started_at_ms
                && turn_tokens > 0
            {
                let elapsed_ms = now_ms.saturating_sub(start).max(1) as u64;
                snap.last_tps = Some(turn_tokens as f64 / (elapsed_ms as f64 / 1000.0));
            }
        });
        self.bump();
    }

    pub(crate) fn on_tool_execution_end(&self, cwd: Option<&str>, git_probe_enabled: bool) {
        #[cfg(feature = "ratatui")]
        self.invalidate_fast_git_branch();
        self.invalidate_breakdown_cache();
        if git_probe_enabled && let Some(cwd) = cwd.filter(|c| !c.trim().is_empty()) {
            self.probes.maybe_refresh_git(cwd, false);
        }
    }

    pub(crate) fn on_agent_settled(
        &self,
        context_usage: Option<ContextUsage>,
        now_ms: i64,
        cwd: Option<&str>,
        git_probe_enabled: bool,
    ) {
        let turn_tokens = self.turn_output_tokens.swap(0, Ordering::Relaxed);
        let authoritative_usage = self.canonical_session_usage();
        self.mutate_snapshot(|snap| {
            if let Some(usage) = authoritative_usage {
                snap.usage = usage;
            }
            if let Some(cu) = context_usage {
                snap.context_tokens = cu.tokens;
                if cu.context_window > 0 {
                    snap.context_window = Some(cu.context_window);
                }
            }
            if let Some(start) = snap.working_started_at_ms.take() {
                let duration_ms = now_ms.saturating_sub(start).max(1) as u64;
                snap.last_turn_duration_ms = Some(duration_ms);
                if turn_tokens > 0 {
                    let tps = turn_tokens as f64 / (duration_ms as f64 / 1000.0);
                    let context_pct = snap.context_pct();
                    snap.last_tps = Some(tps);
                    snap.tps_samples.push(TpsSample {
                        timestamp_ms: now_ms,
                        output_tokens: turn_tokens,
                        duration_ms,
                        tps,
                        context_pct,
                    });
                    if snap.tps_samples.len() > MAX_TPS_SAMPLES {
                        let overflow = snap.tps_samples.len() - MAX_TPS_SAMPLES;
                        snap.tps_samples.drain(0..overflow);
                    }
                }
            }
        });
        #[cfg(feature = "ratatui")]
        self.invalidate_fast_git_branch();
        if git_probe_enabled && let Some(cwd) = cwd.filter(|c| !c.trim().is_empty()) {
            self.probes.maybe_refresh_git(cwd, false);
        }
        self.bump();
    }

    #[cfg(feature = "ratatui")]
    pub(crate) fn reset_turn_history(&self) {
        self.mutate_snapshot(|snap| {
            snap.working_started_at_ms = None;
            snap.last_turn_duration_ms = None;
            snap.last_tps = None;
            snap.tps_samples.clear();
        });
        self.turn_output_tokens.store(0, Ordering::Relaxed);
        self.bump();
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{FakeSessionData, FakeSessionHost, test_model};
    use super::*;

    #[test]
    fn context_breakdown_cache_reuses_arc_until_revision_bumps() {
        let state = StarlineRuntimeState::new(Arc::new(StarlineConfig::default()));
        let host = FakeSessionHost::new(FakeSessionData {
            current_model: Some(test_model("anthropic", "claude-sonnet-4", true, 200_000)),
            system_prompt: "You are a helpful coding assistant.".to_string(),
            ..Default::default()
        });
        host.bind_to(&state);

        let first = state.context_breakdown().expect("initial breakdown");
        let second = state.context_breakdown().expect("cached breakdown");
        assert!(
            Arc::ptr_eq(&first, &second),
            "repeated calls at same revision must reuse the cached Arc"
        );

        #[cfg(feature = "ratatui")]
        {
            // Probe revisions must not evict the context breakdown cache.
            state.probes().set_git_snapshot_for_test(None);
            let after_probe = state.context_breakdown().expect("still cached");
            assert!(Arc::ptr_eq(&first, &after_probe));
        }

        // Mutating session state bumps revision and recomputes.
        state.on_thinking_select(ThinkingLevel::High);
        let third = state.context_breakdown().expect("recomputed breakdown");
        assert!(!Arc::ptr_eq(&first, &third));
    }

    #[cfg(feature = "ratatui")]
    #[test]
    fn fast_git_branch_cache_invalidates_after_tool_execution_end() {
        let dir = tempfile::tempdir().unwrap();
        let git_dir = dir.path().join(".git");
        std::fs::create_dir_all(&git_dir).unwrap();
        std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/main\n").unwrap();
        let cwd = dir.path().display().to_string();

        let state = StarlineRuntimeState::new(Arc::new(StarlineConfig::default()));
        assert_eq!(state.fast_git_branch(&cwd).as_deref(), Some("main"));

        // Simulate a tool switching git branch while full git probes are disabled.
        std::fs::write(git_dir.join("HEAD"), "ref: refs/heads/feat/refactor\n").unwrap();
        // Before invalidation, cached value is returned.
        assert_eq!(state.fast_git_branch(&cwd).as_deref(), Some("main"));

        state.on_tool_execution_end(Some(&cwd), false);
        assert_eq!(
            state.fast_git_branch(&cwd).as_deref(),
            Some("feat/refactor")
        );
    }
}
