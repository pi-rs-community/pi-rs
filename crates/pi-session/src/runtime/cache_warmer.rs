//! Prompt-cache warming policy and session-scoped refresh scheduler.
//!
//! Matches `legacy/pi/packages/ai/src/cache-warming.ts` and
//! `legacy/pi/packages/coding-agent/src/core/cache-warmer.ts`.

use pi_provider_core::ProviderFrozenRegistriesExt;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use pi_core::{
    AbortHandle, Environment, Message, ModelSpec, ProviderId, StreamEvent, ThinkingLevel, Usage,
};
use pi_provider_core::{
    CacheRetention, ProviderCallContext, ProviderRequest, next_provider_stream_event,
};

use super::Generation;

/// Streaming warming never continues past one hour after the real request that started it.
pub const CACHE_WARMING_MAX_AGE_MS: u64 = 60 * 60_000;

/// Idle warming uses a shorter 30-minute horizon because continuation probability decays with age.
pub const CACHE_WARMING_MAX_IDLE_AGE_MS: u64 = 30 * 60_000;

/// A refresh is sent only when expected savings are at least $0.05.
pub const CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS: f64 = 0.05;

/// Estimated continuation probability between runs while idle (measured in legacy Pi).
pub const CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY: f64 = 0.15;

/// Prompt-cache warming operating mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CacheWarmingMode {
    /// Never send background cache-warming requests.
    #[default]
    Off,
    /// Warm only while an agent run is active (for example during long tool execution).
    Streaming,
    /// Warm during active runs and for up to 30 minutes while idle between runs.
    Idle,
}

impl CacheWarmingMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Streaming => "streaming",
            Self::Idle => "idle",
        }
    }
}

/// Phase of a warm run: `"streaming"` while the agent run is active, `"idle"` after settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheWarmingPhase {
    Streaming,
    Idle,
}

/// Whether a scheduled refresh should be dispatched (`Warm`) or stopped (`Stop`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheWarmingAction {
    Warm,
    Stop,
}

impl CacheWarmingAction {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Warm => "warm",
            Self::Stop => "stop",
        }
    }
}

/// Inputs and outcome of one warm-or-stop economics decision.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheWarmingDecision {
    pub phase: CacheWarmingPhase,
    /// Price of this refresh: a cache read of the prompt plus one output token.
    pub warm_cost: f64,
    /// Extra price of the next real request if the cache entry is lost.
    pub miss_cost: f64,
    /// Estimated probability that a real request arrives before the refreshed entry expires.
    pub continuation_probability: f64,
    /// `continuation_probability * miss_cost - warm_cost`.
    pub expected_savings: f64,
    /// False when prompt size or model pricing is unknown.
    pub economics_available: bool,
    /// `Warm` when `expected_savings >= CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS`.
    pub action: CacheWarmingAction,
}

/// Live state of the session's `CacheWarmer`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheWarmingState {
    Inactive,
    Scheduled,
    Refreshing,
}

/// Observable status for `/session` and diagnostics.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheWarmingStatus {
    pub state: CacheWarmingState,
    pub reason: Option<String>,
    pub next_warm_at_ms: Option<i64>,
    pub decision: Option<CacheWarmingDecision>,
}

impl CacheWarmingStatus {
    fn inactive(reason: impl Into<String>, decision: Option<CacheWarmingDecision>) -> Self {
        Self {
            state: CacheWarmingState::Inactive,
            reason: Some(reason.into()),
            next_warm_at_ms: None,
            decision,
        }
    }
}

/// Refresh at 90% of the TTL while preserving at least 10 seconds of expiry margin.
pub fn get_cache_warming_delay_ms(ttl_ms: u64) -> Option<u64> {
    if ttl_ms <= 10_000 {
        return None;
    }
    let ninety_percent = (ttl_ms as f64 * 0.9).floor() as u64;
    Some(ninety_percent.min(ttl_ms - 10_000).max(1))
}

fn lookup_env_cache_retention(env: Option<&Environment>) -> Option<String> {
    let env = env?;
    for key in ["providerEnv", "env"] {
        if let Ok(Some(map)) = env.metadata::<BTreeMap<String, String>>(key)
            && let Some(value) = map.get("PI_CACHE_RETENTION").filter(|v| !v.is_empty())
        {
            return Some(value.clone());
        }
    }
    if let Ok(Some(value)) = env.metadata::<String>("PI_CACHE_RETENTION")
        && !value.is_empty()
    {
        return Some(value);
    }
    None
}

/// Lifetime of the prompt cache entry written by a request, from `model.prompt_cache`
/// for the active retention tier (`"short"` / `"long"`). Returns `None` when caching
/// is disabled or the model declares no lifetime for that tier.
pub fn get_prompt_cache_ttl_ms(
    model: &ModelSpec,
    explicit_retention: Option<CacheRetention>,
    env: Option<&Environment>,
) -> Option<u64> {
    if !model.supports_prompt_cache_warming() {
        return None;
    }
    let retention = match explicit_retention {
        Some(retention) => retention,
        None => match lookup_env_cache_retention(env).as_deref() {
            Some("none") => CacheRetention::None,
            Some("long") => CacheRetention::Long,
            _ => CacheRetention::Short,
        },
    };
    let seconds = match retention {
        CacheRetention::None => return None,
        CacheRetention::Short => model.prompt_cache.as_deref()?.short?,
        CacheRetention::Long => model.prompt_cache.as_deref()?.long?,
    };
    if !seconds.is_finite() || seconds <= 0.0 {
        return None;
    }
    Some((seconds * 1000.0).round() as u64)
}

/// Whether replaying a request with a one-token output cap leaves its prompt-cache
/// entry untouched.
pub fn is_cache_warming_replayable(model: &ModelSpec, thinking_level: ThinkingLevel) -> bool {
    model.is_prompt_cache_warming_replayable(thinking_level)
}

/// Evaluates whether refreshing a `prompt_tokens`-sized cache entry pays for itself.
pub fn evaluate_cache_warming(
    model: &ModelSpec,
    prompt_tokens: u64,
    phase: CacheWarmingPhase,
) -> CacheWarmingDecision {
    let price = |input: u64, output: u64, cache_read: u64, cache_write: u64| -> f64 {
        let usage = Usage {
            input,
            output,
            cache_read,
            cache_write,
            total_tokens: input
                .saturating_add(output)
                .saturating_add(cache_read)
                .saturating_add(cache_write),
            ..Usage::default()
        };
        model.cost.calculate(&usage).total
    };
    let cache_hit_cost = price(0, 0, prompt_tokens, 0);
    let cache_miss_cost = if model.cost.cache_write > 0.0 {
        price(0, 0, 0, prompt_tokens)
    } else {
        price(prompt_tokens, 0, 0, 0)
    };
    let warm_cost = price(0, 1, prompt_tokens, 0);
    let miss_cost = (cache_miss_cost - cache_hit_cost).max(0.0);
    let continuation_probability = match phase {
        CacheWarmingPhase::Idle => CACHE_WARMING_IDLE_CONTINUATION_PROBABILITY,
        CacheWarmingPhase::Streaming => 1.0,
    };
    let economics_available = prompt_tokens > 0 && (cache_hit_cost > 0.0 || cache_miss_cost > 0.0);
    let expected_savings = continuation_probability * miss_cost - warm_cost;
    let action =
        if economics_available && expected_savings >= CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS {
            CacheWarmingAction::Warm
        } else {
            CacheWarmingAction::Stop
        };
    CacheWarmingDecision {
        phase,
        warm_cost,
        miss_cost,
        continuation_probability,
        expected_savings,
        economics_available,
        action,
    }
}

fn format_dollars(value: f64) -> String {
    if value < 0.0 {
        format!("-${:.3}", value.abs())
    } else {
        format!("${value:.3}")
    }
}

fn format_cache_warming_economics(decision: &CacheWarmingDecision) -> String {
    if !decision.economics_available {
        return "cache economics unavailable".to_string();
    }
    let probability = (decision.continuation_probability * 100.0).round() as u64;
    let probability_text = match decision.phase {
        CacheWarmingPhase::Streaming => {
            format!("{probability}% continuation probability while agent is running")
        }
        CacheWarmingPhase::Idle => format!("{probability}% continuation probability"),
    };
    let comparison = match decision.action {
        CacheWarmingAction::Warm => ">=",
        CacheWarmingAction::Stop => "<",
    };
    format!(
        "{probability_text}, expected savings {} {comparison} ${:.3}",
        format_dollars(decision.expected_savings),
        CACHE_WARMING_MINIMUM_EXPECTED_SAVINGS
    )
}

fn format_decision_time(next_warm_at_ms: Option<i64>, now_ms: i64) -> String {
    let Some(next_warm_at_ms) = next_warm_at_ms else {
        return "Decision now".to_string();
    };
    if next_warm_at_ms <= now_ms {
        return "Decision now".to_string();
    }
    let remaining_ms = (next_warm_at_ms - now_ms) as u64;
    let mut remaining_seconds = remaining_ms.div_ceil(1000);
    let hours = remaining_seconds / 3600;
    remaining_seconds %= 3600;
    let minutes = remaining_seconds / 60;
    let seconds = remaining_seconds % 60;
    let mut parts = Vec::new();
    if hours > 0 {
        parts.push(format!("{hours}h"));
    }
    if minutes > 0 {
        parts.push(format!("{minutes}m"));
    }
    if seconds > 0 || parts.is_empty() {
        parts.push(format!("{seconds}s"));
    }
    format!("Decision in {}", parts.join(" "))
}

/// One-line status summary for `/session`.
pub fn format_cache_warming_status(status: &CacheWarmingStatus, now_ms: i64) -> String {
    let Some(decision) = &status.decision else {
        return format!(
            "Inactive ({})",
            status.reason.as_deref().unwrap_or("unknown reason")
        );
    };
    if status.state == CacheWarmingState::Inactive && !decision.economics_available {
        return format!(
            "Inactive ({})",
            status.reason.as_deref().unwrap_or("unknown reason")
        );
    }
    let details = format!(
        "{} -> {}",
        format_cache_warming_economics(decision),
        decision.action.as_str()
    );
    match status.state {
        CacheWarmingState::Inactive => format!("Stopped ({details})"),
        CacheWarmingState::Refreshing => format!("Warming cache ({details})"),
        CacheWarmingState::Scheduled => {
            format!(
                "{} ({details})",
                format_decision_time(status.next_warm_at_ms, now_ms)
            )
        }
    }
}

/// One-line transcript notice for a completed cache-warm refresh cost.
pub fn format_cache_warming_usage(total_cost: f64, note: Option<&str>) -> String {
    let note_text = note.map(|n| format!(" ({n})")).unwrap_or_default();
    let formatted = format!("{total_cost:.6}");
    let trimmed = trim_trailing_cost_zeros(&formatted);
    format!("Cache warmed{note_text}: ${trimmed}")
}

fn trim_trailing_cost_zeros(formatted: &str) -> &str {
    let Some(dot) = formatted.find('.') else {
        return formatted;
    };
    let min_len = (dot + 4).min(formatted.len());
    let mut end = formatted.len();
    while end > min_len && formatted.as_bytes()[end - 1] == b'0' {
        end -= 1;
    }
    &formatted[..end]
}

struct ActiveWarmRun {
    seq: u64,
    provider_id: ProviderId,
    request: ProviderRequest,
    model_spec: ModelSpec,
    ttl_ms: u64,
    delay_ms: u64,
    started_at_ms: i64,
    next_warm_at_ms: i64,
    refresh_deadline_at_ms: i64,
    phase: CacheWarmingPhase,
    settled_leaf_id: Option<Option<String>>,
    refreshing: bool,
    abort: AbortHandle,
    task: Option<tokio::task::JoinHandle<()>>,
}

struct WarmerInner {
    mode: CacheWarmingMode,
    next_seq: u64,
    active: Option<ActiveWarmRun>,
    inactive: CacheWarmingStatus,
    #[cfg(test)]
    delay_override_ms: Option<u64>,
}

/// Session-scoped background prompt-cache warmer.
///
/// Re-sends the most recent provider request with `max_output_tokens = Some(1)`
/// and `disable_continuation = true` at 90% of the model's declared TTL whenever
/// expected savings exceed `$0.05`.
pub(crate) struct CacheWarmer {
    inner: Mutex<WarmerInner>,
}

impl CacheWarmer {
    pub(crate) fn new(mode: CacheWarmingMode) -> Self {
        let reason = if mode == CacheWarmingMode::Off {
            "cache warming disabled"
        } else {
            "waiting for first request"
        };
        Self {
            inner: Mutex::new(WarmerInner {
                mode,
                next_seq: 1,
                active: None,
                inactive: CacheWarmingStatus::inactive(reason, None),
                #[cfg(test)]
                delay_override_ms: None,
            }),
        }
    }

    pub(crate) fn mode(&self) -> CacheWarmingMode {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .mode
    }

    pub(crate) fn set_mode(&self, mode: CacheWarmingMode) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.mode = mode;
        if let Some(active) = &guard.active
            && let Some(reason) = mode_stop_reason(mode, active.phase)
        {
            stop_locked(&mut guard, reason, None);
        } else if guard.active.is_none() {
            guard.inactive = CacheWarmingStatus::inactive(
                if mode == CacheWarmingMode::Off {
                    "cache warming disabled"
                } else {
                    "waiting for first request"
                },
                None,
            );
        }
    }

    pub(crate) fn status(&self, generation: &Generation) -> CacheWarmingStatus {
        let guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.mode == CacheWarmingMode::Off {
            return CacheWarmingStatus::inactive("cache warming disabled", None);
        }
        let Some(run) = &guard.active else {
            return guard.inactive.clone();
        };
        if !is_run_current(generation, run) {
            return CacheWarmingStatus::inactive("conversation context changed", None);
        }
        let prompt_tokens = last_prompt_tokens(generation);
        let decision = evaluate_cache_warming(&run.model_spec, prompt_tokens, run.phase);
        if !decision.economics_available && !run.refreshing {
            return CacheWarmingStatus::inactive("cache economics unavailable", None);
        }
        CacheWarmingStatus {
            state: if run.refreshing {
                CacheWarmingState::Refreshing
            } else {
                CacheWarmingState::Scheduled
            },
            reason: None,
            next_warm_at_ms: Some(run.next_warm_at_ms),
            decision: Some(decision),
        }
    }

    /// Captures the latest outgoing provider request and arms a 90%-TTL refresh timer.
    pub(crate) fn start(
        &self,
        generation: &Arc<Generation>,
        provider_id: &ProviderId,
        request: &ProviderRequest,
    ) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        clear_active_locked(&mut guard);

        if guard.mode == CacheWarmingMode::Off {
            guard.inactive = CacheWarmingStatus::inactive("cache warming disabled", None);
            return;
        }
        let Some(model_spec) = request.model_spec.clone() else {
            guard.inactive = CacheWarmingStatus::inactive("cache lifetime unavailable", None);
            return;
        };
        if !is_cache_warming_replayable(&model_spec, request.thinking_level) {
            guard.inactive =
                CacheWarmingStatus::inactive("request cannot be replayed safely", None);
            return;
        }
        let env = generation.runtime().env();
        let Some(ttl_ms) = get_prompt_cache_ttl_ms(&model_spec, request.cache_retention, Some(env))
        else {
            let reason = if request.cache_retention == Some(CacheRetention::None) {
                "request disabled prompt caching"
            } else {
                "cache lifetime unavailable"
            };
            guard.inactive = CacheWarmingStatus::inactive(reason, None);
            return;
        };
        let Some(delay_ms) = get_cache_warming_delay_ms(ttl_ms) else {
            guard.inactive = CacheWarmingStatus::inactive("cache lifetime unavailable", None);
            return;
        };
        #[cfg(test)]
        let delay_ms = guard.delay_override_ms.unwrap_or(delay_ms);

        // Pre-evaluate expected savings before cloning `ProviderRequest` or spawning any timer task.
        let prompt_tokens = last_prompt_tokens(generation);
        if prompt_tokens > 0 {
            let decision =
                evaluate_cache_warming(&model_spec, prompt_tokens, CacheWarmingPhase::Streaming);
            if decision.economics_available && decision.action == CacheWarmingAction::Stop {
                guard.inactive = CacheWarmingStatus::inactive(
                    "expected savings below threshold",
                    Some(decision),
                );
                return;
            }
        }

        let seq = guard.next_seq;
        guard.next_seq = guard.next_seq.wrapping_add(1);
        let started_at_ms = crate::now_ms();
        let (abort, _) = AbortHandle::new();
        let run = ActiveWarmRun {
            seq,
            provider_id: provider_id.clone(),
            request: request.clone(),
            model_spec,
            ttl_ms,
            delay_ms,
            started_at_ms,
            next_warm_at_ms: 0,
            refresh_deadline_at_ms: 0,
            phase: CacheWarmingPhase::Streaming,
            settled_leaf_id: None,
            refreshing: false,
            abort,
            task: None,
        };
        guard.active = Some(run);
        schedule_locked(&mut guard, Arc::downgrade(generation), &generation.executor);
    }

    pub(crate) fn on_agent_settled(&self, generation: &Generation, leaf_id: Option<String>) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mode = guard.mode;
        let Some(run) = guard.active.as_mut() else {
            return;
        };
        if mode == CacheWarmingMode::Streaming {
            stop_locked(&mut guard, "agent run settled", None);
            return;
        }
        run.phase = CacheWarmingPhase::Idle;
        run.settled_leaf_id = Some(leaf_id);
        let prompt_tokens = last_prompt_tokens(generation);
        if prompt_tokens > 0 {
            let decision =
                evaluate_cache_warming(&run.model_spec, prompt_tokens, CacheWarmingPhase::Idle);
            if decision.economics_available && decision.action == CacheWarmingAction::Stop {
                stop_locked(
                    &mut guard,
                    "expected savings below threshold",
                    Some(decision),
                );
                return;
            }
        }
        let deadline = run
            .started_at_ms
            .saturating_add(CACHE_WARMING_MAX_IDLE_AGE_MS as i64);
        let now = crate::now_ms();
        if run.next_warm_at_ms > deadline || now >= deadline {
            stop_locked(&mut guard, "30-minute idle safety limit reached", None);
        }
    }

    pub(crate) fn cancel(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stop_locked(&mut guard, "inactive", None);
    }

    #[cfg(test)]
    pub(crate) fn set_delay_override_for_test(&self, delay_ms: Option<u64>) {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .delay_override_ms = delay_ms;
    }
}

impl Drop for CacheWarmer {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.inner.lock() {
            clear_active_locked(&mut guard);
        }
    }
}

fn mode_stop_reason(mode: CacheWarmingMode, phase: CacheWarmingPhase) -> Option<&'static str> {
    match (mode, phase) {
        (CacheWarmingMode::Off, _) => Some("cache warming disabled"),
        (CacheWarmingMode::Streaming, CacheWarmingPhase::Idle) => Some("agent run settled"),
        _ => None,
    }
}

fn clear_active_locked(guard: &mut WarmerInner) {
    if let Some(mut active) = guard.active.take() {
        active.abort.abort();
        if let Some(task) = active.task.take() {
            task.abort();
        }
    }
}

fn stop_locked(guard: &mut WarmerInner, reason: &str, decision: Option<CacheWarmingDecision>) {
    clear_active_locked(guard);
    guard.inactive = CacheWarmingStatus::inactive(reason, decision);
}

fn is_run_current(generation: &Generation, run: &ActiveWarmRun) -> bool {
    if generation.is_closed() {
        return false;
    }
    let state = generation.runtime().agent().state();
    if state.provider_id != run.provider_id
        || state.model_id != run.request.model
        || state.thinking_level != run.request.thinking_level
    {
        return false;
    }
    if let Some(expected_leaf) = &run.settled_leaf_id
        && &generation.log.leaf_id() != expected_leaf
    {
        return false;
    }
    true
}

fn last_prompt_tokens(generation: &Generation) -> u64 {
    let Ok(entries) = generation.log.branch_entries() else {
        return 0;
    };
    entries
        .iter()
        .rev()
        .find_map(|record| {
            let pi_session_core::SessionEntry::Message(entry) = record.entry.as_ref() else {
                return None;
            };
            let Some(Message::Assistant(message)) = entry.message.as_standard() else {
                return None;
            };
            Some(
                message
                    .usage
                    .input
                    .saturating_add(message.usage.cache_read)
                    .saturating_add(message.usage.cache_write),
            )
        })
        .unwrap_or(0)
}

fn schedule_locked(
    guard: &mut WarmerInner,
    weak_generation: Weak<Generation>,
    executor: &tokio::runtime::Handle,
) {
    let Some(run) = guard.active.as_mut() else {
        return;
    };
    let now = crate::now_ms();
    run.next_warm_at_ms = now.saturating_add(run.delay_ms as i64);
    let margin = run.ttl_ms.saturating_sub(run.delay_ms) / 2;
    run.refresh_deadline_at_ms = run.next_warm_at_ms.saturating_add(margin as i64);
    let max_age = match run.phase {
        CacheWarmingPhase::Idle => CACHE_WARMING_MAX_IDLE_AGE_MS,
        CacheWarmingPhase::Streaming => CACHE_WARMING_MAX_AGE_MS,
    };
    let deadline = run.started_at_ms.saturating_add(max_age as i64);
    if run.next_warm_at_ms > deadline || now >= deadline {
        let reason = match run.phase {
            CacheWarmingPhase::Idle => "30-minute idle safety limit reached",
            CacheWarmingPhase::Streaming => "one-hour safety limit reached",
        };
        stop_locked(guard, reason, None);
        return;
    }
    let sleep_ms = (run.next_warm_at_ms - now).max(0) as u64;
    let seq = run.seq;
    let (abort, signal) = AbortHandle::new();
    run.abort = abort;
    let task = executor.spawn(async move {
        tokio::select! {
            biased;
            () = signal.wait() => return,
            () = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {}
        }
        let Some(generation) = weak_generation.upgrade() else {
            return;
        };
        run_warm_refresh(generation, seq, signal).await;
    });
    run.task = Some(task);
}

async fn run_warm_refresh(generation: Arc<Generation>, seq: u64, signal: pi_core::AbortSignal) {
    let (provider_id, warm_request, model_spec, expected_savings) = {
        let mut guard = generation
            .cache_warmer
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mode = guard.mode;
        let Some(run) = guard.active.as_mut() else {
            return;
        };
        if run.seq != seq {
            return;
        }
        if let Some(reason) = mode_stop_reason(mode, run.phase) {
            stop_locked(&mut guard, reason, None);
            return;
        }
        if !is_run_current(&generation, run) {
            stop_locked(&mut guard, "conversation context changed", None);
            return;
        }
        if crate::now_ms() > run.refresh_deadline_at_ms {
            stop_locked(&mut guard, "cache refresh deadline missed", None);
            return;
        }
        let prompt_tokens = last_prompt_tokens(&generation);
        let decision = evaluate_cache_warming(&run.model_spec, prompt_tokens, run.phase);
        if decision.action == CacheWarmingAction::Stop {
            let reason = if decision.economics_available {
                "expected savings below threshold"
            } else {
                "cache economics unavailable"
            };
            stop_locked(&mut guard, reason, Some(decision));
            return;
        }
        run.refreshing = true;
        let mut req = run.request.clone();
        req.max_output_tokens = Some(1);
        req.deferred = false;
        (
            run.provider_id.clone(),
            req,
            run.model_spec.clone(),
            decision.expected_savings,
        )
    };

    let agent_runtime = generation.runtime().agent().runtime();
    let Some(provider) = agent_runtime.registries().provider(&provider_id) else {
        return;
    };
    let call_context = ProviderCallContext::new(
        agent_runtime.generation(),
        provider_id.clone(),
        warm_request.model.clone(),
        Arc::clone(agent_runtime.provider_plugins()),
    )
    .with_disable_continuation(true);

    let mut response_model: Option<String> = None;
    let mut final_usage: Option<Usage> = None;
    if let Ok(mut stream) = provider
        .stream(warm_request.clone(), call_context, signal.clone())
        .await
    {
        loop {
            let next = tokio::select! {
                biased;
                () = signal.wait() => None,
                item = next_provider_stream_event(&mut stream) => item,
            };
            match next {
                Some(Ok(StreamEvent::Metadata { patch })) => {
                    if let Some(model) = patch.response_model {
                        response_model = Some(model);
                    }
                }
                Some(Ok(StreamEvent::Done { usage, .. })) => {
                    final_usage = Some(*usage);
                    break;
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => {
                    break;
                }
            }
        }
    }

    let still_active = {
        let mut guard = generation
            .cache_warmer
            .inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(run) = guard.active.as_mut() else {
            return;
        };
        if run.seq != seq {
            return;
        }
        run.refreshing = false;
        is_run_current(&generation, run)
    };

    if still_active && let Some(mut usage) = final_usage {
        if usage.cost.total == 0.0 {
            usage.cost = model_spec.cost.calculate(&usage);
        }
        let served_model = response_model
            .as_deref()
            .unwrap_or(warm_request.model.as_str());
        if generation
            .record_cache_warm(
                provider_id.clone(),
                pi_core::ModelId::from(served_model),
                expected_savings,
                usage.clone(),
            )
            .await
            .is_ok()
        {
            generation.events.publish_cache_warmed(usage, None);
        }
    }

    let mut guard = generation
        .cache_warmer
        .inner
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if guard.active.as_ref().is_some_and(|run| run.seq == seq) {
        if let Some(reason) = mode_stop_reason(guard.mode, guard.active.as_ref().unwrap().phase) {
            stop_locked(&mut guard, reason, None);
        } else if !is_run_current(&generation, guard.active.as_ref().unwrap()) {
            stop_locked(&mut guard, "conversation context changed", None);
        } else {
            schedule_locked(
                &mut guard,
                Arc::downgrade(&generation),
                &generation.executor,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use pi_agent::PiRuntime;
    use pi_core::{
        AbortSignal, ModelCost, ModelId, ModelPromptCache, ModelSpec, PluginId, ProviderId,
        ResponseMetadata, StopReason, StreamEvent, ThinkingLevel, Usage, UsageCost,
    };
    use pi_plugin::ProviderError;
    use pi_provider_core::{
        Provider, ProviderAvailability, ProviderCallContext, ProviderPlugin,
        ProviderRegisterContext, ProviderRequest, ProviderStream, provider_stream_from_iter,
    };
    use serde_json::json;

    use super::*;
    use crate::{AgentSessionEvent, Session, SessionOptions};

    fn claude_spec(adaptive: bool) -> ModelSpec {
        let mut spec = ModelSpec::new(
            "anthropic",
            "claude-opus-4-6",
            "Claude Opus 4.6",
            "anthropic-messages",
        );
        spec.reasoning = true;
        spec.cost = ModelCost {
            input: 5.0,
            output: 25.0,
            cache_read: 0.5,
            cache_write: 6.25,
            image_output: None,
            tiers: Vec::new(),
        };
        spec.prompt_cache = Some(Box::new(ModelPromptCache {
            short: Some(300.0),
            long: Some(3600.0),
            budget_thinking_invalidates_replay: true,
        }));
        if adaptive {
            spec.compat = Some(Arc::from(
                serde_json::value::to_raw_value(&json!({"forceAdaptiveThinking": true})).unwrap(),
            ));
        }
        spec
    }

    #[test]
    fn delay_and_ttl_and_replayability_match_legacy_pi() {
        assert_eq!(get_cache_warming_delay_ms(10_000), None);
        assert_eq!(get_cache_warming_delay_ms(300_000), Some(270_000));
        assert_eq!(get_cache_warming_delay_ms(60_000), Some(50_000));
        assert_eq!(get_cache_warming_delay_ms(3_600_000), Some(3_240_000));

        let adaptive = claude_spec(true);
        let budgeted = claude_spec(false);
        assert_eq!(
            get_prompt_cache_ttl_ms(&adaptive, Some(CacheRetention::Short), None),
            Some(300_000)
        );
        assert_eq!(
            get_prompt_cache_ttl_ms(&adaptive, Some(CacheRetention::Long), None),
            Some(3_600_000)
        );
        assert_eq!(
            get_prompt_cache_ttl_ms(&adaptive, Some(CacheRetention::None), None),
            None
        );

        assert!(is_cache_warming_replayable(&adaptive, ThinkingLevel::High));
        assert!(!is_cache_warming_replayable(&budgeted, ThinkingLevel::High));
        assert!(is_cache_warming_replayable(&budgeted, ThinkingLevel::Off));
    }

    #[test]
    fn economics_requires_five_cent_expected_savings_and_formats_cleanly() {
        let model = claude_spec(true);
        // Small 5k prompt: missCost ~$0.029 -> Stop in both phases
        let small = evaluate_cache_warming(&model, 5_000, CacheWarmingPhase::Streaming);
        assert!(small.economics_available);
        assert_eq!(small.action, CacheWarmingAction::Stop);

        // Large 100k prompt:
        // cache_hit = $0.05, cache_miss = $0.625, miss_cost = $0.575, warm_cost = $0.050025
        // streaming: 1.0 * 0.575 - 0.050025 = $0.525 >= $0.05 -> Warm
        let large_streaming = evaluate_cache_warming(&model, 100_000, CacheWarmingPhase::Streaming);
        assert_eq!(large_streaming.action, CacheWarmingAction::Warm);
        // idle: 0.15 * 0.575 - 0.050025 = $0.036 < $0.05 -> Stop
        let large_idle = evaluate_cache_warming(&model, 100_000, CacheWarmingPhase::Idle);
        assert_eq!(large_idle.action, CacheWarmingAction::Stop);

        // Huge 200k prompt: idle 0.15 * 1.15 - 0.100025 = $0.0725 >= $0.05 -> Warm
        let huge_idle = evaluate_cache_warming(&model, 200_000, CacheWarmingPhase::Idle);
        assert_eq!(huge_idle.action, CacheWarmingAction::Warm);

        let status = CacheWarmingStatus {
            state: CacheWarmingState::Scheduled,
            reason: None,
            next_warm_at_ms: Some(1_065_000),
            decision: Some(huge_idle),
        };
        let rendered = format_cache_warming_status(&status, 1_000_000);
        assert!(rendered.contains("Decision in 1m 5s"), "{rendered}");
        assert!(rendered.contains("-> warm"), "{rendered}");
        assert_eq!(
            format_cache_warming_usage(0.050025, None),
            "Cache warmed: $0.050025"
        );
        assert_eq!(
            format_cache_warming_usage(0.05, None),
            "Cache warmed: $0.050"
        );
    }

    struct WarmingTestProvider {
        calls: Arc<AtomicUsize>,
        saw_warm_cap: Arc<std::sync::atomic::AtomicBool>,
        saw_disable_continuation: Arc<std::sync::atomic::AtomicBool>,
    }

    #[async_trait]
    impl Provider for WarmingTestProvider {
        fn id(&self) -> ProviderId {
            ProviderId::new("anthropic")
        }

        fn availability(&self) -> ProviderAvailability {
            ProviderAvailability::Available
        }

        async fn stream(
            &self,
            request: ProviderRequest,
            context: ProviderCallContext,
            _signal: AbortSignal,
        ) -> Result<ProviderStream, ProviderError> {
            let n = self.calls.fetch_add(1, Ordering::SeqCst);
            if n >= 1 {
                if request.max_output_tokens == Some(1) {
                    self.saw_warm_cap.store(true, Ordering::SeqCst);
                }
                if context.disable_continuation() {
                    self.saw_disable_continuation.store(true, Ordering::SeqCst);
                }
            }
            let usage = if n == 0 {
                Usage {
                    input: 0,
                    output: 10,
                    cache_read: 0,
                    cache_write: 200_000,
                    total_tokens: 200_010,
                    cost: UsageCost::default(),
                    ..Usage::default()
                }
            } else {
                Usage {
                    input: 0,
                    output: 1,
                    cache_read: 200_000,
                    cache_write: 0,
                    total_tokens: 200_001,
                    cost: UsageCost::default(),
                    ..Usage::default()
                }
            };
            let events = vec![
                Ok(StreamEvent::start(ResponseMetadata::new(
                    ProviderId::new("anthropic"),
                    request.model,
                    "anthropic-messages",
                    1,
                ))),
                Ok(StreamEvent::TextDelta {
                    content_index: 0,
                    delta: "ok".to_string(),
                }),
                Ok(StreamEvent::done(StopReason::Stop, usage)),
            ];
            Ok(provider_stream_from_iter(events))
        }
    }

    struct WarmingTestProviderPlugin(Arc<WarmingTestProvider>);

    #[pi_provider_core::provider_plugin]
    impl ProviderPlugin for WarmingTestProviderPlugin {
        fn id(&self) -> PluginId {
            PluginId::new("warming-test-provider")
        }

        fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_plugin::Result<()> {
            context.register_provider(Arc::clone(&self.0) as Arc<dyn Provider>)?;
            context.register_model(claude_spec(true))?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn idle_cache_warmer_replays_with_one_token_cap_and_records_cache_warm_usage() {
        let calls = Arc::new(AtomicUsize::new(0));
        let saw_warm_cap = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let saw_disable_continuation = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let provider = Arc::new(WarmingTestProvider {
            calls: Arc::clone(&calls),
            saw_warm_cap: Arc::clone(&saw_warm_cap),
            saw_disable_continuation: Arc::clone(&saw_disable_continuation),
        });
        let runtime = PiRuntime::builder()
            .provider(WarmingTestProviderPlugin(provider))
            .agent_options(pi_agent::AgentOptions {
                provider_id: ProviderId::new("anthropic"),
                model_id: ModelId::new("claude-opus-4-6"),
                ..pi_agent::AgentOptions::default()
            })
            .build()
            .unwrap();
        let options = SessionOptions::default().cache_warming(CacheWarmingMode::Idle);
        let session = Session::ephemeral(runtime, options).await.unwrap();
        session.set_cache_warming_delay_override_for_test(Some(30));

        let mut subscription = session.subscribe_run();
        session.prompt("Warm this 200k prompt").await.unwrap();

        let warmed = tokio::time::timeout(Duration::from_secs(2), async {
            while let Ok(ev) = subscription.events.recv().await {
                if let AgentSessionEvent::CacheWarmed { usage, .. } = ev.event {
                    return usage;
                }
            }
            panic!("event stream closed before CacheWarmed");
        })
        .await
        .expect("expected idle cache warm event");

        assert!(calls.load(Ordering::SeqCst) >= 2);
        assert!(saw_warm_cap.load(Ordering::SeqCst));
        assert!(saw_disable_continuation.load(Ordering::SeqCst));
        assert_eq!(warmed.cache_read, 200_000);
        assert!(warmed.cost.total > 0.0);

        let doc = session.history().load().unwrap();
        assert!(
            doc.records.iter().any(|record| {
                matches!(
                    record.record.as_ref(),
                    pi_session_core::LaneRecordEntry::CacheWarm { .. }
                        | pi_session_core::LaneRecordEntry::Usage(_)
                )
            }),
            "expected typed CacheWarm lane record persisted in session document"
        );
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn streaming_mode_stops_warming_when_agent_settles() {
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = Arc::new(WarmingTestProvider {
            calls: Arc::clone(&calls),
            saw_warm_cap: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            saw_disable_continuation: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        });
        let runtime = PiRuntime::builder()
            .provider(WarmingTestProviderPlugin(provider))
            .agent_options(pi_agent::AgentOptions {
                provider_id: ProviderId::new("anthropic"),
                model_id: ModelId::new("claude-opus-4-6"),
                ..pi_agent::AgentOptions::default()
            })
            .build()
            .unwrap();
        let options = SessionOptions::default().cache_warming(CacheWarmingMode::Streaming);
        let session = Session::ephemeral(runtime, options).await.unwrap();
        session.set_cache_warming_delay_override_for_test(Some(50));

        session.prompt("Run once and settle").await.unwrap();
        let status = session.cache_warming_status();
        assert_eq!(status.state, CacheWarmingState::Inactive);
        assert_eq!(status.reason.as_deref(), Some("agent run settled"));

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        session.close().await.unwrap();
    }

    #[tokio::test]
    async fn uneconomical_prompt_skips_timer_and_request_clone_before_scheduling() {
        struct TinyPromptProvider;
        #[async_trait]
        impl Provider for TinyPromptProvider {
            fn id(&self) -> ProviderId {
                ProviderId::new("anthropic")
            }
            fn availability(&self) -> ProviderAvailability {
                ProviderAvailability::Available
            }
            async fn stream(
                &self,
                request: ProviderRequest,
                _context: ProviderCallContext,
                _signal: AbortSignal,
            ) -> Result<ProviderStream, ProviderError> {
                let usage = Usage {
                    input: 500,
                    output: 10,
                    cache_read: 0,
                    cache_write: 0,
                    total_tokens: 510,
                    cost: UsageCost::default(),
                    ..Usage::default()
                };
                let events = vec![
                    Ok(StreamEvent::start(ResponseMetadata::new(
                        ProviderId::new("anthropic"),
                        request.model,
                        "anthropic-messages",
                        1,
                    ))),
                    Ok(StreamEvent::TextStart { content_index: 0 }),
                    Ok(StreamEvent::TextDelta {
                        content_index: 0,
                        delta: "short".to_string(),
                    }),
                    Ok(StreamEvent::TextEnd {
                        content_index: 0,
                        text_signature: None,
                    }),
                    Ok(StreamEvent::done(StopReason::Stop, usage)),
                ];
                Ok(provider_stream_from_iter(events))
            }
        }

        struct TinyPromptPlugin;
        #[pi_provider_core::provider_plugin]
        impl ProviderPlugin for TinyPromptPlugin {
            fn id(&self) -> PluginId {
                PluginId::new("tiny-prompt-provider")
            }
            fn register(&self, ctx: &mut ProviderRegisterContext<'_>) -> pi_plugin::Result<()> {
                ctx.register_provider(Arc::new(TinyPromptProvider))?;
                ctx.register_model(claude_spec(true))?;
                Ok(())
            }
        }

        let runtime = PiRuntime::builder()
            .provider(TinyPromptPlugin)
            .agent_options(pi_agent::AgentOptions {
                provider_id: ProviderId::new("anthropic"),
                model_id: ModelId::new("claude-opus-4-6"),
                ..pi_agent::AgentOptions::default()
            })
            .build()
            .unwrap();
        let session = Session::ephemeral(
            runtime,
            SessionOptions::default().cache_warming(CacheWarmingMode::Idle),
        )
        .await
        .unwrap();
        // Turn 1 records 500 prompt tokens; Turn 2 triggers CacheWarmer::start with 500 tokens
        // (well below the $0.05 minimum expected savings threshold).
        session.prompt("turn 1").await.unwrap();
        session.prompt("turn 2").await.unwrap();

        let status = session.cache_warming_status();
        assert_eq!(
            status.state,
            CacheWarmingState::Inactive,
            "CacheWarmer::start must pre-evaluate expected savings and skip timer/request clone when uneconomical, got {status:?}"
        );
        assert_eq!(
            status.decision.as_ref().map(|d| d.action),
            Some(CacheWarmingAction::Stop)
        );
        session.close().await.unwrap();
    }

    #[test]
    fn cache_warmer_ignores_ambient_env_and_uses_model_spec_capability_instead_of_vendor_api_name()
    {
        const CHILD_SENTINEL: &str = "PI_SESSION_CACHE_WARMER_NO_AMBIENT_ENV_CHILD";
        if std::env::var_os(CHILD_SENTINEL).is_some() {
            assert_eq!(
                std::env::var("PI_CACHE_RETENTION").as_deref(),
                Ok("none"),
                "child process must run with ambient PI_CACHE_RETENTION=none"
            );
            let mut model = ModelSpec::new(
                "custom-provider",
                "custom-model",
                "Custom Model",
                "custom-vendor-wire",
            );
            model.reasoning = true;
            model.prompt_cache = Some(Box::new(ModelPromptCache {
                short: Some(300.0),
                long: Some(3600.0),
                budget_thinking_invalidates_replay: true,
            }));

            assert!(
                model.supports_prompt_cache_warming(),
                "ModelSpec with positive prompt_cache must report supports_prompt_cache_warming()"
            );
            assert!(
                !is_cache_warming_replayable(&model, ThinkingLevel::High),
                "replayability must consult ModelSpec metadata instead of hardcoding model.api == anthropic-messages"
            );
            assert_eq!(
                get_prompt_cache_ttl_ms(&model, None, Some(&Environment::empty())),
                Some(300_000),
                "cache_warmer must ignore ambient std::env PI_CACHE_RETENTION=none when omitted from Environment"
            );
            let long_env = Environment::builder()
                .metadata("PI_CACHE_RETENTION", &"long")
                .unwrap()
                .build();
            assert_eq!(
                get_prompt_cache_ttl_ms(&model, None, Some(&long_env)),
                Some(3_600_000),
                "cache_warmer must honor Environment-supplied PI_CACHE_RETENTION"
            );
            return;
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("runtime::cache_warmer::tests::cache_warmer_ignores_ambient_env_and_uses_model_spec_capability_instead_of_vendor_api_name")
            .arg("--nocapture")
            .env(CHILD_SENTINEL, "1")
            .env("PI_CACHE_RETENTION", "none")
            .output()
            .expect("spawn child test");
        assert!(
            output.status.success(),
            "child test failed: stdout={}, stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
