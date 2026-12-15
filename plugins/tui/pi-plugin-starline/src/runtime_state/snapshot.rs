//! Immutable session/model/usage/throughput snapshot types tracked by `StarlinePlugin`.

use pi_core::Usage;

/// Throughput sample captured at the end of an assistant turn.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TpsSample {
    pub timestamp_ms: i64,
    pub output_tokens: u64,
    pub duration_ms: u64,
    pub tps: f64,
    pub context_pct: Option<f64>,
}

/// Immutable snapshot of session/model/usage/throughput state tracked by `StarlinePlugin`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct StarlineSessionSnapshot {
    pub provider: String,
    pub model: String,
    pub context_window: Option<u64>,
    pub thinking: String,
    pub session_name: Option<String>,
    pub workspace_preset: Option<String>,
    pub usage: Usage,
    pub latest_cache_hit_rate: Option<f64>,
    pub context_tokens: Option<u64>,
    pub is_compacting: bool,
    pub working_started_at_ms: Option<i64>,
    pub last_turn_duration_ms: Option<u64>,
    pub last_tps: Option<f64>,
    pub tps_samples: Vec<TpsSample>,
}

impl StarlineSessionSnapshot {
    pub fn average_tps(&self) -> Option<f64> {
        if self.tps_samples.is_empty() {
            return self.last_tps;
        }
        let sum: f64 = self.tps_samples.iter().map(|s| s.tps).sum();
        Some(sum / self.tps_samples.len() as f64)
    }

    pub fn context_pct(&self) -> Option<f64> {
        let tokens = self.context_tokens?;
        let window = self.context_window.filter(|&w| w > 0)?;
        Some((tokens as f64 / window as f64) * 100.0)
    }
}

pub(crate) fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn cache_hit_rate(usage: &Usage) -> Option<f64> {
    let prompt_tokens = usage.input + usage.cache_read + usage.cache_write;
    (prompt_tokens > 0).then(|| (usage.cache_read as f64 / prompt_tokens as f64) * 100.0)
}

fn add_opt_u64(acc: &mut Option<u64>, delta: Option<u64>) {
    if let Some(d) = delta {
        *acc = Some(acc.unwrap_or(0).saturating_add(d));
    }
}

pub(crate) fn add_usage_inplace(acc: &mut Usage, delta: &Usage) {
    acc.input = acc.input.saturating_add(delta.input);
    acc.output = acc.output.saturating_add(delta.output);
    acc.cache_read = acc.cache_read.saturating_add(delta.cache_read);
    acc.cache_write = acc.cache_write.saturating_add(delta.cache_write);
    add_opt_u64(&mut acc.cache_write_1h, delta.cache_write_1h);
    add_opt_u64(&mut acc.reasoning, delta.reasoning);
    add_opt_u64(&mut acc.image_output, delta.image_output);
    acc.total_tokens = acc.total_tokens.saturating_add(delta.total_tokens);
    acc.cost.input += delta.cost.input;
    acc.cost.output += delta.cost.output;
    acc.cost.cache_read += delta.cost.cache_read;
    acc.cost.cache_write += delta.cost.cache_write;
    acc.cost.total += delta.cost.total;
}
