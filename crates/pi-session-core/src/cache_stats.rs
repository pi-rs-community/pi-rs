//! Prompt-cache miss and cumulative cache-waste accounting.
//!
//! Matches `legacy/pi/packages/coding-agent/src/core/cache-stats.ts`.

use pi_core::{AssistantMessage, Message};

use crate::{
    LaneRecordEntry, SessionDocument, SessionEntry, SharedLaneRecord, SharedSessionRecord,
    UsageAttribution,
};

/// Prompt-cache TTL reference: idle gaps longer than this are reported as a
/// likely TTL expiry cause. Anthropic's default cache TTL is 5 minutes.
pub const CACHE_TTL_MS: u64 = 5 * 60 * 1000;

/// Per-turn misses at or below this threshold are cache breakpoint noise.
pub const CACHE_MISS_NOISE_FLOOR_TOKENS: u64 = 1024;

/// Minimum missed tokens before an interactive TUI transcript notice is emitted
/// (unless [`CACHE_MISS_NOTICE_MIN_COST`] is met). Matches `legacy/pi`.
pub const CACHE_MISS_NOTICE_MIN_TOKENS: u64 = 20_000;

/// Minimum extra dollars paid before an interactive TUI transcript notice is emitted.
pub const CACHE_MISS_NOTICE_MIN_COST: f64 = 0.10;

/// `details.kind` discriminator persisted on `UsageAttribution::Adjustment`
/// records written by prompt cache warming.
pub const CACHE_WARM_USAGE_KIND: &str = "cache_warm";

/// A counted cache miss on a single assistant message.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheMiss {
    /// Prompt tokens present in the previous turn's prompt that were not read from cache.
    pub missed_tokens: u64,
    /// Extra dollars paid versus a full cache read (`0.0` when pricing is unknown).
    pub missed_cost: f64,
    /// Milliseconds elapsed since the previous request that last refreshed the cache.
    pub idle_ms: u64,
    /// True when the served provider/model changed relative to the previous request.
    pub model_changed: bool,
}

/// Cumulative prompt-cache waste totals across a session.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CacheWasteTotals {
    pub missed_tokens: u64,
    pub missed_cost: f64,
    pub miss_count: u64,
}

#[derive(Debug, Clone)]
struct PreviousRequest {
    prompt_tokens: u64,
    model_key: String,
    timestamp_ms: i64,
    /// Sticky flag distinguishing a total miss on a cache-read-only provider
    /// from a provider that never reports caching at all.
    reported_cache: bool,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct CacheWarmUsageDetails {
    kind: String,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model: Option<String>,
}

fn served_model_key(message: &AssistantMessage) -> String {
    let model = message
        .response_model
        .as_deref()
        .unwrap_or(message.model.as_str());
    format!("{}/{model}", message.provider)
}

fn assistant_prompt_tokens(message: &AssistantMessage) -> u64 {
    message
        .usage
        .input
        .saturating_add(message.usage.cache_read)
        .saturating_add(message.usage.cache_write)
}

fn as_previous_request(
    message: &AssistantMessage,
    reported_cache: bool,
) -> Option<PreviousRequest> {
    let prompt_tokens = assistant_prompt_tokens(message);
    if prompt_tokens == 0 {
        return None;
    }
    Some(PreviousRequest {
        prompt_tokens,
        model_key: served_model_key(message),
        timestamp_ms: message.timestamp_ms,
        reported_cache: reported_cache
            || message.usage.cache_read > 0
            || message.usage.cache_write > 0,
    })
}

fn cache_warm_record_as_previous(record: &SharedLaneRecord) -> Option<PreviousRequest> {
    match record.record.as_ref() {
        LaneRecordEntry::CacheWarm {
            provider,
            model,
            usage,
            ..
        } => {
            let prompt_tokens = usage
                .input
                .saturating_add(usage.cache_read)
                .saturating_add(usage.cache_write);
            if prompt_tokens == 0 {
                return None;
            }
            let provider_str = provider.as_ref().map_or("", pi_core::ProviderId::as_str);
            Some(PreviousRequest {
                prompt_tokens,
                model_key: format!("{provider_str}/{model}"),
                timestamp_ms: record.timestamp_ms,
                reported_cache: true,
            })
        }
        LaneRecordEntry::Usage(usage_record) => {
            let UsageAttribution::Adjustment {
                details: Some(raw_details),
                ..
            } = &usage_record.attribution
            else {
                return None;
            };
            let details: CacheWarmUsageDetails = serde_json::from_str(raw_details.get()).ok()?;
            if details.kind != CACHE_WARM_USAGE_KIND {
                return None;
            }
            let prompt_tokens = i128::from(usage_record.usage.input)
                .saturating_add(i128::from(usage_record.usage.cache_read))
                .saturating_add(i128::from(usage_record.usage.cache_write));
            let prompt_tokens = u64::try_from(prompt_tokens).ok().filter(|&v| v > 0)?;
            let provider = details.provider.unwrap_or_default();
            let model = details.model.unwrap_or_default();
            Some(PreviousRequest {
                prompt_tokens,
                model_key: format!("{provider}/{model}"),
                timestamp_ms: record.timestamp_ms,
                reported_cache: true,
            })
        }
        _ => None,
    }
}

fn detect_miss<F>(
    prev: Option<&PreviousRequest>,
    message: &AssistantMessage,
    cache_read_price_per_million: &F,
) -> Option<CacheMiss>
where
    F: Fn(&str, &str) -> Option<f64>,
{
    let prev = prev?;
    let usage = &message.usage;
    let prompt_tokens = assistant_prompt_tokens(message);
    if prompt_tokens == 0
        || (usage.cache_read == 0 && usage.cache_write == 0 && !prev.reported_cache)
    {
        return None;
    }

    let expected_cached = prev.prompt_tokens.min(prompt_tokens);
    let missed_tokens = expected_cached.saturating_sub(usage.cache_read);
    if missed_tokens <= CACHE_MISS_NOISE_FLOOR_TOKENS {
        return None;
    }

    let paid_tokens = usage.input.saturating_add(usage.cache_write);
    let paid_per_token = if paid_tokens > 0 {
        (usage.cost.input + usage.cost.cache_write) / paid_tokens as f64
    } else {
        0.0
    };
    let read_per_token = if usage.cache_read > 0 {
        usage.cost.cache_read / usage.cache_read as f64
    } else {
        cache_read_price_per_million(message.provider.as_str(), message.model.as_str())
            .unwrap_or(0.0)
            / 1_000_000.0
    };

    let idle_ms = message
        .timestamp_ms
        .saturating_sub(prev.timestamp_ms)
        .max(0) as u64;

    Some(CacheMiss {
        missed_tokens,
        missed_cost: missed_tokens as f64 * (paid_per_token - read_per_token).max(0.0),
        idle_ms,
        model_changed: served_model_key(message) != prev.model_key,
    })
}

enum TimelineItem<'a> {
    Entry(&'a SharedSessionRecord),
    CacheWarm(PreviousRequest),
}

fn scan_timeline<F>(
    entries: &[SharedSessionRecord],
    records: &[SharedLaneRecord],
    cache_read_price_per_million: &F,
) -> (Option<PreviousRequest>, CacheWasteTotals)
where
    F: Fn(&str, &str) -> Option<f64>,
{
    let mut items: Vec<(u64, i64, TimelineItem<'_>)> =
        Vec::with_capacity(entries.len() + records.len());
    for entry in entries {
        items.push((entry.seq, entry.timestamp_ms, TimelineItem::Entry(entry)));
    }
    for record in records {
        if let Some(warm_prev) = cache_warm_record_as_previous(record) {
            items.push((
                record.seq,
                record.timestamp_ms,
                TimelineItem::CacheWarm(warm_prev),
            ));
        }
    }
    items.sort_by_key(|(seq, ts, _)| (*seq, *ts));

    let mut prev: Option<PreviousRequest> = None;
    let mut totals = CacheWasteTotals::default();

    for (_, _, item) in items {
        match item {
            TimelineItem::CacheWarm(warm_prev) => {
                prev = Some(warm_prev);
            }
            TimelineItem::Entry(record) => match record.entry.as_ref() {
                SessionEntry::Compaction(_) | SessionEntry::BranchSummary(_) => {
                    // Context legitimately changed; do not count the next turn as a miss.
                    prev = None;
                }
                SessionEntry::Message(entry) => {
                    if let Some(Message::Assistant(message)) = entry.message.as_standard() {
                        if let Some(miss) =
                            detect_miss(prev.as_ref(), message, cache_read_price_per_million)
                        {
                            totals.missed_tokens =
                                totals.missed_tokens.saturating_add(miss.missed_tokens);
                            totals.missed_cost += miss.missed_cost;
                            totals.miss_count = totals.miss_count.saturating_add(1);
                        }
                        if let Some(next_prev) = as_previous_request(
                            message,
                            prev.as_ref().is_some_and(|p| p.reported_cache),
                        ) {
                            prev = Some(next_prev);
                        }
                    }
                }
                _ => {}
            },
        }
    }

    (prev, totals)
}

/// Cumulative prompt-cache waste across all entries and `cache_warm` usage records
/// in a session document.
pub fn compute_cache_waste<F>(
    document: &SessionDocument,
    cache_read_price_per_million: F,
) -> CacheWasteTotals
where
    F: Fn(&str, &str) -> Option<f64>,
{
    scan_timeline(
        &document.entries,
        &document.records,
        &cache_read_price_per_million,
    )
    .1
}

/// Detects a prompt-cache miss on a just-completed assistant message relative to
/// the prior state in `entries`/`records` (before `message` is persisted, or
/// ignoring `ignore_entry_id` if already persisted).
pub fn detect_cache_miss<F>(
    entries: &[SharedSessionRecord],
    records: &[SharedLaneRecord],
    ignore_entry_id: Option<&str>,
    message: &AssistantMessage,
    cache_read_price_per_million: F,
) -> Option<CacheMiss>
where
    F: Fn(&str, &str) -> Option<f64>,
{
    let prior_entries: Vec<SharedSessionRecord> = match ignore_entry_id {
        Some(id) => entries
            .iter()
            .take_while(|record| record.id != id)
            .cloned()
            .collect(),
        None => entries.to_vec(),
    };
    let cutoff_seq = prior_entries.last().map(|record| record.seq);
    let prior_records: Vec<SharedLaneRecord> = match cutoff_seq {
        Some(seq) if ignore_entry_id.is_some() => records
            .iter()
            .filter(|record| record.seq <= seq || record.timestamp_ms <= message.timestamp_ms)
            .cloned()
            .collect(),
        _ => records.to_vec(),
    };
    let (prev, _) = scan_timeline(
        &prior_entries,
        &prior_records,
        &cache_read_price_per_million,
    );
    detect_miss(prev.as_ref(), message, &cache_read_price_per_million)
}

/// Returns true when a cache miss is large enough to warrant an interactive transcript notice.
pub fn should_notify_cache_miss(miss: &CacheMiss) -> bool {
    miss.missed_tokens >= CACHE_MISS_NOTICE_MIN_TOKENS
        || miss.missed_cost >= CACHE_MISS_NOTICE_MIN_COST
}

/// Incremental prompt-cache miss tracker mirroring [`compute_cache_waste`] state.
///
/// Interactive frontends seed this once from the loaded [`SessionDocument`] and
/// advance it in O(1) as `EntryAppended` and `CacheWarmed` events arrive.
#[derive(Debug, Clone, Default)]
pub struct CacheMissTracker {
    prev: Option<PreviousRequest>,
}

impl CacheMissTracker {
    pub fn from_document(document: &SessionDocument) -> Self {
        let (prev, _) = scan_timeline(&document.entries, &document.records, &|_, _| None);
        Self { prev }
    }

    pub fn observe_entry<F>(
        &mut self,
        entry: &SessionEntry,
        cache_read_price_per_million: F,
    ) -> Option<CacheMiss>
    where
        F: Fn(&str, &str) -> Option<f64>,
    {
        match entry {
            SessionEntry::Compaction(_) | SessionEntry::BranchSummary(_) => {
                self.prev = None;
                None
            }
            SessionEntry::Message(message_entry) => {
                let Message::Assistant(message) = message_entry.message.as_standard()? else {
                    return None;
                };
                let miss = detect_miss(self.prev.as_ref(), message, &cache_read_price_per_million);
                if let Some(next_prev) = as_previous_request(
                    message,
                    self.prev.as_ref().is_some_and(|p| p.reported_cache),
                ) {
                    self.prev = Some(next_prev);
                }
                miss
            }
            _ => None,
        }
    }

    pub fn observe_cache_warm(
        &mut self,
        provider: &str,
        model: &str,
        usage: &pi_core::Usage,
        timestamp_ms: i64,
    ) {
        let prompt_tokens = usage
            .input
            .saturating_add(usage.cache_read)
            .saturating_add(usage.cache_write);
        if prompt_tokens > 0 {
            self.prev = Some(PreviousRequest {
                prompt_tokens,
                model_key: format!("{provider}/{model}"),
                timestamp_ms,
                reported_cache: true,
            });
        }
    }

    pub fn reset(&mut self) {
        self.prev = None;
    }
}

/// Formats a concise one-line human-readable cache-miss notice matching `legacy/pi`.
///
/// Only states observable facts: the miss itself, a model switch, or an idle gap
/// at or above [`CACHE_TTL_MS`].
pub fn format_cache_miss_notice(miss: &CacheMiss) -> String {
    let tokens = format_compact_tokens(miss.missed_tokens);
    let cost_part = if miss.missed_cost >= 0.01 {
        format!(" (~${:.2})", miss.missed_cost)
    } else {
        String::new()
    };
    let label = if miss.model_changed {
        "Cache miss after model switch".to_string()
    } else if miss.idle_ms >= CACHE_TTL_MS {
        format!(
            "Cache miss after {}m idle",
            ((miss.idle_ms as f64) / 60_000.0).round() as u64
        )
    } else {
        "Cache miss".to_string()
    };
    format!("{label}: {tokens} tokens re-billed{cost_part}")
}

fn format_compact_tokens(tokens: u64) -> String {
    if tokens >= 1_000_000 {
        format!("{:.1}M", tokens as f64 / 1_000_000.0)
    } else if tokens >= 1_000 {
        format!("{:.1}k", tokens as f64 / 1_000.0)
    } else {
        tokens.to_string()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pi_core::{ModelId, ProviderId, StopReason, Usage, UsageCost};
    use serde_json::json;

    use super::*;
    use crate::{
        AgentMessage, CompactionEntry, LaneRecord, MessageEntry, SessionHeader, SessionRecord,
        SessionStats, SessionUsage, UsageRecord,
    };

    fn assistant(
        provider: &str,
        model: &str,
        response_model: Option<&str>,
        timestamp_ms: i64,
        input: u64,
        cache_read: u64,
        cache_write: u64,
    ) -> AssistantMessage {
        // $3/M input, $0.30/M cacheRead, $3.75/M cacheWrite
        let cost = UsageCost {
            total_from_provider: None,
            input: input as f64 * 3.0 / 1_000_000.0,
            output: 0.0,
            cache_read: cache_read as f64 * 0.3 / 1_000_000.0,
            cache_write: cache_write as f64 * 3.75 / 1_000_000.0,
            total: (input as f64 * 3.0 + cache_read as f64 * 0.3 + cache_write as f64 * 3.75)
                / 1_000_000.0,
        };
        AssistantMessage {
            content: Vec::new(),
            api: "anthropic-messages".to_string(),
            provider: ProviderId::new(provider),
            model: ModelId::new(model),
            provider_thinking_level: None,
            response_model: response_model.map(str::to_string),
            response_id: None,
            diagnostics: None,
            usage: Usage {
                input,
                output: 0,
                cache_read,
                cache_write,
                cache_write_1h: None,
                reasoning: None,
                image_output: None,
                total_tokens: input + cache_read + cache_write,
                cost,
            },
            stop_reason: StopReason::Stop,
            error_message: None,
            deferred: None,
            raw_stop_reason: None,
            end_turn: None,
            duration_ms: None,
            ttft_ms: None,
            thinking_level: None,
            timestamp_ms,
        }
    }

    fn msg_record(id: &str, seq: u64, msg: AssistantMessage) -> SharedSessionRecord {
        let ts = msg.timestamp_ms;
        Arc::new(SessionRecord {
            id: id.to_string(),
            seq,
            parent_id: None,
            timestamp_ms: ts,
            entry: Arc::new(SessionEntry::Message(MessageEntry {
                message: AgentMessage::from_message(Message::assistant(msg)).unwrap(),
                terminate: false,
            })),
            raw: None,
        })
    }

    #[test]
    fn detects_idle_and_model_switch_cache_misses_and_resets_across_compaction() {
        let m1 = assistant("anthropic", "claude-sonnet-4-6", None, 10_000, 0, 0, 50_000);
        // Full cache hit (zero miss)
        let m2 = assistant(
            "anthropic",
            "claude-sonnet-4-6",
            None,
            30_000,
            500,
            50_000,
            1_000,
        );
        // Idle > 5 min expiry -> 51_500 previously cached, only 0 read
        let m3 = assistant(
            "anthropic",
            "claude-sonnet-4-6",
            None,
            400_000,
            0,
            0,
            52_000,
        );
        // Compaction resets baseline
        let compact = Arc::new(SessionRecord {
            id: "c1".into(),
            seq: 4,
            parent_id: None,
            timestamp_ms: 410_000,
            entry: Arc::new(SessionEntry::Compaction(Box::new(CompactionEntry {
                summary: "summary".into(),
                first_kept_entry_id: Some("e3".into()),
                retained_entry_ids: Vec::new(),
                retained_tail: Vec::new(),
                tokens_before: 52_000,
                details: None,
                usage: None,
                from_hook: None,
                system_message: None,
            }))),
            raw: None,
        });
        // First turn after compaction is NOT counted as a miss
        let m4 = assistant(
            "anthropic",
            "claude-sonnet-4-6",
            None,
            420_000,
            0,
            0,
            15_000,
        );
        // Model switch -> counted as miss with model_changed = true
        let m5 = assistant("anthropic", "claude-opus-4-7", None, 430_000, 0, 0, 16_000);

        let entries = vec![
            msg_record("e1", 1, m1),
            msg_record("e2", 2, m2),
            msg_record("e3", 3, m3.clone()),
            compact,
            msg_record("e4", 5, m4),
            msg_record("e5", 6, m5.clone()),
        ];

        let miss_m3 = detect_cache_miss(&entries, &[], Some("e3"), &m3, |_, _| Some(0.3))
            .expect("expected idle cache miss on m3");
        assert_eq!(miss_m3.missed_tokens, 51_500);
        assert_eq!(miss_m3.idle_ms, 370_000);
        assert!(!miss_m3.model_changed);
        assert!(miss_m3.missed_cost > 0.17);
        let notice = format_cache_miss_notice(&miss_m3);
        assert!(
            notice.contains("51.5k") && notice.contains("after 6m idle"),
            "{notice}"
        );

        let miss_m5 = detect_cache_miss(&entries, &[], Some("e5"), &m5, |_, _| Some(0.3))
            .expect("expected model-switch cache miss on m5");
        assert_eq!(miss_m5.missed_tokens, 15_000);
        assert!(miss_m5.model_changed);
        assert!(format_cache_miss_notice(&miss_m5).contains("after model switch"));

        let doc = SessionDocument {
            header: SessionHeader::new("s1"),
            entries,
            records: Vec::new(),
            lanes: Vec::new(),
            log: Vec::new(),
            name: None,
            labels: std::collections::HashMap::new(),
            stats: SessionStats::default(),
        };
        let totals = compute_cache_waste(&doc, |_, _| Some(0.3));
        assert_eq!(totals.miss_count, 2);
        assert_eq!(totals.missed_tokens, 51_500 + 15_000);
    }

    #[test]
    fn cache_warm_usage_record_refreshes_previous_timestamp_and_baseline() {
        let m1 = assistant("anthropic", "claude-sonnet-4-6", None, 10_000, 0, 0, 50_000);
        let warm = Arc::new(LaneRecord {
            id: "u1".into(),
            seq: 2,
            lane: crate::MAIN_LANE.to_string(),
            timestamp_ms: 280_000,
            record: Arc::new(LaneRecordEntry::Usage(UsageRecord {
                usage: SessionUsage::from(&Usage {
                    input: 0,
                    output: 1,
                    cache_read: 50_000,
                    cache_write: 0,
                    cache_write_1h: None,
                    reasoning: None,
                    image_output: None,
                    total_tokens: 50_001,
                    cost: UsageCost::default(),
                }),
                attribution: UsageAttribution::Adjustment {
                    run_id: None,
                    entry_id: None,
                    details: Some(crate::test_raw_json(json!({
                        "kind": CACHE_WARM_USAGE_KIND,
                        "provider": "anthropic",
                        "model": "claude-sonnet-4-6"
                    }))),
                },
            })),
        });
        let m2 = assistant(
            "anthropic",
            "claude-sonnet-4-6",
            None,
            320_000,
            0,
            0,
            51_000,
        );
        let entries = vec![msg_record("e1", 1, m1), msg_record("e2", 3, m2.clone())];
        let miss = detect_cache_miss(&entries, &[warm], Some("e2"), &m2, |_, _| Some(0.3))
            .expect("miss after warm");
        // Idle duration is measured from the warm refresh (280s -> 320s = 40s), not m1 (10s -> 320s).
        assert_eq!(miss.idle_ms, 40_000);
        assert_eq!(
            format_cache_miss_notice(&miss),
            "Cache miss: 50.0k tokens re-billed (~$0.17)"
        );
        assert!(should_notify_cache_miss(&miss));

        // Incremental tracker produces the same idle duration and miss detection.
        let mut tracker = CacheMissTracker::default();
        assert!(
            tracker
                .observe_entry(entries[0].entry.as_ref(), |_, _| Some(0.3))
                .is_none()
        );
        tracker.observe_cache_warm(
            "anthropic",
            "claude-sonnet-4-6",
            &Usage {
                cache_read: 50_000,
                output: 1,
                total_tokens: 50_001,
                ..Usage::default()
            },
            280_000,
        );
        let tracked = tracker
            .observe_entry(entries[1].entry.as_ref(), |_, _| Some(0.3))
            .expect("tracked miss after warm");
        assert_eq!(tracked.idle_ms, 40_000);
        assert_eq!(tracked.missed_tokens, 50_000);
    }
}
