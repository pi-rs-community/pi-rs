use std::collections::BTreeMap;

use jiff::Timestamp;
use jiff::tz::TimeZone;
use pi_channel_sdk::{OutboundLevel, ThreadKey};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::config::{SignalCeiling, SignalLimits, SignalRule, SignalSource};
use super::policy::SignalDispatch;
use crate::inbox::canonical_thread_key;
use crate::inbox::pairing::require_non_empty;
use crate::storage::classify_sqlite_error;
use crate::{DaemonError, DaemonStore};

/// 24-hour reuse window for per-`(rule_id, coalesce_key)` signal session buckets.
pub const SIGNAL_COALESCE_BUCKET_TTL_MS: i64 = 24 * 60 * 60 * 1_000;

const MAX_BUCKETS_PER_RULE: usize = 512;

/// Metadata attached to `owner_dm` signal Outbox deliveries so `OutboxDispatcher` can
/// atomically register a quote-reply handoff entry when a `card_message_id` is returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalHandoffMetadata {
    pub signal_thread: ThreadKey,
    pub rule_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_key: Option<String>,
}

/// Persisted DM card handoff entry mapping `(channel_id, conversation_id, card_message_id)`
/// back to an isolated signal session for atomic Transfer & Detach on Owner quote-reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalCardHandoff {
    pub channel_id: String,
    pub conversation_id: String,
    pub card_message_id: String,
    pub signal_thread: ThreadKey,
    pub source_session_id: String,
    pub rule_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coalesce_key: Option<String>,
    pub created_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_at_ms: Option<i64>,
}

/// Combined static configuration and live persisted runtime status for one signal rule.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignalRuleStatusSnapshot {
    pub rule_id: String,
    pub enabled: bool,
    pub paused: bool,
    pub source: SignalSource,
    pub dispatch: SignalDispatch,
    pub forward_level: OutboundLevel,
    pub ceiling: SignalCeiling,
    pub limits: SignalLimits,
    pub wakes_today: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_date_local: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_matched_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_triggered_at_ms: Option<i64>,
    pub cooldown_remaining_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct CoalesceBucketEntry {
    pub(crate) bucket_id: String,
    pub(crate) created_at_ms: i64,
    pub(crate) last_used_at_ms: i64,
    pub(crate) expires_at_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct SignalRuleStateRow {
    pub(crate) rule_id: String,
    pub(crate) paused: bool,
    pub(crate) last_matched_at_ms: Option<i64>,
    pub(crate) last_triggered_at_ms: Option<i64>,
    pub(crate) wake_date_local: Option<String>,
    pub(crate) wakes_today: u32,
    pub(crate) cap_notified_date_local: Option<String>,
    pub(crate) buckets: BTreeMap<String, CoalesceBucketEntry>,
    pub(crate) updated_at_ms: i64,
}

/// SQLite persistence layer for `signal_rule_state` and `signal_card_handoffs`.
#[derive(Debug, Clone)]
pub struct SignalRuleStore {
    store: DaemonStore,
    timezone: Option<TimeZone>,
}

impl SignalRuleStore {
    pub fn new(store: DaemonStore) -> Self {
        Self {
            store,
            timezone: None,
        }
    }

    pub fn with_timezone(mut self, timezone: TimeZone) -> Self {
        self.timezone = Some(timezone);
        self
    }

    pub fn store(&self) -> &DaemonStore {
        &self.store
    }

    pub fn timezone(&self) -> Option<&TimeZone> {
        self.timezone.as_ref()
    }

    pub fn is_paused(&self, rule_id: &str) -> Result<bool, DaemonError> {
        let rule_id = require_non_empty(rule_id, "rule_id")?;
        self.store
            .with_conn(|conn| Ok(load_rule_state_in_conn(conn, rule_id)?.paused))
    }

    pub fn set_paused(&self, rule_id: &str, paused: bool, now_ms: i64) -> Result<(), DaemonError> {
        let rule_id = require_non_empty(rule_id, "rule_id")?;
        self.store.with_immediate_tx(|tx| {
            let mut state = load_rule_state_in_conn(tx, rule_id)?;
            state.paused = paused;
            state.updated_at_ms = now_ms;
            upsert_rule_state_in_tx(tx, &state)
        })
    }

    pub fn snapshot_rules(
        &self,
        rules: &[SignalRule],
        now_ms: i64,
    ) -> Result<Vec<SignalRuleStatusSnapshot>, DaemonError> {
        let today_local = format_local_date(now_ms, self.timezone.as_ref())?;
        self.store.with_conn(|conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT rule_id, paused, last_matched_at_ms, last_triggered_at_ms,
                            wake_date_local, wakes_today, cap_notified_date_local,
                            coalesce_buckets_json, updated_at_ms
                     FROM signal_rule_state",
                )
                .map_err(classify_sqlite_error)?;
            let mut rows = stmt.query([]).map_err(classify_sqlite_error)?;
            let mut states = BTreeMap::new();
            while let Some(row) = rows.next().map_err(classify_sqlite_error)? {
                let state = decode_rule_state_row(row)?;
                states.insert(state.rule_id.clone(), state);
            }

            let mut out = Vec::with_capacity(rules.len());
            for rule in rules {
                let state = states.get(&rule.id);
                let paused = state.is_some_and(|s| s.paused);
                let last_matched_at_ms = state.and_then(|s| s.last_matched_at_ms);
                let last_triggered_at_ms = state.and_then(|s| s.last_triggered_at_ms);
                let wakes_today = match state {
                    Some(s) if s.wake_date_local.as_deref() == Some(today_local.as_str()) => {
                        s.wakes_today
                    }
                    _ => 0,
                };
                let cooldown_ms = i64::try_from(rule.limits.cooldown_seconds)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(1_000);
                let cooldown_remaining_ms = match last_triggered_at_ms {
                    Some(last_ms) if cooldown_ms > 0 => last_ms
                        .saturating_add(cooldown_ms)
                        .saturating_sub(now_ms)
                        .max(0),
                    _ => 0,
                };

                out.push(SignalRuleStatusSnapshot {
                    rule_id: rule.id.clone(),
                    enabled: rule.enabled,
                    paused,
                    source: rule.source.clone(),
                    dispatch: rule.dispatch,
                    forward_level: rule.forward_level,
                    ceiling: rule.ceiling.clone(),
                    limits: rule.limits.clone(),
                    wakes_today,
                    wake_date_local: Some(today_local.clone()),
                    last_matched_at_ms,
                    last_triggered_at_ms,
                    cooldown_remaining_ms,
                });
            }
            Ok(out)
        })
    }

    pub fn resolve_or_allocate_coalesce_bucket(
        &self,
        rule_id: &str,
        coalesce_key: &str,
        now_ms: i64,
    ) -> Result<String, DaemonError> {
        let rule_id = require_non_empty(rule_id, "rule_id")?;
        let coalesce_key = require_non_empty(coalesce_key, "coalesce_key")?;
        self.store.with_immediate_tx(|tx| {
            let mut state = load_rule_state_in_conn(tx, rule_id)?;
            let bucket_id = resolve_or_allocate_bucket_in_state(&mut state, coalesce_key, now_ms);
            state.updated_at_ms = now_ms;
            upsert_rule_state_in_tx(tx, &state)?;
            Ok(bucket_id)
        })
    }

    pub fn rotate_coalesce_bucket(
        &self,
        rule_id: &str,
        coalesce_key: &str,
        now_ms: i64,
    ) -> Result<String, DaemonError> {
        let rule_id = require_non_empty(rule_id, "rule_id")?;
        let coalesce_key = require_non_empty(coalesce_key, "coalesce_key")?;
        self.store.with_immediate_tx(|tx| {
            let mut state = load_rule_state_in_conn(tx, rule_id)?;
            let prev_id = state
                .buckets
                .remove(coalesce_key)
                .map(|entry| entry.bucket_id);
            let mut new_id = Uuid::now_v7().to_string();
            while prev_id.as_deref() == Some(new_id.as_str()) {
                new_id = Uuid::now_v7().to_string();
            }
            prune_buckets(&mut state.buckets, now_ms);
            state.buckets.insert(
                coalesce_key.to_owned(),
                CoalesceBucketEntry {
                    bucket_id: new_id.clone(),
                    created_at_ms: now_ms,
                    last_used_at_ms: now_ms,
                    expires_at_ms: now_ms.saturating_add(SIGNAL_COALESCE_BUCKET_TTL_MS),
                },
            );
            enforce_bucket_capacity(&mut state.buckets);
            state.updated_at_ms = now_ms;
            upsert_rule_state_in_tx(tx, &state)?;
            Ok(new_id)
        })
    }

    /// Looks up an unconsumed [`SignalCardHandoff`] for `(channel_id, conversation_id, card_message_id)`.
    pub fn lookup_handoff(
        &self,
        channel_id: &str,
        conversation_id: &str,
        card_message_id: &str,
    ) -> Result<Option<SignalCardHandoff>, DaemonError> {
        let channel_id = channel_id.trim();
        let conversation_id = conversation_id.trim();
        let card_message_id = card_message_id.trim();
        if channel_id.is_empty() || conversation_id.is_empty() || card_message_id.is_empty() {
            return Ok(None);
        }
        self.store.with_conn(|conn| {
            conn.query_row(
                "SELECT channel_id, conversation_id, card_message_id, signal_thread_json,
                        source_session_id, rule_id, coalesce_key, created_at_ms, consumed_at_ms
                 FROM signal_card_handoffs
                 WHERE channel_id = ?1
                   AND conversation_id = ?2
                   AND card_message_id = ?3
                   AND consumed_at_ms IS NULL",
                params![channel_id, conversation_id, card_message_id],
                |row| Ok(decode_handoff_row(row)),
            )
            .optional()
            .map_err(classify_sqlite_error)?
            .transpose()
        })
    }

    /// Atomically marks ALL unconsumed `signal_card_handoffs` rows sharing the matched
    /// `signal_thread_key` as consumed (`consumed_at_ms = now_ms`) and detaches/rotates the rule's
    /// active `coalesce_bucket_id` so subsequent alerts open a fresh isolated signal session.
    pub fn consume_handoff_and_rotate_bucket(
        &self,
        channel_id: &str,
        conversation_id: &str,
        card_message_id: &str,
        now_ms: i64,
    ) -> Result<Option<SignalCardHandoff>, DaemonError> {
        let channel_id = channel_id.trim();
        let conversation_id = conversation_id.trim();
        let card_message_id = card_message_id.trim();
        if channel_id.is_empty() || conversation_id.is_empty() || card_message_id.is_empty() {
            return Ok(None);
        }

        self.store.with_immediate_tx(|tx| {
            let Some(mut handoff) = tx
                .query_row(
                    "SELECT channel_id, conversation_id, card_message_id, signal_thread_json,
                            source_session_id, rule_id, coalesce_key, created_at_ms, consumed_at_ms
                     FROM signal_card_handoffs
                     WHERE channel_id = ?1
                       AND conversation_id = ?2
                       AND card_message_id = ?3
                       AND consumed_at_ms IS NULL",
                    params![channel_id, conversation_id, card_message_id],
                    |row| Ok(decode_handoff_row(row)),
                )
                .optional()
                .map_err(classify_sqlite_error)?
                .transpose()?
            else {
                return Ok(None);
            };

            let signal_thread_key = canonical_thread_key(&handoff.signal_thread)?;
            tx.execute(
                "UPDATE signal_card_handoffs
                 SET consumed_at_ms = ?1
                 WHERE signal_thread_key = ?2
                   AND consumed_at_ms IS NULL",
                params![now_ms, signal_thread_key],
            )
            .map_err(classify_sqlite_error)?;

            let mut state = load_rule_state_in_conn(tx, &handoff.rule_id)?;
            if let Some(ref old_bucket_id) = handoff.signal_thread.thread_id {
                state
                    .buckets
                    .retain(|_, entry| entry.bucket_id != *old_bucket_id);
            } else if let Some(ref ckey) = handoff.coalesce_key {
                state.buckets.remove(ckey);
            }
            state.updated_at_ms = now_ms;
            upsert_rule_state_in_tx(tx, &state)?;

            handoff.consumed_at_ms = Some(now_ms);
            Ok(Some(handoff))
        })
    }
}

pub(crate) fn format_local_date(
    now_ms: i64,
    timezone: Option<&TimeZone>,
) -> Result<String, DaemonError> {
    let ts = Timestamp::from_millisecond(now_ms)
        .map_err(|_| DaemonError::InvalidInput(format!("timestamp out of range: {now_ms}")))?;
    let zoned = match timezone {
        Some(tz) => ts.to_zoned_datetime(tz.clone()),
        None => ts.to_zoned_datetime(TimeZone::system()),
    };
    Ok(zoned.strftime("%Y-%m-%d").to_string())
}

pub(crate) fn load_rule_state_in_conn(
    conn: &Connection,
    rule_id: &str,
) -> Result<SignalRuleStateRow, DaemonError> {
    let row = conn
        .query_row(
            "SELECT rule_id, paused, last_matched_at_ms, last_triggered_at_ms,
                    wake_date_local, wakes_today, cap_notified_date_local,
                    coalesce_buckets_json, updated_at_ms
             FROM signal_rule_state
             WHERE rule_id = ?1",
            params![rule_id],
            |row| Ok(decode_rule_state_row(row)),
        )
        .optional()
        .map_err(classify_sqlite_error)?
        .transpose()?;

    Ok(row.unwrap_or_else(|| SignalRuleStateRow {
        rule_id: rule_id.to_owned(),
        ..SignalRuleStateRow::default()
    }))
}

pub(crate) fn upsert_rule_state_in_tx(
    tx: &Transaction<'_>,
    state: &SignalRuleStateRow,
) -> Result<(), DaemonError> {
    let buckets_json = serde_json::to_string(&state.buckets).map_err(|error| {
        DaemonError::FatalStorage(format!(
            "failed to serialize coalesce_buckets_json: {error}"
        ))
    })?;
    tx.execute(
        "INSERT INTO signal_rule_state (
            rule_id, paused, last_matched_at_ms, last_triggered_at_ms,
            wake_date_local, wakes_today, cap_notified_date_local,
            coalesce_buckets_json, updated_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)
         ON CONFLICT(rule_id) DO UPDATE SET
            paused = excluded.paused,
            last_matched_at_ms = excluded.last_matched_at_ms,
            last_triggered_at_ms = excluded.last_triggered_at_ms,
            wake_date_local = excluded.wake_date_local,
            wakes_today = excluded.wakes_today,
            cap_notified_date_local = excluded.cap_notified_date_local,
            coalesce_buckets_json = excluded.coalesce_buckets_json,
            updated_at_ms = excluded.updated_at_ms",
        params![
            state.rule_id,
            i64::from(state.paused),
            state.last_matched_at_ms,
            state.last_triggered_at_ms,
            state.wake_date_local,
            i64::from(state.wakes_today),
            state.cap_notified_date_local,
            buckets_json,
            state.updated_at_ms,
        ],
    )
    .map_err(classify_sqlite_error)?;
    Ok(())
}

pub(crate) fn active_bucket_id_in_state<'a>(
    state: &'a SignalRuleStateRow,
    coalesce_key: &str,
    now_ms: i64,
) -> Option<&'a str> {
    state
        .buckets
        .get(coalesce_key)
        .filter(|entry| now_ms < entry.expires_at_ms)
        .map(|entry| entry.bucket_id.as_str())
}

pub(crate) fn resolve_or_allocate_bucket_in_state(
    state: &mut SignalRuleStateRow,
    coalesce_key: &str,
    now_ms: i64,
) -> String {
    prune_buckets(&mut state.buckets, now_ms);
    if let Some(existing) = state.buckets.get_mut(coalesce_key)
        && now_ms < existing.expires_at_ms
    {
        existing.last_used_at_ms = now_ms;
        return existing.bucket_id.clone();
    }

    let bucket_id = Uuid::now_v7().to_string();
    state.buckets.insert(
        coalesce_key.to_owned(),
        CoalesceBucketEntry {
            bucket_id: bucket_id.clone(),
            created_at_ms: now_ms,
            last_used_at_ms: now_ms,
            expires_at_ms: now_ms.saturating_add(SIGNAL_COALESCE_BUCKET_TTL_MS),
        },
    );
    enforce_bucket_capacity(&mut state.buckets);
    bucket_id
}

pub(crate) fn insert_signal_card_handoff_in_tx(
    tx: &Transaction<'_>,
    target: &ThreadKey,
    card_message_id: &str,
    source_session_id: &str,
    handoff: &SignalHandoffMetadata,
    created_at_ms: i64,
) -> Result<(), DaemonError> {
    let channel_id = target.channel_id.trim();
    let conversation_id = target.conversation_id.trim();
    let card_message_id = card_message_id.trim();
    let source_session_id = source_session_id.trim();
    let rule_id = handoff.rule_id.trim();
    if channel_id.is_empty()
        || conversation_id.is_empty()
        || card_message_id.is_empty()
        || source_session_id.is_empty()
        || rule_id.is_empty()
    {
        return Ok(());
    }

    let signal_thread_key = canonical_thread_key(&handoff.signal_thread)?;
    let signal_thread_json = serde_json::to_string(&handoff.signal_thread).map_err(|error| {
        DaemonError::FatalStorage(format!("failed to serialize signal_thread_json: {error}"))
    })?;

    tx.execute(
        "INSERT INTO signal_card_handoffs (
            channel_id, conversation_id, card_message_id, signal_thread_key,
            signal_thread_json, source_session_id, rule_id, coalesce_key,
            created_at_ms, consumed_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL)
         ON CONFLICT(channel_id, conversation_id, card_message_id) DO UPDATE SET
            signal_thread_key = excluded.signal_thread_key,
            signal_thread_json = excluded.signal_thread_json,
            source_session_id = excluded.source_session_id,
            rule_id = excluded.rule_id,
            coalesce_key = excluded.coalesce_key,
            created_at_ms = excluded.created_at_ms,
            consumed_at_ms = NULL",
        params![
            channel_id,
            conversation_id,
            card_message_id,
            signal_thread_key,
            signal_thread_json,
            source_session_id,
            rule_id,
            handoff.coalesce_key,
            created_at_ms,
        ],
    )
    .map_err(classify_sqlite_error)?;
    Ok(())
}

fn prune_buckets(buckets: &mut BTreeMap<String, CoalesceBucketEntry>, now_ms: i64) {
    buckets.retain(|_, entry| now_ms < entry.expires_at_ms);
}

fn enforce_bucket_capacity(buckets: &mut BTreeMap<String, CoalesceBucketEntry>) {
    while buckets.len() > MAX_BUCKETS_PER_RULE {
        let Some(oldest_key) = buckets
            .iter()
            .min_by_key(|(_, entry)| entry.last_used_at_ms)
            .map(|(key, _)| key.clone())
        else {
            break;
        };
        buckets.remove(&oldest_key);
    }
}

fn decode_rule_state_row(row: &rusqlite::Row<'_>) -> Result<SignalRuleStateRow, DaemonError> {
    let rule_id: String = row.get(0).map_err(classify_sqlite_error)?;
    let paused_i64: i64 = row.get(1).map_err(classify_sqlite_error)?;
    let last_matched_at_ms: Option<i64> = row.get(2).map_err(classify_sqlite_error)?;
    let last_triggered_at_ms: Option<i64> = row.get(3).map_err(classify_sqlite_error)?;
    let wake_date_local: Option<String> = row.get(4).map_err(classify_sqlite_error)?;
    let wakes_today_i64: i64 = row.get(5).map_err(classify_sqlite_error)?;
    let cap_notified_date_local: Option<String> = row.get(6).map_err(classify_sqlite_error)?;
    let buckets_json: String = row.get(7).map_err(classify_sqlite_error)?;
    let updated_at_ms: i64 = row.get(8).map_err(classify_sqlite_error)?;

    let buckets: BTreeMap<String, CoalesceBucketEntry> = serde_json::from_str(&buckets_json)
        .map_err(|error| {
            DaemonError::FatalStorage(format!(
                "corrupt signal_rule_state.coalesce_buckets_json for {rule_id}: {error}"
            ))
        })?;

    Ok(SignalRuleStateRow {
        rule_id,
        paused: paused_i64 != 0,
        last_matched_at_ms,
        last_triggered_at_ms,
        wake_date_local,
        wakes_today: u32::try_from(wakes_today_i64).unwrap_or(u32::MAX),
        cap_notified_date_local,
        buckets,
        updated_at_ms,
    })
}

fn decode_handoff_row(row: &rusqlite::Row<'_>) -> Result<SignalCardHandoff, DaemonError> {
    let channel_id: String = row.get(0).map_err(classify_sqlite_error)?;
    let conversation_id: String = row.get(1).map_err(classify_sqlite_error)?;
    let card_message_id: String = row.get(2).map_err(classify_sqlite_error)?;
    let signal_thread_json: String = row.get(3).map_err(classify_sqlite_error)?;
    let source_session_id: String = row.get(4).map_err(classify_sqlite_error)?;
    let rule_id: String = row.get(5).map_err(classify_sqlite_error)?;
    let coalesce_key: Option<String> = row.get(6).map_err(classify_sqlite_error)?;
    let created_at_ms: i64 = row.get(7).map_err(classify_sqlite_error)?;
    let consumed_at_ms: Option<i64> = row.get(8).map_err(classify_sqlite_error)?;

    let signal_thread: ThreadKey = serde_json::from_str(&signal_thread_json).map_err(|error| {
        DaemonError::FatalStorage(format!(
            "corrupt signal_card_handoffs.signal_thread_json for {card_message_id}: {error}"
        ))
    })?;

    Ok(SignalCardHandoff {
        channel_id,
        conversation_id,
        card_message_id,
        signal_thread,
        source_session_id,
        rule_id,
        coalesce_key,
        created_at_ms,
        consumed_at_ms,
    })
}
