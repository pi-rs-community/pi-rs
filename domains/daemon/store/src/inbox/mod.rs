pub mod pairing;
#[cfg(test)]
mod tests;

pub use pairing::{
    AccessProfile, MAX_PAIRING_CODE_ATTEMPTS, OwnerPairingEntry, PAIRING_CODE_TTL_MS,
    PairingService,
};

use std::fmt;
use std::str::FromStr;

use async_trait::async_trait;
use pi_channel_sdk::{
    InboundEnvelope, InboundKind, InboxAdmitError, InboxReceipt, InboxSink, ThreadKey,
};
use rusqlite::{OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::signals::{SignalDispatch, SignalExecutionPolicy};
use crate::storage::classify_sqlite_error;
use crate::{DaemonError, DaemonStore};
use pairing::{is_owner_in_conn, is_six_digit_code, redeem_code_in_tx, require_non_empty};

/// 24-hour idempotency retention window for `InboundEnvelope::dedupe_key`.
pub const DEDUPE_TTL_MS: i64 = 24 * 60 * 60 * 1_000;

/// Default 15-second burst debounce/coalesce window for `InboundKind::Alert` carrying `coalesce_key`.
pub const DEFAULT_ALERT_COALESCE_WINDOW_MS: i64 = 15_000;

/// Maximum number of consecutive same-thread `Prompt` envelopes merged into one [`InboxClaim`].
pub const MAX_COALESCED_PROMPTS: usize = 16;

const PROMPT_BATCH_COALESCE_KEY: &str = "__pi_prompt_batch__";

/// Policy for how verified Owner prompts arriving while a thread already has an active run
/// are delivered.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MidRunPromptMode {
    /// Queue arriving prompts in `DurableInbox` and coalesce consecutive ready prompts into a
    /// single follow-up run once the active run finishes (default).
    #[default]
    Batch,
    /// Inject arriving prompts directly into the active `Session::steer` queue; falls back to
    /// `Batch` queueing when the thread is idle or not steerable.
    Steer,
}

impl MidRunPromptMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Batch => "batch",
            Self::Steer => "steer",
        }
    }
}

impl fmt::Display for MidRunPromptMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MidRunPromptMode {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "batch" | "queue" => Ok(Self::Batch),
            "steer" => Ok(Self::Steer),
            other => Err(format!(
                "invalid mid-run prompt mode `{other}`: expected `batch` or `steer`"
            )),
        }
    }
}

/// Precheck outcome for fast-path live steer delivery before mutating an active session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OwnerPrecheckOutcome {
    Authorized,
    Deduplicated { receipt_id: String },
    NotOwner,
}

/// Deterministic admission result returned by [`DurableInbox::admit`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "status",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum AdmitOutcome {
    Queued {
        receipt_id: String,
        access_profile: AccessProfile,
        ready_at_ms: i64,
    },
    Coalesced {
        receipt_id: String,
        access_profile: AccessProfile,
        batch_len: usize,
        ready_at_ms: i64,
    },
    Deduplicated {
        receipt_id: String,
    },
    Paired {
        receipt_id: String,
        channel_id: String,
        owner_user_id: String,
        default_route: ThreadKey,
    },
    Dropped {
        reason: String,
    },
}

impl AdmitOutcome {
    pub fn to_receipt(&self) -> InboxReceipt {
        match self {
            Self::Queued { receipt_id, .. } | Self::Paired { receipt_id, .. } => {
                InboxReceipt::accepted(receipt_id.clone())
            }
            Self::Coalesced { receipt_id, .. } => InboxReceipt {
                receipt_id: receipt_id.clone(),
                deduplicated: false,
                coalesced: true,
                ignored: false,
                sync_reply: None,
            },
            Self::Deduplicated { receipt_id } => InboxReceipt {
                receipt_id: receipt_id.clone(),
                deduplicated: true,
                coalesced: false,
                ignored: false,
                sync_reply: None,
            },
            Self::Dropped { .. } => InboxReceipt::ignored(),
        }
    }

    pub fn receipt_id(&self) -> Option<&str> {
        match self {
            Self::Queued { receipt_id, .. }
            | Self::Coalesced { receipt_id, .. }
            | Self::Deduplicated { receipt_id }
            | Self::Paired { receipt_id, .. } => Some(receipt_id.as_str()),
            Self::Dropped { .. } => None,
        }
    }

    pub fn is_dropped(&self) -> bool {
        matches!(self, Self::Dropped { .. })
    }
}

/// Summary counters of `inbox_events` rows grouped by lifecycle status.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxQueueCounts {
    pub pending: usize,
    pub claimed: usize,
    pub completed: usize,
}

/// Exclusive per-thread lease claimed from [`DurableInbox`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxClaim {
    pub claim_id: String,
    pub event_id: String,
    pub thread: ThreadKey,
    pub access_profile: AccessProfile,
    pub envelopes: Vec<InboundEnvelope>,
    pub coalesce_key: Option<String>,
    pub created_at_ms: i64,
    pub ready_at_ms: i64,
    pub claimed_at_ms: i64,
    pub attempt_count: u32,
    pub recovered_from_crash: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal_policy: Option<SignalExecutionPolicy>,
}

impl InboxClaim {
    pub fn primary_envelope(&self) -> Option<&InboundEnvelope> {
        self.envelopes.first()
    }
}

/// SQLite-backed durable event inbox with 24h deduplication, 15s burst alert coalescing,
/// pairing interception, spoof-resistant principal verification, and per-thread single-run leases.
#[derive(Debug, Clone)]
pub struct DurableInbox {
    store: DaemonStore,
    pairing: PairingService,
}

impl DurableInbox {
    pub fn new(store: DaemonStore, pairing: PairingService) -> Self {
        Self { store, pairing }
    }

    pub fn store(&self) -> &DaemonStore {
        &self.store
    }

    pub fn pairing(&self) -> &PairingService {
        &self.pairing
    }

    /// Deterministically admits `envelope` at `now_ms`.
    ///
    /// - Intercepts 6-digit pairing prompts when an active code matches `(channel_id, code)`.
    /// - Recomputes `sender.is_verified_owner` from authoritative `owner_pairings` in `state.db`,
    ///   dropping unallowlisted non-owner messages before any session can boot.
    /// - Enforces 24-hour `(channel_id, dedupe_key)` idempotency and 15-second `coalesce_key`
    ///   alert batching inside a single `IMMEDIATE` SQLite transaction.
    pub fn admit(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<AdmitOutcome, DaemonError> {
        self.admit_with_prompt_debounce(envelope, 0, now_ms)
    }

    /// Deterministically admits `envelope` at `now_ms`, applying an optional idle-thread debounce
    /// coalescing window (`prompt_debounce_ms`) for `InboundKind::Prompt`.
    pub fn admit_with_prompt_debounce(
        &self,
        mut envelope: InboundEnvelope,
        prompt_debounce_ms: u64,
        now_ms: i64,
    ) -> Result<AdmitOutcome, DaemonError> {
        let channel_id =
            require_non_empty(&envelope.thread.channel_id, "thread.channel_id")?.to_owned();
        let conversation_id =
            require_non_empty(&envelope.thread.conversation_id, "thread.conversation_id")?
                .to_owned();
        let sender_id =
            require_non_empty(&envelope.sender.external_user_id, "sender.external_user_id")?
                .to_owned();

        envelope.thread.channel_id = channel_id.clone();
        envelope.thread.conversation_id = conversation_id.clone();
        envelope.sender.external_user_id = sender_id.clone();
        envelope.received_at_ms.get_or_insert(now_ms);

        if matches!(envelope.kind, InboundKind::ObservedSignal { .. }) {
            return Ok(AdmitOutcome::Dropped {
                reason: "unrouted observed signal".to_owned(),
            });
        }

        let dedupe_key = envelope
            .dedupe_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned);

        let outcome = self.store.with_immediate_tx(|tx| {
            // 1. Intercept 6-digit one-time pairing codes before dropping unpaired principals.
            if let InboundKind::Prompt { text, .. } = &envelope.kind {
                let candidate = text.trim();
                if is_six_digit_code(candidate) {
                    if let Some(ref key) = dedupe_key
                        && let Some(existing_receipt) =
                            lookup_active_dedupe(tx, &channel_id, key, now_ms)?
                    {
                        return Ok(AdmitOutcome::Deduplicated {
                            receipt_id: existing_receipt,
                        });
                    }

                    if redeem_code_in_tx(
                        tx,
                        &channel_id,
                        &sender_id,
                        &envelope.thread,
                        candidate,
                        now_ms,
                    )? {
                        let receipt_id = Uuid::now_v7().to_string();
                        if let Some(ref key) = dedupe_key {
                            record_dedupe_key(tx, &channel_id, key, &receipt_id, now_ms)?;
                        }
                        return Ok(AdmitOutcome::Paired {
                            receipt_id,
                            channel_id,
                            owner_user_id: sender_id,
                            default_route: envelope.thread.clone(),
                        });
                    }
                }
            }

            // 2. Never trust adapter-supplied `sender.is_verified_owner`; verify against `state.db`.
            let authoritative_owner = is_owner_in_conn(tx, &channel_id, &sender_id)?;
            envelope.sender.is_verified_owner = authoritative_owner;

            if !authoritative_owner {
                return Ok(AdmitOutcome::Dropped {
                    reason: "unpaired non-owner message dropped".to_owned(),
                });
            }

            persist_authorized_envelope_in_tx(
                tx,
                envelope,
                AccessProfile::owner(),
                dedupe_key.as_deref(),
                prompt_debounce_ms,
                now_ms,
            )
        })?;
        if matches!(
            outcome,
            AdmitOutcome::Queued { .. } | AdmitOutcome::Coalesced { .. }
        ) {
            self.store.notify_wake();
        }
        Ok(outcome)
    }

    /// Authoritatively checks whether `(channel_id, sender_id)` is a paired Owner and whether
    /// `dedupe_key` was already processed within the 24-hour idempotency window.
    pub fn precheck_owner_and_dedupe(
        &self,
        channel_id: &str,
        sender_id: &str,
        dedupe_key: Option<&str>,
        now_ms: i64,
    ) -> Result<OwnerPrecheckOutcome, DaemonError> {
        let channel_id = require_non_empty(channel_id, "thread.channel_id")?;
        let sender_id = require_non_empty(sender_id, "sender.external_user_id")?;
        let dedupe_key = dedupe_key.map(str::trim).filter(|k| !k.is_empty());

        self.store.with_immediate_tx(|tx| {
            if !is_owner_in_conn(tx, channel_id, sender_id)? {
                return Ok(OwnerPrecheckOutcome::NotOwner);
            }
            if let Some(key) = dedupe_key
                && let Some(receipt_id) = lookup_active_dedupe(tx, channel_id, key, now_ms)?
            {
                return Ok(OwnerPrecheckOutcome::Deduplicated { receipt_id });
            }
            Ok(OwnerPrecheckOutcome::Authorized)
        })
    }

    /// Persists an already-completed audit row and 24-hour `inbox_dedupe` entry after an inbound
    /// Owner prompt or `/steer` was delivered directly into an active `Session::steer` queue.
    pub fn record_steered_delivery(
        &self,
        mut envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<AdmitOutcome, DaemonError> {
        let channel_id =
            require_non_empty(&envelope.thread.channel_id, "thread.channel_id")?.to_owned();
        let conversation_id =
            require_non_empty(&envelope.thread.conversation_id, "thread.conversation_id")?
                .to_owned();
        let sender_id =
            require_non_empty(&envelope.sender.external_user_id, "sender.external_user_id")?
                .to_owned();
        envelope.thread.channel_id = channel_id.clone();
        envelope.thread.conversation_id = conversation_id;
        envelope.sender.external_user_id = sender_id.clone();
        envelope.sender.is_verified_owner = true;
        envelope.received_at_ms.get_or_insert(now_ms);

        let dedupe_key = envelope
            .dedupe_key
            .as_deref()
            .map(str::trim)
            .filter(|key| !key.is_empty())
            .map(str::to_owned);

        self.store.with_immediate_tx(|tx| {
            if !is_owner_in_conn(tx, &channel_id, &sender_id)? {
                return Ok(AdmitOutcome::Dropped {
                    reason: "unpaired non-owner message dropped".to_owned(),
                });
            }
            if let Some(ref key) = dedupe_key
                && let Some(existing_receipt_id) =
                    lookup_active_dedupe(tx, &channel_id, key, now_ms)?
            {
                return Ok(AdmitOutcome::Deduplicated {
                    receipt_id: existing_receipt_id,
                });
            }

            let target_thread_key = canonical_thread_key(&envelope.thread)?;
            let event_id = Uuid::now_v7().to_string();
            let claim_id = format!("steered:{event_id}");
            let thread_json = serde_json::to_string(&envelope.thread).map_err(|error| {
                DaemonError::FatalStorage(format!("failed to serialize ThreadKey: {error}"))
            })?;
            let access_profile = AccessProfile::owner();
            let access_profile_json = serde_json::to_string(&access_profile).map_err(|error| {
                DaemonError::FatalStorage(format!("failed to serialize AccessProfile: {error}"))
            })?;
            let envelopes_json = serde_json::to_string(&vec![envelope]).map_err(|error| {
                DaemonError::FatalStorage(format!("failed to serialize InboundEnvelope: {error}"))
            })?;

            tx.execute(
                "INSERT INTO inbox_events (
                    event_id, claim_id, thread_key, thread_json, access_profile_json, coalesce_key,
                    envelopes_json, status, created_at_ms, updated_at_ms, ready_at_ms,
                    claimed_at_ms, completed_at_ms, attempt_count, recovered_from_crash,
                    signal_policy_json
                 ) VALUES (?1, ?2, ?3, ?4, ?5, NULL, ?6, 'completed', ?7, ?7, ?7, ?7, ?7, 1, 0, NULL)",
                params![
                    event_id,
                    claim_id,
                    target_thread_key,
                    thread_json,
                    access_profile_json,
                    envelopes_json,
                    now_ms,
                ],
            )
            .map_err(classify_sqlite_error)?;

            if let Some(ref key) = dedupe_key {
                record_dedupe_key(tx, &channel_id, key, &event_id, now_ms)?;
            }

            Ok(AdmitOutcome::Queued {
                receipt_id: event_id,
                access_profile,
                ready_at_ms: now_ms,
            })
        })
    }

    /// Host-only trusted admission seam for daemon-internal events (`GlobalTimerTicker`,
    /// `daemon.sock` OS-user authenticated CLI commands). Never exposed through [`InboxSink`].
    pub fn admit_trusted(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<AdmitOutcome, DaemonError> {
        let outcome = self
            .store
            .with_immediate_tx(|tx| admit_trusted_in_tx(tx, envelope, now_ms))?;
        if matches!(
            outcome,
            AdmitOutcome::Queued { .. } | AdmitOutcome::Coalesced { .. }
        ) {
            self.store.notify_wake();
        }
        Ok(outcome)
    }

    /// Enqueues a matched `dispatch: wake` signal batch onto the isolated `signal:<rule_id>:<bucket_id>` thread.
    pub fn enqueue_signal_wake(
        &self,
        envelope: InboundEnvelope,
        policy: &SignalExecutionPolicy,
        window_ms: u64,
        now_ms: i64,
    ) -> Result<AdmitOutcome, DaemonError> {
        if policy.dispatch != SignalDispatch::Wake {
            return Err(DaemonError::InvalidInput(
                "enqueue_signal_wake requires SignalDispatch::Wake policy".to_owned(),
            ));
        }
        let bucket_id = policy
            .coalesce_bucket_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                DaemonError::InvalidInput(
                    "enqueue_signal_wake requires non-empty coalesce_bucket_id".to_owned(),
                )
            })?;
        let signal_thread = ThreadKey::thread("signal", &policy.rule_id, bucket_id);
        let outcome = self.store.with_immediate_tx(|tx| {
            enqueue_signal_in_tx(tx, envelope, &signal_thread, policy, window_ms, now_ms)
        })?;
        if matches!(
            outcome,
            AdmitOutcome::Queued { .. } | AdmitOutcome::Coalesced { .. }
        ) {
            self.store.notify_wake();
        }
        Ok(outcome)
    }

    /// Enqueues a matched `dispatch: forward` signal batch onto `signal-forward:<rule_id>:<coalesce_key>`.
    pub fn enqueue_signal_forward(
        &self,
        envelope: InboundEnvelope,
        policy: &SignalExecutionPolicy,
        window_ms: u64,
        now_ms: i64,
    ) -> Result<AdmitOutcome, DaemonError> {
        if policy.dispatch != SignalDispatch::Forward {
            return Err(DaemonError::InvalidInput(
                "enqueue_signal_forward requires SignalDispatch::Forward policy".to_owned(),
            ));
        }
        let default_key = format!("signal:{}", policy.rule_id);
        let ckey = policy
            .coalesce_key
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&default_key);
        let signal_thread = ThreadKey::thread("signal-forward", &policy.rule_id, ckey);
        let outcome = self.store.with_immediate_tx(|tx| {
            enqueue_signal_in_tx(tx, envelope, &signal_thread, policy, window_ms, now_ms)
        })?;
        if matches!(
            outcome,
            AdmitOutcome::Queued { .. } | AdmitOutcome::Coalesced { .. }
        ) {
            self.store.notify_wake();
        }
        Ok(outcome)
    }

    /// Returns the earliest `ready_at_ms` among pending inbox events, if any.
    pub fn next_pending_ready_at_ms(&self) -> Result<Option<i64>, DaemonError> {
        self.store.with_read_conn(|conn| {
            conn.query_row(
                "SELECT MIN(ready_at_ms) FROM inbox_events WHERE status = 'pending'",
                [],
                |row| row.get::<_, Option<i64>>(0),
            )
            .map_err(classify_sqlite_error)
        })
    }

    /// Claims the oldest ready pending Inbox batch whose `ThreadKey` has no active lease,
    /// provided total active claims across all threads is strictly below `max_active`.
    pub fn claim_next_ready(
        &self,
        now_ms: i64,
        max_active: usize,
    ) -> Result<Option<InboxClaim>, DaemonError> {
        if max_active == 0 {
            return Ok(None);
        }

        // Fast read-only precheck avoids opening a `BEGIN IMMEDIATE` write transaction
        // on idle ticks when no ready pending inbox events exist.
        let has_ready = self.store.with_conn(|conn| {
            conn.query_row(
                "SELECT EXISTS(
                    SELECT 1 FROM inbox_events
                    WHERE status = 'pending'
                      AND ready_at_ms <= ?1
                )",
                params![now_ms],
                |row| row.get::<_, i64>(0),
            )
            .map(|flag| flag != 0)
            .map_err(classify_sqlite_error)
        })?;
        if !has_ready {
            return Ok(None);
        }

        self.store.with_immediate_tx(|tx| {
            let active_count: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM inbox_events WHERE status = 'claimed'",
                    [],
                    |row| row.get(0),
                )
                .map_err(classify_sqlite_error)?;
            let active_usize = usize::try_from(active_count).unwrap_or(usize::MAX);
            if active_usize >= max_active {
                return Ok(None);
            }

            let candidate = tx
                .query_row(
                    "SELECT seq, event_id, thread_key, thread_json, access_profile_json, coalesce_key,
                            envelopes_json, created_at_ms, ready_at_ms, attempt_count,
                            recovered_from_crash, signal_policy_json
                     FROM inbox_events AS candidate
                     WHERE candidate.status = 'pending'
                       AND candidate.ready_at_ms <= ?1
                       AND NOT EXISTS (
                           SELECT 1
                           FROM inbox_events AS active
                           WHERE active.thread_key = candidate.thread_key
                             AND active.status = 'claimed'
                       )
                     ORDER BY candidate.ready_at_ms ASC, candidate.seq ASC
                     LIMIT 1",
                    params![now_ms],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, String>(4)?,
                            row.get::<_, Option<String>>(5)?,
                            row.get::<_, String>(6)?,
                            row.get::<_, i64>(7)?,
                            row.get::<_, i64>(8)?,
                            row.get::<_, i64>(9)?,
                            row.get::<_, i64>(10)?,
                            row.get::<_, Option<String>>(11)?,
                        ))
                    },
                )
                .optional()
                .map_err(classify_sqlite_error)?;

            let Some((
                seq,
                event_id,
                thread_key,
                thread_json,
                access_profile_json,
                coalesce_key,
                envelopes_json,
                created_at_ms,
                ready_at_ms,
                prev_attempts,
                recovered_flag,
                signal_policy_json,
            )) = candidate
            else {
                return Ok(None);
            };

            let thread: ThreadKey = serde_json::from_str(&thread_json).map_err(|error| {
                DaemonError::FatalStorage(format!(
                    "corrupt inbox_events.thread_json for {event_id}: {error}"
                ))
            })?;
            let access_profile: AccessProfile = serde_json::from_str(&access_profile_json)
                .map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "corrupt inbox_events.access_profile_json for {event_id}: {error}"
                    ))
                })?;
            let mut envelopes: Vec<InboundEnvelope> =
                serde_json::from_str(&envelopes_json).map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "corrupt inbox_events.envelopes_json for {event_id}: {error}"
                    ))
                })?;
            let signal_policy: Option<SignalExecutionPolicy> = match signal_policy_json {
                Some(raw) => Some(serde_json::from_str(&raw).map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "corrupt inbox_events.signal_policy_json for {event_id}: {error}"
                    ))
                })?),
                None => None,
            };

            // Coalesce contiguous ready same-thread pure-`Prompt` backlog rows into a single claim
            // while never reordering across non-`Prompt` events (`Control`, `ApprovalDecision`,
            // `Alert`, `TimerWake`, or signal wakes).
            let mut absorbed_seqs: Vec<i64> = Vec::new();
            let is_pure_prompt_claim = signal_policy.is_none()
                && !envelopes.is_empty()
                && envelopes
                    .iter()
                    .all(|env| matches!(env.kind, InboundKind::Prompt { .. }));
            if is_pure_prompt_claim && envelopes.len() < MAX_COALESCED_PROMPTS {
                let mut stmt = tx
                    .prepare_cached(
                        "SELECT seq, event_id, access_profile_json, envelopes_json,
                                ready_at_ms, signal_policy_json
                         FROM inbox_events
                         WHERE thread_key = ?1
                           AND status = 'pending'
                           AND seq > ?2
                         ORDER BY seq ASC",
                    )
                    .map_err(classify_sqlite_error)?;
                let rows = stmt
                    .query_map(params![thread_key, seq], |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, String>(3)?,
                            row.get::<_, i64>(4)?,
                            row.get::<_, Option<String>>(5)?,
                        ))
                    })
                    .map_err(classify_sqlite_error)?;
                let mut pending_followers = Vec::new();
                for row in rows {
                    pending_followers.push(row.map_err(classify_sqlite_error)?);
                }
                drop(stmt);

                for (
                    next_seq,
                    next_event_id,
                    next_access_profile_json,
                    next_envelopes_json,
                    next_ready_at_ms,
                    next_signal_policy_json,
                ) in pending_followers
                {
                    if next_ready_at_ms > now_ms
                        || next_signal_policy_json.is_some()
                        || next_access_profile_json != access_profile_json
                    {
                        break;
                    }
                    let next_envelopes: Vec<InboundEnvelope> =
                        serde_json::from_str(&next_envelopes_json).map_err(|error| {
                            DaemonError::FatalStorage(format!(
                                "corrupt inbox_events.envelopes_json for {next_event_id}: {error}"
                            ))
                        })?;
                    if next_envelopes.is_empty()
                        || !next_envelopes
                            .iter()
                            .all(|env| matches!(env.kind, InboundKind::Prompt { .. }))
                        || envelopes.len().saturating_add(next_envelopes.len())
                            > MAX_COALESCED_PROMPTS
                    {
                        break;
                    }
                    envelopes.extend(next_envelopes);
                    absorbed_seqs.push(next_seq);
                    if envelopes.len() >= MAX_COALESCED_PROMPTS {
                        break;
                    }
                }
            }

            let claim_id = Uuid::now_v7().to_string();
            let attempt_count_i64 = prev_attempts.saturating_add(1);
            if absorbed_seqs.is_empty() {
                tx.execute(
                    "UPDATE inbox_events
                     SET status = 'claimed',
                         claim_id = ?1,
                         claimed_at_ms = ?2,
                         updated_at_ms = ?2,
                         attempt_count = ?3
                     WHERE seq = ?4 AND status = 'pending'",
                    params![claim_id, now_ms, attempt_count_i64, seq],
                )
                .map_err(classify_sqlite_error)?;
            } else {
                let merged_envelopes_json = serde_json::to_string(&envelopes).map_err(|error| {
                    DaemonError::FatalStorage(format!(
                        "failed to serialize coalesced prompt claim: {error}"
                    ))
                })?;
                tx.execute(
                    "UPDATE inbox_events
                     SET status = 'claimed',
                         claim_id = ?1,
                         envelopes_json = ?2,
                         claimed_at_ms = ?3,
                         updated_at_ms = ?3,
                         attempt_count = ?4
                     WHERE seq = ?5 AND status = 'pending'",
                    params![
                        claim_id,
                        merged_envelopes_json,
                        now_ms,
                        attempt_count_i64,
                        seq
                    ],
                )
                .map_err(classify_sqlite_error)?;
                for absorbed_seq in absorbed_seqs {
                    tx.execute(
                        "UPDATE inbox_events
                         SET status = 'completed',
                             claim_id = NULL,
                             claimed_at_ms = ?1,
                             completed_at_ms = ?1,
                             updated_at_ms = ?1,
                             attempt_count = attempt_count + 1
                         WHERE seq = ?2 AND status = 'pending'",
                        params![now_ms, absorbed_seq],
                    )
                    .map_err(classify_sqlite_error)?;
                }
            }

            Ok(Some(InboxClaim {
                claim_id,
                event_id,
                thread,
                access_profile,
                envelopes,
                coalesce_key,
                created_at_ms,
                ready_at_ms,
                claimed_at_ms: now_ms,
                attempt_count: u32::try_from(attempt_count_i64).unwrap_or(u32::MAX),
                recovered_from_crash: recovered_flag != 0,
                signal_policy,
            }))
        })
    }

    /// Marks an active lease completed, releasing the `ThreadKey` for subsequent queued runs.
    ///
    /// Idempotent when `claim_id` was already settled by the session host.
    pub fn complete_claim(&self, claim_id: &str, now_ms: i64) -> Result<(), DaemonError> {
        let claim_id = require_non_empty(claim_id, "claim_id")?;
        self.store.with_immediate_tx(|tx| {
            tx.execute(
                "UPDATE inbox_events
                 SET status = 'completed',
                     completed_at_ms = ?1,
                     updated_at_ms = ?1
                 WHERE claim_id = ?2 AND status = 'claimed'",
                params![now_ms, claim_id],
            )
            .map_err(classify_sqlite_error)?;
            Ok(())
        })
    }

    /// Releases an interrupted in-flight `'claimed'` lease back to `'pending'` recovery state
    /// during graceful daemon shutdown so the work is preserved for the next daemon boot.
    pub fn release_claim_for_recovery(
        &self,
        claim_id: &str,
        now_ms: i64,
    ) -> Result<bool, DaemonError> {
        let claim_id = require_non_empty(claim_id, "claim_id")?;
        let released = self.store.with_immediate_tx(|tx| {
            let updated = tx
                .execute(
                    "UPDATE inbox_events
                     SET status = 'pending',
                         claim_id = NULL,
                         claimed_at_ms = NULL,
                         recovered_from_crash = 1,
                         ready_at_ms = MIN(ready_at_ms, ?1),
                         updated_at_ms = ?1
                     WHERE claim_id = ?2 AND status = 'claimed'",
                    params![now_ms, claim_id],
                )
                .map_err(classify_sqlite_error)?;
            Ok(updated > 0)
        })?;
        if released {
            self.store.notify_wake();
        }
        Ok(released)
    }

    /// Transitions any orphaned `'claimed'` leases left over from an abnormal daemon termination
    /// back into `'pending'` recovery state (while settling at-most-once pure `TimerWake` claims
    /// as `'completed'` instead of replaying them unlocked). Returns the number of re-queued claims.
    pub fn recover_orphaned_claims(&self, now_ms: i64) -> Result<usize, DaemonError> {
        let recovered = self.store.with_immediate_tx(|tx| {
            let mut stmt = tx
                .prepare_cached(
                    "SELECT seq, envelopes_json
                     FROM inbox_events
                     WHERE status = 'claimed'",
                )
                .map_err(classify_sqlite_error)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
                })
                .map_err(classify_sqlite_error)?;
            let mut claimed_rows = Vec::new();
            for row in rows {
                claimed_rows.push(row.map_err(classify_sqlite_error)?);
            }
            drop(stmt);

            let mut recovered = 0usize;
            for (seq, envelopes_json) in claimed_rows {
                let is_at_most_once_timer = serde_json::from_str::<Vec<InboundEnvelope>>(
                    &envelopes_json,
                )
                .is_ok_and(|envelopes| {
                    !envelopes.is_empty()
                        && envelopes
                            .iter()
                            .all(|env| matches!(env.kind, InboundKind::TimerWake { .. }))
                });
                if is_at_most_once_timer {
                    tx.execute(
                        "UPDATE inbox_events
                         SET status = 'completed',
                             completed_at_ms = ?1,
                             updated_at_ms = ?1
                         WHERE seq = ?2 AND status = 'claimed'",
                        params![now_ms, seq],
                    )
                    .map_err(classify_sqlite_error)?;
                } else {
                    let updated = tx
                        .execute(
                            "UPDATE inbox_events
                             SET status = 'pending',
                                 claim_id = NULL,
                                 claimed_at_ms = NULL,
                                 recovered_from_crash = 1,
                                 ready_at_ms = MIN(ready_at_ms, ?1),
                                 updated_at_ms = ?1
                             WHERE seq = ?2 AND status = 'claimed'",
                            params![now_ms, seq],
                        )
                        .map_err(classify_sqlite_error)?;
                    recovered += updated;
                }
            }
            Ok(recovered)
        })?;
        if recovered > 0 {
            self.store.notify_wake();
        }
        Ok(recovered)
    }

    /// Alias for [`Self::recover_orphaned_claims`].
    pub fn recover_running_claims(&self, now_ms: i64) -> Result<usize, DaemonError> {
        self.recover_orphaned_claims(now_ms)
    }

    /// Snapshots `pending`, `claimed`, and `completed` row counts in `inbox_events`.
    pub fn queue_counts(&self) -> Result<InboxQueueCounts, DaemonError> {
        self.store.with_read_conn(|conn| {
            let mut stmt = conn
                .prepare_cached("SELECT status, COUNT(*) FROM inbox_events GROUP BY status")
                .map_err(classify_sqlite_error)?;
            let mut rows = stmt.query([]).map_err(classify_sqlite_error)?;
            let mut counts = InboxQueueCounts::default();
            while let Some(row) = rows.next().map_err(classify_sqlite_error)? {
                let status: String = row.get(0).map_err(classify_sqlite_error)?;
                let count_i64: i64 = row.get(1).map_err(classify_sqlite_error)?;
                let count = usize::try_from(count_i64).unwrap_or(0);
                match status.as_str() {
                    "pending" => counts.pending = count,
                    "claimed" => counts.claimed = count,
                    "completed" => counts.completed = count,
                    _ => {}
                }
            }
            Ok(counts)
        })
    }
}

#[async_trait]
impl InboxSink for DurableInbox {
    async fn admit(&self, envelope: InboundEnvelope) -> Result<InboxReceipt, InboxAdmitError> {
        match DurableInbox::admit(self, envelope, pi_core::time::unix_timestamp_ms()) {
            Ok(outcome) => Ok(outcome.to_receipt()),
            Err(DaemonError::InvalidInput(message)) => Err(InboxAdmitError::Rejected(message)),
            Err(error) => Err(InboxAdmitError::Storage(error.to_string())),
        }
    }
}

pub(crate) fn admit_trusted_in_tx(
    tx: &Transaction<'_>,
    mut envelope: InboundEnvelope,
    now_ms: i64,
) -> Result<AdmitOutcome, DaemonError> {
    let channel_id =
        require_non_empty(&envelope.thread.channel_id, "thread.channel_id")?.to_owned();
    let conversation_id =
        require_non_empty(&envelope.thread.conversation_id, "thread.conversation_id")?.to_owned();
    let sender_id =
        require_non_empty(&envelope.sender.external_user_id, "sender.external_user_id")?.to_owned();

    envelope.thread.channel_id = channel_id;
    envelope.thread.conversation_id = conversation_id;
    envelope.sender.external_user_id = sender_id;
    envelope.sender.is_verified_owner = true;
    envelope.received_at_ms.get_or_insert(now_ms);

    let dedupe_key = envelope
        .dedupe_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned);

    persist_authorized_envelope_in_tx(
        tx,
        envelope,
        AccessProfile::owner(),
        dedupe_key.as_deref(),
        0,
        now_ms,
    )
}

pub(crate) fn canonical_thread_key(thread: &ThreadKey) -> Result<String, DaemonError> {
    serde_json::to_string(&(
        &thread.channel_id,
        &thread.conversation_id,
        &thread.thread_id,
    ))
    .map_err(|error| {
        DaemonError::FatalStorage(format!("failed to serialize canonical ThreadKey: {error}"))
    })
}

pub(crate) fn lookup_active_dedupe_in_tx(
    tx: &Transaction<'_>,
    channel_id: &str,
    dedupe_key: &str,
    now_ms: i64,
) -> Result<Option<String>, DaemonError> {
    lookup_active_dedupe(tx, channel_id, dedupe_key, now_ms)
}

pub(crate) fn has_active_signal_coalesce_batch_in_tx(
    tx: &Transaction<'_>,
    signal_thread: &ThreadKey,
    coalesce_key: &str,
    now_ms: i64,
) -> Result<bool, DaemonError> {
    let thread_key = canonical_thread_key(signal_thread)?;
    let access_profile_json =
        serde_json::to_string(&AccessProfile::owner_background()).map_err(|error| {
            DaemonError::FatalStorage(format!("failed to serialize AccessProfile: {error}"))
        })?;
    Ok(find_active_coalesce_batch_in_tx(
        tx,
        &thread_key,
        coalesce_key,
        &access_profile_json,
        true,
        now_ms,
    )?
    .is_some())
}

pub(crate) fn enqueue_signal_in_tx(
    tx: &Transaction<'_>,
    mut envelope: InboundEnvelope,
    signal_thread: &ThreadKey,
    policy: &SignalExecutionPolicy,
    window_ms: u64,
    now_ms: i64,
) -> Result<AdmitOutcome, DaemonError> {
    let source_channel_id =
        require_non_empty(&envelope.thread.channel_id, "thread.channel_id")?.to_owned();
    let source_conversation_id =
        require_non_empty(&envelope.thread.conversation_id, "thread.conversation_id")?.to_owned();
    let sender_id =
        require_non_empty(&envelope.sender.external_user_id, "sender.external_user_id")?.to_owned();
    envelope.thread.channel_id = source_channel_id.clone();
    envelope.thread.conversation_id = source_conversation_id;
    envelope.sender.external_user_id = sender_id;
    envelope.sender.is_verified_owner = false;
    envelope.received_at_ms.get_or_insert(now_ms);

    let dedupe_key = envelope
        .dedupe_key
        .as_deref()
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned);

    let default_coalesce = format!("signal:{}", policy.rule_id);
    let coalesce_key = policy
        .coalesce_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(&default_coalesce)
        .to_owned();
    let delay_ms = i64::try_from(window_ms).unwrap_or(i64::MAX);

    persist_inbox_batch_in_tx(
        tx,
        envelope,
        signal_thread,
        AccessProfile::owner_background(),
        &source_channel_id,
        dedupe_key.as_deref(),
        Some(coalesce_key),
        window_ms > 0,
        delay_ms,
        Some(policy),
        now_ms,
    )
}

fn lookup_active_dedupe(
    tx: &Transaction<'_>,
    channel_id: &str,
    dedupe_key: &str,
    now_ms: i64,
) -> Result<Option<String>, DaemonError> {
    tx.execute(
        "DELETE FROM inbox_dedupe WHERE expires_at_ms <= ?1",
        params![now_ms],
    )
    .map_err(classify_sqlite_error)?;

    tx.query_row(
        "SELECT receipt_id
         FROM inbox_dedupe
         WHERE channel_id = ?1 AND dedupe_key = ?2 AND expires_at_ms > ?3",
        params![channel_id, dedupe_key, now_ms],
        |row| row.get(0),
    )
    .optional()
    .map_err(classify_sqlite_error)
}

fn record_dedupe_key(
    tx: &Transaction<'_>,
    channel_id: &str,
    dedupe_key: &str,
    receipt_id: &str,
    now_ms: i64,
) -> Result<(), DaemonError> {
    let expires_at_ms = now_ms.saturating_add(DEDUPE_TTL_MS);
    tx.execute(
        "INSERT OR REPLACE INTO inbox_dedupe (
            channel_id, dedupe_key, receipt_id, created_at_ms, expires_at_ms
         ) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![channel_id, dedupe_key, receipt_id, now_ms, expires_at_ms],
    )
    .map_err(classify_sqlite_error)?;
    Ok(())
}

fn persist_authorized_envelope_in_tx(
    tx: &Transaction<'_>,
    envelope: InboundEnvelope,
    access_profile: AccessProfile,
    dedupe_key: Option<&str>,
    prompt_debounce_ms: u64,
    now_ms: i64,
) -> Result<AdmitOutcome, DaemonError> {
    let channel_id = envelope.thread.channel_id.clone();
    let target_thread = envelope.thread.clone();
    let explicit_coalesce = envelope
        .kind
        .coalesce_key()
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .map(str::to_owned);
    let is_debounced_prompt = explicit_coalesce.is_none()
        && matches!(envelope.kind, InboundKind::Prompt { .. })
        && prompt_debounce_ms > 0
        && envelope.debounce_ms.is_none();
    let coalesce_key = if is_debounced_prompt {
        Some(PROMPT_BATCH_COALESCE_KEY.to_owned())
    } else {
        explicit_coalesce
    };
    let debounce_delay_ms = match envelope.debounce_ms {
        Some(ms) => i64::try_from(ms).unwrap_or(i64::MAX),
        None if is_debounced_prompt => i64::try_from(prompt_debounce_ms).unwrap_or(i64::MAX),
        None if coalesce_key.is_some() => DEFAULT_ALERT_COALESCE_WINDOW_MS,
        None => 0,
    };

    persist_inbox_batch_in_tx(
        tx,
        envelope,
        &target_thread,
        access_profile,
        &channel_id,
        dedupe_key,
        coalesce_key.clone(),
        coalesce_key.is_some(),
        debounce_delay_ms,
        None,
        now_ms,
    )
}

fn find_active_coalesce_batch_in_tx(
    tx: &Transaction<'_>,
    target_thread_key: &str,
    coalesce_key: &str,
    access_profile_json: &str,
    require_signal_policy: bool,
    now_ms: i64,
) -> Result<Option<(i64, String, String, i64)>, DaemonError> {
    let sql = if require_signal_policy {
        "SELECT seq, event_id, envelopes_json, ready_at_ms
         FROM inbox_events
         WHERE thread_key = ?1
           AND coalesce_key = ?2
           AND status = 'pending'
           AND access_profile_json = ?3
           AND signal_policy_json IS NOT NULL
           AND ?4 <= ready_at_ms
         ORDER BY seq DESC
         LIMIT 1"
    } else if coalesce_key == PROMPT_BATCH_COALESCE_KEY {
        // Never coalesce a prompt backward across an intervening non-Prompt event on this thread.
        "SELECT seq, event_id, envelopes_json, ready_at_ms
         FROM inbox_events AS batch
         WHERE batch.thread_key = ?1
           AND batch.coalesce_key = ?2
           AND batch.status = 'pending'
           AND batch.access_profile_json = ?3
           AND batch.signal_policy_json IS NULL
           AND ?4 <= batch.ready_at_ms
           AND NOT EXISTS (
               SELECT 1
               FROM inbox_events AS newer
               WHERE newer.thread_key = batch.thread_key
                 AND newer.status = 'pending'
                 AND newer.seq > batch.seq
           )
         ORDER BY batch.seq DESC
         LIMIT 1"
    } else {
        "SELECT seq, event_id, envelopes_json, ready_at_ms
         FROM inbox_events
         WHERE thread_key = ?1
           AND coalesce_key = ?2
           AND status = 'pending'
           AND access_profile_json = ?3
           AND signal_policy_json IS NULL
           AND ?4 <= ready_at_ms
         ORDER BY seq DESC
         LIMIT 1"
    };
    tx.query_row(
        sql,
        params![target_thread_key, coalesce_key, access_profile_json, now_ms],
        |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
            ))
        },
    )
    .optional()
    .map_err(classify_sqlite_error)
}

#[allow(clippy::too_many_arguments)]
fn persist_inbox_batch_in_tx(
    tx: &Transaction<'_>,
    envelope: InboundEnvelope,
    target_thread: &ThreadKey,
    access_profile: AccessProfile,
    dedupe_channel_id: &str,
    dedupe_key: Option<&str>,
    coalesce_key: Option<String>,
    attempt_coalesce_merge: bool,
    debounce_delay_ms: i64,
    signal_policy: Option<&SignalExecutionPolicy>,
    now_ms: i64,
) -> Result<AdmitOutcome, DaemonError> {
    if let Some(key) = dedupe_key
        && let Some(existing_receipt_id) = lookup_active_dedupe(tx, dedupe_channel_id, key, now_ms)?
    {
        return Ok(AdmitOutcome::Deduplicated {
            receipt_id: existing_receipt_id,
        });
    }

    let target_thread_key = canonical_thread_key(target_thread)?;
    let access_profile_json = serde_json::to_string(&access_profile).map_err(|error| {
        DaemonError::FatalStorage(format!("failed to serialize AccessProfile: {error}"))
    })?;
    let signal_policy_json = match signal_policy {
        Some(policy) => Some(serde_json::to_string(policy).map_err(|error| {
            DaemonError::FatalStorage(format!(
                "failed to serialize SignalExecutionPolicy: {error}"
            ))
        })?),
        None => None,
    };

    if attempt_coalesce_merge
        && let Some(ref ckey) = coalesce_key
        && let Some((seq, existing_event_id, existing_envelopes_json, existing_ready_at_ms)) =
            find_active_coalesce_batch_in_tx(
                tx,
                &target_thread_key,
                ckey,
                &access_profile_json,
                signal_policy.is_some(),
                now_ms,
            )?
    {
        let mut batch: Vec<InboundEnvelope> = serde_json::from_str(&existing_envelopes_json)
            .map_err(|error| {
                DaemonError::FatalStorage(format!(
                    "corrupt inbox_events.envelopes_json for {existing_event_id}: {error}"
                ))
            })?;
        let within_prompt_cap =
            ckey != PROMPT_BATCH_COALESCE_KEY || batch.len() < MAX_COALESCED_PROMPTS;
        if within_prompt_cap {
            batch.push(envelope);
            let batch_len = batch.len();
            let updated_envelopes_json = serde_json::to_string(&batch).map_err(|error| {
                DaemonError::FatalStorage(format!(
                    "failed to serialize coalesced envelope batch: {error}"
                ))
            })?;

            tx.execute(
                "UPDATE inbox_events
                 SET envelopes_json = ?1,
                     updated_at_ms = ?2
                 WHERE seq = ?3 AND status = 'pending'",
                params![updated_envelopes_json, now_ms, seq],
            )
            .map_err(classify_sqlite_error)?;

            if let Some(key) = dedupe_key {
                record_dedupe_key(tx, dedupe_channel_id, key, &existing_event_id, now_ms)?;
            }

            return Ok(AdmitOutcome::Coalesced {
                receipt_id: existing_event_id,
                access_profile,
                batch_len,
                ready_at_ms: existing_ready_at_ms,
            });
        }
    }

    let event_id = Uuid::now_v7().to_string();
    let ready_at_ms = now_ms.saturating_add(debounce_delay_ms);
    let thread_json = serde_json::to_string(target_thread).map_err(|error| {
        DaemonError::FatalStorage(format!("failed to serialize ThreadKey: {error}"))
    })?;
    let envelopes_json = serde_json::to_string(&vec![envelope]).map_err(|error| {
        DaemonError::FatalStorage(format!("failed to serialize InboundEnvelope: {error}"))
    })?;

    tx.execute(
        "INSERT INTO inbox_events (
            event_id, claim_id, thread_key, thread_json, access_profile_json, coalesce_key,
            envelopes_json, status, created_at_ms, updated_at_ms, ready_at_ms,
            claimed_at_ms, completed_at_ms, attempt_count, recovered_from_crash,
            signal_policy_json
         ) VALUES (?1, NULL, ?2, ?3, ?4, ?5, ?6, 'pending', ?7, ?7, ?8, NULL, NULL, 0, 0, ?9)",
        params![
            event_id,
            target_thread_key,
            thread_json,
            access_profile_json,
            coalesce_key,
            envelopes_json,
            now_ms,
            ready_at_ms,
            signal_policy_json,
        ],
    )
    .map_err(classify_sqlite_error)?;

    if let Some(key) = dedupe_key {
        record_dedupe_key(tx, dedupe_channel_id, key, &event_id, now_ms)?;
    }

    Ok(AdmitOutcome::Queued {
        receipt_id: event_id,
        access_profile,
        ready_at_ms,
    })
}
