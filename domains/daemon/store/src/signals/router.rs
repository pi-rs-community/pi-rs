use std::sync::{Arc, RwLock};

use jiff::tz::TimeZone;
use pi_channel_sdk::{InboundEnvelope, InboundKind, OutboundLevel, ThreadKey};

use super::config::{SignalConfig, SignalRule};
use super::policy::{SignalDispatch, SignalOutputTarget};
use super::state::{
    SignalRuleStateRow, SignalRuleStatusSnapshot, SignalRuleStore, active_bucket_id_in_state,
    format_local_date, load_rule_state_in_conn, resolve_or_allocate_bucket_in_state,
    upsert_rule_state_in_tx,
};
use crate::inbox::pairing::require_non_empty;
use crate::inbox::{
    enqueue_signal_in_tx, has_active_signal_coalesce_batch_in_tx, lookup_active_dedupe_in_tx,
};
use crate::{AdmitOutcome, DaemonError, DurableInbox, DurableOutbox, OutboxEnqueueRequest};

/// Outcome of routing an [`InboundKind::ObservedSignal`] through [`SignalRouter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalRouteOutcome {
    pub admit_outcome: AdmitOutcome,
    pub matched_rule_id: Option<String>,
    pub dispatch: Option<SignalDispatch>,
    pub cap_reminder_enqueued: bool,
}

/// Hot-swappable, zero-token signal router matching [`InboundKind::ObservedSignal`] against
/// `<agent_dir>/signals.json` rules (First-Match Wins) with durable burst coalescing, cooldown,
/// and per-day wake limits.
#[derive(Clone)]
pub struct SignalRouter {
    config: Arc<RwLock<SignalConfig>>,
    rule_store: SignalRuleStore,
    inbox: DurableInbox,
    outbox: DurableOutbox,
    coalesce_window_override_ms: Option<u64>,
}

impl std::fmt::Debug for SignalRouter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let rule_count = self
            .config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .rules
            .len();
        f.debug_struct("SignalRouter")
            .field("rule_count", &rule_count)
            .field(
                "coalesce_window_override_ms",
                &self.coalesce_window_override_ms,
            )
            .finish_non_exhaustive()
    }
}

impl SignalRouter {
    pub fn new(config: SignalConfig, inbox: DurableInbox, outbox: DurableOutbox) -> Self {
        let rule_store = SignalRuleStore::new(inbox.store().clone());
        Self {
            config: Arc::new(RwLock::new(config)),
            rule_store,
            inbox,
            outbox,
            coalesce_window_override_ms: None,
        }
    }

    pub fn with_timezone(mut self, timezone: TimeZone) -> Self {
        self.rule_store = self.rule_store.with_timezone(timezone);
        self
    }

    /// Overrides the configured `coalesce.windowSeconds` in milliseconds (useful in tests).
    pub fn with_coalesce_window_override_ms(mut self, window_ms: u64) -> Self {
        self.coalesce_window_override_ms = Some(window_ms);
        self
    }

    pub fn rule_store(&self) -> &SignalRuleStore {
        &self.rule_store
    }

    pub fn config_snapshot(&self) -> SignalConfig {
        self.config
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Atomically replaces the live [`SignalConfig`] on `pi daemon reload`.
    pub fn reload(&self, next: SignalConfig) {
        let mut guard = self
            .config
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *guard = next;
    }

    pub fn list_rule_statuses(
        &self,
        now_ms: i64,
    ) -> Result<Vec<SignalRuleStatusSnapshot>, DaemonError> {
        let cfg = self.config_snapshot();
        self.rule_store.snapshot_rules(&cfg.rules, now_ms)
    }

    /// Routes an [`InboundKind::ObservedSignal`] envelope through the live rule table.
    ///
    /// - Unmatched signals drop immediately with zero SQLite operations.
    /// - First-Match Wins stops after the first matching enabled rule, even if paused,
    ///   in cooldown, or at daily cap.
    /// - Matched signals enqueue durably into `DurableInbox` (`signal:` virtual thread for `wake`,
    ///   `signal-forward:` virtual thread for `forward`).
    pub fn route_observed_signal(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<SignalRouteOutcome, DaemonError> {
        self.route_observed_signal_with_origin(envelope, false, now_ms)
    }

    /// Routes a verified non-owner group `@Bot` mention (converted by `NotifyingInboxSink` after
    /// `PairingService` confirmed `NotOwner`) strictly against `match.guestMentionBot: true` rules.
    ///
    /// External `ObservedSignal` payloads cannot enter this path and therefore cannot spoof
    /// `guestMentionBot: true`.
    pub fn route_guest_bot_mention(
        &self,
        envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<SignalRouteOutcome, DaemonError> {
        self.route_observed_signal_with_origin(envelope, true, now_ms)
    }

    /// Dispatches a Guest-originated one-way escalation directly to an explicitly configured
    /// standard `OwnerDm` `Wake` target rule (`ceiling.escalateToRule`), bypassing keyword matching
    /// while still enforcing target pause state, cooldown, daily wake cap, and coalescing.
    pub fn dispatch_escalated_rule(
        &self,
        target_rule_id: &str,
        mut envelope: InboundEnvelope,
        now_ms: i64,
    ) -> Result<SignalRouteOutcome, DaemonError> {
        let (channel_id, envelope_source_label) = normalize_signal_envelope(&mut envelope, now_ms)?;
        let target_rule: Option<SignalRule> = {
            let guard = self
                .config
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.rule(target_rule_id).cloned()
        };
        let Some(rule) = target_rule else {
            return Ok(SignalRouteOutcome {
                admit_outcome: AdmitOutcome::Dropped {
                    reason: format!("escalation target rule `{target_rule_id}` not found"),
                },
                matched_rule_id: None,
                dispatch: None,
                cap_reminder_enqueued: false,
            });
        };
        if !rule.enabled
            || rule.ceiling.isolation.is_guest()
            || rule.dispatch != SignalDispatch::Wake
            || rule.ceiling.output_target != SignalOutputTarget::OwnerDm
        {
            return Ok(SignalRouteOutcome {
                admit_outcome: AdmitOutcome::Dropped {
                    reason: format!(
                        "escalation target rule `{}` is not an enabled standard ownerDm wake rule",
                        rule.id
                    ),
                },
                matched_rule_id: Some(rule.id),
                dispatch: Some(rule.dispatch),
                cap_reminder_enqueued: false,
            });
        }
        self.route_signal_for_rule(rule, envelope, channel_id, envelope_source_label, now_ms)
    }

    fn route_observed_signal_with_origin(
        &self,
        mut envelope: InboundEnvelope,
        is_guest_bot_mention: bool,
        now_ms: i64,
    ) -> Result<SignalRouteOutcome, DaemonError> {
        let (channel_id, envelope_source_label) = normalize_signal_envelope(&mut envelope, now_ms)?;

        let matched_rule: Option<SignalRule> = {
            let guard = self
                .config
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard
                .find_first_matching_rule_with_origin(&envelope, is_guest_bot_mention)
                .cloned()
        };

        let Some(rule) = matched_rule else {
            return Ok(SignalRouteOutcome {
                admit_outcome: AdmitOutcome::Dropped {
                    reason: "no matching signal rule".to_owned(),
                },
                matched_rule_id: None,
                dispatch: None,
                cap_reminder_enqueued: false,
            });
        };

        self.route_signal_for_rule(rule, envelope, channel_id, envelope_source_label, now_ms)
    }

    fn route_signal_for_rule(
        &self,
        rule: SignalRule,
        envelope: InboundEnvelope,
        channel_id: String,
        envelope_source_label: Option<String>,
        now_ms: i64,
    ) -> Result<SignalRouteOutcome, DaemonError> {
        let dedupe_key = envelope
            .dedupe_key
            .as_deref()
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .map(str::to_owned);
        let coalesce_key = rule.extract_coalesce_key(&envelope);
        let window_ms = self
            .coalesce_window_override_ms
            .unwrap_or_else(|| rule.coalesce.window_seconds.saturating_mul(1_000));
        let tz = self.rule_store.timezone().cloned();

        struct TxSignalDecision {
            outcome: AdmitOutcome,
            cap_reminder: Option<(u32, String)>,
        }

        let decision = self.inbox.store().with_immediate_tx(|tx| {
            // 1. Check source-channel dedupe key first so redeliveries never consume cap/cooldown.
            if let Some(ref key) = dedupe_key
                && let Some(existing_receipt) =
                    lookup_active_dedupe_in_tx(tx, &channel_id, key, now_ms)?
            {
                return Ok(TxSignalDecision {
                    outcome: AdmitOutcome::Deduplicated {
                        receipt_id: existing_receipt,
                    },
                    cap_reminder: None,
                });
            }

            let mut state: SignalRuleStateRow = load_rule_state_in_conn(tx, &rule.id)?;

            // 2. Paused rules fail closed immediately with 0 inbox_events writes.
            if state.paused {
                return Ok(TxSignalDecision {
                    outcome: AdmitOutcome::Dropped {
                        reason: format!("signal rule `{}` is paused", rule.id),
                    },
                    cap_reminder: None,
                });
            }

            // 3. Inspect any existing unexpired bucket without mutating `state.buckets`, and check
            //    whether an active pending coalesce batch already exists within the burst window.
            let existing_coalesce_thread = if window_ms > 0 {
                match rule.dispatch {
                    SignalDispatch::Wake => {
                        active_bucket_id_in_state(&state, &coalesce_key, now_ms)
                            .map(|bucket| ThreadKey::thread("signal", &rule.id, bucket))
                    }
                    SignalDispatch::Forward => {
                        Some(ThreadKey::thread("signal-forward", &rule.id, &coalesce_key))
                    }
                }
            } else {
                None
            };

            // 4. If an active pending coalesce batch already exists within the window, join it
            //    without consuming an extra cooldown or daily wake slot.
            if let Some(signal_thread) = existing_coalesce_thread
                && has_active_signal_coalesce_batch_in_tx(
                    tx,
                    &signal_thread,
                    &coalesce_key,
                    now_ms,
                )?
            {
                let (resolved_thread, policy) = build_signal_route_target(
                    &rule,
                    &mut state,
                    &envelope.thread,
                    envelope_source_label.as_deref(),
                    &coalesce_key,
                    now_ms,
                );
                debug_assert_eq!(resolved_thread, signal_thread);
                state.last_matched_at_ms = Some(now_ms);
                state.updated_at_ms = now_ms;
                upsert_rule_state_in_tx(tx, &state)?;
                let admit_outcome = enqueue_signal_in_tx(
                    tx,
                    envelope,
                    &resolved_thread,
                    &policy,
                    window_ms,
                    now_ms,
                )?;
                return Ok(TxSignalDecision {
                    outcome: admit_outcome,
                    cap_reminder: None,
                });
            }

            // 5. Cooldown check for a new batch trigger.
            let cooldown_ms = i64::try_from(rule.limits.cooldown_seconds)
                .unwrap_or(i64::MAX)
                .saturating_mul(1_000);
            if cooldown_ms > 0
                && let Some(last_ms) = state.last_triggered_at_ms
                && now_ms < last_ms.saturating_add(cooldown_ms)
            {
                state.last_matched_at_ms = Some(now_ms);
                state.updated_at_ms = now_ms;
                upsert_rule_state_in_tx(tx, &state)?;
                return Ok(TxSignalDecision {
                    outcome: AdmitOutcome::Dropped {
                        reason: format!("signal rule `{}` is in cooldown", rule.id),
                    },
                    cap_reminder: None,
                });
            }

            // 6. Local-date YYYY-MM-DD daily limit check (`maxWakesPerDay`).
            let today_local = format_local_date(now_ms, tz.as_ref())?;
            let wakes_today = if state.wake_date_local.as_deref() == Some(today_local.as_str()) {
                state.wakes_today
            } else {
                0
            };

            if wakes_today >= rule.limits.max_wakes_per_day {
                let first_hit_today =
                    state.cap_notified_date_local.as_deref() != Some(today_local.as_str());
                state.last_matched_at_ms = Some(now_ms);
                state.wake_date_local = Some(today_local.clone());
                state.wakes_today = wakes_today;
                state.updated_at_ms = now_ms;
                upsert_rule_state_in_tx(tx, &state)?;
                return Ok(TxSignalDecision {
                    outcome: AdmitOutcome::Dropped {
                        reason: format!(
                            "signal rule `{}` reached daily limit ({}/{})",
                            rule.id, wakes_today, rule.limits.max_wakes_per_day
                        ),
                    },
                    cap_reminder: first_hit_today
                        .then_some((rule.limits.max_wakes_per_day, today_local)),
                });
            }

            // 7. Admit new signal batch: allocate/reuse bucket only after passing cooldown & cap.
            let (signal_thread, policy) = build_signal_route_target(
                &rule,
                &mut state,
                &envelope.thread,
                envelope_source_label.as_deref(),
                &coalesce_key,
                now_ms,
            );
            state.last_matched_at_ms = Some(now_ms);
            state.last_triggered_at_ms = Some(now_ms);
            state.wake_date_local = Some(today_local);
            state.wakes_today = wakes_today.saturating_add(1);
            state.updated_at_ms = now_ms;
            upsert_rule_state_in_tx(tx, &state)?;

            let admit_outcome =
                enqueue_signal_in_tx(tx, envelope, &signal_thread, &policy, window_ms, now_ms)?;

            Ok(TxSignalDecision {
                outcome: admit_outcome,
                cap_reminder: None,
            })
        })?;

        let mut cap_reminder_enqueued = false;
        if let Some((cap, today_local)) = decision.cap_reminder {
            let reminder = OutboxEnqueueRequest::to_default_owner(
                OutboundLevel::Digest,
                format!(
                    "规则 `{}` 今日已达唤醒上限 ({cap}/{cap})，后续信号已暂缓至明日。",
                    rule.id
                ),
            )
            .with_title(format!("Signal limit reached: {}", rule.id))
            .with_topic_key(format!("signal-cap:{}:{today_local}", rule.id));
            match self.outbox.enqueue(reminder, now_ms) {
                Ok(_) => {
                    cap_reminder_enqueued = true;
                    if let Err(err) = self.inbox.store().with_immediate_tx(|tx| {
                        let mut state = load_rule_state_in_conn(tx, &rule.id)?;
                        state.cap_notified_date_local = Some(today_local.clone());
                        state.updated_at_ms = now_ms;
                        upsert_rule_state_in_tx(tx, &state)
                    }) && err.is_fatal_storage()
                    {
                        return Err(err);
                    }
                }
                Err(err) if err.is_fatal_storage() => return Err(err),
                Err(_) => {}
            }
        }

        Ok(SignalRouteOutcome {
            admit_outcome: decision.outcome,
            matched_rule_id: Some(rule.id),
            dispatch: Some(rule.dispatch),
            cap_reminder_enqueued,
        })
    }
}

fn build_signal_route_target(
    rule: &SignalRule,
    state: &mut SignalRuleStateRow,
    source_thread: &ThreadKey,
    envelope_source_label: Option<&str>,
    coalesce_key: &str,
    now_ms: i64,
) -> (ThreadKey, super::policy::SignalExecutionPolicy) {
    let (signal_thread, bucket_id) = match rule.dispatch {
        SignalDispatch::Wake => {
            let bucket = resolve_or_allocate_bucket_in_state(state, coalesce_key, now_ms);
            let thread = ThreadKey::thread("signal", &rule.id, &bucket);
            (thread, Some(bucket))
        }
        SignalDispatch::Forward => {
            let thread = ThreadKey::thread("signal-forward", &rule.id, coalesce_key);
            (thread, None)
        }
    };
    let policy = rule.build_execution_policy(
        source_thread.clone(),
        envelope_source_label,
        coalesce_key.to_owned(),
        bucket_id,
    );
    (signal_thread, policy)
}

fn normalize_signal_envelope(
    envelope: &mut InboundEnvelope,
    now_ms: i64,
) -> Result<(String, Option<String>), DaemonError> {
    let channel_id =
        require_non_empty(&envelope.thread.channel_id, "thread.channel_id")?.to_owned();
    let conversation_id =
        require_non_empty(&envelope.thread.conversation_id, "thread.conversation_id")?.to_owned();
    let sender_id =
        require_non_empty(&envelope.sender.external_user_id, "sender.external_user_id")?.to_owned();
    envelope.thread.channel_id = channel_id.clone();
    envelope.thread.conversation_id = conversation_id;
    envelope.thread.thread_id = envelope
        .thread
        .thread_id
        .take()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    envelope.sender.external_user_id = sender_id;
    envelope.received_at_ms.get_or_insert(now_ms);

    let envelope_source_label = match &envelope.kind {
        InboundKind::ObservedSignal { source_label, .. } => source_label.clone(),
        _ => {
            return Err(DaemonError::InvalidInput(
                "SignalRouter requires InboundKind::ObservedSignal".to_owned(),
            ));
        }
    };
    Ok((channel_id, envelope_source_label))
}
