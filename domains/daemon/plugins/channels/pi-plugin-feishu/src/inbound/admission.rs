use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use pi_channel_sdk::{
    ChannelPrincipal, ChannelRuntimeContext, InboundEnvelope, InboundKind, ThreadKey,
};
use tokio::sync::oneshot;

use super::command::build_inbound_kind;
use super::message_parse::parse_message_content;
use super::types::{FeishuMessage, is_six_digit_code};
use super::{
    ActiveThreadSet, BOT_IDENTITY_PROBE_TIMEOUT, FeishuInboundRouter, GUEST_SIGNAL_RECEIPT_PREFIX,
    PendingImageDebounce, RouterShared,
};
use crate::media::{DownloadBatchResult, MAX_ATTACHMENTS_PER_MESSAGE};
use crate::ws::WsDataDispatchOutcome;

impl FeishuInboundRouter {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn admit_interactive_message(
        &self,
        runtime: &ChannelRuntimeContext,
        message: FeishuMessage,
        message_id: String,
        thread: ThreadKey,
        sender: ChannelPrincipal,
        dedupe_key: String,
        received_at_ms: Option<i64>,
        bot_open_id: Option<&str>,
        record_active_thread: bool,
    ) -> WsDataDispatchOutcome {
        let parsed_content = parse_message_content(
            &message.message_type,
            message.content.as_deref().unwrap_or_default(),
            &message.mentions,
            bot_open_id,
        );

        if parsed_content.resources.is_empty() {
            let Some(kind) =
                build_inbound_kind(parsed_content.text, Vec::new(), parsed_content.notes)
            else {
                return WsDataDispatchOutcome::ok();
            };
            let env = assemble_envelope(
                thread,
                sender,
                kind,
                Some(dedupe_key),
                Some(message_id),
                received_at_ms,
            );
            finalize_admission(&self.shared, runtime, env, false, record_active_thread).await;
            return WsDataDispatchOutcome::ok();
        }

        // Message has attachments: use 1.2s fast-path budget and bounded async background fallback
        // so we NEVER violate Feishu's 3-second WS ACK hard ceiling.
        let Ok(permit) = Arc::clone(&self.shared.bg_download_permits).try_acquire_owned() else {
            let mut notes = parsed_content.notes;
            notes.push(
                "[Attachments skipped: Feishu inbound download concurrency limit reached]"
                    .to_owned(),
            );
            if let Some(kind) = build_inbound_kind(parsed_content.text, Vec::new(), notes) {
                let env = assemble_envelope(
                    thread,
                    sender,
                    kind,
                    Some(dedupe_key),
                    Some(message_id),
                    received_at_ms,
                );
                finalize_admission(&self.shared, runtime, env, false, record_active_thread).await;
            }
            return WsDataDispatchOutcome::ok();
        };

        let is_image_only_msg = message.message_type.trim().eq_ignore_ascii_case("image")
            && parsed_content.text.is_empty()
            && parsed_content.notes.is_empty();

        let (tx, mut rx) = oneshot::channel::<DownloadBatchResult>();
        let bg_shared = self.shared.clone();
        let bg_runtime = runtime.clone();
        let bg_thread = thread.clone();
        let bg_sender = sender.clone();
        let bg_text = parsed_content.text.clone();
        let bg_notes = parsed_content.notes.clone();
        let bg_dedupe = dedupe_key.clone();
        let bg_msg_id = message_id.clone();
        let bg_resources = parsed_content.resources;

        tokio::spawn(async move {
            let _permit = permit;
            let batch = bg_shared
                .attachments
                .download_message_resources(&bg_shared.auth, &bg_msg_id, &bg_resources)
                .await;

            // Race-free handoff: if the foreground caller already timed out and called `rx.close()`,
            // `tx.send(batch)` deterministically returns `Err(batch)` and we admit asynchronously here.
            if let Err(batch) = tx.send(batch) {
                let mut all_notes = bg_notes;
                all_notes.extend(batch.notes);
                let is_image_only =
                    is_image_only_msg && all_notes.is_empty() && !batch.attachments.is_empty();
                if let Some(kind) = build_inbound_kind(bg_text, batch.attachments, all_notes) {
                    let env = assemble_envelope(
                        bg_thread,
                        bg_sender,
                        kind,
                        Some(bg_dedupe),
                        Some(bg_msg_id),
                        received_at_ms,
                    );
                    finalize_admission(
                        &bg_shared,
                        &bg_runtime,
                        env,
                        is_image_only,
                        record_active_thread,
                    )
                    .await;
                }
            }
        });

        let fast_batch = match tokio::time::timeout(self.shared.fast_download_budget, &mut rx).await
        {
            Ok(Ok(batch)) => Some(batch),
            Ok(Err(_closed)) => None,
            Err(_elapsed) => {
                // Linearize handoff: close receiver first, then drain if sender won the race.
                rx.close();
                rx.try_recv().ok()
            }
        };

        if let Some(batch) = fast_batch {
            let mut all_notes = parsed_content.notes;
            all_notes.extend(batch.notes);
            let is_image_only =
                is_image_only_msg && all_notes.is_empty() && !batch.attachments.is_empty();
            if let Some(kind) =
                build_inbound_kind(parsed_content.text, batch.attachments, all_notes)
            {
                let env = assemble_envelope(
                    thread,
                    sender,
                    kind,
                    Some(dedupe_key),
                    Some(message_id),
                    received_at_ms,
                );
                finalize_admission(
                    &self.shared,
                    runtime,
                    env,
                    is_image_only,
                    record_active_thread,
                )
                .await;
            }
        }

        WsDataDispatchOutcome::ok()
    }

    pub(super) async fn resolve_bot_open_id_bounded(&self) -> Option<String> {
        if let Some(cached) = self.shared.auth.cached_bot_open_id().await {
            return Some(cached);
        }
        tokio::time::timeout(BOT_IDENTITY_PROBE_TIMEOUT, self.shared.auth.bot_open_id())
            .await
            .ok()
            .and_then(Result::ok)
            .flatten()
    }
}

async fn finalize_admission(
    shared: &RouterShared,
    runtime: &ChannelRuntimeContext,
    mut envelope: InboundEnvelope,
    is_image_only: bool,
    record_active_thread: bool,
) {
    let debounce_ms = shared.options.image_only_debounce_ms;

    if debounce_ms > 0 && matches!(envelope.kind, InboundKind::Prompt { .. }) {
        let key = (
            envelope.thread.clone(),
            envelope.sender.external_user_id.clone(),
        );

        if is_image_only {
            let generation = shared.debounce_gen_seq.fetch_add(1, Ordering::SeqCst);
            {
                let mut guard = shared.pending_image_debounces.lock().await;
                if let Some(existing) = guard.get_mut(&key) {
                    existing.generation = generation;
                    existing.record_active_thread |= record_active_thread;
                    if let (
                        InboundKind::Prompt {
                            attachments: existing_atts,
                            ..
                        },
                        InboundKind::Prompt {
                            attachments: new_atts,
                            ..
                        },
                    ) = (&mut existing.envelope.kind, &envelope.kind)
                    {
                        for att in new_atts {
                            if existing_atts.len() < MAX_ATTACHMENTS_PER_MESSAGE {
                                existing_atts.push(att.clone());
                            }
                        }
                    }
                    if envelope.external_message_id.is_some() {
                        existing.envelope.external_message_id = envelope.external_message_id;
                    }
                    if envelope.dedupe_key.is_some() {
                        existing.envelope.dedupe_key = envelope.dedupe_key;
                    }
                } else {
                    guard.insert(
                        key.clone(),
                        PendingImageDebounce {
                            generation,
                            envelope,
                            record_active_thread,
                        },
                    );
                }
            }

            let pending_map = Arc::clone(&shared.pending_image_debounces);
            let active_threads = Arc::clone(&shared.active_bot_threads);
            let runtime = runtime.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(debounce_ms)).await;
                let flushed = {
                    let mut guard = pending_map.lock().await;
                    if guard
                        .get(&key)
                        .is_some_and(|entry| entry.generation == generation)
                    {
                        guard.remove(&key)
                    } else {
                        None
                    }
                };
                if let Some(entry) = flushed {
                    admit_and_record_active(
                        &runtime,
                        &active_threads,
                        entry.envelope,
                        entry.record_active_thread,
                    )
                    .await;
                }
            });
            return;
        }

        // Do not merge buffered images into a 6-digit pairing code prompt.
        let is_pairing_code_prompt = matches!(
            &envelope.kind,
            InboundKind::Prompt { text, attachments, .. }
                if attachments.is_empty() && is_six_digit_code(text.trim())
        );

        // Non-image-only prompt: merge any buffered image-only attachments from the same user/thread.
        let buffered = if is_pairing_code_prompt {
            None
        } else {
            let mut guard = shared.pending_image_debounces.lock().await;
            guard.remove(&key)
        };
        if let Some(prev) = buffered {
            let merged_record = record_active_thread || prev.record_active_thread;
            if let (
                InboundKind::Prompt {
                    attachments: prev_atts,
                    ..
                },
                InboundKind::Prompt {
                    attachments: cur_atts,
                    ..
                },
            ) = (prev.envelope.kind, &mut envelope.kind)
            {
                let mut combined = prev_atts;
                for att in cur_atts.drain(..) {
                    if combined.len() < MAX_ATTACHMENTS_PER_MESSAGE {
                        combined.push(att);
                    }
                }
                *cur_atts = combined;
            }
            admit_and_record_active(runtime, &shared.active_bot_threads, envelope, merged_record)
                .await;
            return;
        }
    }

    admit_and_record_active(
        runtime,
        &shared.active_bot_threads,
        envelope,
        record_active_thread,
    )
    .await;
}

pub(super) async fn admit_and_record_active(
    runtime: &ChannelRuntimeContext,
    active_threads: &Arc<StdMutex<ActiveThreadSet>>,
    envelope: InboundEnvelope,
    record_active_thread: bool,
) {
    let thread_for_record = record_active_thread.then(|| envelope.thread.clone());
    let sender_id = envelope.sender.external_user_id.clone();
    if let Ok(receipt) = runtime.admit(envelope).await
        && !receipt.ignored
        && let Some(thread) = thread_for_record
    {
        if receipt.receipt_id.starts_with(GUEST_SIGNAL_RECEIPT_PREFIX) {
            active_threads
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .mark_guest_thread(thread);
        } else {
            record_active_thread_in_set(active_threads, &thread, Some(sender_id));
        }
    }
}

pub(super) fn record_active_thread_in_set(
    active_threads: &Arc<StdMutex<ActiveThreadSet>>,
    thread: &ThreadKey,
    owner_sender_id: Option<String>,
) {
    active_threads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert_owner(thread.clone(), owner_sender_id);
}

pub(super) fn assemble_envelope(
    thread: ThreadKey,
    sender: ChannelPrincipal,
    kind: InboundKind,
    dedupe_key: Option<String>,
    external_message_id: Option<String>,
    received_at_ms: Option<i64>,
) -> InboundEnvelope {
    let mut env = InboundEnvelope::new(thread, sender, kind);
    if let Some(key) = dedupe_key {
        env = env.with_dedupe_key(key);
    }
    if let Some(msg_id) = external_message_id {
        env = env.with_external_message_id(msg_id);
    }
    if let Some(ts) = received_at_ms {
        env = env.with_received_at_ms(ts);
    }
    env
}
