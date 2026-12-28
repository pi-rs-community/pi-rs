use std::sync::atomic::Ordering;
use std::time::Instant;

use pi_channel_sdk::{
    ChannelDeliveryError, ChannelLogLevel, LiveProgressTarget, RunProgressStage, RunProgressView,
};
use pi_contract::AbortSignal;
use serde_json::json;

use super::cardkit::{is_cardkit_permission_error, resolve_destination, serialize_card_json};
use super::{ActiveCardMode, ActiveProgressCard, FeishuOutbound, ThreadProgressSlot};
use crate::FeishuCardMode;
use crate::cards::{
    ASSISTANT_BODY_ELEMENT_ID, PROGRESS_STATUS_ELEMENT_ID, build_streaming_progress_card_json,
    format_progress_body_markdown, format_progress_status_markdown,
};

impl FeishuOutbound {
    pub(super) async fn handle_terminal_progress(
        &self,
        slot: &mut ThreadProgressSlot,
        target: &LiveProgressTarget,
        snapshot: &RunProgressView,
        signal: &AbortSignal,
    ) -> Result<(), ChannelDeliveryError> {
        if slot.is_run_retired(&target.run_id) {
            return if signal.is_aborted() {
                Err(ChannelDeliveryError::Aborted)
            } else {
                Ok(())
            };
        }

        let matches_active = slot
            .active
            .as_ref()
            .is_some_and(|card| card.run_id == target.run_id);
        if !matches_active {
            return if signal.is_aborted() {
                Err(ChannelDeliveryError::Aborted)
            } else {
                Ok(())
            };
        }

        let mut active = slot.active.take().expect("checked matches_active");
        let keep_for_direct_reply = snapshot.stage == RunProgressStage::Completed;
        let terminal_card = build_streaming_progress_card_json(target, snapshot, false);

        let (replace_ok, result) = match active.mode {
            ActiveCardMode::CardKit => {
                let card_id = active
                    .card_id
                    .as_deref()
                    .expect("CardKit active card always has card_id")
                    .to_owned();
                let replace_seq = active.next_sequence();
                let replace_res = self
                    .cardkit_replace_card(&card_id, &terminal_card, replace_seq, signal)
                    .await;

                // Review Focus #5: ALWAYS attempt to close `streaming_mode: false` on every
                // terminal transition, even if `PUT /cardkit/v1/cards/:card_id` failed or `signal`
                // was already aborted! Only latch `streaming_closed = true` when close succeeded.
                let close_res = if !active.streaming_closed {
                    let close_seq = active.next_sequence();
                    let res = self
                        .cardkit_close_streaming_mode_guaranteed(&card_id, close_seq)
                        .await;
                    if res.is_ok() {
                        active.streaming_closed = true;
                    }
                    res
                } else {
                    Ok(())
                };

                let replace_ok = replace_res.is_ok();
                let combined = match (replace_res, close_res) {
                    (Err(err), close) => {
                        if let Err(close_err) = close {
                            let _ = self.map_api_error("cardkit_close_streaming_mode", &close_err);
                        }
                        Err(self.map_api_error("cardkit_replace_card", &err))
                    }
                    (Ok(()), Err(err)) => {
                        Err(self.map_api_error("cardkit_close_streaming_mode", &err))
                    }
                    (Ok(()), Ok(())) => Ok(()),
                };
                (replace_ok, combined)
            }
            ActiveCardMode::Patch => {
                let patch_res = self
                    .patch_im_message_card(&active.message_id, &terminal_card, signal)
                    .await;
                let replace_ok = patch_res.is_ok();
                if replace_ok {
                    active.streaming_closed = true;
                }
                (
                    replace_ok,
                    patch_res.map_err(|err| self.map_api_error("patch_im_message_card", &err)),
                )
            }
        };

        if keep_for_direct_reply && replace_ok {
            active.completed = true;
            active.last_update_at = Instant::now();
            slot.active = Some(active);
        } else if !keep_for_direct_reply {
            slot.record_retired_run(active.run_id);
        }

        result
    }

    pub(super) async fn handle_non_terminal_progress(
        &self,
        slot: &mut ThreadProgressSlot,
        target: &LiveProgressTarget,
        snapshot: &RunProgressView,
        signal: &AbortSignal,
    ) -> Result<(), ChannelDeliveryError> {
        if slot.is_run_retired(&target.run_id) {
            return Ok(());
        }

        // If a previous run's active card is still present, close its streaming mode before starting fresh.
        if let Some(existing) = slot.active.as_ref()
            && existing.run_id != target.run_id
        {
            let mut stale = slot.active.take().expect("checked Some");
            if stale.mode == ActiveCardMode::CardKit
                && !stale.streaming_closed
                && let Some(card_id) = stale.card_id.clone()
            {
                let close_seq = stale.next_sequence();
                let _ = self
                    .cardkit_close_streaming_mode_guaranteed(&card_id, close_seq)
                    .await;
            }
        }

        let new_status_md = format_progress_status_markdown(snapshot);
        let new_body_md = format_progress_body_markdown(snapshot);

        // Update existing active progress card for this run.
        if let Some(active) = slot.active.as_mut() {
            if active.streaming_closed || active.completed {
                return Ok(());
            }
            let throttle = self.effective_throttle(active.mode);
            if !throttle.is_zero() && active.last_update_at.elapsed() < throttle {
                return Ok(());
            }
            if new_status_md == active.last_status_md && new_body_md == active.last_body_md {
                return Ok(());
            }

            match active.mode {
                ActiveCardMode::CardKit => {
                    let card_id = active
                        .card_id
                        .as_deref()
                        .expect("CardKit active card always has card_id")
                        .to_owned();
                    if new_status_md != active.last_status_md {
                        let seq = active.next_sequence();
                        self.cardkit_update_element_content(
                            &card_id,
                            PROGRESS_STATUS_ELEMENT_ID,
                            &new_status_md,
                            seq,
                            signal,
                        )
                        .await
                        .map_err(|err| self.map_api_error("cardkit_update_status", &err))?;
                        active.last_status_md = new_status_md;
                    }
                    if new_body_md != active.last_body_md {
                        let seq = active.next_sequence();
                        self.cardkit_update_element_content(
                            &card_id,
                            ASSISTANT_BODY_ELEMENT_ID,
                            &new_body_md,
                            seq,
                            signal,
                        )
                        .await
                        .map_err(|err| self.map_api_error("cardkit_update_body", &err))?;
                        active.last_body_md = new_body_md;
                    }
                    active.last_update_at = Instant::now();
                }
                ActiveCardMode::Patch => {
                    let updated_card = build_streaming_progress_card_json(target, snapshot, false);
                    self.patch_im_message_card(&active.message_id, &updated_card, signal)
                        .await
                        .map_err(|err| self.map_api_error("patch_im_message_card", &err))?;
                    active.last_status_md = new_status_md;
                    active.last_body_md = new_body_md;
                    active.last_update_at = Instant::now();
                }
            }
            return Ok(());
        }

        // No active card yet -> create initial progress card (CardKit v1 primary or PATCH fallback).
        let dest = resolve_destination(&target.thread, target.external_message_id.as_deref());

        if !self.should_use_patch_mode() {
            let initial_card = build_streaming_progress_card_json(target, snapshot, true);
            match self.cardkit_create_card(&initial_card, signal).await {
                Ok(card_id) => {
                    let card_ref = json!({
                        "type": "card",
                        "data": { "card_id": card_id }
                    })
                    .to_string();
                    match self
                        .send_im_message(&dest, "interactive", &card_ref, signal)
                        .await
                    {
                        Ok(message_id) => {
                            slot.active = Some(ActiveProgressCard {
                                run_id: target.run_id.clone(),
                                mode: ActiveCardMode::CardKit,
                                card_id: Some(card_id),
                                message_id,
                                sequence: 0,
                                streaming_closed: false,
                                completed: false,
                                last_status_md: new_status_md,
                                last_body_md: new_body_md,
                                last_update_at: Instant::now(),
                            });
                            if target.thread.thread_id.is_some() {
                                self.shared.inbound.record_active_bot_thread(&target.thread);
                            }
                            return Ok(());
                        }
                        Err(err) => {
                            // Never leave an unsent streaming card entity open in streaming_mode.
                            let _ = self
                                .cardkit_close_streaming_mode_guaranteed(&card_id, 1)
                                .await;
                            return Err(self.map_api_error("send_cardkit_message", &err));
                        }
                    }
                }
                Err(err)
                    if self.shared.options.card_mode == FeishuCardMode::Auto
                        && is_cardkit_permission_error(&err) =>
                {
                    if !self.shared.fallback_to_patch.swap(true, Ordering::AcqRel) {
                        self.log_event(
                            ChannelLogLevel::Warn,
                            &format!(
                                "CardKit permission unavailable (code={:?}, status={:?}); falling back to PATCH mode: {err}",
                                err.api_code(),
                                err.http_status(),
                            ),
                        );
                    }
                    // Fall through to PATCH mode seamlessly!
                }
                Err(err) => return Err(self.map_api_error("cardkit_create_card", &err)),
            }
        }

        // PATCH mode initial card send.
        let initial_card = build_streaming_progress_card_json(target, snapshot, false);
        let card_str = serialize_card_json(&initial_card)?;
        let message_id = self
            .send_im_message(&dest, "interactive", &card_str, signal)
            .await
            .map_err(|err| self.map_api_error("send_patch_initial_card", &err))?;

        slot.active = Some(ActiveProgressCard {
            run_id: target.run_id.clone(),
            mode: ActiveCardMode::Patch,
            card_id: None,
            message_id,
            sequence: 0,
            streaming_closed: false,
            completed: false,
            last_status_md: new_status_md,
            last_body_md: new_body_md,
            last_update_at: Instant::now(),
        });
        if target.thread.thread_id.is_some() {
            self.shared.inbound.record_active_bot_thread(&target.thread);
        }
        Ok(())
    }
}
