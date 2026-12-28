use std::time::Instant;

use pi_channel_sdk::{
    ChannelDeliveryError, OutboundAttachment, OutboundAttachmentKind, OutboundDelivery,
    OutboundLevel, OutboundReceipt,
};
use pi_contract::AbortSignal;
use serde_json::json;

use super::cardkit::{current_unix_ms, resolve_destination, serialize_card_json};
use super::{
    ActiveCardMode, EmbeddedCardImage, FeishuOutbound, MessageDestination, ThreadProgressSlot,
};
use crate::cards::{
    MAX_CARD_MARKDOWN_BYTES, build_approval_card_json, build_continuation_card_json,
    build_control_panel_card_json, build_final_reply_card_json, split_markdown_chunks,
};

impl FeishuOutbound {
    /// Delivers a persisted Outbox item (final reply, approval card, alert, or digest)
    /// with optional >28KB Markdown chunking, embedded images, and follow-up file messages.
    pub(crate) async fn deliver(
        &self,
        delivery: OutboundDelivery,
        signal: AbortSignal,
    ) -> Result<OutboundReceipt, ChannelDeliveryError> {
        if signal.is_aborted() {
            return Err(ChannelDeliveryError::Aborted);
        }

        if let Some(panel) = delivery.control_panel.as_ref() {
            let dest =
                resolve_destination(&delivery.target, delivery.reply_to_message_id.as_deref());
            let card = build_control_panel_card_json(&delivery.target, panel);
            let card_str = serialize_card_json(&card)?;
            let primary_message_id = self
                .send_im_message(&dest, "interactive", &card_str, &signal)
                .await
                .map_err(|err| self.map_api_error("send_control_panel_card", &err))?;

            if delivery.target.thread_id.is_some() {
                self.shared
                    .inbound
                    .record_active_bot_thread(&delivery.target);
            }

            return Ok(OutboundReceipt {
                external_message_id: Some(primary_message_id),
                delivered_at_ms: Some(current_unix_ms()),
            });
        }

        let mut image_attachments: Vec<&OutboundAttachment> = Vec::new();
        let mut file_attachments: Vec<&OutboundAttachment> = Vec::new();
        for att in &delivery.attachments {
            match att.kind {
                OutboundAttachmentKind::Image => image_attachments.push(att),
                OutboundAttachmentKind::File => file_attachments.push(att),
            }
        }

        // Upload outbound images first so their `image_key`s embed directly into the reply card.
        let mut embedded_images = Vec::with_capacity(image_attachments.len());
        for img in image_attachments {
            if signal.is_aborted() {
                return Err(ChannelDeliveryError::Aborted);
            }
            let img_key = tokio::select! {
                _ = signal.wait() => return Err(ChannelDeliveryError::Aborted),
                res = self.shared.attachments.upload_outbound_image(&self.shared.auth, img) => match res {
                    Ok(key) => key,
                    Err(err) => {
                        self.log_delivery_error("upload_outbound_image", &err);
                        return Err(err);
                    }
                },
            };
            embedded_images.push(EmbeddedCardImage {
                img_key,
                alt: img.name.clone(),
            });
        }

        let chunks = split_markdown_chunks(&delivery.body, MAX_CARD_MARKDOWN_BYTES);
        let dest = resolve_destination(&delivery.target, delivery.reply_to_message_id.as_deref());

        let slot_arc = self.thread_slot(&delivery.target);
        let primary_message_id = {
            let mut slot = slot_arc.lock().await;
            match delivery.level {
                OutboundLevel::ApprovalRequest => {
                    // If an active CardKit card is still streaming because ApprovalRequest raced
                    // ahead of `update_live_progress(AwaitingApproval)`, close `streaming_mode`
                    // best-effort while keeping the slot intact for the AwaitingApproval header update.
                    if let Some(active) = slot.active.as_mut()
                        && active.mode == ActiveCardMode::CardKit
                        && !active.streaming_closed
                        && let Some(card_id) = active.card_id.clone()
                    {
                        let close_seq = active.next_sequence();
                        if self
                            .cardkit_close_streaming_mode_guaranteed(&card_id, close_seq)
                            .await
                            .is_ok()
                        {
                            active.streaming_closed = true;
                        }
                    }
                    self.deliver_approval_card(&delivery, &chunks, &embedded_images, &dest, &signal)
                        .await?
                }
                OutboundLevel::DirectReply => {
                    self.deliver_direct_reply(
                        &mut slot,
                        &delivery,
                        &chunks,
                        &embedded_images,
                        &dest,
                        &signal,
                    )
                    .await?
                }
                OutboundLevel::Urgent | OutboundLevel::Digest | OutboundLevel::Progress => {
                    self.deliver_standalone_cards(
                        &delivery,
                        &chunks,
                        &embedded_images,
                        &dest,
                        &signal,
                    )
                    .await?
                }
            }
        };
        drop(slot_arc);
        self.prune_idle_slots_if_needed();

        // Send outbound file attachments immediately after the card(s) in the same thread/chat.
        for file in file_attachments {
            if signal.is_aborted() {
                return Err(ChannelDeliveryError::Aborted);
            }
            let file_key = tokio::select! {
                _ = signal.wait() => return Err(ChannelDeliveryError::Aborted),
                res = self.shared.attachments.upload_outbound_file(&self.shared.auth, file) => match res {
                    Ok(key) => key,
                    Err(err) => {
                        self.log_delivery_error("upload_outbound_file", &err);
                        return Err(err);
                    }
                },
            };
            let content = json!({ "file_key": file_key }).to_string();
            let _ = self
                .send_im_message(&dest, "file", &content, &signal)
                .await
                .map_err(|err| self.map_api_error("send_file_message", &err))?;
        }

        if delivery.target.thread_id.is_some() {
            self.shared
                .inbound
                .record_active_bot_thread(&delivery.target);
        }

        Ok(OutboundReceipt {
            external_message_id: Some(primary_message_id),
            delivered_at_ms: Some(current_unix_ms()),
        })
    }

    async fn deliver_direct_reply(
        &self,
        slot: &mut ThreadProgressSlot,
        delivery: &OutboundDelivery,
        chunks: &[String],
        images: &[EmbeddedCardImage],
        dest: &MessageDestination<'_>,
        signal: &AbortSignal,
    ) -> Result<String, ChannelDeliveryError> {
        let first_chunk = chunks.first().map(String::as_str).unwrap_or_default();
        let first_card = build_final_reply_card_json(delivery, first_chunk, images);

        let completed_ttl = self.completed_slot_reuse_ttl();
        let reusable_active = match slot.active.take() {
            Some(mut active) if active.is_expired_completed(completed_ttl) => {
                // Expired Completed slot (e.g. from a prior SilentRun): do not overwrite ancient
                // history; best-effort close if a prior PATCH /settings failed before discarding.
                if active.mode == ActiveCardMode::CardKit
                    && !active.streaming_closed
                    && let Some(card_id) = active.card_id.clone()
                {
                    let close_seq = active.next_sequence();
                    let _ = self
                        .cardkit_close_streaming_mode_guaranteed(&card_id, close_seq)
                        .await;
                }
                None
            }
            other => other,
        };

        let primary_message_id = if let Some(mut active) = reusable_active {
            match active.mode {
                ActiveCardMode::CardKit => {
                    let card_id = active
                        .card_id
                        .as_deref()
                        .expect("CardKit active card always has card_id")
                        .to_owned();
                    let replace_seq = active.next_sequence();
                    let replace_res = self
                        .cardkit_replace_card(&card_id, &first_card, replace_seq, signal)
                        .await;

                    // Review Focus #5: ALWAYS close `streaming_mode: false` on DirectReply replacement.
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

                    match (replace_res, close_res) {
                        (Err(err), close) => {
                            if let Err(close_err) = close {
                                let _ =
                                    self.map_api_error("cardkit_close_streaming_mode", &close_err);
                            }
                            let delivery_err = self.map_api_error("cardkit_replace_card", &err);
                            if !active.streaming_closed
                                || matches!(
                                    delivery_err,
                                    ChannelDeliveryError::Retryable { .. }
                                        | ChannelDeliveryError::Aborted
                                )
                            {
                                active.completed = true;
                                active.last_update_at = Instant::now();
                                slot.active = Some(active);
                            }
                            return Err(delivery_err);
                        }
                        (Ok(()), Err(err)) => {
                            active.completed = true;
                            active.last_update_at = Instant::now();
                            slot.active = Some(active);
                            return Err(self.map_api_error("cardkit_close_streaming_mode", &err));
                        }
                        (Ok(()), Ok(())) => {
                            slot.record_retired_run(active.run_id);
                            active.message_id
                        }
                    }
                }
                ActiveCardMode::Patch => {
                    if let Err(err) = self
                        .patch_im_message_card(&active.message_id, &first_card, signal)
                        .await
                    {
                        let delivery_err = self.map_api_error("patch_im_message_card", &err);
                        if !active.streaming_closed
                            || matches!(
                                delivery_err,
                                ChannelDeliveryError::Retryable { .. }
                                    | ChannelDeliveryError::Aborted
                            )
                        {
                            active.completed = true;
                            active.last_update_at = Instant::now();
                            slot.active = Some(active);
                        }
                        return Err(delivery_err);
                    }
                    slot.record_retired_run(active.run_id);
                    active.message_id
                }
            }
        } else {
            let card_str = serialize_card_json(&first_card)?;
            self.send_im_message(dest, "interactive", &card_str, signal)
                .await
                .map_err(|err| self.map_api_error("send_direct_reply_card", &err))?
        };

        self.send_overflow_chunks(delivery, chunks, dest, signal)
            .await?;

        Ok(primary_message_id)
    }

    async fn deliver_approval_card(
        &self,
        delivery: &OutboundDelivery,
        chunks: &[String],
        images: &[EmbeddedCardImage],
        dest: &MessageDestination<'_>,
        signal: &AbortSignal,
    ) -> Result<String, ChannelDeliveryError> {
        let total = chunks.len().max(1);
        for (idx, chunk) in chunks.iter().take(total.saturating_sub(1)).enumerate() {
            if signal.is_aborted() {
                return Err(ChannelDeliveryError::Aborted);
            }
            let cont = build_continuation_card_json(
                delivery.level,
                delivery.title.as_deref(),
                chunk,
                idx + 1,
                total,
            );
            let cont_str = serialize_card_json(&cont)?;
            let _ = self
                .send_im_message(dest, "interactive", &cont_str, signal)
                .await
                .map_err(|err| self.map_api_error("send_approval_continuation", &err))?;
        }

        let last_chunk = chunks.last().map(String::as_str).unwrap_or_default();
        let approval_card = build_approval_card_json(delivery, last_chunk);
        let card_str = serialize_card_json(&approval_card)?;
        let message_id = self
            .send_im_message(dest, "interactive", &card_str, signal)
            .await
            .map_err(|err| self.map_api_error("send_approval_card", &err))?;

        if !images.is_empty() {
            let img_card = build_final_reply_card_json(delivery, "", images);
            let img_str = serialize_card_json(&img_card)?;
            let _ = self
                .send_im_message(dest, "interactive", &img_str, signal)
                .await
                .map_err(|err| self.map_api_error("send_approval_image_card", &err))?;
        }

        Ok(message_id)
    }

    async fn deliver_standalone_cards(
        &self,
        delivery: &OutboundDelivery,
        chunks: &[String],
        images: &[EmbeddedCardImage],
        dest: &MessageDestination<'_>,
        signal: &AbortSignal,
    ) -> Result<String, ChannelDeliveryError> {
        let first_chunk = chunks.first().map(String::as_str).unwrap_or_default();
        let first_card = build_final_reply_card_json(delivery, first_chunk, images);
        let card_str = serialize_card_json(&first_card)?;
        let primary_message_id = self
            .send_im_message(dest, "interactive", &card_str, signal)
            .await
            .map_err(|err| self.map_api_error("send_standalone_card", &err))?;

        self.send_overflow_chunks(delivery, chunks, dest, signal)
            .await?;

        Ok(primary_message_id)
    }

    async fn send_overflow_chunks(
        &self,
        delivery: &OutboundDelivery,
        chunks: &[String],
        dest: &MessageDestination<'_>,
        signal: &AbortSignal,
    ) -> Result<(), ChannelDeliveryError> {
        let total = chunks.len();
        for (idx, chunk) in chunks.iter().enumerate().skip(1) {
            if signal.is_aborted() {
                return Err(ChannelDeliveryError::Aborted);
            }
            let cont = build_continuation_card_json(
                delivery.level,
                delivery.title.as_deref(),
                chunk,
                idx + 1,
                total,
            );
            let cont_str = serialize_card_json(&cont)?;
            let _ = self
                .send_im_message(dest, "interactive", &cont_str, signal)
                .await
                .map_err(|err| self.map_api_error("send_overflow_card", &err))?;
        }
        Ok(())
    }
}
