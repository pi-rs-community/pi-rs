use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use pi_plugin::channel::{
    ApprovalAction, ChannelPrincipal, ChannelRuntimeContext, ControlAction, ControlReply,
    ControlToastLevel, InboundAttachment, InboundEnvelope, InboundKind, ReplyPolicy, ThreadKey,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, oneshot};

use crate::FeishuOptions;
use crate::attachments::{
    DownloadBatchResult, FeishuAttachmentStore, InboundResourceKind, InboundResourceSpec,
    MAX_ATTACHMENTS_PER_MESSAGE,
};
use crate::auth::FeishuAuthClient;
use crate::cards::{build_control_panel_card_json, build_locked_approval_card_json};
use crate::members::{ChatMemberNameCache, INBOUND_MEMBER_LOOKUP_TIMEOUT};
use crate::ws_client::WsDataDispatchOutcome;
use crate::ws_proto::{MESSAGE_TYPE_CARD, MESSAGE_TYPE_EVENT};

/// Fast-path download budget before returning WS ACK to stay well under Feishu's 3-second ceiling.
pub(crate) const FAST_DOWNLOAD_BUDGET: Duration = Duration::from_millis(1_200);
const BOT_IDENTITY_PROBE_TIMEOUT: Duration = Duration::from_millis(800);
const MAX_BACKGROUND_DOWNLOAD_TASKS: usize = 32;
const MAX_ACTIVE_BOT_THREADS: usize = 4_096;

const NON_OWNER_TOAST: &str = "仅 Owner 可操作该按钮";
const DEDUPLICATED_TOAST: &str = "已提交处理，请稍候";
const EMPTY_REVISE_TOAST: &str = "请填写修改意见后再提交";
const INVALID_CARD_TOAST: &str = "卡片回调数据无效，请刷新重试";
const ADMIT_FAILED_TOAST: &str = "操作提交失败，请稍后重试";

const GUEST_SIGNAL_RECEIPT_PREFIX: &str = "guest-signal:";

#[derive(Default)]
struct ActiveThreadSet {
    owners: HashMap<ThreadKey, Option<String>>,
    order: VecDeque<ThreadKey>,
    guest_only: HashSet<ThreadKey>,
    guest_order: VecDeque<ThreadKey>,
}

impl ActiveThreadSet {
    fn insert_owner(&mut self, thread: ThreadKey, owner_sender_id: Option<String>) {
        if owner_sender_id.is_none() && self.guest_only.contains(&thread) {
            return;
        }
        if owner_sender_id.is_some() {
            self.guest_only.remove(&thread);
        }
        if let Some(existing) = self.owners.get_mut(&thread) {
            if owner_sender_id.is_some() {
                *existing = owner_sender_id;
            }
            return;
        }
        while self.order.len() >= MAX_ACTIVE_BOT_THREADS {
            if let Some(evicted) = self.order.pop_front() {
                self.owners.remove(&evicted);
            } else {
                break;
            }
        }
        self.owners.insert(thread.clone(), owner_sender_id);
        self.order.push_back(thread);
    }

    fn mark_guest_thread(&mut self, thread: ThreadKey) {
        if self.owners.contains_key(&thread) || self.guest_only.contains(&thread) {
            return;
        }
        while self.guest_order.len() >= MAX_ACTIVE_BOT_THREADS {
            if let Some(evicted) = self.guest_order.pop_front() {
                self.guest_only.remove(&evicted);
            } else {
                break;
            }
        }
        self.guest_only.insert(thread.clone());
        self.guest_order.push_back(thread);
    }

    fn contains(&self, thread: &ThreadKey) -> bool {
        self.owners.contains_key(thread)
    }

    fn matches_follow_up(&self, thread: &ThreadKey, sender_open_id: &str) -> bool {
        match self.owners.get(thread) {
            Some(Some(owner_id)) => owner_id == sender_open_id,
            Some(None) => true,
            None => false,
        }
    }
}

struct PendingImageDebounce {
    generation: u64,
    envelope: InboundEnvelope,
    record_active_thread: bool,
}

#[derive(Clone)]
struct RouterShared {
    options: FeishuOptions,
    auth: FeishuAuthClient,
    attachments: FeishuAttachmentStore,
    members: ChatMemberNameCache,
    member_lookup_timeout: Duration,
    fast_download_budget: Duration,
    bg_download_permits: Arc<Semaphore>,
    active_bot_threads: Arc<StdMutex<ActiveThreadSet>>,
    pending_image_debounces: Arc<AsyncMutex<HashMap<(ThreadKey, String), PendingImageDebounce>>>,
    debounce_gen_seq: Arc<AtomicU64>,
}

/// Maps Feishu WebSocket `event` (`im.message.receive_v1`) and `card` (`card.action.trigger`)
/// frames into channel-neutral [`InboundEnvelope`] admissions and synchronous card responses.
#[derive(Clone)]
pub(crate) struct FeishuInboundRouter {
    shared: RouterShared,
}

impl FeishuInboundRouter {
    #[cfg(test)]
    pub(crate) fn new(
        options: FeishuOptions,
        auth: FeishuAuthClient,
        attachments: FeishuAttachmentStore,
    ) -> Self {
        Self::with_member_cache(options, auth, attachments, ChatMemberNameCache::new())
    }

    pub(crate) fn with_member_cache(
        options: FeishuOptions,
        auth: FeishuAuthClient,
        attachments: FeishuAttachmentStore,
        members: ChatMemberNameCache,
    ) -> Self {
        Self {
            shared: RouterShared {
                options,
                auth,
                attachments,
                members,
                member_lookup_timeout: INBOUND_MEMBER_LOOKUP_TIMEOUT,
                fast_download_budget: FAST_DOWNLOAD_BUDGET,
                bg_download_permits: Arc::new(Semaphore::new(MAX_BACKGROUND_DOWNLOAD_TASKS)),
                active_bot_threads: Arc::new(StdMutex::new(ActiveThreadSet::default())),
                pending_image_debounces: Arc::new(AsyncMutex::new(HashMap::new())),
                debounce_gen_seq: Arc::new(AtomicU64::new(1)),
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn with_member_lookup_timeout(mut self, timeout: Duration) -> Self {
        self.shared.member_lookup_timeout = timeout;
        self
    }

    /// Marks `thread` as a thread in which the bot has actively participated, permitting
    /// mention-less follow-ups when `FeishuOptions::follow_up_without_mention` is enabled.
    /// Guest-only threads are never promoted by outbound delivery.
    pub(crate) fn record_active_bot_thread(&self, thread: &ThreadKey) {
        record_active_thread_in_set(&self.shared.active_bot_threads, thread, None);
    }

    #[allow(dead_code)]
    pub(crate) fn is_active_bot_thread(&self, thread: &ThreadKey) -> bool {
        self.shared
            .active_bot_threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains(thread)
    }

    pub(crate) fn is_active_bot_thread_for_sender(
        &self,
        thread: &ThreadKey,
        sender_open_id: &str,
    ) -> bool {
        self.shared
            .active_bot_threads
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .matches_follow_up(thread, sender_open_id)
    }

    /// Processes a reassembled Feishu `pbbp2` data frame (`type = "event" | "card"`) within the
    /// 3-second WebSocket ACK budget.
    pub(crate) async fn handle_ws_data_frame(
        &self,
        frame_type: &str,
        payload: &[u8],
        runtime: &ChannelRuntimeContext,
    ) -> WsDataDispatchOutcome {
        let parsed: Value = match serde_json::from_slice(payload) {
            Ok(value) => value,
            Err(_) => {
                return if frame_type == MESSAGE_TYPE_CARD {
                    WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ))
                } else {
                    WsDataDispatchOutcome::ok()
                };
            }
        };

        let event_type = parsed
            .get("header")
            .and_then(|header| header.get("event_type"))
            .and_then(Value::as_str)
            .unwrap_or_default();

        if frame_type == MESSAGE_TYPE_CARD || event_type == "card.action.trigger" {
            return self.handle_card_action_trigger(&parsed, runtime).await;
        }

        if frame_type == MESSAGE_TYPE_EVENT && event_type == "im.message.receive_v1" {
            return self.handle_im_message_receive_v1(&parsed, runtime).await;
        }

        WsDataDispatchOutcome::ok()
    }

    async fn handle_im_message_receive_v1(
        &self,
        raw: &Value,
        runtime: &ChannelRuntimeContext,
    ) -> WsDataDispatchOutcome {
        let Ok(envelope) = serde_json::from_value::<ImMessageReceiveEnvelope>(raw.clone()) else {
            return WsDataDispatchOutcome::ok();
        };

        let identity = extract_sender_identity(&envelope.event.sender);
        let message = envelope.event.message;
        let Some(message_id) = non_empty_trimmed(Some(&message.message_id)).map(str::to_owned)
        else {
            return WsDataDispatchOutcome::ok();
        };
        let Some(chat_id) = non_empty_trimmed(Some(&message.chat_id)).map(str::to_owned) else {
            return WsDataDispatchOutcome::ok();
        };
        let root_id = non_empty_trimmed(message.root_id.as_deref()).map(str::to_owned);
        let channel_id = self.shared.options.channel_id.clone();

        let dedupe_key = envelope
            .header
            .as_ref()
            .and_then(|h| non_empty_trimmed(h.event_id.as_deref()))
            .map(str::to_owned)
            .unwrap_or_else(|| message_id.clone());

        let received_at_ms = parse_timestamp_ms(message.create_time.as_deref()).or_else(|| {
            envelope
                .header
                .as_ref()
                .and_then(|h| parse_timestamp_ms(h.create_time.as_deref()))
        });

        let chat_type = message.chat_type.trim().to_ascii_lowercase();
        let is_watch_group = chat_type == "group"
            && self
                .shared
                .options
                .watch_groups
                .iter()
                .any(|group_id| !group_id.trim().is_empty() && group_id.trim() == chat_id);

        if is_watch_group {
            self.shared
                .members
                .record_mentions(&chat_id, &message.mentions);
            let thread_root = root_id.clone().unwrap_or_else(|| message_id.clone());
            let thread = ThreadKey::thread(channel_id, chat_id.clone(), thread_root);

            if identity.is_own_app_id(&self.shared.options.app_id)
                || identity.observed_sender_ids().is_empty()
            {
                return WsDataDispatchOutcome::ok();
            }

            let bot_open_id = if !message.mentions.is_empty()
                || (identity.is_bot && identity.open_id.is_some())
            {
                self.resolve_bot_open_id_bounded().await
            } else {
                self.shared.auth.cached_bot_open_id().await
            };

            if let (Some(sid), Some(bid)) = (identity.open_id.as_deref(), bot_open_id.as_deref())
                && sid == bid
            {
                return WsDataDispatchOutcome::ok();
            }

            // Fail closed for `app` senders when we cannot definitively rule out self-loop.
            if identity.is_bot
                && identity.app_id.is_none()
                && (identity.open_id.is_none() || bot_open_id.is_none())
            {
                return WsDataDispatchOutcome::ok();
            }

            let mentioned_bot = bot_open_id
                .as_deref()
                .is_some_and(|id| mentions_include_open_id(&message.mentions, id));
            let is_follow_up = self.shared.options.follow_up_without_mention
                && root_id.is_some()
                && identity
                    .open_id
                    .as_deref()
                    .is_some_and(|sender| self.is_active_bot_thread_for_sender(&thread, sender));

            if !identity.is_bot
                && (mentioned_bot || is_follow_up)
                && let Some(sender_open_id) = identity.open_id.clone()
            {
                let mut principal = ChannelPrincipal::new(sender_open_id);
                if let Some(display_name) = self
                    .shared
                    .members
                    .resolve_name(
                        &self.shared.auth,
                        &chat_id,
                        &principal.external_user_id,
                        Some(self.shared.member_lookup_timeout),
                        None,
                    )
                    .await
                {
                    principal = principal.with_display_name(display_name);
                }
                return self
                    .admit_interactive_message(
                        runtime,
                        message,
                        message_id,
                        thread,
                        principal,
                        dedupe_key,
                        received_at_ms,
                        bot_open_id.as_deref(),
                        mentioned_bot,
                    )
                    .await;
            }

            let Some((title, body)) = extract_observed_signal_content(
                &message.message_type,
                message.content.as_deref().unwrap_or_default(),
                &message.mentions,
                bot_open_id.as_deref(),
            ) else {
                return WsDataDispatchOutcome::ok();
            };

            let msg_type = non_empty_trimmed(Some(&message.message_type))
                .map(|raw_type| raw_type.to_ascii_lowercase());
            let kind = InboundKind::ObservedSignal {
                title,
                body,
                sender_is_bot: identity.is_bot,
                sender_ids: identity.observed_sender_ids(),
                message_type: msg_type,
                source_label: None,
            };
            let Some(mut principal) = identity.principal() else {
                return WsDataDispatchOutcome::ok();
            };
            if !identity.is_bot
                && let Some(display_name) = self
                    .shared
                    .members
                    .resolve_name(
                        &self.shared.auth,
                        &chat_id,
                        &principal.external_user_id,
                        Some(self.shared.member_lookup_timeout),
                        None,
                    )
                    .await
            {
                principal = principal.with_display_name(display_name);
            }
            let env = assemble_envelope(
                thread,
                principal,
                kind,
                Some(dedupe_key),
                Some(message_id),
                received_at_ms,
            );
            let _ = runtime.admit(env).await;
            return WsDataDispatchOutcome::ok();
        }

        // Non-watch-group path: ignore app/bot-originated messages and require sender open_id.
        if identity.is_bot {
            return WsDataDispatchOutcome::ok();
        }
        let Some(sender_open_id) = identity.open_id else {
            return WsDataDispatchOutcome::ok();
        };

        let (thread, bot_open_id, record_active_thread) = match chat_type.as_str() {
            "p2p" => {
                let thread = match &root_id {
                    Some(rid) => ThreadKey::thread(channel_id, chat_id, rid.clone()),
                    None => ThreadKey::new(channel_id, chat_id),
                };
                let bot_id = self.shared.auth.cached_bot_open_id().await;
                (thread, bot_id, false)
            }
            "group" => {
                let thread_root = root_id.clone().unwrap_or_else(|| message_id.clone());
                let thread = ThreadKey::thread(channel_id, chat_id, thread_root);
                let bot_id = if message.mentions.is_empty() {
                    self.shared.auth.cached_bot_open_id().await
                } else {
                    self.resolve_bot_open_id_bounded().await
                };
                let mentioned_bot = bot_id
                    .as_deref()
                    .is_some_and(|id| mentions_include_open_id(&message.mentions, id));
                if mentioned_bot {
                    (thread, bot_id, true)
                } else if self.shared.options.follow_up_without_mention
                    && root_id.is_some()
                    && self.is_active_bot_thread_for_sender(&thread, &sender_open_id)
                {
                    (thread, bot_id, false)
                } else {
                    return WsDataDispatchOutcome::ok();
                }
            }
            _ => return WsDataDispatchOutcome::ok(),
        };

        // Always construct untrusted principal; PairingService in pi-daemon is the sole authority.
        let sender = ChannelPrincipal::new(sender_open_id);
        self.admit_interactive_message(
            runtime,
            message,
            message_id,
            thread,
            sender,
            dedupe_key,
            received_at_ms,
            bot_open_id.as_deref(),
            record_active_thread,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn admit_interactive_message(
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

    async fn handle_card_action_trigger(
        &self,
        raw: &Value,
        runtime: &ChannelRuntimeContext,
    ) -> WsDataDispatchOutcome {
        let Some(event) = raw.get("event").and_then(Value::as_object) else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(operator_open_id) = event
            .get("operator")
            .and_then(|op| op.get("open_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
        else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(raw_action) = event.get("action") else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Ok(card_action) = serde_json::from_value::<FeishuCardAction>(raw_action.clone()) else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(action_value) = extract_action_value_object(card_action.value.as_ref()) else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let form_value = card_action.form_value.as_ref().and_then(Value::as_object);
        let context = event.get("context").and_then(Value::as_object);
        let open_chat_id = context
            .and_then(|ctx| ctx.get("open_chat_id"))
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)));
        let open_message_id = context
            .and_then(|ctx| ctx.get("open_message_id"))
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .map(str::to_owned);

        let dedupe_key = raw
            .get("header")
            .and_then(|h| h.get("event_id"))
            .and_then(Value::as_str)
            .and_then(|s| non_empty_trimmed(Some(s)))
            .or_else(|| {
                event
                    .get("token")
                    .and_then(Value::as_str)
                    .and_then(|s| non_empty_trimmed(Some(s)))
            })
            .map(str::to_owned);

        let received_at_ms = raw
            .get("header")
            .and_then(|h| h.get("create_time"))
            .and_then(Value::as_str)
            .and_then(|s| parse_timestamp_ms(Some(s)));

        let Some(kind) = action_value
            .get("kind")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|k| !k.is_empty())
        else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        let Some(thread) =
            resolve_card_thread_key(&action_value, open_chat_id, &self.shared.options.channel_id)
        else {
            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                "warning",
                INVALID_CARD_TOAST,
            ));
        };

        // Untrusted principal: PairingService in pi-daemon verifies Owner status authoritatively.
        let sender = ChannelPrincipal::new(operator_open_id.clone());

        match kind {
            "approval" => {
                let Some(approval_id) = action_value
                    .get("approval_id")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                else {
                    return WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ));
                };

                let Some(decision_str) = action_value
                    .get("decision")
                    .and_then(Value::as_str)
                    .map(str::trim)
                else {
                    return WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ));
                };

                let decision = match decision_str.to_ascii_lowercase().as_str() {
                    "approve" => ApprovalAction::Approve,
                    "approve_session" | "approve_for_session" => ApprovalAction::ApproveForSession,
                    "reject" => {
                        let reason = action_value
                            .get("reason")
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .or_else(|| {
                                form_value
                                    .and_then(|fv| fv.get("reject_reason"))
                                    .and_then(Value::as_str)
                                    .and_then(|s| non_empty_trimmed(Some(s)))
                            })
                            .map(str::to_owned);
                        ApprovalAction::Reject { reason }
                    }
                    "revise" => {
                        let Some(instruction) = form_value
                            .and_then(|fv| fv.get("revise_instruction"))
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .map(str::to_owned)
                        else {
                            return WsDataDispatchOutcome::ok_with_data(toast_payload(
                                "warning",
                                EMPTY_REVISE_TOAST,
                            ));
                        };
                        ApprovalAction::Revise { instruction }
                    }
                    _ => {
                        return WsDataDispatchOutcome::ok_with_data(toast_payload(
                            "warning",
                            INVALID_CARD_TOAST,
                        ));
                    }
                };

                let summary = action_value
                    .get("summary")
                    .or_else(|| action_value.get("title"))
                    .and_then(Value::as_str)
                    .and_then(|s| non_empty_trimmed(Some(s)));

                let envelope = assemble_envelope(
                    thread.clone(),
                    sender,
                    InboundKind::ApprovalDecision {
                        approval_id: approval_id.clone(),
                        decision: decision.clone(),
                        actor_id: operator_open_id.clone(),
                    },
                    dedupe_key,
                    open_message_id,
                    received_at_ms,
                );

                match runtime.admit(envelope).await {
                    Err(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        ADMIT_FAILED_TOAST,
                    )),
                    Ok(receipt) if receipt.ignored => {
                        // Review Focus #2: non-owner click MUST return warning toast with NO `card` field.
                        WsDataDispatchOutcome::ok_with_data(toast_payload(
                            "warning",
                            NON_OWNER_TOAST,
                        ))
                    }
                    Ok(receipt) if receipt.deduplicated => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("info", DEDUPLICATED_TOAST),
                    ),
                    Ok(_) => {
                        let toast_msg = match &decision {
                            ApprovalAction::Approve => "已批准执行",
                            ApprovalAction::ApproveForSession => "已批准并记住规则",
                            ApprovalAction::Reject { .. } => "已拒绝执行",
                            ApprovalAction::Revise { .. } => "已提交修改意见",
                        };
                        let locked_card = build_locked_approval_card_json(
                            &approval_id,
                            &decision,
                            &operator_open_id,
                            summary,
                        );
                        WsDataDispatchOutcome::ok_with_data(json!({
                            "toast": {
                                "type": "success",
                                "content": toast_msg,
                            },
                            "card": {
                                "type": "raw",
                                "data": locked_card,
                            }
                        }))
                    }
                }
            }
            "panel" => {
                let Some(action_id) = action_value
                    .get("action_id")
                    .and_then(Value::as_str)
                    .and_then(|s| non_empty_trimmed(Some(s)))
                    .map(str::to_owned)
                else {
                    return WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        INVALID_CARD_TOAST,
                    ));
                };

                let value = card_action
                    .option
                    .as_deref()
                    .and_then(|s| non_empty_trimmed(Some(s)))
                    .map(str::to_owned)
                    .or_else(|| {
                        action_value
                            .get("value")
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .map(str::to_owned)
                    });

                let envelope = assemble_envelope(
                    thread.clone(),
                    sender,
                    InboundKind::Control {
                        action: ControlAction::PanelAction { action_id, value },
                    },
                    dedupe_key,
                    open_message_id,
                    received_at_ms,
                );

                match runtime.admit(envelope).await {
                    Err(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        ADMIT_FAILED_TOAST,
                    )),
                    Ok(receipt) if receipt.ignored => {
                        // Review Focus #2 & #3: non-owner click MUST return warning toast with NO `card` field.
                        WsDataDispatchOutcome::ok_with_data(toast_payload(
                            "warning",
                            NON_OWNER_TOAST,
                        ))
                    }
                    Ok(receipt) if receipt.deduplicated => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("info", DEDUPLICATED_TOAST),
                    ),
                    Ok(receipt) => {
                        let data = match receipt.sync_reply {
                            Some(reply) => build_panel_callback_response(&thread, reply),
                            None => toast_payload("info", "已处理"),
                        };
                        WsDataDispatchOutcome::ok_with_data(data)
                    }
                }
            }
            "interrupt" => {
                let envelope = assemble_envelope(
                    thread,
                    sender,
                    InboundKind::Control {
                        action: ControlAction::Interrupt,
                    },
                    dedupe_key,
                    open_message_id,
                    received_at_ms,
                );

                match runtime.admit(envelope).await {
                    Err(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "warning",
                        ADMIT_FAILED_TOAST,
                    )),
                    Ok(receipt) if receipt.ignored => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("warning", NON_OWNER_TOAST),
                    ),
                    Ok(receipt) if receipt.deduplicated => WsDataDispatchOutcome::ok_with_data(
                        toast_payload("info", DEDUPLICATED_TOAST),
                    ),
                    Ok(_) => WsDataDispatchOutcome::ok_with_data(toast_payload(
                        "success",
                        "已发送中断指令",
                    )),
                }
            }
            _ => WsDataDispatchOutcome::ok_with_data(toast_payload("warning", INVALID_CARD_TOAST)),
        }
    }

    async fn resolve_bot_open_id_bounded(&self) -> Option<String> {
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

async fn admit_and_record_active(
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

fn record_active_thread_in_set(
    active_threads: &Arc<StdMutex<ActiveThreadSet>>,
    thread: &ThreadKey,
    owner_sender_id: Option<String>,
) {
    active_threads
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert_owner(thread.clone(), owner_sender_id);
}

fn assemble_envelope(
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

fn build_inbound_kind(
    text: String,
    attachments: Vec<InboundAttachment>,
    notes: Vec<String>,
) -> Option<InboundKind> {
    let trimmed = text.trim();

    if attachments.is_empty() && notes.is_empty() {
        if let Some(action) = parse_control_shortcut(trimmed) {
            return Some(InboundKind::Control { action });
        }
        if trimmed.is_empty() {
            return None;
        }
        return Some(InboundKind::Prompt {
            text: trimmed.to_owned(),
            attachments,
            workspace_hint: None,
            reply_policy: ReplyPolicy::Conversational,
        });
    }

    let mut final_text = trimmed.to_owned();
    if !notes.is_empty() {
        if !final_text.is_empty() {
            final_text.push_str("\n\n");
        }
        final_text.push_str(&notes.join("\n"));
    }

    Some(InboundKind::Prompt {
        text: final_text,
        attachments,
        workspace_hint: None,
        reply_policy: ReplyPolicy::Conversational,
    })
}

const PANEL_SLASH_COMMANDS: &[&str] = &[
    "/panel",
    "/status",
    "/mode",
    "/steer-mode",
    "/model",
    "/workspace",
    "/budget",
    "/dream",
    "/approvals",
    "/jobs",
    "/signals",
    "/help",
];

fn parse_control_shortcut(trimmed: &str) -> Option<ControlAction> {
    if trimmed == "/stop" {
        return Some(ControlAction::Interrupt);
    }
    let mut head_and_rest = trimmed.splitn(2, char::is_whitespace);
    let first = head_and_rest.next()?;
    let lower = first.to_ascii_lowercase();
    if lower == "/steer" {
        if let Some(text) = head_and_rest
            .next()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(ControlAction::Steer {
                text: text.to_owned(),
            });
        }
        return Some(ControlAction::Command {
            command: "/steer-mode".to_owned(),
        });
    }
    let mut parts = trimmed.split_whitespace();
    let _ = parts.next();
    if first == "/adopt"
        && let Some(session_id) = parts.next()
        && parts.next().is_none()
        && !session_id.is_empty()
    {
        return Some(ControlAction::AdoptSession {
            session_id: session_id.to_owned(),
        });
    }
    if PANEL_SLASH_COMMANDS.contains(&lower.as_str()) {
        return Some(ControlAction::Command {
            command: trimmed.to_owned(),
        });
    }
    None
}

pub(crate) struct ParsedMessageContent {
    pub(crate) text: String,
    pub(crate) resources: Vec<InboundResourceSpec>,
    pub(crate) notes: Vec<String>,
}

pub(crate) fn parse_message_content(
    message_type: &str,
    raw_content: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> ParsedMessageContent {
    let msg_type = message_type.trim().to_ascii_lowercase();
    let parsed_json: Option<Value> = serde_json::from_str(raw_content).ok();

    match msg_type.as_str() {
        "text" => {
            let raw_text = parsed_json
                .as_ref()
                .and_then(|v| v.get("text"))
                .and_then(Value::as_str)
                .unwrap_or_default();
            let cleaned = strip_mention_placeholders(raw_text, mentions, bot_open_id);
            ParsedMessageContent {
                text: cleaned,
                resources: Vec::new(),
                notes: Vec::new(),
            }
        }
        "post" => {
            if let Some(ref value) = parsed_json {
                parse_post_content(value, mentions, bot_open_id)
            } else {
                ParsedMessageContent {
                    text: String::new(),
                    resources: Vec::new(),
                    notes: vec!["[Feishu post message could not be parsed]".to_owned()],
                }
            }
        }
        "image" => {
            let image_key = parsed_json
                .as_ref()
                .and_then(|v| v.get("image_key"))
                .and_then(Value::as_str)
                .and_then(|s| non_empty_trimmed(Some(s)))
                .map(str::to_owned);
            if let Some(key) = image_key {
                ParsedMessageContent {
                    text: String::new(),
                    resources: vec![InboundResourceSpec {
                        kind: InboundResourceKind::Image,
                        file_key: key,
                        file_name: None,
                    }],
                    notes: Vec::new(),
                }
            } else {
                ParsedMessageContent {
                    text: String::new(),
                    resources: Vec::new(),
                    notes: vec!["[Feishu image message missing image_key]".to_owned()],
                }
            }
        }
        "file" => {
            let file_key = parsed_json
                .as_ref()
                .and_then(|v| v.get("file_key"))
                .and_then(Value::as_str)
                .and_then(|s| non_empty_trimmed(Some(s)))
                .map(str::to_owned);
            let file_name = parsed_json
                .as_ref()
                .and_then(|v| v.get("file_name"))
                .and_then(Value::as_str)
                .and_then(|s| non_empty_trimmed(Some(s)))
                .map(str::to_owned);
            if let Some(key) = file_key {
                ParsedMessageContent {
                    text: String::new(),
                    resources: vec![InboundResourceSpec {
                        kind: InboundResourceKind::File,
                        file_key: key,
                        file_name,
                    }],
                    notes: Vec::new(),
                }
            } else {
                ParsedMessageContent {
                    text: String::new(),
                    resources: Vec::new(),
                    notes: vec!["[Feishu file message missing file_key]".to_owned()],
                }
            }
        }
        "merge_forward" => ParsedMessageContent {
            text: String::new(),
            resources: Vec::new(),
            notes: vec![
                "[Feishu merge_forward message skipped: merged forward download is not supported]"
                    .to_owned(),
            ],
        },
        "emoticon" | "sticker" => ParsedMessageContent {
            text: String::new(),
            resources: Vec::new(),
            notes: vec![
                "[Feishu emoticon message skipped: sticker/emoticon download is not supported]"
                    .to_owned(),
            ],
        },
        other => ParsedMessageContent {
            text: String::new(),
            resources: Vec::new(),
            notes: vec![format!(
                "[Feishu `{other}` message skipped: unsupported message type]"
            )],
        },
    }
}

fn extract_observed_signal_content(
    message_type: &str,
    raw_content: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> Option<(Option<String>, String)> {
    let msg_type = message_type.trim().to_ascii_lowercase();
    match msg_type.as_str() {
        "text" => {
            let parsed_json: Value = serde_json::from_str(raw_content).ok()?;
            let raw_text = parsed_json.get("text").and_then(Value::as_str)?;
            let cleaned = strip_mention_placeholders(raw_text, mentions, bot_open_id);
            (!cleaned.is_empty()).then_some((None, cleaned))
        }
        "post" => {
            let parsed_json: Value = serde_json::from_str(raw_content).ok()?;
            let (title, paragraphs, _) = parse_post_parts(&parsed_json, mentions, bot_open_id);
            let body = paragraphs.join("\n").trim().to_owned();
            if title.is_none() && body.is_empty() {
                None
            } else {
                Some((title, body))
            }
        }
        "interactive" => {
            crate::thread_context::extract_interactive_card_title_and_body(raw_content)
        }
        _ => None,
    }
}

fn parse_post_parts(
    value: &Value,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> (Option<String>, Vec<String>, Vec<InboundResourceSpec>) {
    let post_body = select_post_body(value);
    let title = post_body
        .get("title")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)))
        .map(|raw_title| strip_mention_placeholders(raw_title, mentions, bot_open_id))
        .filter(|cleaned| !cleaned.is_empty());

    let mut paragraphs = Vec::new();
    let mut resources = Vec::new();
    if let Some(content_rows) = post_body.get("content").and_then(Value::as_array) {
        for row in content_rows {
            let mut row_text = String::new();
            extract_post_node(row, mentions, bot_open_id, &mut row_text, &mut resources);
            let trimmed_row = row_text.trim();
            if !trimmed_row.is_empty() {
                paragraphs.push(trimmed_row.to_owned());
            }
        }
    }
    (title, paragraphs, resources)
}

fn parse_post_content(
    value: &Value,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> ParsedMessageContent {
    let (title, body_paragraphs, resources) = parse_post_parts(value, mentions, bot_open_id);
    let mut paragraphs = Vec::with_capacity(body_paragraphs.len() + usize::from(title.is_some()));
    if let Some(title) = title {
        paragraphs.push(title);
    }
    paragraphs.extend(body_paragraphs);

    ParsedMessageContent {
        text: paragraphs.join("\n"),
        resources,
        notes: Vec::new(),
    }
}

fn select_post_body(value: &Value) -> &Value {
    if value.get("content").and_then(Value::as_array).is_some() {
        return value;
    }
    if let Some(obj) = value.as_object() {
        for locale in ["zh_cn", "en_us", "ja_jp"] {
            if let Some(localized) = obj.get(locale)
                && localized.get("content").and_then(Value::as_array).is_some()
            {
                return localized;
            }
        }
        for candidate in obj.values() {
            if candidate.get("content").and_then(Value::as_array).is_some() {
                return candidate;
            }
        }
    }
    value
}

fn extract_post_node(
    node: &Value,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
    out_text: &mut String,
    out_resources: &mut Vec<InboundResourceSpec>,
) {
    match node {
        Value::Array(items) => {
            for item in items {
                extract_post_node(item, mentions, bot_open_id, out_text, out_resources);
            }
        }
        Value::Object(map) => {
            let tag = map
                .get("tag")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim()
                .to_ascii_lowercase();
            match tag.as_str() {
                "text" | "md" => {
                    if let Some(raw) = map.get("text").and_then(Value::as_str) {
                        let cleaned = strip_mention_placeholders_inline(raw, mentions, bot_open_id);
                        out_text.push_str(&cleaned);
                    }
                }
                "a" => {
                    let link_text = map
                        .get("text")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or_default();
                    let href = map
                        .get("href")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .unwrap_or_default();
                    if !link_text.is_empty() && !href.is_empty() && link_text != href {
                        out_text.push_str(&format!("{link_text} ({href})"));
                    } else if !link_text.is_empty() {
                        out_text.push_str(link_text);
                    } else if !href.is_empty() {
                        out_text.push_str(href);
                    }
                }
                "at" => {
                    let at_id = map
                        .get("user_id")
                        .or_else(|| map.get("open_id"))
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)));
                    let matched_mention = at_id.and_then(|id| {
                        mentions
                            .iter()
                            .find(|mention| non_empty_trimmed(mention.key.as_deref()) == Some(id))
                    });
                    let resolved_open_id = matched_mention
                        .and_then(|mention| mention.id.as_ref())
                        .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
                        .or(at_id);
                    let is_bot = bot_open_id.is_some() && resolved_open_id == bot_open_id;
                    if !is_bot
                        && let Some(name) = map
                            .get("user_name")
                            .and_then(Value::as_str)
                            .and_then(|s| non_empty_trimmed(Some(s)))
                            .or_else(|| {
                                matched_mention
                                    .and_then(|mention| non_empty_trimmed(mention.name.as_deref()))
                            })
                    {
                        out_text.push('@');
                        out_text.push_str(name);
                    }
                }
                "img" => {
                    if let Some(key) = map
                        .get("image_key")
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out_resources.push(InboundResourceSpec {
                            kind: InboundResourceKind::Image,
                            file_key: key.to_owned(),
                            file_name: None,
                        });
                    }
                }
                "media" => {
                    if let Some(key) = map
                        .get("file_key")
                        .and_then(Value::as_str)
                        .and_then(|s| non_empty_trimmed(Some(s)))
                    {
                        out_resources.push(InboundResourceSpec {
                            kind: InboundResourceKind::File,
                            file_key: key.to_owned(),
                            file_name: None,
                        });
                    }
                }
                "code_block" => {
                    if let Some(code) = map.get("text").and_then(Value::as_str) {
                        let lang = map
                            .get("language")
                            .and_then(Value::as_str)
                            .map(str::trim)
                            .unwrap_or_default();
                        if !out_text.is_empty() && !out_text.ends_with('\n') {
                            out_text.push('\n');
                        }
                        out_text.push_str(&format!("```{lang}\n{code}\n```"));
                    }
                }
                "hr" => {
                    if !out_text.is_empty() && !out_text.ends_with('\n') {
                        out_text.push('\n');
                    }
                    out_text.push_str("---");
                }
                _ => {
                    if let Some(nested) = map.get("content").or_else(|| map.get("elements")) {
                        extract_post_node(nested, mentions, bot_open_id, out_text, out_resources);
                    }
                }
            }
        }
        _ => {}
    }
}

fn strip_mention_placeholders(
    raw: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> String {
    strip_mention_placeholders_inline(raw, mentions, bot_open_id)
        .trim()
        .to_owned()
}

fn strip_mention_placeholders_inline(
    raw: &str,
    mentions: &[FeishuMention],
    bot_open_id: Option<&str>,
) -> String {
    // Sort by key length descending so `@_user_10` is replaced before `@_user_1`.
    let mut ordered: Vec<&FeishuMention> = mentions.iter().collect();
    ordered.sort_by(|a, b| {
        let len_a = a.key.as_deref().map(str::trim).map_or(0, str::len);
        let len_b = b.key.as_deref().map(str::trim).map_or(0, str::len);
        len_b.cmp(&len_a)
    });

    let mut text = raw.to_owned();
    for mention in ordered {
        let Some(key) = non_empty_trimmed(mention.key.as_deref()) else {
            continue;
        };
        let mention_open_id = mention
            .id
            .as_ref()
            .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()));
        let is_bot = bot_open_id.is_some() && mention_open_id == bot_open_id;
        if is_bot {
            text = text.replace(key, "");
        } else if let Some(name) = non_empty_trimmed(mention.name.as_deref()) {
            text = text.replace(key, &format!("@{name}"));
        } else {
            text = text.replace(key, "");
        }
    }
    text
}

fn mentions_include_open_id(mentions: &[FeishuMention], bot_open_id: &str) -> bool {
    mentions.iter().any(|mention| {
        mention
            .id
            .as_ref()
            .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
            .is_some_and(|open_id| open_id == bot_open_id)
    })
}

fn extract_action_value_object(raw: Option<&Value>) -> Option<Map<String, Value>> {
    match raw? {
        Value::Object(map) => Some(map.clone()),
        Value::String(encoded) => {
            let parsed: Value = serde_json::from_str(encoded.trim()).ok()?;
            match parsed {
                Value::Object(map) => Some(map),
                _ => None,
            }
        }
        _ => None,
    }
}

fn resolve_card_thread_key(
    action_value: &Map<String, Value>,
    open_chat_id: Option<&str>,
    default_channel_id: &str,
) -> Option<ThreadKey> {
    let canonical_channel_id = default_channel_id.trim();
    if let Some(provided_channel_id) = action_value
        .get("channel_id")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)))
        && provided_channel_id != canonical_channel_id
    {
        return None;
    }
    let conversation_id = action_value
        .get("conversation_id")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)))
        .or(open_chat_id)?;
    let thread_id = action_value
        .get("thread_id")
        .and_then(Value::as_str)
        .and_then(|s| non_empty_trimmed(Some(s)));

    Some(match thread_id {
        Some(tid) => ThreadKey::thread(canonical_channel_id, conversation_id, tid),
        None => ThreadKey::new(canonical_channel_id, conversation_id),
    })
}

fn toast_payload(toast_type: &str, content: &str) -> Value {
    json!({
        "toast": {
            "type": toast_type,
            "content": content,
        }
    })
}

fn control_toast_type(level: ControlToastLevel) -> &'static str {
    match level {
        ControlToastLevel::Info => "info",
        ControlToastLevel::Success => "success",
        ControlToastLevel::Warning => "warning",
        ControlToastLevel::Error => "error",
    }
}

fn build_panel_callback_response(thread: &ThreadKey, reply: ControlReply) -> Value {
    let mut response = Map::new();
    if let Some(toast) = reply.toast {
        let content = toast.message.trim();
        if !content.is_empty() {
            response.insert(
                "toast".to_owned(),
                json!({
                    "type": control_toast_type(toast.level),
                    "content": content,
                }),
            );
        }
    }
    if let Some(panel) = reply.updated_panel {
        response.insert(
            "card".to_owned(),
            json!({
                "type": "raw",
                "data": build_control_panel_card_json(thread, &panel),
            }),
        );
    }
    if response.is_empty() {
        let fallback = reply
            .fallback_markdown
            .as_deref()
            .and_then(|s| non_empty_trimmed(Some(s)))
            .unwrap_or("已处理");
        return toast_payload("info", fallback);
    }
    Value::Object(response)
}

pub(crate) fn non_empty_trimmed(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|value| !value.is_empty())
}

pub(crate) fn parse_timestamp_ms(raw: Option<&str>) -> Option<i64> {
    non_empty_trimmed(raw)?.parse::<i64>().ok()
}

fn is_six_digit_code(value: &str) -> bool {
    value.len() == 6 && value.bytes().all(|b| b.is_ascii_digit())
}

#[derive(Debug, Deserialize)]
struct FeishuCardAction {
    #[serde(default)]
    value: Option<Value>,
    #[serde(default)]
    form_value: Option<Value>,
    #[serde(default)]
    option: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ImMessageReceiveEnvelope {
    #[serde(default)]
    header: Option<FeishuEventHeader>,
    event: ImMessageReceiveEvent,
}

#[derive(Debug, Deserialize)]
struct FeishuEventHeader {
    #[serde(default)]
    event_id: Option<String>,
    #[serde(default)]
    create_time: Option<String>,
}

struct SenderIdentity {
    is_bot: bool,
    open_id: Option<String>,
    app_id: Option<String>,
    sender_id_app_id: Option<String>,
    user_id: Option<String>,
}

impl SenderIdentity {
    fn is_own_app_id(&self, own_app_id: &str) -> bool {
        let trimmed = own_app_id.trim();
        !trimmed.is_empty()
            && (self.app_id.as_deref() == Some(trimmed)
                || self.sender_id_app_id.as_deref() == Some(trimmed))
    }

    fn observed_sender_ids(&self) -> Vec<String> {
        let mut ids = Vec::new();
        for candidate in [&self.open_id, &self.app_id, &self.user_id]
            .into_iter()
            .flatten()
        {
            if !ids.iter().any(|existing| existing == candidate) {
                ids.push(candidate.clone());
            }
        }
        ids
    }

    fn principal(&self) -> Option<ChannelPrincipal> {
        let primary = self
            .open_id
            .clone()
            .or_else(|| self.app_id.clone())
            .or_else(|| self.user_id.clone())?;
        Some(ChannelPrincipal::new(primary))
    }
}

fn extract_sender_identity(sender: &FeishuEventSender) -> SenderIdentity {
    let sender_type = non_empty_trimmed(sender.sender_type.as_deref()).map(str::to_ascii_lowercase);
    let open_id = sender
        .sender_id
        .as_ref()
        .and_then(|ids| non_empty_trimmed(ids.open_id.as_deref()))
        .map(str::to_owned);
    let user_id = sender
        .sender_id
        .as_ref()
        .and_then(|ids| non_empty_trimmed(ids.user_id.as_deref()))
        .map(str::to_owned);
    let sender_id_app_id = sender
        .sender_id
        .as_ref()
        .and_then(|ids| non_empty_trimmed(ids.app_id.as_deref()))
        .map(str::to_owned);
    let app_id = non_empty_trimmed(sender.app_id.as_deref())
        .map(str::to_owned)
        .or_else(|| sender_id_app_id.clone());
    // Infer bot-capability when `sender_type == "app"`, `app_id` is present, or `sender_type` is
    // missing/unknown (anything other than explicit `"user"`) so malformed payloads fail closed.
    let is_bot = sender_type.as_deref() == Some("app")
        || app_id.is_some()
        || sender_type.as_deref() != Some("user");

    SenderIdentity {
        is_bot,
        open_id,
        app_id,
        sender_id_app_id,
        user_id,
    }
}

#[derive(Debug, Deserialize)]
struct ImMessageReceiveEvent {
    sender: FeishuEventSender,
    message: FeishuMessage,
}

#[derive(Debug, Deserialize)]
struct FeishuEventSender {
    #[serde(default)]
    sender_id: Option<FeishuUserIds>,
    #[serde(default)]
    sender_type: Option<String>,
    #[serde(default)]
    app_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct FeishuUserIds {
    #[serde(default)]
    pub(crate) open_id: Option<String>,
    #[serde(default)]
    pub(crate) user_id: Option<String>,
    #[serde(default)]
    #[allow(dead_code)]
    pub(crate) union_id: Option<String>,
    #[serde(default)]
    pub(crate) app_id: Option<String>,
}

#[derive(Debug, Deserialize)]
struct FeishuMessage {
    message_id: String,
    #[serde(default)]
    root_id: Option<String>,
    #[serde(default)]
    create_time: Option<String>,
    chat_id: String,
    chat_type: String,
    message_type: String,
    #[serde(default)]
    content: Option<String>,
    #[serde(default)]
    mentions: Vec<FeishuMention>,
}

#[derive(Debug, Deserialize)]
pub(crate) struct FeishuMention {
    #[serde(default)]
    pub(crate) key: Option<String>,
    #[serde(default)]
    pub(crate) id: Option<FeishuUserIds>,
    #[serde(default)]
    pub(crate) name: Option<String>,
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::future::Future;
    use std::path::{Path, PathBuf};
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{HeaderValue, StatusCode, header};
    use axum::response::IntoResponse;
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use pi_plugin::channel::{
        ApprovalAction, ChannelRuntimeContext, ControlAction, ControlPanel, ControlPanelButton,
        ControlPanelRow, ControlReply, ControlToast, ControlToastLevel, InboundEnvelope,
        InboundKind, InboxAdmitError, InboxReceipt, InboxSink, OutboundButtonStyle, ThreadKey,
    };
    use serde_json::{Value, json};
    use tokio::net::TcpListener;
    use tokio::sync::{Mutex, Notify};
    use uuid::Uuid;

    use super::*;
    use crate::FeishuOptions;
    use crate::attachments::FeishuAttachmentStore;
    use crate::auth::FeishuAuthClient;
    use crate::ws_proto::{MESSAGE_TYPE_CARD, MESSAGE_TYPE_EVENT};

    const BOT_OPEN_ID: &str = "ou_bot_feishu_001";
    const PNG_BYTES: &[u8] = &[
        0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D',
        b'R',
    ];

    struct TempTestDir {
        path: PathBuf,
    }

    impl TempTestDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!("pi-feishu-{label}-{}", Uuid::now_v7()));
            fs::create_dir_all(&path).expect("create temp test dir");
            Self { path }
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TempTestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    #[derive(Clone)]
    enum MockReceiptMode {
        Accept,
        AcceptWithSyncReply(ControlReply),
        Ignored,
        Deduplicated,
    }

    struct ConfigurableInbox {
        mode: Mutex<MockReceiptMode>,
        envelopes: Mutex<Vec<InboundEnvelope>>,
        notify: Notify,
    }

    impl Default for ConfigurableInbox {
        fn default() -> Self {
            Self {
                mode: Mutex::new(MockReceiptMode::Accept),
                envelopes: Mutex::new(Vec::new()),
                notify: Notify::new(),
            }
        }
    }

    impl ConfigurableInbox {
        async fn set_mode(&self, mode: MockReceiptMode) {
            *self.mode.lock().await = mode;
        }

        async fn take_all(&self) -> Vec<InboundEnvelope> {
            std::mem::take(&mut *self.envelopes.lock().await)
        }

        async fn len(&self) -> usize {
            self.envelopes.lock().await.len()
        }

        async fn wait_for_len(&self, expected: usize, timeout: Duration) -> Vec<InboundEnvelope> {
            let deadline = Instant::now() + timeout;
            loop {
                let snapshot = self.envelopes.lock().await.clone();
                if snapshot.len() >= expected {
                    return snapshot;
                }
                let remaining = deadline.saturating_duration_since(Instant::now());
                assert!(
                    !remaining.is_zero(),
                    "timed out waiting for {expected} envelopes, got {}",
                    snapshot.len()
                );
                let _ = tokio::time::timeout(remaining, self.notify.notified()).await;
            }
        }
    }

    impl InboxSink for ConfigurableInbox {
        fn admit<'life0, 'async_trait>(
            &'life0 self,
            envelope: InboundEnvelope,
        ) -> Pin<
            Box<dyn Future<Output = Result<InboxReceipt, InboxAdmitError>> + Send + 'async_trait>,
        >
        where
            'life0: 'async_trait,
            Self: 'async_trait,
        {
            Box::pin(async move {
                self.envelopes.lock().await.push(envelope);
                self.notify.notify_waiters();
                let mode = self.mode.lock().await.clone();
                match mode {
                    MockReceiptMode::Accept => {
                        Ok(InboxReceipt::accepted(Uuid::now_v7().to_string()))
                    }
                    MockReceiptMode::AcceptWithSyncReply(reply) => {
                        Ok(InboxReceipt::accepted(Uuid::now_v7().to_string())
                            .with_sync_reply(reply))
                    }
                    MockReceiptMode::Ignored => Ok(InboxReceipt::ignored()),
                    MockReceiptMode::Deduplicated => Ok(InboxReceipt {
                        receipt_id: Uuid::now_v7().to_string(),
                        deduplicated: true,
                        coalesced: false,
                        ignored: false,
                        sync_reply: None,
                    }),
                }
            })
        }
    }

    #[derive(Clone, Default)]
    struct MockInboundServerState {
        resource_hits: Arc<AtomicUsize>,
        bot_info_hits: Arc<AtomicUsize>,
    }

    async fn spawn_mock_inbound_server(state: MockInboundServerState) -> String {
        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(|| async {
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": "t-inbound-tok",
                        "expire": 7200
                    }))
                }),
            )
            .route(
                "/open-apis/bot/v3/info",
                get(|State(state): State<MockInboundServerState>| async move {
                    state.bot_info_hits.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "bot": {
                            "open_id": BOT_OPEN_ID,
                            "app_name": "Pi Bot"
                        }
                    }))
                }),
            )
            .route(
                "/open-apis/im/v1/messages/{message_id}/resources/{file_key}",
                get(
                    |State(state): State<MockInboundServerState>,
                     AxumPath((_message_id, file_key)): AxumPath<(String, String)>| async move {
                        state.resource_hits.fetch_add(1, Ordering::SeqCst);
                        let mut bytes = PNG_BYTES.to_vec();
                        bytes.extend_from_slice(file_key.as_bytes());
                        (
                            StatusCode::OK,
                            [(header::CONTENT_TYPE, HeaderValue::from_static("image/png"))],
                            Bytes::from(bytes),
                        )
                            .into_response()
                    },
                ),
            )
            .with_state(state);

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock inbound server");
        let addr = listener.local_addr().expect("mock server addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[allow(clippy::too_many_arguments)]
    fn make_message_event(
        event_id: &str,
        sender_type: &str,
        sender_open_id: &str,
        chat_id: &str,
        chat_type: &str,
        message_id: &str,
        root_id: Option<&str>,
        message_type: &str,
        content: Value,
        mentions: Value,
    ) -> Vec<u8> {
        let mut msg = json!({
            "message_id": message_id,
            "chat_id": chat_id,
            "chat_type": chat_type,
            "message_type": message_type,
            "content": serde_json::to_string(&content).unwrap(),
            "create_time": "1730000001000"
        });
        if let Some(root) = root_id {
            msg["root_id"] = json!(root);
        }
        if !mentions.is_null() {
            msg["mentions"] = mentions;
        }
        serde_json::to_vec(&json!({
            "schema": "2.0",
            "header": {
                "event_id": event_id,
                "event_type": "im.message.receive_v1",
                "create_time": "1730000001000"
            },
            "event": {
                "sender": {
                    "sender_id": { "open_id": sender_open_id },
                    "sender_type": sender_type
                },
                "message": msg
            }
        }))
        .unwrap()
    }

    fn contains_interactive_tag(value: &Value) -> bool {
        match value {
            Value::Object(map) => {
                if let Some(tag) = map.get("tag").and_then(Value::as_str)
                    && matches!(tag, "button" | "form" | "input" | "action")
                {
                    return true;
                }
                map.values().any(contains_interactive_tag)
            }
            Value::Array(items) => items.iter().any(contains_interactive_tag),
            _ => false,
        }
    }

    #[tokio::test]
    async fn p2p_routing_uses_main_session_and_forks_on_root_id_while_group_enforces_bot_open_id_mention()
     {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state.clone()).await;
        let tmp = TempTestDir::new("inbound-routing");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_inbound_test".to_owned(),
            app_secret: Some("sec_inbound_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            follow_up_without_mention: false,
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        assert_eq!(
            auth.bot_open_id().await.unwrap().as_deref(),
            Some(BOT_OPEN_ID)
        );
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options.clone(), auth.clone(), store.clone());
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // 1. sender_type == "app" ignored (0 admit calls).
        let app_ev = make_message_event(
            "ev_app_1",
            "app",
            BOT_OPEN_ID,
            "oc_p2p",
            "p2p",
            "om_app_1",
            None,
            "text",
            json!({ "text": "echo from bot" }),
            Value::Null,
        );
        assert_eq!(
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &app_ev, &runtime)
                .await
                .code,
            200
        );
        assert_eq!(inbox.len().await, 0);

        // 2. P2P without root_id -> ThreadKey::new("feishu", "oc_p2p"); is_verified_owner MUST be false.
        let p2p_main = make_message_event(
            "ev_p2p_1",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_p2p_1",
            None,
            "text",
            json!({ "text": "check build status" }),
            Value::Null,
        );
        assert_eq!(
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &p2p_main, &runtime)
                .await
                .code,
            200
        );
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].thread, ThreadKey::new("feishu", "oc_p2p"));
        assert_eq!(batch[0].sender.external_user_id, "ou_alice");
        assert!(!batch[0].sender.is_verified_owner);
        assert_eq!(batch[0].dedupe_key.as_deref(), Some("ev_p2p_1"));
        assert_eq!(batch[0].external_message_id.as_deref(), Some("om_p2p_1"));
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, attachments, .. } if text == "check build status" && attachments.is_empty()
        ));

        // 3. P2P with root_id -> ThreadKey::thread("feishu", "oc_p2p", "om_alert_1").
        let p2p_fork = make_message_event(
            "ev_p2p_2",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_p2p_2",
            Some("om_alert_1"),
            "text",
            json!({ "text": "investigate this alert" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &p2p_fork, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].thread,
            ThreadKey::thread("feishu", "oc_p2p", "om_alert_1")
        );

        // 4. Group mentioning only a human (`ou_other`) -> ignored (0 admit calls).
        let grp_human_only = make_message_event(
            "ev_grp_ignore",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_grp_1",
            None,
            "text",
            json!({ "text": "@_user_1 please review" }),
            json!([{ "key": "@_user_1", "id": { "open_id": "ou_other" }, "name": "Other" }]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &grp_human_only, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        // 5. Group mentioning bot_open_id (top-level) -> ThreadKey::thread("feishu", "oc_grp", message_id) with @_user_1 stripped.
        let grp_mention_top = make_message_event(
            "ev_grp_bot_1",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_grp_2",
            None,
            "text",
            json!({ "text": "@_user_1   summarize recent errors" }),
            json!([{ "key": "@_user_1", "id": { "open_id": BOT_OPEN_ID }, "name": "Pi Bot" }]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &grp_mention_top, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].thread,
            ThreadKey::thread("feishu", "oc_grp", "om_grp_2")
        );
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, .. } if text == "summarize recent errors"
        ));

        // 6. Group mentioning bot_open_id with root_id -> ThreadKey::thread("feishu", "oc_grp", root_id).
        let grp_mention_reply = make_message_event(
            "ev_grp_bot_2",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_grp_3",
            Some("om_grp_root_9"),
            "text",
            json!({ "text": "@_user_1 check line 42" }),
            json!([{ "key": "@_user_1", "id": { "open_id": BOT_OPEN_ID }, "name": "Pi Bot" }]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &grp_mention_reply, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].thread,
            ThreadKey::thread("feishu", "oc_grp", "om_grp_root_9")
        );
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, .. } if text == "check line 42"
        ));

        // 6b. Group mentioning @_user_1 (bot) and @_user_10 (colleague) does not corrupt @_user_10.
        let grp_multi_mention = make_message_event(
            "ev_grp_bot_multi",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_grp_3b",
            Some("om_grp_root_9"),
            "text",
            json!({ "text": "@_user_1 ping @_user_10 about staging" }),
            json!([
                { "key": "@_user_1", "id": { "open_id": BOT_OPEN_ID }, "name": "Pi Bot" },
                { "key": "@_user_10", "id": { "open_id": "ou_carol" }, "name": "Carol" }
            ]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &grp_multi_mention, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, .. } if text == "ping @Carol about staging"
        ));

        // 6c. 6-digit pairing code stays an unmodified Prompt for DurableInbox redemption.
        let pair_ev = make_message_event(
            "ev_p2p_pair",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_p2p_pair",
            None,
            "text",
            json!({ "text": "  482910  " }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &pair_ev, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, attachments, .. } if text == "482910" && attachments.is_empty()
        ));

        // 7. followUpWithoutMention: true permits follow-ups ONLY in recorded active bot threads.
        let followup_options = FeishuOptions {
            follow_up_without_mention: true,
            ..options.clone()
        };
        let followup_router =
            FeishuInboundRouter::new(followup_options, auth.clone(), store.clone());
        let active_thread = ThreadKey::thread("feishu", "oc_grp", "om_active_thread");
        followup_router.record_active_bot_thread(&active_thread);

        let unmentioned_inactive = make_message_event(
            "ev_grp_inactive",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_grp_4",
            Some("om_unknown_thread"),
            "text",
            json!({ "text": "random group chatter" }),
            Value::Null,
        );
        followup_router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unmentioned_inactive, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        let unmentioned_active = make_message_event(
            "ev_grp_active",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_grp_5",
            Some("om_active_thread"),
            "text",
            json!({ "text": "follow up without at-mention" }),
            Value::Null,
        );
        followup_router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unmentioned_active, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].thread, active_thread);
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, .. } if text == "follow up without at-mention"
        ));

        // 8. `post` rich text extracts paragraphs + multiple `img` keys in order.
        let post_ev = make_message_event(
            "ev_post_1",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_post_1",
            None,
            "post",
            json!({
                "title": "Crash Report",
                "content": [
                    [
                        { "tag": "text", "text": "First paragraph " },
                        { "tag": "a", "text": "docs", "href": "https://example.com" }
                    ],
                    [
                        { "tag": "img", "image_key": "img_order_1" },
                        { "tag": "img", "image_key": "img_order_2" }
                    ],
                    [
                        { "tag": "text", "text": "Second paragraph" },
                        { "tag": "img", "image_key": "img_order_3" }
                    ]
                ]
            }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &post_ev, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        let InboundKind::Prompt {
            text, attachments, ..
        } = &batch[0].kind
        else {
            panic!("expected Prompt for post");
        };
        assert!(text.contains("Crash Report"), "missing post title: {text}");
        assert!(
            text.contains("First paragraph"),
            "missing paragraph 1: {text}"
        );
        assert!(
            text.contains("Second paragraph"),
            "missing paragraph 2: {text}"
        );
        assert_eq!(attachments.len(), 3);
        let ordered_suffixes: Vec<Vec<u8>> = attachments
            .iter()
            .map(|a| fs::read(&a.uri_or_data).unwrap()[PNG_BYTES.len()..].to_vec())
            .collect();
        assert_eq!(
            ordered_suffixes,
            vec![
                b"img_order_1".to_vec(),
                b"img_order_2".to_vec(),
                b"img_order_3".to_vec(),
            ]
        );

        // 9. `/stop` and `/adopt sess-42` control commands.
        let stop_ev = make_message_event(
            "ev_ctrl_stop",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_ctrl_1",
            None,
            "text",
            json!({ "text": "  /stop  " }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &stop_ev, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].kind,
            InboundKind::Control {
                action: ControlAction::Interrupt
            }
        );

        let adopt_ev = make_message_event(
            "ev_ctrl_adopt",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_ctrl_2",
            None,
            "text",
            json!({ "text": "/adopt sess-42" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &adopt_ev, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].kind,
            InboundKind::Control {
                action: ControlAction::AdoptSession {
                    session_id: "sess-42".to_owned()
                }
            }
        );

        // 10. `merge_forward` and `emoticon` emit readable skip notes without hitting resource download endpoint.
        let hits_before_skips = server_state.resource_hits.load(Ordering::SeqCst);
        let merge_ev = make_message_event(
            "ev_merge_1",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_merge_1",
            None,
            "merge_forward",
            json!({}),
            Value::Null,
        );
        let emoticon_ev = make_message_event(
            "ev_emo_1",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_emo_1",
            None,
            "emoticon",
            json!({ "file_key": "emo_1" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &merge_ev, &runtime)
            .await;
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &emoticon_ev, &runtime)
            .await;
        assert_eq!(
            server_state.resource_hits.load(Ordering::SeqCst),
            hits_before_skips,
            "merge_forward and emoticon must not issue resource download requests"
        );
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 2);
        for env in &batch {
            let InboundKind::Prompt {
                text, attachments, ..
            } = &env.kind
            else {
                panic!("expected Prompt skip note, got {:?}", env.kind);
            };
            assert!(attachments.is_empty());
            assert!(
                !text.trim().is_empty(),
                "skip note must be readable non-empty text"
            );
        }
    }

    #[tokio::test]
    async fn card_action_trigger_handles_owner_approval_revise_non_owner_ignored_and_malformed_payloads()
     {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("inbound-cards");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_card_test".to_owned(),
            app_secret: Some("sec_card_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        let make_card_event = |event_id: &str,
                               operator_open_id: &str,
                               action_value: Value,
                               form_value: Value|
         -> Vec<u8> {
            let mut action = json!({
                "value": action_value,
                "tag": "button"
            });
            if !form_value.is_null() {
                action["form_value"] = form_value;
            }
            serde_json::to_vec(&json!({
                "schema": "2.0",
                "header": {
                    "event_id": event_id,
                    "event_type": "card.action.trigger",
                    "create_time": "1730000002000"
                },
                "event": {
                    "operator": { "open_id": operator_open_id },
                    "token": format!("tok-{event_id}"),
                    "action": action,
                    "context": {
                        "open_message_id": "om_card_1",
                        "open_chat_id": "oc_p2p"
                    }
                }
            }))
            .unwrap()
        };

        // 1. Non-owner click (receipt.ignored == true) -> warning toast with NO `card` field.
        inbox.set_mode(MockReceiptMode::Ignored).await;
        let non_owner_payload = make_card_event(
            "ev_card_non_owner",
            "ou_mallory",
            json!({
                "kind": "approval",
                "approval_id": "appr-1",
                "decision": "approve",
                "channel_id": "feishu",
                "conversation_id": "oc_p2p"
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &non_owner_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out
            .data_json
            .expect("card response must include toast JSON");
        assert_eq!(data["toast"]["type"], "warning");
        assert_eq!(data["toast"]["content"], "仅 Owner 可操作该按钮");
        assert!(
            data.get("card").is_none(),
            "non-owner ignored response MUST NOT include `card` field: {data}"
        );
        let admitted = inbox.take_all().await;
        assert_eq!(admitted.len(), 1);
        assert!(!admitted[0].sender.is_verified_owner);

        // 2. Deduplicated click -> info toast.
        inbox.set_mode(MockReceiptMode::Deduplicated).await;
        let dup_payload = make_card_event(
            "ev_card_dup",
            "ou_owner",
            json!({
                "kind": "approval",
                "approval_id": "appr-1",
                "decision": "approve"
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &dup_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out.data_json.unwrap();
        assert_eq!(data["toast"]["type"], "info");
        assert_eq!(data["toast"]["content"], "已提交处理，请稍候");
        assert!(data.get("card").is_none());
        let _ = inbox.take_all().await;

        // 3. Owner approve -> success toast + locked Schema 2.0 card with zero interactive buttons.
        inbox.set_mode(MockReceiptMode::Accept).await;
        let approve_payload = make_card_event(
            "ev_card_approve",
            "ou_owner",
            json!({
                "kind": "approval",
                "approval_id": "appr-approve-1",
                "decision": "approve",
                "channel_id": "feishu",
                "conversation_id": "oc_p2p",
                "thread_id": "om_root_1"
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &approve_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out.data_json.unwrap();
        assert_eq!(data["toast"]["type"], "success");
        assert_eq!(data["card"]["type"], "raw");
        let card_data = &data["card"]["data"];
        assert_eq!(card_data["schema"], "2.0");
        assert!(
            !contains_interactive_tag(card_data),
            "locked approve card must contain zero interactive buttons/forms: {card_data}"
        );
        let admitted = inbox.take_all().await;
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].thread,
            ThreadKey::thread("feishu", "oc_p2p", "om_root_1")
        );
        assert_eq!(
            admitted[0].kind,
            InboundKind::ApprovalDecision {
                approval_id: "appr-approve-1".to_owned(),
                decision: ApprovalAction::Approve,
                actor_id: "ou_owner".to_owned(),
            }
        );

        // 4. Owner reject -> success toast + locked Schema 2.0 card with zero interactive buttons.
        let reject_payload = make_card_event(
            "ev_card_reject",
            "ou_owner",
            json!({
                "kind": "approval",
                "approval_id": "appr-reject-1",
                "decision": "reject",
                "reason": "too risky"
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &reject_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out.data_json.unwrap();
        assert_eq!(data["toast"]["type"], "success");
        assert_eq!(data["card"]["type"], "raw");
        assert_eq!(data["card"]["data"]["schema"], "2.0");
        assert!(!contains_interactive_tag(&data["card"]["data"]));
        let admitted = inbox.take_all().await;
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].kind,
            InboundKind::ApprovalDecision {
                approval_id: "appr-reject-1".to_owned(),
                decision: ApprovalAction::Reject {
                    reason: Some("too risky".to_owned())
                },
                actor_id: "ou_owner".to_owned(),
            }
        );

        // 5. Owner revise with empty `form_value["revise_instruction"]` -> warning toast WITHOUT calling admit.
        let empty_revise = make_card_event(
            "ev_card_revise_empty",
            "ou_owner",
            json!({
                "kind": "approval",
                "approval_id": "appr-revise-1",
                "decision": "revise"
            }),
            json!({ "revise_instruction": "   " }),
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &empty_revise, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out.data_json.unwrap();
        assert_eq!(data["toast"]["type"], "warning");
        assert!(data.get("card").is_none());
        assert_eq!(inbox.len().await, 0, "empty revise must NOT call admit");

        // 6. Owner revise with non-empty instruction -> calls admit with ApprovalAction::Revise & returns locked card.
        let valid_revise = make_card_event(
            "ev_card_revise_ok",
            "ou_owner",
            json!({
                "kind": "approval",
                "approval_id": "appr-revise-1",
                "decision": "revise"
            }),
            json!({ "revise_instruction": "Run cargo test first" }),
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &valid_revise, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out.data_json.unwrap();
        assert_eq!(data["toast"]["type"], "success");
        assert_eq!(data["card"]["type"], "raw");
        assert_eq!(data["card"]["data"]["schema"], "2.0");
        assert!(!contains_interactive_tag(&data["card"]["data"]));
        let admitted = inbox.take_all().await;
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].kind,
            InboundKind::ApprovalDecision {
                approval_id: "appr-revise-1".to_owned(),
                decision: ApprovalAction::Revise {
                    instruction: "Run cargo test first".to_owned()
                },
                actor_id: "ou_owner".to_owned(),
            }
        );

        // 7. Interrupt button maps to ControlAction::Interrupt.
        let interrupt_payload = make_card_event(
            "ev_card_interrupt",
            "ou_owner",
            json!({
                "kind": "interrupt",
                "channel_id": "feishu",
                "conversation_id": "oc_grp",
                "thread_id": "om_grp_root"
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &interrupt_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        assert_eq!(out.data_json.unwrap()["toast"]["type"], "success");
        let admitted = inbox.take_all().await;
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].thread,
            ThreadKey::thread("feishu", "oc_grp", "om_grp_root")
        );
        assert_eq!(
            admitted[0].kind,
            InboundKind::Control {
                action: ControlAction::Interrupt
            }
        );

        // 7b. Cross-channel spoofed `channel_id` (e.g. "local-webhook") -> warning toast without card & 0 admit calls.
        let spoofed_channel_payload = make_card_event(
            "ev_card_spoofed_channel",
            "ou_owner",
            json!({
                "kind": "approval",
                "approval_id": "appr-spoof-1",
                "decision": "approve",
                "channel_id": "local-webhook",
                "conversation_id": "oc_p2p"
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &spoofed_channel_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out.data_json.expect("spoofed channel_id must return toast");
        assert_eq!(data["toast"]["type"], "warning");
        assert!(
            data.get("card").is_none(),
            "cross-channel spoofed card action must NOT return a card update: {data}"
        );
        assert_eq!(
            inbox.len().await,
            0,
            "cross-channel spoofed card action must NOT call runtime.admit"
        );

        // 8. Non-JSON / unknown / malformed action.value and corrupt payload -> synchronous warning toast, 0 admit calls, no panic.
        let bad_cases = vec![
            make_card_event("ev_bad_1", "ou_owner", json!("not-valid-json"), Value::Null),
            make_card_event(
                "ev_bad_2",
                "ou_owner",
                json!({ "kind": "unknown_op" }),
                Value::Null,
            ),
            make_card_event("ev_bad_3", "ou_owner", json!(42), Value::Null),
            make_card_event(
                "ev_bad_4",
                "ou_owner",
                json!({ "kind": "approval", "approval_id": "", "decision": "approve" }),
                Value::Null,
            ),
            b"{invalid json".to_vec(),
        ];
        for raw in bad_cases {
            let out = router
                .handle_ws_data_frame(MESSAGE_TYPE_CARD, &raw, &runtime)
                .await;
            assert_eq!(out.code, 200);
            let data = out
                .data_json
                .expect("malformed card callback must return warning toast");
            assert_eq!(data["toast"]["type"], "warning");
            assert!(data.get("card").is_none());
        }
        assert_eq!(
            inbox.len().await,
            0,
            "malformed card payloads must never call admit"
        );
    }

    #[tokio::test]
    async fn image_only_debounce_merges_followup_caption_and_flushes_standalone_images() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("inbound-debounce");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_debounce_test".to_owned(),
            app_secret: Some("sec_debounce_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            image_only_debounce_ms: 150,
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // 1. Image-only followed within 150ms by a text caption merges into one envelope.
        let img_ev = make_message_event(
            "ev_deb_img_1",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_deb_img_1",
            None,
            "image",
            json!({ "image_key": "img_deb_1" }),
            Value::Null,
        );
        assert_eq!(
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &img_ev, &runtime)
                .await
                .code,
            200
        );
        assert_eq!(
            inbox.len().await,
            0,
            "image-only should buffer during debounce window"
        );

        let caption_ev = make_message_event(
            "ev_deb_txt_1",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_deb_txt_1",
            None,
            "text",
            json!({ "text": "what error is in this screenshot?" }),
            Value::Null,
        );
        assert_eq!(
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &caption_ev, &runtime)
                .await
                .code,
            200
        );
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        let InboundKind::Prompt {
            text, attachments, ..
        } = &batch[0].kind
        else {
            panic!("expected merged Prompt");
        };
        assert_eq!(text, "what error is in this screenshot?");
        assert_eq!(attachments.len(), 1);

        // 2. Standalone image-only with no follow-up flushes after debounce window.
        let img_ev_2 = make_message_event(
            "ev_deb_img_2",
            "user",
            "ou_alice",
            "oc_p2p",
            "p2p",
            "om_deb_img_2",
            None,
            "image",
            json!({ "image_key": "img_deb_2" }),
            Value::Null,
        );
        assert_eq!(
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &img_ev_2, &runtime)
                .await
                .code,
            200
        );
        let flushed = inbox.wait_for_len(1, Duration::from_secs(2)).await;
        assert_eq!(flushed.len(), 1);
        let InboundKind::Prompt { attachments, .. } = &flushed[0].kind else {
            panic!("expected standalone flushed image Prompt");
        };
        assert_eq!(attachments.len(), 1);
    }

    #[tokio::test]
    async fn group_post_at_element_resolves_masked_placeholder_mentions_and_supports_stop_command()
    {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("inbound-post-at");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_post_at_test".to_owned(),
            app_secret: Some("sec_post_at_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        assert_eq!(
            auth.bot_open_id().await.unwrap().as_deref(),
            Some(BOT_OPEN_ID)
        );
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        let mentions = json!([
            { "key": "@_user_1", "id": { "open_id": BOT_OPEN_ID }, "name": "Pi Bot" },
            { "key": "@_user_2", "id": { "open_id": "ou_carol" }, "name": "Carol" }
        ]);

        // 1. Group post with masked `@_user_1` for bot and `@_user_2` (omitted user_name) for Carol.
        let post_prompt = make_message_event(
            "ev_post_at_1",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_post_at_1",
            None,
            "post",
            json!({
                "title": "",
                "content": [[
                    { "tag": "at", "user_id": "@_user_1", "user_name": "Pi Bot" },
                    { "tag": "text", "text": " ask " },
                    { "tag": "at", "user_id": "@_user_2" },
                    { "tag": "text", "text": " to check logs" }
                ]]
            }),
            mentions.clone(),
        );
        assert_eq!(
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &post_prompt, &runtime)
                .await
                .code,
            200
        );
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert!(
            matches!(
                &batch[0].kind,
                InboundKind::Prompt { text, .. } if text == "ask @Carol to check logs"
            ),
            "expected bot at-mention stripped and non-bot name resolved from mentions, got {:?}",
            batch[0].kind
        );

        // 2. Group post `@Bot /stop` maps to ControlAction::Interrupt.
        let post_stop = make_message_event(
            "ev_post_at_stop",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_post_at_2",
            Some("om_post_at_1"),
            "post",
            json!({
                "content": [[
                    { "tag": "at", "user_id": "@_user_1", "user_name": "Pi Bot" },
                    { "tag": "text", "text": " /stop" }
                ]]
            }),
            mentions.clone(),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &post_stop, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].kind,
            InboundKind::Control {
                action: ControlAction::Interrupt
            }
        );

        // 3. Group post `@Bot /adopt sess-99` maps to ControlAction::AdoptSession.
        let post_adopt = make_message_event(
            "ev_post_at_adopt",
            "user",
            "ou_bob",
            "oc_grp",
            "group",
            "om_post_at_3",
            Some("om_post_at_1"),
            "post",
            json!({
                "content": [[
                    { "tag": "at", "user_id": "@_user_1", "user_name": "Pi Bot" },
                    { "tag": "text", "text": " /adopt sess-99" }
                ]]
            }),
            mentions,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &post_adopt, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].kind,
            InboundKind::Control {
                action: ControlAction::AdoptSession {
                    session_id: "sess-99".to_owned()
                }
            }
        );
    }

    #[tokio::test]
    async fn unmentioned_group_message_skips_bot_info_http_probe() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state.clone()).await;
        let tmp = TempTestDir::new("inbound-skip-bot-probe");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_skip_probe".to_owned(),
            app_secret: Some("sec_skip_probe".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // Cold bot_open_id cache + group message with empty mentions must NOT call `/open-apis/bot/v3/info`.
        let unmentioned = make_message_event(
            "ev_grp_unmentioned_cold",
            "user",
            "ou_chatter",
            "oc_grp_busy",
            "group",
            "om_grp_chatter_1",
            None,
            "text",
            json!({ "text": "anyone up for lunch?" }),
            json!([]),
        );
        let outcome = router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unmentioned, &runtime)
            .await;
        assert_eq!(outcome.code, 200);
        assert_eq!(inbox.len().await, 0);
        assert_eq!(
            server_state.bot_info_hits.load(Ordering::SeqCst),
            0,
            "unmentioned group message must skip /open-apis/bot/v3/info HTTP probe"
        );
    }

    #[test]
    fn parse_control_shortcut_recognizes_all_panel_slash_commands_and_preserves_stop_adopt() {
        assert_eq!(
            parse_control_shortcut("/stop"),
            Some(ControlAction::Interrupt)
        );
        assert_eq!(
            parse_control_shortcut("/adopt sess-1"),
            Some(ControlAction::AdoptSession {
                session_id: "sess-1".to_owned(),
            })
        );
        assert_eq!(
            parse_control_shortcut("/steer pivot to bug #42\nkeep tests green"),
            Some(ControlAction::Steer {
                text: "pivot to bug #42\nkeep tests green".to_owned(),
            })
        );
        assert_eq!(
            parse_control_shortcut("/STEER check form adapter"),
            Some(ControlAction::Steer {
                text: "check form adapter".to_owned(),
            })
        );
        assert_eq!(
            parse_control_shortcut("/steer"),
            Some(ControlAction::Command {
                command: "/steer-mode".to_owned(),
            })
        );

        let expected_commands = [
            "/panel",
            "/STATUS",
            "/mode",
            "/mode bypass",
            "/steer-mode",
            "/steer-mode steer",
            "/STEER-MODE batch",
            "/model openai/gpt-5",
            "/workspace pi-rs",
            "/budget",
            "/dream",
            "/dream force",
            "/approvals",
            "/jobs",
            "/signals",
            "/SIGNALS",
            "/help",
        ];
        for cmd in expected_commands {
            assert_eq!(
                parse_control_shortcut(cmd),
                Some(ControlAction::Command {
                    command: cmd.to_owned(),
                }),
                "expected `{cmd}` to map to ControlAction::Command"
            );
        }

        for non_cmd in ["/unknown", "/panel-extra", "/status/ok", "/adopt"] {
            assert_eq!(
                parse_control_shortcut(non_cmd),
                None,
                "expected `{non_cmd}` NOT to be parsed as a control shortcut"
            );
        }
        assert!(matches!(
            build_inbound_kind("/unknown".to_owned(), Vec::new(), Vec::new()),
            Some(InboundKind::Prompt { text, .. }) if text == "/unknown"
        ));
    }

    #[tokio::test]
    async fn panel_card_callback_extracts_select_static_option_and_returns_in_place_card_update() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("inbound-panel-select");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_panel_select".to_owned(),
            app_secret: Some("sec_panel_select".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        let updated_panel = ControlPanel {
            title: "🎛️ Pi 控制面板".to_owned(),
            badge: Some("auto（配置默认）".to_owned()),
            summary_markdown: "- **当前模型**：`openai/gpt-5`".to_owned(),
            rows: vec![ControlPanelRow::Buttons {
                label: Some("快捷操作".to_owned()),
                buttons: vec![ControlPanelButton {
                    action_id: "panel:refresh".to_owned(),
                    value: None,
                    label: "🔄 刷新".to_owned(),
                    style: OutboundButtonStyle::Secondary,
                    active: false,
                }],
            }],
        };
        inbox
            .set_mode(MockReceiptMode::AcceptWithSyncReply(ControlReply {
                toast: Some(ControlToast {
                    level: ControlToastLevel::Success,
                    message: "已切换模型为 openai/gpt-5".to_owned(),
                }),
                updated_panel: Some(updated_panel),
                fallback_markdown: None,
            }))
            .await;

        let select_payload = serde_json::to_vec(&json!({
            "schema": "2.0",
            "header": {
                "event_id": "ev_panel_select_1",
                "event_type": "card.action.trigger",
                "create_time": "1730000003000"
            },
            "event": {
                "operator": { "open_id": "ou_owner" },
                "token": "tok_panel_select_1",
                "action": {
                    "tag": "select_static",
                    "option": "openai/gpt-5",
                    "value": {
                        "kind": "panel",
                        "action_id": "panel:model",
                        "channel_id": "feishu",
                        "conversation_id": "oc_p2p"
                    }
                },
                "context": {
                    "open_message_id": "om_panel_card_1",
                    "open_chat_id": "oc_p2p"
                }
            }
        }))
        .unwrap();

        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &select_payload, &runtime)
            .await;
        assert_eq!(out.code, 200);
        let data = out
            .data_json
            .expect("panel select callback must return sync response JSON");
        assert_eq!(data["toast"]["type"], "success");
        assert_eq!(data["toast"]["content"], "已切换模型为 openai/gpt-5");
        assert_eq!(data["card"]["type"], "raw");
        assert_eq!(data["card"]["data"]["schema"], "2.0");

        let admitted = inbox.take_all().await;
        assert_eq!(admitted.len(), 1);
        assert_eq!(
            admitted[0].kind,
            InboundKind::Control {
                action: ControlAction::PanelAction {
                    action_id: "panel:model".to_owned(),
                    value: Some("openai/gpt-5".to_owned()),
                }
            }
        );
    }

    #[tokio::test]
    async fn panel_card_callback_with_toast_only_omits_card_field() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("inbound-panel-toast-only");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_panel_toast".to_owned(),
            app_secret: Some("sec_panel_toast".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // 1. Busy thread warning (`updated_panel: None`) -> warning toast with NO `card` field.
        inbox
            .set_mode(MockReceiptMode::AcceptWithSyncReply(ControlReply {
                toast: Some(ControlToast {
                    level: ControlToastLevel::Warning,
                    message: "当前会话正在执行任务，请等待完成或先 /stop 后再切换模型".to_owned(),
                }),
                updated_panel: None,
                fallback_markdown: None,
            }))
            .await;
        let busy_payload = serde_json::to_vec(&json!({
            "schema": "2.0",
            "header": {
                "event_id": "ev_panel_busy_1",
                "event_type": "card.action.trigger",
                "create_time": "1730000004000"
            },
            "event": {
                "operator": { "open_id": "ou_owner" },
                "token": "tok_panel_busy_1",
                "action": {
                    "tag": "select_static",
                    "option": "openai/gpt-5",
                    "value": {
                        "kind": "panel",
                        "action_id": "panel:model",
                        "channel_id": "feishu",
                        "conversation_id": "oc_p2p"
                    }
                },
                "context": {
                    "open_message_id": "om_panel_card_2",
                    "open_chat_id": "oc_p2p"
                }
            }
        }))
        .unwrap();

        let busy_out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &busy_payload, &runtime)
            .await;
        assert_eq!(busy_out.code, 200);
        let busy_data = busy_out.data_json.expect("busy panel callback toast");
        assert_eq!(busy_data["toast"]["type"], "warning");
        assert!(
            busy_data.get("card").is_none(),
            "toast-only panel callback MUST omit `card` field: {busy_data}"
        );

        // 2. Non-owner click (`InboxReceipt::ignored()`) -> warning toast with NO `card` field.
        inbox.set_mode(MockReceiptMode::Ignored).await;
        let non_owner_payload = serde_json::to_vec(&json!({
            "schema": "2.0",
            "header": {
                "event_id": "ev_panel_non_owner_1",
                "event_type": "card.action.trigger",
                "create_time": "1730000005000"
            },
            "event": {
                "operator": { "open_id": "ou_mallory" },
                "token": "tok_panel_non_owner_1",
                "action": {
                    "tag": "button",
                    "value": {
                        "kind": "panel",
                        "action_id": "panel:mode",
                        "value": "bypass",
                        "channel_id": "feishu",
                        "conversation_id": "oc_p2p"
                    }
                },
                "context": {
                    "open_message_id": "om_panel_card_2",
                    "open_chat_id": "oc_p2p"
                }
            }
        }))
        .unwrap();

        let non_owner_out = router
            .handle_ws_data_frame(MESSAGE_TYPE_CARD, &non_owner_payload, &runtime)
            .await;
        assert_eq!(non_owner_out.code, 200);
        let non_owner_data = non_owner_out
            .data_json
            .expect("non-owner panel callback toast");
        assert_eq!(non_owner_data["toast"]["type"], "warning");
        assert_eq!(non_owner_data["toast"]["content"], NON_OWNER_TOAST);
        assert!(
            non_owner_data.get("card").is_none(),
            "non-owner panel callback MUST omit `card` field: {non_owner_data}"
        );
    }

    #[derive(Clone, Default)]
    struct FailBotInfoState {
        bot_info_hits: Arc<AtomicUsize>,
    }

    async fn spawn_failing_bot_info_server(state: FailBotInfoState) -> String {
        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(|| async {
                    Json(json!({
                        "code": 0,
                        "msg": "ok",
                        "tenant_access_token": "t-fail-bot-tok",
                        "expire": 7200
                    }))
                }),
            )
            .route(
                "/open-apis/bot/v3/info",
                get(|State(state): State<FailBotInfoState>| async move {
                    state.bot_info_hits.fetch_add(1, Ordering::SeqCst);
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(json!({ "code": 999, "msg": "bot info unavailable" })),
                    )
                }),
            )
            .with_state(state);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    #[allow(clippy::too_many_arguments)]
    fn make_raw_sender_message_event(
        event_id: &str,
        sender: Value,
        chat_id: &str,
        chat_type: &str,
        message_id: &str,
        root_id: Option<&str>,
        message_type: &str,
        content: Value,
        mentions: Value,
    ) -> Vec<u8> {
        let mut msg = json!({
            "message_id": message_id,
            "chat_id": chat_id,
            "chat_type": chat_type,
            "message_type": message_type,
            "content": serde_json::to_string(&content).unwrap(),
            "create_time": "1730000001000"
        });
        if let Some(root) = root_id {
            msg["root_id"] = json!(root);
        }
        if !mentions.is_null() {
            msg["mentions"] = mentions;
        }
        serde_json::to_vec(&json!({
            "schema": "2.0",
            "header": {
                "event_id": event_id,
                "event_type": "im.message.receive_v1",
                "create_time": "1730000001000"
            },
            "event": {
                "sender": sender,
                "message": msg
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn watch_group_admits_third_party_app_bot_without_open_id_as_observed_signal() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state.clone()).await;
        let tmp = TempTestDir::new("watch-group-app-bot");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_pi_self".to_owned(),
            app_secret: Some("sec_watch_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            watch_groups: vec!["  oc_watch_pulse  ".to_owned()],
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // 1. Third-party app bot with app_id only (NO open_id) and an interactive card.
        let card_ev = make_raw_sender_message_event(
            "ev_wg_pulse_1",
            json!({
                "sender_type": "app",
                "app_id": "cli_pulse_bot"
            }),
            "oc_watch_pulse",
            "group",
            "om_wg_pulse_1",
            None,
            "interactive",
            json!({
                "schema": "2.0",
                "header": { "title": { "tag": "plain_text", "content": "Pulse P0 Alert" } },
                "body": {
                    "elements": [
                        { "tag": "markdown", "content": "5xx spike on `checkout-api`" }
                    ]
                }
            }),
            Value::Null,
        );
        let out = router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &card_ev, &runtime)
            .await;
        assert_eq!(out.code, 200);
        assert_eq!(
            server_state.bot_info_hits.load(Ordering::SeqCst),
            0,
            "app_id-only third-party bot must not force bot/v3/info probe"
        );

        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].thread,
            ThreadKey::thread("feishu", "oc_watch_pulse", "om_wg_pulse_1")
        );
        assert_eq!(batch[0].sender.external_user_id, "cli_pulse_bot");
        assert!(!batch[0].sender.is_verified_owner);
        assert_eq!(
            batch[0].kind,
            InboundKind::ObservedSignal {
                title: Some("Pulse P0 Alert".to_owned()),
                body: "5xx spike on `checkout-api`".to_owned(),
                sender_is_bot: true,
                sender_ids: vec!["cli_pulse_bot".to_owned()],
                message_type: Some("interactive".to_owned()),
                source_label: None,
            }
        );

        // 2. Post message with embedded image in watch_group must NOT download attachments.
        let post_ev = make_raw_sender_message_event(
            "ev_wg_post_1",
            json!({
                "sender_type": "app",
                "app_id": "cli_ci_bot",
                "sender_id": {
                    "open_id": "ou_ci_bot",
                    "user_id": "u_ci_1",
                    "union_id": "on_ci_1"
                }
            }),
            "oc_watch_pulse",
            "group",
            "om_wg_post_1",
            Some("om_wg_root_1"),
            "post",
            json!({
                "title": "CI Failed",
                "content": [
                    [{ "tag": "text", "text": "cargo test failed in pi-core" }],
                    [{ "tag": "img", "image_key": "img_never_download" }]
                ]
            }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &post_ev, &runtime)
            .await;
        assert_eq!(
            server_state.resource_hits.load(Ordering::SeqCst),
            0,
            "watch_group passive observation must never download attachments"
        );
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].sender.external_user_id, "ou_ci_bot");
        assert_eq!(
            batch[0].kind,
            InboundKind::ObservedSignal {
                title: Some("CI Failed".to_owned()),
                body: "cargo test failed in pi-core".to_owned(),
                sender_is_bot: true,
                sender_ids: vec![
                    "ou_ci_bot".to_owned(),
                    "cli_ci_bot".to_owned(),
                    "u_ci_1".to_owned(),
                ],
                message_type: Some("post".to_owned()),
                source_label: None,
            }
        );
    }

    #[tokio::test]
    async fn watch_group_self_loop_drops_matching_app_id_matching_bot_open_id_and_unidentifiable_app_sender()
     {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("watch-group-self-loop");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_pi_self".to_owned(),
            app_secret: Some("sec_self_loop".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            watch_groups: vec!["oc_watch_ops".to_owned()],
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        assert_eq!(
            auth.bot_open_id().await.unwrap().as_deref(),
            Some(BOT_OPEN_ID)
        );
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options.clone(), auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // Sanity check: open_id-only third-party app bot IS admitted once bot_open_id is resolved.
        let other_open_id_ev = make_raw_sender_message_event(
            "ev_other_bot_open_id",
            json!({
                "sender_type": "app",
                "sender_id": { "open_id": "ou_other_third_party_bot" }
            }),
            "oc_watch_ops",
            "group",
            "om_other_bot_open_id",
            None,
            "text",
            json!({ "text": "P1 alert from open_id-only bot" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &other_open_id_ev, &runtime)
            .await;
        let admitted_other = inbox.take_all().await;
        assert_eq!(admitted_other.len(), 1);
        assert_eq!(
            admitted_other[0].sender.external_user_id,
            "ou_other_third_party_bot"
        );
        assert!(matches!(
            &admitted_other[0].kind,
            InboundKind::ObservedSignal { sender_is_bot: true, sender_ids, .. }
                if sender_ids == &vec!["ou_other_third_party_bot".to_owned()]
        ));

        // (a) sender.app_id == options.app_id -> drop.
        let own_app_id_ev = make_raw_sender_message_event(
            "ev_self_a",
            json!({
                "sender_type": "app",
                "app_id": "cli_pi_self"
            }),
            "oc_watch_ops",
            "group",
            "om_self_a",
            None,
            "text",
            json!({ "text": "echo own app_id" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &own_app_id_ev, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        // (b) sender.open_id == cached_bot_open_id -> drop.
        let own_open_id_ev = make_raw_sender_message_event(
            "ev_self_b",
            json!({
                "sender_type": "app",
                "sender_id": { "open_id": BOT_OPEN_ID }
            }),
            "oc_watch_ops",
            "group",
            "om_self_b",
            None,
            "interactive",
            json!({ "title": "Self Echo", "elements": [[{ "tag": "text", "text": "loop" }]] }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &own_open_id_ev, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        // (c) sender_type == "app" with neither app_id nor open_id -> fail-closed drop.
        let unidentifiable_ev = make_raw_sender_message_event(
            "ev_self_c",
            json!({
                "sender_type": "app",
                "sender_id": { "user_id": "u_only" }
            }),
            "oc_watch_ops",
            "group",
            "om_self_c",
            None,
            "text",
            json!({ "text": "mystery app message" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unidentifiable_ev, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        // (d) sender_type == "app" with only open_id when bot_open_id cannot be resolved -> fail-closed drop.
        let fail_state = FailBotInfoState::default();
        let fail_base_url = spawn_failing_bot_info_server(fail_state.clone()).await;
        let cold_options = FeishuOptions {
            domain: fail_base_url,
            ..options
        };
        let cold_auth = FeishuAuthClient::from_options(&cold_options).unwrap();
        let cold_store = FeishuAttachmentStore::from_options(&cold_options);
        let cold_router = FeishuInboundRouter::new(cold_options, cold_auth, cold_store);
        let open_id_only_unresolvable_ev = make_raw_sender_message_event(
            "ev_self_d",
            json!({
                "sender_type": "app",
                "sender_id": { "open_id": "ou_unknown_app_bot" }
            }),
            "oc_watch_ops",
            "group",
            "om_self_d",
            None,
            "text",
            json!({ "text": "cannot confirm not self" }),
            Value::Null,
        );
        cold_router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &open_id_only_unresolvable_ev, &runtime)
            .await;
        assert_eq!(fail_state.bot_info_hits.load(Ordering::SeqCst), 1);
        assert_eq!(inbox.len().await, 0);
    }

    #[tokio::test]
    async fn watch_group_preserves_human_at_bot_interactive_routing_and_ignores_unwatched_groups() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state.clone()).await;
        let tmp = TempTestDir::new("watch-group-interactive");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_pi_self".to_owned(),
            app_secret: Some("sec_wg_interactive".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            watch_groups: vec!["oc_watch_ops".to_owned()],
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // 1. Human @Bot in watch_group routes to interactive 2A Prompt (not ObservedSignal).
        let human_at_bot = make_message_event(
            "ev_wg_human_at",
            "user",
            "ou_owner",
            "oc_watch_ops",
            "group",
            "om_wg_human_at",
            None,
            "text",
            json!({ "text": "@_user_1 summarize latest deploy" }),
            json!([{ "key": "@_user_1", "id": { "open_id": BOT_OPEN_ID }, "name": "Pi Bot" }]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &human_at_bot, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert!(matches!(
            &batch[0].kind,
            InboundKind::Prompt { text, .. } if text == "summarize latest deploy"
        ));

        // 2. Human `@Bot /signals` routes to ControlAction::Command { command: "/signals" }.
        let human_signals_cmd = make_message_event(
            "ev_wg_human_signals",
            "user",
            "ou_owner",
            "oc_watch_ops",
            "group",
            "om_wg_human_signals",
            None,
            "text",
            json!({ "text": "@_user_1 /signals" }),
            json!([{ "key": "@_user_1", "id": { "open_id": BOT_OPEN_ID }, "name": "Pi Bot" }]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &human_signals_cmd, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].kind,
            InboundKind::Control {
                action: ControlAction::Command {
                    command: "/signals".to_owned()
                }
            }
        );

        // 3. Human non-@Bot message in watch_group emits ObservedSignal (not Prompt),
        //    and standalone image without @Bot is ignored with zero resource downloads.
        let human_chatter = make_message_event(
            "ev_wg_human_plain",
            "user",
            "ou_colleague",
            "oc_watch_ops",
            "group",
            "om_wg_human_plain",
            None,
            "text",
            json!({ "text": "staging looks slow" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &human_chatter, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(
            batch[0].kind,
            InboundKind::ObservedSignal {
                title: None,
                body: "staging looks slow".to_owned(),
                sender_is_bot: false,
                sender_ids: vec!["ou_colleague".to_owned()],
                message_type: Some("text".to_owned()),
                source_label: None,
            }
        );

        let hits_before_img = server_state.resource_hits.load(Ordering::SeqCst);
        let human_img = make_message_event(
            "ev_wg_human_img",
            "user",
            "ou_colleague",
            "oc_watch_ops",
            "group",
            "om_wg_human_img",
            None,
            "image",
            json!({ "image_key": "img_wg_skip" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &human_img, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);
        assert_eq!(
            server_state.resource_hits.load(Ordering::SeqCst),
            hits_before_img
        );

        // 4. Unwatched group: non-@Bot human message and third-party app bot card are both dropped.
        let unwatched_human = make_message_event(
            "ev_unwatched_human",
            "user",
            "ou_colleague",
            "oc_unwatched",
            "group",
            "om_unwatched_1",
            None,
            "text",
            json!({ "text": "unwatched chatter" }),
            Value::Null,
        );
        let unwatched_bot = make_raw_sender_message_event(
            "ev_unwatched_bot",
            json!({ "sender_type": "app", "app_id": "cli_pulse_bot" }),
            "oc_unwatched",
            "group",
            "om_unwatched_2",
            None,
            "interactive",
            json!({ "title": "Alert", "elements": [[{ "tag": "text", "text": "5xx" }]] }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unwatched_human, &runtime)
            .await;
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unwatched_bot, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);
    }

    #[tokio::test]
    async fn watch_group_malformed_sender_type_and_empty_sender_ids_fail_closed() {
        let server_state = MockInboundServerState::default();
        let base_url = spawn_mock_inbound_server(server_state).await;
        let tmp = TempTestDir::new("watch-group-malformed-sender");

        let options = FeishuOptions {
            domain: base_url,
            app_id: "cli_pi_self".to_owned(),
            app_secret: Some("sec_malformed".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            watch_groups: vec!["oc_watch_ops".to_owned()],
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        assert_eq!(
            auth.bot_open_id().await.unwrap().as_deref(),
            Some(BOT_OPEN_ID)
        );
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options.clone(), auth, store);
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // (a) Missing `sender_type` with third-party `app_id` -> `sender_is_bot: true`.
        let missing_type_third_party = make_raw_sender_message_event(
            "ev_mal_1",
            json!({ "app_id": "cli_pulse_bot" }),
            "oc_watch_ops",
            "group",
            "om_mal_1",
            None,
            "text",
            json!({ "text": "P0 spike" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &missing_type_third_party, &runtime)
            .await;
        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].sender.external_user_id, "cli_pulse_bot");
        assert_eq!(
            batch[0].kind,
            InboundKind::ObservedSignal {
                title: None,
                body: "P0 spike".to_owned(),
                sender_is_bot: true,
                sender_ids: vec!["cli_pulse_bot".to_owned()],
                message_type: Some("text".to_owned()),
                source_label: None,
            }
        );

        // Missing `sender_type` with `app_id == options.app_id` -> dropped (self-loop guard).
        let missing_type_own_app = make_raw_sender_message_event(
            "ev_mal_2",
            json!({ "app_id": "cli_pi_self" }),
            "oc_watch_ops",
            "group",
            "om_mal_2",
            None,
            "text",
            json!({ "text": "self echo" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &missing_type_own_app, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        // Missing `sender_type` with `open_id == bot_open_id` -> dropped.
        let missing_type_own_open_id = make_raw_sender_message_event(
            "ev_mal_3",
            json!({ "sender_id": { "open_id": BOT_OPEN_ID } }),
            "oc_watch_ops",
            "group",
            "om_mal_3",
            None,
            "text",
            json!({ "text": "self open_id echo" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &missing_type_own_open_id, &runtime)
            .await;
        assert_eq!(inbox.len().await, 0);

        // Missing/unknown `sender_type` with `open_id` when `bot_open_id` cannot be resolved -> dropped.
        let fail_state = FailBotInfoState::default();
        let fail_base_url = spawn_failing_bot_info_server(fail_state.clone()).await;
        let cold_options = FeishuOptions {
            domain: fail_base_url,
            ..options
        };
        let cold_auth = FeishuAuthClient::from_options(&cold_options).unwrap();
        let cold_store = FeishuAttachmentStore::from_options(&cold_options);
        let cold_router = FeishuInboundRouter::new(cold_options, cold_auth, cold_store);
        let unknown_type_unresolvable = make_raw_sender_message_event(
            "ev_mal_4",
            json!({ "sender_type": "unknown", "sender_id": { "open_id": "ou_mystery" } }),
            "oc_watch_ops",
            "group",
            "om_mal_4",
            None,
            "text",
            json!({ "text": "unresolvable bot id" }),
            Value::Null,
        );
        cold_router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &unknown_type_unresolvable, &runtime)
            .await;
        assert_eq!(fail_state.bot_info_hits.load(Ordering::SeqCst), 1);
        assert_eq!(inbox.len().await, 0);

        // (b) Missing/malformed/app/user `sender_type` with all sender IDs empty -> fail-closed drop.
        for (idx, sender_json) in [
            json!({}),
            json!({ "sender_type": "unknown", "sender_id": { "open_id": "  ", "user_id": "", "app_id": "" } }),
            json!({ "sender_type": "app", "sender_id": {} }),
            json!({ "sender_type": "user", "sender_id": {} }),
        ]
        .into_iter()
        .enumerate()
        {
            let empty_ids_ev = make_raw_sender_message_event(
                &format!("ev_mal_empty_{idx}"),
                sender_json,
                "oc_watch_ops",
                "group",
                &format!("om_mal_empty_{idx}"),
                None,
                "text",
                json!({ "text": "should be dropped" }),
                Value::Null,
            );
            router
                .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &empty_ids_ev, &runtime)
                .await;
        }
        assert_eq!(
            inbox.len().await,
            0,
            "payloads with all sender IDs empty must never be admitted as app:unknown"
        );
    }

    #[tokio::test]
    async fn watch_group_observed_signal_resolves_sender_display_name_and_respects_timeout() {
        #[derive(Clone)]
        struct MemberServerState {
            member_hits: Arc<AtomicUsize>,
            delay_ms: Arc<AtomicU64>,
        }

        let state = MemberServerState {
            member_hits: Arc::new(AtomicUsize::new(0)),
            delay_ms: Arc::new(AtomicU64::new(0)),
        };

        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "tenant_access_token": "t-inbound-member-tok",
                            "expire": 7200
                        })),
                    )
                }),
            )
            .route(
                "/open-apis/bot/v3/info",
                get(|| async {
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "bot": { "open_id": BOT_OPEN_ID }
                        })),
                    )
                }),
            )
            .route(
                "/open-apis/im/v1/chats/{chat_id}/members",
                get(|State(st): State<MemberServerState>| async move {
                    st.member_hits.fetch_add(1, Ordering::SeqCst);
                    let delay = st.delay_ms.load(Ordering::SeqCst);
                    if delay > 0 {
                        tokio::time::sleep(Duration::from_millis(delay)).await;
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "code": 0,
                            "msg": "ok",
                            "data": {
                                "has_more": false,
                                "items": [
                                    { "member_id": "ou_alice", "name": "爱丽丝" }
                                ]
                            }
                        })),
                    )
                }),
            )
            .with_state(state.clone());

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tmp = TempTestDir::new("watch-group-member-names");
        let options = FeishuOptions {
            domain: format!("http://{addr}"),
            app_id: "cli_pi_self".to_owned(),
            app_secret: Some("sec_watch_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            watch_groups: vec!["oc_watch_team".to_owned(), "oc_watch_slow".to_owned()],
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let members = crate::members::ChatMemberNameCache::new();
        let router = FeishuInboundRouter::with_member_cache(options, auth, store, members)
            .with_member_lookup_timeout(Duration::from_millis(80));
        let inbox = Arc::new(ConfigurableInbox::default());
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        // 1. Prompt member lookup enriches `ObservedSignal.sender.display_name` and caches it.
        let ev1 = make_raw_sender_message_event(
            "ev_name_1",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_alice" } }),
            "oc_watch_team",
            "group",
            "om_name_1",
            None,
            "text",
            json!({ "text": "@Owner check meetings" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev1, &runtime)
            .await;

        let ev2 = make_raw_sender_message_event(
            "ev_name_2",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_alice" } }),
            "oc_watch_team",
            "group",
            "om_name_2",
            None,
            "text",
            json!({ "text": "@Owner another question" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev2, &runtime)
            .await;

        let batch = inbox.take_all().await;
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].sender.display_name.as_deref(), Some("爱丽丝"));
        assert_eq!(batch[1].sender.display_name.as_deref(), Some("爱丽丝"));
        assert_eq!(
            state.member_hits.load(Ordering::SeqCst),
            1,
            "second message in same chat must hit ChatMemberNameCache without extra HTTP call"
        );

        // 2. Slow `/members` (> timeout) degrades gracefully without blocking WS ACK.
        state.delay_ms.store(300, Ordering::SeqCst);
        let started = std::time::Instant::now();
        let ev_slow = make_raw_sender_message_event(
            "ev_name_slow",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_alice" } }),
            "oc_watch_slow",
            "group",
            "om_name_slow",
            None,
            "text",
            json!({ "text": "@Owner slow member api" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_slow, &runtime)
            .await;
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "slow member lookup must respect bounded WS timeout (elapsed: {:?})",
            started.elapsed()
        );
        let slow_batch = inbox.take_all().await;
        assert_eq!(slow_batch.len(), 1);
        assert_eq!(slow_batch[0].sender.external_user_id, "ou_alice");
        assert_eq!(slow_batch[0].sender.display_name, None);

        // 3. Human `@Bot` message in a watch group also populates `sender.display_name` from cache.
        state.delay_ms.store(0, Ordering::SeqCst);
        let ev_at_bot = make_raw_sender_message_event(
            "ev_name_at_bot",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_alice" } }),
            "oc_watch_team",
            "group",
            "om_name_at_bot",
            None,
            "text",
            json!({ "text": "@_user_1 你是什么成分" }),
            json!([{
                "key": "@_user_1",
                "id": { "open_id": BOT_OPEN_ID },
                "name": "Bot"
            }]),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_at_bot, &runtime)
            .await;
        let bot_batch = inbox.take_all().await;
        assert_eq!(bot_batch.len(), 1);
        assert!(matches!(bot_batch[0].kind, InboundKind::Prompt { .. }));
        assert_eq!(bot_batch[0].sender.display_name.as_deref(), Some("爱丽丝"));
    }

    #[tokio::test]
    async fn watch_group_followup_without_mention_never_hijacks_guest_or_non_owner_replies_from_observed_signal()
     {
        struct OwnerVsGuestInbox {
            owner_id: &'static str,
            envelopes: Mutex<Vec<InboundEnvelope>>,
        }

        impl InboxSink for OwnerVsGuestInbox {
            fn admit<'life0, 'async_trait>(
                &'life0 self,
                envelope: InboundEnvelope,
            ) -> Pin<
                Box<
                    dyn Future<Output = Result<InboxReceipt, InboxAdmitError>>
                        + Send
                        + 'async_trait,
                >,
            >
            where
                'life0: 'async_trait,
                Self: 'async_trait,
            {
                Box::pin(async move {
                    let is_owner = envelope.sender.external_user_id == self.owner_id;
                    let is_prompt = matches!(envelope.kind, InboundKind::Prompt { .. });
                    self.envelopes.lock().await.push(envelope);
                    if is_prompt && !is_owner {
                        Ok(InboxReceipt::accepted("guest-signal:r-guest-1"))
                    } else {
                        Ok(InboxReceipt::accepted("owner-r-1"))
                    }
                })
            }
        }

        let app = Router::new()
            .route(
                "/open-apis/auth/v3/tenant_access_token/internal",
                post(|| async {
                    Json(json!({ "code": 0, "tenant_access_token": "tok_fu", "expire": 7200 }))
                }),
            )
            .route(
                "/open-apis/bot/v3/info",
                get(|| async { Json(json!({ "code": 0, "bot": { "open_id": BOT_OPEN_ID } })) }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tmp = TempTestDir::new("watch-group-followup-guest-isolation");
        let options = FeishuOptions {
            domain: format!("http://{addr}"),
            app_id: "cli_pi_self".to_owned(),
            app_secret: Some("sec_fu_test".to_owned()),
            attachment_dir: Some(tmp.path().join("attachments")),
            watch_groups: vec!["oc_watch_fu".to_owned()],
            follow_up_without_mention: true,
            ..FeishuOptions::default()
        };
        let auth = FeishuAuthClient::from_options(&options).unwrap();
        let store = FeishuAttachmentStore::from_options(&options);
        let router = FeishuInboundRouter::new(options, auth, store);
        let inbox = Arc::new(OwnerVsGuestInbox {
            owner_id: "ou_owner",
            envelopes: Mutex::new(Vec::new()),
        });
        let runtime = ChannelRuntimeContext::new(inbox.clone());

        let bot_mentions = json!([{
            "key": "@_user_1",
            "id": { "open_id": BOT_OPEN_ID },
            "name": "Bot"
        }]);

        // 1. Colleague Alice @Bot starts thread `om_guest_root` -> Guest receipt must NOT activate
        //    follow-up tracking, even after outbound delivery calls `record_active_bot_thread`.
        let ev_guest_at = make_raw_sender_message_event(
            "ev_fu_1",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_alice" } }),
            "oc_watch_fu",
            "group",
            "om_guest_root",
            None,
            "text",
            json!({ "text": "@_user_1 hi guest" }),
            bot_mentions.clone(),
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_guest_at, &runtime)
            .await;
        let guest_thread = ThreadKey::thread("feishu", "oc_watch_fu", "om_guest_root");
        router.record_active_bot_thread(&guest_thread);
        assert!(
            !router.is_active_bot_thread(&guest_thread),
            "guest-signal thread must NOT be promoted into active_bot_threads"
        );

        // 2. Alice replies in `om_guest_root` WITHOUT @Bot (`@Owner check this`) -> must route as
        //    `ObservedSignal`, NOT `Prompt`!
        let ev_guest_reply = make_raw_sender_message_event(
            "ev_fu_2",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_alice" } }),
            "oc_watch_fu",
            "group",
            "om_guest_reply",
            Some("om_guest_root"),
            "text",
            json!({ "text": "@Owner please check this" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_guest_reply, &runtime)
            .await;

        // 3. Owner @Bot starts thread `om_owner_root` -> activates follow-up for Owner ONLY.
        let ev_owner_at = make_raw_sender_message_event(
            "ev_fu_3",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_owner" } }),
            "oc_watch_fu",
            "group",
            "om_owner_root",
            None,
            "text",
            json!({ "text": "@_user_1 owner start" }),
            bot_mentions,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_owner_at, &runtime)
            .await;

        // 3a. Owner replies in `om_owner_root` WITHOUT @Bot -> admitted as interactive `Prompt`.
        let ev_owner_fu = make_raw_sender_message_event(
            "ev_fu_4",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_owner" } }),
            "oc_watch_fu",
            "group",
            "om_owner_reply",
            Some("om_owner_root"),
            "text",
            json!({ "text": "owner follow up without mention" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_owner_fu, &runtime)
            .await;

        // 3b. Colleague Bob replies in Owner's `om_owner_root` WITHOUT @Bot -> must fall through
        //     to `ObservedSignal` (never hijacked into Guest `Prompt`)!
        let ev_bob_in_owner_thread = make_raw_sender_message_event(
            "ev_fu_5",
            json!({ "sender_type": "user", "sender_id": { "open_id": "ou_bob" } }),
            "oc_watch_fu",
            "group",
            "om_bob_reply",
            Some("om_owner_root"),
            "text",
            json!({ "text": "@Owner bob chiming in" }),
            Value::Null,
        );
        router
            .handle_ws_data_frame(MESSAGE_TYPE_EVENT, &ev_bob_in_owner_thread, &runtime)
            .await;

        let captured = inbox.envelopes.lock().await.clone();
        assert_eq!(captured.len(), 5);
        assert!(matches!(captured[0].kind, InboundKind::Prompt { .. }));
        assert!(
            matches!(captured[1].kind, InboundKind::ObservedSignal { .. }),
            "colleague unmentioned reply in Guest thread must stay ObservedSignal: {:?}",
            captured[1].kind
        );
        assert!(matches!(captured[2].kind, InboundKind::Prompt { .. }));
        assert!(
            matches!(captured[3].kind, InboundKind::Prompt { .. }),
            "Owner unmentioned follow-up in Owner thread must stay Prompt: {:?}",
            captured[3].kind
        );
        assert!(
            matches!(captured[4].kind, InboundKind::ObservedSignal { .. }),
            "colleague unmentioned reply in Owner active thread must stay ObservedSignal: {:?}",
            captured[4].kind
        );
    }
}
