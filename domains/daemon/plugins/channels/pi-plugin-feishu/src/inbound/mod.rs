mod admission;
mod card_action;
mod command;
mod message_parse;
mod thread_card_text;
pub(crate) mod thread_context;
mod types;

pub(crate) use message_parse::parse_message_content;
pub(crate) use types::{FeishuMention, FeishuUserIds, non_empty_trimmed, parse_timestamp_ms};

#[cfg(test)]
use command::{build_inbound_kind, parse_control_shortcut};

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use pi_channel_sdk::{
    ChannelPrincipal, ChannelRuntimeContext, InboundEnvelope, InboundKind, ThreadKey,
};
use serde_json::Value;
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

use self::admission::{assemble_envelope, record_active_thread_in_set};
use self::card_action::toast_payload;
use self::message_parse::{
    extract_observed_signal_content as parse_observed_signal,
    mentions_include_open_id as check_mentions_include_open_id,
};
use self::types::{ImMessageReceiveEnvelope, extract_sender_identity};
use crate::FeishuOptions;
use crate::auth::FeishuAuthClient;
use crate::media::FeishuAttachmentStore;
use crate::members::{ChatMemberNameCache, INBOUND_MEMBER_LOOKUP_TIMEOUT};
use crate::ws::WsDataDispatchOutcome;
use crate::ws::proto::{MESSAGE_TYPE_CARD, MESSAGE_TYPE_EVENT};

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
                .is_some_and(|id| check_mentions_include_open_id(&message.mentions, id));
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

            let Some((title, body)) = parse_observed_signal(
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
                    .is_some_and(|id| check_mentions_include_open_id(&message.mentions, id));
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
}

#[cfg(test)]
#[path = "../../tests/unit/inbound_tests.rs"]
mod tests;
