#![deny(unsafe_code)]
#![deny(unsafe_op_in_unsafe_fn)]

//! Pure-Rust native Feishu / Lark channel plugin for `pi-daemon`.

pub(crate) mod auth;
pub(crate) mod cards;
mod config;
pub(crate) mod inbound;
pub(crate) mod media;
pub(crate) mod members;
pub(crate) mod outbound;
mod probe;
pub(crate) mod ws;

pub(crate) use inbound::thread_context;
pub(crate) use media as attachments;

pub use config::{FeishuCardMode, FeishuOptions};
pub use probe::{FeishuProbeReport, FeishuProbeStep, probe_connectivity};

use std::fmt;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use pi_channel_sdk::{
    ChannelCapabilities, ChannelDeliveryError, ChannelPlugin, ChannelRuntimeContext,
    LiveProgressTarget, OutboundDelivery, OutboundReceipt, RunProgressView, ThreadContextMessage,
    ThreadKey,
};
use pi_contract::{
    AbortSignal, PluginError, PluginId, PrepareContext, PrepareError, PrepareResult,
};

use crate::auth::FeishuAuthClient;
use crate::inbound::FeishuInboundRouter;
use crate::media::FeishuAttachmentStore;
use crate::members::ChatMemberNameCache;
use crate::outbound::FeishuOutbound;
use crate::ws::run_feishu_ws_loop;

/// Canonical plugin identifier for `pi-plugin-feishu`.
pub const FEISHU_PLUGIN_ID: &str = "pi-plugin-feishu";
/// Default logical channel identifier for Feishu / Lark touchpoints.
pub const FEISHU_CHANNEL_ID: &str = "feishu";
/// Default China Open Platform base URL.
pub const FEISHU_OPEN_BASE_URL: &str = "https://open.feishu.cn";
/// Default International Lark Open Platform base URL.
pub const LARK_OPEN_BASE_URL: &str = "https://open.larksuite.com";

pub const DEFAULT_THROTTLE_MS: u64 = 300;
pub const DEFAULT_MAX_INBOUND_IMAGE_BYTES: u64 = 10 * 1024 * 1024;
pub const DEFAULT_MAX_INBOUND_FILE_BYTES: u64 = 20 * 1024 * 1024;
pub const DEFAULT_IMAGE_ONLY_DEBOUNCE_MS: u64 = 0;
pub const DEFAULT_ATTACHMENT_RETENTION_DAYS: u64 = 7;

const STARTUP_BOT_INFO_TIMEOUT: Duration = Duration::from_secs(3);
const ATTACHMENT_GC_INTERVAL: Duration = Duration::from_secs(24 * 60 * 60);

/// First-party pure-Rust Feishu / Lark [`ChannelPlugin`] implementation for `pi-daemon`.
pub struct FeishuChannelPlugin {
    options: FeishuOptions,
    auth: FeishuAuthClient,
    attachments: FeishuAttachmentStore,
    members: ChatMemberNameCache,
    inbound: FeishuInboundRouter,
    outbound: FeishuOutbound,
}

impl fmt::Debug for FeishuChannelPlugin {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("FeishuChannelPlugin")
            .field("options", &self.options)
            .field("auth", &self.auth)
            .finish_non_exhaustive()
    }
}

impl FeishuChannelPlugin {
    /// Validates `options` and constructs a ready-to-publish [`FeishuChannelPlugin`].
    pub fn from_options(mut options: FeishuOptions) -> PrepareResult<Self> {
        options.validate()?;
        options.channel_id = options.channel_id.trim().to_owned();
        options.app_id = options.app_id.trim().to_owned();
        let auth = FeishuAuthClient::from_options(&options)
            .map_err(|err| PrepareError::InvalidOptions(err.to_string()))?;
        let attachments = FeishuAttachmentStore::from_options(&options);
        let members = ChatMemberNameCache::new();
        let inbound = FeishuInboundRouter::with_member_cache(
            options.clone(),
            auth.clone(),
            attachments.clone(),
            members.clone(),
        );
        let outbound = FeishuOutbound::new(
            options.clone(),
            auth.clone(),
            attachments.clone(),
            inbound.clone(),
        );
        Ok(Self {
            options,
            auth,
            attachments,
            members,
            inbound,
            outbound,
        })
    }

    /// Returns a read-only view of the resolved [`FeishuOptions`] for this channel generation.
    pub fn options(&self) -> &FeishuOptions {
        &self.options
    }
}

#[pi_channel_sdk::channel_plugin]
impl ChannelPlugin for FeishuChannelPlugin {
    type Options = FeishuOptions;

    fn prepare(_context: &PrepareContext, options: Self::Options) -> PrepareResult<Option<Self>> {
        if !options.enabled {
            return Ok(None);
        }
        Self::from_options(options).map(Some)
    }

    fn id(&self) -> PluginId {
        PluginId::new(FEISHU_PLUGIN_ID)
    }

    fn channel_id(&self) -> &str {
        &self.options.channel_id
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            live_progress: true,
            interactive_buttons: true,
            thread_context: true,
            attachments: true,
            control_panel: true,
        }
    }

    async fn start(
        &self,
        runtime: ChannelRuntimeContext,
        cancel: AbortSignal,
    ) -> std::result::Result<(), PluginError> {
        self.outbound.set_log_sink(runtime.log_sink());

        // 1. Best-effort startup 7-day attachment staging GC.
        let gc_store = self.attachments.clone();
        let now_ms = current_unix_ms();
        let _ = tokio::task::spawn_blocking(move || gc_store.gc_expired(now_ms)).await;

        if cancel.is_aborted() {
            self.outbound.close_all_active_streaming_cards().await;
            return Ok(());
        }

        // 2. Best-effort bounded pre-warm of `bot_open_id` (non-fatal if offline at boot).
        tokio::select! {
            _ = cancel.wait() => {
                self.outbound.close_all_active_streaming_cards().await;
                return Ok(());
            }
            _ = tokio::time::timeout(STARTUP_BOT_INFO_TIMEOUT, self.auth.bot_open_id()) => {}
        }

        if cancel.is_aborted() {
            self.outbound.close_all_active_streaming_cards().await;
            return Ok(());
        }

        // 3. Periodic 24-hour attachment staging GC (Spec §5.6); torn down cleanly on exit.
        let periodic_gc_store = self.attachments.clone();
        let gc_cancel = cancel.clone();
        let gc_task = tokio::spawn(async move {
            let mut interval = tokio::time::interval_at(
                tokio::time::Instant::now() + ATTACHMENT_GC_INTERVAL,
                ATTACHMENT_GC_INTERVAL,
            );
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = gc_cancel.wait() => break,
                    _ = interval.tick() => {
                        let store = periodic_gc_store.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            store.gc_expired(current_unix_ms())
                        })
                        .await;
                    }
                }
            }
        });

        // 4. Run the persistent Feishu outbound WebSocket long-connection loop until cancelled.
        let inbound = self.inbound.clone();
        let ws_log_sink = runtime.log_sink();
        let ws_result = run_feishu_ws_loop(self.auth.clone(), ws_log_sink, cancel, move |frame| {
            let inbound = inbound.clone();
            let runtime = runtime.clone();
            async move {
                inbound
                    .handle_ws_data_frame(&frame.frame_type, &frame.payload, &runtime)
                    .await
            }
        })
        .await;

        gc_task.abort();
        let _ = gc_task.await;
        self.outbound.close_all_active_streaming_cards().await;
        ws_result
    }

    async fn deliver(
        &self,
        item: OutboundDelivery,
        signal: AbortSignal,
    ) -> std::result::Result<OutboundReceipt, ChannelDeliveryError> {
        self.outbound.deliver(item, signal).await
    }

    async fn update_live_progress(
        &self,
        target: &LiveProgressTarget,
        snapshot: &RunProgressView,
        signal: AbortSignal,
    ) -> std::result::Result<(), ChannelDeliveryError> {
        self.outbound
            .update_live_progress(target, snapshot, signal)
            .await
    }

    async fn read_thread_context(
        &self,
        thread: &ThreadKey,
        limit: usize,
        signal: AbortSignal,
    ) -> std::result::Result<Vec<ThreadContextMessage>, ChannelDeliveryError> {
        thread_context::fetch_thread_context_with_members(
            &self.auth,
            &self.members,
            thread,
            limit,
            signal,
        )
        .await
    }
}

fn current_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "../tests/unit/lib_tests.rs"]
mod tests;
