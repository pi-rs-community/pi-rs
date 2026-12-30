#![forbid(unsafe_code)]

//! Daemon-level touchpoint channel contracts and atomic generation driver.
//!
//! `pi_channel_sdk` stays strictly free of HTTP, WebSocket, SQLite, and vendor crates.

extern crate self as pi_channel_sdk;

pub use pi_macros::channel_plugin;
#[doc(hidden)]
pub use pi_plugin::__plugin_async_trait;
pub use pi_plugin::{
    AbortHandle, AbortSignal, Environment, FrameStyle, PluginError, PluginId, PrepareContext,
    PrepareError, PrepareResult, Presentation, SemanticColor, StatusIcon, StreamEvent, ViewBlock,
    ViewLine, ViewSpan, ViewStyle,
};

pub const CHANNEL_PLUGIN_ABI_VERSION: u32 = 5;

mod driver;
pub mod kit;
mod types;

pub use driver::{
    ChannelDiagnostic, ChannelDriverError, ChannelPluginDriver, ChannelPluginFactory,
};
pub use types::{
    ApprovalAction, ChannelAdapterDescriptor, ChannelCapabilities, ChannelConfigLoadOutcome,
    ChannelDeliveryError, ChannelDoctorProbe, ChannelDoctorStep, ChannelEnvLookup,
    ChannelExtractRawSecretsFn, ChannelLoadConfigFn, ChannelLogLevel, ChannelLogSink,
    ChannelPlugin, ChannelPrincipal, ChannelRuntimeContext, ChannelServiceEnvWarningFn,
    ChannelsJsonRoot, ControlAction, ControlPanel, ControlPanelButton, ControlPanelRow,
    ControlReply, ControlSelectOption, ControlToast, ControlToastLevel, InboundAttachment,
    InboundEnvelope, InboundKind, InboxAdmitError, InboxReceipt, InboxSink, LiveProgressTarget,
    OutboundActionButton, OutboundAttachment, OutboundAttachmentKind, OutboundButtonStyle,
    OutboundDelivery, OutboundLevel, OutboundReceipt, PreparedChannelAdapter, ReplyPolicy,
    RunProgressStage, RunProgressView, ThreadContextMessage, ThreadKey,
};
