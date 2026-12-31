//! Host-side Stable C-ABI v1 adapters translating `PluginVTableV1` back into native
//! `Plugin`, `Tool`, `Command`, `ProviderPlugin`, `Provider`, and `ChannelPlugin` trait objects.

use std::collections::BTreeMap;
use std::ffi::c_void;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures::Stream;
#[cfg(feature = "channel-abi")]
use pi_channel_sdk::{
    ChannelCapabilities, ChannelDeliveryError, ChannelPlugin, ChannelRuntimeContext,
    LiveProgressTarget, OutboundDelivery, OutboundReceipt, RunProgressView, ThreadContextMessage,
    ThreadKey,
};
use pi_core::{
    AbortHandle, AbortSignal, AnyModelSpec, ModelSpec, PluginId, ProviderId, StreamEvent,
    ToolCallId, ToolReplay, ToolResult, ToolSpec,
};
use pi_plugin::prelude::async_trait;
use pi_plugin::{
    AgentBeforeSettleEvent, AgentEndEvent, AgentHookInterests, AgentPluginContext,
    AgentSettledEvent, AgentStartEvent, BeforeAgentStartEvent, BeforeAgentStartPatch,
    BoundaryResult, Command, CommandContext, CommandError, CommandOutcome, CommandSpec,
    ContextEvent, ContextPatch, InputContext, InputEvent, InputPatch, MessageEndEvent,
    MessageEndPatch, MessageStartEvent, ModelSelectEvent, Plugin, PluginContextError,
    PluginContextHandle, PluginError, PrepareContext, RegisterContext, SessionBeforeForkEvent,
    SessionBeforeForkResult, SessionBeforeSwitchEvent, SessionBeforeSwitchResult, SessionHook,
    SessionHookInterests, SessionInfoChangedEvent, SessionPluginContext, SessionShutdownEvent,
    SessionStartEvent, ThinkingLevelSelectEvent, Tool, ToolCallBlock, ToolCallEvent, ToolCallPatch,
    ToolContext, ToolError, ToolExecutionEndEvent, ToolExecutionStartEvent,
    ToolExecutionUpdateEvent, ToolResultEvent, ToolResultPatch, ToolSecurityProfile, ToolUpdate,
    ToolUpdateSink, TurnEndEvent, TurnStartEvent, UserBashEvent, UserBashOverride, UserBashResult,
};
use pi_plugin_abi::{
    C_RESULT_ABORTED, C_RESULT_INVALID_OPTIONS, C_RESULT_NONE, C_RESULT_OK, C_RESULT_PANIC,
    CAbortSignal, CResult, CSlice, CStreamSink, FfiFuture, HostVTableV1, PI_C_ABI_VERSION_V1,
    PluginVTableV1,
};
use pi_provider_core::{
    AfterProviderResponseEvent, BeforeProviderHeadersEvent, BeforeProviderRequestEvent, Provider,
    ProviderAvailability, ProviderCallContext, ProviderError, ProviderPlugin,
    ProviderPluginContext, ProviderRegisterContext, ProviderRequest, ProviderStream,
};
use serde::Serialize;
use serde_json::value::RawValue;
use tokio::sync::mpsc;

use super::{NativePluginError, PinnedLibrary};
use crate::native::wire::{
    BeforeAgentStartPatchWire, CommandDescriptorWire, CommandOutcomeWire, ContextPatchWire,
    HostCallAsyncOp, HostCallSyncOp, HostContextErrorWire, InputPatchWire, MessageEndPatchWire,
    PluginDescribeWire, PluginInvokeOp, PrepareEnvelope, ProviderDescribeWire,
    ProviderDescriptorWire, ProviderErrorWire, ProviderInvokeOp, ProviderRequestWire,
    ProviderStreamChunkWire, SessionBeforeForkResultWire, SessionBeforeSwitchResultWire,
    SessionIdentityWire, ToolCallPatchWire, ToolDescriptorWire, ToolResultPatchWire,
    ToolResultWire, env_to_map, json_value_to_raw,
};
#[cfg(feature = "channel-abi")]
use crate::native::wire::{ChannelDescribeWire, ChannelInvokeOp, InboxAdmitErrorWire};

// ---- Shared owned C-ABI instance with deterministic destroy on Drop ----

pub(super) struct CAbiInstance {
    _library: Option<Arc<PinnedLibrary>>,
    vtable: PluginVTableV1,
    raw: *mut c_void,
    plugin_id: PluginId,
}

// SAFETY: Guest plugin trait objects (`Plugin`, `ProviderPlugin`, `ChannelPlugin`) are
// `Send + Sync`, and `PluginVTableV1` lives in pinned static storage.
unsafe impl Send for CAbiInstance {}
// SAFETY: See `Send` above.
unsafe impl Sync for CAbiInstance {}

impl Drop for CAbiInstance {
    fn drop(&mut self) {
        if !self.raw.is_null() {
            let raw = self.raw;
            self.raw = std::ptr::null_mut();
            // SAFETY: `raw` was produced by `(self.vtable.create)` and `_library` stays pinned.
            unsafe { (self.vtable.destroy)(raw) };
        }
    }
}

impl CAbiInstance {
    pub(super) fn create(
        library: Arc<PinnedLibrary>,
        vtable: PluginVTableV1,
        plugin_id: &str,
        context: &PrepareContext,
        options: &serde_json::Value,
    ) -> Result<Option<Arc<Self>>, NativePluginError> {
        Self::create_inner(Some(library), vtable, plugin_id, context, options)
    }

    fn create_inner(
        library: Option<Arc<PinnedLibrary>>,
        vtable: PluginVTableV1,
        plugin_id: &str,
        context: &PrepareContext,
        options: &serde_json::Value,
    ) -> Result<Option<Arc<Self>>, NativePluginError> {
        let prepare_json = serde_json::to_vec(&PrepareEnvelope {
            env: env_to_map(context.env()),
        })
        .map_err(|err| NativePluginError::Initialization {
            id: plugin_id.to_string(),
            message: format!("failed to serialize prepare context: {err}"),
        })?;
        let options_json =
            serde_json::to_vec(options).map_err(|err| NativePluginError::Initialization {
                id: plugin_id.to_string(),
                message: format!("failed to serialize plugin options: {err}"),
            })?;
        let host_box = HostVTableBox::empty();
        let mut raw: *mut c_void = std::ptr::null_mut();
        // SAFETY: `vtable` passed `struct_size` + `abi_version` validation during library load.
        let res = unsafe {
            (vtable.create)(
                CSlice::from_slice(&prepare_json),
                CSlice::from_slice(&options_json),
                host_box.as_ptr(),
                &mut raw,
            )
        };
        match res.status {
            C_RESULT_OK => {
                if raw.is_null() {
                    return Err(NativePluginError::Initialization {
                        id: plugin_id.to_string(),
                        message: "plugin create returned OK with null instance".to_string(),
                    });
                }
                Ok(Some(Arc::new(Self {
                    _library: library,
                    vtable,
                    raw,
                    plugin_id: PluginId::new(plugin_id),
                })))
            }
            C_RESULT_NONE => Ok(None),
            C_RESULT_PANIC => Err(NativePluginError::Initialization {
                id: plugin_id.to_string(),
                message: format!(
                    "plugin constructor panicked: {}",
                    res.payload_str().unwrap_or("unknown panic")
                ),
            }),
            C_RESULT_INVALID_OPTIONS => Err(NativePluginError::Initialization {
                id: plugin_id.to_string(),
                message: format!(
                    "invalid plugin options: {}",
                    res.payload_str().unwrap_or("invalid options")
                ),
            }),
            _ => Err(NativePluginError::Initialization {
                id: plugin_id.to_string(),
                message: res
                    .payload_str()
                    .unwrap_or("plugin initialization failed")
                    .to_string(),
            }),
        }
    }

    pub(super) fn describe<T: serde::de::DeserializeOwned>(&self) -> Result<T, NativePluginError> {
        // SAFETY: `self.raw` is live while `self` exists.
        let res = unsafe { (self.vtable.describe)(self.raw) };
        if res.status != C_RESULT_OK {
            return Err(NativePluginError::Initialization {
                id: self.plugin_id.to_string(),
                message: res
                    .payload_str()
                    .unwrap_or("plugin describe failed")
                    .to_string(),
            });
        }
        let text = res
            .payload_str()
            .map_err(|err| NativePluginError::Initialization {
                id: self.plugin_id.to_string(),
                message: format!("plugin describe returned invalid UTF-8: {err}"),
            })?;
        serde_json::from_str(text).map_err(|err| NativePluginError::Initialization {
            id: self.plugin_id.to_string(),
            message: format!("plugin describe returned invalid JSON: {err}"),
        })
    }

    fn invoke_sync<Op: Serialize>(&self, op: &Op) -> Option<CResult> {
        let invoke_sync = self.vtable.invoke_sync?;
        let Ok(op_bytes) = serde_json::to_vec(op) else {
            return Some(CResult::error("failed to serialize invoke_sync operation"));
        };
        // SAFETY: `self.raw` is live while `self` exists and `invoke_sync` is a valid C-ABI fn.
        Some(unsafe { invoke_sync(self.raw, CSlice::from_slice(&op_bytes)) })
    }

    async fn invoke_async<Op: Serialize>(
        &self,
        op: &Op,
        host: HostVTableBox,
        signal: &AbortSignal,
        stream: CStreamSink,
    ) -> CResult {
        let Ok(op_bytes) = serde_json::to_vec(op) else {
            return CResult::error("failed to serialize invoke_async operation");
        };
        let abort_box = Box::new(signal.clone());
        let abort_ptr = (&*abort_box as *const AbortSignal) as *const c_void;
        let c_abort = CAbortSignal {
            user_data: abort_ptr,
            is_aborted: Some(host_abort_is_aborted),
        };
        // SAFETY: `host` and `abort_box` stay pinned in this async frame until `fut` finishes
        // or is dropped (and `GuestFfiTask::drop` clears any borrowed slots synchronously).
        let fut = unsafe {
            (self.vtable.invoke_async)(
                self.raw,
                CSlice::from_slice(&op_bytes),
                host.as_ptr(),
                c_abort,
                stream,
            )
        };
        let res = fut.await;
        drop(abort_box);
        drop(host);
        res
    }
}

unsafe extern "C" fn host_abort_is_aborted(user_data: *const c_void) -> bool {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if user_data.is_null() {
            return false;
        }
        // SAFETY: `user_data` points to a live `AbortSignal` owned by `invoke_async`.
        let signal = unsafe { &*(user_data as *const AbortSignal) };
        signal.is_aborted()
    }))
    .unwrap_or(true)
}

// ---- HostVTableV1 backing state ----

enum HostBackend {
    Empty,
    PluginContext(PluginContextHandle),
    #[cfg(feature = "channel-abi")]
    Channel(ChannelRuntimeContext),
}

struct HostVTableBox {
    _backend: Box<HostBackend>,
    vtable: Box<HostVTableV1>,
}

impl HostVTableBox {
    fn from_backend(backend: HostBackend) -> Self {
        let mut boxed_backend = Box::new(backend);
        let user_data = (&mut *boxed_backend as *mut HostBackend) as *mut c_void;
        let vtable = Box::new(HostVTableV1 {
            struct_size: std::mem::size_of::<HostVTableV1>(),
            abi_version: PI_C_ABI_VERSION_V1,
            user_data,
            call_host: host_call_async_ffi,
            call_host_sync: host_call_sync_ffi,
        });
        Self {
            _backend: boxed_backend,
            vtable,
        }
    }

    fn empty() -> Self {
        Self::from_backend(HostBackend::Empty)
    }

    fn plugin_context(handle: PluginContextHandle) -> Self {
        Self::from_backend(HostBackend::PluginContext(handle))
    }

    #[cfg(feature = "channel-abi")]
    fn channel(runtime: ChannelRuntimeContext) -> Self {
        Self::from_backend(HostBackend::Channel(runtime))
    }

    fn as_ptr(&self) -> *const HostVTableV1 {
        &*self.vtable
    }
}

fn context_err_cresult(err: &PluginContextError) -> CResult {
    let json =
        serde_json::to_string(&HostContextErrorWire::from(err)).unwrap_or_else(|_| err.to_string());
    CResult::error(json)
}

fn ok_cresult<T: Serialize>(value: &T) -> CResult {
    match serde_json::to_string(value) {
        Ok(json) => CResult::ok_json(json),
        Err(err) => CResult::error(err.to_string()),
    }
}

unsafe extern "C" fn host_call_sync_ffi(user_data: *mut c_void, op_json: CSlice) -> CResult {
    if user_data.is_null() {
        return context_err_cresult(&PluginContextError::Unbound);
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: `user_data` points to `HostBackend` alive for the invocation.
        let backend = unsafe { &*(user_data as *const HostBackend) };
        let bytes = unsafe { op_json.as_slice() };
        let op: HostCallSyncOp = match serde_json::from_slice(bytes) {
            Ok(op) => op,
            Err(err) => return CResult::error(format!("invalid host sync op: {err}")),
        };
        match (backend, op) {
            (HostBackend::PluginContext(handle), op) => {
                let access = match handle.access_for_adapter() {
                    Ok(a) => a,
                    Err(err) => return context_err_cresult(&err),
                };
                match op {
                    HostCallSyncOp::UiMode => match access.mode() {
                        Ok(mode) => ok_cresult(&mode),
                        Err(err) => context_err_cresult(&err),
                    },
                    HostCallSyncOp::UiHasUi => match access.has_ui() {
                        Ok(v) => ok_cresult(&v),
                        Err(err) => context_err_cresult(&err),
                    },
                    HostCallSyncOp::UiHasConfirm => match access.has_confirm() {
                        Ok(v) => ok_cresult(&v),
                        Err(err) => context_err_cresult(&err),
                    },
                    HostCallSyncOp::UiNotify { level, message } => {
                        match access.ui_notify(level, message) {
                            Ok(()) => CResult::ok_json("{}"),
                            Err(err) => context_err_cresult(&err),
                        }
                    }
                    HostCallSyncOp::UiNotification { notification } => {
                        match access.ui_notification(notification) {
                            Ok(()) => CResult::ok_json("{}"),
                            Err(err) => context_err_cresult(&err),
                        }
                    }
                    HostCallSyncOp::UiSurfaceSnapshot => match access.ui_surface_snapshot() {
                        Ok(snap) => ok_cresult(&snap),
                        Err(err) => context_err_cresult(&err),
                    },
                    HostCallSyncOp::UiCommand { owner, command } => {
                        match access.ui_command(owner, command) {
                            Ok(()) => CResult::ok_json("{}"),
                            Err(err) => context_err_cresult(&err),
                        }
                    }
                    #[cfg(feature = "channel-abi")]
                    HostCallSyncOp::ChannelLog { .. } => {
                        context_err_cresult(&PluginContextError::Unbound)
                    }
                }
            }
            #[cfg(feature = "channel-abi")]
            (
                HostBackend::Channel(runtime),
                HostCallSyncOp::ChannelLog {
                    level,
                    component,
                    message,
                },
            ) => {
                runtime.log(level, &component, &message);
                CResult::ok_json("{}")
            }
            _ => context_err_cresult(&PluginContextError::Unbound),
        }
    }));
    match result {
        Ok(res) => res,
        Err(payload) => CResult::panic(pi_plugin_abi::panic_payload_message(payload)),
    }
}

unsafe extern "C" fn host_call_async_ffi(
    user_data: *mut c_void,
    op_json: CSlice,
) -> FfiFuture<CResult> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if user_data.is_null() {
            return FfiFuture::ready(context_err_cresult(&PluginContextError::Unbound));
        }
        let bytes = unsafe { op_json.as_slice() }.to_vec();
        // SAFETY: `user_data` points to `HostBackend` alive for the call; clone owned handles
        // immediately so the returned `FfiFuture` has `'static` ownership!
        let backend = unsafe { &*(user_data as *const HostBackend) };
        let owned_handle = match backend {
            HostBackend::PluginContext(h) => Some(h.clone()),
            _ => None,
        };
        #[cfg(feature = "channel-abi")]
        let owned_channel = match backend {
            HostBackend::Channel(r) => Some(r.clone()),
            _ => None,
        };

        FfiFuture::new_catching_panic(async move {
            let op: HostCallAsyncOp = match serde_json::from_slice(&bytes) {
                Ok(op) => op,
                Err(err) => return CResult::error(format!("invalid host async op: {err}")),
            };
            match op {
                HostCallAsyncOp::UiSurfaceExchange { frame } => {
                    let Some(handle) = owned_handle else {
                        return context_err_cresult(&PluginContextError::Unbound);
                    };
                    let access = match handle.access_for_adapter() {
                        Ok(a) => a,
                        Err(err) => return context_err_cresult(&err),
                    };
                    match access.ui_surface_exchange(frame).await {
                        Ok(ev) => ok_cresult(&ev),
                        Err(err) => context_err_cresult(&err),
                    }
                }
                HostCallAsyncOp::UiDialog {
                    request,
                    timeout_ms,
                } => {
                    let Some(handle) = owned_handle else {
                        return context_err_cresult(&PluginContextError::Unbound);
                    };
                    let access = match handle.access_for_adapter() {
                        Ok(a) => a,
                        Err(err) => return context_err_cresult(&err),
                    };
                    match access.ui_dialog(request, timeout_ms).await {
                        Ok(resp) => ok_cresult(&resp),
                        Err(err) => context_err_cresult(&err),
                    }
                }
                HostCallAsyncOp::UiConfirm { title, message } => {
                    let Some(handle) = owned_handle else {
                        return context_err_cresult(&PluginContextError::Unbound);
                    };
                    let access = match handle.access_for_adapter() {
                        Ok(a) => a,
                        Err(err) => return context_err_cresult(&err),
                    };
                    match access.ui_confirm(title, message).await {
                        Ok(ans) => ok_cresult(&ans),
                        Err(err) => context_err_cresult(&err),
                    }
                }
                #[cfg(feature = "channel-abi")]
                HostCallAsyncOp::ChannelAdmit { envelope } => {
                    let Some(runtime) = owned_channel else {
                        return context_err_cresult(&PluginContextError::Unbound);
                    };
                    match runtime.admit(*envelope).await {
                        Ok(receipt) => ok_cresult(&receipt),
                        Err(err) => {
                            let json = serde_json::to_string(&InboxAdmitErrorWire::from(&err))
                                .unwrap_or_else(|_| err.to_string());
                            CResult::error(json)
                        }
                    }
                }
            }
        })
    })) {
        Ok(fut) => fut,
        Err(payload) => FfiFuture::ready(CResult::panic(pi_plugin_abi::panic_payload_message(
            payload,
        ))),
    }
}

// ---- Stream sink helpers ----

fn make_tool_update_sink(updates: ToolUpdateSink) -> CStreamSink {
    unsafe extern "C" fn emit_fn(user_data: *mut c_void, data: CSlice) -> bool {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if user_data.is_null() {
                return false;
            }
            let sink = unsafe { &*(user_data as *const ToolUpdateSink) };
            let bytes = unsafe { data.as_slice() };
            if let Ok(update) = serde_json::from_slice::<ToolUpdate>(bytes) {
                sink.send(update).is_ok()
            } else {
                true
            }
        }))
        .unwrap_or(false)
    }
    unsafe extern "C" fn drop_fn(user_data: *mut c_void) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !user_data.is_null() {
                let _ = unsafe { Box::from_raw(user_data as *mut ToolUpdateSink) };
            }
        }));
    }
    CStreamSink {
        user_data: Box::into_raw(Box::new(updates)) as *mut c_void,
        emit: Some(emit_fn),
        drop_fn: Some(drop_fn),
    }
}

fn make_provider_stream_sink(
    tx: mpsc::UnboundedSender<Result<StreamEvent, ProviderError>>,
) -> CStreamSink {
    unsafe extern "C" fn emit_fn(user_data: *mut c_void, data: CSlice) -> bool {
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if user_data.is_null() {
                return false;
            }
            let tx = unsafe {
                &*(user_data as *const mpsc::UnboundedSender<Result<StreamEvent, ProviderError>>)
            };
            let bytes = unsafe { data.as_slice() };
            match serde_json::from_slice::<ProviderStreamChunkWire>(bytes) {
                Ok(ProviderStreamChunkWire::Event { event }) => tx.send(Ok(event)).is_ok(),
                Ok(ProviderStreamChunkWire::Error { error }) => tx.send(Err(error.into())).is_ok(),
                Err(err) => tx
                    .send(Err(ProviderError::Protocol(format!(
                        "invalid provider stream chunk JSON: {err}"
                    ))))
                    .is_ok(),
            }
        }))
        .unwrap_or(false)
    }
    unsafe extern "C" fn drop_fn(user_data: *mut c_void) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !user_data.is_null() {
                let _ = unsafe {
                    Box::from_raw(
                        user_data as *mut mpsc::UnboundedSender<Result<StreamEvent, ProviderError>>,
                    )
                };
            }
        }));
    }
    CStreamSink {
        user_data: Box::into_raw(Box::new(tx)) as *mut c_void,
        emit: Some(emit_fn),
        drop_fn: Some(drop_fn),
    }
}

// ---- Result decoding helpers ----

fn plugin_error_from_cresult(plugin_id: &PluginId, res: &CResult) -> PluginError {
    let msg = res
        .payload_str()
        .unwrap_or("plugin call failed")
        .to_string();
    if res.status == C_RESULT_PANIC {
        PluginError::Faulted {
            plugin_id: plugin_id.clone(),
            message: msg,
        }
    } else {
        PluginError::Failure(msg)
    }
}

fn decode_plugin_ok<T: serde::de::DeserializeOwned>(
    plugin_id: &PluginId,
    res: CResult,
) -> Result<T, PluginError> {
    if res.status != C_RESULT_OK {
        return Err(plugin_error_from_cresult(plugin_id, &res));
    }
    let text = res
        .payload_str()
        .map_err(|e| PluginError::Failure(format!("invalid UTF-8 from plugin: {e}")))?;
    serde_json::from_str(text)
        .map_err(|e| PluginError::Failure(format!("invalid JSON from plugin: {e}")))
}

fn raw_to_json_value(raw: &RawValue) -> serde_json::Value {
    serde_json::from_str(raw.get()).unwrap_or_else(|_| serde_json::json!({}))
}

// ---- CAbiPluginAdapter + Tool + Command ----

pub(super) struct CAbiPluginAdapter {
    instance: Arc<CAbiInstance>,
    describe: PluginDescribeWire,
}

impl CAbiPluginAdapter {
    pub(super) fn new(instance: Arc<CAbiInstance>, describe: PluginDescribeWire) -> Self {
        Self { instance, describe }
    }
}

#[async_trait]
impl Plugin for CAbiPluginAdapter {
    type Options = ();

    fn id(&self) -> PluginId {
        PluginId::new(&self.describe.id)
    }

    fn hook_interests(&self) -> AgentHookInterests {
        AgentHookInterests::from_bits(self.describe.agent_hook_bits)
    }

    fn session_hook_interests(&self) -> SessionHookInterests {
        const SUPPORTED_CABI_SESSION_HOOKS: SessionHookInterests =
            SessionHookInterests::from_hooks(&[
                SessionHook::Start,
                SessionHook::InfoChanged,
                SessionHook::ModelSelect,
                SessionHook::ThinkingLevelSelect,
                SessionHook::UserBash,
                SessionHook::BeforeSwitch,
                SessionHook::BeforeFork,
                SessionHook::Shutdown,
            ]);
        SessionHookInterests::from_bits(
            self.describe.session_hook_bits & SUPPORTED_CABI_SESSION_HOOKS.bits(),
        )
    }

    fn register(&self, context: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
        for tool in &self.describe.tools {
            let discovery = tool.discovery.clone().into_discovery();
            context.register_tool_with_discovery(
                Arc::new(CAbiToolAdapter {
                    instance: Arc::clone(&self.instance),
                    spec: tool.spec.clone().into_tool_spec(),
                    replay: tool.replay,
                    model_only: tool.model_only,
                    reaches_tools: tool.reaches_tools,
                }),
                discovery,
            )?;
        }
        for cmd in &self.describe.commands {
            let adapter = Arc::new(CAbiCommandAdapter {
                instance: Arc::clone(&self.instance),
                spec: cmd.spec.clone().into(),
            });
            if cmd.completions.is_empty() {
                context.register_command(adapter)?;
            } else {
                context.register_command_with_completions(adapter, cmd.completions.clone())?;
            }
        }
        Ok(())
    }

    async fn input(
        &self,
        context: InputContext,
        event: InputEvent,
    ) -> Result<InputPatch, PluginError> {
        let op = PluginInvokeOp::HookInput {
            env: env_to_map(context.env()),
            text: event.text,
            images: event.images,
            source: event.source,
            streaming_behavior: event.streaming_behavior,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        let wire: InputPatchWire = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(match wire {
            InputPatchWire::Continue => InputPatch::Continue,
            InputPatchWire::Transform { text, images } => InputPatch::Transform { text, images },
            InputPatchWire::Handled => InputPatch::Handled,
        })
    }

    async fn before_agent_start(
        &self,
        context: AgentPluginContext,
        event: BeforeAgentStartEvent,
    ) -> Result<BeforeAgentStartPatch, PluginError> {
        let op = PluginInvokeOp::HookBeforeAgentStart {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            system_prompt: event.system_prompt,
            input_messages: event.input_messages,
            active_tools: event.active_tools,
            provider_id: event.provider_id.to_string(),
            model_id: event.model_id.to_string(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        let wire: BeforeAgentStartPatchWire = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(BeforeAgentStartPatch {
            prompt_contributions: wire
                .prompt_contributions
                .into_iter()
                .map(Into::into)
                .collect(),
            system_prompt: wire.system_prompt,
            prompt_state: None,
            messages: wire.messages,
        })
    }

    async fn agent_start(
        &self,
        context: AgentPluginContext,
        _event: AgentStartEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookAgentStart {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn agent_end(
        &self,
        context: AgentPluginContext,
        event: AgentEndEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookAgentEnd {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            messages: event.messages,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn agent_settled(
        &self,
        context: AgentPluginContext,
        event: AgentSettledEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookAgentSettled {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            aborted: event.aborted,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn turn_start(
        &self,
        context: AgentPluginContext,
        event: TurnStartEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookTurnStart {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            turn_index: event.turn_index,
            timestamp_ms: event.timestamp_ms,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn turn_end(
        &self,
        context: AgentPluginContext,
        event: TurnEndEvent,
    ) -> Result<BoundaryResult, PluginError> {
        let op = PluginInvokeOp::HookTurnEnd {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            boundary: event.boundary,
            message_entry_id: event.message_entry_id,
            tool_result_entry_ids: event.tool_result_entry_ids,
            turn_index: event.turn_index,
            message: Box::new((*event.message).clone()),
            tool_results: event.tool_results,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        decode_plugin_ok(&self.instance.plugin_id, res)
    }

    async fn agent_before_settle(
        &self,
        context: AgentPluginContext,
        event: AgentBeforeSettleEvent,
    ) -> Result<BoundaryResult, PluginError> {
        let op = PluginInvokeOp::HookAgentBeforeSettle {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            boundary: Box::new(event.boundary),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        decode_plugin_ok(&self.instance.plugin_id, res)
    }

    async fn message_start(
        &self,
        context: AgentPluginContext,
        event: MessageStartEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookMessageStart {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            message: Box::new(event.message),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn message_end(
        &self,
        context: AgentPluginContext,
        event: MessageEndEvent,
    ) -> Result<MessageEndPatch, PluginError> {
        let op = PluginInvokeOp::HookMessageEnd {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            message: Box::new(event.message),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        let wire: MessageEndPatchWire = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(MessageEndPatch {
            message: wire.message,
        })
    }

    async fn tool_execution_start(
        &self,
        context: AgentPluginContext,
        event: ToolExecutionStartEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookToolExecutionStart {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            tool_call_id: event.tool_call_id,
            tool_name: event.tool_name,
            args: raw_to_json_value(&event.args),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn tool_execution_update(
        &self,
        context: AgentPluginContext,
        event: ToolExecutionUpdateEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookToolExecutionUpdate {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            tool_call_id: event.tool_call_id,
            tool_name: event.tool_name,
            args: raw_to_json_value(&event.args),
            partial_result: ToolResultWire::from(event.partial_result.as_ref()),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn tool_execution_end(
        &self,
        context: AgentPluginContext,
        event: ToolExecutionEndEvent,
    ) -> Result<(), PluginError> {
        let op = PluginInvokeOp::HookToolExecutionEnd {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            duration_ms: event.duration_ms,
            tool_call_id: event.tool_call_id,
            tool_name: event.tool_name,
            result: ToolResultWire::from(event.result.as_ref()),
            is_error: event.is_error,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn context(
        &self,
        context: AgentPluginContext,
        event: ContextEvent,
    ) -> Result<ContextPatch, PluginError> {
        let op = PluginInvokeOp::HookContext {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            messages: (*event.messages).clone(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        let wire: ContextPatchWire = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(ContextPatch {
            messages: wire.messages,
        })
    }

    async fn tool_call(
        &self,
        context: AgentPluginContext,
        event: ToolCallEvent,
    ) -> Result<ToolCallPatch, PluginError> {
        let op = PluginInvokeOp::HookToolCall {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            assistant_message: Box::new((*event.assistant_message).clone()),
            tool_call: event.tool_call,
            validated_args: raw_to_json_value(&event.validated_args),
            parent_tool_call_id: event.parent_tool_call_id,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        let wire: ToolCallPatchWire = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(ToolCallPatch {
            arguments: wire.arguments.as_ref().map(json_value_to_raw),
            block: wire.block.map(|b| ToolCallBlock {
                reason: b.reason,
                terminate: b.terminate,
            }),
            suspend: None,
        })
    }

    async fn tool_result(
        &self,
        context: AgentPluginContext,
        event: ToolResultEvent,
    ) -> Result<ToolResultPatch, PluginError> {
        let op = PluginInvokeOp::HookToolResult {
            run_id: context.run_id().to_string(),
            env: env_to_map(context.env()),
            assistant_message: Box::new((*event.assistant_message).clone()),
            tool_call: event.tool_call,
            validated_args: raw_to_json_value(&event.validated_args),
            result: Box::new(ToolResultWire::from(event.result.as_ref())),
            interrupted: event.interrupted,
            parent_tool_call_id: event.parent_tool_call_id,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        let wire: ToolResultPatchWire = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(ToolResultPatch {
            content: wire.content,
            structured_content: wire.structured_content.as_ref().map(json_value_to_raw),
            details: wire.details.as_ref().map(json_value_to_raw),
            usage: wire.usage,
            added_tool_names: wire.added_tool_names,
            is_error: wire.is_error,
            terminate: wire.terminate,
        })
    }

    async fn session_start(
        &self,
        context: &SessionPluginContext,
        event: &SessionStartEvent,
    ) -> Result<(), PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookSessionStart {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            reason: event.reason.into(),
            previous_session_file: event.previous_session_file.clone(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn session_info_changed(
        &self,
        context: &SessionPluginContext,
        event: &SessionInfoChangedEvent,
    ) -> Result<(), PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookSessionInfoChanged {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            name: event.name.clone(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn model_select(
        &self,
        context: &SessionPluginContext,
        event: &ModelSelectEvent,
    ) -> Result<(), PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookModelSelect {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            model: Box::new(event.model.clone()),
            previous_model: event.previous_model.clone().map(Box::new),
            source: event.source,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn thinking_level_select(
        &self,
        context: &SessionPluginContext,
        event: &ThinkingLevelSelectEvent,
    ) -> Result<(), PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookThinkingLevelSelect {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            level: event.level,
            previous_level: event.previous_level,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn user_bash(
        &self,
        context: &SessionPluginContext,
        event: &UserBashEvent,
    ) -> Result<Option<UserBashOverride>, PluginError> {
        let op = PluginInvokeOp::HookUserBash {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            command: event.command.clone(),
            exclude_from_context: event.exclude_from_context,
            cwd: event.cwd.clone(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &event.signal, CStreamSink::noop())
            .await;
        let result: Option<UserBashResult> = decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(result.map(UserBashOverride::Result))
    }

    async fn session_before_switch(
        &self,
        context: &SessionPluginContext,
        event: &SessionBeforeSwitchEvent,
    ) -> Result<Option<SessionBeforeSwitchResult>, PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookSessionBeforeSwitch {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            reason: event.reason.into(),
            target_session_file: event.target_session_file.clone(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        let wire: Option<SessionBeforeSwitchResultWire> =
            decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(wire.map(|w| SessionBeforeSwitchResult { cancel: w.cancel }))
    }

    async fn session_before_fork(
        &self,
        context: &SessionPluginContext,
        event: &SessionBeforeForkEvent,
    ) -> Result<Option<SessionBeforeForkResult>, PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookSessionBeforeFork {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            entry_id: event.entry_id.clone(),
            position: event.position,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        let wire: Option<SessionBeforeForkResultWire> =
            decode_plugin_ok(&self.instance.plugin_id, res)?;
        Ok(wire.map(|w| SessionBeforeForkResult {
            cancel: w.cancel,
            skip_conversation_restore: w.skip_conversation_restore,
        }))
    }

    async fn session_shutdown(
        &self,
        context: &SessionPluginContext,
        event: &SessionShutdownEvent,
    ) -> Result<(), PluginError> {
        let (_abort, signal) = AbortHandle::new();
        let op = PluginInvokeOp::HookSessionShutdown {
            generation: context.generation(),
            identity: SessionIdentityWire::from(context.identity()),
            env: env_to_map(context.env()),
            reason: event.reason.into(),
            target_session_file: event.target_session_file.clone(),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, &signal, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }
}

struct CAbiToolAdapter {
    instance: Arc<CAbiInstance>,
    spec: ToolSpec,
    replay: ToolReplay,
    model_only: bool,
    reaches_tools: bool,
}

#[async_trait]
impl Tool for CAbiToolAdapter {
    fn spec(&self) -> ToolSpec {
        self.spec.clone()
    }

    fn model_only(&self) -> bool {
        self.model_only
    }

    fn reaches_tools(&self) -> bool {
        self.reaches_tools
    }

    fn replay_policy(&self) -> ToolReplay {
        self.replay
    }

    fn validate_arguments(&self, input: &Arc<RawValue>) -> Result<(), ToolError> {
        let op = PluginInvokeOp::ToolValidateArguments {
            tool_name: self.spec.name.clone(),
            args: raw_to_json_value(input),
        };
        let Some(res) = self.instance.invoke_sync(&op) else {
            return if input.get().starts_with('{') {
                Ok(())
            } else {
                Err(ToolError::InvalidArguments(
                    "arguments must be a JSON object".to_string(),
                ))
            };
        };
        match res.status {
            C_RESULT_OK => Ok(()),
            C_RESULT_INVALID_OPTIONS => Err(ToolError::InvalidArguments(
                res.payload_str().unwrap_or("invalid arguments").to_string(),
            )),
            _ => Err(ToolError::Execution(
                res.payload_str()
                    .unwrap_or("validate_arguments failed")
                    .to_string(),
            )),
        }
    }

    fn security_profile(&self, args: &RawValue) -> ToolSecurityProfile {
        let op = PluginInvokeOp::ToolSecurityProfile {
            tool_name: self.spec.name.clone(),
            args: raw_to_json_value(args),
        };
        let Some(res) = self.instance.invoke_sync(&op) else {
            return ToolSecurityProfile::default();
        };
        if res.status != C_RESULT_OK {
            return ToolSecurityProfile::default();
        }
        res.payload_str()
            .ok()
            .and_then(|text| serde_json::from_str::<ToolSecurityProfile>(text).ok())
            .unwrap_or_default()
    }

    fn permission_profile(&self, args: &RawValue) -> pi_plugin::ToolPermissionProfile {
        let op = PluginInvokeOp::ToolPermissionProfile {
            tool_name: self.spec.name.clone(),
            args: raw_to_json_value(args),
        };
        if let Some(res) = self.instance.invoke_sync(&op)
            && res.status == C_RESULT_OK
            && let Ok(text) = res.payload_str()
            && let Ok(profile) = serde_json::from_str::<pi_plugin::ToolPermissionProfile>(text)
        {
            return profile;
        }
        pi_plugin::ToolPermissionProfile::from_security_profile(&self.security_profile(args))
            .unwrap_or_else(pi_plugin::ToolPermissionProfile::external_side_effect)
    }

    async fn prepare_arguments(
        &self,
        context: &ToolContext,
        input: Arc<RawValue>,
    ) -> Result<Arc<RawValue>, ToolError> {
        let op = PluginInvokeOp::ToolPrepareArguments {
            tool_name: self.spec.name.clone(),
            args: raw_to_json_value(&input),
            env: env_to_map(context.env()),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        match res.status {
            C_RESULT_OK => {
                let text = res
                    .payload_str()
                    .map_err(|e| ToolError::Execution(format!("invalid UTF-8: {e}")))?;
                let raw = pi_core::json::parse_raw_value(text.as_bytes())?;
                Ok(raw)
            }
            C_RESULT_ABORTED => Err(ToolError::Aborted),
            C_RESULT_INVALID_OPTIONS => Err(ToolError::InvalidArguments(
                res.payload_str().unwrap_or("invalid arguments").to_string(),
            )),
            _ => Err(ToolError::Execution(
                res.payload_str()
                    .unwrap_or("prepare_arguments failed")
                    .to_string(),
            )),
        }
    }

    async fn execute(
        &self,
        context: ToolContext,
        tool_call_id: ToolCallId,
        input: Arc<RawValue>,
        updates: ToolUpdateSink,
    ) -> Result<ToolResult, ToolError> {
        let op = PluginInvokeOp::ToolExecute {
            tool_name: self.spec.name.clone(),
            tool_call_id: tool_call_id.to_string(),
            args: raw_to_json_value(&input),
            env: env_to_map(context.env()),
            run_id: context.run_id().map(ToString::to_string),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let stream = make_tool_update_sink(updates);
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), stream)
            .await;
        match res.status {
            C_RESULT_OK => {
                let text = res
                    .payload_str()
                    .map_err(|e| ToolError::Execution(format!("invalid UTF-8: {e}")))?;
                let wire: ToolResultWire = serde_json::from_str(text)
                    .map_err(|e| ToolError::Execution(format!("invalid ToolResult JSON: {e}")))?;
                Ok(wire.into_tool_result())
            }
            C_RESULT_ABORTED => Err(ToolError::Aborted),
            C_RESULT_INVALID_OPTIONS => Err(ToolError::InvalidArguments(
                res.payload_str().unwrap_or("invalid arguments").to_string(),
            )),
            C_RESULT_PANIC => Err(ToolError::Execution(format!(
                "guest plugin {} faulted: {}",
                self.instance.plugin_id,
                res.payload_str().unwrap_or("panic")
            ))),
            _ => Err(ToolError::Execution(
                res.payload_str()
                    .unwrap_or("tool execution failed")
                    .to_string(),
            )),
        }
    }
}

struct CAbiCommandAdapter {
    instance: Arc<CAbiInstance>,
    spec: CommandSpec,
}

#[async_trait]
impl Command for CAbiCommandAdapter {
    fn spec(&self) -> CommandSpec {
        self.spec.clone()
    }

    async fn execute(
        &self,
        context: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        let op = PluginInvokeOp::CommandExecute {
            command_name: self.spec.name.clone(),
            arguments,
            env: env_to_map(context.env()),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        match res.status {
            C_RESULT_OK => {
                let text = res
                    .payload_str()
                    .map_err(|e| CommandError::Execution(format!("invalid UTF-8: {e}")))?;
                let wire: CommandOutcomeWire = serde_json::from_str(text).map_err(|e| {
                    CommandError::Execution(format!("invalid CommandOutcome JSON: {e}"))
                })?;
                Ok(wire.into())
            }
            C_RESULT_ABORTED => Err(CommandError::Aborted),
            C_RESULT_INVALID_OPTIONS => Err(CommandError::InvalidArguments(
                res.payload_str().unwrap_or("invalid arguments").to_string(),
            )),
            C_RESULT_PANIC => Err(CommandError::Execution(format!(
                "guest plugin {} faulted: {}",
                self.instance.plugin_id,
                res.payload_str().unwrap_or("panic")
            ))),
            _ => Err(CommandError::Execution(
                res.payload_str().unwrap_or("command failed").to_string(),
            )),
        }
    }
}

// ---- CAbiProviderPluginAdapter + CAbiProviderAdapter ----

pub(super) struct CAbiProviderPluginAdapter {
    instance: Arc<CAbiInstance>,
    describe: ProviderDescribeWire,
}

impl CAbiProviderPluginAdapter {
    pub(super) fn new(instance: Arc<CAbiInstance>, describe: ProviderDescribeWire) -> Self {
        Self { instance, describe }
    }
}

#[async_trait]
impl ProviderPlugin for CAbiProviderPluginAdapter {
    type Options = ();

    fn id(&self) -> PluginId {
        PluginId::new(&self.describe.id)
    }

    fn register(&self, context: &mut ProviderRegisterContext<'_>) -> pi_plugin::Result<()> {
        for desc in &self.describe.providers {
            context.register_provider(Arc::new(CAbiProviderAdapter {
                instance: Arc::clone(&self.instance),
                desc: desc.clone(),
            }))?;
        }
        for model in &self.describe.models {
            context.register_model(model.clone())?;
        }
        for typed in &self.describe.typed_models {
            match typed {
                AnyModelSpec::Chat(m) => context.register_model(m.clone())?,
                AnyModelSpec::Classifier(m) => context.register_classifier_model(m.clone())?,
                AnyModelSpec::Image(m) => context.register_image_model(m.clone())?,
            }
        }
        Ok(())
    }

    async fn before_provider_request(
        &self,
        context: ProviderPluginContext,
        event: BeforeProviderRequestEvent,
    ) -> Result<Option<Arc<RawValue>>, PluginError> {
        let op = ProviderInvokeOp::BeforeProviderRequest {
            generation: context.generation(),
            provider_id: context.provider_id().to_string(),
            model_id: context.model_id().to_string(),
            env: env_to_map(context.env()),
            payload: raw_to_json_value(&event.payload),
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        match res.status {
            C_RESULT_NONE => Ok(None),
            C_RESULT_OK => {
                let text = res
                    .payload_str()
                    .map_err(|e| PluginError::Failure(format!("invalid UTF-8: {e}")))?;
                Ok(Some(pi_core::json::parse_raw_value(text.as_bytes())?))
            }
            _ => Err(plugin_error_from_cresult(&self.instance.plugin_id, &res)),
        }
    }

    async fn before_provider_headers(
        &self,
        context: ProviderPluginContext,
        event: BeforeProviderHeadersEvent,
    ) -> Result<Option<BTreeMap<String, Option<String>>>, PluginError> {
        let op = ProviderInvokeOp::BeforeProviderHeaders {
            generation: context.generation(),
            provider_id: context.provider_id().to_string(),
            model_id: context.model_id().to_string(),
            env: env_to_map(context.env()),
            headers: event.headers,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        match res.status {
            C_RESULT_NONE => Ok(None),
            C_RESULT_OK => Ok(Some(decode_plugin_ok(&self.instance.plugin_id, res)?)),
            _ => Err(plugin_error_from_cresult(&self.instance.plugin_id, &res)),
        }
    }

    async fn after_provider_response(
        &self,
        context: ProviderPluginContext,
        event: AfterProviderResponseEvent,
    ) -> Result<(), PluginError> {
        let op = ProviderInvokeOp::AfterProviderResponse {
            generation: context.generation(),
            provider_id: context.provider_id().to_string(),
            model_id: context.model_id().to_string(),
            env: env_to_map(context.env()),
            status: event.status,
            headers: event.headers,
        };
        let host = HostVTableBox::plugin_context(context.plugin_context_handle());
        let res = self
            .instance
            .invoke_async(&op, host, context.signal(), CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }
}

struct CAbiProviderAdapter {
    instance: Arc<CAbiInstance>,
    desc: ProviderDescriptorWire,
}

struct ReceiverProviderStream {
    rx: mpsc::UnboundedReceiver<Result<StreamEvent, ProviderError>>,
    _cancel_on_drop: AbortHandle,
}

impl Drop for ReceiverProviderStream {
    fn drop(&mut self) {
        self._cancel_on_drop.abort();
    }
}

impl Stream for ReceiverProviderStream {
    type Item = Result<StreamEvent, ProviderError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

#[async_trait]
impl Provider for CAbiProviderAdapter {
    fn id(&self) -> ProviderId {
        ProviderId::new(&self.desc.id)
    }

    fn name(&self) -> String {
        self.desc.name.clone()
    }

    fn availability(&self) -> ProviderAvailability {
        if self.desc.available {
            ProviderAvailability::Available
        } else {
            ProviderAvailability::MissingCredentials
        }
    }

    fn supports_deferred(&self) -> bool {
        self.desc.supports_deferred
    }

    async fn stream(
        &self,
        request: ProviderRequest,
        context: ProviderCallContext,
        signal: AbortSignal,
    ) -> Result<ProviderStream, ProviderError> {
        if signal.is_aborted() {
            return Err(ProviderError::Aborted);
        }
        let op = ProviderInvokeOp::ProviderStream {
            provider_id: self.desc.id.clone(),
            request: Box::new(ProviderRequestWire::from(&request)),
            generation: context.generation(),
            env: env_to_map(context.env()),
        };
        let (tx, rx) = mpsc::unbounded_channel();
        let (stream_abort_handle, stream_abort_signal) = AbortHandle::new();
        let instance = Arc::clone(&self.instance);
        let tx_err = tx.clone();

        tokio::spawn(async move {
            let (combined_handle, combined_signal) = AbortHandle::new();
            let outer_sig = signal.clone();
            let inner_sig = stream_abort_signal.clone();
            let cancel_watcher = tokio::spawn(async move {
                tokio::select! {
                    _ = outer_sig.wait() => combined_handle.abort(),
                    _ = inner_sig.wait() => combined_handle.abort(),
                }
            });
            let sink = make_provider_stream_sink(tx);
            let res = instance
                .invoke_async(&op, HostVTableBox::empty(), &combined_signal, sink)
                .await;
            cancel_watcher.abort();
            if res.status != C_RESULT_OK {
                let err = match res.status {
                    C_RESULT_ABORTED => ProviderError::Aborted,
                    C_RESULT_PANIC => ProviderError::Failure(format!(
                        "guest provider {} faulted: {}",
                        instance.plugin_id,
                        res.payload_str().unwrap_or("panic")
                    )),
                    _ => {
                        if let Ok(text) = res.payload_str()
                            && let Ok(wire) = serde_json::from_str::<ProviderErrorWire>(text)
                        {
                            wire.into()
                        } else {
                            ProviderError::Failure(
                                res.payload_str()
                                    .unwrap_or("provider stream failed")
                                    .to_string(),
                            )
                        }
                    }
                };
                let _ = tx_err.send(Err(err));
            }
        });

        Ok(Box::pin(ReceiverProviderStream {
            rx,
            _cancel_on_drop: stream_abort_handle,
        }))
    }
}

// ---- CAbiChannelAdapter ----

#[cfg(feature = "channel-abi")]
pub(super) struct CAbiChannelAdapter {
    instance: Arc<CAbiInstance>,
    describe: ChannelDescribeWire,
}

#[cfg(feature = "channel-abi")]
impl CAbiChannelAdapter {
    pub(super) fn new(instance: Arc<CAbiInstance>, describe: ChannelDescribeWire) -> Self {
        Self { instance, describe }
    }
}

#[cfg(feature = "channel-abi")]
fn channel_delivery_err_from_cresult(plugin_id: &PluginId, res: &CResult) -> ChannelDeliveryError {
    match res.status {
        C_RESULT_ABORTED => ChannelDeliveryError::Aborted,
        C_RESULT_PANIC => ChannelDeliveryError::permanent(format!(
            "guest channel {plugin_id} faulted: {}",
            res.payload_str().unwrap_or("panic")
        )),
        _ => {
            if let Ok(text) = res.payload_str()
                && let Ok(err) = serde_json::from_str::<ChannelDeliveryError>(text)
            {
                err
            } else {
                ChannelDeliveryError::permanent(
                    res.payload_str()
                        .unwrap_or("channel operation failed")
                        .to_string(),
                )
            }
        }
    }
}

#[cfg(feature = "channel-abi")]
#[async_trait]
impl ChannelPlugin for CAbiChannelAdapter {
    type Options = ();

    fn channel_id(&self) -> &str {
        &self.describe.channel_id
    }

    fn id(&self) -> PluginId {
        PluginId::new(&self.describe.id)
    }

    fn capabilities(&self) -> ChannelCapabilities {
        self.describe.capabilities
    }

    fn secret_values_to_redact(&self) -> Vec<String> {
        let Some(res) = self
            .instance
            .invoke_sync(&ChannelInvokeOp::ChannelSecretValuesToRedact)
        else {
            return Vec::new();
        };
        if res.status != C_RESULT_OK {
            return Vec::new();
        }
        res.payload_str()
            .ok()
            .and_then(|text| serde_json::from_str::<Vec<String>>(text).ok())
            .unwrap_or_default()
    }

    fn watch_conversations(&self) -> Vec<String> {
        let Some(res) = self
            .instance
            .invoke_sync(&ChannelInvokeOp::ChannelWatchConversations)
        else {
            return Vec::new();
        };
        if res.status != C_RESULT_OK {
            return Vec::new();
        }
        res.payload_str()
            .ok()
            .and_then(|text| serde_json::from_str::<Vec<String>>(text).ok())
            .unwrap_or_default()
    }

    fn merge_watch_conversations(&mut self, conversations: &[String]) {
        let _ = self
            .instance
            .invoke_sync(&ChannelInvokeOp::ChannelMergeWatchConversations {
                conversations: conversations.to_vec(),
            });
    }

    async fn doctor_probe(
        &self,
        cancel: AbortSignal,
    ) -> Option<pi_channel_sdk::ChannelDoctorProbe> {
        let res = self
            .instance
            .invoke_async(
                &ChannelInvokeOp::ChannelDoctorProbe,
                HostVTableBox::empty(),
                &cancel,
                CStreamSink::noop(),
            )
            .await;
        if res.status != C_RESULT_OK {
            return None;
        }
        res.payload_str()
            .ok()
            .and_then(|text| {
                serde_json::from_str::<Option<pi_channel_sdk::ChannelDoctorProbe>>(text).ok()
            })
            .flatten()
    }

    async fn start(
        &self,
        runtime: ChannelRuntimeContext,
        cancel: AbortSignal,
    ) -> Result<(), PluginError> {
        let op = ChannelInvokeOp::ChannelStart {
            plugin_id: runtime.plugin_id().to_string(),
            channel_id: runtime.channel_id().to_string(),
            generation: runtime.generation(),
            env: env_to_map(runtime.env()),
        };
        let host = HostVTableBox::channel(runtime);
        let res = self
            .instance
            .invoke_async(&op, host, &cancel, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(plugin_error_from_cresult(&self.instance.plugin_id, &res))
        }
    }

    async fn deliver(
        &self,
        item: OutboundDelivery,
        signal: AbortSignal,
    ) -> Result<OutboundReceipt, ChannelDeliveryError> {
        let op = ChannelInvokeOp::ChannelDeliver { item };
        let res = self
            .instance
            .invoke_async(&op, HostVTableBox::empty(), &signal, CStreamSink::noop())
            .await;
        if res.status != C_RESULT_OK {
            return Err(channel_delivery_err_from_cresult(
                &self.instance.plugin_id,
                &res,
            ));
        }
        let text = res
            .payload_str()
            .map_err(|e| ChannelDeliveryError::permanent(format!("invalid UTF-8: {e}")))?;
        serde_json::from_str(text)
            .map_err(|e| ChannelDeliveryError::permanent(format!("invalid receipt JSON: {e}")))
    }

    async fn update_live_progress(
        &self,
        target: &LiveProgressTarget,
        snapshot: &RunProgressView,
        signal: AbortSignal,
    ) -> Result<(), ChannelDeliveryError> {
        let op = ChannelInvokeOp::ChannelUpdateLiveProgress {
            target: target.clone(),
            snapshot: snapshot.clone(),
        };
        let res = self
            .instance
            .invoke_async(&op, HostVTableBox::empty(), &signal, CStreamSink::noop())
            .await;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(channel_delivery_err_from_cresult(
                &self.instance.plugin_id,
                &res,
            ))
        }
    }

    async fn read_thread_context(
        &self,
        thread: &ThreadKey,
        limit: usize,
        signal: AbortSignal,
    ) -> Result<Vec<ThreadContextMessage>, ChannelDeliveryError> {
        let op = ChannelInvokeOp::ChannelReadThreadContext {
            thread: thread.clone(),
            limit,
        };
        let res = self
            .instance
            .invoke_async(&op, HostVTableBox::empty(), &signal, CStreamSink::noop())
            .await;
        if res.status != C_RESULT_OK {
            return Err(channel_delivery_err_from_cresult(
                &self.instance.plugin_id,
                &res,
            ));
        }
        let text = res
            .payload_str()
            .map_err(|e| ChannelDeliveryError::permanent(format!("invalid UTF-8: {e}")))?;
        serde_json::from_str(text).map_err(|e| {
            ChannelDeliveryError::permanent(format!("invalid thread context JSON: {e}"))
        })
    }
}

#[allow(dead_code)]
fn _adapter_guards(
    _: Option<ToolDescriptorWire>,
    _: Option<CommandDescriptorWire>,
    _: Option<ModelSpec>,
) {
}

#[cfg(test)]
mod cabi_forwarding_tests {
    use super::*;
    use pi_core::ToolCallId;
    use pi_plugin::{
        RegisterContext, ToolContext, ToolPermissionEffect, ToolPermissionProfile, ToolResult,
        ToolUpdateSink,
    };

    struct ProfileOnlyTool;
    #[async_trait]
    impl Tool for ProfileOnlyTool {
        fn spec(&self) -> ToolSpec {
            ToolSpec {
                output_schema: None,
                constrained_sampling: None,
                name: "native_profile_tool".into(),
                label: "Native Profile".into(),
                description: "Tests C-ABI permission_profile forwarding".into(),
                parameters: pi_core::json::parse_raw_value(br#"{"type":"object"}"#).unwrap(),
                execution_mode: pi_plugin::ToolExecutionMode::Parallel,
                prompt_snippet: None,
                prompt_guidelines: Vec::new(),
            }
        }

        fn permission_profile(&self, _args: &RawValue) -> ToolPermissionProfile {
            ToolPermissionProfile::read_only()
                .with_target_paths(["docs/guide.md"])
                .with_rule_name("NativeGuide")
                .with_rule_specifier(Some("guide".into()))
        }

        async fn execute(
            &self,
            _ctx: ToolContext,
            _id: ToolCallId,
            _input: Arc<RawValue>,
            _updates: ToolUpdateSink,
        ) -> Result<ToolResult, ToolError> {
            unreachable!()
        }
    }

    struct ProfileGuestPlugin;
    #[pi_plugin::plugin]
    impl Plugin for ProfileGuestPlugin {
        type Options = ();
        fn prepare(_ctx: &PrepareContext, _opts: ()) -> pi_plugin::PrepareResult<Option<Self>> {
            Ok(Some(Self))
        }
        fn id(&self) -> PluginId {
            PluginId::new("profile-guest")
        }
        fn register(&self, ctx: &mut RegisterContext<'_>) -> pi_plugin::Result<()> {
            ctx.register_tool(Arc::new(ProfileOnlyTool))?;
            Ok(())
        }
    }

    #[test]
    fn cabi_tool_adapter_forwards_declarative_permission_profile_across_ffi() {
        let vtable = crate::native::cabi_guest::plugin_vtable::<ProfileGuestPlugin, false>(
            "profile-guest",
            "0.1.0",
            0,
        );
        let prep = PrepareContext::new(pi_core::Environment::default());
        let inst = CAbiInstance::create_inner(
            None,
            vtable,
            "profile-guest",
            &prep,
            &serde_json::Value::Null,
        )
        .unwrap()
        .unwrap();
        let desc: PluginDescribeWire = inst.describe().unwrap();
        let td = &desc.tools[0];
        let adapter = CAbiToolAdapter {
            instance: inst,
            spec: ProfileOnlyTool.spec(),
            replay: td.replay,
            model_only: td.model_only,
            reaches_tools: td.reaches_tools,
        };
        let prof = adapter.permission_profile(pi_core::json::empty_raw_object());
        assert_eq!(prof.effect_kind, ToolPermissionEffect::ReadOnly);
        assert_eq!(prof.plan_readonly, Some(true));
        assert!(prof.owner_preauthorized);
        assert_eq!(prof.target_paths, vec!["docs/guide.md".to_owned()]);
        assert_eq!(prof.rule_name.as_deref(), Some("NativeGuide"));
        assert_eq!(prof.rule_specifier.as_deref(), Some("guide"));
    }

    #[cfg(feature = "channel-abi")]
    #[tokio::test]
    async fn cabi_channel_adapter_forwards_v5_redaction_watch_and_doctor_hooks() {
        use pi_channel_sdk::{
            ChannelDoctorProbe, ChannelDoctorStep, ChannelPlugin, OutboundDelivery, OutboundReceipt,
        };

        struct GuestV5Channel {
            watched: Vec<String>,
        }

        #[pi_channel_sdk::channel_plugin]
        impl ChannelPlugin for GuestV5Channel {
            type Options = ();
            fn prepare(_ctx: &PrepareContext, _opts: ()) -> pi_plugin::PrepareResult<Option<Self>> {
                Ok(Some(Self {
                    watched: vec!["oc_init".into()],
                }))
            }
            fn channel_id(&self) -> &str {
                "extchat"
            }
            fn secret_values_to_redact(&self) -> Vec<String> {
                vec!["ext_secret_token_99".into()]
            }
            fn watch_conversations(&self) -> Vec<String> {
                self.watched.clone()
            }
            fn merge_watch_conversations(&mut self, conversations: &[String]) {
                for c in conversations {
                    if !self.watched.contains(c) {
                        self.watched.push(c.clone());
                    }
                }
            }
            async fn doctor_probe(&self, _cancel: AbortSignal) -> Option<ChannelDoctorProbe> {
                Some(ChannelDoctorProbe {
                    check_id: "extchat_online".into(),
                    ok: true,
                    base_url: "https://api.extchat.example".into(),
                    bot_identity: Some("bot_ext_1".into()),
                    summary_pass: "extchat ok".into(),
                    summary_fail: "extchat fail".into(),
                    steps: vec![ChannelDoctorStep {
                        name: "ping".into(),
                        ok: true,
                        latency_ms: 4,
                        detail: "200 OK".into(),
                    }],
                })
            }
            async fn deliver(
                &self,
                _item: OutboundDelivery,
                _signal: AbortSignal,
            ) -> Result<OutboundReceipt, ChannelDeliveryError> {
                Ok(OutboundReceipt::default())
            }
        }

        let vtable = crate::native::cabi_guest::channel_vtable::<GuestV5Channel, false>(
            "extchat-plugin",
            "0.1.0",
        );
        let prep = PrepareContext::new(pi_core::Environment::default());
        let inst = CAbiInstance::create_inner(
            None,
            vtable,
            "extchat-plugin",
            &prep,
            &serde_json::Value::Null,
        )
        .unwrap()
        .unwrap();
        let desc: ChannelDescribeWire = inst.describe().unwrap();
        let mut adapter = CAbiChannelAdapter::new(inst, desc);
        assert_eq!(
            adapter.secret_values_to_redact(),
            vec!["ext_secret_token_99".to_owned()]
        );
        adapter.merge_watch_conversations(&["oc_extra".to_owned()]);
        assert_eq!(
            adapter.watch_conversations(),
            vec!["oc_init".to_owned(), "oc_extra".to_owned()]
        );
        let (_, cancel) = pi_core::AbortHandle::new();
        let probe = adapter
            .doctor_probe(cancel)
            .await
            .expect("CAbiChannelAdapter must forward doctor_probe");
        assert!(probe.ok);
        assert_eq!(probe.bot_identity.as_deref(), Some("bot_ext_1"));
    }
}
