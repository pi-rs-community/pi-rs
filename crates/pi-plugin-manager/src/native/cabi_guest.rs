//! Guest-side Stable C-ABI v1 FFI shims invoked by `#[native_plugin]`, `#[native_provider]`,
//! and `#[channel]` export macros.
//!
//! Guarantees:
//! - Every `extern "C"` entrypoint and `FfiFuture::poll` is wrapped in `catch_unwind`.
//! - A lazy plugin-local Tokio multi-threaded runtime is entered during every guest call and
//!   poll so `tokio::spawn`, timers, and `reqwest` work cleanly without sharing host TLS.
//! - `HostVTableV1::struct_size` is checked via `>= size_of::<HostVTableV1>()` so newer hosts
//!   with appended vtable fields interoperate cleanly.
//! - `CAbortSignal` and `HostVTableV1` pointers are guarded by synchronous `Drop` locks so
//!   background tasks can never dereference host pointers after an invocation settles or drops.

use std::ffi::c_void;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use pi_core::{AbortHandle, AbortSignal, Environment, ModelId, PluginId, ProviderId, RunId};
use pi_plugin::{
    AgentBeforeSettleEvent, AgentEndEvent, AgentPluginContext, AgentSettledEvent, AgentStartEvent,
    BeforeAgentStartEvent, CommandContext, CommandContextParts, ContextEvent, ContextParts,
    FrozenRegistries, InputContext, InputEvent, InputPatch, MessageEndEvent, MessageStartEvent,
    ModelSelectEvent, ModelsContextAccess, NoticeLevel, Plugin, PluginContextEpoch,
    PluginContextError, PluginContextResult, PrepareContext, PrepareError, PresentationMode,
    RegisterContext, RegistriesBuilder, SessionBeforeForkEvent, SessionBeforeSwitchEvent,
    SessionContextAccess, SessionInfoChangedEvent, SessionPluginContext, SessionShutdownEvent,
    SessionStartEvent, ThinkingLevelSelectEvent, ToolCallEvent, ToolContext, ToolExecutionEndEvent,
    ToolExecutionStartEvent, ToolExecutionUpdateEvent, ToolResultEvent, ToolUpdateSink,
    TurnEndEvent, TurnStartEvent, UiCommand, UiContextAccess, UiDialogRequest, UiDialogResponse,
    UiNotification, UiSurfaceEvent, UiSurfaceFrame, UiSurfaceSnapshot, UserBashEvent,
    UserBashOverride,
};
use pi_plugin_abi::{
    C_RESULT_OK, CAbortSignal, COwnedBuffer, CResult, CSlice, CStreamSink, FfiFuture, HostVTableV1,
    PI_C_ABI_VERSION_V1, PluginKindV1, PluginVTableV1, panic_payload_message,
};
use serde::Serialize;

use super::wire::{
    BeforeAgentStartPatchWire, CommandDescriptorWire, CommandOutcomeWire, CommandSpecWire,
    ContextPatchWire, HostCallAsyncOp, HostCallSyncOp, HostContextErrorWire, InputPatchWire,
    MessageEndPatchWire, PluginDescribeWire, PluginInvokeOp, PrepareEnvelope,
    PromptContributionWire, SessionBeforeForkResultWire, SessionBeforeSwitchResultWire,
    ToolCallBlockWire, ToolCallPatchWire, ToolDescriptorWire, ToolDiscoveryWire,
    ToolResultPatchWire, ToolResultWire, ToolSpecWire, json_value_to_raw, map_to_env,
};
use super::{
    PluginOptionsValue, decode_plugin_options, empty_plugin_options_schema,
    ensure_empty_plugin_options, plugin_options_schema,
};

// ---- Plugin-local Tokio runtime ----

fn guest_runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("pi-plugin-guest")
            .enable_all()
            .build()
            .expect("guest plugin tokio runtime")
    })
}

/// Future wrapper that enters the guest plugin's Tokio runtime on every `poll` and clears
/// borrowed FFI pointers (`CAbortSignal`, `HostVTableV1`) synchronously on `Drop`.
struct GuestFfiTask<F> {
    future: F,
    abort_slot: Arc<Mutex<Option<CAbortSignal>>>,
    abort_watcher: Option<tokio::task::JoinHandle<()>>,
    host_slot: Arc<Mutex<Option<RawHostHandle>>>,
}

impl<F> Drop for GuestFfiTask<F> {
    fn drop(&mut self) {
        *self
            .abort_slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
        if let Some(watcher) = self.abort_watcher.take() {
            watcher.abort();
        }
        *self
            .host_slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
}

impl<F: Future<Output = CResult>> Future for GuestFfiTask<F> {
    type Output = CResult;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _enter = guest_runtime().enter();
        // SAFETY: Structural pin projection to `future` (the other fields are `Unpin` and
        // only accessed in `Drop`).
        let fut = unsafe { self.map_unchecked_mut(|s| &mut s.future) };
        fut.poll(cx)
    }
}

struct SpawnedAbortBridge {
    signal: AbortSignal,
    slot: Arc<Mutex<Option<CAbortSignal>>>,
    watcher: Option<tokio::task::JoinHandle<()>>,
}

fn spawn_abort_bridge(signal: CAbortSignal) -> SpawnedAbortBridge {
    let (handle, abort_signal) = AbortHandle::new();
    if signal.is_aborted() {
        handle.abort();
        return SpawnedAbortBridge {
            signal: abort_signal,
            slot: Arc::new(Mutex::new(None)),
            watcher: None,
        };
    }
    let slot = Arc::new(Mutex::new(signal.is_aborted.map(|_| signal)));
    let watcher = if signal.is_aborted.is_some() {
        let watcher_slot = Arc::clone(&slot);
        Some(guest_runtime().spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                let guard = watcher_slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                match *guard {
                    Some(sig) => {
                        if sig.is_aborted() {
                            handle.abort();
                            break;
                        }
                    }
                    None => break,
                }
            }
        }))
    } else {
        None
    };
    SpawnedAbortBridge {
        signal: abort_signal,
        slot,
        watcher,
    }
}

// ---- HostVTableV1 bridge ----

#[derive(Clone, Copy)]
struct RawHostHandle {
    user_data: *mut c_void,
    call_host: unsafe extern "C" fn(*mut c_void, CSlice) -> FfiFuture<CResult>,
    call_host_sync: unsafe extern "C" fn(*mut c_void, CSlice) -> CResult,
}

// SAFETY: `HostVTableV1` guarantees thread-safe callbacks while the invocation is active;
// `GuestFfiTask::drop` clears the shared slot before host state can be freed.
unsafe impl Send for RawHostHandle {}
// SAFETY: See `Send` above.
unsafe impl Sync for RawHostHandle {}

fn validate_host_vtable(host: *const HostVTableV1) -> Result<Option<RawHostHandle>, String> {
    if host.is_null() {
        return Ok(None);
    }
    // SAFETY: Caller passes either null or a valid `HostVTableV1` whose first field is `struct_size`.
    let struct_size = unsafe { std::ptr::addr_of!((*host).struct_size).read() };
    if struct_size < std::mem::size_of::<HostVTableV1>() {
        return Err(format!(
            "HostVTableV1 struct_size {} is smaller than required {}",
            struct_size,
            std::mem::size_of::<HostVTableV1>()
        ));
    }
    // SAFETY: `struct_size >= size_of::<HostVTableV1>()` guarantees the v1 prefix is readable.
    let vtable = unsafe { &*host };
    if vtable.abi_version != PI_C_ABI_VERSION_V1 {
        return Err(format!(
            "unsupported HostVTableV1 abi_version {}; expected {}",
            vtable.abi_version, PI_C_ABI_VERSION_V1
        ));
    }
    Ok(Some(RawHostHandle {
        user_data: vtable.user_data,
        call_host: vtable.call_host,
        call_host_sync: vtable.call_host_sync,
    }))
}

#[derive(Clone)]
struct HostBridge {
    slot: Arc<Mutex<Option<RawHostHandle>>>,
}

impl HostBridge {
    fn call_sync(&self, op: &HostCallSyncOp) -> Result<CResult, PluginContextError> {
        let guard = self
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(raw) = *guard else {
            return Err(PluginContextError::Unbound);
        };
        let payload = serde_json::to_vec(op)
            .map_err(|e| PluginContextError::Failed(format!("encode host op: {e}")))?;
        // SAFETY: Holding `guard` guarantees host vtable is live for the synchronous call.
        Ok(unsafe { (raw.call_host_sync)(raw.user_data, CSlice::from_slice(&payload)) })
    }

    async fn call_async(&self, op: &HostCallAsyncOp) -> Result<CResult, PluginContextError> {
        let fut = {
            let guard = self
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(raw) = *guard else {
                return Err(PluginContextError::Unbound);
            };
            let payload = serde_json::to_vec(op)
                .map_err(|e| PluginContextError::Failed(format!("encode host op: {e}")))?;
            // SAFETY: `slot` is cleared only when the enclosing invocation drops, after this
            // future finishes or is cancelled.
            unsafe { (raw.call_host)(raw.user_data, CSlice::from_slice(&payload)) }
        };
        Ok(fut.await)
    }
}

fn decode_host_context_error(res: &CResult) -> PluginContextError {
    if let Ok(text) = res.payload_str()
        && let Ok(wire) = serde_json::from_str::<HostContextErrorWire>(text)
    {
        return wire.into();
    }
    PluginContextError::Failed(
        res.payload_str()
            .unwrap_or("host context call failed")
            .to_string(),
    )
}

fn decode_host_ok<T: serde::de::DeserializeOwned>(res: CResult) -> PluginContextResult<T> {
    if res.status != C_RESULT_OK {
        return Err(decode_host_context_error(&res));
    }
    let text = res
        .payload_str()
        .map_err(|e| PluginContextError::Failed(format!("invalid UTF-8 from host: {e}")))?;
    serde_json::from_str(text)
        .map_err(|e| PluginContextError::Failed(format!("invalid JSON from host: {e}")))
}

struct GuestPluginContext {
    bridge: HostBridge,
}

#[pi_plugin::prelude::async_trait]
impl SessionContextAccess for GuestPluginContext {}

#[pi_plugin::prelude::async_trait]
impl ModelsContextAccess for GuestPluginContext {}

#[pi_plugin::prelude::async_trait]
impl UiContextAccess for GuestPluginContext {
    fn ui_surface_snapshot(&self) -> PluginContextResult<UiSurfaceSnapshot> {
        decode_host_ok(self.bridge.call_sync(&HostCallSyncOp::UiSurfaceSnapshot)?)
    }

    fn ui_command(&self, owner: String, command: UiCommand) -> PluginContextResult<()> {
        let res = self
            .bridge
            .call_sync(&HostCallSyncOp::UiCommand { owner, command })?;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(decode_host_context_error(&res))
        }
    }

    async fn ui_surface_exchange(
        &self,
        frame: UiSurfaceFrame,
    ) -> PluginContextResult<UiSurfaceEvent> {
        decode_host_ok(
            self.bridge
                .call_async(&HostCallAsyncOp::UiSurfaceExchange { frame })
                .await?,
        )
    }

    fn mode(&self) -> PluginContextResult<PresentationMode> {
        decode_host_ok(self.bridge.call_sync(&HostCallSyncOp::UiMode)?)
    }

    fn has_ui(&self) -> PluginContextResult<bool> {
        decode_host_ok(self.bridge.call_sync(&HostCallSyncOp::UiHasUi)?)
    }

    fn has_confirm(&self) -> PluginContextResult<bool> {
        decode_host_ok(self.bridge.call_sync(&HostCallSyncOp::UiHasConfirm)?)
    }

    fn ui_notify(&self, level: NoticeLevel, message: String) -> PluginContextResult<()> {
        let res = self
            .bridge
            .call_sync(&HostCallSyncOp::UiNotify { level, message })?;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(decode_host_context_error(&res))
        }
    }

    fn ui_notification(&self, notification: UiNotification) -> PluginContextResult<()> {
        let res = self
            .bridge
            .call_sync(&HostCallSyncOp::UiNotification { notification })?;
        if res.status == C_RESULT_OK {
            Ok(())
        } else {
            Err(decode_host_context_error(&res))
        }
    }

    async fn ui_dialog(
        &self,
        request: UiDialogRequest,
        timeout_ms: Option<u64>,
    ) -> PluginContextResult<Option<UiDialogResponse>> {
        decode_host_ok(
            self.bridge
                .call_async(&HostCallAsyncOp::UiDialog {
                    request,
                    timeout_ms,
                })
                .await?,
        )
    }

    async fn ui_confirm(
        &self,
        title: String,
        message: String,
    ) -> PluginContextResult<Option<bool>> {
        decode_host_ok(
            self.bridge
                .call_async(&HostCallAsyncOp::UiConfirm { title, message })
                .await?,
        )
    }
}

fn guest_context_parts(
    bridge: HostBridge,
    env: Environment,
) -> (ContextParts, CommandContextParts) {
    let epoch = PluginContextEpoch::with_env(Arc::new(GuestPluginContext { bridge }), env);
    (epoch.context(), epoch.command_context())
}

// ---- Shared JSON helpers ----

fn ok_json<T: Serialize>(value: &T) -> CResult {
    match serde_json::to_string(value) {
        Ok(json) => CResult::ok_json(json),
        Err(err) => CResult::error(format!("failed to serialize C-ABI response: {err}")),
    }
}

fn decode_prepare_and_options(
    prepare_json: CSlice,
    options_json: CSlice,
) -> Result<(PrepareContext, PluginOptionsValue), CResult> {
    // SAFETY: Borrowed for the duration of the `create` call.
    let prepare_bytes = unsafe { prepare_json.as_slice() };
    let options_bytes = unsafe { options_json.as_slice() };
    let prepare_env: PrepareEnvelope = if prepare_bytes.is_empty() {
        PrepareEnvelope::default()
    } else {
        serde_json::from_slice(prepare_bytes)
            .map_err(|e| CResult::error(format!("invalid prepare envelope JSON: {e}")))?
    };
    let options: PluginOptionsValue = if options_bytes.is_empty() {
        PluginOptionsValue::Object(serde_json::Map::new())
    } else {
        serde_json::from_slice(options_bytes)
            .map_err(|e| CResult::invalid_options(format!("invalid options JSON: {e}")))?
    };
    Ok((PrepareContext::new(map_to_env(&prepare_env.env)), options))
}

fn prepare_err_to_cresult(err: PrepareError) -> CResult {
    match err {
        PrepareError::InvalidOptions(msg) => CResult::invalid_options(msg),
        PrepareError::Initialization(msg) => CResult::error(msg),
    }
}

// ---- Plugin (Agent + Session + Tools + Commands) guest vtable ----

struct GuestPluginInstance {
    plugin: Arc<dyn Plugin>,
    registries: Arc<FrozenRegistries>,
    describe_cache: PluginDescribeWire,
}

pub const fn plugin_vtable<P, const HAS_FACTORY: bool>(
    id: &'static str,
    version: &'static str,
    hook_mask: u64,
) -> PluginVTableV1
where
    P: Plugin + 'static,
    P::Options: schemars::JsonSchema,
{
    PluginVTableV1 {
        struct_size: std::mem::size_of::<PluginVTableV1>(),
        abi_version: PI_C_ABI_VERSION_V1,
        kind: PluginKindV1::Plugin as u32,
        id: CSlice::from_static(id.as_bytes()),
        version: CSlice::from_static(version.as_bytes()),
        hook_mask,
        options_schema: Some(plugin_options_schema_ffi::<P, HAS_FACTORY>),
        create: plugin_create_ffi::<P, HAS_FACTORY>,
        destroy: plugin_destroy_ffi,
        describe: plugin_describe_ffi,
        invoke_async: plugin_invoke_async_ffi,
        invoke_sync: Some(plugin_invoke_sync_ffi),
    }
}

unsafe extern "C" fn plugin_options_schema_ffi<P, const HAS_FACTORY: bool>() -> COwnedBuffer
where
    P: Plugin + 'static,
    P::Options: schemars::JsonSchema,
{
    let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if HAS_FACTORY {
            plugin_options_schema::<P::Options>()
        } else {
            empty_plugin_options_schema()
        }
    }));
    match res {
        Ok(schema) => COwnedBuffer::from_string(schema),
        Err(_) => COwnedBuffer::empty(),
    }
}

unsafe extern "C" fn plugin_create_ffi<P, const HAS_FACTORY: bool>(
    prepare_json: CSlice,
    options_json: CSlice,
    host: *const HostVTableV1,
    out_instance: *mut *mut c_void,
) -> CResult
where
    P: Plugin + 'static,
{
    if out_instance.is_null() {
        return CResult::error("out_instance pointer is null");
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _enter = guest_runtime().enter();
        if let Err(msg) = validate_host_vtable(host) {
            return CResult::error(msg);
        }
        let (prepare_ctx, options_val) =
            match decode_prepare_and_options(prepare_json, options_json) {
                Ok(v) => v,
                Err(err) => return err,
            };
        let typed_opts: P::Options = if HAS_FACTORY {
            match decode_plugin_options(&options_val) {
                Ok(opts) => opts,
                Err(err) => return prepare_err_to_cresult(err),
            }
        } else {
            if let Err(err) = ensure_empty_plugin_options(&options_val) {
                return prepare_err_to_cresult(err);
            }
            match decode_plugin_options(&PluginOptionsValue::Null) {
                Ok(opts) => opts,
                Err(err) => return prepare_err_to_cresult(err),
            }
        };
        let plugin = match P::prepare(&prepare_ctx, typed_opts) {
            Ok(Some(plugin)) => Arc::new(plugin) as Arc<dyn Plugin>,
            Ok(None) => return CResult::none(),
            Err(err) => return prepare_err_to_cresult(err),
        };
        let mut builder = RegistriesBuilder::new();
        {
            let mut reg_ctx = RegisterContext::new(plugin.id(), &mut builder);
            if let Err(err) = plugin.register(&mut reg_ctx) {
                return CResult::error(format!("plugin register failed: {err}"));
            }
        }
        let frozen = Arc::new(builder.freeze());
        let mut tools = Vec::new();
        for info in frozen.tool_infos() {
            let tool = frozen.tool(&info.spec.name);
            tools.push(ToolDescriptorWire {
                spec: ToolSpecWire::from(&info.spec),
                discovery: ToolDiscoveryWire::from(&info.discovery),
                replay: info.replay,
                model_only: tool.as_ref().is_some_and(|t| t.model_only()),
                reaches_tools: tool.as_ref().is_some_and(|t| t.reaches_tools()),
            });
        }
        let completions_map: std::collections::HashMap<String, Vec<pi_plugin::UiCompletion>> =
            frozen
                .command_completions()
                .into_iter()
                .map(|c| (c.name, c.items))
                .collect();
        let commands = frozen
            .command_specs()
            .into_iter()
            .map(|spec| {
                let completions = completions_map.get(&spec.name).cloned().unwrap_or_default();
                CommandDescriptorWire {
                    spec: CommandSpecWire::from(spec),
                    completions,
                }
            })
            .collect();
        let describe_cache = PluginDescribeWire {
            id: plugin.id().to_string(),
            agent_hook_bits: plugin.hook_interests().bits(),
            session_hook_bits: plugin.session_hook_interests().bits(),
            tools,
            commands,
        };
        let boxed = Box::new(GuestPluginInstance {
            plugin,
            registries: frozen,
            describe_cache,
        });
        // SAFETY: Validated non-null above.
        unsafe { *out_instance = Box::into_raw(boxed) as *mut c_void };
        CResult::ok_json("{}")
    }));
    match result {
        Ok(res) => res,
        Err(payload) => CResult::panic(panic_payload_message(payload)),
    }
}

unsafe extern "C" fn plugin_destroy_ffi(instance: *mut c_void) {
    if !instance.is_null() {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _enter = guest_runtime().enter();
            // SAFETY: Pointer was created by `plugin_create_ffi`.
            let _ = unsafe { Box::from_raw(instance as *mut GuestPluginInstance) };
        }));
    }
}

unsafe extern "C" fn plugin_describe_ffi(instance: *mut c_void) -> CResult {
    if instance.is_null() {
        return CResult::error("null plugin instance");
    }
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        // SAFETY: Instance is live until `destroy`.
        let inst = unsafe { &*(instance as *const GuestPluginInstance) };
        ok_json(&inst.describe_cache)
    })) {
        Ok(res) => res,
        Err(payload) => CResult::panic(panic_payload_message(payload)),
    }
}

unsafe extern "C" fn plugin_invoke_sync_ffi(instance: *mut c_void, op_json: CSlice) -> CResult {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if instance.is_null() {
            return CResult::error("null plugin instance");
        }
        // SAFETY: `op_json` is valid for this synchronous call.
        let op_bytes = unsafe { op_json.as_slice() };
        let op: PluginInvokeOp = match serde_json::from_slice(op_bytes) {
            Ok(op) => op,
            Err(err) => return CResult::error(format!("invalid plugin sync op JSON: {err}")),
        };
        // SAFETY: `instance` is live until `destroy`.
        let inst = unsafe { &*(instance as *const GuestPluginInstance) };
        match op {
            PluginInvokeOp::ToolValidateArguments { tool_name, args } => {
                let Some(tool) = inst.registries.tool(&tool_name) else {
                    return CResult::error(format!("unknown tool: {tool_name}"));
                };
                match tool.validate_arguments(&json_value_to_raw(&args)) {
                    Ok(()) => CResult::ok_json("{}"),
                    Err(pi_plugin::ToolError::InvalidArguments(m)) => CResult::invalid_options(m),
                    Err(err) => CResult::error(err.to_string()),
                }
            }
            PluginInvokeOp::ToolSecurityProfile { tool_name, args } => {
                let Some(tool) = inst.registries.tool(&tool_name) else {
                    return CResult::error(format!("unknown tool: {tool_name}"));
                };
                let profile = tool.security_profile(&json_value_to_raw(&args));
                ok_json(&profile)
            }
            PluginInvokeOp::ToolPermissionProfile { tool_name, args } => {
                let Some(tool) = inst.registries.tool(&tool_name) else {
                    return CResult::error(format!("unknown tool: {tool_name}"));
                };
                let profile = tool.permission_profile(&json_value_to_raw(&args));
                ok_json(&profile)
            }
            _ => CResult::error("unsupported synchronous plugin operation"),
        }
    })) {
        Ok(res) => res,
        Err(payload) => CResult::panic(panic_payload_message(payload)),
    }
}

unsafe extern "C" fn plugin_invoke_async_ffi(
    instance: *mut c_void,
    op_json: CSlice,
    host: *const HostVTableV1,
    signal: CAbortSignal,
    stream: CStreamSink,
) -> FfiFuture<CResult> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if instance.is_null() {
            return FfiFuture::ready(CResult::error("null plugin instance"));
        }
        let op_bytes = unsafe { op_json.as_slice() }.to_vec();
        let raw_host = match validate_host_vtable(host) {
            Ok(h) => h,
            Err(msg) => return FfiFuture::ready(CResult::error(msg)),
        };
        let inst = unsafe { &*(instance as *const GuestPluginInstance) };
        let plugin = Arc::clone(&inst.plugin);
        let registries = Arc::clone(&inst.registries);

        let SpawnedAbortBridge {
            signal: abort_signal,
            slot: abort_slot,
            watcher: abort_watcher,
        } = spawn_abort_bridge(signal);
        let host_slot = Arc::new(Mutex::new(raw_host));
        let bridge = HostBridge {
            slot: Arc::clone(&host_slot),
        };

        let task = GuestFfiTask {
            abort_slot,
            abort_watcher,
            host_slot,
            future: async move {
                let op: PluginInvokeOp = match serde_json::from_slice(&op_bytes) {
                    Ok(op) => op,
                    Err(err) => {
                        return CResult::error(format!("invalid plugin invoke JSON: {err}"));
                    }
                };
                dispatch_plugin_op(plugin, registries, bridge, abort_signal, stream, op).await
            },
        };
        FfiFuture::new_catching_panic(task)
    })) {
        Ok(fut) => fut,
        Err(payload) => FfiFuture::ready(CResult::panic(panic_payload_message(payload))),
    }
}

async fn dispatch_plugin_op(
    plugin: Arc<dyn Plugin>,
    registries: Arc<FrozenRegistries>,
    bridge: HostBridge,
    signal: AbortSignal,
    stream: CStreamSink,
    op: PluginInvokeOp,
) -> CResult {
    match op {
        PluginInvokeOp::ToolExecute {
            tool_name,
            tool_call_id,
            args,
            env,
            run_id,
        } => {
            let Some(tool) = registries.tool(&tool_name) else {
                return CResult::error(format!("unknown tool: {tool_name}"));
            };
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let mut ctx = ToolContext::with_plugin_context(signal, parts);
            if let Some(run_id) = run_id {
                ctx = ctx.with_run_id(RunId::new(run_id));
            }
            let (updates, mut rx) = ToolUpdateSink::channel();
            let stream = Arc::new(stream);
            let stream_fwd = Arc::clone(&stream);
            let fwd_task = tokio::spawn(async move {
                while let Some(update) = rx.recv().await {
                    if let Ok(bytes) = serde_json::to_vec(&update)
                        && !stream_fwd.emit_bytes(&bytes)
                    {
                        break;
                    }
                }
            });
            let res = tool
                .execute(ctx, tool_call_id.into(), json_value_to_raw(&args), updates)
                .await;
            let _ = fwd_task.await;
            match res {
                Ok(result) => ok_json(&ToolResultWire::from(&result)),
                Err(pi_plugin::ToolError::Aborted) => CResult::aborted(),
                Err(pi_plugin::ToolError::InvalidArguments(m)) => CResult::invalid_options(m),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::ToolPrepareArguments {
            tool_name,
            args,
            env,
        } => {
            let Some(tool) = registries.tool(&tool_name) else {
                return CResult::error(format!("unknown tool: {tool_name}"));
            };
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx = ToolContext::with_plugin_context(signal, parts);
            match tool.prepare_arguments(&ctx, json_value_to_raw(&args)).await {
                Ok(prepared) => CResult::ok_json(prepared.get().to_string()),
                Err(pi_plugin::ToolError::Aborted) => CResult::aborted(),
                Err(pi_plugin::ToolError::InvalidArguments(m)) => CResult::invalid_options(m),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::ToolValidateArguments { tool_name, args } => {
            let Some(tool) = registries.tool(&tool_name) else {
                return CResult::error(format!("unknown tool: {tool_name}"));
            };
            match tool.validate_arguments(&json_value_to_raw(&args)) {
                Ok(()) => CResult::ok_json("{}"),
                Err(pi_plugin::ToolError::InvalidArguments(m)) => CResult::invalid_options(m),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::ToolSecurityProfile { tool_name, args } => {
            let Some(tool) = registries.tool(&tool_name) else {
                return CResult::error(format!("unknown tool: {tool_name}"));
            };
            let profile = tool.security_profile(&json_value_to_raw(&args));
            ok_json(&profile)
        }
        PluginInvokeOp::ToolPermissionProfile { tool_name, args } => {
            let Some(tool) = registries.tool(&tool_name) else {
                return CResult::error(format!("unknown tool: {tool_name}"));
            };
            let profile = tool.permission_profile(&json_value_to_raw(&args));
            ok_json(&profile)
        }
        PluginInvokeOp::CommandExecute {
            command_name,
            arguments,
            env,
        } => {
            let Some(cmd) = registries.command(&command_name) else {
                return CResult::error(format!("unknown command: {command_name}"));
            };
            let (_, cmd_parts) = guest_context_parts(bridge, map_to_env(&env));
            let ctx = CommandContext::with_plugin_context(signal, cmd_parts);
            match cmd.execute(ctx, arguments).await {
                Ok(outcome) => ok_json(&CommandOutcomeWire::from(outcome)),
                Err(pi_plugin::CommandError::Aborted) => CResult::aborted(),
                Err(pi_plugin::CommandError::InvalidArguments(m)) => CResult::invalid_options(m),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookInput {
            env,
            text,
            images,
            source,
            streaming_behavior,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx = InputContext::from_parts(plugin.id(), signal, parts);
            let event = InputEvent {
                text,
                images,
                source,
                streaming_behavior,
            };
            match plugin.input(ctx, event).await {
                Ok(patch) => {
                    let wire = match patch {
                        InputPatch::Continue => InputPatchWire::Continue,
                        InputPatch::Transform { text, images } => {
                            InputPatchWire::Transform { text, images }
                        }
                        InputPatch::Handled => InputPatchWire::Handled,
                    };
                    ok_json(&wire)
                }
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookBeforeAgentStart {
            run_id,
            env,
            system_prompt,
            input_messages,
            active_tools,
            provider_id,
            model_id,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            let event = BeforeAgentStartEvent {
                system_prompt,
                prompt_state: None,
                input_messages,
                active_tools,
                provider_id: ProviderId::new(provider_id),
                model_id: ModelId::new(model_id),
            };
            match plugin.before_agent_start(ctx, event).await {
                Ok(patch) => ok_json(&BeforeAgentStartPatchWire {
                    prompt_contributions: patch
                        .prompt_contributions
                        .into_iter()
                        .map(PromptContributionWire::from)
                        .collect(),
                    system_prompt: patch.system_prompt,
                    messages: patch.messages,
                }),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookAgentStart { run_id, env } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin.agent_start(ctx, AgentStartEvent).await {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookAgentEnd {
            run_id,
            env,
            messages,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin.agent_end(ctx, AgentEndEvent { messages }).await {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookAgentSettled {
            run_id,
            env,
            aborted,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .agent_settled(ctx, AgentSettledEvent { aborted })
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookTurnStart {
            run_id,
            env,
            turn_index,
            timestamp_ms,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .turn_start(
                    ctx,
                    TurnStartEvent {
                        turn_index,
                        timestamp_ms,
                    },
                )
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookTurnEnd {
            run_id,
            env,
            boundary,
            message_entry_id,
            tool_result_entry_ids,
            turn_index,
            message,
            tool_results,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            let event = TurnEndEvent {
                boundary,
                message_entry_id,
                tool_result_entry_ids,
                turn_index,
                message: Arc::from(message),
                tool_results,
            };
            match plugin.turn_end(ctx, event).await {
                Ok(res) => ok_json(&res),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookAgentBeforeSettle {
            run_id,
            env,
            boundary,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .agent_before_settle(
                    ctx,
                    AgentBeforeSettleEvent {
                        boundary: *boundary,
                    },
                )
                .await
            {
                Ok(res) => ok_json(&res),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookMessageStart {
            run_id,
            env,
            message,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .message_start(ctx, MessageStartEvent { message: *message })
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookMessageEnd {
            run_id,
            env,
            message,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .message_end(ctx, MessageEndEvent { message: *message })
                .await
            {
                Ok(patch) => ok_json(&MessageEndPatchWire {
                    message: patch.message,
                }),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookToolExecutionStart {
            run_id,
            env,
            tool_call_id,
            tool_name,
            args,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .tool_execution_start(
                    ctx,
                    ToolExecutionStartEvent {
                        tool_call_id,
                        tool_name,
                        args: json_value_to_raw(&args),
                    },
                )
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookToolExecutionUpdate {
            run_id,
            env,
            tool_call_id,
            tool_name,
            args,
            partial_result,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .tool_execution_update(
                    ctx,
                    ToolExecutionUpdateEvent {
                        tool_call_id,
                        tool_name,
                        args: json_value_to_raw(&args),
                        partial_result: Arc::new(partial_result.into_tool_result()),
                    },
                )
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookToolExecutionEnd {
            run_id,
            env,
            duration_ms,
            tool_call_id,
            tool_name,
            result,
            is_error,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .tool_execution_end(
                    ctx,
                    ToolExecutionEndEvent {
                        duration_ms,
                        tool_call_id,
                        tool_name,
                        result: Arc::new(result.into_tool_result()),
                        is_error,
                    },
                )
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookContext {
            run_id,
            env,
            messages,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            match plugin
                .context(
                    ctx,
                    ContextEvent {
                        messages: Arc::new(messages),
                    },
                )
                .await
            {
                Ok(patch) => ok_json(&ContextPatchWire {
                    messages: patch.messages,
                }),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookToolCall {
            run_id,
            env,
            assistant_message,
            tool_call,
            validated_args,
            parent_tool_call_id,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            let event = ToolCallEvent {
                assistant_message: Arc::from(assistant_message),
                tool_call,
                validated_args: json_value_to_raw(&validated_args),
                context: Arc::new(pi_core::AgentContext {
                    system_prompt: String::new(),
                    messages: Vec::new(),
                    active_tools: Vec::new(),
                }),
                parent_tool_call_id,
            };
            match plugin.tool_call(ctx, event).await {
                Ok(patch) => ok_json(&ToolCallPatchWire {
                    arguments: patch
                        .arguments
                        .as_deref()
                        .and_then(|r| serde_json::from_str(r.get()).ok()),
                    block: patch.block.map(|b| ToolCallBlockWire {
                        reason: b.reason,
                        terminate: b.terminate,
                    }),
                }),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookToolResult {
            run_id,
            env,
            assistant_message,
            tool_call,
            validated_args,
            result,
            interrupted,
            parent_tool_call_id,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                AgentPluginContext::from_parts(plugin.id(), RunId::new(run_id), signal, parts);
            let event = ToolResultEvent {
                assistant_message: Arc::from(assistant_message),
                tool_call,
                validated_args: json_value_to_raw(&validated_args),
                result: Arc::new((*result).into_tool_result()),
                context: Arc::new(pi_core::AgentContext {
                    system_prompt: String::new(),
                    messages: Vec::new(),
                    active_tools: Vec::new(),
                }),
                interrupted,
                parent_tool_call_id,
            };
            match plugin.tool_result(ctx, event).await {
                Ok(patch) => ok_json(&ToolResultPatchWire {
                    content: patch.content,
                    structured_content: patch
                        .structured_content
                        .as_deref()
                        .and_then(|r| serde_json::from_str(r.get()).ok()),
                    details: patch
                        .details
                        .as_deref()
                        .and_then(|r| serde_json::from_str(r.get()).ok()),
                    usage: patch.usage,
                    added_tool_names: patch.added_tool_names,
                    is_error: patch.is_error,
                    terminate: patch.terminate,
                }),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookSessionStart {
            generation,
            identity,
            env,
            reason,
            previous_session_file,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = SessionStartEvent {
                reason: reason.into(),
                previous_session_file,
            };
            match plugin.session_start(&ctx, &event).await {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookSessionInfoChanged {
            generation,
            identity,
            env,
            name,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            match plugin
                .session_info_changed(&ctx, &SessionInfoChangedEvent { name })
                .await
            {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookModelSelect {
            generation,
            identity,
            env,
            model,
            previous_model,
            source,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = ModelSelectEvent {
                model: *model,
                previous_model: previous_model.map(|m| *m),
                source,
            };
            match plugin.model_select(&ctx, &event).await {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookThinkingLevelSelect {
            generation,
            identity,
            env,
            level,
            previous_level,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = ThinkingLevelSelectEvent {
                level,
                previous_level,
            };
            match plugin.thinking_level_select(&ctx, &event).await {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookUserBash {
            generation,
            identity,
            env,
            command,
            exclude_from_context,
            cwd,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = UserBashEvent {
                command,
                exclude_from_context,
                cwd,
                signal,
            };
            match plugin.user_bash(&ctx, &event).await {
                Ok(Some(UserBashOverride::Result(result))) => ok_json(&Some(result)),
                Ok(_) => ok_json(&Option::<pi_plugin::UserBashResult>::None),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookSessionBeforeSwitch {
            generation,
            identity,
            env,
            reason,
            target_session_file,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = SessionBeforeSwitchEvent {
                reason: reason.into(),
                target_session_file,
            };
            match plugin.session_before_switch(&ctx, &event).await {
                Ok(res) => {
                    ok_json(&res.map(|r| SessionBeforeSwitchResultWire { cancel: r.cancel }))
                }
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookSessionBeforeFork {
            generation,
            identity,
            env,
            entry_id,
            position,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = SessionBeforeForkEvent { entry_id, position };
            match plugin.session_before_fork(&ctx, &event).await {
                Ok(res) => ok_json(&res.map(|r| SessionBeforeForkResultWire {
                    cancel: r.cancel,
                    skip_conversation_restore: r.skip_conversation_restore,
                })),
                Err(err) => CResult::error(err.to_string()),
            }
        }
        PluginInvokeOp::HookSessionShutdown {
            generation,
            identity,
            env,
            reason,
            target_session_file,
        } => {
            let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
            let ctx =
                SessionPluginContext::from_parts(plugin.id(), generation, identity.into(), parts);
            let event = SessionShutdownEvent {
                reason: reason.into(),
                target_session_file,
            };
            match plugin.session_shutdown(&ctx, &event).await {
                Ok(()) => CResult::ok_json("{}"),
                Err(err) => CResult::error(err.to_string()),
            }
        }
    }
}

// ---- ProviderPlugin guest vtable ----

#[cfg(feature = "provider-abi")]
mod provider_guest {
    use super::*;
    use crate::native::wire::{
        ProviderDescribeWire, ProviderDescriptorWire, ProviderErrorWire, ProviderInvokeOp,
        ProviderStreamChunkWire,
    };
    use pi_provider_core::{
        AfterProviderResponseEvent, BeforeProviderHeadersEvent, BeforeProviderRequestEvent,
        ModelCatalogBuilder, ModelRuntime, ProviderCallContext, ProviderPlugin,
        ProviderPluginContext, ProviderRegisterContext, next_provider_stream_event,
    };

    struct GuestProviderInstance {
        plugin: Arc<dyn ProviderPlugin>,
        catalog: Arc<ModelRuntime>,
        describe_cache: ProviderDescribeWire,
    }

    pub const fn provider_vtable<P, const HAS_FACTORY: bool>(
        id: &'static str,
        version: &'static str,
    ) -> PluginVTableV1
    where
        P: ProviderPlugin + 'static,
        P::Options: schemars::JsonSchema,
    {
        PluginVTableV1 {
            struct_size: std::mem::size_of::<PluginVTableV1>(),
            abi_version: PI_C_ABI_VERSION_V1,
            kind: PluginKindV1::Provider as u32,
            id: CSlice::from_static(id.as_bytes()),
            version: CSlice::from_static(version.as_bytes()),
            hook_mask: 0,
            options_schema: Some(provider_options_schema_ffi::<P, HAS_FACTORY>),
            create: provider_create_ffi::<P, HAS_FACTORY>,
            destroy: provider_destroy_ffi,
            describe: provider_describe_ffi,
            invoke_async: provider_invoke_async_ffi,
            invoke_sync: None,
        }
    }

    unsafe extern "C" fn provider_options_schema_ffi<P, const HAS_FACTORY: bool>() -> COwnedBuffer
    where
        P: ProviderPlugin + 'static,
        P::Options: schemars::JsonSchema,
    {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if HAS_FACTORY {
                plugin_options_schema::<P::Options>()
            } else {
                empty_plugin_options_schema()
            }
        })) {
            Ok(schema) => COwnedBuffer::from_string(schema),
            Err(_) => COwnedBuffer::empty(),
        }
    }

    unsafe extern "C" fn provider_create_ffi<P, const HAS_FACTORY: bool>(
        prepare_json: CSlice,
        options_json: CSlice,
        host: *const HostVTableV1,
        out_instance: *mut *mut c_void,
    ) -> CResult
    where
        P: ProviderPlugin + 'static,
    {
        if out_instance.is_null() {
            return CResult::error("out_instance pointer is null");
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _enter = guest_runtime().enter();
            if let Err(msg) = validate_host_vtable(host) {
                return CResult::error(msg);
            }
            let (prepare_ctx, options_val) =
                match decode_prepare_and_options(prepare_json, options_json) {
                    Ok(v) => v,
                    Err(err) => return err,
                };
            let typed_opts: P::Options = if HAS_FACTORY {
                match decode_plugin_options(&options_val) {
                    Ok(opts) => opts,
                    Err(err) => return prepare_err_to_cresult(err),
                }
            } else {
                if let Err(err) = ensure_empty_plugin_options(&options_val) {
                    return prepare_err_to_cresult(err);
                }
                match decode_plugin_options(&PluginOptionsValue::Null) {
                    Ok(opts) => opts,
                    Err(err) => return prepare_err_to_cresult(err),
                }
            };
            let plugin = match P::prepare(&prepare_ctx, typed_opts) {
                Ok(Some(plugin)) => Arc::new(plugin) as Arc<dyn ProviderPlugin>,
                Ok(None) => return CResult::none(),
                Err(err) => return prepare_err_to_cresult(err),
            };
            let mut builder = ModelCatalogBuilder::new();
            {
                let mut reg_ctx = ProviderRegisterContext::new(plugin.id(), &mut builder);
                if let Err(err) = plugin.register(&mut reg_ctx) {
                    return CResult::error(format!("provider plugin register failed: {err}"));
                }
            }
            let catalog = Arc::new(builder.freeze());
            let providers = catalog
                .provider_ids()
                .iter()
                .filter_map(|id| {
                    let p = catalog.provider(id)?;
                    Some(ProviderDescriptorWire {
                        id: p.id().to_string(),
                        name: p.name(),
                        available: p.availability().is_available(),
                        supports_deferred: p.supports_deferred(),
                    })
                })
                .collect();
            let models = catalog.models();
            let mut typed_models = catalog.models_of_type(pi_core::ModelType::Classifier, None);
            typed_models.extend(catalog.models_of_type(pi_core::ModelType::Image, None));
            let describe_cache = ProviderDescribeWire {
                id: plugin.id().to_string(),
                providers,
                models,
                typed_models,
            };
            let boxed = Box::new(GuestProviderInstance {
                plugin,
                catalog,
                describe_cache,
            });
            unsafe { *out_instance = Box::into_raw(boxed) as *mut c_void };
            CResult::ok_json("{}")
        })) {
            Ok(res) => res,
            Err(payload) => CResult::panic(panic_payload_message(payload)),
        }
    }

    unsafe extern "C" fn provider_destroy_ffi(instance: *mut c_void) {
        if !instance.is_null() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _enter = guest_runtime().enter();
                let _ = unsafe { Box::from_raw(instance as *mut GuestProviderInstance) };
            }));
        }
    }

    unsafe extern "C" fn provider_describe_ffi(instance: *mut c_void) -> CResult {
        if instance.is_null() {
            return CResult::error("null provider instance");
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let inst = unsafe { &*(instance as *const GuestProviderInstance) };
            ok_json(&inst.describe_cache)
        })) {
            Ok(res) => res,
            Err(payload) => CResult::panic(panic_payload_message(payload)),
        }
    }

    unsafe extern "C" fn provider_invoke_async_ffi(
        instance: *mut c_void,
        op_json: CSlice,
        host: *const HostVTableV1,
        signal: CAbortSignal,
        stream: CStreamSink,
    ) -> FfiFuture<CResult> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if instance.is_null() {
                return FfiFuture::ready(CResult::error("null provider instance"));
            }
            let op_bytes = unsafe { op_json.as_slice() }.to_vec();
            let raw_host = match validate_host_vtable(host) {
                Ok(h) => h,
                Err(msg) => return FfiFuture::ready(CResult::error(msg)),
            };
            let inst = unsafe { &*(instance as *const GuestProviderInstance) };
            let plugin = Arc::clone(&inst.plugin);
            let catalog = Arc::clone(&inst.catalog);

            let SpawnedAbortBridge {
                signal: abort_signal,
                slot: abort_slot,
                watcher: abort_watcher,
            } = spawn_abort_bridge(signal);
            let host_slot = Arc::new(Mutex::new(raw_host));
            let bridge = HostBridge {
                slot: Arc::clone(&host_slot),
            };

            let task = GuestFfiTask {
                abort_slot,
                abort_watcher,
                host_slot,
                future: async move {
                    let op: ProviderInvokeOp = match serde_json::from_slice(&op_bytes) {
                        Ok(op) => op,
                        Err(err) => {
                            return CResult::error(format!("invalid provider invoke JSON: {err}"));
                        }
                    };
                    dispatch_provider_op(plugin, catalog, bridge, abort_signal, stream, op).await
                },
            };
            FfiFuture::new_catching_panic(task)
        })) {
            Ok(fut) => fut,
            Err(payload) => FfiFuture::ready(CResult::panic(panic_payload_message(payload))),
        }
    }

    async fn dispatch_provider_op(
        plugin: Arc<dyn ProviderPlugin>,
        catalog: Arc<ModelRuntime>,
        bridge: HostBridge,
        signal: AbortSignal,
        stream: CStreamSink,
        op: ProviderInvokeOp,
    ) -> CResult {
        match op {
            ProviderInvokeOp::ProviderStream {
                provider_id,
                request,
                generation: _,
                env: _,
            } => {
                let pid = ProviderId::new(provider_id);
                let Some(provider) = catalog.provider(&pid) else {
                    return ok_json(&ProviderErrorWire::Failure {
                        message: format!("unknown provider: {pid}"),
                    });
                };
                let req = request.into_request();
                let call_ctx = ProviderCallContext::without_plugins(pid, req.model.clone());
                let mut provider_stream = match provider.stream(req, call_ctx, signal).await {
                    Ok(s) => s,
                    Err(err) => {
                        let chunk = ProviderStreamChunkWire::Error {
                            error: ProviderErrorWire::from(&err),
                        };
                        if let Ok(bytes) = serde_json::to_vec(&chunk) {
                            let _ = stream.emit_bytes(&bytes);
                        }
                        return CResult::ok_json("{}");
                    }
                };
                while let Some(item) = next_provider_stream_event(&mut provider_stream).await {
                    let chunk = match item {
                        Ok(event) => ProviderStreamChunkWire::Event { event },
                        Err(err) => ProviderStreamChunkWire::Error {
                            error: ProviderErrorWire::from(&err),
                        },
                    };
                    if let Ok(bytes) = serde_json::to_vec(&chunk)
                        && !stream.emit_bytes(&bytes)
                    {
                        break;
                    }
                }
                CResult::ok_json("{}")
            }
            ProviderInvokeOp::BeforeProviderRequest {
                generation,
                provider_id,
                model_id,
                env,
                payload,
            } => {
                let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
                let ctx = ProviderPluginContext::from_parts(
                    plugin.id(),
                    generation,
                    ProviderId::new(provider_id),
                    ModelId::new(model_id),
                    signal,
                    parts,
                );
                let event = BeforeProviderRequestEvent {
                    payload: json_value_to_raw(&payload),
                };
                match plugin.before_provider_request(ctx, event).await {
                    Ok(Some(raw)) => CResult::ok_json(raw.get().to_string()),
                    Ok(None) => CResult::none(),
                    Err(err) => CResult::error(err.to_string()),
                }
            }
            ProviderInvokeOp::BeforeProviderHeaders {
                generation,
                provider_id,
                model_id,
                env,
                headers,
            } => {
                let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
                let ctx = ProviderPluginContext::from_parts(
                    plugin.id(),
                    generation,
                    ProviderId::new(provider_id),
                    ModelId::new(model_id),
                    signal,
                    parts,
                );
                match plugin
                    .before_provider_headers(ctx, BeforeProviderHeadersEvent { headers })
                    .await
                {
                    Ok(Some(updated)) => ok_json(&updated),
                    Ok(None) => CResult::none(),
                    Err(err) => CResult::error(err.to_string()),
                }
            }
            ProviderInvokeOp::AfterProviderResponse {
                generation,
                provider_id,
                model_id,
                env,
                status,
                headers,
            } => {
                let (parts, _) = guest_context_parts(bridge, map_to_env(&env));
                let ctx = ProviderPluginContext::from_parts(
                    plugin.id(),
                    generation,
                    ProviderId::new(provider_id),
                    ModelId::new(model_id),
                    signal,
                    parts,
                );
                match plugin
                    .after_provider_response(ctx, AfterProviderResponseEvent { status, headers })
                    .await
                {
                    Ok(()) => CResult::ok_json("{}"),
                    Err(err) => CResult::error(err.to_string()),
                }
            }
        }
    }
}

#[cfg(feature = "provider-abi")]
pub use provider_guest::provider_vtable;

// ---- ChannelPlugin guest vtable ----

#[cfg(feature = "channel-abi")]
mod channel_guest {
    use super::*;
    use crate::native::wire::{ChannelDescribeWire, ChannelInvokeOp, InboxAdmitErrorWire};
    use pi_channel_sdk::{
        ChannelDeliveryError, ChannelLogLevel, ChannelLogSink, ChannelPlugin,
        ChannelRuntimeContext, InboundEnvelope, InboxAdmitError, InboxReceipt, InboxSink,
    };

    struct GuestChannelInstance {
        plugin: std::sync::RwLock<Arc<dyn ChannelPlugin>>,
        describe_cache: ChannelDescribeWire,
    }

    struct GuestInboxSink {
        bridge: HostBridge,
    }

    #[pi_plugin::prelude::async_trait]
    impl InboxSink for GuestInboxSink {
        async fn admit(&self, envelope: InboundEnvelope) -> Result<InboxReceipt, InboxAdmitError> {
            let res = self
                .bridge
                .call_async(&HostCallAsyncOp::ChannelAdmit {
                    envelope: Box::new(envelope),
                })
                .await
                .map_err(|e| InboxAdmitError::Storage(e.to_string()))?;
            if res.status == C_RESULT_OK {
                let text = res
                    .payload_str()
                    .map_err(|e| InboxAdmitError::Storage(e.to_string()))?;
                serde_json::from_str(text).map_err(|e| InboxAdmitError::Storage(e.to_string()))
            } else if let Ok(text) = res.payload_str()
                && let Ok(wire) = serde_json::from_str::<InboxAdmitErrorWire>(text)
            {
                Err(wire.into())
            } else {
                Err(InboxAdmitError::Storage(
                    res.payload_str()
                        .unwrap_or("channel admit failed")
                        .to_string(),
                ))
            }
        }
    }

    struct GuestChannelLogSink {
        bridge: HostBridge,
    }

    impl ChannelLogSink for GuestChannelLogSink {
        fn log(&self, level: ChannelLogLevel, component: &str, message: &str) {
            let _ = self.bridge.call_sync(&HostCallSyncOp::ChannelLog {
                level,
                component: component.to_string(),
                message: message.to_string(),
            });
        }
    }

    pub const fn channel_vtable<P, const HAS_FACTORY: bool>(
        id: &'static str,
        version: &'static str,
    ) -> PluginVTableV1
    where
        P: ChannelPlugin + 'static,
        P::Options: schemars::JsonSchema,
    {
        PluginVTableV1 {
            struct_size: std::mem::size_of::<PluginVTableV1>(),
            abi_version: PI_C_ABI_VERSION_V1,
            kind: PluginKindV1::Channel as u32,
            id: CSlice::from_static(id.as_bytes()),
            version: CSlice::from_static(version.as_bytes()),
            hook_mask: 0,
            options_schema: Some(channel_options_schema_ffi::<P, HAS_FACTORY>),
            create: channel_create_ffi::<P, HAS_FACTORY>,
            destroy: channel_destroy_ffi,
            describe: channel_describe_ffi,
            invoke_async: channel_invoke_async_ffi,
            invoke_sync: Some(channel_invoke_sync_ffi),
        }
    }

    unsafe extern "C" fn channel_options_schema_ffi<P, const HAS_FACTORY: bool>() -> COwnedBuffer
    where
        P: ChannelPlugin + 'static,
        P::Options: schemars::JsonSchema,
    {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if HAS_FACTORY {
                plugin_options_schema::<P::Options>()
            } else {
                empty_plugin_options_schema()
            }
        })) {
            Ok(schema) => COwnedBuffer::from_string(schema),
            Err(_) => COwnedBuffer::empty(),
        }
    }

    unsafe extern "C" fn channel_create_ffi<P, const HAS_FACTORY: bool>(
        prepare_json: CSlice,
        options_json: CSlice,
        host: *const HostVTableV1,
        out_instance: *mut *mut c_void,
    ) -> CResult
    where
        P: ChannelPlugin + 'static,
    {
        if out_instance.is_null() {
            return CResult::error("out_instance pointer is null");
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _enter = guest_runtime().enter();
            if let Err(msg) = validate_host_vtable(host) {
                return CResult::error(msg);
            }
            let (prepare_ctx, options_val) =
                match decode_prepare_and_options(prepare_json, options_json) {
                    Ok(v) => v,
                    Err(err) => return err,
                };
            let typed_opts: P::Options = if HAS_FACTORY {
                match decode_plugin_options(&options_val) {
                    Ok(opts) => opts,
                    Err(err) => return prepare_err_to_cresult(err),
                }
            } else {
                if let Err(err) = ensure_empty_plugin_options(&options_val) {
                    return prepare_err_to_cresult(err);
                }
                match decode_plugin_options(&PluginOptionsValue::Null) {
                    Ok(opts) => opts,
                    Err(err) => return prepare_err_to_cresult(err),
                }
            };
            let plugin = match P::prepare(&prepare_ctx, typed_opts) {
                Ok(Some(plugin)) => Arc::new(plugin) as Arc<dyn ChannelPlugin>,
                Ok(None) => return CResult::none(),
                Err(err) => return prepare_err_to_cresult(err),
            };
            let describe_cache = ChannelDescribeWire {
                id: plugin.id().to_string(),
                channel_id: plugin.channel_id().to_string(),
                capabilities: plugin.capabilities(),
            };
            let boxed = Box::new(GuestChannelInstance {
                plugin: std::sync::RwLock::new(plugin),
                describe_cache,
            });
            unsafe { *out_instance = Box::into_raw(boxed) as *mut c_void };
            CResult::ok_json("{}")
        })) {
            Ok(res) => res,
            Err(payload) => CResult::panic(panic_payload_message(payload)),
        }
    }

    unsafe extern "C" fn channel_destroy_ffi(instance: *mut c_void) {
        if !instance.is_null() {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _enter = guest_runtime().enter();
                let _ = unsafe { Box::from_raw(instance as *mut GuestChannelInstance) };
            }));
        }
    }

    unsafe extern "C" fn channel_describe_ffi(instance: *mut c_void) -> CResult {
        if instance.is_null() {
            return CResult::error("null channel instance");
        }
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let inst = unsafe { &*(instance as *const GuestChannelInstance) };
            ok_json(&inst.describe_cache)
        })) {
            Ok(res) => res,
            Err(payload) => CResult::panic(panic_payload_message(payload)),
        }
    }

    unsafe extern "C" fn channel_invoke_sync_ffi(
        instance: *mut c_void,
        op_json: CSlice,
    ) -> CResult {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if instance.is_null() {
                return CResult::error("null channel instance");
            }
            let op_bytes = unsafe { op_json.as_slice() };
            let op: ChannelInvokeOp = match serde_json::from_slice(op_bytes) {
                Ok(op) => op,
                Err(err) => return CResult::error(format!("invalid channel sync op JSON: {err}")),
            };
            let inst = unsafe { &*(instance as *const GuestChannelInstance) };
            match op {
                ChannelInvokeOp::ChannelSecretValuesToRedact => {
                    let guard = inst
                        .plugin
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    ok_json(&guard.secret_values_to_redact())
                }
                ChannelInvokeOp::ChannelWatchConversations => {
                    let guard = inst
                        .plugin
                        .read()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    ok_json(&guard.watch_conversations())
                }
                ChannelInvokeOp::ChannelMergeWatchConversations { conversations } => {
                    let mut guard = inst
                        .plugin
                        .write()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(plugin_mut) = Arc::get_mut(&mut *guard) {
                        plugin_mut.merge_watch_conversations(&conversations);
                        CResult::ok_json("{}")
                    } else {
                        CResult::error("cannot mutate channel watch conversations while active")
                    }
                }
                _ => CResult::error("unsupported synchronous channel operation"),
            }
        })) {
            Ok(res) => res,
            Err(payload) => CResult::panic(panic_payload_message(payload)),
        }
    }

    unsafe extern "C" fn channel_invoke_async_ffi(
        instance: *mut c_void,
        op_json: CSlice,
        host: *const HostVTableV1,
        signal: CAbortSignal,
        _stream: CStreamSink,
    ) -> FfiFuture<CResult> {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if instance.is_null() {
                return FfiFuture::ready(CResult::error("null channel instance"));
            }
            let op_bytes = unsafe { op_json.as_slice() }.to_vec();
            let raw_host = match validate_host_vtable(host) {
                Ok(h) => h,
                Err(msg) => return FfiFuture::ready(CResult::error(msg)),
            };
            let inst = unsafe { &*(instance as *const GuestChannelInstance) };
            let plugin = Arc::clone(
                &inst
                    .plugin
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            );

            let SpawnedAbortBridge {
                signal: abort_signal,
                slot: abort_slot,
                watcher: abort_watcher,
            } = spawn_abort_bridge(signal);
            let host_slot = Arc::new(Mutex::new(raw_host));
            let bridge = HostBridge {
                slot: Arc::clone(&host_slot),
            };

            let task = GuestFfiTask {
                abort_slot,
                abort_watcher,
                host_slot,
                future: async move {
                    let op: ChannelInvokeOp = match serde_json::from_slice(&op_bytes) {
                        Ok(op) => op,
                        Err(err) => {
                            return CResult::error(format!("invalid channel invoke JSON: {err}"));
                        }
                    };
                    dispatch_channel_op(plugin, bridge, abort_signal, op).await
                },
            };
            FfiFuture::new_catching_panic(task)
        })) {
            Ok(fut) => fut,
            Err(payload) => FfiFuture::ready(CResult::panic(panic_payload_message(payload))),
        }
    }

    fn channel_err_to_cresult(err: ChannelDeliveryError) -> CResult {
        match err {
            ChannelDeliveryError::Aborted => CResult::aborted(),
            other => {
                let json = serde_json::to_string(&other).unwrap_or_else(|_| other.to_string());
                CResult::error(json)
            }
        }
    }

    async fn dispatch_channel_op(
        plugin: Arc<dyn ChannelPlugin>,
        bridge: HostBridge,
        signal: AbortSignal,
        op: ChannelInvokeOp,
    ) -> CResult {
        match op {
            ChannelInvokeOp::ChannelStart {
                plugin_id: _,
                channel_id: _,
                generation,
                env,
            } => {
                let inbox: Arc<dyn InboxSink> = Arc::new(GuestInboxSink {
                    bridge: bridge.clone(),
                });
                let log_sink: Arc<dyn ChannelLogSink> = Arc::new(GuestChannelLogSink { bridge });
                let runtime_ctx = ChannelRuntimeContext::new(inbox)
                    .with_env(map_to_env(&env))
                    .with_generation(generation)
                    .with_log_sink(log_sink);
                match plugin.start(runtime_ctx, signal).await {
                    Ok(()) => CResult::ok_json("{}"),
                    Err(err) => CResult::error(err.to_string()),
                }
            }
            ChannelInvokeOp::ChannelDeliver { item } => match plugin.deliver(item, signal).await {
                Ok(receipt) => ok_json(&receipt),
                Err(err) => channel_err_to_cresult(err),
            },
            ChannelInvokeOp::ChannelUpdateLiveProgress { target, snapshot } => {
                match plugin
                    .update_live_progress(&target, &snapshot, signal)
                    .await
                {
                    Ok(()) => CResult::ok_json("{}"),
                    Err(err) => channel_err_to_cresult(err),
                }
            }
            ChannelInvokeOp::ChannelReadThreadContext { thread, limit } => {
                match plugin.read_thread_context(&thread, limit, signal).await {
                    Ok(messages) => ok_json(&messages),
                    Err(err) => channel_err_to_cresult(err),
                }
            }
            ChannelInvokeOp::ChannelDoctorProbe => {
                let probe = plugin.doctor_probe(signal).await;
                ok_json(&probe)
            }
            ChannelInvokeOp::ChannelSecretValuesToRedact
            | ChannelInvokeOp::ChannelWatchConversations
            | ChannelInvokeOp::ChannelMergeWatchConversations { .. } => {
                CResult::error("synchronous channel operation dispatched asynchronously")
            }
        }
    }
}

#[cfg(feature = "channel-abi")]
pub use channel_guest::channel_vtable;

#[allow(dead_code)]
fn _unused_import_guard(_: PluginId) {}
