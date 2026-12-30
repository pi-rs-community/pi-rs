#![deny(unsafe_op_in_unsafe_fn)]

mod pending_requests;

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use async_trait::async_trait;
use napi::Status;
use napi::bindgen_prelude::{Buffer, FnArgs, Promise};
use napi::threadsafe_function::{ThreadsafeFunction, ThreadsafeFunctionCallMode};
use napi_derive::napi;
use pi_core::ToolUpdate;
use pi_js_plugin::{
    ExtensionContextNotification, ExtensionContextQuery, ExtensionContextRequest,
    JsCallbackDispatcher, JsCallbackError, JsContextHookBatchInvocation, JsContextHookBatchResult,
    JsGenerationManifest, JsGenerationRequest, JsHookBatchInvocation, JsHookBatchResult,
    JsHookSnapshot, JsHostOperation, JsInvocation, JsPluginHost, JsProjectTrustOutcome,
    JsProjectTrustRequest, JsProviderStreamSink, JsStreamHookBatchInvocation, PluginContextHandle,
    execute_context_notification, execute_context_query, execute_context_request,
    try_execute_sync_context_notification,
};
use pi_plugin::ToolUpdateSink;
use serde_json::Value;

#[derive(serde::Deserialize)]
struct HookSnapshotResponse {
    callbacks: Vec<JsHookSnapshot>,
}

struct GenerationHookAtomics {
    active_hook_mask: AtomicU64,
    hook_revision: AtomicU64,
}

impl GenerationHookAtomics {
    fn new(active_hook_mask: u64, hook_revision: u64) -> Self {
        Self {
            active_hook_mask: AtomicU64::new(active_hook_mask),
            hook_revision: AtomicU64::new(hook_revision.max(1)),
        }
    }
}

type SharedHookStates = Arc<RwLock<HashMap<String, Arc<GenerationHookAtomics>>>>;

/// Synchronous atomic bridge allowing JS `GenerationHookRegistry` to update a
/// generation's active hook bitmask and revision in Rust without an async NAPI
/// round-trip.
#[napi]
pub struct NativeHookBridge {
    hook_states: SharedHookStates,
}

#[napi]
impl NativeHookBridge {
    #[napi]
    pub fn update_generation_hooks(
        &self,
        generation_id: String,
        active_hook_mask: f64,
        hook_revision: f64,
    ) {
        const MAX_SAFE_JS_INTEGER_F64: f64 = ((1_u64 << 53) - 1) as f64;
        let mask = if active_hook_mask.is_finite()
            && (0.0..=MAX_SAFE_JS_INTEGER_F64).contains(&active_hook_mask)
            && active_hook_mask.fract() == 0.0
        {
            active_hook_mask as u64
        } else {
            u64::MAX
        };
        let revision = if hook_revision.is_finite()
            && (1.0..=MAX_SAFE_JS_INTEGER_F64).contains(&hook_revision)
            && hook_revision.fract() == 0.0
        {
            hook_revision as u64
        } else {
            1
        };
        if let Some(entry) = self
            .hook_states
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&generation_id)
        {
            entry.active_hook_mask.store(mask, Ordering::Release);
            entry.hook_revision.store(revision, Ordering::Release);
            return;
        }
        self.hook_states
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(
                generation_id,
                Arc::new(GenerationHookAtomics::new(mask, revision)),
            );
    }
}

// A weak TSFN lets Node exit after `runPi()` resolves. The pending `runPi`
// promise itself keeps the process alive while Rust still needs callbacks.
type DispatchArguments = FnArgs<(String, Option<NativeExtensionContext>, NativeHookBridge)>;
type DispatchFunction =
    ThreadsafeFunction<DispatchArguments, Promise<String>, DispatchArguments, Status, false, true>;

/// Generation-scoped native capability injected into a JavaScript callback.
/// A successful session-replacement request explicitly advances this object
/// to the replacement generation. It is intentionally not constructible from
/// JavaScript.
#[napi]
pub struct NativeExtensionContext {
    handle: RwLock<PluginContextHandle>,
    updates: Option<ToolUpdateSink>,
    bash_output: Option<pi_plugin::BashOutputSink>,
    provider_stream: Option<JsProviderStreamSink>,
    pending_requests: pending_requests::PendingRequests,
}

impl NativeExtensionContext {
    fn current_handle(&self) -> PluginContextHandle {
        self.handle
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn replace_handle(&self, handle: PluginContextHandle) {
        *self
            .handle
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = handle;
    }
}

#[napi]
impl NativeExtensionContext {
    #[napi]
    pub fn query(&self, operation: String) -> napi::Result<String> {
        let operation = decode_context_operation::<ExtensionContextQuery>(&operation, "query")?;
        let result =
            execute_context_query(&self.current_handle(), operation).map_err(context_error)?;
        encode_context_result(result)
    }

    #[napi]
    pub fn notify(&self, operation: String) -> napi::Result<()> {
        let operation =
            decode_context_operation::<ExtensionContextNotification>(&operation, "notification")?;
        let handle = self.current_handle();
        let Some(operation) =
            try_execute_sync_context_notification(&handle, operation).map_err(context_error)?
        else {
            return Ok(());
        };
        napi::bindgen_prelude::block_on(execute_context_notification(&handle, operation))
            .map_err(context_error)
    }

    #[napi]
    pub fn prepare_request(&self) -> napi::Result<String> {
        self.pending_requests
            .prepare()
            .map_err(|message| napi::Error::new(Status::GenericFailure, message))
    }

    #[napi]
    pub fn cancel_request(&self, request_id: String) {
        self.pending_requests.cancel(&request_id);
    }

    #[napi]
    pub async fn request(
        &self,
        operation: String,
        request_id: Option<String>,
    ) -> napi::Result<String> {
        let operation = decode_context_operation::<ExtensionContextRequest>(&operation, "request")?;
        let handle = self.current_handle();
        let request = execute_context_request(&handle, operation);
        let result = if let Some(id) = request_id {
            let Some(mut lease) = self.pending_requests.take(&id) else {
                return Ok("null".into());
            };
            tokio::select! {
                biased;
                () = lease.cancelled() => return Ok("null".into()),
                result = request => result,
            }
        } else {
            request.await
        }
        .map_err(context_error)?;
        if let Some(replacement) = result.replacement {
            self.replace_handle(replacement);
        }
        encode_context_result(result.value)
    }

    #[napi]
    pub fn bash_data(&self, data: Buffer) -> napi::Result<()> {
        self.current_handle()
            .access_for_adapter()
            .map_err(context_error)?;
        let output = self.bash_output.as_ref().ok_or_else(|| {
            napi::Error::new(
                Status::GenericFailure,
                "shell output is unavailable for this callback".to_string(),
            )
        })?;
        output(data.to_vec());
        Ok(())
    }

    #[napi]
    pub fn update(&self, result: String) -> napi::Result<()> {
        let update = serde_json::from_str::<ToolUpdate>(&result).map_err(|error| {
            napi::Error::new(
                Status::InvalidArg,
                format!("invalid JavaScript tool update: {error}"),
            )
        })?;
        let updates = self.updates.as_ref().ok_or_else(|| {
            napi::Error::new(
                Status::GenericFailure,
                "tool updates are unavailable for this callback".to_string(),
            )
        })?;
        updates.send(update).map_err(|_| {
            napi::Error::new(
                Status::GenericFailure,
                "tool update receiver is closed".to_string(),
            )
        })
    }

    #[napi]
    pub fn provider_stream_event(&self, raw_event: String) -> napi::Result<()> {
        let event = serde_json::from_str::<pi_core::StreamEvent>(&raw_event).map_err(|error| {
            napi::Error::new(
                Status::InvalidArg,
                format!("invalid JavaScript provider stream event: {error}"),
            )
        })?;
        let sink = self.provider_stream.as_ref().ok_or_else(|| {
            napi::Error::new(
                Status::GenericFailure,
                "provider stream sink is unavailable for this callback".to_string(),
            )
        })?;
        sink(Ok(event));
        Ok(())
    }

    #[napi]
    pub fn provider_stream_error(&self, message: String) -> napi::Result<()> {
        let sink = self.provider_stream.as_ref().ok_or_else(|| {
            napi::Error::new(
                Status::GenericFailure,
                "provider stream sink is unavailable for this callback".to_string(),
            )
        })?;
        sink(Err(pi_plugin::ProviderError::Failure(message)));
        Ok(())
    }
}

fn decode_context_operation<T: serde::de::DeserializeOwned>(
    operation: &str,
    kind: &str,
) -> napi::Result<T> {
    serde_json::from_str(operation).map_err(|error| {
        napi::Error::new(
            Status::InvalidArg,
            format!("invalid JavaScript extension context {kind}: {error}"),
        )
    })
}

fn encode_context_result(result: Value) -> napi::Result<String> {
    serde_json::to_string(&result).map_err(|error| {
        napi::Error::new(
            Status::GenericFailure,
            format!("cannot encode JavaScript extension context result: {error}"),
        )
    })
}

fn context_error(error: pi_js_plugin::PluginContextError) -> napi::Error {
    use pi_js_plugin::PluginContextError;

    let message = match error {
        PluginContextError::Retired => "extension context has retired".to_string(),
        PluginContextError::Unbound => "extension context is not bound to a session".to_string(),
        PluginContextError::CommandOnly(operation) => {
            format!("{operation} is only available in an extension command context")
        }
        PluginContextError::Unavailable(message) => {
            format!("extension context capability is unavailable: {message}")
        }
        PluginContextError::Invalid(message) => {
            format!("invalid extension context operation: {message}")
        }
        PluginContextError::Failed(message) => {
            format!("extension context operation failed: {message}")
        }
    };
    napi::Error::new(Status::GenericFailure, message)
}

#[async_trait]
trait JsHostTransport: Clone + Send + Sync + 'static {
    async fn call_operation(
        &self,
        operation: String,
        context: Option<NativeExtensionContext>,
        bridge: NativeHookBridge,
    ) -> Result<String, JsCallbackError>;

    fn notify_operation(&self, operation: String, bridge: NativeHookBridge);
}

#[async_trait]
impl JsHostTransport for Arc<DispatchFunction> {
    async fn call_operation(
        &self,
        operation: String,
        context: Option<NativeExtensionContext>,
        bridge: NativeHookBridge,
    ) -> Result<String, JsCallbackError> {
        let promise = self
            .call_async(FnArgs::from((operation, context, bridge)))
            .await
            .map_err(napi_callback_error)?;
        promise.await.map_err(napi_callback_error)
    }

    fn notify_operation(&self, operation: String, bridge: NativeHookBridge) {
        let _ = self.call(
            FnArgs::from((operation, None, bridge)),
            ThreadsafeFunctionCallMode::NonBlocking,
        );
    }
}

type SharedInFlightRetirements =
    Arc<Mutex<HashMap<String, tokio::sync::watch::Receiver<Option<Result<(), String>>>>>>;

const MAX_RETAINED_RETIREMENT_ERRORS: usize = 64;

struct NativePiHost<T: JsHostTransport = Arc<DispatchFunction>> {
    dispatch: T,
    generations: Mutex<BTreeSet<String>>,
    in_flight_retirements: SharedInFlightRetirements,
    hook_states: SharedHookStates,
}

impl<T: JsHostTransport> NativePiHost<T> {
    fn new(dispatch: T) -> Self {
        Self {
            dispatch,
            generations: Mutex::new(BTreeSet::new()),
            in_flight_retirements: Arc::new(Mutex::new(HashMap::new())),
            hook_states: Arc::new(RwLock::new(HashMap::new())),
        }
    }
    fn hook_bridge(&self) -> NativeHookBridge {
        NativeHookBridge {
            hook_states: Arc::clone(&self.hook_states),
        }
    }
    fn encode(&self, operation: &JsHostOperation) -> Result<String, JsCallbackError> {
        match operation {
            JsHostOperation::InvokeContextHookBatch { invocation } => {
                let estimated = invocation
                    .messages
                    .len()
                    .saturating_mul(768)
                    .saturating_add(1024);
                let mut buf = Vec::with_capacity(estimated);
                serde_json::to_writer(&mut buf, operation).map_err(|error| {
                    JsCallbackError::new(format!("cannot encode host operation: {error}"))
                })?;
                String::from_utf8(buf).map_err(|error| {
                    JsCallbackError::new(format!("cannot encode host operation: {error}"))
                })
            }
            _ => serde_json::to_string(operation).map_err(|error| {
                JsCallbackError::new(format!("cannot encode host operation: {error}"))
            }),
        }
    }

    async fn request_raw_with_channels(
        &self,
        operation: JsHostOperation,
        context: Option<PluginContextHandle>,
        updates: Option<ToolUpdateSink>,
        bash_output: Option<pi_plugin::BashOutputSink>,
        provider_stream: Option<JsProviderStreamSink>,
    ) -> Result<String, JsCallbackError> {
        let operation = self.encode(&operation)?;
        let native_ctx = context.map(|handle| NativeExtensionContext {
            handle: RwLock::new(handle),
            updates,
            bash_output,
            provider_stream,
            pending_requests: Default::default(),
        });
        self.dispatch
            .call_operation(operation, native_ctx, self.hook_bridge())
            .await
    }

    async fn request_typed<TOut: serde::de::DeserializeOwned>(
        &self,
        operation: JsHostOperation,
        context: Option<PluginContextHandle>,
        error_kind: &str,
    ) -> Result<TOut, JsCallbackError> {
        let response = self
            .request_raw_with_channels(operation, context, None, None, None)
            .await?;
        serde_json::from_str(&response).map_err(|error| {
            JsCallbackError::new(format!(
                "JavaScript host returned an invalid {error_kind}: {error}"
            ))
        })
    }

    async fn request(
        &self,
        operation: JsHostOperation,
        context: Option<PluginContextHandle>,
        updates: Option<ToolUpdateSink>,
    ) -> Result<Value, JsCallbackError> {
        self.request_with_channels(operation, context, updates, None, None)
            .await
    }

    async fn request_with_channels(
        &self,
        operation: JsHostOperation,
        context: Option<PluginContextHandle>,
        updates: Option<ToolUpdateSink>,
        bash_output: Option<pi_plugin::BashOutputSink>,
        provider_stream: Option<JsProviderStreamSink>,
    ) -> Result<Value, JsCallbackError> {
        let response = self
            .request_raw_with_channels(operation, context, updates, bash_output, provider_stream)
            .await?;
        serde_json::from_str(&response).map_err(|error| {
            JsCallbackError::new(format!("JavaScript host returned invalid JSON: {error}"))
        })
    }

    fn notify(&self, operation: JsHostOperation) {
        let Ok(operation) = self.encode(&operation) else {
            return;
        };
        self.dispatch
            .notify_operation(operation, self.hook_bridge());
    }

    #[cfg(test)]
    fn tracked_generation_count(&self) -> usize {
        let live = self
            .generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        let retiring = self
            .in_flight_retirements
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len();
        live + retiring
    }

    async fn flush_retirements(&self) -> Result<(), JsCallbackError> {
        let generation_ids = {
            let mut generations = self
                .generations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *generations)
        };
        let mut first_error: Option<JsCallbackError> = None;
        for generation_id in generation_ids {
            self.hook_states
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&generation_id);
            if let Err(err) = self
                .request(
                    JsHostOperation::RetireGeneration { generation_id },
                    None,
                    None,
                )
                .await
                && first_error.is_none()
            {
                first_error = Some(err);
            }
        }

        let mut waiters: Vec<tokio::sync::watch::Receiver<Option<Result<(), String>>>> = self
            .in_flight_retirements
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .drain()
            .map(|(_, rx)| rx)
            .collect();
        for rx in &mut waiters {
            loop {
                if let Some(outcome) = rx.borrow_and_update().clone() {
                    if let Err(msg) = outcome
                        && first_error.is_none()
                    {
                        first_error = Some(JsCallbackError::new(msg));
                    }
                    break;
                }
                if rx.changed().await.is_err() {
                    break;
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

fn napi_callback_error(error: napi::Error) -> JsCallbackError {
    JsCallbackError::new(error.to_string())
}

#[async_trait]
impl<T: JsHostTransport> JsCallbackDispatcher for NativePiHost<T> {
    fn active_hook_mask(&self, generation_id: &str) -> Option<u64> {
        self.hook_states
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(generation_id)
            .map(|state| state.active_hook_mask.load(Ordering::Acquire))
    }

    fn hook_revision(&self, generation_id: &str) -> u64 {
        self.hook_states
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(generation_id)
            .map_or(0, |state| state.hook_revision.load(Ordering::Acquire))
    }

    async fn snapshot_hooks(
        &self,
        generation_id: &str,
        hook: &str,
    ) -> Result<Option<Vec<JsHookSnapshot>>, JsCallbackError> {
        let response: HookSnapshotResponse = self
            .request_typed(
                JsHostOperation::SnapshotHooks {
                    generation_id: generation_id.to_string(),
                    hook: hook.to_string(),
                },
                None,
                "hook snapshot",
            )
            .await?;
        Ok(Some(response.callbacks))
    }

    async fn invoke(
        &self,
        invocation: JsInvocation,
        context: PluginContextHandle,
    ) -> Result<Value, JsCallbackError> {
        self.request(JsHostOperation::Invoke { invocation }, Some(context), None)
            .await
    }

    async fn invoke_with_tool_updates(
        &self,
        invocation: JsInvocation,
        context: PluginContextHandle,
        updates: ToolUpdateSink,
    ) -> Result<Value, JsCallbackError> {
        self.request(
            JsHostOperation::Invoke { invocation },
            Some(context),
            Some(updates),
        )
        .await
    }

    async fn invoke_with_bash_output(
        &self,
        invocation: JsInvocation,
        context: PluginContextHandle,
        output: pi_plugin::BashOutputSink,
    ) -> Result<Value, JsCallbackError> {
        self.request_with_channels(
            JsHostOperation::Invoke { invocation },
            Some(context),
            None,
            Some(output),
            None,
        )
        .await
    }

    async fn invoke_provider_stream(
        &self,
        invocation: JsInvocation,
        context: PluginContextHandle,
        sink: JsProviderStreamSink,
    ) -> Result<Value, JsCallbackError> {
        self.request_with_channels(
            JsHostOperation::Invoke { invocation },
            Some(context),
            None,
            None,
            Some(sink),
        )
        .await
    }

    async fn invoke_hook_batch(
        &self,
        invocation: JsHookBatchInvocation,
        context: PluginContextHandle,
    ) -> Result<JsHookBatchResult, JsCallbackError> {
        self.request_typed(
            JsHostOperation::InvokeHookBatch { invocation },
            Some(context),
            "hook batch result",
        )
        .await
    }

    async fn invoke_context_hook_batch(
        &self,
        invocation: JsContextHookBatchInvocation,
        context: PluginContextHandle,
    ) -> Result<JsContextHookBatchResult, JsCallbackError> {
        self.request_typed(
            JsHostOperation::InvokeContextHookBatch { invocation },
            Some(context),
            "context hook batch result",
        )
        .await
    }

    async fn invoke_stream_hook_batch(
        &self,
        invocation: JsStreamHookBatchInvocation,
        context: PluginContextHandle,
    ) -> Result<JsHookBatchResult, JsCallbackError> {
        self.request_typed(
            JsHostOperation::InvokeStreamHookBatch { invocation },
            Some(context),
            "stream hook batch result",
        )
        .await
    }

    fn cancel(&self, invocation_id: &str) {
        self.notify(JsHostOperation::Cancel {
            invocation_id: invocation_id.to_string(),
        });
    }

    fn release_stream(&self, generation_id: &str, stream_id: &str) {
        self.notify(JsHostOperation::ReleaseStream {
            generation_id: generation_id.to_string(),
            stream_id: stream_id.to_string(),
        });
    }

    fn retire_generation(&self, generation_id: &str) {
        self.hook_states
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(generation_id);
        self.generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(generation_id);

        let op = JsHostOperation::RetireGeneration {
            generation_id: generation_id.to_string(),
        };
        let Ok(encoded) = self.encode(&op) else {
            return;
        };
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let (tx, rx) = tokio::sync::watch::channel(None);
            {
                let mut retiring = self
                    .in_flight_retirements
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if retiring.len() >= MAX_RETAINED_RETIREMENT_ERRORS {
                    retiring.retain(|_, existing| existing.borrow().is_none());
                }
                retiring.insert(generation_id.to_string(), rx);
            }
            let dispatch = self.dispatch.clone();
            let bridge = self.hook_bridge();
            let retiring_map = Arc::clone(&self.in_flight_retirements);
            let gen_id = generation_id.to_string();
            handle.spawn(async move {
                let res = dispatch
                    .call_operation(encoded, None, bridge)
                    .await
                    .and_then(|raw| {
                        serde_json::from_str::<Value>(&raw)
                            .map(|_| ())
                            .map_err(|e| {
                                JsCallbackError::new(format!(
                                    "JavaScript host returned invalid JSON: {e}"
                                ))
                            })
                    });
                match res {
                    Ok(()) => {
                        retiring_map
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner)
                            .remove(&gen_id);
                        let _ = tx.send(Some(Ok(())));
                    }
                    Err(err) => {
                        let _ = tx.send(Some(Err(err.to_string())));
                    }
                }
            });
        } else {
            self.dispatch.notify_operation(encoded, self.hook_bridge());
        }
    }
}

#[async_trait]
impl<T: JsHostTransport> JsPluginHost for NativePiHost<T> {
    async fn prepare_generation(
        &self,
        request: JsGenerationRequest,
    ) -> Result<JsGenerationManifest, JsCallbackError> {
        let manifest: JsGenerationManifest = self
            .request_typed(
                JsHostOperation::PrepareGeneration { request },
                None,
                "manifest",
            )
            .await?;
        if let Some(mask) = manifest.active_hook_mask {
            self.hook_states
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .entry(manifest.generation_id.clone())
                .or_insert_with(|| Arc::new(GenerationHookAtomics::new(mask, 1)));
        }
        self.generations
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(manifest.generation_id.clone());
        Ok(manifest)
    }

    async fn evaluate_project_trust(
        &self,
        request: JsProjectTrustRequest,
    ) -> Result<JsProjectTrustOutcome, JsCallbackError> {
        self.request_typed(
            JsHostOperation::EvaluateProjectTrust { request },
            None,
            "project trust outcome",
        )
        .await
    }
}

struct ScrubbedApiKeyOverrideGuard(Option<String>);

impl Drop for ScrubbedApiKeyOverrideGuard {
    fn drop(&mut self) {
        pi_cli::set_scrubbed_api_key_override(self.0.take());
    }
}

/// Populates or clears the scrubbed `PI_API_KEY_OVERRIDE` slot in `pi_cli` after the
/// single-threaded JS host removes `process.env.PI_API_KEY_OVERRIDE` prior to loading NAPI.
#[napi]
pub fn set_scrubbed_api_key_override(api_key_override: Option<String>) {
    pi_cli::set_scrubbed_api_key_override(api_key_override);
}

/// Starts the Rust CLI/TUI while Node owns JavaScript extension loading and
/// callback execution. `arguments` matches `process.argv.slice(2)`.
#[napi]
pub async fn run_pi(
    arguments: Vec<String>,
    dispatch: DispatchFunction,
    api_key_override: Option<String>,
) -> napi::Result<i32> {
    dotenvy::dotenv().ok();
    let _api_key_override_guard = api_key_override.map(|override_key| {
        ScrubbedApiKeyOverrideGuard(pi_cli::replace_scrubbed_api_key_override(Some(
            override_key,
        )))
    });
    let host = native_host(dispatch);
    // Match the 8 MiB main-thread stack used by the standalone binary so deeply
    // nested debug async futures (such as print-mode turns) cannot overflow
    // napi's default 2 MiB Tokio worker thread stack.
    let handle = tokio::runtime::Handle::current();
    let (tx, rx) = tokio::sync::oneshot::channel();
    let run_host = host.clone();
    std::thread::Builder::new()
        .name("pi-napi-cli".into())
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
            let result = handle.block_on(Box::pin(pi_cli::run_with_js_host_and_exit_code(
                arguments, run_host,
            )));
            let _ = tx.send(result);
        })
        .map_err(|error| {
            napi::Error::new(
                Status::GenericFailure,
                format!("failed to spawn CLI thread: {error}"),
            )
        })?;
    let result = rx.await.map_err(|_| {
        napi::Error::new(
            Status::GenericFailure,
            "CLI execution thread terminated unexpectedly",
        )
    })?;
    finish_native_run(result, host.flush_retirements().await)
}

/// Delegates a compat coding tool call (`read`, `write`, `edit`, `bash`, `powershell`, `grep`,
/// `find`, `ls`) directly to Rust `pi-coding-tools` so `packages/pi` avoids duplicating tool logic.
#[napi]
pub async fn execute_coding_tool(
    cwd: String,
    tool_name: String,
    input_json: String,
) -> napi::Result<String> {
    pi_cli::execute_compat_tool(std::path::Path::new(&cwd), &tool_name, &input_json)
        .await
        .map_err(|message| napi::Error::new(Status::GenericFailure, message))
}

fn finish_native_run<T>(
    result: Result<T, String>,
    cleanup: Result<(), JsCallbackError>,
) -> napi::Result<T> {
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(message), Ok(())) => Err(napi::Error::new(Status::GenericFailure, message)),
        (Ok(_), Err(error)) => Err(napi::Error::new(Status::GenericFailure, error.to_string())),
        (Err(message), Err(error)) => Err(napi::Error::new(
            Status::GenericFailure,
            format!("{message}; JavaScript generation cleanup failed: {error}"),
        )),
    }
}

fn native_host(dispatch: DispatchFunction) -> Arc<NativePiHost> {
    Arc::new(NativePiHost::new(Arc::new(dispatch)))
}

/// Pure C entrypoint invoked directly by the ~50 KB thin native `pi` launcher (`apps/pi-launcher`)
/// so single-session non-JS runs never boot Node while sharing the single compiled Rust core library.
///
/// # Safety
/// `argv` must be either null (when `argc <= 0`) or point to `argc` valid NUL-terminated C strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pi_rs_native_main(
    argc: std::ffi::c_int,
    argv: *const *const std::ffi::c_char,
) -> std::ffi::c_int {
    let outcome = std::panic::catch_unwind(|| {
        dotenvy::dotenv().ok();
        // SAFETY: `pi_rs_native_main` runs on the main thread before building the
        // multi-threaded Tokio runtime or spawning any background worker threads.
        unsafe {
            pi_cli::scrub_api_key_override_env();
        }
        let mut arguments = Vec::new();
        if argc > 1 && !argv.is_null() {
            for index in 1..argc {
                // SAFETY: Caller guarantees `argv[index]` is in-bounds and NUL-terminated.
                let ptr = unsafe { *argv.offset(index as isize) };
                if !ptr.is_null() {
                    // SAFETY: `ptr` is a valid NUL-terminated C string.
                    let text = unsafe { std::ffi::CStr::from_ptr(ptr) }
                        .to_string_lossy()
                        .into_owned();
                    arguments.push(text);
                }
            }
        }
        let runtime = match tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .thread_stack_size(8 * 1024 * 1024)
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                eprintln!("pi: failed to initialize Tokio runtime: {err}");
                return 1;
            }
        };
        let handle = runtime.handle().clone();
        // Run root CLI future on an 8 MiB stack thread matching standalone `pi` and `run_pi`.
        let join = std::thread::Builder::new()
            .name("pi-native-main".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || {
                handle.block_on(Box::pin(pi_cli::run_from_args_with_exit_code(arguments)))
            });
        let result = match join {
            Ok(handle) => match handle.join() {
                Ok(res) => res,
                Err(_) => {
                    eprintln!("pi: native CLI thread panicked");
                    return 1;
                }
            },
            Err(err) => {
                eprintln!("pi: failed to spawn native CLI thread: {err}");
                return 1;
            }
        };
        match result {
            Ok(code) => code,
            Err(err) => {
                eprintln!("pi: {err}");
                1
            }
        }
    });
    match outcome {
        Ok(code) => code,
        Err(_) => {
            eprintln!("pi: fatal internal panic");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;

    #[test]
    fn pi_rs_native_main_scrubs_api_key_override_from_process_environment() {
        const CHILD_SENTINEL: &str = "PI_NAPI_SCRUB_TEST_CHILD";
        if std::env::var_os(CHILD_SENTINEL).is_some() {
            let arg0 = CString::new("pi").unwrap();
            let arg1 = CString::new("--version").unwrap();
            let argv = [arg0.as_ptr(), arg1.as_ptr()];
            let code = unsafe { super::pi_rs_native_main(2, argv.as_ptr()) };
            assert_eq!(code, 0);
            assert!(
                std::env::var_os(pi_cli::PI_API_KEY_OVERRIDE_ENV).is_none(),
                "pi_rs_native_main must remove PI_API_KEY_OVERRIDE from OS environment"
            );
            return;
        }

        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact")
            .arg("tests::pi_rs_native_main_scrubs_api_key_override_from_process_environment")
            .arg("--nocapture")
            .env(CHILD_SENTINEL, "1")
            .env(pi_cli::PI_API_KEY_OVERRIDE_ENV, "sk-native-main-secret")
            .output()
            .expect("spawn child test");
        assert!(
            output.status.success(),
            "child test failed: stdout={}, stderr={}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test]
    async fn retire_generation_removes_acknowledged_generations_across_50_cycles() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU64, Ordering};

        use pi_js_plugin::{
            JsCallbackDispatcher, JsCallbackError, JsGenerationRequest, JsPluginHost,
        };
        use serde_json::json;

        struct MockJsTransport {
            counter: AtomicU64,
        }

        #[async_trait::async_trait]
        impl super::JsHostTransport for Arc<MockJsTransport> {
            async fn call_operation(
                &self,
                operation: String,
                _context: Option<super::NativeExtensionContext>,
                _bridge: super::NativeHookBridge,
            ) -> Result<String, JsCallbackError> {
                let value: serde_json::Value = serde_json::from_str(&operation).unwrap();
                match value["type"].as_str() {
                    Some("prepareGeneration") => {
                        let id = format!("js-{}", self.counter.fetch_add(1, Ordering::SeqCst) + 1);
                        Ok(json!({
                            "generationId": id,
                            "plugins": [],
                            "diagnostics": [],
                            "activeHookMask": 0
                        })
                        .to_string())
                    }
                    Some("retireGeneration") => Ok("null".to_string()),
                    other => panic!("unexpected operation: {other:?}"),
                }
            }

            fn notify_operation(&self, _operation: String, _bridge: super::NativeHookBridge) {}
        }

        let transport = Arc::new(MockJsTransport {
            counter: AtomicU64::new(0),
        });
        let host = super::NativePiHost::new(transport);

        let req: JsGenerationRequest = serde_json::from_value(json!({
            "projectTrusted": false,
            "agentDir": "/tmp",
            "mode": "print",
            "cwd": "/tmp"
        }))
        .unwrap();
        for _ in 0..50 {
            let manifest = host.prepare_generation(req.clone()).await.unwrap();
            host.retire_generation(&manifest.generation_id);
        }

        for _ in 0..50 {
            if host.tracked_generation_count() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert_eq!(
            host.tracked_generation_count(),
            0,
            "acknowledged retired generations must be removed immediately instead of accumulating"
        );
    }

    #[tokio::test]
    async fn update_generation_hooks_clamps_invalid_or_unsafe_float_masks_and_retire_clears_state()
    {
        use std::sync::Arc;

        use pi_js_plugin::{
            JsCallbackDispatcher, JsCallbackError, JsGenerationRequest, JsPluginHost,
        };
        use serde_json::json;

        struct NoopTransport;

        #[async_trait::async_trait]
        impl super::JsHostTransport for Arc<NoopTransport> {
            async fn call_operation(
                &self,
                operation: String,
                _context: Option<super::NativeExtensionContext>,
                _bridge: super::NativeHookBridge,
            ) -> Result<String, JsCallbackError> {
                let value: serde_json::Value = serde_json::from_str(&operation).unwrap();
                match value["type"].as_str() {
                    Some("prepareGeneration") => Ok(json!({
                        "generationId": "js-mask-1",
                        "plugins": [],
                        "diagnostics": [],
                        "activeHookMask": 0
                    })
                    .to_string()),
                    Some("retireGeneration") => Ok("null".to_string()),
                    other => panic!("unexpected operation: {other:?}"),
                }
            }

            fn notify_operation(&self, _operation: String, _bridge: super::NativeHookBridge) {}
        }

        let host = super::NativePiHost::new(Arc::new(NoopTransport));
        let req: JsGenerationRequest = serde_json::from_value(json!({
            "projectTrusted": false,
            "agentDir": "/tmp",
            "mode": "print",
            "cwd": "/tmp"
        }))
        .unwrap();
        let manifest = host.prepare_generation(req).await.unwrap();
        assert_eq!(host.tracked_generation_count(), 1);

        let bridge = host.hook_bridge();
        const MAX_SAFE_INTEGER: u64 = (1_u64 << 53) - 1;

        bridge.update_generation_hooks(manifest.generation_id.clone(), 0.0, 2.0);
        assert_eq!(host.active_hook_mask(&manifest.generation_id), Some(0));
        assert_eq!(host.hook_revision(&manifest.generation_id), 2);

        bridge.update_generation_hooks(
            manifest.generation_id.clone(),
            MAX_SAFE_INTEGER as f64,
            MAX_SAFE_INTEGER as f64,
        );
        assert_eq!(
            host.active_hook_mask(&manifest.generation_id),
            Some(MAX_SAFE_INTEGER)
        );
        assert_eq!(
            host.hook_revision(&manifest.generation_id),
            MAX_SAFE_INTEGER
        );

        // Edge cases: NaN, negative, infinity, > 2^53 - 1 (precision loss), and fractional masks
        // must conservatively fall back to u64::MAX so no registered hook bit is silently skipped.
        for unsafe_mask in [
            f64::NAN,
            -1.0,
            f64::INFINITY,
            f64::NEG_INFINITY,
            9_007_199_254_740_992.0, // 2^53
            3.5,
        ] {
            bridge.update_generation_hooks(manifest.generation_id.clone(), unsafe_mask, -5.0);
            assert_eq!(
                host.active_hook_mask(&manifest.generation_id),
                Some(u64::MAX),
                "mask {unsafe_mask:?} must fall back to u64::MAX"
            );
            assert_eq!(host.hook_revision(&manifest.generation_id), 1);
        }

        // Retiring the generation synchronously drops both `hook_states` and `generations`,
        // and `flush_retirements` completes the async `retireGeneration` handoff cleanly.
        host.retire_generation(&manifest.generation_id);
        assert_eq!(host.active_hook_mask(&manifest.generation_id), None);
        assert_eq!(host.hook_revision(&manifest.generation_id), 0);
        assert!(
            host.generations
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty()
        );
        host.flush_retirements().await.unwrap();
        assert_eq!(host.tracked_generation_count(), 0);
    }
}
