use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use pi_core::AbortSignal;
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tokio::sync::mpsc::UnboundedSender;

use crate::{
    catalog::Catalog,
    djs_engine::{self, CodemodeVm, ReplyValue, VmStep},
    models::ModelOperation,
    output::Output,
    source::Source,
    store::transaction::{CodemodeStore, StoreWrites},
    workers::{self, Reservation, Workers},
};

pub(crate) const MEMORY_LIMIT: usize = 64 * 1024 * 1024;

pub(crate) struct Request {
    pub id: u32,
    pub name: String,
    pub arguments: Value,
    pub raw_arguments: Arc<RawValue>,
    pub arguments_json: Option<String>,
    pub model_operation: Option<ModelOperation>,
    pub discovery: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct DeterministicVmConfig {
    pub seed: u32,
    pub started_at_ms: i64,
}

pub(crate) fn sandbox_fingerprint(models_enabled: bool) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(b"pi-rs-codemode-djs-v1\0");
    hasher.update(djs_engine::engine_build_hash().to_le_bytes());
    hasher.update(b"\0");
    hasher.update(djs_engine::SHIM_SOURCE.as_bytes());
    hasher.update(b"\0");
    hasher.update(env!("CARGO_PKG_VERSION").as_bytes());
    hasher.update(if models_enabled {
        b"\0models=1"
    } else {
        b"\0models=0"
    });
    use std::fmt::Write as _;
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

pub(crate) fn seed_from_key(seed_material: &str) -> u32 {
    use sha2::{Digest, Sha256};
    let digest = Sha256::digest(seed_material.as_bytes());
    u32::from_le_bytes([digest[0], digest[1], digest[2], digest[3]])
}

#[allow(dead_code)]
pub(crate) enum VmMessage {
    Reply(Reply),
    Wake,
}

#[allow(dead_code)]
pub(crate) struct Reply {
    pub id: u32,
    /// None represents JavaScript undefined, distinct from JSON null.
    pub result: Result<Option<Arc<RawValue>>, String>,
    pub settled_at_ms: Option<i64>,
}

#[derive(Default)]
pub(crate) struct Outcome {
    /// Already formatted script/timeout/sandbox error, without the call summary.
    pub error: Option<String>,
    pub writes: Option<StoreWrites>,
}

#[allow(dead_code)]
pub(crate) struct VmInput {
    pub source: Source,
    pub catalog: Arc<Catalog>,
    pub store: CodemodeStore,
    pub signal: AbortSignal,
    pub parent_signal: AbortSignal,
    pub output: Arc<Mutex<Output>>,
    pub requests: UnboundedSender<Request>,
    pub replies: mpsc::Receiver<VmMessage>,
    pub deadline: Option<Instant>,
    pub memory_limit: usize,
    pub models: bool,
    pub deterministic: Option<DeterministicVmConfig>,
    pub globals_override: Option<Vec<Value>>,
}

pub(crate) fn default_globals(models_enabled: bool) -> Vec<Value> {
    [
        "searchTools",
        "describeTool",
        "describeNamespace",
        "models.getModelsOfType",
        "models.getAvailableOfType",
        "models.getModelOfType",
        "models.classify",
        "models.generateImages",
    ]
    .into_iter()
    .filter(|name| models_enabled || !name.starts_with("models."))
    .map(|name| json!({"name":name,"spread":true}))
    .collect()
}

pub(crate) fn expired(deadline: Option<Instant>) -> bool {
    deadline.is_some_and(|deadline| Instant::now() >= deadline)
}

pub(crate) fn timeout_error(timeout: Option<Duration>) -> String {
    format!(
        "Script timed out: Execution timed out after {} ms",
        timeout.unwrap_or_default().as_millis()
    )
}

#[derive(Clone)]
pub(crate) struct ExecutionLimit {
    pub(crate) signal: AbortSignal,
    pub(crate) caller_signal: AbortSignal,
    pub(crate) deadline: Option<Instant>,
    pub(crate) timeout: Option<Duration>,
}

impl ExecutionLimit {
    fn aborted(&self) -> bool {
        self.signal.is_aborted() || self.caller_signal.is_aborted()
    }

    pub(crate) fn stopped(&self) -> bool {
        self.aborted() || expired(self.deadline)
    }

    pub(crate) fn stop_outcome(&self) -> Option<Outcome> {
        let error = if self.aborted() {
            "Script aborted: Execution aborted".into()
        } else if expired(self.deadline) {
            timeout_error(self.timeout)
        } else {
            return None;
        };
        Some(Outcome {
            error: Some(error),
            writes: None,
        })
    }

    async fn wait_for_stop(&self) -> Outcome {
        tokio::select! {
            biased;
            () = self.caller_signal.wait() => {},
            () = self.signal.wait() => {},
            () = crate::wait_until(self.deadline) => {},
        }
        self.stop_outcome().unwrap_or_else(|| Outcome {
            error: Some(timeout_error(self.timeout)),
            writes: None,
        })
    }
}

struct VmOwner {
    vm: CodemodeVm,
    permit: Reservation,
}

struct QueuedReply {
    id: u32,
    value: Result<ReplyValue, String>,
    settled_at_ms: Option<i64>,
}

/// Moves sole ownership of the VM and its instance memory reservation into each
/// blocking CPU slice, while acquiring a [`workers::CPU_SLICE_WORKERS`] permit
/// exclusively for the duration of each synchronous slice (never across async tool waits).
pub(crate) struct BlockingVm {
    owner: Option<VmOwner>,
    cpu_workers: Arc<Workers>,
    queued_replies: Vec<QueuedReply>,
}

impl BlockingVm {
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn new(
        permit: Reservation,
        limit: ExecutionLimit,
        code: String,
        catalog: Arc<Catalog>,
        store: CodemodeStore,
        output: Arc<Mutex<Output>>,
        globals: Vec<Value>,
        deterministic: Option<DeterministicVmConfig>,
    ) -> Result<Self, Outcome> {
        Self::new_with_cpu_workers(
            permit,
            Arc::clone(&workers::CPU_SLICE_WORKERS),
            limit,
            code,
            catalog,
            store,
            output,
            globals,
            deterministic,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn new_with_cpu_workers(
        permit: Reservation,
        cpu_workers: Arc<Workers>,
        limit: ExecutionLimit,
        code: String,
        catalog: Arc<Catalog>,
        store: CodemodeStore,
        output: Arc<Mutex<Output>>,
        globals: Vec<Value>,
        deterministic: Option<DeterministicVmConfig>,
    ) -> Result<Self, Outcome> {
        let cpu_permit = acquire_cpu_permit(&cpu_workers, &limit).await?;
        let owner = run_blocking_job(limit, move |limit| {
            let _cpu_permit = cpu_permit;
            djs_engine::with_interrupt(limit, || {
                let vm = CodemodeVm::new(
                    &code,
                    catalog,
                    store,
                    output,
                    MEMORY_LIMIT,
                    &globals,
                    deterministic,
                )?;
                Ok(VmOwner { vm, permit })
            })
        })
        .await??;
        Ok(Self {
            owner: Some(owner),
            cpu_workers,
            queued_replies: Vec::new(),
        })
    }

    pub(crate) fn replace_permit(&mut self, permit: Reservation) {
        self.owner
            .as_mut()
            .expect("VM is not in a blocking job")
            .permit = permit;
    }

    /// Queues a completed async tool reply so the next [`Self::step_slice`] delivers
    /// all ready replies and advances bytecode in a single `spawn_blocking` hop.
    pub(crate) fn queue_reply(
        &mut self,
        id: u32,
        value: Result<ReplyValue, String>,
        settled_at_ms: Option<i64>,
    ) {
        self.queued_replies.push(QueuedReply {
            id,
            value,
            settled_at_ms,
        });
    }

    pub(crate) async fn step_slice(&mut self, limit: ExecutionLimit) -> Result<VmStep, Outcome> {
        let pending_replies = std::mem::take(&mut self.queued_replies);
        self.job(limit, move |vm| {
            for reply in pending_replies {
                vm.deliver_reply(reply.id, reply.value, reply.settled_at_ms)?;
            }
            Ok(vm.step_slice())
        })
        .await
    }

    pub(crate) async fn deliver_reply(
        &mut self,
        limit: ExecutionLimit,
        id: u32,
        value: Result<ReplyValue, String>,
        settled_at_ms: Option<i64>,
    ) -> Result<(), Outcome> {
        self.job(limit, move |vm| vm.deliver_reply(id, value, settled_at_ms))
            .await
    }

    pub(crate) async fn job<R: Send + 'static>(
        &mut self,
        limit: ExecutionLimit,
        action: impl FnOnce(&mut CodemodeVm) -> Result<R, Outcome> + Send + 'static,
    ) -> Result<R, Outcome> {
        let cpu_permit = acquire_cpu_permit(&self.cpu_workers, &limit).await?;
        let mut owner = self.owner.take().expect("VM is not in a blocking job");
        let (owner, result) = run_blocking_job(limit, move |limit| {
            let _cpu_permit = cpu_permit;
            let result = djs_engine::with_interrupt(limit, || action(&mut owner.vm));
            (owner, result)
        })
        .await?;
        self.owner = Some(owner);
        result
    }
}

async fn acquire_cpu_permit(
    cpu_workers: &Arc<Workers>,
    limit: &ExecutionLimit,
) -> Result<Reservation, Outcome> {
    if let Some(stopped) = limit.stop_outcome() {
        return Err(stopped);
    }
    if let Some(permit) = cpu_workers.try_reserve() {
        return Ok(permit);
    }
    tokio::select! {
        biased;
        stopped = limit.wait_for_stop() => Err(stopped),
        permit = cpu_workers.reserve() => Ok(permit),
    }
}

async fn run_blocking_job<R: Send + 'static>(
    limit: ExecutionLimit,
    action: impl FnOnce(ExecutionLimit) -> R + Send + 'static,
) -> Result<R, Outcome> {
    if let Some(stopped) = limit.stop_outcome() {
        return Err(stopped);
    }

    // Only one side can take the action, which owns the VM/reservation. The
    // shared slot lets us destroy an unclaimed action without waiting for a lane.
    let queued = Arc::new(Mutex::new(Some(action)));
    let mut worker = tokio::task::spawn_blocking({
        let queued = Arc::clone(&queued);
        let limit = limit.clone();
        move || {
            let action = queued
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            action.map(|run| run(limit))
        }
    });
    let stopped = tokio::select! {
        biased;
        stopped = limit.wait_for_stop() => stopped,
        result = &mut worker => return result.map(|result| result.expect("joined job was not cancelled in queue")).map_err(join_error),
    };
    let unclaimed = queued
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take();
    if let Some(action) = unclaimed {
        worker.abort();
        drop(action);
    } else {
        // DJS observes the same limit in the claimed job. Join before rendering
        // the result so even non-interruptible native work cannot mutate its output later.
        let _ = worker.await;
    }
    Err(stopped)
}

fn join_error(error: tokio::task::JoinError) -> Outcome {
    Outcome {
        error: Some(format!("Script sandbox failed: VM job failed: {error}")),
        writes: None,
    }
}

/// Synchronous single-thread VM runner preserved for standalone unit tests (`tests.rs`).
#[allow(dead_code)]
pub(crate) fn execute(input: VmInput) -> Outcome {
    let globals = input
        .globals_override
        .clone()
        .unwrap_or_else(|| default_globals(input.models));
    let mut vm = match CodemodeVm::new(
        &input.source.code,
        input.catalog,
        input.store,
        input.output,
        input.memory_limit,
        &globals,
        input.deterministic,
    ) {
        Ok(vm) => vm,
        Err(outcome) => return outcome,
    };

    loop {
        if input.signal.is_aborted() || input.parent_signal.is_aborted() {
            return Outcome {
                error: Some("Script aborted: Execution aborted".into()),
                writes: None,
            };
        }
        if expired(input.deadline) {
            return Outcome {
                error: Some(timeout_error(input.source.timeout)),
                writes: None,
            };
        }

        match vm.step_slice() {
            VmStep::Yield(new_requests) => {
                for req in new_requests {
                    if input.requests.send(req).is_err() {
                        return Outcome {
                            error: Some("Script sandbox failed: Script was cancelled".into()),
                            writes: None,
                        };
                    }
                }
                while let Ok(msg) = input.replies.try_recv() {
                    if let VmMessage::Reply(reply) = msg {
                        let payload = reply.result.map(|opt| match opt {
                            Some(raw) => ReplyValue::Json(raw),
                            None => ReplyValue::Undefined,
                        });
                        if let Err(outcome) =
                            vm.deliver_reply(reply.id, payload, reply.settled_at_ms)
                        {
                            return outcome;
                        }
                    }
                }
            }
            VmStep::Finished {
                outcome,
                trailing_requests,
            } => {
                for req in trailing_requests {
                    let _ = input.requests.send(req);
                }
                return outcome;
            }
            VmStep::Waiting(new_requests) => {
                for req in new_requests {
                    if input.requests.send(req).is_err() {
                        return Outcome {
                            error: Some("Script sandbox failed: Script was cancelled".into()),
                            writes: None,
                        };
                    }
                }
                let recv_result = match input.deadline {
                    Some(deadline) => {
                        let now = Instant::now();
                        if now >= deadline {
                            return Outcome {
                                error: Some(timeout_error(input.source.timeout)),
                                writes: None,
                            };
                        }
                        input.replies.recv_timeout(deadline - now)
                    }
                    None => input
                        .replies
                        .recv()
                        .map_err(|_| mpsc::RecvTimeoutError::Disconnected),
                };
                match recv_result {
                    Ok(VmMessage::Reply(reply)) => {
                        let payload = reply.result.map(|opt| match opt {
                            Some(raw) => ReplyValue::Json(raw),
                            None => ReplyValue::Undefined,
                        });
                        if let Err(outcome) =
                            vm.deliver_reply(reply.id, payload, reply.settled_at_ms)
                        {
                            return outcome;
                        }
                    }
                    Ok(VmMessage::Wake) | Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        return Outcome {
                            error: Some("Script sandbox failed: Script host disconnected".into()),
                            writes: None,
                        };
                    }
                }
            }
        }
    }
}
