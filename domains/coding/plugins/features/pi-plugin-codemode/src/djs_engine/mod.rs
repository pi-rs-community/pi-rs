pub(crate) mod codec;

use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{BuildHasher, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use djs_core::compiler::{CompileError, CompileErrorKind, CompileOptions};
use djs_core::heap::{Handle, Heap};
use djs_core::interp::{ErrorKind, ExecOptions, Intrinsic, Status, intrinsic};
use djs_core::value::Value as VmVal;
use djs_core::vm::{BUILD_HASH, Vm, VmOptions, WeakRefs};
use pi_utils::time::unix_timestamp_ms;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::catalog::Catalog;
use crate::models::ModelOperation;
use crate::output::Output;
use crate::raw_bridge::RawBridge;
use crate::store::transaction::{CodemodeStore, StoreWrites};
use crate::vm::{DeterministicVmConfig, ExecutionLimit, Outcome, Request};

const FN_CALL_TOOL: u32 = 1;
const FN_CALL_GLOBAL: u32 = 2;
const FN_OUTPUT: u32 = 3;
const FN_STORE: u32 = 4;
const FN_LOAD: u32 = 5;
const FN_EXIT: u32 = 6;
const FN_DONE: u32 = 7;

/// Fuel slice per `step_slice` (~0.8–1.0 ms of JS execution) before yielding back to Tokio
/// to check cancellation, deadlines, and `Ctrl+B` background detachment.
const FUEL_SLICE: u64 = 200_000;
const SETUP_FUEL: u64 = 50_000_000;

const MAX_STORE_VALUE_CHARS: usize = 262_144;
const MAX_STORE_TOTAL_CHARS: usize = 1_048_576;
const MAX_OUTPUT_CHARS: usize = 16_777_216;
const MAX_OUTPUT_ITEMS: usize = 100_000;

const STORE_HINT: &str = "store() is for small state such as IDs or summaries. Show images with image(), keep large data in variables, or write it to a file with a tool.";

const STALLED_PROMISE_ERROR: &str = "Error: The script is waiting on a promise that can never settle: no tool call is pending, and timers do not exist here.";

pub(crate) const SHIM_SOURCE: &str = include_str!("shim.js");

pub(crate) fn engine_build_hash() -> u32 {
    BUILD_HASH
}

thread_local! {
    static INTERRUPT_LIMIT: RefCell<Option<ExecutionLimit>> = const { RefCell::new(None) };
}

fn interrupt_requested() -> bool {
    INTERRUPT_LIMIT.with_borrow(|limit| limit.as_ref().is_some_and(ExecutionLimit::stopped))
}

fn interrupted_outcome() -> Outcome {
    INTERRUPT_LIMIT.with_borrow(|limit| {
        limit
            .as_ref()
            .and_then(ExecutionLimit::stop_outcome)
            .expect("DJS interruption requires a stopped execution limit")
    })
}

pub(crate) fn with_interrupt<T>(
    limit: ExecutionLimit,
    job: impl FnOnce() -> Result<T, Outcome>,
) -> Result<T, Outcome> {
    struct RestoreLimit(Option<ExecutionLimit>);
    impl Drop for RestoreLimit {
        fn drop(&mut self) {
            INTERRUPT_LIMIT.replace(self.0.take());
        }
    }
    let _restore = RestoreLimit(INTERRUPT_LIMIT.replace(Some(limit)));
    if interrupt_requested() {
        return Err(interrupted_outcome());
    }
    let result = job();
    if interrupt_requested() {
        return Err(interrupted_outcome());
    }
    result
}

static LIVE_SEED_COUNTER: AtomicU64 = AtomicU64::new(1);

fn fresh_live_seed() -> u64 {
    let counter = LIVE_SEED_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(counter);
    hasher.write_i64(unix_timestamp_ms());
    let s = hasher.finish();
    if s == 0 { 0x9e37_79b9_7f4a_7c15 } else { s }
}

fn guard_vm<R>(f: impl FnOnce() -> R) -> Result<R, String> {
    catch_unwind(AssertUnwindSafe(f)).map_err(|payload| {
        let msg = payload
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "unknown djs panic".to_owned());
        format!("Script sandbox failed: Script engine panicked: {msg}")
    })
}

/// Process-wide lazy VM image containing `djs_prelude::BASE`, registered host function
/// descriptors, and the evaluated `shim.js` environment.
static BASE_WITH_SHIM: LazyLock<Result<Vec<u8>, String>> = LazyLock::new(|| {
    guard_vm(|| -> Result<Vec<u8>, String> {
        let opts = VmOptions {
            memory_limit: 64 << 20,
            frozen_builtins: true,
            exec: ExecOptions {
                fatal_out_of_memory: true,
                ..ExecOptions::default()
            },
            ..VmOptions::default()
        };
        let mut vm = djs_prelude::new_vm(opts).map_err(|e| e.as_str().to_owned())?;
        let async_fns = [
            (FN_CALL_TOOL, "__pi_call_tool"),
            (FN_CALL_GLOBAL, "__pi_call_global"),
        ];
        for (id, name) in async_fns {
            let f = vm
                .new_async_host_function(id, name)
                .map_err(|e| e.as_str().to_owned())?;
            vm.define_global(name, f)
                .map_err(|e| e.as_str().to_owned())?;
        }
        let sync_fns = [
            (FN_OUTPUT, "__pi_output"),
            (FN_STORE, "__pi_store"),
            (FN_LOAD, "__pi_load"),
            (FN_EXIT, "__pi_exit"),
            (FN_DONE, "__pi_done"),
        ];
        for (id, name) in sync_fns {
            let f = vm
                .new_host_function(id, name)
                .map_err(|e| e.as_str().to_owned())?;
            vm.define_global(name, f)
                .map_err(|e| e.as_str().to_owned())?;
        }
        let shim_fn = vm
            .compile(
                SHIM_SOURCE.as_bytes(),
                &CompileOptions::script("codemode-shim.js"),
            )
            .map_err(|e| e.text())?;
        let global = VmVal::object(vm.global());
        vm.call(shim_fn, global, &[])
            .map_err(|e| format!("{e:?}"))?;
        match vm.run(SETUP_FUEL) {
            Status::Done(_) => {}
            other => return Err(format!("shim setup did not complete cleanly: {other:?}")),
        }
        vm.seal().map_err(|e| e.as_str().to_owned())?;
        Ok(vm.image().to_vec())
    })
    .and_then(|res| res)
});

fn utf16_len(s: &str) -> usize {
    s.encode_utf16().count()
}

struct StoreRuntime {
    stored: CodemodeStore,
    writes: StoreWrites,
    stored_chars: usize,
}

impl StoreRuntime {
    fn new(stored: CodemodeStore) -> Self {
        let stored_chars = stored
            .iter()
            .map(|(k, v)| utf16_len(k) + utf16_len(v.get()))
            .sum();
        Self {
            stored,
            writes: StoreWrites::default(),
            stored_chars,
        }
    }

    fn apply_write(&mut self, key: String, value_json: Option<String>) -> Result<(), StoreOpError> {
        let previous = self
            .stored
            .get(&key)
            .map_or(0, |v| utf16_len(&key) + utf16_len(v.get()));
        let Some(json_text) = value_json else {
            self.stored.remove(&key);
            self.stored_chars = self.stored_chars.saturating_sub(previous);
            self.writes.delete(key);
            return Ok(());
        };
        let val_chars = utf16_len(&json_text);
        if val_chars > MAX_STORE_VALUE_CHARS {
            let key_quoted = serde_json::to_string(&key).unwrap_or_else(|_| format!("\"{key}\""));
            return Err(StoreOpError::Range(format!(
                "store({key_quoted}) value has {val_chars} characters of JSON, more than the limit of {MAX_STORE_VALUE_CHARS}. {STORE_HINT}"
            )));
        }
        let next = self.stored_chars.saturating_sub(previous) + utf16_len(&key) + val_chars;
        if next > MAX_STORE_TOTAL_CHARS {
            return Err(StoreOpError::Range(format!(
                "store is full: stored values would exceed {MAX_STORE_TOTAL_CHARS} characters of JSON. Delete keys with store(key, undefined). {STORE_HINT}"
            )));
        }
        let raw = RawBridge::current()
            .capture_store_value(&json_text)
            .map_err(|e| StoreOpError::Bridge(e.to_string()))?;
        self.stored.insert(key.clone(), raw.clone());
        self.stored_chars = next;
        self.writes.set(key, raw);
        Ok(())
    }

    fn get(&self, key: &str) -> Option<&Arc<RawValue>> {
        self.stored.get(key)
    }

    fn take_writes(&mut self) -> StoreWrites {
        std::mem::take(&mut self.writes)
    }
}

enum StoreOpError {
    Range(String),
    Bridge(String),
}

/// Host reply payload delivered back into `CodemodeVm`, avoiding unnecessary JSON round-trips.
pub(crate) enum ReplyValue {
    Undefined,
    /// Unescaped plain text string copied straight into the VM heap.
    Text(String),
    /// Validated raw JSON document parsed straight into native VM objects via `djs_core::json::parse_utf8`.
    Json(Arc<RawValue>),
}

pub(crate) enum VmStep {
    /// Script yielded after one fuel slice with runnable bytecode remaining; carries any async requests emitted during the slice.
    Yield(Vec<Request>),
    /// Script is parked (`Status::Idle`) awaiting one or more async host calls; carries newly emitted requests.
    Waiting(Vec<Request>),
    /// Script settled (completed, exited, threw, OOM, or stalled); carries any final unawaited requests emitted before settlement.
    Finished {
        outcome: Outcome,
        trailing_requests: Vec<Request>,
    },
}

pub(crate) struct CodemodeVm {
    vm: Vm,
    entry_promise: Option<Handle>,
    store_rt: StoreRuntime,
    output: Arc<Mutex<Output>>,
    output_chars: usize,
    output_items: usize,
    catalog: Arc<Catalog>,
    outcome: Option<Outcome>,
    poisoned: bool,
    virtual_now_ms: Option<i64>,
    next_request_id: u32,
    call_id_by_request_id: HashMap<u32, u32>,
}

const _: () = {
    const fn assert_send<T: Send>() {}
    assert_send::<CodemodeVm>();
};

impl CodemodeVm {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        code: &str,
        catalog: Arc<Catalog>,
        store: CodemodeStore,
        output: Arc<Mutex<Output>>,
        memory_limit: usize,
        globals: &[Value],
        deterministic: Option<DeterministicVmConfig>,
    ) -> Result<Self, Outcome> {
        let base_bytes = match BASE_WITH_SHIM.as_ref() {
            Ok(bytes) => bytes,
            Err(err) => {
                return Err(Outcome {
                    error: Some(format!("Script sandbox failed: {err}")),
                    writes: None,
                });
            }
        };

        let init_res = guard_vm(|| -> Result<Self, Outcome> {
            let opts = VmOptions {
                memory_limit,
                frozen_builtins: true,
                exec: ExecOptions {
                    fatal_out_of_memory: true,
                    ..ExecOptions::default()
                },
                ..VmOptions::default()
            };
            let cap = Heap::image_capacity(base_bytes.len(), memory_limit);
            if cap > memory_limit && base_bytes.len() > memory_limit {
                return Err(Outcome {
                    error: Some("InternalError: out of memory".into()),
                    writes: None,
                });
            }
            let mut arena_buf = Vec::with_capacity(cap);
            arena_buf.extend_from_slice(base_bytes);

            let mut vm = Vm::from_bytes_trusted(arena_buf, opts).map_err(|e| Outcome {
                error: Some(match e {
                    djs_core::heap::LoadError::TooLarge => "InternalError: out of memory".into(),
                    other => format!("Script sandbox failed: cannot load base image: {other:?}"),
                }),
                writes: None,
            })?;

            // Native deterministic / sandbox environment configuration.
            vm.set_interrupt(Some(interrupt_requested));
            vm.set_time_zone_offset(0);
            vm.set_weak_refs(WeakRefs::Strong);
            let virtual_now_ms = if let Some(det) = deterministic {
                let non_zero_seed = if det.seed == 0 {
                    1
                } else {
                    u64::from(det.seed)
                };
                vm.set_random_seed(non_zero_seed);
                vm.set_time_origin(det.started_at_ms as f64);
                vm.set_now(det.started_at_ms as f64);
                Some(det.started_at_ms)
            } else {
                let now = unix_timestamp_ms() as f64;
                vm.set_random_seed(fresh_live_seed());
                vm.set_time_origin(now);
                vm.set_now(now);
                None
            };

            // Run `__pi_init(toolsJson, globalsJson)` to populate `tools`, `ALL_TOOLS`, and globals.
            let globals_json = serde_json::to_string(globals).unwrap_or_else(|_| "[]".into());
            let tools_str_val =
                codec::inject_str(&mut vm, &catalog.declarations).map_err(|_| Outcome {
                    error: Some("InternalError: out of memory".into()),
                    writes: None,
                })?;
            // Root `tools_str_val` across the second allocation so realloc/GC safety holds.
            let tools_handle = vm
                .heap_mut()
                .new_handle(tools_str_val)
                .map_err(|_| Outcome {
                    error: Some("InternalError: out of memory".into()),
                    writes: None,
                })?;
            let globals_str_val =
                codec::inject_str(&mut vm, &globals_json).map_err(|_| Outcome {
                    error: Some("InternalError: out of memory".into()),
                    writes: None,
                })?;
            let tools_str_val = vm.heap().get_handle(tools_handle);
            vm.heap_mut().drop_handle(tools_handle);

            let init_fn = vm.global_path("__pi_init").ok_or_else(|| Outcome {
                error: Some("Script sandbox failed: missing __pi_init in base image".into()),
                writes: None,
            })?;
            let global = VmVal::object(vm.global());
            vm.call(init_fn, global, &[tools_str_val, globals_str_val])
                .map_err(|e| Outcome {
                    error: Some(format!("Script sandbox failed: {e:?}")),
                    writes: None,
                })?;
            match vm.run(SETUP_FUEL) {
                Status::Done(_) => {}
                Status::HostOutOfMemory => {
                    return Err(Outcome {
                        error: Some("InternalError: out of memory".into()),
                        writes: None,
                    });
                }
                Status::Threw(e) => {
                    let err_text = format_vm_exception(&mut vm, e);
                    return Err(Outcome {
                        error: Some(err_text),
                        writes: None,
                    });
                }
                other => {
                    return Err(Outcome {
                        error: Some(format!(
                            "Script sandbox failed: __pi_init unexpected status {other:?}"
                        )),
                        writes: None,
                    });
                }
            }

            // Compile user script as an async arrow function with native TypeScript erasure enabled.
            // Sharing line 1 with the prefix keeps 1:1 line numbers with the user's input.
            let wrapped = format!("(async () => {{{code}\n}})");
            let compile_opts = CompileOptions::script("codemode.js").ts();
            let compiled_script = match vm.compile(wrapped.as_bytes(), &compile_opts) {
                Ok(script_fn) => script_fn,
                Err(err) if err.kind == CompileErrorKind::NeedStack => {
                    vm.set_elastic_stack(true);
                    vm.compile(wrapped.as_bytes(), &compile_opts)
                        .map_err(compile_error_to_outcome)?
                }
                Err(err) => return Err(compile_error_to_outcome(err)),
            };

            // Evaluate the wrapper script to obtain the async arrow closure `() => Promise<any>`.
            let global = VmVal::object(vm.global());
            vm.call(compiled_script, global, &[]).map_err(|e| Outcome {
                error: Some(format!("Script sandbox failed: {e:?}")),
                writes: None,
            })?;
            let user_async_fn = match vm.run(SETUP_FUEL) {
                Status::Done(v) => v,
                Status::HostOutOfMemory => {
                    return Err(Outcome {
                        error: Some("InternalError: out of memory".into()),
                        writes: None,
                    });
                }
                Status::Threw(e) => {
                    let err_text = format_vm_exception(&mut vm, e);
                    return Err(Outcome {
                        error: Some(err_text),
                        writes: None,
                    });
                }
                other => {
                    return Err(Outcome {
                        error: Some(format!(
                            "Script sandbox failed: wrapper evaluation returned {other:?}"
                        )),
                        writes: None,
                    });
                }
            };

            let run_fn = vm.global_path("__pi_run").ok_or_else(|| Outcome {
                error: Some("Script sandbox failed: missing __pi_run in base image".into()),
                writes: None,
            })?;
            let global = VmVal::object(vm.global());
            vm.call(run_fn, global, &[user_async_fn])
                .map_err(|e| Outcome {
                    error: Some(format!("Script sandbox failed: {e:?}")),
                    writes: None,
                })?;

            Ok(Self {
                vm,
                entry_promise: None,
                store_rt: StoreRuntime::new(store),
                output,
                output_chars: 0,
                output_items: 0,
                catalog,
                outcome: None,
                poisoned: false,
                virtual_now_ms,
                next_request_id: 1,
                call_id_by_request_id: HashMap::new(),
            })
        });

        match init_res {
            Ok(Ok(instance)) => Ok(instance),
            Ok(Err(outcome)) => Err(outcome),
            Err(panic_msg) => Err(Outcome {
                error: Some(panic_msg),
                writes: None,
            }),
        }
    }

    /// Executes up to one fuel slice (~1 ms), processing any synchronous host calls inline
    /// until the VM yields, parks on async host calls, or settles.
    pub(crate) fn step_slice(&mut self) -> VmStep {
        if self.poisoned {
            return VmStep::Finished {
                outcome: Outcome {
                    error: Some("Script sandbox failed: VM instance poisoned".into()),
                    writes: None,
                },
                trailing_requests: Vec::new(),
            };
        }
        if let Some(outcome) = self.outcome.take() {
            return VmStep::Finished {
                outcome,
                trailing_requests: Vec::new(),
            };
        }

        let this_ptr = self as *mut Self;
        // Avoid raw pointers by running `catch_unwind` directly over `&mut self`.
        let _ = this_ptr;
        let result = catch_unwind(AssertUnwindSafe(|| self.step_slice_inner()));
        match result {
            Ok(step) => step,
            Err(payload) => {
                self.poisoned = true;
                let msg = payload
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown djs panic".to_owned());
                VmStep::Finished {
                    outcome: Outcome {
                        error: Some(format!(
                            "Script sandbox failed: Script engine panicked: {msg}"
                        )),
                        writes: None,
                    },
                    trailing_requests: Vec::new(),
                }
            }
        }
    }

    fn step_slice_inner(&mut self) -> VmStep {
        if self.virtual_now_ms.is_none() {
            self.vm.set_now(unix_timestamp_ms() as f64);
        }

        let mut remaining_slice = FUEL_SLICE;
        let mut collected_requests = Vec::new();

        loop {
            let (status, used) = self.vm.run_metered(remaining_slice, u64::MAX);
            // An interrupt abandons the DJS call (including its host-call table),
            // unlike an ordinary OutOfFuel slice. Do not collect or surface requests.
            if self.vm.interrupted() {
                return VmStep::Finished {
                    outcome: interrupted_outcome(),
                    trailing_requests: Vec::new(),
                };
            }
            remaining_slice = remaining_slice.saturating_sub(used);

            // Pull any async host calls issued during this run segment BEFORE handling termination,
            // so even unawaited tool calls emitted prior to `exit()` or `return` are observed and
            // cleanly cancelled by the host pipeline.
            if let Err(bridge_err) = self.collect_new_async_requests(&mut collected_requests) {
                self.vm.abort();
                return VmStep::Finished {
                    outcome: Outcome {
                        error: Some(bridge_err),
                        writes: None,
                    },
                    trailing_requests: collected_requests,
                };
            }

            if let Some(outcome) = self.outcome.take() {
                self.vm.abort();
                return VmStep::Finished {
                    outcome,
                    trailing_requests: collected_requests,
                };
            }

            match status {
                Status::HostCall { call_id, fn_id } => {
                    self.handle_sync_host_call(call_id, fn_id);
                    if let Some(outcome) = self.outcome.take() {
                        self.vm.abort();
                        return VmStep::Finished {
                            outcome,
                            trailing_requests: collected_requests,
                        };
                    }
                    if remaining_slice == 0 {
                        return VmStep::Yield(collected_requests);
                    }
                }
                Status::OutOfFuel => {
                    return VmStep::Yield(collected_requests);
                }
                Status::HostOutOfMemory => {
                    self.vm.abort();
                    return VmStep::Finished {
                        outcome: Outcome {
                            error: Some("InternalError: out of memory".into()),
                            writes: None,
                        },
                        trailing_requests: collected_requests,
                    };
                }
                Status::Threw(err_val) => {
                    let err_text = format_vm_exception(&mut self.vm, err_val);
                    self.vm.abort();
                    return VmStep::Finished {
                        outcome: Outcome {
                            error: Some(err_text),
                            writes: None,
                        },
                        trailing_requests: collected_requests,
                    };
                }
                Status::Idle => {
                    return VmStep::Waiting(collected_requests);
                }
                Status::Done(_) => {
                    // `__pi_run` settles via `FN_DONE` when the user's async promise settles.
                    // Reaching `Status::Done` without `self.outcome` and without pending async calls
                    // (`Status::Idle` would have fired if async host calls were pending) means the
                    // script is awaiting a Promise that nothing can ever resolve!
                    if let Some(outcome) = self.outcome.take() {
                        self.vm.abort();
                        return VmStep::Finished {
                            outcome,
                            trailing_requests: collected_requests,
                        };
                    }
                    if !self.vm.pending_host_calls().is_empty() {
                        return VmStep::Waiting(collected_requests);
                    }
                    let _ = &self.entry_promise;
                    self.vm.abort();
                    return VmStep::Finished {
                        outcome: Outcome {
                            error: Some(STALLED_PROMISE_ERROR.into()),
                            writes: None,
                        },
                        trailing_requests: collected_requests,
                    };
                }
            }
        }
    }

    /// Delivers a settled async tool/global outcome back into the VM's inbox queue.
    pub(crate) fn deliver_reply(
        &mut self,
        request_id: u32,
        result: Result<ReplyValue, String>,
        settled_at_ms: Option<i64>,
    ) -> Result<(), Outcome> {
        if self.poisoned || self.outcome.is_some() {
            return Ok(());
        }
        let Some(djs_call_id) = self.call_id_by_request_id.remove(&request_id) else {
            return Ok(());
        };

        let res = catch_unwind(AssertUnwindSafe(|| -> Result<(), Outcome> {
            let clamped_now = match (&mut self.virtual_now_ms, settled_at_ms) {
                (Some(vnow), Some(settled)) => {
                    if settled > *vnow {
                        *vnow = settled;
                    }
                    Some(*vnow as f64)
                }
                (Some(vnow), None) => Some(*vnow as f64),
                (None, _) => None,
            };

            let vm_result: Result<VmVal, VmVal> = match result {
                Ok(ReplyValue::Undefined) => Ok(VmVal::UNDEFINED),
                Ok(ReplyValue::Text(text)) => {
                    let val = codec::inject_str(&mut self.vm, &text).map_err(|_| Outcome {
                        error: Some("InternalError: out of memory".into()),
                        writes: None,
                    })?;
                    Ok(val)
                }
                Ok(ReplyValue::Json(raw)) => {
                    let val = codec::inject_json_raw(&mut self.vm, &raw).map_err(|err| {
                        let msg = if err.contains("out of memory") {
                            "InternalError: out of memory".to_owned()
                        } else {
                            format!("Script sandbox failed: Sandbox bridge broken: {err}")
                        };
                        Outcome {
                            error: Some(msg),
                            writes: None,
                        }
                    })?;
                    Ok(val)
                }
                Err(error_msg) => {
                    let err_obj =
                        self.vm
                            .new_error(ErrorKind::Error, &error_msg)
                            .map_err(|_| Outcome {
                                error: Some("InternalError: out of memory".into()),
                                writes: None,
                            })?;
                    Err(err_obj)
                }
            };

            let resolve_res = match clamped_now {
                Some(now_f64) => self
                    .vm
                    .resolve_host_call_at(djs_call_id, vm_result, now_f64),
                None => self.vm.resolve_host_call(djs_call_id, vm_result),
            };
            resolve_res.map_err(|e| Outcome {
                error: Some(format!(
                    "Script sandbox failed: failed to resolve host call: {e:?}"
                )),
                writes: None,
            })?;

            if self.vm.heap().gc_pending() {
                let _ = self.vm.collect();
            }
            Ok(())
        }));

        match res {
            Ok(inner) => inner,
            Err(payload) => {
                self.poisoned = true;
                let msg = payload
                    .downcast_ref::<&str>()
                    .map(|s| (*s).to_owned())
                    .or_else(|| payload.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "unknown djs panic".to_owned());
                Err(Outcome {
                    error: Some(format!(
                        "Script sandbox failed: Script engine panicked: {msg}"
                    )),
                    writes: None,
                })
            }
        }
    }

    fn collect_new_async_requests(&mut self, out: &mut Vec<Request>) -> Result<(), String> {
        let new_ids = self.vm.new_host_calls();
        for djs_call_id in new_ids {
            let Some(info) = self.vm.host_call(djs_call_id) else {
                continue;
            };
            let is_global = match info.fn_id {
                FN_CALL_TOOL => false,
                FN_CALL_GLOBAL => true,
                _ => {
                    return Err(format!(
                        "Script sandbox failed: Sandbox bridge broken: unexpected async host fn {}",
                        info.fn_id
                    ));
                }
            };
            let arg0 = info.args.first().copied().unwrap_or(VmVal::UNDEFINED);
            let arg1 = info.args.get(1).copied().unwrap_or(VmVal::UNDEFINED);
            let name = codec::optional_strict_string(self.vm.heap_mut(), arg0)
                .map_err(|e| format!("Script sandbox failed: Sandbox bridge broken: {e}"))?
                .ok_or_else(|| {
                    "Script sandbox failed: Sandbox bridge broken: Missing call name".to_owned()
                })?;
            let arguments_json = codec::optional_strict_string(self.vm.heap_mut(), arg1)
                .map_err(|e| format!("Script sandbox failed: Sandbox bridge broken: {e}"))?;

            let req_id = self.next_request_id;
            self.next_request_id = self.next_request_id.saturating_add(1);

            let raw_arguments = RawBridge::current()
                .capture_call(req_id, name.clone(), arguments_json.as_deref())
                .map_err(|e| {
                    format!(
                        "Script sandbox failed: Sandbox bridge broken: Invalid tool arguments: {e}"
                    )
                })?
                .arguments;

            if !is_global && !self.catalog.contains(&name) {
                return Err(
                    "Script sandbox failed: Sandbox bridge broken: Tool is outside this script's execution scope"
                        .into(),
                );
            }

            let model_operation = if is_global {
                name.strip_prefix("models.").and_then(ModelOperation::parse)
            } else {
                None
            };
            let arguments = if model_operation.is_some() {
                arguments_json
                    .as_deref()
                    .map(|json| crate::deserialize_json(json.as_bytes()))
                    .transpose()
                    .map_err(|e| {
                        format!(
                            "Script sandbox failed: Sandbox bridge broken: Invalid tool arguments: {e}"
                        )
                    })?
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            };
            let discovery = is_global && model_operation.is_none();

            self.call_id_by_request_id.insert(req_id, djs_call_id);
            out.push(Request {
                id: req_id,
                name,
                arguments,
                raw_arguments,
                arguments_json,
                model_operation,
                discovery,
            });
        }
        Ok(())
    }

    fn handle_sync_host_call(&mut self, call_id: u32, fn_id: u32) {
        let Some(info) = self.vm.host_call(call_id) else {
            self.outcome = Some(Outcome {
                error: Some("Script sandbox failed: missing parked host call".into()),
                writes: None,
            });
            return;
        };
        let a0 = info.args.first().copied().unwrap_or(VmVal::UNDEFINED);
        let a1 = info.args.get(1).copied().unwrap_or(VmVal::UNDEFINED);
        let a2 = info.args.get(2).copied().unwrap_or(VmVal::UNDEFINED);

        match fn_id {
            FN_OUTPUT => {
                let decoded = (|| -> Result<(String, String, String), String> {
                    let kind =
                        codec::optional_strict_string(self.vm.heap_mut(), a0)?.unwrap_or_default();
                    let data =
                        codec::optional_strict_string(self.vm.heap_mut(), a1)?.unwrap_or_default();
                    let mime =
                        codec::optional_strict_string(self.vm.heap_mut(), a2)?.unwrap_or_default();
                    Ok((kind, data, mime))
                })();
                let (kind, data, mime) = match decoded {
                    Ok(v) => v,
                    Err(err) => {
                        self.outcome = Some(Outcome {
                            error: Some(format!(
                                "Script sandbox failed: Sandbox bridge broken: {err}"
                            )),
                            writes: None,
                        });
                        return;
                    }
                };
                self.output_chars = self.output_chars.saturating_add(utf16_len(&data));
                self.output_items = self.output_items.saturating_add(1);
                if self.output_chars > MAX_OUTPUT_CHARS || self.output_items > MAX_OUTPUT_ITEMS {
                    // Terminal and uncatchable: do not resolve the parked host call.
                    self.outcome = Some(Outcome {
                        error: Some(format!(
                            "RangeError: script output exceeded the limit of {MAX_OUTPUT_CHARS} characters or {MAX_OUTPUT_ITEMS} text(), image(), and console calls. Print a summary instead, or write large data to a file with a tool."
                        )),
                        writes: None,
                    });
                    return;
                }
                match self.output.lock() {
                    Ok(mut out) => out.append(&kind, &data, &mime),
                    Err(_) => {
                        self.outcome = Some(Outcome {
                            error: Some(
                                "Script sandbox failed: Sandbox bridge broken: Output state unavailable"
                                    .into(),
                            ),
                            writes: None,
                        });
                        return;
                    }
                }
                let _ = self.vm.resolve_host_call(call_id, Ok(VmVal::UNDEFINED));
            }
            FN_STORE => {
                let decoded = (|| -> Result<(String, Option<String>), String> {
                    let key = codec::optional_strict_string(self.vm.heap_mut(), a0)?
                        .ok_or_else(|| "store() key must be a string".to_owned())?;
                    let val = codec::optional_strict_string(self.vm.heap_mut(), a1)?;
                    Ok((key, val))
                })();
                let (key, val) = match decoded {
                    Ok(v) => v,
                    Err(err) => {
                        self.outcome = Some(Outcome {
                            error: Some(format!(
                                "Script sandbox failed: Sandbox bridge broken: {err}"
                            )),
                            writes: None,
                        });
                        return;
                    }
                };
                match self.store_rt.apply_write(key, val) {
                    Ok(()) => {
                        let _ = self.vm.resolve_host_call(call_id, Ok(VmVal::UNDEFINED));
                    }
                    Err(StoreOpError::Range(msg)) => {
                        match self.vm.new_error(ErrorKind::RangeError, &msg) {
                            Ok(err_obj) => {
                                let _ = self.vm.resolve_host_call(call_id, Err(err_obj));
                            }
                            Err(_) => {
                                self.outcome = Some(Outcome {
                                    error: Some("InternalError: out of memory".into()),
                                    writes: None,
                                });
                            }
                        }
                    }
                    Err(StoreOpError::Bridge(err)) => {
                        self.outcome = Some(Outcome {
                            error: Some(format!(
                                "Script sandbox failed: Sandbox bridge broken: {err}"
                            )),
                            writes: None,
                        });
                    }
                }
            }
            FN_LOAD => {
                let key = match codec::optional_strict_string(self.vm.heap_mut(), a0) {
                    Ok(Some(k)) => k,
                    Ok(None) => {
                        self.outcome = Some(Outcome {
                            error: Some(
                                "Script sandbox failed: Sandbox bridge broken: load() key missing"
                                    .into(),
                            ),
                            writes: None,
                        });
                        return;
                    }
                    Err(err) => {
                        self.outcome = Some(Outcome {
                            error: Some(format!(
                                "Script sandbox failed: Sandbox bridge broken: {err}"
                            )),
                            writes: None,
                        });
                        return;
                    }
                };
                let loaded_val = match self.store_rt.get(&key).cloned() {
                    None => Ok(VmVal::UNDEFINED),
                    Some(raw) => codec::inject_json_raw(&mut self.vm, &raw),
                };
                match loaded_val {
                    Ok(val) => {
                        let _ = self.vm.resolve_host_call(call_id, Ok(val));
                        if self.vm.heap().gc_pending() {
                            let _ = self.vm.collect();
                        }
                    }
                    Err(err) => {
                        let msg = if err.contains("out of memory") {
                            "InternalError: out of memory".to_owned()
                        } else {
                            format!("Script sandbox failed: Sandbox bridge broken: {err}")
                        };
                        self.outcome = Some(Outcome {
                            error: Some(msg),
                            writes: None,
                        });
                    }
                }
            }
            FN_EXIT => {
                // Terminal and uncatchable: stop immediately without resuming JS.
                self.outcome = Some(Outcome {
                    error: None,
                    writes: Some(self.store_rt.take_writes()),
                });
            }
            FN_DONE => {
                let ok = a0.as_bool().unwrap_or(false);
                let payload = match codec::optional_strict_string(self.vm.heap_mut(), a1) {
                    Ok(p) => p,
                    Err(err) => {
                        self.outcome = Some(Outcome {
                            error: Some(format!(
                                "Script sandbox failed: Sandbox bridge broken: {err}"
                            )),
                            writes: None,
                        });
                        return;
                    }
                };
                if ok {
                    if let Some(payload_str) = payload.as_deref() {
                        let rendered = if payload_str.starts_with('"') {
                            match serde_json::from_str::<String>(payload_str) {
                                Ok(unquoted) => unquoted,
                                Err(err) => {
                                    self.outcome = Some(Outcome {
                                        error: Some(format!(
                                            "Script sandbox failed: Sandbox bridge broken: {err}"
                                        )),
                                        writes: None,
                                    });
                                    return;
                                }
                            }
                        } else {
                            payload_str.to_owned()
                        };
                        match self.output.lock() {
                            Ok(mut out) => out.append("text", &rendered, ""),
                            Err(_) => {
                                self.outcome = Some(Outcome {
                                    error: Some(
                                        "Script sandbox failed: Sandbox bridge broken: Output state unavailable"
                                            .into(),
                                    ),
                                    writes: None,
                                });
                                return;
                            }
                        }
                    }
                    self.outcome = Some(Outcome {
                        error: None,
                        writes: Some(self.store_rt.take_writes()),
                    });
                } else {
                    self.outcome = Some(Outcome {
                        error: Some(parse_script_error(payload.as_deref().unwrap_or("{}"))),
                        writes: None,
                    });
                }
            }
            other => {
                self.outcome = Some(Outcome {
                    error: Some(format!(
                        "Script sandbox failed: Sandbox bridge broken: Unknown host operation {other}"
                    )),
                    writes: None,
                });
            }
        }
    }
}

fn compile_error_to_outcome(err: CompileError) -> Outcome {
    let error = match err.kind {
        CompileErrorKind::Syntax => {
            format!(
                "SyntaxError: {}\n    at codemode.js:{}:{}",
                err.message, err.line, err.col
            )
        }
        CompileErrorKind::OutOfMemory | CompileErrorKind::HostOutOfMemory => {
            "InternalError: out of memory".into()
        }
        CompileErrorKind::NeedStack => "RangeError: Maximum call stack size exceeded".into(),
    };
    Outcome {
        error: Some(error),
        writes: None,
    }
}

fn format_vm_exception(vm: &mut Vm, err_val: VmVal) -> String {
    if err_val == intrinsic(vm.heap(), Intrinsic::OutOfMemoryError) {
        return "InternalError: out of memory".into();
    }
    let head = vm.display(err_val);
    if let Some(stack) = vm.error_stack(err_val) {
        let frames: Vec<&str> = stack
            .lines()
            .filter(|line| {
                let t = line.trim();
                !t.is_empty() && t != head && !t.contains("codemode-shim.js")
            })
            .collect();
        if !frames.is_empty() {
            return std::iter::once(head.as_str())
                .chain(frames)
                .collect::<Vec<_>>()
                .join("\n");
        }
    }
    head
}

fn parse_script_error(raw: &str) -> String {
    let error: Value = serde_json::from_str(raw).unwrap_or_default();
    error["stack"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| {
            format!(
                "{}: {}",
                error["name"].as_str().unwrap_or("Error"),
                error["message"]
                    .as_str()
                    .unwrap_or("The script threw a value that cannot be described")
            )
        })
}
