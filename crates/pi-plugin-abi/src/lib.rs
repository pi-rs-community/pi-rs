#![deny(unsafe_op_in_unsafe_fn)]

//! Stable C-ABI v1 (`#[repr(C)]`) FFI contract for external dynamic (`cdylib`) plugins.
//!
//! Design guarantees:
//! - Zero third-party dependencies (`std` only) so host and guest share only C-layout types.
//! - Allocator-owned [`COwnedBuffer`] deallocation (`free_fn` runs in the allocating module).
//! - Panic-safe [`FfiFuture`] (`#[repr(C)]` poll/drop/waker vtable matching `async-ffi` semantics)
//!   catching unwinds before crossing `extern "C"`.
//! - Forward-compatible `struct_size` prefix validation on [`HostVTableV1`] and [`PluginVTableV1`].

use std::ffi::c_void;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::ptr;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

/// Stable C-ABI major version 1.
pub const PI_C_ABI_VERSION_V1: u32 = 1;

/// Exported C symbol returning `*const PluginVTableV1`.
pub const PI_PLUGIN_VTABLE_SYMBOL: &[u8] = b"pi_plugin_vtable_v1\0";

/// Result status codes returned inside [`CResult::status`].
pub const C_RESULT_OK: u32 = 0;
pub const C_RESULT_NONE: u32 = 1;
pub const C_RESULT_ERROR: u32 = 2;
pub const C_RESULT_INVALID_OPTIONS: u32 = 3;
pub const C_RESULT_PANIC: u32 = 4;
pub const C_RESULT_ABORTED: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u32)]
pub enum PluginKindV1 {
    Plugin = 1,
    Provider = 2,
    Channel = 3,
}

impl PluginKindV1 {
    pub const fn from_u32(value: u32) -> Option<Self> {
        match value {
            1 => Some(Self::Plugin),
            2 => Some(Self::Provider),
            3 => Some(Self::Channel),
            _ => None,
        }
    }
}

/// Borrowed byte slice passed across `extern "C"`.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct CSlice {
    pub ptr: *const u8,
    pub len: usize,
}

// SAFETY: `CSlice` only carries a raw pointer + length borrowed for a call or pointing to static data.
unsafe impl Send for CSlice {}
// SAFETY: See `Send` above.
unsafe impl Sync for CSlice {}

impl CSlice {
    pub const fn empty() -> Self {
        Self {
            ptr: ptr::null(),
            len: 0,
        }
    }

    pub const fn from_static(bytes: &'static [u8]) -> Self {
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    pub fn from_slice(bytes: &[u8]) -> Self {
        Self {
            ptr: bytes.as_ptr(),
            len: bytes.len(),
        }
    }

    /// # Safety
    ///
    /// When `len > 0`, `ptr` must be valid for reads of `len` bytes for `'a`.
    pub unsafe fn as_slice<'a>(self) -> &'a [u8] {
        if self.len == 0 || self.ptr.is_null() {
            &[]
        } else {
            // SAFETY: Guaranteed by caller.
            unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
        }
    }
}

unsafe extern "C" fn dealloc_vec_buffer(ptr: *mut u8, len: usize, cap: usize) {
    if !ptr.is_null() && cap > 0 {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // SAFETY: Only pointers created by `COwnedBuffer::from_vec` in this same binary
            // are paired with this `free_fn`.
            let _ = unsafe { Vec::from_raw_parts(ptr, len, cap) };
        }));
    }
}

/// Heap-owned byte buffer freed strictly through its allocating module's `free_fn`.
#[repr(C)]
pub struct COwnedBuffer {
    pub ptr: *mut u8,
    pub len: usize,
    pub cap: usize,
    pub free_fn: Option<unsafe extern "C" fn(*mut u8, usize, usize)>,
}

// SAFETY: Owns an exclusive heap allocation with an allocator-specific destructor.
unsafe impl Send for COwnedBuffer {}
// SAFETY: Shared references only allow immutable slice reads.
unsafe impl Sync for COwnedBuffer {}

impl COwnedBuffer {
    pub const fn empty() -> Self {
        Self {
            ptr: ptr::null_mut(),
            len: 0,
            cap: 0,
            free_fn: None,
        }
    }

    pub fn from_vec(bytes: Vec<u8>) -> Self {
        if bytes.capacity() == 0 {
            return Self::empty();
        }
        let mut bytes = ManuallyDrop::new(bytes);
        Self {
            ptr: bytes.as_mut_ptr(),
            len: bytes.len(),
            cap: bytes.capacity(),
            free_fn: Some(dealloc_vec_buffer),
        }
    }

    pub fn from_string(text: String) -> Self {
        Self::from_vec(text.into_bytes())
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.len == 0 || self.ptr.is_null() {
            &[]
        } else {
            // SAFETY: `ptr` is valid for `len` bytes while `self` is alive.
            unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
        }
    }

    pub fn to_vec(&self) -> Vec<u8> {
        self.as_slice().to_vec()
    }

    pub fn as_str(&self) -> Result<&str, std::str::Utf8Error> {
        std::str::from_utf8(self.as_slice())
    }
}

impl Drop for COwnedBuffer {
    fn drop(&mut self) {
        if let Some(free_fn) = self.free_fn.take() {
            let ptr = self.ptr;
            let len = self.len;
            let cap = self.cap;
            self.ptr = ptr::null_mut();
            self.len = 0;
            self.cap = 0;
            // SAFETY: `free_fn` belongs to the allocator that produced `(ptr, len, cap)`.
            unsafe { free_fn(ptr, len, cap) };
        }
    }
}

/// FFI-safe status + UTF-8/JSON payload envelope.
#[repr(C)]
pub struct CResult {
    pub status: u32,
    pub payload: COwnedBuffer,
}

impl CResult {
    pub fn ok_bytes(bytes: Vec<u8>) -> Self {
        Self {
            status: C_RESULT_OK,
            payload: COwnedBuffer::from_vec(bytes),
        }
    }

    pub fn ok_json(json: impl Into<String>) -> Self {
        Self {
            status: C_RESULT_OK,
            payload: COwnedBuffer::from_string(json.into()),
        }
    }

    pub const fn none() -> Self {
        Self {
            status: C_RESULT_NONE,
            payload: COwnedBuffer::empty(),
        }
    }

    pub fn error(message: impl Into<String>) -> Self {
        Self {
            status: C_RESULT_ERROR,
            payload: COwnedBuffer::from_string(message.into()),
        }
    }

    pub fn invalid_options(message: impl Into<String>) -> Self {
        Self {
            status: C_RESULT_INVALID_OPTIONS,
            payload: COwnedBuffer::from_string(message.into()),
        }
    }

    pub fn panic(message: impl Into<String>) -> Self {
        Self {
            status: C_RESULT_PANIC,
            payload: COwnedBuffer::from_string(message.into()),
        }
    }

    pub fn aborted() -> Self {
        Self {
            status: C_RESULT_ABORTED,
            payload: COwnedBuffer::from_string("aborted".to_string()),
        }
    }

    pub fn is_ok(&self) -> bool {
        self.status == C_RESULT_OK
    }

    pub fn payload_str(&self) -> Result<&str, std::str::Utf8Error> {
        self.payload.as_str()
    }
}

/// Extracts a human-readable message from a `catch_unwind` panic payload.
pub fn panic_payload_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(text) = payload.downcast_ref::<&str>() {
        (*text).to_string()
    } else if let Some(text) = payload.downcast_ref::<String>() {
        text.clone()
    } else {
        "guest plugin panicked across FFI".to_string()
    }
}

/// FFI-safe cooperative cancellation probe.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct CAbortSignal {
    pub user_data: *const c_void,
    pub is_aborted: Option<unsafe extern "C" fn(*const c_void) -> bool>,
}

// SAFETY: The callback is thread-safe by contract and `user_data` outlives the async invocation.
unsafe impl Send for CAbortSignal {}
// SAFETY: See `Send` above.
unsafe impl Sync for CAbortSignal {}

impl CAbortSignal {
    pub const fn never() -> Self {
        Self {
            user_data: ptr::null(),
            is_aborted: None,
        }
    }

    pub fn is_aborted(&self) -> bool {
        match self.is_aborted {
            Some(f) => {
                // SAFETY: Valid for the duration of the FFI invocation.
                unsafe { f(self.user_data) }
            }
            None => false,
        }
    }
}

/// FFI-safe streaming update sink (tool updates, provider stream chunks, etc.).
#[repr(C)]
pub struct CStreamSink {
    pub user_data: *mut c_void,
    pub emit: Option<unsafe extern "C" fn(*mut c_void, CSlice) -> bool>,
    pub drop_fn: Option<unsafe extern "C" fn(*mut c_void)>,
}

// SAFETY: Sink callbacks and owned `user_data` are thread-safe by contract.
unsafe impl Send for CStreamSink {}
// SAFETY: See `Send` above.
unsafe impl Sync for CStreamSink {}

impl CStreamSink {
    pub const fn noop() -> Self {
        Self {
            user_data: ptr::null_mut(),
            emit: None,
            drop_fn: None,
        }
    }

    pub fn emit_bytes(&self, bytes: &[u8]) -> bool {
        match self.emit {
            Some(f) => {
                // SAFETY: `user_data` is valid while `self` is alive.
                unsafe { f(self.user_data, CSlice::from_slice(bytes)) }
            }
            None => true,
        }
    }
}

impl Drop for CStreamSink {
    fn drop(&mut self) {
        if let Some(drop_fn) = self.drop_fn.take() {
            let ptr = self.user_data;
            self.user_data = ptr::null_mut();
            // SAFETY: Runs in the allocating module once when the sink is dropped.
            unsafe { drop_fn(ptr) };
        }
    }
}

// ---- C-ABI Future / Waker bridge (zero-dependency `async-ffi` layout) ----

#[repr(C)]
pub struct FfiWakerVTable {
    pub clone: unsafe extern "C" fn(*const c_void) -> *const FfiWaker,
    pub wake: unsafe extern "C" fn(*const FfiWaker),
    pub wake_by_ref: unsafe extern "C" fn(*const c_void),
    pub drop: unsafe extern "C" fn(*const FfiWaker),
}

#[repr(C)]
pub struct FfiWaker {
    pub data: *const c_void,
    pub vtable: *const FfiWakerVTable,
}

// SAFETY: Mirrors `std::task::Waker`'s `Send + Sync` guarantees across FFI.
unsafe impl Send for FfiWaker {}
// SAFETY: See `Send` above.
unsafe impl Sync for FfiWaker {}

#[repr(C)]
pub struct FfiContext {
    pub waker: *const FfiWaker,
}

#[repr(C, u8)]
pub enum FfiPoll<T> {
    Ready(T),
    Pending,
}

/// FFI-safe type-erased `Send + 'static` future crossing `extern "C"` boundaries.
///
/// Raw `FfiFuture::new` is crate-private so external C-ABI callers must construct futures via
/// [`FfiFuture::new_catching_panic`] or [`FfiFuture::ready`]:
///
/// ```compile_fail
/// use pi_plugin_abi::{CResult, FfiFuture};
/// let _ = FfiFuture::new(async { CResult::none() });
/// ```
#[repr(C)]
pub struct FfiFuture<T> {
    fut: *mut c_void,
    poll: unsafe extern "C" fn(*mut c_void, *mut FfiContext) -> FfiPoll<T>,
    drop: unsafe extern "C" fn(*mut c_void),
}

// SAFETY: `FfiFuture::new` requires `F: Send + 'static`, so moving the boxed future across threads is sound.
unsafe impl<T> Send for FfiFuture<T> {}

unsafe extern "C" fn noop_ffi_clone(_data: *const c_void) -> *const FfiWaker {
    &NOOP_FFI_WAKER
}
unsafe extern "C" fn noop_ffi_wake(_wrapper: *const FfiWaker) {}
unsafe extern "C" fn noop_ffi_wake_by_ref(_data: *const c_void) {}
unsafe extern "C" fn noop_ffi_drop(_wrapper: *const FfiWaker) {}

static NOOP_WAKER_VTABLE: FfiWakerVTable = FfiWakerVTable {
    clone: noop_ffi_clone,
    wake: noop_ffi_wake,
    wake_by_ref: noop_ffi_wake_by_ref,
    drop: noop_ffi_drop,
};

static NOOP_FFI_WAKER: FfiWaker = FfiWaker {
    data: ptr::null(),
    vtable: &NOOP_WAKER_VTABLE,
};

fn waker_to_ffi(waker: &Waker) -> FfiWaker {
    unsafe extern "C" fn ffi_clone(data: *const c_void) -> *const FfiWaker {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // SAFETY: `data` points to a live `Waker` (either stack-borrowed or heap-owned).
            let waker = unsafe { &*(data as *const Waker) };
            let cloned = Box::new(waker.clone());
            let wrapper = Box::new(FfiWaker {
                data: Box::into_raw(cloned) as *const c_void,
                vtable: &HOST_WAKER_VTABLE,
            });
            Box::into_raw(wrapper) as *const FfiWaker
        })) {
            Ok(ptr) => ptr,
            Err(_) => &NOOP_FFI_WAKER,
        }
    }
    unsafe extern "C" fn ffi_wake(wrapper_ptr: *const FfiWaker) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !wrapper_ptr.is_null() {
                // SAFETY: Reclaims BOTH the outer `Box<FfiWaker>` and inner `Box<Waker>` strictly
                // inside the allocating module's allocator!
                let wrapper = unsafe { Box::from_raw(wrapper_ptr as *mut FfiWaker) };
                let waker = unsafe { Box::from_raw(wrapper.data as *mut Waker) };
                waker.wake();
            }
        }));
    }
    unsafe extern "C" fn ffi_wake_by_ref(data: *const c_void) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !data.is_null() {
                // SAFETY: Borrows the live `Waker`.
                let waker = unsafe { &*(data as *const Waker) };
                waker.wake_by_ref();
            }
        }));
    }
    unsafe extern "C" fn ffi_drop(wrapper_ptr: *const FfiWaker) {
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            if !wrapper_ptr.is_null() {
                // SAFETY: Reclaims BOTH the outer `Box<FfiWaker>` and inner `Box<Waker>` strictly
                // inside the allocating module's allocator!
                let wrapper = unsafe { Box::from_raw(wrapper_ptr as *mut FfiWaker) };
                let _ = unsafe { Box::from_raw(wrapper.data as *mut Waker) };
            }
        }));
    }

    static HOST_WAKER_VTABLE: FfiWakerVTable = FfiWakerVTable {
        clone: ffi_clone,
        wake: ffi_wake,
        wake_by_ref: ffi_wake_by_ref,
        drop: ffi_drop,
    };

    FfiWaker {
        data: (waker as *const Waker) as *const c_void,
        vtable: &HOST_WAKER_VTABLE,
    }
}

unsafe fn ffi_waker_to_std(ffi: *const FfiWaker) -> Waker {
    unsafe fn raw_clone(ptr: *const ()) -> RawWaker {
        // SAFETY: `ptr` is `*const FfiWaker` valid while the `Waker` is alive.
        let ffi = unsafe { &*(ptr as *const FfiWaker) };
        let vtable = unsafe { &*ffi.vtable };
        let cloned = unsafe { (vtable.clone)(ffi.data) };
        RawWaker::new(cloned as *const (), &OWNED_RAW_VTABLE)
    }
    unsafe fn raw_wake(ptr: *const ()) {
        // SAFETY: Delegates consuming wake + deallocation of `FfiWaker` strictly to the
        // allocating module's `vtable.wake` (zero cross-allocator free).
        let ffi_ptr = ptr as *const FfiWaker;
        let vtable = unsafe { &*(*ffi_ptr).vtable };
        unsafe { (vtable.wake)(ffi_ptr) };
    }
    unsafe fn raw_wake_by_ref(ptr: *const ()) {
        // SAFETY: Borrows live `FfiWaker`.
        let ffi = unsafe { &*(ptr as *const FfiWaker) };
        let vtable = unsafe { &*ffi.vtable };
        unsafe { (vtable.wake_by_ref)(ffi.data) };
    }
    unsafe fn raw_drop(ptr: *const ()) {
        // SAFETY: Delegates deallocation of `FfiWaker` strictly to the allocating module's
        // `vtable.drop` (zero cross-allocator free).
        let ffi_ptr = ptr as *const FfiWaker;
        let vtable = unsafe { &*(*ffi_ptr).vtable };
        unsafe { (vtable.drop)(ffi_ptr) };
    }
    unsafe fn borrowed_drop(_ptr: *const ()) {}

    static OWNED_RAW_VTABLE: RawWakerVTable =
        RawWakerVTable::new(raw_clone, raw_wake, raw_wake_by_ref, raw_drop);
    static BORROWED_RAW_VTABLE: RawWakerVTable =
        RawWakerVTable::new(raw_clone, raw_wake_by_ref, raw_wake_by_ref, borrowed_drop);

    // SAFETY: `BORROWED_RAW_VTABLE` never drops the stack-pinned host `FfiWaker`; cloning
    // calls `vtable.clone` to produce an owned `FfiWaker` whose `wake`/`drop` run back in the
    // allocating module via `vtable.wake`/`vtable.drop`.
    unsafe { Waker::from_raw(RawWaker::new(ffi as *const (), &BORROWED_RAW_VTABLE)) }
}

impl<T: 'static> FfiFuture<T> {
    /// Wraps any `Send + 'static` Rust future for FFI transport.
    fn new<F>(future: F) -> Self
    where
        F: Future<Output = T> + Send + 'static,
    {
        unsafe extern "C" fn poll_fn<F, T>(
            fut_ptr: *mut c_void,
            ctx_ptr: *mut FfiContext,
        ) -> FfiPoll<T>
        where
            F: Future<Output = T>,
        {
            // SAFETY: `fut_ptr` was created by `Box::into_raw(Box::pin(future))` and stays pinned.
            let pinned = unsafe { Pin::new_unchecked(&mut *(fut_ptr as *mut F)) };
            // SAFETY: `ctx_ptr` points to a live stack `FfiContext` during `poll`.
            let waker = unsafe { ffi_waker_to_std((*ctx_ptr).waker) };
            let mut cx = Context::from_waker(&waker);
            match pinned.poll(&mut cx) {
                Poll::Ready(val) => FfiPoll::Ready(val),
                Poll::Pending => FfiPoll::Pending,
            }
        }

        unsafe extern "C" fn drop_fn<F>(fut_ptr: *mut c_void) {
            if !fut_ptr.is_null() {
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    // SAFETY: Reclaims the box created in `FfiFuture::new`.
                    let _ = unsafe { Box::from_raw(fut_ptr as *mut F) };
                }));
            }
        }

        let boxed = Box::new(future);
        Self {
            fut: Box::into_raw(boxed) as *mut c_void,
            poll: poll_fn::<F, T>,
            drop: drop_fn::<F>,
        }
    }

    pub fn ready(value: T) -> Self
    where
        T: Send + 'static,
    {
        Self::new(std::future::ready(value))
    }
}

impl FfiFuture<CResult> {
    /// Wraps a `CResult`-producing future so any panic during `poll` is caught and returned as
    /// [`CResult::panic`] instead of unwinding across `extern "C"`.
    pub fn new_catching_panic<F>(future: F) -> Self
    where
        F: Future<Output = CResult> + Send + 'static,
    {
        struct CatchPanicFuture<F>(F);

        impl<F: Future<Output = CResult>> Future for CatchPanicFuture<F> {
            type Output = CResult;

            fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<CResult> {
                // SAFETY: Structural pin projection to the sole inner field.
                let inner = unsafe { self.map_unchecked_mut(|s| &mut s.0) };
                match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| inner.poll(cx))) {
                    Ok(poll) => poll,
                    Err(payload) => Poll::Ready(CResult::panic(panic_payload_message(payload))),
                }
            }
        }

        Self::new(CatchPanicFuture(future))
    }
}

impl<T> Future for FfiFuture<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let ffi_waker = waker_to_ffi(cx.waker());
        let mut ffi_ctx = FfiContext {
            waker: &ffi_waker as *const FfiWaker,
        };
        // SAFETY: `self.fut` is owned and pinned until `Drop`.
        match unsafe { (self.poll)(self.fut, &mut ffi_ctx) } {
            FfiPoll::Ready(val) => Poll::Ready(val),
            FfiPoll::Pending => Poll::Pending,
        }
    }
}

impl<T> Drop for FfiFuture<T> {
    fn drop(&mut self) {
        if !self.fut.is_null() {
            let fut = self.fut;
            self.fut = ptr::null_mut();
            // SAFETY: Runs the guest-allocated future's destructor exactly once.
            unsafe { (self.drop)(fut) };
        }
    }
}

// ---- Host & Plugin VTables (v1) ----

/// Host callback table passed to external C-ABI v1 plugins.
///
/// New fields may ONLY be appended at the end; guests check `struct_size` before reading any
/// post-v1 trailing field so older plugins run unmodified on newer hosts.
#[repr(C)]
pub struct HostVTableV1 {
    pub struct_size: usize,
    pub abi_version: u32,
    pub user_data: *mut c_void,
    pub call_host: unsafe extern "C" fn(*mut c_void, CSlice) -> FfiFuture<CResult>,
    pub call_host_sync: unsafe extern "C" fn(*mut c_void, CSlice) -> CResult,
}

// SAFETY: Host implementations guarantee `call_host` and `call_host_sync` are thread-safe.
unsafe impl Send for HostVTableV1 {}
// SAFETY: See `Send` above.
unsafe impl Sync for HostVTableV1 {}

/// Stable C-ABI v1 plugin descriptor & function table exported via `pi_plugin_vtable_v1`.
///
/// New fields may ONLY be appended at the end; hosts validate `struct_size >= PI_PLUGIN_VTABLE_V1_BASE_SIZE`
/// and read trailing optional fields only when `struct_size` covers them.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct PluginVTableV1 {
    pub struct_size: usize,
    pub abi_version: u32,
    pub kind: u32,
    pub id: CSlice,
    pub version: CSlice,
    pub hook_mask: u64,
    pub options_schema: Option<unsafe extern "C" fn() -> COwnedBuffer>,
    pub create: unsafe extern "C" fn(
        prepare_json: CSlice,
        options_json: CSlice,
        host: *const HostVTableV1,
        out_instance: *mut *mut c_void,
    ) -> CResult,
    pub destroy: unsafe extern "C" fn(instance: *mut c_void),
    pub describe: unsafe extern "C" fn(instance: *mut c_void) -> CResult,
    pub invoke_async: unsafe extern "C" fn(
        instance: *mut c_void,
        op_json: CSlice,
        host: *const HostVTableV1,
        signal: CAbortSignal,
        stream: CStreamSink,
    ) -> FfiFuture<CResult>,
    /// Optional trailing v1.1 synchronous invocation entrypoint (used for `Tool::validate_arguments`
    /// and `Tool::security_profile`). Only read when `struct_size >= size_of::<PluginVTableV1>()`.
    pub invoke_sync:
        Option<unsafe extern "C" fn(instance: *mut c_void, op_json: CSlice) -> CResult>,
}

/// Minimum `struct_size` required for a valid base C-ABI v1 `PluginVTableV1` (all fields through `invoke_async`).
pub const PI_PLUGIN_VTABLE_V1_BASE_SIZE: usize = std::mem::offset_of!(PluginVTableV1, invoke_sync);

// SAFETY: `PluginVTableV1` lives in immutable static storage inside the loaded dynamic library.
unsafe impl Send for PluginVTableV1 {}
// SAFETY: See `Send` above.
unsafe impl Sync for PluginVTableV1 {}

/// Exported entrypoint signature for `pi_plugin_vtable_v1`.
pub type PluginVTableFnV1 = unsafe extern "C" fn() -> *const PluginVTableV1;

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use super::*;

    #[test]
    fn owned_buffer_invokes_its_own_free_fn_exactly_once() {
        static FREED: AtomicUsize = AtomicUsize::new(0);
        unsafe extern "C" fn custom_free(_ptr: *mut u8, _len: usize, _cap: usize) {
            FREED.fetch_add(1, Ordering::SeqCst);
        }
        let mut backing = b"hello".to_vec();
        {
            let buf = COwnedBuffer {
                ptr: backing.as_mut_ptr(),
                len: backing.len(),
                cap: backing.capacity(),
                free_fn: Some(custom_free),
            };
            assert_eq!(buf.as_str().unwrap(), "hello");
        }
        assert_eq!(FREED.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn ffi_waker_clone_wake_and_drop_never_free_across_allocators() {
        static CLONES: AtomicUsize = AtomicUsize::new(0);
        static WAKES: AtomicUsize = AtomicUsize::new(0);
        static DROPS: AtomicUsize = AtomicUsize::new(0);

        // Static non-Box `FfiWaker`: if `ffi_waker_to_std` ever called `Box::from_raw`,
        // freeing this static address would abort immediately!
        static STATIC_CLONED: FfiWaker = FfiWaker {
            data: ptr::null(),
            vtable: &CUSTOM_VTABLE,
        };
        unsafe extern "C" fn custom_clone(_data: *const c_void) -> *const FfiWaker {
            CLONES.fetch_add(1, Ordering::SeqCst);
            &STATIC_CLONED
        }
        unsafe extern "C" fn custom_wake(wrapper: *const FfiWaker) {
            assert!(ptr::eq(wrapper, &STATIC_CLONED));
            WAKES.fetch_add(1, Ordering::SeqCst);
        }
        unsafe extern "C" fn custom_wake_by_ref(_data: *const c_void) {
            WAKES.fetch_add(1, Ordering::SeqCst);
        }
        unsafe extern "C" fn custom_drop(wrapper: *const FfiWaker) {
            assert!(ptr::eq(wrapper, &STATIC_CLONED));
            DROPS.fetch_add(1, Ordering::SeqCst);
        }
        static CUSTOM_VTABLE: FfiWakerVTable = FfiWakerVTable {
            clone: custom_clone,
            wake: custom_wake,
            wake_by_ref: custom_wake_by_ref,
            drop: custom_drop,
        };

        let borrowed = unsafe { ffi_waker_to_std(&STATIC_CLONED) };
        let owned_for_wake = borrowed.clone();
        let owned_for_drop = borrowed.clone();
        owned_for_wake.wake();
        drop(owned_for_drop);
        drop(borrowed);

        assert_eq!(CLONES.load(Ordering::SeqCst), 2);
        assert_eq!(WAKES.load(Ordering::SeqCst), 1);
        assert_eq!(DROPS.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn ffi_future_wakes_across_threads_and_catches_panics() {
        let woke = Arc::new(AtomicBool::new(false));
        let woke_bg = Arc::clone(&woke);
        let fut = FfiFuture::new_catching_panic(async move {
            struct YieldOnce(bool, Arc<AtomicBool>);
            impl Future for YieldOnce {
                type Output = ();
                fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
                    if self.0 {
                        Poll::Ready(())
                    } else {
                        self.0 = true;
                        let waker = cx.waker().clone();
                        let flag = Arc::clone(&self.1);
                        std::thread::spawn(move || {
                            flag.store(true, Ordering::SeqCst);
                            waker.wake();
                        });
                        Poll::Pending
                    }
                }
            }
            YieldOnce(false, woke_bg).await;
            CResult::ok_json(r#"{"ok":true}"#)
        });

        let result = block_on_simple(fut);
        assert!(woke.load(Ordering::SeqCst));
        assert!(result.is_ok());
        assert_eq!(result.payload_str().unwrap(), r#"{"ok":true}"#);

        let panicked = FfiFuture::new_catching_panic(async {
            panic!("boom inside future");
        });
        let res = block_on_simple(panicked);
        assert_eq!(res.status, C_RESULT_PANIC);
        assert!(res.payload_str().unwrap().contains("boom inside future"));
    }

    #[test]
    fn ffi_future_new_catching_panic_converts_delayed_and_non_string_poll_panics_into_cresult_panic()
     {
        struct PanicOnSecondPoll(bool);
        impl Future for PanicOnSecondPoll {
            type Output = CResult;

            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<CResult> {
                if self.0 {
                    panic!("{}", format!("delayed poll panic {}", 7));
                }
                self.0 = true;
                cx.waker().wake_by_ref();
                Poll::Pending
            }
        }

        let delayed = block_on_simple(FfiFuture::new_catching_panic(PanicOnSecondPoll(false)));
        assert_eq!(delayed.status, C_RESULT_PANIC);
        assert_eq!(delayed.payload_str().unwrap(), "delayed poll panic 7");

        let non_string = block_on_simple(FfiFuture::new_catching_panic(async {
            std::panic::panic_any(404_u32);
        }));
        assert_eq!(non_string.status, C_RESULT_PANIC);
        assert_eq!(
            non_string.payload_str().unwrap(),
            "guest plugin panicked across FFI"
        );
    }

    fn block_on_simple<F: Future>(fut: F) -> F::Output {
        let mut fut = std::pin::pin!(fut);
        let parked = Arc::new(std::thread::current());
        let waker = {
            fn clone_fn(ptr: *const ()) -> RawWaker {
                let arc = unsafe { Arc::from_raw(ptr as *const std::thread::Thread) };
                let cloned = Arc::clone(&arc);
                let _ = Arc::into_raw(arc);
                RawWaker::new(Arc::into_raw(cloned) as *const (), &VTABLE)
            }
            fn wake_fn(ptr: *const ()) {
                let arc = unsafe { Arc::from_raw(ptr as *const std::thread::Thread) };
                arc.unpark();
            }
            fn wake_ref_fn(ptr: *const ()) {
                let arc = unsafe { Arc::from_raw(ptr as *const std::thread::Thread) };
                arc.unpark();
                let _ = Arc::into_raw(arc);
            }
            fn drop_fn(ptr: *const ()) {
                let _ = unsafe { Arc::from_raw(ptr as *const std::thread::Thread) };
            }
            static VTABLE: RawWakerVTable =
                RawWakerVTable::new(clone_fn, wake_fn, wake_ref_fn, drop_fn);
            unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(parked) as *const (), &VTABLE)) }
        };
        let mut cx = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
                return out;
            }
            std::thread::park();
        }
    }
}
