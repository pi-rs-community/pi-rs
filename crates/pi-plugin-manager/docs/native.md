# Native plugins with Stable C-ABI v1 (`pi-plugin-abi`)

External dynamic (`cdylib`) plugins for `pi-rs` target **Stable C-ABI v1** (`PI_C_ABI_VERSION_V1 = 1`),
defined in the zero-dependency [`crates/pi-plugin-abi`](../../pi-plugin-abi) crate.

## Create a plugin / 创建插件

```bash
pi plugin new hello --kind plugin
pi --cwd hello plugin package
pi plugin verify hello/dist
pi plugin install ./hello/dist
```

Export macros (`#[pi_plugin_manager::native_plugin]`, `#[pi_plugin_manager::native_provider]`,
`#[pi_plugin_manager::channel]`) emit a single C-ABI v1 symbol:

```c
const PluginVTableV1* pi_plugin_vtable_v1(void);
```

## ABI Stability & Isolation Guarantees

1. **No Rust-ABI Coupling / No Build Fingerprint Lock:**
   - Every function crossing `cdylib` boundaries uses `extern "C"` and `#[repr(C)]` types (`CSlice`,
     `COwnedBuffer`, `CResult`, `CAbortSignal`, `CStreamSink`, `FfiFuture<CResult>`, `HostVTableV1`,
     `PluginVTableV1`).
   - `COwnedBuffer` always carries its allocating module's `free_fn`.
   - `HostVTableV1` and `PluginVTableV1` start with `struct_size` + `abi_version` so future minor
     revisions may append fields without breaking older binaries.
   - All wire JSON payloads ignore unknown fields (additive schema evolution).
2. **Panic Isolation:**
   - Every `extern "C"` entrypoint and `FfiFuture::poll` runs inside `catch_unwind`. Panics return
     `C_RESULT_PANIC` (`PluginError::Faulted`) instead of unwinding across FFI.
3. **Independent Guest Tokio Runtime:**
   - Guest plugins enter a lazy plugin-local Tokio runtime on every sync entrypoint and `FfiFuture::poll`
     so `tokio::spawn`, timers, and `reqwest` work without sharing host Tokio TLS.
4. **Content-Hashed Staging, Integrity Pinning & Clean `/reload`:**
   - Artifacts are snapshotted under `<agent-dir>/cache/plugins/artifacts/<sha256>/<filename>` (with
     bounded retention of inactive staged artifact directories across reloads) and pinned in process
     memory (`ManuallyDrop<Library>`). Dropping a plugin generation invokes
     `PluginVTableV1::destroy` on retired instances; rebuilding an artifact produces a new digest
     and loads cleanly on `/reload`.
   - Remote plugin fetches reject HTTPS→HTTP downgrade redirects on every hop and verify optional
     pinned `sha256` digests and Ed25519 publisher signatures declared in `pi-plugin-release.json` or
     `PluginIntent`.
5. **External UI Surface:**
   - External dynamic plugins render UI strictly through serializable `Presentation` and
     `UiSurfaceFrame` messages over `HostVTableV1` (see `examples/native-ui.rs` and
     `examples/native-ratatui.rs`). First-party `TuiPlugin` implementations (`tidy`, `starline`)
     remain statically linked via `pi-tui-sdk`.
6. **Guest Host-Context Capability Scope (C-ABI v1):**
   - `GuestPluginContext` intentionally bridges `UiContextAccess` (`notify`, `set_status`,
     `surface`, and interactive `confirm`/`select`/`input` dialogs) alongside tool, command,
     provider, channel, and lifecycle hook callbacks over `HostVTableV1`. Host-internal
     `SessionContextAccess` (`ctx.session()`) and `ModelsContextAccess` (`ctx.models()`) are
     intentionally omitted from `HostVTableV1` in C-ABI v1 and return
     `PluginContextError::Unavailable` inside external C-ABI guests.
