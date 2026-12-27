//! End-to-end tests for Stable C-ABI v1 (`pi-plugin-abi`) dynamic libraries:
//! additive JSON schema evolution, trailing `HostVTableV1` struct_size growth,
//! guest panic isolation across FFI, guest `tokio::spawn` runtime entry, and
//! content-hashed `/reload` with `PluginVTableV1::destroy`.

use std::path::Path;
use std::process::Command;

use pi_contract::{PrepareContext, ToolContext, ToolUpdateSink};
use pi_core::{AbortHandle, ToolCallId};
use pi_plugin_abi::{
    CAbortSignal, CResult, CSlice, CStreamSink, HostVTableV1, PI_C_ABI_VERSION_V1,
    PI_PLUGIN_VTABLE_SYMBOL, PluginVTableV1,
};
use pi_plugin_manager::loader::{NativePluginLoader, NativePluginLoaderOptions};
use serde_json::value::RawValue;

#[repr(C)]
struct ExtendedHostVTable {
    base: HostVTableV1,
    trailing_future_field: u64,
}

unsafe extern "C" fn dummy_host_call_sync(
    _user_data: *mut std::ffi::c_void,
    _op_json: CSlice,
) -> CResult {
    CResult::ok_json("{}")
}

unsafe extern "C" fn dummy_host_call_async(
    _user_data: *mut std::ffi::c_void,
    _op_json: CSlice,
) -> pi_plugin_abi::FfiFuture<CResult> {
    pi_plugin_abi::FfiFuture::ready(CResult::ok_json("{}"))
}

fn compile_cabi_fixture(
    crate_dir: &Path,
    workspace: &Path,
    cache_dir: &Path,
    echo_prefix: &str,
    destroy_marker: &Path,
) -> std::path::PathBuf {
    std::fs::create_dir_all(crate_dir.join("src")).unwrap();
    let cargo_toml = format!(
        r#"[package]
name = "cabi-v1-fixture"
version = "0.1.0"
edition = "2024"
publish = false

[lib]
crate-type = ["cdylib"]

[dependencies]
pi-contract = {{ path = {:?} }}
pi-core = {{ path = {:?} }}
pi-plugin-manager = {{ path = {:?}, default-features = false, features = ["abi"] }}
tokio = {{ version = "1.54.2", features = ["rt-multi-thread", "time"] }}
serde_json = "1.0.157"

[workspace]
"#,
        workspace.join("crates/pi-contract"),
        workspace.join("crates/pi-core"),
        workspace.join("crates/pi-plugin-manager"),
    );
    std::fs::write(crate_dir.join("Cargo.toml"), cargo_toml).unwrap();
    let lock_src = workspace.join("Cargo.lock");
    if lock_src.is_file() && !crate_dir.join("Cargo.lock").exists() {
        let _ = std::fs::copy(&lock_src, crate_dir.join("Cargo.lock"));
    }

    let lib_rs = format!(
        r##"use std::sync::Arc;
use pi_contract::prelude::*;
use serde_json::value::RawValue;

pub struct CabiV1Fixture;

impl Default for CabiV1Fixture {{
    fn default() -> Self {{
        Self
    }}
}}

impl Drop for CabiV1Fixture {{
    fn drop(&mut self) {{
        let _ = std::fs::write({destroy_marker:?}, "destroyed");
    }}
}}

#[pi_plugin_manager::native_plugin(id = "cabi-v1-fixture")]
impl Plugin for CabiV1Fixture {{
    fn register(&self, context: &mut RegisterContext<'_>) -> Result<()> {{
        context.register_tool(Arc::new(EchoTool));
        context.register_tool(Arc::new(PanicTool));
        context.register_tool(Arc::new(TokioSpawnTool));
        context.register_tool(Arc::new(SecurityValidatedTool));
        context.register_tool(Arc::new(AsyncHostCallTool));
        Ok(())
    }}

    async fn before_agent_start(
        &self,
        _context: AgentPluginContext,
        _event: BeforeAgentStartEvent,
    ) -> std::result::Result<BeforeAgentStartPatch, PluginError> {{
        Ok(BeforeAgentStartPatch {{
            system_prompt: Some("cabi-hook-prompt".to_string()),
            ..BeforeAgentStartPatch::default()
        }})
    }}

    async fn session_before_compact(
        &self,
        _context: &SessionPluginContext,
        _event: &SessionBeforeCompactEvent,
    ) -> std::result::Result<Option<SessionBeforeCompactResult>, PluginError> {{
        Ok(None)
    }}
}}

struct EchoTool;
#[async_trait]
impl Tool for EchoTool {{
    fn spec(&self) -> ToolSpec {{
        ToolSpec {{
            name: "echo_cabi".into(),
            label: "Echo C-ABI".into(),
            description: "Echo input over C-ABI v1".into(),
            parameters: pi_core::json::parse_raw_value(
                br#"{{"type":"object","properties":{{"msg":{{"type":"string"}}}}}}"#,
            )
            .unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }}
    }}
    async fn execute(
        &self,
        _ctx: ToolContext,
        _call_id: ToolCallId,
        args: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> std::result::Result<ToolResult, ToolError> {{
        let val: serde_json::Value = serde_json::from_str(args.get()).unwrap_or_default();
        let msg = val.get("msg").and_then(|v| v.as_str()).unwrap_or("");
        Ok(ToolResult::text(format!("{echo_prefix}:{{msg}}")))
    }}
}}

struct PanicTool;
#[async_trait]
impl Tool for PanicTool {{
    fn spec(&self) -> ToolSpec {{
        ToolSpec {{
            name: "panic_cabi".into(),
            label: "Panic C-ABI".into(),
            description: "Panics inside cdylib".into(),
            parameters: pi_core::json::parse_raw_value(br#"{{"type":"object"}}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }}
    }}
    async fn execute(
        &self,
        _ctx: ToolContext,
        _call_id: ToolCallId,
        _args: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> std::result::Result<ToolResult, ToolError> {{
        panic!("intentional guest panic across C-ABI v1");
    }}
}}

struct TokioSpawnTool;
#[async_trait]
impl Tool for TokioSpawnTool {{
    fn spec(&self) -> ToolSpec {{
        ToolSpec {{
            name: "tokio_spawn_cabi".into(),
            label: "Tokio Spawn C-ABI".into(),
            description: "Spawns a task on guest Tokio runtime".into(),
            parameters: pi_core::json::parse_raw_value(br#"{{"type":"object"}}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }}
    }}
    async fn execute(
        &self,
        _ctx: ToolContext,
        _call_id: ToolCallId,
        _args: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> std::result::Result<ToolResult, ToolError> {{
        let handle = tokio::spawn(async {{
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            "spawned-ok".to_string()
        }});
        let out = handle.await.map_err(|e| ToolError::Execution(e.to_string()))?;
        Ok(ToolResult::text(out))
    }}
}}

struct SecurityValidatedTool;
#[async_trait]
impl Tool for SecurityValidatedTool {{
    fn spec(&self) -> ToolSpec {{
        ToolSpec {{
            name: "security_validated_cabi".into(),
            label: "Security Validated C-ABI".into(),
            description: "Tests security_profile and validate_arguments over C-ABI v1".into(),
            parameters: pi_core::json::parse_raw_value(br#"{{"type":"object"}}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }}
    }}

    fn validate_arguments(&self, input: &Arc<RawValue>) -> std::result::Result<(), ToolError> {{
        let val: serde_json::Value = serde_json::from_str(input.get())
            .map_err(|e| ToolError::InvalidArguments(e.to_string()))?;
        if val.get("forbidden").and_then(|v| v.as_bool()).unwrap_or(false) {{
            return Err(ToolError::InvalidArguments("forbidden argument rejected".into()));
        }}
        Ok(())
    }}

    fn security_profile(&self, args: &RawValue) -> ToolSecurityProfile {{
        let val: serde_json::Value = serde_json::from_str(args.get()).unwrap_or_default();
        let target = val.get("target").and_then(|v| v.as_str()).unwrap_or("default");
        ToolSecurityProfile {{
            effect: ToolEffect::Network,
            target_paths: vec![std::path::PathBuf::from(target)],
            commands: vec!["fetch".to_string()],
        }}
    }}

    async fn execute(
        &self,
        _ctx: ToolContext,
        _call_id: ToolCallId,
        _args: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> std::result::Result<ToolResult, ToolError> {{
        Ok(ToolResult::text("validated-ok"))
    }}
}}

struct AsyncHostCallTool;
#[async_trait]
impl Tool for AsyncHostCallTool {{
    fn spec(&self) -> ToolSpec {{
        ToolSpec {{
            name: "async_host_call_cabi".into(),
            label: "Async Host Call C-ABI".into(),
            description: "Calls host async UI confirm across HostVTableV1".into(),
            parameters: pi_core::json::parse_raw_value(br#"{{"type":"object"}}"#).unwrap(),
            output_schema: None,
            constrained_sampling: None,
            execution_mode: ToolExecutionMode::Parallel,
            prompt_snippet: None,
            prompt_guidelines: Vec::new(),
        }}
    }}

    async fn execute(
        &self,
        ctx: ToolContext,
        _call_id: ToolCallId,
        _args: Arc<RawValue>,
        _updates: ToolUpdateSink,
    ) -> std::result::Result<ToolResult, ToolError> {{
        let answer = ctx
            .ui
            .confirm("Confirm?", "Cross-FFI async wake")
            .await
            .map_err(|e| ToolError::Execution(e.to_string()))?;
        Ok(ToolResult::text(format!("confirm:{{answer:?}}")))
    }}
}}
"##,
    );
    std::fs::write(crate_dir.join("src/lib.rs"), lib_rs).unwrap();

    let output = Command::new(env!("CARGO"))
        .args(["build", "--quiet", "--offline"])
        .arg("--manifest-path")
        .arg(crate_dir.join("Cargo.toml"))
        .arg("--target-dir")
        .arg(cache_dir)
        .output()
        .expect("spawn cargo build for C-ABI v1 fixture");
    assert!(
        output.status.success(),
        "failed to build C-ABI v1 fixture:\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    cache_dir.join("debug").join(format!(
        "{}cabi_v1_fixture{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ))
}

#[tokio::test]
async fn c_abi_v1_plugin_survives_additive_schema_evolution_catches_panic_and_reloads_modified_artifact()
 {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root")
        .canonicalize()
        .unwrap();
    let executable = std::env::current_exe().unwrap();
    let cache_dir = executable
        .parent()
        .and_then(Path::parent)
        .unwrap()
        .join("cabi-v1-fixture-cache");
    let temp = tempfile::tempdir().unwrap();
    let crate_dir = temp.path().join("fixture-crate");
    let agent_dir = temp.path().join("agent");
    let destroy_marker = temp.path().join("destroyed.marker");
    let artifact_path = temp.path().join(format!(
        "{}cabi_v1_fixture{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ));

    // 1. Build v1 fixture & copy to artifact_path
    let built_v1 = compile_cabi_fixture(&crate_dir, &workspace, &cache_dir, "v1", &destroy_marker);
    std::fs::copy(&built_v1, &artifact_path).unwrap();

    let mut options = NativePluginLoaderOptions::new(temp.path(), &agent_dir);
    options.explicit_paths = vec![artifact_path.clone()];
    let loaded = NativePluginLoader::new(options.clone()).discover().unwrap();
    assert_eq!(loaded.plugin_factories().len(), 1);

    let runtime = loaded
        .apply_runtime(pi_agent::PiRuntime::builder())
        .build()
        .expect("build runtime with C-ABI v1 plugin");
    let regs = runtime.registries();
    let echo = regs.tool("echo_cabi").expect("echo_cabi registered");
    let panic_tool = regs.tool("panic_cabi").expect("panic_cabi registered");
    let spawn_tool = regs
        .tool("tokio_spawn_cabi")
        .expect("tokio_spawn_cabi registered");
    let sec_tool = regs
        .tool("security_validated_cabi")
        .expect("security_validated_cabi registered");
    let host_call_tool = regs
        .tool("async_host_call_cabi")
        .expect("async_host_call_cabi registered");

    // 1b. Security profile and validate_arguments must survive C-ABI v1 synchronously
    let sec_args = std::sync::Arc::from(
        RawValue::from_string(r#"{"target":"/tmp/api"}"#.to_string()).unwrap(),
    );
    let profile = sec_tool.security_profile(&sec_args);
    assert_eq!(
        profile.effect,
        pi_contract::ToolEffect::Network,
        "CAbiToolAdapter must forward Tool::security_profile across C-ABI v1"
    );
    assert_eq!(profile.commands, vec!["fetch".to_string()]);
    assert!(sec_tool.validate_arguments(&sec_args).is_ok());
    let bad_sec_args =
        std::sync::Arc::from(RawValue::from_string(r#"{"forbidden":true}"#.to_string()).unwrap());
    let val_err = sec_tool
        .validate_arguments(&bad_sec_args)
        .expect_err("CAbiToolAdapter must forward Tool::validate_arguments across C-ABI v1");
    assert!(val_err.to_string().contains("forbidden argument rejected"));

    // 1c. Unsupported session hooks must be masked out of CAbiPluginAdapter::session_hook_interests
    let raw_plugin = loaded.plugin_factories()[0]
        .create(&PrepareContext::default())
        .unwrap()
        .unwrap();
    assert!(
        !raw_plugin
            .session_hook_interests()
            .contains(pi_contract::SessionHook::BeforeCompact),
        "unsupported session_before_compact must be masked out of CAbiPluginAdapter::session_hook_interests"
    );
    assert!(
        raw_plugin
            .hook_interests()
            .contains(pi_contract::AgentHook::BeforeAgentStart),
        "supported before_agent_start hook must be advertised"
    );
    drop(raw_plugin);

    // 1d. Cross-module HostVTableV1::call_host async waker cloning/waking across cdylib
    {
        struct DelayedConfirmHost;
        impl pi_contract::SessionContextAccess for DelayedConfirmHost {}
        impl pi_contract::ModelsContextAccess for DelayedConfirmHost {}
        #[pi_contract::prelude::async_trait]
        impl pi_contract::UiContextAccess for DelayedConfirmHost {
            fn has_ui(&self) -> std::result::Result<bool, pi_contract::PluginContextError> {
                Ok(false)
            }
            fn has_confirm(&self) -> std::result::Result<bool, pi_contract::PluginContextError> {
                Ok(true)
            }
            async fn ui_confirm(
                &self,
                _title: String,
                _message: String,
            ) -> std::result::Result<Option<bool>, pi_contract::PluginContextError> {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                Ok(Some(true))
            }
        }
        let epoch = pi_contract::PluginContextEpoch::new(std::sync::Arc::new(DelayedConfirmHost));
        let handle = epoch.handle(pi_contract::PluginContextScope::Base);
        let (_a, sig) = AbortHandle::new();
        let (up, _rx) = ToolUpdateSink::channel();
        let parts = pi_contract::ContextParts::new(handle);
        let host_out = host_call_tool
            .execute(
                ToolContext::with_plugin_context(sig, parts),
                ToolCallId::new("c-host"),
                std::sync::Arc::from(RawValue::from_string("{}".to_string()).unwrap()),
                up,
            )
            .await
            .expect("cross-module HostVTableV1::call_host async wake must succeed");
        assert!(
            format!("{host_out:?}").contains("confirm:true"),
            "unexpected host_out: {host_out:?}"
        );
    }

    let (_abort, signal) = AbortHandle::new();
    let (updates, _rx) = ToolUpdateSink::channel();
    let echo_args = RawValue::from_string(r#"{"msg":"hello"}"#.to_string()).unwrap();
    let echo_out = echo
        .execute(
            ToolContext::standalone(signal.clone()),
            ToolCallId::new("c1"),
            std::sync::Arc::from(echo_args),
            updates.clone(),
        )
        .await
        .expect("echo_cabi succeeds");
    assert!(format!("{echo_out:?}").contains("v1:hello"));

    // 2. Guest tokio::spawn succeeds without host TLS
    let empty_args = RawValue::from_string("{}".to_string()).unwrap();
    let spawn_out = spawn_tool
        .execute(
            ToolContext::standalone(signal.clone()),
            ToolCallId::new("c2"),
            std::sync::Arc::from(empty_args.clone()),
            updates.clone(),
        )
        .await
        .expect("tokio_spawn_cabi succeeds across FFI");
    assert!(format!("{spawn_out:?}").contains("spawned-ok"));

    // 3. Guest panic is caught across FFI without aborting host
    let panic_err = panic_tool
        .execute(
            ToolContext::standalone(signal.clone()),
            ToolCallId::new("c3"),
            std::sync::Arc::from(empty_args),
            updates,
        )
        .await
        .expect_err("panic_cabi must return Err instead of unwinding across FFI");
    assert!(
        panic_err.to_string().contains("intentional guest panic"),
        "unexpected panic error: {panic_err}"
    );

    // 4. Direct raw C-ABI v1 call with extended HostVTableV1 (larger struct_size) + additive unknown JSON fields
    {
        let lib = unsafe { libloading::Library::new(&built_v1).unwrap() };
        let sym: libloading::Symbol<'_, unsafe extern "C" fn() -> *const PluginVTableV1> =
            unsafe { lib.get(PI_PLUGIN_VTABLE_SYMBOL).unwrap() };
        let vtable = unsafe { &*sym() };
        assert_eq!(vtable.abi_version, PI_C_ABI_VERSION_V1);

        let extended_host = ExtendedHostVTable {
            base: HostVTableV1 {
                struct_size: std::mem::size_of::<ExtendedHostVTable>(),
                abi_version: PI_C_ABI_VERSION_V1,
                user_data: std::ptr::null_mut(),
                call_host: dummy_host_call_async,
                call_host_sync: dummy_host_call_sync,
            },
            trailing_future_field: 0xDEAD_BEEF,
        };
        let mut instance: *mut std::ffi::c_void = std::ptr::null_mut();
        let create_res = unsafe {
            (vtable.create)(
                CSlice::from_static(br#"{"env":{},"extraFuturePrepareField":true}"#),
                CSlice::from_static(b"{}"),
                (&extended_host.base) as *const HostVTableV1,
                &mut instance,
            )
        };
        assert!(
            create_res.is_ok(),
            "create with extended HostVTableV1 failed"
        );
        assert!(!instance.is_null());

        let invoke_json = serde_json::json!({
            "op": "tool_execute",
            "toolName": "echo_cabi",
            "toolCallId": "c-ext",
            "args": { "msg": "evolved" },
            "futureUnknownEnvelopeField": { "nested": [1, 2, 3] }
        })
        .to_string();
        let invoke_res = unsafe {
            (vtable.invoke_async)(
                instance,
                CSlice::from_slice(invoke_json.as_bytes()),
                (&extended_host.base) as *const HostVTableV1,
                CAbortSignal::never(),
                CStreamSink::noop(),
            )
        }
        .await;
        assert!(
            invoke_res.is_ok(),
            "invoke with additive unknown JSON fields failed: {:?}",
            invoke_res.payload_str()
        );
        assert!(
            invoke_res
                .payload_str()
                .unwrap_or_default()
                .contains("v1:evolved")
        );
        unsafe { (vtable.destroy)(instance) };
    }

    // 5. Drop runtime (must invoke destroy on retired C-ABI instance), rebuild same path -> reload loads v2!
    drop(regs);
    drop(runtime);
    assert!(
        destroy_marker.is_file(),
        "dropping C-ABI v1 plugin instance must invoke PluginVTableV1::destroy"
    );
    let _ = std::fs::remove_file(&destroy_marker);

    let built_v2 = compile_cabi_fixture(&crate_dir, &workspace, &cache_dir, "v2", &destroy_marker);
    std::fs::copy(&built_v2, &artifact_path).unwrap();

    let reloaded = NativePluginLoader::new(options).discover().unwrap();
    let plugin_v2 = reloaded.plugin_factories()[0]
        .create(&PrepareContext::default())
        .unwrap()
        .unwrap();
    let runtime_v2 = reloaded
        .apply_runtime(pi_agent::PiRuntime::builder())
        .build()
        .unwrap();
    let echo_v2 = runtime_v2.registries().tool("echo_cabi").unwrap();
    let (updates2, _rx2) = ToolUpdateSink::channel();
    let echo_args_v2 = RawValue::from_string(r#"{"msg":"reloaded"}"#.to_string()).unwrap();
    let out_v2 = echo_v2
        .execute(
            ToolContext::standalone(signal),
            ToolCallId::new("c4"),
            std::sync::Arc::from(echo_args_v2),
            updates2,
        )
        .await
        .unwrap();
    assert!(
        format!("{out_v2:?}").contains("v2:reloaded"),
        "expected content-hashed reload to load rebuilt v2 artifact, got {out_v2:?}"
    );
    drop(plugin_v2);
    drop(runtime_v2);
}
