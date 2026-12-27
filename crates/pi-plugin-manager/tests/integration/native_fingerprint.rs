use pi_plugin_abi::{PI_C_ABI_VERSION_V1, PluginVTableV1};
use pi_plugin_manager::loader::{NativePluginError, NativePluginLoader, NativePluginLoaderOptions};
use pi_plugin_manager::native::NATIVE_PLUGIN_ABI_VERSION;

fn compile_raw_cdylib(temp: &std::path::Path, stem: &str, code: &str) -> std::path::PathBuf {
    let source = temp.join(format!("{stem}.rs"));
    std::fs::write(&source, code).unwrap();
    let artifact = temp.join(format!(
        "{}{stem}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ));
    let compiled =
        std::process::Command::new(std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into()))
            .args(["--edition=2024", "--crate-type=cdylib"])
            .arg(&source)
            .arg("-o")
            .arg(&artifact)
            .output()
            .unwrap();
    assert!(
        compiled.status.success(),
        "{}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    artifact
}

#[test]
fn rejects_mismatched_c_abi_version_before_reading_full_vtable() {
    let temp = tempfile::tempdir().unwrap();
    for bad_abi in [0_u32, 2_u32, 53_u32] {
        let code = format!(
            r#"
#[repr(C)]
pub struct PrefixVTable {{
    struct_size: usize,
    abi_version: u32,
}}
static VTABLE: PrefixVTable = PrefixVTable {{
    struct_size: core::mem::size_of::<PrefixVTable>(),
    abi_version: {bad_abi},
}};
#[unsafe(no_mangle)]
pub extern "C" fn pi_plugin_vtable_v1() -> *const PrefixVTable {{ &VTABLE }}
"#
        );
        let artifact = compile_raw_cdylib(temp.path(), &format!("bad_abi_{bad_abi}"), &code);
        let mut options = NativePluginLoaderOptions::new(temp.path(), temp.path().join("agent"));
        options.explicit_paths.push(artifact);
        let error = match NativePluginLoader::new(options).discover() {
            Ok(_) => panic!("mismatched C-ABI v{bad_abi} plugin loaded"),
            Err(error) => error,
        };
        assert!(matches!(
            error,
            NativePluginError::AbiMismatch {
                expected: PI_C_ABI_VERSION_V1,
                actual,
                ..
            } if actual == bad_abi
        ));
    }
    assert_eq!(NATIVE_PLUGIN_ABI_VERSION, PI_C_ABI_VERSION_V1);
}

#[test]
fn rejects_truncated_vtable_struct_size() {
    let temp = tempfile::tempdir().unwrap();
    let truncated_size = std::mem::size_of::<PluginVTableV1>() - 8;
    let code = format!(
        r#"
#[repr(C)]
pub struct TruncatedVTable {{
    struct_size: usize,
    abi_version: u32,
}}
static VTABLE: TruncatedVTable = TruncatedVTable {{
    struct_size: {truncated_size},
    abi_version: {PI_C_ABI_VERSION_V1},
}};
#[unsafe(no_mangle)]
pub extern "C" fn pi_plugin_vtable_v1() -> *const TruncatedVTable {{ &VTABLE }}
"#
    );
    let artifact = compile_raw_cdylib(temp.path(), "truncated_vtable", &code);
    let mut options = NativePluginLoaderOptions::new(temp.path(), temp.path().join("agent"));
    options.explicit_paths.push(artifact);
    let error = match NativePluginLoader::new(options).discover() {
        Ok(_) => panic!("truncated vtable plugin loaded"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        NativePluginError::InvalidDescriptor {
            field: "struct_size",
            ..
        }
    ));
}

#[test]
fn rejects_legacy_descriptor_only_cdylib_missing_vtable_symbol() {
    let temp = tempfile::tempdir().unwrap();
    let code = r#"
#[unsafe(no_mangle)]
pub extern "C" fn pi_plugin_descriptor_v1() -> *const u8 { core::ptr::null() }
"#;
    let artifact = compile_raw_cdylib(temp.path(), "legacy_rust_abi", code);
    let mut options = NativePluginLoaderOptions::new(temp.path(), temp.path().join("agent"));
    options.explicit_paths.push(artifact);
    let error = match NativePluginLoader::new(options).discover() {
        Ok(_) => panic!("legacy Rust-ABI descriptor-only plugin loaded"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        NativePluginError::MissingSymbol {
            symbol: "pi_plugin_vtable_v1",
            ..
        }
    ));
}
