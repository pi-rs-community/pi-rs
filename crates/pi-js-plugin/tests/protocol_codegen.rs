use std::path::PathBuf;

#[test]
fn js_protocol_typescript_declarations_are_in_sync() {
    let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root")
        .to_path_buf();
    let target = workspace_root.join("packages/pi/src/protocol/generated.ts");
    let rendered = pi_js_plugin::codegen::render_js_protocol_typescript();
    if std::env::var_os("PI_JS_UPDATE_SCHEMA").is_some() {
        std::fs::write(&target, &rendered).expect("write generated.ts");
    }
    let existing = std::fs::read_to_string(&target)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", target.display()));
    assert_eq!(
        existing, rendered,
        "packages/pi/src/protocol/generated.ts drifted from Rust schemars definitions; run `PI_JS_UPDATE_SCHEMA=1 cargo test -p pi-js-plugin --test protocol_codegen`"
    );
}
