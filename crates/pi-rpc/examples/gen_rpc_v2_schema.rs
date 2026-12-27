use std::path::PathBuf;

fn main() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root");

    let schema_path = repo_root.join("specs/rpc-v2.schema.json");
    if let Some(parent) = schema_path.parent() {
        std::fs::create_dir_all(parent).expect("create specs dir");
    }
    std::fs::write(&schema_path, pi_rpc::codegen::generate_rpc_v2_json_schema())
        .expect("write specs/rpc-v2.schema.json");

    let ts_path = repo_root.join("packages/rpc-types/index.d.ts");
    if let Some(parent) = ts_path.parent() {
        std::fs::create_dir_all(parent).expect("create packages/rpc-types dir");
    }
    std::fs::write(&ts_path, pi_rpc::codegen::generate_rpc_v2_typescript())
        .expect("write packages/rpc-types/index.d.ts");

    println!(
        "generated {} and {}",
        schema_path.display(),
        ts_path.display()
    );
}
