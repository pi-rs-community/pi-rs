fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    // Strip the Mach-O `__LINKEDIT` export trie on macOS release builds of the `pi` CLI binary.
    // Native `cdylib` plugins are loaded via explicit constructor symbols and never resolve symbols
    // back out of the `pi` executable, so exporting ~59k Rust symbols only bloats the binary by ~6 MiB.
    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let profile = std::env::var("PROFILE").unwrap_or_default();
    if target_os == "macos" && profile == "release" {
        println!("cargo:rustc-link-arg-bin=pi=-Wl,-exported_symbol,_main");
    }
}
