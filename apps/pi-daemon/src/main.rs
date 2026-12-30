fn main() {
    dotenvy::dotenv().ok();
    // SAFETY: `scrub_api_key_override_env` runs on the main thread before building
    // the multi-threaded Tokio runtime or spawning any background worker threads.
    unsafe {
        pi_daemon_bin::scrub_api_key_override_env();
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|error| {
            eprintln!("pi-daemon: failed to initialize Tokio runtime: {error}");
            std::process::exit(1);
        });
    match runtime.block_on(pi_daemon_bin::run_from_env_with_exit_code()) {
        Ok(0) => {}
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("pi-daemon: {error}");
            std::process::exit(1);
        }
    }
}
