#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    match pi_daemon_bin::run_from_env_with_exit_code().await {
        Ok(0) => {}
        Ok(code) => std::process::exit(code),
        Err(error) => {
            eprintln!("pi-daemon: {error}");
            std::process::exit(1);
        }
    }
}
