use crate::cli::{Cli, resolve_app_config};

pub(crate) async fn run(cli: &Cli, json_output: bool) -> Result<i32, String> {
    let config = resolve_app_config(cli)?;
    pi_coding::doctor::run(
        &config,
        cli.provider.clone(),
        cli.model.clone(),
        json_output,
    )
    .await
}
