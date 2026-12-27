use pi_coding::memory_cli::MemoryAction;

use crate::cli::{Cli, MemoryCommand, resolve_app_config};

pub(crate) async fn run_memory(cli: &Cli, command: &MemoryCommand) -> Result<i32, String> {
    let action = match command {
        MemoryCommand::Status { json } => MemoryAction::Status { json: *json },
        MemoryCommand::Dream {
            force,
            focus,
            dry_run,
            json,
        } => MemoryAction::Dream {
            force: *force,
            focus: focus.clone(),
            dry_run: *dry_run,
            json: *json,
        },
        MemoryCommand::Apply { run_id, json } => MemoryAction::Apply {
            run_id: run_id.clone(),
            json: *json,
        },
        MemoryCommand::Discard { run_id, json } => MemoryAction::Discard {
            run_id: run_id.clone(),
            json: *json,
        },
        MemoryCommand::History { json } => MemoryAction::History { json: *json },
        MemoryCommand::Rollback {
            target_revision,
            json,
        } => MemoryAction::Rollback {
            target_revision: *target_revision,
            json: *json,
        },
    };
    pi_coding::memory_cli::run_memory(cli.agent_dir.clone(), resolve_app_config(cli), &action).await
}
