//! Slash commands for Hermes durable memory management (`/memory`, `/memory-insights`,
//! `/memory-preview-context`, `/memory-consolidate`, `/memory-pin`).

use std::sync::Arc;

use async_trait::async_trait;
use pi_contract::{
    Command, CommandContext, CommandError, CommandOutcome, CommandSpec, NoticeLevel,
    RegisterContext,
};

use crate::hermes::config::{STANDING_MAX_CHARS, STANDING_MAX_ENTRIES, char_len, char_prefix};
use crate::hermes::core_memory::{CoreMemoryStore, standing::StandingInstructions};
use crate::hermes::model::MemoryTarget;
use crate::hermes::providers::MemoryCoordinator;

pub(crate) struct CommandServices {
    pub(crate) core_memory: Arc<CoreMemoryStore>,
    pub(crate) coordinator: Arc<MemoryCoordinator>,
}

pub(crate) fn register(
    context: &mut RegisterContext<'_>,
    services: CommandServices,
) -> pi_contract::Result<()> {
    let mut kinds = vec![
        Kind::Memory,
        Kind::Consolidate,
        Kind::Insights,
        Kind::Preview,
    ];
    if services.core_memory.standing().is_some() {
        kinds.push(Kind::Pin);
    }
    for kind in kinds {
        context.register_command(Arc::new(MemoryCommand {
            core_memory: Arc::clone(&services.core_memory),
            coordinator: Arc::clone(&services.coordinator),
            kind,
        }))?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Kind {
    Memory,
    Consolidate,
    Insights,
    Preview,
    Pin,
}

struct MemoryCommand {
    core_memory: Arc<CoreMemoryStore>,
    coordinator: Arc<MemoryCoordinator>,
    kind: Kind,
}

#[async_trait]
impl Command for MemoryCommand {
    fn spec(&self) -> CommandSpec {
        let (name, description, hint) = match self.kind {
            Kind::Memory => (
                "memory",
                "Manage pending memory approvals and inspect memory status",
                Some("[pending | approve <id|all> | reject <id|all> | status]"),
            ),
            Kind::Consolidate => (
                "memory-consolidate",
                "Consolidate persistent memory to free capacity",
                None,
            ),
            Kind::Insights => (
                "memory-insights",
                "Show entries stored in persistent Hermes memory",
                None,
            ),
            Kind::Preview => (
                "memory-preview-context",
                "Preview frozen Hermes memory prompt blocks",
                None,
            ),
            Kind::Pin => (
                "memory-pin",
                "Pin a standing instruction injected into every session",
                Some("[list | remove <n> | clear | <instruction>]"),
            ),
        };
        CommandSpec {
            name: name.to_string(),
            description: description.to_string(),
            argument_hint: hint.map(str::to_string),
        }
    }

    async fn execute(
        &self,
        ctx: CommandContext,
        arguments: String,
    ) -> Result<CommandOutcome, CommandError> {
        ctx.signal().check().map_err(|_| CommandError::Aborted)?;
        let args = arguments.trim();
        match self.kind {
            Kind::Memory => manage_memory(&ctx, &self.core_memory, &self.coordinator, args)?,
            Kind::Insights => show_insights(&ctx, &self.core_memory, &self.coordinator)?,
            Kind::Preview => {
                let blocks = self.core_memory.prompt_contributions();
                let body = if blocks.is_empty() {
                    "No frozen Hermes memory blocks are currently active.".to_string()
                } else {
                    blocks
                        .iter()
                        .map(|b| b.text.as_str())
                        .collect::<Vec<_>>()
                        .join("\n\n")
                };
                ctx.ui.notify(NoticeLevel::Info, body)?;
            }
            Kind::Consolidate => {
                let target = if args.eq_ignore_ascii_case("user") {
                    MemoryTarget::User
                } else {
                    MemoryTarget::Memory
                };
                let count = self.core_memory.entries(target).map_err(exec_err)?.len();
                return Ok(CommandOutcome::TransformInput(format!(
                    "Consolidate overlapping or stale entries in `{}` memory ({count} entries) using one atomic memory(target='{}', operations=[...]) call.",
                    target.as_str(),
                    target.as_str()
                )));
            }
            Kind::Pin => match self.core_memory.standing() {
                Some(standing) => handle_pin(&ctx, standing, args)?,
                None => {
                    ctx.ui.notify(
                        NoticeLevel::Warning,
                        "Standing instructions are disabled in Hermes config.",
                    )?;
                }
            },
        }
        Ok(CommandOutcome::Handled)
    }
}

fn manage_memory(
    ctx: &CommandContext,
    store: &CoreMemoryStore,
    coordinator: &MemoryCoordinator,
    arguments: &str,
) -> Result<(), CommandError> {
    let mut parts = arguments.split_whitespace();
    match parts.next().unwrap_or("status") {
        "status" => show_insights(ctx, store, coordinator),
        "pending" => {
            let pending = store.approval().list().map_err(exec_err)?;
            let msg = if pending.is_empty() {
                "No pending memory approvals.".to_string()
            } else {
                let lines: Vec<_> = pending
                    .iter()
                    .map(|p| {
                        format!(
                            "- `{}` [{} / {}]: {}",
                            p.id,
                            p.target.as_str(),
                            p.reason,
                            p.summary
                        )
                    })
                    .collect();
                format!(
                    "Pending memory changes ({}):\n{}",
                    pending.len(),
                    lines.join("\n")
                )
            };
            notify(ctx, NoticeLevel::Info, msg)
        }
        "approve" => match parts.next().unwrap_or("") {
            "" => notify(ctx, NoticeLevel::Warning, "Usage: /memory approve <id|all>"),
            "all" => {
                let outcomes = store.approval().approve_all(store).map_err(exec_err)?;
                let approved = outcomes.iter().filter(|(_, r)| r.success).count();
                notify(
                    ctx,
                    NoticeLevel::Info,
                    format!("Approved {approved} pending memory change(s)."),
                )
            }
            id => {
                let (_, res) = store.approval().approve(id, store).map_err(exec_err)?;
                let level = if res.success {
                    NoticeLevel::Info
                } else {
                    NoticeLevel::Warning
                };
                notify(
                    ctx,
                    level,
                    res.message
                        .or(res.error)
                        .unwrap_or_else(|| format!("Processed approval {id}")),
                )
            }
        },
        "reject" => match parts.next().unwrap_or("") {
            "" => notify(ctx, NoticeLevel::Warning, "Usage: /memory reject <id|all>"),
            "all" => {
                let n = store.approval().reject_all().map_err(exec_err)?;
                notify(
                    ctx,
                    NoticeLevel::Info,
                    format!("Rejected {n} pending memory change(s)."),
                )
            }
            id => match store.approval().reject(id) {
                Ok(_) => notify(
                    ctx,
                    NoticeLevel::Info,
                    format!("Rejected pending memory change `{id}`."),
                ),
                Err(err) => notify(ctx, NoticeLevel::Warning, err.to_string()),
            },
        },
        other => notify(
            ctx,
            NoticeLevel::Warning,
            format!("Unknown /memory subcommand `{other}`."),
        ),
    }
}

fn show_insights(
    ctx: &CommandContext,
    store: &CoreMemoryStore,
    coordinator: &MemoryCoordinator,
) -> Result<(), CommandError> {
    let mem = store.entries(MemoryTarget::Memory).map_err(exec_err)?;
    let user = store.entries(MemoryTarget::User).map_err(exec_err)?;
    let pending = store.approval().list().map_err(exec_err)?;
    let mut lines = vec![
        format!("Hermes Memory ({})", store.global_dir().display()),
        format!(
            "- MEMORY.md: {} entries ({}/{} chars)",
            mem.len(),
            char_len(&mem.join("\n§\n")),
            store.config().memory_char_limit
        ),
        format!(
            "- USER.md: {} entries ({}/{} chars)",
            user.len(),
            char_len(&user.join("\n§\n")),
            store.config().user_char_limit
        ),
        format!("- Pending approvals: {}", pending.len()),
        format!("- External provider: {}", coordinator.status_summary()),
    ];
    for (idx, entry) in mem.iter().take(5).enumerate() {
        let short = if char_len(entry) <= 90 {
            entry.clone()
        } else {
            format!("{}...", char_prefix(entry, 90))
        };
        lines.push(format!("  {}. {short}", idx + 1));
    }
    notify(ctx, NoticeLevel::Info, lines.join("\n"))
}

fn handle_pin(
    ctx: &CommandContext,
    standing: &StandingInstructions,
    args: &str,
) -> Result<(), CommandError> {
    if args.is_empty() || args == "list" {
        let entries = standing.list();
        if entries.is_empty() {
            return notify(ctx, NoticeLevel::Info, "No standing instructions pinned.");
        }
        let body = entries
            .iter()
            .enumerate()
            .map(|(i, t)| format!("{}. {t}", i + 1))
            .collect::<Vec<_>>()
            .join("\n");
        return notify(
            ctx,
            NoticeLevel::Info,
            format!(
                "Standing instructions ({}/{STANDING_MAX_ENTRIES}, max {STANDING_MAX_CHARS} chars):\n{body}",
                entries.len()
            ),
        );
    }
    if args == "clear" {
        standing.clear().map_err(exec_err)?;
        return notify(ctx, NoticeLevel::Info, "Cleared all standing instructions.");
    }
    if let Some(rest) = args.strip_prefix("remove ") {
        let idx: usize = rest.trim().parse().map_err(|_| {
            CommandError::Execution("Usage: /memory-pin remove <1-based-index>".into())
        })?;
        let removed = standing.remove(idx).map_err(exec_err)?;
        return notify(ctx, NoticeLevel::Info, removed);
    }
    let msg = standing.add(args).map_err(exec_err)?;
    notify(ctx, NoticeLevel::Info, msg)
}

fn notify(
    ctx: &CommandContext,
    level: NoticeLevel,
    msg: impl Into<String>,
) -> Result<(), CommandError> {
    ctx.ui.notify(level, msg.into())?;
    Ok(())
}

fn exec_err(err: impl std::fmt::Display) -> CommandError {
    CommandError::Execution(err.to_string())
}
