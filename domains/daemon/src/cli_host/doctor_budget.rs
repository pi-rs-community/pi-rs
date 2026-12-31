use std::fs;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;

use crate::redact_sensitive_text;
use pi_plugin_budget::{
    AgentDirSubscriptionClassifier, BudgetConfigStore, BudgetRule, BudgetService, BudgetStore,
    ConfigLoadState, FileBudgetConfigStore, InMemoryBudgetStore, ResolvedCycle, SqliteBudgetStore,
    SystemClock, resolve_rule_cycle, resolve_timezone,
};

use super::doctor::{CheckLevel, DoctorCheck, escalate};

pub(super) fn check_budget(agent_dir: &Path, known_secrets: &[String]) -> DoctorCheck {
    let budget_json = agent_dir.join("budget.json");
    let budget_db = agent_dir.join("budget.db");

    for (path, label) in [(&budget_json, "budget.json"), (&budget_db, "budget.db")] {
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return DoctorCheck {
                        id: "budget".into(),
                        status: CheckLevel::Fail,
                        summary: format!(
                            "{label} ({}) must not be a symbolic link",
                            path.display()
                        ),
                        details: Vec::new(),
                    };
                }
                if !meta.is_file() {
                    return DoctorCheck {
                        id: "budget".into(),
                        status: CheckLevel::Fail,
                        summary: format!("{label} ({}) is not a regular file", path.display()),
                        details: Vec::new(),
                    };
                }
            }
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => {
                return DoctorCheck {
                    id: "budget".into(),
                    status: CheckLevel::Fail,
                    summary: format!("failed inspecting {label} ({}): {err}", path.display()),
                    details: Vec::new(),
                };
            }
        }
    }

    let config_store = Arc::new(FileBudgetConfigStore::new(&budget_json));
    let db_exists = budget_db.is_file();

    match config_store.load() {
        ConfigLoadState::FailedStartup(err) => DoctorCheck {
            id: "budget".into(),
            status: CheckLevel::Fail,
            summary: format!(
                "budget config error (budget gate fails closed): {}",
                redact_sensitive_text(&err, known_secrets)
            ),
            details: Vec::new(),
        },
        ConfigLoadState::Inactive => {
            if db_exists {
                if let Err(err) = SqliteBudgetStore::open_readonly(&budget_db) {
                    return DoctorCheck {
                        id: "budget".into(),
                        status: CheckLevel::Fail,
                        summary: format!(
                            "budget.db validation failed: {}",
                            redact_sensitive_text(&err, known_secrets)
                        ),
                        details: Vec::new(),
                    };
                }
                DoctorCheck {
                    id: "budget".into(),
                    status: CheckLevel::Pass,
                    summary: "budget gate inactive (budget.db verified healthy)".to_owned(),
                    details: Vec::new(),
                }
            } else {
                DoctorCheck {
                    id: "budget".into(),
                    status: CheckLevel::Pass,
                    summary: "budget gate inactive (no budget.json configured)".to_owned(),
                    details: Vec::new(),
                }
            }
        }
        ConfigLoadState::Active {
            config: budget_cfg,
            stale_warning,
        } => {
            let store: Arc<dyn BudgetStore> = if db_exists {
                match SqliteBudgetStore::open_readonly(&budget_db) {
                    Ok(ro) => Arc::new(ro),
                    Err(err) => {
                        return DoctorCheck {
                            id: "budget".into(),
                            status: CheckLevel::Fail,
                            summary: format!(
                                "budget.db validation failed (budget gate fails closed): {}",
                                redact_sensitive_text(&err, known_secrets)
                            ),
                            details: Vec::new(),
                        };
                    }
                }
            } else {
                Arc::new(InMemoryBudgetStore::new())
            };

            let tz = match resolve_timezone(budget_cfg.timezone.as_deref()) {
                Ok(tz) => tz,
                Err(err) => {
                    return DoctorCheck {
                        id: "budget".into(),
                        status: CheckLevel::Fail,
                        summary: format!(
                            "invalid budget timezone: {}",
                            redact_sensitive_text(&err, known_secrets)
                        ),
                        details: Vec::new(),
                    };
                }
            };

            let clock = Arc::new(SystemClock);
            let now_ms = pi_plugin_budget::Clock::now_ms(clock.as_ref());
            let service = BudgetService::new(
                config_store,
                Ok(Arc::clone(&store)),
                clock,
                Arc::new(AgentDirSubscriptionClassifier::new(agent_dir)),
            );

            let mut status = CheckLevel::Pass;
            let mut details = Vec::new();
            if let Some(warn) = stale_warning {
                escalate(&mut status, CheckLevel::Warn);
                details.push(redact_sensitive_text(&warn, known_secrets));
            }
            if !db_exists {
                details.push("budget.db not created yet ($0.00 recorded spend)".to_owned());
            }

            let mut max_pct = 0.0_f64;
            let mut circuit_breaker = false;
            let mut eval_rules: Vec<(String, String, Option<&str>, &BudgetRule)> = Vec::new();
            if let Some(ref g) = budget_cfg.global {
                eval_rules.push(("global".to_owned(), "global".to_owned(), None, g));
            }
            for (provider_id, rule) in &budget_cfg.providers {
                eval_rules.push((
                    format!("provider:{provider_id}"),
                    format!("provider '{provider_id}'"),
                    Some(provider_id.as_str()),
                    rule,
                ));
            }

            for (scope_key, scope_label, provider_filter, rule) in eval_rules {
                match resolve_rule_cycle(rule, &tz, now_ms) {
                    Err(err) => {
                        return DoctorCheck {
                            id: "budget".into(),
                            status: CheckLevel::Fail,
                            summary: format!(
                                "invalid budget rule ({scope_label}): {}",
                                redact_sensitive_text(&err, known_secrets)
                            ),
                            details,
                        };
                    }
                    Ok(ResolvedCycle::Scheduled { start_label, .. }) => {
                        details.push(format!(
                            "{scope_label}: scheduled (starts {start_label}), limit ${:.2}",
                            rule.limit_usd
                        ));
                    }
                    Ok(ResolvedCycle::Expired { ended_label, .. }) => {
                        escalate(&mut status, CheckLevel::Warn);
                        circuit_breaker = true;
                        details.push(format!(
                            "{scope_label}: cycle expired on {ended_label} (autoRenew=false) — circuit breaker active"
                        ));
                    }
                    Ok(ResolvedCycle::Active(cycle)) => {
                        let raw_spend = match store.sum_spend(
                            provider_filter,
                            cycle.start_ms,
                            cycle.end_exclusive_ms,
                        ) {
                            Ok(v) => v,
                            Err(err) => {
                                return DoctorCheck {
                                    id: "budget".into(),
                                    status: CheckLevel::Fail,
                                    summary: format!(
                                        "budget ledger query failed: {}",
                                        redact_sensitive_text(&err, known_secrets)
                                    ),
                                    details,
                                };
                            }
                        };
                        let cal = match store.sum_calibrations(&scope_key, cycle.start_ms) {
                            Ok(v) => v,
                            Err(err) => {
                                return DoctorCheck {
                                    id: "budget".into(),
                                    status: CheckLevel::Fail,
                                    summary: format!(
                                        "budget calibration query failed: {}",
                                        redact_sensitive_text(&err, known_secrets)
                                    ),
                                    details,
                                };
                            }
                        };
                        let cycle_spend = (raw_spend + cal).max(0.0);
                        let cycle_pct = if rule.limit_usd > 0.0 {
                            (cycle_spend / rule.limit_usd) * 100.0
                        } else {
                            100.0
                        };
                        max_pct = max_pct.max(cycle_pct);
                        if cycle_pct >= 100.0 {
                            escalate(&mut status, CheckLevel::Warn);
                            circuit_breaker = true;
                            details.push(format!(
                                "{scope_label}: ${cycle_spend:.2} / ${:.2} ({cycle_pct:.0}%) — circuit breaker triggered (>= 100%)",
                                rule.limit_usd
                            ));
                        } else if cycle_pct >= 80.0 || cycle_pct >= budget_cfg.warn_at * 100.0 {
                            escalate(&mut status, CheckLevel::Warn);
                            details.push(format!(
                                "{scope_label}: ${cycle_spend:.2} / ${:.2} ({cycle_pct:.0}%) — warning threshold reached",
                                rule.limit_usd
                            ));
                        }

                        if let (Some(win), Some((w_start, w_end))) =
                            (&rule.window, cycle.window_bounds)
                        {
                            let w_end_excl = w_end.saturating_add(1).min(cycle.end_exclusive_ms);
                            if let Ok(w_raw) = store.sum_spend(provider_filter, w_start, w_end_excl)
                            {
                                let w_spend = w_raw.max(0.0);
                                let w_pct = if win.limit_usd > 0.0 {
                                    (w_spend / win.limit_usd) * 100.0
                                } else {
                                    100.0
                                };
                                max_pct = max_pct.max(w_pct);
                                if w_pct >= 100.0 {
                                    escalate(&mut status, CheckLevel::Warn);
                                    circuit_breaker = true;
                                    details.push(format!(
                                        "{scope_label} {} window: ${w_spend:.2} / ${:.2} ({w_pct:.0}%) — circuit breaker triggered",
                                        win.length, win.limit_usd
                                    ));
                                } else if w_pct >= 80.0 || w_pct >= budget_cfg.warn_at * 100.0 {
                                    escalate(&mut status, CheckLevel::Warn);
                                    details.push(format!(
                                        "{scope_label} {} window: ${w_spend:.2} / ${:.2} ({w_pct:.0}%)",
                                        win.length, win.limit_usd
                                    ));
                                }
                            }
                        }
                    }
                }
            }

            if let Ok(report_text) = service.status_report() {
                for line in report_text.lines() {
                    let trimmed = line.trim();
                    if trimmed.is_empty()
                        || trimmed.starts_with("Budget gate:")
                        || trimmed.starts_with("Warning:")
                    {
                        continue;
                    }
                    let clean = redact_sensitive_text(trimmed, known_secrets);
                    if !clean.is_empty() && !details.contains(&clean) {
                        details.push(clean);
                    }
                }
            }

            let summary = if circuit_breaker {
                format!(
                    "budget circuit breaker triggered ({max_pct:.0}% usage; paid API turns blocked)"
                )
            } else if status == CheckLevel::Warn {
                format!("budget usage at {max_pct:.0}% (warning threshold reached)")
            } else {
                format!("budget gate active ({max_pct:.0}% peak cycle usage)")
            };

            DoctorCheck {
                id: "budget".into(),
                status,
                summary,
                details,
            }
        }
    }
}
