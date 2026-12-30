//! Sessionless offline model, command, config, and permission-rule queries and mutations.

use super::*;

impl CodingSessionPool {
    fn resolve_effective_cwd(&self, cwd: Option<PathBuf>) -> PathBuf {
        cwd.filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| self.base_config.cwd.clone())
    }

    fn evaluate_project_trust(&self, config: &Config) -> bool {
        config.trust_override.unwrap_or_else(|| {
            self.project_trust
                .evaluate_resource_access(&config.cwd)
                .is_ok_and(|eval| matches!(eval, crate::ProjectTrustEvaluation::Known(true)))
        })
    }

    /// Loads the available model catalog and resolved defaults directly from disk settings and
    /// provider catalogs without booting an Agent session or acquiring any SQLite write lease.
    pub async fn list_offline_models(&self, cwd: Option<PathBuf>) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        if effective_cwd.is_dir() {
            cfg.cwd = effective_cwd.clone();
        }
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());
        let specs = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            crate::host::disk_bridge::load_offline_model_catalog_specs_from_snapshot(
                &cfg, &snapshot,
            )
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline model catalog task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);

        let mut models = Vec::with_capacity(specs.models.len());
        for spec in &specs.models {
            let mut val = serde_json::to_value(spec).map_err(|err| {
                MuxError::Storage(format!("failed serializing model spec: {err}"))
            })?;
            if let Some(obj) = val.as_object_mut()
                && obj.get("baseUrl").is_none_or(Value::is_null)
            {
                obj.insert(
                    "baseUrl".to_owned(),
                    Value::String(spec.base_url.clone().unwrap_or_default()),
                );
            }
            models.push(val);
        }

        Ok(json!({
            "models": models,
            "defaultProvider": specs.default_provider,
            "defaultModel": specs.default_model,
            "defaultThinkingLevel": specs.default_thinking_level,
            "defaultPermissionMode": specs.default_permission_mode,
            "scopedModels": specs.scoped_models,
            "diagnostics": specs.diagnostics,
        }))
    }

    /// Loads built-in Rust commands, prompt templates, and skills directly from disk via the
    /// shared [`WorkspaceGenerationCache`] without booting an Agent session or JS plugin host.
    pub async fn list_offline_commands(&self, cwd: Option<PathBuf>) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        cfg.cwd = effective_cwd.clone();
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let result = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let gen_settings =
                crate::host::settings::GenerationSettings::from_snapshot(&cfg, &snapshot);
            let effective_features = cfg.effective_features(&gen_settings.values);
            let mut diagnostics: Vec<String> = gen_settings
                .diagnostics
                .iter()
                .map(|diag| diag.message.clone())
                .collect();

            struct OfflineCommandRow {
                source_rank: u8,
                name: String,
                value: Value,
            }

            let mut rows: Vec<OfflineCommandRow> = Vec::new();

            // 1. Static built-in Rust commands (no live session or JS host required).
            let mut builtin_specs: Vec<(&str, &str)> = vec![
                ("features", "Choose optional capabilities and reload the session"),
                (
                    "budget",
                    "Inspect or adjust spend budget cycles, sliding pacing windows, and invoice calibration",
                ),
            ];
            if cfg.load_mcp_config {
                builtin_specs.push((
                    "mcp",
                    "Manage MCP servers: inspect, reconnect, enable or disable, and change exposure",
                ));
            }
            if effective_features.memory {
                builtin_specs.push(("dream", "inspect or run Wiki memory Dreaming"));
            }
            if effective_features.subagents {
                builtin_specs.push(("subagents:interrupt", "Stop a direct child's active turn"));
                builtin_specs.push((
                    "subagents:followup",
                    "Give a direct child more work in its existing session",
                ));
                builtin_specs.push((
                    "subagents:suspend",
                    "Pause a direct child at its next safepoint",
                ));
                builtin_specs.push((
                    "subagents:resume",
                    "Resume a paused direct child in its existing session",
                ));
            }
            for (name, description) in builtin_specs {
                rows.push(OfflineCommandRow {
                    source_rank: 0,
                    name: name.to_owned(),
                    value: json!({
                        "name": name,
                        "description": description,
                        "source": pi_plugin::CommandSource::Extension,
                        "sourceInfo": Value::Null,
                    }),
                });
            }

            // 2. Prompt templates via shared cache.
            if effective_features.prompt_templates {
                let prompt_opts =
                    crate::generation::composition::build_prompt_template_loader_options(
                        &cfg,
                        &gen_settings,
                        trusted,
                    );
                let prompts_plugin = workspace_cache.load_prompts(&prompt_opts);
                for diag in prompts_plugin.diagnostics() {
                    diagnostics.push(diag.message.clone());
                }
                for template in prompts_plugin.templates() {
                    let source_info = template.source_info.clone().unwrap_or_else(|| {
                        match template.file_path() {
                            Some(path) => pi_plugin::CommandSourceInfo {
                                path: path.to_string_lossy().into_owned(),
                                source: "local".to_owned(),
                                scope: match template.source().map(|s| s.kind) {
                                    Some(pi::prompts::PromptTemplateSourceKind::Project) => {
                                        pi_plugin::CommandSourceScope::Project
                                    }
                                    Some(pi::prompts::PromptTemplateSourceKind::User) => {
                                        pi_plugin::CommandSourceScope::User
                                    }
                                    Some(pi::prompts::PromptTemplateSourceKind::Additional)
                                    | None => pi_plugin::CommandSourceScope::Temporary,
                                },
                                origin: pi_plugin::CommandSourceOrigin::TopLevel,
                                base_dir: None,
                                changelog_path: None,
                            },
                            None => pi_plugin::CommandSourceInfo {
                                path: String::new(),
                                source: "inline".to_owned(),
                                scope: pi_plugin::CommandSourceScope::Temporary,
                                origin: pi_plugin::CommandSourceOrigin::TopLevel,
                                base_dir: None,
                                changelog_path: None,
                            },
                        }
                    });
                    rows.push(OfflineCommandRow {
                        source_rank: 1,
                        name: template.name.clone(),
                        value: json!({
                            "name": template.name,
                            "description": template.description,
                            "source": pi_plugin::CommandSource::Prompt,
                            "sourceInfo": source_info,
                        }),
                    });
                }
            }

            // 3. Skills via shared cache.
            if effective_features.skills {
                let skill_opts = crate::skills::runtime_skill_options(
                    &cfg,
                    &gen_settings,
                    trusted,
                    effective_features.memory,
                );
                let skill_catalog = workspace_cache.load_skills(&skill_opts);
                for skill in skill_catalog.skills() {
                    let name = format!("skill:{}", skill.name);
                    let source_info = skill_catalog.source_info(skill);
                    rows.push(OfflineCommandRow {
                        source_rank: 2,
                        name: name.clone(),
                        value: json!({
                            "name": name,
                            "description": skill.description,
                            "source": pi_plugin::CommandSource::Skill,
                            "sourceInfo": source_info,
                        }),
                    });
                }
            }

            rows.sort_by(|a, b| a.source_rank.cmp(&b.source_rank).then_with(|| a.name.cmp(&b.name)));
            let commands: Vec<Value> = rows.into_iter().map(|row| row.value).collect();
            json!({
                "commands": commands,
                "complete": false,
                "includesExtensions": false,
                "diagnostics": diagnostics,
            })
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline commands catalog task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);
        Ok(result)
    }

    /// Reads effective non-secret configuration and optional layer provenance directly from
    /// disk via the shared [`WorkspaceGenerationCache`].
    pub async fn read_offline_config(
        &self,
        cwd: Option<PathBuf>,
        include_layers: bool,
    ) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        cfg.cwd = effective_cwd.clone();
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let result = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let eff = snapshot.effective();
            let default_thinking = eff.default_thinking_level.map(|level| {
                format!(
                    "{:?}",
                    crate::host::settings::settings_thinking_level(None, Some(level))
                )
                .to_lowercase()
            });
            let queue_mode_str = |mode: pi_settings::QueueModeSetting| match mode {
                pi_settings::QueueModeSetting::All => "all",
                pi_settings::QueueModeSetting::OneAtATime => "one-at-a-time",
            };
            let permission_mode = eff
                .permissions
                .default_mode
                .as_deref()
                .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok())
                .unwrap_or(OwnerPermissionMode::Default)
                .as_str();
            let canonical_cwd = std::fs::canonicalize(&cfg.cwd).unwrap_or_else(|_| cfg.cwd.clone());
            let mut out = json!({
                "cwd": canonical_cwd.to_string_lossy(),
                "projectTrusted": trusted,
                "effective": {
                    "defaultProvider": eff.default_provider,
                    "defaultModel": eff.default_model,
                    "defaultThinkingLevel": default_thinking,
                    "permissionMode": permission_mode,
                    "permissionRules": {
                        "deny": eff.permissions.deny,
                        "ask": eff.permissions.ask,
                        "allow": eff.permissions.allow,
                    },
                    "autoCompaction": eff.compaction.enabled,
                    "autoRetry": eff.retry.enabled,
                    "steeringMode": queue_mode_str(eff.steering_mode),
                    "followUpMode": queue_mode_str(eff.follow_up_mode),
                    "scopedModels": eff.enabled_models.clone().unwrap_or_default(),
                }
            });
            if include_layers {
                let global_path = settings_mgr.global_path();
                let project_path = settings_mgr.project_path(&cfg.cwd);
                out["layers"] = json!([
                    {
                        "scope": "global",
                        "path": global_path.to_string_lossy(),
                        "exists": global_path.is_file(),
                    },
                    {
                        "scope": "project",
                        "path": project_path.to_string_lossy(),
                        "exists": project_path.is_file(),
                        "trusted": trusted,
                    }
                ]);
            }
            out
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline config read task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);
        Ok(result)
    }

    /// Reads effective permission mode and declarative rules directly from disk settings
    /// without booting any session.
    pub async fn get_offline_permission_rules(
        &self,
        cwd: Option<PathBuf>,
    ) -> Result<Value, MuxError> {
        let mut cfg = self.base_config.clone();
        let effective_cwd = self.resolve_effective_cwd(cwd);
        cfg.cwd = effective_cwd.clone();
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let result = tokio::task::spawn_blocking(move || {
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let perms = &snapshot.effective().permissions;
            let mode = perms
                .default_mode
                .as_deref()
                .and_then(|raw| raw.parse::<OwnerPermissionMode>().ok())
                .unwrap_or(OwnerPermissionMode::Default);
            json!({
                "mode": mode.as_str(),
                "rules": {
                    "deny": perms.deny,
                    "ask": perms.ask,
                    "allow": perms.allow,
                }
            })
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline permission rules task failed: {err}")))?;
        self.register_watched_workspace(&effective_cwd);
        Ok(result)
    }

    /// Adds or removes a persisted global permission rule in `<agent_dir>/settings.json`
    /// without booting any session, invalidating the shared settings cache.
    pub async fn mutate_offline_permission_rule(
        &self,
        bucket: pi_agent::permissions::PermissionRuleBucket,
        rule: String,
        add: bool,
        cwd: Option<PathBuf>,
    ) -> Result<Value, MuxError> {
        let trimmed = rule.trim().to_owned();
        if trimmed.is_empty() {
            return Err(MuxError::InvalidInput(
                "permission rule must not be empty".to_owned(),
            ));
        }
        let mut cfg = self.base_config.clone();
        cfg.cwd = self.resolve_effective_cwd(cwd);
        let trusted = self.evaluate_project_trust(&cfg);
        let settings_mgr = self.settings.clone();
        let workspace_cache = Arc::clone(self.workspace_cache());

        let out = tokio::task::spawn_blocking(move || -> Result<Value, MuxError> {
            let changed = if add {
                settings_mgr
                    .add_global_permission_rule(bucket.as_str(), &trimmed)
                    .map_err(|err| MuxError::Storage(err.to_string()))?
            } else {
                settings_mgr
                    .remove_global_permission_rule(bucket.as_str(), &trimmed)
                    .map_err(|err| MuxError::Storage(err.to_string()))?
            };
            workspace_cache.invalidate_settings(None);
            let snapshot = workspace_cache.load_settings(
                &settings_mgr,
                &cfg.agent_dir,
                &cfg.settings_context(trusted),
            );
            let perms = &snapshot.effective().permissions;
            let key = if add { "added" } else { "removed" };
            Ok(json!({
                key: changed,
                "rules": {
                    "deny": perms.deny,
                    "ask": perms.ask,
                    "allow": perms.allow,
                }
            }))
        })
        .await
        .map_err(|err| MuxError::Storage(format!("offline permission mutation failed: {err}")))??;
        self.sync_watcher_settings_stamp();
        self.notify_catalog_changed(vec![CatalogKind::Config], None, None)
            .await;
        Ok(out)
    }
}
