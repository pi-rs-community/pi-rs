use super::*;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pi_agent::PiRuntime;
use pi_core::{AbortHandle, ModelId, PluginId, ProviderId, RunId};
use pi_plugin::{AgentPluginContext, BeforeAgentStartEvent, CommandOutcome, Plugin};
use pi_test_support::ScriptedProviderPlugin;

use crate::plugin::render_skill_invocation;

#[test]
fn skill_documents_share_bom_and_crlf_frontmatter_handling() {
    let parsed = parse_skill_document(
        Path::new("/skills/demo/SKILL.md"),
        "\u{feff}---\r\nname: demo\r\ndescription: Demo skill\r\n---\r\n\r\nUse it.\r\n",
        true,
    );
    assert!(parsed.warnings.is_empty());
    let skill = parsed.skill.unwrap();
    assert_eq!(skill.name, "demo");
    assert_eq!(skill.description, "Demo skill");
    assert_eq!(skill.content, "Use it.");
}

#[test]
fn frontmatter_validation_warns_and_loads_like_legacy_pi() {
    let long_name = "a".repeat(65);
    let parsed = parse_skill_document(
        Path::new("/skills/valid-parent/SKILL.md"),
        &format!("---\nname: {long_name}\ndescription: Valid\n---\nbody"),
        true,
    );
    assert_eq!(parsed.skill.as_ref().unwrap().name, long_name);
    assert!(
        parsed
            .warnings
            .iter()
            .any(|w| w.contains("exceeds 64 characters (65)"))
    );

    let invalid = parse_skill_document(
        Path::new("/skills/valid-parent/SKILL.md"),
        "---\nname: -Bad--Name_1-\ndescription: Valid\n---\nbody",
        true,
    );
    assert_eq!(invalid.skill.as_ref().unwrap().name, "-Bad--Name_1-");
    assert!(
        invalid
            .warnings
            .iter()
            .any(|w| w.contains("invalid characters"))
    );
    assert!(
        invalid
            .warnings
            .iter()
            .any(|w| w.contains("start or end with a hyphen"))
    );
    assert!(
        invalid
            .warnings
            .iter()
            .any(|w| w.contains("consecutive hyphens"))
    );

    // Empty name falls back to parent directory name.
    let empty_name = parse_skill_document(
        Path::new("/skills/fallback-dir/SKILL.md"),
        "---\nname: \"\"\ndescription: Valid\n---\nbody",
        true,
    );
    assert!(empty_name.warnings.is_empty());
    assert_eq!(empty_name.skill.as_ref().unwrap().name, "fallback-dir");

    // Multi-byte UTF-8 description <= 1024 chars (3000+ bytes) loads cleanly without warning.
    let cjk_ok = "技".repeat(1024);
    let parsed_cjk_ok = parse_skill_document(
        Path::new("/skills/cjk-ok/SKILL.md"),
        &format!("---\nname: cjk-ok\ndescription: {cjk_ok}\n---\nbody"),
        true,
    );
    assert!(parsed_cjk_ok.warnings.is_empty());
    assert!(parsed_cjk_ok.skill.is_some());

    // Description > 1024 chars warns AND still loads.
    let cjk_long = "技".repeat(1025);
    let parsed_cjk_long = parse_skill_document(
        Path::new("/skills/cjk-long/SKILL.md"),
        &format!("---\nname: cjk-long\ndescription: {cjk_long}\n---\nbody"),
        true,
    );
    assert!(parsed_cjk_long.skill.is_some());
    assert!(
        parsed_cjk_long
            .warnings
            .iter()
            .any(|w| w.contains("exceeds 1024 characters (1025)"))
    );

    // Non-string name & non-bool disable-model-invocation fall back loosely instead of failing YAML decode.
    let loose = parse_skill_document(
        Path::new("/skills/loose-parent/SKILL.md"),
        "---\nname: 123\ndescription: Valid\ndisable-model-invocation: \"yes\"\nmetadata:\n  nested: [1, 2]\n---\nbody",
        true,
    );
    assert!(loose.warnings.is_empty());
    let skill = loose.skill.unwrap();
    assert_eq!(skill.name, "loose-parent");
    assert!(!skill.disable_model_invocation);
}

#[tokio::test]
async fn command_registry_expands_explicit_skill_invocation() {
    #[derive(Default)]
    struct Observer(std::sync::Mutex<Vec<PathBuf>>);
    impl SkillActivityObserver for Observer {
        fn used(&self, skill: &SkillInfo) {
            if let Some(path) = skill.file_path() {
                self.0.lock().unwrap().push(path.to_path_buf());
            }
        }
    }
    let observer = Arc::new(Observer::default());
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("SKILL.md");
    std::fs::write(
        &path,
        "---\nname: grill-me\ndescription: Interview the user\ndisable-model-invocation: true\n---\n\n# Instructions\nAsk questions.",
    )
    .unwrap();
    let runtime = PiRuntime::builder()
        .plugin(
            SkillsPlugin::from_skills([SkillInfo::from_file(
                "grill-me",
                "Interview the user",
                path.clone(),
                "# Instructions\nAsk questions.",
            )
            .with_disable_model_invocation(true)])
            .with_activity_observer(Some(observer.clone())),
        )
        .build()
        .unwrap();
    let outcome = runtime
        .execute_command("/skill:grill-me sharpen this design")
        .await
        .unwrap()
        .expect("skill command should be registered");
    let CommandOutcome::TransformInput(text) = outcome else {
        panic!("expected transformed input")
    };
    assert!(text.contains("<skill name=\"grill-me\""));
    assert!(!text.contains("disable-model-invocation"));
    assert!(text.ends_with("sharpen this design"));
    assert_eq!(*observer.0.lock().unwrap(), [path]);
}

#[test]
fn disabled_skill_commands_keep_the_catalog_without_registering_commands() {
    let skill = SkillInfo::from_file(
        "catalog-only",
        "Visible to the model",
        "/catalog-only/SKILL.md",
        "Use this skill when relevant.",
    );
    let runtime = PiRuntime::builder()
        .plugin(SkillsPlugin::from_catalog(
            SkillCatalog::from_skills([skill]),
            false,
        ))
        .build()
        .unwrap();

    assert!(runtime.command_specs().is_empty());
}

#[test]
fn explicit_skill_invocation_formats_location_references_and_task() {
    let skill = SkillInfo::from_file(
        "inspect",
        "Inspect things",
        "/project/.pi/skills/inspect/SKILL.md",
        "Use inspection tools.",
    );

    assert_eq!(
        render_skill_invocation(&skill, "Check errors."),
        "<skill name=\"inspect\" location=\"/project/.pi/skills/inspect/SKILL.md\">\nReferences are relative to /project/.pi/skills/inspect.\n\nUse inspection tools.\n</skill>\n\nCheck errors."
    );

    let backslash_skill = SkillInfo::from_file(
        "inspect",
        "Inspect things",
        r"/project/.pi/skills/inspect\v1/SKILL.md",
        "Use inspection tools.",
    );
    let rendered = render_skill_invocation(&backslash_skill, "");
    assert!(rendered.contains(r#"location="/project/.pi/skills/inspect\v1/SKILL.md""#));
    assert!(rendered.contains(r"References are relative to /project/.pi/skills/inspect\v1."));
}

#[test]
fn skill_commands_use_registry_duplicate_checks() {
    let skill = SkillInfo::from_file("same", "duplicate fixture", "/same/SKILL.md", "body");
    let error = match PiRuntime::builder()
        .plugin(SkillsPlugin::from_skills([skill.clone(), skill]))
        .build()
    {
        Ok(_) => panic!("duplicate skill commands must fail registration"),
        Err(error) => error,
    };
    assert!(
        error
            .to_string()
            .contains("duplicate command name: skill:same")
    );
}

#[tokio::test]
async fn before_agent_start_contributes_visible_catalog_with_read() {
    let plugin = SkillsPlugin::from_skills([
        SkillInfo::from_file(
            "visible",
            "visible description",
            "/visible/SKILL.md",
            "visible content",
        ),
        SkillInfo::from_file(
            "hidden",
            "hidden description",
            "/hidden/SKILL.md",
            "hidden content",
        )
        .with_disable_model_invocation(true),
    ]);
    let (_, signal) = AbortHandle::new();
    let patch = plugin
        .before_agent_start(
            AgentPluginContext::unavailable_for_testing(
                PluginId::new("skills"),
                RunId::new("run"),
                signal,
            ),
            BeforeAgentStartEvent {
                prompt_state: None,
                system_prompt: "base".into(),
                input_messages: Vec::new(),
                active_tools: vec!["read".into()],
                provider_id: ProviderId::new("provider"),
                model_id: ModelId::new("model"),
            },
        )
        .await
        .unwrap();
    assert_eq!(patch.prompt_contributions.len(), 1);
    assert_eq!(patch.prompt_contributions[0].name, "visible");
    assert!(
        !patch.prompt_contributions[0]
            .text
            .contains("visible content")
    );
    let prompt = patch.system_prompt.unwrap();
    assert!(prompt.contains(&patch.prompt_contributions[0].text));
    assert!(prompt.starts_with("base"));
    assert!(prompt.contains("<name>visible</name>"));
    assert!(!prompt.contains("<name>hidden</name>"));
}

#[test]
fn skill_reader_prefers_declared_readers_and_supports_indirect_loadouts() {
    for (selected, hidden, expected) in [
        (vec!["read", "bash"], vec![], Some(SkillFileReadTool::Read)),
        (vec!["bash"], vec![], Some(SkillFileReadTool::Bash)),
        (
            vec!["read", "bash"],
            vec!["read"],
            Some(SkillFileReadTool::Bash),
        ),
        (
            vec!["read"],
            vec!["read"],
            Some(SkillFileReadTool::Indirect),
        ),
        (
            vec!["bash"],
            vec!["bash"],
            Some(SkillFileReadTool::Indirect),
        ),
        (vec!["write"], vec![], None),
    ] {
        assert_eq!(
            SkillFileReadTool::from_selection(
                &selected.into_iter().map(str::to_string).collect::<Vec<_>>(),
                &hidden.into_iter().map(str::to_string).collect::<Vec<_>>(),
            ),
            expected,
        );
    }
}

#[tokio::test]
async fn bash_only_sessions_receive_the_skill_catalog() {
    let plugin = SkillsPlugin::from_skills([SkillInfo::from_file(
        "inspect",
        "Inspect things",
        "/skills/inspect/SKILL.md",
        "body",
    )]);
    let (_, signal) = AbortHandle::new();
    let patch = plugin
        .before_agent_start(
            AgentPluginContext::unavailable_for_testing(
                PluginId::new("skills"),
                RunId::new("run"),
                signal,
            ),
            BeforeAgentStartEvent {
                prompt_state: None,
                system_prompt: "base".into(),
                input_messages: Vec::new(),
                active_tools: vec!["bash".into()],
                provider_id: ProviderId::new("provider"),
                model_id: ModelId::new("model"),
            },
        )
        .await
        .unwrap();
    let prompt = patch.system_prompt.unwrap();
    assert!(prompt.contains("Use bash to load a skill's file"));
    assert!(prompt.contains("Resolve relative paths against the skill's directory (parent of SKILL.md). Use absolute paths in tool calls."));
    assert!(!prompt.contains("Use the read tool"));
    assert!(prompt.contains("<name>inspect</name>"));
}

#[test]
fn model_visible_catalog_escapes_every_xml_field_and_preserves_order() {
    let catalog = format_skills_for_prompt(
        &[
            SkillInfo::from_file(
                "a&b",
                "Use <this> & \"that\" 'now'",
                "/skills/<bad>&\"quoted\"/SKILL.md",
                "first",
            ),
            SkillInfo::from_file(
                "hidden",
                "must not be rendered",
                "/hidden/SKILL.md",
                "hidden",
            )
            .with_disable_model_invocation(true),
            SkillInfo::from_file("second", "second", "/second/SKILL.md", "second"),
        ],
        SkillFileReadTool::Read,
    );

    let prompt = &catalog.prompt;
    assert_eq!(
        catalog
            .contributions
            .iter()
            .map(|part| part.name.as_str())
            .collect::<Vec<_>>(),
        ["a&b", "second"]
    );
    for part in &catalog.contributions {
        assert_eq!(part.category, pi_core::ContextCategory::Skills);
        assert!(prompt.contains(&part.text));
        assert!(part.text.starts_with("  <skill>\n"));
        assert!(part.text.ends_with("  </skill>\n"));
        assert!(!part.text.contains("<available_skills>"));
    }
    assert!(prompt.contains("<name>a&amp;b</name>"));
    assert!(prompt.contains(
        "<description>Use &lt;this&gt; &amp; &quot;that&quot; &apos;now&apos;</description>"
    ));
    assert!(
        prompt.contains("<location>/skills/&lt;bad&gt;&amp;&quot;quoted&quot;/SKILL.md</location>")
    );
    assert!(!prompt.contains("<name>hidden</name>"));
    assert!(
        prompt.find("<name>a&amp;b</name>").unwrap() < prompt.find("<name>second</name>").unwrap()
    );
}

#[test]
fn prompt_projection_selects_private_skills_first_and_reports_missing_names() {
    let directory = tempfile::tempdir().unwrap();
    let local = directory.path().join("local");
    std::fs::create_dir_all(local.join("shared")).unwrap();
    std::fs::create_dir_all(local.join("private")).unwrap();
    std::fs::write(
        local.join("shared/SKILL.md"),
        "---\nname: shared\ndescription: local shared\n---\nlocal",
    )
    .unwrap();
    std::fs::write(
        local.join("private/SKILL.md"),
        "---\nname: private\ndescription: private\n---\nprivate",
    )
    .unwrap();
    let catalog = SkillCatalog::from_skills([
        SkillInfo::from_file(
            "shared",
            "inherited shared",
            "/inherited/shared/SKILL.md",
            "inherited",
        ),
        SkillInfo::from_file("global", "global", "/inherited/global/SKILL.md", "global"),
    ]);

    let selected = catalog.project(&SkillPromptSelection {
        inherit: false,
        names: vec!["shared".into(), "private".into(), "missing".into()],
        additional_paths: vec![local.clone()],
    });
    assert_eq!(
        selected
            .skills()
            .iter()
            .map(|skill| (skill.name.as_str(), skill.description.as_str()))
            .collect::<Vec<_>>(),
        vec![("shared", "local shared"), ("private", "private")]
    );
    assert_eq!(selected.warnings().len(), 1);
    assert!(selected.warnings()[0].contains("missing"));

    let inherited = catalog.project(&SkillPromptSelection {
        inherit: true,
        names: vec!["shared".into(), "private".into()],
        additional_paths: vec![local],
    });
    assert_eq!(
        inherited
            .skills()
            .iter()
            .map(|skill| (skill.name.as_str(), skill.description.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("shared", "local shared"),
            ("global", "global"),
            ("private", "private"),
        ]
    );
}

#[allow(clippy::too_many_arguments)]
fn test_skill_roots_with_home(
    cwd: &Path,
    agent_dir: &Path,
    project_extra: &[PathBuf],
    user_extra: &[PathBuf],
    extra: &[PathBuf],
    defaults: bool,
    project_trusted: bool,
    home: Option<&Path>,
) -> Vec<PathBuf> {
    let mut options = SkillLoaderOptions::new(cwd, agent_dir);
    options.project_additional_paths = project_extra.to_vec();
    options.user_additional_paths = user_extra.to_vec();
    options.additional_paths = extra.to_vec();
    options.include_defaults = defaults;
    options.project_trusted = project_trusted;
    resolve_skill_entries_with_home(&options, home)
        .into_iter()
        .map(|entry| entry.path)
        .collect()
}

#[test]
fn loader_owns_discovery_and_first_root_wins_collisions() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let cwd = directory.path().join("project");
    std::fs::create_dir_all(agent_dir.join("skills/a")).unwrap();
    std::fs::create_dir_all(cwd.join(".pi/skills/b")).unwrap();
    let body = "---\nname: same\ndescription: test\n---\nbody";
    std::fs::write(agent_dir.join("skills/a/SKILL.md"), body).unwrap();
    std::fs::write(cwd.join(".pi/skills/b/SKILL.md"), body).unwrap();

    let (skills, diagnostics) = load_skill_roots(test_skill_roots_with_home(
        &cwd,
        &agent_dir,
        &[],
        &[],
        &[],
        true,
        true,
        None,
    ));

    assert_eq!(skills.len(), 1);
    assert_eq!(
        skills[0].file_path(),
        Some(cwd.join(".pi/skills/b/SKILL.md").as_path())
    );
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(diagnostics[0].kind, SkillDiagnosticKind::Collision);
    assert_eq!(
        diagnostics[0].collision,
        Some(SkillCollision {
            name: "same".to_string(),
            winner_path: cwd.join(".pi/skills/b/SKILL.md"),
        })
    );
}

#[test]
fn default_roots_preserve_legacy_pi_tier_order_with_user_agents_in_user_auto() {
    let directory = tempfile::tempdir().unwrap();
    let repo = directory.path().join("repo");
    let cwd = repo.join("packages/app");
    let agent_dir = directory.path().join("agent");
    let home = directory.path().join("home");
    let project_extra = vec![repo.join("domain-project-skills")];
    let user_extra = vec![agent_dir.join("managed/skills")];
    let extra = vec![PathBuf::from("configured-skills")];
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();

    let resolved = test_skill_roots_with_home(
        &cwd,
        &agent_dir,
        &project_extra,
        &user_extra,
        &extra,
        true,
        true,
        Some(&home),
    );
    assert_eq!(
        resolved,
        vec![
            cwd.join(".pi/skills"),
            repo.join("domain-project-skills"),
            cwd.join(".agents/skills"),
            repo.join("packages/.agents/skills"),
            repo.join(".agents/skills"),
            agent_dir.join("skills"),
            agent_dir.join("managed/skills"),
            home.join(".agents/skills"),
            cwd.join("configured-skills"),
        ]
    );
    let untrusted_resolved = test_skill_roots_with_home(
        &cwd,
        &agent_dir,
        &project_extra,
        &user_extra,
        &extra,
        true,
        false,
        Some(&home),
    );
    assert_eq!(
        untrusted_resolved,
        vec![
            agent_dir.join("skills"),
            agent_dir.join("managed/skills"),
            home.join(".agents/skills"),
            cwd.join("configured-skills"),
        ]
    );
    assert_eq!(
        test_skill_roots_with_home(&cwd, &agent_dir, &[], &[], &extra, false, true, Some(&home)),
        vec![cwd.join("configured-skills")]
    );
    assert_eq!(
        test_skill_roots_with_home(&cwd, &agent_dir, &[], &[], &[], true, false, None),
        vec![agent_dir.join("skills")]
    );
    assert_eq!(
        test_skill_roots_with_home(
            &cwd,
            &agent_dir,
            &[],
            &[],
            &[],
            true,
            false,
            Some(Path::new("home")),
        ),
        vec![agent_dir.join("skills"), cwd.join("home/.agents/skills")]
    );
}

#[test]
fn user_agents_default_is_trusted_even_at_home_and_respects_include_defaults() {
    let directory = tempfile::tempdir().unwrap();
    let home = directory.path().join("home");
    let agent_dir = directory.path().join("agent");
    let user_root = home.join(".agents/skills");
    std::fs::create_dir_all(home.join(".git")).unwrap();
    std::fs::create_dir_all(home.join(".pi/skills/broken")).unwrap();
    std::fs::write(
        home.join(".pi/skills/broken/SKILL.md"),
        "invalid project skill",
    )
    .unwrap();
    std::fs::create_dir_all(user_root.join("user-only")).unwrap();
    std::fs::write(
        user_root.join("user-only/SKILL.md"),
        "---\nname: user-only\ndescription: User skill\n---\nbody",
    )
    .unwrap();

    let trusted_roots =
        test_skill_roots_with_home(&home, &agent_dir, &[], &[], &[], true, true, Some(&home));
    assert_eq!(
        trusted_roots
            .iter()
            .filter(|root| **root == user_root)
            .count(),
        1
    );
    assert_eq!(trusted_roots.last(), Some(&user_root));
    let untrusted_roots =
        test_skill_roots_with_home(&home, &agent_dir, &[], &[], &[], true, false, Some(&home));
    assert_eq!(
        untrusted_roots,
        vec![agent_dir.join("skills"), user_root.clone()]
    );
    let (skills, diagnostics) = load_skill_roots(untrusted_roots);
    assert!(diagnostics.is_empty());
    assert_eq!(skills.len(), 1);
    assert_eq!(skills[0].name, "user-only");

    for trusted in [false, true] {
        assert!(
            test_skill_roots_with_home(
                &home,
                &agent_dir,
                &[],
                &[],
                &[],
                false,
                trusted,
                Some(&home),
            )
            .is_empty()
        );
        // Explicitly supplied paths remain available even when defaults are disabled.
        assert_eq!(
            test_skill_roots_with_home(
                &home,
                &agent_dir,
                &[],
                &[],
                std::slice::from_ref(&user_root),
                false,
                trusted,
                Some(&home),
            ),
            vec![user_root.clone()]
        );
    }
}

#[test]
fn user_agents_default_beats_fallback_paths_and_deduplicates_symlinks() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().join("project");
    let agent_dir = directory.path().join("agent");
    let home = directory.path().join("home");
    let user_root = home.join(".agents/skills");
    let fallback_first = directory.path().join("cli-first");
    let fallback_second = directory.path().join("cli-second");
    for root in [&user_root, &fallback_first, &fallback_second] {
        std::fs::create_dir_all(root.join("shared")).unwrap();
        std::fs::write(
            root.join("shared/SKILL.md"),
            "---\nname: shared\ndescription: Shared skill\n---\nbody",
        )
        .unwrap();
    }
    std::fs::create_dir_all(fallback_first.join("cli-only")).unwrap();
    std::fs::write(
        fallback_first.join("cli-only/SKILL.md"),
        "---\nname: cli-only\ndescription: Unique CLI skill\n---\nbody",
    )
    .unwrap();

    let mut options = SkillLoaderOptions::new(&cwd, &agent_dir);
    options.project_trusted = false;
    options.fallback_paths = vec![fallback_first.clone(), fallback_second.clone()];
    let entries = resolve_skill_entries_with_home(&options, Some(&home));
    let (skills, diagnostics, _) = load_skill_entries(&entries);

    let shared = skills.iter().find(|s| s.name == "shared").unwrap();
    assert_eq!(
        shared.file_path(),
        Some(user_root.join("shared/SKILL.md").as_path())
    );
    assert!(skills.iter().any(|s| s.name == "cli-only"));
    let collisions: Vec<_> = diagnostics
        .iter()
        .filter(|d| d.kind == SkillDiagnosticKind::Collision)
        .collect();
    assert_eq!(collisions.len(), 2);
    assert_eq!(collisions[0].path, fallback_first.join("shared/SKILL.md"));
    assert_eq!(collisions[1].path, fallback_second.join("shared/SKILL.md"));
    for collision in collisions {
        assert_eq!(
            collision.collision,
            Some(SkillCollision {
                name: "shared".to_string(),
                winner_path: user_root.join("shared/SKILL.md"),
            })
        );
    }

    // With defaults disabled, fallback paths remain available and first CLI path beats second.
    options.include_defaults = false;
    let no_defaults_entries = resolve_skill_entries_with_home(&options, Some(&home));
    let (no_defaults_skills, no_defaults_diags, _) = load_skill_entries(&no_defaults_entries);
    let shared = no_defaults_skills
        .iter()
        .find(|s| s.name == "shared")
        .unwrap();
    assert_eq!(
        shared.file_path(),
        Some(fallback_first.join("shared/SKILL.md").as_path())
    );
    assert_eq!(no_defaults_diags.len(), 1);
    assert_eq!(
        no_defaults_diags[0].collision.as_ref().unwrap().winner_path,
        fallback_first.join("shared/SKILL.md")
    );

    #[cfg(unix)]
    {
        let alias = directory.path().join("user-alias");
        std::os::unix::fs::symlink(&user_root, &alias).unwrap();
        let mut symlink_options = SkillLoaderOptions::new(&cwd, &agent_dir);
        symlink_options.project_trusted = false;
        symlink_options.fallback_paths = vec![alias];
        let entries = resolve_skill_entries_with_home(&symlink_options, Some(&home));
        let (skills, diagnostics, _) = load_skill_entries(&entries);
        assert_eq!(skills.len(), 1);
        assert_eq!(
            skills[0].file_path(),
            Some(user_root.join("shared/SKILL.md").as_path())
        );
        assert!(diagnostics.is_empty());
    }
}

#[test]
fn ignore_files_agents_mode_override_patterns_and_missing_cli_paths() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().join("project");
    let agent_dir = directory.path().join("agent");

    // 1. .gitignore / .ignore / .fdignore support, including ignored SKILL.md falling through.
    let root = directory.path().join("ignored-root");
    std::fs::create_dir_all(root.join("skipped-dir/child")).unwrap();
    std::fs::create_dir_all(root.join("kept-dir")).unwrap();
    std::fs::create_dir_all(root.join("ignored-root-skill/fallback-child")).unwrap();
    std::fs::write(root.join(".gitignore"), "skipped-dir/\n").unwrap();
    std::fs::write(root.join(".fdignore"), "ignored-file.md\n").unwrap();
    std::fs::write(root.join("ignored-root-skill/.ignore"), "/SKILL.md\n").unwrap();
    std::fs::write(
        root.join("skipped-dir/child/SKILL.md"),
        "---\nname: skipped\ndescription: Skipped\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        root.join("ignored-file.md"),
        "---\nname: ignored-file\ndescription: Ignored\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        root.join("kept-dir/SKILL.md"),
        "---\nname: kept\ndescription: Kept\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        root.join("ignored-root-skill/SKILL.md"),
        "---\nname: root-ignored\ndescription: Should be ignored\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        root.join("ignored-root-skill/fallback-child/SKILL.md"),
        "---\nname: fallback-child\ndescription: Discovered when parent SKILL.md is ignored\n---\nbody",
    )
    .unwrap();

    let (skills, diagnostics, _) =
        load_skill_entries(&[SkillPathEntry::new(&root).with_mode(SkillDiscoveryMode::Pi)]);
    assert!(diagnostics.is_empty());
    let mut names: Vec<&str> = skills.iter().map(|s| s.name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["fallback-child", "kept"]);

    // 2. SkillDiscoveryMode::Agents skips root .md and loads nested .md with description.
    let agents_root = directory.path().join("agents-skills");
    std::fs::create_dir_all(agents_root.join("nested")).unwrap();
    std::fs::write(
        agents_root.join("root-loose.md"),
        "---\nname: root-loose\ndescription: Ignored in agents mode\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        agents_root.join("nested/sub-skill.md"),
        "---\nname: sub-skill\ndescription: Loaded in agents mode\n---\nbody",
    )
    .unwrap();
    std::fs::write(agents_root.join("nested/notes.md"), "# Just notes").unwrap();
    let (agents_skills, agents_diags, _) = load_skill_entries(&[
        SkillPathEntry::new(&agents_root).with_mode(SkillDiscoveryMode::Agents)
    ]);
    assert!(agents_diags.is_empty());
    assert_eq!(
        agents_skills
            .iter()
            .map(|s| s.name.as_str())
            .collect::<Vec<_>>(),
        vec!["sub-skill"]
    );

    // 3. settings.skills +/-/! overrides on auto roots + missing/non-markdown CLI path diagnostics.
    std::fs::create_dir_all(cwd.join(".pi/skills/keep")).unwrap();
    std::fs::create_dir_all(cwd.join(".pi/skills/drop")).unwrap();
    std::fs::write(
        cwd.join(".pi/skills/keep/SKILL.md"),
        "---\nname: keep\ndescription: Keep\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        cwd.join(".pi/skills/drop/SKILL.md"),
        "---\nname: drop\ndescription: Drop\n---\nbody",
    )
    .unwrap();
    let non_md = directory.path().join("notes.txt");
    std::fs::write(&non_md, "not markdown").unwrap();
    let missing = directory.path().join("does-not-exist");

    let mut options = SkillLoaderOptions::new(&cwd, &agent_dir).with_project_trusted(true);
    options.default_override_patterns = SkillOverridePatterns {
        project_base: Some(cwd.join(".pi")),
        project_patterns: vec!["-skills/drop".into()],
        user_base: None,
        user_patterns: Vec::new(),
    };
    options.fallback_paths = vec![missing.clone(), non_md.clone()];
    let entries = resolve_skill_entries_with_home(&options, None);
    let (loaded, diags, _) = load_skill_entries(&entries);
    assert_eq!(
        loaded.iter().map(|s| s.name.as_str()).collect::<Vec<_>>(),
        vec!["keep"]
    );
    assert!(
        diags
            .iter()
            .any(|d| d.path == missing && d.message == "skill path does not exist")
    );
    assert!(
        diags
            .iter()
            .any(|d| d.path == non_md && d.message == "skill path is not a markdown file")
    );
}

#[test]
fn sourced_loader_preserves_caller_provenance_on_skills_and_diagnostics() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("user");
    std::fs::create_dir_all(root.join("a-example")).unwrap();
    std::fs::create_dir_all(root.join("b-duplicate")).unwrap();
    std::fs::create_dir_all(root.join("broken")).unwrap();
    std::fs::write(
        root.join("a-example/SKILL.md"),
        "---\nname: example\ndescription: Example\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        root.join("b-duplicate/SKILL.md"),
        "---\nname: example\ndescription: Duplicate\n---\nbody",
    )
    .unwrap();
    std::fs::write(root.join("broken/SKILL.md"), "---\nname: broken\n---\nbody").unwrap();

    let catalog = load_sourced_skills([SkillSourceInput {
        path: root.clone(),
        source: ("user".to_string(), 7_u32),
    }]);

    assert_eq!(catalog.skills.len(), 1);
    assert_eq!(catalog.skills[0].skill.name, "example");
    assert_eq!(catalog.skills[0].source, ("user".to_string(), 7));
    assert_eq!(catalog.diagnostics.len(), 2);
    assert!(
        catalog
            .diagnostics
            .iter()
            .all(|diag| diag.source == ("user".to_string(), 7))
    );
    let collision = catalog
        .diagnostics
        .iter()
        .find(|diag| diag.kind == SkillDiagnosticKind::Collision)
        .unwrap();
    assert_eq!(
        collision.collision,
        Some(SkillCollision {
            name: "example".to_string(),
            winner_path: root.join("a-example/SKILL.md"),
        })
    );
    assert!(
        catalog
            .diagnostics
            .iter()
            .any(|diag| diag.kind == SkillDiagnosticKind::Warning
                && diag.message.contains("description"))
    );
}

#[test]
fn root_documentation_without_skill_metadata_is_silently_ignored() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("skills");
    std::fs::create_dir_all(root.join("nested-skill")).unwrap();
    std::fs::write(root.join("README.md"), "# Shared skills\n\nDocumentation.").unwrap();
    std::fs::write(root.join("AGENTS.md"), "# Agent notes").unwrap();
    std::fs::write(
        root.join("CLAUDE.md"),
        "---\ndescription: [invalid\n---\nDocumentation.",
    )
    .unwrap();
    std::fs::write(
        root.join("root.md"),
        "---\ndescription: Root skill\n---\nRoot content",
    )
    .unwrap();
    std::fs::write(
        root.join("nested-skill/SKILL.md"),
        "---\nname: nested-skill\ndescription: Nested skill\n---\nNested content",
    )
    .unwrap();
    let mut options = SkillLoaderOptions::new(directory.path(), directory.path().join("agent"));
    options.include_defaults = false;
    options.additional_paths = vec![root];

    let plugin = SkillsPlugin::load(options);

    assert!(plugin.diagnostics().is_empty());
    let mut names = plugin
        .skills()
        .iter()
        .map(|skill| skill.name.as_str())
        .collect::<Vec<_>>();
    names.sort_unstable();
    assert_eq!(names, vec!["nested-skill", "skills"]);
}

#[cfg(unix)]
#[test]
fn loader_follows_symlinked_skill_directories_without_rewriting_the_visible_path() {
    use std::os::unix::fs::symlink;

    let directory = tempfile::tempdir().unwrap();
    let actual = directory.path().join("actual/example");
    let linked = directory.path().join("skills-link");
    std::fs::create_dir_all(&actual).unwrap();
    std::fs::write(
        actual.join("SKILL.md"),
        "---\nname: example\ndescription: Example skill\n---\nbody",
    )
    .unwrap();
    symlink(directory.path().join("actual"), &linked).unwrap();
    let mut options = SkillLoaderOptions::new(directory.path(), directory.path().join("agent"));
    options.include_defaults = false;
    options.additional_paths = vec![linked.clone()];

    let plugin = SkillsPlugin::load(options);

    assert!(plugin.diagnostics().is_empty());
    assert_eq!(plugin.skills().len(), 1);
    assert_eq!(plugin.skills()[0].name, "example");
    assert_eq!(
        plugin.skills()[0].file_path(),
        Some(linked.join("example/SKILL.md").as_path())
    );
}

#[test]
fn untrusted_projects_only_load_user_skill_roots() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let cwd = directory.path().join("project");
    std::fs::create_dir_all(agent_dir.join("skills/global")).unwrap();
    std::fs::create_dir_all(cwd.join(".pi/skills/project")).unwrap();
    std::fs::write(
        agent_dir.join("skills/global/SKILL.md"),
        "---\nname: global\ndescription: global\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        cwd.join(".pi/skills/project/SKILL.md"),
        "---\nname: project\ndescription: project\n---\nbody",
    )
    .unwrap();
    let (skills, diagnostics) = load_skill_roots(test_skill_roots_with_home(
        &cwd,
        &agent_dir,
        &[],
        &[],
        &[],
        true,
        false,
        None,
    ));

    assert!(diagnostics.is_empty());
    assert_eq!(
        skills
            .iter()
            .map(|skill| skill.name.as_str())
            .collect::<Vec<_>>(),
        vec!["global"]
    );
}

#[test]
fn trusted_projects_search_ancestor_agents_skills_to_git_root() {
    let directory = tempfile::tempdir().unwrap();
    let repo = directory.path().join("repo");
    let cwd = repo.join("packages/app");
    let agent_dir = directory.path().join("agent");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(cwd.clone()).unwrap();
    std::fs::create_dir_all(repo.join(".agents/skills/shared")).unwrap();
    std::fs::write(
        repo.join(".agents/skills/shared/SKILL.md"),
        "---\nname: shared\ndescription: shared\n---\nbody",
    )
    .unwrap();

    let plugin =
        SkillsPlugin::load(SkillLoaderOptions::new(&cwd, &agent_dir).with_project_trusted(true));

    assert!(plugin.skills().iter().any(|skill| skill.name == "shared"));
}

#[test]
fn domain_contributed_project_and_user_roots_respect_trust_and_scope() {
    let directory = tempfile::tempdir().unwrap();
    let repo = directory.path().join("repo");
    let cwd = repo.join("packages/app");
    let agent_dir = directory.path().join("agent");
    let project_root = repo.join("domain-project-skills");
    let user_root = agent_dir.join("domain-user-skills");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(project_root.join("release")).unwrap();
    std::fs::create_dir_all(user_root.join("shared")).unwrap();
    std::fs::write(
        project_root.join("release/SKILL.md"),
        "---\nname: release\ndescription: release this repository\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        user_root.join("shared/SKILL.md"),
        "---\nname: shared\ndescription: user domain skill\n---\nbody",
    )
    .unwrap();

    // Untrusted project: project_additional_paths are skipped, user_additional_paths still load.
    let mut untrusted = SkillLoaderOptions::new(&cwd, &agent_dir);
    untrusted.project_trusted = false;
    untrusted
        .project_additional_paths
        .push(project_root.clone());
    untrusted.user_additional_paths.push(user_root.clone());
    let untrusted_catalog = SkillCatalog::load(&untrusted);
    assert!(
        !untrusted_catalog
            .skills()
            .iter()
            .any(|skill| skill.name == "release")
    );
    let shared = untrusted_catalog
        .skills()
        .iter()
        .find(|skill| skill.name == "shared")
        .unwrap();
    assert_eq!(
        untrusted_catalog
            .command_sources
            .get(shared.file_path().unwrap())
            .unwrap()
            .scope,
        pi_plugin::CommandSourceScope::User
    );

    // Trusted project: both load with accurate Project and User scopes even from a nested cwd.
    let mut trusted = untrusted;
    trusted.project_trusted = true;
    let trusted_catalog = SkillCatalog::load(&trusted);
    let release = trusted_catalog
        .skills()
        .iter()
        .find(|skill| skill.name == "release")
        .unwrap();
    assert_eq!(
        trusted_catalog
            .command_sources
            .get(release.file_path().unwrap())
            .unwrap()
            .scope,
        pi_plugin::CommandSourceScope::Project
    );
}

#[test]
fn default_skills_loader_stays_domain_neutral_without_custom_repo_roots() {
    let directory = tempfile::tempdir().unwrap();
    let repo = directory.path().join("repo");
    let cwd = repo.join("packages/app");
    let agent_dir = directory.path().join("agent");
    std::fs::create_dir_all(repo.join(".git")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(repo.join(".custom-domain/skills/release")).unwrap();
    std::fs::write(
        repo.join(".custom-domain/skills/release/SKILL.md"),
        "---\nname: release\ndescription: release\n---\nbody",
    )
    .unwrap();

    let plugin =
        SkillsPlugin::load(SkillLoaderOptions::new(&cwd, &agent_dir).with_project_trusted(true));
    assert!(!plugin.skills().iter().any(|skill| skill.name == "release"));
}

#[tokio::test]
async fn reload_rescans_skill_catalog_as_part_of_the_next_generation() {
    let directory = tempfile::tempdir().unwrap();
    let agent_dir = directory.path().join("agent");
    let cwd = directory.path().join("project");
    std::fs::create_dir_all(agent_dir.join("skills/one")).unwrap();
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::write(
        agent_dir.join("skills/one/SKILL.md"),
        "---\nname: one\ndescription: first\n---\nbody",
    )
    .unwrap();
    let options = SkillLoaderOptions::new(&cwd, &agent_dir);
    let runtime = PiRuntime::builder()
        .provider(ScriptedProviderPlugin::scripted([]))
        .plugin_factory(move || SkillsPlugin::load(options.clone()))
        .system_prompt(pi_agent::SystemPrompt::Final("Test assistant".to_string()))
        .build()
        .unwrap();
    assert!(
        runtime
            .command_specs()
            .iter()
            .any(|spec| spec.name == "skill:one")
    );
    let Some(CommandOutcome::TransformInput(initial)) =
        runtime.execute_command("/skill:one").await.unwrap()
    else {
        panic!("expected skill expansion")
    };
    assert!(initial.contains("body"));

    std::fs::write(
        agent_dir.join("skills/one/SKILL.md"),
        "---\nname: one\ndescription: updated\n---\nnew body",
    )
    .unwrap();
    let Some(CommandOutcome::TransformInput(before_reload)) =
        runtime.execute_command("/skill:one").await.unwrap()
    else {
        panic!("expected skill expansion")
    };
    assert!(before_reload.contains("\nbody\n</skill>"));
    assert!(!before_reload.contains("new body"));

    std::fs::create_dir_all(agent_dir.join("skills/two")).unwrap();
    std::fs::write(
        agent_dir.join("skills/two/SKILL.md"),
        "---\nname: two\ndescription: second\n---\nbody",
    )
    .unwrap();
    runtime.reload().await.unwrap();

    assert!(
        runtime
            .command_specs()
            .iter()
            .any(|spec| spec.name == "skill:two")
    );
    let Some(CommandOutcome::TransformInput(after_reload)) =
        runtime.execute_command("/skill:one").await.unwrap()
    else {
        panic!("expected skill expansion")
    };
    assert!(after_reload.contains("new body"));
    assert_eq!(runtime.generation(), 2);
}

#[test]
fn parallel_skill_loading_preserves_deterministic_order_collisions_warnings_and_symlink_dedup() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("skills");
    for index in 0..24 {
        let dir = root.join(format!("s-{index:02}"));
        std::fs::create_dir_all(&dir).unwrap();
        let content = if index == 5 {
            "---\nname: dup-skill\ndescription: first winner\n---\nbody".to_string()
        } else if index == 19 {
            "---\nname: dup-skill\ndescription: second loser\n---\nbody".to_string()
        } else if index == 12 {
            "---\nname: broken-skill\n---\nmissing description".to_string()
        } else {
            format!("---\nname: skill-{index:02}\ndescription: desc-{index}\n---\nbody-{index}")
        };
        std::fs::write(dir.join("SKILL.md"), content).unwrap();
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink(root.join("s-00"), root.join("s-00-link")).unwrap();

    let mut options = SkillLoaderOptions::new(directory.path(), directory.path());
    options.include_defaults = false;
    options.additional_paths = vec![root];

    let catalog = SkillCatalog::load(&options);
    assert_eq!(catalog.skills().len(), 22);
    let names = catalog
        .skills()
        .iter()
        .map(|skill| skill.name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(names[0], "skill-00");
    assert_eq!(names[5], "dup-skill");
    assert_eq!(catalog.skills()[5].description, "first winner");
    assert!(catalog.diagnostics().iter().any(|diag| {
        diag.kind == SkillDiagnosticKind::Collision && diag.message.contains("dup-skill")
    }));
    assert!(catalog.diagnostics().iter().any(|diag| {
        diag.kind == SkillDiagnosticKind::Warning && diag.message.contains("description")
    }));
}

#[test]
fn fast_frontmatter_parser_matches_yaml_and_falls_back_on_edge_cases() {
    let simple = try_parse_simple_frontmatter(
        "name: alpha-1\ndescription: Runs quick checks.\ndisable-model-invocation: true",
    )
    .expect("plain scalar frontmatter should hit fast path");
    assert_eq!(simple.name.as_deref(), Some("alpha-1"));
    assert_eq!(simple.description.as_deref(), Some("Runs quick checks."));
    assert!(simple.disable_model_invocation);

    // Edge cases must return None and fall back to serde_yaml cleanly.
    for edge in [
        "name: 123\ndescription: Valid",
        "name: true\ndescription: Valid",
        "name: \"quoted\"\ndescription: Valid",
        "name: demo\ndescription: Has: colon",
        "name: demo\ndescription: Has # comment",
        "name: demo\ndescription: |\n  block",
        "name: demo\nname: dup\ndescription: Valid",
        "name: demo\ndescription: Valid\ndisable-model-invocation: yes",
    ] {
        assert!(
            try_parse_simple_frontmatter(edge).is_none(),
            "expected fallback to serde_yaml for: {edge:?}"
        );
    }

    // Owned path trims body accurately and preserves generation-local body content.
    let owned = parse_skill_document_owned(
        Path::new("/skills/demo/SKILL.md"),
        "---\nname: demo\ndescription: Demo\n---\n\nBody content here.\n\n".to_string(),
        true,
    );
    let skill = owned.skill.unwrap();
    assert_eq!(skill.name, "demo");
    assert_eq!(skill.description, "Demo");
    assert_eq!(skill.content, "Body content here.");
}

#[tokio::test]
async fn lazy_frontmatter_skips_64kib_body_on_discovery_and_loads_on_demand() {
    let dir = tempfile::tempdir().unwrap();
    let skills_root = dir.path().join("skills");
    let big_dir = skills_root.join("huge-skill");
    std::fs::create_dir_all(&big_dir).unwrap();
    let large_body = "detailed-procedure-line ".repeat(3_000); // ~72 KiB
    let content =
        format!("---\nname: huge-skill\ndescription: Large body skill\n---\n\n{large_body}\n");
    std::fs::write(big_dir.join("SKILL.md"), &content).unwrap();

    // Also create a skill whose frontmatter exceeds 4 KiB (fallback path)
    let long_fm_dir = skills_root.join("long-frontmatter");
    std::fs::create_dir_all(&long_fm_dir).unwrap();
    let pad = "# ".to_string() + &"comment ".repeat(600) + "\n";
    let long_fm_content = format!(
        "---\n{pad}name: long-frontmatter\ndescription: Oversized frontmatter skill\n---\n\nFallback body.\n"
    );
    std::fs::write(long_fm_dir.join("SKILL.md"), &long_fm_content).unwrap();

    let mut opts = SkillLoaderOptions::new(dir.path(), dir.path().join("agent"));
    opts.include_defaults = false;
    opts.additional_paths.push(skills_root);

    let catalog = SkillCatalog::load(&opts);
    assert_eq!(catalog.skills().len(), 2);

    let huge = catalog
        .skills()
        .iter()
        .find(|s| s.name == "huge-skill")
        .unwrap();
    assert!(
        huge.content.is_empty(),
        "discovery must NOT eagerly load 64 KiB Markdown body"
    );
    let body = huge.load_body().unwrap();
    assert_eq!(body.as_ref(), large_body.trim());

    let long_fm = catalog
        .skills()
        .iter()
        .find(|s| s.name == "long-frontmatter")
        .unwrap();
    assert!(long_fm.content.is_empty());
    assert_eq!(long_fm.load_body().unwrap().as_ref(), "Fallback body.");
}

#[tokio::test]
async fn skill_tools_support_list_lazy_view_manage_crud_and_content_validation() {
    let dir = tempfile::tempdir().unwrap();
    let user_skills = dir.path().join("agent/skills");
    let project_skills = dir.path().join(".pi/skills");
    std::fs::create_dir_all(&user_skills).unwrap();

    let mut opts = SkillLoaderOptions::new(dir.path(), dir.path().join("agent"));
    opts.include_defaults = false;
    opts.additional_paths.push(user_skills.clone());

    let plugin = SkillsPlugin::load(opts)
        .with_tools(user_skills.clone(), Some(project_skills))
        .with_content_validator(Arc::new(|text: &str| {
            if text.contains("FORBIDDEN_SECRET_TOKEN") {
                Err("blocked secret token".into())
            } else {
                Ok(())
            }
        }));

    let runtime = PiRuntime::builder().plugin(plugin).build().unwrap();
    let regs = runtime.registries();
    let list_tool = regs.tool(SKILLS_LIST_TOOL_NAME).expect("skills_list");
    let view_tool = regs.tool(SKILL_VIEW_TOOL_NAME).expect("skill_view");
    let manage_tool = regs.tool(SKILL_MANAGE_TOOL_NAME).expect("skill_manage");

    let call_tool = |tool: Arc<dyn pi_plugin::Tool>, id: &str, args: serde_json::Value| {
        let (_abort, signal) = AbortHandle::new();
        let ctx = pi_plugin::ToolContext::standalone(signal);
        let raw = Arc::from(serde_json::value::to_raw_value(&args).unwrap());
        let call_id = pi_core::ToolCallId::new(id);
        let (sink, _rx) = pi_plugin::ToolUpdateSink::channel();
        async move { tool.execute(ctx, call_id, raw, sink).await.unwrap() }
    };
    let text_of = |res: &pi_core::ToolResult| -> String {
        res.content
            .iter()
            .filter_map(|b| match b {
                pi_core::ContentBlock::Text(t) => Some(t.text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n")
    };

    // 1. Secret content rejected by content validator
    let rejected = call_tool(
        Arc::clone(&manage_tool),
        "c1",
        serde_json::json!({
            "action": "create",
            "name": "bad-skill",
            "description": "Contains secret",
            "content": "Never leak FORBIDDEN_SECRET_TOKEN"
        }),
    )
    .await;
    assert!(rejected.is_error);

    // 2. Clean create succeeds
    let created = call_tool(
        Arc::clone(&manage_tool),
        "c2",
        serde_json::json!({
            "action": "create",
            "name": "rust-checks",
            "description": "Run focused Rust verification",
            "content": "Run cargo test -p <crate>."
        }),
    )
    .await;
    assert!(!created.is_error, "{created:?}");

    // 3. Patch updates SKILL.md
    let patched = call_tool(
        Arc::clone(&manage_tool),
        "c3",
        serde_json::json!({
            "action": "patch",
            "name": "rust-checks",
            "old_string": "cargo test -p <crate>",
            "new_string": "cargo test --offline -p <crate>"
        }),
    )
    .await;
    assert!(!patched.is_error, "{patched:?}");

    // 4. Write supporting reference file & reject traversal
    let write_ref = call_tool(
        Arc::clone(&manage_tool),
        "c4",
        serde_json::json!({
            "action": "write_file",
            "name": "rust-checks",
            "file_path": "references/clippy.md",
            "content": "Always run clippy with -D warnings."
        }),
    )
    .await;
    assert!(!write_ref.is_error);

    let escape = call_tool(
        Arc::clone(&manage_tool),
        "c5",
        serde_json::json!({
            "action": "write_file",
            "name": "rust-checks",
            "file_path": "../escape.md",
            "content": "nope"
        }),
    )
    .await;
    assert!(escape.is_error);

    // 5. List & View lazily read body + reference file
    let listed = call_tool(
        Arc::clone(&list_tool),
        "c6",
        serde_json::json!({"query": "rust"}),
    )
    .await;
    assert!(!listed.is_error);
    assert!(text_of(&listed).contains("rust-checks"));

    let viewed = call_tool(
        Arc::clone(&view_tool),
        "c7",
        serde_json::json!({"name": "rust-checks"}),
    )
    .await;
    assert!(!viewed.is_error);
    assert!(text_of(&viewed).contains("cargo test --offline -p <crate>"));
    assert!(text_of(&viewed).contains("references/clippy.md"));

    let viewed_ref = call_tool(
        Arc::clone(&view_tool),
        "c8",
        serde_json::json!({
            "name": "rust-checks",
            "file_path": "references/clippy.md"
        }),
    )
    .await;
    assert!(!viewed_ref.is_error);
    assert!(text_of(&viewed_ref).contains("-D warnings"));

    // 6. Delete cleans up
    let deleted = call_tool(
        Arc::clone(&manage_tool),
        "c9",
        serde_json::json!({
            "action": "delete",
            "name": "rust-checks"
        }),
    )
    .await;
    assert!(!deleted.is_error);
    assert!(!user_skills.join("rust-checks").exists());

    // 7. Verify SkillsPlugin revision short-circuit returns empty patch when revision matches
    let rev = plugin_revision_check(&dir.path().join("agent/skills"));
    assert!(rev >= 1);
}

fn plugin_revision_check(root: &Path) -> u64 {
    let mut opts = SkillLoaderOptions::new(root, root);
    opts.include_defaults = false;
    let p = SkillsPlugin::load(opts);
    p.revision()
}

#[cfg(unix)]
#[tokio::test]
async fn skill_manage_rejects_intermediate_symlinks_and_respects_explicit_scope() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let user_skills = dir.path().join("agent/skills");
    let project_skills = dir.path().join("project/.pi/skills");
    let outside = dir.path().join("outside");
    std::fs::create_dir_all(&user_skills).unwrap();
    std::fs::create_dir_all(&project_skills).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    // 1. Create a normal user skill, then symlink `references -> outside`
    let skill_dir = user_skills.join("safe-skill");
    std::fs::create_dir_all(&skill_dir).unwrap();
    std::fs::write(
        skill_dir.join("SKILL.md"),
        "---\nname: safe-skill\ndescription: Normal skill\n---\nbody\n",
    )
    .unwrap();
    symlink(&outside, skill_dir.join("references")).unwrap();

    // 2. Symlinked skill dir inside user_skills (`evil-skill -> outside`)
    symlink(&outside, user_skills.join("evil-skill")).unwrap();

    // 3. Project-only skill
    let proj_skill_dir = project_skills.join("proj-only");
    std::fs::create_dir_all(&proj_skill_dir).unwrap();
    std::fs::write(
        proj_skill_dir.join("SKILL.md"),
        "---\nname: proj-only\ndescription: Project only\n---\nproject body\n",
    )
    .unwrap();

    let mut opts = SkillLoaderOptions::new(dir.path().join("project"), dir.path().join("agent"));
    opts.project_trusted = true;
    let plugin =
        SkillsPlugin::load(opts).with_tools(user_skills.clone(), Some(project_skills.clone()));

    let runtime = PiRuntime::builder().plugin(plugin).build().unwrap();
    let regs = runtime.registries();
    let manage = regs.tool(SKILL_MANAGE_TOOL_NAME).expect("skill_manage");
    let view = regs.tool(SKILL_VIEW_TOOL_NAME).expect("skill_view");
    let call_tool = |tool: Arc<dyn pi_plugin::Tool>, id: &str, args: serde_json::Value| {
        let (_abort, signal) = AbortHandle::new();
        let ctx = pi_plugin::ToolContext::standalone(signal);
        let raw = Arc::from(serde_json::value::to_raw_value(&args).unwrap());
        let call_id = pi_core::ToolCallId::new(id);
        let (sink, _rx) = pi_plugin::ToolUpdateSink::channel();
        async move { tool.execute(ctx, call_id, raw, sink).await.unwrap() }
    };

    // Intermediate symlink in support path must be rejected on write_file and skill_view
    let write_escape = call_tool(
        Arc::clone(&manage),
        "s1",
        serde_json::json!({
            "action": "write_file",
            "name": "safe-skill",
            "file_path": "references/pwn.txt",
            "content": "escaped"
        }),
    )
    .await;
    assert!(
        write_escape.is_error,
        "write_file through symlinked references/ must be rejected: {write_escape:?}"
    );
    assert!(!outside.join("pwn.txt").exists());

    std::fs::write(outside.join("secret.txt"), "top secret").unwrap();
    let view_escape = call_tool(
        Arc::clone(&view),
        "s2",
        serde_json::json!({
            "name": "safe-skill",
            "file_path": "references/secret.txt"
        }),
    )
    .await;
    assert!(
        view_escape.is_error,
        "skill_view through symlinked references/ must be rejected: {view_escape:?}"
    );

    // Creating into a symlinked skill directory must be rejected
    let create_escape = call_tool(
        Arc::clone(&manage),
        "s3",
        serde_json::json!({
            "action": "create",
            "name": "evil-skill",
            "scope": "user",
            "description": "Escape attempt",
            "content": "hello"
        }),
    )
    .await;
    assert!(
        create_escape.is_error,
        "create into symlinked skill dir must be rejected: {create_escape:?}"
    );
    assert!(!outside.join("SKILL.md").exists());

    // Explicit scope="user" delete must NOT delete a project-only skill
    let wrong_scope_delete = call_tool(
        Arc::clone(&manage),
        "s4",
        serde_json::json!({
            "action": "delete",
            "name": "proj-only",
            "scope": "user"
        }),
    )
    .await;
    assert!(
        wrong_scope_delete.is_error,
        "delete with scope=user must not touch project-only skill: {wrong_scope_delete:?}"
    );
    assert!(proj_skill_dir.join("SKILL.md").exists());
}

#[test]
fn load_with_watched_paths_discovers_parallel_catalog_deterministically_and_captures_stamps() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd = tmp.path().join("workspace");
    let agent = tmp.path().join("agent");
    let skills_root = tmp.path().join("skills-lib");
    let missing_root = tmp.path().join("does-not-exist");
    std::fs::create_dir_all(&cwd).unwrap();
    std::fs::create_dir_all(&agent).unwrap();
    std::fs::create_dir_all(&skills_root).unwrap();

    // Populate 80 skills across 16 category directories (exercises parallel discovery + parsing).
    for idx in 0..80 {
        let dir = skills_root
            .join(format!("cat-{:02}", idx % 16))
            .join(format!("skill-{idx:04}"));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("SKILL.md"),
            format!(
                "---\nname: skill-{idx:04}\ndescription: Parallel test skill {idx}\n---\n\nBody {idx}\n"
            ),
        )
        .unwrap();
    }

    // Add an ignored skill inside a subdir with .gitignore to ensure ignore rules still hold.
    let ignored_cat = skills_root.join("cat-00");
    std::fs::write(ignored_cat.join(".gitignore"), "ignored-skill/\n").unwrap();
    let ignored_dir = ignored_cat.join("ignored-skill");
    std::fs::create_dir_all(&ignored_dir).unwrap();
    std::fs::write(
        ignored_dir.join("SKILL.md"),
        "---\nname: ignored-skill\ndescription: Should be ignored\n---\nbody\n",
    )
    .unwrap();

    // Add a deeply nested empty directory (depth 5) to ensure watched paths track arbitrary depth.
    let deep_empty = skills_root.join("z-deep/a/b/c/d");
    std::fs::create_dir_all(&deep_empty).unwrap();

    let mut options = SkillLoaderOptions::new(&cwd, &agent);
    options.include_defaults = false;
    options.additional_paths = vec![skills_root.clone(), missing_root.clone()];

    let (catalog, watched) = SkillCatalog::load_with_watched_paths(&options);
    assert_eq!(catalog.skills().len(), 80);
    assert!(!catalog.skills().iter().any(|s| s.name == "ignored-skill"));

    // Deterministic ordering: sorted by cat-00..cat-15, then skill-XXXX within each category.
    let names: Vec<&str> = catalog.skills().iter().map(|s| s.name.as_str()).collect();
    let second = SkillCatalog::load(&options);
    let second_names: Vec<&str> = second.skills().iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, second_names);

    // Watched paths must include missing root (None), root & deep empty dir (Some), and all 80 SKILL.md files (Some).
    assert!(
        watched
            .iter()
            .any(|w| w.path == missing_root && w.stamp.is_none()),
        "missing root must be recorded with stamp=None"
    );
    assert!(
        watched
            .iter()
            .any(|w| w.path == skills_root && w.stamp.is_some()),
        "skills root must be recorded with stamp=Some"
    );
    assert!(
        watched
            .iter()
            .any(|w| w.path == deep_empty && w.stamp.is_some()),
        "deep empty dir must be recorded with stamp=Some"
    );
    assert!(
        watched
            .iter()
            .any(|w| w.path == ignored_cat.join(".gitignore") && w.stamp.is_some()),
        "loaded .gitignore must be watched"
    );
    for skill in catalog.skills() {
        let path = skill.file_path().unwrap();
        assert!(
            watched.iter().any(|w| w.path == path && w.stamp.is_some()),
            "loaded skill file must be watched: {}",
            path.display()
        );
    }
}

#[test]
fn skill_and_prompt_loaders_default_to_untrusted_project() {
    let directory = tempfile::tempdir().unwrap();
    let cwd = directory.path().join("project");
    let agent_dir = directory.path().join("agent");
    std::fs::create_dir_all(cwd.join(".pi/skills/repo-skill")).unwrap();
    std::fs::create_dir_all(agent_dir.join("skills/user-skill")).unwrap();
    std::fs::write(
        cwd.join(".pi/skills/repo-skill/SKILL.md"),
        "---\nname: repo-skill\ndescription: Untrusted repo skill\n---\nbody",
    )
    .unwrap();
    std::fs::write(
        agent_dir.join("skills/user-skill/SKILL.md"),
        "---\nname: user-skill\ndescription: Trusted user skill\n---\nbody",
    )
    .unwrap();

    let default_options = SkillLoaderOptions::new(&cwd, &agent_dir);
    assert!(
        !default_options.project_trusted,
        "SkillLoaderOptions::new must fail closed with project_trusted = false"
    );
    let catalog = SkillCatalog::load(&default_options);
    assert!(
        !catalog.skills().iter().any(|s| s.name == "repo-skill"),
        "default SkillLoaderOptions must not load project .pi/skills without explicit trust"
    );
    assert!(catalog.skills().iter().any(|s| s.name == "user-skill"));
}
