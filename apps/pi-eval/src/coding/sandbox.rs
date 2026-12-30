//! Isolated evaluation home, bootstrap files, and prompt treatments.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use pi_eval::EvalError;

use crate::coding::CodingFeatureFlag;

pub(crate) fn prepare_isolated_agent_dir(
    isolated_home: &Path,
    source_agent_dir: &Path,
    active_tools: Option<&[String]>,
    feature_overrides: &BTreeMap<CodingFeatureFlag, bool>,
) -> Result<PathBuf, EvalError> {
    let agent_dir = isolated_home.join(".pi/agent");
    std::fs::create_dir_all(&agent_dir)
        .map_err(|error| EvalError::Fixture(format!("cannot prepare eval directories: {error}")))?;
    for name in ["auth.json", "models.json"] {
        copy_bootstrap_file(source_agent_dir, &agent_dir, name)?;
    }
    let memory_enabled = feature_overrides
        .get(&CodingFeatureFlag::Memory)
        .copied()
        .unwrap_or(false);
    std::fs::write(
        agent_dir.join("memory.json"),
        format!("{{\"version\":1,\"enabled\":{memory_enabled}}}\n"),
    )
    .map_err(|error| EvalError::Fixture(format!("cannot write eval memory config: {error}")))?;

    let mut settings = serde_json::Map::new();
    settings.insert(
        "shellCommandPrefix".to_string(),
        serde_json::Value::String(isolated_shell_prefix(isolated_home)),
    );
    if let Some(active_tools) = active_tools {
        settings.insert(
            "defaultTools".to_string(),
            serde_json::to_value(active_tools)
                .map_err(|error| EvalError::Fixture(error.to_string()))?,
        );
    }
    if !feature_overrides.is_empty() {
        let mut features = serde_json::Map::new();
        for (flag, enabled) in feature_overrides {
            features.insert(
                flag.settings_key().to_string(),
                serde_json::Value::Bool(*enabled),
            );
        }
        settings.insert("features".to_string(), serde_json::Value::Object(features));
    }
    let encoded = serde_json::to_string_pretty(&settings)
        .map_err(|error| EvalError::Fixture(error.to_string()))?;
    std::fs::write(agent_dir.join("settings.json"), format!("{encoded}\n"))
        .map_err(|error| EvalError::Fixture(format!("cannot write eval settings: {error}")))?;

    Ok(agent_dir)
}

pub(crate) fn remove_pi_documentation(system_prompt: &str) -> Result<String, String> {
    let documentation_start = system_prompt
        .find("\n\n<docs>\nPi documentation (read only")
        .ok_or_else(|| "default system prompt has no Pi documentation section".to_string())?;
    // Remove only the structured docs section, not the independent addendum or context.
    const DOCUMENTATION_END: &str = "\n</docs>";
    let documentation_end = system_prompt[documentation_start..]
        .find(DOCUMENTATION_END)
        .map(|offset| documentation_start + offset + DOCUMENTATION_END.len())
        .filter(|&end| system_prompt[end..].starts_with('\n'))
        .ok_or_else(|| "default system prompt has no Pi documentation end marker".to_string())?;
    if !system_prompt[documentation_end..].contains("\n<cwd>\n") {
        return Err(
            "default system prompt has no current-working-directory marker after Pi documentation"
                .to_string(),
        );
    }
    Ok(format!(
        "{}{}",
        &system_prompt[..documentation_start],
        &system_prompt[documentation_end..]
    ))
}

pub(crate) fn resolve_local_path(cwd: &Path, path: &Path) -> PathBuf {
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        cwd.join(path)
    }
}

pub(crate) fn resolve_extension_source(cwd: &Path, source: &str) -> String {
    let path = Path::new(source);
    if path.is_absolute() {
        return source.to_string();
    }
    let resolved = cwd.join(path);
    if source.starts_with('.') || resolved.exists() {
        resolved.display().to_string()
    } else {
        source.to_string()
    }
}

fn copy_bootstrap_file(
    source_directory: &Path,
    destination_directory: &Path,
    name: &str,
) -> Result<(), EvalError> {
    let source = source_directory.join(name);
    if !source.exists() {
        return Ok(());
    }
    let destination = destination_directory.join(name);
    std::fs::copy(&source, &destination).map_err(|error| {
        EvalError::Fixture(format!(
            "cannot copy bootstrap file {} to {}: {error}",
            source.display(),
            destination.display()
        ))
    })?;
    Ok(())
}

#[cfg(not(windows))]
fn isolated_shell_prefix(home: &Path) -> String {
    let quoted = format!("'{}'", home.display().to_string().replace('\'', "'\"'\"'"));
    format!(
        "export HOME={quoted}; unset PI_AGENT_DIR PI_CODING_AGENT_DIR PI_EVAL_ARTIFACT_DIR PI_MODEL PI_PROVIDER PI_REASONING_LEVEL PI_SESSION_FILE PI_SESSION_ID;"
    )
}

#[cfg(windows)]
fn isolated_shell_prefix(home: &Path) -> String {
    format!(
        "set \"HOME={}\" && set PI_AGENT_DIR= && set PI_CODING_AGENT_DIR= && set PI_EVAL_ARTIFACT_DIR= && set PI_MODEL= && set PI_PROVIDER= && set PI_REASONING_LEVEL= && set PI_SESSION_FILE= && set PI_SESSION_ID= &&",
        home.display()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documentation_removal_preserves_append_and_project_context() {
        let docs =
            "\n\n<docs>\nPi documentation (read only):\n- Main documentation: README.md\n</docs>";
        let suffix = "\n\n<addendum>\nAppend instructions\n</addendum>\n\n<project_context>Keep this context</project_context>\n\n<cwd>\n/tmp\n</cwd>";
        assert_eq!(
            remove_pi_documentation(&format!("before{docs}{suffix}")).unwrap(),
            format!("before{suffix}")
        );
        assert!(remove_pi_documentation("before").is_err());
        assert!(
            remove_pi_documentation(
                "before\n\n<docs>\nPi documentation (read only):\n<cwd>\n/tmp\n</cwd>"
            )
            .is_err()
        );
        assert!(remove_pi_documentation(&format!("before{docs}\n\nappend")).is_err());
    }

    #[test]
    fn extension_paths_use_the_original_working_directory() {
        let directory = tempfile::tempdir().unwrap();
        std::fs::write(
            directory.path().join("local.ts"),
            "export default () => {};",
        )
        .unwrap();
        for source in ["local.ts", "./missing.ts"] {
            assert_eq!(
                resolve_extension_source(directory.path(), source),
                directory.path().join(source).display().to_string()
            );
        }
        assert_eq!(
            resolve_extension_source(directory.path(), "npm:example-extension"),
            "npm:example-extension"
        );
    }

    #[test]
    fn shell_prefix_isolates_home_and_eval_control_variables() {
        let prefix = isolated_shell_prefix(Path::new("/tmp/pi eval"));
        assert!(prefix.contains("HOME="));
        for name in [
            "PI_AGENT_DIR",
            "PI_CODING_AGENT_DIR",
            "PI_EVAL_ARTIFACT_DIR",
            "PI_MODEL",
            "PI_PROVIDER",
            "PI_REASONING_LEVEL",
            "PI_SESSION_FILE",
            "PI_SESSION_ID",
        ] {
            assert!(prefix.contains(name), "missing {name}");
        }
    }

    #[test]
    fn feature_overrides_write_settings_keys_and_toggle_isolated_memory() {
        let root = tempfile::tempdir().unwrap();
        let source_agent = root.path().join("source");
        std::fs::create_dir_all(&source_agent).unwrap();

        let overrides = std::collections::BTreeMap::from([
            (crate::coding::CodingFeatureFlag::Hashline, true),
            (crate::coding::CodingFeatureFlag::PromptTemplates, false),
            (crate::coding::CodingFeatureFlag::Memory, true),
        ]);
        let home_with_memory = root.path().join("home-with-memory");
        let agent_with_memory =
            prepare_isolated_agent_dir(&home_with_memory, &source_agent, None, &overrides).unwrap();
        let settings: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(agent_with_memory.join("settings.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(settings["features"]["hashline"], serde_json::json!(true));
        assert_eq!(
            settings["features"]["promptTemplates"],
            serde_json::json!(false)
        );
        assert_eq!(settings["features"]["memory"], serde_json::json!(true));
        let memory: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(agent_with_memory.join("memory.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(memory["enabled"], serde_json::json!(true));

        let overrides_no_memory =
            std::collections::BTreeMap::from([(crate::coding::CodingFeatureFlag::Hashline, true)]);
        let home_without_memory = root.path().join("home-without-memory");
        let agent_without_memory = prepare_isolated_agent_dir(
            &home_without_memory,
            &source_agent,
            None,
            &overrides_no_memory,
        )
        .unwrap();
        let memory: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(agent_without_memory.join("memory.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(memory["enabled"], serde_json::json!(false));
    }
}
