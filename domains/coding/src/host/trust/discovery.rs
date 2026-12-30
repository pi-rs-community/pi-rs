use std::path::Path;

use super::{ProjectTrustError, normalize_path};

const TRUST_REQUIRING_PI_RESOURCES: &[&str] = &[
    "mcp.json",
    "settings.json",
    "extensions",
    "plugins",
    "plugins.json",
    "plugins.lock",
    "agents",
    "skills",
    "prompts",
    "themes",
    "SYSTEM.md",
    "APPEND_SYSTEM.md",
];

pub(super) fn has_trust_requiring_project_resources(cwd: &Path) -> Result<bool, ProjectTrustError> {
    let cwd = normalize_path(cwd)?;
    if TRUST_REQUIRING_PI_RESOURCES
        .iter()
        .any(|entry| cwd.join(".pi").join(entry).exists())
    {
        return Ok(true);
    }

    // Conservative trust probe: prompt whenever `.hermes/skills` exists at the Git root,
    // independent of whether Hermes memory is currently enabled in user settings.
    if pi_plugin_memory::hermes::has_trust_requiring_project_skills(&cwd) {
        return Ok(true);
    }
    let git_root = cwd
        .ancestors()
        .find(|ancestor| ancestor.join(".git").exists());
    for ancestor in cwd.ancestors() {
        if ancestor.join(".pi/agents").exists() {
            return Ok(true);
        }
        if git_root == Some(ancestor) {
            break;
        }
    }

    let user_skills = pi_core::path::user_home_dir()
        .and_then(|home| normalize_path(&home.join(".agents").join("skills")).ok());
    for ancestor in cwd.ancestors() {
        let skills = ancestor.join(".agents/skills");
        if skills.exists()
            && user_skills.as_ref().is_none_or(|user_skills| {
                normalize_path(&skills).ok().as_ref() != Some(user_skills)
            })
        {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::has_trust_requiring_project_resources;
    use std::fs;

    #[test]
    fn userprofile_global_agents_skills_are_exempted_when_home_is_unset() {
        const CHILD_ENV: &str = "PI_CODING_TRUST_USERPROFILE_CHILD";
        if let Some(profile_root) = std::env::var_os(CHILD_ENV) {
            let profile_root = std::path::PathBuf::from(profile_root);
            let project_under_profile = profile_root.join("workspace").join("demo-project");
            assert!(
                !has_trust_requiring_project_resources(&project_under_profile).unwrap(),
                "user-global %USERPROFILE%/.agents/skills must not trigger project trust"
            );

            let project_with_local_skills = profile_root.join("workspace").join("untrusted-repo");
            assert!(
                has_trust_requiring_project_resources(&project_with_local_skills).unwrap(),
                "repo-local .agents/skills under %USERPROFILE% must still require project trust"
            );
            return;
        }

        let temp = tempfile::tempdir().unwrap();
        let profile_root = temp.path().join("user-profile");
        let global_skills = profile_root.join(".agents").join("skills").join("global");
        let project_under_profile = profile_root.join("workspace").join("demo-project");
        let project_with_local_skills = profile_root.join("workspace").join("untrusted-repo");
        fs::create_dir_all(&global_skills).unwrap();
        fs::create_dir_all(&project_under_profile).unwrap();
        fs::create_dir_all(
            project_with_local_skills
                .join(".agents")
                .join("skills")
                .join("repo-local"),
        )
        .unwrap();

        let output = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "host::trust::discovery::tests::userprofile_global_agents_skills_are_exempted_when_home_is_unset",
                "--nocapture",
            ])
            .env(CHILD_ENV, &profile_root)
            .env_remove("HOME")
            .env_remove("HOMEDRIVE")
            .env_remove("HOMEPATH")
            .env("USERPROFILE", &profile_root)
            .output()
            .expect("spawn child test process");
        assert!(
            output.status.success(),
            "child process failed:\nstdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}
