use std::path::{Path, PathBuf};

use super::{
    PluginKind, RUST_VERSION, Result, SOURCE_REPOSITORY, commit, invalid, io, stage, validate_id,
    write,
};

#[derive(Debug, Clone)]
pub enum SdkSource {
    /// A pi-rs checkout or its crates/pi-contract directory.
    Path(PathBuf),
    /// Full commit hash, never a moving branch or tag.
    GitRevision(String),
}

#[derive(Debug, Clone)]
pub struct NewOptions {
    pub destination: PathBuf,
    pub name: String,
    pub kind: PluginKind,
    pub sdk: SdkSource,
}

fn sdk_dep_entry(
    workspace_root: Option<&Path>,
    rel_path: &str,
    revision: Option<&str>,
    default_features: Option<bool>,
    features: &[&str],
) -> toml::Value {
    let mut table = toml::Table::new();
    if let Some(root) = workspace_root {
        table.insert(
            "path".into(),
            root.join(rel_path).to_string_lossy().into_owned().into(),
        );
    } else if let Some(rev) = revision {
        table.insert("git".into(), SOURCE_REPOSITORY.into());
        table.insert("rev".into(), rev.into());
    }
    if let Some(df) = default_features {
        table.insert("default-features".into(), df.into());
    }
    if !features.is_empty() {
        table.insert(
            "features".into(),
            toml::Value::Array(features.iter().map(|f| (*f).into()).collect()),
        );
    }
    toml::Value::Table(table)
}

/// Create a standalone plugin crate, a pinned toolchain, and release CI.
/// No dependency resolution, compilation, installation, or network operation occurs.
pub fn new_plugin(options: &NewOptions) -> Result<PathBuf> {
    validate_id(&options.name)?;
    if ["crate", "self", "super", "std", "core", "alloc", "test"].contains(&options.name.as_str()) {
        return Err(invalid(
            "choose a plugin name that is not a Rust reserved crate name",
        ));
    }
    let (workspace_root, revision, local_lockfile) = match &options.sdk {
        SdkSource::Path(path) => {
            let root = if path.join("crates/pi-contract/Cargo.toml").is_file() {
                path.clone()
            } else if path.join("Cargo.toml").is_file()
                && path
                    .parent()
                    .and_then(Path::parent)
                    .is_some_and(|anc| anc.join("crates/pi-contract/Cargo.toml").is_file())
            {
                path.parent().and_then(Path::parent).unwrap().to_path_buf()
            } else {
                return Err(invalid(
                    "--sdk must point to a pi-rs workspace or its crates/pi-contract crate",
                ));
            };
            let root = io(&root, root.canonicalize())?;
            let contract_manifest: toml::Value = toml::from_str(&String::from_utf8_lossy(
                &super::read(&root.join("crates/pi-contract/Cargo.toml"))?,
            ))
            .map_err(|e| invalid(e.to_string()))?;
            if contract_manifest
                .get("package")
                .and_then(|v| v.get("name"))
                .and_then(toml::Value::as_str)
                != Some("pi-contract")
            {
                return Err(invalid(
                    "--sdk must point to a pi-rs workspace or its crates/pi-contract crate",
                ));
            }
            let lockfile = root.join("Cargo.lock");
            let lockfile = lockfile.is_file().then_some(lockfile);
            (Some(root), None, lockfile)
        }
        SdkSource::GitRevision(revision) => {
            if revision.len() != 40 || !revision.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(invalid(
                    "SDK revision must be a full 40-character Git commit hash; use --sdk for a local checkout",
                ));
            }
            (None, Some(revision.as_str()), None)
        }
    };

    let abi_feature = match options.kind {
        PluginKind::Plugin => "abi",
        PluginKind::Provider => "provider-abi",
        PluginKind::Channel => "channel-abi",
    };
    let mut deps = toml::Table::new();
    deps.insert(
        "pi-contract".into(),
        sdk_dep_entry(
            workspace_root.as_deref(),
            "crates/pi-contract",
            revision,
            None,
            &[],
        ),
    );
    deps.insert(
        "pi-plugin-manager".into(),
        sdk_dep_entry(
            workspace_root.as_deref(),
            "crates/pi-plugin-manager",
            revision,
            Some(false),
            &[abi_feature],
        ),
    );
    match options.kind {
        PluginKind::Plugin => {}
        PluginKind::Provider => {
            deps.insert(
                "pi-provider-core".into(),
                sdk_dep_entry(
                    workspace_root.as_deref(),
                    "crates/pi-provider-core",
                    revision,
                    None,
                    &[],
                ),
            );
        }
        PluginKind::Channel => {
            deps.insert(
                "pi-channel-sdk".into(),
                sdk_dep_entry(
                    workspace_root.as_deref(),
                    "domains/daemon/channel-sdk",
                    revision,
                    None,
                    &[],
                ),
            );
        }
    }

    let manifest = toml::Table::from_iter([
        (
            "package".into(),
            toml::Value::Table(toml::Table::from_iter([
                ("name".into(), options.name.clone().into()),
                ("version".into(), "0.1.0".into()),
                ("edition".into(), "2024".into()),
                ("publish".into(), false.into()),
            ])),
        ),
        (
            "lib".into(),
            toml::Value::Table(toml::Table::from_iter([(
                "crate-type".into(),
                toml::Value::Array(vec!["cdylib".into(), "rlib".into()]),
            )])),
        ),
        ("dependencies".into(), toml::Value::Table(deps)),
        // Keep the crate independent of any ancestor workspace.
        ("workspace".into(), toml::Table::new().into()),
    ]);
    let (destination, staging) = stage(&options.destination)?;
    write(
        &staging.path().join("Cargo.toml"),
        toml::to_string_pretty(&manifest).map_err(|e| invalid(e.to_string()))?,
    )?;
    let source_dir = staging.path().join("src");
    io(&source_dir, std::fs::create_dir(&source_dir))?;
    let lib_rs = match options.kind {
        PluginKind::Plugin => format!(
            "use pi_contract::prelude::*;\n\n#[derive(Default)]\npub struct MyPlugin;\n\n#[pi_plugin_manager::native_plugin]\nimpl Plugin for MyPlugin {{}}\n\n#[cfg(test)]\nmod tests {{\n    use super::*;\n\n    #[test]\n    fn exports_expected_identity() {{\n        assert_eq!(MyPlugin.id().as_str(), {:?});\n    }}\n}}\n",
            options.name,
        ),
        PluginKind::Provider => format!(
            "use pi_contract::prelude::*;\nuse pi_provider_core::ProviderPlugin;\n\n#[derive(Default)]\npub struct MyPlugin;\n\n#[pi_plugin_manager::native_provider]\nimpl ProviderPlugin for MyPlugin {{}}\n\n#[cfg(test)]\nmod tests {{\n    use super::*;\n\n    #[test]\n    fn exports_expected_identity() {{\n        assert_eq!(MyPlugin.id().as_str(), {:?});\n    }}\n}}\n",
            options.name,
        ),
        PluginKind::Channel => format!(
            "use pi_channel_sdk::{{ChannelDeliveryError, ChannelPlugin, OutboundDelivery, OutboundReceipt}};\nuse pi_contract::prelude::*;\n\n#[derive(Default)]\npub struct MyPlugin;\n\n#[pi_plugin_manager::channel]\nimpl ChannelPlugin for MyPlugin {{\n    async fn deliver(\n        &self,\n        _item: OutboundDelivery,\n        _signal: AbortSignal,\n    ) -> std::result::Result<OutboundReceipt, ChannelDeliveryError> {{\n        Ok(OutboundReceipt::default())\n    }}\n}}\n\n#[cfg(test)]\nmod tests {{\n    use super::*;\n\n    #[test]\n    fn exports_expected_identity() {{\n        assert_eq!(MyPlugin.id().as_str(), {:?});\n        assert_eq!(MyPlugin.channel_id(), {:?});\n    }}\n}}\n",
            options.name, options.name,
        ),
    };
    write(&source_dir.join("lib.rs"), lib_rs)?;
    write(
        &staging.path().join("rust-toolchain.toml"),
        format!(
            "[toolchain]\nchannel = {RUST_VERSION:?}\nprofile = \"minimal\"\ncomponents = [\"rustfmt\", \"clippy\"]\n"
        ),
    )?;
    write(
        &staging.path().join(".gitignore"),
        "/target/\n/dist/\n/release/\n/.pi/\n/pi-host/\n",
    )?;
    let seeded_lockfile = if let Some(lockfile) = &local_lockfile {
        let bytes = super::read(lockfile)?;
        write(&staging.path().join("Cargo.lock"), bytes)?;
        true
    } else {
        false
    };
    let workflow_dir = staging.path().join(".github/workflows");
    io(&workflow_dir, std::fs::create_dir_all(&workflow_dir))?;
    let workflow = include_str!("../../templates/release.yml")
        .replace(
            "__SDK_REVISION__",
            revision.unwrap_or("REPLACE_WITH_MATCHING_PI_RS_COMMIT"),
        )
        .replace("__RUST_VERSION__", RUST_VERSION);
    let workflow_file = if revision.is_some() {
        "release.yml"
    } else {
        "release.yml.example"
    };
    write(&workflow_dir.join(workflow_file), workflow)?;
    write(
        &staging.path().join("README.md"),
        format!(
            "# {}\n\nA native pi-rs {} plugin.\n\n~~~sh\npi plugin package\npi plugin verify dist\npi plugin install ./dist\n~~~\n\n{} Commit Cargo.lock afterwards and use\npi plugin package --locked --output dist-next for reproducible builds. Outputs must not already exist.\n\nPackaging builds for the running host and validates the binary with its native loader.\nUse a pi-rs binary built from the same SDK checkout, Rust toolchain and Rust flags.\nAn SDK version alone does not establish Rust ABI compatibility. Never bypass a fingerprint mismatch.\n\nThe release workflow builds each target on its native runner, then merges its bundles.\n{}\n\nAfter inspecting the release assets, publish with:\n\n~~~sh\npi plugin publish github --bundle dist --repo OWNER/REPO --tag v0.1.0\n~~~\n\nThis requires an authenticated GitHub CLI and an existing tag. Publication creates a draft first;\na failed upload leaves a draft that can be inspected, and existing assets are never overwritten.\nOnly listed artifacts and release metadata are uploaded.\n",
            options.name,
            options.kind.as_str(),
            if seeded_lockfile {
                "The first package build completes the seeded Cargo.lock."
            } else {
                "The first package build generates Cargo.lock."
            },
            if revision.is_some() {
                "The workflow pins the same SDK revision as Cargo.toml. Commit changes before running it."
            } else {
                "The workflow is a disabled .example: replace the SDK path with a pinned Git dependency, set the matching workflow revision, and rename it to .yml before enabling CI."
            },
        ),
    )?;
    commit(&destination, staging)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn creates_each_kind_without_overwriting_user_work() {
        let root = tempfile::tempdir().unwrap();
        for kind in [
            PluginKind::Plugin,
            PluginKind::Provider,
            PluginKind::Channel,
        ] {
            let options = NewOptions {
                destination: root.path().join(kind.as_str()),
                name: format!("hello-{}", kind.as_str()),
                kind,
                sdk: SdkSource::GitRevision("a".repeat(40)),
            };
            let path = new_plugin(&options).unwrap();
            let manifest: toml::Value =
                toml::from_str(&std::fs::read_to_string(path.join("Cargo.toml")).unwrap()).unwrap();
            assert_eq!(
                manifest["dependencies"]["pi-contract"]["rev"].as_str(),
                Some("a".repeat(40).as_str())
            );
            let expected_feature = match kind {
                PluginKind::Plugin => "abi",
                PluginKind::Provider => "provider-abi",
                PluginKind::Channel => "channel-abi",
            };
            assert_eq!(
                manifest["dependencies"]["pi-plugin-manager"]["features"][0].as_str(),
                Some(expected_feature)
            );
            assert!(path.join(".github/workflows/release.yml").is_file());
            assert!(
                new_plugin(&options)
                    .unwrap_err()
                    .to_string()
                    .contains("already exists")
            );
        }
    }

    #[test]
    fn rejects_unsafe_names_and_unpinned_revisions_before_writing() {
        let root = tempfile::tempdir().unwrap();
        let mut options = NewOptions {
            destination: root.path().join("output"),
            name: "../escape".into(),
            kind: PluginKind::Plugin,
            sdk: SdkSource::GitRevision("a".repeat(40)),
        };
        assert!(new_plugin(&options).is_err());
        options.name = "hello".into();
        options.sdk = SdkSource::GitRevision("main".into());
        assert!(new_plugin(&options).is_err());
        assert!(!options.destination.exists());
    }
}
