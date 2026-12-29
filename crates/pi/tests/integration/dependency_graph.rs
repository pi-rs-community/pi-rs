//! Keep product implementations out of the shared core/eval production dependency graph.
//! Every crates/ package also excludes domain products from its own test dependencies.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;

use serde::Deserialize;

const GENERIC_PACKAGES: &[&str] = &[
    "pi-core",
    "pi-contract",
    "pi-provider-core",
    "pi-tui-sdk",
    "pi-agent",
    "pi-session-core",
    "pi-session",
    "pi-eval",
];
const FORBIDDEN_PI_CONTRACT_NORMAL_DEPS: &[&str] = &[
    "regex",
    "ratatui-core",
    "ratatui-widgets",
    "uuid",
    "schemars",
    "reqwest",
    "rusqlite",
];
const FORBIDDEN_SESSION_CORE_DISK_DEPS: &[&str] = &[
    "same-file",
    "tempfile",
    "pi-session-jsonl",
    "pi-session-sqlite",
];
const FORBIDDEN_SESSION_RUNTIME_DISK_DEPS: &[&str] =
    &["same-file", "pi-session-jsonl", "pi-session-sqlite"];
const SDK_FACADE_PACKAGES: &[&str] = &["pi", "pi-macros"];
const DOMAIN_PRODUCTS: &[&str] = &[
    "pi-coding",
    "pi-coding-eval",
    "pi-daemon",
    "pi-daemon-store",
    "pi-channel-kit",
];
const DAEMON_STORE_FORBIDDEN_CODING_DEPS: &[&str] = &["pi-coding", "pi-workspace"];
const CODING_FORBIDDEN_DAEMON_DEPS: &[&str] = &["pi-daemon", "pi-daemon-store", "pi-channel-kit"];
const PRODUCT_DIRECTORIES: &[&str] = &["domains", "apps", "plugins", "bindings", "packages"];
const NON_PLUGIN_PRODUCT_DIRECTORIES: &[&str] = &["domains", "apps", "bindings", "packages"];

#[derive(Deserialize)]
struct Metadata {
    workspace_root: PathBuf,
    workspace_members: Vec<String>,
    packages: Vec<Package>,
    resolve: Option<Resolution>,
}

#[derive(Deserialize)]
struct Package {
    id: String,
    name: String,
    manifest_path: PathBuf,
}

#[derive(Deserialize)]
struct Resolution {
    nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
    id: String,
    deps: Vec<Dependency>,
}

#[derive(Deserialize)]
struct Dependency {
    name: String,
    pkg: String,
    dep_kinds: Vec<DependencyUse>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum DependencyKind {
    Build,
    Dev,
}

#[derive(Deserialize)]
struct DependencyUse {
    /// Cargo represents a normal dependency as null.
    kind: Option<DependencyKind>,
    target: Option<String>,
}

impl Dependency {
    fn uses(&self, include_dev: bool) -> impl Iterator<Item = &DependencyUse> {
        self.dep_kinds
            .iter()
            .filter(move |usage| include_dev || usage.kind != Some(DependencyKind::Dev))
    }

    fn description(&self, include_dev: bool) -> String {
        let uses = self
            .uses(include_dev)
            .map(|usage| {
                let kind = match usage.kind {
                    Some(DependencyKind::Build) => "build",
                    Some(DependencyKind::Dev) => "dev",
                    None => "normal",
                };
                match &usage.target {
                    Some(target) => format!("{kind} @ {target}"),
                    None => kind.to_string(),
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("{}; {uses}", self.name)
    }
}

fn product_manifest<'a>(package: &'a Package, workspace: &Path) -> Option<&'a Path> {
    manifest_in_directories(package, workspace, PRODUCT_DIRECTORIES)
}

fn manifest_in_directories<'a>(
    package: &'a Package,
    workspace: &Path,
    directories: &[&str],
) -> Option<&'a Path> {
    let relative = package.manifest_path.strip_prefix(workspace).ok()?;
    let directory = relative.components().next()?.as_os_str().to_str()?;
    directories.contains(&directory).then_some(relative)
}

fn named_workspace_packages<'a>(
    metadata: &'a Metadata,
    names: &[&str],
) -> Result<Vec<&'a Package>, String> {
    names
        .iter()
        .map(|name| {
            let candidates = metadata
                .packages
                .iter()
                .filter(|package| {
                    package.name == *name && metadata.workspace_members.contains(&package.id)
                })
                .collect::<Vec<_>>();
            match candidates.as_slice() {
                [package] => Ok(*package),
                _ => Err(format!(
                    "expected exactly one workspace package named {name}, found {}",
                    candidates.len()
                )),
            }
        })
        .collect()
}

fn dependency_violations(metadata: &Metadata, roots: &[&str]) -> Result<Vec<String>, String> {
    let roots = named_workspace_packages(metadata, roots)?;
    trace_dependency_violations(metadata, &roots, false, |package| {
        product_manifest(package, &metadata.workspace_root).is_some()
    })
}

fn sdk_facade_violations(metadata: &Metadata) -> Result<Vec<String>, String> {
    let roots = named_workspace_packages(metadata, SDK_FACADE_PACKAGES)?;
    trace_dependency_violations(metadata, &roots, false, |package| {
        manifest_in_directories(
            package,
            &metadata.workspace_root,
            NON_PLUGIN_PRODUCT_DIRECTORIES,
        )
        .is_some()
    })
}

fn domain_dependency_violations(metadata: &Metadata) -> Result<Vec<String>, String> {
    let products = named_workspace_packages(metadata, DOMAIN_PRODUCTS)?;
    let product_ids = products
        .iter()
        .map(|package| package.id.as_str())
        .collect::<HashSet<_>>();
    let mut roots = metadata
        .packages
        .iter()
        .filter(|package| {
            metadata.workspace_members.contains(&package.id)
                && package
                    .manifest_path
                    .starts_with(metadata.workspace_root.join("crates"))
        })
        .collect::<Vec<_>>();
    if roots.is_empty() {
        return Err("cargo metadata has no workspace packages under crates/".to_string());
    }
    roots.sort_by(|left, right| left.name.cmp(&right.name));
    trace_dependency_violations(metadata, &roots, true, |package| {
        product_ids.contains(package.id.as_str())
    })
}

fn daemon_store_coding_decoupling_violations(metadata: &Metadata) -> Result<Vec<String>, String> {
    let daemon_store = named_workspace_packages(metadata, &["pi-daemon-store"])?;
    let forbidden_for_store =
        named_workspace_packages(metadata, DAEMON_STORE_FORBIDDEN_CODING_DEPS)?
            .into_iter()
            .map(|package| package.id.as_str())
            .collect::<HashSet<_>>();
    let mut violations = trace_dependency_violations(metadata, &daemon_store, false, |package| {
        forbidden_for_store.contains(package.id.as_str())
    })?;

    let coding = named_workspace_packages(metadata, &["pi-coding"])?;
    let forbidden_for_coding = named_workspace_packages(metadata, CODING_FORBIDDEN_DAEMON_DEPS)?
        .into_iter()
        .map(|package| package.id.as_str())
        .collect::<HashSet<_>>();
    violations.extend(trace_dependency_violations(
        metadata,
        &coding,
        true,
        |package| forbidden_for_coding.contains(package.id.as_str()),
    )?);

    Ok(violations)
}

fn trace_dependency_violations(
    metadata: &Metadata,
    roots: &[&Package],
    include_root_dev: bool,
    forbidden: impl Fn(&Package) -> bool,
) -> Result<Vec<String>, String> {
    let resolve = metadata
        .resolve
        .as_ref()
        .ok_or("cargo metadata omitted its dependency resolution")?;
    let packages = metadata
        .packages
        .iter()
        .map(|package| (package.id.as_str(), package))
        .collect::<HashMap<_, _>>();
    let nodes = resolve
        .nodes
        .iter()
        .map(|node| (node.id.as_str(), node))
        .collect::<HashMap<_, _>>();
    let mut violations = Vec::new();

    for root in roots {
        let mut pending = VecDeque::from([(root.id.as_str(), root.name.clone())]);
        let mut visited = HashSet::new();
        while let Some((id, path)) = pending.pop_front() {
            if !visited.insert(id) {
                continue;
            }
            let package = packages
                .get(id)
                .ok_or_else(|| format!("dependency package {id} is absent from cargo metadata"))?;
            let node = nodes
                .get(id)
                .ok_or_else(|| format!("dependency node {id} is absent from cargo resolution"))?;
            if forbidden(package) {
                let manifest = package
                    .manifest_path
                    .strip_prefix(&metadata.workspace_root)
                    .unwrap_or(&package.manifest_path);
                violations.push(format!("{path} ({})", manifest.display()));
            }
            // A package's tests include its own dev dependencies, not the dev dependencies
            // of packages it consumes. Every crates/ workspace package is checked as a root.
            let include_dev = include_root_dev && id == root.id;
            for dependency in &node.deps {
                if dependency.dep_kinds.is_empty() {
                    return Err(format!(
                        "cargo metadata omitted dependency kinds for {id} -> {}",
                        dependency.pkg
                    ));
                }
                if dependency.uses(include_dev).next().is_none() {
                    continue;
                }
                // The resolved package ID is authoritative. `name` may be a dependency alias.
                let target = packages.get(dependency.pkg.as_str()).ok_or_else(|| {
                    format!(
                        "dependency package {} is absent from cargo metadata",
                        dependency.pkg
                    )
                })?;
                pending.push_back((
                    target.id.as_str(),
                    format!(
                        "{path} --[{}]--> {}",
                        dependency.description(include_dev),
                        target.name
                    ),
                ));
            }
        }
    }
    Ok(violations)
}

fn workspace_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("pi must live under crates/")
}

fn load_workspace_metadata() -> Metadata {
    let workspace = workspace_root();
    let output = Command::new(env!("CARGO"))
        .current_dir(workspace)
        // Include optional dependencies and every target. A platform filter would hide leaks.
        .args([
            "metadata",
            "--locked",
            "--format-version=1",
            "--all-features",
        ])
        .output()
        .expect("run cargo metadata for the domain dependency boundary");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout)
        .expect("decode cargo metadata with resolved dependency kinds")
}

#[test]
fn workspace_respects_domain_dependency_boundaries() {
    let workspace = workspace_root();
    let metadata = load_workspace_metadata();
    let mut violations = dependency_violations(&metadata, GENERIC_PACKAGES)
        .expect("validate a complete dependency graph for every generic package");
    violations
        .extend(sdk_facade_violations(&metadata).expect("validate SDK facade boundaries for pi"));
    violations.extend(
        domain_dependency_violations(&metadata)
            .expect("validate domain product boundaries for every crates/ workspace package"),
    );
    let session_core_roots =
        named_workspace_packages(&metadata, &["pi-session-core"]).expect("locate pi-session-core");
    violations.extend(
        trace_dependency_violations(&metadata, &session_core_roots, false, |package| {
            FORBIDDEN_SESSION_CORE_DISK_DEPS.contains(&package.name.as_str())
        })
        .expect("validate zero disk/JSONL dependencies in pi-session-core"),
    );
    let session_runtime_roots =
        named_workspace_packages(&metadata, &["pi-session"]).expect("locate pi-session");
    violations.extend(
        trace_dependency_violations(&metadata, &session_runtime_roots, false, |package| {
            FORBIDDEN_SESSION_RUNTIME_DISK_DEPS.contains(&package.name.as_str())
        })
        .expect("validate zero JSONL/same-file dependencies in pi-session"),
    );
    let resolve = metadata
        .resolve
        .as_ref()
        .expect("cargo metadata must include resolved graph");
    let packages_by_id = metadata
        .packages
        .iter()
        .map(|package| (package.id.as_str(), package))
        .collect::<HashMap<_, _>>();
    for root in &session_runtime_roots {
        if let Some(node) = resolve.nodes.iter().find(|node| node.id == root.id) {
            for dep in &node.deps {
                if dep.uses(false).next().is_some()
                    && let Some(target) = packages_by_id.get(dep.pkg.as_str())
                    && target.name == "tempfile"
                {
                    violations.push(format!(
                        "{} --[{}]--> {}",
                        root.name,
                        dep.description(false),
                        target.name
                    ));
                }
            }
        }
    }

    let minimal_output = Command::new(env!("CARGO"))
        .current_dir(workspace)
        .args([
            "tree",
            "--locked",
            "-p",
            "pi",
            "--no-default-features",
            "-e",
            "normal,build",
            "--prefix",
            "none",
            "--format",
            "{p}",
        ])
        .output()
        .expect("run cargo tree for minimal pi without default plugin features");
    assert!(
        minimal_output.status.success(),
        "minimal pi cargo tree failed: {}",
        String::from_utf8_lossy(&minimal_output.stderr)
    );
    let tree_text = String::from_utf8_lossy(&minimal_output.stdout);
    let workspace_packages = metadata
        .packages
        .iter()
        .filter(|package| metadata.workspace_members.contains(&package.id))
        .map(|package| (package.name.as_str(), package))
        .collect::<HashMap<_, _>>();
    for line in tree_text.lines() {
        let Some(name) = line.split_whitespace().next() else {
            continue;
        };
        if let Some(package) = workspace_packages.get(name)
            && let Some(manifest) = product_manifest(package, &metadata.workspace_root)
        {
            violations.push(format!(
                "pi (--no-default-features) --> {} ({})",
                package.name,
                manifest.display()
            ));
        }
    }

    assert!(
        violations.is_empty(),
        "shared core/eval production dependencies must point inward and crates/ tests must not depend on domain products; forbidden dependency paths:\n{}",
        violations.join("\n")
    );
}

#[test]
fn daemon_store_and_coding_remain_decoupled() {
    let metadata = load_workspace_metadata();
    let violations = daemon_store_coding_decoupling_violations(&metadata)
        .expect("validate mutual decoupling between pi-daemon-store and pi-coding");
    assert!(
        violations.is_empty(),
        "pi-daemon-store and pi-coding must remain mutually decoupled; forbidden dependency paths:\n{}",
        violations.join("\n")
    );
}

#[test]
fn wiki_memory_plugin_has_no_domain_or_daemon_dependencies() {
    let metadata = load_workspace_metadata();
    let wiki = named_workspace_packages(&metadata, &["pi-plugin-memory"])
        .expect("pi-plugin-memory must be a workspace member");
    let forbidden = named_workspace_packages(
        &metadata,
        &[
            "pi-coding",
            "pi-daemon",
            "pi-daemon-store",
            "pi-channel-kit",
            "pi-plugin-feishu",
            "pi-plugin-memory-hermes",
        ],
    )
    .expect("forbidden packages must exist in workspace")
    .into_iter()
    .map(|package| package.id.as_str())
    .collect::<HashSet<_>>();
    let violations = trace_dependency_violations(&metadata, &wiki, true, |package| {
        forbidden.contains(package.id.as_str())
    })
    .expect("dependency traversal should succeed");
    assert!(
        violations.is_empty(),
        "pi-plugin-memory must remain domain-neutral without coding/daemon/hermes/feishu deps: {violations:#?}"
    );
}

#[test]
fn pi_contract_is_zero_bloat_and_pi_plugin_is_deleted() {
    let metadata = load_workspace_metadata();
    let workspace_names = metadata
        .packages
        .iter()
        .filter(|package| metadata.workspace_members.contains(&package.id))
        .map(|package| package.name.as_str())
        .collect::<HashSet<_>>();

    assert!(
        !workspace_names.contains("pi-plugin"),
        "legacy monolith crate `pi-plugin` must be completely deleted"
    );
    assert!(
        !workspace_names.contains("pi-provider"),
        "legacy `pi-provider` must be renamed/merged into `pi-provider-core`"
    );
    for required in [
        "pi-contract",
        "pi-provider-core",
        "pi-tui-sdk",
        "pi-channel-sdk",
    ] {
        assert!(
            workspace_names.contains(required),
            "expected split contract crate `{required}` in workspace"
        );
    }

    let contract_roots =
        named_workspace_packages(&metadata, &["pi-contract"]).expect("locate pi-contract");
    let violations = trace_dependency_violations(&metadata, &contract_roots, false, |package| {
        FORBIDDEN_PI_CONTRACT_NORMAL_DEPS.contains(&package.name.as_str())
    })
    .expect("trace pi-contract transitive normal dependencies");
    assert!(
        violations.is_empty(),
        "pi-contract must remain zero-bloat without heavy transitive normal deps:\n{}",
        violations.join("\n")
    );

    let regex_free_roots = named_workspace_packages(&metadata, &["pi-provider-core", "pi-tui-sdk"])
        .expect("locate pi-provider-core and pi-tui-sdk");
    let regex_violations =
        trace_dependency_violations(&metadata, &regex_free_roots, false, |package| {
            package.name == "regex"
        })
        .expect("trace regex in contract crates");
    assert!(
        regex_violations.is_empty(),
        "pi-provider-core and pi-tui-sdk must not depend on `regex`:\n{}",
        regex_violations.join("\n")
    );
}

#[test]
fn pi_coding_tools_and_pi_workspace_are_consolidated_and_decoupled_from_session() {
    let metadata = load_workspace_metadata();
    let workspace_names = metadata
        .packages
        .iter()
        .filter(|package| metadata.workspace_members.contains(&package.id))
        .map(|package| package.name.as_str())
        .collect::<HashSet<_>>();

    assert!(
        workspace_names.contains("pi-coding-tools"),
        "expected consolidated `pi-coding-tools` crate in workspace"
    );
    for retired in [
        "pi-tool-support",
        "pi-plugin-read",
        "pi-plugin-write",
        "pi-plugin-edit",
        "pi-plugin-hashline-edit",
        "pi-plugin-grep",
        "pi-plugin-find",
        "pi-plugin-ls",
        "pi-plugin-bash",
        "pi-plugin-powershell",
        "pi-plugin-tool-images",
    ] {
        assert!(
            !workspace_names.contains(retired),
            "retired tool micro-crate `{retired}` must be deleted"
        );
    }

    let decoupled_roots = named_workspace_packages(&metadata, &["pi-coding-tools", "pi-workspace"])
        .expect("locate pi-coding-tools and pi-workspace");
    let session_violations =
        trace_dependency_violations(&metadata, &decoupled_roots, true, |package| {
            matches!(package.name.as_str(), "pi-session" | "pi-agent")
        })
        .expect("trace session/agent dependencies from pi-coding-tools and pi-workspace");
    assert!(
        session_violations.is_empty(),
        "pi-coding-tools and pi-workspace must have zero transitive dependencies on pi-session or pi-agent:\n{}",
        session_violations.join("\n")
    );

    let tools_roots =
        named_workspace_packages(&metadata, &["pi-coding-tools"]).expect("locate pi-coding-tools");
    let icu_violations = trace_dependency_violations(&metadata, &tools_roots, false, |package| {
        matches!(package.name.as_str(), "icu_collator" | "icu_locale")
    })
    .expect("trace icu_collator in pi-coding-tools");
    assert!(
        icu_violations.is_empty(),
        "pi-coding-tools must not pull icu_collator or icu_locale:\n{}",
        icu_violations.join("\n")
    );

    let cli_roots = named_workspace_packages(&metadata, &["pi-cli"]).expect("locate pi-cli");
    let resolve = metadata
        .resolve
        .as_ref()
        .expect("cargo metadata must include resolved graph");
    let packages_by_id = metadata
        .packages
        .iter()
        .map(|package| (package.id.as_str(), package))
        .collect::<HashMap<_, _>>();
    if let Some(node) = resolve.nodes.iter().find(|node| node.id == cli_roots[0].id) {
        for dep in &node.deps {
            if dep.uses(false).next().is_some()
                && let Some(target) = packages_by_id.get(dep.pkg.as_str())
            {
                assert_ne!(
                    target.name, "pi-coding-tools",
                    "pi-cli normal dependencies must access tools through pi-coding / FrozenRegistries, not directly via pi-coding-tools"
                );
            }
        }
    }
}

#[test]
fn providers_and_mcp_are_consolidated_and_decoupled() {
    let metadata = load_workspace_metadata();
    let workspace_names = metadata
        .packages
        .iter()
        .filter(|package| metadata.workspace_members.contains(&package.id))
        .map(|package| package.name.as_str())
        .collect::<HashSet<_>>();

    for required in [
        "pi-wire-openai",
        "pi-wire-anthropic",
        "pi-wire-cloud",
        "pi-provider-catalog",
    ] {
        assert!(
            workspace_names.contains(required),
            "expected consolidated provider crate `{required}` in workspace"
        );
    }

    for retired in [
        "pi-plugin-openai",
        "pi-plugin-anthropic",
        "pi-plugin-google",
        "pi-plugin-bedrock",
        "pi-plugin-mistral",
        "pi-plugin-xai",
        "pi-plugin-openrouter",
        "pi-plugin-copilot",
        "pi-plugin-azure-openai",
        "pi-plugin-gateways",
        "pi-plugin-models",
    ] {
        assert!(
            !workspace_names.contains(retired),
            "retired vendor provider crate `{retired}` must be deleted"
        );
    }

    for wire in ["pi-wire-openai", "pi-wire-anthropic", "pi-wire-cloud"] {
        let roots = named_workspace_packages(&metadata, &[wire]).expect("locate wire crate");
        let mutual_violations = trace_dependency_violations(&metadata, &roots, false, |package| {
            package.name != wire
                && matches!(
                    package.name.as_str(),
                    "pi-wire-openai"
                        | "pi-wire-anthropic"
                        | "pi-wire-cloud"
                        | "pi-provider-catalog"
                )
        })
        .expect("trace wire crate independence");
        assert!(
            mutual_violations.is_empty(),
            "`{wire}` must remain independent of sibling wire crates and `pi-provider-catalog`:\n{}",
            mutual_violations.join("\n")
        );
    }

    let mcp_roots =
        named_workspace_packages(&metadata, &["pi-plugin-mcp"]).expect("locate pi-plugin-mcp");
    let mcp_violations = trace_dependency_violations(&metadata, &mcp_roots, true, |package| {
        matches!(
            package.name.as_str(),
            "pi-provider-catalog" | "pi-js-plugin"
        )
    })
    .expect("trace pi-plugin-mcp decoupling");
    assert!(
        mcp_violations.is_empty(),
        "pi-plugin-mcp must have zero dependencies on pi-provider-catalog or pi-js-plugin:\n{}",
        mcp_violations.join("\n")
    );

    let cli_roots = named_workspace_packages(&metadata, &["pi-cli"]).expect("locate pi-cli");
    let resolve = metadata
        .resolve
        .as_ref()
        .expect("cargo metadata must include resolved graph");
    let packages_by_id = metadata
        .packages
        .iter()
        .map(|package| (package.id.as_str(), package))
        .collect::<HashMap<_, _>>();
    if let Some(node) = resolve.nodes.iter().find(|node| node.id == cli_roots[0].id) {
        for dep in &node.deps {
            if dep.uses(false).next().is_some()
                && let Some(target) = packages_by_id.get(dep.pkg.as_str())
            {
                assert!(
                    !target.name.starts_with("pi-wire-"),
                    "pi-cli must not directly depend on wire crate `{}`",
                    target.name
                );
            }
        }
    }
}

#[test]
fn headless_products_exclude_tui_plugins() {
    let workspace = workspace_root();
    let forbidden = [
        "pi-plugin-tidy",
        "pi-plugin-starline",
        "pi-tui-kit",
        "pi-tui-runtime",
        "pi-markdown",
    ];

    for (label, args) in [
        (
            "pi-coding (default features)",
            vec![
                "tree",
                "--locked",
                "-p",
                "pi-coding",
                "-e",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ],
        ),
        (
            "pi-eval-cli",
            vec![
                "tree",
                "--locked",
                "-p",
                "pi-eval-cli",
                "-e",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ],
        ),
        (
            "pi-daemon",
            vec![
                "tree",
                "--locked",
                "-p",
                "pi-daemon",
                "-e",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ],
        ),
        (
            "pi (--all-features)",
            vec![
                "tree",
                "--locked",
                "-p",
                "pi",
                "--all-features",
                "-e",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ],
        ),
        (
            "pi (--no-default-features)",
            vec![
                "tree",
                "--locked",
                "-p",
                "pi",
                "--no-default-features",
                "-e",
                "normal,build",
                "--prefix",
                "none",
                "--format",
                "{p}",
            ],
        ),
    ] {
        let output = Command::new(env!("CARGO"))
            .current_dir(workspace)
            .args(&args)
            .output()
            .unwrap_or_else(|error| panic!("run cargo tree for {label}: {error}"));
        assert!(
            output.status.success(),
            "cargo tree failed for {label}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let tree = String::from_utf8_lossy(&output.stdout);
        for line in tree.lines() {
            let Some(name) = line.split_whitespace().next() else {
                continue;
            };
            assert!(
                !forbidden.contains(&name),
                "{label} must not depend on TUI plugin `{name}`"
            );
        }
    }
}

fn longest_internal_normal_chain<'a>(
    metadata: &'a Metadata,
    included_ids: &HashSet<&'a str>,
) -> (usize, Vec<&'a str>) {
    let resolve = metadata
        .resolve
        .as_ref()
        .expect("cargo metadata must include resolved graph");
    let packages_by_id = metadata
        .packages
        .iter()
        .filter(|package| included_ids.contains(package.id.as_str()))
        .map(|package| (package.id.as_str(), package))
        .collect::<HashMap<_, _>>();
    let mut adjacency: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
    for node in &resolve.nodes {
        if !included_ids.contains(node.id.as_str()) {
            continue;
        }
        let edges = node
            .deps
            .iter()
            .filter(|dep| included_ids.contains(dep.pkg.as_str()))
            .filter(|dep| dep.dep_kinds.iter().any(|usage| usage.kind.is_none()))
            .map(|dep| dep.pkg.as_str())
            .collect::<Vec<_>>();
        adjacency.insert(node.id.as_str(), edges);
    }

    fn dfs<'a>(
        node: &'a str,
        adjacency: &HashMap<&'a str, Vec<&'a str>>,
        packages_by_id: &HashMap<&'a str, &'a Package>,
        memo: &mut HashMap<&'a str, (usize, Vec<&'a str>)>,
        visiting: &mut HashSet<&'a str>,
    ) -> (usize, Vec<&'a str>) {
        if let Some(cached) = memo.get(node) {
            return cached.clone();
        }
        assert!(
            visiting.insert(node),
            "cycle detected in internal normal dependency graph at `{node}`"
        );
        let name = packages_by_id[node].name.as_str();
        let mut best_edges = 0usize;
        let mut best_path = vec![name];
        if let Some(neighbors) = adjacency.get(node) {
            for &next in neighbors {
                let (child_edges, child_path) =
                    dfs(next, adjacency, packages_by_id, memo, visiting);
                let candidate_edges = 1 + child_edges;
                if candidate_edges > best_edges {
                    best_edges = candidate_edges;
                    let mut path = Vec::with_capacity(1 + child_path.len());
                    path.push(name);
                    path.extend(child_path);
                    best_path = path;
                }
            }
        }
        visiting.remove(node);
        let result = (best_edges, best_path);
        memo.insert(node, result.clone());
        result
    }

    let mut memo = HashMap::new();
    let mut visiting = HashSet::new();
    let mut ids = included_ids.iter().copied().collect::<Vec<_>>();
    ids.sort_unstable();
    ids.into_iter()
        .map(|id| dfs(id, &adjacency, &packages_by_id, &mut memo, &mut visiting))
        .max_by_key(|(edges, _)| *edges)
        .unwrap_or((0, Vec::new()))
}

#[test]
fn tranche_1_workspace_crate_ceiling_and_dag_depth_gate() {
    let metadata = load_workspace_metadata();
    let member_count = metadata.workspace_members.len();
    assert!(
        member_count <= 64,
        "Workspace crate count ceiling exceeded: found {member_count} members (expected <= 64; +2 for thin apps/pi-launcher and opt-in apps/pi-daemon)"
    );

    let core_and_plugin_ids = metadata
        .packages
        .iter()
        .filter(|package| metadata.workspace_members.contains(&package.id))
        .filter(|package| {
            manifest_in_directories(package, &metadata.workspace_root, &["crates", "plugins"])
                .is_some()
        })
        .map(|package| package.id.as_str())
        .collect::<HashSet<_>>();
    let (core_plugin_edges, core_plugin_path) =
        longest_internal_normal_chain(&metadata, &core_and_plugin_ids);
    assert!(
        core_plugin_edges <= 6,
        "Core + plugin internal normal DAG depth exceeded 6 edges (found {core_plugin_edges}): {}",
        core_plugin_path.join(" -> ")
    );

    let all_workspace_ids = metadata
        .workspace_members
        .iter()
        .map(String::as_str)
        .collect::<HashSet<_>>();
    let (full_workspace_edges, full_workspace_path) =
        longest_internal_normal_chain(&metadata, &all_workspace_ids);
    // Outer product/app/binding shells add `pi-napi -> pi-cli -> pi-daemon -> pi-coding` (4 hops)
    // above the 6-edge core+plugin DAG.
    assert!(
        full_workspace_edges <= 10,
        "Full workspace (--all-features) internal normal DAG depth exceeded 10 edges (found {full_workspace_edges}): {}",
        full_workspace_path.join(" -> ")
    );
}
