//! External Stable C-ABI v1 declarative UI plugin integration tests.
//!
//! External dynamic (`cdylib`) plugins render UI strictly through serializable
//! `UiSurfaceFrame` / `Presentation` messages over `HostVTableV1` rather than
//! linking host `ratatui` Rust-ABI types.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

use pi_agent::PiRuntime;
use pi_contract::prelude::async_trait;
use pi_contract::{
    CommandContext, CommandOutcome, ModelsContextAccess, NoticeLevel, PluginContextEpoch,
    PluginContextResult, PresentationMode, SessionContextAccess, UiCommand, UiContextAccess,
    UiInteraction, UiSurfaceEvent, UiSurfaceFrame,
};
use pi_core::AbortHandle;
use pi_plugin_manager::loader::{NativePluginLoader, NativePluginLoaderOptions};

fn workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("pi-plugin-manager must live under workspace root")
        .to_path_buf()
}

fn fixture_target_dir(subdir: &str) -> PathBuf {
    let executable = std::env::current_exe().unwrap();
    executable
        .parent()
        .and_then(Path::parent)
        .unwrap()
        .join(subdir)
}

fn build_pi_plugin_example(example: &str, cache_dir: &Path) -> PathBuf {
    let status = Command::new(env!("CARGO"))
        .args([
            "build",
            "-p",
            "pi-plugin-manager",
            "--no-default-features",
            "--example",
            example,
            "--features",
            "abi",
            "--locked",
            "--quiet",
        ])
        .current_dir(workspace_root())
        .arg("--target-dir")
        .arg(cache_dir)
        .status()
        .expect("spawn cargo build for native example");
    assert!(
        status.success(),
        "failed to build pi-plugin example `{example}`"
    );
    let lib_stem = example.replace('-', "_");
    let path = cache_dir.join("debug/examples").join(format!(
        "{}{lib_stem}{}",
        std::env::consts::DLL_PREFIX,
        std::env::consts::DLL_SUFFIX
    ));
    assert!(
        path.is_file(),
        "expected compiled cdylib at {}",
        path.display()
    );
    path
}

struct InteractiveTestUiHost {
    rendered_frames: Arc<Mutex<Vec<UiSurfaceFrame>>>,
    notices: Arc<Mutex<Vec<String>>>,
    step: Arc<Mutex<usize>>,
}

#[async_trait]
impl SessionContextAccess for InteractiveTestUiHost {}

#[async_trait]
impl ModelsContextAccess for InteractiveTestUiHost {}

#[async_trait]
impl UiContextAccess for InteractiveTestUiHost {
    fn mode(&self) -> PluginContextResult<PresentationMode> {
        Ok(PresentationMode::Tui)
    }

    fn has_ui(&self) -> PluginContextResult<bool> {
        Ok(true)
    }

    fn ui_notify(&self, _level: NoticeLevel, message: String) -> PluginContextResult<()> {
        self.notices.lock().unwrap().push(message);
        Ok(())
    }

    fn ui_command(&self, _owner: String, _command: UiCommand) -> PluginContextResult<()> {
        Ok(())
    }

    async fn ui_surface_exchange(
        &self,
        frame: UiSurfaceFrame,
    ) -> PluginContextResult<UiSurfaceEvent> {
        let revision = frame.revision;
        self.rendered_frames.lock().unwrap().push(frame);
        let mut step = self.step.lock().unwrap();
        let current = *step;
        *step += 1;
        let node_id = if current < 2 { "inc" } else { "confirm" };
        Ok(UiSurfaceEvent::Interaction {
            revision,
            region_id: "demo-counter".to_string(),
            node_id: node_id.to_string(),
            event: UiInteraction::Activate,
            snapshot: pi_contract::UiSurfaceSnapshot::default(),
        })
    }
}

#[tokio::test]
async fn external_cabi_ui_plugins_exchange_declarative_frames_over_host_vtable() {
    let plain_artifact = build_pi_plugin_example(
        "native-ui",
        &fixture_target_dir("native-plain-example-cache"),
    );
    let demo_artifact = build_pi_plugin_example(
        "native-ratatui",
        &fixture_target_dir("native-declarative-ui-example-cache"),
    );

    let temp = tempfile::tempdir().unwrap();
    let agent_dir = temp.path().join("agent");
    let mut options = NativePluginLoaderOptions::new(temp.path(), &agent_dir);
    options.explicit_paths = vec![plain_artifact, demo_artifact];
    let loaded = NativePluginLoader::new(options).discover().unwrap();
    assert_eq!(loaded.plugin_factories().len(), 2);

    let runtime = loaded
        .apply_runtime(PiRuntime::builder())
        .build()
        .expect("build runtime with declarative C-ABI v1 UI plugins");
    let registries = runtime.registries();
    assert!(registries.command("rust-ui").is_some());
    let demo_cmd = registries
        .command("demo-overlay")
        .expect("demo-overlay registered");

    // 1. Interactive mode: guest UiComponent renders frames & receives interactions via HostVTableV1.
    let rendered_frames = Arc::new(Mutex::new(Vec::new()));
    let notices = Arc::new(Mutex::new(Vec::new()));
    let host = Arc::new(InteractiveTestUiHost {
        rendered_frames: Arc::clone(&rendered_frames),
        notices: Arc::clone(&notices),
        step: Arc::new(Mutex::new(0)),
    });
    let epoch = PluginContextEpoch::new(host);
    let (_abort, signal) = AbortHandle::new();
    let cmd_ctx = CommandContext::with_plugin_context(signal.clone(), epoch.command_context());
    let outcome = demo_cmd
        .execute(cmd_ctx, String::new())
        .await
        .expect("interactive C-ABI UI command succeeds");
    assert_eq!(outcome, CommandOutcome::Handled);
    assert_eq!(rendered_frames.lock().unwrap().len(), 3);
    assert!(
        notices
            .lock()
            .unwrap()
            .iter()
            .any(|msg| msg.contains("confirmed: 2")),
        "expected confirmed counter value 2, got {:?}",
        *notices.lock().unwrap()
    );

    // 2. Headless mode: standalone command context executes cleanly without interactive UI.
    let outcome_headless = demo_cmd
        .execute(CommandContext::standalone(signal), String::new())
        .await
        .expect("headless command succeeds");
    assert_eq!(outcome_headless, CommandOutcome::Handled);
}
