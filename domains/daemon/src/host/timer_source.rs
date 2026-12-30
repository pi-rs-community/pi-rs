use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, Metadata};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use pi_coding::{ProjectTrustEvaluation, ProjectTrustService};
use pi_daemon_store::{DaemonError, DueTimerJob, DueTimerSource, TimerRunOutcome};
use pi_plugin_workspace::{
    NamedWorkspacePreset, WORKSPACES_FILE_NAME, WorkspacesDocument, resolve_preset_cwd,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct WorkspacesStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    ctime: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
    #[cfg(unix)]
    ino: u64,
}

impl WorkspacesStamp {
    fn from_metadata(meta: &Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
                ctime: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
                ino: meta.ino(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
            }
        }
    }
}

#[derive(Default)]
struct CachedPresets {
    loaded: bool,
    stamp: Option<WorkspacesStamp>,
    disk_presets: Vec<NamedWorkspacePreset>,
}

/// Coding-domain [`DueTimerSource`] scanning `<agent_dir>/schedule` and trusted project
/// `.pi/schedule` stores via [`pi_plugin_schedule::claim_due_jobs`], keeping per-job OS `flock`
/// handles alive inside [`DueTimerJob`] leases until [`pi_daemon_store::GlobalTimerTicker::settle_claim`] runs.
#[derive(Clone)]
pub struct CodingTimerSource {
    agent_dir: PathBuf,
    configured_cwd: Option<PathBuf>,
    project_trust: ProjectTrustService,
    extra_project_store_roots: Vec<PathBuf>,
    extra_presets: BTreeMap<String, NamedWorkspacePreset>,
    cached_presets: Arc<Mutex<CachedPresets>>,
}

impl std::fmt::Debug for CodingTimerSource {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CodingTimerSource")
            .field("agent_dir", &self.agent_dir)
            .field("configured_cwd", &self.configured_cwd)
            .field(
                "extra_project_store_roots",
                &self.extra_project_store_roots.len(),
            )
            .finish_non_exhaustive()
    }
}

impl CodingTimerSource {
    pub fn new(agent_dir: impl Into<PathBuf>, project_trust: ProjectTrustService) -> Self {
        Self {
            agent_dir: agent_dir.into(),
            configured_cwd: None,
            project_trust,
            extra_project_store_roots: Vec::new(),
            extra_presets: BTreeMap::new(),
            cached_presets: Arc::new(Mutex::new(CachedPresets::default())),
        }
    }

    pub fn with_configured_cwd(mut self, cwd: impl Into<PathBuf>) -> Self {
        self.configured_cwd = Some(cwd.into());
        self
    }

    pub fn with_project_store_root(mut self, store_root: impl Into<PathBuf>) -> Self {
        self.extra_project_store_roots.push(store_root.into());
        self
    }

    pub fn with_workspace_preset(mut self, preset: NamedWorkspacePreset) -> Self {
        self.extra_presets.insert(preset.name.clone(), preset);
        self
    }

    fn is_trusted_project(&self, cwd: &Path) -> bool {
        matches!(
            self.project_trust.evaluate_resource_access(cwd),
            Ok(ProjectTrustEvaluation::Known(true))
        )
    }

    fn collect_store_roots_and_preset_map(&self) -> (Vec<PathBuf>, BTreeMap<PathBuf, String>) {
        let mut seen = BTreeSet::new();
        let mut store_roots = Vec::new();
        let mut cwd_to_preset_name = BTreeMap::new();

        let mut push_unique = |root: PathBuf| {
            let key = fs::canonicalize(&root).unwrap_or_else(|_| root.clone());
            if seen.insert(key) {
                store_roots.push(root);
            }
        };

        // 1. Global `<agent_dir>/schedule` store.
        push_unique(self.agent_dir.join("schedule"));

        // 2. Explicit project schedule roots supplied by host/tests.
        for root in &self.extra_project_store_roots {
            push_unique(root.clone());
        }

        // 3. Configured workspace presets (`<agent_dir>/workspaces.json` + programmatic presets)
        //    whose project root is trusted for `.pi` resource access.
        let mut presets: Vec<NamedWorkspacePreset> = self.extra_presets.values().cloned().collect();
        let workspaces_path = self.agent_dir.join(WORKSPACES_FILE_NAME);
        let current_stamp = fs::metadata(&workspaces_path)
            .ok()
            .map(|meta| WorkspacesStamp::from_metadata(&meta));
        let disk_presets = {
            let mut guard = self
                .cached_presets
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if guard.loaded && guard.stamp == current_stamp {
                guard.disk_presets.clone()
            } else {
                let loaded = if current_stamp.is_some() {
                    WorkspacesDocument::load_file(&workspaces_path)
                        .ok()
                        .flatten()
                        .map(|doc| doc.workspaces().to_vec())
                        .unwrap_or_default()
                } else {
                    Vec::new()
                };
                guard.loaded = true;
                guard.stamp = current_stamp;
                guard.disk_presets = loaded.clone();
                loaded
            }
        };
        presets.extend(disk_presets);
        for preset in presets {
            if let Ok(cwd) = resolve_preset_cwd(&preset, &self.agent_dir) {
                cwd_to_preset_name
                    .entry(cwd.clone())
                    .or_insert_with(|| preset.name.clone());
                if self.is_trusted_project(&cwd) {
                    push_unique(cwd.join(".pi").join("schedule"));
                }
            }
        }

        // 4. Optional startup `configured_cwd` if trusted.
        if let Some(ref cwd) = self.configured_cwd
            && cwd.is_dir()
            && self.is_trusted_project(cwd)
        {
            push_unique(cwd.join(".pi").join("schedule"));
        }

        (store_roots, cwd_to_preset_name)
    }

    pub(super) fn list_all_jobs(&self) -> Result<Vec<pi_plugin_schedule::Job>, DaemonError> {
        let (store_roots, _preset_map) = self.collect_store_roots_and_preset_map();
        let mut all_jobs = Vec::new();
        for root in store_roots {
            let jobs = pi_plugin_schedule::list_jobs(&root).map_err(|err| {
                DaemonError::TransientStorage(format!(
                    "failed listing schedule jobs from {}: {err}",
                    root.display()
                ))
            })?;
            all_jobs.extend(jobs);
        }
        Ok(all_jobs)
    }

    pub(super) fn is_settled_or_unknown_run(&self, job_id: &str, run_id: &str) -> bool {
        let (store_roots, _) = self.collect_store_roots_and_preset_map();
        for root in store_roots {
            let jobs_path = root.join("jobs.json");
            let Ok(raw) = fs::read_to_string(&jobs_path) else {
                continue;
            };
            let Ok(doc) = serde_json::from_str::<serde_json::Value>(&raw) else {
                continue;
            };
            let Some(runs) = doc.get("runs").and_then(serde_json::Value::as_array) else {
                continue;
            };
            for run in runs {
                let matches_id = run.get("id").and_then(serde_json::Value::as_str) == Some(run_id)
                    && run.get("job_id").and_then(serde_json::Value::as_str) == Some(job_id);
                if matches_id {
                    let status = run.get("status").and_then(serde_json::Value::as_str);
                    if status != Some("running") {
                        return true;
                    }
                }
            }
        }
        false
    }
}

impl DueTimerSource for CodingTimerSource {
    fn claim_due(&self, now_ms: i64) -> Result<Vec<DueTimerJob>, DaemonError> {
        let (store_roots, cwd_to_preset_name) = self.collect_store_roots_and_preset_map();
        let mut due_jobs = Vec::new();

        for root in store_roots {
            let claims = pi_plugin_schedule::claim_due_jobs(&root, now_ms).map_err(|err| {
                DaemonError::TransientStorage(format!(
                    "failed claiming due schedule jobs from {}: {err}",
                    root.display()
                ))
            })?;
            for claim in claims {
                let job_id = claim.job.id.clone();
                let job_name = claim.job.name.clone();
                let prompt = claim.job.prompt.clone();
                let run_id = claim.run.id.clone();
                let scheduled_at_ms = claim.run.scheduled_at;
                let chain_depth = claim.job.chain_depth;
                let canonical_job_cwd =
                    fs::canonicalize(&claim.job.cwd).unwrap_or_else(|_| claim.job.cwd.clone());
                let workspace_hint = cwd_to_preset_name.get(&canonical_job_cwd).cloned();
                let timeout_seconds = Some(claim.job.timeout_seconds);
                let job_workspace = claim
                    .job
                    .workspace
                    .as_ref()
                    .and_then(|ws| serde_json::to_value(ws).ok());
                let job_options = Some(claim.job.options.clone());

                due_jobs.push(
                    DueTimerJob::new(run_id, job_id, job_name, prompt)
                        .with_workspace_hint(workspace_hint)
                        .with_chain_depth(chain_depth)
                        .with_scheduled_at_ms(scheduled_at_ms)
                        .with_timeout_seconds(timeout_seconds)
                        .with_cwd(Some(canonical_job_cwd))
                        .with_workspace(job_workspace)
                        .with_options(job_options)
                        .with_on_settle(move |outcome: TimerRunOutcome| {
                            let status = if outcome.timed_out {
                                pi_plugin_schedule::Status::TimedOut
                            } else if outcome.aborted {
                                pi_plugin_schedule::Status::Aborted
                            } else if outcome.error.is_some() {
                                pi_plugin_schedule::Status::Failed
                            } else {
                                pi_plugin_schedule::Status::Completed
                            };
                            claim
                                .finish(
                                    status,
                                    outcome.finished_at_ms,
                                    outcome.session_id,
                                    outcome.output,
                                    outcome.error,
                                )
                                .map_err(|err| {
                                    DaemonError::TransientStorage(format!(
                                        "failed settling schedule run record: {err}"
                                    ))
                                })
                        }),
                );
            }
        }

        Ok(due_jobs)
    }

    fn next_due_at_ms(&self, _now_ms: i64) -> Result<Option<i64>, DaemonError> {
        let jobs = self.list_all_jobs()?;
        Ok(jobs
            .into_iter()
            .filter(|job| job.enabled)
            .filter_map(|job| job.next_run_at)
            .min())
    }

    fn watch_roots(&self) -> Vec<PathBuf> {
        let (roots, _) = self.collect_store_roots_and_preset_map();
        roots
    }
}
