use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use clap::Args;
use pi_eval::{
    ArtifactStore, EvalComparisonDefinition, EvalGrade, EvalRun, format_comparison_report,
    summarize_comparisons,
};
use serde::Deserialize;

#[derive(Debug, Args)]
pub(crate) struct CompareArgs {
    /// Existing artifact directory containing `runs.jsonl`.
    #[arg(long)]
    pub artifact_dir: PathBuf,
    /// Label used for this evaluation set in the comparison report.
    #[arg(long)]
    pub eval_set: String,
    /// Baseline variant name.
    #[arg(long)]
    pub baseline: String,
    /// Candidate variant name(s) to compare against baseline.
    #[arg(long = "candidate", required = true)]
    pub candidates: Vec<String>,
    /// Number of repetitions expected per (case, variant) pair.
    #[arg(long, default_value_t = 1)]
    pub repetitions: u32,
    /// Optional repeatable case ID filter; defaults to all unique case IDs in runs.jsonl.
    #[arg(long = "case-id")]
    pub case_ids: Vec<String>,
    /// Optional external JSONL grade overlay file.
    #[arg(long)]
    pub grades_file: Option<PathBuf>,
    /// Keep only the last record per `(caseId, variant, repetition)` in runs.jsonl and grades-file.
    #[arg(long)]
    pub dedupe_latest: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExternalGradeRecord {
    case_id: String,
    variant: String,
    repetition: u32,
    grader: String,
    score: f64,
    passed: bool,
    #[serde(default = "default_required")]
    required: bool,
    #[serde(default)]
    rationale: String,
}

fn default_required() -> bool {
    true
}

type RunKey = (String, String, u32);

pub(crate) fn execute(args: CompareArgs) -> Result<(), String> {
    if args.repetitions == 0 {
        return Err("--repetitions must be greater than zero".to_string());
    }
    let runs_path = args.artifact_dir.join("runs.jsonl");
    let mut runs = read_runs_jsonl(&runs_path)?;
    if runs.is_empty() {
        return Err(format!("no runs found in {}", runs_path.display()));
    }
    if args.dedupe_latest {
        runs = dedupe_latest_runs(runs);
    }
    if let Some(grades_path) = &args.grades_file {
        let grades = read_grades_jsonl(grades_path, args.dedupe_latest)?;
        for run in &mut runs {
            let key = (run.case_id.clone(), run.variant.clone(), run.repetition);
            if let Some(overlaid) = grades.get(&key) {
                run.grades = overlaid.clone();
                run.passed = run.execution_outcome == pi_eval::EvalExecutionOutcome::Completed
                    && run
                        .grades
                        .iter()
                        .all(|grade| !grade.required || grade.passed);
            }
        }
    }

    let case_ids = if args.case_ids.is_empty() {
        runs.iter()
            .map(|run| run.case_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    } else {
        args.case_ids
    };

    let definition = EvalComparisonDefinition::new(
        args.eval_set,
        case_ids,
        args.baseline,
        args.candidates,
        args.repetitions,
    );
    let report = summarize_comparisons(&[definition], &runs)?;
    let artifact_store =
        ArtifactStore::new(&args.artifact_dir).map_err(|error| error.to_string())?;
    artifact_store
        .persist_comparison_report(&report)
        .map_err(|error| error.to_string())?;
    println!("{}", format_comparison_report(&report));
    Ok(())
}

fn read_runs_jsonl(path: &Path) -> Result<Vec<EvalRun>, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    let mut runs = Vec::new();
    for (index, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let run = serde_json::from_str::<EvalRun>(trimmed).map_err(|error| {
            format!(
                "invalid EvalRun JSON at {}:{}: {error}",
                path.display(),
                index + 1
            )
        })?;
        runs.push(run);
    }
    Ok(runs)
}

fn dedupe_latest_runs(runs: Vec<EvalRun>) -> Vec<EvalRun> {
    let mut latest_index: BTreeMap<RunKey, usize> = BTreeMap::new();
    for (index, run) in runs.iter().enumerate() {
        latest_index.insert(
            (run.case_id.clone(), run.variant.clone(), run.repetition),
            index,
        );
    }
    let keep: BTreeSet<usize> = latest_index.into_values().collect();
    runs.into_iter()
        .enumerate()
        .filter_map(|(index, run)| keep.contains(&index).then_some(run))
        .collect()
}

fn read_grades_jsonl(
    path: &Path,
    dedupe_latest: bool,
) -> Result<BTreeMap<RunKey, Vec<EvalGrade>>, String> {
    let raw = std::fs::read_to_string(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    let mut grouped: BTreeMap<RunKey, Vec<EvalGrade>> = BTreeMap::new();
    for (index, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let record = serde_json::from_str::<ExternalGradeRecord>(trimmed).map_err(|error| {
            format!(
                "invalid external grade JSON at {}:{}: {error}",
                path.display(),
                index + 1
            )
        })?;
        let key = (record.case_id, record.variant, record.repetition);
        let grade = EvalGrade {
            grader: record.grader,
            score: record.score,
            passed: record.passed,
            required: record.required,
            rationale: record.rationale,
        };
        let entry = grouped.entry(key).or_default();
        if dedupe_latest {
            if let Some(existing) = entry.iter_mut().find(|item| item.grader == grade.grader) {
                *existing = grade;
            } else {
                entry.push(grade);
            }
        } else {
            entry.push(grade);
        }
    }
    Ok(grouped)
}
