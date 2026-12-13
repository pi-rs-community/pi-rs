use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use clap::{ArgGroup, Args, ValueEnum};
use pi_coding_eval::{
    CodingEvalCase, CodingEvalHarness, CodingEvalSystemPrompt, CodingEvalVariant,
    CodingFeatureFlag,
};
use pi_eval::{
    ArtifactStore, EvalCase, EvalExecutionOutcome, EvalFixture, EvalLimits, EvalRun, EvalStep,
    EvalUsage,
};
use pi_js_plugin::JsPluginHost;
use serde::Serialize;

use crate::{default_artifact_directory, print_run, product_config, resolve_selection};

#[derive(Debug, Clone, Copy, Default, ValueEnum)]
pub(crate) enum SystemPromptArg {
    #[default]
    Default,
    #[value(name = "without-pi-docs")]
    WithoutPiDocs,
}

impl From<SystemPromptArg> for CodingEvalSystemPrompt {
    fn from(value: SystemPromptArg) -> Self {
        match value {
            SystemPromptArg::Default => Self::Default,
            SystemPromptArg::WithoutPiDocs => Self::WithoutPiDocumentation,
        }
    }
}

#[derive(Debug, Args)]
#[command(group(
    ArgGroup::new("prompt_source")
        .required(true)
        .multiple(false)
        .args(["prompt", "prompt_file"])
))]
pub(crate) struct ExecArgs {
    /// Existing caller-owned workspace directory to run in place.
    #[arg(long)]
    pub workspace: PathBuf,
    /// Inline prompt text for the evaluation task.
    #[arg(long)]
    pub prompt: Option<String>,
    /// File containing the prompt text for the evaluation task.
    #[arg(long)]
    pub prompt_file: Option<PathBuf>,
    /// Identifier recorded in runs.jsonl and artifacts.
    #[arg(long, default_value = "external/task")]
    pub case_id: String,
    #[arg(long)]
    pub provider: Option<String>,
    #[arg(long)]
    pub model: Option<String>,
    #[arg(long)]
    pub base_url: Option<String>,
    #[arg(long)]
    pub agent_dir: Option<PathBuf>,
    #[arg(long)]
    pub artifact_dir: Option<PathBuf>,
    #[arg(long, default_value = "candidate")]
    pub variant: String,
    #[arg(long, default_value_t = 1)]
    pub repetition: u32,
    /// Optional comma-separated list of active tools (e.g. read,write,edit,bash,grep,find,ls).
    #[arg(long)]
    pub tools: Option<String>,
    /// Toggle a first-party Coding feature (`<name>` or `<name>=true|false`). Repeatable.
    #[arg(long = "feature")]
    pub features: Vec<String>,
    #[arg(long, value_enum, default_value_t = SystemPromptArg::Default)]
    pub system_prompt: SystemPromptArg,
    /// Per-step execution timeout in seconds.
    #[arg(long, default_value_t = 600)]
    pub step_timeout: u64,
    /// Optional ceiling on assistant turns per prompt step (`0` disables the cap).
    #[arg(long)]
    pub max_turns: Option<u32>,
    /// Skip before/after full-tree SHA-256 workspace snapshots.
    #[arg(long)]
    pub no_workspace_snapshot: bool,
    /// Trust project `.pi/` resources inside `--workspace` (disabled by default for safety).
    #[arg(long)]
    pub trust_project: bool,
    /// Discover extensions inside `--workspace/.pi/extensions` (requires `--trust-project`).
    #[arg(long)]
    pub discover_extensions: bool,
    /// Explicit JavaScript/TypeScript extension source (requires a JS plugin host).
    #[arg(long = "extension")]
    pub extensions: Vec<String>,
    /// Explicit native plugin library, pi-plugin.toml, or package directory.
    #[arg(long = "native-plugin")]
    pub native_plugins: Vec<PathBuf>,
    /// Optional file path for a machine-readable JSON summary of the executed run.
    #[arg(long)]
    pub result_out: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ExecResultSummary {
    run_id: String,
    case_id: String,
    variant: String,
    repetition: u32,
    provider: String,
    model: String,
    execution_outcome: EvalExecutionOutcome,
    passed: bool,
    max_turns_reached: bool,
    duration_ms: u64,
    usage: EvalUsage,
    errors: Vec<String>,
    run_dir: String,
}

pub(crate) async fn execute(
    args: ExecArgs,
    js_plugin_host: Option<Arc<dyn JsPluginHost>>,
) -> Result<(), String> {
    if args.repetition == 0 {
        return Err("--repetition must be greater than zero".to_string());
    }
    if args.step_timeout == 0 {
        return Err("--step-timeout must be greater than zero".to_string());
    }
    if args.discover_extensions && !args.trust_project {
        return Err("--discover-extensions requires --trust-project".to_string());
    }

    let prompt = load_prompt(args.prompt, args.prompt_file.as_deref())?;
    let provider = resolve_selection(args.provider, "PI_PROVIDER", "--provider")?;
    let model = resolve_selection(args.model, "PI_MODEL", "--model")?;
    let source_agent_dir = args
        .agent_dir
        .or_else(pi_coding::default_agent_dir)
        .ok_or_else(|| "cannot determine agent directory; pass --agent-dir".to_string())?;
    let cwd = std::env::current_dir()
        .map_err(|error| format!("cannot determine current directory: {error}"))?;
    let artifact_dir = args.artifact_dir.unwrap_or_else(default_artifact_directory);
    let artifact_store = ArtifactStore::new(&artifact_dir).map_err(|error| error.to_string())?;

    let mut variant = CodingEvalVariant::new(args.variant)
        .system_prompt(CodingEvalSystemPrompt::from(args.system_prompt));
    for spec in &args.features {
        let (flag, enabled) = parse_feature_override(spec)?;
        variant = variant.feature(flag, enabled);
    }
    for source in args.extensions {
        variant = variant.extension(source);
    }
    for path in args.native_plugins {
        variant = variant.native_plugin(path);
    }

    let mut eval_case = EvalCase::new(args.case_id, "External benchmark evaluation task")
        .fixture(EvalFixture::ExternalDirectory(args.workspace))
        .capture_workspace_snapshot(!args.no_workspace_snapshot)
        .step(EvalStep::Prompt(prompt))
        .limits(EvalLimits {
            step_timeout: Duration::from_secs(args.step_timeout),
        });
    if let Some(tools_csv) = &args.tools {
        let tools = tools_csv
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(str::to_string)
            .collect::<Vec<_>>();
        eval_case = eval_case.active_tools(tools);
    }
    let effective_max_turns = args.max_turns.filter(|&limit| limit > 0);
    if let Some(max_turns) = effective_max_turns {
        eval_case = eval_case.max_turns(max_turns);
    }

    let coding_case = CodingEvalCase::new(eval_case)
        .discover_extensions(args.discover_extensions)
        .trust_project(args.trust_project);

    let mut harness = CodingEvalHarness::new(artifact_store.clone());
    if let Some(host) = js_plugin_host {
        harness = harness.with_js_plugin_host(host);
    }

    println!("[eval] provider={provider} model={model}");
    println!("[eval] artifacts={}", artifact_dir.display());
    println!(
        "[eval] case={} variant={} repetition={}",
        coding_case.case.id, variant.name, args.repetition
    );

    let config = product_config(
        &cwd,
        &source_agent_dir,
        &provider,
        &model,
        args.base_url.as_deref(),
    );
    let run = harness
        .run(&coding_case, variant, args.repetition, config)
        .await
        .map_err(|error| error.to_string())?;
    print_run(&run);

    let max_turns_reached = effective_max_turns.is_some_and(|limit| {
        let marker = format!("eval max turns limit ({limit}) reached");
        run.observation.errors.iter().any(|error| error == &marker)
    });
    if let Some(result_out) = &args.result_out {
        write_result_summary(result_out, &artifact_store, &run, max_turns_reached)?;
    }

    if run.execution_outcome != EvalExecutionOutcome::Completed {
        return Err(format!(
            "eval exec ended with {:?}",
            run.execution_outcome
        ));
    }
    Ok(())
}

fn load_prompt(inline: Option<String>, prompt_file: Option<&Path>) -> Result<String, String> {
    if let Some(prompt) = inline {
        return Ok(prompt);
    }
    let path = prompt_file.ok_or_else(|| "pass either --prompt or --prompt-file".to_string())?;
    std::fs::read_to_string(path)
        .map_err(|error| format!("cannot read prompt file {}: {error}", path.display()))
}

fn parse_feature_override(spec: &str) -> Result<(CodingFeatureFlag, bool), String> {
    if let Some((name, raw_value)) = spec.split_once('=') {
        let flag = name.parse::<CodingFeatureFlag>()?;
        let enabled = match raw_value.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => true,
            "false" | "0" | "no" | "off" => false,
            _ => {
                return Err(format!(
                    "invalid boolean value in --feature `{spec}`; expected true or false"
                ));
            }
        };
        Ok((flag, enabled))
    } else {
        Ok((spec.parse::<CodingFeatureFlag>()?, true))
    }
}

fn write_result_summary(
    path: &Path,
    store: &ArtifactStore,
    run: &EvalRun,
    max_turns_reached: bool,
) -> Result<(), String> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|error| {
            format!(
                "cannot create parent directory for {}: {error}",
                path.display()
            )
        })?;
    }
    let run_dir = store.root().join("runs").join(&run.run_id);
    let summary = ExecResultSummary {
        run_id: run.run_id.clone(),
        case_id: run.case_id.clone(),
        variant: run.variant.clone(),
        repetition: run.repetition,
        provider: run.provider.clone(),
        model: run.model.clone(),
        execution_outcome: run.execution_outcome,
        passed: run.passed,
        max_turns_reached,
        duration_ms: run.duration_ms,
        usage: run.observation.usage.clone(),
        errors: run.observation.errors.clone(),
        run_dir: run_dir.display().to_string(),
    };
    let mut encoded = serde_json::to_string_pretty(&summary)
        .map_err(|error| format!("cannot encode result summary: {error}"))?;
    encoded.push('\n');
    std::fs::write(path, encoded)
        .map_err(|error| format!("cannot write result summary {}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bare_and_explicit_feature_overrides() {
        assert_eq!(
            parse_feature_override("hashline").unwrap(),
            (CodingFeatureFlag::Hashline, true)
        );
        assert_eq!(
            parse_feature_override("prompt-templates=false").unwrap(),
            (CodingFeatureFlag::PromptTemplates, false)
        );
        assert!(parse_feature_override("hashline=maybe").is_err());
        assert!(parse_feature_override("unknown=true").is_err());
    }
}
