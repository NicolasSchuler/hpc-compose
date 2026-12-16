use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::CsvOutputFormat;
use hpc_compose::cluster::ClusterProfile;
use hpc_compose::diagnostics::Report;
use hpc_compose::job::{
    AllocationEvidence, ArtifactExportReport, CleanupReport, JobDiffChange, JobDiffReport,
    JobInventoryScan, JobMatrixReport, JobMatrixRow, PsSnapshot, SpecDiffReport, StatsSnapshot,
    StatusSnapshot, StatusVerificationReport, SubmissionBackend, WatchOutcome, WatchdogSnapshot,
    allocation_totals_evidence, collector_coverage_summaries, scheduler_source_label,
    telemetry_coverage_warnings,
};
use hpc_compose::planner::{ExecutionSpec, ImageSource, Plan, ServicePlacementMode};
use hpc_compose::prepare::{ArtifactAction, PrepareSummary};
use hpc_compose::render::{
    display_srun_command_for_backend, distributed_environment_names_for_service, execution_argv,
    parallelism_environment_names_for_service,
};
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService, base_image_path_for_backend};
use hpc_compose::spec::{DependencyCondition, ServiceDependency, parse_slurm_time_limit};
use hpc_compose::term::{self, StyleContext};
use serde::Serialize;

use crate::cache::observation::{
    ReuseExpectation, base_image_presence, rebuild_reason as cache_rebuild_reason,
    reuse_expectation,
};
use crate::insight::run_telemetry::device_display_name;
use crate::memory::format_binary_bytes;
use crate::readiness_analysis::readiness_endpoint;
use crate::shell_quote::quote_if_needed_for_display;
use crate::time_util::{format_duration_human, format_gpu_time};

pub(crate) mod cache;
pub(crate) mod common;
pub(crate) mod contract;
pub(crate) mod doctor;
pub(crate) mod layout;
pub(crate) mod runtime;
pub(crate) mod spec;
pub(crate) mod table;
pub(crate) mod trends;
mod workspace;

pub(crate) use layout::format_age_seconds;
use layout::{
    PLACEHOLDER, format_decimal, format_human_timestamp, value_or_placeholder, write_empty_state,
    write_kv_block, write_section, write_verdict_line,
};
use table::{Cell, Column, Shrink, Table};

#[cfg(test)]
use cache::{CacheArtifactInspect, CacheInspectService, print_cache_inspect, print_prune_result};
pub(crate) use cache::{
    CacheInspectReport, CachePruneReport, CacheSignReport, source_image_display,
};
pub(crate) use common::{resolve_output_format, resolve_stats_output_format};
pub(crate) use trends::{job_trends_csv, print_job_trends_report};
pub(crate) use workspace::{
    WorkspaceAllocateOutput, WorkspaceExtendOutput, WorkspaceReleaseOutput, WorkspaceStatusOutput,
};

/// Version stamped into every owned command output DTO's `schema_version`
/// field. Bump only on a breaking (removal/rename) change to any such output;
/// see `docs/src/json-output-stability.md`. Envelopes over foreign/persisted
/// types carry their own per-type constant in `contract`.
pub(crate) const OUTPUT_SCHEMA_VERSION: u32 = 1;

/// Serializes a command output value using the stable human-readable JSON
/// formatting shared by every `--format json` handler.
pub(crate) fn to_pretty_json<T: Serialize>(value: &T) -> Result<String> {
    serde_json::to_string_pretty(value).context("failed to serialize JSON output")
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct ValidateOutput {
    pub(crate) schema_version: u32,
    pub(crate) valid: bool,
    pub(crate) compose_file: PathBuf,
    pub(crate) name: String,
    pub(crate) service_count: usize,
    pub(crate) services: Vec<String>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub(crate) cluster_warnings: Vec<String>,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct RenderOutput {
    pub(crate) schema_version: u32,
    pub(crate) compose_file: PathBuf,
    pub(crate) output_path: Option<PathBuf>,
    pub(crate) script: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct SubmitOutput {
    pub(crate) schema_version: u32,
    pub(crate) backend: SubmissionBackend,
    pub(crate) compose_file: PathBuf,
    pub(crate) script_path: PathBuf,
    pub(crate) cache_dir: PathBuf,
    pub(crate) dry_run: bool,
    pub(crate) launched: bool,
    pub(crate) submitted: bool,
    pub(crate) sbatch_stdout: Option<String>,
    pub(crate) job_id: Option<String>,
    pub(crate) tracking_persisted: bool,
    pub(crate) tracked_metadata_path: Option<PathBuf>,
    /// Readiness-derived service endpoints (TCP/HTTP only). Empty unless the
    /// caller opted in via `--print-endpoints`; omitted from JSON when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) endpoints: Vec<SubmitEndpoint>,
    /// Suggested follow-up commands. Empty unless opted in; omitted when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) next_commands: Vec<String>,
}

/// One readiness-derived service endpoint surfaced in `up` output. Descriptive
/// only — derived statically from the plan's readiness specs, never probed and
/// never opened.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct SubmitEndpoint {
    pub(crate) service: String,
    pub(crate) host: String,
    pub(crate) port: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) url: Option<String>,
}

/// Builds the readiness-derived endpoints for a plan. Pure and static: it reads
/// only `ordered_services[].name` and `.readiness`, matching TCP and HTTP
/// readiness (Sleep/Log have no port and are skipped). No scheduler contact and
/// no node discovery — an implicit-localhost TCP readiness yields a `<host>`
/// placeholder, mirroring the tunnel-hint convention.
pub(crate) fn build_submit_endpoints(plan: &RuntimePlan) -> Vec<SubmitEndpoint> {
    plan.ordered_services
        .iter()
        .filter_map(|service| {
            service
                .readiness
                .as_ref()
                .and_then(readiness_endpoint)
                .map(|endpoint| SubmitEndpoint {
                    service: service.name.clone(),
                    host: endpoint.host,
                    port: endpoint.port,
                    url: endpoint.url,
                })
        })
        .collect()
}

/// True when the plan configures an artifact `export_dir`. Gates the
/// `hpc-compose artifacts` next-step hint: that command is the only thing that
/// populates `export_dir`, and it bails when none is configured, so suggesting
/// it otherwise would be a dead end.
pub(crate) fn artifact_export_configured(plan: &RuntimePlan) -> bool {
    plan.slurm
        .artifacts
        .as_ref()
        .and_then(|artifacts| artifacts.export_dir.as_deref())
        .is_some_and(|export_dir| !export_dir.trim().is_empty())
}

/// Suggested next commands after a submission. Only references commands that
/// exist today; `--job-id` is added to the per-job reads when a job id is known.
/// `artifacts` is included only when an `export_dir` is configured: teardown
/// collection fills the runtime payload but never `export_dir`, so this hint is
/// the main thing that surfaces the otherwise-easy-to-miss export step.
pub(crate) fn submit_next_commands(
    job_id: Option<&str>,
    export_dir_configured: bool,
    command_context: &str,
) -> Vec<String> {
    let target = format!(
        "{command_context}{}",
        job_id.map_or(String::new(), |id| format!(
            " --job-id {}",
            quote_if_needed_for_display(id)
        ))
    );
    let mut commands = vec![
        format!("hpc-compose status{target}"),
        format!("hpc-compose logs{target} --follow"),
        format!("hpc-compose stats{target}"),
    ];
    // Secure results before the destructive `down`. `artifacts` exports the
    // collected payload into the configured export_dir (the cluster results dir
    // downstream jobs read); `pull` only prints a laptop rsync.
    if export_dir_configured {
        commands.push(format!("hpc-compose artifacts{target}"));
        commands.push(format!("hpc-compose pull{target}"));
    }
    commands.push(format!("hpc-compose down{target}"));
    commands
}

/// Suggested next commands after an inspect read such as `status`. Omits
/// `status` itself; `--job-id` is added to the per-job reads when known.
/// `artifacts` is suggested only when an `export_dir` is configured (see
/// [`submit_next_commands`]).
pub(crate) fn inspect_next_commands(
    job_id: Option<&str>,
    export_dir_configured: bool,
    command_context: &str,
) -> Vec<String> {
    let target = format!(
        "{command_context}{}",
        job_id.map_or(String::new(), |id| format!(
            " --job-id {}",
            quote_if_needed_for_display(id)
        ))
    );
    let mut commands = vec![
        format!("hpc-compose logs{target} --follow"),
        format!("hpc-compose stats{target}"),
    ];
    if export_dir_configured {
        commands.push(format!("hpc-compose artifacts{target}"));
        commands.push(format!("hpc-compose pull{target}"));
    }
    commands.push(format!("hpc-compose down{target}"));
    commands
}

/// Read-only follow-up commands for an archived run inspected with
/// `--archive-root`: omits live/mutating suggestions (`logs --follow`, `down`).
pub(crate) fn archive_inspect_next_commands(
    job_id: Option<&str>,
    archive_root: &Path,
) -> Vec<String> {
    let archive = quote_if_needed_for_display(&archive_root.display().to_string());
    let job_flag = job_id.map_or(String::new(), |id| {
        format!(" --job-id {}", quote_if_needed_for_display(id))
    });
    vec![
        format!("hpc-compose logs --archive-root {archive}{job_flag}"),
        format!("hpc-compose stats --archive-root {archive}{job_flag} --summary"),
        format!("hpc-compose ps --archive-root {archive}{job_flag}"),
    ]
}

/// Shared invocation context used to format copy-pasteable follow-up commands
/// across `watch` TUI hints and `up --remote` follow-up summaries without
/// dropping `-f` overlays, `--profile`, `--remote`, or `--archive-root`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct HintContext {
    pub(crate) remote: Option<String>,
    pub(crate) files: Vec<String>,
    pub(crate) profile: Option<String>,
    pub(crate) archive_root: Option<String>,
}

impl HintContext {
    /// Builds a hint context from a tracked submission record, preserving the
    /// full Compose file stack (`compose_file` + `overlay_files`) and profile.
    #[must_use]
    pub(crate) fn from_record(record: &hpc_compose::job::SubmissionRecord) -> Self {
        Self {
            remote: None,
            files: record
                .compose_files()
                .into_iter()
                .map(|path| path.display().to_string())
                .collect(),
            profile: record.cluster_profile.clone(),
            archive_root: None,
        }
    }

    /// Applies explicit remote-forwarded or archive-replay overrides on top of
    /// the record defaults.
    pub(crate) fn apply_overrides(
        &mut self,
        remote: Option<String>,
        files: &[String],
        profile: Option<String>,
        archive_root: Option<&Path>,
    ) {
        if let Some(remote) = remote.filter(|value| !value.trim().is_empty()) {
            self.remote = Some(remote);
        }
        if !files.is_empty() {
            self.files = files.to_vec();
        }
        if let Some(profile) = profile.filter(|value| !value.trim().is_empty()) {
            self.profile = Some(profile);
        }
        if let Some(archive_root) = archive_root {
            self.archive_root = Some(archive_root.display().to_string());
        }
    }

    /// Formats a copy-pasteable `hpc-compose <subcommand> ...` command line
    /// using the display quoter (`'\''` for embedded apostrophes).
    #[must_use]
    pub(crate) fn format_command(
        &self,
        subcommand: &str,
        job_id: Option<&str>,
        extra_args: &[String],
    ) -> String {
        self.format_command_with(subcommand, job_id, extra_args, format_hint_word_display)
    }

    /// Formats a copy-pasteable `hpc-compose <subcommand> ...` command line
    /// using the canonical POSIX quoter (`'"'"'` for embedded apostrophes).
    #[must_use]
    pub(crate) fn format_command_posix(
        &self,
        subcommand: &str,
        job_id: Option<&str>,
        extra_args: &[String],
    ) -> String {
        self.format_command_with(subcommand, job_id, extra_args, format_hint_word_posix)
    }

    fn format_command_with(
        &self,
        subcommand: &str,
        job_id: Option<&str>,
        extra_args: &[String],
        quote_word: fn(&str) -> String,
    ) -> String {
        let mut parts = vec!["hpc-compose".to_string(), subcommand.to_string()];
        if let Some(remote) = self.remote.as_deref() {
            parts.push(format!("--remote={}", quote_word(remote)));
        }
        if let Some(archive_root) = self.archive_root.as_deref() {
            parts.push("--archive-root".to_string());
            parts.push(quote_word(archive_root));
        } else {
            for file in &self.files {
                parts.push("-f".to_string());
                parts.push(quote_word(file));
            }
            if let Some(profile) = self.profile.as_deref() {
                parts.push("--profile".to_string());
                parts.push(quote_word(profile));
            }
        }
        if let Some(job_id) = job_id {
            parts.push("--job-id".to_string());
            if job_id == "<job-id>" {
                parts.push(job_id.to_string());
            } else {
                parts.push(quote_word(job_id));
            }
        }
        parts.extend(extra_args.iter().cloned());
        parts.join(" ")
    }
}

fn is_bare_hint_word(value: &str) -> bool {
    !value.is_empty()
        && value.chars().all(|ch| {
            ch.is_ascii_alphanumeric()
                || matches!(ch, '/' | '.' | '_' | '-' | ':' | '@' | '+' | ',')
        })
}

fn format_hint_word_display(value: &str) -> String {
    if is_bare_hint_word(value) {
        value.to_string()
    } else {
        crate::shell_quote::quote_if_needed_for_display(value)
    }
}

fn format_hint_word_posix(value: &str) -> String {
    if is_bare_hint_word(value) {
        value.to_string()
    } else {
        crate::shell_quote::quote(value)
    }
}

/// Shell arguments that keep a suggested command in the selected spec context.
pub(crate) fn command_context_args(
    context: &hpc_compose::context::ResolvedContext,
    compose_file: &Path,
) -> String {
    let mut args = if context.compose_files.value.len() > 1
        && context.compose_files.value.first().map(PathBuf::as_path) == Some(compose_file)
    {
        context
            .compose_files
            .value
            .iter()
            .map(|path| file_arg(Some(path.as_path())))
            .collect::<String>()
    } else {
        file_arg(Some(compose_file))
    };
    if let Some(settings_file) = context.settings_path.as_deref() {
        args.push_str(&format!(" --settings-file {}", shell_arg(settings_file)));
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        args.push_str(&format!(
            " --profile {}",
            crate::shell_quote::quote_always_with_backslash_apostrophe(profile)
        ));
    }
    args
}

fn file_arg(file: Option<&Path>) -> String {
    file.map(|path| format!(" -f {}", shell_arg(path)))
        .unwrap_or_default()
}

fn shell_arg(path: &Path) -> String {
    let raw = path.display().to_string();
    crate::shell_quote::quote_always_with_backslash_apostrophe(&raw)
}

/// Suggested next commands after a clean spec check (`validate`): continue along
/// the authoring -> run funnel. Include the resolved compose file when known so
/// the hint keeps targeting the spec the user just checked.
pub(crate) fn validate_next_commands(file: Option<&Path>, command_context: &str) -> Vec<String> {
    let file = format!("{}{command_context}", file_arg(file));
    vec![
        format!("hpc-compose plan{file}"),
        format!("hpc-compose preflight{file}"),
        format!("hpc-compose up --dry-run{file}"),
        format!("hpc-compose up{file} # submits one Slurm job and may consume quota"),
    ]
}

/// Suggested next command once a run is ready to launch — after a clean
/// `preflight` or a successful `prepare`.
pub(crate) fn ready_to_run_next_commands(
    file: Option<&Path>,
    command_context: &str,
) -> Vec<String> {
    vec![format!(
        "hpc-compose up{}{command_context} # submits one Slurm job and may consume quota",
        file_arg(file)
    )]
}

/// Prints a human-facing "Next:" block of suggested follow-up commands. Text
/// output only (JSON consumers read the structured `next_commands` field). A
/// no-op when there are no suggestions.
pub(crate) fn print_next_steps(commands: &[String]) {
    if commands.is_empty() {
        return;
    }
    let style = StyleContext::stdout();
    println!();
    println!("{}", style.heading("Next:"));
    for command in commands {
        println!("  {command}");
    }
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct DependencyGraphOutput {
    pub(crate) schema_version: u32,
    pub(crate) nodes: Vec<DependencyGraphNode>,
    pub(crate) edges: Vec<DependencyGraphEdge>,
    pub(crate) roots: Vec<String>,
    pub(crate) leaves: Vec<String>,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct DependencyGraphNode {
    pub(crate) service: String,
    pub(crate) readiness: String,
    pub(crate) readiness_type: String,
}

#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct DependencyGraphEdge {
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) condition: String,
    pub(crate) readiness: String,
    pub(crate) readiness_type: String,
}

#[derive(Debug, Serialize, schemars::JsonSchema)]
pub(crate) struct CancelOutput {
    pub(crate) schema_version: u32,
    pub(crate) job_id: String,
    pub(crate) cancelled: bool,
    pub(crate) command_stdout: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) tracking_removed: Option<bool>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    pub(crate) purged_cache_paths: Vec<PathBuf>,
}

/// Resolves the N-way `diff` matrix output format, defaulting to text.
pub(crate) fn resolve_diff_matrix_format(format: Option<CsvOutputFormat>) -> CsvOutputFormat {
    format.unwrap_or(CsvOutputFormat::Text)
}

pub(crate) fn build_validate_output(plan: &Plan, cluster_warnings: Vec<String>) -> ValidateOutput {
    ValidateOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        valid: true,
        compose_file: plan.spec_path.clone(),
        name: plan.name.clone(),
        service_count: plan.ordered_services.len(),
        services: plan
            .ordered_services
            .iter()
            .map(|service| service.name.clone())
            .collect(),
        cluster_warnings,
    }
}

/// Writes a grouped report to stderr, where inline gates (the preflight run
/// by `up`, `run`, `alloc`, ...) report without disturbing command output.
pub(crate) fn print_report(title: &str, report: &Report, verbose: bool) {
    let text = report.render_with_style(title, verbose, &StyleContext::stderr());
    if text.is_empty() {
        return;
    }
    let mut stderr = io::stderr();
    let _ = writeln!(stderr, "{text}");
    let _ = stderr.flush();
}

/// Writes a grouped report to stdout: the result of a standalone `preflight`
/// or `doctor` run.
pub(crate) fn print_report_stdout(title: &str, report: &Report, verbose: bool) {
    let text = report.render_with_style(title, verbose, &StyleContext::stdout());
    if text.is_empty() {
        return;
    }
    let mut stdout = io::stdout();
    let _ = writeln!(stdout, "{text}");
    let _ = stdout.flush();
}

/// Diagnoses a tracked run from its scheduler state, the first failed
/// service's exit code, and the queue's pending reason.
pub(crate) fn diagnose_tracked_run(
    state: &str,
    failed: Option<&hpc_compose::job::PsServiceRow>,
    queue: Option<&hpc_compose::job::QueueDiagnostics>,
    job_id: &str,
    context: DiagnosisContext<'_>,
) -> Option<crate::terminal_state::RunDiagnosis> {
    use crate::terminal_state::NextStep;

    let exit_code = failed
        .and_then(|service| service.last_exit_code)
        .map(i64::from);
    let pending_reason = queue.and_then(|queue| queue.pending_reason.as_deref());
    let mut diagnosis =
        crate::terminal_state::diagnose_run(state, exit_code, pending_reason)?.with_job_id(job_id);
    // Keep instructions embedded in the fix as read-only as the next command.
    if matches!(context, DiagnosisContext::Archive(_)) {
        diagnosis.fix = match diagnosis.next_step {
            NextStep::Accounting => "compare recorded usage with the requested memory and walltime",
            NextStep::Logs
                if state
                    .trim_start()
                    .to_ascii_uppercase()
                    .starts_with("CANCELLED") =>
            {
                "check the archived logs for a watchdog or failure-policy cancellation"
            }
            NextStep::Logs => return Some(diagnosis),
            NextStep::Preflight => {
                "inspect the archived batch log for launch and environment errors"
            }
            NextStep::Resubmit | NextStep::Watch | NextStep::Cancel => {
                "review the archived scheduler state and lifecycle events"
            }
        }
        .to_owned();
    }
    Some(diagnosis)
}

/// Target context for rendering a run diagnosis's follow-up command: either a
/// live tracked run (`-f`/`--profile` arguments) or a read-only `--archive-root`
/// directory (which must never suggest live or mutating commands).
#[derive(Debug, Clone, Copy)]
pub(crate) enum DiagnosisContext<'a> {
    Live(&'a str),
    Archive(&'a Path),
}

/// The concrete command line for a diagnosis's next step, keeping the
/// caller's `-f`/`--settings-file`/`--profile` context.
pub(crate) fn diagnosis_next_command(
    step: crate::terminal_state::NextStep,
    command_context: &str,
    job_id: &str,
    service: Option<&str>,
) -> String {
    use crate::terminal_state::NextStep;
    let target = format!(
        "{command_context} --job-id {}",
        quote_if_needed_for_display(job_id)
    );
    let service_arg = service
        .map(|name| format!(" --service {}", quote_if_needed_for_display(name)))
        .unwrap_or_default();
    match step {
        NextStep::Accounting => format!("hpc-compose stats{target} --accounting"),
        NextStep::Logs => format!("hpc-compose logs{target}{service_arg} --lines 200"),
        NextStep::Resubmit => {
            format!("hpc-compose up{command_context} # submits a new Slurm job")
        }
        NextStep::Preflight => format!("hpc-compose debug{target}{service_arg} --preflight"),
        NextStep::Watch => format!("hpc-compose watch{target}"),
        NextStep::Cancel => format!("hpc-compose cancel{target}"),
    }
}

pub(crate) fn diagnosis_next_command_for_context(
    step: crate::terminal_state::NextStep,
    diagnosis_context: DiagnosisContext<'_>,
    job_id: &str,
    service: Option<&str>,
) -> Option<String> {
    use crate::terminal_state::NextStep;
    match diagnosis_context {
        DiagnosisContext::Live(command_context) => Some(diagnosis_next_command(
            step,
            command_context,
            job_id,
            service,
        )),
        DiagnosisContext::Archive(archive_root) => {
            let archive = quote_if_needed_for_display(&archive_root.display().to_string());
            let job_flag = quote_if_needed_for_display(job_id);
            let service_arg = service
                .map(|name| format!(" --service {}", quote_if_needed_for_display(name)))
                .unwrap_or_default();
            match step {
                NextStep::Accounting => Some(format!(
                    "hpc-compose stats --archive-root {archive} --job-id {job_flag} --summary"
                )),
                NextStep::Logs => Some(format!(
                    "hpc-compose logs --archive-root {archive} --job-id {job_flag}{service_arg} --lines 200"
                )),
                NextStep::Resubmit | NextStep::Preflight | NextStep::Watch | NextStep::Cancel => {
                    None
                }
            }
        }
    }
}

/// Writes the `Diagnosis:` section (likely cause, fix, next command) when the
/// run's state explains itself; a no-op for healthy runs.
fn write_run_diagnosis(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot_state: &str,
    failed: Option<&hpc_compose::job::PsServiceRow>,
    queue: Option<&hpc_compose::job::QueueDiagnostics>,
    job_id: &str,
    diagnosis_context: DiagnosisContext<'_>,
) -> io::Result<()> {
    let Some(diagnosis) =
        diagnose_tracked_run(snapshot_state, failed, queue, job_id, diagnosis_context)
    else {
        return Ok(());
    };
    let service = failed.map(|service| service.service_name.as_str());
    write_section(writer, style, "Diagnosis")?;
    let mut rows = vec![
        ("likely cause", diagnosis.likely_cause),
        ("fix", diagnosis.fix),
    ];
    if let Some(next) =
        diagnosis_next_command_for_context(diagnosis.next_step, diagnosis_context, job_id, service)
    {
        rows.push(("next", next));
    }
    write_kv_block(writer, style, 2, &rows)
}

pub(crate) fn print_prepare_summary(summary: &PrepareSummary) {
    for service in &summary.services {
        if let Some(base) = &service.base_image {
            println!(
                "[service {} {}] base image {}",
                term::styled_bold(&service.service_name),
                styled_action_label(base.action),
                term::styled_dim(&base.path.display().to_string())
            );
        }
        println!(
            "[service {} {}] {}",
            term::styled_bold(&service.service_name),
            styled_action_label(service.runtime_image.action),
            term::styled_dim(&service.runtime_image.path.display().to_string())
        );
        if let Some(note) = &service.runtime_image.note {
            println!(
                "  {} service '{}': {note}",
                term::styled_note("note"),
                service.service_name
            );
        }
    }
}

fn styled_action_label(action: ArtifactAction) -> String {
    match action {
        ArtifactAction::Present => term::styled_action_ok(),
        ArtifactAction::Reused => term::styled_action_reuse(),
        ArtifactAction::Built => term::styled_action_build(),
    }
}

/// Prints `status`. With `command_context` (the `-f`/`--profile` arguments to
/// repeat in suggestions) a failed or queued run gets a `Diagnosis:` section;
/// `debug` passes `None` because it leads with its own diagnosis.
pub(crate) fn print_status_snapshot(
    snapshot: &StatusSnapshot,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    write_status_snapshot(
        &mut io::stdout(),
        &StyleContext::stdout(),
        snapshot,
        diagnosis_context,
    )
}

/// Prints `ps`; `diagnosis_context` enables the likely-cause/fix lines as in
/// [`print_status_snapshot`].
pub(crate) fn print_ps_snapshot(
    snapshot: &PsSnapshot,
    verbose: bool,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    write_ps_snapshot(
        &mut io::stdout(),
        &StyleContext::stdout(),
        snapshot,
        verbose,
        diagnosis_context,
    )
}

pub(crate) fn print_stats_snapshot(snapshot: &StatsSnapshot) -> io::Result<()> {
    write_stats_snapshot(&mut io::stdout(), &StyleContext::stdout(), snapshot)
}

pub(crate) fn print_artifact_export_report(report: &ArtifactExportReport) -> io::Result<()> {
    write_artifact_export_report(&mut io::stdout(), report)
}

/// Inspect the real recipe before redaction changes its cache key. The table,
/// tree and hints all consume the same observations and a safe display copy.
pub(crate) struct PlanInspection {
    pub(crate) display: RuntimePlan,
    reuse: BTreeMap<String, ReuseExpectation>,
}

impl PlanInspection {
    pub(crate) fn new(plan: &RuntimePlan, secrets: &BTreeSet<String>) -> Self {
        let reuse = plan
            .ordered_services
            .iter()
            .map(|service| {
                (
                    service.name.clone(),
                    reuse_expectation(service, plan.runtime.backend),
                )
            })
            .collect();
        Self {
            display: crate::redaction::redacted_runtime_plan(plan, secrets, false),
            reuse,
        }
    }

    pub(crate) fn reuse_for(&self, service: &RuntimeService) -> ReuseExpectation {
        self.reuse[&service.name]
    }
}

pub(crate) fn print_plan_inspect_verbose_with_profile(
    plan: &Plan,
    inspection: &PlanInspection,
    cluster_profile: Option<&ClusterProfile>,
) -> io::Result<()> {
    write_plan_inspect_verbose(
        &mut io::stdout(),
        &StyleContext::stdout(),
        plan,
        inspection,
        cluster_profile,
    )
}

pub(crate) fn print_plan_inspect(inspection: &PlanInspection) -> io::Result<()> {
    write_plan_inspect(&mut io::stdout(), &StyleContext::stdout(), inspection)
}

pub(crate) fn print_job_inventory_scan(
    report: &JobInventoryScan,
    disk_usage: bool,
    lineage: bool,
) -> io::Result<()> {
    write_job_inventory_scan(
        &mut io::stdout(),
        &StyleContext::stdout(),
        report,
        disk_usage,
        lineage,
    )
}

pub(crate) fn print_cleanup_report(report: &CleanupReport, disk_usage: bool) -> io::Result<()> {
    write_cleanup_report(&mut io::stdout(), report, disk_usage)
}

pub(crate) fn print_job_diff_report(report: &JobDiffReport) -> io::Result<()> {
    write_job_diff_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

pub(crate) fn print_spec_diff_report(report: &SpecDiffReport) -> io::Result<()> {
    write_spec_diff_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

pub(crate) fn print_job_matrix_report(report: &JobMatrixReport) -> io::Result<()> {
    write_job_matrix_report(&mut io::stdout(), &StyleContext::stdout(), report)
}

fn submission_kind_label(kind: hpc_compose::job::SubmissionKind) -> &'static str {
    match kind {
        hpc_compose::job::SubmissionKind::Main => "main",
        hpc_compose::job::SubmissionKind::Run => "run",
        hpc_compose::job::SubmissionKind::Notebook => "notebook",
    }
}

fn lineage_relation_label(relation: hpc_compose::job::LineageRelation) -> &'static str {
    match relation {
        hpc_compose::job::LineageRelation::Resume => "resume",
        hpc_compose::job::LineageRelation::Rerun => "rerun",
        hpc_compose::job::LineageRelation::Derived => "derived",
    }
}

fn write_job_inventory_scan(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &JobInventoryScan,
    disk_usage: bool,
    lineage: bool,
) -> io::Result<()> {
    writeln!(
        writer,
        "{} {}",
        style.heading("Tracked jobs in"),
        report.scan_root.display()
    )?;
    if report.jobs.is_empty() {
        return write_empty_state(writer, style, 2, "no tracked jobs found");
    }
    writeln!(writer)?;

    let mut columns = vec![
        Column::new(""),
        Column::new("job"),
        Column::new("kind"),
        Column::new("compose").shrink(Shrink::Middle),
        Column::new("age").right(),
        Column::new("submit dir").shrink(Shrink::Middle),
        Column::new("runtime"),
    ];
    if lineage {
        columns.push(Column::new("lineage"));
    }
    if disk_usage {
        columns.push(Column::new("disk").right());
    }
    let mut table = Table::new(columns);
    for job in &report.jobs {
        let marker = if job.is_latest {
            Cell::success(style.glyph_active())
        } else {
            Cell::plain("")
        };
        let runtime = runtime_presence_label(
            job.runtime_job_root_present,
            job.legacy_runtime_job_root_present,
        );
        let mut row = vec![
            marker,
            Cell::heading(job.job_id.as_str()),
            Cell::plain(submission_kind_label(job.kind)),
            Cell::muted(job.compose_file.display().to_string()),
            Cell::plain(format_age_seconds(job.age_seconds)),
            Cell::muted(job.submit_dir.display().to_string()),
            if runtime == "missing" {
                Cell::warning(runtime)
            } else {
                Cell::plain(runtime)
            },
        ];
        if lineage {
            let cell = match &job.lineage {
                Some(edge) => Cell::plain(format!(
                    "{} <- {} (root {})",
                    lineage_relation_label(edge.relation),
                    edge.parent_job_id,
                    edge.root_job_id
                )),
                None => Cell::muted("-"),
            };
            row.push(cell);
        }
        if disk_usage {
            row.push(Cell::plain(format_binary_bytes(
                job.disk_usage_bytes.unwrap_or(0),
            )));
        }
        table.push_row(row);
    }
    table.write(writer, style)
}

fn write_cleanup_report(
    writer: &mut impl Write,
    report: &CleanupReport,
    disk_usage: bool,
) -> io::Result<()> {
    writeln!(
        writer,
        "{}",
        term::styled_label("compose file", &report.compose_file.display().to_string())
    )?;
    writeln!(writer, "{}", term::styled_label("mode", &report.mode))?;
    writeln!(
        writer,
        "{}",
        term::styled_label("dry run", yes_no(report.dry_run))
    )?;
    writeln!(
        writer,
        "effective latest before: {}",
        report.latest_job_id_before.as_deref().unwrap_or("<none>")
    )?;
    if let Some(job_id) = report.latest_pointer_job_id_before.as_deref() {
        writeln!(writer, "pointer before: {job_id}")?;
    }
    writeln!(
        writer,
        "effective latest after: {}",
        report.latest_job_id_after.as_deref().unwrap_or("<none>")
    )?;
    writeln!(writer, "selected jobs: {}", report.removed_job_ids.len())?;
    if !report.removed_job_ids.is_empty() {
        writeln!(writer, "selected ids: {}", report.removed_job_ids.join(","))?;
    }
    if !report.kept_job_ids.is_empty() {
        writeln!(writer, "kept ids: {}", report.kept_job_ids.join(","))?;
    }
    if disk_usage {
        writeln!(
            writer,
            "total bytes reclaimed: {}",
            format_binary_bytes(report.total_bytes_reclaimed.unwrap_or(0))
        )?;
    }
    if report.removed_job_ids.is_empty() {
        writeln!(writer, "no tracked jobs matched cleanup criteria")?;
    } else {
        let action = if report.dry_run {
            "would remove"
        } else {
            "removed"
        };
        for job in report.jobs.iter().filter(|job| job.selected) {
            write!(
                writer,
                "{} {} submit_dir={} runtime={}",
                action,
                job.inventory.job_id,
                job.inventory.submit_dir.display(),
                runtime_presence_label(
                    job.inventory.runtime_job_root_present,
                    job.inventory.legacy_runtime_job_root_present,
                )
            )?;
            if disk_usage {
                write!(
                    writer,
                    " size={}",
                    format_binary_bytes(job.bytes_reclaimed.unwrap_or(0))
                )?;
            }
            writeln!(writer)?;
        }
    }
    if let Some(deep) = &report.deep {
        write_deep_cleanup_details(writer, report, deep, disk_usage)?;
    }
    Ok(())
}

fn write_deep_cleanup_details(
    writer: &mut impl Write,
    report: &CleanupReport,
    deep: &hpc_compose::job::DeepCleanupDetails,
    disk_usage: bool,
) -> io::Result<()> {
    writeln!(writer, "{}", term::styled_section_header("Deep cleanup:"))?;
    writeln!(
        writer,
        "{}",
        term::styled_label("cache dir", &deep.cache_dir.display().to_string())
    )?;
    let action = if report.dry_run {
        "would remove"
    } else {
        "removed"
    };

    let selected_orphans = deep
        .orphan_runtime_dirs
        .iter()
        .filter(|entry| entry.selected)
        .collect::<Vec<_>>();
    writeln!(
        writer,
        "{} orphan runtime dirs: {}",
        action,
        selected_orphans.len()
    )?;
    for entry in selected_orphans {
        write!(
            writer,
            "  {} job_id={} reason={}",
            entry.path.display(),
            entry.job_id,
            entry.reason
        )?;
        if disk_usage {
            write!(
                writer,
                " size={}",
                format_binary_bytes(entry.bytes_reclaimed.unwrap_or(0))
            )?;
        }
        writeln!(writer)?;
    }
    Ok(())
}

/// Maximum number of `config` rows rendered in text diffs before the rest are
/// summarized; csv/json are uncapped.
const DIFF_CONFIG_TEXT_CAP: usize = 25;
/// Display value for a field that is absent on one side of a diff.
const DIFF_MISSING: &str = "<missing>";

fn write_job_diff_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &JobDiffReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "{} {} -> {}",
        style.heading("Comparing jobs"),
        style.heading(&report.left.job_id),
        style.heading(&report.right.job_id)
    )?;
    let mut sections: Vec<(&str, &str, &[JobDiffChange], usize)> = vec![
        ("Outcome", "outcome", &report.outcome_changes, usize::MAX),
        (
            "Provenance",
            "provenance",
            &report.provenance_changes,
            usize::MAX,
        ),
    ];
    if !report.host_changes.is_empty() {
        sections.push(("Host", "host", &report.host_changes, usize::MAX));
    }
    sections.push((
        "Resources",
        "resource",
        &report.resource_changes,
        usize::MAX,
    ));
    sections.push((
        "Config",
        "config",
        &report.config_changes,
        DIFF_CONFIG_TEXT_CAP,
    ));
    for (title, noun, changes, cap) in sections {
        write_section(writer, style, title)?;
        write_diff_changes(writer, style, noun, changes, cap, "--format json")?;
    }
    write_report_notes(writer, style, &report.notes)
}

/// Renders a `diff --against-spec` report: what the current compose file's
/// effective config changed relative to one tracked run's snapshot. Mirrors
/// [`write_job_diff_report`]'s section style but carries only the two sections
/// that exist for a spec comparison (`Resources` / `Config`).
fn write_spec_diff_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &SpecDiffReport,
) -> io::Result<()> {
    let now = crate::time_util::unix_timestamp_now();
    let submitted = format_age_seconds(now.saturating_sub(report.submitted_at));
    if !report.has_changes() {
        writeln!(
            writer,
            "{} no changes since job {} {}",
            style.success(style.glyph_ok()),
            style.heading(&report.job_id),
            style.muted(&format!("(submitted {submitted})"))
        )?;
    } else {
        writeln!(
            writer,
            "{} changes since job {} {}",
            style.warning(style.glyph_warn()),
            style.heading(&report.job_id),
            style.muted(&format!("(submitted {submitted})"))
        )?;
        write_section(writer, style, "Resources")?;
        write_diff_changes(
            writer,
            style,
            "resource",
            &report.resource_changes,
            usize::MAX,
            "--format json",
        )?;
        write_section(writer, style, "Config")?;
        write_diff_changes(
            writer,
            style,
            "config",
            &report.config_changes,
            DIFF_CONFIG_TEXT_CAP,
            "--format json",
        )?;
    }
    write_report_notes(writer, style, &report.notes)
}

/// Writes `path  old -> new` rows with the field paths aligned and the old
/// value muted, or a muted empty state when nothing changed.
fn write_diff_changes(
    writer: &mut impl Write,
    style: &StyleContext,
    noun: &str,
    changes: &[JobDiffChange],
    cap: usize,
    detail_flag: &str,
) -> io::Result<()> {
    if changes.is_empty() {
        return write_empty_state(writer, style, 2, &format!("no {noun} changes"));
    }
    let shown = &changes[..changes.len().min(cap)];
    let path_width = shown
        .iter()
        .map(|change| unicode_width::UnicodeWidthStr::width(change.path.as_str()))
        .max()
        .unwrap_or(0);
    for change in shown {
        let padding = path_width - unicode_width::UnicodeWidthStr::width(change.path.as_str());
        writeln!(
            writer,
            "  {}{}  {} -> {}",
            change.path,
            " ".repeat(padding),
            style.muted(change.left.as_deref().unwrap_or(DIFF_MISSING)),
            change.right.as_deref().unwrap_or(DIFF_MISSING)
        )?;
    }
    write_truncation_note(writer, style, noun, changes.len(), cap, detail_flag)
}

fn write_truncation_note(
    writer: &mut impl Write,
    style: &StyleContext,
    noun: &str,
    total: usize,
    cap: usize,
    detail_flag: &str,
) -> io::Result<()> {
    if total > cap {
        writeln!(
            writer,
            "  {}",
            style.muted(&format!(
                "... {} more {noun} changes; use {detail_flag} for full detail",
                total - cap
            ))
        )?;
    }
    Ok(())
}

/// Report notes are part of the command's result (they also appear in JSON),
/// so they stay on stdout, muted, after the main content.
fn write_report_notes(
    writer: &mut impl Write,
    style: &StyleContext,
    notes: &[String],
) -> io::Result<()> {
    if notes.is_empty() {
        return Ok(());
    }
    writeln!(writer)?;
    for note in notes {
        writeln!(writer, "{}", style.muted(&format!("note: {note}")))?;
    }
    Ok(())
}

fn write_job_matrix_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &JobMatrixReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "{} {}",
        style.heading(&format!("Comparing {} jobs:", report.runs.len())),
        report
            .runs
            .iter()
            .map(|run| run.job_id.as_str())
            .collect::<Vec<_>>()
            .join(", ")
    )?;

    let has_host_rows = report.rows.iter().any(|row| row.section == "host");
    let has_evidence_rows = report.rows.iter().any(|row| row.section == "evidence");
    let has_metrics_rows = report.rows.iter().any(|row| row.section == "metrics");
    let has_phase_rows = report.rows.iter().any(|row| row.section == "phases");
    let mut sections = vec![
        ("outcome", "Outcome", "outcome"),
        ("provenance", "Provenance", "provenance"),
    ];
    if has_host_rows {
        sections.push(("host", "Host", "host"));
    }
    sections.push(("resources", "Resources", "resource"));
    sections.push(("config", "Config", "config"));
    if has_evidence_rows {
        sections.push(("evidence", "Evidence", "evidence"));
    }
    if has_metrics_rows {
        sections.push(("metrics", "Metrics", "metric"));
    }
    if has_phase_rows {
        sections.push(("phases", "Phases", "phase"));
    }
    for (section, title, noun) in sections {
        write_section(writer, style, title)?;
        let section_rows: Vec<&JobMatrixRow> = report
            .rows
            .iter()
            .filter(|row| row.section == section)
            .collect();
        if section_rows.is_empty() {
            write_empty_state(writer, style, 2, &format!("no {noun} changes"))?;
            continue;
        }
        let cap = if section == "config" {
            DIFF_CONFIG_TEXT_CAP
        } else {
            usize::MAX
        };
        let mut columns = vec![Column::new("field").shrink(Shrink::Middle)];
        columns.extend(
            report
                .runs
                .iter()
                .map(|run| Column::new(run.job_id.as_str()).shrink(Shrink::End)),
        );
        let mut table = Table::new(columns).indent(2);
        for row in section_rows.iter().take(cap) {
            let mut cells = vec![Cell::plain(row.path.as_str())];
            cells.extend(row.values.iter().map(|value| match value.as_deref() {
                Some(value) => Cell::plain(value),
                None => Cell::muted(DIFF_MISSING),
            }));
            table.push_row(cells);
        }
        table.write(writer, style)?;
        write_truncation_note(
            writer,
            style,
            noun,
            section_rows.len(),
            cap,
            "--format json",
        )?;
    }
    write_report_notes(writer, style, &report.notes)
}

/// Renders the N-way matrix as CSV: `section,field,<job_id>...` with every cell
/// quoted via [`csv_field`] (empty string for an absent cell).
pub(crate) fn job_matrix_csv(report: &JobMatrixReport) -> String {
    let mut header = vec![csv_field("section"), csv_field("field")];
    header.extend(report.runs.iter().map(|run| csv_field(&run.job_id)));
    let mut lines = vec![header.join(",")];
    for row in &report.rows {
        let mut fields = vec![csv_field(&row.section), csv_field(&row.path)];
        fields.extend(
            row.values
                .iter()
                .map(|cell| csv_field(cell.as_deref().unwrap_or(""))),
        );
        lines.push(fields.join(","));
    }
    lines.join("\n")
}

fn write_status_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.record.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_label(snapshot.scheduler.source)),
        attempt.as_deref(),
    )?;
    write_scheduler_details(
        writer,
        style,
        snapshot.scheduler.detail.as_deref(),
        snapshot.queue_diagnostics.as_ref(),
    )?;
    if let Some(diagnosis_context) = diagnosis_context {
        write_run_diagnosis(
            writer,
            style,
            snapshot.scheduler.attributed_state(),
            snapshot.failed_service(),
            snapshot.queue_diagnostics.as_ref(),
            &snapshot.record.job_id,
            diagnosis_context,
        )?;
    }
    let watchdog_coverage = snapshot
        .watchdog
        .as_ref()
        .map(|watchdog| watchdog.telemetry_coverage.as_slice())
        .unwrap_or_default();
    write_telemetry_coverage_warnings(
        writer,
        style,
        &[snapshot.telemetry_coverage.as_slice(), watchdog_coverage],
    )?;
    if let Some(verification) = &snapshot.verification {
        write_status_verification(writer, style, verification)?;
    }
    if let Some(watchdog) = &snapshot.watchdog {
        write_watchdog_snapshot(writer, style, watchdog)?;
    }
    write_status_services(writer, style, snapshot)?;
    if let Some(array) = &snapshot.array {
        write_array_status(writer, style, array)?;
    }

    write_section(writer, style, "Runtime")?;
    let mut runtime = vec![
        (
            "compose file",
            snapshot.record.compose_file.display().to_string(),
        ),
        ("script", snapshot.record.script_path.display().to_string()),
        ("cache dir", snapshot.record.cache_dir.display().to_string()),
        ("log dir", snapshot.log_dir.display().to_string()),
        (
            "batch log",
            format!(
                "{}  {}",
                snapshot.batch_log.path.display(),
                style.muted(&format!(
                    "({})",
                    log_freshness(
                        snapshot.batch_log.present,
                        snapshot.batch_log.updated_age_seconds
                    )
                ))
            ),
        ),
    ];
    if let Some(is_resume) = snapshot.is_resume {
        runtime.push(("resumed", yes_no(is_resume).to_string()));
    }
    if let Some(resume_dir) = &snapshot.resume_dir {
        runtime.push(("resume dir", resume_dir.display().to_string()));
    }
    if let Some(sha) = &snapshot.record.script_sha256 {
        let short: String = sha.chars().take(12).collect();
        runtime.push(("script sha256", short));
    }
    if let Some(lineage) = &snapshot.record.lineage {
        runtime.push((
            "lineage",
            format!(
                "{} of job {} (root {})",
                lineage_relation_label(lineage.relation),
                lineage.parent_job_id,
                lineage.root_job_id
            ),
        ));
    }
    write_kv_block(writer, style, 2, &runtime)?;

    if !snapshot.services.is_empty() {
        write_section(writer, style, "Logs")?;
        let mut logs = Table::new(vec![
            Column::new(""),
            Column::new("").shrink(Shrink::Middle),
            Column::new(""),
        ])
        .indent(2);
        for service in &snapshot.services {
            logs.push_row(vec![
                Cell::plain(service.service_name.as_str()),
                Cell::plain(service.path.display().to_string()),
                Cell::muted(log_freshness(service.present, service.updated_age_seconds)),
            ]);
        }
        logs.write(writer, style)?;
    }
    Ok(())
}

/// Human freshness of a log file: `updated 3m ago`, `not created yet`.
fn log_freshness(present: bool, updated_age_seconds: Option<u64>) -> String {
    match (present, updated_age_seconds) {
        (false, _) => "not created yet".to_string(),
        (true, Some(seconds)) => format!("updated {}", format_age_seconds(seconds)),
        (true, None) => "present".to_string(),
    }
}

/// Writes the optional `Scheduler:` section (scheduler note and queue
/// diagnostics). Omitted entirely when there is nothing beyond the verdict.
fn write_scheduler_details(
    writer: &mut impl Write,
    style: &StyleContext,
    detail: Option<&str>,
    queue: Option<&hpc_compose::job::QueueDiagnostics>,
) -> io::Result<()> {
    let mut pairs: Vec<(&str, String)> = Vec::new();
    if let Some(detail) = detail {
        pairs.push(("note", detail.to_string()));
    }
    if let Some(queue) = queue {
        if let Some(reason) = &queue.pending_reason {
            pairs.push(("pending reason", style.warning(reason)));
        }
        if let Some(eligible_time) = &queue.eligible_time {
            pairs.push(("eligible time", eligible_time.clone()));
        }
        if let Some(start_time) = &queue.start_time {
            pairs.push(("start time", start_time.clone()));
        }
    }
    if pairs.is_empty() {
        return Ok(());
    }
    write_section(writer, style, "Scheduler")?;
    write_kv_block(writer, style, 2, &pairs)
}

fn write_watchdog_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    watchdog: &WatchdogSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Watchdog")?;
    let status = match watchdog.status.as_str() {
        "warning" => style.warning("warning"),
        "ok" => style.success("ok"),
        other => other.to_string(),
    };
    let action = match watchdog.action {
        hpc_compose::spec::WatchdogAction::Warn => "warn",
        hpc_compose::spec::WatchdogAction::Cancel => "cancel",
    };
    write_kv_block(
        writer,
        style,
        2,
        &[
            (
                "status",
                format!(
                    "{status}  action={action} grace={}s",
                    watchdog.grace_period_seconds
                ),
            ),
            ("message", watchdog.message.clone()),
        ],
    )?;
    for observation in &watchdog.observations {
        let percent = |value: Option<f64>| {
            value.map_or_else(|| PLACEHOLDER.to_string(), |value| format!("{value:.1}%"))
        };
        writeln!(
            writer,
            "  {}: {} status={} observed={}/{}s samples={} mean_compute={} max_compute={} memory={} signal={}",
            format!("{:?}", observation.resource).to_ascii_lowercase(),
            observation.classification.as_str(),
            observation.status.as_str(),
            observation.observed_seconds,
            observation.window_seconds,
            observation.sample_count,
            percent(observation.mean_compute_pct),
            percent(observation.max_compute_pct),
            percent(observation.memory_resident_pct),
            observation.memory_signal.as_deref().unwrap_or(PLACEHOLDER)
        )?;
        writeln!(writer, "    {}", style.muted(&observation.message))?;
    }
    Ok(())
}

fn write_telemetry_coverage_warnings(
    writer: &mut impl Write,
    style: &StyleContext,
    coverage_groups: &[&[hpc_compose::job::CollectorCoverageSummary]],
) -> io::Result<()> {
    let mut written = BTreeSet::new();
    for coverage in coverage_groups {
        for warning in telemetry_coverage_warnings(coverage) {
            if written.insert(warning.clone()) {
                if written.len() == 1 {
                    writeln!(writer)?;
                }
                writeln!(
                    writer,
                    "{} {}",
                    style.warning(style.glyph_warn()),
                    style.warning(&warning)
                )?;
            }
        }
    }
    Ok(())
}

fn write_status_verification(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &StatusVerificationReport,
) -> io::Result<()> {
    write_section(writer, style, "Verification")?;
    let state = if report.errors > 0 {
        style.danger("drift detected")
    } else if report.warnings > 0 {
        style.warning("warnings")
    } else {
        style.success("ok")
    };
    write_kv_block(
        writer,
        style,
        2,
        &[(
            "state",
            format!(
                "{state} (errors: {}, warnings: {})",
                report.errors, report.warnings
            ),
        )],
    )?;
    if report.checks.is_empty() {
        return write_empty_state(writer, style, 2, "no verification checks ran");
    }
    for check in &report.checks {
        let tag = format!("[{}:{}]", check.severity, check.status);
        let tag = match check.severity.as_str() {
            "error" => style.danger(&tag),
            "warning" => style.warning(&tag),
            _ => style.muted(&tag),
        };
        writeln!(writer, "  {tag} {}", check.summary)?;
        if let Some(detail) = &check.detail {
            writeln!(writer, "    {} {detail}", style.muted("detail:"))?;
        }
        if let Some(suggestion) = &check.suggestion {
            writeln!(writer, "    {} {suggestion}", style.muted("next:"))?;
        }
    }
    Ok(())
}

/// Writes the `Services:` table (running and finished jobs alike) followed by
/// per-service detail blocks for non-default failure policies, assertions,
/// and multi-node placement.
fn write_status_services(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Services")?;
    if snapshot.services.is_empty() {
        return write_empty_state(writer, style, 2, "no service state recorded yet");
    }
    let mut table = Table::new(vec![
        Column::new("service"),
        Column::new("status"),
        Column::new("ready"),
        Column::new("exit").right(),
        Column::new("restarts").right(),
        Column::new("duration").right(),
    ])
    .indent(2);
    for service in &snapshot.services {
        table.push_row(vec![
            Cell::plain(service.service_name.as_str()),
            Cell::service_status(service.status.as_deref().unwrap_or("unknown")),
            readiness_cell(service, snapshot.scheduler.terminal),
            exit_code_cell(service.last_exit_code),
            restarts_cell(service),
            Cell::optional(service.duration_seconds.map(format_duration_human)),
        ]);
    }
    table.write(writer, style)?;
    for service in &snapshot.services {
        let details = status_service_details(style, service);
        if details.is_empty() {
            continue;
        }
        writeln!(writer)?;
        writeln!(writer, "  {}", style.heading(&service.service_name))?;
        write_kv_block(writer, style, 4, &details)?;
    }
    Ok(())
}

/// Readiness outcome for one service: `passed`, `failed` (a finished job whose
/// launcher reported it never became healthy), `waiting` (running job still
/// probing), `unchecked` (a finished job with a configured probe but no
/// recorded health result, so there is no evidence either way), or the
/// placeholder when no readiness check is configured or known.
fn readiness_cell(service: &hpc_compose::job::PsServiceRow, terminal: bool) -> Cell {
    if service.readiness_configured == Some(false) {
        return Cell::placeholder();
    }
    let configured = service.readiness_configured == Some(true);
    match service.healthy {
        Some(true) => Cell::success("passed"),
        Some(false) if terminal => Cell::danger("failed"),
        None if configured && terminal => Cell::muted("unchecked"),
        _ if configured && !terminal => Cell::warning("waiting"),
        _ => Cell::placeholder(),
    }
}

fn exit_code_cell(code: Option<i32>) -> Cell {
    match code {
        Some(0) => Cell::plain("0"),
        Some(code) => Cell::danger(code.to_string()),
        None => Cell::placeholder(),
    }
}

/// `count/max` when a restart budget exists, otherwise the bare count.
/// When manual restarts push the total above the automatic failure-restart
/// limit, displays `count (max auto max)` instead of a misleading `4/3`.
fn restarts_cell(service: &hpc_compose::job::PsServiceRow) -> Cell {
    match (service.restart_count, service.max_restarts) {
        (Some(count), Some(max)) if max > 0 => {
            if count > max {
                Cell::plain(format!("{count} (max auto {max})"))
            } else {
                Cell::plain(format!("{count}/{max}"))
            }
        }
        (Some(count), _) => Cell::plain(count.to_string()),
        (None, _) => Cell::placeholder(),
    }
}

fn status_service_details(
    style: &StyleContext,
    service: &hpc_compose::job::PsServiceRow,
) -> Vec<(&'static str, String)> {
    let mut details = Vec::new();
    if let Some(mode) = service
        .failure_policy_mode
        .as_deref()
        .filter(|mode| *mode != "fail_job")
    {
        let window = match (
            mode,
            service.window_seconds,
            service.max_restarts_in_window,
            service.restart_failures_in_window,
        ) {
            ("restart_on_failure", Some(window), Some(max), Some(failures)) => {
                format!(", {failures}/{max} failures in {window}s window")
            }
            _ => String::new(),
        };
        details.push(("failure policy", format!("{mode}{window}")));
    }
    if let Some(assertions) = &service.assertions
        && (assertions.configured || assertions.status.as_deref() != Some("none"))
    {
        let status = assertions.status.as_deref().unwrap_or("unknown");
        let mut text = format!(
            "{}  exit_code={} artifacts_contain={} duration={}/{}s",
            style.service_status(status),
            value_or_placeholder(assertions.expected_exit_code),
            assertions
                .artifacts_contain
                .as_deref()
                .unwrap_or(PLACEHOLDER),
            value_or_placeholder(assertions.duration_seconds),
            value_or_placeholder(assertions.max_duration_seconds),
        );
        for failure in &assertions.failures {
            text.push('\n');
            text.push_str(&format!("{} {failure}", style.danger(style.glyph_fail())));
        }
        details.push(("assertions", text));
    }
    if let Some(mode) = service.placement_mode.as_deref()
        && (mode != "primary_node" || service.nodes.is_some_and(|nodes| nodes > 1))
    {
        details.push((
            "placement",
            format!(
                "{mode} nodes={} ntasks={} ntasks_per_node={} nodelist={}",
                value_or_placeholder(service.nodes),
                value_or_placeholder(service.ntasks),
                value_or_placeholder(service.ntasks_per_node),
                service.nodelist.as_deref().unwrap_or(PLACEHOLDER),
            ),
        ));
    }
    details
}

fn write_array_status(
    writer: &mut impl Write,
    style: &StyleContext,
    array: &hpc_compose::job::ArrayStatusSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Array tasks")?;
    let mut pairs = vec![(
        "parent job",
        format!(
            "{}{}",
            array.parent_job_id,
            array
                .filtered_task_id
                .map(|task| format!(" (task {task})"))
                .unwrap_or_default()
        ),
    )];
    if let Some(reason) = &array.reason {
        pairs.push(("note", reason.clone()));
    }
    let counts = if array.state_counts.is_empty() {
        style.muted("none")
    } else {
        array
            .state_counts
            .iter()
            .map(|(state, count)| format!("{}={count}", style.scheduler_state(state)))
            .collect::<Vec<_>>()
            .join(" ")
    };
    pairs.push(("counts", counts));
    if let Some(rerun) = &array.rerun_array {
        pairs.push((
            "rerun failed",
            format!("x-slurm.array: \"{rerun}\" (or sbatch --array={rerun})"),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)?;
    if array.tasks.is_empty() {
        return write_empty_state(writer, style, 2, "no array tasks reported");
    }
    writeln!(writer)?;
    let mut table = Table::new(vec![
        Column::new("task").right(),
        Column::new("state"),
        Column::new("source"),
        Column::new("exit"),
        Column::new("elapsed").right(),
        Column::new("reason").shrink(Shrink::End),
    ])
    .indent(2);
    for task in &array.tasks {
        table.push_row(vec![
            Cell::plain(
                task.task_id
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| task.job_id_raw.clone()),
            ),
            Cell::scheduler_state(task.state.as_str()),
            Cell::muted(scheduler_source_label(task.source)),
            Cell::optional(task.exit_code.clone()),
            Cell::optional(task.elapsed.clone()),
            Cell::optional(task.reason.clone()),
        ]);
    }
    table.write(writer, style)
}

fn write_ps_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &PsSnapshot,
    verbose: bool,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.record.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_label(snapshot.scheduler.source)),
        attempt.as_deref(),
    )?;
    if let Some(reason) = snapshot
        .queue_diagnostics
        .as_ref()
        .and_then(|queue| queue.pending_reason.as_deref())
    {
        write_kv_block(
            writer,
            style,
            2,
            &[("pending reason", style.warning(reason))],
        )?;
    }
    let failed = hpc_compose::job::PsServiceRow::first_failed(&snapshot.services);
    if let Some(diagnosis_context) = diagnosis_context
        && let Some(diagnosis) = diagnose_tracked_run(
            snapshot.scheduler.attributed_state(),
            failed,
            snapshot.queue_diagnostics.as_ref(),
            &snapshot.record.job_id,
            diagnosis_context,
        )
    {
        let service = failed.map(|service| service.service_name.as_str());
        let mut rows = vec![
            ("likely cause", diagnosis.likely_cause),
            ("fix", diagnosis.fix),
        ];
        if let Some(next) = diagnosis_next_command_for_context(
            diagnosis.next_step,
            diagnosis_context,
            &snapshot.record.job_id,
            service,
        ) {
            rows.push(("next", next));
        }
        write_kv_block(writer, style, 2, &rows)?;
    }
    writeln!(writer)?;
    if snapshot.services.is_empty() {
        write_empty_state(writer, style, 0, "no service state recorded yet")?;
    } else {
        let mut columns = vec![
            Column::new("service"),
            Column::new("step").shrink(Shrink::End),
            Column::new("pid").right(),
            Column::new("ready"),
            Column::new("status"),
            Column::new("restarts").right(),
            Column::new("exit").right(),
        ];
        if verbose {
            columns.push(Column::new("log").shrink(Shrink::Middle));
        }
        let mut table = Table::new(columns);
        for service in &snapshot.services {
            let ready = if service.readiness_configured == Some(false) {
                Cell::placeholder()
            } else {
                match service.healthy {
                    Some(true) => Cell::success("yes"),
                    Some(false) => Cell::warning("no"),
                    None => Cell::placeholder(),
                }
            };
            let mut row = vec![
                Cell::plain(service.service_name.as_str()),
                Cell::optional(service.step_name.clone()),
                Cell::optional(service.launcher_pid.map(|pid| pid.to_string())),
                ready,
                Cell::service_status(service.status.as_deref().unwrap_or("unknown")),
                restarts_cell(service),
                exit_code_cell(service.last_exit_code),
            ];
            if verbose {
                row.push(Cell::muted(service.path.display().to_string()));
            }
            table.push_row(row);
        }
        table.write(writer, style)?;
    }
    writeln!(writer)?;
    writeln!(
        writer,
        "{} {}",
        style.muted("logs:"),
        snapshot.log_dir.display()
    )
}

/// Placeholder-aware cell for a raw Slurm statistics value.
fn stats_cell(value: &str) -> Cell {
    if value.is_empty() {
        Cell::placeholder()
    } else {
        Cell::plain(value)
    }
}

fn optional_stats_cell(value: Option<&str>) -> Cell {
    stats_cell(value.unwrap_or_default())
}

/// The GPU of a process row as the text process table names it: `GPU
/// <index>`, the name every other surface gives a GPU
/// ([`device_display_name`]), when a sampled device row of the same node
/// carries the UUID of the process row and recorded an index; otherwise the
/// UUID as recorded. The machine-readable forms keep `gpu_uuid`.
fn process_gpu_name(
    process: &hpc_compose::job::GpuProcessSample,
    devices: &[hpc_compose::job::GpuDeviceSample],
) -> String {
    let recorded = process.gpu_uuid.as_deref().unwrap_or_default();
    let uuid = recorded.trim();
    if uuid.is_empty() {
        return recorded.to_string();
    }
    devices
        .iter()
        .filter(|device| {
            device.node == process.node && device.uuid.as_deref().map(str::trim) == Some(uuid)
        })
        .find_map(|device| {
            device
                .index
                .as_deref()
                .filter(|index| !index.trim().is_empty())
        })
        .map_or_else(
            || recorded.to_string(),
            |index| device_display_name(Some(index), uuid),
        )
}

fn write_stats_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_label(snapshot.scheduler.source)),
        attempt.as_deref(),
    )?;
    let mut summary = vec![("stats source", snapshot.source.clone())];
    if let Some(detail) = &snapshot.scheduler.detail {
        summary.push(("scheduler note", detail.clone()));
    }
    if let Some(metrics_dir) = &snapshot.metrics_dir {
        summary.push(("metrics dir", metrics_dir.display().to_string()));
    }
    if let Some(is_resume) = snapshot.is_resume {
        summary.push(("resumed", yes_no(is_resume).to_string()));
    }
    if let Some(resume_dir) = &snapshot.resume_dir {
        summary.push(("resume dir", resume_dir.display().to_string()));
    }
    if let Some(reason) = &snapshot.reason {
        let reason = if snapshot.available {
            reason.clone()
        } else {
            style.warning(reason)
        };
        summary.push(("stats reason", reason));
    }
    write_kv_block(writer, style, 2, &summary)?;
    let sampler_coverage = snapshot
        .sampler
        .as_ref()
        .map(|sampler| collector_coverage_summaries(&sampler.collectors, 1))
        .unwrap_or_default();
    let watchdog_coverage = snapshot
        .watchdog
        .as_ref()
        .map(|watchdog| watchdog.telemetry_coverage.as_slice())
        .unwrap_or_default();
    write_telemetry_coverage_warnings(
        writer,
        style,
        &[sampler_coverage.as_slice(), watchdog_coverage],
    )?;
    write_report_notes(writer, style, &snapshot.notes)?;
    if let Some(watchdog) = &snapshot.watchdog {
        write_watchdog_snapshot(writer, style, watchdog)?;
    }
    if let Some(accounting) = &snapshot.accounting {
        write_accounting_summary(writer, style, accounting)?;
    }
    if let Some(host_facts) = &snapshot.host_facts {
        write_host_facts_summary(writer, style, host_facts)?;
    }
    if let Some(summary) = &snapshot.summary {
        // Building the stats snapshot has already raised each collector's
        // expected node count to the run's, so none is passed here. A
        // snapshot without sampler metadata reads as covering the
        // allocation, as it does in the report.
        let gpu_covers_allocation = sampler_coverage
            .iter()
            .filter(|collector| collector.collector == "gpu")
            .all(|collector| collector.coverage.supports_allocation_conclusions(1));
        write_telemetry_rollup_summary(writer, style, summary, gpu_covers_allocation)?;
    }
    if let Some(phases) = &snapshot.phases {
        write_phase_telemetry_report(writer, style, phases)?;
    }
    if let Some(failure) = &snapshot.first_failure {
        write_section(writer, style, "First failure")?;
        write_kv_block(
            writer,
            style,
            2,
            &[
                ("service", style.danger(&failure.service)),
                ("exit code", failure.exit_code.to_string()),
                (
                    "at",
                    failure
                        .at_unix
                        .map_or_else(|| PLACEHOLDER.to_string(), format_human_timestamp),
                ),
                (
                    "node",
                    failure.node.as_deref().unwrap_or(PLACEHOLDER).to_string(),
                ),
                (
                    "rank",
                    failure.rank.as_deref().unwrap_or(PLACEHOLDER).to_string(),
                ),
            ],
        )?;
    }
    if let Some(sampler) = &snapshot.sampler {
        write_sampler_telemetry(writer, style, sampler)?;
    }
    if !snapshot.available || snapshot.steps.is_empty() {
        return Ok(());
    }
    write_section(writer, style, "Steps")?;
    let show_gpu = snapshot
        .steps
        .iter()
        .any(|step| step.gpu_count.is_some() || step.gpu_util.is_some() || step.gpu_mem.is_some());
    let mut columns = vec![
        Column::new("step"),
        Column::new("ntasks").right(),
        Column::new("ave cpu").right(),
        Column::new("ave rss").right(),
        Column::new("max rss").right(),
    ];
    if show_gpu {
        columns.extend([
            Column::new("gpus").right(),
            Column::new("gpu util").right(),
            Column::new("gpu mem").right(),
        ]);
    }
    columns.extend([
        Column::new("alloc tres").shrink(Shrink::End),
        Column::new("tres usage (ave)").shrink(Shrink::End),
    ]);
    let mut table = Table::new(columns).indent(2);
    for step in &snapshot.steps {
        let mut row = vec![
            Cell::plain(step.step_id.as_str()),
            stats_cell(&step.ntasks),
            stats_cell(&step.ave_cpu),
            stats_cell(&step.ave_rss),
            stats_cell(&step.max_rss),
        ];
        if show_gpu {
            row.extend([
                optional_stats_cell(step.gpu_count.as_deref()),
                optional_stats_cell(step.gpu_util.as_deref()),
                optional_stats_cell(step.gpu_mem.as_deref()),
            ]);
        }
        row.extend([
            stats_cell(&step.alloc_tres),
            stats_cell(&step.tres_usage_in_ave),
        ]);
        table.push_row(row);
    }
    table.write(writer, style)
}

fn write_accounting_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    accounting: &hpc_compose::job::AccountingSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Accounting")?;
    let mut pairs = vec![("source", accounting.source.clone())];
    if !accounting.available {
        pairs.push((
            "reason",
            style.warning(accounting.reason.as_deref().unwrap_or("unavailable")),
        ));
    }
    if let Some(summary) = &accounting.summary {
        let hours =
            |value: Option<f64>| value.map_or_else(|| PLACEHOLDER.to_string(), format_decimal);
        pairs.push(("allocated cpu hours", hours(summary.allocated_cpu_hours)));
        pairs.push(("total cpu hours", hours(summary.total_cpu_hours)));
        pairs.push(("allocated gpu hours", hours(summary.allocated_gpu_hours)));
        pairs.push((
            "allocated memory",
            summary.allocated_memory_byte_seconds.map_or_else(
                || PLACEHOLDER.to_string(),
                |byte_seconds| {
                    format!(
                        "{} GiB-hours  {}",
                        format_decimal(byte_seconds / crate::memory::GIB as f64 / 3_600.0),
                        style.muted(&format!("({} basis)", summary.memory_basis))
                    )
                },
            ),
        ));
        pairs.push((
            "max rss",
            summary
                .max_rss_bytes
                .map_or_else(|| PLACEHOLDER.to_string(), format_binary_bytes),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)
}

fn write_host_facts_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    host: &hpc_compose::job::HostFacts,
) -> io::Result<()> {
    write_section(writer, style, "Host facts")?;
    let mut pairs = Vec::new();
    if let Some(runtime) = host.runtime_backend.as_deref() {
        let ver = host
            .runtime_version
            .as_deref()
            .map(|v| format!(" ({v})"))
            .unwrap_or_default();
        pairs.push(("runtime", format!("{runtime}{ver}")));
    }
    if let Some(kernel) = host.kernel.as_deref() {
        let arch = host
            .arch
            .as_deref()
            .map(|a| format!(" ({a})"))
            .unwrap_or_default();
        pairs.push(("kernel", format!("{kernel}{arch}")));
    } else if let Some(arch) = host.arch.as_deref() {
        pairs.push(("arch", arch.to_string()));
    }
    if let Some(slurm) = host.slurm_version.as_deref() {
        pairs.push(("slurm", slurm.to_string()));
    }
    if let Some(nodelist) = host.nodelist.as_deref() {
        let count = host
            .node_count
            .map(|n| format!(" ({n} node(s))"))
            .unwrap_or_default();
        pairs.push(("nodes", format!("{nodelist}{count}")));
    } else if let Some(count) = host.node_count {
        pairs.push(("nodes", count.to_string()));
    }
    if let Some(primary) = host.primary_node.as_deref() {
        pairs.push(("primary node", primary.to_string()));
    }
    if !host.gpus.is_empty() {
        let gpu_desc = host
            .gpus
            .iter()
            .map(|gpu| {
                let name = gpu.name.as_deref().unwrap_or("GPU");
                let mut meta = Vec::new();
                if let Some(vendor) = gpu.vendor.as_deref() {
                    meta.push(vendor.to_string());
                }
                if let Some(mib) = gpu.memory_total_mib {
                    meta.push(format!("{mib} MiB"));
                }
                if let Some(driver) = gpu.driver_version.as_deref() {
                    meta.push(format!("driver {driver}"));
                }
                if let Some(mig) = gpu
                    .mig_mode
                    .as_deref()
                    .filter(|m| m.eq_ignore_ascii_case("enabled"))
                {
                    meta.push(format!("MIG {mig}"));
                }
                if meta.is_empty() {
                    name.to_string()
                } else {
                    format!("{name} ({})", meta.join(", "))
                }
            })
            .collect::<Vec<_>>()
            .join(", ");
        pairs.push(("gpus", format!("{} ({gpu_desc})", host.gpus.len())));
    }
    if pairs.is_empty() {
        return write_empty_state(writer, style, 2, "no host facts recorded");
    }
    write_kv_block(writer, style, 2, &pairs)
}

/// A duration recorded in fractional seconds, printed through the shared
/// duration formatter after rounding to whole seconds.
fn format_seconds_human(seconds: f64) -> String {
    if !seconds.is_finite() {
        return PLACEHOLDER.to_string();
    }
    format_duration_human(seconds.max(0.0).round() as u64)
}

/// States an allocation-wide total by its evidence class, the way the tiles
/// of the report do: the value itself when the evidence is complete; `≥`
/// and the words "lower bound" when stretches without telemetry are left
/// out; and no total at all when the allocation was never observed as a
/// whole, in which case the line says what the observed GPUs showed
/// (`observed_verb` joins "the observed GPUs" and the value).
fn total_by_evidence(
    style: &StyleContext,
    class: AllocationEvidence,
    value: &str,
    detail: &str,
    observed_verb: &str,
    telemetry_uptime: Option<&str>,
) -> String {
    let parenthesized = |parts: &[&str]| {
        let parts: Vec<&str> = parts
            .iter()
            .copied()
            .filter(|part| !part.is_empty())
            .collect();
        if parts.is_empty() {
            String::new()
        } else {
            format!(" ({})", parts.join("; "))
        }
    };
    match class {
        AllocationEvidence::Complete => format!("{value}{}", parenthesized(&[detail])),
        AllocationEvidence::LowerBound => {
            let at_least = if style.unicode() { "≥" } else { ">=" };
            let reason = telemetry_uptime.map_or_else(
                || "lower bound, gaps excluded".to_string(),
                |uptime| format!("lower bound, telemetry uptime {uptime}"),
            );
            format!("{at_least} {value}{}", parenthesized(&[&reason, detail]))
        }
        AllocationEvidence::PartialNodeScope => {
            let observed = format!("the observed GPUs {observed_verb} {value}");
            format!(
                "not stated{}",
                parenthesized(&["allocation only partly observed", &observed, detail])
            )
        }
    }
}

fn write_telemetry_rollup_summary(
    writer: &mut impl Write,
    style: &StyleContext,
    summary: &hpc_compose::job::RunTelemetrySummary,
    gpu_covers_allocation: bool,
) -> io::Result<()> {
    write_section(writer, style, "Summary")?;
    let mut pairs = Vec::new();
    if let Some(queue_wait) = summary.queue_wait_seconds {
        pairs.push(("queue wait", format_duration_human(queue_wait)));
    }
    if let Some(ttr) = summary.time_to_ready_seconds {
        pairs.push(("time to ready", format_duration_human(ttr)));
    }
    if let Some(wall) = summary.wall_seconds {
        pairs.push(("wall time", format_duration_human(wall)));
    }
    if let Some(scope) = summary.attempt_scope.as_deref() {
        pairs.push(("attempt scope", scope.to_string()));
    }
    let telemetry_uptime = summary.coverage_ratio.map(|ratio| {
        format!(
            "{:.1}%",
            hpc_compose::job::format_uptime_pct_floor(ratio * 100.0, summary.uncovered_seconds)
        )
    });
    let observed = format!(
        "{} observed, {} not observed",
        format_seconds_human(summary.observed_seconds),
        format_seconds_human(summary.uncovered_seconds)
    );
    pairs.push((
        "telemetry uptime",
        match &telemetry_uptime {
            Some(uptime) => format!("{uptime} ({observed})"),
            None => observed,
        },
    ));
    if let Some(tail) = summary.unobserved_tail_seconds.filter(|&s| s > 0) {
        pairs.push((
            "unobserved tail",
            format!("{} (after sampler stop)", format_duration_human(tail)),
        ));
    }
    if summary.skipped_jsonl_lines > 0 {
        pairs.push((
            "jsonl rows",
            format!(
                "{} parsed, {} malformed skipped",
                summary.parsed_jsonl_lines, summary.skipped_jsonl_lines
            ),
        ));
    }
    let format_util = |u: &hpc_compose::job::UtilizationSummary| {
        let pct = |v: Option<f64>| {
            v.map_or_else(|| PLACEHOLDER.to_string(), |value| format!("{value:.1}%"))
        };
        format!(
            "min {}  mean {}  p95 {}  max {} ({} samples)",
            pct(u.min),
            pct(u.mean),
            pct(u.p95),
            pct(u.max),
            u.sample_count
        )
    };
    if let Some(cpu) = &summary.cpu_util_pct {
        pairs.push(("cpu util", format_util(cpu)));
    }
    if let Some(gpu) = &summary.gpu_util_pct {
        pairs.push(("gpu util", format_util(gpu)));
    }
    if let Some(peak_mem) = summary.peak_gpu_memory_mib {
        pairs.push(("peak gpu mem", format!("{peak_mem} MiB")));
    }
    let (energy_evidence, idle_evidence) =
        allocation_totals_evidence(Some(summary), gpu_covers_allocation);
    if let Some(idle_s) = summary.idle_gpu_seconds {
        let basis = summary
            .idle_gpu_basis
            .as_deref()
            .map(|b| format!(", {b}"))
            .unwrap_or_default();
        pairs.push((
            "idle gpu",
            total_by_evidence(
                style,
                idle_evidence,
                &format_gpu_time(idle_s),
                &format!("<= {:.1}%{basis}", summary.idle_gpu_threshold_pct),
                "were idle for",
                telemetry_uptime.as_deref(),
            ),
        ));
    }
    if let Some(energy_j) = summary.gpu_energy_joules {
        let detail = [
            summary.gpu_energy_wh.map(|wh| format!("{wh:.4} Wh")),
            summary
                .gpu_power_mean_w
                .map(|watts| format!("mean {watts:.1} W")),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>()
        .join(", ");
        pairs.push((
            "gpu energy",
            total_by_evidence(
                style,
                energy_evidence,
                &format!("{energy_j:.2} J"),
                &detail,
                "used",
                telemetry_uptime.as_deref(),
            ),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)
}

fn write_phase_telemetry_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &hpc_compose::job::PhaseTelemetryReport,
) -> io::Result<()> {
    write_section(
        writer,
        style,
        &format!(
            "Phases ({}, sampler {})",
            report.source.as_str(),
            format_duration_human(report.sampler_interval_seconds)
        ),
    )?;
    let mut table = Table::new(vec![
        Column::new("phase"),
        Column::new("track"),
        Column::new("dur").right(),
        Column::new("telemetry uptime").right(),
        Column::new("gpu mean").right(),
        Column::new("idle (decl/undecl)").right(),
        Column::new("energy Wh").right(),
        Column::new("flags"),
    ])
    .indent(2);

    for row in &report.phases {
        let name = if row.iteration_count > 1 {
            format!("{} ×{}", row.name, row.iteration_count)
        } else {
            row.name.clone()
        };
        let dur = format_seconds_human(row.duration_seconds);
        let telemetry_uptime = if row.unobserved {
            "unobserved".to_string()
        } else {
            row.coverage_ratio.map_or_else(
                || PLACEHOLDER.to_string(),
                |r| {
                    format!(
                        "{}%",
                        hpc_compose::job::format_uptime_pct_floor(r * 100.0, row.uncovered_seconds)
                    )
                },
            )
        };
        let gpu_mean = row
            .gpu_util_pct
            .as_ref()
            .and_then(|u| u.mean)
            .map_or_else(|| PLACEHOLDER.to_string(), |v| format!("{v:.1}%"));
        let idle = match (
            row.declared_idle_gpu_seconds,
            row.undeclared_idle_gpu_seconds,
        ) {
            (Some(d), Some(u)) => format!("{} / {}", format_gpu_time(d), format_gpu_time(u)),
            _ => PLACEHOLDER.to_string(),
        };
        let energy = if row.sub_interval {
            format!(
                "— (<{})",
                format_duration_human(report.sampler_interval_seconds)
            )
        } else {
            row.gpu_energy_wh
                .map_or_else(|| PLACEHOLDER.to_string(), |w| format!("{w:.4}"))
        };
        let mut flags = Vec::new();
        if row.active {
            flags.push("active");
        }
        if row.overrun {
            flags.push("overrun");
        }
        if row.too_short {
            flags.push("too_short");
        }
        if row.degraded_coverage && !row.unobserved {
            flags.push("partial_telemetry");
        }
        if row.sub_interval {
            flags.push("sub_interval");
        }
        table.push_row(vec![
            Cell::plain(name),
            Cell::muted(row.track.as_str()),
            Cell::plain(dur),
            if row.degraded_coverage || row.unobserved {
                Cell::warning(telemetry_uptime)
            } else {
                Cell::plain(telemetry_uptime)
            },
            Cell::plain(gpu_mean),
            Cell::plain(idle),
            Cell::plain(energy),
            if row.overrun || row.too_short {
                Cell::warning(flags.join(","))
            } else if flags.is_empty() {
                Cell::muted("—")
            } else {
                Cell::muted(flags.join(","))
            },
        ]);
    }
    table.write(writer, style)?;

    let c = &report.conservation;
    let mut cons_parts = vec![format!(
        "conservation: {}",
        if c.conserved_within_tolerance {
            "ok"
        } else {
            "residual"
        }
    )];
    if let Some(wh) = c.gpu_energy_wh_total {
        cons_parts.push(format!("total_wh={wh:.4}"));
    }
    if let Some(withheld) = c.withheld_sub_interval_gpu_energy_wh {
        cons_parts.push(format!("withheld_sub_interval_wh={withheld:.4}"));
    }
    if let Some(res) = c.partial_coverage_residual_gpu_energy_wh
        && res.abs() > 1e-6
    {
        cons_parts.push(format!("partial_telemetry_residual_wh={res:.4}"));
    }
    if c.unattributed_duration_seconds > 0.0 {
        cons_parts.push(format!(
            "unattributed={}",
            format_seconds_human(c.unattributed_duration_seconds)
        ));
    }
    writeln!(writer, "  {}", style.muted(&cons_parts.join("  ")))
}

fn write_sampler_telemetry(
    writer: &mut impl Write,
    style: &StyleContext,
    sampler: &hpc_compose::job::SamplerSnapshot,
) -> io::Result<()> {
    let enabled: Vec<_> = sampler
        .collectors
        .iter()
        .filter(|collector| collector.enabled)
        .collect();
    if enabled.is_empty() && sampler.gpu.is_none() && sampler.cpu.is_none() {
        return Ok(());
    }
    write_section(writer, style, "Telemetry")?;
    if !enabled.is_empty() {
        let mut collectors = Table::new(vec![
            Column::new("collector"),
            Column::new("state"),
            Column::new("last sample"),
            // How many of the expected nodes reported, not telemetry uptime.
            Column::new("node coverage"),
        ])
        .indent(2);
        for collector in enabled {
            collectors.push_row(vec![
                Cell::plain(collector.name.as_str()),
                if collector.available {
                    Cell::success("available")
                } else {
                    Cell::warning("unavailable")
                },
                collector
                    .last_sampled_at
                    .as_deref()
                    .map_or_else(|| Cell::muted("never"), Cell::plain),
                collector
                    .coverage
                    .as_ref()
                    .map_or_else(Cell::placeholder, |coverage| {
                        let text = format!(
                            "{} {}/{}{}",
                            coverage.scope.as_str(),
                            coverage.observed_nodes,
                            coverage.expected_nodes,
                            if coverage.degraded { " degraded" } else { "" }
                        );
                        if coverage.degraded {
                            Cell::warning(text)
                        } else {
                            Cell::plain(text)
                        }
                    }),
            ]);
        }
        collectors.write(writer, style)?;
    }
    if let Some(gpu) = &sampler.gpu {
        writeln!(writer)?;
        writeln!(
            writer,
            "  {} {}",
            style.heading("GPU snapshot"),
            style.muted(&gpu.sampled_at)
        )?;
        let mut nodes = Table::new(vec![
            Column::new("node"),
            Column::new("gpus").right(),
            Column::new("avg util").right(),
            Column::new("memory").right(),
        ])
        .indent(2);
        for node in &gpu.nodes {
            nodes.push_row(vec![
                optional_stats_cell(node.node.as_deref()),
                Cell::plain(node.gpu_count.to_string()),
                Cell::optional(node.avg_utilization_gpu.map(|value| format!("{value:.1}%"))),
                Cell::plain(format!(
                    "{} / {} MiB",
                    value_or_placeholder(node.memory_used_mib),
                    value_or_placeholder(node.memory_total_mib)
                )),
            ]);
        }
        if !nodes.is_empty() {
            nodes.write(writer, style)?;
        }
        if !gpu.gpus.is_empty() {
            writeln!(writer)?;
            let mut devices = Table::new(vec![
                Column::new("gpu"),
                Column::new("node"),
                Column::new("name").shrink(Shrink::End),
                Column::new("service"),
                Column::new("util %").right(),
                Column::new("mem util %").right(),
                Column::new("memory").right(),
                Column::new("temp C").right(),
                Column::new("power (W)").right(),
            ])
            .indent(2);
            for device in &gpu.gpus {
                devices.push_row(vec![
                    optional_stats_cell(device.index.as_deref()),
                    optional_stats_cell(device.node.as_deref()),
                    optional_stats_cell(device.name.as_deref()),
                    optional_stats_cell(device.service.as_deref()),
                    optional_stats_cell(device.utilization_gpu.as_deref()),
                    optional_stats_cell(device.utilization_memory.as_deref()),
                    Cell::plain(format!(
                        "{} / {} MiB",
                        device.memory_used_mib.as_deref().unwrap_or(PLACEHOLDER),
                        device.memory_total_mib.as_deref().unwrap_or(PLACEHOLDER)
                    )),
                    optional_stats_cell(device.temperature_c.as_deref()),
                    Cell::plain(format!(
                        "{} / {}",
                        device.power_draw_w.as_deref().unwrap_or(PLACEHOLDER),
                        device.power_limit_w.as_deref().unwrap_or(PLACEHOLDER)
                    )),
                ]);
            }
            devices.write(writer, style)?;
        }
        if !gpu.processes.is_empty() {
            writeln!(writer)?;
            let mut processes = Table::new(vec![
                Column::new("pid").right(),
                Column::new("process").shrink(Shrink::End),
                Column::new("service"),
                Column::new("gpu").shrink(Shrink::Middle),
                Column::new("memory").right(),
            ])
            .indent(2);
            for process in &gpu.processes {
                processes.push_row(vec![
                    optional_stats_cell(process.pid.as_deref()),
                    optional_stats_cell(process.process_name.as_deref()),
                    optional_stats_cell(process.service.as_deref()),
                    stats_cell(&process_gpu_name(process, &gpu.gpus)),
                    Cell::optional(
                        process
                            .used_memory_mib
                            .as_deref()
                            .filter(|value| !value.is_empty())
                            .map(|value| format!("{value} MiB")),
                    ),
                ]);
            }
            processes.write(writer, style)?;
        }
    }
    if let Some(cpu) = &sampler.cpu {
        writeln!(writer)?;
        writeln!(
            writer,
            "  {} {}",
            style.heading("CPU snapshot"),
            style.muted(&cpu.sampled_at)
        )?;
        let mut nodes = Table::new(vec![
            Column::new("node"),
            Column::new("util").right(),
            Column::new("cores").right(),
            Column::new("load 1m").right(),
        ])
        .indent(2);
        for node in &cpu.nodes {
            nodes.push_row(vec![
                optional_stats_cell(node.node.as_deref()),
                Cell::optional(node.cpu_util_pct.map(|value| format!("{value:.1}%"))),
                Cell::optional(node.core_count.map(|value| value.to_string())),
                Cell::optional(node.loadavg_1m.map(format_decimal)),
            ]);
        }
        if !nodes.is_empty() {
            nodes.write(writer, style)?;
        }
        if cpu.summary.node_count > 1 {
            let percent = |value: Option<f64>| {
                value.map_or_else(|| PLACEHOLDER.to_string(), |value| format!("{value:.1}%"))
            };
            writeln!(
                writer,
                "  {}",
                style.muted(&format!(
                    "{} nodes  mean util {}  max util {}  {} cores",
                    cpu.summary.node_count,
                    percent(cpu.summary.mean_util_pct),
                    percent(cpu.summary.max_util_pct),
                    value_or_placeholder(cpu.summary.total_core_count),
                ))
            )?;
        }
    }
    Ok(())
}

pub(crate) fn write_stats_snapshot_csv(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    if snapshot.accounting.is_some() {
        return write_accounting_snapshot_csv(writer, snapshot);
    }
    if let Some(phases) = &snapshot.phases {
        return write_phase_telemetry_csv(writer, &snapshot.job_id, phases);
    }
    writeln!(
        writer,
        "job_id,scheduler_state,scheduler_source,stats_source,step_id,ntasks,ave_cpu,ave_rss,max_rss,alloc_tres,tres_usage_in_ave,gpu_count,gpu_util,gpu_mem,alloc_tres_map,usage_tres_in_ave_map"
    )?;
    for step in &snapshot.steps {
        writeln!(
            writer,
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            csv_field(&snapshot.job_id),
            csv_field(&snapshot.scheduler.state),
            csv_field(scheduler_source_label(snapshot.scheduler.source)),
            csv_field(&snapshot.source),
            csv_field(&step.step_id),
            csv_field(&step.ntasks),
            csv_field(&step.ave_cpu),
            csv_field(&step.ave_rss),
            csv_field(&step.max_rss),
            csv_field(&step.alloc_tres),
            csv_field(&step.tres_usage_in_ave),
            csv_field(step.gpu_count.as_deref().unwrap_or("")),
            csv_field(step.gpu_util.as_deref().unwrap_or("")),
            csv_field(step.gpu_mem.as_deref().unwrap_or("")),
            csv_field(&format_tres_map(&step.alloc_tres_map)),
            csv_field(&format_tres_map(&step.usage_tres_in_ave_map)),
        )?;
    }
    Ok(())
}

fn write_phase_telemetry_csv(
    writer: &mut impl Write,
    job_id: &str,
    report: &hpc_compose::job::PhaseTelemetryReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "job_id,phase,track,kind,iterations,duration_seconds,observed_seconds,uncovered_seconds,coverage_ratio,gpu_util_mean_pct,gpu_util_p95_pct,cpu_util_mean_pct,peak_gpu_memory_mib,idle_gpu_seconds,declared_idle_gpu_seconds,undeclared_idle_gpu_seconds,gpu_energy_wh,gpu_power_mean_w,sub_interval,overrun,too_short"
    )?;
    let opt_f = |v: Option<f64>, prec: usize| v.map(|x| format!("{x:.prec$}")).unwrap_or_default();
    for row in &report.phases {
        writeln!(
            writer,
            "{},{},{},{},{},{:.2},{:.2},{:.2},{},{},{},{},{},{},{},{},{},{},{},{},{}",
            csv_field(job_id),
            csv_field(&row.name),
            csv_field(&row.track),
            csv_field(&row.kind),
            row.iteration_count,
            row.duration_seconds,
            row.observed_seconds,
            row.uncovered_seconds,
            csv_field(
                &row.coverage_ratio
                    .map(hpc_compose::job::format_coverage_ratio)
                    .unwrap_or_default()
            ),
            csv_field(&opt_f(row.gpu_util_pct.as_ref().and_then(|u| u.mean), 2)),
            csv_field(&opt_f(row.gpu_util_pct.as_ref().and_then(|u| u.p95), 2)),
            csv_field(&opt_f(row.cpu_util_pct.as_ref().and_then(|u| u.mean), 2)),
            csv_field(
                &row.peak_gpu_memory_mib
                    .map(|v| v.to_string())
                    .unwrap_or_default()
            ),
            csv_field(&opt_f(row.idle_gpu_seconds, 2)),
            csv_field(&opt_f(row.declared_idle_gpu_seconds, 2)),
            csv_field(&opt_f(row.undeclared_idle_gpu_seconds, 2)),
            csv_field(&opt_f(row.gpu_energy_wh, 4)),
            csv_field(&opt_f(row.gpu_power_mean_w, 2)),
            row.sub_interval,
            row.overrun,
            row.too_short,
        )?;
    }
    Ok(())
}

pub(crate) fn write_stats_snapshot_jsonl(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    write_jsonl_record(
        writer,
        &serde_json::json!({
            "record_type": "summary",
            "job_id": snapshot.job_id,
            "scheduler_state": snapshot.scheduler.state,
            "scheduler_source": scheduler_source_label(snapshot.scheduler.source),
            "stats_source": snapshot.source,
            "available": snapshot.available,
            "reason": snapshot.reason,
            "metrics_dir": snapshot.metrics_dir,
            "attempt": snapshot.attempt,
            "is_resume": snapshot.is_resume,
            "resume_dir": snapshot.resume_dir,
            "first_failure": snapshot.first_failure,
            "accounting": snapshot.accounting,
        }),
    )?;
    if let Some(accounting) = &snapshot.accounting {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "accounting_summary",
                "job_id": snapshot.job_id,
                "available": accounting.available,
                "reason": accounting.reason,
                "source": accounting.source,
                "summary": accounting.summary,
            }),
        )?;
        for row in &accounting.rows {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "accounting_row",
                    "job_id": snapshot.job_id,
                    "row": row,
                }),
            )?;
        }
    }
    if let Some(host_facts) = &snapshot.host_facts {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "host_facts",
                "job_id": snapshot.job_id,
                "host_facts": host_facts,
            }),
        )?;
    }
    if let Some(summary) = &snapshot.summary {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "telemetry_summary",
                "job_id": snapshot.job_id,
                "summary": summary,
            }),
        )?;
    }
    if let Some(phases) = &snapshot.phases {
        for row in &phases.phases {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "phase",
                    "job_id": snapshot.job_id,
                    "phase": row,
                }),
            )?;
        }
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "phase_conservation",
                "job_id": snapshot.job_id,
                "source": phases.source,
                "sampler_interval_seconds": phases.sampler_interval_seconds,
                "conservation": phases.conservation,
            }),
        )?;
    }
    for note in &snapshot.notes {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "note",
                "job_id": snapshot.job_id,
                "message": note,
            }),
        )?;
    }
    if let Some(watchdog) = &snapshot.watchdog {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "watchdog",
                "job_id": snapshot.job_id,
                "watchdog": watchdog,
            }),
        )?;
        for observation in &watchdog.observations {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "watchdog_observation",
                    "job_id": snapshot.job_id,
                    "observation": observation,
                }),
            )?;
        }
    }
    if let Some(sampler) = &snapshot.sampler {
        for collector in &sampler.collectors {
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "collector",
                    "job_id": snapshot.job_id,
                    "name": collector.name,
                    "enabled": collector.enabled,
                    "available": collector.available,
                    "note": collector.note,
                    "last_sampled_at": collector.last_sampled_at,
                    "coverage": collector.coverage,
                }),
            )?;
        }
        if let Some(gpu) = &sampler.gpu {
            for device in &gpu.gpus {
                write_jsonl_record(
                    writer,
                    &serde_json::json!({
                        "record_type": "gpu_device",
                        "job_id": snapshot.job_id,
                        "sampled_at": gpu.sampled_at,
                        "device": device,
                    }),
                )?;
            }
            for process in &gpu.processes {
                write_jsonl_record(
                    writer,
                    &serde_json::json!({
                        "record_type": "gpu_process",
                        "job_id": snapshot.job_id,
                        "sampled_at": gpu.sampled_at,
                        "process": process,
                    }),
                )?;
            }
        }
        if let Some(cpu) = &sampler.cpu {
            for node in &cpu.nodes {
                write_jsonl_record(
                    writer,
                    &serde_json::json!({
                        "record_type": "cpu_node",
                        "job_id": snapshot.job_id,
                        "sampled_at": cpu.sampled_at,
                        "node": node,
                    }),
                )?;
            }
            write_jsonl_record(
                writer,
                &serde_json::json!({
                    "record_type": "cpu_summary",
                    "job_id": snapshot.job_id,
                    "sampled_at": cpu.sampled_at,
                    "summary": cpu.summary,
                }),
            )?;
        }
    }
    for step in &snapshot.steps {
        write_jsonl_record(
            writer,
            &serde_json::json!({
                "record_type": "step",
                "job_id": snapshot.job_id,
                "scheduler_state": snapshot.scheduler.state,
                "scheduler_source": scheduler_source_label(snapshot.scheduler.source),
                "stats_source": snapshot.source,
                "step": step,
            }),
        )?;
    }
    Ok(())
}

fn write_accounting_snapshot_csv(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    writeln!(
        writer,
        "job_id,accounting_available,accounting_reason,allocated_cpu_hours,total_cpu_hours,allocated_gpu_hours,allocated_memory_byte_seconds,memory_basis,max_rss_bytes"
    )?;
    let accounting = snapshot.accounting.as_ref();
    let summary = accounting.and_then(|accounting| accounting.summary.as_ref());
    writeln!(
        writer,
        "{},{},{},{},{},{},{},{},{}",
        csv_field(&snapshot.job_id),
        csv_field(if accounting.is_some_and(|item| item.available) {
            "true"
        } else {
            "false"
        }),
        csv_field(
            accounting
                .and_then(|item| item.reason.as_deref())
                .unwrap_or("")
        ),
        csv_field(
            &format_optional_f64(summary.and_then(|summary| summary.allocated_cpu_hours))
                .unwrap_or_default()
        ),
        csv_field(
            &format_optional_f64(summary.and_then(|summary| summary.total_cpu_hours))
                .unwrap_or_default()
        ),
        csv_field(
            &format_optional_f64(summary.and_then(|summary| summary.allocated_gpu_hours))
                .unwrap_or_default()
        ),
        csv_field(
            &format_optional_f64(
                summary.and_then(|summary| { summary.allocated_memory_byte_seconds })
            )
            .unwrap_or_default()
        ),
        csv_field(
            summary
                .map(|summary| summary.memory_basis.as_str())
                .unwrap_or("")
        ),
        csv_field(
            &summary
                .and_then(|summary| summary.max_rss_bytes)
                .map(|value| value.to_string())
                .unwrap_or_default()
        ),
    )
}

fn write_jsonl_record(writer: &mut impl Write, value: &serde_json::Value) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, value).map_err(io::Error::other)?;
    writeln!(writer)
}

pub(crate) fn csv_field(value: &str) -> String {
    let escaped = value.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

fn format_tres_map(values: &std::collections::BTreeMap<String, String>) -> String {
    values
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect::<Vec<_>>()
        .join(";")
}

fn write_artifact_export_report(
    writer: &mut impl Write,
    report: &ArtifactExportReport,
) -> io::Result<()> {
    writeln!(
        writer,
        "{}",
        term::styled_label("job id", &report.record.job_id)
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("manifest", &report.manifest_path.display().to_string())
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("payload dir", &report.payload_dir.display().to_string())
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("export dir", &report.export_dir.display().to_string())
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("collect policy", &report.manifest.collect_policy)
    )?;
    writeln!(
        writer,
        "{}",
        term::styled_label("job outcome", &report.manifest.job_outcome)
    )?;
    if let Some(attempt) = report.manifest.attempt {
        writeln!(writer, "attempt: {attempt}")?;
    }
    if let Some(is_resume) = report.manifest.is_resume {
        writeln!(writer, "is resume: {}", yes_no(is_resume))?;
    }
    if let Some(resume_dir) = &report.manifest.resume_dir {
        writeln!(writer, "resume dir: {}", resume_dir.display())?;
    }
    writeln!(
        writer,
        "declared patterns: {}",
        report.manifest.declared_source_patterns.len()
    )?;
    writeln!(
        writer,
        "matched source paths: {}",
        report.manifest.matched_source_paths.len()
    )?;
    writeln!(
        writer,
        "selected bundles: {}",
        report.selected_bundles.join(",")
    )?;
    writeln!(writer, "bundle reports: {}", report.bundles.len())?;
    writeln!(writer, "exported paths: {}", report.exported_paths.len())?;
    for warning in &report.warnings {
        writeln!(writer, "warning: {warning}")?;
    }
    for bundle in &report.bundles {
        writeln!(
            writer,
            "bundle '{}': exported={} provenance={} checksum={}{}",
            bundle.name,
            bundle.exported_paths.len(),
            bundle.provenance_path.display(),
            bundle.checksum_path.display(),
            match &bundle.tarball_path {
                Some(path) => format!(" tarball={}", path.display()),
                None => String::new(),
            }
        )?;
        for warning in &bundle.warnings {
            writeln!(writer, "bundle warning '{}': {warning}", bundle.name)?;
        }
    }
    for path in &report.exported_paths {
        writeln!(writer, "exported: {}", path.display())?;
    }
    Ok(())
}

fn write_plan_inspect_tree(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &Plan,
    inspection: &PlanInspection,
) -> io::Result<()> {
    let services: Vec<&hpc_compose::planner::PlannedService> =
        plan.ordered_services.iter().collect();
    let name_to_index: std::collections::HashMap<&str, usize> = services
        .iter()
        .enumerate()
        .map(|(i, s)| (s.name.as_str(), i))
        .collect();

    let mut children: Vec<Vec<usize>> = vec![Vec::new(); services.len()];
    let mut has_parent = vec![false; services.len()];
    for (idx, svc) in services.iter().enumerate() {
        for dep in &svc.depends_on {
            if let Some(&dep_idx) = name_to_index.get(dep.name.as_str()) {
                children[dep_idx].push(idx);
                has_parent[idx] = true;
            }
        }
    }

    let roots: Vec<usize> = (0..services.len()).filter(|&i| !has_parent[i]).collect();

    for (root_i, &root_idx) in roots.iter().enumerate() {
        let is_last_root = root_i == roots.len() - 1;
        write_tree_node(
            writer,
            style,
            root_idx,
            &services,
            &children,
            inspection,
            "",
            is_last_root,
        )?;
        if !is_last_root {
            writeln!(writer)?;
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_tree_node(
    writer: &mut impl Write,
    style: &StyleContext,
    idx: usize,
    services: &[&hpc_compose::planner::PlannedService],
    children: &[Vec<usize>],
    inspection: &PlanInspection,
    prefix: &str,
    is_last: bool,
) -> io::Result<()> {
    // Connectors are four columns wide in both glyph sets ("├── " / "|-- ")
    // so nested levels line up identically under UTF-8 and ASCII.
    let branch = format!("{}{} ", style.glyph_tree_branch(), style.glyph_rule());
    let last = format!("{}{} ", style.glyph_tree_last(), style.glyph_rule());
    let connector = if is_last { &last } else { &branch };
    let svc = services[idx];
    let state = inspection.reuse.get(&svc.name).copied();

    let state_colored = match state {
        Some(expectation @ (ReuseExpectation::CacheHit | ReuseExpectation::LocalImagePresent)) => {
            style.success(expectation.label())
        }
        Some(
            expectation @ (ReuseExpectation::RebuildOnPrepare
            | ReuseExpectation::CacheMiss
            | ReuseExpectation::LocalImageMissing),
        ) => style.warning(expectation.label()),
        Some(expectation) => expectation.label().to_string(),
        None => "unknown".to_string(),
    };

    if prefix.is_empty() {
        writeln!(writer, "{} {}", style.heading(&svc.name), state_colored)?;
    } else {
        writeln!(
            writer,
            "{}{}{} {}",
            prefix,
            style.muted(connector),
            style.heading(&svc.name),
            state_colored,
        )?;
    }

    let child_prefix = if prefix.is_empty() {
        "    ".to_string()
    } else if is_last {
        format!("{prefix}    ")
    } else {
        format!("{prefix}{}   ", style.muted(style.glyph_tree_pipe()))
    };

    let deps: Vec<String> = svc
        .depends_on
        .iter()
        .map(|d| {
            format!(
                "{} [{}]",
                d.name.as_str(),
                style.muted(d.condition.as_str())
            )
        })
        .collect();

    let mut details = Vec::new();
    if !deps.is_empty() {
        details.push(format!("depends_on: {}", deps.join(", ")));
    }
    if let Some(ref readiness) = svc.readiness {
        details.push(format!(
            "readiness: {}",
            readiness_description(Some(readiness))
        ));
    }
    if !svc.volumes.is_empty() {
        details.push(format!("mounts: {}", svc.volumes.len()));
    }

    let detail_count = details.len() + children[idx].len();
    for (di, detail) in details.iter().enumerate() {
        let detail_connector = if di == detail_count - 1 {
            &last
        } else {
            &branch
        };
        writeln!(
            writer,
            "{}{}{}",
            child_prefix,
            style.muted(detail_connector),
            detail
        )?;
    }

    for (ci, &child_idx) in children[idx].iter().enumerate() {
        let child_is_last = ci == children[idx].len() - 1;
        write_tree_node(
            writer,
            style,
            child_idx,
            services,
            children,
            inspection,
            &child_prefix,
            child_is_last,
        )?;
    }

    Ok(())
}

pub(crate) fn print_plan_inspect_tree(plan: &Plan, inspection: &PlanInspection) -> Result<()> {
    let mut writer = io::stdout();
    write_plan_inspect_tree(&mut writer, &StyleContext::stdout(), plan, inspection)
        .context("failed to write tree output")
}

pub(crate) fn build_dependency_graph(plan: &Plan) -> DependencyGraphOutput {
    let mut incoming = std::collections::BTreeMap::<String, usize>::new();
    let mut outgoing = std::collections::BTreeMap::<String, usize>::new();
    let mut nodes = Vec::with_capacity(plan.ordered_services.len());
    let mut edges = Vec::new();

    for planned in &plan.ordered_services {
        let readiness = readiness_description(planned.readiness.as_ref());
        let readiness_type = planned
            .readiness
            .as_ref()
            .map(readiness_type)
            .unwrap_or("none")
            .to_string();
        incoming.entry(planned.name.clone()).or_insert(0);
        outgoing.entry(planned.name.clone()).or_insert(0);
        nodes.push(DependencyGraphNode {
            service: planned.name.clone(),
            readiness,
            readiness_type,
        });
    }

    let node_readiness = nodes
        .iter()
        .map(|node| {
            (
                node.service.as_str(),
                (node.readiness.as_str(), node.readiness_type.as_str()),
            )
        })
        .collect::<std::collections::HashMap<_, _>>();

    for planned in &plan.ordered_services {
        for dependency in &planned.depends_on {
            *incoming.entry(planned.name.clone()).or_insert(0) += 1;
            *outgoing.entry(dependency.name.clone()).or_insert(0) += 1;
            let (readiness, readiness_type) = node_readiness
                .get(dependency.name.as_str())
                .copied()
                .unwrap_or(("none", "none"));
            edges.push(DependencyGraphEdge {
                from: dependency.name.clone(),
                to: planned.name.clone(),
                condition: dependency_condition_label(dependency.condition).to_string(),
                readiness: readiness.to_string(),
                readiness_type: readiness_type.to_string(),
            });
        }
    }

    let roots = nodes
        .iter()
        .filter(|node| incoming.get(&node.service).copied().unwrap_or(0) == 0)
        .map(|node| node.service.clone())
        .collect();
    let leaves = nodes
        .iter()
        .filter(|node| outgoing.get(&node.service).copied().unwrap_or(0) == 0)
        .map(|node| node.service.clone())
        .collect();

    DependencyGraphOutput {
        schema_version: OUTPUT_SCHEMA_VERSION,
        nodes,
        edges,
        roots,
        leaves,
    }
}

pub(crate) fn print_dependency_graph_text(graph: &DependencyGraphOutput) -> io::Result<()> {
    write_dependency_graph_text(&mut io::stdout(), graph)
}

pub(crate) fn print_dependency_graph_dot(graph: &DependencyGraphOutput) -> io::Result<()> {
    write_dependency_graph_dot(&mut io::stdout(), graph)
}

fn write_dependency_graph_text(
    writer: &mut impl Write,
    graph: &DependencyGraphOutput,
) -> io::Result<()> {
    writeln!(writer, "dependency graph:")?;
    writeln!(
        writer,
        "  roots: {}",
        if graph.roots.is_empty() {
            "none".to_string()
        } else {
            graph.roots.join(", ")
        }
    )?;
    writeln!(
        writer,
        "  leaves: {}",
        if graph.leaves.is_empty() {
            "none".to_string()
        } else {
            graph.leaves.join(", ")
        }
    )?;
    writeln!(writer)?;
    writeln!(writer, "services:")?;
    for node in &graph.nodes {
        writeln!(
            writer,
            "  {} readiness={} ({})",
            node.service, node.readiness_type, node.readiness
        )?;
    }
    writeln!(writer)?;
    writeln!(writer, "edges:")?;
    if graph.edges.is_empty() {
        writeln!(writer, "  none")?;
    } else {
        for edge in &graph.edges {
            writeln!(
                writer,
                "  {} -> {} condition={} readiness={} ({})",
                edge.from, edge.to, edge.condition, edge.readiness_type, edge.readiness
            )?;
        }
    }
    Ok(())
}

fn write_dependency_graph_dot(
    writer: &mut impl Write,
    graph: &DependencyGraphOutput,
) -> io::Result<()> {
    writeln!(writer, "digraph hpc_compose_dependencies {{")?;
    writeln!(writer, "  rankdir=LR;")?;
    for node in &graph.nodes {
        writeln!(
            writer,
            "  \"{}\" [label=\"{}\\nreadiness: {}\"];",
            dot_escape(&node.service),
            dot_escape(&node.service),
            dot_escape(&node.readiness_type)
        )?;
    }
    for edge in &graph.edges {
        writeln!(
            writer,
            "  \"{}\" -> \"{}\" [label=\"{} / {}\"];",
            dot_escape(&edge.from),
            dot_escape(&edge.to),
            dot_escape(&edge.condition),
            dot_escape(&edge.readiness_type)
        )?;
    }
    writeln!(writer, "}}")
}

fn dependency_condition_label(condition: DependencyCondition) -> &'static str {
    condition.as_str()
}

fn readiness_type(readiness: &hpc_compose::spec::ReadinessSpec) -> &'static str {
    match readiness {
        hpc_compose::spec::ReadinessSpec::Sleep { .. } => "sleep",
        hpc_compose::spec::ReadinessSpec::Tcp { .. } => "tcp",
        hpc_compose::spec::ReadinessSpec::Log { .. } => "log",
        hpc_compose::spec::ReadinessSpec::Http { .. } => "http",
    }
}

fn dot_escape(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            _ => escaped.push(ch),
        }
    }
    escaped
}

fn write_plan_inspect_verbose(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &Plan,
    inspection: &PlanInspection,
    cluster_profile: Option<&ClusterProfile>,
) -> io::Result<()> {
    write_plan_inspect(writer, style, inspection)?;
    let runtime_plan = &inspection.display;
    write_section(writer, style, "Project")?;
    write_kv_block(
        writer,
        style,
        2,
        &[
            ("compose file", plan.spec_path.display().to_string()),
            ("project dir", plan.project_dir.display().to_string()),
        ],
    )?;

    for (planned, runtime) in plan
        .ordered_services
        .iter()
        .zip(runtime_plan.ordered_services.iter())
    {
        writeln!(writer)?;
        writeln!(
            writer,
            "{} {}",
            style.heading("Service"),
            style.heading(&runtime.name)
        )?;
        let mut pairs = vec![("source image", source_image_display(&runtime.source))];
        if let ImageSource::Remote(_) = &runtime.source {
            let base_path = base_image_path_for_backend(
                &runtime_plan.cache_dir,
                runtime,
                runtime_plan.runtime.backend,
            );
            pairs.push(("base cache artifact", base_path.display().to_string()));
            pairs.push((
                "base cache state",
                base_image_presence(&base_path, runtime)
                    .cache_state_label()
                    .to_string(),
            ));
        }
        pairs.push(("runtime image", runtime.runtime_image.display().to_string()));
        pairs.push((
            "runtime image state",
            inspection.reuse_for(runtime).label().to_string(),
        ));
        pairs.push(("step geometry", format_service_step_geometry(runtime)));
        if let Some(mpi) = &runtime.slurm.mpi {
            pairs.push(("mpi", mpi.mpi_type.as_srun_value().to_string()));
            if let Some(profile) = mpi.profile {
                pairs.push(("mpi profile", profile.as_str().to_string()));
            }
            if let Some(implementation) = mpi.resolved_implementation() {
                pairs.push(("mpi implementation", implementation.as_str().to_string()));
            }
        }
        if let Some(prepare) = &runtime.prepare {
            pairs.push(("prepare commands", prepare.commands.len().to_string()));
        }
        pairs.push(("reuse policy", reuse_policy_label(runtime).to_string()));
        pairs.push((
            "execution form",
            execution_form_label(&runtime.execution).to_string(),
        ));
        pairs.push((
            "resolved argv",
            execution_argv(&runtime.execution, runtime.working_dir.as_deref()).join(" "),
        ));
        pairs.push((
            "working dir",
            runtime
                .working_dir
                .as_deref()
                .unwrap_or("<image default>")
                .to_string(),
        ));
        pairs.push((
            "depends_on",
            if planned.depends_on.is_empty() {
                "0".to_string()
            } else {
                format_dependencies(&planned.depends_on)
            },
        ));
        pairs.push((
            "readiness",
            readiness_description(runtime.readiness.as_ref()),
        ));
        if let Some(reason) = cache_rebuild_reason(runtime, inspection.reuse_for(runtime)) {
            pairs.push(("rebuild reason", reason.label().to_string()));
        }
        write_kv_block(writer, style, 2, &pairs)?;
        for block in [
            format_mount_block(runtime),
            format_environment_block(runtime, cluster_profile),
            format_command_block(
                "effective srun args",
                &display_srun_command_for_backend(runtime, runtime_plan.runtime.backend),
            ),
        ] {
            for line in block.lines() {
                writeln!(writer, "  {line}")?;
            }
        }
    }
    Ok(())
}

/// How the cache treats a service's runtime image across submissions.
fn reuse_policy_label(service: &RuntimeService) -> &'static str {
    match (&service.prepare, &service.source) {
        (Some(prepare), _) if prepare.force_rebuild => {
            "rebuild on prepare because prepare.mounts are present"
        }
        (Some(_), _) => "reuse prepared image when the cached artifact is committed",
        (None, ImageSource::LocalSqsh(_)) => "uses local .sqsh directly",
        (None, ImageSource::LocalSif(_)) => "uses local .sif directly",
        (None, ImageSource::Host) => "host runtime",
        (None, ImageSource::Remote(_)) => {
            "reuse imported base image when the cached artifact is committed"
        }
    }
}

fn format_mount_block(runtime: &RuntimeService) -> String {
    let mut mounts = Vec::with_capacity(runtime.volumes.len() + 1);
    mounts.push(format!(
        "${{SLURM_SUBMIT_DIR:-$PWD}}/{}/${{SLURM_JOB_ID}}:{}",
        crate::tracked_paths::METADATA_DIR_NAME,
        crate::tracked_paths::JOB_CONTAINER_DIR
    ));
    mounts.extend(runtime.volumes.iter().cloned());
    format_debug_block("mounts", &mounts)
}

fn format_environment_block(
    runtime: &RuntimeService,
    cluster_profile: Option<&ClusterProfile>,
) -> String {
    let values = runtime
        .environment
        .iter()
        .map(|(name, _)| name.clone())
        .chain(distributed_environment_names_for_service(
            runtime,
            cluster_profile,
        ))
        .chain(parallelism_environment_names_for_service(runtime))
        .collect::<Vec<_>>();
    format_debug_block("environment", &values)
}

fn format_debug_block(label: &str, values: &[String]) -> String {
    if values.is_empty() {
        return format!("{label}: <none>");
    }

    let mut lines = vec![format!("{label}:")];
    for value in values {
        lines.push(format!("  - {value}"));
    }
    lines.join("\n")
}

fn format_command_block(label: &str, argv: &[String]) -> String {
    if argv.is_empty() {
        return format!("{label}: <none>");
    }
    if argv.len() == 1 {
        return format!("{label}: {}", argv[0]);
    }
    let mut lines = vec![format!("  {}", shell_quote_arg(&argv[0]))];
    for arg in &argv[1..] {
        lines.push(format!("    {}", shell_quote_arg(arg)));
    }
    format!("{label}:\n{}", lines.join(" \\\n"))
}

fn shell_quote_arg(value: &str) -> String {
    if value.chars().all(|ch| {
        ch.is_ascii_alphanumeric() || matches!(ch, '/' | '.' | '_' | '-' | ':' | '=' | ',')
    }) {
        value.to_string()
    } else {
        crate::shell_quote::quote_always_with_backslash_apostrophe(value)
    }
}

fn format_allocation_geometry(plan: &RuntimePlan) -> String {
    format!(
        "nodes={} ntasks={} ntasks_per_node={}",
        plan.slurm.allocation_nodes(),
        format_optional_u32(plan.slurm.ntasks),
        format_optional_u32(plan.slurm.ntasks_per_node)
    )
}

fn inspect_time_limit_warnings(plan: &RuntimePlan) -> Vec<String> {
    let allocation_limit = plan
        .slurm
        .time
        .as_deref()
        .and_then(|value| parse_slurm_time_limit(value).ok());
    let service_limits = plan
        .ordered_services
        .iter()
        .filter_map(|service| {
            service
                .slurm
                .time_limit
                .as_deref()
                .and_then(|value| parse_slurm_time_limit(value).ok())
                .map(|seconds| (service.name.as_str(), seconds))
        })
        .collect::<BTreeMap<_, _>>();
    let mut warnings = std::collections::BTreeSet::new();

    for service in &plan.ordered_services {
        let Some(raw_limit) = service.slurm.time_limit.as_deref() else {
            continue;
        };
        let Some(service_limit) = parse_slurm_time_limit(raw_limit).ok() else {
            continue;
        };
        if let Some(allocation_limit) = allocation_limit
            && service_limit > allocation_limit
        {
            warnings.insert(format!(
                "service '{}' advisory time_limit {} exceeds allocation time {}",
                service.name,
                raw_limit,
                plan.slurm.time.as_deref().unwrap_or("unknown"),
            ));
        }
        for dependency in &service.depends_on {
            let Some(dependency_limit) = service_limits.get(dependency.name.as_str()) else {
                continue;
            };
            let Some(dependency_raw) = plan
                .ordered_services
                .iter()
                .find(|candidate| candidate.name == dependency.name)
                .and_then(|candidate| candidate.slurm.time_limit.as_deref())
            else {
                continue;
            };
            if *dependency_limit < service_limit {
                warnings.insert(format!(
                    "dependency '{}' advisory time_limit {} is shorter than dependent service '{}' ({})",
                    dependency.name, dependency_raw, service.name, raw_limit
                ));
            }
        }
    }

    if let Some(distributed) = plan
        .ordered_services
        .iter()
        .find(|service| service.placement.mode == ServicePlacementMode::Distributed)
        && let Some(distributed_raw) = distributed.slurm.time_limit.as_deref()
        && let Ok(distributed_limit) = parse_slurm_time_limit(distributed_raw)
    {
        for helper in plan
            .ordered_services
            .iter()
            .filter(|service| service.name != distributed.name)
        {
            let Some(helper_raw) = helper.slurm.time_limit.as_deref() else {
                continue;
            };
            let Ok(helper_limit) = parse_slurm_time_limit(helper_raw) else {
                continue;
            };
            if helper_limit > distributed_limit {
                warnings.insert(format!(
                    "helper service '{}' advisory time_limit {} outlives distributed service '{}' ({})",
                    helper.name, helper_raw, distributed.name, distributed_raw
                ));
            } else if helper_limit < distributed_limit {
                warnings.insert(format!(
                    "helper service '{}' advisory time_limit {} may exit before distributed service '{}' ({})",
                    helper.name, helper_raw, distributed.name, distributed_raw
                ));
            }
        }
    }

    warnings.into_iter().collect()
}

fn format_service_step_geometry(service: &RuntimeService) -> String {
    let mut parts = vec![
        format!("mode={}", service.placement.mode.label()),
        format!("nodes={}", service.placement.nodes),
        format!("ntasks={}", format_optional_u32(service.placement.ntasks)),
        format!(
            "ntasks_per_node={}",
            format_optional_u32(service.placement.ntasks_per_node)
        ),
    ];
    if service.placement.pin_to_primary_node {
        parts.push("nodelist=$HPC_COMPOSE_PRIMARY_NODE".to_string());
    }
    if let Some(indices) = &service.placement.node_indices {
        parts.push(format!(
            "node_indices={}",
            indices
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if !service.placement.exclude_indices.is_empty() {
        parts.push(format!(
            "exclude_indices={}",
            service
                .placement
                .exclude_indices
                .iter()
                .map(u32::to_string)
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    parts.join(" ")
}

fn format_optional_u32(value: Option<u32>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| "auto".to_string())
}

fn write_plan_inspect(
    writer: &mut impl Write,
    style: &StyleContext,
    inspection: &PlanInspection,
) -> io::Result<()> {
    let plan = &inspection.display;
    writeln!(
        writer,
        "{} {}",
        style.heading("Plan:"),
        style.heading(&plan.name)
    )?;
    write_kv_block(
        writer,
        style,
        2,
        &[
            ("runtime", plan.runtime.backend.as_str().to_string()),
            ("cache dir", plan.cache_dir.display().to_string()),
            ("allocation", format_allocation_geometry(plan)),
            ("service order", service_names(plan).join(" -> ")),
        ],
    )?;
    let warnings = inspect_time_limit_warnings(plan);
    if !warnings.is_empty() {
        write_section(writer, style, "Warnings")?;
        for warning in warnings {
            writeln!(writer, "  {} {warning}", style.warning(style.glyph_warn()))?;
        }
    }

    write_section(writer, style, "Services")?;
    let mut table = Table::new(vec![
        Column::new("service"),
        Column::new("image").shrink(Shrink::Middle),
        Column::new("cache"),
        Column::new("mode"),
        Column::new("nodes").right(),
        Column::new("ntasks").right(),
    ])
    .indent(2);
    for service in &plan.ordered_services {
        let expectation = inspection.reuse_for(service);
        let cache = match expectation {
            ReuseExpectation::CacheHit | ReuseExpectation::LocalImagePresent => {
                Cell::success(expectation.label())
            }
            ReuseExpectation::RebuildOnPrepare
            | ReuseExpectation::CacheMiss
            | ReuseExpectation::LocalImageMissing => Cell::warning(expectation.label()),
            ReuseExpectation::HostRuntime => Cell::plain(expectation.label()),
        };
        table.push_row(vec![
            Cell::heading(service.name.as_str()),
            Cell::plain(source_image_display(&service.source)),
            cache,
            Cell::plain(service.placement.mode.label()),
            Cell::plain(service.placement.nodes.to_string()),
            Cell::plain(format_optional_u32(service.placement.ntasks)),
        ]);
    }
    table.write(writer, style)
}

pub(super) fn yes_no(value: bool) -> &'static str {
    if value { "yes" } else { "no" }
}

fn format_optional_f64(value: Option<f64>) -> Option<String> {
    value.map(|value| format!("{value:.6}"))
}

fn runtime_presence_label(runtime_present: bool, legacy_present: bool) -> &'static str {
    match (runtime_present, legacy_present) {
        (true, true) => "runtime+legacy",
        (true, false) => "runtime",
        (false, true) => "legacy",
        (false, false) => "missing",
    }
}

fn service_names(plan: &RuntimePlan) -> Vec<&str> {
    plan.ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect()
}

/// What a submission produced, rendered as the human `up`/`run`/`notebook`
/// result block.
pub(crate) struct SubmitResult<'a> {
    pub(crate) plan: &'a RuntimePlan,
    pub(crate) script_path: &'a Path,
    /// The tracked submission, or `None` when sbatch printed no parsable job id.
    pub(crate) record: Option<&'a hpc_compose::job::SubmissionRecord>,
    /// The `latest.json` pointer, present only when tracking metadata was
    /// persisted (and follow-up commands can therefore find the job).
    pub(crate) tracked_metadata_path: Option<&'a Path>,
    /// Past-tense outcome, e.g. `submitted` or `launched locally`.
    pub(crate) verb: &'static str,
    /// Spec-selection arguments appended to the suggested next commands.
    pub(crate) command_context: &'a str,
}

/// Prints the submission result on stdout. Under `--quiet` only the job id is
/// printed (nothing at all when sbatch returned no id), so scripts can capture
/// it directly: `job=$(hpc-compose up --detach --quiet)`.
pub(crate) fn print_submit_result(result: &SubmitResult<'_>, quiet: bool) -> io::Result<()> {
    let job_id = result.record.map(|record| record.job_id.as_str());
    let mut stdout = io::stdout();
    if quiet {
        if let Some(job_id) = job_id {
            writeln!(stdout, "{job_id}")?;
        }
        return Ok(());
    }
    write_submit_result(&mut stdout, &StyleContext::stdout(), result)?;
    if let (Some(job_id), Some(_)) = (job_id, result.tracked_metadata_path) {
        print_next_steps(&submit_next_commands(
            Some(job_id),
            artifact_export_configured(result.plan),
            result.command_context,
        ));
    }
    Ok(())
}

fn write_submit_result(
    writer: &mut impl Write,
    style: &StyleContext,
    result: &SubmitResult<'_>,
) -> io::Result<()> {
    let service_count = result.plan.ordered_services.len();
    let noun = if service_count == 1 {
        "service"
    } else {
        "services"
    };
    let headline = match result.record {
        Some(record) => format!("Job {} {}", style.heading(&record.job_id), result.verb),
        None => format!("Job {}", result.verb),
    };
    writeln!(
        writer,
        "{} {headline}  {}",
        style.success(style.glyph_ok()),
        style.muted(&format!("({service_count} {noun})"))
    )?;
    let mut pairs = vec![("script", result.script_path.display().to_string())];
    if let Some(record) = result.record {
        pairs.push((
            "logs",
            format!(
                "{}/",
                hpc_compose::job::log_dir_for_record(record).display()
            ),
        ));
        if record.backend == SubmissionBackend::Local {
            pairs.push(("batch log", record.batch_log.display().to_string()));
        }
    }
    pairs.push(("cache", result.plan.cache_dir.display().to_string()));
    if let Some(path) = result.tracked_metadata_path {
        pairs.push(("track", path.display().to_string()));
    }
    write_kv_block(writer, style, 2, &pairs)
}

/// Prints the `up --dry-run` result: the rendered script is the product, so
/// `--quiet` prints only its path.
pub(crate) fn print_dry_run_result(
    plan: &RuntimePlan,
    script_path: &Path,
    local: bool,
    quiet: bool,
) -> io::Result<()> {
    let mut stdout = io::stdout();
    if quiet {
        return writeln!(stdout, "{}", script_path.display());
    }
    write_dry_run_result(
        &mut stdout,
        &StyleContext::stdout(),
        plan,
        script_path,
        local,
    )
}

fn write_dry_run_result(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &RuntimePlan,
    script_path: &Path,
    local: bool,
) -> io::Result<()> {
    let skipped = if local {
        "local launch"
    } else {
        "sbatch submission"
    };
    let service_count = plan.ordered_services.len();
    let noun = if service_count == 1 {
        "service"
    } else {
        "services"
    };
    writeln!(
        writer,
        "{} Dry run: script rendered, {skipped} skipped  {}",
        style.info(style.glyph_ok()),
        style.muted(&format!("({service_count} {noun})"))
    )?;
    write_kv_block(
        writer,
        style,
        2,
        &[
            ("script", script_path.display().to_string()),
            ("cache", plan.cache_dir.display().to_string()),
        ],
    )?;
    if local {
        return Ok(());
    }
    write_section(writer, style, "Allocation")?;
    write_kv_block(writer, style, 2, &allocation_summary_rows(plan))
}

/// What a Slurm submission asks for, shown by `up --dry-run` and on stderr
/// right before `sbatch`. Unset Slurm fields read as the cluster default
/// rather than a guess.
pub(crate) fn allocation_summary_rows(plan: &RuntimePlan) -> Vec<(&'static str, String)> {
    let slurm = &plan.slurm;
    let or_cluster_default =
        |value: Option<&str>| value.map_or_else(|| "cluster default".to_string(), str::to_string);
    let gres = slurm.gres.as_deref();
    let gres_requests_gpu = gres.is_some_and(hpc_compose::spec::gres_requests_gpu);

    // Every GPU request the rendered script carries. A GPU gres replaces the
    // `--gpus` total in the script, so the total is only listed without one.
    let mut gpus = Vec::new();
    if let Some(total) = slurm.gpus.filter(|_| !gres_requests_gpu) {
        gpus.push(format!("{total} total"));
    }
    if let Some(per_node) = slurm.gpus_per_node {
        gpus.push(format!("{per_node} per node"));
    }
    if let Some(per_task) = slurm.gpus_per_task {
        gpus.push(format!("{per_task} per task"));
    }
    if let Some(gres) = gres.filter(|_| gres_requests_gpu) {
        gpus.push(format!("gres {gres}"));
    }
    let gpus = if gpus.is_empty() {
        "none".to_string()
    } else {
        gpus.join(", ")
    };

    // `--mem`, `--mem-per-gpu`, and a raw `--mem-per-cpu` submit argument.
    let mut mem = Vec::new();
    if let Some(total) = &slurm.mem {
        mem.push(total.clone());
    }
    if let Some(per_gpu) = &slurm.mem_per_gpu {
        mem.push(format!("{per_gpu} per GPU"));
    }
    if let Some(per_cpu) = raw_submit_arg_value(&slurm.submit_args, "--mem-per-cpu") {
        mem.push(format!("{per_cpu} per CPU"));
    }
    let mem = if mem.is_empty() {
        "cluster default".to_string()
    } else {
        mem.join(", ")
    };

    let services: Vec<&str> = plan
        .ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect();
    let mut rows = vec![
        ("partition", or_cluster_default(slurm.partition.as_deref())),
        ("nodes", slurm.allocation_nodes().to_string()),
        ("gpus", gpus),
    ];
    if let Some(gres) = gres.filter(|_| !gres_requests_gpu) {
        rows.push(("gres", gres.to_string()));
    }
    rows.extend([
        ("mem", mem),
        ("time", or_cluster_default(slurm.time.as_deref())),
        ("backend", plan.runtime.backend.as_str().to_string()),
        (
            "services",
            format!("{} ({})", services.len(), services.join(", ")),
        ),
    ]);
    rows
}

/// The value of a raw `x-slurm.submit_args` option given as `--name=value` or
/// `--name value` (the last occurrence wins, as with sbatch).
fn raw_submit_arg_value<'a>(args: &'a [String], name: &str) -> Option<&'a str> {
    let mut value = None;
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        if arg == name {
            value = args.next().map(String::as_str).or(value);
        } else if let Some(inline) = arg
            .strip_prefix(name)
            .and_then(|rest| rest.strip_prefix('='))
        {
            value = Some(inline);
        }
    }
    value
}

/// Prints the `Allocation:` summary on stderr just before `sbatch`, so the
/// request is visible while stdout stays reserved for the job result.
pub(crate) fn print_allocation_summary(plan: &RuntimePlan) {
    let mut stderr = io::stderr();
    let style = StyleContext::stderr();
    let _ = writeln!(stderr, "{}", style.heading("Allocation:"));
    let _ = write_kv_block(&mut stderr, &style, 2, &allocation_summary_rows(plan));
}

/// Echoes raw `sbatch` stdout on stderr: the parsed job id is the stdout
/// result, but site-specific sbatch messages stay visible to humans.
pub(crate) fn echo_sbatch_stdout(sbatch_stdout: &str, quiet: bool) {
    let sbatch_stdout = sbatch_stdout.trim_end();
    if quiet || sbatch_stdout.is_empty() {
        return;
    }
    let style = StyleContext::stderr();
    let mut stderr = io::stderr();
    for line in sbatch_stdout.lines() {
        let _ = writeln!(stderr, "{}", style.muted(line));
    }
}

use hpc_compose::context::ValueSource;

#[derive(Debug, serde::Serialize, schemars::JsonSchema)]
pub(crate) struct InterpolationVarsOutput {
    pub schema_version: u32,
    pub variables: BTreeMap<String, String>,
    pub sources: BTreeMap<String, String>,
}

pub(crate) fn print_interpolation_vars(
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> io::Result<()> {
    write_interpolation_vars(&mut io::stdout(), &StyleContext::stdout(), vars, sources)
}

fn write_interpolation_vars(
    writer: &mut impl Write,
    style: &StyleContext,
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> io::Result<()> {
    if vars.is_empty() {
        return write_empty_state(
            writer,
            style,
            0,
            "the compose file references no interpolation variables",
        );
    }
    let mut table = Table::new(vec![
        Column::new("variable"),
        Column::new("value").shrink(Shrink::End),
        Column::new("source"),
    ]);
    for (key, value) in vars {
        table.push_row(vec![
            Cell::heading(key.as_str()),
            Cell::plain(value.as_str()),
            Cell::muted(
                sources
                    .get(key)
                    .map_or("unknown", |source| value_source_label(*source)),
            ),
        ]);
    }
    table.write(writer, style)
}

/// Human label for where an interpolation value came from.
fn value_source_label(source: ValueSource) -> &'static str {
    match source {
        ValueSource::Cli => "cli flag",
        ValueSource::Profile => "settings profile",
        ValueSource::Defaults => "settings defaults",
        ValueSource::Compose => "compose .env",
        ValueSource::Builtin => "built-in default",
        ValueSource::ProcessEnv => "environment",
        ValueSource::Secret => "secret",
    }
}

/// Stderr lines shown when Ctrl-C detaches from a job that keeps running:
/// what is still alive (on the cluster, or locally for a `--local` run) and
/// how to reattach, read logs, or cancel it. `command_context` is the caller's
/// `-f`/`--settings-file`/`--profile` arguments from [`command_context_args`],
/// repeated in every suggested command.
pub(crate) fn detach_summary_lines(
    style: &StyleContext,
    record: &hpc_compose::job::SubmissionRecord,
    state: &str,
    command_context: &str,
) -> Vec<String> {
    let job_id = quote_if_needed_for_display(&record.job_id);
    let target = format!("{command_context} --job-id {job_id}");
    let location = match record.backend {
        hpc_compose::job::SubmissionBackend::Local => "locally",
        _ => "on the cluster",
    };
    vec![
        format!(
            "{} detached {} job {job_id} is still {} {location}",
            style.warning(style.glyph_warn()),
            style.glyph_dash(),
            style.scheduler_state(state)
        ),
        format!("  {} hpc-compose watch{target}", style.muted("reattach:")),
        format!(
            "  {} hpc-compose logs{target} --follow",
            style.muted("logs:    ")
        ),
        format!("  {} hpc-compose cancel{target}", style.muted("cancel:  ")),
    ]
}

/// Prints [`detach_summary_lines`] on stderr.
pub(crate) fn print_detach_summary(
    record: &hpc_compose::job::SubmissionRecord,
    state: &str,
    command_context: &str,
) {
    let style = StyleContext::stderr();
    let mut stderr = io::stderr().lock();
    let _ = writeln!(stderr);
    for line in detach_summary_lines(&style, record, state, command_context) {
        let _ = writeln!(stderr, "{line}");
    }
}

/// Ends a `watch`: prints the final summary (repeating `command_context`, the
/// caller's `-f`/`--settings-file`/`--profile` arguments from
/// [`command_context_args`], in every suggested command) and maps the outcome
/// to the command result.
pub(crate) fn finish_watch(
    record: &hpc_compose::job::SubmissionRecord,
    outcome: WatchOutcome,
    command_context: &str,
) -> Result<()> {
    // Ctrl-C while watching detaches from a job that keeps running: say so on
    // stderr and exit 130 rather than printing a "final" summary for a job
    // that has not finished. A deliberate TUI detach (`q`) still exits 0.
    if let WatchOutcome::Interrupted(status) = &outcome
        && crate::interrupt::is_interrupted()
    {
        print_detach_summary(record, &status.state, command_context);
        return Err(crate::interrupt::InterruptedError::new("watch", "").into());
    }
    print_watch_final_summary(record, &outcome, command_context);
    match outcome {
        WatchOutcome::Completed(_) => Ok(()),
        WatchOutcome::Interrupted(_) => Ok(()),
        WatchOutcome::Unknown(status) => {
            if let Some(detail) = status.detail {
                bail!(
                    "job {} could not be tracked to a terminal scheduler state ({}): {}",
                    record.job_id,
                    status.state,
                    detail
                );
            }
            bail!(
                "job {} could not be tracked to a terminal scheduler state ({})",
                record.job_id,
                status.state
            );
        }
        WatchOutcome::Failed(status) => {
            bail!(
                "job {} finished in scheduler state {}",
                record.job_id,
                status.state
            )
        }
    }
}

fn print_watch_final_summary(
    record: &hpc_compose::job::SubmissionRecord,
    outcome: &WatchOutcome,
    command_context: &str,
) {
    let (label, state) = match outcome {
        WatchOutcome::Completed(status)
        | WatchOutcome::Failed(status)
        | WatchOutcome::Unknown(status)
        | WatchOutcome::Interrupted(status) => (watch_outcome_label(outcome), status),
    };
    // Diagnosis reads Slurm's attribution (`CANCELLED by 43`) when present.
    let attributed_state = state.attributed_state();
    let state = state.state.as_str();
    let style = StyleContext::stdout();
    let failed = failed_service_hint(record);
    let target = format!(
        "{command_context} --job-id {}",
        quote_if_needed_for_display(&record.job_id)
    );
    println!();
    println!("{}", style.heading("Watch summary:"));
    let mut pairs = vec![
        ("job id", record.job_id.clone()),
        ("final state", format!("{state} ({label})")),
    ];
    if let Some((service, exit_code)) = &failed {
        pairs.push((
            "failed service",
            match exit_code {
                Some(code) => format!("{service} (exit {code})"),
                None => service.clone(),
            },
        ));
    }
    let exit_code = failed.as_ref().and_then(|(_, code)| *code);
    if let Some(diagnosis) = crate::terminal_state::diagnose_run(attributed_state, exit_code, None)
    {
        pairs.push(("likely cause", diagnosis.likely_cause));
        pairs.push(("fix", diagnosis.fix));
        pairs.push((
            "next",
            diagnosis_next_command(
                diagnosis.next_step,
                command_context,
                &record.job_id,
                failed.as_ref().map(|(service, _)| service.as_str()),
            ),
        ));
    }
    pairs.push(("debug", format!("hpc-compose debug{target}")));
    pairs.push(("logs", format!("hpc-compose logs{target} --lines 200")));
    pairs.push(("stats", format!("hpc-compose stats{target}")));
    let mut stdout = io::stdout();
    let _ = write_kv_block(&mut stdout, &style, 2, &pairs);
}

fn watch_outcome_label(outcome: &WatchOutcome) -> &'static str {
    match outcome {
        WatchOutcome::Completed(_) => "completed",
        WatchOutcome::Failed(_) => "failed",
        WatchOutcome::Unknown(_) => "unknown",
        WatchOutcome::Interrupted(_) => "interrupted",
    }
}

/// The first failed service recorded in the job's runtime state file and its
/// last exit code. A service the supervisor stopped on purpose (it carries a
/// `stop_reason`, e.g. after a `complete_on` trigger) exits non-zero from the
/// signal without having failed, matching [`first_failed_service`].
fn failed_service_hint(
    record: &hpc_compose::job::SubmissionRecord,
) -> Option<(String, Option<i64>)> {
    let state = hpc_compose::job::load_runtime_state(record)?;
    for service in &state.services {
        let stopped_on_purpose = service.stop_reason.is_some();
        if !stopped_on_purpose && service.last_exit_code.is_some_and(|code| code != 0) {
            return Some((
                service.service_name.clone(),
                service.last_exit_code.map(i64::from),
            ));
        }
    }
    None
}

fn execution_form_label(execution: &ExecutionSpec) -> &'static str {
    match execution {
        ExecutionSpec::ImageDefault => "image-default",
        ExecutionSpec::Shell(_) => "shell",
        ExecutionSpec::Exec(_) => "exec",
    }
}

fn readiness_description(readiness: Option<&hpc_compose::spec::ReadinessSpec>) -> String {
    match readiness {
        None => "none".to_string(),
        Some(hpc_compose::spec::ReadinessSpec::Sleep { duration }) => {
            format!("sleep {}s", duration.as_seconds())
        }
        Some(hpc_compose::spec::ReadinessSpec::Tcp {
            host,
            port,
            timeout,
        }) => format!(
            "tcp {}:{} (timeout {}s)",
            host.as_deref().unwrap_or("127.0.0.1"),
            port,
            timeout
                .map(hpc_compose::spec::SpecDuration::as_seconds)
                .unwrap_or(60)
        ),
        Some(hpc_compose::spec::ReadinessSpec::Log { pattern, timeout }) => format!(
            "log '{}' (timeout {}s)",
            pattern,
            timeout
                .map(hpc_compose::spec::SpecDuration::as_seconds)
                .unwrap_or(60)
        ),
        Some(hpc_compose::spec::ReadinessSpec::Http {
            url,
            status_code,
            timeout,
        }) => format!(
            "http {} (status {} timeout {}s)",
            url,
            status_code,
            timeout
                .map(hpc_compose::spec::SpecDuration::as_seconds)
                .unwrap_or(60)
        ),
    }
}

fn format_dependencies(dependencies: &[ServiceDependency]) -> String {
    let mut formatted = Vec::with_capacity(dependencies.len());
    for dependency in dependencies {
        formatted.push(format!(
            "{}({})",
            dependency.name,
            dependency.condition.as_str()
        ));
    }
    formatted.join(",")
}

pub(crate) fn print_events_report(report: &hpc_compose::job::JobEventsReport) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(
        stdout,
        "Job {} events ({})",
        report.job_id,
        report.events_path.display()
    )?;
    if !report.present {
        writeln!(stdout, "  (events.jsonl not present)")?;
        return Ok(());
    }
    if report.events.is_empty() {
        writeln!(
            stdout,
            "  (no matching events; latest_seq={})",
            report.latest_seq
        )?;
        return Ok(());
    }
    for ev in &report.events {
        let mut line = format!(
            "  [#{:03}] ts={} attempt={} {}",
            ev.seq, ev.ts_unix, ev.attempt, ev.kind
        );
        if let Some(svc) = ev.service.as_deref() {
            line.push_str(&format!(" service={svc}"));
        }
        if let Some(offset) = ev.log_offset {
            line.push_str(&format!(" log_offset={offset}"));
        }
        if let Some(code) = ev.exit_code {
            line.push_str(&format!(" exit_code={code}"));
        }
        if let Some(sig) = ev.signal.as_deref() {
            line.push_str(&format!(" signal={sig}"));
        }
        if let Some(reason) = ev.stop_reason.as_deref() {
            line.push_str(&format!(" stop_reason={reason}"));
        }
        if let Some(status) = ev.job_status.as_deref() {
            line.push_str(&format!(" job_status={status}"));
        }
        if let Some(node) = ev.node.as_deref() {
            line.push_str(&format!(" node={node}"));
        }
        if let Some(phase) = ev.phase.as_deref() {
            line.push_str(&format!(" phase={phase}"));
        }
        writeln!(stdout, "{line}")?;
    }
    if report.truncated {
        writeln!(
            stdout,
            "  (output truncated; latest_seq={})",
            report.latest_seq
        )?;
    }
    if report.skipped_jsonl_lines > 0 {
        writeln!(
            stdout,
            "  note: skipped {} malformed line(s) in events.jsonl",
            report.skipped_jsonl_lines
        )?;
    }
    Ok(())
}

pub(crate) fn print_remote_status_output(output: &contract::RemoteStatusOutput) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_remote_status_output(&mut stdout, output)
}

fn write_remote_status_output(
    writer: &mut impl Write,
    output: &contract::RemoteStatusOutput,
) -> io::Result<()> {
    if output.sessions.is_empty() {
        writeln!(writer, "No remote profiles configured.")?;
        return Ok(());
    }
    for entry in &output.sessions {
        let label = entry
            .profile
            .as_deref()
            .map(|p| format!("{p} ({})", entry.login_host))
            .unwrap_or_else(|| entry.login_host.clone());
        let state = if entry.authenticated {
            "authenticated"
        } else {
            entry.session_state.as_str()
        };
        let mut line = format!("{label}: {state}");
        if let Some(expires) = entry.estimated_expires_in_seconds {
            line.push_str(&format!(" (est. idle window >= {expires}s remaining)"));
        } else if let Some(reason) = entry.reason_kind.as_deref()
            && reason != state
        {
            line.push_str(&format!(" ({reason})"));
        }
        writeln!(writer, "{line}")?;
        if let Some(detail) = entry.detail.as_deref()
            && !entry.authenticated
            && entry.session_state != "auth_required"
        {
            writeln!(writer, "  detail: {detail}")?;
        }
        if let Some(socket) = entry.socket_path.as_deref() {
            writeln!(
                writer,
                "  socket: {socket} ({})",
                if entry.socket_present {
                    "present"
                } else {
                    "absent"
                }
            )?;
        }
        if let Some(next) = entry.next_command.as_deref() {
            writeln!(writer, "  next: {next}")?;
        }
    }
    Ok(())
}

pub(crate) fn print_remote_login_output(output: &contract::RemoteLoginOutput) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    if output.reused_existing {
        writeln!(
            stdout,
            "Reused active ControlMaster session for {}",
            output.login_host
        )?;
    } else {
        writeln!(
            stdout,
            "Opened ControlMaster session for {}",
            output.login_host
        )?;
    }
    if let Some(socket) = output.socket_path.as_deref() {
        writeln!(stdout, "  socket: {socket}")?;
    }
    if let Some(persist) = output.control_persist_seconds {
        writeln!(stdout, "  control_persist: {persist}s")?;
    }
    Ok(())
}

pub(crate) fn print_remote_logout_output(output: &contract::RemoteLogoutOutput) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_remote_logout_output(&mut stdout, output)
}

fn write_remote_logout_output(
    writer: &mut impl Write,
    output: &contract::RemoteLogoutOutput,
) -> io::Result<()> {
    if output.sessions.is_empty() {
        writeln!(writer, "No remote profiles configured.")?;
        return Ok(());
    }
    for entry in &output.sessions {
        let label = entry
            .profile
            .as_deref()
            .map(|p| format!("{p} ({})", entry.login_host))
            .unwrap_or_else(|| entry.login_host.clone());
        if entry.already_closed {
            writeln!(writer, "{label}: already closed")?;
        } else if entry.closed {
            writeln!(writer, "{label}: closed ControlMaster session")?;
        } else {
            writeln!(
                writer,
                "{label}: failed to close ({})",
                entry.detail.as_deref().unwrap_or("unknown error")
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
