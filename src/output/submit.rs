use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};
use hpc_compose::job::{SubmissionBackend, WatchOutcome};
use hpc_compose::planner::AllocationCeiling;
use hpc_compose::prepare::{ArtifactAction, PrepareSummary};
use hpc_compose::runtime_plan::RuntimePlan;
use hpc_compose::term::{self, StyleContext};
use serde::Serialize;

use crate::readiness_analysis::readiness_endpoint;
use crate::shell_quote::quote_if_needed_for_display;

use super::hints::{
    diagnosis_next_command, format_job_target, job_id_hint_for_record, print_next_steps,
    submit_next_commands_for_record,
};
use super::layout::{write_kv_block, write_section};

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

pub(crate) fn print_prepare_summary(summary: &PrepareSummary) -> usize {
    // Services without an image, as with the host runtime, have nothing to report.
    let prepared = summary.services.iter().filter(|service| {
        service.base_image.is_some() || !service.runtime_image.path.as_os_str().is_empty()
    });
    let mut printed = 0;
    for service in prepared {
        printed += 1;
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
    printed
}

fn styled_action_label(action: ArtifactAction) -> String {
    match action {
        ArtifactAction::Present => term::styled_action_ok(),
        ArtifactAction::Reused => term::styled_action_reuse(),
        ArtifactAction::Built => term::styled_action_build(),
    }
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
    let details = super::diagnostics::verbose();
    write_submit_result(&mut stdout, &StyleContext::stdout(), result, details)?;
    if let (Some(record), Some(_)) = (result.record, result.tracked_metadata_path) {
        print_next_steps(&submit_next_commands_for_record(
            record,
            artifact_export_configured(result.plan),
            result.command_context,
        ));
    }
    Ok(())
}

pub(super) fn write_submit_result(
    writer: &mut impl Write,
    style: &StyleContext,
    result: &SubmitResult<'_>,
    details: bool,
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
    if details {
        pairs.push(("cache", result.plan.cache_dir.display().to_string()));
        if let Some(path) = result.tracked_metadata_path {
            pairs.push(("track", path.display().to_string()));
        }
    }
    write_kv_block(writer, style, 2, &pairs)
}

/// Prints the `up --dry-run` result: the rendered script is the product, so
/// `--quiet` prints only its path.
pub(crate) fn print_dry_run_result(
    plan: &RuntimePlan,
    script_path: &Path,
    script_line_count: Option<usize>,
    local: bool,
    quiet: bool,
    details: bool,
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
        script_line_count,
        local,
        details,
    )
}

pub(super) fn write_dry_run_result(
    writer: &mut impl Write,
    style: &StyleContext,
    plan: &RuntimePlan,
    script_path: &Path,
    script_line_count: Option<usize>,
    local: bool,
    details: bool,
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
    let mut paths = vec![("script", script_path.display().to_string())];
    if details {
        paths.push(("cache", plan.cache_dir.display().to_string()));
    }
    write_kv_block(writer, style, 2, &paths)?;
    if local {
        return Ok(());
    }
    write_section(writer, style, "Allocation")?;
    let mut rows = allocation_summary_rows(plan);
    if !details {
        rows.retain(|(key, value)| *key != "backend" && !(*key == "gpus" && value == "none"));
    }
    write_kv_block(writer, style, 2, &rows)?;
    if !details {
        return Ok(());
    }
    let line_note = script_line_count
        .filter(|&count| count > 0)
        .map(|total| {
            format!(
                "note: rendered script is {total} lines (#SBATCH directives, per-service launchers, and the generated runtime supervisor); see 'hpc-compose explain'"
            )
        })
        .unwrap_or_else(|| {
            "note: the script contains #SBATCH directives, per-service launchers, and the generated runtime supervisor (inspect with 'hpc-compose explain --field <field>')".to_string()
        });
    writeln!(writer, "  {}", style.muted(&line_note))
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

    let cpus = if let Some(per_task) = slurm.cpus_per_task {
        if let Some(ntasks) = slurm.ntasks.filter(|&n| n > 1) {
            format!("{per_task} per task ({ntasks} tasks)")
        } else {
            per_task.to_string()
        }
    } else if let Some(raw_cpus) = raw_submit_arg_value(&slurm.submit_args, "--cpus-per-task")
        .or_else(|| raw_submit_arg_value(&slurm.submit_args, "-c"))
    {
        raw_cpus.to_string()
    } else if let Some(ntasks) = slurm.ntasks {
        format!("{ntasks} tasks (cpus/task: cluster default)")
    } else {
        "cluster default".to_string()
    };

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
        ("cpus", cpus),
        ("gpus", gpus),
    ];
    if let Some(gres) = gres.filter(|_| !gres_requests_gpu) {
        rows.push(("gres", gres.to_string()));
    }
    rows.extend([
        ("mem", mem),
        ("time", or_cluster_default(slurm.time.as_deref())),
    ]);
    if let Some(ceiling) = AllocationCeiling::from_slurm(slurm) {
        rows.push(("ceiling", format_allocation_ceiling(&ceiling)));
    }
    rows.extend([
        ("backend", plan.runtime.backend.as_str().to_string()),
        (
            "services",
            format!("{} ({})", services.len(), services.join(", ")),
        ),
    ]);
    rows
}

fn format_allocation_ceiling(ceiling: &AllocationCeiling) -> String {
    let mut parts = Vec::with_capacity(2);
    if let Some(gpu_hours) = ceiling.gpu_hours {
        parts.push(format_resource_hours(gpu_hours, "GPU-h"));
    }
    if let Some(cpu_hours) = ceiling.cpu_hours {
        parts.push(format_resource_hours(cpu_hours, "CPU-h"));
    }
    format!("at most {} (if it runs to the limit)", parts.join(", "))
}

fn format_resource_hours(hours: f64, unit: &str) -> String {
    if hours < 0.01 {
        format!("<0.01 {unit}")
    } else if hours < 0.1 {
        format!("{hours:.2} {unit}")
    } else {
        format!("{hours:.1} {unit}")
    }
}

/// The value of a raw `slurm.submit_args` option given as `--name=value` or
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

/// Stderr lines shown when Ctrl-C detaches from a job that keeps running:
/// what is still alive (on the cluster, or locally for a `--local` run) and
/// how to reattach, read logs, or cancel it. `command_context` is the caller's
/// `-f`/`--settings-file`/`--profile` arguments from [`super::hints::command_context_args`],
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
/// [`super::hints::command_context_args`], in every suggested command) and maps the
/// outcome to the command result.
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
    let hinted_job_id = job_id_hint_for_record(record);
    let target = format_job_target(command_context, hinted_job_id);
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
    if matches!(outcome, WatchOutcome::Completed(_)) && failed.is_none() {
        // After a healthy run, lead with logs/stats instead of debug (`CLI-31`).
        pairs.push(("logs", format!("hpc-compose logs{target} --lines 200")));
        pairs.push(("stats", format!("hpc-compose stats{target}")));
        pairs.push(("debug", format!("hpc-compose debug{target}")));
    } else {
        pairs.push(("debug", format!("hpc-compose debug{target}")));
        pairs.push(("logs", format!("hpc-compose logs{target} --lines 200")));
        pairs.push(("stats", format!("hpc-compose stats{target}")));
    }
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
/// signal without having failed, matching `first_failed_service`.
pub(super) fn failed_service_hint(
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use hpc_compose::planner::{ExecutionSpec, ImageSource, ServicePlacement};
    use hpc_compose::runtime_plan::RuntimeService;
    use hpc_compose::spec::{RuntimeConfig, ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};

    use super::*;

    fn sample_plan(slurm: SlurmConfig) -> RuntimePlan {
        RuntimePlan {
            name: "submit-test".into(),
            cache_dir: PathBuf::from("/shared/cache"),
            runtime: RuntimeConfig::default(),
            slurm,
            ordered_services: vec![RuntimeService {
                name: "trainer".into(),
                runtime_image: PathBuf::from("/shared/cache/trainer.sqsh"),
                execution: ExecutionSpec::Shell("python train.py".into()),
                wrap: None,
                environment: Vec::new(),
                volumes: Vec::new(),
                working_dir: None,
                read_only: false,
                depends_on: Vec::new(),
                readiness: None,
                assertions: None,
                failure_policy: ServiceFailurePolicy::default(),
                placement: ServicePlacement::default(),
                slurm: ServiceSlurmConfig::default(),
                prepare: None,
                source: ImageSource::Remote("docker://python:3.12".into()),
            }],
        }
    }

    #[test]
    fn allocation_summary_includes_ceiling_row_when_time_and_compute_are_known() {
        let gpu_and_cpu = sample_plan(SlurmConfig {
            time: Some("01:00:00".into()),
            gpus: Some(1),
            cpus_per_task: Some(8),
            ..SlurmConfig::default()
        });
        let rows: BTreeMap<_, _> = allocation_summary_rows(&gpu_and_cpu).into_iter().collect();
        assert_eq!(
            rows.get("ceiling").map(String::as_str),
            Some("at most 1.0 GPU-h, 8.0 CPU-h (if it runs to the limit)")
        );

        let cpu_only = sample_plan(SlurmConfig {
            time: Some("02:00:00".into()),
            cpus_per_task: Some(4),
            ..SlurmConfig::default()
        });
        let rows: BTreeMap<_, _> = allocation_summary_rows(&cpu_only).into_iter().collect();
        assert_eq!(
            rows.get("ceiling").map(String::as_str),
            Some("at most 8.0 CPU-h (if it runs to the limit)")
        );

        let gpu_only_short = sample_plan(SlurmConfig {
            time: Some("00:03:00".into()),
            gpus_per_node: Some(1),
            ..SlurmConfig::default()
        });
        let rows: BTreeMap<_, _> = allocation_summary_rows(&gpu_only_short)
            .into_iter()
            .collect();
        assert_eq!(
            rows.get("ceiling").map(String::as_str),
            Some("at most 0.05 GPU-h (if it runs to the limit)")
        );

        let sub_hundredth = sample_plan(SlurmConfig {
            time: Some("00:00:10".into()),
            gpus: Some(1),
            ..SlurmConfig::default()
        });
        let rows: BTreeMap<_, _> = allocation_summary_rows(&sub_hundredth)
            .into_iter()
            .collect();
        assert_eq!(
            rows.get("ceiling").map(String::as_str),
            Some("at most <0.01 GPU-h (if it runs to the limit)")
        );

        // Omitted when slurm.time is unset or neither GPU nor CPU is declared.
        let no_time = sample_plan(SlurmConfig {
            gpus: Some(1),
            cpus_per_task: Some(8),
            ..SlurmConfig::default()
        });
        assert!(
            !allocation_summary_rows(&no_time)
                .iter()
                .any(|(k, _)| *k == "ceiling")
        );

        let no_compute = sample_plan(SlurmConfig {
            time: Some("01:00:00".into()),
            ..SlurmConfig::default()
        });
        assert!(
            !allocation_summary_rows(&no_compute)
                .iter()
                .any(|(k, _)| *k == "ceiling")
        );

        // Rendered dry-run output shows the ceiling line under Allocation:.
        let mut out = Vec::new();
        write_dry_run_result(
            &mut out,
            &StyleContext::plain(),
            &gpu_and_cpu,
            Path::new("/project/job.sbatch"),
            None,
            false,
            false,
        )
        .expect("write dry run");
        let rendered = String::from_utf8(out).expect("utf8");
        assert!(
            rendered.contains("ceiling")
                && rendered.contains("at most 1.0 GPU-h, 8.0 CPU-h (if it runs to the limit)"),
            "{rendered}"
        );
    }
}
