//! Copy-pasteable follow-up command hints, spec-context formatting, and run
//! diagnosis suggestions shared by CLI commands and `watch_ui`.

use std::io::{self, Write};
use std::path::{Path, PathBuf};

use hpc_compose::context::{ResolvedContext, ValueSource};
use hpc_compose::term::StyleContext;

use crate::shell_quote::quote_if_needed_for_display;

use super::layout::{write_kv_block, write_section};

/// Suggested next commands after a submission. Only references commands that
/// exist today; `--job-id` is added to the per-job reads when a job id is
/// given (callers pass `None` when the job is already the latest tracked run).
/// `artifacts` is included only when an `export_dir` is configured: teardown
/// collection fills the runtime payload but never `export_dir`, so this hint is
/// the main thing that surfaces the otherwise-easy-to-miss export step.
/// Suggests `cancel` (stop without deleting logs) instead of destructive `down`.
pub(crate) fn submit_next_commands(
    job_id: Option<&str>,
    export_dir_configured: bool,
    command_context: &str,
) -> Vec<String> {
    submit_next_commands_with_cancel_id(job_id, job_id, export_dir_configured, command_context)
}

/// Suggested next commands after submitting a tracked `record`: read-only
/// follow-ups omit `--job-id` when `record` is currently latest, while
/// destructive `cancel` always targets `--job-id <id>` explicitly so later
/// submissions can never be cancelled accidentally from scrollback.
pub(crate) fn submit_next_commands_for_record(
    record: &hpc_compose::job::SubmissionRecord,
    export_dir_configured: bool,
    command_context: &str,
) -> Vec<String> {
    let read_job_id = job_id_hint_for_record(record);
    let cancel_job_id = (!record.job_id.is_empty()).then_some(record.job_id.as_str());
    submit_next_commands_with_cancel_id(
        read_job_id,
        cancel_job_id,
        export_dir_configured,
        command_context,
    )
}

fn submit_next_commands_with_cancel_id(
    read_job_id: Option<&str>,
    cancel_job_id: Option<&str>,
    export_dir_configured: bool,
    command_context: &str,
) -> Vec<String> {
    let read_target = format_job_target(command_context, read_job_id);
    let cancel_target = format_job_target(command_context, cancel_job_id.or(read_job_id));
    let mut commands = vec![
        format!("hpc-compose status{read_target}"),
        format!("hpc-compose logs{read_target} --follow"),
        format!("hpc-compose stats{read_target}"),
    ];
    // Secure results before stopping. `artifacts` exports the collected
    // payload into the configured export_dir (the cluster results dir
    // downstream jobs read); `pull` only prints a laptop rsync.
    if export_dir_configured {
        commands.push(format!("hpc-compose artifacts{read_target}"));
        commands.push(format!("hpc-compose pull{read_target}"));
    }
    commands.push(format!("hpc-compose cancel{cancel_target}"));
    commands
}

/// Suggested next commands after an inspect read such as `status` for a live
/// (non-terminal) job. Omits `status` itself and never suggests destructive
/// `down`; see [`inspect_next_commands_for_state`] for terminal jobs.
#[cfg(test)]
pub(crate) fn inspect_next_commands(
    job_id: Option<&str>,
    export_dir_configured: bool,
    command_context: &str,
) -> Vec<String> {
    inspect_next_commands_for_state(
        job_id,
        export_dir_configured,
        command_context,
        JobStage::Active,
    )
}

/// How far a job has come, as far as its next steps are concerned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobStage {
    Active,
    /// Ended without a failure.
    Succeeded,
    /// Failed or was stopped.
    Failed,
}

impl JobStage {
    pub(crate) fn of(scheduler: &hpc_compose::job::SchedulerStatus) -> Self {
        match (scheduler.terminal, scheduler.failed) {
            (false, _) => Self::Active,
            (true, false) => Self::Succeeded,
            (true, true) => Self::Failed,
        }
    }

    /// Considers a finished job with a failed service (for example under
    /// `on_failure: continue`) failed for next-step guidance.
    pub(crate) fn for_snapshot(snapshot: &hpc_compose::job::StatusSnapshot) -> Self {
        if snapshot.scheduler.terminal && snapshot.failed_service().is_some() {
            return Self::Failed;
        }
        Self::of(&snapshot.scheduler)
    }
}

/// Suggested next commands after an inspect read such as `status`, tailored to
/// how far the job has come. While active, suggests `cancel` (keeps logs);
/// a finished job gets no stop or destructive command. A successful one
/// starts with its receipt, a failed one with `debug`.
pub(crate) fn inspect_next_commands_for_state(
    job_id: Option<&str>,
    export_dir_configured: bool,
    command_context: &str,
    stage: JobStage,
) -> Vec<String> {
    let target = format_job_target(command_context, job_id);
    let mut commands = match stage {
        JobStage::Succeeded => vec![
            format!("hpc-compose stats{target} --receipt"),
            format!("hpc-compose logs{target}"),
        ],
        JobStage::Failed => vec![
            format!("hpc-compose debug{target}"),
            format!("hpc-compose logs{target}"),
            format!("hpc-compose stats{target}"),
        ],
        JobStage::Active => vec![
            format!("hpc-compose logs{target} --follow"),
            format!("hpc-compose stats{target}"),
        ],
    };
    if export_dir_configured {
        commands.push(format!("hpc-compose artifacts{target}"));
        commands.push(format!("hpc-compose pull{target}"));
    }
    if stage == JobStage::Active {
        commands.push(format!("hpc-compose cancel{target}"));
    }
    commands
}

/// Snapshot properties that determine which offline archive follow-up commands
/// are actionable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ArchiveHintState {
    pub(crate) logs_present: bool,
    pub(crate) completed: bool,
}

/// Read-only follow-up commands for an archived run inspected with
/// `--archive-root`: omits live/mutating suggestions (`logs --follow`, `down`).
pub(crate) fn archive_inspect_next_commands(
    job_id: Option<&str>,
    archive_root: &Path,
) -> Vec<String> {
    archive_inspect_next_commands_for_state(
        job_id,
        archive_root,
        ArchiveHintState {
            logs_present: true,
            completed: false,
        },
    )
}

/// Archive follow-up commands aware of whether logs were bundled in the export
/// and whether the run completed.
pub(crate) fn archive_inspect_next_commands_for_snapshot(
    job_id: Option<&str>,
    archive_root: &Path,
    logs_present: bool,
    completed: bool,
) -> Vec<String> {
    archive_inspect_next_commands_for_state(
        job_id,
        archive_root,
        ArchiveHintState {
            logs_present,
            completed,
        },
    )
}

/// Archive follow-up commands parameterized by typed [`ArchiveHintState`].
pub(crate) fn archive_inspect_next_commands_for_state(
    job_id: Option<&str>,
    archive_root: &Path,
    state: ArchiveHintState,
) -> Vec<String> {
    let archive = quote_if_needed_for_display(&archive_root.display().to_string());
    let job_flag = job_id.map_or(String::new(), |id| {
        format!(" --job-id {}", quote_if_needed_for_display(id))
    });
    if !state.logs_present {
        let mut cmds = Vec::new();
        if state.completed {
            cmds.push(format!(
                "hpc-compose stats --archive-root {archive}{job_flag} --receipt"
            ));
        }
        cmds.push(format!(
            "hpc-compose stats --archive-root {archive}{job_flag}"
        ));
        cmds.push(format!(
            "hpc-compose events --archive-root {archive}{job_flag}"
        ));
        return cmds;
    }
    vec![
        format!("hpc-compose logs --archive-root {archive}{job_flag}"),
        format!("hpc-compose stats --archive-root {archive}{job_flag}"),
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
        let cwd = std::env::current_dir().ok();
        self.format_command_with_cwd(subcommand, job_id, extra_args, quote_word, cwd.as_deref())
    }

    pub(super) fn format_command_with_cwd(
        &self,
        subcommand: &str,
        job_id: Option<&str>,
        extra_args: &[String],
        quote_word: fn(&str) -> String,
        cwd: Option<&Path>,
    ) -> String {
        let mut parts = vec!["hpc-compose".to_string(), subcommand.to_string()];
        if let Some(remote) = self.remote.as_deref() {
            parts.push(format!("--remote={}", quote_word(remote)));
        }
        if let Some(archive_root) = self.archive_root.as_deref() {
            parts.push("--archive-root".to_string());
            parts.push(quote_word(archive_root));
        } else {
            let omit_single_default = self.remote.is_none()
                && self.profile.is_none()
                && self.files.len() == 1
                && cwd.is_some_and(|dir| {
                    hpc_compose::context::discover_settings_path(dir).is_none()
                        && default_cwd_compose_matches(dir, Path::new(&self.files[0]))
                });
            if !omit_single_default {
                for file in &self.files {
                    let display = match (&self.remote, cwd) {
                        (None, Some(dir)) => display_path_for_hint(Path::new(file), dir),
                        _ => file.clone(),
                    };
                    parts.push("-f".to_string());
                    parts.push(quote_word(&display));
                }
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

    #[cfg(test)]
    pub(super) fn format_command_in_cwd(
        &self,
        subcommand: &str,
        job_id: Option<&str>,
        extra_args: &[String],
        cwd: &Path,
    ) -> String {
        self.format_command_with_cwd(
            subcommand,
            job_id,
            extra_args,
            format_hint_word_display,
            Some(cwd),
        )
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
        quote_if_needed_for_display(value)
    }
}

fn format_hint_word_posix(value: &str) -> String {
    if is_bare_hint_word(value) {
        value.to_string()
    } else {
        crate::shell_quote::quote(value)
    }
}

/// Formats `<command_context>` plus `--job-id <id>` when `job_id` is `Some`.
pub(crate) fn format_job_target(command_context: &str, job_id: Option<&str>) -> String {
    format!(
        "{command_context}{}",
        job_id.map_or(String::new(), |id| format!(
            " --job-id {}",
            quote_if_needed_for_display(id)
        ))
    )
}

/// Returns `None` when `record` is already the latest tracked main submission
/// for its primary compose file (so follow-up hints can omit `--job-id`), or
/// `Some(&record.job_id)` when an explicit `--job-id` is needed to target it.
pub(crate) fn job_id_hint_for_record(record: &hpc_compose::job::SubmissionRecord) -> Option<&str> {
    if record.job_id.is_empty() {
        return None;
    }
    if record.kind == hpc_compose::job::SubmissionKind::Main
        && hpc_compose::job::repository::load_submission_record_optional(&record.compose_file, None)
            .is_some_and(|latest| latest.job_id == record.job_id)
    {
        return None;
    }
    Some(record.job_id.as_str())
}

/// Returns true when default builtin discovery from `cwd` (without `-f`)
/// resolves to `compose_file`.
pub(crate) fn default_cwd_compose_matches(cwd: &Path, compose_file: &Path) -> bool {
    let target = crate::path_util::absolute_path(compose_file, cwd);
    let discovered = hpc_compose::context::default_discovered_compose_file(cwd);
    paths_match(&discovered, &target)
}

fn paths_match(left: &Path, right: &Path) -> bool {
    if crate::path_util::normalize_path(left.to_path_buf())
        == crate::path_util::normalize_path(right.to_path_buf())
    {
        return true;
    }
    crate::path_util::comparable_path(left) == crate::path_util::comparable_path(right)
}

fn display_path_for_hint(path: &Path, cwd: &Path) -> String {
    let rel = crate::path_util::relative_display_path(path, cwd);
    if rel == "." {
        path.display().to_string()
    } else {
        rel
    }
}

/// Shell arguments that keep a suggested command in the selected spec context.
///
/// Omits `-f` when default `cwd` discovery resolves the same file (and no
/// settings file redirects discovery elsewhere), and prints paths relative to
/// `context.cwd` whenever possible so hints stay short and copy-pasteable.
pub(crate) fn command_context_args(context: &ResolvedContext, compose_file: &Path) -> String {
    let mut args = if context.compose_files.value.len() > 1
        && context.compose_files.value.first().map(PathBuf::as_path) == Some(compose_file)
    {
        context
            .compose_files
            .value
            .iter()
            .map(|path| relative_file_arg(path, &context.cwd))
            .collect::<String>()
    } else if should_omit_compose_file_flag(context, compose_file) {
        String::new()
    } else {
        relative_file_arg(compose_file, &context.cwd)
    };
    if let Some(settings_file) = context.settings_path.as_deref() {
        let default_settings = hpc_compose::context::discover_settings_path(&context.cwd);
        let is_discovered_default = default_settings
            .as_deref()
            .is_some_and(|found| paths_match(found, settings_file));
        if !is_discovered_default {
            args.push_str(&format!(
                " --settings-file {}",
                shell_display_arg(&display_path_for_hint(settings_file, &context.cwd))
            ));
        }
    }
    if let Some(profile) = context.selected_profile.as_deref() {
        args.push_str(&format!(
            " --profile {}",
            crate::shell_quote::quote_always_with_backslash_apostrophe(profile)
        ));
    }
    args
}

fn should_omit_compose_file_flag(context: &ResolvedContext, compose_file: &Path) -> bool {
    if matches!(
        context.compose_file.source,
        ValueSource::Profile | ValueSource::Defaults
    ) && paths_match(&context.compose_file.value, compose_file)
    {
        return true;
    }
    if context.settings_path.is_none() && default_cwd_compose_matches(&context.cwd, compose_file) {
        return true;
    }
    context.compose_file.source == ValueSource::Builtin
        && paths_match(&context.compose_file.value, compose_file)
        && default_cwd_compose_matches(&context.cwd, compose_file)
}

fn relative_file_arg(path: &Path, cwd: &Path) -> String {
    let rendered = display_path_for_hint(path, cwd);
    format!(" -f {}", shell_display_arg(&rendered))
}

fn shell_display_arg(raw: &str) -> String {
    quote_if_needed_for_display(raw)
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
pub(super) fn write_run_diagnosis(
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
