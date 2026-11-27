//! Bounded inspection of the raw Slurm escape hatches. Batch entries are
//! directive lines; srun entries have already been split into literal argv.

use anyhow::Result;

use crate::spec_error::SpecError;

const MAX_RAW_ARGUMENT_BYTES: usize = 65_536;
const MAX_RAW_TOKENS: usize = 4_096;

#[derive(Debug)]
struct RawToken {
    value: String,
    index: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OptionValue {
    None,
    Required,
    Optional,
    Unknown,
}

// Every first-class top-level `x-slurm` field that the renderer turns into an
// sbatch flag, paired with each `sbatch` spelling (long form plus short form
// where Slurm has one). These flags are planner-owned even when the typed field
// is omitted: allowing a raw value would desynchronize the validated plan from
// the rendered scheduler request. `mail-user`/`mail-type` are intentionally
// absent because they derive from `x-slurm.notify`, which has its own guard.
const FIRST_CLASS_TOP_LEVEL_SLURM_FLAGS: &[(&str, &str)] = &[
    ("job_name", "--job-name"),
    ("job_name", "-J"),
    ("nodes", "--nodes"),
    ("nodes", "-N"),
    ("ntasks", "--ntasks"),
    ("ntasks", "-n"),
    ("ntasks_per_node", "--ntasks-per-node"),
    ("partition", "--partition"),
    ("partition", "-p"),
    ("account", "--account"),
    ("account", "-A"),
    ("qos", "--qos"),
    ("qos", "-q"),
    ("reservation", "--reservation"),
    ("licenses", "--licenses"),
    ("licenses", "-L"),
    ("time", "--time"),
    ("time", "-t"),
    ("cpus_per_task", "--cpus-per-task"),
    ("cpus_per_task", "-c"),
    ("mem", "--mem"),
    ("gres", "--gres"),
    ("gpus", "--gpus"),
    ("gpus", "-G"),
    ("constraint", "--constraint"),
    ("constraint", "-C"),
    ("output", "--output"),
    ("output", "-o"),
    ("error", "--error"),
    ("error", "-e"),
    ("chdir", "--chdir"),
    ("chdir", "-D"),
    ("array", "--array"),
    ("array", "-a"),
    ("after_job", "--dependency"),
    ("after_job", "-d"),
    ("requeue", "--requeue"),
    ("requeue", "--no-requeue"),
    ("signal", "--signal"),
    ("gpus_per_node", "--gpus-per-node"),
    ("gpus_per_task", "--gpus-per-task"),
    ("cpus_per_gpu", "--cpus-per-gpu"),
    ("mem_per_gpu", "--mem-per-gpu"),
    ("gpu_bind", "--gpu-bind"),
    ("cpu_bind", "--cpu-bind"),
    ("cpu_bind", "--cpu_bind"),
    ("mem_bind", "--mem-bind"),
    ("mem_bind", "--mem_bind"),
    ("distribution", "--distribution"),
    ("distribution", "-m"),
    ("hint", "--hint"),
];

// Every first-class service-level `x-slurm` field that the renderer turns into
// an `srun` flag, paired with each spelling. `time_limit` is intentionally
// absent: it is advisory and never rendered onto the `srun` command line.
const FIRST_CLASS_SERVICE_SLURM_FLAGS: &[(&str, &str)] = &[
    ("nodes", "--nodes"),
    ("nodes", "-N"),
    ("ntasks", "--ntasks"),
    ("ntasks", "-n"),
    ("ntasks_per_node", "--ntasks-per-node"),
    ("cpus_per_task", "--cpus-per-task"),
    ("cpus_per_task", "-c"),
    ("gres", "--gres"),
    ("gpus", "--gpus"),
    ("gpus", "-G"),
    ("gpus_per_node", "--gpus-per-node"),
    ("gpus_per_task", "--gpus-per-task"),
    ("cpus_per_gpu", "--cpus-per-gpu"),
    ("mem_per_gpu", "--mem-per-gpu"),
    ("gpu_bind", "--gpu-bind"),
    ("cpu_bind", "--cpu-bind"),
    ("cpu_bind", "--cpu_bind"),
    ("mem_bind", "--mem-bind"),
    ("mem_bind", "--mem_bind"),
    ("distribution", "--distribution"),
    ("distribution", "-m"),
    ("hint", "--hint"),
];

// Raw options that contradict a typed field of the same scope (sbatch(1) and
// srun(1)): `--mem`, `--mem-per-cpu` and `--mem-per-gpu` are mutually
// exclusive; `--ntasks-per-gpu` is not compatible with `--gpus-per-task` or
// `--ntasks-per-node`; `--hint` prevents user-specified core, socket and
// thread layout options.
const TYPED_RAW_CONFLICTS: &[(&str, &[&str])] = &[
    ("mem", &["--mem-per-cpu"]),
    ("mem_per_gpu", &["--mem-per-cpu"]),
    ("gpus_per_task", &["--ntasks-per-gpu"]),
    ("ntasks_per_node", &["--ntasks-per-gpu"]),
    (
        "hint",
        &[
            "--ntasks-per-core",
            "--threads-per-core",
            "--cores-per-socket",
            "--sockets-per-node",
            "--extra-node-info",
            "-B",
        ],
    ),
];

// Long option names from the sbatch(1) and srun(1) manuals (Slurm
// documentation fetched 2026-10-06), plus legacy underscore spellings and the
// Pyxis SPANK options. Slurm parses options with getopt_long, which accepts any
// unique prefix, so an abbreviation such as `--exclus` would bypass the
// full-spelling guards above; abbreviations of these names are rejected.
const SBATCH_LONG_OPTIONS: &[&str] = &[
    "--account",
    "--acctg-freq",
    "--array",
    "--batch",
    "--bb",
    "--bbf",
    "--begin",
    "--chdir",
    "--cluster-constraint",
    "--clusters",
    "--comment",
    "--consolidate-segments",
    "--constraint",
    "--container",
    "--container-id",
    "--container-type",
    "--contiguous",
    "--core-spec",
    "--cores-per-socket",
    "--cpu-freq",
    "--cpus-per-gpu",
    "--cpus-per-task",
    "--deadline",
    "--delay-boot",
    "--dependency",
    "--distribution",
    "--error",
    "--exclude",
    "--exclusive",
    "--export",
    "--export-file",
    "--extra",
    "--extra-node-info",
    "--get-user-env",
    "--gid",
    "--gpu-bind",
    "--gpu-freq",
    "--gpus",
    "--gpus-per-node",
    "--gpus-per-socket",
    "--gpus-per-task",
    "--gres",
    "--gres-flags",
    "--help",
    "--hint",
    "--hold",
    "--ignore-pbs",
    "--input",
    "--job-name",
    "--kill-on-invalid-dep",
    "--licenses",
    "--mail-type",
    "--mail-user",
    "--mcs-label",
    "--mem",
    "--mem-bind",
    "--mem_bind",
    "--mem-per-cpu",
    "--mem-per-gpu",
    "--mem-update",
    "--mincpus",
    "--network",
    "--nice",
    "--no-kill",
    "--no-requeue",
    "--nodefile",
    "--nodelist",
    "--nodes",
    "--ntasks",
    "--ntasks-per-core",
    "--ntasks-per-gpu",
    "--ntasks-per-node",
    "--ntasks-per-socket",
    "--oom-kill-step",
    "--open-mode",
    "--output",
    "--overcommit",
    "--oversubscribe",
    "--parsable",
    "--partition",
    "--prefer",
    "--priority",
    "--profile",
    "--propagate",
    "--qos",
    "--quiet",
    "--reboot",
    "--requeue",
    "--reservation",
    "--resources",
    "--resv-ports",
    "--segment",
    "--signal",
    "--sockets-per-node",
    "--spread-job",
    "--spread-segments",
    "--stepmgr",
    "--switches",
    "--test-only",
    "--thread-spec",
    "--threads-per-core",
    "--time",
    "--time-min",
    "--tmp",
    "--tres-bind",
    "--tres-per-task",
    "--uid",
    "--usage",
    "--use-min-nodes",
    "--verbose",
    "--version",
    "--wait",
    "--wait-all-nodes",
    "--wckey",
    "--wrap",
];
const SRUN_LONG_OPTIONS: &[&str] = &[
    "--account",
    "--acctg-freq",
    "--async",
    "--bb",
    "--bbf",
    "--bcast",
    "--bcast-exclude",
    "--begin",
    "--chdir",
    "--cluster-constraint",
    "--clusters",
    "--comment",
    "--compress",
    "--consolidate-segments",
    "--constraint",
    "--container",
    "--container-id",
    "--container-type",
    "--contiguous",
    "--core-spec",
    "--cores-per-socket",
    "--cpu-bind",
    "--cpu_bind",
    "--cpu-freq",
    "--cpus-per-gpu",
    "--cpus-per-task",
    "--deadline",
    "--delay-boot",
    "--dependency",
    "--disable-status",
    "--distribution",
    "--epilog",
    "--error",
    "--exact",
    "--exclude",
    "--exclusive",
    "--export",
    "--external-launcher",
    "--extra",
    "--extra-node-info",
    "--gpu-bind",
    "--gpu-freq",
    "--gpus",
    "--gpus-per-node",
    "--gpus-per-socket",
    "--gpus-per-task",
    "--gres",
    "--gres-flags",
    "--help",
    "--het-group",
    "--hint",
    "--hold",
    "--ignore-signals",
    "--immediate",
    "--input",
    "--job-name",
    "--jobid",
    "--kill-on-bad-exit",
    "--label",
    "--licenses",
    "--mail-type",
    "--mail-user",
    "--mcs-label",
    "--mem",
    "--mem-bind",
    "--mem_bind",
    "--mem-per-cpu",
    "--mem-per-gpu",
    "--mem-update",
    "--mincpus",
    "--mpi",
    "--msg-timeout",
    "--multi-prog",
    "--network",
    "--nice",
    "--no-allocate",
    "--no-kill",
    "--nodefile",
    "--nodelist",
    "--nodes",
    "--ntasks",
    "--ntasks-per-core",
    "--ntasks-per-gpu",
    "--ntasks-per-node",
    "--ntasks-per-socket",
    "--oom-kill-step",
    "--open-mode",
    "--output",
    "--overcommit",
    "--overlap",
    "--oversubscribe",
    "--parsable",
    "--partition",
    "--prefer",
    "--preserve-env",
    "--priority",
    "--profile",
    "--prolog",
    "--propagate",
    "--pty",
    "--qos",
    "--quiet",
    "--quit-on-interrupt",
    "--reboot",
    "--relative",
    "--reservation",
    "--resources",
    "--resv-ports",
    "--segment",
    "--send-libs",
    "--signal",
    "--slurmd-debug",
    "--sockets-per-node",
    "--spread-job",
    "--spread-segments",
    "--stepmgr",
    "--switches",
    "--task-epilog",
    "--task-prolog",
    "--test-only",
    "--thread-spec",
    "--threads",
    "--threads-per-core",
    "--time",
    "--time-min",
    "--tmp",
    "--treewidth",
    "--tres-bind",
    "--tres-per-task",
    "--unbuffered",
    "--usage",
    "--use-min-nodes",
    "--verbose",
    "--version",
    "--wait",
    "--wait-for-children",
    "--wckey",
    "--x11",
];
const PYXIS_LONG_OPTIONS: &[&str] = &[
    "--container-image",
    "--container-mounts",
    "--container-workdir",
    "--container-name",
    "--container-save",
    "--container-mount-home",
    "--no-container-mount-home",
    "--container-remap-root",
    "--no-container-remap-root",
    "--container-entrypoint",
    "--no-container-entrypoint",
    "--container-entrypoint-log",
    "--container-writable",
    "--container-readonly",
    "--container-env",
];

/// Returns the full option names `flag` abbreviates, when it is not itself a
/// known option name but a prefix of one or more.
fn abbreviated_long_option(flag: &str, is_srun: bool) -> Option<Vec<&'static str>> {
    let table = if is_srun {
        SRUN_LONG_OPTIONS
    } else {
        SBATCH_LONG_OPTIONS
    };
    let known = table.iter().chain(PYXIS_LONG_OPTIONS);
    if known.clone().any(|name| *name == flag) {
        return None;
    }
    let matches: Vec<&'static str> = known
        .filter(|name| name.starts_with(flag))
        .copied()
        .collect();
    (!matches.is_empty()).then_some(matches)
}

/// The first typed field in `set_fields` that `flag` contradicts.
fn typed_raw_conflict(flag: &str, set_fields: &[&'static str]) -> Option<&'static str> {
    TYPED_RAW_CONFLICTS
        .iter()
        .find(|(typed, flags)| set_fields.contains(typed) && flags.contains(&flag))
        .map(|(typed, _)| *typed)
}

pub(super) struct SubmitArgConflictContext<'a> {
    pub(super) submit_args: &'a [String],
    pub(super) has_mem: bool,
    pub(super) has_mem_per_gpu: bool,
    pub(super) has_gpus_per_task: bool,
    pub(super) has_ntasks_per_node: bool,
    pub(super) has_hint: bool,
    pub(super) has_after_job: bool,
    pub(super) has_email_notify: bool,
}

pub(super) struct ExtraSrunArgConflictContext<'a> {
    pub(super) extra_srun_args: &'a [String],
    pub(super) has_mem_per_gpu: bool,
    pub(super) has_gpus_per_task: bool,
    pub(super) has_ntasks_per_node: bool,
    pub(super) has_hint: bool,
    pub(super) has_mpi: bool,
}

pub(super) fn validate_submit_arg_conflicts(ctx: &SubmitArgConflictContext<'_>) -> Result<()> {
    let field = "x-slurm.submit_args";
    let tokens = submit_tokens(ctx.submit_args, field)?;
    let set_fields = [
        ("mem", ctx.has_mem),
        ("mem_per_gpu", ctx.has_mem_per_gpu),
        ("gpus_per_task", ctx.has_gpus_per_task),
        ("ntasks_per_node", ctx.has_ntasks_per_node),
        ("hint", ctx.has_hint),
    ]
    .into_iter()
    .filter_map(|(name, set)| set.then_some(name))
    .collect::<Vec<_>>();
    inspect_options(&tokens, field, false, |index, flag, _| {
        if let Some(typed_field) = typed_raw_conflict(flag, &set_fields) {
            return Err(raw_error(
                field,
                index,
                format!(
                    "x-slurm.{typed_field} cannot be combined with raw {flag}; Slurm treats the two as mutually exclusive"
                ),
                format!("Keep either x-slurm.{typed_field} or {flag}."),
            ));
        }
        if let Some((typed_field, _)) = FIRST_CLASS_TOP_LEVEL_SLURM_FLAGS
            .iter()
            .find(|(_, owned)| *owned == flag)
        {
            let typed_field = if matches!(flag, "--dependency" | "-d") {
                if ctx.has_after_job {
                    "after_job"
                } else {
                    "dependency"
                }
            } else {
                typed_field
            };
            return Err(raw_error(
                field,
                index,
                format!(
                    "x-slurm.{typed_field} cannot be combined with raw {flag}; {flag} is planner-owned"
                ),
                format!("Use x-slurm.{typed_field} instead."),
            ));
        }
        if ctx.has_email_notify && matches!(flag, "--mail-type" | "--mail-user") {
            return Err(raw_error(
                field,
                index,
                "x-slurm.notify.email cannot be combined with raw --mail-type/--mail-user submit args",
                "Use x-slurm.notify.email for the recipient and notification events.",
            ));
        }
        if matches!(
            flag,
            "--wrap" | "--test-only" | "--help" | "--usage" | "--version" | "-h" | "-V"
        ) {
            return Err(raw_error(
                field,
                index,
                format!("raw {flag} replaces or bypasses the generated batch script"),
                "Use service command or script fields; omit raw options that prevent the managed batch script from running.",
            ));
        }
        Ok(())
    })?;
    Ok(())
}

pub(super) fn validate_extra_srun_arg_conflicts(
    ctx: &ExtraSrunArgConflictContext<'_>,
    service_name: &str,
) -> Result<()> {
    let field = format!("services.{service_name}.x-slurm.extra_srun_args");
    let tokens = srun_tokens(ctx.extra_srun_args, &field)?;
    let set_fields = [
        ("mem_per_gpu", ctx.has_mem_per_gpu),
        ("gpus_per_task", ctx.has_gpus_per_task),
        ("ntasks_per_node", ctx.has_ntasks_per_node),
        ("hint", ctx.has_hint),
    ]
    .into_iter()
    .filter_map(|(name, set)| set.then_some(name))
    .collect::<Vec<_>>();
    inspect_options(&tokens, &field, true, |index, flag, _| {
        if let Some(typed_field) = typed_raw_conflict(flag, &set_fields) {
            return Err(raw_error(
                &field,
                index,
                format!(
                    "service '{service_name}' x-slurm.{typed_field} cannot be combined with raw {flag}; Slurm treats the two as mutually exclusive"
                ),
                format!("Keep either services.{service_name}.x-slurm.{typed_field} or {flag}."),
            ));
        }
        if let Some((typed_field, _)) = FIRST_CLASS_SERVICE_SLURM_FLAGS
            .iter()
            .find(|(_, owned)| *owned == flag)
        {
            return Err(raw_error(
                &field,
                index,
                format!(
                    "service '{service_name}' x-slurm.{typed_field} cannot be combined with raw {flag}; {flag} is planner-owned"
                ),
                format!("Use services.{service_name}.x-slurm.{typed_field} instead."),
            ));
        }
        if ctx.has_mpi && flag == "--mpi" {
            return Err(raw_error(
                &field,
                index,
                format!(
                    "service '{service_name}' sets both x-slurm.mpi and x-slurm.extra_srun_args with --mpi; use one service-level MPI source"
                ),
                format!("Use services.{service_name}.x-slurm.mpi instead."),
            ));
        }
        if flag == "--mpi"
            && (ctx.extra_srun_args[index] == "--mpi=list"
                || (ctx.extra_srun_args[index] == "--mpi"
                    && ctx
                        .extra_srun_args
                        .get(index + 1)
                        .is_some_and(|value| value == "list")))
        {
            return Err(raw_error(
                &field,
                index,
                "raw --mpi=list lists MPI plugins instead of launching the service",
                "Use service x-slurm.mpi to select MPI; run srun --mpi=list separately to inspect available plugins.",
            ));
        }
        if let Some(help) = managed_srun_help(flag) {
            return Err(raw_error(
                &field,
                index,
                if matches!(flag, "--dependency" | "-d") {
                    format!("raw {flag} has no effect on a job step inside an allocation")
                } else {
                    format!("raw {flag} overrides the managed service launcher")
                },
                help,
            ));
        }
        Ok(())
    })?;
    Ok(())
}

fn managed_srun_help(flag: &str) -> Option<&'static str> {
    match flag {
        "--exclusive" => Some(
            "Omit --exclusive: it conflicts with the generated --overlap needed for concurrent service steps. Use top-level x-slurm.submit_args for allocation exclusivity.",
        ),
        "--job-name" | "-J" => {
            Some("Use the service name; hpc-compose assigns the step name for job tracking.")
        }
        "--nodelist" | "--nodefile" | "-w" | "-F" | "--exclude" | "-x" => {
            Some("Use service x-slurm.placement to select nodes within the managed allocation.")
        }
        "--chdir" | "-D" => Some("Use the service working_dir field."),
        "--export" | "--export-file" | "--container-env" => {
            Some("Use the service environment field.")
        }
        "--container-image" | "--container" | "--container-id" => {
            Some("Use the service image field and runtime.backend.")
        }
        "--container-mounts" => Some("Use the service volumes field."),
        "--container-workdir" => Some("Use the service working_dir field."),
        "--container-entrypoint" | "--no-container-entrypoint" | "--multi-prog" => Some(
            "Use service command, entrypoint, or script fields to define the managed service command.",
        ),
        "--output" | "-o" | "--error" | "-e" | "--input" | "-i" | "--open-mode" => Some(
            "Use hpc-compose logs and the service's managed output; omit raw I/O redirection options.",
        ),
        "--task-prolog" | "--task-epilog" | "--prolog" | "--epilog" => {
            Some("Use service x-slurm.prologue, x-slurm.epilogue, or x-slurm.hooks.")
        }
        "--dependency" | "-d" => Some(
            "srun ignores --dependency for steps inside an allocation. Order services with depends_on; use top-level x-slurm.after_job for a dependency on another job.",
        ),
        "--async"
        | "--no-allocate"
        | "-Z"
        | "--jobid"
        | "--het-group"
        | "--external-launcher"
        | "--pty"
        | "--test-only"
        | "--help"
        | "-h"
        | "--usage"
        | "--version"
        | "-V" => Some(
            "Omit this option; services must run synchronously under the managed srun process in the job's allocation.",
        ),
        _ => None,
    }
}

/// Unknown raw scheduler behavior prevents resource proofs. Metadata has no
/// resource effect. Repeating the generated step --exact/--overlap is harmless;
/// everything else stays conservative, including raw MPI.
pub(crate) fn raw_options_are_opaque(submit_args: &[String], extra_srun_args: &[String]) -> bool {
    let inspect = |tokens: Result<Vec<RawToken>>, field: &str, is_srun: bool| {
        tokens
            .and_then(|tokens| inspect_options(&tokens, field, is_srun, |_, _, _| Ok(())))
            .unwrap_or(true)
    };
    inspect(
        submit_tokens(submit_args, "submit_args"),
        "submit_args",
        false,
    ) || inspect(
        srun_tokens(extra_srun_args, "extra_srun_args"),
        "extra_srun_args",
        true,
    )
}

/// Whether the raw `submit_args` directives contain the long option `flag`
/// (for example `--exclusive`, with or without a value). Malformed directives
/// count as not containing it; validation reports them separately.
pub(crate) fn submit_args_contain_option(submit_args: &[String], flag: &str) -> bool {
    let field = "x-slurm.submit_args";
    let mut found = false;
    let _ = submit_tokens(submit_args, field).and_then(|tokens| {
        inspect_options(&tokens, field, false, |_, option, _| {
            found |= option == flag;
            Ok(())
        })
    });
    found
}

/// The full sbatch long option that `flag` names or uniquely abbreviates
/// (`--part` -> `--partition`), as Slurm's getopt_long resolves it.
pub(crate) fn complete_sbatch_option(flag: &str) -> Option<&'static str> {
    if let Some(name) = SBATCH_LONG_OPTIONS.iter().find(|name| **name == flag) {
        return Some(name);
    }
    let mut matches = SBATCH_LONG_OPTIONS
        .iter()
        .filter(|name| name.starts_with(flag));
    let first = matches.next()?;
    matches.next().is_none().then_some(*first)
}

/// One option lexed from raw `submit_args` or `extra_srun_args`, with its
/// value when it takes one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RawOption {
    /// Entry index in the raw list.
    pub index: usize,
    /// Option name as written (`--begin`, `-w`); abbreviations are rejected
    /// by validation, so names are complete.
    pub flag: String,
    /// Attached or separate value.
    pub value: Option<String>,
}

/// Lexes raw options for lint rules. Malformed entries yield no options;
/// validation reports them separately.
pub(crate) fn raw_options(args: &[String], is_srun: bool) -> Vec<RawOption> {
    let field = if is_srun {
        "extra_srun_args"
    } else {
        "x-slurm.submit_args"
    };
    let tokens = if is_srun {
        srun_tokens(args, field)
    } else {
        submit_tokens(args, field)
    };
    let mut options = Vec::new();
    let lexed = tokens.and_then(|tokens| {
        inspect_options(&tokens, field, is_srun, |index, flag, value| {
            options.push(RawOption {
                index,
                flag: flag.to_string(),
                value: value.map(str::to_string),
            });
            Ok(())
        })
    });
    if lexed.is_err() {
        options.clear();
    }
    options
}

fn raw_error(
    field: &str,
    index: usize,
    message: impl Into<String>,
    help: impl Into<String>,
) -> anyhow::Error {
    SpecError::InvalidRawSlurmOption {
        field: format!("{field}[{index}]"),
        message: message.into(),
        help_text: help.into(),
    }
    .into()
}

fn submit_tokens(args: &[String], field: &str) -> Result<Vec<RawToken>> {
    let mut tokens = Vec::new();
    for (index, line) in args.iter().enumerate() {
        validate_raw_size(line, field, index)?;
        let tokens_before = tokens.len();
        // Slurm's directive lexer removes quotes/backslashes and treats an
        // unescaped # outside quotes as a comment, even inside a token. It
        // performs no shell expansion, substitution, or command evaluation.
        let mut value = String::new();
        let mut quote = None;
        let mut escaped = false;
        let mut started = false;
        for (column, ch) in line.char_indices() {
            if quote.is_none() && ch.is_ascii_whitespace() && !(escaped && ch == ' ') {
                if started {
                    push_token(&mut tokens, std::mem::take(&mut value), field, index)?;
                    started = false;
                }
                escaped = false;
            } else if escaped {
                value.push(ch);
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
                started = true;
            } else if let Some((delimiter, _)) = quote {
                if ch == delimiter {
                    quote = None;
                } else {
                    value.push(ch);
                }
            } else if matches!(ch, '\'' | '"') {
                quote = Some((ch, column));
                started = true;
            } else if ch == '#' {
                break;
            } else {
                value.push(ch);
                started = true;
            }
        }
        if let Some((_, column)) = quote {
            return Err(raw_error(
                field,
                index,
                format!("unclosed quote at byte {}", column + 1),
                "Close the quote within this submit_args entry.",
            ));
        }
        if escaped {
            return Err(raw_error(
                field,
                index,
                "dangling backslash at the end of the directive",
                "Escape a literal backslash with another backslash, or remove it.",
            ));
        }
        if started {
            push_token(&mut tokens, value, field, index)?;
        }
        // A pasted '#SBATCH --exclusive' or '# --mem=4G' lexes to nothing and
        // would render as an inert directive line, so the option silently
        // disappears.
        if tokens.len() == tokens_before {
            return Err(raw_error(
                field,
                index,
                "entry contains no Slurm option (it is empty or only a comment)",
                "Remove the entry, or write the option without a leading '#'; Slurm never applies a commented directive.",
            ));
        }
    }
    Ok(tokens)
}

fn srun_tokens(args: &[String], field: &str) -> Result<Vec<RawToken>> {
    let mut tokens = Vec::with_capacity(args.len().min(MAX_RAW_TOKENS));
    for (index, arg) in args.iter().enumerate() {
        validate_raw_size(arg, field, index)?;
        push_token(&mut tokens, arg.clone(), field, index)?;
    }
    Ok(tokens)
}

fn validate_raw_size(value: &str, field: &str, index: usize) -> Result<()> {
    if index >= MAX_RAW_TOKENS || value.len() > MAX_RAW_ARGUMENT_BYTES {
        return Err(raw_error(
            field,
            index,
            "raw Slurm options exceed the inspection limit",
            "Use at most 4096 entries or tokens and at most 65536 bytes per entry.",
        ));
    }
    Ok(())
}

fn push_token(tokens: &mut Vec<RawToken>, value: String, field: &str, index: usize) -> Result<()> {
    if value.is_empty() {
        return Err(raw_error(
            field,
            index,
            "empty raw Slurm argument",
            "Remove the empty argument; use --option= for an explicitly empty option value.",
        ));
    }
    if tokens.len() >= MAX_RAW_TOKENS {
        return Err(raw_error(
            field,
            index,
            "too many raw Slurm option tokens",
            "Use at most 4096 raw Slurm option tokens.",
        ));
    }
    tokens.push(RawToken { value, index });
    Ok(())
}

fn inspect_options(
    tokens: &[RawToken],
    field: &str,
    is_srun: bool,
    mut visit: impl FnMut(usize, &str, Option<&str>) -> Result<()>,
) -> Result<bool> {
    let mut cursor = 0;
    let mut opaque = false;
    while let Some(token) = tokens.get(cursor) {
        cursor += 1;
        if token.value == "--" || !token.value.starts_with('-') || token.value == "-" {
            return Err(raw_error(
                field,
                token.index,
                "expected a Slurm option, not a command, option terminator, or standalone value",
                "Put commands in service command or script fields. Write optional Slurm option values as --option=value; required values may be separate arguments.",
            ));
        }
        if token.value.starts_with("--") {
            let (flag, attached) = token
                .value
                .split_once('=')
                .map_or((token.value.as_str(), false), |(name, _)| (name, true));
            if flag.chars().any(char::is_whitespace) {
                return Err(raw_error(
                    field,
                    token.index,
                    "whitespace in a literal Slurm option name",
                    "Use separate extra_srun_args entries for an option and its value, or use --option=value.",
                ));
            }
            if let Some(full_names) = abbreviated_long_option(flag, is_srun) {
                return Err(raw_error(
                    field,
                    token.index,
                    format!("raw {flag} abbreviates {}", full_names.join(" or ")),
                    "Write the full Slurm option name; abbreviated options bypass hpc-compose's option checks.",
                ));
            }
            let arity = option_value(flag, is_srun);
            let value = if attached {
                token.value.split_once('=').map(|(_, value)| value)
            } else {
                separate_value(tokens, cursor, arity)
            };
            visit(token.index, flag, value)?;
            opaque |= !(is_metadata_option(flag)
                || (is_srun && !attached && matches!(flag, "--exact" | "--overlap")));
            if !attached {
                consume_value(tokens, &mut cursor, field, token.index, flag, arity)?;
            }
        } else {
            // Slurm accepts clustered no-argument short options (-vN2).
            // Stop at an option taking a value: its entire tail is that value.
            for (offset, ch) in token.value[1..].char_indices() {
                let flag = format!("-{ch}");
                let arity = option_value(&flag, is_srun);
                let tail = &token.value[1 + offset + ch.len_utf8()..];
                let value = match arity {
                    OptionValue::None => None,
                    _ if !tail.is_empty() => Some(tail),
                    _ => separate_value(tokens, cursor, arity),
                };
                visit(token.index, &flag, value)?;
                opaque = true;
                if arity != OptionValue::None {
                    if tail.is_empty() {
                        consume_value(tokens, &mut cursor, field, token.index, &flag, arity)?;
                    }
                    break;
                }
            }
        }
    }
    Ok(opaque)
}

fn is_metadata_option(flag: &str) -> bool {
    matches!(
        flag,
        "--comment" | "--wckey" | "--mail-type" | "--mail-user"
    )
}

fn option_value(flag: &str, is_srun: bool) -> OptionValue {
    if matches!(flag, "--wait" | "-W") {
        return if is_srun {
            OptionValue::Required
        } else {
            OptionValue::None
        };
    }
    if matches!(
        flag,
        "--overlap"
            | "--exact"
            | "--oversubscribe"
            | "-s"
            | "--overcommit"
            | "-O"
            | "--verbose"
            | "-v"
            | "--quiet"
            | "-Q"
            | "--requeue"
            | "--no-requeue"
            | "--hold"
            | "-H"
            | "--parsable"
            | "--label"
            | "-l"
            | "--unbuffered"
            | "-u"
            | "--disable-status"
            | "-X"
            | "--wait-for-children"
            | "--help"
            | "-h"
            | "--version"
            | "-V"
            | "--no-allocate"
            | "-Z"
    ) {
        return OptionValue::None;
    }
    if matches!(
        flag,
        "--exclusive"
            | "--get-user-env"
            | "--nice"
            | "--immediate"
            | "-I"
            | "--kill-on-bad-exit"
            | "-K"
            | "--no-kill"
            | "-k"
            | "--bcast"
            | "--x11"
    ) {
        return OptionValue::Optional;
    }
    // The small set of known value options prevents flag-looking metadata
    // values from being reinterpreted as options. Unknown site/plugin options
    // may take an ordinary following value; their effects remain opaque.
    if is_metadata_option(flag)
        || FIRST_CLASS_TOP_LEVEL_SLURM_FLAGS
            .iter()
            .chain(FIRST_CLASS_SERVICE_SLURM_FLAGS)
            .any(|(_, known)| *known == flag)
        || matches!(
            flag,
            "--mpi"
                | "--begin"
                | "-b"
                | "--network"
                | "--clusters"
                | "-M"
                | "--wckey"
                | "--mem-per-cpu"
                | "--cpu-freq"
                | "--gpu-freq"
                | "--gres-flags"
                | "--ntasks-per-core"
                | "--ntasks-per-socket"
                | "--threads-per-core"
                | "--sockets-per-node"
                | "--cores-per-socket"
                | "--switches"
                | "--bb"
                | "--bbf"
                | "--export"
                | "--export-file"
        )
    {
        OptionValue::Required
    } else {
        OptionValue::Unknown
    }
}

/// The value `consume_value` would take from the next token, if any.
fn separate_value(tokens: &[RawToken], cursor: usize, arity: OptionValue) -> Option<&str> {
    let next = tokens.get(cursor)?;
    match arity {
        OptionValue::Required => Some(next.value.as_str()),
        OptionValue::Unknown if !next.value.starts_with('-') => Some(next.value.as_str()),
        _ => None,
    }
}

fn consume_value(
    tokens: &[RawToken],
    cursor: &mut usize,
    field: &str,
    index: usize,
    flag: &str,
    arity: OptionValue,
) -> Result<()> {
    match arity {
        OptionValue::Required => {
            if *cursor == tokens.len() {
                return Err(raw_error(
                    field,
                    index,
                    format!("raw {flag} is missing its value"),
                    "Provide the option value in the same directive or as the next literal srun argument.",
                ));
            }
            *cursor += 1;
        }
        OptionValue::Unknown
            if tokens
                .get(*cursor)
                .is_some_and(|next| !next.value.starts_with('-')) =>
        {
            *cursor += 1;
        }
        // getopt requires an optional value to be attached to its option.
        OptionValue::None | OptionValue::Optional | OptionValue::Unknown => {}
    }
    Ok(())
}
