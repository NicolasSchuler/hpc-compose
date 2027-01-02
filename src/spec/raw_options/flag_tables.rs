//! Static `sbatch`, `srun`, and Pyxis option tables and conflict metadata.

/// Arity classification for a raw Slurm option flag.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OptionValue {
    None,
    Required,
    Optional,
    Unknown,
}

// Every first-class top-level `slurm` field that the renderer turns into an
// sbatch flag, paired with each `sbatch` spelling (long form plus short form
// where Slurm has one). These flags are planner-owned even when the typed field
// is omitted: allowing a raw value would desynchronize the validated plan from
// the rendered scheduler request. `mail-user`/`mail-type` are intentionally
// absent because they derive from `slurm.notify`, which has its own guard.
pub(super) const FIRST_CLASS_TOP_LEVEL_SLURM_FLAGS: &[(&str, &str)] = &[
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
    ("dependency", "--dependency"),
    ("dependency", "-d"),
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

// Every first-class service-level `slurm` field that the renderer turns into
// an `srun` flag, paired with each spelling. `time_limit` is intentionally
// absent: it is advisory and never rendered onto the `srun` command line.
pub(super) const FIRST_CLASS_SERVICE_SLURM_FLAGS: &[(&str, &str)] = &[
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
pub(super) fn abbreviated_long_option(flag: &str, is_srun: bool) -> Option<Vec<&'static str>> {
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
pub(super) fn typed_raw_conflict(flag: &str, set_fields: &[&'static str]) -> Option<&'static str> {
    TYPED_RAW_CONFLICTS
        .iter()
        .find(|(typed, flags)| set_fields.contains(typed) && flags.contains(&flag))
        .map(|(typed, _)| *typed)
}

/// Returns actionable help prose when a raw `srun` flag overrides a managed
/// `hpc-compose` concern.
pub(super) fn managed_srun_help(flag: &str) -> Option<&'static str> {
    match flag {
        "--exclusive" => Some(
            "Omit --exclusive: it conflicts with the generated --overlap needed for concurrent service steps. Use top-level slurm.submit_args for allocation exclusivity.",
        ),
        "--job-name" | "-J" => {
            Some("Use the service name; hpc-compose assigns the step name for job tracking.")
        }
        "--nodelist" | "--nodefile" | "-w" | "-F" | "--exclude" | "-x" => {
            Some("Use service slurm.placement to select nodes within the managed allocation.")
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
            Some("Use service slurm.prologue, slurm.epilogue, or slurm.hooks.")
        }
        "--dependency" | "-d" => Some(
            "srun ignores --dependency for steps inside an allocation. Order services with depends_on; use top-level slurm.dependency for a dependency on another job.",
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

/// Returns whether a flag only annotates metadata with zero scheduling or
/// resource effect.
pub(super) fn is_metadata_option(flag: &str) -> bool {
    matches!(
        flag,
        "--comment" | "--wckey" | "--mail-type" | "--mail-user"
    )
}

/// Classifies the option-argument arity of `flag` for `sbatch` or `srun`.
pub(super) fn option_value(flag: &str, is_srun: bool) -> OptionValue {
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
