//! The catalog rules over lexed shell text. Each rule names the script kinds
//! it applies to; `checked` reports exactly those.

use super::directives::{Directive, MalformedDirective, directives};
use super::lexer::{Command, Script, Separator, display, lex};
use super::{Allocation, ScriptKind, ShellFinding};
use crate::memory::parse_slurm_memory_request_bytes;
use crate::spec::parse_slurm_time_limit;

use ScriptKind::{Batch, Driver, Prepare, Service, Setup};

/// Commands that start job steps or ranks.
const LAUNCHERS: &[&str] = &[
    "srun",
    "mpirun",
    "mpiexec",
    "mpiexec.hydra",
    "orterun",
    "aprun",
    "jsrun",
    "ibrun",
    "prun",
    "charmrun",
];
/// Slurm query commands.
const QUERIES: &[&str] = &["squeue", "sacct", "sinfo", "sstat"];
/// Node-local roots for temporary state.
const NODE_LOCAL: &[&str] = &[
    "/tmp",
    "/dev/shm",
    "$TMPDIR",
    "${TMPDIR",
    "$SLURM_TMPDIR",
    "${SLURM_TMPDIR",
    "/local",
    "/lscratch",
    "$LOCAL",
    "${LOCAL",
];
/// Scratch roots that sites purge by file age.
const PURGED_ROOTS: &[&str] = &[
    "$SCRATCH",
    "${SCRATCH",
    "$WORK",
    "${WORK",
    "/scratch",
    "/lustre",
    "/gpfs",
];
/// Roots of shared parallel storage.
const SHARED_ROOTS: &[&str] = &[
    "$SCRATCH",
    "${SCRATCH",
    "$WORK",
    "${WORK",
    "$PROJECT",
    "${PROJECT",
    "/scratch",
    "/lustre",
    "/gpfs",
    "$HOME",
    "${HOME",
    "~",
];
/// Build and install commands that belong in image preparation.
const BUILD_COMMANDS: &[&str] = &[
    "make",
    "cmake",
    "ninja",
    "gcc",
    "g++",
    "gfortran",
    "icc",
    "icpc",
    "icx",
    "icpx",
    "ifort",
    "ifx",
    "mpicc",
    "mpicxx",
    "mpif90",
    "mpifort",
    "nvcc",
    "configure",
];
/// Third-party packages that misread an inherited `SLURM_GTIDS`.
const GTIDS_PACKAGES: &[&str] = &[
    "abaqus",
    "ansys",
    "fluent",
    "cfx5solve",
    "starccm+",
    "comsol",
    "mapdl",
];
/// Interactive tools.
const INTERACTIVE: &[&str] = &[
    "jupyter",
    "jupyter-lab",
    "jupyter-notebook",
    "ipython",
    "code-server",
];
/// Network servers that take a bind address.
const SERVERS: &[&str] = &[
    "jupyter",
    "jupyter-lab",
    "jupyter-notebook",
    "code-server",
    "tensorboard",
    "streamlit",
    "uvicorn",
    "gunicorn",
    "flask",
    "mlflow",
    "ray",
];
/// Large task counts where unrestricted core dumps flood storage (AP-J35).
const MANY_TASKS: u32 = 256;
/// Polling interval, in seconds, below which a scheduler query loop is tight.
const MIN_POLL_SECONDS: u64 = 60;

type Rule = fn(&Ctx, &mut Vec<ShellFinding>);

/// Every rule, the catalog entries it can report, and the script kinds it
/// applies to.
const RULES: &[(Rule, &[&str], &[ScriptKind])] = &[
    (inert_directives, &["AP-A01"], &[Batch]),
    (malformed_directives, &["AP-A02"], &[Batch]),
    (shebang, &["AP-A03"], &[Batch]),
    (shell_syntax_in_directives, &["AP-A04"], &[Batch]),
    (directive_values, &["AP-A05"], &[Batch]),
    (begin_clock_time, &["AP-A08"], &[Batch, Driver]),
    (export_none, &["AP-A33"], &[Batch]),
    (export_list, &["AP-A34"], &[Batch, Driver]),
    (no_memory_request, &["AP-B01"], &[Batch]),
    (memory_zero, &["AP-B06"], &[Batch]),
    (tool_memory_literal, &["AP-B08"], &[Batch, Service, Setup]),
    (no_time_limit, &["AP-C03"], &[Batch]),
    (minutes_seconds_time, &["AP-C06"], &[Batch]),
    (no_launcher, &["AP-D01", "AP-D02"], &[Batch]),
    (mpirun_hostfile, &["AP-D08"], &[Batch, Service, Setup]),
    (gtids_packages, &["AP-D10"], &[Batch, Service, Setup]),
    (layout_without_per_node, &["AP-D11"], &[Batch]),
    (
        slurm_variable_without_option,
        &["AP-D19"],
        &[Batch, Service],
    ),
    (cpus_per_node_as_integer, &["AP-D20"], &[Batch, Service]),
    (
        thread_counts,
        &["AP-D27", "AP-D28", "AP-D29", "AP-E10"],
        &[Batch],
    ),
    (
        self_pinning_under_binding,
        &["AP-E03"],
        &[Batch, Setup, Service],
    ),
    (oversubscribe, &["AP-E30"], &[Batch]),
    (profiling_placement, &["AP-E32"], &[Batch, Service]),
    (node_lists, &["AP-E35"], &[Batch]),
    (background_without_wait, &["AP-F01"], &[Batch, Service]),
    (sequential_partial_steps, &["AP-F02"], &[Batch]),
    (wait_as_delay, &["AP-F06"], &[Batch, Service, Setup, Driver]),
    (nohup_disown, &["AP-F07"], &[Batch, Service, Setup]),
    (node_local_without_trap, &["AP-F13"], &[Batch]),
    (masked_step_failure, &["AP-F14"], &[Batch]),
    (failing_exit_status, &["AP-F15"], &[Batch]),
    (stale_resize_environment, &["AP-F28"], &[Batch, Setup]),
    (interactive_tools, &["AP-F32"], &[Batch]),
    (submission_loops, &["AP-G01"], &[Driver, Batch, Setup]),
    (array_directives, &["AP-G05", "AP-G06", "AP-G08"], &[Batch]),
    (unchained_stages, &["AP-G10"], &[Driver, Batch, Setup]),
    (
        fragile_job_ids,
        &["AP-G12"],
        &[Driver, Batch, Setup, Service],
    ),
    (query_loops, &["AP-G19"], &[Driver, Batch, Setup, Service]),
    (queries_in_job, &["AP-G20"], &[Batch, Service]),
    (
        workflow_engine_rates,
        &["AP-G21"],
        &[Driver, Batch, Service],
    ),
    (marker_file_waits, &["AP-G22"], &[Driver, Batch, Setup]),
    (
        nested_submission,
        &["AP-G23", "AP-G24"],
        &[Batch, Service, Setup],
    ),
    (
        self_resubmission,
        &["AP-G28"],
        &[Batch, Service, Setup, Driver],
    ),
    (
        launch_loops,
        &["AP-G40", "AP-G41"],
        &[Batch, Setup, Service],
    ),
    (environment_not_set_up, &["AP-H01"], &[Batch]),
    (unversioned_modules, &["AP-H13"], &[Batch, Setup]),
    (shell_not_initialized, &["AP-H04"], &[Batch]),
    (
        unpinned_installs,
        &["AP-H12"],
        &[Batch, Service, Setup, Prepare, Driver],
    ),
    (
        user_installs,
        &["AP-H15"],
        &[Batch, Service, Setup, Prepare],
    ),
    (
        single_package_installs,
        &["AP-H16"],
        &[Batch, Service, Setup, Prepare],
    ),
    (
        native_build_flags,
        &["AP-H20"],
        &[Batch, Service, Setup, Prepare],
    ),
    (builds_in_job, &["AP-H23"], &[Batch, Service, Setup]),
    (node_local_environment, &["AP-H35"], &[Batch, Setup]),
    (docker_in_job, &["AP-H37"], &[Batch, Service, Setup, Driver]),
    (broadcast_names, &["AP-I13"], &[Batch, Setup, Service]),
    (extract_keeps_mtimes, &["AP-I17"], &[Batch, Service, Setup]),
    (
        touch_to_evade_purge,
        &["AP-I19"],
        &[Batch, Service, Setup, Driver],
    ),
    (shared_tree_scans, &["AP-I26"], &[Batch, Service, Setup]),
    (serial_merge, &["AP-I29"], &[Batch, Setup]),
    (unchecked_cd_source, &["AP-J06"], &[Batch, Setup, Service]),
    (
        unguarded_rm,
        &["AP-J07"],
        &[Batch, Service, Setup, Prepare, Driver],
    ),
    (
        continuations,
        &["AP-J09"],
        &[Batch, Service, Setup, Prepare, Driver],
    ),
    (own_path, &["AP-J15"], &[Batch]),
    (buffered_python, &["AP-J23"], &[Batch]),
    (discarded_output, &["AP-J24"], &[Batch]),
    (
        weakened_security,
        &["AP-J30"],
        &[Batch, Service, Setup, Prepare, Driver],
    ),
    (open_servers, &["AP-J31"], &[Batch, Service, Setup]),
    (core_dumps, &["AP-J35"], &[Batch, Service]),
    (
        mining_layout,
        &["AP-A10", "AP-B15", "AP-C12", "AP-F08"],
        &[Batch],
    ),
    (non_mpi_tasks, &["AP-D35"], &[Batch]),
    (literal_rank_counts, &["AP-D09"], &[Batch, Service, Setup]),
    (gpu_without_request, &["AP-B03"], &[Batch]),
    (gpu_ranks_unassigned, &["AP-E18"], &[Batch]),
    (
        concurrent_step_limits,
        &["AP-D22", "AP-D25"],
        &[Batch, Setup],
    ),
    (submission_bursts, &["AP-G02"], &[Driver, Batch, Setup]),
    (framework_caches, &["AP-I05"], &[Batch]),
    (shared_output_files, &["AP-I33"], &[Batch, Setup, Service]),
];

pub(super) fn checked(kind: ScriptKind) -> Vec<&'static str> {
    let mut codes = RULES
        .iter()
        .filter(|(_, _, kinds)| kinds.contains(&kind))
        .flat_map(|(_, codes, _)| codes.iter().copied())
        .collect::<Vec<_>>();
    codes.sort_unstable();
    codes.dedup();
    codes
}

/// Code the scan cannot read, which can hide what an absence rule looks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Opaque {
    /// `source` or `.` of another file.
    Sourced,
    /// `eval` of a computed string.
    Eval,
    /// A wrapper script run directly or as the payload of a launcher.
    Wrapper,
    /// A command word held in a variable (`$CMD`, `"${cmd[@]}"`).
    Computed,
    /// A template whose placeholders are filled in before submission.
    Template,
    /// An interpreter program (`python train.py`) whose code is not read.
    Program,
    /// A site module that may set up the shell (`module load anaconda3`
    /// initializes conda on many sites).
    Module,
}

use Opaque::{Computed, Eval, Module, Program, Sourced, Template, Wrapper};

/// Launcher options that take no value, so the next word is not theirs.
const LAUNCHER_FLAGS: &[&str] = &[
    "-u",
    "--unbuffered",
    "-l",
    "--label",
    "--exclusive",
    "--exact",
    "--overlap",
    "-v",
    "--verbose",
    "--pty",
    "-K",
    "-Q",
    "--quiet",
    "--oversubscribe",
    "--report-bindings",
    "--allow-run-as-root",
    "--display-map",
    "-q",
    "--multi-prog",
    "--no-kill",
    "-k",
    "--use-hwthread-cpus",
    "--tag-output",
    "--timestamp-output",
    "-W",
];
/// Interpreters whose program file is a separate, unread file.
const INTERPRETERS: &[&str] = &[
    "python", "python3", "Rscript", "julia", "perl", "ruby", "node",
];

/// The program a command runs and the words after it: the command itself,
/// or the payload after `exec`, `time` or a launcher's options (option values
/// given as separate words are skipped; `--` ends the options).
fn program_of(command: &Command) -> Option<(&str, &[String])> {
    let name = command.name()?;
    let base = command.base_name().unwrap_or(name);
    if base != "exec" && !LAUNCHERS.contains(&base) {
        return Some((name, command.args()));
    }
    let args = command.args();
    let mut index = 0;
    while let Some(word) = args.get(index) {
        if word == "--" {
            return args
                .get(index + 1)
                .map(|program| (program.as_str(), &args[index + 2..]));
        }
        if !word.starts_with('-') {
            return Some((word.as_str(), &args[index + 1..]));
        }
        // `--ntasks=8` and `-n8` carry their value; `-n 8` does not.
        let attached = word.contains('=') || (!word.starts_with("--") && word.len() > 2);
        // srun's `-q` (--qos) and `-W` (--wait) take values; mpirun's do not.
        let flag = LAUNCHER_FLAGS.contains(&word.as_str())
            && !(base == "srun" && matches!(word.as_str(), "-q" | "-W"));
        let takes_value = !attached && !flag;
        index += if takes_value { 2 } else { 1 };
    }
    None
}

/// The program file an interpreter command runs (`python -u train.py` ->
/// `train.py`), unless the code is inline (`python -c`, `Rscript -e`).
fn interpreted_file<'a>(program: &str, rest: &'a [String]) -> Option<&'a str> {
    let base = program.rsplit('/').next().unwrap_or(program);
    if !INTERPRETERS
        .iter()
        .any(|interpreter| base.starts_with(interpreter))
    {
        return None;
    }
    if rest
        .iter()
        .any(|word| matches!(word.as_str(), "-c" | "-e" | "-m"))
    {
        return None;
    }
    rest.iter()
        .find(|word| !word.starts_with('-'))
        .map(String::as_str)
}

/// A program that looks like a compiled binary: a path to a build output
/// rather than an interpreter, shell or script.
fn compiled_program(program: &str) -> bool {
    let base = program.rsplit('/').next().unwrap_or(program);
    let script = [".py", ".sh", ".R", ".jl", ".pl", ".rb", ".js"]
        .iter()
        .any(|suffix| base.ends_with(suffix));
    let interpreter =
        INTERPRETERS.iter().any(|name| base.starts_with(name)) || SHELLS.contains(&base);
    !script
        && !interpreter
        && (program.starts_with("./")
            || program.contains("/bin/")
            || program.contains("build/")
            || base.ends_with(".x")
            || base.ends_with(".exe"))
}

/// Sourced files that only activate a Python or conda environment, and
/// `eval` of a shell hook; neither can hide what the absence rules look for.
fn transparent_environment(command: &Command) -> bool {
    match command.name() {
        Some("source" | ".") => command.args().first().is_some_and(|file| {
            file == "activate" || file.ends_with("/activate") || file.ends_with("activate.sh")
        }),
        Some("eval") => command
            .words
            .iter()
            .any(|word| word.contains("shell.") && word.contains("hook")),
        _ => false,
    }
}

/// Placeholder syntax of script generators (ERB/brew, Jinja, Mustache, CK).
const TEMPLATE_MARKERS: &[&str] = &["<%", "{{", "{%", "$<<"];

/// Rules that report a missing directive or setting, which a template's
/// placeholders can supply; their findings on templates become undetermined.
const TEMPLATE_ABSENCE_RULES: &[&str] =
    &["AP-A10", "AP-B01", "AP-C03", "AP-C12", "AP-D28", "AP-F08"];

/// Directive rules, which a template's placeholders can satisfy.
const DIRECTIVE_RULES: &[&str] = &[
    "AP-A01", "AP-A04", "AP-A05", "AP-A08", "AP-A10", "AP-A34", "AP-B01", "AP-B06", "AP-B15",
    "AP-C03", "AP-C06", "AP-C12", "AP-D11", "AP-D28", "AP-E30", "AP-E35", "AP-F08", "AP-G06",
    "AP-G08", "AP-J24",
];

/// Rules that report something missing, and the unread code that could
/// supply it or, as well, introduce the problem (a sourced file can run
/// `set +e`). When such code is present the outcome is undetermined, whether
/// or not the rule fired: neither "detected" nor "not detected" would be
/// established. (AP-J23 keeps Python's default buffering as a proxy and so
/// does not list `Program`.)
const UNDETERMINED_BY: &[(&str, &[Opaque])] = &[
    ("AP-A33", &[Sourced, Eval]),
    ("AP-C12", &[Sourced, Eval, Wrapper, Computed, Program]),
    ("AP-D01", &[Sourced, Eval, Wrapper, Computed]),
    ("AP-D02", &[Sourced, Eval, Wrapper, Computed]),
    ("AP-D10", &[Sourced, Eval]),
    ("AP-D28", &[Sourced, Eval, Wrapper, Program]),
    ("AP-D35", &[Wrapper, Computed, Program]),
    ("AP-E10", &[Sourced, Eval, Wrapper]),
    ("AP-E18", &[Sourced, Eval, Wrapper, Computed, Program]),
    ("AP-F01", &[Eval]),
    ("AP-F08", &[Sourced, Eval]),
    ("AP-F13", &[Sourced, Eval]),
    ("AP-F14", &[Sourced, Eval]),
    ("AP-F28", &[Sourced, Eval]),
    ("AP-G05", &[Sourced, Eval, Wrapper, Computed, Program]),
    ("AP-G28", &[Sourced, Eval]),
    ("AP-H01", &[Sourced, Eval]),
    ("AP-H04", &[Sourced, Eval, Module]),
    ("AP-I05", &[Sourced, Eval, Wrapper]),
    ("AP-J06", &[Sourced, Eval]),
    ("AP-J07", &[Sourced, Eval]),
    ("AP-J23", &[Sourced, Eval, Wrapper]),
];

const SHELLS: &[&str] = &["sh", "bash", "zsh", "dash", "ksh"];

fn template_marker(text: &str) -> Option<&'static str> {
    TEMPLATE_MARKERS
        .iter()
        .find(|marker| text.contains(*marker))
        .copied()
}

fn is_script_path(word: &str) -> bool {
    let base = word.rsplit('/').next().unwrap_or(word);
    base.ends_with(".sh") || base.ends_with(".bash")
}

/// The opaque parts of a script, with their line and a description.
fn opaque_parts(ctx: &Ctx) -> Vec<(Opaque, String)> {
    let mut parts = Vec::new();
    if let Some(marker) = template_marker(ctx.text) {
        parts.push((
            Template,
            format!(
                "the file is a template (placeholders such as {marker}) filled in before submission"
            ),
        ));
    }
    for command in ctx.commands() {
        let Some(name) = command.name() else { continue };
        let args = command.args();
        let line = command.line;
        if transparent_environment(command) {
            continue;
        }
        if matches!(name, "source" | ".") {
            let file = args.first().map_or("a file", String::as_str);
            parts.push((
                Sourced,
                format!("sources {file} at line {line}, which is not read"),
            ));
            continue;
        }
        if name == "eval" {
            parts.push((Eval, format!("evaluates a computed command at line {line}")));
            continue;
        }
        if matches!(command.base_name(), Some("module" | "ml"))
            && let Some(module) = args.iter().find(|word| {
                let lower = word.to_ascii_lowercase();
                ["conda", "mamba", "miniforge"]
                    .iter()
                    .any(|name| lower.contains(name))
            })
        {
            parts.push((
                Module,
                format!("loads the module {module} at line {line}, which may initialize conda"),
            ));
            continue;
        }
        let Some((program, rest)) = program_of(command) else {
            continue;
        };
        let program_base = program.rsplit('/').next().unwrap_or(program);
        // `bash -c '...'` runs inline text; `bash file` runs a wrapper.
        let inline = rest
            .iter()
            .any(|word| word.starts_with('-') && !word.starts_with("--") && word.contains('c'));
        let script = if is_script_path(program) {
            Some(program)
        } else if SHELLS.contains(&program_base) && !inline {
            rest.iter()
                .find(|word| !word.starts_with('-'))
                .map(String::as_str)
        } else {
            None
        };
        if program.starts_with('$') {
            parts.push((
                Computed,
                format!("runs a command held in a variable ({program}) at line {line}"),
            ));
        } else if let Some(script) = script {
            parts.push((
                Wrapper,
                format!("runs the script {script} at line {line}, which is not read"),
            ));
        } else if let Some(file) = interpreted_file(program, rest) {
            parts.push((
                Program,
                format!("runs the program {file} at line {line}, whose code is not read"),
            ));
        }
    }
    parts
}

/// One rule's result on one script.
pub(super) struct RuleOutcome {
    pub(super) code: &'static str,
    pub(super) detected: bool,
    /// Why a rule that found nothing cannot conclude; empty when it can.
    pub(super) undetermined: Vec<String>,
}

/// Findings plus the outcome of every rule checked for `kind`.
pub(super) fn report(
    text: &str,
    kind: ScriptKind,
    allocation: &Allocation,
) -> (Vec<ShellFinding>, Vec<RuleOutcome>) {
    let (mut findings, ctx) = run(text, kind, allocation);
    let opaque = opaque_parts(&ctx);
    let template = opaque.iter().any(|(part, _)| *part == Template);
    findings.retain(|finding| {
        let code = finding.code.as_str();
        let hidden = UNDETERMINED_BY
            .iter()
            .find(|(rule, _)| *rule == code)
            .is_some_and(|(_, hidden_by)| opaque.iter().any(|(part, _)| hidden_by.contains(part)));
        let template_absence = template && TEMPLATE_ABSENCE_RULES.contains(&code);
        !(hidden || template_absence)
    });
    let outcomes = checked(kind)
        .into_iter()
        .map(|code| {
            let detected = findings.iter().any(|finding| finding.code == code);
            let undetermined = if detected {
                Vec::new()
            } else {
                let hidden_by = UNDETERMINED_BY
                    .iter()
                    .find(|(rule, _)| *rule == code)
                    .map_or(&[][..], |(_, hidden_by)| *hidden_by);
                opaque
                    .iter()
                    .filter(|(part, _)| {
                        hidden_by.contains(part)
                            || (*part == Template && DIRECTIVE_RULES.contains(&code))
                    })
                    .map(|(_, reason)| display(reason))
                    .collect()
            };
            RuleOutcome {
                code,
                detected,
                undetermined,
            }
        })
        .collect();
    (findings, outcomes)
}

/// Findings only; like [`report`], without the findings that unread code
/// leaves undetermined.
pub(super) fn scan(text: &str, kind: ScriptKind, allocation: &Allocation) -> Vec<ShellFinding> {
    report(text, kind, allocation).0
}

fn run<'a>(
    text: &'a str,
    kind: ScriptKind,
    allocation: &Allocation,
) -> (Vec<ShellFinding>, Ctx<'a>) {
    let script = lex(text);
    let (directives, malformed) = if kind == Batch {
        directives(text)
    } else {
        (Vec::new(), Vec::new())
    };
    let allocation = if kind == Batch {
        batch_allocation(&directives)
    } else {
        allocation.clone()
    };
    let ctx = Ctx {
        text,
        kind,
        script,
        directives,
        malformed,
        allocation,
    };
    let mut findings = Vec::new();
    for (rule, _, kinds) in RULES {
        if kinds.contains(&kind) {
            rule(&ctx, &mut findings);
        }
    }
    findings.sort_by(|left, right| left.line.cmp(&right.line).then(left.code.cmp(&right.code)));
    findings.dedup();
    (findings, ctx)
}

struct Ctx<'a> {
    text: &'a str,
    kind: ScriptKind,
    script: Script,
    directives: Vec<Directive>,
    malformed: Vec<MalformedDirective>,
    allocation: Allocation,
}

impl Ctx<'_> {
    fn commands(&self) -> impl Iterator<Item = &Command> {
        self.script.commands.iter()
    }

    fn named<'b>(&'b self, names: &'b [&str]) -> impl Iterator<Item = &'b Command> {
        self.commands().filter(move |command| {
            command
                .base_name()
                .is_some_and(|name| names.contains(&name))
        })
    }

    /// A directive sbatch reads (before the first command).
    fn directive(&self, flag: &str) -> Option<&Directive> {
        self.directives
            .iter()
            .rev()
            .find(|directive| !directive.inert && directive.flag == flag)
    }

    fn has_directive(&self, flag: &str) -> bool {
        self.directive(flag).is_some()
    }

    /// Whether `set -e` is in effect for `target`: from the shebang (or the
    /// inline shell's flags) and the last `set -e`/`set +e` of the same
    /// script before it. Options set inside function bodies are ignored,
    /// since the function may never be called.
    fn errexit_at(&self, target: &Command) -> bool {
        let mut enabled = match target.inline {
            Some((_, errexit)) => errexit,
            None => self.script.shebang.as_deref().is_some_and(|line| {
                line.split_whitespace()
                    .skip(1)
                    .any(|flag| short_flag_has(flag, 'e'))
            }),
        };
        let scope = target.inline.map(|(number, _)| number);
        for command in &self.script.commands {
            if std::ptr::eq(command, target) {
                break;
            }
            if command.base_name() != Some("set")
                || command.in_function
                || command.inline.map(|(number, _)| number) != scope
            {
                continue;
            }
            let args = command.args();
            for (index, arg) in args.iter().enumerate() {
                let option = args.get(index + 1).map(String::as_str);
                if short_flag_has(arg, 'e') || (arg == "-o" && option == Some("errexit")) {
                    enabled = true;
                } else if plus_flag_has(arg, 'e') || (arg == "+o" && option == Some("errexit")) {
                    enabled = false;
                }
            }
        }
        enabled
    }

    /// Whether the script mentions `name` anywhere (words, assignments).
    fn mentions(&self, name: &str) -> bool {
        self.text.contains(name)
    }

    fn first_launch_line(&self) -> Option<usize> {
        self.commands()
            .find(|command| is_launch(command))
            .map(|command| command.line)
    }
}

/// `+e`, `+eu`: options switched off.
fn plus_flag_has(arg: &str, letter: char) -> bool {
    arg.strip_prefix('+').is_some_and(|rest| {
        !rest.is_empty() && rest.chars().all(|ch| ch.is_ascii_alphabetic()) && rest.contains(letter)
    })
}

fn short_flag_has(arg: &str, letter: char) -> bool {
    arg.strip_prefix('-').is_some_and(|rest| {
        !rest.starts_with('-')
            && !rest.is_empty()
            && rest.chars().all(|ch| ch.is_ascii_alphabetic())
            && rest.contains(letter)
    })
}

fn is_launch(command: &Command) -> bool {
    command
        .base_name()
        .is_some_and(|name| LAUNCHERS.contains(&name))
}

fn finding(
    code: &str,
    line: usize,
    message: impl Into<String>,
    recommendation: &str,
) -> ShellFinding {
    ShellFinding {
        code: code.to_string(),
        line,
        message: display(&message.into()),
        recommendation: recommendation.to_string(),
    }
}

fn batch_allocation(directives: &[Directive]) -> Allocation {
    let value = |flag: &str| {
        directives
            .iter()
            .rev()
            .find(|directive| !directive.inert && directive.flag == flag)
            .and_then(|directive| directive.value.clone())
    };
    let has = |flag: &str| {
        directives
            .iter()
            .any(|directive| !directive.inert && directive.flag == flag)
    };
    let number = |flag: &str| {
        value(flag).and_then(|value| {
            value
                .split(['-', ':'])
                .next()
                .and_then(|first| first.trim().parse::<u32>().ok())
        })
    };
    let gres_gpu = value("--gres").is_some_and(|gres| gres.contains("gpu"));
    Allocation {
        nodes: number("--nodes"),
        tasks: number("--ntasks").or_else(|| {
            Some(number("--ntasks-per-node")?.saturating_mul(number("--nodes").unwrap_or(1)))
        }),
        cpus_per_task: number("--cpus-per-task"),
        ntasks_per_node: number("--ntasks-per-node"),
        gpus: gres_gpu
            || ["--gpus", "--gpus-per-node", "--gpus-per-task"]
                .iter()
                .any(|flag| has(flag)),
        memory: ["--mem", "--mem-per-cpu", "--mem-per-gpu"]
            .iter()
            .any(|flag| has(flag)),
        exclusive: has("--exclusive"),
        cpu_bind: None,
        export_none: value("--export").is_some_and(|value| {
            let first = value.split(',').next().unwrap_or("");
            first.eq_ignore_ascii_case("NONE") || first.eq_ignore_ascii_case("NIL")
        }),
    }
}

/// Groups of commands that make up one top-level loop each (condition and body).
fn loop_regions<'a>(ctx: &'a Ctx<'_>) -> Vec<Vec<&'a Command>> {
    let mut regions = Vec::new();
    let mut current: Vec<&Command> = Vec::new();
    for command in ctx.commands() {
        if command.loop_depth > 0 {
            current.push(command);
        } else if !current.is_empty() {
            regions.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        regions.push(current);
    }
    regions
}

// ---------------------------------------------------------------- directives

fn inert_directives(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if let Some(directive) = ctx.directives.iter().find(|directive| directive.inert) {
        out.push(finding(
            "AP-A01",
            directive.line,
            format!(
                "#SBATCH {} comes after the first command, so sbatch ignores it",
                directive.flag
            ),
            "Move every #SBATCH line above the first command of the script.",
        ));
    }
}

fn malformed_directives(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for line in &ctx.malformed {
        out.push(finding(
            "AP-A02",
            line.line,
            format!("'{}' is not read as a directive (sbatch needs exactly '#SBATCH ' at the start)", line.text),
            "Write the prefix as '#SBATCH' followed by a space, or delete the line if it is meant as a comment.",
        ));
    }
}

fn shebang(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    match ctx.script.shebang.as_deref() {
        None => out.push(finding(
            "AP-A03",
            1,
            "the batch script has no #! interpreter line on its first line, which sbatch requires",
            "Start the script with #!/bin/bash.",
        )),
        Some(line) if line.contains("/sh") && !line.contains("bash") => {
            let bashisms = ctx.commands().any(|command| {
                command
                    .words
                    .iter()
                    .any(|word| word == "[[" || word.starts_with("source"))
                    || command.name() == Some("source")
            });
            if bashisms {
                out.push(finding(
                    "AP-A03",
                    1,
                    format!("'{line}' selects a POSIX shell, but the script uses bash features ([[ or source)"),
                    "Use #!/bin/bash for scripts that use bash features.",
                ));
            }
        }
        _ => {}
    }
}

fn shell_syntax_in_directives(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for directive in ctx.directives.iter().filter(|directive| !directive.inert) {
        if let Some(value) = &directive.value
            && (value.contains('$') || value.contains('`') || value.starts_with('~'))
            && template_marker(value).is_none()
        {
            out.push(finding(
                "AP-A04",
                directive.line,
                format!("{}={value} contains shell syntax, which sbatch does not expand in an #SBATCH line", directive.flag),
                "Pass the value on the sbatch command line, or use filename patterns such as %u, %x and %j.",
            ));
        }
    }
}

fn directive_values(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for flag in ["--mem", "--mem-per-cpu", "--mem-per-gpu"] {
        if let Some(directive) = ctx.directive(flag)
            && let Some(value) = &directive.value
            && !value.contains('$')
            && parse_slurm_memory_request_bytes(value).is_none_or(|_| value.contains('.'))
        {
            out.push(finding(
                "AP-A05",
                directive.line,
                format!("{flag}={value} is not a memory size Slurm accepts (a whole number with K, M, G or T)"),
                "Write a whole number with a unit, for example 1536M instead of 1.5G.",
            ));
        }
    }
    if let Some(directive) = ctx.directive("--time")
        && let Some(value) = &directive.value
        && !value.contains('$')
        && parse_slurm_time_limit(value).is_err()
    {
        out.push(finding(
            "AP-A05",
            directive.line,
            format!("--time={value} is not a time format Slurm accepts"),
            "Use minutes, MM:SS, HH:MM:SS or D-HH:MM:SS.",
        ));
    }
}

fn begin_clock_time(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let clock = |value: &str| {
        let parts = value.split(':').collect::<Vec<_>>();
        (2..=3).contains(&parts.len())
            && parts.iter().all(|part| {
                (1..=2).contains(&part.len()) && part.chars().all(|ch| ch.is_ascii_digit())
            })
    };
    for directive in ctx.directives.iter().filter(|directive| !directive.inert) {
        if directive.flag == "--begin" && directive.value.as_deref().is_some_and(clock) {
            out.push(finding(
                "AP-A08",
                directive.line,
                format!(
                    "--begin={} is a clock time without a date",
                    directive.value.as_deref().unwrap_or("")
                ),
                "Give a date and time or now+<offset>.",
            ));
        }
    }
    for command in ctx.named(&["sbatch"]) {
        if let Some(value) = command.flag_value(&["--begin", "-b"])
            && clock(value)
        {
            out.push(finding(
                "AP-A08",
                command.line,
                format!("sbatch --begin={value} is a clock time without a date"),
                "Give a date and time or now+<offset>.",
            ));
        }
    }
}

fn export_none(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.allocation.export_none
        && ctx.named(&["srun"]).next().is_some()
        && !ctx.mentions("SLURM_EXPORT_ENV")
        && !ctx
            .named(&["srun"])
            .any(|command| command.flag_value(&["--export"]).is_some())
        && let Some(directive) = ctx.directive("--export")
    {
        out.push(finding(
            "AP-A33",
            directive.line,
            "--export=NONE also reaches every srun step through SLURM_EXPORT_ENV, so the steps do not see the environment the script builds",
            "Set export SLURM_EXPORT_ENV=ALL after building the environment, or pass srun --export=ALL.",
        ));
    }
}

fn export_list(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let restricted = |value: &str| {
        let first = value.split(',').next().unwrap_or("").trim();
        !value.is_empty()
            && !["ALL", "NONE", "NIL"]
                .iter()
                .any(|keyword| first.eq_ignore_ascii_case(keyword))
    };
    for directive in ctx.directives.iter().filter(|directive| !directive.inert) {
        if directive.flag == "--export" && directive.value.as_deref().is_some_and(restricted) {
            out.push(finding(
                "AP-A34",
                directive.line,
                format!("--export={} lists variables without ALL or NONE, so only those variables (and SLURM_*) reach the job", directive.value.as_deref().unwrap_or("")),
                "Start the list with ALL, or use NONE and build the environment in the script.",
            ));
        }
    }
    for command in ctx.named(&["sbatch"]) {
        if let Some(value) = command.flag_value(&["--export"])
            && restricted(value)
        {
            out.push(finding(
                "AP-A34",
                command.line,
                format!("sbatch --export={value} lists variables without ALL or NONE"),
                "Start the list with ALL, or use NONE and build the environment in the script.",
            ));
        }
    }
}

fn no_memory_request(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if !ctx.allocation.memory && !ctx.allocation.exclusive {
        out.push(finding(
            "AP-B01",
            1,
            "the script requests no memory (--mem, --mem-per-cpu or --mem-per-gpu), so the site default applies",
            "Request the memory the job needs, measured from an earlier run.",
        ));
    }
}

fn memory_zero(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if let Some(directive) = ctx.directive("--mem")
        && directive
            .value
            .as_deref()
            .and_then(parse_slurm_memory_request_bytes)
            == Some(0)
        && !ctx.allocation.exclusive
    {
        out.push(finding(
            "AP-B06",
            directive.line,
            "--mem=0 requests all memory of every node, but the nodes are not requested exclusively",
            "Request the memory the job needs, or add --exclusive when it should own whole nodes.",
        ));
    }
}

fn no_time_limit(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if !ctx.has_directive("--time") {
        out.push(finding(
            "AP-C03",
            1,
            "the script sets no --time, so the partition's default time limit applies",
            "Set --time to the expected runtime plus a margin.",
        ));
    }
}

fn minutes_seconds_time(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if let Some(directive) = ctx.directive("--time")
        && let Some(value) = &directive.value
        && let Some((minutes, seconds)) = value.split_once(':')
        && !seconds.contains(':')
        && !minutes.contains('-')
        && seconds.len() == 2
        && minutes
            .parse::<u32>()
            .is_ok_and(|minutes| (1..=99).contains(&minutes))
        && seconds == "00"
    {
        out.push(finding(
            "AP-C06",
            directive.line,
            format!("--time={value} means {minutes} minutes to Slurm (MM:SS)"),
            "Write HH:MM:SS (for example 24:00:00) if hours were meant.",
        ));
    }
}

fn layout_without_per_node(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.allocation.nodes.is_some_and(|nodes| nodes > 1)
        && let Some(directive) = ctx.directive("--ntasks")
        && !ctx.has_directive("--ntasks-per-node")
    {
        out.push(finding(
            "AP-D11",
            directive.line,
            "--ntasks on several nodes without --ntasks-per-node leaves the tasks per node to Slurm",
            "Set --ntasks-per-node so every node gets the intended number of tasks.",
        ));
    }
}

fn array_directives(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let Some(array) = ctx.directive("--array") else {
        return;
    };
    let value = array.value.as_deref().unwrap_or("");
    if !value.contains('%') {
        let count = value.split(',').try_fold(0_u64, |total, item| {
            let (range, step) = item.split_once(':').unwrap_or((item, "1"));
            let step = step.parse::<u64>().ok().filter(|step| *step > 0)?;
            let count = match range.split_once('-') {
                Some((first, last)) => {
                    (last
                        .parse::<u64>()
                        .ok()?
                        .checked_sub(first.parse::<u64>().ok()?)?
                        / step)
                        + 1
                }
                None => {
                    range.parse::<u64>().ok()?;
                    1
                }
            };
            Some(total + count)
        });
        if count.is_some_and(|count| count >= 100) {
            out.push(finding(
                "AP-G06",
                array.line,
                format!(
                    "--array={value} starts {} tasks with no %N limit on how many run at once",
                    count.unwrap_or(0)
                ),
                "Append a concurrency limit, for example 1-500%50.",
            ));
        }
    }
    if !ctx.mentions("SLURM_ARRAY_TASK_ID") {
        out.push(finding(
            "AP-G05",
            array.line,
            "the script is an array job but never reads SLURM_ARRAY_TASK_ID, so every task does the same work",
            "Select each task's input from SLURM_ARRAY_TASK_ID.",
        ));
    }
    for flag in ["--output", "--error"] {
        if let Some(directive) = ctx.directive(flag)
            && let Some(pattern) = &directive.value
            && !pattern.contains("%a")
            && pattern != "/dev/null"
        {
            out.push(finding(
                "AP-G08",
                directive.line,
                format!("{flag}={pattern} has no %a, so the logs of array tasks are not told apart by index"),
                "Name array logs with %A_%a.",
            ));
        }
    }
}

fn discarded_output(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if let Some(directive) = ctx.directive("--output")
        && directive.value.as_deref() == Some("/dev/null")
        && !ctx.has_directive("--mail-type")
    {
        out.push(finding(
            "AP-J24",
            directive.line,
            "--output=/dev/null discards the job's output, and no --mail-type reports how it ended",
            "Keep the output in a file, or at least request mail on failure.",
        ));
    }
}

fn oversubscribe(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if let Some(directive) = ctx.directive("--oversubscribe") {
        out.push(finding(
            "AP-E30",
            directive.line,
            "--oversubscribe lets the job share its CPUs with other jobs, so run times vary with their load",
            "Omit --oversubscribe for work whose run time matters.",
        ));
    }
}

fn node_lists(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for flag in ["--nodelist", "--exclude", "--nodefile"] {
        if let Some(directive) = ctx.directive(flag) {
            out.push(finding(
                "AP-E35",
                directive.line,
                format!(
                    "{flag} names hosts literally instead of describing the nodes the job needs"
                ),
                "Describe nodes with --constraint and the resource request.",
            ));
        }
    }
}

// ------------------------------------------------------------- launch layout

fn no_launcher(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.commands().any(is_launch) {
        return;
    }
    let program = ctx.commands().find(|command| {
        !command.in_function
            && !command.in_substitution
            && !command.args().iter().any(|word| {
                matches!(word.as_str(), "--version" | "-V") || LAUNCHERS.contains(&word.as_str())
            })
            // Inline one-liners (`python -c "import torch; ..."`) are probes.
            && !command
                .args()
                .first()
                .is_some_and(|word| matches!(word.as_str(), "-c" | "-e"))
            && command.base_name().is_some_and(|name| {
                name.starts_with("python")
                    || matches!(name, "Rscript" | "julia" | "java" | "matlab" | "octave")
                    || command.name().is_some_and(|word| word.starts_with("./"))
            })
    });
    let Some(program) = program else { return };
    let parallel = ctx.allocation.nodes.is_some_and(|nodes| nodes > 1)
        || ctx.allocation.tasks.is_some_and(|tasks| tasks > 1);
    if parallel {
        out.push(finding(
            "AP-D01",
            program.line,
            format!("the job requests several tasks or nodes, but '{}' runs once in the batch shell, without srun or an MPI launcher", program.base_name().unwrap_or("")),
            "Start parallel work with srun (or the site's MPI launcher), or request one task on one node.",
        ));
    } else {
        out.push(finding(
            "AP-D02",
            program.line,
            format!(
                "'{}' runs directly in the batch shell, so accounting shows only the batch step",
                program.base_name().unwrap_or("")
            ),
            "Start the main program with srun so sacct and sstat report it as its own step.",
        ));
    }
}

fn sequential_partial_steps(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let Some(tasks) = ctx.allocation.tasks.filter(|tasks| *tasks > 1) else {
        return;
    };
    let sruns = ctx
        .named(&["srun"])
        .filter(|command| !command.in_substitution)
        .collect::<Vec<_>>();
    if sruns.iter().any(|command| command.background) {
        return;
    }
    let partial = sruns
        .iter()
        .filter(|command| {
            command
                .flag_value(&["--ntasks", "-n"])
                .and_then(|value| value.parse::<u32>().ok())
                .is_some_and(|step| step < tasks)
        })
        .collect::<Vec<_>>();
    if partial.len() >= 2 || partial.iter().any(|command| command.loop_depth > 0) {
        out.push(finding(
            "AP-F02",
            partial[0].line,
            format!("srun steps sized below the job's {tasks} tasks run one after another, leaving the rest of the allocation idle"),
            "Run independent steps concurrently (srun --exact ... & for each, then wait), or size the job to one step.",
        ));
    }
}

fn mpirun_hostfile(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["mpirun", "mpiexec", "mpiexec.hydra", "orterun"]) {
        if let Some(value) = command.flag_value(&[
            "-hostfile",
            "--hostfile",
            "-machinefile",
            "--machinefile",
            "-f",
            "--host",
            "-host",
            "-H",
        ]) && !value.contains('$')
        {
            out.push(finding(
                "AP-D08",
                command.line,
                format!("{} gets the fixed host list {value} instead of the job's nodes", command.base_name().unwrap_or("mpirun")),
                "Let the launcher read the allocation (srun, or mpirun with Slurm support), or build the host file from SLURM_JOB_NODELIST.",
            ));
        }
    }
}

fn gtids_packages(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.mentions("SLURM_GTIDS") {
        return;
    }
    if let Some(command) = ctx.named(GTIDS_PACKAGES).next() {
        out.push(finding(
            "AP-D10",
            command.line,
            format!("{} runs with SLURM_GTIDS inherited from the job, which it misreads as its own task layout", command.base_name().unwrap_or("")),
            "unset SLURM_GTIDS before starting the package.",
        ));
    }
}

fn slurm_variable_without_option(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let allocation = &ctx.allocation;
    let checks: [(&str, bool, &str); 3] = [
        (
            "SLURM_CPUS_PER_TASK",
            allocation.cpus_per_task.is_some(),
            "--cpus-per-task",
        ),
        (
            "SLURM_NTASKS_PER_NODE",
            allocation.ntasks_per_node.is_some(),
            "--ntasks-per-node",
        ),
        ("SLURM_MEM_PER_NODE", allocation.memory, "--mem"),
    ];
    for (variable, requested, option) in checks {
        if requested {
            continue;
        }
        let read = ctx.commands().find(|command| {
            command.words.iter().any(|word| {
                (word.contains(&format!("${variable}"))
                    || word.contains(&format!("${{{variable}}}")))
                    && !word.contains(&format!("${{{variable}:-"))
            })
        });
        if let Some(command) = read {
            out.push(finding(
                "AP-D19",
                command.line,
                format!("${variable} is read, but the job never requests {option}, so the variable is unset"),
                "Request the option, or give the read a default such as ${VAR:-1}.",
            ));
        }
    }
}

fn cpus_per_node_as_integer(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.allocation.nodes.is_some_and(|nodes| nodes <= 1) {
        return;
    }
    for command in ctx.commands() {
        let numeric = command.words.iter().any(|word| {
            ["SLURM_JOB_CPUS_PER_NODE", "SLURM_TASKS_PER_NODE"]
                .iter()
                .any(|variable| {
                    word.contains(variable)
                        && (word.starts_with("$((")
                            || word.starts_with("OMP_NUM_THREADS=")
                            || word.contains("(("))
                })
        }) || command.assignments().iter().any(|(name, value)| {
            *name == "OMP_NUM_THREADS"
                && (value.contains("SLURM_JOB_CPUS_PER_NODE")
                    || value.contains("SLURM_TASKS_PER_NODE"))
        });
        if numeric {
            out.push(finding(
                "AP-D20",
                command.line,
                "SLURM_JOB_CPUS_PER_NODE or SLURM_TASKS_PER_NODE is used as a number, but on several nodes it is a list such as 32(x2)",
                "Use SLURM_CPUS_PER_TASK or SLURM_CPUS_ON_NODE for per-task or per-node counts.",
            ));
            return;
        }
    }
}

/// AP-D27, AP-D28, AP-D29 and AP-E10 from exported thread counts.
fn thread_counts(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let exported = ctx
        .commands()
        .flat_map(|command| {
            command
                .assignments()
                .into_iter()
                .map(move |pair| (command, pair))
        })
        .filter(|(_, (name, _))| *name == "OMP_NUM_THREADS")
        .map(|(command, (_, value))| (command, value.to_string()))
        .collect::<Vec<_>>();
    let cpus = ctx.allocation.cpus_per_task;
    match exported.first() {
        None => {
            let tied = ctx.commands().any(|command| {
                !matches!(command.base_name(), Some("echo" | "printf"))
                    && command
                        .args()
                        .iter()
                        .any(|word| word.contains("SLURM_CPUS_PER_TASK"))
            });
            // Interpreted programs (Python, R) are undetermined: their
            // libraries may set threads themselves.
            let compiled = ctx.commands().any(|command| {
                program_of(command).is_some_and(|(program, _)| compiled_program(program))
            });
            if cpus.is_some_and(|cpus| cpus > 1)
                && !tied
                && compiled
                && let Some(directive) = ctx.directive("--cpus-per-task")
            {
                out.push(finding(
                    "AP-D28",
                    directive.line,
                    "--cpus-per-task is above 1, but the script never sets OMP_NUM_THREADS, so OpenMP code picks its own thread count",
                    "export OMP_NUM_THREADS=${SLURM_CPUS_PER_TASK:-1} before launching threaded programs.",
                ));
            }
        }
        Some((command, value)) => {
            let literal = value.parse::<u32>().ok();
            if let (Some(threads), Some(cpus)) = (literal, cpus)
                && threads > cpus
            {
                out.push(finding(
                    "AP-D27",
                    command.line,
                    format!("OMP_NUM_THREADS={threads} is more than --cpus-per-task={cpus}"),
                    "Derive the thread count from SLURM_CPUS_PER_TASK.",
                ));
            }
            if literal.is_some_and(|threads| threads > 1) && cpus.is_none() {
                out.push(finding(
                    "AP-D29",
                    command.line,
                    format!("OMP_NUM_THREADS={value}, but the job requests no --cpus-per-task, so each task keeps one CPU"),
                    "Request --cpus-per-task equal to the thread count.",
                ));
            }
            let threaded =
                literal.is_some_and(|threads| threads > 1) || value.contains("SLURM_CPUS_PER_TASK");
            if threaded
                && ![
                    "OMP_PROC_BIND",
                    "OMP_PLACES",
                    "KMP_AFFINITY",
                    "GOMP_CPU_AFFINITY",
                ]
                .iter()
                .any(|name| ctx.mentions(name))
            {
                out.push(finding(
                    "AP-E10",
                    command.line,
                    "OpenMP threads are set without OMP_PROC_BIND or OMP_PLACES, so they can migrate between the task's cores",
                    "Set OMP_PROC_BIND and OMP_PLACES next to OMP_NUM_THREADS.",
                ));
            }
        }
    }
}

fn self_pinning_under_binding(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    const PINNERS: &[&str] = &["mpirun", "mpiexec", "numactl", "taskset", "likwid-pin"];
    let unbound = |command: &Command| {
        command
            .flag_value(&["--cpu-bind", "--cpu_bind"])
            .is_none_or(|value| !value.contains("none"))
    };
    for command in ctx.named(&["srun"]) {
        let pins = program_of(command)
            .is_some_and(|(word, _)| PINNERS.contains(&word.rsplit('/').next().unwrap_or(word)))
            || command
                .args()
                .windows(2)
                .any(|pair| pair[0] == "-pin" && pair[1] == "on");
        if pins && unbound(command) {
            out.push(finding(
                "AP-E03",
                command.line,
                "srun binds tasks to CPUs while the program it starts pins itself, so the two bindings fight",
                "Add --cpu-bind=none to this srun, or drop the inner pinning.",
            ));
        }
    }
    if ctx.kind == Service
        && let Some(first) = ctx.commands().find(|command| command.name().is_some())
        && first
            .base_name()
            .is_some_and(|name| PINNERS.contains(&name))
        && ctx
            .allocation
            .cpu_bind
            .as_deref()
            .is_none_or(|bind| !bind.contains("none"))
    {
        out.push(finding(
            "AP-E03",
            first.line,
            format!(
                "the service step is bound to CPUs by srun while '{}' pins its own processes",
                first.base_name().unwrap_or("")
            ),
            "Set the service's x-slurm.cpu_bind: none, or drop the inner pinning.",
        ));
    }
}

fn profiling_placement(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.commands() {
        let name = command.base_name().unwrap_or("");
        let counters = name == "likwid-perfctr" && command.flag_value(&["-C", "-c"]).is_none();
        let profiler =
            matches!(name, "ncu" | "nsys" | "vtune" | "perf") && !ctx.allocation.exclusive;
        if counters || profiler {
            out.push(finding(
                "AP-E32",
                command.line,
                if counters {
                    "likwid-perfctr measures without pinning (-C), so counters mix cores"
                        .to_string()
                } else {
                    format!("{name} measures hardware counters on a node other jobs may share")
                },
                "Pin the measured processes and profile on exclusive nodes.",
            ));
            return;
        }
    }
}

// ------------------------------------------------------------- control flow

fn background_without_wait(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let commands = ctx
        .script
        .commands
        .iter()
        .filter(|command| !command.in_function && !command.in_substitution)
        .collect::<Vec<_>>();
    let Some(last_background) = commands.iter().rposition(|command| {
        command.background
            && (ctx.kind == Service || is_launch(command) || command.end == Separator::Background)
    }) else {
        return;
    };
    let later = &commands[last_background + 1..];
    let waited = later
        .iter()
        .any(|command| matches!(command.name(), Some("wait")));
    // A background helper (server, monitor) next to foreground main work is
    // meant to end with the job.
    let foreground_work = later.iter().any(|command| {
        !command.background
            && (is_launch(command)
                || program_of(command).is_some_and(|(program, rest)| {
                    interpreted_file(program, rest).is_some() || program.starts_with("./")
                }))
    });
    if !waited && !foreground_work {
        let command = commands[last_background];
        out.push(finding(
            "AP-F01",
            command.line,
            format!("'{}' runs in the background and nothing waits for it, so it is killed when the script ends", command.base_name().unwrap_or("")),
            "End the script with wait (or wait for the recorded PIDs).",
        ));
    }
}

fn wait_as_delay(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["wait"]) {
        if let Some(argument) = command.args().first() {
            let digits = argument.trim_end_matches(['s', 'm', 'h']);
            let suffixed = digits.len() < argument.len();
            if digits.chars().all(|ch| ch.is_ascii_digit())
                && !digits.is_empty()
                && (suffixed || digits.parse::<u32>().is_ok_and(|value| value < 1000))
            {
                out.push(finding(
                    "AP-F06",
                    command.line,
                    format!("'wait {argument}' waits for a process with that ID, not for {argument} of time"),
                    "Use sleep for a delay; wait takes process IDs or job specs.",
                ));
            }
        }
    }
}

fn nohup_disown(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if let Some(command) = ctx.named(&["nohup", "disown"]).next() {
        out.push(finding(
            "AP-F07",
            command.line,
            format!("'{}' detaches a process from the job, but Slurm still kills it when the job ends, and nothing collects its status", command.base_name().unwrap_or("")),
            "Run the process as a step (srun ... &) and wait for it.",
        ));
    }
}

fn node_local_without_trap(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let trapped = ctx.named(&["trap"]).any(|command| {
        command
            .args()
            .iter()
            .any(|word| matches!(word.as_str(), "EXIT" | "ERR" | "TERM" | "0" | "SIGTERM"))
    });
    if trapped {
        return;
    }
    let writes = ctx.commands().find(|command| {
        command.name() == Some("mktemp")
            || (matches!(command.base_name(), Some("mkdir" | "cp" | "rsync" | "tar"))
                && command
                    .args()
                    .iter()
                    .any(|word| NODE_LOCAL.iter().any(|root| word.starts_with(root))))
            || command.redirects.iter().any(|(operator, target)| {
                operator.contains('>') && NODE_LOCAL.iter().any(|root| target.starts_with(root))
            })
    });
    if let Some(command) = writes {
        out.push(finding(
            "AP-F13",
            command.line,
            "the script creates files on node-local storage but has no trap on EXIT or TERM to remove them when it ends or is cancelled",
            "Add trap 'rm -rf \"$workdir\"' EXIT TERM (with the paths the job creates).",
        ));
    }
}

fn masked_step_failure(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let top = ctx
        .commands()
        .filter(|command| {
            command.loop_depth == 0
                && !command.in_function
                && !command.in_substitution
                && !command.in_condition
        })
        .collect::<Vec<_>>();
    let Some(position) = top.iter().position(|command| {
        is_launch(command)
            && !command.background
            && !command.status_checked()
            && !ctx.errexit_at(command)
    }) else {
        return;
    };
    let rest = &top[position + 1..];
    let propagated = rest.iter().any(|command| {
        command
            .words
            .iter()
            .any(|word| word.contains("$?") || word.contains("PIPESTATUS"))
    });
    if !rest.is_empty() && !propagated {
        out.push(finding(
            "AP-F14",
            top[position].line,
            "the script continues after this step without checking its exit status, so the job's state comes from the last command instead",
            "Use set -euo pipefail, or check the step (srun ... || exit $?).",
        ));
    }
}

fn failing_exit_status(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let Some(last) = ctx
        .commands()
        .filter(|command| {
            command.loop_depth == 0
                && !command.in_function
                && !command.in_substitution
                && !command.in_branch
        })
        .last()
    else {
        return;
    };
    let name = last.base_name().unwrap_or("");
    if name == "exit"
        && last
            .args()
            .first()
            .and_then(|code| code.parse::<i32>().ok())
            .is_some_and(|code| code != 0)
    {
        out.push(finding(
            "AP-F15",
            last.line,
            "the script always ends with a non-zero exit code, so Slurm reports every run as FAILED",
            "Exit with the main computation's status (rc=$?; ...; exit $rc).",
        ));
    } else if matches!(
        name,
        "rm" | "grep" | "diff" | "test" | "[" | "cp" | "mv" | "ls"
    ) && !last.status_checked()
        && ctx.commands().any(is_launch)
        && !ctx.errexit_at(last)
    {
        out.push(finding(
            "AP-F15",
            last.line,
            format!("the script ends with '{name}', whose status becomes the job's state instead of the main computation's"),
            "Save the main computation's status and exit with it, or end cleanup commands with || true.",
        ));
    }
}

fn stale_resize_environment(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let commands = ctx.script.commands.iter().collect::<Vec<_>>();
    let Some(update) = commands.iter().position(|command| {
        command.name() == Some("scontrol")
            && command.args().first().map(String::as_str) == Some("update")
            && command
                .args()
                .iter()
                .any(|word| word.starts_with("NumNodes=") || word.starts_with("NodeList="))
    }) else {
        return;
    };
    for command in &commands[update + 1..] {
        if matches!(command.name(), Some("source" | "."))
            && command.args().iter().any(|word| word.contains("resize"))
        {
            return;
        }
        if command.name() == Some("srun") {
            out.push(finding(
                "AP-F28",
                command.line,
                "srun runs after scontrol update changed the job's nodes, but the script never sources the generated resize script, so SLURM_* still describe the old allocation",
                "source slurm_job_${SLURM_JOB_ID}_resize.sh after the update.",
            ));
            return;
        }
    }
}

fn interactive_tools(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let interactive = ctx.commands().find(|command| {
        command
            .base_name()
            .is_some_and(|name| INTERACTIVE.contains(&name))
            || (command.base_name() == Some("srun")
                && command
                    .args()
                    .iter()
                    .any(|word| word == "--pty" || word.starts_with("--x11")))
    });
    if let Some(command) = interactive {
        out.push(finding(
            "AP-F32",
            command.line,
            "the batch script starts an interactive tool, which holds the allocation while it waits for a user",
            "Use an interactive allocation (salloc, or hpc-compose notebook) for interactive work.",
        ));
    }
}

// ------------------------------------------------------------- submissions

fn submission_loops(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for region in loop_regions(ctx) {
        if let Some(sbatch) = region
            .iter()
            .find(|command| command.base_name() == Some("sbatch"))
        {
            out.push(finding(
                "AP-G01",
                sbatch.line,
                "sbatch runs once per loop iteration, submitting many similar jobs one by one",
                "Submit one job array (sbatch --array) and select the input with SLURM_ARRAY_TASK_ID.",
            ));
        }
    }
}

fn unchained_stages(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let sbatches = ctx.named(&["sbatch"]).collect::<Vec<_>>();
    let captured = sbatches.iter().any(|command| command.in_substitution);
    if sbatches.len() < 2
        || !captured
        || sbatches.iter().any(|command| {
            command.flag_value(&["--dependency", "-d"]).is_some()
                || command.has_flag("--wait")
                || command.has_flag("-W")
        })
    {
        return;
    }
    out.push(finding(
        "AP-G10",
        sbatches[1].line,
        "the script captures one job's ID and then submits further jobs without --dependency, so the stages can run out of order",
        "Chain dependent stages with --dependency=afterok:$jobid.",
    ));
}

fn fragile_job_ids(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["sbatch"]) {
        if let Some(dependency) = command.flag_value(&["--dependency", "-d"])
            && dependency
                .split([':', ','])
                .skip(1)
                .any(|id| !id.is_empty() && id.chars().all(|ch| ch.is_ascii_digit()))
        {
            out.push(finding(
                "AP-G12",
                command.line,
                format!("--dependency={dependency} names a job ID typed by hand"),
                "Capture the ID from sbatch --parsable and pass it on.",
            ));
        }
        if command.in_substitution && !command.has_flag("--parsable") {
            out.push(finding(
                "AP-G12",
                command.line,
                "the job ID is captured from sbatch's full 'Submitted batch job N' message",
                "Use jobid=$(sbatch --parsable ...), which prints only the ID.",
            ));
        }
        if command.has_flag("--parsable") && (command.has_flag("--quiet") || command.has_flag("-Q"))
        {
            out.push(finding(
                "AP-G12",
                command.line,
                "sbatch --parsable with --quiet prints nothing to capture",
                "Drop --quiet when capturing the job ID.",
            ));
        }
    }
}

fn query_loops(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for region in loop_regions(ctx) {
        let query = region.iter().find(|command| {
            command
                .base_name()
                .is_some_and(|name| QUERIES.contains(&name))
                || (command.base_name() == Some("scontrol")
                    && command.args().first().map(String::as_str) == Some("show"))
        });
        let Some(query) = query else { continue };
        let sleeps = region
            .iter()
            .filter(|command| command.base_name() == Some("sleep"))
            .filter_map(|command| command.args().first())
            .map(|value| seconds(value))
            .collect::<Vec<_>>();
        let tight = sleeps.is_empty()
            || sleeps
                .iter()
                .all(|seconds| seconds.is_some_and(|seconds| seconds < MIN_POLL_SECONDS));
        if tight {
            out.push(finding(
                "AP-G19",
                query.line,
                format!("{} runs in a loop {}, putting steady load on the Slurm controller", query.base_name().unwrap_or(""), if sleeps.is_empty() { "without a sleep" } else { "with a short sleep" }),
                "Wait with sbatch --wait or --dependency; if polling is unavoidable, sleep 60 s or more between queries.",
            ));
        }
    }
    for command in ctx.named(&["watch"]) {
        if command
            .args()
            .iter()
            .any(|word| QUERIES.contains(&word.as_str()))
            && command
                .flag_value(&["-n", "--interval"])
                .and_then(seconds)
                .is_none_or(|interval| interval < MIN_POLL_SECONDS)
        {
            out.push(finding(
                "AP-G19",
                command.line,
                "watch re-runs a Slurm query every few seconds",
                "Use watch -n 60 or longer, or wait for the job with sbatch --wait.",
            ));
        }
    }
}

fn seconds(value: &str) -> Option<u64> {
    let (number, unit) = value
        .find(|ch: char| !ch.is_ascii_digit() && ch != '.')
        .map_or((value, ""), |index| value.split_at(index));
    let number = number.parse::<f64>().ok()?;
    let factor = match unit {
        "" | "s" => 1.0,
        "m" => 60.0,
        "h" => 3600.0,
        "d" => 86400.0,
        _ => return None,
    };
    Some((number * factor) as u64)
}

fn queries_in_job(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let query = ctx.commands().find(|command| {
        command
            .base_name()
            .is_some_and(|name| QUERIES.contains(&name))
            || (command.base_name() == Some("scontrol")
                && command.args().first().map(String::as_str) == Some("show")
                && command
                    .args()
                    .get(1)
                    .is_some_and(|what| what.starts_with("job")))
    });
    if let Some(command) = query {
        out.push(finding(
            "AP-G20",
            command.line,
            format!("the job calls {} from inside itself, adding controller load from every running copy", command.base_name().unwrap_or("")),
            "Read the job's own facts from SLURM_* variables; use hpc-compose status or sacct after the job.",
        ));
    }
}

fn workflow_engine_rates(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["snakemake"]) {
        let cluster = command.has_flag("--cluster")
            || command.has_flag("--slurm")
            || command.flag_value(&["--executor", "-e"]) == Some("slurm");
        let jobs = command
            .flag_value(&["--jobs", "-j", "--cores"])
            .and_then(|value| value.parse::<u32>().ok())
            .unwrap_or(0);
        if cluster
            && jobs >= 100
            && !command.has_flag("--max-jobs-per-second")
            && !command.has_flag("--max-status-checks-per-second")
        {
            out.push(finding(
                "AP-G21",
                command.line,
                format!("snakemake may keep {jobs} jobs in flight at its default submission and status-check rates"),
                "Set --max-jobs-per-second and --max-status-checks-per-second (for example 1 and 0.1).",
            ));
        }
    }
}

fn marker_file_waits(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for region in loop_regions(ctx) {
        let marker = region.iter().find(|command| {
            command.in_condition
                && matches!(command.name(), Some("[" | "test" | "[["))
                && command
                    .args()
                    .iter()
                    .any(|word| matches!(word.as_str(), "-f" | "-e" | "-s"))
        });
        if let Some(marker) = marker
            && region
                .iter()
                .any(|command| command.base_name() == Some("sleep"))
        {
            out.push(finding(
                "AP-G22",
                marker.line,
                "the script polls for a marker file to learn that a job finished, which misses failed or cancelled jobs",
                "Wait with sbatch --wait, chain with --dependency, or check the job state with sacct.",
            ));
        }
    }
}

fn nested_submission(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let polls = ctx.commands().any(|command| {
        command
            .base_name()
            .is_some_and(|name| QUERIES.contains(&name))
    });
    for command in ctx.named(&["sbatch"]) {
        if command.has_flag("--test-only") || is_self_submission(command) {
            continue;
        }
        if command.has_flag("--wait") || command.has_flag("-W") || polls {
            out.push(finding(
                "AP-G24",
                command.line,
                "the job submits another job and waits for it, holding its own allocation idle meanwhile",
                "Run the sub-work as srun steps inside this allocation.",
            ));
        } else {
            out.push(finding(
                "AP-G23",
                command.line,
                "the job submits further jobs from a compute node, which some sites forbid",
                "Submit follow-up jobs from the login node with --dependency, unless the site documents self-submission.",
            ));
        }
        return;
    }
}

fn is_self_submission(command: &Command) -> bool {
    command
        .args()
        .iter()
        .any(|word| word == "$0" || word.contains("BASH_SOURCE") || word.contains("${0}"))
        || command
            .flag_value(&["--dependency", "-d"])
            .is_some_and(|value| value.contains("SLURM_JOB_ID") || value.contains("SLURM_JOBID"))
}

fn self_resubmission(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let capped = [
        "SLURM_RESTART_COUNT",
        "MAX_RESTARTS",
        "-lt",
        "-le",
        "-ge",
        "-gt",
    ]
    .iter()
    .any(|needle| ctx.mentions(needle));
    if capped {
        return;
    }
    if let Some(command) = ctx
        .named(&["sbatch"])
        .find(|command| is_self_submission(command))
    {
        out.push(finding(
            "AP-G28",
            command.line,
            "the job resubmits itself with no attempt counter or stop condition, so a failing job repeats without end",
            "Count attempts (for example from SLURM_RESTART_COUNT or a file) and stop after a limit or when the work is done.",
        ));
    }
    if let Some(command) = ctx.commands().find(|command| {
        command.name() == Some("scontrol")
            && command.args().first().map(String::as_str) == Some("requeue")
    }) {
        out.push(finding(
            "AP-G28",
            command.line,
            "scontrol requeue runs with no check of SLURM_RESTART_COUNT, so a failing job is requeued without end",
            "Compare SLURM_RESTART_COUNT with a maximum before requeuing.",
        ));
    }
}

fn launch_loops(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for region in loop_regions(ctx) {
        let launches = region
            .iter()
            .filter(|command| is_launch(command) && !command.in_condition)
            .collect::<Vec<_>>();
        let Some(first) = launches.first() else {
            continue;
        };
        out.push(finding(
            "AP-G40",
            first.line,
            format!(
                "{} starts one step per loop iteration, creating many short steps",
                first.base_name().unwrap_or("")
            ),
            "Process several items per step, or run a task runner inside one step.",
        ));
        let throttled = region.iter().any(|command| {
            (command.name() == Some("wait") && command.args().iter().any(|word| word == "-n"))
                || (command.name() == Some("jobs")
                    && command
                        .args()
                        .iter()
                        .any(|word| word.starts_with("-r") || word.starts_with("-p")))
                || command
                    .words
                    .iter()
                    .any(|word| word.contains("jobs -r") || word.contains("jobs -p"))
        });
        if launches.iter().any(|command| command.background) && !throttled {
            out.push(finding(
                "AP-G41",
                first.line,
                "the loop starts a background step per item with no limit on how many run at once",
                "Limit concurrency (wait -n when a counter reaches a bound, or xargs -P) and wait at the end.",
            ));
        }
    }
}

// -------------------------------------------------------------- environment

fn environment_not_set_up(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let Some(launch) = ctx.first_launch_line() else {
        return;
    };
    if ctx.allocation.export_none {
        return;
    }
    let prepared = ctx.commands().any(|command| {
        command.line <= launch
            && (matches!(
                command.base_name(),
                Some("module" | "ml" | "spack" | "conda" | "mamba" | "micromamba")
            ) || (matches!(command.name(), Some("source" | "."))
                && command.args().iter().any(|word| {
                    word.contains("activate")
                        || word.contains("env")
                        || word.contains("profile")
                        || word.contains("setup")
                }))
                || command
                    .assignments()
                    .iter()
                    .any(|(name, _)| matches!(*name, "PATH" | "LD_LIBRARY_PATH" | "PYTHONPATH")))
    });
    if !prepared {
        out.push(finding(
            "AP-H01",
            launch,
            "the job launches software without loading modules or activating an environment first, so it depends on whatever the submitting shell had",
            "Load the modules or activate the environment in the script, before the launch line.",
        ));
    }
}

fn unversioned_modules(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["module", "ml"]) {
        let args = command.args();
        let loads = if command.base_name() == Some("ml") {
            args
        } else if matches!(args.first().map(String::as_str), Some("load" | "add")) {
            &args[1..]
        } else {
            continue;
        };
        if let Some(module) = loads.iter().find(|word| {
            !word.starts_with('-')
                && !word.contains('/')
                && !word.contains('@')
                && !word.contains('$')
        }) {
            out.push(finding(
                "AP-H13",
                command.line,
                format!("module {module} is loaded without a version, so the site default decides which version runs"),
                "Name the version (for example gcc/13.2.0).",
            ));
        }
    }
}

fn shell_not_initialized(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let login = ctx.script.shebang.as_deref().is_some_and(|line| {
        line.split_whitespace()
            .skip(1)
            .any(|flag| short_flag_has(flag, 'l') || flag == "--login")
    });
    if login {
        return;
    }
    let initialized = ctx.commands().any(|command| {
        (matches!(command.name(), Some("source" | "."))
            && command.args().iter().any(|word| {
                [
                    "modules",
                    "lmod",
                    "profile",
                    "conda.sh",
                    "init/bash",
                    "bashrc",
                ]
                .iter()
                .any(|needle| word.contains(needle))
            }))
            || (command.name() == Some("eval")
                && command
                    .words
                    .iter()
                    .any(|word| word.contains("shell.bash") || word.contains("hook")))
    });
    let needs = ctx.commands().find(|command| {
        (command.base_name() == Some("conda")
            && command.args().first().map(String::as_str) == Some("activate"))
            || (matches!(command.name(), Some("source" | "."))
                && command
                    .args()
                    .first()
                    .is_some_and(|word| word == "activate"))
    });
    if let Some(command) = needs
        && !initialized
    {
        out.push(finding(
            "AP-H04",
            command.line,
            "conda activate runs in a non-login batch shell that never initialized conda",
            "Source conda.sh (or eval \"$(conda shell.bash hook)\") first, or use #!/bin/bash -l.",
        ));
    }
}

/// Package names on a pip/conda install line that carry no version pin.
fn unpinned_packages(command: &Command) -> Option<Vec<String>> {
    let name = command.base_name()?;
    let args = command.args();
    let pip = name.starts_with("pip")
        || (name.starts_with("python")
            && args
                .windows(2)
                .any(|pair| pair[0] == "-m" && pair[1].starts_with("pip")));
    let conda = matches!(name, "conda" | "mamba" | "micromamba");
    if !(pip || conda) || !args.iter().any(|word| word == "install") {
        return None;
    }
    if args.iter().any(|word| {
        matches!(
            word.as_str(),
            "-r" | "--requirement" | "--file" | "-e" | "--editable"
        ) || word.starts_with("--requirement=")
            || word.starts_with("--file=")
    }) {
        return None;
    }
    let mut skip_value = false;
    let mut unpinned = Vec::new();
    let mut after_install = false;
    for word in args {
        if skip_value {
            skip_value = false;
            continue;
        }
        if word == "install" {
            after_install = true;
            continue;
        }
        if !after_install || word.starts_with('-') {
            skip_value = matches!(
                word.as_str(),
                "-c" | "--channel"
                    | "-n"
                    | "--name"
                    | "-p"
                    | "--prefix"
                    | "-i"
                    | "--index-url"
                    | "--extra-index-url"
                    | "--target"
                    | "-t"
            );
            continue;
        }
        let pinned = if pip {
            word.contains("==")
                || word.contains('@')
                || word.ends_with(".whl")
                || word.contains(".tar")
                || word.starts_with('.')
                || word.starts_with('/')
        } else {
            word.contains('=')
        };
        if !pinned && !word.contains('$') {
            unpinned.push(word.clone());
        }
    }
    Some(unpinned)
}

fn unpinned_installs(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.commands() {
        if let Some(packages) = unpinned_packages(command).filter(|packages| !packages.is_empty()) {
            out.push(finding(
                "AP-H12",
                command.line,
                format!(
                    "{} installs {} without a version pin, so a rerun can get different versions",
                    command.base_name().unwrap_or(""),
                    packages.join(", ")
                ),
                "Pin versions (pkg==1.2.3) or install from a lock or requirements file.",
            ));
        }
        if command.base_name() == Some("git")
            && command.args().first().map(String::as_str) == Some("clone")
            && !command.has_flag("--branch")
            && !command.has_flag("-b")
            && !ctx
                .named(&["git"])
                .any(|other| other.args().first().map(String::as_str) == Some("checkout"))
        {
            out.push(finding(
                "AP-H12",
                command.line,
                "git clone takes whatever the default branch holds at run time",
                "Check out a tag or commit (git clone --branch v1.2 or git checkout <sha>).",
            ));
        }
        if matches!(command.base_name(), Some("wget" | "curl"))
            && command.args().iter().any(|word| {
                word.starts_with("http")
                    && ["/latest", "/master/", "/main/", "HEAD"]
                        .iter()
                        .any(|needle| word.contains(needle))
            })
        {
            out.push(finding(
                "AP-H12",
                command.line,
                "the download URL names a moving target (latest, master, main)",
                "Download a fixed release and check its checksum.",
            ));
        }
    }
}

fn user_installs(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let activated = ctx.commands().any(|command| {
        (command.base_name() == Some("conda")
            && command.args().first().map(String::as_str) == Some("activate"))
            || command.words.iter().any(|word| {
                word.contains("activate") || word.contains("venv") || word.contains("virtualenv")
            })
    });
    for command in ctx.commands() {
        let pip_install = command
            .base_name()
            .is_some_and(|name| name.starts_with("pip"))
            && command.args().iter().any(|word| word == "install");
        if !pip_install {
            continue;
        }
        if command.has_flag("--user") {
            out.push(finding(
                "AP-H15",
                command.line,
                "pip install --user writes into ~/.local, which every Python on the system then picks up",
                "Install into a virtual environment or conda environment instead.",
            ));
        } else if ctx.kind != Prepare && !activated {
            out.push(finding(
                "AP-H15",
                command.line,
                "pip installs without an active virtual or conda environment",
                "Create and activate a virtual environment before installing.",
            ));
        }
    }
}

fn single_package_installs(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let mut run = 0;
    for command in ctx.commands() {
        let single = command
            .base_name()
            .is_some_and(|name| name.starts_with("pip"))
            && command.args().first().map(String::as_str) == Some("install")
            && command
                .args()
                .iter()
                .skip(1)
                .filter(|word| !word.starts_with('-'))
                .count()
                == 1;
        run = if single { run + 1 } else { 0 };
        if run == 2 {
            out.push(finding(
                "AP-H16",
                command.line,
                "packages are installed one pip call at a time, so the resolver cannot see them together",
                "Install all packages in one pip install (or from a requirements file).",
            ));
            return;
        }
    }
}

fn native_build_flags(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    const NATIVE: &[&str] = &[
        "-march=native",
        "-mtune=native",
        "-xHost",
        "-xhost",
        "-mavx",
        "-xCORE-AVX",
    ];
    let flagged = ctx.commands().find(|command| {
        command.words.iter().any(|word| {
            NATIVE.iter().any(|flag| word.starts_with(flag))
                || (word.contains("ARCH") && word.ends_with("=native"))
        })
    });
    if let Some(command) = flagged {
        out.push(finding(
            "AP-H20",
            command.line,
            if ctx.kind == Prepare {
                "the build targets the CPU it runs on, but image preparation runs on the submission host, not on the compute nodes"
            } else {
                "the build targets the CPU it runs on, so the binary may fail on nodes with an older instruction set"
            },
            "Target the compute nodes' architecture explicitly (for example -march=znver3) or build on the node type that runs the job.",
        ));
    }
}

fn builds_in_job(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let limit = if ctx.kind == Batch {
        ctx.first_launch_line()
    } else {
        Some(usize::MAX)
    };
    let Some(limit) = limit else { return };
    let build = ctx.commands().find(|command| {
        command.line < limit
            && !command.in_function
            && (command
                .base_name()
                .is_some_and(|name| BUILD_COMMANDS.contains(&name))
                || unpinned_packages(command).is_some()
                || (command.base_name() == Some("git")
                    && command.args().first().map(String::as_str) == Some("clone"))
                || (matches!(command.base_name(), Some("conda" | "mamba"))
                    && command.args().first().map(String::as_str) == Some("create")))
    });
    if let Some(command) = build {
        out.push(finding(
            "AP-H23",
            command.line,
            format!(
                "'{}' builds or installs software inside the job, holding the allocation meanwhile",
                command.base_name().unwrap_or("")
            ),
            if ctx.kind == Batch {
                "Build and install before submitting, and only run the result in the job."
            } else {
                "Move the build into x-runtime.prepare.commands, which runs once before submission."
            },
        ));
    }
}

fn node_local_environment(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.allocation.nodes.is_none_or(|nodes| nodes <= 1) {
        return;
    }
    let create = ctx.commands().find(|command| {
        let venv = command
            .args()
            .windows(2)
            .any(|pair| pair[0] == "-m" && pair[1] == "venv")
            || command.base_name() == Some("virtualenv")
            || (matches!(command.base_name(), Some("conda" | "mamba"))
                && command.args().first().map(String::as_str) == Some("create"));
        venv && command
            .args()
            .iter()
            .any(|word| NODE_LOCAL.iter().any(|root| word.starts_with(root)))
    });
    if let Some(command) = create {
        out.push(finding(
            "AP-H35",
            command.line,
            "the environment is created on node-local storage of the first node only, but the job spans several nodes",
            "Create it on every node (srun --ntasks-per-node=1 ...) or on shared storage.",
        ));
    }
}

fn docker_in_job(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let docker = ctx.named(&["docker", "podman", "nerdctl"]).find(|command| {
        command
            .args()
            .first()
            .is_some_and(|sub| matches!(sub.as_str(), "run" | "exec" | "compose" | "start"))
    });
    if let Some(command) = docker {
        out.push(finding(
            "AP-H37",
            command.line,
            format!("{} runs a container outside Slurm's control, with a daemon the job does not own", command.base_name().unwrap_or("")),
            "Run the image with the site's HPC container runtime (Apptainer, Pyxis/Enroot), for example through hpc-compose.",
        ));
    }
}

// ------------------------------------------------------------------ storage

fn broadcast_names(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let unique = |path: &str| {
        ["USER", "SLURM_JOB_ID", "SLURM_JOBID", "id -un"]
            .iter()
            .any(|needle| path.contains(needle))
    };
    for command in ctx.commands() {
        let destination = match command.base_name() {
            Some("sbcast") => command
                .args()
                .iter()
                .filter(|word| !word.starts_with('-'))
                .nth(1)
                .cloned(),
            Some("srun") => command.flag_value(&["--bcast"]).map(str::to_string),
            _ => None,
        };
        if let Some(destination) = destination
            && NODE_LOCAL.iter().any(|root| destination.starts_with(root))
            && !unique(&destination)
        {
            out.push(finding(
                "AP-I13",
                command.line,
                format!("{destination} is a fixed name on node-local storage that other jobs on the node may use too"),
                "Include $USER or $SLURM_JOB_ID in the destination name.",
            ));
        }
    }
}

fn extract_keeps_mtimes(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["tar"]) {
        let args = command.args();
        let extract = args.iter().any(|word| {
            word == "--extract"
                || (word.starts_with('-') && !word.starts_with("--") && word.contains('x'))
                || (!word.starts_with('-')
                    && word.chars().all(|ch| ch.is_ascii_alphabetic())
                    && word.contains('x')
                    && word.len() <= 5)
        });
        let keeps = !args.iter().any(|word| {
            word == "-m"
                || word == "--touch"
                || (word.starts_with('-') && !word.starts_with("--") && word.contains('m'))
        });
        let target = command.flag_value(&["-C", "--directory"]).unwrap_or("");
        if extract && keeps && PURGED_ROOTS.iter().any(|root| target.starts_with(root)) {
            out.push(finding(
                "AP-I17",
                command.line,
                "tar extracts into purged scratch with the archive's old modification times, so the files can be deleted as stale right away",
                "Extract with tar -m (or --touch) so the files get the current time.",
            ));
        }
    }
}

fn touch_to_evade_purge(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let bulk = ctx.commands().find(|command| {
        let touch = command.base_name() == Some("touch")
            && command.args().iter().any(|word| {
                matches!(
                    word.as_str(),
                    "-a" | "-m" | "-am" | "-ma" | "-t" | "-d" | "-r" | "-c"
                )
            });
        let via_find =
            command.base_name() == Some("find") && command.words.iter().any(|word| word == "touch");
        let scratch = command
            .args()
            .iter()
            .any(|word| PURGED_ROOTS.iter().any(|root| word.starts_with(root)));
        (touch || via_find) && scratch
    });
    if let Some(command) = bulk {
        out.push(finding(
            "AP-I19",
            command.line,
            "the script updates timestamps on scratch files, which evades the site's purge policy",
            "Move data that must persist to project or archive storage.",
        ));
    }
}

fn shared_tree_scans(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let scan = ctx.commands().find(|command| {
        let name = command.base_name().unwrap_or("");
        let recursive = matches!(name, "find" | "du" | "tree")
            || (name == "ls"
                && command
                    .args()
                    .iter()
                    .any(|word| word.starts_with('-') && word.contains('R')))
            || (name == "grep"
                && command.args().iter().any(|word| {
                    word.starts_with('-') && (word.contains('r') || word.contains('R'))
                }));
        recursive
            && command
                .args()
                .iter()
                .filter(|word| !word.starts_with('-'))
                .any(|word| SHARED_ROOTS.iter().any(|root| word.starts_with(root)))
    });
    if let Some(command) = scan {
        out.push(finding(
            "AP-I26",
            command.line,
            format!(
                "{} walks a tree on the shared file system, loading its metadata servers",
                command.base_name().unwrap_or("")
            ),
            "Keep a file list from an earlier scan, or scan node-local copies.",
        ));
    }
}

fn serial_merge(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let commands = ctx.script.commands.iter().collect::<Vec<_>>();
    let Some(after) = commands.iter().position(|command| is_launch(command)) else {
        return;
    };
    for (index, command) in commands.iter().enumerate().skip(after + 1) {
        if command.base_name() != Some("cat")
            || !command
                .redirects
                .iter()
                .any(|(operator, _)| operator.starts_with('>'))
        {
            continue;
        }
        let globs = command
            .args()
            .iter()
            .filter(|word| word.contains('*'))
            .collect::<Vec<_>>();
        if globs.is_empty() {
            continue;
        }
        if commands[index + 1..].iter().any(|later| {
            later.base_name() == Some("rm") && later.args().iter().any(|word| globs.contains(&word))
        }) {
            out.push(finding(
                "AP-I29",
                command.line,
                "one process merges and deletes the per-rank output files inside the allocation, while the other nodes wait",
                "Write one shared file from the application (MPI-IO, HDF5), or merge after the job.",
            ));
            return;
        }
    }
}

// ------------------------------------------------------------------ hygiene

fn unchecked_cd_source(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.commands() {
        let risky = match command.name() {
            Some("cd" | "pushd" | "source" | ".") => true,
            Some("mkdir") => !command
                .args()
                .iter()
                .any(|word| word.starts_with('-') && word.contains('p')),
            _ => false,
        };
        if risky
            && !command.status_checked()
            && !command.in_substitution
            && !ctx.errexit_at(command)
        {
            out.push(finding(
                "AP-J06",
                command.line,
                format!("'{}' can fail, and the script continues in the wrong place or without the environment", command.name().unwrap_or("")),
                "Use set -euo pipefail, or add || exit 1 to the command.",
            ));
            return;
        }
    }
}

/// `set -u` does not guard here: it stops on unset variables, not on empty
/// ones (`W=""; rm -rf "$W/data"` deletes /data).
fn unguarded_rm(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["rm"]) {
        let recursive = command
            .args()
            .iter()
            .any(|word| word.starts_with('-') && (word.contains('r') || word.contains('R')));
        if !recursive {
            continue;
        }
        let dangerous = command
            .args()
            .iter()
            .filter(|word| !word.starts_with('-'))
            .find(|word| {
                (word.contains('$') && !word.contains(":?"))
                    || matches!(word.as_str(), "/" | "/*" | "~" | "~/" | "$HOME")
            });
        if let Some(word) = dangerous {
            out.push(finding(
                "AP-J07",
                command.line,
                format!("rm -r {word} deletes whatever the variable expands to, including its parent when it is empty"),
                "Guard the variable with ${VAR:?}, which stops on an unset or empty value, and check the path before deleting.",
            ));
        }
    }
}

fn continuations(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for line in &ctx.script.broken_continuations {
        out.push(finding(
            "AP-J09",
            *line,
            "a backslash is followed by spaces, so it does not continue the line and the next line runs as its own command",
            "Remove the trailing whitespace after the backslash.",
        ));
    }
    if let Some(line) = ctx.script.trailing_continuation {
        out.push(finding(
            "AP-J09",
            line,
            "the text ends with a continuation backslash",
            "Remove the backslash on the last line.",
        ));
    }
    if ctx.kind == Batch {
        for (index, line) in ctx.text.lines().enumerate() {
            if line.trim_start().starts_with("#SBATCH") && line.trim_end().ends_with('\\') {
                out.push(finding(
                    "AP-J09",
                    index + 1,
                    "#SBATCH lines have no continuation, so the backslash is read as part of the value",
                    "Put each option on its own #SBATCH line.",
                ));
            }
        }
    }
}

fn own_path(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let command = ctx.commands().find(|command| {
        command.words.iter().any(|word| {
            (word.contains("dirname") || word.contains("realpath") || word.contains("readlink"))
                && (word.contains("$0") || word.contains("BASH_SOURCE") || word.contains("${0}"))
        }) || (matches!(
            command.base_name(),
            Some("dirname" | "realpath" | "readlink")
        ) && command
            .args()
            .iter()
            .any(|word| word == "$0" || word.contains("BASH_SOURCE")))
    });
    if let Some(command) = command {
        out.push(finding(
            "AP-J15",
            command.line,
            "the script locates files relative to its own path, but Slurm runs a copy of the script from its spool directory",
            "Use $SLURM_SUBMIT_DIR or an absolute path.",
        ));
    }
}

fn buffered_python(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.mentions("PYTHONUNBUFFERED") {
        return;
    }
    let python = ctx.commands().find(|command| {
        let srun_unbuffered = command.base_name() == Some("srun")
            && (command.has_flag("-u") || command.has_flag("--unbuffered"));
        let runs_python = command
            .base_name()
            .is_some_and(|name| name.starts_with("python"))
            || (command.base_name() == Some("srun")
                && command.args().iter().any(|word| {
                    word.rsplit('/')
                        .next()
                        .is_some_and(|base| base.starts_with("python"))
                }));
        runs_python
            && !srun_unbuffered
            && !command.args().iter().any(|word| word == "-u")
            && command.args().iter().any(|word| word.ends_with(".py"))
    });
    if let Some(command) = python {
        out.push(finding(
            "AP-J23",
            command.line,
            "Python writes its output to the job's log in large blocks, so the log lags behind the program",
            "export PYTHONUNBUFFERED=1, or run python -u.",
        ));
    }
}

fn weakened_security(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let commands = ctx.script.commands.iter().collect::<Vec<_>>();
    for (index, command) in commands.iter().enumerate() {
        let name = command.base_name().unwrap_or("");
        let args = command.args();
        let problem = if name == "chmod"
            && args
                .iter()
                .any(|word| word == "777" || word.contains("a+rwx") || word.contains("o+w"))
        {
            Some("chmod makes files writable by every user on the system")
        } else if matches!(name, "curl" | "wget")
            && command.end == Separator::Pipe
            && commands.get(index + 1).is_some_and(|next| {
                matches!(next.base_name(), Some("sh" | "bash" | "zsh") | Some("sudo"))
            })
        {
            Some("a downloaded script is piped straight into a shell")
        } else if (name == "curl" && args.iter().any(|word| word == "-k" || word == "--insecure"))
            || (name == "wget" && args.iter().any(|word| word == "--no-check-certificate"))
        {
            Some("TLS certificate checking is turned off")
        } else if name.starts_with("pip")
            && args.iter().any(|word| word.starts_with("--trusted-host"))
        {
            Some("pip trusts a host without TLS verification")
        } else if name == "git" && args.iter().any(|word| word.contains("sslVerify=false")) {
            Some("git skips TLS verification")
        } else if command.assignments().iter().any(|(key, value)| {
            (*key == "GIT_SSL_NO_VERIFY" && *value != "0")
                || (*key == "PYTHONHTTPSVERIFY" && *value == "0")
        }) {
            Some("TLS verification is turned off through the environment")
        } else {
            None
        };
        if let Some(problem) = problem {
            out.push(finding(
                "AP-J30",
                command.line,
                problem,
                "Fix the underlying permission or certificate problem instead of switching the safeguard off.",
            ));
        }
    }
}

fn open_servers(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.commands() {
        let name = command.base_name().unwrap_or("");
        let server = SERVERS.iter().any(|server| name.starts_with(server))
            || (name.starts_with("python")
                && command
                    .args()
                    .windows(2)
                    .any(|pair| pair[0] == "-m" && pair[1] == "http.server"));
        if !server {
            continue;
        }
        let open = command
            .args()
            .iter()
            .any(|word| word.ends_with("0.0.0.0") || word == "::" || word.ends_with("=::"));
        let protected = command.args().iter().any(|word| {
            word.contains("token")
                || word.contains("password")
                || word.contains("--auth")
                || word.contains("certfile")
        });
        if open && !protected {
            out.push(finding(
                "AP-J31",
                command.line,
                format!("{name} listens on every interface without a password or token, so other users on the node network can reach it"),
                "Bind to 127.0.0.1 and use an SSH tunnel, or require a token or password.",
            ));
        }
    }
}

fn core_dumps(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.allocation.tasks.is_none_or(|tasks| tasks < MANY_TASKS) {
        return;
    }
    if let Some(command) = ctx.named(&["ulimit"]).find(|command| {
        command
            .args()
            .windows(2)
            .any(|pair| pair[0] == "-c" && pair[1] == "unlimited")
    }) {
        out.push(finding(
            "AP-J35",
            command.line,
            format!("core dumps are unlimited in a job of {} tasks, so one crash can write a core file per task", ctx.allocation.tasks.unwrap_or(0)),
            "Keep the core limit at 0 for large runs, or debug the crash at small scale.",
        ));
    }
}

fn tool_memory_literal(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.commands() {
        let name = command.base_name().unwrap_or("");
        let literal = if name == "java" {
            command
                .args()
                .iter()
                .find(|word| word.starts_with("-Xmx") && !word.contains('$'))
                .cloned()
        } else if name.starts_with("Trinity") {
            command
                .flag_value(&["--max_memory"])
                .filter(|value| !value.contains('$'))
                .map(str::to_string)
        } else if matches!(name, "spades.py" | "metaspades.py") {
            command
                .flag_value(&["--memory", "-m"])
                .filter(|value| !value.contains('$'))
                .map(str::to_string)
        } else {
            None
        };
        if let Some(value) = literal {
            out.push(finding(
                "AP-B08",
                command.line,
                format!("{name} gets the fixed memory limit {value} instead of one derived from the allocation"),
                "Derive it from SLURM_MEM_PER_NODE (minus a margin), so it follows the memory request.",
            ));
        }
    }
}

// ------------------------------------------------------- mining-list rules

/// Interpreters of programs that do not coordinate ranks by themselves.
const SERIAL_INTERPRETERS: &[&str] = &[
    "python", "python3", "Rscript", "R", "julia", "matlab", "octave", "perl",
];
/// Text that shows a program coordinates its tasks.
const RANK_AWARE: &[&str] = &[
    "SLURM_NTASKS",
    "world_size",
    "init_method",
    "nproc",
    "mpi4py",
    "SLURM_PROCID",
    "PMI_RANK",
    "OMPI_COMM_WORLD",
    "torch.distributed",
    "torchrun",
    "horovod",
    "deepspeed",
    "accelerate",
    "SlurmManager",
    "Distributed",
    "multiprocessing",
    "SLURM_ARRAY_TASK_ID",
    "LOCAL_RANK",
    "RANK",
];

fn mining_layout(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let layout = [
        "--nodes",
        "--ntasks",
        "--ntasks-per-node",
        "--cpus-per-task",
        "--cpus-per-gpu",
    ]
    .iter()
    .any(|flag| ctx.has_directive(flag));
    if !layout && !ctx.allocation.exclusive {
        out.push(finding(
            "AP-A10",
            1,
            "the script states no task or CPU layout (--nodes, --ntasks, --cpus-per-task), so silent site defaults apply",
            "State the nodes, tasks and CPUs per task the job needs.",
        ));
    }
    if let Some(directive) = ctx.directive("--exclusive")
        && ctx.allocation.nodes.is_none_or(|nodes| nodes <= 1)
        && ctx.allocation.tasks.is_none_or(|tasks| tasks <= 1)
        && ctx.allocation.cpus_per_task.is_none_or(|cpus| cpus <= 1)
        && !ctx.allocation.gpus
    {
        out.push(finding(
            "AP-B15",
            directive.line,
            "--exclusive reserves a whole node for a job that requests one task and one CPU",
            "Request the CPUs and memory the job needs instead of the whole node.",
        ));
    }
    let time = ctx
        .directive("--time")
        .and_then(|directive| directive.value.as_deref())
        .and_then(|value| parse_slurm_time_limit(value).ok());
    let checkpoints = ["checkpoint", "restart", "resume", "--continue"]
        .iter()
        .any(|word| ctx.text.to_ascii_lowercase().contains(word));
    let signal = ctx.has_directive("--signal") || ctx.named(&["trap"]).next().is_some();
    if let Some(seconds) = time.filter(|seconds| *seconds == 0 || *seconds >= 24 * 3600)
        && !checkpoints
        && !ctx.has_directive("--requeue")
        && let Some(directive) = ctx.directive("--time")
    {
        out.push(finding(
            "AP-C12",
            directive.line,
            if seconds == 0 {
                "the job has no time limit and no checkpoint or restart step".to_string()
            } else {
                format!(
                    "the job may run {} h without any checkpoint or restart step",
                    seconds / 3600
                )
            },
            "Checkpoint long runs and resume from the last checkpoint, or split the run into chained jobs.",
        ));
    }
    if checkpoints && !signal && time.is_some_and(|seconds| seconds >= 3600) {
        out.push(finding(
            "AP-F08",
            ctx.directive("--time").map_or(1, |directive| directive.line),
            "the job checkpoints, but nothing asks for a warning signal before the time limit, so the last checkpoint can be far from the end",
            "Request #SBATCH --signal=B:USR1@300 and checkpoint in a trap for that signal.",
        ));
    }
}

fn non_mpi_tasks(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if RANK_AWARE.iter().any(|marker| ctx.mentions(marker)) {
        return;
    }
    for command in ctx.named(&["srun"]) {
        let tasks = command
            .flag_value(&["--ntasks", "-n"])
            .and_then(|value| value.parse::<u32>().ok())
            .or(ctx.allocation.tasks)
            .unwrap_or(1);
        let payload = command
            .args()
            .iter()
            .find(|word| !word.starts_with('-') && !word.chars().all(|ch| ch.is_ascii_digit()))
            .map(|word| word.rsplit('/').next().unwrap_or(word));
        if tasks > 1
            && payload.is_some_and(|name| {
                SERIAL_INTERPRETERS
                    .iter()
                    .any(|interpreter| name.starts_with(interpreter))
            })
        {
            out.push(finding(
                "AP-D35",
                command.line,
                format!("srun starts {tasks} copies of a {} program that shows no MPI or rank handling, so each copy does the same work", payload.unwrap_or("")),
                "Run one task with --cpus-per-task for threaded or serial programs, or distribute work by SLURM_PROCID.",
            ));
            return;
        }
    }
}

fn literal_rank_counts(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for command in ctx.named(&["mpirun", "mpiexec", "mpiexec.hydra", "orterun"]) {
        if let Some(value) = command.flag_value(&["-np", "-n", "--np", "-c"])
            && value.chars().all(|ch| ch.is_ascii_digit())
            && !value.is_empty()
        {
            out.push(finding(
                "AP-D09",
                command.line,
                format!(
                    "{} starts a fixed {value} ranks instead of the job's task count",
                    command.base_name().unwrap_or("mpirun")
                ),
                "Omit -np so the launcher uses the allocation, or pass $SLURM_NTASKS.",
            ));
        }
    }
}

fn gpu_without_request(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    if ctx.allocation.gpus {
        return;
    }
    let gpu = ctx.commands().find(|command| {
        command.base_name() == Some("nvidia-smi")
            || command.words.iter().any(|word| {
                word.contains("CUDA_VISIBLE_DEVICES") || word == "--device=cuda" || word == "cuda"
            })
    });
    if let Some(command) = gpu {
        out.push(finding(
            "AP-B03",
            command.line,
            "the script uses a GPU, but requests none (--gpus, --gres=gpu or --gpus-per-node)",
            "Request the GPUs the job uses.",
        ));
    }
}

fn gpu_ranks_unassigned(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let per_node = ctx.allocation.ntasks_per_node.or_else(|| {
        ctx.allocation
            .tasks
            .map(|tasks| tasks.div_ceil(ctx.allocation.nodes.unwrap_or(1).max(1)))
    });
    if !ctx.allocation.gpus || per_node.is_none_or(|tasks| tasks <= 1) {
        return;
    }
    let assigned = ["--gpus-per-task", "--gpu-bind", "--ntasks-per-gpu"]
        .iter()
        .any(|flag| ctx.has_directive(flag))
        || [
            "SLURM_LOCALID",
            "LOCAL_RANK",
            "CUDA_VISIBLE_DEVICES",
            "ROCR_VISIBLE_DEVICES",
            "torchrun",
            "gpus-per-task",
            "gpu-bind",
        ]
        .iter()
        .any(|marker| ctx.mentions(marker));
    let main_step = ctx.named(&["srun"]).find(|command| {
        program_of(command).is_some_and(|(program, rest)| {
            let helper = matches!(
                program,
                "hostname" | "echo" | "true" | "nvidia-smi" | "date" | "env"
            ) || (SHELLS.contains(&program)
                && rest.iter().any(|word| word.contains("hostname")));
            !helper
        })
    });
    if !assigned && let Some(command) = main_step {
        out.push(finding(
            "AP-E18",
            command.line,
            format!(
                "{} tasks per node share the node's GPUs, and nothing assigns each rank its own",
                per_node.unwrap_or(0)
            ),
            "Use --gpus-per-task=1 (or --gpu-bind), or select the device from SLURM_LOCALID.",
        ));
    }
}

fn concurrent_step_limits(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let background = ctx
        .named(&["srun"])
        .filter(|command| command.background)
        .collect::<Vec<_>>();
    if background.len() < 2 && !background.iter().any(|command| command.loop_depth > 0) {
        return;
    }
    if let Some(command) = background.iter().find(|command| {
        !command.has_flag("--exact")
            && command.flag_value(&["--ntasks", "-n"]).is_none()
            && command.flag_value(&["--cpus-per-task", "-c"]).is_none()
            && !command.has_flag("--overlap")
    }) {
        out.push(finding(
            "AP-D22",
            command.line,
            "concurrent srun steps give no --exact or per-step task and CPU counts, so each step claims the whole allocation and the rest wait",
            "Size every concurrent step (srun --exact -n <tasks> -c <cpus> ... &) and wait at the end.",
        ));
    }
    if ctx.allocation.nodes.is_some_and(|nodes| nodes > 1)
        && let Some(command) = background.iter().find(|command| {
            command.flag_value(&["--nodes", "-N"]).is_none()
                && command.flag_value(&["--nodelist", "-w"]).is_none()
        })
    {
        out.push(finding(
            "AP-D25",
            command.line,
            "concurrent steps in a multi-node job name no node count, so Slurm may pack them onto the same nodes",
            "Give each concurrent step -N (and --exact), or place them with --nodelist from the allocation.",
        ));
    }
}

fn submission_bursts(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    for region in loop_regions(ctx) {
        let sbatch = region
            .iter()
            .find(|command| command.base_name() == Some("sbatch"));
        let paced = region
            .iter()
            .any(|command| command.base_name() == Some("sleep"));
        if let Some(sbatch) = sbatch
            && !paced
        {
            out.push(finding(
                "AP-G02",
                sbatch.line,
                "the loop submits jobs as fast as it can, in a burst the scheduler has to absorb at once",
                "Use a job array, or pause between submissions and respect the site's submission limits.",
            ));
        }
    }
}

fn framework_caches(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    const FRAMEWORKS: &[&str] = &[
        "vllm",
        "transformers",
        "huggingface",
        "diffusers",
        "sglang",
        "hf download",
    ];
    const CACHES: &[&str] = &[
        "HF_HOME",
        "HF_HUB_CACHE",
        "TRANSFORMERS_CACHE",
        "TORCH_HOME",
        "XDG_CACHE_HOME",
    ];
    if CACHES.iter().any(|cache| ctx.mentions(cache)) {
        return;
    }
    let command = ctx.commands().find(|command| {
        command
            .words
            .iter()
            .any(|word| FRAMEWORKS.iter().any(|framework| word.contains(framework)))
    });
    if let Some(command) = command {
        out.push(finding(
            "AP-I05",
            command.line,
            "the job runs a model framework without a cache location (HF_HOME, TORCH_HOME), so downloads land in $HOME",
            "Point HF_HOME (and TORCH_HOME) at scratch or a shared project cache.",
        ));
    }
}

fn shared_output_files(ctx: &Ctx, out: &mut Vec<ShellFinding>) {
    let mut targets: Vec<(&str, &Command)> = Vec::new();
    for command in ctx.commands().filter(|command| command.background) {
        for (operator, target) in &command.redirects {
            if !operator.contains('>') || target.is_empty() || target == "/dev/null" {
                continue;
            }
            let fixed = !target.contains('$');
            if fixed && (command.loop_depth > 0 || targets.iter().any(|(seen, _)| seen == target)) {
                out.push(finding(
                    "AP-I33",
                    command.line,
                    format!("background processes write to the same file {target}, so their output interleaves or overwrites"),
                    "Give each writer its own file (for example with $SLURM_PROCID or the loop variable in the name).",
                ));
                return;
            }
            targets.push((target, command));
        }
    }
}

#[cfg(test)]
mod tests;
