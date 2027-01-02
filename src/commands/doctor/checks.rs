//! Local and cluster preflight checks for `hpc-compose doctor`.

use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use crate::cli::OutputFormat;
use crate::context::{ResolvedBinaries, ValueSource};
use crate::diagnostics::{Item, Level, Report};
use crate::process_probe;
use crate::runtime_plan::RuntimePlan;
use crate::spec::RuntimeBackend;
use anyhow::Result;

use crate::output;
use crate::progress::CountedProgress;

/// What `doctor` checks against: the binaries to probe and, when a compose
/// file was given, the cache directory and container backend it requires.
pub(crate) struct DoctorTarget<'a> {
    pub binaries: &'a ResolvedBinaries,
    /// The spec's `slurm.cache_dir`; `None` checks the default cache path.
    pub cache_dir: Option<&'a Path>,
    /// The spec's container backend; `None` accepts any usable backend.
    pub backend: Option<RuntimeBackend>,
    /// `-f`/`--profile` arguments to repeat in the `Next:` hint.
    pub command_context: Option<String>,
}

impl<'a> DoctorTarget<'a> {
    /// A spec-free check of the environment `binaries` describe.
    pub(crate) fn binaries_only(binaries: &'a ResolvedBinaries) -> Self {
        Self {
            binaries,
            cache_dir: None,
            backend: None,
            command_context: None,
        }
    }
}

/// How `doctor` runs and reports.
pub(crate) struct DoctorOptions {
    pub quiet: bool,
    /// List passed checks (`-v`) instead of only counting them.
    pub verbose: bool,
}

/// The `doctor` report plus a shell-completion tip shown after it (missing
/// completions are a convenience, never a warning).
struct DoctorOutcome {
    report: Report,
    completion_tip: Option<String>,
    /// True on authoring-only platforms (macOS) when no Slurm tools are
    /// installed locally, so `Next:` recommends remote submission.
    authoring_only_without_slurm: bool,
}

pub(crate) fn doctor(
    format: Option<OutputFormat>,
    target: DoctorTarget<'_>,
    options: DoctorOptions,
) -> Result<()> {
    let output_format = output::resolve_output_format(format);
    let outcome = run_doctor(
        &target,
        !options.quiet && output_format == OutputFormat::Text,
    );
    let report = &outcome.report;
    match output_format {
        OutputFormat::Text => print_doctor_report(&outcome, &target, &options),
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&crate::output::contract::DoctorOutput::new(
                    report.grouped(),
                ))
                .map_err(|e| anyhow::anyhow!("failed to serialize doctor report: {e}"))?
            );
        }
    }
    let blockers = report.grouped().summary.blockers;
    if blockers > 0 {
        // The report above names every blocker and its fix: exit 3.
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new(format!(
                "doctor found {}",
                if blockers == 1 {
                    "1 blocker".to_string()
                } else {
                    format!("{blockers} blockers")
                }
            )),
        ));
    }
    Ok(())
}

fn run_doctor(target: &DoctorTarget<'_>, show_progress: bool) -> DoctorOutcome {
    run_doctor_for_platform(target, show_progress, crate::platform::is_macos())
}

fn run_doctor_for_platform(
    target: &DoctorTarget<'_>,
    show_progress: bool,
    authoring_only: bool,
) -> DoctorOutcome {
    let binaries = target.binaries;
    let progress = CountedProgress::new(show_progress, "Checking environment", 5);
    let mut items = Vec::new();

    progress.start_item("Slurm");
    let slurm = check_slurm(&mut items, binaries, authoring_only);

    progress.start_item("container runtimes");
    let runtimes = ContainerRuntimes {
        enroot: run_capture(binaries.enroot.value.as_str(), &["version"]),
        pyxis: slurm
            .srun_found
            .then(|| pyxis_available(binaries.srun.value.as_str())),
        apptainer: runtime_version(binaries.apptainer.value.as_str()),
        singularity: runtime_version(binaries.singularity.value.as_str()),
    };
    let runtime_overrides = ContainerBinaryOverrides::from_binaries(binaries);
    check_container_runtimes_for_platform(
        &mut items,
        &runtimes,
        target.backend,
        authoring_only,
        runtime_overrides,
    );

    progress.start_item("GPU");
    check_gpu(&mut items);

    progress.start_item("cache directory");
    check_cache_dir(&mut items, &resolve_doctor_cache_dir(target.cache_dir));

    progress.start_item("shell completions");
    let completion_tip = match installed_completions() {
        Some(location) => {
            items.push(Item::ok(format!(
                "shell completions: installed ({location})"
            )));
            None
        }
        None => Some(completion_tip(env::var("SHELL").ok().as_deref())),
    };
    let has_blockers = items.iter().any(|item| item.level == Level::Error);
    progress.finish(!has_blockers);

    DoctorOutcome {
        report: Report {
            items,
            ..Report::default()
        },
        completion_tip,
        authoring_only_without_slurm: authoring_only && !slurm.any_found,
    }
}

/// Builds a "service not found" message that lists the available services and a
/// nearest-match suggestion via [`crate::suggest::unknown_name_in`].
pub(super) fn service_not_found_message(plan: &RuntimePlan, name: &str, location: &str) -> String {
    let available: Vec<&str> = plan
        .ordered_services
        .iter()
        .map(|service| service.name.as_str())
        .collect();
    crate::suggest::unknown_name_in("service", name, location, &available)
}

/// Runs a short probe command via [`process_probe::capture`] and returns its
/// trimmed stdout when it exits successfully with non-empty output.
pub(super) fn run_capture(bin: &str, args: &[&str]) -> Option<String> {
    let output = process_probe::capture(bin, args, bin).ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if stdout.is_empty() {
        None
    } else {
        Some(stdout)
    }
}

/// User-level advice for a missing Slurm client command.
const SLURM_MISSING_FIX: &str = "Run hpc-compose on a cluster login node; if Slurm is installed there, load it (for example `module load slurm`) or add it to PATH, or ask your site support.";

struct SlurmProbeResult {
    srun_found: bool,
    any_found: bool,
}

/// Records the Slurm client commands. On authoring-only platforms (macOS),
/// missing default (`Builtin`) binaries are expected on the machine and
/// reported as contextual items instead of blockers; explicit binary overrides
/// (`--sbatch-bin`, settings, env) still block if missing.
fn check_slurm(
    items: &mut Vec<Item>,
    binaries: &ResolvedBinaries,
    authoring_only: bool,
) -> SlurmProbeResult {
    let commands = [
        ("sbatch", &binaries.sbatch, None),
        ("srun", &binaries.srun, None),
        (
            "squeue",
            &binaries.squeue,
            Some("needed for status and watch"),
        ),
        (
            "sacct",
            &binaries.sacct,
            Some("needed for status and stats after a job ends"),
        ),
        (
            "scancel",
            &binaries.scancel,
            Some("needed for cancel and down"),
        ),
    ];
    let mut srun_found = false;
    let mut any_found = false;
    for (name, resolved, optional_use) in commands {
        match run_capture(resolved.value.as_str(), &["--version"]) {
            Some(version) => {
                any_found = true;
                srun_found |= name == "srun";
                items.push(Item::ok(format!("{name}: {version}")));
            }
            None if authoring_only && resolved.source == ValueSource::Builtin => {
                let message = match optional_use {
                    None => format!(
                        "{name} not found (expected on this authoring-only platform; Slurm runs on a Linux cluster)"
                    ),
                    Some(use_) => format!(
                        "{name} not found (expected on this authoring-only platform; {use_} on a cluster)"
                    ),
                };
                items.push(Item {
                    remediation: None,
                    ..Item::contextual(message, String::new())
                });
            }
            None => match optional_use {
                None => items.push(Item::error(format!("{name} not found"), SLURM_MISSING_FIX)),
                Some(use_) => items.push(Item::warn(
                    format!("{name} not found ({use_})"),
                    SLURM_MISSING_FIX,
                )),
            },
        }
    }
    SlurmProbeResult {
        srun_found,
        any_found,
    }
}

/// Tracks whether each container runtime binary was explicitly configured
/// (via CLI, settings, or env) rather than defaulting to `Builtin`.
#[derive(Debug, Clone, Copy, Default)]
struct ContainerBinaryOverrides {
    enroot: bool,
    srun: bool,
    apptainer: bool,
    singularity: bool,
}

impl ContainerBinaryOverrides {
    fn from_binaries(binaries: &ResolvedBinaries) -> Self {
        Self {
            enroot: binaries.enroot.source != ValueSource::Builtin,
            srun: binaries.srun.source != ValueSource::Builtin,
            apptainer: binaries.apptainer.source != ValueSource::Builtin,
            singularity: binaries.singularity.source != ValueSource::Builtin,
        }
    }

    fn for_backend(self, backend: RuntimeBackend) -> bool {
        match backend {
            RuntimeBackend::Pyxis => self.enroot || self.srun,
            RuntimeBackend::Apptainer => self.apptainer,
            RuntimeBackend::Singularity => self.singularity,
            RuntimeBackend::Host => false,
        }
    }

    fn any_runtime(self) -> bool {
        self.enroot || self.apptainer || self.singularity
    }
}

/// Probe results for the container runtimes `runtime.backend` can select.
struct ContainerRuntimes {
    enroot: Option<String>,
    /// `None` when `srun` itself is missing, so Pyxis could not be probed.
    pyxis: Option<bool>,
    apptainer: Option<String>,
    singularity: Option<String>,
}

impl ContainerRuntimes {
    fn usable(&self, backend: RuntimeBackend) -> bool {
        match backend {
            RuntimeBackend::Pyxis => self.enroot.is_some() && self.pyxis == Some(true),
            RuntimeBackend::Apptainer => self.apptainer.is_some(),
            RuntimeBackend::Singularity => self.singularity.is_some(),
            RuntimeBackend::Host => true,
        }
    }

    /// The container backends usable here, in preference order.
    fn usable_backends(&self) -> Vec<RuntimeBackend> {
        [
            RuntimeBackend::Pyxis,
            RuntimeBackend::Apptainer,
            RuntimeBackend::Singularity,
        ]
        .into_iter()
        .filter(|backend| self.usable(*backend))
        .collect()
    }
}

/// Container backends are alternatives: only one has to work. A missing
/// runtime blocks only when no backend is usable, or when the compose file
/// selects that backend; otherwise it is expected on this node.
#[cfg(test)]
fn check_container_runtimes(
    items: &mut Vec<Item>,
    runtimes: &ContainerRuntimes,
    requested: Option<RuntimeBackend>,
) {
    check_container_runtimes_for_platform(
        items,
        runtimes,
        requested,
        false,
        ContainerBinaryOverrides::default(),
    );
}

fn check_container_runtimes_for_platform(
    items: &mut Vec<Item>,
    runtimes: &ContainerRuntimes,
    requested: Option<RuntimeBackend>,
    authoring_only: bool,
    overrides: ContainerBinaryOverrides,
) {
    let usable = runtimes.usable_backends();
    let usable_names = usable
        .iter()
        .map(|backend| backend.as_str())
        .collect::<Vec<_>>()
        .join(", ");
    // User-level advice for a missing `backend`; `None` asks for any runtime.
    let alternatives_fix = |backend: Option<RuntimeBackend>| {
        match backend {
        Some(backend) if !usable.is_empty() => format!(
            "Load it (for example `module load {}`) or ask your site support, or switch runtime.backend to {usable_names}, which is available here.",
            backend_module_hint(backend)
        ),
        Some(backend) => format!(
            "Load it (for example `module load {}`; module names vary by site), check PATH, or ask your site support which container runtime they provide. runtime.backend=host runs without containers.",
            backend_module_hint(backend)
        ),
        None => "Load a container runtime (for example `module load apptainer`; module names vary by site), check PATH, or ask your site support which container runtime they provide. runtime.backend=host runs without containers.".to_string(),
    }
    };
    // Severity for a missing piece of `backend`.
    let missing = |backend: RuntimeBackend, message: String| -> Item {
        if authoring_only && usable.is_empty() && !overrides.for_backend(backend) {
            return Item {
                remediation: None,
                ..Item::contextual(
                    format!("{message} (expected on this authoring-only platform)"),
                    String::new(),
                )
            };
        }
        if requested == Some(backend) {
            return Item::error(
                format!(
                    "{message}; the compose file selects runtime.backend={}",
                    backend.as_str()
                ),
                alternatives_fix(Some(backend)),
            );
        }
        let context = match requested {
            // The fix is given once, on the "no container runtime is usable"
            // blocker below, instead of repeating it for every backend.
            None if usable.is_empty() => {
                return Item {
                    remediation: None,
                    ..Item::contextual(message, String::new())
                };
            }
            None => format!("{usable_names} is available here"),
            Some(RuntimeBackend::Host) => "this compose file runs without containers".to_string(),
            Some(selected) => format!(
                "the compose file selects runtime.backend={}",
                selected.as_str()
            ),
        };
        Item::contextual(
            format!(
                "{message} (only needed for runtime.backend={}; {context})",
                backend.as_str()
            ),
            format!(
                "Nothing to do unless you switch to runtime.backend={}.",
                backend.as_str()
            ),
        )
    };

    match &runtimes.enroot {
        Some(version) => items.push(Item::ok(format!("enroot: {version}"))),
        None => items.push(missing(RuntimeBackend::Pyxis, "enroot not found".into())),
    }
    match runtimes.pyxis {
        Some(true) => items.push(Item::ok("Pyxis: available")),
        Some(false) => items.push(missing(
            RuntimeBackend::Pyxis,
            "Pyxis not available (srun --help does not advertise --container-image)".into(),
        )),
        None => items.push(missing(
            RuntimeBackend::Pyxis,
            "Pyxis not checked (srun not found)".into(),
        )),
    }
    for (backend, version) in [
        (RuntimeBackend::Apptainer, &runtimes.apptainer),
        (RuntimeBackend::Singularity, &runtimes.singularity),
    ] {
        match version {
            Some(version) => items.push(Item::ok(format!("{}: {version}", backend.as_str()))),
            None => items.push(missing(backend, format!("{} not found", backend.as_str()))),
        }
    }
    if requested.is_none() && usable.is_empty() && (!authoring_only || overrides.any_runtime()) {
        items.push(Item::error(
            "no container runtime is usable: Enroot+Pyxis, Apptainer, and Singularity were all not found",
            alternatives_fix(None),
        ));
    }
}

/// The module name users typically load for a backend.
fn backend_module_hint(backend: RuntimeBackend) -> &'static str {
    match backend {
        RuntimeBackend::Pyxis => "enroot",
        RuntimeBackend::Apptainer => "apptainer",
        RuntimeBackend::Singularity => "singularity",
        RuntimeBackend::Host => "",
    }
}

fn runtime_version(runtime_bin: &str) -> Option<String> {
    run_capture(runtime_bin, &["--version"]).or_else(|| run_capture(runtime_bin, &["version"]))
}

fn pyxis_available(srun_bin: &str) -> bool {
    process_probe::capture(srun_bin, &["--help"], "srun").is_ok_and(|output| {
        String::from_utf8_lossy(&output.stdout).contains("--container-image")
            || String::from_utf8_lossy(&output.stderr).contains("--container-image")
    })
}

/// GPU tools are absent on most login nodes by design; their absence is
/// contextual, never a blocker.
fn check_gpu(items: &mut Vec<Item>) {
    if let Ok(out) = process_probe::capture("nvidia-smi", &["-L"], "nvidia-smi")
        && out.status.success()
    {
        let count = String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| l.trim_start().starts_with("GPU "))
            .count();
        items.push(Item::ok(format!("GPU: {count} NVIDIA device(s) detected")));
        return;
    }
    if let Ok(out) = process_probe::capture("amd-smi", &["list"], "amd-smi")
        && out.status.success()
    {
        let count = String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| l.trim_start().starts_with("GPU:"))
            .count();
        items.push(Item::ok(format!(
            "GPU: {count} AMD ROCm device(s) detected via amd-smi"
        )));
        return;
    }
    if let Ok(out) = process_probe::capture("rocm-smi", &["--showid"], "rocm-smi")
        && out.status.success()
    {
        let mut indices = BTreeSet::new();
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            if let Some(after) = line.split("GPU[").nth(1)
                && let Some((idx, _)) = after.split_once(']')
            {
                let idx = idx.trim();
                if !idx.is_empty() {
                    indices.insert(idx.to_string());
                }
            }
        }
        let count = indices.len();
        items.push(Item::ok(format!(
            "GPU: {count} AMD ROCm device(s) detected via rocm-smi"
        )));
        return;
    }
    items.push(Item::contextual(
        "no GPU tool (nvidia-smi, amd-smi, rocm-smi) found on this node (none needed on a login node; GPU metrics run on compute nodes)",
        "To check GPUs, run `nvidia-smi` or `amd-smi`/`rocm-smi` inside a GPU allocation (for example `srun --gres=gpu:1 nvidia-smi`).",
    ));
}

/// The cache directory doctor checks: the spec's `slurm.cache_dir`, or the
/// builtin default from [`crate::path_util::default_cache_dir`].
fn resolve_doctor_cache_dir(active_cache_dir: Option<&Path>) -> PathBuf {
    active_cache_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(crate::path_util::default_cache_dir)
}

/// Checks the cache directory without touching disk: an existing directory
/// must be writable; a missing one must have a writable existing ancestor
/// (`prepare` creates it later). The search for that ancestor only climbs past
/// components that do not exist: an ancestor that exists but is not a
/// directory, or one that cannot be inspected (for example permission
/// denied), is a blocker because `prepare` could not create the cache there.
fn check_cache_dir(items: &mut Vec<Item>, cache_dir: &Path) {
    const FIX: &str = "Set slurm.cache_dir to a writable shared path (visible from login and compute nodes), or fix its permissions.";
    let missing = match fs::metadata(cache_dir) {
        Ok(metadata) if metadata.is_dir() => {
            if dir_is_writable(cache_dir) {
                items.push(Item::ok(format!(
                    "cache dir: {} (writable)",
                    cache_dir.display()
                )));
            } else {
                items.push(Item::error(
                    format!("cache dir {} is not writable", cache_dir.display()),
                    FIX,
                ));
            }
            return;
        }
        Ok(_) => {
            items.push(Item::error(
                format!(
                    "cache dir {} exists but is not a directory",
                    cache_dir.display()
                ),
                FIX,
            ));
            return;
        }
        Err(err) => err,
    };
    if !cache_path_is_absent(&missing) {
        items.push(Item::error(
            format!(
                "cache dir {} cannot be inspected: {missing}",
                cache_dir.display()
            ),
            FIX,
        ));
        return;
    }
    let mut ancestor = cache_dir;
    loop {
        let Some(parent) = ancestor.parent() else {
            items.push(Item::error(
                format!(
                    "cache dir {} has no existing parent directory",
                    cache_dir.display()
                ),
                FIX,
            ));
            return;
        };
        ancestor = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        match fs::metadata(ancestor) {
            Ok(metadata) if metadata.is_dir() => {
                if dir_is_writable(ancestor) {
                    items.push(Item::ok(format!(
                        "cache dir: {} does not exist yet; would create it ({} is writable)",
                        cache_dir.display(),
                        ancestor.display()
                    )));
                } else {
                    items.push(Item::error(
                        format!(
                            "cache dir {} does not exist and {} is not writable",
                            cache_dir.display(),
                            ancestor.display()
                        ),
                        FIX,
                    ));
                }
                return;
            }
            Ok(_) => {
                items.push(Item::error(
                    format!(
                        "cache dir {} cannot be created: {} exists but is not a directory",
                        cache_dir.display(),
                        ancestor.display()
                    ),
                    FIX,
                ));
                return;
            }
            Err(err) if cache_path_is_absent(&err) => {}
            Err(err) => {
                items.push(Item::error(
                    format!(
                        "cache dir {} cannot be created: cannot inspect {}: {err}",
                        cache_dir.display(),
                        ancestor.display()
                    ),
                    FIX,
                ));
                return;
            }
        }
        if ancestor == Path::new(".") {
            items.push(Item::error(
                format!(
                    "cache dir {} has no existing parent directory",
                    cache_dir.display()
                ),
                FIX,
            ));
            return;
        }
    }
}

/// Whether a metadata error only means "this path does not exist", so the
/// ancestor search may keep climbing. `NotADirectory` (a file somewhere above)
/// also climbs, which then reports that file as the blocker by name.
fn cache_path_is_absent(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
    )
}

/// Whether the current user may create entries in `dir`, checked with
/// `access(2)` so `doctor` never writes to disk.
#[cfg(unix)]
fn dir_is_writable(dir: &Path) -> bool {
    use std::os::unix::ffi::OsStrExt;
    let Ok(path) = std::ffi::CString::new(dir.as_os_str().as_bytes()) else {
        return false;
    };
    // SAFETY: `path` is a valid NUL-terminated string that outlives the call,
    // and access(2) only reads it.
    unsafe { libc::access(path.as_ptr(), libc::W_OK | libc::X_OK) == 0 }
}

/// Without `access(2)` the check reads the directory's read-only attribute,
/// which also keeps `doctor` from writing to disk.
#[cfg(not(unix))]
fn dir_is_writable(dir: &Path) -> bool {
    fs::metadata(dir).is_ok_and(|metadata| metadata.is_dir() && !metadata.permissions().readonly())
}

/// Where hpc-compose completions are installed, if anywhere: a zsh function
/// file on `~/.zfunc` or `$FPATH`, the fish or bash-completion user
/// directories, or a shell rc file that sources `hpc-compose completions`.
fn installed_completions() -> Option<String> {
    let home = env::var_os("HOME").map(PathBuf::from)?;
    let config_home = env::var_os("XDG_CONFIG_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".config"));
    let data_home = env::var_os("XDG_DATA_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| home.join(".local/share"));
    let mut files = vec![
        home.join(".zfunc/_hpc-compose"),
        config_home.join("fish/completions/hpc-compose.fish"),
        data_home.join("bash-completion/completions/hpc-compose"),
    ];
    if let Some(fpath) = env::var_os("FPATH") {
        files.extend(env::split_paths(&fpath).map(|dir| dir.join("_hpc-compose")));
    }
    if let Some(file) = files.iter().find(|file| file.is_file()) {
        return Some(file.display().to_string());
    }
    [".bashrc", ".zshrc"]
        .into_iter()
        .map(|rc| home.join(rc))
        .find(|rc| {
            fs::read_to_string(rc)
                .is_ok_and(|contents| contents.contains("hpc-compose completions"))
        })
        .map(|rc| rc.display().to_string())
}

/// A one-line tip for enabling completions in the user's shell.
fn completion_tip(shell: Option<&str>) -> String {
    let shell = shell
        .and_then(|shell| Path::new(shell).file_name())
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    let how = match shell {
        "zsh" => {
            "run `hpc-compose completions zsh > ~/.zfunc/_hpc-compose` (with ~/.zfunc on your fpath)"
        }
        "fish" => {
            "run `hpc-compose completions fish > ~/.config/fish/completions/hpc-compose.fish`"
        }
        _ => "add `source <(hpc-compose completions bash)` to ~/.bashrc",
    };
    format!("enable shell completions: {how}")
}

fn doctor_next_step(
    has_errors: bool,
    authoring_only_without_slurm: bool,
    command_context: &str,
) -> String {
    if has_errors {
        format!("hpc-compose doctor{command_context}   # after fixing the blockers above")
    } else if authoring_only_without_slurm {
        format!(
            "hpc-compose up{command_context} --remote=<login-host>   # submit from this laptop to a Linux Slurm login node"
        )
    } else {
        format!(
            "hpc-compose preflight{command_context}   # check a compose file against this environment"
        )
    }
}

fn print_doctor_report(
    outcome: &DoctorOutcome,
    target: &DoctorTarget<'_>,
    options: &DoctorOptions,
) {
    let report = &outcome.report;
    output::print_report_stdout("Doctor", report, options.verbose);
    if options.quiet {
        return;
    }
    let style = crate::term::StyleContext::stdout();
    if let Some(tip) = &outcome.completion_tip {
        println!("{} {tip}", style.muted("Tip:"));
    }
    let command_context = target.command_context.as_deref().unwrap_or_default();
    let next = doctor_next_step(
        report.has_errors(),
        outcome.authoring_only_without_slurm,
        command_context,
    );
    output::print_next_steps(&[next]);
}

#[cfg(test)]
#[path = "checks_tests.rs"]
mod tests;
