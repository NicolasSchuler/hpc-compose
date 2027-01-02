//! Input-loading adapters shared across commands.
//!
//! These helpers discover cluster metadata from a resolved compose-file
//! location or turn a compose file on disk into a [`Plan`], [`RuntimePlan`], or
//! [`EffectiveComposeConfig`] via the planner/prepare pipeline. They are
//! orchestration concerns (not presentation), so they live in the commands
//! layer rather than the output module.

use std::collections::BTreeMap;
use std::env;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cluster::ClusterProfile;
use hpc_compose::context::{ResolvedContext, ResourceProfile, ValueSource};
use hpc_compose::diagnostics::{Level, Report};
use hpc_compose::planner::{Plan, PlanOptions, build_plan_with_options};
use hpc_compose::prepare::PrepareOptions;
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::{
    CommandSpec, ComposeInput, ComposeSpec, EffectiveComposeConfig, OverlayProvenance, ResolvedSpec,
};

/// Parsed CLI `--wrap <[SERVICE=]ARGV>` override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WrapOverride {
    /// Target service name, or `None` when applied to all services.
    pub(crate) service: Option<String>,
    /// Tokenized wrapper argv.
    pub(crate) argv: Vec<String>,
}

/// Parses one CLI `--wrap <[SERVICE=]ARGV>` flag value.
///
/// Treats the prefix before `=` as a service name only when `=` appears before
/// any whitespace and the prefix is non-empty, does not start with `-`, and
/// contains no `/`, `'`, or `"`. This ensures global wrappers with flag
/// values such as `--wrap "nsys profile --trace=cuda,nvtx"` are never mistaken
/// for service-scoped overrides.
pub(crate) fn parse_wrap_override(raw: &str) -> Result<WrapOverride> {
    if raw.contains('\n') || raw.contains('\r') {
        bail!("--wrap must be a single-line wrapper command");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--wrap must contain at least one wrapper token");
    }
    let (service, argv_raw) = split_service_wrap_target(trimmed);
    let argv = crate::shell_quote::split_wrap_words(argv_raw)
        .map_err(|err| anyhow::anyhow!("invalid --wrap value '{raw}': {err}"))?;
    let Some(program) = argv.first() else {
        bail!("--wrap must contain at least one wrapper token");
    };
    if program.trim().is_empty() {
        bail!("--wrap program name must not be empty");
    }
    if program.starts_with('-') {
        bail!(
            "--wrap starts with '{program}', which srun would parse as its own option; start --wrap with the wrapper executable (for example `nsys profile ...`)"
        );
    }
    Ok(WrapOverride {
        service: service.map(str::to_string),
        argv,
    })
}

/// Parses a slice of repeatable CLI `--wrap` flags.
pub(crate) fn parse_wrap_overrides(raw: &[String]) -> Result<Vec<WrapOverride>> {
    raw.iter().map(|entry| parse_wrap_override(entry)).collect()
}

fn split_service_wrap_target(raw: &str) -> (Option<&str>, &str) {
    let Some(eq_idx) = raw.find('=') else {
        return (None, raw);
    };
    let prefix = &raw[..eq_idx];
    if prefix.is_empty()
        || prefix.starts_with('-')
        || prefix
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, '/' | '\'' | '"'))
    {
        return (None, raw);
    }
    (Some(prefix), &raw[eq_idx + 1..])
}

/// Applies parsed CLI `--wrap` overrides onto `spec` in precedence order:
/// service-scoped CLI `--wrap <svc>=...` > global CLI `--wrap ...` > YAML `wrap:`.
pub(crate) fn apply_wrap_overrides(
    spec: &mut ComposeSpec,
    overrides: &[WrapOverride],
) -> Result<()> {
    if overrides.is_empty() {
        return Ok(());
    }
    let service_names: Vec<&str> = spec.services.keys().map(String::as_str).collect();
    let mut global_wrap: Option<&[String]> = None;
    let mut per_service: BTreeMap<&str, &[String]> = BTreeMap::new();
    for entry in overrides {
        match entry.service.as_deref() {
            Some(name) => {
                if !spec.services.contains_key(name) {
                    bail!(
                        "{}",
                        crate::suggest::unknown_name("--wrap service", name, &service_names)
                    );
                }
                per_service.insert(name, &entry.argv);
            }
            None => {
                global_wrap = Some(&entry.argv);
            }
        }
    }
    for (name, service) in &mut spec.services {
        if let Some(argv) = per_service.get(name.as_str()).copied().or(global_wrap) {
            service.wrap = Some(CommandSpec::Vec(argv.to_vec()));
            service
                .resolved_wrap_argv(name)
                .with_context(|| format!("invalid --wrap override for service '{name}'"))?;
        }
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct LoadRequest<'a> {
    input: ComposeInput,
    vars: &'a BTreeMap<String, String>,
    cache_dir_default: Option<&'a Path>,
    resource_profiles: &'a BTreeMap<String, ResourceProfile>,
    wrap_overrides: Vec<WrapOverride>,
}

impl<'a> LoadRequest<'a> {
    pub(crate) fn from_context(context: &'a ResolvedContext) -> Self {
        let paths = context.effective_compose_files();
        let input = context
            .compose_input
            .as_ref()
            .filter(|input| input.paths() == paths)
            .cloned()
            .unwrap_or_else(|| ComposeInput::capture(&paths));
        Self::with_input(context, input)
    }

    fn with_input(context: &'a ResolvedContext, input: ComposeInput) -> Self {
        Self {
            input,
            vars: &context.interpolation_vars,
            cache_dir_default: Some(&context.cache_dir.value),
            resource_profiles: &context.resource_profiles,
            wrap_overrides: Vec::new(),
        }
    }

    pub(crate) fn with_wrap_overrides(mut self, raw: &[String]) -> Result<Self> {
        self.wrap_overrides = parse_wrap_overrides(raw)?;
        Ok(self)
    }

    pub(crate) fn reload(context: &'a ResolvedContext) -> Self {
        Self::with_input(
            context,
            ComposeInput::capture(&context.effective_compose_files()),
        )
    }

    pub(crate) fn verify_unchanged(&self) -> Result<()> {
        self.input.verify_unchanged()
    }

    pub(crate) fn resolve_spec(&self) -> Result<ResolvedSpec> {
        validate_compose_input_paths(self.input.paths())?;
        self.input.resolve(self.vars)
    }

    pub(crate) fn referenced_variables(&self) -> std::collections::BTreeSet<String> {
        self.input.referenced_variables(self.vars)
    }

    /// Resolves which referenced interpolation variables are actually missing
    /// (required and unset, or empty under `:?`), leaving optional defaulted
    /// variables (`${OPT:-default}` / `${OPT-default}`) out of the returned set.
    pub(crate) fn missing_required_variables(&self) -> std::collections::BTreeSet<String> {
        let mut working = self.vars.clone();
        let mut missing = std::collections::BTreeSet::new();
        let max_iters = self.referenced_variables().len().saturating_add(2);
        for _ in 0..max_iters {
            match self.input.resolve(&working) {
                Ok(_) => break,
                Err(err) => {
                    let Some(name) = err.chain().find_map(|cause| {
                        cause
                            .downcast_ref::<hpc_compose::spec_error::SpecError>()
                            .and_then(|spec_err| match spec_err {
                                hpc_compose::spec_error::SpecError::MissingVariable { name }
                                | hpc_compose::spec_error::SpecError::RequiredVariableUnset {
                                    name,
                                    ..
                                } => Some(name.clone()),
                                _ => None,
                            })
                    }) else {
                        break;
                    };
                    if !missing.insert(name.clone()) {
                        break;
                    }
                    working.insert(name, "1".to_string());
                }
            }
        }
        missing
    }

    /// Validates that each compose input path is a non-empty regular file
    /// (catching `-f <dir>` and blank/comment-only YAML before serde runs).
    pub(crate) fn validate_paths(&self) -> Result<()> {
        validate_compose_input_paths(self.input.paths())
    }

    /// Build the plan only after interpolating and applying any overrides.
    /// The planner applies resource defaults and checks the final geometry.
    fn resolve_with_overrides(
        self,
        apply: impl FnOnce(&mut crate::spec::SlurmConfig),
    ) -> Result<(ResolvedSpec, Plan)> {
        let mut resolved = self.resolve_spec()?;
        apply_wrap_overrides(&mut resolved.spec, &self.wrap_overrides)?;
        let mut executable = resolved.spec.clone();
        apply(&mut executable.slurm);
        let plan = build_plan_with_options(
            &self.input.paths()[0],
            executable,
            PlanOptions {
                cache_dir_default: self.cache_dir_default.map(Path::to_path_buf),
                resource_profiles: self.resource_profiles.clone(),
                ..PlanOptions::default()
            },
        )?;
        Ok((resolved, plan))
    }

    pub(crate) fn resolve(self) -> Result<(ResolvedSpec, Plan)> {
        self.resolve_with_overrides(|_| {})
    }
}

pub(crate) struct LoadedSubmission {
    pub(crate) effective_config: EffectiveComposeConfig,
    pub(crate) runtime_plan: RuntimePlan,
}

pub(crate) fn prepare_options(
    context: &ResolvedContext,
    keep_failed_prep: bool,
    force_rebuild: bool,
    verbose: bool,
) -> PrepareOptions {
    PrepareOptions {
        enroot_bin: context.binaries.enroot.value.clone(),
        apptainer_bin: context.binaries.apptainer.value.clone(),
        singularity_bin: context.binaries.singularity.value.clone(),
        cosign_bin: context.binaries.cosign.value.clone(),
        container_verify_key: context.trust.container_verify_key.clone(),
        default_verify_policy: context.trust.containers,
        keep_failed_prep,
        force_rebuild,
        enroot_temp_dir: context.enroot_temp_dir.clone(),
        verbose: Some(verbose || hpc_compose::prepare::prepare_verbose_enabled()),
        ..PrepareOptions::default()
    }
}

/// Builds [`crate::preflight::Options`] from a [`ResolvedContext`] (`ARCH-13`),
/// centralizing the 7 binary-path fields shared by every preflight caller.
pub(crate) fn preflight_options(
    context: &ResolvedContext,
    require_submit_tools: bool,
    skip_prepare: bool,
    fs_probes: bool,
    cluster_profile: Option<ClusterProfile>,
) -> crate::preflight::Options {
    crate::preflight::Options {
        enroot_bin: context.binaries.enroot.value.clone(),
        apptainer_bin: context.binaries.apptainer.value.clone(),
        singularity_bin: context.binaries.singularity.value.clone(),
        sbatch_bin: context.binaries.sbatch.value.clone(),
        scancel_bin: context.binaries.scancel.value.clone(),
        srun_bin: context.binaries.srun.value.clone(),
        scontrol_bin: context.binaries.scontrol.value.clone(),
        require_submit_tools,
        skip_prepare,
        fs_probes,
        fs_probe_timeout: crate::preflight::Options::default().fs_probe_timeout,
        cluster_profile,
    }
}

fn validate_compose_input_paths(paths: &[PathBuf]) -> Result<()> {
    for path in paths {
        if path == Path::new("-") {
            continue;
        }
        if path.is_dir() {
            return Err(hpc_compose::exit::UsageError::new(format!(
                "compose file path '{}' is a directory, not a YAML file; pass a compose file path with -f <path/to/compose.yaml>",
                path.display()
            ))
            .into());
        }
        if path.is_file()
            && let Ok(raw) = std::fs::read_to_string(path)
            && is_yaml_effectively_empty(&raw)
        {
            return Err(hpc_compose::exit::UsageError::new(format!(
                "compose file '{}' is empty; add a `services:` section (for example: services: {{ app: {{ image: alpine:3.20, command: [echo, hello] }} }})",
                path.display()
            ))
            .into());
        }
    }
    Ok(())
}

fn is_yaml_effectively_empty(raw: &str) -> bool {
    raw.lines().all(|line| {
        let trimmed = line.trim();
        trimmed.is_empty() || trimmed.starts_with('#') || trimmed == "---" || trimmed == "..."
    })
}

/// Candidate non-node-local shared storage roots detected from the environment
/// (`$WORK`, `$SCRATCH`, `$PROJECT`, `$LSDFPROJECTS`, `$BEEOND`) or configured
/// hpc-workspace (`ws_find`), never suggesting node-local `/tmp`.
fn detect_shared_cache_candidates(workspace_name: Option<&str>) -> Vec<String> {
    let home = env::var_os("HOME").map(PathBuf::from);
    let mut candidates = Vec::new();
    for var in ["WORK", "SCRATCH", "PROJECT", "LSDFPROJECTS", "BEEOND"] {
        let Ok(raw) = env::var(var) else {
            continue;
        };
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            continue;
        }
        let path = Path::new(trimmed);
        if !path.is_absolute() || crate::path_util::is_node_local_path(trimmed) {
            continue;
        }
        if home.as_deref().is_some_and(|h| path.starts_with(h)) {
            continue;
        }
        candidates.push(format!(
            "${var}/hpc-compose-cache ({})",
            path.join("hpc-compose-cache").display()
        ));
    }
    if let Some(ws) = workspace_name.filter(|name| !name.trim().is_empty()) {
        candidates.push(format!("$(ws_find {ws})/hpc-compose-cache"));
    } else if ws_find_on_path() {
        candidates.push(
            "a workspace allocated with `hpc-compose workspace allocate` (ws_find)".to_string(),
        );
    }
    candidates
}

fn ws_find_on_path() -> bool {
    let Some(path_var) = env::var_os("PATH") else {
        return false;
    };
    env::split_paths(&path_var).any(|dir| dir.join("ws_find").is_file())
}

/// Detects whether `path` resides on a known cluster shared filesystem using
/// `/proc/mounts` on Linux.
fn detect_shared_fs_type(path: &Path) -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        let proc_mounts = std::fs::read_to_string("/proc/mounts").ok()?;
        detect_shared_fs_from_mounts(path, &proc_mounts).map(str::to_string)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        None
    }
}

#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn detect_shared_fs_from_mounts<'a>(path: &Path, proc_mounts: &'a str) -> Option<&'a str> {
    const SHARED_FS_TYPES: &[&str] = &[
        "nfs",
        "nfs4",
        "lustre",
        "gpfs",
        "beegfs",
        "fhgfs",
        "ceph",
        "panfs",
        "wekafs",
        "glusterfs",
        "spectrumscale",
    ];
    let normalized = crate::path_util::normalize_path(path.to_path_buf());
    let mut best: Option<(usize, &'a str)> = None;
    for line in proc_mounts.lines() {
        let mut fields = line.split_whitespace();
        let _device = fields.next()?;
        let Some(mount_point_raw) = fields.next() else {
            continue;
        };
        let Some(fs_type) = fields.next() else {
            continue;
        };
        let mount_point = Path::new(mount_point_raw);
        if normalized.starts_with(mount_point) {
            let depth = mount_point.as_os_str().len();
            if best.is_none_or(|(best_depth, _)| depth >= best_depth) {
                best = Some((depth, fs_type));
            }
        }
    }
    best.and_then(|(_, fs_type)| {
        SHARED_FS_TYPES
            .iter()
            .copied()
            .find(|known| known.eq_ignore_ascii_case(fs_type))
    })
}

/// Produces the warning message and remediation text when `slurm.cache_dir`
/// resolves under `$HOME` (`CLI-14`), naming concrete detected shared storage
/// paths (`$WORK`, `$SCRATCH`, `ws_find`) and softening wording to quota
/// advice when Linux confirms `$HOME` is already on a shared cluster FS.
pub(crate) fn cache_dir_home_advice(
    cache_dir: &Path,
    defaulted: bool,
    workspace_name: Option<&str>,
) -> (String, String) {
    let verb = if defaulted {
        "defaults under HOME"
    } else {
        "resolves under HOME"
    };
    let shared_fs = detect_shared_fs_type(cache_dir);
    let message = match shared_fs.as_deref() {
        Some(fs_type) => format!(
            "cache directory {verb}: {} (mounted on {fs_type}; shared across nodes, but HOME quotas are often small for container images)",
            cache_dir.display()
        ),
        None => format!(
            "cache directory {verb}: {}; use shared storage visible to compute nodes with adequate quota",
            cache_dir.display()
        ),
    };
    let candidates = detect_shared_cache_candidates(workspace_name);
    let remediation = if !candidates.is_empty() {
        format!(
            "Set `slurm.cache_dir` to shared storage with enough quota, for example: {}",
            candidates.join(" or ")
        )
    } else if shared_fs.is_some() {
        "HOME is on a shared filesystem, but container images can exhaust HOME quotas; set `slurm.cache_dir` to a larger shared directory such as `$WORK/hpc-compose-cache` or `$SCRATCH/hpc-compose-cache`.".to_string()
    } else {
        "Prepare runs on the login node, but compute nodes must reuse the same cache at runtime. Set `slurm.cache_dir` to shared storage such as `$WORK/hpc-compose-cache`, `$SCRATCH/hpc-compose-cache`, or an allocated workspace.".to_string()
    };
    (message, remediation)
}

/// Enriches a preflight report with context-aware ergonomics (`CLI-14`, `CLI-27`):
/// - Names concrete detected shared storage candidates (`$WORK`, `$SCRATCH`,
///   `ws_find`) and Linux shared-FS quota wording for `$HOME` cache-dir warnings.
/// - On macOS, classifies missing default (`Builtin`) Slurm/container runtime
///   tools as expected (`contextual`) instead of hard blockers, suggesting
///   `hpc-compose up --remote=<login-host>`.
/// - Suppresses anonymous Docker Hub pull warnings when checking purely on an
///   authoring-only macOS laptop or when the service's base image is already
///   present in the cache.
pub(crate) fn enrich_preflight_report(
    plan: &RuntimePlan,
    context: &ResolvedContext,
    report: &mut Report,
) {
    let workspace_name = context.workspace.as_ref().and_then(|ws| ws.name.as_deref());
    let login_target = context
        .login_host
        .as_deref()
        .filter(|h| !h.trim().is_empty())
        .unwrap_or("<login-host>");
    let macos_authoring_only = crate::platform::is_macos()
        && context.binaries.sbatch.source == ValueSource::Builtin
        && context.binaries.srun.source == ValueSource::Builtin
        && context.binaries.enroot.source == ValueSource::Builtin
        && context.binaries.apptainer.source == ValueSource::Builtin
        && context.binaries.singularity.source == ValueSource::Builtin;

    let cached_services: std::collections::BTreeSet<&str> = plan
        .ordered_services
        .iter()
        .filter(|service| {
            let base = hpc_compose::runtime_plan::base_image_path_for_backend(
                &plan.cache_dir,
                service,
                plan.runtime.backend,
            );
            matches!(
                crate::cache::observation::base_image_presence(&base, service),
                crate::cache::observation::ArtifactPresence::Present
            )
        })
        .map(|service| service.name.as_str())
        .collect();

    let mut retained = Vec::with_capacity(report.items.len());
    for mut item in std::mem::take(&mut report.items) {
        // CLI-14: enrich HOME cache_dir warning with concrete shared storage candidates.
        if item.level == Level::Warn
            && (item
                .message
                .starts_with("cache directory defaults under HOME:")
                || item
                    .message
                    .starts_with("cache directory resolves under HOME:"))
        {
            let defaulted = item
                .message
                .starts_with("cache directory defaults under HOME:");
            let (message, remediation) =
                cache_dir_home_advice(&plan.cache_dir, defaulted, workspace_name);
            item.message = message;
            item.remediation = Some(remediation);
            retained.push(item);
            continue;
        }

        // CLI-27: suppress noisy anonymous Docker Hub warning on macOS authoring-only
        // checks or when the service's base image is already cached locally.
        if item.level == Level::Warn
            && item
                .message
                .starts_with("Docker Hub credentials not found for service '")
        {
            let service_cached = item
                .message
                .strip_prefix("Docker Hub credentials not found for service '")
                .and_then(|rest| rest.split('\'').next())
                .is_some_and(|svc| cached_services.contains(svc));
            if macos_authoring_only || service_cached {
                continue;
            }
        }

        // CLI-27: on macOS, missing default Builtin cluster/runtime binaries are
        // expected on an authoring laptop (consistent with `doctor`). Explicit
        // CLI/settings overrides still stay blockers.
        if crate::platform::is_macos() && item.level == Level::Error {
            if let Some(binary) = missing_default_cluster_binary(&item.message, context) {
                item.level = Level::Warn;
                item.contextual = true;
                item.message = format!("{binary} not found (expected on macOS authoring host)");
                item.remediation = Some(format!(
                    "Run from a Linux Slurm login node or submit remotely with `hpc-compose up --remote={login_target}`."
                ));
            } else if context.binaries.srun.source == ValueSource::Builtin
                && (item.message.contains("srun --help") || item.message.contains("Pyxis support"))
            {
                item.level = Level::Warn;
                item.contextual = true;
                item.remediation = Some(format!(
                    "Slurm/Pyxis probes require a Linux login node; submit remotely with `hpc-compose up --remote={login_target}`."
                ));
            }
        }

        retained.push(item);
    }
    report.items = retained;
}

fn missing_default_cluster_binary<'a>(
    message: &'a str,
    context: &ResolvedContext,
) -> Option<&'a str> {
    let binary = message
        .strip_prefix("required binary '")
        .and_then(|rest| rest.strip_suffix("' was not found"))?;
    let b = &context.binaries;
    let is_builtin = |resolved: &hpc_compose::context::ResolvedValue<String>| {
        resolved.source == ValueSource::Builtin && resolved.value == binary
    };
    if is_builtin(&b.sbatch)
        || is_builtin(&b.srun)
        || is_builtin(&b.scontrol)
        || is_builtin(&b.scancel)
        || is_builtin(&b.enroot)
        || is_builtin(&b.apptainer)
        || is_builtin(&b.singularity)
    {
        Some(binary)
    } else {
        None
    }
}

pub(crate) fn load_discovered_cluster_profile(
    context: &ResolvedContext,
) -> Result<Option<ClusterProfile>> {
    if let Some(configured) = context.cluster_profile.as_deref() {
        return Ok(Some(hpc_compose::cluster::load_cluster_profile(
            configured,
        )?));
    }
    let start = context
        .compose_file
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    hpc_compose::cluster::load_discovered_cluster_profile(start)
}

#[cfg(test)]
pub(crate) fn load_plan_from_path(path: &Path) -> Result<Plan> {
    let spec = ComposeSpec::load(path)?;
    hpc_compose::planner::build_plan(path, spec)
}

#[cfg(test)]
pub(crate) fn load_runtime_plan_from_path(path: &Path) -> Result<RuntimePlan> {
    let plan = load_plan_from_path(path)?;
    Ok(build_runtime_plan(&plan))
}

/// Static checks inspect service definitions and allocation metadata only.
/// Do not open local images or recursively fingerprint preparation mounts.
/// Keep this projection out of rendering, cache inspection and execution.
pub(crate) fn analysis_plan(plan: &Plan) -> RuntimePlan {
    crate::runtime_plan::build_runtime_plan_with_fingerprinter(plan, |_| String::new())
}

pub(crate) fn load_plan_with_provenance(
    request: LoadRequest<'_>,
) -> Result<(Plan, OverlayProvenance)> {
    let (resolved, plan) = request.resolve()?;
    Ok((plan, resolved.provenance))
}

pub(crate) fn effective_config_from_spec_and_plan(
    mut spec: ComposeSpec,
    plan: &Plan,
) -> Result<EffectiveComposeConfig> {
    spec.slurm = plan.slurm.clone();
    let normalized_policies = plan
        .ordered_services
        .iter()
        .map(|service| (service.name.clone(), service.failure_policy.clone()))
        .collect::<BTreeMap<_, _>>();
    spec.effective_config(&plan.cache_dir, &normalized_policies)
}

pub(crate) fn load_plan(request: LoadRequest<'_>) -> Result<Plan> {
    let (_, plan) = request.resolve()?;
    Ok(plan)
}

pub(crate) fn load_runtime_plan(request: LoadRequest<'_>) -> Result<RuntimePlan> {
    let plan = load_plan(request)?;
    Ok(build_runtime_plan(&plan))
}

pub(crate) fn load_effective_config(request: LoadRequest<'_>) -> Result<EffectiveComposeConfig> {
    let (resolved, plan) = request.resolve()?;
    effective_config_from_spec_and_plan(resolved.spec, &plan)
}

pub(crate) fn load_effective_config_with_spec_cache_dir(
    request: LoadRequest<'_>,
) -> Result<(EffectiveComposeConfig, Option<String>)> {
    let (resolved, plan) = request.resolve()?;
    let explicit_cache_dir = resolved.spec.slurm.cache_dir.clone();
    let effective = effective_config_from_spec_and_plan(resolved.spec, &plan)?;
    Ok((effective, explicit_cache_dir))
}

pub(crate) fn load_submission_inputs(request: LoadRequest<'_>) -> Result<LoadedSubmission> {
    load_submission_with_overrides(request, |_| {})
}

/// Apply invocation-specific settings once, before deriving either the
/// persisted effective configuration or the executable runtime plan.
pub(crate) fn load_submission_with_overrides(
    request: LoadRequest<'_>,
    apply: impl FnOnce(&mut crate::spec::SlurmConfig),
) -> Result<LoadedSubmission> {
    let (resolved, plan) = request.resolve_with_overrides(apply)?;
    let effective_config = effective_config_from_spec_and_plan(resolved.spec, &plan)?;
    let runtime_plan = build_runtime_plan(&plan);
    Ok(LoadedSubmission {
        effective_config,
        runtime_plan,
    })
}

pub(crate) fn run_static_preflight(
    plan: &RuntimePlan,
    profile: Option<&ClusterProfile>,
    inspect_submission_environment: bool,
) -> crate::diagnostics::Report {
    crate::lint::run_static_report(plan, profile, inspect_submission_environment)
}

pub(crate) fn run_preflight_with_static(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    inspect_submission_environment: bool,
) -> crate::diagnostics::Report {
    run_preflight_with_static_reporting(
        plan,
        options,
        inspect_submission_environment,
        &crate::preflight::NoopFsProbeReporter,
    )
}

fn run_preflight_with_static_reporting(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    inspect_submission_environment: bool,
    fs_probe_reporter: &dyn crate::preflight::FsProbeReporter,
) -> crate::diagnostics::Report {
    let mut report = run_static_preflight(
        plan,
        options.cluster_profile.as_ref(),
        inspect_submission_environment,
    );
    let host = crate::preflight::run_with_fs_probe_reporter(plan, options, fs_probe_reporter);
    report.items = host.items;
    report
}

pub(crate) fn run_preflight_checks_for_context(
    plan: &RuntimePlan,
    context: &ResolvedContext,
    options: &crate::preflight::Options,
) -> crate::diagnostics::Report {
    let mut report = run_preflight_with_static(plan, options, options.require_submit_tools);
    enrich_preflight_report(plan, context, &mut report);
    report
}

/// [`run_preflight_checks_for_context`], reporting `--fs-probes` progress to `reporter`.
pub(crate) fn run_preflight_checks_reporting_fs_probes_for_context(
    plan: &RuntimePlan,
    context: &ResolvedContext,
    options: &crate::preflight::Options,
    reporter: &dyn crate::preflight::FsProbeReporter,
) -> crate::diagnostics::Report {
    let mut report =
        run_preflight_with_static_reporting(plan, options, options.require_submit_tools, reporter);
    enrich_preflight_report(plan, context, &mut report);
    report
}

pub(crate) fn run_preflight_checks(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
) -> crate::diagnostics::Report {
    run_preflight_with_static(plan, options, options.require_submit_tools)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::context::{ResolveRequest, resolve_with_compose_files};

    #[test]
    fn static_checks_do_not_depend_on_the_contents_of_local_images_or_build_mounts() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let compose = root.join("compose.yaml");
        let image = root.join("base.sqsh");
        let mount = root.join("input");
        fs::write(
            &compose,
            r#"
services:
  app:
    image: ./base.sqsh
    command: echo hello
    prepare:
      commands: [echo]
      mounts: ["./input:/input:ro"]
"#,
        )
        .unwrap();
        fs::write(&image, "first image").unwrap();
        fs::write(&mount, "first input").unwrap();
        let plan = load_plan_from_path(&compose).unwrap();
        let diagnostic = analysis_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        let first = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        fs::write(&image, "different image").unwrap();
        let second = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        assert_ne!(first, second);
        assert_eq!(
            diagnostic,
            analysis_plan(&plan).ordered_services[0].runtime_image
        );
        fs::write(&mount, "different input").unwrap();
        assert_ne!(
            second,
            build_runtime_plan(&plan).ordered_services[0].runtime_image
        );
        assert_eq!(
            diagnostic,
            analysis_plan(&plan).ordered_services[0].runtime_image
        );
    }

    #[test]
    fn one_overlay_read_feeds_secrets_provenance_variables_and_the_execution_request() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let base = root.join("compose.yaml");
        let overlay = root.join("overlay.yaml");
        let template = root.join("template.yaml");
        let primary = "extends: template.yaml\nservices:\n  app:\n    image: alpine:3.20\n";
        fs::write(&base, primary).unwrap();
        fs::write(&template, "services:\n  app:\n    command: echo hello\n").unwrap();
        fs::write(root.join("secret"), "a-private-input").unwrap();
        fs::write(
            &overlay,
            r#"
secrets:
  MESSAGE: {file: secret}
services:
  app:
    environment:
      VALUE: ${MESSAGE}
      DEFAULT: ${HPC_TEST_UNUSED_CAPTURE:-fallback}
"#,
        )
        .unwrap();
        let context = resolve_with_compose_files(
            &ResolveRequest {
                cwd: root.to_owned(),
                ..Default::default()
            },
            &[base.clone(), overlay.clone()],
        )
        .unwrap();
        for path in [&base, &template, &overlay] {
            fs::write(path, "services: [").unwrap();
        }
        let request = LoadRequest::from_context(&context);
        assert!(request.verify_unchanged().is_err());
        let (resolved, plan) = request.clone().resolve().unwrap();
        assert_eq!(resolved.primary_text.as_ref(), primary);
        assert!(resolved.referenced.contains("MESSAGE"));
        assert!(
            resolved
                .missing_defaults
                .contains("HPC_TEST_UNUSED_CAPTURE")
        );
        assert_eq!(
            resolved
                .provenance
                .source_file_for("services.app.environment.VALUE"),
            Some(overlay.as_path())
        );
        assert!(context.secret_values().contains("a-private-input"));
        assert!(
            plan.ordered_services[0]
                .environment
                .contains(&("VALUE".into(), "a-private-input".into()))
        );
        let submission = load_submission_with_overrides(request.clone(), |slurm| {
            slurm.time = Some("00:02:00".into())
        })
        .unwrap();
        assert_eq!(
            submission.effective_config.slurm.time,
            submission.runtime_plan.slurm.time
        );
        assert!(load_effective_config(request).unwrap().slurm.time.is_none());
        assert!(LoadRequest::reload(&context).resolve().is_err());
    }

    #[test]
    fn malformed_overlay_preserves_original_diagnostics_until_a_fresh_load() {
        let temp = tempfile::tempdir().unwrap();
        let compose = temp.path().join("compose.yaml");
        fs::write(&compose, "services: [").unwrap();
        let context = resolve_with_compose_files(
            &ResolveRequest {
                cwd: temp.path().to_owned(),
                ..Default::default()
            },
            std::slice::from_ref(&compose),
        )
        .unwrap();
        fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").unwrap();
        let error = load_plan(LoadRequest::from_context(&context)).expect_err("original YAML");
        assert!(format!("{error:#}").contains("failed to parse YAML"));
        assert_eq!(crate::exit::exit_code_for(&error), 2);
        let request = LoadRequest::reload(&context);
        assert!(load_plan(request.clone()).is_ok());
        let invalid =
            load_submission_with_overrides(request, |slurm| slurm.time = Some("1h".into()));
        let error = invalid.err().expect("invalid override");
        assert_eq!(crate::exit::exit_code_for(&error), 2);
        assert!(error.to_string().contains("Slurm time"));
    }

    struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);

    impl EnvRestore {
        fn capture(keys: &[&'static str]) -> Self {
            Self(
                keys.iter()
                    .map(|&key| (key, std::env::var_os(key)))
                    .collect(),
            )
        }
    }

    impl Drop for EnvRestore {
        fn drop(&mut self) {
            for (key, prev) in &self.0 {
                // SAFETY: callers hold `crate::test_support::env_lock()`.
                unsafe {
                    match prev {
                        Some(val) => std::env::set_var(key, val),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

    #[test]
    fn parse_and_apply_wrap_overrides_reject_invalid_inputs() {
        assert!(
            parse_wrap_override("nsys profile\n--stats=true")
                .expect_err("multiline")
                .to_string()
                .contains("single-line")
        );
        assert!(
            parse_wrap_override("   ")
                .expect_err("whitespace")
                .to_string()
                .contains("at least one wrapper token")
        );
        assert!(
            parse_wrap_override("app=")
                .expect_err("empty service argv")
                .to_string()
                .contains("at least one wrapper token")
        );
        assert!(
            parse_wrap_override("''")
                .expect_err("empty program name")
                .to_string()
                .contains("must not be empty")
        );
        assert!(
            parse_wrap_override("--trace=cuda")
                .expect_err("leading dash")
                .to_string()
                .contains("srun would parse")
        );

        let temp = tempfile::tempdir().unwrap();
        let compose = temp.path().join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
        )
        .unwrap();
        let mut spec = ComposeSpec::load(&compose).unwrap();
        let invalid = [WrapOverride {
            service: Some("app".to_string()),
            argv: vec!["".to_string()],
        }];
        let err = apply_wrap_overrides(&mut spec, &invalid).expect_err("empty wrap argv token");
        assert!(
            err.to_string()
                .contains("invalid --wrap override for service 'app'"),
            "{err:#}"
        );
    }

    #[test]
    fn missing_required_variables_stops_on_non_variable_errors_and_collects_required_unset() {
        let temp = tempfile::tempdir().unwrap();
        let bad = temp.path().join("bad.yaml");
        fs::write(&bad, "services: [").unwrap();
        let ctx = resolve_with_compose_files(
            &ResolveRequest {
                cwd: temp.path().to_owned(),
                ..Default::default()
            },
            std::slice::from_ref(&bad),
        )
        .unwrap();
        assert!(
            LoadRequest::from_context(&ctx)
                .missing_required_variables()
                .is_empty()
        );

        let compose = temp.path().join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  app:\n    image: alpine:3.20\n    environment:\n      REQ: ${MISSING_VAR:?must be set}\n",
        )
        .unwrap();
        let ctx = resolve_with_compose_files(
            &ResolveRequest {
                cwd: temp.path().to_owned(),
                ..Default::default()
            },
            std::slice::from_ref(&compose),
        )
        .unwrap();
        let missing = LoadRequest::from_context(&ctx).missing_required_variables();
        assert!(missing.contains("MISSING_VAR"));
    }

    #[test]
    fn validate_compose_input_paths_accepts_stdin_and_rejects_directories_and_empty_yaml() {
        let temp = tempfile::tempdir().unwrap();
        validate_compose_input_paths(&[PathBuf::from("-")]).expect("stdin dash");

        let dir_err = validate_compose_input_paths(&[temp.path().to_path_buf()])
            .expect_err("directory rejected");
        assert_eq!(crate::exit::exit_code_for(&dir_err), 2);
        assert!(dir_err.to_string().contains("is a directory"));

        let empty = temp.path().join("empty.yaml");
        fs::write(&empty, "# only comments\n---\n...\n").unwrap();
        let empty_err =
            validate_compose_input_paths(std::slice::from_ref(&empty)).expect_err("empty YAML");
        assert_eq!(crate::exit::exit_code_for(&empty_err), 2);
        assert!(empty_err.to_string().contains("is empty"));
    }

    #[test]
    fn detect_shared_fs_from_mounts_picks_deepest_matching_mount() {
        let mounts = concat!(
            "tmpfs /tmp tmpfs rw 0 0\n",
            "10.0.0.1:/export /home nfs4 rw 0 0\n",
            "badline\n",
            "onlytwo /fields\n",
            "10.0.0.2@o2ib:/lustre /home/scratch lustre rw 0 0\n",
            "/dev/sda1 /local ext4 rw 0 0\n",
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/home/alice/cache"), mounts),
            Some("nfs4")
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/home/scratch/alice/cache"), mounts),
            Some("lustre")
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/local/work"), mounts),
            None
        );
        assert_eq!(
            detect_shared_fs_from_mounts(Path::new("/unmatched/path"), mounts),
            None
        );
    }

    #[test]
    fn detect_shared_cache_candidates_filters_tmp_and_home_and_detects_ws_find() {
        let _lock = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore::capture(&[
            "HOME",
            "WORK",
            "SCRATCH",
            "PROJECT",
            "LSDFPROJECTS",
            "BEEOND",
            "PATH",
        ]);
        let temp = tempfile::tempdir().unwrap();
        let bin_dir = temp.path().join("bin");
        fs::create_dir_all(&bin_dir).unwrap();
        let home_dir = temp.path().join("home");
        fs::create_dir_all(&home_dir).unwrap();
        // Use a non-/tmp path so Linux (where tempfile::tempdir() lives under /tmp)
        // does not filter LSDFPROJECTS out as node-local.
        let work_dir = PathBuf::from("/shared/lsdf/work_shared");

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::set_var("HOME", &home_dir);
            std::env::set_var("WORK", "   ");
            std::env::set_var("SCRATCH", "/tmp/node-local");
            std::env::set_var("PROJECT", home_dir.join("nested"));
            std::env::set_var("LSDFPROJECTS", &work_dir);
            std::env::remove_var("BEEOND");
            std::env::set_var("PATH", &bin_dir);
        }

        let candidates = detect_shared_cache_candidates(None);
        assert_eq!(candidates.len(), 1);
        assert!(candidates[0].contains("$LSDFPROJECTS/hpc-compose-cache"));

        // With `ws_find` on PATH and no named workspace, suggest workspace allocation.
        crate::platform::write_test_script(&bin_dir.join("ws_find"), "#!/bin/sh\nexit 0\n");
        let candidates_ws = detect_shared_cache_candidates(None);
        assert!(
            candidates_ws
                .iter()
                .any(|c| c.contains("hpc-compose workspace allocate")),
            "{candidates_ws:?}"
        );

        // With an explicit workspace name, prefer $(ws_find <name>).
        let named = detect_shared_cache_candidates(Some("train-ws"));
        assert!(
            named
                .iter()
                .any(|c| c == "$(ws_find train-ws)/hpc-compose-cache"),
            "{named:?}"
        );

        // When PATH is unset, ws_find_on_path returns false.
        // SAFETY: serialized via `env_lock()`.
        unsafe {
            std::env::remove_var("PATH");
        }
        assert!(!ws_find_on_path());
    }

    #[test]
    fn enrich_preflight_report_and_cluster_profile_loading_cover_edge_branches() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).unwrap();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "slurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [echo, hi]\n",
                cache_dir.display()
            ),
        )
        .unwrap();
        let mut context = resolve_with_compose_files(
            &ResolveRequest {
                cwd: root.to_owned(),
                ..Default::default()
            },
            std::slice::from_ref(&compose),
        )
        .unwrap();
        context.login_host = Some("login01.cluster".to_string());
        let runtime_plan = load_runtime_plan(LoadRequest::from_context(&context)).unwrap();

        assert_eq!(
            missing_default_cluster_binary("required binary 'apptainer' was not found", &context),
            Some("apptainer")
        );
        assert_eq!(
            missing_default_cluster_binary("required binary 'singularity' was not found", &context),
            Some("singularity")
        );
        assert_eq!(
            missing_default_cluster_binary("required binary 'custom-tool' was not found", &context),
            None
        );

        let mut report = Report {
            items: vec![
                hpc_compose::diagnostics::Item::error(
                    "srun --help failed to detect Pyxis support",
                    "install pyxis",
                ),
                hpc_compose::diagnostics::Item::error(
                    "required binary 'sbatch' was not found",
                    "install slurm",
                ),
                hpc_compose::diagnostics::Item::warn(
                    "cache directory resolves under HOME: /home/u/.cache",
                    "move cache",
                ),
                hpc_compose::diagnostics::Item::warn(
                    "Docker Hub credentials not found for service 'app'",
                    "configure creds",
                ),
            ],
            ..Report::default()
        };

        enrich_preflight_report(&runtime_plan, &context, &mut report);

        assert!(
            report
                .items
                .iter()
                .any(|item| item.message.contains("resolves under HOME"))
        );
        if crate::platform::is_macos() {
            assert!(
                report
                    .items
                    .iter()
                    .any(|item| item.contextual && item.message.contains("srun --help"))
            );
            assert!(
                report
                    .items
                    .iter()
                    .any(|item| item.contextual && item.message.contains("sbatch not found"))
            );
            assert!(
                !report
                    .items
                    .iter()
                    .any(|item| item.message.contains("Docker Hub credentials"))
            );
        }

        // Configured cluster profile path triggers explicit loading.
        let profile_path = root.join("cluster.toml");
        fs::write(&profile_path, "schema_version = 1\n").unwrap();
        context.cluster_profile = Some(profile_path);
        let loaded = load_discovered_cluster_profile(&context).expect("explicit cluster profile");
        assert!(loaded.is_some());

        // Empty compose path has no parent and falls back to "." for discovery.
        context.cluster_profile = None;
        context.compose_file.value = PathBuf::new();
        let _ = load_discovered_cluster_profile(&context).expect("fallback discovery");
    }

    #[test]
    fn detect_shared_cache_candidates_rejects_all_node_local_roots() {
        struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                for (key, value) in self.0.drain(..) {
                    // SAFETY: caller holds `crate::test_support::env_lock()`.
                    unsafe {
                        match value {
                            Some(val) => env::set_var(key, val),
                            None => env::remove_var(key),
                        }
                    }
                }
            }
        }

        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let keys = [
            "HOME",
            "WORK",
            "SCRATCH",
            "PROJECT",
            "LSDFPROJECTS",
            "BEEOND",
        ];
        let _restore = EnvRestore(keys.iter().map(|k| (*k, env::var_os(k))).collect());

        // SAFETY: serialized via `env_lock()`.
        unsafe {
            env::set_var("HOME", "/home/alice");
            env::set_var("WORK", "/tmp/work");
            env::set_var("SCRATCH", "/var/tmp/scratch");
            env::set_var("PROJECT", "/private/tmp/project");
            env::set_var("LSDFPROJECTS", "/dev/shm/lsdf");
            env::set_var("BEEOND", "/beeond/team");
        }

        let candidates = detect_shared_cache_candidates(None);
        assert!(
            candidates
                .iter()
                .any(|c| c == "$BEEOND/hpc-compose-cache (/beeond/team/hpc-compose-cache)"),
            "expected shared $BEEOND candidate: {candidates:?}"
        );
        for forbidden in ["/tmp", "/var/tmp", "/private/tmp", "/dev/shm"] {
            assert!(
                candidates.iter().all(|c| !c.contains(forbidden)),
                "node-local root {forbidden} must not be suggested: {candidates:?}"
            );
        }
    }

    #[test]
    fn prepare_options_resolves_explicit_verbose_without_mutating_env() {
        struct EnvRestore(Option<std::ffi::OsString>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match &self.0 {
                        Some(val) => env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, val),
                        None => env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV),
                    }
                }
            }
        }

        let _guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore(env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV));
        // SAFETY: serialized via `env_lock()`.
        unsafe { env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV) };

        let temp = tempfile::tempdir().expect("tempdir");
        let compose = temp.path().join("compose.yaml");
        fs::write(
            &compose,
            "services:\n  app:\n    image: alpine:3.20\n    command: echo ok\n",
        )
        .expect("write compose");
        let context = resolve_with_compose_files(
            &ResolveRequest {
                cwd: temp.path().to_path_buf(),
                ..ResolveRequest::default()
            },
            &[compose],
        )
        .expect("resolve context");

        let explicit_on = prepare_options(&context, false, false, true);
        assert_eq!(explicit_on.verbose, Some(true));
        assert!(explicit_on.effective_verbose());
        assert_eq!(env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV), None);

        let explicit_off = prepare_options(&context, false, false, false);
        assert_eq!(explicit_off.verbose, Some(false));
        assert!(!explicit_off.effective_verbose());

        // SAFETY: serialized via `env_lock()`.
        unsafe { env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, "1") };
        let from_env = prepare_options(&context, false, false, false);
        assert_eq!(from_env.verbose, Some(true));
        assert!(from_env.effective_verbose());
    }
}
