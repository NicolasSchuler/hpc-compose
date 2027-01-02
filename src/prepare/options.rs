//! Options, environment settings, and reporting types for runtime preparation.

use std::path::{Path, PathBuf};

use anyhow::Result;
use serde::Serialize;

use crate::runtime_plan::RuntimePlan;

/// Options that control image import and prepare behavior.
#[derive(Debug, Clone)]
pub(crate) struct PrepareOptions {
    /// Path or binary name for `enroot`.
    pub(crate) enroot_bin: String,
    /// Path or binary name for `apptainer`.
    pub(crate) apptainer_bin: String,
    /// Path or binary name for `singularity`.
    pub(crate) singularity_bin: String,
    /// Path or binary name for `cosign` (used when `runtime.verify` runs OCI
    /// verification).
    pub(crate) cosign_bin: String,
    /// Optional default container verification public key / `allowed_signers`
    /// path from settings (`[defaults.trust].container_verify_key`).
    pub(crate) container_verify_key: Option<String>,
    /// Default container verification policy from settings
    /// (`[defaults.trust].containers`) used when the compose spec omits
    /// `runtime.verify`.
    pub(crate) default_verify_policy: crate::trust::ContainerTrustPolicy,
    /// Keep failed temporary prepare containers/artifacts for debugging instead of cleaning up.
    pub(crate) keep_failed_prep: bool,
    /// Rebuild base and prepared artifacts even when matching cache entries already exist.
    pub(crate) force_rebuild: bool,
    /// Override for enroot's temporary extraction scratch directory
    /// (`ENROOT_TEMP_PATH`) sourced from settings (`cache.enroot_temp_dir`).
    /// Lower precedence than the compose `slurm.enroot_temp_dir` and the
    /// `HPC_COMPOSE_ENROOT_TEMP_DIR` env override. `None` keeps the default.
    pub(crate) enroot_temp_dir: Option<String>,
    /// Explicit override for streaming subprocess output verbatim instead of
    /// reading [`PREPARE_VERBOSE_ENV`]. `None` reads the environment.
    pub(crate) verbose: Option<bool>,
    /// Explicit override for enabling Enroot's NVIDIA GPU hook during prepare
    /// instead of reading `HPC_COMPOSE_PREPARE_GPU`. `None` reads the environment.
    pub(crate) gpu_hook: Option<bool>,
}

impl Default for PrepareOptions {
    fn default() -> Self {
        Self {
            enroot_bin: "enroot".to_string(),
            apptainer_bin: "apptainer".to_string(),
            singularity_bin: "singularity".to_string(),
            cosign_bin: "cosign".to_string(),
            container_verify_key: None,
            default_verify_policy: crate::trust::ContainerTrustPolicy::Off,
            keep_failed_prep: false,
            force_rebuild: false,
            enroot_temp_dir: None,
            verbose: None,
            gpu_hook: None,
        }
    }
}

impl PrepareOptions {
    /// Whether prepare subprocesses should stream output verbatim instead of
    /// summarizing progress, honoring explicit [`Self::verbose`] over
    /// [`PREPARE_VERBOSE_ENV`].
    #[must_use]
    pub(crate) fn effective_verbose(&self) -> bool {
        self.verbose.unwrap_or_else(prepare_verbose_enabled)
    }

    pub(super) fn effective_gpu_hook(&self) -> bool {
        self.gpu_hook.unwrap_or_else(prepare_gpu_enabled)
    }
}

/// Environment variable that overrides enroot's prepare-time temporary
/// extraction scratch directory. Highest precedence (above the compose spec and
/// settings). Useful when running prepare directly on a login node whose shared
/// filesystem is prone to `Stale file handle` errors during squashfs creation.
pub(crate) const ENROOT_TEMP_DIR_ENV: &str = "HPC_COMPOSE_ENROOT_TEMP_DIR";

/// Environment variable that opts prepare-time image building back into the
/// enroot NVIDIA GPU hook. By default the hook is disabled during prepare
/// (`NVIDIA_VISIBLE_DEVICES=void`) because prepare runs on a login node that
/// usually has no NVIDIA driver, so a CUDA image whose baked
/// `NVIDIA_VISIBLE_DEVICES=all` would otherwise make the hook fail. GPUs are
/// injected at Slurm/Pyxis runtime instead. Set to `1`/`true`/`yes` to keep the
/// hook enabled during prepare (rarely needed).
pub(super) const PREPARE_GPU_ENV: &str = "HPC_COMPOSE_PREPARE_GPU";

/// The value forced into `NVIDIA_VISIBLE_DEVICES` to make the enroot NVIDIA hook
/// a no-op (CPU-only prepare on the login node).
pub(super) const NVIDIA_HOOK_DISABLED: &str = "void";

/// Environment variable that streams the underlying tool's raw output (enroot,
/// apptainer) straight through to this process's stdout/stderr during prepare,
/// instead of summarizing the latest line in a progress bar. Useful for
/// debugging slow or stuck image imports. Set to `1`/`true`/`yes`/`on`.
///
/// Because the tool's output is inherited (not captured) in this mode, the
/// stale-file-handle auto-retry and its remediation hint are skipped — the raw
/// error is shown directly instead. Use the default (non-verbose) mode to keep
/// the automatic ESTALE retry.
pub(crate) const PREPARE_VERBOSE_ENV: &str = "HPC_COMPOSE_PREPARE_VERBOSE";

/// Whether the enroot NVIDIA hook should run during prepare. Default `false`
/// (hook disabled) unless [`PREPARE_GPU_ENV`] opts in.
pub(super) fn prepare_gpu_enabled() -> bool {
    gpu_flag_enabled(std::env::var(PREPARE_GPU_ENV).ok().as_deref())
}

/// Pure truthiness parse for [`PREPARE_GPU_ENV`], split out so the
/// accepted-values contract can be unit-tested without touching process env.
pub(super) fn gpu_flag_enabled(value: Option<&str>) -> bool {
    parse_truthy_flag(value)
}

fn parse_truthy_flag(value: Option<&str>) -> bool {
    matches!(
        value.map(str::trim).map(str::to_ascii_lowercase).as_deref(),
        Some("1" | "true" | "yes" | "on")
    )
}

/// Whether to pass subprocess output through verbatim (see [`PREPARE_VERBOSE_ENV`]).
#[must_use]
pub(crate) fn prepare_verbose_enabled() -> bool {
    parse_truthy_flag(std::env::var(PREPARE_VERBOSE_ENV).ok().as_deref())
}

/// Observer for prepare-time sub-progress. The library emits coarse phase
/// transitions and forwards the underlying tool's live output; the binary
/// renders them (e.g. as spinner bars). All methods default to no-ops so
/// non-interactive callers need no implementation. Reporters are invoked on the
/// calling thread, so implementors need not be `Send`/`Sync`.
#[allow(unused_variables)]
pub(crate) trait PrepareReporter {
    /// A new prepare phase started for `service` (e.g. `importing docker://...`).
    fn step_started(&self, service: &str, phase: &str) {}
    /// A live output line from the underlying tool (enroot/apptainer) for
    /// `service`. Lines are already trimmed of trailing whitespace.
    fn step_output(&self, service: &str, line: &str) {}
    /// Best-effort byte count written to the current target artifact, polled
    /// while the tool runs. May stay at 0 for tools that write via temp+rename.
    fn step_bytes(&self, service: &str, bytes: u64) {}
    /// The service's runtime artifact was built (imported or prepared) during
    /// this run and is ready. No further events follow for `service`, so a
    /// later failure belongs to another service.
    fn step_completed(&self, service: &str) {}
    /// The service's runtime artifact was already committed in the cache and is
    /// reused without running the image tool.
    fn step_reused(&self, service: &str) {}
    /// A one-off informational note for `service` that should stay visible
    /// (retry notices, "first import may take several minutes" hints) rather
    /// than being overwritten like streamed tool output.
    fn step_notice(&self, service: &str, message: &str) {}
    /// Periodic liveness tick from the subprocess poll loop (about every
    /// 200 ms), so renderers without a live spinner can emit heartbeats.
    fn tick(&self) {}
}

/// A [`PrepareReporter`] that ignores every event. Use for non-interactive
/// test callers that do not render live progress.
#[cfg(test)]
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct NoopPrepareReporter;

#[cfg(test)]
impl PrepareReporter for NoopPrepareReporter {}

/// How a runtime artifact was obtained during preparation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ArtifactAction {
    /// The artifact already existed and was used as-is.
    Present,
    /// The artifact existed in cache and was refreshed for tracking purposes.
    Reused,
    /// The artifact was built or imported during this run.
    Built,
}

/// Status for one concrete artifact path produced or reused during prepare.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct ArtifactStatus {
    /// On-disk path of the materialized container artifact.
    pub(crate) path: PathBuf,
    /// Whether the artifact was already present, reused from cache, or built.
    pub(crate) action: ArtifactAction,
    /// Optional human-readable explanation of cache reuse or rebuild reasons.
    pub(crate) note: Option<String>,
    /// Lowercase hex SHA-256 of the materialized artifact file on disk.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) artifact_sha256: Option<String>,
    /// Upstream OCI registry manifest digest (`sha256:...`) when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) registry_digest: Option<String>,
    /// Lowercase hex SHA-256 of the base image artifact from which a
    /// `prepare`-built runtime image was derived, when applicable.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) base_artifact_sha256: Option<String>,
    /// Lowercase hex SHA-256 of the canonical `services.<svc>.prepare` recipe when
    /// this artifact was customized during `prepare`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) prepare_recipe_sha256: Option<String>,
    /// Cryptographic container verification receipt recorded under
    /// `runtime.verify`, when verification ran.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) verification: Option<crate::trust::ContainerVerificationReceipt>,
}

/// Preparation results for one service.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub(crate) struct ServicePrepareResult {
    /// Name of the prepared service.
    pub(crate) service_name: String,
    /// Base image artifact status when a remote base was imported before prepare.
    pub(crate) base_image: Option<ArtifactStatus>,
    /// Final runtime image artifact status used to launch the service.
    pub(crate) runtime_image: ArtifactStatus,
}

/// Summary of all service preparations in a runtime plan.
#[derive(Debug, Clone, Default, Serialize, schemars::JsonSchema)]
pub(crate) struct PrepareSummary {
    /// Per-service preparation outcomes in plan order.
    pub(crate) services: Vec<ServicePrepareResult>,
}

/// Resolves enroot's prepare-time temporary scratch directory.
///
/// Precedence (highest first): the `HPC_COMPOSE_ENROOT_TEMP_DIR` env value, the
/// compose `slurm.enroot_temp_dir`, the settings `cache.enroot_temp_dir`, then
/// the historical default `<cache_dir>/enroot/tmp`. Picked values may contain
/// `~` and `$VAR` references, which are expanded.
#[must_use]
pub(crate) fn resolve_enroot_temp_dir(
    env_value: Option<&str>,
    spec_value: Option<&str>,
    settings_value: Option<&str>,
    cache_dir: &Path,
) -> PathBuf {
    let chosen = [env_value, spec_value, settings_value]
        .into_iter()
        .flatten()
        .map(str::trim)
        .find(|value| !value.is_empty());
    match chosen {
        Some(value) => PathBuf::from(
            shellexpand::full(value)
                .map(|expanded| expanded.into_owned())
                .unwrap_or_else(|_| value.to_string()),
        ),
        None => cache_dir.join("enroot/tmp"),
    }
}

/// Prefix for the private directory allocated for each `ENROOT_TEMP_PATH`.
/// The prefix itself may belong to a previous run.
pub(super) fn enroot_scratch_prefix(resolved_temp_dir: &Path) -> PathBuf {
    resolved_temp_dir.join(format!("hpc-compose-enroot-{}", std::process::id()))
}

/// The shared `ENROOT_DATA_PATH` or, for redirected scratch, the prefix for an
/// exclusively allocated rootfs directory. This keeps unsquashing off the
/// shared cache when requested. The layer cache and exported image stay shared.
pub(super) fn enroot_data_dir(resolved_temp_dir: &Path, cache_dir: &Path) -> PathBuf {
    if resolved_temp_dir == cache_dir.join("enroot/tmp") {
        cache_dir.join("enroot/data")
    } else {
        resolved_temp_dir.join(format!("hpc-compose-enroot-data-{}", std::process::id()))
    }
}

/// The prepare-time parent directory for Apptainer/Singularity `--sandbox`
/// unpacks. Mirrors [`enroot_data_dir`]: defaults to `<cache_dir>/prepared` when
/// scratch is not redirected, and returns a private directory prefix under
/// the node-local scratch root when `enroot_temp_dir` is set so
/// unpacking/removing tens of thousands of rootfs files stays off shared storage.
pub(super) fn sif_sandbox_root_dir(resolved_temp_dir: &Path, cache_dir: &Path) -> PathBuf {
    if resolved_temp_dir == cache_dir.join("enroot/tmp") {
        cache_dir.join("prepared")
    } else {
        resolved_temp_dir.join(format!("hpc-compose-sif-sandbox-{}", std::process::id()))
    }
}

/// Resolves the effective enroot temporary scratch directory for a plan,
/// applying the `HPC_COMPOSE_ENROOT_TEMP_DIR` env override, the compose
/// `slurm.enroot_temp_dir`, the settings `cache.enroot_temp_dir`, then the
/// `<cache_dir>/enroot/tmp` default.
pub(super) fn resolved_enroot_temp_dir(plan: &RuntimePlan, options: &PrepareOptions) -> PathBuf {
    let env_value = std::env::var(ENROOT_TEMP_DIR_ENV).ok();
    resolve_enroot_temp_dir(
        env_value.as_deref(),
        plan.slurm.enroot_temp_dir.as_deref(),
        options.enroot_temp_dir.as_deref(),
        &plan.cache_dir,
    )
}

pub(super) fn enroot_env(
    cache_dir: &Path,
    data_dir: &Path,
    temp_dir: &Path,
    disable_nvidia_hook: bool,
) -> Vec<(String, String)> {
    let mut env = vec![
        // The persistent layer cache stays on the (shared, quota-managed) cache
        // filesystem so repeated imports are fast.
        (
            "ENROOT_CACHE_PATH".to_string(),
            cache_dir.join("enroot/cache").display().to_string(),
        ),
        // The container data path (where `enroot create` unsquashes the transient
        // prepare rootfs) follows the extraction scratch: shared cache by default,
        // node-local when the scratch is redirected (see `enroot_data_dir`).
        (
            "ENROOT_DATA_PATH".to_string(),
            data_dir.display().to_string(),
        ),
        // Temporary extraction scratch. Defaults to `<cache_dir>/enroot/tmp`, but
        // is overridable (compose `slurm.enroot_temp_dir`, settings
        // `cache.enroot_temp_dir`, or `HPC_COMPOSE_ENROOT_TEMP_DIR`) so it can be
        // moved to fast node-local storage: shared network filesystems are prone
        // to `Stale file handle` errors during squashfs creation.
        (
            "ENROOT_TEMP_PATH".to_string(),
            temp_dir.display().to_string(),
        ),
    ];
    if disable_nvidia_hook {
        // Prepare runs on a login node with no NVIDIA driver; disable enroot's
        // GPU hook so a CUDA image's baked NVIDIA_VISIBLE_DEVICES does not make
        // it try (and fail) to inject driver libraries. GPUs are wired in at
        // Slurm/Pyxis runtime instead.
        env.push((
            "NVIDIA_VISIBLE_DEVICES".to_string(),
            NVIDIA_HOOK_DISABLED.to_string(),
        ));
    }
    env
}

/// Apptainer and Singularity keep their image cache in `$HOME` and build in
/// `/tmp` by default. Point both at the plan's cache and temporary
/// directories unless the submitting environment already chose them.
pub(super) fn sif_cache_env(plan: &RuntimePlan, options: &PrepareOptions) -> Vec<(String, String)> {
    let cache = plan.cache_dir.join("apptainer-cache").display().to_string();
    let temp = resolved_enroot_temp_dir(plan, options)
        .display()
        .to_string();
    sif_cache_defaults(&cache, &temp, |name| std::env::var_os(name).is_some())
}

/// `APPTAINER_*`/`SINGULARITY_*` cache and temp directories, unless the user
/// set either spelling: Apptainer prefers `APPTAINER_*`, so a default for it
/// would override a user's `SINGULARITY_*` setting.
pub(super) fn sif_cache_defaults(
    cache: &str,
    temp: &str,
    is_set: impl Fn(&str) -> bool,
) -> Vec<(String, String)> {
    let mut env = Vec::new();
    for (suffix, value) in [("CACHEDIR", cache), ("TMPDIR", temp)] {
        let names = ["APPTAINER", "SINGULARITY"].map(|prefix| format!("{prefix}_{suffix}"));
        if names.iter().any(|name| is_set(name)) {
            continue;
        }
        env.extend(names.map(|name| (name, value.to_string())));
    }
    env
}

/// Verifies that an external binary is available on the current machine.
///
/// # Errors
///
/// Returns an [`crate::exit::EnvironmentError`] (mapped to
/// [`crate::exit::ExitCode::Environment`]) when the provided binary path does
/// not exist or the named binary cannot be found on the current `PATH`.
pub(super) fn ensure_binary_available(binary: &str, message: &str) -> Result<()> {
    crate::process_probe::resolve_executable(binary)
        .map(|_| ())
        .map_err(|_| crate::exit::EnvironmentError::new(message).into())
}
