//! Scratch, stage-in/stage-out, burst-buffer, cleanup, artifacts, and resume specs.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use super::interpolate::{
    InterpolationVars, interpolate_string, interpolate_string_preserving_slurm_job_id,
    interpolate_vec_strings,
};
use super::validation::{
    SpecDuration, normalize_artifact_path, validate_artifact_bundle_name, validate_artifact_path,
    validate_resume_path, validate_sbatch_safe_string, validate_stage_path,
};
use crate::domain::{HF_URI_SCHEME, StagedInputKind, validate_hf_repo, validate_hf_revision};
use crate::spec_error::SpecError;

/// Scratch storage scope requested for a job.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ScratchScope {
    /// Shared scratch path visible across all allocation nodes.
    Shared,
    /// Node-local scratch path on each allocated node.
    #[default]
    NodeLocal,
}

/// Scratch cleanup policy during batch teardown.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ScratchCleanupPolicy {
    /// Remove scratch on every exit path after stage-out.
    #[default]
    Always,
    /// Remove scratch only when the job exits successfully.
    OnSuccess,
    /// Leave scratch behind for manual inspection or site cleanup.
    Never,
}

/// Per-job runtime-cache cleanup policy applied in the batch teardown trap.
///
/// Controls whether the rendered `cleanup` trap removes the per-job enroot
/// runtime dirs (`$ENROOT_CACHE_PATH`/`$ENROOT_DATA_PATH`/`$ENROOT_TEMP_PATH`,
/// namespaced by `${SLURM_JOB_ID}`). Defaults to `Never` because
/// cancelled/crashed jobs never run the trap; host-side `clean`/`down` reaping
/// is the authoritative reclaimer.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeCacheCleanupPolicy {
    /// Leave the per-job runtime cache for host-side reaping (default).
    #[default]
    Never,
    /// Remove the per-job runtime cache only when the job exits successfully.
    OnSuccess,
    /// Remove the per-job runtime cache on every trap-reached exit path.
    Always,
}

/// Top-level `slurm.cleanup` configuration.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CleanupConfig {
    /// Teardown cleanup policy for per-job container runtime caches.
    #[serde(default)]
    pub runtime_cache: RuntimeCacheCleanupPolicy,
}

pub(super) fn is_default_cleanup(cleanup: &CleanupConfig) -> bool {
    *cleanup == CleanupConfig::default()
}

/// Top-level scratch configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScratchConfig {
    /// Whether scratch storage is node-local or shared across allocation nodes.
    #[serde(default)]
    pub scope: ScratchScope,
    /// Host base directory under which per-job scratch directories are created.
    pub base: String,
    /// Absolute mount path inside service containers where scratch is exposed.
    pub mount: String,
    /// Cleanup policy applied to scratch directories during batch teardown.
    #[serde(default)]
    pub cleanup: ScratchCleanupPolicy,
}

/// Per-service scratch mount override.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ServiceScratchConfig {
    /// Explicit opt-in or opt-out for mounting job-level scratch into this service.
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// File transfer implementation for stage-in and stage-out.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum StageMode {
    /// Use `rsync -a`.
    #[default]
    Rsync,
    /// Use portable `cp -R`/`cp`.
    Copy,
}

/// Whether an `hf://` stage-in source is a model or a dataset.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum HfStageKind {
    /// A model repository (no `--repo-type`).
    #[default]
    Model,
    /// A dataset repository (`--repo-type dataset`).
    Dataset,
}

impl HfStageKind {
    /// Maps to the staged-input kind shared with the cache layer.
    #[must_use]
    pub fn as_staged_input_kind(self) -> StagedInputKind {
        match self {
            HfStageKind::Model => StagedInputKind::Model,
            HfStageKind::Dataset => StagedInputKind::Dataset,
        }
    }
}

/// A typed HuggingFace stage-in source.
///
/// The download runs cluster-side inside the Slurm allocation (the compute node
/// has network); hpc-compose never downloads on the laptop or over SSH. The
/// `revision` must be an immutable pin (commit SHA or explicit immutable tag);
/// floating refs are rejected at validation time.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HfStageSource {
    /// HuggingFace repository identifier in `org/name` format.
    pub repo: String,
    /// Immutable commit SHA or pinned revision tag to download.
    pub revision: String,
    /// Repository kind (`model` or `dataset`).
    #[serde(default)]
    pub kind: HfStageKind,
}

/// Stage-in path mapping run before service launch.
///
/// Either a filesystem `from` path or a typed `hf://` source (`hf`) is staged
/// into `to`; exactly one of the two must be set.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StageInConfig {
    /// Source filesystem path copied into the job before launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Destination path on the compute node or scratch tree.
    pub to: String,
    /// File transfer tool used for filesystem stage-in (`rsync` or `copy`).
    #[serde(default)]
    pub mode: StageMode,
    /// Optional HuggingFace model or dataset source staged on the compute node.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hf: Option<HfStageSource>,
}

/// Stage-out policy for one path mapping.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum StageOutWhen {
    /// Stage out on every exit path.
    #[default]
    Always,
    /// Stage out only when the job exits successfully.
    OnSuccess,
    /// Stage out only when the job fails.
    OnFailure,
}

/// Stage-out path mapping run during batch teardown.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StageOutConfig {
    /// Source path inside the job or scratch tree to copy out at teardown.
    pub from: String,
    /// Destination path on persistent shared storage.
    pub to: String,
    /// Exit condition controlling when this stage-out mapping runs.
    #[serde(default)]
    pub when: StageOutWhen,
    /// File transfer tool used for stage-out (`rsync` or `copy`).
    #[serde(default)]
    pub mode: StageMode,
}

/// Raw site-specific burst-buffer directives emitted into the batch script.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BurstBufferConfig {
    /// Raw `#BB ` or `#DW ` burst-buffer directive lines emitted verbatim.
    #[serde(default)]
    pub directives: Vec<String>,
}

/// Artifact collection policy applied during batch teardown.
#[derive(
    Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactCollectPolicy {
    /// Export artifacts after every job.
    #[default]
    Always,
    /// Export artifacts only for successful jobs.
    OnSuccess,
    /// Export artifacts only for failed jobs.
    OnFailure,
}

/// Default compute-node teardown SHA-256 digest budget in seconds.
pub(super) const DEFAULT_ARTIFACT_DIGEST_TIMEOUT_SECONDS: u64 = 60;

/// Top-level `slurm.artifacts` configuration.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArtifactsConfig {
    /// Exit condition controlling when artifacts are exported (`always`, `on_success`, `on_failure`).
    #[serde(default)]
    pub collect: ArtifactCollectPolicy,
    /// Shared destination directory where collected artifacts are exported.
    #[serde(default)]
    pub export_dir: Option<String>,
    /// Default artifact source paths collected under the implicit `default` bundle.
    #[serde(default)]
    pub paths: Vec<String>,
    /// Named artifact bundles keyed by bundle identifier.
    #[serde(default)]
    pub bundles: BTreeMap<String, ArtifactBundleSpec>,
    /// Whether to compute SHA-256 digests for exported artifacts during teardown.
    #[serde(default)]
    pub digests: bool,
    /// Optional walltime budget for teardown SHA-256 digest computation.
    #[serde(default)]
    pub digest_timeout: Option<SpecDuration>,
}

/// Top-level `slurm.resume` configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResumeConfig {
    /// Shared absolute directory holding durable checkpoints across resumed runs.
    pub path: String,
}

/// Named artifact bundle under `slurm.artifacts.bundles`.
#[derive(Debug, Clone, Default, Deserialize, Serialize, PartialEq, Eq, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ArtifactBundleSpec {
    /// Container or `/hpc-compose/job`-relative paths included in this bundle.
    #[serde(default)]
    pub paths: Vec<String>,
}

impl ScratchConfig {
    pub(super) fn validate(&self) -> Result<()> {
        if self.base.trim().is_empty() {
            bail!("slurm.scratch.base must not be empty");
        }
        if self.base.contains('\0') {
            bail!("slurm.scratch.base must not contain null bytes");
        }
        if self.mount.trim().is_empty() {
            bail!("slurm.scratch.mount must not be empty");
        }
        let mount = Path::new(self.mount.trim());
        if !mount.is_absolute() {
            bail!(
                "slurm.scratch.mount must be an absolute container path, got '{}'",
                self.mount
            );
        }
        if self.mount.contains('\0') {
            bail!("slurm.scratch.mount must not contain null bytes");
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        self.base = interpolate_string_preserving_slurm_job_id(&self.base, vars)?;
        self.mount = interpolate_string(&self.mount, vars)?;
        Ok(())
    }
}

impl StageInConfig {
    pub(super) fn validate(&self, index: usize) -> Result<()> {
        validate_stage_path(&self.to, &format!("slurm.stage_in[{index}].to"))?;
        match (self.from.as_deref(), self.hf.as_ref()) {
            (Some(_), Some(_)) => {
                bail!(
                    "slurm.stage_in[{index}] must set exactly one of 'from' (filesystem path) or 'hf' (HuggingFace source), not both"
                );
            }
            (None, None) => {
                bail!(
                    "slurm.stage_in[{index}] must set either 'from' (filesystem path) or 'hf' (HuggingFace source)"
                );
            }
            (Some(from), None) => {
                validate_stage_path(from, &format!("slurm.stage_in[{index}].from"))?;
            }
            (None, Some(hf)) => {
                hf.validate(index)?;
            }
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        if let Some(from) = &mut self.from {
            *from = interpolate_string_preserving_slurm_job_id(from, vars)?;
        }
        self.to = interpolate_string_preserving_slurm_job_id(&self.to, vars)?;
        if let Some(hf) = &mut self.hf {
            hf.repo = interpolate_string(&hf.repo, vars)?;
            hf.revision = interpolate_string(&hf.revision, vars)?;
        }
        Ok(())
    }
}

impl HfStageSource {
    /// Builds the `hf://repo` URI string for this source.
    #[must_use]
    pub fn uri(&self) -> String {
        format!("{HF_URI_SCHEME}{}", self.repo)
    }

    fn validate(&self, index: usize) -> Result<()> {
        // Validate the typed `repo`/`revision` fields directly (not via a
        // reconstructed `repo@revision` URI) so the exact pair the renderer
        // emits is the pair that is checked — a repo containing '@' cannot be
        // re-split into a different repo/revision than what gets downloaded.
        let field = format!("slurm.stage_in[{index}].hf");
        validate_hf_repo(&self.repo).with_context(|| format!("{field}.repo is invalid"))?;
        validate_hf_revision(&self.revision)
            .with_context(|| format!("{field}.revision is invalid"))?;
        Ok(())
    }

    /// Maps the kind to the staged-input kind shared with the cache layer.
    #[must_use]
    pub fn as_staged_input_kind(&self) -> StagedInputKind {
        self.kind.as_staged_input_kind()
    }
}

impl StageOutConfig {
    pub(super) fn validate(&self, index: usize) -> Result<()> {
        validate_stage_path(&self.from, &format!("slurm.stage_out[{index}].from"))?;
        validate_stage_path(&self.to, &format!("slurm.stage_out[{index}].to"))?;
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        self.from = interpolate_string_preserving_slurm_job_id(&self.from, vars)?;
        self.to = interpolate_string_preserving_slurm_job_id(&self.to, vars)?;
        Ok(())
    }
}

impl BurstBufferConfig {
    pub(super) fn validate(&self) -> Result<()> {
        for (index, directive) in self.directives.iter().enumerate() {
            if !directive.starts_with("#BB ") && !directive.starts_with("#DW ") {
                bail!("slurm.burst_buffer.directives[{index}] must start with '#BB ' or '#DW '");
            }
            validate_sbatch_safe_string(
                Some(directive.as_str()),
                &format!("slurm.burst_buffer.directives[{index}]"),
            )?;
        }
        Ok(())
    }
}

impl ArtifactsConfig {
    /// Returns artifact bundles with top-level `paths` exposed as `default` and
    /// relative paths resolved under `/hpc-compose/job`.
    #[must_use]
    pub fn normalized_bundles(&self) -> BTreeMap<String, Vec<String>> {
        let mut bundles = self
            .bundles
            .iter()
            .map(|(name, bundle)| {
                (
                    name.clone(),
                    bundle
                        .paths
                        .iter()
                        .map(|path| normalize_artifact_path(path))
                        .collect(),
                )
            })
            .collect::<BTreeMap<_, _>>();
        if !self.paths.is_empty() {
            bundles.insert(
                "default".to_string(),
                self.paths
                    .iter()
                    .map(|path| normalize_artifact_path(path))
                    .collect(),
            );
        }
        bundles
    }

    pub(super) fn validate(&self) -> Result<()> {
        let Some(export_dir) = self.export_dir.as_deref() else {
            return Err(SpecError::ArtifactsMissingExportDir.into());
        };
        if export_dir.trim().is_empty() {
            return Err(SpecError::EmptyField {
                field: "slurm.artifacts.export_dir".into(),
            }
            .into());
        }
        if self.paths.is_empty() && self.bundles.is_empty() {
            return Err(SpecError::ArtifactsNoSources.into());
        }
        for path in &self.paths {
            validate_artifact_path(path)?;
        }
        for (name, bundle) in &self.bundles {
            validate_artifact_bundle_name(name)?;
            if bundle.paths.is_empty() {
                bail!("slurm.artifacts.bundles.{name}.paths must contain at least one source path");
            }
            for path in &bundle.paths {
                validate_artifact_path(path)?;
            }
        }
        if matches!(self.digest_timeout.map(SpecDuration::as_seconds), Some(0)) {
            bail!("slurm.artifacts.digest_timeout must be at least 1 second");
        }
        Ok(())
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        if let Some(export_dir) = &mut self.export_dir {
            *export_dir = interpolate_string_preserving_slurm_job_id(export_dir, vars)?;
        }
        interpolate_vec_strings(&mut self.paths, vars)?;
        for bundle in self.bundles.values_mut() {
            interpolate_vec_strings(&mut bundle.paths, vars)?;
        }
        Ok(())
    }
}

impl ResumeConfig {
    pub(super) fn validate(&self) -> Result<()> {
        validate_resume_path(&self.path)
    }

    pub(super) fn interpolate(&mut self, vars: &InterpolationVars) -> Result<()> {
        self.path = interpolate_string(&self.path, vars)?;
        Ok(())
    }
}
