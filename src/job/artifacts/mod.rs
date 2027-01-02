//! Tracked artifact manifests, transactional export, detached signing, and
//! offline checksum and signature verification.

mod export;
#[cfg(test)]
mod tests;
mod transaction;
mod verify;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::tracked_paths;

use super::model::SubmissionRecord;
use super::provenance::{GitProvenance, ResolvedImageDigest};
use super::record::runtime_job_root_for_record;

pub(crate) use export::count_directory_files_and_bytes;
pub use export::export_artifacts;
#[cfg(test)]
pub(crate) use transaction::{copy_path_recursive, remove_existing_destination};
pub use verify::verify_exported_artifacts_with_trust;
pub(crate) use verify::{sign_exported_artifact_bundles, verify_exported_provenance_for_job};

/// Current schema version written to teardown artifact manifests.
pub(super) const ARTIFACT_MANIFEST_SCHEMA_VERSION: u32 = 4;

/// Current schema version written to per-bundle export provenance files.
pub(super) const ARTIFACT_PROVENANCE_SCHEMA_VERSION: u32 = 2;

/// Manifest produced when teardown exports tracked artifacts.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactManifest {
    /// Artifact manifest schema version.
    #[serde(default = "default_artifact_manifest_schema_version")]
    pub schema_version: u32,
    /// Tracked job identifier that produced the artifacts.
    pub job_id: String,
    /// Artifact collection policy active during teardown (`always`, `on_success`, etc.).
    pub collect_policy: String,
    /// RFC 3339 timestamp when teardown collected the artifacts.
    pub collected_at: String,
    /// Recorded job outcome at artifact collection time.
    pub job_outcome: String,
    /// Resume attempt index recorded in the manifest, if available.
    #[serde(default)]
    pub attempt: Option<u32>,
    /// Whether the recorded attempt was a resumed run.
    #[serde(default)]
    pub is_resume: Option<bool>,
    /// Persistent resume directory used by the run, if configured.
    #[serde(default)]
    pub resume_dir: Option<PathBuf>,
    /// Legacy top-level source patterns when named bundles are absent.
    #[serde(default)]
    pub declared_source_patterns: Vec<String>,
    /// Legacy top-level matched container source paths when named bundles are absent.
    #[serde(default)]
    pub matched_source_paths: Vec<String>,
    /// Legacy top-level payload-relative copied paths when named bundles are absent.
    #[serde(default)]
    pub copied_relative_paths: Vec<String>,
    /// Non-fatal warnings recorded during artifact collection.
    #[serde(default)]
    pub warnings: Vec<String>,
    /// Named artifact bundles keyed by bundle name.
    #[serde(default)]
    pub bundles: BTreeMap<String, ArtifactBundleManifest>,
    /// Compute-node SHA-256 digests recorded at teardown, keyed by payload-relative path.
    #[serde(default)]
    pub file_digests: BTreeMap<String, Option<String>>,
}

/// Bundle-specific entries tracked in an artifact manifest.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactBundleManifest {
    /// Source glob or path patterns declared for this bundle.
    #[serde(default)]
    pub declared_source_patterns: Vec<String>,
    /// Container source paths matched during teardown collection.
    #[serde(default)]
    pub matched_source_paths: Vec<String>,
    /// Payload-relative paths copied into this bundle.
    #[serde(default)]
    pub copied_relative_paths: Vec<String>,
    /// Non-fatal warnings recorded while collecting this bundle.
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of copying tracked artifacts into the configured export directory.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ArtifactExportReport {
    /// Tracked submission record whose artifacts were exported.
    #[schemars(with = "super::model::PublicSubmission<'static>")]
    #[serde(serialize_with = "SubmissionRecord::serialize_observation")]
    pub record: SubmissionRecord,
    /// Path to the teardown artifact manifest read for export.
    pub manifest_path: PathBuf,
    /// Path to the tracked payload directory read for export.
    pub payload_dir: PathBuf,
    /// Resolved export root directory where artifacts were published.
    pub export_dir: PathBuf,
    /// Parsed teardown artifact manifest.
    pub manifest: ArtifactManifest,
    /// Ordered bundle names selected for this export run.
    pub selected_bundles: Vec<String>,
    /// Per-bundle export summaries.
    pub bundles: Vec<BundleExportReport>,
    /// All destination paths published across the selected bundles.
    pub exported_paths: Vec<PathBuf>,
    /// Paths to `.tar.gz` archives generated when `--tarball` is enabled.
    pub tarball_paths: Vec<PathBuf>,
    /// Non-fatal warnings accumulated during collection and export.
    pub warnings: Vec<String>,
}

/// Export result for one artifact bundle.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BundleExportReport {
    /// Exported artifact bundle name.
    pub name: String,
    /// Destination directory where this bundle's files were published.
    pub export_dir: PathBuf,
    /// Path to the written `_hpc-compose/bundles/<name>.json` provenance file.
    pub provenance_path: PathBuf,
    /// Path to the written `_hpc-compose/bundles/<name>.sha256` checksum sidecar.
    pub checksum_path: PathBuf,
    /// Path to the `.tar.gz` archive when `--tarball` is enabled.
    pub tarball_path: Option<PathBuf>,
    /// Lowercase hex SHA-256 digest of the `.tar.gz` archive when generated.
    pub tarball_sha256: Option<String>,
    /// Destination paths published for this bundle.
    pub exported_paths: Vec<PathBuf>,
    /// Per-entry metadata and digests captured for exported payload files.
    pub files: Vec<ArtifactEntryMetadata>,
    /// Non-fatal warnings recorded for this bundle.
    pub warnings: Vec<String>,
    /// Detached `SSHSIG` path (`_hpc-compose/bundles/<name>.sigs/01-author-<fp16>.sshsig`) when `--sign` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_path: Option<PathBuf>,
    /// Canonical `SHA256:...` public-key fingerprint used when `--sign` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer_fingerprint: Option<String>,
}

/// Verification summary for one exported artifact bundle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactBundleVerifyEntry {
    /// Verified artifact bundle name.
    pub name: String,
    /// Path to the verified `_hpc-compose/bundles/<name>.sha256` sidecar.
    pub checksum_path: PathBuf,
    /// Number of checksummed files verified in this bundle.
    pub files_verified: usize,
    /// Optional detached-signature trust evaluation report for this bundle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<crate::trust::BundleTrustReport>,
}

/// Offline verification report returned by [`verify_exported_artifacts_with_trust`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactVerifyReport {
    /// Root export directory that was verified.
    pub export_dir: PathBuf,
    /// Whether all selected bundles passed checksum and trust verification.
    pub verified: bool,
    /// Per-bundle verification results.
    pub bundles: Vec<ArtifactBundleVerifyEntry>,
}

/// One exported artifact entry captured in provenance output.
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ArtifactEntryMetadata {
    /// Bundle-relative path of the exported entry.
    pub relative_path: String,
    /// Entry kind (`file`, `directory`, or `symlink`).
    pub entry_type: String,
    /// File size in bytes for regular files.
    pub size_bytes: Option<u64>,
    /// Lowercase hex SHA-256 digest for regular files.
    pub sha256: Option<String>,
    /// Raw link target path for symbolic links.
    pub link_target: Option<String>,
}

/// Per-bundle provenance file written during artifact export.
#[derive(Debug, Clone, Serialize)]
pub(super) struct ArtifactBundleProvenance {
    /// Provenance document schema version.
    pub(super) schema_version: u32,
    /// Tracked job identifier that produced the exported artifacts.
    pub(super) job_id: String,
    /// Resume attempt index recorded in the manifest, if available.
    pub(super) attempt: Option<u32>,
    /// Whether the recorded attempt was a resumed run.
    pub(super) is_resume: Option<bool>,
    /// Persistent resume directory used by the run, if configured.
    pub(super) resume_dir: Option<PathBuf>,
    /// Exported artifact bundle name.
    pub(super) bundle: String,
    /// Path to the Compose spec associated with the tracked run.
    pub(super) compose_file: PathBuf,
    /// Path to the submitted batch or launcher script.
    pub(super) script_path: PathBuf,
    /// Artifact collection policy from the manifest (`always`, `on_success`, etc.).
    pub(super) collect_policy: String,
    /// Recorded job outcome at artifact collection time.
    pub(super) job_outcome: String,
    /// RFC 3339 timestamp when the artifacts were collected in the job.
    pub(super) collected_at: String,
    /// Unix timestamp (seconds) when export completed.
    pub(super) exported_at_unix: u64,
    /// Destination directory where this bundle was exported.
    pub(super) export_dir: PathBuf,
    /// Path to the standard `sha256sum -c` checksum sidecar for this bundle.
    pub(super) checksum_path: PathBuf,
    /// Optional `.tar.gz` archive path written when `--tarball` is enabled.
    pub(super) tarball_path: Option<PathBuf>,
    /// SHA-256 digest of the `.tar.gz` archive when `--tarball` is enabled.
    pub(super) tarball_sha256: Option<String>,
    /// Subset of bundle names requested for this export run.
    pub(super) selected_bundles: Vec<String>,
    /// Source glob/path patterns declared for the bundle.
    pub(super) declared_source_patterns: Vec<String>,
    /// Container source paths matched during collection.
    pub(super) matched_source_paths: Vec<String>,
    /// Manifest-relative payload paths copied into the bundle.
    pub(super) copied_relative_paths: Vec<String>,
    /// Non-fatal warnings recorded during collection or export.
    pub(super) warnings: Vec<String>,
    /// Lowercase hex SHA-256 of the submitted script, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) script_sha256: Option<String>,
    /// Git state captured at submit time, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) git: Option<GitProvenance>,
    /// Content hash of the staged working-tree source snapshot, when captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) source_content_hash: Option<String>,
    /// Per-service resolved container image digests captured at prepare/submit.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(super) image_digests: BTreeMap<String, ResolvedImageDigest>,
    /// Per-file metadata and digests for exported entries.
    pub(super) files: Vec<ArtifactEntryMetadata>,
}

/// Options controlling tracked artifact export.
#[derive(Debug, Clone, Default)]
pub struct ArtifactExportOptions {
    /// Specific bundle names to export; exports all bundles when empty.
    pub selected_bundles: Vec<String>,
    /// Write a `.tar.gz` archive alongside each exported bundle directory.
    pub tarball: bool,
}

fn default_artifact_manifest_schema_version() -> u32 {
    1
}

impl ArtifactManifest {
    pub(super) fn normalized_bundles(&self) -> BTreeMap<String, ArtifactBundleManifest> {
        if !self.bundles.is_empty() {
            return self.bundles.clone();
        }

        if self.declared_source_patterns.is_empty()
            && self.matched_source_paths.is_empty()
            && self.copied_relative_paths.is_empty()
            && self.warnings.is_empty()
        {
            return BTreeMap::new();
        }

        BTreeMap::from([(
            "default".to_string(),
            ArtifactBundleManifest {
                declared_source_patterns: self.declared_source_patterns.clone(),
                matched_source_paths: self.matched_source_paths.clone(),
                copied_relative_paths: self.copied_relative_paths.clone(),
                warnings: self.warnings.clone(),
            },
        )])
    }
}

/// Returns the tracked artifacts directory for a submission record.
pub fn artifacts_dir_for_record(record: &SubmissionRecord) -> PathBuf {
    // Honor an explicit slurm.runtime_root override (schema v3+); rebuilding
    // the default root here silently lost all exported artifacts (and the
    // manifest/payload paths derived from this) for override jobs.
    tracked_paths::latest_artifacts_dir(&runtime_job_root_for_record(record))
}

/// Returns the tracked artifact manifest path for a submission record.
pub fn artifact_manifest_path_for_record(record: &SubmissionRecord) -> PathBuf {
    tracked_paths::artifact_manifest_path(&artifacts_dir_for_record(record))
}

/// Returns the tracked artifact payload directory for a submission record.
pub fn artifact_payload_dir_for_record(record: &SubmissionRecord) -> PathBuf {
    tracked_paths::artifact_payload_dir(&artifacts_dir_for_record(record))
}

/// Resolves a `slurm.artifacts.export_dir` template relative to `compose_file`,
/// substituting `${SLURM_JOB_ID}` with `job_id`.
pub fn resolve_export_dir(compose_file: &Path, template: &str, job_id: &str) -> PathBuf {
    let rendered = template.replace("${SLURM_JOB_ID}", job_id);
    let candidate = PathBuf::from(rendered);
    if candidate.is_absolute() {
        candidate
    } else {
        let parent = match compose_file.parent() {
            Some(parent) => parent,
            None => Path::new("."),
        };
        parent.join(candidate)
    }
}
