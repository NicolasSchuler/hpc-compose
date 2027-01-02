use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use tar::Builder;

use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::file_digest::sha256_file;
use super::metadata_io::{read_json, write_json};
use super::model::SubmissionRecord;
use super::record::{load_submission_record, runtime_job_root_for_record};

pub(super) const ARTIFACT_MANIFEST_SCHEMA_VERSION: u32 = 4;
const ARTIFACT_PROVENANCE_SCHEMA_VERSION: u32 = 2;

static ARTIFACT_EXPORT_TRANSACTION_COUNTER: AtomicU64 = AtomicU64::new(0);
const ARTIFACT_EXPORT_LOCK_TIMEOUT: Duration = Duration::from_secs(30);

fn artifact_export_lock_path(export_dir: &Path) -> PathBuf {
    export_dir.join(".hpc-compose-export.lock")
}

/// Manifest produced when teardown exports tracked artifacts.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactManifest {
    #[serde(default = "default_artifact_manifest_schema_version")]
    pub schema_version: u32,
    pub job_id: String,
    pub collect_policy: String,
    pub collected_at: String,
    pub job_outcome: String,
    #[serde(default)]
    pub attempt: Option<u32>,
    #[serde(default)]
    pub is_resume: Option<bool>,
    #[serde(default)]
    pub resume_dir: Option<PathBuf>,
    #[serde(default)]
    pub declared_source_patterns: Vec<String>,
    #[serde(default)]
    pub matched_source_paths: Vec<String>,
    #[serde(default)]
    pub copied_relative_paths: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub bundles: BTreeMap<String, ArtifactBundleManifest>,
    #[serde(default)]
    pub file_digests: BTreeMap<String, Option<String>>,
}

/// Bundle-specific entries tracked in an artifact manifest.
#[allow(missing_docs)]
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactBundleManifest {
    #[serde(default)]
    pub declared_source_patterns: Vec<String>,
    #[serde(default)]
    pub matched_source_paths: Vec<String>,
    #[serde(default)]
    pub copied_relative_paths: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
}

/// Result of copying tracked artifacts into the configured export directory.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ArtifactExportReport {
    #[schemars(with = "super::model::PublicSubmission<'static>")]
    #[serde(serialize_with = "SubmissionRecord::serialize_observation")]
    pub record: SubmissionRecord,
    pub manifest_path: PathBuf,
    pub payload_dir: PathBuf,
    pub export_dir: PathBuf,
    pub manifest: ArtifactManifest,
    pub selected_bundles: Vec<String>,
    pub bundles: Vec<BundleExportReport>,
    pub exported_paths: Vec<PathBuf>,
    pub tarball_paths: Vec<PathBuf>,
    pub warnings: Vec<String>,
}

/// Export result for one artifact bundle.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct BundleExportReport {
    pub name: String,
    pub export_dir: PathBuf,
    pub provenance_path: PathBuf,
    pub checksum_path: PathBuf,
    pub tarball_path: Option<PathBuf>,
    pub tarball_sha256: Option<String>,
    pub exported_paths: Vec<PathBuf>,
    pub files: Vec<ArtifactEntryMetadata>,
    pub warnings: Vec<String>,
    /// Detached `SSHSIG` path (`_hpc-compose/bundles/<name>.sigs/01-author-<fp16>.sshsig`) when `--sign` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_path: Option<PathBuf>,
    /// Canonical `SHA256:...` public-key fingerprint used when `--sign` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer_fingerprint: Option<String>,
}

/// Verification summary for one exported artifact bundle.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactBundleVerifyEntry {
    pub name: String,
    pub checksum_path: PathBuf,
    pub files_verified: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<crate::trust::BundleTrustReport>,
}

/// Offline verification report returned by [`verify_exported_artifacts_with_trust`].
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, schemars::JsonSchema)]
pub struct ArtifactVerifyReport {
    pub export_dir: PathBuf,
    pub verified: bool,
    pub bundles: Vec<ArtifactBundleVerifyEntry>,
}

/// One exported artifact entry captured in provenance output.
#[allow(missing_docs)]
#[derive(Debug, Clone, Serialize, schemars::JsonSchema)]
pub struct ArtifactEntryMetadata {
    pub relative_path: String,
    pub entry_type: String,
    pub size_bytes: Option<u64>,
    pub sha256: Option<String>,
    pub link_target: Option<String>,
}

/// Per-bundle provenance file written during artifact export.
#[derive(Debug, Clone, Serialize)]
struct ArtifactBundleProvenance {
    /// Provenance document schema version.
    schema_version: u32,
    /// Tracked job identifier that produced the exported artifacts.
    job_id: String,
    /// Resume attempt index recorded in the manifest, if available.
    attempt: Option<u32>,
    /// Whether the recorded attempt was a resumed run.
    is_resume: Option<bool>,
    /// Persistent resume directory used by the run, if configured.
    resume_dir: Option<PathBuf>,
    /// Exported artifact bundle name.
    bundle: String,
    /// Path to the Compose spec associated with the tracked run.
    compose_file: PathBuf,
    /// Path to the submitted batch or launcher script.
    script_path: PathBuf,
    /// Artifact collection policy from the manifest (`always`, `on_success`, etc.).
    collect_policy: String,
    /// Recorded job outcome at artifact collection time.
    job_outcome: String,
    /// RFC 3339 timestamp when the artifacts were collected in the job.
    collected_at: String,
    /// Unix timestamp (seconds) when export completed.
    exported_at_unix: u64,
    /// Destination directory where this bundle was exported.
    export_dir: PathBuf,
    /// Path to the standard `sha256sum -c` checksum sidecar for this bundle.
    checksum_path: PathBuf,
    /// Optional `.tar.gz` archive path written when `--tarball` is enabled.
    tarball_path: Option<PathBuf>,
    /// SHA-256 digest of the `.tar.gz` archive when `--tarball` is enabled.
    tarball_sha256: Option<String>,
    /// Subset of bundle names requested for this export run.
    selected_bundles: Vec<String>,
    /// Source glob/path patterns declared for the bundle.
    declared_source_patterns: Vec<String>,
    /// Container source paths matched during collection.
    matched_source_paths: Vec<String>,
    /// Manifest-relative payload paths copied into the bundle.
    copied_relative_paths: Vec<String>,
    /// Non-fatal warnings recorded during collection or export.
    warnings: Vec<String>,
    /// Lowercase hex SHA-256 of the submitted script, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    script_sha256: Option<String>,
    /// Git state captured at submit time, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    git: Option<super::provenance::GitProvenance>,
    /// Content hash of the staged working-tree source snapshot, when captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_content_hash: Option<String>,
    /// Per-service resolved container image digests captured at prepare/submit.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    image_digests: BTreeMap<String, super::provenance::ResolvedImageDigest>,
    /// Per-file metadata and digests for exported entries.
    files: Vec<ArtifactEntryMetadata>,
}

/// Options controlling tracked artifact export.
#[derive(Debug, Clone, Default)]
pub struct ArtifactExportOptions {
    /// Specific bundle names to export; exports all bundles when empty.
    pub selected_bundles: Vec<String>,
    /// Write a `.tar.gz` archive alongside each exported bundle directory.
    pub tarball: bool,
}

#[derive(Debug)]
struct PublishEntry {
    staged_path: PathBuf,
    final_path: PathBuf,
    backup_path: Option<PathBuf>,
    published: bool,
}

#[derive(Debug)]
struct ArtifactExportTransaction {
    root: PathBuf,
    export_dir: PathBuf,
    entries: Vec<PublishEntry>,
    created_dirs: Vec<PathBuf>,
    cleanup_on_drop: bool,
}

impl ArtifactExportTransaction {
    fn new(export_dir: &Path) -> Result<Self> {
        let mut last_collision = None;
        for _ in 0..16 {
            let counter = ARTIFACT_EXPORT_TRANSACTION_COUNTER.fetch_add(1, Ordering::Relaxed);
            let nanos = crate::time_util::unix_timestamp_nanos();
            let root = export_dir.join(format!(
                ".hpc-compose-export-transaction-{}-{nanos}-{counter}",
                std::process::id()
            ));
            match fs::create_dir(&root) {
                Ok(()) => {
                    return Ok(Self {
                        root,
                        export_dir: export_dir.to_path_buf(),
                        entries: Vec::new(),
                        created_dirs: Vec::new(),
                        cleanup_on_drop: true,
                    });
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    last_collision = Some(error);
                }
                Err(error) => {
                    return Err(error).context(format!(
                        "failed to create an artifact export transaction under {}",
                        export_dir.display()
                    ));
                }
            }
        }
        Err(last_collision.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                "could not create a unique artifact export transaction",
            )
        }))
        .context(format!(
            "failed to create an artifact export transaction under {}",
            export_dir.display()
        ))
    }

    fn bundle_staging_root(&self, index: usize) -> PathBuf {
        self.root.join("staged").join(format!("bundle-{index}"))
    }

    fn staged_auxiliary_path(&self, index: usize, name: &str) -> PathBuf {
        self.root
            .join("staged")
            .join(format!("aux-{index}"))
            .join(name)
    }

    fn register(&mut self, staged_path: PathBuf, final_path: PathBuf) -> Result<()> {
        self.register_entry(staged_path, final_path, false)
    }

    fn register_generated(&mut self, staged_path: PathBuf, final_path: PathBuf) -> Result<()> {
        self.register_entry(staged_path, final_path, true)
    }

    fn register_entry(
        &mut self,
        staged_path: PathBuf,
        final_path: PathBuf,
        generated: bool,
    ) -> Result<()> {
        self.validate_final_target(&final_path)?;
        if !staged_path.starts_with(&self.root) {
            bail!(
                "artifact staging target {} must stay within {}",
                staged_path.display(),
                self.root.display()
            );
        }
        if let Some(existing) = self
            .entries
            .iter_mut()
            .find(|entry| entry.final_path == final_path)
        {
            if generated {
                bail!(
                    "artifact payload collides with generated export path {}",
                    final_path.display()
                );
            }
            existing.staged_path = staged_path;
            return Ok(());
        }
        if generated
            && let Some(conflict) = self.entries.iter().find(|entry| {
                final_path.starts_with(&entry.final_path)
                    || entry.final_path.starts_with(&final_path)
            })
        {
            bail!(
                "artifact payload {} collides with generated export path {}",
                conflict.final_path.display(),
                final_path.display()
            );
        }
        self.entries.push(PublishEntry {
            staged_path,
            final_path,
            backup_path: None,
            published: false,
        });
        Ok(())
    }

    fn validate_final_target(&self, final_path: &Path) -> Result<()> {
        if !final_path.starts_with(&self.export_dir) || final_path == self.export_dir {
            bail!(
                "artifact export target {} must stay below {}",
                final_path.display(),
                self.export_dir.display()
            );
        }
        if final_path.starts_with(&self.root) || self.root.starts_with(final_path) {
            bail!(
                "artifact export target {} overlaps transaction workspace {}",
                final_path.display(),
                self.root.display()
            );
        }
        let lock_path = artifact_export_lock_path(&self.export_dir);
        if final_path.starts_with(&lock_path) || lock_path.starts_with(final_path) {
            bail!(
                "artifact export target {} is reserved for export serialization",
                final_path.display()
            );
        }
        Ok(())
    }

    fn commit(mut self, fail_after_publishes: Option<usize>) -> Result<()> {
        let publish_result = self.publish_all(fail_after_publishes);
        if let Err(publish_error) = publish_result {
            if let Err(rollback_error) = self.rollback() {
                self.cleanup_on_drop = false;
                bail!(
                    "artifact export commit failed: {publish_error:#}; rollback also failed: {rollback_error:#}; recovery data remains at {}",
                    self.root.display()
                );
            }
            return Err(publish_error).context("artifact export commit failed and was rolled back");
        }
        Ok(())
    }

    fn publish_all(&mut self, fail_after_publishes: Option<usize>) -> Result<()> {
        for published in 0..self.entries.len() {
            if fail_after_publishes == Some(published) {
                bail!("injected artifact export commit failure after {published} publish(es)");
            }

            let final_path = self.entries[published].final_path.clone();
            self.prepare_final_parent(&final_path)?;
            if path_entry_exists(&final_path)? {
                let backup_path = self.root.join("backups").join(published.to_string());
                if let Some(parent) = backup_path.parent() {
                    fs::create_dir_all(parent)
                        .context(format!("failed to create {}", parent.display()))?;
                }
                fs::rename(&final_path, &backup_path).context(format!(
                    "failed to back up artifact export target {}",
                    final_path.display()
                ))?;
                self.entries[published].backup_path = Some(backup_path);
            }

            let staged_path = self.entries[published].staged_path.clone();
            fs::rename(&staged_path, &final_path).context(format!(
                "failed to publish artifact export target {}",
                final_path.display()
            ))?;
            self.entries[published].published = true;
        }
        Ok(())
    }

    fn prepare_final_parent(&mut self, final_path: &Path) -> Result<()> {
        validate_destination_parent(&self.export_dir, final_path)?;
        let parent = final_path.parent().context(format!(
            "artifact export target {} has no parent",
            final_path.display()
        ))?;
        let missing_dirs = missing_directories_below(&self.export_dir, parent);
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
        for dir in missing_dirs {
            if !self.created_dirs.contains(&dir) {
                self.created_dirs.push(dir);
            }
        }
        let canonical_root = self.export_dir.canonicalize().context(format!(
            "failed to canonicalize {}",
            self.export_dir.display()
        ))?;
        let canonical_parent = parent
            .canonicalize()
            .context(format!("failed to canonicalize {}", parent.display()))?;
        if !canonical_parent.starts_with(canonical_root) {
            bail!(
                "artifact export destination parent {} resolves outside {}",
                parent.display(),
                self.export_dir.display()
            );
        }
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        let mut rollback_errors = Vec::new();
        for entry in self.entries.iter_mut().rev() {
            if entry.published
                && let Err(error) = remove_existing_destination(&entry.final_path)
            {
                rollback_errors.push(format!(
                    "failed to remove published target {}: {error:#}",
                    entry.final_path.display()
                ));
                continue;
            }
            if let Some(backup_path) = entry.backup_path.as_ref()
                && let Err(error) = fs::rename(backup_path, &entry.final_path)
            {
                rollback_errors.push(format!(
                    "failed to restore {} from {}: {error}",
                    entry.final_path.display(),
                    backup_path.display()
                ));
            }
        }
        for dir in self.created_dirs.iter().rev() {
            let _ = fs::remove_dir(dir);
        }
        if rollback_errors.is_empty() {
            Ok(())
        } else {
            bail!("{}", rollback_errors.join("; "))
        }
    }
}

impl Drop for ArtifactExportTransaction {
    fn drop(&mut self) {
        if self.cleanup_on_drop {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

pub(super) fn default_artifact_manifest_schema_version() -> u32 {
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

/// Copies tracked artifacts for a completed job into its configured export directory.
pub fn export_artifacts(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &ArtifactExportOptions,
) -> Result<ArtifactExportReport> {
    export_artifacts_impl(spec_path, job_id, options, None, None)
}

#[cfg(test)]
fn export_artifacts_with_commit_failure(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &ArtifactExportOptions,
    fail_after_publishes: usize,
) -> Result<ArtifactExportReport> {
    export_artifacts_impl(spec_path, job_id, options, None, Some(fail_after_publishes))
}

#[cfg(test)]
fn export_artifacts_with_staging_failure(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &ArtifactExportOptions,
    fail_after_payloads: usize,
) -> Result<ArtifactExportReport> {
    export_artifacts_impl(spec_path, job_id, options, Some(fail_after_payloads), None)
}

fn export_artifacts_impl(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &ArtifactExportOptions,
    fail_after_staged_payloads: Option<usize>,
    fail_after_publishes: Option<usize>,
) -> Result<ArtifactExportReport> {
    let record = load_submission_record(spec_path, job_id)?;
    let export_dir_template = record.artifact_export_dir.as_deref().context(format!(
        "tracked submission metadata for job {} does not include slurm.artifacts.export_dir; resubmit with artifact tracking enabled",
        record.job_id
    ))?;

    let manifest_path = artifact_manifest_path_for_record(&record);
    if !manifest_path.exists() {
        bail!(
            "tracked artifact manifest does not exist for job {} at {}; run the job and wait for teardown collection to finish first",
            record.job_id,
            manifest_path.display()
        );
    }
    let manifest: ArtifactManifest = read_json(&manifest_path)?;
    if manifest.schema_version > ARTIFACT_MANIFEST_SCHEMA_VERSION {
        bail!(
            "artifact manifest schema version {} is newer than this hpc-compose build supports",
            manifest.schema_version
        );
    }
    if manifest.job_id != record.job_id {
        bail!(
            "artifact manifest job id {} does not match tracked job {}",
            manifest.job_id,
            record.job_id
        );
    }

    let payload_dir = artifact_payload_dir_for_record(&record);
    let export_dir = resolve_export_dir(&record.compose_file, export_dir_template, &record.job_id);
    fs::create_dir_all(&export_dir)
        .context(format!("failed to create {}", export_dir.display()))?;
    let lock_path = artifact_export_lock_path(&export_dir);
    let _export_lock = crate::secure_io::acquire_flock_strict(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        ARTIFACT_EXPORT_LOCK_TIMEOUT,
    )
    .with_context(|| {
        format!(
            "failed to lock artifact export directory {}",
            export_dir.display()
        )
    })?;

    let mut warnings = manifest.warnings.clone();
    let mut exported_paths = Vec::new();
    let bundles = manifest.normalized_bundles();
    for bundle_name in bundles.keys() {
        validate_manifest_bundle_name(bundle_name)?;
    }
    let selected_bundles = resolve_selected_bundles(&bundles, &options.selected_bundles)?;
    let exported_at_unix = unix_timestamp_now();
    let mut bundle_reports = Vec::new();
    let mut tarball_paths = Vec::new();
    let mut transaction = ArtifactExportTransaction::new(&export_dir)?;
    let mut staged_payloads = 0;

    for (bundle_index, bundle_name) in selected_bundles.iter().enumerate() {
        let bundle_manifest = bundles
            .get(bundle_name)
            .cloned()
            .context(format!("artifact bundle '{bundle_name}' is not available"))?;
        let bundle_export_dir = bundle_export_dir(&export_dir, bundle_name);
        let staged_bundle_root = transaction.bundle_staging_root(bundle_index);
        fs::create_dir_all(&staged_bundle_root)
            .context(format!("failed to create {}", staged_bundle_root.display()))?;

        let mut bundle_warnings = bundle_manifest.warnings.clone();
        let mut bundle_exported_paths = Vec::new();
        let mut publish_relative_paths = Vec::new();
        let copied_relative_paths = bundle_manifest
            .copied_relative_paths
            .iter()
            .map(|relative_path| validate_manifest_relative_path(relative_path))
            .collect::<Result<Vec<_>>>()?;
        for relative in &copied_relative_paths {
            let destination = bundle_export_dir.join(relative);
            transaction.validate_final_target(&destination)?;
            validate_destination_parent(&export_dir, &destination)?;
            let staged_destination = staged_bundle_root.join(relative);

            let source = payload_dir.join(relative);
            if !path_entry_exists(&source)? {
                let warning = format!(
                    "collected payload path '{}' is missing under {}",
                    relative.display(),
                    payload_dir.display()
                );
                warnings.push(warning.clone());
                bundle_warnings.push(warning);
                continue;
            }
            validate_payload_source(&payload_dir, &source)?;
            if fail_after_staged_payloads == Some(staged_payloads) {
                bail!(
                    "injected artifact export staging failure after {staged_payloads} payload(s)"
                );
            }
            copy_path_recursive_within(&source, &staged_destination, &staged_bundle_root).context(
                format!(
                    "failed to stage artifact '{}' for {}",
                    source.display(),
                    destination.display()
                ),
            )?;
            preserve_existing_dir_permissions(&destination, &staged_destination)?;
            exported_paths.push(destination.clone());
            bundle_exported_paths.push(destination);
            publish_relative_paths.push(relative.clone());
            staged_payloads += 1;
        }

        let publish_targets = minimal_publish_paths(&publish_relative_paths);
        for relative in &publish_targets {
            transaction.register(
                staged_bundle_root.join(relative),
                bundle_export_dir.join(relative),
            )?;
        }

        let files = collect_bundle_metadata(&staged_bundle_root, &publish_targets)?;
        verify_compute_node_digests(
            &manifest.file_digests,
            &copied_relative_paths,
            &files,
            bundle_name,
        )?;
        let provenance_path = export_dir
            .join("_hpc-compose")
            .join("bundles")
            .join(format!("{bundle_name}.json"));
        let checksum_path = export_dir
            .join("_hpc-compose")
            .join("bundles")
            .join(format!("{bundle_name}.sha256"));
        let (tarball_path, tarball_sha256) = if options.tarball {
            let tarball = export_dir.join(format!("{bundle_name}.tar.gz"));
            let staged_tarball = transaction.staged_auxiliary_path(bundle_index, "bundle.tar.gz");
            write_bundle_tarball(&staged_tarball, &staged_bundle_root, &publish_targets)?;
            let tarball_digest = sha256_file(&staged_tarball)?;
            transaction.register_generated(staged_tarball, tarball.clone())?;
            tarball_paths.push(tarball.clone());
            (Some(tarball), Some(tarball_digest))
        } else {
            (None, None)
        };
        let provenance = ArtifactBundleProvenance {
            schema_version: ARTIFACT_PROVENANCE_SCHEMA_VERSION,
            job_id: record.job_id.clone(),
            attempt: manifest.attempt,
            is_resume: manifest.is_resume,
            resume_dir: manifest.resume_dir.clone(),
            bundle: bundle_name.clone(),
            compose_file: record.compose_file.clone(),
            script_path: record.script_path.clone(),
            collect_policy: manifest.collect_policy.clone(),
            job_outcome: manifest.job_outcome.clone(),
            collected_at: manifest.collected_at.clone(),
            exported_at_unix,
            export_dir: bundle_export_dir.clone(),
            checksum_path: checksum_path.clone(),
            tarball_path: tarball_path.clone(),
            tarball_sha256: tarball_sha256.clone(),
            selected_bundles: selected_bundles.clone(),
            declared_source_patterns: bundle_manifest.declared_source_patterns.clone(),
            matched_source_paths: bundle_manifest.matched_source_paths.clone(),
            copied_relative_paths: bundle_manifest.copied_relative_paths.clone(),
            warnings: bundle_warnings.clone(),
            script_sha256: record.script_sha256.clone(),
            git: record.provenance.as_ref().and_then(|p| p.git.clone()),
            source_content_hash: record
                .provenance
                .as_ref()
                .and_then(|p| p.source_content_hash.clone()),
            image_digests: record
                .provenance
                .as_ref()
                .map(|p| p.image_digests.clone())
                .unwrap_or_default(),
            files: files.clone(),
        };
        let staged_provenance = transaction.staged_auxiliary_path(bundle_index, "provenance.json");
        write_json(&staged_provenance, &provenance)?;
        let provenance_sha256 = sha256_file(&staged_provenance)?;
        transaction.register_generated(staged_provenance, provenance_path.clone())?;
        let staged_checksum = transaction.staged_auxiliary_path(bundle_index, "checksums.sha256");
        write_bundle_checksums(
            &staged_checksum,
            bundle_name,
            &files,
            tarball_sha256.as_deref(),
            &provenance_sha256,
        )?;
        transaction.register_generated(staged_checksum, checksum_path.clone())?;
        bundle_reports.push(BundleExportReport {
            name: bundle_name.clone(),
            export_dir: bundle_export_dir,
            provenance_path,
            checksum_path,
            tarball_path,
            tarball_sha256,
            exported_paths: bundle_exported_paths,
            files,
            warnings: bundle_warnings,
            signature_path: None,
            signer_fingerprint: None,
        });
    }

    transaction.commit(fail_after_publishes)?;

    Ok(ArtifactExportReport {
        record,
        manifest_path,
        payload_dir,
        export_dir,
        manifest,
        selected_bundles,
        bundles: bundle_reports,
        exported_paths,
        tarball_paths,
        warnings,
    })
}

/// Signs every exported bundle's `_hpc-compose/bundles/<name>.sha256` sidecar
/// into `_hpc-compose/bundles/<name>.sigs/01-author-<fp16>.sshsig` under
/// `hpc-compose:artifact:v1`.
pub(crate) fn sign_exported_artifact_bundles(
    report: &mut ArtifactExportReport,
    key_source: &crate::signing::SigningKeySource,
    ssh_keygen_bin: &str,
) -> Result<()> {
    for bundle in &mut report.bundles {
        let signed = crate::signing::sign_file(
            crate::trust::SignatureNamespace::ArtifactV1,
            &bundle.checksum_path,
            key_source,
            ssh_keygen_bin,
        )?;
        let sigs_dir = report
            .export_dir
            .join("_hpc-compose")
            .join("bundles")
            .join(format!("{}.sigs", bundle.name));
        let sig_name = crate::signing::author_signature_filename(&signed.short_key_id);
        let sig_path = sigs_dir.join(sig_name);
        crate::signing::write_signature_file(&sig_path, &signed.pem)?;
        bundle.signature_path = Some(sig_path);
        bundle.signer_fingerprint = Some(signed.key_fingerprint);
    }
    Ok(())
}

/// Verifies exported standalone artifact bundles under `export_dir` offline,
/// checking every SHA-256 entry in `_hpc-compose/bundles/<name>.sha256` and
/// enforcing detached `SSHSIG` verification whenever `verify_key` or
/// `allowed_signers` is provided.
pub fn verify_exported_artifacts_with_trust(
    export_dir: &Path,
    selected_bundles: &[String],
    verify_key: Option<&str>,
    allowed_signers: Option<&Path>,
) -> Result<ArtifactVerifyReport> {
    let anchor = crate::signing::load_trust_anchor(
        verify_key,
        allowed_signers,
        &[crate::trust::SignatureNamespace::ArtifactV1],
    )?;

    let bundles_meta_dir = export_dir.join("_hpc-compose").join("bundles");
    let meta = fs::symlink_metadata(&bundles_meta_dir).with_context(|| {
        format!(
            "artifact export metadata directory '{}' was not found",
            bundles_meta_dir.display()
        )
    })?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        bail!(
            "'{}' must be a regular directory",
            bundles_meta_dir.display()
        );
    }

    let mut bundle_names: Vec<String> = if selected_bundles.is_empty() {
        let mut discovered = Vec::new();
        for entry in fs::read_dir(&bundles_meta_dir)? {
            let entry = entry?;
            let Some(name) = entry.file_name().to_str().map(str::to_string) else {
                continue;
            };
            if let Some(stem) = name.strip_suffix(".sha256") {
                discovered.push(stem.to_string());
            }
        }
        discovered.sort();
        discovered
    } else {
        selected_bundles.to_vec()
    };
    bundle_names.sort();
    bundle_names.dedup();
    if bundle_names.is_empty() {
        bail!(
            "no exported artifact checksum manifests (*.sha256) found under '{}'",
            bundles_meta_dir.display()
        );
    }

    let mut verified_bundles = Vec::with_capacity(bundle_names.len());
    for name in bundle_names {
        let checksum_path = bundles_meta_dir.join(format!("{name}.sha256"));
        crate::signing::ensure_regular_non_symlink(&checksum_path, "artifact checksum file")?;
        let checksum_bytes = fs::read(&checksum_path)
            .with_context(|| format!("failed to read '{}'", checksum_path.display()))?;
        let checksum_text = String::from_utf8(checksum_bytes.clone())
            .with_context(|| format!("non-UTF-8 checksum file '{}'", checksum_path.display()))?;

        let mut files_verified = 0usize;
        for (line_idx, raw_line) in checksum_text.lines().enumerate() {
            let line = raw_line.trim_end_matches('\r');
            if line.is_empty() {
                continue;
            }
            let Some((expected_sha, rel)) = line.split_once("  ") else {
                bail!(
                    "malformed checksum line {} in '{}'",
                    line_idx + 1,
                    checksum_path.display()
                );
            };
            let rel_path = Path::new(rel);
            if rel_path.is_absolute()
                || rel_path
                    .components()
                    .any(|c| !matches!(c, std::path::Component::Normal(_)))
            {
                bail!(
                    "unsafe path '{rel}' in artifact checksum manifest '{}'",
                    checksum_path.display()
                );
            }
            let full = export_dir.join(rel_path);
            let (actual_sha, _, _) = crate::signing::hash_file_sha256_and_sha512(&full)?;
            if actual_sha != expected_sha {
                bail!(
                    "SHA-256 mismatch for artifact '{}': expected {}, observed {}",
                    rel,
                    expected_sha,
                    actual_sha
                );
            }
            files_verified += 1;
        }
        if files_verified == 0 {
            bail!(
                "artifact checksum manifest '{}' contains no entries",
                checksum_path.display()
            );
        }

        let sigs_dir = bundles_meta_dir.join(format!("{name}.sigs"));
        let has_sigs_dir = fs::symlink_metadata(&sigs_dir).is_ok();
        let trust = if let Some(anchor) = anchor.as_ref() {
            if !has_sigs_dir {
                bail!(
                    "artifact bundle '{}' is unsigned; trust policy ({}) requires a valid author signature in '{}'",
                    name,
                    anchor.source_label,
                    sigs_dir.display()
                );
            }
            let sig_files = crate::signing::read_signature_dir_checked(&sigs_dir)?;
            if sig_files.is_empty() {
                bail!(
                    "artifact bundle '{}' contains no .sshsig files in '{}'",
                    name,
                    sigs_dir.display()
                );
            }
            let now = crate::time_util::unix_timestamp_now();
            let mut author_signatures = Vec::new();
            let mut failures = Vec::new();
            for (filename, pem) in sig_files {
                let rec = crate::trust::verify_sshsig_bytes(
                    &filename,
                    &pem,
                    crate::trust::SignatureNamespace::ArtifactV1,
                    &checksum_bytes,
                    &anchor.signers,
                    Some(now),
                )?;
                if !rec.valid {
                    failures.push(format!(
                        "{}: {}",
                        filename,
                        rec.detail.as_deref().unwrap_or("signature invalid")
                    ));
                }
                author_signatures.push(rec);
            }
            if !author_signatures.iter().any(|r| r.valid) {
                bail!(
                    "artifact signature verification failed for bundle '{}': {}",
                    name,
                    failures.join("; ")
                );
            }
            Some(crate::trust::BundleTrustReport {
                bundle_root_sha256: crate::trust::sha256_hex(&checksum_bytes),
                signature_status: crate::trust::SignatureStatus::Verified,
                author_signatures,
                witness_signatures: Vec::new(),
                container_chain: Vec::new(),
                policy_satisfied: true,
                failures: Vec::new(),
            })
        } else if has_sigs_dir {
            let sig_files = crate::signing::read_signature_dir_checked(&sigs_dir)?;
            if sig_files.is_empty() {
                None
            } else {
                let mut author_signatures = Vec::new();
                for (filename, pem) in sig_files {
                    let (key_fingerprint, namespace) = crate::trust::inspect_sshsig_envelope(&pem)?;
                    author_signatures.push(crate::trust::VerifiedSignatureRecord {
                        filename,
                        principal: "<unverified>".to_string(),
                        key_fingerprint,
                        namespace,
                        valid: false,
                        detail: Some(
                            "signature present; pass --verify-key or --allowed-signers to verify"
                                .to_string(),
                        ),
                    });
                }
                Some(crate::trust::BundleTrustReport {
                    bundle_root_sha256: crate::trust::sha256_hex(&checksum_bytes),
                    signature_status: crate::trust::SignatureStatus::PresentUnverified,
                    author_signatures,
                    witness_signatures: Vec::new(),
                    container_chain: Vec::new(),
                    policy_satisfied: true,
                    failures: Vec::new(),
                })
            }
        } else {
            None
        };

        verified_bundles.push(ArtifactBundleVerifyEntry {
            name,
            checksum_path,
            files_verified,
            trust,
        });
    }

    Ok(ArtifactVerifyReport {
        export_dir: export_dir.to_path_buf(),
        verified: true,
        bundles: verified_bundles,
    })
}

pub(super) fn resolve_selected_bundles(
    bundles: &BTreeMap<String, ArtifactBundleManifest>,
    requested: &[String],
) -> Result<Vec<String>> {
    if requested.is_empty() {
        return Ok(bundles.keys().cloned().collect());
    }

    let mut selected = Vec::new();
    for bundle in requested {
        if !bundles.contains_key(bundle) {
            let candidates = bundles.keys().map(String::as_str).collect::<Vec<_>>();
            bail!(
                "{}",
                crate::suggest::unknown_name("artifact bundle", bundle, &candidates)
            );
        }
        if !selected.contains(bundle) {
            selected.push(bundle.clone());
        }
    }
    Ok(selected)
}

fn bundle_export_dir(export_dir: &Path, bundle_name: &str) -> PathBuf {
    if bundle_name == "default" {
        export_dir.to_path_buf()
    } else {
        export_dir.join("bundles").join(bundle_name)
    }
}

fn validate_manifest_bundle_name(name: &str) -> Result<()> {
    if name == "default" {
        return Ok(());
    }
    if name.is_empty()
        || !name.chars().all(|character| {
            character.is_ascii_alphanumeric() || character == '_' || character == '-'
        })
    {
        bail!("artifact manifest bundle name must match [A-Za-z0-9_-]+, got '{name}'");
    }
    Ok(())
}

fn path_entry_exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).context(format!("failed to inspect {}", path.display())),
    }
}

fn minimal_publish_paths(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut sorted = paths.to_vec();
    sorted.sort_by(|left, right| {
        left.components()
            .count()
            .cmp(&right.components().count())
            .then_with(|| left.cmp(right))
    });
    let mut minimal = Vec::new();
    for path in sorted {
        if !minimal
            .iter()
            .any(|ancestor: &PathBuf| path.starts_with(ancestor))
        {
            minimal.push(path);
        }
    }
    minimal
}

fn missing_directories_below(root: &Path, parent: &Path) -> Vec<PathBuf> {
    let mut missing = Vec::new();
    let mut current = parent;
    while current != root && fs::symlink_metadata(current).is_err() {
        missing.push(current.to_path_buf());
        let Some(next) = current.parent() else {
            break;
        };
        current = next;
    }
    missing.reverse();
    missing
}

pub(super) fn validate_manifest_relative_path(relative_path: &str) -> Result<PathBuf> {
    if relative_path.trim().is_empty() {
        bail!("artifact manifest copied_relative_paths entries must not be empty");
    }
    if relative_path.contains('\0') {
        bail!("artifact manifest path '{relative_path}' must not contain null bytes");
    }
    let path = PathBuf::from(relative_path);
    if path.is_absolute() {
        bail!("artifact manifest path '{relative_path}' must be relative");
    }
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::Normal(part) => normalized.push(part),
            std::path::Component::CurDir
            | std::path::Component::ParentDir
            | std::path::Component::RootDir
            | std::path::Component::Prefix(_) => {
                bail!("artifact manifest path '{relative_path}' must stay within the payload root")
            }
        }
    }
    if normalized.as_os_str().is_empty() {
        bail!("artifact manifest copied_relative_paths entries must not be empty");
    }
    Ok(normalized)
}

pub(super) fn validate_payload_source(payload_dir: &Path, source: &Path) -> Result<()> {
    let payload_root = payload_dir
        .canonicalize()
        .context(format!("failed to canonicalize {}", payload_dir.display()))?;
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    let path_to_check = if metadata.file_type().is_symlink() {
        source.parent().unwrap_or(payload_dir)
    } else {
        source
    };
    let canonical = path_to_check.canonicalize().context(format!(
        "failed to canonicalize {}",
        path_to_check.display()
    ))?;
    if !canonical.starts_with(&payload_root) {
        bail!(
            "artifact manifest path '{}' escapes payload root {}",
            source.display(),
            payload_dir.display()
        );
    }
    Ok(())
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

fn collect_bundle_metadata(
    bundle_root: &Path,
    copied_relative_paths: &[PathBuf],
) -> Result<Vec<ArtifactEntryMetadata>> {
    let mut files = Vec::new();
    for relative in copied_relative_paths {
        let path = bundle_root.join(relative);
        if !path.exists() && fs::symlink_metadata(&path).is_err() {
            continue;
        }
        collect_path_metadata(bundle_root, &path, &mut files)?;
    }
    files.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(files)
}

fn collect_path_metadata(
    bundle_root: &Path,
    path: &Path,
    files: &mut Vec<ArtifactEntryMetadata>,
) -> Result<()> {
    let metadata = fs::symlink_metadata(path)
        .context(format!("failed to read metadata for {}", path.display()))?;
    let relative_path = path
        .strip_prefix(bundle_root)
        .unwrap_or(path)
        .to_string_lossy()
        .to_string();

    if metadata.file_type().is_symlink() {
        let target =
            fs::read_link(path).context(format!("failed to read link {}", path.display()))?;
        files.push(ArtifactEntryMetadata {
            relative_path,
            entry_type: "symlink".to_string(),
            size_bytes: None,
            sha256: None,
            link_target: Some(target.to_string_lossy().to_string()),
        });
        return Ok(());
    }

    if metadata.is_dir() {
        files.push(ArtifactEntryMetadata {
            relative_path,
            entry_type: "directory".to_string(),
            size_bytes: None,
            sha256: None,
            link_target: None,
        });
        let mut entries = fs::read_dir(path)
            .context(format!("failed to read {}", path.display()))?
            .collect::<io::Result<Vec<_>>>()
            .context(format!("failed to read {}", path.display()))?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            collect_path_metadata(bundle_root, &entry.path(), files)?;
        }
        return Ok(());
    }

    files.push(ArtifactEntryMetadata {
        relative_path,
        entry_type: "file".to_string(),
        size_bytes: Some(metadata.len()),
        sha256: Some(sha256_file(path)?),
        link_target: None,
    });
    Ok(())
}

fn write_bundle_tarball(
    tarball_path: &Path,
    bundle_root: &Path,
    copied_relative_paths: &[PathBuf],
) -> Result<()> {
    if let Some(parent) = tarball_path.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    let file = File::create(tarball_path)
        .context(format!("failed to create {}", tarball_path.display()))?;
    let encoder = GzEncoder::new(file, Compression::default());
    let mut builder = Builder::new(encoder);
    builder.follow_symlinks(false);
    for relative in copied_relative_paths {
        let source = bundle_root.join(relative);
        if !source.exists() && fs::symlink_metadata(&source).is_err() {
            continue;
        }
        append_path_to_tar(&mut builder, &source, relative)?;
    }
    builder
        .finish()
        .context(format!("failed to finalize {}", tarball_path.display()))?;
    let encoder = builder
        .into_inner()
        .context(format!("failed to finalize {}", tarball_path.display()))?;
    encoder
        .finish()
        .context(format!("failed to finalize {}", tarball_path.display()))?;
    Ok(())
}

fn append_path_to_tar<W: Write>(
    builder: &mut Builder<W>,
    source: &Path,
    relative: &Path,
) -> Result<()> {
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    if metadata.is_dir() {
        if !relative.as_os_str().is_empty() {
            builder
                .append_dir(relative, source)
                .context(format!("failed to append {} to tarball", source.display()))?;
        }
        let mut entries = fs::read_dir(source)
            .context(format!("failed to read {}", source.display()))?
            .collect::<io::Result<Vec<_>>>()
            .context(format!("failed to read {}", source.display()))?;
        entries.sort_by_key(|entry| entry.file_name());
        for entry in entries {
            append_path_to_tar(builder, &entry.path(), &relative.join(entry.file_name()))?;
        }
        return Ok(());
    }

    builder
        .append_path_with_name(source, relative)
        .context(format!("failed to append {} to tarball", source.display()))?;
    Ok(())
}

#[cfg(test)]
pub(crate) fn copy_path_recursive(source: &Path, destination: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    if metadata.file_type().is_symlink() {
        return copy_symlink(source, destination);
    }

    if metadata.is_dir() {
        fs::create_dir_all(destination)
            .context(format!("failed to create {}", destination.display()))?;
        for entry in fs::read_dir(source).context(format!("failed to read {}", source.display()))? {
            let entry = entry?;
            copy_path_recursive(&entry.path(), &destination.join(entry.file_name()))?;
        }
        return Ok(());
    }

    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    fs::copy(source, destination).context(format!(
        "failed to copy {} to {}",
        source.display(),
        destination.display()
    ))?;
    Ok(())
}

pub(super) fn copy_path_recursive_within(
    source: &Path,
    destination: &Path,
    destination_root: &Path,
) -> Result<()> {
    prepare_destination_parent(destination_root, destination)?;
    let metadata = fs::symlink_metadata(source)
        .context(format!("failed to read metadata for {}", source.display()))?;
    if metadata.file_type().is_symlink() {
        remove_existing_destination(destination)?;
        return copy_symlink(source, destination);
    }

    if metadata.is_dir() {
        remove_existing_file_or_symlink(destination)?;
        fs::create_dir_all(destination)
            .context(format!("failed to create {}", destination.display()))?;
        for entry in fs::read_dir(source).context(format!("failed to read {}", source.display()))? {
            let entry = entry?;
            copy_path_recursive_within(
                &entry.path(),
                &destination.join(entry.file_name()),
                destination_root,
            )?;
        }
        return Ok(());
    }

    remove_existing_destination(destination)?;
    fs::copy(source, destination).context(format!(
        "failed to copy {} to {}",
        source.display(),
        destination.display()
    ))?;
    Ok(())
}

fn preserve_existing_dir_permissions(existing_dest: &Path, staged_dest: &Path) -> Result<()> {
    let Ok(existing_meta) = fs::symlink_metadata(existing_dest) else {
        return Ok(());
    };
    let Ok(staged_meta) = fs::symlink_metadata(staged_dest) else {
        return Ok(());
    };
    if !existing_meta.is_dir() || !staged_meta.is_dir() {
        return Ok(());
    }
    fs::set_permissions(staged_dest, existing_meta.permissions()).with_context(|| {
        format!(
            "failed to preserve directory permissions on {}",
            staged_dest.display()
        )
    })?;
    for entry in fs::read_dir(staged_dest)
        .with_context(|| format!("failed to read {}", staged_dest.display()))?
    {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            preserve_existing_dir_permissions(
                &existing_dest.join(entry.file_name()),
                &entry.path(),
            )?;
        }
    }
    Ok(())
}

fn verify_compute_node_digests(
    manifest_digests: &BTreeMap<String, Option<String>>,
    declared_bundle_roots: &[PathBuf],
    files: &[ArtifactEntryMetadata],
    bundle_name: &str,
) -> Result<()> {
    if manifest_digests.is_empty() {
        return Ok(());
    }
    let mut exported_regular_files = BTreeMap::new();
    for entry in files {
        if entry.entry_type == "file"
            && let Some(actual_sha) = entry.sha256.as_deref()
        {
            exported_regular_files.insert(entry.relative_path.as_str(), actual_sha);
            match manifest_digests.get(&entry.relative_path) {
                Some(Some(expected_sha)) => {
                    if !expected_sha.eq_ignore_ascii_case(actual_sha) {
                        bail!(
                            "compute-node artifact digest mismatch for bundle '{bundle_name}' file '{}': teardown recorded {expected_sha}, export computed {actual_sha}",
                            entry.relative_path
                        );
                    }
                }
                Some(None) => {
                    // Explicitly recorded with null digest (e.g., digest budget exceeded).
                }
                None => {
                    bail!(
                        "compute-node artifact digest verification failed for bundle '{bundle_name}': unexpected file '{}' present in payload was not recorded at teardown",
                        entry.relative_path
                    );
                }
            }
        }
    }
    for (relative_path, expected) in manifest_digests {
        let Some(_expected_sha) = expected.as_deref() else {
            continue;
        };
        let rel_path = Path::new(relative_path);
        let in_bundle = declared_bundle_roots
            .iter()
            .any(|target| rel_path == target || rel_path.starts_with(target));
        if in_bundle && !exported_regular_files.contains_key(relative_path.as_str()) {
            bail!(
                "compute-node artifact digest verification failed for bundle '{bundle_name}': expected file '{relative_path}' recorded at teardown is missing from exported payload"
            );
        }
    }
    Ok(())
}

fn write_bundle_checksums(
    checksum_path: &Path,
    bundle_name: &str,
    files: &[ArtifactEntryMetadata],
    tarball_sha256: Option<&str>,
    provenance_sha256: &str,
) -> Result<()> {
    if let Some(parent) = checksum_path.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    let prefix = if bundle_name == "default" {
        String::new()
    } else {
        format!("bundles/{bundle_name}/")
    };
    let mut entries = BTreeMap::new();
    for entry in files {
        if entry.entry_type != "file" {
            continue;
        }
        let Some(sha256) = entry.sha256.as_deref() else {
            continue;
        };
        if entry.relative_path.contains(['\n', '\r']) {
            bail!(
                "artifact path '{}' contains a newline and cannot be recorded in a .sha256 checksum file",
                entry.relative_path
            );
        }
        let normalized_rel = entry.relative_path.replace('\\', "/");
        entries.insert(format!("{prefix}{normalized_rel}"), sha256.to_string());
    }
    let provenance_rel = format!("_hpc-compose/bundles/{bundle_name}.json");
    if provenance_rel.contains(['\n', '\r']) {
        bail!(
            "artifact provenance path '{provenance_rel}' contains a newline and cannot be recorded in a .sha256 checksum file"
        );
    }
    entries.insert(provenance_rel, provenance_sha256.to_string());
    if let Some(tarball_sha) = tarball_sha256 {
        let tarball_rel = format!("{bundle_name}.tar.gz");
        if tarball_rel.contains(['\n', '\r']) {
            bail!(
                "artifact tarball path '{tarball_rel}' contains a newline and cannot be recorded in a .sha256 checksum file"
            );
        }
        entries.insert(tarball_rel, tarball_sha.to_string());
    }
    let mut contents = String::new();
    for (rel, sha256) in entries {
        contents.push_str(&format!("{sha256}  {rel}\n"));
    }
    fs::write(checksum_path, contents)
        .context(format!("failed to write {}", checksum_path.display()))?;
    Ok(())
}

fn prepare_destination_parent(destination_root: &Path, destination: &Path) -> Result<()> {
    validate_destination_parent(destination_root, destination)?;
    let parent = destination.parent().context(format!(
        "destination {} has no parent",
        destination.display()
    ))?;
    fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    let canonical_root = fs::canonicalize(destination_root).context(format!(
        "failed to canonicalize {}",
        destination_root.display()
    ))?;
    let canonical_parent =
        fs::canonicalize(parent).context(format!("failed to canonicalize {}", parent.display()))?;
    if !canonical_parent.starts_with(canonical_root) {
        bail!(
            "artifact export destination parent {} resolves outside {}",
            parent.display(),
            destination_root.display()
        );
    }
    Ok(())
}

fn validate_destination_parent(destination_root: &Path, destination: &Path) -> Result<()> {
    if !destination.starts_with(destination_root) {
        bail!(
            "artifact export destination {} must stay within {}",
            destination.display(),
            destination_root.display()
        );
    }
    let parent = destination.parent().context(format!(
        "destination {} has no parent",
        destination.display()
    ))?;
    let canonical_root = fs::canonicalize(destination_root).context(format!(
        "failed to canonicalize {}",
        destination_root.display()
    ))?;
    let nearest_existing = nearest_existing_ancestor(parent)?;
    let canonical_existing = fs::canonicalize(&nearest_existing).context(format!(
        "failed to canonicalize {}",
        nearest_existing.display()
    ))?;
    if !canonical_existing.starts_with(&canonical_root) {
        bail!(
            "artifact export destination parent {} resolves outside {}",
            nearest_existing.display(),
            destination_root.display()
        );
    }
    Ok(())
}

fn nearest_existing_ancestor(path: &Path) -> Result<PathBuf> {
    let mut current = path;
    loop {
        if fs::symlink_metadata(current).is_ok() {
            return Ok(current.to_path_buf());
        }
        current = current
            .parent()
            .context(format!("no existing ancestor for {}", path.display()))?;
    }
}

fn remove_existing_file_or_symlink(path: &Path) -> Result<()> {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return Ok(());
    };
    if metadata.file_type().is_symlink() || metadata.is_file() {
        fs::remove_file(path).context(format!("failed to remove {}", path.display()))?;
    }
    Ok(())
}

pub(crate) fn remove_existing_destination(path: &Path) -> Result<()> {
    let Ok(metadata) = fs::symlink_metadata(path) else {
        return Ok(());
    };
    if metadata.file_type().is_symlink() || metadata.is_file() {
        fs::remove_file(path).context(format!("failed to remove {}", path.display()))?;
    } else if metadata.is_dir() {
        fs::remove_dir_all(path).context(format!("failed to remove {}", path.display()))?;
    }
    Ok(())
}

#[cfg(unix)]
fn copy_symlink(source: &Path, destination: &Path) -> Result<()> {
    let target =
        fs::read_link(source).context(format!("failed to read link {}", source.display()))?;
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    }
    remove_existing_destination(destination)?;
    std::os::unix::fs::symlink(&target, destination).context(format!(
        "failed to recreate symlink {} -> {}",
        destination.display(),
        target.display()
    ))?;
    Ok(())
}

#[cfg(not(unix))]
fn copy_symlink(source: &Path, _destination: &Path) -> Result<()> {
    bail!(
        "exporting symlinks is not supported on this platform: {}",
        source.display()
    );
}

/// Walks `root` recursively (without following symlinks) and returns
/// `(non_directory_entries, total_bytes)`. Missing or unreadable directories
/// yield `(0, 0)`.
#[must_use]
pub(crate) fn count_directory_files_and_bytes(root: &Path) -> (usize, u64) {
    let mut files = 0usize;
    let mut bytes = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.file_type().is_dir() {
                stack.push(path);
            } else {
                files += 1;
                bytes = bytes.saturating_add(meta.len());
            }
        }
    }
    (files, bytes)
}

/// Ensures `export_dir` contains published bundle provenance belonging strictly
/// to `expected_job_id` before suggesting an exported-artifacts transfer.
pub(crate) fn verify_exported_provenance_for_job(
    export_dir: &Path,
    expected_job_id: &str,
) -> Result<()> {
    let bundles_dir = export_dir.join("_hpc-compose").join("bundles");
    let entries = match fs::read_dir(&bundles_dir) {
        Ok(entries) => entries,
        Err(_) => {
            bail!(
                "exported artifact directory {} has not been populated yet for job {}; run `hpc-compose artifacts --job-id {}` first (or omit --exported to pull the raw payload)",
                export_dir.display(),
                expected_job_id,
                expected_job_id
            );
        }
    };
    let mut found_matching = false;
    let mut found_other_jobs: std::collections::BTreeSet<String> =
        std::collections::BTreeSet::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
            continue;
        }
        let Ok(raw) = fs::read_to_string(&path) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw) else {
            continue;
        };
        if let Some(job_id) = val.get("job_id").and_then(|v| v.as_str()) {
            if job_id == expected_job_id {
                found_matching = true;
            } else {
                found_other_jobs.insert(job_id.to_string());
            }
        }
    }
    if found_matching && !found_other_jobs.is_empty() {
        let others = found_other_jobs.into_iter().collect::<Vec<_>>().join(", ");
        bail!(
            "exported artifact directory {} contains mixed provenance from other job(s) ({others}) alongside job {expected_job_id}; use a per-job export_dir (e.g. results/${{SLURM_JOB_ID}}) or re-export cleanly",
            export_dir.display()
        );
    }
    if !found_matching {
        if !found_other_jobs.is_empty() {
            let others = found_other_jobs.into_iter().collect::<Vec<_>>().join(", ");
            bail!(
                "exported artifact directory {} currently holds exports from job(s) {others}, not job {expected_job_id}; run `hpc-compose artifacts --job-id {expected_job_id}` first (or omit --exported to pull the raw payload)",
                export_dir.display()
            );
        }
        bail!(
            "exported artifact directory {} has not been populated yet for job {}; run `hpc-compose artifacts --job-id {}` first (or omit --exported to pull the raw payload)",
            export_dir.display(),
            expected_job_id,
            expected_job_id
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::SUBMISSION_SCHEMA_VERSION;
    use super::super::model::{SubmissionBackend, SubmissionKind};
    use super::super::record::write_submission_record;
    use super::*;

    fn artifact_manifest(job_id: &str) -> ArtifactManifest {
        ArtifactManifest {
            schema_version: ARTIFACT_MANIFEST_SCHEMA_VERSION,
            job_id: job_id.to_string(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: Some(2),
            is_resume: Some(true),
            resume_dir: Some(PathBuf::from("/shared/resume")),
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: Vec::new(),
            warnings: Vec::new(),
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::new(),
        }
    }

    fn artifact_record(tmpdir: &Path, job_id: &str) -> SubmissionRecord {
        let compose = tmpdir.join("compose.yaml");
        fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("compose");
        let record = SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 1,
            compose_file: compose,
            overlay_files: Vec::new(),
            submit_dir: tmpdir.to_path_buf(),
            script_path: tmpdir.join("job.sbatch"),
            cache_dir: tmpdir.join("cache"),
            runtime_root: None,
            batch_log: tmpdir.join(format!("slurm-{job_id}.out")),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: Some("./results/${SLURM_JOB_ID}".into()),
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };
        write_submission_record(&record).expect("write record");
        record
    }

    fn write_artifact_manifest(record: &SubmissionRecord, manifest: &ArtifactManifest) {
        let path = artifact_manifest_path_for_record(record);
        fs::create_dir_all(path.parent().expect("manifest parent")).expect("manifest dir");
        fs::write(
            path,
            serde_json::to_vec_pretty(manifest).expect("manifest json"),
        )
        .expect("write manifest");
    }

    fn snapshot_tree(root: &Path) -> BTreeMap<String, Vec<u8>> {
        fn visit(root: &Path, path: &Path, snapshot: &mut BTreeMap<String, Vec<u8>>) {
            let mut entries = fs::read_dir(path)
                .expect("read snapshot directory")
                .collect::<io::Result<Vec<_>>>()
                .expect("snapshot entries");
            entries.sort_by_key(|entry| entry.file_name());
            for entry in entries {
                let path = entry.path();
                let relative = path
                    .strip_prefix(root)
                    .expect("snapshot relative path")
                    .to_string_lossy()
                    .to_string();
                let metadata = fs::symlink_metadata(&path).expect("snapshot metadata");
                if metadata.is_dir() {
                    snapshot.insert(format!("dir:{relative}"), Vec::new());
                    visit(root, &path, snapshot);
                } else if metadata.file_type().is_symlink() {
                    snapshot.insert(
                        format!("link:{relative}"),
                        fs::read_link(&path)
                            .expect("snapshot symlink")
                            .to_string_lossy()
                            .as_bytes()
                            .to_vec(),
                    );
                } else {
                    snapshot.insert(format!("file:{relative}"), fs::read(&path).expect("file"));
                }
            }
        }

        let mut snapshot = BTreeMap::new();
        visit(root, root, &mut snapshot);
        snapshot
    }

    fn assert_no_transaction_debris(root: &Path) {
        let debris = snapshot_tree(root)
            .into_keys()
            .filter(|path| path.contains(".hpc-compose-export-transaction-"))
            .collect::<Vec<_>>();
        assert!(debris.is_empty(), "transaction debris remains: {debris:?}");
    }

    #[test]
    fn normalized_bundles_preserves_empty_and_legacy_top_level_fields() {
        let empty = artifact_manifest("12345");
        assert!(empty.normalized_bundles().is_empty());

        let mut legacy = artifact_manifest("12345");
        legacy.declared_source_patterns = vec!["/hpc-compose/job/metrics/**".into()];
        legacy.matched_source_paths = vec!["/hpc-compose/job/metrics/meta.json".into()];
        legacy.copied_relative_paths = vec!["metrics/meta.json".into()];
        legacy.warnings = vec!["legacy warning".into()];

        let bundles = legacy.normalized_bundles();
        let default = bundles.get("default").expect("default bundle");
        assert_eq!(
            default.declared_source_patterns,
            vec!["/hpc-compose/job/metrics/**".to_string()]
        );
        assert_eq!(
            default.matched_source_paths,
            vec!["/hpc-compose/job/metrics/meta.json".to_string()]
        );
        assert_eq!(
            default.copied_relative_paths,
            vec!["metrics/meta.json".to_string()]
        );
        assert_eq!(default.warnings, vec!["legacy warning".to_string()]);
    }

    #[test]
    fn export_artifacts_rejects_newer_manifest_schema() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let mut manifest = artifact_manifest("12345");
        manifest.schema_version = ARTIFACT_MANIFEST_SCHEMA_VERSION + 1;
        write_artifact_manifest(&record, &manifest);

        let err = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("newer manifest schema");
        assert!(
            err.to_string()
                .contains("newer than this hpc-compose build supports")
        );
    }

    #[test]
    fn export_artifacts_dedupes_selected_bundle_and_reports_missing_payloads() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(payload_dir.join("logs")).expect("logs dir");
        fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
        fs::write(payload_dir.join("logs/app.log"), "ready\n").expect("log");
        fs::write(payload_dir.join("metrics/meta.json"), "{}\n").expect("metrics");

        let mut log_paths = vec!["logs/app.log".to_string(), "logs/missing.log".to_string()];
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink("app.log", payload_dir.join("logs/latest"))
                .expect("symlink");
            log_paths.push("logs/latest".to_string());
        }

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([
            (
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                    matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
                    copied_relative_paths: vec!["metrics/meta.json".into()],
                    warnings: Vec::new(),
                },
            ),
            (
                "logs".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
                    matched_source_paths: vec!["/hpc-compose/job/logs/app.log".into()],
                    copied_relative_paths: log_paths,
                    warnings: vec!["preexisting bundle warning".into()],
                },
            ),
        ]);
        write_artifact_manifest(&record, &manifest);

        let report = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions {
                selected_bundles: vec!["logs".into(), "logs".into()],
                tarball: true,
            },
        )
        .expect("export");

        assert_eq!(report.selected_bundles, vec!["logs".to_string()]);
        assert_eq!(report.bundles.len(), 1);
        assert!(report.export_dir.join("bundles/logs/logs/app.log").exists());
        assert!(!report.export_dir.join("metrics/meta.json").exists());
        assert!(report.tarball_paths[0].exists());
        assert!(
            report
                .warnings
                .iter()
                .any(|warning| warning.contains("collected payload path"))
        );
        assert!(
            report.bundles[0]
                .warnings
                .iter()
                .any(|warning| warning.contains("preexisting bundle warning"))
        );

        let provenance: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(&report.bundles[0].provenance_path).expect("provenance"),
        )
        .expect("provenance json");
        assert_eq!(provenance["bundle"], serde_json::json!("logs"));
        assert_eq!(provenance["attempt"], serde_json::json!(2));
        assert_eq!(provenance["is_resume"], serde_json::json!(true));

        #[cfg(unix)]
        assert!(report.bundles[0].files.iter().any(|entry| {
            entry.relative_path == "logs/latest"
                && entry.entry_type == "symlink"
                && entry.link_target.as_deref() == Some("app.log")
        }));
    }

    #[test]
    fn export_artifacts_failures_restore_previous_complete_export() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(payload_dir.join("metrics")).expect("metrics payload");
        fs::create_dir_all(payload_dir.join("logs")).expect("logs payload");
        fs::write(payload_dir.join("metrics/meta.json"), b"old metrics\n").expect("metrics");
        fs::write(payload_dir.join("logs/app.log"), b"old log\n").expect("log");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([
            (
                "default".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: Vec::new(),
                    matched_source_paths: Vec::new(),
                    copied_relative_paths: vec!["metrics/meta.json".into()],
                    warnings: Vec::new(),
                },
            ),
            (
                "logs".into(),
                ArtifactBundleManifest {
                    declared_source_patterns: Vec::new(),
                    matched_source_paths: Vec::new(),
                    copied_relative_paths: vec!["logs/app.log".into()],
                    warnings: Vec::new(),
                },
            ),
        ]);
        write_artifact_manifest(&record, &manifest);

        let export_dir = resolve_export_dir(
            &record.compose_file,
            record.artifact_export_dir.as_deref().expect("export dir"),
            &record.job_id,
        );
        fs::create_dir_all(&export_dir).expect("export dir");
        fs::write(export_dir.join("unrelated.txt"), b"leave me alone\n").expect("unrelated");
        let options = ArtifactExportOptions {
            selected_bundles: Vec::new(),
            tarball: true,
        };
        export_artifacts(&record.compose_file, Some("12345"), &options)
            .expect("initial complete export");
        let previous = snapshot_tree(&export_dir);

        fs::write(payload_dir.join("metrics/meta.json"), b"new metrics\n").expect("metrics");
        fs::write(payload_dir.join("metrics/new.json"), b"brand new\n").expect("new metrics");
        fs::write(payload_dir.join("logs/app.log"), b"new log\n").expect("log");
        manifest
            .bundles
            .get_mut("default")
            .expect("default bundle")
            .copied_relative_paths
            .push("metrics/new.json".into());
        write_artifact_manifest(&record, &manifest);

        let staging_error =
            export_artifacts_with_staging_failure(&record.compose_file, Some("12345"), &options, 1)
                .expect_err("staging failure must propagate");
        assert!(format!("{staging_error:#}").contains("injected artifact export staging failure"));
        assert_eq!(
            snapshot_tree(&export_dir),
            previous,
            "staging failure changed the previous export"
        );
        assert_no_transaction_debris(&export_dir);

        // Nine targets are published: two default payloads, two tarballs, two
        // checksum sidecars, two provenance files, and one named-bundle payload.
        // Exercise rollback at the start, after publishing the new path, and near the end.
        for fail_after in [0, 2, 4, 6, 8] {
            let error = export_artifacts_with_commit_failure(
                &record.compose_file,
                Some("12345"),
                &options,
                fail_after,
            )
            .expect_err("commit failure must propagate");
            assert!(format!("{error:#}").contains("injected artifact export commit failure"));
            assert_eq!(
                snapshot_tree(&export_dir),
                previous,
                "failed commit after {fail_after} publishes changed the previous export"
            );
            assert_no_transaction_debris(&export_dir);
        }
    }

    #[test]
    fn export_artifacts_rejects_manifest_bundle_name_path_traversal() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(&payload_dir).expect("payload dir");
        fs::write(payload_dir.join("data.txt"), b"payload").expect("payload");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "../../outside".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec!["data.txt".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let error = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("bundle traversal must be rejected");
        assert!(error.to_string().contains("bundle name must match"));
        assert!(!tmpdir.path().join("outside").exists());
    }

    #[test]
    fn export_artifacts_rejects_payload_target_overlapping_lock_file() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(&payload_dir).expect("payload dir");
        fs::write(payload_dir.join(".hpc-compose-export.lock"), b"payload").expect("payload");
        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec![".hpc-compose-export.lock".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let error = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("lock target must be reserved");
        assert!(
            error
                .to_string()
                .contains("reserved for export serialization")
        );
    }

    #[cfg(unix)]
    #[test]
    fn artifact_export_lock_serializes_exporters_and_retains_its_inode() {
        use std::os::unix::fs::MetadataExt;
        use std::sync::mpsc;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(&payload_dir).expect("payload dir");
        fs::write(payload_dir.join("data.txt"), b"payload").expect("payload");
        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec!["data.txt".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let export_dir = resolve_export_dir(
            &record.compose_file,
            record.artifact_export_dir.as_deref().expect("export dir"),
            &record.job_id,
        );
        fs::create_dir_all(&export_dir).expect("export dir");
        let lock_path = artifact_export_lock_path(&export_dir);
        let first = crate::secure_io::acquire_flock_strict(
            &lock_path,
            crate::secure_io::LockKind::Exclusive,
            Duration::from_secs(1),
        )
        .expect("first lock");
        let inode = fs::metadata(&lock_path).expect("lock metadata").ino();

        let compose_file = record.compose_file.clone();
        let (sender, receiver) = mpsc::channel();
        let exporter = std::thread::spawn(move || {
            sender
                .send(export_artifacts(
                    &compose_file,
                    Some("12345"),
                    &ArtifactExportOptions::default(),
                ))
                .expect("send export result");
        });
        assert!(
            receiver.recv_timeout(Duration::from_millis(100)).is_err(),
            "second exporter must wait while the stable lock is held"
        );
        drop(first);

        receiver
            .recv_timeout(Duration::from_secs(5))
            .expect("export result after unlock")
            .expect("serialized export");
        exporter.join().expect("export thread");
        assert_eq!(
            fs::metadata(&lock_path).expect("lock metadata").ino(),
            inode,
            "exporters must reuse the same lock inode"
        );
        assert!(lock_path.exists(), "lock file must be retained");
    }

    #[test]
    fn export_artifacts_rejects_manifest_paths_that_escape_payload_root() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(&payload_dir).expect("payload dir");
        fs::write(tmpdir.path().join("outside.txt"), "outside").expect("outside");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec!["../outside.txt".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let err = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("manifest path traversal");
        assert!(
            err.to_string()
                .contains("must stay within the payload root")
        );
    }

    #[cfg(unix)]
    #[test]
    fn export_artifacts_rejects_destination_parent_symlink_escape() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(payload_dir.join("logs")).expect("payload logs");
        fs::write(payload_dir.join("logs/app.log"), "inside").expect("payload log");

        let outside = tmpdir.path().join("outside");
        fs::create_dir_all(&outside).expect("outside");
        let export_logs = tmpdir.path().join("results/12345/logs");
        fs::create_dir_all(export_logs.parent().expect("export parent")).expect("export parent");
        std::os::unix::fs::symlink(&outside, &export_logs).expect("destination symlink");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec!["logs/app.log".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let err = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("destination symlink escape");
        assert!(format!("{err:#}").contains("resolves outside"));
        assert!(!outside.join("app.log").exists());
    }

    #[test]
    fn resolve_selected_bundles_deduplicates_requested_names() {
        let bundles = BTreeMap::from([(
            "logs".to_string(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
                matched_source_paths: vec!["/hpc-compose/job/logs/app.log".into()],
                copied_relative_paths: vec!["logs/app.log".into()],
                warnings: Vec::new(),
            },
        )]);
        let selected = resolve_selected_bundles(
            &bundles,
            &["logs".to_string(), "logs".to_string(), "logs".to_string()],
        )
        .expect("select deduped");
        assert_eq!(selected, vec!["logs"]);
    }

    #[test]
    fn resolve_export_dir_handles_absolute_and_relative() {
        let compose = Path::new("/project/compose.yaml");
        assert_eq!(
            resolve_export_dir(compose, "/shared/results/${SLURM_JOB_ID}", "42"),
            PathBuf::from("/shared/results/42")
        );
        assert_eq!(
            resolve_export_dir(compose, "./results", "42"),
            PathBuf::from("/project/results")
        );
    }

    #[test]
    fn resolve_export_dir_replaces_job_id_placeholder() {
        let compose = Path::new("/project/compose.yaml");
        let result = resolve_export_dir(compose, "/out/${SLURM_JOB_ID}/artifacts", "123");
        assert_eq!(result, PathBuf::from("/out/123/artifacts"));
    }

    #[test]
    fn bundle_export_dir_defaults_to_root_for_default_bundle() {
        assert_eq!(
            bundle_export_dir(Path::new("/export"), "default"),
            PathBuf::from("/export")
        );
        assert_eq!(
            bundle_export_dir(Path::new("/export"), "checkpoints"),
            PathBuf::from("/export/bundles/checkpoints")
        );
    }

    #[test]
    fn resolve_selected_bundles_returns_all_when_empty() {
        let bundles = BTreeMap::from([
            (
                "default".to_string(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/a".into()],
                    matched_source_paths: vec!["/a".into()],
                    copied_relative_paths: vec!["a".into()],
                    warnings: Vec::new(),
                },
            ),
            (
                "logs".to_string(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/b".into()],
                    matched_source_paths: vec!["/b".into()],
                    copied_relative_paths: vec!["b".into()],
                    warnings: Vec::new(),
                },
            ),
        ]);
        let selected = resolve_selected_bundles(&bundles, &[]).expect("select all");
        assert_eq!(selected, vec!["default", "logs"]);
    }

    #[test]
    fn resolve_selected_bundles_filters_to_requested() {
        let bundles = BTreeMap::from([
            (
                "default".to_string(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/a".into()],
                    matched_source_paths: vec!["/a".into()],
                    copied_relative_paths: vec!["a".into()],
                    warnings: Vec::new(),
                },
            ),
            (
                "logs".to_string(),
                ArtifactBundleManifest {
                    declared_source_patterns: vec!["/b".into()],
                    matched_source_paths: vec!["/b".into()],
                    copied_relative_paths: vec!["b".into()],
                    warnings: Vec::new(),
                },
            ),
        ]);
        let selected = resolve_selected_bundles(&bundles, &["logs".to_string()]).expect("select");
        assert_eq!(selected, vec!["logs"]);
    }

    #[test]
    fn resolve_selected_bundles_rejects_unknown_bundle() {
        let bundles = BTreeMap::new();
        let err = resolve_selected_bundles(&bundles, &["missing".to_string()])
            .expect_err("unknown bundle");
        assert_eq!(err.to_string(), "artifact bundle 'missing' not found");
    }

    #[test]
    fn copy_path_recursive_copies_files_and_directories() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let src_dir = tmpdir.path().join("src");
        fs::create_dir_all(src_dir.join("sub")).expect("sub");
        fs::write(src_dir.join("a.txt"), "hello").expect("a");
        fs::write(src_dir.join("sub/b.txt"), "world").expect("b");

        let dest = tmpdir.path().join("dest");
        copy_path_recursive(&src_dir, &dest).expect("copy");
        assert!(dest.join("a.txt").exists());
        assert!(dest.join("sub/b.txt").exists());
        assert_eq!(
            fs::read_to_string(dest.join("a.txt")).expect("read"),
            "hello"
        );
    }

    #[test]
    fn remove_existing_destination_handles_missing_path() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("does-not-exist");
        remove_existing_destination(&missing).expect("no error for missing");
    }

    #[test]
    fn remove_existing_destination_removes_file() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let file = tmpdir.path().join("file.txt");
        fs::write(&file, "x").expect("write");
        remove_existing_destination(&file).expect("remove");
        assert!(!file.exists());
    }

    #[test]
    fn remove_existing_destination_removes_directory() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let dir = tmpdir.path().join("subdir");
        fs::create_dir_all(&dir).expect("dir");
        fs::write(dir.join("inner.txt"), "x").expect("write");
        remove_existing_destination(&dir).expect("remove");
        assert!(!dir.exists());
    }

    #[test]
    fn collect_bundle_metadata_lists_files_and_directories() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        fs::write(tmpdir.path().join("a.txt"), "aaa").expect("a");
        fs::create_dir_all(tmpdir.path().join("sub")).expect("sub");
        fs::write(tmpdir.path().join("sub/b.txt"), "bbb").expect("b");

        let files = collect_bundle_metadata(tmpdir.path(), &["a.txt".into(), "sub".into()])
            .expect("collect");
        let paths: Vec<&str> = files.iter().map(|f| f.relative_path.as_str()).collect();
        assert!(paths.contains(&"a.txt"));
        assert!(paths.contains(&"sub"));
        assert!(paths.contains(&"sub/b.txt"));
        let file_entry = files
            .iter()
            .find(|f| f.relative_path == "a.txt")
            .expect("a.txt");
        assert_eq!(file_entry.entry_type, "file");
        assert!(file_entry.size_bytes.is_some());
        assert!(file_entry.sha256.is_some());
    }

    #[cfg(unix)]
    #[test]
    fn collect_bundle_metadata_records_symlinks_and_skips_missing_paths() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        fs::create_dir_all(tmpdir.path().join("logs")).expect("logs dir");
        fs::write(tmpdir.path().join("logs/app.log"), "ready\n").expect("log");
        std::os::unix::fs::symlink("app.log", tmpdir.path().join("logs/latest")).expect("symlink");

        let files = collect_bundle_metadata(
            tmpdir.path(),
            &[
                "logs/latest".into(),
                "logs/missing.log".into(),
                "logs/app.log".into(),
            ],
        )
        .expect("metadata");

        assert_eq!(files.len(), 2);
        let symlink = files
            .iter()
            .find(|entry| entry.relative_path == "logs/latest")
            .expect("symlink entry");
        assert_eq!(symlink.entry_type, "symlink");
        assert_eq!(symlink.link_target.as_deref(), Some("app.log"));
        assert!(symlink.sha256.is_none());

        let file = files
            .iter()
            .find(|entry| entry.relative_path == "logs/app.log")
            .expect("file entry");
        assert_eq!(file.entry_type, "file");
        assert_eq!(file.size_bytes, Some(6));
        assert!(file.sha256.is_some());
    }

    #[test]
    fn export_artifacts_does_not_bleed_stale_files_and_emits_sha256_sidecar() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
        fs::write(payload_dir.join("metrics/stale.json"), b"old stale\n").expect("stale");
        fs::write(payload_dir.join("metrics/keep.json"), b"v1\n").expect("keep v1");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                matched_source_paths: vec!["/hpc-compose/job/metrics".into()],
                copied_relative_paths: vec!["metrics".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let export_dir = resolve_export_dir(
            &record.compose_file,
            record.artifact_export_dir.as_deref().expect("export dir"),
            &record.job_id,
        );
        fs::create_dir_all(&export_dir).expect("export dir");
        fs::write(export_dir.join("unrelated.txt"), b"preserve me\n").expect("unrelated");

        let options = ArtifactExportOptions {
            selected_bundles: Vec::new(),
            tarball: true,
        };
        export_artifacts(&record.compose_file, Some("12345"), &options).expect("first export");
        assert!(export_dir.join("metrics/stale.json").exists());

        // Second run: stale.json is gone, keep.json updated, new.json added.
        fs::remove_file(payload_dir.join("metrics/stale.json")).expect("remove stale");
        fs::write(payload_dir.join("metrics/keep.json"), b"v2\n").expect("keep v2");
        fs::write(payload_dir.join("metrics/new.json"), b"fresh\n").expect("new");

        let report =
            export_artifacts(&record.compose_file, Some("12345"), &options).expect("second export");
        assert!(
            !export_dir.join("metrics/stale.json").exists(),
            "stale file from prior export must not bleed into re-exported directory"
        );
        assert_eq!(
            fs::read_to_string(export_dir.join("unrelated.txt")).expect("unrelated"),
            "preserve me\n"
        );
        assert_eq!(
            fs::read_to_string(export_dir.join("metrics/keep.json")).expect("keep v2"),
            "v2\n"
        );
        assert_eq!(
            fs::read_to_string(export_dir.join("metrics/new.json")).expect("new"),
            "fresh\n"
        );

        let bundle = &report.bundles[0];
        assert!(
            !bundle
                .files
                .iter()
                .any(|entry| entry.relative_path == "metrics/stale.json")
        );
        assert!(bundle.checksum_path.exists());
        let tarball_path = bundle.tarball_path.as_ref().expect("tarball path");
        let tarball_sha = bundle.tarball_sha256.as_deref().expect("tarball sha256");
        assert_eq!(tarball_sha, sha256_file(tarball_path).expect("tar sha"));

        // Verify .sha256 sidecar format and digests relative to export_dir.
        let sidecar = fs::read_to_string(&bundle.checksum_path).expect("read sidecar");
        let lines: Vec<&str> = sidecar.lines().collect();
        assert_eq!(lines.len(), 4);
        for line in lines {
            let (hex_sha, rel) = line.split_once("  ").expect("two-space sha256sum format");
            assert_eq!(
                hex_sha,
                sha256_file(&export_dir.join(rel)).expect("recompute sidecar target")
            );
        }
        assert!(sidecar.contains("  _hpc-compose/bundles/default.json\n"));
        assert!(sidecar.contains("  metrics/keep.json\n"));
        assert!(sidecar.contains("  metrics/new.json\n"));
        assert!(sidecar.contains(&format!("{tarball_sha}  default.tar.gz\n")));

        // Verify tarball does not contain stale.json.
        let tar_file = File::open(tarball_path).expect("open tarball");
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(tar_file));
        let archived_paths: Vec<String> = archive
            .entries()
            .expect("tar entries")
            .map(|e| {
                e.expect("entry")
                    .path()
                    .expect("path")
                    .to_string_lossy()
                    .into_owned()
            })
            .collect();
        assert!(!archived_paths.iter().any(|p| p.contains("stale.json")));
        assert!(archived_paths.iter().any(|p| p == "metrics/keep.json"));
        assert!(archived_paths.iter().any(|p| p == "metrics/new.json"));

        // Provenance carries checksum_path and tarball_sha256.
        let provenance: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&bundle.provenance_path).expect("provenance"))
                .expect("provenance json");
        assert_eq!(provenance["tarball_sha256"], serde_json::json!(tarball_sha));
        assert_eq!(
            provenance["checksum_path"],
            serde_json::json!(bundle.checksum_path)
        );
    }

    #[cfg(unix)]
    #[test]
    fn export_artifacts_preserves_symlinks_in_tarball_without_dereferencing() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(payload_dir.join("logs")).expect("logs dir");
        fs::write(payload_dir.join("logs/app.log"), b"ready\n").expect("log");
        std::os::unix::fs::symlink("app.log", payload_dir.join("logs/latest")).expect("symlink");
        std::os::unix::fs::symlink(
            "/nonexistent/outside-target",
            payload_dir.join("logs/dangling"),
        )
        .expect("dangling symlink");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "logs".into(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
                matched_source_paths: vec!["/hpc-compose/job/logs".into()],
                copied_relative_paths: vec!["logs".into()],
                warnings: Vec::new(),
            },
        )]);
        write_artifact_manifest(&record, &manifest);

        let report = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions {
                selected_bundles: Vec::new(),
                tarball: true,
            },
        )
        .expect("export");
        let bundle = &report.bundles[0];
        let tarball_path = bundle.tarball_path.as_ref().expect("tarball");

        let tar_file = File::open(tarball_path).expect("open tarball");
        let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(tar_file));
        let mut symlinks = BTreeMap::new();
        for entry in archive.entries().expect("entries") {
            let entry = entry.expect("entry");
            let path = entry.path().expect("path").to_string_lossy().into_owned();
            if entry.header().entry_type() == tar::EntryType::Symlink {
                let target = entry
                    .link_name()
                    .expect("link name")
                    .expect("some target")
                    .to_string_lossy()
                    .into_owned();
                symlinks.insert(path, target);
            }
        }
        assert_eq!(
            symlinks.get("logs/latest").map(String::as_str),
            Some("app.log")
        );
        assert_eq!(
            symlinks.get("logs/dangling").map(String::as_str),
            Some("/nonexistent/outside-target")
        );

        // Named bundle .sha256 sidecar uses bundles/<name>/ prefix and omits symlinks.
        let sidecar = fs::read_to_string(&bundle.checksum_path).expect("sidecar");
        assert!(sidecar.contains("  bundles/logs/logs/app.log\n"));
        assert!(sidecar.contains("  logs.tar.gz\n"));
        assert!(!sidecar.contains("latest"));
        assert!(!sidecar.contains("dangling"));
    }

    #[test]
    fn export_artifacts_verifies_compute_node_digests_and_rejects_corruption() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let record = artifact_record(tmpdir.path(), "12345");
        let payload_dir = artifact_payload_dir_for_record(&record);
        fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
        fs::write(payload_dir.join("metrics/a.json"), b"good-a\n").expect("a");
        fs::write(payload_dir.join("metrics/b.json"), b"good-b\n").expect("b");
        let sha_a = sha256_file(&payload_dir.join("metrics/a.json")).expect("sha a");

        let mut manifest = artifact_manifest("12345");
        manifest.bundles = BTreeMap::from([(
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                matched_source_paths: vec!["/hpc-compose/job/metrics".into()],
                copied_relative_paths: vec!["metrics".into()],
                warnings: Vec::new(),
            },
        )]);
        manifest.file_digests = BTreeMap::from([
            ("metrics/a.json".into(), Some(sha_a.clone())),
            ("metrics/b.json".into(), None), // null budget-skipped digest allowed
        ]);
        write_artifact_manifest(&record, &manifest);

        export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect("matching and null compute-node digests succeed");

        // Corrupt a.json in payload_dir -> export must fail loudly without publishing corruption.
        fs::write(payload_dir.join("metrics/a.json"), b"tampered-a\n").expect("tamper");
        let err = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("digest mismatch must fail");
        assert!(
            err.to_string()
                .contains("compute-node artifact digest mismatch")
        );
        let export_dir = resolve_export_dir(
            &record.compose_file,
            record.artifact_export_dir.as_deref().expect("export dir"),
            &record.job_id,
        );
        assert_eq!(
            fs::read_to_string(export_dir.join("metrics/a.json")).expect("unchanged export"),
            "good-a\n"
        );

        // Restore a.json, record digest for missing file metrics/ghost.json -> fail loudly.
        fs::write(payload_dir.join("metrics/a.json"), b"good-a\n").expect("restore");
        manifest
            .file_digests
            .insert("metrics/ghost.json".into(), Some(sha_a));
        write_artifact_manifest(&record, &manifest);
        let err = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("missing expected file must fail");
        assert!(err.to_string().contains("missing from exported payload"));

        // Remove ghost, inject an unexpected new file metrics/sneaky.json -> fail loudly.
        manifest.file_digests.remove("metrics/ghost.json");
        write_artifact_manifest(&record, &manifest);
        fs::write(payload_dir.join("metrics/sneaky.json"), b"injected\n").expect("sneaky");
        let err = export_artifacts(
            &record.compose_file,
            Some("12345"),
            &ArtifactExportOptions::default(),
        )
        .expect_err("unexpected injected file must fail");
        assert!(err.to_string().contains("not recorded at teardown"));
        fs::remove_file(payload_dir.join("metrics/sneaky.json")).expect("cleanup sneaky");

        // Tightening an existing destination directory to 0700 must be preserved across re-export.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let metrics_dest = export_dir.join("metrics");
            fs::set_permissions(&metrics_dest, fs::Permissions::from_mode(0o700))
                .expect("chmod 0700");
            export_artifacts(
                &record.compose_file,
                Some("12345"),
                &ArtifactExportOptions::default(),
            )
            .expect("re-export succeeds");
            let mode = fs::metadata(&metrics_dest)
                .expect("metrics dest meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(
                mode, 0o700,
                "re-export must preserve restrictive 0700 directory permissions"
            );
        }
    }

    #[test]
    fn verify_exported_artifacts_with_trust_covers_integrity_errors_and_signature_states() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let export_dir = tmp.path().join("export");
        fs::create_dir_all(&export_dir).expect("mkdir export");

        // 1. Missing _hpc-compose/bundles directory
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("missing metadata dir must fail");
        assert!(format!("{err:#}").contains("was not found"), "{err:#}");

        let bundles_dir = export_dir.join("_hpc-compose/bundles");
        fs::create_dir_all(&bundles_dir).expect("mkdir bundles");

        // 2. Empty bundles dir (no *.sha256)
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("empty bundles dir must fail");
        assert!(
            format!("{err:#}").contains("no exported artifact checksum manifests"),
            "{err:#}"
        );

        // Create a valid artifact file and compute its SHA-256
        let payload = export_dir.join("model.bin");
        fs::write(&payload, b"weights-v1").expect("write payload");
        let good_sha = sha256_file(&payload).expect("sha256");

        // 3. Empty manifest (only blank lines)
        let manifest_path = bundles_dir.join("default.sha256");
        fs::write(&manifest_path, "\n\n").expect("empty lines manifest");
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("zero-entry manifest must fail");
        assert!(
            format!("{err:#}").contains("contains no entries"),
            "{err:#}"
        );

        // 4. Malformed checksum line (no double space)
        fs::write(&manifest_path, format!("{good_sha} model.bin\n")).expect("malformed");
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("malformed line must fail");
        assert!(
            format!("{err:#}").contains("malformed checksum line"),
            "{err:#}"
        );

        // 5. Unsafe relative traversal (../) and absolute path
        fs::write(&manifest_path, format!("{good_sha}  ../escape.bin\n")).expect("traversal");
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("parent traversal must fail");
        assert!(format!("{err:#}").contains("unsafe path"), "{err:#}");

        fs::write(&manifest_path, format!("{good_sha}  /etc/passwd\n")).expect("abs path");
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("abs path must fail");
        assert!(format!("{err:#}").contains("unsafe path"), "{err:#}");

        // 6. SHA-256 mismatch
        let wrong_sha = "0".repeat(64);
        fs::write(&manifest_path, format!("{wrong_sha}  model.bin\n")).expect("mismatch");
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect_err("sha mismatch must fail");
        assert!(format!("{err:#}").contains("SHA-256 mismatch"), "{err:#}");

        // 7. Valid manifest without signatures -> verified, trust = None
        let valid_manifest = format!("{good_sha}  model.bin\n");
        fs::write(&manifest_path, &valid_manifest).expect("valid manifest");
        let ok = verify_exported_artifacts_with_trust(
            &export_dir,
            &["default".to_string(), "default".to_string()],
            None,
            None,
        )
        .expect("unsigned verify");
        assert!(ok.verified);
        assert_eq!(ok.bundles.len(), 1);
        assert_eq!(ok.bundles[0].files_verified, 1);
        assert!(ok.bundles[0].trust.is_none());

        // Generate an Ed25519 keypair + pub key file for trust verification
        let keypair = ssh_key::private::Ed25519Keypair::from_seed(&[11u8; 32]);
        let priv_key = ssh_key::PrivateKey::new(keypair.into(), "author@example").expect("priv");
        let pub_openssh = priv_key.public_key().to_openssh().expect("openssh");
        let pub_path = tmp.path().join("author.pub");
        fs::write(&pub_path, format!("{pub_openssh}\n")).expect("write pub");
        let pub_path_str = pub_path.to_str().expect("utf8 path");

        // 8. Anchor + missing .sigs dir -> rejected
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
            .expect_err("missing .sigs with anchor must fail");
        assert!(
            format!("{err:#}").contains("is unsigned; trust policy"),
            "{err:#}"
        );

        // 9. Empty .sigs dir: unsigned -> trust None; anchor -> rejected
        let sigs_dir = bundles_dir.join("default.sigs");
        fs::create_dir_all(&sigs_dir).expect("mkdir sigs");
        let empty_unsigned = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect("empty sigs unsigned ok");
        assert!(empty_unsigned.bundles[0].trust.is_none());
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
            .expect_err("empty .sigs with anchor must fail");
        assert!(
            format!("{err:#}").contains("contains no .sshsig files"),
            "{err:#}"
        );

        // 10. Invalid .sshsig (signed over wrong bytes) -> anchor fails
        let bad_sig = ssh_key::SshSig::sign(
            &priv_key,
            crate::trust::SignatureNamespace::ArtifactV1.as_str(),
            ssh_key::HashAlg::Sha512,
            b"wrong-manifest-bytes",
        )
        .expect("sign wrong bytes")
        .to_pem(ssh_key::LineEnding::LF)
        .expect("pem");
        let sig_file = sigs_dir.join("author.sshsig");
        fs::write(&sig_file, &bad_sig).expect("write bad sig");
        let err = verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
            .expect_err("invalid sig with anchor must fail");
        assert!(
            format!("{err:#}").contains("artifact signature verification failed"),
            "{err:#}"
        );

        // 11. Valid .sshsig: unsigned -> PresentUnverified; with anchor -> Verified
        let good_sig = ssh_key::SshSig::sign(
            &priv_key,
            crate::trust::SignatureNamespace::ArtifactV1.as_str(),
            ssh_key::HashAlg::Sha512,
            valid_manifest.as_bytes(),
        )
        .expect("sign valid manifest")
        .to_pem(ssh_key::LineEnding::LF)
        .expect("pem");
        fs::write(&sig_file, &good_sig).expect("write good sig");

        let unverified = verify_exported_artifacts_with_trust(&export_dir, &[], None, None)
            .expect("unsigned with sigs");
        let unverified_trust = unverified.bundles[0]
            .trust
            .as_ref()
            .expect("present unverified trust");
        assert_eq!(
            unverified_trust.signature_status,
            crate::trust::SignatureStatus::PresentUnverified
        );

        let verified =
            verify_exported_artifacts_with_trust(&export_dir, &[], Some(pub_path_str), None)
                .expect("verified with anchor");
        let verified_trust = verified.bundles[0].trust.as_ref().expect("verified trust");
        assert_eq!(
            verified_trust.signature_status,
            crate::trust::SignatureStatus::Verified
        );
        assert!(verified_trust.author_signatures.iter().any(|s| s.valid));

        // 12. Symlinked _hpc-compose/bundles directory rejected
        #[cfg(unix)]
        {
            let sym_export = tmp.path().join("sym-export");
            fs::create_dir_all(sym_export.join("_hpc-compose")).expect("mkdir");
            std::os::unix::fs::symlink(&bundles_dir, sym_export.join("_hpc-compose/bundles"))
                .expect("symlink");
            let err = verify_exported_artifacts_with_trust(&sym_export, &[], None, None)
                .expect_err("symlinked bundles dir must fail");
            assert!(
                format!("{err:#}").contains("must be a regular directory"),
                "{err:#}"
            );
        }
    }

    #[test]
    fn artifact_verify_report_text_lines_renders_verified_present_unverified_failed_and_unsigned() {
        let make_entry = |name: &str, trust: Option<crate::trust::BundleTrustReport>| {
            ArtifactBundleVerifyEntry {
                name: name.to_string(),
                checksum_path: PathBuf::from(format!("/tmp/{name}.sha256")),
                files_verified: 2,
                trust,
            }
        };
        let report = ArtifactVerifyReport {
            export_dir: PathBuf::from("/tmp/export"),
            verified: true,
            bundles: vec![
                make_entry(
                    "verified",
                    Some(crate::trust::BundleTrustReport {
                        bundle_root_sha256: "a".repeat(64),
                        signature_status: crate::trust::SignatureStatus::Verified,
                        author_signatures: vec![crate::trust::VerifiedSignatureRecord {
                            filename: "a.sshsig".into(),
                            principal: "alice@hpc".into(),
                            key_fingerprint: "SHA256:abc".into(),
                            namespace: "hpc-compose-artifact-v1".into(),
                            valid: true,
                            detail: None,
                        }],
                        witness_signatures: Vec::new(),
                        container_chain: Vec::new(),
                        policy_satisfied: true,
                        failures: Vec::new(),
                    }),
                ),
                make_entry(
                    "unverified",
                    Some(crate::trust::BundleTrustReport {
                        bundle_root_sha256: "b".repeat(64),
                        signature_status: crate::trust::SignatureStatus::PresentUnverified,
                        author_signatures: Vec::new(),
                        witness_signatures: Vec::new(),
                        container_chain: Vec::new(),
                        policy_satisfied: true,
                        failures: Vec::new(),
                    }),
                ),
                make_entry(
                    "failed",
                    Some(crate::trust::BundleTrustReport {
                        bundle_root_sha256: "c".repeat(64),
                        signature_status: crate::trust::SignatureStatus::Failed,
                        author_signatures: Vec::new(),
                        witness_signatures: Vec::new(),
                        container_chain: Vec::new(),
                        policy_satisfied: false,
                        failures: vec!["bad key".into(), "expired".into()],
                    }),
                ),
                make_entry(
                    "unsigned",
                    Some(crate::trust::BundleTrustReport {
                        bundle_root_sha256: "d".repeat(64),
                        signature_status: crate::trust::SignatureStatus::Unsigned,
                        author_signatures: Vec::new(),
                        witness_signatures: Vec::new(),
                        container_chain: Vec::new(),
                        policy_satisfied: true,
                        failures: Vec::new(),
                    }),
                ),
            ],
        };
        let lines = crate::output::logs::format_artifact_verify_lines(&report);
        assert!(lines[0].contains("4 bundle(s), 8 file(s)"));
        assert!(lines.iter().any(|l| l.contains(
            "bundle 'verified': signature VERIFIED (alice@hpc, SHA256:abc, hpc-compose-artifact-v1)"
        )));
        assert!(
            lines
                .iter()
                .any(|l| l.contains("bundle 'unverified': signature PRESENT BUT UNVERIFIED"))
        );
        assert!(
            lines
                .iter()
                .any(|l| l.contains("bundle 'failed': signature FAILED (bad key; expired)"))
        );
        assert!(!lines.iter().any(|l| l.contains("bundle 'unsigned'")));
    }

    #[test]
    fn transaction_register_entry_validate_final_target_checksums_and_path_validators() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let export_dir = tmp.path().join("export");
        fs::create_dir_all(&export_dir).expect("mkdir export");
        let mut tx = ArtifactExportTransaction::new(&export_dir).expect("tx");

        // validate_final_target: equal to export_dir, outside export_dir, overlapping tx.root, overlapping lock path
        assert!(tx.validate_final_target(&export_dir).is_err());
        assert!(
            tx.validate_final_target(&tmp.path().join("outside.txt"))
                .is_err()
        );
        assert!(tx.validate_final_target(&tx.root.join("inner")).is_err());
        let lock_path = artifact_export_lock_path(&export_dir);
        assert!(tx.validate_final_target(&lock_path).is_err());

        // register_entry: staged path outside tx.root rejected
        let valid_target = export_dir.join("outputs/model.bin");
        assert!(
            tx.register(tmp.path().join("rogue-staged"), valid_target.clone())
                .is_err()
        );

        // register_entry: valid payload registered, duplicate non-generated updates staged_path
        let s1 = tx.root.join("s1");
        let s2 = tx.root.join("s2");
        tx.register(s1, valid_target.clone()).expect("register 1");
        tx.register(s2.clone(), valid_target.clone())
            .expect("register duplicate non-generated updates staged_path");
        assert_eq!(tx.entries.len(), 1);
        assert_eq!(tx.entries[0].staged_path, s2);

        // register_generated collides with exact same path
        let s3 = tx.root.join("s3");
        let err = tx
            .register_generated(s3, valid_target.clone())
            .expect_err("exact collision with generated path must fail");
        assert!(
            format!("{err:#}").contains("collides with generated export path"),
            "{err:#}"
        );

        // register_generated collides with ancestor/descendant path
        let s4 = tx.root.join("s4");
        let err = tx
            .register_generated(s4, export_dir.join("outputs"))
            .expect_err("ancestor collision with generated path must fail");
        assert!(
            format!("{err:#}").contains("collides with generated export path"),
            "{err:#}"
        );
        drop(tx);

        // write_bundle_checksums rejects newlines in entry.relative_path, provenance path, and tarball path
        let cksum_path = tmp.path().join("cksums/test.sha256");
        let bad_entry = ArtifactEntryMetadata {
            relative_path: "bad\nname.bin".into(),
            entry_type: "file".into(),
            size_bytes: Some(1),
            sha256: Some("a".repeat(64)),
            link_target: None,
        };
        let err =
            write_bundle_checksums(&cksum_path, "default", &[bad_entry], None, &"b".repeat(64))
                .expect_err("newline in relative_path must fail");
        assert!(format!("{err:#}").contains("contains a newline"), "{err:#}");

        let err = write_bundle_checksums(&cksum_path, "bad\nbundle", &[], None, &"b".repeat(64))
            .expect_err("newline in bundle_name must fail");
        assert!(format!("{err:#}").contains("contains a newline"), "{err:#}");

        // Non-default bundle prefixes with bundles/<name>/ and skips non-file/missing-sha entries
        let entries = vec![
            ArtifactEntryMetadata {
                relative_path: "dir".into(),
                entry_type: "directory".into(),
                size_bytes: None,
                sha256: None,
                link_target: None,
            },
            ArtifactEntryMetadata {
                relative_path: "sub\\file.bin".into(),
                entry_type: "file".into(),
                size_bytes: Some(4),
                sha256: Some("c".repeat(64)),
                link_target: None,
            },
        ];
        write_bundle_checksums(
            &cksum_path,
            "eval",
            &entries,
            Some(&"d".repeat(64)),
            &"e".repeat(64),
        )
        .expect("write eval checksums");
        let written = fs::read_to_string(&cksum_path).expect("read cksum");
        assert!(written.contains("bundles/eval/sub/file.bin"));
        assert!(written.contains("_hpc-compose/bundles/eval.json"));
        assert!(written.contains("eval.tar.gz"));

        // validate_manifest_relative_path
        assert!(validate_manifest_relative_path("").is_err());
        assert!(validate_manifest_relative_path("   ").is_err());
        assert!(validate_manifest_relative_path("a\0b").is_err());
        assert!(validate_manifest_relative_path("/abs/path").is_err());
        assert!(validate_manifest_relative_path("./foo").is_err());
        assert!(validate_manifest_relative_path("a/../b").is_err());
        assert_eq!(
            validate_manifest_relative_path("dir/model.bin").unwrap(),
            PathBuf::from("dir/model.bin")
        );

        // validate_payload_source
        let payload_dir = tmp.path().join("payload");
        let outside_dir = tmp.path().join("outside");
        fs::create_dir_all(&payload_dir).expect("mkdir payload");
        fs::create_dir_all(&outside_dir).expect("mkdir outside");
        let inside_file = payload_dir.join("ok.txt");
        let outside_file = outside_dir.join("escape.txt");
        fs::write(&inside_file, b"ok").expect("write inside");
        fs::write(&outside_file, b"escape").expect("write outside");
        validate_payload_source(&payload_dir, &inside_file).expect("inside file ok");
        assert!(validate_payload_source(&payload_dir, &outside_file).is_err());
        #[cfg(unix)]
        {
            let link_in_payload = payload_dir.join("sym.txt");
            std::os::unix::fs::symlink(&outside_file, &link_in_payload).expect("symlink");
            validate_payload_source(&payload_dir, &link_in_payload)
                .expect("symlink whose parent is inside payload_dir is validated via parent");
        }

        // validate_destination_parent
        validate_destination_parent(&export_dir, &export_dir.join("nested/a.bin"))
            .expect("inside export_dir ok");
        assert!(validate_destination_parent(&export_dir, &outside_file).is_err());
        #[cfg(unix)]
        {
            let escape_dir = export_dir.join("escape_link");
            std::os::unix::fs::symlink(&outside_dir, &escape_dir).expect("escape symlink");
            assert!(
                validate_destination_parent(&export_dir, &escape_dir.join("sub/file.bin")).is_err()
            );
        }
    }

    #[test]
    fn count_directory_files_and_verify_exported_provenance_cover_all_states() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        assert_eq!(
            count_directory_files_and_bytes(&tmp.path().join("nope")),
            (0, 0)
        );
        let tree = tmp.path().join("tree");
        fs::create_dir_all(tree.join("sub")).expect("mkdir");
        fs::write(tree.join("a.bin"), b"12345").expect("a");
        fs::write(tree.join("sub/b.bin"), b"xy").expect("b");
        assert_eq!(count_directory_files_and_bytes(&tree), (2, 7));

        let export_dir = tmp.path().join("exports");
        assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
        let bundles_dir = export_dir.join("_hpc-compose/bundles");
        fs::create_dir_all(&bundles_dir).expect("mkdir bundles");
        fs::write(bundles_dir.join("note.txt"), "skip").expect("txt");
        fs::write(bundles_dir.join("bad.json"), "{bad").expect("bad");
        assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
        fs::write(bundles_dir.join("other.json"), r#"{"job_id":"99"}"#).expect("other");
        assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
        fs::write(bundles_dir.join("mine.json"), r#"{"job_id":"42"}"#).expect("mine");
        assert!(verify_exported_provenance_for_job(&export_dir, "42").is_err());
        fs::remove_file(bundles_dir.join("other.json")).expect("rm other");
        verify_exported_provenance_for_job(&export_dir, "42").expect("matching ok");
    }
}
