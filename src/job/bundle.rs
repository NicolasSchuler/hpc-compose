//! Publish-safe run-bundle export and offline verification.
//!
//! Exports one or more tracked jobs into a self-contained, `--archive-root`-
//! replayable directory sealed with `bundle-receipt.json`, `redaction-report.json`,
//! `SHA256SUMS`, optional `ro-crate-metadata.json`, and optional `.tar.gz`.
//!
//! Uses a strict allowlist so raw cluster diagnostics (`metrics/diagnostics/**`),
//! live control files (`control/`), `.env`, locks, raw hostnames, GPU UUIDs,
//! Slurm accounts/partitions/QOS, and secret tokens never leave the cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use flate2::{Compression, GzBuilder};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tar::{Builder, Header, HeaderMode};

pub use crate::redaction::RedactionSummary;
use crate::redaction::{
    PublishRedactor, REDACTED_PLACEHOLDER, RedactKind, extract_command_secret_values,
    redact_yaml_value,
};
use crate::secure_io;
use crate::time_util::{format_unix_rfc3339_utc, unix_timestamp_now};
use crate::tracked_paths;

use super::artifacts::{
    ArtifactManifest, artifact_manifest_path_for_record, artifact_payload_dir_for_record,
};
use super::events::{JobEvent, JobEventsQuery, load_job_events_bounded};
use super::file_digest::sha256_file;
use super::model::{SubmissionKind, SubmissionRecord};
use super::record::{
    events_path_for_record_bounded, latest_or_attempt_child_bounded,
    load_submission_record_from_archive_root, log_dir_for_record, path_within_boundary,
    runtime_job_root_for_record, state_path_for_record_bounded,
};
use super::telemetry::{
    HostFacts, host_facts_path_for_record_bounded, metrics_dir_for_record_bounded,
};

/// Schema version of `bundle-receipt.json`.
pub const BUNDLE_RECEIPT_SCHEMA_VERSION: u32 = 1;
/// Allowlist & redaction policy version recorded in exported receipts.
pub const BUNDLE_EXPORT_POLICY_VERSION: u32 = 2;
/// Schema version of `redaction-report.json`.
pub const REDACTION_REPORT_SCHEMA_VERSION: u32 = 1;

const RECEIPT_FILE_NAME: &str = "bundle-receipt.json";
const REDACTION_REPORT_FILE_NAME: &str = "redaction-report.json";
const PROVENANCE_STATEMENT_FILE_NAME: &str = "provenance-statement.json";
const CHECKSUMS_FILE_NAME: &str = "SHA256SUMS";
const RO_CRATE_FILE_NAME: &str = "ro-crate-metadata.json";
const REPORT_FILE_NAME: &str = "report.html";
const BADGE_FILE_NAME: &str = "badge.svg";
const IN_TOTO_STATEMENT_V1_TYPE: &str = "https://in-toto.io/Statement/v1";
const SLSA_PROVENANCE_V1_PREDICATE_TYPE: &str = "https://slsa.dev/provenance/v1";
const HPC_COMPOSE_SLURM_RUN_BUILD_TYPE: &str = "https://hpc-compose.dev/slurm-run/v1";

fn is_false(value: &bool) -> bool {
    !*value
}

const ALLOWLISTED_METRIC_FILES: &[&str] = &[
    "meta.json",
    "coverage.jsonl",
    "gpu.jsonl",
    "cpu.jsonl",
    "slurm.jsonl",
    "steps.jsonl",
];

static BUNDLE_STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Pre-seal callback invoked on a staged bundle directory to render an offline
/// HTML report before `SHA256SUMS` sealing (`jobs export --report`).
pub type BundleReportGenerator = fn(&Path, &[String]) -> Result<Vec<u8>>;

/// Options controlling publish-safe run-bundle export.
#[derive(Debug, Clone)]
pub struct RunBundleExportOptions {
    /// Destination directory for the publish-safe bundle (must not already exist).
    pub out_dir: PathBuf,
    /// Include secret-scrubbed batch and service logs (omitted by default).
    pub include_logs: bool,
    /// Include exported artifact payloads and manifest when present (omitted by default).
    pub include_artifacts: bool,
    /// Include redacted non-authoritative local triage `annotations.jsonl` (omitted by default).
    pub include_annotations: bool,
    /// Also create `<out_dir>.tar.gz` and `<out_dir>.tar.gz.sha256`.
    pub tarball: bool,
    /// Also emit Workflow Run RO-Crate 0.5 JSON-LD (`ro-crate-metadata.json`).
    pub ro_crate: bool,
    /// Known resolved secret values to scrub from text surfaces.
    pub known_secrets: BTreeSet<String>,
    /// Optional boundary root when exporting from an existing `--archive-root`.
    pub archive_boundary: Option<PathBuf>,
    /// Optional pre-seal HTML report generator invoked on the staged bundle
    /// directory before `SHA256SUMS` sealing (`jobs export --report`).
    pub report_generator: Option<BundleReportGenerator>,
    /// Optional pre-seal SVG summary badge generator invoked on the staged
    /// bundle directory before `SHA256SUMS` sealing (`jobs export --badge`).
    pub badge_generator: Option<BundleReportGenerator>,
}

/// Explicit omission recorded in `bundle-receipt.json` and `redaction-report.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct BundleOmission {
    /// Job ID the omission applies to, or `None` for bundle-wide policy exclusions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    /// Omitted artifact/telemetry category (e.g. `diagnostics`, `gpu_processes`, `logs`, `artifacts`).
    pub category: String,
    /// Human-readable reason the category was omitted.
    pub reason: String,
}

/// Cryptographic binding for one job inside `bundle-receipt.json`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct JobBundleReceiptEntry {
    /// Tracked job identifier.
    pub job_id: String,
    /// Original submission Unix timestamp.
    pub submitted_at: u64,
    /// SHA-256 of the exported redacted `.hpc-compose/jobs/<job_id>.json`.
    pub record_sha256: String,
    /// SHA-256 of the redacted `config_snapshot_yaml` inside the exported record, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_config_sha256: Option<String>,
    /// SHA-256 of the original unredacted submitted `.sbatch` script bytes, when recorded or present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_script_source_sha256: Option<String>,
    /// SHA-256 of the exported `.hpc-compose/jobs/<job_id>.sbatch` in the bundle, when included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub submitted_script_exported_sha256: Option<String>,
    /// `true` when the exported `.sbatch` bytes differ from the original bytes due to redaction.
    pub submitted_script_redacted: bool,
    /// SHA-256 of the exported `host.json`, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_facts_sha256: Option<String>,
    /// SHA-256 of the exported `state.json`, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_sha256: Option<String>,
    /// SHA-256 of the exported `events.jsonl`, when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub events_sha256: Option<String>,
    /// SHA-256 of the exported `app_metrics.jsonl` (sidecar or log-extracted numeric series), when present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub app_metrics_sha256: Option<String>,
    /// SHA-256 of the exported `annotations.jsonl`, when `--include-annotations` was set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub annotations_sha256: Option<String>,
    /// SHA-256 of each exported file under `metrics/` keyed by filename.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metrics_file_sha256: BTreeMap<String, String>,
    /// SHA-256 of the exported `artifacts/manifest.json`, when artifacts were included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_manifest_sha256: Option<String>,
    /// Basenames of scrubbed log files included under `logs/` when `--include-logs` was set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub included_logs: Vec<String>,
    /// Git HEAD SHA captured at submit time, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_git_sha: Option<String>,
    /// Whether the git working tree was dirty at submit time, when recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_git_dirty: Option<bool>,
    /// Content hash of the staged working-tree source snapshot, when captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_content_hash: Option<String>,
    /// Per-service resolved container image digests (including `base_artifact_sha256`
    /// and `prepare_recipe_sha256` when `services.<svc>.prepare` customized a base image).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub service_images: BTreeMap<String, super::provenance::ResolvedImageDigest>,
    /// Per-service redaction-safe profiler/command wrapper provenance (`label`
    /// basename + `argv_sha256`) when `services.<svc>.wrap` or `--wrap` was active.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub service_wraps: BTreeMap<String, super::provenance::ServiceWrapProvenance>,
}

/// Top-level `bundle-receipt.json` sealing a publish-safe run bundle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct RunBundleReceipt {
    /// Receipt format version (`1`).
    pub schema_version: u32,
    /// Allowlist and redaction policy version.
    pub export_policy_version: u32,
    /// `hpc-compose` version that produced the bundle.
    pub tool_version: String,
    /// Unix timestamp when the bundle was sealed.
    pub exported_at_unix: u64,
    /// Primary (first/latest) job ID pointed to by `.hpc-compose/latest.json`.
    pub primary_job_id: String,
    /// Cryptographic bindings for every exported job.
    pub jobs: Vec<JobBundleReceiptEntry>,
    /// Explicit exclusions and omissions recorded during export.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub omissions: Vec<BundleOmission>,
    /// `true` once `--archive-root` offline replay verification succeeded on the bundle.
    pub replay_verified: bool,
    /// `true` when `ro-crate-metadata.json` was generated inside the bundle.
    pub ro_crate_included: bool,
    /// `true` when offline interactive `report.html` was generated and sealed inside the bundle.
    #[serde(default, skip_serializing_if = "is_false")]
    pub report_included: bool,
    /// SHA-256 of the exported `report.html`, when generated inside the bundle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_html_sha256: Option<String>,
    /// `true` when offline SVG summary badge `badge.svg` was generated and sealed inside the bundle.
    #[serde(default, skip_serializing_if = "is_false")]
    pub badge_included: bool,
    /// SHA-256 of the exported `badge.svg`, when generated inside the bundle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub badge_svg_sha256: Option<String>,
    /// `true` when `provenance-statement.json` (in-toto Statement v1 / SLSA Provenance v1) was generated.
    #[serde(default, skip_serializing_if = "is_false")]
    pub provenance_statement_included: bool,
}

/// Top-level `redaction-report.json` describing what was allowlisted, excluded,
/// and scrubbed (never containing original secret or hostname values).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct RedactionReport {
    /// Report format version (`1`).
    pub schema_version: u32,
    /// Allowlist and redaction policy version.
    pub export_policy_version: u32,
    /// Sorted list of relative bundle paths emitted under the allowlist.
    pub allowlisted_paths: Vec<String>,
    /// Categories strictly excluded by the publish-safe allowlist.
    pub excluded_categories: Vec<String>,
    /// Explicit per-job or bundle-wide omissions.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub omissions: Vec<BundleOmission>,
    /// Aggregate redaction and pseudonymization counts.
    pub summary: RedactionSummary,
}

/// Result returned by [`export_run_bundle`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct RunBundleExportReport {
    /// Committed destination directory of the publish-safe bundle.
    pub out_dir: PathBuf,
    /// Path to `bundle-receipt.json`.
    pub receipt_path: PathBuf,
    /// Path to `redaction-report.json`.
    pub redaction_report_path: PathBuf,
    /// Path to `provenance-statement.json` (in-toto Statement v1 / SLSA Provenance v1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provenance_statement_path: Option<PathBuf>,
    /// Path to `SHA256SUMS`.
    pub checksums_path: PathBuf,
    /// Path to `ro-crate-metadata.json` when `--ro-crate` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ro_crate_path: Option<PathBuf>,
    /// Path to `report.html` when `--report` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report_path: Option<PathBuf>,
    /// Path to `badge.svg` when `--badge` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub badge_path: Option<PathBuf>,
    /// Path to `<out_dir>.tar.gz` when `--tarball` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tarball_path: Option<PathBuf>,
    /// Hex SHA-256 of `<out_dir>.tar.gz` when `--tarball` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tarball_sha256: Option<String>,
    /// Path to `SIGNATURES/01-author-<fp16>.sshsig` when `--sign` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signature_path: Option<PathBuf>,
    /// Path to `<out_dir>.tar.gz.sha256.sshsig` when `--tarball --sign` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tarball_signature_path: Option<PathBuf>,
    /// Canonical `SHA256:...` public-key fingerprint used when `--sign` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signer_fingerprint: Option<String>,
    /// Total number of hashed files listed in `SHA256SUMS`.
    pub file_count: usize,
    /// Sealed bundle receipt.
    pub receipt: RunBundleReceipt,
    /// Aggregate redaction counts.
    pub redaction: RedactionSummary,
}

/// Result returned by [`verify_run_bundle`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct RunBundleVerifyReport {
    /// Verified bundle root directory.
    pub bundle_dir: PathBuf,
    /// `true` when checksums, receipt digests, and `--archive-root` replay all passed.
    pub verified: bool,
    /// Number of files verified against `SHA256SUMS`.
    pub files_verified: usize,
    /// Job IDs verified through read-only `--archive-root` replay.
    pub jobs_replayed: Vec<String>,
    /// Parsed `bundle-receipt.json`.
    pub receipt: RunBundleReceipt,
    /// Aggregate redaction summary from `redaction-report.json`.
    pub redaction: RedactionSummary,
    /// Cryptographic signature and chain-of-custody verification report when
    /// signatures or a trust policy are present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<crate::trust::BundleTrustReport>,
}

impl RunBundleVerifyReport {
    /// Human-readable `jobs export --verify` result. It states the scope of the
    /// check plainly: verification proves the sealed files are intact and
    /// readable offline, not that their numbers equal the original run's.
    #[must_use]
    pub fn text_lines(&self) -> Vec<String> {
        let jobs = if self.jobs_replayed.is_empty() {
            String::new()
        } else {
            format!(": {}", self.jobs_replayed.join(", "))
        };
        let mut lines = vec![
            format!(
                "Bundle integrity verified: {} ({} files match SHA256SUMS; {} job(s) load offline{jobs})",
                self.bundle_dir.display(),
                self.files_verified,
                self.jobs_replayed.len(),
            ),
            "  checked: digests, receipt bindings, schemas, safe paths, event order".to_string(),
        ];
        if let Some(trust) = self.trust.as_ref() {
            match trust.signature_status {
                crate::trust::SignatureStatus::Verified => {
                    for sig in trust.author_signatures.iter().filter(|s| s.valid) {
                        lines.push(format!(
                            "  signature: VERIFIED ({}, {}, {})",
                            sig.principal, sig.key_fingerprint, sig.namespace
                        ));
                    }
                }
                crate::trust::SignatureStatus::PresentUnverified => {
                    let count = trust.author_signatures.len();
                    lines.push(format!(
                        "  signature: PRESENT BUT UNVERIFIED ({count} detached .sshsig file(s); pass --verify-key <PUB> or --allowed-signers <FILE> to verify)"
                    ));
                }
                crate::trust::SignatureStatus::Failed => {
                    lines.push(format!(
                        "  signature: FAILED ({})",
                        trust.failures.join("; ")
                    ));
                }
                crate::trust::SignatureStatus::Unsigned => {}
            }
        }
        lines.push("  not checked: equivalence with the original run's results".to_string());
        lines
    }
}

/// Exports one or more tracked jobs into a publish-safe, `--archive-root`-
/// replayable directory with sealed checksums and self-verification.
pub fn export_run_bundle(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
) -> Result<RunBundleExportReport> {
    export_run_bundle_with_signing(records, options, None)
}

/// Exports a publish-safe run bundle and optionally signs `SHA256SUMS` (and
/// `<out>.tar.gz.sha256` when `--tarball` is set) using `SSHSIG`.
pub(crate) fn export_run_bundle_with_signing(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    signing: Option<(&crate::signing::SigningKeySource, &str)>,
) -> Result<RunBundleExportReport> {
    if records.is_empty() {
        bail!("jobs export requires at least one tracked job record");
    }
    let out_dir = &options.out_dir;
    if fs::symlink_metadata(out_dir).is_ok() {
        bail!(
            "bundle destination {} already exists; choose a fresh --out directory",
            out_dir.display()
        );
    }

    let parent = out_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let out_name = out_dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("bundle path {} has no file name", out_dir.display()))?;
    let tarball_destinations = if options.tarball {
        let tarball_name = format!("{out_name}.tar.gz");
        let tarball_path = parent.join(&tarball_name);
        let sha_path = parent.join(format!("{tarball_name}.sha256"));
        if fs::symlink_metadata(&tarball_path).is_ok() {
            bail!(
                "bundle tarball destination {} already exists; remove it or choose a fresh --out path",
                tarball_path.display()
            );
        }
        if fs::symlink_metadata(&sha_path).is_ok() {
            bail!(
                "bundle tarball checksum destination {} already exists; remove it or choose a fresh --out path",
                sha_path.display()
            );
        }
        Some((tarball_name, tarball_path, sha_path))
    } else {
        None
    };

    // Ensure duplicate job IDs cannot silently overwrite each other.
    let mut seen_ids = BTreeSet::new();
    for record in records {
        if !seen_ids.insert(record.job_id.as_str()) {
            bail!(
                "duplicate job id '{}' passed to jobs export; pass each job id at most once",
                record.job_id
            );
        }
    }

    let canonical_boundary = options
        .archive_boundary
        .as_deref()
        .map(|boundary| {
            fs::canonicalize(boundary).with_context(|| {
                format!("failed to canonicalize archive root {}", boundary.display())
            })
        })
        .transpose()?;

    let mut effective_options = options.clone();
    effective_options.archive_boundary = canonical_boundary;
    for record in records {
        if let Some(cmd) = record.command_override.as_deref() {
            for secret in extract_command_secret_values(cmd) {
                effective_options.known_secrets.insert(secret);
            }
        }
    }

    fs::create_dir_all(parent)
        .with_context(|| format!("failed to create parent directory {}", parent.display()))?;

    let staging_dir = create_exclusive_staging_dir(parent, out_name)?;

    let result = export_into_staging(records, &effective_options, &staging_dir);
    match result {
        Ok(mut staged) => {
            // Optional post-seal Role-B author signature over SHA256SUMS, written
            // inside `SIGNATURES/` BEFORE packing any `--tarball` so the tarball
            // carries the detached bundle signature as well.
            let signed_bundle_rel: Option<(String, String)> =
                if let Some((key_source, ssh_keygen_bin)) = signing {
                    let signed = match crate::signing::sign_file(
                        crate::trust::SignatureNamespace::BundleV1,
                        &staged.checksums_path,
                        key_source,
                        ssh_keygen_bin,
                    ) {
                        Ok(signed) => signed,
                        Err(err) => {
                            let _ = fs::remove_dir_all(&staging_dir);
                            return Err(err);
                        }
                    };
                    let sig_name = crate::signing::author_signature_filename(&signed.short_key_id);
                    let sig_rel = format!("{}/{sig_name}", crate::signing::SIGNATURES_DIR_NAME);
                    let sig_path = staging_dir.join(&sig_rel);
                    if let Err(err) = crate::signing::write_signature_file(&sig_path, &signed.pem) {
                        let _ = fs::remove_dir_all(&staging_dir);
                        return Err(err);
                    }
                    Some((sig_rel, signed.key_fingerprint))
                } else {
                    None
                };

            // Build the deterministic tarball from the staged directory BEFORE
            // committing `out_dir`, so a tarball error never leaves a committed
            // directory blocking retry.
            let staged_tarball =
                if let Some((tarball_name, tarball_path, sha_path)) = tarball_destinations {
                    let tar_id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
                    let tmp_tar = parent.join(format!(
                        ".{tarball_name}.tmp-{}-{tar_id}",
                        std::process::id()
                    ));
                    match write_deterministic_bundle_tarball(&staging_dir, out_name, &tmp_tar) {
                        Ok(sha) => Some((tarball_name, tarball_path, sha_path, tmp_tar, sha)),
                        Err(err) => {
                            let _ = fs::remove_file(&tmp_tar);
                            let _ = fs::remove_dir_all(&staging_dir);
                            return Err(err);
                        }
                    }
                } else {
                    None
                };

            if let Err(err) = fs::rename(&staging_dir, out_dir) {
                if let Some((_, _, _, tmp_tar, _)) = &staged_tarball {
                    let _ = fs::remove_file(tmp_tar);
                }
                let _ = fs::remove_dir_all(&staging_dir);
                return Err(err).with_context(|| {
                    format!(
                        "failed to commit staged bundle {} to {}",
                        staging_dir.display(),
                        out_dir.display()
                    )
                });
            }
            staged.out_dir = out_dir.clone();
            staged.receipt_path = out_dir.join(RECEIPT_FILE_NAME);
            staged.redaction_report_path = out_dir.join(REDACTION_REPORT_FILE_NAME);
            staged.provenance_statement_path = Some(out_dir.join(PROVENANCE_STATEMENT_FILE_NAME));
            staged.checksums_path = out_dir.join(CHECKSUMS_FILE_NAME);
            staged.ro_crate_path = options.ro_crate.then(|| out_dir.join(RO_CRATE_FILE_NAME));
            staged.report_path = options
                .report_generator
                .map(|_| out_dir.join(REPORT_FILE_NAME));
            staged.badge_path = options
                .badge_generator
                .map(|_| out_dir.join(BADGE_FILE_NAME));
            if let Some((sig_rel, fp)) = signed_bundle_rel {
                staged.signature_path = Some(out_dir.join(sig_rel));
                staged.signer_fingerprint = Some(fp);
            }
            if let Some((tarball_name, tarball_path, sha_path, tmp_tar, sha)) = staged_tarball {
                if let Err(err) = publish_file_no_clobber(&tmp_tar, &tarball_path) {
                    let _ = fs::remove_file(&tmp_tar);
                    return Err(err);
                }
                write_new_file_no_clobber(
                    &sha_path,
                    format!("{sha}  {tarball_name}\n").as_bytes(),
                )?;
                if let Some((key_source, ssh_keygen_bin)) = signing {
                    let tar_signed = crate::signing::sign_file(
                        crate::trust::SignatureNamespace::TarballV1,
                        &sha_path,
                        key_source,
                        ssh_keygen_bin,
                    )?;
                    let tar_sig_path = crate::signing::sidecar_signature_path(&sha_path);
                    crate::signing::write_signature_file(&tar_sig_path, &tar_signed.pem)?;
                    staged.tarball_signature_path = Some(tar_sig_path);
                }
                staged.tarball_path = Some(tarball_path);
                staged.tarball_sha256 = Some(sha);
            }
            Ok(staged)
        }
        Err(err) => {
            let _ = fs::remove_dir_all(&staging_dir);
            Err(err)
        }
    }
}

/// Builds a deterministic `.tar.gz` and `.tar.gz.sha256` alongside `bundle_dir`
/// without clobbering existing files.
pub fn build_bundle_tarball_no_clobber(bundle_dir: &Path) -> Result<(PathBuf, String)> {
    let dir_name = bundle_dir
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("bundle path {} has no file name", bundle_dir.display()))?;
    let parent = bundle_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let tarball_name = format!("{dir_name}.tar.gz");
    let tarball_path = parent.join(&tarball_name);
    let sha_path = parent.join(format!("{tarball_name}.sha256"));
    if fs::symlink_metadata(&tarball_path).is_ok() {
        bail!(
            "bundle tarball destination {} already exists; remove it or choose a fresh --out path",
            tarball_path.display()
        );
    }
    if fs::symlink_metadata(&sha_path).is_ok() {
        bail!(
            "bundle tarball checksum destination {} already exists; remove it or choose a fresh --out path",
            sha_path.display()
        );
    }
    let stage_id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let tmp_tar = parent.join(format!(
        ".{tarball_name}.tmp-{}-{stage_id}",
        std::process::id()
    ));
    let sha = match write_deterministic_bundle_tarball(bundle_dir, dir_name, &tmp_tar) {
        Ok(sha) => sha,
        Err(err) => {
            let _ = fs::remove_file(&tmp_tar);
            return Err(err);
        }
    };
    if let Err(err) = publish_file_no_clobber(&tmp_tar, &tarball_path) {
        let _ = fs::remove_file(&tmp_tar);
        return Err(err);
    }
    write_new_file_no_clobber(&sha_path, format!("{sha}  {tarball_name}\n").as_bytes())?;
    Ok((tarball_path, sha))
}

fn export_into_staging(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    staging_dir: &Path,
) -> Result<RunBundleExportReport> {
    let mut redactor = PublishRedactor::new();
    preregister_pseudonyms(records, options, &mut redactor)?;

    let meta_root = staging_dir.join(tracked_paths::METADATA_DIR_NAME);
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    fs::create_dir_all(&jobs_dir)
        .with_context(|| format!("failed to create {}", jobs_dir.display()))?;

    let mut receipt_jobs = Vec::with_capacity(records.len());
    let mut exported_records = Vec::with_capacity(records.len());
    let mut exported_run_states = Vec::with_capacity(records.len());
    let mut omissions = Vec::new();

    for record in records {
        let (exported_record, entry, run_state) =
            export_one_job(record, options, staging_dir, &mut redactor, &mut omissions)?;
        exported_records.push(exported_record);
        receipt_jobs.push(entry);
        exported_run_states.push(run_state);
    }

    let primary_record = exported_records.first().expect("records is non-empty");
    let primary_job_id = primary_record.job_id.clone();
    write_pretty_json(
        &meta_root.join(tracked_paths::LATEST_RECORD_FILE_NAME),
        primary_record,
    )?;

    // Self-check offline --archive-root replay on the staged bundle before sealing.
    verify_archive_replay_in_dir(staging_dir, &receipt_jobs)?;

    let job_ids: Vec<String> = receipt_jobs.iter().map(|j| j.job_id.clone()).collect();
    let (report_included, report_html_sha256) = if let Some(gen_fn) = options.report_generator {
        let html_bytes = gen_fn(staging_dir, &job_ids)
            .context("failed to render offline report.html for exported bundle")?;
        let report_path = staging_dir.join(REPORT_FILE_NAME);
        secure_io::write_atomic(&report_path, &html_bytes, false)
            .with_context(|| format!("failed to write {}", report_path.display()))?;
        (true, Some(sha256_bytes(&html_bytes)))
    } else {
        (false, None)
    };
    let (badge_included, badge_svg_sha256) = if let Some(gen_fn) = options.badge_generator {
        let badge_bytes = gen_fn(staging_dir, &job_ids)
            .context("failed to render offline badge.svg for exported bundle")?;
        let badge_path = staging_dir.join(BADGE_FILE_NAME);
        secure_io::write_atomic(&badge_path, &badge_bytes, false)
            .with_context(|| format!("failed to write {}", badge_path.display()))?;
        (true, Some(sha256_bytes(&badge_bytes)))
    } else {
        (false, None)
    };

    let mut receipt = RunBundleReceipt {
        schema_version: BUNDLE_RECEIPT_SCHEMA_VERSION,
        export_policy_version: BUNDLE_EXPORT_POLICY_VERSION,
        tool_version: env!("CARGO_PKG_VERSION").to_string(),
        exported_at_unix: unix_timestamp_now(),
        primary_job_id,
        jobs: receipt_jobs,
        omissions: omissions.clone(),
        replay_verified: true,
        ro_crate_included: options.ro_crate,
        report_included,
        report_html_sha256,
        badge_included,
        badge_svg_sha256,
        provenance_statement_included: true,
    };

    let receipt_path = staging_dir.join(RECEIPT_FILE_NAME);
    write_pretty_json(&receipt_path, &receipt)?;

    let allowlisted_before_report = collect_bundle_relative_files(staging_dir)?;
    let mut allowlisted_paths = allowlisted_before_report.clone();
    allowlisted_paths.push(REDACTION_REPORT_FILE_NAME.to_string());
    allowlisted_paths.push(PROVENANCE_STATEMENT_FILE_NAME.to_string());
    if options.ro_crate {
        allowlisted_paths.push(RO_CRATE_FILE_NAME.to_string());
    }
    allowlisted_paths.sort();
    allowlisted_paths.dedup();

    let redaction_summary = redactor.summary();
    let mut excluded_categories = vec![
        "allocation".to_string(),
        "control".to_string(),
        "dotenv".to_string(),
        "gpu_processes".to_string(),
        "hooks".to_string(),
        "submitted_script".to_string(),
        "execution_configuration".to_string(),
        "locks".to_string(),
        "metrics_diagnostics".to_string(),
        "phases".to_string(),
        "transient_sampler_scratch".to_string(),
    ];
    if !options.include_annotations {
        excluded_categories.push("annotations".to_string());
    }
    excluded_categories.sort();
    let redaction_report = RedactionReport {
        schema_version: REDACTION_REPORT_SCHEMA_VERSION,
        export_policy_version: BUNDLE_EXPORT_POLICY_VERSION,
        allowlisted_paths,
        excluded_categories,
        omissions,
        summary: redaction_summary.clone(),
    };
    let redaction_report_path = staging_dir.join(REDACTION_REPORT_FILE_NAME);
    write_pretty_json(&redaction_report_path, &redaction_report)?;

    let pre_statement_digests = hash_bundle_files(staging_dir)?;
    let provenance_statement =
        build_provenance_statement(&receipt, &exported_records, options, &pre_statement_digests);
    let provenance_statement_path = staging_dir.join(PROVENANCE_STATEMENT_FILE_NAME);
    write_pretty_json(&provenance_statement_path, &provenance_statement)?;

    if options.ro_crate {
        let file_digests = hash_bundle_files(staging_dir)?;
        let crate_json = build_ro_crate_metadata(
            &receipt,
            &exported_records,
            &exported_run_states,
            &file_digests,
        );
        let ro_crate_path = staging_dir.join(RO_CRATE_FILE_NAME);
        write_pretty_json(&ro_crate_path, &crate_json)?;
    }

    let file_digests = hash_bundle_files(staging_dir)?;
    let checksums_path = staging_dir.join(CHECKSUMS_FILE_NAME);
    write_sha256sums(&checksums_path, &file_digests)?;

    // Run full standalone bundle verification on staging before atomic commit.
    let verify = verify_run_bundle(staging_dir)?;
    receipt.replay_verified = verify.verified;

    Ok(RunBundleExportReport {
        out_dir: staging_dir.to_path_buf(),
        receipt_path,
        redaction_report_path,
        provenance_statement_path: Some(provenance_statement_path),
        checksums_path,
        ro_crate_path: options
            .ro_crate
            .then(|| staging_dir.join(RO_CRATE_FILE_NAME)),
        report_path: report_included.then(|| staging_dir.join(REPORT_FILE_NAME)),
        badge_path: badge_included.then(|| staging_dir.join(BADGE_FILE_NAME)),
        tarball_path: None,
        tarball_sha256: None,
        signature_path: None,
        tarball_signature_path: None,
        signer_fingerprint: None,
        file_count: file_digests.len(),
        receipt,
        redaction: redaction_summary,
    })
}

fn create_exclusive_staging_dir(parent: &Path, out_name: &str) -> Result<PathBuf> {
    for _ in 0..1024 {
        let stage_id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = parent.join(format!(
            ".{out_name}.staging-{}-{stage_id}",
            std::process::id()
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        match builder.create(&candidate) {
            Ok(()) => return Ok(candidate),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to create staging directory {}", candidate.display())
                });
            }
        }
    }
    bail!(
        "failed to allocate unique staging directory under {}",
        parent.display()
    );
}

fn checked_source_regular_file(path: &Path, boundary: Option<&Path>) -> Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", path.display()));
        }
    };
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to read symlink {} during publish-safe bundle export",
            path.display()
        );
    }
    if !meta.file_type().is_file() {
        return Ok(false);
    }
    if let Some(root) = boundary
        && !path_within_boundary(path, Some(root))
    {
        bail!(
            "refusing to read {} outside archive boundary {}",
            path.display(),
            root.display()
        );
    }
    Ok(true)
}

fn checked_source_dir(path: &Path, boundary: Option<&Path>) -> Result<bool> {
    let meta = match fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to inspect {}", path.display()));
        }
    };
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to traverse symlink directory {} during publish-safe bundle export",
            path.display()
        );
    }
    if !meta.file_type().is_dir() {
        return Ok(false);
    }
    if let Some(root) = boundary
        && !path_within_boundary(path, Some(root))
    {
        bail!(
            "refusing to traverse {} outside archive boundary {}",
            path.display(),
            root.display()
        );
    }
    Ok(true)
}

fn read_source_bytes_checked(path: &Path, boundary: Option<&Path>) -> Result<Option<Vec<u8>>> {
    if !checked_source_regular_file(path, boundary)? {
        return Ok(None);
    }
    let bytes =
        fs::read(path).with_context(|| format!("failed to read source file {}", path.display()))?;
    Ok(Some(bytes))
}

fn read_source_string_checked(path: &Path, boundary: Option<&Path>) -> Result<Option<String>> {
    if !checked_source_regular_file(path, boundary)? {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read source file {}", path.display()))?;
    Ok(Some(raw))
}

/// A raw identifier found in the export input before any alias is assigned.
enum RawName {
    Hostname(String),
    Nodelist(String),
    GpuUuid(String),
    Identifier(RedactKind, String),
    /// Reserved only; its alias is assigned when the file holding it is exported.
    Reserved(String),
}

/// Collects every raw hostname, GPU UUID and site identifier of the export
/// input, reserves all of them, and only then assigns aliases. Reserving first
/// guarantees that no alias equals a raw name present anywhere in the input,
/// which keeps hosts and devices distinct when the input already uses
/// alias-shaped names (`node-01`, or a sealed bundle exported again).
fn preregister_pseudonyms(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    redactor: &mut PublishRedactor,
) -> Result<()> {
    let boundary = options.archive_boundary.as_deref();
    if boundary.is_none()
        && let Ok(home) = std::env::var("HOME")
    {
        redactor.register_sensitive_path_root(Path::new(&home));
    }
    let mut names = Vec::new();
    for record in records {
        redactor.register_sensitive_path_root(&record.submit_dir);
        redactor.register_sensitive_path_root(&record.cache_dir);
        if let Some(parent) = record.compose_file.parent() {
            redactor.register_sensitive_path_root(parent);
        }
        for overlay in &record.overlay_files {
            if let Some(parent) = overlay.parent() {
                redactor.register_sensitive_path_root(parent);
            }
        }
        if let Some(root) = record.runtime_root.as_deref() {
            redactor.register_sensitive_path_root(root);
        }
        if let Some(resume) = record.resume_dir.as_deref() {
            redactor.register_sensitive_path_root(resume);
        }
        if let Some(export_dir) = record.artifact_export_dir.as_deref() {
            redactor.register_sensitive_path_root(Path::new(export_dir));
        }
        if let Some(profile) = record.cluster_profile.as_deref() {
            names.push(RawName::Identifier(
                RedactKind::ClusterProfile,
                profile.to_string(),
            ));
        }
        if let Some(provenance) = record.provenance.as_ref() {
            for uri in provenance.staged_inputs.keys() {
                names.push(RawName::Reserved(uri.clone()));
            }
        }

        // 1. Slurm site identifiers from config_snapshot_yaml. Both sections are
        //    pseudonymized on export; the first one present is assigned here.
        if let Some(snapshot) = record.config_snapshot_yaml.as_deref()
            && let Ok(yaml) = serde_norway::from_str::<serde_norway::Value>(snapshot)
        {
            let mut assigned_section = false;
            for section in ["slurm", "x-slurm"] {
                let Some(slurm) = yaml.get(section).and_then(serde_norway::Value::as_mapping)
                else {
                    continue;
                };
                for (field, kind) in [
                    ("account", RedactKind::Account),
                    ("partition", RedactKind::Partition),
                    ("qos", RedactKind::Qos),
                    ("reservation", RedactKind::Reservation),
                ] {
                    if let Some(value) = slurm.get(field).and_then(serde_norway::Value::as_str) {
                        names.push(if assigned_section {
                            RawName::Reserved(value.to_string())
                        } else {
                            RawName::Identifier(kind, value.to_string())
                        });
                    }
                }
                if !assigned_section {
                    for path_key in ["cache_dir", "runtime_root", "chdir"] {
                        if let Some(p) = slurm.get(path_key).and_then(serde_norway::Value::as_str) {
                            redactor.register_sensitive_path_root(Path::new(p));
                        }
                    }
                }
                assigned_section = true;
            }
        }

        // 2. Hostnames from host.json.
        let host_path = host_facts_path_for_record_bounded(record, boundary);
        if let Some(raw) = read_source_string_checked(&host_path, boundary)?
            && let Ok(facts) = serde_json::from_str::<HostFacts>(&raw)
        {
            if let Some(nodelist) = facts.nodelist {
                names.push(RawName::Nodelist(nodelist));
            }
            if let Some(primary) = facts.primary_node {
                names.push(RawName::Hostname(primary));
            }
        }

        // 3. Hostnames from state.json.
        let state_path = state_path_for_record_bounded(record, boundary);
        if let Some(raw) = read_source_string_checked(&state_path, boundary)?
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(services) = val.get("services").and_then(serde_json::Value::as_array)
        {
            for svc in services {
                if let Some(nodelist) = svc.get("nodelist").and_then(serde_json::Value::as_str) {
                    names.push(RawName::Nodelist(nodelist.to_string()));
                }
                if let Some(node) = svc
                    .get("first_failure_node")
                    .and_then(serde_json::Value::as_str)
                {
                    names.push(RawName::Hostname(node.to_string()));
                }
            }
        }

        // 3b. Hostnames from events.jsonl.
        let events_path = events_path_for_record_bounded(record, boundary);
        if let Some(raw) = read_source_string_checked(&events_path, boundary)? {
            for line in raw.lines() {
                if let Ok(event) = serde_json::from_str::<JobEvent>(line)
                    && let Some(node) = event.node
                {
                    names.push(RawName::Hostname(node));
                }
            }
        }

        // 4. Hostnames & GPU/MIG UUIDs from gpu.jsonl and cpu.jsonl; the hosts
        //    named by the other allowlisted metric files are reserved.
        let metrics_dir = metrics_dir_for_record_bounded(record, boundary);
        if checked_source_dir(&metrics_dir, boundary)? {
            for &file_name in ALLOWLISTED_METRIC_FILES {
                if file_name == "meta.json" {
                    continue;
                }
                let Some(raw) = read_source_string_checked(&metrics_dir.join(file_name), boundary)?
                else {
                    continue;
                };
                let assigned = matches!(file_name, "gpu.jsonl" | "cpu.jsonl");
                for line in raw.lines() {
                    let Ok(row) = serde_json::from_str::<serde_json::Value>(line) else {
                        continue;
                    };
                    let field = |key: &str| {
                        row.get(key)
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_string)
                    };
                    if let Some(node) = field("node") {
                        names.push(if assigned {
                            RawName::Hostname(node)
                        } else {
                            RawName::Reserved(node)
                        });
                    }
                    if file_name == "gpu.jsonl" {
                        names.extend(field("parent_uuid").map(RawName::GpuUuid));
                        names.extend(field("uuid").map(RawName::GpuUuid));
                    }
                }
            }
        }
    }

    for name in &names {
        match name {
            RawName::Nodelist(raw) => redactor.reserve_raw_nodelist(raw),
            RawName::Hostname(raw)
            | RawName::GpuUuid(raw)
            | RawName::Identifier(_, raw)
            | RawName::Reserved(raw) => redactor.reserve_raw_name(raw),
        }
    }
    for name in &names {
        match name {
            RawName::Hostname(raw) => {
                let _ = redactor.pseudonymize_hostname(raw);
            }
            RawName::Nodelist(raw) => {
                let _ = redactor.pseudonymize_nodelist(raw);
            }
            RawName::GpuUuid(raw) => {
                let _ = redactor.pseudonymize_gpu_uuid(raw);
            }
            RawName::Identifier(kind, raw) => {
                let _ = redactor.pseudonymize_identifier(*kind, raw);
            }
            RawName::Reserved(_) => {}
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
struct ExportedJobRunState {
    job_status: Option<String>,
    job_started_at: Option<u64>,
    job_finished_at: Option<u64>,
}

fn export_one_job(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    staging_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<(SubmissionRecord, JobBundleReceiptEntry, ExportedJobRunState)> {
    let job_id = &record.job_id;
    let meta_root = staging_dir.join(tracked_paths::METADATA_DIR_NAME);
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    let job_dir = meta_root.join(job_id);
    fs::create_dir_all(&job_dir)
        .with_context(|| format!("failed to create {}", job_dir.display()))?;

    // A snapshot cannot prove which credentials the private launcher used.
    // Never reopen the original, even for an apparently clean legacy record.
    omissions.push(BundleOmission {
        job_id: Some(job_id.clone()),
        category: "submitted_script".into(),
        reason: "Private launcher omitted. Only the recorded digest can be published safely after credential rotation.".into(),
    });

    // 2. Export host.json (allowlisted hardware facts with pseudonymized hostnames).
    let host_facts_sha256 = export_host_facts(record, options, &job_dir, redactor)?;

    // 3. Export state.json (redacted paths, stripped host PIDs, pseudonymized nodelists).
    let (state_sha256, run_state) = export_state_file(record, options, &job_dir, redactor)?;

    // 3b. Export logs before events.jsonl so event `log_offset` cursors can be
    // translated (or omitted if unmappable) when log redaction alters line lengths.
    let (included_logs, log_offset_maps) =
        export_job_logs(record, options, &job_dir, redactor, omissions)?;

    // 3c. Export events.jsonl (pseudonymized node names, scrubbed strings, translated log offsets).
    let events_sha256 = export_events_file(
        record,
        options,
        &job_dir,
        redactor,
        &log_offset_maps,
        omissions,
    )?;

    // 3c2. Export numeric application metrics (`app_metrics.jsonl`, combining sidecar rows
    // and any live `slurm.extract` rules so extracted curves travel safely without raw logs).
    let app_metrics_sha256 = export_app_metrics_file(record, options, &job_dir, redactor)?;

    // 3d. Non-authoritative local annotations.jsonl: excluded by default, opt-in via `--include-annotations`.
    let annotations_path =
        runtime_job_root_for_record(record).join(tracked_paths::ANNOTATIONS_FILE_NAME);
    let annotations_sha256 = if options.include_annotations {
        export_annotations_file(record, options, &job_dir, redactor)?
    } else {
        if fs::symlink_metadata(&annotations_path).is_ok() {
            omissions.push(BundleOmission {
                job_id: Some(job_id.clone()),
                category: "annotations".to_string(),
                reason: "non-authoritative local triage annotations are excluded from publish-safe bundles by default"
                    .to_string(),
            });
        }
        None
    };

    // 3e. Exclude raw application phase marker files under phases/ by default.
    let phases_dir = runtime_job_root_for_record(record).join(tracked_paths::PHASES_DIR_NAME);
    if phases_dir.is_dir()
        && fs::read_dir(&phases_dir)
            .ok()
            .is_some_and(|mut entries| entries.next().is_some())
    {
        omissions.push(BundleOmission {
            job_id: Some(job_id.clone()),
            category: "phases".to_string(),
            reason: "raw application phase marker files are excluded from publish-safe bundles by default; validated phase transitions are preserved in events.jsonl"
                .to_string(),
        });
    }

    // 4. Export allowlisted metrics files (strictly excluding diagnostics & gpu_processes).
    let metrics_file_sha256 = export_metrics_dir(record, options, &job_dir, redactor, omissions)?;

    // 5. Export artifacts when requested & present.
    let artifact_manifest_sha256 =
        export_job_artifacts(record, options, &job_dir, redactor, omissions)?;

    // 7. Build redacted SubmissionRecord & write `.hpc-compose/jobs/<job_id>.json`.
    let exported_record = build_redacted_record(
        record,
        options,
        artifact_manifest_sha256.is_some(),
        redactor,
    );
    if record.config_snapshot_yaml.is_some() {
        omissions.push(BundleOmission {
            job_id: Some(job_id.clone()),
            category: "execution_configuration".into(),
            reason: if exported_record.config_snapshot_yaml.is_none() {
                "Private or unreadable configuration omitted."
            } else {
                "Only replay metadata and selected numeric settings are included. Commands, other environment values, hooks and preparation instructions are private."
            }.into(),
        });
    }
    let effective_config_sha256 = exported_record
        .config_snapshot_yaml
        .as_deref()
        .map(|s| sha256_bytes(s.as_bytes()));
    let record_out_path = jobs_dir.join(format!("{job_id}.json"));
    write_pretty_json(&record_out_path, &exported_record)?;
    let record_sha256 = sha256_file(&record_out_path)?;

    let entry = JobBundleReceiptEntry {
        job_id: job_id.clone(),
        submitted_at: record.submitted_at,
        record_sha256,
        effective_config_sha256,
        submitted_script_source_sha256: record.script_sha256.clone(),
        submitted_script_exported_sha256: None,
        submitted_script_redacted: false,
        host_facts_sha256,
        state_sha256,
        events_sha256,
        app_metrics_sha256,
        annotations_sha256,
        metrics_file_sha256,
        artifact_manifest_sha256,
        included_logs,
        source_git_sha: exported_record
            .provenance
            .as_ref()
            .and_then(|p| p.git.as_ref())
            .map(|g| g.sha.clone()),
        source_git_dirty: exported_record
            .provenance
            .as_ref()
            .and_then(|p| p.git.as_ref())
            .map(|g| g.dirty),
        source_content_hash: exported_record
            .provenance
            .as_ref()
            .and_then(|p| p.source_content_hash.clone()),
        service_images: exported_record
            .provenance
            .as_ref()
            .map(|p| p.image_digests.clone())
            .unwrap_or_default(),
        service_wraps: exported_record
            .provenance
            .as_ref()
            .map(|p| p.service_wraps.clone())
            .unwrap_or_default(),
    };

    Ok((exported_record, entry, run_state))
}

fn export_host_facts(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let source_path =
        host_facts_path_for_record_bounded(record, options.archive_boundary.as_deref());
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok(None);
    };
    let mut facts: HostFacts = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse host facts {}", source_path.display()))?;
    if let Some(nodelist) = facts.nodelist.as_deref() {
        facts.nodelist = Some(redactor.pseudonymize_nodelist(nodelist));
    }
    if let Some(primary) = facts.primary_node.as_deref() {
        facts.primary_node = Some(redactor.pseudonymize_hostname(primary));
    }
    if let Some(kernel) = facts.kernel.as_deref() {
        let (clean, _) = redactor.scrub_text(kernel, &options.known_secrets);
        facts.kernel = Some(clean);
    }
    let out_path = job_dir.join(tracked_paths::HOST_FACTS_FILE_NAME);
    write_pretty_json(&out_path, &facts)?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_annotations_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let source_path =
        runtime_job_root_for_record(record).join(tracked_paths::ANNOTATIONS_FILE_NAME);
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok(None);
    };
    let mut sanitized_lines = Vec::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(mut val) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
        sanitized_lines.push(serde_json::to_string(&val)?);
    }
    let out_path = job_dir.join(tracked_paths::ANNOTATIONS_FILE_NAME);
    let mut body = sanitized_lines.join("\n");
    if !body.is_empty() {
        body.push('\n');
    }
    secure_io::write_atomic(&out_path, body.as_bytes(), false).with_context(|| {
        format!(
            "failed to write exported annotations {}",
            out_path.display()
        )
    })?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_events_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    log_offset_maps: &BTreeMap<String, LogOffsetMap>,
    omissions: &mut Vec<BundleOmission>,
) -> Result<Option<String>> {
    let source_path = events_path_for_record_bounded(record, options.archive_boundary.as_deref());
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok(None);
    };
    let mut out_lines = Vec::new();
    let mut skipped_malformed = 0usize;
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut event: JobEvent = match serde_json::from_str(trimmed) {
            Ok(ev) => ev,
            Err(_) => {
                skipped_malformed += 1;
                continue;
            }
        };
        if let Some(node) = event.node.as_deref() {
            event.node = Some(redactor.pseudonymize_hostname(node));
        }
        for field in [
            &mut event.request_id,
            &mut event.stop_reason,
            &mut event.signal,
            &mut event.phase,
            &mut event.track,
        ] {
            if let Some(value) = field.as_deref() {
                *field = Some(redactor.scrub_text(value, &options.known_secrets).0);
            }
        }
        if options.include_logs
            && let (Some(service), Some(offset)) = (event.service.as_deref(), event.log_offset)
            && let Some(offset_map) = log_offset_maps.get(service)
        {
            event.log_offset = offset_map.translate(offset);
        }
        out_lines.push(serde_json::to_string(&event).with_context(|| {
            format!("failed to serialize redacted event for {}", record.job_id)
        })?);
    }
    if skipped_malformed > 0 {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "malformed_events".to_string(),
            reason: format!(
                "skipped {skipped_malformed} malformed/torn JSONL line(s) in events.jsonl during export"
            ),
        });
    }
    let body = if out_lines.is_empty() {
        String::new()
    } else {
        format!("{}\n", out_lines.join("\n"))
    };
    let out_path = job_dir.join(tracked_paths::EVENTS_FILE_NAME);
    secure_io::write_atomic(&out_path, body.as_bytes(), false)
        .with_context(|| format!("failed to write exported events {}", out_path.display()))?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_state_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<(Option<String>, ExportedJobRunState)> {
    let source_path = state_path_for_record_bounded(record, options.archive_boundary.as_deref());
    let Some(raw) = read_source_string_checked(&source_path, options.archive_boundary.as_deref())?
    else {
        return Ok((None, ExportedJobRunState::default()));
    };
    let mut val: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse state file {}", source_path.display()))?;
    let mut preserved_service_names: Vec<(usize, Option<String>, Option<String>)> = Vec::new();
    let mut preserved_top_enums: Vec<(&'static str, String)> = Vec::new();
    let mut preserved_service_enums: Vec<(usize, &'static str, String)> = Vec::new();
    let mut preserved_assertion_statuses: Vec<(usize, String)> = Vec::new();
    // Host aliases are restored after the free-text scrub below, which must
    // never map an alias a second time.
    let mut aliased_service_fields: Vec<(usize, &'static str, String)> = Vec::new();
    if let Some(obj) = val.as_object_mut() {
        for key in ["backend", "job_status", "lifecycle"] {
            if let Some(val) = obj.get(key).and_then(serde_json::Value::as_str) {
                preserved_top_enums.push((key, val.to_string()));
            }
        }
        if obj.get("resume_dir").is_some_and(|v| !v.is_null()) {
            let old = obj
                .get("resume_dir")
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_string();
            let _ = redactor.scrub_path_value(&old, "");
            obj.insert("resume_dir".to_string(), serde_json::Value::Null);
        }
        if obj.contains_key("supervisor_pid") {
            obj.insert("supervisor_pid".to_string(), serde_json::Value::Null);
        }
        if let Some(services) = obj
            .get_mut("services")
            .and_then(serde_json::Value::as_array_mut)
        {
            for (idx, svc) in services.iter_mut().enumerate() {
                let Some(sobj) = svc.as_object_mut() else {
                    continue;
                };
                preserved_service_names.push((
                    idx,
                    sobj.get("service_name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                    sobj.get("name")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string),
                ));
                for key in ["failure_policy_mode", "stop_reason", "placement_mode"] {
                    if let Some(val) = sobj.get(key).and_then(serde_json::Value::as_str) {
                        preserved_service_enums.push((idx, key, val.to_string()));
                    }
                }
                if let Some(status) = sobj
                    .get("assertions")
                    .and_then(serde_json::Value::as_object)
                    .and_then(|assertions| assertions.get("status"))
                    .and_then(serde_json::Value::as_str)
                {
                    preserved_assertion_statuses.push((idx, status.to_string()));
                }
                if sobj.contains_key("launcher_pid") {
                    sobj.insert("launcher_pid".to_string(), serde_json::Value::Null);
                }
                if sobj.contains_key("pid") {
                    sobj.insert("pid".to_string(), serde_json::Value::Null);
                }
                if let Some(nodelist) = sobj
                    .get("nodelist")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let pseudo = redactor.pseudonymize_nodelist(&nodelist);
                    aliased_service_fields.push((idx, "nodelist", pseudo.clone()));
                    sobj.insert("nodelist".to_string(), serde_json::Value::String(pseudo));
                }
                if let Some(node) = sobj
                    .get("first_failure_node")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let pseudo = redactor.pseudonymize_hostname(&node);
                    aliased_service_fields.push((idx, "first_failure_node", pseudo.clone()));
                    sobj.insert(
                        "first_failure_node".to_string(),
                        serde_json::Value::String(pseudo),
                    );
                }
                if let Some(log_path) = sobj
                    .get("log_path")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let base = Path::new(&log_path)
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("service.log");
                    let rel = format!(
                        "{}/{}/{}/{base}",
                        tracked_paths::METADATA_DIR_NAME,
                        record.job_id,
                        tracked_paths::LOGS_DIR_NAME
                    );
                    let clean = redactor.scrub_path_value(&log_path, &rel);
                    sobj.insert("log_path".to_string(), serde_json::Value::String(clean));
                }
            }
        }
    }
    scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
    // Preserve service identity and protocol enum tokens so archive replay joins
    // `state.json` cleanly even when a site identifier overlaps a protocol word.
    if let Some(obj) = val.as_object_mut() {
        for (key, value) in preserved_top_enums {
            obj.insert(key.to_string(), serde_json::Value::String(value));
        }
    }
    if let Some(services) = val
        .as_object_mut()
        .and_then(|obj| obj.get_mut("services"))
        .and_then(serde_json::Value::as_array_mut)
    {
        for (idx, svc_name, name) in preserved_service_names {
            if let Some(sobj) = services
                .get_mut(idx)
                .and_then(serde_json::Value::as_object_mut)
            {
                if let Some(svc_name) = svc_name {
                    sobj.insert(
                        "service_name".to_string(),
                        serde_json::Value::String(svc_name),
                    );
                }
                if let Some(name) = name {
                    sobj.insert("name".to_string(), serde_json::Value::String(name));
                }
            }
        }
        for (idx, key, value) in preserved_service_enums
            .into_iter()
            .chain(aliased_service_fields)
        {
            if let Some(sobj) = services
                .get_mut(idx)
                .and_then(serde_json::Value::as_object_mut)
            {
                sobj.insert(key.to_string(), serde_json::Value::String(value));
            }
        }
        for (idx, status) in preserved_assertion_statuses {
            if let Some(assertions) = services
                .get_mut(idx)
                .and_then(serde_json::Value::as_object_mut)
                .and_then(|sobj| sobj.get_mut("assertions"))
                .and_then(serde_json::Value::as_object_mut)
            {
                assertions.insert("status".to_string(), serde_json::Value::String(status));
            }
        }
    }
    let run_state = ExportedJobRunState {
        job_status: val
            .get("job_status")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string),
        job_started_at: val
            .get("job_started_at")
            .and_then(serde_json::Value::as_u64),
        job_finished_at: val
            .get("job_finished_at")
            .and_then(serde_json::Value::as_u64),
    };
    let out_path = job_dir.join(tracked_paths::STATE_FILE_NAME);
    write_pretty_json(&out_path, &val)?;
    Ok((Some(sha256_file(&out_path)?), run_state))
}

// 3c2 helper: export sanitized purely numeric app_metrics.jsonl.
fn export_app_metrics_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let boundary = options.archive_boundary.as_deref();
    let rows = super::app_metrics::materialize_wire_rows_for_export(record, boundary);
    if rows.is_empty() {
        return Ok(None);
    }
    let mut rendered = String::new();
    for row in rows {
        let mut val = serde_json::to_value(&row)?;
        scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
        rendered.push_str(&serde_json::to_string(&val)?);
        rendered.push('\n');
    }
    let out_path = job_dir.join(tracked_paths::APP_METRICS_FILE_NAME);
    secure_io::write_atomic(&out_path, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", out_path.display()))?;
    Ok(Some(sha256_bytes(rendered.as_bytes())))
}

fn export_metrics_dir(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<BTreeMap<String, String>> {
    let boundary = options.archive_boundary.as_deref();
    let source_dir = metrics_dir_for_record_bounded(record, boundary);
    let mut digests = BTreeMap::new();
    if !checked_source_dir(&source_dir, boundary)? {
        return Ok(digests);
    }

    if fs::symlink_metadata(source_dir.join("diagnostics")).is_ok() {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "diagnostics".to_string(),
            reason: "excluded by publish-safe allowlist (metrics/diagnostics/** may contain raw driver, fabric, or environment output)".to_string(),
        });
    }
    if fs::symlink_metadata(source_dir.join("gpu_processes.jsonl")).is_ok() {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "gpu_processes".to_string(),
            reason: "excluded by publish-safe allowlist (gpu_processes.jsonl may contain raw /proc/<pid>/cgroup paths and process names)".to_string(),
        });
    }

    let out_metrics_dir = job_dir.join(tracked_paths::METRICS_DIR_NAME);
    let mut created_dir = false;
    for &file_name in ALLOWLISTED_METRIC_FILES {
        let src = source_dir.join(file_name);
        let Some(raw) = read_source_string_checked(&src, boundary)? else {
            continue;
        };
        if !created_dir {
            fs::create_dir_all(&out_metrics_dir)
                .with_context(|| format!("failed to create {}", out_metrics_dir.display()))?;
            created_dir = true;
        }
        let dst = out_metrics_dir.join(file_name);
        let rendered = if file_name == "meta.json" {
            let mut val: serde_json::Value = serde_json::from_str(&raw)
                .with_context(|| format!("failed to parse {}", src.display()))?;
            if let Some(obj) = val.as_object_mut()
                && obj.contains_key("sampler_pid")
            {
                obj.insert("sampler_pid".to_string(), serde_json::Value::Null);
            }
            scrub_json_strings_recursive(&mut val, redactor, &options.known_secrets);
            let mut s = serde_json::to_string_pretty(&val)?;
            s.push('\n');
            s
        } else {
            let mut out = String::new();
            for line in raw.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                if let Ok(mut row) = serde_json::from_str::<serde_json::Value>(line) {
                    redact_metric_row(&mut row, file_name, redactor, &options.known_secrets);
                    out.push_str(&serde_json::to_string(&row)?);
                    out.push('\n');
                }
            }
            out
        };
        secure_io::write_atomic(&dst, rendered.as_bytes(), false)
            .with_context(|| format!("failed to write {}", dst.display()))?;
        digests.insert(file_name.to_string(), sha256_bytes(rendered.as_bytes()));
    }
    Ok(digests)
}

/// Maps one raw metric field value to its publish-safe alias.
type Pseudonymizer = fn(&mut PublishRedactor, &str) -> String;

/// Aliases the host (and, in `gpu.jsonl`, device) identity of one metric row,
/// then scrubs every other string field. The aliased fields never pass
/// through the free-text scrub: an alias that equals some raw name would be
/// mapped a second time there and merge distinct hosts or devices.
fn redact_metric_row(
    row: &mut serde_json::Value,
    file_name: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) {
    let Some(obj) = row.as_object_mut() else {
        scrub_json_strings_recursive(row, redactor, known_secrets);
        return;
    };
    let aliased_fields: &[(&str, Pseudonymizer)] = if file_name == "gpu.jsonl" {
        &[
            ("node", PublishRedactor::pseudonymize_hostname),
            ("parent_uuid", PublishRedactor::pseudonymize_gpu_uuid),
            ("uuid", PublishRedactor::pseudonymize_gpu_uuid),
        ]
    } else {
        &[("node", PublishRedactor::pseudonymize_hostname)]
    };
    for (key, pseudonymize) in aliased_fields {
        if let Some(value) = obj.get_mut(*key)
            && let Some(raw) = value.as_str()
        {
            *value = serde_json::Value::String(pseudonymize(redactor, raw));
        }
    }
    for (key, value) in obj.iter_mut() {
        if !aliased_fields.iter().any(|(aliased, _)| aliased == key) {
            scrub_json_strings_recursive(value, redactor, known_secrets);
        }
    }
}

fn export_job_artifacts(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<Option<String>> {
    let boundary = options.archive_boundary.as_deref();
    let manifest_src = artifact_manifest_path_for_record(record);
    let payload_src = artifact_payload_dir_for_record(record);
    let has_manifest = checked_source_regular_file(&manifest_src, boundary)?;
    let has_payload = checked_source_dir(&payload_src, boundary)?;
    if !has_manifest && !has_payload {
        return Ok(None);
    }
    if !options.include_artifacts {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "artifacts".to_string(),
            reason:
                "omitted by default (pass --include-artifacts to include collected job artifacts)"
                    .to_string(),
        });
        return Ok(None);
    }

    let out_artifacts_dir = job_dir.join(tracked_paths::ARTIFACTS_DIR_NAME);
    let out_payload_dir = out_artifacts_dir.join(tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME);
    fs::create_dir_all(&out_payload_dir)
        .with_context(|| format!("failed to create {}", out_payload_dir.display()))?;

    let copied_rel_paths = if has_payload {
        copy_regular_files_only(
            &payload_src,
            &out_payload_dir,
            &record.job_id,
            boundary,
            omissions,
        )?
    } else {
        BTreeSet::new()
    };

    if let Some(raw) = read_source_string_checked(&manifest_src, boundary)? {
        let mut manifest: ArtifactManifest = serde_json::from_str(&raw).with_context(|| {
            format!(
                "failed to parse artifact manifest {}",
                manifest_src.display()
            )
        })?;
        if let Some(resume_dir) = manifest.resume_dir.take() {
            let _ = redactor.scrub_path_value(&resume_dir.to_string_lossy(), "");
        }
        // Reconcile manifest entries against the files actually copied (dropping
        // skipped symlinks, nested `.env` files, unsupported filenames, or entries
        // whose payload directory is absent) and scrub host paths in matched/declared
        // source lists.
        manifest
            .copied_relative_paths
            .retain(|rel| copied_rel_paths.contains(&rel.replace('\\', "/")));
        manifest
            .file_digests
            .retain(|rel, _| copied_rel_paths.contains(&rel.replace('\\', "/")));
        for bundle in manifest.bundles.values_mut() {
            bundle
                .copied_relative_paths
                .retain(|rel| copied_rel_paths.contains(&rel.replace('\\', "/")));
            bundle
                .matched_source_paths
                .retain(|p| !is_excluded_dotenv_path(Path::new(p)));
            for path in &mut bundle.matched_source_paths {
                *path = redactor.scrub_text(path, &options.known_secrets).0;
            }
            for pat in &mut bundle.declared_source_patterns {
                *pat = redactor.scrub_text(pat, &options.known_secrets).0;
            }
            for warning in &mut bundle.warnings {
                *warning = redactor.scrub_text(warning, &options.known_secrets).0;
            }
        }
        manifest
            .matched_source_paths
            .retain(|p| !is_excluded_dotenv_path(Path::new(p)));
        for path in &mut manifest.matched_source_paths {
            *path = redactor.scrub_text(path, &options.known_secrets).0;
        }
        for pat in &mut manifest.declared_source_patterns {
            *pat = redactor.scrub_text(pat, &options.known_secrets).0;
        }
        for warning in &mut manifest.warnings {
            let (clean, _) = redactor.scrub_text(warning, &options.known_secrets);
            *warning = clean;
        }
        let manifest_dst = out_artifacts_dir.join(tracked_paths::ARTIFACT_MANIFEST_FILE_NAME);
        write_pretty_json(&manifest_dst, &manifest)?;
        Ok(Some(sha256_file(&manifest_dst)?))
    } else {
        Ok(None)
    }
}

fn is_excluded_dotenv_name(name: &str) -> bool {
    name == ".env" || name.starts_with(".env.")
}

fn is_excluded_dotenv_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(is_excluded_dotenv_name)
}

fn has_unsupported_bundle_name_chars(name: &str) -> bool {
    name.contains('\\') || name.contains('\n') || name.contains('\r')
}

fn copy_regular_files_only(
    src_root: &Path,
    dst_root: &Path,
    job_id: &str,
    boundary: Option<&Path>,
    omissions: &mut Vec<BundleOmission>,
) -> Result<BTreeSet<String>> {
    fn walk(
        base: &Path,
        current: &Path,
        dst_root: &Path,
        job_id: &str,
        boundary: Option<&Path>,
        omissions: &mut Vec<BundleOmission>,
        copied: &mut BTreeSet<String>,
    ) -> Result<()> {
        let mut entries: Vec<PathBuf> = fs::read_dir(current)
            .with_context(|| format!("failed to read {}", current.display()))?
            .collect::<std::io::Result<Vec<_>>>()?
            .into_iter()
            .map(|e| e.path())
            .collect();
        entries.sort();
        for path in entries {
            let meta = fs::symlink_metadata(&path)
                .with_context(|| format!("failed to stat {}", path.display()))?;
            let rel = path.strip_prefix(base).expect("path under base");
            let file_name = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if meta.file_type().is_symlink() {
                omissions.push(BundleOmission {
                    job_id: Some(job_id.to_string()),
                    category: "artifact_symlink".to_string(),
                    reason: format!(
                        "skipped symlink {} in artifacts payload to prevent archive escape",
                        rel.display()
                    ),
                });
                continue;
            }
            if has_unsupported_bundle_name_chars(&file_name) {
                omissions.push(BundleOmission {
                    job_id: Some(job_id.to_string()),
                    category: "unsafe_artifact_filename".to_string(),
                    reason: format!(
                        "skipped artifact {:?} with unsupported filename character (backslash or newline)",
                        rel.display()
                    ),
                });
                continue;
            }
            if is_excluded_dotenv_name(&file_name) {
                omissions.push(BundleOmission {
                    job_id: Some(job_id.to_string()),
                    category: "dotenv".to_string(),
                    reason: format!(
                        "excluded dotenv file {} inside artifacts payload under publish-safe policy",
                        rel.display()
                    ),
                });
                continue;
            }
            if let Some(root) = boundary
                && !path_within_boundary(&path, Some(root))
            {
                bail!(
                    "refusing to copy artifact {} outside archive boundary {}",
                    path.display(),
                    root.display()
                );
            }
            let target = dst_root.join(rel);
            if meta.is_dir() {
                fs::create_dir_all(&target)
                    .with_context(|| format!("failed to create {}", target.display()))?;
                walk(base, &path, dst_root, job_id, boundary, omissions, copied)?;
            } else if meta.is_file() {
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::copy(&path, &target).with_context(|| {
                    format!(
                        "failed to copy artifact {} to {}",
                        path.display(),
                        target.display()
                    )
                })?;
                copied.insert(rel.to_string_lossy().replace('\\', "/"));
            }
        }
        Ok(())
    }
    let mut copied = BTreeSet::new();
    walk(
        src_root,
        src_root,
        dst_root,
        job_id,
        boundary,
        omissions,
        &mut copied,
    )?;
    Ok(copied)
}

#[derive(Debug, Clone)]
struct LogLineOffsetEntry {
    orig_start: u64,
    orig_end: u64,
    new_start: u64,
    unchanged: bool,
}

#[derive(Debug, Clone, Default)]
struct LogOffsetMap {
    orig_total_len: u64,
    new_total_len: u64,
    lines: Vec<LogLineOffsetEntry>,
}

impl LogOffsetMap {
    fn translate(&self, orig_offset: u64) -> Option<u64> {
        if orig_offset == self.orig_total_len {
            return Some(self.new_total_len);
        }
        if orig_offset > self.orig_total_len {
            return None;
        }
        let idx = self
            .lines
            .partition_point(|entry| entry.orig_end <= orig_offset);
        let entry = self.lines.get(idx)?;
        if orig_offset < entry.orig_start || orig_offset >= entry.orig_end {
            return None;
        }
        if orig_offset == entry.orig_start {
            Some(entry.new_start)
        } else if entry.unchanged {
            Some(
                entry
                    .new_start
                    .saturating_add(orig_offset - entry.orig_start),
            )
        } else {
            // Offset points inside a line whose byte length/content was
            // rewritten by redaction; omit rather than pointing to wrong bytes.
            None
        }
    }
}

fn scrub_log_line(
    line_body: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> String {
    let trimmed = line_body.trim();
    if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
        || (trimmed.starts_with('[') && trimmed.ends_with(']')))
        && let Ok(mut val) = serde_json::from_str::<serde_json::Value>(trimmed)
    {
        if scrub_json_strings_recursive(&mut val, redactor, known_secrets) {
            if let Ok(serialized) = serde_json::to_string(&val) {
                return serialized;
            }
        } else {
            return line_body.to_string();
        }
    }
    redactor.scrub_text(line_body, known_secrets).0
}

fn scrub_log_bytes_with_offset_map(
    raw_bytes: &[u8],
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> (Vec<u8>, LogOffsetMap) {
    let mut out = Vec::with_capacity(raw_bytes.len());
    let mut lines = Vec::new();
    let mut pos = 0usize;
    while pos < raw_bytes.len() {
        let orig_start = pos;
        let line_end = raw_bytes[pos..]
            .iter()
            .position(|&b| b == b'\n')
            .map_or(raw_bytes.len(), |rel| pos + rel + 1);
        let raw_slice = &raw_bytes[orig_start..line_end];
        let (body_slice, eol_slice) = if raw_slice.ends_with(b"\r\n") {
            (&raw_slice[..raw_slice.len() - 2], &b"\r\n"[..])
        } else if raw_slice.ends_with(b"\n") {
            (&raw_slice[..raw_slice.len() - 1], &b"\n"[..])
        } else {
            (raw_slice, &b""[..])
        };
        let body_text = String::from_utf8_lossy(body_slice);
        let scrubbed_body = scrub_log_line(&body_text, redactor, known_secrets);
        let new_start = out.len();
        out.extend_from_slice(scrubbed_body.as_bytes());
        out.extend_from_slice(eol_slice);
        let unchanged = out[new_start..] == *raw_slice;
        lines.push(LogLineOffsetEntry {
            orig_start: orig_start as u64,
            orig_end: line_end as u64,
            new_start: new_start as u64,
            unchanged,
        });
        pos = line_end;
    }
    let map = LogOffsetMap {
        orig_total_len: raw_bytes.len() as u64,
        new_total_len: out.len() as u64,
        lines,
    };
    (out, map)
}

fn resolve_resume_log_dir(record: &SubmissionRecord, boundary: Option<&Path>) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    let raw_log_dir = log_dir_for_record(record);
    if raw_log_dir == default_logs {
        latest_or_attempt_child_bounded(&job_root, boundary, tracked_paths::LOGS_DIR_NAME)
    } else {
        raw_log_dir
    }
}

fn resolve_resume_service_log_path(
    record: &SubmissionRecord,
    raw_path: &Path,
    resolved_log_dir: &Path,
) -> PathBuf {
    let job_root = runtime_job_root_for_record(record);
    let default_logs = job_root.join(tracked_paths::LOGS_DIR_NAME);
    if resolved_log_dir != default_logs
        && let Ok(rel) = raw_path.strip_prefix(&default_logs)
        && rel.components().all(|c| matches!(c, Component::Normal(_)))
        && !rel.as_os_str().is_empty()
    {
        return resolved_log_dir.join(rel);
    }
    raw_path.to_path_buf()
}

fn export_job_logs(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<(Vec<String>, BTreeMap<String, LogOffsetMap>)> {
    // Notebook logs can contain a complete connection URL even after the
    // launch token has been removed from the tracked diagnostic record.
    if record.kind == SubmissionKind::Notebook {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "logs".into(),
            reason: "notebook logs may contain private connection credentials".into(),
        });
        return Ok((Vec::new(), BTreeMap::new()));
    }
    let boundary = options.archive_boundary.as_deref();
    let log_dir = resolve_resume_log_dir(record, boundary);
    let batch_log_present = checked_source_regular_file(&record.batch_log, boundary)?;
    let mut service_log_sources: Vec<(String, String, PathBuf)> = Vec::new();
    for (svc_name, path) in &record.service_logs {
        let resolved = resolve_resume_service_log_path(record, path, &log_dir);
        if checked_source_regular_file(&resolved, boundary)?
            && let Some(name) = resolved.file_name().and_then(|n| n.to_str())
        {
            service_log_sources.push((svc_name.clone(), name.to_string(), resolved));
        }
    }
    let has_log_dir_entries = checked_source_dir(&log_dir, boundary)?
        && fs::read_dir(&log_dir)
            .ok()
            .is_some_and(|mut it| it.next().is_some());
    let has_any_log = batch_log_present || !service_log_sources.is_empty() || has_log_dir_entries;

    if !has_any_log {
        return Ok((Vec::new(), BTreeMap::new()));
    }
    if !options.include_logs {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "logs".to_string(),
            reason: "omitted by default (pass --include-logs to include secret-scrubbed logs)"
                .to_string(),
        });
        return Ok((Vec::new(), BTreeMap::new()));
    }

    let out_logs_dir = job_dir.join(tracked_paths::LOGS_DIR_NAME);
    fs::create_dir_all(&out_logs_dir)
        .with_context(|| format!("failed to create {}", out_logs_dir.display()))?;

    let mut sources: BTreeMap<String, PathBuf> = BTreeMap::new();
    let mut services_by_file: BTreeMap<String, Vec<String>> = BTreeMap::new();
    if batch_log_present && let Some(name) = record.batch_log.file_name().and_then(|n| n.to_str()) {
        sources.insert(name.to_string(), record.batch_log.clone());
    }
    for (svc_name, file_name, path) in service_log_sources {
        sources.insert(file_name.clone(), path);
        services_by_file
            .entry(file_name)
            .or_default()
            .push(svc_name);
    }

    let mut included = Vec::new();
    let mut offset_maps: BTreeMap<String, LogOffsetMap> = BTreeMap::new();
    for (name, src) in sources {
        let Some(raw_bytes) = read_source_bytes_checked(&src, boundary)? else {
            continue;
        };
        let (scrubbed_bytes, offset_map) =
            scrub_log_bytes_with_offset_map(&raw_bytes, redactor, &options.known_secrets);
        let dst = out_logs_dir.join(&name);
        secure_io::write_atomic(&dst, &scrubbed_bytes, false)
            .with_context(|| format!("failed to write scrubbed log {}", dst.display()))?;
        if let Some(svcs) = services_by_file.get(&name) {
            for svc in svcs {
                offset_maps.insert(svc.clone(), offset_map.clone());
            }
        }
        included.push(name);
    }
    Ok((included, offset_maps))
}

fn build_redacted_record(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    artifacts_included: bool,
    redactor: &mut PublishRedactor,
) -> SubmissionRecord {
    let mut out = record.clone();
    let compose_name = record
        .compose_file
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("compose.yaml");
    out.compose_file = PathBuf::from(
        redactor.scrub_path_value(&record.compose_file.to_string_lossy(), compose_name),
    );
    out.overlay_files = record
        .overlay_files
        .iter()
        .enumerate()
        .map(|(index, path)| {
            let fallback = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(ToString::to_string)
                .unwrap_or_else(|| format!("overlay-{index}.yaml"));
            PathBuf::from(redactor.scrub_path_value(&path.to_string_lossy(), &fallback))
        })
        .collect();
    out.submit_dir =
        PathBuf::from(redactor.scrub_path_value(&record.submit_dir.to_string_lossy(), "."));
    out.script_path = PathBuf::from(
        redactor.scrub_path_value(&record.script_path.to_string_lossy(), "hpc-compose.sbatch"),
    );
    out.archived_script_path = None;
    out.cache_dir = PathBuf::from(
        redactor.scrub_path_value(&record.cache_dir.to_string_lossy(), "<redacted-cache-dir>"),
    );
    out.runtime_root = Some(PathBuf::from(tracked_paths::METADATA_DIR_NAME));
    let batch_base = record
        .batch_log
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("hpc-compose.out");
    let batch_rel = format!(
        "{}/{}/{}/{batch_base}",
        tracked_paths::METADATA_DIR_NAME,
        record.job_id,
        tracked_paths::LOGS_DIR_NAME
    );
    out.batch_log =
        PathBuf::from(redactor.scrub_path_value(&record.batch_log.to_string_lossy(), &batch_rel));
    out.batch_log_managed = false;
    out.service_logs = record
        .service_logs
        .iter()
        .map(|(svc, path)| {
            let base = path
                .file_name()
                .and_then(|n| n.to_str())
                .map(String::from)
                .unwrap_or_else(|| tracked_paths::log_file_name_for_service(svc));
            let rel = format!(
                "{}/{}/{}/{base}",
                tracked_paths::METADATA_DIR_NAME,
                record.job_id,
                tracked_paths::LOGS_DIR_NAME
            );
            let scrubbed = redactor.scrub_path_value(&path.to_string_lossy(), &rel);
            (svc.clone(), PathBuf::from(scrubbed))
        })
        .collect();
    if let Some(old_export) = record.artifact_export_dir.as_deref() {
        let replacement = if artifacts_included {
            format!(
                "{}/{}/{}/{}",
                tracked_paths::METADATA_DIR_NAME,
                record.job_id,
                tracked_paths::ARTIFACTS_DIR_NAME,
                tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME
            )
        } else {
            "<redacted-artifacts-dir>".to_string()
        };
        let clean = redactor.scrub_path_value(old_export, &replacement);
        out.artifact_export_dir = artifacts_included.then_some(clean);
    }
    if let Some(old_resume) = record.resume_dir.as_ref() {
        let _ = redactor.scrub_path_value(&old_resume.to_string_lossy(), "");
        out.resume_dir = None;
    }
    out.command_override = None;
    // Scrub host-identifying cached artifact paths (absolute cache/scratch paths).
    out.cached_artifacts = record
        .cached_artifacts
        .iter()
        .map(|path| {
            let base = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("artifact");
            let replacement = format!("<redacted-cache-dir>/{base}");
            PathBuf::from(redactor.scrub_path_value(&path.to_string_lossy(), &replacement))
        })
        .collect();
    // Pseudonymize cluster profile name so site/cluster identity does not leak.
    out.cluster_profile = record
        .cluster_profile
        .as_deref()
        .map(|profile| redactor.pseudonymize_identifier(RedactKind::ClusterProfile, profile));
    // Scrub local host paths and potentially sensitive branch strings in provenance
    // while retaining content digests, tool versions, commit SHAs, and remote OCI refs.
    if let Some(prov) = out.provenance.as_mut() {
        if let Some(git) = prov.git.as_mut() {
            git.branch = None;
        }
        for (svc, image_ref) in &mut prov.image_refs {
            if !super::model::public_image_reference(image_ref) {
                let replacement = format!("<redacted-image:{svc}>");
                *image_ref = redactor.scrub_path_value(image_ref, &replacement);
            } else {
                *image_ref = redactor.scrub_text(image_ref, &options.known_secrets).0;
            }
        }
        let scrubbed_staged: BTreeMap<String, String> = prov
            .staged_inputs
            .iter()
            .map(|(uri, digest)| {
                let clean_uri = redactor.pseudonymize_identifier(RedactKind::StagedInput, uri);
                let clean_digest = redactor.scrub_text(digest, &options.known_secrets).0;
                (clean_uri, clean_digest)
            })
            .collect();
        prov.staged_inputs = scrubbed_staged;
        for wrap in prov.service_wraps.values_mut() {
            wrap.label = super::provenance::wrap_tool_label(&wrap.label);
        }
    }
    if let Some(lineage) = out.lineage.as_mut()
        && let Some(parent_compose) = lineage.parent_compose_file.as_ref()
    {
        let base = parent_compose
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("compose.yaml");
        let clean = redactor.scrub_path_value(&parent_compose.to_string_lossy(), base);
        lineage.parent_compose_file = Some(PathBuf::from(clean));
    }
    out.config_snapshot_yaml = record
        .config_snapshot_yaml
        .as_deref()
        .filter(|_| record.kind == SubmissionKind::Main)
        .and_then(|snapshot| {
            redact_config_snapshot_yaml(snapshot, redactor, &options.known_secrets)
        });
    out
}

/// Retain the resource, topology and phase fields consumed by offline
/// analysis. A legacy config may contain an old credential under an arbitrary
/// environment key. Neither today's environment nor a text scan can identify it.
fn redact_config_snapshot_yaml(
    raw_yaml: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> Option<String> {
    use serde_norway::Value;
    let mut doc: Value = serde_norway::from_str(raw_yaml).ok()?;
    redact_yaml_value(&mut doc, known_secrets, false);
    let root = doc.as_mapping_mut()?;
    root.retain(|key, _| {
        matches!(
            key.as_str(),
            Some("name" | "runtime" | "x-slurm" | "slurm" | "services")
        )
    });
    if let Some(runtime) = root.get_mut("runtime") {
        runtime
            .as_mapping_mut()?
            .retain(|key, _| matches!(key.as_str(), Some("backend" | "gpu")));
    }
    let resource = |key: &Value| {
        matches!(
            key.as_str(),
            Some(
                "nodes"
                    | "ntasks"
                    | "ntasks_per_node"
                    | "cpus_per_task"
                    | "mem"
                    | "gres"
                    | "gpus"
                    | "gpus_per_node"
                    | "gpus_per_task"
                    | "cpus_per_gpu"
                    | "mem_per_gpu"
                    | "gpu_bind"
                    | "cpu_bind"
                    | "mem_bind"
                    | "distribution"
                    | "hint"
                    | "parallelism"
            )
        )
    };
    // Site identifier aliases are restored after the free-text scrub below,
    // which must never map an alias a second time.
    let mut aliased_slurm_fields: Vec<(&'static str, &'static str, Value)> = Vec::new();
    for section in ["slurm", "x-slurm"] {
        let Some(slurm) = root.get_mut(section) else {
            continue;
        };
        let slurm = slurm.as_mapping_mut()?;
        slurm.retain(|key, _| {
            resource(key)
                || matches!(
                    key.as_str(),
                    Some(
                        "resources"
                            | "job_name"
                            | "account"
                            | "partition"
                            | "qos"
                            | "reservation"
                            | "time"
                            | "array"
                            | "requeue"
                            | "cache_dir"
                            | "metrics"
                            | "watchdog"
                            | "complete_on"
                            | "phases"
                            | "extract"
                            | "teardown_grace"
                            | "teardown_grace_seconds"
                    )
                )
        });
        for (field, kind) in [
            ("account", RedactKind::Account),
            ("partition", RedactKind::Partition),
            ("qos", RedactKind::Qos),
            ("reservation", RedactKind::Reservation),
        ] {
            pseudonymize_yaml_str_field(slurm, field, kind, redactor);
            if let Some(alias) = slurm.get(field) {
                aliased_slurm_fields.push((section, field, alias.clone()));
            }
        }
        scrub_yaml_path_field(slurm, "cache_dir", "<redacted-cache-dir>", redactor);
        if let Some(phases) = slurm.get_mut("phases") {
            if let Some(entries) = phases.as_sequence_mut() {
                for phase in entries {
                    for trigger in ["enter", "exit"] {
                        if let Some(pattern) =
                            phase.get_mut(trigger).and_then(|t| t.get_mut("pattern"))
                        {
                            *pattern = Value::String(REDACTED_PLACEHOLDER.into());
                        }
                    }
                }
            } else {
                slurm.remove("phases");
            }
        }
        if let Some(extract) = slurm.get_mut("extract") {
            if let Some(rules) = extract.as_sequence_mut() {
                for rule in rules {
                    if let Some(pattern) = rule.get_mut("pattern") {
                        *pattern = Value::String(REDACTED_PLACEHOLDER.into());
                    }
                }
            } else {
                slurm.remove("extract");
            }
        }
    }
    if let Some(services) = root.get_mut("services") {
        for (name, service) in services.as_mapping_mut()?.iter_mut() {
            let service = service.as_mapping_mut()?;
            service.retain(|key, _| {
                matches!(
                    key.as_str(),
                    Some(
                        "depends_on"
                            | "image"
                            | "readiness"
                            | "slurm"
                            | "x-slurm"
                            | "environment"
                            | "wrap"
                    )
                )
            });
            if let Some(wrap) = service.get_mut("wrap") {
                let first_token = match wrap {
                    Value::Sequence(items) => items.first().and_then(Value::as_str),
                    Value::String(raw) => raw.split_whitespace().next(),
                    _ => None,
                };
                let label = first_token
                    .map(super::provenance::wrap_tool_label)
                    .filter(|label| !label.is_empty())
                    .unwrap_or_else(|| "wrapper".to_string());
                let placeholder = format!("<redacted-wrap:{label}>");
                if let Some(token) = first_token {
                    redactor.scrub_path_value(token, &placeholder);
                }
                *wrap = Value::Sequence(vec![Value::String(placeholder)]);
            }
            if let Some(readiness) = service.get_mut("readiness") {
                let keep = readiness.as_mapping_mut().is_some_and(|map| {
                    // Retain only redaction-safe structural fields (never URLs,
                    // log regex patterns, or probe commands that could contain
                    // hostnames or secrets).
                    map.retain(|k, _| {
                        matches!(
                            k.as_str(),
                            Some(
                                "type"
                                    | "port"
                                    | "duration"
                                    | "seconds"
                                    | "status_code"
                                    | "timeout"
                                    | "timeout_seconds"
                            )
                        )
                    });
                    map.get("type").and_then(Value::as_str).is_some()
                });
                if !keep {
                    service.remove("readiness");
                }
            }
            if let Some(environment) = service.get_mut("environment") {
                let keep = environment.as_mapping_mut().is_some_and(|settings| {
                    settings.retain(|name, value| {
                        let Some(name) = name.as_str() else {
                            return false;
                        };
                        let number = value
                            .as_str()
                            .map(str::to_owned)
                            .or_else(|| value.as_f64().map(|n| n.to_string()));
                        number.is_some_and(|v| super::model::public_numeric_setting(name, &v))
                    });
                    !settings.is_empty()
                });
                if !keep {
                    service.remove("environment");
                }
            }
            for section in ["slurm", "x-slurm"] {
                if let Some(slurm) = service.get_mut(section) {
                    slurm.as_mapping_mut()?.retain(|key, _| {
                        resource(key)
                            || matches!(
                                key.as_str(),
                                Some("failure_policy" | "placement" | "time_limit")
                            )
                    });
                }
            }
            if let Some(image) = service.get_mut("image")
                && let Some(raw) = image.as_str()
                && !super::model::public_image_reference(raw)
            {
                let name = name.as_str()?;
                *image = Value::String(
                    redactor.scrub_path_value(raw, &format!("<redacted-image:{name}>")),
                );
            }
        }
    }
    scrub_yaml_strings_recursive(&mut doc, redactor, known_secrets);
    for (section, field, alias) in aliased_slurm_fields {
        if let Some(slurm) = doc.get_mut(section).and_then(Value::as_mapping_mut) {
            slurm.insert(Value::String(field.to_string()), alias);
        }
    }
    serde_norway::to_string(&doc).ok()
}

fn pseudonymize_yaml_str_field(
    map: &mut serde_norway::Mapping,
    key: &str,
    kind: RedactKind,
    redactor: &mut PublishRedactor,
) {
    let k = serde_norway::Value::String(key.to_string());
    if let Some(val) = map.get_mut(&k)
        && let Some(raw) = val.as_str().map(str::to_string)
        && !raw.trim().is_empty()
    {
        *val = serde_norway::Value::String(redactor.pseudonymize_identifier(kind, &raw));
    }
}

fn scrub_yaml_path_field(
    map: &mut serde_norway::Mapping,
    key: &str,
    replacement: &str,
    redactor: &mut PublishRedactor,
) {
    let k = serde_norway::Value::String(key.to_string());
    if let Some(val) = map.get_mut(&k)
        && let Some(raw) = val.as_str().map(str::to_string)
        && !raw.trim().is_empty()
    {
        *val = serde_norway::Value::String(redactor.scrub_path_value(&raw, replacement));
    }
}

fn scrub_yaml_strings_recursive(
    value: &mut serde_norway::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) {
    match value {
        serde_norway::Value::String(s) => {
            *s = redactor.scrub_text(s, known_secrets).0;
        }
        serde_norway::Value::Sequence(items) => {
            for item in items {
                scrub_yaml_strings_recursive(item, redactor, known_secrets);
            }
        }
        serde_norway::Value::Mapping(entries) => {
            for (_, v) in entries.iter_mut() {
                scrub_yaml_strings_recursive(v, redactor, known_secrets);
            }
        }
        serde_norway::Value::Tagged(t) => {
            scrub_yaml_strings_recursive(&mut t.value, redactor, known_secrets);
        }
        _ => {}
    }
}

fn scrub_json_strings_recursive(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    match value {
        serde_json::Value::String(s) => {
            let (clean, changed) = redactor.scrub_text(s, known_secrets);
            let modified = changed > 0 || clean != *s;
            *s = clean;
            modified
        }
        serde_json::Value::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |= scrub_json_strings_recursive(item, redactor, known_secrets);
            }
            changed
        }
        serde_json::Value::Object(entries) => {
            let mut changed = false;
            for (_, v) in entries.iter_mut() {
                changed |= scrub_json_strings_recursive(v, redactor, known_secrets);
            }
            changed
        }
        _ => false,
    }
}

fn verify_archive_replay_in_dir(
    bundle_dir: &Path,
    jobs: &[JobBundleReceiptEntry],
) -> Result<Vec<String>> {
    let canonical_root = fs::canonicalize(bundle_dir).with_context(|| {
        format!(
            "failed to canonicalize bundle root {}",
            bundle_dir.display()
        )
    })?;
    let mut replayed = Vec::with_capacity(jobs.len());
    for entry in jobs {
        let record = load_submission_record_from_archive_root(&canonical_root, Some(&entry.job_id))
            .with_context(|| {
                format!(
                    "bundle replay check failed loading job {} from {}",
                    entry.job_id,
                    bundle_dir.display()
                )
            })?;
        if entry.events_sha256.is_some() {
            let events_report = load_job_events_bounded(
                &record,
                &JobEventsQuery::default(),
                Some(&canonical_root),
            )?;
            if !events_report.present {
                bail!(
                    "bundle replay check failed: receipt records events_sha256 for job {} but events.jsonl is missing",
                    entry.job_id
                );
            }
            if events_report.skipped_jsonl_lines > 0 {
                bail!(
                    "bundle replay check failed: job {} events.jsonl has {} malformed line(s)",
                    entry.job_id,
                    events_report.skipped_jsonl_lines
                );
            }
            let mut prev_seq = 0_u64;
            for ev in &events_report.events {
                if ev.seq <= prev_seq {
                    bail!(
                        "bundle replay check failed: job {} events.jsonl has non-monotonic seq {} after {}",
                        entry.job_id,
                        ev.seq,
                        prev_seq
                    );
                }
                prev_seq = ev.seq;
            }
        }
        replayed.push(record.job_id);
    }
    Ok(replayed)
}

/// Verifies an exported publish-safe bundle offline: checks `SHA256SUMS` for
/// every file, validates `bundle-receipt.json` & `redaction-report.json`, checks
/// receipt SHA-256 bindings, and executes read-only `--archive-root` replay.
pub fn verify_run_bundle(bundle_dir: &Path) -> Result<RunBundleVerifyReport> {
    if !bundle_dir.is_dir() {
        bail!(
            "bundle directory {} does not exist or is not a directory",
            bundle_dir.display()
        );
    }
    const MAX_CHECKSUMS_FILE_BYTES: u64 = 16 * 1024 * 1024;
    let checksums_path = bundle_dir.join(CHECKSUMS_FILE_NAME);
    let checksums_meta = fs::symlink_metadata(&checksums_path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            anyhow::anyhow!(
                "bundle {} is missing {}",
                bundle_dir.display(),
                CHECKSUMS_FILE_NAME
            )
        } else {
            anyhow::Error::new(err)
                .context(format!("failed to inspect {}", checksums_path.display()))
        }
    })?;
    if checksums_meta.file_type().is_symlink() {
        bail!(
            "bundle contains disallowed symlink at {}",
            CHECKSUMS_FILE_NAME
        );
    }
    if !checksums_meta.file_type().is_file() {
        bail!("bundle {} is not a regular file", CHECKSUMS_FILE_NAME);
    }
    if checksums_meta.len() > MAX_CHECKSUMS_FILE_BYTES {
        bail!(
            "bundle {} exceeds maximum allowed size ({} > {} bytes)",
            CHECKSUMS_FILE_NAME,
            checksums_meta.len(),
            MAX_CHECKSUMS_FILE_BYTES
        );
    }
    let mut checksums_raw = String::new();
    let handle = File::open(&checksums_path)
        .with_context(|| format!("failed to open {}", checksums_path.display()))?;
    handle
        .take(MAX_CHECKSUMS_FILE_BYTES + 1)
        .read_to_string(&mut checksums_raw)
        .with_context(|| format!("failed to read {}", checksums_path.display()))?;
    if checksums_raw.len() as u64 > MAX_CHECKSUMS_FILE_BYTES {
        bail!(
            "bundle {} exceeds maximum allowed size ({} bytes)",
            CHECKSUMS_FILE_NAME,
            MAX_CHECKSUMS_FILE_BYTES
        );
    }
    let mut expected_digests: BTreeMap<String, String> = BTreeMap::new();
    for (idx, line) in checksums_raw.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let Some((digest, rel)) = line.split_once("  ") else {
            bail!(
                "malformed {} entry at line {} (expected '<sha256>  <path>')",
                CHECKSUMS_FILE_NAME,
                idx + 1
            );
        };
        validate_safe_relative_path(rel)?;
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            bail!(
                "invalid SHA-256 digest in {} at line {}",
                CHECKSUMS_FILE_NAME,
                idx + 1
            );
        }
        if expected_digests
            .insert(rel.to_string(), digest.to_ascii_lowercase())
            .is_some()
        {
            bail!("duplicate path '{}' in {}", rel, CHECKSUMS_FILE_NAME);
        }
    }

    let actual_files = collect_bundle_relative_files(bundle_dir)?;
    let actual_set: BTreeSet<String> = actual_files.into_iter().collect();
    let expected_set: BTreeSet<String> = expected_digests.keys().cloned().collect();
    if actual_set != expected_set {
        let missing: Vec<_> = expected_set.difference(&actual_set).cloned().collect();
        let extra: Vec<_> = actual_set.difference(&expected_set).cloned().collect();
        bail!(
            "bundle file list does not match {} (missing: {:?}, unexpected: {:?})",
            CHECKSUMS_FILE_NAME,
            missing,
            extra
        );
    }

    for (rel, expected) in &expected_digests {
        let full = bundle_dir.join(rel);
        let meta = fs::symlink_metadata(&full)
            .with_context(|| format!("failed to stat {}", full.display()))?;
        if meta.file_type().is_symlink() {
            bail!("bundle contains disallowed symlink at {rel}");
        }
        let actual = sha256_file(&full)?;
        if actual != *expected {
            bail!(
                "SHA-256 mismatch for {}: expected {}, observed {}",
                rel,
                expected,
                actual
            );
        }
    }

    let receipt_path = bundle_dir.join(RECEIPT_FILE_NAME);
    let receipt: RunBundleReceipt = serde_json::from_str(
        &fs::read_to_string(&receipt_path)
            .with_context(|| format!("failed to read {}", receipt_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", receipt_path.display()))?;
    if receipt.schema_version != BUNDLE_RECEIPT_SCHEMA_VERSION {
        bail!(
            "unsupported {} schema_version {} (expected {})",
            RECEIPT_FILE_NAME,
            receipt.schema_version,
            BUNDLE_RECEIPT_SCHEMA_VERSION
        );
    }

    let report_path = bundle_dir.join(REDACTION_REPORT_FILE_NAME);
    let report: RedactionReport = serde_json::from_str(
        &fs::read_to_string(&report_path)
            .with_context(|| format!("failed to read {}", report_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", report_path.display()))?;
    if report.schema_version != REDACTION_REPORT_SCHEMA_VERSION {
        bail!(
            "unsupported {} schema_version {} (expected {})",
            REDACTION_REPORT_FILE_NAME,
            report.schema_version,
            REDACTION_REPORT_SCHEMA_VERSION
        );
    }

    // Verify optional report.html receipt binding symmetrically.
    if let Some(report_sha) = receipt.report_html_sha256.as_deref() {
        if !receipt.report_included {
            bail!(
                "{} records report_html_sha256 while report_included=false",
                RECEIPT_FILE_NAME
            );
        }
        verify_receipt_binding(&expected_digests, REPORT_FILE_NAME, report_sha)?;
    } else if receipt.report_included {
        if !expected_digests.contains_key(REPORT_FILE_NAME) {
            bail!(
                "{} declares report_included=true, but {} is missing from {}",
                RECEIPT_FILE_NAME,
                REPORT_FILE_NAME,
                CHECKSUMS_FILE_NAME
            );
        }
    } else if expected_digests.contains_key(REPORT_FILE_NAME) {
        bail!(
            "bundle contains {} without report_included=true in {}",
            REPORT_FILE_NAME,
            RECEIPT_FILE_NAME
        );
    }

    // Verify optional badge.svg receipt binding symmetrically.
    if let Some(badge_sha) = receipt.badge_svg_sha256.as_deref() {
        if !receipt.badge_included {
            bail!(
                "{} records badge_svg_sha256 while badge_included=false",
                RECEIPT_FILE_NAME
            );
        }
        verify_receipt_binding(&expected_digests, BADGE_FILE_NAME, badge_sha)?;
    } else if receipt.badge_included {
        bail!(
            "{} declares badge_included=true, but badge_svg_sha256 is missing",
            RECEIPT_FILE_NAME
        );
    } else if expected_digests.contains_key(BADGE_FILE_NAME) {
        bail!(
            "bundle contains {} without badge_included=true in {}",
            BADGE_FILE_NAME,
            RECEIPT_FILE_NAME
        );
    }

    // Verify receipt per-job SHA-256 bindings match SHA256SUMS.
    for job in &receipt.jobs {
        let rec_rel = format!(
            "{}/{}/{}.json",
            tracked_paths::METADATA_DIR_NAME,
            tracked_paths::JOBS_DIR_NAME,
            job.job_id
        );
        verify_receipt_binding(&expected_digests, &rec_rel, &job.record_sha256)?;
        if let Some(script_sha) = job.submitted_script_exported_sha256.as_deref() {
            let rel = format!(
                "{}/{}/{}.sbatch",
                tracked_paths::METADATA_DIR_NAME,
                tracked_paths::JOBS_DIR_NAME,
                job.job_id
            );
            verify_receipt_binding(&expected_digests, &rel, script_sha)?;
        }
        if let Some(host_sha) = job.host_facts_sha256.as_deref() {
            let rel = format!(
                "{}/{}/{}",
                tracked_paths::METADATA_DIR_NAME,
                job.job_id,
                tracked_paths::HOST_FACTS_FILE_NAME
            );
            verify_receipt_binding(&expected_digests, &rel, host_sha)?;
        }
        if let Some(state_sha) = job.state_sha256.as_deref() {
            let rel = format!(
                "{}/{}/{}",
                tracked_paths::METADATA_DIR_NAME,
                job.job_id,
                tracked_paths::STATE_FILE_NAME
            );
            verify_receipt_binding(&expected_digests, &rel, state_sha)?;
        }
        let events_rel = format!(
            "{}/{}/{}",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::EVENTS_FILE_NAME
        );
        if let Some(events_sha) = job.events_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &events_rel, events_sha)?;
        } else if expected_digests.contains_key(&events_rel) {
            bail!(
                "bundle contains {events_rel} for job {} without an events_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
        }
        let app_metrics_rel = format!(
            "{}/{}/{}",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::APP_METRICS_FILE_NAME
        );
        if let Some(app_sha) = job.app_metrics_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &app_metrics_rel, app_sha)?;
        } else if expected_digests.contains_key(&app_metrics_rel) {
            bail!(
                "bundle contains {app_metrics_rel} for job {} without an app_metrics_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
        }
        let annotations_rel = format!(
            "{}/{}/{}",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::ANNOTATIONS_FILE_NAME
        );
        if let Some(ann_sha) = job.annotations_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &annotations_rel, ann_sha)?;
        } else if expected_digests.contains_key(&annotations_rel) {
            bail!(
                "bundle contains {annotations_rel} for job {} without an annotations_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
        }
        for (name, sha) in &job.metrics_file_sha256 {
            let rel = format!(
                "{}/{}/{}/{name}",
                tracked_paths::METADATA_DIR_NAME,
                job.job_id,
                tracked_paths::METRICS_DIR_NAME
            );
            verify_receipt_binding(&expected_digests, &rel, sha)?;
        }
        if let Some(artifact_sha) = job.artifact_manifest_sha256.as_deref() {
            let rel = format!(
                "{}/{}/{}/{}",
                tracked_paths::METADATA_DIR_NAME,
                job.job_id,
                tracked_paths::ARTIFACTS_DIR_NAME,
                tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
            );
            verify_receipt_binding(&expected_digests, &rel, artifact_sha)?;
            verify_exported_artifact_payload_digests(
                &bundle_dir.join(&rel),
                &job.job_id,
                &expected_digests,
            )?;
        }
        // Verify `effective_config_sha256` against the exported record's `config_snapshot_yaml`.
        let exported_record: SubmissionRecord = serde_json::from_str(
            &fs::read_to_string(bundle_dir.join(&rec_rel))
                .with_context(|| format!("failed to read exported record {rec_rel}"))?,
        )
        .with_context(|| format!("failed to parse exported record {rec_rel}"))?;
        let actual_config_sha = exported_record
            .config_snapshot_yaml
            .as_deref()
            .map(|s| sha256_bytes(s.as_bytes()));
        if actual_config_sha != job.effective_config_sha256 {
            bail!(
                "{} effective_config_sha256 mismatch for job {}: receipt has {:?}, exported record has {:?}",
                RECEIPT_FILE_NAME,
                job.job_id,
                job.effective_config_sha256,
                actual_config_sha
            );
        }
    }

    // Verify optional in-toto / SLSA v1 provenance statement subjects against SHA256SUMS.
    if expected_digests.contains_key(PROVENANCE_STATEMENT_FILE_NAME) {
        verify_provenance_statement(
            &bundle_dir.join(PROVENANCE_STATEMENT_FILE_NAME),
            &expected_digests,
        )?;
    } else if receipt.provenance_statement_included {
        bail!(
            "{} declares provenance_statement_included=true, but {} is missing from {}",
            RECEIPT_FILE_NAME,
            PROVENANCE_STATEMENT_FILE_NAME,
            CHECKSUMS_FILE_NAME
        );
    }

    let jobs_replayed = verify_archive_replay_in_dir(bundle_dir, &receipt.jobs)?;

    // Strictly validate SIGNATURES/ whenever present (rejecting symlinks,
    // rogue filenames, nested directories, >64 KiB files, or >64 entries).
    let sig_dir = bundle_dir.join(crate::signing::SIGNATURES_DIR_NAME);
    let trust = if fs::symlink_metadata(&sig_dir).is_ok() {
        let sig_files = crate::signing::read_signature_dir_checked(&sig_dir)?;
        if sig_files.is_empty() {
            None
        } else {
            let checksums_bytes = fs::read(bundle_dir.join(CHECKSUMS_FILE_NAME))?;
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
                bundle_root_sha256: crate::trust::sha256_hex(&checksums_bytes),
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

    Ok(RunBundleVerifyReport {
        bundle_dir: bundle_dir.to_path_buf(),
        verified: true,
        files_verified: expected_digests.len(),
        jobs_replayed,
        receipt,
        redaction: report.summary,
        trust,
    })
}

/// Verifies an exported run bundle directory OR `.tar.gz` tarball offline,
/// enforcing detached `SSHSIG` verification whenever `verify_key` or
/// `allowed_signers` is provided.
pub fn verify_run_bundle_with_trust(
    target: &Path,
    verify_key: Option<&str>,
    allowed_signers: Option<&Path>,
) -> Result<RunBundleVerifyReport> {
    let anchor = crate::signing::load_trust_anchor(
        verify_key,
        allowed_signers,
        &[
            crate::trust::SignatureNamespace::BundleV1,
            crate::trust::SignatureNamespace::TarballV1,
        ],
    )?;

    let meta = fs::symlink_metadata(target)
        .with_context(|| format!("failed to inspect bundle '{}'", target.display()))?;
    if meta.file_type().is_symlink() {
        bail!(
            "refusing to verify symlinked bundle path '{}'",
            target.display()
        );
    }

    if meta.is_file() {
        return verify_run_bundle_tarball_with_trust(target, anchor.as_ref());
    }
    verify_run_bundle_dir_with_anchor(target, anchor.as_ref())
}

fn verify_run_bundle_tarball_with_trust(
    tarball_path: &Path,
    anchor: Option<&crate::signing::LoadedTrustAnchor>,
) -> Result<RunBundleVerifyReport> {
    // Check sibling `.sha256` and `.sha256.sshsig` if present.
    let sha_path = PathBuf::from(format!("{}.sha256", tarball_path.display()));
    if fs::symlink_metadata(&sha_path).is_ok() {
        crate::signing::ensure_regular_non_symlink(&sha_path, "tarball checksum file")?;
        let sha_bytes = fs::read(&sha_path)
            .with_context(|| format!("failed to read '{}'", sha_path.display()))?;
        let sha_text = String::from_utf8(sha_bytes.clone())
            .with_context(|| format!("non-UTF-8 checksum file '{}'", sha_path.display()))?;
        let first_line = sha_text
            .lines()
            .next()
            .ok_or_else(|| anyhow::anyhow!("empty checksum file '{}'", sha_path.display()))?;
        let (expected_sha, _) = first_line.split_once("  ").ok_or_else(|| {
            anyhow::anyhow!("malformed checksum line in '{}'", sha_path.display())
        })?;
        let actual_sha = sha256_file(tarball_path)?;
        if actual_sha != expected_sha.trim() {
            bail!(
                "tarball SHA-256 mismatch for '{}': expected {}, observed {}",
                tarball_path.display(),
                expected_sha.trim(),
                actual_sha
            );
        }
        let tar_sig_path = crate::signing::sidecar_signature_path(&sha_path);
        if fs::symlink_metadata(&tar_sig_path).is_ok()
            && let Some(anchor) = anchor
        {
            let pem = crate::signing::read_sshsig_file_bounded(&tar_sig_path)?;
            let sig_name = tar_sig_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("tarball.sha256.sshsig");
            let rec = crate::trust::verify_sshsig_bytes(
                sig_name,
                &pem,
                crate::trust::SignatureNamespace::TarballV1,
                &sha_bytes,
                &anchor.signers,
                Some(crate::time_util::unix_timestamp_now()),
            )?;
            if !rec.valid {
                bail!(
                    "tarball signature verification failed for '{}': {}",
                    tar_sig_path.display(),
                    rec.detail
                        .unwrap_or_else(|| "invalid signature".to_string())
                );
            }
        }
    }

    // Extract tarball safely into an isolated temporary directory rejecting
    // symlinks, hardlinks, absolute paths, and `..` traversal.
    let tmp_root = env_temp_verify_dir()?;
    let res = (|| {
        let file = File::open(tarball_path)
            .with_context(|| format!("failed to open tarball '{}'", tarball_path.display()))?;
        let decoder = flate2::read::GzDecoder::new(file);
        let mut archive = tar::Archive::new(decoder);
        let mut top_dirs: BTreeSet<String> = BTreeSet::new();
        for entry in archive
            .entries()
            .with_context(|| format!("failed to read tarball '{}'", tarball_path.display()))?
        {
            let mut entry = entry?;
            let entry_type = entry.header().entry_type();
            if !(entry_type.is_file() || entry_type.is_dir()) {
                bail!(
                    "disallowed non-regular tar entry type ({entry_type:?}) inside '{}'",
                    tarball_path.display()
                );
            }
            let rel_path = entry.path()?.into_owned();
            if rel_path.is_absolute() {
                bail!(
                    "disallowed absolute path '{}' inside tarball '{}'",
                    rel_path.display(),
                    tarball_path.display()
                );
            }
            let mut first_comp: Option<String> = None;
            for comp in rel_path.components() {
                let Component::Normal(part) = comp else {
                    bail!(
                        "disallowed path traversal '{}' inside tarball '{}'",
                        rel_path.display(),
                        tarball_path.display()
                    );
                };
                if first_comp.is_none() {
                    first_comp = Some(part.to_string_lossy().into_owned());
                }
            }
            if let Some(top) = first_comp {
                top_dirs.insert(top);
            }
            let dst = tmp_root.join(&rel_path);
            if entry_type.is_dir() {
                fs::create_dir_all(&dst)?;
            } else {
                if let Some(parent) = dst.parent() {
                    fs::create_dir_all(parent)?;
                }
                let mut out = OpenOptions::new().write(true).create_new(true).open(&dst)?;
                std::io::copy(&mut entry, &mut out)?;
            }
        }
        let extracted_root = if top_dirs.len() == 1 {
            let top = top_dirs.into_iter().next().expect("one top dir");
            let candidate = tmp_root.join(top);
            if candidate.is_dir() {
                candidate
            } else {
                tmp_root.clone()
            }
        } else {
            tmp_root.clone()
        };
        let mut report = verify_run_bundle_dir_with_anchor(&extracted_root, anchor)?;
        report.bundle_dir = tarball_path.to_path_buf();
        Ok(report)
    })();
    let _ = fs::remove_dir_all(&tmp_root);
    res
}

fn env_temp_verify_dir() -> Result<PathBuf> {
    let id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("hpc-compose-verify-{}-{id}", std::process::id()));
    fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(dir)
}

fn verify_run_bundle_dir_with_anchor(
    bundle_dir: &Path,
    anchor: Option<&crate::signing::LoadedTrustAnchor>,
) -> Result<RunBundleVerifyReport> {
    let mut report = verify_run_bundle(bundle_dir)?;
    let Some(anchor) = anchor else {
        return Ok(report);
    };

    let checksums_path = bundle_dir.join(CHECKSUMS_FILE_NAME);
    let checksums_bytes = fs::read(&checksums_path)
        .with_context(|| format!("failed to read {}", checksums_path.display()))?;
    let bundle_root_sha256 = crate::trust::sha256_hex(&checksums_bytes);
    let sig_dir = bundle_dir.join(crate::signing::SIGNATURES_DIR_NAME);
    if fs::symlink_metadata(&sig_dir).is_err() {
        bail!(
            "bundle '{}' is unsigned; trust policy ({}) requires a valid author signature in {}/",
            bundle_dir.display(),
            anchor.source_label,
            crate::signing::SIGNATURES_DIR_NAME
        );
    }
    let sig_files = crate::signing::read_signature_dir_checked(&sig_dir)?;
    if sig_files.is_empty() {
        bail!(
            "bundle '{}' contains no .sshsig files in {}/; trust policy ({}) requires a valid author signature",
            bundle_dir.display(),
            crate::signing::SIGNATURES_DIR_NAME,
            anchor.source_label
        );
    }

    let now = crate::time_util::unix_timestamp_now();
    let mut author_signatures = Vec::new();
    let mut failures = Vec::new();
    for (filename, pem) in sig_files {
        let rec = crate::trust::verify_sshsig_bytes(
            &filename,
            &pem,
            crate::trust::SignatureNamespace::BundleV1,
            &checksums_bytes,
            &anchor.signers,
            Some(now),
        )?;
        if !rec.valid {
            failures.push(format!(
                "{}: {}",
                filename,
                rec.detail
                    .as_deref()
                    .unwrap_or("signature verification failed")
            ));
        }
        author_signatures.push(rec);
    }
    let valid_count = author_signatures.iter().filter(|r| r.valid).count();
    if valid_count == 0 {
        bail!(
            "bundle signature verification failed for '{}': {}",
            bundle_dir.display(),
            failures.join("; ")
        );
    }
    report.trust = Some(crate::trust::BundleTrustReport {
        bundle_root_sha256,
        signature_status: crate::trust::SignatureStatus::Verified,
        author_signatures,
        witness_signatures: Vec::new(),
        container_chain: Vec::new(),
        policy_satisfied: true,
        failures: Vec::new(),
    });
    Ok(report)
}

fn verify_receipt_binding(
    digests: &BTreeMap<String, String>,
    rel: &str,
    expected: &str,
) -> Result<()> {
    let Some(actual) = digests.get(rel) else {
        bail!(
            "{} references {} which is absent from {}",
            RECEIPT_FILE_NAME,
            rel,
            CHECKSUMS_FILE_NAME
        );
    };
    if actual != expected {
        bail!(
            "{} digest mismatch for {}: receipt has {}, {} has {}",
            RECEIPT_FILE_NAME,
            rel,
            expected,
            CHECKSUMS_FILE_NAME,
            actual
        );
    }
    Ok(())
}

fn validate_safe_relative_path(rel: &str) -> Result<()> {
    let path = Path::new(rel);
    if path.is_absolute() || rel.is_empty() {
        bail!("unsafe path '{}' in {}", rel, CHECKSUMS_FILE_NAME);
    }
    for comp in path.components() {
        if !matches!(comp, Component::Normal(_)) {
            bail!(
                "path traversal component in '{}' inside {}",
                rel,
                CHECKSUMS_FILE_NAME
            );
        }
    }
    Ok(())
}

fn collect_bundle_relative_files(root: &Path) -> Result<Vec<String>> {
    fn walk(base: &Path, dir: &Path, out: &mut Vec<String>) -> Result<()> {
        let mut entries: Vec<PathBuf> = fs::read_dir(dir)
            .with_context(|| format!("failed to read {}", dir.display()))?
            .collect::<std::io::Result<Vec<_>>>()?
            .into_iter()
            .map(|e| e.path())
            .collect();
        entries.sort();
        for path in entries {
            let meta = fs::symlink_metadata(&path)
                .with_context(|| format!("failed to stat {}", path.display()))?;
            if meta.file_type().is_symlink() {
                bail!("unexpected symlink {} inside bundle", path.display());
            }
            if meta.is_dir() {
                if dir == base
                    && path.file_name().and_then(|n| n.to_str())
                        == Some(crate::signing::SIGNATURES_DIR_NAME)
                {
                    continue;
                }
                walk(base, &path, out)?;
            } else if meta.is_file() {
                let rel_path = path.strip_prefix(base).expect("path under base");
                let mut rel_parts = Vec::new();
                for comp in rel_path.components() {
                    let Component::Normal(os_part) = comp else {
                        bail!("unexpected path component in bundle at {}", path.display());
                    };
                    let part = os_part.to_str().ok_or_else(|| {
                        anyhow::anyhow!("non-UTF-8 path {} inside bundle", path.display())
                    })?;
                    if has_unsupported_bundle_name_chars(part) {
                        bail!(
                            "disallowed filename character (backslash or newline) in bundle path {}",
                            path.display()
                        );
                    }
                    rel_parts.push(part);
                }
                let rel = rel_parts.join("/");
                if rel != CHECKSUMS_FILE_NAME {
                    out.push(rel);
                }
            } else {
                bail!(
                    "unexpected special file {} inside bundle (only regular files and directories are allowed)",
                    path.display()
                );
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    walk(root, root, &mut out)?;
    out.sort();
    Ok(out)
}

fn hash_bundle_files(root: &Path) -> Result<BTreeMap<String, String>> {
    let mut digests = BTreeMap::new();
    for rel in collect_bundle_relative_files(root)? {
        let digest = sha256_file(&root.join(&rel))?;
        digests.insert(rel, digest);
    }
    Ok(digests)
}

fn write_sha256sums(path: &Path, digests: &BTreeMap<String, String>) -> Result<()> {
    let mut buf = String::new();
    for (rel, sha) in digests {
        buf.push_str(&format!("{sha}  {rel}\n"));
    }
    secure_io::write_atomic(path, buf.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))
}

fn write_deterministic_bundle_tarball(
    bundle_dir: &Path,
    archive_root_name: &str,
    tmp_tar: &Path,
) -> Result<String> {
    {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(tmp_tar)
            .with_context(|| format!("failed to create tarball {}", tmp_tar.display()))?;
        let encoder = GzBuilder::new()
            .mtime(0)
            .write(file, Compression::default());
        let mut tar = Builder::new(encoder);
        tar.mode(HeaderMode::Deterministic);
        tar.follow_symlinks(false);
        let mut all_files = collect_bundle_relative_files(bundle_dir)?;
        all_files.push(CHECKSUMS_FILE_NAME.to_string());
        let sig_dir = bundle_dir.join(crate::signing::SIGNATURES_DIR_NAME);
        if fs::symlink_metadata(&sig_dir).is_ok() {
            for (name, _) in crate::signing::read_signature_dir_checked(&sig_dir)? {
                all_files.push(format!("{}/{name}", crate::signing::SIGNATURES_DIR_NAME));
            }
        }
        all_files.sort();
        for rel in all_files {
            let src = bundle_dir.join(&rel);
            let archive_path = Path::new(archive_root_name).join(&rel);
            let mut src_file = File::open(&src)
                .with_context(|| format!("failed to open {} for tarball", src.display()))?;
            let meta = src_file
                .metadata()
                .with_context(|| format!("failed to stat {} for tarball", src.display()))?;
            let mut header = Header::new_gnu();
            header.set_size(meta.len());
            header.set_mode(0o644);
            header.set_uid(0);
            header.set_gid(0);
            header.set_mtime(0);
            let _ = header.set_username("");
            let _ = header.set_groupname("");
            header.set_cksum();
            tar.append_data(&mut header, &archive_path, &mut src_file)
                .with_context(|| format!("failed to add {} to tarball", rel))?;
        }
        let encoder = tar.into_inner()?;
        let mut file = encoder.finish()?;
        file.flush()?;
    }
    sha256_file(tmp_tar)
}

fn publish_file_no_clobber(src: &Path, dst: &Path) -> Result<()> {
    match fs::hard_link(src, dst) {
        Ok(()) => {
            let _ = fs::remove_file(src);
            Ok(())
        }
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
            bail!(
                "bundle destination {} already exists; refusing to overwrite",
                dst.display()
            );
        }
        Err(err) => {
            // Filesystems that do not support hard links fall back to checked rename.
            if fs::symlink_metadata(dst).is_ok() {
                bail!(
                    "bundle destination {} already exists; refusing to overwrite",
                    dst.display()
                );
            }
            fs::rename(src, dst).with_context(|| {
                format!(
                    "failed to finalize {} to {} (hard_link failed: {err})",
                    src.display(),
                    dst.display()
                )
            })
        }
    }
}

fn write_new_file_no_clobber(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .with_context(|| {
            format!(
                "failed to create {} without overwriting an existing file",
                path.display()
            )
        })?;
    file.write_all(bytes)
        .with_context(|| format!("failed to write {}", path.display()))?;
    file.flush()
        .with_context(|| format!("failed to flush {}", path.display()))?;
    Ok(())
}

fn verify_exported_artifact_payload_digests(
    manifest_path: &Path,
    job_id: &str,
    expected_digests: &BTreeMap<String, String>,
) -> Result<()> {
    let manifest: ArtifactManifest =
        serde_json::from_str(&fs::read_to_string(manifest_path).with_context(|| {
            format!(
                "failed to read artifact manifest {}",
                manifest_path.display()
            )
        })?)
        .with_context(|| {
            format!(
                "failed to parse artifact manifest {}",
                manifest_path.display()
            )
        })?;
    for (rel_path, expected_opt) in &manifest.file_digests {
        let Some(expected_sha) = expected_opt.as_deref() else {
            continue;
        };
        let normalized_rel = rel_path.replace('\\', "/");
        let bundle_rel = format!(
            "{}/{job_id}/{}/{}/{normalized_rel}",
            tracked_paths::METADATA_DIR_NAME,
            tracked_paths::ARTIFACTS_DIR_NAME,
            tracked_paths::ARTIFACT_PAYLOAD_DIR_NAME
        );
        let Some(actual_sha) = expected_digests.get(&bundle_rel) else {
            bail!(
                "artifact manifest for job {job_id} records digest for '{normalized_rel}', but '{bundle_rel}' is missing from {}",
                CHECKSUMS_FILE_NAME
            );
        };
        if !actual_sha.eq_ignore_ascii_case(expected_sha) {
            bail!(
                "artifact payload digest mismatch for job {job_id} file '{normalized_rel}': manifest records {expected_sha}, {} has {actual_sha}",
                CHECKSUMS_FILE_NAME
            );
        }
    }
    Ok(())
}

fn verify_provenance_statement(
    statement_path: &Path,
    expected_digests: &BTreeMap<String, String>,
) -> Result<()> {
    let stmt: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(statement_path)
            .with_context(|| format!("failed to read {}", statement_path.display()))?,
    )
    .with_context(|| format!("failed to parse {}", statement_path.display()))?;
    if stmt.get("_type").and_then(serde_json::Value::as_str) != Some(IN_TOTO_STATEMENT_V1_TYPE) {
        bail!(
            "{} must have _type = {:?}",
            PROVENANCE_STATEMENT_FILE_NAME,
            IN_TOTO_STATEMENT_V1_TYPE
        );
    }
    if stmt
        .get("predicateType")
        .and_then(serde_json::Value::as_str)
        != Some(SLSA_PROVENANCE_V1_PREDICATE_TYPE)
    {
        bail!(
            "{} must have predicateType = {:?}",
            PROVENANCE_STATEMENT_FILE_NAME,
            SLSA_PROVENANCE_V1_PREDICATE_TYPE
        );
    }
    let subjects = stmt
        .get("subject")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            anyhow::anyhow!("{} missing subject array", PROVENANCE_STATEMENT_FILE_NAME)
        })?;
    if subjects.is_empty() {
        bail!(
            "{} subject array must not be empty",
            PROVENANCE_STATEMENT_FILE_NAME
        );
    }
    let mut seen_subjects = BTreeSet::new();
    for entry in subjects {
        let name = entry
            .get("name")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} subject entry missing name",
                    PROVENANCE_STATEMENT_FILE_NAME
                )
            })?;
        if !seen_subjects.insert(name) {
            bail!(
                "{} contains duplicate subject '{}'",
                PROVENANCE_STATEMENT_FILE_NAME,
                name
            );
        }
        let sha = entry
            .get("digest")
            .and_then(|d| d.get("sha256"))
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "{} subject '{}' missing digest.sha256",
                    PROVENANCE_STATEMENT_FILE_NAME,
                    name
                )
            })?;
        let Some(actual) = expected_digests.get(name) else {
            bail!(
                "{} subject '{}' is missing from {}",
                PROVENANCE_STATEMENT_FILE_NAME,
                name,
                CHECKSUMS_FILE_NAME
            );
        };
        if !actual.eq_ignore_ascii_case(sha) {
            bail!(
                "{} subject digest mismatch for {}: statement has {}, {} has {}",
                PROVENANCE_STATEMENT_FILE_NAME,
                name,
                sha,
                CHECKSUMS_FILE_NAME,
                actual
            );
        }
    }
    for rel in expected_digests.keys() {
        if rel == PROVENANCE_STATEMENT_FILE_NAME || rel == RO_CRATE_FILE_NAME {
            continue;
        }
        if !seen_subjects.contains(rel.as_str()) {
            bail!(
                "{} is missing required subject '{}' listed in {}",
                PROVENANCE_STATEMENT_FILE_NAME,
                rel,
                CHECKSUMS_FILE_NAME
            );
        }
    }
    Ok(())
}

fn build_provenance_statement(
    receipt: &RunBundleReceipt,
    exported_records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    pre_statement_digests: &BTreeMap<String, String>,
) -> serde_json::Value {
    let subjects: Vec<serde_json::Value> = pre_statement_digests
        .iter()
        .map(|(name, sha)| {
            serde_json::json!({
                "name": name,
                "digest": { "sha256": sha }
            })
        })
        .collect();

    let mut resolved_dependencies = Vec::new();
    for (job, record) in receipt.jobs.iter().zip(exported_records.iter()) {
        if let Some(script_sha) = job.submitted_script_source_sha256.as_deref() {
            resolved_dependencies.push(serde_json::json!({
                "name": format!("submitted-script/{}.sbatch", job.job_id),
                "digest": { "sha256": script_sha },
                "annotations": {
                    "job_id": job.job_id,
                    "role": "submitted_sbatch_script"
                }
            }));
        }
        if let Some(prov) = record.provenance.as_ref() {
            if let Some(git) = prov.git.as_ref() {
                resolved_dependencies.push(serde_json::json!({
                    "name": format!("git/{}", job.job_id),
                    "digest": { "gitCommit": git.sha },
                    "annotations": {
                        "job_id": job.job_id,
                        "dirty": git.dirty
                    }
                }));
            }
            if let Some(source_hash) = prov.source_content_hash.as_deref() {
                resolved_dependencies.push(serde_json::json!({
                    "name": format!("source-snapshot/{}", job.job_id),
                    "digest": { "sha256": source_hash },
                    "annotations": { "job_id": job.job_id }
                }));
            }
            let service_names: BTreeSet<&str> = prov
                .image_refs
                .keys()
                .chain(prov.image_digests.keys())
                .map(String::as_str)
                .collect();
            for svc in service_names {
                let image_ref = prov.image_refs.get(svc);
                let digests = prov.image_digests.get(svc);
                let mut digest_map = serde_json::Map::new();
                if let Some(art_sha) = digests.and_then(|d| d.artifact_sha256.as_deref()) {
                    digest_map.insert(
                        "sha256".to_string(),
                        serde_json::Value::String(art_sha.to_string()),
                    );
                }
                let mut annotations = serde_json::Map::new();
                annotations.insert(
                    "job_id".to_string(),
                    serde_json::Value::String(job.job_id.clone()),
                );
                annotations.insert(
                    "service".to_string(),
                    serde_json::Value::String(svc.to_string()),
                );
                if let Some(reg) = digests.and_then(|d| d.registry_digest.as_deref()) {
                    annotations.insert(
                        "registry_digest".to_string(),
                        serde_json::Value::String(reg.to_string()),
                    );
                }
                if let Some(base_sha) = digests.and_then(|d| d.base_artifact_sha256.as_deref()) {
                    annotations.insert(
                        "base_artifact_sha256".to_string(),
                        serde_json::Value::String(base_sha.to_string()),
                    );
                }
                if let Some(recipe_sha) = digests.and_then(|d| d.prepare_recipe_sha256.as_deref()) {
                    annotations.insert(
                        "prepare_recipe_sha256".to_string(),
                        serde_json::Value::String(recipe_sha.to_string()),
                    );
                }
                let mut dep = serde_json::Map::new();
                if let Some(image_ref) = image_ref {
                    dep.insert(
                        "uri".to_string(),
                        serde_json::Value::String(image_ref.clone()),
                    );
                }
                dep.insert(
                    "name".to_string(),
                    serde_json::Value::String(format!("container/{}/{svc}", job.job_id)),
                );
                if !digest_map.is_empty() {
                    dep.insert("digest".to_string(), serde_json::Value::Object(digest_map));
                }
                dep.insert(
                    "annotations".to_string(),
                    serde_json::Value::Object(annotations),
                );
                resolved_dependencies.push(serde_json::Value::Object(dep));
            }
            for (staged_uri, staged_digest) in &prov.staged_inputs {
                let mut dep = serde_json::Map::new();
                dep.insert(
                    "uri".to_string(),
                    serde_json::Value::String(staged_uri.clone()),
                );
                dep.insert(
                    "name".to_string(),
                    serde_json::Value::String(format!("staged-input/{}/{staged_uri}", job.job_id)),
                );
                if staged_digest.len() == 64 && staged_digest.bytes().all(|b| b.is_ascii_hexdigit())
                {
                    dep.insert(
                        "digest".to_string(),
                        serde_json::json!({ "sha256": staged_digest.to_ascii_lowercase() }),
                    );
                } else {
                    dep.insert(
                        "annotations".to_string(),
                        serde_json::json!({
                            "job_id": job.job_id,
                            "cache_key": staged_digest
                        }),
                    );
                }
                resolved_dependencies.push(serde_json::Value::Object(dep));
            }
        }
    }

    let mut byproducts = Vec::new();
    for name in [
        RECEIPT_FILE_NAME,
        REDACTION_REPORT_FILE_NAME,
        REPORT_FILE_NAME,
        BADGE_FILE_NAME,
    ] {
        if let Some(sha) = pre_statement_digests.get(name) {
            byproducts.push(serde_json::json!({
                "name": name,
                "digest": { "sha256": sha }
            }));
        }
    }
    for job in &receipt.jobs {
        for (rel, sha_opt) in [
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::HOST_FACTS_FILE_NAME
                ),
                job.host_facts_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::STATE_FILE_NAME
                ),
                job.state_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::EVENTS_FILE_NAME
                ),
                job.events_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::APP_METRICS_FILE_NAME
                ),
                job.app_metrics_sha256.as_deref(),
            ),
            (
                format!(
                    "{}/{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::ARTIFACTS_DIR_NAME,
                    tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
                ),
                job.artifact_manifest_sha256.as_deref(),
            ),
        ] {
            if let Some(sha) = sha_opt {
                byproducts.push(serde_json::json!({
                    "name": rel,
                    "digest": { "sha256": sha }
                }));
            }
        }
        for (metric_name, sha) in &job.metrics_file_sha256 {
            byproducts.push(serde_json::json!({
                "name": format!(
                    "{}/{}/{}/{metric_name}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::METRICS_DIR_NAME
                ),
                "digest": { "sha256": sha }
            }));
        }
    }

    let earliest_submitted = receipt
        .jobs
        .iter()
        .map(|j| j.submitted_at)
        .min()
        .unwrap_or(receipt.exported_at_unix);
    let job_ids: Vec<&str> = receipt.jobs.iter().map(|j| j.job_id.as_str()).collect();

    serde_json::json!({
        "_type": IN_TOTO_STATEMENT_V1_TYPE,
        "subject": subjects,
        "predicateType": SLSA_PROVENANCE_V1_PREDICATE_TYPE,
        "predicate": {
            "buildDefinition": {
                "buildType": HPC_COMPOSE_SLURM_RUN_BUILD_TYPE,
                "externalParameters": {
                    "primary_job_id": receipt.primary_job_id,
                    "job_ids": job_ids,
                    "export_policy_version": receipt.export_policy_version,
                    "include_logs": options.include_logs,
                    "include_artifacts": options.include_artifacts,
                    "include_annotations": options.include_annotations,
                    "ro_crate": options.ro_crate,
                    "report": receipt.report_included,
                    "badge": receipt.badge_included
                },
                "internalParameters": {
                    "bundle_receipt_schema_version": receipt.schema_version,
                    "redaction_report_schema_version": REDACTION_REPORT_SCHEMA_VERSION,
                    "slsa_assurance": "self_attested_cli_l1"
                },
                "resolvedDependencies": resolved_dependencies
            },
            "runDetails": {
                "builder": {
                    "id": format!("https://hpc-compose.dev/cli/v{}", receipt.tool_version),
                    "version": {
                        "hpc-compose": receipt.tool_version
                    }
                },
                "metadata": {
                    "invocationId": receipt.primary_job_id,
                    "startedOn": format_unix_rfc3339_utc(earliest_submitted),
                    "finishedOn": format_unix_rfc3339_utc(receipt.exported_at_unix)
                },
                "byproducts": byproducts
            }
        }
    })
}

fn file_encoding_format(rel_path: &str) -> &'static str {
    if rel_path.ends_with(".jsonl") {
        "application/x-ndjson"
    } else if rel_path.ends_with(".json") {
        "application/json"
    } else if rel_path.ends_with(".html") {
        "text/html"
    } else if rel_path.ends_with(".svg") {
        "image/svg+xml"
    } else if rel_path.ends_with(".yaml") || rel_path.ends_with(".yml") {
        "application/yaml"
    } else if rel_path.ends_with(".log")
        || rel_path.ends_with(".out")
        || rel_path.ends_with(".err")
        || rel_path.ends_with(".sbatch")
        || rel_path.ends_with(".txt")
    {
        "text/plain"
    } else {
        "application/octet-stream"
    }
}

fn ro_crate_action_status(job_status: Option<&str>) -> &'static str {
    let Some(raw) = job_status else {
        return "http://schema.org/CompletedActionStatus";
    };
    let head = raw.split_whitespace().next().unwrap_or(raw);
    match head.to_ascii_uppercase().as_str() {
        "FAILED" | "TIMEOUT" | "OUT_OF_MEMORY" | "NODE_FAIL" | "BOOT_FAIL" | "CANCELLED"
        | "DEADLINE" | "PREEMPTED" => "http://schema.org/FailedActionStatus",
        "RUNNING" | "PENDING" | "COMPLETING" | "CONFIGURING" | "REQUEUED" | "SUSPENDED" => {
            "http://schema.org/ActiveActionStatus"
        }
        _ => "http://schema.org/CompletedActionStatus",
    }
}

fn build_ro_crate_metadata(
    receipt: &RunBundleReceipt,
    exported_records: &[SubmissionRecord],
    exported_run_states: &[ExportedJobRunState],
    file_digests: &BTreeMap<String, String>,
) -> serde_json::Value {
    let mut graph = Vec::new();
    graph.push(serde_json::json!({
        "@id": RO_CRATE_FILE_NAME,
        "@type": "CreativeWork",
        "conformsTo": { "@id": "https://w3id.org/ro/crate/1.1" },
        "about": { "@id": "./" }
    }));

    let has_part: Vec<serde_json::Value> = file_digests
        .keys()
        .map(|rel| serde_json::json!({ "@id": rel }))
        .collect();
    let mut mentions: Vec<serde_json::Value> = receipt
        .jobs
        .iter()
        .map(|j| serde_json::json!({ "@id": format!("#job-{}", j.job_id) }))
        .collect();
    mentions.push(serde_json::json!({ "@id": "#verify-bundle" }));

    graph.push(serde_json::json!({
        "@id": "./",
        "@type": "Dataset",
        "name": format!("hpc-compose publish-safe run bundle ({})", receipt.primary_job_id),
        "description": format!(
            "Publish-safe, offline-replayable hpc-compose Slurm execution bundle covering {} job(s), sealed with SHA256SUMS, redaction accounting, and SLSA v1 provenance.",
            receipt.jobs.len()
        ),
        "datePublished": format_unix_rfc3339_utc(receipt.exported_at_unix),
        "license": { "@id": "#license-unspecified" },
        "conformsTo": { "@id": "https://w3id.org/ro/wfrun/process/0.5" },
        "hasPart": has_part,
        "mentions": mentions
    }));

    graph.push(serde_json::json!({
        "@id": "https://w3id.org/ro/wfrun/process/0.5",
        "@type": "CreativeWork",
        "name": "Process Run Crate",
        "version": "0.5"
    }));

    graph.push(serde_json::json!({
        "@id": "#license-unspecified",
        "@type": "CreativeWork",
        "name": "Unspecified (see accompanying repository or archival record)"
    }));

    graph.push(serde_json::json!({
        "@id": "#hpc-compose",
        "@type": "SoftwareApplication",
        "name": "hpc-compose",
        "version": receipt.tool_version
    }));

    let mut verify_objects = vec![serde_json::json!({ "@id": RECEIPT_FILE_NAME })];
    if file_digests.contains_key(PROVENANCE_STATEMENT_FILE_NAME) {
        verify_objects.push(serde_json::json!({ "@id": PROVENANCE_STATEMENT_FILE_NAME }));
    }
    graph.push(serde_json::json!({
        "@id": "#verify-bundle",
        "@type": "CheckAction",
        "name": "hpc-compose bundle integrity and publish-safe disclosure check",
        "instrument": { "@id": "#hpc-compose" },
        "object": verify_objects,
        "result": [{ "@id": REDACTION_REPORT_FILE_NAME }],
        "actionStatus": "http://schema.org/CompletedActionStatus"
    }));

    for ((job, record), run_state) in receipt
        .jobs
        .iter()
        .zip(exported_records.iter())
        .zip(exported_run_states.iter())
    {
        let mut objects = Vec::new();
        let rec_rel = format!(
            "{}/{}/{}.json",
            tracked_paths::METADATA_DIR_NAME,
            tracked_paths::JOBS_DIR_NAME,
            job.job_id
        );
        objects.push(serde_json::json!({ "@id": rec_rel }));
        if job.submitted_script_exported_sha256.is_some() {
            objects.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}.sbatch",
                    tracked_paths::METADATA_DIR_NAME,
                    tracked_paths::JOBS_DIR_NAME,
                    job.job_id
                )
            }));
        }

        let mut container_refs = Vec::new();
        if let Some(prov) = record.provenance.as_ref() {
            for (svc, image_ref) in &prov.image_refs {
                let container_id = format!("#container-{}-{svc}", job.job_id);
                let additional_type = if image_ref.to_ascii_lowercase().ends_with(".sif") {
                    "https://w3id.org/ro/terms/workflow-run#SIFImage"
                } else {
                    "https://w3id.org/ro/terms/workflow-run#DockerImage"
                };
                let mut node = serde_json::Map::new();
                node.insert(
                    "@id".to_string(),
                    serde_json::Value::String(container_id.clone()),
                );
                node.insert(
                    "@type".to_string(),
                    serde_json::Value::String("ContainerImage".to_string()),
                );
                node.insert(
                    "additionalType".to_string(),
                    serde_json::json!({ "@id": additional_type }),
                );
                node.insert(
                    "name".to_string(),
                    serde_json::Value::String(image_ref.clone()),
                );
                if let Some(sha) = prov
                    .image_digests
                    .get(svc)
                    .and_then(|d| d.artifact_sha256.as_deref())
                {
                    node.insert(
                        "sha256".to_string(),
                        serde_json::Value::String(sha.to_string()),
                    );
                }
                graph.push(serde_json::Value::Object(node));
                container_refs.push(serde_json::json!({ "@id": container_id }));
            }
        }

        let mut results = Vec::new();
        if job.host_facts_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::HOST_FACTS_FILE_NAME
                )
            }));
        }
        if job.state_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::STATE_FILE_NAME
                )
            }));
        }
        if job.events_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::EVENTS_FILE_NAME
                )
            }));
        }
        if job.app_metrics_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::APP_METRICS_FILE_NAME
                )
            }));
        }
        for name in job.metrics_file_sha256.keys() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}/{name}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::METRICS_DIR_NAME
                )
            }));
        }
        if job.artifact_manifest_sha256.is_some() {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}/{}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::ARTIFACTS_DIR_NAME,
                    tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
                )
            }));
        }
        for log_name in &job.included_logs {
            results.push(serde_json::json!({
                "@id": format!(
                    "{}/{}/{}/{log_name}",
                    tracked_paths::METADATA_DIR_NAME,
                    job.job_id,
                    tracked_paths::LOGS_DIR_NAME
                )
            }));
        }
        if receipt.report_included && file_digests.contains_key(REPORT_FILE_NAME) {
            results.push(serde_json::json!({ "@id": REPORT_FILE_NAME }));
        }
        if receipt.badge_included && file_digests.contains_key(BADGE_FILE_NAME) {
            results.push(serde_json::json!({ "@id": BADGE_FILE_NAME }));
        }

        let mut action = serde_json::Map::new();
        action.insert(
            "@id".to_string(),
            serde_json::Value::String(format!("#job-{}", job.job_id)),
        );
        action.insert(
            "@type".to_string(),
            serde_json::Value::String("CreateAction".to_string()),
        );
        action.insert(
            "name".to_string(),
            serde_json::Value::String(format!("hpc-compose job {}", job.job_id)),
        );
        let start_unix = run_state.job_started_at.unwrap_or(job.submitted_at);
        action.insert(
            "startTime".to_string(),
            serde_json::Value::String(format_unix_rfc3339_utc(start_unix)),
        );
        if let Some(finished_unix) = run_state.job_finished_at {
            action.insert(
                "endTime".to_string(),
                serde_json::Value::String(format_unix_rfc3339_utc(finished_unix)),
            );
        }
        action.insert(
            "actionStatus".to_string(),
            serde_json::Value::String(
                ro_crate_action_status(run_state.job_status.as_deref()).to_string(),
            ),
        );
        action.insert(
            "instrument".to_string(),
            serde_json::json!({ "@id": "#hpc-compose" }),
        );
        if !container_refs.is_empty() {
            action.insert(
                "containerImage".to_string(),
                serde_json::Value::Array(container_refs),
            );
        }
        action.insert("object".to_string(), serde_json::Value::Array(objects));
        action.insert("result".to_string(), serde_json::Value::Array(results));
        graph.push(serde_json::Value::Object(action));
    }

    for (rel, sha) in file_digests {
        graph.push(serde_json::json!({
            "@id": rel,
            "@type": "File",
            "encodingFormat": file_encoding_format(rel),
            "sha256": sha
        }));
    }

    serde_json::json!({
        "@context": [
            "https://w3id.org/ro/crate/1.1/context",
            "https://w3id.org/ro/terms/workflow-run/context"
        ],
        "@graph": graph
    })
}

fn write_pretty_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut rendered = serde_json::to_string_pretty(value)?;
    rendered.push('\n');
    secure_io::write_atomic(path, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))
}

fn sha256_bytes(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use super::*;
    use crate::job::model::{JobLineage, LineageRelation, SubmissionBackend};

    #[test]
    fn config_snapshot_keeps_site_aliases_when_another_raw_identifier_equals_one() {
        // Two exported jobs whose raw accounts look like aliases: without
        // reservation, `account-01` gets `account-02`, which is also raw.
        let mut redactor = PublishRedactor::new();
        let first = redactor.pseudonymize_identifier(RedactKind::Account, "account-01");
        let second = redactor.pseudonymize_identifier(RedactKind::Account, "account-02");
        assert_ne!(first, second);
        let partition = redactor.pseudonymize_identifier(RedactKind::Partition, "partition-01");
        let redacted = redact_config_snapshot_yaml(
            "slurm:\n  account: account-01\n  partition: partition-01\n  nodes: 2\n",
            &mut redactor,
            &BTreeSet::new(),
        )
        .expect("redacted snapshot");
        let doc: serde_norway::Value = serde_norway::from_str(&redacted).expect("yaml");
        assert_eq!(doc["slurm"]["account"].as_str(), Some(first.as_str()));
        assert_eq!(doc["slurm"]["partition"].as_str(), Some(partition.as_str()));
        assert_eq!(doc["slurm"]["nodes"].as_u64(), Some(2));
    }

    #[test]
    fn redact_config_snapshot_keeps_safe_readiness_type_and_strips_urls_and_patterns() {
        let mut redactor = PublishRedactor::new();
        let redacted = redact_config_snapshot_yaml(
            "services:\n  server:\n    image: pytorch/pytorch:2.5.1\n    readiness:\n      type: http\n      url: http://secret-host.internal:8080/health?token=abc\n      status_code: 200\n      timeout_seconds: 120\n  worker:\n    image: alpine:3.21\n    readiness:\n      type: log\n      pattern: secret-ready-token\n",
            &mut redactor,
            &BTreeSet::new(),
        )
        .expect("redacted snapshot");
        let doc: serde_norway::Value = serde_norway::from_str(&redacted).expect("yaml");
        assert_eq!(
            doc["services"]["server"]["readiness"]["type"].as_str(),
            Some("http")
        );
        assert_eq!(
            doc["services"]["server"]["readiness"]["status_code"].as_u64(),
            Some(200)
        );
        assert!(doc["services"]["server"]["readiness"].get("url").is_none());
        assert_eq!(
            doc["services"]["worker"]["readiness"]["type"].as_str(),
            Some("log")
        );
        assert!(
            doc["services"]["worker"]["readiness"]
                .get("pattern")
                .is_none()
        );
        assert!(!redacted.contains("secret-host"));
        assert!(!redacted.contains("secret-ready-token"));
    }

    #[test]
    fn redacted_config_snapshot_preserves_phases_nodes_watchdog_and_gpu_in_archive_mode() {
        let mut redactor = PublishRedactor::new();
        let raw = r#"name: pilot-vllm
runtime:
  backend: pyxis
  gpu: auto
x-slurm:
  nodes: 2
  gpus: 1
  cache_dir: /shared/cache
  metrics:
    enabled: true
    interval_seconds: 5
    collectors: [gpu, cpu, slurm]
  watchdog:
    enabled: true
    action: warn
    grace_period_seconds: 60
    gpu:
      window_seconds: 300
      compute_below_pct: 5
      memory_resident_above_pct: 50
    cpu:
      window_seconds: 300
      compute_below_pct: 5
      memory_resident_above_pct: 50
  phases:
    - name: model_load
      enter: { type: service, service: vllm, on: started }
      exit: { type: service, service: vllm, on: healthy }
      expect_idle: [gpu]
  extract:
    - name: acc
      service: eval
      pattern: 'acc=([0-9.]+)'
services:
  vllm:
    image: vllm/vllm-openai:v0.8.5
    x-slurm:
      gpus: 1
      failure_policy: { mode: fail_job }
    readiness:
      type: http
      url: http://127.0.0.1:8000/health
      status_code: 200
      timeout_seconds: 600
"#;
        let redacted =
            redact_config_snapshot_yaml(raw, &mut redactor, &BTreeSet::new()).expect("redacted");
        assert!(
            !redacted.contains("127.0.0.1:8000"),
            "redacted snapshot must strip readiness URL: {redacted}"
        );
        // Full EffectiveComposeConfig deserialization fails because readiness.url is stripped;
        // section-level snapshot readers must still recover phases, nodes, watchdog, and GPU flags.
        let phases = crate::spec::EffectiveComposeConfig::snapshot_declared_phases(&redacted)
            .expect("declared phases must parse from redacted snapshot");
        assert_eq!(phases.len(), 1);
        assert_eq!(phases[0].name, "model_load");
        assert_eq!(
            phases[0].expect_idle,
            vec![crate::spec::PhaseIdleResource::Gpu]
        );
        assert_eq!(
            crate::spec::EffectiveComposeConfig::snapshot_allocation_nodes(&redacted),
            Some(2)
        );
        let watchdog = crate::spec::EffectiveComposeConfig::snapshot_watchdog_config(&redacted)
            .expect("watchdog must parse from redacted snapshot")
            .expect("watchdog present");
        assert!(watchdog.enabled);
        assert_eq!(watchdog.grace_period, 60);
        assert_eq!(
            crate::spec::EffectiveComposeConfig::snapshot_metrics_interval_seconds(&redacted),
            Some(5)
        );
        assert_eq!(
            crate::spec::EffectiveComposeConfig::snapshot_requests_gpu(&redacted),
            Some(true)
        );
        let extract = crate::spec::EffectiveComposeConfig::snapshot_extract_rules(&redacted);
        assert_eq!(extract.len(), 1);
        assert_eq!(extract[0].pattern, "<redacted>");
    }

    #[test]
    fn metric_rows_keep_aliases_that_equal_a_later_raw_name() {
        // `cn0104` gets alias `node-01` before a raw host `node-01` is known;
        // the row's alias must not be mapped again while other fields are
        // still scrubbed.
        let mut redactor = PublishRedactor::new();
        let alias = redactor.pseudonymize_hostname("cn0104");
        let _ = redactor.pseudonymize_hostname("node-01");
        let mut row = serde_json::json!({
            "node": "cn0104", "uuid": "GPU-1", "note": "peer node-01"
        });
        redact_metric_row(&mut row, "gpu.jsonl", &mut redactor, &BTreeSet::new());
        assert_eq!(row["node"], alias.as_str());
        let uuid = row["uuid"].as_str().expect("uuid alias").to_string();
        assert!(uuid.starts_with("gpu-"), "{row}");
        assert_eq!(
            row["note"],
            format!("peer {}", redactor.pseudonymize_hostname("node-01"))
        );
        // A `uuid` outside gpu.jsonl is not a device alias and is scrubbed.
        let mut other = serde_json::json!({"node": "node-01", "uuid": "cn0104"});
        redact_metric_row(&mut other, "slurm.jsonl", &mut redactor, &BTreeSet::new());
        assert_eq!(other["uuid"], alias.as_str());
    }

    #[test]
    fn verify_text_states_that_it_checks_integrity_not_equivalence() {
        let report = RunBundleVerifyReport {
            bundle_dir: PathBuf::from("bundle"),
            verified: true,
            files_verified: 11,
            jobs_replayed: vec!["76009".to_string()],
            trust: None,
            receipt: RunBundleReceipt {
                schema_version: BUNDLE_RECEIPT_SCHEMA_VERSION,
                export_policy_version: BUNDLE_EXPORT_POLICY_VERSION,
                tool_version: "test".to_string(),
                exported_at_unix: 0,
                primary_job_id: "76009".to_string(),
                jobs: Vec::new(),
                omissions: Vec::new(),
                replay_verified: true,
                ro_crate_included: false,
                report_included: false,
                report_html_sha256: None,
                badge_included: false,
                badge_svg_sha256: None,
                provenance_statement_included: false,
            },
            redaction: RedactionSummary::default(),
        };
        let lines = report.text_lines();
        assert_eq!(
            lines[0],
            "Bundle integrity verified: bundle (11 files match SHA256SUMS; 1 job(s) load offline: 76009)"
        );
        let text = lines.join("\n");
        assert!(text.contains("  checked: digests,"), "{text}");
        assert!(
            text.contains("not checked: equivalence with the original run"),
            "{text}"
        );
        assert!(lines.iter().skip(1).all(|line| line.len() <= 80), "{text}");
    }

    fn sample_rich_job_fixture(root: &Path, job_id: &str) -> SubmissionRecord {
        let jobs_dir = root.join(".hpc-compose/jobs");
        let job_root = root.join(".hpc-compose").join(job_id);
        let metrics_dir = job_root.join("metrics");
        let diag_dir = metrics_dir.join("diagnostics");
        let logs_dir = job_root.join("logs");
        let artifacts_dir = job_root.join("artifacts/payload/default");
        fs::create_dir_all(&jobs_dir).expect("jobs dir");
        fs::create_dir_all(&diag_dir).expect("diag dir");
        fs::create_dir_all(&logs_dir).expect("logs dir");
        fs::create_dir_all(&artifacts_dir).expect("artifacts dir");

        let compose = root.join("compose.yaml");
        let overlay = root.join("overlays/site.yaml");
        fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
        let script = jobs_dir.join(format!("{job_id}.sbatch"));
        let script_body = "#!/usr/bin/env bash\n#SBATCH --account=secret-acct\n#SBATCH --partition=gpu-a100\n#SBATCH --qos=priority\necho hf_ABCDEFGHIJKLMNOPQRSTUVWXYZ123456\n";
        fs::write(&script, script_body).expect("script");
        let batch_log = root.join(format!("hpc-compose-{job_id}.out"));
        fs::write(
            &batch_log,
            "running on hkn0101.cluster.local for /home/alice/work with hf_ABCDEFGHIJKLMNOPQRSTUVWXYZ123456\n",
        )
        .expect("batch log");
        let svc_log = logs_dir.join("app.log");
        fs::write(
            &svc_log,
            "started on hkn0101.cluster.local Bearer supersecret-token-xyz\n",
        )
        .expect("svc log");

        fs::write(
            job_root.join("host.json"),
            r#"{"schema_version":1,"captured_at_unix":1796637600,"hostname":"hkn0101.cluster.local","nodelist":"hkn[0101-0102]","slurm_job_id":"777","slurm_cluster_name":"kit-haicore","slurm_partition":"gpu-a100","gpus":[{"index":0,"name":"NVIDIA A100","uuid":"GPU-1111-2222-3333"}]}"#,
        )
        .expect("host.json");
        fs::write(
            job_root.join("state.json"),
            format!(
                r#"{{"schema_version":3,"job_id":"{job_id}","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":false,"updated_at":1796637650,"resume_dir":"/home/alice/resume","services":[{{"service_name":"app","completed_successfully":true,"nodelist":"hkn0101.cluster.local","log_path":"{}","started_at":100,"finished_at":200,"last_exit_code":0}}]}}"#,
                svc_log.display()
            ),
        )
        .expect("state.json");
        fs::write(
            metrics_dir.join("meta.json"),
            r#"{"schema_version":1,"job_id":"777","interval_seconds":5,"started_at":1796637600,"stopped_at":1796637650,"collectors":[{"name":"gpu","status":"ok","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}]}"#,
        )
        .expect("meta.json");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            r#"{"ts":1796637600,"collector":"gpu","status":"ok","node":"hkn0101.cluster.local"}"#,
        )
        .expect("coverage");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            "{\"ts\":1796637600,\"node\":\"hkn0101.cluster.local\",\"gpu\":0,\"uuid\":\"GPU-1111-2222-3333\",\"util_gpu\":80,\"mem_used_mib\":4000,\"mem_total_mib\":40960,\"power_w\":200.0}\n{\"ts\":1796637610,\"node\":\"hkn0101.cluster.local\",\"gpu\":0,\"uuid\":\"GPU-1111-2222-3333\",\"util_gpu\":90,\"mem_used_mib\":4200,\"mem_total_mib\":40960,\"power_w\":220.0}\n",
        )
        .expect("gpu.jsonl");
        fs::write(
            metrics_dir.join("cpu.jsonl"),
            "{\"ts\":1796637600,\"node\":\"hkn0101.cluster.local\",\"cpu_pct\":55.0}\n",
        )
        .expect("cpu.jsonl");
        fs::write(
            metrics_dir.join("slurm.jsonl"),
            "{\"ts\":1796637600,\"job_step\":\"777.0\",\"nodelist\":\"hkn[0101-0102]\",\"ave_cpu\":\"00:01:00\"}\n",
        )
        .expect("slurm.jsonl");
        fs::write(
            metrics_dir.join("steps.jsonl"),
            "{\"step_id\":\"777.0\",\"service\":\"app\",\"node\":\"hkn0101.cluster.local\"}\n",
        )
        .expect("steps.jsonl");
        fs::write(
            metrics_dir.join("gpu_processes.jsonl"),
            "{\"ts\":1796637600,\"pid\":999,\"cmdline\":\"secret-cmd\"}\n",
        )
        .expect("gpu_processes");
        fs::write(diag_dir.join("env.txt"), "SECRET_KEY=never-export-me\n").expect("diag env");

        fs::write(artifacts_dir.join("result.txt"), "accuracy=0.95\n").expect("artifact payload");
        fs::write(
            job_root.join("artifacts/manifest.json"),
            r#"{"schema_version":4,"job_id":"777","job_outcome":"succeeded","attempt":1,"collected_at":"2026-12-07T00:00:00Z","collect_policy":"always","resume_dir":"/home/alice/resume","declared_source_patterns":["/hpc-compose/job/result.txt"],"matched_source_paths":["/home/alice/run/result.txt"],"copied_relative_paths":["default/result.txt"],"warnings":[],"bundles":{}}"#,
        )
        .expect("manifest");

        SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: job_id.to_string(),
            submitted_at: 1_796_637_600,
            compose_file: compose,
            overlay_files: vec![overlay],
            submit_dir: root.to_path_buf(),
            script_path: script.clone(),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log,
            batch_log_managed: true,
            service_logs: BTreeMap::from([("app".to_string(), svc_log)]),
            artifact_export_dir: Some("/home/alice/results".to_string()),
            resume_dir: Some(PathBuf::from("/home/alice/resume")),
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(
                "x-slurm:\n  account: secret-acct\n  partition: gpu-a100\n  cache_dir: /home/alice/cache\nservices:\n  app:\n    image: alpine:3.20\n"
                    .to_string(),
            ),
            cached_artifacts: vec![root.join("cache/base/img.sqsh")],
            provenance: None,
            script_sha256: Some(sha256_bytes(script_body.as_bytes())),
            archived_script_path: Some(script),
            lineage: Some(JobLineage {
                parent_job_id: "700".to_string(),
                root_job_id: "700".to_string(),
                relation: LineageRelation::Resume,
                parent_compose_file: Some(PathBuf::from("/home/alice/old/compose.yaml")),
            }),
            cluster_profile: Some("haicore".to_string()),
        }
    }

    #[test]
    fn private_launchers_stay_out_of_bundles_after_secret_rotation() {
        for kind in [
            SubmissionKind::Main,
            SubmissionKind::Run,
            SubmissionKind::Notebook,
        ] {
            let temp = tempfile::tempdir().unwrap();
            let root = temp.path();
            let mut record = sample_rich_job_fixture(root, "777");
            record.kind = kind;
            record.config_snapshot_yaml =
                Some("services:\n  app:\n    environment:\n      LABEL: <redacted>\n".into());
            let secret = "old-opaque-value-414";
            record.provenance = Some(crate::job::provenance::JobProvenance {
                tool_version: "test".into(),
                git: Some(crate::job::provenance::GitProvenance {
                    sha: "abc".into(),
                    dirty: false,
                    branch: Some(secret.into()),
                }),
                image_refs: BTreeMap::from([(
                    "app".into(),
                    format!("docker://{secret}@registry/app"),
                )]),
                image_digests: BTreeMap::new(),
                staged_inputs: BTreeMap::from([(
                    format!("hf://{secret}"),
                    "dataset-digest".into(),
                )]),
                source_content_hash: None,
                service_wraps: std::collections::BTreeMap::new(),
            });
            let script = format!("export LABEL='{secret}'\n");
            fs::write(&record.script_path, &script).unwrap();
            record.script_sha256 = Some(sha256_bytes(script.as_bytes()));
            if kind == SubmissionKind::Run {
                record.command_override = Some(vec!["train".into()]);
                record.config_snapshot_yaml = None;
            }
            if kind == SubmissionKind::Notebook {
                record.command_override = Some(vec![
                    "jupyter".into(),
                    "--ServerApp.token".into(),
                    secret.into(),
                ]);
                fs::write(&record.batch_log, format!("connection: {secret}")).unwrap();
            }
            let out_dir = root.join("bundle");
            let options = RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: true,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::from(["replacement-credential".to_string()]),
                archive_boundary: Some(root.to_owned()),
                report_generator: None,
                badge_generator: None,
            };
            let report = export_run_bundle(std::slice::from_ref(&record), &options).unwrap();
            let job = &report.receipt.jobs[0];
            assert_eq!(job.submitted_script_source_sha256, record.script_sha256);
            assert!(job.submitted_script_exported_sha256.is_none());
            assert!(!out_dir.join(".hpc-compose/jobs/777.sbatch").exists());
            assert!(record.script_path.is_file());
            if kind == SubmissionKind::Notebook {
                assert!(job.included_logs.is_empty());
                assert!(!out_dir.join(".hpc-compose/777/logs").exists());
            }
            let published = fs::read_to_string(out_dir.join(".hpc-compose/jobs/777.json")).unwrap();
            assert!(!published.contains(secret));
            assert!(published.contains("dataset-digest"));
            assert!(report.receipt.replay_verified);
        }
    }

    #[test]
    fn export_with_logs_artifacts_ro_crate_tarball_and_verify_error_paths() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("src");
        let out_dir = tmpdir.path().join("bundle");
        fs::create_dir_all(&root).expect("src");
        let record = sample_rich_job_fixture(&root, "777");

        let summary = export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: true,
                include_artifacts: true,
                include_annotations: false,
                ro_crate: true,
                tarball: true,
                known_secrets: BTreeSet::from(["supersecret-token-xyz".to_string()]),
                archive_boundary: None,
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export rich bundle");

        assert!(summary.receipt.replay_verified);
        assert!(summary.ro_crate_path.is_some());
        assert!(summary.tarball_path.is_some());
        assert!(summary.tarball_sha256.is_some());
        assert!(
            !out_dir
                .join(".hpc-compose/777/metrics/diagnostics/env.txt")
                .exists()
        );
        assert!(
            !out_dir
                .join(".hpc-compose/777/metrics/gpu_processes.jsonl")
                .exists()
        );
        assert!(out_dir.join(".hpc-compose/777/logs/app.log").is_file());
        assert!(
            out_dir
                .join(".hpc-compose/777/artifacts/payload/default/result.txt")
                .is_file()
        );

        let verify_ok = verify_run_bundle(&out_dir).expect("verify ok");
        assert!(verify_ok.verified, "{verify_ok:?}");
        assert!(verify_ok.receipt.replay_verified);

        // Tamper with a log file -> verify catches SHA256 mismatch.
        fs::write(out_dir.join(".hpc-compose/777/logs/app.log"), "tampered\n").expect("tamper");
        assert!(verify_run_bundle(&out_dir).is_err());

        // Missing directory & missing receipt fail cleanly.
        assert!(verify_run_bundle(&tmpdir.path().join("does-not-exist")).is_err());
        let empty = tmpdir.path().join("empty-bundle");
        fs::create_dir_all(&empty).expect("empty");
        assert!(verify_run_bundle(&empty).is_err());
    }

    #[test]
    fn export_and_verify_harden_redaction_nested_env_digest_boundaries_tarball_and_metadata() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("src");
        fs::create_dir_all(&root).expect("src");
        let mut record = sample_rich_job_fixture(&root, "778");

        // Exercise extra sensitive fields that must be scrubbed or excluded:
        // - username "batch" with service "batch-worker" (must not corrupt state.json service_name)
        // - cached_artifacts, cluster_profile, local image_refs, notify.email.to, reservation
        // - nested .env file under artifacts/payload/default/sub/.env
        record.cluster_profile = Some("secret-cluster-name".to_string());
        record.cached_artifacts = vec![PathBuf::from("/lustre/project/batch/cache/app.sqsh")];
        record.provenance = Some(crate::job::provenance::JobProvenance {
            tool_version: "0.4.0".to_string(),
            git: None,
            image_refs: BTreeMap::from([(
                "batch-worker".to_string(),
                "/hkfs/work/workspace/scratch/batch/local.sqsh".to_string(),
            )]),
            image_digests: BTreeMap::new(),
            staged_inputs: BTreeMap::new(),
            source_content_hash: None,
            service_wraps: std::collections::BTreeMap::new(),
        });
        record.config_snapshot_yaml = Some(
            "x-slurm:\n  account: secret-acct\n  partition: gpu-a100\n  cache_dir: /home/batch/cache\n  reservation: maint-99\n  notify:\n    email:\n      to: ops@example.edu\nservices:\n  batch-worker:\n    image: /hkfs/work/workspace/scratch/batch/local.sqsh\n"
                .to_string(),
        );
        let runtime_dir = root.join(".hpc-compose/778");
        fs::write(
            runtime_dir.join("state.json"),
            r#"{"schema_version":1,"job_id":"778","status":"completed","services":[{"service_name":"batch-worker","completed_successfully":true,"last_exit_code":0}]}"#,
        )
        .expect("state.json");
        let nested_env = runtime_dir.join("artifacts/payload/default/sub/.env");
        fs::create_dir_all(nested_env.parent().expect("parent")).expect("sub dir");
        fs::write(&nested_env, "PRIVATE_API_KEY=nested-secret-value\n").expect("nested env");
        let manifest_path = runtime_dir.join("artifacts/manifest.json");
        fs::write(
            &manifest_path,
            r#"{"schema_version":4,"job_id":"778","job_outcome":"succeeded","attempt":1,"collected_at":"2026-12-07T00:00:00Z","collect_policy":"always","resume_dir":"/home/batch/resume","declared_source_patterns":["/hpc-compose/job/result.txt"],"matched_source_paths":["/home/batch/run/result.txt","/home/batch/run/sub/.env"],"copied_relative_paths":["default/result.txt","default/sub/.env"],"warnings":[],"bundles":{}}"#,
        )
        .expect("write manifest");

        // First export with tarball + artifacts.
        let out_a = tmpdir.path().join("bundle-a");
        let summary_a = export_run_bundle(
            &[record.clone()],
            &RunBundleExportOptions {
                out_dir: out_a.clone(),
                include_logs: true,
                include_artifacts: true,
                include_annotations: false,
                ro_crate: true,
                tarball: true,
                known_secrets: BTreeSet::from(["supersecret-token-xyz".to_string()]),
                archive_boundary: Some(root.clone()),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export bundle-a");

        // Nested .env must be omitted and manifest.json reconciled.
        assert!(
            !out_a
                .join(".hpc-compose/778/artifacts/payload/default/sub/.env")
                .exists()
        );
        assert!(
            summary_a
                .receipt
                .omissions
                .iter()
                .any(|o| o.reason.contains(".env")),
            "expected omission for nested .env: {:?}",
            summary_a.receipt.omissions
        );
        let exported_manifest =
            fs::read_to_string(out_a.join(".hpc-compose/778/artifacts/manifest.json"))
                .expect("exported manifest");
        assert!(!exported_manifest.contains(".env"), "{exported_manifest}");

        // Exported job JSON & effective config must scrub sensitive fields while
        // preserving `batch-worker` in state.json.
        let exported_job =
            fs::read_to_string(out_a.join(".hpc-compose/jobs/778.json")).expect("job json");
        for forbidden in [
            "secret-cluster-name",
            "ops@example.edu",
            "maint-99",
            "/lustre/project/batch",
            "/hkfs/work/workspace/scratch/batch",
            "nested-secret-value",
        ] {
            assert!(
                !exported_job.contains(forbidden),
                "exported job JSON leaked '{forbidden}': {exported_job}"
            );
        }
        let exported_state =
            fs::read_to_string(out_a.join(".hpc-compose/778/state.json")).expect("state.json");
        assert!(
            exported_state.contains("\"batch-worker\""),
            "service name must be preserved in state.json: {exported_state}"
        );

        // The tarball is deterministic for a given export time: the receipt
        // sealed into it records `exported_at_unix` (the current second), so
        // two exports of the same input give the same bytes when both carry
        // the same second. Each export goes to a directory with the basename
        // `same-bundle` (the basename is the path prefix inside the tarball)
        // under a parent of its own. A pair with the clock ticking between
        // its two exports says nothing, and is exported again.
        const MAX_EXPORT_PAIRS: usize = 20;
        let export_same_bundle = || {
            let parent = tempfile::tempdir().expect("parent of same-bundle");
            export_run_bundle(
                &[record.clone()],
                &RunBundleExportOptions {
                    out_dir: parent.path().join("same-bundle"),
                    include_logs: false,
                    include_artifacts: false,
                    include_annotations: false,
                    ro_crate: false,
                    tarball: true,
                    known_secrets: BTreeSet::new(),
                    archive_boundary: Some(root.clone()),
                    report_generator: None,
                    badge_generator: None,
                },
            )
            .expect("tarball export")
        };
        let mut export_seconds = Vec::new();
        let same_second_pair = (0..MAX_EXPORT_PAIRS).find_map(|_| {
            let first = export_same_bundle();
            let second = export_same_bundle();
            export_seconds.push((
                first.receipt.exported_at_unix,
                second.receipt.exported_at_unix,
            ));
            (first.receipt.exported_at_unix == second.receipt.exported_at_unix)
                .then_some((first, second))
        });
        let Some((t1, t2)) = same_second_pair else {
            panic!(
                "the clock ticked between the two exports of every one of {MAX_EXPORT_PAIRS} \
                 pairs, so no two tarballs with the same export time could be compared \
                 (exported_at_unix of each pair: {export_seconds:?})"
            );
        };
        assert!(t1.tarball_sha256.is_some(), "the export wrote a tarball");
        assert_eq!(
            t1.tarball_sha256, t2.tarball_sha256,
            "two exports of the same run with the same exported_at_unix ({}) must yield the \
             same tarball sha256",
            t1.receipt.exported_at_unix
        );
        // Existing sibling tarball must refuse clobbering AND leave no partial out_dir.
        let clobber_out = tmpdir.path().join("clobber-test");
        fs::write(tmpdir.path().join("clobber-test.tar.gz"), b"existing").expect("existing tar");
        let err = export_run_bundle(
            &[record.clone()],
            &RunBundleExportOptions {
                out_dir: clobber_out.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: true,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root.clone()),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect_err("must refuse to clobber existing tarball");
        assert!(err.to_string().contains("already exists"), "got: {err:#}");
        assert!(
            !clobber_out.exists(),
            "failed pre-check must not leave partial out_dir behind"
        );

        // Mutable script digest mismatch -> rendered.sbatch omitted with omission entry.
        let mut mismatch_rec = record.clone();
        mismatch_rec.script_sha256 = Some("0".repeat(64));
        let mismatch_out = tmpdir.path().join("bundle-mismatch");
        let mismatch_summary = export_run_bundle(
            &[mismatch_rec],
            &RunBundleExportOptions {
                out_dir: mismatch_out.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root.clone()),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export with mismatched script digest");
        assert!(!mismatch_out.join(".hpc-compose/jobs/778.sbatch").exists());
        assert!(
            mismatch_summary
                .receipt
                .omissions
                .iter()
                .any(|o| o.reason.contains("sha256") || o.reason.contains("digest")),
            "expected digest mismatch omission: {:?}",
            mismatch_summary.receipt.omissions
        );

        // verify_run_bundle catches tampered effective_config_sha256 even when SHA256SUMS matches.
        let verify_dir = tmpdir.path().join("bundle-verify-tamper");
        export_run_bundle(
            &[record.clone()],
            &RunBundleExportOptions {
                out_dir: verify_dir.clone(),
                include_logs: false,
                include_artifacts: true,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root.clone()),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export verify_dir");
        let receipt_path = verify_dir.join(RECEIPT_FILE_NAME);
        let mut receipt_val: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&receipt_path).expect("read receipt"))
                .expect("parse receipt");
        receipt_val["jobs"][0]["effective_config_sha256"] = serde_json::json!("f".repeat(64));
        fs::write(
            &receipt_path,
            serde_json::to_string_pretty(&receipt_val).expect("ser receipt"),
        )
        .expect("write tampered receipt");
        // Recompute SHA256SUMS so checksum verification passes and semantic metadata check fires.
        let sums_path = verify_dir.join(CHECKSUMS_FILE_NAME);
        let sums_raw = fs::read_to_string(&sums_path).expect("read sums");
        let new_receipt_sha =
            crate::job::file_digest::sha256_file(&receipt_path).expect("receipt sha");
        let receipt_suffix = format!("  {RECEIPT_FILE_NAME}");
        let updated_sums = sums_raw
            .lines()
            .map(|line| {
                if line.ends_with(&receipt_suffix) {
                    format!("{new_receipt_sha}{receipt_suffix}")
                } else {
                    line.to_string()
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
            + "\n";
        fs::write(&sums_path, updated_sums).expect("write sums");
        let verify_err = verify_run_bundle(&verify_dir)
            .expect_err("tampered effective_config_sha256 must fail verification");
        assert!(
            verify_err.to_string().contains("effective_config_sha256"),
            "unexpected verify err: {verify_err:#}"
        );

        // Omitted launchers are never read, even through escaping symlinks.
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let outside_secret = tmpdir.path().join("outside-secret.sbatch");
            fs::write(&outside_secret, "TOPSECRET_OUTSIDE_FILE\n").expect("outside secret");
            let mut escape_rec = record;
            let link_script = root.join("escape.sbatch");
            symlink(&outside_secret, &link_script).expect("symlink");
            escape_rec.archived_script_path = Some(link_script);
            let esc_out = tmpdir.path().join("bundle-escape");
            let report = export_run_bundle(
                &[escape_rec],
                &RunBundleExportOptions {
                    out_dir: esc_out.clone(),
                    include_logs: false,
                    include_artifacts: false,
                    include_annotations: false,
                    ro_crate: false,
                    tarball: false,
                    known_secrets: BTreeSet::new(),
                    archive_boundary: Some(root),
                    report_generator: None,
                    badge_generator: None,
                },
            )
            .expect("export never follows the private script");
            assert!(
                report.receipt.jobs[0]
                    .submitted_script_exported_sha256
                    .is_none()
            );
            assert!(!esc_out.join(".hpc-compose/jobs/778.sbatch").exists());
            assert_eq!(
                fs::read_to_string(outside_secret).unwrap(),
                "TOPSECRET_OUTSIDE_FILE\n"
            );
        }
    }

    #[test]
    fn export_and_verify_pseudonymize_events_jsonl_seal_digest_and_exclude_annotations() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let record = sample_rich_job_fixture(&root, "9501");
        let job_root = root.join(".hpc-compose").join("9501");
        fs::create_dir_all(&job_root).expect("job root");
        fs::write(
            job_root.join("events.jsonl"),
            concat!(
                "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
                "{\"seq\":2,\"ts_unix\":1700000102,\"attempt\":0,\"kind\":\"service.exited\",\"service\":\"app\",\"log_offset\":128,\"exit_code\":0,\"node\":\"hkn0421\"}\n",
                "{\"seq\":3,\"ts_unix\":1700000105,\"attempt\":0,\"kind\":\"job.finished\",\"job_status\":\"COMPLETED\",\"exit_code\":0}\n",
            ),
        )
        .expect("write events");
        fs::write(
            job_root.join("annotations.jsonl"),
            "{\"note\":\"local human triage note\"}\n",
        )
        .expect("write annotations");

        let out_dir = tmpdir.path().join("bundle-events");
        let report = export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: None,
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export bundle with events");
        assert!(report.receipt.jobs[0].events_sha256.is_some());
        assert!(
            report
                .receipt
                .omissions
                .iter()
                .any(|o| o.category == "annotations" && o.job_id.as_deref() == Some("9501"))
        );
        assert!(!out_dir.join(".hpc-compose/9501/annotations.jsonl").exists());

        let exported_events =
            fs::read_to_string(out_dir.join(".hpc-compose/9501/events.jsonl")).expect("events");
        assert!(
            !exported_events.contains("hkn0421"),
            "raw hostname leaked into exported events.jsonl: {exported_events}"
        );
        assert!(
            exported_events.contains("\"node\":\"node-"),
            "{exported_events}"
        );

        let verified = verify_run_bundle(&out_dir).expect("verify bundle");
        assert!(verified.verified);

        // Tampering events.jsonl must fail verify_run_bundle.
        fs::write(
            out_dir.join(".hpc-compose/9501/events.jsonl"),
            "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"job.started\"}\n",
        )
        .expect("tamper events");
        let err = verify_run_bundle(&out_dir).expect_err("tampered events must fail verify");
        assert!(
            err.to_string().contains("SHA-256 mismatch")
                || err.to_string().contains("events.jsonl"),
            "unexpected err: {err:#}"
        );
    }

    #[test]
    fn export_scrubs_json_escaped_log_secrets_translates_offsets_skips_torn_events_and_rejects_sha256sums_symlink()
     {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let record = sample_rich_job_fixture(&root, "9502");
        let job_root = root.join(".hpc-compose/9502");

        // Log has line 0 with a JSON-escaped secret containing quotes and backslashes,
        // and line 1 with clean text.
        let secret = "tok\"quote\\slash-secret-value";
        let line0 = "{\"level\":\"info\",\"msg\":\"cred=tok\\\"quote\\\\slash-secret-value\"}\n";
        let line1 = "clean second line\n";
        let raw_log = format!("{line0}{line1}");
        let line1_orig_offset = line0.len() as u64;
        let mid_redacted_offset = 10_u64;
        let eof_orig_offset = raw_log.len() as u64;
        fs::write(job_root.join("logs/app.log"), &raw_log).expect("write log");

        // Events include line-start offset, mid-redacted-line offset, EOF offset, plus a torn line.
        fs::write(
            job_root.join("events.jsonl"),
            format!(
                "{{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"service.started\",\"service\":\"app\",\"log_offset\":{mid_redacted_offset}}}\n\
                 {{torn-json-line\n\
                 {{\"seq\":2,\"ts_unix\":1700000101,\"attempt\":0,\"kind\":\"service.ready\",\"service\":\"app\",\"log_offset\":{line1_orig_offset}}}\n\
                 {{\"seq\":3,\"ts_unix\":1700000102,\"attempt\":0,\"kind\":\"service.exited\",\"service\":\"app\",\"log_offset\":{eof_orig_offset}}}\n"
            ),
        )
        .expect("write events");

        let out_dir = tmpdir.path().join("bundle-jsonl-scrub");
        let report = export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: true,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::from([secret.to_string()]),
                archive_boundary: None,
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export bundle");
        assert!(
            report
                .receipt
                .omissions
                .iter()
                .any(|o| o.category == "malformed_events"),
            "expected malformed_events omission: {:?}",
            report.receipt.omissions
        );

        let scrubbed_log =
            fs::read_to_string(out_dir.join(".hpc-compose/9502/logs/app.log")).expect("log");
        assert!(!scrubbed_log.contains("quote"));
        assert!(!scrubbed_log.contains("slash-secret-value"));
        assert!(scrubbed_log.contains("cred=<redacted>"));
        let expected_line1_new_offset = scrubbed_log.find("clean second line").unwrap() as u64;
        let expected_eof_new_offset = scrubbed_log.len() as u64;

        let exported_events: Vec<JobEvent> =
            fs::read_to_string(out_dir.join(".hpc-compose/9502/events.jsonl"))
                .expect("events")
                .lines()
                .map(|l| serde_json::from_str(l).expect("event json"))
                .collect();
        assert_eq!(exported_events.len(), 3);
        // Mid-redacted-line offset omitted as None.
        assert_eq!(exported_events[0].log_offset, None);
        // Line 1 start offset translated to exact new line 1 byte offset!
        assert_eq!(
            exported_events[1].log_offset,
            Some(expected_line1_new_offset)
        );
        // EOF offset translated to exact new EOF!
        assert_eq!(exported_events[2].log_offset, Some(expected_eof_new_offset));

        assert!(verify_run_bundle(&out_dir).expect("verify").verified);

        // Symlinked SHA256SUMS must be rejected before reading.
        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let sums_path = out_dir.join(CHECKSUMS_FILE_NAME);
            let backup_sums = tmpdir.path().join("real-sums.txt");
            fs::rename(&sums_path, &backup_sums).expect("move sums");
            symlink(&backup_sums, &sums_path).expect("symlink sums");
            let err = verify_run_bundle(&out_dir).expect_err("symlinked SHA256SUMS must fail");
            assert!(
                err.to_string().contains("symlink"),
                "unexpected error: {err:#}"
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn export_resolves_validated_resume_attempt_symlinks() {
        use std::os::unix::fs::symlink;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let record = sample_rich_job_fixture(&root, "9503");
        let job_root = root.join(".hpc-compose/9503");
        let attempt_dir = job_root.join("attempts/1");
        fs::create_dir_all(&attempt_dir).expect("attempt 1");

        // Move state.json, host.json, metrics/, logs/ under attempts/1 and replace
        // top-level entries with standard resume-layout latest symlinks.
        for child in ["state.json", "host.json", "metrics", "logs"] {
            let src = job_root.join(child);
            let dst = attempt_dir.join(child);
            fs::rename(&src, &dst).expect("move into attempt 1");
            symlink(PathBuf::from("attempts/1").join(child), &src).expect("resume symlink");
        }
        fs::write(
            attempt_dir.join("events.jsonl"),
            "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":1,\"kind\":\"job.started\",\"is_resume\":true}\n",
        )
        .expect("write attempt events");
        symlink("attempts/1/events.jsonl", job_root.join("events.jsonl")).expect("events symlink");

        let out_dir = tmpdir.path().join("bundle-resumed");
        let report = export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: true,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("resumed job bundle export should succeed");
        assert!(report.receipt.jobs[0].state_sha256.is_some());
        assert!(report.receipt.jobs[0].events_sha256.is_some());
        assert!(!report.receipt.jobs[0].included_logs.is_empty());
        assert!(
            verify_run_bundle(&out_dir)
                .expect("verify resumed")
                .verified
        );
    }

    #[test]
    fn export_materializes_and_verifies_app_metrics_without_raw_logs() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let mut record = sample_rich_job_fixture(&root, "9504");
        record.config_snapshot_yaml = Some(
            "name: train\nruntime:\n  backend: pyxis\n  gpu: auto\nx-slurm:\n  cache_dir: /shared/cache\n  extract:\n    - name: eval_acc\n      service: api\n      pattern: 'step=(?P<step>\\d+)\\s+acc=(?P<value>[0-9.]+)'\n      unit: '%'\n      direction: higher_is_better\nservices:\n  api:\n    image: busybox\n".to_string(),
        );
        let job_root = root.join(".hpc-compose/9504");
        fs::create_dir_all(job_root.join("logs")).expect("logs dir");
        fs::write(
            job_root.join("logs/api.log"),
            "2026-12-15T10:00:05Z INFO step=10 acc=62.5\n\
             2026-12-15T10:00:15Z INFO step=20 acc=78.0\n",
        )
        .expect("write log");
        fs::write(
            job_root.join("app_metrics.jsonl"),
            "{\"ts\":1765792805,\"metric\":\"train_loss\",\"value\":2.4,\"step\":10,\"direction\":\"lower_is_better\"}\n\
             {\"ts\":1765792815,\"metric\":\"train_loss\",\"value\":0.9,\"step\":20,\"direction\":\"lower_is_better\"}\n",
        )
        .expect("write sidecar");

        let out_dir = tmpdir.path().join("bundle-app-metrics");
        let report = export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export with app metrics");

        assert!(report.receipt.jobs[0].app_metrics_sha256.is_some());
        assert!(report.receipt.jobs[0].included_logs.is_empty());
        assert!(verify_run_bundle(&out_dir).expect("verify").verified);

        // Redacted config snapshot retains rule metadata but redacts raw regex pattern.
        let exported_record =
            super::super::record::load_submission_record_from_archive_root(&out_dir, Some("9504"))
                .expect("reload exported record");
        let snap = exported_record
            .config_snapshot_yaml
            .as_deref()
            .expect("config snapshot");
        assert!(snap.contains("eval_acc"), "{snap}");
        assert!(snap.contains("<redacted>"), "{snap}");
        assert!(!snap.contains("(?P<step>"), "{snap}");

        // Offline replay loads BOTH sidecar train_loss and log-extracted eval_acc even without logs!
        let replayed = super::super::app_metrics::load_app_metrics_for_record(
            &exported_record,
            1_765_792_800,
            30.0,
            None,
            Some(&out_dir),
        );
        let names: Vec<&str> = replayed.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["eval_acc", "train_loss"]);
        assert_eq!(replayed[0].last, 78.0);
        assert_eq!(replayed[1].last, 0.9);

        // Tampering app_metrics.jsonl must fail bundle verification.
        fs::write(out_dir.join(".hpc-compose/9504/app_metrics.jsonl"), "{}\n").expect("tamper");
        assert!(verify_run_bundle(&out_dir).is_err());
    }

    #[test]
    fn export_emits_valid_ro_crate_and_slsa_v1_provenance_statement_with_prepare_chain() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let mut record = sample_rich_job_fixture(&root, "9601");
        record.script_sha256 = Some("a".repeat(64));
        record.provenance = Some(super::super::provenance::JobProvenance {
            tool_version: "0.4.0".into(),
            git: Some(super::super::provenance::GitProvenance {
                sha: "deadbeef1234567890".into(),
                dirty: false,
                branch: Some("private-branch".into()),
            }),
            image_refs: BTreeMap::from([(
                "api".into(),
                "docker://ghcr.io/org/api@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into(),
            )]),
            image_digests: BTreeMap::from([(
                "api".into(),
                super::super::provenance::ResolvedImageDigest {
                    artifact_sha256: Some("b".repeat(64)),
                    registry_digest: Some(format!("sha256:{}", "0".repeat(64))),
                    base_artifact_sha256: Some("c".repeat(64)),
                    prepare_recipe_sha256: Some("d".repeat(64)),
                    base_verification: None,
                    runtime_verification: None,
                },
            )]),
            staged_inputs: BTreeMap::new(),
            source_content_hash: Some("e".repeat(64)),
service_wraps: std::collections::BTreeMap::new(),
        });

        let out_dir = tmpdir.path().join("bundle-prov");
        let report = export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: true,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: Some(|_, _| Ok(b"<!doctype html><html></html>".to_vec())),
                badge_generator: None,
            },
        )
        .expect("export bundle with ro-crate + provenance");

        assert!(report.receipt.provenance_statement_included);
        assert!(report.receipt.report_html_sha256.is_some());
        let job_entry = &report.receipt.jobs[0];
        assert_eq!(
            job_entry.source_git_sha.as_deref(),
            Some("deadbeef1234567890")
        );
        assert_eq!(job_entry.source_git_dirty, Some(false));
        assert_eq!(
            job_entry
                .service_images
                .get("api")
                .and_then(|d| d.base_artifact_sha256.as_deref()),
            Some("c".repeat(64).as_str())
        );
        assert_eq!(
            job_entry
                .service_images
                .get("api")
                .and_then(|d| d.prepare_recipe_sha256.as_deref()),
            Some("d".repeat(64).as_str())
        );

        // 1. Validate in-toto Statement v1 / SLSA Provenance v1.
        let stmt: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(out_dir.join(PROVENANCE_STATEMENT_FILE_NAME)).expect("read stmt"),
        )
        .expect("parse stmt");
        assert_eq!(stmt["_type"], IN_TOTO_STATEMENT_V1_TYPE);
        assert_eq!(stmt["predicateType"], SLSA_PROVENANCE_V1_PREDICATE_TYPE);
        assert_eq!(
            stmt["predicate"]["buildDefinition"]["buildType"],
            HPC_COMPOSE_SLURM_RUN_BUILD_TYPE
        );
        let deps = stmt["predicate"]["buildDefinition"]["resolvedDependencies"]
            .as_array()
            .expect("resolvedDependencies");
        assert!(
            deps.iter().any(
                |d| d["annotations"]["base_artifact_sha256"] == "c".repeat(64)
                    && d["annotations"]["prepare_recipe_sha256"] == "d".repeat(64)
            ),
            "container prepare derivation must appear in SLSA resolvedDependencies: {deps:?}"
        );
        // Private git branch must never leak into the statement.
        assert!(!stmt.to_string().contains("private-branch"));

        // 2. Validate Workflow Run RO-Crate 0.5 conformance fields.
        let crate_json: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(out_dir.join(RO_CRATE_FILE_NAME)).expect("read ro-crate"),
        )
        .expect("parse ro-crate");
        let contexts = crate_json["@context"].as_array().expect("@context array");
        assert!(contexts.contains(&serde_json::json!("https://w3id.org/ro/crate/1.1/context")));
        assert!(contexts.contains(&serde_json::json!(
            "https://w3id.org/ro/terms/workflow-run/context"
        )));
        let graph = crate_json["@graph"].as_array().expect("@graph array");
        let root_ds = graph
            .iter()
            .find(|n| n["@id"] == "./")
            .expect("root dataset");
        assert!(
            root_ds["description"]
                .as_str()
                .is_some_and(|s| !s.is_empty())
        );
        assert!(
            root_ds["datePublished"]
                .as_str()
                .is_some_and(|s| s.ends_with('Z'))
        );
        assert_eq!(root_ds["license"]["@id"], "#license-unspecified");
        assert!(
            graph
                .iter()
                .any(|n| n["@id"] == "https://w3id.org/ro/wfrun/process/0.5"
                    && n["@type"] == "CreativeWork"
                    && n["version"] == "0.5"),
            "Process Run Crate 0.5 profile node must exist in @graph"
        );
        assert!(
            graph
                .iter()
                .any(|n| n["@id"] == "#verify-bundle" && n["@type"] == "CheckAction"),
            "CheckAction #verify-bundle must exist in @graph"
        );
        assert!(
            graph.iter().any(|n| n["@id"] == "#container-9601-api"
                && n["@type"] == "ContainerImage"
                && n["sha256"] == "b".repeat(64)),
            "ContainerImage node must carry artifact sha256"
        );
        let action = graph
            .iter()
            .find(|n| n["@id"] == "#job-9601")
            .expect("CreateAction");
        assert!(
            action["startTime"]
                .as_str()
                .is_some_and(|s| s.ends_with('Z'))
        );
        assert_eq!(
            action["actionStatus"],
            "http://schema.org/CompletedActionStatus"
        );
        let results = action["result"].as_array().expect("result array");
        assert!(results.contains(&serde_json::json!({ "@id": REPORT_FILE_NAME })));
        assert!(
            graph
                .iter()
                .any(|n| n["@id"] == PROVENANCE_STATEMENT_FILE_NAME
                    && n["@type"] == "File"
                    && n["encodingFormat"] == "application/json"),
            "provenance-statement.json must be indexed in RO-Crate @graph"
        );
    }

    #[test]
    fn verify_run_bundle_rejects_artifact_payload_mismatch_against_manifest_even_if_sha256sums_rewritten()
     {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let record = sample_rich_job_fixture(&root, "9602");
        let art_dir = root.join(".hpc-compose/9602/artifacts");
        let payload_dir = art_dir.join("payload");
        fs::create_dir_all(&payload_dir).expect("payload dir");
        let payload_file = payload_dir.join("model.bin");
        fs::write(&payload_file, b"original-weights").expect("write payload");
        let good_sha = sha256_file(&payload_file).expect("sha");
        let manifest = ArtifactManifest {
            schema_version: 4,
            job_id: "9602".into(),
            collect_policy: "always".into(),
            collected_at: "2026-12-15T10:00:00Z".into(),
            job_outcome: "completed".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["/hpc-compose/job/model.bin".into()],
            matched_source_paths: vec!["/hpc-compose/job/model.bin".into()],
            copied_relative_paths: vec!["model.bin".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::from([("model.bin".into(), Some(good_sha))]),
        };
        write_pretty_json(&art_dir.join("manifest.json"), &manifest).expect("write manifest");

        let out_dir = tmpdir.path().join("bundle-art-check");
        export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: false,
                include_artifacts: true,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export with artifacts");
        assert!(
            verify_run_bundle(&out_dir)
                .expect("initial verify")
                .verified
        );

        // Tamper payload AND regenerate SHA256SUMS, leaving teardown manifest.json intact.
        let exported_payload = out_dir.join(".hpc-compose/9602/artifacts/payload/model.bin");
        fs::write(&exported_payload, b"tampered-weights").expect("tamper payload");
        let tampered_digests = hash_bundle_files(&out_dir).expect("rehash");
        write_sha256sums(&out_dir.join(CHECKSUMS_FILE_NAME), &tampered_digests)
            .expect("rewrite SHA256SUMS");

        let err = verify_run_bundle(&out_dir)
            .expect_err("payload mismatch against artifact manifest.json must fail verification");
        assert!(
            err.to_string().contains("artifact payload digest mismatch"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn export_bundle_preserves_declared_idle_gpu_seconds_when_readiness_url_is_redacted() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let mut record = sample_rich_job_fixture(&root, "9603");
        record.config_snapshot_yaml = Some(
            r#"name: vllm-idle-parity
runtime:
  backend: pyxis
  gpu: auto
x-slurm:
  nodes: 1
  gpus: 1
  cache_dir: /shared/cache
  metrics:
    enabled: true
    interval_seconds: 5
    collectors: [gpu]
  phases:
    - name: model_load
      enter: { type: service, service: app, on: started }
      exit: { type: service, service: app, on: healthy }
      expect_idle: [gpu]
services:
  app:
    image: vllm/vllm-openai:v0.8.5
    x-slurm:
      gpus: 1
      failure_policy: { mode: fail_job }
    readiness:
      type: http
      url: http://127.0.0.1:8000/health
      status_code: 200
      timeout_seconds: 600
"#
            .to_string(),
        );
        let job_root = root.join(".hpc-compose/9603");
        record.submitted_at = 1_797_348_484;
        fs::write(
            job_root.join("state.json"),
            r#"{"schema_version":3,"job_id":"9603","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":false,"job_started_at":1797348484,"job_finished_at":1797348509,"updated_at":1797348509,"services":[{"service_name":"app","completed_successfully":true,"nodelist":"hkn0101.cluster.local","started_at":1797348484,"ready_at":1797348499,"finished_at":1797348509,"last_exit_code":0}]}"#,
        )
        .expect("state");
        fs::write(
            job_root.join("events.jsonl"),
            concat!(
                "{\"seq\":1,\"ts_unix\":1797348484,\"kind\":\"job.started\"}\n",
                "{\"seq\":2,\"ts_unix\":1797348484,\"kind\":\"phase.entered\",\"phase\":\"model_load\",\"track\":\"main\"}\n",
                "{\"seq\":3,\"ts_unix\":1797348499,\"kind\":\"phase.exited\",\"phase\":\"model_load\",\"track\":\"main\"}\n",
                "{\"seq\":4,\"ts_unix\":1797348509,\"kind\":\"job.finished\"}\n",
            ),
        )
        .expect("events");
        let metrics_dir = job_root.join("metrics");
        fs::write(
            metrics_dir.join("meta.json"),
            r#"{"schema_version":1,"job_id":"9603","interval_seconds":5,"started_at":1797348484,"stopped_at":1797348509,"collectors":[{"name":"gpu","status":"ok","scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}]}"#,
        )
        .expect("meta");
        fs::write(
            metrics_dir.join("coverage.jsonl"),
            concat!(
                "{\"ts\":1797348484,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1797348489,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1797348494,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1797348499,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
                "{\"ts\":1797348504,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            ),
        )
        .expect("coverage");
        fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:04Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
                "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:09Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
                "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:14Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
                "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:19Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
                "{\"collector\":\"nvidia-smi\",\"device_kind\":\"physical\",\"index\":\"0\",\"name\":\"NVIDIA RTX 4090\",\"node\":\"hkn0101.cluster.local\",\"uuid\":\"GPU-1111-2222-3333\",\"vendor\":\"nvidia\",\"sampled_at\":\"2026-12-15T15:28:24Z\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"0\",\"memory_used_mib\":\"4000\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"50.00\",\"power_limit_w\":\"450.00\"}\n",
            ),
        )
        .expect("gpu");
        let stats_opts = crate::job::StatsOptions {
            summary: true,
            by_phase: true,
            ..Default::default()
        };
        let live_stats = crate::job::build_stats_snapshot_from_record_bounded(
            record.clone(),
            &stats_opts,
            true,
            None,
        )
        .expect("live stats");
        let live_phases = live_stats.phases.as_ref().expect("live phases");
        assert_eq!(
            live_phases.conservation.declared_idle_gpu_seconds_total,
            Some(15.0)
        );
        assert_eq!(
            live_phases.conservation.undeclared_idle_gpu_seconds_total,
            Some(5.0)
        );

        let out_dir = tmpdir.path().join("bundle-idle-parity");
        export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: false,
                include_artifacts: false,
                include_annotations: false,
                ro_crate: false,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export bundle");
        let archived_record =
            crate::job::load_submission_record_from_archive_root(&out_dir, Some("9603"))
                .expect("load archived record");
        let archived_stats = crate::job::build_stats_snapshot_from_record_bounded(
            archived_record,
            &stats_opts,
            true,
            Some(&out_dir),
        )
        .expect("archived stats");
        let archived_phases = archived_stats.phases.as_ref().expect("archived phases");
        assert_eq!(
            archived_phases.conservation.declared_idle_gpu_seconds_total,
            live_phases.conservation.declared_idle_gpu_seconds_total
        );
        assert_eq!(
            archived_phases
                .conservation
                .undeclared_idle_gpu_seconds_total,
            live_phases.conservation.undeclared_idle_gpu_seconds_total
        );
        let archived_model_load = archived_phases
            .phases
            .iter()
            .find(|r| r.name == "model_load")
            .expect("archived model_load phase");
        assert_eq!(
            archived_model_load.expect_idle,
            vec![crate::spec::PhaseIdleResource::Gpu]
        );
        assert_eq!(archived_model_load.declared_idle_gpu_seconds, Some(15.0));
        assert_eq!(archived_model_load.undeclared_idle_gpu_seconds, Some(0.0));
    }

    #[test]
    fn verify_run_bundle_rejects_stripped_provenance_subjects_and_records_failed_ro_crate_status() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("project");
        fs::create_dir_all(&root).expect("project root");
        let record = sample_rich_job_fixture(&root, "9604");
        let job_root = root.join(".hpc-compose/9604");
        fs::write(
            job_root.join("state.json"),
            r#"{"schema_version":3,"job_id":"9604","job_status":"FAILED","job_exit_code":1,"attempt":1,"is_resume":false,"job_started_at":1797348484,"job_finished_at":1797348510,"updated_at":1797348510,"services":[]}"#,
        )
        .expect("write failed state");
        // Artifact manifest with stale file_digests but NO payload/ directory must
        // reconcile cleanly during export instead of failing self-verification.
        let art_dir = job_root.join("artifacts");
        fs::create_dir_all(&art_dir).expect("art dir");
        let manifest = ArtifactManifest {
            schema_version: 4,
            job_id: "9604".into(),
            collect_policy: "always".into(),
            collected_at: "2026-12-15T10:00:00Z".into(),
            job_outcome: "failed".into(),
            attempt: None,
            is_resume: None,
            resume_dir: None,
            declared_source_patterns: vec!["out.bin".into()],
            matched_source_paths: vec!["out.bin".into()],
            copied_relative_paths: vec!["out.bin".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::from([("out.bin".into(), Some("a".repeat(64)))]),
        };
        write_pretty_json(&art_dir.join("manifest.json"), &manifest).expect("write manifest");

        let out_dir = tmpdir.path().join("bundle-failed-check");
        export_run_bundle(
            &[record],
            &RunBundleExportOptions {
                out_dir: out_dir.clone(),
                include_logs: false,
                include_artifacts: true,
                include_annotations: false,
                ro_crate: true,
                tarball: false,
                known_secrets: BTreeSet::new(),
                archive_boundary: Some(root),
                report_generator: None,
                badge_generator: None,
            },
        )
        .expect("export failed job with missing payload dir");

        let crate_json: serde_json::Value = serde_json::from_str(
            &fs::read_to_string(out_dir.join(RO_CRATE_FILE_NAME)).expect("read ro-crate"),
        )
        .expect("parse ro-crate");
        let action = crate_json["@graph"]
            .as_array()
            .expect("@graph")
            .iter()
            .find(|n| n["@id"] == "#job-9604")
            .expect("CreateAction");
        assert_eq!(
            action["actionStatus"],
            "http://schema.org/FailedActionStatus"
        );
        assert!(
            action["endTime"].as_str().is_some_and(|s| s.ends_with('Z')),
            "CreateAction should include endTime when job_finished_at is recorded"
        );

        // Stripping subjects from provenance-statement.json and rewriting SHA256SUMS must fail verify.
        let stmt_path = out_dir.join(PROVENANCE_STATEMENT_FILE_NAME);
        let mut stmt: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&stmt_path).expect("read stmt"))
                .expect("parse stmt");
        stmt["subject"] = serde_json::json!([]);
        write_pretty_json(&stmt_path, &stmt).expect("write empty subjects");
        let rehashed = hash_bundle_files(&out_dir).expect("rehash");
        write_sha256sums(&out_dir.join(CHECKSUMS_FILE_NAME), &rehashed).expect("rewrite sums");
        let err = verify_run_bundle(&out_dir).expect_err("empty subjects must fail verify");
        assert!(
            err.to_string().contains("subject array must not be empty"),
            "unexpected error: {err:#}"
        );
    }

    #[test]
    fn redact_config_snapshot_yaml_scrubs_wrap_host_paths_and_flags() {
        let raw = r#"
name: profiled
runtime:
  backend: pyxis
  gpu: auto
slurm:
  time: "00:10:00"
  cache_dir: /shared/alice/cache
services:
  train:
    image: python:3.11-slim
    wrap:
      - /opt/nvidia/nsight/bin/nsys
      - profile
      - --output=/home/alice/secret_run/out
"#;
        let mut redactor = PublishRedactor::default();
        let redacted =
            redact_config_snapshot_yaml(raw, &mut redactor, &BTreeSet::new()).expect("redacted");
        assert!(
            redacted.contains("<redacted-wrap:nsys>"),
            "expected redacted wrap placeholder:\n{redacted}"
        );
        assert!(
            !redacted.contains("/opt/nvidia") && !redacted.contains("secret_run"),
            "raw wrap host path or flags leaked:\n{redacted}"
        );
    }
}
