//! Publish-safe bundle file allowlist, manifest/receipt schema types,
//! path safety rules, checksums, and redaction helpers.

mod scrub;
mod snapshot_redact;

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::job::file_digest::sha256_file;
use crate::job::model::SubmissionRecord;
pub use crate::redaction::RedactionSummary;
use crate::secure_io;
use crate::tracked_paths::{self, MetricsFile};

pub(super) use scrub::{
    LogOffsetMap, redact_metric_row, scrub_json_strings_recursive, scrub_log_bytes_with_offset_map,
};
pub(super) use snapshot_redact::{
    compute_export_fingerprint_scope_key, redact_config_snapshot_yaml_with_scope,
};
#[cfg(test)]
pub(super) use snapshot_redact::{is_redacted_fingerprint_token, redact_config_snapshot_yaml};

/// Schema version of `bundle-receipt.json`.
pub const BUNDLE_RECEIPT_SCHEMA_VERSION: u32 = 1;
/// Allowlist & redaction policy version recorded in exported receipts.
pub const BUNDLE_EXPORT_POLICY_VERSION: u32 = 2;
/// Schema version of `redaction-report.json`.
pub const REDACTION_REPORT_SCHEMA_VERSION: u32 = 1;

pub(super) const RECEIPT_FILE_NAME: &str = "bundle-receipt.json";
pub(super) const REDACTION_REPORT_FILE_NAME: &str = "redaction-report.json";
pub(super) const PROVENANCE_STATEMENT_FILE_NAME: &str = "provenance-statement.json";
pub(super) const CHECKSUMS_FILE_NAME: &str = "SHA256SUMS";
pub(super) const RO_CRATE_FILE_NAME: &str = "ro-crate-metadata.json";
pub(super) const REPORT_FILE_NAME: &str = "report.html";
pub(super) const BADGE_FILE_NAME: &str = "badge.svg";

pub(super) const ALLOWLISTED_METRIC_FILES: &[&str] = &[
    MetricsFile::Meta.file_name(),
    MetricsFile::Coverage.file_name(),
    MetricsFile::Gpu.file_name(),
    MetricsFile::Cpu.file_name(),
    MetricsFile::Slurm.file_name(),
    tracked_paths::STEP_MAP_FILE_NAME,
];

fn is_false(value: &bool) -> bool {
    !*value
}

/// Returns the sorted list of categories strictly excluded by the publish-safe allowlist.
pub(super) fn excluded_categories(include_annotations: bool) -> Vec<String> {
    let mut categories = vec![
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
    if !include_annotations {
        categories.push("annotations".to_string());
    }
    categories.sort();
    categories
}

/// Orders job IDs numerically when both parse as `u64`, falling back to
/// lexicographical order for non-numeric IDs (such as local or array IDs).
pub(super) fn compare_job_id_order(left: &str, right: &str) -> Ordering {
    match (left.parse::<u64>(), right.parse::<u64>()) {
        (Ok(a), Ok(b)) => a.cmp(&b).then_with(|| left.cmp(right)),
        _ => left.cmp(right),
    }
}

/// Selects the record that `.hpc-compose/latest.json` should point to in an
/// exported bundle: the newest `submitted_at`, tie-breaking by highest job ID.
pub(super) fn select_latest_record(records: &[SubmissionRecord]) -> Option<&SubmissionRecord> {
    records.iter().max_by(|left, right| {
        left.submitted_at
            .cmp(&right.submitted_at)
            .then_with(|| compare_job_id_order(&left.job_id, &right.job_id))
    })
}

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
    pub service_images: BTreeMap<String, crate::job::provenance::ResolvedImageDigest>,
    /// Per-service redaction-safe profiler/command wrapper provenance (`label`
    /// basename + `argv_sha256`) when `services.<svc>.wrap` or `--wrap` was active.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub service_wraps: BTreeMap<String, crate::job::provenance::ServiceWrapProvenance>,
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
    /// Primary (newest) job ID pointed to by `.hpc-compose/latest.json`.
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

/// Result returned by `export_run_bundle`.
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

/// Result returned by `verify_run_bundle`.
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

#[derive(Debug, Clone, Default)]
pub(super) struct ExportedJobRunState {
    pub(super) job_status: Option<String>,
    pub(super) job_started_at: Option<u64>,
    pub(super) job_finished_at: Option<u64>,
}

pub(super) fn is_excluded_dotenv_name(name: &str) -> bool {
    name == ".env" || name.starts_with(".env.")
}

pub(super) fn is_excluded_dotenv_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|n| n.to_str())
        .is_some_and(is_excluded_dotenv_name)
}

pub(super) fn has_unsupported_bundle_name_chars(name: &str) -> bool {
    name.contains('\\') || name.contains('\n') || name.contains('\r')
}

pub(super) fn validate_safe_relative_path(rel: &str) -> Result<()> {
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

pub(super) fn collect_bundle_relative_files(root: &Path) -> Result<Vec<String>> {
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

pub(super) fn hash_bundle_files(root: &Path) -> Result<BTreeMap<String, String>> {
    let mut digests = BTreeMap::new();
    for rel in collect_bundle_relative_files(root)? {
        let digest = sha256_file(&root.join(&rel))?;
        digests.insert(rel, digest);
    }
    Ok(digests)
}

pub(super) fn write_sha256sums(path: &Path, digests: &BTreeMap<String, String>) -> Result<()> {
    let mut buf = String::new();
    for (rel, sha) in digests {
        buf.push_str(&format!("{sha}  {rel}\n"));
    }
    secure_io::write_atomic(path, buf.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))
}

pub(super) fn write_pretty_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    let mut rendered = serde_json::to_string_pretty(value)?;
    rendered.push('\n');
    secure_io::write_atomic(path, rendered.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))
}

pub(super) fn sha256_bytes(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
