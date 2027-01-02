//! Publish-safe bundle file allowlist, manifest/receipt schema types,
//! path safety rules, checksums, and per-file redaction/pseudonymization rules.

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
use crate::redaction::{
    PublishRedactor, REDACTED_CACHE_DIR_PLACEHOLDER, REDACTED_PLACEHOLDER, RedactKind,
    is_public_image_ref, redact_yaml_value, redacted_image_placeholder,
};
use crate::secure_io;
use crate::tracked_paths::{self, MetricsFile};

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
/// exported bundle: the newest `submitted_at`, tie-breaking by highest job ID
/// (`CLI-17`).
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

#[derive(Debug, Clone, Default)]
pub(super) struct ExportedJobRunState {
    pub(super) job_status: Option<String>,
    pub(super) job_started_at: Option<u64>,
    pub(super) job_finished_at: Option<u64>,
}

/// Maps one raw metric field value to its publish-safe alias.
type Pseudonymizer = fn(&mut PublishRedactor, &str) -> String;

/// Aliases the host (and, in `gpu.jsonl`, device) identity of one metric row,
/// then scrubs every other string field. The aliased fields never pass
/// through the free-text scrub: an alias that equals some raw name would be
/// mapped a second time there and merge distinct hosts or devices.
pub(super) fn redact_metric_row(
    row: &mut serde_json::Value,
    file_name: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) {
    let Some(obj) = row.as_object_mut() else {
        scrub_json_strings_recursive(row, redactor, known_secrets);
        return;
    };
    let aliased_fields: &[(&str, Pseudonymizer)] = if file_name == MetricsFile::Gpu.file_name() {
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

#[derive(Debug, Clone)]
struct LogLineOffsetEntry {
    orig_start: u64,
    orig_end: u64,
    new_start: u64,
    unchanged: bool,
}

#[derive(Debug, Clone, Default)]
pub(super) struct LogOffsetMap {
    orig_total_len: u64,
    new_total_len: u64,
    lines: Vec<LogLineOffsetEntry>,
}

impl LogOffsetMap {
    pub(super) fn translate(&self, orig_offset: u64) -> Option<u64> {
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
        if scrub_json_strings_with_sensitive_keys(&mut val, redactor, known_secrets) {
            if let Ok(serialized) = serde_json::to_string(&val) {
                return serialized;
            }
        } else {
            // Even when JSON scrubbing made no structural edits, check
            // text-level secret/key rules rather than bypassing them.
            let (scrubbed, changed) = redactor.scrub_text(line_body, known_secrets);
            if changed > 0 || scrubbed != line_body {
                return scrubbed;
            }
            return line_body.to_string();
        }
    }
    redactor.scrub_text(line_body, known_secrets).0
}

pub(super) fn scrub_log_bytes_with_offset_map(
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

/// Derives a deterministic per-export 256-bit scope key for redacted field
/// fingerprints (`ANA-04` / `FEAT-25`). All jobs exported in the same bundle
/// share this key so identical stripped values produce matching
/// `<redacted:xxxxxxxx>` fingerprints and differing values produce distinct
/// fingerprints, while unrelated bundles use distinct keys and identical
/// repeated exports remain byte-deterministic.
pub(super) fn compute_export_fingerprint_scope_key(records: &[SubmissionRecord]) -> [u8; 32] {
    let mut keys: Vec<(&str, u64)> = records
        .iter()
        .map(|r| (r.job_id.as_str(), r.submitted_at))
        .collect();
    keys.sort_unstable();
    let mut hasher = Sha256::new();
    hasher.update(b"hpc-compose-redact-scope-v1\0");
    for (job_id, submitted_at) in keys {
        hasher.update(job_id.as_bytes());
        hasher.update(b":");
        hasher.update(submitted_at.to_be_bytes());
        hasher.update(b"\0");
    }
    hasher.finalize().into()
}

pub(super) fn is_redacted_fingerprint_token(value: &str) -> bool {
    value
        .strip_prefix("<redacted:")
        .and_then(|rest| rest.strip_suffix('>'))
        .is_some_and(|hex| {
            hex.len() == 8 && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        })
}

fn canonical_yaml_json_bytes(value: &serde_norway::Value) -> Option<String> {
    fn sort_json(value: serde_json::Value) -> serde_json::Value {
        match value {
            serde_json::Value::Object(map) => {
                let mut entries: Vec<(String, serde_json::Value)> =
                    map.into_iter().map(|(k, v)| (k, sort_json(v))).collect();
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                serde_json::Value::Object(entries.into_iter().collect())
            }
            serde_json::Value::Array(items) => {
                serde_json::Value::Array(items.into_iter().map(sort_json).collect())
            }
            other => other,
        }
    }
    let json = serde_json::to_value(value).ok()?;
    serde_json::to_string(&sort_json(json)).ok()
}

fn compute_redacted_field_fingerprint(
    scope_key: &[u8],
    field_path: &str,
    canonical_payload: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"hpc-compose-redact-fp-v1\0");
    hasher.update(scope_key);
    hasher.update(b"\0");
    hasher.update(field_path.as_bytes());
    hasher.update(b"\0");
    hasher.update(canonical_payload.as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("<redacted:{}>", &digest[..8])
}

/// Retain the resource, topology and phase fields consumed by offline
/// analysis, recording keyed `<redacted:xxxxxxxx>` fingerprints under
/// `redacted_fingerprints` for stripped non-structural fields (`environment`,
/// `command`, `entrypoint`, `script`, `volumes`, `prepare`, `working_dir`,
/// `readiness.url`, `readiness.pattern`, `readiness.command`) so diffs can
/// distinguish unchanged vs changed inputs without revealing raw values.
#[cfg(test)]
pub(super) fn redact_config_snapshot_yaml(
    raw_yaml: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> Option<String> {
    redact_config_snapshot_yaml_with_scope(raw_yaml, redactor, known_secrets, b"unit-export-scope")
}

pub(super) fn redact_config_snapshot_yaml_with_scope(
    raw_yaml: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
    scope_key: &[u8],
) -> Option<String> {
    use serde_norway::Value;
    let mut doc: Value = serde_norway::from_str(raw_yaml).ok()?;
    redact_yaml_value(&mut doc, known_secrets, false);
    let root = doc.as_mapping_mut()?;

    // Preserve any pre-existing valid fingerprints when re-exporting an already
    // published bundle, and accumulate new fingerprints for stripped fields.
    let mut fingerprints: BTreeMap<String, String> = BTreeMap::new();
    if let Some(existing_fps) = root
        .get("redacted_fingerprints")
        .and_then(Value::as_mapping)
    {
        for (k, v) in existing_fps {
            if let (Some(path), Some(tok)) = (k.as_str(), v.as_str())
                && is_redacted_fingerprint_token(tok)
            {
                fingerprints.insert(path.to_string(), tok.to_string());
            }
        }
    }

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
        scrub_yaml_path_field(slurm, "cache_dir", REDACTED_CACHE_DIR_PLACEHOLDER, redactor);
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
            let svc_name = name.as_str().map(str::to_string);
            let service = service.as_mapping_mut()?;
            // Fingerprint stripped non-structural service fields after scrubbing
            // so raw usernames, host paths, hostnames, and inline credentials
            // never enter the hash preimage.
            if let Some(svc) = svc_name.as_deref() {
                for field in [
                    "command",
                    "entrypoint",
                    "script",
                    "volumes",
                    "prepare",
                    "working_dir",
                ] {
                    if let Some(val) = service.get(field)
                        && !val.is_null()
                    {
                        let scrubbed =
                            scrub_yaml_for_fingerprint(val, field, redactor, known_secrets);
                        if let Some(canonical) = canonical_yaml_json_bytes(&scrubbed) {
                            let path = format!("services.{svc}.{field}");
                            let fp =
                                compute_redacted_field_fingerprint(scope_key, &path, &canonical);
                            fingerprints.insert(path, fp);
                        }
                    }
                }
            }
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
                    .map(crate::job::provenance::wrap_tool_label)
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
                    if let Some(svc) = svc_name.as_deref() {
                        for field in ["url", "pattern", "command"] {
                            if let Some(val) = map.get(field)
                                && !val.is_null()
                            {
                                let scrubbed =
                                    scrub_yaml_for_fingerprint(val, field, redactor, known_secrets);
                                if let Some(canonical) = canonical_yaml_json_bytes(&scrubbed) {
                                    let path = format!("services.{svc}.readiness.{field}");
                                    let fp = compute_redacted_field_fingerprint(
                                        scope_key, &path, &canonical,
                                    );
                                    fingerprints.insert(path, fp);
                                }
                            }
                        }
                    }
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
                let mut stripped_env: BTreeMap<String, serde_json::Value> = BTreeMap::new();
                let keep = environment.as_mapping_mut().is_some_and(|settings| {
                    settings.retain(|name, value| {
                        let Some(key_str) = name.as_str() else {
                            return false;
                        };
                        let number = value
                            .as_str()
                            .map(str::to_owned)
                            .or_else(|| value.as_f64().map(|n| n.to_string()));
                        let is_public = number.is_some_and(|v| {
                            crate::job::model::public_numeric_setting(key_str, &v)
                        });
                        if !is_public && let Ok(val_json) = serde_json::to_value(&*value) {
                            stripped_env.insert(key_str.to_string(), val_json);
                        }
                        is_public
                    });
                    !settings.is_empty()
                });
                if !stripped_env.is_empty()
                    && let Some(svc) = svc_name.as_deref()
                {
                    let mut env_obj = serde_json::Value::Object(stripped_env.into_iter().collect());
                    scrub_json_strings_with_sensitive_keys(&mut env_obj, redactor, known_secrets);
                    if let Ok(canonical) = serde_json::to_string(&env_obj) {
                        let path = format!("services.{svc}.environment");
                        let fp = compute_redacted_field_fingerprint(scope_key, &path, &canonical);
                        fingerprints.insert(path, fp);
                    }
                }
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
                && !is_public_image_ref(raw)
            {
                let name = name.as_str()?;
                *image = Value::String(
                    redactor.scrub_path_value(raw, &redacted_image_placeholder(name)),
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
    if !fingerprints.is_empty()
        && let Some(root_map) = doc.as_mapping_mut()
    {
        let mut fp_map = serde_norway::Mapping::new();
        for (path, token) in fingerprints {
            fp_map.insert(Value::String(path), Value::String(token));
        }
        root_map.insert(
            Value::String("redacted_fingerprints".to_string()),
            Value::Mapping(fp_map),
        );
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

fn scrub_url_authority_and_query(raw: &str) -> String {
    let Some((scheme, rest)) = raw.split_once("://") else {
        return raw.to_string();
    };
    let (before_query, has_query) = match rest.find(['?', '#']) {
        Some(idx) => (&rest[..idx], true),
        None => (rest, false),
    };
    let (authority, path) = match before_query.find('/') {
        Some(idx) => (&before_query[..idx], &before_query[idx..]),
        None => (before_query, ""),
    };
    let host_port = authority.rsplit_once('@').map_or(authority, |(_, hp)| hp);
    let port_suffix = if let Some(bracket_end) = host_port.rfind(']') {
        host_port[bracket_end + 1..]
            .strip_prefix(':')
            .filter(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
            .map(|p| format!(":{p}"))
            .unwrap_or_default()
    } else {
        host_port
            .rsplit_once(':')
            .map(|(_, p)| p)
            .filter(|p| !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()))
            .map(|p| format!(":{p}"))
            .unwrap_or_default()
    };
    let query_suffix = if has_query {
        format!("?{REDACTED_PLACEHOLDER}")
    } else {
        String::new()
    };
    format!("{scheme}://<redacted-host>{port_suffix}{path}{query_suffix}")
}

fn scrub_yaml_cli_secret_flags(value: &mut serde_norway::Value) {
    match value {
        serde_norway::Value::Sequence(items) => {
            let mut redact_next = false;
            for item in items.iter_mut() {
                let Some(token) = item.as_str() else {
                    redact_next = false;
                    continue;
                };
                if redact_next {
                    *item = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
                    redact_next = false;
                    continue;
                }
                if let Some((flag, _)) = token.split_once('=')
                    && crate::redaction::is_sensitive_cli_flag(flag)
                {
                    *item = serde_norway::Value::String(format!("{flag}={REDACTED_PLACEHOLDER}"));
                    continue;
                }
                if crate::redaction::is_sensitive_cli_flag(token) {
                    redact_next = true;
                }
            }
        }
        serde_norway::Value::String(raw) => {
            let mut redact_next = false;
            let mut out = Vec::new();
            for token in raw.split_whitespace() {
                if redact_next {
                    out.push(REDACTED_PLACEHOLDER.to_string());
                    redact_next = false;
                    continue;
                }
                if let Some((flag, _)) = token.split_once('=')
                    && crate::redaction::is_sensitive_cli_flag(flag)
                {
                    out.push(format!("{flag}={REDACTED_PLACEHOLDER}"));
                    continue;
                }
                if crate::redaction::is_sensitive_cli_flag(token) {
                    redact_next = true;
                }
                out.push(token.to_string());
            }
            if !out.is_empty() {
                *raw = out.join(" ");
            }
        }
        _ => {}
    }
}

fn scrub_yaml_for_fingerprint(
    value: &serde_norway::Value,
    field: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> serde_norway::Value {
    let mut scrubbed = value.clone();
    if matches!(field, "command" | "entrypoint") {
        scrub_yaml_cli_secret_flags(&mut scrubbed);
    }
    if field == "url"
        && let Some(raw) = scrubbed.as_str()
    {
        scrubbed = serde_norway::Value::String(scrub_url_authority_and_query(raw));
    }
    scrub_yaml_strings_recursive(&mut scrubbed, redactor, known_secrets);
    scrubbed
}

fn redact_sensitive_yaml_value(value: &mut serde_norway::Value) {
    match value {
        serde_norway::Value::Null => {}
        serde_norway::Value::Sequence(items) => {
            for item in items {
                redact_sensitive_yaml_value(item);
            }
        }
        serde_norway::Value::Mapping(entries) => {
            for (_, v) in entries.iter_mut() {
                redact_sensitive_yaml_value(v);
            }
        }
        serde_norway::Value::Tagged(t) => redact_sensitive_yaml_value(&mut t.value),
        _ => *value = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string()),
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
            let old = std::mem::take(entries);
            for (mut k, mut v) in old {
                let raw_key = k.as_str().map(str::to_string);
                scrub_yaml_strings_recursive(&mut k, redactor, known_secrets);
                let clean_key = k.as_str().map(str::to_string);
                if raw_key
                    .as_deref()
                    .is_some_and(crate::redaction::is_sensitive_name)
                    || clean_key
                        .as_deref()
                        .is_some_and(crate::redaction::is_sensitive_name)
                {
                    redact_sensitive_yaml_value(&mut v);
                } else {
                    scrub_yaml_strings_recursive(&mut v, redactor, known_secrets);
                }
                entries.insert(k, v);
            }
        }
        serde_norway::Value::Tagged(t) => {
            scrub_yaml_strings_recursive(&mut t.value, redactor, known_secrets);
        }
        _ => {}
    }
}

fn redact_sensitive_json_value(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::String(s) => {
            if s == REDACTED_PLACEHOLDER {
                false
            } else {
                *s = REDACTED_PLACEHOLDER.to_string();
                true
            }
        }
        serde_json::Value::Bool(_) | serde_json::Value::Number(_) => {
            *value = serde_json::Value::String(REDACTED_PLACEHOLDER.to_string());
            true
        }
        serde_json::Value::Array(items) => {
            let mut changed = false;
            for item in items {
                changed |= redact_sensitive_json_value(item, redactor, known_secrets);
            }
            changed
        }
        serde_json::Value::Object(entries) => {
            let mut changed = false;
            let old_entries = std::mem::take(entries);
            for (raw_key, mut v) in old_entries {
                let (clean_key, key_hits) = redactor.scrub_text(&raw_key, known_secrets);
                if key_hits > 0 || clean_key != raw_key {
                    changed = true;
                }
                changed |= redact_sensitive_json_value(&mut v, redactor, known_secrets);
                entries.insert(clean_key, v);
            }
            changed
        }
    }
}

/// Scrubs object keys and string values in trusted `hpc-compose` JSON schemas
/// (`annotations.jsonl`, `state.json`, `meta.json`, `app_metrics.jsonl`, metric
/// rows) without key-name redaction that would clobber schema fields such as
/// `author` or citation `token`.
pub(super) fn scrub_json_strings_recursive(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    scrub_json_strings_inner(value, redactor, known_secrets, false)
}

/// Scrubs untrusted user JSON payloads (such as JSON-structured service log
/// lines and stripped environment maps), additionally replacing values under
/// sensitive keys (`is_sensitive_name`) with `<redacted>`.
fn scrub_json_strings_with_sensitive_keys(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> bool {
    scrub_json_strings_inner(value, redactor, known_secrets, true)
}

fn scrub_json_strings_inner(
    value: &mut serde_json::Value,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
    redact_sensitive_keys: bool,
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
                changed |=
                    scrub_json_strings_inner(item, redactor, known_secrets, redact_sensitive_keys);
            }
            changed
        }
        serde_json::Value::Object(entries) => {
            let mut changed = false;
            let old_entries = std::mem::take(entries);
            for (raw_key, mut v) in old_entries {
                let (clean_key, key_hits) = redactor.scrub_text(&raw_key, known_secrets);
                if key_hits > 0 || clean_key != raw_key {
                    changed = true;
                }
                if redact_sensitive_keys
                    && (crate::redaction::is_sensitive_name(&raw_key)
                        || crate::redaction::is_sensitive_name(&clean_key))
                {
                    changed |= redact_sensitive_json_value(&mut v, redactor, known_secrets);
                } else {
                    changed |= scrub_json_strings_inner(
                        &mut v,
                        redactor,
                        known_secrets,
                        redact_sensitive_keys,
                    );
                }
                entries.insert(clean_key, v);
            }
            changed
        }
        _ => false,
    }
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
