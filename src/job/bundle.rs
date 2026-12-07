//! Publish-safe run-bundle export and offline verification (`RW-11`, `OP-11`).
//!
//! Exports one or more tracked jobs into a self-contained, `--archive-root`-
//! replayable directory sealed with `bundle-receipt.json`, `redaction-report.json`,
//! `SHA256SUMS`, optional `ro-crate-metadata.json`, and optional `.tar.gz`.
//!
//! Uses a strict allowlist so raw cluster diagnostics (`metrics/diagnostics/**`),
//! live control files (`control/`), `.env`, locks, raw hostnames, GPU UUIDs,
//! Slurm accounts/partitions/QOS, and secret tokens never leave the cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};
use flate2::Compression;
use flate2::write::GzEncoder;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tar::Builder;

pub use crate::redaction::RedactionSummary;
use crate::redaction::{PublishRedactor, REDACTED_PLACEHOLDER, RedactKind, redact_yaml_value};
use crate::secure_io;
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use super::artifacts::{
    ArtifactManifest, artifact_manifest_path_for_record, artifact_payload_dir_for_record,
};
use super::file_digest::sha256_file;
use super::model::SubmissionRecord;
use super::record::{
    load_submission_record_from_archive_root, log_dir_for_record, state_path_for_record,
};
use super::telemetry::{
    HostFacts, host_facts_path_for_record, load_host_facts_bounded, metrics_dir_for_record,
};
use super::telemetry_summary::summarize_run_telemetry_bounded;

/// Schema version of `bundle-receipt.json` (`OP-11`).
pub const BUNDLE_RECEIPT_SCHEMA_VERSION: u32 = 1;
/// Allowlist & redaction policy version recorded in exported receipts.
pub const BUNDLE_EXPORT_POLICY_VERSION: u32 = 1;
/// Schema version of `redaction-report.json`.
pub const REDACTION_REPORT_SCHEMA_VERSION: u32 = 1;

const RECEIPT_FILE_NAME: &str = "bundle-receipt.json";
const REDACTION_REPORT_FILE_NAME: &str = "redaction-report.json";
const CHECKSUMS_FILE_NAME: &str = "SHA256SUMS";
const RO_CRATE_FILE_NAME: &str = "ro-crate-metadata.json";

const ALLOWLISTED_METRIC_FILES: &[&str] = &[
    "meta.json",
    "coverage.jsonl",
    "gpu.jsonl",
    "cpu.jsonl",
    "slurm.jsonl",
    "steps.jsonl",
];

static BUNDLE_STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Options controlling publish-safe run-bundle export.
#[derive(Debug, Clone)]
pub struct RunBundleExportOptions {
    /// Destination directory for the publish-safe bundle (must not already exist).
    pub out_dir: PathBuf,
    /// Include secret-scrubbed batch and service logs (omitted by default).
    pub include_logs: bool,
    /// Include exported artifact payloads and manifest when present (omitted by default).
    pub include_artifacts: bool,
    /// Also create `<out_dir>.tar.gz` and `<out_dir>.tar.gz.sha256`.
    pub tarball: bool,
    /// Also emit Workflow Run RO-Crate 0.5 JSON-LD (`ro-crate-metadata.json`).
    pub ro_crate: bool,
    /// Known resolved secret values to scrub from text surfaces.
    pub known_secrets: BTreeSet<String>,
    /// Optional boundary root when exporting from an existing `--archive-root`.
    pub archive_boundary: Option<PathBuf>,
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

/// Cryptographic binding for one job inside `bundle-receipt.json` (`OP-11`).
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
    /// SHA-256 of each exported file under `metrics/` keyed by filename.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metrics_file_sha256: BTreeMap<String, String>,
    /// SHA-256 of the exported `artifacts/manifest.json`, when artifacts were included.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_manifest_sha256: Option<String>,
    /// Basenames of scrubbed log files included under `logs/` when `--include-logs` was set.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub included_logs: Vec<String>,
}

/// Top-level `bundle-receipt.json` sealing a publish-safe run bundle (`OP-11`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct RunBundleReceipt {
    /// Receipt format version (`1`).
    pub schema_version: u32,
    /// Allowlist and redaction policy version (`1`).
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
}

/// Top-level `redaction-report.json` describing what was allowlisted, excluded,
/// and scrubbed (never containing original secret or hostname values).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, JsonSchema)]
pub struct RedactionReport {
    /// Report format version (`1`).
    pub schema_version: u32,
    /// Allowlist and redaction policy version (`1`).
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
    /// Path to `SHA256SUMS`.
    pub checksums_path: PathBuf,
    /// Path to `ro-crate-metadata.json` when `--ro-crate` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ro_crate_path: Option<PathBuf>,
    /// Path to `<out_dir>.tar.gz` when `--tarball` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tarball_path: Option<PathBuf>,
    /// Hex SHA-256 of `<out_dir>.tar.gz` when `--tarball` was enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tarball_sha256: Option<String>,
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
}

/// Exports one or more tracked jobs into a publish-safe, `--archive-root`-
/// replayable directory with sealed checksums and self-verification.
pub fn export_run_bundle(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
) -> Result<RunBundleExportReport> {
    if records.is_empty() {
        bail!("jobs export requires at least one tracked job record");
    }
    let out_dir = &options.out_dir;
    if out_dir.exists() {
        bail!(
            "bundle destination {} already exists; choose a fresh --out directory",
            out_dir.display()
        );
    }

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

    let parent = out_dir
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)
        .with_context(|| format!("failed to create parent directory {}", parent.display()))?;

    let stage_id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let out_name = out_dir
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("bundle");
    let staging_dir = parent.join(format!(
        ".{out_name}.staging-{}-{stage_id}",
        std::process::id()
    ));
    if staging_dir.exists() {
        let _ = fs::remove_dir_all(&staging_dir);
    }
    fs::create_dir_all(&staging_dir).with_context(|| {
        format!(
            "failed to create staging directory {}",
            staging_dir.display()
        )
    })?;

    let result = export_into_staging(records, options, &staging_dir);
    match result {
        Ok(mut staged) => {
            fs::rename(&staging_dir, out_dir).with_context(|| {
                format!(
                    "failed to commit staged bundle {} to {}",
                    staging_dir.display(),
                    out_dir.display()
                )
            })?;
            staged.out_dir = out_dir.clone();
            staged.receipt_path = out_dir.join(RECEIPT_FILE_NAME);
            staged.redaction_report_path = out_dir.join(REDACTION_REPORT_FILE_NAME);
            staged.checksums_path = out_dir.join(CHECKSUMS_FILE_NAME);
            staged.ro_crate_path = options.ro_crate.then(|| out_dir.join(RO_CRATE_FILE_NAME));
            if options.tarball {
                let (tarball_path, tarball_sha256) = build_bundle_tarball(out_dir)?;
                staged.tarball_path = Some(tarball_path);
                staged.tarball_sha256 = Some(tarball_sha256);
            }
            Ok(staged)
        }
        Err(err) => {
            let _ = fs::remove_dir_all(&staging_dir);
            Err(err)
        }
    }
}

fn export_into_staging(
    records: &[SubmissionRecord],
    options: &RunBundleExportOptions,
    staging_dir: &Path,
) -> Result<RunBundleExportReport> {
    let mut redactor = PublishRedactor::new();
    preregister_pseudonyms(records, &mut redactor);

    let meta_root = staging_dir.join(tracked_paths::METADATA_DIR_NAME);
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    fs::create_dir_all(&jobs_dir)
        .with_context(|| format!("failed to create {}", jobs_dir.display()))?;

    let mut receipt_jobs = Vec::with_capacity(records.len());
    let mut omissions = Vec::new();
    let mut latest_exported_record: Option<SubmissionRecord> = None;

    for record in records {
        let (exported_record, entry) =
            export_one_job(record, options, staging_dir, &mut redactor, &mut omissions)?;
        if latest_exported_record.is_none() {
            latest_exported_record = Some(exported_record);
        }
        receipt_jobs.push(entry);
    }

    let primary_record = latest_exported_record.expect("records is non-empty");
    let primary_job_id = primary_record.job_id.clone();
    write_pretty_json(
        &meta_root.join(tracked_paths::LATEST_RECORD_FILE_NAME),
        &primary_record,
    )?;

    // Self-check offline --archive-root replay on the staged bundle before sealing.
    verify_archive_replay_in_dir(staging_dir, &receipt_jobs)?;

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
    };

    let receipt_path = staging_dir.join(RECEIPT_FILE_NAME);
    write_pretty_json(&receipt_path, &receipt)?;

    let allowlisted_before_report = collect_bundle_relative_files(staging_dir)?;
    let mut allowlisted_paths = allowlisted_before_report.clone();
    allowlisted_paths.push(REDACTION_REPORT_FILE_NAME.to_string());
    if options.ro_crate {
        allowlisted_paths.push(RO_CRATE_FILE_NAME.to_string());
    }
    allowlisted_paths.sort();
    allowlisted_paths.dedup();

    let redaction_summary = redactor.summary();
    let redaction_report = RedactionReport {
        schema_version: REDACTION_REPORT_SCHEMA_VERSION,
        export_policy_version: BUNDLE_EXPORT_POLICY_VERSION,
        allowlisted_paths,
        excluded_categories: vec![
            "allocation".to_string(),
            "control".to_string(),
            "dotenv".to_string(),
            "gpu_processes".to_string(),
            "hooks".to_string(),
            "locks".to_string(),
            "metrics_diagnostics".to_string(),
            "transient_sampler_scratch".to_string(),
        ],
        omissions,
        summary: redaction_summary.clone(),
    };
    let redaction_report_path = staging_dir.join(REDACTION_REPORT_FILE_NAME);
    write_pretty_json(&redaction_report_path, &redaction_report)?;

    if options.ro_crate {
        let file_digests = hash_bundle_files(staging_dir)?;
        let crate_json = build_ro_crate_metadata(&receipt, &file_digests);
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
        checksums_path,
        ro_crate_path: options
            .ro_crate
            .then(|| staging_dir.join(RO_CRATE_FILE_NAME)),
        tarball_path: None,
        tarball_sha256: None,
        file_count: file_digests.len(),
        receipt,
        redaction: redaction_summary,
    })
}

fn preregister_pseudonyms(records: &[SubmissionRecord], redactor: &mut PublishRedactor) {
    for record in records {
        // 1. Register Slurm site identifiers from config_snapshot_yaml.
        if let Some(snapshot) = record.config_snapshot_yaml.as_deref()
            && let Ok(yaml) = serde_norway::from_str::<serde_norway::Value>(snapshot)
            && let Some(slurm) = yaml
                .get("slurm")
                .or_else(|| yaml.get("x-slurm"))
                .and_then(serde_norway::Value::as_mapping)
        {
            if let Some(account) = slurm.get("account").and_then(serde_norway::Value::as_str) {
                let _ = redactor.pseudonymize_identifier(RedactKind::Account, account);
            }
            if let Some(partition) = slurm.get("partition").and_then(serde_norway::Value::as_str) {
                let _ = redactor.pseudonymize_identifier(RedactKind::Partition, partition);
            }
            if let Some(qos) = slurm.get("qos").and_then(serde_norway::Value::as_str) {
                let _ = redactor.pseudonymize_identifier(RedactKind::Qos, qos);
            }
        }

        // 2. Register hostnames from host.json.
        let host_path = host_facts_path_for_record(record);
        if let Ok(raw) = fs::read_to_string(&host_path)
            && let Ok(facts) = serde_json::from_str::<HostFacts>(&raw)
        {
            if let Some(nodelist) = facts.nodelist.as_deref() {
                let _ = redactor.pseudonymize_nodelist(nodelist);
            }
            if let Some(primary) = facts.primary_node.as_deref() {
                let _ = redactor.pseudonymize_hostname(primary);
            }
        }

        // 3. Register hostnames from state.json.
        let state_path = state_path_for_record(record);
        if let Ok(raw) = fs::read_to_string(&state_path)
            && let Ok(val) = serde_json::from_str::<serde_json::Value>(&raw)
            && let Some(services) = val.get("services").and_then(serde_json::Value::as_array)
        {
            for svc in services {
                if let Some(nodelist) = svc.get("nodelist").and_then(serde_json::Value::as_str) {
                    let _ = redactor.pseudonymize_nodelist(nodelist);
                }
                if let Some(node) = svc
                    .get("first_failure_node")
                    .and_then(serde_json::Value::as_str)
                {
                    let _ = redactor.pseudonymize_hostname(node);
                }
            }
        }

        // 4. Register hostnames & GPU/MIG UUIDs from gpu.jsonl and cpu.jsonl.
        let metrics_dir = metrics_dir_for_record(record);
        if let Ok(raw) = fs::read_to_string(metrics_dir.join("gpu.jsonl")) {
            for line in raw.lines() {
                if let Ok(row) = serde_json::from_str::<serde_json::Value>(line) {
                    if let Some(node) = row.get("node").and_then(serde_json::Value::as_str) {
                        let _ = redactor.pseudonymize_hostname(node);
                    }
                    if let Some(parent) = row.get("parent_uuid").and_then(serde_json::Value::as_str)
                    {
                        let _ = redactor.pseudonymize_gpu_uuid(parent);
                    }
                    if let Some(uuid) = row.get("uuid").and_then(serde_json::Value::as_str) {
                        let _ = redactor.pseudonymize_gpu_uuid(uuid);
                    }
                }
            }
        }
        if let Ok(raw) = fs::read_to_string(metrics_dir.join("cpu.jsonl")) {
            for line in raw.lines() {
                if let Ok(row) = serde_json::from_str::<serde_json::Value>(line)
                    && let Some(node) = row.get("node").and_then(serde_json::Value::as_str)
                {
                    let _ = redactor.pseudonymize_hostname(node);
                }
            }
        }
    }
}

fn export_one_job(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    staging_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<(SubmissionRecord, JobBundleReceiptEntry)> {
    let job_id = &record.job_id;
    let meta_root = staging_dir.join(tracked_paths::METADATA_DIR_NAME);
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    let job_dir = meta_root.join(job_id);
    fs::create_dir_all(&job_dir)
        .with_context(|| format!("failed to create {}", job_dir.display()))?;

    // 1. Export submitted #SBATCH script (exact sealed bytes when available, scrubbed).
    let (
        submitted_script_source_sha256,
        submitted_script_exported_sha256,
        submitted_script_redacted,
    ) = export_submitted_script(record, options, &jobs_dir, redactor, omissions)?;

    // 2. Export host.json (allowlisted hardware facts with pseudonymized hostnames).
    let host_facts_sha256 = export_host_facts(record, options, &job_dir, redactor)?;

    // 3. Export state.json (redacted paths, stripped host PIDs, pseudonymized nodelists).
    let state_sha256 = export_state_file(record, options, &job_dir, redactor)?;

    // 4. Export allowlisted metrics files (strictly excluding diagnostics & gpu_processes).
    let metrics_file_sha256 = export_metrics_dir(record, options, &job_dir, redactor, omissions)?;

    // 5. Export artifacts when requested & present.
    let artifact_manifest_sha256 =
        export_job_artifacts(record, options, &job_dir, redactor, omissions)?;

    // 6. Export logs when requested & present.
    let included_logs = export_job_logs(record, options, &job_dir, redactor, omissions)?;

    // 7. Build redacted SubmissionRecord & write `.hpc-compose/jobs/<job_id>.json`.
    let exported_record = build_redacted_record(
        record,
        options,
        submitted_script_exported_sha256.is_some(),
        artifact_manifest_sha256.is_some(),
        redactor,
    );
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
        submitted_script_source_sha256,
        submitted_script_exported_sha256,
        submitted_script_redacted,
        host_facts_sha256,
        state_sha256,
        metrics_file_sha256,
        artifact_manifest_sha256,
        included_logs,
    };

    Ok((exported_record, entry))
}

fn export_submitted_script(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    jobs_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<(Option<String>, Option<String>, bool)> {
    let candidate_paths: Vec<PathBuf> = [
        record.archived_script_path.clone(),
        Some(tracked_paths::submitted_script_archive_path_for(
            &record.compose_file,
            &record.job_id,
        )),
        Some(record.script_path.clone()),
    ]
    .into_iter()
    .flatten()
    .collect();

    let source_path = candidate_paths.into_iter().find(|p| p.is_file());
    let Some(source_path) = source_path else {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "submitted_script".to_string(),
            reason: "submitted .sbatch script was not present on disk".to_string(),
        });
        return Ok((record.script_sha256.clone(), None, false));
    };

    let raw_bytes = fs::read(&source_path)
        .with_context(|| format!("failed to read submitted script {}", source_path.display()))?;
    let source_sha = record
        .script_sha256
        .clone()
        .unwrap_or_else(|| sha256_bytes(&raw_bytes));
    let raw_text = String::from_utf8_lossy(&raw_bytes);
    let (scrubbed, _) = redactor.scrub_text(&raw_text, &options.known_secrets);
    let out_path = jobs_dir.join(format!("{}.sbatch", record.job_id));
    secure_io::write_atomic(&out_path, scrubbed.as_bytes(), false)
        .with_context(|| format!("failed to write exported script {}", out_path.display()))?;
    let exported_sha = sha256_bytes(scrubbed.as_bytes());
    let redacted = exported_sha != source_sha;
    Ok((Some(source_sha), Some(exported_sha), redacted))
}

fn export_host_facts(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let source_path = host_facts_path_for_record(record);
    if !source_path.is_file() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&source_path)
        .with_context(|| format!("failed to read host facts {}", source_path.display()))?;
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

fn export_state_file(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
) -> Result<Option<String>> {
    let source_path = state_path_for_record(record);
    if !source_path.is_file() {
        return Ok(None);
    }
    let raw = fs::read_to_string(&source_path)
        .with_context(|| format!("failed to read state file {}", source_path.display()))?;
    let mut val: serde_json::Value = serde_json::from_str(&raw)
        .with_context(|| format!("failed to parse state file {}", source_path.display()))?;
    if let Some(obj) = val.as_object_mut() {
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
            for svc in services {
                let Some(sobj) = svc.as_object_mut() else {
                    continue;
                };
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
                    sobj.insert("nodelist".to_string(), serde_json::Value::String(pseudo));
                }
                if let Some(node) = sobj
                    .get("first_failure_node")
                    .and_then(serde_json::Value::as_str)
                    .map(str::to_string)
                {
                    let pseudo = redactor.pseudonymize_hostname(&node);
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
    let out_path = job_dir.join(tracked_paths::STATE_FILE_NAME);
    write_pretty_json(&out_path, &val)?;
    Ok(Some(sha256_file(&out_path)?))
}

fn export_metrics_dir(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<BTreeMap<String, String>> {
    let source_dir = metrics_dir_for_record(record);
    let mut digests = BTreeMap::new();
    if !source_dir.is_dir() {
        return Ok(digests);
    }

    if source_dir.join("diagnostics").exists() {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "diagnostics".to_string(),
            reason: "excluded by publish-safe allowlist (metrics/diagnostics/** may contain raw driver, fabric, or environment output)".to_string(),
        });
    }
    if source_dir.join("gpu_processes.jsonl").is_file() {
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
        if !src.is_file() {
            continue;
        }
        if !created_dir {
            fs::create_dir_all(&out_metrics_dir)
                .with_context(|| format!("failed to create {}", out_metrics_dir.display()))?;
            created_dir = true;
        }
        let dst = out_metrics_dir.join(file_name);
        let raw = fs::read_to_string(&src)
            .with_context(|| format!("failed to read metrics file {}", src.display()))?;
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

fn redact_metric_row(
    row: &mut serde_json::Value,
    file_name: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) {
    if let Some(obj) = row.as_object_mut() {
        if let Some(node) = obj
            .get("node")
            .and_then(serde_json::Value::as_str)
            .map(str::to_string)
        {
            let pseudo = redactor.pseudonymize_hostname(&node);
            obj.insert("node".to_string(), serde_json::Value::String(pseudo));
        }
        if file_name == "gpu.jsonl" {
            if let Some(parent) = obj
                .get("parent_uuid")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
            {
                let pseudo = redactor.pseudonymize_gpu_uuid(&parent);
                obj.insert("parent_uuid".to_string(), serde_json::Value::String(pseudo));
            }
            if let Some(uuid) = obj
                .get("uuid")
                .and_then(serde_json::Value::as_str)
                .map(str::to_string)
            {
                let pseudo = redactor.pseudonymize_gpu_uuid(&uuid);
                obj.insert("uuid".to_string(), serde_json::Value::String(pseudo));
            }
        }
    }
    scrub_json_strings_recursive(row, redactor, known_secrets);
}

fn export_job_artifacts(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<Option<String>> {
    let manifest_src = artifact_manifest_path_for_record(record);
    let payload_src = artifact_payload_dir_for_record(record);
    if !manifest_src.is_file() && !payload_src.is_dir() {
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

    if payload_src.is_dir() {
        copy_regular_files_only(&payload_src, &out_payload_dir, &record.job_id, omissions)?;
    }

    if manifest_src.is_file() {
        let raw = fs::read_to_string(&manifest_src).with_context(|| {
            format!(
                "failed to read artifact manifest {}",
                manifest_src.display()
            )
        })?;
        let mut manifest: ArtifactManifest = serde_json::from_str(&raw).with_context(|| {
            format!(
                "failed to parse artifact manifest {}",
                manifest_src.display()
            )
        })?;
        if let Some(resume_dir) = manifest.resume_dir.take() {
            let _ = redactor.scrub_path_value(&resume_dir.to_string_lossy(), "");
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

fn copy_regular_files_only(
    src_root: &Path,
    dst_root: &Path,
    job_id: &str,
    omissions: &mut Vec<BundleOmission>,
) -> Result<()> {
    fn walk(
        base: &Path,
        current: &Path,
        dst_root: &Path,
        job_id: &str,
        omissions: &mut Vec<BundleOmission>,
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
            let target = dst_root.join(rel);
            if meta.is_dir() {
                fs::create_dir_all(&target)
                    .with_context(|| format!("failed to create {}", target.display()))?;
                walk(base, &path, dst_root, job_id, omissions)?;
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
            }
        }
        Ok(())
    }
    walk(src_root, src_root, dst_root, job_id, omissions)
}

fn export_job_logs(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    job_dir: &Path,
    redactor: &mut PublishRedactor,
    omissions: &mut Vec<BundleOmission>,
) -> Result<Vec<String>> {
    let log_dir = log_dir_for_record(record);
    let has_any_log = record.batch_log.is_file()
        || record.service_logs.values().any(|p| p.is_file())
        || (log_dir.is_dir()
            && fs::read_dir(&log_dir)
                .ok()
                .is_some_and(|mut it| it.next().is_some()));

    if !has_any_log {
        return Ok(Vec::new());
    }
    if !options.include_logs {
        omissions.push(BundleOmission {
            job_id: Some(record.job_id.clone()),
            category: "logs".to_string(),
            reason: "omitted by default (pass --include-logs to include secret-scrubbed logs)"
                .to_string(),
        });
        return Ok(Vec::new());
    }

    let out_logs_dir = job_dir.join(tracked_paths::LOGS_DIR_NAME);
    fs::create_dir_all(&out_logs_dir)
        .with_context(|| format!("failed to create {}", out_logs_dir.display()))?;

    let mut sources: BTreeMap<String, PathBuf> = BTreeMap::new();
    if record.batch_log.is_file()
        && let Some(name) = record.batch_log.file_name().and_then(|n| n.to_str())
    {
        sources.insert(name.to_string(), record.batch_log.clone());
    }
    for path in record.service_logs.values() {
        if path.is_file()
            && let Some(name) = path.file_name().and_then(|n| n.to_str())
        {
            sources.insert(name.to_string(), path.clone());
        }
    }

    let mut included = Vec::new();
    for (name, src) in sources {
        let raw_bytes =
            fs::read(&src).with_context(|| format!("failed to read log file {}", src.display()))?;
        let raw_text = String::from_utf8_lossy(&raw_bytes);
        let (scrubbed, _) = redactor.scrub_text(&raw_text, &options.known_secrets);
        let dst = out_logs_dir.join(&name);
        secure_io::write_atomic(&dst, scrubbed.as_bytes(), false)
            .with_context(|| format!("failed to write scrubbed log {}", dst.display()))?;
        included.push(name);
    }
    Ok(included)
}

fn build_redacted_record(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    script_included: bool,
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
    let script_rel = format!(
        "{}/{}/{}.sbatch",
        tracked_paths::METADATA_DIR_NAME,
        tracked_paths::JOBS_DIR_NAME,
        record.job_id
    );
    if script_included {
        out.script_path = PathBuf::from(
            redactor.scrub_path_value(&record.script_path.to_string_lossy(), &script_rel),
        );
        out.archived_script_path = Some(PathBuf::from(&script_rel));
    } else {
        let base = record
            .script_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("hpc-compose.sbatch");
        out.script_path =
            PathBuf::from(redactor.scrub_path_value(&record.script_path.to_string_lossy(), base));
        out.archived_script_path = None;
    }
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
    if let Some(cmd) = record.command_override.as_ref() {
        out.command_override = Some(
            cmd.iter()
                .map(|arg| redactor.scrub_text(arg, &options.known_secrets).0)
                .collect(),
        );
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
    if let Some(snapshot) = record.config_snapshot_yaml.as_deref() {
        out.config_snapshot_yaml = Some(redact_config_snapshot_yaml(
            snapshot,
            redactor,
            &options.known_secrets,
        ));
    }
    out
}

fn redact_config_snapshot_yaml(
    raw_yaml: &str,
    redactor: &mut PublishRedactor,
    known_secrets: &BTreeSet<String>,
) -> String {
    let Ok(mut doc) = serde_norway::from_str::<serde_norway::Value>(raw_yaml) else {
        return redactor.scrub_text(raw_yaml, known_secrets).0;
    };

    redact_yaml_value(&mut doc, known_secrets, false);

    // Scrub site-specific Slurm fields and absolute volume host sources while
    // preserving normalized resources, topology, and container mount targets.
    if let Some(root_map) = doc.as_mapping_mut() {
        for slurm_key in ["slurm", "x-slurm"] {
            if let Some(slurm) = root_map
                .get_mut(serde_norway::Value::String(slurm_key.to_string()))
                .and_then(serde_norway::Value::as_mapping_mut)
            {
                pseudonymize_yaml_str_field(slurm, "account", RedactKind::Account, redactor);
                pseudonymize_yaml_str_field(slurm, "partition", RedactKind::Partition, redactor);
                pseudonymize_yaml_str_field(slurm, "qos", RedactKind::Qos, redactor);
                scrub_yaml_path_field(slurm, "cache_dir", "<redacted-cache-dir>", redactor);
                scrub_yaml_path_field(slurm, "runtime_root", "<redacted-runtime-root>", redactor);
                if let Some(val) = slurm.get_mut(serde_norway::Value::String("mail_user".into()))
                    && val.is_string()
                {
                    *val = serde_norway::Value::String(REDACTED_PLACEHOLDER.to_string());
                }
                if let Some(resume) = slurm
                    .get_mut(serde_norway::Value::String("resume".into()))
                    .and_then(serde_norway::Value::as_mapping_mut)
                {
                    scrub_yaml_path_field(resume, "path", "<redacted-resume-dir>", redactor);
                    scrub_yaml_path_field(resume, "dir", "<redacted-resume-dir>", redactor);
                }
                if let Some(artifacts) = slurm
                    .get_mut(serde_norway::Value::String("artifacts".into()))
                    .and_then(serde_norway::Value::as_mapping_mut)
                {
                    scrub_yaml_path_field(
                        artifacts,
                        "export_dir",
                        "<redacted-artifacts-dir>",
                        redactor,
                    );
                }
            }
        }
        if let Some(services) = root_map
            .get_mut(serde_norway::Value::String("services".into()))
            .and_then(serde_norway::Value::as_mapping_mut)
        {
            for (_, svc) in services.iter_mut() {
                let Some(smap) = svc.as_mapping_mut() else {
                    continue;
                };
                if let Some(vols) = smap
                    .get_mut(serde_norway::Value::String("volumes".into()))
                    .and_then(serde_norway::Value::as_sequence_mut)
                {
                    for vol in vols.iter_mut() {
                        if let Some(spec) = vol.as_str().map(str::to_string) {
                            let clean = scrub_volume_host_source(&spec, redactor);
                            *vol = serde_norway::Value::String(clean);
                        }
                    }
                }
            }
        }
    }

    scrub_yaml_strings_recursive(&mut doc, redactor, known_secrets);
    serde_norway::to_string(&doc).unwrap_or_else(|_| redactor.scrub_text(raw_yaml, known_secrets).0)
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

fn scrub_volume_host_source(spec: &str, redactor: &mut PublishRedactor) -> String {
    let mut parts = spec.splitn(3, ':');
    let Some(src) = parts.next() else {
        return spec.to_string();
    };
    let Some(dst) = parts.next() else {
        return spec.to_string();
    };
    if !src.starts_with('/') {
        return spec.to_string();
    }
    let clean_src = redactor.scrub_path_value(src, "<redacted-path>");
    match parts.next() {
        Some(opts) => format!("{clean_src}:{dst}:{opts}"),
        None => format!("{clean_src}:{dst}"),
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
) {
    match value {
        serde_json::Value::String(s) => {
            *s = redactor.scrub_text(s, known_secrets).0;
        }
        serde_json::Value::Array(items) => {
            for item in items {
                scrub_json_strings_recursive(item, redactor, known_secrets);
            }
        }
        serde_json::Value::Object(entries) => {
            for (_, v) in entries.iter_mut() {
                scrub_json_strings_recursive(v, redactor, known_secrets);
            }
        }
        _ => {}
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
        let _ = load_host_facts_bounded(&record, Some(&canonical_root));
        let _ = summarize_run_telemetry_bounded(&record, Some(&canonical_root));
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
    let checksums_path = bundle_dir.join(CHECKSUMS_FILE_NAME);
    if !checksums_path.is_file() {
        bail!(
            "bundle {} is missing {}",
            bundle_dir.display(),
            CHECKSUMS_FILE_NAME
        );
    }
    let checksums_raw = fs::read_to_string(&checksums_path)
        .with_context(|| format!("failed to read {}", checksums_path.display()))?;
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
        for (name, sha) in &job.metrics_file_sha256 {
            let rel = format!(
                "{}/{}/{}/{name}",
                tracked_paths::METADATA_DIR_NAME,
                job.job_id,
                tracked_paths::METRICS_DIR_NAME
            );
            verify_receipt_binding(&expected_digests, &rel, sha)?;
        }
    }

    let jobs_replayed = verify_archive_replay_in_dir(bundle_dir, &receipt.jobs)?;

    Ok(RunBundleVerifyReport {
        bundle_dir: bundle_dir.to_path_buf(),
        verified: true,
        files_verified: expected_digests.len(),
        jobs_replayed,
        receipt,
        redaction: report.summary,
    })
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
                walk(base, &path, out)?;
            } else if meta.is_file() {
                let rel = path
                    .strip_prefix(base)
                    .expect("path under base")
                    .to_string_lossy()
                    .replace('\\', "/");
                if rel != CHECKSUMS_FILE_NAME {
                    out.push(rel);
                }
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

fn build_bundle_tarball(bundle_dir: &Path) -> Result<(PathBuf, String)> {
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
    let tmp_tar = parent.join(format!(".{tarball_name}.tmp-{}", std::process::id()));
    {
        let file = File::create(&tmp_tar)
            .with_context(|| format!("failed to create tarball {}", tmp_tar.display()))?;
        let encoder = GzEncoder::new(file, Compression::default());
        let mut tar = Builder::new(encoder);
        tar.follow_symlinks(false);
        let mut all_files = collect_bundle_relative_files(bundle_dir)?;
        all_files.push(CHECKSUMS_FILE_NAME.to_string());
        all_files.sort();
        for rel in all_files {
            let src = bundle_dir.join(&rel);
            let archive_path = Path::new(dir_name).join(&rel);
            tar.append_path_with_name(&src, &archive_path)
                .with_context(|| {
                    format!(
                        "failed to add {} to tarball {}",
                        rel,
                        tarball_path.display()
                    )
                })?;
        }
        let encoder = tar.into_inner()?;
        let mut file = encoder.finish()?;
        file.flush()?;
    }
    fs::rename(&tmp_tar, &tarball_path).with_context(|| {
        format!(
            "failed to finalize tarball {} to {}",
            tmp_tar.display(),
            tarball_path.display()
        )
    })?;
    let sha = sha256_file(&tarball_path)?;
    let sha_path = parent.join(format!("{tarball_name}.sha256"));
    secure_io::write_atomic(
        &sha_path,
        format!("{sha}  {tarball_name}\n").as_bytes(),
        false,
    )
    .with_context(|| format!("failed to write {}", sha_path.display()))?;
    Ok((tarball_path, sha))
}

fn build_ro_crate_metadata(
    receipt: &RunBundleReceipt,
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
    let mentions: Vec<serde_json::Value> = receipt
        .jobs
        .iter()
        .map(|j| serde_json::json!({ "@id": format!("#job-{}", j.job_id) }))
        .collect();

    graph.push(serde_json::json!({
        "@id": "./",
        "@type": "Dataset",
        "name": format!("hpc-compose publish-safe run bundle ({})", receipt.primary_job_id),
        "conformsTo": { "@id": "https://w3id.org/ro/wfrun/process/0.5" },
        "hasPart": has_part,
        "mentions": mentions
    }));

    graph.push(serde_json::json!({
        "@id": "#hpc-compose",
        "@type": "SoftwareApplication",
        "name": "hpc-compose",
        "version": receipt.tool_version
    }));

    for job in &receipt.jobs {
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
        graph.push(serde_json::json!({
            "@id": format!("#job-{}", job.job_id),
            "@type": "CreateAction",
            "name": format!("hpc-compose job {}", job.job_id),
            "instrument": { "@id": "#hpc-compose" },
            "object": objects,
            "result": results
        }));
    }

    for (rel, sha) in file_digests {
        graph.push(serde_json::json!({
            "@id": rel,
            "@type": "File",
            "sha256": sha
        }));
    }

    serde_json::json!({
        "@context": "https://w3id.org/ro/crate/1.1/context",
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
    use crate::job::model::{JobLineage, LineageRelation, SubmissionBackend, SubmissionKind};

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
                r#"{{"schema_version":3,"job_id":"{job_id}","job_status":"COMPLETED","job_exit_code":0,"attempt":1,"is_resume":false,"updated_at":1796637650,"resume_dir":"/home/alice/resume","services":[{{"name":"app","state":"succeeded","nodelist":"hkn0101.cluster.local","log_path":"{}","started_at":100,"finished_at":200,"last_exit_code":0}}]}}"#,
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
                ro_crate: true,
                tarball: true,
                known_secrets: BTreeSet::from(["supersecret-token-xyz".to_string()]),
                archive_boundary: None,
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
}
