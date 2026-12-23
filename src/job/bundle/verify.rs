//! Offline integrity, receipt-binding, replay, and trust verification for
//! exported run bundles (directories and `.tar.gz` tarballs).

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::job::artifacts::ArtifactManifest;
use crate::job::events::{JobEventsQuery, load_job_events_bounded};
use crate::job::file_digest::sha256_file;
use crate::job::model::SubmissionRecord;
use crate::job::record::load_submission_record_from_archive_root;
use crate::tracked_paths;

use super::allowlist::{
    BADGE_FILE_NAME, BUNDLE_RECEIPT_SCHEMA_VERSION, CHECKSUMS_FILE_NAME, JobBundleReceiptEntry,
    PROVENANCE_STATEMENT_FILE_NAME, RECEIPT_FILE_NAME, REDACTION_REPORT_FILE_NAME,
    REDACTION_REPORT_SCHEMA_VERSION, REPORT_FILE_NAME, RedactionReport, RunBundleReceipt,
    RunBundleVerifyReport, collect_bundle_relative_files, sha256_bytes,
    validate_safe_relative_path,
};
use super::provenance::verify_provenance_statement;

const MAX_TARBALL_VERIFY_ENTRIES: usize = 50_000;
const MAX_TARBALL_VERIFY_BYTES: u64 = 1024 * 1024 * 1024;

pub(super) fn verify_archive_replay_in_dir(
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
        let script_rel = format!(
            "{}/{}/{}.sbatch",
            tracked_paths::METADATA_DIR_NAME,
            tracked_paths::JOBS_DIR_NAME,
            job.job_id
        );
        if let Some(script_sha) = job.submitted_script_exported_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &script_rel, script_sha)?;
        } else if expected_digests.contains_key(&script_rel) {
            bail!(
                "bundle contains {script_rel} for job {} without a submitted_script_exported_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
        }
        let host_rel = format!(
            "{}/{}/{}",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::HOST_FACTS_FILE_NAME
        );
        if let Some(host_sha) = job.host_facts_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &host_rel, host_sha)?;
        } else if expected_digests.contains_key(&host_rel) {
            bail!(
                "bundle contains {host_rel} for job {} without a host_facts_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
        }
        let state_rel = format!(
            "{}/{}/{}",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::STATE_FILE_NAME
        );
        if let Some(state_sha) = job.state_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &state_rel, state_sha)?;
        } else if expected_digests.contains_key(&state_rel) {
            bail!(
                "bundle contains {state_rel} for job {} without a state_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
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
        let metrics_prefix = format!(
            "{}/{}/{}/",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::METRICS_DIR_NAME
        );
        for (name, sha) in &job.metrics_file_sha256 {
            let rel = format!("{metrics_prefix}{name}");
            verify_receipt_binding(&expected_digests, &rel, sha)?;
        }
        for rel in expected_digests.keys() {
            if let Some(metrics_name) = rel.strip_prefix(&metrics_prefix)
                && !job.metrics_file_sha256.contains_key(metrics_name)
            {
                bail!(
                    "bundle contains {rel} for job {} without a metrics_file_sha256 binding in {}",
                    job.job_id,
                    RECEIPT_FILE_NAME
                );
            }
        }
        let artifact_rel = format!(
            "{}/{}/{}/{}",
            tracked_paths::METADATA_DIR_NAME,
            job.job_id,
            tracked_paths::ARTIFACTS_DIR_NAME,
            tracked_paths::ARTIFACT_MANIFEST_FILE_NAME
        );
        if let Some(artifact_sha) = job.artifact_manifest_sha256.as_deref() {
            verify_receipt_binding(&expected_digests, &artifact_rel, artifact_sha)?;
            verify_exported_artifact_payload_digests(
                &bundle_dir.join(&artifact_rel),
                &job.job_id,
                &expected_digests,
            )?;
        } else if expected_digests.contains_key(&artifact_rel) {
            bail!(
                "bundle contains {artifact_rel} for job {} without an artifact_manifest_sha256 binding in {}",
                job.job_id,
                RECEIPT_FILE_NAME
            );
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
    verify_run_bundle_tarball_with_limits(
        tarball_path,
        anchor,
        MAX_TARBALL_VERIFY_ENTRIES,
        MAX_TARBALL_VERIFY_BYTES,
    )
}

pub(super) fn verify_run_bundle_tarball_with_limits(
    tarball_path: &Path,
    anchor: Option<&crate::signing::LoadedTrustAnchor>,
    max_entries: usize,
    max_total_bytes: u64,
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

    // Extract tarball safely into an isolated private temporary directory
    // rejecting symlinks, hardlinks, absolute paths, `..` traversal, excessive
    // entry counts, and decompression bombs.
    let tmp_root = crate::secure_io::create_private_temp_dir("hpc-compose-verify-")
        .context("failed to create private temporary directory for bundle verification")?;
    let res = (|| {
        let file = File::open(tarball_path)
            .with_context(|| format!("failed to open tarball '{}'", tarball_path.display()))?;
        let decoder = flate2::read::GzDecoder::new(file);
        let mut archive = tar::Archive::new(decoder);
        let mut top_dirs: BTreeSet<String> = BTreeSet::new();
        let mut entry_count: usize = 0;
        let mut total_bytes: u64 = 0;
        for entry in archive
            .entries()
            .with_context(|| format!("failed to read tarball '{}'", tarball_path.display()))?
        {
            entry_count += 1;
            if entry_count > max_entries {
                bail!(
                    "tarball '{}' exceeds maximum allowed entry count ({max_entries})",
                    tarball_path.display()
                );
            }
            let entry = entry?;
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
                let remaining = max_total_bytes.saturating_sub(total_bytes);
                let declared_size = entry.header().size().with_context(|| {
                    format!(
                        "failed to read tar entry size in '{}'",
                        tarball_path.display()
                    )
                })?;
                if declared_size > remaining {
                    bail!(
                        "tarball '{}' exceeds maximum allowed decompressed size ({max_total_bytes} bytes)",
                        tarball_path.display()
                    );
                }
                let mut out = OpenOptions::new().write(true).create_new(true).open(&dst)?;
                let copied = std::io::copy(&mut entry.take(remaining.saturating_add(1)), &mut out)?;
                if copied > remaining {
                    bail!(
                        "tarball '{}' exceeds maximum allowed decompressed size ({max_total_bytes} bytes)",
                        tarball_path.display()
                    );
                }
                total_bytes = total_bytes.saturating_add(copied);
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
