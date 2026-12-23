//! Publish-safe run-bundle export and offline verification.
//!
//! Exports one or more tracked jobs into a self-contained, `--archive-root`-
//! replayable directory sealed with `bundle-receipt.json`, `redaction-report.json`,
//! `SHA256SUMS`, optional `ro-crate-metadata.json`, and optional `.tar.gz`.
//!
//! Uses a strict allowlist (isolated in [`allowlist`]) so raw cluster diagnostics
//! (`metrics/diagnostics/**`), live control files (`control/`), `.env`, locks,
//! raw hostnames, GPU UUIDs, Slurm accounts/partitions/QOS, and secret tokens
//! never leave the cluster.

mod allowlist;
mod export;
mod provenance;
mod ro_crate;
mod tarball;
mod verify;

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result, bail};

use crate::job::model::SubmissionRecord;
use crate::redaction::{PublishRedactor, extract_command_secret_values};
use crate::secure_io;
use crate::time_util::unix_timestamp_now;
use crate::tracked_paths;

use self::allowlist::{
    BADGE_FILE_NAME, CHECKSUMS_FILE_NAME, PROVENANCE_STATEMENT_FILE_NAME, RECEIPT_FILE_NAME,
    REDACTION_REPORT_FILE_NAME, REPORT_FILE_NAME, RO_CRATE_FILE_NAME,
    collect_bundle_relative_files, compute_export_fingerprint_scope_key, excluded_categories,
    hash_bundle_files, select_latest_record, sha256_bytes, write_pretty_json, write_sha256sums,
};
pub use self::allowlist::{
    BUNDLE_EXPORT_POLICY_VERSION, BUNDLE_RECEIPT_SCHEMA_VERSION, BundleOmission,
    BundleReportGenerator, JobBundleReceiptEntry, REDACTION_REPORT_SCHEMA_VERSION, RedactionReport,
    RedactionSummary, RunBundleExportOptions, RunBundleExportReport, RunBundleReceipt,
    RunBundleVerifyReport,
};
use self::export::{export_one_job, preregister_pseudonyms};
use self::provenance::build_provenance_statement;
use self::ro_crate::build_ro_crate_metadata;
pub use self::tarball::build_bundle_tarball_no_clobber;
use self::tarball::{
    publish_file_no_clobber, write_deterministic_bundle_tarball, write_new_file_no_clobber,
};
use self::verify::verify_archive_replay_in_dir;
pub use self::verify::{verify_run_bundle, verify_run_bundle_with_trust};

static BUNDLE_STAGE_COUNTER: AtomicU64 = AtomicU64::new(0);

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
        let tar_sig_path = signing.map(|_| crate::signing::sidecar_signature_path(&sha_path));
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
        if let Some(sig_path) = tar_sig_path.as_ref()
            && fs::symlink_metadata(sig_path).is_ok()
        {
            bail!(
                "bundle tarball signature destination {} already exists; remove it or choose a fresh --out path",
                sig_path.display()
            );
        }
        Some((tarball_name, tarball_path, sha_path, tar_sig_path))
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

            // Build and sign the deterministic tarball, `.sha256`, and optional
            // detached tarball signature in staged temp files BEFORE committing
            // `out_dir`, so any late tarball or signing failure never leaves
            // partial committed outputs blocking retry.
            struct StagedTarball {
                tarball_path: PathBuf,
                sha_path: PathBuf,
                tar_sig_path: Option<PathBuf>,
                tmp_tar: PathBuf,
                tmp_sha: PathBuf,
                tmp_tar_sig: Option<PathBuf>,
                sha: String,
            }

            let staged_tarball = if let Some((tarball_name, tarball_path, sha_path, tar_sig_path)) =
                tarball_destinations
            {
                let tar_id = BUNDLE_STAGE_COUNTER.fetch_add(1, Ordering::Relaxed);
                let pid = std::process::id();
                let tmp_tar = parent.join(format!(".{tarball_name}.tmp-{pid}-{tar_id}"));
                let tmp_sha = parent.join(format!(".{tarball_name}.sha256.tmp-{pid}-{tar_id}"));
                let tmp_tar_sig = tar_sig_path.as_ref().map(|_| {
                    parent.join(format!(".{tarball_name}.sha256.sshsig.tmp-{pid}-{tar_id}"))
                });
                let stage_res = (|| -> Result<String> {
                    let sha = write_deterministic_bundle_tarball(&staging_dir, out_name, &tmp_tar)?;
                    write_new_file_no_clobber(
                        &tmp_sha,
                        format!("{sha}  {tarball_name}\n").as_bytes(),
                    )?;
                    if let (Some((key_source, ssh_keygen_bin)), Some(tmp_sig)) =
                        (signing, tmp_tar_sig.as_ref())
                    {
                        let tar_signed = crate::signing::sign_file(
                            crate::trust::SignatureNamespace::TarballV1,
                            &tmp_sha,
                            key_source,
                            ssh_keygen_bin,
                        )?;
                        crate::signing::write_signature_file(tmp_sig, &tar_signed.pem)?;
                    }
                    Ok(sha)
                })();
                match stage_res {
                    Ok(sha) => Some(StagedTarball {
                        tarball_path,
                        sha_path,
                        tar_sig_path,
                        tmp_tar,
                        tmp_sha,
                        tmp_tar_sig,
                        sha,
                    }),
                    Err(err) => {
                        let _ = fs::remove_file(&tmp_tar);
                        let _ = fs::remove_file(&tmp_sha);
                        if let Some(tmp_sig) = tmp_tar_sig.as_ref() {
                            let _ = fs::remove_file(tmp_sig);
                        }
                        let _ = fs::remove_dir_all(&staging_dir);
                        return Err(err);
                    }
                }
            } else {
                None
            };

            if let Err(err) = fs::rename(&staging_dir, out_dir) {
                if let Some(tb) = &staged_tarball {
                    let _ = fs::remove_file(&tb.tmp_tar);
                    let _ = fs::remove_file(&tb.tmp_sha);
                    if let Some(tmp_sig) = tb.tmp_tar_sig.as_ref() {
                        let _ = fs::remove_file(tmp_sig);
                    }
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
            if let Some(tb) = staged_tarball {
                let mut published_tar = false;
                let mut published_sha = false;
                let publish_res = (|| -> Result<()> {
                    publish_file_no_clobber(&tb.tmp_tar, &tb.tarball_path)?;
                    published_tar = true;
                    publish_file_no_clobber(&tb.tmp_sha, &tb.sha_path)?;
                    published_sha = true;
                    if let (Some(tmp_sig), Some(sig_path)) =
                        (tb.tmp_tar_sig.as_ref(), tb.tar_sig_path.as_ref())
                    {
                        publish_file_no_clobber(tmp_sig, sig_path)?;
                    }
                    Ok(())
                })();
                if let Err(err) = publish_res {
                    let _ = fs::remove_file(&tb.tmp_tar);
                    let _ = fs::remove_file(&tb.tmp_sha);
                    if let Some(tmp_sig) = tb.tmp_tar_sig.as_ref() {
                        let _ = fs::remove_file(tmp_sig);
                    }
                    if published_sha {
                        let _ = fs::remove_file(&tb.sha_path);
                    }
                    if published_tar {
                        let _ = fs::remove_file(&tb.tarball_path);
                    }
                    let _ = fs::remove_dir_all(out_dir);
                    return Err(err);
                }
                staged.tarball_signature_path = tb.tar_sig_path;
                staged.tarball_path = Some(tb.tarball_path);
                staged.tarball_sha256 = Some(tb.sha);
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
    preregister_pseudonyms(records, options, &mut redactor)?;

    let meta_root = staging_dir.join(tracked_paths::METADATA_DIR_NAME);
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    fs::create_dir_all(&jobs_dir)
        .with_context(|| format!("failed to create {}", jobs_dir.display()))?;

    let mut receipt_jobs = Vec::with_capacity(records.len());
    let mut exported_records = Vec::with_capacity(records.len());
    let mut exported_run_states = Vec::with_capacity(records.len());
    let mut omissions = Vec::new();
    let fingerprint_scope_key = compute_export_fingerprint_scope_key(records);

    for record in records {
        let (exported_record, entry, run_state) = export_one_job(
            record,
            options,
            staging_dir,
            &mut redactor,
            &fingerprint_scope_key,
            &mut omissions,
        )?;
        exported_records.push(exported_record);
        receipt_jobs.push(entry);
        exported_run_states.push(run_state);
    }

    let primary_record = select_latest_record(&exported_records).expect("records is non-empty");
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
    let excluded_categories = excluded_categories(options.include_annotations);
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

#[cfg(test)]
mod tests;
