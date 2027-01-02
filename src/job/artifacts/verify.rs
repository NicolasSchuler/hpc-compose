//! Artifact bundle signing, offline checksum and `SSHSIG` verification,
//! compute-node digest reconciliation, and provenance ownership checks.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use super::{
    ArtifactBundleVerifyEntry, ArtifactEntryMetadata, ArtifactExportReport, ArtifactVerifyReport,
};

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

pub(super) fn verify_compute_node_digests(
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
    let mut found_other_jobs: BTreeSet<String> = BTreeSet::new();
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
