//! Per-job exporter orchestration and boundary-checked source readers feeding publish-safe bundles.

mod artifacts_logs;
mod pseudonyms;
mod state_metrics;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::job::bundle::allowlist::{
    BundleOmission, ExportedJobRunState, JobBundleReceiptEntry, RunBundleExportOptions,
    redact_config_snapshot_yaml_with_scope, sha256_bytes, write_pretty_json,
};
use crate::job::file_digest::sha256_file;
use crate::job::model::{SubmissionKind, SubmissionRecord};
use crate::job::record::{path_within_boundary, runtime_job_root_for_record};
use crate::redaction::{PublishRedactor, RedactKind};
use crate::tracked_paths;

pub(super) use pseudonyms::preregister_pseudonyms;

use artifacts_logs::{export_job_artifacts, export_job_logs};
use state_metrics::{
    export_annotations_file, export_app_metrics_file, export_events_file, export_host_facts,
    export_metrics_dir, export_state_file,
};

pub(super) fn checked_source_regular_file(path: &Path, boundary: Option<&Path>) -> Result<bool> {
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

pub(super) fn checked_source_dir(path: &Path, boundary: Option<&Path>) -> Result<bool> {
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

pub(super) fn read_source_bytes_checked(
    path: &Path,
    boundary: Option<&Path>,
) -> Result<Option<Vec<u8>>> {
    if !checked_source_regular_file(path, boundary)? {
        return Ok(None);
    }
    let bytes =
        fs::read(path).with_context(|| format!("failed to read source file {}", path.display()))?;
    Ok(Some(bytes))
}

pub(super) fn read_source_string_checked(
    path: &Path,
    boundary: Option<&Path>,
) -> Result<Option<String>> {
    if !checked_source_regular_file(path, boundary)? {
        return Ok(None);
    }
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read source file {}", path.display()))?;
    Ok(Some(raw))
}

pub(super) fn export_one_job(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    staging_dir: &Path,
    redactor: &mut PublishRedactor,
    fingerprint_scope_key: &[u8; 32],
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
        fingerprint_scope_key,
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

fn build_redacted_record(
    record: &SubmissionRecord,
    options: &RunBundleExportOptions,
    artifacts_included: bool,
    redactor: &mut PublishRedactor,
    fingerprint_scope_key: &[u8; 32],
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
            if !crate::job::model::public_image_reference(image_ref) {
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
            wrap.label = crate::job::provenance::wrap_tool_label(&wrap.label);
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
            redact_config_snapshot_yaml_with_scope(
                snapshot,
                redactor,
                &options.known_secrets,
                fingerprint_scope_key,
            )
        });
    out
}
