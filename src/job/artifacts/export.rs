//! Artifact bundle export orchestration, tarball creation, SHA-256 sidecar
//! generation, and payload metadata collection.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use flate2::Compression;
use flate2::write::GzEncoder;
use tar::Builder;

use crate::job::file_digest::sha256_file;
use crate::job::metadata_io::{read_json, write_json};
use crate::job::record::load_submission_record;
use crate::time_util::unix_timestamp_now;

use super::transaction::{
    ARTIFACT_EXPORT_LOCK_TIMEOUT, ArtifactExportTransaction, artifact_export_lock_path,
    copy_path_recursive_within, minimal_publish_paths, path_entry_exists,
    preserve_existing_dir_permissions, validate_destination_parent,
    validate_manifest_relative_path, validate_payload_source,
};
use super::verify::verify_compute_node_digests;
use super::{
    ARTIFACT_MANIFEST_SCHEMA_VERSION, ARTIFACT_PROVENANCE_SCHEMA_VERSION, ArtifactBundleManifest,
    ArtifactBundleProvenance, ArtifactEntryMetadata, ArtifactExportOptions, ArtifactExportReport,
    ArtifactManifest, BundleExportReport, artifact_manifest_path_for_record,
    artifact_payload_dir_for_record, resolve_export_dir,
};

/// Copies tracked artifacts for a completed job into its configured export directory.
pub fn export_artifacts(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &ArtifactExportOptions,
) -> Result<ArtifactExportReport> {
    export_artifacts_impl(spec_path, job_id, options, None, None)
}

#[cfg(test)]
pub(super) fn export_artifacts_with_commit_failure(
    spec_path: &Path,
    job_id: Option<&str>,
    options: &ArtifactExportOptions,
    fail_after_publishes: usize,
) -> Result<ArtifactExportReport> {
    export_artifacts_impl(spec_path, job_id, options, None, Some(fail_after_publishes))
}

#[cfg(test)]
pub(super) fn export_artifacts_with_staging_failure(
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

pub(super) fn bundle_export_dir(export_dir: &Path, bundle_name: &str) -> PathBuf {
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

pub(super) fn collect_bundle_metadata(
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

pub(super) fn write_bundle_checksums(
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
