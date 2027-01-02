//! Exporters for job artifacts payloads/manifests and secret-scrubbed batch/service logs.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Component, Path, PathBuf};

use anyhow::{Context, Result, bail};

use crate::job::artifacts::{
    ArtifactManifest, artifact_manifest_path_for_record, artifact_payload_dir_for_record,
};
use crate::job::bundle::allowlist::{
    BundleOmission, LogOffsetMap, RunBundleExportOptions, has_unsupported_bundle_name_chars,
    is_excluded_dotenv_name, is_excluded_dotenv_path, scrub_log_bytes_with_offset_map,
    write_pretty_json,
};
use crate::job::file_digest::sha256_file;
use crate::job::model::{SubmissionKind, SubmissionRecord};
use crate::job::record::{
    latest_or_attempt_child_bounded, log_dir_for_record, path_within_boundary,
    runtime_job_root_for_record,
};
use crate::redaction::PublishRedactor;
use crate::secure_io;
use crate::tracked_paths;

use super::{
    checked_source_dir, checked_source_regular_file, read_source_bytes_checked,
    read_source_string_checked,
};

pub(super) fn export_job_artifacts(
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

struct ArtifactCopyContext<'a> {
    base: &'a Path,
    dst_root: &'a Path,
    job_id: &'a str,
    boundary: Option<&'a Path>,
    omissions: &'a mut Vec<BundleOmission>,
    copied: BTreeSet<String>,
}

impl ArtifactCopyContext<'_> {
    fn walk(&mut self, current: &Path) -> Result<()> {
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
            let rel = path.strip_prefix(self.base).expect("path under base");
            let file_name = path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if meta.file_type().is_symlink() {
                self.omissions.push(BundleOmission {
                    job_id: Some(self.job_id.to_string()),
                    category: "artifact_symlink".to_string(),
                    reason: format!(
                        "skipped symlink {} in artifacts payload to prevent archive escape",
                        rel.display()
                    ),
                });
                continue;
            }
            if has_unsupported_bundle_name_chars(&file_name) {
                self.omissions.push(BundleOmission {
                    job_id: Some(self.job_id.to_string()),
                    category: "unsafe_artifact_filename".to_string(),
                    reason: format!(
                        "skipped artifact {:?} with unsupported filename character (backslash or newline)",
                        rel.display()
                    ),
                });
                continue;
            }
            if is_excluded_dotenv_name(&file_name) {
                self.omissions.push(BundleOmission {
                    job_id: Some(self.job_id.to_string()),
                    category: "dotenv".to_string(),
                    reason: format!(
                        "excluded dotenv file {} inside artifacts payload under publish-safe policy",
                        rel.display()
                    ),
                });
                continue;
            }
            if let Some(root) = self.boundary
                && !path_within_boundary(&path, Some(root))
            {
                bail!(
                    "refusing to copy artifact {} outside archive boundary {}",
                    path.display(),
                    root.display()
                );
            }
            let target = self.dst_root.join(rel);
            if meta.is_dir() {
                fs::create_dir_all(&target)
                    .with_context(|| format!("failed to create {}", target.display()))?;
                self.walk(&path)?;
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
                self.copied.insert(rel.to_string_lossy().replace('\\', "/"));
            }
        }
        Ok(())
    }
}

fn copy_regular_files_only(
    src_root: &Path,
    dst_root: &Path,
    job_id: &str,
    boundary: Option<&Path>,
    omissions: &mut Vec<BundleOmission>,
) -> Result<BTreeSet<String>> {
    let mut ctx = ArtifactCopyContext {
        base: src_root,
        dst_root,
        job_id,
        boundary,
        omissions,
        copied: BTreeSet::new(),
    };
    ctx.walk(src_root)?;
    Ok(ctx.copied)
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

pub(super) fn export_job_logs(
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
