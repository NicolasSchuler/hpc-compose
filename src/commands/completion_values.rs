//! Dynamic shell completion candidate lookup for services, profiles, jobs,
//! partitions, and cluster resources.

use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::cli::CompletionValueKind;
use crate::cluster::{discover_cluster_profile_path, load_cluster_profile};
use crate::context::{BinaryOverrides, ResolvedContext};
use crate::job::{
    archives::{ArtifactManifest, artifact_manifest_path_for_record},
    repository::{SubmissionRecord, load_submission_record_optional, scan_job_records},
};
use anyhow::{Context, Result};

use super::{GlobalCommandOptions, resolve_command_context};

pub(super) fn complete_values(
    options: &GlobalCommandOptions,
    kind: CompletionValueKind,
    files: Vec<PathBuf>,
    job_id: Option<String>,
    prefix: String,
) -> Result<()> {
    let candidates = collect_completion_values(options, kind, &files, job_id.as_deref());
    write_candidates(&mut io::stdout(), &candidates, &prefix)
}

fn collect_completion_values(
    options: &GlobalCommandOptions,
    kind: CompletionValueKind,
    files: &[PathBuf],
    job_id: Option<&str>,
) -> BTreeSet<String> {
    let context = resolve_context_quiet(options, files.to_vec());
    let primary_file = files.first();
    match kind {
        CompletionValueKind::Partition => partition_candidates(context.as_ref(), primary_file),
        CompletionValueKind::Profile => settings_profile_candidates(options),
        CompletionValueKind::Resources => resource_profile_candidates(context.as_ref()),
        CompletionValueKind::Service => service_candidates(context.as_ref(), files),
        CompletionValueKind::JobId => job_id_candidates(context.as_ref(), primary_file),
        CompletionValueKind::Bundle => bundle_candidates(context.as_ref(), primary_file, job_id),
    }
}

fn resolve_context_quiet(
    options: &GlobalCommandOptions,
    files: Vec<PathBuf>,
) -> Option<ResolvedContext> {
    resolve_command_context(options, files, BinaryOverrides::default(), None).ok()
}

fn partition_candidates(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> BTreeSet<String> {
    let mut candidates = BTreeSet::new();
    if let Some(context) = context {
        for profile in context.resource_profiles.values() {
            insert_optional(&mut candidates, profile.partition.as_deref());
        }
    }
    if let Some(profile) = load_cluster_profile_quiet(context, file) {
        for partition in profile.partitions {
            insert_candidate(&mut candidates, partition.name);
        }
    }
    candidates
}

/// Profile names from the explicit `--settings-file` or the discovered
/// `.hpc-compose/settings.toml`. Read directly rather than through the resolved
/// context so completion still works when the selected profile is invalid.
fn settings_profile_candidates(options: &GlobalCommandOptions) -> BTreeSet<String> {
    let settings_path = match options.settings_file.clone() {
        Some(path) => Some(path),
        None => env::current_dir()
            .ok()
            .and_then(|cwd| crate::context::discover_settings_path(&cwd)),
    };
    settings_path
        .and_then(|path| crate::context::load_settings(&path).ok())
        .map(|settings| {
            settings
                .profiles
                .into_keys()
                .filter(|name| valid_candidate(name))
                .collect()
        })
        .unwrap_or_default()
}

fn resource_profile_candidates(context: Option<&ResolvedContext>) -> BTreeSet<String> {
    context
        .map(|context| {
            context
                .resource_profiles
                .keys()
                .filter(|name| valid_candidate(name))
                .cloned()
                .collect()
        })
        .unwrap_or_default()
}

fn service_candidates(context: Option<&ResolvedContext>, files: &[PathBuf]) -> BTreeSet<String> {
    let paths = compose_paths_for_completion(context, files);
    if paths.is_empty() {
        return BTreeSet::new();
    }
    let mut names = BTreeSet::new();
    for path in paths {
        if let Ok(found) = crate::spec::extract_service_names_best_effort(&path) {
            for entry in found {
                if !valid_candidate(&entry.name) {
                    continue;
                }
                if entry.reset {
                    names.remove(&entry.name);
                } else {
                    names.insert(entry.name);
                }
            }
        }
    }
    names
}

fn job_id_candidates(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> BTreeSet<String> {
    let mut candidates = BTreeSet::new();
    for record in scoped_submission_records(context, file) {
        insert_candidate(&mut candidates, record.job_id);
    }
    candidates
}

fn bundle_candidates(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
    job_id: Option<&str>,
) -> BTreeSet<String> {
    let Some(record) = resolve_record_quiet(context, file, job_id) else {
        return BTreeSet::new();
    };
    let manifest_path = artifact_manifest_path_for_record(&record);
    let Ok(raw) = fs::read(&manifest_path) else {
        return BTreeSet::new();
    };
    let Ok(manifest) = serde_json::from_slice::<ArtifactManifest>(&raw) else {
        return BTreeSet::new();
    };
    let mut candidates = BTreeSet::new();
    if manifest.bundles.is_empty() {
        if !manifest.declared_source_patterns.is_empty()
            || !manifest.matched_source_paths.is_empty()
            || !manifest.copied_relative_paths.is_empty()
            || !manifest.warnings.is_empty()
        {
            insert_candidate(&mut candidates, "default");
        }
    } else {
        for bundle in manifest.bundles.keys() {
            insert_candidate(&mut candidates, bundle);
        }
    }
    candidates
}

fn load_cluster_profile_quiet(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> Option<crate::cluster::ClusterProfile> {
    let start = context
        .and_then(|context| context.compose_file.value.parent().map(Path::to_path_buf))
        .or_else(|| {
            file.and_then(|file| absolute_path_quiet(file))
                .and_then(|path| path.parent().map(Path::to_path_buf))
        })
        .or_else(|| env::current_dir().ok())?;
    let path = discover_cluster_profile_path(&start)?;
    load_cluster_profile(&path).ok()
}

fn compose_paths_for_completion(
    context: Option<&ResolvedContext>,
    files: &[PathBuf],
) -> Vec<PathBuf> {
    if let Some(context) = context {
        return context.effective_compose_files();
    }
    if !files.is_empty() {
        return files
            .iter()
            .filter_map(|path| absolute_path_quiet(path))
            .collect();
    }
    compose_path_for_completion(None, None)
        .into_iter()
        .collect()
}

fn compose_path_for_completion(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> Option<PathBuf> {
    if let Some(context) = context {
        return Some(context.compose_file.value.clone());
    }
    if let Some(path) = file.and_then(|file| absolute_path_quiet(file)) {
        return Some(path);
    }
    let candidate = env::current_dir().ok()?.join("compose.yaml");
    candidate.is_file().then_some(candidate)
}

/// Reads tracked submission records strictly from the selected compose file's
/// metadata root (or `<cwd>/.hpc-compose` when no compose file is resolved),
/// never walking the enclosing repository tree during interactive TAB completion.
fn scoped_submission_records(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> Vec<SubmissionRecord> {
    let compose_file = compose_path_for_completion(context, file);
    let anchor = match &compose_file {
        Some(path) => path.clone(),
        None => {
            let base = context
                .map(|context| context.cwd.clone())
                .or_else(|| env::current_dir().ok())
                .unwrap_or_else(|| PathBuf::from("."));
            base.join("compose.yaml")
        }
    };
    let Ok(mut records) = scan_job_records(&anchor) else {
        return Vec::new();
    };
    if let Some(compose_file) = compose_file {
        let comparable_target = crate::path_util::comparable_path(&compose_file);
        records.retain(|record| {
            record.compose_file == compose_file
                || crate::path_util::comparable_path(&record.compose_file) == comparable_target
        });
    }
    records.sort_by(|left, right| {
        right
            .submitted_at
            .cmp(&left.submitted_at)
            .then_with(|| left.job_id.cmp(&right.job_id))
    });
    records
}

fn resolve_record_quiet(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
    job_id: Option<&str>,
) -> Option<SubmissionRecord> {
    if let Some(compose_file) = compose_path_for_completion(context, file)
        && let Some(record) = load_submission_record_optional(&compose_file, job_id)
    {
        return Some(record);
    }
    let records = scoped_submission_records(context, file);
    if let Some(job_id) = job_id {
        return records.into_iter().find(|record| record.job_id == job_id);
    }
    records.into_iter().next()
}

fn absolute_path_quiet(path: &Path) -> Option<PathBuf> {
    let cwd = env::current_dir().ok()?;
    Some(crate::path_util::absolute_path(path, &cwd))
}

fn write_candidates(
    writer: &mut impl Write,
    candidates: &BTreeSet<String>,
    prefix: &str,
) -> Result<()> {
    for candidate in candidates
        .iter()
        .filter(|candidate| prefix.is_empty() || candidate.starts_with(prefix))
    {
        writeln!(writer, "{candidate}").context("failed to write completion candidate")?;
    }
    Ok(())
}

fn insert_optional(candidates: &mut BTreeSet<String>, value: Option<&str>) {
    if let Some(value) = value {
        insert_candidate(candidates, value);
    }
}

fn insert_candidate(candidates: &mut BTreeSet<String>, value: impl AsRef<str>) {
    let value = value.as_ref();
    if valid_candidate(value) {
        candidates.insert(value.to_string());
    }
}

fn valid_candidate(value: &str) -> bool {
    !value.is_empty() && !value.contains('\n') && !value.contains('\r')
}

#[cfg(test)]
#[path = "completion_values_tests.rs"]
mod tests;
