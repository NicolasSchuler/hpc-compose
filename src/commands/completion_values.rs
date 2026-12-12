use std::collections::BTreeSet;
use std::env;
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use hpc_compose::cli::CompletionValueKind;
use hpc_compose::cluster::{discover_cluster_profile_path, load_cluster_profile};
use hpc_compose::context::{BinaryOverrides, ResolvedContext};
use hpc_compose::job::{
    archives::{ArtifactManifest, artifact_manifest_path_for_record},
    repository::{
        SubmissionRecord, find_submission_record_in_repo, load_submission_record_optional,
        scan_job_inventory,
    },
};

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
            .and_then(|cwd| hpc_compose::context::discover_settings_path(&cwd)),
    };
    settings_path
        .and_then(|path| hpc_compose::context::load_settings(&path).ok())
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
        if let Ok(found) = service_names_from_yaml(&path) {
            for (name, reset) in found {
                if reset {
                    names.remove(&name);
                } else {
                    names.insert(name);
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
    for entry in filtered_inventory(context, file) {
        insert_candidate(&mut candidates, entry.job_id);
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
) -> Option<hpc_compose::cluster::ClusterProfile> {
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

fn service_names_from_yaml(path: &Path) -> Result<Vec<(String, bool)>> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("failed to read compose file {}", path.display()))?;
    let value: serde_norway::Value = serde_norway::from_str(&raw)
        .with_context(|| format!("failed to parse compose file {}", path.display()))?;
    let Some(services) = value
        .get("services")
        .or_else(|| value.get("steps"))
        .and_then(serde_norway::Value::as_mapping)
    else {
        return Ok(Vec::new());
    };
    let mut names = Vec::new();
    for (key, svc_val) in services {
        if let Some(name) = key.as_str()
            && valid_candidate(name)
        {
            let is_reset = matches!(
                svc_val,
                serde_norway::Value::Tagged(tagged) if tagged.tag == "!reset"
            );
            names.push((name.to_string(), is_reset));
        }
    }
    Ok(names)
}

fn filtered_inventory(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> Vec<hpc_compose::job::repository::JobInventoryEntry> {
    let cwd = env::current_dir().ok();
    let scan_start = context
        .map(|context| context.cwd.clone())
        .or_else(|| cwd.clone())
        .unwrap_or_else(|| PathBuf::from("."));
    let Ok(scan) = scan_job_inventory(&scan_start, false) else {
        return Vec::new();
    };
    let compose_file = compose_path_for_completion(context, file);
    scan.jobs
        .into_iter()
        .filter(|entry| {
            compose_file
                .as_ref()
                .map(|compose_file| entry.compose_file == *compose_file)
                .unwrap_or(true)
        })
        .collect()
}

fn filtered_submission_records(
    context: Option<&ResolvedContext>,
    file: Option<&PathBuf>,
) -> Vec<SubmissionRecord> {
    filtered_inventory(context, file)
        .into_iter()
        .filter_map(|entry| {
            let raw = fs::read(&entry.record_path).ok()?;
            serde_json::from_slice::<SubmissionRecord>(&raw).ok()
        })
        .collect()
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
    let scan_start = context
        .map(|context| context.cwd.clone())
        .or_else(|| env::current_dir().ok())
        .unwrap_or_else(|| PathBuf::from("."));
    if let Some(job_id) = job_id {
        return find_submission_record_in_repo(&scan_start, job_id).ok();
    }
    filtered_submission_records(context, file)
        .into_iter()
        .next()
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
mod tests {
    use super::*;

    struct CurrentDirReset(PathBuf);

    impl Drop for CurrentDirReset {
        fn drop(&mut self) {
            let _ = env::set_current_dir(&self.0);
        }
    }

    fn write_test_cluster_profile(root: &Path, name: &str) -> PathBuf {
        let path = root.join(hpc_compose::cluster::CLUSTER_PROFILE_RELATIVE_PATH);
        fs::create_dir_all(path.parent().expect("profile parent")).expect("create profile parent");
        fs::write(
            &path,
            format!("schema_version = 1\n[site]\nname = \"{name}\"\n"),
        )
        .expect("write cluster profile");
        path
    }

    #[test]
    fn write_candidates_sorts_deduplicates_and_prefix_filters() {
        let candidates =
            BTreeSet::from(["gpu".to_string(), "gpu-long".to_string(), "cpu".to_string()]);
        let mut output = Vec::new();

        write_candidates(&mut output, &candidates, "gpu").expect("write candidates");

        assert_eq!(String::from_utf8(output).expect("utf8"), "gpu\ngpu-long\n");
    }

    #[test]
    fn profile_completion_lists_settings_profiles_even_when_selection_is_invalid() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let settings = tmpdir.path().join("settings.toml");
        fs::write(
            &settings,
            "version = 1\n[profiles.dev]\n[profiles.gpu-long]\n",
        )
        .expect("write settings");
        let options = GlobalCommandOptions {
            settings_file: Some(settings),
            profile: Some("missing".to_string()),
            ..GlobalCommandOptions::default()
        };

        let candidates =
            collect_completion_values(&options, CompletionValueKind::Profile, &[], None);

        assert_eq!(
            candidates,
            BTreeSet::from(["dev".to_string(), "gpu-long".to_string()])
        );
    }

    #[test]
    fn service_candidates_parse_unresolved_compose_yaml() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            "\
services:
  trainer:
    image: ${MISSING_IMAGE}
  worker:
    image: alpine
",
        )
        .expect("write compose");
        let options = GlobalCommandOptions::default();

        let candidates = collect_completion_values(
            &options,
            CompletionValueKind::Service,
            std::slice::from_ref(&compose),
            None,
        );

        assert_eq!(
            candidates,
            BTreeSet::from(["trainer".to_string(), "worker".to_string()])
        );
    }

    #[test]
    fn cluster_profile_completion_preserves_context_file_cwd_precedence_and_fails_quietly() {
        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let original_cwd = env::current_dir().expect("current directory");
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cwd_root = tmpdir.path().join("cwd");
        let file_root = tmpdir.path().join("file");
        let context_root = tmpdir.path().join("context");
        for root in [&cwd_root, &file_root, &context_root] {
            fs::create_dir_all(root).expect("create lookup root");
        }
        write_test_cluster_profile(&cwd_root, "cwd");
        write_test_cluster_profile(&file_root, "file");
        let context_profile_path = write_test_cluster_profile(&context_root, "context");
        let explicit_file = file_root.join("compose.yaml");
        let context_file = context_root.join("compose.yaml");
        let compose = "services:\n  app:\n    image: alpine\n";
        fs::write(&explicit_file, compose).expect("write explicit compose");
        fs::write(&context_file, compose).expect("write context compose");

        env::set_current_dir(&cwd_root).expect("set current directory");
        let _cwd_reset = CurrentDirReset(original_cwd);
        let context =
            resolve_context_quiet(&GlobalCommandOptions::default(), vec![context_file.clone()])
                .expect("resolve context");

        let from_context = load_cluster_profile_quiet(Some(&context), Some(&explicit_file))
            .expect("context profile");
        let from_file =
            load_cluster_profile_quiet(None, Some(&explicit_file)).expect("explicit file profile");
        let from_cwd = load_cluster_profile_quiet(None, None).expect("cwd profile");
        assert_eq!(from_context.site.name.as_deref(), Some("context"));
        assert_eq!(from_file.site.name.as_deref(), Some("file"));
        assert_eq!(from_cwd.site.name.as_deref(), Some("cwd"));

        fs::write(&context_profile_path, "schema_version = [\n").expect("corrupt context profile");
        assert!(
            load_cluster_profile_quiet(Some(&context), Some(&explicit_file)).is_none(),
            "an invalid context-selected profile must fail quietly without falling back"
        );
    }
}
