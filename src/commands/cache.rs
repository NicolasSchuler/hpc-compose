//! Image cache management commands (`cache list`, `inspect`, `prune`, `sign`).

use std::path::PathBuf;

use crate::cache::{
    CacheEntryKind, CachePrunePlan, execute_prune_plan, plan_prune_all_unused, plan_prune_by_age,
    scan_cache,
};
use crate::cli::OutputFormat;
use crate::context::{ResolvedContext, ValueSource};
use anyhow::{Context, Result};

use crate::commands::load;
use crate::output::{cache as output_cache, common as output_common};

mod inspect_report;

pub(crate) fn list(cache_dir: Option<PathBuf>, format: Option<OutputFormat>) -> Result<()> {
    let cache_dir = cache_dir.unwrap_or_else(crate::path_util::default_cache_dir);
    let manifests = scan_cache(&cache_dir)?;
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            if manifests.is_empty() {
                println!("no cache entries found in {}", cache_dir.display());
            } else {
                println!("cache dir: {}", cache_dir.display());
                for manifest in manifests {
                    let kind = match manifest.kind {
                        CacheEntryKind::Base => "base",
                        CacheEntryKind::Prepared => "prepared",
                        CacheEntryKind::Dataset => "dataset",
                        CacheEntryKind::Model => "model",
                        CacheEntryKind::Source => "source",
                        CacheEntryKind::Unknown => "unknown",
                    };
                    println!(
                        "{kind}\t{}\tservices={}\tsource={}",
                        manifest.artifact_path,
                        manifest.service_names.join(","),
                        manifest.source_image
                    );
                }
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&manifests)
                    .context("failed to serialize cache list output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn inspect(
    context: ResolvedContext,
    service: Option<String>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
    let report = inspect_report::build(&runtime_plan, service.as_deref())?;
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => output_cache::print_cache_inspect(&report)?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&report)
                    .context("failed to serialize cache inspect output")?
            );
        }
    }
    Ok(())
}

/// A previewed prune: the report shown to the user (dry run or confirmation
/// prompt) and the exact candidate set that [`execute_prune`] may delete.
pub(crate) struct PrunePreview {
    pub(crate) report: output_cache::CachePruneReport,
    plan: CachePrunePlan,
}

impl PrunePreview {
    fn new(plan: CachePrunePlan, cache_dir: PathBuf, mode: &str) -> Self {
        let selected = plan.artifact_paths();
        Self {
            report: output_cache::CachePruneReport {
                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                cache_dir,
                mode: mode.to_string(),
                dry_run: true,
                removed_count: selected.len(),
                removed_paths: selected,
            },
            plan,
        }
    }
}

/// Plans an `--all-unused` prune against the current compose plan without
/// deleting anything.
pub(crate) fn plan_all_unused(
    context: &ResolvedContext,
    cache_dir: Option<PathBuf>,
) -> Result<PrunePreview> {
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(context))?;
    let target = cache_dir.unwrap_or_else(|| runtime_plan.cache_dir.clone());
    let plan = plan_prune_all_unused(&target, &runtime_plan)?;
    Ok(PrunePreview::new(plan, target, "all_unused"))
}

/// Plans an age-based prune of `cache_dir` without deleting anything.
pub(crate) fn plan_by_age(cache_dir: PathBuf, days: u64) -> Result<PrunePreview> {
    let plan = plan_prune_by_age(&cache_dir, days)?;
    Ok(PrunePreview::new(plan, cache_dir, "age"))
}

/// Deletes exactly the previewed candidates (each re-checked under its lock)
/// and prints what was actually removed.
pub(crate) fn execute_prune(preview: PrunePreview, format: Option<OutputFormat>) -> Result<()> {
    let result = execute_prune_plan(&preview.plan)?;
    let report = output_cache::CachePruneReport {
        dry_run: false,
        removed_count: result.removed.len(),
        removed_paths: result.removed,
        ..preview.report
    };
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            output_cache::print_prune_result(&report.cache_dir, &report.removed_paths)
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&report)
                    .context("failed to serialize cache prune output")?
            );
        }
    }
    Ok(())
}

/// Maximum number of individual paths listed in the confirmation preview; the
/// rest are summarized so a huge cache does not flood the terminal.
const PRUNE_PREVIEW_PATH_LIMIT: usize = 20;

pub(crate) fn prune_confirmation_details(report: &output_cache::CachePruneReport) -> Vec<String> {
    let mut details = vec![
        format!("cache dir: {}", report.cache_dir.display()),
        format!("mode: {}", report.mode),
        format!(
            "will delete: {} cached artifact(s), {}",
            report.removed_count,
            crate::memory::format_binary_bytes(crate::commands::confirm::estimate_paths_bytes(
                &report.removed_paths
            ))
        ),
    ];
    if report.removed_paths.is_empty() {
        details.push("selected paths: <none>".to_string());
    } else {
        for path in report.removed_paths.iter().take(PRUNE_PREVIEW_PATH_LIMIT) {
            details.push(format!("will delete: {}", path.display()));
        }
        let hidden = report
            .removed_paths
            .len()
            .saturating_sub(PRUNE_PREVIEW_PATH_LIMIT);
        if hidden > 0 {
            details.push(format!("... and {hidden} more"));
        }
    }
    details
}

/// Prints a `cache prune --dry-run` preview without deleting anything.
pub(crate) fn print_prune_preview(
    report: &output_cache::CachePruneReport,
    format: Option<OutputFormat>,
) -> Result<()> {
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => output_cache::print_prune_preview(
            &report.cache_dir,
            &report.removed_paths,
            crate::commands::confirm::estimate_paths_bytes(&report.removed_paths),
        ),
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(report)
                    .context("failed to serialize cache prune preview")?
            );
        }
    }
    Ok(())
}

pub(crate) fn active_cache_dir(context: &ResolvedContext) -> Result<PathBuf> {
    if context.compose_file.source == ValueSource::Builtin && !context.compose_file.value.exists() {
        return Ok(context.cache_dir.value.clone());
    }
    Ok(load::load_plan(load::LoadRequest::from_context(context))?.cache_dir)
}

pub(crate) fn sign(
    context: &ResolvedContext,
    image: PathBuf,
    sign_key: Option<PathBuf>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let key_source = crate::signing::discover_signing_key(
        sign_key.as_deref(),
        context.trust.signing_key.as_deref(),
        &context.cwd,
    )?;
    let signed = crate::signing::sign_file(
        crate::trust::SignatureNamespace::ContainerV1,
        &image,
        &key_source,
        &context.binaries.ssh_keygen.value,
    )?;
    let sig_path = crate::signing::container_signature_path(&image);
    crate::signing::write_signature_file(&sig_path, &signed.pem)?;
    let report = output_cache::CacheSignReport {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        image_path: image.clone(),
        signature_path: sig_path,
        fingerprint: signed.key_fingerprint,
        namespace: signed.namespace.as_str().to_string(),
        verify_hint: format!(
            "runtime.verify: {{ policy: blessed_base, method: ssh_sig, key: <your-key.pub> }} # verifies {}",
            image.display()
        ),
    };
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => output_cache::print_cache_sign_result(&report),
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&report)
                    .context("failed to serialize cache sign output")?
            );
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::fs;

    use crate::context::{ResolvedBinaries, ResolvedValue, ValueSource};

    fn write_compose(root: &std::path::Path) -> PathBuf {
        let local_image = root.join("local.sqsh");
        fs::write(&local_image, "sqsh").expect("local image");
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).expect("cache dir");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                r#"
name: cache-demo
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
                cache_dir.display(),
                local_image.display()
            ),
        )
        .expect("compose");
        compose
    }

    fn context_for(compose: &std::path::Path) -> ResolvedContext {
        let binary = |name: &str| ResolvedValue {
            value: name.to_string(),
            source: ValueSource::Builtin,
        };
        ResolvedContext {
            cwd: compose.parent().expect("compose dir").to_path_buf(),
            settings_path: None,
            settings_base_dir: None,
            selected_profile: None,
            compose_file: ResolvedValue {
                value: compose.to_path_buf(),
                source: ValueSource::Cli,
            },
            compose_input: None,
            compose_files: ResolvedValue {
                value: vec![compose.to_path_buf()],
                source: ValueSource::Cli,
            },
            cache_dir: ResolvedValue {
                value: compose
                    .parent()
                    .expect("compose dir")
                    .join(".cache/hpc-compose"),
                source: ValueSource::Builtin,
            },
            login_host: None,
            login_user: None,
            remote_dir: None,
            ssh_opts: Vec::new(),
            cluster_profile: None,
            enroot_temp_dir: None,
            workspace: None,
            resource_profiles: BTreeMap::new(),
            binaries: ResolvedBinaries {
                enroot: binary("enroot"),
                apptainer: binary("apptainer"),
                singularity: binary("singularity"),
                salloc: binary("salloc"),
                sbatch: binary("sbatch"),
                srun: binary("srun"),
                scontrol: binary("scontrol"),
                sinfo: binary("sinfo"),
                squeue: binary("squeue"),
                sacct: binary("sacct"),
                sstat: binary("sstat"),
                scancel: binary("scancel"),
                ssh: binary("ssh"),
                rsync: binary("rsync"),
                ssh_keygen: binary("ssh-keygen"),
                cosign: binary("cosign"),
            },
            huggingface_cli_bin: "huggingface-cli".to_string(),
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            watch: Default::default(),
            trust: Default::default(),
        }
    }

    #[test]
    fn cache_commands_cover_json_and_error_paths() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = write_compose(tmpdir.path());
        let context = context_for(&compose);
        let cache_dir = tmpdir.path().join("cache");

        list(Some(cache_dir.clone()), Some(OutputFormat::Json)).expect("list");
        inspect(
            context.clone(),
            Some("app".to_string()),
            Some(OutputFormat::Json),
        )
        .expect("inspect");
        let age_preview = plan_by_age(cache_dir.clone(), 999).expect("plan age");
        assert!(age_preview.report.dry_run);
        execute_prune(age_preview, Some(OutputFormat::Json)).expect("prune age");
        let unused_preview = plan_all_unused(&context, None).expect("plan all unused");
        assert_eq!(unused_preview.report.mode, "all_unused");
        execute_prune(unused_preview, Some(OutputFormat::Json)).expect("prune all unused");
    }
}
