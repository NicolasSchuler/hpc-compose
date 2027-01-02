//! Workspace and metadata cleanup planning and execution (`clean`).

use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::context::{ResolvedContext, ValueSource};
use crate::job::lifecycle::{
    CleanupMode, CleanupReport, build_cleanup_report, build_deep_cleanup_report,
    run_cleanup_report, run_deep_cleanup_report,
};
use anyhow::{Context, Result};

use crate::commands::load;
use crate::output;

/// Options for planning a `hpc-compose clean` run.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CleanOptions {
    pub(crate) mode: CleanupMode,
    pub(crate) deep: bool,
    pub(crate) disk_usage: bool,
    pub(crate) dry_run: bool,
}

#[cfg(test)]
pub(crate) fn clean(
    context: ResolvedContext,
    options: CleanOptions,
    format: Option<OutputFormat>,
) -> Result<()> {
    let report = build_clean_report(&context, options)?;
    finish_clean(
        report,
        options.dry_run,
        options.deep,
        options.disk_usage,
        format,
    )
}

pub(crate) fn build_clean_report(
    context: &ResolvedContext,
    options: CleanOptions,
) -> Result<CleanupReport> {
    let CleanOptions {
        mode,
        deep,
        disk_usage,
        dry_run,
    } = options;
    let report = if deep {
        let cache_dir = active_cleanup_cache_dir(context)?;
        build_deep_cleanup_report(
            &context.compose_file.value,
            &cache_dir,
            mode,
            disk_usage,
            dry_run,
        )?
    } else {
        build_cleanup_report(&context.compose_file.value, mode, disk_usage, dry_run)?
    };
    Ok(report)
}

pub(crate) fn clean_confirmation_details(
    report: &CleanupReport,
    deep: bool,
    disk_usage: bool,
) -> Vec<String> {
    let mut details = vec![
        format!("compose file: {}", report.compose_file.display()),
        format!("mode: {}", report.mode),
        format!("selected jobs: {}", report.removed_job_ids.len()),
        format!(
            "kept latest job: {}",
            report
                .latest_job_id_after
                .as_deref()
                .or(report.latest_job_id_before.as_deref())
                .unwrap_or("<none>")
        ),
    ];
    if !report.removed_job_ids.is_empty() {
        details.push(format!(
            "selected job ids: {}",
            report.removed_job_ids.join(",")
        ));
    }
    if !report.kept_job_ids.is_empty() {
        details.push(format!("kept job ids: {}", report.kept_job_ids.join(",")));
    }
    if disk_usage {
        details.push(format!(
            "estimated bytes: {}",
            report.total_bytes_reclaimed.unwrap_or(0)
        ));
    }
    let selected_path_count = report
        .jobs
        .iter()
        .filter(|job| job.selected)
        .map(|job| job.removable_paths.len())
        .sum::<usize>();
    details.push(format!("selected tracked paths: {selected_path_count}"));
    if deep && let Some(deep) = &report.deep {
        details.push(format!(
            "orphan runtime dirs: {}",
            deep.orphan_runtime_dirs
                .iter()
                .filter(|entry| entry.selected)
                .count()
        ));
    }
    details
}

pub(crate) fn finish_clean(
    report: CleanupReport,
    dry_run: bool,
    deep: bool,
    disk_usage: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    if !dry_run {
        if deep {
            run_deep_cleanup_report(&report)?;
        } else {
            run_cleanup_report(&report)?;
        }
    }
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            output::print_cleanup_report(&report, disk_usage)
                .context("failed to write clean output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::CleanOutput::new(report))
                    .context("failed to serialize clean output")?
            );
        }
    }
    Ok(())
}

fn active_cleanup_cache_dir(context: &ResolvedContext) -> Result<PathBuf> {
    if context.compose_file.source == ValueSource::Builtin && !context.compose_file.value.exists() {
        return Ok(context.cache_dir.value.clone());
    }
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(context))?;
    Ok(runtime_plan.cache_dir)
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn active_cleanup_cache_dir_falls_back_to_context_cache_dir_when_compose_missing() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let empty_dir = tmp.path().join("empty-no-compose");
        fs::create_dir_all(&empty_dir).expect("empty");
        let empty_ctx = crate::context::resolve(&crate::context::ResolveRequest {
            cwd: empty_dir,
            ..Default::default()
        })
        .expect("empty ctx");
        assert_eq!(
            active_cleanup_cache_dir(&empty_ctx).expect("cleanup cache dir"),
            empty_ctx.cache_dir.value
        );
    }
}
