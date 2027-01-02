//! Job-to-job, job-to-spec, and multi-job matrix diff orchestration (`diff`).

use std::path::PathBuf;

use crate::cli::CsvOutputFormat;
use crate::context::ResolvedContext;
use crate::job::{
    diagnosis::{
        build_job_diff_report_with_archive_mode, build_job_matrix_report_with_options,
        build_spec_diff_report,
    },
    observations::SchedulerOptions,
    repository::{
        load_submission_record_from_archive_root, load_submission_records_from_archive_root,
    },
};
use anyhow::{Context, Result, bail};

use super::common::{
    DiffOutputFormat, open_html_in_browser, private_open_html_path, quote_job_list_for_display,
    resolve_tracked_record, tracked_job_hint,
};
use crate::commands::load;
use crate::output;

/// Options for pairwise `hpc-compose diff`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DiffOptions {
    pub(crate) job_id_1: Option<String>,
    pub(crate) job_id_2: Option<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) factor: Option<String>,
    pub(crate) html_out: Option<PathBuf>,
    pub(crate) svg_out: Option<PathBuf>,
    pub(crate) open: bool,
    pub(crate) format: Option<DiffOutputFormat>,
}

pub(crate) fn diff(context: ResolvedContext, options: DiffOptions) -> Result<()> {
    let DiffOptions {
        job_id_1,
        job_id_2,
        archive_root,
        factor,
        html_out,
        svg_out,
        open,
        format,
    } = options;
    let (Some(job_id_1), Some(job_id_2)) = (job_id_1, job_id_2) else {
        return Err(crate::exit::UsageError::new(
            "pairwise diff requires two tracked job ids; pass both (e.g. 'hpc-compose diff 12345 12346'), or use --jobs a,b,c for an N-way matrix",
        )
        .into());
    };
    if html_out.is_some() || svg_out.is_some() || open {
        return diff_matrix(
            context,
            DiffMatrixOptions {
                jobs: vec![job_id_1, job_id_2],
                archive_root,
                by_phase: true,
                factor,
                html_out,
                svg_out,
                open,
                format: None,
            },
        );
    }
    let archive_mode = archive_root.is_some();
    let (left, right) = if let Some(archive_root) = archive_root.as_deref() {
        (
            load_submission_record_from_archive_root(archive_root, Some(&job_id_1))?,
            load_submission_record_from_archive_root(archive_root, Some(&job_id_2))?,
        )
    } else {
        (
            resolve_tracked_record(&context, Some(&job_id_1))?
                .with_context(|| format!("tracked job '{job_id_1}' was not found"))?,
            resolve_tracked_record(&context, Some(&job_id_2))?
                .with_context(|| format!("tracked job '{job_id_2}' was not found"))?,
        )
    };
    let report = build_job_diff_report_with_archive_mode(
        &left,
        &right,
        &SchedulerOptions {
            squeue_bin: context.binaries.squeue.value,
            sacct_bin: context.binaries.sacct.value,
        },
        archive_mode,
    );
    match format.unwrap_or(DiffOutputFormat::Text) {
        DiffOutputFormat::Text => {
            output::print_job_diff_report(&report).context("failed to write diff output")?;
        }
        DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffOutput::new(report))
                    .context("failed to serialize diff output")?
            );
        }
        DiffOutputFormat::Markdown => {
            output::print_job_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
        }
    }
    Ok(())
}

/// Compares the current compose file's effective config against the config
/// snapshot recorded on a tracked run (`diff --against-spec`): a pre-submit
/// "what changed since job X" check.
///
/// The current side is recomputed through the same pipeline that minted the
/// snapshot (interpolation, resource profiles, cache default, secret
/// redaction), so both sides are effective configs — an env-var change shows up
/// even when the file is untouched, and a changed secret is invisible because
/// both sides read `<redacted>`.
pub(crate) fn diff_against_spec(
    context: ResolvedContext,
    job_id: Option<String>,
    archive_root: Option<PathBuf>,
    fail_on_change: bool,
    format: Option<DiffOutputFormat>,
) -> Result<()> {
    let record = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_record_from_archive_root(archive_root, job_id.as_deref())?
    } else {
        resolve_tracked_record(&context, job_id.as_deref())?
            .with_context(|| tracked_job_hint(job_id.as_deref()))?
    };
    let Some(snapshot_yaml) = record.config_snapshot_yaml.as_deref() else {
        bail!(
            "tracked job {} has no config snapshot to compare against; `run`-style submissions and records written before config snapshots existed do not carry one",
            record.job_id
        );
    };
    let effective_config = load::load_effective_config(load::LoadRequest::from_context(&context))?;
    let current_yaml = crate::job::repository::effective_config_snapshot_yaml(
        &effective_config,
        &context.diagnostic_secret_values(),
    )?;
    let mut report = build_spec_diff_report(
        &record.job_id,
        record.submitted_at,
        &context.compose_file.value,
        snapshot_yaml,
        &current_yaml,
    )?;
    if record.compose_file != context.compose_file.value {
        report.notes.push(format!(
            "job {} was submitted from a different compose file: {}",
            record.job_id,
            record.compose_file.display()
        ));
    }
    let changed = report.has_changes();
    match format.unwrap_or(DiffOutputFormat::Text) {
        DiffOutputFormat::Text => {
            output::print_spec_diff_report(&report).context("failed to write diff output")?;
        }
        DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffSpecOutput::new(report))
                    .context("failed to serialize diff output")?
            );
        }
        DiffOutputFormat::Markdown => {
            output::print_spec_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
        }
    }
    if fail_on_change && changed {
        bail!(
            "config changed since job {}; review the diff above before resubmitting",
            record.job_id
        );
    }
    Ok(())
}

/// Options for N-way `hpc-compose diff --jobs`.
#[derive(Debug, Clone, Default)]
pub(crate) struct DiffMatrixOptions {
    pub(crate) jobs: Vec<String>,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) by_phase: bool,
    pub(crate) factor: Option<String>,
    pub(crate) html_out: Option<PathBuf>,
    pub(crate) svg_out: Option<PathBuf>,
    pub(crate) open: bool,
    pub(crate) format: Option<CsvOutputFormat>,
}

/// Builds an N-way comparison matrix over an explicit list of tracked job ids
/// (`--jobs`).
pub(crate) fn diff_matrix(context: ResolvedContext, options: DiffMatrixOptions) -> Result<()> {
    let DiffMatrixOptions {
        mut jobs,
        archive_root,
        by_phase,
        factor,
        html_out,
        svg_out,
        open,
        format,
    } = options;
    for item in &mut jobs {
        let trimmed = item.trim();
        if trimmed.len() != item.len() {
            *item = trimmed.to_string();
        }
    }
    while jobs.last().is_some_and(String::is_empty) {
        jobs.pop();
    }
    if jobs.is_empty() || jobs.iter().any(String::is_empty) {
        return Err(crate::exit::UsageError::new("--jobs: empty job id after ','").into());
    }
    let options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };
    let archive_mode = archive_root.is_some();
    let records = if let Some(archive_root) = archive_root.as_deref() {
        load_submission_records_from_archive_root(archive_root, &jobs)?
    } else {
        let mut records = Vec::new();
        for job_id in &jobs {
            let record = resolve_tracked_record(&context, Some(job_id))?
                .with_context(|| format!("tracked job '{job_id}' was not found"))?;
            records.push(record);
        }
        records
    };
    if records.len() < 2 {
        bail!(
            "an N-way diff needs at least two resolvable runs; found {}",
            records.len()
        );
    }
    if html_out.is_some() || svg_out.is_some() || open {
        let joined_jobs = jobs.join(",");
        let effective_html_out = match (html_out.as_ref(), open) {
            (Some(path), _) => Some(path.clone()),
            (None, true) => Some(private_open_html_path("diff", &joined_jobs)?),
            (None, false) => None,
        };
        let known_secrets = super::secrets::collect_publish_secrets(
            Some(&context),
            &records,
            archive_root.is_some(),
        );
        let cli_base = if by_phase {
            format!(
                "hpc-compose diff --jobs {} --by-phase",
                quote_job_list_for_display(&joined_jobs)
            )
        } else {
            format!(
                "hpc-compose diff --jobs {}",
                quote_job_list_for_display(&joined_jobs)
            )
        };
        crate::report::write_comparison(
            &records,
            archive_root.as_deref(),
            known_secrets,
            factor.as_deref(),
            crate::report::ReportOutputs {
                html: effective_html_out.as_deref(),
                svg: svg_out.as_deref(),
                command: &cli_base,
            }
            .with_by_phase(by_phase),
        )?;
        if let Some(path) = effective_html_out.as_deref() {
            if html_out.is_some() {
                println!("Wrote offline comparison HTML report to {}", path.display());
            }
            if open {
                open_html_in_browser(path)?;
                println!("Opened offline comparison HTML report: {}", path.display());
            }
        }
        if let Some(path) = svg_out.as_deref() {
            println!(
                "Wrote deterministic comparison SVG figure to {}",
                path.display()
            );
        }
        return Ok(());
    }

    let report = build_job_matrix_report_with_options(&records, &options, archive_mode, by_phase);

    match output::resolve_diff_matrix_format(format) {
        CsvOutputFormat::Text => {
            output::print_job_matrix_report(&report).context("failed to write diff matrix")?;
        }
        CsvOutputFormat::Csv => println!("{}", output::job_matrix_csv(&report)),
        CsvOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::DiffMatrixOutput::new(report))
                    .context("failed to serialize diff matrix")?
            );
        }
        CsvOutputFormat::Markdown => {
            output::print_job_matrix_markdown(&report)
                .context("failed to write diff matrix markdown")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use crate::context::{ResolveRequest, resolve};
    use crate::job::repository::{
        SubmissionRecordBuildOptions, build_submission_record_with_options,
        effective_config_snapshot_yaml, write_submission_record,
    };

    use super::*;

    #[test]
    fn diff_against_spec_redacts_name_matched_env_secrets_consistently_with_snapshot() {
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("inspect-spec-diff-")
            .tempdir_in(&test_root)
            .expect("tmpdir");
        let root = tmpdir.path();
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                concat!(
                    "name: spec-diff-redact\n",
                    "slurm:\n",
                    "  cache_dir: {}\n",
                    "services:\n",
                    "  app:\n",
                    "    image: alpine:3.20\n",
                    "    command: [echo, ok]\n",
                    "    environment:\n",
                    "      BENIGN_NOTE: \"${{API_TOKEN}}\"\n",
                ),
                root.join("cache").display()
            ),
        )
        .expect("compose");
        fs::write(
            root.join(".env"),
            "API_TOKEN=super-secret-token-value-1234\n",
        )
        .expect("dotenv");

        let context = resolve(&ResolveRequest {
            cwd: root.to_path_buf(),
            profile: None,
            settings_file: None,
            compose_file_override: Some(compose.clone()),
            binary_overrides: Default::default(),
            huggingface_cli_bin: None,
        })
        .expect("resolve");
        assert!(
            context.secret_values().is_empty(),
            "dotenv variable is not declared via secrets:"
        );
        let diagnostic_secrets = context.diagnostic_secret_values();
        assert!(diagnostic_secrets.contains("super-secret-token-value-1234"));

        let loaded =
            load::load_submission_inputs(load::LoadRequest::from_context(&context)).expect("load");
        let snapshot_yaml =
            effective_config_snapshot_yaml(&loaded.effective_config, &diagnostic_secrets)
                .expect("snapshot");
        assert!(
            !snapshot_yaml.contains("super-secret-token-value-1234"),
            "snapshot must redact name-matched env secret: {snapshot_yaml}"
        );
        let record = build_submission_record_with_options(
            &compose,
            root,
            &root.join("hpc-compose.sbatch"),
            &loaded.runtime_plan,
            "9001",
            &SubmissionRecordBuildOptions {
                config_snapshot_yaml: Some(snapshot_yaml),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record");
        write_submission_record(&record).expect("write record");

        // With `fail_on_change = true`, `diff_against_spec` must redact the
        // current effective config with `diagnostic_secret_values` so both sides
        // agree on `<redacted>` and report no spurious diff (and never leak the secret).
        diff_against_spec(
            context,
            Some("9001".to_string()),
            None,
            true,
            Some(DiffOutputFormat::Json),
        )
        .expect("diff_against_spec should see no change after diagnostic secret redaction");
    }
}
