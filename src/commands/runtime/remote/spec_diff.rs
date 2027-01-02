//! Remote spec-diff orchestration (`diff --remote --against-spec`) and
//! login-node comparison input serialization (`status --for-spec-diff`).

use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};

use crate::context::{ResolvedContext, ValueSource};
use crate::job::diagnosis::{
    SpecDiffOptions, build_spec_diff_report_with_options, remote_comparison_yaml,
};
use crate::job::repository::{
    SubmissionKind, effective_config_snapshot_yaml, load_submission_record,
};
use crate::remote::{RemoteFollowupTarget, parse_version, remote_stage_root};

use super::super::common::DiffOutputFormat;
use super::followup::run_remote_followup_capture_with_min_version;

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct ComparisonInput {
    job_id: String,
    submitted_at: u64,
    comparison_yaml: Option<String>,
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
struct RemoteStatusRecordEnvelope {
    record: ComparisonInput,
}

/// Prints the redacted comparison input for `status --for-spec-diff`.
pub(crate) fn print_comparison_input(
    context: &ResolvedContext,
    job_id: Option<&str>,
) -> Result<()> {
    let record = load_submission_record(&context.compose_file.value, job_id)?;
    let snapshot = (record.kind == SubmissionKind::Main)
        .then_some(record.config_snapshot_yaml)
        .flatten();
    let envelope = RemoteStatusRecordEnvelope {
        record: ComparisonInput {
            job_id: record.job_id,
            submitted_at: record.submitted_at,
            comparison_yaml: snapshot
                .as_deref()
                .map(remote_comparison_yaml)
                .transpose()?,
        },
    };
    println!("{}", serde_json::to_string(&envelope)?);
    Ok(())
}

/// Laptop-side `diff --remote --against-spec`.
pub(crate) fn remote_diff_against_spec(
    context: &ResolvedContext,
    remote_flag: &str,
    job_id: Option<String>,
    fail_on_change: bool,
    format: Option<DiffOutputFormat>,
    quiet: bool,
) -> Result<()> {
    let target = RemoteFollowupTarget::resolve(context, remote_flag)?;
    let mut remote_args = vec![
        "status".to_string(),
        "--for-spec-diff".to_string(),
        "-f".to_string(),
        target.spec_rel().to_string(),
        "--format".to_string(),
        "json".to_string(),
    ];
    if let Some(id) = job_id.as_deref() {
        remote_args.push("--job-id".to_string());
        remote_args.push(id.to_string());
    }
    let required = parse_version(env!("CARGO_PKG_VERSION")).unwrap_or((0, 0, 0));
    let stdout = run_remote_followup_capture_with_min_version(
        context,
        &target,
        &remote_args,
        Some(required),
        quiet,
    )
    .map_err(|err| enrich_spec_diff_remote_error(err, target.host()))?;
    let envelope: RemoteStatusRecordEnvelope =
        serde_json::from_str(&stdout).with_context(|| {
            format!(
                "failed to parse comparison input from {}. Update hpc-compose on both hosts",
                target.host()
            )
        })?;
    let record = envelope.record;
    let Some(snapshot_yaml) = record.comparison_yaml.as_deref() else {
        bail!(
            "remote tracked job {} on {} has no config snapshot to compare against; `run`-style submissions and records written before config snapshots existed do not carry one",
            record.job_id,
            target.host()
        );
    };

    let (effective_config, explicit_cache_dir) =
        crate::commands::load::load_effective_config_with_spec_cache_dir(
            crate::commands::load::LoadRequest::from_context(context),
        )?;
    let current_yaml =
        effective_config_snapshot_yaml(&effective_config, &context.diagnostic_secret_values())?;
    let project_dir = remote_stage_root(context, &context.compose_file.value)?;
    let local_cache_path = Path::new(&effective_config.slurm.cache_dir);
    let relative_cache_dir_suffix = local_cache_path
        .strip_prefix(&project_dir)
        .ok()
        .map(|rel| rel.to_string_lossy().replace('\\', "/"))
        .filter(|rel| !rel.is_empty())
        .map(|rel| (target.stage().to_string(), rel));
    let diff_options = SpecDiffOptions {
        normalize_implicit_cache_dir: explicit_cache_dir.is_none()
            && context.cache_dir.source == ValueSource::Builtin,
        relative_cache_dir_suffix,
    };
    let report = build_spec_diff_report_with_options(
        &record.job_id,
        record.submitted_at,
        &context.compose_file.value,
        snapshot_yaml,
        &remote_comparison_yaml(&current_yaml)?,
        &diff_options,
    )?;
    let changed = report.has_changes();
    match format.unwrap_or(DiffOutputFormat::Text) {
        DiffOutputFormat::Text => {
            crate::output::print_spec_diff_report(&report)
                .context("failed to write diff output")?;
        }
        DiffOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&crate::output::contract::DiffSpecOutput::new(
                    report
                ))
                .context("failed to serialize diff output")?
            );
        }
        DiffOutputFormat::Markdown => {
            crate::output::print_spec_diff_markdown(&report)
                .context("failed to write diff markdown output")?;
        }
    }
    if fail_on_change && changed {
        bail!(
            "config changed since remote job {} on {}; review the diff above before resubmitting",
            record.job_id,
            target.host()
        );
    }
    Ok(())
}

pub(super) fn enrich_spec_diff_remote_error(err: anyhow::Error, host: &str) -> anyhow::Error {
    let msg = err.to_string();
    let lower = msg.to_ascii_lowercase();
    if lower.contains("--for-spec-diff")
        && (lower.contains("unexpected argument")
            || lower.contains("unknown")
            || lower.contains("unrecognized")
            || lower.contains("found argument"))
    {
        anyhow!(
            "remote hpc-compose on {host} does not support `status --for-spec-diff`. Update hpc-compose on both hosts"
        )
    } else {
        err
    }
}
