use std::env;
use std::path::PathBuf;

use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::job::{
    archives::RunBundleExportOptions,
    observations::SchedulerOptions,
    repository::{
        JobInventoryEntry, SubmissionRecord, load_submission_record_from_archive_root,
        scan_job_inventory, scan_job_inventory_from_archive_root,
    },
};

use super::common::{
    JobsExportAction, JobsExportRunOptions, JobsExportVerifyOptions, resolve_tracked_record,
    resolve_verify_trust_inputs,
};
use crate::insight::inventory_brief::apply_inventory_filters_and_status;
use crate::output;

pub(crate) fn jobs_export(
    context: Option<ResolvedContext>,
    action: JobsExportAction,
) -> Result<()> {
    let options = match action {
        JobsExportAction::Verify(JobsExportVerifyOptions {
            verify_dir,
            verify_key,
            allowed_signers,
            format,
        }) => {
            let (verify_key, allowed_signers) =
                resolve_verify_trust_inputs(verify_key, allowed_signers, context.as_ref());
            let report = hpc_compose::job::archives::verify_run_bundle_with_trust(
                &verify_dir,
                verify_key.as_deref(),
                allowed_signers.as_deref(),
            )?;
            match output::resolve_output_format(format) {
                OutputFormat::Text => {
                    for line in output::logs::format_run_bundle_verify_lines(&report) {
                        println!("{line}");
                    }
                }
                OutputFormat::Json => {
                    println!(
                        "{}",
                        crate::output::to_pretty_json(
                            &output::contract::JobsExportOutput::verified(report)
                        )
                        .context("failed to serialize jobs export verification output")?
                    );
                }
            }
            return Ok(());
        }
        JobsExportAction::Export(options) => options,
    };
    let JobsExportRunOptions {
        job_id,
        jobs,
        out_dir,
        tarball,
        include_logs,
        include_artifacts,
        include_annotations,
        ro_crate,
        report,
        badge,
        sign,
        sign_key,
        archive_root,
        format,
    } = options;

    let records: Vec<SubmissionRecord> = if let Some(archive_root) = archive_root.as_deref() {
        if !jobs.is_empty() {
            jobs.iter()
                .map(|id| load_submission_record_from_archive_root(archive_root, Some(id)))
                .collect::<Result<Vec<_>>>()?
        } else {
            vec![load_submission_record_from_archive_root(
                archive_root,
                job_id.as_deref(),
            )?]
        }
    } else {
        let context = context
            .as_ref()
            .context("internal error: missing context for local jobs export")?;
        if !jobs.is_empty() {
            let mut resolved = Vec::with_capacity(jobs.len());
            for id in &jobs {
                let rec = resolve_tracked_record(context, Some(id))?.ok_or_else(|| {
                    anyhow::anyhow!(
                        "tracked job '{id}' was not found for compose file {}",
                        context.compose_file.value.display()
                    )
                })?;
                resolved.push(rec);
            }
            resolved
        } else {
            let rec = resolve_tracked_record(context, job_id.as_deref())?.ok_or_else(|| {
                anyhow::anyhow!(crate::job::repository::no_tracked_job_message(
                    &context.compose_file.value
                ))
            })?;
            vec![rec]
        }
    };

    let known_secrets =
        super::secrets::collect_publish_secrets(context.as_ref(), &records, archive_root.is_some());

    let want_sign =
        sign || sign_key.is_some() || context.as_ref().is_some_and(|ctx| ctx.trust.sign);
    let resolved_signing = if want_sign {
        let cwd = context
            .as_ref()
            .map(|ctx| ctx.cwd.clone())
            .unwrap_or_else(|| std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")));
        let configured_key = context
            .as_ref()
            .and_then(|ctx| ctx.trust.signing_key.as_deref());
        let ssh_keygen_bin = context
            .as_ref()
            .map(|ctx| ctx.binaries.ssh_keygen.value.clone())
            .unwrap_or_else(|| "ssh-keygen".to_string());
        let key_source =
            crate::signing::discover_signing_key(sign_key.as_deref(), configured_key, &cwd)?;
        Some((key_source, ssh_keygen_bin))
    } else {
        None
    };

    let report = crate::job::archives::export_run_bundle_with_signing(
        &records,
        &RunBundleExportOptions {
            out_dir,
            include_logs,
            include_artifacts,
            include_annotations,
            tarball,
            ro_crate,
            known_secrets,
            archive_boundary: archive_root,
            report_generator: report.then_some(crate::report::render_bundle_report_html),
            badge_generator: badge.then_some(crate::report::render_bundle_badge_svg),
        },
        resolved_signing
            .as_ref()
            .map(|(key, bin)| (key, bin.as_str())),
    )?;

    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            println!(
                "Exported publish-safe bundle to {} ({} files, {} job(s), replay verified)",
                report.out_dir.display(),
                report.file_count,
                report.receipt.jobs.len()
            );
            println!("  receipt:    {}", report.receipt_path.display());
            println!("  redaction:  {}", report.redaction_report_path.display());
            if let Some(provenance) = &report.provenance_statement_path {
                println!("  provenance: {}", provenance.display());
            }
            println!("  checksums:  {}", report.checksums_path.display());
            if let Some(ro_crate) = &report.ro_crate_path {
                println!("  ro-crate:   {}", ro_crate.display());
            }
            if let Some(html_report) = &report.report_path {
                println!("  report:     {}", html_report.display());
            }
            if let Some(badge) = &report.badge_path {
                println!("  badge:      {}", badge.display());
            }
            if let Some(tarball) = &report.tarball_path {
                println!(
                    "  tarball:    {} (sha256: {})",
                    tarball.display(),
                    report.tarball_sha256.as_deref().unwrap_or("")
                );
            }
            if let Some(sig) = &report.signature_path {
                println!(
                    "  signature:  {} ({})",
                    sig.display(),
                    report.signer_fingerprint.as_deref().unwrap_or("")
                );
            }
            if let Some(tar_sig) = &report.tarball_signature_path {
                println!("  tar-sig:    {}", tar_sig.display());
            }
            println!(
                "  replay:     hpc-compose status --offline --archive-root {}",
                report.out_dir.display()
            );
            if report.signature_path.is_some() {
                println!(
                    "  verify:     hpc-compose jobs export --verify {} --verify-key <AUTHOR_PUBKEY>",
                    report.out_dir.display()
                );
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobsExportOutput::exported(
                    report
                ))
                .context("failed to serialize jobs export output")?
            );
        }
    }
    Ok(())
}

pub(crate) struct JobsTrendsCliOptions {
    pub(crate) limit: usize,
    pub(crate) metrics: Vec<String>,
    pub(crate) include_all_kinds: bool,
    pub(crate) since: Option<String>,
    pub(crate) totals: bool,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) format: Option<hpc_compose::cli::CsvOutputFormat>,
}

pub(crate) fn jobs_trends(
    context: Option<ResolvedContext>,
    options: JobsTrendsCliOptions,
) -> Result<()> {
    let since_unix = options
        .since
        .as_deref()
        .map(|raw| {
            hpc_compose::job::diagnosis::parse_since_cutoff(
                raw,
                crate::time_util::unix_timestamp_now(),
            )
            .map_err(|err| anyhow::Error::from(crate::exit::UsageError::new(err.to_string())))
        })
        .transpose()?;
    let (records, archive_boundary) = if let Some(root) = options.archive_root.as_deref() {
        let canonical = std::fs::canonicalize(root)
            .with_context(|| format!("failed to canonicalize archive root {}", root.display()))?;
        let records =
            hpc_compose::job::repository::scan_submission_records_from_archive_root(&canonical)?;
        (records, Some(canonical))
    } else {
        let ctx = context
            .as_ref()
            .context("internal error: missing context for local jobs trends")?;
        let records = hpc_compose::job::repository::scan_job_records(&ctx.compose_file.value)?;
        (records, None)
    };
    let report = hpc_compose::job::diagnosis::build_job_trends_report_with_period(
        &records,
        &hpc_compose::job::diagnosis::JobTrendsOptions {
            limit: options.limit,
            metrics: options.metrics,
            include_all_kinds: options.include_all_kinds,
            archive_boundary,
        },
        &hpc_compose::job::diagnosis::JobTrendsPeriodOptions {
            since_unix,
            since_label: options.since,
            include_totals: options.totals,
        },
    );
    match output::resolve_diff_matrix_format(options.format) {
        hpc_compose::cli::CsvOutputFormat::Text => {
            output::print_job_trends_report(&report).context("failed to write jobs trends")?;
        }
        hpc_compose::cli::CsvOutputFormat::Csv => {
            print!("{}", output::job_trends_csv(&report));
        }
        hpc_compose::cli::CsvOutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobTrendsOutput::new(report))
                    .context("failed to serialize jobs trends output")?
            );
        }
        hpc_compose::cli::CsvOutputFormat::Markdown => {
            output::print_job_trends_markdown(&report)
                .context("failed to write jobs trends markdown")?;
        }
    }
    Ok(())
}

#[derive(serde::Deserialize)]
struct RemoteJobsListEnvelope {
    #[serde(default)]
    jobs: Vec<JobInventoryEntry>,
}

pub(crate) const DEFAULT_JOBS_LIST_TEXT_LIMIT: usize = 20;

#[derive(Debug, Default)]
pub(crate) struct JobsListOptions {
    pub(crate) disk_usage: bool,
    pub(crate) lineage: bool,
    pub(crate) with_status: bool,
    pub(crate) archive_root: Option<PathBuf>,
    pub(crate) limit: Option<usize>,
    pub(crate) all: bool,
    pub(crate) active: bool,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn jobs_list_all_profiles(
    settings_file_override: Option<PathBuf>,
    options: JobsListOptions,
    mux_only: bool,
    scheduler_options: &SchedulerOptions,
) -> Result<()> {
    let JobsListOptions {
        disk_usage,
        lineage,
        with_status,
        archive_root: _,
        limit,
        all,
        active,
        format,
    } = options;
    let cwd = env::current_dir().context("failed to determine current working directory")?;
    let mut local_report = scan_job_inventory(&cwd, disk_usage)?;
    let resolved_format = output::resolve_output_format(format);
    let effective_limit = match resolved_format {
        OutputFormat::Text => (!all).then_some(limit.unwrap_or(DEFAULT_JOBS_LIST_TEXT_LIMIT)),
        OutputFormat::Json => (!all).then_some(limit).flatten(),
    };
    let local_total = apply_inventory_filters_and_status(
        &mut local_report,
        with_status,
        active,
        effective_limit,
        false,
        scheduler_options,
    );

    let settings_path =
        settings_file_override.or_else(|| hpc_compose::context::discover_settings_path(&cwd));
    let mut profile_results = Vec::new();
    if let Some(settings_path) = settings_path
        && let Some(settings) = hpc_compose::context::load_settings_if_exists(&settings_path)?
    {
        let abs_settings_path = crate::path_util::absolute_path(&settings_path, &cwd);
        let settings_base = hpc_compose::context::settings_base_dir(&abs_settings_path);
        let env_user = env::var("HPC_COMPOSE_REMOTE_USER").ok();
        let ssh_bin = settings.defaults.binaries.ssh.as_deref().unwrap_or("ssh");
        for (profile_name, profile) in &settings.profiles {
            let Some(raw_host) = profile
                .login_host
                .as_deref()
                .or(settings.defaults.login_host.as_deref())
                .filter(|h| !h.trim().is_empty())
            else {
                continue;
            };
            let login_user = profile
                .login_user
                .as_deref()
                .or(settings.defaults.login_user.as_deref());
            let host = crate::remote::apply_login_user(raw_host, login_user, env_user.as_deref());
            let profile_ssh_bin = profile.binaries.ssh.as_deref().unwrap_or(ssh_bin);
            let ssh_opts = if !profile.ssh_opts.is_empty() {
                profile.ssh_opts.as_slice()
            } else {
                settings.defaults.ssh_opts.as_slice()
            };
            let remote_dir = profile
                .remote_dir
                .as_deref()
                .or(settings.defaults.remote_dir.as_deref());
            let stage = crate::remote::remote_stage_path_with_base(&settings_base, remote_dir);
            let mut remote_args = vec![
                "jobs".to_string(),
                "list".to_string(),
                "--format".to_string(),
                "json".to_string(),
            ];
            if disk_usage {
                remote_args.push("--disk-usage".to_string());
            }
            if with_status {
                remote_args.push("--with-status".to_string());
            }
            if active {
                remote_args.push("--active".to_string());
            }
            if all {
                remote_args.push("--all".to_string());
            } else if let Some(limit) = limit {
                remote_args.push("--limit".to_string());
                remote_args.push(limit.to_string());
            }
            match crate::remote::run_remote_host_command_capture_with_options(
                profile_ssh_bin,
                &host,
                Some(&stage),
                ssh_opts,
                &remote_args,
                mux_only,
            ) {
                crate::remote::RemoteHostCaptureOutcome::Ok(stdout) => {
                    match serde_json::from_str::<RemoteJobsListEnvelope>(&stdout) {
                        Ok(parsed) => {
                            profile_results.push(output::contract::RemoteProfileJobsEntry {
                                profile: profile_name.clone(),
                                login_host: host,
                                status: "ok".to_string(),
                                reason_kind: None,
                                freshness: Some(hpc_compose::job::diagnosis::FreshnessLevel::Live),
                                error: None,
                                jobs: parsed.jobs,
                            });
                        }
                        Err(err) => {
                            profile_results.push(output::contract::RemoteProfileJobsEntry {
                                profile: profile_name.clone(),
                                login_host: host,
                                status: "unreachable".to_string(),
                                reason_kind: Some("parse_error".to_string()),
                                freshness: Some(hpc_compose::job::diagnosis::FreshnessLevel::Stale),
                                error: Some(format!(
                                    "failed to parse remote jobs list JSON: {err}"
                                )),
                                jobs: Vec::new(),
                            });
                        }
                    }
                }
                crate::remote::RemoteHostCaptureOutcome::VersionSkew(msg) => {
                    profile_results.push(output::contract::RemoteProfileJobsEntry {
                        profile: profile_name.clone(),
                        login_host: host,
                        status: "version_skew".to_string(),
                        reason_kind: Some("version_skew".to_string()),
                        freshness: Some(hpc_compose::job::diagnosis::FreshnessLevel::Stale),
                        error: Some(msg),
                        jobs: Vec::new(),
                    });
                }
                crate::remote::RemoteHostCaptureOutcome::Unreachable { detail, reason } => {
                    let freshness = match reason {
                        crate::remote::RemoteUnreachableReason::AuthRequired => {
                            Some(hpc_compose::job::diagnosis::FreshnessLevel::AuthRequired)
                        }
                        _ => Some(hpc_compose::job::diagnosis::FreshnessLevel::Offline),
                    };
                    profile_results.push(output::contract::RemoteProfileJobsEntry {
                        profile: profile_name.clone(),
                        login_host: host,
                        status: "unreachable".to_string(),
                        reason_kind: Some(reason.as_str().to_string()),
                        freshness,
                        error: Some(detail),
                        jobs: Vec::new(),
                    });
                }
            }
        }
    }

    match resolved_format {
        OutputFormat::Text => {
            output::print_job_inventory_scan_with_total(
                &local_report,
                disk_usage,
                lineage,
                local_total,
            )
            .context("failed to write local jobs list output")?;
            for entry in &profile_results {
                println!();
                println!(
                    "Profile '{}' ({}) [{}]:",
                    entry.profile, entry.login_host, entry.status
                );
                if let Some(err) = entry.error.as_deref() {
                    println!("  warning: {err}");
                } else if entry.jobs.is_empty() {
                    println!("  (no tracked jobs)");
                } else {
                    for job in &entry.jobs {
                        println!(
                            "  {}  {}  {}",
                            job.job_id,
                            job.compose_file.display(),
                            job.submitted_at
                        );
                    }
                }
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobListOutput::with_profiles(
                    local_report,
                    profile_results
                ))
                .context("failed to serialize multi-profile jobs list output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn jobs_list_with_options(
    options: JobsListOptions,
    scheduler_options: &SchedulerOptions,
) -> Result<()> {
    let mut report = if let Some(archive_root) = options.archive_root.as_deref() {
        scan_job_inventory_from_archive_root(archive_root, options.disk_usage)?
    } else {
        let cwd = env::current_dir().context("failed to determine current working directory")?;
        scan_job_inventory(&cwd, options.disk_usage)?
    };
    let resolved_format = output::resolve_output_format(options.format);
    let effective_limit = match resolved_format {
        OutputFormat::Text => {
            (!options.all).then_some(options.limit.unwrap_or(DEFAULT_JOBS_LIST_TEXT_LIMIT))
        }
        OutputFormat::Json => (!options.all).then_some(options.limit).flatten(),
    };
    let total_jobs = apply_inventory_filters_and_status(
        &mut report,
        options.with_status,
        options.active,
        effective_limit,
        options.archive_root.is_some(),
        scheduler_options,
    );
    match resolved_format {
        OutputFormat::Text => {
            output::print_job_inventory_scan_with_total(
                &report,
                options.disk_usage,
                options.lineage,
                total_jobs,
            )
            .context("failed to write jobs list output")?;
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::JobListOutput::new(report))
                    .context("failed to serialize jobs list output")?
            );
        }
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn jobs_list(
    disk_usage: bool,
    lineage: bool,
    with_status: bool,
    scheduler_options: &SchedulerOptions,
    format: Option<OutputFormat>,
) -> Result<()> {
    jobs_list_with_options(
        JobsListOptions {
            disk_usage,
            lineage,
            with_status,
            archive_root: None,
            limit: None,
            all: false,
            active: false,
            format,
        },
        scheduler_options,
    )
}
