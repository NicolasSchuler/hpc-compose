//! Dispatch handlers for post-run reporting commands (`jobs`, `diff`,
//! `artifacts`, and `report`).

use super::{
    BinaryOverrides, CsvOutputFormat, GlobalCommandOptions, JobsCommands, ReportsCommand, Result,
    detail_enabled, resolve_command_binaries, resolve_command_context, runtime, usage_error,
};

use crate::cli::{StatsReceiptBackdrop, StatsReceiptLayout};

pub(super) fn run(command: ReportsCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        ReportsCommand::Stats(args) => {
            let args = *args;
            let mut binary_overrides = args.query_bins.into_binary_overrides();
            binary_overrides.sstat = args.sstat_bin;
            let context = resolve_command_context(options, file, binary_overrides, None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::stats(
                    context,
                    runtime::StatsCommandOptions {
                        job_id: args.target.job_id,
                        archive_root: args.target.archive_root,
                        format: args.format,
                        accounting: args.accounting,
                        summary: args.summary,
                        by_phase: args.by_phase,
                        window: args.window,
                        render: runtime::StatsRenderOptions {
                            html_out: args.html,
                            svg_out: args.svg,
                            open: args.open,
                            receipt: args.receipt,
                            receipt_svg_out: args.receipt_svg,
                            receipt_options: crate::report::ReceiptOptions {
                                co2_g_per_kwh: args.co2_g_per_kwh,
                                layout: match args.receipt_layout {
                                    StatsReceiptLayout::Full => crate::report::ReceiptLayout::Full,
                                    StatsReceiptLayout::Summary => {
                                        crate::report::ReceiptLayout::Summary
                                    }
                                },
                                backdrop: match args.receipt_backdrop {
                                    StatsReceiptBackdrop::Tinted => {
                                        crate::report::ReceiptBackdrop::Tinted
                                    }
                                    StatsReceiptBackdrop::Transparent => {
                                        crate::report::ReceiptBackdrop::Transparent
                                    }
                                },
                            },
                            badge_out: args.badge,
                            include_annotations: args.include_annotations,
                            offline: options.offline,
                            details: detail_enabled(options),
                        },
                    },
                )
            }
        }
        ReportsCommand::Diff(args) => {
            let args = *args;
            let context = resolve_command_context(
                options,
                file,
                args.query_bins.into_binary_overrides(),
                None,
            )?;
            let format = args.format.or(args.matrix_format);
            let jobs = normalize_jobs_flag(args.jobs)?;
            if let Some(remote_flag) = args.remote.remote.as_deref() {
                if args.against_spec {
                    let format = pairwise_diff_format(format, true)?;
                    return runtime::remote_diff_against_spec(
                        &context,
                        remote_flag,
                        args.job_id,
                        args.fail_on_change,
                        format,
                        options.quiet,
                    );
                }
                if jobs.is_empty() {
                    let _ = pairwise_diff_format(format, false)?;
                }
                return runtime::remote_followup(
                    &options.invocation,
                    &context,
                    remote_flag,
                    runtime::FollowupAdjustments::default(),
                    options.quiet,
                );
            }
            if !jobs.is_empty() {
                return runtime::diff_matrix(
                    context,
                    runtime::DiffMatrixOptions {
                        jobs,
                        archive_root: args.archive_root,
                        by_phase: args.by_phase,
                        factor: args.factor,
                        html_out: args.html,
                        svg_out: args.svg,
                        open: args.open,
                        format,
                    },
                );
            }
            let format = pairwise_diff_format(format, args.against_spec)?;
            if args.against_spec {
                runtime::diff_against_spec(
                    context,
                    args.job_id,
                    args.archive_root,
                    args.fail_on_change,
                    format,
                )
            } else {
                runtime::diff(
                    context,
                    runtime::DiffOptions {
                        job_id_1: args.job_id_1,
                        job_id_2: args.job_id_2,
                        archive_root: args.archive_root,
                        factor: args.factor,
                        html_out: args.html,
                        svg_out: args.svg,
                        open: args.open,
                        format,
                    },
                )
            }
        }
        ReportsCommand::Jobs { command } => {
            match command.unwrap_or_else(|| JobsCommands::List(Box::default())) {
                JobsCommands::List(args) => {
                    let args = *args;
                    if args.all_profiles && args.remote.remote.is_some() {
                        return usage_error(
                            "jobs list cannot combine --all-profiles with --remote",
                        );
                    }
                    if args.limit == Some(0) {
                        return usage_error("jobs list --limit must be at least 1");
                    }
                    let binary_overrides = args.query_bins.into_binary_overrides();
                    if args.remote.remote.is_some() {
                        let context =
                            resolve_command_context(options, file, binary_overrides, None)?;
                        runtime::maybe_remote_followup(
                            &options.invocation,
                            &context,
                            args.remote.remote.as_deref(),
                            runtime::FollowupAdjustments {
                                mux_only: args.mux_only,
                                ..runtime::FollowupAdjustments::default()
                            },
                            options.quiet,
                        )
                        .expect("remote is Some")
                    } else {
                        let resolved_binaries =
                            resolve_command_binaries(options, binary_overrides)?;
                        let scheduler_options = crate::job::observations::SchedulerOptions {
                            squeue_bin: resolved_binaries.squeue.value,
                            sacct_bin: resolved_binaries.sacct.value,
                        };
                        if args.all_profiles {
                            runtime::jobs_list_all_profiles(
                                options.settings_file.clone(),
                                runtime::JobsListOptions {
                                    disk_usage: args.disk_usage,
                                    lineage: args.lineage,
                                    with_status: args.with_status,
                                    archive_root: None,
                                    limit: args.limit,
                                    all: args.all,
                                    active: args.active,
                                    format: args.format,
                                },
                                args.mux_only,
                                &scheduler_options,
                            )
                        } else {
                            runtime::jobs_list_with_options(
                                runtime::JobsListOptions {
                                    disk_usage: args.disk_usage,
                                    lineage: args.lineage,
                                    with_status: args.with_status,
                                    archive_root: args.archive_root,
                                    limit: args.limit,
                                    all: args.all,
                                    active: args.active,
                                    format: args.format,
                                },
                                &scheduler_options,
                            )
                        }
                    }
                }
                JobsCommands::Export(args) => {
                    let args = *args;
                    let jobs = normalize_jobs_flag(args.jobs)?;
                    let export_options = runtime::JobsExportCliOptions {
                        job_id: args.job_id,
                        jobs,
                        out: args.out,
                        tarball: args.tarball,
                        include_logs: args.include_logs,
                        include_artifacts: args.include_artifacts,
                        include_annotations: args.include_annotations,
                        ro_crate: args.ro_crate,
                        report: args.report,
                        badge: args.badge,
                        sign: args.signing.sign,
                        sign_key: args.signing.sign_key,
                        verify: args.verify,
                        verify_key: args.signing.verify_key,
                        allowed_signers: args.signing.allowed_signers,
                        archive_root: args.archive_root,
                        format: args.format,
                    };
                    match export_options.into_action(args.remote.remote.is_some())? {
                        action @ runtime::JobsExportAction::Verify(_) => {
                            // Best-effort settings lookup so `[defaults.trust]` /
                            // `HPC_COMPOSE_ALLOWED_SIGNERS` applies when CLI flags are omitted.
                            let maybe_ctx = resolve_command_context(
                                options,
                                file,
                                BinaryOverrides::default(),
                                None,
                            )
                            .ok();
                            runtime::jobs_export(maybe_ctx, action)
                        }
                        runtime::JobsExportAction::Export(run) => {
                            let context = if run.archive_root.is_some() {
                                resolve_command_context(
                                    options,
                                    file,
                                    BinaryOverrides::default(),
                                    None,
                                )
                                .ok()
                            } else {
                                Some(resolve_command_context(
                                    options,
                                    file,
                                    BinaryOverrides::default(),
                                    None,
                                )?)
                            };
                            if let Some(ctx) = context.as_ref()
                                && let Some(remote_flag) = args.remote.remote.as_deref()
                            {
                                runtime::remote_jobs_export(ctx, remote_flag, run, options.quiet)
                            } else {
                                runtime::jobs_export(
                                    context,
                                    runtime::JobsExportAction::Export(run),
                                )
                            }
                        }
                    }
                }
                JobsCommands::Trends(args) => {
                    let args = *args;
                    if !(1..=crate::job::diagnosis::MAX_TREND_RUNS).contains(&args.limit) {
                        return usage_error(format!(
                            "jobs trends --limit must be between 1 and {}",
                            crate::job::diagnosis::MAX_TREND_RUNS
                        ));
                    }
                    let context = if args.archive_root.is_some() {
                        None
                    } else {
                        Some(resolve_command_context(
                            options,
                            file,
                            BinaryOverrides::default(),
                            None,
                        )?)
                    };
                    runtime::jobs_trends(
                        context,
                        runtime::JobsTrendsCliOptions {
                            limit: args.limit,
                            metrics: args.metrics,
                            include_all_kinds: args.all_kinds,
                            since: args.since,
                            totals: args.totals,
                            archive_root: args.archive_root,
                            format: args.format,
                        },
                    )
                }
            }
        }
    }
}

/// Normalizes comma-delimited `--jobs` lists: trims whitespace and trailing
/// empty segments (matching BSD `seq -s,` output like `201,204,`), while
/// rejecting empty lists such as `--jobs ","` or interior empties like
/// `--jobs "201,,204"` as a usage error (exit code 2).
pub(super) fn normalize_jobs_flag(mut jobs: Vec<String>) -> Result<Vec<String>> {
    if jobs.is_empty() {
        return Ok(jobs);
    }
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
        return usage_error("--jobs: empty job id after ','");
    }
    Ok(jobs)
}

/// Pairwise and `--against-spec` comparisons render text, JSON, or Markdown;
/// CSV is specific to the N-way `--jobs` matrix.
pub(super) fn pairwise_diff_format(
    format: Option<CsvOutputFormat>,
    against_spec: bool,
) -> Result<Option<runtime::DiffOutputFormat>> {
    match format {
        None => Ok(None),
        Some(CsvOutputFormat::Text) => Ok(Some(runtime::DiffOutputFormat::Text)),
        Some(CsvOutputFormat::Json) => Ok(Some(runtime::DiffOutputFormat::Json)),
        Some(CsvOutputFormat::Markdown) => Ok(Some(runtime::DiffOutputFormat::Markdown)),
        Some(CsvOutputFormat::Csv) => {
            let mode = if against_spec {
                "diff --against-spec"
            } else {
                "pairwise diff"
            };
            usage_error(format!(
                "{mode} does not support --format csv; use text, json, or markdown, or compare runs as a matrix with --jobs A,B[,C...] --format csv"
            ))
        }
    }
}
