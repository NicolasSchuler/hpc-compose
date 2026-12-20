use super::{
    BinaryOverrides, CsvOutputFormat, GlobalCommandOptions, JobsCommands, OutputFormat,
    ReportsCommand, Result, resolve_binary_overrides, resolve_command_binaries,
    resolve_command_context, resolve_ctx, runtime, usage_error,
};

use hpc_compose::cli::{StatsReceiptBackdrop, StatsReceiptLayout};

pub(super) fn run(command: ReportsCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        ReportsCommand::Stats {
            job_id,
            archive_root,
            remote,
            format,
            accounting,
            summary,
            by_phase,
            window,
            html,
            svg,
            open,
            receipt,
            receipt_svg,
            receipt_layout,
            receipt_backdrop,
            co2_g_per_kwh,
            badge,
            include_annotations,
            sstat_bin,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--sstat-bin", &sstat_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                ],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::stats(
                    context,
                    job_id,
                    archive_root,
                    format,
                    accounting,
                    summary,
                    by_phase,
                    window,
                    runtime::StatsRenderOptions {
                        html_out: html,
                        svg_out: svg,
                        open,
                        receipt,
                        receipt_svg_out: receipt_svg,
                        receipt_options: crate::report::ReceiptOptions {
                            co2_g_per_kwh,
                            layout: match receipt_layout {
                                StatsReceiptLayout::Full => crate::report::ReceiptLayout::Full,
                                StatsReceiptLayout::Summary => {
                                    crate::report::ReceiptLayout::Summary
                                }
                            },
                            backdrop: match receipt_backdrop {
                                StatsReceiptBackdrop::Tinted => {
                                    crate::report::ReceiptBackdrop::Tinted
                                }
                                StatsReceiptBackdrop::Transparent => {
                                    crate::report::ReceiptBackdrop::Transparent
                                }
                            },
                        },
                        badge_out: badge,
                        include_annotations,
                    },
                )
            }
        }
        ReportsCommand::Diff {
            job_id_1,
            job_id_2,
            jobs,
            by_phase,
            factor,
            html,
            svg,
            open,
            against_spec,
            job_id,
            archive_root,
            remote,
            fail_on_change,
            format,
            matrix_format,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            let format = format.or(matrix_format);
            if let Some(remote_flag) = remote.remote.as_deref() {
                if against_spec {
                    let format = pairwise_diff_format(format, true)?;
                    return runtime::remote_diff_against_spec(
                        &context,
                        remote_flag,
                        job_id,
                        fail_on_change,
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
                    jobs,
                    archive_root,
                    by_phase,
                    factor,
                    html,
                    svg,
                    open,
                    format,
                );
            }
            let format = pairwise_diff_format(format, against_spec)?;
            if against_spec {
                runtime::diff_against_spec(context, job_id, archive_root, fail_on_change, format)
            } else {
                runtime::diff(
                    context,
                    job_id_1,
                    job_id_2,
                    archive_root,
                    factor,
                    html,
                    svg,
                    open,
                    format,
                )
            }
        }
        ReportsCommand::Jobs { command } => match command.unwrap_or(JobsCommands::List {
            disk_usage: false,
            lineage: false,
            all_profiles: false,
            with_status: false,
            mux_only: false,
            remote: hpc_compose::cli::RemoteArgs::default(),
            format: None,
            squeue_bin: "squeue".to_string(),
            sacct_bin: "sacct".to_string(),
        }) {
            JobsCommands::List {
                disk_usage,
                lineage,
                all_profiles,
                with_status,
                mux_only,
                remote,
                format,
                squeue_bin,
                sacct_bin,
            } => {
                if all_profiles && remote.remote.is_some() {
                    return usage_error("jobs list cannot combine --all-profiles with --remote");
                }
                let binary_overrides = resolve_binary_overrides(
                    options,
                    &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
                );
                if remote.remote.is_some() {
                    let context = resolve_command_context(options, file, binary_overrides, None)?;
                    runtime::maybe_remote_followup(
                        &options.invocation,
                        &context,
                        remote.remote.as_deref(),
                        runtime::FollowupAdjustments {
                            mux_only,
                            ..runtime::FollowupAdjustments::default()
                        },
                        options.quiet,
                    )
                    .expect("remote is Some")
                } else {
                    let resolved_binaries = resolve_command_binaries(options, binary_overrides)?;
                    let scheduler_options = hpc_compose::job::observations::SchedulerOptions {
                        squeue_bin: resolved_binaries.squeue.value,
                        sacct_bin: resolved_binaries.sacct.value,
                    };
                    if all_profiles {
                        runtime::jobs_list_all_profiles(
                            options.settings_file.clone(),
                            disk_usage,
                            lineage,
                            with_status,
                            mux_only,
                            &scheduler_options,
                            format,
                        )
                    } else {
                        runtime::jobs_list(
                            disk_usage,
                            lineage,
                            with_status,
                            &scheduler_options,
                            format,
                        )
                    }
                }
            }
            JobsCommands::Export {
                job_id,
                jobs,
                out,
                tarball,
                include_logs,
                include_artifacts,
                include_annotations,
                ro_crate,
                report,
                badge,
                sign,
                sign_key,
                verify,
                verify_key,
                allowed_signers,
                archive_root,
                remote,
                format,
            } => {
                if verify.is_some() {
                    if remote.remote.is_some() {
                        return usage_error(
                            "jobs export --verify cannot be combined with --remote",
                        );
                    }
                    // Best-effort settings lookup so `[defaults.trust]` /
                    // `HPC_COMPOSE_ALLOWED_SIGNERS` applies when CLI flags are omitted.
                    let maybe_ctx =
                        resolve_command_context(options, file, BinaryOverrides::default(), None)
                            .ok();
                    return runtime::jobs_export(
                        maybe_ctx,
                        runtime::JobsExportCliOptions {
                            job_id,
                            jobs,
                            out,
                            tarball,
                            include_logs,
                            include_artifacts,
                            include_annotations,
                            ro_crate,
                            report,
                            badge,
                            sign,
                            sign_key,
                            verify,
                            verify_key,
                            allowed_signers,
                            archive_root,
                            format,
                        },
                    );
                }
                if archive_root.is_some() && remote.remote.is_some() {
                    return usage_error(
                        "jobs export --archive-root cannot be combined with --remote",
                    );
                }
                let context = if archive_root.is_some() {
                    resolve_command_context(options, file, BinaryOverrides::default(), None).ok()
                } else {
                    Some(resolve_command_context(
                        options,
                        file,
                        BinaryOverrides::default(),
                        None,
                    )?)
                };
                if let Some(ctx) = context.as_ref()
                    && let Some(remote_flag) = remote.remote.as_deref()
                {
                    runtime::remote_jobs_export(
                        ctx,
                        remote_flag,
                        runtime::JobsExportCliOptions {
                            job_id,
                            jobs,
                            out,
                            tarball,
                            include_logs,
                            include_artifacts,
                            include_annotations,
                            ro_crate,
                            report,
                            badge,
                            sign,
                            sign_key,
                            verify,
                            verify_key,
                            allowed_signers,
                            archive_root,
                            format,
                        },
                        options.quiet,
                    )
                } else {
                    runtime::jobs_export(
                        context,
                        runtime::JobsExportCliOptions {
                            job_id,
                            jobs,
                            out,
                            tarball,
                            include_logs,
                            include_artifacts,
                            include_annotations,
                            ro_crate,
                            report,
                            badge,
                            sign,
                            sign_key,
                            verify,
                            verify_key,
                            allowed_signers,
                            archive_root,
                            format,
                        },
                    )
                }
            }
            JobsCommands::Trends {
                limit,
                metrics,
                all_kinds,
                archive_root,
                format,
            } => {
                if !(1..=hpc_compose::job::diagnosis::MAX_TREND_RUNS).contains(&limit) {
                    return usage_error(format!(
                        "jobs trends --limit must be between 1 and {}",
                        hpc_compose::job::diagnosis::MAX_TREND_RUNS
                    ));
                }
                let context = if archive_root.is_some() {
                    None
                } else {
                    Some(resolve_command_context(
                        options,
                        file,
                        BinaryOverrides::default(),
                        None,
                    )?)
                };
                runtime::jobs_trends(context, limit, metrics, all_kinds, archive_root, format)
            }
        },
    }
}

/// Pairwise and `--against-spec` comparisons render text or JSON only; CSV is
/// specific to the N-way `--jobs` matrix.
pub(super) fn pairwise_diff_format(
    format: Option<CsvOutputFormat>,
    against_spec: bool,
) -> Result<Option<OutputFormat>> {
    match format {
        None => Ok(None),
        Some(CsvOutputFormat::Text) => Ok(Some(OutputFormat::Text)),
        Some(CsvOutputFormat::Json) => Ok(Some(OutputFormat::Json)),
        Some(CsvOutputFormat::Csv) => {
            let mode = if against_spec {
                "diff --against-spec"
            } else {
                "pairwise diff"
            };
            usage_error(format!(
                "{mode} does not support --format csv; use text or json, or compare runs as a matrix with --jobs A,B[,C...] --format csv"
            ))
        }
    }
}
