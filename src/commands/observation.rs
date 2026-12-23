use super::{
    BinaryOverrides, GlobalCommandOptions, ObservationCommand, OutputFormat, PathBuf,
    ResolvedContext, Result, WatchMode, detail_enabled, has_long_flag, resolve_command_context,
    resolve_ctx, runtime, usage_error,
};

pub(super) fn run(command: ObservationCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        ObservationCommand::Status {
            for_spec_diff,
            job_id,
            archive_root,
            remote,
            format,
            array,
            verify,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            if for_spec_diff {
                if format != Some(OutputFormat::Json) {
                    return usage_error("--for-spec-diff requires --format json");
                }
                return runtime::print_comparison_input(&context, job_id.as_deref());
            }
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::status_with_offline(
                    context,
                    job_id,
                    archive_root,
                    format,
                    array,
                    verify,
                    options.quiet,
                    options.offline,
                    detail_enabled(options),
                )
            }
        }
        ObservationCommand::Events {
            job_id,
            archive_root,
            since,
            service,
            kind,
            attempt,
            limit,
            remote,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::events(
                    context,
                    job_id,
                    archive_root,
                    since,
                    service,
                    kind,
                    attempt,
                    limit,
                    format,
                    options.verbose > 0,
                )
            }
        }
        ObservationCommand::Logs {
            job_id,
            archive_root,
            service_name,
            service,
            follow,
            grep,
            since,
            lines,
            tmux,
            session,
            no_attach,
            tmux_bin,
            remote,
        } => {
            let service = merge_logs_service(service_name, service)?;
            let context = resolve_logs_context(options, file)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::logs(
                    context,
                    job_id,
                    archive_root,
                    service,
                    follow,
                    lines,
                    grep,
                    since,
                    tmux.then_some(runtime::LogsTmuxOptions {
                        session,
                        no_attach,
                        tmux_bin,
                        quiet: options.quiet,
                    }),
                )
            }
        }
        ObservationCommand::Ps {
            job_id,
            archive_root,
            remote,
            format,
            squeue_bin,
            sacct_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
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
                runtime::ps(
                    context,
                    job_id,
                    archive_root,
                    format,
                    detail_enabled(options),
                )
            }
        }
        ObservationCommand::Watch {
            job_id,
            archive_root,
            service,
            lines,
            remote,
            squeue_bin,
            sacct_bin,
            watch_mode,
            hold_on_exit,
            readonly,
            glyphs,
            replay,
            export_cast,
            cast_speed,
            cast_cols,
            cast_rows,
            notify,
            no_receipt,
            hint_remote,
            hint_file,
            hint_profile,
        } => {
            let remote_tui = remote.remote.is_some() && watch_mode == WatchMode::Tui;
            if remote_tui {
                use std::io::IsTerminal as _;
                let interactive_tty = (std::io::stdin().is_terminal()
                    && std::io::stdout().is_terminal())
                    || std::env::var_os("HPC_COMPOSE_FORCE_WATCH_UI")
                        .is_some_and(|value| value != "0");
                if !interactive_tty {
                    return usage_error(
                        "watch --remote --watch-mode tui requires an interactive terminal (stdin and stdout must be a TTY); drop --watch-mode or pass --watch-mode line",
                    );
                }
            }
            let context = resolve_ctx(
                options,
                file,
                &[("--squeue-bin", &squeue_bin), ("--sacct-bin", &sacct_bin)],
            )?;
            let resolved_notify = hpc_compose::cli::TerminalNotificationMode::resolve(notify);
            let notify_mode = resolved_notify.is_enabled().then_some(resolved_notify);
            let local_files = context
                .effective_compose_files()
                .iter()
                .map(|path| {
                    std::env::current_dir()
                        .ok()
                        .and_then(|cwd| {
                            path.strip_prefix(&cwd)
                                .ok()
                                .map(std::path::Path::to_path_buf)
                        })
                        .unwrap_or_else(|| path.clone())
                        .display()
                        .to_string()
                })
                .collect::<Vec<_>>();
            let (explicit_glyphs, explicit_color) = explicit_watch_tui_flags(options);
            let watch_remote = runtime::WatchRemoteForwarding {
                remote_hint: remote
                    .remote
                    .as_deref()
                    .filter(|v| !v.is_empty())
                    .map(ToOwned::to_owned),
                local_files,
                profile: context.selected_profile.clone(),
                local_unicode: crate::term::StyleContext::stdout().unicode(),
                explicit_glyphs,
                forward_no_color: std::env::var_os("NO_COLOR").is_some(),
                explicit_color,
            };
            let watch_adjust = runtime::FollowupAdjustments {
                force_line_watch: !remote_tui,
                tty: remote_tui,
                notify_mode,
                watch_tui: Some(watch_remote),
                ..runtime::FollowupAdjustments::default()
            };
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                remote.remote.as_deref(),
                watch_adjust,
                options.quiet,
            ) {
                return result;
            }
            runtime::watch(
                context,
                job_id,
                service,
                lines,
                watch_mode,
                hold_on_exit,
                runtime::WatchCommandOptions {
                    archive_root,
                    readonly,
                    glyphs,
                    replay,
                    export_cast,
                    cast: crate::watch_ui::CastExportOptions {
                        speed: cast_speed,
                        cols: cast_cols,
                        rows: cast_rows,
                    },
                    notify: hpc_compose::cli::TerminalNotificationMode::resolve(notify),
                    receipt: runtime::EndOfRunReceipt::from_flags(options.quiet, no_receipt),
                    hint_remote,
                    hint_files: hint_file,
                    hint_profile,
                },
            )
        }
        ObservationCommand::Prompt {
            format,
            source,
            bar_state_dir,
            show_completed,
            ascii,
            max_age_seconds,
        } => runtime::prompt::prompt(runtime::prompt::PromptOptions {
            compose_file: (!options.file_from_env)
                .then(|| file.into_iter().next())
                .flatten(),
            format,
            source,
            bar_state_dir,
            show_completed,
            ascii,
            max_age_seconds,
        }),
        ObservationCommand::Debug {
            job_id,
            archive_root,
            service,
            lines,
            preflight,
            remote,
            format,
            squeue_bin,
            sacct_bin,
            enroot_bin,
            sbatch_bin,
            srun_bin,
            scontrol_bin,
            apptainer_bin,
            singularity_bin,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--apptainer-bin", &apptainer_bin),
                    ("--singularity-bin", &singularity_bin),
                ],
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                return result;
            }
            let asked_for_logs = service.is_some() || has_long_flag(options, "--lines");
            let detailed = detail_enabled(options);
            runtime::debug(
                context,
                job_id,
                archive_root,
                service,
                lines,
                preflight,
                format,
                options.quiet,
                detailed,
                asked_for_logs || detailed,
            )
        }
        ObservationCommand::MetricsProbe {
            duration_seconds,
            format,
            compare_nvidia_smi,
        } => runtime::metrics_probe(duration_seconds, format, compare_nvidia_smi),
    }
}

/// `logs` accepts the service positionally (`logs app`) or as `--service app`.
pub(super) fn merge_logs_service(
    positional: Option<String>,
    flag: Option<String>,
) -> Result<Option<String>> {
    match (positional, flag) {
        (Some(positional), Some(flag)) if positional != flag => usage_error(format!(
            "logs got two different services: '{positional}' (positional) and '{flag}' (--service); pass only one"
        )),
        (positional, flag) => Ok(positional.or(flag)),
    }
}

/// Resolves the `logs` context. `-f` names the compose file here, unlike
/// `tail -f`, so a `-f <value>` that is not a file (missing, or a directory
/// such as a service's output folder) gets a hint pointing at `--follow`.
fn resolve_logs_context(
    options: &GlobalCommandOptions,
    files: Vec<PathBuf>,
) -> Result<ResolvedContext> {
    let missing_flag_value = if files.len() == 1 && !options.file_from_env && !files[0].is_file() {
        Some(files[0].clone())
    } else {
        None
    };
    let context = resolve_command_context(options, files, BinaryOverrides::default(), None)?;
    if let Some(path) = missing_flag_value
        && !context.compose_file.value.is_file()
    {
        return usage_error(format!(
            "compose file '{}' does not exist or is not a file. In hpc-compose, -f selects the compose file; use --follow to stream logs (for example: hpc-compose logs {} --follow)",
            path.display(),
            path.display()
        ));
    }
    Ok(context)
}

fn explicit_watch_tui_flags(options: &GlobalCommandOptions) -> (bool, bool) {
    (
        has_long_flag(options, "--glyphs"),
        has_long_flag(options, "--color"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    fn options_from(raw: &[&str]) -> GlobalCommandOptions {
        let os: Vec<OsString> = raw.iter().map(OsString::from).collect();
        let invocation = crate::cli::Invocation::capture(&os, &mut Vec::new());
        GlobalCommandOptions {
            invocation,
            ..GlobalCommandOptions::default()
        }
    }

    #[test]
    fn explicit_watch_tui_flags_reads_from_invocation_not_process_argv() {
        assert_eq!(
            explicit_watch_tui_flags(&options_from(&[
                "hpc-compose",
                "watch",
                "--remote",
                "--watch-mode",
                "tui",
            ])),
            (false, false)
        );
        assert_eq!(
            explicit_watch_tui_flags(&options_from(&[
                "hpc-compose",
                "--color=never",
                "watch",
                "--remote",
                "--glyphs",
                "ascii",
            ])),
            (true, true)
        );
        assert_eq!(
            explicit_watch_tui_flags(&options_from(&["hpc-compose", "watch", "--glyphs=utf8",])),
            (true, false)
        );
        assert_eq!(
            explicit_watch_tui_flags(&options_from(&[
                "hpc-compose",
                "--color",
                "always",
                "watch",
            ])),
            (false, true)
        );
    }
}
