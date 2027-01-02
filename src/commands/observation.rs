//! Dispatch handlers for live observation commands (`status`, `ps`, `logs`,
//! `events`, `watch`, `debug`, and `stats`).

use super::{
    BinaryOverrides, GlobalCommandOptions, ObservationCommand, OutputFormat, PathBuf,
    ResolvedContext, Result, WatchMode, detail_enabled, has_long_flag, resolve_command_context,
    runtime, usage_error,
};

pub(super) fn run(command: ObservationCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        ObservationCommand::Status(args) => {
            let args = *args;
            let context = resolve_command_context(
                options,
                file,
                args.query_bins.into_binary_overrides(),
                None,
            )?;
            if args.for_spec_diff {
                if args.format != Some(OutputFormat::Json) {
                    return usage_error("--for-spec-diff requires --format json");
                }
                return runtime::print_comparison_input(&context, args.target.job_id.as_deref());
            }
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::status_with_offline(
                    context,
                    runtime::StatusOptions {
                        job_id: args.target.job_id,
                        archive_root: args.target.archive_root,
                        format: args.format,
                        array: args.array,
                        verify: args.verify,
                        quiet: options.quiet,
                        offline: options.offline,
                        details: detail_enabled(options),
                    },
                )
            }
        }
        ObservationCommand::Events(args) => {
            let args = *args;
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::events(
                    context,
                    runtime::EventsOptions {
                        job_id: args.target.job_id,
                        archive_root: args.target.archive_root,
                        since: args.since,
                        service: args.service,
                        kind: args.kind,
                        attempt: args.attempt,
                        limit: args.limit,
                        format: args.format,
                        verbose: options.verbose > 0,
                    },
                )
            }
        }
        ObservationCommand::Logs(args) => {
            let args = *args;
            let service = merge_logs_service(args.service_name, args.service)?;
            let context = resolve_logs_context(options, file)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::logs(
                    context,
                    runtime::LogsOptions {
                        job_id: args.target.job_id,
                        archive_root: args.target.archive_root,
                        service,
                        follow: args.follow,
                        lines: args.lines,
                        grep: args.grep,
                        since: args.since,
                        tmux: args.tmux.then_some(runtime::LogsTmuxOptions {
                            session: args.session,
                            no_attach: args.no_attach,
                            tmux_bin: args.tmux_bin,
                            quiet: options.quiet,
                        }),
                    },
                )
            }
        }
        ObservationCommand::Ps(args) => {
            let args = *args;
            let context = resolve_command_context(
                options,
                file,
                args.query_bins.into_binary_overrides(),
                None,
            )?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                result
            } else {
                runtime::ps(
                    context,
                    args.target.job_id,
                    args.target.archive_root,
                    args.format,
                    detail_enabled(options),
                )
            }
        }
        ObservationCommand::Watch(args) => {
            let args = *args;
            let remote_tui = args.remote.remote.is_some() && args.watch_mode == WatchMode::Tui;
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
            let context = resolve_command_context(
                options,
                file,
                args.query_bins.into_binary_overrides(),
                None,
            )?;
            let resolved_notify = crate::cli::TerminalNotificationMode::resolve(args.notify);
            let notify_mode = resolved_notify.is_enabled().then_some(resolved_notify);
            let cwd = std::env::current_dir().ok();
            let local_files = context
                .effective_compose_files()
                .iter()
                .map(|path| match cwd.as_deref() {
                    Some(cwd) => crate::path_util::relative_display_path(path, cwd),
                    None => path.display().to_string(),
                })
                .collect::<Vec<_>>();
            let (explicit_glyphs, explicit_color) = explicit_watch_tui_flags(options);
            let watch_remote = runtime::WatchRemoteForwarding {
                remote_hint: args
                    .remote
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
                args.remote.remote.as_deref(),
                watch_adjust,
                options.quiet,
            ) {
                return result;
            }
            runtime::watch(
                context,
                args.target.job_id,
                args.service,
                args.lines,
                args.watch_mode,
                args.hold_on_exit,
                runtime::WatchCommandOptions {
                    archive_root: args.target.archive_root,
                    readonly: args.readonly,
                    glyphs: args.glyphs,
                    replay: args.replay,
                    export_cast: args.export_cast,
                    cast: crate::watch_ui::CastExportOptions {
                        speed: args.cast_speed,
                        cols: args.cast_cols,
                        rows: args.cast_rows,
                    },
                    notify: crate::cli::TerminalNotificationMode::resolve(args.notify),
                    receipt: runtime::EndOfRunReceipt::from_flags(options.quiet, args.no_receipt),
                    hint_remote: args.hint_remote,
                    hint_files: args.hint_file,
                    hint_profile: args.hint_profile,
                },
            )
        }
        ObservationCommand::Prompt(args) => {
            let args = *args;
            runtime::prompt::prompt(runtime::prompt::PromptOptions {
                compose_file: (!options.file_from_env)
                    .then(|| file.into_iter().next())
                    .flatten(),
                format: args.format,
                source: args.source,
                bar_state_dir: args.bar_state_dir,
                show_completed: args.show_completed,
                ascii: args.ascii,
                max_age_seconds: args.max_age_seconds,
            })
        }
        ObservationCommand::Debug(args) => {
            let args = *args;
            let mut binary_overrides = args.query_bins.into_binary_overrides();
            args.container_bins.apply_overrides(&mut binary_overrides);
            args.submit_bins.apply_overrides(&mut binary_overrides);
            binary_overrides.scontrol = args.scontrol_bin;
            let context = resolve_command_context(options, file, binary_overrides, None)?;
            if let Some(result) = runtime::maybe_remote_followup(
                &options.invocation,
                &context,
                args.remote.remote.as_deref(),
                runtime::FollowupAdjustments::default(),
                options.quiet,
            ) {
                return result;
            }
            let asked_for_logs = args.service.is_some() || has_long_flag(options, "--lines");
            let detailed = detail_enabled(options);
            runtime::debug(
                context,
                runtime::DebugOptions {
                    job_id: args.target.job_id,
                    archive_root: args.target.archive_root,
                    service: args.service,
                    lines: args.lines,
                    run_preflight_again: args.preflight,
                    format: args.format,
                    quiet: options.quiet,
                    verbose: detailed,
                    full: asked_for_logs || detailed,
                },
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
