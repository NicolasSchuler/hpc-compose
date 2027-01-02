use super::{
    GlobalCommandOptions, Result, SubmissionCommand, explicit_file_flag,
    explicit_huggingface_cli_bin, parse_queue_warn_after_duration, parse_timeout_flag,
    resolve_binary_overrides, resolve_command_context, resolve_ctx, runtime, usage_error,
};

pub(super) fn run(command: SubmissionCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        SubmissionCommand::Up {
            launch,
            prepare_verbose,
            script_out,
            wrap,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
            local,
            allow_resume_changes,
            resume_diff_only,
            dry_run,
            detach,
            watch_queue,
            queue_warn_after,
            watch_mode,
            hold_on_exit,
            notify,
            no_receipt,
            format,
            print_endpoints,
            metrics_interval,
            no_metrics,
            parent_job,
            relation,
            yes,
            remote,
            remote_install,
        } => {
            if format.is_some() && !detach && !dry_run {
                return usage_error("up --format requires --detach or --dry-run");
            }
            if watch_queue && detach {
                return usage_error("up --watch-queue cannot be combined with --detach");
            }
            if watch_queue && dry_run {
                return usage_error("up --watch-queue cannot be combined with --dry-run");
            }
            if watch_queue && local {
                return usage_error("up --watch-queue cannot be combined with --local");
            }
            if queue_warn_after.is_some() && !watch_queue {
                return usage_error("up --queue-warn-after requires --watch-queue");
            }
            // `--prepare-verbose` is sugar for HPC_COMPOSE_PREPARE_VERBOSE; honor a
            // locally-set env too so either form works, threading it explicitly
            // into `PrepareFlags` and forwarding it over `--remote` (the local env
            // does not cross SSH).
            let prepare_verbose =
                prepare_verbose || hpc_compose::prepare::prepare_verbose_enabled();
            let metrics_overrides = runtime::MetricsOverrides {
                disable: no_metrics,
                interval_seconds: metrics_interval,
            };
            metrics_overrides.validate()?;
            let queue_warn_after_seconds = if watch_queue {
                parse_queue_warn_after_duration(queue_warn_after.as_deref().unwrap_or("10m"))?
            } else {
                None
            };
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            // Thin laptop -> login-node delegation: rsync the project to the
            // login node and run `up` there over SSH. Resolved after context so
            // login_host and the compose path are available; bypasses the local
            // Slurm path entirely (so it works from macOS, which is otherwise
            // authoring-only).
            if let Some(remote_target) = remote {
                if local {
                    return usage_error(
                        "up --remote cannot be combined with --local: --local launches on this host, \
                         --remote delegates submission to the login node",
                    );
                }
                if watch_queue {
                    return usage_error("up --remote cannot be combined with --watch-queue");
                }
                if script_out.is_some() && !dry_run {
                    return usage_error(
                        "up --remote cannot be combined with --script-out: the rendered script is produced in the remote staged project",
                    );
                }
                if dry_run {
                    return runtime::up(
                        context,
                        script_out,
                        runtime::PrepareFlags {
                            keep_failed_prep: launch.keep_failed_prep,
                            skip_prepare: launch.skip_prepare,
                            force_rebuild: launch.force_rebuild,
                            no_preflight: launch.no_preflight,
                            verbose: prepare_verbose,
                        },
                        runtime::UpOptions {
                            local: false,
                            allow_resume_changes,
                            resume_diff_only,
                            dry_run,
                            detach,
                            watch_queue,
                            print_endpoints,
                            quiet: options.quiet,
                            yes,
                            watch: runtime::WatchOptions {
                                mode: watch_mode,
                                hold_on_exit,
                                queue_warn_after_seconds,
                                notify: hpc_compose::cli::TerminalNotificationMode::Off,
                                no_receipt,
                            },
                            parent_job: parent_job.clone(),
                            relation: relation.into_relation(),
                            wrap: wrap.clone(),
                        },
                        format,
                        metrics_overrides,
                    );
                }
                return runtime::remote_up(
                    &context,
                    &remote_target,
                    local,
                    runtime::RemoteUpOptions {
                        keep_failed_prep: launch.keep_failed_prep,
                        skip_prepare: launch.skip_prepare,
                        force_rebuild: launch.force_rebuild,
                        no_preflight: launch.no_preflight,
                        allow_resume_changes,
                        resume_diff_only,
                        dry_run,
                        detach,
                        format,
                        print_endpoints,
                        metrics_overrides,
                        watch_mode,
                        hold_on_exit,
                        notify: if detach || dry_run {
                            None
                        } else {
                            let resolved =
                                hpc_compose::cli::TerminalNotificationMode::resolve(notify);
                            notify.or_else(|| resolved.is_enabled().then_some(resolved))
                        },
                        no_receipt,
                        quiet: options.quiet,
                        install_mode: remote_install,
                        prepare_verbose,
                        yes,
                        parent_job,
                        relation,
                        wrap,
                    },
                );
            }
            runtime::up(
                context,
                script_out,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                    verbose: prepare_verbose,
                },
                runtime::UpOptions {
                    local,
                    allow_resume_changes,
                    resume_diff_only,
                    dry_run,
                    detach,
                    watch_queue,
                    print_endpoints,
                    quiet: options.quiet,
                    yes,
                    watch: runtime::WatchOptions {
                        mode: watch_mode,
                        hold_on_exit,
                        queue_warn_after_seconds,
                        notify: hpc_compose::cli::TerminalNotificationMode::resolve(notify),
                        no_receipt,
                    },
                    parent_job,
                    relation: relation.into_relation(),
                    wrap,
                },
                format,
                metrics_overrides,
            )
        }
        SubmissionCommand::Test {
            launch,
            local,
            submit,
            dev_cluster,
            preemption,
            time,
            wrap,
            timeout,
            preemption_grace,
            script_out,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
            scontrol_bin,
            scancel_bin,
            format,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--scancel-bin", &scancel_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            runtime::smoke_test(
                context,
                local,
                submit,
                dev_cluster,
                preemption,
                time,
                timeout,
                preemption_grace,
                script_out,
                wrap,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                    verbose: false,
                },
                format,
                options.quiet,
            )
        }
        SubmissionCommand::Dev {
            launch,
            watch_paths,
            debounce_ms,
            keep_running,
            script_out,
            tui,
        } => {
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            runtime::dev(
                context,
                watch_paths,
                debounce_ms,
                keep_running,
                script_out,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                    verbose: false,
                },
                options.quiet,
                tui,
            )
        }
        SubmissionCommand::Alloc {
            launch,
            mut command,
            salloc_bin,
            srun_bin,
            scontrol_bin,
        } => {
            if command.first().is_some_and(|arg| arg == "--") {
                command.remove(0);
            }
            let context = resolve_ctx(
                options,
                file,
                &[
                    ("--salloc-bin", &salloc_bin),
                    ("--srun-bin", &srun_bin),
                    ("--scontrol-bin", &scontrol_bin),
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                ],
            )?;
            runtime::alloc(
                context,
                command,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                    verbose: false,
                },
                options.quiet,
            )
        }
        SubmissionCommand::Run {
            launch,
            args,
            wrap,
            image,
            resources,
            time,
            mem,
            cpus_per_task,
            gpus,
            partition,
            env,
            dataset,
            output,
            local,
            script_out,
            watch_mode,
            hold_on_exit,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
        } => {
            let watch = runtime::RunWatchOptions::resolve(watch_mode, hold_on_exit);
            let binary_overrides = resolve_binary_overrides(
                options,
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                ],
            );
            let huggingface_cli_bin = explicit_huggingface_cli_bin(
                options,
                &[("--huggingface-cli-bin", &launch.huggingface_cli_bin)],
            );
            if let Some(image) = image {
                if explicit_file_flag(options) {
                    return usage_error(
                        "run --image cannot be combined with -f/--file or service mode",
                    );
                }
                ensure_run_image_mode_uses_separator(options)?;
                let context = resolve_command_context(
                    options,
                    Vec::new(),
                    binary_overrides,
                    huggingface_cli_bin.clone(),
                )?;
                runtime::run_ephemeral(
                    context,
                    image,
                    args,
                    wrap,
                    runtime::ResourceCliOptions {
                        resources,
                        time,
                        mem,
                        cpus_per_task,
                        gpus,
                        partition,
                        env,
                    },
                    dataset,
                    output,
                    script_out,
                    runtime::PrepareFlags {
                        keep_failed_prep: launch.keep_failed_prep,
                        skip_prepare: launch.skip_prepare,
                        force_rebuild: launch.force_rebuild,
                        no_preflight: launch.no_preflight,
                        verbose: false,
                    },
                    local,
                    watch,
                    options.quiet,
                )
            } else {
                if resources.is_some()
                    || time.is_some()
                    || mem.is_some()
                    || cpus_per_task.is_some()
                    || gpus.is_some()
                    || partition.is_some()
                    || !env.is_empty()
                    || dataset.is_some()
                    || output.is_some()
                    || local
                {
                    return usage_error(
                        "run resource flags, --env, --dataset, --output, and --local require --image; service mode uses the compose spec",
                    );
                }
                let (service, cmd) = split_run_service_args(args)?;
                let context =
                    resolve_command_context(options, file, binary_overrides, huggingface_cli_bin)?;
                runtime::run_service(
                    context,
                    service,
                    cmd,
                    wrap,
                    script_out,
                    runtime::PrepareFlags {
                        keep_failed_prep: launch.keep_failed_prep,
                        skip_prepare: launch.skip_prepare,
                        force_rebuild: launch.force_rebuild,
                        no_preflight: launch.no_preflight,
                        verbose: false,
                    },
                    watch,
                    options.quiet,
                )
            }
        }
        SubmissionCommand::Notebook {
            command,
            kind,
            backend,
            image,
            port,
            token,
            volumes,
            working_dir,
            tunnel_name,
            timeout,
            follow,
            dry_run,
            args,
            launch,
            resources,
            time,
            mem,
            cpus_per_task,
            gpus,
            partition,
            env,
            local,
            script_out,
            sbatch_bin,
            srun_bin,
            squeue_bin,
            sacct_bin,
            format,
        } => {
            if let Some(command) = command {
                return runtime::notebook_promote::run(command, options.quiet);
            }
            use hpc_compose::cli::NotebookKindArg;
            use runtime::NotebookKind;
            if explicit_file_flag(options) {
                return usage_error(
                    "notebook does not accept -f/--file; it synthesizes its own spec",
                );
            }
            let notebook_kind = match kind {
                NotebookKindArg::Jupyter => NotebookKind::Jupyter,
                NotebookKindArg::Vscode => NotebookKind::VsCode,
                NotebookKindArg::Marimo => NotebookKind::Marimo,
                NotebookKindArg::Rstudio => NotebookKind::RStudio,
            };
            let port = port.unwrap_or_else(|| notebook_kind.default_port());
            let ready_timeout_seconds =
                parse_timeout_flag(&timeout, "--timeout", "30s, 10m, or 1h")?;
            let mut extra_args = args;
            if extra_args.first().is_some_and(|arg| arg == "--") {
                extra_args.remove(0);
            }
            let context = resolve_ctx(
                options,
                Vec::new(),
                &[
                    ("--enroot-bin", &launch.enroot_bin),
                    ("--apptainer-bin", &launch.apptainer_bin),
                    ("--singularity-bin", &launch.singularity_bin),
                    ("--huggingface-cli-bin", &launch.huggingface_cli_bin),
                    ("--sbatch-bin", &sbatch_bin),
                    ("--srun-bin", &srun_bin),
                    ("--squeue-bin", &squeue_bin),
                    ("--sacct-bin", &sacct_bin),
                ],
            )?;
            runtime::notebook(
                context,
                runtime::notebook::NotebookArgs {
                    kind: notebook_kind,
                    image,
                    port,
                    token,
                    working_dir,
                    volumes,
                    tunnel_name,
                    extra_args,
                },
                backend.into_runtime_backend(),
                runtime::ResourceCliOptions {
                    resources,
                    time,
                    mem,
                    cpus_per_task,
                    gpus,
                    partition,
                    env,
                },
                script_out,
                std::time::Duration::from_secs(ready_timeout_seconds),
                follow,
                dry_run,
                runtime::PrepareFlags {
                    keep_failed_prep: launch.keep_failed_prep,
                    skip_prepare: launch.skip_prepare,
                    force_rebuild: launch.force_rebuild,
                    no_preflight: launch.no_preflight,
                    verbose: false,
                },
                local,
                options.quiet,
                format,
            )
        }
    }
}

/// Splits `run` service-mode argv into `SERVICE` and the command after `--`.
/// The separator is required so an hpc-compose flag placed after SERVICE is
/// never silently forwarded as part of the container command.
pub(super) fn split_run_service_args(args: Vec<String>) -> Result<(String, Vec<String>)> {
    let mut args = args.into_iter();
    let Some(service) = args.next() else {
        return usage_error("run service mode requires SERVICE -- CMD");
    };
    let rest = args.collect::<Vec<_>>();
    match rest.split_first() {
        Some((separator, cmd)) if separator == "--" => {
            if cmd.is_empty() {
                return usage_error(format!(
                    "run service mode requires a command after --: hpc-compose run {service} -- CMD"
                ));
            }
            Ok((service, cmd.to_vec()))
        }
        Some((first, _)) if first.starts_with('-') => usage_error(format!(
            "run got '{first}' after the service name; put hpc-compose flags before SERVICE and the command after --: hpc-compose run [OPTIONS] {service} -- CMD"
        )),
        Some(_) => usage_error(format!(
            "run service mode requires -- between the service and its command: hpc-compose run {service} -- {}",
            rest.join(" ")
        )),
        None => usage_error(format!(
            "run service mode requires a command after the service name: hpc-compose run {service} -- CMD"
        )),
    }
}

pub(super) fn ensure_run_image_mode_uses_separator(options: &GlobalCommandOptions) -> Result<()> {
    if options.assume_explicit_values {
        return Ok(());
    }
    match options.invocation.payload.first() {
        Some(arg) if arg == "--" => Ok(()),
        Some(_) => usage_error(
            "run --image mode requires the command after -- and cannot include a service name",
        ),
        None => usage_error("run --image mode requires the command after --"),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use std::env;
    use std::ffi::OsString;
    use std::fs;

    use super::*;
    use hpc_compose::cli::Commands;

    #[test]
    fn up_prepare_verbose_streams_prepare_without_mutating_process_env() {
        struct EnvRestore(Option<OsString>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match &self.0 {
                        Some(val) => env::set_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV, val),
                        None => env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV),
                    }
                }
            }
        }

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore(env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV));
        // SAFETY: serialized via `env_lock()`.
        unsafe { env::remove_var(hpc_compose::prepare::PREPARE_VERBOSE_ENV) };

        let tmpdir = tempfile::tempdir().expect("tempdir");
        let cache_dir = tmpdir.path().join("cache");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "name: demo\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: echo ok\n",
                cache_dir.display()
            ),
        )
        .expect("write compose");

        let child_env_log = tmpdir.path().join("child-env.txt");
        let fake_enroot = tmpdir.path().join("fake-enroot");
        crate::platform::write_test_script(
            &fake_enroot,
            &format!(
                "#!/bin/sh\nprintf '%s' \"${{HPC_COMPOSE_PREPARE_VERBOSE:-}}\" > '{}'\nif [ \"$1\" = \"import\" ]; then\n  exit 1\nfi\nexit 0\n",
                child_env_log.display()
            ),
        );

        let invoke = |extra_args: &[&str]| {
            let mut argv = vec![
                OsString::from("hpc-compose"),
                OsString::from("-f"),
                compose.as_os_str().to_os_string(),
                OsString::from("--quiet"),
                OsString::from("up"),
                OsString::from("--no-preflight"),
                OsString::from("--detach"),
                OsString::from("--yes"),
                OsString::from("--enroot-bin"),
                fake_enroot.as_os_str().to_os_string(),
            ];
            argv.extend(extra_args.iter().map(OsString::from));
            let cli = crate::cli::parse_cli_from(&argv);
            let Commands::Submission(cmd) = cli.command else {
                panic!("expected submission command");
            };
            run(
                cmd,
                &GlobalCommandOptions {
                    files: cli.file,
                    file_from_env: cli.file_from_env,
                    quiet: cli.quiet,
                    verbose: cli.verbose,
                    debug: cli.debug,
                    offline: cli.offline,
                    profile: cli.profile,
                    settings_file: cli.settings_file,
                    invocation: cli.invocation,
                    assume_explicit_values: false,
                },
            )
        };

        let verbose_err =
            invoke(&["--prepare-verbose"]).expect_err("fake enroot import fails in verbose mode");
        assert!(
            format!("{verbose_err:#}").contains("see the streamed output above"),
            "expected verbose streaming failure message, got: {verbose_err:#}"
        );
        assert_eq!(
            env::var_os(hpc_compose::prepare::PREPARE_VERBOSE_ENV),
            None,
            "up --prepare-verbose must not mutate HPC_COMPOSE_PREPARE_VERBOSE in the process environment"
        );
        assert_eq!(
            fs::read_to_string(&child_env_log).expect("read child env marker"),
            "",
            "fake enroot subprocess must not inherit a mutated HPC_COMPOSE_PREPARE_VERBOSE"
        );

        let quiet_err = invoke(&[]).expect_err("fake enroot import fails in non-verbose mode");
        assert!(
            !format!("{quiet_err:#}").contains("see the streamed output above"),
            "non-verbose prepare must capture output instead of streaming: {quiet_err:#}"
        );
    }
}
