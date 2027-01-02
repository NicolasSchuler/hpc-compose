//! Dispatch handlers for job submission and interactive launch commands (`up`,
//! `alloc`, `run`, `dev`, `smoke-test`, and `pull`).

use super::{
    GlobalCommandOptions, Result, SubmissionCommand, explicit_file_flag,
    parse_queue_warn_after_duration, parse_timeout_flag, resolve_command_context, runtime,
    usage_error,
};

pub(super) fn run(command: SubmissionCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        SubmissionCommand::Up(args) => {
            let args = *args;
            if args.format.is_some() && !args.detach && !args.dry_run {
                return usage_error("up --format requires --detach or --dry-run");
            }
            if args.watch_queue && args.detach {
                return usage_error("up --watch-queue cannot be combined with --detach");
            }
            if args.watch_queue && args.dry_run {
                return usage_error("up --watch-queue cannot be combined with --dry-run");
            }
            if args.watch_queue && args.local {
                return usage_error("up --watch-queue cannot be combined with --local");
            }
            if args.queue_warn_after.is_some() && !args.watch_queue {
                return usage_error("up --queue-warn-after requires --watch-queue");
            }
            // `--prepare-verbose` is sugar for HPC_COMPOSE_PREPARE_VERBOSE; honor a
            // locally-set env too so either form works, threading it explicitly
            // into `PrepareFlags` and forwarding it over `--remote` (the local env
            // does not cross SSH).
            let prepare_verbose = args.prepare_verbose || crate::prepare::prepare_verbose_enabled();
            let metrics_overrides = runtime::MetricsOverrides {
                disable: args.no_metrics,
                interval_seconds: args.metrics_interval,
            };
            metrics_overrides.validate()?;
            let queue_warn_after_seconds = if args.watch_queue {
                parse_queue_warn_after_duration(args.queue_warn_after.as_deref().unwrap_or("10m"))?
            } else {
                None
            };
            let mut binary_overrides = args.launch.binary_overrides();
            args.submit_bins.apply_overrides(&mut binary_overrides);
            args.query_bins.apply_overrides(&mut binary_overrides);
            let context = resolve_command_context(
                options,
                file,
                binary_overrides,
                args.launch.huggingface_cli_bin,
            )?;
            // Thin laptop -> login-node delegation: rsync the project to the
            // login node and run `up` there over SSH. Resolved after context so
            // login_host and the compose path are available; bypasses the local
            // Slurm path entirely (so it works from macOS, which is otherwise
            // authoring-only).
            if let Some(remote_target) = args.remote {
                if args.local {
                    return usage_error(
                        "up --remote cannot be combined with --local: --local launches on this host, \
                         --remote delegates submission to the login node",
                    );
                }
                if args.watch_queue {
                    return usage_error("up --remote cannot be combined with --watch-queue");
                }
                if args.script_out.is_some() && !args.dry_run {
                    return usage_error(
                        "up --remote cannot be combined with --script-out: the rendered script is produced in the remote staged project",
                    );
                }
                if args.dry_run {
                    return runtime::up(
                        context,
                        args.script_out,
                        runtime::PrepareFlags {
                            keep_failed_prep: args.launch.keep_failed_prep,
                            skip_prepare: args.launch.skip_prepare,
                            force_rebuild: args.launch.force_rebuild,
                            no_preflight: args.launch.no_preflight,
                            verbose: prepare_verbose,
                        },
                        runtime::UpOptions {
                            local: false,
                            allow_resume_changes: args.allow_resume_changes,
                            resume_diff_only: args.resume_diff_only,
                            dry_run: args.dry_run,
                            detach: args.detach,
                            watch_queue: args.watch_queue,
                            print_endpoints: args.print_endpoints,
                            quiet: options.quiet,
                            yes: args.yes,
                            watch: runtime::WatchOptions {
                                mode: args.watch_mode,
                                hold_on_exit: args.hold_on_exit,
                                queue_warn_after_seconds,
                                notify: crate::cli::TerminalNotificationMode::Off,
                                no_receipt: args.no_receipt,
                            },
                            parent_job: args.parent_job.clone(),
                            relation: args.relation.into_relation(),
                            wrap: args.wrap.clone(),
                        },
                        args.format,
                        metrics_overrides,
                    );
                }
                return runtime::remote_up(
                    &context,
                    &remote_target,
                    args.local,
                    runtime::RemoteUpOptions {
                        keep_failed_prep: args.launch.keep_failed_prep,
                        skip_prepare: args.launch.skip_prepare,
                        force_rebuild: args.launch.force_rebuild,
                        no_preflight: args.launch.no_preflight,
                        allow_resume_changes: args.allow_resume_changes,
                        resume_diff_only: args.resume_diff_only,
                        dry_run: args.dry_run,
                        detach: args.detach,
                        format: args.format,
                        print_endpoints: args.print_endpoints,
                        metrics_overrides,
                        watch_mode: args.watch_mode,
                        hold_on_exit: args.hold_on_exit,
                        notify: if args.detach || args.dry_run {
                            None
                        } else {
                            let resolved =
                                crate::cli::TerminalNotificationMode::resolve(args.notify);
                            args.notify
                                .or_else(|| resolved.is_enabled().then_some(resolved))
                        },
                        no_receipt: args.no_receipt,
                        quiet: options.quiet,
                        install_mode: args.remote_install,
                        prepare_verbose,
                        yes: args.yes,
                        parent_job: args.parent_job,
                        relation: args.relation,
                        wrap: args.wrap,
                    },
                );
            }
            runtime::up(
                context,
                args.script_out,
                runtime::PrepareFlags {
                    keep_failed_prep: args.launch.keep_failed_prep,
                    skip_prepare: args.launch.skip_prepare,
                    force_rebuild: args.launch.force_rebuild,
                    no_preflight: args.launch.no_preflight,
                    verbose: prepare_verbose,
                },
                runtime::UpOptions {
                    local: args.local,
                    allow_resume_changes: args.allow_resume_changes,
                    resume_diff_only: args.resume_diff_only,
                    dry_run: args.dry_run,
                    detach: args.detach,
                    watch_queue: args.watch_queue,
                    print_endpoints: args.print_endpoints,
                    quiet: options.quiet,
                    yes: args.yes,
                    watch: runtime::WatchOptions {
                        mode: args.watch_mode,
                        hold_on_exit: args.hold_on_exit,
                        queue_warn_after_seconds,
                        notify: crate::cli::TerminalNotificationMode::resolve(args.notify),
                        no_receipt: args.no_receipt,
                    },
                    parent_job: args.parent_job,
                    relation: args.relation.into_relation(),
                    wrap: args.wrap,
                },
                args.format,
                metrics_overrides,
            )
        }
        SubmissionCommand::Test(args) => {
            let args = *args;
            let mut binary_overrides = args.launch.binary_overrides();
            args.submit_bins.apply_overrides(&mut binary_overrides);
            args.query_bins.apply_overrides(&mut binary_overrides);
            binary_overrides.scontrol = args.scontrol_bin;
            binary_overrides.scancel = args.scancel_bin;
            let mode = runtime::SmokeMode::from_cli_flags(
                args.local,
                args.submit,
                args.dev_cluster,
                args.preemption,
                args.time,
                args.preemption_grace,
            )?;
            let context = resolve_command_context(
                options,
                file,
                binary_overrides,
                args.launch.huggingface_cli_bin,
            )?;
            runtime::smoke_test(
                context,
                runtime::SmokeTestOptions {
                    mode,
                    timeout: args.timeout,
                    script_out: args.script_out,
                    wrap: args.wrap,
                    flags: runtime::PrepareFlags {
                        keep_failed_prep: args.launch.keep_failed_prep,
                        skip_prepare: args.launch.skip_prepare,
                        force_rebuild: args.launch.force_rebuild,
                        no_preflight: args.launch.no_preflight,
                        verbose: false,
                    },
                    format: args.format,
                    quiet: options.quiet,
                },
            )
        }
        SubmissionCommand::Dev(args) => {
            let args = *args;
            let binary_overrides = args.launch.binary_overrides();
            let context = resolve_command_context(
                options,
                file,
                binary_overrides,
                args.launch.huggingface_cli_bin,
            )?;
            runtime::dev(
                context,
                runtime::DevOptions {
                    watch_paths: args.watch_paths,
                    debounce_ms: args.debounce_ms,
                    keep_running: args.keep_running,
                    script_out: args.script_out,
                    flags: runtime::PrepareFlags {
                        keep_failed_prep: args.launch.keep_failed_prep,
                        skip_prepare: args.launch.skip_prepare,
                        force_rebuild: args.launch.force_rebuild,
                        no_preflight: args.launch.no_preflight,
                        verbose: false,
                    },
                    quiet: options.quiet,
                    tui: args.tui,
                },
            )
        }
        SubmissionCommand::Alloc(args) => {
            let mut args = *args;
            if args.command.first().is_some_and(|arg| arg == "--") {
                args.command.remove(0);
            }
            let mut binary_overrides = args.launch.binary_overrides();
            binary_overrides.salloc = args.salloc_bin;
            binary_overrides.srun = args.srun_bin;
            binary_overrides.scontrol = args.scontrol_bin;
            let context = resolve_command_context(
                options,
                file,
                binary_overrides,
                args.launch.huggingface_cli_bin,
            )?;
            runtime::alloc(
                context,
                args.command,
                runtime::PrepareFlags {
                    keep_failed_prep: args.launch.keep_failed_prep,
                    skip_prepare: args.launch.skip_prepare,
                    force_rebuild: args.launch.force_rebuild,
                    no_preflight: args.launch.no_preflight,
                    verbose: false,
                },
                options.quiet,
            )
        }
        SubmissionCommand::Run(args) => {
            let args = *args;
            let watch = runtime::RunWatchOptions::resolve(args.watch_mode, args.hold_on_exit);
            let mut binary_overrides = args.launch.binary_overrides();
            args.submit_bins.apply_overrides(&mut binary_overrides);
            args.query_bins.apply_overrides(&mut binary_overrides);
            let huggingface_cli_bin = args.launch.huggingface_cli_bin;
            if let Some(image) = args.image {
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
                    huggingface_cli_bin,
                )?;
                runtime::run_ephemeral(
                    context,
                    runtime::RunEphemeralOptions {
                        image,
                        command: args.args,
                        wrap: args.wrap,
                        resource_options: runtime::ResourceCliOptions {
                            resources: args.resources.resources,
                            time: args.resources.time,
                            mem: args.resources.mem,
                            cpus_per_task: args.resources.cpus_per_task,
                            gpus: args.resources.gpus,
                            partition: args.resources.partition,
                            env: args.resources.env,
                        },
                        dataset: args.dataset,
                        output: args.output,
                        script_out: args.script_out,
                        flags: runtime::PrepareFlags {
                            keep_failed_prep: args.launch.keep_failed_prep,
                            skip_prepare: args.launch.skip_prepare,
                            force_rebuild: args.launch.force_rebuild,
                            no_preflight: args.launch.no_preflight,
                            verbose: false,
                        },
                        local: args.local,
                        watch,
                        quiet: options.quiet,
                    },
                )
            } else {
                if args.resources.is_any_set()
                    || args.dataset.is_some()
                    || args.output.is_some()
                    || args.local
                {
                    return usage_error(
                        "run resource flags, --env, --dataset, --output, and --local require --image; service mode uses the compose spec",
                    );
                }
                let (service, cmd) = split_run_service_args(args.args)?;
                let context =
                    resolve_command_context(options, file, binary_overrides, huggingface_cli_bin)?;
                runtime::run_service(
                    context,
                    runtime::RunServiceOptions {
                        service_name: service,
                        command: cmd,
                        wrap: args.wrap,
                        script_out: args.script_out,
                        flags: runtime::PrepareFlags {
                            keep_failed_prep: args.launch.keep_failed_prep,
                            skip_prepare: args.launch.skip_prepare,
                            force_rebuild: args.launch.force_rebuild,
                            no_preflight: args.launch.no_preflight,
                            verbose: false,
                        },
                        watch,
                        quiet: options.quiet,
                    },
                )
            }
        }
        SubmissionCommand::Notebook(args) => {
            let args = *args;
            if let Some(command) = args.command {
                return runtime::notebook_promote::run(command, options.quiet);
            }
            use crate::cli::NotebookKindArg;
            use runtime::NotebookKind;
            if explicit_file_flag(options) {
                return usage_error(
                    "notebook does not accept -f/--file; it synthesizes its own spec",
                );
            }
            let notebook_kind = match args.kind {
                NotebookKindArg::Jupyter => NotebookKind::Jupyter,
                NotebookKindArg::Vscode => NotebookKind::VsCode,
                NotebookKindArg::Marimo => NotebookKind::Marimo,
                NotebookKindArg::Rstudio => NotebookKind::RStudio,
            };
            let port = args.port.unwrap_or_else(|| notebook_kind.default_port());
            let ready_timeout_seconds =
                parse_timeout_flag(&args.timeout, "--timeout", "30s, 10m, or 1h")?;
            let mut extra_args = args.args;
            if extra_args.first().is_some_and(|arg| arg == "--") {
                extra_args.remove(0);
            }
            let mut binary_overrides = args.launch.binary_overrides();
            args.submit_bins.apply_overrides(&mut binary_overrides);
            args.query_bins.apply_overrides(&mut binary_overrides);
            let context = resolve_command_context(
                options,
                Vec::new(),
                binary_overrides,
                args.launch.huggingface_cli_bin,
            )?;
            runtime::notebook(
                context,
                runtime::NotebookLaunchOptions {
                    nb_args: runtime::notebook::NotebookArgs {
                        kind: notebook_kind,
                        image: args.image,
                        port,
                        token: args.token,
                        working_dir: args.working_dir,
                        volumes: args.volumes,
                        tunnel_name: args.tunnel_name,
                        extra_args,
                    },
                    backend: args.backend.into_runtime_backend(),
                    resource_options: runtime::ResourceCliOptions {
                        resources: args.resources.resources,
                        time: args.resources.time,
                        mem: args.resources.mem,
                        cpus_per_task: args.resources.cpus_per_task,
                        gpus: args.resources.gpus,
                        partition: args.resources.partition,
                        env: args.resources.env,
                    },
                    script_out: args.script_out,
                    ready_timeout: std::time::Duration::from_secs(ready_timeout_seconds),
                    follow: args.follow,
                    dry_run: args.dry_run,
                    flags: runtime::PrepareFlags {
                        keep_failed_prep: args.launch.keep_failed_prep,
                        skip_prepare: args.launch.skip_prepare,
                        force_rebuild: args.launch.force_rebuild,
                        no_preflight: args.launch.no_preflight,
                        verbose: false,
                    },
                    local: args.local,
                    quiet: options.quiet,
                    format: args.format,
                },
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
    use crate::cli::Commands;

    #[test]
    fn up_prepare_verbose_streams_prepare_without_mutating_process_env() {
        struct EnvRestore(Option<OsString>);
        impl Drop for EnvRestore {
            fn drop(&mut self) {
                // SAFETY: caller holds `crate::test_support::env_lock()`.
                unsafe {
                    match &self.0 {
                        Some(val) => env::set_var(crate::prepare::PREPARE_VERBOSE_ENV, val),
                        None => env::remove_var(crate::prepare::PREPARE_VERBOSE_ENV),
                    }
                }
            }
        }

        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let _restore = EnvRestore(env::var_os(crate::prepare::PREPARE_VERBOSE_ENV));
        // SAFETY: serialized via `env_lock()`.
        unsafe { env::remove_var(crate::prepare::PREPARE_VERBOSE_ENV) };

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
            env::var_os(crate::prepare::PREPARE_VERBOSE_ENV),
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
