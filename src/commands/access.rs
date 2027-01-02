use super::{
    AccessCommand, BinaryOverrides, GlobalCommandOptions, RemoteCommands, Result,
    resolve_command_context, runtime, usage_error,
};

pub(super) fn run(command: AccessCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        AccessCommand::Pull(args) => {
            let args = *args;
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(remote_flag) = args.remote.remote.as_deref() {
                let target = runtime::RemoteFollowupTarget::resolve(&context, remote_flag)?;
                let ssh_opts = runtime::ssh_opts_string_with_extra(
                    &runtime::effective_remote_ssh_opts_for_context(&context)?,
                );
                runtime::remote_followup_to(
                    &options.invocation,
                    &context,
                    &target,
                    runtime::FollowupAdjustments {
                        extra_args: vec![
                            "--ssh-host-override".to_string(),
                            target.host().to_string(),
                            "--ssh-opts-override".to_string(),
                            ssh_opts,
                        ],
                        ..runtime::FollowupAdjustments::default()
                    },
                    options.quiet,
                )
            } else {
                runtime::pull(
                    context,
                    args.job_id,
                    args.into,
                    args.exported,
                    args.ssh_host_override,
                    args.ssh_opts_override,
                    args.format,
                )
            }
        }
        AccessCommand::Remote { command } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            match command {
                RemoteCommands::Status {
                    remote,
                    all_profiles,
                    format,
                } => {
                    if !all_profiles && remote.remote.is_none() && context.login_host.is_none() {
                        return usage_error(
                            "remote status needs a destination: pass --remote <host>, set login_host in .hpc-compose/settings.toml, or pass --all-profiles",
                        );
                    }
                    runtime::remote_status(
                        &context,
                        options.settings_file.clone(),
                        remote.remote.as_deref(),
                        all_profiles,
                        format,
                    )
                }
                RemoteCommands::Login { remote, format } => {
                    if remote.remote.is_none() && context.login_host.is_none() {
                        return usage_error(
                            "remote login needs a destination: pass --remote <host> or set login_host in .hpc-compose/settings.toml",
                        );
                    }
                    runtime::remote_login(&context, remote.remote.as_deref(), format, options.quiet)
                }
                RemoteCommands::Logout {
                    remote,
                    all_profiles,
                    format,
                } => {
                    if !all_profiles && remote.remote.is_none() && context.login_host.is_none() {
                        return usage_error(
                            "remote logout needs a destination: pass --remote <host>, set login_host in .hpc-compose/settings.toml, or pass --all-profiles",
                        );
                    }
                    runtime::remote_logout(
                        &context,
                        options.settings_file.clone(),
                        remote.remote.as_deref(),
                        all_profiles,
                        format,
                    )
                }
            }
        }
        AccessCommand::Shell(args) => {
            let args = *args;
            if let Some(service_name) = args.service {
                if args.resources.has_allocation_flags() {
                    return usage_error(
                        "shell --service joins an existing Slurm allocation and cannot be combined with allocation resource flags (--resources, --time, --mem, --cpus-per-task, --gpus, --partition)",
                    );
                }
                let mut binary_overrides = args.query_bins.into_binary_overrides();
                binary_overrides.srun = args.srun_bin;
                binary_overrides.apptainer = args.apptainer_bin;
                binary_overrides.singularity = args.singularity_bin;
                let context = resolve_command_context(options, file, binary_overrides, None)?;
                if let Some(result) = runtime::maybe_remote_followup(
                    &options.invocation,
                    &context,
                    args.remote.remote.as_deref(),
                    runtime::FollowupAdjustments {
                        tty: true,
                        ..runtime::FollowupAdjustments::default()
                    },
                    options.quiet,
                ) {
                    return result;
                }
                return runtime::shell_service(
                    context,
                    service_name,
                    args.job_id,
                    args.allow_drift,
                    args.command,
                    args.resources.env,
                );
            }
            if args.remote.remote.is_some() {
                return usage_error(
                    "shell --remote is only supported with --service <SERVICE> (joining a tracked running allocation over ControlMaster SSH), not standalone --image",
                );
            }
            let image = args.image.ok_or_else(|| {
                hpc_compose::exit::UsageError::new(
                    "shell requires either --image <IMAGE> or --service <SERVICE>",
                )
            })?;
            let binary_overrides = BinaryOverrides {
                srun: args.srun_bin,
                ..BinaryOverrides::default()
            };
            let context = resolve_command_context(options, Vec::new(), binary_overrides, None)?;
            runtime::shell(
                context,
                image,
                args.command,
                runtime::ResourceCliOptions {
                    resources: args.resources.resources,
                    time: args.resources.time,
                    mem: args.resources.mem,
                    cpus_per_task: args.resources.cpus_per_task,
                    gpus: args.resources.gpus,
                    partition: args.resources.partition,
                    env: args.resources.env,
                },
            )
        }
        AccessCommand::Reach(args) => {
            let args = *args;
            let context = resolve_command_context(
                options,
                file,
                args.query_bins.into_binary_overrides(),
                None,
            )?;
            let ports = runtime::ReachPorts {
                remote: args.port,
                local: args.local_port,
            };
            if let Some(remote_flag) = args.remote.remote.as_deref() {
                runtime::remote_reach_with_options(
                    &context,
                    remote_flag,
                    args.service,
                    args.job_id,
                    ports,
                    args.open,
                    args.ssh_config,
                    args.format,
                    options.quiet,
                )
            } else {
                runtime::reach_with_options(
                    context,
                    args.service,
                    args.job_id,
                    ports,
                    args.open,
                    args.ssh_config,
                    args.format,
                )
            }
        }
    }
}
