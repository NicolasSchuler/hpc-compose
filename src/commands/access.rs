use super::{
    AccessCommand, BinaryOverrides, GlobalCommandOptions, RemoteCommands, Result,
    resolve_command_context, resolve_ctx, runtime, usage_error,
};

pub(super) fn run(command: AccessCommand, options: &GlobalCommandOptions) -> Result<()> {
    let file = options.files.clone();
    match command {
        AccessCommand::Pull {
            job_id,
            into,
            exported,
            ssh_host_override,
            ssh_opts_override,
            remote,
            format,
        } => {
            let context = resolve_command_context(options, file, BinaryOverrides::default(), None)?;
            if let Some(remote_flag) = remote.remote.as_deref() {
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
                    job_id,
                    into,
                    exported,
                    ssh_host_override,
                    ssh_opts_override,
                    format,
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
        AccessCommand::Shell {
            image,
            service,
            job_id,
            allow_drift,
            remote,
            command,
            resources,
            time,
            mem,
            cpus_per_task,
            gpus,
            partition,
            env,
            srun_bin,
            squeue_bin,
            sacct_bin,
            apptainer_bin,
            singularity_bin,
        } => {
            if let Some(service_name) = service {
                if resources.is_some()
                    || time.is_some()
                    || mem.is_some()
                    || cpus_per_task.is_some()
                    || gpus.is_some()
                    || partition.is_some()
                {
                    return usage_error(
                        "shell --service joins an existing Slurm allocation and cannot be combined with allocation resource flags (--resources, --time, --mem, --cpus-per-task, --gpus, --partition)",
                    );
                }
                let context = resolve_ctx(
                    options,
                    file,
                    &[
                        ("--srun-bin", &srun_bin),
                        ("--squeue-bin", &squeue_bin),
                        ("--sacct-bin", &sacct_bin),
                        ("--apptainer-bin", &apptainer_bin),
                        ("--singularity-bin", &singularity_bin),
                    ],
                )?;
                if let Some(result) = runtime::maybe_remote_followup(
                    &options.invocation,
                    &context,
                    remote.remote.as_deref(),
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
                    job_id,
                    allow_drift,
                    command,
                    env,
                );
            }
            if remote.remote.is_some() {
                return usage_error(
                    "shell --remote is only supported with --service <SERVICE> (joining a tracked running allocation over ControlMaster SSH), not standalone --image",
                );
            }
            let image = image.ok_or_else(|| {
                hpc_compose::exit::UsageError::new(
                    "shell requires either --image <IMAGE> or --service <SERVICE>",
                )
            })?;
            let context = resolve_ctx(options, Vec::new(), &[("--srun-bin", &srun_bin)])?;
            runtime::shell(
                context,
                image,
                command,
                runtime::ResourceCliOptions {
                    resources,
                    time,
                    mem,
                    cpus_per_task,
                    gpus,
                    partition,
                    env,
                },
            )
        }
        AccessCommand::Reach {
            service,
            job_id,
            port,
            local_port,
            open,
            ssh_config,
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
            let ports = runtime::ReachPorts {
                remote: port,
                local: local_port,
            };
            if let Some(remote_flag) = remote.remote.as_deref() {
                runtime::remote_reach_with_options(
                    &context,
                    remote_flag,
                    service,
                    job_id,
                    ports,
                    open,
                    ssh_config,
                    format,
                    options.quiet,
                )
            } else {
                runtime::reach_with_options(
                    context, service, job_id, ports, open, ssh_config, format,
                )
            }
        }
    }
}
