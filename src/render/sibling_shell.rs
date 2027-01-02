//! Pure `srun` argv and environment builder for `hpc-compose shell --service`.

use std::collections::BTreeMap;
use std::path::Path;

use super::options::RenderOptions;
use super::service::service_needs_nv;
use crate::planner::{normalize_mount_destination, normalize_runtime_mounts};
use crate::runtime_plan::RuntimeService;
use crate::spec::RuntimeConfig;
use crate::tracked_paths;

/// Pure `srun` argv + environment specification for `hpc-compose shell --service`.
///
/// Launches an interactive sibling step (`srun --jobid=<id> --overlap --pty`)
/// using the service's prepared runtime image, mounts, environment, working
/// directory, and live compute node. Does not attach to the live service PID
/// namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SiblingShellInvocation {
    /// Arguments passed directly to `srun` (without the `srun` binary name).
    pub args: Vec<String>,
    /// Environment variables exported to the `srun` child process.
    pub env: BTreeMap<String, String>,
}

/// Inputs for [`build_sibling_shell_step_args`].
#[derive(Debug, Clone, Copy)]
pub struct SiblingShellRequest<'a> {
    /// Tracked Slurm job id whose allocation the sibling step joins.
    pub job_id: &'a str,
    /// Live compute node resolved from tracked status, if available.
    pub compute_node: Option<&'a str>,
    /// Resolved runtime service definition.
    pub service: &'a RuntimeService,
    /// Active runtime backend and GPU passthrough settings.
    pub runtime: &'a RuntimeConfig,
    /// Directory containing the compose file, used to resolve relative bind mounts.
    pub compose_dir: &'a Path,
    /// Tracked host runtime directory mounted at `/hpc-compose/job`.
    pub job_runtime_host_dir: &'a Path,
    /// Optional shared resume host directory mounted at `/hpc-compose/resume`.
    pub resume_host_dir: Option<&'a Path>,
    /// Optional job-scoped scratch bind mount `(host_dir, container_path)`.
    pub scratch_mount: Option<(&'a Path, &'a str)>,
    /// Current tracked attempt number when running under `slurm.resume`.
    pub attempt: Option<u32>,
    /// Whether this tracked run is a resume-enabled attempt.
    pub is_resume: bool,
    /// Render tool paths (`apptainer_bin`, `singularity_bin`).
    pub options: &'a RenderOptions,
    /// Whether the parent allocation requested GPUs (for Apptainer/Singularity `--nv`).
    pub allocation_gpu_requested: bool,
    /// Interactive command after `--`; defaults to `bash -l` when empty.
    pub command: &'a [String],
    /// Extra CLI `--env KEY=VALUE` overrides merged on top of service env.
    pub extra_env: &'a BTreeMap<String, String>,
}

/// Pure argument builder for `hpc-compose shell --service <name>`.
///
/// Resolves mounts, environment variables, working directory, image path, and
/// live compute-node placement across Pyxis/Enroot, Apptainer, Singularity, and
/// Host backends without touching the filesystem or Slurm.
///
/// # Errors
///
/// Returns an error when explicit mounts conflict with one another or a
/// reserved destination of the tracked job.
pub fn build_sibling_shell_step_args(
    request: &SiblingShellRequest<'_>,
) -> anyhow::Result<SiblingShellInvocation> {
    let uses_container = request.runtime.backend.is_containerized();

    let scratch_mount = request
        .scratch_mount
        .map(|(host, container)| (host, normalize_mount_destination(container)));
    let mut env = BTreeMap::new();
    env.insert(
        "HPC_COMPOSE_JOB_DIR".to_string(),
        if uses_container {
            tracked_paths::JOB_CONTAINER_DIR.to_string()
        } else {
            request.job_runtime_host_dir.display().to_string()
        },
    );
    env.insert(
        "HPC_COMPOSE_IS_RESUME".to_string(),
        if request.is_resume { "1" } else { "0" }.to_string(),
    );
    if let Some(attempt) = request.attempt {
        env.insert("HPC_COMPOSE_ATTEMPT".to_string(), attempt.to_string());
    }
    if let Some(resume_dir) = request.resume_host_dir {
        env.insert(
            "HPC_COMPOSE_RESUME_DIR".to_string(),
            if uses_container {
                tracked_paths::RESUME_CONTAINER_DIR.to_string()
            } else {
                resume_dir.display().to_string()
            },
        );
    }
    if let Some((scratch_host, scratch_container)) = &scratch_mount {
        env.insert(
            "HPC_COMPOSE_SCRATCH_HOST_PATH".to_string(),
            scratch_host.display().to_string(),
        );
        env.insert(
            "HPC_COMPOSE_SCRATCH_DIR".to_string(),
            if uses_container {
                scratch_container.to_string()
            } else {
                scratch_host.display().to_string()
            },
        );
    }
    if let Some(node) = request.compute_node.filter(|node| !node.trim().is_empty()) {
        env.insert("HPC_COMPOSE_PRIMARY_NODE".to_string(), node.to_string());
    }
    for (key, value) in &request.service.environment {
        env.insert(key.clone(), value.clone());
    }
    for (key, value) in request.extra_env {
        env.insert(key.clone(), value.clone());
    }
    env.insert(
        "HPC_COMPOSE_SERVICE_NAME".to_string(),
        request.service.name.clone(),
    );

    let mut mounts = Vec::with_capacity(request.service.volumes.len() + 3);
    mounts.push(format!(
        "{}:{}",
        request.job_runtime_host_dir.display(),
        tracked_paths::JOB_CONTAINER_DIR
    ));
    if let Some(resume_dir) = request.resume_host_dir {
        mounts.push(format!(
            "{}:{}",
            resume_dir.display(),
            tracked_paths::RESUME_CONTAINER_DIR
        ));
    }
    if let Some((scratch_host, scratch_container)) = &scratch_mount {
        mounts.push(format!("{}:{scratch_container}", scratch_host.display()));
    }
    mounts.extend(normalize_runtime_mounts(
        &request.service.name,
        &request.service.volumes,
        request.compose_dir,
        None,
        request.resume_host_dir.is_some(),
        scratch_mount
            .as_ref()
            .map(|(_, container)| container.as_str()),
    )?);
    let joined_mounts = mounts.join(",");

    let cmd: Vec<String> = if request.command.is_empty() {
        vec!["bash".to_string(), "-l".to_string()]
    } else {
        request.command.to_vec()
    };

    let mut args = vec![
        format!("--jobid={}", request.job_id),
        "--overlap".to_string(),
        "--pty".to_string(),
        "--nodes=1".to_string(),
        "--ntasks=1".to_string(),
    ];
    if let Some(node) = request.compute_node.filter(|node| !node.trim().is_empty()) {
        args.push(format!("--nodelist={node}"));
    }

    if request.runtime.backend.uses_srun_container_flags() {
        args.push(format!(
            "--container-image={}",
            request.service.runtime_image.display()
        ));
        if request.service.read_only {
            args.push("--container-readonly".to_string());
        }
        if let Some(isolation) = request.runtime.isolation.as_ref() {
            if isolation.mount_home == Some(false) {
                args.push("--no-container-mount-home".to_string());
            }
            if isolation.remap_root == Some(false) {
                args.push("--no-container-remap-root".to_string());
            }
        }
        if !joined_mounts.is_empty() {
            args.push(format!("--container-mounts={joined_mounts}"));
        }
        if let Some(workdir) = request.service.working_dir.as_deref() {
            args.push(format!("--container-workdir={workdir}"));
        }
        if !env.is_empty() {
            let names = env.keys().cloned().collect::<Vec<_>>().join(",");
            args.push(format!("--container-env={names}"));
        }
        args.extend(cmd);
    } else if let Some(binary) = request.runtime.backend.select_sif_binary(
        &request.options.apptainer_bin,
        &request.options.singularity_bin,
    ) {
        args.push(binary.to_string());
        args.push("exec".to_string());
        if service_needs_nv(
            request.service,
            request.runtime,
            request.allocation_gpu_requested,
        ) {
            args.push("--nv".to_string());
        }
        if request
            .runtime
            .isolation
            .as_ref()
            .is_some_and(|iso| iso.mount_home == Some(false))
        {
            args.push("--no-home".to_string());
        }
        if !joined_mounts.is_empty() {
            args.push("--bind".to_string());
            args.push(joined_mounts);
        }
        if let Some(workdir) = request.service.working_dir.as_deref() {
            args.push("--pwd".to_string());
            args.push(workdir.to_string());
        }
        args.push(request.service.runtime_image.display().to_string());
        args.extend(cmd);
    } else {
        // Host backend: no container wrapper; apply working_dir via srun --chdir.
        if let Some(workdir) = request.service.working_dir.as_deref() {
            args.push(format!("--chdir={workdir}"));
        }
        args.extend(cmd);
    }

    Ok(SiblingShellInvocation { args, env })
}
