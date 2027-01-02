//! Service, image, mount, resource-profile, and execution normalization.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};

use super::model::{ExecutionSpec, ImageSource, PreparedImageSpec};
use crate::domain::{MountParts, split_mount_parts};
use crate::spec::{CommandSpec, PrepareSpec, ResourceProfile, RuntimeBackend, SlurmConfig};
use crate::tracked_paths::{JOB_CONTAINER_DIR, RESUME_CONTAINER_DIR};

/// Applies resource-profile defaults to a Slurm config.
///
/// # Errors
///
/// Returns an error when the spec references a profile that settings did not
/// define.
pub fn apply_resource_profile_defaults(
    slurm: &mut SlurmConfig,
    profiles: &BTreeMap<String, ResourceProfile>,
) -> Result<()> {
    let Some(name) = slurm.resources.clone() else {
        return Ok(());
    };
    let profile = profiles.get(&name).with_context(|| {
        let candidates = profiles.keys().map(String::as_str).collect::<Vec<_>>();
        format!(
            "slurm.resources references undefined resource profile '{name}'{}",
            crate::suggest::suggestion_suffix(&name, &candidates)
        )
    })?;

    // Exhaustive destructuring of both `ResourceProfile` and `SlurmConfig`
    // (zero `..` wildcards) ensures any newly added field fails compilation
    // here until it is explicitly mapped or acknowledged as non-profile.
    let ResourceProfile {
        partition: default_partition,
        account: default_account,
        qos: default_qos,
        time: default_time,
        nodes: default_nodes,
        ntasks: default_ntasks,
        ntasks_per_node: default_ntasks_per_node,
        cpus_per_task: default_cpus_per_task,
        mem: default_mem,
        gres: default_gres,
        gpus: default_gpus,
        gpus_per_node: default_gpus_per_node,
        gpus_per_task: default_gpus_per_task,
        cpus_per_gpu: default_cpus_per_gpu,
        mem_per_gpu: default_mem_per_gpu,
        gpu_bind: default_gpu_bind,
        cpu_bind: default_cpu_bind,
        mem_bind: default_mem_bind,
        distribution: default_distribution,
        hint: default_hint,
        constraint: default_constraint,
    } = profile;
    let SlurmConfig {
        software_env: _,
        resources: _,
        job_name: _,
        partition,
        account,
        qos,
        reservation: _,
        licenses: _,
        time,
        nodes,
        ntasks,
        ntasks_per_node,
        cpus_per_task,
        mem,
        gres,
        gpus,
        gpus_per_node,
        gpus_per_task,
        cpus_per_gpu,
        mem_per_gpu,
        gpu_bind,
        cpu_bind,
        mem_bind,
        distribution,
        hint,
        constraint,
        output: _,
        error: _,
        chdir: _,
        array: _,
        dependency: _,
        requeue: _,
        signal: _,
        env: _,
        cache_dir: _,
        enroot_temp_dir: _,
        runtime_root: _,
        cleanup: _,
        scratch: _,
        stage_in: _,
        stage_out: _,
        burst_buffer: _,
        metrics: _,
        watchdog: _,
        artifacts: _,
        resume: _,
        notify: _,
        setup: _,
        submit_args: _,
        parallelism: _,
        complete_on: _,
        teardown_grace: _,
        phases: _,
        extract: _,
    } = slurm;

    apply_string_default(partition, default_partition);
    apply_string_default(account, default_account);
    apply_string_default(qos, default_qos);
    apply_string_default(time, default_time);
    apply_copy_default(nodes, *default_nodes);
    apply_copy_default(ntasks, *default_ntasks);
    apply_copy_default(ntasks_per_node, *default_ntasks_per_node);
    apply_copy_default(cpus_per_task, *default_cpus_per_task);
    apply_string_default(mem, default_mem);
    apply_string_default(gres, default_gres);
    apply_copy_default(gpus, *default_gpus);
    apply_copy_default(gpus_per_node, *default_gpus_per_node);
    apply_copy_default(gpus_per_task, *default_gpus_per_task);
    apply_copy_default(cpus_per_gpu, *default_cpus_per_gpu);
    apply_string_default(mem_per_gpu, default_mem_per_gpu);
    apply_string_default(gpu_bind, default_gpu_bind);
    apply_string_default(cpu_bind, default_cpu_bind);
    apply_string_default(mem_bind, default_mem_bind);
    apply_string_default(distribution, default_distribution);
    apply_string_default(hint, default_hint);
    apply_string_default(constraint, default_constraint);
    Ok(())
}

fn apply_string_default(target: &mut Option<String>, default: &Option<String>) {
    if target.is_none() {
        *target = default.clone();
    }
}

fn apply_copy_default<T: Copy>(target: &mut Option<T>, default: Option<T>) {
    if target.is_none() {
        *target = default;
    }
}

pub(super) fn normalize_prepare_with_home(
    prepare: Option<PrepareSpec>,
    backend: RuntimeBackend,
    project_dir: &Path,
    service_name: &str,
    home_dir: Option<&str>,
) -> Result<Option<PreparedImageSpec>> {
    let Some(prepare) = prepare else {
        return Ok(None);
    };
    if !backend.supports_image_prepare() {
        bail!("service '{service_name}' uses image prepare with runtime.backend=host");
    }
    let prepare =
        build_prepare_plan_with_home(prepare, project_dir, service_name, "prepare", home_dir)?;
    Ok(Some(prepare))
}

#[cfg(test)]
pub(super) fn build_prepare_plan(
    prepare: PrepareSpec,
    project_dir: &Path,
    service_name: &str,
    label: &str,
) -> Result<PreparedImageSpec> {
    build_prepare_plan_with_home(prepare, project_dir, service_name, label, None)
}

fn build_prepare_plan_with_home(
    prepare: PrepareSpec,
    project_dir: &Path,
    service_name: &str,
    label: &str,
    home_dir: Option<&str>,
) -> Result<PreparedImageSpec> {
    if prepare.commands.is_empty() {
        bail!("service '{service_name}' uses {label} but does not define any prepare.commands");
    }

    let mounts = normalize_mounts(service_name, &prepare.mounts, project_dir, home_dir, &[])?;

    // Conservative default: mark mounted prepare builds as force_rebuild until
    // `runtime_plan` content-fingerprints every host mount source and clears
    // the flag (leaving it `true` whenever a mount cannot be hashed locally).
    Ok(PreparedImageSpec {
        commands: prepare.commands,
        mounts: mounts.clone(),
        env: prepare.env.to_pairs()?,
        root: prepare.root,
        force_rebuild: !mounts.is_empty(),
    })
}

#[cfg(test)]
pub(super) fn normalize_image(
    image: Option<&str>,
    backend: RuntimeBackend,
    project_dir: &Path,
    service_name: &str,
) -> Result<ImageSource> {
    normalize_image_with_home(image, backend, project_dir, service_name, None)
}

pub(super) fn normalize_image_with_home(
    image: Option<&str>,
    backend: RuntimeBackend,
    project_dir: &Path,
    service_name: &str,
    home_dir: Option<&str>,
) -> Result<ImageSource> {
    if backend.is_host() {
        return Ok(ImageSource::Host);
    }

    let Some(image) = image else {
        bail!("service '{service_name}' must define image unless runtime.backend=host");
    };
    if image.contains("://") {
        if image.starts_with("docker://")
            || image.starts_with("dockerd://")
            || image.starts_with("podman://")
        {
            return Ok(ImageSource::Remote(image.to_string()));
        }
        bail!(
            "unsupported image scheme in '{image}'; use docker://, dockerd://, podman://, a local .sqsh path, or a local .sif path"
        );
    }

    if backend.uses_pyxis() && looks_like_local_sif(image) {
        bail!(
            "service '{service_name}' uses local SIF image '{image}', but runtime.backend=pyxis expects a remote image or local .sqsh/.squashfs"
        );
    }
    if backend.uses_sif() && looks_like_local_sqsh(image) {
        bail!(
            "service '{service_name}' uses local Enroot image '{image}', but runtime.backend={} expects a remote image or local .sif",
            backend.as_str()
        );
    }
    if looks_like_local_sqsh(image) {
        return Ok(ImageSource::LocalSqsh(resolve_path_with_home(
            image,
            project_dir,
            home_dir,
        )?));
    }
    if looks_like_local_sif(image) {
        return Ok(ImageSource::LocalSif(resolve_path_with_home(
            image,
            project_dir,
            home_dir,
        )?));
    }

    if looks_like_explicit_local_path(image) {
        bail!(
            "local image path '{image}' must point to a .sqsh/.squashfs or .sif file; Dockerfiles and build contexts are not supported"
        );
    }

    Ok(ImageSource::Remote(format!("docker://{image}")))
}

fn looks_like_local_sif(value: &str) -> bool {
    value.ends_with(".sif") || (looks_like_explicit_local_path(value) && value.contains(".sif"))
}

#[cfg(test)]
pub(super) fn normalize_mount(mount: &str, project_dir: &Path) -> Result<String> {
    normalize_mount_with_home(mount, project_dir, None).map(|(_, spec)| spec)
}

fn normalize_mount_with_home(
    mount: &str,
    project_dir: &Path,
    home_dir: Option<&str>,
) -> Result<(String, String)> {
    let parsed = ParsedMount::parse(mount)?;
    let host_path = resolve_path_with_home(parsed.host, project_dir, home_dir)?;
    let container = normalize_mount_destination(parsed.container);
    let spec = match parsed.mode {
        Some(mode) => format!("{}:{container}:{mode}", host_path.display()),
        None => format!("{}:{container}", host_path.display()),
    };
    Ok((container, spec))
}

/// Container paths are lexical. Resolving symlinks on the submission host
/// would inspect a different filesystem from the one inside the container.
pub(crate) fn normalize_mount_destination(path: &str) -> String {
    crate::path_util::normalize_path(PathBuf::from(path.trim()))
        .display()
        .to_string()
}

/// Keep generated job, resume and enabled scratch mounts unambiguous. Both
/// batch and sibling launches use the same policy for explicit destinations.
pub(crate) fn normalize_runtime_mounts<'a>(
    service_name: &str,
    mounts: impl IntoIterator<Item = &'a String>,
    project_dir: &Path,
    home_dir: Option<&str>,
    resume_enabled: bool,
    scratch: Option<&str>,
) -> Result<Vec<String>> {
    let mut reserved = vec![JOB_CONTAINER_DIR];
    if resume_enabled {
        reserved.push(RESUME_CONTAINER_DIR);
    }
    let normalized_scratch = scratch.map(normalize_mount_destination);
    if let Some(destination) = normalized_scratch.as_deref() {
        if reserved.contains(&destination) {
            bail!(
                "service '{service_name}' uses reserved runtime mount destination '{destination}' for slurm.scratch.mount"
            );
        }
        reserved.push(destination);
    }
    normalize_mounts(service_name, mounts, project_dir, home_dir, &reserved)
}

fn normalize_mounts<'a>(
    service_name: &str,
    mounts: impl IntoIterator<Item = &'a String>,
    project_dir: &Path,
    home_dir: Option<&str>,
    reserved: &[&str],
) -> Result<Vec<String>> {
    let mut normalized = Vec::new();
    let mut destinations = BTreeMap::new();
    for spec in mounts {
        let (destination, mount) = normalize_mount_with_home(spec, project_dir, home_dir)?;
        if reserved.contains(&destination.as_str()) {
            bail!(
                "service '{service_name}' uses reserved runtime mount destination '{destination}'; remove the explicit mount or choose a different destination"
            );
        }
        if let Some(&index) = destinations.get(&destination) {
            if normalized[index] != mount {
                bail!(
                    "service '{service_name}' has conflicting mounts at '{destination}'; use one source and access mode per container destination"
                );
            }
        } else {
            destinations.insert(destination, normalized.len());
            normalized.push(mount);
        }
    }
    Ok(normalized)
}

struct ParsedMount<'a> {
    host: &'a str,
    container: &'a str,
    mode: Option<&'a str>,
}

impl<'a> ParsedMount<'a> {
    fn parse(mount: &'a str) -> Result<Self> {
        if mount.contains('\0') {
            bail!("mount '{mount}' must not contain null bytes");
        }
        let parsed = match split_mount_parts(mount) {
            MountParts::HostContainer {
                host,
                container,
                mode,
            } => Self {
                host: host.trim(),
                container: container.trim(),
                mode,
            },
            MountParts::UnsupportedMode(mode) => {
                bail!("mount '{mount}' uses unsupported mode '{mode}'; use ro or rw")
            }
            MountParts::InvalidShape => {
                bail!("mount '{mount}' must use host_path:container_path[:ro|rw] syntax")
            }
        };
        if parsed.host.is_empty() || parsed.container.is_empty() {
            bail!("mount '{mount}' must use non-empty host and container paths");
        }
        if !parsed.container.starts_with('/') {
            bail!("mount '{mount}' container path must be absolute");
        }
        Ok(parsed)
    }
}

#[cfg(test)]
pub(super) fn resolve_cache_dir(
    slurm: &SlurmConfig,
    project_dir: &Path,
    default_cache_dir: Option<&Path>,
) -> Result<PathBuf> {
    resolve_cache_dir_with_home(slurm, project_dir, default_cache_dir, None)
}

pub(super) fn resolve_cache_dir_with_home(
    slurm: &SlurmConfig,
    project_dir: &Path,
    default_cache_dir: Option<&Path>,
    home_dir: Option<&str>,
) -> Result<PathBuf> {
    let raw = match slurm.cache_dir.clone() {
        Some(cache_dir) => cache_dir,
        None => {
            if let Some(cache_dir) = default_cache_dir {
                return Ok(crate::path_util::normalize_path(cache_dir.to_path_buf()));
            }
            let home = home_dir.unwrap_or("~");
            format!("{home}/.cache/hpc-compose")
        }
    };
    resolve_path_with_home(&raw, project_dir, home_dir)
}

fn looks_like_local_sqsh(value: &str) -> bool {
    value.ends_with(".sqsh")
        || value.ends_with(".squashfs")
        || (looks_like_explicit_local_path(value)
            && (value.contains(".sqsh") || value.contains(".squashfs")))
}

fn looks_like_explicit_local_path(value: &str) -> bool {
    value.starts_with('/')
        || value.starts_with("./")
        || value.starts_with("../")
        || value.starts_with("~/")
}

#[cfg(test)]
pub(super) fn resolve_path(value: &str, project_dir: &Path) -> Result<PathBuf> {
    resolve_path_with_home(value, project_dir, None)
}

fn resolve_path_with_home(
    value: &str,
    project_dir: &Path,
    home_dir: Option<&str>,
) -> Result<PathBuf> {
    let expanded = expand_home(value, home_dir);
    let raw = PathBuf::from(expanded);
    let path = if raw.is_absolute() {
        raw
    } else {
        project_dir.join(raw)
    };
    Ok(crate::path_util::normalize_path(path))
}

fn expand_home(value: &str, home_dir: Option<&str>) -> String {
    if value == "~" {
        return home_dir.unwrap_or("~").to_string();
    }
    if let Some(rest) = value.strip_prefix("~/")
        && let Some(home) = home_dir
    {
        return format!("{home}/{rest}");
    }
    value.to_string()
}

pub(super) fn normalize_existing_path(path: &Path) -> Result<PathBuf> {
    path.canonicalize()
        .context(format!("failed to canonicalize {}", path.display()))
}

pub(super) fn build_execution(
    entrypoint: Option<&CommandSpec>,
    command: Option<&CommandSpec>,
    wrap: Option<&[String]>,
    working_dir: Option<&str>,
    service_name: &str,
) -> Result<ExecutionSpec> {
    let base_execution = match (entrypoint, command) {
        (None, None) => ExecutionSpec::ImageDefault,
        (None, Some(CommandSpec::String(cmd))) => ExecutionSpec::Shell(cmd.clone()),
        (None, Some(CommandSpec::Vec(cmd))) => ExecutionSpec::Exec(cmd.clone()),
        (Some(CommandSpec::String(entry)), None) => ExecutionSpec::Shell(entry.clone()),
        (Some(CommandSpec::Vec(entry)), None) => ExecutionSpec::Exec(entry.clone()),
        (Some(CommandSpec::String(entry)), Some(CommandSpec::String(cmd))) => {
            ExecutionSpec::Shell(format!("{entry} {cmd}"))
        }
        (Some(CommandSpec::Vec(entry)), Some(CommandSpec::Vec(cmd))) => {
            let mut argv = entry.clone();
            argv.extend(cmd.clone());
            ExecutionSpec::Exec(argv)
        }
        (Some(_), Some(_)) => {
            bail!(
                "service '{service_name}' mixes string and array forms for entrypoint/command; use both strings or both arrays"
            );
        }
    };

    let execution = if let Some(wrap_argv) = wrap {
        match base_execution {
            ExecutionSpec::ImageDefault => {
                bail!(
                    "service '{service_name}' sets wrap without an explicit command, entrypoint, or script; define the command to wrap"
                );
            }
            ExecutionSpec::Exec(argv) => {
                let mut wrapped = wrap_argv.to_vec();
                wrapped.extend(argv);
                ExecutionSpec::Exec(wrapped)
            }
            ExecutionSpec::Shell(cmd) => {
                let mut wrapped = wrap_argv.to_vec();
                wrapped.extend(["/bin/sh".to_string(), "-lc".to_string(), cmd]);
                ExecutionSpec::Exec(wrapped)
            }
        }
    } else {
        base_execution
    };

    if matches!(execution, ExecutionSpec::ImageDefault) && working_dir.is_some() {
        bail!(
            "service '{service_name}' sets working_dir without an explicit command or entrypoint; define one"
        );
    }
    // An exec-form argv follows the srun options directly, so a leading '-'
    // would be parsed by srun as one of its own options.
    if let ExecutionSpec::Exec(argv) = &execution
        && let Some(program) = argv.first()
        && program.starts_with('-')
    {
        bail!(
            "service '{service_name}' command starts with '{program}', which srun would parse as its own option; start the command with the program to run, and put srun options in slurm fields or extra_srun_args"
        );
    }

    Ok(execution)
}
