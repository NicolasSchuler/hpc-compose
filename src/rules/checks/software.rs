//! Catalog-coded checks over the software environment and data paths:
//! `x-env.modules`, environment maps, volumes, and the commands' interpreter.

use std::collections::BTreeMap;

use super::{execution_text, service_env, warn};
use crate::findings::LintFinding;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::spec::{RuntimeBackend, SoftwareEnvConfig};

/// Module families of which a job should load only one.
const MPI_MODULE_FAMILIES: &[&str] = &[
    "openmpi",
    "mpich",
    "mvapich",
    "mvapich2",
    "intel-mpi",
    "impi",
    "cray-mpich",
    "hpcx",
];
/// Host paths that expose the node's system state when bind-mounted.
const SENSITIVE_HOST_ROOTS: &[&str] = &["/etc", "/proc", "/sys", "/dev", "/root", "/run", "/var"];
/// Paths under the sensitive roots that container and MPI integrations
/// legitimately bind (Slurm and munge configuration, fabric devices, shared
/// memory, name resolution and identity files).
const ALLOWED_SYSTEM_PATHS: &[&str] = &[
    "/etc/slurm",
    "/etc/munge",
    "/run/munge",
    "/var/run/munge",
    "/var/spool/slurm",
    "/var/spool/slurmd",
    "/dev/infiniband",
    "/dev/shm",
    "/etc/hosts",
    "/etc/passwd",
    "/etc/group",
    "/etc/nsswitch.conf",
    "/etc/resolv.conf",
    "/etc/localtime",
    "/etc/ssl",
    "/etc/pki",
    "/etc/libibverbs.d",
    "/etc/rdma",
];
/// Path segments that name shared code, datasets or model weights, which jobs
/// read but should not modify.
const SHARED_DATA_SEGMENTS: &[&str] = &["code", "dataset", "datasets", "models"];
/// Variables the generated batch script defines at top level; top-level
/// `x-env.env` is exported in that shell, so equal names overwrite them.
/// `generated_shell_variables_are_listed` keeps this list in step with the renderer.
pub(super) const RENDERER_SHELL_VARIABLES: &[&str] = &[
    "ALLOCATION_DIR",
    "ALLOCATION_NODES",
    "ATTEMPT",
    "BACKEND",
    "CACHE_ROOT",
    "CLEANING_UP",
    "IS_RESUME",
    "JOB_EXIT_CODE",
    "JOB_ROOT",
    "JOB_STATUS",
    "LOG_DIR",
    "NODELIST_FILE",
    "PRIMARY_NODE_FILE",
    "RECEIVED_SIGNAL",
    "RESUME_COMPOSE_NAME",
    "RESUME_CONTAINER_PATH",
    "RESUME_ENABLED",
    "RESUME_HOST_PATH",
    "RUNTIME_CACHE_CLEANUP_POLICY",
    "STATE_FILE",
    "SUPERVISOR_PID",
    "WAIT_HELPER_EXIT_STATUS",
    "WAIT_HELPER_EXITED",
];
/// Renderer variable families defined per service (`SERVICE_PIDS`, ...).
const RENDERER_SHELL_PREFIXES: &[&str] = &["SERVICE_", "METRICS_", "SCRATCH_", "STAGE_"];
/// Frameworks in images or commands that download models into a cache under
/// `$HOME` by default.
const CACHE_HEAVY_FRAMEWORKS: &[&str] =
    &["transformers", "vllm", "huggingface", "diffusers", "sglang"];
const FRAMEWORK_CACHE_VARIABLES: &[&str] = &[
    "HF_HOME",
    "HF_HUB_CACHE",
    "TRANSFORMERS_CACHE",
    "TORCH_HOME",
    "XDG_CACHE_HOME",
];

pub(super) fn check(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    modules(plan, findings);
    spack_paths(plan, findings);
    volumes(plan, findings);
    reserved_environment(plan, findings);
    framework_caches(plan, findings);
}

fn module_scopes(plan: &RuntimePlan) -> Vec<(Option<&str>, String, &SoftwareEnvConfig)> {
    let mut scopes = vec![(None, "x-env".to_string(), &plan.slurm.software_env)];
    scopes.extend(plan.ordered_services.iter().map(|service| {
        (
            Some(service.name.as_str()),
            format!("services.{}.x-env", service.name),
            &service.slurm.software_env,
        )
    }));
    scopes
}

/// Module name and version of a `module load` entry (`gcc/13.2`, `py@3.11`).
fn split_module(entry: &str) -> (&str, Option<&str>) {
    entry
        .split_once(['/', '@'])
        .map_or((entry, None), |(name, version)| (name, Some(version)))
}

/// AP-H02 (no purge before loading on the host backend), AP-H05 (`cpe/`
/// after other Cray PE modules), AP-H06 (two MPI families, or one module in
/// two versions) and AP-H13 (no version).
fn modules(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let export_none = crate::spec::raw_options(&plan.slurm.submit_args, false)
        .iter()
        .any(|option| {
            option.flag == "--export"
                && option
                    .value
                    .as_deref()
                    .is_some_and(|value| value.eq_ignore_ascii_case("NONE"))
        });
    let global = &plan.slurm.software_env.modules;
    for (service, scope, env) in module_scopes(plan) {
        let modules = &env.modules;
        let field = format!("{scope}.modules.load");
        let purged = modules.purge || (service.is_some() && global.purge);
        if plan.runtime.backend == RuntimeBackend::Host
            && !modules.load.is_empty()
            && !purged
            && !export_none
        {
            findings.push(warn(
                "AP-H02",
                format!("{field} loads modules on top of whatever the submitting shell had loaded, because nothing purges first"),
                service,
                field.clone(),
                "Set modules.purge: true so the job builds its environment from a clean state.",
            ));
        }
        let mut cray_seen = false;
        for entry in &modules.load {
            let lower = entry.to_ascii_lowercase();
            if lower.starts_with("cpe/") && cray_seen {
                findings.push(warn(
                    "AP-H05",
                    format!("{field} loads {entry} after other Cray PE modules, which it then resets to its own defaults"),
                    service,
                    field.clone(),
                    "Load cpe/<version> first, before PrgEnv-*, craype-* and cray-* modules.",
                ));
            }
            cray_seen |= ["prgenv-", "craype-", "cray-"]
                .iter()
                .any(|prefix| lower.starts_with(prefix));
            if split_module(entry).1.is_none() {
                findings.push(warn(
                    "AP-H13",
                    format!("{field} loads {entry} without a version, so the site default decides which version runs"),
                    service,
                    field.clone(),
                    "Name the version (for example gcc/13.2.0) so runs stay reproducible when the default changes.",
                ));
            }
        }
        // Conflicts are judged on the list each step sees: global, then
        // service, unless the service purges the global modules first.
        let effective = match service {
            Some(_) if modules.purge => modules.load.iter().collect::<Vec<_>>(),
            Some(_) => global.load.iter().chain(&modules.load).collect(),
            None => global.load.iter().collect(),
        };
        let mut versions: BTreeMap<String, Vec<&str>> = BTreeMap::new();
        let mut families = Vec::new();
        for entry in &effective {
            let (name, version) = split_module(entry);
            let name = name.to_ascii_lowercase();
            if let Some(version) = version {
                versions.entry(name.clone()).or_default().push(version);
            }
            if MPI_MODULE_FAMILIES.contains(&name.as_str()) && !families.contains(&name) {
                families.push(name);
            }
        }
        let duplicate = versions
            .iter()
            .find(|(_, versions)| versions.len() > 1 && versions.iter().any(|v| *v != versions[0]))
            .map(|(name, versions)| format!("{name} in versions {}", versions.join(" and ")));
        let conflict = duplicate.or_else(|| {
            (families.len() > 1).then(|| format!("the MPI libraries {}", families.join(" and ")))
        });
        if let Some(conflict) = conflict
            && (service.is_none() || !modules.load.is_empty())
        {
            findings.push(warn(
                "AP-H06",
                format!("{field} loads {conflict}, which conflict"),
                service,
                field.clone(),
                "Load one module of each family; swap or unload the default before loading an alternative.",
            ));
        }
    }
}

/// A Spack install prefix: a path segment ending in `-<32-character hash>`.
pub(super) fn spack_install_path(value: &str) -> bool {
    value.contains("spack")
        && value.split('/').any(|segment| {
            segment.rsplit_once('-').is_some_and(|(_, hash)| {
                hash.len() == 32
                    && hash
                        .chars()
                        .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit())
            })
        })
}

/// AP-J17: hash-bearing Spack install prefixes written into the spec.
fn spack_paths(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let mut values = Vec::new();
    if let Some(spack) = &plan.slurm.software_env.spack {
        values.push((None, "x-env.spack.view".to_string(), spack.view.clone()));
    }
    values.extend(
        plan.slurm
            .software_env
            .env
            .iter()
            .map(|(key, value)| (None, format!("x-env.env.{key}"), value.clone())),
    );
    for service in &plan.ordered_services {
        let name = Some(service.name.as_str());
        values.extend(service.volumes.iter().map(|volume| {
            (
                name,
                format!("services.{}.volumes", service.name),
                volume.clone(),
            )
        }));
        values.extend(service_env(service).map(|(key, value)| {
            (
                name,
                format!("services.{}.environment.{key}", service.name),
                value.to_string(),
            )
        }));
        if let Some(text) = execution_text(service) {
            values.push((name, format!("services.{}.command", service.name), text));
        }
    }
    for (service, field, value) in values {
        if spack_install_path(&value) {
            findings.push(warn(
                "AP-J17",
                format!("{field} names a Spack install prefix with its build hash, which changes whenever the package is rebuilt"),
                service,
                field,
                "Load the package as a module, or point x-env.spack.view at a Spack view.",
            ));
        }
    }
}

/// Host side of a `host:container[:mode]` volume and whether it is read-only.
fn volume_parts(volume: &str) -> (&str, bool) {
    let parts = volume.split(':').collect::<Vec<_>>();
    let read_only = parts.len() >= 3 && parts[parts.len() - 1] == "ro";
    (parts[0], read_only)
}

fn under(path: &str, root: &str) -> bool {
    path == root || path.starts_with(&format!("{root}/"))
}

/// AP-H39 (system paths bind-mounted into the container) and AP-H40 (shared
/// code or datasets mounted writable).
fn volumes(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for service in &plan.ordered_services {
        let mut mounts = service
            .volumes
            .iter()
            .map(|volume| {
                (
                    format!("services.{}.volumes", service.name),
                    volume.as_str(),
                )
            })
            .collect::<Vec<_>>();
        if let Some(host_mpi) = service
            .slurm
            .mpi
            .as_ref()
            .and_then(|mpi| mpi.host_mpi.as_ref())
        {
            mounts.extend(host_mpi.bind_paths.iter().map(|path| {
                (
                    format!("services.{}.x-slurm.mpi.host_mpi.bind_paths", service.name),
                    path.as_str(),
                )
            }));
        }
        for (field, volume) in mounts {
            let (host, read_only) = volume_parts(volume);
            let host = host.trim_end_matches('/');
            let host = if host.is_empty() { "/" } else { host };
            let sensitive = host == "/"
                || host.ends_with("docker.sock")
                || (SENSITIVE_HOST_ROOTS.iter().any(|root| under(host, root))
                    && !ALLOWED_SYSTEM_PATHS
                        .iter()
                        .any(|allowed| under(host, allowed)));
            if sensitive {
                findings.push(warn(
                    "AP-H39",
                    format!("{field} binds the host path {host} into the container, exposing the node's system state"),
                    Some(&service.name),
                    field.clone(),
                    "Bind only the code and data directories the service needs.",
                ));
            } else if !read_only
                && field.ends_with(".volumes")
                && host
                    .split('/')
                    .any(|segment| SHARED_DATA_SEGMENTS.contains(&segment))
            {
                findings.push(warn(
                    "AP-H40",
                    format!(
                        "{field} mounts {host}, which looks like shared code or data, writable"
                    ),
                    Some(&service.name),
                    field.clone(),
                    "Append :ro to mounts of shared code and datasets.",
                ));
            }
        }
    }
}

pub(super) fn renderer_owned(key: &str) -> bool {
    RENDERER_SHELL_VARIABLES.contains(&key)
        || RENDERER_SHELL_PREFIXES
            .iter()
            .any(|prefix| key.starts_with(prefix))
}

/// AP-J10: environment keys that collide with variables hpc-compose or
/// Enroot own.
fn reserved_environment(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    for key in plan.slurm.software_env.env.keys() {
        if renderer_owned(key) || key.starts_with("HPC_COMPOSE_") || key.starts_with("ENROOT_") {
            findings.push(warn(
                "AP-J10",
                format!("x-env.env.{key} is exported in the generated batch script, where {key} is a variable hpc-compose or Enroot owns"),
                None,
                format!("x-env.env.{key}"),
                "Rename the variable (a project prefix such as MYAPP_ avoids collisions).",
            ));
        }
    }
    for service in &plan.ordered_services {
        let service_keys = service
            .environment
            .iter()
            .map(|(key, _)| ("environment", key.as_str()))
            .chain(
                service
                    .slurm
                    .software_env
                    .env
                    .keys()
                    .map(|key| ("x-env.env", key.as_str())),
            );
        for (source, key) in service_keys {
            let shell = source == "x-env.env" && renderer_owned(key);
            if shell || key.starts_with("HPC_COMPOSE_") || key.starts_with("ENROOT_") {
                findings.push(warn(
                    "AP-J10",
                    format!("services.{}.{source}.{key} overrides a variable hpc-compose or Enroot sets for the service", service.name),
                    Some(&service.name),
                    format!("services.{}.{source}.{key}", service.name),
                    "Rename the variable (a project prefix such as MYAPP_ avoids collisions).",
                ));
            }
        }
    }
}

fn mentions_any(service: &RuntimeService, names: &[&str]) -> bool {
    let text = execution_text(service).unwrap_or_default();
    service_env(service).any(|(key, _)| names.contains(&key))
        || names.iter().any(|name| text.contains(name))
}

/// AP-I05: framework images or commands without a cache location, so caches
/// land in `$HOME`.
fn framework_caches(plan: &RuntimePlan, findings: &mut Vec<LintFinding>) {
    let staged_hf = plan.slurm.stage_in.iter().any(|entry| entry.hf.is_some());
    for service in &plan.ordered_services {
        let haystack = format!(
            "{} {}",
            service.runtime_image.display(),
            execution_text(service).unwrap_or_default()
        )
        .to_ascii_lowercase();
        let framework = CACHE_HEAVY_FRAMEWORKS
            .iter()
            .find(|name| haystack.contains(*name))
            .copied()
            .or(staged_hf.then_some("huggingface"));
        if let Some(framework) = framework
            && !mentions_any(service, FRAMEWORK_CACHE_VARIABLES)
        {
            findings.push(warn(
                "AP-I05",
                format!("service '{}' runs {framework}, but sets no cache location (HF_HOME, TORCH_HOME, ...), so model and dataset caches land in $HOME", service.name),
                Some(&service.name),
                format!("services.{}.environment", service.name),
                "Point HF_HOME (and TORCH_HOME) at scratch or the project's shared cache in the service environment.",
            ));
        }
    }
}
