//! Literal launch environment shared by rendering and static analysis.
//!
//! This only resolves values explicitly injected by hpc-compose. Modules,
//! image entrypoints, login shells, and application startup can change them.

use std::collections::BTreeMap;

use crate::cluster::ClusterProfile;
use crate::planner::ExecutionSpec;
use crate::runtime_plan::RuntimeService;
use crate::spec::{SlurmConfig, SoftwareEnvConfig};

/// Launchers that start their own worker processes on each node and set the
/// workers' thread counts themselves.
pub(crate) const FRAMEWORK_LAUNCHERS: &[&str] = &[
    "torchrun",
    "torch.distributed.run",
    "torch.distributed.launch",
    "deepspeed",
    "accelerate launch",
    "horovodrun",
];

/// The framework launcher a command text uses, if any.
pub(crate) fn framework_launcher(text: &str) -> Option<&'static str> {
    FRAMEWORK_LAUNCHERS
        .iter()
        .find(|launcher| text.contains(*launcher))
        .copied()
}

/// Defaults hpc-compose adds first to every service's launch environment, so
/// three job-script anti-patterns cannot occur: threaded code that ignores
/// its CPU count (AP-D28), block-buffered Python output (AP-J23) and temporary
/// files on the node's shared `/tmp` (AP-I04). A value the spec or the
/// cluster profile's distributed environment sets for the same name wins,
/// and the default is then not emitted.
pub(crate) struct LaunchDefaults {
    /// `OMP_NUM_THREADS` for steps with more than one CPU per task, except
    /// framework launchers, which size their workers' threads.
    pub omp_threads: Option<u32>,
    /// `PYTHONUNBUFFERED=1`.
    pub python_unbuffered: bool,
    /// `TMPDIR` pointing at the job scratch directory when scratch is configured.
    pub scratch_tmpdir: bool,
}

impl LaunchDefaults {
    pub(crate) fn for_service(
        service: &RuntimeService,
        global: &SoftwareEnvConfig,
        slurm: &SlurmConfig,
        profile: Option<&ClusterProfile>,
    ) -> Self {
        let env = LaunchEnvironment::for_service(service, global, profile);
        let unset = |name: &str| env.value(name).is_none();
        let text = match &service.execution {
            ExecutionSpec::Exec(argv) => argv.join(" "),
            ExecutionSpec::Shell(script) => script.clone(),
            ExecutionSpec::ImageDefault => String::new(),
        };
        // cpus_per_gpu sizes CPUs per GPU, so the per-task count is unknown.
        let cpus = if service.slurm.cpus_per_gpu.is_some() {
            None
        } else {
            service.slurm.cpus_per_task.or(slurm.cpus_per_task)
        };
        Self {
            omp_threads: cpus.filter(|cpus| {
                *cpus > 1 && unset("OMP_NUM_THREADS") && framework_launcher(&text).is_none()
            }),
            python_unbuffered: unset("PYTHONUNBUFFERED"),
            scratch_tmpdir: slurm.scratch.is_some() && unset("TMPDIR"),
        }
    }

    /// Names the defaults set, for Pyxis `--container-env`.
    pub(crate) fn names(&self) -> Vec<String> {
        let mut names = Vec::new();
        if self.omp_threads.is_some() {
            names.push("OMP_NUM_THREADS".to_string());
        }
        if self.python_unbuffered {
            names.push("PYTHONUNBUFFERED".to_string());
        }
        if self.scratch_tmpdir {
            names.push("TMPDIR".to_string());
        }
        names
    }
}

pub(crate) fn distributed_helpers_enabled(service: &RuntimeService) -> bool {
    service.placement.nodes > 1
}

pub(crate) fn distributed_profile_env_for_service(
    cluster_profile: Option<&ClusterProfile>,
    service: &RuntimeService,
) -> Vec<(String, String)> {
    if !distributed_helpers_enabled(service) {
        return Vec::new();
    }
    let Some(profile) = cluster_profile else {
        return Vec::new();
    };
    profile
        .distributed
        .env
        .iter()
        .filter(|(name, _)| !service.environment.iter().any(|(key, _)| key == *name))
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

pub(crate) fn effective_software_env(
    global: &SoftwareEnvConfig,
    service: &SoftwareEnvConfig,
) -> BTreeMap<String, String> {
    let mut env = global.env.clone();
    env.extend(service.env.clone());
    env
}

/// The literal layers appended to the renderer's launch environment, in order.
pub(crate) struct LaunchEnvironment {
    pub profile: Vec<(String, String)>,
    pub service: Vec<(String, String)>,
    pub software: Vec<(String, String)>,
}

impl LaunchEnvironment {
    pub(crate) fn for_service(
        service: &RuntimeService,
        global: &SoftwareEnvConfig,
        profile: Option<&ClusterProfile>,
    ) -> Self {
        Self {
            profile: distributed_profile_env_for_service(profile, service),
            service: service.environment.clone(),
            software: effective_software_env(global, &service.slurm.software_env)
                .into_iter()
                .collect(),
        }
    }

    pub(crate) fn value(&self, name: &str) -> Option<&str> {
        self.profile
            .iter()
            .chain(&self.service)
            .chain(&self.software)
            .rev()
            .find(|(key, _)| key == name)
            .map(|(_, value)| value.as_str())
    }
}
