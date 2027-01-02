//! MPI/fabric smoke plan construction, check selection, shell probe rendering,
//! and probe result parsing.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context, Result, bail};
use hpc_compose::cluster::{MpiInstallationProfile, mpi_type_compatible_with_profile};
use hpc_compose::planner::ExecutionSpec;
use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService};
use hpc_compose::spec::{MpiProfile, ServiceFailurePolicy, SlurmConfig};

use crate::commands::doctor::checks::service_not_found_message;
use crate::mpi_util::{preferred_mpi_type_description, resolved_rank_count};
use crate::output::doctor::{SmokeCheckRecord, SmokeCheckStatus};

/// Shared shell probe functions for MPI rank-environment and mpi4py checks.
const MPI_PROBE_BASH: &str = include_str!("mpi_probe.bash");
/// Fabric-specific shell probe functions (NCCL, UCX/IB, OFI).
const FABRIC_PROBES_BASH: &str = include_str!("fabric_probes.bash");

/// Probe exited because Slurm/PMI rank count could not be determined.
pub(super) const EXIT_RANK_COUNT_UNKNOWN: u8 = 17;
/// Probe exited because launched rank count did not match `expected_ranks`.
pub(super) const EXIT_RANK_COUNT_MISMATCH: u8 = 18;
/// Probe exited because `MPI.COMM_WORLD.Get_size()` did not match `expected_ranks`.
pub(super) const EXIT_MPI4PY_SIZE_MISMATCH: u8 = 19;
/// Probe exited because the `mpi4py` allreduce verification sum did not match.
pub(super) const EXIT_MPI4PY_ALLREDUCE_MISMATCH: u8 = 20;
/// Sentinel exit code emitted by the Python helper when `mpi4py` is not installed.
pub(super) const EXIT_MPI4PY_MISSING: u8 = 77;
/// Probe exited because an explicitly requested NCCL check lacked `all_reduce_perf`.
pub(super) const EXIT_NCCL_TOOL_MISSING: u8 = 31;
/// Probe exited because an explicitly requested UCX check lacked diagnostic binaries.
pub(super) const EXIT_UCX_TOOL_MISSING: u8 = 32;
/// Probe exited because an explicitly requested OFI check lacked `fi_info`.
pub(super) const EXIT_OFI_TOOL_MISSING: u8 = 33;

pub(super) fn mpi_profile_warnings(
    profile: Option<MpiProfile>,
    requested_mpi_type: &str,
    advertised_mpi_types: &[String],
    discovered_mpi_installations: &[MpiInstallationProfile],
) -> Vec<String> {
    let Some(profile) = profile else {
        return Vec::new();
    };
    let mut warnings = Vec::new();
    if !mpi_type_compatible_with_profile(profile, requested_mpi_type) {
        warnings.push(format!(
            "profile '{}' usually expects {}, but slurm.mpi.type='{requested_mpi_type}' was requested",
            profile.as_str(),
            preferred_mpi_type_description(profile)
        ));
    }
    if !advertised_mpi_types.is_empty()
        && !advertised_mpi_types
            .iter()
            .any(|value| value == requested_mpi_type)
    {
        warnings.push(format!(
            "requested MPI type '{requested_mpi_type}' was not advertised by srun --mpi=list"
        ));
    }
    if !discovered_mpi_installations.is_empty()
        && discovered_mpi_installations
            .iter()
            .all(|install| install.implementation != profile.implementation())
    {
        warnings.push(format!(
            "no discovered MPI installation matches profile '{}'",
            profile.as_str()
        ));
    }
    warnings
}

pub(super) fn parse_smoke_check_status(value: &str) -> Option<SmokeCheckStatus> {
    match value {
        "passed" => Some(SmokeCheckStatus::Passed),
        "failed" => Some(SmokeCheckStatus::Failed),
        "skipped" => Some(SmokeCheckStatus::Skipped),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum FabricCheck {
    Mpi,
    Nccl,
    Ucx,
    Ofi,
}

impl FabricCheck {
    fn parse(value: &str) -> Result<Self> {
        match value {
            "mpi" => Ok(Self::Mpi),
            "nccl" => Ok(Self::Nccl),
            "ucx" => Ok(Self::Ucx),
            "ofi" => Ok(Self::Ofi),
            other => bail!(
                "unknown fabric smoke check '{other}'; use auto, mpi, nccl, ucx, ofi, or a comma-separated list"
            ),
        }
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Mpi => "mpi",
            Self::Nccl => "nccl",
            Self::Ucx => "ucx",
            Self::Ofi => "ofi",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum FabricCheckSelection {
    Auto,
    Explicit(BTreeSet<FabricCheck>),
}

impl FabricCheckSelection {
    pub(super) fn parse(raw: Option<&str>) -> Result<Self> {
        let Some(raw) = raw.map(str::trim).filter(|value| !value.is_empty()) else {
            return Ok(Self::Auto);
        };
        if raw == "auto" {
            return Ok(Self::Auto);
        }
        let mut checks = BTreeSet::new();
        for item in raw.split(',') {
            let trimmed = item.trim();
            if trimmed.is_empty() {
                bail!("fabric smoke checks must not contain empty entries");
            }
            if trimmed == "auto" {
                bail!("fabric smoke check 'auto' cannot be combined with explicit checks");
            }
            checks.insert(FabricCheck::parse(trimmed)?);
        }
        Ok(Self::Explicit(checks))
    }

    pub(super) fn resolve(
        &self,
        service: &RuntimeService,
        plan: &RuntimePlan,
    ) -> ResolvedFabricChecks {
        match self {
            Self::Auto => {
                let mut checks = vec![FabricCheck::Mpi, FabricCheck::Ucx, FabricCheck::Ofi];
                let nccl_required = gpu_resources_requested(service, plan);
                if nccl_required {
                    checks.insert(1, FabricCheck::Nccl);
                }
                ResolvedFabricChecks {
                    checks,
                    explicit_nccl: false,
                    explicit_ucx: false,
                    explicit_ofi: false,
                    nccl_enabled_without_gpu: false,
                }
            }
            Self::Explicit(values) => {
                let checks = values.iter().copied().collect::<Vec<_>>();
                ResolvedFabricChecks {
                    checks,
                    explicit_nccl: values.contains(&FabricCheck::Nccl),
                    explicit_ucx: values.contains(&FabricCheck::Ucx),
                    explicit_ofi: values.contains(&FabricCheck::Ofi),
                    nccl_enabled_without_gpu: values.contains(&FabricCheck::Nccl)
                        && !gpu_resources_requested(service, plan),
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct ResolvedFabricChecks {
    pub(super) checks: Vec<FabricCheck>,
    pub(super) explicit_nccl: bool,
    pub(super) explicit_ucx: bool,
    pub(super) explicit_ofi: bool,
    pub(super) nccl_enabled_without_gpu: bool,
}

impl ResolvedFabricChecks {
    pub(super) fn label(&self) -> String {
        self.checks
            .iter()
            .map(|check| check.name())
            .collect::<Vec<_>>()
            .join(", ")
    }
}

pub(super) fn select_mpi_service<'a>(
    plan: &'a RuntimePlan,
    requested: Option<&str>,
) -> Result<&'a RuntimeService> {
    if let Some(name) = requested {
        let service = plan
            .ordered_services
            .iter()
            .find(|service| service.name == name)
            .with_context(|| service_not_found_message(plan, name, "the compose plan"))?;
        if service.slurm.mpi.is_none() {
            bail!("service '{name}' does not define slurm.mpi");
        }
        return Ok(service);
    }

    let services = plan
        .ordered_services
        .iter()
        .filter(|service| service.slurm.mpi.is_some())
        .collect::<Vec<_>>();
    match services.as_slice() {
        [service] => Ok(*service),
        [] => bail!("doctor mpi-smoke requires at least one service with slurm.mpi"),
        _ => bail!(
            "doctor mpi-smoke found multiple MPI services; pass --service with one of: {}",
            services
                .iter()
                .map(|service| service.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

pub(super) fn build_mpi_smoke_plan(
    plan: &RuntimePlan,
    service_name: &str,
    expected_ranks: u32,
) -> Result<RuntimePlan> {
    build_smoke_plan(
        plan,
        service_name,
        "mpi-smoke",
        mpi_smoke_shell(expected_ranks),
    )
}

pub(super) fn build_fabric_smoke_plan(
    plan: &RuntimePlan,
    service_name: &str,
    expected_ranks: u32,
    checks: &ResolvedFabricChecks,
) -> Result<RuntimePlan> {
    build_smoke_plan(
        plan,
        service_name,
        "fabric-smoke",
        fabric_smoke_shell(expected_ranks, checks),
    )
}

fn build_smoke_plan(
    plan: &RuntimePlan,
    service_name: &str,
    suffix: &str,
    shell: String,
) -> Result<RuntimePlan> {
    let service = plan
        .ordered_services
        .iter()
        .find(|service| service.name == service_name)
        .with_context(|| service_not_found_message(plan, service_name, "the runtime plan"))?;
    let mut smoke_service = service.clone();
    smoke_service.execution = ExecutionSpec::Shell(shell);
    smoke_service.working_dir = None;
    smoke_service.depends_on = Vec::new();
    smoke_service.readiness = None;
    smoke_service.failure_policy = ServiceFailurePolicy::default();
    smoke_service.slurm.prologue = None;
    smoke_service.slurm.epilogue = None;
    smoke_service.slurm.scratch = None;

    let smoke_slurm = SlurmConfig {
        job_name: Some(format!("{}-{suffix}", plan.name)),
        partition: plan.slurm.partition.clone(),
        account: plan.slurm.account.clone(),
        qos: plan.slurm.qos.clone(),
        reservation: plan.slurm.reservation.clone(),
        licenses: plan.slurm.licenses.clone(),
        time: plan.slurm.time.clone(),
        nodes: plan.slurm.nodes,
        ntasks: plan.slurm.ntasks,
        ntasks_per_node: plan.slurm.ntasks_per_node,
        cpus_per_task: plan.slurm.cpus_per_task,
        mem: plan.slurm.mem.clone(),
        gres: plan.slurm.gres.clone(),
        gpus: plan.slurm.gpus,
        gpus_per_node: plan.slurm.gpus_per_node,
        gpus_per_task: plan.slurm.gpus_per_task,
        cpus_per_gpu: plan.slurm.cpus_per_gpu,
        mem_per_gpu: plan.slurm.mem_per_gpu.clone(),
        gpu_bind: plan.slurm.gpu_bind.clone(),
        cpu_bind: plan.slurm.cpu_bind.clone(),
        mem_bind: plan.slurm.mem_bind.clone(),
        distribution: plan.slurm.distribution.clone(),
        hint: plan.slurm.hint.clone(),
        constraint: plan.slurm.constraint.clone(),
        ..SlurmConfig::default()
    };
    Ok(RuntimePlan {
        name: format!("{}-{suffix}", plan.name),
        cache_dir: plan.cache_dir.clone(),
        runtime: plan.runtime.clone(),
        slurm: smoke_slurm,
        ordered_services: vec![smoke_service],
    })
}

pub(super) fn mpi_expected_ranks(service: &RuntimeService) -> u32 {
    service
        .slurm
        .mpi
        .as_ref()
        .and_then(|mpi| mpi.expected_ranks)
        .unwrap_or_else(|| resolved_rank_count(service))
}

fn mpi_probe_preamble(expected_ranks: u32) -> String {
    format!(
        "expected_ranks={expected_ranks}\n\
         EXIT_RANK_COUNT_UNKNOWN={EXIT_RANK_COUNT_UNKNOWN}\n\
         EXIT_RANK_COUNT_MISMATCH={EXIT_RANK_COUNT_MISMATCH}\n\
         EXIT_MPI4PY_SIZE_MISMATCH={EXIT_MPI4PY_SIZE_MISMATCH}\n\
         EXIT_MPI4PY_ALLREDUCE_MISMATCH={EXIT_MPI4PY_ALLREDUCE_MISMATCH}\n\
         EXIT_MPI4PY_MISSING={EXIT_MPI4PY_MISSING}\n"
    )
}

pub(super) fn mpi_smoke_shell(expected_ranks: u32) -> String {
    let mut body = mpi_probe_preamble(expected_ranks);
    body.push_str(MPI_PROBE_BASH);
    body.push_str("run_mpi_smoke_check \"$expected_ranks\" 0\n");
    body
}

pub(super) fn fabric_smoke_shell(expected_ranks: u32, checks: &ResolvedFabricChecks) -> String {
    let mut body = mpi_probe_preamble(expected_ranks);
    body.push_str(&format!(
        "EXIT_NCCL_TOOL_MISSING={EXIT_NCCL_TOOL_MISSING}\n\
         EXIT_UCX_TOOL_MISSING={EXIT_UCX_TOOL_MISSING}\n\
         EXIT_OFI_TOOL_MISSING={EXIT_OFI_TOOL_MISSING}\n"
    ));
    body.push_str(MPI_PROBE_BASH);
    body.push_str(FABRIC_PROBES_BASH);
    for check in &checks.checks {
        match check {
            FabricCheck::Mpi => body.push_str("run_mpi_smoke_check \"$expected_ranks\" 1\n"),
            FabricCheck::Nccl => {
                if checks.nccl_enabled_without_gpu {
                    body.push_str(
                        "echo \"WARN: explicit NCCL check requested without declared GPU resources\" >&2\n",
                    );
                }
                body.push_str(&format!(
                    "run_nccl_smoke_check {}\n",
                    if checks.explicit_nccl { "1" } else { "0" }
                ));
            }
            FabricCheck::Ucx => body.push_str(&format!(
                "run_ucx_smoke_check {}\n",
                if checks.explicit_ucx { "1" } else { "0" }
            )),
            FabricCheck::Ofi => body.push_str(&format!(
                "run_ofi_smoke_check {}\n",
                if checks.explicit_ofi { "1" } else { "0" }
            )),
        }
    }
    body
}

pub(super) fn gpu_resources_requested(service: &RuntimeService, plan: &RuntimePlan) -> bool {
    let has_gpu_gres = |gres: Option<&str>| {
        gres.is_some_and(|value| {
            value
                .split(',')
                .any(|part| part.trim_start().starts_with("gpu"))
        })
    };
    service.slurm.gpus.is_some()
        || has_gpu_gres(service.slurm.gres.as_deref())
        || service.slurm.gpus_per_node.is_some()
        || service.slurm.gpus_per_task.is_some()
        || service.slurm.cpus_per_gpu.is_some()
        || service.slurm.mem_per_gpu.is_some()
        || plan.slurm.gpus.is_some()
        || has_gpu_gres(plan.slurm.gres.as_deref())
        || plan.slurm.gpus_per_node.is_some()
        || plan.slurm.gpus_per_task.is_some()
        || plan.slurm.cpus_per_gpu.is_some()
        || plan.slurm.mem_per_gpu.is_some()
}

pub(super) fn parse_smoke_check_records(log: &str) -> Vec<SmokeCheckRecord> {
    log.lines()
        .filter_map(|line| {
            let rest = line.strip_prefix("HPC_COMPOSE_SMOKE_CHECK\t")?;
            let mut parts = rest.splitn(3, '\t');
            let name = parts.next()?.to_string();
            let status = parse_smoke_check_status(parts.next()?)?;
            let reason = parts.next().unwrap_or_default().to_string();
            Some(SmokeCheckRecord {
                name,
                status,
                reason,
                stdout: String::new(),
                stderr: String::new(),
            })
        })
        .collect()
}

/// Redacts `services.<svc>.slurm.mpi.host_mpi.env` values before they are printed in text
/// or JSON doctor output: sensitive-looking keys and values matching a resolved
/// secret become `<redacted>`, while the declared order is preserved.
pub(super) fn redacted_host_mpi_env(
    pairs: Vec<(String, String)>,
    secret_values: &BTreeSet<String>,
) -> Vec<(String, String)> {
    let map = pairs.iter().cloned().collect::<BTreeMap<_, _>>();
    let redacted = crate::redaction::redact_env_map(&map, secret_values, false);
    pairs
        .into_iter()
        .map(|(key, value)| {
            let value = redacted.get(&key).cloned().unwrap_or(value);
            (key, value)
        })
        .collect()
}
