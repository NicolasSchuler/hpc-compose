use crate::cluster::{ClusterProfile, DistributedProfile};
use crate::launch_environment::{distributed_helpers_enabled, distributed_profile_env_for_service};
use crate::runtime_plan::RuntimeService;
use crate::spec::{SlurmConfig, gres_gpu_count};

pub(super) const DIST_ENV_NAMES: &[&str] = &[
    "HPC_COMPOSE_DIST_MASTER_ADDR",
    "HPC_COMPOSE_DIST_MASTER_PORT",
    "HPC_COMPOSE_DIST_RDZV_ENDPOINT",
    "HPC_COMPOSE_DIST_NNODES",
    "HPC_COMPOSE_DIST_NODE_RANK",
    "HPC_COMPOSE_DIST_LOCAL_RANK",
    "HPC_COMPOSE_DIST_GLOBAL_RANK",
    "HPC_COMPOSE_DIST_NPROC_PER_NODE",
    "HPC_COMPOSE_DIST_WORLD_SIZE",
    "HPC_COMPOSE_DIST_HOSTFILE",
];

/// Launch-environment names exported for a service declaring
/// `x-slurm.parallelism`. Kept separate from `DIST_ENV_NAMES` because the
/// distributed helper family is gated on `nodes > 1`, whereas tensor/pipeline
/// sizes are emitted for single-node services too.
const PARALLELISM_ENV_NAMES: &[&str] = &["HPC_COMPOSE_TP_SIZE", "HPC_COMPOSE_PP_SIZE"];

pub(super) const DIST_SLURM_RANK_ENV_NAMES: &[&str] = &[
    "SLURM_LOCALID",
    "SLURM_NODEID",
    "SLURM_NTASKS",
    "SLURM_PROCID",
    "SLURM_STEP_NUM_TASKS",
    "SLURM_STEP_TASKS_PER_NODE",
    "SLURM_TASKS_PER_NODE",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DistributedRenderEnv {
    pub(super) enabled: bool,
    pub(super) nproc_per_node: u32,
    pub(super) profile_env: Vec<(String, String)>,
    pub(super) rdzv_port: Option<u16>,
    pub(super) rdzv_port_base: u16,
    pub(super) rdzv_port_span: u16,
}

/// Returns render-time distributed helper environment names for a service.
#[must_use]
pub fn distributed_environment_names_for_service(
    service: &RuntimeService,
    cluster_profile: Option<&ClusterProfile>,
) -> Vec<String> {
    if !distributed_helpers_enabled(service) {
        return Vec::new();
    }
    let mut names = DIST_ENV_NAMES
        .iter()
        .map(|name| (*name).to_string())
        .collect::<Vec<_>>();
    names.extend(
        distributed_profile_env_for_service(cluster_profile, service)
            .into_iter()
            .map(|(name, _)| name),
    );
    names.sort();
    names.dedup();
    names
}

/// Returns the tensor/pipeline parallelism env names a service injects.
///
/// Unlike [`distributed_environment_names_for_service`], this is not gated on
/// `nodes > 1`: `x-slurm.parallelism` exports `HPC_COMPOSE_TP_SIZE`/
/// `HPC_COMPOSE_PP_SIZE` for single-node services too. Returns an empty vector
/// when the service does not declare parallelism.
#[must_use]
pub fn parallelism_environment_names_for_service(service: &RuntimeService) -> Vec<String> {
    if service.slurm.parallelism.is_none() {
        return Vec::new();
    }
    PARALLELISM_ENV_NAMES
        .iter()
        .map(|name| (*name).to_string())
        .collect()
}

pub(super) fn distributed_render_env(
    service: &RuntimeService,
    slurm: &SlurmConfig,
    cluster_profile: Option<&ClusterProfile>,
) -> DistributedRenderEnv {
    let enabled = distributed_helpers_enabled(service);
    let default_profile = DistributedProfile::default();
    let profile = cluster_profile.map_or(&default_profile, |profile| &profile.distributed);
    DistributedRenderEnv {
        enabled,
        nproc_per_node: derive_nproc_per_node(service, slurm),
        profile_env: distributed_profile_env_for_service(cluster_profile, service),
        rdzv_port: profile.rdzv_port,
        rdzv_port_base: profile.effective_rdzv_port_base(),
        rdzv_port_span: profile.effective_rdzv_port_span(),
    }
}

pub(super) fn derive_nproc_per_node(service: &RuntimeService, slurm: &SlurmConfig) -> u32 {
    nproc_per_node_from_env(service)
        .or(service.slurm.gpus_per_node)
        .or(slurm.gpus_per_node)
        .or_else(|| service.slurm.gres.as_deref().and_then(gres_gpu_count))
        .or_else(|| slurm.gres.as_deref().and_then(gres_gpu_count))
        .or_else(|| gpus_evenly_per_node(service.slurm.gpus, service.placement.nodes))
        .or_else(|| gpus_evenly_per_node(slurm.gpus, service.placement.nodes))
        .or(service.placement.ntasks_per_node)
        .unwrap_or(1)
}

fn nproc_per_node_from_env(service: &RuntimeService) -> Option<u32> {
    ["HPC_COMPOSE_DIST_NPROC_PER_NODE", "NPROC_PER_NODE"]
        .into_iter()
        .find_map(|key| {
            service
                .environment
                .iter()
                .find(|(name, _)| name == key)
                .and_then(|(_, value)| value.parse::<u32>().ok())
                .filter(|value| *value > 0)
        })
}

fn gpus_evenly_per_node(gpus: Option<u32>, nodes: u32) -> Option<u32> {
    let gpus = gpus?;
    (nodes > 0 && gpus > 0 && gpus % nodes == 0).then_some(gpus / nodes)
}

pub(super) fn render_distributed_port_helper(out: &mut String) {
    let defaults = DistributedProfile::default();
    out.push_str("hpc_compose_dist_port() {\n");
    out.push_str("  local fixed=${1:-}\n");
    out.push_str(&format!(
        "  local base=${{2:-{}}}\n",
        defaults.effective_rdzv_port_base()
    ));
    out.push_str(&format!(
        "  local span=${{3:-{}}}\n",
        defaults.effective_rdzv_port_span()
    ));
    out.push_str("  local offset=${4:-0}\n");
    out.push_str("  if [[ -n \"$fixed\" ]]; then\n");
    out.push_str("    printf '%s' \"$fixed\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local job_digits=${SLURM_JOB_ID//[^0-9]/}\n");
    out.push_str("  if [[ -z \"$job_digits\" ]]; then\n");
    out.push_str("    job_digits=0\n");
    out.push_str("  fi\n");
    out.push_str("  printf '%s' $(( base + ((job_digits + offset) % span) ))\n");
    out.push_str("}\n\n");
}

pub(super) fn render_mpi_hostfile_helper(out: &mut String) {
    out.push_str("write_mpi_hostfile() {\n");
    out.push_str("  local hostfile=$1\n");
    out.push_str("  local nodelist=$2\n");
    out.push_str("  local slots=${3:-}\n");
    out.push_str("  local -a nodes=()\n");
    out.push_str("  local node\n");
    out.push_str("  mkdir -p \"$(dirname \"$hostfile\")\"\n");
    out.push_str("  : > \"$hostfile\"\n");
    out.push_str("  read -r -a nodes <<< \"$nodelist\"\n");
    out.push_str("  for node in \"${nodes[@]}\"; do\n");
    out.push_str("    [[ -z \"$node\" ]] && continue\n");
    out.push_str("    if [[ -n \"$slots\" ]]; then\n");
    out.push_str("      printf '%s slots=%s\\n' \"$node\" \"$slots\" >> \"$hostfile\"\n");
    out.push_str("    else\n");
    out.push_str("      printf '%s\\n' \"$node\" >> \"$hostfile\"\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}

pub(super) fn distributed_env_wrapper_body() -> String {
    r#"#!/bin/sh
set -u
if [ "$#" -eq 0 ]; then
  echo "distributed environment wrapper has no command to run" >&2
  exit 127
fi
hpc_compose_current_node() {
  if [ -n "${SLURMD_NODENAME:-}" ]; then
    printf '%s' "$SLURMD_NODENAME"
  elif [ -n "${HOSTNAME:-}" ]; then
    printf '%s' "$HOSTNAME"
  else
    hostname
  fi
}
hpc_compose_dist_node_rank() {
  current_node="$(hpc_compose_current_node)"
  rank=0
  for node in ${HPC_COMPOSE_SERVICE_NODELIST:-}; do
    if [ "$node" = "$current_node" ]; then
      printf '%s' "$rank"
      return 0
    fi
    rank=$((rank + 1))
  done
  printf '%s' "${SLURM_NODEID:-0}"
}
export HPC_COMPOSE_DIST_NODE_RANK="${HPC_COMPOSE_DIST_NODE_RANK:-$(hpc_compose_dist_node_rank)}"
export HPC_COMPOSE_DIST_LOCAL_RANK="${HPC_COMPOSE_DIST_LOCAL_RANK:-${SLURM_LOCALID:-0}}"
export HPC_COMPOSE_DIST_GLOBAL_RANK="${HPC_COMPOSE_DIST_GLOBAL_RANK:-${SLURM_PROCID:-0}}"
exec "$@"
"#
    .to_string()
}

pub(super) fn distributed_rank_task_prolog_body() -> String {
    r#"#!/bin/sh
set -u
hpc_compose_current_node() {
  if [ -n "${SLURMD_NODENAME:-}" ]; then
    printf '%s' "$SLURMD_NODENAME"
  elif [ -n "${HOSTNAME:-}" ]; then
    printf '%s' "$HOSTNAME"
  else
    hostname
  fi
}
hpc_compose_dist_node_rank() {
  current_node="$(hpc_compose_current_node)"
  rank=0
  for node in ${HPC_COMPOSE_SERVICE_NODELIST:-}; do
    if [ "$node" = "$current_node" ]; then
      printf '%s' "$rank"
      return 0
    fi
    rank=$((rank + 1))
  done
  printf '%s' "${SLURM_NODEID:-0}"
}
printf 'export HPC_COMPOSE_DIST_NODE_RANK=%s\n' "${HPC_COMPOSE_DIST_NODE_RANK:-$(hpc_compose_dist_node_rank)}"
printf 'export HPC_COMPOSE_DIST_LOCAL_RANK=%s\n' "${HPC_COMPOSE_DIST_LOCAL_RANK:-${SLURM_LOCALID:-0}}"
printf 'export HPC_COMPOSE_DIST_GLOBAL_RANK=%s\n' "${HPC_COMPOSE_DIST_GLOBAL_RANK:-${SLURM_PROCID:-0}}"
"#
    .to_string()
}

pub(super) fn mpi_hostfile_slots(service: &RuntimeService) -> Option<u32> {
    if let Some(ntasks_per_node) = service.placement.ntasks_per_node {
        return Some(ntasks_per_node);
    }
    if service.placement.nodes == 1 {
        return service.placement.ntasks;
    }
    None
}
