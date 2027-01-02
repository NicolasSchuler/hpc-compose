hpc_compose_dist_port() {
  local fixed=${1:-}
  local base=${2:-@DEFAULT_RDZV_PORT_BASE@}
  local span=${3:-@DEFAULT_RDZV_PORT_SPAN@}
  local offset=${4:-0}
  if [[ -n "$fixed" ]]; then
    printf '%s' "$fixed"
    return 0
  fi
  local job_digits=${SLURM_JOB_ID//[^0-9]/}
  if [[ -z "$job_digits" ]]; then
    job_digits=0
  fi
  printf '%s' $(( base + ((job_digits + offset) % span) ))
}
