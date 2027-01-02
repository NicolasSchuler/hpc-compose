# @stage_common_helpers@

scratch_requires_node_fanout() {
  [[ "${SCRATCH_SCOPE:-}" == "node_local" ]] || return 1
  [[ "${BACKEND:-slurm}" == "slurm" ]] || return 1
  (( ${HPC_COMPOSE_NODE_COUNT:-1} > 1 ))
}

run_scratch_command_on_each_node() {
  local command=$1
  srun --nodes="$HPC_COMPOSE_NODE_COUNT" --ntasks="$HPC_COMPOSE_NODE_COUNT" --ntasks-per-node=1 bash -lc "$command" bash "$owned_scratch_path"
}

init_scratch() {
  [[ -n "${owned_scratch_path:-}" ]] || return 0
  if scratch_requires_node_fanout; then
    # shellcheck disable=SC2016
    run_scratch_command_on_each_node 'mkdir -p -- "$1"'
  else
    mkdir -p -- "$owned_scratch_path"
  fi
}

# @stage_in_current_helper@

write_stage_in_node_script() {
  local script_name=${1:-stage-in-node.sh}
  local script_path="$JOB_TMP/$script_name"
  printf '#!/bin/bash\nset -euo pipefail\n' > "$script_path" || return $?
  declare -p STAGE_IN_FROM STAGE_IN_TO STAGE_IN_MODES >> "$script_path" || return $?
  cat >> "$script_path" <<'HPC_COMPOSE_STAGE_IN_NODE' || return $?
SCRATCH_CONTAINER_PATH=$1
SCRATCH_HOST_PATH=$2
# @stage_common_helpers@

# @stage_in_current_helper@

stage_in_paths_on_current_node
HPC_COMPOSE_STAGE_IN_NODE
  printf '%s' "$script_path"
}

stage_in_paths() {
  (( ${#STAGE_IN_FROM[@]} > 0 )) || return 0
  local script_name=${1:-stage-in-node.sh}
  if scratch_requires_node_fanout; then
    local stage_in_node_script
    stage_in_node_script=$(write_stage_in_node_script "$script_name") || return $?
    srun --nodes="$HPC_COMPOSE_NODE_COUNT" --ntasks="$HPC_COMPOSE_NODE_COUNT" --ntasks-per-node=1 bash "$stage_in_node_script" "$SCRATCH_CONTAINER_PATH" "$SCRATCH_HOST_PATH"
  else
    stage_in_paths_on_current_node
  fi
}

# @stage_out_current_helper@

write_stage_out_node_script() {
  local script_path="$JOB_TMP/stage-out-node.sh"
  printf '#!/bin/bash\nset -euo pipefail\n' > "$script_path" || return $?
  declare -p STAGE_OUT_FROM STAGE_OUT_TO STAGE_OUT_MODES STAGE_OUT_WHEN >> "$script_path" || return $?
  cat >> "$script_path" <<'HPC_COMPOSE_STAGE_OUT_NODE' || return $?
exit_code=${1:-0}
SCRATCH_CONTAINER_PATH=$2
SCRATCH_HOST_PATH=$3
# @stage_common_helpers@

# @stage_out_current_helper@

stage_out_paths_on_current_node "$exit_code"
HPC_COMPOSE_STAGE_OUT_NODE
  printf '%s' "$script_path"
}

stage_out_paths() {
  (( ${#STAGE_OUT_FROM[@]} > 0 )) || return 0
  local exit_code=${1:-0}
  if scratch_requires_node_fanout; then
    local stage_out_node_script
    stage_out_node_script=$(write_stage_out_node_script) || return $?
    srun --nodes="$HPC_COMPOSE_NODE_COUNT" --ntasks="$HPC_COMPOSE_NODE_COUNT" --ntasks-per-node=1 bash "$stage_out_node_script" "$exit_code" "$SCRATCH_CONTAINER_PATH" "$SCRATCH_HOST_PATH"
  else
    stage_out_paths_on_current_node "$exit_code"
  fi
}

cleanup_scratch() {
  local exit_code=${1:-0}
  case "$SCRATCH_CLEANUP_POLICY" in
    never) return 0 ;;
    on_success) (( exit_code == 0 )) || return 0 ;;
  esac
  if scratch_requires_node_fanout; then
    # shellcheck disable=SC2016
    run_scratch_command_on_each_node 'rm -rf -- "$1"'
  else
    rm -rf -- "$owned_scratch_path"
  fi
}
