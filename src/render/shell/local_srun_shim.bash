#!/bin/bash
set -euo pipefail
if [[ "${1:-}" == "--help" ]]; then
  echo "usage: srun [--container-image=IMAGE] COMMAND..."
  exit 0
fi
enroot_bin="${HPC_COMPOSE_LOCAL_ENROOT_BIN:?missing HPC_COMPOSE_LOCAL_ENROOT_BIN}"
container_image=""
container_mounts=""
container_env_names=""
use_entrypoint=0
while (($#)); do
  case "$1" in
    --container-image=*)
      container_image="${1#--container-image=}"
      shift
      ;;
    --container-mounts=*)
      container_mounts="${1#--container-mounts=}"
      shift
      ;;
    --container-env=*)
      container_env_names="${1#--container-env=}"
      shift
      ;;
    --container-entrypoint)
      use_entrypoint=1
      shift
      ;;
    --container-readonly|--no-container-mount-home|--no-container-remap-root)
      shift
      ;;
    --nodes=*|--ntasks=*|--ntasks-per-node=*|--cpus-per-task=*|--gpus=*|--gres=*|--gpus-per-node=*|--gpus-per-task=*|--cpus-per-gpu=*|--mem-per-gpu=*|--gpu-bind=*|--cpu-bind=*|--mem-bind=*|--distribution=*|--hint=*|--mpi=*|--exact|--overlap|--job-name=*|--nodelist=*|--exclude=*|--output=*|--error=*|--chdir=*|--task-prolog=*)
      shift
      ;;
    --)
      shift
      break
      ;;
    *)
      break
      ;;
  esac
done
if [[ -z "$container_image" ]]; then
  if (($# == 0)); then
    echo "local srun shim requires --container-image or a command" >&2
    exit 1
  fi
  exec "$@"
fi
declare -a enroot_args=()
declare -a mount_items=()
declare -a env_items=()
if [[ -n "$container_mounts" ]]; then
  IFS=',' read -r -a mount_items <<< "$container_mounts"
  for mount in "${mount_items[@]}"; do
    [[ -z "$mount" ]] && continue
    enroot_args+=(--mount "$mount")
  done
fi
if [[ -n "$container_env_names" ]]; then
  IFS=',' read -r -a env_items <<< "$container_env_names"
  for env_name in "${env_items[@]}"; do
    [[ -z "$env_name" ]] && continue
    if [[ "${!env_name+x}" == "x" ]]; then
      enroot_args+=(--env "$env_name=${!env_name}")
    fi
  done
fi
if (( use_entrypoint )) && (($# == 0)); then
  exec "$enroot_bin" start "${enroot_args[@]}" "$container_image"
fi
exec "$enroot_bin" start "${enroot_args[@]}" "$container_image" "$@"
