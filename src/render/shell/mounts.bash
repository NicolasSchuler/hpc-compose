# Destinations reaching the script have already been normalized by the planner.
# Keep the first binding for each one, regardless of its host path or mode.
append_unique_mount() {
  local candidate=$1 destination existing
  destination=${candidate#*:}
  destination=${destination%%:*}
  for existing in "${mount_destinations[@]+"${mount_destinations[@]}"}"; do
    [[ "$existing" == "$destination" ]] && return 0
  done
  mount_destinations+=("$destination")
  runtime_binds+=("$candidate")
}

build_pyxis_mounts() {
  local -a runtime_binds=() mount_destinations=()
  local extra
  append_unique_mount "$JOB_TMP:@JOB_CONTAINER_DIR@"
  if [[ "$RESUME_ENABLED" == "1" ]]; then
    append_unique_mount "$RESUME_HOST_PATH:$RESUME_CONTAINER_PATH"
  fi
  if [[ "${HPC_COMPOSE_SERVICE_SCRATCH_ENABLED:-0}" == "1" && -n "${SCRATCH_HOST_PATH:-}" && -n "${SCRATCH_CONTAINER_PATH:-}" ]]; then
    append_unique_mount "$SCRATCH_HOST_PATH:$SCRATCH_CONTAINER_PATH"
  fi
  for extra in "$@"; do
    append_unique_mount "$extra"
  done

  # Optional site bindings yield to configured scratch and explicit volumes.
  if [[ -e /etc/slurm/task_prolog.hk ]]; then
    append_unique_mount "/etc/slurm/task_prolog.hk:/etc/slurm/task_prolog.hk"
    append_unique_mount "/etc/slurm/task_prolog.hk:/etc/slurm/task_prolog"
  elif [[ -e /etc/slurm/task_prolog ]]; then
    append_unique_mount "/etc/slurm/task_prolog:/etc/slurm/task_prolog"
    append_unique_mount "/etc/slurm/task_prolog:/etc/slurm/task_prolog.hk"
  fi
  [[ -d /scratch ]] && append_unique_mount "/scratch:/scratch"
  [[ -e /usr/lib64/slurm/libslurmfull.so ]] && append_unique_mount "/usr/lib64/slurm/libslurmfull.so"
  [[ -e /usr/lib64/libhwloc.so.15 ]] && append_unique_mount "/usr/lib64/libhwloc.so.15"
  local IFS=,
  printf '%s' "${runtime_binds[*]}"
}
