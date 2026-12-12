# Deliver TERM through Slurm when possible so srun does not cancel the step
# with KILL. Local launchers fall back to their own PID.
signal_service_step() {
  local index=$1
  local sig=$2
  local pid=${SERVICE_PIDS[index]:-}
  local step_name=${SERVICE_STEP_NAMES[index]:-}
  local signaled_step=0
  if [[ "${SLURM_JOB_ID:-}" =~ ^[0-9]+$ && -n "$step_name" ]] && command -v scancel >/dev/null 2>&1 && command -v squeue >/dev/null 2>&1; then
    local sid sname
    while IFS=' ' read -r sid sname; do
      if [[ -n "$sid" && "$sname" == "$step_name" ]]; then
        if scancel --signal="$sig" "$sid" 2>/dev/null; then
          signaled_step=1
        fi
      fi
    done < <(squeue -j "$SLURM_JOB_ID" --steps -h -o '%i %j' 2>/dev/null || true)
  fi
  if [[ -n "$pid" ]] && { (( signaled_step == 0 )) || [[ "$sig" == "KILL" ]]; }; then
    kill -"$sig" "$pid" 2>/dev/null || true
  fi
}

kill_services() {
  local grace_seconds=${TEARDOWN_GRACE_SECONDS:-15}
  local any_alive=0
  local i pid
  for i in "${!SERVICE_PIDS[@]}"; do
    pid=${SERVICE_PIDS[i]:-}
    [[ -z "$pid" ]] && continue
    if kill -0 "$pid" 2>/dev/null; then
      if [[ -z "${SERVICE_STOP_REASON[i]:-}" ]]; then
        SERVICE_STOP_REASON[i]="cleanup"
      fi
      signal_service_step "$i" TERM
      any_alive=1
    fi
  done
  if (( any_alive == 0 )); then
    return 0
  fi
  local start
  start=$(date +%s)
  while true; do
    any_alive=0
    for i in "${!SERVICE_PIDS[@]}"; do
      pid=${SERVICE_PIDS[i]:-}
      [[ -z "$pid" ]] && continue
      if kill -0 "$pid" 2>/dev/null; then
        any_alive=1
        break
      fi
    done
    if (( any_alive == 0 )); then
      return 0
    fi
    if (( $(date +%s) - start >= grace_seconds )); then
      break
    fi
    internal_poll_sleep
  done
  for i in "${!SERVICE_PIDS[@]}"; do
    pid=${SERVICE_PIDS[i]:-}
    [[ -z "$pid" ]] && continue
    if kill -0 "$pid" 2>/dev/null; then
      signal_service_step "$i" KILL
    fi
  done
}

reap_services_after_cleanup() {
  local i
  for i in "${!SERVICE_PIDS[@]}"; do
    local pid=${SERVICE_PIDS[i]:-}
    [[ -z "$pid" ]] && continue
    local status=0
    wait "$pid" || status=$?
    handle_service_exit "$i" "$status" || true
  done
}
