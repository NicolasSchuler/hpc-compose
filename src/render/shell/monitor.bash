complete_on_satisfied() {
  if (( ${#COMPLETE_ON_SERVICES[@]} == 0 )); then
    return 1
  fi
  local name index
  for name in "${COMPLETE_ON_SERVICES[@]}"; do
    index=${SERVICE_INDEX_BY_NAME["$name"]:-}
    if [[ -z "$index" ]]; then
      return 1
    fi
    if [[ "${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}" != "1" ]]; then
      return 1
    fi
  done
  return 0
}

monitor_services() {
  local i
  CONTROL_STOP_REQUESTED=0
  while true; do
    process_dev_restart_requests
    if (( SUPERVISOR_PHASES )); then
      poll_phases
    fi
    if (( CONTROL_STOP_REQUESTED == 1 )); then
      for i in "${!SERVICE_PIDS[@]}"; do
        if [[ -n "${SERVICE_PIDS[i]:-}" && -z "${SERVICE_STOP_REASON[i]:-}" ]]; then
          SERVICE_STOP_REASON[i]="graceful_stop"
        fi
      done
      return 0
    fi
    for i in "${!SERVICE_PIDS[@]}"; do
      if [[ "${SERVICE_READINESS_CONFIGURED[i]:-0}" == "1" && "${SERVICE_HEALTHY[i]:-0}" != "1" && "${SERVICE_READINESS_SETTLED[i]:-0}" != "1" && -n "${SERVICE_PIDS[i]:-}" ]]; then
        local launch_fn=${SERVICE_LAUNCH_FNS[i]:-}
        if [[ -n "$launch_fn" ]]; then
          local wait_fn="wait_until_${launch_fn#launch_}_ready"
          wait_for_service_readiness "${SERVICE_NAMES[i]}" "$wait_fn" || return $?
        fi
      fi
    done
    local tracked=0
    for i in "${!SERVICE_PIDS[@]}"; do
      local pid=${SERVICE_PIDS[i]}
      [[ -z "$pid" ]] && continue
      tracked=$((tracked + 1))
      if kill -0 "$pid" 2>/dev/null; then
        continue
      fi
      local status=0
      wait "$pid" || status=$?
      handle_service_exit "$i" "$status" || return $?
    done
    if complete_on_satisfied; then
      append_event "job.complete_on_triggered" ""
      for i in "${!SERVICE_PIDS[@]}"; do
        if [[ -n "${SERVICE_PIDS[i]:-}" && -z "${SERVICE_STOP_REASON[i]:-}" ]]; then
          SERVICE_STOP_REASON[i]="completed_trigger"
        fi
      done
      return 0
    fi
    if (( tracked == 0 )); then
      return 0
    fi
    internal_poll_sleep
  done
}
