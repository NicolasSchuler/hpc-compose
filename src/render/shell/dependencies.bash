handle_control_stop_if_requested() {
  if (( ${CONTROL_STOP_REQUESTED:-0} == 1 )); then
    local idx
    for idx in "${!SERVICE_PIDS[@]}"; do
      if [[ -n "${SERVICE_PIDS[idx]:-}" && -z "${SERVICE_STOP_REASON[idx]:-}" ]]; then
        SERVICE_STOP_REASON[idx]="graceful_stop"
      fi
    done
    exit 0
  fi
}

poll_wait_control() {
  local target_service=$1
  local tracked_pid=$2
  process_dev_restart_requests
  if (( SUPERVISOR_PHASES )); then
    poll_phases
  fi
  handle_control_stop_if_requested
  local idx=${SERVICE_INDEX_BY_NAME["$target_service"]:-}
  if [[ -n "$idx" && "${SERVICE_PIDS[idx]:-}" != "$tracked_pid" ]]; then
    WAIT_HELPER_RESTARTED=1
    return 1
  fi
  return 0
}

wait_for_service_started() {
  local dependency=$1
  local target=$2
  local index
  while true; do
    process_dev_restart_requests
    handle_control_stop_if_requested
    index=$(service_index_for "$dependency") || return 1
    local pid=${SERVICE_PIDS[index]:-}
    if [[ -z "$pid" ]]; then
      echo "Dependency '$dependency' for service '$target' does not have a tracked pid" >&2
      return 1
    fi
    if kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    local status=0
    wait "$pid" || status=$?
    handle_service_exit "$index" "$status" || return $?
    if [[ -n "${SERVICE_PIDS[index]:-}" ]]; then
      continue
    fi
    echo "Dependency '$dependency' exited with status $status before service '$target' could start" >&2
    return 1
  done
}

wait_for_service_healthy() {
  local dependency=$1
  local target=$2
  local wait_fn=$3
  local index
  while true; do
    process_dev_restart_requests
    handle_control_stop_if_requested
    index=$(service_index_for "$dependency") || return 1
    wait_for_service_started "$dependency" "$target" || return $?
    index=$(service_index_for "$dependency") || return 1
    if [[ "${SERVICE_HEALTHY[index]:-0}" == "1" ]]; then
      return 0
    fi
    local pid=${SERVICE_PIDS[index]}
    if "$wait_fn" "$pid" "$dependency"; then
      SERVICE_HEALTHY[index]="1"
      SERVICE_READINESS_SETTLED[index]="1"
      if [[ -z "${SERVICE_READY_AT[index]:-}" ]]; then
        SERVICE_READY_AT[index]="$(date +%s)"
      fi
      write_state_file
      append_event "service.ready" "$dependency" ""
      if (( SUPERVISOR_PHASES )); then
        on_service_phase_transition "$dependency" "healthy"
      fi
      return 0
    fi
    if [[ "${WAIT_HELPER_RESTARTED:-0}" == "1" ]]; then
      WAIT_HELPER_RESTARTED=0
      continue
    fi
    if [[ "$WAIT_HELPER_EXITED" == "1" ]]; then
      local status=$WAIT_HELPER_EXIT_STATUS
      handle_service_exit "$index" "$status" || return $?
      if [[ -n "${SERVICE_PIDS[index]:-}" ]]; then
        continue
      fi
      echo "Dependency '$dependency' exited with status $status before it became healthy for service '$target'" >&2
    else
      append_event "service.readiness_failed" "$dependency" ""
    fi
    return 1
  done
}

wait_for_service_readiness() {
  local service=$1
  local wait_fn=$2
  local index
  while true; do
    process_dev_restart_requests
    handle_control_stop_if_requested
    index=$(service_index_for "$service") || return 1
    if [[ "${SERVICE_HEALTHY[index]:-0}" == "1" || "${SERVICE_READINESS_SETTLED[index]:-0}" == "1" ]]; then
      return 0
    fi
    local pid=${SERVICE_PIDS[index]:-}
    if [[ -z "$pid" ]]; then
      if [[ "${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}" == "1" || "${SERVICE_LAST_EXIT_CODE[index]:-}" == "0" ]]; then
        SERVICE_COMPLETED_SUCCESSFULLY[index]="1"
        SERVICE_READINESS_SETTLED[index]="1"
        write_state_file
        return 0
      fi
      if [[ "${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}" == "ignore" ]]; then
        SERVICE_READINESS_SETTLED[index]="1"
        echo "Service '$service' exited before passing readiness check; continuing because failure_policy is ignore" >&2
        return 0
      fi
      echo "Service '$service' exited before becoming healthy" >&2
      return 1
    fi
    if "$wait_fn" "$pid" "$service"; then
      SERVICE_HEALTHY[index]="1"
      SERVICE_READINESS_SETTLED[index]="1"
      if [[ -z "${SERVICE_READY_AT[index]:-}" ]]; then
        SERVICE_READY_AT[index]="$(date +%s)"
      fi
      write_state_file
      append_event "service.ready" "$service" ""
      if (( SUPERVISOR_PHASES )); then
        on_service_phase_transition "$service" "healthy"
      fi
      return 0
    fi
    if [[ "${WAIT_HELPER_RESTARTED:-0}" == "1" ]]; then
      WAIT_HELPER_RESTARTED=0
      continue
    fi
    if [[ "$WAIT_HELPER_EXITED" == "1" ]]; then
      local status=$WAIT_HELPER_EXIT_STATUS
      handle_service_exit "$index" "$status" || return $?
      if [[ -n "${SERVICE_PIDS[index]:-}" ]]; then
        continue
      fi
      if [[ "${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}" == "1" ]]; then
        SERVICE_READINESS_SETTLED[index]="1"
        return 0
      fi
      if [[ "${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}" == "ignore" ]]; then
        SERVICE_READINESS_SETTLED[index]="1"
        return 0
      fi
      echo "Service '$service' exited with status $status before becoming healthy" >&2
      return 1
    fi
    append_event "service.readiness_failed" "$service" ""
    if [[ "${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}" == "ignore" ]]; then
      SERVICE_READINESS_SETTLED[index]="1"
      echo "Service '$service' timed out waiting for readiness; continuing because failure_policy is ignore" >&2
      return 0
    fi
    if [[ -z "${SERVICE_FIRST_FAILURE_EXIT_CODE[index]:-}" ]]; then
      SERVICE_FIRST_FAILURE_AT[index]="$(date +%s)"
      SERVICE_FIRST_FAILURE_EXIT_CODE[index]="1"
      SERVICE_FIRST_FAILURE_NODE[index]="$(first_word "${SERVICE_STEP_NODELIST[index]:-}")"
      SERVICE_FIRST_FAILURE_RANK[index]=""
    fi
    return 1
  done
}

wait_for_service_completed_successfully() {
  local dependency=$1
  local target=$2
  local index
  while true; do
    process_dev_restart_requests
    handle_control_stop_if_requested
    index=$(service_index_for "$dependency") || return 1
    if [[ "${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}" == "1" ]]; then
      return 0
    fi
    local pid=${SERVICE_PIDS[index]:-}
    if [[ -z "$pid" ]]; then
      if [[ "${SERVICE_LAST_EXIT_CODE[index]:-}" == "0" ]]; then
        SERVICE_COMPLETED_SUCCESSFULLY[index]="1"
        write_state_file
        return 0
      fi
      echo "Dependency '$dependency' for service '$target' did not complete successfully" >&2
      return 1
    fi
    local restarted=0
    while kill -0 "$pid" 2>/dev/null; do
      process_dev_restart_requests
      if (( SUPERVISOR_PHASES )); then
        poll_phases
      fi
      handle_control_stop_if_requested
      if [[ "${SERVICE_PIDS[index]:-}" != "$pid" ]]; then
        restarted=1
        break
      fi
      internal_poll_sleep
    done
    if (( restarted == 1 )); then
      continue
    fi
    local status=0
    wait "$pid" || status=$?
    local handled_status=0
    handle_service_exit "$index" "$status" || handled_status=$?
    if (( handled_status != 0 )); then
      echo "Dependency '$dependency' failed with status $handled_status before service '$target' could start" >&2
      return "$handled_status"
    fi
    if [[ "${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}" == "1" ]]; then
      return 0
    fi
  done
}

emit_dependency_failure_diagnostic() {
  local failed_service=$1
  local index
  index=$(service_index_for "$failed_service") || return 0
  local dependents_csv=${SERVICE_DEPENDENTS[index]:-}
  [[ -z "$dependents_csv" ]] && return 0
  local formatted=${dependents_csv//,/ , }
  echo "Service '$failed_service' is required by: $formatted" >&2
}
