write_service_exit_marker() {
  local index=$1
  local status=$2
  local service_name=${SERVICE_NAMES[index]:-unknown}
  local marker_name
  marker_name=$(printf '%s' "$service_name" | tr -c 'A-Za-z0-9_.-' '_')
  local marker="$SERVICE_EXIT_MARKER_DIR/${marker_name}.jsonl"
  mkdir -p "$SERVICE_EXIT_MARKER_DIR"
  printf '{"service":"%s","exit_code":%s,"at_unix":%s,"node":%s,"rank":%s,"nodelist":%s}\n' \
    "$(json_escape "$service_name")" \
    "$status" \
    "$(date +%s)" \
    "$(json_string_or_null "${SERVICE_FIRST_FAILURE_NODE[index]:-}")" \
    "$(json_string_or_null "${SERVICE_FIRST_FAILURE_RANK[index]:-}")" \
    "$(json_string_or_null "${SERVICE_STEP_NODELIST[index]:-}")" >> "$marker"
}

handle_service_exit() {
  local index=$1
  local status=$2
  local name=${SERVICE_NAMES[index]:-}
  local mode=${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}
  local max_restarts=${SERVICE_MAX_RESTARTS[index]:-0}
  local restart_count=${SERVICE_RESTART_COUNT[index]:-0}
  local failure_restart_count=${SERVICE_FAILURE_RESTART_COUNT[index]:-0}
  local backoff_seconds=${SERVICE_BACKOFF_SECONDS[index]:-0}
  local window_seconds=${SERVICE_WINDOW_SECONDS[index]:-0}
  local max_restarts_in_window=${SERVICE_MAX_RESTARTS_IN_WINDOW[index]:-0}
  local launch_fn=${SERVICE_LAUNCH_FNS[index]:-}
  local logfile=${SERVICE_LOG_PATHS[index]:-}
  local host_epilogue_script=${SERVICE_HOST_EPILOGUE_SCRIPTS[index]:-}
  SERVICE_PIDS[index]=''
  local effective_status=$status
  if [[ -n "$host_epilogue_script" && "${SERVICE_HOST_EPILOGUE_RAN[index]:-0}" != "1" ]]; then
    SERVICE_HOST_EPILOGUE_RAN[index]="1"
    local epilogue_status=0
    run_host_hook "$host_epilogue_script" "$name" epilogue "$logfile" "$status" || epilogue_status=$?
    if (( epilogue_status != 0 )); then
      echo "Service '$name' epilogue exited with status $epilogue_status" >&2
      if (( status == 0 )); then
        effective_status=$epilogue_status
      fi
    fi
  fi
  status=$effective_status
  SERVICE_FINISHED_AT[index]="$(date +%s)"
  SERVICE_LAST_EXIT_CODE[index]="$status"
  if (( status != 0 )) && [[ "$CLEANING_UP" != "1" ]] && [[ -z "${SERVICE_STOP_REASON[index]:-}" ]] && [[ -z "${SERVICE_FIRST_FAILURE_EXIT_CODE[index]:-}" ]]; then
    SERVICE_FIRST_FAILURE_AT[index]="$(date +%s)"
    SERVICE_FIRST_FAILURE_EXIT_CODE[index]="$status"
    SERVICE_FIRST_FAILURE_NODE[index]="$(first_word "${SERVICE_STEP_NODELIST[index]:-}")"
    SERVICE_FIRST_FAILURE_RANK[index]=""
  fi
  printf '[hpc-compose] %s service %s: command exited rc=%s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "${SERVICE_NAMES[index]:-?}" "$status" >>"${SERVICE_LOG_PATHS[index]}" 2>/dev/null || true
  write_service_exit_marker "$index" "$status" || true
  local event_node="${SERVICE_FIRST_FAILURE_NODE[index]:-$(first_word "${SERVICE_STEP_NODELIST[index]:-}")}"
  append_event "service.exited" "$name" ",\"exit_code\":$status,\"stop_reason\":$(json_string_or_null "${SERVICE_STOP_REASON[index]:-}"),\"node\":$(json_string_or_null "$event_node")"
  if [[ "$mode" == "restart_on_failure" ]]; then
    prune_restart_window "$index"
  fi
  write_state_file
  if [[ "$CLEANING_UP" == "1" ]]; then
    return 0
  fi
  if (( SUPERVISOR_PHASES )); then
    local phase_suppress_too_short=0
    if (( status != 0 )); then
      phase_suppress_too_short=1
    fi
    on_service_phase_transition "$name" "exited" "$phase_suppress_too_short"
  fi
  if (( status == 0 )); then
    SERVICE_COMPLETED_SUCCESSFULLY[index]="1"
    write_state_file
    return 0
  fi
  if [[ "$mode" == "ignore" ]]; then
    echo "Service '$name' exited with status $status; continuing because failure_policy is ignore" >&2
    return 0
  fi
  if [[ "$mode" == "restart_on_failure" ]]; then
    local restart_failures_in_window=${SERVICE_RESTART_FAILURES_IN_WINDOW[index]:-0}
    if (( failure_restart_count >= max_restarts )); then
      echo "Service '$name' exited with status $status after $failure_restart_count/$max_restarts restarts" >&2
      emit_dependency_failure_diagnostic "$name"
      return "$status"
    fi
    if (( restart_failures_in_window >= max_restarts_in_window )); then
      echo "Service '$name' exited with status $status after $restart_failures_in_window/$max_restarts_in_window restart-triggering exits in ${window_seconds}s" >&2
      if (( SUPERVISOR_HOOKS )); then
        run_service_event_hooks "$index" window_exhausted "$status" || true
      fi
      emit_dependency_failure_diagnostic "$name"
      return "$status"
    fi
    local now
    now=$(date +%s)
    SERVICE_RESTART_FAILURE_TIMESTAMPS[index]="${SERVICE_RESTART_FAILURE_TIMESTAMPS[index]:-} $now"
    SERVICE_RESTART_FAILURE_TIMESTAMPS[index]="${SERVICE_RESTART_FAILURE_TIMESTAMPS[index]# }"
    prune_restart_window "$index" "$now"
    local next_restart=$((restart_count + 1))
    local next_failure_restart=$((failure_restart_count + 1))
    SERVICE_RESTART_COUNT[index]="$next_restart"
    SERVICE_FAILURE_RESTART_COUNT[index]="$next_failure_restart"
    write_state_file
    if [[ -z "$launch_fn" ]]; then
      echo "Service '$name' requested restart but no launch function is registered" >&2
      emit_dependency_failure_diagnostic "$name"
      return "$status"
    fi
    if (( SUPERVISOR_HOOKS )); then
      run_service_event_hooks "$index" restart "$status" || true
    fi
    if (( backoff_seconds > 0 )); then
      SERVICE_BACKOFF_UNTIL_UNIX[index]=$(( $(date +%s) + backoff_seconds ))
      write_state_file
      append_event "service.backoff" "$name" ",\"backoff_seconds\":$backoff_seconds,\"backoff_until_unix\":${SERVICE_BACKOFF_UNTIL_UNIX[index]},\"failure_restart_count\":$next_failure_restart"
      sleep "$backoff_seconds"
      SERVICE_BACKOFF_UNTIL_UNIX[index]=""
    fi
    echo "Service '$name' exited with status $status; restarting ($next_failure_restart/$max_restarts)" >&2
    "$launch_fn" || return $?
    return 0
  fi
  echo "Service '$name' exited with status $status" >&2
  emit_dependency_failure_diagnostic "$name"
  return "$status"
}
