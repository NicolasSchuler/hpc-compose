run_host_hook() {
  local script_path=$1
  local service_name=$2
  local phase=$3
  local logfile=$4
  local service_exit_code=${5:-}
  # shellcheck disable=SC2094
  (
    export HPC_COMPOSE_SERVICE_NAME="$service_name"
    export HPC_COMPOSE_HOOK_PHASE="$phase"
    export HPC_COMPOSE_SERVICE_LOG="$logfile"
    export HPC_COMPOSE_SERVICE_EXIT_CODE="$service_exit_code"
    bash "$script_path"
  ) >>"$logfile" 2>&1
}

run_service_event_hooks() {
  local index=$1
  local event=$2
  local service_exit_code=$3
  local manifest=${SERVICE_EVENT_HOOK_MANIFESTS[index]:-}
  [[ -n "$manifest" && -f "$manifest" ]] || return 0
  local service_name=${SERVICE_NAMES[index]:-unknown}
  local logfile=${SERVICE_LOG_PATHS[index]:-}
  [[ -n "$logfile" ]] || return 0
  local restart_count=${SERVICE_RESTART_COUNT[index]:-0}
  local max_restarts=${SERVICE_MAX_RESTARTS[index]:-0}
  local window_seconds=${SERVICE_WINDOW_SECONDS[index]:-0}
  local max_restarts_in_window=${SERVICE_MAX_RESTARTS_IN_WINDOW[index]:-0}
  local restart_failures_in_window=${SERVICE_RESTART_FAILURES_IN_WINDOW[index]:-0}
  local hook_event script_path
  while IFS=$'\t' read -r hook_event script_path; do
    [[ "$hook_event" == "$event" && -n "$script_path" ]] || continue
    local hook_status=0
    # shellcheck disable=SC2094
    (
      export HPC_COMPOSE_SERVICE_NAME="$service_name"
      export HPC_COMPOSE_HOOK_PHASE="$event"
      export HPC_COMPOSE_SERVICE_LOG="$logfile"
      export HPC_COMPOSE_SERVICE_EXIT_CODE="$service_exit_code"
      export HPC_COMPOSE_ATTEMPT="$ATTEMPT"
      export HPC_COMPOSE_RESTART_COUNT="$restart_count"
      export HPC_COMPOSE_MAX_RESTARTS="$max_restarts"
      export HPC_COMPOSE_WINDOW_SECONDS="$window_seconds"
      export HPC_COMPOSE_MAX_RESTARTS_IN_WINDOW="$max_restarts_in_window"
      export HPC_COMPOSE_RESTART_FAILURES_IN_WINDOW="$restart_failures_in_window"
      bash "$script_path"
    ) >>"$logfile" 2>&1 || hook_status=$?
    if (( hook_status != 0 )); then
      echo "Event hook '$event' for service '$service_name' exited with status $hook_status" >>"$logfile" 2>&1
    fi
  done < "$manifest"
  return 0
}
