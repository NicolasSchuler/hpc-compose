# shellcheck disable=SC2154
# Positional local bindings are injected at render time via @registration_arguments@.
register_service() {
  # @registration_arguments@
  local index=${SERVICE_INDEX_BY_NAME["$name"]:-}
  local is_relaunch=0
  local launched_at
  launched_at=$(date +%s)
  if [[ -n "$index" ]]; then
    is_relaunch=1
    SERVICE_PIDS[index]="$pid"
    SERVICE_STEP_NAMES[index]="$step_name"
    SERVICE_LOG_PATHS[index]="$log_path"
    SERVICE_HEALTHY[index]="0"
    SERVICE_COMPLETED_SUCCESSFULLY[index]="0"
    SERVICE_READINESS_CONFIGURED[index]="$readiness_configured"
    SERVICE_READINESS_SETTLED[index]="0"
    SERVICE_PLACEMENT_MODE[index]="$placement_mode"
    SERVICE_STEP_NODES[index]="$step_nodes"
    SERVICE_STEP_NTASKS[index]="$step_ntasks"
    SERVICE_STEP_NTASKS_PER_NODE[index]="$step_ntasks_per_node"
    SERVICE_STEP_NODELIST[index]="$step_nodelist"
    if [[ -z "${SERVICE_STARTED_AT[index]:-}" ]]; then
      SERVICE_STARTED_AT[index]="$launched_at"
    fi
    SERVICE_LAST_STARTED_AT[index]="$launched_at"
    SERVICE_READY_AT[index]=""
    SERVICE_FINISHED_AT[index]=""
    SERVICE_BACKOFF_UNTIL_UNIX[index]=""
    SERVICE_STOP_REASON[index]=""
    SERVICE_HOST_EPILOGUE_SCRIPTS[index]="$host_epilogue_script"
    SERVICE_HOST_EPILOGUE_RAN[index]="0"
    SERVICE_EVENT_HOOK_MANIFESTS[index]="$event_hooks_manifest"
    SERVICE_LAUNCH_FNS[index]="$launch_fn"
    if [[ -n "$dependents_csv" ]]; then
      SERVICE_DEPENDENTS[index]="$dependents_csv"
    fi
  else
    index=${#SERVICE_PIDS[@]}
    SERVICE_PIDS+=("$pid")
    SERVICE_NAMES+=("$name")
    SERVICE_STEP_NAMES+=("$step_name")
    SERVICE_LOG_PATHS+=("$log_path")
    SERVICE_HEALTHY+=("0")
    SERVICE_COMPLETED_SUCCESSFULLY+=("0")
    SERVICE_READINESS_CONFIGURED+=("$readiness_configured")
    SERVICE_READINESS_SETTLED+=("0")
    SERVICE_FAILURE_POLICY_MODE+=("$failure_mode")
    SERVICE_MAX_RESTARTS+=("$max_restarts")
    SERVICE_BACKOFF_SECONDS+=("$backoff_seconds")
    SERVICE_WINDOW_SECONDS+=("$window_seconds")
    SERVICE_MAX_RESTARTS_IN_WINDOW+=("$max_restarts_in_window")
    SERVICE_RESTART_COUNT+=("0")
    SERVICE_FAILURE_RESTART_COUNT+=("0")
    SERVICE_LAST_RESTARTED_AT+=("")
    SERVICE_RESTART_FAILURES_IN_WINDOW+=("0")
    SERVICE_RESTART_FAILURE_TIMESTAMPS+=("")
    SERVICE_LAST_EXIT_CODE+=("")
    SERVICE_STARTED_AT+=("$launched_at")
    SERVICE_LAST_STARTED_AT+=("$launched_at")
    SERVICE_READY_AT+=("")
    SERVICE_FINISHED_AT+=("")
    SERVICE_BACKOFF_UNTIL_UNIX+=("")
    SERVICE_STOP_REASON+=("")
    SERVICE_FIRST_FAILURE_AT+=("")
    SERVICE_FIRST_FAILURE_EXIT_CODE+=("")
    SERVICE_FIRST_FAILURE_NODE+=("")
    SERVICE_FIRST_FAILURE_RANK+=("")
    SERVICE_PLACEMENT_MODE+=("$placement_mode")
    SERVICE_STEP_NODES+=("$step_nodes")
    SERVICE_STEP_NTASKS+=("$step_ntasks")
    SERVICE_STEP_NTASKS_PER_NODE+=("$step_ntasks_per_node")
    SERVICE_STEP_NODELIST+=("$step_nodelist")
    SERVICE_HOST_EPILOGUE_SCRIPTS+=("$host_epilogue_script")
    SERVICE_HOST_EPILOGUE_RAN+=("0")
    SERVICE_EVENT_HOOK_MANIFESTS+=("$event_hooks_manifest")
    if (( SUPERVISOR_ASSERTIONS )); then
      SERVICE_ASSERT_EXIT_CODES+=("")
      SERVICE_ASSERT_ARTIFACT_PATTERNS+=("")
      SERVICE_ASSERT_MAX_DURATIONS+=("")
      SERVICE_ASSERT_DURATIONS+=("")
      SERVICE_ASSERT_STATUS+=("none")
      SERVICE_ASSERT_FAILURES+=("")
    fi
    SERVICE_LAUNCH_FNS+=("$launch_fn")
    SERVICE_DEPENDENTS+=("$dependents_csv")
    SERVICE_INDEX_BY_NAME["$name"]=$index
  fi
  write_state_file || return $?
  if (( is_relaunch == 1 )); then
    append_event "service.restarted" "$name" ",\"restart_count\":${SERVICE_RESTART_COUNT[index]:-0},\"failure_restart_count\":${SERVICE_FAILURE_RESTART_COUNT[index]:-0}"
  else
    append_event "service.started" "$name" ""
  fi
  if (( SUPERVISOR_PHASES )); then
    on_service_phase_transition "$name" "started"
  fi
}

prune_restart_window() {
  local index=$1
  local now=${2:-$(date +%s)}
  local window_seconds=${SERVICE_WINDOW_SECONDS[index]:-0}
  local raw_timestamps=${SERVICE_RESTART_FAILURE_TIMESTAMPS[index]:-}
  local -a kept=()
  local -a timestamps=()
  local ts
  if [[ -n "$raw_timestamps" ]]; then
    read -r -a timestamps <<< "$raw_timestamps"
    for ts in "${timestamps[@]+"${timestamps[@]}"}"; do
      [[ -z "$ts" ]] && continue
      if (( now - ts < window_seconds )); then
        kept+=("$ts")
      fi
    done
  fi
  SERVICE_RESTART_FAILURE_TIMESTAMPS[index]="${kept[*]:-}"
  SERVICE_RESTART_FAILURES_IN_WINDOW[index]="${#kept[@]}"
}

service_index_for() {
  local name=$1
  local index=${SERVICE_INDEX_BY_NAME["$name"]:-}
  if [[ -z "$index" ]]; then
    echo "Dependency '$name' was not launched" >&2
    return 1
  fi
  printf '%s' "$index"
}
