restart_service_for_dev() {
  local name=$1
  local index=${SERVICE_INDEX_BY_NAME["$name"]:-}
  if [[ -z "$index" ]]; then
    echo "control restart requested unknown service '$name'" >&2
    return 1
  fi
  local pid=${SERVICE_PIDS[index]:-}
  local grace_seconds=${TEARDOWN_GRACE_SECONDS:-15}
  if [[ -n "$pid" ]]; then
    local was_signaled=0
    if kill -0 "$pid" 2>/dev/null; then
      was_signaled=1
      echo "Control request: stopping service '$name'" >&2
      signal_service_step "$index" TERM
      local stop_start
      stop_start=$(date +%s)
      while kill -0 "$pid" 2>/dev/null; do
        if (( $(date +%s) - stop_start >= grace_seconds )); then
          signal_service_step "$index" KILL
          break
        fi
        internal_poll_sleep
      done
    fi
    local exit_status=0
    wait "$pid" 2>/dev/null || exit_status=$?
    SERVICE_PIDS[index]=''
    local event_node
    event_node=$(first_word "${SERVICE_STEP_NODELIST[index]:-}")
    local restart_stop_reason=""
    if (( was_signaled == 1 )); then
      restart_stop_reason="manual_restart"
    fi
    append_event "service.exited" "$name" ",\"exit_code\":$exit_status,\"stop_reason\":$(json_string_or_null "$restart_stop_reason"),\"node\":$(json_string_or_null "$event_node")"
    if (( SUPERVISOR_PHASES )); then
      local phase_suppress_too_short=0
      if (( was_signaled == 1 || exit_status != 0 )); then
        phase_suppress_too_short=1
      fi
      on_service_phase_transition "$name" "exited" "$phase_suppress_too_short"
    fi
  fi
  SERVICE_PIDS[index]=''
  SERVICE_HEALTHY[index]='0'
  SERVICE_COMPLETED_SUCCESSFULLY[index]='0'
  SERVICE_READINESS_SETTLED[index]='0'
  SERVICE_LAST_EXIT_CODE[index]=''
  SERVICE_READY_AT[index]=''
  SERVICE_FINISHED_AT[index]=''
  SERVICE_BACKOFF_UNTIL_UNIX[index]=''
  SERVICE_STOP_REASON[index]=''
  SERVICE_RESTART_COUNT[index]=$(( ${SERVICE_RESTART_COUNT[index]:-0} + 1 ))
  SERVICE_LAST_RESTARTED_AT[index]=$(date +%s)
  write_state_file || return $?
  local launch_fn=${SERVICE_LAUNCH_FNS[index]:-}
  if [[ -z "$launch_fn" ]]; then
    echo "control restart requested service '$name' but no launch function is registered" >&2
    return 1
  fi
  echo "Control request: restarting service '$name'" >&2
  "$launch_fn"
}

process_dev_restart_requests() {
  local control_root="${CONTROL_DIR:-${HPC_COMPOSE_DEV_CONTROL_DIR:-}}"
  [[ -n "$control_root" ]] || return 0
  if [[ -f "$control_root/stop.request" ]]; then
    local stop_line
    while IFS= read -r stop_line; do
      if [[ "$stop_line" == request_id=* ]]; then
        CONTROL_STOP_REQUEST_ID="${stop_line#request_id=}"
      fi
    done < "$control_root/stop.request"
    echo "Control request: graceful stop requested" >&2
    append_event "job.graceful_stop_requested" "" ",\"request_id\":$(json_string_or_null "${CONTROL_STOP_REQUEST_ID:-}")"
    rm -f "$control_root/stop.request" || true
    CONTROL_STOP_REQUESTED=1
    return 0
  fi
  local request_dir="$control_root/restart"
  [[ -d "$request_dir" ]] || return 0
  local shopt_state
  shopt_state=$(shopt -p nullglob || true)
  shopt -s nullglob
  local -a request_files=("$request_dir"/*.request)
  eval "$shopt_state"
  local request_file
  for request_file in "${request_files[@]+"${request_files[@]}"}"; do
    [[ -f "$request_file" ]] || continue
    local -a requested_services=()
    local request_id=""
    local request_stem=${request_file##*/}
    request_stem=${request_stem%.request}
    local service_name
    while IFS= read -r service_name; do
      [[ -z "$service_name" ]] && continue
      if [[ "$service_name" == request_id=* ]]; then
        request_id="${service_name#request_id=}"
        continue
      fi
      requested_services+=("$service_name")
    done < "$request_file"
    if [[ -z "$request_id" ]]; then
      request_id=$request_stem
    fi
    rm -f "$request_file" || true
    local -a restarted_services=()
    local -a skipped_services=()
    for service_name in "${requested_services[@]+"${requested_services[@]}"}"; do
      append_event "service.restart_requested" "$service_name" ",\"request_id\":$(json_string_or_null "$request_id")"
      if restart_service_for_dev "$service_name"; then
        restarted_services+=("$service_name")
      else
        skipped_services+=("$service_name")
      fi
    done
    if [[ -n "$request_id" ]]; then
      local ack_file="$request_dir/ack-$request_id"
      local ack_tmp="$ack_file.tmp.${BASHPID:-$$}"
      local ack_services ack_skipped
      ack_services=$(IFS=,; printf '%s' "${restarted_services[*]:-}")
      ack_skipped=$(IFS=,; printf '%s' "${skipped_services[*]:-}")
      printf 'request_id=%s\nrestarted_at=%s\nservices=%s\nskipped=%s\n' "$request_id" "$(date +%s)" "$ack_services" "$ack_skipped" > "$ack_tmp" && mv "$ack_tmp" "$ack_file" || true
    fi
  done
}
