# Core declarative phase engine for slurm.phases.

append_phase_event() {
  [[ "${BASHPID:-$$}" == "${SUPERVISOR_PID:-}" ]] || return 0
  [[ -n "${EVENTS_FILE:-}" ]] || return 0
  local kind=$1
  local ts_unix=$2
  local service=${3:-}
  local extra_json=${4:-}
  EVENT_SEQ=$(( ${EVENT_SEQ:-0} + 1 ))
  local attempt_num=${ATTEMPT:-0}
  [[ "$attempt_num" =~ ^[0-9]+$ ]] || attempt_num=0
  local esc_kind="" line=""
  json_escape_into esc_kind "$kind"
  printf -v line '{"seq":%s,"ts_unix":%s,"attempt":%s,"kind":"%s"' \
    "$EVENT_SEQ" "$ts_unix" "$attempt_num" "$esc_kind"
  if [[ -n "$service" ]]; then
    local svc_idx=${SERVICE_INDEX_BY_NAME["$service"]:-}
    local svc_log=""
    if [[ -n "$svc_idx" ]]; then
      svc_log=${SERVICE_LOG_PATHS[svc_idx]:-}
    fi
    local log_offset=""
    log_offset=$(service_log_offset "$svc_log")
    local esc_svc="" svc_part=""
    json_escape_into esc_svc "$service"
    printf -v svc_part ',"service":"%s","log_offset":%s' "$esc_svc" "$log_offset"
    line+=$svc_part
  fi
  if [[ -n "$extra_json" ]]; then
    line+=$extra_json
  fi
  line+='}'
  printf '%s\n' "$line" >> "$EVENTS_FILE" 2>/dev/null || true
}

phase_exit_idx() {
  local idx=$1
  local svc=${2:-}
  local trigger_type=${3:-implicit}
  local ts_unix=$4
  local not_before=${5:-}
  local suppress_too_short=${6:-0}
  [[ "${PHASE_ACTIVE[idx]:-0}" == "1" ]] || return 0
  local name=${PHASE_NAMES[idx]}
  local track=${PHASE_TRACKS[idx]}
  local iter=${PHASE_COUNT[idx]:-1}
  local entered=${PHASE_ENTERED_AT[idx]:-$ts_unix}
  local elapsed=0
  if (( ts_unix > entered )); then
    elapsed=$(( ts_unix - entered ))
  fi
  local esc_name="" esc_track="" esc_trig=""
  json_escape_into esc_name "$name"
  json_escape_into esc_track "$track"
  json_escape_into esc_trig "$trigger_type"
  local min_s=${PHASE_MIN_SECONDS[idx]:-0}
  if (( suppress_too_short == 0 && min_s > 0 && elapsed < min_s )); then
    append_phase_event "phase.too_short" "$ts_unix" "$svc" ",\"phase\":\"$esc_name\",\"track\":\"$esc_track\",\"phase_iteration\":$iter,\"elapsed_seconds\":$elapsed,\"min_seconds\":$min_s"
  fi
  PHASE_ACTIVE[idx]="0"
  if [[ "${PHASE_REPEAT[idx]:-0}" != "1" ]]; then
    PHASE_EXIT_DISARMED[idx]="1"
  fi
  local nb_json=""
  if [[ -n "$not_before" && "$not_before" =~ ^[0-9]+$ ]]; then
    nb_json=",\"not_before_unix\":$not_before"
  fi
  append_phase_event "phase.exited" "$ts_unix" "$svc" ",\"phase\":\"$esc_name\",\"track\":\"$esc_track\",\"phase_iteration\":$iter,\"trigger_type\":\"$esc_trig\",\"elapsed_seconds\":$elapsed$nb_json"
}

phase_enter_idx() {
  local idx=$1
  local svc=${2:-}
  local trigger_type=${3:-service}
  local ts_unix=$4
  local not_before=${5:-}
  local suppress_too_short=${6:-0}
  if [[ "${PHASE_ACTIVE[idx]:-0}" == "1" ]]; then
    if [[ "${PHASE_REPEAT[idx]:-0}" == "1" ]]; then
      phase_exit_idx "$idx" "$svc" "implicit" "$ts_unix" "$not_before" "$suppress_too_short"
    else
      PHASE_ENTER_DISARMED[idx]="1"
      return 0
    fi
  fi
  local track=${PHASE_TRACKS[idx]}
  local j
  for j in "${!PHASE_NAMES[@]}"; do
    if (( j != idx )) && [[ "${PHASE_TRACKS[j]}" == "$track" && "${PHASE_ACTIVE[j]:-0}" == "1" ]]; then
      phase_exit_idx "$j" "$svc" "implicit" "$ts_unix" "$not_before" "$suppress_too_short"
    fi
  done
  PHASE_COUNT[idx]=$(( ${PHASE_COUNT[idx]:-0} + 1 ))
  PHASE_ACTIVE[idx]="1"
  PHASE_ENTERED_AT[idx]="$ts_unix"
  PHASE_OVERRUN_EMITTED[idx]="0"
  if [[ "${PHASE_REPEAT[idx]:-0}" != "1" ]]; then
    PHASE_ENTER_DISARMED[idx]="1"
  fi
  local name=${PHASE_NAMES[idx]}
  local iter=${PHASE_COUNT[idx]}
  local nb_json=""
  if [[ -n "$not_before" && "$not_before" =~ ^[0-9]+$ ]]; then
    nb_json=",\"not_before_unix\":$not_before"
  fi
  local esc_name="" esc_track="" esc_trig=""
  json_escape_into esc_name "$name"
  json_escape_into esc_track "$track"
  json_escape_into esc_trig "$trigger_type"
  append_phase_event "phase.entered" "$ts_unix" "$svc" ",\"phase\":\"$esc_name\",\"track\":\"$esc_track\",\"phase_iteration\":$iter,\"trigger_type\":\"$esc_trig\"$nb_json"
}

on_service_phase_transition() {
  local svc=$1
  local ev=$2
  local suppress_too_short=${3:-0}
  local now
  now=$(date +%s)
  local i
  for i in "${!PHASE_NAMES[@]}"; do
    if [[ "${PHASE_EXIT_KIND[i]}" == "service" && "${PHASE_EXIT_SVC[i]}" == "$svc" && "${PHASE_EXIT_ARG[i]}" == "$ev" && "${PHASE_ACTIVE[i]:-0}" == "1" && "${PHASE_EXIT_DISARMED[i]:-0}" == "0" ]]; then
      phase_exit_idx "$i" "$svc" "service" "$now" "" "$suppress_too_short"
    fi
  done
  for i in "${!PHASE_NAMES[@]}"; do
    if [[ "${PHASE_ENTER_KIND[i]}" == "service" && "${PHASE_ENTER_SVC[i]}" == "$svc" && "${PHASE_ENTER_ARG[i]}" == "$ev" && "${PHASE_ENTER_DISARMED[i]:-0}" == "0" ]]; then
      phase_enter_idx "$i" "$svc" "service" "$now" "" "$suppress_too_short"
    fi
  done
}

poll_phase_overruns() {
  local now=$1
  local i
  for i in "${!PHASE_NAMES[@]}"; do
    [[ "${PHASE_ACTIVE[i]:-0}" == "1" ]] || continue
    [[ "${PHASE_OVERRUN_EMITTED[i]:-0}" == "0" ]] || continue
    local warn_s=${PHASE_WARN_AFTER_SECONDS[i]:-0}
    (( warn_s > 0 )) || continue
    local entered=${PHASE_ENTERED_AT[i]:-$now}
    local elapsed=$(( now > entered ? now - entered : 0 ))
    if (( elapsed >= warn_s )); then
      PHASE_OVERRUN_EMITTED[i]="1"
      local esc_name="" esc_track=""
      json_escape_into esc_name "${PHASE_NAMES[i]}"
      json_escape_into esc_track "${PHASE_TRACKS[i]}"
      append_phase_event "phase.overrun" "$now" "" ",\"phase\":\"$esc_name\",\"track\":\"$esc_track\",\"phase_iteration\":${PHASE_COUNT[i]:-1},\"elapsed_seconds\":$elapsed,\"warn_after_seconds\":$warn_s"
    fi
  done
}

close_active_phases_on_exit() {
  local exit_code=${1:-0}
  poll_phases || true
  local now
  now=$(date +%s)
  local suppress=0
  if [[ -n "${RECEIVED_SIGNAL:-}" ]] || (( exit_code != 0 )) || (( ${CONTROL_STOP_REQUESTED:-0} == 1 )); then
    suppress=1
  fi
  local i
  for i in "${!PHASE_NAMES[@]}"; do
    if [[ "${PHASE_ACTIVE[i]:-0}" == "1" ]]; then
      phase_exit_idx "$i" "" "job_end" "$now" "" "$suppress"
    fi
  done
}
