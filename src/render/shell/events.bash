service_log_offset() {
  local logfile=${1:-}
  if [[ -n "$logfile" && -f "$logfile" ]]; then
    local bytes
    bytes=$(wc -c < "$logfile" 2>/dev/null | tr -d '[:space:]') || bytes=""
    if [[ "$bytes" =~ ^[0-9]+$ ]]; then
      printf '%s' "$bytes"
      return 0
    fi
  fi
  printf 'null'
}

append_event() {
  [[ "${BASHPID:-$$}" == "${SUPERVISOR_PID:-}" ]] || return 0
  [[ -n "${EVENTS_FILE:-}" ]] || return 0
  local kind=$1
  local service=${2:-}
  local extra_json=${3:-}
  EVENT_SEQ=$(( ${EVENT_SEQ:-0} + 1 ))
  local ts_unix
  printf -v ts_unix '%(%s)T' -1
  local attempt_num=${ATTEMPT:-0}
  [[ "$attempt_num" =~ ^[0-9]+$ ]] || attempt_num=0
  local escaped_kind=$kind
  escaped_kind=${escaped_kind//\\/\\\\}
  escaped_kind=${escaped_kind//\"/\\\"}
  escaped_kind=${escaped_kind//$'\n'/\\n}
  escaped_kind=${escaped_kind//$'\r'/\\r}
  escaped_kind=${escaped_kind//$'\t'/\\t}
  local line
  printf -v line '{"seq":%s,"ts_unix":%s,"attempt":%s,"kind":"%s"' \
    "$EVENT_SEQ" "$ts_unix" "$attempt_num" "$escaped_kind"
  if [[ -n "$service" ]]; then
    local svc_idx=${SERVICE_INDEX_BY_NAME["$service"]:-}
    local svc_log=""
    if [[ -n "$svc_idx" ]]; then
      svc_log=${SERVICE_LOG_PATHS[svc_idx]:-}
    fi
    local log_offset
    log_offset=$(service_log_offset "$svc_log")
    local escaped_service=$service
    escaped_service=${escaped_service//\\/\\\\}
    escaped_service=${escaped_service//\"/\\\"}
    escaped_service=${escaped_service//$'\n'/\\n}
    escaped_service=${escaped_service//$'\r'/\\r}
    escaped_service=${escaped_service//$'\t'/\\t}
    local svc_part
    printf -v svc_part ',"service":"%s","log_offset":%s' "$escaped_service" "$log_offset"
    line+="$svc_part"
  fi
  if [[ -n "$extra_json" ]]; then
    line+="$extra_json"
  fi
  line+='}'
  printf '%s\n' "$line" >> "$EVENTS_FILE" 2>/dev/null || true
}
