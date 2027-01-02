wait_for_sleep() {
  local pid=$1
  local name=$2
  local seconds=$3
  local start
  start=$(date +%s)
  reset_wait_helper_exit_state
  while (( $(date +%s) - start < seconds )); do
    if declare -F poll_wait_control >/dev/null 2>&1; then
      poll_wait_control "$name" "$pid" || return 1
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      record_wait_helper_exit "$pid"
      return 1
    fi
    internal_poll_sleep
  done
  if ! kill -0 "$pid" 2>/dev/null; then
    record_wait_helper_exit "$pid"
    return 1
  fi
}

wait_for_tcp() {
  local pid=$1
  local name=$2
  local host=$3
  local port=$4
  local timeout=${5:-60}
  local start
  start=$(date +%s)
  reset_wait_helper_exit_state
  until bash -lc "</dev/tcp/${host}/${port}" >/dev/null 2>&1; do
    if declare -F poll_wait_control >/dev/null 2>&1; then
      poll_wait_control "$name" "$pid" || return 1
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      record_wait_helper_exit "$pid"
      return 1
    fi
    if (( $(date +%s) - start >= timeout )); then
      echo "Timed out waiting for ${host}:${port} for service '$name'" >&2
      return 1
    fi
    internal_poll_sleep
  done
}

service_log_prefix_fingerprint() {
  local logfile=$1
  local offset=$2
  if [[ -n "$logfile" && -f "$logfile" && "$offset" =~ ^[0-9]+$ ]] && (( offset > 0 )); then
    local fp
    fp=$(set -o pipefail; head -c "$offset" "$logfile" 2>/dev/null | tail -c 64 | cksum) || fp=""
    if [[ -n "$fp" ]]; then
      printf '%s' "$fp"
      return 0
    fi
  fi
  return 0
}

record_service_log_start() {
  local name=$1
  local logfile=$2
  : >> "$logfile" || return $?
  local offset
  offset=$(service_log_offset "$logfile")
  SERVICE_LOG_START_OFFSETS["$name"]="$offset"
  SERVICE_LOG_START_FINGERPRINTS["$name"]=$(service_log_prefix_fingerprint "$logfile" "$offset")
}

wait_for_log() {
  local pid=$1
  local name=$2
  local logfile=$3
  local pattern=$4
  local timeout=${5:-60}
  local start
  start=$(date +%s)
  reset_wait_helper_exit_state
  local offset=${SERVICE_LOG_START_OFFSETS["$name"]:-}
  if [[ ! "$offset" =~ ^[0-9]+$ ]]; then
    echo "Could not determine log start for service '$name'" >&2
    return 1
  fi
  local fingerprint=""
  if [[ -n "${SERVICE_LOG_START_FINGERPRINTS[*]+x}" ]]; then
    fingerprint=${SERVICE_LOG_START_FINGERPRINTS["$name"]:-}
  fi
  local exited size current_fingerprint
  while true; do
    # Check liveness first so a finished child gets one final log read.
    exited=0
    kill -0 "$pid" 2>/dev/null || exited=1
    if (( offset > 0 )); then
      size=$(service_log_offset "$logfile")
      if [[ "$size" =~ ^[0-9]+$ ]]; then
        if (( size < offset )); then
          # A truncated log no longer contains the old launch prefix.
          offset=0
          fingerprint=""
        elif [[ -n "$fingerprint" ]]; then
          current_fingerprint=$(service_log_prefix_fingerprint "$logfile" "$offset")
          if [[ -n "$current_fingerprint" && "$current_fingerprint" != "$fingerprint" ]]; then
            # The log was truncated and rewritten past the old offset.
            offset=0
            fingerprint=""
          fi
        fi
      fi
    fi
    if (( offset == 0 )); then
      if grep -E -q -- "$pattern" "$logfile" 2>/dev/null; then return 0; fi
    elif grep -E -q -- "$pattern" < <(tail -c "+$((offset + 1))" "$logfile" 2>/dev/null); then
      return 0
    fi
    if declare -F poll_wait_control >/dev/null 2>&1; then
      poll_wait_control "$name" "$pid" || return 1
    fi
    if (( exited )); then
      record_wait_helper_exit "$pid"
      return 1
    fi
    if (( $(date +%s) - start >= timeout )); then
      echo "Timed out waiting for readiness log pattern for service '$name'" >&2
      return 1
    fi
    internal_poll_sleep
  done
}

wait_for_http() {
  local pid=$1
  local name=$2
  local url=$3
  local expected=$4
  local timeout=${5:-60}
  local start
  start=$(date +%s)
  reset_wait_helper_exit_state
  while true; do
    if declare -F poll_wait_control >/dev/null 2>&1; then
      poll_wait_control "$name" "$pid" || return 1
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      record_wait_helper_exit "$pid"
      return 1
    fi
    local elapsed remaining req_timeout code
    elapsed=$(( $(date +%s) - start ))
    remaining=$(( timeout - elapsed ))
    if (( remaining <= 0 )); then
      echo "Timed out waiting for HTTP $expected from $url for service '$name'" >&2
      return 1
    fi
    req_timeout=$remaining
    if (( req_timeout > 5 )); then
      req_timeout=5
    fi
    local curl_rc=0
    code=$(curl --silent --connect-timeout "$req_timeout" --max-time "$req_timeout" --output /dev/null --write-out '%{http_code}' "$url" 2>/dev/null) || curl_rc=$?
    if (( curl_rc == 0 )) && [[ "$code" == "$expected" ]] && kill -0 "$pid" 2>/dev/null; then
      return 0
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
      record_wait_helper_exit "$pid"
      return 1
    fi
    if (( $(date +%s) - start >= timeout )); then
      echo "Timed out waiting for HTTP $expected from $url for service '$name'" >&2
      return 1
    fi
    internal_poll_sleep
  done
}
