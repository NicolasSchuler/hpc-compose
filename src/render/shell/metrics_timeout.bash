# Per-tick timeout helpers shared by batch metrics sampler and per-node fanout.

metrics_tick_timeout_seconds_into() {
  local __mt_out_var=$1
  local __mt_override="${HPC_COMPOSE_METRICS_TIMEOUT_SECONDS:-}"
  if [[ "$__mt_override" =~ ^[0-9]+$ ]] && (( 10#$__mt_override >= 1 )); then
    printf -v "$__mt_out_var" '%d' "$(( 10#$__mt_override ))"
    return 0
  fi
  local __mt_interval="${METRICS_INTERVAL_SECONDS:-5}"
  if [[ ! "$__mt_interval" =~ ^[0-9]+$ ]]; then
    __mt_interval=5
  fi
  local __mt_budget=$(( 10#$__mt_interval - 1 ))
  if (( __mt_budget < 2 )); then
    __mt_budget=2
  elif (( __mt_budget > 30 )); then
    __mt_budget=30
  fi
  printf -v "$__mt_out_var" '%s' "$__mt_budget"
}

metrics_tick_timeout_seconds() {
  local __mt_val=""
  metrics_tick_timeout_seconds_into __mt_val
  printf '%s' "$__mt_val"
}

run_with_budget_seconds() {
  local budget=$1
  shift
  if [[ "$budget" =~ ^[0-9]+$ ]]; then
    budget=$(( 10#$budget ))
  fi
  if command -v timeout >/dev/null 2>&1; then
    timeout "$budget" "$@"
    return $?
  fi
  "$@" <&0 &
  local child_pid=$!
  local deadline=$(( $(date +%s) + budget ))
  while kill -0 "$child_pid" 2>/dev/null; do
    if (( $(date +%s) >= deadline )); then
      kill -TERM "$child_pid" 2>/dev/null || true
      sleep 0.2 2>/dev/null || sleep 1
      kill -KILL "$child_pid" 2>/dev/null || true
      wait "$child_pid" 2>/dev/null || true
      return 124
    fi
    sleep 0.1 2>/dev/null || sleep 1
  done
  local child_rc=0
  wait "$child_pid" || child_rc=$?
  return "$child_rc"
}

run_with_metrics_timeout() {
  local budget=""
  metrics_tick_timeout_seconds_into budget
  run_with_budget_seconds "$budget" "$@"
}
