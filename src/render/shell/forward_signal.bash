forward_configured_signal() {
  (( ${CLEANING_UP:-0} )) && return 0
  local sig=$1
  local pid
  local escaped_sig=$sig
  escaped_sig=${escaped_sig//\\/\\\\}
  escaped_sig=${escaped_sig//\"/\\\"}
  escaped_sig=${escaped_sig//$'\n'/\\n}
  escaped_sig=${escaped_sig//$'\r'/\\r}
  escaped_sig=${escaped_sig//$'\t'/\\t}
  append_event "job.signal_forwarded" "" ",\"signal\":\"$escaped_sig\""
  echo "received early-warning signal $sig; forwarding to running services" >&2
  for pid in "${SERVICE_PIDS[@]+"${SERVICE_PIDS[@]}"}"; do
    [[ -z "$pid" ]] && continue
    kill -s "$sig" "$pid" 2>/dev/null || true
  done
}
