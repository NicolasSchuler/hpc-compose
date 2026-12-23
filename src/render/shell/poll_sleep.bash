# Internal polling backoff helper shared across wait and supervisor loops.

internal_poll_sleep() {
  local interval="${HPC_COMPOSE_INTERNAL_POLL_SECONDS:-1}"
  if [[ "$interval" =~ ^([1-9][0-9]?(\.[0-9]+)?|0\.[0-9]*[1-9][0-9]*)$ ]] && (( 10#${interval%%.*} <= 60 )); then
    if sleep "$interval" 2>/dev/null; then
      return 0
    fi
  fi
  sleep 1
}
