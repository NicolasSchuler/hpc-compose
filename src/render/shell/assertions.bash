append_assert_failure() {
  local index=$1
  local message=$2
  if [[ -n "${SERVICE_ASSERT_FAILURES[index]:-}" ]]; then
    SERVICE_ASSERT_FAILURES[index]+=$'\n'
  fi
  SERVICE_ASSERT_FAILURES[index]+="$message"
}

assertion_configured() {
  local index=$1
  [[ -n "${SERVICE_ASSERT_EXIT_CODES[index]:-}" || -n "${SERVICE_ASSERT_ARTIFACT_PATTERNS[index]:-}" || -n "${SERVICE_ASSERT_MAX_DURATIONS[index]:-}" ]]
}

evaluate_service_assertions() {
  local index=$1
  local name=${SERVICE_NAMES[index]:-unknown}
  if ! assertion_configured "$index"; then
    SERVICE_ASSERT_STATUS[index]="none"
    SERVICE_ASSERT_FAILURES[index]=""
    return 0
  fi
  SERVICE_ASSERT_STATUS[index]="passed"
  SERVICE_ASSERT_FAILURES[index]=""
  if [[ -n "$RECEIVED_SIGNAL" ]]; then
    SERVICE_ASSERT_STATUS[index]="skipped"
    append_assert_failure "$index" "skipped because job received signal $RECEIVED_SIGNAL"
    return 0
  fi
  local failed=0
  local expected_exit=${SERVICE_ASSERT_EXIT_CODES[index]:-}
  if [[ -n "$expected_exit" ]]; then
    local actual_exit=${SERVICE_LAST_EXIT_CODE[index]:-}
    if [[ -z "$actual_exit" ]]; then
      append_assert_failure "$index" "expected exit_code $expected_exit, but no exit code was recorded"
      failed=1
    elif [[ "$actual_exit" != "$expected_exit" ]]; then
      append_assert_failure "$index" "expected exit_code $expected_exit, got $actual_exit"
      failed=1
    fi
  fi
  local artifact_pattern=${SERVICE_ASSERT_ARTIFACT_PATTERNS[index]:-}
  if [[ -n "$artifact_pattern" ]]; then
    local host_pattern="$JOB_TMP${artifact_pattern#@JOB_CONTAINER_DIR@}"
    local shopt_state
    shopt_state=$(shopt -p nullglob globstar dotglob || true)
    shopt -s nullglob globstar dotglob
    local match_count=0
    local matched
    while IFS= read -r matched; do
      [[ -n "$matched" ]] || continue
      match_count=$((match_count + 1))
      break
    done < <(compgen -G "$host_pattern" || true)
    eval "$shopt_state"
    if (( match_count == 0 )); then
      append_assert_failure "$index" "expected artifacts_contain '$artifact_pattern' to match at least one path"
      failed=1
    fi
  fi
  local max_duration=${SERVICE_ASSERT_MAX_DURATIONS[index]:-}
  if [[ -n "$max_duration" ]]; then
    local started_at=${SERVICE_STARTED_AT[index]:-}
    local finished_at=${SERVICE_FINISHED_AT[index]:-}
    if [[ -z "$started_at" || -z "$finished_at" ]]; then
      append_assert_failure "$index" "expected max_duration_seconds $max_duration, but service runtime was not fully recorded"
      failed=1
    else
      local duration=$(( finished_at >= started_at ? finished_at - started_at : 0 ))
      SERVICE_ASSERT_DURATIONS[index]="$duration"
      if (( duration > max_duration )); then
        append_assert_failure "$index" "expected max_duration_seconds <= $max_duration, got $duration"
        failed=1
      fi
    fi
  fi
  if (( failed != 0 )); then
    SERVICE_ASSERT_STATUS[index]="failed"
    echo "Assertions failed for service '$name': ${SERVICE_ASSERT_FAILURES[index]//$'\n'/; }" >&2
    return 1
  fi
  return 0
}

evaluate_assertions() {
  local status=0
  local i
  for i in "${!SERVICE_NAMES[@]}"; do
    evaluate_service_assertions "$i" || status=1
  done
  return "$status"
}
