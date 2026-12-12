transition_lifecycle() {
  JOB_LIFECYCLE=$1
  write_state_file
}

write_state_file() {
  STATE_REVISION=$(( ${STATE_REVISION:-0} + 1 ))
  local updated_at
  printf -v updated_at '%(%s)T' -1
  local tmp_state="$STATE_FILE.tmp.${BASHPID:-$$}"
  {
    printf '{\n'
    printf '  "state_schema_version": 1,\n'
    printf '  "revision": %s,\n' "$STATE_REVISION"
    printf '  "updated_at_unix": %s,\n' "$updated_at"
    printf '  "backend": "'; json_escape "$BACKEND"; printf '",\n'
    printf '  "job_status": "'; json_escape "$JOB_STATUS"; printf '",\n'
    printf '  "lifecycle": "'; json_escape "${JOB_LIFECYCLE:-running}"; printf '",\n'
    printf '  "job_exit_code": '; json_number_or_null "$JOB_EXIT_CODE"; printf ',\n'
    printf '  "supervisor_pid": '; json_number_or_null "$SUPERVISOR_PID"; printf ',\n'
    printf '  "job_started_at": '; json_number_or_null "${JOB_STARTED_AT:-}"; printf ',\n'
    printf '  "job_finished_at": '; json_number_or_null "${JOB_FINISHED_AT:-}"; printf ',\n'
    if [[ "$RESUME_ENABLED" == "1" ]]; then
      printf '  "attempt": %s,\n' "$ATTEMPT"
      if [[ "$IS_RESUME" == "1" ]]; then
        printf '  "is_resume": true,\n'
      else
        printf '  "is_resume": false,\n'
      fi
      printf '  "resume_dir": "'; json_escape "$RESUME_HOST_PATH"; printf '",\n'
    else
      printf '  "attempt": null,\n'
      printf '  "is_resume": null,\n'
      printf '  "resume_dir": null,\n'
    fi
    printf '  "services": ['
    local first=1
    local i healthy_json completed_json readiness_json exit_code_json assert_configured_json
    for i in "${!SERVICE_NAMES[@]}"; do
      if (( first == 0 )); then
        printf ','
      fi
      if [[ "${SERVICE_HEALTHY[i]:-0}" == "1" ]]; then healthy_json=true; else healthy_json=false; fi
      if [[ "${SERVICE_COMPLETED_SUCCESSFULLY[i]:-0}" == "1" ]]; then completed_json=true; else completed_json=false; fi
      if [[ -n "${SERVICE_READINESS_CONFIGURED[i]:-}" && "${SERVICE_READINESS_CONFIGURED[i]}" == "1" ]]; then readiness_json=true; else readiness_json=false; fi
      if [[ -n "${SERVICE_LAST_EXIT_CODE[i]:-}" ]]; then exit_code_json="${SERVICE_LAST_EXIT_CODE[i]}"; else exit_code_json=null; fi
      printf '\n    {"service_name":"'; json_escape "${SERVICE_NAMES[i]}"
      printf '","step_name":"'; json_escape "${SERVICE_STEP_NAMES[i]:-}"
      printf '","log_path":"'; json_escape "${SERVICE_LOG_PATHS[i]:-}"
      printf '","launch_index":%s,"launcher_pid":%s,"healthy":%s,"completed_successfully":%s,"readiness_configured":%s,"failure_policy_mode":"' \
        "$i" "${SERVICE_PIDS[i]:-0}" "$healthy_json" "$completed_json" "$readiness_json"
      json_escape "${SERVICE_FAILURE_POLICY_MODE[i]:-fail_job}"
      printf '","restart_count":%s,"failure_restart_count":%s,"last_restarted_at":' \
        "${SERVICE_RESTART_COUNT[i]:-0}" "${SERVICE_FAILURE_RESTART_COUNT[i]:-0}"
      json_number_or_null "${SERVICE_LAST_RESTARTED_AT[i]:-}"
      printf ',"max_restarts":%s,"window_seconds":%s,"max_restarts_in_window":%s,"restart_failures_in_window":%s,"restart_failure_timestamps":' \
        "${SERVICE_MAX_RESTARTS[i]:-0}" "${SERVICE_WINDOW_SECONDS[i]:-0}" "${SERVICE_MAX_RESTARTS_IN_WINDOW[i]:-0}" "${SERVICE_RESTART_FAILURES_IN_WINDOW[i]:-0}"
      json_number_array "${SERVICE_RESTART_FAILURE_TIMESTAMPS[i]:-}"
      printf ',"last_exit_code":%s,"started_at":' "$exit_code_json"
      json_number_or_null "${SERVICE_STARTED_AT[i]:-}"
      printf ',"last_started_at":'; json_number_or_null "${SERVICE_LAST_STARTED_AT[i]:-}"
      printf ',"ready_at":'; json_number_or_null "${SERVICE_READY_AT[i]:-}"
      printf ',"finished_at":'; json_number_or_null "${SERVICE_FINISHED_AT[i]:-}"
      printf ',"backoff_until_unix":'; json_number_or_null "${SERVICE_BACKOFF_UNTIL_UNIX[i]:-}"
      printf ',"stop_reason":'; json_string_or_null "${SERVICE_STOP_REASON[i]:-}"
      printf ',"first_failure_at":'; json_number_or_null "${SERVICE_FIRST_FAILURE_AT[i]:-}"
      printf ',"first_failure_exit_code":'; json_number_or_null "${SERVICE_FIRST_FAILURE_EXIT_CODE[i]:-}"
      printf ',"first_failure_node":'; json_string_or_null "${SERVICE_FIRST_FAILURE_NODE[i]:-}"
      printf ',"first_failure_rank":'; json_string_or_null "${SERVICE_FIRST_FAILURE_RANK[i]:-}"
      printf ',"placement_mode":'; json_string_or_null "${SERVICE_PLACEMENT_MODE[i]:-}"
      printf ',"nodes":'; json_number_or_null "${SERVICE_STEP_NODES[i]:-}"
      printf ',"ntasks":'; json_number_or_null "${SERVICE_STEP_NTASKS[i]:-}"
      printf ',"ntasks_per_node":'; json_number_or_null "${SERVICE_STEP_NTASKS_PER_NODE[i]:-}"
      printf ',"nodelist":'; json_string_or_null "${SERVICE_STEP_NODELIST[i]:-}"
      if (( SUPERVISOR_ASSERTIONS )); then
        if [[ -n "${SERVICE_ASSERT_EXIT_CODES[i]:-}" || -n "${SERVICE_ASSERT_ARTIFACT_PATTERNS[i]:-}" || -n "${SERVICE_ASSERT_MAX_DURATIONS[i]:-}" ]]; then
          assert_configured_json=true
        else
          assert_configured_json=false
        fi
        printf ',"assertions":{"configured":%s,"status":"' "$assert_configured_json"
        json_escape "${SERVICE_ASSERT_STATUS[i]:-none}"
        printf '","expected_exit_code":'; json_number_or_null "${SERVICE_ASSERT_EXIT_CODES[i]:-}"
        printf ',"artifacts_contain":'; json_string_or_null "${SERVICE_ASSERT_ARTIFACT_PATTERNS[i]:-}"
        printf ',"max_duration_seconds":'; json_number_or_null "${SERVICE_ASSERT_MAX_DURATIONS[i]:-}"
        printf ',"duration_seconds":'; json_number_or_null "${SERVICE_ASSERT_DURATIONS[i]:-}"
        printf ',"failures":'; json_lines_array "${SERVICE_ASSERT_FAILURES[i]:-}"
        printf '}'
      fi
      printf '}'
      first=0
    done
    printf '\n  ]\n}\n'
  } > "$tmp_state"
  mv "$tmp_state" "$STATE_FILE"
}
