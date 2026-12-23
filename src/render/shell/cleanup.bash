report_service_times() {
  local now i started finished
  now=$(date +%s)
  for i in "${!SERVICE_NAMES[@]}"; do
    started=${SERVICE_STARTED_AT[i]:-}
    [[ -z "$started" ]] && continue
    finished=${SERVICE_FINISHED_AT[i]:-}
    [[ -z "$finished" ]] && finished=$now
    echo "[hpc-compose] service ${SERVICE_NAMES[i]}: $(( finished - started )) s, exit ${SERVICE_LAST_EXIT_CODE[i]:-none}"
  done
}

cleanup() {
  local code=$?
  trap - EXIT INT TERM
  [[ -n "${SUPERVISOR_FORWARD_SIGNAL:-}" ]] && trap - "$SUPERVISOR_FORWARD_SIGNAL"
  CLEANING_UP=1
  if [[ -n "$RECEIVED_SIGNAL" ]]; then
    append_event "job.signal_received" "" ",\"signal\":\"$(json_escape "$RECEIVED_SIGNAL")\""
  fi
  if (( SUPERVISOR_METRICS )); then
    stop_metrics_sampler
    if [[ -n "${METRICS_SUPERVISOR_DIR:-}" && -d "$METRICS_SUPERVISOR_DIR" && ! -L "$METRICS_SUPERVISOR_DIR" ]]; then
      rm -rf -- "$METRICS_SUPERVISOR_DIR" 2>/dev/null || true
    fi
  fi
  transition_lifecycle stopping
  local stage_out_status=0
  local assertion_status=0
  kill_services
  reap_services_after_cleanup
  if (( SUPERVISOR_PHASES )); then
    close_active_phases_on_exit "$code" || true
  fi
  report_service_times || true
  if (( SUPERVISOR_ASSERTIONS )); then
    evaluate_assertions || assertion_status=$?
    if (( code == 0 && assertion_status != 0 )); then
      code=$assertion_status
    fi
  fi
  if (( SUPERVISOR_ARTIFACTS )); then
    transition_lifecycle collecting_artifacts
    collect_artifacts "$code" || true
  fi
  if (( SUPERVISOR_STAGE && ${stage_out_eligible:-0} == 1 )); then
    transition_lifecycle staging_out
    stage_out_paths "$code" || stage_out_status=$?
    if (( stage_out_status != 0 )); then
      append_event "job.stage_out_failed" "" ",\"exit_code\":$stage_out_status"
      echo "Stage-out failed with status $stage_out_status; skipping scratch cleanup to preserve outputs" >&2
      if (( code == 0 )); then
        code=$stage_out_status
      fi
    fi
  fi
  JOB_FINISHED_AT="$(date +%s)"
  if [[ -n "$RECEIVED_SIGNAL" ]]; then
    JOB_STATUS="CANCELLED"
  elif (( code == 0 )); then
    JOB_STATUS="COMPLETED"
  else
    JOB_STATUS="FAILED"
  fi
  JOB_EXIT_CODE="$code"
  transition_lifecycle terminal
  append_event "job.finished" "" ",\"job_status\":\"$(json_escape "$JOB_STATUS")\",\"exit_code\":$code"
  if (( scratch_initialized && stage_out_status == 0 )); then
    cleanup_scratch "$code" || true
  fi
  cleanup_runtime_cache "$code" || true
  if [[ -n "${CONTROL_DIR:-}" ]]; then
    mkdir -p "$CONTROL_DIR" 2>/dev/null || true
    local stopped_tmp="$CONTROL_DIR/stopped.tmp.${BASHPID:-$$}"
    printf 'exit_code=%s\nattempt=%s\nrequest_id=%s\n' "$code" "${ATTEMPT:-0}" "${CONTROL_STOP_REQUEST_ID:-}" > "$stopped_tmp" 2>/dev/null && mv "$stopped_tmp" "$CONTROL_DIR/stopped" 2>/dev/null || true
  fi
  exit "$code"
}
scratch_initialized=0
stage_out_eligible=0
trap cleanup EXIT
trap 'RECEIVED_SIGNAL=INT; exit 130' INT
trap 'RECEIVED_SIGNAL=TERM; exit 143' TERM
