use super::features::ScriptFeatures;

pub(super) fn render_state_file_writer(out: &mut String, features: &ScriptFeatures) {
    out.push_str("write_state_file() {\n");
    out.push_str("  STATE_REVISION=$(( ${STATE_REVISION:-0} + 1 ))\n");
    out.push_str("  local updated_at\n");
    out.push_str("  updated_at=$(date +%s)\n");
    out.push_str("  local tmp_state=\"$STATE_FILE.tmp.${BASHPID:-$$}\"\n");
    out.push_str("  {\n");
    out.push_str("    printf '{\\n'\n");
    out.push_str("    printf '  \"state_schema_version\": 1,\\n'\n");
    out.push_str("    printf '  \"revision\": %s,\\n' \"$STATE_REVISION\"\n");
    out.push_str("    printf '  \"updated_at_unix\": %s,\\n' \"$updated_at\"\n");
    out.push_str("    printf '  \"backend\": \"%s\",\\n' \"$(json_escape \"$BACKEND\")\"\n");
    out.push_str("    printf '  \"job_status\": \"%s\",\\n' \"$(json_escape \"$JOB_STATUS\")\"\n");
    out.push_str("    printf '  \"lifecycle\": \"%s\",\\n' \"$(json_escape \"${JOB_LIFECYCLE:-running}\")\"\n");
    out.push_str(
        "    printf '  \"job_exit_code\": %s,\\n' \"$(json_number_or_null \"$JOB_EXIT_CODE\")\"\n",
    );
    out.push_str("    printf '  \"supervisor_pid\": %s,\\n' \"$(json_number_or_null \"$SUPERVISOR_PID\")\"\n");
    out.push_str("    printf '  \"job_started_at\": %s,\\n' \"$(json_number_or_null \"${JOB_STARTED_AT:-}\")\"\n");
    out.push_str("    printf '  \"job_finished_at\": %s,\\n' \"$(json_number_or_null \"${JOB_FINISHED_AT:-}\")\"\n");
    out.push_str("    if [[ \"$RESUME_ENABLED\" == \"1\" ]]; then\n");
    out.push_str("      printf '  \"attempt\": %s,\\n' \"$ATTEMPT\"\n");
    out.push_str("      printf '  \"is_resume\": %s,\\n' \"$(if [[ \"$IS_RESUME\" == \"1\" ]]; then printf true; else printf false; fi)\"\n");
    out.push_str(
        "      printf '  \"resume_dir\": \"%s\",\\n' \"$(json_escape \"$RESUME_HOST_PATH\")\"\n",
    );
    out.push_str("    else\n");
    out.push_str("      printf '  \"attempt\": null,\\n'\n");
    out.push_str("      printf '  \"is_resume\": null,\\n'\n");
    out.push_str("      printf '  \"resume_dir\": null,\\n'\n");
    out.push_str("    fi\n");
    out.push_str("    printf '  \"services\": ['\n");
    out.push_str("    local first=1\n");
    out.push_str("    local i\n");
    out.push_str("    for i in \"${!SERVICE_NAMES[@]}\"; do\n");
    out.push_str("      if (( first == 0 )); then\n");
    out.push_str("        printf ','\n");
    out.push_str("      fi\n");
    out.push_str("      printf '\\n    {\"service_name\":\"%s\",\"step_name\":\"%s\",\"log_path\":\"%s\",\"launch_index\":%s,\"launcher_pid\":%s,\"healthy\":%s,\"completed_successfully\":%s,\"readiness_configured\":%s,\"failure_policy_mode\":\"%s\",\"restart_count\":%s,\"failure_restart_count\":%s,\"last_restarted_at\":%s,\"max_restarts\":%s,\"window_seconds\":%s,\"max_restarts_in_window\":%s,\"restart_failures_in_window\":%s,\"restart_failure_timestamps\":%s,\"last_exit_code\":%s,\"started_at\":%s,\"last_started_at\":%s,\"ready_at\":%s,\"finished_at\":%s,\"backoff_until_unix\":%s,\"stop_reason\":%s,\"first_failure_at\":%s,\"first_failure_exit_code\":%s,\"first_failure_node\":%s,\"first_failure_rank\":%s,\"placement_mode\":%s,\"nodes\":%s,\"ntasks\":%s,\"ntasks_per_node\":%s,\"nodelist\":%s' \\\n");
    out.push_str("        \"$(json_escape \"${SERVICE_NAMES[i]}\")\" \\\n");
    out.push_str("        \"$(json_escape \"${SERVICE_STEP_NAMES[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_escape \"${SERVICE_LOG_PATHS[i]:-}\")\" \\\n");
    out.push_str("        \"$i\" \\\n");
    out.push_str("        \"${SERVICE_PIDS[i]:-0}\" \\\n");
    out.push_str("        \"$(if [[ \"${SERVICE_HEALTHY[i]:-0}\" == \"1\" ]]; then printf true; else printf false; fi)\" \\\n");
    out.push_str("        \"$(if [[ \"${SERVICE_COMPLETED_SUCCESSFULLY[i]:-0}\" == \"1\" ]]; then printf true; else printf false; fi)\" \\\n");
    out.push_str("        \"$(if [[ -n \"${SERVICE_READINESS_CONFIGURED[i]:-}\" ]] && [[ \"${SERVICE_READINESS_CONFIGURED[i]}\" == \"1\" ]]; then printf true; else printf false; fi)\" \\\n");
    out.push_str("        \"$(json_escape \"${SERVICE_FAILURE_POLICY_MODE[i]:-fail_job}\")\" \\\n");
    out.push_str("        \"${SERVICE_RESTART_COUNT[i]:-0}\" \\\n");
    out.push_str("        \"${SERVICE_FAILURE_RESTART_COUNT[i]:-0}\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_LAST_RESTARTED_AT[i]:-}\")\" \\\n");
    out.push_str("        \"${SERVICE_MAX_RESTARTS[i]:-0}\" \\\n");
    out.push_str("        \"${SERVICE_WINDOW_SECONDS[i]:-0}\" \\\n");
    out.push_str("        \"${SERVICE_MAX_RESTARTS_IN_WINDOW[i]:-0}\" \\\n");
    out.push_str("        \"${SERVICE_RESTART_FAILURES_IN_WINDOW[i]:-0}\" \\\n");
    out.push_str(
        "        \"$(json_number_array \"${SERVICE_RESTART_FAILURE_TIMESTAMPS[i]:-}\")\" \\\n",
    );
    out.push_str("        \"$(if [[ -n \"${SERVICE_LAST_EXIT_CODE[i]:-}\" ]]; then printf '%s' \"${SERVICE_LAST_EXIT_CODE[i]}\"; else printf null; fi)\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_STARTED_AT[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_LAST_STARTED_AT[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_READY_AT[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_FINISHED_AT[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_BACKOFF_UNTIL_UNIX[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_string_or_null \"${SERVICE_STOP_REASON[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_FIRST_FAILURE_AT[i]:-}\")\" \\\n");
    out.push_str(
        "        \"$(json_number_or_null \"${SERVICE_FIRST_FAILURE_EXIT_CODE[i]:-}\")\" \\\n",
    );
    out.push_str("        \"$(json_string_or_null \"${SERVICE_FIRST_FAILURE_NODE[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_string_or_null \"${SERVICE_FIRST_FAILURE_RANK[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_string_or_null \"${SERVICE_PLACEMENT_MODE[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_STEP_NODES[i]:-}\")\" \\\n");
    out.push_str("        \"$(json_number_or_null \"${SERVICE_STEP_NTASKS[i]:-}\")\" \\\n");
    out.push_str(
        "        \"$(json_number_or_null \"${SERVICE_STEP_NTASKS_PER_NODE[i]:-}\")\" \\\n",
    );
    out.push_str("        \"$(json_string_or_null \"${SERVICE_STEP_NODELIST[i]:-}\")\"\n");
    if features.assertions_enabled {
        out.push_str("      printf ',\"assertions\":{\"configured\":%s,\"status\":\"%s\",\"expected_exit_code\":%s,\"artifacts_contain\":%s,\"max_duration_seconds\":%s,\"duration_seconds\":%s,\"failures\":%s}' \\\n");
        out.push_str("        \"$(if [[ -n \"${SERVICE_ASSERT_EXIT_CODES[i]:-}\" || -n \"${SERVICE_ASSERT_ARTIFACT_PATTERNS[i]:-}\" || -n \"${SERVICE_ASSERT_MAX_DURATIONS[i]:-}\" ]]; then printf true; else printf false; fi)\" \\\n");
        out.push_str("        \"$(json_escape \"${SERVICE_ASSERT_STATUS[i]:-none}\")\" \\\n");
        out.push_str(
            "        \"$(json_number_or_null \"${SERVICE_ASSERT_EXIT_CODES[i]:-}\")\" \\\n",
        );
        out.push_str(
            "        \"$(json_string_or_null \"${SERVICE_ASSERT_ARTIFACT_PATTERNS[i]:-}\")\" \\\n",
        );
        out.push_str(
            "        \"$(json_number_or_null \"${SERVICE_ASSERT_MAX_DURATIONS[i]:-}\")\" \\\n",
        );
        out.push_str(
            "        \"$(json_number_or_null \"${SERVICE_ASSERT_DURATIONS[i]:-}\")\" \\\n",
        );
        out.push_str("        \"$(json_lines_array \"${SERVICE_ASSERT_FAILURES[i]:-}\")\"\n");
    }
    out.push_str("      printf '}'\n");
    out.push_str("      first=0\n");
    out.push_str("    done\n");
    out.push_str("    printf '\\n  ]\\n}\\n'\n");
    out.push_str("  } > \"$tmp_state\"\n");
    out.push_str("  mv \"$tmp_state\" \"$STATE_FILE\"\n");
    out.push_str("}\n\n");

    out.push_str("service_log_offset() {\n");
    out.push_str("  local logfile=${1:-}\n");
    out.push_str("  if [[ -n \"$logfile\" && -f \"$logfile\" ]]; then\n");
    out.push_str("    local bytes\n");
    out.push_str("    bytes=$(wc -c < \"$logfile\" 2>/dev/null | tr -d '[:space:]')\n");
    out.push_str("    if [[ \"$bytes\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("      printf '%s' \"$bytes\"\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  printf 'null'\n");
    out.push_str("}\n\n");

    out.push_str("append_event() {\n");
    out.push_str("  [[ \"${BASHPID:-$$}\" == \"${SUPERVISOR_PID:-}\" ]] || return 0\n");
    out.push_str("  [[ -n \"${EVENTS_FILE:-}\" ]] || return 0\n");
    out.push_str("  local kind=$1\n");
    out.push_str("  local service=${2:-}\n");
    out.push_str("  local extra_json=${3:-}\n");
    out.push_str("  EVENT_SEQ=$(( ${EVENT_SEQ:-0} + 1 ))\n");
    out.push_str("  local ts_unix\n");
    out.push_str("  ts_unix=$(date +%s)\n");
    out.push_str("  local attempt_num=${ATTEMPT:-0}\n");
    out.push_str("  [[ \"$attempt_num\" =~ ^[0-9]+$ ]] || attempt_num=0\n");
    out.push_str("  local line\n");
    out.push_str("  line=$(printf '{\"seq\":%s,\"ts_unix\":%s,\"attempt\":%s,\"kind\":\"%s\"' \"$EVENT_SEQ\" \"$ts_unix\" \"$attempt_num\" \"$(json_escape \"$kind\")\")\n");
    out.push_str("  if [[ -n \"$service\" ]]; then\n");
    out.push_str("    local svc_idx=${SERVICE_INDEX_BY_NAME[\"$service\"]:-}\n");
    out.push_str("    local svc_log=\"\"\n");
    out.push_str("    if [[ -n \"$svc_idx\" ]]; then\n");
    out.push_str("      svc_log=${SERVICE_LOG_PATHS[svc_idx]:-}\n");
    out.push_str("    fi\n");
    out.push_str("    local log_offset\n");
    out.push_str("    log_offset=$(service_log_offset \"$svc_log\")\n");
    out.push_str("    line+=$(printf ',\"service\":\"%s\",\"log_offset\":%s' \"$(json_escape \"$service\")\" \"$log_offset\")\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ -n \"$extra_json\" ]]; then\n");
    out.push_str("    line+=\"$extra_json\"\n");
    out.push_str("  fi\n");
    out.push_str("  line+='}'\n");
    out.push_str("  printf '%s\\n' \"$line\" >> \"$EVENTS_FILE\" 2>/dev/null || true\n");
    out.push_str("}\n\n");
}

pub(super) fn render_runtime_bootstrap(out: &mut String, features: &ScriptFeatures) {
    out.push_str("resolve_allocation_metadata\n");
    out.push_str("CONTROL_STOP_REQUESTED=0\n");
    out.push_str("CONTROL_STOP_REQUEST_ID=\"\"\n");
    out.push_str("if [[ -n \"${CONTROL_DIR:-}\" ]]; then\n");
    out.push_str(
        "  rm -f \"$CONTROL_DIR/stop.request\" \"$CONTROL_DIR/stopped\" 2>/dev/null || true\n",
    );
    out.push_str("  rm -rf \"$CONTROL_DIR/restart\" 2>/dev/null || true\n");
    out.push_str("fi\n");
    if features.scratch_enabled {
        out.push_str("init_scratch\n");
    }
    out.push_str("update_latest_runtime_links\n");
    out.push_str("write_resume_metadata\n");
    out.push_str("write_host_facts || true\n");
    out.push_str("write_state_file\n");
    out.push_str("if [[ \"$IS_RESUME\" == \"1\" ]]; then\n");
    out.push_str("  append_event \"job.started\" \"\" ',\"is_resume\":true'\n");
    out.push_str("else\n");
    out.push_str("  append_event \"job.started\" \"\" ',\"is_resume\":false'\n");
    out.push_str("fi\n");
    out.push_str("if (( ${ATTEMPT:-0} > 0 )); then\n");
    out.push_str("  append_event \"job.requeued\" \"\"\n");
    out.push_str("fi\n\n");
}

pub(super) fn render_process_teardown_helpers(out: &mut String, features: &ScriptFeatures) {
    // On real Slurm, sending SIGTERM directly to the `srun` launcher cancels
    // the step with SIGKILL instead of delivering SIGTERM to the step tasks.
    // Deliver SIGTERM via `scancel --signal=TERM <job>.<step>` when the live
    // step ID is visible, falling back to direct PID signaling for local runs
    // and fake-srun environments. On KILL escalation, signal both.
    out.push_str("signal_service_step() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  local sig=$2\n");
    out.push_str("  local pid=${SERVICE_PIDS[index]:-}\n");
    out.push_str("  local step_name=${SERVICE_STEP_NAMES[index]:-}\n");
    out.push_str("  local signaled_step=0\n");
    out.push_str("  if [[ \"${SLURM_JOB_ID:-}\" =~ ^[0-9]+$ && -n \"$step_name\" ]] && command -v scancel >/dev/null 2>&1 && command -v squeue >/dev/null 2>&1; then\n");
    out.push_str("    local line sid sname\n");
    out.push_str("    while IFS=' ' read -r sid sname; do\n");
    out.push_str("      if [[ -n \"$sid\" && \"$sname\" == \"$step_name\" ]]; then\n");
    out.push_str("        if scancel --signal=\"$sig\" \"$sid\" 2>/dev/null; then\n");
    out.push_str("          signaled_step=1\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str(
        "    done < <(squeue -j \"$SLURM_JOB_ID\" --steps -h -o '%i %j' 2>/dev/null || true)\n",
    );
    out.push_str("  fi\n");
    // The signal name is compared as a string: inside `(( ))` bash would read
    // `TERM`/`KILL` as variable names and abort cleanup under `set -u`.
    out.push_str(
        "  if [[ -n \"$pid\" ]] && { (( signaled_step == 0 )) || [[ \"$sig\" == \"KILL\" ]]; }; then\n",
    );
    out.push_str("    kill -\"$sig\" \"$pid\" 2>/dev/null || true\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("kill_services() {\n");
    out.push_str("  local grace_seconds=${TEARDOWN_GRACE_SECONDS:-15}\n");
    out.push_str("  local any_alive=0\n");
    out.push_str("  local i pid\n");
    out.push_str("  for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("    pid=${SERVICE_PIDS[i]:-}\n");
    out.push_str("    [[ -z \"$pid\" ]] && continue\n");
    out.push_str("    if kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      if [[ -z \"${SERVICE_STOP_REASON[i]:-}\" ]]; then\n");
    out.push_str("        SERVICE_STOP_REASON[i]=\"cleanup\"\n");
    out.push_str("      fi\n");
    out.push_str("      signal_service_step \"$i\" TERM\n");
    out.push_str("      any_alive=1\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("  if (( any_alive == 0 )); then\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local start\n");
    out.push_str("  start=$(date +%s)\n");
    out.push_str("  while true; do\n");
    out.push_str("    any_alive=0\n");
    out.push_str("    for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("      pid=${SERVICE_PIDS[i]:-}\n");
    out.push_str("      [[ -z \"$pid\" ]] && continue\n");
    out.push_str("      if kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("        any_alive=1\n");
    out.push_str("        break\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("    if (( any_alive == 0 )); then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if (( $(date +%s) - start >= grace_seconds )); then\n");
    out.push_str("      break\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("  for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("    pid=${SERVICE_PIDS[i]:-}\n");
    out.push_str("    [[ -z \"$pid\" ]] && continue\n");
    out.push_str("    if kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      signal_service_step \"$i\" KILL\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    if features.signal_forward_target.is_some() {
        // Batch-shell (`B:`) delivery only reaches this supervisor, so relay the
        // early-warning signal to each running service without exiting: the job
        // keeps running so the application can checkpoint before the time limit.
        out.push_str("forward_configured_signal() {\n");
        out.push_str("  local sig=$1\n");
        out.push_str("  append_event \"job.signal_forwarded\" \"\" \",\\\"signal\\\":\\\"$(json_escape \"$sig\")\\\"\"\n");
        out.push_str(
            "  echo \"received early-warning signal $sig; forwarding to running services\" >&2\n",
        );
        out.push_str("  for pid in \"${SERVICE_PIDS[@]:-}\"; do\n");
        out.push_str("    [[ -z \"$pid\" ]] && continue\n");
        out.push_str("    kill -s \"$sig\" \"$pid\" 2>/dev/null || true\n");
        out.push_str("  done\n");
        out.push_str("}\n\n");
    }

    out.push_str("reap_services_after_cleanup() {\n");
    out.push_str("  local i\n");
    out.push_str("  for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("    local pid=${SERVICE_PIDS[i]:-}\n");
    out.push_str("    [[ -z \"$pid\" ]] && continue\n");
    out.push_str("    local status=0\n");
    out.push_str("    wait \"$pid\" || status=$?\n");
    out.push_str("    handle_service_exit \"$i\" \"$status\" || true\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}

pub(super) fn render_cleanup_and_traps(out: &mut String, features: &ScriptFeatures) {
    // Emit per-service wall time in the batch output alongside the accounting
    // that `hpc-compose stats` reads.
    out.push_str("report_service_times() {\n");
    out.push_str("  local now i started finished\n");
    out.push_str("  now=$(date +%s)\n");
    out.push_str("  for i in \"${!SERVICE_NAMES[@]}\"; do\n");
    out.push_str("    started=${SERVICE_STARTED_AT[i]:-}\n");
    out.push_str("    [[ -z \"$started\" ]] && continue\n");
    out.push_str("    finished=${SERVICE_FINISHED_AT[i]:-}\n");
    out.push_str("    [[ -z \"$finished\" ]] && finished=$now\n");
    out.push_str("    echo \"[hpc-compose] service ${SERVICE_NAMES[i]}: $(( finished - started )) s, exit ${SERVICE_LAST_EXIT_CODE[i]:-none}\"\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
    out.push_str("cleanup() {\n");
    out.push_str("  local code=$?\n");
    out.push_str("  trap - EXIT INT TERM\n");
    out.push_str("  CLEANING_UP=1\n");
    out.push_str("  if [[ -n \"$RECEIVED_SIGNAL\" ]]; then\n");
    out.push_str("    append_event \"job.signal_received\" \"\" \",\\\"signal\\\":\\\"$(json_escape \"$RECEIVED_SIGNAL\")\\\"\"\n");
    out.push_str("  fi\n");
    if features.metrics_enabled {
        out.push_str("  stop_metrics_sampler\n");
    }
    out.push_str("  JOB_LIFECYCLE=\"stopping\"\n");
    out.push_str("  write_state_file\n");
    out.push_str("  local stage_out_status=0\n");
    if features.assertions_enabled {
        out.push_str("  local assertion_status=0\n");
    }
    out.push_str("  kill_services\n");
    out.push_str("  reap_services_after_cleanup\n");
    if features.phases_enabled {
        out.push_str("  close_active_phases_on_exit \"$code\" || true\n");
    }
    out.push_str("  report_service_times || true\n");
    if features.assertions_enabled {
        out.push_str("  evaluate_assertions || assertion_status=$?\n");
        out.push_str("  if (( assertion_status != 0 )); then\n");
        out.push_str("    if (( code == 0 )); then\n");
        out.push_str("      code=$assertion_status\n");
        out.push_str("    fi\n");
        out.push_str("  fi\n");
    }
    if features.artifacts_enabled {
        out.push_str("  JOB_LIFECYCLE=\"collecting_artifacts\"\n");
        out.push_str("  write_state_file\n");
        out.push_str("  collect_artifacts \"$code\" || true\n");
    }
    if features.stage_enabled {
        out.push_str("  JOB_LIFECYCLE=\"staging_out\"\n");
        out.push_str("  write_state_file\n");
        out.push_str("  stage_out_paths \"$code\" || stage_out_status=$?\n");
        out.push_str("  if (( stage_out_status != 0 )); then\n");
        out.push_str("    echo \"Stage-out failed with status $stage_out_status; skipping scratch cleanup to preserve outputs\" >&2\n");
        out.push_str("    if (( code == 0 )); then\n");
        out.push_str("      code=$stage_out_status\n");
        out.push_str("    fi\n");
        out.push_str("  fi\n");
    }
    out.push_str("  JOB_LIFECYCLE=\"terminal\"\n");
    out.push_str("  JOB_FINISHED_AT=\"$(date +%s)\"\n");
    out.push_str("  if [[ -n \"$RECEIVED_SIGNAL\" ]]; then\n");
    out.push_str("    JOB_STATUS=\"CANCELLED\"\n");
    out.push_str("  elif (( code == 0 )); then\n");
    out.push_str("    JOB_STATUS=\"COMPLETED\"\n");
    out.push_str("  else\n");
    out.push_str("    JOB_STATUS=\"FAILED\"\n");
    out.push_str("  fi\n");
    out.push_str("  JOB_EXIT_CODE=\"$code\"\n");
    out.push_str("  write_state_file\n");
    out.push_str("  append_event \"job.finished\" \"\" \",\\\"job_status\\\":\\\"$(json_escape \"$JOB_STATUS\")\\\",\\\"exit_code\\\":$code\"\n");
    if features.scratch_enabled {
        out.push_str("  if (( stage_out_status == 0 )); then\n");
        out.push_str("    cleanup_scratch \"$code\" || true\n");
        out.push_str("  fi\n");
    }
    // Runs after stage-out/artifacts so outputs persist before the per-job
    // runtime cache is reaped. No-op unless x-slurm.cleanup.runtime_cache opts in.
    out.push_str("  cleanup_runtime_cache \"$code\" || true\n");
    out.push_str("  if [[ -n \"${CONTROL_DIR:-}\" ]]; then\n");
    out.push_str("    mkdir -p \"$CONTROL_DIR\" 2>/dev/null || true\n");
    out.push_str("    local stopped_tmp=\"$CONTROL_DIR/stopped.tmp.${BASHPID:-$$}\"\n");
    out.push_str("    printf 'exit_code=%s\\nattempt=%s\\nrequest_id=%s\\n' \"$code\" \"${ATTEMPT:-0}\" \"${CONTROL_STOP_REQUEST_ID:-}\" > \"$stopped_tmp\" 2>/dev/null && mv \"$stopped_tmp\" \"$CONTROL_DIR/stopped\" 2>/dev/null || true\n");
    out.push_str("  fi\n");
    out.push_str("  exit \"$code\"\n");
    out.push_str("}\n");
    out.push_str("trap cleanup EXIT\n");
    out.push_str("trap 'RECEIVED_SIGNAL=INT; exit 130' INT\n");
    out.push_str("trap 'RECEIVED_SIGNAL=TERM; exit 143' TERM\n");
    if let Some(target) = features.signal_forward_target {
        out.push_str(&format!(
            "trap 'forward_configured_signal {target}' {target}\n"
        ));
    }
    // Record the allocation this run actually received at the top of the output.
    out.push_str("echo \"[hpc-compose] job ${SLURM_JOB_ID:-local}: ${SLURM_JOB_NUM_NODES:-1} node(s) ${SLURM_JOB_NODELIST:-$(hostname)}, ${SLURM_CPUS_ON_NODE:-?} CPU(s) on the first node, GPUs ${SLURM_JOB_GPUS:-none}, started $(date -u '+%Y-%m-%dT%H:%M:%SZ')\"\n");
    out.push('\n');
}

pub(super) fn render_service_registry(out: &mut String, features: &ScriptFeatures) {
    out.push_str("register_service() {\n");
    out.push_str("  local name=$1\n");
    out.push_str("  local pid=$2\n");
    out.push_str("  local step_name=$3\n");
    out.push_str("  local log_path=$4\n");
    out.push_str("  local failure_mode=$5\n");
    out.push_str("  local max_restarts=$6\n");
    out.push_str("  local backoff_seconds=$7\n");
    out.push_str("  local window_seconds=$8\n");
    out.push_str("  local max_restarts_in_window=$9\n");
    out.push_str("  local launch_fn=${10}\n");
    out.push_str("  local dependents_csv=${11}\n");
    out.push_str("  local placement_mode=${12}\n");
    out.push_str("  local step_nodes=${13}\n");
    out.push_str("  local step_ntasks=${14}\n");
    out.push_str("  local step_ntasks_per_node=${15}\n");
    out.push_str("  local step_nodelist=${16}\n");
    out.push_str("  local readiness_configured=${17}\n");
    out.push_str("  local host_epilogue_script=${18}\n");
    out.push_str("  local event_hooks_manifest=${19}\n");
    out.push_str("  local index=${SERVICE_INDEX_BY_NAME[\"$name\"]:-}\n");
    out.push_str("  local is_relaunch=0\n");
    out.push_str("  local launched_at\n");
    out.push_str("  launched_at=$(date +%s)\n");
    out.push_str("  if [[ -n \"$index\" ]]; then\n");
    out.push_str("    is_relaunch=1\n");
    out.push_str("    SERVICE_PIDS[index]=\"$pid\"\n");
    out.push_str("    SERVICE_STEP_NAMES[index]=\"$step_name\"\n");
    out.push_str("    SERVICE_LOG_PATHS[index]=\"$log_path\"\n");
    out.push_str("    SERVICE_HEALTHY[index]=\"0\"\n");
    out.push_str("    SERVICE_COMPLETED_SUCCESSFULLY[index]=\"0\"\n");
    out.push_str("    SERVICE_READINESS_CONFIGURED[index]=\"$readiness_configured\"\n");
    out.push_str("    SERVICE_READINESS_SETTLED[index]=\"0\"\n");
    out.push_str("    SERVICE_PLACEMENT_MODE[index]=\"$placement_mode\"\n");
    out.push_str("    SERVICE_STEP_NODES[index]=\"$step_nodes\"\n");
    out.push_str("    SERVICE_STEP_NTASKS[index]=\"$step_ntasks\"\n");
    out.push_str("    SERVICE_STEP_NTASKS_PER_NODE[index]=\"$step_ntasks_per_node\"\n");
    out.push_str("    SERVICE_STEP_NODELIST[index]=\"$step_nodelist\"\n");
    out.push_str("    if [[ -z \"${SERVICE_STARTED_AT[index]:-}\" ]]; then\n");
    out.push_str("      SERVICE_STARTED_AT[index]=\"$launched_at\"\n");
    out.push_str("    fi\n");
    out.push_str("    SERVICE_LAST_STARTED_AT[index]=\"$launched_at\"\n");
    out.push_str("    SERVICE_READY_AT[index]=\"\"\n");
    out.push_str("    SERVICE_FINISHED_AT[index]=\"\"\n");
    out.push_str("    SERVICE_BACKOFF_UNTIL_UNIX[index]=\"\"\n");
    out.push_str("    SERVICE_STOP_REASON[index]=\"\"\n");
    out.push_str("    SERVICE_HOST_EPILOGUE_SCRIPTS[index]=\"$host_epilogue_script\"\n");
    out.push_str("    SERVICE_HOST_EPILOGUE_RAN[index]=\"0\"\n");
    out.push_str("    SERVICE_EVENT_HOOK_MANIFESTS[index]=\"$event_hooks_manifest\"\n");
    out.push_str("    SERVICE_LAUNCH_FNS[index]=\"$launch_fn\"\n");
    out.push_str("    if [[ -n \"$dependents_csv\" ]]; then\n");
    out.push_str("      SERVICE_DEPENDENTS[index]=\"$dependents_csv\"\n");
    out.push_str("    fi\n");
    out.push_str("  else\n");
    out.push_str("    index=${#SERVICE_PIDS[@]}\n");
    out.push_str("    SERVICE_PIDS+=(\"$pid\")\n");
    out.push_str("    SERVICE_NAMES+=(\"$name\")\n");
    out.push_str("    SERVICE_STEP_NAMES+=(\"$step_name\")\n");
    out.push_str("    SERVICE_LOG_PATHS+=(\"$log_path\")\n");
    out.push_str("    SERVICE_HEALTHY+=(\"0\")\n");
    out.push_str("    SERVICE_COMPLETED_SUCCESSFULLY+=(\"0\")\n");
    out.push_str("    SERVICE_READINESS_CONFIGURED+=(\"$readiness_configured\")\n");
    out.push_str("    SERVICE_READINESS_SETTLED+=(\"0\")\n");
    out.push_str("    SERVICE_FAILURE_POLICY_MODE+=(\"$failure_mode\")\n");
    out.push_str("    SERVICE_MAX_RESTARTS+=(\"$max_restarts\")\n");
    out.push_str("    SERVICE_BACKOFF_SECONDS+=(\"$backoff_seconds\")\n");
    out.push_str("    SERVICE_WINDOW_SECONDS+=(\"$window_seconds\")\n");
    out.push_str("    SERVICE_MAX_RESTARTS_IN_WINDOW+=(\"$max_restarts_in_window\")\n");
    out.push_str("    SERVICE_RESTART_COUNT+=(\"0\")\n");
    out.push_str("    SERVICE_FAILURE_RESTART_COUNT+=(\"0\")\n");
    out.push_str("    SERVICE_LAST_RESTARTED_AT+=(\"\")\n");
    out.push_str("    SERVICE_RESTART_FAILURES_IN_WINDOW+=(\"0\")\n");
    out.push_str("    SERVICE_RESTART_FAILURE_TIMESTAMPS+=(\"\")\n");
    out.push_str("    SERVICE_LAST_EXIT_CODE+=(\"\")\n");
    out.push_str("    SERVICE_STARTED_AT+=(\"$launched_at\")\n");
    out.push_str("    SERVICE_LAST_STARTED_AT+=(\"$launched_at\")\n");
    out.push_str("    SERVICE_READY_AT+=(\"\")\n");
    out.push_str("    SERVICE_FINISHED_AT+=(\"\")\n");
    out.push_str("    SERVICE_BACKOFF_UNTIL_UNIX+=(\"\")\n");
    out.push_str("    SERVICE_STOP_REASON+=(\"\")\n");
    out.push_str("    SERVICE_FIRST_FAILURE_AT+=(\"\")\n");
    out.push_str("    SERVICE_FIRST_FAILURE_EXIT_CODE+=(\"\")\n");
    out.push_str("    SERVICE_FIRST_FAILURE_NODE+=(\"\")\n");
    out.push_str("    SERVICE_FIRST_FAILURE_RANK+=(\"\")\n");
    out.push_str("    SERVICE_PLACEMENT_MODE+=(\"$placement_mode\")\n");
    out.push_str("    SERVICE_STEP_NODES+=(\"$step_nodes\")\n");
    out.push_str("    SERVICE_STEP_NTASKS+=(\"$step_ntasks\")\n");
    out.push_str("    SERVICE_STEP_NTASKS_PER_NODE+=(\"$step_ntasks_per_node\")\n");
    out.push_str("    SERVICE_STEP_NODELIST+=(\"$step_nodelist\")\n");
    out.push_str("    SERVICE_HOST_EPILOGUE_SCRIPTS+=(\"$host_epilogue_script\")\n");
    out.push_str("    SERVICE_HOST_EPILOGUE_RAN+=(\"0\")\n");
    out.push_str("    SERVICE_EVENT_HOOK_MANIFESTS+=(\"$event_hooks_manifest\")\n");
    if features.assertions_enabled {
        out.push_str("    SERVICE_ASSERT_EXIT_CODES+=(\"\")\n");
        out.push_str("    SERVICE_ASSERT_ARTIFACT_PATTERNS+=(\"\")\n");
        out.push_str("    SERVICE_ASSERT_MAX_DURATIONS+=(\"\")\n");
        out.push_str("    SERVICE_ASSERT_DURATIONS+=(\"\")\n");
        out.push_str("    SERVICE_ASSERT_STATUS+=(\"none\")\n");
        out.push_str("    SERVICE_ASSERT_FAILURES+=(\"\")\n");
    }
    out.push_str("    SERVICE_LAUNCH_FNS+=(\"$launch_fn\")\n");
    out.push_str("    SERVICE_DEPENDENTS+=(\"$dependents_csv\")\n");
    out.push_str("    SERVICE_INDEX_BY_NAME[\"$name\"]=$index\n");
    out.push_str("  fi\n");
    out.push_str("  write_state_file\n");
    out.push_str("  if (( is_relaunch == 1 )); then\n");
    out.push_str("    append_event \"service.restarted\" \"$name\" \",\\\"restart_count\\\":${SERVICE_RESTART_COUNT[index]:-0},\\\"failure_restart_count\\\":${SERVICE_FAILURE_RESTART_COUNT[index]:-0}\"\n");
    out.push_str("  else\n");
    out.push_str("    append_event \"service.started\" \"$name\" \"\"\n");
    out.push_str("  fi\n");
    if features.phases_enabled {
        out.push_str("  on_service_phase_transition \"$name\" \"started\"\n");
    }
    out.push_str("}\n\n");

    out.push_str("prune_restart_window() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  local now=${2:-$(date +%s)}\n");
    out.push_str("  local window_seconds=${SERVICE_WINDOW_SECONDS[index]:-0}\n");
    out.push_str("  local raw_timestamps=${SERVICE_RESTART_FAILURE_TIMESTAMPS[index]:-}\n");
    out.push_str("  local -a kept=()\n");
    out.push_str("  local -a timestamps=()\n");
    out.push_str("  local ts\n");
    out.push_str("  if [[ -n \"$raw_timestamps\" ]]; then\n");
    out.push_str("    read -r -a timestamps <<< \"$raw_timestamps\"\n");
    out.push_str("    for ts in \"${timestamps[@]}\"; do\n");
    out.push_str("      [[ -z \"$ts\" ]] && continue\n");
    out.push_str("      if (( now - ts < window_seconds )); then\n");
    out.push_str("        kept+=(\"$ts\")\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("  fi\n");
    out.push_str("  SERVICE_RESTART_FAILURE_TIMESTAMPS[index]=\"${kept[*]:-}\"\n");
    out.push_str("  SERVICE_RESTART_FAILURES_IN_WINDOW[index]=\"${#kept[@]}\"\n");
    out.push_str("}\n\n");

    out.push_str("service_index_for() {\n");
    out.push_str("  local name=$1\n");
    out.push_str("  local index=${SERVICE_INDEX_BY_NAME[\"$name\"]:-}\n");
    out.push_str("  if [[ -z \"$index\" ]]; then\n");
    out.push_str("    echo \"Dependency '$name' was not launched\" >&2\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("  printf '%s' \"$index\"\n");
    out.push_str("}\n\n");
}

pub(super) fn render_dependency_wait_helpers(out: &mut String, features: &ScriptFeatures) {
    out.push_str("handle_control_stop_if_requested() {\n");
    out.push_str("  if (( ${CONTROL_STOP_REQUESTED:-0} == 1 )); then\n");
    out.push_str("    local idx\n");
    out.push_str("    for idx in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("      if [[ -n \"${SERVICE_PIDS[idx]:-}\" && -z \"${SERVICE_STOP_REASON[idx]:-}\" ]]; then\n");
    out.push_str("        SERVICE_STOP_REASON[idx]=\"graceful_stop\"\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("    exit 0\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("poll_wait_control() {\n");
    out.push_str("  local target_service=$1\n");
    out.push_str("  local tracked_pid=$2\n");
    out.push_str("  process_dev_restart_requests\n");
    if features.phases_enabled {
        out.push_str("  poll_phases\n");
    }
    out.push_str("  handle_control_stop_if_requested\n");
    out.push_str("  local idx=${SERVICE_INDEX_BY_NAME[\"$target_service\"]:-}\n");
    out.push_str(
        "  if [[ -n \"$idx\" && \"${SERVICE_PIDS[idx]:-}\" != \"$tracked_pid\" ]]; then\n",
    );
    out.push_str("    WAIT_HELPER_RESTARTED=1\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("  return 0\n");
    out.push_str("}\n\n");

    out.push_str("wait_for_service_started() {\n");
    out.push_str("  local dependency=$1\n");
    out.push_str("  local target=$2\n");
    out.push_str("  local index\n");
    out.push_str("  while true; do\n");
    out.push_str("    process_dev_restart_requests\n");
    out.push_str("    handle_control_stop_if_requested\n");
    out.push_str("    index=$(service_index_for \"$dependency\") || return 1\n");
    out.push_str("    local pid=${SERVICE_PIDS[index]:-}\n");
    out.push_str("    if [[ -z \"$pid\" ]]; then\n");
    out.push_str("      echo \"Dependency '$dependency' for service '$target' does not have a tracked pid\" >&2\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    local status=0\n");
    out.push_str("    wait \"$pid\" || status=$?\n");
    out.push_str("    handle_service_exit \"$index\" \"$status\"\n");
    out.push_str("    local handled_status=$?\n");
    out.push_str(
        "    if (( handled_status == 0 )) && [[ -n \"${SERVICE_PIDS[index]:-}\" ]]; then\n",
    );
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    if (( handled_status == 0 )); then\n");
    out.push_str("      echo \"Dependency '$dependency' exited with status $status before service '$target' could start\" >&2\n");
    out.push_str("    fi\n");
    out.push_str("    return 1\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("wait_for_service_healthy() {\n");
    out.push_str("  local dependency=$1\n");
    out.push_str("  local target=$2\n");
    out.push_str("  local wait_fn=$3\n");
    out.push_str("  local index\n");
    out.push_str("  while true; do\n");
    out.push_str("    process_dev_restart_requests\n");
    out.push_str("    handle_control_stop_if_requested\n");
    out.push_str("    index=$(service_index_for \"$dependency\") || return 1\n");
    out.push_str("    wait_for_service_started \"$dependency\" \"$target\" || return 1\n");
    out.push_str("    index=$(service_index_for \"$dependency\") || return 1\n");
    out.push_str("    if [[ \"${SERVICE_HEALTHY[index]:-0}\" == \"1\" ]]; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    local pid=${SERVICE_PIDS[index]}\n");
    out.push_str("    if \"$wait_fn\" \"$pid\" \"$dependency\"; then\n");
    out.push_str("      SERVICE_HEALTHY[index]=\"1\"\n");
    out.push_str("      SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("      if [[ -z \"${SERVICE_READY_AT[index]:-}\" ]]; then\n");
    out.push_str("        SERVICE_READY_AT[index]=\"$(date +%s)\"\n");
    out.push_str("      fi\n");
    out.push_str("      write_state_file\n");
    out.push_str("      append_event \"service.ready\" \"$dependency\" \"\"\n");
    if features.phases_enabled {
        out.push_str("      on_service_phase_transition \"$dependency\" \"healthy\"\n");
    }
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ \"${WAIT_HELPER_RESTARTED:-0}\" == \"1\" ]]; then\n");
    out.push_str("      WAIT_HELPER_RESTARTED=0\n");
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ \"$WAIT_HELPER_EXITED\" == \"1\" ]]; then\n");
    out.push_str("      local status=$WAIT_HELPER_EXIT_STATUS\n");
    out.push_str("      handle_service_exit \"$index\" \"$status\"\n");
    out.push_str("      local handled_status=$?\n");
    out.push_str(
        "      if (( handled_status == 0 )) && [[ -n \"${SERVICE_PIDS[index]:-}\" ]]; then\n",
    );
    out.push_str("        continue\n");
    out.push_str("      fi\n");
    out.push_str("      if (( handled_status == 0 )); then\n");
    out.push_str("        echo \"Dependency '$dependency' exited with status $status before it became healthy for service '$target'\" >&2\n");
    out.push_str("      fi\n");
    out.push_str("    fi\n");
    out.push_str("    return 1\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("wait_for_service_readiness() {\n");
    out.push_str("  local service=$1\n");
    out.push_str("  local wait_fn=$2\n");
    out.push_str("  local index\n");
    out.push_str("  while true; do\n");
    out.push_str("    process_dev_restart_requests\n");
    out.push_str("    handle_control_stop_if_requested\n");
    out.push_str("    index=$(service_index_for \"$service\") || return 1\n");
    out.push_str("    if [[ \"${SERVICE_HEALTHY[index]:-0}\" == \"1\" || \"${SERVICE_READINESS_SETTLED[index]:-0}\" == \"1\" ]]; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    local pid=${SERVICE_PIDS[index]:-}\n");
    out.push_str("    if [[ -z \"$pid\" ]]; then\n");
    out.push_str("      if [[ \"${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}\" == \"1\" || \"${SERVICE_LAST_EXIT_CODE[index]:-}\" == \"0\" ]]; then\n");
    out.push_str("        SERVICE_COMPLETED_SUCCESSFULLY[index]=\"1\"\n");
    out.push_str("        SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("        write_state_file\n");
    out.push_str("        return 0\n");
    out.push_str("      fi\n");
    out.push_str(
        "      if [[ \"${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}\" == \"ignore\" ]]; then\n",
    );
    out.push_str("        SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("        echo \"Service '$service' exited before passing readiness check; continuing because failure_policy is ignore\" >&2\n");
    out.push_str("        return 0\n");
    out.push_str("      fi\n");
    out.push_str("      echo \"Service '$service' exited before becoming healthy\" >&2\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if \"$wait_fn\" \"$pid\" \"$service\"; then\n");
    out.push_str("      SERVICE_HEALTHY[index]=\"1\"\n");
    out.push_str("      SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("      if [[ -z \"${SERVICE_READY_AT[index]:-}\" ]]; then\n");
    out.push_str("        SERVICE_READY_AT[index]=\"$(date +%s)\"\n");
    out.push_str("      fi\n");
    out.push_str("      write_state_file\n");
    out.push_str("      append_event \"service.ready\" \"$service\" \"\"\n");
    if features.phases_enabled {
        out.push_str("      on_service_phase_transition \"$service\" \"healthy\"\n");
    }
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ \"${WAIT_HELPER_RESTARTED:-0}\" == \"1\" ]]; then\n");
    out.push_str("      WAIT_HELPER_RESTARTED=0\n");
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ \"$WAIT_HELPER_EXITED\" == \"1\" ]]; then\n");
    out.push_str("      local status=$WAIT_HELPER_EXIT_STATUS\n");
    out.push_str("      local handled_status=0\n");
    out.push_str("      handle_service_exit \"$index\" \"$status\" || handled_status=$?\n");
    out.push_str(
        "      if (( handled_status == 0 )) && [[ -n \"${SERVICE_PIDS[index]:-}\" ]]; then\n",
    );
    out.push_str("        continue\n");
    out.push_str("      fi\n");
    out.push_str(
        "      if (( handled_status == 0 )) && [[ \"${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}\" == \"1\" ]]; then\n",
    );
    out.push_str("        SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("        return 0\n");
    out.push_str("      fi\n");
    out.push_str(
        "      if [[ \"${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}\" == \"ignore\" ]]; then\n",
    );
    out.push_str("        SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("        return 0\n");
    out.push_str("      fi\n");
    out.push_str("      if (( handled_status == 0 )); then\n");
    out.push_str("        echo \"Service '$service' exited with status $status before becoming healthy\" >&2\n");
    out.push_str("      fi\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str(
        "    if [[ \"${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}\" == \"ignore\" ]]; then\n",
    );
    out.push_str("      SERVICE_READINESS_SETTLED[index]=\"1\"\n");
    out.push_str("      echo \"Service '$service' timed out waiting for readiness; continuing because failure_policy is ignore\" >&2\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ -z \"${SERVICE_FIRST_FAILURE_EXIT_CODE[index]:-}\" ]]; then\n");
    out.push_str("      SERVICE_FIRST_FAILURE_AT[index]=\"$(date +%s)\"\n");
    out.push_str("      SERVICE_FIRST_FAILURE_EXIT_CODE[index]=\"1\"\n");
    out.push_str("      SERVICE_FIRST_FAILURE_NODE[index]=\"$(first_word \"${SERVICE_STEP_NODELIST[index]:-}\")\"\n");
    out.push_str("      SERVICE_FIRST_FAILURE_RANK[index]=\"\"\n");
    out.push_str("    fi\n");
    out.push_str("    return 1\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("wait_for_service_completed_successfully() {\n");
    out.push_str("  local dependency=$1\n");
    out.push_str("  local target=$2\n");
    out.push_str("  local index\n");
    out.push_str("  while true; do\n");
    out.push_str("    process_dev_restart_requests\n");
    out.push_str("    handle_control_stop_if_requested\n");
    out.push_str("    index=$(service_index_for \"$dependency\") || return 1\n");
    out.push_str("    if [[ \"${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}\" == \"1\" ]]; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    local pid=${SERVICE_PIDS[index]:-}\n");
    out.push_str("    if [[ -z \"$pid\" ]]; then\n");
    out.push_str("      if [[ \"${SERVICE_LAST_EXIT_CODE[index]:-}\" == \"0\" ]]; then\n");
    out.push_str("        SERVICE_COMPLETED_SUCCESSFULLY[index]=\"1\"\n");
    out.push_str("        write_state_file\n");
    out.push_str("        return 0\n");
    out.push_str("      fi\n");
    out.push_str("      echo \"Dependency '$dependency' for service '$target' did not complete successfully\" >&2\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    local restarted=0\n");
    out.push_str("    while kill -0 \"$pid\" 2>/dev/null; do\n");
    out.push_str("      process_dev_restart_requests\n");
    if features.phases_enabled {
        out.push_str("      poll_phases\n");
    }
    out.push_str("      handle_control_stop_if_requested\n");
    out.push_str("      if [[ \"${SERVICE_PIDS[index]:-}\" != \"$pid\" ]]; then\n");
    out.push_str("        restarted=1\n");
    out.push_str("        break\n");
    out.push_str("      fi\n");
    out.push_str("      internal_poll_sleep\n");
    out.push_str("    done\n");
    out.push_str("    if (( restarted == 1 )); then\n");
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    local status=0\n");
    out.push_str("    wait \"$pid\" || status=$?\n");
    out.push_str("    handle_service_exit \"$index\" \"$status\"\n");
    out.push_str("    local handled_status=$?\n");
    out.push_str("    if (( handled_status != 0 )); then\n");
    out.push_str("      echo \"Dependency '$dependency' failed with status $handled_status before service '$target' could start\" >&2\n");
    out.push_str("      return \"$handled_status\"\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ \"${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}\" == \"1\" ]]; then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("emit_dependency_failure_diagnostic() {\n");
    out.push_str("  local failed_service=$1\n");
    out.push_str("  local index\n");
    out.push_str("  index=$(service_index_for \"$failed_service\") || return 0\n");
    out.push_str("  local dependents_csv=${SERVICE_DEPENDENTS[index]:-}\n");
    out.push_str("  [[ -z \"$dependents_csv\" ]] && return 0\n");
    out.push_str("  local formatted=${dependents_csv//,/ , }\n");
    out.push_str("  echo \"Service '$failed_service' is required by: $formatted\" >&2\n");
    out.push_str("}\n\n");
}

pub(super) fn render_exit_handler_and_monitor(out: &mut String, features: &ScriptFeatures) {
    out.push_str("write_service_exit_marker() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  local status=$2\n");
    out.push_str("  local service_name=${SERVICE_NAMES[index]:-unknown}\n");
    out.push_str("  local marker_name\n");
    out.push_str("  marker_name=$(printf '%s' \"$service_name\" | tr -c 'A-Za-z0-9_.-' '_')\n");
    out.push_str("  local marker=\"$SERVICE_EXIT_MARKER_DIR/${marker_name}.jsonl\"\n");
    out.push_str("  mkdir -p \"$SERVICE_EXIT_MARKER_DIR\"\n");
    out.push_str("  printf '{\"service\":\"%s\",\"exit_code\":%s,\"at_unix\":%s,\"node\":%s,\"rank\":%s,\"nodelist\":%s}\\n' \\\n");
    out.push_str("    \"$(json_escape \"$service_name\")\" \\\n");
    out.push_str("    \"$status\" \\\n");
    out.push_str("    \"$(date +%s)\" \\\n");
    out.push_str("    \"$(json_string_or_null \"${SERVICE_FIRST_FAILURE_NODE[index]:-}\")\" \\\n");
    out.push_str("    \"$(json_string_or_null \"${SERVICE_FIRST_FAILURE_RANK[index]:-}\")\" \\\n");
    out.push_str(
        "    \"$(json_string_or_null \"${SERVICE_STEP_NODELIST[index]:-}\")\" >> \"$marker\"\n",
    );
    out.push_str("}\n\n");

    out.push_str("handle_service_exit() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  local status=$2\n");
    out.push_str("  local name=${SERVICE_NAMES[index]:-}\n");
    out.push_str("  local mode=${SERVICE_FAILURE_POLICY_MODE[index]:-fail_job}\n");
    out.push_str("  local max_restarts=${SERVICE_MAX_RESTARTS[index]:-0}\n");
    out.push_str("  local restart_count=${SERVICE_RESTART_COUNT[index]:-0}\n");
    out.push_str("  local failure_restart_count=${SERVICE_FAILURE_RESTART_COUNT[index]:-0}\n");
    out.push_str("  local backoff_seconds=${SERVICE_BACKOFF_SECONDS[index]:-0}\n");
    out.push_str("  local window_seconds=${SERVICE_WINDOW_SECONDS[index]:-0}\n");
    out.push_str("  local max_restarts_in_window=${SERVICE_MAX_RESTARTS_IN_WINDOW[index]:-0}\n");
    out.push_str("  local launch_fn=${SERVICE_LAUNCH_FNS[index]:-}\n");
    out.push_str("  local logfile=${SERVICE_LOG_PATHS[index]:-}\n");
    out.push_str("  local host_epilogue_script=${SERVICE_HOST_EPILOGUE_SCRIPTS[index]:-}\n");
    out.push_str("  SERVICE_PIDS[index]=''\n");
    out.push_str("  local effective_status=$status\n");
    out.push_str("  if [[ -n \"$host_epilogue_script\" && \"${SERVICE_HOST_EPILOGUE_RAN[index]:-0}\" != \"1\" ]]; then\n");
    out.push_str("    SERVICE_HOST_EPILOGUE_RAN[index]=\"1\"\n");
    out.push_str("    local epilogue_status=0\n");
    out.push_str("    run_host_hook \"$host_epilogue_script\" \"$name\" epilogue \"$logfile\" \"$status\" || epilogue_status=$?\n");
    out.push_str("    if (( epilogue_status != 0 )); then\n");
    out.push_str(
        "      echo \"Service '$name' epilogue exited with status $epilogue_status\" >&2\n",
    );
    out.push_str("      if (( status == 0 )); then\n");
    out.push_str("        effective_status=$epilogue_status\n");
    out.push_str("      fi\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  status=$effective_status\n");
    out.push_str("  SERVICE_FINISHED_AT[index]=\"$(date +%s)\"\n");
    out.push_str("  SERVICE_LAST_EXIT_CODE[index]=\"$status\"\n");
    out.push_str("  if (( status != 0 )) && [[ \"$CLEANING_UP\" != \"1\" ]] && [[ -z \"${SERVICE_STOP_REASON[index]:-}\" ]] && [[ -z \"${SERVICE_FIRST_FAILURE_EXIT_CODE[index]:-}\" ]]; then\n");
    out.push_str("    SERVICE_FIRST_FAILURE_AT[index]=\"$(date +%s)\"\n");
    out.push_str("    SERVICE_FIRST_FAILURE_EXIT_CODE[index]=\"$status\"\n");
    out.push_str("    SERVICE_FIRST_FAILURE_NODE[index]=\"$(first_word \"${SERVICE_STEP_NODELIST[index]:-}\")\"\n");
    out.push_str("    SERVICE_FIRST_FAILURE_RANK[index]=\"\"\n");
    out.push_str("  fi\n");
    // Lifecycle marker: a timestamped command-exit line in the service log, so a
    // completed/failed run is visible inline alongside its output (complements the
    // machine-readable exit marker written next).
    out.push_str("  printf '[hpc-compose] %s service %s: command exited rc=%s\\n' \"$(date -u '+%Y-%m-%dT%H:%M:%SZ')\" \"${SERVICE_NAMES[index]:-?}\" \"$status\" >>\"${SERVICE_LOG_PATHS[index]}\" 2>/dev/null || true\n");
    out.push_str("  write_service_exit_marker \"$index\" \"$status\" || true\n");
    out.push_str("  local event_node=\"${SERVICE_FIRST_FAILURE_NODE[index]:-$(first_word \"${SERVICE_STEP_NODELIST[index]:-}\")}\"\n");
    out.push_str("  append_event \"service.exited\" \"$name\" \",\\\"exit_code\\\":$status,\\\"stop_reason\\\":$(json_string_or_null \"${SERVICE_STOP_REASON[index]:-}\"),\\\"node\\\":$(json_string_or_null \"$event_node\")\"\n");
    out.push_str("  if [[ \"$mode\" == \"restart_on_failure\" ]]; then\n");
    out.push_str("    prune_restart_window \"$index\"\n");
    out.push_str("  fi\n");
    out.push_str("  write_state_file\n");
    out.push_str("  if [[ \"$CLEANING_UP\" == \"1\" ]]; then\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    if features.phases_enabled {
        out.push_str("  local phase_suppress_too_short=0\n");
        out.push_str("  if (( status != 0 )); then\n");
        out.push_str("    phase_suppress_too_short=1\n");
        out.push_str("  fi\n");
        out.push_str(
            "  on_service_phase_transition \"$name\" \"exited\" \"$phase_suppress_too_short\"\n",
        );
    }
    out.push_str("  if (( status == 0 )); then\n");
    out.push_str("    SERVICE_COMPLETED_SUCCESSFULLY[index]=\"1\"\n");
    out.push_str("    write_state_file\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ \"$mode\" == \"ignore\" ]]; then\n");
    out.push_str(
        "    echo \"Service '$name' exited with status $status; continuing because failure_policy is ignore\" >&2\n",
    );
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ \"$mode\" == \"restart_on_failure\" ]]; then\n");
    out.push_str(
        "    local restart_failures_in_window=${SERVICE_RESTART_FAILURES_IN_WINDOW[index]:-0}\n",
    );
    out.push_str("    if (( failure_restart_count >= max_restarts )); then\n");
    out.push_str(
        "      echo \"Service '$name' exited with status $status after $failure_restart_count/$max_restarts restarts\" >&2\n",
    );
    out.push_str("      emit_dependency_failure_diagnostic \"$name\"\n");
    out.push_str("      return \"$status\"\n");
    out.push_str("    fi\n");
    out.push_str("    if (( restart_failures_in_window >= max_restarts_in_window )); then\n");
    out.push_str(
        "      echo \"Service '$name' exited with status $status after $restart_failures_in_window/$max_restarts_in_window restart-triggering exits in ${window_seconds}s\" >&2\n",
    );
    if features.hooks_enabled {
        out.push_str(
            "      run_service_event_hooks \"$index\" window_exhausted \"$status\" || true\n",
        );
    }
    out.push_str("      emit_dependency_failure_diagnostic \"$name\"\n");
    out.push_str("      return \"$status\"\n");
    out.push_str("    fi\n");
    out.push_str("    local now\n");
    out.push_str("    now=$(date +%s)\n");
    out.push_str(
        "    SERVICE_RESTART_FAILURE_TIMESTAMPS[index]=\"${SERVICE_RESTART_FAILURE_TIMESTAMPS[index]:-} $now\"\n",
    );
    out.push_str(
        "    SERVICE_RESTART_FAILURE_TIMESTAMPS[index]=\"${SERVICE_RESTART_FAILURE_TIMESTAMPS[index]# }\"\n",
    );
    out.push_str("    prune_restart_window \"$index\" \"$now\"\n");
    out.push_str("    local next_restart=$((restart_count + 1))\n");
    out.push_str("    local next_failure_restart=$((failure_restart_count + 1))\n");
    out.push_str("    SERVICE_RESTART_COUNT[index]=\"$next_restart\"\n");
    out.push_str("    SERVICE_FAILURE_RESTART_COUNT[index]=\"$next_failure_restart\"\n");
    out.push_str("    write_state_file\n");
    out.push_str("    if [[ -z \"$launch_fn\" ]]; then\n");
    out.push_str(
        "      echo \"Service '$name' requested restart but no launch function is registered\" >&2\n",
    );
    out.push_str("      emit_dependency_failure_diagnostic \"$name\"\n");
    out.push_str("      return \"$status\"\n");
    out.push_str("    fi\n");
    if features.hooks_enabled {
        out.push_str("    run_service_event_hooks \"$index\" restart \"$status\" || true\n");
    }
    out.push_str("    if (( backoff_seconds > 0 )); then\n");
    out.push_str("      SERVICE_BACKOFF_UNTIL_UNIX[index]=$(( $(date +%s) + backoff_seconds ))\n");
    out.push_str("      write_state_file\n");
    out.push_str("      append_event \"service.backoff\" \"$name\" \",\\\"backoff_seconds\\\":$backoff_seconds,\\\"backoff_until_unix\\\":${SERVICE_BACKOFF_UNTIL_UNIX[index]},\\\"failure_restart_count\\\":$next_failure_restart\"\n");
    out.push_str("      sleep \"$backoff_seconds\"\n");
    out.push_str("      SERVICE_BACKOFF_UNTIL_UNIX[index]=\"\"\n");
    out.push_str("    fi\n");
    out.push_str(
        "    echo \"Service '$name' exited with status $status; restarting ($next_failure_restart/$max_restarts)\" >&2\n",
    );
    out.push_str("    \"$launch_fn\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  echo \"Service '$name' exited with status $status\" >&2\n");
    out.push_str("  emit_dependency_failure_diagnostic \"$name\"\n");
    out.push_str("  return \"$status\"\n");
    out.push_str("}\n\n");

    out.push_str("restart_service_for_dev() {\n");
    out.push_str("  local name=$1\n");
    out.push_str("  local index=${SERVICE_INDEX_BY_NAME[\"$name\"]:-}\n");
    out.push_str("  if [[ -z \"$index\" ]]; then\n");
    out.push_str("    echo \"control restart requested unknown service '$name'\" >&2\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("  local pid=${SERVICE_PIDS[index]:-}\n");
    out.push_str("  local grace_seconds=${TEARDOWN_GRACE_SECONDS:-15}\n");
    out.push_str("  if [[ -n \"$pid\" ]]; then\n");
    out.push_str("    local was_signaled=0\n");
    out.push_str("    if kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("      was_signaled=1\n");
    out.push_str("      echo \"Control request: stopping service '$name'\" >&2\n");
    out.push_str("      signal_service_step \"$index\" TERM\n");
    out.push_str("      local stop_start\n");
    out.push_str("      stop_start=$(date +%s)\n");
    out.push_str("      while kill -0 \"$pid\" 2>/dev/null; do\n");
    out.push_str("        if (( $(date +%s) - stop_start >= grace_seconds )); then\n");
    out.push_str("          signal_service_step \"$index\" KILL\n");
    out.push_str("          break\n");
    out.push_str("        fi\n");
    out.push_str("        internal_poll_sleep\n");
    out.push_str("      done\n");
    out.push_str("    fi\n");
    out.push_str("    local exit_status=0\n");
    out.push_str("    wait \"$pid\" 2>/dev/null || exit_status=$?\n");
    out.push_str("    SERVICE_PIDS[index]=''\n");
    out.push_str("    local event_node\n");
    out.push_str("    event_node=$(first_word \"${SERVICE_STEP_NODELIST[index]:-}\")\n");
    out.push_str("    local restart_stop_reason=\"\"\n");
    out.push_str("    if (( was_signaled == 1 )); then\n");
    out.push_str("      restart_stop_reason=\"manual_restart\"\n");
    out.push_str("    fi\n");
    out.push_str("    append_event \"service.exited\" \"$name\" \",\\\"exit_code\\\":$exit_status,\\\"stop_reason\\\":$(json_string_or_null \"$restart_stop_reason\"),\\\"node\\\":$(json_string_or_null \"$event_node\")\"\n");
    if features.phases_enabled {
        out.push_str("    local phase_suppress_too_short=0\n");
        out.push_str("    if (( was_signaled == 1 || exit_status != 0 )); then\n");
        out.push_str("      phase_suppress_too_short=1\n");
        out.push_str("    fi\n");
        out.push_str(
            "    on_service_phase_transition \"$name\" \"exited\" \"$phase_suppress_too_short\"\n",
        );
    }
    out.push_str("  fi\n");
    out.push_str("  SERVICE_PIDS[index]=''\n");
    out.push_str("  SERVICE_HEALTHY[index]='0'\n");
    out.push_str("  SERVICE_COMPLETED_SUCCESSFULLY[index]='0'\n");
    out.push_str("  SERVICE_READINESS_SETTLED[index]='0'\n");
    out.push_str("  SERVICE_LAST_EXIT_CODE[index]=''\n");
    out.push_str("  SERVICE_READY_AT[index]=''\n");
    out.push_str("  SERVICE_FINISHED_AT[index]=''\n");
    out.push_str("  SERVICE_BACKOFF_UNTIL_UNIX[index]=''\n");
    out.push_str("  SERVICE_STOP_REASON[index]=''\n");
    out.push_str("  SERVICE_RESTART_COUNT[index]=$(( ${SERVICE_RESTART_COUNT[index]:-0} + 1 ))\n");
    out.push_str("  SERVICE_LAST_RESTARTED_AT[index]=$(date +%s)\n");
    out.push_str("  write_state_file\n");
    out.push_str("  local launch_fn=${SERVICE_LAUNCH_FNS[index]:-}\n");
    out.push_str("  if [[ -z \"$launch_fn\" ]]; then\n");
    out.push_str("    echo \"control restart requested service '$name' but no launch function is registered\" >&2\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("  echo \"Control request: restarting service '$name'\" >&2\n");
    out.push_str("  \"$launch_fn\"\n");
    out.push_str("}\n\n");

    out.push_str("process_dev_restart_requests() {\n");
    out.push_str("  local control_root=\"${CONTROL_DIR:-${HPC_COMPOSE_DEV_CONTROL_DIR:-}}\"\n");
    out.push_str("  [[ -n \"$control_root\" ]] || return 0\n");
    out.push_str("  if [[ -f \"$control_root/stop.request\" ]]; then\n");
    out.push_str("    local stop_line\n");
    out.push_str("    while IFS= read -r stop_line; do\n");
    out.push_str("      if [[ \"$stop_line\" == request_id=* ]]; then\n");
    out.push_str("        CONTROL_STOP_REQUEST_ID=\"${stop_line#request_id=}\"\n");
    out.push_str("      fi\n");
    out.push_str("    done < \"$control_root/stop.request\"\n");
    out.push_str("    echo \"Control request: graceful stop requested\" >&2\n");
    out.push_str("    append_event \"job.graceful_stop_requested\" \"\" \",\\\"request_id\\\":$(json_string_or_null \"${CONTROL_STOP_REQUEST_ID:-}\")\"\n");
    out.push_str("    rm -f \"$control_root/stop.request\" || true\n");
    out.push_str("    CONTROL_STOP_REQUESTED=1\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local request_dir=\"$control_root/restart\"\n");
    out.push_str("  [[ -d \"$request_dir\" ]] || return 0\n");
    out.push_str("  local shopt_state\n");
    out.push_str("  shopt_state=$(shopt -p nullglob || true)\n");
    out.push_str("  shopt -s nullglob\n");
    out.push_str("  local -a request_files=(\"$request_dir\"/*.request)\n");
    out.push_str("  eval \"$shopt_state\"\n");
    out.push_str("  local request_file\n");
    out.push_str("  for request_file in \"${request_files[@]}\"; do\n");
    out.push_str("    [[ -f \"$request_file\" ]] || continue\n");
    out.push_str("    local -a requested_services=()\n");
    out.push_str("    local request_id=\"\"\n");
    out.push_str("    local request_stem=${request_file##*/}\n");
    out.push_str("    request_stem=${request_stem%.request}\n");
    out.push_str("    local service_name\n");
    out.push_str("    while IFS= read -r service_name; do\n");
    out.push_str("      [[ -z \"$service_name\" ]] && continue\n");
    out.push_str("      if [[ \"$service_name\" == request_id=* ]]; then\n");
    out.push_str("        request_id=\"${service_name#request_id=}\"\n");
    out.push_str("        continue\n");
    out.push_str("      fi\n");
    out.push_str("      requested_services+=(\"$service_name\")\n");
    out.push_str("    done < \"$request_file\"\n");
    out.push_str("    if [[ -z \"$request_id\" ]]; then\n");
    out.push_str("      request_id=$request_stem\n");
    out.push_str("    fi\n");
    out.push_str("    rm -f \"$request_file\" || true\n");
    out.push_str("    local -a restarted_services=()\n");
    out.push_str("    local -a skipped_services=()\n");
    out.push_str("    for service_name in \"${requested_services[@]}\"; do\n");
    out.push_str("      append_event \"service.restart_requested\" \"$service_name\" \",\\\"request_id\\\":$(json_string_or_null \"$request_id\")\"\n");
    out.push_str("      if restart_service_for_dev \"$service_name\"; then\n");
    out.push_str("        restarted_services+=(\"$service_name\")\n");
    out.push_str("      else\n");
    out.push_str("        skipped_services+=(\"$service_name\")\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("    if [[ -n \"$request_id\" ]]; then\n");
    out.push_str("      local ack_file=\"$request_dir/ack-$request_id\"\n");
    out.push_str("      local ack_tmp=\"$ack_file.tmp.${BASHPID:-$$}\"\n");
    out.push_str("      local ack_services ack_skipped\n");
    out.push_str("      ack_services=$(IFS=,; printf '%s' \"${restarted_services[*]:-}\")\n");
    out.push_str("      ack_skipped=$(IFS=,; printf '%s' \"${skipped_services[*]:-}\")\n");
    out.push_str("      printf 'request_id=%s\\nrestarted_at=%s\\nservices=%s\\nskipped=%s\\n' \"$request_id\" \"$(date +%s)\" \"$ack_services\" \"$ack_skipped\" > \"$ack_tmp\" && mv \"$ack_tmp\" \"$ack_file\" || true\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("complete_on_satisfied() {\n");
    out.push_str("  if (( ${#COMPLETE_ON_SERVICES[@]} == 0 )); then\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("  local name index\n");
    out.push_str("  for name in \"${COMPLETE_ON_SERVICES[@]}\"; do\n");
    out.push_str("    index=${SERVICE_INDEX_BY_NAME[\"$name\"]:-}\n");
    out.push_str("    if [[ -z \"$index\" ]]; then\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ \"${SERVICE_COMPLETED_SUCCESSFULLY[index]:-0}\" != \"1\" ]]; then\n");
    out.push_str("      return 1\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("  return 0\n");
    out.push_str("}\n\n");

    out.push_str("monitor_services() {\n");
    out.push_str("  CONTROL_STOP_REQUESTED=0\n");
    out.push_str("  while true; do\n");
    out.push_str("    process_dev_restart_requests\n");
    if features.phases_enabled {
        out.push_str("    poll_phases\n");
    }
    out.push_str("    if (( CONTROL_STOP_REQUESTED == 1 )); then\n");
    out.push_str("      for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("        if [[ -n \"${SERVICE_PIDS[i]:-}\" && -z \"${SERVICE_STOP_REASON[i]:-}\" ]]; then\n");
    out.push_str("          SERVICE_STOP_REASON[i]=\"graceful_stop\"\n");
    out.push_str("        fi\n");
    out.push_str("      done\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("      if [[ \"${SERVICE_READINESS_CONFIGURED[i]:-0}\" == \"1\" && \"${SERVICE_HEALTHY[i]:-0}\" != \"1\" && \"${SERVICE_READINESS_SETTLED[i]:-0}\" != \"1\" && -n \"${SERVICE_PIDS[i]:-}\" ]]; then\n");
    out.push_str("        local launch_fn=${SERVICE_LAUNCH_FNS[i]:-}\n");
    out.push_str("        if [[ -n \"$launch_fn\" ]]; then\n");
    out.push_str("          local wait_fn=\"wait_until_${launch_fn#launch_}_ready\"\n");
    out.push_str(
        "          wait_for_service_readiness \"${SERVICE_NAMES[i]}\" \"$wait_fn\" || return $?\n",
    );
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("    local tracked=0\n");
    out.push_str("    for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("      local pid=${SERVICE_PIDS[i]}\n");
    out.push_str("      [[ -z \"$pid\" ]] && continue\n");
    out.push_str("      tracked=$((tracked + 1))\n");
    out.push_str("      if kill -0 \"$pid\" 2>/dev/null; then\n");
    out.push_str("        continue\n");
    out.push_str("      fi\n");
    out.push_str("      if wait \"$pid\"; then\n");
    out.push_str("        handle_service_exit \"$i\" 0\n");
    out.push_str("        local handled_status=$?\n");
    out.push_str("        if (( handled_status != 0 )); then\n");
    out.push_str("          return \"$handled_status\"\n");
    out.push_str("        fi\n");
    out.push_str("      else\n");
    out.push_str("        local status=$?\n");
    out.push_str("        handle_service_exit \"$i\" \"$status\"\n");
    out.push_str("        local handled_status=$?\n");
    out.push_str("        if (( handled_status != 0 )); then\n");
    out.push_str("          return \"$handled_status\"\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("    if complete_on_satisfied; then\n");
    out.push_str("      append_event \"job.complete_on_triggered\" \"\"\n");
    out.push_str("      for i in \"${!SERVICE_PIDS[@]}\"; do\n");
    out.push_str("        if [[ -n \"${SERVICE_PIDS[i]:-}\" && -z \"${SERVICE_STOP_REASON[i]:-}\" ]]; then\n");
    out.push_str("          SERVICE_STOP_REASON[i]=\"completed_trigger\"\n");
    out.push_str("        fi\n");
    out.push_str("      done\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if (( tracked == 0 )); then\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}
