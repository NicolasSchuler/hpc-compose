pub(super) fn render_metrics_helpers(out: &mut String) {
    render_metrics_meta_and_status_helpers(out);
    render_gpu_metrics_collectors(out);
    render_slurm_metrics_collector(out);
    render_cpu_metrics_collectors(out);
    render_metrics_diagnostics_collectors(out);
    render_metrics_lifecycle_helpers(out);
}

fn render_metrics_meta_and_status_helpers(out: &mut String) {
    out.push_str("json_bool_from_flag() {\n");
    out.push_str("  if [[ \"${1:-0}\" == \"1\" ]]; then\n");
    out.push_str("    printf true\n");
    out.push_str("  else\n");
    out.push_str("    printf false\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("metrics_timestamp() {\n");
    out.push_str("  date -u +%Y-%m-%dT%H:%M:%SZ\n");
    out.push_str("}\n\n");

    out.push_str(metrics_timeout_helpers_body());
    out.push('\n');

    out.push_str("metrics_warning_once() {\n");
    out.push_str("  local collector=$1\n");
    out.push_str("  local message=$2\n");
    out.push_str("  case \"$collector\" in\n");
    out.push_str("    gpu)\n");
    out.push_str("      [[ \"$GPU_WARNING_EMITTED\" == \"1\" ]] && return 0\n");
    out.push_str("      GPU_WARNING_EMITTED=1\n");
    out.push_str("      ;;\n");
    out.push_str("    slurm)\n");
    out.push_str("      [[ \"$SLURM_WARNING_EMITTED\" == \"1\" ]] && return 0\n");
    out.push_str("      SLURM_WARNING_EMITTED=1\n");
    out.push_str("      ;;\n");
    out.push_str("    cpu)\n");
    out.push_str("      [[ \"$CPU_WARNING_EMITTED\" == \"1\" ]] && return 0\n");
    out.push_str("      CPU_WARNING_EMITTED=1\n");
    out.push_str("      ;;\n");
    out.push_str("    steps)\n");
    out.push_str("      [[ \"$STEPS_WARNING_EMITTED\" == \"1\" ]] && return 0\n");
    out.push_str("      STEPS_WARNING_EMITTED=1\n");
    out.push_str("      ;;\n");
    out.push_str("  esac\n");
    out.push_str("  echo \"metrics warning [$collector]: $message\" >&2\n");
    out.push_str("}\n\n");

    out.push_str("append_coverage_event() {\n");
    out.push_str("  [[ -n \"${COVERAGE_METRICS_FILE:-}\" ]] || return 0\n");
    out.push_str("  local collector=$1\n");
    out.push_str("  local scope=$2\n");
    out.push_str("  local expected_nodes=$3\n");
    out.push_str("  local observed_nodes=$4\n");
    out.push_str("  local degraded=$5\n");
    out.push_str("  local reason=$6\n");
    out.push_str("  local ts=${7:-}\n");
    out.push_str("  if [[ -z \"$ts\" ]]; then\n");
    out.push_str("    ts=$(date -u +%s)\n");
    out.push_str("  fi\n");
    out.push_str("  printf '{\"ts\":%s,\"collector\":\"%s\",\"scope\":%s,\"expected_nodes\":%s,\"observed_nodes\":%s,\"degraded\":%s,\"reason\":%s}\\n' \\\n");
    out.push_str("    \"$ts\" \\\n");
    out.push_str("    \"$(json_escape \"$collector\")\" \\\n");
    out.push_str("    \"$(json_string_or_null \"$scope\")\" \\\n");
    out.push_str("    \"$expected_nodes\" \\\n");
    out.push_str("    \"$observed_nodes\" \\\n");
    out.push_str("    \"$(json_bool_from_flag \"$degraded\")\" \\\n");
    out.push_str("    \"$(json_string_or_null \"$reason\")\" >> \"$COVERAGE_METRICS_FILE\"\n");
    out.push_str("}\n\n");

    out.push_str("persist_coverage_state() {\n");
    out.push_str("  [[ -n \"${METRICS_DIR:-}\" ]] || return 0\n");
    out.push_str("  local state_file=\"$METRICS_DIR/.coverage.state\"\n");
    out.push_str("  local tmp_state=\"$state_file.tmp.${BASHPID:-$$}\"\n");
    out.push_str("  {\n");
    out.push_str(
        "    printf 'GPU_COVERAGE_DEGRADED_TICKS=%q\\n' \"${GPU_COVERAGE_DEGRADED_TICKS:-0}\"\n",
    );
    out.push_str("    printf 'GPU_COVERAGE_FIRST_DEGRADED_REASON=%q\\n' \"${GPU_COVERAGE_FIRST_DEGRADED_REASON:-}\"\n");
    out.push_str(
        "    printf 'CPU_COVERAGE_DEGRADED_TICKS=%q\\n' \"${CPU_COVERAGE_DEGRADED_TICKS:-0}\"\n",
    );
    out.push_str("    printf 'CPU_COVERAGE_FIRST_DEGRADED_REASON=%q\\n' \"${CPU_COVERAGE_FIRST_DEGRADED_REASON:-}\"\n");
    out.push_str("  } > \"$tmp_state\" 2>/dev/null && mv \"$tmp_state\" \"$state_file\" 2>/dev/null || true\n");
    out.push_str("}\n\n");

    out.push_str("load_coverage_state() {\n");
    out.push_str("  [[ -n \"${METRICS_DIR:-}\" ]] || return 0\n");
    out.push_str("  local state_file=\"$METRICS_DIR/.coverage.state\"\n");
    out.push_str("  if [[ -r \"$state_file\" ]]; then\n");
    out.push_str("    # shellcheck disable=SC1090\n");
    out.push_str("    source \"$state_file\" 2>/dev/null || true\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("record_gpu_coverage_tick() {\n");
    out.push_str("  local tick_scope=$1\n");
    out.push_str("  local tick_observed=$2\n");
    out.push_str("  local tick_degraded=$3\n");
    out.push_str("  local tick_reason=$4\n");
    out.push_str("  local tick_ts=${5:-}\n");
    out.push_str("  GPU_COVERAGE_SCOPE=$tick_scope\n");
    out.push_str("  GPU_COVERAGE_OBSERVED_NODES=$tick_observed\n");
    out.push_str("  append_coverage_event gpu \"$tick_scope\" \"$GPU_COVERAGE_EXPECTED_NODES\" \"$tick_observed\" \"$tick_degraded\" \"$tick_reason\" \"$tick_ts\"\n");
    out.push_str("  if (( tick_degraded == 1 )); then\n");
    out.push_str("    GPU_COVERAGE_DEGRADED_TICKS=$(( ${GPU_COVERAGE_DEGRADED_TICKS:-0} + 1 ))\n");
    out.push_str("    if [[ -z \"${GPU_COVERAGE_FIRST_DEGRADED_REASON:-}\" && -n \"$tick_reason\" ]]; then\n");
    out.push_str("      GPU_COVERAGE_FIRST_DEGRADED_REASON=$tick_reason\n");
    out.push_str("    fi\n");
    out.push_str("    GPU_COVERAGE_DEGRADED=1\n");
    out.push_str(
        "    GPU_COVERAGE_REASON=\"${GPU_COVERAGE_FIRST_DEGRADED_REASON:-$tick_reason}\"\n",
    );
    out.push_str("  elif (( ${GPU_COVERAGE_DEGRADED_TICKS:-0} > 0 )); then\n");
    out.push_str("    GPU_COVERAGE_DEGRADED=1\n");
    out.push_str("    GPU_COVERAGE_REASON=\"${GPU_COVERAGE_FIRST_DEGRADED_REASON:-transient degraded GPU coverage}\"\n");
    out.push_str("  else\n");
    out.push_str("    GPU_COVERAGE_DEGRADED=0\n");
    out.push_str("    GPU_COVERAGE_REASON=\"\"\n");
    out.push_str("  fi\n");
    out.push_str("  persist_coverage_state\n");
    out.push_str("}\n\n");

    out.push_str("record_cpu_coverage_tick() {\n");
    out.push_str("  local tick_scope=$1\n");
    out.push_str("  local tick_observed=$2\n");
    out.push_str("  local tick_degraded=$3\n");
    out.push_str("  local tick_reason=$4\n");
    out.push_str("  local tick_ts=${5:-}\n");
    out.push_str("  CPU_COVERAGE_SCOPE=$tick_scope\n");
    out.push_str("  CPU_COVERAGE_OBSERVED_NODES=$tick_observed\n");
    out.push_str("  append_coverage_event cpu \"$tick_scope\" \"$CPU_COVERAGE_EXPECTED_NODES\" \"$tick_observed\" \"$tick_degraded\" \"$tick_reason\" \"$tick_ts\"\n");
    out.push_str("  if (( tick_degraded == 1 )); then\n");
    out.push_str("    CPU_COVERAGE_DEGRADED_TICKS=$(( ${CPU_COVERAGE_DEGRADED_TICKS:-0} + 1 ))\n");
    out.push_str("    if [[ -z \"${CPU_COVERAGE_FIRST_DEGRADED_REASON:-}\" && -n \"$tick_reason\" ]]; then\n");
    out.push_str("      CPU_COVERAGE_FIRST_DEGRADED_REASON=$tick_reason\n");
    out.push_str("    fi\n");
    out.push_str("    CPU_COVERAGE_DEGRADED=1\n");
    out.push_str(
        "    CPU_COVERAGE_REASON=\"${CPU_COVERAGE_FIRST_DEGRADED_REASON:-$tick_reason}\"\n",
    );
    out.push_str("  elif (( ${CPU_COVERAGE_DEGRADED_TICKS:-0} > 0 )); then\n");
    out.push_str("    CPU_COVERAGE_DEGRADED=1\n");
    out.push_str("    CPU_COVERAGE_REASON=\"${CPU_COVERAGE_FIRST_DEGRADED_REASON:-transient degraded CPU coverage}\"\n");
    out.push_str("  else\n");
    out.push_str("    CPU_COVERAGE_DEGRADED=0\n");
    out.push_str("    CPU_COVERAGE_REASON=\"\"\n");
    out.push_str("  fi\n");
    out.push_str("  persist_coverage_state\n");
    out.push_str("}\n\n");

    out.push_str("write_metrics_meta() {\n");
    out.push_str("  local tmp_meta=\"$METRICS_META_FILE.tmp.${BASHPID:-$$}\"\n");
    out.push_str("  {\n");
    out.push_str("    printf '{\\n'\n");
    out.push_str(
        "    printf '  \"sampler_pid\": %s,\\n' \"$(json_number_or_null \"$SAMPLER_PID\")\"\n",
    );
    out.push_str("    printf '  \"interval_seconds\": %s,\\n' \"$METRICS_INTERVAL_SECONDS\"\n");
    out.push_str("    printf '  \"collectors\": [\\n'\n");
    out.push_str("    printf '    {\"name\":\"gpu\",\"enabled\":%s,\"available\":%s,\"note\":%s,\"last_sampled_at\":%s,\"coverage\":{\"scope\":%s,\"expected_nodes\":%s,\"observed_nodes\":%s,\"degraded\":%s,\"degraded_ticks\":%s,\"reason\":%s}},\\n' \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$GPU_COLLECTOR_ENABLED\")\" \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$GPU_COLLECTOR_AVAILABLE\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$GPU_COLLECTOR_NOTE\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$GPU_COLLECTOR_LAST_SAMPLED_AT\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$GPU_COVERAGE_SCOPE\")\" \\\n");
    out.push_str("      \"$GPU_COVERAGE_EXPECTED_NODES\" \\\n");
    out.push_str("      \"$GPU_COVERAGE_OBSERVED_NODES\" \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$GPU_COVERAGE_DEGRADED\")\" \\\n");
    out.push_str("      \"${GPU_COVERAGE_DEGRADED_TICKS:-0}\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$GPU_COVERAGE_REASON\")\"\n");
    out.push_str("    printf '    {\"name\":\"slurm\",\"enabled\":%s,\"available\":%s,\"note\":%s,\"last_sampled_at\":%s},\\n' \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$SLURM_COLLECTOR_ENABLED\")\" \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$SLURM_COLLECTOR_AVAILABLE\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$SLURM_COLLECTOR_NOTE\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$SLURM_COLLECTOR_LAST_SAMPLED_AT\")\"\n");
    out.push_str("    printf '    {\"name\":\"cpu\",\"enabled\":%s,\"available\":%s,\"note\":%s,\"last_sampled_at\":%s,\"coverage\":{\"scope\":%s,\"expected_nodes\":%s,\"observed_nodes\":%s,\"degraded\":%s,\"degraded_ticks\":%s,\"reason\":%s}}\\n' \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$CPU_COLLECTOR_ENABLED\")\" \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$CPU_COLLECTOR_AVAILABLE\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$CPU_COLLECTOR_NOTE\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$CPU_COLLECTOR_LAST_SAMPLED_AT\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$CPU_COVERAGE_SCOPE\")\" \\\n");
    out.push_str("      \"$CPU_COVERAGE_EXPECTED_NODES\" \\\n");
    out.push_str("      \"$CPU_COVERAGE_OBSERVED_NODES\" \\\n");
    out.push_str("      \"$(json_bool_from_flag \"$CPU_COVERAGE_DEGRADED\")\" \\\n");
    out.push_str("      \"${CPU_COVERAGE_DEGRADED_TICKS:-0}\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$CPU_COVERAGE_REASON\")\"\n");
    out.push_str("    printf '  ]\\n}\\n'\n");
    out.push_str("  } > \"$tmp_meta\"\n");
    out.push_str("  mv \"$tmp_meta\" \"$METRICS_META_FILE\"\n");
    out.push_str("}\n\n");

    out.push_str("mark_gpu_collector_unavailable() {\n");
    out.push_str("  local reason=$1\n");
    out.push_str("  local tick_ts=${2:-}\n");
    out.push_str("  GPU_COLLECTOR_AVAILABLE=0\n");
    out.push_str("  GPU_COLLECTOR_NOTE=$reason\n");
    out.push_str("  record_gpu_coverage_tick unknown 0 1 \"$reason\" \"$tick_ts\"\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("  metrics_warning_once gpu \"$reason\"\n");
    out.push_str("}\n\n");

    out.push_str("mark_gpu_collector_success() {\n");
    out.push_str("  GPU_COLLECTOR_AVAILABLE=1\n");
    out.push_str("  GPU_COLLECTOR_LAST_SAMPLED_AT=$1\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("}\n\n");

    out.push_str("mark_slurm_collector_unavailable() {\n");
    out.push_str("  SLURM_COLLECTOR_AVAILABLE=0\n");
    out.push_str("  SLURM_COLLECTOR_NOTE=$1\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("  metrics_warning_once slurm \"$1\"\n");
    out.push_str("}\n\n");

    out.push_str("mark_slurm_collector_success() {\n");
    out.push_str("  SLURM_COLLECTOR_AVAILABLE=1\n");
    out.push_str("  SLURM_COLLECTOR_NOTE=\"\"\n");
    out.push_str("  SLURM_COLLECTOR_LAST_SAMPLED_AT=$1\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("}\n\n");

    out.push_str("mark_cpu_collector_unavailable() {\n");
    out.push_str("  local reason=$1\n");
    out.push_str("  local tick_ts=${2:-}\n");
    out.push_str("  CPU_COLLECTOR_AVAILABLE=0\n");
    out.push_str("  CPU_COLLECTOR_NOTE=$reason\n");
    out.push_str("  record_cpu_coverage_tick unknown 0 1 \"$reason\" \"$tick_ts\"\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("  metrics_warning_once cpu \"$reason\"\n");
    out.push_str("}\n\n");

    out.push_str("mark_cpu_collector_success() {\n");
    out.push_str("  CPU_COLLECTOR_AVAILABLE=1\n");
    out.push_str("  CPU_COLLECTOR_LAST_SAMPLED_AT=$1\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("}\n\n");

    out.push_str("set_gpu_current_node_coverage() {\n");
    out.push_str("  local tick_ts=${1:-}\n");
    out.push_str("  if (( GPU_COVERAGE_EXPECTED_NODES > 1 )); then\n");
    out.push_str(
        "    record_gpu_coverage_tick batch_node 1 1 \"multi-node allocation sampled on the batch node only\" \"$tick_ts\"\n",
    );
    out.push_str("  else\n");
    out.push_str("    record_gpu_coverage_tick allocation 1 0 \"\" \"$tick_ts\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");

    out.push_str("set_cpu_current_node_coverage() {\n");
    out.push_str("  local tick_ts=${1:-}\n");
    out.push_str("  if (( CPU_COVERAGE_EXPECTED_NODES > 1 )); then\n");
    out.push_str(
        "    record_cpu_coverage_tick batch_node 1 1 \"multi-node allocation sampled on the batch node only\" \"$tick_ts\"\n",
    );
    out.push_str("  else\n");
    out.push_str("    record_cpu_coverage_tick allocation 1 0 \"\" \"$tick_ts\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");
}

fn render_gpu_metrics_collectors(out: &mut String) {
    // Best-effort per-PID attribution probes (cgroup + task environment) and
    // shared NVIDIA (physical + MIG) / AMD ROCm (`amd-smi` / `rocm-smi`)
    // per-node collector body, shared verbatim with the self-contained fanout script.
    out.push_str(gpu_attribution_helpers_body());
    out.push('\n');
    out.push_str(gpu_collect_node_helpers_body());
    out.push('\n');

    // Captures the live Slurm step-id -> step-name map through squeue so
    // post-processing (`hpc-compose stats`) can resolve a sampled GPU-process
    // cgroup step back to the hpc-compose service that launched it. This must
    // run while the job is alive: neither the step list nor /proc/<pid> survive
    // job teardown. Rows are appended to steps.jsonl only when the map changes.
    // Every failure path is best-effort (warn-once, never affects the job).
    out.push_str("capture_step_map() {\n");
    out.push_str("  local sampled_at=${1:-}\n");
    out.push_str("  [[ \"$GPU_COLLECTOR_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  [[ -n \"${SLURM_JOB_ID:-}\" ]] || return 0\n");
    out.push_str("  if ! command -v squeue >/dev/null 2>&1; then\n");
    out.push_str("    metrics_warning_once steps \"squeue is not available; per-service GPU attribution will stay null\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ -z \"$sampled_at\" ]]; then\n");
    out.push_str("    sampled_at=$(metrics_timestamp)\n");
    out.push_str("  fi\n");
    out.push_str("  local output\n");
    out.push_str("  local cmd_rc=0\n");
    out.push_str("  output=$(run_with_metrics_timeout squeue --noheader --steps --jobs \"$SLURM_JOB_ID\" --format='%i|%j' 2>&1) || cmd_rc=$?\n");
    out.push_str("  if (( cmd_rc != 0 )); then\n");
    out.push_str("    if (( cmd_rc == 124 || cmd_rc == 137 )); then\n");
    out.push_str("      metrics_warning_once steps \"squeue step query timed out (sampler_timeout); per-service GPU attribution will stay null\"\n");
    out.push_str("    else\n");
    out.push_str("      metrics_warning_once steps \"squeue step query failed; per-service GPU attribution will stay null: $(trim_whitespace \"${output//$'\\n'/; }\")\"\n");
    out.push_str("    fi\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  [[ \"$output\" == \"$LAST_STEP_MAP\" ]] && return 0\n");
    out.push_str("  LAST_STEP_MAP=$output\n");
    out.push_str("  local line\n");
    out.push_str("  while IFS= read -r line; do\n");
    out.push_str("    [[ -z \"$(trim_whitespace \"$line\")\" ]] && continue\n");
    out.push_str("    local step_id step_name\n");
    out.push_str("    step_id=$(trim_whitespace \"${line%%|*}\")\n");
    out.push_str("    step_name=$(trim_whitespace \"${line#*|}\")\n");
    out.push_str("    [[ -z \"$step_id\" ]] && continue\n");
    out.push_str("    printf '{\"sampled_at\":\"%s\",\"step_id\":%s,\"step_name\":%s}\\n' \\\n");
    out.push_str("      \"$(json_escape \"$sampled_at\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$step_id\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$step_name\")\" >> \"$STEP_MAP_FILE\"\n");
    out.push_str("  done <<< \"$output\"\n");
    out.push_str("  return 0\n");
    out.push_str("}\n\n");

    out.push_str("sample_gpu_metrics_current_node() {\n");
    out.push_str("  local skip_coverage=${1:-0}\n");
    out.push_str("  local sampled_at=${2:-}\n");
    out.push_str("  local cycle_ts=${3:-}\n");
    out.push_str("  [[ \"$GPU_COLLECTOR_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  GPU_COLLECTOR_NOTE=\"\"\n");
    out.push_str("  if [[ -z \"$sampled_at\" || -z \"$cycle_ts\" ]]; then\n");
    out.push_str("    local cycle_now\n");
    out.push_str("    cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("    [[ -n \"$cycle_ts\" ]] || cycle_ts=${cycle_now%% *}\n");
    out.push_str("    [[ -n \"$sampled_at\" ]] || sampled_at=${cycle_now#* }\n");
    out.push_str("  fi\n");
    out.push_str("  local sample_node=\"${HPC_COMPOSE_GPU_SAMPLE_NODE:-${SLURMD_NODENAME:-${HOSTNAME:-}}}\"\n");
    out.push_str("  local status_file=\"$METRICS_DIR/.gpu-current-status.${BASHPID:-$$}\"\n");
    out.push_str("  rm -f \"$status_file\"\n");
    out.push_str("  local collect_rc=0\n");
    out.push_str("  collect_node_gpu_metrics \"$sampled_at\" \"$sample_node\" \"$GPU_METRICS_FILE\" \"$GPU_PROCESSES_FILE\" \"$status_file\" || collect_rc=$?\n");
    out.push_str("  local status_note=\"\"\n");
    out.push_str("  if [[ -r \"$status_file\" ]]; then\n");
    out.push_str(
        "    status_note=$(trim_whitespace \"$(cat \"$status_file\" 2>/dev/null || true)\")\n",
    );
    out.push_str("    rm -f \"$status_file\"\n");
    out.push_str("  fi\n");
    out.push_str("  if (( collect_rc == 124 || collect_rc == 137 )); then\n");
    out.push_str("    mark_gpu_collector_unavailable \"sampler_timeout\" \"$cycle_ts\"\n");
    out.push_str("    return 0\n");
    out.push_str("  elif (( collect_rc == 1 || collect_rc == 2 )); then\n");
    out.push_str(
        "    mark_gpu_collector_unavailable \"${status_note:-GPU telemetry query failed}\" \"$cycle_ts\"\n",
    );
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  if (( skip_coverage == 0 )); then\n");
    out.push_str("    set_gpu_current_node_coverage \"$cycle_ts\"\n");
    out.push_str("  fi\n");
    out.push_str("  if (( collect_rc == 3 )) && [[ -n \"$status_note\" ]]; then\n");
    out.push_str("    GPU_COLLECTOR_AVAILABLE=1\n");
    out.push_str("    GPU_COLLECTOR_NOTE=$status_note\n");
    out.push_str("    GPU_COLLECTOR_LAST_SAMPLED_AT=$sampled_at\n");
    out.push_str("    write_metrics_meta\n");
    out.push_str("    metrics_warning_once gpu \"$GPU_COLLECTOR_NOTE\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  mark_gpu_collector_success \"$sampled_at\"\n");
    out.push_str("}\n\n");

    out.push_str("write_gpu_sample_node_script() {\n");
    out.push_str("  local script_path=\"$METRICS_DIR/gpu-sample-node.sh\"\n");
    out.push_str("  cat > \"$script_path\" <<'HPC_COMPOSE_GPU_SAMPLE_NODE'\n");
    out.push_str("#!/bin/bash\n");
    out.push_str("set -euo pipefail\n");
    out.push_str("sampled_at=$1\n");
    out.push_str("output_root=$2\n");
    out.push_str("HPC_COMPOSE_METRICS_TIMEOUT_SECONDS=${3:-10}\n");
    out.push_str("node=\"${SLURMD_NODENAME:-${HOSTNAME:-}}\"\n");
    out.push_str("if [[ -z \"$node\" ]]; then node=$(hostname); fi\n");
    out.push_str("node_dir=\"$output_root/$node\"\n");
    out.push_str("mkdir -p \"$node_dir\"\n");
    out.push_str("json_escape() {\n");
    out.push_str("  local value=$1\n");
    out.push_str("  value=${value//\\\\/\\\\\\\\}\n");
    out.push_str("  value=${value//\\\"/\\\\\\\"}\n");
    out.push_str("  value=${value//$'\\n'/\\\\n}\n");
    out.push_str("  value=${value//$'\\r'/\\\\r}\n");
    out.push_str("  value=${value//$'\\t'/\\\\t}\n");
    out.push_str("  printf '%s' \"$value\"\n");
    out.push_str("}\n");
    out.push_str("json_string_or_null() {\n");
    out.push_str("  local value=${1-}\n");
    out.push_str("  if [[ -z \"$value\" ]]; then printf null; else printf '\"%s\"' \"$(json_escape \"$value\")\"; fi\n");
    out.push_str("}\n");
    out.push_str("trim_whitespace() {\n");
    out.push_str("  local value=${1-}\n");
    out.push_str("  value=${value#\"${value%%[![:space:]]*}\"}\n");
    out.push_str("  value=${value%\"${value##*[![:space:]]}\"}\n");
    out.push_str("  printf '%s' \"$value\"\n");
    out.push_str("}\n");
    out.push_str(metrics_timeout_helpers_body());
    out.push_str(gpu_attribution_helpers_body());
    out.push_str(gpu_collect_node_helpers_body());
    out.push_str("collect_rc=0\n");
    out.push_str("collect_node_gpu_metrics \"$sampled_at\" \"$node\" \"$node_dir/gpu.jsonl\" \"$node_dir/gpu_processes.jsonl\" \"$node_dir/status.txt\" || collect_rc=$?\n");
    out.push_str("if (( collect_rc == 0 )) && [[ -f \"$node_dir/status.txt\" && ! -s \"$node_dir/status.txt\" ]]; then rm -f \"$node_dir/status.txt\"; fi\n");
    out.push_str("exit 0\n");
    out.push_str("HPC_COMPOSE_GPU_SAMPLE_NODE\n");
    out.push_str("  chmod +x \"$script_path\"\n");
    out.push_str("  printf '%s' \"$script_path\"\n");
    out.push_str("}\n\n");

    out.push_str("sample_gpu_metrics_all_nodes() {\n");
    out.push_str("  local sampled_at=${1:-}\n");
    out.push_str("  local cycle_ts=${2:-}\n");
    out.push_str("  [[ \"$GPU_COLLECTOR_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  if [[ -z \"$sampled_at\" || -z \"$cycle_ts\" ]]; then\n");
    out.push_str("    local cycle_now\n");
    out.push_str("    cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("    [[ -n \"$cycle_ts\" ]] || cycle_ts=${cycle_now%% *}\n");
    out.push_str("    [[ -n \"$sampled_at\" ]] || sampled_at=${cycle_now#* }\n");
    out.push_str("  fi\n");
    // Stable per-job scratch dir reused every interval: cleared then recreated
    // in place so the transient per-node sample files do not accumulate one
    // directory per sample tick. Cumulative data still lands in $GPU_METRICS_FILE.
    out.push_str("  local sample_root=\"$METRICS_DIR/gpu-node-samples\"\n");
    out.push_str("  rm -rf \"$sample_root\"\n");
    out.push_str("  mkdir -p \"$sample_root\"\n");
    out.push_str("  local script_path\n");
    out.push_str("  script_path=$(write_gpu_sample_node_script)\n");
    out.push_str("  local tick_budget\n");
    out.push_str("  tick_budget=$(metrics_tick_timeout_seconds)\n");
    out.push_str("  local srun_budget=$(( tick_budget + 2 ))\n");
    out.push_str("  local srun_rc=0\n");
    out.push_str("  run_with_budget_seconds \"$srun_budget\" srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 --exact --overlap bash \"$script_path\" \"$sampled_at\" \"$sample_root\" \"$tick_budget\" >/dev/null 2>&1 || srun_rc=$?\n");
    out.push_str("  local shopt_state\n");
    out.push_str("  shopt_state=$(shopt -p nullglob || true)\n");
    out.push_str("  shopt -s nullglob\n");
    out.push_str("  local gpu_files=(\"$sample_root\"/*/gpu.jsonl)\n");
    out.push_str("  local proc_files=(\"$sample_root\"/*/gpu_processes.jsonl)\n");
    out.push_str("  local status_files=(\"$sample_root\"/*/status.txt)\n");
    out.push_str("  eval \"$shopt_state\"\n");
    out.push_str("  if (( srun_rc != 0 )); then\n");
    // srun fanout failure or timeout does not mean the collector is dead: if
    // healthy nodes already wrote per-node samples before a slow node timed out,
    // keep those partial samples and mark the tick degraded. Otherwise fall back
    // to sampling the batch node directly.
    out.push_str("    local degrade_reason=\"multi-node GPU fanout failed through srun\"\n");
    out.push_str("    if (( srun_rc == 124 || srun_rc == 137 )); then\n");
    out.push_str("      degrade_reason=\"sampler_timeout\"\n");
    out.push_str("    fi\n");
    out.push_str("    if (( ${#gpu_files[@]} > 0 )); then\n");
    out.push_str("      local partial_observed=${#gpu_files[@]}\n");
    out.push_str("      local partial_reason=\"GPU fanout partial (${partial_observed}/${GPU_COVERAGE_EXPECTED_NODES} nodes, ${degrade_reason})\"\n");
    out.push_str("      metrics_warning_once gpu \"$partial_reason\"\n");
    out.push_str("      cat \"${gpu_files[@]}\" >> \"$GPU_METRICS_FILE\"\n");
    out.push_str("      if (( ${#proc_files[@]} > 0 )); then cat \"${proc_files[@]}\" >> \"$GPU_PROCESSES_FILE\"; fi\n");
    out.push_str("      GPU_COLLECTOR_NOTE=\"$partial_reason\"\n");
    out.push_str(
        "      record_gpu_coverage_tick allocation \"$partial_observed\" 1 \"$partial_reason\" \"$cycle_ts\"\n",
    );
    out.push_str("      mark_gpu_collector_success \"$sampled_at\"\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    if (( srun_rc == 124 || srun_rc == 137 )); then\n");
    out.push_str("      metrics_warning_once gpu \"multi-node GPU fanout timed out (sampler_timeout); sampling the batch node only\"\n");
    out.push_str("    else\n");
    out.push_str("      metrics_warning_once gpu \"multi-node GPU fanout failed through srun; sampling the batch node only\"\n");
    out.push_str("    fi\n");
    out.push_str("    sample_gpu_metrics_current_node 1 \"$sampled_at\" \"$cycle_ts\"\n");
    out.push_str("    local fallback_status=$?\n");
    out.push_str(
        "    if (( fallback_status == 0 )) && [[ \"$GPU_COLLECTOR_AVAILABLE\" == \"1\" ]]; then\n",
    );
    out.push_str(
        "      GPU_COLLECTOR_NOTE=\"multi-node GPU fanout degraded to batch-node sampling ($degrade_reason)\"\n",
    );
    out.push_str(
        "      record_gpu_coverage_tick batch_node 1 1 \"$degrade_reason\" \"$cycle_ts\"\n",
    );
    out.push_str("      write_metrics_meta\n");
    out.push_str("    fi\n");
    out.push_str("    return \"$fallback_status\"\n");
    out.push_str("  fi\n");
    out.push_str("  if (( ${#gpu_files[@]} == 0 )); then\n");
    out.push_str("    local no_sample_reason=\"no GPU telemetry tool produced GPU samples on allocation nodes\"\n");
    out.push_str("    if (( ${#status_files[@]} > 0 )); then no_sample_reason=\"$(paste -sd '; ' \"${status_files[@]}\" 2>/dev/null || true)\"; fi\n");
    out.push_str("    mark_gpu_collector_unavailable \"$no_sample_reason\" \"$cycle_ts\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local tick_observed=${#gpu_files[@]}\n");
    out.push_str("  local tick_degraded=0\n");
    out.push_str("  local tick_reason=\"\"\n");
    out.push_str("  GPU_COLLECTOR_NOTE=\"\"\n");
    out.push_str(
        "  if (( tick_observed < GPU_COVERAGE_EXPECTED_NODES || ${#status_files[@]} > 0 )); then\n",
    );
    out.push_str("    tick_degraded=1\n");
    out.push_str("    tick_reason=\"GPU samples covered ${tick_observed}/${GPU_COVERAGE_EXPECTED_NODES} allocation nodes\"\n");
    out.push_str("  fi\n");
    out.push_str("  cat \"${gpu_files[@]}\" >> \"$GPU_METRICS_FILE\"\n");
    out.push_str("  if (( ${#proc_files[@]} > 0 )); then cat \"${proc_files[@]}\" >> \"$GPU_PROCESSES_FILE\"; fi\n");
    out.push_str("  if (( ${#status_files[@]} > 0 )); then GPU_COLLECTOR_NOTE=\"$(paste -sd '; ' \"${status_files[@]}\" 2>/dev/null || true)\"; tick_reason=\"$GPU_COLLECTOR_NOTE\"; fi\n");
    out.push_str("  record_gpu_coverage_tick allocation \"$tick_observed\" \"$tick_degraded\" \"$tick_reason\" \"$cycle_ts\"\n");
    out.push_str("  mark_gpu_collector_success \"$sampled_at\"\n");
    out.push_str("}\n\n");

    out.push_str("sample_gpu_metrics() {\n");
    out.push_str("  local sampled_at=${1:-}\n");
    out.push_str("  local cycle_ts=${2:-}\n");
    out.push_str("  if [[ -z \"$sampled_at\" || -z \"$cycle_ts\" ]]; then\n");
    out.push_str("    local cycle_now\n");
    out.push_str("    cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("    [[ -n \"$cycle_ts\" ]] || cycle_ts=${cycle_now%% *}\n");
    out.push_str("    [[ -n \"$sampled_at\" ]] || sampled_at=${cycle_now#* }\n");
    out.push_str("  fi\n");
    // The step map is job-global, so one batch-node squeue capture covers every
    // node's process rows (including fanout rows on multi-node allocations).
    out.push_str("  if [[ \"${BACKEND:-slurm}\" == \"slurm\" ]]; then\n");
    out.push_str("    capture_step_map \"$sampled_at\"\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ \"${BACKEND:-slurm}\" == \"slurm\" && \"${HPC_COMPOSE_NODE_COUNT:-1}\" -gt 1 ]]; then\n");
    out.push_str("    sample_gpu_metrics_all_nodes \"$sampled_at\" \"$cycle_ts\"\n");
    out.push_str("  else\n");
    out.push_str("    sample_gpu_metrics_current_node 0 \"$sampled_at\" \"$cycle_ts\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");
}

fn render_slurm_metrics_collector(out: &mut String) {
    out.push_str("sample_slurm_metrics() {\n");
    out.push_str("  local sampled_at=${1:-}\n");
    out.push_str("  [[ \"$SLURM_COLLECTOR_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  if ! command -v sstat >/dev/null 2>&1; then\n");
    out.push_str("    mark_slurm_collector_unavailable \"sstat is not available on this node\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ -z \"$sampled_at\" ]]; then\n");
    out.push_str("    sampled_at=$(metrics_timestamp)\n");
    out.push_str("  fi\n");
    out.push_str("  local output\n");
    out.push_str("  local sstat_rc=0\n");
    // AllocTRES is a sacct (allocation) field that sstat rejects with "Invalid
    // field requested"; sstat reports live step usage only. Sampling usage and
    // leaving allocation to accounting keeps this collector working across Slurm
    // builds. `alloc_tres` stays in the sample schema as null for compatibility.
    out.push_str("  output=$(run_with_metrics_timeout sstat --allsteps --jobs \"$SLURM_JOB_ID\" --parsable2 --noconvert --format=JobID,NTasks,AveCPU,AveRSS,MaxRSS,TRESUsageInAve 2>&1) || sstat_rc=$?\n");
    out.push_str("  if (( sstat_rc != 0 )); then\n");
    out.push_str("    if (( sstat_rc == 124 || sstat_rc == 137 )); then\n");
    out.push_str("      mark_slurm_collector_unavailable \"sampler_timeout\"\n");
    out.push_str("    else\n");
    out.push_str("      mark_slurm_collector_unavailable \"sstat query failed: $(trim_whitespace \"${output//$'\\n'/; }\")\"\n");
    out.push_str("    fi\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local line\n");
    out.push_str("  while IFS= read -r line; do\n");
    out.push_str("    [[ -z \"$(trim_whitespace \"$line\")\" ]] && continue\n");
    out.push_str("    [[ \"$line\" == JobID* ]] && continue\n");
    out.push_str("    local -a fields=()\n");
    out.push_str("    IFS='|' read -r -a fields <<< \"$line\"\n");
    out.push_str("    if (( ${#fields[@]} != 6 )); then\n");
    out.push_str("      mark_slurm_collector_unavailable \"malformed sstat output while sampling metrics\"\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("    local step_id\n");
    out.push_str("    step_id=$(trim_whitespace \"${fields[0]}\")\n");
    out.push_str("    if [[ ! \"$step_id\" =~ ^${SLURM_JOB_ID}\\.[0-9]+$ ]]; then\n");
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    local ntasks ave_cpu ave_rss max_rss tres_usage_in_ave\n");
    out.push_str("    ntasks=$(trim_whitespace \"${fields[1]}\")\n");
    out.push_str("    ave_cpu=$(trim_whitespace \"${fields[2]}\")\n");
    out.push_str("    ave_rss=$(trim_whitespace \"${fields[3]}\")\n");
    out.push_str("    max_rss=$(trim_whitespace \"${fields[4]}\")\n");
    out.push_str("    tres_usage_in_ave=$(trim_whitespace \"${fields[5]}\")\n");
    out.push_str("    printf '{\"sampled_at\":\"%s\",\"step_id\":%s,\"ntasks\":%s,\"ave_cpu\":%s,\"ave_rss\":%s,\"max_rss\":%s,\"alloc_tres\":null,\"tres_usage_in_ave\":%s}\\n' \\\n");
    out.push_str("      \"$(json_escape \"$sampled_at\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$step_id\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$ntasks\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$ave_cpu\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$ave_rss\")\" \\\n");
    out.push_str("      \"$(json_string_or_null \"$max_rss\")\" \\\n");
    out.push_str(
        "      \"$(json_string_or_null \"$tres_usage_in_ave\")\" >> \"$SLURM_METRICS_FILE\"\n",
    );
    out.push_str("  done <<< \"$output\"\n");
    out.push_str("  mark_slurm_collector_success \"$sampled_at\"\n");
    out.push_str("}\n\n");
}

fn render_cpu_metrics_collectors(out: &mut String) {
    // CPU utilization collector. Reads /proc/stat (the aggregate `cpu` line)
    // and keeps the previous tick's counters in a per-node state file so the
    // sample function computes a non-idle/total delta without an extra sleep.
    // The first sample for a given state file has no prior counters and emits a
    // null `cpu_util_pct`. /proc/stat is Linux-only: a missing/unreadable path
    // marks the collector unavailable through warn-once diagnostics instead of
    // failing the job.
    out.push_str(cpu_emit_fn_body());
    out.push('\n');

    out.push_str("sample_cpu_metrics_current_node() {\n");
    out.push_str("  local skip_coverage=${1:-0}\n");
    out.push_str("  local sampled_at=${2:-}\n");
    out.push_str("  local cycle_ts=${3:-}\n");
    out.push_str("  [[ \"$CPU_COLLECTOR_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  CPU_COLLECTOR_NOTE=\"\"\n");
    out.push_str("  if [[ -z \"$sampled_at\" || -z \"$cycle_ts\" ]]; then\n");
    out.push_str("    local cycle_now\n");
    out.push_str("    cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("    [[ -n \"$cycle_ts\" ]] || cycle_ts=${cycle_now%% *}\n");
    out.push_str("    [[ -n \"$sampled_at\" ]] || sampled_at=${cycle_now#* }\n");
    out.push_str("  fi\n");
    out.push_str("  local sample_node=\"${HPC_COMPOSE_CPU_SAMPLE_NODE:-${SLURMD_NODENAME:-${HOSTNAME:-}}}\"\n");
    out.push_str("  local stat_path=\"${HPC_COMPOSE_PROC_STAT_PATH:-/proc/stat}\"\n");
    out.push_str("  local loadavg_path=\"${HPC_COMPOSE_PROC_LOADAVG_PATH:-/proc/loadavg}\"\n");
    out.push_str("  local state_dir=\"$METRICS_DIR/cpu-state\"\n");
    out.push_str("  mkdir -p \"$state_dir\"\n");
    out.push_str("  if ! emit_cpu_sample_row \"$sampled_at\" \"$sample_node\" \"$stat_path\" \"$loadavg_path\" \"$state_dir/batch-node.state\" \"$CPU_METRICS_FILE\"; then\n");
    out.push_str(
        "    mark_cpu_collector_unavailable \"/proc/stat is not readable on this node\" \"$cycle_ts\"\n",
    );
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  if (( skip_coverage == 0 )); then\n");
    out.push_str("    set_cpu_current_node_coverage \"$cycle_ts\"\n");
    out.push_str("  fi\n");
    out.push_str("  mark_cpu_collector_success \"$sampled_at\"\n");
    out.push_str("}\n\n");

    // Per-node CPU sampler script fanned out through srun on multi-node jobs, so
    // cpu.jsonl rows carry a `node` field the way GPU rows do. Transient per-node
    // cpu.jsonl outputs land under `output_root` (cleared each tick); the delta
    // state files live under a separate persistent `state_root` so per-node
    // counters survive between ticks.
    out.push_str("write_cpu_sample_node_script() {\n");
    out.push_str("  local script_path=\"$METRICS_DIR/cpu-sample-node.sh\"\n");
    out.push_str("  cat > \"$script_path\" <<'HPC_COMPOSE_CPU_SAMPLE_NODE'\n");
    out.push_str("#!/bin/bash\n");
    out.push_str("set -euo pipefail\n");
    out.push_str("sampled_at=$1\n");
    out.push_str("output_root=$2\n");
    out.push_str("state_root=$3\n");
    out.push_str("node=\"${SLURMD_NODENAME:-${HOSTNAME:-}}\"\n");
    out.push_str("if [[ -z \"$node\" ]]; then node=$(hostname); fi\n");
    out.push_str("node_dir=\"$output_root/$node\"\n");
    out.push_str("state_dir=\"$state_root/$node\"\n");
    out.push_str("mkdir -p \"$node_dir\" \"$state_dir\"\n");
    out.push_str(cpu_node_json_helpers());
    out.push_str(cpu_emit_fn_body());
    out.push_str("emit_cpu_sample_row \"$sampled_at\" \"$node\" \"/proc/stat\" \"/proc/loadavg\" \"$state_dir/cpu.state\" \"$node_dir/cpu.jsonl\" || printf 'proc-stat unavailable on %s\\n' \"$node\" > \"$node_dir/status.txt\"\n");
    out.push_str("HPC_COMPOSE_CPU_SAMPLE_NODE\n");
    out.push_str("  chmod +x \"$script_path\"\n");
    out.push_str("  printf '%s' \"$script_path\"\n");
    out.push_str("}\n\n");

    out.push_str("sample_cpu_metrics_all_nodes() {\n");
    out.push_str("  local sampled_at=${1:-}\n");
    out.push_str("  local cycle_ts=${2:-}\n");
    out.push_str("  [[ \"$CPU_COLLECTOR_ENABLED\" == \"1\" ]] || return 0\n");
    out.push_str("  if [[ -z \"$sampled_at\" || -z \"$cycle_ts\" ]]; then\n");
    out.push_str("    local cycle_now\n");
    out.push_str("    cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("    [[ -n \"$cycle_ts\" ]] || cycle_ts=${cycle_now%% *}\n");
    out.push_str("    [[ -n \"$sampled_at\" ]] || sampled_at=${cycle_now#* }\n");
    out.push_str("  fi\n");
    // Transient per-node output is cleared each tick (like the GPU fanout); the
    // delta state root is kept so per-node counters persist between ticks.
    out.push_str("  local sample_root=\"$METRICS_DIR/cpu-node-samples\"\n");
    out.push_str("  local state_root=\"$METRICS_DIR/cpu-node-state\"\n");
    out.push_str("  rm -rf \"$sample_root\"\n");
    out.push_str("  mkdir -p \"$sample_root\" \"$state_root\"\n");
    out.push_str("  local script_path\n");
    out.push_str("  script_path=$(write_cpu_sample_node_script)\n");
    out.push_str("  local srun_rc=0\n");
    out.push_str("  run_with_metrics_timeout srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 --exact --overlap bash \"$script_path\" \"$sampled_at\" \"$sample_root\" \"$state_root\" >/dev/null 2>&1 || srun_rc=$?\n");
    out.push_str("  if (( srun_rc != 0 )); then\n");
    // srun fanout failure or timeout does not kill the collector: the batch node
    // can still sample its own /proc/stat. Degrade to the single-node path and record it.
    out.push_str("    local degrade_reason=\"multi-node CPU fanout failed through srun\"\n");
    out.push_str("    if (( srun_rc == 124 || srun_rc == 137 )); then\n");
    out.push_str("      degrade_reason=\"sampler_timeout\"\n");
    out.push_str("      metrics_warning_once cpu \"multi-node CPU fanout timed out (sampler_timeout); sampling the batch node only\"\n");
    out.push_str("    else\n");
    out.push_str("      metrics_warning_once cpu \"multi-node CPU fanout failed through srun; sampling the batch node only\"\n");
    out.push_str("    fi\n");
    out.push_str("    sample_cpu_metrics_current_node 1 \"$sampled_at\" \"$cycle_ts\"\n");
    out.push_str("    local fallback_status=$?\n");
    out.push_str(
        "    if (( fallback_status == 0 )) && [[ \"$CPU_COLLECTOR_AVAILABLE\" == \"1\" ]]; then\n",
    );
    out.push_str(
        "      CPU_COLLECTOR_NOTE=\"multi-node CPU fanout degraded to batch-node sampling ($degrade_reason)\"\n",
    );
    out.push_str(
        "      record_cpu_coverage_tick batch_node 1 1 \"$degrade_reason\" \"$cycle_ts\"\n",
    );
    out.push_str("      write_metrics_meta\n");
    out.push_str("    fi\n");
    out.push_str("    return \"$fallback_status\"\n");
    out.push_str("  fi\n");
    out.push_str("  local shopt_state\n");
    out.push_str("  shopt_state=$(shopt -p nullglob || true)\n");
    out.push_str("  shopt -s nullglob\n");
    out.push_str("  local cpu_files=(\"$sample_root\"/*/cpu.jsonl)\n");
    out.push_str("  local status_files=(\"$sample_root\"/*/status.txt)\n");
    out.push_str("  eval \"$shopt_state\"\n");
    out.push_str("  if (( ${#cpu_files[@]} == 0 )); then\n");
    out.push_str("    mark_cpu_collector_unavailable \"/proc/stat produced no CPU samples on allocation nodes\" \"$cycle_ts\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local tick_observed=${#cpu_files[@]}\n");
    out.push_str("  local tick_degraded=0\n");
    out.push_str("  local tick_reason=\"\"\n");
    out.push_str("  CPU_COLLECTOR_NOTE=\"\"\n");
    out.push_str(
        "  if (( tick_observed < CPU_COVERAGE_EXPECTED_NODES || ${#status_files[@]} > 0 )); then\n",
    );
    out.push_str("    tick_degraded=1\n");
    out.push_str("    tick_reason=\"CPU samples covered ${tick_observed}/${CPU_COVERAGE_EXPECTED_NODES} allocation nodes\"\n");
    out.push_str("  fi\n");
    out.push_str("  cat \"${cpu_files[@]}\" >> \"$CPU_METRICS_FILE\"\n");
    out.push_str("  if (( ${#status_files[@]} > 0 )); then CPU_COLLECTOR_NOTE=\"$(paste -sd '; ' \"${status_files[@]}\" 2>/dev/null || true)\"; tick_reason=\"$CPU_COLLECTOR_NOTE\"; fi\n");
    out.push_str("  record_cpu_coverage_tick allocation \"$tick_observed\" \"$tick_degraded\" \"$tick_reason\" \"$cycle_ts\"\n");
    out.push_str("  mark_cpu_collector_success \"$sampled_at\"\n");
    out.push_str("}\n\n");

    out.push_str("sample_cpu_metrics() {\n");
    out.push_str("  local sampled_at=${1:-}\n");
    out.push_str("  local cycle_ts=${2:-}\n");
    out.push_str("  if [[ -z \"$sampled_at\" || -z \"$cycle_ts\" ]]; then\n");
    out.push_str("    local cycle_now\n");
    out.push_str("    cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("    [[ -n \"$cycle_ts\" ]] || cycle_ts=${cycle_now%% *}\n");
    out.push_str("    [[ -n \"$sampled_at\" ]] || sampled_at=${cycle_now#* }\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ \"${BACKEND:-slurm}\" == \"slurm\" && \"${HPC_COMPOSE_NODE_COUNT:-1}\" -gt 1 ]]; then\n");
    out.push_str("    sample_cpu_metrics_all_nodes \"$sampled_at\" \"$cycle_ts\"\n");
    out.push_str("  else\n");
    out.push_str("    sample_cpu_metrics_current_node 0 \"$sampled_at\" \"$cycle_ts\"\n");
    out.push_str("  fi\n");
    out.push_str("}\n\n");
}

fn render_metrics_diagnostics_collectors(out: &mut String) {
    out.push_str("write_metrics_diagnostics_node_script() {\n");
    out.push_str("  local script_path=\"$METRICS_DIR/diagnostics-node.sh\"\n");
    out.push_str("  cat > \"$script_path\" <<'HPC_COMPOSE_DIAGNOSTICS_NODE'\n");
    out.push_str("#!/bin/bash\n");
    out.push_str("set -euo pipefail\n");
    out.push_str("root=$1\n");
    out.push_str("node=\"${SLURMD_NODENAME:-${HOSTNAME:-}}\"\n");
    out.push_str("if [[ -z \"$node\" ]]; then node=$(hostname); fi\n");
    out.push_str("dir=\"$root/nodes/$node\"\n");
    out.push_str("mkdir -p \"$dir\"\n");
    out.push_str("diag_run() {\n");
    out.push_str("  local budget=5\n");
    out.push_str("  if command -v timeout >/dev/null 2>&1; then\n");
    out.push_str("    timeout \"$budget\" \"$@\"\n");
    out.push_str("    return $?\n");
    out.push_str("  fi\n");
    out.push_str("  \"$@\" &\n");
    out.push_str("  local child_pid=$!\n");
    out.push_str("  local deadline=$(( $(date +%s) + budget ))\n");
    out.push_str("  while kill -0 \"$child_pid\" 2>/dev/null; do\n");
    out.push_str("    if (( $(date +%s) >= deadline )); then\n");
    out.push_str("      kill -TERM \"$child_pid\" 2>/dev/null || true\n");
    out.push_str("      sleep 0.2 2>/dev/null || sleep 1\n");
    out.push_str("      kill -KILL \"$child_pid\" 2>/dev/null || true\n");
    out.push_str("      wait \"$child_pid\" 2>/dev/null || true\n");
    out.push_str("      return 124\n");
    out.push_str("    fi\n");
    out.push_str("    sleep 0.1 2>/dev/null || sleep 1\n");
    out.push_str("  done\n");
    out.push_str("  wait \"$child_pid\"\n");
    out.push_str("}\n");
    out.push_str("env | sort | grep -E '^(NCCL|UCX|FI|CUDA|ROCR|HIP|OMPI|PMI|PMIX|I_MPI)_' > \"$dir/env.txt\" 2>/dev/null || true\n");
    out.push_str("if command -v nvidia-smi >/dev/null 2>&1; then diag_run nvidia-smi topo -m > \"$dir/nvidia-smi-topo.txt\" 2>&1 || true; diag_run nvidia-smi -q > \"$dir/nvidia-smi-q.txt\" 2>&1 || true; fi\n");
    out.push_str("if command -v amd-smi >/dev/null 2>&1; then diag_run amd-smi topology > \"$dir/amd-smi-topology.txt\" 2>&1 || true; diag_run amd-smi static > \"$dir/amd-smi-static.txt\" 2>&1 || true; fi\n");
    out.push_str("if command -v rocm-smi >/dev/null 2>&1; then diag_run rocm-smi --showtopo > \"$dir/rocm-smi-topo.txt\" 2>&1 || true; diag_run rocm-smi --showallinfo > \"$dir/rocm-smi-all.txt\" 2>&1 || true; fi\n");
    out.push_str("if command -v ibstat >/dev/null 2>&1; then diag_run ibstat > \"$dir/ibstat.txt\" 2>&1 || true; fi\n");
    out.push_str("if command -v ibv_devinfo >/dev/null 2>&1; then diag_run ibv_devinfo > \"$dir/ibv_devinfo.txt\" 2>&1 || true; fi\n");
    out.push_str("if command -v ucx_info >/dev/null 2>&1; then diag_run ucx_info -v > \"$dir/ucx_info.txt\" 2>&1 || true; fi\n");
    out.push_str("if command -v fi_info >/dev/null 2>&1; then diag_run fi_info > \"$dir/fi_info.txt\" 2>&1 || true; fi\n");
    out.push_str("HPC_COMPOSE_DIAGNOSTICS_NODE\n");
    out.push_str("  chmod +x \"$script_path\"\n");
    out.push_str("  printf '%s' \"$script_path\"\n");
    out.push_str("}\n\n");

    out.push_str("capture_metrics_diagnostics() {\n");
    out.push_str("  mkdir -p \"$METRICS_DIAGNOSTICS_DIR\"\n");
    out.push_str("  local script_path\n");
    out.push_str("  script_path=$(write_metrics_diagnostics_node_script)\n");
    out.push_str("  local diag_budget=15\n");
    out.push_str("  if [[ \"${BACKEND:-slurm}\" == \"slurm\" && \"${HPC_COMPOSE_NODE_COUNT:-1}\" -gt 1 ]]; then\n");
    out.push_str("    run_with_budget_seconds \"$diag_budget\" srun --nodes=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks=\"$HPC_COMPOSE_NODE_COUNT\" --ntasks-per-node=1 --exact --overlap bash \"$script_path\" \"$METRICS_DIAGNOSTICS_DIR\" >/dev/null 2>&1 || true\n");
    out.push_str("  else\n");
    out.push_str(
        "    run_with_budget_seconds \"$diag_budget\" bash \"$script_path\" \"$METRICS_DIAGNOSTICS_DIR\" >/dev/null 2>&1 || true\n",
    );
    out.push_str("  fi\n");
    out.push_str("}\n\n");
}

fn render_metrics_lifecycle_helpers(out: &mut String) {
    out.push_str("sample_metrics_once() {\n");
    out.push_str("  local cycle_now\n");
    out.push_str("  cycle_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')\n");
    out.push_str("  local cycle_ts=${cycle_now%% *}\n");
    out.push_str("  local cycle_sampled_at=${cycle_now#* }\n");
    out.push_str("  sample_gpu_metrics \"$cycle_sampled_at\" \"$cycle_ts\"\n");
    out.push_str("  sample_slurm_metrics \"$cycle_sampled_at\"\n");
    out.push_str("  sample_cpu_metrics \"$cycle_sampled_at\" \"$cycle_ts\"\n");
    out.push_str("}\n\n");

    out.push_str("metrics_sampler_loop() {\n");
    out.push_str("  while true; do\n");
    out.push_str("    sleep \"$METRICS_INTERVAL_SECONDS\"\n");
    out.push_str("    sample_metrics_once\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("start_metrics_sampler() {\n");
    out.push_str("  mkdir -p \"$METRICS_DIR\"\n");
    out.push_str("  GPU_COVERAGE_EXPECTED_NODES=${HPC_COMPOSE_NODE_COUNT:-1}\n");
    out.push_str("  CPU_COVERAGE_EXPECTED_NODES=${HPC_COMPOSE_NODE_COUNT:-1}\n");
    out.push_str("  if (( GPU_COVERAGE_EXPECTED_NODES > 1 )); then GPU_COVERAGE_DEGRADED=1; GPU_COVERAGE_REASON=\"no successful GPU sample yet\"; fi\n");
    out.push_str("  if (( CPU_COVERAGE_EXPECTED_NODES > 1 )); then CPU_COVERAGE_DEGRADED=1; CPU_COVERAGE_REASON=\"no successful CPU sample yet\"; fi\n");
    out.push_str("  : > \"$GPU_METRICS_FILE\"\n");
    out.push_str("  : > \"$GPU_PROCESSES_FILE\"\n");
    out.push_str("  : > \"$SLURM_METRICS_FILE\"\n");
    out.push_str("  : > \"$CPU_METRICS_FILE\"\n");
    out.push_str("  : > \"$COVERAGE_METRICS_FILE\"\n");
    out.push_str("  : > \"$STEP_MAP_FILE\"\n");
    out.push_str("  capture_metrics_diagnostics\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("  sample_metrics_once\n");
    out.push_str("  metrics_sampler_loop &\n");
    out.push_str("  SAMPLER_PID=$!\n");
    out.push_str("  write_metrics_meta\n");
    out.push_str("}\n\n");

    // Capture the window between the last periodic tick and job end with one
    // extra synchronous sample. The sample runs in the background so the wait
    // can be bounded: a hung nvidia-smi/sstat must never delay job teardown.
    // The generated script does not otherwise assume coreutils `timeout`, so
    // the ~10s budget is enforced with a portable kill-after-deadline loop.
    out.push_str("final_metrics_sample() {\n");
    out.push_str("  local budget_seconds=10\n");
    out.push_str("  load_coverage_state\n");
    out.push_str("  sample_metrics_once &\n");
    out.push_str("  local sample_pid=$!\n");
    out.push_str("  local start\n");
    out.push_str("  start=$(date +%s)\n");
    out.push_str("  while kill -0 \"$sample_pid\" 2>/dev/null; do\n");
    out.push_str("    if (( $(date +%s) - start >= budget_seconds )); then\n");
    out.push_str("      kill \"$sample_pid\" 2>/dev/null || true\n");
    out.push_str("      break\n");
    out.push_str("    fi\n");
    out.push_str("    internal_poll_sleep\n");
    out.push_str("  done\n");
    out.push_str("  wait \"$sample_pid\" 2>/dev/null || true\n");
    out.push_str("}\n\n");

    out.push_str("stop_metrics_sampler() {\n");
    out.push_str("  [[ -n \"$SAMPLER_PID\" ]] || return 0\n");
    // Stop and join the periodic sampler loop BEFORE taking the final sample so
    // the two processes never race on meta.json and persisted sticky coverage
    // counters from the periodic loop are visible to the final tick.
    out.push_str("  if kill -0 \"$SAMPLER_PID\" 2>/dev/null; then\n");
    out.push_str("    kill \"$SAMPLER_PID\" 2>/dev/null || true\n");
    out.push_str("    wait \"$SAMPLER_PID\" 2>/dev/null || true\n");
    out.push_str("  fi\n");
    out.push_str("  final_metrics_sample\n");
    out.push_str("}\n\n");
}

/// Bash body of `emit_cpu_sample_row`, shared verbatim between the in-process
/// helpers and the self-contained per-node fanout script.
///
/// Reads the aggregate `cpu` line from `stat_path`, counts per-core lines for
/// `core_count`, computes the non-idle/total delta against the counters stored
/// in `state_file` (empty util on the first sample for that state file), reads
/// the 1-minute load from `loadavg_path`, then appends one JSON row to
/// `output_file`. Returns non-zero when `stat_path` is unreadable or has no
/// aggregate line so callers can mark the collector unavailable.
fn cpu_emit_fn_body() -> &'static str {
    r##"emit_cpu_sample_row() {
  local sampled_at=$1
  local node=$2
  local stat_path=$3
  local loadavg_path=$4
  local state_file=$5
  local output_file=$6
  [[ -r "$stat_path" ]] || return 1
  local cpu_line=""
  local cores=0
  local line
  while IFS= read -r line; do
    case "$line" in
      "cpu "*) if [[ -z "$cpu_line" ]]; then cpu_line=$line; fi ;;
      cpu[0-9]*) cores=$((cores + 1)) ;;
    esac
  done < "$stat_path"
  [[ -n "$cpu_line" ]] || return 1
  local -a fields=()
  read -r -a fields <<< "$cpu_line"
  local user=${fields[1]:-0}
  local nice_time=${fields[2]:-0}
  local system=${fields[3]:-0}
  local idle=${fields[4]:-0}
  local iowait=${fields[5]:-0}
  local irq=${fields[6]:-0}
  local softirq=${fields[7]:-0}
  local steal=${fields[8]:-0}
  local idle_all=$((idle + iowait))
  local non_idle=$((user + nice_time + system + irq + softirq + steal))
  local total=$((idle_all + non_idle))
  local util=""
  if [[ -r "$state_file" ]]; then
    local prev_total=0
    local prev_idle=0
    read -r prev_total prev_idle < "$state_file" || true
    local dt=$((total - ${prev_total:-0}))
    local di=$((idle_all - ${prev_idle:-0}))
    if (( dt > 0 )); then
      util=$(LC_ALL=C awk -v dt="$dt" -v di="$di" 'BEGIN { u = (dt - di) * 100.0 / dt; if (u < 0) u = 0; if (u > 100) u = 100; printf "%.1f", u }')
    fi
  fi
  printf '%s %s\n' "$total" "$idle_all" > "$state_file"
  local load=""
  if [[ -r "$loadavg_path" ]]; then
    read -r load _ < "$loadavg_path" || load=""
  fi
  printf '{"sampled_at":"%s","node":%s,"cpu_util_pct":%s,"core_count":%s,"loadavg_1m":%s}\n' \
    "$(json_escape "$sampled_at")" \
    "$(json_string_or_null "$node")" \
    "$(json_number_or_null "$util")" \
    "$(json_number_or_null "$cores")" \
    "$(json_number_or_null "$load")" >> "$output_file"
  return 0
}
"##
}

/// Bash bodies of `gpu_process_cgroup` and `gpu_process_environ_value`, shared
/// verbatim between the in-process GPU sampler and the self-contained per-node
/// fanout script.
///
/// Both helpers are strictly best-effort: they print the raw value when it is
/// readable and print nothing otherwise, and they always return 0 so a failed
/// probe can never break a sampler tick (the fanout script runs under
/// `set -euo pipefail`). `gpu_process_cgroup` captures the raw
/// `/proc/<pid>/cgroup` content with newlines condensed to `;` — parsing the
/// Slurm job/step out of it happens in Rust post-processing, where the cgroup
/// v1/v2 layouts are unit-tested against fixtures. `gpu_process_environ_value`
/// extracts one variable from `/proc/<pid>/environ` (same-user processes only,
/// which covers every process this job can own).
fn gpu_attribution_helpers_body() -> &'static str {
    r##"gpu_process_cgroup() {
  local pid=${1-}
  if [[ -n "$pid" && -r "/proc/$pid/cgroup" ]]; then
    tr '\n' ';' < "/proc/$pid/cgroup" 2>/dev/null || true
  fi
  return 0
}
gpu_process_environ_value() {
  local pid=${1-}
  local name=${2-}
  if [[ -z "$pid" || -z "$name" || ! -r "/proc/$pid/environ" ]]; then
    return 0
  fi
  local entry
  entry=$(grep -m1 "^$name=" < <(tr '\0' '\n' < "/proc/$pid/environ" 2>/dev/null) 2>/dev/null || true)
  if [[ -n "$entry" ]]; then
    printf '%s' "${entry#*=}"
  fi
  return 0
}
"##
}

fn metrics_timeout_helpers_body() -> &'static str {
    r##"metrics_tick_timeout_seconds() {
  local override="${HPC_COMPOSE_METRICS_TIMEOUT_SECONDS:-}"
  if [[ "$override" =~ ^[0-9]+$ ]] && (( override >= 1 )); then
    printf '%s' "$override"
    return 0
  fi
  local interval="${METRICS_INTERVAL_SECONDS:-5}"
  if [[ ! "$interval" =~ ^[0-9]+$ ]]; then
    interval=5
  fi
  local budget=$(( interval - 1 ))
  if (( budget < 2 )); then
    budget=2
  elif (( budget > 30 )); then
    budget=30
  fi
  printf '%s' "$budget"
}
run_with_budget_seconds() {
  local budget=$1
  shift
  if command -v timeout >/dev/null 2>&1; then
    timeout "$budget" "$@"
    return $?
  fi
  "$@" &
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
  local budget
  budget=$(metrics_tick_timeout_seconds)
  run_with_budget_seconds "$budget" "$@"
}
"##
}

/// Shared per-node GPU telemetry collector supporting NVIDIA (physical + MIG
/// instances via `nvidia-smi`) and AMD ROCm (`amd-smi` preferred on ROCm 6+,
/// falling back to `rocm-smi`). Returns:
/// - `0`: GPU device + process queries succeeded
/// - `1`: GPU device query failed (message in `status_file`)
/// - `2`: no supported GPU CLI tool available (message in `status_file`)
/// - `3`: GPU device query succeeded, compute-process query failed (note in `status_file`)
/// - `124`/`137`: GPU query exceeded per-tick timeout (`sampler_timeout`)
fn gpu_collect_node_helpers_body() -> &'static str {
    r##"normalize_gpu_metric_field() {
  local value
  value=$(trim_whitespace "${1-}")
  case "$value" in
    ""|"[N/A]"|"N/A"|"[Not Supported]"|"Not Supported") printf '' ;;
    *) printf '%s' "$value" ;;
  esac
}
emit_gpu_process_row_with_proc() {
  local sampled_at=$1
  local node=$2
  local collector=$3
  local gpu_uuid=$4
  local pid=$5
  local process_name=$6
  local used_memory=$7
  local proc_out=$8
  local proc_cgroup proc_slurm_procid proc_slurm_localid
  proc_cgroup=$(gpu_process_cgroup "$pid")
  proc_slurm_procid=$(gpu_process_environ_value "$pid" SLURM_PROCID)
  proc_slurm_localid=$(gpu_process_environ_value "$pid" SLURM_LOCALID)
  printf '{"sampled_at":"%s","node":%s,"rank":null,"local_rank":null,"service":null,"collector":"%s","gpu_uuid":%s,"pid":%s,"process_name":%s,"used_memory_mib":%s,"cgroup":%s,"slurm_procid":%s,"slurm_localid":%s}\n' \
    "$(json_escape "$sampled_at")" \
    "$(json_string_or_null "$node")" \
    "$(json_escape "$collector")" \
    "$(json_string_or_null "$gpu_uuid")" \
    "$(json_string_or_null "$pid")" \
    "$(json_string_or_null "$process_name")" \
    "$(json_string_or_null "$used_memory")" \
    "$(json_string_or_null "$proc_cgroup")" \
    "$(json_string_or_null "$proc_slurm_procid")" \
    "$(json_string_or_null "$proc_slurm_localid")" >> "$proc_out"
}
emit_nvidia_mig_rows() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local list_output=""
  list_output=$(run_with_metrics_timeout nvidia-smi -L 2>/dev/null) || return 0
  local cur_gpu_idx="" cur_gpu_name="" cur_parent_uuid=""
  local line
  local gpu_re='^GPU[[:space:]]+([0-9]+):[[:space:]]*(.*)[[:space:]]+\(UUID:[[:space:]]*([^)]+)\)'
  local mig_re='^[[:space:]]+MIG[[:space:]]+([^[:space:]]+)[[:space:]]+Device[[:space:]]+([0-9]+):[[:space:]]*\(UUID:[[:space:]]*([^)]+)\)'
  while IFS= read -r line; do
    if [[ "$line" =~ $gpu_re ]]; then
      cur_gpu_idx="${BASH_REMATCH[1]}"
      cur_gpu_name=$(trim_whitespace "${BASH_REMATCH[2]}")
      cur_parent_uuid=$(trim_whitespace "${BASH_REMATCH[3]}")
    elif [[ "$line" =~ $mig_re ]] && [[ -n "$cur_parent_uuid" ]]; then
      local mig_profile mig_dev_idx mig_uuid mig_index mig_name
      mig_profile=$(trim_whitespace "${BASH_REMATCH[1]}")
      mig_dev_idx=$(trim_whitespace "${BASH_REMATCH[2]}")
      mig_uuid=$(trim_whitespace "${BASH_REMATCH[3]}")
      mig_index="${cur_gpu_idx}:${mig_dev_idx}"
      mig_name="${cur_gpu_name} (MIG ${mig_profile})"
      printf '{"sampled_at":"%s","node":%s,"rank":null,"local_rank":null,"service":null,"collector":"nvidia-smi","vendor":"nvidia","device_kind":"mig","parent_uuid":%s,"mig_gi_id":null,"mig_ci_id":null,"mig_profile":%s,"index":%s,"uuid":%s,"name":%s,"utilization_gpu":null,"utilization_memory":null,"memory_used_mib":null,"memory_total_mib":null,"temperature_c":null,"power_draw_w":null,"power_limit_w":null}\n' \
        "$(json_escape "$sampled_at")" \
        "$(json_string_or_null "$node")" \
        "$(json_string_or_null "$cur_parent_uuid")" \
        "$(json_string_or_null "$mig_profile")" \
        "$(json_string_or_null "$mig_index")" \
        "$(json_string_or_null "$mig_uuid")" \
        "$(json_string_or_null "$mig_name")" >> "$gpu_out"
    fi
  done <<< "$list_output"
}
collect_node_gpu_metrics_nvidia() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local proc_out=$4
  local status_file=$5
  local output=""
  local cmd_rc=0
  output=$(run_with_metrics_timeout nvidia-smi --query-gpu=index,uuid,name,utilization.gpu,utilization.memory,memory.used,memory.total,temperature.gpu,power.draw,power.limit,mig.mode.current --format=csv,noheader,nounits 2>&1) || cmd_rc=$?
  if (( cmd_rc != 0 && cmd_rc != 124 && cmd_rc != 137 )); then
    # Drivers older than R450 reject `mig.mode.current`; fall back to the 10-column query.
    local legacy_output=""
    local legacy_rc=0
    legacy_output=$(run_with_metrics_timeout nvidia-smi --query-gpu=index,uuid,name,utilization.gpu,utilization.memory,memory.used,memory.total,temperature.gpu,power.draw,power.limit --format=csv,noheader,nounits 2>&1) || legacy_rc=$?
    if (( legacy_rc == 0 )); then
      output="$legacy_output"
      cmd_rc=0
    elif (( legacy_rc == 124 || legacy_rc == 137 )); then
      cmd_rc="$legacy_rc"
    fi
  fi
  if (( cmd_rc != 0 )); then
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      printf 'sampler_timeout\n' > "$status_file"
      return "$cmd_rc"
    fi
    printf 'nvidia-smi GPU query failed on %s: %s\n' "$node" "$(trim_whitespace "${output//$'\n'/; }")" > "$status_file"
    return 1
  fi
  local mig_enabled=0
  local line
  while IFS= read -r line; do
    [[ -z "$(trim_whitespace "$line")" ]] && continue
    local raw_index="" raw_uuid="" raw_name="" raw_util_gpu="" raw_util_mem="" raw_mem_used="" raw_mem_total="" raw_temp="" raw_power_draw="" raw_power_limit="" raw_mig_mode="" _extra=""
    IFS=',' read -r raw_index raw_uuid raw_name raw_util_gpu raw_util_mem raw_mem_used raw_mem_total raw_temp raw_power_draw raw_power_limit raw_mig_mode _extra <<< "$line"
    local index uuid name util_gpu util_mem mem_used mem_total temperature power_draw power_limit mig_mode
    index=$(normalize_gpu_metric_field "$raw_index")
    uuid=$(normalize_gpu_metric_field "$raw_uuid")
    name=$(normalize_gpu_metric_field "$raw_name")
    util_gpu=$(normalize_gpu_metric_field "$raw_util_gpu")
    util_mem=$(normalize_gpu_metric_field "$raw_util_mem")
    mem_used=$(normalize_gpu_metric_field "$raw_mem_used")
    mem_total=$(normalize_gpu_metric_field "$raw_mem_total")
    temperature=$(normalize_gpu_metric_field "$raw_temp")
    power_draw=$(normalize_gpu_metric_field "$raw_power_draw")
    power_limit=$(normalize_gpu_metric_field "$raw_power_limit")
    mig_mode=$(normalize_gpu_metric_field "$raw_mig_mode")
    if [[ "$mig_mode" == "Enabled" ]]; then
      mig_enabled=1
    fi
    printf '{"sampled_at":"%s","node":%s,"rank":null,"local_rank":null,"service":null,"collector":"nvidia-smi","vendor":"nvidia","device_kind":"physical","index":%s,"uuid":%s,"name":%s,"utilization_gpu":%s,"utilization_memory":%s,"memory_used_mib":%s,"memory_total_mib":%s,"temperature_c":%s,"power_draw_w":%s,"power_limit_w":%s}\n' \
      "$(json_escape "$sampled_at")" \
      "$(json_string_or_null "$node")" \
      "$(json_string_or_null "$index")" \
      "$(json_string_or_null "$uuid")" \
      "$(json_string_or_null "$name")" \
      "$(json_string_or_null "$util_gpu")" \
      "$(json_string_or_null "$util_mem")" \
      "$(json_string_or_null "$mem_used")" \
      "$(json_string_or_null "$mem_total")" \
      "$(json_string_or_null "$temperature")" \
      "$(json_string_or_null "$power_draw")" \
      "$(json_string_or_null "$power_limit")" >> "$gpu_out"
  done <<< "$output"
  if (( mig_enabled == 1 )); then
    emit_nvidia_mig_rows "$sampled_at" "$node" "$gpu_out"
  fi
  local process_output=""
  local proc_rc=0
  process_output=$(run_with_metrics_timeout nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_gpu_memory --format=csv,noheader,nounits 2>&1) || proc_rc=$?
  if (( proc_rc == 0 )); then
    while IFS= read -r line; do
      [[ -z "$(trim_whitespace "$line")" ]] && continue
      local raw_gpu_uuid="" raw_pid="" raw_process_name="" raw_used_memory=""
      IFS=',' read -r raw_gpu_uuid raw_pid raw_process_name raw_used_memory <<< "$line"
      local gpu_uuid pid process_name used_memory
      gpu_uuid=$(normalize_gpu_metric_field "$raw_gpu_uuid")
      pid=$(normalize_gpu_metric_field "$raw_pid")
      process_name=$(normalize_gpu_metric_field "$raw_process_name")
      used_memory=$(normalize_gpu_metric_field "$raw_used_memory")
      emit_gpu_process_row_with_proc "$sampled_at" "$node" "nvidia-smi" "$gpu_uuid" "$pid" "$process_name" "$used_memory" "$proc_out"
    done <<< "$process_output"
    return 0
  fi
  printf 'nvidia-smi compute process query failed: %s\n' "$(trim_whitespace "${process_output//$'\n'/; }")" > "$status_file"
  return 3
}
collect_node_gpu_metrics_amd_smi() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local proc_out=$4
  local status_file=$5
  if ! command -v python3 >/dev/null 2>&1; then
    printf 'python3 is required to parse amd-smi JSON on %s\n' "$node" > "$status_file"
    return 1
  fi
  local metric_raw=""
  local cmd_rc=0
  metric_raw=$(run_with_metrics_timeout amd-smi metric --json 2>&1) || cmd_rc=$?
  if (( cmd_rc != 0 )); then
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      printf 'sampler_timeout\n' > "$status_file"
      return "$cmd_rc"
    fi
    printf 'amd-smi metric query failed on %s: %s\n' "$node" "$(trim_whitespace "${metric_raw//$'\n'/; }")" > "$status_file"
    return 1
  fi
  local static_raw=""
  static_raw=$(run_with_metrics_timeout amd-smi static --json 2>/dev/null) || static_raw=""
  local parsed_rows=""
  parsed_rows=$(printf '%s' "$metric_raw" | HPC_SAMPLED_AT="$sampled_at" HPC_NODE="$node" HPC_AMDSMI_STATIC="$static_raw" python3 -c '
import json, os, sys
def num_val(x):
    if isinstance(x, dict):
        v = x.get("value")
        unit = str(x.get("unit", "")).strip().upper()
        if isinstance(v, (int, float)):
            return v, unit
        try:
            return float(str(v).strip()), unit
        except Exception:
            return None, unit
    if isinstance(x, (int, float)):
        return x, ""
    if isinstance(x, str):
        try:
            return float(x.strip()), ""
        except Exception:
            return None, ""
    return None, ""
def to_mib(x):
    v, u = num_val(x)
    if v is None: return None
    if u in ("GB", "GIB"): return str(int(round(v * 1024)))
    if u == "B": return str(int(v // (1024 * 1024)))
    return str(int(round(v)))
def fmt_num(x):
    v, _ = num_val(x)
    if v is None: return None
    return str(int(v)) if float(v).is_integer() else f"{v:.2f}"
def opt_str(x):
    s = str(x).strip() if x is not None else ""
    return s if s else None
def extract_list(raw):
    if not raw or not raw.strip(): return []
    try:
        d = json.loads(raw)
    except Exception:
        return []
    if isinstance(d, list): return d
    if isinstance(d, dict):
        for k in ("gpu_data", "gpus"):
            if isinstance(d.get(k), list): return d[k]
    return []
sampled_at = os.environ.get("HPC_SAMPLED_AT", "")
node = opt_str(os.environ.get("HPC_NODE", ""))
static_by_idx = {}
for item in extract_list(os.environ.get("HPC_AMDSMI_STATIC", "")):
    if isinstance(item, dict) and item.get("gpu") is not None:
        static_by_idx[str(item.get("gpu"))] = item
for item in extract_list(sys.stdin.read()):
    if not isinstance(item, dict): continue
    idx = opt_str(item.get("gpu", ""))
    st = static_by_idx.get(idx or "", {})
    asic = st.get("asic") if isinstance(st.get("asic"), dict) else {}
    uuid = opt_str(item.get("uuid") or st.get("uuid") or (f"amd-gpu-{idx}" if idx else ""))
    if not idx and not uuid: continue
    name = opt_str(asic.get("market_name") or asic.get("name") or item.get("market_name") or "AMD GPU")
    usage = item.get("usage") if isinstance(item.get("usage"), dict) else {}
    mem = item.get("mem_usage") if isinstance(item.get("mem_usage"), dict) else {}
    vram_st = st.get("vram") if isinstance(st.get("vram"), dict) else {}
    temp = item.get("temperature") if isinstance(item.get("temperature"), dict) else {}
    pwr = item.get("power") if isinstance(item.get("power"), dict) else {}
    row = {
        "sampled_at": sampled_at,
        "node": node,
        "rank": None,
        "local_rank": None,
        "service": None,
        "collector": "amd-smi",
        "vendor": "amd",
        "device_kind": "physical",
        "index": idx,
        "uuid": uuid,
        "name": name,
        "utilization_gpu": fmt_num(usage.get("gfx_activity")),
        "utilization_memory": fmt_num(usage.get("umc_activity")),
        "memory_used_mib": to_mib(mem.get("used_vram")),
        "memory_total_mib": to_mib(mem.get("total_vram") or vram_st.get("size")),
        "temperature_c": fmt_num(temp.get("edge") or temp.get("hotspot") or temp.get("junction")),
        "power_draw_w": fmt_num(pwr.get("average_socket_power") or pwr.get("socket_power")),
        "power_limit_w": fmt_num(pwr.get("power_limit") or pwr.get("max_socket_power")),
    }
    print(json.dumps(row, separators=(",", ":")))
' 2>/dev/null) || parsed_rows=""
  if [[ -z "$parsed_rows" ]]; then
    printf 'amd-smi returned no parseable GPU metrics on %s\n' "$node" > "$status_file"
    return 1
  fi
  printf '%s\n' "$parsed_rows" >> "$gpu_out"
  local proc_raw=""
  if proc_raw=$(run_with_metrics_timeout amd-smi process --json 2>/dev/null); then
    local proc_rows=""
    proc_rows=$(printf '%s' "$proc_raw" | python3 -c '
import json, sys
try:
    d = json.loads(sys.stdin.read())
except Exception:
    sys.exit(0)
items = d if isinstance(d, list) else (d.get("gpu_data") or d.get("process_list") or [] if isinstance(d, dict) else [])
for gpu in items:
    if not isinstance(gpu, dict): continue
    idx = str(gpu.get("gpu", ""))
    gpu_uuid = str(gpu.get("uuid") or (f"amd-gpu-{idx}" if idx else "")).strip()
    plist = gpu.get("process_list") if isinstance(gpu.get("process_list"), list) else ([gpu] if gpu.get("pid") is not None else [])
    for p in plist:
        if not isinstance(p, dict): continue
        info = p.get("process_info") if isinstance(p.get("process_info"), dict) else p
        pid = str(info.get("pid", "")).strip()
        if not pid: continue
        pname = str(info.get("name") or info.get("process_name") or "").strip()
        mem = info.get("memory_usage") if isinstance(info.get("memory_usage"), dict) else {}
        vram = mem.get("vram_mem") if isinstance(mem.get("vram_mem"), dict) else mem.get("vram_mem")
        used_mib = ""
        if isinstance(vram, dict) and isinstance(vram.get("value"), (int, float)):
            u = str(vram.get("unit", "B")).upper()
            v = vram["value"]
            used_mib = str(int(v // (1024 * 1024))) if u == "B" else str(int(round(v)))
        elif isinstance(vram, (int, float)):
            used_mib = str(int(vram // (1024 * 1024))) if vram > 1048576 else str(int(round(vram)))
        print("\x1f".join([gpu_uuid.replace("\x1f", " "), pid, pname.replace("\x1f", " "), used_mib]))
' 2>/dev/null) || proc_rows=""
    local gpu_uuid pid process_name used_memory
    while IFS=$'\x1f' read -r gpu_uuid pid process_name used_memory; do
      [[ -z "$pid" ]] && continue
      emit_gpu_process_row_with_proc "$sampled_at" "$node" "amd-smi" "$gpu_uuid" "$pid" "$process_name" "$used_memory" "$proc_out"
    done <<< "$proc_rows"
  fi
  return 0
}
collect_node_gpu_metrics_rocm_smi() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local proc_out=$4
  local status_file=$5
  if ! command -v python3 >/dev/null 2>&1; then
    printf 'python3 is required to parse rocm-smi JSON on %s\n' "$node" > "$status_file"
    return 1
  fi
  local metric_raw=""
  local cmd_rc=0
  metric_raw=$(run_with_metrics_timeout rocm-smi --showuse --showmemuse --showmeminfo vram --showtemp --showpower --showproductname --json 2>&1) || cmd_rc=$?
  if (( cmd_rc != 0 )); then
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      printf 'sampler_timeout\n' > "$status_file"
      return "$cmd_rc"
    fi
    printf 'rocm-smi GPU query failed on %s: %s\n' "$node" "$(trim_whitespace "${metric_raw//$'\n'/; }")" > "$status_file"
    return 1
  fi
  local parsed_rows=""
  parsed_rows=$(printf '%s' "$metric_raw" | HPC_SAMPLED_AT="$sampled_at" HPC_NODE="$node" python3 -c '
import json, os, re, sys
def ci_get(d, *candidates):
    low = {k.lower(): v for k, v in d.items()}
    for c in candidates:
        if c.lower() in low and str(low[c.lower()]).strip():
            return str(low[c.lower()]).strip()
    return None
def first_matching(d, substr):
    for k, v in d.items():
        if substr in k.lower() and str(v).strip():
            return str(v).strip()
    return None
def bytes_to_mib(raw):
    if not raw: return None
    try:
        return str(int(float(raw)) // (1024 * 1024))
    except Exception:
        return None
def opt_str(x):
    s = str(x).strip() if x is not None else ""
    return s if s else None
try:
    data = json.loads(sys.stdin.read())
except Exception:
    sys.exit(0)
if not isinstance(data, dict): sys.exit(0)
sampled_at = os.environ.get("HPC_SAMPLED_AT", "")
node = opt_str(os.environ.get("HPC_NODE", ""))
for key in sorted(data.keys()):
    if not key.lower().startswith("card"): continue
    card = data.get(key)
    if not isinstance(card, dict): continue
    m = re.search(r"(\d+)$", key)
    idx = m.group(1) if m else key
    uuid = ci_get(card, "Unique ID") or key
    if not idx and not uuid: continue
    name = ci_get(card, "Card Series", "Card Model", "Product Name", "Device Name") or "AMD GPU"
    row = {
        "sampled_at": sampled_at,
        "node": node,
        "rank": None,
        "local_rank": None,
        "service": None,
        "collector": "rocm-smi",
        "vendor": "amd",
        "device_kind": "physical",
        "index": idx,
        "uuid": uuid,
        "name": name,
        "utilization_gpu": ci_get(card, "GPU use (%)"),
        "utilization_memory": ci_get(card, "GPU Memory Allocated (VRAM%)", "GPU memory use (%)"),
        "memory_used_mib": bytes_to_mib(ci_get(card, "VRAM Total Used Memory (B)")),
        "memory_total_mib": bytes_to_mib(ci_get(card, "VRAM Total Memory (B)")),
        "temperature_c": ci_get(card, "Temperature (Sensor edge) (C)", "Temperature (Sensor junction) (C)") or first_matching(card, "temperature"),
        "power_draw_w": ci_get(card, "Current Socket Graphics Package Power (W)", "Average Graphics Package Power (W)") or first_matching(card, "package power (w)"),
        "power_limit_w": ci_get(card, "Max Graphics Package Power (W)"),
    }
    print(json.dumps(row, separators=(",", ":")))
' 2>/dev/null) || parsed_rows=""
  if [[ -z "$parsed_rows" ]]; then
    printf 'rocm-smi returned no parseable GPU metrics on %s\n' "$node" > "$status_file"
    return 1
  fi
  printf '%s\n' "$parsed_rows" >> "$gpu_out"
  local proc_raw=""
  if proc_raw=$(run_with_metrics_timeout rocm-smi --showpids --json 2>/dev/null); then
    local proc_rows=""
    proc_rows=$(printf '%s' "$proc_raw" | python3 -c '
import json, re, sys
try:
    data = json.loads(sys.stdin.read())
except Exception:
    sys.exit(0)
if not isinstance(data, dict): sys.exit(0)
for card_key, block in sorted(data.items()):
    if not isinstance(block, dict): continue
    gpu_id = card_key if card_key.lower().startswith("card") else ""
    for k, v in block.items():
        m = re.match(r"^PID(\d+)$", str(k))
        if not m: continue
        pid = m.group(1)
        parts = [p.strip() for p in str(v).split(",")]
        pname = parts[0] if len(parts) > 0 else ""
        used_mib = ""
        if len(parts) > 2:
            try:
                used_mib = str(int(float(parts[2])) // (1024 * 1024))
            except Exception:
                used_mib = ""
        print("\x1f".join([gpu_id, pid, pname.replace("\x1f", " "), used_mib]))
' 2>/dev/null) || proc_rows=""
    local gpu_uuid pid process_name used_memory
    while IFS=$'\x1f' read -r gpu_uuid pid process_name used_memory; do
      [[ -z "$pid" ]] && continue
      emit_gpu_process_row_with_proc "$sampled_at" "$node" "rocm-smi" "$gpu_uuid" "$pid" "$process_name" "$used_memory" "$proc_out"
    done <<< "$proc_rows"
  fi
  return 0
}
collect_node_gpu_metrics() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local proc_out=$4
  local status_file=$5
  local tried=0
  local first_rc=2
  local first_status=""
  local rc=0
  if command -v nvidia-smi >/dev/null 2>&1; then
    tried=1
    rc=0
    collect_node_gpu_metrics_nvidia "$sampled_at" "$node" "$gpu_out" "$proc_out" "$status_file" || rc=$?
    if (( rc == 0 || rc == 3 )); then
      return "$rc"
    fi
    first_rc=$rc
    first_status=$(cat "$status_file" 2>/dev/null || true)
  fi
  if command -v amd-smi >/dev/null 2>&1; then
    tried=1
    : > "$status_file"
    rc=0
    collect_node_gpu_metrics_amd_smi "$sampled_at" "$node" "$gpu_out" "$proc_out" "$status_file" || rc=$?
    if (( rc == 0 || rc == 3 )); then
      return "$rc"
    fi
    if (( first_rc == 2 )); then
      first_rc=$rc
      first_status=$(cat "$status_file" 2>/dev/null || true)
    fi
  fi
  if command -v rocm-smi >/dev/null 2>&1; then
    tried=1
    : > "$status_file"
    rc=0
    collect_node_gpu_metrics_rocm_smi "$sampled_at" "$node" "$gpu_out" "$proc_out" "$status_file" || rc=$?
    if (( rc == 0 || rc == 3 )); then
      return "$rc"
    fi
    if (( first_rc == 2 )); then
      first_rc=$rc
      first_status=$(cat "$status_file" 2>/dev/null || true)
    fi
  fi
  if (( tried == 1 )); then
    if [[ -n "$first_status" ]]; then
      printf '%s\n' "$first_status" > "$status_file"
    fi
    return "$first_rc"
  fi
  printf 'no GPU telemetry tool (nvidia-smi, amd-smi, rocm-smi) is available on %s\n' "$node" > "$status_file"
  return 2
}
"##
}

/// JSON escaping helpers embedded verbatim in the self-contained per-node CPU
/// fanout script (which runs in a fresh `bash` and cannot see the launcher's
/// helper definitions).
fn cpu_node_json_helpers() -> &'static str {
    r##"json_escape() {
  local value=$1
  value=${value//\\/\\\\}
  value=${value//\"/\\\"}
  value=${value//$'\n'/\\n}
  value=${value//$'\r'/\\r}
  value=${value//$'\t'/\\t}
  printf '%s' "$value"
}
json_string_or_null() {
  local value=${1-}
  if [[ -z "$value" ]]; then printf null; else printf '"%s"' "$(json_escape "$value")"; fi
}
json_number_or_null() {
  local value=${1-}
  if [[ -z "$value" ]]; then printf null; else printf '%s' "$value"; fi
}
"##
}
