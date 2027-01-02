# Batch-node telemetry orchestration: coverage tracking, deferred meta.json
# writes, change-driven step-map refresh, multi-node fanout, Slurm sstat, CPU,
# diagnostics, and sampler lifecycle.

metrics_timestamp_into() {
  local __mc_out_var=$1
  if (( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 2) )); then
    TZ=UTC printf -v "$__mc_out_var" '%(%Y-%m-%dT%H:%M:%SZ)T' -1
  else
    printf -v "$__mc_out_var" '%s' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  fi
}

metrics_timestamp() {
  local __mc_ts=""
  metrics_timestamp_into __mc_ts
  printf '%s' "$__mc_ts"
}

metrics_cycle_clock_into() {
  local __mc_ts_var=$1
  local __mc_iso_var=$2
  if (( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 2) )); then
    local __mc_now=""
    TZ=UTC printf -v __mc_now '%(%s %Y-%m-%dT%H:%M:%SZ)T' -1
    printf -v "$__mc_ts_var" '%s' "${__mc_now%% *}"
    printf -v "$__mc_iso_var" '%s' "${__mc_now#* }"
  else
    local __mc_now=""
    __mc_now=$(date -u '+%s %Y-%m-%dT%H:%M:%SZ')
    printf -v "$__mc_ts_var" '%s' "${__mc_now%% *}"
    printf -v "$__mc_iso_var" '%s' "${__mc_now#* }"
  fi
}

metrics_warning_once() {
  local collector=$1
  local message=$2
  case "$collector" in
    gpu)
      [[ "${GPU_WARNING_EMITTED:-0}" == "1" ]] && return 0
      GPU_WARNING_EMITTED=1
      ;;
    slurm)
      [[ "${SLURM_WARNING_EMITTED:-0}" == "1" ]] && return 0
      SLURM_WARNING_EMITTED=1
      ;;
    cpu)
      [[ "${CPU_WARNING_EMITTED:-0}" == "1" ]] && return 0
      CPU_WARNING_EMITTED=1
      ;;
    steps)
      [[ "${STEPS_WARNING_EMITTED:-0}" == "1" ]] && return 0
      STEPS_WARNING_EMITTED=1
      ;;
  esac
  echo "metrics warning [$collector]: $message" >&2
}

append_coverage_event() {
  [[ -n "${COVERAGE_METRICS_FILE:-}" ]] || return 0
  local collector=$1
  local scope=$2
  local expected_nodes=$3
  local observed_nodes=$4
  local degraded=$5
  local reason=$6
  local ts=${7:-}
  if [[ -z "$ts" ]]; then
    if (( BASH_VERSINFO[0] > 4 || (BASH_VERSINFO[0] == 4 && BASH_VERSINFO[1] >= 2) )); then
      printf -v ts '%(%s)T' -1
    else
      ts=$(date -u +%s)
    fi
  fi
  local j_col="" j_scope="" j_deg="" j_reason=""
  json_escape_into j_col "$collector"
  json_string_or_null_into j_scope "$scope"
  json_bool_from_flag_into j_deg "$degraded"
  json_string_or_null_into j_reason "$reason"
  printf '{"ts":%s,"collector":"%s","scope":%s,"expected_nodes":%s,"observed_nodes":%s,"degraded":%s,"reason":%s}\n' \
    "$ts" "$j_col" "$j_scope" "$expected_nodes" "$observed_nodes" "$j_deg" "$j_reason" >> "$COVERAGE_METRICS_FILE"
}

ensure_metrics_supervisor_dir() {
  if [[ -n "${METRICS_SUPERVISOR_DIR:-}" && -d "$METRICS_SUPERVISOR_DIR" && ! -L "$METRICS_SUPERVISOR_DIR" ]]; then
    return 0
  fi
  METRICS_SUPERVISOR_DIR=$(mktemp -d "${TMPDIR:-/tmp}/hpc-compose-sup-${SLURM_JOB_ID:-$$}-XXXXXX") || {
    METRICS_SUPERVISOR_DIR=""
    return 1
  }
  chmod 700 "$METRICS_SUPERVISOR_DIR" 2>/dev/null || true
  return 0
}

persist_coverage_state() {
  ensure_metrics_supervisor_dir || return 0
  local state_file="$METRICS_SUPERVISOR_DIR/.coverage.state"
  local tmp_state="$state_file.tmp.${BASHPID:-$$}"
  local gpu_reason="${GPU_COVERAGE_FIRST_DEGRADED_REASON:-}"
  gpu_reason=${gpu_reason//$'\r'/ }
  gpu_reason=${gpu_reason//$'\n'/ }
  local cpu_reason="${CPU_COVERAGE_FIRST_DEGRADED_REASON:-}"
  cpu_reason=${cpu_reason//$'\r'/ }
  cpu_reason=${cpu_reason//$'\n'/ }
  {
    printf 'GPU_COVERAGE_DEGRADED_TICKS=%s\n' "${GPU_COVERAGE_DEGRADED_TICKS:-0}"
    printf 'GPU_COVERAGE_TOTAL_TICKS=%s\n' "${GPU_COVERAGE_TOTAL_TICKS:-0}"
    printf 'GPU_COVERAGE_CLEAN_STREAK=%s\n' "${GPU_COVERAGE_CLEAN_STREAK:-0}"
    printf 'GPU_COVERAGE_CURRENTLY_DEGRADED=%s\n' "${GPU_COVERAGE_CURRENTLY_DEGRADED:-}"
    printf 'GPU_COVERAGE_FIRST_DEGRADED_REASON=%s\n' "$gpu_reason"
    printf 'CPU_COVERAGE_DEGRADED_TICKS=%s\n' "${CPU_COVERAGE_DEGRADED_TICKS:-0}"
    printf 'CPU_COVERAGE_TOTAL_TICKS=%s\n' "${CPU_COVERAGE_TOTAL_TICKS:-0}"
    printf 'CPU_COVERAGE_CLEAN_STREAK=%s\n' "${CPU_COVERAGE_CLEAN_STREAK:-0}"
    printf 'CPU_COVERAGE_CURRENTLY_DEGRADED=%s\n' "${CPU_COVERAGE_CURRENTLY_DEGRADED:-}"
    printf 'CPU_COVERAGE_FIRST_DEGRADED_REASON=%s\n' "$cpu_reason"
  } > "$tmp_state" 2>/dev/null && mv "$tmp_state" "$state_file" 2>/dev/null || true
}

load_coverage_state() {
  [[ -n "${METRICS_SUPERVISOR_DIR:-}" ]] || return 0
  local state_file="$METRICS_SUPERVISOR_DIR/.coverage.state"
  [[ -f "$state_file" && ! -L "$state_file" && -r "$state_file" ]] || return 0
  local _line="" _k="" _v=""
  while IFS= read -r _line || [[ -n "$_line" ]]; do
    [[ "$_line" == *=* ]] || continue
    _k=${_line%%=*}
    _v=${_line#*=}
    case "$_k" in
      GPU_COVERAGE_DEGRADED_TICKS)
        if [[ "$_v" =~ ^[0-9]+$ ]]; then GPU_COVERAGE_DEGRADED_TICKS=$(( 10#$_v )); fi
        ;;
      GPU_COVERAGE_TOTAL_TICKS)
        if [[ "$_v" =~ ^[0-9]+$ ]]; then GPU_COVERAGE_TOTAL_TICKS=$(( 10#$_v )); fi
        ;;
      GPU_COVERAGE_CLEAN_STREAK)
        if [[ "$_v" =~ ^[0-9]+$ ]]; then GPU_COVERAGE_CLEAN_STREAK=$(( 10#$_v )); fi
        ;;
      GPU_COVERAGE_CURRENTLY_DEGRADED)
        if [[ "$_v" =~ ^(0|1)?$ ]]; then GPU_COVERAGE_CURRENTLY_DEGRADED=$_v; fi
        ;;
      GPU_COVERAGE_FIRST_DEGRADED_REASON)
        GPU_COVERAGE_FIRST_DEGRADED_REASON=$_v
        ;;
      CPU_COVERAGE_DEGRADED_TICKS)
        if [[ "$_v" =~ ^[0-9]+$ ]]; then CPU_COVERAGE_DEGRADED_TICKS=$(( 10#$_v )); fi
        ;;
      CPU_COVERAGE_TOTAL_TICKS)
        if [[ "$_v" =~ ^[0-9]+$ ]]; then CPU_COVERAGE_TOTAL_TICKS=$(( 10#$_v )); fi
        ;;
      CPU_COVERAGE_CLEAN_STREAK)
        if [[ "$_v" =~ ^[0-9]+$ ]]; then CPU_COVERAGE_CLEAN_STREAK=$(( 10#$_v )); fi
        ;;
      CPU_COVERAGE_CURRENTLY_DEGRADED)
        if [[ "$_v" =~ ^(0|1)?$ ]]; then CPU_COVERAGE_CURRENTLY_DEGRADED=$_v; fi
        ;;
      CPU_COVERAGE_FIRST_DEGRADED_REASON)
        CPU_COVERAGE_FIRST_DEGRADED_REASON=$_v
        ;;
      *) ;;
    esac
  done < "$state_file"
}

coverage_tick_is_incomplete() {
  local scope=$1
  local expected=$2
  local observed=$3
  local degraded=$4
  if (( degraded == 1 || observed == 0 || observed < expected )); then
    return 0
  fi
  if (( expected > 1 )) && [[ "$scope" == "unknown" || "$scope" == "batch_node" ]]; then
    return 0
  fi
  return 1
}

record_gpu_coverage_tick() {
  local tick_scope=$1
  local tick_observed=$2
  local tick_degraded=$3
  local tick_reason=$4
  local tick_ts=${5:-}
  GPU_COVERAGE_SCOPE=$tick_scope
  GPU_COVERAGE_OBSERVED_NODES=$tick_observed
  append_coverage_event gpu "$tick_scope" "$GPU_COVERAGE_EXPECTED_NODES" "$tick_observed" "$tick_degraded" "$tick_reason" "$tick_ts"
  GPU_COVERAGE_TOTAL_TICKS=$(( ${GPU_COVERAGE_TOTAL_TICKS:-0} + 1 ))
  if coverage_tick_is_incomplete "$tick_scope" "$GPU_COVERAGE_EXPECTED_NODES" "$tick_observed" "$tick_degraded"; then
    GPU_COVERAGE_DEGRADED_TICKS=$(( ${GPU_COVERAGE_DEGRADED_TICKS:-0} + 1 ))
    GPU_COVERAGE_CLEAN_STREAK=0
    GPU_COVERAGE_CURRENTLY_DEGRADED=1
    if [[ -z "${GPU_COVERAGE_FIRST_DEGRADED_REASON:-}" && -n "$tick_reason" ]]; then
      GPU_COVERAGE_FIRST_DEGRADED_REASON=$tick_reason
    fi
    GPU_COVERAGE_DEGRADED=1
    GPU_COVERAGE_REASON="${GPU_COVERAGE_FIRST_DEGRADED_REASON:-$tick_reason}"
  else
    GPU_COVERAGE_CLEAN_STREAK=$(( ${GPU_COVERAGE_CLEAN_STREAK:-0} + 1 ))
    if (( ${GPU_COVERAGE_DEGRADED_TICKS:-0} > 0 )); then
      GPU_COVERAGE_DEGRADED=1
      GPU_COVERAGE_REASON="${GPU_COVERAGE_FIRST_DEGRADED_REASON:-transient degraded GPU coverage}"
      if (( GPU_COVERAGE_CLEAN_STREAK >= 3 )); then
        GPU_COVERAGE_CURRENTLY_DEGRADED=0
      else
        GPU_COVERAGE_CURRENTLY_DEGRADED=1
      fi
    else
      GPU_COVERAGE_DEGRADED=0
      GPU_COVERAGE_CURRENTLY_DEGRADED=0
      GPU_COVERAGE_REASON=""
    fi
  fi
  if (( ${METRICS_META_DEFER:-0} == 0 )); then
    persist_coverage_state
  else
    COVERAGE_STATE_DIRTY=1
  fi
}

record_cpu_coverage_tick() {
  local tick_scope=$1
  local tick_observed=$2
  local tick_degraded=$3
  local tick_reason=$4
  local tick_ts=${5:-}
  CPU_COVERAGE_SCOPE=$tick_scope
  CPU_COVERAGE_OBSERVED_NODES=$tick_observed
  append_coverage_event cpu "$tick_scope" "$CPU_COVERAGE_EXPECTED_NODES" "$tick_observed" "$tick_degraded" "$tick_reason" "$tick_ts"
  CPU_COVERAGE_TOTAL_TICKS=$(( ${CPU_COVERAGE_TOTAL_TICKS:-0} + 1 ))
  if coverage_tick_is_incomplete "$tick_scope" "$CPU_COVERAGE_EXPECTED_NODES" "$tick_observed" "$tick_degraded"; then
    CPU_COVERAGE_DEGRADED_TICKS=$(( ${CPU_COVERAGE_DEGRADED_TICKS:-0} + 1 ))
    CPU_COVERAGE_CLEAN_STREAK=0
    CPU_COVERAGE_CURRENTLY_DEGRADED=1
    if [[ -z "${CPU_COVERAGE_FIRST_DEGRADED_REASON:-}" && -n "$tick_reason" ]]; then
      CPU_COVERAGE_FIRST_DEGRADED_REASON=$tick_reason
    fi
    CPU_COVERAGE_DEGRADED=1
    CPU_COVERAGE_REASON="${CPU_COVERAGE_FIRST_DEGRADED_REASON:-$tick_reason}"
  else
    CPU_COVERAGE_CLEAN_STREAK=$(( ${CPU_COVERAGE_CLEAN_STREAK:-0} + 1 ))
    if (( ${CPU_COVERAGE_DEGRADED_TICKS:-0} > 0 )); then
      CPU_COVERAGE_DEGRADED=1
      CPU_COVERAGE_REASON="${CPU_COVERAGE_FIRST_DEGRADED_REASON:-transient degraded CPU coverage}"
      if (( CPU_COVERAGE_CLEAN_STREAK >= 3 )); then
        CPU_COVERAGE_CURRENTLY_DEGRADED=0
      else
        CPU_COVERAGE_CURRENTLY_DEGRADED=1
      fi
    else
      CPU_COVERAGE_DEGRADED=0
      CPU_COVERAGE_CURRENTLY_DEGRADED=0
      CPU_COVERAGE_REASON=""
    fi
  fi
  if (( ${METRICS_META_DEFER:-0} == 0 )); then
    persist_coverage_state
  else
    COVERAGE_STATE_DIRTY=1
  fi
}

write_metrics_meta() {
  local tmp_meta="$METRICS_META_FILE.tmp.${BASHPID:-$$}"
  local j_pid=""
  local j_gpu_en="" j_gpu_av="" j_gpu_note="" j_gpu_last="" j_gpu_scope="" j_gpu_deg="" j_gpu_reason="" j_gpu_cur_deg=""
  local j_sl_en="" j_sl_av="" j_sl_note="" j_sl_last=""
  local j_cpu_en="" j_cpu_av="" j_cpu_note="" j_cpu_last="" j_cpu_scope="" j_cpu_deg="" j_cpu_reason="" j_cpu_cur_deg=""
  json_number_or_null_into j_pid "${SAMPLER_PID:-}"
  json_bool_from_flag_into j_gpu_en "${GPU_COLLECTOR_ENABLED:-0}"
  json_bool_from_flag_into j_gpu_av "${GPU_COLLECTOR_AVAILABLE:-0}"
  json_string_or_null_into j_gpu_note "${GPU_COLLECTOR_NOTE:-}"
  json_string_or_null_into j_gpu_last "${GPU_COLLECTOR_LAST_SAMPLED_AT:-}"
  json_string_or_null_into j_gpu_scope "${GPU_COVERAGE_SCOPE:-unknown}"
  json_bool_from_flag_into j_gpu_deg "${GPU_COVERAGE_DEGRADED:-0}"
  json_string_or_null_into j_gpu_reason "${GPU_COVERAGE_REASON:-}"
  if [[ -n "${GPU_COVERAGE_CURRENTLY_DEGRADED:-}" ]]; then
    json_bool_from_flag_into j_gpu_cur_deg "$GPU_COVERAGE_CURRENTLY_DEGRADED"
  else
    j_gpu_cur_deg="null"
  fi
  json_bool_from_flag_into j_sl_en "${SLURM_COLLECTOR_ENABLED:-0}"
  json_bool_from_flag_into j_sl_av "${SLURM_COLLECTOR_AVAILABLE:-0}"
  json_string_or_null_into j_sl_note "${SLURM_COLLECTOR_NOTE:-}"
  json_string_or_null_into j_sl_last "${SLURM_COLLECTOR_LAST_SAMPLED_AT:-}"
  json_bool_from_flag_into j_cpu_en "${CPU_COLLECTOR_ENABLED:-0}"
  json_bool_from_flag_into j_cpu_av "${CPU_COLLECTOR_AVAILABLE:-0}"
  json_string_or_null_into j_cpu_note "${CPU_COLLECTOR_NOTE:-}"
  json_string_or_null_into j_cpu_last "${CPU_COLLECTOR_LAST_SAMPLED_AT:-}"
  json_string_or_null_into j_cpu_scope "${CPU_COVERAGE_SCOPE:-unknown}"
  json_bool_from_flag_into j_cpu_deg "${CPU_COVERAGE_DEGRADED:-0}"
  json_string_or_null_into j_cpu_reason "${CPU_COVERAGE_REASON:-}"
  if [[ -n "${CPU_COVERAGE_CURRENTLY_DEGRADED:-}" ]]; then
    json_bool_from_flag_into j_cpu_cur_deg "$CPU_COVERAGE_CURRENTLY_DEGRADED"
  else
    j_cpu_cur_deg="null"
  fi
  local cov_complete="false"
  if (( ${GPU_COVERAGE_TOTAL_TICKS:-0} > 0 || ${CPU_COVERAGE_TOTAL_TICKS:-0} > 0 )); then
    cov_complete="true"
  fi
  local cov_bytes=0
  if [[ -n "${COVERAGE_METRICS_FILE:-}" && -f "$COVERAGE_METRICS_FILE" ]]; then
    local _cov_wc=""
    _cov_wc=$(wc -c < "$COVERAGE_METRICS_FILE" 2>/dev/null | tr -d '[:space:]') || _cov_wc=""
    if [[ "$_cov_wc" =~ ^[0-9]+$ ]]; then
      cov_bytes=$(( 10#$_cov_wc ))
    fi
  fi
  {
    printf '{\n'
    printf '  "sampler_protocol": @SAMPLER_PROTOCOL@,\n'
    printf '  "sampler_pid": %s,\n' "$j_pid"
    printf '  "interval_seconds": %s,\n' "$METRICS_INTERVAL_SECONDS"
    printf '  "coverage_summary_complete": %s,\n' "$cov_complete"
    printf '  "coverage_bytes": %s,\n' "$cov_bytes"
    printf '  "coverage_counters": {"gpu":{"total_ticks":%s,"degraded_ticks":%s,"clean_streak":%s},"cpu":{"total_ticks":%s,"degraded_ticks":%s,"clean_streak":%s}},\n' \
      "${GPU_COVERAGE_TOTAL_TICKS:-0}" "${GPU_COVERAGE_DEGRADED_TICKS:-0}" "${GPU_COVERAGE_CLEAN_STREAK:-0}" \
      "${CPU_COVERAGE_TOTAL_TICKS:-0}" "${CPU_COVERAGE_DEGRADED_TICKS:-0}" "${CPU_COVERAGE_CLEAN_STREAK:-0}"
    printf '  "collectors": [\n'
    printf '    {"name":"gpu","enabled":%s,"available":%s,"note":%s,"last_sampled_at":%s,"coverage":{"scope":%s,"expected_nodes":%s,"observed_nodes":%s,"degraded":%s,"currently_degraded":%s,"degraded_ticks":%s,"reason":%s}},\n' \
      "$j_gpu_en" "$j_gpu_av" "$j_gpu_note" "$j_gpu_last" "$j_gpu_scope" "${GPU_COVERAGE_EXPECTED_NODES:-1}" "${GPU_COVERAGE_OBSERVED_NODES:-0}" "$j_gpu_deg" "$j_gpu_cur_deg" "${GPU_COVERAGE_DEGRADED_TICKS:-0}" "$j_gpu_reason"
    printf '    {"name":"slurm","enabled":%s,"available":%s,"note":%s,"last_sampled_at":%s},\n' \
      "$j_sl_en" "$j_sl_av" "$j_sl_note" "$j_sl_last"
    printf '    {"name":"cpu","enabled":%s,"available":%s,"note":%s,"last_sampled_at":%s,"coverage":{"scope":%s,"expected_nodes":%s,"observed_nodes":%s,"degraded":%s,"currently_degraded":%s,"degraded_ticks":%s,"reason":%s}}\n' \
      "$j_cpu_en" "$j_cpu_av" "$j_cpu_note" "$j_cpu_last" "$j_cpu_scope" "${CPU_COVERAGE_EXPECTED_NODES:-1}" "${CPU_COVERAGE_OBSERVED_NODES:-0}" "$j_cpu_deg" "$j_cpu_cur_deg" "${CPU_COVERAGE_DEGRADED_TICKS:-0}" "$j_cpu_reason"
    printf '  ]\n}\n'
  } > "$tmp_meta"
  mv "$tmp_meta" "$METRICS_META_FILE"
  METRICS_META_DIRTY=0
}

mark_metrics_meta_dirty() {
  METRICS_META_DIRTY=1
  if (( ${METRICS_META_DEFER:-0} == 0 )); then
    write_metrics_meta
  fi
}

job_has_no_gpus_allocated() {
  [[ "${HPC_COMPOSE_GPU_REQUESTED:-0}" != "1" ]] && \
    [[ -z "${SLURM_JOB_GPUS:-}${SLURM_STEP_GPUS:-}${CUDA_VISIBLE_DEVICES:-}${ROCR_VISIBLE_DEVICES:-}${HIP_VISIBLE_DEVICES:-}" ]]
}

disable_gpu_collector_no_gpus() {
  GPU_COLLECTOR_ENABLED=0
  GPU_COLLECTOR_AVAILABLE=0
  GPU_COLLECTOR_NOTE="no GPU on this job"
  GPU_COVERAGE_DEGRADED=0
  GPU_COVERAGE_REASON=""
  mark_metrics_meta_dirty
}

mark_gpu_collector_unavailable() {
  local reason=$1
  local tick_ts=${2:-}
  GPU_COLLECTOR_AVAILABLE=0
  GPU_COLLECTOR_NOTE=$reason
  record_gpu_coverage_tick unknown 0 1 "$reason" "$tick_ts"
  mark_metrics_meta_dirty
  metrics_warning_once gpu "$reason"
}

mark_gpu_collector_success() {
  GPU_COLLECTOR_AVAILABLE=1
  GPU_COLLECTOR_LAST_SAMPLED_AT=$1
  mark_metrics_meta_dirty
}

mark_slurm_collector_unavailable() {
  SLURM_COLLECTOR_AVAILABLE=0
  SLURM_COLLECTOR_NOTE=$1
  mark_metrics_meta_dirty
  metrics_warning_once slurm "$1"
}

mark_slurm_collector_success() {
  SLURM_COLLECTOR_AVAILABLE=1
  SLURM_COLLECTOR_NOTE=""
  SLURM_COLLECTOR_LAST_SAMPLED_AT=$1
  mark_metrics_meta_dirty
}

mark_cpu_collector_unavailable() {
  local reason=$1
  local tick_ts=${2:-}
  CPU_COLLECTOR_AVAILABLE=0
  CPU_COLLECTOR_NOTE=$reason
  record_cpu_coverage_tick unknown 0 1 "$reason" "$tick_ts"
  mark_metrics_meta_dirty
  metrics_warning_once cpu "$reason"
}

mark_cpu_collector_success() {
  CPU_COLLECTOR_AVAILABLE=1
  CPU_COLLECTOR_LAST_SAMPLED_AT=$1
  mark_metrics_meta_dirty
}

set_gpu_current_node_coverage() {
  local tick_ts=${1:-}
  if (( GPU_COVERAGE_EXPECTED_NODES > 1 )); then
    record_gpu_coverage_tick batch_node 1 1 "multi-node allocation sampled on the batch node only" "$tick_ts"
  else
    record_gpu_coverage_tick allocation 1 0 "" "$tick_ts"
  fi
}

set_cpu_current_node_coverage() {
  local tick_ts=${1:-}
  if (( CPU_COVERAGE_EXPECTED_NODES > 1 )); then
    record_cpu_coverage_tick batch_node 1 1 "multi-node allocation sampled on the batch node only" "$tick_ts"
  else
    record_cpu_coverage_tick allocation 1 0 "" "$tick_ts"
  fi
}

read_state_revision_signature_into() {
  local __mc_out_var=$1
  local __mc_sig=""
  if [[ -n "${STATE_FILE:-}" && -r "$STATE_FILE" ]]; then
    local __mc_line="" __mc_count=0
    while (( __mc_count < 6 )) && IFS= read -r __mc_line; do
      __mc_count=$(( __mc_count + 1 ))
      if [[ "$__mc_line" == *'"revision"'* ]]; then
        __mc_sig=$__mc_line
        break
      fi
    done < "$STATE_FILE"
  fi
  printf -v "$__mc_out_var" '%s' "$__mc_sig"
}

# Captures the live Slurm step-id -> step-name map through squeue so
# post-processing (`hpc-compose stats`) can resolve a sampled GPU-process
# cgroup step back to the hpc-compose service that launched it.
# Refreshes immediately on first tick, whenever supervisor state.json revision
# advances (service start/stop/restart), or at a slower periodic cadence
# (default 30s) rather than hammering slurmctld on every 5s tick.
capture_step_map() {
  local sampled_at=${1:-}
  local cycle_ts=${2:-}
  [[ "${GPU_COLLECTOR_ENABLED:-0}" == "1" ]] || return 0
  [[ -n "${SLURM_JOB_ID:-}" ]] || return 0
  if ! command -v squeue >/dev/null 2>&1; then
    metrics_warning_once steps "squeue is not available; per-service GPU attribution will stay null"
    return 0
  fi
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  local state_sig=""
  read_state_revision_signature_into state_sig
  local min_interval="${HPC_COMPOSE_STEP_MAP_INTERVAL_SECONDS:-30}"
  if [[ ! "$min_interval" =~ ^[0-9]+$ ]]; then
    min_interval=30
  else
    min_interval=$(( 10#$min_interval ))
  fi
  local last_at="${LAST_STEP_MAP_AT:-0}"
  if [[ ! "$last_at" =~ ^[0-9]+$ ]]; then
    last_at=0
  else
    last_at=$(( 10#$last_at ))
  fi
  if [[ "$cycle_ts" =~ ^[0-9]+$ ]]; then
    cycle_ts=$(( 10#$cycle_ts ))
  fi
  if (( last_at > 0 )) && [[ "$state_sig" == "${LAST_STEP_MAP_STATE_SIG:-}" ]] && (( cycle_ts - last_at < min_interval )); then
    return 0
  fi
  LAST_STEP_MAP_AT=$cycle_ts
  LAST_STEP_MAP_STATE_SIG=$state_sig
  local output=""
  local cmd_rc=0
  output=$(run_with_metrics_timeout squeue --noheader --steps --jobs "$SLURM_JOB_ID" --format='%i|%j' 2>&1) || cmd_rc=$?
  if (( cmd_rc != 0 )); then
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      metrics_warning_once steps "squeue step query timed out (sampler_timeout); per-service GPU attribution will stay null"
    else
      local err_trimmed=""
      trim_whitespace_into err_trimmed "${output//$'\n'/; }"
      metrics_warning_once steps "squeue step query failed; per-service GPU attribution will stay null: $err_trimmed"
    fi
    return 0
  fi
  [[ "$output" == "${LAST_STEP_MAP:-}" ]] && return 0
  LAST_STEP_MAP=$output
  local j_ts="" j_sluid=""
  json_escape_into j_ts "$sampled_at"
  if [[ -n "${SLURM_JOB_SLUID:-}" ]]; then
    json_string_or_null_into j_sluid "$SLURM_JOB_SLUID"
  fi
  local rows_buf=""
  local line
  while IFS= read -r line; do
    local trimmed_line=""
    trim_whitespace_into trimmed_line "$line"
    [[ -z "$trimmed_line" ]] && continue
    local step_id="" step_name=""
    trim_whitespace_into step_id "${line%%|*}"
    trim_whitespace_into step_name "${line#*|}"
    [[ -z "$step_id" ]] && continue
    local j_sid="" j_sname="" row_line=""
    json_string_or_null_into j_sid "$step_id"
    json_string_or_null_into j_sname "$step_name"
    if [[ -n "$j_sluid" ]]; then
      printf -v row_line '{"sampled_at":"%s","step_id":%s,"step_name":%s,"sluid":%s}\n' \
        "$j_ts" "$j_sid" "$j_sname" "$j_sluid"
    else
      printf -v row_line '{"sampled_at":"%s","step_id":%s,"step_name":%s}\n' \
        "$j_ts" "$j_sid" "$j_sname"
    fi
    rows_buf+=$row_line
  done <<< "$output"
  if [[ -n "$rows_buf" ]]; then
    printf '%s' "$rows_buf" >> "$STEP_MAP_FILE"
  fi
  return 0
}

sample_gpu_metrics_current_node() {
  local skip_coverage=${1:-0}
  local sampled_at=${2:-}
  local cycle_ts=${3:-}
  [[ "${GPU_COLLECTOR_ENABLED:-0}" == "1" ]] || return 0
  GPU_COLLECTOR_NOTE=""
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  local sample_node="${HPC_COMPOSE_GPU_SAMPLE_NODE:-${SLURMD_NODENAME:-${HOSTNAME:-}}}"
  local status_file="$METRICS_DIR/.gpu-current-status.${BASHPID:-$$}"
  rm -f "$status_file"
  local collect_rc=0
  collect_node_gpu_metrics "$sampled_at" "$sample_node" "$GPU_METRICS_FILE" "$GPU_PROCESSES_FILE" "$status_file" || collect_rc=$?
  local status_note=""
  if [[ -r "$status_file" ]]; then
    local raw_note=""
    raw_note=$(cat "$status_file" 2>/dev/null || true)
    trim_whitespace_into status_note "$raw_note"
    rm -f "$status_file"
  fi
  if (( collect_rc == 124 || collect_rc == 137 )); then
    mark_gpu_collector_unavailable "sampler_timeout" "$cycle_ts"
    return 0
  elif (( collect_rc == 2 )) && job_has_no_gpus_allocated; then
    disable_gpu_collector_no_gpus
    return 0
  elif (( collect_rc == 1 || collect_rc == 2 )); then
    mark_gpu_collector_unavailable "${status_note:-GPU telemetry query failed}" "$cycle_ts"
    return 0
  fi
  if (( skip_coverage == 0 )); then
    set_gpu_current_node_coverage "$cycle_ts"
  fi
  if (( collect_rc == 3 )) && [[ -n "$status_note" ]]; then
    GPU_COLLECTOR_AVAILABLE=1
    GPU_COLLECTOR_NOTE=$status_note
    GPU_COLLECTOR_LAST_SAMPLED_AT=$sampled_at
    mark_metrics_meta_dirty
    metrics_warning_once gpu "$GPU_COLLECTOR_NOTE"
    return 0
  fi
  mark_gpu_collector_success "$sampled_at"
}

sample_gpu_metrics_all_nodes() {
  local sampled_at=${1:-}
  local cycle_ts=${2:-}
  [[ "${GPU_COLLECTOR_ENABLED:-0}" == "1" ]] || return 0
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  local sample_root="$METRICS_DIR/gpu-node-samples"
  rm -rf "$sample_root"
  mkdir -p "$sample_root"
  local tick_budget=""
  metrics_tick_timeout_seconds_into tick_budget
  local srun_budget=$(( 10#$tick_budget + 2 ))
  local srun_rc=0
  run_with_budget_seconds "$srun_budget" srun --nodes="$HPC_COMPOSE_NODE_COUNT" --ntasks="$HPC_COMPOSE_NODE_COUNT" --ntasks-per-node=1 --exact --overlap bash -s -- "$sampled_at" "$sample_root" "$tick_budget" >/dev/null 2>&1 <<'HPC_COMPOSE_GPU_SAMPLE_NODE' || srun_rc=$?
set -euo pipefail
@JSON_HELPERS@
@METRICS_TIMEOUT_HELPERS@
@METRICS_GPU_HELPERS@
{
  sampled_at=$1
  output_root=$2
  HPC_COMPOSE_METRICS_TIMEOUT_SECONDS=${3:-10}
  node="${SLURMD_NODENAME:-${HOSTNAME:-}}"
  if [[ -z "$node" ]]; then node=$(hostname); fi
  node_dir="$output_root/$node"
  mkdir -p "$node_dir"
  collect_rc=0
  collect_node_gpu_metrics "$sampled_at" "$node" "$node_dir/@METRICS_GPU_FILE@" "$node_dir/@METRICS_GPU_PROCESSES_FILE@" "$node_dir/status.txt" || collect_rc=$?
  if (( collect_rc == 0 )) && [[ -f "$node_dir/status.txt" && ! -s "$node_dir/status.txt" ]]; then rm -f "$node_dir/status.txt"; fi
  exit 0
} </dev/null
HPC_COMPOSE_GPU_SAMPLE_NODE
  local shopt_state=""
  shopt_state=$(shopt -p nullglob || true)
  shopt -s nullglob
  local gpu_files=("$sample_root"/*/@METRICS_GPU_FILE@)
  local proc_files=("$sample_root"/*/@METRICS_GPU_PROCESSES_FILE@)
  local status_files=("$sample_root"/*/status.txt)
  eval "$shopt_state"
  if (( srun_rc != 0 )); then
    local degrade_reason="multi-node GPU fanout failed through srun"
    if (( srun_rc == 124 || srun_rc == 137 )); then
      degrade_reason="sampler_timeout"
    fi
    if (( ${#gpu_files[@]} > 0 )); then
      local partial_observed=${#gpu_files[@]}
      local partial_reason="GPU fanout partial (${partial_observed}/${GPU_COVERAGE_EXPECTED_NODES} nodes, ${degrade_reason})"
      metrics_warning_once gpu "$partial_reason"
      cat "${gpu_files[@]}" >> "$GPU_METRICS_FILE"
      if (( ${#proc_files[@]} > 0 )); then cat "${proc_files[@]}" >> "$GPU_PROCESSES_FILE"; fi
      GPU_COLLECTOR_NOTE="$partial_reason"
      record_gpu_coverage_tick allocation "$partial_observed" 1 "$partial_reason" "$cycle_ts"
      mark_gpu_collector_success "$sampled_at"
      return 0
    fi
    if (( srun_rc == 124 || srun_rc == 137 )); then
      metrics_warning_once gpu "multi-node GPU fanout timed out (sampler_timeout); sampling the batch node only"
    else
      metrics_warning_once gpu "multi-node GPU fanout failed through srun; sampling the batch node only"
    fi
    sample_gpu_metrics_current_node 1 "$sampled_at" "$cycle_ts"
    local fallback_status=$?
    if (( fallback_status == 0 )) && [[ "$GPU_COLLECTOR_AVAILABLE" == "1" ]]; then
      GPU_COLLECTOR_NOTE="multi-node GPU fanout degraded to batch-node sampling ($degrade_reason)"
      record_gpu_coverage_tick batch_node 1 1 "$degrade_reason" "$cycle_ts"
      mark_metrics_meta_dirty
    fi
    return "$fallback_status"
  fi
  if (( ${#gpu_files[@]} == 0 )); then
    local no_sample_reason="no GPU telemetry tool produced GPU samples on allocation nodes"
    if (( ${#status_files[@]} > 0 )); then no_sample_reason="$(paste -sd '; ' "${status_files[@]}" 2>/dev/null || true)"; fi
    if job_has_no_gpus_allocated && [[ "$no_sample_reason" == *"no GPU telemetry tool"* ]]; then
      disable_gpu_collector_no_gpus
      return 0
    fi
    mark_gpu_collector_unavailable "$no_sample_reason" "$cycle_ts"
    return 0
  fi
  local tick_observed=${#gpu_files[@]}
  local tick_degraded=0
  local tick_reason=""
  GPU_COLLECTOR_NOTE=""
  if (( tick_observed < GPU_COVERAGE_EXPECTED_NODES || ${#status_files[@]} > 0 )); then
    tick_degraded=1
    tick_reason="GPU samples covered ${tick_observed}/${GPU_COVERAGE_EXPECTED_NODES} allocation nodes"
  fi
  cat "${gpu_files[@]}" >> "$GPU_METRICS_FILE"
  if (( ${#proc_files[@]} > 0 )); then cat "${proc_files[@]}" >> "$GPU_PROCESSES_FILE"; fi
  if (( ${#status_files[@]} > 0 )); then GPU_COLLECTOR_NOTE="$(paste -sd '; ' "${status_files[@]}" 2>/dev/null || true)"; tick_reason="$GPU_COLLECTOR_NOTE"; fi
  record_gpu_coverage_tick allocation "$tick_observed" "$tick_degraded" "$tick_reason" "$cycle_ts"
  mark_gpu_collector_success "$sampled_at"
}

sample_gpu_metrics() {
  local sampled_at=${1:-}
  local cycle_ts=${2:-}
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  if [[ "${BACKEND:-slurm}" == "slurm" ]]; then
    capture_step_map "$sampled_at" "$cycle_ts"
  fi
  if [[ "${BACKEND:-slurm}" == "slurm" && "${HPC_COMPOSE_NODE_COUNT:-1}" -gt 1 ]]; then
    sample_gpu_metrics_all_nodes "$sampled_at" "$cycle_ts"
  else
    sample_gpu_metrics_current_node 0 "$sampled_at" "$cycle_ts"
  fi
}

sample_slurm_metrics() {
  local sampled_at=${1:-}
  [[ "${SLURM_COLLECTOR_ENABLED:-0}" == "1" ]] || return 0
  if ! command -v sstat >/dev/null 2>&1; then
    mark_slurm_collector_unavailable "sstat is not available on this node"
    return 0
  fi
  if [[ -z "$sampled_at" ]]; then
    metrics_timestamp_into sampled_at
  fi
  local output=""
  local sstat_rc=0
  output=$(run_with_metrics_timeout sstat --allsteps --jobs "$SLURM_JOB_ID" --parsable2 --noconvert --format=JobID,NTasks,AveCPU,AveRSS,MaxRSS,TRESUsageInAve 2>&1) || sstat_rc=$?
  if (( sstat_rc != 0 )); then
    if (( sstat_rc == 124 || sstat_rc == 137 )); then
      mark_slurm_collector_unavailable "sampler_timeout"
    else
      local err_trimmed=""
      trim_whitespace_into err_trimmed "${output//$'\n'/; }"
      mark_slurm_collector_unavailable "sstat query failed: $err_trimmed"
    fi
    return 0
  fi
  local j_ts=""
  json_escape_into j_ts "$sampled_at"
  local rows_buf=""
  local line
  while IFS= read -r line; do
    local trimmed_line=""
    trim_whitespace_into trimmed_line "$line"
    [[ -z "$trimmed_line" ]] && continue
    [[ "$line" == JobID* ]] && continue
    local -a fields=()
    IFS='|' read -r -a fields <<< "$line"
    if (( ${#fields[@]} != 6 )); then
      if [[ -n "$rows_buf" ]]; then
        printf '%s' "$rows_buf" >> "$SLURM_METRICS_FILE"
      fi
      mark_slurm_collector_unavailable "malformed sstat output while sampling metrics"
      return 0
    fi
    local step_id=""
    trim_whitespace_into step_id "${fields[0]}"
    if [[ ! "$step_id" =~ ^${SLURM_JOB_ID}\.[0-9]+$ ]]; then
      continue
    fi
    local ntasks="" ave_cpu="" ave_rss="" max_rss="" tres_usage_in_ave=""
    trim_whitespace_into ntasks "${fields[1]}"
    trim_whitespace_into ave_cpu "${fields[2]}"
    trim_whitespace_into ave_rss "${fields[3]}"
    trim_whitespace_into max_rss "${fields[4]}"
    trim_whitespace_into tres_usage_in_ave "${fields[5]}"
    local j_sid="" j_nt="" j_acpu="" j_arss="" j_mrss="" j_tres="" row_line=""
    json_string_or_null_into j_sid "$step_id"
    json_string_or_null_into j_nt "$ntasks"
    json_string_or_null_into j_acpu "$ave_cpu"
    json_string_or_null_into j_arss "$ave_rss"
    json_string_or_null_into j_mrss "$max_rss"
    json_string_or_null_into j_tres "$tres_usage_in_ave"
    printf -v row_line '{"sampled_at":"%s","step_id":%s,"ntasks":%s,"ave_cpu":%s,"ave_rss":%s,"max_rss":%s,"alloc_tres":null,"tres_usage_in_ave":%s}\n' \
      "$j_ts" "$j_sid" "$j_nt" "$j_acpu" "$j_arss" "$j_mrss" "$j_tres"
    rows_buf+=$row_line
  done <<< "$output"
  if [[ -n "$rows_buf" ]]; then
    printf '%s' "$rows_buf" >> "$SLURM_METRICS_FILE"
  fi
  mark_slurm_collector_success "$sampled_at"
}

sample_cpu_metrics_current_node() {
  local skip_coverage=${1:-0}
  local sampled_at=${2:-}
  local cycle_ts=${3:-}
  [[ "${CPU_COLLECTOR_ENABLED:-0}" == "1" ]] || return 0
  CPU_COLLECTOR_NOTE=""
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  local sample_node="${HPC_COMPOSE_CPU_SAMPLE_NODE:-${SLURMD_NODENAME:-${HOSTNAME:-}}}"
  local stat_path="${HPC_COMPOSE_PROC_STAT_PATH:-/proc/stat}"
  local loadavg_path="${HPC_COMPOSE_PROC_LOADAVG_PATH:-/proc/loadavg}"
  local state_dir="$METRICS_DIR/cpu-state"
  mkdir -p "$state_dir"
  if ! emit_cpu_sample_row "$sampled_at" "$sample_node" "$stat_path" "$loadavg_path" "$state_dir/batch-node.state" "$CPU_METRICS_FILE"; then
    mark_cpu_collector_unavailable "/proc/stat is not readable on this node" "$cycle_ts"
    return 0
  fi
  if (( skip_coverage == 0 )); then
    set_cpu_current_node_coverage "$cycle_ts"
  fi
  mark_cpu_collector_success "$sampled_at"
}

sample_cpu_metrics_all_nodes() {
  local sampled_at=${1:-}
  local cycle_ts=${2:-}
  [[ "${CPU_COLLECTOR_ENABLED:-0}" == "1" ]] || return 0
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  local sample_root="$METRICS_DIR/cpu-node-samples"
  local state_root="$METRICS_DIR/cpu-node-state"
  rm -rf "$sample_root"
  mkdir -p "$sample_root" "$state_root"
  local srun_rc=0
  run_with_metrics_timeout srun --nodes="$HPC_COMPOSE_NODE_COUNT" --ntasks="$HPC_COMPOSE_NODE_COUNT" --ntasks-per-node=1 --exact --overlap bash -s -- "$sampled_at" "$sample_root" "$state_root" >/dev/null 2>&1 <<'HPC_COMPOSE_CPU_SAMPLE_NODE' || srun_rc=$?
set -euo pipefail
@JSON_HELPERS@
@METRICS_CPU_HELPERS@
{
  sampled_at=$1
  output_root=$2
  state_root=$3
  node="${SLURMD_NODENAME:-${HOSTNAME:-}}"
  if [[ -z "$node" ]]; then node=$(hostname); fi
  node_dir="$output_root/$node"
  state_dir="$state_root/$node"
  mkdir -p "$node_dir" "$state_dir"
  emit_cpu_sample_row "$sampled_at" "$node" "/proc/stat" "/proc/loadavg" "$state_dir/cpu.state" "$node_dir/@METRICS_CPU_FILE@" || printf 'proc-stat unavailable on %s\n' "$node" > "$node_dir/status.txt"
} </dev/null
HPC_COMPOSE_CPU_SAMPLE_NODE
  if (( srun_rc != 0 )); then
    local degrade_reason="multi-node CPU fanout failed through srun"
    if (( srun_rc == 124 || srun_rc == 137 )); then
      degrade_reason="sampler_timeout"
      metrics_warning_once cpu "multi-node CPU fanout timed out (sampler_timeout); sampling the batch node only"
    else
      metrics_warning_once cpu "multi-node CPU fanout failed through srun; sampling the batch node only"
    fi
    sample_cpu_metrics_current_node 1 "$sampled_at" "$cycle_ts"
    local fallback_status=$?
    if (( fallback_status == 0 )) && [[ "$CPU_COLLECTOR_AVAILABLE" == "1" ]]; then
      CPU_COLLECTOR_NOTE="multi-node CPU fanout degraded to batch-node sampling ($degrade_reason)"
      record_cpu_coverage_tick batch_node 1 1 "$degrade_reason" "$cycle_ts"
      mark_metrics_meta_dirty
    fi
    return "$fallback_status"
  fi
  local shopt_state=""
  shopt_state=$(shopt -p nullglob || true)
  shopt -s nullglob
  local cpu_files=("$sample_root"/*/@METRICS_CPU_FILE@)
  local status_files=("$sample_root"/*/status.txt)
  eval "$shopt_state"
  if (( ${#cpu_files[@]} == 0 )); then
    mark_cpu_collector_unavailable "/proc/stat produced no CPU samples on allocation nodes" "$cycle_ts"
    return 0
  fi
  local tick_observed=${#cpu_files[@]}
  local tick_degraded=0
  local tick_reason=""
  CPU_COLLECTOR_NOTE=""
  if (( tick_observed < CPU_COVERAGE_EXPECTED_NODES || ${#status_files[@]} > 0 )); then
    tick_degraded=1
    tick_reason="CPU samples covered ${tick_observed}/${CPU_COVERAGE_EXPECTED_NODES} allocation nodes"
  fi
  cat "${cpu_files[@]}" >> "$CPU_METRICS_FILE"
  if (( ${#status_files[@]} > 0 )); then CPU_COLLECTOR_NOTE="$(paste -sd '; ' "${status_files[@]}" 2>/dev/null || true)"; tick_reason="$CPU_COLLECTOR_NOTE"; fi
  record_cpu_coverage_tick allocation "$tick_observed" "$tick_degraded" "$tick_reason" "$cycle_ts"
  mark_cpu_collector_success "$sampled_at"
}

sample_cpu_metrics() {
  local sampled_at=${1:-}
  local cycle_ts=${2:-}
  if [[ -z "$sampled_at" || -z "$cycle_ts" ]]; then
    local _ts="" _iso=""
    metrics_cycle_clock_into _ts _iso
    [[ -n "$cycle_ts" ]] || cycle_ts=$_ts
    [[ -n "$sampled_at" ]] || sampled_at=$_iso
  fi
  if [[ "${BACKEND:-slurm}" == "slurm" && "${HPC_COMPOSE_NODE_COUNT:-1}" -gt 1 ]]; then
    sample_cpu_metrics_all_nodes "$sampled_at" "$cycle_ts"
  else
    sample_cpu_metrics_current_node 0 "$sampled_at" "$cycle_ts"
  fi
}

run_metrics_diagnostics_node_script() {
  local diag_budget=$1
  shift
  run_with_budget_seconds "$diag_budget" "$@" >/dev/null 2>&1 <<'HPC_COMPOSE_DIAGNOSTICS_NODE'
set -euo pipefail
diag_run() {
  local budget=5
  if command -v timeout >/dev/null 2>&1; then
    timeout "$budget" "$@" </dev/null
    return $?
  fi
  "$@" </dev/null &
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
  wait "$child_pid"
}
{
  root=$1
  node="${SLURMD_NODENAME:-${HOSTNAME:-}}"
  if [[ -z "$node" ]]; then node=$(hostname); fi
  dir="$root/nodes/$node"
  mkdir -p "$dir"
  env | sort | grep -E '^(NCCL|UCX|FI|CUDA|ROCR|HIP|OMPI|PMI|PMIX|I_MPI)_' > "$dir/env.txt" 2>/dev/null || true
  if command -v nvidia-smi >/dev/null 2>&1; then diag_run nvidia-smi topo -m > "$dir/nvidia-smi-topo.txt" 2>&1 || true; diag_run nvidia-smi -q > "$dir/nvidia-smi-q.txt" 2>&1 || true; fi
  if command -v amd-smi >/dev/null 2>&1; then diag_run amd-smi topology > "$dir/amd-smi-topology.txt" 2>&1 || true; diag_run amd-smi static > "$dir/amd-smi-static.txt" 2>&1 || true; fi
  if command -v rocm-smi >/dev/null 2>&1; then diag_run rocm-smi --showtopo > "$dir/rocm-smi-topo.txt" 2>&1 || true; diag_run rocm-smi --showallinfo > "$dir/rocm-smi-all.txt" 2>&1 || true; fi
  if command -v ibstat >/dev/null 2>&1; then diag_run ibstat > "$dir/ibstat.txt" 2>&1 || true; fi
  if command -v ibv_devinfo >/dev/null 2>&1; then diag_run ibv_devinfo > "$dir/ibv_devinfo.txt" 2>&1 || true; fi
  if command -v ucx_info >/dev/null 2>&1; then diag_run ucx_info -v > "$dir/ucx_info.txt" 2>&1 || true; fi
  if command -v fi_info >/dev/null 2>&1; then diag_run fi_info > "$dir/fi_info.txt" 2>&1 || true; fi
} </dev/null
HPC_COMPOSE_DIAGNOSTICS_NODE
}

capture_metrics_diagnostics() {
  mkdir -p "$METRICS_DIAGNOSTICS_DIR"
  local diag_budget=15
  if [[ "${BACKEND:-slurm}" == "slurm" && "${HPC_COMPOSE_NODE_COUNT:-1}" -gt 1 ]]; then
    run_metrics_diagnostics_node_script "$diag_budget" srun --nodes="$HPC_COMPOSE_NODE_COUNT" --ntasks="$HPC_COMPOSE_NODE_COUNT" --ntasks-per-node=1 --exact --overlap bash -s -- "$METRICS_DIAGNOSTICS_DIR" || true
  else
    run_metrics_diagnostics_node_script "$diag_budget" bash -s -- "$METRICS_DIAGNOSTICS_DIR" || true
  fi
}

sample_metrics_once() {
  local cycle_ts="" cycle_sampled_at=""
  metrics_cycle_clock_into cycle_ts cycle_sampled_at
  METRICS_META_DEFER=1
  METRICS_META_DIRTY=0
  COVERAGE_STATE_DIRTY=0
  sample_gpu_metrics "$cycle_sampled_at" "$cycle_ts"
  sample_slurm_metrics "$cycle_sampled_at"
  sample_cpu_metrics "$cycle_sampled_at" "$cycle_ts"
  METRICS_META_DEFER=0
  if (( COVERAGE_STATE_DIRTY == 1 )); then
    persist_coverage_state
    COVERAGE_STATE_DIRTY=0
  fi
  if (( METRICS_META_DIRTY == 1 )); then
    write_metrics_meta
  fi
}

metrics_sampler_loop() {
  local sampler_stopping=0
  trap 'sampler_stopping=1' TERM
  while (( sampler_stopping == 0 )); do
    sleep "$METRICS_INTERVAL_SECONDS" &
    local sleep_pid=$!
    wait "$sleep_pid" 2>/dev/null || true
    if (( sampler_stopping != 0 )); then
      kill "$sleep_pid" 2>/dev/null || true
      wait "$sleep_pid" 2>/dev/null || true
      break
    fi
    sample_metrics_once
  done
}

start_metrics_sampler() {
  mkdir -p "$METRICS_DIR"
  ensure_metrics_supervisor_dir || true
  GPU_COVERAGE_EXPECTED_NODES=${HPC_COMPOSE_NODE_COUNT:-1}
  CPU_COVERAGE_EXPECTED_NODES=${HPC_COMPOSE_NODE_COUNT:-1}
  if (( GPU_COVERAGE_EXPECTED_NODES > 1 )); then GPU_COVERAGE_DEGRADED=1; GPU_COVERAGE_REASON="no successful GPU sample yet"; fi
  if (( CPU_COVERAGE_EXPECTED_NODES > 1 )); then CPU_COVERAGE_DEGRADED=1; CPU_COVERAGE_REASON="no successful CPU sample yet"; fi
  : > "$GPU_METRICS_FILE"
  : > "$GPU_PROCESSES_FILE"
  : > "$SLURM_METRICS_FILE"
  : > "$CPU_METRICS_FILE"
  : > "$COVERAGE_METRICS_FILE"
  : > "$STEP_MAP_FILE"
  capture_metrics_diagnostics
  write_metrics_meta
  sample_metrics_once
  metrics_sampler_loop &
  SAMPLER_PID=$!
  write_metrics_meta
}

final_metrics_sample() {
  local budget_seconds=10
  load_coverage_state
  sample_metrics_once &
  local sample_pid=$!
  local start=""
  start=$(date +%s)
  while kill -0 "$sample_pid" 2>/dev/null; do
    if (( $(date +%s) - start >= budget_seconds )); then
      kill "$sample_pid" 2>/dev/null || true
      break
    fi
    internal_poll_sleep
  done
  wait "$sample_pid" 2>/dev/null || true
}

stop_metrics_sampler() {
  [[ -n "${SAMPLER_PID:-}" ]] || return 0
  if kill -0 "$SAMPLER_PID" 2>/dev/null; then
    kill "$SAMPLER_PID" 2>/dev/null || true
    wait "$SAMPLER_PID" 2>/dev/null || true
  fi
  final_metrics_sample
}
