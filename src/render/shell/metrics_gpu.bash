# Per-node GPU telemetry collector (NVIDIA physical + MIG, AMD amd-smi / rocm-smi)
# and best-effort per-PID Linux cgroup/environ attribution helpers.
# Shared verbatim between the batch sampler and the per-node fanout script.

gpu_process_cgroup() {
  local pid=${1-}
  if [[ "$pid" =~ ^[0-9]+$ && -r "/proc/$pid/cgroup" ]]; then
    tr '\n' ';' < "/proc/$pid/cgroup" 2>/dev/null || true
  fi
  return 0
}

gpu_process_environ_value() {
  local pid=${1-}
  local name=${2-}
  if [[ ! "$pid" =~ ^[0-9]+$ || -z "$name" || ! -r "/proc/$pid/environ" ]]; then
    return 0
  fi
  local entry
  entry=$(grep -m1 "^$name=" < <(tr '\0' '\n' < "/proc/$pid/environ" 2>/dev/null) 2>/dev/null || true)
  if [[ -n "$entry" ]]; then
    printf '%s' "${entry#*=}"
  fi
  return 0
}

normalize_gpu_metric_field_into() {
  local __mg_out_var=$1
  local __mg_val=""
  trim_whitespace_into __mg_val "${2-}"
  case "$__mg_val" in
    ""|"[N/A]"|"N/A"|"[Not Supported]"|"Not Supported") printf -v "$__mg_out_var" '' ;;
    *) printf -v "$__mg_out_var" '%s' "$__mg_val" ;;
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
  local proc_cgroup="" proc_slurm_procid="" proc_slurm_localid=""
  if [[ "$pid" =~ ^[0-9]+$ && -r "/proc/$pid/cgroup" ]]; then
    proc_cgroup=$(gpu_process_cgroup "$pid")
  fi
  if [[ "$pid" =~ ^[0-9]+$ && -r "/proc/$pid/environ" ]]; then
    proc_slurm_procid=$(gpu_process_environ_value "$pid" SLURM_PROCID)
    proc_slurm_localid=$(gpu_process_environ_value "$pid" SLURM_LOCALID)
  fi
  local j_ts="" j_node="" j_col="" j_uuid="" j_pid="" j_pname="" j_mem="" j_cg="" j_procid="" j_localid=""
  json_escape_into j_ts "$sampled_at"
  json_string_or_null_into j_node "$node"
  json_escape_into j_col "$collector"
  json_string_or_null_into j_uuid "$gpu_uuid"
  json_string_or_null_into j_pid "$pid"
  json_string_or_null_into j_pname "$process_name"
  json_string_or_null_into j_mem "$used_memory"
  json_string_or_null_into j_cg "$proc_cgroup"
  json_string_or_null_into j_procid "$proc_slurm_procid"
  json_string_or_null_into j_localid "$proc_slurm_localid"
  printf '{"sampled_at":"%s","node":%s,"rank":null,"local_rank":null,"service":null,"collector":"%s","gpu_uuid":%s,"pid":%s,"process_name":%s,"used_memory_mib":%s,"cgroup":%s,"slurm_procid":%s,"slurm_localid":%s}\n' \
    "$j_ts" "$j_node" "$j_col" "$j_uuid" "$j_pid" "$j_pname" "$j_mem" "$j_cg" "$j_procid" "$j_localid" >> "$proc_out"
}

emit_nvidia_mig_rows() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local list_output=""
  list_output=$(run_with_metrics_timeout nvidia-smi -L 2>/dev/null) || return 0
  local j_ts="" j_node=""
  json_escape_into j_ts "$sampled_at"
  json_string_or_null_into j_node "$node"
  local cur_gpu_idx="" cur_gpu_name="" cur_parent_uuid=""
  local line
  local gpu_re='^GPU[[:space:]]+([0-9]+):[[:space:]]*(.*)[[:space:]]+\(UUID:[[:space:]]*([^)]+)\)'
  local mig_re='^[[:space:]]+MIG[[:space:]]+([^[:space:]]+)[[:space:]]+Device[[:space:]]+([0-9]+):[[:space:]]*\(UUID:[[:space:]]*([^)]+)\)'
  local rows_buf=""
  while IFS= read -r line; do
    if [[ "$line" =~ $gpu_re ]]; then
      cur_gpu_idx="${BASH_REMATCH[1]}"
      trim_whitespace_into cur_gpu_name "${BASH_REMATCH[2]}"
      trim_whitespace_into cur_parent_uuid "${BASH_REMATCH[3]}"
    elif [[ "$line" =~ $mig_re ]] && [[ -n "$cur_parent_uuid" ]]; then
      local mig_profile="" mig_dev_idx="" mig_uuid="" mig_index="" mig_name=""
      trim_whitespace_into mig_profile "${BASH_REMATCH[1]}"
      trim_whitespace_into mig_dev_idx "${BASH_REMATCH[2]}"
      trim_whitespace_into mig_uuid "${BASH_REMATCH[3]}"
      mig_index="${cur_gpu_idx}:${mig_dev_idx}"
      mig_name="${cur_gpu_name} (MIG ${mig_profile})"
      local j_parent="" j_prof="" j_idx="" j_uuid="" j_name="" row_line=""
      json_string_or_null_into j_parent "$cur_parent_uuid"
      json_string_or_null_into j_prof "$mig_profile"
      json_string_or_null_into j_idx "$mig_index"
      json_string_or_null_into j_uuid "$mig_uuid"
      json_string_or_null_into j_name "$mig_name"
      printf -v row_line '{"sampled_at":"%s","node":%s,"rank":null,"local_rank":null,"service":null,"collector":"nvidia-smi","vendor":"nvidia","device_kind":"mig","parent_uuid":%s,"mig_gi_id":null,"mig_ci_id":null,"mig_profile":%s,"index":%s,"uuid":%s,"name":%s,"utilization_gpu":null,"utilization_memory":null,"memory_used_mib":null,"memory_total_mib":null,"temperature_c":null,"power_draw_w":null,"power_limit_w":null}\n' \
        "$j_ts" "$j_node" "$j_parent" "$j_prof" "$j_idx" "$j_uuid" "$j_name"
      rows_buf+=$row_line
    fi
  done <<< "$list_output"
  if [[ -n "$rows_buf" ]]; then
    printf '%s' "$rows_buf" >> "$gpu_out"
  fi
}

collect_node_gpu_metrics_nvidia() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local proc_out=$4
  local status_file=$5
  local err_tmp="${status_file}.stderr.${BASHPID:-$$}"
  local output=""
  local cmd_rc=0
  output=$(run_with_metrics_timeout nvidia-smi --query-gpu=index,uuid,name,utilization.gpu,utilization.memory,memory.used,memory.total,temperature.gpu,power.draw,power.limit,mig.mode.current --format=csv,noheader,nounits 2>"$err_tmp") || cmd_rc=$?
  if (( cmd_rc != 0 && cmd_rc != 124 && cmd_rc != 137 )); then
    # Drivers older than R450 reject `mig.mode.current`; fall back to the 10-column query.
    local legacy_output=""
    local legacy_rc=0
    local legacy_err_tmp="${status_file}.legacy-stderr.${BASHPID:-$$}"
    legacy_output=$(run_with_metrics_timeout nvidia-smi --query-gpu=index,uuid,name,utilization.gpu,utilization.memory,memory.used,memory.total,temperature.gpu,power.draw,power.limit --format=csv,noheader,nounits 2>"$legacy_err_tmp") || legacy_rc=$?
    if (( legacy_rc == 0 )); then
      output="$legacy_output"
      cmd_rc=0
      rm -f "$legacy_err_tmp"
    elif (( legacy_rc == 124 || legacy_rc == 137 )); then
      cmd_rc="$legacy_rc"
      rm -f "$legacy_err_tmp"
    else
      if [[ -s "$legacy_err_tmp" ]]; then
        mv "$legacy_err_tmp" "$err_tmp" 2>/dev/null || rm -f "$legacy_err_tmp"
      else
        rm -f "$legacy_err_tmp"
      fi
    fi
  fi
  if (( cmd_rc != 0 )); then
    local err_raw=""
    err_raw=$(cat "$err_tmp" 2>/dev/null || true)
    rm -f "$err_tmp"
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      printf 'sampler_timeout\n' > "$status_file"
      return "$cmd_rc"
    fi
    local err_source="${err_raw:-$output}"
    local err_trimmed=""
    trim_whitespace_into err_trimmed "${err_source//$'\n'/; }"
    printf 'nvidia-smi GPU query failed on %s: %s\n' "$node" "$err_trimmed" > "$status_file"
    return 1
  fi
  rm -f "$err_tmp"
  local j_ts="" j_node=""
  json_escape_into j_ts "$sampled_at"
  json_string_or_null_into j_node "$node"
  local mig_enabled=0
  local rows_buf=""
  local line
  while IFS= read -r line; do
    local trimmed_line=""
    trim_whitespace_into trimmed_line "$line"
    [[ -z "$trimmed_line" ]] && continue
    local raw_index="" raw_uuid="" raw_name="" raw_util_gpu="" raw_util_mem="" raw_mem_used="" raw_mem_total="" raw_temp="" raw_power_draw="" raw_power_limit="" raw_mig_mode="" _extra=""
    IFS=',' read -r raw_index raw_uuid raw_name raw_util_gpu raw_util_mem raw_mem_used raw_mem_total raw_temp raw_power_draw raw_power_limit raw_mig_mode _extra <<< "$line"
    local index="" uuid="" name="" util_gpu="" util_mem="" mem_used="" mem_total="" temperature="" power_draw="" power_limit="" mig_mode=""
    normalize_gpu_metric_field_into index "$raw_index"
    normalize_gpu_metric_field_into uuid "$raw_uuid"
    normalize_gpu_metric_field_into name "$raw_name"
    normalize_gpu_metric_field_into util_gpu "$raw_util_gpu"
    normalize_gpu_metric_field_into util_mem "$raw_util_mem"
    normalize_gpu_metric_field_into mem_used "$raw_mem_used"
    normalize_gpu_metric_field_into mem_total "$raw_mem_total"
    normalize_gpu_metric_field_into temperature "$raw_temp"
    normalize_gpu_metric_field_into power_draw "$raw_power_draw"
    normalize_gpu_metric_field_into power_limit "$raw_power_limit"
    normalize_gpu_metric_field_into mig_mode "$raw_mig_mode"
    if [[ "$mig_mode" == "Enabled" ]]; then
      mig_enabled=1
    fi
    local j_index="" j_uuid="" j_name="" j_ugpu="" j_umem="" j_mused="" j_mtot="" j_temp="" j_pdraw="" j_plim="" row_line=""
    json_string_or_null_into j_index "$index"
    json_string_or_null_into j_uuid "$uuid"
    json_string_or_null_into j_name "$name"
    json_string_or_null_into j_ugpu "$util_gpu"
    json_string_or_null_into j_umem "$util_mem"
    json_string_or_null_into j_mused "$mem_used"
    json_string_or_null_into j_mtot "$mem_total"
    json_string_or_null_into j_temp "$temperature"
    json_string_or_null_into j_pdraw "$power_draw"
    json_string_or_null_into j_plim "$power_limit"
    printf -v row_line '{"sampled_at":"%s","node":%s,"rank":null,"local_rank":null,"service":null,"collector":"nvidia-smi","vendor":"nvidia","device_kind":"physical","index":%s,"uuid":%s,"name":%s,"utilization_gpu":%s,"utilization_memory":%s,"memory_used_mib":%s,"memory_total_mib":%s,"temperature_c":%s,"power_draw_w":%s,"power_limit_w":%s}\n' \
      "$j_ts" "$j_node" "$j_index" "$j_uuid" "$j_name" "$j_ugpu" "$j_umem" "$j_mused" "$j_mtot" "$j_temp" "$j_pdraw" "$j_plim"
    rows_buf+=$row_line
  done <<< "$output"
  if [[ -n "$rows_buf" ]]; then
    printf '%s' "$rows_buf" >> "$gpu_out"
  fi
  if (( mig_enabled == 1 )); then
    emit_nvidia_mig_rows "$sampled_at" "$node" "$gpu_out"
  fi
  local process_output=""
  local proc_rc=0
  process_output=$(run_with_metrics_timeout nvidia-smi --query-compute-apps=gpu_uuid,pid,process_name,used_gpu_memory --format=csv,noheader,nounits 2>"$err_tmp") || proc_rc=$?
  if (( proc_rc == 0 )); then
    rm -f "$err_tmp"
    while IFS= read -r line; do
      local trimmed_line=""
      trim_whitespace_into trimmed_line "$line"
      [[ -z "$trimmed_line" ]] && continue
      local raw_gpu_uuid="" raw_pid="" raw_process_name="" raw_used_memory=""
      IFS=',' read -r raw_gpu_uuid raw_pid raw_process_name raw_used_memory <<< "$line"
      local gpu_uuid="" pid="" process_name="" used_memory=""
      normalize_gpu_metric_field_into gpu_uuid "$raw_gpu_uuid"
      normalize_gpu_metric_field_into pid "$raw_pid"
      normalize_gpu_metric_field_into process_name "$raw_process_name"
      normalize_gpu_metric_field_into used_memory "$raw_used_memory"
      emit_gpu_process_row_with_proc "$sampled_at" "$node" "nvidia-smi" "$gpu_uuid" "$pid" "$process_name" "$used_memory" "$proc_out"
    done <<< "$process_output"
    return 0
  fi
  local proc_err_raw=""
  proc_err_raw=$(cat "$err_tmp" 2>/dev/null || true)
  rm -f "$err_tmp"
  local proc_err_source="${proc_err_raw:-$process_output}"
  local proc_err=""
  trim_whitespace_into proc_err "${proc_err_source//$'\n'/; }"
  printf 'nvidia-smi compute process query failed: %s\n' "$proc_err" > "$status_file"
  return 3
}

run_amd_smi_rows_python() {
  local mode=$1
  local payload=$2
  local sampled_at=${3:-}
  local node=${4:-}
  local static_raw=${5:-}
  HPC_AMDSMI_MODE="$mode" \
    HPC_AMDSMI_FD=3 \
    HPC_AMDSMI_STATIC_FD=4 \
    HPC_SAMPLED_AT="$sampled_at" \
    HPC_NODE="$node" \
    python3 - 3<<<"$payload" 4<<<"$static_raw" <<'PY' 2>/dev/null
@AMD_SMI_ROWS_PY@
PY
}

collect_node_gpu_metrics_amd_smi() {
  local sampled_at=$1
  local node=$2
  local gpu_out=$3
  local proc_out=$4
  local status_file=$5
  if ! command -v python3 >/dev/null 2>&1; then
    printf 'python3 missing (required to parse amd-smi JSON on %s)\n' "$node" > "$status_file"
    return 1
  fi
  local err_tmp="${status_file}.stderr.${BASHPID:-$$}"
  local metric_raw=""
  local cmd_rc=0
  metric_raw=$(run_with_metrics_timeout amd-smi metric --json 2>"$err_tmp") || cmd_rc=$?
  if (( cmd_rc != 0 )); then
    local err_raw=""
    err_raw=$(cat "$err_tmp" 2>/dev/null || true)
    rm -f "$err_tmp"
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      printf 'sampler_timeout\n' > "$status_file"
      return "$cmd_rc"
    fi
    local err_source="${err_raw:-$metric_raw}"
    local err_trimmed=""
    trim_whitespace_into err_trimmed "${err_source//$'\n'/; }"
    printf 'amd-smi metric query failed on %s: %s\n' "$node" "$err_trimmed" > "$status_file"
    return 1
  fi
  rm -f "$err_tmp"
  local static_raw=""
  static_raw=$(run_with_metrics_timeout amd-smi static --json 2>/dev/null) || static_raw=""
  local parsed_rows=""
  parsed_rows=$(run_amd_smi_rows_python "amd_metric" "$metric_raw" "$sampled_at" "$node" "$static_raw") || parsed_rows=""
  if [[ -z "$parsed_rows" ]]; then
    printf 'amd-smi returned no parseable GPU metrics on %s\n' "$node" > "$status_file"
    return 1
  fi
  printf '%s\n' "$parsed_rows" >> "$gpu_out"
  local proc_raw=""
  if proc_raw=$(run_with_metrics_timeout amd-smi process --json 2>/dev/null); then
    local proc_rows=""
    proc_rows=$(run_amd_smi_rows_python "amd_process" "$proc_raw" "$sampled_at" "$node" "$static_raw") || proc_rows=""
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
    printf 'python3 missing (required to parse rocm-smi JSON on %s)\n' "$node" > "$status_file"
    return 1
  fi
  local err_tmp="${status_file}.stderr.${BASHPID:-$$}"
  local metric_raw=""
  local cmd_rc=0
  metric_raw=$(run_with_metrics_timeout rocm-smi --showuse --showmemuse --showmeminfo vram --showtemp --showpower --showproductname --json 2>"$err_tmp") || cmd_rc=$?
  if (( cmd_rc != 0 )); then
    local err_raw=""
    err_raw=$(cat "$err_tmp" 2>/dev/null || true)
    rm -f "$err_tmp"
    if (( cmd_rc == 124 || cmd_rc == 137 )); then
      printf 'sampler_timeout\n' > "$status_file"
      return "$cmd_rc"
    fi
    local err_source="${err_raw:-$metric_raw}"
    local err_trimmed=""
    trim_whitespace_into err_trimmed "${err_source//$'\n'/; }"
    printf 'rocm-smi GPU query failed on %s: %s\n' "$node" "$err_trimmed" > "$status_file"
    return 1
  fi
  rm -f "$err_tmp"
  local parsed_rows=""
  parsed_rows=$(run_amd_smi_rows_python "rocm_metric" "$metric_raw" "$sampled_at" "$node") || parsed_rows=""
  if [[ -z "$parsed_rows" ]]; then
    printf 'rocm-smi returned no parseable GPU metrics on %s\n' "$node" > "$status_file"
    return 1
  fi
  printf '%s\n' "$parsed_rows" >> "$gpu_out"
  local proc_raw=""
  if proc_raw=$(run_with_metrics_timeout rocm-smi --showpids --json 2>/dev/null); then
    local proc_rows=""
    proc_rows=$(run_amd_smi_rows_python "rocm_process" "$proc_raw" "$sampled_at" "$node") || proc_rows=""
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
