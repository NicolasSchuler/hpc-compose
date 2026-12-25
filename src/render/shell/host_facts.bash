# Always-on allowlisted host.json hardware/runtime facts writer.
# Captures strictly redaction-safe hardware and runtime facts (never GPU
# UUIDs/serials, user environment variables, or credentials).

run_host_amd_rows_python() {
  local mode=$1
  local payload=$2
  HPC_AMDSMI_MODE="$mode" HPC_AMDSMI_FD=3 python3 - 3<<<"$payload" <<'PY' 2>/dev/null
@AMD_SMI_ROWS_PY@
PY
}

write_host_facts() {
  local tmp_host="$HOST_FACTS_FILE.tmp.${BASHPID:-$$}"
  local captured_at nodelist node_count primary_node kernel arch slurm_version runtime_backend runtime_version
  captured_at=$(date +%s)
  nodelist="${SLURM_JOB_NODELIST:-${HPC_COMPOSE_NODELIST:-}}"
  node_count="${SLURM_JOB_NUM_NODES:-${HPC_COMPOSE_NODE_COUNT:-1}}"
  if [[ ! "$node_count" =~ ^[0-9]+$ ]]; then
    node_count=1
  fi
  primary_node="${HPC_COMPOSE_PRIMARY_NODE:-}"
  if [[ -z "$primary_node" ]]; then
    primary_node=$(hostname 2>/dev/null || true)
  fi
  kernel=$(uname -sr 2>/dev/null || true)
  arch=$(uname -m 2>/dev/null || true)
  local has_timeout=0
  if command -v timeout >/dev/null 2>&1; then
    has_timeout=1
  fi
  slurm_version=""
  if command -v sinfo >/dev/null 2>&1; then
    if (( has_timeout == 1 )); then
      IFS= read -r slurm_version < <(timeout 10 sinfo --version 2>/dev/null || true) || true
    else
      IFS= read -r slurm_version < <(sinfo --version 2>/dev/null || true) || true
    fi
  fi
  if [[ -z "$slurm_version" ]] && command -v scontrol >/dev/null 2>&1; then
    if (( has_timeout == 1 )); then
      IFS= read -r slurm_version < <(timeout 10 scontrol --version 2>/dev/null || true) || true
    else
      IFS= read -r slurm_version < <(scontrol --version 2>/dev/null || true) || true
    fi
  fi
  trim_whitespace_into slurm_version "$slurm_version"
  runtime_backend="${RUNTIME_BACKEND_NAME:-unknown}"
  runtime_version=""
  case "$runtime_backend" in
    pyxis)
      if command -v enroot >/dev/null 2>&1; then
        local enroot_out=""
        if (( has_timeout == 1 )); then
          enroot_out=$(timeout 10 enroot version 2>/dev/null) || enroot_out=""
        else
          enroot_out=$(enroot version 2>/dev/null) || enroot_out=""
        fi
        if [[ -n "$enroot_out" ]]; then
          IFS= read -r runtime_version <<< "$enroot_out" || true
          trim_whitespace_into runtime_version "$runtime_version"
          if [[ -n "$runtime_version" && "$runtime_version" != [Ee][Nn][Rr][Oo][Oo][Tt]* ]]; then
            runtime_version="enroot $runtime_version"
          fi
        fi
      fi
      ;;
    apptainer)
      if command -v apptainer >/dev/null 2>&1; then
        local apptainer_out=""
        if (( has_timeout == 1 )); then
          apptainer_out=$(timeout 10 apptainer --version 2>/dev/null) || apptainer_out=""
        else
          apptainer_out=$(apptainer --version 2>/dev/null) || apptainer_out=""
        fi
        if [[ -n "$apptainer_out" ]]; then
          IFS= read -r runtime_version <<< "$apptainer_out" || true
        fi
      fi
      ;;
    singularity)
      if command -v singularity >/dev/null 2>&1; then
        local singularity_out=""
        if (( has_timeout == 1 )); then
          singularity_out=$(timeout 10 singularity --version 2>/dev/null) || singularity_out=""
        else
          singularity_out=$(singularity --version 2>/dev/null) || singularity_out=""
        fi
        if [[ -n "$singularity_out" ]]; then
          IFS= read -r runtime_version <<< "$singularity_out" || true
        fi
      fi
      ;;
  esac
  trim_whitespace_into runtime_version "$runtime_version"
  local gpu_output=""
  local gpu_vendor=""
  if command -v nvidia-smi >/dev/null 2>&1; then
    if (( has_timeout == 1 )); then
      gpu_output=$(timeout 10 nvidia-smi --query-gpu=name,driver_version,memory.total,mig.mode.current --format=csv,noheader,nounits 2>/dev/null) || gpu_output=""
      if [[ -z "$gpu_output" ]]; then
        gpu_output=$(timeout 10 nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits 2>/dev/null) || gpu_output=""
      fi
    else
      gpu_output=$(nvidia-smi --query-gpu=name,driver_version,memory.total,mig.mode.current --format=csv,noheader,nounits 2>/dev/null) || gpu_output=""
      if [[ -z "$gpu_output" ]]; then
        gpu_output=$(nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits 2>/dev/null) || gpu_output=""
      fi
    fi
    if [[ -n "$gpu_output" ]]; then
      gpu_vendor="nvidia"
    fi
  fi
  local amd_gpu_rows=""
  if [[ -z "$gpu_vendor" ]] && command -v python3 >/dev/null 2>&1; then
    if command -v amd-smi >/dev/null 2>&1; then
      local amd_raw=""
      if (( has_timeout == 1 )); then
        amd_raw=$(timeout 10 amd-smi static --json 2>/dev/null) || amd_raw=""
      else
        amd_raw=$(amd-smi static --json 2>/dev/null) || amd_raw=""
      fi
      if [[ -n "$amd_raw" ]]; then
        amd_gpu_rows=$(run_host_amd_rows_python "host_amd" "$amd_raw") || amd_gpu_rows=""
      fi
    fi
    if [[ -z "$amd_gpu_rows" ]] && command -v rocm-smi >/dev/null 2>&1; then
      local rocm_raw=""
      if (( has_timeout == 1 )); then
        rocm_raw=$(timeout 10 rocm-smi --showproductname --showdriverversion --showmeminfo vram --json 2>/dev/null) || rocm_raw=""
      else
        rocm_raw=$(rocm-smi --showproductname --showdriverversion --showmeminfo vram --json 2>/dev/null) || rocm_raw=""
      fi
      if [[ -n "$rocm_raw" ]]; then
        amd_gpu_rows=$(run_host_amd_rows_python "host_rocm" "$rocm_raw") || amd_gpu_rows=""
      fi
    fi
    if [[ -n "$amd_gpu_rows" ]]; then
      gpu_vendor="amd"
    fi
  fi
  local j_nodelist="" j_primary="" j_kernel="" j_arch="" j_slurm="" j_backend="" j_rtver=""
  json_string_or_null_into j_nodelist "$nodelist"
  json_string_or_null_into j_primary "$primary_node"
  json_string_or_null_into j_kernel "$kernel"
  json_string_or_null_into j_arch "$arch"
  json_string_or_null_into j_slurm "$slurm_version"
  json_string_or_null_into j_backend "$runtime_backend"
  json_string_or_null_into j_rtver "$runtime_version"
  {
    printf '{\n'
    printf '  "schema_version": 1,\n'
    printf '  "captured_at_unix": %s,\n' "$captured_at"
    printf '  "nodelist": %s,\n' "$j_nodelist"
    printf '  "node_count": %s,\n' "$node_count"
    printf '  "primary_node": %s,\n' "$j_primary"
    printf '  "kernel": %s,\n' "$j_kernel"
    printf '  "arch": %s,\n' "$j_arch"
    printf '  "slurm_version": %s,\n' "$j_slurm"
    printf '  "runtime_backend": %s,\n' "$j_backend"
    printf '  "runtime_version": %s,\n' "$j_rtver"
    printf '  "gpus": ['
    local first_gpu=1
    local gpu_line raw_name raw_driver raw_mem raw_mig_mode _extra gpu_name gpu_driver gpu_mem gpu_mig_mode
    local j_gname="" j_gdrv="" j_gmem="" j_gmig=""
    if [[ "$gpu_vendor" == "nvidia" && -n "$gpu_output" ]]; then
      while IFS= read -r gpu_line; do
        local trimmed_gpu=""
        trim_whitespace_into trimmed_gpu "$gpu_line"
        [[ -z "$trimmed_gpu" ]] && continue
        raw_name=""; raw_driver=""; raw_mem=""; raw_mig_mode=""
        IFS=',' read -r raw_name raw_driver raw_mem raw_mig_mode _extra <<< "$gpu_line"
        trim_whitespace_into gpu_name "${raw_name:-}"
        trim_whitespace_into gpu_driver "${raw_driver:-}"
        trim_whitespace_into gpu_mem "${raw_mem:-}"
        trim_whitespace_into gpu_mig_mode "${raw_mig_mode:-}"
        if [[ -z "$gpu_name" || -z "$gpu_driver" ]]; then
          continue
        fi
        if [[ ! "$gpu_mem" =~ ^[0-9]+$ ]]; then
          gpu_mem=""
        fi
        case "$gpu_mig_mode" in
          ""|"[N/A]"|"N/A"|"[Not Supported]"|"Not Supported") gpu_mig_mode="" ;;
        esac
        if (( first_gpu == 0 )); then
          printf ','
        fi
        json_string_or_null_into j_gname "$gpu_name"
        json_string_or_null_into j_gdrv "$gpu_driver"
        json_number_or_null_into j_gmem "$gpu_mem"
        json_string_or_null_into j_gmig "$gpu_mig_mode"
        printf '\n    {"vendor":"nvidia","name":%s,"driver_version":%s,"memory_total_mib":%s,"mig_mode":%s}' \
          "$j_gname" "$j_gdrv" "$j_gmem" "$j_gmig"
        first_gpu=0
      done <<< "$gpu_output"
    elif [[ "$gpu_vendor" == "amd" && -n "$amd_gpu_rows" ]]; then
      while IFS=$'\x1f' read -r raw_name raw_driver raw_mem; do
        trim_whitespace_into gpu_name "${raw_name:-}"
        trim_whitespace_into gpu_driver "${raw_driver:-}"
        trim_whitespace_into gpu_mem "${raw_mem:-}"
        [[ -z "$gpu_name" ]] && continue
        if [[ ! "$gpu_mem" =~ ^[0-9]+$ ]]; then
          gpu_mem=""
        fi
        if (( first_gpu == 0 )); then
          printf ','
        fi
        json_string_or_null_into j_gname "$gpu_name"
        json_string_or_null_into j_gdrv "$gpu_driver"
        json_number_or_null_into j_gmem "$gpu_mem"
        printf '\n    {"vendor":"amd","name":%s,"driver_version":%s,"memory_total_mib":%s}' \
          "$j_gname" "$j_gdrv" "$j_gmem"
        first_gpu=0
      done <<< "$amd_gpu_rows"
    fi
    if (( first_gpu == 0 )); then
      printf '\n  '
    fi
    printf ']\n}\n'
  } > "$tmp_host"
  mv "$tmp_host" "$HOST_FACTS_FILE"
}
