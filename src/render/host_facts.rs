//! Layer-0 render leaf emitting an always-on allowlisted `host.json` writer.
//!
//! Captures strictly redaction-safe hardware and runtime facts (never GPU
//! UUIDs/serials, user environment variables, or credentials) regardless of
//! whether `x-slurm.metrics` is enabled.

pub(super) fn render_host_facts_helpers(out: &mut String) {
    out.push_str("write_host_facts() {\n");
    out.push_str("  local tmp_host=\"$HOST_FACTS_FILE.tmp\"\n");
    out.push_str("  local captured_at nodelist node_count primary_node kernel arch slurm_version runtime_backend runtime_version\n");
    out.push_str("  captured_at=$(date +%s)\n");
    out.push_str("  nodelist=\"${SLURM_JOB_NODELIST:-${HPC_COMPOSE_NODELIST:-}}\"\n");
    out.push_str("  node_count=\"${SLURM_JOB_NUM_NODES:-${HPC_COMPOSE_NODE_COUNT:-1}}\"\n");
    out.push_str("  if [[ ! \"$node_count\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("    node_count=1\n");
    out.push_str("  fi\n");
    out.push_str("  primary_node=\"${HPC_COMPOSE_PRIMARY_NODE:-}\"\n");
    out.push_str("  if [[ -z \"$primary_node\" ]]; then\n");
    out.push_str("    primary_node=$(hostname 2>/dev/null || true)\n");
    out.push_str("  fi\n");
    out.push_str("  kernel=$(uname -sr 2>/dev/null || true)\n");
    out.push_str("  arch=$(uname -m 2>/dev/null || true)\n");
    out.push_str("  local has_timeout=0\n");
    out.push_str("  if command -v timeout >/dev/null 2>&1; then\n");
    out.push_str("    has_timeout=1\n");
    out.push_str("  fi\n");
    out.push_str("  slurm_version=\"\"\n");
    out.push_str("  if command -v sinfo >/dev/null 2>&1; then\n");
    out.push_str("    if (( has_timeout == 1 )); then\n");
    out.push_str("      IFS= read -r slurm_version < <(timeout 10 sinfo --version 2>/dev/null || true) || true\n");
    out.push_str("    else\n");
    out.push_str(
        "      IFS= read -r slurm_version < <(sinfo --version 2>/dev/null || true) || true\n",
    );
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  if [[ -z \"$slurm_version\" ]] && command -v scontrol >/dev/null 2>&1; then\n");
    out.push_str("    if (( has_timeout == 1 )); then\n");
    out.push_str("      IFS= read -r slurm_version < <(timeout 10 scontrol --version 2>/dev/null || true) || true\n");
    out.push_str("    else\n");
    out.push_str(
        "      IFS= read -r slurm_version < <(scontrol --version 2>/dev/null || true) || true\n",
    );
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  slurm_version=$(trim_whitespace \"$slurm_version\")\n");
    out.push_str("  runtime_backend=\"${RUNTIME_BACKEND_NAME:-unknown}\"\n");
    out.push_str("  runtime_version=\"\"\n");
    out.push_str("  case \"$runtime_backend\" in\n");
    out.push_str("    pyxis)\n");
    out.push_str("      if command -v enroot >/dev/null 2>&1; then\n");
    out.push_str(
        "        IFS= read -r runtime_version < <(enroot version 2>/dev/null || true) || true\n",
    );
    out.push_str("      fi\n");
    out.push_str("      ;;\n");
    out.push_str("    apptainer)\n");
    out.push_str("      if command -v apptainer >/dev/null 2>&1; then\n");
    out.push_str("        IFS= read -r runtime_version < <(apptainer --version 2>/dev/null || true) || true\n");
    out.push_str("      fi\n");
    out.push_str("      ;;\n");
    out.push_str("    singularity)\n");
    out.push_str("      if command -v singularity >/dev/null 2>&1; then\n");
    out.push_str("        IFS= read -r runtime_version < <(singularity --version 2>/dev/null || true) || true\n");
    out.push_str("      fi\n");
    out.push_str("      ;;\n");
    out.push_str("  esac\n");
    out.push_str("  runtime_version=$(trim_whitespace \"$runtime_version\")\n");
    out.push_str("  local gpu_output=\"\"\n");
    out.push_str("  if command -v nvidia-smi >/dev/null 2>&1; then\n");
    out.push_str("    if (( has_timeout == 1 )); then\n");
    out.push_str("      gpu_output=$(timeout 10 nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits 2>/dev/null) || gpu_output=\"\"\n");
    out.push_str("    else\n");
    out.push_str("      gpu_output=$(nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits 2>/dev/null) || gpu_output=\"\"\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  {\n");
    out.push_str("    printf '{\\n'\n");
    out.push_str("    printf '  \"schema_version\": 1,\\n'\n");
    out.push_str("    printf '  \"captured_at_unix\": %s,\\n' \"$captured_at\"\n");
    out.push_str("    printf '  \"nodelist\": %s,\\n' \"$(json_string_or_null \"$nodelist\")\"\n");
    out.push_str("    printf '  \"node_count\": %s,\\n' \"$node_count\"\n");
    out.push_str(
        "    printf '  \"primary_node\": %s,\\n' \"$(json_string_or_null \"$primary_node\")\"\n",
    );
    out.push_str("    printf '  \"kernel\": %s,\\n' \"$(json_string_or_null \"$kernel\")\"\n");
    out.push_str("    printf '  \"arch\": %s,\\n' \"$(json_string_or_null \"$arch\")\"\n");
    out.push_str(
        "    printf '  \"slurm_version\": %s,\\n' \"$(json_string_or_null \"$slurm_version\")\"\n",
    );
    out.push_str("    printf '  \"runtime_backend\": %s,\\n' \"$(json_string_or_null \"$runtime_backend\")\"\n");
    out.push_str("    printf '  \"runtime_version\": %s,\\n' \"$(json_string_or_null \"$runtime_version\")\"\n");
    out.push_str("    printf '  \"gpus\": ['\n");
    out.push_str("    local first_gpu=1\n");
    out.push_str("    local gpu_line raw_name raw_driver raw_mem gpu_name gpu_driver gpu_mem\n");
    out.push_str("    if [[ -n \"$gpu_output\" ]]; then\n");
    out.push_str("      while IFS= read -r gpu_line; do\n");
    out.push_str("        [[ -z \"$(trim_whitespace \"$gpu_line\")\" ]] && continue\n");
    out.push_str("        IFS=',' read -r raw_name raw_driver raw_mem _extra <<< \"$gpu_line\"\n");
    out.push_str("        gpu_name=$(trim_whitespace \"${raw_name:-}\")\n");
    out.push_str("        gpu_driver=$(trim_whitespace \"${raw_driver:-}\")\n");
    out.push_str("        gpu_mem=$(trim_whitespace \"${raw_mem:-}\")\n");
    out.push_str("        if [[ -z \"$gpu_name\" || -z \"$gpu_driver\" || ! \"$gpu_mem\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("          continue\n");
    out.push_str("        fi\n");
    out.push_str("        if (( first_gpu == 0 )); then\n");
    out.push_str("          printf ','\n");
    out.push_str("        fi\n");
    out.push_str(
        "        printf '\\n    {\"name\":%s,\"driver_version\":%s,\"memory_total_mib\":%s}' \\\n",
    );
    out.push_str("          \"$(json_string_or_null \"$gpu_name\")\" \\\n");
    out.push_str("          \"$(json_string_or_null \"$gpu_driver\")\" \\\n");
    out.push_str("          \"$(json_number_or_null \"$gpu_mem\")\"\n");
    out.push_str("        first_gpu=0\n");
    out.push_str("      done <<< \"$gpu_output\"\n");
    out.push_str("    fi\n");
    out.push_str("    if (( first_gpu == 0 )); then\n");
    out.push_str("      printf '\\n  '\n");
    out.push_str("    fi\n");
    out.push_str("    printf ']\\n}\\n'\n");
    out.push_str("  } > \"$tmp_host\"\n");
    out.push_str("  mv \"$tmp_host\" \"$HOST_FACTS_FILE\"\n");
    out.push_str("}\n\n");
}
