//! Layer-0 render leaf emitting an always-on allowlisted `host.json` writer.
//!
//! Captures strictly redaction-safe hardware and runtime facts (never GPU
//! UUIDs/serials, user environment variables, or credentials) regardless of
//! whether `x-slurm.metrics` is enabled.

pub(super) fn render_host_facts_helpers(out: &mut String) {
    out.push_str("write_host_facts() {\n");
    out.push_str("  local tmp_host=\"$HOST_FACTS_FILE.tmp.${BASHPID:-$$}\"\n");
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
    out.push_str("  local gpu_vendor=\"\"\n");
    out.push_str("  if command -v nvidia-smi >/dev/null 2>&1; then\n");
    out.push_str("    if (( has_timeout == 1 )); then\n");
    out.push_str("      gpu_output=$(timeout 10 nvidia-smi --query-gpu=name,driver_version,memory.total,mig.mode.current --format=csv,noheader,nounits 2>/dev/null) || gpu_output=\"\"\n");
    out.push_str("      if [[ -z \"$gpu_output\" ]]; then\n");
    out.push_str("        gpu_output=$(timeout 10 nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits 2>/dev/null) || gpu_output=\"\"\n");
    out.push_str("      fi\n");
    out.push_str("    else\n");
    out.push_str("      gpu_output=$(nvidia-smi --query-gpu=name,driver_version,memory.total,mig.mode.current --format=csv,noheader,nounits 2>/dev/null) || gpu_output=\"\"\n");
    out.push_str("      if [[ -z \"$gpu_output\" ]]; then\n");
    out.push_str("        gpu_output=$(nvidia-smi --query-gpu=name,driver_version,memory.total --format=csv,noheader,nounits 2>/dev/null) || gpu_output=\"\"\n");
    out.push_str("      fi\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ -n \"$gpu_output\" ]]; then\n");
    out.push_str("      gpu_vendor=\"nvidia\"\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  local amd_gpu_rows=\"\"\n");
    out.push_str("  if [[ -z \"$gpu_vendor\" ]] && command -v python3 >/dev/null 2>&1; then\n");
    out.push_str("    if command -v amd-smi >/dev/null 2>&1; then\n");
    out.push_str("      local amd_raw=\"\"\n");
    out.push_str("      if (( has_timeout == 1 )); then\n");
    out.push_str(
        "        amd_raw=$(timeout 10 amd-smi static --json 2>/dev/null) || amd_raw=\"\"\n",
    );
    out.push_str("      else\n");
    out.push_str("        amd_raw=$(amd-smi static --json 2>/dev/null) || amd_raw=\"\"\n");
    out.push_str("      fi\n");
    out.push_str("      if [[ -n \"$amd_raw\" ]]; then\n");
    out.push_str("        amd_gpu_rows=$(printf '%s' \"$amd_raw\" | python3 -c '\n");
    out.push_str("import json, sys\n");
    out.push_str("def pick_mem_mib(vram):\n");
    out.push_str("    if not isinstance(vram, dict): return \"\"\n");
    out.push_str("    sz = vram.get(\"size\")\n");
    out.push_str("    if isinstance(sz, dict):\n");
    out.push_str("        val = sz.get(\"value\")\n");
    out.push_str("        unit = str(sz.get(\"unit\", \"MB\")).strip().upper()\n");
    out.push_str("        if isinstance(val, (int, float)):\n");
    out.push_str("            if unit in (\"GB\", \"GIB\"): return str(int(round(val * 1024)))\n");
    out.push_str("            if unit == \"B\": return str(int(val // (1024 * 1024)))\n");
    out.push_str("            return str(int(round(val)))\n");
    out.push_str("    elif isinstance(sz, (int, float)):\n");
    out.push_str("        return str(int(round(sz)))\n");
    out.push_str("    return \"\"\n");
    out.push_str("try:\n");
    out.push_str("    data = json.load(sys.stdin)\n");
    out.push_str("except Exception:\n");
    out.push_str("    sys.exit(0)\n");
    out.push_str("items = data.get(\"gpu_data\", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])\n");
    out.push_str("for item in items:\n");
    out.push_str("    if not isinstance(item, dict): continue\n");
    out.push_str("    asic = item.get(\"asic\") if isinstance(item.get(\"asic\"), dict) else {}\n");
    out.push_str(
        "    board = item.get(\"board\") if isinstance(item.get(\"board\"), dict) else {}\n",
    );
    out.push_str(
        "    drv = item.get(\"driver\") if isinstance(item.get(\"driver\"), dict) else {}\n",
    );
    out.push_str("    name = str(asic.get(\"market_name\") or asic.get(\"name\") or board.get(\"product_name\") or item.get(\"market_name\") or \"\").strip()\n");
    out.push_str(
        "    driver = str(drv.get(\"version\") or item.get(\"driver_version\") or \"\").strip()\n",
    );
    out.push_str("    mem = pick_mem_mib(item.get(\"vram\"))\n");
    out.push_str("    if name:\n");
    out.push_str("        print(\"\\x1f\".join([name.replace(\"\\x1f\", \" \"), driver.replace(\"\\x1f\", \" \"), mem]))\n");
    out.push_str("' 2>/dev/null || true)\n");
    out.push_str("      fi\n");
    out.push_str("    fi\n");
    out.push_str(
        "    if [[ -z \"$amd_gpu_rows\" ]] && command -v rocm-smi >/dev/null 2>&1; then\n",
    );
    out.push_str("      local rocm_raw=\"\"\n");
    out.push_str("      if (( has_timeout == 1 )); then\n");
    out.push_str("        rocm_raw=$(timeout 10 rocm-smi --showproductname --showdriverversion --showmeminfo vram --json 2>/dev/null) || rocm_raw=\"\"\n");
    out.push_str("      else\n");
    out.push_str("        rocm_raw=$(rocm-smi --showproductname --showdriverversion --showmeminfo vram --json 2>/dev/null) || rocm_raw=\"\"\n");
    out.push_str("      fi\n");
    out.push_str("      if [[ -n \"$rocm_raw\" ]]; then\n");
    out.push_str("        amd_gpu_rows=$(printf '%s' \"$rocm_raw\" | python3 -c '\n");
    out.push_str("import json, sys\n");
    out.push_str("def ci_get(d, *names):\n");
    out.push_str("    low = {k.lower(): v for k, v in d.items()}\n");
    out.push_str("    for n in names:\n");
    out.push_str("        if n.lower() in low and str(low[n.lower()]).strip():\n");
    out.push_str("            return str(low[n.lower()]).strip()\n");
    out.push_str("    return \"\"\n");
    out.push_str("try:\n");
    out.push_str("    data = json.load(sys.stdin)\n");
    out.push_str("except Exception:\n");
    out.push_str("    sys.exit(0)\n");
    out.push_str("if not isinstance(data, dict): sys.exit(0)\n");
    out.push_str(
        "sys_block = data.get(\"system\") if isinstance(data.get(\"system\"), dict) else {}\n",
    );
    out.push_str("sys_driver = ci_get(sys_block, \"Driver version\")\n");
    out.push_str("for key in sorted(data.keys()):\n");
    out.push_str("    if not key.lower().startswith(\"card\"): continue\n");
    out.push_str("    card = data.get(key)\n");
    out.push_str("    if not isinstance(card, dict): continue\n");
    out.push_str("    name = ci_get(card, \"Card Series\", \"Card Model\", \"Product Name\", \"Device Name\")\n");
    out.push_str("    driver = ci_get(card, \"Driver version\") or sys_driver\n");
    out.push_str("    mem_b = ci_get(card, \"VRAM Total Memory (B)\")\n");
    out.push_str("    mem = \"\"\n");
    out.push_str("    if mem_b:\n");
    out.push_str("        try:\n");
    out.push_str("            mem = str(int(float(mem_b)) // (1024 * 1024))\n");
    out.push_str("        except Exception:\n");
    out.push_str("            mem = \"\"\n");
    out.push_str("    if name:\n");
    out.push_str("        print(\"\\x1f\".join([name.replace(\"\\x1f\", \" \"), driver.replace(\"\\x1f\", \" \"), mem]))\n");
    out.push_str("' 2>/dev/null || true)\n");
    out.push_str("      fi\n");
    out.push_str("    fi\n");
    out.push_str("    if [[ -n \"$amd_gpu_rows\" ]]; then\n");
    out.push_str("      gpu_vendor=\"amd\"\n");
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
    out.push_str("    local gpu_line raw_name raw_driver raw_mem raw_mig_mode gpu_name gpu_driver gpu_mem gpu_mig_mode\n");
    out.push_str("    if [[ \"$gpu_vendor\" == \"nvidia\" && -n \"$gpu_output\" ]]; then\n");
    out.push_str("      while IFS= read -r gpu_line; do\n");
    out.push_str("        [[ -z \"$(trim_whitespace \"$gpu_line\")\" ]] && continue\n");
    out.push_str("        raw_name=\"\"; raw_driver=\"\"; raw_mem=\"\"; raw_mig_mode=\"\"\n");
    out.push_str("        IFS=',' read -r raw_name raw_driver raw_mem raw_mig_mode _extra <<< \"$gpu_line\"\n");
    out.push_str("        gpu_name=$(trim_whitespace \"${raw_name:-}\")\n");
    out.push_str("        gpu_driver=$(trim_whitespace \"${raw_driver:-}\")\n");
    out.push_str("        gpu_mem=$(trim_whitespace \"${raw_mem:-}\")\n");
    out.push_str("        gpu_mig_mode=$(trim_whitespace \"${raw_mig_mode:-}\")\n");
    out.push_str("        if [[ -z \"$gpu_name\" || -z \"$gpu_driver\" ]]; then\n");
    out.push_str("          continue\n");
    out.push_str("        fi\n");
    out.push_str("        if [[ ! \"$gpu_mem\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("          gpu_mem=\"\"\n");
    out.push_str("        fi\n");
    out.push_str("        case \"$gpu_mig_mode\" in\n");
    out.push_str("          \"\"|\"[N/A]\"|\"N/A\"|\"[Not Supported]\"|\"Not Supported\") gpu_mig_mode=\"\" ;;\n");
    out.push_str("        esac\n");
    out.push_str("        if (( first_gpu == 0 )); then\n");
    out.push_str("          printf ','\n");
    out.push_str("        fi\n");
    out.push_str(
        "        printf '\\n    {\"vendor\":\"nvidia\",\"name\":%s,\"driver_version\":%s,\"memory_total_mib\":%s,\"mig_mode\":%s}' \\\n",
    );
    out.push_str("          \"$(json_string_or_null \"$gpu_name\")\" \\\n");
    out.push_str("          \"$(json_string_or_null \"$gpu_driver\")\" \\\n");
    out.push_str("          \"$(json_number_or_null \"$gpu_mem\")\" \\\n");
    out.push_str("          \"$(json_string_or_null \"$gpu_mig_mode\")\"\n");
    out.push_str("        first_gpu=0\n");
    out.push_str("      done <<< \"$gpu_output\"\n");
    out.push_str("    elif [[ \"$gpu_vendor\" == \"amd\" && -n \"$amd_gpu_rows\" ]]; then\n");
    out.push_str("      while IFS=$'\\x1f' read -r raw_name raw_driver raw_mem; do\n");
    out.push_str("        gpu_name=$(trim_whitespace \"${raw_name:-}\")\n");
    out.push_str("        gpu_driver=$(trim_whitespace \"${raw_driver:-}\")\n");
    out.push_str("        gpu_mem=$(trim_whitespace \"${raw_mem:-}\")\n");
    out.push_str("        [[ -z \"$gpu_name\" ]] && continue\n");
    out.push_str("        if [[ ! \"$gpu_mem\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("          gpu_mem=\"\"\n");
    out.push_str("        fi\n");
    out.push_str("        if (( first_gpu == 0 )); then\n");
    out.push_str("          printf ','\n");
    out.push_str("        fi\n");
    out.push_str(
        "        printf '\\n    {\"vendor\":\"amd\",\"name\":%s,\"driver_version\":%s,\"memory_total_mib\":%s}' \\\n",
    );
    out.push_str("          \"$(json_string_or_null \"$gpu_name\")\" \\\n");
    out.push_str("          \"$(json_string_or_null \"$gpu_driver\")\" \\\n");
    out.push_str("          \"$(json_number_or_null \"$gpu_mem\")\"\n");
    out.push_str("        first_gpu=0\n");
    out.push_str("      done <<< \"$amd_gpu_rows\"\n");
    out.push_str("    fi\n");
    out.push_str("    if (( first_gpu == 0 )); then\n");
    out.push_str("      printf '\\n  '\n");
    out.push_str("    fi\n");
    out.push_str("    printf ']\\n}\\n'\n");
    out.push_str("  } > \"$tmp_host\"\n");
    out.push_str("  mv \"$tmp_host\" \"$HOST_FACTS_FILE\"\n");
    out.push_str("}\n\n");
}
