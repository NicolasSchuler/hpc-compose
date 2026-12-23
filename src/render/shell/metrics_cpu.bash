# Sampled host CPU utilization (/proc/stat delta), shared verbatim between the
# batch sampler and the self-contained per-node fanout script.

emit_cpu_sample_row() {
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
    if [[ "$prev_total" =~ ^[0-9]+$ && "$prev_idle" =~ ^[0-9]+$ ]]; then
      local dt=$(( 10#$total - 10#$prev_total ))
      local di=$(( 10#$idle_all - 10#$prev_idle ))
      if (( dt > 0 )); then
        local busy=$((dt - di))
        if (( busy <= 0 )); then
          util="0.0"
        elif (( busy >= dt )); then
          util="100.0"
        else
          # Pure-Bash half-up rounded tenths of a percent (zero awk fork).
          local tenths=$(( (busy * 1000 + dt / 2) / dt ))
          if (( tenths > 1000 )); then tenths=1000; fi
          printf -v util '%d.%d' $(( tenths / 10 )) $(( tenths % 10 ))
        fi
      fi
    fi
  fi
  printf '%s %s\n' "$total" "$idle_all" > "$state_file"
  local load=""
  if [[ -r "$loadavg_path" ]]; then
    read -r load _ < "$loadavg_path" || load=""
  fi
  local j_ts="" j_node="" j_util="" j_cores="" j_load=""
  json_escape_into j_ts "$sampled_at"
  json_string_or_null_into j_node "$node"
  json_number_or_null_into j_util "$util"
  json_number_or_null_into j_cores "$cores"
  json_number_or_null_into j_load "$load"
  printf '{"sampled_at":"%s","node":%s,"cpu_util_pct":%s,"core_count":%s,"loadavg_1m":%s}\n' \
    "$j_ts" "$j_node" "$j_util" "$j_cores" "$j_load" >> "$output_file"
  return 0
}
