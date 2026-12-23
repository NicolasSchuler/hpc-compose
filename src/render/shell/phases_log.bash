# Bounded incremental log-trigger poller for slurm.phases.

poll_phase_logs() {
  local now=$1
  local not_before=$2
  (( ${#SERVICE_NAMES[@]} > 0 )) || return 0
  local s_idx
  for s_idx in "${!SERVICE_NAMES[@]}"; do
    local svc=${SERVICE_NAMES[s_idx]}
    local logfile=${SERVICE_LOG_PATHS[s_idx]:-}
    [[ -n "$logfile" && -f "$logfile" ]] || continue
    local any_eligible=0
    local has_inactive_exit=0
    local -a grep_args=()
    local i
    for i in "${!PHASE_NAMES[@]}"; do
      local enter_armed=0
      if [[ "${PHASE_ENTER_KIND[i]}" == "log" && "${PHASE_ENTER_SVC[i]}" == "$svc" && "${PHASE_ENTER_DISARMED[i]:-0}" == "0" ]]; then
        any_eligible=1
        enter_armed=1
        grep_args+=(-e "${PHASE_ENTER_ARG[i]}")
      fi
      if [[ "${PHASE_EXIT_KIND[i]}" == "log" && "${PHASE_EXIT_SVC[i]}" == "$svc" && "${PHASE_EXIT_DISARMED[i]:-0}" == "0" ]]; then
        if [[ "${PHASE_ACTIVE[i]:-0}" == "1" ]]; then
          any_eligible=1
          grep_args+=(-e "${PHASE_EXIT_ARG[i]}")
        else
          has_inactive_exit=1
          if (( enter_armed == 1 )); then
            grep_args+=(-e "${PHASE_EXIT_ARG[i]}")
          fi
        fi
      fi
    done
    if (( any_eligible == 0 )); then
      if (( has_inactive_exit == 1 )); then
        local cur_size=""
        cur_size=$(wc -c < "$logfile" 2>/dev/null | tr -d '[:space:]') || continue
        if [[ "$cur_size" =~ ^[0-9]+$ ]]; then
          PHASE_LOG_OFFSETS["$svc"]=$cur_size
        fi
      fi
      continue
    fi
    local offset=${PHASE_LOG_OFFSETS["$svc"]:-0}
    local size=""
    size=$(wc -c < "$logfile" 2>/dev/null | tr -d '[:space:]') || continue
    [[ "$size" =~ ^[0-9]+$ ]] || continue
    if (( size < offset )); then
      offset=0
    fi
    (( size > offset )) || continue
    [[ -n "${PHASES_DIR:-}" ]] || continue
    [[ -d "$PHASES_DIR" ]] || mkdir -p "$PHASES_DIR" 2>/dev/null || continue
    local max_scan_bytes=262144
    local max_chunks=16
    local chunks=0
    local tmp_chunk="$PHASES_DIR/.logscan.${BASHPID:-$$}.tmp"
    while (( offset < size && chunks < max_chunks )); do
      chunks=$(( chunks + 1 ))
      local chunk_len=$(( size - offset ))
      if (( chunk_len > max_scan_bytes )); then
        chunk_len=$max_scan_bytes
      fi
      head -c "$chunk_len" < <(tail -c +$(( offset + 1 )) "$logfile" 2>/dev/null) | tr '\r' '\n' > "$tmp_chunk" 2>/dev/null || {
        rm -f "$tmp_chunk" 2>/dev/null || true
        break
      }
      local last_char=""
      last_char=$(tail -c 1 "$tmp_chunk" 2>/dev/null | wc -l | tr -d '[:space:]') || {
        rm -f "$tmp_chunk" 2>/dev/null || true
        break
      }
      local scan_bytes=$chunk_len
      local reached_partial_eof=0
      if [[ "$last_char" != "1" ]]; then
        local tail_partial=""
        tail_partial=$(tail -n 1 "$tmp_chunk" 2>/dev/null | wc -c | tr -d '[:space:]') || {
          rm -f "$tmp_chunk" 2>/dev/null || true
          break
        }
        if [[ "$tail_partial" =~ ^[0-9]+$ ]] && (( tail_partial < chunk_len )); then
          scan_bytes=$(( chunk_len - tail_partial ))
          if (( chunk_len < max_scan_bytes )); then
            reached_partial_eof=1
          fi
          if ! head -c "$scan_bytes" "$tmp_chunk" > "${tmp_chunk}.trim" 2>/dev/null || ! mv "${tmp_chunk}.trim" "$tmp_chunk" 2>/dev/null; then
            rm -f "$tmp_chunk" "${tmp_chunk}.trim" 2>/dev/null || true
            break
          fi
        elif (( chunk_len < max_scan_bytes )); then
          rm -f "$tmp_chunk" 2>/dev/null || true
          break
        fi
      fi
      offset=$(( offset + scan_bytes ))
      PHASE_LOG_OFFSETS["$svc"]=$offset
      if LC_ALL=C grep -aE -q "${grep_args[@]}" -- "$tmp_chunk" 2>/dev/null; then
        local line
        while IFS= read -r line; do
          [[ -n "$line" ]] || continue
          [[ "$line" == "[hpc-compose] "* ]] && continue
          for i in "${!PHASE_NAMES[@]}"; do
            if [[ "${PHASE_EXIT_KIND[i]}" == "log" && "${PHASE_EXIT_SVC[i]}" == "$svc" && "${PHASE_ACTIVE[i]:-0}" == "1" && "${PHASE_EXIT_DISARMED[i]:-0}" == "0" ]]; then
              if LC_ALL=C grep -aE -q -e "${PHASE_EXIT_ARG[i]}" <<< "$line"; then
                phase_exit_idx "$i" "$svc" "log" "$now" "$not_before" 0
              fi
            fi
          done
          for i in "${!PHASE_NAMES[@]}"; do
            if [[ "${PHASE_ENTER_KIND[i]}" == "log" && "${PHASE_ENTER_SVC[i]}" == "$svc" && "${PHASE_ENTER_DISARMED[i]:-0}" == "0" ]]; then
              if LC_ALL=C grep -aE -q -e "${PHASE_ENTER_ARG[i]}" <<< "$line"; then
                phase_enter_idx "$i" "$svc" "log" "$now" "$not_before"
              fi
            fi
          done
        done < <(LC_ALL=C grep -aE "${grep_args[@]}" -- "$tmp_chunk" 2>/dev/null || true)
      fi
      rm -f "$tmp_chunk" 2>/dev/null || true
      (( reached_partial_eof == 0 )) || break
    done
  done
}
