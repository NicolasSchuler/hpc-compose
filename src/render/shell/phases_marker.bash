# Marker-file poller for slurm.phases (`$PHASES_DIR/*.jsonl`).

poll_phase_markers() {
  local now=$1
  local not_before=$2
  [[ -d "${PHASES_DIR:-}" ]] || return 0
  local shopt_state
  shopt_state=$(shopt -p nullglob || true)
  shopt -s nullglob
  local -a marker_files=("$PHASES_DIR"/*.jsonl)
  eval "$shopt_state"
  (( ${#marker_files[@]} > 0 )) || return 0
  local -a pending_markers=()
  local fidx
  for fidx in "${!marker_files[@]}"; do
    local mfile=${marker_files[fidx]}
    [[ -f "$mfile" ]] || continue
    local seen=${PHASE_MARKER_LINES["$mfile"]:-0}
    local total=""
    total=$(wc -l < "$mfile" 2>/dev/null | tr -d '[:space:]') || continue
    [[ "$total" =~ ^[0-9]+$ ]] || continue
    (( total > seen )) || continue
    local parsed_output=""
    parsed_output=$(LC_ALL=C awk -v fidx="$fidx" -v start_line="$(( seen + 1 ))" -v max_line="$total" 'NR < start_line { next }
NR > max_line { exit }
{
  s = $0
  sub(/^[ \t\r]+/, "", s)
  sub(/[ \t\r]+$/, "", s)
  n = length(s)
  if (n < 2 || substr(s, 1, 1) != "{" || substr(s, n, 1) != "}") next
  pos = 2
  m_phase = ""; m_event = ""; m_ts = ""
  ok = 1
  while (pos < n) {
    while (pos < n && index(" \t\r,", substr(s, pos, 1)) > 0) pos++
    if (pos >= n) break
    if (substr(s, pos, 1) != "\"") { ok = 0; break }
    pos++
    key = ""
    closed = 0
    while (pos < n) {
      c = substr(s, pos, 1)
      if (c == "\\") {
        if (pos + 1 >= n) { ok = 0; break }
        key = key substr(s, pos + 1, 1)
        pos += 2
      } else if (c == "\"") {
        pos++
        closed = 1
        break
      } else {
        key = key c
        pos++
      }
    }
    if (!ok || !closed) { ok = 0; break }
    while (pos < n && index(" \t\r", substr(s, pos, 1)) > 0) pos++
    if (pos >= n || substr(s, pos, 1) != ":") { ok = 0; break }
    pos++
    while (pos < n && index(" \t\r", substr(s, pos, 1)) > 0) pos++
    if (pos >= n) { ok = 0; break }
    vc = substr(s, pos, 1)
    if (vc == "\"") {
      pos++
      val = ""
      closed = 0
      while (pos < n) {
        c = substr(s, pos, 1)
        if (c == "\\") {
          if (pos + 1 >= n) { ok = 0; break }
          val = val substr(s, pos + 1, 1)
          pos += 2
        } else if (c == "\"") {
          pos++
          closed = 1
          break
        } else {
          val = val c
          pos++
        }
      }
      if (!ok || !closed) { ok = 0; break }
      if (key == "phase" && val ~ /^[A-Za-z0-9_-]+$/) m_phase = val
      else if (key == "event" && (val == "enter" || val == "exit")) m_event = val
    } else if (vc == "{" || vc == "[") {
      depth = 1
      in_str = 0
      pos++
      while (pos < n && depth > 0) {
        c = substr(s, pos, 1)
        if (in_str) {
          if (c == "\\") { pos += 2; continue }
          if (c == "\"") in_str = 0
        } else {
          if (c == "\"") in_str = 1
          else if (c == "{" || c == "[") depth++
          else if (c == "}" || c == "]") depth--
        }
        pos++
      }
      if (depth != 0) { ok = 0; break }
    } else {
      vstart = pos
      while (pos < n && index(", \t\r}", substr(s, pos, 1)) == 0) pos++
      val = substr(s, vstart, pos - vstart)
      if (key == "ts_unix" && val ~ /^[0-9]+$/) m_ts = val
    }
  }
  if (ok && m_phase != "" && m_event != "") {
    printf "%d %d %s %s %s\n", fidx, NR, m_phase, m_event, (m_ts != "" ? m_ts : "-")
  }
}' "$mfile" 2>/dev/null) || continue
    PHASE_MARKER_LINES["$mfile"]=$total
    [[ -n "$parsed_output" ]] || continue
    local rec_fidx rec_lno rec_phase rec_event rec_raw_ts
    while read -r rec_fidx rec_lno rec_phase rec_event rec_raw_ts; do
      [[ -n "$rec_phase" && -n "$rec_event" ]] || continue
      local m_ts=$now
      if [[ "$rec_raw_ts" =~ ^[0-9]+$ ]]; then
        local trimmed_ts=${rec_raw_ts#"${rec_raw_ts%%[!0]*}"}
        [[ -n "$trimmed_ts" ]] || trimmed_ts=0
        if (( ${#trimmed_ts} <= 18 )); then
          local parsed_ts=$(( 10#$trimmed_ts ))
          if (( parsed_ts < not_before )); then
            m_ts=$not_before
          elif (( parsed_ts > now )); then
            m_ts=$now
          else
            m_ts=$parsed_ts
          fi
        fi
      fi
      pending_markers+=("$m_ts $rec_fidx $rec_lno $rec_phase $rec_event")
    done <<< "$parsed_output"
  done
  (( ${#pending_markers[@]} > 0 )) || return 0
  local ev_ts ev_fidx _ev_lno ev_phase ev_event
  while read -r ev_ts ev_fidx _ev_lno ev_phase ev_event; do
    local ev_mfile=${marker_files[ev_fidx]}
    local stem=${ev_mfile##*/}
    stem=${stem%.jsonl}
    local i
    for i in "${!PHASE_NAMES[@]}"; do
      [[ "${PHASE_NAMES[i]}" == "$ev_phase" ]] || continue
      if [[ "$ev_event" == "enter" && "${PHASE_ENTER_KIND[i]}" == "marker" && "${PHASE_ENTER_DISARMED[i]:-0}" == "0" ]]; then
        if [[ -z "${PHASE_ENTER_SVC_TOKEN[i]}" || "${PHASE_ENTER_SVC_TOKEN[i]}" == "$stem" ]]; then
          phase_enter_idx "$i" "${PHASE_ENTER_SVC[i]}" "marker" "$ev_ts" "$not_before"
        fi
      elif [[ "$ev_event" == "exit" && "${PHASE_ACTIVE[i]:-0}" == "1" && "${PHASE_EXIT_DISARMED[i]:-0}" == "0" ]]; then
        if [[ "${PHASE_EXIT_KIND[i]}" == "marker" || ( -z "${PHASE_EXIT_KIND[i]}" && "${PHASE_ENTER_KIND[i]}" == "marker" ) ]]; then
          local req_tok="" exit_svc=""
          if [[ -z "${PHASE_EXIT_KIND[i]}" ]]; then
            req_tok=${PHASE_ENTER_SVC_TOKEN[i]}
            exit_svc=${PHASE_ENTER_SVC[i]}
          else
            req_tok=${PHASE_EXIT_SVC_TOKEN[i]}
            exit_svc=${PHASE_EXIT_SVC[i]}
          fi
          if [[ -z "$req_tok" || "$req_tok" == "$stem" ]]; then
            phase_exit_idx "$i" "$exit_svc" "marker" "$ev_ts" "$not_before" 0
          fi
        fi
      fi
    done
  done < <(printf '%s\n' "${pending_markers[@]}" | LC_ALL=C sort -k1,1n -k2,2n -k3,3n)
}
