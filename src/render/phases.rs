//! Rendered Bash supervisor phase engine for declarative `x-slurm.phases`.
//!
//! Only emitted when `ScriptFeatures::phases_enabled` is `true`, keeping
//! scripts without `x-slurm.phases` compact. Emits strictly redacted
//! `phase.entered`, `phase.exited`, `phase.overrun`, and `phase.too_short`
//! events into `events.jsonl` (never storing raw matched log text).

use super::text::bash_array_literal;
use crate::domain::service_token;
use crate::runtime_plan::RuntimePlan;
use crate::spec::PhaseTriggerSpec;

pub(super) fn render_phase_helpers(out: &mut String, plan: &RuntimePlan) {
    let phases = &plan.slurm.phases;
    let names: Vec<String> = phases.iter().map(|p| p.name.clone()).collect();
    let tracks: Vec<String> = phases
        .iter()
        .map(|p| p.effective_track().to_string())
        .collect();
    let repeat: Vec<String> = phases
        .iter()
        .map(|p| if p.repeat { "1" } else { "0" }.to_string())
        .collect();
    let min_seconds: Vec<String> = phases
        .iter()
        .map(|p| p.min_seconds().unwrap_or(0).to_string())
        .collect();
    let warn_after_seconds: Vec<String> = phases
        .iter()
        .map(|p| p.warn_after_seconds().unwrap_or(0).to_string())
        .collect();

    let mut enter_kind = Vec::with_capacity(phases.len());
    let mut enter_svc = Vec::with_capacity(phases.len());
    let mut enter_svc_token = Vec::with_capacity(phases.len());
    let mut enter_arg = Vec::with_capacity(phases.len());
    let mut exit_kind = Vec::with_capacity(phases.len());
    let mut exit_svc = Vec::with_capacity(phases.len());
    let mut exit_svc_token = Vec::with_capacity(phases.len());
    let mut exit_arg = Vec::with_capacity(phases.len());

    let mut has_marker_trigger = false;
    let mut has_log_trigger = false;

    for phase in phases {
        let (ek, es, et, ea) = encode_trigger(&phase.enter);
        if ek == "marker" {
            has_marker_trigger = true;
        } else if ek == "log" {
            has_log_trigger = true;
        }
        enter_kind.push(ek);
        enter_svc.push(es);
        enter_svc_token.push(et);
        enter_arg.push(ea);

        if let Some(exit) = &phase.exit {
            let (xk, xs, xt, xa) = encode_trigger(exit);
            if xk == "marker" {
                has_marker_trigger = true;
            } else if xk == "log" {
                has_log_trigger = true;
            }
            exit_kind.push(xk);
            exit_svc.push(xs);
            exit_svc_token.push(xt);
            exit_arg.push(xa);
        } else {
            exit_kind.push(String::new());
            exit_svc.push(String::new());
            exit_svc_token.push(String::new());
            exit_arg.push(String::new());
        }
    }

    let zeros: Vec<String> = vec!["0".to_string(); phases.len()];
    let empties: Vec<String> = vec![String::new(); phases.len()];

    out.push_str(&format!("PHASE_NAMES={}\n", bash_array_literal(&names)));
    out.push_str(&format!("PHASE_TRACKS={}\n", bash_array_literal(&tracks)));
    out.push_str(&format!("PHASE_REPEAT={}\n", bash_array_literal(&repeat)));
    out.push_str(&format!(
        "PHASE_MIN_SECONDS={}\n",
        bash_array_literal(&min_seconds)
    ));
    out.push_str(&format!(
        "PHASE_WARN_AFTER_SECONDS={}\n",
        bash_array_literal(&warn_after_seconds)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_KIND={}\n",
        bash_array_literal(&enter_kind)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_SVC={}\n",
        bash_array_literal(&enter_svc)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_SVC_TOKEN={}\n",
        bash_array_literal(&enter_svc_token)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_ARG={}\n",
        bash_array_literal(&enter_arg)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_KIND={}\n",
        bash_array_literal(&exit_kind)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_SVC={}\n",
        bash_array_literal(&exit_svc)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_SVC_TOKEN={}\n",
        bash_array_literal(&exit_svc_token)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_ARG={}\n",
        bash_array_literal(&exit_arg)
    ));
    out.push_str(&format!("PHASE_ACTIVE={}\n", bash_array_literal(&zeros)));
    out.push_str(&format!("PHASE_COUNT={}\n", bash_array_literal(&zeros)));
    out.push_str(&format!(
        "PHASE_ENTERED_AT={}\n",
        bash_array_literal(&empties)
    ));
    out.push_str(&format!(
        "PHASE_OVERRUN_EMITTED={}\n",
        bash_array_literal(&zeros)
    ));
    out.push_str(&format!(
        "PHASE_ENTER_DISARMED={}\n",
        bash_array_literal(&zeros)
    ));
    out.push_str(&format!(
        "PHASE_EXIT_DISARMED={}\n",
        bash_array_literal(&zeros)
    ));
    out.push_str("PHASE_LAST_POLL_UNIX=\"\"\n");
    if has_marker_trigger {
        out.push_str("declare -A PHASE_MARKER_LINES=()\n");
    }
    if has_log_trigger {
        out.push_str("declare -A PHASE_LOG_OFFSETS=()\n");
    }
    out.push('\n');

    out.push_str("append_phase_event() {\n");
    out.push_str("  [[ \"${BASHPID:-$$}\" == \"${SUPERVISOR_PID:-}\" ]] || return 0\n");
    out.push_str("  [[ -n \"${EVENTS_FILE:-}\" ]] || return 0\n");
    out.push_str("  local kind=$1\n");
    out.push_str("  local ts_unix=$2\n");
    out.push_str("  local service=${3:-}\n");
    out.push_str("  local extra_json=${4:-}\n");
    out.push_str("  EVENT_SEQ=$(( ${EVENT_SEQ:-0} + 1 ))\n");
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

    out.push_str("phase_exit_idx() {\n");
    out.push_str("  local idx=$1\n");
    out.push_str("  local svc=${2:-}\n");
    out.push_str("  local trigger_type=${3:-implicit}\n");
    out.push_str("  local ts_unix=$4\n");
    out.push_str("  local not_before=${5:-}\n");
    out.push_str("  local suppress_too_short=${6:-0}\n");
    out.push_str("  [[ \"${PHASE_ACTIVE[idx]:-0}\" == \"1\" ]] || return 0\n");
    out.push_str("  local name=${PHASE_NAMES[idx]}\n");
    out.push_str("  local track=${PHASE_TRACKS[idx]}\n");
    out.push_str("  local iter=${PHASE_COUNT[idx]:-1}\n");
    out.push_str("  local entered=${PHASE_ENTERED_AT[idx]:-$ts_unix}\n");
    out.push_str("  local elapsed=0\n");
    out.push_str("  if (( ts_unix > entered )); then\n");
    out.push_str("    elapsed=$(( ts_unix - entered ))\n");
    out.push_str("  fi\n");
    out.push_str("  local min_s=${PHASE_MIN_SECONDS[idx]:-0}\n");
    out.push_str("  if (( suppress_too_short == 0 && min_s > 0 && elapsed < min_s )); then\n");
    out.push_str("    append_phase_event \"phase.too_short\" \"$ts_unix\" \"$svc\" \",\\\"phase\\\":\\\"$(json_escape \"$name\")\\\",\\\"track\\\":\\\"$(json_escape \"$track\")\\\",\\\"phase_iteration\\\":$iter,\\\"elapsed_seconds\\\":$elapsed,\\\"min_seconds\\\":$min_s\"\n");
    out.push_str("  fi\n");
    out.push_str("  PHASE_ACTIVE[idx]=\"0\"\n");
    out.push_str("  if [[ \"${PHASE_REPEAT[idx]:-0}\" != \"1\" ]]; then\n");
    out.push_str("    PHASE_EXIT_DISARMED[idx]=\"1\"\n");
    out.push_str("  fi\n");
    out.push_str("  local nb_json=\"\"\n");
    out.push_str("  if [[ -n \"$not_before\" && \"$not_before\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("    nb_json=\",\\\"not_before_unix\\\":$not_before\"\n");
    out.push_str("  fi\n");
    out.push_str("  append_phase_event \"phase.exited\" \"$ts_unix\" \"$svc\" \",\\\"phase\\\":\\\"$(json_escape \"$name\")\\\",\\\"track\\\":\\\"$(json_escape \"$track\")\\\",\\\"phase_iteration\\\":$iter,\\\"trigger_type\\\":\\\"$(json_escape \"$trigger_type\")\\\",\\\"elapsed_seconds\\\":$elapsed$nb_json\"\n");
    out.push_str("}\n\n");

    out.push_str("phase_enter_idx() {\n");
    out.push_str("  local idx=$1\n");
    out.push_str("  local svc=${2:-}\n");
    out.push_str("  local trigger_type=${3:-service}\n");
    out.push_str("  local ts_unix=$4\n");
    out.push_str("  local not_before=${5:-}\n");
    out.push_str("  local suppress_too_short=${6:-0}\n");
    out.push_str("  if [[ \"${PHASE_ACTIVE[idx]:-0}\" == \"1\" ]]; then\n");
    out.push_str("    if [[ \"${PHASE_REPEAT[idx]:-0}\" == \"1\" ]]; then\n");
    out.push_str(
        "      phase_exit_idx \"$idx\" \"$svc\" \"implicit\" \"$ts_unix\" \"$not_before\" \"$suppress_too_short\"\n",
    );
    out.push_str("    else\n");
    out.push_str("      PHASE_ENTER_DISARMED[idx]=\"1\"\n");
    out.push_str("      return 0\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  local track=${PHASE_TRACKS[idx]}\n");
    out.push_str("  local j\n");
    out.push_str("  for j in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("    if (( j != idx )) && [[ \"${PHASE_TRACKS[j]}\" == \"$track\" && \"${PHASE_ACTIVE[j]:-0}\" == \"1\" ]]; then\n");
    out.push_str(
        "      phase_exit_idx \"$j\" \"$svc\" \"implicit\" \"$ts_unix\" \"$not_before\" \"$suppress_too_short\"\n",
    );
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("  PHASE_COUNT[idx]=$(( ${PHASE_COUNT[idx]:-0} + 1 ))\n");
    out.push_str("  PHASE_ACTIVE[idx]=\"1\"\n");
    out.push_str("  PHASE_ENTERED_AT[idx]=\"$ts_unix\"\n");
    out.push_str("  PHASE_OVERRUN_EMITTED[idx]=\"0\"\n");
    out.push_str("  if [[ \"${PHASE_REPEAT[idx]:-0}\" != \"1\" ]]; then\n");
    out.push_str("    PHASE_ENTER_DISARMED[idx]=\"1\"\n");
    out.push_str("  fi\n");
    out.push_str("  local name=${PHASE_NAMES[idx]}\n");
    out.push_str("  local iter=${PHASE_COUNT[idx]}\n");
    out.push_str("  local nb_json=\"\"\n");
    out.push_str("  if [[ -n \"$not_before\" && \"$not_before\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("    nb_json=\",\\\"not_before_unix\\\":$not_before\"\n");
    out.push_str("  fi\n");
    out.push_str("  append_phase_event \"phase.entered\" \"$ts_unix\" \"$svc\" \",\\\"phase\\\":\\\"$(json_escape \"$name\")\\\",\\\"track\\\":\\\"$(json_escape \"$track\")\\\",\\\"phase_iteration\\\":$iter,\\\"trigger_type\\\":\\\"$(json_escape \"$trigger_type\")\\\"$nb_json\"\n");
    out.push_str("}\n\n");

    out.push_str("on_service_phase_transition() {\n");
    out.push_str("  local svc=$1\n");
    out.push_str("  local ev=$2\n");
    out.push_str("  local suppress_too_short=${3:-0}\n");
    out.push_str("  local now\n");
    out.push_str("  now=$(date +%s)\n");
    out.push_str("  local i\n");
    out.push_str("  for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("    if [[ \"${PHASE_EXIT_KIND[i]}\" == \"service\" && \"${PHASE_EXIT_SVC[i]}\" == \"$svc\" && \"${PHASE_EXIT_ARG[i]}\" == \"$ev\" && \"${PHASE_ACTIVE[i]:-0}\" == \"1\" && \"${PHASE_EXIT_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str(
        "      phase_exit_idx \"$i\" \"$svc\" \"service\" \"$now\" \"\" \"$suppress_too_short\"\n",
    );
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("  for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("    if [[ \"${PHASE_ENTER_KIND[i]}\" == \"service\" && \"${PHASE_ENTER_SVC[i]}\" == \"$svc\" && \"${PHASE_ENTER_ARG[i]}\" == \"$ev\" && \"${PHASE_ENTER_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str(
        "      phase_enter_idx \"$i\" \"$svc\" \"service\" \"$now\" \"\" \"$suppress_too_short\"\n",
    );
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    if has_marker_trigger {
        render_marker_poller(out);
    }
    if has_log_trigger {
        render_log_poller(out);
    }

    out.push_str("poll_phase_overruns() {\n");
    out.push_str("  local now=$1\n");
    out.push_str("  local i\n");
    out.push_str("  for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("    [[ \"${PHASE_ACTIVE[i]:-0}\" == \"1\" ]] || continue\n");
    out.push_str("    [[ \"${PHASE_OVERRUN_EMITTED[i]:-0}\" == \"0\" ]] || continue\n");
    out.push_str("    local warn_s=${PHASE_WARN_AFTER_SECONDS[i]:-0}\n");
    out.push_str("    (( warn_s > 0 )) || continue\n");
    out.push_str("    local entered=${PHASE_ENTERED_AT[i]:-$now}\n");
    out.push_str("    local elapsed=$(( now > entered ? now - entered : 0 ))\n");
    out.push_str("    if (( elapsed >= warn_s )); then\n");
    out.push_str("      PHASE_OVERRUN_EMITTED[i]=\"1\"\n");
    out.push_str("      append_phase_event \"phase.overrun\" \"$now\" \"\" \",\\\"phase\\\":\\\"$(json_escape \"${PHASE_NAMES[i]}\")\\\",\\\"track\\\":\\\"$(json_escape \"${PHASE_TRACKS[i]}\")\\\",\\\"phase_iteration\\\":${PHASE_COUNT[i]:-1},\\\"elapsed_seconds\\\":$elapsed,\\\"warn_after_seconds\\\":$warn_s\"\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");

    out.push_str("poll_phases() {\n");
    out.push_str("  local now\n");
    out.push_str("  now=$(date +%s)\n");
    out.push_str("  local not_before=${PHASE_LAST_POLL_UNIX:-${JOB_STARTED_AT:-$now}}\n");
    if has_marker_trigger {
        out.push_str("  poll_phase_markers \"$now\" \"$not_before\"\n");
    }
    if has_log_trigger {
        out.push_str("  poll_phase_logs \"$now\" \"$not_before\"\n");
    }
    out.push_str("  poll_phase_overruns \"$now\"\n");
    out.push_str("  PHASE_LAST_POLL_UNIX=\"$now\"\n");
    out.push_str("}\n\n");

    out.push_str("close_active_phases_on_exit() {\n");
    out.push_str("  local exit_code=${1:-0}\n");
    out.push_str("  poll_phases || true\n");
    out.push_str("  local now\n");
    out.push_str("  now=$(date +%s)\n");
    out.push_str("  local suppress=0\n");
    out.push_str("  if [[ -n \"${RECEIVED_SIGNAL:-}\" ]] || (( exit_code != 0 )) || (( ${CONTROL_STOP_REQUESTED:-0} == 1 )); then\n");
    out.push_str("    suppress=1\n");
    out.push_str("  fi\n");
    out.push_str("  local i\n");
    out.push_str("  for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("    if [[ \"${PHASE_ACTIVE[i]:-0}\" == \"1\" ]]; then\n");
    out.push_str("      phase_exit_idx \"$i\" \"\" \"job_end\" \"$now\" \"\" \"$suppress\"\n");
    out.push_str("    fi\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}

/// POSIX `awk` program extracting only top-level `phase`, `event`, and optional
/// `ts_unix` keys from single-line JSON objects in `$PHASES_DIR/*.jsonl`.
/// Nested objects/arrays and escaped string contents are skipped so embedded
/// metadata cannot forge phase transitions.
const MARKER_JSON_AWK: &str = r##"NR < start_line { next }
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
}"##;

fn render_marker_poller(out: &mut String) {
    out.push_str("poll_phase_markers() {\n");
    out.push_str("  local now=$1\n");
    out.push_str("  local not_before=$2\n");
    out.push_str("  [[ -d \"${PHASES_DIR:-}\" ]] || return 0\n");
    out.push_str("  local shopt_state\n");
    out.push_str("  shopt_state=$(shopt -p nullglob || true)\n");
    out.push_str("  shopt -s nullglob\n");
    out.push_str("  local -a marker_files=(\"$PHASES_DIR\"/*.jsonl)\n");
    out.push_str("  eval \"$shopt_state\"\n");
    out.push_str("  (( ${#marker_files[@]} > 0 )) || return 0\n");
    out.push_str("  local -a pending_markers=()\n");
    out.push_str("  local fidx\n");
    out.push_str("  for fidx in \"${!marker_files[@]}\"; do\n");
    out.push_str("    local mfile=${marker_files[fidx]}\n");
    out.push_str("    [[ -f \"$mfile\" ]] || continue\n");
    out.push_str("    local seen=${PHASE_MARKER_LINES[\"$mfile\"]:-0}\n");
    out.push_str("    local total=\"\"\n");
    out.push_str("    total=$(wc -l < \"$mfile\" 2>/dev/null | tr -d '[:space:]') || continue\n");
    out.push_str("    [[ \"$total\" =~ ^[0-9]+$ ]] || continue\n");
    out.push_str("    (( total > seen )) || continue\n");
    out.push_str("    local parsed_output=\"\"\n");
    out.push_str("    parsed_output=$(LC_ALL=C awk -v fidx=\"$fidx\" -v start_line=\"$(( seen + 1 ))\" -v max_line=\"$total\" '");
    out.push_str(MARKER_JSON_AWK);
    out.push_str("' \"$mfile\" 2>/dev/null) || continue\n");
    out.push_str("    PHASE_MARKER_LINES[\"$mfile\"]=$total\n");
    out.push_str("    [[ -n \"$parsed_output\" ]] || continue\n");
    out.push_str("    local rec_fidx rec_lno rec_phase rec_event rec_raw_ts\n");
    out.push_str("    while read -r rec_fidx rec_lno rec_phase rec_event rec_raw_ts; do\n");
    out.push_str("      [[ -n \"$rec_phase\" && -n \"$rec_event\" ]] || continue\n");
    out.push_str("      local m_ts=$now\n");
    out.push_str("      if [[ \"$rec_raw_ts\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("        local trimmed_ts=${rec_raw_ts#\"${rec_raw_ts%%[!0]*}\"}\n");
    out.push_str("        [[ -n \"$trimmed_ts\" ]] || trimmed_ts=0\n");
    out.push_str("        if (( ${#trimmed_ts} <= 18 )); then\n");
    out.push_str("          local parsed_ts=$(( 10#$trimmed_ts ))\n");
    out.push_str("          if (( parsed_ts < not_before )); then\n");
    out.push_str("            m_ts=$not_before\n");
    out.push_str("          elif (( parsed_ts > now )); then\n");
    out.push_str("            m_ts=$now\n");
    out.push_str("          else\n");
    out.push_str("            m_ts=$parsed_ts\n");
    out.push_str("          fi\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("      pending_markers+=(\"$m_ts $rec_fidx $rec_lno $rec_phase $rec_event\")\n");
    out.push_str("    done <<< \"$parsed_output\"\n");
    out.push_str("  done\n");
    out.push_str("  (( ${#pending_markers[@]} > 0 )) || return 0\n");
    out.push_str("  local ev_ts ev_fidx _ev_lno ev_phase ev_event\n");
    out.push_str("  while read -r ev_ts ev_fidx _ev_lno ev_phase ev_event; do\n");
    out.push_str("    local ev_mfile=${marker_files[ev_fidx]}\n");
    out.push_str("    local stem=${ev_mfile##*/}\n");
    out.push_str("    stem=${stem%.jsonl}\n");
    out.push_str("    local i\n");
    out.push_str("    for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("      [[ \"${PHASE_NAMES[i]}\" == \"$ev_phase\" ]] || continue\n");
    out.push_str("      if [[ \"$ev_event\" == \"enter\" && \"${PHASE_ENTER_KIND[i]}\" == \"marker\" && \"${PHASE_ENTER_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str("        if [[ -z \"${PHASE_ENTER_SVC_TOKEN[i]}\" || \"${PHASE_ENTER_SVC_TOKEN[i]}\" == \"$stem\" ]]; then\n");
    out.push_str("          phase_enter_idx \"$i\" \"${PHASE_ENTER_SVC[i]}\" \"marker\" \"$ev_ts\" \"$not_before\"\n");
    out.push_str("        fi\n");
    out.push_str("      elif [[ \"$ev_event\" == \"exit\" && \"${PHASE_ACTIVE[i]:-0}\" == \"1\" && \"${PHASE_EXIT_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str("        if [[ \"${PHASE_EXIT_KIND[i]}\" == \"marker\" || ( -z \"${PHASE_EXIT_KIND[i]}\" && \"${PHASE_ENTER_KIND[i]}\" == \"marker\" ) ]]; then\n");
    out.push_str("          local req_tok=\"\" exit_svc=\"\"\n");
    out.push_str("          if [[ -z \"${PHASE_EXIT_KIND[i]}\" ]]; then\n");
    out.push_str("            req_tok=${PHASE_ENTER_SVC_TOKEN[i]}\n");
    out.push_str("            exit_svc=${PHASE_ENTER_SVC[i]}\n");
    out.push_str("          else\n");
    out.push_str("            req_tok=${PHASE_EXIT_SVC_TOKEN[i]}\n");
    out.push_str("            exit_svc=${PHASE_EXIT_SVC[i]}\n");
    out.push_str("          fi\n");
    out.push_str("          if [[ -z \"$req_tok\" || \"$req_tok\" == \"$stem\" ]]; then\n");
    out.push_str(
        "            phase_exit_idx \"$i\" \"$exit_svc\" \"marker\" \"$ev_ts\" \"$not_before\" 0\n",
    );
    out.push_str("          fi\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("  done < <(printf '%s\\n' \"${pending_markers[@]}\" | LC_ALL=C sort -k1,1n -k2,2n -k3,3n)\n");
    out.push_str("}\n\n");
}

fn render_log_poller(out: &mut String) {
    out.push_str("poll_phase_logs() {\n");
    out.push_str("  local now=$1\n");
    out.push_str("  local not_before=$2\n");
    out.push_str("  (( ${#SERVICE_NAMES[@]} > 0 )) || return 0\n");
    out.push_str("  local s_idx\n");
    out.push_str("  for s_idx in \"${!SERVICE_NAMES[@]}\"; do\n");
    out.push_str("    local svc=${SERVICE_NAMES[s_idx]}\n");
    out.push_str("    local logfile=${SERVICE_LOG_PATHS[s_idx]:-}\n");
    out.push_str("    [[ -n \"$logfile\" && -f \"$logfile\" ]] || continue\n");
    out.push_str("    local any_eligible=0\n");
    out.push_str("    local has_inactive_exit=0\n");
    out.push_str("    local -a grep_args=()\n");
    out.push_str("    local i\n");
    out.push_str("    for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("      local enter_armed=0\n");
    out.push_str("      if [[ \"${PHASE_ENTER_KIND[i]}\" == \"log\" && \"${PHASE_ENTER_SVC[i]}\" == \"$svc\" && \"${PHASE_ENTER_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str("        any_eligible=1\n");
    out.push_str("        enter_armed=1\n");
    out.push_str("        grep_args+=(-e \"${PHASE_ENTER_ARG[i]}\")\n");
    out.push_str("      fi\n");
    out.push_str("      if [[ \"${PHASE_EXIT_KIND[i]}\" == \"log\" && \"${PHASE_EXIT_SVC[i]}\" == \"$svc\" && \"${PHASE_EXIT_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str("        if [[ \"${PHASE_ACTIVE[i]:-0}\" == \"1\" ]]; then\n");
    out.push_str("          any_eligible=1\n");
    out.push_str("          grep_args+=(-e \"${PHASE_EXIT_ARG[i]}\")\n");
    out.push_str("        else\n");
    out.push_str("          has_inactive_exit=1\n");
    out.push_str("          if (( enter_armed == 1 )); then\n");
    out.push_str("            grep_args+=(-e \"${PHASE_EXIT_ARG[i]}\")\n");
    out.push_str("          fi\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("    done\n");
    out.push_str("    if (( any_eligible == 0 )); then\n");
    out.push_str("      if (( has_inactive_exit == 1 )); then\n");
    out.push_str("        local cur_size=\"\"\n");
    out.push_str(
        "        cur_size=$(wc -c < \"$logfile\" 2>/dev/null | tr -d '[:space:]') || continue\n",
    );
    out.push_str("        if [[ \"$cur_size\" =~ ^[0-9]+$ ]]; then\n");
    out.push_str("          PHASE_LOG_OFFSETS[\"$svc\"]=$cur_size\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("      continue\n");
    out.push_str("    fi\n");
    out.push_str("    local offset=${PHASE_LOG_OFFSETS[\"$svc\"]:-0}\n");
    out.push_str("    local size=\"\"\n");
    out.push_str("    size=$(wc -c < \"$logfile\" 2>/dev/null | tr -d '[:space:]') || continue\n");
    out.push_str("    [[ \"$size\" =~ ^[0-9]+$ ]] || continue\n");
    out.push_str("    if (( size < offset )); then\n");
    out.push_str("      offset=0\n");
    out.push_str("    fi\n");
    out.push_str("    (( size > offset )) || continue\n");
    out.push_str("    [[ -n \"${PHASES_DIR:-}\" ]] || continue\n");
    out.push_str(
        "    [[ -d \"$PHASES_DIR\" ]] || mkdir -p \"$PHASES_DIR\" 2>/dev/null || continue\n",
    );
    out.push_str("    local max_scan_bytes=262144\n");
    out.push_str("    local max_chunks=16\n");
    out.push_str("    local chunks=0\n");
    out.push_str("    local tmp_chunk=\"$PHASES_DIR/.logscan.${BASHPID:-$$}.tmp\"\n");
    out.push_str("    while (( offset < size && chunks < max_chunks )); do\n");
    out.push_str("      chunks=$(( chunks + 1 ))\n");
    out.push_str("      local chunk_len=$(( size - offset ))\n");
    out.push_str("      if (( chunk_len > max_scan_bytes )); then\n");
    out.push_str("        chunk_len=$max_scan_bytes\n");
    out.push_str("      fi\n");
    out.push_str("      head -c \"$chunk_len\" < <(tail -c +$(( offset + 1 )) \"$logfile\" 2>/dev/null) | tr '\\r' '\\n' > \"$tmp_chunk\" 2>/dev/null || {\n");
    out.push_str("        rm -f \"$tmp_chunk\" 2>/dev/null || true\n");
    out.push_str("        break\n");
    out.push_str("      }\n");
    out.push_str("      local last_char=\"\"\n");
    out.push_str("      last_char=$(tail -c 1 \"$tmp_chunk\" 2>/dev/null | wc -l | tr -d '[:space:]') || {\n");
    out.push_str("        rm -f \"$tmp_chunk\" 2>/dev/null || true\n");
    out.push_str("        break\n");
    out.push_str("      }\n");
    out.push_str("      local scan_bytes=$chunk_len\n");
    out.push_str("      local reached_partial_eof=0\n");
    out.push_str("      if [[ \"$last_char\" != \"1\" ]]; then\n");
    out.push_str("        local tail_partial=\"\"\n");
    out.push_str("        tail_partial=$(tail -n 1 \"$tmp_chunk\" 2>/dev/null | wc -c | tr -d '[:space:]') || {\n");
    out.push_str("          rm -f \"$tmp_chunk\" 2>/dev/null || true\n");
    out.push_str("          break\n");
    out.push_str("        }\n");
    out.push_str(
        "        if [[ \"$tail_partial\" =~ ^[0-9]+$ ]] && (( tail_partial < chunk_len )); then\n",
    );
    out.push_str("          scan_bytes=$(( chunk_len - tail_partial ))\n");
    out.push_str("          if (( chunk_len < max_scan_bytes )); then\n");
    out.push_str("            reached_partial_eof=1\n");
    out.push_str("          fi\n");
    out.push_str("          if ! head -c \"$scan_bytes\" \"$tmp_chunk\" > \"${tmp_chunk}.trim\" 2>/dev/null || ! mv \"${tmp_chunk}.trim\" \"$tmp_chunk\" 2>/dev/null; then\n");
    out.push_str("            rm -f \"$tmp_chunk\" \"${tmp_chunk}.trim\" 2>/dev/null || true\n");
    out.push_str("            break\n");
    out.push_str("          fi\n");
    out.push_str("        elif (( chunk_len < max_scan_bytes )); then\n");
    out.push_str("          rm -f \"$tmp_chunk\" 2>/dev/null || true\n");
    out.push_str("          break\n");
    out.push_str("        fi\n");
    out.push_str("      fi\n");
    out.push_str("      offset=$(( offset + scan_bytes ))\n");
    out.push_str("      PHASE_LOG_OFFSETS[\"$svc\"]=$offset\n");
    out.push_str(
        "      if LC_ALL=C grep -E -q \"${grep_args[@]}\" -- \"$tmp_chunk\" 2>/dev/null; then\n",
    );
    out.push_str("        local line\n");
    out.push_str("        while IFS= read -r line; do\n");
    out.push_str("          [[ -n \"$line\" ]] || continue\n");
    out.push_str("          [[ \"$line\" == \"[hpc-compose] \"* ]] && continue\n");
    out.push_str("          for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("            if [[ \"${PHASE_EXIT_KIND[i]}\" == \"log\" && \"${PHASE_EXIT_SVC[i]}\" == \"$svc\" && \"${PHASE_ACTIVE[i]:-0}\" == \"1\" && \"${PHASE_EXIT_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str(
        "              if LC_ALL=C grep -E -q -e \"${PHASE_EXIT_ARG[i]}\" <<< \"$line\"; then\n",
    );
    out.push_str(
        "                phase_exit_idx \"$i\" \"$svc\" \"log\" \"$now\" \"$not_before\" 0\n",
    );
    out.push_str("              fi\n");
    out.push_str("            fi\n");
    out.push_str("          done\n");
    out.push_str("          for i in \"${!PHASE_NAMES[@]}\"; do\n");
    out.push_str("            if [[ \"${PHASE_ENTER_KIND[i]}\" == \"log\" && \"${PHASE_ENTER_SVC[i]}\" == \"$svc\" && \"${PHASE_ENTER_DISARMED[i]:-0}\" == \"0\" ]]; then\n");
    out.push_str(
        "              if LC_ALL=C grep -E -q -e \"${PHASE_ENTER_ARG[i]}\" <<< \"$line\"; then\n",
    );
    out.push_str(
        "                phase_enter_idx \"$i\" \"$svc\" \"log\" \"$now\" \"$not_before\"\n",
    );
    out.push_str("              fi\n");
    out.push_str("            fi\n");
    out.push_str("          done\n");
    out.push_str("        done < <(LC_ALL=C grep -E \"${grep_args[@]}\" -- \"$tmp_chunk\" 2>/dev/null || true)\n");
    out.push_str("      fi\n");
    out.push_str("      rm -f \"$tmp_chunk\" 2>/dev/null || true\n");
    out.push_str("      (( reached_partial_eof == 0 )) || break\n");
    out.push_str("    done\n");
    out.push_str("  done\n");
    out.push_str("}\n\n");
}

fn encode_trigger(trigger: &PhaseTriggerSpec) -> (String, String, String, String) {
    match trigger {
        PhaseTriggerSpec::Service { service, on } => (
            "service".to_string(),
            service.clone(),
            service_token(service),
            on.as_str().to_string(),
        ),
        PhaseTriggerSpec::Marker { service } => (
            "marker".to_string(),
            service.clone().unwrap_or_default(),
            service.as_deref().map(service_token).unwrap_or_default(),
            String::new(),
        ),
        PhaseTriggerSpec::Log { service, pattern } => (
            "log".to_string(),
            service.clone(),
            service_token(service),
            pattern.clone(),
        ),
    }
}
