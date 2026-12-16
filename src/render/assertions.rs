use super::text::shell_quote;
use crate::spec::ServiceAssertSpec;
use crate::tracked_paths;

pub(super) fn render_assertion_helpers(out: &mut String) {
    out.push_str("append_assert_failure() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  local message=$2\n");
    out.push_str("  if [[ -n \"${SERVICE_ASSERT_FAILURES[index]:-}\" ]]; then\n");
    out.push_str("    SERVICE_ASSERT_FAILURES[index]+=$'\\n'\n");
    out.push_str("  fi\n");
    out.push_str("  SERVICE_ASSERT_FAILURES[index]+=\"$message\"\n");
    out.push_str("}\n\n");

    out.push_str("assertion_configured() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  [[ -n \"${SERVICE_ASSERT_EXIT_CODES[index]:-}\" || -n \"${SERVICE_ASSERT_ARTIFACT_PATTERNS[index]:-}\" || -n \"${SERVICE_ASSERT_MAX_DURATIONS[index]:-}\" ]]\n");
    out.push_str("}\n\n");

    out.push_str("evaluate_service_assertions() {\n");
    out.push_str("  local index=$1\n");
    out.push_str("  local name=${SERVICE_NAMES[index]:-unknown}\n");
    out.push_str("  if ! assertion_configured \"$index\"; then\n");
    out.push_str("    SERVICE_ASSERT_STATUS[index]=\"none\"\n");
    out.push_str("    SERVICE_ASSERT_FAILURES[index]=\"\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  SERVICE_ASSERT_STATUS[index]=\"passed\"\n");
    out.push_str("  SERVICE_ASSERT_FAILURES[index]=\"\"\n");
    out.push_str("  if [[ -n \"$RECEIVED_SIGNAL\" ]]; then\n");
    out.push_str("    SERVICE_ASSERT_STATUS[index]=\"skipped\"\n");
    out.push_str("    append_assert_failure \"$index\" \"skipped because job received signal $RECEIVED_SIGNAL\"\n");
    out.push_str("    return 0\n");
    out.push_str("  fi\n");
    out.push_str("  local failed=0\n");
    out.push_str("  local expected_exit=${SERVICE_ASSERT_EXIT_CODES[index]:-}\n");
    out.push_str("  if [[ -n \"$expected_exit\" ]]; then\n");
    out.push_str("    local actual_exit=${SERVICE_LAST_EXIT_CODE[index]:-}\n");
    out.push_str("    if [[ -z \"$actual_exit\" ]]; then\n");
    out.push_str("      append_assert_failure \"$index\" \"expected exit_code $expected_exit, but no exit code was recorded\"\n");
    out.push_str("      failed=1\n");
    out.push_str("    elif [[ \"$actual_exit\" != \"$expected_exit\" ]]; then\n");
    out.push_str("      append_assert_failure \"$index\" \"expected exit_code $expected_exit, got $actual_exit\"\n");
    out.push_str("      failed=1\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  local artifact_pattern=${SERVICE_ASSERT_ARTIFACT_PATTERNS[index]:-}\n");
    out.push_str("  if [[ -n \"$artifact_pattern\" ]]; then\n");
    out.push_str(&format!(
        "    local host_pattern=\"$JOB_TMP${{artifact_pattern#{}}}\"\n",
        tracked_paths::JOB_CONTAINER_DIR
    ));
    out.push_str("    local shopt_state\n");
    out.push_str("    shopt_state=$(shopt -p nullglob globstar dotglob || true)\n");
    out.push_str("    shopt -s nullglob globstar dotglob\n");
    out.push_str("    local match_count=0\n");
    out.push_str("    local matched\n");
    out.push_str("    while IFS= read -r matched; do\n");
    out.push_str("      [[ -n \"$matched\" ]] || continue\n");
    out.push_str("      match_count=$((match_count + 1))\n");
    out.push_str("      break\n");
    out.push_str("    done < <(compgen -G \"$host_pattern\" || true)\n");
    out.push_str("    eval \"$shopt_state\"\n");
    out.push_str("    if (( match_count == 0 )); then\n");
    out.push_str("      append_assert_failure \"$index\" \"expected artifacts_contain '$artifact_pattern' to match at least one path\"\n");
    out.push_str("      failed=1\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  local max_duration=${SERVICE_ASSERT_MAX_DURATIONS[index]:-}\n");
    out.push_str("  if [[ -n \"$max_duration\" ]]; then\n");
    out.push_str("    local started_at=${SERVICE_STARTED_AT[index]:-}\n");
    out.push_str("    local finished_at=${SERVICE_FINISHED_AT[index]:-}\n");
    out.push_str("    if [[ -z \"$started_at\" || -z \"$finished_at\" ]]; then\n");
    out.push_str("      append_assert_failure \"$index\" \"expected max_duration_seconds $max_duration, but service runtime was not fully recorded\"\n");
    out.push_str("      failed=1\n");
    out.push_str("    else\n");
    out.push_str(
        "      local duration=$(( finished_at >= started_at ? finished_at - started_at : 0 ))\n",
    );
    out.push_str("      SERVICE_ASSERT_DURATIONS[index]=\"$duration\"\n");
    out.push_str("      if (( duration > max_duration )); then\n");
    out.push_str("        append_assert_failure \"$index\" \"expected max_duration_seconds <= $max_duration, got $duration\"\n");
    out.push_str("        failed=1\n");
    out.push_str("      fi\n");
    out.push_str("    fi\n");
    out.push_str("  fi\n");
    out.push_str("  if (( failed != 0 )); then\n");
    out.push_str("    SERVICE_ASSERT_STATUS[index]=\"failed\"\n");
    out.push_str("    echo \"Assertions failed for service '$name': ${SERVICE_ASSERT_FAILURES[index]//$'\\n'/; }\" >&2\n");
    out.push_str("    return 1\n");
    out.push_str("  fi\n");
    out.push_str("  return 0\n");
    out.push_str("}\n\n");

    out.push_str("evaluate_assertions() {\n");
    out.push_str("  local status=0\n");
    out.push_str("  local i\n");
    out.push_str("  for i in \"${!SERVICE_NAMES[@]}\"; do\n");
    out.push_str("    evaluate_service_assertions \"$i\" || status=1\n");
    out.push_str("  done\n");
    out.push_str("  return \"$status\"\n");
    out.push_str("}\n\n");
}

pub(super) fn render_service_assertion_registration(
    out: &mut String,
    assertions: &ServiceAssertSpec,
) {
    let expected_exit = assertions
        .exit_code
        .map(|value| value.to_string())
        .unwrap_or_default();
    let artifact_pattern = assertions
        .normalized_artifacts_contain()
        .unwrap_or_default();
    let max_duration = assertions
        .max_duration_seconds()
        .map(|value| value.to_string())
        .unwrap_or_default();
    out.push_str("  local assert_index=${SERVICE_INDEX_BY_NAME[\"$service_name\"]}\n");
    out.push_str(&format!(
        "  SERVICE_ASSERT_EXIT_CODES[assert_index]={}\n",
        shell_quote(&expected_exit)
    ));
    out.push_str(&format!(
        "  SERVICE_ASSERT_ARTIFACT_PATTERNS[assert_index]={}\n",
        shell_quote(&artifact_pattern)
    ));
    out.push_str(&format!(
        "  SERVICE_ASSERT_MAX_DURATIONS[assert_index]={}\n",
        shell_quote(&max_duration)
    ));
    out.push_str("  SERVICE_ASSERT_DURATIONS[assert_index]=\"\"\n");
    out.push_str("  SERVICE_ASSERT_STATUS[assert_index]=\"pending\"\n");
    out.push_str("  SERVICE_ASSERT_FAILURES[assert_index]=\"\"\n");
    out.push_str("  write_state_file\n");
}
