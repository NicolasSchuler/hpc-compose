//! Bash helper rendering and per-service registration for post-run service
//! assertions (exit code, artifact presence, and duration bounds).

use super::text::shell_quote;
use crate::spec::ServiceAssertSpec;
use crate::tracked_paths;

const ASSERTION_HELPERS_TEMPLATE: &str = include_str!("shell/assertions.bash");

pub(super) fn render_assertion_helpers(out: &mut String) {
    let helpers =
        ASSERTION_HELPERS_TEMPLATE.replace("@JOB_CONTAINER_DIR@", tracked_paths::JOB_CONTAINER_DIR);
    out.push_str(&helpers);
    out.push('\n');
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
