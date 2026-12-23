//! Layer-0 render leaf emitting compute-node artifact collection helpers.

use crate::tracked_paths;

const ARTIFACT_HELPERS_TEMPLATE: &str = include_str!("shell/artifact.bash");

pub(super) fn render_artifact_helpers(out: &mut String) {
    let body =
        ARTIFACT_HELPERS_TEMPLATE.replace("@JOB_CONTAINER_DIR@", tracked_paths::JOB_CONTAINER_DIR);
    out.push_str(&body);
    out.push('\n');
}
