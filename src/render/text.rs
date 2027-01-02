//! Pure shell-quoting, Bash array literal, path-word, and service log-filename
//! text helpers shared across render submodules.

pub(super) fn bash_array_literal(items: &[String]) -> String {
    let body = items
        .iter()
        .map(|item| shell_quote(item))
        .collect::<Vec<_>>()
        .join(" ");
    format!("({body})")
}

/// Converts a service name into the tracked log file name used on disk.
pub fn log_file_name_for_service(value: &str) -> String {
    crate::tracked_paths::log_file_name_for_service(value)
}

pub(super) fn shell_quote(value: &str) -> String {
    // Delegate to the single canonical, property-tested quoter so the
    // security-critical render path cannot drift from it.
    crate::shell_quote::quote(value)
}

/// Scratch and staging paths reserve exactly one placeholder for the job.
/// Quote every literal segment independently so a path is always one argument.
pub(super) fn job_path_word(path: &str) -> String {
    path.split("${SLURM_JOB_ID}")
        .map(shell_quote)
        .collect::<Vec<_>>()
        .join("\"${SLURM_JOB_ID}\"")
}

/// Root visible to the launched program, for use inside double-quoted Bash
/// words. The supervisor always writes the corresponding files under $JOB_TMP.
pub(super) fn service_job_dir(backend: crate::spec::RuntimeBackend) -> &'static str {
    if backend.is_host() {
        "$JOB_TMP"
    } else {
        crate::tracked_paths::JOB_CONTAINER_DIR
    }
}

pub(super) fn flag(value: bool) -> &'static str {
    if value { "1" } else { "0" }
}
