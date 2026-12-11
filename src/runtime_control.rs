//! File-based control messages on shared storage consumed by the runtime
//! supervisor (both local and live Slurm batch jobs; zero daemon, zero sockets).
//!
//! Strictly two verbs are supported:
//! 1. `write_restart_request`: restart one or more services inside the live allocation.
//! 2. `write_graceful_stop_request`: trigger graceful in-allocation shutdown (`cleanup()`).

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};

/// Filename written under `control_dir` to request graceful supervisor shutdown.
pub(crate) const STOP_REQUEST_FILE_NAME: &str = "stop.request";

/// Resolves the active control directory for a tracked job root.
///
/// `hpc-compose dev` launches with `HPC_COMPOSE_DEV_CONTROL_DIR=<job_root>/dev-control`
/// for backwards compatibility; all Slurm jobs and normal local runs use
/// `<job_root>/control`.
#[must_use]
pub(crate) fn control_dir_for_job_root(job_root: &Path, is_local_backend: bool) -> PathBuf {
    let dev_control = job_root.join("dev-control");
    if is_local_backend && dev_control.exists() {
        dev_control
    } else {
        crate::tracked_paths::control_dir(job_root)
    }
}

/// Returns the supervisor acknowledgement file path for a restart request id.
#[must_use]
pub(crate) fn restart_ack_path(control_dir: &Path, request_id: &str) -> PathBuf {
    control_dir
        .join("restart")
        .join(format!("ack-{request_id}"))
}

/// Publishes a restart request beneath `control_dir`, returning
/// `(request_id, request_path)` so callers (such as `hpc-compose restart --wait`)
/// can observe the supervisor's acknowledgement file (`restart/ack-<id>`).
///
/// Service names are sorted so callers with different collection types emit
/// the same newline-delimited protocol body.
pub(crate) fn write_restart_request_with_id<I, S>(
    control_dir: &Path,
    services: I,
) -> Result<(String, PathBuf)>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let request_dir = control_dir.join("restart");
    fs::create_dir_all(&request_dir)
        .with_context(|| format!("failed to create {}", request_dir.display()))?;
    let millis = crate::time_util::unix_timestamp_millis();
    let request_id = format!("restart-{}-{millis}", std::process::id());
    let path = request_dir.join(format!("{request_id}.request"));
    let mut services = services
        .into_iter()
        .map(|service| service.as_ref().to_owned())
        .collect::<Vec<_>>();
    services.sort();
    services.dedup();
    let body = services.join("\n");
    crate::secure_io::write_atomic(&path, format!("{body}\n").as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))?;
    Ok((request_id, path))
}

/// Publishes a restart request beneath `control_dir`.
///
/// Service names are sorted so callers with different collection types emit
/// the same newline-delimited protocol body.
pub(crate) fn write_restart_request<I, S>(control_dir: &Path, services: I) -> Result<PathBuf>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    write_restart_request_with_id(control_dir, services).map(|(_, path)| path)
}

/// Publishes a graceful-stop request beneath `control_dir`, returning `(path, request_id)`.
///
/// On its next poll tick, the supervisor records `request_id`, marks live
/// services with `stop_reason = "graceful_stop"`, executes bounded
/// `SIGTERM` -> `SIGKILL` teardown, writes `state.json`, collects artifacts,
/// runs stage-out, and publishes `control/stopped` containing `request_id`.
pub(crate) fn write_graceful_stop_request_with_id(control_dir: &Path) -> Result<(PathBuf, String)> {
    fs::create_dir_all(control_dir)
        .with_context(|| format!("failed to create {}", control_dir.display()))?;
    let path = control_dir.join(STOP_REQUEST_FILE_NAME);
    let millis = crate::time_util::unix_timestamp_millis();
    let request_id = format!("stop-{}-{millis}", std::process::id());
    let body = format!(
        "graceful_stop\nrequest_id={request_id}\nrequested_at={}\n",
        crate::time_util::unix_timestamp_now()
    );
    crate::secure_io::write_atomic(&path, body.as_bytes(), false)
        .with_context(|| format!("failed to write {}", path.display()))?;
    Ok((path, request_id))
}

/// Publishes a graceful-stop request beneath `control_dir`.
#[cfg(test)]
pub(crate) fn write_graceful_stop_request(control_dir: &Path) -> Result<PathBuf> {
    write_graceful_stop_request_with_id(control_dir).map(|(path, _)| path)
}

/// Returns `true` when the supervisor already published its final `control/stopped`
/// marker and `state.json` is in a terminal state, so a repeated graceful-stop
/// request would be a no-op.
#[must_use]
pub(crate) fn graceful_cleanup_already_finished(
    control_dir: &Path,
    state_is_terminal: bool,
) -> bool {
    control_dir.join("stopped").is_file() && state_is_terminal
}
