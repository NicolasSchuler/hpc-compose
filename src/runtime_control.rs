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

/// Parses a `control/stopped` marker file body to check whether the supervisor
/// acknowledged `request_id` or finished its own teardown (`exit_code=`) when
/// no marker existed prior to the request.
#[must_use]
pub(crate) fn parse_stopped_marker_completed(
    raw: &str,
    request_id: &str,
    had_stopped_before: bool,
) -> bool {
    if raw
        .lines()
        .any(|line| line.trim().strip_prefix("request_id=") == Some(request_id))
    {
        return true;
    }
    // If no marker existed before our request and the supervisor finished its
    // own `cleanup()` (which writes `exit_code=` as its very last step after
    // `collect_artifacts` and `stage_out_paths`), teardown is complete.
    !had_stopped_before
        && raw
            .lines()
            .any(|line| line.trim().starts_with("exit_code="))
}

/// Reads `control/stopped` beneath `control_dir` and returns `true` once the
/// graceful-stop request `request_id` (or a freshly completed cleanup) is recorded.
#[must_use]
pub(crate) fn stopped_marker_completed(
    control_dir: &Path,
    request_id: &str,
    had_stopped_before: bool,
) -> bool {
    let Ok(raw) = fs::read_to_string(control_dir.join("stopped")) else {
        return false;
    };
    parse_stopped_marker_completed(&raw, request_id, had_stopped_before)
}

/// Parsed supervisor acknowledgement for a restart request (`restart/ack-<id>`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct RestartAck {
    /// Unix timestamp recorded by the supervisor (`restarted_at=<secs>`).
    pub(crate) restarted_at: Option<u64>,
    /// Services the supervisor could not restart (`skipped=a,b`).
    pub(crate) skipped_services: Vec<String>,
}

/// Parses the line-oriented key-value body of a `restart/ack-<id>` marker.
#[must_use]
pub(crate) fn parse_restart_ack(raw: &str) -> RestartAck {
    let mut ack = RestartAck::default();
    for line in raw.lines() {
        let trimmed = line.trim();
        if let Some(val) = trimmed.strip_prefix("restarted_at=") {
            ack.restarted_at = val.trim().parse::<u64>().ok();
        } else if let Some(val) = trimmed.strip_prefix("skipped=") {
            ack.skipped_services.extend(
                val.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
            );
        }
    }
    ack
}

/// Reads and parses a `restart/ack-<id>` acknowledgement file if present.
#[must_use]
pub(crate) fn read_restart_ack(ack_path: &Path) -> Option<RestartAck> {
    if !ack_path.is_file() {
        return None;
    }
    let raw = fs::read_to_string(ack_path).unwrap_or_default();
    Some(parse_restart_ack(&raw))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_dir_and_restart_ack_paths_follow_backend_layout() {
        let dir = tempfile::tempdir().expect("tempdir");
        let job_root = dir.path();

        assert_eq!(
            control_dir_for_job_root(job_root, false),
            crate::tracked_paths::control_dir(job_root)
        );
        assert_eq!(
            control_dir_for_job_root(job_root, true),
            crate::tracked_paths::control_dir(job_root)
        );

        let dev_control = job_root.join("dev-control");
        fs::create_dir(&dev_control).expect("create dev-control");
        assert_eq!(control_dir_for_job_root(job_root, true), dev_control);
        assert_eq!(
            control_dir_for_job_root(job_root, false),
            crate::tracked_paths::control_dir(job_root)
        );

        assert_eq!(
            restart_ack_path(&dev_control, "restart-1-2"),
            dev_control.join("restart/ack-restart-1-2")
        );
    }

    #[test]
    fn restart_and_stop_requests_write_canonical_bodies_and_surface_io_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let control = dir.path().join("control");

        // Restart requests sort and deduplicate service names.
        let (req_id, req_path) =
            write_restart_request_with_id(&control, ["web", "api", "web"]).expect("write restart");
        assert!(req_id.starts_with("restart-"), "{req_id}");
        assert_eq!(
            fs::read_to_string(&req_path).expect("read restart"),
            "api\nweb\n"
        );

        let req_path_2 = write_restart_request(&control, ["worker"]).expect("write restart 2");
        assert_eq!(
            fs::read_to_string(&req_path_2).expect("read restart 2"),
            "worker\n"
        );

        // Graceful stop requests emit expected key-value body.
        let (stop_path, stop_id) =
            write_graceful_stop_request_with_id(&control).expect("write stop");
        assert!(stop_id.starts_with("stop-"), "{stop_id}");
        let stop_body = fs::read_to_string(&stop_path).expect("read stop");
        assert!(stop_body.starts_with("graceful_stop\n"), "{stop_body}");
        assert!(
            stop_body.contains(&format!("request_id={stop_id}\n")),
            "{stop_body}"
        );
        assert!(stop_body.contains("requested_at="), "{stop_body}");

        let stop_path_2 = write_graceful_stop_request(&control).expect("write stop wrapper");
        assert_eq!(stop_path_2, control.join(STOP_REQUEST_FILE_NAME));

        // Cleanup completion requires both `stopped` regular file and terminal state.
        assert!(!graceful_cleanup_already_finished(&control, false));
        assert!(!graceful_cleanup_already_finished(&control, true));
        fs::write(control.join("stopped"), "done\n").expect("write stopped");
        assert!(!graceful_cleanup_already_finished(&control, false));
        assert!(graceful_cleanup_already_finished(&control, true));

        // File-as-control-dir surfaces `create_dir_all` context on both writers.
        let blocked = dir.path().join("not-a-dir");
        fs::write(&blocked, "x").expect("write file");
        assert!(
            write_restart_request_with_id(&blocked, ["api"])
                .expect_err("file control_dir must fail restart")
                .to_string()
                .contains("failed to create")
        );
        assert!(
            write_graceful_stop_request_with_id(&blocked)
                .expect_err("file control_dir must fail stop")
                .to_string()
                .contains("failed to create")
        );

        // Directory planted at `stop.request` surfaces write failure context.
        let dir_stop_control = dir.path().join("dir-stop-control");
        fs::create_dir_all(dir_stop_control.join(STOP_REQUEST_FILE_NAME))
            .expect("create stop.request dir");
        assert!(
            write_graceful_stop_request_with_id(&dir_stop_control)
                .expect_err("directory stop.request must fail write")
                .to_string()
                .contains("failed to write")
        );

        // Read-only `restart` subdirectory surfaces write failure context (non-root Unix).
        #[cfg(unix)]
        if unsafe { libc::geteuid() } != 0 {
            use std::os::unix::fs::PermissionsExt;

            let ro_control = dir.path().join("ro-control");
            let ro_restart = ro_control.join("restart");
            fs::create_dir_all(&ro_restart).expect("create ro restart");
            fs::set_permissions(&ro_restart, fs::Permissions::from_mode(0o555))
                .expect("chmod 0555");
            let err = write_restart_request_with_id(&ro_control, ["api"])
                .expect_err("read-only restart dir must fail write");
            fs::set_permissions(&ro_restart, fs::Permissions::from_mode(0o755))
                .expect("restore perms");
            assert!(err.to_string().contains("failed to write"), "{err:#}");
        }
    }

    #[test]
    fn stopped_marker_and_restart_ack_parsers_decode_supervisor_wire_format() {
        assert!(parse_stopped_marker_completed(
            "request_id=stop-1-2\nexit_code=0\n",
            "stop-1-2",
            true
        ));
        assert!(!parse_stopped_marker_completed(
            "request_id=stop-old\nexit_code=0\n",
            "stop-1-2",
            true
        ));
        assert!(parse_stopped_marker_completed(
            "exit_code=143\n",
            "stop-1-2",
            false
        ));
        assert!(!parse_stopped_marker_completed(
            "status=draining\n",
            "stop-1-2",
            false
        ));

        let ack = parse_restart_ack("restarted_at=1700000123\nskipped= worker , , db \n");
        assert_eq!(ack.restarted_at, Some(1_700_000_123));
        assert_eq!(ack.skipped_services, vec!["worker", "db"]);

        let dir = tempfile::tempdir().expect("tempdir");
        assert!(!stopped_marker_completed(dir.path(), "stop-1", false));
        fs::write(dir.path().join("stopped"), "request_id=stop-1\n").expect("write stopped");
        assert!(stopped_marker_completed(dir.path(), "stop-1", true));

        let ack_path = restart_ack_path(dir.path(), "req-9");
        assert!(read_restart_ack(&ack_path).is_none());
        fs::create_dir_all(ack_path.parent().expect("restart dir")).expect("mkdir");
        fs::write(&ack_path, "restarted_at=42\n").expect("write ack");
        assert_eq!(
            read_restart_ack(&ack_path),
            Some(RestartAck {
                restarted_at: Some(42),
                skipped_services: Vec::new(),
            })
        );
    }
}
