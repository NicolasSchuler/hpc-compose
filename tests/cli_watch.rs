use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use crate::support::*;
use hpc_compose::job::{
    SubmissionRecord, SubmissionRecordBuildOptions, build_submission_record_with_options,
    state_path_for_record, write_submission_record,
};
use hpc_compose::render::log_file_name_for_service;
use serde_json::Value;

#[test]
fn watch_command_falls_back_to_line_mode_on_non_tty() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "12345",
            terminal_state: "COMPLETED",
            final_log_line: "ready",
            include_sacct_gap: true,
        })
        .build();

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let watch = run_cli(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--lines",
            "1",
            "--watch-mode",
            "line",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("path"),
        ],
    );
    assert_success(&watch);
    let stdout = stdout_text(&watch);
    assert!(stdout.contains("watching job 12345"));
    assert!(stdout.contains("[app] ready"));
    assert!(stdout.contains("scheduler state: COMPLETED (sacct)"));
}
fn write_watch_fixture(tmpdir: &tempfile::TempDir) -> (std::path::PathBuf, SubmissionRecord) {
    write_watch_fixture_with_options(tmpdir, &SubmissionRecordBuildOptions::default())
}
fn write_watch_fixture_with_options(
    tmpdir: &tempfile::TempDir,
    options: &SubmissionRecordBuildOptions,
) -> (std::path::PathBuf, SubmissionRecord) {
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let mut record = build_submission_record_with_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("watch.sbatch"),
        &plan,
        "12345",
        options,
    )
    .expect("record");
    record.submitted_at = 100;
    let job_root = tmpdir.path().join(".hpc-compose/12345");
    write_submission_record(&record).expect("write record");
    fs::create_dir_all(job_root.join("logs")).expect("logs");
    fs::write(job_root.join("logs/app.log"), "booting\nboom\n").expect("log");
    (compose, record)
}
#[test]
fn watch_line_mode_reports_changed_queue_reasons_without_repeating_them() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let count = tmpdir.path().join("queue-polls");
    let squeue = tmpdir.path().join("squeue");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{count}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{count}'
case "$count" in
  1|2) printf 'PENDING|Priority|N/A\n' ;;
  3) printf 'PENDING|Resources|N/A\n' ;;
esac
"#,
            count = count.display(),
        ),
    );
    let sacct = tmpdir.path().join("sacct");
    write_script(
        &sacct,
        "#!/bin/bash\nprintf 'COMPLETED|Unknown|Unknown|None\\n'\n",
    );

    let watch = run_cli_with_env(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--lines",
            "0",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[("TERM", "dumb"), ("NO_COLOR", "1")],
    );
    assert_success(&watch);
    let stdout = stdout_text(&watch);
    assert_eq!(stdout.matches("pending reason: Priority").count(), 1);
    assert_eq!(stdout.matches("pending reason: Resources").count(), 1);
    assert_eq!(stdout.matches("scheduler state: PENDING").count(), 1);
    assert!(stdout.contains("scheduler state: COMPLETED"));
    assert!(!stdout.contains('\x1b'));
    assert!(!stderr_text(&watch).contains('\x1b'));
}
#[test]
fn watch_line_mode_counts_walltime_from_the_supervisor_start_when_squeue_reports_none() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // The job requests ten minutes and was submitted long ago (`submitted_at`
    // 100); the supervisor recorded the start two minutes ago.
    let (compose, record) = write_watch_fixture_with_options(
        &tmpdir,
        &SubmissionRecordBuildOptions {
            requested_walltime: Some(hpc_compose::job::RequestedWalltime {
                original: "00:10:00".to_string(),
                seconds: 600,
            }),
            ..SubmissionRecordBuildOptions::default()
        },
    );
    let started_at = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_secs()
        - 120;
    fs::write(
        state_path_for_record(&record),
        format!(r#"{{"job_started_at": {started_at}, "services": []}}"#),
    )
    .expect("state");
    let count = tmpdir.path().join("queue-polls");
    let squeue = tmpdir.path().join("squeue");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{count}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{count}'
case "$count" in
  1|2) printf 'RUNNING|None|N/A\n' ;;
esac
"#,
            count = count.display(),
        ),
    );
    let sacct = tmpdir.path().join("sacct");
    write_script(
        &sacct,
        "#!/bin/bash\nprintf 'COMPLETED|Unknown|Unknown|None\\n'\n",
    );

    let watch = run_cli_with_env(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--lines",
            "0",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[("TERM", "dumb"), ("NO_COLOR", "1")],
    );
    assert_success(&watch);
    let stdout = stdout_text(&watch);
    assert!(stdout.contains("scheduler state: RUNNING"), "{stdout}");
    let walltime = stdout
        .lines()
        .find(|line| line.starts_with("walltime: "))
        .unwrap_or_else(|| panic!("no walltime line in:\n{stdout}"));
    // Two minutes of ten; counting from the submission time would show 100%.
    assert!(
        walltime.starts_with("walltime: 2")
            && walltime.contains("% 00:02:")
            && walltime.contains(" / 00:10:00 remaining 00:0"),
        "{walltime}"
    );
}
#[test]
fn watch_line_mode_ctrl_c_detaches_without_another_scheduler_poll() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let polls = tmpdir.path().join("squeue-polls");
    // The first poll answers at once; any later one stalls like an overloaded
    // slurmctld, so Ctrl-C must not wait for another scheduler RPC.
    let squeue = tmpdir.path().join("squeue-slow");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{polls}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{polls}'
if (( count > 1 )); then
  sleep 30
fi
printf 'RUNNING|None|N/A\n'
"#,
            polls = polls.display(),
        ),
    );
    let sacct = tmpdir.path().join("sacct");
    write_script(&sacct, "#!/bin/bash\nexit 0\n");

    let run = run_cli_and_interrupt_when(
        tmpdir.path(),
        &[
            "watch",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--lines",
            "0",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        // A wide gap between polls puts the Ctrl-C between them.
        &[
            ("HPC_COMPOSE_INTERNAL_POLL_MS", "3000"),
            ("TERM", "dumb"),
            ("NO_COLOR", "1"),
        ],
        |stdout, _| stdout.contains("scheduler state: RUNNING"),
        Duration::from_secs(10),
    );
    assert_eq!(run.code, Some(130), "stderr:\n{}", run.stderr);
    assert_eq!(
        fs::read_to_string(&polls).expect("poll count").trim(),
        "1",
        "Ctrl-C between polls must not probe the scheduler again"
    );
    assert!(
        run.stderr.contains("job 12345 is still RUNNING"),
        "{}",
        run.stderr
    );
    assert!(
        run.stderr.contains("interrupted during watch"),
        "{}",
        run.stderr
    );
    assert!(!run.stdout.contains("detached"), "{}", run.stdout);
}
/// A `watch` TUI running on a pseudo-terminal whose master side the test
/// holds. A reader thread drains the TUI's output (a full pseudo-terminal
/// buffer would block its writes) and closes the master side on request.
/// Dropping it stops the process with SIGKILL if it is still running.
struct PtyWatch {
    child: std::process::Child,
    output: std::sync::Arc<std::sync::Mutex<Vec<u8>>>,
    close_master: std::sync::Arc<std::sync::atomic::AtomicBool>,
    drain_and_finish: std::sync::Arc<std::sync::atomic::AtomicBool>,
    reader: Option<thread::JoinHandle<()>>,
}
impl PtyWatch {
    /// Starts `watch` for the tracked job of `compose` on a new 120×36
    /// pseudo-terminal. With `controlling_terminal` the process leads its own
    /// session with the pseudo-terminal as its controlling terminal, as under
    /// a terminal emulator or SSH, so closing the master side also sends it
    /// SIGHUP; without, closing the master side sends no signal at all.
    fn start(cwd: &Path, compose: &Path, controlling_terminal: bool) -> Self {
        use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
        use std::os::unix::process::CommandExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::{Arc, Mutex};

        let squeue = cwd.join("squeue-running");
        write_script(&squeue, "#!/bin/bash\nprintf 'RUNNING|None|N/A\\n'\n");
        let sacct = cwd.join("sacct-empty");
        write_script(&sacct, "#!/bin/bash\nexit 0\n");

        let mut master: libc::c_int = -1;
        let mut slave: libc::c_int = -1;
        let mut size = libc::winsize {
            ws_row: 36,
            ws_col: 120,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        let rc = unsafe {
            libc::openpty(
                &mut master,
                &mut slave,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                // libc takes a mutable pointer on macOS and a const one on Linux.
                &raw mut size,
            )
        };
        assert_eq!(rc, 0, "openpty: {}", std::io::Error::last_os_error());
        // `openpty` does not set close-on-exec. A master side inherited by
        // any child would keep the terminal open after the test closes it.
        for fd in [master, slave] {
            unsafe {
                libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
            }
        }
        let master = std::fs::File::from(unsafe { OwnedFd::from_raw_fd(master) });
        let slave = unsafe { OwnedFd::from_raw_fd(slave) };

        let mut command = Command::new(bin_path());
        command
            .current_dir(cwd)
            .args([
                "watch",
                "-f",
                compose.to_str().expect("path"),
                "--watch-mode",
                "tui",
                "--squeue-bin",
                squeue.to_str().expect("path"),
                "--sacct-bin",
                sacct.to_str().expect("path"),
            ])
            .env("TERM", "xterm-256color")
            .env_remove("HPC_COMPOSE_DISABLE_WATCH_UI")
            .env_remove("HPC_COMPOSE_FORCE_WATCH_UI")
            .stdin(slave.try_clone().expect("slave for stdin"))
            .stdout(slave.try_clone().expect("slave for stdout"))
            .stderr(slave.try_clone().expect("slave for stderr"));
        clear_global_option_env(&mut command);
        if controlling_terminal {
            unsafe {
                command.pre_exec(|| {
                    if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY as _, 0) < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        } else {
            command.process_group(0);
        }
        let child = command.spawn().expect("spawn watch");
        drop(slave);

        let output = Arc::new(Mutex::new(Vec::new()));
        let close_master = Arc::new(AtomicBool::new(false));
        let drain_and_finish = Arc::new(AtomicBool::new(false));
        let reader = {
            let output = Arc::clone(&output);
            let close_master = Arc::clone(&close_master);
            let drain_and_finish = Arc::clone(&drain_and_finish);
            thread::spawn(move || {
                use std::io::Read;
                let mut master = master;
                let mut buffer = [0u8; 8192];
                while !close_master.load(Ordering::SeqCst) {
                    let finishing = drain_and_finish.load(Ordering::SeqCst);
                    let mut pollfd = libc::pollfd {
                        fd: master.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    let ready = unsafe { libc::poll(&mut pollfd, 1, 50) };
                    if ready <= 0 {
                        if finishing {
                            break;
                        }
                        continue;
                    }
                    if (pollfd.revents & libc::POLLIN) != 0 {
                        match master.read(&mut buffer) {
                            Ok(read) if read > 0 => {
                                output
                                    .lock()
                                    .expect("output lock")
                                    .extend_from_slice(&buffer[..read]);
                                continue;
                            }
                            _ if finishing => break,
                            // End-of-file or EIO once the process has exited.
                            _ => thread::sleep(Duration::from_millis(50)),
                        }
                    } else if finishing {
                        break;
                    } else {
                        thread::sleep(Duration::from_millis(20));
                    }
                }
                drop(master);
            })
        };
        Self {
            child,
            output,
            close_master,
            drain_and_finish,
            reader: Some(reader),
        }
    }

    /// Drains any remaining buffered PTY output after the child has exited and
    /// joins the reader thread before inspecting `output_text()`.
    fn drain_output(&mut self) {
        self.drain_and_finish
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(reader) = self.reader.take() {
            reader.join().expect("pty reader");
        }
    }

    fn output_text(&self) -> String {
        String::from_utf8_lossy(&self.output.lock().expect("output lock")).into_owned()
    }

    /// Waits until the TUI has entered the alternate screen and drawn the
    /// tracked job.
    fn wait_until_drawn(&mut self, job_id: &str) {
        let started = std::time::Instant::now();
        loop {
            let text = self.output_text();
            if let Some(screen) = text.split("\x1b[?1049h").nth(1)
                && screen.contains(job_id)
            {
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll watch") {
                panic!("watch exited with {status} before it drew the TUI:\n{text}");
            }
            assert!(
                started.elapsed() < Duration::from_secs(60),
                "watch never drew the TUI:\n{text}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    /// Closes the master side, as a terminal emulator or SSH server does when
    /// its window or connection goes away.
    fn close_master(&mut self) {
        self.close_master
            .store(true, std::sync::atomic::Ordering::SeqCst);
        if let Some(reader) = self.reader.take() {
            reader.join().expect("pty reader");
        }
    }

    /// The exit status once the process has ended, or a panic (after SIGKILL)
    /// when it is still running after `within`.
    fn wait_for_exit(&mut self, within: Duration, what: &str) -> std::process::ExitStatus {
        let started = std::time::Instant::now();
        loop {
            if let Some(status) = self.child.try_wait().expect("poll watch") {
                return status;
            }
            if started.elapsed() > within {
                let _ = self.child.kill();
                let _ = self.child.wait();
                panic!("watch was still running {within:?} after {what}");
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}
impl Drop for PtyWatch {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
        self.close_master();
    }
}
#[test]
fn watch_ui_exits_promptly_when_its_controlling_terminal_closes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let mut watch = PtyWatch::start(tmpdir.path(), &compose, true);
    watch.wait_until_drawn("12345");
    watch.close_master();
    let status = watch.wait_for_exit(Duration::from_secs(3), "its terminal closed");
    assert_eq!(status.code(), Some(129), "{status}");
}
#[test]
fn watch_ui_exits_promptly_when_a_terminal_without_hangup_signal_closes() {
    // Outside the terminal's session no SIGHUP arrives: only the terminal
    // itself (end-of-file, POLLHUP) says that it is gone.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let mut watch = PtyWatch::start(tmpdir.path(), &compose, false);
    watch.wait_until_drawn("12345");
    watch.close_master();
    let status = watch.wait_for_exit(Duration::from_secs(3), "its terminal closed");
    assert_eq!(status.code(), Some(129), "{status}");
}
#[test]
fn watch_ui_exits_with_status_143_on_sigterm_while_idle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (compose, _record) = write_watch_fixture(&tmpdir);
    let mut watch = PtyWatch::start(tmpdir.path(), &compose, true);
    watch.wait_until_drawn("12345");
    let rc = unsafe { libc::kill(watch.child.id() as libc::pid_t, libc::SIGTERM) };
    assert_eq!(rc, 0, "failed to send SIGTERM");
    let status = watch.wait_for_exit(Duration::from_secs(3), "SIGTERM");
    assert_eq!(status.code(), Some(143), "{status}");
    watch.drain_output();
    let output = watch.output_text();
    let after_screen = output.rsplit("\x1b[?1049h").next().unwrap_or_default();
    assert!(
        after_screen.contains("\x1b[?1049l"),
        "the terminal was not restored before the exit"
    );
}
#[test]
fn submit_watch_falls_back_when_ui_initialization_fails() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "12345",
            terminal_state: "COMPLETED",
            final_log_line: "ready",
            include_sacct_gap: true,
        })
        .build();

    let submit = run_cli_with_env(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("path"),
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("path"),
        ],
        &[
            ("HPC_COMPOSE_FORCE_WATCH_UI", "1"),
            ("HPC_COMPOSE_DISABLE_WATCH_UI", "1"),
        ],
    );
    assert_success(&submit);
    let stdout = stdout_text(&submit);
    assert!(stdout.contains("watching job 12345"));
    assert!(stdout.contains("[app] ready"));
    assert!(stdout.contains("scheduler state: COMPLETED (sacct)"));
    assert!(stderr_text(&submit).contains("falling back to line mode"));
}
#[test]
fn submit_watch_covers_completed_and_failed_states() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());

    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "12345",
            terminal_state: "COMPLETED",
            final_log_line: "ready",
            include_sacct_gap: true,
        })
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "12346",
            terminal_state: "FAILED",
            final_log_line: "boom",
            include_sacct_gap: false,
        })
        .build();

    let success = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("path"),
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("path"),
        ],
    );
    assert_success(&success);
    let success_stdout = stdout_text(&success);
    assert!(success_stdout.contains("watching job 12345"));
    assert!(!success_stdout.contains("scheduler state: unknown (local-only)"));
    assert!(success_stdout.contains("scheduler state: COMPLETED (sacct)"));
    assert!(success_stdout.contains("[app] ready"));

    let failure = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("path"),
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("path"),
        ],
    );
    assert_failure(&failure);
    assert!(stdout_text(&failure).contains("[app] boom"));
    assert!(stderr_text(&failure).contains("finished in scheduler state FAILED"));
}
/// What a finished job left in its tracked directory before the scheduler
/// reported it terminal.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TrackedEvidence {
    /// Nothing: the batch script never recorded how the job ended.
    None,
    /// The runtime state only, as for a job without `slurm.metrics`.
    StateOnly,
    /// The runtime state, host facts, and GPU samples for the whole run.
    StateAndGpuMetrics,
}
/// Writes the evidence a real batch script would have left for `job_id` into
/// a staging directory and returns it.
fn write_tracked_evidence(
    tmpdir: &Path,
    job_id: &str,
    evidence: TrackedEvidence,
    succeeded: bool,
) -> PathBuf {
    const STARTED_AT: u64 = 1_700_000_010;
    const FINISHED_AT: u64 = STARTED_AT + 120;
    let dir = tmpdir.join(format!("evidence-{job_id}"));
    fs::create_dir_all(&dir).expect("evidence dir");
    if evidence == TrackedEvidence::None {
        return dir;
    }
    let exit_code = if succeeded { 0 } else { 1 };
    fs::write(
        dir.join("state.json"),
        serde_json::json!({
            "job_status": if succeeded { "completed" } else { "failed" },
            "lifecycle": "terminal",
            "job_started_at": STARTED_AT,
            "job_finished_at": FINISHED_AT,
            "job_exit_code": exit_code,
            "services": [{
                "service_name": "app",
                "started_at": STARTED_AT,
                "finished_at": FINISHED_AT,
                "last_exit_code": exit_code,
                "completed_successfully": succeeded,
                "readiness_configured": false
            }]
        })
        .to_string(),
    )
    .expect("state.json");
    if evidence == TrackedEvidence::StateAndGpuMetrics {
        fs::write(
            dir.join("host.json"),
            serde_json::json!({
                "schema_version": 1,
                "node_count": 1,
                "gpus": [{"vendor": "nvidia", "name": "NVIDIA RTX 4090", "memory_total_mib": 24564}]
            })
            .to_string(),
        )
        .expect("host.json");
        // The GPU idles for the first 30 seconds, then works at 82 %.
        write_gpu_sampler_output(&dir, STARTED_AT, 30, 82);
    }
    dir
}
/// The receipt follows the terminal's glyph support, so each run states the
/// locale and terminal it is checked under.
const UTF8_TERMINAL: &[(&str, &str)] = &[("LC_ALL", "en_US.UTF-8"), ("TERM", "xterm-256color")];
const ASCII_TERMINAL: &[(&str, &str)] = &[("LC_ALL", "C"), ("TERM", "dumb")];
/// A project whose watched runs end against a fake scheduler, with the
/// evidence a real batch script would have left in the tracked directory.
struct WatchedRuns {
    tmpdir: tempfile::TempDir,
    _cache_root: tempfile::TempDir,
    compose: PathBuf,
    enroot: PathBuf,
    srun: PathBuf,
}
impl WatchedRuns {
    fn new() -> Self {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cache_root = safe_cache_dir();
        let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
        let enroot = write_fake_enroot(tmpdir.path());
        let srun = write_fake_srun(tmpdir.path());
        Self {
            tmpdir,
            _cache_root: cache_root,
            compose,
            enroot,
            srun,
        }
    }

    fn root(&self) -> &Path {
        self.tmpdir.path()
    }

    /// The fake `squeue` and `sacct` of one job: both read the state files the
    /// fake `sbatch` advances.
    fn scheduler_for(&self, job_id: &str) -> (PathBuf, PathBuf, PathBuf, PathBuf) {
        let squeue_state = self.root().join(format!("receipt-{job_id}-squeue.state"));
        let sacct_state = self.root().join(format!("receipt-{job_id}-sacct.state"));
        let squeue = write_fake_squeue(self.root(), &squeue_state);
        let sacct = write_fake_sacct(self.root(), &sacct_state);
        (squeue_state, sacct_state, squeue, sacct)
    }

    /// A watched `up` whose scheduler ends in `scheduler_state` while the
    /// tracked evidence records `tracked_succeeded`.
    fn up_ending_in(
        &self,
        job_id: &str,
        evidence: TrackedEvidence,
        tracked_succeeded: bool,
        scheduler_state: &str,
        extra: &[&str],
    ) -> std::process::Output {
        let (squeue_state, sacct_state, real_squeue, sacct) = self.scheduler_for(job_id);
        let counter_file = self.root().join(format!("receipt-{job_id}-squeue.count"));
        let squeue_up = self.root().join(format!("squeue-receipt-{job_id}"));
        write_script(
            &squeue_up,
            &format!(
                r#"#!/bin/sh
set -eu
count="$(cat '{counter}' 2>/dev/null || echo 0)"
if [ "$count" = "0" ]; then
  printf '1\n' > '{counter}'
  printf 'NONE\n' > '{squeue_state}'
  printf 'RUNNING\n'
  exit 0
fi
exec '{real_squeue}' "$@"
"#,
                counter = counter_file.display(),
                squeue_state = squeue_state.display(),
                real_squeue = real_squeue.display(),
            ),
        );
        let evidence_dir = write_tracked_evidence(self.root(), job_id, evidence, tracked_succeeded);
        let job_dir = self.root().join(".hpc-compose").join(job_id);
        let log_dir = job_dir.join("logs");
        let service_log = log_dir.join(log_file_name_for_service("app"));
        let sbatch = self.root().join(format!("sbatch-with-evidence-{job_id}"));
        write_script(
            &sbatch,
            &format!(
                r#"#!/bin/sh
set -eu
mkdir -p '{job_dir}' '{log_dir}'
cp -R '{evidence}/.' '{job_dir}/'
printf 'booting\nready\n' > '{service_log}'
printf '0\n' > '{counter}'
printf 'RUNNING\n' > '{squeue_state}'
printf '%s\n' '{scheduler_state}' > '{sacct_state}'
echo "Submitted batch job {job_id}"
"#,
                job_dir = job_dir.display(),
                log_dir = log_dir.display(),
                evidence = evidence_dir.display(),
                service_log = service_log.display(),
                counter = counter_file.display(),
                squeue_state = squeue_state.display(),
                sacct_state = sacct_state.display(),
                scheduler_state = scheduler_state,
                job_id = job_id,
            ),
        );
        let mut args = vec![
            "up",
            "-f",
            self.compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--watch-mode",
            "line",
            "--enroot-bin",
            self.enroot.to_str().expect("path"),
            "--srun-bin",
            self.srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue_up.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ];
        args.extend_from_slice(extra);
        let mut envs = UTF8_TERMINAL.to_vec();
        envs.push(("HPC_COMPOSE_INTERNAL_POLL_MS", "10"));
        run_cli_with_env(self.root(), &args, &envs)
    }

    /// A watched `up` whose scheduler and tracked evidence agree.
    fn up(
        &self,
        job_id: &str,
        evidence: TrackedEvidence,
        succeeds: bool,
        extra: &[&str],
    ) -> std::process::Output {
        self.up_ending_in(
            job_id,
            evidence,
            succeeds,
            if succeeds { "COMPLETED" } else { "FAILED" },
            extra,
        )
    }

    /// `watch` on a job an earlier `up` already ran to its end.
    fn watch_finished(
        &self,
        job_id: &str,
        envs: &[(&str, &str)],
        extra: &[&str],
    ) -> std::process::Output {
        let (_, _, squeue, sacct) = self.scheduler_for(job_id);
        let mut args = vec![
            "watch",
            "-f",
            self.compose.to_str().expect("path"),
            "--job-id",
            job_id,
            "--watch-mode",
            "line",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ];
        args.extend_from_slice(extra);
        run_cli_with_env(self.root(), &args, envs)
    }

    fn receipt_command(&self, job_id: &str) -> String {
        format!("hpc-compose stats --job-id {job_id} --receipt")
    }
}
#[test]
fn watched_up_ends_with_summary_receipt_unless_quiet_or_no_receipt() {
    let runs = WatchedRuns::new();
    let full_receipt_hint =
        |job_id: &str| format!("Full receipt: {}", runs.receipt_command(job_id));

    let completed = runs.up("12351", TrackedEvidence::StateAndGpuMetrics, true, &[]);
    assert_success(&completed);
    let stdout = stdout_text(&completed);
    let summary_at = stdout.find("Watch summary:").expect("watch summary");
    let receipt_at = stdout
        .find("HPC-COMPOSE · RUN RECEIPT")
        .unwrap_or_else(|| panic!("receipt missing:\n{stdout}"));
    assert!(
        summary_at < receipt_at,
        "the receipt follows the watch summary:\n{stdout}"
    );
    for expected in [
        "✓ COMPLETED",
        "job #12351",
        "WHAT RAN",
        "✓ app",
        "WHAT IT COST",
        "WALL TIME",
        "GPU ENERGY",
        "GPU IDLE",
        "HOW MUCH WAS MEASURED",
        "TELEMETRY UPTIME",
        "EVIDENCE HASH",
    ] {
        assert!(stdout.contains(expected), "missing {expected}:\n{stdout}");
    }
    assert!(
        !stdout.contains("DETAILS") && !stdout.contains("GPU UTIL"),
        "the automatic receipt is the summary layout:\n{stdout}"
    );
    assert!(
        stdout.trim_end().ends_with(&full_receipt_hint("12351")),
        "the last line names the full receipt command:\n{stdout}"
    );

    // The hinted command prints the same run with its details.
    let full = run_cli(
        runs.root(),
        &[
            "stats",
            "-f",
            runs.compose.to_str().expect("path"),
            "--job-id",
            "12351",
            "--receipt",
        ],
    );
    assert_success(&full);
    let full_stdout = stdout_text(&full);
    assert!(full_stdout.contains("job #12351"), "{full_stdout}");
    assert!(full_stdout.contains("DETAILS"), "{full_stdout}");
    assert!(full_stdout.contains("GPU UTIL"), "{full_stdout}");

    let no_receipt = runs.up(
        "12352",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    );
    assert_success(&no_receipt);
    let stdout = stdout_text(&no_receipt);
    assert!(stdout.contains("Watch summary:"), "{stdout}");
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
    assert!(!stdout.contains("Full receipt:"), "{stdout}");

    let quiet = runs.up(
        "12353",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--quiet"],
    );
    assert_success(&quiet);
    let stdout = stdout_text(&quiet);
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
    assert!(!stdout.contains("Full receipt:"), "{stdout}");

    // A failed run still leaves its receipt, and still exits non-zero.
    let failed = runs.up("12354", TrackedEvidence::StateAndGpuMetrics, false, &[]);
    assert_failure(&failed);
    let stdout = stdout_text(&failed);
    assert!(stdout.contains("✗ FAILED"), "{stdout}");
    assert!(stdout.contains("job #12354"), "{stdout}");
    assert!(stdout.contains("✗ app"), "{stdout}");
    assert!(
        stdout.trim_end().ends_with(&full_receipt_hint("12354")),
        "{stdout}"
    );
    assert!(stderr_text(&failed).contains("finished in scheduler state FAILED"));

    // A job without metrics states what is known and that nothing was measured.
    let unmeasured = runs.up("12355", TrackedEvidence::StateOnly, true, &[]);
    assert_success(&unmeasured);
    let stdout = stdout_text(&unmeasured);
    for expected in [
        "▲ COMPLETED · not measured",
        "job #12355",
        "✓ app",
        "WALL TIME",
        "metrics were off for this run",
    ] {
        assert!(stdout.contains(expected), "missing {expected}:\n{stdout}");
    }
    assert!(
        !stdout.contains("GPU ENERGY") && !stdout.contains("GPU IDLE"),
        "an unmeasured run states no totals:\n{stdout}"
    );

    // A job whose tracked state never recorded how it ended gets no receipt:
    // it would contradict the final state the scheduler just reported.
    let unrecorded = runs.up("12356", TrackedEvidence::None, true, &[]);
    assert_success(&unrecorded);
    let stdout = stdout_text(&unrecorded);
    assert!(stdout.contains("final state:  COMPLETED"), "{stdout}");
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
    assert!(!stdout.contains("Full receipt:"), "{stdout}");

    // `watch` on the finished job ends the same way as the `up` that ran it.
    let watched = runs.watch_finished("12351", UTF8_TERMINAL, &[]);
    assert_success(&watched);
    let stdout = stdout_text(&watched);
    assert!(stdout.contains("HPC-COMPOSE · RUN RECEIPT"), "{stdout}");
    assert!(
        stdout.trim_end().ends_with(&full_receipt_hint("12351")),
        "{stdout}"
    );
    let watched_without = runs.watch_finished("12351", UTF8_TERMINAL, &["--no-receipt"]);
    assert_success(&watched_without);
    let stdout = stdout_text(&watched_without);
    assert!(stdout.contains("Watch summary:"), "{stdout}");
    assert!(!stdout.contains("RUN RECEIPT"), "{stdout}");
}
#[test]
fn watched_up_leaves_the_receipt_out_when_scheduler_and_tracked_state_disagree() {
    // The scheduler reports a failure the tracked state did not record. A
    // receipt would say `COMPLETED` under a watch summary that says otherwise.
    let runs = WatchedRuns::new();
    let disagreeing = runs.up_ending_in(
        "12361",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        "OUT_OF_MEMORY",
        &[],
    );
    assert_failure(&disagreeing);
    let stdout = stdout_text(&disagreeing);
    assert!(stdout.contains("OUT_OF_MEMORY (failed)"), "{stdout}");
    assert!(
        !stdout.contains("RUN RECEIPT") && !stdout.contains("✓ COMPLETED"),
        "a receipt must not contradict the final state:\n{stdout}"
    );
    assert!(
        stdout.contains(
            "Run receipt left out: the tracked state (COMPLETED) and the scheduler's final state (OUT_OF_MEMORY) differ."
        ),
        "{stdout}"
    );
    assert!(
        stdout
            .trim_end()
            .ends_with(&format!("Run receipt: {}", runs.receipt_command("12361"))),
        "the explicit command is still named:\n{stdout}"
    );
    assert!(
        stderr_text(&disagreeing).contains("finished in scheduler state OUT_OF_MEMORY"),
        "the exit status still follows the scheduler"
    );
}
#[test]
fn watch_prints_the_receipt_in_ascii_when_the_terminal_cannot_show_glyphs() {
    let runs = WatchedRuns::new();
    assert_success(&runs.up(
        "12362",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    ));

    let ascii = runs.watch_finished("12362", ASCII_TERMINAL, &[]);
    assert_success(&ascii);
    let stdout = stdout_text(&ascii);
    let receipt = &stdout[stdout
        .find("+----")
        .unwrap_or_else(|| panic!("ASCII receipt missing:\n{stdout}"))..];
    assert!(receipt.is_ascii(), "{receipt}");
    for expected in [
        "| HPC-COMPOSE, RUN RECEIPT",
        "+ COMPLETED |",
        "| + app",
        "| WHAT IT COST",
        "| TELEMETRY UPTIME",
    ] {
        assert!(receipt.contains(expected), "missing {expected}:\n{receipt}");
    }
    let box_widths: std::collections::BTreeSet<usize> = receipt
        .lines()
        .filter(|line| line.starts_with('|') || line.starts_with('+'))
        .map(str::len)
        .collect();
    assert_eq!(
        box_widths.len(),
        1,
        "every box line keeps one width:\n{receipt}"
    );
    assert!(
        stdout
            .trim_end()
            .ends_with(&format!("Full receipt: {}", runs.receipt_command("12362"))),
        "{stdout}"
    );

    // Explicit `--glyphs ascii` overrides a UTF-8 terminal for the receipt too.
    let forced_ascii = runs.watch_finished("12362", UTF8_TERMINAL, &["--glyphs", "ascii"]);
    assert_success(&forced_ascii);
    let forced_stdout = stdout_text(&forced_ascii);
    let forced_receipt = &forced_stdout[forced_stdout
        .find("+----")
        .unwrap_or_else(|| panic!("ASCII receipt missing for --glyphs ascii:\n{forced_stdout}"))..];
    assert!(forced_receipt.is_ascii(), "{forced_receipt}");

    // `stats --receipt` follows the same terminal glyph support as `watch`.
    let stats_ascii = run_cli_with_env(
        runs.root(),
        &[
            "stats",
            "-f",
            runs.compose.to_str().expect("path"),
            "--job-id",
            "12362",
            "--receipt",
        ],
        ASCII_TERMINAL,
    );
    assert_success(&stats_ascii);
    let stats_stdout = stdout_text(&stats_ascii);
    assert!(
        stats_stdout.starts_with("+----") && stats_stdout.is_ascii(),
        "stats --receipt should render in ASCII on an ASCII terminal:\n{stats_stdout}"
    );
}
#[test]
fn delegated_watch_and_up_name_the_laptop_ready_remote_receipt_command() {
    let runs = WatchedRuns::new();
    assert_success(&runs.up(
        "12363",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    ));

    // A watch delegated with `--remote` receives `--hint-remote` / `--hint-file`
    // / `--hint-profile` and formats the laptop-ready `stats --remote=... --receipt`
    // command instead of exposing the login node's staging path.
    let delegated = runs.watch_finished(
        "12363",
        UTF8_TERMINAL,
        &[
            "--hint-remote",
            "user@login",
            "--hint-file",
            "compose.yaml",
            "--hint-profile",
            "gpu",
        ],
    );
    assert_success(&delegated);
    let stdout = stdout_text(&delegated);
    assert!(stdout.contains("HPC-COMPOSE · RUN RECEIPT"), "{stdout}");
    assert!(stdout.contains("job #12363"), "{stdout}");
    assert!(
        stdout.trim_end().ends_with(
            "Full receipt: hpc-compose stats --remote=user@login -f compose.yaml --profile gpu --job-id 12363 --receipt"
        ),
        "delegated watch should print laptop-ready Full receipt hint:\n{stdout}"
    );

    // `up --remote` forwards the same laptop context via HPC_COMPOSE_HINT_*
    // env vars so the login node's watched `up` prints the laptop-ready command.
    let cluster_12365 = FakeSlurmCluster::builder(runs.root())
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: runs.root(),
            job_id: "12365",
            terminal_state: "COMPLETED",
            final_log_line: "ready",
            include_sacct_gap: true,
        })
        .build();
    let evidence_dir = write_tracked_evidence(
        runs.root(),
        "12365",
        TrackedEvidence::StateAndGpuMetrics,
        true,
    );
    let sbatch = runs.root().join("sbatch-with-evidence-12365");
    write_script(
        &sbatch,
        &format!(
            "#!/bin/sh\nset -eu\nmkdir -p '{job_dir}'\ncp -R '{evidence}/.' '{job_dir}/'\nexec '{scheduler_sbatch}' \"$@\"\n",
            job_dir = runs.root().join(".hpc-compose/12365").display(),
            evidence = evidence_dir.display(),
            scheduler_sbatch = cluster_12365.sbatch_bin().display(),
        ),
    );
    let delegated_up = run_cli_with_env(
        runs.root(),
        &[
            "up",
            "-f",
            runs.compose.to_str().expect("path"),
            "--watch-mode",
            "line",
            "--enroot-bin",
            runs.enroot.to_str().expect("path"),
            "--srun-bin",
            runs.srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            cluster_12365.squeue_bin().to_str().expect("path"),
            "--sacct-bin",
            cluster_12365.sacct_bin().to_str().expect("path"),
        ],
        &[
            ("LC_ALL", "en_US.UTF-8"),
            ("TERM", "xterm-256color"),
            ("HPC_COMPOSE_HINT_REMOTE", "user@login"),
            ("HPC_COMPOSE_HINT_FILES", "[\"local/compose.yaml\"]"),
            ("HPC_COMPOSE_HINT_PROFILE", "gpu"),
        ],
    );
    assert_success(&delegated_up);
    let up_stdout = stdout_text(&delegated_up);
    assert!(
        up_stdout.trim_end().ends_with(
            "Full receipt: hpc-compose stats --remote=user@login -f local/compose.yaml --profile gpu --job-id 12365 --receipt"
        ),
        "delegated up should print laptop-ready Full receipt hint:\n{up_stdout}"
    );

    // Local file artifacts (`--receipt-svg`, `--receipt-backdrop`) still cannot
    // be combined with `--remote`.
    let rejected_svg = run_cli(
        runs.root(),
        &[
            "stats",
            "-f",
            runs.compose.to_str().expect("path"),
            "--job-id",
            "12363",
            "--remote=user@login",
            "--receipt-svg",
            "receipt.svg",
        ],
    );
    assert_eq!(rejected_svg.status.code(), Some(2));
    assert!(
        stderr_text(&rejected_svg).contains("cannot be used with"),
        "{}",
        stderr_text(&rejected_svg)
    );
}
#[test]
fn watch_names_the_receipt_command_instead_of_reading_oversized_logs_or_metrics() {
    let runs = WatchedRuns::new();
    assert_success(&runs.up(
        "12364",
        TrackedEvidence::StateAndGpuMetrics,
        true,
        &["--no-receipt"],
    ));
    let named_command = format!("Run receipt: {}", runs.receipt_command("12364"));
    let assert_left_to_the_command = |what: &str| {
        let oversized = runs.watch_finished("12364", UTF8_TERMINAL, &[]);
        assert_success(&oversized);
        let stdout = stdout_text(&oversized);
        assert!(!stdout.contains("RUN RECEIPT"), "{what}:\n{stdout}");
        assert!(
            stdout.trim_end().ends_with(&named_command),
            "{what}:\n{stdout}"
        );
    };

    // Metric samples are read in full like logs, so they count like logs.
    let oversized_samples = runs
        .root()
        .join(".hpc-compose/12364/metrics/oversized.jsonl");
    fs::File::create(&oversized_samples)
        .and_then(|file| file.set_len(17 * 1024 * 1024))
        .expect("sparse metric samples");
    assert_left_to_the_command("oversized metric samples");
    fs::remove_file(&oversized_samples).expect("remove oversized samples");

    let within_limit = runs.watch_finished("12364", UTF8_TERMINAL, &[]);
    assert_success(&within_limit);
    assert!(
        stdout_text(&within_limit).contains("HPC-COMPOSE · RUN RECEIPT"),
        "{}",
        stdout_text(&within_limit)
    );

    let record: Value = serde_json::from_str(
        &fs::read_to_string(runs.root().join(".hpc-compose/jobs/12364.json")).expect("record"),
    )
    .expect("record json");
    let batch_log = PathBuf::from(record["batch_log"].as_str().expect("batch_log"));
    fs::create_dir_all(batch_log.parent().expect("batch log dir")).expect("batch log dir");
    fs::File::create(&batch_log)
        .and_then(|file| file.set_len(17 * 1024 * 1024))
        .expect("sparse batch log");
    assert_left_to_the_command("oversized batch log");
}
#[test]
fn submit_watch_queue_waits_for_running_before_watch() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("watch-queue-squeue.state");
    let sacct_state = tmpdir.path().join("watch-queue-sacct.state");
    // The real fake squeue/sacct just render whatever these state files hold;
    // the counter wrapper below owns all transitions so nothing depends on
    // wall-clock timing.
    let real_squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    let service_log = log_dir.join(log_file_name_for_service("app"));

    // Invocation-counted squeue: the PENDING -> RUNNING -> gone transition is
    // driven by how many times squeue is polled, not by a background subshell
    // racing the CLI's 1s poll cadence. This makes the ordering deterministic
    // regardless of full-suite load, which is what made the old wall-clock
    // fixture flaky (the 1s RUNNING window was not reliably observed).
    //
    // With PENDING for the first two polls the wait loop always prints at least
    // one "queue state: PENDING" line before the RUNNING poll opens the watch
    // view. The RUNNING poll (exactly once) publishes the service logs and arms
    // the terminal state, then the latch makes squeue report the job as gone so
    // sacct drives the watch to COMPLETED.
    let counter_file = tmpdir.path().join("watch-queue-squeue.count");
    let latch_file = tmpdir.path().join("watch-queue-squeue.latch");
    let squeue = tmpdir.path().join("squeue-counter");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if [[ -e '{latch}' ]]; then
  printf 'NONE\n' > '{squeue_state}'
elif (( count <= 2 )); then
  printf 'PENDING\n' > '{squeue_state}'
else
  printf 'RUNNING\n' > '{squeue_state}'
  mkdir -p '{log_dir}'
  printf 'booting\nready\n' > '{service_log}'
  printf 'COMPLETED\n' > '{sacct_state}'
  : > '{latch}'
fi
exec '{real_squeue}' "$@"
"#,
            counter = counter_file.display(),
            latch = latch_file.display(),
            squeue_state = squeue_state.display(),
            log_dir = log_dir.display(),
            service_log = service_log.display(),
            sacct_state = sacct_state.display(),
            real_squeue = real_squeue.display(),
        ),
    );

    // sbatch just seeds the initial PENDING state and clears any stale sacct
    // record; every subsequent transition is owned by the counter squeue.
    let sbatch = tmpdir.path().join("sbatch-watch-queue");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
mkdir -p '{}'
printf 'PENDING\n' > '{}'
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            log_dir.display(),
            squeue_state.display(),
            sacct_state.display(),
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    let stderr = stderr_text(&output);
    // Queue-wait progress is human diagnostics: it goes to stderr so stdout
    // only carries the watch stream (and stays parseable for --format json).
    assert!(
        stderr.contains("waiting for job 12345 to start"),
        "{stderr}"
    );
    assert!(stderr.contains("queue state: PENDING (squeue)"), "{stderr}");
    assert!(!stdout.contains("queue state:"), "{stdout}");
    assert!(stdout.contains("watching job 12345"));
    // Deterministic: the wait loop observes PENDING, then RUNNING, strictly in
    // that order, before the watch view opens.
    let pending_at = stderr
        .find("queue state: PENDING")
        .expect("pending queue state");
    let running_at = stderr
        .find("queue state: RUNNING")
        .expect("running queue state");
    assert!(
        pending_at < running_at,
        "expected PENDING < RUNNING, got {pending_at} / {running_at}\n{stderr}"
    );
    assert!(stdout.contains("[app] ready"));
}
#[test]
fn submit_watch_queue_warns_once_when_pending_past_threshold() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("watch-queue-pending-squeue.state");
    let sacct_state = tmpdir.path().join("watch-queue-pending-sacct.state");
    let real_squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    let service_log = log_dir.join(log_file_name_for_service("app"));

    // Invocation-counted squeue: poll 1 returns PENDING immediately; poll 2
    // sleeps just past the 1s `--queue-warn-after` threshold so the warning
    // fires once deterministically, then poll 3 transitions to RUNNING and
    // poll 4 finishes cleanly at the fast internal poll interval (20ms).
    let counter_file = tmpdir.path().join("watch-queue-pending-squeue.count");
    let latch_file = tmpdir.path().join("watch-queue-pending-squeue.latch");
    let squeue = tmpdir.path().join("squeue-counter-pending");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if [[ -e '{latch}' ]]; then
  printf 'NONE\n' > '{squeue_state}'
elif (( count <= 2 )); then
  if (( count == 2 )); then
    sleep 1.05 2>/dev/null || sleep 1
  fi
  cat > '{squeue_state}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
START=2026-04-07T12:34:56
PENDING_STATE
else
  printf 'RUNNING\n' > '{squeue_state}'
  mkdir -p '{log_dir}'
  printf 'booting\nready\n' > '{service_log}'
  printf 'COMPLETED\n' > '{sacct_state}'
  : > '{latch}'
fi
exec '{real_squeue}' "$@"
"#,
            counter = counter_file.display(),
            latch = latch_file.display(),
            squeue_state = squeue_state.display(),
            log_dir = log_dir.display(),
            service_log = service_log.display(),
            sacct_state = sacct_state.display(),
            real_squeue = real_squeue.display(),
        ),
    );

    let sbatch = tmpdir.path().join("sbatch-watch-queue-pending");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
mkdir -p '{}'
cat > '{}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
START=2026-04-07T12:34:56
PENDING_STATE
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            log_dir.display(),
            squeue_state.display(),
            sacct_state.display(),
        ),
    );

    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--queue-warn-after",
            "1s",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[("HPC_COMPOSE_INTERNAL_POLL_MS", "20")],
    );
    assert_success(&output);
    // Queue-wait progress (state, pending reason, start estimate) is written to
    // stderr so stdout carries only the watch output.
    let stdout = stdout_text(&output);
    assert!(stdout.contains("watching job 12345"));
    assert!(!stdout.contains("pending reason"), "{stdout}");
    let stderr = stderr_text(&output);
    assert!(stderr.contains("  pending reason: Priority"), "{stderr}");
    assert!(
        stderr.contains("start time: 2026-04-07T12:34:56"),
        "{stderr}"
    );
    assert!(stderr.contains("warning: job 12345 still PENDING after 00:00:01"));
    assert!(stderr.contains("pending reason: Priority"));
    assert_eq!(stderr.matches("still PENDING").count(), 1);
}
#[test]
fn submit_watch_queue_explains_pending_reason_with_stderr_heartbeats() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("heartbeat-squeue.state");
    let sacct_state = tmpdir.path().join("heartbeat-sacct.state");
    let real_squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    let service_log = log_dir.join(log_file_name_for_service("app"));

    // PENDING (Priority) for several polls, then RUNNING -> COMPLETED; the
    // invocation counter keeps the transition deterministic.
    let counter_file = tmpdir.path().join("heartbeat-squeue.count");
    let latch_file = tmpdir.path().join("heartbeat-squeue.latch");
    let squeue = tmpdir.path().join("squeue-heartbeat");
    write_script(
        &squeue,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
count="$(cat '{counter}' 2>/dev/null || echo 0)"
count=$((count + 1))
printf '%s\n' "$count" > '{counter}'
if [[ -e '{latch}' ]]; then
  printf 'NONE\n' > '{squeue_state}'
elif (( count <= 5 )); then
  cat > '{squeue_state}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
PENDING_STATE
else
  printf 'RUNNING\n' > '{squeue_state}'
  mkdir -p '{log_dir}'
  printf 'booting\nready\n' > '{service_log}'
  printf 'COMPLETED\n' > '{sacct_state}'
  : > '{latch}'
fi
exec '{real_squeue}' "$@"
"#,
            counter = counter_file.display(),
            latch = latch_file.display(),
            squeue_state = squeue_state.display(),
            log_dir = log_dir.display(),
            service_log = service_log.display(),
            sacct_state = sacct_state.display(),
            real_squeue = real_squeue.display(),
        ),
    );
    let sbatch = tmpdir.path().join("sbatch-heartbeat");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
mkdir -p '{}'
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            log_dir.display(),
            sacct_state.display(),
        ),
    );

    let output = run_cli_with_env(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
        &[
            ("HPC_COMPOSE_INTERNAL_POLL_MS", "100"),
            ("HPC_COMPOSE_INTERNAL_HEARTBEAT_MS", "50"),
        ],
    );
    assert_success(&output);
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("waiting for job 12345 to start..."),
        "{stderr}"
    );
    // The raw Slurm code is kept and explained in plain English.
    assert!(
        stderr.contains("  pending reason: Priority (queued behind higher-priority jobs)"),
        "{stderr}"
    );
    // A long PENDING phase keeps emitting heartbeats instead of going silent.
    assert!(
        stderr.contains("  still queued (PENDING, Priority) after "),
        "{stderr}"
    );
    // Heartbeats never reuse the one-time --queue-warn-after wording.
    assert!(!stderr.contains("still PENDING"), "{stderr}");
    // Queue-wait progress stays off stdout, which carries only watch output.
    let stdout = stdout_text(&output);
    assert!(stdout.contains("watching job 12345"), "{stdout}");
    assert!(!stdout.contains("pending reason"), "{stdout}");
    assert!(!stdout.contains("still queued"), "{stdout}");
}
#[test]
fn ctrl_c_during_queue_wait_detaches_with_guidance_and_exit_130() {
    use std::os::unix::process::CommandExt;
    use std::time::Instant;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let squeue_state = tmpdir.path().join("sigint-squeue.state");
    let sacct_state = tmpdir.path().join("sigint-sacct.state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sbatch = tmpdir.path().join("sbatch-sigint");
    write_script(
        &sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
cat > '{}' <<'PENDING_STATE'
STATE=PENDING
REASON=Priority
PENDING_STATE
rm -f '{}'
echo "Submitted batch job 12345"
"#,
            squeue_state.display(),
            sacct_state.display(),
        ),
    );

    let stdout_file = tempfile::NamedTempFile::new().expect("stdout file");
    let stderr_file = tempfile::NamedTempFile::new().expect("stderr file");
    let mut command = Command::new(bin_path());
    command
        .current_dir(tmpdir.path())
        .args([
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--watch-queue",
            "--watch-mode",
            "line",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ])
        .env("HPC_COMPOSE_INTERNAL_POLL_MS", "40")
        .stdin(Stdio::null())
        .stdout(Stdio::from(stdout_file.reopen().expect("reopen stdout")))
        .stderr(Stdio::from(stderr_file.reopen().expect("reopen stderr")))
        .process_group(0);
    let mut child = command.spawn().expect("spawn cli");

    // Wait until the CLI is in the queue wait (the job is submitted), then
    // deliver one Ctrl-C to the CLI process only.
    let started = Instant::now();
    loop {
        let stderr = fs::read_to_string(stderr_file.path()).unwrap_or_default();
        if stderr.contains("waiting for job 12345 to start") {
            break;
        }
        if let Some(status) = child.try_wait().expect("poll cli") {
            panic!("cli exited early with {status}:\n{stderr}");
        }
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "cli never reached the queue wait:\n{stderr}"
        );
        thread::sleep(Duration::from_millis(20));
    }
    let rc = unsafe { libc::kill(child.id() as libc::pid_t, libc::SIGINT) };
    assert_eq!(rc, 0, "failed to send SIGINT");

    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll cli") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            panic!(
                "cli did not stop after Ctrl-C:\n{}",
                fs::read_to_string(stderr_file.path()).unwrap_or_default()
            );
        }
        thread::sleep(Duration::from_millis(20));
    };
    let stderr = fs::read_to_string(stderr_file.path()).expect("stderr");
    let stdout = fs::read_to_string(stdout_file.path()).expect("stdout");
    assert_eq!(status.code(), Some(130), "stderr:\n{stderr}");
    // The job keeps its place in the queue, and the user is told how to
    // reattach to or cancel it.
    assert!(stderr.contains("detached"), "{stderr}");
    assert!(
        stderr.contains("job 12345 is still PENDING on the cluster"),
        "{stderr}"
    );
    assert!(
        stderr.contains("hpc-compose watch --job-id 12345"),
        "{stderr}"
    );
    assert!(
        stderr.contains("hpc-compose cancel --job-id 12345"),
        "{stderr}"
    );
    assert!(stderr.contains("interrupted during queue wait"), "{stderr}");
    // A Ctrl-C is not a failure report: no diagnostic dump.
    assert!(!stderr.contains("hpc_compose::error"), "{stderr}");
    assert!(!stdout.contains("detached"), "{stdout}");
}
#[test]
fn ctrl_c_after_sbatch_acknowledged_the_job_keeps_tracking_and_exits_130() {
    let cache_root = safe_cache_dir();
    // sbatch prints its acknowledgement, then the terminal's Ctrl-C reaches
    // the CLI; sbatch either finishes normally or is killed by the same
    // SIGINT (its own process group member).
    for (case, sbatch_tail) in [
        ("sbatch exits 0", "sleep 0.3\nexit 0"),
        ("sbatch killed", "sleep 0.3\nkill -INT $$\nsleep 5"),
    ] {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
        let enroot = write_fake_enroot(tmpdir.path());
        let srun = write_fake_srun(tmpdir.path());
        let sbatch = tmpdir.path().join("sbatch-ack-then-sigint");
        write_script(
            &sbatch,
            &format!(
                "#!/bin/bash\necho \"Submitted batch job 23456\"\nkill -INT $PPID\n{sbatch_tail}\n"
            ),
        );
        let output = run_cli(
            tmpdir.path(),
            &[
                "up",
                "-f",
                compose.to_str().expect("path"),
                "--detach",
                "--enroot-bin",
                enroot.to_str().expect("path"),
                "--srun-bin",
                srun.to_str().expect("path"),
                "--sbatch-bin",
                sbatch.to_str().expect("path"),
            ],
        );
        let stderr = stderr_text(&output);
        assert_eq!(output.status.code(), Some(130), "{case}:\n{stderr}");
        assert!(
            stderr.contains("interrupted during submit; sbatch already accepted job 23456"),
            "{case}:\n{stderr}"
        );
        assert!(
            stderr.contains("hpc-compose watch --job-id 23456"),
            "{case}:\n{stderr}"
        );
        assert!(
            stderr.contains("hpc-compose cancel --job-id 23456"),
            "{case}:\n{stderr}"
        );
        let latest = fs::read_to_string(tmpdir.path().join(".hpc-compose/latest.json"))
            .unwrap_or_else(|err| panic!("{case}: tracking record must persist: {err}"));
        assert!(latest.contains("\"23456\""), "{case}: {latest}");
    }
}
#[test]
fn submit_watch_queue_rejects_incompatible_flags() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (
            vec!["up", "--watch-queue", "--detach"],
            "the argument '--watch-queue' cannot be used with '--detach'",
        ),
        (
            vec!["up", "--watch-queue", "--dry-run"],
            "the argument '--watch-queue' cannot be used with '--dry-run'",
        ),
        (
            vec!["up", "--watch-queue", "--local"],
            "the argument '--watch-queue' cannot be used with '--local'",
        ),
        (vec!["up", "--queue-warn-after", "1s"], "--watch-queue"),
    ];
    for (args, expected) in cases {
        let output = run_cli(tmpdir.path(), &args);
        assert_failure(&output);
        assert!(
            stderr_text(&output).contains(expected),
            "stderr should contain {expected:?}; got {}",
            stderr_text(&output)
        );
    }
}
#[test]
fn submit_watch_skips_when_job_id_is_not_trackable() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let sbatch = tmpdir.path().join("sbatch-no-job-id");
    write_script(
        &sbatch,
        "#!/bin/bash\nset -euo pipefail\necho 'submitted without parsable id'\n",
    );

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--watch-mode",
            "line",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let stdout = stdout_text(&submit);
    let stderr = stderr_text(&submit);
    // Diagnostics go to stderr; stdout keeps an id-less result block.
    assert!(stderr.contains("submitted without parsable id"), "{stderr}");
    assert!(
        stderr.contains("warning: sbatch output did not include a numeric Slurm job id"),
        "{stderr}"
    );
    assert!(
        stderr.contains("notice: skipping watch because the submission is not trackable"),
        "{stderr}"
    );
    assert!(stdout.contains(" Job submitted  ("), "{stdout}");
    assert!(!stdout.contains("Next:"), "{stdout}");
}
#[test]
fn watch_archive_root_renders_offline_summary_without_scheduler() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let archive = root.join("bundle");
    let jobs_dir = archive.join(".hpc-compose/jobs");
    let runtime_dir = archive.join(".hpc-compose/88901");
    let logs_dir = runtime_dir.join("logs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(&logs_dir).expect("logs dir");
    fs::write(logs_dir.join("app.log"), "archived output line\n").expect("app log");
    fs::write(
        runtime_dir.join("state.json"),
        r#"{
  "state_schema_version": 1,
  "backend": "slurm",
  "job_status": "COMPLETED",
  "lifecycle": "terminal",
  "services": [
    {
      "service_name": "app",
      "healthy": true,
      "completed_successfully": true,
      "readiness_configured": true,
      "last_exit_code": 0,
      "started_at": 1700000100,
      "ready_at": 1700000102,
      "finished_at": 1700000120
    }
  ]
}"#,
    )
    .expect("state.json");
    fs::write(
        jobs_dir.join("88901.json"),
        r#"{
  "schema_version": 3,
  "backend": "slurm",
  "kind": "main",
  "job_id": "88901",
  "submitted_at": 1700000090,
  "compose_file": "compose.yaml",
  "submit_dir": ".",
  "script_path": "hpc-compose.sbatch",
  "cache_dir": "cache",
  "batch_log": ".hpc-compose/logs/hpc-compose-88901.out",
  "service_logs": {
    "app": ".hpc-compose/88901/logs/app.log"
  }
}"#,
    )
    .expect("job record");

    let out = run_cli(
        root,
        &[
            "--offline",
            "watch",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88901",
            "--watch-mode",
            "line",
            "--squeue-bin",
            "/nonexistent/squeue",
            "--sacct-bin",
            "/nonexistent/sacct",
        ],
    );
    assert_success(&out);
    let stdout = stdout_text(&out);
    assert!(stdout.contains("88901"), "{stdout}");
    assert!(stdout.contains("COMPLETED"), "{stdout}");
    assert!(stdout.contains("app"), "{stdout}");
}
#[test]
fn fake_slurm_cluster_watch_lifecycle_tracks_distinct_job_timelines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "77001",
            terminal_state: "COMPLETED",
            final_log_line: "done 1",
            include_sacct_gap: false,
        })
        .watch_job_lifecycle(WatchLifecycleSpec {
            project_root: tmpdir.path(),
            job_id: "77002",
            terminal_state: "FAILED",
            final_log_line: "done 2",
            include_sacct_gap: true,
        })
        .build();

    let first = Command::new(cluster.sbatch_bin())
        .output()
        .expect("run first sbatch");
    let second = Command::new(cluster.sbatch_bin())
        .output()
        .expect("run second sbatch");
    assert_success(&first);
    assert_success(&second);
    assert!(stdout_text(&first).contains("Submitted batch job 77001"));
    assert!(stdout_text(&second).contains("Submitted batch job 77002"));
    assert_eq!(cluster.calls("sbatch").len(), 2);
}
