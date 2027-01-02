use super::*;

#[cfg(unix)]
fn write_script(dir: &Path, name: &str, body: &str, executable: bool) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join(name);
    fs::write(&path, body).expect("script");
    let mode = if executable { 0o755 } else { 0o644 };
    fs::set_permissions(&path, fs::Permissions::from_mode(mode)).expect("permissions");
    path
}

#[cfg(unix)]
fn run_after_child_ready(
    command: &mut Command,
    command_name: &str,
    options: ProbeOptions,
    ready_path: &Path,
) -> (Result<ProbeOutput, ProbeError>, Option<Instant>) {
    let readiness_deadline = Instant::now() + Duration::from_secs(10);
    let mut ready_at = None;
    let result = run_with_poller(command, command_name, options, |child| {
        if ready_at.is_none() {
            while !ready_path.exists() {
                if let ChildPoll::Exited(status) = poll_child_exited(child)? {
                    return Ok(ChildPoll::Exited(status));
                }
                if Instant::now() >= readiness_deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "probe fixture did not publish output readiness",
                    ));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            ready_at = Some(Instant::now());
        }
        poll_child_exited(child)
    });
    (result, ready_at)
}

#[cfg(unix)]
#[test]
fn probe_captures_success_and_failure() {
    let temp = tempfile::tempdir().expect("tempdir");
    let success = write_script(
        temp.path(),
        "success",
        "#!/bin/sh\nprintf 'hello'\nprintf 'note' >&2\n",
        true,
    );
    let mut command = Command::new(success);
    let output = run(&mut command, "success", ProbeOptions::default()).expect("success");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"hello");
    assert_eq!(output.stderr, b"note");

    let failure = write_script(temp.path(), "failure", "#!/bin/sh\nexit 7\n", true);
    let mut command = Command::new(failure);
    let output = run(&mut command, "failure", ProbeOptions::default()).expect("capture");
    assert_eq!(output.status.code(), Some(7));
}

#[cfg(unix)]
#[test]
fn probe_timeout_returns_promptly() {
    let temp = tempfile::tempdir().expect("tempdir");
    let published = temp.path().join("published");
    let script = write_script(
        temp.path(),
        "slow",
        &format!(
            "#!/bin/sh\nprintf '123;cluster\\n'\nprintf 'accepted\\n' >&2\n: > {}\nsleep 30\n",
            crate::shell_quote::quote(&published.display().to_string())
        ),
        true,
    );
    let mut command = Command::new(script);
    let (result, ready_at) = run_after_child_ready(
        &mut command,
        "slow",
        ProbeOptions {
            timeout: Duration::from_millis(50),
            ..ProbeOptions::default()
        },
        &published,
    );
    let error = result.expect_err("timeout");
    assert!(matches!(error, ProbeError::TimedOut { .. }));
    assert_eq!(error.captured_stdout(), b"123;cluster\n");
    assert_eq!(error.captured_stderr(), b"accepted\n");
    assert_eq!(error.captured_output_truncated(), (false, false));
    let elapsed = ready_at.expect("child readiness").elapsed();
    assert!(
        elapsed < Duration::from_secs(5),
        "probe did not return promptly after its child published readiness ({elapsed:?})"
    );
}

#[cfg(unix)]
#[test]
fn probe_timeout_marks_bounded_partial_output_as_truncated() {
    let temp = tempfile::tempdir().expect("tempdir");
    let published = temp.path().join("published");
    let script = write_script(
        temp.path(),
        "verbose-timeout",
        &format!(
            "#!/bin/sh\nprintf '123456'\nprintf 'abcdef' >&2\n: > {}\nsleep 10\n",
            crate::shell_quote::quote(&published.display().to_string())
        ),
        true,
    );
    let mut command = Command::new(script);
    let (result, _ready_at) = run_after_child_ready(
        &mut command,
        "verbose timeout",
        ProbeOptions {
            timeout: Duration::from_millis(50),
            max_output_bytes: 3,
        },
        &published,
    );
    let error = result.expect_err("timeout");

    assert!(
        matches!(error, ProbeError::TimedOut { .. }),
        "unexpected error: {error}"
    );
    assert_eq!(error.captured_stdout(), b"123");
    assert_eq!(error.captured_stderr(), b"abc");
    assert_eq!(error.captured_output_truncated(), (true, true));
}

#[cfg(unix)]
#[test]
fn output_limit_error_retains_bounded_output_for_cleanup_protocols() {
    let temp = tempfile::tempdir().expect("tempdir");
    let script = write_script(
        temp.path(),
        "verbose-success",
        "#!/bin/sh\nprintf '999;cluster\\nextra'\nprintf 'stderr-data' >&2\n",
        true,
    );
    let mut command = Command::new(script);
    let error = run(
        &mut command,
        "verbose success",
        ProbeOptions {
            timeout: Duration::from_secs(10),
            max_output_bytes: 12,
        },
    )
    .expect_err("bounded output overflow");

    assert!(matches!(error, ProbeError::OutputLimitExceeded { .. }));
    assert_eq!(error.captured_stdout(), b"999;cluster\n");
    assert_eq!(error.captured_stderr(), b"stderr-data");
    assert_eq!(error.captured_output_truncated(), (true, false));
}

#[cfg(unix)]
#[test]
fn injected_post_spawn_poll_error_cleans_process_group_and_keeps_output() {
    let temp = tempfile::tempdir().expect("tempdir");
    let published = temp.path().join("published");
    let descendant_survived = temp.path().join("descendant-survived");
    let script = write_script(
        temp.path(),
        "poll-error",
        &format!(
            "#!/bin/sh\nprintf '777;cluster\\n'\n(sleep 1; : > {}) &\n: > {}\nsleep 10\n",
            crate::shell_quote::quote(&descendant_survived.display().to_string()),
            crate::shell_quote::quote(&published.display().to_string())
        ),
        true,
    );
    let mut command = Command::new(script);
    let mut ready_at = None;
    let error = run_with_poller(
        &mut command,
        "injected poll error",
        ProbeOptions {
            timeout: Duration::from_secs(10),
            max_output_bytes: 64,
        },
        |_| {
            if published.exists() {
                ready_at = Some(Instant::now());
                Err(io::Error::other("injected child-status poll failure"))
            } else {
                Ok(ChildPoll::Running)
            }
        },
    )
    .expect_err("injected post-spawn failure");

    assert!(matches!(error, ProbeError::PostSpawnIo { .. }));
    assert_eq!(error.captured_stdout(), b"777;cluster\n");
    assert!(
        ready_at.expect("child readiness").elapsed() < Duration::from_secs(1),
        "post-spawn cleanup did not return promptly after child readiness"
    );
    std::thread::sleep(Duration::from_millis(1_200));
    assert!(
        !descendant_survived.exists(),
        "post-spawn I/O failure left a probe descendant alive"
    );
}

#[test]
fn pipe_read_error_retains_bytes_read_before_failure() {
    struct PartialThenError {
        emitted: bool,
    }

    impl Read for PartialThenError {
        fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
            if self.emitted {
                return Err(io::Error::other("injected pipe read failure"));
            }
            self.emitted = true;
            let bytes = b"888;cluster\n";
            buffer[..bytes.len()].copy_from_slice(bytes);
            Ok(bytes.len())
        }
    }

    let capture = join_pipe(
        PipeReader::start(Some(PartialThenError { emitted: false }), 64),
        "stdout",
    );
    assert_eq!(capture.output.bytes, b"888;cluster\n");
    assert!(capture.error.is_some());
}

#[test]
fn pipe_reader_join_failure_becomes_captured_io_error() {
    struct BrokenPipe;
    impl Read for BrokenPipe {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            panic!("injected pipe reader panic");
        }
    }
    let capture = join_pipe(PipeReader::start(Some(BrokenPipe), 64), "stderr");
    assert!(capture.output.bytes.is_empty());
    assert!(
        capture
            .error
            .expect("join failure")
            .to_string()
            .contains("reader thread panicked")
    );
}

#[cfg(unix)]
#[test]
fn probe_timeout_kills_background_descendant_holding_pipes() {
    let temp = tempfile::tempdir().expect("tempdir");
    let published = temp.path().join("published");
    let script = write_script(
        temp.path(),
        "background",
        &format!(
            "#!/bin/sh\nsleep 2 &\n: > {}\nexit 0\n",
            crate::shell_quote::quote(&published.display().to_string())
        ),
        true,
    );
    let mut command = Command::new(script);
    let (result, ready_at) = run_after_child_ready(
        &mut command,
        "background",
        ProbeOptions {
            timeout: Duration::from_millis(50),
            ..ProbeOptions::default()
        },
        &published,
    );
    let error = result.expect_err("background process must not extend the probe indefinitely");
    assert!(matches!(error, ProbeError::TimedOut { .. }));
    assert!(ready_at.expect("child readiness").elapsed() < Duration::from_secs(1));
}

#[test]
fn timeout_cleanup_keeps_acknowledgement_when_a_descendant_holds_the_pipe_open() {
    use std::sync::mpsc;

    struct HeldOpen {
        ready: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
    }
    impl Read for HeldOpen {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            self.ready.send(()).unwrap();
            let _ = self.release.recv_timeout(Duration::from_secs(5));
            Ok(0)
        }
    }
    let (ready, waiting) = mpsc::channel();
    let (release, held) = mpsc::channel();
    let pipe = io::Cursor::new(b"123;cluster\nmore").chain(HeldOpen {
        ready,
        release: held,
    });
    let stdout = PipeReader::start(Some(pipe), 12);
    let stderr = PipeReader::start(Some(io::Cursor::new(b"accepted")), 128);
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    let started = Instant::now();
    let (ack, diagnostic) = finish_timed_out_pipe_readers(stdout, stderr);
    drop(release);
    assert!(started.elapsed() < Duration::from_secs(2));
    assert_eq!(ack.bytes, b"123;cluster\n");
    assert!(ack.truncated);
    assert_eq!(diagnostic.bytes, b"accepted");
    assert!(!diagnostic.truncated);
}

#[cfg(unix)]
#[test]
fn probe_drains_but_only_retains_bounded_output() {
    let temp = tempfile::tempdir().expect("tempdir");
    let script = write_script(
        temp.path(),
        "verbose",
        "#!/bin/sh\ni=0; while [ $i -lt 10000 ]; do printf x; printf y >&2; i=$((i+1)); done\n",
        true,
    );
    let mut command = Command::new(script);
    let error = run(
        &mut command,
        "verbose",
        ProbeOptions {
            max_output_bytes: 128,
            ..ProbeOptions::default()
        },
    )
    .expect_err("oversized output");
    assert!(matches!(
        error,
        ProbeError::OutputLimitExceeded {
            stdout_truncated: true,
            stderr_truncated: true,
            ..
        }
    ));
}

#[cfg(unix)]
#[test]
fn executable_lookup_rejects_directory_and_non_executable_file() {
    let temp = tempfile::tempdir().expect("tempdir");
    assert!(matches!(
        resolve_executable(temp.path().to_str().expect("path")),
        Err(ExecutableError::NotAFile(_))
    ));
    let file = write_script(temp.path(), "plain", "#!/bin/sh\n", false);
    assert!(matches!(
        resolve_executable(file.to_str().expect("path")),
        Err(ExecutableError::NotExecutable(_))
    ));
}

#[cfg(unix)]
#[test]
fn poll_child_exited_keeps_child_unreaped_until_explicit_wait() {
    let temp = tempfile::tempdir().expect("tempdir");
    let script = write_script(temp.path(), "fast-exit", "#!/bin/sh\nexit 7\n", true);
    let mut command = Command::new(script);
    configure_process_group(&mut command);
    let mut child = command.spawn().expect("spawn");
    let pid = i32::try_from(child.id()).expect("valid child pid");
    assert!(pid > 0);

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match poll_child_exited(&mut child).expect("poll child") {
            ChildPoll::Exited(None) => break,
            ChildPoll::Exited(Some(_)) => panic!("unix poll must not reap via try_wait"),
            ChildPoll::Running => {
                assert!(Instant::now() < deadline, "child did not exit in time");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
    }

    // Because `waitid(..., WNOWAIT)` does not reap the child, a second poll
    // still observes the exited zombie and the PID remains reserved in the
    // process table until `child.wait()` runs.
    assert!(matches!(
        poll_child_exited(&mut child).expect("second poll"),
        ChildPoll::Exited(None)
    ));
    assert_eq!(
        unsafe { libc::kill(pid, 0) },
        0,
        "un-reaped zombie must keep PID reserved"
    );

    let status = child.wait().expect("reap child");
    assert_eq!(status.code(), Some(7));
}

#[cfg(unix)]
#[test]
fn probe_captures_signal_terminated_child_status() {
    use std::os::unix::process::ExitStatusExt;

    let temp = tempfile::tempdir().expect("tempdir");
    let script = write_script(temp.path(), "self-term", "#!/bin/sh\nkill -TERM $$\n", true);
    let mut command = Command::new(script);
    let output = run(&mut command, "self-term", ProbeOptions::default()).expect("capture");
    assert_eq!(output.status.signal(), Some(libc::SIGTERM));
}

#[test]
fn probe_and_executable_error_formatting_and_sources() {
    use std::error::Error;

    let both = ProbeError::OutputLimitExceeded {
        command_name: "probe".to_string(),
        binary: "/bin/probe".to_string(),
        max_output_bytes: 16,
        stdout: vec![],
        stderr: vec![],
        stdout_truncated: true,
        stderr_truncated: true,
    };
    assert!(both.detail().contains("stdout and stderr"));
    assert!(both.source().is_none());

    let stderr_only = ProbeError::OutputLimitExceeded {
        command_name: "probe".to_string(),
        binary: "/bin/probe".to_string(),
        max_output_bytes: 16,
        stdout: vec![],
        stderr: vec![],
        stdout_truncated: false,
        stderr_truncated: true,
    };
    assert!(stderr_only.detail().contains("16-byte stderr"));

    let neither = ProbeError::OutputLimitExceeded {
        command_name: "probe".to_string(),
        binary: "/bin/probe".to_string(),
        max_output_bytes: 16,
        stdout: vec![],
        stderr: vec![],
        stdout_truncated: false,
        stderr_truncated: false,
    };
    assert!(neither.detail().contains("16-byte output"));

    let post_spawn = ProbeError::PostSpawnIo {
        command_name: "probe".to_string(),
        binary: "/bin/probe".to_string(),
        operation: "reading status",
        source: io::Error::other("boom"),
        stdout: b"out".to_vec(),
        stderr: b"err".to_vec(),
        stdout_truncated: false,
        stderr_truncated: false,
    };
    assert!(
        post_spawn
            .to_string()
            .contains("failed while reading status")
    );
    assert!(post_spawn.source().is_some());

    let io_err = ProbeError::Io(io::Error::other("raw io"));
    assert_eq!(io_err.to_string(), "raw io");
    assert!(io_err.captured_stdout().is_empty());
    assert!(io_err.captured_stderr().is_empty());
    assert_eq!(io_err.captured_output_truncated(), (false, false));
    assert!(io_err.source().is_some());

    let unavail = ProbeError::Unavailable {
        command_name: "tool".to_string(),
        binary: "/bin/tool".to_string(),
        source: io::Error::other("other cause"),
    };
    assert!(unavail.detail().contains("tool unavailable at '/bin/tool'"));
    assert!(unavail.source().is_some());

    let timed_out = ProbeError::TimedOut {
        command_name: "tool".to_string(),
        binary: "/bin/tool".to_string(),
        timeout: Duration::from_secs(1),
        stdout: vec![],
        stderr: vec![],
        stdout_truncated: false,
        stderr_truncated: false,
    };
    assert!(timed_out.source().is_none());
    assert!(
        timed_out
            .detail()
            .contains("tool timed out after 1.0s at '/bin/tool'"),
        "{}",
        timed_out.detail()
    );

    let stdout_only = ProbeError::OutputLimitExceeded {
        command_name: "probe".to_string(),
        binary: "/bin/probe".to_string(),
        max_output_bytes: 16,
        stdout: vec![],
        stderr: vec![],
        stdout_truncated: true,
        stderr_truncated: false,
    };
    assert!(
        stdout_only
            .detail()
            .contains("16-byte stdout capture limit"),
        "{}",
        stdout_only.detail()
    );

    assert!(
        command_unavailable_detail(
            "tool",
            "/bin/tool",
            &io::Error::new(io::ErrorKind::PermissionDenied, "denied")
        )
        .contains("tool not executable at '/bin/tool'")
    );
    assert!(
        command_unavailable_detail(
            "tool",
            "/bin/tool",
            &io::Error::new(io::ErrorKind::NotFound, "missing")
        )
        .contains("tool not available at '/bin/tool'")
    );

    let nf = ExecutableError::NotFound("sbatch".to_string());
    assert!(nf.to_string().contains("was not found"));
    assert!(nf.source().is_none());

    let naf = ExecutableError::NotAFile(PathBuf::from("/tmp"));
    assert!(naf.to_string().contains("is not a file"));
    assert!(naf.source().is_none());

    let ne = ExecutableError::NotExecutable(PathBuf::from("/tmp/plain"));
    assert!(ne.to_string().contains("is not executable"));
    assert!(ne.source().is_none());

    let meta = ExecutableError::Metadata {
        path: PathBuf::from("/tmp/x/y"),
        source: io::Error::other("enotdir"),
    };
    assert!(meta.to_string().contains("failed to inspect"));
    assert!(meta.source().is_some());

    // Path beneath a regular file surfaces ExecutableError::Metadata and ProbeError::Io.
    let temp = tempfile::tempdir().expect("tempdir");
    let regular = temp.path().join("regular");
    fs::write(&regular, "x").expect("write regular");
    let under_regular = regular.join("bin");
    assert!(matches!(
        resolve_executable(under_regular.to_str().expect("utf8")),
        Err(ExecutableError::Metadata { .. })
    ));
    let mut cmd = Command::new(&under_regular);
    assert!(matches!(
        run(&mut cmd, "under-regular", ProbeOptions::default()),
        Err(ProbeError::Io(_))
    ));
}

#[cfg(unix)]
#[test]
fn poll_reap_and_late_pipe_edge_cases() {
    use std::sync::mpsc;

    let temp = tempfile::tempdir().expect("tempdir");
    let script = temp.path().join("ok-exit");
    crate::platform::write_test_script(&script, "#!/bin/sh\nprintf ok\n");

    // Poller returning Exited(Some(status)) hits the pre-reaped branch.
    let mut cmd = Command::new(&script);
    let output = run_with_poller(&mut cmd, "ok-exit", ProbeOptions::default(), |child| {
        Ok(ChildPoll::Exited(Some(child.wait()?)))
    })
    .expect("pre-reaped child");
    assert!(output.status.success());
    assert_eq!(output.stdout, b"ok");

    // Polling or terminating an already-reaped child exercises error/fallback branches.
    let mut reaped = Command::new(&script)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn");
    let _ = reaped.wait().expect("wait");
    assert!(poll_child_exited(&mut reaped).is_err());
    terminate_process_group(&mut reaped);

    // If the child is externally reaped before `run_with_poller` calls `child.wait()`,
    // reaping fails and returns `PostSpawnIo { operation: "reaping child status", .. }`.
    let mut cmd2 = Command::new(&script);
    let reap_err = run_with_poller(&mut cmd2, "reap-fail", ProbeOptions::default(), |child| {
        let pid = i32::try_from(child.id()).expect("pid");
        let mut status: libc::c_int = 0;
        loop {
            let rc = unsafe { libc::waitpid(pid, &mut status, 0) };
            if rc == pid {
                break;
            }
            let err = io::Error::last_os_error();
            if err.kind() != io::ErrorKind::Interrupted {
                return Err(err);
            }
        }
        Ok(ChildPoll::Exited(None))
    })
    .expect_err("reaping already-reaped child should fail");
    assert!(matches!(
        reap_err,
        ProbeError::PostSpawnIo {
            operation: "reaping child status",
            ..
        }
    ));

    // Late bytes arriving after `take_output` cause the reader loop to break cleanly.
    struct LateWriter {
        ready: mpsc::Sender<()>,
        release: mpsc::Receiver<()>,
        step: u8,
    }
    impl Read for LateWriter {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.step {
                0 => {
                    self.step = 1;
                    self.ready.send(()).unwrap();
                    let _ = self.release.recv_timeout(Duration::from_secs(5));
                    buf[0] = b'z';
                    Ok(1)
                }
                _ => Ok(0),
            }
        }
    }
    let (ready_tx, ready_rx) = mpsc::channel();
    let (rel_tx, rel_rx) = mpsc::channel();
    let reader = PipeReader::start(
        Some(LateWriter {
            ready: ready_tx,
            release: rel_rx,
            step: 0,
        }),
        16,
    );
    ready_rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let taken = reader.take_output();
    assert!(taken.bytes.is_empty());
    let _ = rel_tx.send(());
    if let Some(handle) = reader.handle {
        handle.join().expect("join").expect("ok");
    }
}

#[cfg(unix)]
#[test]
fn capture_pipe_reader_bytes_by_and_resolve_executable_paths() {
    let temp = tempfile::tempdir().expect("tempdir");
    let echo_script = temp.path().join("echo-arg");
    crate::platform::write_test_script(&echo_script, "#!/bin/sh\nprintf '%s\\n' \"$1\"\n");

    let out = capture(&echo_script, &["hello"], "echo-arg").expect("capture");
    assert!(out.status.success());
    assert_eq!(out.stdout, b"hello\n");

    // PipeReader retries on EINTR and bytes_by returns collected bytes.
    struct InterruptOnce {
        step: u8,
    }
    impl Read for InterruptOnce {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self.step {
                0 => {
                    self.step = 1;
                    Err(io::Error::new(io::ErrorKind::Interrupted, "eintr"))
                }
                1 => {
                    self.step = 2;
                    buf[..2].copy_from_slice(b"ok");
                    Ok(2)
                }
                _ => Ok(0),
            }
        }
    }
    let bytes = PipeReader::start(Some(InterruptOnce { step: 0 }), 32)
        .bytes_by(Instant::now() + Duration::from_secs(1));
    assert_eq!(bytes, b"ok");

    // Explicit executable path succeeds; explicit missing path returns NotFound.
    assert_eq!(
        resolve_executable(echo_script.to_str().expect("utf8")).expect("resolve explicit"),
        echo_script
    );
    let missing = temp.path().join("does-not-exist");
    assert!(matches!(
        resolve_executable(missing.to_str().expect("utf8")),
        Err(ExecutableError::NotFound(_))
    ));

    // PATH-based resolution skips NotFound, remembers unsuitable entries, and handles unset PATH.
    struct PathRestore(Option<std::ffi::OsString>);
    impl Drop for PathRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.0.take() {
                    Some(val) => std::env::set_var("PATH", val),
                    None => std::env::remove_var("PATH"),
                }
            }
        }
    }

    let dir_empty = temp.path().join("path-empty");
    let dir_bad = temp.path().join("path-bad");
    let dir_good = temp.path().join("path-good");
    fs::create_dir_all(&dir_empty).expect("mkdir empty");
    fs::create_dir_all(&dir_bad).expect("mkdir bad");
    fs::create_dir_all(&dir_good).expect("mkdir good");
    let _bad_tool = write_script(&dir_bad, "myprobe", "#!/bin/sh\n", false);
    let good_tool = dir_good.join("myprobe");
    crate::platform::write_test_script(&good_tool, "#!/bin/sh\nexit 0\n");

    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = PathRestore(std::env::var_os("PATH"));

    // Non-executable entry in dir_bad is bypassed when dir_good provides an executable.
    let joined_both = std::env::join_paths([&dir_empty, &dir_bad, &dir_good]).expect("join_paths");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var("PATH", &joined_both);
    }
    assert_eq!(
        resolve_executable("myprobe").expect("resolve via PATH"),
        good_tool
    );
    assert!(matches!(
        resolve_executable("definitely-missing-probe-tool-xyz"),
        Err(ExecutableError::NotFound(_))
    ));

    // When only an unsuitable entry exists on PATH, its error is surfaced.
    let joined_bad = std::env::join_paths([&dir_empty, &dir_bad]).expect("join_paths");
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var("PATH", &joined_bad);
    }
    assert!(matches!(
        resolve_executable("myprobe"),
        Err(ExecutableError::NotExecutable(_))
    ));

    // Unset PATH returns NotFound.
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::remove_var("PATH");
    }
    assert!(matches!(
        resolve_executable("myprobe"),
        Err(ExecutableError::NotFound(_))
    ));
}

#[cfg(unix)]
#[test]
fn probe_timeout_during_post_exit_pipe_drain_kills_descendant() {
    let temp = tempfile::tempdir().expect("tempdir");
    let script = temp.path().join("bg-holder");
    crate::platform::write_test_script(&script, "#!/bin/sh\nsleep 10 &\nexit 0\n");

    // Wait until the direct child exits before timing out so execution deterministically
    // enters the post-exit pipe-drain timeout loop.
    let mut command = Command::new(&script);
    let err = run_with_poller(
        &mut command,
        "bg-holder",
        ProbeOptions {
            timeout: Duration::from_millis(120),
            ..ProbeOptions::default()
        },
        |child| {
            let wait_deadline = Instant::now() + Duration::from_secs(5);
            loop {
                match poll_child_exited(child)? {
                    ChildPoll::Exited(status) => return Ok(ChildPoll::Exited(status)),
                    ChildPoll::Running => {
                        if Instant::now() >= wait_deadline {
                            return Ok(ChildPoll::Running);
                        }
                        std::thread::sleep(Duration::from_millis(2));
                    }
                }
            }
        },
    )
    .expect_err("descendant holding pipe open must time out");
    assert!(matches!(err, ProbeError::TimedOut { .. }), "{err}");
    assert!(err.detail().contains("timed out"), "{}", err.detail());
}

#[test]
fn process_inspection_helpers_check_live_invalid_and_script_command_lines() {
    assert!(pid_is_running(std::process::id()));
    assert!(!pid_is_running(0));
    assert!(!pid_is_running(u32::MAX));
    assert!(process_is_alive_non_zombie(std::process::id()));
    assert!(!process_is_alive_non_zombie(0));
    assert!(send_sigterm_if_running(0).is_err());
    assert!(send_sigterm_if_running(u32::MAX).is_err());
    let _ = process_start_epoch(std::process::id());
    assert!(matches!(
        read_process_command_line(std::process::id()),
        ProcessCommandLine::Bytes(_)
    ));
    assert!(matches!(
        read_process_command_line(u32::MAX),
        ProcessCommandLine::Unavailable
    ));

    let script = Path::new("/work/.hpc-compose/jobs/local-1.sbatch");
    assert!(command_line_runs_script(
        "/bin/bash /work/.hpc-compose/jobs/local-1.sbatch",
        script
    ));
    assert!(!command_line_runs_script(
        "bash .hpc-compose/jobs/local-1.sbatch",
        script
    ));
    assert!(!command_line_runs_script(
        "tail -f /work/.hpc-compose/jobs/local-1.sbatch",
        script
    ));
    let spaced = Path::new("/work/with spaces/script.sh");
    assert!(command_line_runs_script(
        "bash\0/work/with spaces/script.sh\0",
        spaced
    ));
    assert!(!command_line_runs_script(
        "bash\0/work/with\0spaces/script.sh\0",
        spaced
    ));
}

#[cfg(unix)]
#[test]
fn process_inspection_handles_zombie_non_utf8_and_sigterm() {
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::process::ExitStatusExt;

    let non_utf8 = Path::new(OsStr::from_bytes(b"/work/dir-\xff/local-1.sbatch"));
    assert!(command_line_bytes_runs_script(
        b"/bin/bash\0/work/dir-\xff/local-1.sbatch\0",
        non_utf8
    ));
    assert!(!command_line_bytes_runs_script(
        b"/bin/bash\0/work/dir-\xfe/local-1.sbatch\0",
        non_utf8
    ));

    let mut sleeper = Command::new("sh")
        .args(["-c", "sleep 30"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn sleeper");
    let pid = sleeper.id();
    assert!(send_sigterm_if_running(pid).expect("send SIGTERM"));
    let status = sleeper.wait().expect("reap sleeper");
    assert_eq!(status.signal(), Some(libc::SIGTERM));
    assert!(!send_sigterm_if_running(pid).expect("reaped pid returns false"));

    let mut zombie = Command::new("sh")
        .args(["-c", "exit 0"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn zombie");
    let zpid = zombie.id();
    let deadline = Instant::now() + Duration::from_secs(2);
    while !process_is_zombie(zpid) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(10));
    }
    assert!(process_is_zombie(zpid));
    assert!(!process_is_alive_non_zombie(zpid));
    let _ = zombie.wait();
}

#[cfg(unix)]
#[test]
fn probe_rejects_non_executable_command_with_permission_denied_unavailable() {
    let temp = tempfile::tempdir().expect("tempdir");
    let non_exec = write_script(temp.path(), "not-exec", "#!/bin/sh\nexit 0\n", false);
    let mut command = Command::new(&non_exec);
    let err = run(&mut command, "not-exec", ProbeOptions::default())
        .expect_err("non-executable script must fail with Unavailable");
    assert!(
        matches!(
            err,
            ProbeError::Unavailable { ref source, .. }
                if source.kind() == io::ErrorKind::PermissionDenied
        ),
        "unexpected error: {err:?}"
    );
    assert!(err.detail().contains("not executable"), "{}", err.detail());
}

#[test]
fn pipe_reader_without_pipe_finishes_immediately_with_empty_output() {
    let reader = PipeReader::start(None::<io::Empty>, 64);
    assert!(reader.is_finished());
    assert!(
        reader
            .bytes_by(Instant::now() + Duration::from_secs(1))
            .is_empty()
    );

    let capture = join_pipe(PipeReader::start(None::<io::Empty>, 64), "stdout");
    assert!(capture.output.bytes.is_empty());
    assert!(!capture.output.truncated);
    assert!(capture.error.is_none());
}

#[cfg(unix)]
#[test]
fn resolve_executable_handles_relative_explicit_path_and_path_directory_shadow() {
    struct PathRestore(Option<std::ffi::OsString>);
    impl Drop for PathRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.0.take() {
                    Some(val) => std::env::set_var("PATH", val),
                    None => std::env::remove_var("PATH"),
                }
            }
        }
    }

    assert!(matches!(
        resolve_executable("./definitely-missing-relative-binary-xyz"),
        Err(ExecutableError::NotFound(_))
    ));

    let temp = tempfile::tempdir().expect("tempdir");
    let path_dir = temp.path().join("bin");
    let shadowed_dir = path_dir.join("shadowed-tool");
    fs::create_dir_all(&shadowed_dir).expect("mkdir shadowed dir");

    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let orig_path = std::env::var_os("PATH");
    let _restore = PathRestore(orig_path.clone());
    let mut dirs = vec![path_dir];
    if let Some(ref existing) = orig_path {
        dirs.extend(std::env::split_paths(existing));
    }
    let joined = std::env::join_paths(dirs).expect("join PATH");
    // SAFETY: serialized via `env_lock()`; keeps standard system dirs on PATH.
    unsafe {
        std::env::set_var("PATH", &joined);
    }
    assert!(matches!(
        resolve_executable("shadowed-tool"),
        Err(ExecutableError::NotAFile(_))
    ));
}

#[cfg(unix)]
#[test]
fn command_line_matcher_rejects_relative_paths_and_malformed_space_lines() {
    use std::os::unix::ffi::OsStrExt;

    let relative = Path::new("relative/job.sbatch");
    assert!(!command_line_bytes_runs_script(
        b"/bin/bash\0relative/job.sbatch\0",
        relative
    ));
    assert!(!command_line_bytes_runs_script(
        b"/bin/bash relative/job.sbatch",
        relative
    ));

    let abs = Path::new("/work/job.sbatch");
    assert!(!command_line_bytes_runs_script(b"bash", abs));
    assert!(!command_line_bytes_runs_script(
        b"/bin/sh /work/job.sbatch",
        abs
    ));
    assert!(command_line_bytes_runs_script(
        b"/usr/bin/bash /work/job.sbatch",
        abs
    ));
    assert!(!command_line_bytes_runs_script(
        b"/bin/bash\0/work/job.sbatch\0--extra\0",
        abs
    ));

    let non_utf8_abs = Path::new(OsStr::from_bytes(b"/work/dir-\xff/run.sbatch"));
    assert!(command_line_bytes_runs_script(
        b"bash /work/dir-\xff/run.sbatch",
        non_utf8_abs
    ));
}

#[cfg(unix)]
#[test]
fn pid_and_sigterm_helpers_handle_privileged_pid_one_and_invalid_pids() {
    assert!(!process_is_zombie(0));
    assert!(!process_is_zombie(u32::MAX));
    assert!(matches!(
        read_process_command_line(0),
        ProcessCommandLine::Unavailable
    ));

    // When running unprivileged, signaling PID 1 returns EPERM rather than
    // affecting PID 1, exercising both `pid_is_running`'s EPERM branch and
    // `send_sigterm_if_running`'s OS error formatting branch.
    // SAFETY: `geteuid()` takes no arguments and has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        assert!(pid_is_running(1));
        let err = send_sigterm_if_running(1).expect_err("unprivileged SIGTERM to pid 1 must fail");
        assert!(
            err.starts_with("failed to signal pid 1:"),
            "unexpected error: {err}"
        );
    }
}
