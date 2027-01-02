
use super::*;

fn write(path: &Path, contents: &str) {
    fs::create_dir_all(path.parent().expect("parent")).expect("create parent");
    fs::write(path, contents).expect("write");
}

fn append(path: &Path, contents: &str) {
    use std::io::Write;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)
        .expect("open for append");
    file.write_all(contents.as_bytes()).expect("append");
}

#[test]
fn dev_watch_ignores_hpc_compose_writes_noise_dirs_and_ignored_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = canonical_dev_path(tmpdir.path());
    write(&root.join("src/app.py"), "print('v1')\n");
    write(&root.join(".git/HEAD"), "ref\n");
    write(&root.join("node_modules/pkg/index.js"), "x\n");
    write(&root.join("cache/blob"), "x\n");
    let mut filter = DevWatchFilter::default();
    // Not created yet: the lenient canonical form must still match.
    filter.ignore_path(&tmpdir.path().join("runs"));
    filter.ignore_path(&tmpdir.path().join("cache"));

    let snapshot = snapshot_dev_root(&root, &filter);
    assert!(snapshot.contains_key(&root.join("src/app.py")));
    for skipped in [".git", "node_modules", "cache"] {
        assert!(
            !snapshot
                .keys()
                .any(|path| path.starts_with(root.join(skipped))),
            "{skipped} should not be watched: {snapshot:#?}"
        );
    }

    let mut targets = vec![DevWatchTarget {
        root: root.clone(),
        services: BTreeSet::from(["api".to_string()]),
        snapshot,
    }];
    // hpc-compose's own state, logs, and cache writes never trigger a reload,
    // even though creating them changes the project root's mtime.
    write(&root.join(".hpc-compose/jobs/1/state.json"), "{}\n");
    write(&root.join("runs/job-1/logs/api.log"), "line\n");
    write(&root.join("cache/other"), "x\n");
    write(&root.join("target/debug/out"), "x\n");
    assert_eq!(
        scan_dev_changes(&mut targets, &filter),
        DevChanges::default()
    );

    write(&root.join("src/app.py"), "print('version two')\n");
    write(&root.join("src/new.py"), "x\n");
    let changes = scan_dev_changes(&mut targets, &filter);
    assert_eq!(changes.services, BTreeSet::from(["api".to_string()]));
    assert_eq!(
        changes.paths,
        BTreeSet::from(["src/app.py".to_string(), "src/new.py".to_string()])
    );
    assert!(scan_dev_changes(&mut targets, &filter).is_empty());

    // Removing a file reports it; an empty new directory reports itself.
    fs::remove_file(root.join("src/new.py")).expect("remove");
    assert_eq!(
        scan_dev_changes(&mut targets, &filter).paths,
        BTreeSet::from(["src/new.py".to_string()])
    );
    fs::create_dir(root.join("assets")).expect("mkdir");
    assert_eq!(
        scan_dev_changes(&mut targets, &filter).paths,
        BTreeSet::from(["assets".to_string()])
    );
}

#[test]
fn dev_watch_filter_name_rule_applies_only_to_directories() {
    let filter = DevWatchFilter::default();
    assert!(filter.ignores(Path::new("/p/.hpc-compose"), true));
    assert!(filter.ignores(Path::new("/p/target"), true));
    assert!(!filter.ignores(Path::new("/p/target"), false));
    assert!(!filter.ignores(Path::new("/p/src"), true));
}

#[test]
fn dev_reload_message_names_paths_and_services() {
    let style = StyleContext::plain();
    let changes = DevChanges {
        services: BTreeSet::from(["api".to_string(), "worker".to_string()]),
        paths: BTreeSet::from(["src/app.py".to_string()]),
    };
    assert_eq!(
        dev_reload_message(&changes, &style),
        "dev reload: changed src/app.py -> restarting api, worker"
    );
    let many = DevChanges {
        services: BTreeSet::from(["api".to_string()]),
        paths: ["a.py", "b.py", "c.py", "d.py", "e.py"]
            .into_iter()
            .map(String::from)
            .collect(),
    };
    assert_eq!(
        dev_reload_message(&many, &style),
        "dev reload: changed a.py, b.py, c.py and 2 more -> restarting api"
    );
}

#[test]
fn log_tail_yields_only_new_complete_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("api.log");
    let mut tail = LogTail::default();
    assert!(tail.read_new_lines(&log).is_empty(), "missing file");

    write(&log, "one\ntw");
    assert_eq!(tail.read_new_lines(&log), vec!["one"]);
    assert!(tail.read_new_lines(&log).is_empty(), "no new bytes");
    append(&log, "o\r\nthree\n");
    assert_eq!(tail.read_new_lines(&log), vec!["two", "three"]);

    // Progress redraws keep only the final segment, even across polls.
    append(&log, "10%\r50%\r");
    assert!(tail.read_new_lines(&log).is_empty());
    append(&log, "100%\ndone\n");
    assert_eq!(tail.read_new_lines(&log), vec!["100%", "done"]);

    // Truncation (or replacement by a shorter file) restarts from the top.
    write(&log, "fresh\n");
    assert_eq!(tail.read_new_lines(&log), vec!["fresh"]);
}

#[test]
fn log_tail_bounds_unterminated_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("worker.log");
    let mut tail = LogTail::default();
    write(&log, &"x".repeat(LOG_TAIL_MAX_PENDING_BYTES + 1));
    // The first poll reads one bounded chunk and keeps it pending; the
    // next byte pushes the partial line over the cap and prints it.
    assert!(tail.read_new_lines(&log).is_empty());
    let lines = tail.read_new_lines(&log);
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].len(), LOG_TAIL_MAX_PENDING_BYTES + 1);
    assert!(tail.pending.is_empty());
}

#[test]
fn log_tail_reads_a_bounded_chunk_per_poll_without_losing_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("api.log");
    let expected = (0..20_000)
        .map(|index| format!("line {index:05}"))
        .collect::<Vec<_>>();
    write(&log, &format!("{}\n", expected.join("\n")));
    let total = fs::metadata(&log).expect("metadata").len();
    assert!(total > 2 * LOG_TAIL_MAX_READ_BYTES, "fixture spans polls");

    let mut tail = LogTail::default();
    let mut seen = Vec::new();
    let mut polls = 0;
    while tail.offset < total {
        let before = tail.offset;
        seen.extend(tail.read_new_lines(&log));
        assert!(
            tail.offset - before <= LOG_TAIL_MAX_READ_BYTES,
            "one poll read {} bytes",
            tail.offset - before
        );
        assert!(tail.pending.len() < LOG_TAIL_MAX_READ_BYTES as usize);
        polls += 1;
    }
    assert!(polls > 2, "a large backlog is spread over several polls");
    assert_eq!(seen, expected);
    assert!(tail.pending.is_empty());
}

#[test]
fn log_tail_prints_the_unterminated_last_line_once_the_job_ended() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log = tmpdir.path().join("api.log");
    let mut tail = LogTail::default();
    write(&log, "starting\nfatal: out of memory");
    assert_eq!(tail.read_new_lines(&log), vec!["starting"]);
    // Still running: the partial line waits for its newline.
    assert!(tail.read_new_lines(&log).is_empty());
    // Ended: the partial line is printed, and only once.
    assert_eq!(
        tail.read_remaining_lines(&log),
        vec!["fatal: out of memory"]
    );
    assert!(tail.read_remaining_lines(&log).is_empty());

    // A backlog larger than one poll is read to its end in one call.
    let backlog = tmpdir.path().join("backlog.log");
    let body = "y".repeat(80);
    let count = 3 * LOG_TAIL_MAX_READ_BYTES as usize / body.len();
    write(
        &backlog,
        &format!("{}tail-without-newline", format!("{body}\n").repeat(count)),
    );
    let mut tail = LogTail::default();
    let lines = tail.read_remaining_lines(&backlog);
    assert_eq!(lines.len(), count + 1);
    assert_eq!(
        lines.last().map(String::as_str),
        Some("tail-without-newline")
    );
}

/// Follow the dev launch path so the stored PID names the sealed launcher.
fn running_local_dev(root: &Path) -> (SubmissionRecord, std::process::Child) {
    let launcher = root.join("dev.local.sh");
    write(&launcher, "while :; do sleep 1; done\n");
    let image = root.join("local.sqsh");
    write(&image, "sqsh");
    let compose = root.join("compose.yaml");
    write(
        &compose,
        &format!(
            "name: demo\nservices:\n  app:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
            image.display(),
            root.join("cache").display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &launcher,
        &plan,
        "local-dev-1",
        hpc_compose::job::repository::SubmissionBackend::Local,
    )
    .expect("record");
    hpc_compose::job::repository::write_submission_record(&record).expect("seal launcher");
    let supervisor = std::process::Command::new("bash")
        .arg(record.archived_script_path.as_deref().expect("sealed path"))
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn supervisor");
    crate::commands::runtime::local::write_local_runtime_state_stub(
        &record,
        &plan,
        supervisor.id(),
    )
    .expect("runtime state");
    (record, supervisor)
}

/// Waits up to ten seconds for `child` to exit (killing it otherwise) and
/// reports whether it exited on its own.
fn exited_within_timeout(child: &mut std::process::Child) -> bool {
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while std::time::Instant::now() < deadline {
        if child.try_wait().expect("poll supervisor").is_some() {
            return true;
        }
        thread::sleep(Duration::from_millis(20));
    }
    let _ = child.kill();
    let _ = child.wait();
    false
}

fn scheduler_status(state: &str, failed: bool) -> hpc_compose::job::observations::SchedulerStatus {
    hpc_compose::job::observations::SchedulerStatus {
        state: state.to_string(),
        source: hpc_compose::job::repository::SchedulerSource::LocalOnly,
        terminal: state != "RUNNING",
        failed,
        detail: None,
    }
}

#[test]
fn dev_tui_stops_the_local_job_even_when_the_watch_ui_fails_to_start() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (record, mut supervisor) = running_local_dev(tmpdir.path());

    let err = finish_dev_tui(
        &record,
        Err(anyhow::anyhow!("watch UI needs an interactive terminal")),
        false,
        true,
    )
    .expect_err("the UI error is still reported");
    assert!(err.to_string().contains("interactive terminal"), "{err:#}");
    // The background supervisor was signaled instead of being orphaned.
    assert!(
        exited_within_timeout(&mut supervisor),
        "the local dev job must be stopped"
    );
}

#[test]
fn dev_tui_keep_running_leaves_the_local_job_alone() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (record, mut supervisor) = running_local_dev(tmpdir.path());

    finish_dev_tui(
        &record,
        Ok(WatchOutcome::Interrupted(scheduler_status(
            "RUNNING", false,
        ))),
        true,
        true,
    )
    .expect("detaching keeps the job");
    thread::sleep(Duration::from_millis(200));
    assert!(
        supervisor.try_wait().expect("poll supervisor").is_none(),
        "--keep-running must not stop the job"
    );
    supervisor.kill().expect("kill supervisor");
    supervisor.wait().expect("reap supervisor");
}

#[test]
fn dev_tui_failed_job_exits_non_zero_like_text_mode() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (record, mut supervisor) = running_local_dev(tmpdir.path());

    let err = finish_dev_tui(
        &record,
        Ok(WatchOutcome::Failed(scheduler_status("FAILED", true))),
        false,
        true,
    )
    .expect_err("a failed job is an error");
    assert_eq!(
        err.to_string(),
        dev_job_failed_error(&record, "FAILED").to_string()
    );
    assert_eq!(
        err.to_string(),
        "local dev job local-dev-1 reached terminal state FAILED"
    );
    assert!(exited_within_timeout(&mut supervisor));

    finish_dev_tui(
        &record,
        Ok(WatchOutcome::Completed(scheduler_status(
            "COMPLETED",
            false,
        ))),
        false,
        true,
    )
    .expect("a completed job is a success");
}

fn terminal_local_dev_record(root: &Path, job_id: &str) -> (SubmissionRecord, RuntimePlan) {
    let image = root.join("local.sqsh");
    write(&image, "sqsh");
    let compose = root.join("compose.yaml");
    write(
        &compose,
        &format!(
            "name: dev-term\nservices:\n  api:\n    image: {}\n    command: /bin/true\n    volumes:\n      - ./src:/app/src\nslurm:\n  cache_dir: {}\n",
            image.display(),
            root.join("cache").display()
        ),
    );
    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("plan");
    let record = hpc_compose::job::repository::build_submission_record_with_backend(
        &compose,
        root,
        &root.join("dev.local.sh"),
        &plan,
        job_id,
        hpc_compose::job::repository::SubmissionBackend::Local,
    )
    .expect("record");
    let state_path = hpc_compose::job::repository::state_path_for_record(&record);
    write(
        &state_path,
        r#"{"job_status":"COMPLETED","job_exit_code":0,"supervisor_pid":999999}"#,
    );
    (record, plan)
}

#[test]
fn finish_dev_tui_handles_all_outcomes_with_terminal_record_without_spawning_ps() {
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmpdir = tempfile::Builder::new()
        .prefix("dev-tui-term-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let (record, _plan) = terminal_local_dev_record(tmpdir.path(), "local-dev-term-1");

    // Completed -> Ok(())
    finish_dev_tui(
        &record,
        Ok(WatchOutcome::Completed(scheduler_status(
            "COMPLETED",
            false,
        ))),
        false,
        false,
    )
    .expect("completed succeeds");

    // Interrupted -> Ok(())
    finish_dev_tui(
        &record,
        Ok(WatchOutcome::Interrupted(scheduler_status(
            "RUNNING", false,
        ))),
        false,
        true,
    )
    .expect("interrupted succeeds");

    // Unknown -> Ok(())
    finish_dev_tui(
        &record,
        Ok(WatchOutcome::Unknown(scheduler_status("UNKNOWN", false))),
        false,
        true,
    )
    .expect("unknown succeeds");

    // keep_running = true -> skips stop and succeeds
    finish_dev_tui(
        &record,
        Ok(WatchOutcome::Completed(scheduler_status(
            "COMPLETED",
            false,
        ))),
        true,
        false,
    )
    .expect("keep_running succeeds");

    // Failed -> returns dev_job_failed_error
    let failed = finish_dev_tui(
        &record,
        Ok(WatchOutcome::Failed(scheduler_status("TIMEOUT", true))),
        false,
        true,
    )
    .expect_err("failed outcome must error");
    assert_eq!(
        failed.to_string(),
        dev_job_failed_error(&record, "TIMEOUT").to_string()
    );
    assert_eq!(
        failed.to_string(),
        "local dev job local-dev-term-1 reached terminal state TIMEOUT"
    );

    // UI Err -> propagates error
    let ui_err = finish_dev_tui(
        &record,
        Err(anyhow::anyhow!("terminal unavailable")),
        false,
        true,
    )
    .expect_err("ui error propagates");
    assert!(ui_err.to_string().contains("terminal unavailable"));
}

#[test]
fn spawn_dev_file_watch_writes_restart_request_on_edit_and_stops_on_shutdown() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = canonical_dev_path(tmpdir.path());
    let watched_file = root.join("src/app.py");
    write(&watched_file, "print('v1')\n");
    let control_dir = root.join("dev-control");
    let filter = DevWatchFilter::default();
    let targets = vec![DevWatchTarget {
        root: root.clone(),
        services: BTreeSet::from(["api".to_string()]),
        snapshot: snapshot_dev_root(&root, &filter),
    }];

    DEV_SHUTDOWN_REQUESTED.store(false, Ordering::SeqCst);
    let handle = spawn_dev_file_watch(targets, filter, control_dir.clone(), 10);

    // Change file length so the watcher detects the edit even with coarse mtime resolution.
    write(&watched_file, "print('version two with longer content')\n");

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut request_contents = None;
    while std::time::Instant::now() < deadline {
        if let Ok(entries) = fs::read_dir(control_dir.join("restart")) {
            for entry in entries.flatten() {
                if entry.path().is_file() {
                    request_contents = fs::read_to_string(entry.path()).ok();
                    break;
                }
            }
        }
        if request_contents.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(25));
    }

    DEV_SHUTDOWN_REQUESTED.store(true, Ordering::SeqCst);
    handle.join().expect("dev file watch thread joins cleanly");

    let body = request_contents.expect("restart request file must be written");
    assert!(
        body.contains("api"),
        "restart request should name service: {body}"
    );
}

#[test]
fn print_new_service_log_lines_and_watch_target_helpers_work() {
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    fs::create_dir_all(&test_root).expect("test root");
    let tmpdir = tempfile::Builder::new()
        .prefix("dev-logs-")
        .tempdir_in(&test_root)
        .expect("tmpdir");
    let src_dir = tmpdir.path().join("src");
    fs::create_dir_all(&src_dir).expect("src dir");
    let (record, plan) = terminal_local_dev_record(tmpdir.path(), "local-dev-logs-1");

    // infer_dev_watch_targets infers ./src volume and validates explicit watch paths.
    let inferred = infer_dev_watch_targets(&plan, tmpdir.path(), &[]).expect("infer targets");
    assert_eq!(inferred.len(), 1);
    assert!(inferred[0].services.contains("api"));
    let missing_err =
        infer_dev_watch_targets(&plan, tmpdir.path(), &[PathBuf::from("no-such-dir")])
            .expect_err("missing explicit watch path must fail");
    assert!(missing_err.to_string().contains("--watch-paths"));

    let mut filter = DevWatchFilter::for_plan(&plan, tmpdir.path());
    filter.ignore_record(&record);
    assert!(filter.ignores(&record.batch_log, false));

    // dev_reload_message falls back to "watched files" when paths is empty.
    let empty_paths = DevChanges {
        services: BTreeSet::from(["api".to_string()]),
        paths: BTreeSet::new(),
    };
    assert_eq!(
        dev_reload_message(&empty_paths, &StyleContext::plain()),
        "dev reload: changed watched files -> restarting api"
    );
    assert_eq!(relative_dev_path(tmpdir.path(), tmpdir.path()), ".");
    assert_eq!(
        relative_dev_path(tmpdir.path(), Path::new("/outside/file.py")),
        "/outside/file.py"
    );

    // print_new_service_log_lines streams complete lines while running and flushes trailing line when finished.
    let api_log = tmpdir.path().join("api.log");
    let missing_log = tmpdir.path().join("missing.log");
    write(&api_log, "line 1\npartial tail");
    let mut streams = vec![
        ServiceLogStream {
            service: "api".to_string(),
            index: 0,
            path: api_log.clone(),
            tail: LogTail::default(),
        },
        ServiceLogStream {
            service: "worker".to_string(),
            index: 1,
            path: missing_log,
            tail: LogTail::default(),
        },
    ];
    let style = StyleContext::plain();
    print_new_service_log_lines(&mut streams, &style, false);
    assert_eq!(streams[0].tail.pending, b"partial tail");
    print_new_service_log_lines(&mut streams, &style, true);
    assert!(streams[0].tail.pending.is_empty());
    assert_eq!(
        streams[0].tail.offset,
        fs::metadata(&api_log).expect("log meta").len()
    );
}
