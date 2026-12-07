use super::*;
use hpc_compose::job::{
    CollectorCoverage, CollectorCoverageScope, CollectorStatus, CpuNodeSample, CpuSnapshot,
    CpuSummary, RequestedWalltime, SamplerSnapshot, SlurmSamplerSnapshot, StepStats,
    SubmissionKind, WatchdogClassification, WatchdogObservation, WatchdogResource,
    WatchdogSnapshot, WatchdogStatus, build_submission_record_with_backend, state_path_for_record,
    write_submission_record,
};
use hpc_compose::spec::WatchdogAction;
use std::cell::RefCell;
use std::fs;

// ---------------------------------------------------------------------------
// Test plumbing shared with the production module
// ---------------------------------------------------------------------------

struct WatchTestDisplay {
    size: (usize, usize),
    frames: Vec<String>,
}

/// What the test pager reports back to the watch loop.
#[derive(Debug, Clone)]
enum ScriptedPager {
    Outcome(PagerOutcome),
    TerminalError(&'static str),
}

thread_local! {
    static WATCH_TEST_DISPLAY: RefCell<Option<WatchTestDisplay>> = const { RefCell::new(None) };
    static PAGER_REQUESTS: RefCell<Vec<PathBuf>> = const { RefCell::new(Vec::new()) };
    static PAGER_SCRIPT: RefCell<Option<ScriptedPager>> = const { RefCell::new(None) };
}

pub(super) fn watch_test_terminal_size() -> Option<(usize, usize)> {
    WATCH_TEST_DISPLAY.with(|display| display.borrow().as_ref().map(|display| display.size))
}

pub(super) fn capture_watch_test_frame(frame: &str) -> bool {
    WATCH_TEST_DISPLAY.with(|display| {
        let mut display = display.borrow_mut();
        let Some(display) = display.as_mut() else {
            return false;
        };
        display.frames.push(frame.to_string());
        true
    })
}

/// Records the pager request and returns the scripted result (by default the
/// pager closes normally).
pub(super) fn record_pager_request(path: &Path) -> Result<PagerOutcome> {
    PAGER_REQUESTS.with(|requests| requests.borrow_mut().push(path.to_path_buf()));
    match PAGER_SCRIPT.with(|script| script.borrow().clone()) {
        None => Ok(PagerOutcome::Closed),
        Some(ScriptedPager::Outcome(outcome)) => Ok(outcome),
        Some(ScriptedPager::TerminalError(message)) => Err(anyhow::anyhow!(message)),
    }
}

fn take_pager_requests() -> Vec<PathBuf> {
    PAGER_REQUESTS.with(|requests| std::mem::take(&mut *requests.borrow_mut()))
}

/// Scripts the test pager for the duration of `action`.
fn with_scripted_pager<T>(script: ScriptedPager, action: impl FnOnce() -> T) -> T {
    struct ResetScript;
    impl Drop for ResetScript {
        fn drop(&mut self) {
            PAGER_SCRIPT.with(|script| *script.borrow_mut() = None);
        }
    }

    PAGER_SCRIPT.with(|slot| *slot.borrow_mut() = Some(script));
    let _reset = ResetScript;
    action()
}

fn with_watch_test_display<T>(
    size: (usize, usize),
    action: impl FnOnce() -> T,
) -> (T, Vec<String>) {
    struct ResetDisplay;
    impl Drop for ResetDisplay {
        fn drop(&mut self) {
            WATCH_TEST_DISPLAY.with(|display| *display.borrow_mut() = None);
        }
    }

    WATCH_TEST_DISPLAY.with(|display| {
        let mut display = display.borrow_mut();
        assert!(display.is_none(), "watch test displays cannot be nested");
        *display = Some(WatchTestDisplay {
            size,
            frames: Vec::new(),
        });
    });
    let _reset = ResetDisplay;
    let result = action();
    let frames = WATCH_TEST_DISPLAY.with(|display| {
        display
            .borrow_mut()
            .take()
            .expect("watch test display")
            .frames
    });
    (result, frames)
}

/// Deterministic event source that delivers a scripted sequence of inputs,
/// then quits so the watch loop always terminates.
struct ScriptedEvents {
    events: std::collections::VecDeque<WatchInput>,
}

impl ScriptedEvents {
    fn new(events: impl IntoIterator<Item = WatchInput>) -> Self {
        Self {
            events: events.into_iter().collect(),
        }
    }
}

impl WatchEventSource for ScriptedEvents {
    fn poll_event(&mut self, _timeout: Duration, _mode: InputMode) -> Result<Option<WatchInput>> {
        Ok(Some(
            self.events
                .pop_front()
                .unwrap_or(WatchInput::Normal(WatchKey::Quit)),
        ))
    }
}

fn normal(key: WatchKey) -> WatchInput {
    WatchInput::Normal(key)
}

fn search(key: SearchKey) -> WatchInput {
    WatchInput::Search(key)
}

fn typed(text: &str) -> Vec<WatchInput> {
    text.chars().map(|ch| search(SearchKey::Char(ch))).collect()
}

fn plain_style() -> StyleContext {
    StyleContext::for_test(false, true)
}

fn missing_scheduler_options() -> SchedulerOptions {
    SchedulerOptions {
        squeue_bin: "/definitely/missing-squeue".into(),
        sacct_bin: "/definitely/missing-sacct".into(),
    }
}

fn test_prefs() -> WatchPrefs {
    WatchPrefs {
        data_refresh: Some(Duration::from_secs(60)),
        sstat_bin: "/definitely/missing-sstat".into(),
        ..WatchPrefs::default()
    }
}

// ---------------------------------------------------------------------------
// Fixtures
// ---------------------------------------------------------------------------

fn sample_snapshot() -> PsSnapshot {
    PsSnapshot {
        record: SubmissionRecord {
            schema_version: 1,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "12345".into(),
            submitted_at: 0,
            compose_file: PathBuf::from("/tmp/compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("/tmp"),
            script_path: PathBuf::from("/tmp/job.sbatch"),
            cache_dir: PathBuf::from("/tmp/cache"),
            runtime_root: None,
            batch_log: PathBuf::from("/tmp/slurm-12345.out"),
            batch_log_managed: false,
            service_logs: Default::default(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: Some(RequestedWalltime {
                original: "00:10:00".into(),
                seconds: 600,
            }),
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        },
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        queue_diagnostics: Some(QueueDiagnostics {
            pending_reason: None,
            eligible_time: None,
            start_time: None,
        }),
        log_dir: PathBuf::from("/tmp/.hpc-compose/12345/logs"),
        services: vec![
            PsServiceRow {
                service_name: "api".into(),
                path: PathBuf::from("/tmp/api.log"),
                present: true,
                updated_at: None,
                updated_age_seconds: None,
                log_path: Some(PathBuf::from("/tmp/api.log")),
                step_name: Some("hpc-compose:api".into()),
                launch_index: Some(0),
                launcher_pid: Some(4242),
                healthy: Some(true),
                completed_successfully: Some(false),
                readiness_configured: Some(true),
                status: Some("ready".into()),
                failure_policy_mode: Some("restart_on_failure".into()),
                restart_count: Some(1),
                max_restarts: Some(3),
                window_seconds: Some(60),
                max_restarts_in_window: Some(3),
                restart_failures_in_window: Some(1),
                last_exit_code: None,
                started_at: None,
                ready_at: None,
                finished_at: None,
                stop_reason: None,
                duration_seconds: None,
                assertions: None,
                placement_mode: Some("primary".into()),
                nodes: Some(1),
                ntasks: Some(1),
                ntasks_per_node: Some(1),
                nodelist: Some("node001".into()),
            },
            PsServiceRow {
                service_name: "worker".into(),
                path: PathBuf::from("/tmp/worker.log"),
                present: true,
                updated_at: None,
                updated_age_seconds: None,
                log_path: Some(PathBuf::from("/tmp/worker.log")),
                step_name: Some("hpc-compose:worker".into()),
                launch_index: Some(1),
                launcher_pid: Some(5252),
                healthy: Some(false),
                completed_successfully: Some(false),
                readiness_configured: Some(false),
                status: Some("running".into()),
                failure_policy_mode: None,
                restart_count: None,
                max_restarts: None,
                window_seconds: None,
                max_restarts_in_window: None,
                restart_failures_in_window: None,
                last_exit_code: None,
                started_at: None,
                ready_at: None,
                finished_at: None,
                stop_reason: None,
                duration_seconds: None,
                assertions: None,
                placement_mode: None,
                nodes: None,
                ntasks: None,
                ntasks_per_node: None,
                nodelist: None,
            },
        ],
        attempt: None,
        is_resume: None,
        resume_dir: None,
    }
}

fn sample_watch_model() -> WatchModel {
    WatchModel {
        snapshot: sample_snapshot(),
        selected_index: 0,
        walltime_progress: None,
        log_lines: Vec::new(),
        log_partials: Vec::new(),
        log_prefix_cells: 0,
        follow_logs: true,
        log_scroll: 0,
        log_view_mode: LogViewMode::Selected,
        hold_state: None,
        telemetry: None,
        show_help: false,
        filter: None,
        search_buffer: String::new(),
        input_mode: InputMode::Normal,
        log_query: None,
        log_wrap: false,
        sort_mode: ServiceSort::Spec,
        notice: None,
        error_banner: None,
        show_detail: false,
        focus: PaneFocus::Services,
        zoomed: false,
        mouse_enabled: false,
        unseen_while_paused: 0,
        log_cursor: None,
        liveness: Some(LivenessBadge {
            label: "squeue",
            state: LivenessState::Ok { age_seconds: 2 },
        }),
        quit_action: QuitAction::Detach,
        now: 1_000,
        style: plain_style(),
    }
}

fn service_fixture(name: &str, status: &str) -> PsServiceRow {
    let mut row = sample_snapshot().services[1].clone();
    row.service_name = name.into();
    row.status = Some(status.into());
    row.path = PathBuf::from(format!("/tmp/{name}.log"));
    row
}

/// A local-backend snapshot whose service logs live under `root`.
fn local_snapshot(root: &Path) -> PsSnapshot {
    let mut snapshot = sample_snapshot();
    snapshot.record.backend = SubmissionBackend::Local;
    snapshot.record.submit_dir = root.to_path_buf();
    snapshot.record.compose_file = root.join("compose.yaml");
    snapshot.scheduler.source = SchedulerSource::LocalOnly;
    snapshot.log_dir = runtime_job_root_for_record(&snapshot.record).join("logs");
    for service in &mut snapshot.services {
        service.path = snapshot
            .log_dir
            .join(format!("{}.log", service.service_name));
        service.log_path = Some(service.path.clone());
    }
    snapshot
}

fn completed(mut snapshot: PsSnapshot) -> PsSnapshot {
    snapshot.scheduler.state = "COMPLETED".into();
    snapshot.scheduler.terminal = true;
    snapshot
}

fn write_log(snapshot: &PsSnapshot, service: &str, contents: &str) -> PathBuf {
    let path = snapshot
        .services
        .iter()
        .find(|row| row.service_name == service)
        .expect("service exists")
        .path
        .clone();
    fs::create_dir_all(path.parent().expect("log dir")).expect("create log dir");
    fs::write(&path, contents).expect("write log");
    path
}

fn append_log(path: &Path, contents: &str) {
    use std::io::Write as _;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open log for append");
    file.write_all(contents.as_bytes()).expect("append log");
}

fn numbered_lines(count: usize) -> String {
    (0..count)
        .map(|index| format!("line {index:03}\n"))
        .collect()
}

struct LoopRun {
    result: WatchLoopResult,
    frames: Vec<String>,
}

impl LoopRun {
    fn last_frame(&self) -> Vec<String> {
        canonical_frame_lines(self.frames.last().expect("at least one frame"))
    }

    fn last_frame_text(&self) -> String {
        self.last_frame().join("\n")
    }
}

/// Runs the real watch loop against scripted keys and a fake display.
struct WatchHarness {
    snapshot: PsSnapshot,
    initial_service: Option<String>,
    lines: usize,
    hold_on_exit: HoldOnExit,
    prefs: WatchPrefs,
    size: (usize, usize),
}

impl WatchHarness {
    fn new(snapshot: PsSnapshot) -> Self {
        Self {
            snapshot,
            initial_service: None,
            lines: 200,
            hold_on_exit: HoldOnExit::Always,
            prefs: test_prefs(),
            size: (120, 30),
        }
    }

    fn run(self, keys: impl IntoIterator<Item = WatchInput>) -> LoopRun {
        let (result, frames) = self.try_run(keys);
        LoopRun {
            result: result.expect("watch loop runs"),
            frames,
        }
    }

    /// Like [`Self::run`], but returns the loop error instead of panicking.
    fn try_run(
        self,
        keys: impl IntoIterator<Item = WatchInput>,
    ) -> (Result<WatchLoopResult>, Vec<String>) {
        let record = self.snapshot.record.clone();
        let options = missing_scheduler_options();
        let mut events = ScriptedEvents::new(keys);
        let initial_service = self.initial_service.clone();
        with_watch_test_display(self.size, || {
            run_watch_ui_loop(
                &record,
                &options,
                WatchLoopConfig {
                    initial_snapshot: self.snapshot,
                    initial_service: initial_service.as_deref(),
                    lines: self.lines,
                    hold_on_exit: self.hold_on_exit,
                    prefs: self.prefs,
                    style: plain_style(),
                },
                &mut events,
            )
        })
    }
}

fn session_for<'r>(record: &'r SubmissionRecord, snapshot: PsSnapshot) -> WatchSession<'r> {
    WatchSession::new(
        record,
        WatchLoopConfig {
            initial_snapshot: snapshot,
            initial_service: None,
            lines: 200,
            hold_on_exit: HoldOnExit::Always,
            prefs: test_prefs(),
            style: plain_style(),
        },
        Arc::new(AtomicBool::new(false)),
    )
    .expect("session")
}

fn strip_ansi_for_snapshot(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut out = String::new();
    let mut index = 0;
    while index < value.len() {
        if let Some(len) = ansi_escape_len(bytes, index) {
            index += len;
            continue;
        }
        let ch = value[index..]
            .chars()
            .next()
            .expect("strip_ansi_for_snapshot walked a valid UTF-8 boundary");
        out.push(ch);
        index += ch.len_utf8();
    }
    out
}

fn canonical_frame_lines(frame: &str) -> Vec<String> {
    strip_ansi_for_snapshot(frame)
        .replace('\u{2502}', "|")
        .split('\n')
        .map(|line| line.trim_end().to_string())
        .collect()
}

/// Returns the index of the one rendered line containing `needle`, panicking if
/// zero or more than one line matches. Anchoring on stable content keeps
/// assertions valid when unrelated header/status lines shift absolute indices.
fn anchor_line(lines: &[String], needle: &str) -> usize {
    let matches: Vec<usize> = lines
        .iter()
        .enumerate()
        .filter(|(_, line)| line.contains(needle))
        .map(|(index, _)| index)
        .collect();
    assert_eq!(
        matches.len(),
        1,
        "expected exactly one line containing {needle:?}, found indices {matches:?} in {lines:#?}"
    );
    matches[0]
}

fn assert_frame_fits(frame: &str, width: usize, height: usize) {
    let lines: Vec<&str> = frame.split('\n').collect();
    assert_eq!(lines.len(), height, "frame height for {width}x{height}");
    for (index, line) in lines.iter().enumerate() {
        assert_eq!(
            visible_width(line),
            width,
            "row {index} of a {width}x{height} frame is not padded to the width: {line:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Log sanitizer
// ---------------------------------------------------------------------------

#[test]
fn sanitize_log_line_keeps_color_and_strips_terminal_control() {
    // Plain SGR color survives untouched.
    assert_eq!(
        sanitize_log_line("\x1b[31mred\x1b[0m"),
        "\x1b[31mred\x1b[0m"
    );
    assert_eq!(
        sanitize_log_line("\x1b[38;5;196mx\x1b[m"),
        "\x1b[38;5;196mx\x1b[m"
    );
    // Cursor movement, screen clears, private modes, and intermediates go.
    assert_eq!(sanitize_log_line("a\x1b[2Jb\x1b[Hc"), "abc");
    assert_eq!(sanitize_log_line("\x1b[?25lhidden\x1b[?25h"), "hidden");
    assert_eq!(sanitize_log_line("\x1b[1 qcursor"), "cursor");
    // OSC (including OSC 52 clipboard writes), DCS, and 2-byte escapes go.
    assert_eq!(sanitize_log_line("x\x1b]52;c;ZXZpbA==\x07y"), "xy");
    assert_eq!(sanitize_log_line("x\x1b]0;title\x1b\\y"), "xy");
    assert_eq!(sanitize_log_line("\x1bPdevice\x1b\\z"), "z");
    assert_eq!(sanitize_log_line("\x1b(Bplain\x1b7\x1b8"), "plain");
    // Malformed or truncated escapes never leak an ESC byte.
    assert_eq!(sanitize_log_line("a\x1b[31"), "a");
    assert_eq!(sanitize_log_line("abc\x1b"), "abc");
    // C0/C1 controls are dropped; tabs expand to four spaces.
    assert_eq!(
        sanitize_log_line("bell\x07|nul\x00|del\x7f|nel\u{85}"),
        "bell|nul|del|nel"
    );
    assert_eq!(sanitize_log_line("a\tb"), "a    b");
    // Unicode text passes through.
    assert_eq!(sanitize_log_line("e\u{301} 漢字"), "e\u{301} 漢字");
}

#[test]
fn sanitize_log_line_keeps_the_last_carriage_return_segment() {
    assert_eq!(sanitize_log_line(" 10%\r 50%\r100%"), "100%");
    assert_eq!(sanitize_log_line("done\r"), "done");
    assert_eq!(sanitize_log_line("\r\r"), "");
    assert_eq!(sanitize_log_line(""), "");
}

#[test]
fn sanitize_log_line_keeps_text_that_a_trailing_erase_cleared() {
    // Rich / tqdm: return to column 0, then erase the line.
    assert_eq!(
        sanitize_log_line("Downloading 90%\r\x1b[K"),
        "Downloading 90%"
    );
    assert_eq!(sanitize_log_line(" 50%\r 90%\r\x1b[2K"), " 90%");
    // tqdm clears a finished bar by overwriting it with spaces.
    assert_eq!(sanitize_log_line("bar 100%\r        \r"), "bar 100%");
    // Color around the cleared text survives; erase-then-draw is unchanged.
    assert_eq!(
        sanitize_log_line("\x1b[32mok\x1b[0m\r\x1b[K"),
        "\x1b[32mok\x1b[0m"
    );
    assert_eq!(sanitize_log_line("\r\x1b[2K 1.2/5.0 MB"), " 1.2/5.0 MB");
    // Lines with no visible text at all keep their old rendering.
    assert_eq!(sanitize_log_line("    "), "    ");
    assert_eq!(sanitize_log_line("\r\x1b[K"), "");
}

#[test]
fn live_tail_keeps_progress_text_when_the_erase_arrives_in_its_own_read() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "Downloading 90%\r\x1b[K").expect("seed log");
    let mut tail = LogTail::new(path.clone());
    let read = tail.poll().expect("erase without newline");
    assert_eq!(read.partial.as_deref(), Some("Downloading 90%"));
    append_log(&path, "\n");
    let read = tail.poll().expect("newline");
    assert_eq!(read.lines, vec!["Downloading 90%"]);
    assert_eq!(read.partial, None);
}

#[test]
fn sanitize_log_line_caps_line_length() {
    let long = sanitize_log_line(&"x".repeat(MAX_LOG_LINE_CHARS + 100));
    assert_eq!(long.chars().count(), MAX_LOG_LINE_CHARS + 1);
    assert!(long.ends_with('\u{2026}'));
    // Color codes do not count toward the cap.
    let colored = format!("\x1b[32m{}\x1b[0m", "y".repeat(MAX_LOG_LINE_CHARS));
    assert_eq!(sanitize_log_line(&colored), colored);
}

#[test]
fn strip_ansi_handles_multibyte_text_between_escapes() {
    assert_eq!(strip_ansi("\x1b[31mred\x1b[0m"), "red");
    assert_eq!(strip_ansi("漢\x1b[1m字\x1b[0m"), "漢字");
    assert_eq!(strip_ansi("plain"), "plain");
    assert!(matches!(strip_ansi("plain"), Cow::Borrowed(_)));
}

// ---------------------------------------------------------------------------
// Incremental tailing and ring buffers
// ---------------------------------------------------------------------------

#[test]
fn compact_pending_keeps_only_the_live_progress_segment() {
    let compact = |bytes: &[u8]| {
        let mut pending = bytes.to_vec();
        compact_pending(&mut pending);
        String::from_utf8(pending).expect("utf8")
    };
    assert_eq!(compact(b"a\rb\rc"), "c");
    assert_eq!(compact(b"abc\r"), "abc\r");
    assert_eq!(compact(b"a\rbc\r\r"), "bc\r");
    assert_eq!(compact(b"plain"), "plain");
    // A blank live segment keeps only the newest visible one before it.
    assert_eq!(compact(b"a\rb\r\x1b[K"), "b\r\x1b[K");
    assert_eq!(compact(b"a\r  \r\x1b[K"), "a\r\x1b[K");
}

#[test]
fn log_tail_streams_lines_partials_progress_and_truncation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "one\ntwo\npart").expect("seed log");
    let mut tail = LogTail::new(path.clone());

    let read = tail.poll().expect("first poll");
    assert_eq!(read.lines, vec!["one", "two"]);
    assert_eq!(read.partial.as_deref(), Some("part"));

    // Completing the partial line commits it with the rest of the line.
    append_log(&path, "ial\nthree\n");
    let read = tail.poll().expect("second poll");
    assert_eq!(read.lines, vec!["partial", "three"]);
    assert_eq!(read.partial, None);

    // A progress bar rewriting itself with `\r` shows its latest state live.
    append_log(&path, "\r 10%\r 50%");
    assert_eq!(
        tail.poll().expect("progress").partial.as_deref(),
        Some(" 50%")
    );
    append_log(&path, "\r100%\n");
    let read = tail.poll().expect("progress done");
    assert_eq!(read.lines, vec!["100%"]);
    assert_eq!(read.partial, None);

    // Nothing new: nothing returned.
    assert_eq!(tail.poll().expect("idle"), TailRead::default());

    // Truncation (log rotation) restarts from the beginning.
    fs::write(&path, "fresh\n").expect("truncate log");
    assert_eq!(tail.poll().expect("after truncate").lines, vec!["fresh"]);

    // A missing file is not an error.
    fs::remove_file(&path).expect("remove log");
    assert_eq!(tail.poll().expect("missing"), TailRead::default());
    assert_eq!(tail.offset, 0);
}

#[test]
fn unterminated_output_without_carriage_returns_is_bounded() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "z".repeat(MAX_PENDING_LOG_BYTES + 10)).expect("seed log");
    let mut tail = LogTail::new(path);
    let read = tail.poll().expect("poll");
    assert_eq!(read.lines.len(), 1, "oversized partial is committed");
    assert!(read.lines[0].ends_with('\u{2026}'));
    assert_eq!(read.partial, None);
    assert!(tail.pending.is_empty());
}

#[test]
fn seed_log_tail_returns_newest_lines_and_resumes_at_the_partial_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    fs::write(&path, "l1\nl2\nl3\nprog 5%").expect("seed log");
    let (lines, mut tail) = seed_log_tail(&path, 2).expect("seed");
    assert_eq!(lines, vec!["l2", "l3"]);
    assert_eq!(
        tail.poll().expect("poll").partial.as_deref(),
        Some("prog 5%"),
        "the unterminated line stays live instead of being frozen in the seed"
    );

    // Larger than one read chunk: the newest 2000 complete lines are kept.
    fs::write(&path, numbered_lines(3000)).expect("big log");
    let (lines, _) = seed_log_tail(&path, 2000).expect("seed big");
    assert_eq!(lines.len(), 2000);
    assert_eq!(lines.first().map(String::as_str), Some("line 1000"));
    assert_eq!(lines.last().map(String::as_str), Some("line 2999"));

    // Empty and missing files seed nothing.
    fs::write(&path, "").expect("empty log");
    assert!(seed_log_tail(&path, 10).expect("empty").0.is_empty());
    let missing = tmpdir.path().join("missing.log");
    let (lines, tail) = seed_log_tail(&missing, 10).expect("missing");
    assert!(lines.is_empty());
    assert_eq!(tail.offset, 0);
}

#[test]
fn seed_log_tail_bounds_newline_free_logs_and_resumes_at_eof() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    let skipped_note = format!(
        "\u{2026} older output not shown: seeded from the last {} KiB of this log",
        MAX_SEED_BYTES / 1024
    );

    // A log with no newline at all: only a bounded suffix is kept, and the
    // tail starts at EOF instead of re-reading the file from offset 0.
    let len = MAX_SEED_BYTES * 4;
    fs::write(&path, "z".repeat(len as usize)).expect("newline-free log");
    let (lines, mut tail) = seed_log_tail(&path, 200).expect("seed");
    assert_eq!(lines, vec![skipped_note.clone()]);
    assert_eq!(tail.offset, len);
    assert!(tail.pending.len() <= MAX_PENDING_LOG_BYTES);
    let read = tail.poll().expect("poll the pending suffix");
    assert!(read.lines.is_empty());
    assert!(read.partial.is_some_and(|partial| partial.starts_with('z')));
    append_log(&path, "\nnext\n");
    let read = tail.poll().expect("poll appended bytes");
    assert_eq!(read.lines.len(), 2);
    assert_eq!(read.lines[1], "next");
    assert_eq!(tail.offset, len + 6, "only the appended bytes were read");

    // A progress bar redrawn only with `\r` keeps just its latest state live.
    let progress: String = (0..100_000).map(|step| format!("step {step}\r")).collect();
    fs::write(&path, &progress).expect("cr-only log");
    let (lines, mut tail) = seed_log_tail(&path, 200).expect("seed cr-only");
    assert_eq!(lines, vec![skipped_note.clone()]);
    assert_eq!(tail.offset, progress.len() as u64);
    assert_eq!(tail.pending, b"step 99999\r");
    append_log(&path, "\rdone\n");
    assert_eq!(tail.poll().expect("finish").lines, vec!["done"]);

    // Few newlines in a large log: the lines inside the bound are kept and
    // the skipped older content is noted.
    let mut mixed = String::from("head\n");
    mixed.push_str(&"x".repeat(MAX_SEED_BYTES as usize * 2));
    mixed.push_str("\nlast\nlive");
    fs::write(&path, &mixed).expect("mixed log");
    let (lines, mut tail) = seed_log_tail(&path, 10).expect("seed mixed");
    assert_eq!(lines, vec![skipped_note, "last".to_string()]);
    assert_eq!(tail.offset, mixed.len() as u64);
    assert_eq!(tail.poll().expect("live").partial.as_deref(), Some("live"));

    // Enough lines inside the bound: no note.
    fs::write(&path, numbered_lines(50)).expect("small log");
    let (lines, _) = seed_log_tail(&path, 10).expect("seed small");
    assert_eq!(lines.first().map(String::as_str), Some("line 040"));
}

#[test]
fn log_ring_keeps_the_newest_capacity_lines() {
    let mut ring = LogRing::new(3);
    let evicted: usize = (1..=10).map(|n| ring.push(n.to_string())).sum();
    assert_eq!(ring.lines(), ["8", "9", "10"]);
    assert_eq!(ring.len(), 3);
    assert_eq!(evicted, 7);
    assert_eq!(DEFAULT_LOG_RING_CAPACITY, 2000);
}

#[test]
fn all_view_merges_services_in_arrival_order_with_padded_prefixes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let api = write_log(&snapshot, "api", "a1\n");
    let worker = write_log(&snapshot, "worker", "w1\n");
    let style = plain_style();

    let mut all = AllLogs::build(&snapshot.services, 50, &style);
    assert_eq!(all.ring.lines(), ["[api]    a1", "[worker] w1"]);
    assert_eq!(all.prefix_cells(), 9);
    assert!(all.tracks(&snapshot.services));

    append_log(&worker, "w2\n");
    all.poll(&style);
    append_log(&api, "a2\napi progress 5%");
    let update = all.poll(&style);
    assert_eq!(
        all.ring.lines(),
        ["[api]    a1", "[worker] w1", "[worker] w2", "[api]    a2"]
    );
    assert_eq!(update.new_lines, 1);
    assert_eq!(all.partials, vec!["[api]    api progress 5%"]);

    let mut moved = snapshot.services.clone();
    moved[0].path = tmpdir.path().join("elsewhere.log");
    assert!(!all.tracks(&moved));
}

#[test]
fn paused_view_stays_anchored_and_counts_new_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let log = write_log(&snapshot, "api", &numbered_lines(10));
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.log_view = LogViewport {
        visible_rows: 5,
        total_rows: 10,
        text_width: 80,
        ..LogViewport::default()
    };
    session.follow_logs = false;
    session.log_scroll = 2;

    append_log(&log, "line 010\nline 011\nline 012\n");
    assert!(session.tail_logs());
    assert_eq!(session.unseen_while_paused, 3);
    assert_eq!(session.log_scroll, 5, "scroll grows with appended rows");

    // A live partial line takes one row; rewriting it keeps the anchor.
    append_log(&log, "progress 10%");
    assert!(session.tail_logs());
    assert_eq!(session.log_scroll, 6);
    append_log(&log, "\rprogress 20%");
    assert!(session.tail_logs());
    assert_eq!(session.log_scroll, 6);
    assert_eq!(session.unseen_while_paused, 3);

    let badge = session.badge(Instant::now());
    let frame = session.frame(120, 30, 1_000, None, &badge);
    let lines = canonical_frame_lines(&frame.text);
    let title = &lines[anchor_line(&lines, "Logs · api")];
    assert!(title.contains("PAUSED  +3 new"), "{title}");

    // Resuming follow clears the counter.
    session.handle_key(WatchKey::TogglePause);
    assert!(session.follow_logs);
    assert_eq!(session.unseen_while_paused, 0);
}

// ---------------------------------------------------------------------------
// Keys
// ---------------------------------------------------------------------------

fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
    KeyEvent::new(code, modifiers)
}

#[test]
fn control_chords_never_fire_plain_letter_actions() {
    let normal_mode = |code, modifiers| map_key_event(key(code, modifiers), InputMode::Normal);
    assert_eq!(
        normal_mode(KeyCode::Char('c'), KeyModifiers::CONTROL),
        Some(normal(WatchKey::Quit))
    );
    assert_eq!(
        normal_mode(KeyCode::Char('l'), KeyModifiers::CONTROL),
        Some(normal(WatchKey::Redraw)),
        "Ctrl-L redraws instead of printing the logs hint"
    );
    assert_eq!(
        normal_mode(KeyCode::Char('r'), KeyModifiers::CONTROL),
        None,
        "Ctrl-R must not restart a service"
    );
    assert_eq!(normal_mode(KeyCode::Char('u'), KeyModifiers::CONTROL), None);
    assert_eq!(normal_mode(KeyCode::Char('q'), KeyModifiers::ALT), None);
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('u'), KeyModifiers::CONTROL),
            InputMode::LogSearch
        ),
        Some(search(SearchKey::Clear))
    );
    // Key releases (kitty keyboard protocol) are ignored.
    assert_eq!(
        map_key_event(
            KeyEvent::new_with_kind(
                KeyCode::Char('q'),
                KeyModifiers::NONE,
                KeyEventKind::Release
            ),
            InputMode::Normal
        ),
        None
    );
}

#[test]
fn plain_keys_map_to_watch_actions() {
    let cases = [
        (KeyCode::Char('q'), WatchKey::Quit),
        (KeyCode::Char('j'), WatchKey::Down),
        (KeyCode::Up, WatchKey::Up),
        (KeyCode::Char('g'), WatchKey::First),
        (KeyCode::Char('G'), WatchKey::Last),
        (KeyCode::Home, WatchKey::Home),
        (KeyCode::End, WatchKey::End),
        (KeyCode::Tab, WatchKey::FocusNext),
        (KeyCode::BackTab, WatchKey::FocusNext),
        (KeyCode::PageUp, WatchKey::PageUp),
        (KeyCode::Char(' '), WatchKey::TogglePause),
        (KeyCode::Char('a'), WatchKey::ToggleAllLogs),
        (KeyCode::Char('d'), WatchKey::DebugHint),
        (KeyCode::Char('l'), WatchKey::LogsHint),
        (KeyCode::Char('L'), WatchKey::OpenPager),
        (KeyCode::Char('s'), WatchKey::StatsHint),
        (KeyCode::Char('f'), WatchKey::LogSearch),
        (KeyCode::Char('/'), WatchKey::Search),
        (KeyCode::Char('n'), WatchKey::MatchOlder),
        (KeyCode::Char('N'), WatchKey::MatchNewer),
        (KeyCode::Char('e'), WatchKey::ErrorOlder),
        (KeyCode::Char('E'), WatchKey::ErrorNewer),
        (KeyCode::Char('r'), WatchKey::Restart),
        (KeyCode::Char('R'), WatchKey::Refresh),
        (KeyCode::Char('z'), WatchKey::Zoom),
        (KeyCode::Char('m'), WatchKey::ToggleMouse),
        (KeyCode::Char('?'), WatchKey::Help),
        (KeyCode::Enter, WatchKey::ShowDetail),
        (KeyCode::Esc, WatchKey::Escape),
    ];
    for (code, expected) in cases {
        assert_eq!(
            map_key_event(key(code, KeyModifiers::NONE), InputMode::Normal),
            Some(normal(expected)),
            "{code:?}"
        );
    }
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('x'), KeyModifiers::NONE),
            InputMode::Normal
        ),
        None
    );
}

#[test]
fn text_entry_modes_treat_action_letters_as_query_text() {
    for mode in [InputMode::Search, InputMode::LogSearch] {
        assert_eq!(
            map_key_event(key(KeyCode::Char('q'), KeyModifiers::NONE), mode),
            Some(search(SearchKey::Char('q')))
        );
        assert_eq!(
            map_key_event(key(KeyCode::Char('Q'), KeyModifiers::SHIFT), mode),
            Some(search(SearchKey::Char('Q')))
        );
        assert_eq!(
            map_key_event(key(KeyCode::Enter, KeyModifiers::NONE), mode),
            Some(search(SearchKey::Submit))
        );
        assert_eq!(
            map_key_event(key(KeyCode::Esc, KeyModifiers::NONE), mode),
            Some(search(SearchKey::Cancel))
        );
    }
}

#[test]
fn mouse_wheel_scrolls_three_rows() {
    assert_eq!(
        map_mouse_event(MouseEventKind::ScrollUp),
        Some(normal(WatchKey::ScrollUp))
    );
    assert_eq!(
        map_mouse_event(MouseEventKind::ScrollDown),
        Some(normal(WatchKey::ScrollDown))
    );
    assert_eq!(map_mouse_event(MouseEventKind::Moved), None);
    assert_eq!(MOUSE_SCROLL_ROWS, 3);
}

// ---------------------------------------------------------------------------
// Watch loop behavior
// ---------------------------------------------------------------------------

fn paging_harness(root: &Path) -> WatchHarness {
    let snapshot = completed(local_snapshot(root));
    write_log(&snapshot, "api", &numbered_lines(100));
    WatchHarness::new(snapshot)
}

#[test]
fn page_up_uses_visible_rows_and_clamps_to_the_oldest_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // 120x30: 4 header rows, 2 footer rows, 1 log title row -> 23 log rows.
    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::PageUp); 3]);
    assert_eq!(run.result.state.log_scroll, 69);
    assert!(!run.result.state.follow_logs);
    assert!(run.last_frame_text().contains("lines 9\u{2013}31 of 100"));

    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::PageUp); 10]);
    assert_eq!(
        run.result.state.log_scroll, 77,
        "clamped to the oldest page"
    );
    assert!(run.last_frame_text().contains("lines 1\u{2013}23 of 100"));

    let mut keys = vec![normal(WatchKey::PageUp); 10];
    keys.push(normal(WatchKey::PageDown));
    let run = paging_harness(tmpdir.path()).run(keys);
    assert_eq!(
        run.result.state.log_scroll, 54,
        "one page down from the clamped top, not from an overshoot"
    );

    let run =
        paging_harness(tmpdir.path()).run([normal(WatchKey::PageUp), normal(WatchKey::PageDown)]);
    assert!(
        run.result.state.follow_logs,
        "paging back to the end resumes follow"
    );
}

#[test]
fn home_and_end_jump_to_the_oldest_and_live_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::Home)]);
    assert_eq!(run.result.state.log_scroll, 77);
    assert!(!run.result.state.follow_logs);

    let run = paging_harness(tmpdir.path()).run([normal(WatchKey::Home), normal(WatchKey::End)]);
    assert_eq!(run.result.state.log_scroll, 0);
    assert!(run.result.state.follow_logs);
    assert!(run.last_frame_text().contains("FOLLOW"));
}

#[test]
fn redraw_key_keeps_state_and_the_loop_running() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = WatchHarness::new(completed(local_snapshot(tmpdir.path())))
        .run([normal(WatchKey::Redraw), normal(WatchKey::Down)]);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(run.frames.len() >= 3);
}

#[test]
fn frame_renderer_invalidate_forces_a_full_redraw() {
    with_watch_test_display((10, 2), || {
        let mut renderer = FrameRenderer::new();
        renderer.render("a\nb", (10, 2)).expect("render");
        assert!(!renderer.needs_full_redraw);
        renderer.invalidate();
        assert!(renderer.needs_full_redraw);
        renderer.render("a\nb", (10, 2)).expect("render again");
        assert!(!renderer.needs_full_redraw);
    });
}

#[test]
fn tab_moves_focus_and_routes_navigation_to_the_log_pane() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = paging_harness(tmpdir.path()).run([
        normal(WatchKey::FocusNext),
        normal(WatchKey::Up),
        normal(WatchKey::Up),
        normal(WatchKey::Up),
    ]);
    assert_eq!(run.result.state.focus, PaneFocus::Logs);
    assert_eq!(run.result.state.log_scroll, 3);
    assert!(!run.result.state.follow_logs);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("api"));
    let frame = run.last_frame_text();
    assert!(
        frame.contains("[Logs · api]"),
        "focused pane title is marked"
    );
    assert!(frame.contains("Services (2)"));
    assert!(!frame.contains("[Services]"));

    let run = paging_harness(tmpdir.path()).run([
        normal(WatchKey::FocusNext),
        normal(WatchKey::Up),
        normal(WatchKey::FocusNext),
        normal(WatchKey::Down),
    ]);
    assert_eq!(run.result.state.focus, PaneFocus::Services);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(
        run.result.state.follow_logs,
        "switching service follows again"
    );
}

#[test]
fn zoom_fills_the_body_with_the_focused_pane() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    write_log(&snapshot, "api", "ERROR: boom\nok\n");

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::Zoom)]);
    assert!(run.result.state.zoomed);
    let frame = run.last_frame_text();
    assert!(frame.contains("[Services] (2)"));
    assert!(!frame.contains("Logs ·"));

    let run =
        WatchHarness::new(snapshot).run([normal(WatchKey::FocusNext), normal(WatchKey::Zoom)]);
    let lines = run.last_frame();
    assert!(lines.iter().any(|line| line.starts_with("[Logs · api]")));
    assert!(!run.last_frame_text().contains("STATE  SERVICE"));
    // No severity rail in the zoomed log so copied text is clean.
    assert!(lines.iter().any(|line| line == "ERROR: boom"));
}

#[test]
fn escape_closes_overlays_then_clears_search_then_unzooms() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));

    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
        normal(WatchKey::Escape),
    ]);
    assert!(!run.result.state.show_help);
    assert!(run.result.state.show_detail);

    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
        normal(WatchKey::Escape),
        normal(WatchKey::Escape),
    ]);
    assert!(!run.result.state.show_help);
    assert!(!run.result.state.show_detail);

    let mut keys = vec![normal(WatchKey::Search)];
    keys.extend(typed("w"));
    keys.extend([
        search(SearchKey::Submit),
        normal(WatchKey::Zoom),
        normal(WatchKey::Escape),
    ]);
    let run = WatchHarness::new(snapshot.clone()).run(keys.clone());
    assert_eq!(run.result.state.filter, None, "Esc clears the filter first");
    assert!(run.result.state.zoomed);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));

    keys.push(normal(WatchKey::Escape));
    let run = WatchHarness::new(snapshot).run(keys);
    assert!(!run.result.state.zoomed, "then Esc unzooms");
}

#[test]
fn ctrl_c_quits_even_while_typing_a_query() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut keys = vec![normal(WatchKey::LogSearch)];
    keys.extend(typed("q"));
    keys.push(normal(WatchKey::Quit));
    // Anything scripted after Ctrl-C must never run.
    keys.push(normal(WatchKey::Down));
    let run = WatchHarness::new(completed(local_snapshot(tmpdir.path()))).run(keys);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("api"));
    assert_eq!(run.result.state.log_query.as_deref(), Some("q"));
}

#[test]
fn service_filter_applies_while_typing_and_cancel_restores_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));

    let mut keys = vec![normal(WatchKey::Search)];
    keys.extend(typed("wor"));
    let run = WatchHarness::new(snapshot.clone()).run(keys.clone());
    let frame = run.last_frame_text();
    assert!(frame.contains("filter services: wor"));
    assert!(frame.contains("filter: wor"));
    assert!(!frame.contains("READY"), "api is filtered out while typing");

    keys.push(search(SearchKey::Cancel));
    let run = WatchHarness::new(snapshot.clone()).run(keys);
    assert_eq!(run.result.state.filter, None);

    let mut keys = vec![normal(WatchKey::Search)];
    keys.extend(typed("wor"));
    keys.push(search(SearchKey::Submit));
    let run = WatchHarness::new(snapshot).run(keys);
    assert_eq!(run.result.state.filter.as_deref(), Some("wor"));
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
}

fn search_harness(root: &Path) -> WatchHarness {
    let snapshot = completed(local_snapshot(root));
    write_log(
        &snapshot,
        "api",
        "start\nhit one\nx\nhit two\ny\nhit three\nz\n",
    );
    WatchHarness::new(snapshot)
}

fn find_keys(query: &str) -> Vec<WatchInput> {
    let mut keys = vec![normal(WatchKey::LogSearch)];
    keys.extend(typed(query));
    keys.push(search(SearchKey::Submit));
    keys
}

#[test]
fn log_find_jumps_to_the_newest_match_and_marks_the_rail() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run = search_harness(tmpdir.path()).run(find_keys("hit"));
    assert_eq!(run.result.state.log_query.as_deref(), Some("hit"));
    assert_eq!(run.result.state.log_cursor, Some(5));
    assert!(!run.result.state.follow_logs);
    let frame = run.last_frame_text();
    assert!(frame.contains("\u{25b6} hit three"), "{frame}");
    assert!(frame.contains("/ hit two"));
    assert!(frame.contains("/hit 3 matches"));

    // Cancelling an in-progress find restores the previous view.
    let mut keys = vec![normal(WatchKey::LogSearch)];
    keys.extend(typed("hit"));
    keys.push(search(SearchKey::Cancel));
    let run = search_harness(tmpdir.path()).run(keys);
    assert_eq!(run.result.state.log_query, None);
    assert_eq!(run.result.state.log_cursor, None);
    assert!(run.result.state.follow_logs);
}

#[test]
fn n_and_shift_n_step_through_matches_and_wrap() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let run_with = |extra: &[WatchKey]| {
        let mut keys = find_keys("hit");
        keys.extend(extra.iter().copied().map(normal));
        search_harness(tmpdir.path()).run(keys).result.state
    };
    assert_eq!(run_with(&[WatchKey::MatchOlder]).log_cursor, Some(3));
    assert_eq!(
        run_with(&[WatchKey::MatchOlder, WatchKey::MatchOlder]).log_cursor,
        Some(1)
    );
    let wrapped = run_with(&[WatchKey::MatchOlder; 3]);
    assert_eq!(wrapped.log_cursor, Some(5));
    assert_eq!(
        wrapped.notice.as_deref(),
        Some("search wrapped to the newest lines")
    );
    let newer = run_with(&[
        WatchKey::MatchOlder,
        WatchKey::MatchOlder,
        WatchKey::MatchNewer,
    ]);
    assert_eq!(newer.log_cursor, Some(3));
    let wrapped = run_with(&[WatchKey::MatchNewer]);
    assert_eq!(wrapped.log_cursor, Some(1));
    assert_eq!(
        wrapped.notice.as_deref(),
        Some("search wrapped to the oldest lines")
    );

    let run = search_harness(tmpdir.path()).run([normal(WatchKey::MatchOlder)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no active search; press f to find in logs")
    );
}

#[test]
fn e_and_shift_e_jump_between_error_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let harness = || {
        let snapshot = completed(local_snapshot(tmpdir.path()));
        write_log(
            &snapshot,
            "api",
            "ok\nERROR: boom\nfine\nwarning: low disk\nTraceback (most recent call last)\ndone\n",
        );
        WatchHarness::new(snapshot)
    };
    let run = harness().run([normal(WatchKey::ErrorOlder)]);
    assert_eq!(run.result.state.log_cursor, Some(4));
    let frame = run.last_frame_text();
    assert!(frame.contains("\u{25b6} Traceback (most recent call last)"));
    assert!(frame.contains("E ERROR: boom"), "{frame}");
    assert!(frame.contains("W warning: low disk"));

    let run = harness().run([normal(WatchKey::ErrorOlder), normal(WatchKey::ErrorOlder)]);
    assert_eq!(run.result.state.log_cursor, Some(1));
    let run = harness().run([
        normal(WatchKey::ErrorOlder),
        normal(WatchKey::ErrorOlder),
        normal(WatchKey::ErrorNewer),
    ]);
    assert_eq!(run.result.state.log_cursor, Some(4));
}

#[test]
fn all_logs_view_is_built_on_demand() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    write_log(&snapshot, "api", "hello api\n");
    write_log(&snapshot, "worker", "hello worker\n");

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleAllLogs)]);
    assert_eq!(run.result.state.log_view_mode, LogViewMode::All);
    let frame = run.last_frame_text();
    assert!(frame.contains("Logs · all services"));
    assert!(frame.contains("[api]    hello api"));
    assert!(frame.contains("[worker] hello worker"));

    let run = WatchHarness::new(snapshot).run([
        normal(WatchKey::ToggleAllLogs),
        normal(WatchKey::ToggleAllLogs),
    ]);
    assert_eq!(run.result.state.log_view_mode, LogViewMode::Selected);
}

#[test]
fn wrap_and_sort_toggles_keep_the_selected_service() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Down),
        normal(WatchKey::ToggleWrap),
        normal(WatchKey::CycleSort),
    ]);
    assert!(run.result.state.log_wrap);
    assert_eq!(run.result.state.sort_mode, ServiceSort::Triage);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(run.last_frame_text().contains("WRAP"));
    assert!(run.last_frame_text().contains("triage"));

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.sort = ServiceSort::Triage;
    harness.initial_service = Some("worker".into());
    let run = harness.run([]);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
}

#[test]
fn command_hints_work_while_the_job_is_running() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let expected = command_hint_for_key(WatchKey::DebugHint, &snapshot.record, None);

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::DebugHint)]);
    assert!(matches!(run.result.outcome, WatchOutcome::Interrupted(_)));
    assert_eq!(run.result.command_hint.as_deref(), Some(expected.as_str()));
    assert_eq!(run.result.state.notice, Some(format!("copied: {expected}")));
    assert!(run.last_frame_text().contains("copied: hpc-compose debug"));

    let run = WatchHarness::new(snapshot).run([normal(WatchKey::LogsHint)]);
    assert!(
        run.result
            .command_hint
            .as_deref()
            .is_some_and(|hint| hint.contains("--service api --lines 200"))
    );
}

#[test]
fn footer_says_what_quit_does() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let run = WatchHarness::new(snapshot.clone()).run([]);
    assert!(
        run.last_frame()
            .last()
            .is_some_and(|line| line.starts_with("q detach (job keeps running)"))
    );

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.quit_action = QuitAction::StopJob;
    let run = harness.run([]);
    assert!(
        run.last_frame()
            .last()
            .is_some_and(|line| line.starts_with("q stop & quit"))
    );
}

#[test]
fn pager_key_opens_the_selected_log_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    take_pager_requests();

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::OpenPager)]);
    assert!(take_pager_requests().is_empty());
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no log file yet for api")
    );

    let log = write_log(&snapshot, "api", "hello\n");
    WatchHarness::new(snapshot).run([normal(WatchKey::OpenPager)]);
    assert_eq!(take_pager_requests(), vec![log]);
}

#[test]
fn pager_command_defaults_to_less_at_the_end() {
    assert_eq!(
        pager_command(None),
        ("less".to_string(), vec!["-R".to_string(), "+G".to_string()])
    );
    assert_eq!(
        pager_command(Some("  ")),
        ("less".to_string(), vec!["-R".to_string(), "+G".to_string()])
    );
    assert_eq!(
        pager_command(Some("most -s")),
        ("most".to_string(), vec!["-s".to_string()])
    );
}

#[test]
fn pager_handoff_restores_both_terminal_modes_and_reports_the_first_error() {
    let calls = RefCell::new(Vec::new());
    let step = |name: &'static str, result: Result<()>| {
        let calls = &calls;
        move || {
            calls.borrow_mut().push(name);
            result
        }
    };
    let pager = |outcome: PagerOutcome| {
        let calls = &calls;
        move || {
            calls.borrow_mut().push("pager");
            outcome
        }
    };
    let failing = |message: &'static str| Err(anyhow::anyhow!(message));

    // Normal round trip.
    let outcome = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", Ok(())),
        step("screen", Ok(())),
    )
    .expect("clean handoff");
    assert_eq!(outcome, PagerOutcome::Closed);
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);

    // A failing pager command is not a terminal error.
    let outcome = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::CommandFailed(
            "pager 'less' exited with 1".into(),
        )),
        step("raw", Ok(())),
        step("screen", Ok(())),
    )
    .expect("pager failure is not a terminal error");
    assert_eq!(
        outcome,
        PagerOutcome::CommandFailed("pager 'less' exited with 1".into())
    );
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);

    // Re-entry attempts both steps and reports the first failure.
    let err = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", failing("raw mode lost")),
        step("screen", Ok(())),
    )
    .expect_err("raw mode failure is fatal");
    assert_eq!(err.to_string(), "raw mode lost");
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);
    let err = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", failing("raw mode lost")),
        step("screen", failing("alternate screen lost")),
    )
    .expect_err("both re-entry steps failed");
    assert_eq!(err.to_string(), "raw mode lost");
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);
    let err = hand_terminal_to_pager(
        step("leave", Ok(())),
        pager(PagerOutcome::Closed),
        step("raw", Ok(())),
        step("screen", failing("alternate screen lost")),
    )
    .expect_err("alternate screen failure is fatal");
    assert_eq!(err.to_string(), "alternate screen lost");
    assert_eq!(calls.take(), ["leave", "pager", "raw", "screen"]);

    // Failing to leave the watch UI never starts the pager.
    let err = hand_terminal_to_pager(
        step("leave", failing("cooked mode refused")),
        pager(PagerOutcome::Closed),
        step("raw", Ok(())),
        step("screen", Ok(())),
    )
    .expect_err("leave failure is fatal");
    assert_eq!(err.to_string(), "cooked mode refused");
    assert_eq!(calls.take(), ["leave"]);
}

#[test]
fn pager_command_failure_is_a_notice_and_terminal_errors_end_the_loop() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let log = write_log(&snapshot, "api", "hello\n");
    take_pager_requests();

    let run = with_scripted_pager(
        ScriptedPager::Outcome(PagerOutcome::CommandFailed(
            "pager 'less' exited with exit status: 2".into(),
        )),
        || WatchHarness::new(snapshot.clone()).run([normal(WatchKey::OpenPager)]),
    );
    assert_eq!(take_pager_requests(), vec![log.clone()]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("pager: pager 'less' exited with exit status: 2")
    );

    // A terminal leave/re-enter error must not leave the loop drawing frames
    // onto the cooked screen: it ends the loop so the guard restores.
    let (result, frames) = with_scripted_pager(
        ScriptedPager::TerminalError("failed to re-enter the watch UI after the pager"),
        || {
            WatchHarness::new(snapshot).try_run([
                normal(WatchKey::OpenPager),
                normal(WatchKey::Down),
                normal(WatchKey::Down),
            ])
        },
    );
    assert_eq!(take_pager_requests(), vec![log]);
    let err = result.expect_err("terminal error ends the loop");
    assert_eq!(
        err.to_string(),
        "failed to re-enter the watch UI after the pager"
    );
    assert_eq!(
        frames.len(),
        1,
        "no frame is drawn after the terminal error"
    );
}

#[test]
fn mouse_toggle_and_refresh_report_through_notices() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleMouse)]);
    assert!(run.result.state.mouse_enabled);
    assert!(
        run.result
            .state
            .notice
            .as_deref()
            .is_some_and(|notice| notice.starts_with("mouse capture on"))
    );
    assert!(run.last_frame_text().contains("MOUSE"));

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.prefs.mouse = true;
    let run = harness.run([normal(WatchKey::ToggleMouse)]);
    assert!(!run.result.state.mouse_enabled);

    let run = WatchHarness::new(snapshot).run([normal(WatchKey::Refresh)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("refreshing scheduler state now")
    );
}

#[test]
fn failed_job_holds_on_the_failing_service_with_remediation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.scheduler.state = "FAILED".into();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    snapshot.services[1].status = Some("failed".into());
    snapshot.services[1].last_exit_code = Some(1);
    write_log(&snapshot, "worker", "Traceback (most recent call last)\n");

    let mut harness = WatchHarness::new(snapshot);
    harness.hold_on_exit = HoldOnExit::Failure;
    let run = harness.run([]);
    assert!(matches!(run.result.outcome, WatchOutcome::Failed(_)));
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    let lines = run.last_frame();
    assert!(
        lines[2].starts_with(
            "\u{2717} FAILED · worker exit 1 · press L to read the failing log, d to copy the debug command"
        ),
        "{lines:#?}"
    );
    assert!(
        lines
            .last()
            .is_some_and(|line| line.starts_with("q exit  d debug"))
    );
    let exit_tail = run.result.exit_tail.expect("exit tail");
    assert_eq!(exit_tail.service, "worker");
    assert_eq!(exit_tail.lines, vec!["Traceback (most recent call last)"]);
}

#[test]
fn exit_tail_keeps_the_last_twenty_lines_including_the_live_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    write_log(
        &snapshot,
        "api",
        &format!("{}progress 7%", numbered_lines(30)),
    );
    let run = WatchHarness::new(snapshot).run([]);
    let tail = run.result.exit_tail.expect("exit tail");
    assert_eq!(tail.lines.len(), EXIT_LOG_TAIL_LINES);
    assert_eq!(tail.lines.first().map(String::as_str), Some("line 011"));
    assert_eq!(tail.lines.last().map(String::as_str), Some("progress 7%"));
}

#[test]
fn exit_tail_lines_strip_color_when_stdout_has_none() {
    let tail = ExitLogTail {
        service: "api".into(),
        lines: vec!["\x1b[31mred\x1b[0m".into(), "plain".into()],
    };
    assert_eq!(
        exit_log_tail_lines(&tail, &plain_style()),
        vec!["Last log lines (api):", "  red", "  plain"]
    );
    let colored = exit_log_tail_lines(&tail, &StyleContext::for_test(true, true));
    assert_eq!(colored[1], format!("  \x1b[31mred\x1b[0m{ANSI_RESET_ALL}"));
    assert!(
        exit_log_tail_lines(
            &ExitLogTail {
                service: "api".into(),
                lines: Vec::new()
            },
            &plain_style()
        )
        .is_empty()
    );
}

#[test]
fn exit_tail_rereads_output_flushed_after_the_last_tail_tick() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.scheduler.state = "FAILED".into();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    let failed = WatchOutcome::Failed(snapshot.scheduler.clone());
    let log = write_log(&snapshot, "api", "Traceback (most recent call last)\n");
    let record = snapshot.record.clone();
    let expected = vec![
        "Traceback (most recent call last)",
        "RuntimeError: boom",
        "exit 1",
    ];

    // The crash lines land after the view last tailed the log.
    let session = session_for(&record, snapshot.clone());
    append_log(&log, "RuntimeError: boom\nexit 1");
    let tail = session
        .into_result(failed.clone())
        .exit_tail
        .expect("exit tail");
    assert_eq!(tail.service, "api");
    assert_eq!(tail.lines, expected);

    // A log that disappeared falls back to what the view already held.
    let session = session_for(&record, snapshot);
    fs::remove_file(&log).expect("remove log");
    let tail = session.into_result(failed).exit_tail.expect("exit tail");
    assert_eq!(tail.lines, expected);
}

#[test]
fn exit_tail_suffix_is_byte_bounded() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("service.log");
    let mut contents = numbered_lines(5);
    contents.push_str(&"p\r".repeat(MAX_SEED_BYTES as usize));
    contents.push_str("final 100%");
    fs::write(&path, &contents).expect("log");
    let lines = read_log_suffix(&path, EXIT_LOG_TAIL_LINES).expect("suffix");
    assert_eq!(lines.last().map(String::as_str), Some("final 100%"));
    assert!(
        lines
            .first()
            .is_some_and(|line| line.contains("older output not shown")),
        "{lines:?}"
    );
    assert!(read_log_suffix(&tmpdir.path().join("missing.log"), 5).is_some_and(|l| l.is_empty()));
}

#[test]
fn restart_writes_a_request_for_local_and_slurm_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let record = snapshot.record.clone();
    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::Restart)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("restart requested: api")
    );
    let restart_dir = runtime_job_root_for_record(&record)
        .join("control")
        .join("restart");
    assert_eq!(fs::read_dir(&restart_dir).expect("restart dir").count(), 1);

    // Local `dev` jobs that pre-created `dev-control/` keep using `dev-control/restart`.
    let dev_control_dir = runtime_job_root_for_record(&record).join("dev-control");
    fs::create_dir_all(&dev_control_dir).expect("dev-control");
    let run_dev = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::Restart)]);
    assert_eq!(
        run_dev.result.state.notice.as_deref(),
        Some("restart requested: api")
    );
    assert_eq!(
        fs::read_dir(dev_control_dir.join("restart"))
            .expect("dev-control restart dir")
            .count(),
        1
    );

    // Live Slurm jobs write restart requests under `<job-root>/control/restart`.
    let slurm_tmp = tempfile::tempdir().expect("slurm tmpdir");
    let mut slurm = completed(local_snapshot(slurm_tmp.path()));
    slurm.record.backend = SubmissionBackend::Slurm;
    let slurm_record = slurm.record.clone();
    let run_slurm = WatchHarness::new(slurm).run([normal(WatchKey::Restart)]);
    assert_eq!(
        run_slurm.result.state.notice.as_deref(),
        Some("restart requested: api")
    );
    let slurm_restart_dir = runtime_job_root_for_record(&slurm_record)
        .join("control")
        .join("restart");
    assert_eq!(
        fs::read_dir(&slurm_restart_dir)
            .expect("slurm restart dir")
            .count(),
        1
    );
}

// ---------------------------------------------------------------------------
// Worker, cadence, and liveness
// ---------------------------------------------------------------------------

fn status(state: &str, source: SchedulerSource) -> SchedulerStatus {
    SchedulerStatus {
        state: state.into(),
        source,
        terminal: false,
        failed: false,
        detail: None,
    }
}

#[test]
fn scheduler_cadence_adapts_to_job_state() {
    let adaptive = RefreshCadence::from_prefs(&WatchPrefs::default());
    let running = status("RUNNING", SchedulerSource::Squeue);
    let pending = status("PENDING", SchedulerSource::Squeue);
    assert_eq!(adaptive.local_state, Duration::from_secs(1));
    assert_eq!(
        adaptive.scheduler_interval(&running, None),
        Duration::from_secs(5)
    );
    assert_eq!(
        adaptive.scheduler_interval(&pending, Some(Duration::from_secs(10))),
        Duration::from_secs(15)
    );
    assert_eq!(
        adaptive.scheduler_interval(&pending, Some(Duration::from_secs(600))),
        Duration::from_secs(30)
    );

    let explicit = RefreshCadence::from_prefs(&WatchPrefs {
        data_refresh: Some(Duration::from_millis(2500)),
        ..WatchPrefs::default()
    });
    assert_eq!(explicit.local_state, Duration::from_millis(2500));
    assert_eq!(
        explicit.scheduler_interval(&pending, Some(Duration::from_secs(600))),
        Duration::from_millis(2500)
    );
}

#[test]
fn sstat_attempts_are_never_repeated_within_thirty_seconds() {
    let t0 = Instant::now();
    let at = |seconds| t0 + Duration::from_secs(seconds);
    let every_5s = Duration::from_secs(5);

    // The first refresh is due immediately.
    assert!(metrics_refresh_due(t0, false, None, every_5s, None));

    // After an `sstat` attempt (successful or failed), neither the metrics
    // cadence nor a forced `R` refresh may run it again within 30 s.
    let last = Some(t0);
    assert!(!metrics_refresh_due(at(5), false, last, every_5s, last));
    assert!(!metrics_refresh_due(at(5), true, last, every_5s, last));
    assert!(!metrics_refresh_due(at(29), true, last, every_5s, last));
    assert!(metrics_refresh_due(at(30), false, last, every_5s, last));
    // A slower configured cadence still wins over the floor.
    let every_60s = Duration::from_secs(60);
    assert!(!metrics_refresh_due(at(30), false, last, every_60s, last));
    assert!(metrics_refresh_due(at(60), false, last, every_60s, last));

    // Sampler-only refreshes follow the metrics cadence and forced refreshes.
    let old_sstat = Some(t0);
    assert!(!metrics_refresh_due(
        at(32),
        false,
        Some(at(31)),
        every_5s,
        old_sstat
    ));
    assert!(metrics_refresh_due(
        at(32),
        true,
        Some(at(31)),
        every_5s,
        old_sstat
    ));
    assert!(metrics_refresh_due(
        at(36),
        false,
        Some(at(31)),
        every_5s,
        old_sstat
    ));
    assert!(metrics_refresh_due(at(2), true, Some(t0), every_5s, None));

    // Which builds count as `sstat` attempts.
    let no_steps = stats_snapshot_with_cpu(None, true);
    let mut sampler_steps = stats_snapshot_with_cpu(None, true);
    sampler_steps.sampler.as_mut().expect("sampler").slurm = Some(SlurmSamplerSnapshot {
        sampled_at: "2026-04-05T10:00:10Z".into(),
        steps: vec![step_with_max_rss("1G")],
    });
    let failed: Result<StatsSnapshot> = Err(anyhow::anyhow!("sstat exited with status 1"));
    assert!(stats_may_have_run_sstat(true, &Ok(no_steps.clone())));
    assert!(stats_may_have_run_sstat(true, &failed));
    assert!(!stats_may_have_run_sstat(true, &Ok(sampler_steps)));
    assert!(!stats_may_have_run_sstat(false, &Ok(no_steps)));
    assert!(!stats_may_have_run_sstat(false, &failed));
}

#[test]
fn failed_scheduler_probes_keep_the_last_good_state_and_pending_reason() {
    let t0 = Instant::now();
    let queue = |reason: &str| {
        Some(QueueDiagnostics {
            pending_reason: Some(reason.into()),
            eligible_time: None,
            start_time: None,
        })
    };
    let mut timed_out = status("unknown", SchedulerSource::LocalOnly);
    timed_out.detail = Some("scheduler state is not available: squeue timed out after 10s".into());

    let mut scheduler = WorkerScheduler::new(
        status("PENDING", SchedulerSource::Squeue),
        queue("Priority"),
        1_000,
        t0,
    );
    assert_eq!(scheduler.pending_since, Some(t0));
    assert_eq!(scheduler.last_visible_at, Some(1_000));

    // A timeout keeps PENDING, its reason, and the pending clock.
    let error = scheduler.apply_probe(
        timed_out.clone(),
        None,
        0,
        1_005,
        t0 + Duration::from_secs(5),
    );
    assert!(error.is_some_and(|error| error.contains("timed out")));
    assert_eq!(scheduler.status.state, "PENDING");
    assert_eq!(scheduler.queue, queue("Priority"));
    assert_eq!(scheduler.pending_since, Some(t0));
    assert_eq!(scheduler.last_visible_at, Some(1_000));

    // A good probe replaces everything.
    let error = scheduler.apply_probe(
        status("RUNNING", SchedulerSource::Squeue),
        queue("None"),
        0,
        1_010,
        t0 + Duration::from_secs(10),
    );
    assert_eq!(error, None);
    assert_eq!(scheduler.status.state, "RUNNING");
    assert_eq!(scheduler.queue, queue("None"));
    assert_eq!(scheduler.pending_since, None);
    assert_eq!(scheduler.last_visible_at, Some(1_010));

    // A later failure never turns RUNNING into unknown.
    let error = scheduler.apply_probe(timed_out, None, 0, 1_015, t0 + Duration::from_secs(15));
    assert!(error.is_some());
    assert_eq!(scheduler.status.state, "RUNNING");
    assert_eq!(scheduler.status.source, SchedulerSource::Squeue);
    assert_eq!(scheduler.queue, queue("None"));
}

#[test]
fn paused_worker_sends_nothing_until_the_pager_returns() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let (tx, rx) = mpsc::channel();
    let shutdown = Arc::new(AtomicBool::new(false));
    let paused = Arc::new(AtomicBool::new(true));
    let config = WorkerConfig {
        record: snapshot.record.clone(),
        stats_options: StatsOptions {
            scheduler: missing_scheduler_options(),
            sstat_bin: "/definitely/missing-sstat".into(),
            accounting: false,
            summary: false,
        },
        cadence: RefreshCadence::from_prefs(&WatchPrefs {
            data_refresh: Some(Duration::from_millis(100)),
            ..WatchPrefs::default()
        }),
        metrics_refresh: Duration::from_millis(100),
        initial_scheduler: snapshot.scheduler.clone(),
        initial_queue: None,
    };
    let signals = WorkerSignals {
        shutdown: Arc::clone(&shutdown),
        // Even a pending forced refresh waits for the pager to close.
        refresh: Arc::new(AtomicBool::new(true)),
        paused: Arc::clone(&paused),
    };
    let worker = std::thread::spawn(move || run_watch_worker(config, tx, signals));

    std::thread::sleep(Duration::from_millis(400));
    assert!(
        matches!(rx.try_recv(), Err(mpsc::TryRecvError::Empty)),
        "a paused worker queues nothing"
    );
    paused.store(false, Ordering::SeqCst);
    assert!(
        rx.recv_timeout(Duration::from_secs(10)).is_ok(),
        "the worker resumes once the pager returns"
    );
    shutdown.store(true, Ordering::SeqCst);
    drop(rx);
    worker.join().expect("worker exits");
}

#[test]
fn probe_failures_are_detected_and_summarized() {
    let mut failed = status("unknown", SchedulerSource::LocalOnly);
    failed.detail = Some("scheduler state is not available: squeue timed out after 10s".into());
    assert!(probe_failure(&failed).is_some());
    assert_eq!(short_probe_reason("squeue timed out after 10s"), "timeout");
    assert_eq!(
        short_probe_reason("squeue: No such file or directory"),
        "not found"
    );
    assert_eq!(short_probe_reason("exit status 1"), "unavailable");

    let mut gap = status("unknown", SchedulerSource::LocalOnly);
    gap.detail = Some("job is not visible in squeue or sacct yet".into());
    assert_eq!(probe_failure(&gap), None);
    assert_eq!(
        probe_failure(&status("RUNNING", SchedulerSource::Squeue)),
        None
    );
}

#[test]
fn liveness_badge_tracks_success_slow_probes_and_failures() {
    let t0 = Instant::now();
    let at = |seconds| t0 + Duration::from_secs(seconds);
    let mut live = SourceLiveness::default();
    assert_eq!(live.badge("squeue", t0).state, LivenessState::Waiting);

    live.record(ProbeEvent::Started, t0);
    live.record(ProbeEvent::Finished { error: None }, at(1));
    assert_eq!(
        live.badge("squeue", at(3)).state,
        LivenessState::Ok { age_seconds: 2 }
    );

    // A probe in flight briefly keeps showing the last good age.
    live.record(ProbeEvent::Started, at(5));
    assert_eq!(
        live.badge("squeue", at(6)).state,
        LivenessState::Ok { age_seconds: 5 }
    );
    assert_eq!(
        live.badge("squeue", at(13)).state,
        LivenessState::Busy { seconds: 8 }
    );
    live.record(
        ProbeEvent::Finished {
            error: Some("scheduler state is not available: squeue timed out".into()),
        },
        at(15),
    );
    assert_eq!(
        live.badge("squeue", at(16)).state,
        LivenessState::Failed {
            reason: "timeout".into()
        }
    );
}

#[test]
fn liveness_badge_renders_with_unicode_and_ascii_glyphs() {
    let render = |state: LivenessState, style: StyleContext| {
        render_liveness_badge(
            &LivenessBadge {
                label: "squeue",
                state,
            },
            &Glyphs::for_style(&style),
            &style,
        )
    };
    let unicode = plain_style();
    let ascii = StyleContext::plain();
    assert_eq!(
        render(LivenessState::Ok { age_seconds: 2 }, unicode),
        "squeue \u{2713} 2s"
    );
    assert_eq!(
        render(LivenessState::Busy { seconds: 8 }, unicode),
        "squeue \u{2026} 8s"
    );
    assert_eq!(
        render(
            LivenessState::Failed {
                reason: "timeout".into()
            },
            unicode
        ),
        "squeue \u{2717} timeout"
    );
    assert_eq!(
        render(LivenessState::Ok { age_seconds: 2 }, ascii),
        "squeue ok 2s"
    );
    assert_eq!(
        render(LivenessState::Busy { seconds: 8 }, ascii),
        "squeue .. 8s"
    );
    assert_eq!(
        render(
            LivenessState::Failed {
                reason: "timeout".into()
            },
            ascii
        ),
        "squeue !! timeout"
    );
    let colored = StyleContext::for_test(true, true);
    assert!(render(LivenessState::Ok { age_seconds: 2 }, colored).contains("\x1b[32m"));
    assert!(render(LivenessState::Busy { seconds: 8 }, colored).contains("\x1b[33m"));
}

fn snapshot_with_job(job_id: &str) -> Box<PsSnapshot> {
    let mut snapshot = sample_snapshot();
    snapshot.record.job_id = job_id.into();
    Box::new(snapshot)
}

#[test]
fn drain_worker_messages_keeps_the_freshest_data_and_every_probe_event() {
    let telemetry = WatchTelemetry {
        cpu_util_pct: Some(10.0),
        ..WatchTelemetry::default()
    };
    let drained = drain_worker_messages([
        WatchWorkerMsg::Snapshot(Ok(snapshot_with_job("old"))),
        WatchWorkerMsg::Probe(ProbeEvent::Started),
        WatchWorkerMsg::Telemetry(None),
        WatchWorkerMsg::Snapshot(Ok(snapshot_with_job("new"))),
        WatchWorkerMsg::Probe(ProbeEvent::Finished { error: None }),
        WatchWorkerMsg::Telemetry(Some(Box::new(telemetry.clone()))),
    ]);
    let snapshot = drained.snapshot.expect("snapshot").expect("ok snapshot");
    assert_eq!(snapshot.record.job_id, "new");
    assert_eq!(drained.telemetry, Some(Some(Box::new(telemetry))));
    assert_eq!(drained.probes.len(), 2);

    let empty = drain_worker_messages(std::iter::empty());
    assert!(empty.snapshot.is_none() && empty.telemetry.is_none() && empty.probes.is_empty());
}

#[test]
fn worker_errors_keep_the_last_state_and_raise_a_banner() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    let now = Instant::now();

    let changed = session.apply_worker(
        DrainedWorker {
            snapshot: Some(Err("state.json is unreadable".into())),
            telemetry: None,
            probes: Vec::new(),
        },
        now,
    );
    assert!(changed);
    assert_eq!(session.snapshot.services.len(), 2, "last good state kept");
    assert!(matches!(
        session.badge(now).state,
        LivenessState::Failed { .. }
    ));
    let badge = session.badge(now);
    let frame = session.frame(120, 30, 1_000, None, &badge);
    let lines = canonical_frame_lines(&frame.text);
    assert!(
        lines[28].contains(
            "status refresh failed: state.json is unreadable · showing last known state · R retry"
        ),
        "{lines:#?}"
    );
    assert!(lines[0].ends_with("state \u{2717} unavailable"));

    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(snapshot))),
            telemetry: None,
            probes: Vec::new(),
        },
        now,
    );
    assert_eq!(session.status_error, None);
    assert!(matches!(session.badge(now).state, LivenessState::Ok { .. }));

    let telemetry = WatchTelemetry {
        cpu_util_pct: Some(50.0),
        ..WatchTelemetry::default()
    };
    let drained = || DrainedWorker {
        snapshot: None,
        telemetry: Some(Some(Box::new(telemetry.clone()))),
        probes: Vec::new(),
    };
    assert!(session.apply_worker(drained(), now));
    assert!(
        !session.apply_worker(drained(), now),
        "unchanged telemetry does not repaint"
    );
}

// ---------------------------------------------------------------------------
// Telemetry
// ---------------------------------------------------------------------------

fn stats_snapshot_with_cpu(cpu: Option<CpuSnapshot>, available: bool) -> StatsSnapshot {
    StatsSnapshot {
        job_id: "12345".into(),
        record: None,
        metrics_dir: None,
        scheduler: status("RUNNING", SchedulerSource::Squeue),
        available,
        reason: None,
        source: "sampler".into(),
        notes: vec![],
        sampler: Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![],
            gpu: None,
            slurm: None,
            cpu,
        }),
        steps: vec![],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        host_facts: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
    }
}

fn step_with_max_rss(max_rss: &str) -> StepStats {
    StepStats {
        step_id: "12345.0".into(),
        ntasks: "1".into(),
        ave_cpu: String::new(),
        ave_rss: String::new(),
        max_rss: max_rss.into(),
        alloc_tres: String::new(),
        tres_usage_in_ave: String::new(),
        alloc_tres_map: Default::default(),
        usage_tres_in_ave_map: Default::default(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
    }
}

fn gpu_nodes() -> Vec<GpuNodeSummary> {
    vec![
        GpuNodeSummary {
            node: Some("node01".into()),
            gpu_count: 2,
            avg_utilization_gpu: Some(80.0),
            memory_used_mib: Some(1000),
            memory_total_mib: Some(40000),
            power_draw_w: Some(100.0),
            power_limit_w: Some(500.0),
        },
        GpuNodeSummary {
            node: Some("node02".into()),
            gpu_count: 4,
            avg_utilization_gpu: Some(50.0),
            memory_used_mib: Some(3000),
            memory_total_mib: Some(80000),
            power_draw_w: Some(300.0),
            power_limit_w: Some(1000.0),
        },
    ]
}

#[test]
fn watch_telemetry_collects_cpu_rss_and_warnings() {
    let cpu = CpuSnapshot {
        sampled_at: "2026-04-05T10:00:10Z".into(),
        nodes: vec![CpuNodeSample {
            node: Some("nodeA".into()),
            cpu_util_pct: Some(42.7),
            core_count: Some(64),
            loadavg_1m: Some(12.5),
        }],
        summary: CpuSummary {
            node_count: 1,
            mean_util_pct: Some(42.7),
            max_util_pct: Some(42.7),
            total_core_count: Some(64),
        },
    };
    let mut snapshot = stats_snapshot_with_cpu(Some(cpu), true);
    snapshot.steps = vec![step_with_max_rss("2048K"), step_with_max_rss("1.5G")];
    snapshot.watchdog = Some(WatchdogSnapshot {
        enabled: true,
        action: WatchdogAction::Warn,
        status: WatchdogStatus::Warning,
        message: "low GPU compute with resident VRAM".into(),
        grace_period_seconds: 1,
        observations: vec![WatchdogObservation {
            resource: WatchdogResource::Gpu,
            status: WatchdogStatus::Warning,
            classification: WatchdogClassification::ResidentIdle,
            window_seconds: 120,
            observed_seconds: 120,
            sample_count: 2,
            mean_compute_pct: Some(0.0),
            max_compute_pct: Some(0.0),
            memory_resident_pct: Some(75.0),
            memory_signal: Some("gpu_memory_used_total".into()),
            message: "low GPU compute with resident VRAM".into(),
        }],
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    });

    let telemetry = watch_telemetry_from_stats(&snapshot, 0).expect("telemetry");
    assert_eq!(telemetry.cpu_util_pct, Some(42.7));
    assert_eq!(telemetry.max_rss_bytes, Some(1_610_612_736));
    assert_eq!(
        telemetry.warnings,
        vec!["watchdog: low GPU compute with resident VRAM"]
    );

    assert_eq!(
        watch_telemetry_from_stats(&stats_snapshot_with_cpu(None, false), 0),
        None
    );
}

#[test]
fn watch_telemetry_leads_with_plain_coverage_warnings() {
    let mut snapshot = stats_snapshot_with_cpu(None, true);
    snapshot.sampler.as_mut().expect("sampler").collectors = vec![CollectorStatus {
        name: "gpu".into(),
        enabled: true,
        available: true,
        note: Some("fanout failed".into()),
        last_sampled_at: Some("2026-04-05T10:00:10Z".into()),
        coverage: Some(CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            degraded_ticks: Some(1),
            reason: Some("fanout failed".into()),
        }),
    }];
    let telemetry = watch_telemetry_from_stats(&snapshot, 0).expect("telemetry");
    assert!(
        telemetry.warnings[0].starts_with("TELEMETRY DEGRADED: GPU covers batch node only (1/4)"),
        "{:?}",
        telemetry.warnings
    );
}

#[test]
fn slurm_memory_and_byte_formatting() {
    assert_eq!(parse_slurm_memory("1452K"), Some(1452 * 1024));
    assert_eq!(parse_slurm_memory("2.5G"), Some(2_684_354_560));
    assert_eq!(parse_slurm_memory("512"), Some(512));
    assert_eq!(parse_slurm_memory(""), None);
    assert_eq!(parse_slurm_memory("n/a"), None);
    assert_eq!(format_bytes_compact(41 * 1024 * 1024 * 1024), "41G");
    assert_eq!(format_bytes_compact(1_610_612_736), "1.5G");
    assert_eq!(format_bytes_compact(512), "512B");
}

#[test]
fn aggregate_gpu_nodes_sums_the_fleet() {
    let aggregate = aggregate_gpu_nodes(&gpu_nodes());
    assert_eq!(aggregate.gpu_count, 6);
    // Device-weighted mean: (80*2 + 50*4) / 6 = 60.
    assert_eq!(aggregate.avg_utilization_gpu, Some(60.0));
    assert_eq!(aggregate.memory_used_mib, Some(4000));
    assert_eq!(aggregate.memory_total_mib, Some(120000));
    assert_eq!(aggregate.power_draw_w, Some(400.0));
}

#[test]
fn header_and_details_show_gpu_cpu_and_rss_gauges() {
    let model = WatchModel {
        telemetry: Some(WatchTelemetry {
            gpu_nodes: gpu_nodes(),
            cpu_util_pct: Some(42.7),
            max_rss_bytes: Some(41 * 1024 * 1024 * 1024),
            sample_age_seconds: Some(5),
            warnings: vec!["watchdog: idle GPUs".into()],
        }),
        walltime_progress: Some(WalltimeProgress {
            original: "00:10:00".into(),
            elapsed_seconds: 300,
            total_seconds: 600,
            remaining_seconds: 300,
        }),
        ..sample_watch_model()
    };
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert_eq!(
        lines[1],
        "WALL ████░░░░ 50% · 00:05:00 left | GPU 6× █████░░░ 60% · 4/117 GiB | CPU 43% | RSS 41G | watchdog: idle GPUs"
    );
    let gpu_title = anchor_line(&lines, "GPU per node");
    assert!(
        lines[gpu_title + 1].starts_with("node01   2× █████░ 80%  · 1/39 GiB · 100 W"),
        "{lines:#?}"
    );
    assert!(lines[gpu_title + 2].starts_with("node02   4× ███░░░ 50%  · 3/78 GiB · 300 W"));
}

// ---------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------

#[test]
fn wide_frame_uses_the_split_mission_control_layout() {
    let lines = canonical_frame_lines(&render_watch_frame(&sample_watch_model(), 120, 30));
    assert_eq!(lines.len(), 30);
    assert!(
        lines[0].starts_with("hpc-compose | tmp/compose.yaml | job 12345 | [RUNNING]"),
        "{}",
        lines[0]
    );
    assert!(lines[0].ends_with(" squeue \u{2713} 2s"));
    assert_eq!(lines[1], "WALL 00:10:00");
    assert_eq!(lines[2], "\u{2713} all 2 services healthy");
    assert_eq!(lines[3], "\u{2500}".repeat(120));
    assert_eq!(
        lines[4],
        format!("{:<42} | Logs · api  FOLLOW", "[Services] (2)")
    );
    assert_eq!(
        lines[5],
        format!(
            "{:<42} | no log lines yet",
            "  STATE  SERVICE NODE     UP    RST   EXT"
        )
    );
    assert_eq!(
        lines[6],
        format!("{:<42} |", "\u{25b8} READY  api     node001  -     1/3   -")
    );
    assert_eq!(
        lines[7],
        format!("{:<42} |", "  RUN    worker  -        -     -     -")
    );
    let detail = anchor_line(&lines, "\u{2500} api \u{2500}");
    assert!(lines[detail + 1].starts_with("status ready · pid 4242"));
    assert!(lines[detail + 2].starts_with("ready  yes"));
    assert!(lines[detail + 3].starts_with("node   node001 · 1 node · 1 task"));
    assert!(lines[detail + 4].starts_with("policy restart_on_failure · 1/3 restarts"));
    assert_eq!(lines[28], "\u{2500}".repeat(120));
    assert_eq!(
        lines[29],
        "q detach (job keeps running)  ? help  Tab logs  Enter details  / filter  f find  a all  z zoom  r restart  y copy"
    );
}

#[test]
fn standard_terminal_frame_stacks_services_above_logs() {
    let mut model = sample_watch_model();
    model.log_lines = (0..40).map(|index| format!("log {index}")).collect();
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    let lines = canonical_frame_lines(&frame);
    assert_eq!(lines[4], "[Services] (2)");
    assert_eq!(lines[5], "  STATE  SERVICE NODE     UP    RST   EXT");
    assert!(lines[6].starts_with("\u{25b8} READY  api"));
    assert!(lines[7].starts_with("  RUN    worker"));
    assert!(lines[8].starts_with("Logs · api  FOLLOW  lines 28\u{2013}40 of 40"));
    assert_eq!(lines[21], "  log 39");
    assert!(
        !lines[4..].iter().any(|line| line.contains(" | ")),
        "no split pane below the header"
    );
}

#[test]
fn frames_are_padded_to_the_terminal_at_every_size() {
    let mut model = sample_watch_model();
    model.log_lines = (0..60)
        .map(|index| {
            format!(
                "\x1b[3{}mline {index} {}\x1b[0m",
                index % 7,
                "x".repeat(index * 3)
            )
        })
        .collect();
    model.log_partials = vec!["progress 40%".into()];
    let sizes = [
        (20, 7),
        (24, 8),
        (40, 9),
        (60, 12),
        (80, 24),
        (89, 20),
        (90, 20),
        (120, 30),
        (200, 60),
    ];
    for (width, height) in sizes {
        for (help, detail, zoomed, wrap) in [
            (false, false, false, false),
            (true, false, false, false),
            (false, true, false, false),
            (false, false, true, true),
        ] {
            let model = WatchModel {
                show_help: help,
                show_detail: detail,
                zoomed,
                log_wrap: wrap,
                ..model.clone()
            };
            assert_frame_fits(&render_watch_frame(&model, width, height), width, height);
            let colored = WatchModel {
                style: StyleContext::for_test(true, false),
                ..model
            };
            assert_frame_fits(&render_watch_frame(&colored, width, height), width, height);
        }
    }
}

#[test]
fn tiny_terminals_say_how_much_room_is_needed() {
    let model = sample_watch_model();
    let frame = render_watch_frame(&model, 19, 7);
    assert!(frame.contains("need 20x7"), "{frame}");
    assert!(frame.contains("have 19x7"), "{frame}");
    assert!(render_watch_frame(&model, 40, 5).contains("need 20x7, have 40x5"));
    assert!(frame.contains("q quit | resize"));
    assert!(render_watch_frame(&model, 20, 6).contains("terminal too small"));
    assert!(!render_watch_frame(&model, 20, 7).contains("terminal too small"));
    let one_row = render_watch_frame(&model, 40, 1);
    assert_eq!(one_row.split('\n').count(), 1);
}

#[test]
fn long_log_lines_are_cut_with_a_marker_and_rows_carry_a_severity_rail() {
    let mut model = sample_watch_model();
    model.log_lines = vec![
        format!("ERROR {}", "e".repeat(200)),
        "warning: disk".into(),
        "fine".into(),
    ];
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let error = anchor_line(&lines, "E ERROR");
    assert!(lines[error].ends_with("\u{203a}"), "{}", lines[error]);
    assert!(lines[error + 1].ends_with("| W warning: disk"));
    assert!(lines[error + 2].ends_with("|   fine"));
}

#[test]
fn colored_frames_highlight_the_selection_and_reset_log_colors() {
    let mut model = WatchModel {
        style: StyleContext::for_test(true, true),
        ..sample_watch_model()
    };
    model.log_lines = vec!["\x1b[31mred".into()];
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame
        .split('\n')
        .find(|line| line.contains("READY"))
        .expect("selected row");
    assert!(row.contains("\x1b[7m"), "selected row is reverse video");
    let log_row = frame
        .split('\n')
        .find(|line| line.contains("red"))
        .expect("log row");
    assert!(log_row.contains(ANSI_RESET_ALL), "log color never bleeds");
    // The focused pane title is cyan instead of bracketed.
    assert!(!frame.contains("[Services]"));
}

#[test]
fn queued_job_shows_queue_context_instead_of_empty_logs() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    model.snapshot.queue_diagnostics = Some(QueueDiagnostics {
        pending_reason: Some("Priority".into()),
        eligible_time: None,
        start_time: None,
    });
    model.snapshot.record.submitted_at = 1_000;
    model.now = 1_125;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("[PENDING 00:02:05]"), "{}", lines[0]);
    assert_eq!(lines[1], "WALL 00:10:00 requested");
    assert_eq!(
        lines[2],
        "QUEUED · queued behind higher-priority jobs · waited 00:02:05"
    );
    assert!(lines[6].starts_with("\u{25b8} QUEUED api"));
    let frame = lines.join("\n");
    assert!(frame.contains("QUEUED · job has not started"));
    assert!(frame.contains("reason  Priority \u{2013} queued behind higher-priority jobs"));
    assert!(frame.contains("logs appear when the job starts"));
}

#[test]
fn failure_banner_explains_the_terminal_state() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler = SchedulerStatus {
        state: "OUT_OF_MEMORY".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    model.snapshot.services[0].status = Some("failed".into());
    model.snapshot.services[0].last_exit_code = Some(137);
    model.hold_state = Some(WatchHoldState { failed: true });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 200, 30));
    assert!(lines[0].contains("[OUT_OF_MEMORY]"));
    let diagnosis =
        crate::terminal_state::diagnose_run("OUT_OF_MEMORY", Some(137), None).expect("diagnosis");
    let remediation = format!("{}; {}", diagnosis.likely_cause, diagnosis.fix);
    assert!(
        lines[2].starts_with(&format!(
            "\u{2717} OUT_OF_MEMORY · api exit 137 · {}",
            &remediation[..60]
        )),
        "{}",
        lines[2]
    );
    assert!(lines[6].starts_with("\u{25b8} FAIL   api"));
    assert!(lines[6].contains(" 137"));
    assert!(lines[29].starts_with("q exit  d debug  l logs  s stats  L pager  e/E errors"));
}

#[test]
fn services_without_probes_are_neutral_in_triage_and_details() {
    let mut snapshot = sample_snapshot();
    let mut db = service_fixture("db", "starting");
    db.readiness_configured = Some(true);
    db.healthy = Some(false);
    let mut batch = service_fixture("batch", "exited");
    batch.last_exit_code = Some(2);
    snapshot.services.extend([db, batch]);

    let triage = effective_services(&snapshot.services, None, ServiceSort::Triage)
        .iter()
        .map(|service| service.service_name.as_str())
        .collect::<Vec<_>>();
    assert_eq!(triage, ["batch", "db", "api", "worker"]);
    assert_eq!(service_triage_rank(&snapshot.services[1]), 2, "no probe");

    assert_eq!(readiness_label(&snapshot.services[1]), "- (no probe)");
    assert_eq!(readiness_label(&snapshot.services[0]), "yes");
    assert_eq!(readiness_label(&snapshot.services[2]), "not yet");

    let model = WatchModel {
        snapshot,
        ..sample_watch_model()
    };
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert_eq!(
        lines[2], "\u{25b2} 1 of 4 failing: batch (exit 2)",
        "failures outrank starting services"
    );
}

#[test]
fn starting_services_are_named_in_the_banner() {
    let mut model = sample_watch_model();
    let mut db = service_fixture("db", "starting");
    db.readiness_configured = Some(true);
    model.snapshot.services.push(db);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert_eq!(lines[2], "\u{25d0} 1 of 3 starting: db");
    assert!(lines.iter().any(|line| line.contains("START  db")));
}

#[test]
fn overflowing_service_lists_show_how_many_are_hidden() {
    let mut model = sample_watch_model();
    for index in 0..30 {
        model
            .snapshot
            .services
            .push(service_fixture(&format!("svc{index:02}"), "running"));
    }
    model.selected_index = 25;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    assert!(
        lines
            .iter()
            .any(|line| line.contains("(+") && line.contains("more)"))
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("\u{25b8} RUN    svc23")),
        "the selected service stays visible: {lines:#?}"
    );
}

#[test]
fn help_is_a_centered_two_column_overlay_that_fits_80x24() {
    for (width, height) in [(120, 30), (80, 24)] {
        let model = WatchModel {
            show_help: true,
            ..sample_watch_model()
        };
        let frame = render_watch_frame(&model, width, height);
        assert_frame_fits(&frame, width, height);
        let lines = canonical_frame_lines(&frame);
        let top = anchor_line(&lines, "Keybindings");
        let column = lines[top]
            .chars()
            .position(|ch| ch == '\u{250c}')
            .expect("corner");
        let box_width = lines[top]
            .chars()
            .skip(column)
            .take_while(|ch| *ch != '\u{2510}')
            .count()
            + 1;
        assert_eq!(column, (width - box_width) / 2, "horizontally centered");
        let help = lines.join("\n");
        for expected in [
            "Tab         focus Services / Logs",
            "f           find in logs (live)",
            "n N         older / newer match",
            "e E         older / newer error",
            "z           zoom pane (clean copy)",
            "L           open log in $PAGER",
            "R           refresh scheduler now",
            "Ctrl-L      redraw screen",
            "q           detach (job runs on)",
        ] {
            assert!(
                help.contains(expected),
                "{expected} missing at {width}x{height}:\n{help}"
            );
        }
        assert!(!help.contains("more: resize taller"));
        assert!(
            help.contains("restart service"),
            "Slurm jobs support file-based restart:\n{help}"
        );
        assert!(
            lines
                .last()
                .is_some_and(|line| line.starts_with("? close help"))
        );
    }
}

#[test]
fn detail_view_replaces_the_body() {
    let model = WatchModel {
        show_detail: true,
        ..sample_watch_model()
    };
    let frame = canonical_frame_lines(&render_watch_frame(&model, 100, 24)).join("\n");
    assert!(frame.contains("nodelist    node001"));
    assert!(!frame.contains("STATE  SERVICE"));
}

#[test]
fn render_service_detail_surfaces_table_omitted_fields() {
    let snapshot = sample_snapshot();
    let detail = render_service_detail(&snapshot.services[0], &plain_style(), 80, 40).join("\n");
    let visible = strip_ansi_for_snapshot(&detail);
    assert!(visible.contains("[ api ]"));
    assert!(visible.contains("pid         4242"));
    assert!(visible.contains("placement   primary"));
    assert!(visible.contains("nodelist    node001"));
    assert!(visible.contains("restarts    1/3"));
    assert!(visible.contains("Esc/Enter back"));

    let mut combining = snapshot.services[0].clone();
    combining.step_name = Some("e\u{301}-step".into());
    let detail = render_service_detail(&combining, &plain_style(), 80, 40).join("\n");
    assert!(detail.contains("step        e\u{301}-step"));
}

// ---------------------------------------------------------------------------
// Preferences, terminal plumbing, and helpers
// ---------------------------------------------------------------------------

#[test]
fn env_refresh_interval_opt_parses_and_clamps() {
    assert_eq!(env_refresh_interval_opt(None, 100, 60_000), None);
    assert_eq!(env_refresh_interval_opt(Some("nope"), 100, 60_000), None);
    assert_eq!(
        env_refresh_interval_opt(Some("10"), 100, 60_000),
        Some(Duration::from_millis(100))
    );
    assert_eq!(
        env_refresh_interval_opt(Some("999999"), 100, 60_000),
        Some(Duration::from_millis(60_000))
    );
    assert_eq!(
        env_refresh_interval_opt(Some(" 2500 "), 100, 60_000),
        Some(Duration::from_millis(2500))
    );
}

#[test]
fn watch_prefs_resolve_reads_settings_and_defaults_to_adaptive_refresh() {
    use hpc_compose::context::WatchSettings;
    let prefs = WatchPrefs::resolve(&WatchSettings {
        sort: Some("triage".into()),
        wrap: Some(true),
        refresh_ms: Some(250),
        metrics_refresh_ms: Some(2000),
        mouse: Some(true),
    });
    assert_eq!(prefs.sort, ServiceSort::Triage);
    assert!(prefs.wrap);
    assert_eq!(prefs.data_refresh, Some(Duration::from_millis(250)));
    assert_eq!(prefs.metrics_refresh, Duration::from_millis(2000));
    assert!(prefs.mouse);
    assert_eq!(prefs.quit_action, QuitAction::Detach);

    let defaults = WatchPrefs::resolve(&WatchSettings::default());
    assert_eq!(defaults.sort, ServiceSort::Spec);
    assert!(!defaults.wrap);
    assert_eq!(defaults.data_refresh, None);
    assert_eq!(defaults.metrics_refresh, METRICS_REFRESH_INTERVAL);
}

#[test]
fn env_and_terminal_helpers_cover_force_and_fallback_paths() {
    assert!(force_watch_ui_from_value(Some(OsStr::new("1"))));
    assert!(!force_watch_ui_from_value(Some(OsStr::new("0"))));
    assert!(!force_watch_ui_from_value(None));

    assert!(watch_ui_available(true, false, Some("dumb"), false, false));
    assert!(watch_ui_available(
        false,
        false,
        Some("xterm-256color"),
        true,
        true
    ));
    assert!(!watch_ui_available(false, false, Some("dumb"), true, true));
    assert!(!watch_ui_available(false, false, Some("DUMB"), true, true));
    assert!(!watch_ui_available(
        false,
        false,
        Some("xterm-256color"),
        true,
        false
    ));
    assert!(!watch_ui_available(true, true, None, true, true));

    assert_eq!(fallback_terminal_size(Some("101"), Some("33")), (101, 33));
    assert_eq!(
        fallback_terminal_size(Some("bad"), Some("also-bad")),
        (DEFAULT_WIDTH, DEFAULT_HEIGHT)
    );
    assert_eq!(parse_terminal_env_size(Some("72"), DEFAULT_WIDTH), 72);
}

#[test]
fn command_hints_preserve_conditional_shell_quoting_and_exact_bytes() {
    let mut record = sample_snapshot().record;
    record.compose_file = PathBuf::from("/tmp/team dir/demo'spec.yaml");
    record.job_id = "job:17".into();

    assert_eq!(
        command_hint_for_key(WatchKey::DebugHint, &record, None),
        "hpc-compose debug -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17"
    );
    assert_eq!(
        command_hint_for_key(WatchKey::LogsHint, &record, Some("api worker's")),
        "hpc-compose logs -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17 --service 'api worker'\\''s' --lines 200"
    );
    assert_eq!(
        command_hint_for_key(WatchKey::LogsHint, &record, None),
        "hpc-compose logs -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17 --lines 200"
    );
    assert_eq!(
        command_hint_for_key(WatchKey::StatsHint, &record, None),
        "hpc-compose stats -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17"
    );
}

#[test]
fn base64_and_osc52_match_rfc4648_vectors() {
    assert_eq!(base64_encode(b""), "");
    assert_eq!(base64_encode(b"f"), "Zg==");
    assert_eq!(base64_encode(b"fo"), "Zm8=");
    assert_eq!(base64_encode(b"foo"), "Zm9v");
    assert_eq!(base64_encode(b"foob"), "Zm9vYg==");
    assert_eq!(base64_encode(b"fooba"), "Zm9vYmE=");
    assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
    assert_eq!(osc52_sequence("hi"), "\u{1b}]52;c;aGk=\u{7}");
}

#[test]
fn should_hold_on_exit_matches_policy_and_terminal_outcome() {
    let terminal = |state: &str, failed: bool| SchedulerStatus {
        state: state.into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed,
        detail: None,
    };
    let completed = WatchOutcome::Completed(terminal("COMPLETED", false));
    let failed = WatchOutcome::Failed(terminal("FAILED", true));
    let unknown = WatchOutcome::Unknown(terminal("unknown", false));
    let interrupted = WatchOutcome::Interrupted(terminal("RUNNING", false));

    for outcome in [&completed, &failed, &unknown, &interrupted] {
        assert!(!should_hold_on_exit(HoldOnExit::Never, outcome));
    }
    assert!(!should_hold_on_exit(HoldOnExit::Failure, &completed));
    assert!(should_hold_on_exit(HoldOnExit::Failure, &failed));
    assert!(should_hold_on_exit(HoldOnExit::Always, &completed));
    assert!(should_hold_on_exit(HoldOnExit::Always, &failed));
    assert!(!should_hold_on_exit(HoldOnExit::Always, &unknown));
}

#[test]
fn selection_helpers_clamp_filter_and_preserve_names() {
    let snapshot = sample_snapshot();
    assert_eq!(initial_selected_index(&snapshot, None).expect("default"), 0);
    assert_eq!(
        initial_selected_index(&snapshot, Some("worker")).expect("worker"),
        1
    );
    assert!(
        initial_selected_index(&snapshot, Some("missing"))
            .expect_err("missing")
            .to_string()
            .contains("service 'missing' not found in tracked job")
    );
    assert_eq!(filtered_services(&snapshot.services, None).len(), 2);
    assert_eq!(filtered_services(&snapshot.services, Some("work")).len(), 1);
    assert_eq!(
        preserve_selected_index(
            &snapshot.services,
            None,
            ServiceSort::Spec,
            Some("worker"),
            0
        ),
        1
    );
    assert_eq!(apply_watch_key(0, 3, WatchKey::Up), 0);
    assert_eq!(apply_watch_key(2, 3, WatchKey::Down), 2);
    assert_eq!(apply_watch_key(1, 3, WatchKey::Last), 2);
    assert_eq!(apply_watch_key(1, 0, WatchKey::Down), 0);
}

#[test]
fn request_service_restart_writes_named_request() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut record = sample_snapshot().record;
    record.submit_dir = tmpdir.path().to_path_buf();
    assert!(restart_supported(&record));
    let slurm_path = request_service_restart(&record, "api").expect("write slurm request");
    assert!(
        slurm_path.to_string_lossy().contains("/control/restart/"),
        "{}",
        slurm_path.display()
    );
    assert_eq!(
        fs::read_to_string(&slurm_path).expect("read request"),
        "api\n"
    );

    record.backend = SubmissionBackend::Local;
    assert!(restart_supported(&record));
    let local_path = request_service_restart(&record, "api").expect("write local request");
    assert_eq!(
        fs::read_to_string(&local_path).expect("read request"),
        "api\n"
    );
}

#[test]
fn log_severity_and_match_helpers() {
    assert_eq!(log_severity("[ERROR] boom"), Some(LogSeverity::Error));
    assert_eq!(log_severity("level=warn retrying"), Some(LogSeverity::Warn));
    assert_eq!(
        log_severity("thread 'main' panicked"),
        Some(LogSeverity::Error)
    );
    assert_eq!(log_severity("terror is not a level"), None);

    let lines = [
        "api ok".to_string(),
        "\x1b[1mAPI\x1b[0m ready".to_string(),
        "db idle".to_string(),
    ];
    assert_eq!(count_log_matches(&lines, "api"), 2);
    assert_eq!(count_log_matches(&lines, ""), 0);
    let colored = StyleContext::for_test(true, true);
    assert!(highlight_matches("nothing here", "zzz", &colored).is_none());
    assert!(highlight_matches("hello", "hello", &plain_style()).is_none());
    let highlighted = highlight_matches("hello WORLD", "world", &colored).expect("match");
    assert_eq!(strip_ansi_for_snapshot(&highlighted), "hello WORLD");
}

#[test]
fn terminal_cell_helpers_preserve_graphemes_and_ansi_styles() {
    assert_eq!(visible_width("e\u{301}x"), 2);
    assert_eq!(truncate_cell("e\u{301}x", 1), "e\u{301}");
    assert_eq!(truncate_cell("A漢B", 3), "A漢");
    let truncated = fit_line("\x1b[31mabcdef\x1b[39m", 4);
    assert_eq!(visible_width(&truncated), 4);
    assert!(truncated.ends_with(ANSI_RESET_ALL));
    assert_eq!(pad_line("漢字", 3), "漢 ");
    assert_eq!(
        wrap_cells("漢字ab", 4),
        vec!["漢字".to_string(), "ab".to_string()]
    );
    assert_eq!(wrap_cells("e\u{301}fg", 4), vec!["e\u{301}fg".to_string()]);
    assert_eq!(skip_cells("abcdef", 2), "cdef");
    assert_eq!(skip_cells("漢字ab", 2), "字ab");
    assert_eq!(format_compact_duration(45), "45s");
    assert_eq!(format_compact_duration(725), "12m05");
    assert_eq!(format_compact_duration(11_040), "3h04");
}

#[test]
fn frame_renderer_tracks_rows_and_handles_resize() {
    let mut renderer = FrameRenderer::new();
    renderer.render("a\nb\nc", (3, 3)).expect("initial paint");
    assert_eq!(renderer.previous_lines, vec!["a", "b", "c"]);
    renderer.render("a\nb\nc", (3, 3)).expect("identical paint");
    renderer.render("a\nb", (3, 3)).expect("shorter paint");
    assert_eq!(renderer.previous_lines, vec!["a", "b"]);
    renderer.render("x\ny", (2, 2)).expect("resized paint");
    assert_eq!(renderer.last_size, Some((2, 2)));
}

#[test]
fn restore_terminal_best_effort_is_idempotent() {
    restore_terminal_best_effort();
    restore_terminal_best_effort();
}

/// Writes a two-service local job under `root` whose runtime state reports
/// `job_status`, returning its submission record.
fn write_local_watch_job(
    root: &Path,
    job_status: &str,
    supervisor_pid: Option<u32>,
) -> SubmissionRecord {
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\n  worker:\n    image: {}\n    command: /bin/true\nx-slurm:\n  cache_dir: {}\n",
            local_image.display(),
            local_image.display(),
            root.join("cache").display()
        ),
    )
    .expect("compose");
    let runtime_plan =
        crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let record = build_submission_record_with_backend(
        &compose,
        root,
        &root.join("job.local.sh"),
        &runtime_plan,
        "local-watch-ui-123",
        SubmissionBackend::Local,
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
    let terminal = JobState::parse(job_status).is_terminal();
    fs::write(
        &state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": job_status,
            "job_exit_code": terminal.then_some(0),
            "supervisor_pid": supervisor_pid,
            "services": []
        }))
        .expect("state json"),
    )
    .expect("write state");
    record
}

#[test]
fn ctrl_c_during_the_startup_probe_returns_before_the_watch_ui_starts() {
    let running = status("RUNNING", SchedulerSource::Squeue);
    let mut finished = status("COMPLETED", SchedulerSource::Sacct);
    finished.terminal = true;
    let mut crashed = status("FAILED", SchedulerSource::Sacct);
    crashed.terminal = true;
    crashed.failed = true;
    assert_eq!(startup_interrupt_outcome(&running), None);
    {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        // A live job is detached from; a finished one reports its outcome.
        assert_eq!(
            startup_interrupt_outcome(&running),
            Some(WatchOutcome::Interrupted(running.clone()))
        );
        assert_eq!(
            startup_interrupt_outcome(&finished),
            Some(WatchOutcome::Completed(finished.clone()))
        );
        assert_eq!(
            startup_interrupt_outcome(&crashed),
            Some(WatchOutcome::Failed(crashed))
        );
    }

    // End to end: a running local job returns at once instead of entering the
    // event loop. The run happens on its own thread so a regression fails
    // this test instead of hanging it on terminal input.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "RUNNING", Some(std::process::id()));
    let (done_tx, done_rx) = mpsc::channel();
    std::thread::spawn(move || {
        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        let outcome = run_watch_ui(
            &record,
            &missing_scheduler_options(),
            None,
            5,
            HoldOnExit::Always,
            test_prefs(),
        )
        .map_err(|err| format!("{err:#}"));
        let _ = done_tx.send(outcome);
    });
    let outcome = done_rx
        .recv_timeout(Duration::from_secs(30))
        .expect("Ctrl-C before startup must not enter the watch UI")
        .expect("run watch ui");
    assert!(
        matches!(&outcome, WatchOutcome::Interrupted(status) if status.state == "RUNNING"),
        "{outcome:?}"
    );
}

#[test]
fn terminal_guard_and_run_watch_ui_cover_interactive_paths() {
    let guard = TerminalGuard::enter(false).expect("enter terminal guard");
    assert!(guard.panic_restore_armed());
    drop(guard);
    assert!(!TERMINAL_RESTORE_ARMED.load(Ordering::SeqCst));

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "COMPLETED", None);

    // The worker builds snapshots through the prefetched-status path.
    let options = missing_scheduler_options();
    let snapshot =
        build_ps_snapshot_with_status(&record.compose_file, Some(&record.job_id), &options, None)
            .expect("snapshot");
    assert!(snapshot.services.len() >= 2);
    assert!(snapshot.scheduler.terminal);

    let outcome = run_watch_ui(&record, &options, None, 5, HoldOnExit::Never, test_prefs())
        .expect("run watch ui");
    assert!(matches!(outcome, WatchOutcome::Completed(_)));

    // Navigation against a real record and runtime state.
    let second = snapshot.services[1].service_name.clone();
    let run = WatchHarness::new(snapshot).run([normal(WatchKey::Down)]);
    assert!(matches!(run.result.outcome, WatchOutcome::Completed(_)));
    assert_eq!(
        run.result.state.selected_service.as_deref(),
        Some(second.as_str())
    );
}
