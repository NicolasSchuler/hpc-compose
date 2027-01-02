use super::actions::{
    base64_encode, command_hint_for_key, osc52_sequence, request_service_restart, restart_supported,
};
use super::app::{
    exit_log_tail_lines, exit_target_lines, exit_text_lines, run_watch_ui, run_watch_ui_loop,
    startup_interrupt_outcome, switch_config,
};
use super::charts::{
    floor_percent, floor_uptime_percent, render_telemetry_digest, telemetry_nodes_text,
};
use super::display::{FrameRenderer, test_hooks as display_test_hooks};
use super::footer::footer_status;
use super::frame::{render_watch_frame, render_watch_frame_model};
use super::header::{data_state_badge, factual_service_counts, headline_segments, liveness_text};
use super::input::{
    ActiveOverlay, BandMode, BodyView, COPY_MOVED, ConfirmAction, ConfirmKey, CopyKey, InputMode,
    LogViewMode, PaneFocus, PickerKey, SearchKey, TelemetryWindow, WatchEventSource,
    WatchHoldState, WatchInput, WatchKey, apply_watch_key, map_key_event, map_mouse_event,
};
use super::jobs::{
    ListedJob, ListedJobState, WatchObservation, archive_job_ids, discover_job_list, discover_jobs,
    switchable_jobs,
};
use super::liveness::{LivenessBadge, LivenessState, SourceLiveness, short_probe_reason};
use super::logs::{
    ALL_LOGS_ORDER_MARKER, AllLogs, DEFAULT_LOG_RING_CAPACITY, LogRestart, LogRing, LogTail,
    MAX_PENDING_LOG_BYTES, MAX_SEED_BYTES, TailRead, compact_pending, count_log_matches,
    distinct_service_labels, read_log_suffix, seed_log_tail,
};
use super::model::{
    LogViewport, ModelJobListState, ModelLogState, ModelOverlayState, ModelStatusState,
    ModelTelemetryState, WatchFrameModel, WatchModel,
};
use super::overlays::{collector_status_lines, help_entries, segment_lines};
use super::preferences::{
    METRICS_REFRESH_INTERVAL, QuitAction, RefreshCadence, ServiceSort, WatchPrefs,
    env_refresh_interval_opt,
};
use super::sampler::{SamplerFileCursor, SamplerFileRead, SamplerTail, read_sampler_lines};
use super::selection::{
    effective_services, filtered_services, initial_selected_index, preserve_selected_index,
    service_triage_rank,
};
use super::services::newly_ready;
use super::services::{
    NODE_COLUMN_MAX_WIDTH, NODE_COLUMN_MIN_WIDTH, gpu_node_lines, node_column_width,
    readiness_label, render_service_detail, table_columns,
};
use super::session::{
    EXIT_LOG_TAIL_LINES, ExitLogTail, ExitTargets, InputEffect, MOUSE_SCROLL_ROWS, WatchLoopConfig,
    WatchLoopResult, WatchSession, order_services_topologically, should_hold_on_exit,
};
use super::telemetry::requested_resources;
use super::telemetry::{
    FinishedRun, LiveRunStats, LiveSeries, TELEMETRY_RING_CAPACITY, TelemetryTickSample,
    TickDevice, WatchTelemetry, WatchTerminalSummary, aggregate_gpu_nodes, collector_warnings,
    finished_run_from_loaded, finished_run_history, fleet_gpu_util_from_devices,
    format_bytes_compact, live_chart_origin, live_pattern_findings, live_uptime, live_uptime_for,
    load_finished_run, merge_tick_samples, push_telemetry_sample, telemetry_history_interval,
    watch_telemetry_from_stats,
};
#[cfg(unix)]
use super::terminal::clear_interrupt_bit;
#[cfg(unix)]
use super::terminal::exit_request;
#[cfg(unix)]
use super::terminal::exit_status_for_signal;
#[cfg(unix)]
use super::terminal::signal_bit;
#[cfg(unix)]
use super::terminal::signal_from_mask;
use super::terminal::test_hooks::{
    ScriptedPager, set_terminal_size as set_watch_test_terminal_size, take_pager_requests,
    with_scripted_pager,
};
use super::terminal::{
    DEFAULT_HEIGHT, DEFAULT_WIDTH, PagerOutcome, TERMINAL_RESTORE_ARMED, TerminalGuard,
    WatchTerminatedBySignal, fallback_terminal_size, finish_post_entry_result,
    force_watch_ui_from_value, hand_terminal_to_pager, hand_terminal_to_pager_with_signal_check,
    is_post_entry_watch_error, pager_command, parse_terminal_env_size, watch_ui_available,
};
use super::text::{
    ANSI_RESET_ALL, MAX_LOG_LINE_CHARS, ansi_escape_len, fit_line, highlight_matches, pad_line,
    sanitize_log_line, sanitize_plain_text, skip_cells, strip_ansi, truncate_cell, visible_width,
    wrap_cells,
};
use super::widgets::{Glyphs, ellipsize_command, format_compact_duration, memory_usage_text};
use super::worker::{
    DrainedWorker, ProbeEvent, WatchWorker, WatchWorkerMsg, WorkerConfig, WorkerScheduler,
    WorkerSignals, drain_worker_channel, drain_worker_messages, metrics_refresh_due, probe_failure,
    run_watch_worker, stats_may_have_run_sstat,
};
use crate::cli::HoldOnExit;
use crate::insight::files::{JobFilesInventory, LogSeverity, log_severity};
use crate::insight::run_telemetry::{
    CoverageWindow, PhaseInterval, RunTelemetryHeadline, load_run_telemetry, percentile_linear,
};
use crate::insight::service_graph::{ServiceGraph, build_service_graph};
use crate::job::measurements::{
    AllocationEvidence, CollectorCoverageSummary, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    GpuDeviceSampleRow, GpuNodeSummary, StatsOptions, StatsSnapshot, UtilizationSummary,
    metrics_dir_for_record,
};
use crate::job::observations::{
    JobState, PsServiceRow, PsSnapshot, QueueDiagnostics, SchedulerOptions, SchedulerStatus,
    WalltimeProgress, WatchOutcome, build_ps_snapshot_with_status,
};
use crate::job::repository::{
    SchedulerSource, SubmissionBackend, SubmissionRecord, runtime_job_root_for_record,
};
use crate::job::{
    CollectorCoverage, CollectorCoverageScope, CollectorStatus, CpuNodeSample, CpuSnapshot,
    CpuSummary, RequestedWalltime, SamplerSnapshot, SlurmSamplerSnapshot, StepStats,
    SubmissionKind, WatchdogClassification, WatchdogObservation, WatchdogResource,
    WatchdogSnapshot, WatchdogStatus, build_submission_record_with_backend, state_path_for_record,
    write_submission_record,
};
use crate::output::HintContext;
use crate::spec::WatchdogAction;
use crate::term::StyleContext;
use crate::time_util::parse_rfc3339_utc_unix;
use anyhow::Result;
use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind};
use std::borrow::Cow;
use std::cell::RefCell;
use std::ffi::OsStr;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Test display helper wired to terminal and display test hooks
// ---------------------------------------------------------------------------

fn with_watch_test_display<T>(
    size: (usize, usize),
    action: impl FnOnce() -> T,
) -> (T, Vec<String>) {
    struct ResetDisplay;
    impl Drop for ResetDisplay {
        fn drop(&mut self) {
            set_watch_test_terminal_size(None);
            display_test_hooks::clear_capture();
        }
    }

    display_test_hooks::begin_capture();
    set_watch_test_terminal_size(Some(size));
    let _reset = ResetDisplay;
    let result = action();
    let frames = display_test_hooks::take_capture();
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
                .unwrap_or(WatchInput::Normal(WatchKey::Interrupt)),
        ))
    }

    fn poll_interrupt(&mut self, _timeout: Duration) -> Result<bool> {
        if matches!(
            self.events.front(),
            Some(WatchInput::Normal(WatchKey::Interrupt))
        ) {
            self.events.pop_front();
            return Ok(true);
        }
        std::thread::sleep(Duration::from_millis(5));
        Ok(false)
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
        scancel_bin: "/definitely/missing-scancel".into(),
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
        phase_strip: None,
        job_started_at_unix: None,
    }
}

fn sample_watch_model() -> WatchModel {
    let snapshot = sample_snapshot();
    let hint_context = HintContext::from_record(&snapshot.record);
    WatchModel {
        snapshot,
        selected_index: 0,
        walltime_progress: None,
        hold_state: None,
        readonly: false,
        archive_mode: false,
        replay_badge: None,
        hint_context,
        filter: None,
        sort_mode: ServiceSort::Spec,
        mouse_enabled: false,
        quit_action: QuitAction::Detach,
        now: 1_000,
        style: plain_style(),
        service_graph: None,
        logs: ModelLogState {
            lines: Vec::new(),
            partials: Vec::new(),
            prefix_cells: 0,
            follow: true,
            scroll: 0,
            anchor: None,
            view_mode: LogViewMode::Selected,
            query: None,
            wrap: false,
            unseen_while_paused: 0,
            cursor: None,
            copy: None,
        },
        telemetry: ModelTelemetryState {
            current: None,
            history: Vec::new(),
            recent: Vec::new(),
            window: TelemetryWindow::WholeRun,
            max_node_gap_s: 0,
            finished: None,
            live_findings: Vec::new(),
            gpu_requested: None,
            requested_resources: Vec::new(),
            live_run_stats: None,
        },
        overlays: ModelOverlayState {
            body_view: BodyView::Panes,
            active_overlay: ActiveOverlay::None,
            help_open: false,
            band_mode: BandMode::Auto,
            input_mode: InputMode::Normal,
            pending_confirm_service: None,
            search_buffer: String::new(),
            focus: PaneFocus::Services,
            zoomed: false,
            files: None,
            scroll: 0,
        },
        jobs: ModelJobListState {
            jobs: Vec::new(),
            total: 0,
            picker_index: 0,
        },
        status: ModelStatusState {
            notice: None,
            error_banner: None,
            state_age_seconds: None,
            liveness: Some(LivenessBadge {
                label: "squeue",
                state: LivenessState::Ok { age_seconds: 2 },
                data_age_seconds: Some(2),
            }),
            newly_ready: Vec::new(),
        },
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
    options: SchedulerOptions,
    size: (usize, usize),
    service_graph: Option<ServiceGraph>,
    jobs: Vec<ListedJob>,
}

impl WatchHarness {
    fn new(snapshot: PsSnapshot) -> Self {
        Self {
            snapshot,
            initial_service: None,
            lines: 200,
            hold_on_exit: HoldOnExit::Always,
            prefs: test_prefs(),
            options: missing_scheduler_options(),
            size: (120, 30),
            service_graph: None,
            jobs: Vec::new(),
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
        let options = self.options.clone();
        let mut events = ScriptedEvents::new(keys);
        let initial_service = self.initial_service.clone();
        with_watch_test_display(self.size, || {
            run_watch_ui_loop(
                &record,
                &options,
                WatchLoopConfig {
                    initial: WatchObservation::live(self.snapshot),
                    initial_service: initial_service.as_deref(),
                    lines: self.lines,
                    hold_on_exit: self.hold_on_exit,
                    prefs: self.prefs,
                    style: plain_style(),
                    service_graph: self.service_graph,
                    jobs: self.jobs,
                    jobs_total: 0,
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
            initial: WatchObservation::live(snapshot),
            initial_service: None,
            lines: 200,
            hold_on_exit: HoldOnExit::Always,
            prefs: test_prefs(),
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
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

/// The inside of each framed panel on a canonical frame line: `| a | | b |`
/// gives `["a", "b"]` with trailing blanks trimmed. Unframed lines come back
/// whole.
fn panel_cells(line: &str) -> Vec<String> {
    let Some(inner) = line.strip_prefix("| ") else {
        return vec![line.to_string()];
    };
    inner
        .trim_end()
        .trim_end_matches('|')
        .split(" | | ")
        .map(|cell| cell.trim_end().to_string())
        .collect()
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
    // Malformed CSI and C1 ST / embedded-ESC OSC never split UTF-8 or swallow text.
    assert_eq!(sanitize_log_line("a\x1b[31漢字"), "a漢字");
    assert_eq!(sanitize_plain_text("a\x1b[31\nfoo"), "a foo");
    assert_eq!(sanitize_log_line("\x1b[1 mplain"), "plain");
    assert_eq!(sanitize_log_line("\x1b[?1mplain"), "plain");
    assert_eq!(sanitize_log_line("x\x1b]0;title\u{9c}y"), "xy");
    assert_eq!(
        sanitize_log_line("\x1b]0;unterminated\x1b[32mok\x1b[0m"),
        "\x1b[32mok\x1b[0m"
    );
    assert_eq!(strip_ansi("a\x1b[31漢字"), "a漢字");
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
    assert_eq!(long.chars().count(), MAX_LOG_LINE_CHARS + 3);
    assert!(long.ends_with("..."));
    assert!(!long.contains('\u{2026}'));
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
    assert!(read.lines[0].ends_with("..."));
    assert!(!read.lines[0].contains('\u{2026}'));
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
        "... older output not shown: seeded from the last {} KiB of this log",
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
    // Seeded history is grouped per service; a marker says where arrival
    // order starts.
    assert_eq!(
        all.ring.lines(),
        ["[api]    a1", "[worker] w1", ALL_LOGS_ORDER_MARKER]
    );
    assert_eq!(all.prefix_cells(), 9);
    assert!(all.tracks(&snapshot.services));

    append_log(&worker, "w2\n");
    all.poll(&style);
    append_log(&api, "a2\napi progress 5%");
    let update = all.poll(&style);
    assert_eq!(
        all.ring.lines(),
        [
            "[api]    a1",
            "[worker] w1",
            ALL_LOGS_ORDER_MARKER,
            "[worker] w2",
            "[api]    a2"
        ]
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
    session.logs.viewport = LogViewport {
        visible_rows: 5,
        total_rows: 10,
        text_width: 80,
        ..LogViewport::default()
    };
    session.logs.follow = false;
    session.logs.scroll = 2;

    append_log(&log, "line 010\nline 011\nline 012\n");
    assert!(session.tail_logs());
    assert_eq!(session.logs.unseen_while_paused, 3);
    assert_eq!(session.logs.scroll, 5, "scroll grows with appended rows");

    // A live partial line takes one row; rewriting it keeps the anchor.
    append_log(&log, "progress 10%");
    assert!(session.tail_logs());
    assert_eq!(session.logs.scroll, 6);
    append_log(&log, "\rprogress 20%");
    assert!(session.tail_logs());
    assert_eq!(session.logs.scroll, 6);
    assert_eq!(session.logs.unseen_while_paused, 3);

    let badge = session.badge(Instant::now());
    let frame = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    let lines = canonical_frame_lines(&frame.text);
    let title = &lines[anchor_line(&lines, "Logs · api")];
    assert!(title.contains("PAUSED  +3 new"), "{title}");

    // Resuming follow clears the counter.
    session.handle_key(WatchKey::TogglePause);
    assert!(session.logs.follow);
    assert_eq!(session.logs.unseen_while_paused, 0);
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
        Some(normal(WatchKey::Interrupt))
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
        (KeyCode::Char('d'), WatchKey::CopyDebug),
        (KeyCode::Char('L'), WatchKey::OpenPager),
        (KeyCode::Char('f'), WatchKey::LogSearch),
        (KeyCode::Char('/'), WatchKey::Search),
        (KeyCode::Char('n'), WatchKey::MatchOlder),
        (KeyCode::Char('N'), WatchKey::MatchNewer),
        (KeyCode::Char('e'), WatchKey::ErrorOlder),
        (KeyCode::Char('E'), WatchKey::ErrorNewer),
        (KeyCode::Char('r'), WatchKey::Restart),
        (KeyCode::Char('z'), WatchKey::Zoom),
        (KeyCode::Char('m'), WatchKey::ToggleMouse),
        (KeyCode::Char('?'), WatchKey::Help),
        (KeyCode::Char('t'), WatchKey::CycleTelemetryWindow),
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
            key(KeyCode::Char('b'), KeyModifiers::NONE),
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
    // 120x30: 3 header rows, 2 footer rows, 2 frame rows -> 23 log rows.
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
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("\u{256d}\u{2500} [Logs · api]"))
    );
    assert!(!run.last_frame_text().contains("STATE  SERVICE"));
    // No severity rail in the zoomed log so copied text is clean.
    assert!(
        lines
            .iter()
            .any(|line| panel_cells(line) == ["ERROR: boom"])
    );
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
    assert!(!run.result.state.help_open);
    assert!(run.result.state.body_view == BodyView::ServiceDetail);

    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
        normal(WatchKey::Escape),
        normal(WatchKey::Escape),
    ]);
    assert!(!run.result.state.help_open);
    assert!(run.result.state.body_view != BodyView::ServiceDetail);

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
fn d_copies_the_debug_command_only_after_a_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::CopyDebug)]);
    assert_eq!(run.result.command_hint, None);
    assert_eq!(run.result.state.notice.as_deref(), Some(COPY_MOVED));

    let mut failed = snapshot;
    failed.scheduler.state = "FAILED".into();
    failed.scheduler.terminal = true;
    failed.scheduler.failed = true;
    let expected = command_hint_for_key(CopyKey::Debug, &failed.record, None);
    let mut harness = WatchHarness::new(failed);
    harness.hold_on_exit = HoldOnExit::Failure;
    let run = harness.run([normal(WatchKey::CopyDebug)]);
    assert_eq!(run.result.command_hint.as_deref(), Some(expected.as_str()));
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("sent debug command to clipboard (OSC 52)")
    );
}

/// Keys people learned before keep telling them where the action went, and
/// never do something else.
#[test]
fn retired_keys_name_their_replacement() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    for (code, replacement) in [
        ('l', "y"),
        ('s', "y"),
        ('x', "y"),
        ('X', "y"),
        ('p', "Space"),
        ('R', "Ctrl-L"),
    ] {
        let input = map_key_event(
            key(KeyCode::Char(code), KeyModifiers::NONE),
            InputMode::Normal,
        )
        .expect("a mapped key");
        let run = WatchHarness::new(snapshot.clone()).run([input]);
        assert_eq!(run.result.command_hint, None, "{code}");
        assert!(
            run.result
                .state
                .notice
                .as_deref()
                .is_some_and(|notice| notice.ends_with(replacement)),
            "{code}: {:?}",
            run.result.state.notice
        );
    }
}

#[test]
fn footer_says_what_quit_does() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    // Wide terminals explain that detaching leaves the job running.
    let mut harness = WatchHarness::new(snapshot.clone());
    harness.size = (160, 30);
    let run = harness.run([]);
    let footer = run.last_frame().last().cloned().unwrap_or_default();
    assert!(
        footer.ends_with("? help  q detach (job keeps running)"),
        "{footer}"
    );
    assert!(footer.starts_with("NAV "), "{footer}");
    assert!(
        footer.contains("VIEW D dag  F files  v quality  L pager"),
        "{footer}"
    );
    // Narrower ones keep every keycap and give up the group labels and the
    // explanation first.
    let run = WatchHarness::new(snapshot.clone()).run([]);
    let footer = run.last_frame().last().cloned().unwrap_or_default();
    assert!(footer.contains("v quality"), "{footer}");
    assert!(footer.contains("r restart  c stop"), "{footer}");
    assert!(footer.ends_with("? help  q detach"), "{footer}");

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.quit_action = QuitAction::StopJob;
    let run = harness.run([]);
    let footer = run.last_frame().last().cloned().unwrap_or_default();
    assert!(footer.ends_with("? help  q stop & quit"), "{footer}");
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

    let run = WatchHarness::new(snapshot).run([normal(WatchKey::Redraw)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("refreshing job state")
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
        lines[2].starts_with("\u{2717} FAILED · worker exit 1 "),
        "{lines:#?}"
    );
    // Only the log explains an ordinary exit code, so the advice leads there.
    assert!(
        lines[3].starts_with("Next   read the failing log: e "),
        "{lines:#?}"
    );
    let footer = lines.last().cloned().unwrap_or_default();
    // A failed job offers the debug command first; quitting just exits
    // because the job already ended.
    assert!(footer.contains("d copy debug  L log"), "{footer}");
    assert!(!footer.contains("ACT "), "{footer}");
    assert!(footer.ends_with("? help  q exit"), "{footer}");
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
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    // Pressing `r` enters confirmation mode; only `y` writes the restart file.
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("restart requested: api (job 12345)")
    );
    let restart_dir = runtime_job_root_for_record(&record)
        .join("control")
        .join("restart");
    assert_eq!(fs::read_dir(&restart_dir).expect("restart dir").count(), 1);

    // Local `dev` jobs that pre-created `dev-control/` keep using `dev-control/restart`.
    let dev_control_dir = runtime_job_root_for_record(&record).join("dev-control");
    fs::create_dir_all(&dev_control_dir).expect("dev-control");
    let run_dev = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(
        run_dev.result.state.notice.as_deref(),
        Some("restart requested: api (job 12345)")
    );
    assert_eq!(
        fs::read_dir(dev_control_dir.join("restart"))
            .expect("dev-control restart dir")
            .count(),
        1
    );

    // Live Slurm jobs write restart requests under `<job-root>/control/restart`.
    let slurm_tmp = tempfile::tempdir().expect("slurm tmpdir");
    let mut slurm = local_snapshot(slurm_tmp.path());
    slurm.record.backend = SubmissionBackend::Slurm;
    let slurm_record = slurm.record.clone();
    let run_slurm = WatchHarness::new(slurm).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(
        run_slurm.result.state.notice.as_deref(),
        Some("restart requested: api (job 12345)")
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
            by_phase: false,
            window: None,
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
fn liveness_text_renders_with_unicode_and_ascii_glyphs() {
    let render = |state: LivenessState, style: StyleContext| {
        liveness_text(
            &LivenessBadge {
                label: "squeue",
                state,
                data_age_seconds: None,
            },
            &Glyphs::for_style(&style),
        )
    };
    let unicode = plain_style();
    let ascii = StyleContext::plain();
    let failed = || LivenessState::Failed {
        reason: "timeout".into(),
    };
    assert_eq!(
        render(LivenessState::Ok { age_seconds: 2 }, unicode),
        "squeue \u{2713} 2s"
    );
    assert_eq!(
        render(LivenessState::Busy { seconds: 8 }, unicode),
        "squeue \u{2026} 8s"
    );
    assert_eq!(render(failed(), unicode), "squeue \u{2717} timeout");
    assert_eq!(
        render(LivenessState::Ok { age_seconds: 2 }, ascii),
        "squeue ok 2s"
    );
    assert_eq!(
        render(LivenessState::Busy { seconds: 8 }, ascii),
        "squeue .. 8s"
    );
    assert_eq!(render(failed(), ascii), "squeue x timeout");
}

#[test]
fn data_state_badge_distinguishes_live_delayed_final_and_archive() {
    let badge = |model: &WatchModel| {
        data_state_badge(
            &WatchFrameModel::from(model),
            &Glyphs::for_style(&model.style),
        )
    };
    let with_state = |state: LivenessState, age: Option<u64>| {
        let mut model = sample_watch_model();
        model.status.liveness = Some(LivenessBadge {
            label: "squeue",
            state,
            data_age_seconds: age,
        });
        model
    };

    let live = sample_watch_model();
    assert_eq!(badge(&live), "\u{25cf} LIVE \u{00b7} updated 2s ago");
    // A probe in flight stays LIVE while the last good refresh is recent...
    assert_eq!(
        badge(&with_state(LivenessState::Busy { seconds: 8 }, Some(10))),
        "\u{25cf} LIVE \u{00b7} updated 10s ago"
    );
    // ...and turns DELAYED (hollow) once it is old.
    assert_eq!(
        badge(&with_state(LivenessState::Busy { seconds: 95 }, Some(120))),
        "\u{25cb} DELAYED \u{00b7} 2m00"
    );
    assert_eq!(
        badge(&with_state(
            LivenessState::Failed {
                reason: "timeout".into()
            },
            Some(30)
        )),
        "\u{25cb} DELAYED \u{00b7} 30s \u{00b7} squeue \u{2717} timeout"
    );
    assert_eq!(
        badge(&with_state(LivenessState::Waiting, None)),
        "\u{25cb} DELAYED \u{00b7} waiting for squeue"
    );

    let mut stale_metrics = sample_watch_model();
    stale_metrics.telemetry.current = Some(WatchTelemetry {
        sample_age_seconds: Some(75),
        ..WatchTelemetry::default()
    });
    assert_eq!(
        badge(&stale_metrics),
        "\u{25cb} DELAYED \u{00b7} metrics 1m15"
    );

    let mut finished = sample_watch_model();
    finished.snapshot = completed(finished.snapshot);
    assert_eq!(badge(&finished), "\u{25a0} FINAL \u{00b7} completed");
    finished.snapshot.scheduler.failed = true;
    assert_eq!(badge(&finished), "\u{25a0} FINAL \u{00b7} failed");

    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    assert_eq!(badge(&archive), "\u{25b6} ARCHIVE \u{00b7} offline replay");

    let mut ascii = sample_watch_model();
    ascii.style = StyleContext::plain();
    assert_eq!(badge(&ascii), "* LIVE - updated 2s ago");

    // Colors: green live, yellow delayed, dim final, cyan archive.
    let colored = |mut model: WatchModel| {
        model.style = StyleContext::for_test(true, true);
        badge(&model)
    };
    assert!(colored(sample_watch_model()).contains("\x1b[32m"));
    assert!(colored(with_state(LivenessState::Waiting, None)).contains("\x1b[33m"));
    assert!(colored(finished).contains("\x1b[2m"));
    assert!(colored(archive).contains("\x1b[36m"));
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
            ..DrainedWorker::default()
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
    let frame = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    let lines = canonical_frame_lines(&frame.text);
    assert!(
        lines[28].contains(
            "status refresh failed: state.json is unreadable · showing state from 0s ago · Ctrl-L retry"
        ),
        "{lines:#?}"
    );
    assert!(lines[0].ends_with("state \u{2717} unavailable"));

    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(snapshot))),
            ..DrainedWorker::default()
        },
        now,
    );
    assert_eq!(session.notices.status_error, None);
    assert!(matches!(session.badge(now).state, LivenessState::Ok { .. }));

    let telemetry = WatchTelemetry {
        cpu_util_pct: Some(50.0),
        ..WatchTelemetry::default()
    };
    let drained = || DrainedWorker {
        telemetry: Some(Some(Box::new(telemetry.clone()))),
        ..DrainedWorker::default()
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
        phases: None,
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

    let telemetry = watch_telemetry_from_stats(&snapshot, 0, false).expect("telemetry");
    assert_eq!(telemetry.cpu_util_pct, Some(42.7));
    assert_eq!(telemetry.max_rss_bytes, Some(1_610_612_736));
    assert_eq!(
        telemetry.warnings,
        vec!["watchdog: low GPU compute with resident VRAM"]
    );

    assert_eq!(
        watch_telemetry_from_stats(&stats_snapshot_with_cpu(None, false), 0, false),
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
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: Some("fanout failed".into()),
        }),
    }];
    let telemetry = watch_telemetry_from_stats(&snapshot, 0, false).expect("telemetry");
    assert!(
        telemetry.warnings[0].starts_with("TELEMETRY DEGRADED: GPU covers batch node only (1/4)"),
        "{:?}",
        telemetry.warnings
    );
}

#[test]
fn slurm_memory_and_byte_formatting() {
    use crate::memory::parse_memory_bytes;

    assert_eq!(parse_memory_bytes("1452K"), Some(1452 * 1024));
    assert_eq!(parse_memory_bytes("2.5G"), Some(2_684_354_560));
    assert_eq!(parse_memory_bytes("512"), Some(512));
    assert_eq!(parse_memory_bytes("4KiB"), Some(4 * 1024));
    assert_eq!(parse_memory_bytes("2GiB"), Some(2 * 1024 * 1024 * 1024));
    assert_eq!(parse_memory_bytes("1P"), Some(1024_u64.pow(5)));
    assert_eq!(parse_memory_bytes(""), None);
    assert_eq!(parse_memory_bytes("n/a"), None);
    assert_eq!(format_bytes_compact(41 * 1024 * 1024 * 1024), "41G");
    assert_eq!(format_bytes_compact(1_610_612_736), "1.5G");
    assert_eq!(format_bytes_compact(512), "512B");

    // End-to-end check: `watch_telemetry_from_stats` uses shared `parse_memory_bytes`,
    // handling `KiB`, `GiB`, and `P` suffixes cleanly.
    let mut snapshot = stats_snapshot_with_cpu(None, false);
    snapshot.steps = vec![
        step_with_max_rss("4096KiB"),
        step_with_max_rss("2GiB"),
        step_with_max_rss("1P"),
    ];
    let telemetry = watch_telemetry_from_stats(&snapshot, 0, false).expect("telemetry");
    assert_eq!(telemetry.max_rss_bytes, Some(1024_u64.pow(5)));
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
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        cpu_util_pct: Some(42.7),
        max_rss_bytes: Some(41 * 1024 * 1024 * 1024),
        sample_age_seconds: Some(5),
        warnings: vec!["watchdog: idle GPUs".into()],
        ..WatchTelemetry::default()
    });
    model.walltime_progress = Some(WalltimeProgress {
        original: "00:10:00".into(),
        elapsed_seconds: 300,
        total_seconds: 600,
        remaining_seconds: 300,
    });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert_eq!(
        lines[1],
        "WALL ▄▄▄▄░░░░ 50% · 5m left | GPU 6/6 ▄▄▄▄▄░░░ 60% · 4/117 GiB | 400/1500W | CPU 43% | RSS 41G"
    );
    assert!(
        lines[2].contains("watchdog: idle GPUs") && lines[2].contains("v quality"),
        "warnings must live in dedicated attention row: {}",
        lines[2]
    );
    // Selected service `api` is on `node001` (not matching `node01`/`node02`),
    // so the panel falls back to an allocation-wide section titled "Allocation GPUs"
    // separated from the selected service details by a blank line.
    let gpu_title = anchor_line(&lines, "Allocation GPUs");
    assert!(
        panel_cells(&lines[gpu_title - 1])[0].trim().is_empty(),
        "expected blank separator before Allocation GPUs: {lines:#?}"
    );
    assert_eq!(
        panel_cells(&lines[gpu_title + 1])[0],
        "node01   2× ▄▄▄▄▄▄▄▄░░ 80%  · 1/39 GiB · 100 W",
        "{lines:#?}"
    );
    assert_eq!(
        panel_cells(&lines[gpu_title + 2])[0],
        "node02   4× ▄▄▄▄▄░░░░░ 50%  · 3/78 GiB · 300 W"
    );
    // Before the first history sample, the telemetry panel plots the
    // current reading instead of an empty, all-gap chart.
    let gpu_row = anchor_line(&lines, "GPU %  ");
    assert!(
        panel_cells(&lines[gpu_row])[0].starts_with("GPU %  ▄▄▄▄▄▄░░░░ 60% · 60% · 60%"),
        "{}",
        lines[gpu_row]
    );
}

// ---------------------------------------------------------------------------
// Frames
// ---------------------------------------------------------------------------

#[test]
fn wide_frame_uses_the_split_mission_control_layout() {
    let frame = render_watch_frame(&sample_watch_model(), 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    assert!(
        lines[0].starts_with("hpc-compose | tmp/compose.yaml | job 12345 | [RUNNING]"),
        "{}",
        lines[0]
    );
    assert!(
        lines[0].ends_with(" \u{25cf} LIVE \u{00b7} updated 2s ago"),
        "{}",
        lines[0]
    );
    assert_eq!(lines[1], "WALL 00:10:00");
    // The status row ends with the stage the job is in.
    assert!(
        lines[2].starts_with("\u{2713} 1 ready · 1 running  "),
        "{}",
        lines[2]
    );
    assert!(
        lines[2].ends_with("\u{25b8} \u{25cf} run \u{25b8} · stop"),
        "{}",
        lines[2]
    );
    // Framed panels start right below the header: no hairline in between.
    assert!(
        lines[3].starts_with("\u{256d}\u{2500} [Services] (2) \u{2500}"),
        "{}",
        lines[3]
    );
    assert!(
        lines[3].contains("\u{256e} \u{256d}\u{2500} Logs · api  FOLLOW \u{2500}"),
        "{}",
        lines[3]
    );
    assert_eq!(
        panel_cells(&lines[4]),
        [
            "   STATE  SERVICE READY   NODE    UP    RST   EXT",
            "no log lines yet"
        ]
    );
    assert_eq!(
        panel_cells(&lines[5])[0],
        "\u{25b8}1 READY  api     probe \u{2713} node001 -     1/3   -"
    );
    assert_eq!(
        panel_cells(&lines[6])[0],
        " 2 RUN    worker  -       -       -     -     -"
    );
    let detail = anchor_line(&lines, "\u{2500} api \u{2500}");
    let detail_line = |offset: usize| panel_cells(&lines[detail + offset])[0].clone();
    // Only what the table above does not say.
    assert_eq!(detail_line(1), "policy restart_on_failure");
    assert_eq!(detail_line(2), "pid    4242");
    assert_eq!(detail_line(3), "");
    assert!(lines[27].starts_with("\u{2570}\u{2500}"), "{}", lines[27]);
    assert_eq!(lines[28], "\u{2500}".repeat(120));
    assert_eq!(
        lines[29],
        format!(
            "{:<104}? help  q detach",
            "NAV ↑↓ svc  Tab pane | VIEW D dag  F files  v quality  L pager | COPY y\u{2026} cmds | ACT r restart  c stop"
        )
    );
}

#[test]
fn standard_terminal_frame_stacks_services_above_logs() {
    let mut model = sample_watch_model();
    model.logs.lines = (0..40).map(|index| format!("log {index}")).collect();
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    let lines = canonical_frame_lines(&frame);
    assert!(
        lines[3].starts_with("\u{256d}\u{2500} [Services] (2) \u{2500}"),
        "{}",
        lines[3]
    );
    assert_eq!(
        panel_cells(&lines[4])[0],
        "   STATE  SERVICE READY   NODE    UP    RST   EXT"
    );
    assert!(panel_cells(&lines[5])[0].starts_with("\u{25b8}1 READY  api"));
    assert!(panel_cells(&lines[6])[0].starts_with(" 2 RUN    worker"));
    assert!(lines[7].starts_with("\u{2570}\u{2500}"), "{}", lines[7]);
    assert!(
        lines[8]
            .starts_with("\u{256d}\u{2500} Logs · api  FOLLOW  lines 29\u{2013}40 of 40 \u{2500}"),
        "{}",
        lines[8]
    );
    assert_eq!(panel_cells(&lines[20])[0], "  log 39");
    assert!(lines[21].starts_with("\u{2570}\u{2500}"), "{}", lines[21]);
    assert!(
        !lines[4..].iter().any(|line| line.contains(" | | ")),
        "no split pane below the header"
    );
}

#[test]
fn frames_are_padded_to_the_terminal_at_every_size() {
    let mut model = sample_watch_model();
    model.logs.lines = (0..60)
        .map(|index| {
            format!(
                "\x1b[3{}mline {index} {}\x1b[0m",
                index % 7,
                "x".repeat(index * 3)
            )
        })
        .collect();
    model.logs.partials = vec!["progress 40%".into()];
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
            let mut model = model.clone();
            model.overlays.help_open = help;
            model.overlays.body_view = if detail {
                BodyView::ServiceDetail
            } else {
                BodyView::Panes
            };
            model.overlays.zoomed = zoomed;
            model.logs.wrap = wrap;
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
    // The hint names what `q` does in this session.
    assert!(frame.contains("q detach | resize"), "{frame}");
    assert!(render_watch_frame(&model, 20, 6).contains("terminal too small"));
    assert!(!render_watch_frame(&model, 20, 7).contains("terminal too small"));
    let one_row = render_watch_frame(&model, 40, 1);
    assert_eq!(one_row.split('\n').count(), 1);
}

#[test]
fn long_log_lines_are_cut_with_a_marker_and_rows_carry_a_severity_rail() {
    let mut model = sample_watch_model();
    model.logs.lines = vec![
        format!("ERROR {}", "e".repeat(200)),
        "warning: disk".into(),
        "fine".into(),
    ];
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let error = anchor_line(&lines, "E ERROR");
    let log_cell = |line: &str| panel_cells(line)[1].clone();
    assert!(
        log_cell(&lines[error]).ends_with("\u{203a}"),
        "{}",
        lines[error]
    );
    assert_eq!(log_cell(&lines[error + 1]), "W warning: disk");
    assert_eq!(log_cell(&lines[error + 2]), "  fine");
}

#[test]
fn colored_frames_highlight_the_selection_and_reset_log_colors() {
    let mut model = WatchModel {
        style: StyleContext::for_test(true, true),
        ..sample_watch_model()
    };
    model.logs.lines = vec!["\x1b[31mred".into()];
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame
        .split('\n')
        .find(|line| line.contains("\u{25b8}1"))
        .expect("selected row");
    assert!(row.contains("\x1b[7m"), "selected row is reverse video");
    let log_row = frame
        .split('\n')
        .find(|line| line.contains("red"))
        .expect("log row");
    assert!(log_row.contains(ANSI_RESET_ALL), "log color never bleeds");
    // The focused pane title is bracketed; cyan only reinforces it.
    assert!(strip_ansi(&frame).contains("[Services]"));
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
    assert!(
        lines[2].starts_with("\u{2026} Queued behind higher-priority jobs  "),
        "{}",
        lines[2]
    );
    let row = anchor_line(&lines, "1 QUEUED api");
    assert!(
        panel_cells(&lines[row])[0].starts_with("\u{25b8}1 QUEUED api"),
        "{}",
        lines[row]
    );
    let frame = lines.join("\n");
    assert!(frame.contains("Logs appear here when the job starts."));
    assert!(frame.contains("z Z"), "{frame}");
    // The request joins the text, whole, and the lynx gives way to it.
    model.telemetry.requested_resources =
        ["2 nodes", "4 GPUs per node", "64G memory", "partition gpu"]
            .map(String::from)
            .to_vec();
    for (width, height, lynx) in [(80, 24, true), (120, 30, true), (80, 18, false)] {
        let shown = render_watch_frame(&model, width, height);
        for part in ["Requested 2 nodes", "partition gpu"] {
            assert_eq!(shown.matches(part).count(), 1, "{part}: {shown}");
        }
        assert_eq!(shown.contains("z Z"), lynx, "{shown}");
        // Nothing runs yet, so nothing can keep running.
        assert!(!shown.contains("keeps running"), "{shown}");
    }
    // Each fact once: the reason, and the time waited so far.
    for fact in ["higher-priority jobs", "00:02:05"] {
        assert_eq!(frame.matches(fact).count(), 1, "{fact}: {frame}");
    }
}

#[test]
fn requested_resources_read_the_tracked_spec_in_plain_words() {
    let mut record = sample_snapshot().record;
    let mut request = |yaml: &str| {
        record.config_snapshot_yaml = Some(yaml.to_string());
        requested_resources(&record).join(" - ")
    };
    assert_eq!(
        request(
            "slurm: {nodes: 2, gpus_per_node: 4, ntasks: 8, cpus_per_task: 6, mem: 64G, partition: gpu, time: '01:00:00'}\nservices: {}\n"
        ),
        "2 nodes - 4 GPUs per node - 8 tasks - 6 CPUs per task - 64G memory - partition gpu"
    );
    assert_eq!(
        request("slurm: {gpus: 1, cpus_per_task: 8}\nservices: {}\n"),
        "1 GPU - 8 CPUs"
    );
    // Nothing requested, or nothing readable: the line is left out.
    assert_eq!(request("slurm: {time: '01:00:00'}\nservices: {}\n"), "");
    assert_eq!(request("not: [valid"), "");
}

#[test]
fn a_service_that_becomes_ready_lights_up_only_with_colour() {
    let mut model = sample_watch_model();
    let after = model.snapshot.services.clone();
    let mut before = after.clone();
    before[0].healthy = Some(false);
    let name = after[0].service_name.clone();
    let mut ready = after.clone();
    ready[0].healthy = Some(true);
    assert_eq!(newly_ready(&before, &ready), std::slice::from_ref(&name));
    // Already ready, or never seen before: no news.
    assert!(newly_ready(&ready, &ready).is_empty());
    assert!(newly_ready(&[], &ready).is_empty());

    model.snapshot.services = ready;
    model.selected_index = 1;
    let row = |model: &WatchModel| {
        render_watch_frame(model, 120, 30)
            .lines()
            .find(|line| {
                strip_ansi(line).contains(&format!("1 READY {name}"))
                    || strip_ansi(line).contains(&format!(" {name} "))
            })
            .expect("service row")
            .to_string()
    };
    model.style = StyleContext::for_test(true, true);
    let calm = row(&model);
    model.status.newly_ready = vec![name.clone()];
    let lit = row(&model);
    assert!(
        !calm.contains("\u{1b}[7m") && lit.contains("\u{1b}[7m"),
        "{lit:?}"
    );
    assert_eq!(
        strip_ansi(&calm),
        strip_ansi(&lit),
        "only the colour changes"
    );
    model.style = plain_style();
    let plain = row(&model);
    model.status.newly_ready.clear();
    assert_eq!(plain, row(&model), "nothing changes without colour");
}

#[test]
fn running_job_header_counts_from_the_job_start_and_never_from_submission() {
    // Submitted at 400 and started at 1 000 after ten minutes in the queue.
    // Without a requested walltime the header cannot borrow the gauge's
    // elapsed time, so it has to resolve the start itself.
    let mut model = sample_watch_model();
    model.snapshot.record.requested_walltime = None;
    model.snapshot.record.submitted_at = 400;
    model.snapshot.job_started_at_unix = Some(1_000);
    model.now = 1_125;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("[RUNNING 00:02:05]"), "{}", lines[0]);

    // A running job whose start is not known shows no elapsed time instead
    // of the 00:12:05 since submission, which includes the queue time.
    model.snapshot.job_started_at_unix = None;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("| [RUNNING] "), "{}", lines[0]);
    assert!(!lines[0].contains("00:12:05"), "{}", lines[0]);

    // The same holds once the scheduler reports the allocation finishing.
    model.snapshot.scheduler = status("COMPLETING", SchedulerSource::Squeue);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("| [COMPLETING] "), "{}", lines[0]);
    model.snapshot.job_started_at_unix = Some(1_000);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(lines[0].contains("[COMPLETING 00:02:05]"), "{}", lines[0]);
}

#[test]
fn job_that_has_not_started_shows_the_time_since_submission() {
    for state in ["PENDING", "CONFIGURING", "WAITING_FOR_SCHEDULER"] {
        let mut model = sample_watch_model();
        model.snapshot.scheduler = status(state, SchedulerSource::Squeue);
        model.snapshot.record.submitted_at = 1_000;
        model.now = 1_125;
        let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
        assert!(
            lines[0].contains(&format!("[{state} 00:02:05]")),
            "{}",
            lines[0]
        );
    }
}

#[test]
fn watch_loop_counts_the_gauge_and_the_header_from_the_snapshot_job_start() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let now = crate::time_util::unix_timestamp_now();

    // Submitted an hour ago and started two minutes ago. The scheduler
    // reports no start time, so only the snapshot's resolved start (here the
    // supervisor's) can feed the ten-minute walltime gauge.
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.submitted_at = now - 3_600;
    snapshot.job_started_at_unix = Some(now - 125);
    let run = WatchHarness::new(snapshot.clone()).run([]);
    let lines = run.last_frame();
    assert!(lines[0].contains("[RUNNING 00:02:0"), "{}", lines[0]);
    assert!(
        lines[1].starts_with("WALL ") && lines[1].contains("% \u{00b7} 7m 5"),
        "{}",
        lines[1]
    );

    // Without any known start there is no gauge and no elapsed time: the
    // hour since submission is never shown as run time.
    snapshot.job_started_at_unix = None;
    let run = WatchHarness::new(snapshot).run([]);
    let lines = run.last_frame();
    assert!(lines[0].contains("| [RUNNING] "), "{}", lines[0]);
    assert_eq!(lines[1], "WALL 00:10:00");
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
    assert!(
        lines[2].starts_with("\u{2717} OUT_OF_MEMORY · api exit 137  "),
        "{}",
        lines[2]
    );
    assert_eq!(lines[3], format!("Cause  {}", diagnosis.likely_cause));
    assert_eq!(
        lines[4],
        format!("Fix    {}", diagnosis.fix.replace('`', ""))
    );
    let row = anchor_line(&lines, "1 FAIL   api");
    let cell = panel_cells(&lines[row])[0].clone();
    assert!(cell.starts_with("\u{25b8}1 FAIL   api"), "{cell}");
    assert!(cell.contains(" 137"), "{cell}");
    assert!(
        lines[29].starts_with("NEXT d copy debug  L log"),
        "{}",
        lines[29]
    );
    assert!(lines[29].ends_with("? help  q exit"), "{}", lines[29]);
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
    assert!(
        lines[2].starts_with("\u{25b2} 1 of 4 failing: batch (exit 2)  "),
        "failures outrank starting services: {}",
        lines[2]
    );
}

#[test]
fn starting_services_are_named_in_the_banner() {
    let mut model = sample_watch_model();
    let mut db = service_fixture("db", "starting");
    db.readiness_configured = Some(true);
    model.snapshot.services.push(db);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        lines[2].starts_with("\u{25d0} 1 of 3 starting: db  "),
        "{}",
        lines[2]
    );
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
            .any(|line| panel_cells(line)[0].starts_with("\u{25b8}  RUN    svc23")),
        "the selected service stays visible: {lines:#?}"
    );
}

#[test]
fn help_is_a_centered_two_column_overlay_that_fits_80x24() {
    for (width, height) in [(120, 30), (80, 24)] {
        let mut model = sample_watch_model();
        model.overlays.help_open = true;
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
            "Ctrl-L      refresh and redraw",
            "q           detach (job runs on)",
        ] {
            assert!(
                help.contains(expected),
                "{expected} missing at {width}x{height}:\n{help}"
            );
        }
        assert!(!help.contains("more: resize taller"));
        // Every binding is listed, the telemetry window included; long
        // actions wrap under their own text.
        for (key, action) in help_entries(&WatchFrameModel::from(&model)) {
            let first_word = action.split_whitespace().next().unwrap_or_default();
            assert!(
                help.contains(&format!("{key:<11} {first_word}")),
                "{key} missing at {width}x{height}:\n{help}"
            );
        }
        assert!(help.contains("t           telemetry window"), "{help}");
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
    let mut model = sample_watch_model();
    model.overlays.body_view = BodyView::ServiceDetail;
    let frame = canonical_frame_lines(&render_watch_frame(&model, 100, 24)).join("\n");
    assert!(frame.contains("nodelist    node001"));
    assert!(!frame.contains("STATE  SERVICE"));
}

#[test]
fn render_service_detail_surfaces_table_omitted_fields() {
    let model = sample_watch_model();
    let frame_model = WatchFrameModel::from(&model);
    let detail =
        render_service_detail(&frame_model, &model.snapshot.services[0], 80, 40).join("\n");
    let visible = strip_ansi_for_snapshot(&detail);
    assert!(visible.contains("[ api ]"));
    assert!(visible.contains("pid         4242"));
    assert!(visible.contains("placement   primary"));
    assert!(visible.contains("nodelist    node001"));
    assert!(visible.contains("restarts    1/3"));

    let mut combining = model.snapshot.services[0].clone();
    combining.step_name = Some("e\u{301}-step".into());
    let detail = render_service_detail(&frame_model, &combining, 80, 40).join("\n");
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
    use crate::context::WatchSettings;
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
        command_hint_for_key(CopyKey::Debug, &record, None),
        "hpc-compose debug -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17"
    );
    assert_eq!(
        command_hint_for_key(CopyKey::Logs, &record, Some("api worker's")),
        "hpc-compose logs -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17 --service 'api worker'\\''s' --lines 200"
    );
    assert_eq!(
        command_hint_for_key(CopyKey::Logs, &record, None),
        "hpc-compose logs -f '/tmp/team dir/demo'\\''spec.yaml' --job-id job:17 --lines 200"
    );
    assert_eq!(
        command_hint_for_key(CopyKey::Stats, &record, None),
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
fn watch_opens_on_the_failing_service_when_no_service_is_named() {
    let mut snapshot = sample_snapshot();
    let worker = snapshot
        .services
        .iter_mut()
        .position(|row| row.service_name == "worker")
        .expect("worker row");
    assert_eq!(initial_selected_index(&snapshot, None).expect("default"), 0);
    snapshot.services[worker].status = Some("failed".into());
    snapshot.services[worker].last_exit_code = Some(137);
    assert_eq!(
        initial_selected_index(&snapshot, None).expect("default"),
        worker
    );
    // A named service still wins over the failing one.
    assert_eq!(
        initial_selected_index(&snapshot, Some(&snapshot.services[0].service_name.clone()))
            .expect("named"),
        0
    );
}

#[test]
fn an_ended_service_is_not_shown_waiting_for_its_probe() {
    let mut model = sample_watch_model();
    let index = model.snapshot.services.len() - 1;
    let row = &mut model.snapshot.services[index];
    row.status = Some("exited".into());
    row.last_exit_code = Some(0);
    row.readiness_configured = Some(true);
    row.healthy = Some(false);
    let name = row.service_name.clone();
    // Not ranked as a failing probe, so `watch` does not open on it.
    assert_eq!(service_triage_rank(&model.snapshot.services[index]), 2);
    model.selected_index = index;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 150, 46));
    let table_row = lines
        .iter()
        .find(|line| line.contains(&format!(" {name} ")) && line.contains("probe"))
        .unwrap_or_else(|| panic!("{name} row:\n{}", lines.join("\n")));
    assert!(table_row.contains("probe \u{2014}"), "{table_row}");
    assert!(!table_row.contains('\u{2026}'), "{table_row}");
    assert_eq!(
        readiness_label(&model.snapshot.services[index]),
        "- (ended)"
    );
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
    assert!(restart_supported(
        &record,
        &status("RUNNING", SchedulerSource::Squeue)
    ));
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
    assert!(restart_supported(
        &record,
        &status("RUNNING", SchedulerSource::Squeue)
    ));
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

/// Writes a two-service local job under `root` whose runtime state reports
/// `job_status`, returning its submission record.
fn write_local_watch_job(
    root: &Path,
    job_status: &str,
    supervisor_pid: Option<u32>,
) -> SubmissionRecord {
    write_local_watch_job_as(root, "local-watch-ui-123", job_status, supervisor_pid)
}

/// Like [`write_local_watch_job`], with an explicit job id.
fn write_local_watch_job_as(
    root: &Path,
    job_id: &str,
    job_status: &str,
    supervisor_pid: Option<u32>,
) -> SubmissionRecord {
    let local_image = root.join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("local image");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "name: demo\nservices:\n  api:\n    image: {}\n    command: /bin/true\n  worker:\n    image: {}\n    command: /bin/true\nslurm:\n  cache_dir: {}\n",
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
        job_id,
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

#[test]
fn confirm_modal_requires_y_only_and_readonly_blocks_mutations() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let restart_dir = runtime_job_root_for_record(&record)
        .join("control")
        .join("restart");
    let stop_file = runtime_job_root_for_record(&record)
        .join("control")
        .join("stop.request");

    // Enter in Confirm mode intentionally maps to None (does nothing).
    assert_eq!(
        map_key_event(
            key(KeyCode::Enter, KeyModifiers::NONE),
            InputMode::Confirm(ConfirmAction::RestartService),
        ),
        None
    );
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('y'), KeyModifiers::NONE),
            InputMode::Confirm(ConfirmAction::RestartService),
        ),
        Some(WatchInput::Confirm(ConfirmKey::Yes))
    );
    assert_eq!(
        map_key_event(
            key(KeyCode::Char('n'), KeyModifiers::NONE),
            InputMode::Confirm(ConfirmAction::RestartService),
        ),
        Some(WatchInput::Confirm(ConfirmKey::Cancel))
    );

    // `r` followed by cancel does NOT write a restart file.
    let cancelled = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Cancel),
    ]);
    assert_eq!(
        cancelled.result.state.notice.as_deref(),
        Some("Restart dismissed. No request sent.")
    );
    assert!(!restart_dir.exists());

    // `c` followed by `y` on a running job writes control/stop.request
    // (graceful stop, never scancel).
    let stopped = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert!(
        stopped
            .result
            .state
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("graceful stop requested"))
    );
    assert!(stop_file.is_file());

    // `--readonly` blocks both `r` and `c` without entering confirm mode.
    let mut ro_harness = WatchHarness::new(snapshot);
    ro_harness.prefs.readonly = true;
    let ro = ro_harness.run([normal(WatchKey::Restart)]);
    assert_eq!(ro.result.state.input_mode, InputMode::Normal);
    assert_eq!(
        ro.result.state.notice.as_deref(),
        Some("read-only mode: mutating controls disabled")
    );
}

#[test]
fn hint_context_preserves_overlays_profile_remote_and_yank_sets_exit_hint() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.overlay_files = vec![tmpdir.path().join("haicore.yaml")];
    snapshot.record.cluster_profile = Some("haicore".to_string());

    let mut harness = WatchHarness::new(snapshot);
    harness.prefs.hint_remote = Some("user@haicore".to_string());
    let run = harness.run([normal(WatchKey::Yank), WatchInput::Copy(CopyKey::Logs)]);
    let hint = run.result.command_hint.expect("y l must set command_hint");
    assert!(hint.contains("--remote=user@haicore"), "{hint}");
    assert!(hint.contains("haicore.yaml"), "{hint}");
    assert!(hint.contains("--profile haicore"), "{hint}");
    assert!(hint.contains("--service api"), "{hint}");
    assert!(
        run.result
            .state
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("OSC 52")),
        "{:?}",
        run.result.state.notice
    );
}

#[test]
fn golden_frames_cover_short_narrow_standard_wide_and_ascii_breakpoints() {
    let mut model = sample_watch_model();
    model.snapshot.services[0].status = Some("stopped".into());
    model.snapshot.services[1].status = Some("restarting".into());
    // The allocation spans three nodes; node03 sends no GPU samples.
    model.snapshot.services[0].nodelist = Some("node01".into());
    model.snapshot.services[1].nodelist = Some("node[01-03]".into());
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        cpu_util_pct: Some(55.0),
        max_rss_bytes: Some(8 * 1024 * 1024 * 1024),
        sample_age_seconds: Some(75),
        warnings: vec!["TELEMETRY DEGRADED: gpu covers 2/3 nodes".into()],
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: crate::job::CollectorCoverage {
                scope: crate::job::CollectorCoverageScope::Allocation,
                expected_nodes: 3,
                observed_nodes: 2,
                degraded: true,
                currently_degraded: None,
                degraded_ticks: Some(4),
                reason: Some("node03 timed out".into()),
            },
        }],
        watchdog_summary: Some("idle GPUs".into()),
        expected_nodes: 3,
        terminal_summary: Some(WatchTerminalSummary {
            duration_seconds: Some(125),
            gpu_energy_wh: Some(42.5),
            gpu_idle_seconds: Some(30),
            uptime_pct: Some(67.0),
            gap_seconds: Some(41),
            supports_allocation_conclusions: Some(false),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    });
    model.telemetry.history = vec![
        TelemetryTickSample {
            gpu_util_pct: Some(25.0),
            vram_pct: Some(40.0),
            power_w: Some(200.0),
            cpu_util_pct: Some(50.0),
            ..TelemetryTickSample::default()
        },
        TelemetryTickSample {
            degraded_or_missing: true,
            ..TelemetryTickSample::default()
        },
    ];

    for unicode in [true, false] {
        let mut m = model.clone();
        m.style = plain_style().with_unicode(unicode);
        // Short 80x8: alert count chip in title row.
        let short8 = render_watch_frame(&m, 80, 8);
        assert_frame_fits(&short8, 80, 8);
        let lines8 = canonical_frame_lines(&short8);
        assert!(
            lines8[0].contains(if unicode { "\u{25b2}" } else { "!" }),
            "short 80x8 must show alert chip in title: {}",
            lines8[0]
        );
        // Narrow 80x24: STOP & RESTRT labels + dedicated attention row.
        let narrow = render_watch_frame(&m, 80, 24);
        assert_frame_fits(&narrow, 80, 24);
        assert!(narrow.contains("STOP"));
        assert!(narrow.contains("RESTRT"));
        assert!(narrow.contains("TELEMETRY DEGRADED"));
        // Standard 120x36: with `worker` (`node[01-03]`) selected, the silent
        // node in its nodelist surfaces first, by name, with the hatch.
        let mut on_worker = m.clone();
        on_worker.selected_index = 1;
        let std = render_watch_frame(&on_worker, 120, 36);
        assert_frame_fits(&std, 120, 36);
        assert!(
            std.contains(if unicode {
                "node03   \u{2571} no samples"
            } else {
                "node03   / no samples"
            }),
            "{}",
            canonical_frame_lines(&std).join("\n")
        );
        // Without a node list naming it on the selected service (or any service),
        // the silent allocation node is counted under "Allocation GPUs".
        let mut unnamed = m.clone();
        unnamed.selected_index = 1;
        unnamed.snapshot.services[1].nodelist = None;
        assert!(render_watch_frame(&unnamed, 120, 36).contains(if unicode {
            "+1 node  \u{2571} no samples"
        } else {
            "+1 node  / no samples"
        }));
        // Wide 160x45: synchronized telemetry band + missing-bucket hatch + phase strip.
        let wide = render_watch_frame(&m, 160, 45);
        assert_frame_fits(&wide, 160, 45);
        assert!(wide.contains("queue "), "the stage trail");
        assert!(wide.contains("GPU %"));
        assert!(wide.contains("NODES"));
        assert!(wide.contains(if unicode { "\u{2571}" } else { "/" }));
    }

    // Evidence overlay (`v`) and Archive replay mode.
    let mut ev = model.clone();
    ev.overlays.active_overlay = ActiveOverlay::Evidence;
    ev.archive_mode = true;
    ev.readonly = true;
    let ev_frame = render_watch_frame(&ev, 120, 30);
    assert_frame_fits(&ev_frame, 120, 30);
    assert!(ev_frame.contains("\u{25b6} ARCHIVE \u{00b7} offline replay"));
    assert!(ev_frame.contains("Data Quality & Patterns"));
    // Totals the telemetry cannot fully support read as lower bounds.
    assert!(
        ev_frame.contains("GPU energy \u{2265}42.5 Wh · lower bound"),
        "{ev_frame}"
    );
    assert!(
        ev_frame.contains("Idle GPU time \u{2265}30 GPU-s · lower bound"),
        "{ev_frame}"
    );
}

#[test]
fn power_navigation_keys_jump_pause_toggle_evidence_and_cycle_band() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let run = WatchHarness::new(snapshot).run([
        normal(WatchKey::SelectNumber(2)),
        normal(WatchKey::TogglePause),
        normal(WatchKey::ToggleEvidence),
        normal(WatchKey::CycleBandMode),
    ]);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));
    assert!(!run.result.state.follow_logs);
    assert!(run.result.state.active_overlay == ActiveOverlay::Evidence);
    assert_eq!(run.result.state.band_mode, BandMode::On);
}

#[test]
fn render_phase_strip_displays_declared_phases_overruns_and_overlays() {
    let mut model = sample_watch_model();
    model.overlays.band_mode = BandMode::On;
    model.snapshot.phase_strip = Some(crate::job::LivePhaseStrip {
        main_phases: vec![
            crate::job::LivePhaseStripItem {
                name: "model_load".into(),
                state: crate::job::LivePhaseStripItemState::Completed,
                iteration: 1,
                expected_count: None,
                elapsed_seconds: Some(18),
                expect_seconds: Some(60),
                warn_after_seconds: Some(300),
            },
            crate::job::LivePhaseStripItem {
                name: "epoch".into(),
                state: crate::job::LivePhaseStripItemState::Overrun,
                iteration: 3,
                expected_count: Some(10),
                elapsed_seconds: Some(612),
                expect_seconds: Some(120),
                warn_after_seconds: Some(600),
            },
        ],
        active_overlays: vec![crate::job::LivePhaseOverlayItem {
            track: "io".into(),
            name: "checkpoint_flush".into(),
            elapsed_seconds: 5,
            overrun: false,
        }],
    });
    let frame = render_watch_frame(&model, 140, 26);
    assert_frame_fits(&frame, 140, 26);
    // Durations in the one human form: `18s / 1m`, `10m 12s / 2m`.
    assert!(frame.contains("model_load 18s / 1m"), "frame:\n{frame}");
    assert!(
        frame.contains("epoch 3/10 10m 12s / 2m (warn after 10m)"),
        "frame:\n{frame}"
    );
    assert!(
        frame.contains("[io:checkpoint_flush 5s]"),
        "frame:\n{frame}"
    );
}

/// Declared phases of a training run: two done, one running, one to come.
fn train_phase_strip() -> crate::job::LivePhaseStrip {
    use crate::job::{LivePhaseStripItem, LivePhaseStripItemState as State};
    let phase = |name: &str, state, elapsed, expect| LivePhaseStripItem {
        name: name.into(),
        state,
        iteration: 1,
        expected_count: None,
        elapsed_seconds: elapsed,
        expect_seconds: Some(expect),
        warn_after_seconds: None,
    };
    crate::job::LivePhaseStrip {
        main_phases: vec![
            phase("stage_weights", State::Completed, Some(238), 300),
            phase("warmup_compile", State::Completed, Some(1_210), 1_800),
            phase("train", State::Active, Some(15_344), 18_000),
            phase("evaluate", State::Pending, None, 3_600),
        ],
        active_overlays: Vec::new(),
    }
}

#[test]
fn phase_strip_fits_80_columns_by_dropping_completed_limits_first() {
    let mut model = sample_watch_model();
    model.overlays.band_mode = BandMode::On;
    model.snapshot.phase_strip = Some(train_phase_strip());
    let strip_at = |width: usize| {
        let lines = canonical_frame_lines(&render_watch_frame(&model, width, 30));
        lines[anchor_line(&lines, "PHASE ")].trim_end().to_string()
    };
    // Wide: every phase with elapsed time and limit.
    let wide = strip_at(160);
    assert!(wide.contains("stage_weights 3m 58s / 5m"), "{wide}");
    assert!(wide.contains("train 4h 15m / 5h"), "{wide}");
    // 80 columns: completed phases give up their limits first; the active
    // phase keeps every number whole.
    let narrow = strip_at(80);
    assert!(visible_width(&narrow) <= 80, "{narrow}");
    assert!(narrow.contains("train 4h 15m / 5h"), "{narrow}");
    assert!(!narrow.contains("/ 5m"), "{narrow}");
    assert_eq!(
        narrow,
        "PHASE \u{2713} stage_weights \u{25b8} \u{2713} warmup_compile \u{25b8} \u{25cf} train 4h 15m / 5h \u{25b8} · evaluate"
    );
    // Narrower still: the completed phases are counted, not cut.
    let narrower = strip_at(60);
    assert!(
        narrower.starts_with("PHASE \u{2713} 2 done \u{25b8} \u{25cf} train 4h 15m / 5h"),
        "{narrower}"
    );
}

// ---------------------------------------------------------------------------
// Whole-run telemetry history and the telemetry panel
// ---------------------------------------------------------------------------

fn tick(at: u64, util: Option<f64>) -> TelemetryTickSample {
    TelemetryTickSample {
        at: Some(at),
        gpu_util_pct: util,
        ..TelemetryTickSample::default()
    }
}

#[test]
fn history_keeps_whole_runs_in_uniform_buckets_without_hiding_gaps() {
    // A re-delivered tick replaces the newest raw bucket.
    let mut history = Vec::new();
    push_telemetry_sample(&mut history, tick(1_000, Some(10.0)));
    push_telemetry_sample(&mut history, tick(1_000, Some(20.0)));
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].gpu_util_pct, Some(20.0));

    // 1000 ticks every 5 s, each delivered twice, with a 20 s gap.
    let mut history = Vec::new();
    for index in 0..1_000u64 {
        let gap = (100..104).contains(&index);
        let util = if index < 500 { 20.0 } else { 80.0 };
        for _ in 0..2 {
            push_telemetry_sample(
                &mut history,
                tick(1_000 + index * 5, (!gap).then_some(util)),
            );
        }
    }
    assert!(history.len() <= TELEMETRY_RING_CAPACITY);
    assert_eq!(history[0].at, Some(1_000), "the start of the run is kept");
    let bucket = history[0].tick_count();
    assert_eq!(bucket, 8);
    assert!(
        history.iter().all(|sample| sample.tick_count() == bucket),
        "every bucket spans the same number of ticks"
    );
    assert_eq!(
        history
            .iter()
            .map(TelemetryTickSample::tick_count)
            .sum::<u32>(),
        1_000,
        "re-delivered ticks are never counted twice"
    );
    assert_eq!(
        history
            .iter()
            .map(TelemetryTickSample::gap_tick_count)
            .sum::<u32>(),
        4
    );
    let interval = telemetry_history_interval(&history, Some(5));
    assert_eq!(interval, 40);
    // Merging the gap into a bucket with readings does not hide it.
    let (uptime, gap) = live_uptime(&history, interval)
        .map(|uptime| (uptime.percent, uptime.missing_seconds))
        .expect("uptime");
    assert!((uptime - 99.6).abs() < 1e-9, "{uptime}");
    assert_eq!(gap, 20);
    // Readings are weighted by observed ticks, so the halves stay apart.
    assert_eq!(history[0].gpu_util_pct, Some(20.0));
    assert_eq!(
        history[12].gpu_util_pct,
        Some(20.0),
        "gap ticks carry no weight"
    );
    assert_eq!(
        history.last().and_then(|sample| sample.gpu_util_pct),
        Some(80.0)
    );
}

#[test]
fn telemetry_uptime_counts_pauses_between_buckets() {
    let history = vec![
        tick(0, Some(1.0)),
        tick(5, Some(1.0)),
        // The sampler stopped for 30 s.
        tick(40, Some(1.0)),
        tick(45, None),
    ];
    let interval = telemetry_history_interval(&history, None);
    assert_eq!(interval, 5);
    // Span 50 s: 30 s pause plus one 5 s gap tick are missing.
    let (uptime, gap) = live_uptime(&history, interval)
        .map(|uptime| (uptime.percent, uptime.missing_seconds))
        .expect("uptime");
    assert!((uptime - 30.0).abs() < 1e-9, "{uptime}");
    assert_eq!(gap, 35);
    assert_eq!(live_uptime(&[], 5), None);
}

#[test]
fn ticks_with_cpu_but_no_gpu_readings_count_as_not_observed_in_a_gpu_job() {
    // The GPU collector went silent for 20 s while the CPU collector kept
    // reporting. As in the shared run telemetry derivation, a GPU job's
    // uptime and node track go by its GPU samples.
    let mut model = telemetry_model();
    for sample in &mut model.telemetry.history[40..44] {
        sample.cpu_util_pct = Some(40.0);
    }
    let interval = telemetry_history_interval(&model.telemetry.history, Some(5));
    let uptime = live_uptime(&model.telemetry.history, interval).expect("uptime");
    assert_eq!(uptime.largest_gap_seconds, 20);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let nodes_row = &lines[anchor_line(&lines, "NODES  ")];
    assert!(
        panel_cells(nodes_row)[0].contains("2/2 · telemetry uptime 95%"),
        "{nodes_row}"
    );
    let cpu_wave = waveform_of(&lines[anchor_line(&lines, "CPU %  ")]);
    assert!(!cpu_wave.contains('\u{2571}'), "{cpu_wave}");
    let track = waveform_of(nodes_row);
    assert!(track.contains('\u{2571}'), "{track}");

    // A job without GPU readings goes by its CPU samples instead.
    let mut cpu_only = model.telemetry.history.clone();
    for sample in &mut cpu_only {
        sample.gpu_util_pct = None;
    }
    let uptime = live_uptime(&cpu_only, interval).expect("uptime");
    assert_eq!(uptime.largest_gap_seconds, 0);
    assert!(uptime.percent > 99.0, "{}", uptime.percent);
}

/// A model with 90 ticks every 5 s: alternating GPU load, a 20 s gap, and
/// one tick where only one of two nodes reported.
fn telemetry_model() -> WatchModel {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        interval_seconds: Some(5),
        expected_nodes: 2,
        ..WatchTelemetry::default()
    });
    model.telemetry.history = (0..90u64)
        .map(|index| {
            let gap = (40..44).contains(&index);
            TelemetryTickSample {
                at: Some(10_000 + index * 5),
                gpu_util_pct: (!gap).then_some(if index % 2 == 0 { 10.0 } else { 90.0 }),
                cpu_util_pct: (!gap).then_some(40.0),
                nodes_reporting: if index == 10 { 1 } else { 2 },
                nodes_expected: 2,
                ..TelemetryTickSample::default()
            }
        })
        .collect();
    model
}

/// The waveform cells of a telemetry row: after the label (6 cells), the
/// meter (10), and a statistics column as wide as `now · p95 · peak` (16).
fn waveform_of(row: &str) -> String {
    panel_cells(row)[0]
        .chars()
        .skip(6 + 1 + 10 + 1 + 16 + 1)
        .collect()
}

#[test]
fn telemetry_panel_plots_whole_run_waveforms_node_track_and_ruler() {
    let model = telemetry_model();
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let title = anchor_line(&lines, " Telemetry ");
    // The title states the window and the chart resolution; the right
    // border carries the legend.
    assert!(
        lines[title].starts_with("\u{256d}\u{2500} Telemetry · whole run · 6s per column \u{2500}"),
        "{}",
        lines[title]
    );
    assert!(
        lines[title].ends_with(" \u{2571} not observed · \u{2592} partial \u{2500}\u{256e}"),
        "{}",
        lines[title]
    );
    let gpu_row = &lines[anchor_line(&lines, "GPU %  ")];
    assert!(
        panel_cells(gpu_row)[0].starts_with("GPU %  ▄▄▄▄▄▄▄▄▄░ 90% · 90% · 90%  "),
        "{gpu_row}"
    );
    // Resampled to the full plot width, left-aligned, never padded with
    // blanks; the gap is hatched.
    let wave = waveform_of(gpu_row);
    assert_eq!(wave.chars().count(), 116 - (6 + 10 + 16 + 3), "{wave}");
    assert!(
        wave.chars()
            .all(|cell| ('\u{2581}'..='\u{2588}').contains(&cell) || cell == '\u{2571}'),
        "{wave}"
    );
    assert!(wave.starts_with(|cell: char| cell != '\u{2571}'));
    assert!(wave.contains('\u{2571}'));
    for label in ["VRAM   ", "POWER  ", "CPU %  "] {
        anchor_line(&lines, label);
    }
    // Nothing recorded for VRAM: its meter is hatched and its statistics
    // are not stated, never zero.
    let vram = panel_cells(&lines[anchor_line(&lines, "VRAM   ")])[0].clone();
    assert!(
        vram.starts_with("VRAM   \u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571}\u{2571} \u{2014} · \u{2014} · \u{2014}"),
        "{vram}"
    );

    // Uptime is node-time: the 20 s gap and the tick one node missed.
    let nodes = panel_cells(&lines[anchor_line(&lines, "NODES  ")])[0].clone();
    assert!(nodes.contains("2/2 · telemetry uptime 95%"), "{nodes}");
    let track = waveform_of(&lines[anchor_line(&lines, "NODES  ")]);
    assert!(track.contains('\u{2500}') && track.contains('\u{2592}') && track.contains('\u{2571}'));

    let ruler = panel_cells(&lines[anchor_line(&lines, "now · p95 · peak")])[0].clone();
    assert!(
        ruler.contains("+0:00") && ruler.ends_with("+7:30"),
        "{ruler}"
    );

    // ASCII terminals get a ramp waveform and `/` gaps.
    let mut ascii = telemetry_model();
    ascii.style = StyleContext::plain();
    let lines = canonical_frame_lines(&render_watch_frame(&ascii, 120, 30));
    let title = anchor_line(&lines, " Telemetry ");
    assert!(
        lines[title].starts_with("+- Telemetry - whole run - 6s per column -"),
        "{}",
        lines[title]
    );
    let wave = waveform_of(&lines[anchor_line(&lines, "GPU %  ")]);
    assert_eq!(wave.chars().count(), 81);
    assert!(
        wave.chars().all(|cell| "_.:-=+*#/".contains(cell)),
        "{wave}"
    );
    assert!(wave.contains('/'));
}

#[test]
fn telemetry_panel_follows_the_panel_mode_and_terminal_size() {
    let shows = |model: &WatchModel, width: usize, height: usize| {
        canonical_frame_lines(&render_watch_frame(model, width, height))
            .iter()
            .any(|line| line.contains(" Telemetry "))
    };
    let mut model = telemetry_model();
    assert!(shows(&model, 100, 30));
    assert!(!shows(&model, 99, 30), "auto needs 100 columns");
    assert!(!shows(&model, 120, 29), "auto needs 30 rows");
    model.overlays.band_mode = BandMode::On;
    assert!(shows(&model, 60, 20));
    assert!(!shows(&model, 59, 20));
    model.overlays.band_mode = BandMode::Off;
    assert!(!shows(&model, 200, 60));
    // Nothing to plot: no panel.
    let mut empty = sample_watch_model();
    empty.overlays.band_mode = BandMode::On;
    assert!(!shows(&empty, 120, 30));
}

#[test]
fn terminal_attention_row_reports_telemetry_uptime_and_nodes() {
    let mut model = telemetry_model();
    model.snapshot = completed(model.snapshot);
    if let Some(telemetry) = model.telemetry.current.as_mut() {
        telemetry.terminal_summary = Some(WatchTerminalSummary {
            duration_seconds: Some(450),
            uptime_pct: Some(83.0),
            gap_seconds: Some(20),
            ..WatchTerminalSummary::default()
        });
        telemetry.collector_coverages = vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: false,
                currently_degraded: None,
                degraded_ticks: None,
                reason: None,
            },
        }];
    }
    let frame = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(
        frame.contains("telemetry uptime 83% · 20s unobserved · nodes 1/1"),
        "{frame}"
    );
    assert!(!frame.contains("largest gap"), "{frame}");
    assert!(!frame.to_lowercase().contains("coverage"), "{frame}");
    assert!(!frame.contains("COVER"));
}

/// A finished local job with two nodes of sampler telemetry: ticks every
/// 5 s for ten minutes, a 90 s stretch without samples, and a minute in
/// which only the first node reported.
fn finished_job_with_telemetry(root: &Path) -> SubmissionRecord {
    let record = write_local_watch_job(root, "COMPLETED", None);
    // Two nodes in the spec (its `x-slurm` block comes last), so the run
    // expects two.
    let mut compose = fs::read_to_string(&record.compose_file).expect("compose");
    compose.push_str("  nodes: 2\n");
    fs::write(&record.compose_file, compose).expect("compose with two nodes");
    let metrics = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics).expect("metrics dir");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let (mut gpu, mut coverage) = (String::new(), String::new());
    for tick in 0..120_u64 {
        if (40..58).contains(&tick) {
            continue;
        }
        let ts = start + tick * 5;
        let at = format!("2026-12-10T10:{:02}:{:02}Z", tick * 5 / 60, tick * 5 % 60);
        let nodes: &[&str] = if (80..92).contains(&tick) {
            &["n1"]
        } else {
            &["n1", "n2"]
        };
        for node in nodes {
            for index in 0..2 {
                gpu.push_str(&format!(
                    "{{\"sampled_at\":\"{at}\",\"node\":\"{node}\",\"index\":\"{index}\",\"utilization_gpu\":\"{}\",\"memory_used_mib\":\"1000\",\"memory_total_mib\":\"80000\",\"power_draw_w\":\"300\",\"power_limit_w\":\"700\"}}\n",
                    if tick < 20 { 1 } else { 90 }
                ));
            }
        }
        coverage.push_str(&format!(
            "{{\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":{},\"degraded\":{}}}\n",
            nodes.len(),
            nodes.len() < 2
        ));
    }
    fs::write(metrics.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), coverage).expect("coverage.jsonl");
    let meta = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "gpu", "enabled": true, "available": true,
            "coverage": {
                "scope": "allocation", "expected_nodes": 2, "observed_nodes": 2,
                "degraded": true
            }
        }]
    });
    fs::write(metrics.join("meta.json"), meta.to_string()).expect("meta.json");
    let end = start + 600;
    let state = serde_json::json!({
        "backend": SubmissionBackend::Local,
        "job_status": "COMPLETED",
        "job_exit_code": 0,
        "job_started_at": start,
        "job_finished_at": end,
        "services": []
    });
    fs::write(state_path_for_record(&record), state.to_string()).expect("state.json");
    let started = serde_json::json!({
        "seq": 1, "ts_unix": start, "attempt": 0, "kind": "job.started"
    });
    fs::write(
        crate::job::events_path_for_record(&record),
        format!("{started}\n"),
    )
    .expect("events.jsonl");
    record
}

#[test]
fn archive_session_freezes_time_and_telemetry_at_the_recorded_end_without_a_worker() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmp.path()).expect("canonical tmpdir");
    let record = finished_job_with_telemetry(&root);
    let mut prefs = test_prefs();
    prefs.archive_mode = true;
    prefs.archive_root = Some(root);
    let options = missing_scheduler_options();
    let initial = WatchObservation::load(&record, &prefs, &options).expect("archived observation");
    let finished_at = parse_rfc3339_utc_unix("2026-12-10T10:10:00Z").expect("end");
    assert_eq!(initial.archive_time, Some(finished_at));
    assert_eq!(
        initial
            .telemetry
            .as_ref()
            .and_then(|t| t.sample_age_seconds),
        Some(5)
    );
    assert_eq!(
        initial
            .finished_run
            .as_ref()
            .expect("chart history")
            .t_end_unix,
        finished_at
    );
    assert!(
        WatchWorker::start(&initial.snapshot, &prefs, &options)
            .expect("offline")
            .is_none()
    );
    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("archive session");
    assert_eq!(session.observation_time(), finished_at);
    // Nothing on the cluster is read for an archive: Ctrl-L only redraws.
    assert_eq!(
        session.handle_input(normal(WatchKey::Redraw)),
        InputEffect::Redraw
    );
    assert_eq!(session.observation_time(), finished_at);
}

#[test]
fn live_session_requests_a_refresh_without_accessing_the_scheduler() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    assert_eq!(
        session.handle_input(normal(WatchKey::Redraw)),
        InputEffect::Refresh
    );
}

#[test]
fn finished_run_header_and_overlay_state_the_shared_headline() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    // The run summary only reads files inside the submit directory, so the
    // fixture lives under the resolved path (macOS links /var to /private/var).
    let root = fs::canonicalize(tmp.path()).expect("canonical tmpdir");
    let record = finished_job_with_telemetry(&root);
    let loaded = load_run_telemetry(&record, None).expect("run telemetry");
    let headline = loaded.headline();
    let run = finished_run_from_loaded(&loaded);
    assert_eq!(run.headline, headline);

    let mut model = sample_watch_model();
    model.snapshot = completed(model.snapshot);
    model.snapshot.record = record;
    model.snapshot.record.requested_walltime = Some(RequestedWalltime {
        original: "02:00:00".to_string(),
        seconds: 7_200,
    });
    let (history, recent) = finished_run_history(&run);
    model.telemetry.history = history;
    model.telemetry.recent = recent;
    let gpu = run.gpu_util.clone().expect("gpu utilization");
    let (idle, idle_evidence) = (run.idle_gpu_seconds.expect("idle"), run.idle_evidence);
    model.telemetry.finished = Some(run);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 160, 46));
    let header = &lines[2];
    let uptime = headline.telemetry_uptime_pct.expect("uptime");
    assert!(
        header.contains(&format!("telemetry uptime {}%", floor_percent(uptime))),
        "{header}"
    );
    assert!(
        header.contains(&format!(
            "largest gap {}",
            crate::time_util::format_duration_human(headline.largest_gap_s.round() as u64)
        )),
        "{header}"
    );
    // Ticks 40..58 are missing: 95 s between samples, 90 s beyond one interval.
    assert!(header.contains("largest gap 1m 30s"), "{header}");
    let unobserved = headline.unobserved_seconds.expect("unobserved").round() as u64;
    assert!(
        header.contains(&format!(
            "{} unobserved",
            crate::time_util::format_duration_human(unobserved)
        )),
        "{header}"
    );
    assert!(header.contains("nodes 2/2"), "{header}");

    // The gauges state the run's mean and peak and its totals with their
    // evidence class: a lower bound, since part of the run was not observed.
    let gauges = &lines[1];
    // The limit reads as a limit, never as a bare clock that looks like the
    // time the job took (that is on the summary line).
    assert!(gauges.contains("WALL limit 2h"), "{gauges}");
    assert!(!gauges.contains("02:00:00"), "{gauges}");
    let (mean, peak) = (gpu.mean.expect("mean"), gpu.max.expect("peak"));
    assert!(
        gauges.contains(&format!("mean {mean:.0}% · peak {peak:.0}%")),
        "{gauges}"
    );
    assert_eq!(idle_evidence, AllocationEvidence::LowerBound);
    assert!(
        gauges.contains(&format!(
            "IDLE \u{2265}{}",
            crate::time_util::format_gpu_time(idle)
        )),
        "{gauges}"
    );
    assert!(gauges.contains("ENERGY \u{2265}"), "{gauges}");
    // The panel's whole-run statistics are the shared run summary's.
    let gpu_row = panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0].clone();
    assert!(
        gpu_row.contains(&format!(
            "{mean:.0}% · {:.0}% · {peak:.0}%",
            gpu.p95.expect("p95")
        )),
        "{gpu_row}"
    );

    // The quality overlay states the same numbers, the sampler's interval,
    // and the partial stretch as its own state.
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 46)).join("\n");
    let segments = headline_segments(&headline, &Glyphs::for_style(&model.style)).join(" · ");
    assert!(text.contains(&format!("  {segments}")), "{text}");
    assert!(
        text.contains(&format!(
            "  sampled every 5s ({} samples)",
            headline.sample_count
        )),
        "{text}"
    );
    assert!(
        text.contains("Partial telemetry (1 of 2 nodes) · +6:40"),
        "{text}"
    );
    // At 80 columns every statement stays whole.
    let narrow = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    for segment in headline_segments(&headline, &Glyphs::for_style(&model.style)) {
        assert!(
            narrow.iter().any(|line| line.contains(&segment)),
            "{segment}: {narrow:#?}"
        );
    }
}

#[test]
fn overlay_statements_wrap_between_segments_and_are_never_cut() {
    let g = Glyphs::for_style(&StyleContext::for_test(false, true));
    let segments = [
        "telemetry uptime 97%",
        "largest gap 1m 30s",
        "1m 53s unobserved",
        "nodes 2/2",
    ]
    .map(String::from);
    assert_eq!(
        segment_lines(&segments, " · ", 74, &g),
        [
            "  telemetry uptime 97% · largest gap 1m 30s · 1m 53s unobserved",
            "    nodes 2/2",
        ]
    );
    assert_eq!(
        segment_lines(&segments, " · ", 120, &g),
        ["  telemetry uptime 97% · largest gap 1m 30s · 1m 53s unobserved · nodes 2/2"]
    );
    // A statement wider than a line keeps an ellipsis, never a silent cut.
    let long = segment_lines(&["x".repeat(40)], " · ", 20, &g);
    assert_eq!(long.len(), 1);
    assert!(long[0].ends_with('\u{2026}'), "{long:?}");
}

#[test]
fn gauges_count_devices_exactly_and_hide_an_unlimited_wall_once_final() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 3,
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 160, 30));
    // Two of three nodes reported 6 GPUs: never `≥6×` on a device count.
    assert!(lines[1].contains("GPU 6/9 "), "{}", lines[1]);
    assert!(!lines[1].contains("\u{2265}6"), "{}", lines[1]);

    model.snapshot.record.requested_walltime = None;
    let live = canonical_frame_lines(&render_watch_frame(&model, 160, 30));
    assert!(live[1].starts_with("WALL "), "{}", live[1]);
    model.snapshot = completed(model.snapshot);
    let finished = canonical_frame_lines(&render_watch_frame(&model, 160, 30));
    assert!(!finished[1].contains("WALL"), "{}", finished[1]);
    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    archive.snapshot.record.requested_walltime = None;
    let replay = canonical_frame_lines(&render_watch_frame(&archive, 160, 30));
    assert!(!replay[1].contains("WALL"), "{}", replay[1]);
}

#[test]
fn phase_strip_marks_a_completed_overrun_phase_in_amber() {
    use crate::job::{LivePhaseStrip, LivePhaseStripItem, LivePhaseStripItemState};
    let mut model = sample_watch_model();
    model.snapshot.phase_strip = Some(LivePhaseStrip {
        main_phases: vec![LivePhaseStripItem {
            name: "warmup".into(),
            state: LivePhaseStripItemState::CompletedOverrun,
            iteration: 1,
            expected_count: None,
            elapsed_seconds: Some(90),
            expect_seconds: Some(60),
            warn_after_seconds: None,
        }],
        active_overlays: Vec::new(),
    });
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let strip = &lines[anchor_line(&lines, "PHASE ")];
    assert!(strip.contains("\u{25b2} warmup"), "{strip}");
    model.style = StyleContext::for_test(true, true);
    let frame = render_watch_frame(&model, 120, 30);
    let strip = frame
        .split('\n')
        .find(|line| line.contains("warmup"))
        .expect("phase strip");
    assert!(
        strip.contains("\x1b[33m\u{25b2}") || strip.contains("\x1b[33m\u{25b2} warmup"),
        "{strip:?}"
    );
}

// ---------------------------------------------------------------------------
// Jobs strip, job switching, and the job picker
// ---------------------------------------------------------------------------

fn listed(record: &SubmissionRecord, job_id: &str, name: &str, state: ListedJobState) -> ListedJob {
    ListedJob {
        record: SubmissionRecord {
            job_id: job_id.into(),
            ..record.clone()
        },
        name: name.into(),
        state,
        state_at_unix: None,
    }
}

fn three_jobs(record: &SubmissionRecord) -> Vec<ListedJob> {
    vec![
        listed(record, "12345", "train", ListedJobState::Running),
        listed(record, "91001", "vllm", ListedJobState::Failed),
        listed(record, "91000", "prep", ListedJobState::Completed),
    ]
}

#[test]
fn jobs_strip_lists_tracked_jobs_and_keeps_the_watched_one_visible() {
    let mut model = sample_watch_model();
    let record = model.snapshot.record.clone();
    model.jobs.jobs = vec![listed(&record, "12345", "train", ListedJobState::Running)];
    let single = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        !single.iter().any(|line| line.starts_with("JOBS")),
        "one job: no strip"
    );

    model.jobs.jobs = three_jobs(&record);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let strip = &lines[anchor_line(&lines, "JOBS  ")];
    assert!(
        strip.starts_with(
            "JOBS  job 1 of 3  ·  [\u{25cf} 12345 train]  |  \u{2717} 91001 vllm  |  \u{2713} 91000 prep"
        ),
        "{strip}"
    );
    assert!(strip.ends_with("  J list"), "{strip}");
    let footer = lines.last().cloned().unwrap_or_default();
    assert!(footer.starts_with("< > job  "), "{footer}");
    assert!(
        !canonical_frame_lines(&render_watch_frame(&model, 120, 13))
            .iter()
            .any(|line| line.starts_with("JOBS")),
        "short terminals skip the strip"
    );

    // Colors: the watched job is reverse video; a failed one has a red
    // glyph and a plain ID and name.
    model.style = StyleContext::for_test(true, true);
    let frame = render_watch_frame(&model, 120, 30);
    let strip = frame
        .split('\n')
        .find(|line| line.contains("JOBS"))
        .expect("strip");
    assert!(strip.contains("\x1b[7m\u{25cf} 12345 train"), "{strip:?}");
    assert!(
        strip.contains("\x1b[31m\u{2717}\x1b[39m 91001 vllm"),
        "{strip:?}"
    );

    // Many jobs on a narrow terminal: the watched (last) job stays visible
    // with its position, and the jobs before it are counted, not cut.
    let mut many = sample_watch_model();
    many.jobs.jobs = (0..12)
        .map(|index| {
            listed(
                &record,
                &format!("9{index:04}"),
                "batch",
                ListedJobState::Completed,
            )
        })
        .collect();
    many.jobs
        .jobs
        .push(listed(&record, "12345", "train", ListedJobState::Running));
    let lines = canonical_frame_lines(&render_watch_frame(&many, 80, 24));
    let strip = &lines[anchor_line(&lines, "JOBS  ")];
    assert!(
        strip.starts_with("JOBS  job 13 of 13  ·  \u{2039} "),
        "{strip}"
    );
    assert!(strip.contains(" earlier  |  "), "{strip}");
    assert!(strip.contains("[\u{25cf} 12345 train]"), "{strip}");
    assert_jobs_strip_counts_every_job(strip, &many.jobs.jobs);

    // The watched job in the middle: jobs on both sides are counted.
    let mut middle = many.clone();
    let watched = middle.jobs.jobs.pop().expect("watched job");
    middle.jobs.jobs.insert(6, watched);
    let lines = canonical_frame_lines(&render_watch_frame(&middle, 80, 24));
    let strip = &lines[anchor_line(&lines, "JOBS  ")];
    assert!(
        strip.starts_with("JOBS  job 7 of 13  ·  \u{2039} "),
        "{strip}"
    );
    assert!(strip.contains(" later"), "{strip}");
    // Short of room the watched job keeps its whole ID and drops its name.
    assert!(strip.contains("[\u{25cf} 12345"), "{strip}");
    assert_jobs_strip_counts_every_job(strip, &middle.jobs.jobs);
}

/// Every job is either shown with its whole ID or counted in the
/// `‹ N earlier` / `› N later` markers of `strip`.
fn assert_jobs_strip_counts_every_job(strip: &str, jobs: &[ListedJob]) {
    let shown = jobs
        .iter()
        .filter(|job| {
            let id = &job.record.job_id;
            strip.contains(&format!(" {id} ")) || strip.contains(&format!(" {id}]"))
        })
        .count();
    let count_after = |marker: &str, word: &str| {
        strip
            .split(marker)
            .nth(1)
            .and_then(|rest| rest.trim_start().split(' ').next())
            .filter(|_| strip.contains(word))
            .and_then(|count| count.parse::<usize>().ok())
            .unwrap_or(0)
    };
    let earlier = count_after("\u{2039}", " earlier");
    let later = count_after("\u{203a}", " later");
    assert_eq!(shown + earlier + later, jobs.len(), "{strip}");
}

/// Two finished local jobs tracked next to the same compose file, as
/// `discover_jobs` lists them, plus the first job's snapshot.
fn two_tracked_jobs(root: &Path) -> (SubmissionRecord, PsSnapshot, Vec<ListedJob>) {
    let first = write_local_watch_job_as(root, "local-watch-a", "COMPLETED", None);
    write_local_watch_job_as(root, "local-watch-b", "COMPLETED", None);
    let snapshot = build_ps_snapshot_with_status(
        &first.compose_file,
        Some(&first.job_id),
        &missing_scheduler_options(),
        None,
    )
    .expect("snapshot");
    let jobs = discover_jobs(&first, None);
    (first, snapshot, jobs)
}

#[test]
fn discover_jobs_lists_jobs_from_the_compose_directory_newest_first() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, _, jobs) = two_tracked_jobs(tmpdir.path());
    let ids = jobs
        .iter()
        .map(|job| job.record.job_id.as_str())
        .collect::<Vec<_>>();
    assert_eq!(ids.len(), 2, "{ids:?}");
    assert!(ids.contains(&"local-watch-a") && ids.contains(&"local-watch-b"));
    assert!(
        jobs.iter()
            .all(|job| job.state == ListedJobState::Completed)
    );
    assert!(
        jobs.iter().all(|job| job.name == "demo"),
        "the compose name labels jobs"
    );

    // Dev mode stops its job on quit, so it never offers other jobs.
    assert_eq!(switchable_jobs(&first, QuitAction::Detach).len(), 2);
    assert!(switchable_jobs(&first, QuitAction::StopJob).is_empty());

    // The watched job is always listed, even when nothing else is tracked.
    let lonely = tempfile::tempdir().expect("tmpdir");
    let mut untracked = first.clone();
    untracked.compose_file = lonely.path().join("compose.yaml");
    let jobs = discover_jobs(&untracked, None);
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].record.job_id, "local-watch-a");

    // Archive replay lists every record bundled in the archive.
    let archive = tempfile::tempdir().expect("archive");
    let jobs_dir = archive.path().join(".hpc-compose").join("jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::write(jobs_dir.join("71.json"), "{}").expect("record");
    fs::create_dir_all(archive.path().join("72")).expect("record dir");
    fs::write(archive.path().join("72").join("record.json"), "{}").expect("record");
    let mut ids = archive_job_ids(archive.path());
    ids.sort();
    assert_eq!(ids, ["71", "72"]);
}

#[test]
fn next_and_previous_job_keys_restart_the_view_on_the_chosen_job() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, snapshot, jobs) = two_tracked_jobs(tmpdir.path());
    let other = jobs
        .iter()
        .find(|job| job.record.job_id != first.job_id)
        .map(|job| job.record.job_id.clone())
        .expect("second job");

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, other);
    assert!(
        run.frames
            .iter()
            .any(|frame| frame.contains(&format!("loading job {other}\u{2026}"))),
        "the switch says what it is doing"
    );
    assert!(run.last_frame()[0].contains(&format!("job {other}")));
    // The caller reports on the job it opened.
    assert!(matches!(run.result.outcome, WatchOutcome::Completed(_)));

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([normal(WatchKey::NextJob), normal(WatchKey::PrevJob)]);
    assert_eq!(run.result.state.job_id, first.job_id);

    // Display preferences carry over to the next job.
    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs;
    let run = harness.run([normal(WatchKey::ToggleWrap), normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, other);
    assert!(run.result.state.log_wrap);

    // Nothing to switch to.
    let run = WatchHarness::new(snapshot).run([normal(WatchKey::NextJob)]);
    assert_eq!(run.result.state.job_id, first.job_id);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no other tracked jobs to switch to")
    );
}

#[test]
fn job_picker_opens_on_the_watched_job_and_switches_on_enter() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, snapshot, jobs) = two_tracked_jobs(tmpdir.path());
    let current = jobs
        .iter()
        .position(|job| job.record.job_id == first.job_id)
        .expect("watched job listed");
    let (step, target) = if current == 0 {
        (PickerKey::Down, 1)
    } else {
        (PickerKey::Up, 0)
    };
    let target_id = jobs[target].record.job_id.clone();

    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([
        normal(WatchKey::JobPicker),
        WatchInput::Picker(step),
        WatchInput::Picker(PickerKey::Select),
    ]);
    assert_eq!(run.result.state.job_id, target_id);
    assert!(
        run.frames
            .iter()
            .any(|frame| frame.contains(" Recent jobs (2) ")),
        "the picker overlay was shown"
    );

    // Enter on the watched job, or closing the picker, stays put.
    let mut harness = WatchHarness::new(snapshot.clone());
    harness.jobs = jobs.clone();
    let run = harness.run([
        normal(WatchKey::JobPicker),
        WatchInput::Picker(PickerKey::Select),
        normal(WatchKey::JobPicker),
        WatchInput::Picker(step),
        WatchInput::Picker(PickerKey::Close),
    ]);
    assert_eq!(run.result.state.job_id, first.job_id);

    let run = WatchHarness::new(snapshot).run([normal(WatchKey::JobPicker)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("no tracked jobs found")
    );
}

#[test]
fn job_picker_overlay_marks_the_cursor_and_the_watched_job() {
    let mut model = sample_watch_model();
    let record = model.snapshot.record.clone();
    model.jobs.jobs = three_jobs(&record);
    model.overlays.input_mode = InputMode::JobPicker;
    model.jobs.picker_index = 1;
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, " Recent jobs (3) ");
    let rows = (1..4)
        .map(|offset| boxed_line(&lines, top, offset))
        .collect::<Vec<_>>();
    assert_eq!(rows[0], "\u{25cf} 12345 train running   watching");
    assert_eq!(rows[1], "\u{25b8} \u{2717} 91001 vllm  failed");
    assert_eq!(rows[2], "\u{2713} 91000 prep  completed");
    assert_eq!(
        lines.last().map(String::as_str),
        Some("j/k move  Enter switch  Esc close")
    );

    // With colour, a row's state glyph is tinted and its text stays plain.
    model.style = StyleContext::for_test(true, true);
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame
        .lines()
        .find(|line| line.contains("91000") && line.contains("completed"))
        .expect("completed job row");
    let text_start = row.find("91000").expect("job id");
    assert!(row[..text_start].contains("\x1b[3"), "{row:?}");
    assert!(!row[text_start..].contains("\x1b[3"), "{row:?}");
}

#[test]
fn copy_menu_and_job_picker_keys_map_only_inside_their_overlays() {
    let press = |code, mode| map_key_event(key(code, KeyModifiers::NONE), mode);
    assert_eq!(
        press(KeyCode::Char('<'), InputMode::Normal),
        Some(normal(WatchKey::PrevJob))
    );
    assert_eq!(
        press(KeyCode::Char('>'), InputMode::Normal),
        Some(normal(WatchKey::NextJob))
    );
    assert_eq!(
        press(KeyCode::Char('J'), InputMode::Normal),
        Some(normal(WatchKey::JobPicker))
    );
    assert_eq!(
        press(KeyCode::Char('D'), InputMode::Normal),
        Some(normal(WatchKey::ToggleDag))
    );
    assert_eq!(
        press(KeyCode::Char('F'), InputMode::Normal),
        Some(normal(WatchKey::ToggleFiles))
    );
    for (code, copy) in [
        ('l', CopyKey::Logs),
        ('a', CopyKey::Artifacts),
        ('p', CopyKey::Pull),
        ('s', CopyKey::Stats),
        ('d', CopyKey::Debug),
        ('h', CopyKey::Shell),
        ('x', CopyKey::Export),
        ('y', CopyKey::LogLine),
        ('z', CopyKey::Cancel),
    ] {
        assert_eq!(
            press(KeyCode::Char(code), InputMode::CopyMenu),
            Some(WatchInput::Copy(copy)),
            "{code}"
        );
    }
    assert_eq!(
        press(KeyCode::Esc, InputMode::CopyMenu),
        Some(WatchInput::Copy(CopyKey::Cancel))
    );
    for (code, picker) in [
        (KeyCode::Char('j'), PickerKey::Down),
        (KeyCode::Down, PickerKey::Down),
        (KeyCode::Char('k'), PickerKey::Up),
        (KeyCode::Up, PickerKey::Up),
        (KeyCode::Enter, PickerKey::Select),
        (KeyCode::Esc, PickerKey::Close),
        (KeyCode::Char('J'), PickerKey::Close),
        (KeyCode::Char('q'), PickerKey::Close),
    ] {
        assert_eq!(
            press(code, InputMode::JobPicker),
            Some(WatchInput::Picker(picker)),
            "{code:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Services panel, DAG view, files drawer, and copy menu
// ---------------------------------------------------------------------------

const GRAPH_COMPOSE: &str = "name: train-job
slurm:
  complete_on: [worker]
services:
  db:
    image: postgres:16
    readiness: { type: tcp, port: 5432 }
  api:
    image: api:1
    depends_on:
      db:
        condition: service_healthy
    readiness: { type: http, url: http://127.0.0.1:8000/health }
  worker:
    image: worker:1
    depends_on:
      api:
        condition: service_started
";

/// The sample model with a `db → api → worker` dependency chain.
fn graph_model() -> WatchModel {
    let mut model = sample_watch_model();
    model.snapshot.record.config_snapshot_yaml = Some(GRAPH_COMPOSE.into());
    let mut db = service_fixture("db", "running");
    db.readiness_configured = Some(true);
    db.healthy = Some(true);
    db.started_at = Some(900);
    db.ready_at = Some(905);
    model.snapshot.services.insert(0, db);
    model.snapshot.services[1].started_at = Some(905);
    model.snapshot.services[1].ready_at = Some(930);
    model.snapshot.services[2].started_at = Some(931);
    let names = model
        .snapshot
        .services
        .iter()
        .map(|service| service.service_name.clone())
        .collect::<Vec<_>>();
    model.service_graph = Some(build_service_graph(&model.snapshot.record, &names));
    model
}

#[test]
fn services_panel_shows_dependency_connectors_readiness_and_the_job_ending_service() {
    let model = graph_model();
    let frame = render_watch_frame(&model, 160, 40);
    assert_frame_fits(&frame, 160, 40);
    let lines = canonical_frame_lines(&frame);
    let header = anchor_line(&lines, "STATE  SERVICE NEEDS");
    assert_eq!(
        panel_cells(&lines[header])[0],
        "   STATE  SERVICE NEEDS  READY       NODE    UP    RST   EXT"
    );
    // Service rows start with the selection marker and the row number.
    let row = |name: &str| {
        lines
            .iter()
            .filter(|line| line.starts_with("| "))
            .map(|line| panel_cells(line)[0].clone())
            .find(|cell| {
                cell.chars().nth(1).is_some_and(|ch| ch.is_ascii_digit())
                    && cell.contains(&format!(" {name} "))
            })
            .unwrap_or_default()
    };
    assert!(row("db").contains("tcp:5432 \u{2713}"), "{}", row("db"));
    assert!(row("api").contains("db \u{2550}\u{25b6}"), "{}", row("api"));
    assert!(row("api").contains("http:8000 \u{2713}"), "{}", row("api"));
    assert!(
        row("worker").contains("api \u{2500}\u{25b6}"),
        "{}",
        row("worker")
    );
    assert!(row("worker").ends_with("ends job"), "{}", row("worker"));

    // ASCII connectors come from the same design tokens.
    let mut ascii = graph_model();
    ascii.style = StyleContext::plain();
    let text = canonical_frame_lines(&render_watch_frame(&ascii, 160, 40)).join("\n");
    assert!(text.contains("db =>") && text.contains("api ->"), "{text}");

    // Narrow panes drop the least useful columns first.
    let columns = table_columns(
        &WatchFrameModel::from(&model),
        &model.snapshot.services.iter().collect::<Vec<_>>(),
        40,
        &Glyphs::for_style(&model.style),
    );
    assert!(!columns.ends && !columns.up && columns.node == 0);
    assert!(columns.after > 0, "dependencies outlive node and uptime");
}

#[test]
fn services_follow_dependency_order_and_completed_edges_use_the_dotted_connector() {
    let mut record = sample_snapshot().record;
    record.config_snapshot_yaml = Some(
        "services:\n  report:\n    image: r\n    depends_on:\n      prep:\n        condition: service_completed_successfully\n  prep:\n    image: p\n"
            .into(),
    );
    let graph = build_service_graph(&record, &[]);
    let mut services = vec![
        service_fixture("report", "running"),
        service_fixture("prep", "exited"),
    ];
    order_services_topologically(&mut services, Some(&graph));
    assert_eq!(services[0].service_name, "prep");
    let mut model = sample_watch_model();
    model.snapshot.record = record;
    model.snapshot.services = services;
    model.service_graph = Some(graph);
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(text.contains("prep \u{2504}\u{25b6}"), "{text}");
}

#[test]
fn dag_view_lists_layers_edges_and_a_lifecycle_timeline() {
    let mut model = graph_model();
    model.overlays.body_view = BodyView::Dag;
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, "Service DAG & lifecycle");
    assert!(
        lines[top].contains("Service DAG & lifecycle · train-job"),
        "{}",
        lines[top]
    );
    assert!(
        lines[top]
            .contains("\u{2500}\u{25b6} started  \u{2550}\u{25b6} healthy  \u{2504}\u{25b6} done"),
        "{}",
        lines[top]
    );
    let cell = |needle: &str| panel_cells(&lines[anchor_line(&lines, needle)])[0].clone();
    assert!(cell("LAYER SERVICE").starts_with("  LAYER SERVICE   STATE  READY"));
    let db = cell("0     db");
    assert!(db.starts_with("\u{25b8} 0     db"), "selected first: {db}");
    assert!(db.ends_with("\u{2550}\u{25b6} api"), "{db}");
    assert!(cell("1     api").ends_with("\u{2500}\u{25b6} worker"));
    assert!(cell("2     worker").ends_with("ends job"));
    let ruler = cell("LIFECYCLE");
    assert!(ruler.contains("+0:00"), "{ruler}");
    // Lifecycle rows start with the service name; DAG rows with the layer.
    let track = |name: &str| {
        lines
            .iter()
            .map(|line| panel_cells(line)[0].clone())
            .find(|cell| cell.starts_with(&format!("  {name:<9} ")))
            .unwrap_or_default()
    };
    let db_track = track("db");
    assert!(
        db_track.contains("\u{2591}\u{2588}"),
        "starting, then ready: {db_track}"
    );
    assert!(db_track.ends_with("ready after 5s"), "{db_track}");
    assert!(
        track("api").ends_with("ready after 25s"),
        "{}",
        track("api")
    );
    assert!(track("worker").ends_with("running"), "{}", track("worker"));
    assert!(
        lines
            .last()
            .is_some_and(|line| line.starts_with("D close DAG"))
    );

    // Without a readable compose file the view still lists the services.
    let mut flat = sample_watch_model();
    flat.overlays.body_view = BodyView::Dag;
    let text = canonical_frame_lines(&render_watch_frame(&flat, 120, 30)).join("\n");
    assert!(text.contains("dependency graph unavailable"), "{text}");
    assert!(
        text.contains("lifecycle: no service has started yet"),
        "{text}"
    );
}

#[test]
fn dag_and_files_keys_toggle_their_views() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmpdir.path(), "COMPLETED", None);
    let snapshot = build_ps_snapshot_with_status(
        &record.compose_file,
        Some(&record.job_id),
        &missing_scheduler_options(),
        None,
    )
    .expect("snapshot");
    let service = snapshot.services[0].clone();
    write_log(&snapshot, &service.service_name, "ERROR boom\nok\n");

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleDag)]);
    assert!(run.result.state.body_view == BodyView::Dag);
    assert!(run.last_frame_text().contains("Service DAG & lifecycle"));
    let run = WatchHarness::new(snapshot.clone())
        .run([normal(WatchKey::ToggleDag), normal(WatchKey::Escape)]);
    assert!(
        run.result.state.body_view != BodyView::Dag,
        "Esc closes the DAG"
    );

    let run = WatchHarness::new(snapshot.clone()).run([normal(WatchKey::ToggleFiles)]);
    assert!(run.result.state.active_overlay == ActiveOverlay::Files);
    let text = run.last_frame_text();
    assert!(text.contains("Files, Artifacts & Logs"), "{text}");
    assert!(
        text.contains(&format!("{}.log", service.service_name)),
        "{text}"
    );
    assert!(text.contains("View logs"), "{text}");
    // Opening the files drawer closes the DAG and the other way round.
    let run = WatchHarness::new(snapshot)
        .run([normal(WatchKey::ToggleDag), normal(WatchKey::ToggleFiles)]);
    assert!(
        run.result.state.active_overlay == ActiveOverlay::Files
            && run.result.state.body_view != BodyView::Dag
    );
}

fn file_entry(
    kind: &'static str,
    path: &str,
    bundle: Option<&str>,
) -> crate::insight::files::JobFileEntry {
    crate::insight::files::JobFileEntry {
        kind,
        label: path.into(),
        relative_path: path.into(),
        size_bytes: Some(2048),
        sha256: Some("abcdef0123456789abcdef".into()),
        error_lines: None,
        warning_lines: None,
        bundle: bundle.map(str::to_string),
        cli_command: None,
    }
}

#[test]
fn files_drawer_lists_sizes_digests_errors_and_commands() {
    let mut model = sample_watch_model();
    model.overlays.active_overlay = ActiveOverlay::Files;
    let mut log = file_entry("log", ".hpc-compose/12345/logs/api.log", None);
    log.error_lines = Some(2);
    log.warning_lines = Some(14);
    let mut clean = file_entry("log", ".hpc-compose/12345/logs/db.log", None);
    clean.error_lines = Some(0);
    clean.warning_lines = Some(0);
    let mut script = file_entry("script", "job.sbatch", None);
    script.size_bytes = None;
    script.sha256 = None;
    model.overlays.files = Some(JobFilesInventory {
        entries: vec![log, clean, script],
        omitted_artifact_files: 0,
        truncated: false,
        quick_commands: vec![(
            "View logs".into(),
            "hpc-compose logs --job-id 12345 --lines 200".into(),
        )],
    });
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, "Files, Artifacts & Logs · job 12345");
    assert!(lines[top].contains("3 entries · F close"), "{}", lines[top]);
    let cell = |offset: usize| panel_cells(&lines[top + offset])[0].clone();
    assert!(cell(1).starts_with("  PATH"), "{}", cell(1));
    // The counts column is headed by the glyphs its rows use.
    assert!(
        cell(1).ends_with("SIZE      SHA-256      \u{2717} · \u{25b2}"),
        "{}",
        cell(1)
    );
    assert_eq!(cell(2), "Logs (2)");
    // Sizes sit next to the longest path; a log row ends with its error
    // and warning counts, and a log counted clean says so in words.
    assert_eq!(
        cell(3),
        "  .hpc-compose/12345/logs/api.log 2.0K      abcdef012345 \u{2717} 2 · \u{25b2} 14"
    );
    assert_eq!(
        cell(4),
        "  .hpc-compose/12345/logs/db.log  2.0K      abcdef012345 none"
    );
    assert_eq!(cell(5), "Batch script (1)");
    assert!(cell(6).starts_with("  job.sbatch "), "{}", cell(6));
    assert!(cell(6).trim_end().ends_with("-         -"), "{}", cell(6));
    assert_eq!(cell(7), "Commands (y opens the copy menu)");
    assert_eq!(
        cell(8),
        "View logs hpc-compose logs --job-id 12345 --lines 200"
    );
    assert!(
        lines
            .last()
            .is_some_and(|line| line.starts_with("F close files"))
    );

    model.overlays.files = None;
    let text = canonical_frame_lines(&render_watch_frame(&model, 120, 30)).join("\n");
    assert!(text.contains("no file inventory loaded"));
}

#[test]
fn files_drawer_groups_artifacts_by_bundle_and_scrolls_to_every_file() {
    let mut model = sample_watch_model();
    model.overlays.active_overlay = ActiveOverlay::Files;
    let mut entries = Vec::new();
    for index in 0..6 {
        entries.push(file_entry(
            "log",
            &format!(".hpc-compose/12345/logs/svc{index}.log"),
            None,
        ));
    }
    let mut bundle = file_entry("bundle", "results/checkpoints", Some("checkpoints"));
    bundle.size_bytes = Some(3 * 1024 * 1024 * 1024);
    entries.push(bundle);
    for index in 0..5 {
        entries.push(file_entry(
            "artifact",
            &format!("results/checkpoints/step-{index}.pt"),
            Some("checkpoints"),
        ));
    }
    entries.push(file_entry("artifact", "results/loose.txt", None));
    for name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl"] {
        entries.push(file_entry(
            "telemetry",
            &format!(".hpc-compose/12345/metrics/{name}"),
            None,
        ));
    }
    entries.push(file_entry("script", "job.sbatch", None));
    model.overlays.files = Some(JobFilesInventory {
        entries,
        omitted_artifact_files: 21,
        truncated: false,
        quick_commands: Vec::new(),
    });
    // The drawer scrolls instead of folding files into `+N more`: gather
    // its rows page by page until nothing is below.
    let mut cells: Vec<String> = Vec::new();
    let mut scroll = 0;
    loop {
        model.overlays.scroll = scroll;
        let frame = render_watch_frame(&model, 120, 44);
        assert_frame_fits(&frame, 120, 44);
        let lines = canonical_frame_lines(&frame);
        let top = anchor_line(&lines, "Files, Artifacts & Logs · job 12345");
        let page = lines[top + 1..]
            .iter()
            .take_while(|line| !line.starts_with('+') && !line.starts_with('\u{2570}'))
            .map(|line| panel_cells(line)[0].trim_end().to_string())
            .collect::<Vec<_>>();
        let more_below = page.iter().any(|cell| cell.contains("more below"));
        for cell in page {
            if !cell.contains("more below")
                && !cell.contains("more above")
                && !cells.contains(&cell)
            {
                cells.push(cell);
            }
        }
        if !more_below {
            break;
        }
        scroll += 5;
        assert!(scroll < 200, "the drawer reaches its end");
    }
    let headers = cells
        .iter()
        .filter(|cell| !cell.starts_with(' '))
        .cloned()
        .collect::<Vec<_>>();
    assert_eq!(
        headers,
        [
            "Logs (6)",
            "Artifacts · checkpoints · 3.0G (5)",
            "Artifacts · not in a bundle (22)",
            "Telemetry (3)",
            "Batch script (1)",
        ],
        "{cells:#?}"
    );
    let group = |title: &str| {
        let start = cells
            .iter()
            .position(|cell| cell.starts_with(title))
            .expect(title);
        cells[start + 1..]
            .iter()
            .take_while(|cell| cell.starts_with(' '))
            .cloned()
            .collect::<Vec<_>>()
    };
    // Every listed file is reachable.
    let logs = group("Logs");
    assert_eq!(logs.len(), 6, "{logs:?}");
    assert!(logs[5].starts_with("  .hpc-compose/12345/logs/svc5.log"));
    assert_eq!(group("Artifacts · checkpoints").len(), 5);
    // The 21 artifact files beyond the listing cap are counted, in words.
    let loose = group("Artifacts · not in a bundle");
    assert!(loose[0].starts_with("  results/loose.txt"), "{loose:?}");
    assert_eq!(
        loose.last().map(|cell| cell.trim()),
        Some("+21 not listed by the inventory")
    );
    assert!(group("Batch script")[0].starts_with("  job.sbatch"));
}

#[test]
fn copy_menu_keys_copy_commands_and_the_selected_log_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    write_log(&snapshot, "api", "first\n\x1b[31msecond\x1b[0m\n");
    let copy = |keys: Vec<WatchInput>| WatchHarness::new(snapshot.clone()).run(keys);

    for (key, subcommand, label) in [
        (CopyKey::Logs, "logs", "logs command for api"),
        (CopyKey::Artifacts, "artifacts", "artifacts command"),
        (CopyKey::Pull, "pull", "pull command"),
        (CopyKey::Stats, "stats", "stats command"),
        (CopyKey::Debug, "debug", "debug command"),
        (CopyKey::Shell, "shell", "shell command"),
        (CopyKey::Export, "jobs export", "export command"),
    ] {
        let run = copy(vec![normal(WatchKey::Yank), WatchInput::Copy(key)]);
        let hint = run.result.command_hint.clone().unwrap_or_default();
        assert!(
            hint.starts_with(&format!("hpc-compose {subcommand} ")),
            "{hint}"
        );
        assert_eq!(
            run.result.state.notice.as_deref(),
            Some(format!("sent {label} to clipboard (OSC 52)").as_str())
        );
    }
    let run = copy(vec![
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Artifacts),
    ]);
    assert!(
        run.result
            .command_hint
            .as_deref()
            .is_some_and(|hint| hint.ends_with("--tarball"))
    );

    // `y y` copies the newest log line without color and keeps the hint;
    // the notice names which line it was.
    let run = copy(vec![
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::LogLine),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("sent latest line to clipboard (OSC 52)")
    );
    assert_eq!(run.result.command_hint, None);

    let run = copy(vec![
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Cancel),
    ]);
    // Closing the copy menu is quiet: no notice that could read as a job
    // outcome.
    assert_eq!(run.result.state.notice, None);
    assert_eq!(run.result.command_hint, None);

    // Archive replay cannot pull or open a shell on the cluster.
    let mut harness = WatchHarness::new(completed(snapshot.clone()));
    harness.prefs.archive_mode = true;
    let run = harness.run([normal(WatchKey::Yank), WatchInput::Copy(CopyKey::Pull)]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("archive replay: live cluster actions disabled")
    );
}

#[test]
fn copy_menu_overlay_previews_every_command() {
    let mut model = sample_watch_model();
    model.overlays.input_mode = InputMode::CopyMenu;
    model.logs.lines = vec!["\x1b[32mstep 9 loss 0.1\x1b[0m".into()];
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let top = anchor_line(&lines, " Copy to clipboard ");
    let row = |offset: usize| boxed_line(&lines, top, offset);
    assert!(
        row(1).starts_with("l logs       hpc-compose logs "),
        "{}",
        row(1)
    );
    assert!(row(1).ends_with("--service api --lines 200"), "{}", row(1));
    assert!(row(2).starts_with("a artifacts  hpc-compose artifacts "));
    assert!(row(3).starts_with("p pull       hpc-compose pull "));
    assert!(row(4).starts_with("s stats      hpc-compose stats "));
    assert!(row(5).starts_with("d debug      hpc-compose debug "));
    assert!(row(6).starts_with("h shell      hpc-compose shell "));
    assert!(row(7).starts_with("x export     hpc-compose jobs export "));
    // The log row names the line it copies.
    assert_eq!(row(8), "y latest line step 9 loss 0.1");
    // The menu lists its keys, so the footer does not repeat them.
    assert_eq!(lines.last().map(String::as_str), Some("Esc cancel"));

    // An archive replay lists only the commands that work offline.
    let mut archive = model.clone();
    archive.archive_mode = true;
    let lines = canonical_frame_lines(&render_watch_frame(&archive, 120, 30));
    let top = anchor_line(&lines, " Copy to clipboard ");
    let row = |offset: usize| boxed_line(&lines, top, offset);
    assert!(
        row(1).starts_with("l logs       hpc-compose logs "),
        "{}",
        row(1)
    );
    assert!(row(2).starts_with("s stats      hpc-compose stats "));
    assert!(row(3).starts_with("d debug      hpc-compose debug "));
    assert!(row(4).starts_with("x export     hpc-compose jobs export "));
    assert_eq!(row(5), "y latest line step 9 loss 0.1");
    let text = lines.join("\n");
    assert!(
        !text.contains("live only") && !text.contains("p pull"),
        "{text}"
    );
}

#[test]
fn copy_menu_cuts_long_commands_in_the_middle_of_their_longest_word() {
    let glyphs = Glyphs::for_style(&StyleContext::for_test(false, true));
    let command = "hpc-compose logs -f /private/var/folders/cz/abc/watch-world/projects/finetune/compose.yaml --job-id 4242137 --service api";
    let short = ellipsize_command(command, 80, &glyphs);
    assert_eq!(visible_width(&short), 80, "{short}");
    assert!(
        short.starts_with("hpc-compose logs -f /private/"),
        "{short}"
    );
    assert!(
        short.ends_with("/compose.yaml --job-id 4242137 --service api"),
        "{short}"
    );
    assert!(short.contains('\u{2026}'), "{short}");
    // Already short enough: unchanged.
    assert_eq!(
        ellipsize_command("hpc-compose ps", 80, &glyphs),
        "hpc-compose ps"
    );
}

#[test]
fn quality_overlay_reports_uptime_and_heuristic_patterns() {
    let mut model = telemetry_model();
    // Ten idle minutes before the GPUs start, then steady load.
    model.telemetry.history = (0..240u64)
        .map(|index| TelemetryTickSample {
            at: Some(10_000 + index * 5),
            gpu_util_pct: Some(if index < 60 { 1.0 } else { 95.0 }),
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        })
        .collect();
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    with_live_findings(&mut model);
    let frame = render_watch_frame(&model, 160, 45);
    assert_frame_fits(&frame, 160, 45);
    let text = canonical_frame_lines(&frame).join("\n");
    assert!(text.contains("Data Quality & Patterns"), "{text}");
    // A live run states its history so far in the finished run's words,
    // with the sampler's interval and the chart resolution apart.
    assert!(
        text.contains("  telemetry uptime 100% · no gaps · nodes 2/2"),
        "{text}"
    );
    assert!(text.contains("  sampled every 5s · charts: "), "{text}");
    assert!(text.contains("charts: one point per "), "{text}");
    assert!(text.contains("Patterns (heuristic, run so far)"));
    assert!(
        text.contains("\u{25b2} Slow GPU start · +0:00\u{2013}+5:00"),
        "{text}"
    );
    assert!(!text.to_lowercase().contains("coverage"), "{text}");

    // Ticks where one of two nodes reported are unobserved node-time, so
    // the run is never said to have no gaps.
    let mut partial = model.clone();
    for sample in partial.telemetry.history.iter_mut().skip(200) {
        sample.nodes_reporting = 1;
    }
    let text = canonical_frame_lines(&render_watch_frame(&partial, 160, 45)).join("\n");
    assert!(
        text.contains("  telemetry uptime 91% · 1m 40s unobserved · nodes 2/2"),
        "{text}"
    );
    assert!(!text.contains("no gaps"), "{text}");

    let mut quiet = sample_watch_model();
    quiet.overlays.active_overlay = ActiveOverlay::Evidence;
    let text = canonical_frame_lines(&render_watch_frame(&quiet, 120, 30)).join("\n");
    assert!(
        text.contains("needs at least 3 telemetry samples"),
        "{text}"
    );
}

/// Sets the live findings the session would compute from `model`'s history.
fn with_live_findings(model: &mut WatchModel) {
    let origin = live_chart_origin(&model.snapshot, &model.telemetry.history);
    model.telemetry.live_findings = live_pattern_findings(
        &model.telemetry.history,
        model
            .telemetry
            .current
            .as_ref()
            .and_then(|t| t.interval_seconds),
        origin,
        &[],
    );
}

/// Writes `rows` as the `metrics/gpu.jsonl` of a local job under `root` and
/// returns the telemetry history `watch` seeds from it: the sampler-file
/// reader's ticks, folded into the whole-run history.
fn seeded_gpu_history(root: &Path, rows: &[serde_json::Value]) -> Vec<TelemetryTickSample> {
    let record = write_local_watch_job(root, "RUNNING", None);
    let metrics_dir = runtime_job_root_for_record(&record).join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let lines: String = rows.iter().map(|row| format!("{row}\n")).collect();
    fs::write(metrics_dir.join("gpu.jsonl"), lines).expect("gpu.jsonl");
    let mut history = Vec::new();
    for sample in SamplerTail::new(record).poll(true) {
        push_telemetry_sample(&mut history, sample);
    }
    history
}

#[test]
fn quality_overlay_names_the_lagging_gpu_by_node_and_index_and_never_by_uuid() {
    // Two nodes of four GPUs as the sampler writes them, with an index and
    // a UUID in every row. GPU 2 of the second node lags.
    let mut rows = Vec::new();
    for tick in 0..24_u64 {
        let at = format!("2026-01-10T10:{:02}:{:02}Z", tick * 5 / 60, tick * 5 % 60);
        for (node_number, node) in ["haicn0301", "haicn0302"].into_iter().enumerate() {
            for index in 0..4_u64 {
                let lagging = node == "haicn0302" && index == 2;
                rows.push(serde_json::json!({
                    "sampled_at": at,
                    "node": node,
                    "index": index.to_string(),
                    "uuid": format!("GPU-{node_number}{index}3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f"),
                    "utilization_gpu": if lagging { "58" } else { "89" },
                }));
            }
        }
    }
    let tmp = tempfile::tempdir().expect("tmpdir");
    let history = seeded_gpu_history(tmp.path(), &rows);
    assert_eq!(history.len(), 24);
    // The shared key (the UUID) identifies the device; people read its
    // display name.
    assert_eq!(
        history[0].devices[6],
        TickDevice {
            node: "haicn0302".into(),
            device: "GPU-123c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f".into(),
            name: "GPU 2".into(),
            index: Some(2),
            util_pct: 58.0,
        }
    );

    let mut model = telemetry_model();
    model.telemetry.history = history;
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    with_live_findings(&mut model);
    let frame = render_watch_frame(&model, 160, 45);
    assert_frame_fits(&frame, 160, 45);
    let lines = canonical_frame_lines(&frame);
    let title = lines
        .iter()
        .position(|line| line.contains("Uneven GPU utilization"))
        .unwrap_or_else(|| panic!("no uneven-utilization finding in\n{}", lines.join("\n")));
    // With room to spare the full summary wraps under its title.
    let top = anchor_line(&lines, " Data Quality & Patterns ");
    let summary = (title + 1 - top..lines.len() - top)
        .map(|offset| boxed_line(&lines, top, offset))
        .take_while(|line| !line.is_empty() && !line.starts_with('\u{25b2}'))
        .collect::<Vec<_>>()
        .join(" ");
    assert!(
        summary.starts_with("haicn0302 GPU 2 averages 58%, 31 pp below the median GPU (89%)"),
        "{summary}"
    );
    assert!(!summary.contains("GPU-"), "{summary}");
    assert!(!summary.contains("haicn0302/"), "{summary}");

    // At 80 columns the finding takes its one-line form.
    let narrow = canonical_frame_lines(&render_watch_frame(&model, 80, 40)).join("\n");
    assert!(
        narrow.contains("haicn0302 GPU 2 runs 31 pp below median"),
        "{narrow}"
    );
}

#[test]
fn tick_devices_take_the_shared_key_and_name_and_live_refreshes_add_no_devices() {
    let row = |fields: serde_json::Value| {
        let mut row = serde_json::json!({
            "sampled_at": "2026-01-10T10:00:00Z", "node": "n1", "utilization_gpu": "80",
        });
        row.as_object_mut()
            .expect("object")
            .extend(fields.as_object().expect("object").clone());
        row
    };
    let tmp = tempfile::tempdir().expect("tmpdir");
    let history = seeded_gpu_history(
        tmp.path(),
        &[
            row(serde_json::json!({ "uuid": "GPU-5d3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f" })),
            // Neither an index nor a UUID: the shared key `gpu:0`.
            row(serde_json::json!({})),
            row(serde_json::json!({ "index": "10", "uuid": "GPU-0a1b2c3d" })),
        ],
    );
    assert_eq!(history.len(), 1);
    let named: Vec<(&str, &str, Option<u64>)> = history[0]
        .devices
        .iter()
        .map(|device| (device.device.as_str(), device.name.as_str(), device.index))
        .collect();
    assert_eq!(
        named,
        [
            (
                "GPU-5d3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f",
                "GPU-5d3c2a1b-7f4e-4d6a-9b1c-0a1b2c3d4e5f",
                None
            ),
            ("gpu:0", "GPU 0", None),
            ("GPU-0a1b2c3d", "GPU 10", Some(10)),
        ]
    );
    // Merging buckets keeps each device's name.
    assert_eq!(
        merge_tick_samples(&history[0], &history[0]).devices,
        history[0].devices
    );

    // A live refresh carries one mean per node, which is no single GPU: it
    // adds no device to the history.
    let live = WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        ..WatchTelemetry::default()
    }
    .to_tick_sample();
    assert!(live.devices.is_empty(), "{:?}", live.devices);
}

#[test]
fn seeded_history_and_live_refreshes_name_a_real_gpu_and_never_all_gpus() {
    // Sampler rows for two nodes of four GPUs; GPU 2 of the second node
    // lags. Live refreshes (per-node means from `sstat`-era stats) arrive
    // in between, as they do while the watch runs.
    let mut rows = Vec::new();
    for tick in 0..24_u64 {
        let at = format!("2026-01-10T10:{:02}:{:02}Z", tick * 5 / 60, tick * 5 % 60);
        for node in ["haicn0301", "haicn0302"] {
            for index in 0..4_u64 {
                let lagging = node == "haicn0302" && index == 2;
                rows.push(serde_json::json!({
                    "sampled_at": at,
                    "node": node,
                    "index": index.to_string(),
                    "utilization_gpu": if lagging { "40" } else { "90" },
                }));
            }
        }
    }
    let tmp = tempfile::tempdir().expect("tmpdir");
    let mut history = seeded_gpu_history(tmp.path(), &rows);
    let first = history[0].at.expect("first tick");
    let refresh = WatchTelemetry {
        gpu_nodes: vec![
            GpuNodeSummary {
                avg_utilization_gpu: Some(90.0),
                ..gpu_nodes()[0].clone()
            },
            GpuNodeSummary {
                node: Some("haicn0302".into()),
                avg_utilization_gpu: Some(77.5),
                ..gpu_nodes()[1].clone()
            },
        ],
        ..WatchTelemetry::default()
    };
    for offset in 1..=6_u64 {
        let mut sample = refresh.to_tick_sample();
        sample.at = Some(first + 120 + offset * 5);
        push_telemetry_sample(&mut history, sample);
    }
    let findings = live_pattern_findings(&history, Some(5), Some(first), &[]);
    let uneven = findings
        .iter()
        .find(|finding| finding.id == "gpu_imbalance")
        .unwrap_or_else(|| panic!("no uneven-GPU finding in {findings:#?}"));
    assert!(
        uneven.summary.contains("haicn0302 GPU 2"),
        "{}",
        uneven.summary
    );
    for finding in &findings {
        assert!(!finding.summary.contains("all GPUs"), "{}", finding.summary);
        assert!(
            !finding.short_summary.contains("all GPUs"),
            "{}",
            finding.short_summary
        );
    }
}

#[test]
fn narrow_footers_keep_quit_visible_and_drop_keycaps_by_priority() {
    let model = sample_watch_model();
    let footer = |width: usize| {
        canonical_frame_lines(&render_watch_frame(&model, width, 24))
            .last()
            .cloned()
            .unwrap_or_default()
    };
    let at_80 = footer(80);
    assert!(
        at_80.starts_with("↑↓ svc  Tab pane  D dag  F files"),
        "{at_80}"
    );
    assert!(at_80.ends_with("? help  q detach"), "{at_80}");
    let at_40 = footer(40);
    assert!(at_40.starts_with("↑↓ svc  Tab pane"), "{at_40}");
    assert!(at_40.ends_with("? help  q detach"), "{at_40}");
    // Too narrow to pin anything: quit comes first so it is never cut off.
    let at_30 = footer(30);
    assert!(at_30.starts_with("q detach  Tab pane  ? help"), "{at_30}");
}

#[cfg(unix)]
#[test]
fn hangup_terminate_and_a_closed_terminal_end_the_watch_with_their_exit_status() {
    assert_eq!(exit_status_for_signal(libc::SIGHUP), Some(129));
    assert_eq!(exit_status_for_signal(libc::SIGTERM), Some(143));
    // SIGINT keeps its own path: it is re-raised, it has no status here.
    assert_eq!(exit_status_for_signal(libc::SIGINT), None);

    let pending = |signum: libc::c_int| signal_bit(signum);
    assert_eq!(exit_request(0, false), None);
    assert_eq!(exit_request(pending(libc::SIGINT), false), None);
    assert_eq!(
        exit_request(pending(libc::SIGTERM), false),
        Some(libc::SIGTERM)
    );
    assert_eq!(
        exit_request(pending(libc::SIGHUP), false),
        Some(libc::SIGHUP)
    );
    // A terminal that hung up counts as SIGHUP, and a pending signal keeps
    // its own status.
    assert_eq!(exit_request(0, true), Some(libc::SIGHUP));
    assert_eq!(
        exit_request(pending(libc::SIGINT), true),
        Some(libc::SIGHUP)
    );
    assert_eq!(
        exit_request(pending(libc::SIGTERM), true),
        Some(libc::SIGTERM)
    );
    // Bitmask: SIGINT + SIGTERM never drops SIGTERM, and clearing SIGINT
    // leaves SIGTERM intact.
    let combined = pending(libc::SIGINT) | pending(libc::SIGTERM);
    assert_eq!(exit_request(combined, false), Some(libc::SIGTERM));
    assert_eq!(
        signal_from_mask(clear_interrupt_bit(combined)),
        Some(libc::SIGTERM)
    );
    assert_eq!(clear_interrupt_bit(pending(libc::SIGINT)), 0);
}

#[test]
fn sampler_tail_hands_out_each_complete_tick_once_and_restarts_on_truncation_and_requeue() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let job_root = runtime_job_root_for_record(&record);
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let gpu = |second: u64, util: u32| {
        format!(
            "{{\"sampled_at\":\"2026-12-10T10:00:{second:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"{util}\"}}\n"
        )
    };
    let coverage = |second: u64| {
        format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1}}\n",
            start + second
        )
    };
    let ticks = |samples: Vec<TelemetryTickSample>| {
        samples
            .iter()
            .map(|sample| (sample.at.unwrap_or(0) - start, sample.gpu_util_pct))
            .collect::<Vec<_>>()
    };
    let append = |path: &Path, text: &str| {
        let mut file = fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("open for append");
        std::io::Write::write_all(&mut file, text.as_bytes()).expect("append");
    };

    // Tick 0 is complete; the data row of tick 5 is still being written.
    let first = job_root.join("attempts").join("0").join("metrics");
    fs::create_dir_all(&first).expect("attempt 0 metrics");
    let partial = gpu(5, 60);
    fs::write(
        first.join("gpu.jsonl"),
        format!("{}{}", gpu(0, 50), partial.trim_end()),
    )
    .expect("gpu.jsonl");
    fs::write(first.join("coverage.jsonl"), coverage(0)).expect("coverage.jsonl");
    let mut tail = SamplerTail::new(record.clone());
    assert_eq!(ticks(tail.poll(false)), [(0, Some(50.0))]);

    // The unterminated line was not consumed: once it ends and its coverage
    // row follows, tick 5 is handed out, and only once.
    append(&first.join("gpu.jsonl"), "\n");
    append(&first.join("coverage.jsonl"), &coverage(5));
    assert_eq!(ticks(tail.poll(false)), [(5, Some(60.0))]);
    assert!(tail.poll(false).is_empty());

    // A truncated file starts the reader over; ticks already handed out stay
    // handed out.
    fs::write(first.join("gpu.jsonl"), gpu(10, 70)).expect("truncated gpu.jsonl");
    fs::write(first.join("coverage.jsonl"), coverage(10)).expect("truncated coverage.jsonl");
    assert_eq!(ticks(tail.poll(false)), [(10, Some(70.0))]);

    // A requeue attempt writes into its own directory: the reader follows
    // it and skips rows of ticks it already handed out.
    let second = job_root.join("attempts").join("1").join("metrics");
    fs::create_dir_all(&second).expect("attempt 1 metrics");
    fs::write(
        second.join("gpu.jsonl"),
        format!("{}{}", gpu(5, 99), gpu(15, 80)),
    )
    .expect("gpu.jsonl");
    fs::write(
        second.join("coverage.jsonl"),
        format!("{}{}", coverage(5), coverage(15)),
    )
    .expect("coverage.jsonl");
    assert_eq!(ticks(tail.poll(false)), [(15, Some(80.0))]);
    assert!(tail.poll(true).is_empty());
}

#[test]
fn sampler_tail_summarizes_gpu_nodes_for_the_newest_tick_of_a_poll_only() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&metrics).expect("metrics");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let (mut gpu, mut coverage) = (String::new(), String::new());
    for (second, util) in [(0u64, 50u32), (5, 60)] {
        for (node, index) in [("n1", "0"), ("n1", "1"), ("n2", "0")] {
            gpu.push_str(&format!(
                "{{\"sampled_at\":\"2026-12-10T10:00:{second:02}Z\",\"node\":\"{node}\",\"index\":\"{index}\",\"utilization_gpu\":\"{util}\",\"memory_used_mib\":\"1000\",\"memory_total_mib\":\"80000\",\"power_draw_w\":\"200\"}}\n"
            ));
        }
        coverage.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2}}\n",
            start + second
        ));
    }
    fs::write(metrics.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), coverage).expect("coverage.jsonl");

    let ticks = SamplerTail::new(record).poll(false);
    assert_eq!(ticks.len(), 2);
    assert!(ticks[0].gpu_nodes.is_empty(), "only the newest tick");
    let nodes = ticks[1]
        .gpu_nodes
        .iter()
        .map(|node| {
            (
                node.node.as_deref(),
                node.gpu_count,
                node.avg_utilization_gpu,
                node.power_draw_w,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        nodes,
        [
            (Some("n1"), 2, Some(60.0), Some(400.0)),
            (Some("n2"), 1, Some(60.0), Some(200.0)),
        ]
    );
}

#[test]
fn t_cycles_the_telemetry_window_and_the_panel_title_and_ruler_name_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Each press moves on and says where it is.
    for (presses, label) in [(1, "last 15 min"), (2, "last 5 min"), (3, "whole run")] {
        let run = WatchHarness::new(local_snapshot(tmpdir.path())).run(vec![
            normal(
                WatchKey::CycleTelemetryWindow
            );
            presses
        ]);
        let notice = format!("telemetry window: {label}");
        assert!(
            run.last_frame().iter().any(|line| line.contains(&notice)),
            "{notice}: {:#?}",
            run.last_frame()
        );
    }

    let mut model = telemetry_model();
    model.now = 10_450;
    let title_and_ruler = |model: &WatchModel| {
        let lines = canonical_frame_lines(&render_watch_frame(model, 120, 30));
        let title = lines[anchor_line(&lines, " Telemetry ")].clone();
        let ruler = panel_cells(&lines[anchor_line(&lines, "now · p95 · peak")])[0].clone();
        (title, ruler.trim_end().to_string())
    };
    let (title, ruler) = title_and_ruler(&model);
    assert!(title.contains("Telemetry · whole run · "), "{title}");
    assert!(ruler.contains("+0:00"), "{ruler}");
    // A window counts back from now; the run so far is shorter than 15 min.
    model.telemetry.window = TelemetryWindow::Last15Min;
    let (title, ruler) = title_and_ruler(&model);
    assert!(title.contains("Telemetry · last 15 min · "), "{title}");
    assert!(
        ruler.contains(" -7:30") && ruler.ends_with("now"),
        "{ruler}"
    );
    model.telemetry.window = TelemetryWindow::Last5Min;
    let (title, ruler) = title_and_ruler(&model);
    assert!(title.contains("Telemetry · last 5 min · "), "{title}");
    assert!(
        ruler.contains(" -5:00") && ruler.ends_with("now"),
        "{ruler}"
    );
}

#[test]
fn node_columns_keep_the_end_of_long_node_names() {
    assert_eq!(node_column_width(["n1"].into_iter()), NODE_COLUMN_MIN_WIDTH);
    assert_eq!(NODE_COLUMN_MAX_WIDTH, 14);
    assert_eq!(node_column_width(["haicore-gpu-node-0312"].into_iter()), 14);
    let mut model = sample_watch_model();
    model.snapshot.services[0].nodelist = Some("haicore-gpu-node-0312".into());
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    // The distinguishing tail survives, the shared prefix goes.
    assert!(text.contains("\u{2026}gpu-node-0312"), "{text}");
}

#[test]
fn services_waiting_on_a_dependency_read_wait_in_rows_detail_and_counts() {
    let mut model = graph_model();
    // db runs but is not healthy yet; api needs it healthy and worker needs
    // api started, so neither has been launched.
    {
        let db = &mut model.snapshot.services[0];
        db.status = Some("starting".into());
        db.healthy = None;
        db.ready_at = None;
    }
    for service in &mut model.snapshot.services[1..] {
        service.status = Some("starting".into());
        service.started_at = None;
        service.ready_at = None;
        service.launcher_pid = None;
        service.healthy = None;
        service.last_exit_code = None;
        service.finished_at = None;
        service.completed_successfully = None;
    }
    let lines = canonical_frame_lines(&render_watch_frame(&model, 160, 40));
    let text = lines.join("\n");
    // A waiting service is never also counted as starting.
    assert!(
        text.contains("1 of 3 starting: db · api waiting for db (+1 more waiting)"),
        "{text}"
    );
    let row = |name: &str| {
        lines
            .iter()
            .filter(|line| line.starts_with("| "))
            .map(|line| panel_cells(line)[0].clone())
            .find(|cell| {
                cell.chars().nth(1).is_some_and(|ch| ch.is_ascii_digit())
                    && cell.contains(&format!(" {name} "))
            })
            .unwrap_or_default()
    };
    assert!(row("db").contains("START"), "{}", row("db"));
    assert!(row("api").contains("WAIT"), "{}", row("api"));
    assert!(row("worker").contains("WAIT"), "{}", row("worker"));
    // The counts read the same labels as the rows.
    let frame_model = WatchFrameModel::from(&model);
    assert_eq!(
        factual_service_counts(&frame_model, &Glyphs::for_style(&model.style)),
        "\u{2713} 1 starting · 2 waiting"
    );

    // The detail under the table and the full-screen detail say what for.
    model.selected_index = 1;
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(text.contains("needs  waiting for db"), "{text}");
    model.overlays.body_view = BodyView::ServiceDetail;
    let text = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(text.contains("[ api ]  WAIT"), "{text}");
    assert!(text.contains("status      waiting for db"), "{text}");
}

#[test]
fn cpu_only_jobs_chart_cpu_per_node_and_no_gpu_rows() {
    let mut model = sample_watch_model();
    model.telemetry.gpu_requested = Some(false);
    model.telemetry.current = Some(WatchTelemetry {
        interval_seconds: Some(5),
        expected_nodes: 2,
        cpu_util_pct: Some(40.0),
        ..WatchTelemetry::default()
    });
    model.telemetry.history = (0..60u64)
        .map(|index| TelemetryTickSample {
            at: Some(10_000 + index * 5),
            cpu_util_pct: Some(40.0),
            cpu_nodes: vec![("devn01".into(), 30.0), ("devn02".into(), 50.0)],
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        })
        .collect();
    model.now = 10_300;
    let frame = render_watch_frame(&model, 120, 30);
    assert_frame_fits(&frame, 120, 30);
    let lines = canonical_frame_lines(&frame);
    let cpu = panel_cells(&lines[anchor_line(&lines, "CPU %  ")])[0].clone();
    assert!(cpu.contains("40% · 40% · 40%"), "{cpu}");
    let first = panel_cells(&lines[anchor_line(&lines, "devn01 ")])[0].clone();
    assert!(first.contains("30% · 30% · 30%"), "{first}");
    anchor_line(&lines, "devn02 ");
    anchor_line(&lines, "NODES  ");
    let text = lines.join("\n");
    for absent in ["GPU %", "VRAM ", "POWER ", "GPU per node"] {
        assert!(
            !text.contains(absent),
            "{absent} in a CPU-only frame:\n{text}"
        );
    }
}

#[test]
fn statistics_column_grows_to_its_widest_entry_instead_of_cutting_it() {
    let mut model = telemetry_model();
    for (index, sample) in model.telemetry.history.iter_mut().enumerate() {
        if sample.gpu_util_pct.is_some() {
            sample.power_w = Some(2_500.0 + index as f64);
            sample.power_limit_w = Some(5_600.0);
        }
    }
    let observed = model
        .telemetry
        .history
        .iter()
        .filter_map(|sample| sample.power_w)
        .collect::<Vec<_>>();
    let p95 = percentile_linear(&observed, 95.0).expect("p95");
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let power = panel_cells(&lines[anchor_line(&lines, "POWER  ")])[0].clone();
    assert!(
        power.contains(&format!("2589W · {p95:.0}W · 2589W ")),
        "{power}"
    );
    assert!(!power.contains('\u{2026}'), "{power}");
}

#[test]
fn walltime_past_the_limit_says_by_how_much_and_never_zero_left() {
    let mut model = sample_watch_model();
    model.walltime_progress = Some(WalltimeProgress {
        original: "00:10:00".into(),
        elapsed_seconds: 600,
        total_seconds: 600,
        remaining_seconds: 0,
    });
    model.snapshot.job_started_at_unix = Some(1_000);
    model.now = 1_000 + 600 + 125;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        lines[1].starts_with("WALL ▄▄▄▄▄▄▄▄ 100% · over by 2m 05s"),
        "{}",
        lines[1]
    );
    // Full chrome already renders the overrun gauge on Row 1, so Row 2 does
    // not repeat it (keeping telemetry warnings & service counts visible).
    assert!(
        !lines[2].contains("walltime 100%"),
        "full chrome should not duplicate overrun walltime on row 2: {}",
        lines[2]
    );
    let text = lines.join("\n");
    assert!(
        !text.contains("00:00:00 left") && !text.contains("0s left"),
        "{text}"
    );
    // Compact chrome (< 12 rows, no Row 1 gauge) still surfaces the overrun
    // warning on the attention row.
    let compact = canonical_frame_lines(&render_watch_frame(&model, 120, 10));
    assert!(
        compact[1].contains("walltime 100% · over the limit by 2m 05s"),
        "{}",
        compact[1]
    );
}

#[test]
fn a_recovered_telemetry_gap_warns_only_once_the_run_is_over() {
    let summary = |observed: u32, currently_degraded: bool| CollectorCoverageSummary {
        collector: "gpu".into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: observed,
            degraded: true,
            currently_degraded: Some(currently_degraded),
            degraded_ticks: Some(27),
            reason: None,
        },
    };
    // Recovered: no current problem while the job runs, the full warning
    // once it is over.
    let recovered = [summary(2, false)];
    assert!(collector_warnings(&recovered, true).is_empty());
    let finished = collector_warnings(&recovered, false);
    assert_eq!(finished.len(), 1, "{finished:?}");
    assert!(finished[0].contains("interrupted earlier"), "{finished:?}");
    // Incomplete right now: warned while running, too.
    let incomplete = [summary(1, true)];
    let live = collector_warnings(&incomplete, true);
    assert_eq!(live.len(), 1, "{live:?}");
    for warning in live.iter().chain(&finished) {
        assert!(!warning.to_lowercase().contains("coverage"), "{warning}");
    }
}

#[test]
fn attention_rows_colour_their_glyph_and_keep_the_text_plain() {
    let mut model = sample_watch_model();
    model.style = StyleContext::for_test(true, true);
    model.snapshot.services[1].status = Some("failed".into());
    model.snapshot.services[1].last_exit_code = Some(137);
    let frame = render_watch_frame(&model, 120, 30);
    let row = frame.lines().nth(2).expect("attention row");
    let plain = strip_ansi_for_snapshot(row);
    assert!(
        plain.contains("1 of 2 failing: worker (exit 137)"),
        "{plain}"
    );
    // The glyph carries the colour; the words after it carry none.
    let text_start = row.find("1 of 2 failing").expect("text");
    let text_end = row.find("(exit 137)").expect("text");
    assert!(row[..text_start].contains("\x1b[31m"), "{row:?}");
    assert!(!row[text_start..text_end].contains("\x1b[3"), "{row:?}");

    // Nearly full GPU memory gets a glyph; the numbers stay plain.
    let g = Glyphs::for_style(&model.style);
    let full = memory_usage_text(&model.style, 94, "603/640 GiB", &g);
    assert_eq!(strip_ansi_for_snapshot(&full), "\u{25b2} 603/640 GiB");
    let text_start = full.find("603").expect("text");
    assert!(full[..text_start].contains("\x1b[31m"), "{full:?}");
    assert!(!full[text_start..].contains("\x1b[3"), "{full:?}");
    assert_eq!(
        memory_usage_text(&model.style, 89, "570/640 GiB", &g),
        "570/640 GiB"
    );

    // So does the status line's refresh error.
    model.status.error_banner = Some("state.json is unreadable".into());
    let frame = render_watch_frame(&model, 120, 30);
    let banner = frame
        .lines()
        .find(|line| line.contains("showing last known state"))
        .expect("status line");
    let text_start = banner.find("state.json").expect("text");
    assert!(banner[..text_start].contains("\x1b[31m"), "{banner:?}");
    assert!(!banner[text_start..].contains("\x1b[3"), "{banner:?}");
}

#[test]
fn live_findings_use_the_default_idle_threshold_and_skip_declared_idle_phases() {
    // Ten idle minutes (4% is below the shared default threshold), then load.
    let history = (0..240u64)
        .map(|index| TelemetryTickSample {
            at: Some(10_000 + index * 5),
            gpu_util_pct: Some(if index < 120 { 4.0 } else { 95.0 }),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        })
        .collect::<Vec<_>>();
    const { assert!(4.0 < DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT) };
    let ids = |declared: &[PhaseInterval]| {
        live_pattern_findings(&history, Some(5), Some(10_000), declared)
            .into_iter()
            .map(|finding| finding.id)
            .collect::<Vec<_>>()
    };
    assert!(
        ids(&[]).iter().any(|id| id == "startup_idle"),
        "{:?}",
        ids(&[])
    );
    // A phase that declares its GPUs idle (weights loading) is no finding.
    let loading = PhaseInterval {
        name: "stage_weights".into(),
        track: "main".into(),
        start_unix: 10_000,
        end_unix: 10_600,
        expect_idle_gpu: true,
        expect_idle_cpu: false,
    };
    let declared = ids(std::slice::from_ref(&loading));
    assert!(
        !declared.iter().any(|id| id == "startup_idle"),
        "{declared:?}"
    );
}

#[test]
fn whole_run_peaks_stay_exact_after_ticks_are_merged_into_buckets() {
    let raw = |index: u64, util: f64| TelemetryTickSample {
        at: Some(10_000 + index * 5),
        gpu_util_pct: Some(util),
        cpu_util_pct: Some(40.0),
        nodes_reporting: 2,
        nodes_expected: 2,
        ..TelemetryTickSample::default()
    };
    let mut history = Vec::new();
    for index in 0..1_000u64 {
        push_telemetry_sample(
            &mut history,
            raw(index, if index == 333 { 100.0 } else { 20.0 }),
        );
    }
    // The one-tick spike is averaged away in its bucket's mean ...
    assert!(
        history
            .iter()
            .all(|bucket| bucket.gpu_util_pct.is_some_and(|util| util < 100.0))
    );
    let mut model = telemetry_model();
    model.telemetry.history = history;
    model.telemetry.recent = vec![raw(999, 20.0)];
    model.now = 10_000 + 1_000 * 5;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let gpu = panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0].clone();
    // ... but the peak is the tick's, and never below the newest reading.
    assert!(gpu.contains(" 20% · 20% · 100%"), "{gpu}");
}

#[test]
fn live_header_node_rows_and_panel_read_the_same_newest_tick() {
    let mut model = sample_watch_model();
    // The service runs on both nodes, so its detail lists GPU rows for each.
    let selected = model.selected_index;
    model.snapshot.services[selected].nodelist = Some("node[01-02]".into());
    // The last stats refresh, at t=1000: node01 80 %, node02 50 %, so the
    // fleet reads 60 %, 400/1500 W and CPU 55 %.
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        cpu_util_pct: Some(55.0),
        sampled_at: Some(1_000),
        expected_nodes: 2,
        ..WatchTelemetry::default()
    });
    // The newest sampler tick, 5 s later: node01 20 %, node02 38.75 %, so the
    // fleet mean over six GPUs is 32.5 %. Power (900.5 W) and CPU (12.5 %)
    // are halves too: every place must round them alike (`{:.0}` alone
    // rounds halves to even).
    let mut tick_nodes = gpu_nodes();
    tick_nodes[0].avg_utilization_gpu = Some(20.0);
    tick_nodes[0].power_draw_w = Some(300.0);
    tick_nodes[1].avg_utilization_gpu = Some(38.75);
    tick_nodes[1].power_draw_w = Some(600.5);
    let newer = TelemetryTickSample {
        at: Some(1_005),
        gpu_util_pct: Some(32.5),
        vram_pct: Some(4_000.0 * 100.0 / 120_000.0),
        vram_used_mib: Some(4_000.0),
        vram_total_mib: Some(120_000.0),
        power_w: Some(900.5),
        power_limit_w: Some(1_500.0),
        cpu_util_pct: Some(12.5),
        nodes_reporting: 2,
        nodes_expected: 2,
        gpu_nodes: tick_nodes,
        ..TelemetryTickSample::default()
    };
    let frame = |model: &WatchModel| canonical_frame_lines(&render_watch_frame(model, 150, 46));
    let header = |lines: &[String]| {
        lines
            .iter()
            .find(|line| line.starts_with("WALL"))
            .expect("gauge row")
            .clone()
    };
    let node_row = |lines: &[String], node: &str| {
        lines
            .iter()
            .find(|line| line.contains(&format!("{node} ")) && line.contains('×'))
            .unwrap_or_else(|| panic!("{node} row:\n{}", lines.join("\n")))
            .clone()
    };

    // A newer tick with every node reporting: header, node rows and panel
    // all read it.
    model.telemetry.recent = vec![newer.clone()];
    let lines = frame(&model);
    let row = header(&lines);
    assert!(row.contains(" 33% · "), "{row}");
    assert!(row.contains("901/1500W"), "{row}");
    assert!(row.contains("CPU 13%"), "{row}");
    assert!(!row.contains("60%"), "{row}");
    assert!(node_row(&lines, "node01").contains("20%"), "{lines:#?}");
    assert!(node_row(&lines, "node02").contains("39%"), "{lines:#?}");
    assert!(node_row(&lines, "node02").contains("601 W"), "{lines:#?}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 33% · "), "{panel}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "POWER  ")])[0];
    assert!(panel.contains(" 901W · "), "{panel}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "CPU %  ")])[0];
    assert!(panel.contains(" 13% · "), "{panel}");

    // A partial tick has no fleet sums: the frame keeps the refresh for BOTH
    // header and telemetry panel `now`.
    model.telemetry.recent = vec![TelemetryTickSample {
        nodes_reporting: 1,
        degraded_or_missing: true,
        power_w: None,
        vram_used_mib: None,
        ..newer.clone()
    }];
    let lines = frame(&model);
    let row = header(&lines);
    assert!(row.contains(" 60% "), "{row}");
    assert!(row.contains("400/1500W"), "{row}");
    assert!(row.contains("CPU 55%"), "{row}");
    assert!(node_row(&lines, "node02").contains("50%"), "{lines:#?}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 60% · "), "{panel}");

    // An older tick than the refresh: the refresh is the newer reading in both
    // the header and telemetry panel `now`.
    model.telemetry.recent = vec![TelemetryTickSample {
        at: Some(995),
        ..newer.clone()
    }];
    let lines = frame(&model);
    assert!(header(&lines).contains(" 60% "));
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 60% · "), "{panel}");

    // A tick without per-node rows never wipes the refresh's GPU rows, and
    // header + panel agree on the refresh.
    model.telemetry.recent = vec![TelemetryTickSample {
        gpu_nodes: Vec::new(),
        ..newer
    }];
    let lines = frame(&model);
    assert!(header(&lines).contains(" 60% "));
    assert!(node_row(&lines, "node02").contains("50%"), "{lines:#?}");
    let panel = &panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0];
    assert!(panel.contains(" 60% · "), "{panel}");
}

#[test]
fn collector_reasons_wrap_under_their_status_instead_of_running_off_the_box() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        expected_nodes: 2,
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(654),
                reason: Some("node_timeout: no sample from haicn0215 within 5s".into()),
            },
        }],
        ..WatchTelemetry::default()
    });
    model.overlays.active_overlay = ActiveOverlay::Evidence;
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    let lines = canonical_frame_lines(&frame);
    let status = anchor_line(&lines, " gpu   ");
    assert!(
        lines[status].contains("incomplete now · nodes 1/2 · 654 degraded ticks"),
        "{}",
        lines[status]
    );
    assert!(!lines[status].contains("node_timeout"), "{}", lines[status]);
    assert!(
        lines[status + 1].contains("node_timeout: no sample from haicn0215"),
        "{}",
        lines.join("\n")
    );
    // At full width the reason stays on the status row.
    let wide = canonical_frame_lines(&render_watch_frame(&model, 160, 40)).join("\n");
    assert!(
        wide.contains("654 degraded ticks · node_timeout: no sample from haicn0215 within 5s"),
        "{wide}"
    );
}

#[test]
fn live_cpu_coverage_ignores_an_unavailable_gpu_collector_but_keeps_real_outages() {
    let tmp = tempfile::tempdir().unwrap();
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record).join("attempts/0/metrics");
    fs::create_dir_all(&metrics).unwrap();
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").unwrap();
    let mut coverage = String::new();
    let mut cpu = Vec::new();
    for offset in [0, 5, 10] {
        for (collector, observed) in [("gpu", 0), ("cpu", 1)] {
            coverage.push_str(&format!(
                "{{\"ts\":{},\"collector\":\"{collector}\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":{observed}}}\n",
                start + offset
            ));
        }
        // A coverage-only positive CPU event must not create a phantom gap.
        if offset < 10 {
            cpu.extend_from_slice(format!(
                "{{\"sampled_at\":\"2026-12-10T10:00:{offset:02}Z\",\"node\":\"n1\",\"cpu_util_pct\":45}}\n"
            ).as_bytes());
        }
        if offset == 0 {
            // Lossy conversion of invalid UTF-8 would turn this into a valid
            // row and contaminate the CPU average.
            cpu.extend_from_slice(b"{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"\xff\",\"cpu_util_pct\":99}\n");
        }
    }
    fs::write(metrics.join("coverage.jsonl"), &coverage).unwrap();
    fs::write(metrics.join("cpu.jsonl"), cpu).unwrap();
    let mut tail = SamplerTail::new(record.clone());
    let ticks = tail.poll(false);
    assert_eq!(ticks.len(), 2);
    assert!(
        ticks
            .iter()
            .all(|t| t.cpu_util_pct == Some(45.0) && !t.is_partial())
    );
    assert_eq!(live_uptime(&ticks, 5).unwrap().percent, 100.0);
    assert!(tail.poll(false).is_empty());

    let collector = |name: &str, observed| CollectorCoverageSummary {
        collector: name.into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 1,
            observed_nodes: observed,
            degraded: observed == 0,
            currently_degraded: None,
            degraded_ticks: None,
            reason: None,
        },
    };
    let mut model = sample_watch_model();
    model.telemetry.history = ticks;
    model.telemetry.current = Some(WatchTelemetry {
        collector_coverages: vec![collector("gpu", 0), collector("cpu", 1)],
        cpu_util_pct: Some(45.0),
        ..WatchTelemetry::default()
    });
    model.snapshot.job_started_at_unix = Some(start);
    model.now = start + 5;
    let nodes = |model: &WatchModel| {
        telemetry_nodes_text(
            &WatchFrameModel::from(model),
            &Glyphs::for_style(&plain_style()),
        )
    };
    assert_eq!(nodes(&model), "1/1 · telemetry uptime 100%");
    assert!(
        !model
            .telemetry
            .current
            .as_ref()
            .unwrap()
            .to_tick_sample()
            .is_partial()
    );

    // The identical CPU stream must not mask a GPU outage in a GPU job.
    fs::write(metrics.join("gpu.jsonl"), "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"80\"}\n").unwrap();
    let coverage = coverage.replacen("\"observed_nodes\":0", "\"observed_nodes\":1", 1);
    fs::write(
        metrics.join("coverage.jsonl"),
        coverage
            .lines()
            .take(4)
            .map(|line| format!("{line}\n"))
            .collect::<String>(),
    )
    .unwrap();
    model.telemetry.history = SamplerTail::new(record).poll(false);
    assert_eq!(model.telemetry.history[1].nodes_reporting, 0);
    assert_eq!(nodes(&model), "0/1 · telemetry uptime 50%");
}

#[test]
fn sampler_tail_coalesces_staggered_ticks_skips_phantom_coverage_and_bounds_lag() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&metrics).expect("metrics");
    fs::write(
        metrics.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[]}"#,
    )
    .expect("meta.json");

    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let ts_str = |offset: u64| format!("2026-12-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
    let gpu_line = |offset: u64, node: &str, util: u32| {
        format!(
            "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"utilization_gpu\":\"{util}\"}}\n",
            ts_str(offset)
        )
    };
    let cpu_line = |offset: u64, node: &str, util: f64| {
        format!(
            "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"cpu_util_pct\":{util}}}\n",
            ts_str(offset)
        )
    };
    let cov_line = |offset: u64, collector: &str, obs: u32, exp: u32| {
        format!(
            "{{\"ts\":{},\"collector\":\"{collector}\",\"scope\":\"allocation\",\"expected_nodes\":{exp},\"observed_nodes\":{obs}}}\n",
            start + offset
        )
    };

    // Cycle 0: GPU at t=0 (staggered across n1 at t=0, n2 at t=1), CPU at t=1,
    // coverage at t=2 (within interval/2 = 2s).
    // Stray coverage-only row at t=8 with observed_nodes=2 (must NOT emit a gap).
    // Real outage at t=15 with observed_nodes=0 (MUST emit a gap tick).
    // Stalled coverage: GPU rows at t=20 and t=35 with no coverage -> lag > 2*5=10s
    // forces t=20 to emit as incomplete rather than pinning pending indefinitely.
    fs::write(
        metrics.join("gpu.jsonl"),
        format!(
            "{}{}{}{}",
            gpu_line(0, "n1", 40),
            gpu_line(1, "n2", 60),
            gpu_line(20, "n1", 70),
            gpu_line(35, "n1", 80),
        ),
    )
    .expect("gpu.jsonl");
    fs::write(
        metrics.join("cpu.jsonl"),
        format!("{}{}", cpu_line(1, "n1", 30.0), cpu_line(1, "n2", 50.0)),
    )
    .expect("cpu.jsonl");
    fs::write(
        metrics.join("coverage.jsonl"),
        format!(
            "{}{}{}{}{}{}",
            cov_line(2, "gpu", 2, 2),
            cov_line(2, "cpu", 2, 2),
            cov_line(8, "gpu", 2, 2),
            cov_line(8, "cpu", 2, 2),
            cov_line(15, "gpu", 0, 2),
            cov_line(15, "cpu", 0, 2),
        ),
    )
    .expect("coverage.jsonl");

    let mut tail = SamplerTail::new(record);
    let emitted = tail.poll(false);
    let offsets: Vec<u64> = emitted
        .iter()
        .map(|sample| sample.at.expect("ts") - start)
        .collect();
    // t=0 coalesced, t=8 phantom skipped, t=15 outage emitted, t=20 emitted via lag bound.
    assert_eq!(offsets, vec![0, 15, 20], "{emitted:#?}");
    assert_eq!(emitted[0].gpu_util_pct, Some(50.0));
    assert_eq!(emitted[0].cpu_util_pct, Some(40.0));
    assert_eq!(emitted[0].nodes_reporting, 2);
    assert_eq!(emitted[0].nodes_expected, 2);
    assert!(!emitted[0].degraded_or_missing);

    assert!(emitted[1].is_gap(), "t=15 observed_nodes=0 must be a gap");
    assert_eq!(emitted[1].nodes_reporting, 0);
    assert_eq!(emitted[1].nodes_expected, 2);

    assert_eq!(emitted[2].gpu_util_pct, Some(70.0));
    assert!(
        emitted[2].degraded_or_missing,
        "lag-emitted tick without coverage must be marked incomplete"
    );
    assert_eq!(emitted[2].nodes_expected, 2);
}

#[test]
fn sampler_tail_flush_does_not_advance_last_emitted_past_unread_chunks() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "COMPLETED", None);
    let mut tail = SamplerTail::new(record);
    tail.gap_state.interval_seconds = 5;
    tail.collectors.insert("gpu".into());
    // Simulate a small coverage file already at EOF (ts=1020) while a >16 MiB
    // gpu.jsonl only finished its first chunk up to ts=1005 (`at_end = false`).
    tail.coverage.at_end = true;
    tail.coverage.newest_ts = Some(1020);
    tail.cpu.at_end = true;
    tail.gpu.at_end = false;
    tail.gpu.newest_ts = Some(1005);

    tail.pending
        .entry(1000)
        .or_default()
        .coverage
        .insert("gpu".into(), (1, 1));
    let gpu_row: GpuDeviceSampleRow = serde_json::from_str(
        r#"{"sampled_at":"2026-12-10T10:16:40Z","node":"n1","index":"0","utilization_gpu":"50"}"#,
    )
    .expect("gpu row");
    tail.pending.entry(1000).or_default().gpu_rows.push(gpu_row);
    tail.pending
        .entry(1010)
        .or_default()
        .coverage
        .insert("gpu".into(), (0, 1));
    tail.pending
        .entry(1020)
        .or_default()
        .coverage
        .insert("gpu".into(), (0, 1));

    // Even with `flush = true`, only ts=1000 (where gpu.newest_ts 1005 > 1000 + 2)
    // may emit; ts=1010 and ts=1020 must wait for the unread GPU chunk.
    let flushed = tail.take_complete(true);
    assert_eq!(flushed.len(), 1);
    assert_eq!(flushed[0].at, Some(1000));
    assert_eq!(tail.last_emitted, Some(1000));
    assert!(tail.pending.contains_key(&1010));
    assert!(tail.pending.contains_key(&1020));
}

#[test]
fn telemetry_panel_empty_window_hides_stale_now_and_finished_nodes_track_uses_coverage_windows() {
    // 1. Empty `last 5 min` window must never show stale 20-min-old `now = 95%`.
    let mut model = telemetry_model();
    model.telemetry.recent = vec![TelemetryTickSample {
        at: Some(10_445),
        gpu_util_pct: Some(95.0),
        cpu_util_pct: Some(80.0),
        nodes_reporting: 2,
        nodes_expected: 2,
        ..TelemetryTickSample::default()
    }];
    model.now = 11_700; // >20 min after 10_445
    model.telemetry.window = TelemetryWindow::Last5Min;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let gpu_row = panel_cells(&lines[anchor_line(&lines, "GPU %  ")])[0].clone();
    assert!(
        gpu_row.contains("— · — · —"),
        "empty last 5 min window must show —, not stale 95%: {gpu_row}"
    );
    assert!(!gpu_row.contains("95%"), "{gpu_row}");

    // 2. Live GPU-primary NODES track ignores staggered standalone CPU-only ticks
    //    within `< nominal_interval` so no phantom gap hatches appear.
    let mut staggered = sample_watch_model();
    staggered.now = 10_050;
    staggered.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        interval_seconds: Some(5),
        expected_nodes: 2,
        ..WatchTelemetry::default()
    });
    let mut hist = Vec::new();
    for step in 0..10u64 {
        let base = 10_000 + step * 5;
        hist.push(TelemetryTickSample {
            at: Some(base),
            gpu_util_pct: Some(75.0),
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        });
        hist.push(TelemetryTickSample {
            at: Some(base + 1),
            cpu_util_pct: Some(40.0),
            nodes_reporting: 2,
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        });
    }
    staggered.telemetry.history = hist;
    let lines = canonical_frame_lines(&render_watch_frame(&staggered, 120, 30));
    let track = waveform_of(&lines[anchor_line(&lines, "NODES  ")]);
    assert!(
        !track.contains('\u{2571}'),
        "staggered CPU-only tick 1s from GPU tick must not hatch NODES: {track}"
    );

    // 3. Finished-run NODES track derives directly from `coverage_windows`.
    let mut finished_model = sample_watch_model();
    finished_model.snapshot = completed(finished_model.snapshot);
    let t0 = 20_000u64;
    let run = FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(75.0),
            largest_gap_s: 30.0,
            unobserved_seconds: Some(30.0),
            interval_seconds: 5,
            sample_count: 18,
            observed_nodes: 2,
            expected_nodes: 2,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 5,
        gpu_util: Some(UtilizationSummary {
            mean: Some(80.0),
            p95: Some(90.0),
            max: Some(95.0),
            min: Some(60.0),
            sample_count: 18,
        }),
        cpu_util: None,
        energy_wh: Some(50.0),
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: vec![
            CoverageWindow {
                start_unix: t0,
                end_unix: t0 + 30,
                start_rel_s: 0.0,
                end_rel_s: 30.0,
                observed_fraction: 1.0,
                collector: "gpu".into(),
                scope: "allocation".into(),
                degraded: false,
                reason: None,
            },
            // Gap from t0+30..t0+60 (no window).
            CoverageWindow {
                start_unix: t0 + 60,
                end_unix: t0 + 90,
                start_rel_s: 60.0,
                end_rel_s: 90.0,
                observed_fraction: 0.5,
                collector: "gpu".into(),
                scope: "allocation".into(),
                degraded: true,
                reason: None,
            },
            CoverageWindow {
                start_unix: t0 + 90,
                end_unix: t0 + 120,
                start_rel_s: 90.0,
                end_rel_s: 120.0,
                observed_fraction: 1.0,
                collector: "gpu".into(),
                scope: "allocation".into(),
                degraded: false,
                reason: None,
            },
        ],
        wall_seconds: Some(120),
        t0_unix: t0,
        t_end_unix: t0 + 120,
        ticks: vec![
            TelemetryTickSample {
                at: Some(t0),
                gpu_util_pct: Some(80.0),
                ..TelemetryTickSample::default()
            },
            TelemetryTickSample {
                at: Some(t0 + 120),
                gpu_util_pct: Some(80.0),
                ..TelemetryTickSample::default()
            },
        ],
    };
    finished_model.telemetry.history = run.ticks.clone();
    finished_model.telemetry.finished = Some(run);
    let lines = canonical_frame_lines(&render_watch_frame(&finished_model, 120, 30));
    let track = waveform_of(&lines[anchor_line(&lines, "NODES  ")]);
    assert!(track.contains('\u{2500}'), "full coverage missing: {track}");
    assert!(track.contains('\u{2571}'), "gap window missing: {track}");
    assert!(
        track.contains('\u{2592}'),
        "partial window missing: {track}"
    );
}

#[test]
fn sanitize_plain_text_log_and_renderer_strip_all_unsafe_escapes_controls_and_bidi() {
    let bidi_all = "\u{202A}\u{202B}\u{202C}\u{202D}\u{202E}\u{2066}\u{2067}\u{2068}\u{2069}\u{200E}\u{200F}\u{061C}";
    let hostile = format!(
        "\x1b[31mred\x1b[0m\x1b[2J\x1b]52;c;ZXZpbA==\x07\x1b]0;title\x1b\\\x1bPdcs\x1b\\\x1b_apc\x1b\\\x1b7a\rb\nc\td\x00\u{85}{bidi_all}ok"
    );
    assert_eq!(sanitize_plain_text(&hostile), "reda b c dok");

    // Log lines keep SGR color codes but strip all 12 Bidi_Control chars.
    let log = format!("\x1b[32mhi{bidi_all}there\x1b[0m");
    assert_eq!(sanitize_log_line(&log), "\x1b[32mhithere\x1b[0m");

    // Defense-in-depth in truncate_cell: ONLY SGR passes through; OSC, 2-byte,
    // non-SGR CSI, bare ESC, CR/LF, and Bidi are dropped/scrubbed.
    let cell = truncate_cell(
        "\x1b[31mA\x1b]52;c;evil\x07\x1b[2J\x1b7\r\n\u{202E}C\x1b[0m\x1b",
        10,
    );
    assert_eq!(cell, "\x1b[31mA C\x1b[0m");
    assert!(!cell.contains("\x1b]"));
    assert!(!cell.contains('\u{202E}'));

    // FrameRenderer scrubs hostile rows before storing or writing them.
    let mut renderer = FrameRenderer::new();
    renderer
        .render(
            "safe\x1b[32mgreen\x1b[0m\x1b]52;c;bad\x07\r\u{202E}tail\nrow2\x1b",
            (40, 2),
        )
        .expect("render");
    assert_eq!(
        renderer.previous_lines,
        vec!["safe\x1b[32mgreen\x1b[0m tail", "row2"]
    );

    // Untrusted external metadata injected into a WatchModel cannot break row count
    // or inject OSC/Bidi/control sequences into the rendered frame.
    let mut model = sample_watch_model();
    model.snapshot.record.job_id = "123\x1b]52;c;evil\x07\n456\u{202E}".into();
    model.snapshot.scheduler.state = "RUNNING\x1b[2J\rFAKE".into();
    model.snapshot.services[0].service_name = "api\x1b[31m\nspoof\u{2066}".into();
    model.snapshot.services[0].nodelist = Some("node01\x1b]0;pwn\x07".into());
    model.status.notice = Some("note\x1b_apc\x1b\\\r\nline".into());
    let frame = render_watch_frame(&model, 120, 24);
    assert_frame_fits(&frame, 120, 24);
    assert_eq!(frame.split('\n').count(), 24);
    assert!(!frame.contains("\x1b]"));
    assert!(!frame.contains('\r'));
    assert!(!frame.contains('\u{202E}'));
    assert!(!frame.contains('\u{2066}'));
}

#[test]
fn post_entry_watch_errors_pager_signal_guard_and_worker_disconnect_work_cleanly() {
    let pre_entry = anyhow::anyhow!("failed to reach scheduler before entering TUI");
    assert!(!is_post_entry_watch_error(&pre_entry));

    let sig_err = anyhow::Error::new(WatchTerminatedBySignal { signum: 15 });
    assert!(is_post_entry_watch_error(&sig_err));
    assert!(is_post_entry_watch_error(&sig_err.context("outer context")));
    assert_eq!(
        WatchTerminatedBySignal { signum: 15 }.to_string(),
        "watch UI terminated by signal 15"
    );

    let post_entry =
        finish_post_entry_result::<()>(Err(anyhow::anyhow!("stdout broken"))).unwrap_err();
    assert!(is_post_entry_watch_error(&post_entry));
    assert_eq!(post_entry.to_string(), "stdout broken");

    // When a terminal exit signal arrived during pager execution, skip re-entering
    // raw mode and alternate screen and return `WatchTerminatedBySignal`.
    let calls: RefCell<Vec<&'static str>> = RefCell::new(Vec::new());
    let err = hand_terminal_to_pager_with_signal_check(
        || {
            calls.borrow_mut().push("leave");
            Ok(())
        },
        || {
            calls.borrow_mut().push("pager");
            PagerOutcome::Closed
        },
        || Some(15),
        || {
            calls.borrow_mut().push("raw");
            Ok(())
        },
        || {
            calls.borrow_mut().push("screen");
            Ok(())
        },
    )
    .expect_err("pending signal skips re-entry");
    assert_eq!(calls.take(), ["leave", "pager"]);
    assert_eq!(
        err.downcast_ref::<WatchTerminatedBySignal>(),
        Some(&WatchTerminatedBySignal { signum: 15 })
    );

    // Worker disconnect detection distinguishes live idle channel from panicked/dropped worker.
    let (tx, rx) = mpsc::channel::<WatchWorkerMsg>();
    let (_, disconnected) = drain_worker_channel(&rx);
    assert!(!disconnected);
    drop(tx);
    let (_, disconnected) = drain_worker_channel(&rx);
    assert!(disconnected);
}

#[test]
fn per_node_gap_survives_compaction_and_live_uptime_detects_stalls_and_floors_100() {
    // 1. SamplerTail tracks per-node gaps across a partial-node outage in O(nodes).
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let metrics = runtime_job_root_for_record(&record)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&metrics).expect("metrics");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let mut gpu = String::new();
    let mut cov = String::new();
    for tick in 0..10u64 {
        let sec = tick * 5;
        let at = format!("2026-12-10T10:{:02}:{:02}Z", sec / 60, sec % 60);
        gpu.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"80\"}}\n"
        ));
        // n2 drops out for ticks 2..=6 (25s silent) and returns at tick 7.
        let n2_up = !(2..=6).contains(&tick);
        if n2_up {
            gpu.push_str(&format!(
                "{{\"sampled_at\":\"{at}\",\"node\":\"n2\",\"index\":\"0\",\"utilization_gpu\":\"80\"}}\n"
            ));
        }
        cov.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":{}}}\n",
            start + sec,
            if n2_up { 2 } else { 1 }
        ));
    }
    fs::write(metrics.join("gpu.jsonl"), gpu).expect("gpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), cov).expect("coverage.jsonl");
    let mut tail = SamplerTail::new(record);
    let ticks = tail.poll(true);
    let max_node_gap = tail.max_per_node_gap_seconds(true, Some(start + 45));
    assert_eq!(max_node_gap, 25);

    let uptime =
        live_uptime_for(&ticks, 5, Some(start), Some(start + 45), max_node_gap).expect("uptime");
    assert_eq!(uptime.largest_gap_seconds, 25);
    assert!(uptime.percent < 100.0);

    // 2. Active sampler stall & startup delay (> 2 * interval) are never "100% · no gaps".
    let steady = vec![
        TelemetryTickSample {
            at: Some(1_030), // 30s startup delay after origin=1_000
            gpu_util_pct: Some(50.0),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        },
        TelemetryTickSample {
            at: Some(1_035),
            gpu_util_pct: Some(50.0),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        },
    ];
    let stalled = live_uptime_for(&steady, 5, Some(1_000), Some(1_080), 0).expect("stalled");
    assert!(stalled.percent < 100.0, "{stalled:?}");
    assert!(stalled.missing_seconds >= 70, "{stalled:?}");
    assert!(stalled.largest_gap_seconds >= 40, "{stalled:?}");

    // 3. Floor helper never displays 100% when any unobserved time exists.
    assert_eq!(floor_uptime_percent(99.99, 1.0), 99);
    assert_eq!(floor_uptime_percent(100.0, 5.0), 99);
    assert_eq!(floor_uptime_percent(100.0, 0.0), 100);
}

#[test]
fn valid_reading_gpu_util_denominator_and_current_vs_historical_evidence_gating() {
    // 1. Valid-reading denominator: node1 has 4 GPUs (only 1 valid = 40%), node2
    //    has 1 GPU (valid = 100%) -> valid-reading mean is 70.0% (not 52.0%).
    let dev = |node: &str, idx: &str, util: Option<&str>| crate::job::GpuDeviceSample {
        node: Some(node.into()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("nvidia-smi".into()),
        vendor: Some("nvidia".into()),
        device_kind: Some("physical".into()),
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: Some(idx.into()),
        uuid: Some(format!("GPU-{node}-{idx}")),
        name: Some("H100".into()),
        utilization_gpu: util.map(str::to_string),
        utilization_memory: None,
        memory_used_mib: None,
        memory_total_mib: None,
        temperature_c: None,
        power_draw_w: None,
        power_limit_w: None,
    };
    let fleet_util = fleet_gpu_util_from_devices(&[
        dev("n1", "0", Some("40")),
        dev("n1", "1", Some("N/A")),
        dev("n1", "2", None),
        dev("n1", "3", Some("N/A")),
        dev("n2", "0", Some("100")),
    ]);
    assert_eq!(fleet_util, Some(70.0));

    // 2. Recovered historical gap must NOT put `≥` on live VRAM or live POWER;
    //    current partial coverage MUST put `≥` on BOTH live VRAM and live POWER.
    let mut recovered = sample_watch_model();
    recovered.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 2,
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded: true,
                currently_degraded: Some(false),
                degraded_ticks: Some(3),
                reason: None,
            },
        }],
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&recovered, 140, 30));
    assert!(
        !lines[1].contains('\u{2265}'),
        "recovered gap: {}",
        lines[1]
    );

    let mut active_partial = recovered.clone();
    active_partial
        .telemetry
        .current
        .as_mut()
        .expect("tel")
        .expected_nodes = 3;
    active_partial
        .telemetry
        .current
        .as_mut()
        .expect("tel")
        .collector_coverages[0]
        .coverage
        .expected_nodes = 3;
    active_partial
        .telemetry
        .current
        .as_mut()
        .expect("tel")
        .collector_coverages[0]
        .coverage
        .currently_degraded = Some(true);
    let lines = canonical_frame_lines(&render_watch_frame(&active_partial, 140, 30));
    assert!(lines[1].contains("\u{2265}4/117 GiB"), "{}", lines[1]);
    assert!(lines[1].contains("\u{2265}400/1500W"), "{}", lines[1]);

    // 3. `collector_status_lines` uses `is_incomplete_now()` (BatchNode on 2-node job
    //    is incomplete now even if `currently_degraded` is Some(false)).
    let batch_only = CollectorCoverageSummary {
        collector: "gpu".into(),
        coverage: CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 2,
            observed_nodes: 1,
            degraded: false,
            currently_degraded: Some(false),
            degraded_ticks: None,
            reason: None,
        },
    };
    let g = Glyphs::for_style(&plain_style());
    let status = collector_status_lines(&batch_only, true, &g, &plain_style(), 80).join("\n");
    assert!(status.contains("incomplete now"), "{status}");

    // 4. Fallback `terminal_summary` renders `—` for PartialNodeScope and hides
    //    ENERGY/IDLE on CPU-only jobs.
    let mut partial_scope = sample_watch_model();
    partial_scope.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 2,
        terminal_summary: Some(WatchTerminalSummary {
            gpu_energy_wh: Some(42.0),
            gpu_idle_seconds: Some(30),
            energy_evidence: Some(AllocationEvidence::PartialNodeScope),
            idle_evidence: Some(AllocationEvidence::PartialNodeScope),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&partial_scope, 160, 30));
    assert!(lines[1].contains("ENERGY —"), "{}", lines[1]);
    assert!(lines[1].contains("IDLE —"), "{}", lines[1]);

    let mut cpu_only = sample_watch_model();
    cpu_only.telemetry.gpu_requested = Some(false);
    cpu_only.telemetry.current = Some(WatchTelemetry {
        cpu_util_pct: Some(50.0),
        terminal_summary: Some(WatchTerminalSummary {
            gpu_energy_wh: Some(10.0),
            gpu_idle_seconds: Some(20),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    });
    let lines = canonical_frame_lines(&render_watch_frame(&cpu_only, 160, 30));
    assert!(!lines[1].contains("ENERGY"), "{}", lines[1]);
    assert!(!lines[1].contains("IDLE"), "{}", lines[1]);
}

#[test]
fn gpu_node_lines_filters_selected_service_reads_node_coverage_and_unifies_truncation() {
    let mut model = sample_watch_model();
    model.snapshot.services[0].nodelist = Some("node01".into());
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: gpu_nodes(),
        expected_nodes: 0, // intentionally 0: node_coverage() must supply expected=3
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 3,
                observed_nodes: 2,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: None,
                reason: None,
            },
        }],
        ..WatchTelemetry::default()
    });
    let g = Glyphs::for_style(&plain_style());
    let fm = WatchFrameModel::from(&model);

    // Selected service on `node01` scopes to `node01` only, titled "GPU per node".
    let scoped = gpu_node_lines(&fm, Some(&model.snapshot.services[0]), &g, 60, 12, true);
    assert_eq!(scoped[0], "GPU per node");
    assert_eq!(scoped.len(), 2, "{scoped:#?}");
    assert!(scoped[1].starts_with("node01 "));

    // Selected service with no nodelist falls back to blank separator + "Allocation GPUs"
    // and reads expected=3 from `node_coverage()` (surfacing +1 silent node).
    let alloc = gpu_node_lines(&fm, Some(&model.snapshot.services[1]), &g, 60, 12, true);
    assert_eq!(alloc[0], "");
    assert_eq!(alloc[1], "Allocation GPUs");
    assert!(
        alloc[2].contains("+1 node") && alloc[2].contains("no samples"),
        "{alloc:#?}"
    );

    // Unified truncation under tight height budget (`max_lines = 5`):
    // 2 silent + 5 reporting = 7 total nodes; blank + title = 2 overhead,
    // leaving 3 rows -> 2 visible + `(+5 more nodes)`.
    let mut big = sample_watch_model();
    big.snapshot.services[0].nodelist = Some("node[01-07]".into());
    big.snapshot.services[1].nodelist = None;
    let five_nodes = (1..=5)
        .map(|i| GpuNodeSummary {
            node: Some(format!("node0{i}")),
            gpu_count: 4,
            avg_utilization_gpu: Some(50.0),
            memory_used_mib: Some(1024),
            memory_total_mib: Some(40960),
            power_draw_w: Some(200.0),
            power_limit_w: Some(400.0),
        })
        .collect();
    big.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: five_nodes,
        expected_nodes: 7,
        ..WatchTelemetry::default()
    });
    let big_fm = WatchFrameModel::from(&big);
    let truncated = gpu_node_lines(&big_fm, Some(&big.snapshot.services[1]), &g, 60, 5, true);
    assert_eq!(truncated.len(), 5, "{truncated:#?}");
    assert_eq!(truncated[0], "");
    assert_eq!(truncated[1], "Allocation GPUs");
    assert_eq!(truncated[4], "  (+5 more nodes)");
}

#[test]
fn archive_job_ids_does_not_truncate_and_discover_jobs_handles_relative_and_siblings() {
    // 1. >48 jobs in `.hpc-compose/jobs` are all returned without pre-sort truncation.
    let many = tempfile::tempdir().expect("many");
    let jobs_dir = many.path().join(".hpc-compose").join("jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    for idx in 1..=60u32 {
        fs::write(jobs_dir.join(format!("job-{idx:03}.json")), "{}").expect("record");
    }
    let ids = archive_job_ids(many.path());
    assert_eq!(ids.len(), 60);
    assert!(ids.contains(&"job-060".to_string()));

    // 2. Scoped workspace with sibling compose directories (no `.git`) discovers
    //    1-level siblings even when `compose_file` is relative, without recursing
    //    into nested checkpoint subdirectories.
    let tmp = tempfile::tempdir().expect("workspace");
    let workspace = tmp.path().join("experiments");
    let exp_a = workspace.join("exp-a");
    let exp_b = workspace.join("exp-b");
    let nested = exp_a.join("checkpoints").join("deep");
    fs::create_dir_all(&exp_a).expect("exp_a");
    fs::create_dir_all(&exp_b).expect("exp_b");
    fs::create_dir_all(&nested).expect("nested");

    let mut rec_a = write_local_watch_job_as(&exp_a, "job-a", "COMPLETED", None);
    let _rec_b = write_local_watch_job_as(&exp_b, "job-b", "COMPLETED", None);
    let _rec_nested = write_local_watch_job_as(&nested, "job-nested", "COMPLETED", None);

    // Relative compose_file (`PathBuf::from("compose.yaml")`) must anchor on submit_dir.
    rec_a.compose_file = PathBuf::from("compose.yaml");
    rec_a.submit_dir = exp_a.clone();
    let discovered = discover_jobs(&rec_a, None);
    let found_ids: Vec<&str> = discovered
        .iter()
        .map(|j| j.record.job_id.as_str())
        .collect();
    assert!(found_ids.contains(&"job-a"), "{found_ids:?}");
    assert!(found_ids.contains(&"job-b"), "{found_ids:?}");
    assert!(
        !found_ids.contains(&"job-nested"),
        "must not recursively walk subdirectories: {found_ids:?}"
    );
}

#[test]
fn watch_dag_navigation_overlay_exclusivity_confirm_recheck_log_partials_and_finished_cpu_nodes() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmp.path());

    // 1. In DAG view with Logs pane focused, j/k/g/G still navigate services.
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::FocusNext),
        normal(WatchKey::ToggleDag),
        normal(WatchKey::Down),
    ]);
    assert!(run.result.state.body_view == BodyView::Dag);
    assert_eq!(run.result.state.selected_service.as_deref(), Some("worker"));

    // 2. Mutually exclusive overlays (`D`, `F`, `v`, `Enter`) clear each other,
    //    while `?` stays stackable over `show_detail`.
    let run = WatchHarness::new(snapshot.clone())
        .run([normal(WatchKey::ToggleDag), normal(WatchKey::ToggleFiles)]);
    assert!(run.result.state.body_view != BodyView::Dag);
    assert!(run.result.state.active_overlay == ActiveOverlay::Files);
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ToggleFiles),
        normal(WatchKey::ToggleEvidence),
    ]);
    assert!(run.result.state.active_overlay != ActiveOverlay::Files);
    assert!(run.result.state.active_overlay == ActiveOverlay::Evidence);
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::ToggleEvidence),
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Help),
    ]);
    assert!(run.result.state.active_overlay != ActiveOverlay::Evidence);
    assert!(run.result.state.body_view == BodyView::ServiceDetail);
    assert!(run.result.state.help_open);

    // 3. Restart confirmation rechecks terminal state before writing a request.
    let mut session = session_for(&snapshot.record, snapshot.clone());
    session.overlays.pending_confirm_service = Some("api".into());
    session.overlays.input_mode = InputMode::Confirm(ConfirmAction::RestartService);
    session.snapshot.scheduler.terminal = true;
    // The prompt was on screen in full.
    session.after_render(None, true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal; no request sent")
    );

    // 4. `footer_status` in `InputMode::LogSearch` counts matches in `log_partials`.
    let mut model = sample_watch_model();
    model.overlays.input_mode = InputMode::LogSearch;
    model.logs.query = Some("hit".into());
    model.overlays.search_buffer = "hit".into();
    model.logs.lines = vec!["one hit".into()];
    model.logs.partials = vec!["partial hit".into()];
    let g = Glyphs::for_style(&plain_style());
    let status = footer_status(&WatchFrameModel::from(&model), &g).expect("status");
    assert!(status.contains("2 matching lines"), "{status}");

    // 5. `help_entries` gates `q exit` and `r`/`c` on archive/hold/terminal.
    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    let entries = help_entries(&WatchFrameModel::from(&archive));
    assert!(entries.iter().any(|&(k, a)| k == "q" && a == "exit"));
    assert!(!entries.iter().any(|&(k, _)| k == "r" || k == "c"));

    let mut held = sample_watch_model();
    held.hold_state = Some(WatchHoldState { failed: false });
    let held_entries = help_entries(&WatchFrameModel::from(&held));
    assert!(held_entries.iter().any(|&(k, a)| k == "q" && a == "exit"));
    assert!(!held_entries.iter().any(|&(k, _)| k == "r" || k == "c"));

    // 6. `render_service_detail` respects `queued` and uses `format_duration_human`.
    let mut queued_model = sample_watch_model();
    queued_model.snapshot.scheduler.state = "PENDING".into();
    let mut svc = queued_model.snapshot.services[0].clone();
    svc.status = None;
    svc.healthy = None;
    svc.completed_successfully = None;
    svc.duration_seconds = Some(3_900);
    let detail =
        render_service_detail(&WatchFrameModel::from(&queued_model), &svc, 80, 40).join("\n");
    assert!(detail.contains("[ api ]  QUEUED"), "{detail}");
    assert!(detail.contains("duration    1h 05m"), "{detail}");

    // 7. `finished_run_from_loaded` preserves `cpu_nodes` from `cpu.jsonl`.
    let cpu_tmp = tempfile::tempdir().expect("cpu_tmp");
    let cpu_record = write_local_watch_job(cpu_tmp.path(), "COMPLETED", None);
    let cpu_metrics = metrics_dir_for_record(&cpu_record);
    fs::create_dir_all(&cpu_metrics).expect("cpu metrics");
    let cpu_meta = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "cpu", "enabled": true, "available": true,
            "coverage": {
                "scope": "allocation", "expected_nodes": 2, "observed_nodes": 2,
                "degraded": false
            }
        }]
    });
    fs::write(cpu_metrics.join("meta.json"), cpu_meta.to_string()).expect("meta.json");
    fs::write(
        cpu_metrics.join("cpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"cpu_util_pct\":25.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n2\",\"cpu_util_pct\":75.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n1\",\"cpu_util_pct\":35.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n2\",\"cpu_util_pct\":65.0}\n",
        ),
    )
    .expect("cpu.jsonl");
    let run = load_finished_run(&cpu_record, None).expect("finished run");
    assert!(!run.ticks.is_empty());
    assert_eq!(
        run.ticks[0].cpu_nodes,
        vec![("n1".to_string(), 25.0), ("n2".to_string(), 75.0)]
    );
}

#[cfg(unix)]
#[test]
fn log_and_sampler_readers_skip_fifos_without_blocking() {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let tmp = tempfile::tempdir().expect("fifo_tmp");
    let fifo = tmp.path().join("pipe.log");
    let c_path = CString::new(fifo.as_os_str().as_bytes()).expect("cstring");
    let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
    assert_eq!(rc, 0, "mkfifo failed");

    let mut log_tail = LogTail::new(fifo.clone());
    let read = log_tail.poll().expect("LogTail::poll must skip FIFO");
    assert!(read.lines.is_empty() && read.partial.is_none());

    let (seeded, _) = seed_log_tail(&fifo, 50).expect("seed_log_tail must skip FIFO");
    assert!(seeded.is_empty());

    let mut cursor = SamplerFileCursor::default();
    match read_sampler_lines(&fifo, &mut cursor) {
        SamplerFileRead::Lines(lines) => {
            assert!(lines.is_empty());
            assert!(cursor.at_end);
        }
        SamplerFileRead::Restart => panic!("FIFO should be skipped, not restarted"),
    }
}

// ---------------------------------------------------------------------------
// UI review regressions: mutating actions, data honesty, navigation
// ---------------------------------------------------------------------------

fn test_badge() -> LivenessBadge {
    LivenessBadge {
        label: "state",
        state: LivenessState::Ok { age_seconds: 1 },
        data_age_seconds: Some(1),
    }
}

/// One step of a scripted session that can resize the fake terminal.
enum Step {
    Key(WatchInput),
    Resize(usize, usize),
    /// A tick without input, so the loop draws the current size.
    Idle,
}

/// Scripted input that resizes the fake display between keys. A resize
/// takes effect right before the next step, like a terminal resized just
/// before a key arrives; the loop must notice it before handling the key.
struct ResizingEvents {
    steps: std::collections::VecDeque<Step>,
}

impl WatchEventSource for ResizingEvents {
    fn poll_event(&mut self, _timeout: Duration, _mode: InputMode) -> Result<Option<WatchInput>> {
        loop {
            match self.steps.pop_front() {
                Some(Step::Resize(width, height)) => {
                    set_watch_test_terminal_size(Some((width, height)));
                }
                Some(Step::Idle) => return Ok(None),
                Some(Step::Key(input)) => return Ok(Some(input)),
                None => return Ok(Some(WatchInput::Normal(WatchKey::Interrupt))),
            }
        }
    }
}

/// Runs the watch loop on `snapshot` from `size` through `steps`.
fn run_with_steps(
    snapshot: PsSnapshot,
    size: (usize, usize),
    prefs: WatchPrefs,
    steps: Vec<Step>,
) -> LoopRun {
    let record = snapshot.record.clone();
    let options = missing_scheduler_options();
    let mut events = ResizingEvents {
        steps: steps.into(),
    };
    let (result, frames) = with_watch_test_display(size, || {
        run_watch_ui_loop(
            &record,
            &options,
            WatchLoopConfig {
                initial: WatchObservation::live(snapshot),
                initial_service: None,
                lines: 200,
                hold_on_exit: HoldOnExit::Always,
                prefs,
                style: plain_style(),
                service_graph: None,
                jobs: Vec::new(),
                jobs_total: 0,
            },
            &mut events,
        )
    });
    LoopRun {
        result: result.expect("watch loop runs"),
        frames,
    }
}

/// Every request file under the job's control directories.
fn control_requests(record: &SubmissionRecord) -> Vec<PathBuf> {
    let root = runtime_job_root_for_record(record);
    let mut found = Vec::new();
    for dir in ["control", "dev-control"] {
        let mut pending = vec![root.join(dir)];
        while let Some(path) = pending.pop() {
            let Ok(entries) = fs::read_dir(&path) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    found.push(path);
                }
            }
        }
    }
    found
}

/// A local snapshot whose services have long sibling names, in a private
/// temporary job root (never a real control directory).
fn long_named_snapshot(root: &Path) -> PsSnapshot {
    let mut snapshot = local_snapshot(root);
    let names = [
        "distributed-evaluation-worker-a",
        "distributed-evaluation-worker-b",
    ];
    for (service, name) in snapshot.services.iter_mut().zip(names) {
        service.service_name = name.to_string();
        service.path = snapshot.log_dir.join(format!("{name}.log"));
        service.log_path = Some(service.path.clone());
    }
    snapshot
}

#[test]
fn mutating_shortcuts_cannot_be_armed_below_the_usable_size() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    for key in [WatchKey::Restart, WatchKey::GracefulCancel] {
        let run = run_with_steps(
            snapshot.clone(),
            (18, 6),
            test_prefs(),
            vec![
                Step::Key(normal(key)),
                Step::Key(WatchInput::Confirm(ConfirmKey::Yes)),
            ],
        );
        assert_eq!(run.result.state.input_mode, InputMode::Normal);
        let notice = run.result.state.notice.clone().unwrap_or_default();
        assert!(notice.contains("enlarge the terminal first"), "{notice}");
        let frame = run.last_frame_text();
        assert!(!frame.contains("y restart"), "{frame}");
    }
    assert!(control_requests(&record).is_empty());
}

#[test]
fn shrinking_the_terminal_dismisses_an_open_confirmation_without_sending() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    for (key, what) in [
        (WatchKey::Restart, "Restart"),
        (WatchKey::GracefulCancel, "Stop"),
    ] {
        // The resize lands right before `y`, with no frame drawn between.
        let run = run_with_steps(
            snapshot.clone(),
            (80, 24),
            test_prefs(),
            vec![
                Step::Key(normal(key)),
                Step::Resize(18, 6),
                Step::Key(WatchInput::Confirm(ConfirmKey::Yes)),
                Step::Resize(80, 24),
                Step::Key(WatchInput::Confirm(ConfirmKey::Yes)),
            ],
        );
        assert_eq!(
            run.result.state.notice.as_deref(),
            Some(format!("{what} dismissed (terminal too small). No request sent.").as_str())
        );
        assert_eq!(run.result.state.input_mode, InputMode::Normal);
    }
    assert!(control_requests(&record).is_empty());
}

#[test]
fn confirmation_shows_the_whole_target_or_is_dismissed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = long_named_snapshot(tmpdir.path());
    snapshot.record.job_id = "123456789012".into();
    let service = snapshot.services[0].service_name.clone();
    let record = snapshot.record.clone();
    for size in [(20, 7), (40, 12), (80, 24), (120, 36)] {
        let run = run_with_steps(
            snapshot.clone(),
            size,
            test_prefs(),
            vec![Step::Key(normal(WatchKey::Restart)), Step::Idle],
        );
        let frame = run.last_frame();
        assert_frame_fits(run.frames.last().expect("frame"), size.0, size.1);
        if run.result.state.input_mode == InputMode::Confirm(ConfirmAction::RestartService) {
            // Shown: the service and the job are on screen in full, whether
            // on one row or wrapped over several.
            let joined = frame
                .iter()
                .map(|line| line.trim_matches(|c: char| c == '|' || c.is_whitespace()))
                .collect::<String>();
            assert!(joined.contains(&service), "{size:?}: {frame:#?}");
            assert!(joined.contains("123456789012"), "{size:?}: {frame:#?}");
            assert!(frame.iter().any(|line| line.contains("y restart")));
        } else {
            let notice = run.result.state.notice.clone().unwrap_or_default();
            assert!(notice.contains("No request sent"), "{size:?}: {notice}");
        }
    }
    assert!(control_requests(&record).is_empty());
}

#[test]
fn confirmation_rechecks_the_job_before_sending() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::RestartService)
    );
    session.after_render(None, true, None);
    // The job finished after the prompt opened.
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
    fs::write(&state_path, r#"{"job_finished_at": 1000, "services": []}"#).expect("state");
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal; no request sent")
    );
    assert!(control_requests(&record).is_empty());
}

#[test]
fn a_confirmation_names_its_keys_once() {
    let mut model = sample_watch_model();
    model.overlays.input_mode = InputMode::Confirm(ConfirmAction::GracefulCancel);
    let g = Glyphs::for_style(&model.style);
    assert_eq!(footer_status(&WatchFrameModel::from(&model), &g), None);
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    let frame = lines.join("\n");
    assert_eq!(frame.matches("n/Esc keep").count(), 1, "{frame}");
    // `q` answers the prompt here, so the key row does not offer to quit.
    assert_eq!(lines.last().map(String::as_str), Some("Ctrl-C quit"));
}

#[test]
fn declining_a_prompt_or_closing_copy_never_says_cancelled() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Cancel),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("Stop dismissed. No request sent.")
    );
    let run = WatchHarness::new(snapshot.clone()).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Cancel),
    ]);
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("Restart dismissed. No request sent.")
    );
    // Copy closes quietly, and a dismissal notice does not outlive the next
    // operation.
    let run = WatchHarness::new(snapshot).run([
        normal(WatchKey::Restart),
        WatchInput::Confirm(ConfirmKey::Cancel),
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Cancel),
    ]);
    assert_eq!(run.result.state.notice, None);
    assert!(control_requests(&record).is_empty());
}

#[test]
fn dev_quit_at_the_smallest_size_says_it_stops_the_job() {
    let mut prefs = test_prefs();
    prefs.quit_action = QuitAction::StopJob;
    let run = run_with_steps(sample_snapshot(), (18, 6), prefs.clone(), vec![Step::Idle]);
    let frame = run.last_frame_text();
    assert!(frame.contains("q stops job"), "{frame}");
    let run = run_with_steps(sample_snapshot(), (18, 6), test_prefs(), vec![Step::Idle]);
    assert!(run.last_frame_text().contains("q detach"));

    // Narrower than the warning, `q` waits for a resize; Ctrl-C still leaves.
    let snapshot = sample_snapshot();
    let record = snapshot.record.clone();
    let mut prefs = test_prefs();
    prefs.quit_action = QuitAction::StopJob;
    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial: WatchObservation::live(snapshot),
            initial_service: None,
            lines: 200,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("session");
    session.note_terminal_size(10, 6);
    assert!(matches!(
        session.handle_key(WatchKey::Quit),
        InputEffect::None
    ));
    assert!(matches!(
        session.handle_key(WatchKey::Interrupt),
        InputEffect::Exit(_)
    ));
    session.note_terminal_size(18, 6);
    assert!(matches!(
        session.handle_key(WatchKey::Quit),
        InputEffect::Exit(_)
    ));
}

/// Raw ticks alternating idle and saturated GPU readings, one per 5 s.
fn alternating_ticks(count: usize) -> Vec<TelemetryTickSample> {
    (0..count)
        .map(|index| TelemetryTickSample {
            at: Some(1_000 + 5 * index as u64),
            gpu_util_pct: Some(if index % 2 == 0 { 0.0 } else { 100.0 }),
            nodes_reporting: if index % 3 == 0 { 1 } else { 2 },
            nodes_expected: 2,
            ..TelemetryTickSample::default()
        })
        .collect()
}

#[test]
fn live_whole_run_statistics_do_not_change_when_the_chart_compacts() {
    for count in [239, 240, 241, 242, 479, 480, 481, 482] {
        let ticks = alternating_ticks(count);
        let mut history = Vec::new();
        let mut stats = LiveRunStats::default();
        for tick in &ticks {
            stats.push(tick);
            push_telemetry_sample(&mut history, tick.clone());
        }
        stats.refresh();
        let raw = ticks
            .iter()
            .filter_map(|tick| tick.gpu_util_pct)
            .collect::<Vec<_>>();
        let (mean, p95, peak) = stats.summary(LiveSeries::GpuUtil);
        let raw_mean = raw.iter().sum::<f64>() / raw.len() as f64;
        assert!((mean.expect("mean") - raw_mean).abs() < 1e-9, "{count}");
        assert_eq!(p95, percentile_linear(&raw, 95.0), "{count}");
        assert_eq!(peak, Some(100.0));
        assert!(!stats.approximate());

        // Uptime counts the missing node's share per tick, merged or not.
        let raw_uptime = live_uptime_for(&ticks, 5, None, None, 0).expect("raw uptime");
        let interval = telemetry_history_interval(&history, Some(5));
        let merged = live_uptime_for(&history, interval, None, None, 0).expect("merged uptime");
        assert!(
            (raw_uptime.percent - merged.percent).abs() < 0.5,
            "{count}: raw {} merged {}",
            raw_uptime.percent,
            merged.percent
        );
    }
}

#[test]
fn log_follow_survives_replacement_and_truncation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("svc.log");
    let replace = |contents: &str| {
        let staged = tmpdir.path().join("svc.log.new");
        fs::write(&staged, contents).expect("staged");
        fs::rename(&staged, &path).expect("rename over");
    };
    fs::write(&path, "a1\na2\n").expect("write");
    let mut tail = LogTail::new(path.clone());
    assert_eq!(tail.poll().expect("poll").lines, vec!["a1", "a2"]);

    // Same size, different file: the new lines are read, not skipped.
    replace("b1\nb2\n");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["b1", "b2"]);

    // Larger replacement with an unterminated tail.
    replace("c1\nc2\nc3\npart");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["c1", "c2", "c3"]);
    assert_eq!(read.partial.as_deref(), Some("part"));

    // Shorter replacement drops the old partial line.
    replace("d1\n");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["d1"]);
    assert_eq!(read.partial, None);

    // Truncated in place.
    fs::write(&path, "").expect("truncate");
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .and_then(|mut file| std::io::Write::write_all(&mut file, b"e1\n"))
        .expect("append");
    let read = tail.poll().expect("poll");
    assert!(read.restarted.is_some());
    assert_eq!(read.lines, vec!["e1"]);

    // Missing, then back.
    fs::remove_file(&path).expect("remove");
    let read = tail.poll().expect("poll missing");
    assert!(read.lines.is_empty());
    fs::write(&path, "f1\n").expect("rewrite");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, Some(LogRestart::Replaced));
    assert_eq!(read.lines, vec!["f1"]);

    // Plain appends do not restart.
    append_log(&path, "f2\n");
    let read = tail.poll().expect("poll");
    assert_eq!(read.restarted, None);
    assert_eq!(read.lines, vec!["f2"]);
}

#[test]
fn service_log_marks_where_a_replaced_file_starts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let path = write_log(&snapshot, "api", "old1\nold2\n");
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    let staged = path.with_extension("new");
    fs::write(&staged, "new1\nnew2\n").expect("staged");
    fs::rename(&staged, &path).expect("rename");
    session.tail_logs();
    let badge = test_badge();
    let model = session.frame_model(1_000, None, &badge);
    let lines = model
        .logs
        .lines
        .iter()
        .map(|line| strip_ansi(line))
        .collect::<Vec<_>>();
    let marker = lines
        .iter()
        .position(|line| line.contains("log file replaced"))
        .expect("marker");
    assert_eq!(lines[marker + 1..], ["new1", "new2"]);
}

#[test]
fn an_unreadable_state_read_keeps_the_last_snapshot_and_blocks_actions() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    let before = session.snapshot.services.clone();
    let now = Instant::now();
    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Err("state.json could not be read: EOF".into())),
            ..DrainedWorker::default()
        },
        now,
    );
    assert_eq!(session.snapshot.services.len(), before.len());
    assert_eq!(
        session.snapshot.services[0].status, before[0].status,
        "the last good rows stay"
    );
    session.note_terminal_size(120, 36);
    session.handle_key(WatchKey::Restart);
    assert_eq!(session.overlays.input_mode, InputMode::Normal);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart unavailable: job state cannot be read right now")
    );
    let badge = test_badge();
    let model = session.frame_model(1_000, None, &badge);
    assert!(model.status.state_age_seconds.is_some());
    let frame = canonical_frame_lines(&render_watch_frame_model(&model, 120, 36).text).join("\n");
    assert!(frame.contains("state.json could not be read"), "{frame}");
    assert!(frame.contains("showing state from"), "{frame}");
    assert_eq!(
        frame.matches("state.json could not be read").count(),
        1,
        "the reason is stated once: {frame}"
    );

    // Recovery clears the error and the age.
    session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(snapshot))),
            ..DrainedWorker::default()
        },
        now,
    );
    let badge = test_badge();
    let model = session.frame_model(1_000, None, &badge);
    assert_eq!(model.status.state_age_seconds, None);
    assert!(control_requests(&record).is_empty());
}

#[test]
fn a_corrupt_state_file_is_reported_without_a_terminal_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state dir")).expect("state dir");
    fs::write(&state_path, "{\"services\": [").expect("partial write");
    let muted =
        crate::job::observations::ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
    let observation = crate::job::observations::JobObservation::for_polling(&record, 1_000);
    assert!(observation.runtime_state().is_none());
    let failure = muted.take_read_failure().expect("the read failure is kept");
    assert!(!failure.is_empty());
    // Taken once; a later good read reports nothing.
    assert_eq!(muted.take_read_failure(), None);
    fs::write(&state_path, r#"{"services": []}"#).expect("complete write");
    let _ = crate::job::observations::JobObservation::for_polling(&record, 1_000);
    assert_eq!(muted.take_read_failure(), None);
}

#[test]
fn live_badge_states_collector_age_apart_from_scheduler_age() {
    let mut model = sample_watch_model();
    model.telemetry.current = Some(WatchTelemetry {
        sampled_at: Some(model.now - 30),
        sample_age_seconds: Some(30),
        interval_seconds: Some(5),
        ..WatchTelemetry::default()
    });
    let badge = strip_ansi(&data_state_badge(
        &WatchFrameModel::from(&model),
        &Glyphs::for_style(&model.style),
    ))
    .into_owned();
    assert!(badge.contains("metrics 30s old"), "{badge}");
    assert!(!badge.contains("updated"), "{badge}");
}

#[test]
fn selection_survives_an_empty_filter_and_overlay_movement() {
    let mut snapshot = sample_snapshot();
    snapshot
        .services
        .push(service_fixture("inference", "running"));
    let selected = snapshot.services[1].service_name.clone();
    let run = WatchHarness::new(snapshot.clone()).run(
        [
            vec![normal(WatchKey::Down), normal(WatchKey::Search)],
            typed("zzz"),
            vec![search(SearchKey::Submit), normal(WatchKey::Escape)],
        ]
        .concat(),
    );
    assert_eq!(
        run.result.state.selected_service.as_deref(),
        Some(selected.as_str())
    );

    for overlay in [
        WatchKey::Help,
        WatchKey::ToggleEvidence,
        WatchKey::ToggleFiles,
    ] {
        let run = WatchHarness::new(snapshot.clone()).run([
            normal(WatchKey::Down),
            normal(overlay),
            normal(WatchKey::Down),
            normal(WatchKey::Down),
            normal(WatchKey::Last),
            normal(WatchKey::SelectNumber(1)),
            normal(WatchKey::Escape),
        ]);
        assert_eq!(
            run.result.state.selected_service.as_deref(),
            Some(selected.as_str()),
            "{overlay:?}"
        );
    }
}

#[test]
fn an_explicit_service_stays_selected_when_the_job_fails() {
    let mut snapshot = sample_snapshot();
    snapshot.scheduler.state = "FAILED".into();
    snapshot.scheduler.terminal = true;
    snapshot.scheduler.failed = true;
    snapshot.services[1].status = Some("failed".into());
    snapshot.services[1].last_exit_code = Some(1);
    let healthy = snapshot.services[0].service_name.clone();
    let mut harness = WatchHarness::new(snapshot);
    harness.initial_service = Some(healthy.clone());
    let run = harness.run([normal(WatchKey::Redraw)]);
    assert_eq!(
        run.result.state.selected_service.as_deref(),
        Some(healthy.as_str())
    );
}

#[test]
fn help_scrolls_to_its_last_binding_at_80x24() {
    let mut model = sample_watch_model();
    model.overlays.help_open = true;
    let entries = help_entries(&WatchFrameModel::from(&model));
    let last_key = entries.last().expect("entries").0;
    for height in [12, 24] {
        let mut reached = false;
        for scroll in 0..entries.len() * 2 {
            model.overlays.scroll = scroll;
            let frame = render_watch_frame_model(&WatchFrameModel::from(&model), 80, height);
            let text = canonical_frame_lines(&frame.text).join("\n");
            assert!(!text.contains("resize taller"), "{text}");
            if text.contains(last_key) && text.contains("drag") {
                reached = true;
                break;
            }
        }
        assert!(reached, "the last help entry is reachable at 80x{height}");
    }
}

#[test]
fn job_picker_says_how_many_recent_jobs_it_lists() {
    let mut model = sample_watch_model();
    let job = |id: &str| ListedJob {
        record: {
            let mut record = model.snapshot.record.clone();
            record.job_id = id.into();
            record
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    model.jobs.jobs = (0..12)
        .map(|index| job(&format!("9000{index:02}")))
        .collect();
    model.jobs.total = 23;
    model.overlays.input_mode = InputMode::JobPicker;
    let frame = render_watch_frame(&model, 100, 30);
    assert!(frame.contains("Recent jobs · 12 of 23"), "{frame}");
    assert!(
        frame.contains("all tracked jobs: hpc-compose jobs list"),
        "{frame}"
    );
}

#[test]
fn merged_log_labels_keep_long_sibling_names_apart() {
    let g = Glyphs::for_style(&plain_style());
    let names = [
        "distributed-evaluation-worker-a",
        "distributed-evaluation-worker-b",
        "api",
    ];
    let labels = distinct_service_labels(&names, 16, &g);
    assert_eq!(labels.len(), 3);
    assert_ne!(labels[0], labels[1]);
    assert!(
        labels[0].ends_with('a') && labels[1].ends_with('b'),
        "{labels:?}"
    );
    assert_eq!(labels[2], "api");
    assert!(labels.iter().all(|label| visible_width(label) <= 16));
}

#[test]
fn archive_help_and_copy_list_only_working_keys() {
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    let entries = help_entries(&WatchFrameModel::from(&model));
    assert!(
        entries
            .iter()
            .all(|(key, _)| !key.split_whitespace().any(|key| key == "X")),
        "{entries:?}"
    );
    model.overlays.input_mode = InputMode::CopyMenu;
    let frame = render_watch_frame(&model, 120, 30);
    assert!(!frame.contains("live only"), "{frame}");
    assert!(!frame.contains(" pull "), "{frame}");
}

#[test]
fn replay_log_pane_never_promises_more_output() {
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    model.snapshot.services[0].present = false;
    let frame = render_watch_frame(&model, 120, 30);
    assert!(frame.contains("END OF RECORDED LOG"), "{frame}");
    assert!(!frame.contains("FOLLOW"), "{frame}");
    assert!(!frame.contains("waiting for"), "{frame}");
}

#[test]
fn exit_text_names_the_job_each_line_is_about() {
    let result = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: Some("hpc-compose stats --job-id 82003".into()),
        hint_job: Some("82003".into()),
        exit_tail: None,
        targets: Some(ExitTargets {
            last_viewed: "82003".into(),
            invoked: "82001".into(),
        }),
        state: WatchHarness::new(sample_snapshot()).run([]).result.state,
    };
    let lines = exit_target_lines(&result);
    assert_eq!(
        lines[0],
        "next command (job 82003): hpc-compose stats --job-id 82003"
    );
    assert!(
        lines[1].starts_with("Originally invoked: job 82001"),
        "{lines:?}"
    );
}

#[test]
fn a_failed_job_does_not_show_unstarted_services_as_run() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler.state = "FAILED".into();
    model.snapshot.scheduler.terminal = true;
    model.snapshot.scheduler.failed = true;
    for service in &mut model.snapshot.services {
        service.status = Some("unknown".into());
        service.started_at = None;
        service.ready_at = None;
        service.finished_at = None;
        service.launcher_pid = None;
        service.last_exit_code = None;
        service.healthy = None;
        service.completed_successfully = None;
    }
    let frame = render_watch_frame(&model, 120, 36);
    assert!(frame.contains("NOTRUN"), "{frame}");
    assert!(frame.contains("2 not started"), "{frame}");

    // A dependent left unstarted by a service that ran and failed is NOTRUN;
    // the stage trail stops at the stage the job failed in.
    model.snapshot.services[0].status = Some("failed".into());
    model.snapshot.services[0].started_at = Some(900);
    model.snapshot.services[0].last_exit_code = Some(137);
    model.snapshot.services[1].status = Some("failed".into());
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 36));
    assert!(row_in(&lines, "api").contains("FAIL"), "{lines:#?}");
    assert!(row_in(&lines, "worker").contains("NOTRUN"), "{lines:#?}");
    assert!(
        lines[2].ends_with("\u{2713} queue \u{25b8} \u{2717} start \u{25b8} · run \u{25b8} · stop"),
        "{}",
        lines[2]
    );

    // A service whose own launch failed, with nothing else failing, keeps
    // its failure.
    model.snapshot.services[0].status = Some("unknown".into());
    model.snapshot.services[0].started_at = None;
    model.snapshot.services[0].last_exit_code = None;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 36));
    assert!(row_in(&lines, "worker").contains("FAIL"), "{lines:#?}");
}

/// The text of the row `offset` rows below the top border of an overlay,
/// without the panes that stay visible beside it.
fn boxed_line(lines: &[String], top: usize, offset: usize) -> String {
    let cells = |line: &str| line.chars().collect::<Vec<_>>();
    let border = cells(&lines[top]);
    let left = border
        .iter()
        .position(|cell| *cell == '\u{250c}')
        .expect("corner");
    let right = border
        .iter()
        .position(|cell| *cell == '\u{2510}')
        .expect("corner");
    let row = cells(&lines[top + offset]);
    row[(left + 1).min(row.len())..right.min(row.len())]
        .iter()
        .collect::<String>()
        .trim()
        .to_string()
}

/// The services-table row of `name` in a rendered frame.
fn row_in(lines: &[String], name: &str) -> String {
    lines
        .iter()
        .filter(|line| line.starts_with("| "))
        .map(|line| panel_cells(line)[0].clone())
        .find(|cell| {
            cell.chars()
                .nth(1)
                .is_some_and(|ch| ch.is_ascii_digit() || ch == '▸')
                && cell.contains(&format!(" {name} "))
        })
        .unwrap_or_default()
}

#[test]
fn the_focused_pane_is_bracketed_with_and_without_colour() {
    for colour in [false, true] {
        let style = StyleContext::for_test(colour, true);
        let title = strip_ansi(&super::services::pane_title(&style, "Logs", true)).into_owned();
        assert_eq!(title, "[Logs]");
    }
}

/// First line number of the log pane's "lines A–B of N" title.
fn first_log_line_shown(frame: &str) -> Option<usize> {
    let rest = &frame[frame.find("lines ")? + "lines ".len()..];
    rest.split('\u{2013}').next()?.parse().ok()
}

#[test]
fn inspecting_a_service_keeps_the_paused_log_position_and_copy_target() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let keys = [
        normal(WatchKey::Home),
        normal(WatchKey::ShowDetail),
        normal(WatchKey::Escape),
    ];
    for (width, height) in [(80, 24), (120, 36)] {
        let mut harness = paging_harness(tmpdir.path());
        harness.size = (width, height);
        let run = harness.run(keys);
        let frame = run.last_frame_text();
        assert!(frame.contains("PAUSED"), "{width}x{height}:\n{frame}");
        assert_eq!(
            first_log_line_shown(&frame),
            Some(1),
            "{width}x{height}: details must not move the paused view:\n{frame}"
        );
        assert!(frame.contains("line 000"), "{frame}");

        // The copy menu offers a line that is on screen, never the tail.
        let mut harness = paging_harness(tmpdir.path());
        harness.size = (width, height);
        let mut keys = keys.to_vec();
        keys.push(normal(WatchKey::Yank));
        let run = harness.run(keys);
        let frame = run.last_frame_text();
        let row = frame
            .lines()
            .find(|line| line.contains("last line on screen"))
            .unwrap_or_else(|| panic!("copy row names its line:\n{frame}"));
        let copied: usize = row[row.find("line 0").expect("preview") + 5..][..3]
            .parse()
            .expect("line number");
        assert!(
            copied < 30,
            "{width}x{height}: copies line {copied}:\n{frame}"
        );
        assert!(!frame.contains("line 099"), "{frame}");
    }
}

#[test]
fn a_paused_log_keeps_its_top_line_through_resize_and_rewrap() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let long: String = (0..100)
        .map(|index| format!("line {index:03} {}\n", "x".repeat(90)))
        .collect();
    write_log(&snapshot, "api", &long);
    let steps = vec![
        Step::Key(normal(WatchKey::PageUp)),
        Step::Key(normal(WatchKey::PageUp)),
        Step::Idle,
        Step::Resize(80, 24),
        Step::Idle,
        Step::Key(normal(WatchKey::ToggleWrap)),
        Step::Resize(120, 36),
        Step::Idle,
        Step::Resize(40, 12),
        Step::Idle,
        Step::Key(normal(WatchKey::ToggleWrap)),
        Step::Resize(120, 30),
        Step::Idle,
    ];
    let run = run_with_steps(snapshot, (120, 30), test_prefs(), steps);
    // The record on the first log row (the title's range is cut at 40
    // columns, so read the row itself).
    let tops: Vec<Option<usize>> = run
        .frames
        .iter()
        .map(|frame| {
            let lines = canonical_frame_lines(frame);
            let title = lines.iter().position(|line| line.contains("Logs \u{b7}"))?;
            let row = &lines[title + 1];
            row[row.find("line ")? + 5..][..3].parse().ok()
        })
        .collect();
    // Frames: initial, two pages up, then the paused view at each size.
    let anchored = tops[2].expect("paused view shows its lines");
    assert!(anchored > 1 && anchored < 80, "{tops:?}");
    for (index, top) in tops.iter().enumerate().skip(3) {
        assert_eq!(*top, Some(anchored), "frame {index}: {tops:?}");
    }
    assert!(!run.result.state.follow_logs);
    assert!(run.result.state.log_wrap == test_prefs().wrap);
}

#[test]
fn job_picker_says_how_old_other_jobs_states_are() {
    let mut model = sample_watch_model();
    let current = model.snapshot.record.clone();
    let mut sibling = listed(&current, "90001", "train", ListedJobState::Running);
    sibling.state_at_unix = Some(model.now - 180);
    let mut unread = listed(&current, "90002", "eval", ListedJobState::Unknown);
    unread.state_at_unix = Some(model.now - 60);
    let mut watched = listed(&current, &current.job_id, "demo", ListedJobState::Running);
    watched.state_at_unix = Some(model.now - 600);
    model.jobs.jobs = vec![watched, sibling, unread];
    model.overlays.input_mode = InputMode::JobPicker;
    let frame = render_watch_frame(&model, 100, 30);
    let row = |id: &str| {
        frame
            .lines()
            .find(|line| line.contains(id) && !line.starts_with("JOBS"))
            .unwrap_or_else(|| panic!("row {id}:\n{frame}"))
            .to_string()
    };
    assert!(row("90001").contains("running   as of 3m ago"), "{frame}");
    assert!(!row("90002").contains("as of"), "{frame}");
    let watched_row = row(&format!("{} demo  running", current.job_id));
    assert!(watched_row.contains("watching"), "{frame}");
    assert!(!watched_row.contains("as of"), "{frame}");
}

#[test]
fn merged_logs_say_they_are_not_time_sorted() {
    let mut model = sample_watch_model();
    model.logs.view_mode = LogViewMode::All;
    model.logs.lines = vec!["[api]    a1".into(), "[worker] w1".into()];
    for (width, height) in [(80, 24), (120, 36)] {
        let frame = render_watch_frame(&model, width, height);
        assert!(
            frame.contains("arrival order, not time-sorted"),
            "{width}x{height}:\n{frame}"
        );
    }
    // A narrow pane keeps the short form.
    model.logs.lines = (0..30).map(|index| format!("[api] step {index}")).collect();
    let frame = render_watch_frame(&model, 64, 20);
    assert!(frame.contains("not time-sorted"), "{frame}");
    model.logs.view_mode = LogViewMode::Selected;
    assert!(!render_watch_frame(&model, 120, 36).contains("not time-sorted"));
}

#[test]
fn help_spells_out_the_abbreviated_table_columns() {
    for archive in [false, true] {
        let mut model = sample_watch_model();
        model.archive_mode = archive;
        let entries = help_entries(&WatchFrameModel::from(&model));
        let (_, meaning) = entries
            .iter()
            .find(|(key, _)| *key == "RST EXT")
            .expect("help names the RST and EXT columns");
        assert!(meaning.contains("restarts") && meaning.contains("exit code"));
        model.overlays.help_open = true;
        let frame = render_watch_frame(&model, 120, 36);
        assert!(frame.contains("last exit code"), "{frame}");
    }
}

/// The telemetry model with three services, two of them long siblings.
fn long_named_telemetry_model() -> WatchModel {
    let mut model = telemetry_model();
    let template = model.snapshot.services[1].clone();
    model.snapshot.services.push(template);
    let names = [
        "distributed-evaluation-worker-a",
        "distributed-evaluation-reporter",
        "inference-gateway",
    ];
    for (service, name) in model.snapshot.services.iter_mut().zip(names) {
        service.service_name = name.to_string();
    }
    model.logs.lines = (0..60).map(|index| format!("step {index:03}")).collect();
    model
}

#[test]
fn compact_layout_condenses_telemetry_to_one_row_and_keeps_the_log() {
    let mut model = long_named_telemetry_model();
    let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    let digest = lines
        .iter()
        .find(|line| line.starts_with("TELEMETRY"))
        .unwrap_or_else(|| panic!("a telemetry row at 80x24:\n{}", lines.join("\n")));
    assert!(digest.contains("GPU p95 90%"), "{digest}");
    assert!(digest.contains("telemetry uptime"), "{digest}");
    assert!(digest.ends_with("P graphs"), "{digest}");
    assert!(!lines.iter().any(|line| line.contains("Telemetry ·")));
    let log_rows = lines
        .iter()
        .skip_while(|line| !line.contains("Logs ·"))
        .skip(1)
        .take_while(|line| line.starts_with('|'))
        .count();
    assert!(log_rows >= 9, "{log_rows} log rows:\n{}", lines.join("\n"));

    // `P` forces the panel instead; with it off, neither shows.
    model.overlays.band_mode = BandMode::On;
    let text = render_watch_frame(&model, 80, 24);
    assert!(
        text.contains("Telemetry ·") && !text.contains("TELEMETRY "),
        "{text}"
    );
    model.overlays.band_mode = BandMode::Off;
    let text = render_watch_frame(&model, 80, 24);
    assert!(
        !text.contains("Telemetry ·") && !text.contains("TELEMETRY "),
        "{text}"
    );
    // Where the panel fits, it replaces the row.
    model.overlays.band_mode = BandMode::Auto;
    let text = render_watch_frame(&model, 120, 36);
    assert!(
        text.contains("Telemetry ·") && !text.contains("TELEMETRY "),
        "{text}"
    );
}

#[test]
fn long_service_names_shrink_before_node_and_up_columns_drop() {
    let model = long_named_telemetry_model();
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 36));
    let header = lines
        .iter()
        .find(|line| line.contains("STATE  SERVICE"))
        .expect("table header");
    assert!(
        header.contains(" NODE ") && header.contains(" UP "),
        "{header}"
    );
    let shown = ["worker-a", "reporter", "gateway"]
        .iter()
        .map(|end| {
            lines
                .iter()
                .find(|line| line.starts_with("| ") && line.contains(end))
                .unwrap_or_else(|| panic!("row ending {end}:\n{}", lines.join("\n")))
                .clone()
        })
        .collect::<Vec<_>>();
    assert!(shown[0].contains("node001"), "{shown:?}");
}

#[test]
fn manual_scroll_after_error_jump_stays_put_across_redraws() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = completed(local_snapshot(tmpdir.path()));
    let mut contents = String::new();
    for index in 0..100 {
        if index == 10 || index == 95 {
            contents.push_str(&format!("ERROR: failure at line {index:03}\n"));
        } else {
            contents.push_str(&format!("line {index:03}\n"));
        }
    }
    write_log(&snapshot, "api", &contents);
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    let badge = test_badge();

    // Draw initial frame so log viewport geometry is populated.
    let f1 = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    session.after_render(f1.log_view, f1.confirm_shown, f1.overlay_scroll);

    // Jump to the latest error (line 95), draw, then PageUp away from it.
    session.handle_input(normal(WatchKey::ErrorOlder));
    assert_eq!(
        session.frame_model(1_000, None, &badge).logs.cursor,
        Some(95)
    );
    let f2 = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    session.after_render(f2.log_view, f2.confirm_shown, f2.overlay_scroll);

    session.handle_input(normal(WatchKey::PageUp));
    assert_eq!(session.frame_model(1_000, None, &badge).logs.cursor, None);
    let f3 = render_watch_frame_model(&session.frame_model(1_000, None, &badge), 120, 30);
    session.after_render(f3.log_view, f3.confirm_shown, f3.overlay_scroll);
    let scrolled_first = f3.log_view.expect("log view").first_line;
    assert!(
        scrolled_first < 70,
        "expected PageUp above error: {scrolled_first}"
    );

    // A second redraw (e.g. next 1s clock tick) must not snap back to the error.
    let f4 = render_watch_frame_model(&session.frame_model(1_001, None, &badge), 120, 30);
    session.after_render(f4.log_view, f4.confirm_shown, f4.overlay_scroll);
    assert_eq!(f4.log_view.expect("log view").first_line, scrolled_first);

    // Jumping to the earlier error (line 10) and scrolling newer also clears the cursor
    // and stays put on the next redraw.
    session.handle_input(normal(WatchKey::ErrorOlder));
    assert_eq!(
        session.frame_model(1_001, None, &badge).logs.cursor,
        Some(10)
    );
    let f5 = render_watch_frame_model(&session.frame_model(1_001, None, &badge), 120, 30);
    session.after_render(f5.log_view, f5.confirm_shown, f5.overlay_scroll);

    session.handle_input(normal(WatchKey::PageDown));
    assert_eq!(session.frame_model(1_001, None, &badge).logs.cursor, None);
    let f6 = render_watch_frame_model(&session.frame_model(1_001, None, &badge), 120, 30);
    session.after_render(f6.log_view, f6.confirm_shown, f6.overlay_scroll);
    let newer_first = f6.log_view.expect("log view").first_line;
    assert!(
        newer_first > 10,
        "expected PageDown past line 10: {newer_first}"
    );

    let f7 = render_watch_frame_model(&session.frame_model(1_002, None, &badge), 120, 30);
    session.after_render(f7.log_view, f7.confirm_shown, f7.overlay_scroll);
    assert_eq!(f7.log_view.expect("log view").first_line, newer_first);
}

#[test]
fn exit_target_lines_sanitizes_untrusted_command_hints() {
    let base_state = WatchHarness::new(sample_snapshot()).run([]).result.state;
    let payload =
        "hpc-compose logs --job-id 42 --service 'evil\x1b]52;c;YQ==\x07\x1b[31m\u{202e}x'";
    let switched = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: Some(payload.into()),
        hint_job: Some("42\x1b[2J".into()),
        exit_tail: None,
        targets: Some(ExitTargets {
            last_viewed: "42".into(),
            invoked: "41\x1b[0m".into(),
        }),
        state: base_state.clone(),
    };
    let switched_lines = exit_target_lines(&switched);
    assert_eq!(switched_lines.len(), 2);
    for line in &switched_lines {
        assert!(!line.contains('\x1b'), "raw ESC leaked: {line:?}");
        assert!(!line.contains('\x07'), "raw BEL leaked: {line:?}");
        assert!(
            !line.contains('\u{202e}'),
            "raw bidi control leaked: {line:?}"
        );
    }
    assert!(switched_lines[0].starts_with("next command (job 42): "));

    let direct = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: Some(payload.into()),
        hint_job: None,
        exit_tail: None,
        targets: None,
        state: base_state,
    };
    let direct_lines = exit_target_lines(&direct);
    assert_eq!(direct_lines.len(), 1);
    assert!(!direct_lines[0].contains('\x1b'), "{direct_lines:?}");
    assert!(!direct_lines[0].contains('\x07'), "{direct_lines:?}");
    assert!(!direct_lines[0].contains('\u{202e}'), "{direct_lines:?}");
    assert!(direct_lines[0].starts_with("next command: "));
}

#[test]
fn transient_telemetry_error_preserves_prior_telemetry_and_terminal_summary() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    let now = Instant::now();
    let badge = test_badge();

    let good = WatchTelemetry {
        cpu_util_pct: Some(62.0),
        max_rss_bytes: Some(4 * 1024 * 1024 * 1024),
        terminal_summary: Some(WatchTerminalSummary {
            gpu_energy_wh: Some(123.0),
            gpu_idle_seconds: Some(45),
            ..WatchTerminalSummary::default()
        }),
        ..WatchTelemetry::default()
    };
    assert!(session.apply_worker(
        DrainedWorker {
            telemetry: Some(Some(Box::new(good.clone()))),
            ..DrainedWorker::default()
        },
        now,
    ));
    // An empty telemetry refresh must not wipe prior good telemetry or its
    // latched terminal summary.
    assert!(!session.apply_worker(
        DrainedWorker {
            telemetry: Some(None),
            ..DrainedWorker::default()
        },
        now,
    ));
    assert_eq!(
        session.frame_model(1_000, None, &badge).telemetry.current,
        Some(&good)
    );

    // In `run_watch_worker`, a failing `sstat` returns `Err(...)` from
    // `live_stats_from_observation` and must not emit `WatchWorkerMsg::Telemetry(None)`.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        let failing_sstat = tmpdir.path().join("fake-sstat-fail.sh");
        fs::write(
            &failing_sstat,
            "#!/bin/sh\necho 'sstat failed' >&2\nexit 1\n",
        )
        .expect("write fake sstat");
        let mut perms = fs::metadata(&failing_sstat).expect("meta").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&failing_sstat, perms).expect("chmod");

        let mut slurm_record = sample_snapshot().record;
        slurm_record.submit_dir = tmpdir.path().to_path_buf();
        slurm_record.compose_file = tmpdir.path().join("compose.yaml");
        slurm_record.runtime_root = Some(tmpdir.path().join("runtime"));
        let (tx, rx) = mpsc::channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let signals = WorkerSignals {
            shutdown: Arc::clone(&shutdown),
            refresh: Arc::new(AtomicBool::new(false)),
            paused: Arc::new(AtomicBool::new(false)),
        };
        let config = WorkerConfig {
            record: slurm_record,
            stats_options: StatsOptions {
                scheduler: missing_scheduler_options(),
                sstat_bin: failing_sstat.display().to_string(),
                accounting: false,
                summary: false,
                by_phase: false,
                window: None,
            },
            cadence: RefreshCadence::from_prefs(&WatchPrefs {
                data_refresh: Some(Duration::from_millis(50)),
                ..WatchPrefs::default()
            }),
            metrics_refresh: Duration::from_millis(10),
            initial_scheduler: status("RUNNING", SchedulerSource::Squeue),
            initial_queue: None,
        };
        let worker = std::thread::spawn(move || run_watch_worker(config, tx, signals));
        let mut saw_telemetry = false;
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            match rx.recv_timeout(Duration::from_millis(200)) {
                Ok(WatchWorkerMsg::Telemetry(_)) => saw_telemetry = true,
                Ok(WatchWorkerMsg::Snapshot(_)) => break,
                Ok(WatchWorkerMsg::Probe(_) | WatchWorkerMsg::SamplerTicks(_)) => {}
                Err(_) => {}
            }
        }
        shutdown.store(true, Ordering::SeqCst);
        worker.join().expect("worker exits");
        while let Ok(msg) = rx.try_recv() {
            if matches!(msg, WatchWorkerMsg::Telemetry(_)) {
                saw_telemetry = true;
            }
        }
        assert!(
            !saw_telemetry,
            "failed sstat telemetry probe must not send WatchWorkerMsg::Telemetry(None)"
        );
    }
}

#[test]
fn gpu_outage_while_cpu_reports_full_coverage_survives_history_compaction() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = write_local_watch_job_as(tmp.path(), "local-gpu-outage", "RUNNING", None);
    let metrics = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics).expect("metrics dir");
    fs::write(
        metrics.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[]}"#,
    )
    .expect("meta.json");

    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let total_ticks = TELEMETRY_RING_CAPACITY + 20;
    let healthy_ticks = TELEMETRY_RING_CAPACITY + 5; // odd boundary so compaction pairs healthy + outage
    let outage_ticks = total_ticks - healthy_ticks;
    let mut gpu_lines = String::new();
    let mut cpu_lines = String::new();
    let mut cov_lines = String::new();
    for idx in 0..total_ticks {
        let offset = (idx as u64) * 5;
        let ts = start + offset;
        let ts_str = format!("2026-12-10T10:{:02}:{:02}Z", offset / 60, offset % 60);
        for node in ["n1", "n2"] {
            cpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{ts_str}\",\"node\":\"{node}\",\"cpu_util_pct\":40.0}}\n"
            ));
        }
        cov_lines.push_str(&format!(
            "{{\"ts\":{ts},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2}}\n"
        ));
        if idx < healthy_ticks {
            for node in ["n1", "n2"] {
                gpu_lines.push_str(&format!(
                    "{{\"sampled_at\":\"{ts_str}\",\"node\":\"{node}\",\"index\":\"0\",\"utilization_gpu\":\"75\"}}\n"
                ));
            }
            cov_lines.push_str(&format!(
                "{{\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\"observed_nodes\":2}}\n"
            ));
        }
    }
    fs::write(metrics.join("gpu.jsonl"), gpu_lines).expect("gpu.jsonl");
    fs::write(metrics.join("cpu.jsonl"), cpu_lines).expect("cpu.jsonl");
    fs::write(metrics.join("coverage.jsonl"), cov_lines).expect("coverage.jsonl");

    let ticks = SamplerTail::new(record).poll(true);
    assert_eq!(ticks.len(), total_ticks);
    for tick in &ticks[healthy_ticks..] {
        assert!(tick.gpu_util_pct.is_none());
        assert!(tick.cpu_util_pct.is_some());
        assert_eq!(tick.nodes_reporting, 0);
        assert_eq!(tick.nodes_expected, 2);
        assert!(tick.degraded_or_missing);
        assert!((tick.missing_node_ticks() - 1.0).abs() < 1e-6);
    }
    let raw_uptime = live_uptime(&ticks, 5).expect("raw uptime");
    assert_eq!(raw_uptime.missing_seconds, (outage_ticks as u64) * 5);
    assert!(raw_uptime.percent < 100.0);

    let mut history = Vec::new();
    for tick in ticks {
        push_telemetry_sample(&mut history, tick);
    }
    assert!(history.len() <= TELEMETRY_RING_CAPACITY);
    let boundary_bucket = &history[healthy_ticks / 2];
    assert!(boundary_bucket.degraded_or_missing);
    assert_eq!(boundary_bucket.nodes_reporting, 0);
    assert!((boundary_bucket.missing_node_ticks() - 1.0).abs() < 1e-6);

    let compacted_interval = telemetry_history_interval(&history, Some(5));
    let compacted_uptime = live_uptime(&history, compacted_interval).expect("compacted uptime");
    assert_eq!(compacted_uptime.missing_seconds, raw_uptime.missing_seconds);
    assert!(compacted_uptime.percent < 100.0);

    // Without coverage.jsonl, CPU rows alone must not be counted as GPU coverage once GPU is primary.
    let tmp_no_cov = tempfile::tempdir().expect("tmp_no_cov");
    let no_cov_record =
        write_local_watch_job_as(tmp_no_cov.path(), "local-gpu-no-cov", "RUNNING", None);
    let no_cov_metrics = metrics_dir_for_record(&no_cov_record);
    fs::create_dir_all(&no_cov_metrics).expect("metrics");
    fs::write(
        no_cov_metrics.join("gpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"80\"}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n2\",\"index\":\"0\",\"utilization_gpu\":\"80\"}\n",
        ),
    )
    .expect("gpu.jsonl");
    fs::write(
        no_cov_metrics.join("cpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n1\",\"cpu_util_pct\":20.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:00Z\",\"node\":\"n2\",\"cpu_util_pct\":20.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n1\",\"cpu_util_pct\":25.0}\n",
            "{\"sampled_at\":\"2026-12-10T10:00:05Z\",\"node\":\"n2\",\"cpu_util_pct\":25.0}\n",
        ),
    )
    .expect("cpu.jsonl");
    let no_cov_ticks = SamplerTail::new(no_cov_record).poll(true);
    assert_eq!(no_cov_ticks.len(), 2);
    assert_eq!(no_cov_ticks[1].nodes_reporting, 0);
    assert_eq!(no_cov_ticks[1].nodes_expected, 2);
    assert!(no_cov_ticks[1].degraded_or_missing);
    assert!((no_cov_ticks[1].missing_node_ticks() - 1.0).abs() < 1e-6);
}

#[test]
fn corrupt_state_file_surfaces_status_error_in_archive_replay_and_job_switch() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = fs::canonicalize(tmp.path()).expect("canonical root");
    let good = write_local_watch_job_as(&root, "local-good", "COMPLETED", None);
    let corrupt = write_local_watch_job_as(&root, "local-corrupt", "COMPLETED", None);
    fs::write(state_path_for_record(&corrupt), "{\"services\": [").expect("corrupt state.json");

    // Archive replay captures the state.json failure and surfaces it in WatchSession.status_error.
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_mode = true;
    archive_prefs.archive_root = Some(root.clone());
    let options = missing_scheduler_options();
    let initial = WatchObservation::load(&corrupt, &archive_prefs, &options).expect("archive load");
    assert!(
        initial
            .state_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read")),
        "{:?}",
        initial.state_error
    );
    let archive_session = WatchSession::new(
        &corrupt,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs: archive_prefs.clone(),
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("archive session");
    assert!(
        archive_session
            .notices
            .status_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read")),
        "{:?}",
        archive_session.notices.status_error
    );
    let badge = test_badge();
    let frame =
        render_watch_frame_model(&archive_session.frame_model(1_000, None, &badge), 120, 30);
    assert!(
        canonical_frame_lines(&frame.text)
            .join("\n")
            .contains("state.json could not be read")
    );

    // Switching from a healthy job to a job with corrupt state.json surfaces the error.
    let good_obs = WatchObservation::load(&good, &archive_prefs, &options).expect("good load");
    assert_eq!(good_obs.state_error, None);
    let archive_jobs = {
        let _muted =
            crate::job::observations::ServiceRuntimeStateFile::mute_read_warnings_on_this_thread();
        discover_jobs(&good, Some(&root))
    };
    let good_session = WatchSession::new(
        &good,
        WatchLoopConfig {
            initial: good_obs,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs: archive_prefs,
            style: plain_style(),
            service_graph: None,
            jobs: archive_jobs,
            jobs_total: 2,
        },
    )
    .expect("good session");
    let switched_cfg = switch_config(&good_session, &corrupt, &options).expect("switch config");
    assert!(
        switched_cfg
            .initial
            .state_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read")),
        "{:?}",
        switched_cfg.initial.state_error
    );
    let switched_session = WatchSession::new(&corrupt, switched_cfg).expect("switched session");
    assert!(
        switched_session
            .notices
            .status_error
            .as_deref()
            .is_some_and(|err| err.contains("state.json could not be read"))
    );
}

#[test]
fn discover_job_list_does_not_double_count_oldest_current_job() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let project = tmp.path().join("project");
    fs::create_dir_all(&project).expect("project dir");
    let mut records = Vec::new();
    for index in 0..15usize {
        let mut record = write_local_watch_job_as(
            &project,
            &format!("local-tracked-{index:02}"),
            "COMPLETED",
            None,
        );
        record.submitted_at = 1_000 + index as u64;
        let canonical = project
            .join(".hpc-compose/jobs")
            .join(format!("{}.json", record.job_id));
        fs::write(
            &canonical,
            serde_json::to_vec_pretty(&record).expect("serialize record"),
        )
        .expect("update submission record timestamp");
        records.push(record);
    }
    let oldest = &records[0];
    let (jobs, total) = discover_job_list(oldest, None);
    assert_eq!(jobs.len(), 12);
    assert_eq!(
        total, 15,
        "existing oldest current job must not be double-counted"
    );
    assert_eq!(jobs[0].record.job_id, oldest.job_id);

    // A current record not present among the 15 on-disk records does increment total.
    let mut untracked = oldest.clone();
    untracked.job_id = "local-untracked-99".into();
    let (jobs_with_untracked, total_with_untracked) = discover_job_list(&untracked, None);
    assert_eq!(jobs_with_untracked.len(), 12);
    assert_eq!(total_with_untracked, 16);
    assert_eq!(jobs_with_untracked[0].record.job_id, untracked.job_id);
}

#[test]
fn switch_config_refreshes_listed_job_state_and_timestamp() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let job_a = write_local_watch_job_as(tmp.path(), "local-ts-a", "COMPLETED", None);
    let job_b = write_local_watch_job_as(tmp.path(), "local-ts-b", "RUNNING", None);
    let state_b = state_path_for_record(&job_b);
    fs::write(
        &state_b,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "RUNNING",
            "updated_at_unix": 1_000,
            "services": []
        }))
        .expect("initial state"),
    )
    .expect("write initial state");

    let options = missing_scheduler_options();
    let prefs = test_prefs();
    let initial = WatchObservation::load(&job_a, &prefs, &options).expect("load job_a");
    let jobs = discover_jobs(&job_a, None);
    let session = WatchSession::new(
        &job_a,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 20,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: plain_style(),
            service_graph: None,
            jobs,
            jobs_total: 2,
        },
    )
    .expect("session");
    let before = session
        .jobs
        .jobs
        .iter()
        .find(|job| job.record.job_id == job_b.job_id)
        .expect("job_b listed");
    assert_eq!(before.state, ListedJobState::Running);
    assert_eq!(before.state_at_unix, Some(1_000));

    // Update job_b's state.json on disk and switch via switch_config.
    fs::write(
        &state_b,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": SubmissionBackend::Local,
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "updated_at_unix": 1_600,
            "services": []
        }))
        .expect("updated state"),
    )
    .expect("write updated state");
    let switched = switch_config(&session, &job_b, &options).expect("switch_config");
    let after = switched
        .jobs
        .iter()
        .find(|job| job.record.job_id == job_b.job_id)
        .expect("job_b refreshed");
    assert_eq!(after.state, ListedJobState::Completed);
    assert_eq!(after.state_at_unix, Some(1_600));
}

#[test]
fn service_detail_shows_notrun_for_unstarted_service_in_failed_job() {
    let mut model = sample_watch_model();
    model.snapshot.scheduler.state = "FAILED".into();
    model.snapshot.scheduler.terminal = true;
    model.snapshot.scheduler.failed = true;
    model.snapshot.services[0].status = Some("failed".into());
    model.snapshot.services[0].started_at = Some(900);
    model.snapshot.services[0].last_exit_code = Some(137);
    model.snapshot.services[1].status = Some("failed".into());
    model.snapshot.services[1].started_at = None;
    model.snapshot.services[1].ready_at = None;
    model.snapshot.services[1].finished_at = None;
    model.snapshot.services[1].launcher_pid = None;
    model.snapshot.services[1].last_exit_code = None;
    model.snapshot.services[1].healthy = None;
    model.snapshot.services[1].completed_successfully = None;
    model.selected_index = 1;
    model.overlays.body_view = BodyView::ServiceDetail;

    let direct = render_service_detail(
        &WatchFrameModel::from(&model),
        &model.snapshot.services[1],
        80,
        30,
    )
    .join("\n");
    assert!(direct.contains("[ worker ]  NOTRUN"), "{direct}");
    assert!(!direct.contains("[ worker ]  FAIL"), "{direct}");

    for (width, height) in [(100, 24), (80, 10)] {
        let frame = canonical_frame_lines(&render_watch_frame(&model, width, height)).join("\n");
        assert!(
            frame.contains("[ worker ]  NOTRUN"),
            "{width}x{height}:\n{frame}"
        );
    }
}

#[test]
fn sub_half_second_unobserved_time_never_claims_no_gaps_or_complete() {
    let plain = plain_style();
    let g = Glyphs::for_style(&plain);

    // 1. Finished-run headline_segments with 0.25s unobserved time.
    let headline = RunTelemetryHeadline {
        telemetry_uptime_pct: Some(99.95),
        largest_gap_s: 0.0,
        unobserved_seconds: Some(0.25),
        interval_seconds: 1,
        sample_count: 100,
        observed_nodes: 4,
        expected_nodes: 4,
        allocation_evidence: Some(AllocationEvidence::LowerBound),
    };
    let segments = headline_segments(&headline, &g);
    assert!(
        segments.contains(&"telemetry uptime 99%".to_string()),
        "{segments:?}"
    );
    assert!(
        segments.contains(&"<1s unobserved".to_string()),
        "{segments:?}"
    );
    assert!(!segments.contains(&"no gaps".to_string()), "{segments:?}");

    // 2. Live evidence overlay with 0.25s partial-node missing time (1s tick, 3/4 nodes).
    let mut live_model = sample_watch_model();
    live_model.now = 1_009;
    live_model.telemetry.current = Some(WatchTelemetry {
        interval_seconds: Some(1),
        expected_nodes: 4,
        ..WatchTelemetry::default()
    });
    live_model.telemetry.history = (0..10u64)
        .map(|offset| TelemetryTickSample {
            at: Some(1_000 + offset),
            gpu_util_pct: Some(70.0),
            cpu_util_pct: Some(30.0),
            nodes_reporting: if offset == 5 { 3 } else { 4 },
            nodes_expected: 4,
            ..TelemetryTickSample::default()
        })
        .collect();
    let uptime = live_uptime(&live_model.telemetry.history, 1).expect("live uptime");
    assert_eq!(uptime.missing_seconds, 0);
    assert!(uptime.percent < 100.0, "{uptime:?}");

    live_model.overlays.active_overlay = ActiveOverlay::Evidence;
    let evidence_text = canonical_frame_lines(&render_watch_frame(&live_model, 140, 40)).join("\n");
    assert!(evidence_text.contains("<1s unobserved"), "{evidence_text}");
    assert!(!evidence_text.contains("no gaps"), "{evidence_text}");

    // 3. The digest states sub-0.5s missing time without alarm, as the shared
    //    run health does; reporting < expected still warns.
    let colored = StyleContext::for_test(true, true);
    let colored_g = Glyphs::for_style(&colored);
    live_model.style = colored;
    live_model.overlays.active_overlay = ActiveOverlay::None;
    let live_fm = WatchFrameModel::from(&live_model);
    let live_nodes = telemetry_nodes_text(&live_fm, &colored_g);
    assert_ne!(colored.warning(&live_nodes), live_nodes);
    let live_digest = render_telemetry_digest(&live_fm, &colored_g, 100);
    assert!(
        live_digest.contains(&live_nodes) && !live_digest.contains(&colored.warning(&live_nodes)),
        "a sub-0.5s live gap reads calm: {live_digest:?}"
    );

    // Live run with 100% uptime but reporting < expected must also warn.
    let mut partial_nodes_model = sample_watch_model();
    partial_nodes_model.style = colored;
    partial_nodes_model.now = 1_005;
    partial_nodes_model.telemetry.history = vec![TelemetryTickSample {
        at: Some(1_005),
        gpu_util_pct: Some(70.0),
        cpu_util_pct: Some(30.0),
        nodes_reporting: 2,
        nodes_expected: 2,
        ..TelemetryTickSample::default()
    }];
    partial_nodes_model.telemetry.current = Some(WatchTelemetry {
        interval_seconds: Some(5),
        expected_nodes: 2,
        collector_coverages: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(1),
                reason: None,
            },
        }],
        ..WatchTelemetry::default()
    });
    let pn_fm = WatchFrameModel::from(&partial_nodes_model);
    let pn_nodes = telemetry_nodes_text(&pn_fm, &colored_g);
    let pn_digest = render_telemetry_digest(&pn_fm, &colored_g, 100);
    assert!(
        pn_digest.contains(&colored.warning(&pn_nodes)),
        "reporting < expected must be warned: {pn_digest:?}"
    );

    // A finished run with 0.25s unobserved floors to 99% but stays calm.
    let mut finished_model = sample_watch_model();
    finished_model.style = colored;
    finished_model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(100.0),
            largest_gap_s: 0.0,
            unobserved_seconds: Some(0.25),
            interval_seconds: 1,
            sample_count: 100,
            observed_nodes: 4,
            expected_nodes: 4,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 1,
        gpu_util: None,
        cpu_util: None,
        energy_wh: None,
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(100),
        t0_unix: 1_000,
        t_end_unix: 1_100,
        ticks: Vec::new(),
    });
    let fin_fm = WatchFrameModel::from(&finished_model);
    let fin_nodes = telemetry_nodes_text(&fin_fm, &colored_g);
    let fin_digest = render_telemetry_digest(&fin_fm, &colored_g, 100);
    assert!(
        fin_digest.contains(&format!("nodes {fin_nodes}")),
        "a finished run with 0.25s unobserved reads calm: {fin_digest:?}"
    );
    // The uptime itself is on the status row.
    assert!(!fin_digest.contains("uptime"), "{fin_digest:?}");
}

#[test]
fn centered_overlay_titles_fit_box_width_at_width_28() {
    let g = Glyphs::for_style(&plain_style());

    let mut evidence_model = sample_watch_model();
    evidence_model.overlays.active_overlay = ActiveOverlay::Evidence;
    let evidence_frame = render_watch_frame(&evidence_model, 28, 16);
    assert_frame_fits(&evidence_frame, 28, 16);
    let evidence_lines = canonical_frame_lines(&evidence_frame);
    let ev_top = evidence_lines
        .iter()
        .find(|line| line.contains(g.box_tl))
        .expect("evidence top border");
    let ev_bottom = evidence_lines
        .iter()
        .find(|line| line.contains(g.box_bl))
        .expect("evidence bottom border");
    assert!(
        ev_top.contains(g.box_tr),
        "top-right corner preserved: {ev_top:?}"
    );
    assert_eq!(
        visible_width(ev_top.trim_end()),
        visible_width(ev_bottom.trim_end()),
        "top and bottom borders match width: {ev_top:?} vs {ev_bottom:?}"
    );

    let mut picker_model = sample_watch_model();
    let base_record = picker_model.snapshot.record.clone();
    picker_model.jobs.jobs = (0..12)
        .map(|index| {
            listed(
                &base_record,
                &format!("9000{index:02}"),
                "train",
                ListedJobState::Running,
            )
        })
        .collect();
    picker_model.jobs.total = 23;
    picker_model.overlays.input_mode = InputMode::JobPicker;
    let picker_frame = render_watch_frame(&picker_model, 28, 16);
    assert_frame_fits(&picker_frame, 28, 16);
    let picker_lines = canonical_frame_lines(&picker_frame);
    let pk_top = picker_lines
        .iter()
        .find(|line| line.contains(g.box_tl))
        .expect("picker top border");
    let pk_bottom = picker_lines
        .iter()
        .find(|line| line.contains(g.box_bl))
        .expect("picker bottom border");
    assert!(
        pk_top.contains(g.box_tr),
        "top-right corner preserved: {pk_top:?}"
    );
    assert_eq!(
        visible_width(pk_top.trim_end()),
        visible_width(pk_bottom.trim_end()),
        "top and bottom borders match width: {pk_top:?} vs {pk_bottom:?}"
    );
}

#[test]
fn log_tail_compacts_large_carriage_return_burst_before_size_cap() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let path = tmpdir.path().join("progress.log");
    let mut burst = String::new();
    for step in 0..4_000 {
        burst.push_str(&format!("downloading {step:04}/4000 [########]\r"));
    }
    burst.push_str("downloading 4000/4000 [done]");
    assert!(burst.len() > MAX_PENDING_LOG_BYTES);
    fs::write(&path, &burst).expect("write progress burst");

    let mut tail = LogTail::new(path);
    let read = tail.poll().expect("poll burst");
    assert!(
        read.lines.is_empty(),
        "CR-overwritten progress burst must stay live instead of committing: {:?}",
        read.lines
    );
    assert_eq!(
        read.partial.as_deref(),
        Some("downloading 4000/4000 [done]")
    );
    assert!(tail.pending.len() < 64, "pending buffer was compacted");
}

#[test]
fn exit_text_skips_last_viewed_without_log_lines_and_keeps_hint_job_after_switching_back() {
    let base_state = WatchHarness::new(sample_snapshot()).run([]).result.state;
    let empty_tail_result = WatchLoopResult {
        outcome: WatchOutcome::Interrupted(sample_snapshot().scheduler),
        command_hint: None,
        hint_job: None,
        exit_tail: Some(ExitLogTail {
            service: "api".into(),
            lines: Vec::new(),
        }),
        targets: Some(ExitTargets {
            last_viewed: "job-b".into(),
            invoked: "job-a".into(),
        }),
        state: base_state,
    };
    let lines = exit_text_lines(&empty_tail_result, &plain_style());
    assert!(
        !lines.iter().any(|line| line.contains("Last viewed:")),
        "empty exit tail must not print orphan Last viewed line: {lines:?}"
    );
    assert!(
        lines
            .iter()
            .any(|line| line.starts_with("Originally invoked: job job-a")),
        "{lines:?}"
    );

    // Switching A -> B (copy hint on B) -> A -> quit keeps `(job B)` on `next command`.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let (first, snapshot, jobs) = two_tracked_jobs(tmpdir.path());
    let other = jobs
        .iter()
        .find(|job| job.record.job_id != first.job_id)
        .map(|job| job.record.job_id.clone())
        .expect("second job");

    let mut harness = WatchHarness::new(snapshot);
    harness.jobs = jobs;
    let run = harness.run([
        normal(WatchKey::NextJob),
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Stats),
        normal(WatchKey::PrevJob),
    ]);
    assert_eq!(run.result.state.job_id, first.job_id);
    assert_eq!(run.result.targets, None);
    assert_eq!(run.result.hint_job.as_deref(), Some(other.as_str()));
    assert!(
        run.result.exit_tail.is_none(),
        "empty log files produce no exit_tail"
    );
    let target_lines = exit_target_lines(&run.result);
    assert_eq!(target_lines.len(), 1, "{target_lines:?}");
    assert!(
        target_lines[0].starts_with(&format!("next command (job {other}): ")),
        "{target_lines:?}"
    );
}

#[test]
fn ctrl_u_only_clears_in_search_modes() {
    let ctrl_u = KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL);
    assert_eq!(
        map_key_event(ctrl_u, InputMode::Search),
        Some(search(SearchKey::Clear))
    );
    assert_eq!(
        map_key_event(ctrl_u, InputMode::LogSearch),
        Some(search(SearchKey::Clear))
    );
    assert_eq!(map_key_event(ctrl_u, InputMode::Normal), None);
    assert_eq!(
        map_key_event(ctrl_u, InputMode::Confirm(ConfirmAction::RestartService)),
        None
    );
    assert_eq!(map_key_event(ctrl_u, InputMode::CopyMenu), None);
    assert_eq!(map_key_event(ctrl_u, InputMode::JobPicker), None);
}

#[test]
fn archive_replay_header_and_footer_render_cleanly() {
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    model.replay_badge = Some(super::replay::ReplayBadge {
        playing: true,
        speed: 10.0,
        elapsed_seconds: 120,
        total_seconds: 600,
        cursor_index: 24,
        total_ticks: 120,
    });
    let wide_lines = canonical_frame_lines(&render_watch_frame(&model, 120, 30));
    assert!(
        wide_lines[0].contains("REPLAY") && wide_lines[0].contains("10x"),
        "wide header should show REPLAY badge and speed: {}",
        wide_lines[0]
    );
    let footer = wide_lines.last().cloned().unwrap_or_default();
    assert!(
        footer.contains("Space") && footer.contains("speed"),
        "replay footer should show playback controls: {footer}"
    );
    model.replay_badge.as_mut().expect("badge").playing = false;
    let paused_lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
    assert!(
        paused_lines[0].contains("PAUSED"),
        "paused header should show PAUSED badge: {}",
        paused_lines[0]
    );
}

#[test]
fn replay_session_job_205_reconstructs_full_lifecycle_from_events_and_falls_back_when_empty() {
    let fixture_root = std::fs::canonicalize(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts"),
    )
    .expect("canonical run-receipts fixture");
    let record = crate::job::repository::load_submission_record_from_archive_root(
        &fixture_root,
        Some("205"),
    )
    .expect("job 205 record");
    let prefs = WatchPrefs {
        archive_mode: true,
        archive_replay: true,
        readonly: true,
        archive_root: Some(fixture_root.clone()),
        glyphs: crate::cli::WatchGlyphMode::Utf8,
        ..WatchPrefs::default()
    };
    let options = SchedulerOptions::default();
    let initial = WatchObservation::load(&record, &prefs, &options).expect("load job 205");
    let service_graph = Some(super::jobs::watch_service_graph(&record, &initial.snapshot));
    let mut session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial,
            initial_service: None,
            lines: 50,
            hold_on_exit: HoldOnExit::Always,
            prefs,
            style: StyleContext::for_test(false, true),
            service_graph,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("create replay session");

    let (t0, t_end) = session.replay_bounds().expect("replay bounds");
    assert_eq!(t0, 1_797_521_168);
    assert_eq!(t_end, 1_797_521_295);

    let badge = LivenessBadge {
        label: "archive",
        state: LivenessState::Ok { age_seconds: 0 },
        data_age_seconds: Some(0),
    };
    let render_at = |session: &mut WatchSession<'_>, ts: u64| -> Vec<String> {
        session.seek_replay_to_unix(ts, 10.0);
        let now = session.archive_time().unwrap_or(ts);
        let walltime = crate::job::observations::walltime_progress(
            &session.snapshot.record,
            &session.snapshot.scheduler,
            session.snapshot.queue_diagnostics.as_ref(),
            session.snapshot.job_started_at_unix,
            now,
        );
        let model = session.frame_model(now, walltime.as_ref(), &badge);
        canonical_frame_lines(&render_watch_frame_model(&model, 120, 40).text)
    };

    // Early frame (+10s): job RUNNING, vllm starting (up 10s, exit -),
    // client waiting on vllm, only model_load active (NOT ticked).
    let early = render_at(&mut session, t0 + 10);
    let early_all = early.join("\n");
    assert!(
        early[0].contains("[RUNNING 00:00:10]") && early[0].contains("REPLAY"),
        "header at +10s must show live RUNNING elapsed time:\n{}",
        early[0]
    );
    assert!(
        !early[0].contains("[COMPLETED]") && !early[2].contains("COMPLETED"),
        "early replay frame must not show COMPLETED:\n{}\n{}",
        early[0],
        early[2]
    );
    assert!(
        early[2].contains("starting: vllm") && early[2].contains("client waiting for vllm"),
        "status row at +10s must show vllm starting and client waiting:\n{}",
        early[2]
    );
    assert!(
        early[3].contains("\u{25cf} model_load 10s")
            && early[3].contains("\u{00b7} warmup")
            && !early[3].contains("\u{2713} model_load"),
        "phase strip at +10s must mark only model_load active:\n{}",
        early[3]
    );
    assert!(
        early_all.contains("START  vllm") && early_all.contains("WAIT   client"),
        "services at +10s must show START vllm and WAIT client:\n{early_all}"
    );
    assert!(
        !early_all.contains("STOP   vllm") && !early_all.contains("DONE   client"),
        "services at +10s must not show final STOP/DONE:\n{early_all}"
    );
    let vllm_early = session
        .snapshot
        .services
        .iter()
        .find(|s| s.service_name == "vllm")
        .expect("vllm row");
    assert_eq!(vllm_early.duration_seconds, Some(10));
    assert_eq!(vllm_early.last_exit_code, None);
    assert_eq!(vllm_early.healthy, Some(false));
    let client_early = session
        .snapshot
        .services
        .iter()
        .find(|s| s.service_name == "client")
        .expect("client row");
    assert_eq!(client_early.duration_seconds, None);
    assert_eq!(client_early.last_exit_code, None);

    // Mid frame (+65s): vllm READY (up 1m05), client RUN (up 7s),
    // model_load completed, warmup active, eval/teardown pending.
    let mid = render_at(&mut session, t0 + 65);
    let mid_all = mid.join("\n");
    assert!(
        mid[0].contains("[RUNNING 00:01:05]"),
        "header at +65s must show RUNNING 00:01:05:\n{}",
        mid[0]
    );
    assert!(
        mid[2].contains("1 ready") && mid[2].contains("1 running"),
        "status row at +65s must show ready/running:\n{}",
        mid[2]
    );
    assert!(
        mid[3].contains("\u{2713} model_load")
            && mid[3].contains("\u{25cf} warmup 7s")
            && mid[3].contains("\u{00b7} eval"),
        "phase strip at +65s must mark model_load completed and warmup active:\n{}",
        mid[3]
    );
    assert!(
        mid_all.contains("READY  vllm") && mid_all.contains("RUN    client"),
        "services at +65s must show READY vllm and RUN client:\n{mid_all}"
    );
    let client_mid = session
        .snapshot
        .services
        .iter()
        .find(|s| s.service_name == "client")
        .expect("client row");
    assert_eq!(client_mid.duration_seconds, Some(7));
    assert_eq!(client_mid.last_exit_code, None);

    // Teardown frame (+124s): client exited (DONE, exit 0), complete_on
    // triggered, vllm stopping, teardown active.
    let teardown = render_at(&mut session, t0 + 124);
    let teardown_all = teardown.join("\n");
    assert!(
        teardown[0].contains("[RUNNING 00:02:04]"),
        "header at +124s must still be RUNNING during teardown:\n{}",
        teardown[0]
    );
    assert!(
        teardown[2].contains("stopping vllm"),
        "status row at +124s must show vllm stopping:\n{}",
        teardown[2]
    );
    assert!(
        teardown[3].contains("\u{2713} eval") && teardown[3].contains("\u{25cf} teardown 1s"),
        "phase strip at +124s must show eval completed and teardown active:\n{}",
        teardown[3]
    );
    assert!(
        teardown_all.contains("DONE   client") && teardown_all.contains("READY  vllm"),
        "services at +124s must show DONE client and vllm still active:\n{teardown_all}"
    );

    // Final frame (+127s): job COMPLETED, all phases ticked, vllm STOP, client DONE.
    let final_frame = render_at(&mut session, t_end);
    let final_all = final_frame.join("\n");
    assert!(
        final_frame[0].contains("[COMPLETED]"),
        "final frame must show COMPLETED:\n{}",
        final_frame[0]
    );
    assert!(
        final_frame[2].contains("COMPLETED"),
        "final status row must show COMPLETED:\n{}",
        final_frame[2]
    );
    assert!(
        final_frame[3].contains("\u{2713} model_load")
            && final_frame[3].contains("\u{2713} teardown"),
        "final phase strip must tick all phases:\n{}",
        final_frame[3]
    );
    assert!(
        final_all.contains("STOP   vllm") && final_all.contains("DONE   client"),
        "final services must show STOP vllm and DONE client:\n{final_all}"
    );

    // Empty events fallback: legacy runs without events.jsonl retain static snapshot.
    let static_snapshot = session.snapshot.clone();
    let empty_replay =
        super::replay::ArchiveReplayState::new(Vec::new(), Vec::new(), Vec::new(), t0, t_end, true);
    let materialized = empty_replay.materialize_snapshot(&static_snapshot);
    assert_eq!(materialized.scheduler, static_snapshot.scheduler);
    assert_eq!(materialized.services.len(), static_snapshot.services.len());
    assert_eq!(
        materialized.services[0].status,
        static_snapshot.services[0].status
    );
}

#[test]
fn mid_replay_wide_frame_plots_left_aligned_without_false_not_observed_gaps() {
    // 94 seconds of 1 s-sampled history (including realistic 2 s polling jitter
    // like real job 166 where timestamps occasionally step by 2 s) rendered into
    // a 200x60 terminal must plot left-aligned at 1 s per column with trailing
    // blank space and ZERO false `/` / `╱` not-observed slices.
    let mut model = sample_watch_model();
    model.archive_mode = true;
    model.readonly = true;
    model.telemetry.current = Some(WatchTelemetry {
        gpu_nodes: vec![GpuNodeSummary {
            node: Some("node-01".to_string()),
            gpu_count: 1,
            avg_utilization_gpu: Some(72.0),
            memory_used_mib: Some(18_000),
            memory_total_mib: Some(24_564),
            power_draw_w: Some(240.0),
            power_limit_w: Some(450.0),
        }],
        fleet_gpu_util_pct: Some(72.0),
        cpu_util_pct: Some(28.0),
        interval_seconds: Some(1),
        expected_nodes: 1,
        ..WatchTelemetry::default()
    });
    let t0 = 1_797_514_660u64;
    model.snapshot.job_started_at_unix = Some(t0);
    // First sample arrives 1s after job_started_at (normal startup alignment),
    // and every 7th sample advances by 2s instead of 1s (<= 2 * interval jitter).
    let mut history = Vec::new();
    let mut ts = t0 + 1;
    let mut idx = 0u64;
    while ts <= t0 + 94 {
        history.push(TelemetryTickSample {
            at: Some(ts),
            gpu_util_pct: Some(if idx.is_multiple_of(3) { 85.0 } else { 42.0 }),
            vram_pct: Some(73.0),
            vram_used_mib: Some(18_000.0),
            vram_total_mib: Some(24_564.0),
            power_w: Some(240.0),
            power_limit_w: Some(450.0),
            cpu_util_pct: Some(28.0),
            nodes_reporting: 1,
            nodes_expected: 1,
            ..TelemetryTickSample::default()
        });
        idx += 1;
        ts += if idx.is_multiple_of(7) { 2 } else { 1 };
    }
    model.telemetry.history = history.clone();
    model.telemetry.recent = history;
    model.now = t0 + 94;
    model.replay_badge = Some(super::replay::ReplayBadge {
        playing: true,
        speed: 15.0,
        elapsed_seconds: 94,
        total_seconds: 173,
        cursor_index: model.telemetry.history.len(),
        total_ticks: 173,
    });

    // UTF-8 200x60 check.
    let utf8_lines = canonical_frame_lines(&render_watch_frame(&model, 200, 60));
    let title = &utf8_lines[anchor_line(&utf8_lines, " Telemetry ")];
    assert!(
        title.contains("1s per column"),
        "wide mid-replay title should report 1s per column: {title}"
    );
    for label in ["GPU %  ", "VRAM   ", "POWER  ", "CPU %  ", "NODES  "] {
        let row = &utf8_lines[anchor_line(&utf8_lines, label)];
        let inner = &panel_cells(row)[0];
        assert!(
            !inner.contains('\u{2571}'),
            "row {label} at 200x60 must have zero false not-observed slices:\n{row}"
        );
        // Trailing columns beyond 94s must be blank spaces, not stretched hatches.
        assert!(
            row.strip_suffix('\u{2502}')
                .or_else(|| row.strip_suffix('|'))
                .is_some_and(|body| body.ends_with("          ")),
            "row {label} at 200x60 should leave remaining wide axis blank:\n{row}"
        );
    }

    // ASCII 200x60 check: zero `/` not-observed slices AND strictly pure ASCII.
    model.style = StyleContext::plain();
    let ascii_frame = render_watch_frame(&model, 200, 60);
    assert!(
        ascii_frame.is_ascii(),
        "ASCII replay frame must emit zero non-ASCII bytes:\n{ascii_frame}"
    );
    let ascii_lines = canonical_frame_lines(&ascii_frame);
    for label in ["GPU %  ", "VRAM   ", "POWER  ", "CPU %  ", "NODES  "] {
        let row = &ascii_lines[anchor_line(&ascii_lines, label)];
        let inner = &panel_cells(row)[0];
        // Ignore the meter/stats prefix; check the waveform/track tail (after stats).
        let wave_start = inner.find("   ").unwrap_or(0);
        let tail = &inner[wave_start..];
        assert!(
            !tail.contains('/'),
            "ASCII row {label} at 200x60 must have zero false '/' not-observed slices:\n{row}"
        );
    }
}

#[test]
fn terminal_header_uses_shared_run_health_verdict_and_jobs_strip_uses_fail_glyph() {
    use crate::insight::run_telemetry::RunTelemetryHeadline;

    // 1. 0% telemetry warns with amber ▲.
    let mut zero_model = sample_watch_model();
    zero_model.style = StyleContext::for_test(true, true);
    zero_model.snapshot = completed(zero_model.snapshot);
    zero_model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(0.0),
            largest_gap_s: 60.0,
            unobserved_seconds: Some(60.0),
            interval_seconds: 5,
            sample_count: 0,
            observed_nodes: 0,
            expected_nodes: 1,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 5,
        gpu_util: None,
        cpu_util: None,
        energy_wh: None,
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(60),
        t0_unix: 1000,
        t_end_unix: 1060,
        ticks: Vec::new(),
    });
    let zero_frame = render_watch_frame(&zero_model, 120, 30);
    let zero_row = zero_frame.lines().nth(2).expect("attention row");
    assert!(
        zero_row.contains("\x1b[33m\u{25b2}\x1b[39m COMPLETED"),
        "0% telemetry must warn with amber ▲: {zero_row:?}"
    );

    // 2. <95% uptime (71%) warns with amber ▲.
    let mut partial_model = zero_model.clone();
    partial_model
        .telemetry
        .finished
        .as_mut()
        .unwrap()
        .headline
        .telemetry_uptime_pct = Some(71.2);
    partial_model
        .telemetry
        .finished
        .as_mut()
        .unwrap()
        .headline
        .unobserved_seconds = Some(29.0);
    let partial_frame = render_watch_frame(&partial_model, 120, 30);
    let partial_row = partial_frame.lines().nth(2).expect("attention row");
    assert!(
        partial_row.contains("\x1b[33m\u{25b2}\x1b[39m COMPLETED"),
        "<95% uptime must warn with amber ▲: {partial_row:?}"
    );

    // 3. `complete` with a small tail (96.8%, 4s tail) stays green ✓.
    let mut complete_model = zero_model.clone();
    let run = complete_model.telemetry.finished.as_mut().unwrap();
    run.headline.telemetry_uptime_pct = Some(96.8);
    run.headline.unobserved_seconds = Some(4.0);
    run.headline.largest_gap_s = 0.0;
    run.headline.allocation_evidence = Some(AllocationEvidence::Complete);
    run.energy_evidence = AllocationEvidence::Complete;
    run.idle_evidence = AllocationEvidence::Complete;
    let complete_frame = render_watch_frame(&complete_model, 120, 30);
    let complete_row = complete_frame.lines().nth(2).expect("attention row");
    assert!(
        complete_row.contains("\x1b[32m\u{2713}\x1b[39m COMPLETED"),
        "complete run with small tail must stay green ✓: {complete_row:?}"
    );

    // 4. Failed job uses ✗ (not ▲) in the jobs strip.
    assert_eq!(
        ListedJobState::Failed.glyph(&Glyphs::for_style(&StyleContext::for_test(false, true))),
        "\u{2717}"
    );
}

// ---------------------------------------------------------------------------
// Telemetry visuals: chart height, hues, coverage, help groups
// ---------------------------------------------------------------------------

/// Rows of the telemetry panel from its title to its bottom border.
fn telemetry_panel_rows(frame: &str) -> Vec<String> {
    let rows = frame.split('\n').collect::<Vec<_>>();
    let title = rows
        .iter()
        .position(|row| strip_ansi(row).contains(" Telemetry "))
        .expect("telemetry panel");
    let height = rows[title..]
        .iter()
        .position(|row| {
            let row = strip_ansi(row);
            row.starts_with('\u{2570}') || (row.starts_with("+-") && !row.contains("Telemetry"))
        })
        .expect("panel bottom");
    rows[title..=title + height]
        .iter()
        .map(|row| (*row).to_string())
        .collect()
}

#[test]
fn telemetry_charts_grow_with_the_terminal_in_every_glyph_mode() {
    // Borders, the node track, and the ruler, plus four charts.
    for (height, chart_rows) in [(30, 1), (35, 1), (36, 2), (49, 2), (50, 3), (60, 3)] {
        for (color, unicode) in [(true, true), (false, true), (true, false), (false, false)] {
            let mut model = telemetry_model();
            model.style = StyleContext::for_test(color, unicode);
            let frame = render_watch_frame(&model, 160, height);
            assert_frame_fits(&frame, 160, height);
            assert_eq!(
                telemetry_panel_rows(&frame).len(),
                4 + 4 * chart_rows,
                "height {height}:\n{frame}"
            );
            assert_eq!(frame.contains('\x1b'), color);
            if !unicode {
                assert!(frame.is_ascii(), "{frame}");
            }
        }
    }
}

#[test]
fn tall_waveforms_stack_the_block_ramp_across_rows() {
    let mut model = telemetry_model();
    // A steady 60% on a three-row chart: a full row, a partial row, a blank.
    for sample in &mut model.telemetry.history {
        sample.gpu_util_pct = Some(60.0);
        sample.nodes_reporting = 2;
    }
    for (style, full, partial) in [
        (plain_style(), '\u{2588}', '\u{2587}'),
        (StyleContext::plain(), '#', '*'),
    ] {
        model.style = style;
        let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 50));
        let baseline = anchor_line(&lines, "GPU %  ");
        // `panel_cells` trims, so count the drawn cells.
        let drawn = |line: &str, glyph: char| {
            let wave = waveform_of(line);
            assert!(wave.chars().all(|cell| cell == glyph), "{wave}");
            wave.chars().count()
        };
        assert_eq!(drawn(&lines[baseline], full), 81);
        assert_eq!(drawn(&lines[baseline - 1], partial), 81);
        assert_eq!(waveform_of(&lines[baseline - 2]), "");
    }
}

#[test]
fn each_telemetry_series_has_its_own_hue() {
    let mut model = telemetry_model();
    model.style = StyleContext::for_test(true, true);
    for sample in &mut model.telemetry.history {
        sample.vram_pct = Some(50.0);
        sample.power_w = Some(300.0);
    }
    let frame = render_watch_frame(&model, 120, 30);
    let rows = telemetry_panel_rows(&frame);
    for (label, hue) in [
        ("GPU %", "\x1b[32m"),
        ("VRAM", "\x1b[34m"),
        ("POWER", "\x1b[35m"),
        ("CPU %", "\x1b[2m"),
    ] {
        let row = rows
            .iter()
            .find(|row| strip_ansi(row).contains(&format!("{label} ")))
            .expect("series row");
        // The meter and the waveform share the hue.
        assert!(row.contains(&format!("{hue}\u{2584}")), "{label}: {row:?}");
        assert!(
            ["\u{2581}", "\u{2584}", "\u{2585}", "\u{2588}"]
                .iter()
                .any(|bar| row
                    .rsplit_once("\u{00b7}")
                    .is_some_and(|(_, wave)| wave.contains(&format!("{hue}{bar}")))),
            "{label}: {row:?}"
        );
        assert!(!row.contains("\x1b[36m"), "{label}: {row:?}");
    }
}

#[test]
fn observed_coverage_is_dim_and_only_gaps_are_amber() {
    let mut model = telemetry_model();
    model.style = StyleContext::for_test(true, true);
    let nodes_row = |model: &WatchModel| {
        telemetry_panel_rows(&render_watch_frame(model, 120, 30))
            .into_iter()
            .find(|row| strip_ansi(row).contains("NODES "))
            .expect("node track")
    };
    let row = nodes_row(&model);
    assert!(row.contains("\x1b[2m\u{2500}"), "{row:?}");
    assert!(row.contains("\x1b[33m\u{2571}"), "{row:?}");
    assert!(row.contains("\x1b[33m\u{2592}"), "{row:?}");
    assert!(!row.contains("\x1b[32m"), "{row:?}");

    // Full coverage carries no alarm at all.
    for sample in &mut model.telemetry.history {
        sample.gpu_util_pct = Some(50.0);
        sample.nodes_reporting = 2;
    }
    let row = nodes_row(&model);
    assert!(!row.contains("\x1b[33m"), "{row:?}");
}

#[test]
fn telemetry_uptime_has_one_tone_at_every_size() {
    let mut model = telemetry_model();
    model.style = StyleContext::for_test(true, true);
    let warned = |model: &WatchModel, width: usize, height: usize| {
        let frame = render_watch_frame(model, width, height);
        let row = frame
            .split('\n')
            .find(|row| {
                let plain = strip_ansi(row);
                plain.contains("telemetry uptime")
                    && (plain.contains("NODES") || plain.contains("TELEMETRY"))
            })
            .unwrap_or_else(|| panic!("coverage at {width}x{height}:\n{frame}"));
        row.contains("\x1b[33m2/2")
    };
    let sizes = [(80, 24), (120, 40), (200, 60)];
    // 95% measured: calm. The same run with a long outage: a warning.
    for (width, height) in sizes {
        assert!(!warned(&model, width, height), "{width}x{height}");
    }
    for sample in &mut model.telemetry.history[40..70] {
        sample.gpu_util_pct = None;
        sample.cpu_util_pct = None;
    }
    for (width, height) in sizes {
        assert!(warned(&model, width, height), "{width}x{height}");
    }
}

#[test]
fn state_glyphs_are_the_design_tokens() {
    let all_tokens = crate::design_tokens::design_tokens();
    let tokens = &all_tokens.glyphs;
    let telemetry = &all_tokens.telemetry_glyphs;
    let unicode = Glyphs::for_style(&StyleContext::for_test(false, true));
    let ascii = Glyphs::for_style(&StyleContext::for_test(false, false));
    for (glyphs, is_unicode) in [(unicode, true), (ascii, false)] {
        assert_eq!(glyphs.fail, tokens.action_required.select(is_unicode));
        assert_eq!(glyphs.warn, tokens.degraded.select(is_unicode));
        assert_eq!(glyphs.active, tokens.healthy.select(is_unicode));
        assert_eq!(glyphs.live, tokens.healthy.select(is_unicode));
        assert_eq!(glyphs.delayed, tokens.healthy.select_hollow(is_unicode));
        assert_eq!(glyphs.starting, tokens.progressing.select(is_unicode));
        assert_eq!(glyphs.full, telemetry.useful_compute.select(is_unicode));
        assert_eq!(glyphs.shade, telemetry.declared_idle.select(is_unicode));
        assert_eq!(glyphs.hatch, telemetry.not_observed.select(is_unicode));
        assert_eq!(glyphs.ge, telemetry.lower_bound_prefix.select(is_unicode));
    }
    assert_eq!(unicode.ok, tokens.completed.unicode);
    assert_eq!(
        ascii.ok,
        tokens.completed.tui_2col.as_deref().expect("tui_2col")
    );
    assert_eq!(unicode.none, all_tokens.typography.null_placeholder);
    assert_eq!(ascii.none, "--");
    assert_eq!(unicode.nav_vertical, "\u{2191}\u{2193}");
    assert_eq!(ascii.nav_vertical, "j/k");
    assert_eq!(unicode.replay_step, "\u{2190}/\u{2192}");
    assert_eq!(ascii.replay_step, "[/]");
    assert!(ascii.nav_vertical.is_ascii());
    assert!(ascii.replay_step.is_ascii());

    // The status row and the jobs strip mark a failed job alike.
    for unicode in [true, false] {
        let mut model = sample_watch_model();
        model.style = StyleContext::for_test(false, unicode);
        model.snapshot.scheduler = SchedulerStatus {
            state: "FAILED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: true,
            detail: None,
        };
        let job = |id: &str| ListedJob {
            record: SubmissionRecord {
                job_id: id.into(),
                ..model.snapshot.record.clone()
            },
            name: "train".into(),
            state: ListedJobState::Failed,
            state_at_unix: None,
        };
        model.jobs.jobs = vec![job("12345"), job("12300")];
        model.jobs.total = 2;
        let fail = if unicode { "\u{2717}" } else { "x" };
        for (width, height) in [(80, 24), (120, 40), (200, 60)] {
            let lines = canonical_frame_lines(&render_watch_frame(&model, width, height));
            assert!(
                lines
                    .iter()
                    .any(|line| line.starts_with(&format!("{fail} FAILED"))),
                "{width}x{height}: {lines:#?}"
            );
            if height == 24 {
                // The advice for the failure takes the strip's room.
                assert!(lines[4].starts_with("Fix "), "{lines:#?}");
                continue;
            }
            let strip = &lines[anchor_line(&lines, "JOBS  ")];
            assert!(strip.contains(&format!("[{fail} 12345")), "{strip}");
            assert!(strip.contains(&format!("{fail} 12300")), "{strip}");
        }
    }
}

#[test]
fn the_phase_strip_sits_directly_above_the_charts() {
    let mut model = telemetry_model();
    model.snapshot.phase_strip = Some(train_phase_strip());
    let job = |id: &str| ListedJob {
        record: SubmissionRecord {
            job_id: id.into(),
            ..model.snapshot.record.clone()
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    model.jobs.jobs = vec![job("12345"), job("12300")];
    model.jobs.total = 2;
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 40));
    let phase = anchor_line(&lines, "PHASE ");
    assert_eq!(phase + 1, anchor_line(&lines, " Telemetry "), "{lines:#?}");
    // `PHASE` lines up with the chart labels below it.
    let column = |line: &str, label: &str| line.find(label).expect("label");
    assert_eq!(
        column(&lines[phase], "PHASE"),
        column(&lines[anchor_line(&lines, "GPU %  ")], "GPU %"),
    );
}

#[test]
fn help_groups_the_keybindings_under_titles() {
    let mut model = sample_watch_model();
    model.overlays.help_open = true;
    const TITLES: [&str; 5] = ["NAV", "LOGS", "TELEMETRY", "ACTIONS", "COPY"];
    let heading = |title: &str| format!("{title} \u{2500}\u{2500}");

    // Wide: NAV and LOGS head two columns.
    let lines = canonical_frame_lines(&render_watch_frame(&model, 120, 40));
    let top = anchor_line(&lines, &heading("NAV"));
    assert!(lines[top].contains(&heading("LOGS")), "{}", lines[top]);
    for title in TITLES {
        anchor_line(&lines, &heading(title));
    }
    // Keys that differ only in case are told apart by their group.
    let row = |needle: &str| anchor_line(&lines, needle);
    assert!(row("f           find in logs") < row(&heading("TELEMETRY")));
    assert!(row("P           cycle telemetry panel") > row(&heading("TELEMETRY")));
    assert!(row("D F         service DAG / files") > row(&heading("ACTIONS")));
    assert!(row("y           copy a command or line") > row(&heading("COPY")));

    // Narrow and tall: one column, the groups in reading order.
    let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 50));
    let rows = TITLES.map(|title| anchor_line(&lines, &heading(title)));
    assert!(rows.is_sorted(), "{rows:?}");

    // The jobs keys still leave every binding on one 80x24 screen.
    let job = |id: &str| ListedJob {
        record: SubmissionRecord {
            job_id: id.into(),
            ..model.snapshot.record.clone()
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    model.jobs.jobs = vec![job("12345"), job("12300")];
    let frame = render_watch_frame(&model, 80, 24);
    assert_frame_fits(&frame, 80, 24);
    assert!(!frame.contains("more below"), "{frame}");
    model.style = StyleContext::plain();
    assert!(render_watch_frame(&model, 80, 24).is_ascii());
}

#[test]
fn merged_logs_color_services_by_name_order() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let style = StyleContext::for_test(true, true);
    // Dependency order lists the server first; `logs` lists names in order.
    let services = ["server", "client"].map(|name| {
        let mut row = service_fixture(name, "running");
        row.path = tmpdir.path().join(format!("{name}.log"));
        fs::write(&row.path, "line\n").expect("log");
        row
    });
    let logs = AllLogs::build(&services, 10, &style);
    let text = logs.ring.lines().join("\n");
    assert!(
        text.contains(&style.service_log_prefix_indexed("client", 0)),
        "{text:?}"
    );
    assert!(
        text.contains(&style.service_log_prefix_indexed("server", 1)),
        "{text:?}"
    );
}

#[test]
fn finished_run_populates_per_node_gpu_nodes_on_each_tick_for_multi_node_replay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = finished_job_with_telemetry(tmpdir.path());
    let run = load_finished_run(&record, None).expect("finished run");
    let full_two_node_ticks = run
        .ticks
        .iter()
        .filter(|tick| tick.gpu_nodes.len() == 2)
        .count();
    let partial_one_node_ticks = run
        .ticks
        .iter()
        .filter(|tick| tick.gpu_nodes.len() == 1)
        .count();
    assert!(
        full_two_node_ticks > 0,
        "multi-node finished run must populate per-node gpu_nodes on fully observed ticks"
    );
    assert!(
        partial_one_node_ticks > 0,
        "multi-node finished run must reflect single-node coverage on partial ticks"
    );
}

/// Fake `squeue` and `scancel` around one state file: `scancel` records its
/// arguments and, like Slurm, cancels only a job its `--state` filter matches.
#[cfg(unix)]
struct FakeQueue {
    root: tempfile::TempDir,
}

#[cfg(unix)]
impl FakeQueue {
    fn new(state: &str) -> Self {
        let queue = Self {
            root: tempfile::tempdir().expect("tmpdir"),
        };
        fs::write(queue.path("state"), state).expect("state");
        queue.script("squeue", "echo \"$(cat \"$dir/state\")|Priority|N/A\"");
        queue.script(
            "scancel",
            "echo \"$*\" >> \"$dir/scancel.log\"\n\
             if [[ \"$(cat \"$dir/state\")\" == PENDING ]]; then printf CANCELLED > \"$dir/state\"; fi",
        );
        queue
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.path().join(name)
    }

    fn script(&self, name: &str, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        let path = self.path(name);
        let text = format!(
            "#!/bin/bash\nset -euo pipefail\ndir='{}'\n{body}\n",
            self.root.path().display()
        );
        fs::write(&path, text).expect("script");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("mode");
    }

    fn scancel_calls(&self) -> String {
        fs::read_to_string(self.path("scancel.log")).unwrap_or_default()
    }

    /// A watched Slurm job that was queued when the screen last heard of it.
    fn harness(&self) -> WatchHarness {
        let mut snapshot = local_snapshot(self.root.path());
        snapshot.record.backend = SubmissionBackend::Slurm;
        snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
        let mut harness = WatchHarness::new(snapshot);
        harness.options.squeue_bin = self.path("squeue").display().to_string();
        harness.prefs.scancel_bin = self.path("scancel").display().to_string();
        harness
    }
}

#[cfg(unix)]
#[test]
fn stopping_a_queued_job_withdraws_it_and_never_reports_a_graceful_stop() {
    let queue = FakeQueue::new("PENDING");
    let harness = queue.harness();
    let record = harness.snapshot.record.clone();
    let run = harness.run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    let frames = run.frames.join("\n");
    assert!(frames.contains("Withdraw queued job"), "{frames}");
    assert!(!frames.contains("graceful stop"), "{frames}");
    assert_eq!(queue.scancel_calls(), "--state=PENDING 12345\n");
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("job 12345 withdrawn from the queue")
    );
    // No control request is left for a supervisor that does not exist.
    assert!(control_requests(&record).is_empty());
}

#[cfg(unix)]
#[test]
fn withdrawing_a_job_that_just_started_leaves_it_running_and_says_so() {
    // The screen still says PENDING while Slurm has started the job.
    let queue = FakeQueue::new("RUNNING");
    let run = queue.harness().run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
    ]);
    assert_eq!(queue.scancel_calls(), "--state=PENDING 12345\n");
    assert_eq!(
        fs::read_to_string(queue.path("state")).expect("state"),
        "RUNNING"
    );
    assert_eq!(
        run.result.state.notice.as_deref(),
        Some("job 12345 had already started (RUNNING); nothing was withdrawn")
    );
}

#[test]
fn a_job_that_leaves_the_queue_during_the_prompt_is_not_withdrawn() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.record.backend = SubmissionBackend::Slurm;
    snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::WithdrawQueued)
    );
    session.after_render(None, true, None);
    session.snapshot.scheduler = status("RUNNING", SchedulerSource::Squeue);
    let effect = session.handle_confirm_key(ConfirmAction::WithdrawQueued, ConfirmKey::Yes);
    assert_eq!(effect, InputEffect::None);
    let notice = session.notices.notice.clone().unwrap_or_default();
    assert!(notice.contains("the job has started"), "{notice}");
    assert!(notice.contains("no request sent"), "{notice}");
}

#[test]
fn a_job_without_a_supervisor_offers_no_restart_and_no_graceful_stop() {
    for (state, offers_withdraw, notice) in [
        ("PENDING", true, "restart: the job is not running yet"),
        ("REQUEUE_HOLD", true, "restart: the job is not running yet"),
        ("CONFIGURING", false, "restart: the job is not running yet"),
        (
            "WAITING_FOR_SCHEDULER",
            false,
            "restart: the job is not running yet",
        ),
        (
            "WAITING_FOR_ACCOUNTING",
            false,
            "restart: the job is not running yet",
        ),
        ("COMPLETING", false, "restart: the job is not running yet"),
        ("STAGE_OUT", false, "restart: the job is not running yet"),
        ("SUSPENDED", false, "restart: the job is not running yet"),
        ("STOPPED", false, "restart: the job is not running yet"),
        ("UNKNOWN", false, "restart: the job is not running yet"),
    ] {
        let mut model = sample_watch_model();
        model.snapshot.scheduler = status(state, SchedulerSource::Squeue);
        let footer = render_watch_frame(&model, 120, 30)
            .lines()
            .last()
            .unwrap_or_default()
            .to_string();
        assert!(!footer.contains("r restart"), "{state}: {footer}");
        assert!(!footer.contains("c stop"), "{state}: {footer}");
        assert_eq!(
            footer.contains("c withdraw"),
            offers_withdraw,
            "{state}: {footer}"
        );

        let record = model.snapshot.record.clone();
        let mut session = session_for(&record, model.snapshot.clone());
        session.handle_key(WatchKey::Restart);
        assert_eq!(session.overlays.input_mode, InputMode::Normal);
        assert_eq!(session.notices.notice.as_deref(), Some(notice));
        session.handle_key(WatchKey::GracefulCancel);
        assert_ne!(
            session.overlays.input_mode,
            InputMode::Confirm(ConfirmAction::GracefulCancel)
        );
        assert!(control_requests(&record).is_empty());
    }
}

/// How much a person has to read before the panes on a small terminal.
#[test]
fn the_small_screen_stays_within_its_text_limits() {
    let running = sample_watch_model();
    let mut failed = sample_watch_model();
    failed.snapshot.scheduler = SchedulerStatus {
        state: "OUT_OF_MEMORY".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    failed.snapshot.services[0].status = Some("failed".into());
    failed.snapshot.services[0].last_exit_code = Some(137);
    let mut busy = telemetry_model();
    busy.snapshot.phase_strip = Some(train_phase_strip());
    let job = |id: &str| ListedJob {
        record: SubmissionRecord {
            job_id: id.into(),
            ..busy.snapshot.record.clone()
        },
        name: "train".into(),
        state: ListedJobState::Running,
        state_at_unix: None,
    };
    busy.jobs.jobs = vec![job("12345"), job("12300")];
    busy.jobs.total = 2;
    for (name, model, header_rows) in [
        ("running", &running, 4),
        ("failed", &failed, 5),
        ("busy", &busy, 4),
    ] {
        let lines = canonical_frame_lines(&render_watch_frame(model, 80, 24));
        let panes = anchor_line(&lines, "[Services]");
        assert!(panes <= header_rows, "{name}: {lines:#?}");
        let hints = lines[23].split("  ").filter(|hint| !hint.trim().is_empty());
        assert!(hints.count() <= 8, "{name}: {}", lines[23]);
    }

    let mut model = running.clone();
    model.overlays.help_open = true;
    let help = render_watch_frame(&model, 80, 24);
    assert!(!help.contains("more below"), "{help}");

    for action in [
        ConfirmAction::RestartService,
        ConfirmAction::GracefulCancel,
        ConfirmAction::WithdrawQueued,
    ] {
        let mut model = running.clone();
        model.overlays.input_mode = InputMode::Confirm(action);
        model.overlays.pending_confirm_service = Some("api".into());
        let lines = canonical_frame_lines(&render_watch_frame(&model, 80, 24));
        let top = anchor_line(&lines, " Confirm ");
        let text = (1..lines.len() - top)
            .map(|offset| boxed_line(&lines, top, offset))
            .take_while(|line| !line.starts_with('\u{2500}'))
            .filter(|line| !line.is_empty())
            .count();
        assert!((2..=4).contains(&text), "{action:?}: {text} lines");
    }
}

#[test]
fn centered_overlays_emit_no_ansi_under_plain_style_and_dim_both_margins_in_color() {
    for (title, setup) in [
        (
            " Keybindings ",
            (|m: &mut WatchModel| m.overlays.help_open = true) as fn(&mut WatchModel),
        ),
        (" Copy to clipboard ", |m: &mut WatchModel| {
            m.overlays.input_mode = InputMode::CopyMenu
        }),
        (" Confirm ", |m: &mut WatchModel| {
            m.overlays.input_mode = InputMode::Confirm(ConfirmAction::GracefulCancel);
        }),
    ] {
        let mut plain = sample_watch_model();
        plain.style = plain_style();
        setup(&mut plain);
        let plain_frame = render_watch_frame(&plain, 120, 30);
        assert!(
            !plain_frame.contains('\x1b'),
            "NO_COLOR overlay {title} leaked ANSI escape:\n{plain_frame:?}"
        );

        let mut colored = sample_watch_model();
        colored.style = StyleContext::for_test(true, true);
        setup(&mut colored);
        let color_frame = render_watch_frame(&colored, 120, 30);
        // The modal's top border row should dim its left margin when left >= 6.
        let border_row = color_frame
            .lines()
            .find(|line| line.contains(title))
            .unwrap_or_else(|| panic!("missing framed overlay title {title}:\n{color_frame}"));
        let left_margin = border_row
            .split('\u{250c}')
            .next()
            .expect("left margin before border");
        assert!(
            left_margin.starts_with("\u{1b}[2m"),
            "expected dimmed left margin beside {title} modal: {left_margin:?}"
        );
    }
}

#[test]
fn copy_menu_compacts_on_short_terminals_and_labels_archive_export_as_verify() {
    let mut short = sample_watch_model();
    short.overlays.input_mode = InputMode::CopyMenu;
    let frame = render_watch_frame(&short, 80, 14);
    assert!(frame.contains("x export"), "{frame}");
    assert!(frame.contains("y "), "{frame}");

    let mut archive = sample_watch_model();
    archive.archive_mode = true;
    archive.hint_context.archive_root = Some("/tmp/archive".into());
    archive.overlays.input_mode = InputMode::CopyMenu;
    let frame = render_watch_frame(&archive, 100, 24);
    assert!(frame.contains("x verify"), "{frame}");
    assert!(frame.contains("--verify"), "{frame}");
    let (_, label) = super::actions::copy_menu_command(
        CopyKey::Export,
        &archive.snapshot.record,
        None,
        &archive.hint_context,
        true,
    )
    .expect("archive verify copy command");
    assert_eq!(label, "verify command");
}

#[test]
fn queued_help_and_narrow_queued_log_pane_stay_clean_and_truthful() {
    let mut queued = sample_watch_model();
    queued.snapshot.scheduler = status("PENDING", SchedulerSource::Squeue);
    queued.telemetry.requested_resources = vec![
        "2 nodes".into(),
        "4 tasks per node".into(),
        "8 CPUs per task".into(),
        "1 GPU per task".into(),
    ];
    queued.overlays.help_open = true;
    let help = render_watch_frame(&queued, 100, 24);
    assert!(help.contains("detach (stays queued)"), "{help}");
    assert!(!help.contains("detach (job runs on)"), "{help}");

    queued.overlays.help_open = false;
    // At narrow width 21 (content_width 17 < 18), lynx must be hidden and prose must wrap cleanly.
    let narrow = render_watch_frame(&queued, 21, 28);
    assert!(!narrow.contains("z Z"), "{narrow}");
    assert!(narrow.contains("queue."), "{narrow}");
    // At width 40 (content_width 36), prose wraps cleanly without chopping "place in the queue."
    let mid = render_watch_frame(&queued, 40, 24);
    assert!(mid.contains("place in"), "{mid}");
    assert!(mid.contains("queue."), "{mid}");
}

#[test]
fn newly_ready_highlight_prunes_failed_services_and_preserves_staggered_ready() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.services.truncate(1);
    snapshot.services[0].service_name = "db".into();
    snapshot.services[0].healthy = Some(false);
    let mut api = snapshot.services[0].clone();
    api.service_name = "api".into();
    api.healthy = Some(false);
    snapshot.services.push(api);
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());

    let t0 = Instant::now();
    // t0: db becomes ready.
    let mut snap1 = snapshot.clone();
    snap1.services[0].healthy = Some(true);
    session.apply_worker(
        super::worker::DrainedWorker {
            snapshot: Some(Ok(Box::new(snap1.clone()))),
            ..super::worker::DrainedWorker::default()
        },
        t0,
    );
    assert_eq!(session.notices.newly_ready, vec!["db".to_string()]);

    // t0 + 500ms: api becomes ready while db is still ready -> both stay highlighted.
    let mut snap2 = snap1.clone();
    snap2.services[1].healthy = Some(true);
    session.apply_worker(
        super::worker::DrainedWorker {
            snapshot: Some(Ok(Box::new(snap2.clone()))),
            ..super::worker::DrainedWorker::default()
        },
        t0 + Duration::from_millis(500),
    );
    assert_eq!(
        session.notices.newly_ready,
        vec!["db".to_string(), "api".to_string()]
    );

    // t0 + 700ms: db fails -> db is immediately pruned from newly_ready, api stays.
    let mut snap3 = snap2;
    snap3.services[0].status = Some("failed".into());
    snap3.services[0].last_exit_code = Some(1);
    session.apply_worker(
        super::worker::DrainedWorker {
            snapshot: Some(Ok(Box::new(snap3))),
            ..super::worker::DrainedWorker::default()
        },
        t0 + Duration::from_millis(700),
    );
    assert_eq!(session.notices.newly_ready, vec!["api".to_string()]);
}

#[test]
fn widened_finished_chart_aligns_nodes_track_with_waveform_gaps() {
    let mut model = telemetry_model();
    model.style = plain_style();
    model.snapshot.scheduler = SchedulerStatus {
        state: "COMPLETED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };
    let make_tick = |ts: u64, util: f64| TelemetryTickSample {
        at: Some(ts),
        gpu_util_pct: Some(util),
        vram_pct: Some(25.0),
        power_w: Some(150.0),
        cpu_util_pct: Some(20.0),
        nodes_reporting: 1,
        nodes_expected: 1,
        ..TelemetryTickSample::default()
    };
    let ticks = vec![make_tick(1_000, 80.0), make_tick(1_020, 80.0)];
    model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(60.0),
            largest_gap_s: 15.0,
            unobserved_seconds: Some(10.0),
            interval_seconds: 5,
            sample_count: 2,
            observed_nodes: 1,
            expected_nodes: 1,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 5,
        gpu_util: None,
        cpu_util: None,
        energy_wh: None,
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        // Exercise the live-nodes-track fallback on a finished run with a 15s gap.
        coverage_windows: Vec::new(),
        wall_seconds: Some(25),
        t0_unix: 1_000,
        t_end_unix: 1_025,
        ticks,
    });
    let g = Glyphs::for_style(&model.style);
    let fm = WatchFrameModel::from(&model);
    let panel = super::charts::render_telemetry_panel(&fm, &g, 100, false, 1);
    let gpu_row = panel
        .rows
        .iter()
        .find(|row| row.contains("GPU %"))
        .expect("GPU row");
    let nodes_row = panel
        .rows
        .iter()
        .find(|row| row.contains("NODES"))
        .expect("NODES row");
    let hatch = g.hatch.chars().next().expect("hatch glyph");
    let gpu_gap_cols: Vec<usize> = gpu_row
        .chars()
        .enumerate()
        .filter_map(|(i, ch)| (ch == hatch).then_some(i))
        .collect();
    let nodes_gap_cols: Vec<usize> = nodes_row
        .chars()
        .enumerate()
        .filter_map(|(i, ch)| (ch == hatch).then_some(i))
        .collect();
    assert!(
        !gpu_gap_cols.is_empty(),
        "expected gap in GPU row:\n{gpu_row}"
    );
    assert_eq!(
        gpu_gap_cols, nodes_gap_cols,
        "widened NODES track must align gap cells with GPU waveform:\n{gpu_row}\n{nodes_row}"
    );
}

#[test]
fn failed_finished_run_retains_uptime_in_telemetry_nodes_text() {
    let mut model = telemetry_model();
    model.snapshot.scheduler = SchedulerStatus {
        state: "FAILED".into(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(72.0),
            largest_gap_s: 28.0,
            unobserved_seconds: Some(28.0),
            interval_seconds: 5,
            sample_count: 14,
            observed_nodes: 1,
            expected_nodes: 1,
            allocation_evidence: Some(AllocationEvidence::LowerBound),
        },
        findings: Vec::new(),
        pattern_interval_seconds: 5,
        gpu_util: None,
        cpu_util: None,
        energy_wh: None,
        energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_seconds: None,
        idle_evidence: AllocationEvidence::LowerBound,
        partial_stretches: Vec::new(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(100),
        t0_unix: 1_000,
        t_end_unix: 1_100,
        ticks: Vec::new(),
    });
    let g = Glyphs::for_style(&model.style);
    let fm = WatchFrameModel::from(&model);
    let text = telemetry_nodes_text(&fm, &g);
    assert!(text.contains("telemetry uptime 72%"), "{text}");
}

#[test]
fn requested_resources_formats_tasks_per_node_and_gpus_per_task() {
    let mut record = sample_watch_model().snapshot.record;
    record.config_snapshot_yaml = Some(
        r#"
version: "2"
slurm:
  nodes: 2
  ntasks_per_node: 4
  cpus_per_task: 8
  gpus_per_task: 1
  mem: 64G
services:
  app:
    image: alpine:3.20
    command: ["true"]
"#
        .to_string(),
    );
    let items = super::telemetry::requested_resources(&record);
    assert!(items.contains(&"2 nodes".to_string()), "{items:?}");
    assert!(items.contains(&"4 tasks per node".to_string()), "{items:?}");
    assert!(items.contains(&"8 CPUs per task".to_string()), "{items:?}");
    assert!(items.contains(&"1 GPU per task".to_string()), "{items:?}");
}

#[test]
fn withdraw_already_ended_and_overlay_only_phase_strip_render_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot);
    session.report_withdrawal(Ok(crate::job::lifecycle::WithdrawOutcome::AlreadyEnded {
        state: "DEADLINE".into(),
    }));
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("job 12345 had already ended (DEADLINE); nothing was withdrawn")
    );

    let mut model = sample_watch_model();
    model.snapshot.phase_strip = Some(crate::job::LivePhaseStrip {
        main_phases: Vec::new(),
        active_overlays: vec![crate::job::LivePhaseOverlayItem {
            track: "io".into(),
            name: "checkpoint".into(),
            elapsed_seconds: 12,
            overrun: false,
        }],
    });
    let g = Glyphs::for_style(&plain_style());
    let fm = WatchFrameModel::from(&model);
    let strip = super::header::render_phase_strip(&fm, &g, 100).expect("overlay strip");
    assert!(strip.contains("PHASE [io:checkpoint 12s]"), "{strip:?}");
    assert!(!strip.contains("PHASE  "), "{strip:?}");
    let status_row = super::header::header_status_row(&fm, &g, 100);
    assert!(!status_row.contains("queue"), "{status_row:?}");
}

#[test]
fn selected_detail_lines_omits_orphan_divider_and_dash_node() {
    let mut model = sample_watch_model();
    model.snapshot.services[0].nodelist = None;
    model.snapshot.services[0].nodes = Some(1);
    model.snapshot.services[0].ntasks = Some(1);
    model.snapshot.services[0].failure_policy_mode = None;
    model.snapshot.services[0].launcher_pid = None;
    let frame = render_watch_frame(&model, 120, 30);
    assert!(!frame.contains("node   -"), "{frame}");
}

#[cfg(unix)]
#[test]
fn ctrl_c_interrupts_slow_queued_job_withdrawal() {
    let queue = FakeQueue::new("PENDING");
    queue.script("scancel", "sleep 10");
    let started = Instant::now();
    let run = queue.harness().run([
        normal(WatchKey::GracefulCancel),
        WatchInput::Confirm(ConfirmKey::Yes),
        normal(WatchKey::Interrupt),
    ]);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "Ctrl-C should interrupt withdrawal promptly, took {:?}",
        started.elapsed()
    );
    assert!(matches!(run.result.outcome, WatchOutcome::Interrupted(_)));
}

#[test]
fn session_key_handling_overlays_search_navigation_confirm_and_worker_updates() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut snapshot = local_snapshot(tmpdir.path());
    snapshot.services[0].healthy = Some(false);
    write_log(
        &snapshot,
        "api",
        "info startup ok\nWARN slow cache\nERROR connection refused\ninfo recovered\nERROR timeout on shard 2\n",
    );
    write_log(&snapshot, "worker", "worker boot\nERROR worker crash\n");
    let record = snapshot.record.clone();
    let mut session = session_for(&record, snapshot.clone());
    session.note_terminal_size(120, 30);

    // 1. CycleBandMode, CycleTelemetryWindow, CycleSort, ToggleWrap, ToggleMouse, Moved.
    assert_eq!(
        session.handle_key(WatchKey::CycleBandMode),
        InputEffect::None
    );
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("telemetry band: on")
    );
    session.handle_key(WatchKey::CycleBandMode);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("telemetry band: off")
    );
    session.handle_key(WatchKey::CycleBandMode);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("telemetry band: auto")
    );

    session.handle_key(WatchKey::CycleTelemetryWindow);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .unwrap_or("")
            .starts_with("telemetry window:")
    );
    let before_sort = session.sort_mode;
    session.handle_key(WatchKey::CycleSort);
    assert_ne!(session.sort_mode, before_sort);
    let before_wrap = session.logs.wrap;
    session.handle_key(WatchKey::ToggleWrap);
    assert_ne!(session.logs.wrap, before_wrap);
    let effect = session.handle_key(WatchKey::ToggleMouse);
    assert_eq!(effect, InputEffect::SetMouse(session.mouse_enabled));
    session.handle_key(WatchKey::Moved("moved hint"));
    assert_eq!(session.notices.notice.as_deref(), Some("moved hint"));

    // 2. Overlays & scroll_overlay + escape precedence.
    session.handle_key(WatchKey::ShowDetail);
    session.handle_key(WatchKey::ToggleDag);
    session.handle_key(WatchKey::ToggleEvidence);
    session.handle_key(WatchKey::ToggleFiles);
    session.handle_key(WatchKey::Help);
    for key in [
        WatchKey::Down,
        WatchKey::ScrollDown,
        WatchKey::PageDown,
        WatchKey::Up,
        WatchKey::ScrollUp,
        WatchKey::PageUp,
        WatchKey::Last,
        WatchKey::First,
        WatchKey::Home,
        WatchKey::End,
        WatchKey::SelectNumber(1),
    ] {
        assert_eq!(session.handle_key(key), InputEffect::None);
    }
    // Esc closes help, then files, then filter/query, then zoom.
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::ToggleDag);
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::ShowDetail);
    session.handle_key(WatchKey::Escape);
    session.handle_key(WatchKey::Zoom);
    session.handle_key(WatchKey::Escape);

    // 3. Log navigation, mouse scroll, and search (service filter + log search + cancel/submit).
    session.logs.viewport = LogViewport {
        first_line: 0,
        end_line: 5,
        first_row: 0,
        total_rows: 20,
        visible_rows: 5,
        scroll: 0,
        text_width: 40,
    };
    session.handle_key(WatchKey::FocusNext);
    for key in [
        WatchKey::PageUp,
        WatchKey::PageDown,
        WatchKey::ScrollUp,
        WatchKey::ScrollDown,
        WatchKey::Up,
        WatchKey::Down,
        WatchKey::First,
        WatchKey::Home,
        WatchKey::Last,
        WatchKey::End,
    ] {
        session.handle_key(key);
    }
    // Match nav without query sets notice; error nav finds & wraps.
    session.handle_key(WatchKey::MatchOlder);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("no active search; press f to find in logs")
    );
    session.handle_key(WatchKey::ErrorOlder);
    session.handle_key(WatchKey::ErrorOlder);
    session.handle_key(WatchKey::ErrorOlder);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("wrapped")),
        "{:?}",
        session.notices.notice
    );
    session.handle_key(WatchKey::ErrorNewer);
    session.handle_key(WatchKey::ErrorNewer);

    // Log search incremental typing, backspace, clear, cancel, submit.
    session.handle_key(WatchKey::LogSearch);
    assert_eq!(session.overlays.input_mode, InputMode::LogSearch);
    session.handle_input(WatchInput::Search(SearchKey::Char('z')));
    session.handle_input(WatchInput::Search(SearchKey::Backspace));
    session.handle_input(WatchInput::Search(SearchKey::Char('E')));
    session.handle_input(WatchInput::Search(SearchKey::Clear));
    session.handle_input(WatchInput::Search(SearchKey::Char('W')));
    session.handle_input(WatchInput::Search(SearchKey::Cancel));
    assert_eq!(session.overlays.input_mode, InputMode::Normal);

    session.handle_key(WatchKey::LogSearch);
    for ch in "ERROR".chars() {
        session.handle_input(WatchInput::Search(SearchKey::Char(ch)));
    }
    session.handle_input(WatchInput::Search(SearchKey::Submit));
    session.handle_key(WatchKey::MatchOlder);
    session.handle_key(WatchKey::MatchNewer);
    session.handle_key(WatchKey::Escape); // clears log_query

    // Service filter search submit & cancel + SelectNumber.
    session.handle_key(WatchKey::FocusNext); // back to Services
    session.handle_key(WatchKey::Search);
    assert_eq!(session.overlays.input_mode, InputMode::Search);
    session.handle_input(WatchInput::Search(SearchKey::Char('w')));
    session.handle_input(WatchInput::Search(SearchKey::Submit));
    session.handle_key(WatchKey::Escape); // clears filter
    session.handle_key(WatchKey::Search);
    session.handle_input(WatchInput::Search(SearchKey::Char('a')));
    session.handle_input(WatchInput::Search(SearchKey::Cancel));
    session.handle_key(WatchKey::SelectNumber(2));

    // 4. OpenPager (file present / missing), CopyDebug (non-failed vs failed), ToggleAllLogs + apply_snapshot rebuild.
    assert!(matches!(
        session.handle_key(WatchKey::OpenPager),
        InputEffect::OpenPager(_)
    ));
    session.handle_key(WatchKey::CopyDebug);
    assert_eq!(session.notices.notice.as_deref(), Some(COPY_MOVED));
    session.handle_key(WatchKey::ToggleAllLogs);
    assert_eq!(session.handle_key(WatchKey::PrevJob), InputEffect::None);
    assert_eq!(session.handle_key(WatchKey::JobPicker), InputEffect::None);

    // apply_worker: service-set change rebuilds all_logs, newly_ready tracks + expires, status_error sets/clears.
    let mut next_snap = snapshot.clone();
    next_snap.services[0].healthy = Some(true);
    let mut extra_row = next_snap.services[0].clone();
    extra_row.service_name = "metrics".into();
    extra_row.path = tmpdir.path().join("metrics.log");
    next_snap.services.push(extra_row);
    let now = Instant::now();
    let changed = session.apply_worker(
        DrainedWorker {
            snapshot: Some(Ok(Box::new(next_snap))),
            telemetry: Some(Some(Box::new(WatchTelemetry {
                interval_seconds: Some(5),
                ..WatchTelemetry::default()
            }))),
            probes: vec![ProbeEvent::Started],
            ..DrainedWorker::default()
        },
        now,
    );
    assert!(changed);
    assert!(session.notices.newly_ready.contains(&"api".to_string()));
    assert!(session.expire_transients(now + Duration::from_secs(60)));
    assert!(session.notices.newly_ready.is_empty());

    // Error from worker sets status_error -> arming_blocker prevents restart/cancel.
    assert!(session.apply_worker(
        DrainedWorker {
            snapshot: Some(Err("state unreadable".into())),
            ..DrainedWorker::default()
        },
        now + Duration::from_secs(1),
    ));
    session.handle_key(WatchKey::Restart);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("restart unavailable"))
    );
    session.handle_key(WatchKey::GracefulCancel);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("stop unavailable"))
    );

    // Clear status_error and test confirm_blocker + handle_confirm_key branches.
    session.notices.status_error = None;
    session.note_terminal_size(10, 5); // too narrow -> arming_blocker
    session.handle_key(WatchKey::Restart);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("enlarge the terminal"))
    );
    session.note_terminal_size(120, 30);

    // Arm restart & cancel with Cancel key, then arm & confirm with !confirm_visible, then valid confirm.
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::RestartService)
    );
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Cancel);
    assert_eq!(session.overlays.input_mode, InputMode::Normal);

    session.handle_key(WatchKey::Restart);
    // confirm_visible is false before after_render(..., true, ...)
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("not fully on screen"))
    );

    // Make confirm_visible = true via after_render, then confirm with missing service & with valid service.
    session.handle_key(WatchKey::Restart);
    session.after_render(Some(session.logs.viewport), true, None);
    session.overlays.pending_confirm_service = Some("vanished-service".into());
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("no longer part of the job"))
    );

    session.handle_key(WatchKey::Restart);
    session.after_render(Some(session.logs.viewport), true, None);
    session.handle_confirm_key(ConfirmAction::RestartService, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("restart requested"))
    );

    // GracefulCancel confirmation writes graceful stop request.
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.overlays.input_mode,
        InputMode::Confirm(ConfirmAction::GracefulCancel)
    );
    session.after_render(Some(session.logs.viewport), true, None);
    session.handle_confirm_key(ConfirmAction::GracefulCancel, ConfirmKey::Yes);
    assert!(
        session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("graceful stop requested"))
    );

    // Terminal / readonly / archive guards on request_restart & request_graceful_cancel.
    session.snapshot.scheduler.terminal = true;
    session.handle_key(WatchKey::Restart);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("restart: job already terminal")
    );
    session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        session.notices.notice.as_deref(),
        Some("graceful stop: job already terminal")
    );
}

#[test]
fn session_live_sampler_tail_eviction_findings_and_archive_replay_lifecycle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let snapshot = local_snapshot(tmpdir.path());
    let record = snapshot.record.clone();

    // 1. Stream sampler ticks via SamplerTail -> WatchWorkerMsg -> apply_worker,
    //    then append more ticks and verify refresh_live_findings.
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).unwrap();
    let gpu_path = metrics_dir.join("gpu.jsonl");
    fs::write(
        &gpu_path,
        "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"100\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"40.0\",\"power_limit_w\":\"400.0\"}\n",
    )
    .unwrap();
    let mut tail = SamplerTail::new(record.clone());
    let mut session = session_for(&record, snapshot.clone());
    // Append new lines so SamplerTail emits fresh ticks and apply_worker marks live_findings_stale.
    let mut more = String::new();
    for i in 1..=25u64 {
        let secs = 20 + i * 5;
        let min = 33 + secs / 60;
        let sec = secs % 60;
        more.push_str(&format!(
            "{{\"sampled_at\":\"2025-12-07T09:{min:02}:{sec:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"uuid\":\"GPU-1\",\"utilization_gpu\":\"0\",\"memory_used_mib\":\"100\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"40.0\",\"power_limit_w\":\"400.0\"}}\n"
        ));
    }
    append_log(&gpu_path, &more);
    let streamed = tail.poll(false);
    assert!(!streamed.is_empty());
    let now = Instant::now();
    assert!(session.apply_worker(
        DrainedWorker {
            sampler_ticks: streamed,
            sampler_gap_state: Some(tail.gap_state()),
            ..DrainedWorker::default()
        },
        now,
    ));
    let _ = session.refresh_live_findings(now);
    // Immediate second call is throttled / not stale.
    assert!(!session.refresh_live_findings(now));

    // 2. Log tail eviction & paused scroll update (wrapped + unwrapped) via tail_logs.
    let api_log = write_log(&snapshot, "api", &numbered_lines(10));
    let mut log_session = session_for(&record, snapshot.clone());
    log_session.logs.follow = false;
    log_session.logs.wrap = true;
    log_session.logs.viewport.text_width = 8;
    // Append enough lines to trigger eviction past DEFAULT_LOG_RING_CAPACITY.
    append_log(&api_log, &numbered_lines(DEFAULT_LOG_RING_CAPACITY + 50));
    assert!(log_session.tail_logs());
    assert!(log_session.logs.unseen_while_paused >= DEFAULT_LOG_RING_CAPACITY + 50);

    // 3. Archive mode with events-only (no finished_run), replay keys, advance_replay, finish_replay_to_final_summary.
    let events: Vec<crate::job::observations::JobEvent> = vec![
        serde_json::from_value(serde_json::json!({
            "seq": 1, "ts_unix": 1000, "attempt": 0, "kind": "job.started"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "seq": 2, "ts_unix": 1005, "attempt": 0, "kind": "service.started", "service": "api"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "seq": 3, "ts_unix": 1020, "attempt": 0, "kind": "job.finished", "job_status": "COMPLETED", "exit_code": 0
        }))
        .unwrap(),
    ];
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_mode = true;
    archive_prefs.readonly = true;
    archive_prefs.archive_replay = true;
    let mut archive_session = WatchSession::new(
        &record,
        WatchLoopConfig {
            initial: WatchObservation {
                snapshot: completed(snapshot),
                telemetry: None,
                finished_run: None,
                events,
                archive_time: Some(1020),
                state_error: None,
            },
            initial_service: None,
            lines: 50,
            hold_on_exit: HoldOnExit::Always,
            prefs: archive_prefs,
            style: plain_style(),
            service_graph: None,
            jobs: Vec::new(),
            jobs_total: 0,
        },
    )
    .expect("archive session");
    assert_eq!(archive_session.archive_time(), Some(1000));
    assert_eq!(
        archive_session.handle_key(WatchKey::Redraw),
        InputEffect::Redraw
    );
    archive_session.handle_key(WatchKey::Restart);
    assert_eq!(
        archive_session.notices.notice.as_deref(),
        Some("archive replay: live cluster actions disabled")
    );
    archive_session.handle_key(WatchKey::GracefulCancel);
    assert_eq!(
        archive_session.notices.notice.as_deref(),
        Some("archive replay: live cluster actions disabled")
    );
    archive_session.handle_key(WatchKey::ReplayForward);
    assert_eq!(archive_session.archive_time(), Some(1005));
    archive_session.handle_key(WatchKey::ReplayBack);
    assert_eq!(archive_session.archive_time(), Some(1000));
    archive_session.handle_key(WatchKey::ReplayFaster);
    assert!(
        archive_session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("replay speed:"))
    );
    archive_session.handle_key(WatchKey::ReplaySlower);
    archive_session.handle_key(WatchKey::TogglePause);
    assert!(
        archive_session
            .notices
            .notice
            .as_deref()
            .is_some_and(|n| n.contains("replay playing:"))
    );
    assert!(archive_session.advance_replay(Duration::from_secs(2)));
    archive_session.finish_replay_to_final_summary();
    assert_eq!(archive_session.archive_time(), Some(1020));
    assert!(!archive_session.advance_replay(Duration::from_secs(1)));
}

#[test]
fn replay_materialize_snapshot_phase_strip_step_keyframes_and_summary_text() {
    // 1. ReplayBadge::summary_text for speed < 1.0, integer speed, fractional > 1.0.
    let badge_half = super::replay::ReplayBadge {
        playing: true,
        speed: 0.5,
        elapsed_seconds: 15,
        total_seconds: 90,
        cursor_index: 3,
        total_ticks: 18,
    };
    assert_eq!(badge_half.summary_text("·"), "15s/1m 30s · 0.5x");
    let badge_quarter = super::replay::ReplayBadge {
        speed: 0.25,
        ..badge_half.clone()
    };
    assert_eq!(badge_quarter.summary_text("-"), "15s/1m 30s - 0.25x");
    let badge_frac = super::replay::ReplayBadge {
        speed: 1.5,
        ..badge_half.clone()
    };
    assert_eq!(badge_frac.summary_text("·"), "15s/1m 30s · 1.5x");
    let badge_int = super::replay::ReplayBadge {
        speed: 10.0,
        ..badge_half
    };
    assert_eq!(badge_int.summary_text("·"), "15s/1m 30s · 10x");

    // 2. materialize_snapshot covering all job/service/phase event transitions and multi-attempt reset.
    let mut base = sample_snapshot();
    base.scheduler.state = "TIMEOUT".into();
    base.scheduler.terminal = true;
    base.scheduler.failed = true;
    base.services[0].readiness_configured = Some(true);
    base.services[1].readiness_configured = Some(false);

    let ev = |v: serde_json::Value| -> crate::job::observations::JobEvent {
        serde_json::from_value(v).unwrap()
    };
    let events = vec![
        ev(serde_json::json!({"seq": 1, "ts_unix": 1000, "attempt": 0, "kind": "job.requeued"})),
        ev(
            serde_json::json!({"seq": 2, "ts_unix": 1002, "attempt": 0, "kind": "job.started", "is_resume": true}),
        ),
        ev(
            serde_json::json!({"seq": 3, "ts_unix": 1004, "attempt": 0, "kind": "service.started", "service": "api", "node": "n01"}),
        ),
        ev(
            serde_json::json!({"seq": 4, "ts_unix": 1006, "attempt": 0, "kind": "service.readiness_failed", "service": "api", "exit_code": 7}),
        ),
        ev(
            serde_json::json!({"seq": 5, "ts_unix": 1008, "attempt": 0, "kind": "service.backoff", "service": "api", "failure_restart_count": 1}),
        ),
        ev(
            serde_json::json!({"seq": 6, "ts_unix": 1010, "attempt": 0, "kind": "service.restarted", "service": "api", "restart_count": 1, "failure_restart_count": 1}),
        ),
        ev(
            serde_json::json!({"seq": 7, "ts_unix": 1012, "attempt": 0, "kind": "service.ready", "service": "api", "node": "n01"}),
        ),
        ev(
            serde_json::json!({"seq": 8, "ts_unix": 1014, "attempt": 0, "kind": "service.started", "service": "worker", "node": "n02"}),
        ),
        ev(
            serde_json::json!({"seq": 9, "ts_unix": 1015, "attempt": 0, "kind": "phase.entered", "phase": "load", "track": "main", "warn_after_seconds": 5}),
        ),
        ev(
            serde_json::json!({"seq": 10, "ts_unix": 1022, "attempt": 0, "kind": "phase.entered", "phase": "train", "track": "main", "warn_after_seconds": 10}),
        ),
        ev(
            serde_json::json!({"seq": 11, "ts_unix": 1024, "attempt": 0, "kind": "phase.entered", "phase": "ckpt", "track": "io", "warn_after_seconds": 3}),
        ),
        ev(
            serde_json::json!({"seq": 12, "ts_unix": 1028, "attempt": 0, "kind": "phase.overrun", "phase": "ckpt", "track": "io"}),
        ),
        ev(
            serde_json::json!({"seq": 13, "ts_unix": 1030, "attempt": 0, "kind": "phase.exited", "phase": "ckpt", "track": "io"}),
        ),
        ev(
            serde_json::json!({"seq": 14, "ts_unix": 1034, "attempt": 0, "kind": "job.graceful_stop_requested"}),
        ),
        ev(
            serde_json::json!({"seq": 15, "ts_unix": 1036, "attempt": 0, "kind": "service.exited", "service": "worker", "stop_reason": "graceful_stop"}),
        ),
        ev(
            serde_json::json!({"seq": 16, "ts_unix": 1038, "attempt": 0, "kind": "service.exited", "service": "api", "exit_code": 0}),
        ),
        // New attempt resets services & triggers another sequence.
        ev(serde_json::json!({"seq": 17, "ts_unix": 1040, "attempt": 1, "kind": "job.started"})),
        ev(
            serde_json::json!({"seq": 18, "ts_unix": 1042, "attempt": 1, "kind": "service.started", "service": "api"}),
        ),
        ev(
            serde_json::json!({"seq": 19, "ts_unix": 1044, "attempt": 1, "kind": "job.signal_received"}),
        ),
        ev(
            serde_json::json!({"seq": 20, "ts_unix": 1046, "attempt": 1, "kind": "service.exited", "service": "api", "exit_code": 137}),
        ),
        ev(
            serde_json::json!({"seq": 21, "ts_unix": 1050, "attempt": 1, "kind": "job.finished", "exit_code": 137}),
        ),
    ];

    let declared: Vec<crate::spec::PhaseSpec> = vec![
        serde_json::from_value(serde_json::json!({
            "name": "load",
            "enter": {"type": "marker"},
            "warn_after": "5s"
        }))
        .unwrap(),
    ];

    let mut state = super::replay::ArchiveReplayState::new(
        Vec::new(),
        events.clone(),
        declared,
        1000,
        1050,
        true,
    );
    // At t=1000: job.requeued -> PENDING with detail "requeued".
    let s0 = state.materialize_snapshot(&base);
    assert_eq!(s0.scheduler.state, "PENDING");
    assert_eq!(s0.scheduler.detail.as_deref(), Some("requeued"));

    // At t=1006: api readiness_failed -> status "failed", exit_code 7.
    state.seek_to_unix(1006, 1.0);
    let s_fail = state.materialize_snapshot(&base);
    assert_eq!(s_fail.services[0].status.as_deref(), Some("failed"));
    assert_eq!(s_fail.services[0].last_exit_code, Some(7));

    // At t=1008: api backoff -> status "restarting".
    state.seek_to_unix(1008, 1.0);
    assert_eq!(
        state.materialize_snapshot(&base).services[0]
            .status
            .as_deref(),
        Some("restarting")
    );

    // At t=1010: api restarted -> status "starting", restart_count 1.
    state.seek_to_unix(1010, 1.0);
    let s_rest = state.materialize_snapshot(&base);
    assert_eq!(s_rest.services[0].status.as_deref(), Some("starting"));
    assert_eq!(s_rest.services[0].restart_count, Some(1));

    // At t=1028: load completed+overrun (7s >= 5s), train active (6s), io:ckpt overlay active+overrun.
    state.seek_to_unix(1028, 1.0);
    let s_phase = state.materialize_snapshot(&base);
    let strip = s_phase.phase_strip.as_ref().expect("phase strip");
    assert!(
        strip.main_phases.iter().any(|p| p.name == "load"
            && p.state == crate::job::LivePhaseStripItemState::CompletedOverrun)
    );
    assert!(strip.main_phases.iter().any(|p| p.name == "train"
        && p.state == crate::job::LivePhaseStripItemState::Active
        && p.elapsed_seconds == Some(6)));
    assert!(
        strip
            .active_overlays
            .iter()
            .any(|o| o.track == "io" && o.name == "ckpt" && o.overrun)
    );

    // At t=1034: graceful_stop_requested while api & worker still running -> detail mentions stopping.
    state.seek_to_unix(1034, 1.0);
    let s_stop = state.materialize_snapshot(&base);
    assert!(
        s_stop
            .scheduler
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("graceful stop requested"))
    );

    // At t=1038: worker stopped (stop_reason), api exited (0).
    state.seek_to_unix(1038, 1.0);
    let s_exited = state.materialize_snapshot(&base);
    assert_eq!(s_exited.services[0].status.as_deref(), Some("exited"));
    assert_eq!(s_exited.services[1].status.as_deref(), Some("stopped"));

    // At t=1044: attempt 1 signal_received while api running.
    state.seek_to_unix(1044, 1.0);
    let s_sig = state.materialize_snapshot(&base);
    assert_eq!(s_sig.attempt, Some(1));
    assert!(
        s_sig
            .scheduler
            .detail
            .as_deref()
            .is_some_and(|d| d.contains("signal received"))
    );

    // At t=1050: job.finished with exit_code 137 (no explicit job_status) -> FAILED.
    state.seek_to_unix(1050, 1.0);
    let s_end = state.materialize_snapshot(&base);
    assert_eq!(s_end.scheduler.state, "FAILED");
    assert!(s_end.scheduler.terminal);
    assert!(s_end.scheduler.failed);

    // 3. step clamping & keyframe_timestamps downsampling (with ticks, events-only, and empty fallback).
    let ticks: Vec<TelemetryTickSample> = (0..20u64)
        .map(|i| TelemetryTickSample {
            at: Some(1000 + i * 5),
            gpu_util_pct: Some(50.0),
            ..TelemetryTickSample::default()
        })
        .collect();
    let mut tick_state =
        super::replay::ArchiveReplayState::new(ticks, events, Vec::new(), 1000, 1105, true);
    let kf = tick_state.keyframe_timestamps(5);
    assert!(kf.len() <= 5);
    assert_eq!(kf.first().copied(), Some(1000));
    assert_eq!(kf.last().copied(), Some(1105));
    assert!(!tick_state.step(0));
    assert!(!tick_state.step(-1)); // clamped at t0
    assert!(tick_state.step(1));
    assert!(tick_state.step(100)); // advances to last tick / t_end
    let _ = tick_state.step(1); // advances to t_end_unix when last tick < t_end_unix
    assert_eq!(tick_state.cursor_unix(), 1105);
    assert!(tick_state.step(-1));

    // Empty ticks + empty events -> 5s step clamping.
    let mut empty_state = super::replay::ArchiveReplayState::new(
        Vec::new(),
        Vec::new(),
        Vec::new(),
        1000,
        1012,
        true,
    );
    assert!(empty_state.step(1));
    assert_eq!(empty_state.cursor_unix(), 1005);
    assert!(empty_state.step(10));
    assert_eq!(empty_state.cursor_unix(), 1012);
    assert!(!empty_state.step(1));
    assert!(empty_state.step(-10));
    assert_eq!(empty_state.cursor_unix(), 1000);
}

#[test]
fn log_tail_delete_truncate_seed_missing_dir_and_distinct_service_labels() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let log_path = tmpdir.path().join("svc.log");

    // 1. seed_log_tail on empty path, missing file, directory, and empty file.
    let (lines, _) = seed_log_tail(Path::new(""), 10).unwrap();
    assert!(lines.is_empty());
    let (lines, _) = seed_log_tail(&log_path, 10).unwrap();
    assert!(lines.is_empty());
    let (lines, _) = seed_log_tail(tmpdir.path(), 10).unwrap();
    assert!(lines.is_empty());
    fs::write(&log_path, "").unwrap();
    let (lines, _) = seed_log_tail(&log_path, 10).unwrap();
    assert!(lines.is_empty());

    // 2. LogTail::poll on directory (non-file), delete, truncate, and head rewrite.
    let mut dir_tail = LogTail::new(tmpdir.path().to_path_buf());
    assert_eq!(dir_tail.poll().unwrap(), TailRead::default());

    fs::write(&log_path, "alpha-line\nbeta-line\n").unwrap();
    let (seeded, mut tail) = seed_log_tail(&log_path, 10).unwrap();
    assert_eq!(seeded, vec!["alpha-line", "beta-line"]);

    // In-place truncation shorter than offset -> LogRestart::Truncated.
    fs::write(&log_path, "short\n").unwrap();
    let read = tail.poll().unwrap();
    assert_eq!(read.restarted, Some(LogRestart::Truncated));
    assert_eq!(read.lines, vec!["short"]);

    // Same-length head rewrite in place -> LogRestart::Truncated.
    fs::write(&log_path, "other\n").unwrap();
    let read = tail.poll().unwrap();
    assert_eq!(read.restarted, Some(LogRestart::Truncated));
    assert_eq!(read.lines, vec!["other"]);

    // Delete file -> clean empty TailRead resetting offset; recreate -> reads fresh.
    fs::remove_file(&log_path).unwrap();
    assert_eq!(tail.poll().unwrap(), TailRead::default());
    fs::write(&log_path, "reborn\n").unwrap();
    let read = tail.poll().unwrap();
    assert_eq!(read.lines, vec!["reborn"]);

    // 3. distinct_service_labels collision numbering and width clamping.
    let g = Glyphs::for_style(&plain_style());
    let labels = distinct_service_labels(
        &[
            "distributed-worker-alpha-rank0",
            "distributed-worker-beta-rank0",
        ],
        10,
        &g,
    );
    assert_eq!(labels.len(), 2);
    assert_ne!(labels[0], labels[1]);
    assert!(labels[0].starts_with("1:"), "{labels:?}");
    assert!(labels[1].starts_with("2:"), "{labels:?}");
}

#[test]
fn app_loop_switch_job_withdraw_notify_exit_text_archive_config_and_terminal_helpers() {
    // 1. Scripted WatchEventSource loop: SwitchJob carrying command_hint + ExitTargets + notify_on_change.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let rec1 = write_local_watch_job_as(tmpdir.path(), "job-a", "COMPLETED", None);
    let rec2 = write_local_watch_job_as(tmpdir.path(), "job-b", "COMPLETED", None);
    let options = missing_scheduler_options();
    let snap1 =
        build_ps_snapshot_with_status(&rec1.compose_file, Some(&rec1.job_id), &options, None)
            .unwrap();
    let listed = vec![
        ListedJob {
            record: rec1.clone(),
            name: "job-a".into(),
            state: ListedJobState::Completed,
            state_at_unix: Some(100),
        },
        ListedJob {
            record: rec2.clone(),
            name: "job-b".into(),
            state: ListedJobState::Completed,
            state_at_unix: Some(200),
        },
    ];
    let mut harness = WatchHarness::new(snap1);
    harness.jobs = listed;
    harness.prefs.assume_new_submission = true;
    harness.prefs.notify = crate::term::TerminalNotificationMode::Off;
    let run = harness.run([
        normal(WatchKey::Yank),
        WatchInput::Copy(CopyKey::Stats),
        normal(WatchKey::NextJob),
        normal(WatchKey::Quit),
    ]);
    assert_eq!(
        run.result.targets,
        Some(ExitTargets {
            last_viewed: "job-b".into(),
            invoked: "job-a".into(),
        })
    );
    assert_eq!(run.result.hint_job.as_deref(), Some("job-a"));
    let exit_lines = exit_text_lines(&run.result, &plain_style());
    assert!(
        exit_lines
            .iter()
            .any(|l| l.contains("next command (job job-a):"))
    );
    assert!(
        exit_lines
            .iter()
            .any(|l| l.contains("Originally invoked: job job-a"))
    );

    // exit_text_lines with ANSI log tail + color enabled vs plain.
    let mut with_tail = run.result;
    with_tail.exit_tail = Some(ExitLogTail {
        service: "api".into(),
        lines: vec!["\x1b[31mred error\x1b[0m".into(), "plain line".into()],
    });
    let colored = exit_text_lines(&with_tail, &StyleContext::for_test(true, false));
    assert!(colored.iter().any(|l| l.contains("Last viewed: job job-b")));
    assert!(colored.iter().any(|l| l.contains(ANSI_RESET_ALL)));
    let plain = exit_text_lines(&with_tail, &plain_style());
    assert!(plain.iter().any(|l| l.contains("  red error")));

    // 2. prepare_archive_watch_config without a PTY.
    let mut archive_prefs = test_prefs();
    archive_prefs.archive_root = Some(tmpdir.path().to_path_buf());
    let cfg =
        super::app::prepare_archive_watch_config(&rec1, Some("api"), 40, archive_prefs, &options)
            .expect("prepare archive config");
    assert!(cfg.prefs.archive_mode);
    assert!(cfg.prefs.readonly);
    assert_eq!(cfg.hold_on_exit, HoldOnExit::Always);
    assert_eq!(cfg.initial_service, Some("api"));
    assert!(!cfg.jobs.is_empty());

    // 3. HPC_COMPOSE_DISABLE_WATCH_UI=1 rejects run_watch_ui and run_watch_archive_ui before TTY entry.
    {
        struct EnvGuard {
            prev: Option<std::ffi::OsString>,
        }
        impl Drop for EnvGuard {
            fn drop(&mut self) {
                // SAFETY: guarded by global env_lock() for the lifetime of this block.
                unsafe {
                    match self.prev.take() {
                        Some(v) => std::env::set_var(super::terminal::DISABLE_WATCH_UI_ENV, v),
                        None => std::env::remove_var(super::terminal::DISABLE_WATCH_UI_ENV),
                    }
                }
            }
        }
        let _lock = crate::test_support::env_lock()
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let prev = std::env::var_os(super::terminal::DISABLE_WATCH_UI_ENV);
        let _restore = EnvGuard { prev };
        // SAFETY: guarded by global env_lock().
        unsafe {
            std::env::set_var(super::terminal::DISABLE_WATCH_UI_ENV, "1");
        }
        assert!(super::terminal::watch_ui_disabled());
        let err1 =
            run_watch_ui(&rec1, &options, None, 10, HoldOnExit::Always, test_prefs()).unwrap_err();
        assert!(err1.to_string().contains("watch UI disabled"));
        let err2 =
            super::app::run_watch_archive_ui(rec1.clone(), None, 10, test_prefs()).unwrap_err();
        assert!(err2.to_string().contains("watch UI disabled"));
    }

    // 4. terminal.rs pure helpers: signals, exit_request, WatchTerminatedBySignal, finish_post_entry_result, guard.
    #[cfg(unix)]
    {
        let sigint_bit = signal_bit(libc::SIGINT);
        let sigterm_bit = signal_bit(libc::SIGTERM);
        let sighup_bit = signal_bit(libc::SIGHUP);
        assert_eq!(signal_bit(libc::SIGUSR1), 0);
        assert_eq!(
            signal_from_mask(sigint_bit | sighup_bit | sigterm_bit),
            Some(libc::SIGTERM)
        );
        assert_eq!(
            signal_from_mask(sigint_bit | sighup_bit),
            Some(libc::SIGHUP)
        );
        assert_eq!(signal_from_mask(sigint_bit), Some(libc::SIGINT));
        assert_eq!(signal_from_mask(0), None);
        assert_eq!(clear_interrupt_bit(sigint_bit | sigterm_bit), sigterm_bit);
        assert_eq!(
            exit_status_for_signal(libc::SIGHUP),
            Some(128 + libc::SIGHUP)
        );
        assert_eq!(
            exit_status_for_signal(libc::SIGTERM),
            Some(128 + libc::SIGTERM)
        );
        assert_eq!(exit_status_for_signal(libc::SIGINT), None);
        assert_eq!(exit_request(sigterm_bit, false), Some(libc::SIGTERM));
        assert_eq!(exit_request(sighup_bit, false), Some(libc::SIGHUP));
        assert_eq!(exit_request(0, true), Some(libc::SIGHUP));
        assert_eq!(exit_request(sigint_bit, false), None);
    }
    let sig_err = WatchTerminatedBySignal { signum: 15 };
    assert_eq!(sig_err.to_string(), "watch UI terminated by signal 15");
    let wrapped = finish_post_entry_result::<()>(Err(anyhow::anyhow!("boom"))).unwrap_err();
    assert!(is_post_entry_watch_error(&wrapped));
    let passthrough = finish_post_entry_result::<()>(Err(wrapped)).unwrap_err();
    assert!(is_post_entry_watch_error(&passthrough));
    let guard = TerminalGuard::enter(false).unwrap();
    assert!(guard.panic_restore_armed());
    drop(guard);
    assert!(!TERMINAL_RESTORE_ARMED.load(Ordering::SeqCst));
    assert_eq!(fallback_terminal_size(Some("100"), Some("40")), (100, 40));
    assert_eq!(
        fallback_terminal_size(Some("bad"), None),
        (DEFAULT_WIDTH, DEFAULT_HEIGHT)
    );
    assert!(force_watch_ui_from_value(Some(OsStr::new("1"))));
    assert!(!force_watch_ui_from_value(Some(OsStr::new("0"))));
    assert!(!watch_ui_available(false, false, Some("dumb"), true, true));
    assert!(watch_ui_available(true, false, Some("dumb"), false, false));
}

#[test]
fn overlays_cover_help_confirm_collector_status_evidence_files_copy_and_job_picker_branches() {
    use super::overlays::{
        overlay_confirm, overlay_copy_menu, overlay_evidence, overlay_files_drawer, overlay_help,
        overlay_job_picker, scrolled_rows,
    };
    use super::telemetry::PartialStretch;
    use crate::insight::patterns::{PatternFinding, PatternSeverity};

    let g = Glyphs::for_style(&plain_style());
    let style = plain_style();

    // 1. help_entries + overlay_help: StopJob, failed job debug key, tiny terminal & scroll.
    let mut help_model = sample_watch_model();
    help_model.quit_action = QuitAction::StopJob;
    help_model.snapshot.scheduler.failed = true;
    let help_fm = WatchFrameModel::from(&help_model);
    let entries = help_entries(&help_fm);
    assert!(entries.iter().any(|(_, desc)| *desc == "stop job & quit"));
    assert!(entries.iter().any(|(key, _)| *key == "d"));
    let (tiny_help, _) = overlay_help(vec![String::new(); 3], &help_fm, &g, 20);
    assert_eq!(tiny_help.len(), 3);
    let (rows_small, first) = scrolled_rows(
        vec!["a".into(), "b".into(), "c".into(), "d".into()],
        2,
        10,
        &g,
        &style,
    );
    assert_eq!(rows_small, vec!["c".to_string(), "d".to_string()]);
    assert_eq!(first, 2);

    // 2. overlay_confirm: missing service target, cluster profile suffix, and tiny terminal.
    let mut confirm_model = sample_watch_model();
    confirm_model.hint_context.profile = Some("horeka".to_string());
    let confirm_fm = WatchFrameModel::from(&confirm_model);
    let (_, ok) = overlay_confirm(
        vec![String::new(); 12],
        &confirm_fm,
        ConfirmAction::RestartService,
        &g,
        60,
    );
    assert!(!ok);
    let (framed, ok) = overlay_confirm(
        vec![String::new(); 12],
        &confirm_fm,
        ConfirmAction::GracefulCancel,
        &g,
        60,
    );
    assert!(ok);
    assert!(framed.iter().any(|line| line.contains("horeka")));
    let (too_small, ok) = overlay_confirm(
        vec![String::new(); 1],
        &confirm_fm,
        ConfirmAction::GracefulCancel,
        &g,
        12,
    );
    assert!(!ok);
    assert!(too_small[0].contains("Too small"));

    // 3. collector_status_lines: complete-now-gaps-earlier, complete-running, complete-finished,
    //    and long reason truncated to 2 lines with ellipsis.
    let mk_cov =
        |degraded: bool, currently_degraded: bool, reason: Option<&str>| CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: 2,
                degraded,
                currently_degraded: Some(currently_degraded),
                degraded_ticks: degraded.then_some(3),
                reason: reason.map(str::to_string),
            },
        };
    let recovered = collector_status_lines(
        &mk_cov(
            true,
            false,
            Some("transient sampling timeout across multiple compute nodes during high IO load"),
        ),
        true,
        &g,
        &style,
        24,
    );
    assert!(
        recovered
            .iter()
            .any(|line| line.contains("complete now, gaps earlier")),
        "{recovered:?}"
    );
    assert!(
        recovered.last().is_some_and(|l| l.contains(g.ellipsis)),
        "{recovered:?}"
    );
    let clean_running = collector_status_lines(&mk_cov(false, false, None), true, &g, &style, 60);
    assert!(clean_running.iter().any(|line| line.contains("complete")));
    let clean_done = collector_status_lines(&mk_cov(false, false, None), false, &g, &style, 60);
    assert!(clean_done.iter().any(|line| line.contains("complete")));

    // 4. overlay_evidence: >3 partial stretches overflow note + Critical/Warning/Info pattern severities
    //    + one-line wrap fallback on a short body.
    let mut ev_model = sample_watch_model();
    ev_model.telemetry.finished = Some(FinishedRun {
        headline: RunTelemetryHeadline {
            telemetry_uptime_pct: Some(90.0),
            largest_gap_s: 15.0,
            unobserved_seconds: Some(10.0),
            interval_seconds: 5,
            sample_count: 20,
            observed_nodes: 2,
            expected_nodes: 2,
            allocation_evidence: Some(AllocationEvidence::Complete),
        },
        findings: vec![
            PatternFinding {
                id: "crit".into(),
                severity: PatternSeverity::Critical,
                title: "Critical stall".into(),
                short_summary: "gpu stalled".into(),
                summary: "GPU stayed at zero for a long stretch during training".into(),
                window_rel_s: Some((10.0, 40.0)),
                evidence: Vec::new(),
            },
            PatternFinding {
                id: "info".into(),
                severity: PatternSeverity::Info,
                title: "Steady utilization".into(),
                short_summary: "steady".into(),
                summary: "Steady GPU utilization across the run".into(),
                window_rel_s: None,
                evidence: Vec::new(),
            },
        ],
        pattern_interval_seconds: 5,
        gpu_util: None,
        cpu_util: None,
        energy_wh: Some(12.0),
        energy_evidence: AllocationEvidence::Complete,
        idle_gpu_seconds: Some(5.0),
        idle_evidence: AllocationEvidence::Complete,
        partial_stretches: (0..5)
            .map(|i| PartialStretch {
                start_rel_s: (i * 10) as f64,
                end_rel_s: (i * 10 + 5) as f64,
                observed_nodes: 1,
                expected_nodes: 2,
            })
            .collect(),
        coverage_windows: Vec::new(),
        wall_seconds: Some(100),
        t0_unix: 1_000,
        t_end_unix: 1_100,
        ticks: Vec::new(),
    });
    let ev_fm = WatchFrameModel::from(&ev_model);
    let (ev_lines, _) = overlay_evidence(vec![String::new(); 18], &ev_fm, &g, 80, Some(5));
    let ev_text = ev_lines.join("\n");
    assert!(ev_text.contains("+2 more partial stretches"), "{ev_text}");
    assert!(ev_text.contains("Critical stall"), "{ev_text}");
    let (ev_tall, _) = overlay_evidence(vec![String::new(); 26], &ev_fm, &g, 80, Some(5));
    assert!(ev_tall.join("\n").contains("Steady utilization"));

    // 5. overlay_files_drawer: height < 4 early return, orphan bundle artifact, unknown kind,
    //    and omitted_artifact_files with no existing Artifacts group.
    let mut files_model = sample_watch_model();
    files_model.overlays.files = Some(JobFilesInventory {
        entries: vec![
            file_entry("artifact", "out/model.bin", Some("orphan-bundle")),
            file_entry("custom_kind", "misc/notes.txt", None),
        ],
        omitted_artifact_files: 0,
        truncated: false,
        quick_commands: Vec::new(),
    });
    let files_fm = WatchFrameModel::from(&files_model);
    let (short_drawer, scroll) = overlay_files_drawer(vec![String::new(); 3], &files_fm, &g, 60);
    assert_eq!(short_drawer.len(), 3);
    assert_eq!(scroll, 0);
    let (drawer, _) = overlay_files_drawer(vec![String::new(); 16], &files_fm, &g, 80);
    let drawer_text = drawer.join("\n");
    assert!(drawer_text.contains("orphan-bundle"), "{drawer_text}");
    assert!(drawer_text.contains("Other"), "{drawer_text}");

    files_model.overlays.files = Some(JobFilesInventory {
        entries: vec![file_entry("script", "job.sbatch", None)],
        omitted_artifact_files: 4,
        truncated: false,
        quick_commands: Vec::new(),
    });
    let files_fm2 = WatchFrameModel::from(&files_model);
    let (drawer2, _) = overlay_files_drawer(vec![String::new(); 16], &files_fm2, &g, 80);
    assert!(drawer2.join("\n").contains("Artifacts"));

    // 6. overlay_copy_menu: cursor line label, disabled entries (Err reason), and short-terminal 2-col layout.
    let mut copy_model = sample_watch_model();
    copy_model.archive_mode = true;
    copy_model.logs.lines = vec!["first line".to_string(), "second line".to_string()];
    copy_model.logs.cursor = Some(0);
    let copy_fm = WatchFrameModel::from(&copy_model);
    let tall_copy = overlay_copy_menu(vec![String::new(); 16], &copy_fm, None, &g, 80);
    assert!(tall_copy.join("\n").contains("cursor line"));
    let short_copy = overlay_copy_menu(vec![String::new(); 5], &copy_fm, None, &g, 60);
    assert_eq!(short_copy.len(), 5);

    // 7. overlay_job_picker: empty list, distinct project@profile places, and compact age prefix.
    let mut picker_model = sample_watch_model();
    picker_model.jobs.jobs = Vec::new();
    let picker_empty = overlay_job_picker(
        vec![String::new(); 10],
        &WatchFrameModel::from(&picker_model),
        &g,
        60,
    );
    assert!(picker_empty.join("\n").contains("no tracked jobs found"));

    let mut rec_a = picker_model.snapshot.record.clone();
    rec_a.job_id = "9001".to_string();
    rec_a.cluster_profile = Some("alpha".to_string());
    let mut rec_b = picker_model.snapshot.record.clone();
    rec_b.job_id = "9002".to_string();
    rec_b.cluster_profile = None;
    picker_model.jobs.jobs = vec![
        ListedJob {
            record: rec_a,
            name: "train".to_string(),
            state: ListedJobState::Running,
            state_at_unix: Some(940),
        },
        ListedJob {
            record: rec_b,
            name: "eval".to_string(),
            state: ListedJobState::Running,
            state_at_unix: Some(940),
        },
    ];
    picker_model.jobs.total = 2;
    let picker_fm = WatchFrameModel::from(&picker_model);
    let picker_lines = overlay_job_picker(vec![String::new(); 10], &picker_fm, &g, 52);
    let picker_text = picker_lines.join("\n");
    assert!(picker_text.contains("@alpha"), "{picker_text}");
}

#[test]
fn sampler_and_metrics_tail_cover_restart_truncation_watchdog_merge_and_coverage_branches() {
    use super::sampler::WatchMetricsTail;

    let tmp = tempfile::tempdir().expect("tmpdir");

    // 1. read_sampler_lines: file deleted after partial read => Restart; path beneath regular file => at_end = false.
    let log_file = tmp.path().join("sample.jsonl");
    fs::write(&log_file, "line1\n").expect("write");
    let mut cursor = SamplerFileCursor::default();
    assert!(matches!(
        read_sampler_lines(&log_file, &mut cursor),
        SamplerFileRead::Lines(ref lines) if lines == &vec!["line1".to_string()]
    ));
    fs::remove_file(&log_file).expect("remove");
    assert!(matches!(
        read_sampler_lines(&log_file, &mut cursor),
        SamplerFileRead::Restart
    ));

    let blocker = tmp.path().join("blocker");
    fs::write(&blocker, "x").expect("write blocker");
    let mut err_cursor = SamplerFileCursor::default();
    assert!(matches!(
        read_sampler_lines(&blocker.join("child.jsonl"), &mut err_cursor),
        SamplerFileRead::Lines(ref lines) if lines.is_empty()
    ));
    assert!(!err_cursor.at_end);

    // 2. WatchMetricsTail: watchdog phase window extraction + meta.json removal + truncation restart across files.
    let mut record = write_local_watch_job(tmp.path(), "RUNNING", None);
    let compose_with_watchdog = tmp.path().join("watchdog-compose.yaml");
    fs::write(
        &compose_with_watchdog,
        r#"
version: "2"
slurm:
  cache_dir: /scratch/cache
  watchdog:
    enabled: true
    gpu:
      window: 40m
  phases:
    - name: train
      enter:
        type: marker
        name: train_start
      watchdog:
        gpu:
          window: 90m
services:
  app:
    image: alpine:3.20
    command: ["sh", "-c", "sleep 1"]
"#,
    )
    .expect("write compose");
    record.compose_file = compose_with_watchdog;
    record.config_snapshot_yaml = None;

    let job_root = runtime_job_root_for_record(&record);
    let metrics_dir = job_root.join("attempts").join("0").join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"schema_version":1,"interval_seconds":5,"collectors":["gpu","cpu","slurm"]}"#,
    )
    .expect("meta.json");
    let start = parse_rfc3339_utc_unix("2026-12-10T10:00:00Z").expect("start");
    let gpu_line = |s: u64| {
        format!(
            "{{\"sampled_at\":\"2026-12-10T10:00:{s:02}Z\",\"node\":\"n1\",\"index\":\"0\",\"utilization_gpu\":\"50\"}}\n"
        )
    };
    let cpu_line = |s: u64, node: &str| {
        format!(
            "{{\"sampled_at\":\"2026-12-10T10:00:{s:02}Z\",\"node\":\"{node}\",\"cpu_pct\":\"25.0\",\"rss_mib\":\"100\"}}\n"
        )
    };
    let cov_line = |s: u64, collector: &str| {
        format!(
            "{{\"ts\":{},\"collector\":\"{collector}\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1}}\n",
            start + s
        )
    };
    let slurm_line = |s: u64| format!("{{\"ts\":{},\"step\":\"0\",\"rss_mib\":100}}\n", start + s);

    fs::write(metrics_dir.join("gpu.jsonl"), gpu_line(0)).expect("gpu");
    fs::write(metrics_dir.join("cpu.jsonl"), cpu_line(0, "n1")).expect("cpu");
    fs::write(metrics_dir.join("coverage.jsonl"), cov_line(0, "gpu")).expect("cov");
    fs::write(metrics_dir.join("slurm.jsonl"), slurm_line(0)).expect("slurm");

    let mut metrics_tail = WatchMetricsTail::new(record.clone());
    let stats_opts = crate::job::StatsOptions::default();
    let sched = sample_snapshot().scheduler;
    let obs = crate::job::observations::JobObservation::for_polling(&record, start + 10);
    let _ = metrics_tail.poll_live_stats(start + 10, &stats_opts, sched.clone(), &obs);

    // Truncate each of gpu, cpu, coverage, slurm in turn to trigger WatchMetricsTail restart paths.
    for file_name in ["gpu.jsonl", "cpu.jsonl", "coverage.jsonl", "slurm.jsonl"] {
        fs::write(metrics_dir.join(file_name), "").expect("truncate");
        let _ = metrics_tail.poll_live_stats(start + 15, &stats_opts, sched.clone(), &obs);
        // Repopulate so the next file has offset > 0 before truncation.
        fs::write(metrics_dir.join("gpu.jsonl"), gpu_line(5)).expect("gpu");
        fs::write(metrics_dir.join("cpu.jsonl"), cpu_line(5, "n1")).expect("cpu");
        fs::write(metrics_dir.join("coverage.jsonl"), cov_line(5, "gpu")).expect("cov");
        fs::write(metrics_dir.join("slurm.jsonl"), slurm_line(5)).expect("slurm");
        let _ = metrics_tail.poll_live_stats(start + 20, &stats_opts, sched.clone(), &obs);
    }

    // Remove meta.json to hit meta_stamp clearing, then replace with directory to hit !meta.is_file().
    fs::remove_file(metrics_dir.join("meta.json")).expect("rm meta");
    let _ = metrics_tail.poll_live_stats(start + 25, &stats_opts, sched.clone(), &obs);
    fs::create_dir(metrics_dir.join("meta.json")).expect("dir meta");
    let _ = metrics_tail.poll_live_stats(start + 30, &stats_opts, sched, &obs);
    fs::remove_dir(metrics_dir.join("meta.json")).expect("rmdir meta");

    // 3. SamplerTail: meta interval refresh, malformed lines, overlapping GPU/CPU/coverage ticks
    //    within interval/2 (testing can_merge_with false branches), CPU per-node gap tracking,
    //    and non-gpu primary_coverage fallback.
    let record2 = write_local_watch_job_as(tmp.path(), "local-watch-ui-124", "RUNNING", None);
    let dir2 = runtime_job_root_for_record(&record2)
        .join("attempts")
        .join("0")
        .join("metrics");
    fs::create_dir_all(&dir2).expect("dir2");
    fs::write(dir2.join("meta.json"), r#"{"interval_seconds":6}"#).expect("meta2");
    fs::write(
        dir2.join("coverage.jsonl"),
        format!(
            "not-json\n{}\n{}\n",
            cov_line(0, "slurm").trim_end(),
            cov_line(1, "slurm").trim_end(),
        ),
    )
    .expect("cov2");
    fs::write(
        dir2.join("cpu.jsonl"),
        format!(
            "bad-json\n{{\"sampled_at\":\"bad-ts\",\"node\":\"n1\"}}\n{}{}{}",
            cpu_line(0, "n1"),
            cpu_line(1, "n1"),
            cpu_line(25, "n1"),
        ),
    )
    .expect("cpu2");
    let mut tail2 = SamplerTail::new(record2);
    let emitted = tail2.poll(true);
    assert!(!emitted.is_empty());
    // Update meta.json and re-poll in the same directory to hit interval refresh.
    fs::write(dir2.join("meta.json"), r#"{"interval_seconds":8}"#).expect("meta2 update");
    // Write overlapping GPU rows + bad GPU rows and truncate cpu.jsonl to hit cpu restart branch.
    fs::write(
        dir2.join("gpu.jsonl"),
        format!(
            "bad-json\n{{\"sampled_at\":\"bad-ts\",\"node\":\"n1\",\"index\":\"0\"}}\n{}{}",
            gpu_line(30),
            gpu_line(31),
        ),
    )
    .expect("gpu2");
    fs::write(dir2.join("cpu.jsonl"), "").expect("truncate cpu2");
    let _ = tail2.poll(true);
    assert!(tail2.max_per_node_gap_seconds(false, Some(start + 80)) > 0);
}
