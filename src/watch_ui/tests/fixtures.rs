//! Shared imports, display hooks, builders, and snapshot fixtures for watch UI tests.

pub(super) use crate::cli::HoldOnExit;
pub(super) use crate::insight::files::{JobFilesInventory, LogSeverity, log_severity};
pub(super) use crate::insight::run_telemetry::{
    CoverageWindow, PhaseInterval, RunTelemetryHeadline, load_run_telemetry, percentile_linear,
};
pub(super) use crate::insight::service_graph::{ServiceGraph, build_service_graph};
pub(super) use crate::job::measurements::{
    AllocationEvidence, CollectorCoverageSummary, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
    GpuDeviceSampleRow, GpuNodeSummary, StatsOptions, StatsSnapshot, UtilizationSummary,
    metrics_dir_for_record,
};
pub(super) use crate::job::observations::{
    JobState, PsServiceRow, PsSnapshot, QueueDiagnostics, SchedulerOptions, SchedulerStatus,
    WalltimeProgress, WatchOutcome, build_ps_snapshot_with_status,
};
pub(super) use crate::job::repository::{
    SchedulerSource, SubmissionBackend, SubmissionRecord, runtime_job_root_for_record,
};
pub(super) use crate::job::{
    CollectorCoverage, CollectorCoverageScope, CollectorStatus, CpuNodeSample, CpuSnapshot,
    CpuSummary, RequestedWalltime, SamplerSnapshot, SlurmSamplerSnapshot, StepStats,
    SubmissionKind, WatchdogClassification, WatchdogObservation, WatchdogResource,
    WatchdogSnapshot, WatchdogStatus, build_submission_record_with_backend, state_path_for_record,
    write_submission_record,
};
pub(super) use crate::output::HintContext;
pub(super) use crate::spec::WatchdogAction;
pub(super) use crate::term::StyleContext;
pub(super) use crate::time_util::parse_rfc3339_utc_unix;
pub(super) use crate::watch_ui::actions::{
    base64_encode, command_hint_for_key, osc52_sequence, request_service_restart, restart_supported,
};
pub(super) use crate::watch_ui::app::{
    exit_log_tail_lines, exit_target_lines, exit_text_lines, run_watch_ui, run_watch_ui_loop,
    startup_interrupt_outcome, switch_config,
};
pub(super) use crate::watch_ui::charts::{
    floor_percent, floor_uptime_percent, render_telemetry_digest, telemetry_nodes_text,
};
pub(super) use crate::watch_ui::display::{FrameRenderer, test_hooks as display_test_hooks};
pub(super) use crate::watch_ui::footer::footer_status;
pub(super) use crate::watch_ui::frame::{render_watch_frame, render_watch_frame_model};
pub(super) use crate::watch_ui::header::{
    data_state_badge, factual_service_counts, headline_segments, liveness_text,
};
pub(super) use crate::watch_ui::input::{
    ActiveOverlay, BandMode, BodyView, COPY_MOVED, ConfirmAction, ConfirmKey, CopyKey, InputMode,
    LogViewMode, PaneFocus, PickerKey, SearchKey, TelemetryWindow, WatchEventSource,
    WatchHoldState, WatchInput, WatchKey, apply_watch_key, map_key_event, map_mouse_event,
};
pub(super) use crate::watch_ui::jobs::{
    ListedJob, ListedJobState, WatchObservation, archive_job_ids, discover_job_list, discover_jobs,
    switchable_jobs,
};
pub(super) use crate::watch_ui::liveness::{
    LivenessBadge, LivenessState, SourceLiveness, short_probe_reason,
};
pub(super) use crate::watch_ui::logs::{
    ALL_LOGS_ORDER_MARKER, AllLogs, DEFAULT_LOG_RING_CAPACITY, LogRestart, LogRing, LogTail,
    MAX_PENDING_LOG_BYTES, MAX_SEED_BYTES, TailRead, compact_pending, count_log_matches,
    distinct_service_labels, read_log_suffix, seed_log_tail,
};
pub(super) use crate::watch_ui::model::{
    LogViewport, ModelJobListState, ModelLogState, ModelOverlayState, ModelStatusState,
    ModelTelemetryState, WatchFrameModel, WatchModel,
};
pub(super) use crate::watch_ui::overlays::{collector_status_lines, help_entries, segment_lines};
pub(super) use crate::watch_ui::preferences::{
    METRICS_REFRESH_INTERVAL, QuitAction, RefreshCadence, ServiceSort, WatchPrefs,
    env_refresh_interval_opt,
};
pub(super) use crate::watch_ui::sampler::{
    SamplerFileCursor, SamplerFileRead, SamplerTail, read_sampler_lines,
};
pub(super) use crate::watch_ui::selection::{
    effective_services, filtered_services, initial_selected_index, preserve_selected_index,
    service_triage_rank,
};
pub(super) use crate::watch_ui::services::newly_ready;
pub(super) use crate::watch_ui::services::{
    NODE_COLUMN_MAX_WIDTH, NODE_COLUMN_MIN_WIDTH, gpu_node_lines, node_column_width,
    readiness_label, render_service_detail, table_columns,
};
pub(super) use crate::watch_ui::session::{
    EXIT_LOG_TAIL_LINES, ExitLogTail, ExitTargets, InputEffect, MOUSE_SCROLL_ROWS, WatchLoopConfig,
    WatchLoopResult, WatchSession, order_services_topologically, should_hold_on_exit,
};
pub(super) use crate::watch_ui::telemetry::requested_resources;
pub(super) use crate::watch_ui::telemetry::{
    FinishedRun, LiveRunStats, LiveSeries, TELEMETRY_RING_CAPACITY, TelemetryTickSample,
    TickDevice, WatchTelemetry, WatchTerminalSummary, aggregate_gpu_nodes, collector_warnings,
    finished_run_from_loaded, finished_run_history, fleet_gpu_util_from_devices,
    format_bytes_compact, live_chart_origin, live_pattern_findings, live_uptime, live_uptime_for,
    load_finished_run, merge_tick_samples, push_telemetry_sample, telemetry_history_interval,
    watch_telemetry_from_stats,
};
#[cfg(unix)]
pub(super) use crate::watch_ui::terminal::clear_interrupt_bit;
#[cfg(unix)]
pub(super) use crate::watch_ui::terminal::exit_request;
#[cfg(unix)]
pub(super) use crate::watch_ui::terminal::exit_status_for_signal;
#[cfg(unix)]
pub(super) use crate::watch_ui::terminal::signal_bit;
#[cfg(unix)]
pub(super) use crate::watch_ui::terminal::signal_from_mask;
pub(super) use crate::watch_ui::terminal::test_hooks::{
    ScriptedPager, set_terminal_size as set_watch_test_terminal_size, take_pager_requests,
    with_scripted_pager,
};
pub(super) use crate::watch_ui::terminal::{
    DEFAULT_HEIGHT, DEFAULT_WIDTH, PagerOutcome, TERMINAL_RESTORE_ARMED, TerminalGuard,
    WatchTerminatedBySignal, fallback_terminal_size, finish_post_entry_result,
    force_watch_ui_from_value, hand_terminal_to_pager, hand_terminal_to_pager_with_signal_check,
    is_post_entry_watch_error, pager_command, parse_terminal_env_size, watch_ui_available,
};
pub(super) use crate::watch_ui::text::{
    ANSI_RESET_ALL, MAX_LOG_LINE_CHARS, ansi_escape_len, fit_line, highlight_matches, pad_line,
    sanitize_log_line, sanitize_plain_text, skip_cells, strip_ansi, truncate_cell, visible_width,
    wrap_cells,
};
pub(super) use crate::watch_ui::widgets::{
    Glyphs, ellipsize_command, format_compact_duration, memory_usage_text,
};
pub(super) use crate::watch_ui::worker::{
    DrainedWorker, ProbeEvent, WatchWorker, WatchWorkerMsg, WorkerConfig, WorkerScheduler,
    WorkerSignals, drain_worker_channel, drain_worker_messages, metrics_refresh_due, probe_failure,
    run_watch_worker, stats_may_have_run_sstat,
};
pub(super) use anyhow::Result;
pub(super) use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseEventKind};
pub(super) use std::borrow::Cow;
pub(super) use std::cell::RefCell;
pub(super) use std::ffi::OsStr;
pub(super) use std::fs;
pub(super) use std::path::{Path, PathBuf};
pub(super) use std::sync::atomic::{AtomicBool, Ordering};
pub(super) use std::sync::{Arc, mpsc};
pub(super) use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Test display helper wired to terminal and display test hooks
// ---------------------------------------------------------------------------

pub(super) fn with_watch_test_display<T>(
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
pub(super) struct ScriptedEvents {
    pub(super) events: std::collections::VecDeque<WatchInput>,
}

impl ScriptedEvents {
    pub(super) fn new(events: impl IntoIterator<Item = WatchInput>) -> Self {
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

pub(super) fn normal(key: WatchKey) -> WatchInput {
    WatchInput::Normal(key)
}

pub(super) fn search(key: SearchKey) -> WatchInput {
    WatchInput::Search(key)
}

pub(super) fn typed(text: &str) -> Vec<WatchInput> {
    text.chars().map(|ch| search(SearchKey::Char(ch))).collect()
}

pub(super) fn plain_style() -> StyleContext {
    StyleContext::for_test(false, true)
}

pub(super) fn missing_scheduler_options() -> SchedulerOptions {
    SchedulerOptions {
        squeue_bin: "/definitely/missing-squeue".into(),
        sacct_bin: "/definitely/missing-sacct".into(),
    }
}

pub(super) fn test_prefs() -> WatchPrefs {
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

pub(super) fn sample_snapshot() -> PsSnapshot {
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

pub(super) fn sample_watch_model() -> WatchModel {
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

pub(super) fn service_fixture(name: &str, status: &str) -> PsServiceRow {
    let mut row = sample_snapshot().services[1].clone();
    row.service_name = name.into();
    row.status = Some(status.into());
    row.path = PathBuf::from(format!("/tmp/{name}.log"));
    row
}

/// A local-backend snapshot whose service logs live under `root`.
pub(super) fn local_snapshot(root: &Path) -> PsSnapshot {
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

pub(super) fn completed(mut snapshot: PsSnapshot) -> PsSnapshot {
    snapshot.scheduler.state = "COMPLETED".into();
    snapshot.scheduler.terminal = true;
    snapshot
}

pub(super) fn write_log(snapshot: &PsSnapshot, service: &str, contents: &str) -> PathBuf {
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

pub(super) fn append_log(path: &Path, contents: &str) {
    use std::io::Write as _;
    let mut file = fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open log for append");
    file.write_all(contents.as_bytes()).expect("append log");
}

pub(super) fn numbered_lines(count: usize) -> String {
    (0..count)
        .map(|index| format!("line {index:03}\n"))
        .collect()
}

pub(super) struct LoopRun {
    pub(super) result: WatchLoopResult,
    pub(super) frames: Vec<String>,
}

impl LoopRun {
    pub(super) fn last_frame(&self) -> Vec<String> {
        canonical_frame_lines(self.frames.last().expect("at least one frame"))
    }

    pub(super) fn last_frame_text(&self) -> String {
        self.last_frame().join("\n")
    }
}

/// Runs the real watch loop against scripted keys and a fake display.
pub(super) struct WatchHarness {
    pub(super) snapshot: PsSnapshot,
    pub(super) initial_service: Option<String>,
    pub(super) lines: usize,
    pub(super) hold_on_exit: HoldOnExit,
    pub(super) prefs: WatchPrefs,
    pub(super) options: SchedulerOptions,
    pub(super) size: (usize, usize),
    pub(super) service_graph: Option<ServiceGraph>,
    pub(super) jobs: Vec<ListedJob>,
}

impl WatchHarness {
    pub(super) fn new(snapshot: PsSnapshot) -> Self {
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

    pub(super) fn run(self, keys: impl IntoIterator<Item = WatchInput>) -> LoopRun {
        let (result, frames) = self.try_run(keys);
        LoopRun {
            result: result.expect("watch loop runs"),
            frames,
        }
    }

    /// Like [`Self::run`], but returns the loop error instead of panicking.
    pub(super) fn try_run(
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

pub(super) fn session_for<'r>(
    record: &'r SubmissionRecord,
    snapshot: PsSnapshot,
) -> WatchSession<'r> {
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

pub(super) fn strip_ansi_for_snapshot(value: &str) -> String {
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

pub(super) fn canonical_frame_lines(frame: &str) -> Vec<String> {
    strip_ansi_for_snapshot(frame)
        .replace('\u{2502}', "|")
        .split('\n')
        .map(|line| line.trim_end().to_string())
        .collect()
}

/// Returns the index of the one rendered line containing `needle`, panicking if
/// zero or more than one line matches. Anchoring on stable content keeps
/// assertions valid when unrelated header/status lines shift absolute indices.
pub(super) fn anchor_line(lines: &[String], needle: &str) -> usize {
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
pub(super) fn panel_cells(line: &str) -> Vec<String> {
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

pub(super) fn assert_frame_fits(frame: &str, width: usize, height: usize) {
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

pub(super) fn key(code: KeyCode, modifiers: KeyModifiers) -> KeyEvent {
    KeyEvent::new(code, modifiers)
}

pub(super) fn paging_harness(root: &Path) -> WatchHarness {
    let snapshot = completed(local_snapshot(root));
    write_log(&snapshot, "api", &numbered_lines(100));
    WatchHarness::new(snapshot)
}

pub(super) fn status(state: &str, source: SchedulerSource) -> SchedulerStatus {
    SchedulerStatus {
        state: state.into(),
        source,
        terminal: false,
        failed: false,
        detail: None,
    }
}

pub(super) fn stats_snapshot_with_cpu(cpu: Option<CpuSnapshot>, available: bool) -> StatsSnapshot {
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

pub(super) fn step_with_max_rss(max_rss: &str) -> StepStats {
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

pub(super) fn gpu_nodes() -> Vec<GpuNodeSummary> {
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

/// Writes a two-service local job under `root` whose runtime state reports
/// `job_status`, returning its submission record.
pub(super) fn write_local_watch_job(
    root: &Path,
    job_status: &str,
    supervisor_pid: Option<u32>,
) -> SubmissionRecord {
    write_local_watch_job_as(root, "local-watch-ui-123", job_status, supervisor_pid)
}

/// Like [`write_local_watch_job`], with an explicit job id.
pub(super) fn write_local_watch_job_as(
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

/// Declared phases of a training run: two done, one running, one to come.
pub(super) fn train_phase_strip() -> crate::job::LivePhaseStrip {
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

pub(super) fn tick(at: u64, util: Option<f64>) -> TelemetryTickSample {
    TelemetryTickSample {
        at: Some(at),
        gpu_util_pct: util,
        ..TelemetryTickSample::default()
    }
}

/// A model with 90 ticks every 5 s: alternating GPU load, a 20 s gap, and
/// one tick where only one of two nodes reported.
pub(super) fn telemetry_model() -> WatchModel {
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
pub(super) fn waveform_of(row: &str) -> String {
    panel_cells(row)[0]
        .chars()
        .skip(6 + 1 + 10 + 1 + 16 + 1)
        .collect()
}

/// A finished local job with two nodes of sampler telemetry: ticks every
/// 5 s for ten minutes, a 90 s stretch without samples, and a minute in
/// which only the first node reported.
pub(super) fn finished_job_with_telemetry(root: &Path) -> SubmissionRecord {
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

pub(super) fn listed(
    record: &SubmissionRecord,
    job_id: &str,
    name: &str,
    state: ListedJobState,
) -> ListedJob {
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

/// Two finished local jobs tracked next to the same compose file, as
/// `discover_jobs` lists them, plus the first job's snapshot.
pub(super) fn two_tracked_jobs(root: &Path) -> (SubmissionRecord, PsSnapshot, Vec<ListedJob>) {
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

pub(super) fn file_entry(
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

pub(super) fn test_badge() -> LivenessBadge {
    LivenessBadge {
        label: "state",
        state: LivenessState::Ok { age_seconds: 1 },
        data_age_seconds: Some(1),
    }
}

/// Every request file under the job's control directories.
pub(super) fn control_requests(record: &SubmissionRecord) -> Vec<PathBuf> {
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

/// The text of the row `offset` rows below the top border of an overlay,
/// without the panes that stay visible beside it.
pub(super) fn boxed_line(lines: &[String], top: usize, offset: usize) -> String {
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
