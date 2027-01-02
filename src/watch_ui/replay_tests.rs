//! Unit tests for archive DVR replay playback, scrubbing, and materialization.

use super::*;

fn sample_tick(ts: u64, gpu: f64, power: f64) -> TelemetryTickSample {
    TelemetryTickSample {
        at: Some(ts),
        gpu_util_pct: Some(gpu),
        power_w: Some(power),
        ..TelemetryTickSample::default()
    }
}

#[test]
fn replay_state_advances_scrubs_and_cycles_speed_cleanly() {
    let ticks = vec![
        sample_tick(1000, 10.0, 50.0),
        sample_tick(1005, 55.0, 180.0),
        sample_tick(1010, 99.0, 320.0),
        sample_tick(1015, 20.0, 90.0),
    ];
    let mut replay = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1000, 1015, true);
    assert!(replay.is_playing());
    assert_eq!(replay.speed(), 10.0);
    assert_eq!(replay.cursor_unix(), 1000);
    assert_eq!(replay.visible_tick_count(), 1);

    // 0.6s wall-clock at 10x = +6s simulated -> ts 1006 -> 2 ticks visible.
    assert!(replay.advance(Duration::from_millis(600)));
    assert_eq!(replay.cursor_unix(), 1006);
    assert_eq!(replay.visible_tick_count(), 2);

    // Step forward -> pauses at tick 3 (ts 1010).
    assert!(replay.step(1));
    assert!(!replay.is_playing());
    assert_eq!(replay.cursor_unix(), 1010);
    assert_eq!(replay.visible_tick_count(), 3);

    // Adjust speed down & up.
    assert_eq!(replay.adjust_speed(-1), 5.0);
    assert_eq!(replay.adjust_speed(2), 30.0);

    // Toggle play from mid-run advances to end and auto-pauses.
    assert!(replay.toggle_play());
    assert!(replay.advance(Duration::from_secs(1)));
    assert_eq!(replay.cursor_unix(), 1015);
    assert!(!replay.is_playing());
    assert_eq!(replay.visible_tick_count(), 4);

    // Toggling play at the end rewinds to t0 and plays again.
    assert!(replay.toggle_play());
    assert_eq!(replay.cursor_unix(), 1000);
    assert!(replay.is_playing());

    let badge = replay.badge();
    assert_eq!(badge.summary_text("\u{00b7}"), "0s/15s · 30x");
    assert_eq!(badge.summary_text("-"), "0s/15s - 30x");
}

#[test]
fn replay_step_backward_at_zero_visible_ticks_stays_at_t0_and_keyframes_stay_monotonic() {
    let ticks = vec![
        sample_tick(1010, 40.0, 120.0),
        sample_tick(1005, 50.0, 130.0),
        sample_tick(1020, 80.0, 220.0),
    ];
    let mut replay = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1000, 1020, true);
    assert_eq!(replay.visible_tick_count(), 0);
    // Stepping backward from 0 visible ticks must stay at t0 (never jump forward to tick 1).
    assert!(!replay.step(-1));
    assert_eq!(replay.cursor_unix(), 1000);

    let keyframes = replay.keyframe_timestamps(10);
    assert!(
        keyframes.windows(2).all(|w| w[0] < w[1]),
        "keyframes must be strictly monotonic even with out-of-order ticks: {keyframes:?}"
    );

    // Seeking with a custom speed override must be cleared by interactive adjust_speed.
    replay.seek_to_unix(1010, 25.0);
    assert_eq!(replay.speed(), 25.0);
    let next = replay.adjust_speed(1);
    assert_ne!(next, 25.0);
    assert_eq!(replay.speed(), next);
}

#[test]
fn incremental_replay_materialization_avoids_rebuilds_forward_and_matches_backward_seek() {
    let ticks: Vec<TelemetryTickSample> = (0..50u64)
        .map(|i| sample_tick(1_000 + i * 5, (i * 2) as f64, 100.0 + i as f64))
        .collect();
    let mut replay = ArchiveReplayState::new(
        ticks.clone(),
        Vec::new(),
        Vec::new(),
        1_000,
        1_000 + 49 * 5,
        true,
    );
    // Step forward across 10 keyframes: zero rebuilds.
    for step in (0..50u64).step_by(5) {
        replay.seek_to_unix(1_000 + step * 5, 10.0);
        let (hist, recent, _stats, _) = replay.materialize(None);
        assert_eq!(hist.len(), (step + 1) as usize);
        assert_eq!(recent.len(), (step + 1) as usize);
        assert_eq!(hist.last().unwrap().gpu_util_pct, Some((step * 2) as f64));
    }
    assert_eq!(
        replay.cache.rebuilds, 0,
        "forward playback must materialize incrementally with zero rebuilds"
    );

    // Backward seek triggers exactly one rebuild and matches a fresh replay at that cursor.
    replay.seek_to_unix(1_000 + 10 * 5, 10.0);
    let (hist_back, recent_back, stats_back, _) = replay.materialize(None);
    let (hist_back, recent_back, stats_back) =
        (hist_back.to_vec(), recent_back.to_vec(), stats_back.clone());
    assert_eq!(replay.cache.rebuilds, 1);

    let mut fresh = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1_000, 1_245, true);
    fresh.seek_to_unix(1_000 + 10 * 5, 10.0);
    let (hist_fresh, recent_fresh, stats_fresh, _) = fresh.materialize(None);
    assert_eq!(hist_back.as_slice(), hist_fresh);
    assert_eq!(recent_back.as_slice(), recent_fresh);
    assert_eq!(&stats_back, stats_fresh);
}

#[test]
fn replay_step_forward_reaches_t_end_monotonically_and_never_jumps_backward() {
    // Last tick is at 1010, but the job finished at t_end = 1025 (teardown tail).
    let ticks = vec![
        sample_tick(1000, 20.0, 100.0),
        sample_tick(1005, 60.0, 200.0),
        sample_tick(1010, 80.0, 260.0),
    ];
    let mut replay = ArchiveReplayState::new(ticks, Vec::new(), Vec::new(), 1000, 1025, true);
    assert_eq!(replay.cursor_unix(), 1000);
    assert!(replay.step(1));
    assert_eq!(replay.cursor_unix(), 1005);
    assert!(replay.step(1));
    assert_eq!(replay.cursor_unix(), 1010);
    // Stepping forward past the last tick reaches t_end = 1025.
    assert!(replay.step(1));
    assert_eq!(replay.cursor_unix(), 1025);
    // Pressing forward again at t_end stays at 1025 (never jumps backward to 1010).
    assert!(!replay.step(1));
    assert_eq!(replay.cursor_unix(), 1025);
    // Stepping backward from t_end lands on the last tick (1010).
    assert!(replay.step(-1));
    assert_eq!(replay.cursor_unix(), 1010);
}

#[test]
fn replay_materialize_handles_multi_node_per_tick_and_fallback_aggregate() {
    use crate::job::measurements::GpuNodeSummary;

    let make_node = |name: &str, util: f64, mem: u64| GpuNodeSummary {
        node: Some(name.to_string()),
        gpu_count: 1,
        avg_utilization_gpu: Some(util),
        memory_used_mib: Some(mem),
        memory_total_mib: Some(81_920),
        power_draw_w: Some(200.0),
        power_limit_w: Some(400.0),
    };
    let base_tel = WatchTelemetry {
        gpu_nodes: vec![
            make_node("node-01", 99.0, 70_000),
            make_node("node-02", 99.0, 70_000),
        ],
        ..WatchTelemetry::default()
    };

    // 1. Tick without per-node breakdown replaces multi-node list with a
    //    single fleet aggregate so node-02 does not remain frozen at t_end.
    let mut fallback_tick = sample_tick(1000, 25.0, 150.0);
    fallback_tick.vram_used_mib = Some(8_192.0);
    fallback_tick.vram_total_mib = Some(163_840.0);
    let mut replay = ArchiveReplayState::new(
        vec![fallback_tick],
        Vec::new(),
        Vec::new(),
        1000,
        1020,
        true,
    );
    let (_, _, _, tel) = replay.materialize(Some(&base_tel));
    let tel = tel.expect("telemetry");
    assert_eq!(
        tel.gpu_nodes.len(),
        1,
        "fallback multi-node replay must collapse to one fleet aggregate"
    );
    assert_eq!(tel.gpu_nodes[0].node, None);
    assert_eq!(tel.gpu_nodes[0].gpu_count, 2);
    assert_eq!(tel.gpu_nodes[0].avg_utilization_gpu, Some(25.0));
    assert_eq!(tel.gpu_nodes[0].memory_used_mib, Some(8_192));

    // 2. Tick with per-node breakdown preserves every node's tick values.
    let mut per_node_tick = sample_tick(1000, 40.0, 300.0);
    per_node_tick.gpu_nodes = vec![
        make_node("node-01", 50.0, 10_000),
        make_node("node-02", 30.0, 12_000),
    ];
    let mut replay_nodes = ArchiveReplayState::new(
        vec![per_node_tick],
        Vec::new(),
        Vec::new(),
        1000,
        1020,
        true,
    );
    let (_, _, _, tel_nodes) = replay_nodes.materialize(Some(&base_tel));
    let tel_nodes = tel_nodes.expect("telemetry");
    assert_eq!(tel_nodes.gpu_nodes.len(), 2);
    assert_eq!(tel_nodes.gpu_nodes[0].avg_utilization_gpu, Some(50.0));
    assert_eq!(tel_nodes.gpu_nodes[1].avg_utilization_gpu, Some(30.0));
    assert_eq!(tel_nodes.gpu_nodes[1].memory_used_mib, Some(12_000));
}

#[test]
fn replay_materialize_snapshot_preserves_running_attempt_on_requeued_and_clears_stale_detail() {
    use crate::job::observations::SchedulerStatus;
    use crate::job::repository::{
        SchedulerSource, SubmissionBackend, SubmissionKind, SubmissionRecord,
    };
    use std::path::PathBuf;

    let base_snapshot = PsSnapshot {
        record: SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "7701".to_string(),
            submitted_at: 1000,
            compose_file: PathBuf::from("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: PathBuf::from("."),
            script_path: PathBuf::from("job.sbatch"),
            cache_dir: PathBuf::from("cache"),
            runtime_root: None,
            batch_log: PathBuf::from("batch.out"),
            batch_log_managed: false,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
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
            state: "COMPLETED".to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: true,
            failed: false,
            detail: None,
        },
        queue_diagnostics: None,
        log_dir: PathBuf::from("logs"),
        services: Vec::new(),
        attempt: Some(1),
        is_resume: Some(true),
        resume_dir: None,
        phase_strip: None,
        job_started_at_unix: Some(1000),
    };

    let make_ev = |seq: u64, ts_unix: u64, attempt: u32, kind: &str| JobEvent {
        seq,
        ts_unix,
        attempt,
        kind: kind.to_string(),
        service: (kind == "service.started").then(|| "app".to_string()),
        log_offset: None,
        exit_code: None,
        signal: None,
        stop_reason: None,
        job_status: None,
        node: None,
        phase: None,
        track: None,
        phase_iteration: None,
        not_before_unix: None,
        trigger_type: None,
        elapsed_seconds: None,
        warn_after_seconds: None,
        min_seconds: None,
        request_id: None,
        restart_count: None,
        failure_restart_count: None,
        backoff_seconds: None,
        backoff_until_unix: None,
        is_resume: (kind == "job.started" && attempt > 0).then_some(true),
    };

    // 1. `bootstrap.bash` emits `job.started` followed by `job.requeued` on attempt > 0:
    //    must stay RUNNING with original job_started_at_unix intact and no stale detail.
    let events_after_start = vec![
        make_ev(1, 1000, 1, "job.started"),
        make_ev(2, 1000, 1, "job.requeued"),
    ];
    let mut replay_a =
        ArchiveReplayState::new(Vec::new(), events_after_start, Vec::new(), 1000, 1020, true);
    replay_a.seek_to_unix(1005, 1.0);
    let snap_a = replay_a.materialize_snapshot(&base_snapshot);
    assert_eq!(snap_a.scheduler.state, "RUNNING");
    assert_eq!(snap_a.job_started_at_unix, Some(1000));
    assert_eq!(snap_a.scheduler.detail, None);
    assert_eq!(snap_a.is_resume, Some(true));

    // 2. When `job.requeued` precedes `service.started` (no `job.started`),
    //    state is PENDING/requeued first, then clears stale detail once RUNNING.
    let events_before_start = vec![
        make_ev(1, 1000, 1, "job.requeued"),
        make_ev(2, 1010, 1, "service.started"),
    ];
    let mut replay_b = ArchiveReplayState::new(
        Vec::new(),
        events_before_start,
        Vec::new(),
        1000,
        1020,
        true,
    );
    replay_b.seek_to_unix(1005, 1.0);
    let snap_pending = replay_b.materialize_snapshot(&base_snapshot);
    assert_eq!(snap_pending.scheduler.state, "PENDING");
    assert_eq!(snap_pending.scheduler.detail.as_deref(), Some("requeued"));

    replay_b.seek_to_unix(1015, 1.0);
    let snap_running = replay_b.materialize_snapshot(&base_snapshot);
    assert_eq!(snap_running.scheduler.state, "RUNNING");
    assert_eq!(snap_running.job_started_at_unix, Some(1010));
    assert_eq!(snap_running.scheduler.detail, None);
}
