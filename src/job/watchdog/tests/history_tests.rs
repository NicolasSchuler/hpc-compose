use std::collections::BTreeMap;
use std::fs;

use crate::job::phases::PhaseWatchdogContext;
use crate::job::sampler_protocol::{
    CpuSampleRow, GpuDeviceSampleRow, RecordedSlurm, RecordedTelemetry, SlurmSampleRow,
};
use crate::job::scheduler::SchedulerStatus;
use crate::job::telemetry::StepStats;
use crate::spec::{EffectiveWatchdogConfig, WatchdogAction};

use super::super::classify::{
    classify_resource_window_at, classify_watchdog_for_record_with_end, overall_message,
    overall_status,
};
use super::super::history::{
    ResourceWindowSample, filter_samples_for_phase, gpu_sample_history, slurm_memory_history,
    step_memory_resident_pct, watchdog_history,
};
use super::super::*;
use super::*;

#[test]
fn watchdog_memory_lookup_accepts_typed_tres_keys() {
    let step = StepStats {
        step_id: "123.0".into(),
        ntasks: "1".into(),
        ave_cpu: String::new(),
        ave_rss: String::new(),
        max_rss: "1G".into(),
        alloc_tres: "mem:node=4G".into(),
        tres_usage_in_ave: String::new(),
        alloc_tres_map: BTreeMap::from([("mem:node".into(), "4G".into())]),
        usage_tres_in_ave_map: BTreeMap::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
    };

    assert_eq!(step_memory_resident_pct(&step), Some(25.0));
}

#[test]
fn legacy_watchdog_uses_ordered_live_overlays_and_skips_them_in_replay() {
    let tmp = tempfile::tempdir().unwrap();
    let mut record = two_node_record(tmp.path());
    fs::write(
        &record.compose_file,
        "services:\n  app:\n    image: alpine:3.20\n",
    )
    .unwrap();
    let first = tmp.path().join("first.yaml");
    let second = tmp.path().join("second.yaml");
    fs::write(
        &first,
        "slurm:\n  watchdog:\n    enabled: true\n    grace_period: 30\n",
    )
    .unwrap();
    fs::write(&second, "slurm:\n  watchdog:\n    grace_period: 90\n").unwrap();
    record.overlay_files = vec![first, second];
    let mut notes = Vec::new();
    let policy = watchdog_config_for_record(&record.compose_file, &record, false, &mut notes);
    assert_eq!(policy.map(|p| p.grace_period), Some(90), "{notes:?}");
    assert!(watchdog_config_for_record(&record.compose_file, &record, true, &mut notes).is_none());
}

#[test]
fn running_job_without_start_timestamp_stays_pending_and_archive_mode_skips_external_spec() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = two_node_record(tmpdir.path());
    assert_eq!(resolve_watchdog_started_at(&record, None, None), None);

    let scheduler = SchedulerStatus {
        state: "RUNNING".into(),
        source: crate::job::model::SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 60,
        gpu: policy(),
        cpu: policy(),
    };
    let phase_ctx = PhaseWatchdogContext::default();
    let pending = classify_watchdog_for_record(
        &WatchdogEvalContext {
            record: &record,
            started_at: None,
            finished_at: None,
            config,
            expected_nodes: 2,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Files,
        },
        &scheduler,
        idle_run_start_unix() + 9999,
    );
    assert_eq!(pending.status, WatchdogStatus::Pending);
    assert!(pending.message.contains("waiting for job start timestamp"));

    // External spec with watchdog enabled must NOT be loaded in archive_mode when snapshot is absent.
    let external_spec = tmpdir.path().join("external-compose.yaml");
    fs::write(
        &external_spec,
        "services:\n  app:\n    image: alpine:3.20\nslurm:\n  watchdog:\n    enabled: true\n",
    )
    .expect("external spec");
    let outcome = build_watchdog_snapshot_bounded(
        &external_spec,
        &record,
        &scheduler,
        Some(idle_run_start_unix()),
        idle_run_start_unix() + 500,
        Some(tmpdir.path()),
        true,
    );
    assert!(outcome.snapshot.is_none());
}

#[test]
fn slurm_memory_history_records_parse_error_once_even_when_notes_is_non_empty() {
    let bad_row_1: SlurmSampleRow = serde_json::from_value(serde_json::json!({
        "sampled_at": "2026-04-10T10:00:00Z"
    }))
    .expect("bad row 1");
    let bad_row_2: SlurmSampleRow = serde_json::from_value(serde_json::json!({
        "sampled_at": "2026-04-10T10:00:05Z",
        "step_id": "123.0",
        "alloc_tres": "malformed-without-equals"
    }))
    .expect("bad row 2");
    let good_row: SlurmSampleRow = serde_json::from_value(serde_json::json!({
        "sampled_at": "2026-04-10T10:00:10Z",
        "step_id": "123.0",
        "ntasks": "1",
        "max_rss": "512M",
        "alloc_tres": "mem=1G"
    }))
    .expect("good row");

    let mut notes = vec!["skipped 1 malformed Slurm memory sampler rows".to_string()];
    let samples = slurm_memory_history(&[bad_row_1, bad_row_2, good_row], &mut notes);

    assert_eq!(
        notes.len(),
        2,
        "expected existing note plus one parse error note: {notes:?}"
    );
    assert!(
        notes[1].contains("failed to parse Slurm memory sampler row"),
        "unexpected parse error note: {:?}",
        notes[1]
    );
    let pct = samples
        .get("2026-04-10T10:00:10Z")
        .copied()
        .expect("valid sample retained");
    assert!((pct - 50.0).abs() < 1e-6, "expected 50% RSS, got {pct}");
}

#[test]
fn watchdog_enum_labels_warning_message_and_overall_status_and_message_cover_all_branches() {
    assert_eq!(WatchdogStatus::Ok.as_str(), "ok");
    assert_eq!(WatchdogStatus::Warning.as_str(), "warning");
    assert_eq!(WatchdogStatus::Pending.as_str(), "pending");
    assert_eq!(WatchdogStatus::Unavailable.as_str(), "unavailable");
    assert_eq!(WatchdogResource::Gpu.as_str(), "gpu");
    assert_eq!(WatchdogResource::Cpu.as_str(), "cpu");
    assert_eq!(WatchdogClassification::Active.as_str(), "active");
    assert_eq!(WatchdogClassification::Idle.as_str(), "idle");
    assert_eq!(
        WatchdogClassification::ResidentIdle.as_str(),
        "resident_idle"
    );
    assert_eq!(
        WatchdogClassification::WrapperStuck.as_str(),
        "wrapper_stuck"
    );
    assert_eq!(WatchdogClassification::IoWaitLike.as_str(), "io_wait_like");
    assert_eq!(
        WatchdogClassification::InsufficientWindow.as_str(),
        "insufficient_window"
    );
    assert_eq!(WatchdogClassification::NoSamples.as_str(), "no_samples");
    assert_eq!(
        WatchdogClassification::MissingComputeSignal.as_str(),
        "missing_compute_signal"
    );

    let make_obs = |resource, status, classification, msg: &str| WatchdogObservation {
        resource,
        status,
        classification,
        window_seconds: 60,
        observed_seconds: 60,
        sample_count: 2,
        mean_compute_pct: None,
        max_compute_pct: None,
        memory_resident_pct: None,
        memory_signal: None,
        message: msg.to_string(),
    };

    let warn_gpu = make_obs(
        WatchdogResource::Gpu,
        WatchdogStatus::Warning,
        WatchdogClassification::Idle,
        "gpu idle",
    );
    let warn_cpu = make_obs(
        WatchdogResource::Cpu,
        WatchdogStatus::Warning,
        WatchdogClassification::WrapperStuck,
        "cpu stuck",
    );
    let ok_gpu = make_obs(
        WatchdogResource::Gpu,
        WatchdogStatus::Ok,
        WatchdogClassification::Active,
        "gpu active",
    );
    let unavail_gpu = make_obs(
        WatchdogResource::Gpu,
        WatchdogStatus::Unavailable,
        WatchdogClassification::MissingComputeSignal,
        "gpu partial",
    );
    let pending_gpu = make_obs(
        WatchdogResource::Gpu,
        WatchdogStatus::Pending,
        WatchdogClassification::NoSamples,
        "gpu pending",
    );

    // Warning joins all warning messages.
    let warn_obs = vec![warn_gpu.clone(), warn_cpu.clone()];
    assert_eq!(overall_status(&warn_obs, &[]), WatchdogStatus::Warning);
    assert_eq!(
        overall_message(WatchdogStatus::Warning, &warn_obs, &[]),
        "gpu idle; cpu stuck"
    );

    // Ok beats Pending/Unavailable when no Warning.
    let ok_obs = vec![ok_gpu.clone(), unavail_gpu.clone()];
    assert_eq!(overall_status(&ok_obs, &[]), WatchdogStatus::Ok);
    assert_eq!(
        overall_message(WatchdogStatus::Ok, &ok_obs, &[]),
        "watchdog sees recent resource activity"
    );

    // Unavailable from observation vs notes vs fallback.
    let unavail_obs = vec![unavail_gpu.clone(), pending_gpu.clone()];
    assert_eq!(
        overall_status(&unavail_obs, &[]),
        WatchdogStatus::Unavailable
    );
    assert_eq!(
        overall_message(WatchdogStatus::Unavailable, &unavail_obs, &[]),
        "gpu partial"
    );
    let notes = vec!["skipped 2 malformed sampler rows".to_string()];
    assert_eq!(
        overall_status(std::slice::from_ref(&pending_gpu), &notes),
        WatchdogStatus::Unavailable
    );
    assert_eq!(
        overall_message(
            WatchdogStatus::Unavailable,
            std::slice::from_ref(&pending_gpu),
            &notes
        ),
        "skipped 2 malformed sampler rows"
    );
    assert_eq!(
        overall_message(WatchdogStatus::Unavailable, &[], &[]),
        "watchdog sampler history unavailable"
    );

    // Pending from observation vs empty fallback.
    assert_eq!(
        overall_status(std::slice::from_ref(&pending_gpu), &[]),
        WatchdogStatus::Pending
    );
    assert_eq!(
        overall_message(WatchdogStatus::Pending, &[pending_gpu], &[]),
        "gpu pending"
    );
    assert_eq!(overall_status(&[], &[]), WatchdogStatus::Pending);
    assert_eq!(
        overall_message(WatchdogStatus::Pending, &[], &[]),
        "watchdog is collecting sampler history"
    );

    // WatchdogSnapshot::warning_message
    let mut snap = WatchdogSnapshot {
        enabled: true,
        action: WatchdogAction::Warn,
        status: WatchdogStatus::Ok,
        message: "ok".to_string(),
        grace_period_seconds: 60,
        observations: Vec::new(),
        telemetry_coverage: Vec::new(),
        confidence_notes: Vec::new(),
    };
    assert_eq!(snap.warning_message(), None);
    snap.status = WatchdogStatus::Warning;
    snap.message = "idle gpu".to_string();
    assert_eq!(snap.warning_message(), Some("idle gpu"));
}

#[test]
fn classify_resource_window_at_covers_no_samples_missing_compute_and_missing_memory_signals() {
    // Empty -> NoSamples / Pending
    let empty = BTreeMap::new();
    let no_samples =
        classify_resource_window_at(WatchdogResource::Gpu, &policy(), &empty, Some(60), None);
    assert_eq!(no_samples.status, WatchdogStatus::Pending);
    assert_eq!(no_samples.classification, WatchdogClassification::NoSamples);
    assert!(no_samples.message.contains("no sampler samples yet"));

    // Samples with memory only (no compute values) -> MissingComputeSignal / Pending
    let no_compute_sample = ResourceWindowSample {
        compute_values_pct: Vec::new(),
        memory_resident_pct: Some(50.0),
        memory_signal: Some("slurm_rss_alloc_tres"),
    };
    let missing_compute_samples = BTreeMap::from([
        (
            "2026-04-10T10:00:00Z".to_string(),
            no_compute_sample.clone(),
        ),
        ("2026-04-10T10:01:00Z".to_string(), no_compute_sample),
    ]);
    let missing_compute = classify_resource_window_at(
        WatchdogResource::Cpu,
        &policy(),
        &missing_compute_samples,
        Some(60),
        None,
    );
    assert_eq!(missing_compute.status, WatchdogStatus::Pending);
    assert_eq!(
        missing_compute.classification,
        WatchdogClassification::MissingComputeSignal
    );
    assert!(
        missing_compute
            .message
            .contains("no compute-utilization signal")
    );

    // GPU low compute with memory_resident_pct = None -> Idle
    let low_no_mem = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.5, None)),
        ("2026-04-10T10:01:00Z".to_string(), sample(0.2, None)),
    ]);
    let gpu_idle_no_mem = classify_resource_window_at(
        WatchdogResource::Gpu,
        &policy(),
        &low_no_mem,
        Some(60),
        None,
    );
    assert_eq!(gpu_idle_no_mem.status, WatchdogStatus::Warning);
    assert_eq!(gpu_idle_no_mem.classification, WatchdogClassification::Idle);
    assert!(
        gpu_idle_no_mem
            .message
            .contains("VRAM residency signal is unavailable")
    );

    // CPU low compute with memory_resident_pct = None -> WrapperStuck
    let cpu_stuck_no_mem = classify_resource_window_at(
        WatchdogResource::Cpu,
        &policy(),
        &low_no_mem,
        Some(60),
        None,
    );
    assert_eq!(cpu_stuck_no_mem.status, WatchdogStatus::Warning);
    assert_eq!(
        cpu_stuck_no_mem.classification,
        WatchdogClassification::WrapperStuck
    );
    assert!(
        cpu_stuck_no_mem
            .message
            .contains("CPU memory residency signal is unavailable")
    );

    // Active GPU / CPU above threshold -> Ok / Active
    let active_samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(42.0, Some(30.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(55.0, Some(35.0))),
    ]);
    let active_gpu = classify_resource_window_at(
        WatchdogResource::Gpu,
        &policy(),
        &active_samples,
        Some(60),
        None,
    );
    assert_eq!(active_gpu.status, WatchdogStatus::Ok);
    assert_eq!(active_gpu.classification, WatchdogClassification::Active);
    assert!(active_gpu.message.contains("gpu compute reached 55.0%"));
}

#[test]
fn classify_watchdog_for_record_with_end_handles_pending_grace_active_and_expect_idle_phases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = two_node_record(tmp.path());
    let config = EffectiveWatchdogConfig {
        enabled: true,
        action: WatchdogAction::Warn,
        grace_period: 120,
        gpu: policy(),
        cpu: policy(),
    };
    let start = parse_scheduler_timestamp("2026-04-10T10:00:00Z").unwrap();

    // Non-running (PENDING) scheduler state -> Pending
    let pending_sched = SchedulerStatus {
        state: "PENDING".into(),
        source: crate::job::model::SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let empty_telemetry = RecordedTelemetry::default();
    let default_phase = PhaseWatchdogContext::default();
    let pending_snap = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&empty_telemetry),
        },
        &pending_sched,
        start + 300,
    );
    assert_eq!(pending_snap.status, WatchdogStatus::Pending);
    assert!(
        pending_snap
            .message
            .contains("watchdog waits for RUNNING jobs; scheduler state is PENDING")
    );

    // RUNNING within grace period -> Pending
    let running_sched = SchedulerStatus {
        state: "RUNNING".into(),
        source: crate::job::model::SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let grace_snap = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&empty_telemetry),
        },
        &running_sched,
        start + 45,
    );
    assert_eq!(grace_snap.status, WatchdogStatus::Pending);
    assert!(
        grace_snap
            .message
            .contains("watchdog grace period active (45/120s)")
    );

    // RUNNING past grace with active GPU and CPU telemetry -> Ok / Active
    let mut telemetry = RecordedTelemetry {
            gpu_rows: vec![
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:02:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":60.0,"memory_used_mib":4000,"memory_total_mib":16000}"#,
                )
                .unwrap(),
                serde_json::from_str(
                    r#"{"sampled_at":"2026-04-10T10:03:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":70.0,"memory_used_mib":4000,"memory_total_mib":16000}"#,
                )
                .unwrap(),
            ],
            cpu_rows: vec![
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:02:00Z","node":"n0","cpu_util_pct":50.0}"#,
                )
                .unwrap(),
                CpuSampleRow::from_json_line(
                    r#"{"sampled_at":"2026-04-10T10:03:00Z","node":"n0","cpu_util_pct":55.0}"#,
                )
                .unwrap(),
            ],
            ..RecordedTelemetry::default()
        };
    telemetry.meta =
        Some(serde_json::from_str(r#"{"interval_seconds":60,"collectors":[]}"#).unwrap());
    let active_snap = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config: config.clone(),
            expected_nodes: 1,
            phase_ctx: &default_phase,
            archive_boundary: None,
            source: HistorySource::Recorded(&telemetry),
        },
        &running_sched,
        start + 200,
    );
    assert_eq!(active_snap.status, WatchdogStatus::Ok);
    assert_eq!(active_snap.observations.len(), 2);
    assert_eq!(
        active_snap.observations[0].classification,
        WatchdogClassification::Active
    );
    assert_eq!(
        active_snap.observations[1].classification,
        WatchdogClassification::Active
    );

    // Declared expect_idle phase suppresses both GPU and CPU idle warnings
    let phase_ctx = PhaseWatchdogContext {
        active_expect_idle_gpu_phase: Some("checkpoint".into()),
        active_expect_idle_cpu_phase: Some("checkpoint".into()),
        ..PhaseWatchdogContext::default()
    };
    let suppressed_snap = classify_watchdog_for_record_with_end(
        &WatchdogEvalContext {
            record: &record,
            started_at: Some(start),
            finished_at: None,
            config,
            expected_nodes: 1,
            phase_ctx: &phase_ctx,
            archive_boundary: None,
            source: HistorySource::Recorded(&empty_telemetry),
        },
        &running_sched,
        start + 200,
    );
    assert_eq!(suppressed_snap.status, WatchdogStatus::Ok);
    assert!(
        suppressed_snap.observations[0]
            .message
            .contains("gpu idle warning suppressed during declared expect_idle phase 'checkpoint'")
    );
    assert!(
        suppressed_snap.observations[1]
            .message
            .contains("cpu idle warning suppressed during declared expect_idle phase 'checkpoint'")
    );
}

#[test]
fn filter_samples_for_phase_and_gpu_sample_history_and_watchdog_history_edge_cases() {
    // filter_samples_for_phase: min_ts, expect_idle_intervals, bad ts preserved, and no-op
    let samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(1.0, None)),
        ("2026-04-10T10:01:00Z".to_string(), sample(2.0, None)),
        ("2026-04-10T10:02:00Z".to_string(), sample(3.0, None)),
        ("2026-04-10T10:03:00Z".to_string(), sample(4.0, None)),
        ("not-a-timestamp".to_string(), sample(5.0, None)),
    ]);
    assert_eq!(filter_samples_for_phase(&samples, None, &[]).len(), 5);
    let t1 = parse_scheduler_timestamp("2026-04-10T10:01:00Z").unwrap();
    let t2 = parse_scheduler_timestamp("2026-04-10T10:02:00Z").unwrap();
    let t3 = parse_scheduler_timestamp("2026-04-10T10:03:00Z").unwrap();
    let filtered = filter_samples_for_phase(&samples, Some(t1), &[(t2, t3)]);
    assert!(!filtered.contains_key("2026-04-10T10:00:00Z"));
    assert!(filtered.contains_key("2026-04-10T10:01:00Z"));
    assert!(!filtered.contains_key("2026-04-10T10:02:00Z"));
    assert!(filtered.contains_key("2026-04-10T10:03:00Z"));
    assert!(filtered.contains_key("not-a-timestamp"));

    // gpu_sample_history: coalesces :00Z and :00.000Z at the same unix second + preserves raw unparseable ts
    let gpu_rows: Vec<GpuDeviceSampleRow> = vec![
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","uuid":"GPU-1","utilization_gpu":20.0,"memory_used_mib":1000,"memory_total_mib":10000}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"2026-04-10T10:00:00.000Z","node":"n0","uuid":"GPU-2","utilization_gpu":40.0,"memory_used_mib":2000,"memory_total_mib":10000}"#,
            )
            .unwrap(),
            serde_json::from_str(
                r#"{"sampled_at":"bad-ts","node":"n0","uuid":"GPU-1","utilization_gpu":10.0,"memory_used_mib":500,"memory_total_mib":10000}"#,
            )
            .unwrap(),
        ];
    let gpu_hist = gpu_sample_history(&gpu_rows);
    assert_eq!(gpu_hist.len(), 2);
    let coalesced = gpu_hist
        .get("2026-04-10T10:00:00Z")
        .expect("coalesced tick");
    assert_eq!(coalesced.compute_values_pct.len(), 2);
    assert!(gpu_hist.contains_key("bad-ts"));

    // watchdog_history: records meta_error, protocol_version_warning, skipped sampler rows, and skipped Slurm rows
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record = two_node_record(tmp.path());
    let telemetry = RecordedTelemetry {
        meta: Some(
            serde_json::from_str(
                r#"{"interval_seconds":10,"sampler_protocol":999,"collectors":[]}"#,
            )
            .unwrap(),
        ),
        meta_error: Some("meta warning".into()),
        skipped_gpu: 2,
        slurm: Some(RecordedSlurm::from_lines(&[
            "{malformed-slurm-json".to_string()
        ])),
        ..RecordedTelemetry::default()
    };
    let hist = watchdog_history(tmp.path(), &record, &telemetry, None);
    assert!(hist.notes.iter().any(|n| n.contains("meta warning")));
    assert!(
        hist.notes
            .iter()
            .any(|n| n.contains("protocol version 999"))
    );
    assert!(
        hist.notes
            .iter()
            .any(|n| n.contains("skipped 2 malformed sampler rows"))
    );
    assert!(
        hist.notes
            .iter()
            .any(|n| n.contains("skipped 1 malformed Slurm memory sampler rows"))
    );
}
