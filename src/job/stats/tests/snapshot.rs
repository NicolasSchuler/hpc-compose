use std::collections::BTreeMap;
use std::fs;

use super::super::jsonl_tail::{
    TailReadBudget, decode_ordered_jsonl_suffix, latest_ordered_jsonl_group,
    ordered_jsonl_group_for_timestamp,
};
use super::super::sampler::{
    deduplicate_gpu_devices, load_cpu_snapshot, load_gpu_snapshot, load_slurm_sampler_snapshot,
};
use super::super::*;
use crate::job::measurement::MeasuredRun;
use crate::job::model::{SubmissionBackend, SubmissionRecord};
use crate::job::observation::JobObservation;
use crate::job::runtime_state::ServiceRuntimeStateFile;
use crate::job::sampler_protocol::GpuDeviceSampleRow;
use crate::job::scheduler::{SchedulerOptions, SchedulerStatus};
use crate::tracked_paths::MetricsFile;

#[test]
fn watch_stats_reuse_state_and_one_bounded_read_of_each_sampler_file() {
    let tmp = tempfile::tempdir().unwrap();
    let mut record =
        crate::job::record::tracked_record(&tmp.path().join("compose.yaml"), "123", 0, "main");
    record.backend = SubmissionBackend::Local;
    let root = crate::job::runtime_job_root_for_record(&record);
    let metrics = root.join("metrics");
    fs::create_dir_all(&metrics).unwrap();
    let state = root.join("state.json");
    fs::write(
        &state,
        r#"{"attempt":2,"job_status":"RUNNING","services":[]}"#,
    )
    .unwrap();
    let observation = JobObservation::for_polling(&record, 1_765_100_005);
    fs::write(
        &state,
        r#"{"attempt":3,"job_status":"RUNNING","services":[]}"#,
    )
    .unwrap();
    fs::write(
        metrics.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[
            {"name":"slurm","enabled":true,"available":true},
            {"name":"cpu","enabled":true,"available":true},
            {"name":"gpu","enabled":true,"available":true}]}"#,
    )
    .unwrap();
    for (file, row) in [
        (
            "gpu.jsonl",
            r#"{"sampled_at":"2025-12-07T09:33:25Z","node":"n0","index":"0","uuid":"gpu-a","utilization_gpu":"80"}"#,
        ),
        (
            "cpu.jsonl",
            r#"{"sampled_at":"2025-12-07T09:33:25Z","node":"n0","cpu_util_pct":71.0}"#,
        ),
        (
            "coverage.jsonl",
            r#"{"ts":1765100005,"collector":"gpu","scope":"allocation","observed_nodes":1,"expected_nodes":1,"degraded":false}"#,
        ),
        (
            "slurm.jsonl",
            r#"{"sampled_at":"2025-12-07T09:33:25Z","step_id":"123.0","ntasks":"1"}"#,
        ),
    ] {
        let mut rows = vec![0xff, b'\n'];
        rows.extend_from_slice(row.as_bytes());
        rows.extend_from_slice(b"\n{\"truncated\":");
        fs::write(metrics.join(file), rows).unwrap();
    }
    crate::job::polling::take_reads();
    crate::job::telemetry_io::take();
    let scheduler = build_local_scheduler_status(observation.runtime_state());
    let snapshot =
        live_stats_from_observation(&record, &StatsOptions::default(), scheduler, &observation)
            .unwrap();
    assert_eq!(snapshot.attempt, Some(2));
    let sampler = snapshot.sampler.unwrap();
    assert_eq!(sampler.gpu.unwrap().gpus.len(), 1);
    assert_eq!(sampler.cpu.unwrap().summary.mean_util_pct, Some(71.0));
    assert_eq!(snapshot.steps[0].step_id, "123.0");
    assert!(crate::job::telemetry_io::take().opened.is_empty());
    let reads = crate::job::polling::take_reads();
    for file in [
        "meta.json",
        "gpu.jsonl",
        "cpu.jsonl",
        "coverage.jsonl",
        "slurm.jsonl",
    ] {
        let path = metrics.join(file);
        assert_eq!(reads[&path], (1, fs::metadata(path).unwrap().len()));
    }
}

#[test]
fn sampled_devices_do_not_supply_missing_step_allocations() {
    let temp = tempfile::tempdir().expect("tempdir");
    let record =
        crate::job::record::tracked_record(&temp.path().join("compose.yaml"), "123", 0, "main");
    let metrics = crate::job::runtime_job_root_for_record(&record).join("metrics");
    fs::create_dir_all(&metrics).unwrap();
    fs::write(
        metrics.join("meta.json"),
        r#"{"interval_seconds":5,"collectors":[
                {"name":"slurm","enabled":true,"available":true},
                {"name":"gpu","enabled":true,"available":true}
            ]}"#,
    )
    .unwrap();
    fs::write(metrics.join("gpu.jsonl"),
            r#"{"sampled_at":"2026-04-10T10:00:00Z","node":"n0","index":"0","uuid":"gpu-a","utilization_gpu":"80"}"#).unwrap();
    fs::write(
        metrics.join("slurm.jsonl"),
        r#"{"sampled_at":"2026-04-10T10:00:00Z","step_id":"123.0","alloc_tres":"cpu=1,gres/gpu=1"}
{"sampled_at":"2026-04-10T10:00:00Z","step_id":"123.1","alloc_tres":"cpu=2"}
"#,
    )
    .unwrap();
    let stats = build_stats_snapshot_from_record_bounded(
        record,
        &StatsOptions::default(),
        true,
        Some(temp.path()),
    )
    .unwrap();
    assert_eq!(stats.sampler.unwrap().gpu.unwrap().gpus.len(), 1);
    assert_eq!(stats.steps.len(), 2);
    assert_eq!(stats.steps[0].gpu_count.as_deref(), Some("1"));
    assert_eq!(stats.steps[1].gpu_count, None);
}

#[test]
fn stats_from_record_bounded_clips_by_phase_window_and_uses_deterministic_archive_watchdog_time() {
    use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionKind};

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let job_root = root.join(".hpc-compose/77101");
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        concat!(
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    command: [\"sh\", \"-c\", \"true\"]\n",
            "slurm:\n",
            "  watchdog:\n",
            "    enabled: true\n",
            "    grace_period: 60s\n",
            "  phases:\n",
            "    - name: load\n",
            "      enter: { type: marker }\n",
            "    - name: train\n",
            "      enter: { type: marker }\n"
        ),
    )
    .expect("compose");
    let snapshot_yaml = serde_norway::to_string(
        &crate::spec::ComposeSpec::load(&compose)
            .expect("load compose")
            .effective_config(&root.join("cache"), &BTreeMap::new())
            .expect("effective config"),
    )
    .expect("serialize snapshot");
    fs::remove_file(&compose).expect("remove compose so archive replay uses snapshot only");

    const START: u64 = 1_765_100_000;
    let record = SubmissionRecord {
        schema_version: SUBMISSION_SCHEMA_VERSION,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "77101".into(),
        submitted_at: START,
        compose_file: compose,
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join("job.sbatch"),
        cache_dir: root.join("cache"),
        runtime_root: None,
        batch_log: root.join("batch.out"),
        batch_log_managed: false,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        service_name: None,
        command_override: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: Some(snapshot_yaml),
        cached_artifacts: Vec::new(),
        provenance: None,
        script_sha256: None,
        archived_script_path: None,
        lineage: None,
        cluster_profile: None,
    };
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "backend": "slurm",
            "job_status": "RUNNING",
            "updated_at_unix": START + 20,
            "job_started_at": START,
            "services": [{ "service_name": "app", "started_at": START }]
        })
        .to_string(),
    )
    .expect("state.json");
    fs::write(
            job_root.join("events.jsonl"),
            format!(
                "{{\"seq\":1,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"load\",\"track\":\"main\"}}\n\
                 {{\"seq\":2,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"load\",\"track\":\"main\"}}\n\
                 {{\"seq\":3,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"train\",\"track\":\"main\"}}\n\
                 {{\"seq\":4,\"ts_unix\":{},\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"train\",\"track\":\"main\"}}\n",
                START,
                START + 10,
                START + 10,
                START + 20
            ),
        )
        .expect("events.jsonl");
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{ "name": "gpu", "enabled": true, "available": true }]
        })
        .to_string(),
    )
    .expect("meta.json");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"10\",\"power_draw_w\":\"100.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:40Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"power_draw_w\":\"200.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

    let opts = StatsOptions {
        summary: true,
        by_phase: true,
        window: Some((START + 10, START + 20)),
        ..StatsOptions::default()
    };
    let snap = build_stats_snapshot_from_record_bounded(record, &opts, true, Some(root))
        .expect("bounded stats snapshot");
    // Watchdog in archive_mode uses deterministic persisted timestamp (START + 20 => age 20/60s),
    // NOT live unix_timestamp_now().
    let wd = snap.watchdog.expect("watchdog");
    assert_eq!(wd.status, crate::job::watchdog::WatchdogStatus::Pending);
    assert_eq!(wd.message, "watchdog grace period active (20/60s)");

    // --by-phase --window [START+10, START+20] excludes `load` [0, 10] and keeps only `train` [10, 20].
    let phases = snap.phases.expect("windowed phases");
    let names: Vec<&str> = phases.phases.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(names, vec!["train"]);
    assert_eq!(phases.phases[0].duration_seconds, 10.0);
    assert!(phases.conservation.conserved_within_tolerance);
}

#[test]
fn archive_mode_without_boundary_skips_host_spec_and_offline_live_measurement_is_consistent() {
    use crate::job::model::SchedulerSource;
    use crate::job::phases::PhaseSourceKind;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();
    const START: u64 = 1_765_100_000;

    let compose_path = root.join("compose.yaml");
    let overlay_path = root.join("overlay.yaml");
    fs::write(
        &compose_path,
        concat!(
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    command: [\"sh\", \"-c\", \"true\"]\n",
            "slurm:\n",
            "  nodes: 4\n",
            "  phases:\n",
            "    - name: disk_phase\n",
            "      enter: { type: marker }\n",
        ),
    )
    .expect("compose");
    fs::write(
        &overlay_path,
        concat!(
            "slurm:\n",
            "  watchdog:\n",
            "    enabled: true\n",
            "    grace_period: 60s\n",
        ),
    )
    .expect("overlay");

    let mut record = crate::job::record::tracked_record(&compose_path, "903", START, "main");
    record.overlay_files = vec![overlay_path];
    record.config_snapshot_yaml = None;

    let job_root = crate::job::runtime_job_root_for_record(&record);
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "job_status": "RUNNING",
            "job_started_at": START,
            "services": [{ "service_name": "app", "started_at": START }]
        })
        .to_string(),
    )
    .expect("state.json");
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [{ "name": "gpu", "enabled": true, "available": true }]
        })
        .to_string(),
    )
    .expect("meta.json");
    fs::write(
            metrics_dir.join("gpu.jsonl"),
            concat!(
                "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"50\",\"power_draw_w\":\"150.0\"}\n",
                "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"device_kind\":\"physical\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"50\",\"power_draw_w\":\"150.0\"}\n"
            ),
        )
        .expect("gpu.jsonl");

    // archive_mode=true with explicit_archive_boundary=None must NOT read host Compose/overlay files.
    let opts = StatsOptions {
        summary: true,
        by_phase: true,
        ..StatsOptions::default()
    };
    let archive_snap = build_stats_snapshot_from_record_bounded(record.clone(), &opts, true, None)
        .expect("archive stats without boundary");
    assert!(
        archive_snap.watchdog.is_none(),
        "archive_mode=true without boundary must not read host watchdog overlay"
    );
    let archive_phases = archive_snap.phases.as_ref().expect("archive phases");
    assert_ne!(
        archive_phases.source,
        PhaseSourceKind::Declared,
        "archive_mode=true without boundary must not load declared phases from host compose"
    );
    let archive_gpu_cov = archive_snap
        .sampler
        .as_ref()
        .and_then(|s| s.collectors.iter().find(|c| c.name == "gpu"))
        .and_then(|c| c.coverage.as_ref())
        .expect("gpu coverage");
    assert_eq!(
        archive_gpu_cov.expected_nodes, 1,
        "archive_mode=true without boundary must not read nodes: 4 from host compose"
    );
    let archive_latest = build_stats_snapshot_from_record_bounded(
        record.clone(),
        &StatsOptions::default(),
        true,
        None,
    )
    .expect("archive latest stats without boundary");
    assert!(
        archive_latest.watchdog.is_none(),
        "archive_mode=true latest stats without boundary must not read host watchdog overlay"
    );

    // Live offline replay (MeasuredRun::load(..., offline=true, boundary=None) +
    // stats_from_measurement, as used by load_run_telemetry_in_window) must stay
    // consistent across phases, expected_nodes, and watchdog without contacting Slurm.
    let measured = MeasuredRun::load(&record, true, None, true, None);
    assert!(measured.observation.offline);
    assert!(!measured.observation.archive_mode);
    assert_eq!(measured.expected_nodes, 4);
    let live_offline = stats_from_measurement(&record, &measured).expect("live offline stats");
    assert_eq!(live_offline.scheduler.source, SchedulerSource::LocalOnly);
    assert_eq!(
        live_offline.phases.as_ref().map(|p| p.source),
        Some(PhaseSourceKind::Declared),
        "live offline phases should load host compose"
    );
    assert!(
        live_offline.watchdog.is_some(),
        "live offline watchdog must match phases and load host overlay"
    );
}

#[test]
fn stats_surfaces_newer_sampler_protocol_warning_and_clears_cpu_only_gpu_degradation() {
    use crate::job::model::{SUBMISSION_SCHEMA_VERSION, SubmissionKind};

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let job_root = root.join(".hpc-compose/77109");
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
            metrics_dir.join("meta.json"),
            serde_json::json!({
                "sampler_protocol": 99,
                "interval_seconds": 5,
                "collectors": [
                    {
                        "name": "gpu",
                        "enabled": true,
                        "available": false,
                        "coverage": {
                            "scope": "unknown",
                            "expected_nodes": 1,
                            "observed_nodes": 0,
                            "degraded": true,
                            "reason": "no GPU telemetry tool (nvidia-smi, amd-smi, rocm-smi) is available on n0"
                        },
                        "notes": ["no GPU telemetry tool"]
                    },
                    {
                        "name": "cpu",
                        "enabled": true,
                        "available": true,
                        "coverage": {
                            "scope": "allocation",
                            "expected_nodes": 1,
                            "observed_nodes": 1,
                            "degraded": false
                        },
                        "notes": []
                    }
                ]
            })
            .to_string(),
        )
        .expect("meta.json");
    fs::write(
            metrics_dir.join("cpu.jsonl"),
            "{\"sampled_at\":\"2026-04-10T10:00:00Z\",\"node\":\"n0\",\"cpu_util_pct\":25.0,\"core_count\":16}\n",
        )
        .expect("cpu.jsonl");
    fs::write(
        job_root.join("host.json"),
        serde_json::json!({ "schema_version": 1, "gpus": [] }).to_string(),
    )
    .expect("host.json");

    let record = SubmissionRecord {
            schema_version: SUBMISSION_SCHEMA_VERSION,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "77109".to_string(),
            submitted_at: 1_775_815_200,
            compose_file: root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: root.to_path_buf(),
            script_path: root.join("job.sbatch"),
            cache_dir: root.join("cache"),
            runtime_root: None,
            batch_log: job_root.join("logs/batch.out"),
            batch_log_managed: true,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: Some(
                "name: cpu-only\nslurm:\n  metrics:\n    enabled: true\nservices:\n  app:\n    image: alpine:3.20\n"
                    .to_string(),
            ),
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        };

    let snap = build_stats_snapshot_from_record_bounded(
        record,
        &StatsOptions::default(),
        true,
        Some(root),
    )
    .expect("stats snapshot");
    assert!(
        snap.notes
            .iter()
            .any(|note| note.contains("sampler protocol version 99")),
        "expected protocol version warning in notes: {:?}",
        snap.notes
    );
    let gpu_collector = snap
        .sampler
        .as_ref()
        .and_then(|s| s.collectors.iter().find(|c| c.name == "gpu"))
        .expect("gpu collector");
    assert!(
        !gpu_collector.enabled,
        "CPU-only job must disable GPU collector"
    );
    assert!(
        gpu_collector.coverage.is_none(),
        "CPU-only job must not keep degraded GPU coverage"
    );
    assert!(
        gpu_collector
            .note
            .as_deref()
            .is_some_and(|n| n.contains("no GPU on this job")),
        "expected 'no GPU on this job' note: {:?}",
        gpu_collector.note
    );
}

#[test]
fn stats_snapshot_with_status_unavailable_detail_jsonl_errors_and_sstat_failures() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "").expect("compose");
    let record = crate::job::record::tracked_record(&compose, "777", 1_700_000_000, "main");
    crate::job::record::write_submission_record(&record).expect("write record");

    let empty_bin = tmpdir.path().join("empty-bin");
    crate::platform::write_test_script(&empty_bin, "#!/bin/sh\nexit 0\n");
    let opts = StatsOptions {
        scheduler: SchedulerOptions {
            squeue_bin: empty_bin.display().to_string(),
            sacct_bin: empty_bin.display().to_string(),
        },
        sstat_bin: empty_bin.display().to_string(),
        ..StatsOptions::default()
    };
    let prefetched = SchedulerStatus {
        state: "RUNNING".into(),
        source: crate::job::model::SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let snap = build_stats_snapshot_with_status(&compose, Some("777"), &opts, Some(prefetched))
        .expect("build_stats_snapshot_with_status");
    assert_eq!(snap.scheduler.state, "RUNNING");

    // command_unavailable_anyhow_detail fallback branches: io::Error and plain anyhow error.
    let io_err = anyhow::Error::new(std::io::Error::new(
        std::io::ErrorKind::NotFound,
        "no such binary",
    ));
    assert!(command_unavailable_anyhow(&io_err));
    assert!(command_unavailable_anyhow_detail("sstat", "/no/sstat", &io_err).contains("sstat"));
    let generic_err = anyhow::anyhow!("unexpected boom");
    assert!(!command_unavailable_anyhow(&generic_err));
    assert!(
        command_unavailable_anyhow_detail("sstat", "/no/sstat", &generic_err)
            .contains("unexpected boom")
    );

    // Empty JSONL files return empty groups cleanly; suffix with start_offset > 0 and no newline returns empty.
    let empty_file = tmpdir.path().join("empty.jsonl");
    fs::write(&empty_file, b"").unwrap();
    assert!(
        latest_ordered_jsonl_group(&empty_file, TailReadBudget::WholeFile)
            .unwrap()
            .0
            .is_empty()
    );
    assert!(
        ordered_jsonl_group_for_timestamp(
            &empty_file,
            "2026-04-10T10:00:00Z",
            TailReadBudget::WholeFile
        )
        .unwrap()
        .0
        .is_empty()
    );
    let no_nl =
        decode_ordered_jsonl_suffix(10, &[b"no-newline-here".to_vec()], TailReadBudget::Bounded);
    assert!(no_nl.lines.is_empty());

    // CPU, GPU, and Slurm JSONL parse error branches + deduplicate_gpu_devices keyless row.
    let metrics_dir = tmpdir.path().join("metrics");
    fs::create_dir_all(&metrics_dir).unwrap();
    let mut skipped = 0usize;

    fs::write(
        MetricsFile::Cpu.path_in(&metrics_dir),
        r#"{"sampled_at":"2026-04-10T10:00:00Z","cpu_util_pct":true}"#,
    )
    .unwrap();
    assert!(load_cpu_snapshot(&metrics_dir, &mut skipped).is_err());

    fs::write(
        MetricsFile::Gpu.path_in(&metrics_dir),
        r#"{"sampled_at":"2026-04-10T10:00:00Z","utilization_gpu":true}"#,
    )
    .unwrap();
    assert!(
        load_gpu_snapshot(
            &metrics_dir,
            None,
            TailReadBudget::WholeFile,
            None,
            &mut skipped,
        )
        .is_err()
    );

    fs::write(MetricsFile::Slurm.path_in(&metrics_dir), "{not-json}\n").unwrap();
    assert!(
        load_slurm_sampler_snapshot(&metrics_dir, TailReadBudget::WholeFile, &mut skipped).is_err()
    );
    fs::write(
        MetricsFile::Slurm.path_in(&metrics_dir),
        r#"{"sampled_at":"2026-04-10T10:00:00Z"}"#,
    )
    .unwrap();
    assert!(
        load_slurm_sampler_snapshot(&metrics_dir, TailReadBudget::WholeFile, &mut skipped).is_err()
    );

    // deduplicate_gpu_devices preserves keyless devices (uuid: None, index: None).
    let keyless = GpuDeviceSample {
        node: None,
        rank: None,
        local_rank: None,
        service: None,
        collector: None,
        vendor: None,
        device_kind: None,
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: None,
        uuid: None,
        name: None,
        utilization_gpu: Some("10".into()),
        utilization_memory: None,
        memory_used_mib: None,
        memory_total_mib: None,
        temperature_c: None,
        power_draw_w: None,
        power_limit_w: None,
    };
    assert_eq!(
        deduplicate_gpu_devices(vec![keyless.clone(), keyless]).len(),
        2
    );

    // probe_step_stats silent non-zero exit + parse_sstat_output bad fields/TRES.
    let silent_fail = tmpdir.path().join("sstat-silent-fail");
    crate::platform::write_test_script(&silent_fail, "#!/bin/sh\nexit 1\n");
    assert!(
        probe_step_stats("777", silent_fail.to_str().unwrap())
            .unwrap_err()
            .to_string()
            .contains("sstat failed for job 777")
    );
    assert!(parse_sstat_output("777", "777.0|1|00:01\n").is_err());
    assert!(parse_sstat_output("777", "777.0|1|00:01|10K|10K|not_a_kv\n").is_err());

    // In-memory GPU/process/step summary decodes and attributes without disk access.
    let steps =
        b"{\"step_id\":\"777.0\",\"step_name\":\"hpc-compose:train\",\"sluid\":\"sluid777\"}\n";
    let procs = b"{\"sampled_at\":\"2026-08-12T12:00:00Z\",\"node\":\"gpu0\",\"gpu_uuid\":\"GPU-1\",\"pid\":\"42\",\"process_name\":\"python\",\"used_memory_mib\":\"1000\",\"cgroup\":\"/sys/fs/cgroup/system.slice/slurmstepd.scope/job_777/step_0\",\"slurm_procid\":\"0\",\"slurm_localid\":\"0\"}\n";
    let gpu_row: GpuDeviceSampleRow = serde_json::from_str(
            r#"{"sampled_at":"2026-08-12T12:00:00Z","node":"gpu0","index":"0","uuid":"GPU-1","utilization_gpu":"80","memory_used_mib":"1000","memory_total_mib":"40000"}"#,
        )
        .unwrap();
    let state: ServiceRuntimeStateFile = serde_json::from_str(
            r#"{"services":[{"service_name":"train","step_name":"hpc-compose:train","placement_mode":"distributed"}]}"#,
        )
        .unwrap();
    let nodes = summarize_in_memory_gpu_and_steps("777", steps, procs, &[gpu_row], Some(&state));
    assert_eq!(nodes.len(), 1);
}
