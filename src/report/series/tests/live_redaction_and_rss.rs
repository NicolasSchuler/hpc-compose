use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::insight::files::LogSeverity;
use crate::insight::patterns::PatternFinding;
use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, RequestedVsUsedOptions, SamplingAdequacy, SamplingAdequacyTier,
    SamplingSummary, derive_requested_vs_used,
};
use crate::job::{
    AllocationEvidence, RecordedTelemetry, StatsSnapshot, SubmissionRecord,
    load_submission_record_from_archive_root, metrics_dir_for_record,
};
use crate::time_util::utc_date_and_clock;
use crate::tracked_paths;

use super::super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::super::dataset::{MAX_LIVE_LOG_DIGEST_BYTES, compute_live_job_digests};
use super::super::integrator::{populate_integrator_context, prebucket_report_ticks};
use super::super::model::{
    ARCHIVE_ROOT_PLACEHOLDER, DeviceHeatmapRow, IntegratorDeviceKind, IntegratorGpuSample,
    IntegratorInput, MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES, ReportChainOfCustody, ReportLogExcerpt,
    ReportLogFindingLine, ReportLogFindings, ReportServiceCustody, ReportServiceLane,
    ServiceLaneStatus, VerifiedAnnotationView,
};
use super::super::redact::{
    collect_raw_hosts_and_uuids_from_samples, redact_live_single_run_model,
    scrub_json_value_strings,
};
use super::super::verdict::{VerdictScope, build_verdict_sentence, snapshot_metrics_enabled};
use super::super::{
    load_single_run_model_from_archive_with_options, load_single_run_model_live_in_window,
};

#[test]
fn requested_vs_used_fields_populate_for_archived_job_205_and_194_and_live_runs() {
    let fixture_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let job205 = load_single_run_model_from_archive_with_options(
        &fixture_root,
        Some("205"),
        "tests/fixtures/run-receipts",
        false,
    )
    .expect("load archived job 205");
    assert_eq!(job205.requested_walltime_s, Some(1_800));
    assert_eq!(job205.requested_memory_mib, Some(48 * 1_024));
    // Step 205.0 (20279558144 B) + step 205.1 (2825994240 B) concurrent peak = 22035 MiB (21.5 GiB).
    assert_eq!(job205.peak_rss_mib, Some(22_035));

    let job194 = load_single_run_model_from_archive_with_options(
        &fixture_root,
        Some("194"),
        "tests/fixtures/run-receipts",
        false,
    )
    .expect("load archived job 194");
    assert_eq!(job194.requested_walltime_s, Some(900));
    assert_eq!(job194.requested_memory_mib, Some(32 * 1_024));
    assert_eq!(job194.peak_rss_mib, Some(17_818));

    // Live tracked run with both concurrent and strictly sequential steps.
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99205");
    write_tracked_job(tmp.path(), &run);
    let rec_path = tmp.path().join(".hpc-compose/jobs/99205.json");
    let mut rec_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&rec_path).unwrap()).unwrap();
    rec_json["requested_walltime"] = serde_json::json!({
        "original": "01:00:00",
        "seconds": 3600
    });
    rec_json["config_snapshot_yaml"] = serde_json::json!(
        "name: live-mem-check\nslurm:\n  time: 01:00:00\n  mem: 64G\n  complete_on: [app]\nservices:\n  api:\n    image: busybox\n  app:\n    image: busybox\n"
    );
    fs::write(&rec_path, serde_json::to_string_pretty(&rec_json).unwrap()).unwrap();
    // Tick 1: concurrent steps .0 (10 GiB) + .1 (6 GiB) = 16 GiB.
    // Tick 2: sequential step .2 alone (12 GiB) -> must not be added to .0/.1.
    let slurm_path = tmp.path().join(".hpc-compose/99205/metrics/slurm.jsonl");
    fs::write(
        &slurm_path,
        concat!(
            r#"{"sampled_at":"2026-12-10T01:50:18Z","step_id":"99205.0","ntasks":"1","ave_rss":"10G","max_rss":"10G"}"#,
            "\n",
            r#"{"sampled_at":"2026-12-10T01:50:18Z","step_id":"99205.1","ntasks":"1","ave_rss":"6G","max_rss":"6G"}"#,
            "\n",
            r#"{"sampled_at":"2026-12-10T01:50:23Z","step_id":"99205.2","ntasks":"1","ave_rss":"12G","max_rss":"12G"}"#,
            "\n"
        ),
    )
    .unwrap();
    let live_record = load_submission_record_from_archive_root(tmp.path(), Some("99205")).unwrap();
    let live_model =
        load_single_run_model_live_in_window(&live_record, &BTreeSet::new(), false, None)
            .expect("load live model");
    assert_eq!(live_model.requested_walltime_s, Some(3_600));
    assert_eq!(live_model.requested_memory_mib, Some(64 * 1_024));
    assert_eq!(live_model.peak_rss_mib, Some(16 * 1_024));

    // Serialization omits the new fields when None (backward compatible).
    let minimal_tmp = tempfile::tempdir().expect("tempdir");
    let minimal_run = FixtureRun::new("99206");
    write_tracked_job(minimal_tmp.path(), &minimal_run);
    let minimal = load_single_run_model_from_archive_with_options(
        minimal_tmp.path(),
        Some("99206"),
        "bundle",
        false,
    )
    .expect("load minimal");
    assert_eq!(minimal.requested_walltime_s, None);
    assert_eq!(minimal.requested_memory_mib, None);
    assert_eq!(minimal.peak_rss_mib, None);
    let serialized = serde_json::to_value(&minimal).expect("serialize");
    assert!(serialized.get("requested_walltime_s").is_none());
    assert!(serialized.get("requested_memory_mib").is_none());
    assert!(serialized.get("peak_rss_mib").is_none());
}

#[test]
fn live_redaction_scrubs_first_failure_node_gpu_processes_watchdog_phases_events_and_annotations() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new("99210");
    run.failed = true;
    write_tracked_job(tmp.path(), &run);

    let job_dir = tmp.path().join(".hpc-compose/99210");
    let canary = "canary-secret-token-xyz789";

    // Inject first_failure_node in state.json.
    let state_path = job_dir.join("state.json");
    let mut state_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&state_path).unwrap()).unwrap();
    state_json["services"][1]["first_failure_at"] = serde_json::json!(FIXTURE_T0 + 30);
    state_json["services"][1]["first_failure_exit_code"] = serde_json::json!(1);
    state_json["services"][1]["first_failure_node"] = serde_json::json!("secret-fail-node-09");
    state_json["services"][1]["first_failure_rank"] = serde_json::json!("0");
    fs::write(
        &state_path,
        serde_json::to_string_pretty(&state_json).unwrap(),
    )
    .unwrap();

    // Inject host OS PID & process name in gpu_processes.jsonl matching the last GPU tick.
    let (date, clock) = utc_date_and_clock(FIXTURE_T0 + 60);
    let last_iso = format!("{date}T{clock}Z");
    fs::write(
        job_dir.join("metrics/gpu_processes.jsonl"),
        format!(
            "{{\"sampled_at\":\"{last_iso}\",\"node\":\"node-01\",\"gpu_uuid\":\"gpu-01\",\"pid\":\"419827\",\"process_name\":\"/opt/internal/secret_trainer\",\"used_memory_mib\":\"4096\"}}\n"
        ),
    )
    .unwrap();

    // Inject sensitive tokens in events.jsonl (`stop_reason`, `request_id`, `signal`, `phase`, `track`).
    let mut events_raw = fs::read_to_string(job_dir.join("events.jsonl")).unwrap();
    events_raw.push_str(&format!(
        "{{\"seq\":6,\"ts_unix\":{},\"attempt\":0,\"kind\":\"service.exited\",\"service\":\"app\",\"stop_reason\":\"reason-{canary} on secret-fail-node-09\",\"request_id\":\"req-{canary}\",\"signal\":\"SIG-{canary}\",\"phase\":\"phase-{canary}\",\"track\":\"track-{canary}\"}}\n",
        FIXTURE_T0 + 55
    ));
    fs::write(job_dir.join("events.jsonl"), events_raw).unwrap();

    // Inject sensitive tokens across annotation citations, tool_calls, and draft verification_summary.
    let annotation = serde_json::json!({
        "schema_version": 1,
        "id": format!("ann-{canary}"),
        "created_at_unix": FIXTURE_T0 + 65,
        "author": "agent",
        "kind": "triage",
        "trigger": format!("trigger-{canary}"),
        "summary": format!("Observed issue on secret-fail-node-09 with {canary}"),
        "provenance": "model_interpretation",
        "citations": [{
            "token": "c1",
            "call_id": "call-1",
            "json_pointer": "/summary/wall_seconds",
            "provenance": "measured",
            "resolved_value": {"host": "secret-fail-node-09", "secret": canary},
            "formatted": format!("formatted-{canary} secret-fail-node-09")
        }],
        "tool_calls": [{
            "call_id": "call-1",
            "tool": "stats",
            "args_summary": format!("--token {canary} --host secret-fail-node-09"),
            "payload_bytes": 128,
            "included_log_text": false
        }],
        "draft": {
            "kind": "phases",
            "yaml": format!("phases: [{canary}]"),
            "verified_locally": true,
            "verification_summary": format!("verified on secret-fail-node-09 with {canary}")
        }
    });
    fs::write(job_dir.join("annotations.jsonl"), format!("{annotation}\n")).unwrap();

    let record = load_submission_record_from_archive_root(tmp.path(), Some("99210")).unwrap();
    let secrets = BTreeSet::from([canary.to_string()]);
    let mut model = load_single_run_model_live_in_window(&record, &secrets, true, None)
        .expect("load live redacted model");
    assert!(
        model
            .stats_output
            .inner
            .first_failure
            .as_ref()
            .and_then(|ff| ff.node.as_deref())
            .is_some_and(|n| n != "secret-fail-node-09" && n.starts_with("node-")),
        "first_failure.node should be populated and pseudonymized: {:?}",
        model.stats_output.inner.first_failure
    );

    // Also exercise watchdog & phase scrubbing directly via `redact_live_single_run_model`.
    model.stats_output.inner.watchdog = Some(crate::job::WatchdogSnapshot {
        enabled: true,
        action: crate::spec::WatchdogAction::Warn,
        status: crate::job::WatchdogStatus::Warning,
        message: format!("watchdog alert on secret-fail-node-09 token={canary}"),
        grace_period_seconds: 60,
        observations: vec![crate::job::WatchdogObservation {
            resource: crate::job::WatchdogResource::Gpu,
            status: crate::job::WatchdogStatus::Warning,
            classification: crate::job::WatchdogClassification::ResidentIdle,
            window_seconds: 60,
            observed_seconds: 60,
            sample_count: 10,
            mean_compute_pct: Some(1.0),
            max_compute_pct: Some(2.0),
            memory_resident_pct: Some(80.0),
            memory_signal: Some(format!("resident-{canary}")),
            message: format!("obs on secret-fail-node-09 with {canary}"),
        }],
        telemetry_coverage: vec![crate::job::CollectorCoverageSummary {
            collector: "gpu".to_string(),
            coverage: crate::job::CollectorCoverage {
                scope: crate::job::CollectorCoverageScope::Allocation,
                expected_nodes: 1,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: Some(true),
                degraded_ticks: Some(1),
                reason: Some(format!("cov-reason: {canary} on secret-fail-node-09")),
            },
        }],
        confidence_notes: vec![format!("confidence: {canary} on secret-fail-node-09")],
    });
    if let Some(phases) = model.stats_output.inner.phases.as_mut()
        && let Some(first) = phases.phases.first_mut()
    {
        first.name = format!("phase-snap-{canary}");
        first.track = format!("track-snap-{canary}");
    }
    if let Some(first_band) = model.phase_bands.first_mut() {
        first_band.name = format!("band-{canary}");
        first_band.track = format!("band-track-{canary}");
    }
    let extra_hosts = BTreeSet::from(["secret-fail-node-09".to_string()]);
    redact_live_single_run_model(
        &mut model,
        &record,
        &secrets,
        &extra_hosts,
        &BTreeSet::new(),
    );

    assert!(
        model
            .stats_output
            .inner
            .sampler
            .as_ref()
            .and_then(|s| s.gpu.as_ref())
            .is_some_and(|g| g.processes.is_empty()),
        "live redaction must clear gpu.processes so host OS PIDs cannot leak"
    );
    let html = super::super::super::html::render_single_run_html(&model, "hpc-compose stats");
    for forbidden in ["secret-fail-node-09", "419827", "secret_trainer", canary] {
        assert!(
            !html.contains(forbidden),
            "rendered live HTML leaked `{forbidden}`"
        );
    }
}

#[test]
fn live_redaction_pseudonymizes_dropped_node_hostnames_when_integrator_is_omitted() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99211");
    write_tracked_job(tmp.path(), &run);

    let job_dir = tmp.path().join(".hpc-compose/99211");
    // Remove host.json so raw hostnames only exist inside gpu.jsonl / cpu.jsonl.
    fs::remove_file(job_dir.join("host.json")).expect("remove host.json");

    // Write > MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES rows where `secret-dropped-node-77`
    // appears early and drops out before the final tick (so only `secret-surviving-node-88`
    // appears in `sampler.gpu`, and `model.integrator` is dropped completely).
    let total_ticks = (MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES + 50) as u64;
    let mut gpu_lines = String::with_capacity(total_ticks as usize * 180);
    for i in 0..total_ticks {
        let (date, clock) = utc_date_and_clock(FIXTURE_T0 + i * 5);
        let node = if i < 20 {
            "secret-dropped-node-77"
        } else {
            "secret-surviving-node-88"
        };
        let uuid = if i < 20 {
            "GPU-dropped-uuid-77"
        } else {
            "GPU-surviving-uuid-88"
        };
        gpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{date}T{clock}Z\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\"name\":\"NVIDIA A100\",\"utilization_gpu\":\"50\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"81920\",\"power_draw_w\":\"180.0\",\"power_limit_w\":\"400.0\"}}\n"
        ));
    }
    fs::write(job_dir.join("metrics/gpu.jsonl"), gpu_lines).expect("write large gpu.jsonl");
    fs::write(
        job_dir.join("metrics/cpu.jsonl"),
        "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"node\":\"secret-dropped-node-77\",\"cpu_util_pct\":20.0}\n\
         {\"sampled_at\":\"2025-12-07T09:33:25Z\",\"node\":\"secret-surviving-node-88\",\"cpu_util_pct\":30.0}\n",
    )
    .expect("write cpu.jsonl");
    fs::write(job_dir.join("metrics/coverage.jsonl"), "").expect("clear coverage.jsonl");

    let record = load_submission_record_from_archive_root(tmp.path(), Some("99211")).unwrap();
    let model = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("load large live model");
    assert!(
        model.integrator.gpu_samples.is_empty(),
        "test requires > MAX_EMBEDDED_INTEGRATOR_GPU_SAMPLES so model.integrator is dropped"
    );
    let html = super::super::super::html::render_single_run_html(&model, "hpc-compose stats");
    for forbidden in [
        "secret-dropped-node-77",
        "secret-surviving-node-88",
        "GPU-dropped-uuid-77",
        "GPU-surviving-uuid-88",
    ] {
        assert!(
            !html.contains(forbidden),
            "large live HTML leaked dropped/surviving host or UUID `{forbidden}`"
        );
    }
    assert!(
        html.contains("node-01") && html.contains("node-02"),
        "expected both nodes pseudonymized in heatmap/HTML"
    );
}

#[test]
fn live_redaction_covers_overlays_lineage_provenance_integrator_excerpts_annotations_app_metrics_and_json_values()
 {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99220");
    write_tracked_job(tmp.path(), &run);
    let mut record =
        load_submission_record_from_archive_root(tmp.path(), Some("99220")).expect("record");

    let canary = "super-secret-canary-99220";
    let cmd_secret = "cmd-secret-token-99220";
    let env_secret = "env-secret-token-99220";
    let overlay_dir = tmp.path().join("private-overlays");
    fs::create_dir_all(&overlay_dir).unwrap();
    record.overlay_files = vec![overlay_dir.join("prod-override.yaml")];
    record.runtime_root = Some(tmp.path().join("private-runtime-root"));
    record.resume_dir = Some(tmp.path().join("private-resume-dir"));
    record.artifact_export_dir = Some(tmp.path().join("private-export").display().to_string());
    record.command_override = Some(vec![
        "python".to_string(),
        "--api-key".to_string(),
        cmd_secret.to_string(),
    ]);
    record.cluster_profile = Some("secret-cluster-profile".to_string());
    record.lineage = Some(
        serde_json::from_value(serde_json::json!({
            "parent_job_id": "99219",
            "root_job_id": "99219",
            "parent_compose_file": tmp.path().join("secret-parent/parent.yaml"),
            "relation": "resume"
        }))
        .unwrap(),
    );
    record.config_snapshot_yaml = Some(format!(
        "version: \"2\"\nslurm:\n  account: secret-acct\n  partition: secret-part\n  qos: secret-qos\n  reservation: secret-res\n  cache_dir: {}\n  runtime_root: {}\n  chdir: {}\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n    environment:\n      API_TOKEN: {env_secret}\n",
        tmp.path().join("cfg-cache").display(),
        tmp.path().join("cfg-runtime").display(),
        tmp.path().join("cfg-chdir").display(),
    ));
    record.provenance = Some(
        serde_json::from_value(serde_json::json!({
            "tool_version": "0.5.4",
            "git": {
                "sha": "deadbeef",
                "dirty": false,
                "branch": "secret-branch"
            },
            "image_refs": {
                "app": "nvcr.io/nvidia/pytorch:24.01",
                "helper": "/opt/private/images/helper.sqsh"
            },
            "staged_inputs": {
                "s3://private-bucket/dataset.tar": format!("sha256:abc {canary}")
            },
            "service_wraps": {
                "app": {
                    "label": "nsys profile --secret-flag",
                    "argv_sha256": "0".repeat(64)
                }
            }
        }))
        .unwrap(),
    );

    let mut model = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("load unredacted live model");

    model.stats_output.inner.record = Some(record.clone());
    model.stats_output.inner.resume_dir = Some(PathBuf::from("/private/resume"));
    model.stats_output.inner.reason = Some(format!("reason {canary} secret-acct"));
    model.stats_output.inner.notes = vec![format!("note {env_secret} {cmd_secret}")];
    if let Some(facts) = model.stats_output.inner.host_facts.as_mut() {
        facts.nodelist = Some("secret-node-[01-02]".to_string());
        facts.primary_node = Some("secret-node-01".to_string());
        facts.kernel = Some(format!("6.8-{canary}"));
        facts.slurm_version = Some(format!("24.05-{canary}"));
        facts.runtime_version = Some(format!("enroot-{canary}"));
    }
    if let Some(sampler) = model.stats_output.inner.sampler.as_mut() {
        for col in &mut sampler.collectors {
            col.note = Some(format!("col-note {canary}"));
            if let Some(cov) = col.coverage.as_mut() {
                cov.reason = Some(format!("col-cov {canary}"));
            }
        }
        if let Some(gpu) = sampler.gpu.as_mut() {
            gpu.nodes.push(crate::job::GpuNodeSummary {
                node: Some("secret-gpu-node-03".to_string()),
                gpu_count: 1,
                avg_utilization_gpu: Some(50.0),
                memory_used_mib: Some(1024),
                memory_total_mib: Some(81920),
                power_draw_w: Some(150.0),
                power_limit_w: Some(400.0),
            });
            let gpu_dev: crate::job::GpuDeviceSample = serde_json::from_value(serde_json::json!({
                "node": "secret-gpu-node-03",
                "index": "0",
                "uuid": "MIG-secret-slice-01",
                "parent_uuid": "GPU-secret-parent-01",
                "device_kind": "mig",
                "name": format!("A100 {canary}"),
                "service": format!("svc-{canary}"),
                "utilization_gpu": "50",
                "memory_used_mib": "1024",
                "memory_total_mib": "81920",
                "power_draw_w": "150",
                "power_limit_w": "400"
            }))
            .unwrap();
            gpu.gpus.push(gpu_dev);
        }
        if let Some(cpu) = sampler.cpu.as_mut() {
            cpu.nodes.push(crate::job::CpuNodeSample {
                node: Some("secret-cpu-node-04".to_string()),
                cpu_util_pct: Some(25.0),
                core_count: Some(8),
                loadavg_1m: Some(1.0),
            });
        }
    }
    model.chain_of_custody = Some(ReportChainOfCustody {
        git_sha: Some("deadbeef".to_string()),
        git_dirty: false,
        git_branch: Some("secret-branch".to_string()),
        source_content_hash: None,
        script_sha256: None,
        effective_config_sha256: None,
        services: vec![
            ReportServiceCustody {
                service: "app".to_string(),
                image_ref: Some("nvcr.io/nvidia/pytorch:24.01".to_string()),
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                artifact_sha256: None,
                base_verification: None,
                runtime_verification: None,
                wrap_label: Some("nsys profile --secret".to_string()),
                wrap_argv_sha256: None,
            },
            ReportServiceCustody {
                service: "helper".to_string(),
                image_ref: Some("/opt/private/images/helper.sqsh".to_string()),
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                artifact_sha256: None,
                base_verification: None,
                runtime_verification: None,
                wrap_label: None,
                wrap_argv_sha256: None,
            },
        ],
    });
    model.device_heatmap.push(DeviceHeatmapRow {
        label: "secret-heat-node · GPU 0".to_string(),
        buckets: vec![Some(50.0)],
        mean_pct: Some(50.0),
        p95_pct: Some(50.0),
        lagging: false,
        mig_board: false,
        mig_slices: None,
    });
    model.diagnostics.push(PatternFinding {
        id: "test_finding".to_string(),
        severity: crate::insight::patterns::PatternSeverity::Warn,
        title: format!("Issue on secret-heat-node ({canary})"),
        short_summary: format!("short {canary}"),
        summary: format!("summary {canary}"),
        window_rel_s: None,
        evidence: vec![("host".to_string(), format!("secret-heat-node {canary}"))],
    });
    model.integrator.names = vec![
        "secret-integ-node".to_string(),
        "MIG-integ-child".to_string(),
        "GPU-integ-parent".to_string(),
        format!("other-{canary}"),
    ];
    model.integrator.gpu_samples = vec![
        IntegratorGpuSample {
            rel_s: 0,
            node: 0,
            device: 1,
            util_pct: Some(50.0),
            power_w: Some(100.0),
            kind: IntegratorDeviceKind::MigSlice,
            parent: Some(2),
        },
        IntegratorGpuSample {
            rel_s: 5,
            node: 0,
            device: 3,
            util_pct: Some(50.0),
            power_w: Some(100.0),
            kind: IntegratorDeviceKind::PhysicalWithoutUuid,
            parent: None,
        },
    ];
    model.coverage_windows.push(CoverageWindow {
        collector: "gpu".to_string(),
        start_unix: FIXTURE_T0,
        end_unix: FIXTURE_T0 + 5,
        start_rel_s: 0.0,
        end_rel_s: 5.0,
        observed_fraction: 1.0,
        scope: "allocation".to_string(),
        degraded: false,
        reason: Some(format!("cw-reason {canary}")),
    });
    model.log_excerpts.push(ReportLogExcerpt {
        service: "app".to_string(),
        log_offset: 0,
        lines: vec![format!("excerpt line {canary} on secret-integ-node")],
    });
    model.log_findings.push(ReportLogFindings {
        label: "app".to_string(),
        lines: vec![ReportLogFindingLine {
            line_number: 1,
            severity: LogSeverity::Error,
            text: format!("error {canary} on secret-integ-node"),
        }],
        error_lines: 1,
        warning_lines: 0,
    });
    let ann_record: crate::job::JobAnnotationRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "id": format!("ann-{canary}"),
        "created_at_unix": FIXTURE_T0,
        "author": format!("author-{canary}"),
        "kind": "triage",
        "trigger": format!("trig-{canary}"),
        "model_id": format!("model-{canary}"),
        "summary": format!("summary {canary}"),
        "provenance": "inferred",
        "citations": [{
            "token": format!("tok-{canary}"),
            "call_id": format!("call-{canary}"),
            "json_pointer": format!("/ptr/{canary}"),
            "provenance": "measured",
            "resolved_value": {
                "str": format!("leaf-{canary}"),
                "arr": [format!("arr-{canary}"), 42, true, null],
                "nested": {"inner": format!("inner-{canary}")}
            },
            "formatted": format!("fmt-{canary}")
        }],
        "tool_calls": [{
            "call_id": format!("call-{canary}"),
            "tool": format!("tool-{canary}"),
            "args_summary": format!("args-{canary}"),
            "payload_bytes": 10,
            "included_log_text": false
        }],
        "draft": {
            "kind": "phases",
            "yaml": format!("phases: [{canary}]"),
            "verified_locally": true,
            "verification_summary": format!("draft-{canary}")
        }
    }))
    .unwrap();
    model.annotations.push(VerifiedAnnotationView {
        record: ann_record,
        verification: crate::job::AnnotationVerification {
            valid: false,
            unbound_numbers: vec![format!("unbound-{canary}")],
            dangling_refs: vec![format!("dangling-{canary}")],
        },
    });
    model.app_metrics.push(
        serde_json::from_value(serde_json::json!({
            "name": format!("loss-{canary}"),
            "service": format!("svc-{canary}"),
            "unit": format!("unit-{canary}"),
            "source": "sidecar",
            "time_basis": "wall_clock",
            "count": 1,
            "first": 1.0,
            "last": 1.0,
            "min": 1.0,
            "max": 1.0,
            "mean": 1.0,
            "downsampled": false,
            "points": []
        }))
        .unwrap(),
    );
    model.service_graph.job_name = Some(format!("job-{canary}"));
    model
        .service_graph
        .nodes
        .push(crate::insight::service_graph::ServiceGraphNode {
            name: "helper".to_string(),
            layer: 0,
            image: Some("/opt/private/images/helper.sqsh".to_string()),
            node_placement: None,
            gpus: None,
            readiness_label: None,
            ports: Vec::new(),
            completes_job: false,
        });
    model
        .service_graph
        .nodes
        .push(crate::insight::service_graph::ServiceGraphNode {
            name: "app".to_string(),
            layer: 0,
            image: Some("nvcr.io/nvidia/pytorch:24.01".to_string()),
            node_placement: None,
            gpus: None,
            readiness_label: None,
            ports: Vec::new(),
            completes_job: false,
        });
    model
        .files_inventory
        .entries
        .push(crate::insight::files::JobFileEntry {
            kind: "artifact",
            label: format!("lbl-{canary}"),
            relative_path: "/private/abs/output.bin".to_string(),
            size_bytes: Some(12),
            sha256: None,
            error_lines: None,
            warning_lines: None,
            bundle: None,
            cli_command: Some(format!("cat /private/abs/{canary}")),
        });
    let sa = SamplingAdequacy {
        tier: SamplingAdequacyTier::Coarse,
        interval_seconds: 60,
        sample_count: 2,
        wall_seconds: Some(120),
        interval_to_wall_ratio: Some(0.5),
        too_few_samples: true,
        rapid_burst_aliasing: false,
        rapid_swing_reversals: 0,
        reversal_rate: 0.0,
        warning: Some(format!("warn {canary}")),
        totals_quality_label: "complete (no gaps)",
    };
    model.stats_output.sampling_adequacy =
        Some(crate::output::contract::SamplingAdequacyOutput::from(&sa));

    let secrets = BTreeSet::from([canary.to_string()]);
    redact_live_single_run_model(
        &mut model,
        &record,
        &secrets,
        &BTreeSet::new(),
        &BTreeSet::new(),
    );

    let rec = model.stats_output.inner.record.as_ref().unwrap();
    assert_eq!(
        rec.overlay_files,
        vec![PathBuf::from(ARCHIVE_ROOT_PLACEHOLDER).join("prod-override.yaml")]
    );
    assert_eq!(
        rec.lineage
            .as_ref()
            .and_then(|l| l.parent_compose_file.as_ref()),
        Some(&PathBuf::from("parent.yaml"))
    );
    let prov = rec.provenance.as_ref().unwrap();
    assert_eq!(prov.git.as_ref().and_then(|g| g.branch.as_ref()), None);
    assert_eq!(
        prov.image_refs.get("app").map(String::as_str),
        Some("nvcr.io/nvidia/pytorch:24.01")
    );
    assert_eq!(
        prov.image_refs.get("helper").map(String::as_str),
        Some("<redacted-image:helper>")
    );
    assert!(
        prov.staged_inputs
            .keys()
            .all(|k| !k.contains("private-bucket"))
    );
    assert!(prov.staged_inputs.values().all(|v| !v.contains(canary)));
    assert_eq!(
        model.stats_output.inner.resume_dir.as_deref(),
        Some(Path::new("<redacted-path>"))
    );
    assert!(
        model
            .integrator
            .names
            .iter()
            .all(|n| !n.contains("secret-integ-node")
                && !n.contains("MIG-integ-child")
                && !n.contains("GPU-integ-parent")
                && !n.contains(canary))
    );
    assert!(model.log_excerpts[0].lines[0].contains("<redacted>"));
    assert!(!model.log_findings[0].lines[0].text.contains(canary));
    let ann = &model.annotations[0];
    let cit_val = &ann.record.citations[0].resolved_value;
    assert_eq!(cit_val["arr"][1], serde_json::json!(42));
    assert_eq!(cit_val["arr"][2], serde_json::json!(true));
    assert!(cit_val["arr"][3].is_null());
    assert!(!cit_val.to_string().contains(canary));
    assert!(!ann.record.tool_calls[0].args_summary.contains(canary));
    assert!(!ann.record.draft.as_ref().unwrap().yaml.contains(canary));
    assert!(!ann.verification.unbound_numbers[0].contains(canary));
    assert!(!ann.verification.dangling_refs[0].contains(canary));
    assert!(!model.app_metrics[0].name.contains(canary));
    assert!(model.files_inventory.entries.iter().any(|e| {
        e.relative_path == "<redacted-path>/output.bin"
            && !e.label.contains(canary)
            && e.cli_command
                .as_deref()
                .is_some_and(|c| !c.contains(canary))
    }));
    let serialized = serde_json::to_string(&model).expect("serialize redacted model");
    for forbidden in [
        canary,
        cmd_secret,
        env_secret,
        "secret-acct",
        "secret-part",
        "secret-qos",
        "secret-res",
        "secret-branch",
        "secret-cluster-profile",
        "secret-node-01",
        "secret-gpu-node-03",
        "secret-cpu-node-04",
        "secret-heat-node",
        "secret-integ-node",
        "MIG-secret-slice-01",
        "GPU-secret-parent-01",
        "/opt/private/images/helper.sqsh",
    ] {
        assert!(
            !serialized.contains(forbidden),
            "redacted model leaked `{forbidden}`"
        );
    }

    // Direct unit check on scrub_json_value_strings for all JSON variants.
    let mut redactor = crate::redaction::PublishRedactor::new();
    let mut val = serde_json::json!({
        "s": format!("hello {canary}"),
        "a": [format!("item {canary}"), 7, false, null],
        "o": {"k": format!("nested {canary}")},
        "n": 3.5
    });
    scrub_json_value_strings(&mut val, &mut redactor, &secrets);
    assert!(!val.to_string().contains(canary));
    assert_eq!(val["a"][1], serde_json::json!(7));
    assert_eq!(val["a"][2], serde_json::json!(false));
    assert!(val["a"][3].is_null());
    assert_eq!(val["n"], serde_json::json!(3.5));
}

#[test]
fn requested_memory_walltime_and_peak_rss_cover_all_resolution_fallbacks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("99221");
    write_tracked_job(tmp.path(), &run);
    let mut record =
        load_submission_record_from_archive_root(tmp.path(), Some("99221")).expect("record");

    let loaded_for_snap =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("99221"), "bundle", false)
            .unwrap();
    let mut snap = loaded_for_snap.stats_output.inner;
    snap.steps.clear();
    snap.accounting = None;
    snap.host_facts = None;
    snap.metrics_dir = None;

    let derive_snapshot = |rec: &SubmissionRecord,
                           snap: &StatsSnapshot,
                           boundary: Option<&Path>,
                           window: Option<(u64, u64)>,
                           scan_slurm_jsonl: bool| {
        let mut s = snap.clone();
        s.record = Some(rec.clone());
        derive_requested_vs_used(
            &s,
            &RequestedVsUsedOptions {
                gpu_covers_allocation: true,
                cpu_only_job: false,
                expected_nodes: Some(1),
                archive_boundary: boundary,
                window,
                scan_slurm_jsonl,
                preloaded_slurm_peak: None,
            },
        )
    };

    // 1. requested_walltime_seconds: seconds > 0, seconds == 0 -> original, config_snapshot fallback.
    record.requested_walltime = Some(crate::job::RequestedWalltime {
        original: "00:20:00".to_string(),
        seconds: 1200,
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_walltime_seconds,
        Some(1200)
    );

    record.requested_walltime = Some(crate::job::RequestedWalltime {
        original: "01:30:00".to_string(),
        seconds: 0,
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_walltime_seconds,
        Some(5400)
    );

    record.requested_walltime = Some(crate::job::RequestedWalltime {
        original: "not-a-time".to_string(),
        seconds: 0,
    });
    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  time: \"02:00:00\"\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_walltime_seconds,
        Some(7200)
    );

    // 2. requested_memory_mib: mem_per_gpu * total_gpus (gpus, gpus_per_node, host_facts.gpus),
    // accounting req_tres_map / alloc_tres_map, and step alloc_tres_map.
    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  mem_per_gpu: \"16G\"\n  gpus: 4\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(65_536)
    );

    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  nodes: 2\n  mem_per_gpu: \"8G\"\n  gpus_per_node: 2\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(32_768)
    );

    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  mem_per_gpu: \"4G\"\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
            .to_string(),
    );
    snap.host_facts = Some(
        serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "node_count": 2,
            "gpus": [{"index": 0}, {"index": 1}]
        }))
        .unwrap(),
    );
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(16_384)
    );

    // Fallback to accounting req_tres_map, then alloc_tres_map, then steps alloc_tres_map.
    record.config_snapshot_yaml = None;
    let mk_acc_row =
        |job_id_raw: &str, req: BTreeMap<String, String>, alloc: BTreeMap<String, String>| {
            crate::job::AccountingRow {
                job_id_raw: job_id_raw.to_string(),
                job_name: "app".to_string(),
                state: "COMPLETED".to_string(),
                exit_code: "0:0".to_string(),
                elapsed_raw_seconds: Some(60),
                alloc_cpus: Some(4),
                cpu_time_raw_seconds: Some(240),
                total_cpu_seconds: Some(240),
                alloc_tres: String::new(),
                req_tres: String::new(),
                alloc_tres_map: alloc,
                req_tres_map: req,
                max_rss_bytes: None,
                tres_usage_in_tot: String::new(),
                tres_usage_in_tot_map: BTreeMap::new(),
                nnodes: Some(1),
                account: None,
                qos: None,
                partition: None,
                start: None,
                end: None,
            }
        };
    snap.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: None,
        rows: vec![
            mk_acc_row(
                "99221",
                BTreeMap::from([("mem".to_string(), "10G".to_string())]),
                BTreeMap::from([("memory".to_string(), "8G".to_string())]),
            ),
            mk_acc_row(
                "99221.0",
                BTreeMap::from([("mem".to_string(), "12G".to_string())]),
                BTreeMap::from([("mem".to_string(), "6G".to_string())]),
            ),
        ],
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(12_288)
    );

    snap.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: None,
        rows: vec![mk_acc_row(
            "99221",
            BTreeMap::new(),
            BTreeMap::from([("memory".to_string(), "6G".to_string())]),
        )],
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(6_144)
    );

    snap.accounting = None;
    snap.steps = vec![crate::job::StepStats {
        step_id: "99221.0".to_string(),
        ntasks: "4".to_string(),
        ave_cpu: String::new(),
        ave_rss: "256M".to_string(),
        max_rss: "512M".to_string(),
        alloc_tres: String::new(),
        tres_usage_in_ave: String::new(),
        alloc_tres_map: BTreeMap::from([("mem".to_string(), "3G".to_string())]),
        usage_tres_in_ave_map: BTreeMap::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
    }];
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).requested_memory_mib,
        Some(3_072)
    );

    // 3. Canonical bounded slurm.jsonl peak-RSS scanner + snapshot fallbacks.
    assert_eq!(
        crate::job::scan_slurm_jsonl_peak_rss_bounded(
            &tmp.path().join("missing.jsonl"),
            None,
            None
        ),
        None
    );
    let slurm_path = tmp.path().join("slurm_rss.jsonl");
    let t1 = "2025-12-07T09:33:20Z"; // FIXTURE_T0
    let t2 = "2025-12-07T09:33:30Z"; // FIXTURE_T0 + 10
    fs::write(
        &slurm_path,
        format!(
            "\nnot-json\n\
             {{\"sampled_at\":\"{t1}\",\"step_id\":\"0\",\"max_rss\":\"100M\",\"ave_rss\":\"80M\",\"ntasks\":\"2\"}}\n\
             {{\"sampled_at\":\"{t1}\",\"step_id\":\"1\",\"max_rss\":\"200M\"}}\n\
             {{\"sampled_at\":\"{t2}\",\"step_id\":\"0\",\"max_rss\":\"500M\"}}\n\
             {{\"sampled_at\":\"\",\"step_id\":\"\",\"max_rss\":\"50M\"}}\n"
        ),
    )
    .unwrap();
    // t1 concurrent sum: max(100M, 80M*2=160M) + 200M = 360 MiB; t2: 500 MiB -> overall peak = 500 MiB.
    assert_eq!(
        crate::job::scan_slurm_jsonl_peak_rss_bounded(&slurm_path, None, None)
            .map(|peak| peak.bytes),
        Some(500 * 1024 * 1024)
    );
    // Window restricting to t1 excludes t2 and blank-timestamp row -> 360 MiB.
    assert_eq!(
        crate::job::scan_slurm_jsonl_peak_rss_bounded(
            &slurm_path,
            None,
            Some((FIXTURE_T0, FIXTURE_T0 + 5))
        )
        .map(|peak| peak.bytes),
        Some(360 * 1024 * 1024)
    );

    // Snapshot-only mode takes max(accounting, steps), and ignores accounting under a window.
    snap.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: Some(crate::job::AccountingSummary {
            allocated_cpu_hours: None,
            total_cpu_hours: None,
            allocated_gpu_hours: None,
            allocated_memory_byte_seconds: None,
            max_rss_bytes: Some(2 * 1024 * 1024 * 1024u64),
            memory_basis: "max_rss".to_string(),
        }),
        rows: Vec::new(),
    });
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, false).peak_rss_mib,
        Some(2048)
    );
    assert_eq!(
        derive_snapshot(
            &record,
            &snap,
            None,
            Some((FIXTURE_T0, FIXTURE_T0 + 10)),
            false
        )
        .peak_rss_mib,
        Some(1024)
    );

    // Bounded disk scan combines slurm.jsonl and accounting via max.
    let metrics_dir = metrics_dir_for_record(&record);
    fs::create_dir_all(&metrics_dir).unwrap();
    fs::copy(
        &slurm_path,
        tracked_paths::MetricsFile::Slurm.path_in(&metrics_dir),
    )
    .unwrap();
    snap.metrics_dir = Some(metrics_dir);
    let canon = fs::canonicalize(tmp.path()).unwrap();
    assert_eq!(
        derive_snapshot(&record, &snap, None, None, true).peak_rss_mib,
        Some(2048)
    );
    assert_eq!(
        derive_snapshot(
            &record,
            &snap,
            Some(&canon),
            Some((FIXTURE_T0, FIXTURE_T0 + 5)),
            true
        )
        .peak_rss_mib,
        Some(360)
    );
}

#[cfg(unix)]
#[test]
fn live_and_archive_reports_reject_symlinked_slurm_jsonl_for_peak_rss() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let outside = tempfile::tempdir().expect("outside tempdir");
    let run = FixtureRun::new("99225");
    write_tracked_job(tmp.path(), &run);

    let external_slurm = outside.path().join("external-slurm.jsonl");
    let slurm_rows = concat!(
        r#"{"sampled_at":"2025-12-07T09:33:25Z","step_id":"99225.0","ntasks":"1","ave_rss":"10G","max_rss":"10G"}"#,
        "\n",
        r#"{"sampled_at":"2025-12-07T09:33:25Z","step_id":"99225.1","ntasks":"1","ave_rss":"6G","max_rss":"6G"}"#,
        "\n"
    );
    fs::write(&external_slurm, slurm_rows).expect("write external slurm.jsonl");

    let metrics_dir = tmp.path().join(".hpc-compose/99225/metrics");
    let slurm_link = tracked_paths::MetricsFile::Slurm.path_in(&metrics_dir);
    std::os::unix::fs::symlink(&external_slurm, &slurm_link).expect("symlink slurm.jsonl");

    let record =
        load_submission_record_from_archive_root(tmp.path(), Some("99225")).expect("record");

    // Case 1: Live report without `slurm` listed in `meta.json` must reject symlinked `slurm.jsonl`.
    let live_no_meta = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("live model without slurm meta");
    assert_eq!(live_no_meta.peak_rss_mib, None);
    assert!(live_no_meta.stats_output.inner.steps.is_empty());

    // Case 2: Live report WITH `slurm` enabled in `meta.json` must still reject symlinked `slurm.jsonl`.
    let meta_path = metrics_dir.join("meta.json");
    let mut meta_json: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&meta_path).unwrap()).unwrap();
    meta_json["collectors"]
        .as_array_mut()
        .unwrap()
        .push(serde_json::json!({"name": "slurm", "enabled": true, "available": true}));
    fs::write(&meta_path, meta_json.to_string()).unwrap();

    let live_with_meta =
        load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
            .expect("live model with slurm meta");
    assert_eq!(live_with_meta.peak_rss_mib, None);
    assert!(live_with_meta.stats_output.inner.steps.is_empty());

    // Case 3: Archive report must also reject an intra-archive symlinked `slurm.jsonl`.
    let intra_target = metrics_dir.join("slurm-real.jsonl");
    fs::write(&intra_target, slurm_rows).unwrap();
    fs::remove_file(&slurm_link).unwrap();
    std::os::unix::fs::symlink(&intra_target, &slurm_link).unwrap();

    let archive_symlinked =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("99225"), "bundle", false)
            .expect("archive model with intra-archive symlink");
    assert_eq!(archive_symlinked.peak_rss_mib, None);
    assert!(archive_symlinked.stats_output.inner.steps.is_empty());

    // Case 4: Replacing the symlink with a regular file restores peak RSS detection.
    fs::remove_file(&slurm_link).unwrap();
    fs::write(&slurm_link, slurm_rows).unwrap();
    let live_regular = load_single_run_model_live_in_window(&record, &BTreeSet::new(), false, None)
        .expect("live model with regular slurm.jsonl");
    assert_eq!(live_regular.peak_rss_mib, Some(16 * 1_024));
}

#[test]
fn verdict_sentence_prebucket_metrics_enabled_image_ref_digests_hosts_and_integrator_context() {
    // 1. build_verdict_sentence: coarse sampling, partial coverage + failure, states, unsampled.
    let snap_tmp = tempfile::tempdir().unwrap();
    let snap_run = FixtureRun::new("99222");
    write_tracked_job(snap_tmp.path(), &snap_run);
    let mut base_snap = load_single_run_model_from_archive_with_options(
        snap_tmp.path(),
        Some("99222"),
        "bundle",
        false,
    )
    .unwrap()
    .stats_output
    .inner;
    base_snap.scheduler.state = "COMPLETED".to_string();
    base_snap.scheduler.terminal = true;
    base_snap.scheduler.failed = false;
    if let Some(sum) = base_snap.summary.as_mut() {
        sum.gpu_util_pct = Some(crate::job::UtilizationSummary {
            mean: Some(75.0),
            p95: Some(92.0),
            min: Some(60.0),
            max: Some(95.0),
            sample_count: 3,
        });
        sum.gpu_energy_wh = Some(42.5);
        sum.uncovered_seconds = 12.0;
    }
    let coarse = SamplingAdequacy {
        tier: SamplingAdequacyTier::Coarse,
        interval_seconds: 60,
        sample_count: 3,
        wall_seconds: Some(180),
        interval_to_wall_ratio: Some(0.33),
        too_few_samples: true,
        rapid_burst_aliasing: false,
        rapid_swing_reversals: 0,
        reversal_rate: 0.0,
        warning: Some("coarse".to_string()),
        totals_quality_label: "complete (no gaps)",
    };
    let sampling_95 = SamplingSummary {
        nominal_dt_s: 60,
        median_dt_s: 60.0,
        max_dt_s: 60.0,
        sample_count: 3,
        nyquist_period_s: 120.0,
        telemetry_uptime_pct: Some(95.0),
        largest_gap_s: 10.0,
        observed_nodes: 1,
    };
    let complete_tail_coarse = build_verdict_sentence(
        &base_snap,
        VerdictScope {
            wall_seconds: Some(180.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: Some(&coarse),
        },
        &sampling_95,
        &[],
        AllocationEvidence::Complete,
    );
    assert!(complete_tail_coarse.contains("last 12s after sampler stopped"));
    assert!(complete_tail_coarse.contains("coarse sampling (every 60s, 3 samples)"));

    let mut fail_snap = base_snap.clone();
    fail_snap.scheduler.state = "TIMEOUT".to_string();
    fail_snap.scheduler.failed = true;
    let failed_lane = ReportServiceLane {
        service: "trainer".to_string(),
        status: ServiceLaneStatus::Failed,
        start_rel_s: 0.0,
        ready_rel_s: None,
        end_rel_s: 30.0,
        exit_code: Some(137),
        restart_count: 0,
        readiness_probe: None,
    };
    let partial_fail = build_verdict_sentence(
        &fail_snap,
        VerdictScope {
            wall_seconds: Some(180.0),
            window: None,
            lanes: &[failed_lane],
            metrics_enabled: true,
            sampling_adequacy: None,
        },
        &sampling_95,
        &[],
        AllocationEvidence::PartialNodeScope,
    );
    assert!(partial_fail.starts_with("Timed out after 3m"));
    assert!(partial_fail.contains("trainer failed (exit 137)"));
    assert!(partial_fail.contains("observed GPUs averaged 75%"));
    assert!(partial_fail.contains("partial node coverage, 12s unobserved"));

    let mut running_snap = base_snap.clone();
    running_snap.scheduler.state = "RUNNING".to_string();
    running_snap.scheduler.terminal = false;
    running_snap.summary.as_mut().unwrap().gpu_util_pct = None;
    running_snap.summary.as_mut().unwrap().gpu_energy_wh = None;
    running_snap.summary.as_mut().unwrap().cpu_util_pct = Some(crate::job::UtilizationSummary {
        mean: Some(44.0),
        p95: Some(50.0),
        min: Some(40.0),
        max: Some(50.0),
        sample_count: 3,
    });
    let running_no_uptime = build_verdict_sentence(
        &running_snap,
        VerdictScope {
            wall_seconds: Some(60.0),
            window: None,
            lanes: &[],
            metrics_enabled: true,
            sampling_adequacy: Some(&coarse),
        },
        &SamplingSummary {
            nominal_dt_s: 60,
            median_dt_s: 60.0,
            max_dt_s: 60.0,
            sample_count: 3,
            nyquist_period_s: 120.0,
            telemetry_uptime_pct: None,
            largest_gap_s: 0.0,
            observed_nodes: 1,
        },
        &[],
        AllocationEvidence::LowerBound,
    );
    assert!(running_no_uptime.starts_with("Running for 1m"));
    assert!(running_no_uptime.contains("CPU averaged 44%"));
    assert!(running_no_uptime.contains("coarse sampling"));

    // 2. prebucket_report_ticks with GPU outage (`observed_fraction == 0.0`) & partial node coverage.
    let mut ticks = Vec::new();
    for i in 0..30u64 {
        let in_outage = (10..15).contains(&i);
        ticks.push(AlignedTick {
            ts_unix: 1000 + i * 5,
            bucket: None,
            rel_s: (i * 5) as f64,
            gpu_util_mean_pct: (!in_outage).then_some(50.0 + i as f64),
            gpu_util_min_pct: (!in_outage).then_some(40.0),
            gpu_util_max_pct: (!in_outage).then_some(80.0),
            vram_used_mib: (!in_outage).then_some(4096.0),
            gpu_power_total_w: (!in_outage).then_some(200.0),
            cpu_util_mean_pct: Some(25.0),
        });
    }
    let cov_windows = vec![
        CoverageWindow {
            collector: "gpu".to_string(),
            start_unix: 1000,
            end_unix: 1050,
            start_rel_s: 0.0,
            end_rel_s: 50.0,
            observed_fraction: 1.0,
            scope: "allocation".to_string(),
            degraded: false,
            reason: None,
        },
        CoverageWindow {
            collector: "gpu".to_string(),
            start_unix: 1050,
            end_unix: 1075,
            start_rel_s: 50.0,
            end_rel_s: 75.0,
            observed_fraction: 0.0,
            scope: "allocation".to_string(),
            degraded: true,
            reason: Some("stall".to_string()),
        },
        CoverageWindow {
            collector: "gpu".to_string(),
            start_unix: 1075,
            end_unix: 1150,
            start_rel_s: 75.0,
            end_rel_s: 150.0,
            observed_fraction: 0.5,
            scope: "allocation".to_string(),
            degraded: true,
            reason: None,
        },
    ];
    let bucketed = prebucket_report_ticks(ticks, &cov_windows, 8);
    assert!(bucketed.iter().any(|t| t.gpu_util_mean_pct.is_none()));
    assert!(bucketed.iter().any(|t| {
        t.bucket.as_ref().is_some_and(|b| b.partial_coverage)
            && t.vram_used_mib.is_none()
            && t.gpu_power_total_w.is_none()
    }));

    // 3. snapshot_metrics_enabled: bool vs table vs sampler present.
    let mut m_snap = base_snap.clone();
    m_snap.sampler = None;
    m_snap.record = None;
    assert!(!snapshot_metrics_enabled(&m_snap));
    let tmp = tempfile::tempdir().unwrap();
    let run = FixtureRun::new("99223");
    write_tracked_job(tmp.path(), &run);
    let mut rec = load_submission_record_from_archive_root(tmp.path(), Some("99223")).unwrap();
    for (yaml_metrics, expected) in [
        ("true", true),
        ("false", false),
        ("\n    enabled: true", true),
        ("\n    enabled: false", false),
        ("\n    interval_seconds: 5", true),
    ] {
        rec.config_snapshot_yaml = Some(format!(
            "version: \"2\"\nslurm:\n  metrics: {yaml_metrics}\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n"
        ));
        m_snap.record = Some(rec.clone());
        assert_eq!(
            snapshot_metrics_enabled(&m_snap),
            expected,
            "metrics={yaml_metrics}"
        );
    }

    // 4. Shared is_public_image_ref edge cases (bad hex/len, schemes, extensions, paths).
    let good_hex = "0123456789abcdef".repeat(4);
    assert!(crate::redaction::is_public_image_ref(
        "nvcr.io/nvidia/pytorch:24.01"
    ));
    assert!(crate::redaction::is_public_image_ref(&format!(
        "docker://alpine@sha256:{good_hex}"
    )));
    assert!(!crate::redaction::is_public_image_ref(&format!(
        "alpine@sha256:{}z",
        &good_hex[..63]
    )));
    assert!(!crate::redaction::is_public_image_ref(&format!(
        "alpine@sha256:{}",
        &good_hex[..63]
    )));
    assert!(!crate::redaction::is_public_image_ref(
        "oras://registry/img:v1"
    ));
    assert!(!crate::redaction::is_public_image_ref(
        "docker://foo/bar/../baz"
    ));
    assert!(!crate::redaction::is_public_image_ref("docker:///abs/path"));
    assert!(!crate::redaction::is_public_image_ref(
        "/opt/images/train.sqsh"
    ));
    assert!(!crate::redaction::is_public_image_ref(
        "registry.io/img.sif"
    ));
    assert!(!crate::redaction::is_public_image_ref(
        "alpine image:latest"
    ));

    // 5. compute_live_job_digests: hashes tracked files, skips oversized logs and symlinks.
    let archived_sbatch = tmp.path().join(".hpc-compose/jobs/99223.sbatch");
    fs::write(&archived_sbatch, "#!/bin/bash\necho ok\n").unwrap();
    rec.archived_script_path = Some(archived_sbatch);
    let svc_log = tmp.path().join("app.log");
    fs::write(&svc_log, "hello log\n").unwrap();
    rec.service_logs.insert("app".to_string(), svc_log);
    let big_log = tmp.path().join("huge.log");
    {
        let f = fs::File::create(&big_log).unwrap();
        f.set_len(MAX_LIVE_LOG_DIGEST_BYTES + 1).unwrap();
    }
    rec.service_logs.insert("huge".to_string(), big_log.clone());
    let canon = fs::canonicalize(tmp.path()).unwrap();
    let (digest1, map1) = compute_live_job_digests(&rec, &canon);
    let (digest2, _) = compute_live_job_digests(&rec, &canon);
    assert_eq!(digest1, digest2);
    assert_eq!(digest1.len(), 64);
    assert!(
        !map1
            .keys()
            .any(|p| p.file_name().and_then(|n| n.to_str()) == Some("huge.log")),
        "oversized logs must be excluded from live digest map"
    );

    // 6. collect_raw_hosts_and_uuids_from_samples & populate_integrator_context.
    let mut samples = RecordedTelemetry::default();
    samples.gpu_rows = vec![
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:20Z",
            "node": "  gpu-n1  ",
            "uuid": "MIG-child-1",
            "parent_uuid": "GPU-parent-1",
            "utilization_gpu": "55"
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "sampled_at": "2025-12-07T09:33:25Z",
            "node": "   ",
            "uuid": "",
            "parent_uuid": "  "
        }))
        .unwrap(),
    ];
    samples.cpu_rows = vec![
        serde_json::from_value(serde_json::json!({
            "node": "cpu-n2",
            "sampled_at": "2025-12-07T09:33:25Z",
            "cpu_util_pct": 30.0
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "node": "cpu-n2",
            "sampled_at": "2025-12-07T09:33:20Z",
            "cpu_util_pct": 20.0
        }))
        .unwrap(),
    ];
    let (hosts, uuids) = collect_raw_hosts_and_uuids_from_samples(&samples);
    assert_eq!(
        hosts,
        BTreeSet::from(["gpu-n1".to_string(), "cpu-n2".to_string()])
    );
    assert_eq!(
        uuids,
        BTreeSet::from(["MIG-child-1".to_string(), "GPU-parent-1".to_string()])
    );

    let mut integ = IntegratorInput::default();
    populate_integrator_context(
        &mut integ,
        &samples,
        Some((FIXTURE_T0 + 2, FIXTURE_T0 + 30)),
        FIXTURE_T0,
    );
    assert_eq!(integ.execution_span_rel_s, Some([2, 30]));
    assert_eq!(integ.cpu_sample_rel_s, Some(vec![0, 5]));
    assert_eq!(integ.legacy_coverage_fraction, None);
}
