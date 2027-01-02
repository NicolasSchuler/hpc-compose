use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use super::{
    commit_prepared_image, kv_value, normalized_lines, runtime_service, safe_cache_dir,
    sample_service_status, sample_step, strip_ansi, submission_record, write_valid_compose,
};
use crate::cache::observation::{rebuild_reason as cache_rebuild_reason, reuse_expectation};
use crate::cache::{CacheEntryKind, CacheEntryManifest};
use crate::cli::StatsOutputFormat;
use crate::diagnostics::Report;
use crate::job::{
    ArtifactExportReport, ArtifactManifest, BatchLogStatus, CleanupJobReport, CleanupReport,
    CollectorCoverage, CollectorCoverageScope, CollectorCoverageSummary, CollectorStatus,
    GpuDeviceSample, GpuProcessSample, GpuSnapshot, JobInventoryEntry, JobInventoryScan,
    QueueDiagnostics, SamplerSnapshot, SchedulerSource, SchedulerStatus, ServiceAssertionStatus,
    ServiceLogStatus, StatsSnapshot, StatusSnapshot, StatusVerificationCheck,
    StatusVerificationReport, SubmissionKind,
};
use crate::output::cache::{
    CacheArtifactInspect, CacheInspectReport, CacheInspectService, print_cache_inspect,
    print_prune_result, source_image_display,
};
use crate::output::common::{OUTPUT_SCHEMA_VERSION, resolve_stats_output_format};
use crate::output::hints::DiagnosisContext;
use crate::output::inspect::{
    PlanInspection, execution_form_label, format_dependencies, print_plan_inspect,
    print_plan_inspect_verbose_with_profile, print_report, readiness_description,
    write_plan_inspect_verbose,
};
use crate::output::jobs::{
    InventoryView, print_cleanup_report, print_job_inventory_scan, write_cleanup_report,
    write_job_inventory_scan,
};
use crate::output::layout::format_age_seconds;
use crate::output::stats::{
    print_stats_snapshot, write_stats_snapshot, write_stats_snapshot_csv,
    write_stats_snapshot_jsonl,
};
use crate::output::status::{
    print_artifact_export_report, print_status_snapshot, write_artifact_export_report,
    write_status_snapshot,
};
use crate::output::submit::{SubmitResult, print_prepare_summary, print_submit_result};
use crate::planner::{ExecutionSpec, ImageSource, PreparedImageSpec};
use crate::prepare::{ArtifactAction, PrepareSummary};
use crate::runtime_plan::{RuntimePlan, base_image_path_for_backend};
use crate::spec::{
    DependencyCondition, ReadinessSpec, RuntimeBackend, ServiceDependency, SlurmConfig,
};
use crate::term::StyleContext;

#[test]
fn print_helpers_cover_manifest_and_summary_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_image = tmpdir.path().join("prepared.sqsh");
    std::fs::write(&runtime_image, "x").expect("runtime");
    let local_sqsh = tmpdir.path().join("local.sqsh");
    std::fs::write(&local_sqsh, "x").expect("local");
    let manifest = CacheEntryManifest {
        kind: CacheEntryKind::Prepared,
        artifact_path: runtime_image.display().to_string(),
        service_names: vec!["svc/name".into()],
        cache_key: "key".into(),
        source_image: "docker://redis:7".into(),
        registry: Some("registry-1.docker.io".into()),
        prepare_commands: Vec::new(),
        prepare_env: Vec::new(),
        prepare_root: Some(true),
        prepare_mounts: Vec::new(),
        force_rebuild_due_to_mounts: false,
        created_at: 1,
        last_used_at: 1,
        tool_version: "0.1.0".into(),
        uri: None,
        revision: None,
        content_digest: None,
        registry_digest: None,
        base_content_digest: None,
        prepare_recipe_sha256: None,
        verification: None,
    };
    let service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        runtime_image.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };
    let local_plan = RuntimePlan {
        name: "local-demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![runtime_service(
            ImageSource::LocalSqsh(local_sqsh.clone()),
            local_sqsh,
            None,
        )],
    };
    let base_path = base_image_path_for_backend(&plan.cache_dir, &service, plan.runtime.backend);
    let report = CacheInspectReport {
        schema_version: OUTPUT_SCHEMA_VERSION,
        cache_dir: plan.cache_dir.clone(),
        services: vec![CacheInspectService {
            service_name: service.name.clone(),
            source_image: "docker://redis:7".into(),
            base_registry: Some("registry-1.docker.io".into()),
            base_artifact: Some(CacheArtifactInspect {
                path: base_path.clone(),
                artifact_present: false,
                artifact_size_bytes: None,
                manifest_path: crate::cache::manifest_path_for(&base_path),
                manifest: None,
            }),
            runtime_artifact: CacheArtifactInspect {
                path: runtime_image.clone(),
                artifact_present: true,
                artifact_size_bytes: Some(1),
                manifest_path: crate::cache::manifest_path_for(&runtime_image),
                manifest: Some(manifest),
            },
            current_reuse_expectation: "rebuild on prepare".into(),
            note: Some(
                "this service rebuilds on prepare because prepare.mounts are present".into(),
            ),
        }],
    };
    let empty_report = CacheInspectReport {
        schema_version: OUTPUT_SCHEMA_VERSION,
        cache_dir: plan.cache_dir.clone(),
        services: Vec::new(),
    };

    print_report("Preflight", &Report::default(), false);
    print_report(
        "Preflight",
        &Report {
            items: vec![crate::diagnostics::Item {
                level: crate::diagnostics::Level::Warn,
                contextual: false,
                kind: None,
                message: "warn".into(),
                remediation: None,
            }],
            ..Report::default()
        },
        false,
    );
    print_prepare_summary(&PrepareSummary {
        services: vec![crate::prepare::ServicePrepareResult {
            service_name: service.name.clone(),
            base_image: Some(crate::prepare::ArtifactStatus {
                path: tmpdir.path().join("base.sqsh"),
                action: ArtifactAction::Built,
                note: None,
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            }),
            runtime_image: crate::prepare::ArtifactStatus {
                path: runtime_image.clone(),
                action: ArtifactAction::Reused,
                note: Some("cached".into()),
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
                verification: None,
            },
        }],
    });
    print_plan_inspect(&PlanInspection::new(&plan, &BTreeSet::new())).expect("print plan inspect");
    print_plan_inspect(&PlanInspection::new(&local_plan, &BTreeSet::new()))
        .expect("print local plan inspect");
    print_cache_inspect(&report).expect("inspect");
    print_cache_inspect(&empty_report).expect("inspect filtered");
    print_prune_result(tmpdir.path(), &[]);
    print_prune_result(tmpdir.path(), std::slice::from_ref(&runtime_image));
    print_submit_result(
        &SubmitResult {
            plan: &plan,
            script_path: Path::new("/tmp/job.sbatch"),
            record: None,
            tracked_metadata_path: None,
            verb: "submitted",
            command_context: "",
        },
        false,
    )
    .expect("untracked submit result");
    assert_eq!(source_image_display(&service.source), "docker://redis:7");
    assert_eq!(
        source_image_display(&ImageSource::LocalSqsh(PathBuf::from("/tmp/local.sqsh"))),
        "/tmp/local.sqsh"
    );
}

#[test]
fn writer_helpers_cover_status_stats_artifacts_and_verbose_inspect() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_image = tmpdir.path().join("prepared.sqsh");
    fs::write(&runtime_image, "x").expect("runtime");
    let mut service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        runtime_image,
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    service.environment = vec![("TOKEN".into(), "secret".into())];
    service.volumes = vec!["./app:/workspace".into()];
    service.working_dir = Some("/workspace".into());
    service.readiness = Some(ReadinessSpec::Http {
        url: "http://127.0.0.1:8000/health".into(),
        status_code: 200,
        timeout: Some(crate::spec::SpecDuration(30)),
    });
    service.depends_on = vec![ServiceDependency {
        name: "db".into(),
        condition: DependencyCondition::ServiceHealthy,
        implicit: false,
    }];

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![service.clone()],
    };
    let record = submission_record(tmpdir.path(), &plan, "12345");
    let mut status = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "COMPLETED".into(),
            source: SchedulerSource::Sacct,
            terminal: true,
            failed: false,
            detail: Some("finished".into()),
        },
        queue_diagnostics: Some(QueueDiagnostics {
            pending_reason: None,
            eligible_time: Some("2026-04-06T10:00:00".into()),
            start_time: Some("2026-04-06T10:05:00".into()),
        }),
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: true,
            updated_at: Some(1),
            updated_age_seconds: Some(70),
        },
        services: vec![ServiceLogStatus {
            failure_policy_mode: Some("restart_on_failure".into()),
            restart_count: Some(1),
            max_restarts: Some(3),
            window_seconds: Some(60),
            max_restarts_in_window: Some(3),
            restart_failures_in_window: Some(1),
            last_exit_code: Some(0),
            assertions: Some(ServiceAssertionStatus {
                configured: true,
                status: Some("failed".into()),
                expected_exit_code: Some(0),
                artifacts_contain: Some("/hpc-compose/job/model/*.pt".into()),
                max_duration_seconds: Some(7200),
                duration_seconds: Some(7210),
                failures: vec!["expected max_duration_seconds <= 7200, got 7210".into()],
            }),
            placement_mode: Some("distributed".into()),
            nodes: Some(2),
            ntasks: Some(4),
            ntasks_per_node: Some(2),
            nodelist: Some("node01 node02".into()),
            step_name: Some("hpc-compose:svc_name".into()),
            launcher_pid: Some(4242),
            healthy: Some(true),
            completed_successfully: Some(false),
            readiness_configured: Some(true),
            status: Some("ready".into()),
            ..sample_service_status(tmpdir.path().join(".hpc-compose/12345/logs/svc.log"))
        }],
        telemetry_coverage: vec![CollectorCoverageSummary {
            collector: "gpu".into(),
            coverage: CollectorCoverage {
                scope: CollectorCoverageScope::BatchNode,
                expected_nodes: 4,
                observed_nodes: 1,
                degraded: true,
                currently_degraded: None,
                degraded_ticks: Some(1),
                reason: Some("fanout failed".into()),
            },
        }],
        watchdog: None,
        attempt: Some(1),
        is_resume: Some(true),
        resume_dir: Some(PathBuf::from("/shared/runs/demo")),
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut status_out = Vec::new();
    write_status_snapshot(&mut status_out, &StyleContext::plain(), &status, None).expect("status");
    let status_text = String::from_utf8(status_out).expect("utf8");
    let status_plain = strip_ansi(&status_text);
    assert_eq!(status_plain, status_text, "plain style must not emit ANSI");
    assert!(
        status_plain.starts_with("Job 12345  + COMPLETED  (sacct)  attempt 1\n"),
        "{status_plain}"
    );
    assert!(status_plain.contains("\nScheduler:\n"));
    assert_eq!(kv_value(&status_plain, "note").as_deref(), Some("finished"));
    assert_eq!(
        kv_value(&status_plain, "eligible time").as_deref(),
        Some("2026-04-06T10:00:00")
    );
    assert_eq!(
        kv_value(&status_plain, "start time").as_deref(),
        Some("2026-04-06T10:05:00")
    );
    let warning = "! TELEMETRY DEGRADED: GPU covers batch node only (1/4)";
    assert!(status_plain.contains(warning));
    assert!(status_plain.find(warning) < status_plain.find("\nServices:\n"));
    // Finished jobs keep the borderless services table.
    let status_lines = normalized_lines(&status_plain);
    assert!(
        status_lines
            .iter()
            .any(|line| line == "SERVICE STATUS READY EXIT RESTARTS DURATION"),
        "{status_plain}"
    );
    assert!(
        status_lines
            .iter()
            .any(|line| line == "svc/name ready passed 0 1/3 -"),
        "{status_plain}"
    );
    assert_eq!(
        kv_value(&status_plain, "failure policy").as_deref(),
        Some("restart_on_failure, 1/3 failures in 60s window")
    );
    assert_eq!(
        kv_value(&status_plain, "assertions").as_deref(),
        Some(
            "failed  exit_code=0 artifacts_contain=/hpc-compose/job/model/*.pt duration=7210/7200s"
        )
    );
    assert!(
        status_lines
            .iter()
            .any(|line| line == "x expected max_duration_seconds <= 7200, got 7210"),
        "{status_plain}"
    );
    assert_eq!(
        kv_value(&status_plain, "placement").as_deref(),
        Some("distributed nodes=2 ntasks=4 ntasks_per_node=2 nodelist=node01 node02")
    );
    assert!(status_plain.contains("\nRuntime:\n"));
    assert!(status_plain.find("\nServices:\n") < status_plain.find("\nRuntime:\n"));
    assert_eq!(kv_value(&status_plain, "resumed").as_deref(), Some("yes"));
    assert_eq!(
        kv_value(&status_plain, "resume dir").as_deref(),
        Some("/shared/runs/demo")
    );
    assert!(status_plain.contains("\nLogs:\n"));
    assert!(
        status_lines
            .iter()
            .any(|line| line.starts_with("svc/name ") && line.ends_with("svc.log not found")),
        "{status_plain}"
    );
    assert!(
        status_lines
            .iter()
            .any(|line| line.starts_with("batch ")
                && line.ends_with("slurm-12345.out updated 1m ago")),
        "{status_plain}"
    );

    status.verification = Some(StatusVerificationReport {
        schema_version: 1,
        ok: false,
        errors: 1,
        warnings: 0,
        checks: vec![StatusVerificationCheck {
            id: "scheduler-vs-runtime".to_string(),
            severity: "error".to_string(),
            status: "failed".to_string(),
            summary: "scheduler is terminal but runtime still appears active".to_string(),
            detail: Some("service 'svc/name' status is running".to_string()),
            suggestion: Some("Inspect the latest state.json and service logs".to_string()),
        }],
    });
    let mut verify_out = Vec::new();
    write_status_snapshot(&mut verify_out, &StyleContext::plain(), &status, None)
        .expect("status with verification");
    let verify_plain = strip_ansi(&String::from_utf8(verify_out).expect("utf8"));
    assert!(verify_plain.contains("\nVerification:\n"));
    assert_eq!(
        kv_value(&verify_plain, "state").as_deref(),
        Some("drift detected (errors: 1, warnings: 0)")
    );
    assert!(
        verify_plain
            .contains("[error:failed] scheduler is terminal but runtime still appears active")
    );
    assert!(verify_plain.contains("detail: service 'svc/name' status is running"));
    assert!(verify_plain.contains("next: Inspect the latest state.json and service logs"));
    assert!(verify_plain.find("\nVerification:\n") < verify_plain.find("\nServices:\n"));

    let waiting = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "WAITING_FOR_ACCOUNTING".into(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(
                "job just disappeared from squeue and has not appeared in sacct yet".into(),
            ),
        },
        queue_diagnostics: None,
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: None,
        is_resume: None,
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };
    let mut waiting_out = Vec::new();
    write_status_snapshot(&mut waiting_out, &StyleContext::plain(), &waiting, None)
        .expect("waiting");
    let waiting_text = String::from_utf8(waiting_out).expect("utf8");
    let waiting_plain = strip_ansi(&waiting_text);
    // Pseudo states carry no glyph or color but still lead the verdict line.
    assert!(
        waiting_plain.starts_with("Job 12345  WAITING_FOR_ACCOUNTING  (local-only)\n"),
        "{waiting_plain}"
    );
    assert_eq!(
        kv_value(&waiting_plain, "note").as_deref(),
        Some("job just disappeared from squeue and has not appeared in sacct yet")
    );
    assert!(waiting_plain.contains("\nServices:\n  no service state recorded yet\n"));
    assert!(!waiting_plain.contains("pending reason:"));
    assert!(!waiting_plain.contains("eligible time:"));
    assert!(!waiting_plain.contains("start time:"));

    let stats = StatsSnapshot {
        job_id: "12345".into(),
        record: Some(record.clone()),
        metrics_dir: Some(tmpdir.path().join(".hpc-compose/12345/metrics")),
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: Some("visible".into()),
        },
        available: true,
        reason: Some("ignored once available".into()),
        source: "sampler+sstat".into(),
        notes: vec!["note one".into()],
        sampler: Some(SamplerSnapshot {
            interval_seconds: 5,
            collectors: vec![
                CollectorStatus {
                    name: "gpu".into(),
                    enabled: true,
                    available: true,
                    note: None,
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
                },
                CollectorStatus {
                    name: "slurm".into(),
                    enabled: false,
                    available: false,
                    note: None,
                    last_sampled_at: None,
                    coverage: None,
                },
            ],
            gpu: Some(GpuSnapshot {
                sampled_at: "2026-04-05T10:00:10Z".into(),
                nodes: vec![crate::job::GpuNodeSummary {
                    node: Some("node01".into()),
                    gpu_count: 1,
                    avg_utilization_gpu: Some(87.0),
                    memory_used_mib: Some(4096),
                    memory_total_mib: Some(8192),
                    power_draw_w: Some(220.0),
                    power_limit_w: Some(300.0),
                }],
                gpus: vec![GpuDeviceSample {
                    node: Some("node01".into()),
                    rank: None,
                    local_rank: None,
                    service: None,
                    collector: Some("nvidia-smi".into()),
                    vendor: None,
                    device_kind: None,
                    parent_uuid: None,
                    mig_gi_id: None,
                    mig_ci_id: None,
                    mig_profile: None,
                    index: Some("0".into()),
                    uuid: Some("GPU-0".into()),
                    name: Some("A100".into()),
                    utilization_gpu: Some("87".into()),
                    utilization_memory: Some("73".into()),
                    memory_used_mib: Some("4096".into()),
                    memory_total_mib: Some("8192".into()),
                    temperature_c: Some("55".into()),
                    power_draw_w: Some("220".into()),
                    power_limit_w: Some("300".into()),
                }],
                processes: vec![GpuProcessSample {
                    node: Some("node01".into()),
                    rank: None,
                    local_rank: None,
                    service: None,
                    collector: Some("nvidia-smi".into()),
                    gpu_uuid: Some("GPU-0".into()),
                    pid: Some("4242".into()),
                    process_name: Some("python".into()),
                    used_memory_mib: Some("2048".into()),
                }],
            }),
            slurm: None,
            cpu: None,
        }),
        steps: vec![sample_step()],
        accounting: None,
        first_failure: Some(crate::job::FirstFailure {
            service: "trainer".into(),
            exit_code: 42,
            at_unix: Some(1_774_000_000),
            node: Some("node01".into()),
            rank: None,
        }),
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        attempt: Some(1),
        is_resume: Some(true),
        resume_dir: Some(PathBuf::from("/shared/runs/demo")),
    };
    let mut stats_out = Vec::new();
    write_stats_snapshot(&mut stats_out, &StyleContext::plain(), &stats).expect("stats");
    let stats_text = String::from_utf8(stats_out).expect("utf8");
    let stats_lines = normalized_lines(&stats_text);
    let has_line =
        |predicate: &dyn Fn(&str) -> bool| stats_lines.iter().any(|line| predicate(line));
    assert!(
        stats_text.starts_with("Job 12345  * RUNNING  (squeue)  attempt 1\n"),
        "{stats_text}"
    );
    assert_eq!(
        kv_value(&stats_text, "stats source").as_deref(),
        Some("sampler+sstat")
    );
    assert_eq!(kv_value(&stats_text, "resumed").as_deref(), Some("yes"));
    assert_eq!(
        kv_value(&stats_text, "resume dir").as_deref(),
        Some("/shared/runs/demo")
    );
    assert!(
        has_line(&|line| line.starts_with("gpu available 2026-04-05T10:00:10Z")),
        "{stats_text}"
    );
    assert!(
        !has_line(&|line| line.starts_with("slurm ")),
        "{stats_text}"
    );
    assert!(stats_text.contains(warning));
    assert!(stats_text.find(warning) < stats_text.find("GPU snapshot"));
    assert!(has_line(&|line| line == "GPU snapshot 2026-04-05T10:00:10Z"));
    assert!(
        has_line(&|line| line == "node01 1 87.0% 4096 / 8192 MiB"),
        "{stats_text}"
    );
    assert_eq!(kv_value(&stats_text, "service").as_deref(), Some("trainer"));
    assert!(
        has_line(&|line| line.starts_with("4242 python") && line.ends_with("2048 MiB")),
        "{stats_text}"
    );
    assert!(
        has_line(&|line| line.starts_with("STEP NTASKS AVG CPU/TASK AVE RSS MAX RSS GPUS GPU UTIL")),
        "{stats_text}"
    );
    assert!(
        has_line(&|line| line.starts_with("12345.0 1 3s 128.0 MiB 256.0 MiB 1 87 4096M")),
        "{stats_text}"
    );
    assert!(
        !stats_text.contains("TRES USAGE"),
        "raw TRES usage column must be omitted from human text output:\n{stats_text}"
    );
    assert!(
        stats_text.contains("MEM BANDWIDTH %"),
        "GPU device table should label memory bandwidth clearly:\n{stats_text}"
    );
    // Available stats keep the reason as plain context rather than a warning.
    assert_eq!(
        kv_value(&stats_text, "stats reason").as_deref(),
        Some("ignored once available")
    );

    let mut csv_out = Vec::new();
    write_stats_snapshot_csv(&mut csv_out, &stats).expect("csv");
    let csv_text = String::from_utf8(csv_out).expect("utf8");
    assert!(csv_text.contains("job_id,scheduler_state,scheduler_source,stats_source"));
    assert!(csv_text.contains("\"12345\",\"RUNNING\",\"squeue\",\"sampler+sstat\""));
    assert!(csv_text.contains("\"12345.0\""));

    let mut jsonl_out = Vec::new();
    write_stats_snapshot_jsonl(&mut jsonl_out, &stats).expect("jsonl");
    let jsonl_text = String::from_utf8(jsonl_out).expect("utf8");
    assert!(jsonl_text.contains("\"record_type\":\"summary\""));
    assert!(jsonl_text.contains("\"record_type\":\"collector\""));
    assert!(jsonl_text.contains("\"record_type\":\"gpu_device\""));
    assert!(jsonl_text.contains("\"record_type\":\"gpu_process\""));
    assert!(jsonl_text.contains("\"record_type\":\"step\""));
    assert!(jsonl_text.contains("\"attempt\":1"));
    assert!(jsonl_text.contains("\"is_resume\":true"));
    let collector_row = jsonl_text
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|row| row["record_type"] == "collector" && row["name"] == "gpu")
        .expect("GPU collector JSONL row");
    assert_eq!(collector_row["coverage"]["scope"], "batch_node");
    assert_eq!(collector_row["coverage"]["observed_nodes"], 1);

    let unavailable_stats = StatsSnapshot {
        available: false,
        sampler: None,
        steps: Vec::new(),
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        source: "sstat".into(),
        notes: Vec::new(),
        reason: Some("job is pending".into()),
        metrics_dir: None,
        record: None,
        job_id: "12345".into(),
        scheduler: SchedulerStatus {
            state: "PENDING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        attempt: None,
        is_resume: None,
        resume_dir: None,
    };
    let mut unavailable_out = Vec::new();
    write_stats_snapshot(
        &mut unavailable_out,
        &StyleContext::plain(),
        &unavailable_stats,
    )
    .expect("stats");
    let unavailable_text = String::from_utf8(unavailable_out).expect("utf8");
    assert!(unavailable_text.starts_with("Job 12345  o PENDING  (squeue)\n"));
    assert_eq!(
        kv_value(&unavailable_text, "stats reason").as_deref(),
        Some("job is pending")
    );
    assert!(!unavailable_text.contains("\nSteps:\n"));
    assert!(!unavailable_text.contains("\nTelemetry:\n"));

    let mut unavailable_csv = Vec::new();
    write_stats_snapshot_csv(&mut unavailable_csv, &unavailable_stats).expect("csv");
    assert_eq!(
        String::from_utf8(unavailable_csv).expect("utf8"),
        "job_id,scheduler_state,scheduler_source,stats_source,step_id,ntasks,ave_cpu,ave_rss,max_rss,alloc_tres,tres_usage_in_ave,gpu_count,gpu_util,gpu_mem,alloc_tres_map,usage_tres_in_ave_map\n"
    );

    let report = ArtifactExportReport {
        record: record.clone(),
        manifest_path: tmpdir.path().join("manifest.json"),
        payload_dir: tmpdir.path().join("payload"),
        export_dir: tmpdir.path().join("results"),
        manifest: ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: Some(1),
            is_resume: Some(true),
            resume_dir: Some(PathBuf::from("/shared/runs/demo")),
            declared_source_patterns: vec!["/x/**".into()],
            matched_source_paths: vec!["/x/a".into()],
            copied_relative_paths: vec!["a".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::from([(
                "default".into(),
                crate::job::ArtifactBundleManifest {
                    declared_source_patterns: vec!["/x/**".into()],
                    matched_source_paths: vec!["/x/a".into()],
                    copied_relative_paths: vec!["a".into()],
                    warnings: Vec::new(),
                },
            )]),
            file_digests: BTreeMap::new(),
        },
        selected_bundles: vec!["default".into()],
        bundles: Vec::new(),
        exported_paths: vec![tmpdir.path().join("results/a")],
        tarball_paths: Vec::new(),
        warnings: vec!["missing optional path".into()],
    };
    let mut report_out = Vec::new();
    write_artifact_export_report(&mut report_out, &report).expect("artifacts");
    let report_text = String::from_utf8(report_out).expect("utf8");
    let report_plain = strip_ansi(&report_text);
    assert!(report_plain.contains("collect policy: always"));
    assert!(report_plain.contains("attempt: 1"));
    assert!(report_plain.contains("is resume: yes"));
    assert!(report_plain.contains("resume dir: /shared/runs/demo"));
    assert!(report_plain.contains("warning: missing optional path"));
    assert!(report_plain.contains("exported: "));

    let plan_model = crate::planner::Plan {
        spec_path: tmpdir.path().join("compose.yaml"),
        project_dir: tmpdir.path().to_path_buf(),
        name: "demo".into(),
        cache_dir: tmpdir.path().join("cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: SlurmConfig::default(),
        ordered_services: vec![crate::planner::PlannedService {
            read_only: false,
            name: service.name.clone(),
            image: service.source.clone(),
            execution: service.execution.clone(),
            environment: service.environment.clone(),
            volumes: service.volumes.clone(),
            working_dir: service.working_dir.clone(),
            wrap: None,
            depends_on: service.depends_on.clone(),
            readiness: service.readiness.clone(),
            assertions: service.assertions.clone(),
            failure_policy: service.failure_policy.clone(),
            placement: service.placement.clone(),
            slurm: service.slurm.clone(),
            prepare: service.prepare.clone(),
        }],
    };
    let mut inspect_out = Vec::new();
    write_plan_inspect_verbose(
        &mut inspect_out,
        &StyleContext::plain(),
        &plan_model,
        &PlanInspection::new(&plan, &BTreeSet::new()),
        None,
    )
    .expect("inspect");
    let inspect_text = String::from_utf8(inspect_out).expect("utf8");
    assert!(inspect_text.starts_with("Plan: demo\n"), "{inspect_text}");
    assert!(inspect_text.contains("\nServices:\n"));
    assert!(
        inspect_text.contains("\nService svc/name\n"),
        "{inspect_text}"
    );
    for (key, value) in [
        ("execution form", "shell"),
        ("depends_on", "db(service_healthy)"),
        (
            "readiness",
            "http http://127.0.0.1:8000/health (status 200 timeout 30s)",
        ),
        ("rebuild reason", "prepare.mounts are present"),
        (
            "reuse policy",
            "rebuild on prepare because prepare.mounts are present",
        ),
        ("base cache state", "cache miss"),
    ] {
        assert_eq!(
            kv_value(&inspect_text, key).as_deref(),
            Some(value),
            "{key}:\n{inspect_text}"
        );
    }
    // Multi-line blocks stay indented under their service.
    assert!(inspect_text.contains("\n  mounts:\n    - "));
    assert!(inspect_text.contains("\n    - ./app:/workspace\n  environment:\n    - TOKEN\n"));
    assert!(inspect_text.contains("  effective srun args:\n    srun \\\n"));
}

#[test]
fn helper_functions_cover_remaining_formatting_paths() {
    assert_eq!(
        execution_form_label(&ExecutionSpec::ImageDefault),
        "image-default"
    );
    assert_eq!(
        execution_form_label(&ExecutionSpec::Shell("echo".into())),
        "shell"
    );
    assert_eq!(
        execution_form_label(&ExecutionSpec::Exec(vec!["echo".into()])),
        "exec"
    );
    assert_eq!(readiness_description(None), "none");
    assert_eq!(
        readiness_description(Some(&ReadinessSpec::Sleep {
            duration: crate::spec::SpecDuration(5)
        })),
        "sleep 5s"
    );
    assert_eq!(
        readiness_description(Some(&ReadinessSpec::Tcp {
            host: None,
            port: 5432,
            timeout: None,
        })),
        "tcp 127.0.0.1:5432 (timeout 60s)"
    );
    assert_eq!(
        readiness_description(Some(&ReadinessSpec::Log {
            pattern: "ready".into(),
            timeout: Some(crate::spec::SpecDuration(9)),
        })),
        "log 'ready' (timeout 9s)"
    );
    assert_eq!(format_age_seconds(59), "59s ago");
    assert_eq!(format_age_seconds(61), "1m ago");
    assert_eq!(format_age_seconds(7_200), "2h ago");
    assert_eq!(format_age_seconds(172_800), "2d ago");
    assert_eq!(
        format_dependencies(&[
            ServiceDependency {
                name: "db".into(),
                condition: DependencyCondition::ServiceStarted,
                implicit: false,
            },
            ServiceDependency {
                name: "cache".into(),
                condition: DependencyCondition::ServiceHealthy,
                implicit: false,
            },
        ]),
        "db(service_started),cache(service_healthy)"
    );

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_image = tmpdir.path().join("runtime.sqsh");
    let service = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        runtime_image.clone(),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: true,
            force_rebuild: false,
        }),
    );
    assert_eq!(
        cache_rebuild_reason(&service, reuse_expectation(&service, RuntimeBackend::Pyxis))
            .map(|reason| reason.label()),
        Some("runtime cache artifact is missing or uncommitted")
    );
    fs::write(&runtime_image, "x").expect("runtime");
    commit_prepared_image(&service);
    assert_eq!(
        cache_rebuild_reason(&service, reuse_expectation(&service, RuntimeBackend::Pyxis)),
        None
    );

    let unprepared = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("unprepared-missing.sqsh"),
        None,
    );
    assert_eq!(
        cache_rebuild_reason(
            &unprepared,
            reuse_expectation(&unprepared, RuntimeBackend::Pyxis)
        ),
        None
    );

    let forced = runtime_service(
        ImageSource::Remote("docker://redis:7".into()),
        tmpdir.path().join("forced-missing.sqsh"),
        Some(PreparedImageSpec {
            commands: vec!["echo hi".into()],
            mounts: vec!["/host:/mnt".into()],
            env: Vec::new(),
            root: true,
            force_rebuild: true,
        }),
    );
    assert_eq!(
        cache_rebuild_reason(&forced, reuse_expectation(&forced, RuntimeBackend::Pyxis))
            .map(|reason| reason.label()),
        Some("prepare.mounts are present")
    );
}

#[test]
fn stdout_entrypoints_cover_public_output_wrappers() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_valid_compose(tmpdir.path(), &cache_dir);
    let plan = crate::commands::load::load_plan_from_path(&compose).expect("plan");
    let runtime = crate::runtime_plan::build_runtime_plan(&plan);
    let record = submission_record(tmpdir.path(), &runtime, "12345");

    let status = StatusSnapshot {
        record: record.clone(),
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: Some("visible".into()),
        },
        queue_diagnostics: Some(QueueDiagnostics {
            pending_reason: None,
            eligible_time: Some("2026-04-06T10:00:00".into()),
            start_time: Some("2026-04-06T10:05:00".into()),
        }),
        array: None,
        verification: None,
        log_dir: tmpdir.path().join(".hpc-compose/12345/logs"),
        batch_log: BatchLogStatus {
            path: tmpdir.path().join("slurm-12345.out"),
            present: false,
            updated_at: None,
            updated_age_seconds: None,
        },
        services: Vec::new(),
        telemetry_coverage: Vec::new(),
        watchdog: None,
        attempt: Some(1),
        is_resume: Some(false),
        resume_dir: None,
        attention: Default::default(),
        freshness: Default::default(),
        phase_strip: None,
        job_started_at_unix: None,
    };

    let stats = StatsSnapshot {
        job_id: "12345".into(),
        record: Some(record.clone()),
        metrics_dir: Some(tmpdir.path().join(".hpc-compose/12345/metrics")),
        scheduler: SchedulerStatus {
            state: "RUNNING".into(),
            source: SchedulerSource::Squeue,
            terminal: false,
            failed: false,
            detail: None,
        },
        available: true,
        reason: None,
        source: "sstat".into(),
        notes: Vec::new(),
        sampler: None,
        steps: vec![sample_step()],
        accounting: None,
        first_failure: None,
        watchdog: None,
        summary: None,
        phases: None,
        host_facts: None,
        attempt: Some(1),
        is_resume: Some(false),
        resume_dir: None,
    };

    let artifact_report = ArtifactExportReport {
        record: record.clone(),
        manifest_path: tmpdir.path().join("manifest.json"),
        payload_dir: tmpdir.path().join("payload"),
        export_dir: tmpdir.path().join("results"),
        manifest: ArtifactManifest {
            schema_version: 2,
            job_id: "12345".into(),
            collect_policy: "always".into(),
            collected_at: "2026-04-05T10:00:00Z".into(),
            job_outcome: "success".into(),
            attempt: Some(1),
            is_resume: Some(false),
            resume_dir: None,
            declared_source_patterns: vec!["/x/**".into()],
            matched_source_paths: vec!["/x/a".into()],
            copied_relative_paths: vec!["a".into()],
            warnings: Vec::new(),
            bundles: BTreeMap::new(),
            file_digests: BTreeMap::new(),
        },
        selected_bundles: vec!["default".into()],
        bundles: Vec::new(),
        exported_paths: vec![tmpdir.path().join("results/a")],
        tarball_paths: Vec::new(),
        warnings: Vec::new(),
    };

    let inventory = JobInventoryEntry {
        compose_file: compose.clone(),
        compose_metadata_root: tmpdir.path().join(".hpc-compose"),
        job_id: "12345".into(),
        kind: SubmissionKind::Main,
        is_latest: true,
        submitted_at: 1_775_807_600,
        age_seconds: 42,
        submit_dir: tmpdir.path().to_path_buf(),
        record_path: tmpdir.path().join(".hpc-compose/jobs/12345.json"),
        archived_script_path: None,
        runtime_job_root: tmpdir.path().join(".hpc-compose/12345"),
        runtime_job_root_present: true,
        legacy_runtime_job_root: tmpdir.path().join(".hpc-compose/legacy/12345"),
        legacy_runtime_job_root_present: false,
        runtime_cache_dir: tmpdir.path().join("cache/runtime/12345"),
        runtime_cache_dir_present: false,
        batch_log: tmpdir
            .path()
            .join(".hpc-compose/logs/hpc-compose-12345.out"),
        batch_log_managed: true,
        disk_usage_bytes: Some(2_048),
        lineage: None,
        scheduler_state: None,
        scheduler_terminal: None,
        attention: None,
        freshness: None,
        display_name: None,
        active_phase: None,
        wall_elapsed_seconds: None,
        wall_limit_seconds: None,
        services: Vec::new(),
        telemetry: None,
        failure: None,
    };
    let scan = JobInventoryScan {
        scan_root: tmpdir.path().to_path_buf(),
        jobs: vec![inventory.clone()],
    };
    let cleanup = CleanupReport {
        compose_file: compose,
        mode: "age".into(),
        dry_run: true,
        removed_job_ids: vec!["12345".into()],
        kept_job_ids: vec!["67890".into()],
        latest_pointer_job_id_before: Some("12345".into()),
        latest_job_id_before: Some("12345".into()),
        latest_job_id_after: Some("67890".into()),
        total_bytes_reclaimed: Some(2_048),
        jobs: vec![CleanupJobReport {
            inventory,
            selected: true,
            bytes_reclaimed: Some(2_048),
            removable_paths: vec![tmpdir.path().join(".hpc-compose/jobs/12345.json")],
        }],
        deep: None,
    };

    let mut inventory_text = Vec::new();
    write_job_inventory_scan(
        &mut inventory_text,
        &StyleContext::plain(),
        &InventoryView {
            report: &scan,
            disk_usage: true,
            lineage: false,
            total_jobs: scan.jobs.len(),
        },
    )
    .expect("write inventory text");
    let inventory_text = String::from_utf8(inventory_text).expect("inventory UTF-8");
    let inventory_lines = normalized_lines(&inventory_text);
    assert!(
        inventory_lines
            .iter()
            .any(|line| line.starts_with("JOB NAME STATE AGE WALL DIR") && line.ends_with(" DISK")),
        "{inventory_text}"
    );
    assert!(
        inventory_lines
            .iter()
            .any(|line| line.contains("12345 ") && line.ends_with(" 2.0 KiB latest")),
        "{inventory_text}"
    );

    let mut cleanup_text = Vec::new();
    write_cleanup_report(&mut cleanup_text, &cleanup, true).expect("write cleanup text");
    let cleanup_text = String::from_utf8(cleanup_text).expect("cleanup UTF-8");
    assert!(cleanup_text.contains("total bytes reclaimed: 2.0 KiB\n"));
    assert!(cleanup_text.contains(" size=2.0 KiB\n"));

    assert_eq!(resolve_stats_output_format(None), StatsOutputFormat::Text);
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Csv)),
        StatsOutputFormat::Csv
    );
    assert_eq!(
        resolve_stats_output_format(Some(StatsOutputFormat::Json)),
        StatsOutputFormat::Json
    );

    print_status_snapshot(&status, Some(DiagnosisContext::Live(" -f compose.yaml")))
        .expect("print status snapshot");
    print_stats_snapshot(&stats).expect("print stats snapshot");
    print_artifact_export_report(&artifact_report).expect("print artifact export report");
    print_plan_inspect_verbose_with_profile(
        &plan,
        &PlanInspection::new(&runtime, &BTreeSet::new()),
        None,
    )
    .expect("print verbose inspect");
    print_job_inventory_scan(&scan, true, false).expect("print job inventory");
    print_cleanup_report(&cleanup, true).expect("print cleanup report");
}
