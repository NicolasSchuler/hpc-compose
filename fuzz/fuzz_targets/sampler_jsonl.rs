#![no_main]

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

use hpc_compose::job::{
    JobEventsQuery, JobTrendsOptions, JobTrendsPeriodOptions, StatsOptions, SubmissionBackend,
    SubmissionKind, SubmissionRecord, build_job_trends_report_with_period,
    build_stats_snapshot_from_record_bounded, load_collector_coverage_summaries,
    load_coverage_events, load_host_facts, load_job_events_bounded, load_runtime_state_bounded,
};
use libfuzzer_sys::fuzz_target;

const RECORD_SEP: u8 = 0x1e;

fn scratch_root() -> &'static PathBuf {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        let dir =
            std::env::temp_dir().join(format!("hpc-compose-fuzz-sampler-{}", std::process::id()));
        let _ = fs::create_dir_all(dir.join(".hpc-compose/fuzz1/metrics"));
        dir
    })
}

fn synthetic_record(root: &PathBuf) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: 3,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "fuzz1".to_string(),
        submitted_at: 1_700_000_000,
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.clone(),
        script_path: root.join("hpc-compose.sbatch"),
        cache_dir: root.join("cache"),
        runtime_root: Some(PathBuf::from(".hpc-compose")),
        batch_log: root.join(".hpc-compose/fuzz1/logs/hpc-compose-fuzz1.out"),
        batch_log_managed: true,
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
    }
}

fuzz_target!(|data: &[u8]| {
    let root = scratch_root();
    let job_dir = root.join(".hpc-compose/fuzz1");
    let metrics_dir = job_dir.join("metrics");
    if fs::create_dir_all(&metrics_dir).is_err() {
        return;
    }

    let mut sections = data.split(|&b| b == RECORD_SEP);
    let gpu = sections.next().unwrap_or(data);
    let cpu = sections.next().unwrap_or(b"");
    let slurm = sections.next().unwrap_or(b"");
    let coverage = sections.next().unwrap_or(b"");
    let meta = sections.next().unwrap_or(b"");
    let gpu_procs = sections.next().unwrap_or(b"");
    let steps = sections.next().unwrap_or(b"");
    let host = sections.next().unwrap_or(b"");
    let app_metrics = sections.next().unwrap_or(b"");
    let events = sections.next().unwrap_or(b"");
    let state = sections.next().unwrap_or(b"");

    let _ = fs::write(metrics_dir.join("gpu.jsonl"), gpu);
    let _ = fs::write(metrics_dir.join("cpu.jsonl"), cpu);
    let _ = fs::write(metrics_dir.join("slurm.jsonl"), slurm);
    let _ = fs::write(metrics_dir.join("coverage.jsonl"), coverage);
    let _ = fs::write(metrics_dir.join("meta.json"), meta);
    let _ = fs::write(metrics_dir.join("gpu_processes.jsonl"), gpu_procs);
    let _ = fs::write(metrics_dir.join("steps.jsonl"), steps);
    let _ = fs::write(job_dir.join("host.json"), host);
    let _ = fs::write(job_dir.join("app_metrics.jsonl"), app_metrics);
    let _ = fs::write(job_dir.join("events.jsonl"), events);
    let _ = fs::write(job_dir.join("state.json"), state);

    let record = synthetic_record(root);
    let _ = load_runtime_state_bounded(&record, Some(root));
    let _ = load_job_events_bounded(&record, &JobEventsQuery::default(), Some(root));
    let _ = load_host_facts(&record);
    let _ = load_coverage_events(&record);
    let _ = load_collector_coverage_summaries(&record, 1);

    // Exercises `load_app_metrics_for_record` on `app_metrics.jsonl` as well as
    // telemetry rollup and totals aggregation over the fuzzed run directory.
    let trends_options = JobTrendsOptions {
        archive_boundary: Some(root.clone()),
        ..JobTrendsOptions::default()
    };
    let period_options = JobTrendsPeriodOptions {
        include_totals: true,
        ..JobTrendsPeriodOptions::default()
    };
    let _ = build_job_trends_report_with_period(
        std::slice::from_ref(&record),
        &trends_options,
        &period_options,
    );

    let options = StatsOptions {
        summary: true,
        by_phase: true,
        ..StatsOptions::default()
    };
    let _ = build_stats_snapshot_from_record_bounded(record, &options, true, Some(root));
});
