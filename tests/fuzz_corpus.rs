//! Replays every checked-in `fuzz/corpus/*/` seed through the public parsing
//! and bounded replay entrypoints so CI exercises fuzz corpora on every PR
//! without needing `cargo-fuzz`.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use hpc_compose::job::{
    JobEventsQuery, JobState, JobTrendsOptions, JobTrendsPeriodOptions, StatsOptions,
    SubmissionBackend, SubmissionKind, SubmissionRecord, build_job_trends_report_with_period,
    build_stats_snapshot_from_record_bounded, format_walltime_duration,
    load_collector_coverage_summaries, load_coverage_events, load_host_facts,
    load_job_events_bounded, load_runtime_state_bounded, load_submission_record_from_archive_root,
    parse_compact_duration_for_flag, parse_log_since_duration, parse_queue_warn_after_duration,
    parse_scheduler_timestamp, translate_pending_reason,
};
use hpc_compose::spec::ComposeSpec;

use crate::support::repo_root;

const SAMPLER_RECORD_SEP: u8 = 0x1e;

fn corpus_seeds(target: &str) -> Vec<PathBuf> {
    let dir = repo_root().join("fuzz/corpus").join(target);
    assert!(
        dir.is_dir(),
        "expected checked-in fuzz corpus directory {}",
        dir.display()
    );
    let mut files: Vec<PathBuf> = fs::read_dir(&dir)
        .unwrap_or_else(|err| panic!("read fuzz corpus {}: {err}", dir.display()))
        .map(|entry| entry.expect("corpus entry").path())
        .filter(|path| path.is_file())
        .collect();
    files.sort();
    assert!(
        !files.is_empty(),
        "expected at least one seed in fuzz corpus {}",
        dir.display()
    );
    files
}

fn check_job_state_invariants(raw: &str) {
    let state = JobState::parse(raw);
    let wire = state.as_str();
    let terminal = state.is_terminal();
    let live = state.is_live();
    let success = state.is_success();
    let _queued = state.is_queued();
    let _waiting = state.is_waiting();

    assert!(
        !(terminal && live),
        "state {state:?} ({wire}) cannot be both terminal and live"
    );
    assert!(
        !(success && !terminal),
        "state {state:?} ({wire}) cannot be success without being terminal"
    );
}

fn synthetic_sampler_record(root: &Path) -> SubmissionRecord {
    SubmissionRecord {
        schema_version: 3,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: "fuzz1".to_string(),
        submitted_at: 1_700_000_000,
        compose_file: root.join("compose.yaml"),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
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

#[test]
fn fuzz_corpus_spec_parser_seeds_replay_without_panicking() {
    let tmp = tempfile::tempdir().expect("spec replay tempdir");
    let virtual_compose = tmp.path().join("compose.yaml");
    let empty_vars = BTreeMap::new();
    let seeds = corpus_seeds("spec_parser");
    let mut saw_valid = false;
    let mut saw_rejected = false;

    for seed in seeds {
        let data = fs::read(&seed).expect("read spec_parser seed");
        let raw = String::from_utf8_lossy(&data);
        match ComposeSpec::load_with_interpolation_vars_from_str(
            &virtual_compose,
            &raw,
            &empty_vars,
        ) {
            Ok(_) => saw_valid = true,
            Err(_) => saw_rejected = true,
        }
    }

    assert!(saw_valid, "expected at least one valid spec_parser seed");
    assert!(
        saw_rejected,
        "expected at least one negative/rejected spec_parser seed"
    );
}

#[test]
fn fuzz_corpus_scheduler_parser_seeds_replay_without_panicking() {
    let tmp = tempfile::tempdir().expect("scheduler replay tempdir");
    let jobs_dir = tmp.path().join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("create jobs dir");

    for seed in corpus_seeds("scheduler_parser") {
        let data = fs::read(&seed).expect("read scheduler_parser seed");
        let raw = String::from_utf8_lossy(&data);

        check_job_state_invariants(&raw);
        if let Some(ts) = parse_scheduler_timestamp(&raw) {
            let _ = format_walltime_duration(ts % 86_400);
        }
        let _ = translate_pending_reason(&raw);
        let _ = parse_compact_duration_for_flag(&raw, "--fuzz");
        let _ = parse_log_since_duration(&raw);
        let _ = parse_queue_warn_after_duration(&raw);

        for line in raw.lines().take(64) {
            check_job_state_invariants(line);
            let _ = parse_scheduler_timestamp(line);
            let _ = translate_pending_reason(line);
            for field in line.split('|').take(8) {
                check_job_state_invariants(field);
                let _ = parse_scheduler_timestamp(field);
                let _ = translate_pending_reason(field);
            }
        }

        fs::write(jobs_dir.join("fuzz1.json"), &data).expect("write fuzz1.json");
        let _ = load_submission_record_from_archive_root(tmp.path(), Some("fuzz1"));
    }
}

#[test]
fn fuzz_corpus_sampler_jsonl_seeds_replay_without_panicking() {
    for seed in corpus_seeds("sampler_jsonl") {
        let data = fs::read(&seed).expect("read sampler_jsonl seed");
        let tmp = tempfile::tempdir().expect("sampler replay tempdir");
        let root = tmp.path();
        let job_dir = root.join(".hpc-compose/fuzz1");
        let metrics_dir = job_dir.join("metrics");
        fs::create_dir_all(&metrics_dir).expect("create metrics dir");

        let mut sections = data.split(|&byte| byte == SAMPLER_RECORD_SEP);
        let gpu = sections.next().unwrap_or(&data);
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

        fs::write(metrics_dir.join("gpu.jsonl"), gpu).expect("write gpu.jsonl");
        fs::write(metrics_dir.join("cpu.jsonl"), cpu).expect("write cpu.jsonl");
        fs::write(metrics_dir.join("slurm.jsonl"), slurm).expect("write slurm.jsonl");
        fs::write(metrics_dir.join("coverage.jsonl"), coverage).expect("write coverage.jsonl");
        fs::write(metrics_dir.join("meta.json"), meta).expect("write meta.json");
        fs::write(metrics_dir.join("gpu_processes.jsonl"), gpu_procs)
            .expect("write gpu_processes.jsonl");
        fs::write(metrics_dir.join("steps.jsonl"), steps).expect("write steps.jsonl");
        fs::write(job_dir.join("host.json"), host).expect("write host.json");
        fs::write(job_dir.join("app_metrics.jsonl"), app_metrics).expect("write app_metrics.jsonl");
        fs::write(job_dir.join("events.jsonl"), events).expect("write events.jsonl");
        fs::write(job_dir.join("state.json"), state).expect("write state.json");

        let record = synthetic_sampler_record(root);
        let _ = load_runtime_state_bounded(&record, Some(root));
        let _ = load_job_events_bounded(&record, &JobEventsQuery::default(), Some(root));
        let _ = load_host_facts(&record);
        let _ = load_coverage_events(&record);
        let _ = load_collector_coverage_summaries(&record, 1);

        let trends_options = JobTrendsOptions {
            archive_boundary: Some(root.to_path_buf()),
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
    }
}
