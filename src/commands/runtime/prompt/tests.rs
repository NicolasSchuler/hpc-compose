use std::collections::BTreeMap;

use super::bar::{
    BAR_PROMPT_DIGEST_FILE, BAR_SNAPSHOT_FILE, BAR_STATE_DIR_ENV, MAX_BAR_SNAPSHOT_FALLBACK_BYTES,
    bar_job_rank, bar_job_relevant, load_bar_prompt, read_bar_cached_state, resolve_bar_state_dir,
};
use super::local::load_local_prompt;
use super::render::format_short_prompt_age;
use super::tail::{
    parse_tail_f64, parse_tail_timestamp, read_active_phase, read_latest_cpu_util_pct,
    read_latest_gpu_util_pct, read_tail_string,
};
use super::*;
use crate::cli::ColorPolicy;
use crate::job::repository::SubmissionRecord;
use crate::job::repository::{SubmissionBackend, SubmissionKind};
use crate::output::contract::PromptStateKind;

fn write_local_job(root: &Path, job_id: &str, running: bool, failed: bool) {
    let meta = root.join(".hpc-compose");
    let job_dir = meta.join(job_id);
    let metrics_dir = job_dir.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("create metrics dir");
    let compose = root.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let record = SubmissionRecord {
        schema_version: 2,
        backend: SubmissionBackend::Slurm,
        kind: SubmissionKind::Main,
        job_id: job_id.to_string(),
        compose_file: compose.clone(),
        overlay_files: Vec::new(),
        submit_dir: root.to_path_buf(),
        script_path: root.join("hpc-compose.sbatch"),
        archived_script_path: None,
        script_sha256: None,
        cache_dir: root.join("cache"),
        runtime_root: Some(meta.clone()),
        batch_log: job_dir.join("logs/batch.log"),
        batch_log_managed: true,
        submitted_at: 1_700_000_000,
        service_name: None,
        command_override: None,
        service_logs: BTreeMap::new(),
        artifact_export_dir: None,
        resume_dir: None,
        requested_walltime: None,
        slurm_array: None,
        config_snapshot_yaml: None,
        cached_artifacts: Vec::new(),
        cluster_profile: None,
        provenance: None,
        lineage: None,
    };
    fs::write(
        meta.join("latest.json"),
        serde_json::to_string_pretty(&record).expect("json"),
    )
    .expect("write latest.json");
    let state = serde_json::json!({
        "job_status": if running { "running" } else if failed { "failed" } else { "completed" },
        "lifecycle": if running { "running" } else { "terminal" },
        "job_started_at": 1_700_000_010u64,
        "job_finished_at": if running { serde_json::Value::Null } else { serde_json::json!(1_700_000_730u64) },
        "job_exit_code": if running { serde_json::Value::Null } else if failed { serde_json::json!(1) } else { serde_json::json!(0) },
        "services": []
    });
    fs::write(job_dir.join("state.json"), state.to_string()).expect("state");
    fs::write(
        metrics_dir.join("gpu.jsonl"),
        format!(
            "{{\"sampled_at\":\"{}\",\"utilization_gpu\":\"80\"}}\n{{\"sampled_at\":\"{}\",\"utilization_gpu\":\"88.0\"}}\n",
            crate::time_util::format_unix_rfc3339_utc(1_700_000_100),
            crate::time_util::format_unix_rfc3339_utc(1_700_000_100),
        ),
    )
    .expect("gpu.jsonl");
    fs::write(
        job_dir.join("events.jsonl"),
        "{\"seq\":1,\"ts\":1700000020,\"kind\":\"phase.entered\",\"phase\":\"train\"}\n",
    )
    .expect("events.jsonl");
}

#[test]
fn prompt_reads_local_active_job_gpu_util_and_phase_without_scheduler_forks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_local_job(tmp.path(), "4201", true, false);
    let sub = tmp.path().join("src/nested");
    fs::create_dir_all(&sub).expect("nested");

    let opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Local,
        bar_state_dir: None,
        show_completed: false,
        ascii: false,
        max_age_seconds: 1800,
    };
    let out = build_prompt_output(&sub, 1_700_000_730, &opts);
    assert!(out.active);
    assert_eq!(out.source.as_deref(), Some("local"));
    assert_eq!(out.state, PromptStateKind::Running);
    assert_eq!(out.job_id.as_deref(), Some("4201"));
    assert_eq!(out.gpu_util_pct, Some(84.0));
    assert_eq!(out.active_phase.as_deref(), Some("train"));
    let text = render_prompt_segment(&out, PromptFormat::Text, false).expect("segment");
    assert_eq!(text, "● #4201 84% GPU train 12m");
    let tmux = render_prompt_segment(&out, PromptFormat::Tmux, true).expect("tmux");
    assert_eq!(tmux, "#[fg=green]* ##4201 84% GPU train 12m#[default]");
}

#[test]
fn prompt_stays_silent_for_clean_completed_job_unless_show_completed_set() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_local_job(tmp.path(), "4202", false, false);
    let mut opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Local,
        bar_state_dir: None,
        show_completed: false,
        ascii: false,
        max_age_seconds: 1800,
    };
    let hidden = build_prompt_output(tmp.path(), 1_700_000_800, &opts);
    assert!(!hidden.active);
    assert!(render_prompt_segment(&hidden, PromptFormat::Text, false).is_none());

    opts.show_completed = true;
    let shown = build_prompt_output(tmp.path(), 1_700_000_800, &opts);
    assert!(shown.active);
    assert_eq!(shown.state, PromptStateKind::Completed);
    assert_eq!(
        render_prompt_segment(&shown, PromptFormat::Text, false).as_deref(),
        Some("✓ #4202 DONE 12m")
    );
}

#[test]
fn prompt_reads_hpc_compose_bar_snapshot_and_handles_staleness_and_2fa() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let bar_dir = tmp.path().join("bar-state");
    fs::create_dir_all(&bar_dir).expect("bar dir");
    fs::write(
        bar_dir.join("snapshot.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "fleet_freshness": "live",
            "jobs": [
                {
                    "job_id": "9901",
                    "display_name": "vllm-bench",
                    "project_root": "/work/vllm",
                    "profile": "gpu",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "attention": "healthy",
                    "freshness": "live",
                    "wall_elapsed_seconds": 600u64,
                    "gpu_util_pct": 91.4
                },
                {
                    "job_id": "9902",
                    "display_name": "eval",
                    "project_root": "/work/eval",
                    "scheduler_state": "PENDING",
                    "terminal": false,
                    "attention": "progressing",
                    "freshness": "live"
                }
            ],
            "sessions": []
        })
        .to_string(),
    )
    .expect("snapshot");

    let opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Bar,
        bar_state_dir: Some(bar_dir.clone()),
        show_completed: false,
        ascii: false,
        max_age_seconds: 1800,
    };
    // Pick matching project_root when inside /work/vllm, showing (+1) for the second active job.
    let out = build_prompt_output(Path::new("/work/vllm/sub"), 1_700_000_520, &opts);
    assert!(out.active);
    assert_eq!(out.job_id.as_deref(), Some("9901"));
    assert_eq!(out.extra_jobs, 1);
    assert!(!out.stale);
    assert_eq!(
        render_prompt_segment(&out, PromptFormat::Text, false).as_deref(),
        Some("● #9901 91% GPU 10m (+1)")
    );

    // Stale snapshot (400s old > 180s floor) flips glyph to hollow ○ and tags (6m old).
    let stale_out = build_prompt_output(Path::new("/work/vllm"), 1_700_000_900, &opts);
    assert!(stale_out.stale);
    assert_eq!(stale_out.freshness.as_deref(), Some("stale"));
    assert_eq!(stale_out.age_seconds, Some(400));
    assert_eq!(
        render_prompt_segment(&stale_out, PromptFormat::Text, false).as_deref(),
        Some("○ #9901 91% GPU 10m (6m old) (+1)")
    );

    // Auth-required session with no active jobs shows 2FA glyph.
    fs::write(
        bar_dir.join("snapshot.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "fleet_freshness": "auth_required",
            "jobs": [],
            "sessions": [{
                "profile": "haicore",
                "login_host": "user@login.cluster",
                "freshness": "auth_required"
            }]
        })
        .to_string(),
    )
    .expect("auth snapshot");
    let auth_out = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
    assert_eq!(auth_out.state, PromptStateKind::AuthRequired);
    assert_eq!(
        render_prompt_segment(&auth_out, PromptFormat::Text, false).as_deref(),
        Some("⚿ 2FA haicore")
    );
}

#[test]
fn prompt_sanitizes_control_chars_escapes_tmux_hashes_and_expires_stale_local_jobs() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let bar_dir = tmp.path().join("bar-state");
    fs::create_dir_all(&bar_dir).expect("bar dir");
    fs::write(
        bar_dir.join("snapshot.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "fleet_freshness": "live",
            "jobs": [{
                "job_id": "777#(id)\x1b]0;pwn\x07",
                "display_name": "evil#S",
                "project_root": tmp.path(),
                "profile": "gpu\x1b[31m",
                "scheduler_state": "RUNNING",
                "terminal": false,
                "attention": "healthy",
                "freshness": "live",
                "wall_elapsed_seconds": 60u64,
                "gpu_util_pct": 50.0
            }],
            "sessions": []
        })
        .to_string(),
    )
    .expect("snapshot");

    let opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Tmux,
        source: PromptSource::Bar,
        bar_state_dir: Some(bar_dir.clone()),
        show_completed: false,
        ascii: true,
        max_age_seconds: 1800,
    };
    let out = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
    assert!(out.active);
    let tmux = render_prompt_segment(&out, PromptFormat::Tmux, true).expect("tmux");
    assert!(!tmux.contains('\x1b') && !tmux.contains('\x07'), "{tmux:?}");
    assert!(
        tmux.contains("##777##(id)"),
        "every '#' inside tmux body must be escaped as '##': {tmux}"
    );

    // Auth-required fallback without profile strips user@ from login_host.
    fs::write(
        bar_dir.join("snapshot.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "fleet_freshness": "auth_required",
            "jobs": [],
            "sessions": [{
                "profile": "",
                "login_host": "secretuser@login.cluster",
                "freshness": "auth_required"
            }]
        })
        .to_string(),
    )
    .expect("auth snapshot");
    let auth_out = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
    assert_eq!(auth_out.cluster.as_deref(), Some("login.cluster"));

    // Local running job whose samples and start time are older than max_age_seconds expires.
    let local_root = tmp.path().join("local-stale");
    fs::create_dir_all(&local_root).expect("local root");
    write_local_job(&local_root, "4205", true, false);
    let local_opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Local,
        bar_state_dir: None,
        show_completed: false,
        ascii: false,
        max_age_seconds: 300,
    };
    let expired = build_prompt_output(&local_root, 1_700_002_000, &local_opts);
    assert!(
        !expired.active,
        "local running job with stale telemetry/start must expire under max_age_seconds"
    );

    // Terminal failed job without job_finished_at does not keep ticking elapsed_seconds.
    let term_root = tmp.path().join("local-term-no-end");
    fs::create_dir_all(&term_root).expect("term root");
    write_local_job(&term_root, "4206", false, true);
    fs::write(
        term_root.join(".hpc-compose/4206/state.json"),
        serde_json::json!({
            "job_status": "failed",
            "lifecycle": "terminal",
            "job_started_at": 1_700_000_010u64,
            "job_exit_code": 1,
            "services": []
        })
        .to_string(),
    )
    .expect("rewrite state");
    let failed = build_prompt_output(&term_root, 1_700_000_100, &local_opts);
    assert!(failed.active);
    assert_eq!(failed.elapsed_seconds, None);

    // Old failed local job expires once older than max_age_seconds.
    let expired_failed = build_prompt_output(&term_root, 1_700_002_000, &local_opts);
    assert!(
        !expired_failed.active,
        "stale terminal failed local job must expire under max_age_seconds"
    );

    // NODE_FAIL without job_finished_at/lifecycle classifies as terminal Failed, not Running.
    let nf_root = tmp.path().join("local-node-fail");
    fs::create_dir_all(&nf_root).expect("nf root");
    write_local_job(&nf_root, "4208", false, true);
    fs::write(
        nf_root.join(".hpc-compose/4208/state.json"),
        serde_json::json!({
            "job_status": "NODE_FAIL",
            "job_started_at": 1_700_000_010u64,
            "services": []
        })
        .to_string(),
    )
    .expect("write node_fail state");
    let nf_out = build_prompt_output(&nf_root, 1_700_000_100, &local_opts);
    assert_eq!(nf_out.state, PromptStateKind::Failed);
    assert!(nf_out.failed);

    // Auth-required session whose profile fell back to user@host strips user@.
    fs::write(
        bar_dir.join("snapshot.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "fleet_freshness": "auth_required",
            "jobs": [],
            "sessions": [{
                "profile": "secretuser@login.cluster",
                "login_host": "secretuser@login.cluster",
                "freshness": "auth_required"
            }]
        })
        .to_string(),
    )
    .expect("auth profile fallback snapshot");
    let auth_fallback = build_prompt_output(tmp.path(), 1_700_000_510, &opts);
    assert_eq!(auth_fallback.cluster.as_deref(), Some("login.cluster"));

    // Path-traversal job_id in latest.json is rejected.
    let bad_id_root = tmp.path().join("bad-id");
    fs::create_dir_all(bad_id_root.join(".hpc-compose")).expect("meta");
    write_local_job(&bad_id_root, "4207", true, false);
    let latest = fs::read_to_string(bad_id_root.join(".hpc-compose/latest.json")).expect("read");
    fs::write(
        bad_id_root.join(".hpc-compose/latest.json"),
        latest.replace("\"4207\"", "\"../../etc\""),
    )
    .expect("tamper job_id");
    assert!(
        !build_prompt_output(&bad_id_root, 1_700_000_200, &local_opts).active,
        "path-traversal job_id must be rejected"
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let sym_root = tmp.path().join("sym-latest");
        fs::create_dir_all(sym_root.join(".hpc-compose")).expect("sym meta");
        symlink(
            local_root.join(".hpc-compose/latest.json"),
            sym_root.join(".hpc-compose/latest.json"),
        )
        .expect("symlink latest.json");
        assert!(
            !build_prompt_output(&sym_root, 1_700_000_200, &local_opts).active,
            "symlinked latest.json must be rejected"
        );
    }
}

#[test]
fn prompt_ranks_terminal_failures_above_running_maps_live_action_to_needs_action_and_flags_auth_stale()
 {
    let tmp = tempfile::tempdir().expect("tempdir");
    let bar_dir = tmp.path().join("bar-state");
    fs::create_dir_all(&bar_dir).expect("bar dir");

    let opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Bar,
        bar_state_dir: Some(bar_dir.clone()),
        show_completed: false,
        ascii: false,
        max_age_seconds: 1800,
    };

    // 1. Terminal OOM failure beats a running job with action_required (walltime low).
    fs::write(
        bar_dir.join("prompt.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "worst_attention": "action_required",
            "fleet_freshness": "live",
            "active_jobs": 1,
            "failed_unseen_jobs": 1,
            "total_jobs": 2,
            "jobs": [
                {
                    "job_id": "4242149",
                    "display_name": "esm2-walltime",
                    "project_root": "/work/proj",
                    "scheduler_state": "RUNNING",
                    "terminal": false,
                    "ended_in_failure": false,
                    "attention": "action_required",
                    "freshness": "live",
                    "wall_elapsed_seconds": 13_380u64,
                    "seen": false
                },
                {
                    "job_id": "4242137",
                    "display_name": "vllm-oom",
                    "project_root": "/work/proj",
                    "scheduler_state": "OUT_OF_MEMORY",
                    "terminal": true,
                    "ended_in_failure": true,
                    "attention": "action_required",
                    "freshness": "live",
                    "wall_elapsed_seconds": 372u64,
                    "seen": false
                }
            ],
            "sessions": []
        })
        .to_string(),
    )
    .expect("write prompt.json");

    let out = build_prompt_output(Path::new("/work/other"), 1_700_000_510, &opts);
    assert!(out.active);
    assert_eq!(out.job_id.as_deref(), Some("4242137"));
    assert_eq!(out.state, PromptStateKind::Failed);
    assert!(out.failed);
    assert_eq!(out.extra_jobs, 1);

    // 2. Running job with action_required alone maps to state="needs_action", failed=false (never red failed).
    fs::write(
        bar_dir.join("prompt.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "worst_attention": "action_required",
            "fleet_freshness": "live",
            "active_jobs": 1,
            "failed_unseen_jobs": 0,
            "total_jobs": 1,
            "jobs": [{
                "job_id": "4242149",
                "display_name": "esm2-walltime",
                "project_root": "/work/proj",
                "scheduler_state": "RUNNING",
                "terminal": false,
                "ended_in_failure": false,
                "attention": "action_required",
                "freshness": "live",
                "wall_elapsed_seconds": 13_380u64,
                "seen": false
            }],
            "sessions": []
        })
        .to_string(),
    )
    .expect("write live needs_action prompt.json");

    let needs = build_prompt_output(Path::new("/work/proj"), 1_700_000_510, &opts);
    assert_eq!(needs.state, PromptStateKind::NeedsAction);
    assert!(!needs.failed);
    let serialized = serde_json::to_value(&needs).expect("serialize");
    assert_eq!(serialized["state"], "needs_action");
    assert_eq!(serialized["failed"], false);
    assert_eq!(
        render_prompt_segment(&needs, PromptFormat::Text, false).as_deref(),
        Some("! #4242149 NEEDS ACTION 3h 43m")
    );

    // 3. auth_required freshness (42m old carried-forward job) sets stale=true and renders (sign-in) with hollow glyph.
    fs::write(
        bar_dir.join("prompt.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_003_000u64,
            "poll_interval_seconds": 30u64,
            "worst_attention": "healthy",
            "fleet_freshness": "auth_required",
            "last_success_unix": 1_700_000_480u64,
            "active_jobs": 1,
            "failed_unseen_jobs": 0,
            "total_jobs": 1,
            "jobs": [{
                "job_id": "3187219",
                "display_name": "train",
                "project_root": "/work/proj",
                "scheduler_state": "RUNNING",
                "terminal": false,
                "ended_in_failure": false,
                "attention": "healthy",
                "freshness": "auth_required",
                "observed_at_unix": 1_700_000_480u64,
                "active_phase": "warmup",
                "wall_elapsed_seconds": 180u64,
                "gpu_util_pct": 4.0,
                "seen": false
            }],
            "sessions": []
        })
        .to_string(),
    )
    .expect("write auth_required prompt.json");

    let auth_stale = build_prompt_output(Path::new("/work/proj"), 1_700_003_010, &opts);
    assert!(auth_stale.stale);
    assert_eq!(auth_stale.freshness.as_deref(), Some("auth_required"));
    assert_eq!(
        render_prompt_segment(&auth_stale, PromptFormat::Text, false).as_deref(),
        Some("○ #3187219 4% GPU warmup 3m (sign-in)")
    );
    let tmux_auth = render_prompt_segment(&auth_stale, PromptFormat::Tmux, false).expect("tmux");
    assert!(
        tmux_auth.starts_with("#[fg=colour245]"),
        "stale auth_required running job must not render green: {tmux_auth}"
    );
}

#[test]
fn prompt_reads_compact_digest_even_when_snapshot_json_exceeds_one_mib() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let bar_dir = tmp.path().join("bar-state");
    fs::create_dir_all(&bar_dir).expect("bar dir");

    // Write a >1.2 MiB legacy snapshot.json alongside compact prompt.json.
    let big_pad = "x".repeat(1_300_000);
    fs::write(
        bar_dir.join("snapshot.json"),
        format!(
            "{{\"schema_version\":1,\"generated_at_unix\":1700000500,\"poll_interval_seconds\":30,\"fleet_freshness\":\"live\",\"pad\":\"{big_pad}\",\"jobs\":[{{\"job_id\":\"8801\",\"display_name\":\"big-fallback\",\"project_root\":\"/work/big\",\"scheduler_state\":\"RUNNING\",\"terminal\":false,\"attention\":\"healthy\",\"freshness\":\"live\",\"wall_elapsed_seconds\":120}}],\"sessions\":[]}}"
        ),
    )
    .expect("big snapshot");

    let opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Bar,
        bar_state_dir: Some(bar_dir.clone()),
        show_completed: false,
        ascii: false,
        max_age_seconds: 1800,
    };

    // Fallback reads >1 MiB snapshot.json cleanly up to the 8 MiB safety limit instead of silently showing idle!
    let fallback_out = build_prompt_output(Path::new("/work/big"), 1_700_000_510, &opts);
    assert!(fallback_out.active);
    assert_eq!(fallback_out.job_id.as_deref(), Some("8801"));

    // When prompt.json is present, it takes precedence over snapshot.json.
    fs::write(
        bar_dir.join("prompt.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_500u64,
            "poll_interval_seconds": 30u64,
            "worst_attention": "healthy",
            "fleet_freshness": "live",
            "active_jobs": 35,
            "failed_unseen_jobs": 0,
            "total_jobs": 1000,
            "jobs": [{
                "job_id": "8802",
                "display_name": "from-digest",
                "project_root": "/work/big",
                "scheduler_state": "RUNNING",
                "terminal": false,
                "ended_in_failure": false,
                "attention": "healthy",
                "freshness": "live",
                "wall_elapsed_seconds": 60u64,
                "gpu_util_pct": 88.0,
                "seen": false
            }],
            "sessions": []
        })
        .to_string(),
    )
    .expect("prompt.json");

    let digest_out = build_prompt_output(Path::new("/work/big"), 1_700_000_510, &opts);
    assert!(digest_out.active);
    assert_eq!(digest_out.job_id.as_deref(), Some("8802"));
    assert_eq!(
        digest_out.extra_jobs, 34,
        "extra_jobs reflects active_jobs count from digest"
    );
}

#[cfg(unix)]
#[test]
fn local_prompt_follows_runtime_root_and_in_root_symlinks_while_rejecting_escapes() {
    use std::os::unix::fs::symlink;

    let tmp = tempfile::tempdir().expect("tempdir");
    let project = tmp.path().join("project");
    let custom_runtime_root = tmp.path().join("shared-runtime");
    let job_id = "61234";
    let job_root = custom_runtime_root.join(job_id);
    let attempt0 = job_root.join("attempts/0");
    fs::create_dir_all(project.join(".hpc-compose")).expect("meta dir");
    fs::create_dir_all(attempt0.join("metrics")).expect("attempt metrics dir");

    let compose = project.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
    fs::write(
        project.join(".hpc-compose/latest.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": job_id,
            "submitted_at": 1_700_000_000u64,
            "compose_file": compose,
            "submit_dir": project,
            "script_path": project.join("hpc-compose.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "runtime_root": custom_runtime_root,
            "batch_log": job_root.join("batch.out"),
            "service_logs": {}
        })
        .to_string(),
    )
    .expect("latest.json");

    fs::write(
        attempt0.join("state.json"),
        serde_json::json!({
            "job_status": "RUNNING",
            "job_started_at": 1_700_000_010u64,
            "services": []
        })
        .to_string(),
    )
    .expect("attempt state.json");
    fs::write(
        attempt0.join("metrics/gpu.jsonl"),
        "{\"ts\":1700000100,\"utilization_gpu\":77}\n",
    )
    .expect("gpu.jsonl");
    fs::write(
        attempt0.join("events.jsonl"),
        "{\"kind\":\"phase.entered\",\"phase\":\"train\"}\n",
    )
    .expect("events.jsonl");

    // Mirror live supervisor layout: symlinks inside job_root pointing into attempts/0.
    symlink("attempts/0/state.json", job_root.join("state.json")).expect("symlink state");
    symlink("attempts/0/metrics", job_root.join("metrics")).expect("symlink metrics");
    symlink("attempts/0/events.jsonl", job_root.join("events.jsonl")).expect("symlink events");

    let opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Local,
        bar_state_dir: None,
        show_completed: true,
        ascii: false,
        max_age_seconds: 1800,
    };
    let out = build_prompt_output(&project, 1_700_000_200, &opts);
    assert!(out.active);
    assert_eq!(out.state, PromptStateKind::Running);
    assert_eq!(out.gpu_util_pct, Some(77.0));
    assert_eq!(out.active_phase.as_deref(), Some("train"));

    // Replacing state.json with a symlink escaping job_root must be rejected
    // (falling back to no state.json -> Queued/PENDING rather than reading outside).
    let outside = tmp.path().join("outside-state.json");
    fs::write(
        &outside,
        r#"{"job_status":"FAILED","job_exit_code":1,"job_started_at":1700000010,"services":[]}"#,
    )
    .expect("write outside");
    fs::remove_file(job_root.join("state.json")).expect("rm state symlink");
    symlink(&outside, job_root.join("state.json")).expect("escape symlink");

    let escaped = build_prompt_output(&project, 1_700_000_200, &opts);
    assert_eq!(
        escaped.state,
        PromptStateKind::Queued,
        "escaping symlink must be rejected rather than parsed as state.json"
    );
    assert!(!escaped.failed);
}

#[test]
fn local_and_bar_prompt_classify_preempted_identically() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let local_root = tmp.path().join("local-preempt");
    let job_root = local_root.join(".hpc-compose/61235");
    fs::create_dir_all(&job_root).expect("job root");
    let compose = local_root.join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine\n").expect("compose");
    fs::write(
        local_root.join(".hpc-compose/latest.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "61235",
            "submitted_at": 1_700_000_000u64,
            "compose_file": compose,
            "submit_dir": local_root,
            "script_path": local_root.join("hpc-compose.sbatch"),
            "cache_dir": tmp.path().join("cache"),
            "batch_log": job_root.join("batch.out"),
            "service_logs": {}
        })
        .to_string(),
    )
    .expect("latest.json");
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "job_status": "PREEMPTED",
            "job_started_at": 1_700_000_010u64,
            "job_finished_at": 1_700_000_120u64,
            "services": []
        })
        .to_string(),
    )
    .expect("state.json");

    let local_out = build_prompt_output(
        &local_root,
        1_700_000_200,
        &PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Local,
            bar_state_dir: None,
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        },
    );

    let bar_dir = tmp.path().join("bar-preempt");
    fs::create_dir_all(&bar_dir).expect("bar dir");
    fs::write(
        bar_dir.join("snapshot.json"),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": 1_700_000_190u64,
            "poll_interval_seconds": 30u64,
            "fleet_freshness": "live",
            "jobs": [{
                "job_id": "61235",
                "display_name": "compose",
                "project_root": local_root,
                "scheduler_state": "PREEMPTED",
                "terminal": true,
                "attention": "completed",
                "freshness": "live",
                "wall_elapsed_seconds": 110u64,
                "seen": false
            }],
            "sessions": []
        })
        .to_string(),
    )
    .expect("snapshot.json");

    let bar_out = build_prompt_output(
        &local_root,
        1_700_000_200,
        &PromptOptions {
            compose_file: None,
            format: PromptFormat::Text,
            source: PromptSource::Bar,
            bar_state_dir: Some(bar_dir),
            show_completed: false,
            ascii: false,
            max_age_seconds: 1800,
        },
    );

    assert!(local_out.active);
    assert!(bar_out.active);
    assert_eq!(local_out.state, PromptStateKind::Failed);
    assert_eq!(bar_out.state, PromptStateKind::Failed);
    assert!(local_out.failed);
    assert!(bar_out.failed);
}

#[test]
fn load_bar_prompt_covers_all_state_kinds_auth_fallback_staleness_cpu_and_extra_jobs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let cwd = tmp.path().join("proj");
    fs::create_dir_all(&cwd).expect("proj");
    let now = 1_700_000_500u64;

    let write_bar = |dir: &Path, value: serde_json::Value| {
        fs::create_dir_all(dir).expect("bar dir");
        fs::write(dir.join("prompt.json"), value.to_string()).expect("write prompt.json");
    };
    let opts_for = |dir: PathBuf, show_completed: bool, max_age_seconds: u64| PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Bar,
        bar_state_dir: Some(dir),
        show_completed,
        ascii: false,
        max_age_seconds,
    };

    // 1. Expired snapshot returns None when exceeding max_age_seconds.
    let expired_dir = tmp.path().join("bar-expired");
    write_bar(
        &expired_dir,
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": now - 500,
            "poll_interval_seconds": 30,
            "fleet_freshness": "live",
            "jobs": [{ "job_id": "1", "scheduler_state": "RUNNING", "terminal": false }]
        }),
    );
    assert!(load_bar_prompt(&cwd, now, &opts_for(expired_dir, false, 120)).is_none());

    // 2. NeedsAction, Degraded, Queued, Running (with CPU fallback & extra_jobs), Completed (show_completed), Failed.
    let cases: &[(&str, serde_json::Value, PromptStateKind, bool)] = &[
        (
            "failed",
            serde_json::json!({
                "job_id": "101", "scheduler_state": "FAILED", "terminal": true,
                "ended_in_failure": true, "attention": "action_required", "seen": false
            }),
            PromptStateKind::Failed,
            false,
        ),
        (
            "needs_action",
            serde_json::json!({
                "job_id": "102", "scheduler_state": "RUNNING", "terminal": false,
                "attention": "action_required", "freshness": "live"
            }),
            PromptStateKind::NeedsAction,
            false,
        ),
        (
            "degraded",
            serde_json::json!({
                "job_id": "103", "scheduler_state": "RUNNING", "terminal": false,
                "attention": "degraded", "freshness": "offline"
            }),
            PromptStateKind::Degraded,
            false,
        ),
        (
            "queued",
            serde_json::json!({
                "job_id": "104", "scheduler_state": "PENDING", "terminal": false,
                "attention": "healthy", "freshness": "live"
            }),
            PromptStateKind::Queued,
            false,
        ),
        (
            "running_cpu",
            serde_json::json!({
                "job_id": "105", "scheduler_state": "RUNNING", "terminal": false,
                "attention": "healthy", "freshness": "live",
                "telemetry": { "cpu_util_pct": 64.5 },
                "remote": "alice@gpu-cluster.edu",
                "observed_at_unix": now - 250
            }),
            PromptStateKind::Running,
            false,
        ),
        (
            "completed",
            serde_json::json!({
                "job_id": "106", "scheduler_state": "COMPLETED", "terminal": true,
                "attention": "completed", "freshness": "live", "seen": true
            }),
            PromptStateKind::Completed,
            true,
        ),
    ];

    for (label, job_json, expected_kind, show_completed) in cases {
        let dir = tmp.path().join(format!("bar-{label}"));
        write_bar(
            &dir,
            serde_json::json!({
                "schema_version": 1,
                "generated_at_unix": now - 10,
                "poll_interval_seconds": 30,
                "fleet_freshness": "live",
                "active_jobs": 3,
                "failed_unseen_jobs": 1,
                "total_jobs": 5,
                "jobs": [job_json],
                "sessions": []
            }),
        );
        let out = load_bar_prompt(&cwd, now, &opts_for(dir.clone(), *show_completed, 1800))
            .unwrap_or_else(|| panic!("expected Some for {label}"));
        assert_eq!(out.state, *expected_kind, "case {label}");
        if *label == "running_cpu" {
            assert_eq!(out.cpu_util_pct, Some(64.5));
            assert_eq!(out.gpu_util_pct, None);
            assert_eq!(out.cluster.as_deref(), Some("gpu-cluster.edu"));
            assert!(
                out.stale,
                "observed_at_unix older than stale floor should mark stale"
            );
            assert_eq!(out.freshness.as_deref(), Some("stale"));
            assert_eq!(out.extra_jobs, 3);
        }
        if *label == "completed" {
            assert_eq!(out.extra_jobs, 4);
            // With show_completed=false, completed job is hidden.
            assert!(load_bar_prompt(&cwd, now, &opts_for(dir, false, 1800)).is_none());
        }
        if *label == "degraded" {
            assert!(out.stale);
            assert_eq!(out.freshness.as_deref(), Some("offline"));
        }
    }

    // 3. AuthRequired fallback when no relevant jobs exist and a session requires 2FA.
    let auth_dir = tmp.path().join("bar-auth");
    write_bar(
        &auth_dir,
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": now - 20,
            "poll_interval_seconds": 30,
            "fleet_freshness": "auth_required",
            "jobs": [],
            "sessions": [{
                "profile": "",
                "login_host": "bob@login.hpc.org",
                "freshness": "auth_required"
            }]
        }),
    );
    let auth_out = load_bar_prompt(&cwd, now, &opts_for(auth_dir, false, 1800))
        .expect("auth_required session should surface");
    assert_eq!(auth_out.state, PromptStateKind::AuthRequired);
    assert_eq!(auth_out.cluster.as_deref(), Some("login.hpc.org"));
    assert!(auth_out.stale);
    assert_eq!(auth_out.freshness.as_deref(), Some("auth_required"));
}

#[test]
fn read_tail_string_parse_tail_f64_and_load_local_prompt_edge_cases() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let root = tmp.path();

    // read_tail_string: missing -> None, short -> full, long -> drops partial first line.
    assert!(read_tail_string(&root.join("missing"), 64).is_none());
    let short = root.join("short.txt");
    fs::write(&short, "line1\nline2\n").expect("short");
    assert_eq!(
        read_tail_string(&short, 64).as_deref(),
        Some("line1\nline2\n")
    );
    let long = root.join("long.txt");
    fs::write(&long, "aaaaaaaaaa\nbbbbbbbbbb\ncccc\n").expect("long");
    assert_eq!(read_tail_string(&long, 15).as_deref(), Some("cccc\n"));

    // parse_tail_f64: numbers, trimmed strings, negatives, NaN, invalid types.
    assert_eq!(parse_tail_f64(Some(&serde_json::json!(42.5))), Some(42.5));
    assert_eq!(parse_tail_f64(Some(&serde_json::json!(-1.0))), None);
    assert_eq!(
        parse_tail_f64(Some(&serde_json::json!(" 88.2 "))),
        Some(88.2)
    );
    assert_eq!(parse_tail_f64(Some(&serde_json::json!("-0.5"))), None);
    assert_eq!(parse_tail_f64(Some(&serde_json::json!("NaN"))), None);
    assert_eq!(parse_tail_f64(Some(&serde_json::json!("not-a-num"))), None);
    assert_eq!(parse_tail_f64(Some(&serde_json::json!(true))), None);
    assert_eq!(parse_tail_f64(None), None);

    // load_local_prompt: degraded running job + cpu.jsonl fallback + phase tracking.
    let proj = root.join("local-degraded");
    let job_dir = proj.join(".hpc-compose/71234");
    fs::create_dir_all(job_dir.join("metrics")).expect("metrics dir");
    let compose = proj.join("compose.yaml");
    fs::write(
        &compose,
        "name: local-deg\nservices:\n  app:\n    image: alpine\n",
    )
    .expect("compose");
    fs::write(
        proj.join(".hpc-compose/latest.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "71234",
            "submitted_at": 1_700_000_000u64,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("hpc-compose.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": job_dir.join("batch.out"),
            "service_logs": {}
        })
        .to_string(),
    )
    .expect("latest.json");
    fs::write(
        job_dir.join("state.json"),
        serde_json::json!({
            "job_status": "RUNNING",
            "job_started_at": 1_700_000_010u64,
            "services": [{ "service_name": "worker", "last_exit_code": 1 }]
        })
        .to_string(),
    )
    .expect("state.json");
    fs::write(
        job_dir.join("metrics/cpu.jsonl"),
        "{\"ts\":1700000050,\"cpu_util_pct\":\"55.0\"}\n",
    )
    .expect("cpu.jsonl");
    fs::write(
        job_dir.join("events.jsonl"),
        "{\"kind\":\"phase.entered\",\"phase\":\"eval\"}\n",
    )
    .expect("events.jsonl");

    let opts = PromptOptions {
        compose_file: Some(compose),
        format: PromptFormat::Text,
        source: PromptSource::Local,
        bar_state_dir: None,
        show_completed: false,
        ascii: false,
        max_age_seconds: 1800,
    };
    let out = load_local_prompt(&proj, 1_700_000_100, &opts).expect("local prompt");
    assert_eq!(out.state, PromptStateKind::Degraded);
    assert_eq!(out.cpu_util_pct, Some(55.0));
    assert_eq!(out.active_phase.as_deref(), Some("eval"));
    assert!(out.failed);
}

#[test]
fn render_prompt_segment_covers_all_formats_ascii_modes_states_and_stale_tags() {
    assert_eq!(
        render_prompt_segment(&PromptOutput::idle(), PromptFormat::Text, false),
        None
    );
    assert_eq!(format_short_prompt_age(45), "45s");
    assert_eq!(format_short_prompt_age(125), "2m");
    assert_eq!(format_short_prompt_age(7200), "2h");
    assert_eq!(format_short_prompt_age(200_000), "2d");

    let states = [
        PromptStateKind::Failed,
        PromptStateKind::NeedsAction,
        PromptStateKind::Degraded,
        PromptStateKind::Running,
        PromptStateKind::Queued,
        PromptStateKind::Completed,
        PromptStateKind::AuthRequired,
    ];
    let formats = [
        PromptFormat::Text,
        PromptFormat::Starship,
        PromptFormat::Tmux,
        PromptFormat::Json,
    ];

    for state in states {
        for ascii in [false, true] {
            for stale in [false, true] {
                let mut out = PromptOutput::idle();
                out.active = true;
                out.state = state;
                out.stale = stale;
                out.job_id = Some("42".to_string());
                out.cluster = Some("cluster-a".to_string());
                out.elapsed_seconds = Some(90);
                out.extra_jobs = 2;
                if state == PromptStateKind::Running {
                    out.cpu_util_pct = Some(50.0);
                    out.active_phase = Some("train".to_string());
                }
                if stale {
                    out.freshness = Some(match state {
                        PromptStateKind::AuthRequired => "auth_required".to_string(),
                        PromptStateKind::Degraded => "offline".to_string(),
                        _ => "stale".to_string(),
                    });
                    out.age_seconds = if state == PromptStateKind::Running {
                        Some(300)
                    } else {
                        None
                    };
                }
                for format in formats {
                    let rendered = render_prompt_segment(&out, format, ascii)
                        .expect("active state must render");
                    assert!(!rendered.is_empty());
                    if format == PromptFormat::Tmux {
                        assert!(rendered.starts_with("#[fg=") && rendered.ends_with("#[default]"));
                        if state != PromptStateKind::AuthRequired {
                            assert!(rendered.contains("##42"), "tmux escapes #: {rendered}");
                        }
                    }
                    if ascii && state == PromptStateKind::AuthRequired {
                        assert!(rendered.contains("K 2FA cluster-a"), "{rendered}");
                    }
                }
            }
        }
    }
}

#[test]
fn prompt_helpers_and_local_bar_edge_cases_cover_fallbacks_and_caps() {
    let tmp = tempfile::tempdir().expect("tmpdir");

    // 1. read_bounded_regular_file rejects directories, oversized files, and symlinks;
    //    read_tail_string rejects directories.
    assert!(read_bounded_regular_file(tmp.path(), 64).is_none());
    let big = tmp.path().join("big.txt");
    fs::write(&big, "1234567890").expect("write big");
    assert!(read_bounded_regular_file(&big, 5).is_none());
    assert!(read_tail_string(tmp.path(), 64).is_none());

    // 2. sanitize_prompt_token collapses control whitespace and repeated spaces.
    assert_eq!(
        sanitize_prompt_token("  foo\tbar\nbaz   qux\r\n"),
        "foo bar baz qux"
    );

    // 3. parse_tail_timestamp accepts numeric unix strings.
    assert_eq!(
        parse_tail_timestamp(Some("1700000123"), None),
        Some(1_700_000_123)
    );

    // 4. GPU/CPU/events tail readers tolerate blank lines, malformed JSON, phase exit,
    //    job.finished, and unknown event kinds.
    let gpu_file = tmp.path().join("gpu.jsonl");
    fs::write(&gpu_file, "\n  \n{\"ts\":100,\"utilization_gpu\":50}\n\n").expect("write gpu");
    assert_eq!(read_latest_gpu_util_pct(&gpu_file), Some((100, 50.0)));

    let cpu_file = tmp.path().join("cpu.jsonl");
    fs::write(&cpu_file, "\n  \n{\"ts\":200,\"cpu_util_pct\":42.5}\n\n").expect("write cpu");
    assert_eq!(read_latest_cpu_util_pct(&cpu_file), Some((200, 42.5)));

    let events_file = tmp.path().join("events.jsonl");
    fs::write(
        &events_file,
        concat!(
            "\n",
            "not-json\n",
            "{\"kind\":\"phase.entered\",\"phase\":\"prep\"}\n",
            "{\"kind\":\"phase.exited\",\"phase\":\"prep\"}\n",
            "{\"kind\":\"phase.entered\",\"phase\":\"train\"}\n",
            "{\"kind\":\"custom.note\",\"phase\":\"ignored\"}\n",
            "{\"kind\":\"job.finished\"}\n",
        ),
    )
    .expect("write events");
    assert_eq!(read_active_phase(&events_file), None);

    // 5. bar_job_rank fallback arms for unknown attention values + bar_job_relevant blank job_id.
    assert!(!bar_job_relevant(&CachedBarJob::default(), true));
    let running_unknown = CachedBarJob {
        job_id: "1".into(),
        attention: "mystery".into(),
        terminal: false,
        ..Default::default()
    };
    let failed_unknown = CachedBarJob {
        job_id: "2".into(),
        attention: "mystery".into(),
        terminal: true,
        ended_in_failure: Some(true),
        seen: true,
        ..Default::default()
    };
    let done_unknown = CachedBarJob {
        job_id: "3".into(),
        attention: "mystery".into(),
        terminal: true,
        ended_in_failure: Some(false),
        seen: true,
        ..Default::default()
    };
    assert_eq!(bar_job_rank(&running_unknown), 2);
    assert_eq!(bar_job_rank(&failed_unknown), 1);
    assert_eq!(bar_job_rank(&done_unknown), 0);

    // 6. Oversized snapshot.json (>8 MiB) warns and returns None (sparse file, zero blocks).
    let oversized_bar = tmp.path().join("oversized-bar");
    fs::create_dir_all(&oversized_bar).expect("mkdir bar");
    let sparse = File::create(oversized_bar.join(BAR_SNAPSHOT_FILE)).expect("create sparse");
    sparse
        .set_len(MAX_BAR_SNAPSHOT_FALLBACK_BYTES + 1)
        .expect("set_len");
    assert!(read_bar_cached_state(&oversized_bar).is_none());

    // 7. Local state.json default status labels (FAILED/COMPLETED/RUNNING), mtime freshness,
    //    and stale queued job without state.json.
    let local_root = tmp.path().join("local-job");
    write_local_job(&local_root, "7001", true, false);
    let state_path = local_root.join(".hpc-compose/7001/state.json");
    let base_opts = PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Local,
        bar_state_dir: None,
        show_completed: true,
        ascii: false,
        max_age_seconds: 1800,
    };

    // Running without job_status -> defaults to "RUNNING", mtime updates activity timestamp.
    let now = unix_timestamp_now() + 10;
    fs::write(
        &state_path,
        r#"{"job_started_at":1700000010,"services":[]}"#,
    )
    .expect("write running state");
    let running_out = build_prompt_output(&local_root, now, &base_opts);
    assert!(running_out.active);
    assert_eq!(running_out.scheduler_state.as_deref(), Some("RUNNING"));

    // Failed terminal without job_status -> defaults to "FAILED".
    fs::write(
        &state_path,
        format!(
            r#"{{"job_started_at":1700000010,"job_finished_at":{now},"job_exit_code":1,"services":[]}}"#
        ),
    )
    .expect("write failed state");
    let failed_out = build_prompt_output(&local_root, now, &base_opts);
    assert_eq!(failed_out.state, PromptStateKind::Failed);
    assert_eq!(failed_out.scheduler_state.as_deref(), Some("FAILED"));

    // Completed terminal without job_status -> defaults to "COMPLETED".
    fs::write(
        &state_path,
        format!(
            r#"{{"job_started_at":1700000010,"job_finished_at":{now},"job_exit_code":0,"services":[]}}"#
        ),
    )
    .expect("write completed state");
    let done_out = build_prompt_output(&local_root, now, &base_opts);
    assert_eq!(done_out.state, PromptStateKind::Completed);
    assert_eq!(done_out.scheduler_state.as_deref(), Some("COMPLETED"));

    // Missing state.json + submitted_at older than max_age_seconds -> idle.
    fs::remove_file(&state_path).expect("rm state");
    let stale_queued = build_prompt_output(&local_root, 1_700_010_000, &base_opts);
    assert!(!stale_queued.active);

    // 8. render_prompt_segment edge branches: active Idle -> None, AuthRequired without cluster,
    //    Running without job_id, and Starship with ColorPolicy::Never / Always.
    let mut active_idle = PromptOutput::idle();
    active_idle.active = true;
    assert_eq!(
        render_prompt_segment(&active_idle, PromptFormat::Text, false),
        None
    );

    let mut auth_no_cluster = PromptOutput::idle();
    auth_no_cluster.active = true;
    auth_no_cluster.state = PromptStateKind::AuthRequired;
    assert_eq!(
        render_prompt_segment(&auth_no_cluster, PromptFormat::Text, true).as_deref(),
        Some("K 2FA login")
    );

    let mut no_job_id = PromptOutput::idle();
    no_job_id.active = true;
    no_job_id.state = PromptStateKind::Running;
    assert_eq!(
        render_prompt_segment(&no_job_id, PromptFormat::Text, true).as_deref(),
        Some("* RUNNING")
    );

    let plain_starship = crate::term::with_test_color_policy(ColorPolicy::Never, || {
        render_prompt_segment(&no_job_id, PromptFormat::Starship, true)
    });
    assert_eq!(plain_starship.as_deref(), Some("* RUNNING"));
    let colored_starship = crate::term::with_test_color_policy(ColorPolicy::Always, || {
        render_prompt_segment(&no_job_id, PromptFormat::Starship, true)
    });
    assert_eq!(
        colored_starship.as_deref(),
        Some("\x1b[32m* RUNNING\x1b[0m")
    );

    // 9. prompt() entrypoint in Json and Text formats using isolated bar_state_dir.
    let bar_dir = tmp.path().join("bar-entry");
    fs::create_dir_all(&bar_dir).expect("mkdir bar entry");
    let bar_now = unix_timestamp_now();
    fs::write(
        bar_dir.join(BAR_PROMPT_DIGEST_FILE),
        serde_json::json!({
            "schema_version": 1,
            "generated_at_unix": bar_now,
            "poll_interval_seconds": 30,
            "jobs": [{
                "job_id": "8801",
                "scheduler_state": "RUNNING",
                "terminal": false,
                "attention": "healthy"
            }]
        })
        .to_string(),
    )
    .expect("write digest");
    prompt(PromptOptions {
        compose_file: None,
        format: PromptFormat::Json,
        source: PromptSource::Bar,
        bar_state_dir: Some(bar_dir.clone()),
        show_completed: false,
        ascii: true,
        max_age_seconds: 1800,
    })
    .expect("prompt json");
    prompt(PromptOptions {
        compose_file: None,
        format: PromptFormat::Text,
        source: PromptSource::Bar,
        bar_state_dir: Some(bar_dir),
        show_completed: false,
        ascii: true,
        max_age_seconds: 1800,
    })
    .expect("prompt text");
}

#[test]
fn resolve_bar_state_dir_respects_env_xdg_and_home_precedence() {
    struct EnvRestore {
        bar: Option<std::ffi::OsString>,
        xdg: Option<std::ffi::OsString>,
        home: Option<std::ffi::OsString>,
    }
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match self.bar.take() {
                    Some(v) => env::set_var(BAR_STATE_DIR_ENV, v),
                    None => env::remove_var(BAR_STATE_DIR_ENV),
                }
                match self.xdg.take() {
                    Some(v) => env::set_var("XDG_STATE_HOME", v),
                    None => env::remove_var("XDG_STATE_HOME"),
                }
                match self.home.take() {
                    Some(v) => env::set_var("HOME", v),
                    None => env::remove_var("HOME"),
                }
            }
        }
    }

    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore {
        bar: env::var_os(BAR_STATE_DIR_ENV),
        xdg: env::var_os("XDG_STATE_HOME"),
        home: env::var_os("HOME"),
    };

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::set_var(BAR_STATE_DIR_ENV, "/custom/bar-state");
        env::set_var("XDG_STATE_HOME", "/custom/xdg");
        env::set_var("HOME", "/custom/home");
    }
    assert_eq!(
        resolve_bar_state_dir(None),
        Some(PathBuf::from("/custom/bar-state"))
    );

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::remove_var(BAR_STATE_DIR_ENV);
    }
    assert_eq!(
        resolve_bar_state_dir(None),
        Some(PathBuf::from("/custom/xdg/hpc-compose-bar"))
    );

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        env::remove_var("XDG_STATE_HOME");
    }
    assert_eq!(
        resolve_bar_state_dir(None),
        Some(PathBuf::from("/custom/home/.local/state/hpc-compose-bar"))
    );
}
