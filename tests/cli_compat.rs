//! Backward-compatibility tracked-state corpus tests (`TST-10`) and scripted
//! fake-Slurm scheduler scenario tests (`TST-08`).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::support::{
    FakeSacctStep, FakeSlurmCluster, FakeSqueueStep, assert_failure, assert_success, run_cli,
    safe_cache_dir, stderr_text, stdout_text, write_compose, write_fake_enroot, write_fake_srun,
};

fn repo_root() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
}

fn snapshot_tree(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    fn walk(base: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, Vec<u8>>) {
        let mut entries = fs::read_dir(dir)
            .expect("read_dir")
            .map(|entry| entry.expect("entry").path())
            .collect::<Vec<_>>();
        entries.sort();
        for path in entries {
            let rel = path.strip_prefix(base).expect("strip prefix").to_path_buf();
            let meta = fs::symlink_metadata(&path).expect("symlink_metadata");
            if meta.is_dir() {
                walk(base, &path, out);
            } else {
                out.insert(rel, fs::read(&path).expect("read file"));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, root, &mut out);
    out
}

fn write_tracked_slurm_record(
    project_dir: &Path,
    compose_path: &Path,
    job_id: &str,
    submitted_at: u64,
    service_state_json: Option<Value>,
) {
    let jobs_dir = project_dir.join(".hpc-compose/jobs");
    let job_dir = project_dir.join(".hpc-compose").join(job_id);
    let logs_dir = job_dir.join("logs");
    fs::create_dir_all(&jobs_dir).expect("create jobs dir");
    fs::create_dir_all(&logs_dir).expect("create logs dir");
    let batch_log = logs_dir.join(format!("hpc-compose-{job_id}.out"));
    let app_log = logs_dir.join("app.log");
    fs::write(&batch_log, "batch log line\n").expect("write batch log");
    fs::write(&app_log, "app started\n").expect("write app log");

    let record = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": job_id,
        "submitted_at": submitted_at,
        "compose_file": compose_path,
        "submit_dir": project_dir,
        "script_path": project_dir.join("hpc-compose.sbatch"),
        "cache_dir": project_dir.join("cache"),
        "runtime_root": project_dir.join(".hpc-compose"),
        "batch_log": batch_log,
        "service_logs": {
            "app": app_log,
        },
        "requested_walltime": {
            "original": "00:10:00",
            "seconds": 600,
        },
    });
    let payload = serde_json::to_string_pretty(&record).expect("serialize record");
    fs::write(jobs_dir.join(format!("{job_id}.json")), &payload).expect("write job record");
    fs::write(project_dir.join(".hpc-compose/latest.json"), &payload).expect("write latest record");

    if let Some(state) = service_state_json {
        fs::write(
            job_dir.join("state.json"),
            serde_json::to_string_pretty(&state).expect("serialize state"),
        )
        .expect("write state.json");
    }
}

// ---------------------------------------------------------------------------
// TST-10: Backward-compatibility corpus of tracked `.hpc-compose/` state
// ---------------------------------------------------------------------------

#[test]
fn tracked_state_compat_corpus_loads_across_v04_and_v05_commands() {
    let compat_root = repo_root().join("tests/fixtures/compat");
    let scratch = tempfile::tempdir().expect("scratch tempdir");
    let cwd = scratch.path();

    let corpora = [("v0.4", "4001", "4002"), ("v0.5", "5001", "5002")];

    for (release, baseline_id, latest_id) in corpora {
        let archive_dir = compat_root.join(release);
        assert!(
            archive_dir.join(".hpc-compose/jobs").is_dir(),
            "missing frozen compat corpus for {release} at {}",
            archive_dir.display()
        );
        let before = snapshot_tree(&archive_dir);
        let archive_arg = archive_dir.to_str().expect("archive utf8");

        // 1. status (JSON + text) on both baseline and latest jobs
        for job_id in [baseline_id, latest_id] {
            let status_json = run_cli(
                cwd,
                &[
                    "--offline",
                    "status",
                    "--archive-root",
                    archive_arg,
                    "--job-id",
                    job_id,
                    "--format",
                    "json",
                ],
            );
            assert_success(&status_json);
            let parsed: Value =
                serde_json::from_slice(&status_json.stdout).expect("parse status json");
            assert_eq!(parsed["record"]["job_id"], job_id, "{release} status");
            assert_eq!(
                parsed["scheduler"]["state"], "COMPLETED",
                "{release} status"
            );

            let status_text = run_cli(
                cwd,
                &[
                    "--offline",
                    "status",
                    "--archive-root",
                    archive_arg,
                    "--job-id",
                    job_id,
                ],
            );
            assert_success(&status_text);
            assert!(
                stdout_text(&status_text).contains(job_id),
                "{release} status text should name job {job_id}"
            );
        }

        // 2. ps (JSON)
        let ps_out = run_cli(
            cwd,
            &[
                "--offline",
                "ps",
                "--archive-root",
                archive_arg,
                "--job-id",
                latest_id,
                "--format",
                "json",
            ],
        );
        assert_success(&ps_out);
        let ps_json: Value = serde_json::from_slice(&ps_out.stdout).expect("parse ps json");
        assert_eq!(ps_json["record"]["job_id"], latest_id, "{release} ps");
        assert!(
            ps_json["services"]
                .as_array()
                .is_some_and(|services| services.iter().any(|s| s["service_name"] == "trainer")),
            "{release} ps should expose tracked trainer service: {ps_json}"
        );

        // 3. jobs list (JSON)
        let jobs_out = run_cli(
            cwd,
            &[
                "--offline",
                "jobs",
                "list",
                "--archive-root",
                archive_arg,
                "--format",
                "json",
            ],
        );
        assert_success(&jobs_out);
        let jobs_json: Value =
            serde_json::from_slice(&jobs_out.stdout).expect("parse jobs list json");
        let job_ids: Vec<&str> = jobs_json["jobs"]
            .as_array()
            .expect("jobs array")
            .iter()
            .filter_map(|job| job["job_id"].as_str())
            .collect();
        assert!(
            job_ids.contains(&baseline_id) && job_ids.contains(&latest_id),
            "{release} jobs list should contain both {baseline_id} and {latest_id}, got {job_ids:?}"
        );

        // 4. stats --summary (JSON)
        let stats_out = run_cli(
            cwd,
            &[
                "--offline",
                "stats",
                "--archive-root",
                archive_arg,
                "--job-id",
                latest_id,
                "--summary",
                "--format",
                "json",
            ],
        );
        assert_success(&stats_out);
        let stats_json: Value =
            serde_json::from_slice(&stats_out.stdout).expect("parse stats json");
        assert_eq!(stats_json["record"]["job_id"], latest_id, "{release} stats");
        assert!(
            stats_json["sampler"]["gpu"]["nodes"]
                .as_array()
                .is_some_and(|nodes| !nodes.is_empty()),
            "{release} stats should parse archived gpu.jsonl telemetry: {stats_json}"
        );

        // 5. watch --export-cast (headless deterministic replay path)
        let cast_path = cwd.join(format!("{release}-{latest_id}.cast"));
        let cast_out = run_cli(
            cwd,
            &[
                "--offline",
                "watch",
                "--archive-root",
                archive_arg,
                "--job-id",
                latest_id,
                "--export-cast",
                cast_path.to_str().expect("cast path"),
                "--cast-speed",
                "20",
                "--cast-cols",
                "100",
                "--cast-rows",
                "28",
            ],
        );
        assert_success(&cast_out);
        let cast_body = fs::read_to_string(&cast_path).expect("read exported cast");
        let mut cast_lines = cast_body.lines();
        let header: Value = serde_json::from_str(cast_lines.next().expect("cast header line"))
            .expect("valid asciinema v2 header json");
        assert_eq!(header["version"], 2, "{release} cast version");
        assert!(
            cast_lines.count() >= 2,
            "{release} watch --export-cast should emit replay frames"
        );

        // 6. diff --jobs (including v1 x-slurm/x-env snapshot upgrade on v0.4)
        let pair = format!("{baseline_id},{latest_id}");
        let diff_out = run_cli(
            cwd,
            &[
                "--offline",
                "diff",
                "--archive-root",
                archive_arg,
                "--jobs",
                &pair,
                "--format",
                "json",
            ],
        );
        assert_success(&diff_out);
        let diff_json: Value = serde_json::from_slice(&diff_out.stdout).expect("parse diff json");
        let rows = diff_json["rows"].as_array().expect("diff rows");
        assert!(
            rows.iter().any(|row| row["path"] == "slurm.mem"),
            "{release} diff should upgrade and compare slurm.mem across {pair}: {diff_json}"
        );

        // Frozen compat fixtures must remain completely untouched by offline reads.
        assert_eq!(
            snapshot_tree(&archive_dir),
            before,
            "{release} compat corpus must stay read-only during offline replay"
        );
    }
}

// ---------------------------------------------------------------------------
// TST-08: Scripted FakeSlurmCluster runtime scenarios
// ---------------------------------------------------------------------------

#[test]
fn rejected_sbatch_submission_surfaces_slurm_reason_and_leaves_no_tracking_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path();
    let local_sqsh = tmpdir.path().join("app.sqsh");
    fs::write(&local_sqsh, "fake-sqsh").expect("write fake sqsh");

    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: rejected-submit
slurm:
  job_name: rejected-submit
  account: bad-acct
  partition: gpu
  time: "00:10:00"
  cache_dir: {}
services:
  app:
    image: {}
    command: ["true"]
"#,
            cache_dir.display(),
            local_sqsh.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .sbatch_reject(
            1,
            "sbatch: error: Batch job submission failed: Invalid account or account/partition combination specified",
        )
        .build();

    let output = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("compose"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
            "--sbatch-bin",
            cluster.sbatch_bin().to_str().expect("sbatch"),
        ],
    );
    assert_failure(&output);

    let err = stderr_text(&output);
    assert!(
        err.contains("Invalid account or account/partition combination specified"),
        "stderr should preserve Slurm's rejection reason:\n{err}"
    );
    assert!(
        err.contains("sacctmgr") && err.contains("sinfo"),
        "stderr should include actionable association discovery hints:\n{err}"
    );

    // No job record or latest pointer may exist after a rejected submission.
    assert!(
        !tmpdir.path().join(".hpc-compose/latest.json").exists(),
        "rejected submission must not write latest.json"
    );
    let jobs_dir = tmpdir.path().join(".hpc-compose/jobs");
    if jobs_dir.exists() {
        let recorded_jsons = fs::read_dir(&jobs_dir)
            .expect("read jobs dir")
            .filter_map(Result::ok)
            .filter(|e| e.path().extension().and_then(|s| s.to_str()) == Some("json"))
            .count();
        assert_eq!(
            recorded_jsons, 0,
            "rejected submission must not write any job record"
        );
    }

    let sbatch_calls = cluster.calls("sbatch");
    assert_eq!(
        sbatch_calls.len(),
        1,
        "sbatch should have been invoked once: {sbatch_calls:?}"
    );
}

#[test]
fn watch_recovers_when_slurmdbd_is_down_during_job_completion() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let job_id = "8801";
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix time")
        .as_secs();
    write_tracked_slurm_record(
        tmpdir.path(),
        &compose,
        job_id,
        now.saturating_sub(120),
        None,
    );

    // Watch poll 1: squeue=RUNNING, WatchSchedulerProbe calls sacct once (empty).
    // Watch poll 2: job left squeue (absent), sacct fails because slurmdbd is down ->
    //               reconcile enters WAITING_FOR_ACCOUNTING and keeps polling.
    // Watch poll 3: squeue absent, sacct recovers and reports COMPLETED -> watch exits 0.
    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .job_squeue_timeline(
            job_id,
            vec![
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::absent(),
                FakeSqueueStep::absent(),
            ],
        )
        .job_sacct_timeline(
            job_id,
            vec![
                FakeSacctStep::empty(),
                FakeSacctStep::error(
                    1,
                    "sacct: error: Problem talking to the database: Connection refused",
                ),
                FakeSacctStep::state("COMPLETED"),
            ],
        )
        .build();

    let output = run_cli(
        tmpdir.path(),
        &[
            "watch",
            "--watch-mode",
            "line",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            job_id,
            "--no-receipt",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("sacct"),
        ],
    );
    assert_success(&output);
    let out = stdout_text(&output);
    assert!(
        out.contains("RUNNING")
            && out.contains("WAITING_FOR_ACCOUNTING")
            && out.contains("COMPLETED"),
        "watch should transition RUNNING -> WAITING_FOR_ACCOUNTING -> COMPLETED across transient slurmdbd outage:\n{out}"
    );
    assert!(
        cluster.calls("sacct").len() >= 3,
        "sacct should have been retried across the outage: {:?}",
        cluster.calls("sacct")
    );
}

#[test]
fn status_and_accounting_handle_persistent_slurmdbd_outage_after_job_leaves_queue() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let job_id = "8802";
    // Older than the initial lookup grace window so status sees unknown/local-only.
    write_tracked_slurm_record(tmpdir.path(), &compose, job_id, 1_700_000_000, None);

    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .job_squeue_timeline(job_id, vec![FakeSqueueStep::absent()])
        .job_sacct_timeline(
            job_id,
            vec![FakeSacctStep::error(
                1,
                "sacct: error: Problem talking to the database: Connection refused",
            )],
        )
        .build();

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            job_id,
            "--format",
            "json",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("sacct"),
        ],
    );
    assert_success(&status);
    let status_json: Value = serde_json::from_slice(&status.stdout).expect("parse status json");
    assert_eq!(status_json["scheduler"]["state"], "unknown");
    assert_eq!(status_json["scheduler"]["source"], "local_only");

    // `stats --accounting` fails visibly and surfaces the slurmdbd outage reason.
    let stats_acct = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            job_id,
            "--accounting",
            "--format",
            "json",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("sacct"),
        ],
    );
    assert_failure(&stats_acct);
    let err_json: Value =
        serde_json::from_slice(&stats_acct.stderr).expect("parse stats accounting error json");
    let err_message = err_json["message"].as_str().unwrap_or("");
    assert!(
        err_message.contains("Problem talking to the database: Connection refused"),
        "stats --accounting should surface slurmdbd failure detail: {err_json}"
    );
}

#[test]
fn status_and_watch_exercise_preemption_and_requeue_timelines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");

    // Job 8810: step-by-step status timeline RUNNING -> PREEMPTED -> PENDING -> RUNNING -> COMPLETED.
    let status_job = "8810";
    write_tracked_slurm_record(tmpdir.path(), &compose, status_job, 1_700_000_000, None);

    // Job 8811: watch follows RUNNING -> REQUEUED -> PENDING -> RUNNING -> COMPLETED to exit 0.
    let watch_requeue_job = "8811";
    write_tracked_slurm_record(
        tmpdir.path(),
        &compose,
        watch_requeue_job,
        1_700_000_100,
        None,
    );

    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .job_squeue_timeline(
            status_job,
            vec![
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::state("PREEMPTED"),
                FakeSqueueStep::state("PENDING").with_reason("Priority"),
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::absent(),
            ],
        )
        .job_sacct_timeline(
            status_job,
            vec![
                FakeSacctStep::state("RUNNING"),
                FakeSacctStep::state("PREEMPTED"),
                FakeSacctStep::state("PENDING"),
                FakeSacctStep::state("RUNNING"),
                FakeSacctStep::state("COMPLETED"),
            ],
        )
        .job_squeue_timeline(
            watch_requeue_job,
            vec![
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::state("REQUEUED"),
                FakeSqueueStep::state("PENDING").with_reason("Resources"),
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::absent(),
            ],
        )
        .job_sacct_timeline(
            watch_requeue_job,
            vec![FakeSacctStep::empty(), FakeSacctStep::state("COMPLETED")],
        )
        .build();

    let expected_states = ["RUNNING", "PREEMPTED", "PENDING", "RUNNING", "COMPLETED"];
    for expected in expected_states {
        let out = run_cli(
            tmpdir.path(),
            &[
                "status",
                "-f",
                compose.to_str().expect("compose"),
                "--job-id",
                status_job,
                "--format",
                "json",
                "--squeue-bin",
                cluster.squeue_bin().to_str().expect("squeue"),
                "--sacct-bin",
                cluster.sacct_bin().to_str().expect("sacct"),
            ],
        );
        assert_success(&out);
        let parsed: Value = serde_json::from_slice(&out.stdout).expect("parse status json");
        assert_eq!(parsed["scheduler"]["state"], expected);
    }

    let watch = run_cli(
        tmpdir.path(),
        &[
            "watch",
            "--watch-mode",
            "line",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            watch_requeue_job,
            "--no-receipt",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("sacct"),
        ],
    );
    assert_success(&watch);
    let watch_out = stdout_text(&watch);
    for state in ["RUNNING", "REQUEUED", "PENDING", "COMPLETED"] {
        assert!(
            watch_out.contains(state),
            "watch should follow requeued job through {state}:\n{watch_out}"
        );
    }
}

#[test]
fn watch_and_status_follow_suspend_and_resume_to_completion() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    let job_id = "8820";
    write_tracked_slurm_record(tmpdir.path(), &compose, job_id, 1_700_000_000, None);

    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .job_squeue_timeline(
            job_id,
            vec![
                // First call: status checks SUSPENDED is non-terminal.
                FakeSqueueStep::state("SUSPENDED"),
                // Subsequent calls: watch follows RUNNING -> SUSPENDED -> RUNNING -> COMPLETED.
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::state("SUSPENDED"),
                FakeSqueueStep::state("RUNNING"),
                FakeSqueueStep::absent(),
            ],
        )
        .job_sacct_timeline(
            job_id,
            vec![
                FakeSacctStep::empty(),
                FakeSacctStep::empty(),
                FakeSacctStep::state("COMPLETED"),
            ],
        )
        .build();

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            job_id,
            "--format",
            "json",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("sacct"),
        ],
    );
    assert_success(&status);
    let status_json: Value = serde_json::from_slice(&status.stdout).expect("status json");
    assert_eq!(status_json["scheduler"]["state"], "SUSPENDED");
    assert_eq!(status_json["scheduler"]["terminal"], false);
    assert_eq!(status_json["scheduler"]["failed"], false);

    let watch = run_cli(
        tmpdir.path(),
        &[
            "watch",
            "--watch-mode",
            "line",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            job_id,
            "--no-receipt",
            "--squeue-bin",
            cluster.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            cluster.sacct_bin().to_str().expect("sacct"),
        ],
    );
    assert_success(&watch);
    let watch_out = stdout_text(&watch);
    assert!(
        watch_out.contains("RUNNING")
            && watch_out.contains("SUSPENDED")
            && watch_out.contains("COMPLETED"),
        "watch should continue across SUSPENDED -> RUNNING -> COMPLETED:\n{watch_out}"
    );
}

#[test]
fn batched_jobs_list_reads_distinct_per_job_states_from_scripted_slurm_cluster() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").expect("compose");
    write_tracked_slurm_record(tmpdir.path(), &compose, "8831", 1_700_000_000, None);
    write_tracked_slurm_record(tmpdir.path(), &compose, "8832", 1_700_000_100, None);

    let cluster = FakeSlurmCluster::builder(tmpdir.path())
        .job_squeue_timeline("8831", vec![FakeSqueueStep::state("SUSPENDED")])
        .job_squeue_timeline("8832", vec![FakeSqueueStep::absent()])
        .job_sacct_timeline("8832", vec![FakeSacctStep::state("CANCELLED by 1000")])
        .build();
    let settings = cluster.write_settings(tmpdir.path());

    let output = run_cli(
        tmpdir.path(),
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "jobs",
            "list",
            "--with-status",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let parsed: Value = serde_json::from_slice(&output.stdout).expect("parse jobs list json");
    let mut states = BTreeMap::new();
    for job in parsed["jobs"].as_array().expect("jobs array") {
        let id = job["job_id"].as_str().expect("job_id").to_string();
        let state = job["scheduler_state"]
            .as_str()
            .expect("scheduler_state")
            .to_string();
        states.insert(id, state);
    }
    assert_eq!(states.get("8831").map(String::as_str), Some("SUSPENDED"));
    assert_eq!(states.get("8832").map(String::as_str), Some("CANCELLED"));
    assert_eq!(
        cluster.calls("squeue").len(),
        1,
        "batched jobs list should issue a single squeue probe across both jobs"
    );
}
