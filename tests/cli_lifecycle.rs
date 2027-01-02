use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread;
use std::time::Duration;

use crate::support::*;
use hpc_compose::job::{
    SubmissionBackend, SubmissionKind, SubmissionRecordBuildOptions, build_submission_record,
    build_submission_record_with_backend_and_options, build_submission_record_with_options,
    latest_record_path_for, load_submission_record, state_path_for_record, write_submission_record,
};
use hpc_compose::render::log_file_name_for_service;
use serde_json::Value;

#[test]
fn status_array_merges_squeue_and_sacct_rows() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: array-demo
slurm:
  cache_dir: {}
  array: "7-8"
services:
  app:
    image: {}
    command: ["echo", "task"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let plan = runtime_plan(&compose);
    let record = build_submission_record_with_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("array.sbatch"),
        &plan,
        "12345",
        &SubmissionRecordBuildOptions {
            slurm_array: Some("7-8".into()),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let squeue = tmpdir.path().join("squeue-array");
    write_script(
        &squeue,
        r#"#!/bin/bash
set -euo pipefail
if [[ "$*" == *"--array"* ]]; then
  printf '12345_7|RUNNING|00:01:00|node01\n12345_8|PENDING|00:00:00|(Priority)\n'
else
  printf 'RUNNING|None|2026-04-06T10:05:00\n'
fi
"#,
    );
    let sacct = tmpdir.path().join("sacct-array");
    write_script(
        &sacct,
        r#"#!/bin/bash
set -euo pipefail
if [[ "$*" == *"--array"* ]]; then
  printf '12345_7|COMPLETED|0:0|60\n12345_8|FAILED|1:0|30\n'
else
  printf 'RUNNING|2026-04-06T10:00:00|2026-04-06T10:05:00|None\n'
fi
"#,
    );
    let output = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--array",
            "--job-id",
            "12345_7",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&output);
    let json: Value = serde_json::from_str(&stdout_text(&output)).expect("status json");
    assert_eq!(json["array"]["parent_job_id"], Value::from("12345"));
    assert_eq!(json["array"]["filtered_task_id"], Value::from(7));
    assert_eq!(json["array"]["tasks"].as_array().expect("tasks").len(), 1);
    assert_eq!(json["array"]["tasks"][0]["state"], Value::from("RUNNING"));
    assert_eq!(json["array"]["tasks"][0]["source"], Value::from("squeue"));
}
#[test]
fn status_and_stats_degrade_when_scheduler_commands_are_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: missing-tools
slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: ["echo", "task"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let missing_squeue = tmpdir.path().join("missing-squeue");
    let missing_sacct = tmpdir.path().join("missing-sacct");
    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            missing_squeue.to_str().expect("path"),
            "--sacct-bin",
            missing_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    assert!(stdout_text(&status).contains("not available"));

    let running_squeue = tmpdir.path().join("squeue-running");
    write_script(
        &running_squeue,
        "#!/bin/bash\nset -euo pipefail\nprintf 'RUNNING|None|2026-04-06T10:05:00\\n'\n",
    );
    let missing_sstat = tmpdir.path().join("missing-sstat");
    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            running_squeue.to_str().expect("path"),
            "--sacct-bin",
            missing_sacct.to_str().expect("path"),
            "--sstat-bin",
            missing_sstat.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    assert!(stdout_text(&stats).contains("sstat not available"));
}
#[test]
fn status_reads_scheduler_times_in_utc_when_the_caller_runs_in_another_time_zone() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: scheduler-time-zone
slurm:
  cache_dir: {}
  time: "01:00:00"
services:
  app:
    image: {}
    command: ["echo", "task"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    // Like the real tools, the fake scheduler prints times in the zone and
    // format its environment asks for: UTC with a trailing `Z` only when both
    // `TZ=UTC` and the ISO `SLURM_TIME_FORMAT` are set, otherwise the same
    // instants as zone-less local time at UTC+14.
    let zone_aware_times = r#"if [[ "${TZ:-}" == "UTC" && "${SLURM_TIME_FORMAT:-}" == "%Y-%m-%dT%H:%M:%SZ" ]]; then
  eligible='2026-04-10T11:00:00Z'
  start='2026-04-10T12:00:00Z'
else
  eligible='2026-04-11T01:00:00'
  start='2026-04-11T02:00:00'
fi
"#;
    let squeue_running = tmpdir.path().join("squeue-running");
    write_script(
        &squeue_running,
        &format!(
            "#!/bin/bash\nset -euo pipefail\n{zone_aware_times}printf 'RUNNING|None|%s\\n' \"$start\"\n"
        ),
    );
    let squeue_empty = tmpdir.path().join("squeue-empty");
    write_script(&squeue_empty, "#!/bin/bash\nexit 0\n");
    let sacct_running = tmpdir.path().join("sacct-running");
    write_script(
        &sacct_running,
        &format!(
            "#!/bin/bash\nset -euo pipefail\n{zone_aware_times}printf 'RUNNING|%s|%s|None\\n' \"$eligible\" \"$start\"\n"
        ),
    );

    // The start is read from squeue first, and from sacct when the job is not
    // in the queue listing; both go through the same pinned environment.
    for (squeue, expected_source) in [(&squeue_running, "squeue"), (&squeue_empty, "sacct")] {
        let status = run_cli_with_env(
            tmpdir.path(),
            &[
                "status",
                "-f",
                compose.to_str().expect("path"),
                "--format",
                "json",
                "--squeue-bin",
                squeue.to_str().expect("path"),
                "--sacct-bin",
                sacct_running.to_str().expect("path"),
            ],
            &[
                ("TZ", "Pacific/Kiritimati"),
                ("SLURM_TIME_FORMAT", "relative"),
            ],
        );
        assert_success(&status);
        let value: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
        assert_eq!(value["scheduler"]["state"], Value::from("RUNNING"));
        assert_eq!(value["scheduler"]["source"], Value::from(expected_source));
        assert_eq!(
            value["queue_diagnostics"]["start_time"],
            Value::from("2026-04-10T12:00:00Z"),
            "{expected_source} start time"
        );
        // 2026-04-10T12:00:00Z, not fourteen hours later.
        assert_eq!(
            value["job_started_at_unix"],
            Value::from(1_775_822_400_u64),
            "{expected_source} job start"
        );
    }
}
#[test]
fn status_and_stats_surface_idle_resource_watchdog_warning() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_image = tmpdir.path().join("image.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: watchdog-demo
slurm:
  cache_dir: {}
  metrics:
    interval: 60
  watchdog:
    grace_period: 1
    gpu:
      window: 120
      compute_below_pct: 2
      memory_resident_above_pct: 20
    cpu:
      window: 120
      compute_below_pct: 5
      memory_resident_above_pct: 20
services:
  app:
    image: {}
    command: ["python", "train.py"]
"#,
            cache_dir.display(),
            local_image.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);

    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_secs();
    let format_utc = |unix_secs: u64, with_z: bool| -> String {
        let days = (unix_secs / 86_400) as i64;
        let rem = unix_secs % 86_400;
        let hour = rem / 3_600;
        let minute = (rem % 3_600) / 60;
        let second = rem % 60;
        let z = days + 719_468;
        let era = z.div_euclid(146_097);
        let doe = (z - era * 146_097) as u64;
        let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
        let y = (yoe as i64) + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let day = doy - (153 * mp + 2) / 5 + 1;
        let month = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = y + i64::from(month <= 2);
        let suffix = if with_z { "Z" } else { "" };
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}{suffix}")
    };
    let start_slurm = format_utc(now_unix.saturating_sub(120), false);
    let t0_rfc3339 = format_utc(now_unix.saturating_sub(60), true);
    let t1_rfc3339 = format_utc(now_unix, true);

    let metrics_dir = tmpdir.path().join(".hpc-compose/12345/metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        metrics_dir.join("meta.json"),
        format!(
            r#"{{
  "interval_seconds": 60,
  "collectors": [
    {{"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"{t1_rfc3339}"}},
    {{"name":"cpu","enabled":true,"available":true,"note":null,"last_sampled_at":"{t1_rfc3339}"}},
    {{"name":"slurm","enabled":true,"available":true,"note":null,"last_sampled_at":"{t1_rfc3339}"}}
  ]
}}"#
        ),
    )
    .expect("meta");
    fs::write(
        metrics_dir.join("gpu.jsonl"),
        format!(
            "\
{{\"sampled_at\":\"{t0_rfc3339}\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"99\",\"memory_used_mib\":\"30000\",\"memory_total_mib\":\"40000\"}}\n\
{{\"sampled_at\":\"{t1_rfc3339}\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"0\",\"utilization_memory\":\"99\",\"memory_used_mib\":\"30000\",\"memory_total_mib\":\"40000\"}}\n"
        ),
    )
    .expect("gpu metrics");
    fs::write(
        metrics_dir.join("cpu.jsonl"),
        format!(
            "\
{{\"sampled_at\":\"{t0_rfc3339}\",\"node\":\"node01\",\"cpu_util_pct\":50.0,\"core_count\":8,\"loadavg_1m\":4.0}}\n\
{{\"sampled_at\":\"{t1_rfc3339}\",\"node\":\"node01\",\"cpu_util_pct\":50.0,\"core_count\":8,\"loadavg_1m\":4.0}}\n"
        ),
    )
    .expect("cpu metrics");
    fs::write(
        metrics_dir.join("slurm.jsonl"),
        format!(
            "\
{{\"sampled_at\":\"{t0_rfc3339}\",\"step_id\":\"12345.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:30\",\"ave_rss\":\"4000M\",\"max_rss\":\"4000M\",\"alloc_tres\":\"cpu=8,mem=64G,gres/gpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:30\"}}\n\
{{\"sampled_at\":\"{t1_rfc3339}\",\"step_id\":\"12345.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:30\",\"ave_rss\":\"4000M\",\"max_rss\":\"4000M\",\"alloc_tres\":\"cpu=8,mem=64G,gres/gpu=1\",\"tres_usage_in_ave\":\"cpu=00:00:30\"}}\n"
        ),
    )
    .expect("slurm metrics");

    let squeue_state = tmpdir.path().join("watchdog-squeue.state");
    fs::write(
        &squeue_state,
        format!("STATE=RUNNING\nREASON=None\nSTART={start_slurm}\n"),
    )
    .expect("squeue state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct_state = tmpdir.path().join("watchdog-sacct.state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("watchdog-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let status_json: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    assert_eq!(
        status_json["telemetry_coverage"][0]["coverage"]["scope"],
        Value::from("unknown")
    );
    assert_eq!(status_json["watchdog"]["status"], Value::from("warning"));
    assert!(
        status_json["watchdog"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("resident VRAM"))
    );
    let gpu = status_json["watchdog"]["observations"]
        .as_array()
        .expect("observations")
        .iter()
        .find(|item| item["resource"] == "gpu")
        .expect("gpu observation");
    assert_eq!(gpu["classification"], Value::from("resident_idle"));
    assert_eq!(gpu["memory_signal"], Value::from("gpu_memory_used_total"));

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
            "--sstat-bin",
            sstat.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let stats_stdout = stdout_text(&stats);
    assert!(stats_stdout.contains("Watchdog:"));
    assert!(stats_stdout.contains("gpu: resident_idle"));
    assert!(stats_stdout.contains("resident VRAM"));
    // The watchdog reads its thresholds from the submit-time config snapshot;
    // a snapshot that does not load back silently switches to the current spec.
    let stats_stderr = stderr_text(&stats);
    assert!(
        !stats_stdout.contains("snapshot unavailable")
            && !stats_stderr.contains("snapshot unavailable"),
        "watchdog fell back to the current spec:\nstdout:\n{stats_stdout}\nstderr:\n{stats_stderr}"
    );
}
#[test]
fn status_reports_malformed_submission_record_without_panicking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let local_image = tmpdir.path().join("local.sqsh");
    fs::write(&local_image, "sqsh").expect("image");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            local_image.display()
        ),
    );
    let latest = latest_record_path_for(&compose);
    fs::create_dir_all(latest.parent().expect("metadata dir")).expect("metadata dir");
    fs::write(&latest, "{ definitely not valid json\n").expect("malformed record");

    let status = run_cli(
        tmpdir.path(),
        &["status", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&status);
    let stderr = stderr_text(&status);
    assert!(stderr.contains("failed to parse"));
    assert!(!stderr.to_lowercase().contains("panicked"));
}
#[test]
fn status_and_logs_commands_use_submission_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let metadata = tmpdir.path().join(".hpc-compose/latest.json");
    assert!(metadata.exists());

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let log_path = log_dir.join(log_file_name_for_service("app"));
    fs::write(&log_path, "alpha\nbeta\n").expect("log");
    let batch_log = tmpdir
        .path()
        .join(".hpc-compose/logs/hpc-compose-12345.out");
    fs::create_dir_all(batch_log.parent().expect("batch log dir")).expect("batch log dir");
    fs::write(&batch_log, "batch-line\n").expect("batch log");
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("state dir");
    fs::write(&state_path, r#"{"job_status":"COMPLETED","services":[]}"#).expect("state json");

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let status_stdout = stdout_text(&status);
    let verdict = status_stdout.lines().next().unwrap_or_default();
    assert!(
        verdict.starts_with("Job 12345  ") && verdict.ends_with("COMPLETED  (sacct)"),
        "{status_stdout}"
    );
    assert!(status_stdout.contains("\nServices:\n"));
    assert!(status_stdout.contains("\nLogs:\n"));
    let lines = normalized_lines(&status_stdout);
    let log_row = |name: &str, path: &str| {
        lines
            .iter()
            .any(|line| line.starts_with(&format!("{name} {path} ")))
    };
    assert!(
        log_row("batch", ".hpc-compose/logs/hpc-compose-12345.out"),
        "{status_stdout}"
    );
    let app_log = format!(
        ".hpc-compose/12345/logs/{}",
        log_file_name_for_service("app")
    );
    assert!(log_row("app", &app_log), "{status_stdout}");
    // The first follow-up of a successful run is its receipt.
    assert!(
        status_stdout.contains("\nNext:\n  hpc-compose stats --receipt\n")
            || status_stdout.contains(" --receipt\n  hpc-compose logs"),
        "{status_stdout}"
    );
    // Paths and the script hash wait for `-v`.
    assert!(!status_stdout.contains("\nRuntime:\n"), "{status_stdout}");
    let detailed = run_cli(
        tmpdir.path(),
        &[
            "-v",
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&detailed);
    let detailed = stdout_text(&detailed);
    assert_eq!(
        kv_value(&detailed, "compose file").as_deref(),
        Some(compose.to_str().expect("path"))
    );
    assert!(
        detailed.contains(&log_path.display().to_string()),
        "{detailed}"
    );
    // A finished job shows no queue diagnostics.
    assert!(!status_stdout.contains("pending reason:"));
    assert!(!status_stdout.contains("eligible time:"));
    assert!(!status_stdout.contains("start time:"));
    assert!(status_stdout.contains("\nNext:\n"));

    // --quiet keeps the snapshot but drops the follow-up hints.
    let quiet_status = run_cli(
        tmpdir.path(),
        &[
            "--quiet",
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&quiet_status);
    let quiet_stdout = stdout_text(&quiet_status);
    assert!(quiet_stdout.starts_with("Job 12345  "), "{quiet_stdout}");
    assert!(!quiet_stdout.contains("Next:"), "{quiet_stdout}");

    let status_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_json);
    let value: Value = serde_json::from_str(&stdout_text(&status_json)).expect("status json");
    assert_eq!(value["record"]["job_id"], Value::from("12345"));
    assert_eq!(value["scheduler"]["state"], Value::from("COMPLETED"));
    assert!(value.get("verification").is_none());
    assert!(value.get("queue_diagnostics").is_none());
    let batch_log_value = value["record"]["batch_log"].as_str().unwrap_or_default();
    assert!(batch_log_value.contains("/.hpc-compose/logs/"));
    assert!(batch_log_value.ends_with("hpc-compose-12345.out"));

    let status_verify_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--verify",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_verify_json);
    let value: Value =
        serde_json::from_str(&stdout_text(&status_verify_json)).expect("status verify json");
    assert_eq!(value["verification"]["ok"], Value::from(true));
    assert_eq!(value["verification"]["errors"], Value::from(0));
    assert_eq!(value["verification"]["warnings"], Value::from(0));
    assert!(
        value["verification"]["checks"]
            .as_array()
            .expect("checks")
            .iter()
            .any(|check| check["id"] == "state-json-health" && check["status"] == "passed")
    );

    let logs = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--lines",
            "1",
        ],
    );
    assert_success(&logs);
    assert!(stdout_text(&logs).contains("[app] beta"));
}
#[test]
fn logs_command_filters_by_grep_and_coarse_since() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
services:
  api:
    image: python:3.11-slim
    command: python -c 'print("api")'
  worker:
    image: python:3.11-slim
    command: python -c 'print("worker")'
"#,
            cache_dir.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let api_log = log_dir.join(log_file_name_for_service("api"));
    fs::write(&api_log, "api ok\napi error\n").expect("api log");
    // `--since 1s` filters on file mtime; backdate `api` deterministically so
    // the test never sleeps on wall-clock resolution.
    fs::File::open(&api_log)
        .expect("open api log")
        .set_modified(std::time::SystemTime::now() - Duration::from_secs(5))
        .expect("backdate api log mtime");
    fs::write(
        log_dir.join(log_file_name_for_service("worker")),
        "worker error\nworker ok\n",
    )
    .expect("worker log");

    let grep = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--grep",
            "error",
            "--lines",
            "10",
        ],
    );
    assert_success(&grep);
    let grep_stdout = stdout_text(&grep);
    assert!(grep_stdout.contains("api (1 line)"), "{grep_stdout}");
    assert!(grep_stdout.contains("api error"), "{grep_stdout}");
    assert!(grep_stdout.contains("worker (1 line)"), "{grep_stdout}");
    assert!(grep_stdout.contains("worker error"), "{grep_stdout}");
    assert!(!grep_stdout.contains("api ok"));
    assert!(!grep_stdout.contains("worker ok"));

    let since = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--since",
            "1s",
            "--lines",
            "10",
        ],
    );
    assert_success(&since);
    let since_stdout = stdout_text(&since);
    assert!(!since_stdout.contains("api error"));
    assert!(since_stdout.contains("worker error"));

    let invalid = run_cli(
        tmpdir.path(),
        &["logs", "-f", compose.to_str().expect("path"), "--grep", "["],
    );
    assert_failure(&invalid);
    assert!(stderr_text(&invalid).contains("invalid --grep pattern"));
}
#[test]
fn status_uses_expected_scheduler_query_arguments() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue_log = tmpdir.path().join("squeue.argv");
    let sacct_log = tmpdir.path().join("sacct.argv");
    let squeue = write_fake_squeue_with_argv_log(tmpdir.path(), &squeue_state, &squeue_log);
    let sacct = write_fake_sacct_with_argv_log(tmpdir.path(), &sacct_state, &sacct_log);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);

    let squeue_argv = fs::read_to_string(squeue_log).expect("squeue argv");
    assert!(squeue_argv.contains("12345"));
    assert!(squeue_argv.contains("--format") || squeue_argv.contains("-o"));
    assert!(squeue_argv.contains("%T|%r|%S") || squeue_argv.contains("%T"));
    let sacct_argv = fs::read_to_string(sacct_log).expect("sacct argv");
    assert!(sacct_argv.contains("12345"));
    assert!(sacct_argv.contains("--format"));
    assert!(sacct_argv.contains("State"));
}
#[test]
fn status_reports_pending_queue_diagnostics_in_text_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("pending-squeue.state");
    let sacct_state = tmpdir.path().join("pending-sacct.state");
    fs::write(
        &squeue_state,
        "STATE=PENDING\nREASON=Priority\nSTART=2026-04-07T12:34:56\n",
    )
    .expect("squeue state");
    fs::write(
        &sacct_state,
        "STATE=PENDING\nELIGIBLE=2026-04-07T10:00:00\nSTART=Unknown\nREASON=Priority\n",
    )
    .expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let status_stdout = stdout_text(&status);
    let verdict = status_stdout.lines().next().unwrap_or_default();
    assert!(
        verdict.starts_with("Job 12345  ") && verdict.ends_with("PENDING  (squeue)"),
        "{status_stdout}"
    );
    assert!(status_stdout.contains("\nScheduler:\n"));
    assert_eq!(
        kv_value(&status_stdout, "pending reason").as_deref(),
        Some("Priority")
    );
    assert_eq!(
        kv_value(&status_stdout, "eligible time").as_deref(),
        Some("2026-04-07T10:00:00")
    );
    assert_eq!(
        kv_value(&status_stdout, "start time").as_deref(),
        Some("2026-04-07T12:34:56")
    );
    assert!(
        status_stdout.contains("\nLogs:  none yet\n"),
        "{status_stdout}"
    );

    let status_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_json);
    let value: Value = serde_json::from_str(&stdout_text(&status_json)).expect("status json");
    assert_eq!(value["scheduler"]["state"], Value::from("PENDING"));
    assert_eq!(
        value["queue_diagnostics"]["pending_reason"],
        Value::from("Priority")
    );
    assert_eq!(
        value["queue_diagnostics"]["eligible_time"],
        Value::from("2026-04-07T10:00:00")
    );
    assert_eq!(
        value["queue_diagnostics"]["start_time"],
        Value::from("2026-04-07T12:34:56")
    );
    assert!(
        value.get("job_started_at_unix").is_none(),
        "a pending job has not started; squeue's start time is only an estimate"
    );
    assert_eq!(value["record"]["job_id"], "12345");

    let status_verify_json = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--verify",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status_verify_json);
    let value: Value =
        serde_json::from_str(&stdout_text(&status_verify_json)).expect("status verify json");
    assert_eq!(value["verification"]["ok"], Value::from(true));
    assert_eq!(value["verification"]["warnings"], Value::from(0));
    let checks = value["verification"]["checks"].as_array().expect("checks");
    for check_id in ["state-json-health", "checkpoint-history", "log-presence"] {
        assert!(
            checks
                .iter()
                .any(|check| check["id"] == check_id && check["status"] == "skipped"),
            "expected {check_id} to be skipped: {checks:#?}"
        );
    }
}
#[test]
fn submit_cancel_and_watch_conflict_support_json_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let submit_json: Value = serde_json::from_str(&stdout_text(&submit)).expect("submit json");
    assert_eq!(submit_json["backend"], Value::from("slurm"));
    assert_eq!(submit_json["launched"], Value::from(false));
    assert_eq!(submit_json["submitted"], Value::from(true));
    assert_eq!(submit_json["job_id"], Value::from("12345"));
    assert_eq!(submit_json["tracking_persisted"], Value::from(true));
    assert!(
        submit_json["tracked_metadata_path"]
            .as_str()
            .unwrap_or_default()
            .ends_with(".hpc-compose/latest.json")
    );

    let conflict = run_cli(
        tmpdir.path(),
        &[
            "up",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_failure(&conflict);
    assert!(stderr_text(&conflict).contains("<--detach|--dry-run>"));

    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--format",
            "json",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    let cancel_json: Value = serde_json::from_str(&stdout_text(&cancel)).expect("cancel json");
    assert_eq!(cancel_json["job_id"], Value::from("12345"));
    assert_eq!(cancel_json["cancelled"], Value::from(true));
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "12345"
    );
}
#[test]
fn ps_command_reports_service_runtime_state_in_text_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("ps-squeue.state");
    let sacct_state = tmpdir.path().join("ps-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let log_path = log_dir.join(log_file_name_for_service("app"));
    fs::write(&log_path, "booting\nready\n").expect("log");
    fs::write(
        tmpdir.path().join(".hpc-compose/12345/state.json"),
        format!(
            r#"{{
  "services": [
    {{
      "service_name": "app",
      "step_name": "hpc-compose:app",
      "log_path": "{}",
      "launch_index": 0,
      "launcher_pid": 4242,
      "healthy": true,
      "readiness_configured": true,
      "failure_policy_mode": "restart_on_failure",
      "restart_count": 1,
      "max_restarts": 3
    }}
  ]
}}"#,
            log_path.display()
        ),
    )
    .expect("state");

    let ps = run_cli(
        tmpdir.path(),
        &[
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&ps);
    let ps_stdout = stdout_text(&ps);
    assert!(ps_stdout.starts_with("Job 12345  "), "{ps_stdout}");
    assert!(
        has_normalized_line(&ps_stdout, "SERVICE STEP PID READY STATUS RESTARTS EXIT"),
        "{ps_stdout}"
    );
    assert!(
        has_normalized_line(&ps_stdout, "app hpc-compose:app 4242 passed ready 1/3 -"),
        "{ps_stdout}"
    );
    // Per-service log paths are verbose-only; the log directory is always shown.
    assert!(!ps_stdout.contains(&log_path.display().to_string()));
    assert!(
        kv_value(&ps_stdout, "logs").is_some_and(|logs| logs.ends_with(".hpc-compose/12345/logs")),
        "{ps_stdout}"
    );

    let verbose_ps = run_cli(
        tmpdir.path(),
        &[
            "--verbose",
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&verbose_ps);
    let verbose_stdout = stdout_text(&verbose_ps);
    assert!(
        has_normalized_line(
            &verbose_stdout,
            "SERVICE STEP PID READY STATUS RESTARTS EXIT LOG"
        ),
        "{verbose_stdout}"
    );
    assert!(verbose_stdout.contains(&log_path.display().to_string()));

    let ps_json = run_cli(
        tmpdir.path(),
        &[
            "ps",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&ps_json);
    let value: Value = serde_json::from_str(&stdout_text(&ps_json)).expect("ps json");
    let app = value["services"].as_array().expect("services")[0].clone();
    assert_eq!(app["step_name"], Value::from("hpc-compose:app"));
    assert_eq!(app["launcher_pid"], Value::from(4242));
    assert_eq!(app["healthy"], Value::from(true));
    assert_eq!(app["restart_count"], Value::from(1));
    assert_eq!(app["status"], Value::from("ready"));
}
#[test]
fn cancel_uses_tracked_or_explicit_job_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let cancel_latest = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel_latest);
    assert!(stdout_text(&cancel_latest).contains("cancelled job: 12345"));

    let cancel_explicit = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "67890",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel_explicit);
    assert!(stdout_text(&cancel_explicit).contains("cancelled job: 67890"));

    let log = fs::read_to_string(scancel_log).expect("scancel log");
    assert!(log.contains("12345"));
    assert!(log.contains("67890"));
}
#[test]
fn cancel_preserves_scancel_stdout_order_json_field_and_error_precedence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let scancel = tmpdir.path().join("scancel-with-stdout");
    write_script(
        &scancel,
        r#"#!/bin/bash
set -euo pipefail
printf 'scheduler accepted %s\n' "$1"
"#,
    );

    let text = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "701",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&text);
    assert_eq!(
        stdout_text(&text),
        "scheduler accepted 701\ncancelled job: 701\nnote: no tracked metadata was found for job 701\n"
    );

    let json = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "702",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&json);
    assert_eq!(
        stdout_text(&json),
        r#"{
  "schema_version": 1,
  "job_id": "702",
  "cancelled": true,
  "command_stdout": "scheduler accepted 702",
  "tracking_removed": false
}
"#
    );

    let failing_scancel = tmpdir.path().join("scancel-with-both-error-streams");
    write_script(
        &failing_scancel,
        r#"#!/bin/bash
set -euo pipefail
printf 'stdout fallback for %s\n' "$1"
printf 'stderr preferred for %s\n' "$1" >&2
exit 17
"#,
    );
    for (job_id, format_args) in [("703", &[][..]), ("704", &["--format", "json"][..])] {
        let mut args = vec![
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            job_id,
            "--yes",
            "--scancel-bin",
            failing_scancel.to_str().expect("path"),
        ];
        args.extend_from_slice(format_args);
        let failed = run_cli(tmpdir.path(), &args);
        assert_failure(&failed);
        assert!(stdout_text(&failed).is_empty());
        let stderr = stderr_text(&failed);
        assert!(
            stderr.contains(&format!(
                "scancel failed for job {job_id}: stderr preferred for {job_id}"
            )),
            "stderr must win when scancel writes both streams: {stderr}"
        );
        assert!(
            !stderr.contains(&format!("stdout fallback for {job_id}")),
            "stdout must be ignored when stderr is non-empty: {stderr}"
        );
    }
}
#[test]
fn cancel_reports_missing_record_and_scancel_failure() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let missing = run_cli(
        tmpdir.path(),
        &["cancel", "-f", compose.to_str().expect("path"), "--yes"],
    );
    assert_failure(&missing);
    assert!(stderr_text(&missing).contains("no tracked job for "));

    let scancel_log = tmpdir.path().join("scancel-fail.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, false);
    let failed = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "42",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    assert!(stderr_text(&failed).contains("scancel failed for job 42"));
    assert!(stderr_text(&failed).contains("permission denied"));
}
#[test]
fn down_command_cancels_and_removes_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    assert!(tmpdir.path().join(".hpc-compose/latest.json").exists());
    assert!(tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());

    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&down);
    let payload: Value = serde_json::from_str(&stdout_text(&down)).expect("down json");
    assert_eq!(payload["job_id"], Value::from("12345"));
    assert_eq!(payload["cancelled"], Value::from(true));
    assert_eq!(payload["tracking_removed"], Value::from(true));
    assert!(
        fs::read_to_string(scancel_log)
            .expect("scancel log")
            .contains("12345")
    );
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
    assert!(!tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());
}
#[test]
fn down_removes_tracking_when_slurm_no_longer_knows_the_job_but_keeps_it_on_real_errors() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    assert!(record.exists());
    let down_with = |scancel: &Path| {
        run_cli(
            tmpdir.path(),
            &[
                "down",
                "-f",
                compose.to_str().expect("path"),
                "--yes",
                "--scancel-bin",
                scancel.to_str().expect("path"),
            ],
        )
    };

    // A permission/auth failure is a real error: down fails and the record
    // stays so the user can retry.
    let denied = tmpdir.path().join("scancel-denied");
    write_script(
        &denied,
        "#!/bin/bash\necho 'scancel: error: Kill job error on job id 12345: Access/permission denied' >&2\nexit 1\n",
    );
    let failed = down_with(&denied);
    assert_failure(&failed);
    assert!(
        stderr_text(&failed).contains("permission denied"),
        "{}",
        stderr_text(&failed)
    );
    assert!(
        record.exists(),
        "a failed teardown must keep the tracking record"
    );

    // Slurm already forgot the job (it finished or was purged): down says
    // so and still removes the tracked metadata.
    let gone = tmpdir.path().join("scancel-gone");
    write_script(
        &gone,
        "#!/bin/bash\necho 'scancel: error: Kill job error on job id 12345: Invalid job id specified' >&2\nexit 1\n",
    );
    let removed = down_with(&gone);
    assert_success(&removed);
    let stderr = stderr_text(&removed);
    assert!(
        stderr.contains("Slurm no longer tracks job 12345"),
        "{stderr}"
    );
    assert!(!record.exists(), "teardown must remove the stale record");
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
}
#[test]
fn cancel_without_job_id_targets_newest_run_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let mut main_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("main.sbatch"),
        &plan,
        "11111",
    )
    .expect("main record");
    main_record.submitted_at = 10;
    write_submission_record(&main_record).expect("write main");

    let mut run_record = build_submission_record_with_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("run.sbatch"),
        &plan,
        "22222",
        &SubmissionRecordBuildOptions {
            kind: SubmissionKind::Run,
            service_name: Some("app".into()),
            command_override: Some(vec!["/bin/true".into()]),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("run record");
    run_record.submitted_at = 11;
    write_submission_record(&run_record).expect("write run");

    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "22222"
    );
}
#[test]
fn cancel_explicit_untracked_job_json_reports_no_tracking_removed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let output = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "99999",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("cancel json");
    assert_eq!(payload["job_id"], Value::from("99999"));
    assert_eq!(payload["cancelled"], Value::from(true));
    assert_eq!(payload["tracking_removed"], Value::from(false));
    assert_eq!(
        fs::read_to_string(scancel_log).expect("scancel log").trim(),
        "99999"
    );
}
#[test]
fn down_local_record_without_state_reports_not_running_and_removes_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let mut record = build_submission_record_with_backend_and_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("local.sh"),
        &plan,
        "local-missing-state",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    record.submitted_at = 1;
    write_submission_record(&record).expect("write record");
    assert!(
        tmpdir
            .path()
            .join(".hpc-compose/jobs/local-missing-state.json")
            .exists()
    );
    assert!(!state_path_for_record(&record).exists());

    let output = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "local-missing-state",
            "--yes",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("down json");
    assert_eq!(payload["job_id"], Value::from("local-missing-state"));
    assert_eq!(payload["cancelled"], Value::from(false));
    assert_eq!(payload["tracking_removed"], Value::from(true));
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/jobs/local-missing-state.json")
            .exists()
    );
}
#[test]
fn down_local_record_with_stale_pid_reports_not_running_and_removes_tracking() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let mut record = build_submission_record_with_backend_and_options(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("local.sh"),
        &plan,
        "local-stale-pid",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record");
    record.submitted_at = 1;
    write_submission_record(&record).expect("write record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("state dir");
    fs::write(&state_path, r#"{"supervisor_pid":999999999}"#).expect("state");

    let output = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "local-stale-pid",
            "--yes",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("down json");
    assert_eq!(payload["job_id"], Value::from("local-stale-pid"));
    assert_eq!(payload["cancelled"], Value::from(false));
    assert_eq!(payload["tracking_removed"], Value::from(true));
    assert!(
        !tmpdir
            .path()
            .join(".hpc-compose/jobs/local-stale-pid.json")
            .exists()
    );
}
#[test]
fn tracked_job_resolution_rejects_duplicate_job_ids_without_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for project in ["alpha", "beta"] {
        let project_dir = tmpdir.path().join(project);
        fs::create_dir_all(&project_dir).expect("project dir");
        let cache_dir = project_dir.join("cache");
        let compose = write_prepare_compose(&project_dir, &cache_dir);
        let plan = runtime_plan(&compose);
        let mut record = build_submission_record(
            &compose,
            &project_dir,
            &project_dir.join("job.sbatch"),
            &plan,
            "424242",
        )
        .expect("record");
        record.submitted_at = if project == "alpha" { 1 } else { 2 };
        write_submission_record(&record).expect("write record");
    }

    let status = run_cli(
        tmpdir.path(),
        &["status", "--job-id", "424242", "--format", "json"],
    );
    assert_failure(&status);
    let stderr = stderr_text(&status);
    assert!(stderr.contains("multiple tracked submissions with job id '424242'"));
    assert!(stderr.contains("disambiguate"), "stderr:\n{stderr}");
}
#[test]
fn status_explicit_job_id_prefers_current_compose_record_over_repo_duplicate() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let mut current_compose = None;
    for project in ["alpha", "beta"] {
        let project_dir = tmpdir.path().join(project);
        fs::create_dir_all(&project_dir).expect("project dir");
        let cache_dir = project_dir.join("cache");
        let compose = write_prepare_compose(&project_dir, &cache_dir);
        let plan = runtime_plan(&compose);
        let mut record = build_submission_record(
            &compose,
            &project_dir,
            &project_dir.join("job.sbatch"),
            &plan,
            "424242",
        )
        .expect("record");
        record.submitted_at = if project == "alpha" { 1 } else { 2 };
        write_submission_record(&record).expect("write record");
        if project == "alpha" {
            current_compose = Some(compose);
        }
    }
    let compose = current_compose.expect("current compose");
    let squeue_state = tmpdir.path().join("squeue.state");
    let sacct_state = tmpdir.path().join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let status = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "424242",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&status);
    let payload: Value = serde_json::from_str(&stdout_text(&status)).expect("status json");
    assert_eq!(payload["record"]["job_id"], Value::from("424242"));
    assert_eq!(
        payload["record"]["compose_file"],
        Value::from(compose.display().to_string())
    );
    assert_eq!(payload["scheduler"]["state"], Value::from("COMPLETED"));
}
#[test]
fn status_duplicate_job_id_without_file_reports_disambiguation() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    for project in ["alpha", "beta"] {
        let project_dir = tmpdir.path().join(project);
        fs::create_dir_all(&project_dir).expect("project dir");
        let cache_dir = project_dir.join("cache");
        let compose = write_prepare_compose(&project_dir, &cache_dir);
        let plan = runtime_plan(&compose);
        let mut record = build_submission_record(
            &compose,
            &project_dir,
            &project_dir.join("job.sbatch"),
            &plan,
            "525252",
        )
        .expect("record");
        record.submitted_at = if project == "alpha" { 1 } else { 2 };
        write_submission_record(&record).expect("write record");
    }

    let status = run_cli(
        tmpdir.path(),
        &["status", "--job-id", "525252", "--format", "json"],
    );
    assert_failure(&status);
    let stderr = stderr_text(&status);
    assert!(stderr.contains("multiple tracked submissions with job id '525252'"));
    assert!(stderr.contains("disambiguate"), "stderr:\n{stderr}");
}
#[test]
fn down_with_purge_cache_requires_tracked_artifact_snapshot() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");

    if let Some(parent) = plan.ordered_services[0].runtime_image.parent() {
        fs::create_dir_all(parent).expect("runtime image dir");
    }
    fs::write(&plan.ordered_services[0].runtime_image, "runtime").expect("runtime image");

    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    let cancel = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--purge-cache",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_failure(&cancel);
    assert!(
        stderr_text(&cancel).contains("refusing --purge-cache"),
        "stderr:\n{}",
        stderr_text(&cancel)
    );
    assert!(plan.ordered_services[0].runtime_image.exists());
    assert!(
        !scancel_log.exists()
            || fs::read_to_string(&scancel_log)
                .expect("scancel log")
                .trim()
                .is_empty()
    );
}
#[test]
fn status_reports_missing_record_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let status = run_cli(
        tmpdir.path(),
        &["status", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&status);
    assert!(stderr_text(&status).contains("no tracked job for "));
}
#[test]
fn debug_reports_missing_and_failed_tracked_runs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let missing = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&missing);
    let missing_payload: Value =
        serde_json::from_str(&stdout_text(&missing)).expect("debug missing json");
    assert_eq!(missing_payload["tracked"], Value::from(false));
    assert!(
        missing_payload["recommendation"]
            .as_str()
            .unwrap_or_default()
            .contains("hpc-compose plan")
    );

    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    fs::write(
        log_dir.join(log_file_name_for_service("app")),
        "service start\nservice boom\n",
    )
    .expect("service log");
    let batch_log = tmpdir
        .path()
        .join(".hpc-compose/logs/hpc-compose-12345.out");
    fs::create_dir_all(batch_log.parent().expect("batch log dir")).expect("batch log dir");
    fs::write(&batch_log, "batch fail\n").expect("batch log");

    let squeue_state = tmpdir.path().join("debug-squeue.state");
    let sacct_state = tmpdir.path().join("debug-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "FAILED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let debug = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "-f",
            compose.to_str().expect("path"),
            "--lines",
            "1",
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&debug);
    let debug_stdout = stdout_text(&debug);
    assert!(debug_stdout.starts_with("Verdict: "), "{debug_stdout}");
    assert!(debug_stdout.contains("FAILED"), "{debug_stdout}");
    assert!(debug_stdout.contains("batch log: "), "{debug_stdout}");
    assert!(debug_stdout.contains("batch fail"));
    assert!(debug_stdout.contains("app log: "), "{debug_stdout}");

    // Once the state names the failed service, its error leads, each fact is
    // stated once, and the advice points at that service.
    fs::write(
        log_dir.join(log_file_name_for_service("app")),
        "step 12\nTraceback (most recent call last):\n  File \"train.py\", line 88\ntorch.OutOfMemoryError: CUDA out of memory.\n",
    )
    .expect("service log");
    fs::write(
        log_dir.parent().expect("job dir").join("state.json"),
        r#"{"job_status":"FAILED","job_exit_code":1,"services":[{"service_name":"app","step_name":"hpc-compose:app","log_path":"/unused","status":"failed","last_exit_code":1}]}"#,
    )
    .expect("state");
    let scheduler = [
        "--squeue-bin",
        squeue.to_str().expect("path"),
        "--sacct-bin",
        sacct.to_str().expect("path"),
    ];
    let run = |command: &[&str]| {
        let output = run_cli(tmpdir.path(), &[command, &scheduler].concat());
        assert_success(&output);
        stdout_text(&output)
    };
    let text = run(&["debug"]);
    assert_eq!(
        text.lines().next(),
        Some(
            "Verdict: service 'app' failed (exit 1); log: torch.OutOfMemoryError: CUDA out of memory."
        ),
        "{text}"
    );
    for once in [
        "likely cause: the GPU ran out of memory",
        "  fix: ",
        "  next command: ",
    ] {
        assert_eq!(text.matches(once).count(), 1, "{once}\n{text}");
    }
    assert!(text.contains(" --service app"), "{text}");
    assert!(!text.contains("--preflight"), "{text}");
    let status = run(&["status"]);
    assert!(
        status.contains("\nNext:\n  hpc-compose debug\n"),
        "{status}"
    );
    assert!(debug_stdout.contains("service boom"));
    assert!(debug_stdout.contains("hpc-compose debug"));
    assert!(debug_stdout.contains("--preflight"));
}
#[test]
fn debug_preflight_includes_findings_and_fails_on_preflight_error() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing_image = tmpdir.path().join("missing.sqsh");
    let compose = write_compose(
        tmpdir.path(),
        "compose.yaml",
        &format!(
            r#"
services:
  app:
    image: {}
    command: /bin/true
"#,
            missing_image.display()
        ),
    );

    let output = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "--preflight",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_failure(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("debug json");
    assert_eq!(payload["tracked"], Value::from(false));
    assert!(payload["preflight"].is_object());
    assert!(stderr_text(&output).contains("preflight failed"));
}
#[test]
fn debug_job_id_uses_resolved_record_compose_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let nested = tmpdir.path().join("nested");
    fs::create_dir_all(&nested).expect("nested dir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(&nested, &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let squeue_state = tmpdir.path().join("debug-resolved-squeue.state");
    let sacct_state = tmpdir.path().join("debug-resolved-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let debug = run_cli(
        tmpdir.path(),
        &[
            "debug",
            "--job-id",
            "12345",
            "--preflight",
            "--format",
            "json",
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&debug);
    let payload: Value = serde_json::from_str(&stdout_text(&debug)).expect("debug json");
    assert_eq!(payload["tracked"], Value::from(true));
    assert_eq!(
        payload["compose_file"],
        Value::from(compose.display().to_string())
    );
    assert_eq!(payload["job_id"], Value::from("12345"));
    assert!(payload["preflight"].is_object());
}
#[test]
fn logs_follow_streams_appended_lines() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let log_path = log_dir.join(log_file_name_for_service("app"));
    fs::write(&log_path, "start\n").expect("log");

    let mut child = Command::new(bin_path())
        .current_dir(tmpdir.path())
        .args([
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--service",
            "app",
            "--follow",
            "--grep",
            "follow",
            "--lines",
            "1",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn logs");

    let child_stdout = child.stdout.take().expect("logs stdout");
    let (tx, rx) = std::sync::mpsc::channel();
    let reader = thread::spawn(move || {
        use std::io::BufRead;
        let mut collected = String::new();
        for line in std::io::BufReader::new(child_stdout).lines() {
            let Ok(line) = line else {
                break;
            };
            collected.push_str(&line);
            collected.push('\n');
            if line.contains("[app] follow-line") {
                let _ = tx.send(());
                break;
            }
        }
        collected
    });

    thread::sleep(Duration::from_millis(80));
    let mut file = OpenOptions::new()
        .append(true)
        .open(&log_path)
        .expect("open log");
    writeln!(file, "ignored-line").expect("append ignored");
    writeln!(file, "follow-line").expect("append");
    file.flush().expect("flush");
    rx.recv_timeout(Duration::from_secs(5))
        .expect("logs --follow should emit follow-line within 5s");
    let _ = child.kill();
    let _ = child.wait();
    let stdout = reader.join().expect("join logs reader");
    assert!(stdout.contains("[app] follow-line"));
    assert!(!stdout.contains("ignored-line"));
}
#[test]
fn down_auto_exports_tracked_artifacts_before_teardown() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let manifest = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/manifest.json");
    assert!(
        manifest.exists(),
        "artifact manifest should exist after submit"
    );
    let export_dir = tmpdir.path().join("results/12345");
    assert!(
        !export_dir.exists(),
        "artifacts must not be exported until teardown"
    );

    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down);
    // The runtime root (and its collected payload) is reaped, but auto-export ran
    // first, so results survive in the configured export_dir.
    assert!(
        export_dir.exists()
            && fs::read_dir(&export_dir)
                .map(|mut entries| entries.next().is_some())
                .unwrap_or(false),
        "down should auto-export tracked artifacts before teardown"
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/12345").exists(),
        "down should reap the runtime root after exporting"
    );
}
#[test]
fn down_no_export_skips_artifact_export() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let export_dir = tmpdir.path().join("results/12345");

    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--yes",
            "--no-export",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down);
    assert!(
        !export_dir.exists(),
        "down --no-export must not export artifacts"
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/12345").exists(),
        "down --no-export should still reap the runtime root"
    );
}
#[test]
fn artifacts_command_exports_collected_metrics_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let tracked_manifest = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/manifest.json");
    assert!(tracked_manifest.exists(), "artifact manifest should exist");
    let tracked_manifest_value: Value =
        serde_json::from_str(&fs::read_to_string(&tracked_manifest).expect("manifest"))
            .expect("manifest json");
    assert_eq!(
        tracked_manifest_value["job_outcome"],
        Value::from("success")
    );
    assert!(
        tracked_manifest_value["copied_relative_paths"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item.as_str() == Some("metrics/meta.json"))
    );
    assert!(
        tracked_manifest_value["warnings"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .contains("did not match any paths"))
    );

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--job-id",
            "12345",
        ],
    );
    assert_success(&artifacts);
    let value: Value = serde_json::from_str(&stdout_text(&artifacts)).expect("artifacts json");
    assert!(
        value["export_dir"]
            .as_str()
            .unwrap_or_default()
            .ends_with("/results/12345")
    );
    assert!(
        value["exported_paths"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .ends_with("/results/12345/metrics/meta.json"))
    );
    assert_eq!(
        fs::read_to_string(tmpdir.path().join("results/12345/metrics/meta.json"))
            .expect("exported"),
        fs::read_to_string(
            tmpdir
                .path()
                .join(".hpc-compose/12345/artifacts/payload/metrics/meta.json")
        )
        .expect("payload")
    );

    fs::remove_file(
        tmpdir
            .path()
            .join(".hpc-compose/12345/artifacts/payload/metrics/meta.json"),
    )
    .expect("remove payload");
    let warning_artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--job-id",
            "12345",
        ],
    );
    assert_success(&warning_artifacts);
    let warning_value: Value =
        serde_json::from_str(&stdout_text(&warning_artifacts)).expect("warning artifacts json");
    assert!(
        warning_value["warnings"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .contains("collected payload path"))
    );
}
#[test]
fn artifact_collection_handles_overlapping_paths_without_nested_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    fs::create_dir_all(tmpdir.path().join("app")).expect("app dir");
    fs::write(tmpdir.path().join("app/main.py"), "print('hello')\n").expect("main.py");
    let compose = write_compose(
        tmpdir.path(),
        "compose-artifacts-overlap.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  artifacts:
    collect: always
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/logs/app.log
      - /hpc-compose/job/logs
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - main.py
"#,
            cache_dir.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let payload_root = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/payload/logs");
    assert!(payload_root.join("app.log").exists());
    assert!(!payload_root.join("logs/app.log").exists());

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
        ],
    );
    assert_success(&artifacts);
    assert!(tmpdir.path().join("results/12345/logs/app.log").exists());
    assert!(
        !tmpdir
            .path()
            .join("results/12345/logs/logs/app.log")
            .exists()
    );
}
#[test]
fn artifacts_command_exports_named_bundle_tarball_and_skips_default_bundle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    fs::create_dir_all(tmpdir.path().join("app")).expect("app dir");
    fs::write(tmpdir.path().join("app/main.py"), "print('hello')\n").expect("main.py");
    let compose = write_compose(
        tmpdir.path(),
        "compose-artifacts-bundles.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {}
  metrics:
    interval: 1
  artifacts:
    collect: always
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/metrics/**
    bundles:
      logs:
        paths:
          - /hpc-compose/job/logs/**
services:
  app:
    image: python:3.11-slim
    working_dir: /workspace
    volumes:
      - ./app:/workspace
    command:
      - python
      - main.py
"#,
            cache_dir.display()
        ),
    );
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--job-id",
            "12345",
            "--bundle",
            "logs",
            "--bundle",
            "logs",
            "--tarball",
        ],
    );
    assert_success(&artifacts);
    let value: Value = serde_json::from_str(&stdout_text(&artifacts)).expect("artifacts json");
    assert_eq!(value["selected_bundles"], serde_json::json!(["logs"]));
    assert!(
        value["tarball_paths"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|path| path.as_str().unwrap_or_default().ends_with("/logs.tar.gz"))
    );
    assert!(
        tmpdir
            .path()
            .join("results/12345/bundles/logs/logs/app.log")
            .exists()
    );
    assert!(tmpdir.path().join("results/12345/logs.tar.gz").exists());
    assert!(
        tmpdir
            .path()
            .join("results/12345/_hpc-compose/bundles/logs.json")
            .exists()
    );
    assert!(
        !tmpdir
            .path()
            .join("results/12345/metrics/meta.json")
            .exists()
    );
}
#[test]
fn artifacts_unknown_job_id_fails_without_export_side_effects() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "99999",
            "--bundle",
            "logs",
            "--tarball",
        ],
    );
    assert_failure(&artifacts);
    assert!(!stderr_text(&artifacts).trim().is_empty());
    assert!(!tmpdir.path().join("results/99999").exists());
    assert!(!tmpdir.path().join("logs.tar.gz").exists());
}
#[test]
fn artifacts_unknown_bundle_fails_without_export_side_effects() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "always");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let artifacts = run_cli(
        tmpdir.path(),
        &[
            "artifacts",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--bundle",
            "unknown",
            "--tarball",
        ],
    );
    assert_failure(&artifacts);
    assert!(stderr_text(&artifacts).contains("artifact bundle 'unknown' not found"));
    assert!(!tmpdir.path().join("results/12345/bundles/unknown").exists());
    assert!(!tmpdir.path().join("results/12345/unknown.tar.gz").exists());
    assert!(
        !tmpdir
            .path()
            .join("results/12345/metrics/meta.json")
            .exists()
    );
}
#[test]
fn artifact_collection_policy_skips_when_job_outcome_does_not_match() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_artifacts_compose(tmpdir.path(), &cache_dir, "on_success");
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun_failure(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script_ignoring_job_exit(tmpdir.path());

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);

    let tracked_manifest = tmpdir
        .path()
        .join(".hpc-compose/12345/artifacts/manifest.json");
    let tracked_manifest_value: Value =
        serde_json::from_str(&fs::read_to_string(&tracked_manifest).expect("manifest"))
            .expect("manifest json");
    assert_eq!(
        tracked_manifest_value["job_outcome"],
        Value::from("failure")
    );
    assert!(
        tracked_manifest_value["warnings"]
            .as_array()
            .unwrap_or(&Vec::new())
            .iter()
            .any(|item| item
                .as_str()
                .unwrap_or_default()
                .contains("does not match policy 'on_success'"))
    );

    let artifacts = run_cli(
        tmpdir.path(),
        &["artifacts", "-f", compose.to_str().expect("path")],
    );
    assert_success(&artifacts);
    let out = stdout_text(&artifacts);
    assert!(out.contains("exported paths: 0"));
}
#[test]
fn clean_command_removes_old_job_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());

    // Submit a job to create tracking metadata
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);
    let runtime_dir = tmpdir.path().join(".hpc-compose/12345");
    fs::create_dir_all(runtime_dir.join("logs")).expect("job runtime dir");
    fs::write(runtime_dir.join("logs/app.log"), "hello\n").expect("job log");

    // clean --all should keep the only tracked job.
    let clean_all = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&clean_all);
    let clean_all_payload: Value =
        serde_json::from_str(&stdout_text(&clean_all)).expect("clean all json");
    assert_eq!(clean_all_payload["removed_job_ids"], serde_json::json!([]));
    assert_eq!(
        clean_all_payload["kept_job_ids"],
        serde_json::json!(["12345"])
    );
    assert_eq!(
        clean_all_payload["latest_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(
        clean_all_payload["latest_pointer_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(
        clean_all_payload["latest_job_id_after"],
        Value::from("12345")
    );
    assert!(runtime_dir.exists());
    assert!(tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());

    // clean --age 0 should remove the job because it is older than "now".
    let clean_age = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&clean_age);
    let clean_age_payload: Value =
        serde_json::from_str(&stdout_text(&clean_age)).expect("clean age json");
    assert_eq!(clean_age_payload["mode"], Value::from("age"));
    assert_eq!(clean_age_payload["dry_run"], Value::from(false));
    assert_eq!(
        clean_age_payload["removed_job_ids"],
        serde_json::json!(["12345"])
    );
    assert_eq!(clean_age_payload["kept_job_ids"], serde_json::json!([]));
    assert_eq!(
        clean_age_payload["latest_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(
        clean_age_payload["latest_pointer_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(clean_age_payload["latest_job_id_after"], Value::Null);
    assert!(!tmpdir.path().join(".hpc-compose/jobs/12345.json").exists());
    assert!(!runtime_dir.exists());
    assert!(!tmpdir.path().join(".hpc-compose/latest.json").exists());
}
#[test]
fn clean_text_reports_selected_jobs_and_kept_ids() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);

    let mut old_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-old.sbatch"),
        &plan,
        "11111",
    )
    .expect("old record");
    old_record.submitted_at = 1;
    write_submission_record(&old_record).expect("write old");

    let mut latest_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-latest.sbatch"),
        &plan,
        "22222",
    )
    .expect("latest record");
    latest_record.submitted_at = u64::MAX / 2;
    write_submission_record(&latest_record).expect("write latest");

    fs::create_dir_all(tmpdir.path().join(".hpc-compose/11111/logs")).expect("old runtime");
    fs::create_dir_all(tmpdir.path().join(".hpc-compose/22222/logs")).expect("latest runtime");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let stdout = stdout_text(&clean);
    assert!(stdout.contains("mode: age"));
    assert!(stdout.contains("effective latest before: 22222"));
    assert!(stdout.contains("pointer before: 22222"));
    assert!(stdout.contains("effective latest after: 22222"));
    assert!(stdout.contains("selected jobs: 1"));
    assert!(stdout.contains("selected ids: 11111"));
    assert!(stdout.contains("kept ids: 22222"));
    assert!(stdout.contains("removed 11111"));
}
#[test]
fn clean_all_preserves_latest_tracked_submission() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let sbatch_first = tmpdir.path().join("sbatch-first");
    write_script(
        &sbatch_first,
        "#!/bin/bash\nset -euo pipefail\necho \"Submitted batch job 11111\"\n",
    );
    let first_submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch_first.to_str().expect("path"),
        ],
    );
    assert_success(&first_submit);
    fs::create_dir_all(tmpdir.path().join(".hpc-compose/11111/logs")).expect("first job dir");

    let sbatch_second = tmpdir.path().join("sbatch-second");
    write_script(
        &sbatch_second,
        "#!/bin/bash\nset -euo pipefail\necho \"Submitted batch job 22222\"\n",
    );
    let second_submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch_second.to_str().expect("path"),
        ],
    );
    assert_success(&second_submit);
    fs::create_dir_all(tmpdir.path().join(".hpc-compose/22222/logs")).expect("second job dir");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["11111"]));
    assert_eq!(payload["kept_job_ids"], serde_json::json!(["22222"]));
    assert_eq!(payload["latest_job_id_before"], Value::from("22222"));
    assert_eq!(
        payload["latest_pointer_job_id_before"],
        Value::from("22222")
    );
    assert_eq!(payload["latest_job_id_after"], Value::from("22222"));
    assert!(!tmpdir.path().join(".hpc-compose/jobs/11111.json").exists());
    assert!(tmpdir.path().join(".hpc-compose/jobs/22222.json").exists());
    assert!(!tmpdir.path().join(".hpc-compose/11111").exists());
    assert!(tmpdir.path().join(".hpc-compose/22222").exists());

    let latest: Value = serde_json::from_str(
        &fs::read_to_string(tmpdir.path().join(".hpc-compose/latest.json")).expect("latest"),
    )
    .expect("latest json");
    assert_eq!(latest["job_id"], Value::from("22222"));
}
#[test]
fn clean_dry_run_does_not_remove_state_and_reports_json_contract() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            write_fake_sbatch(tmpdir.path()).to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);

    let runtime_dir = tmpdir.path().join(".hpc-compose/12345");
    fs::create_dir_all(runtime_dir.join("logs")).expect("runtime dir");
    fs::write(runtime_dir.join("logs/app.log"), "hello\n").expect("runtime log");
    let record_path = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    let latest_path = tmpdir.path().join(".hpc-compose/latest.json");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--dry-run",
            "--disk-usage",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(
        payload["compose_file"],
        Value::from(compose.display().to_string())
    );
    assert_eq!(payload["mode"], Value::from("age"));
    assert_eq!(payload["dry_run"], Value::from(true));
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["12345"]));
    assert_eq!(payload["kept_job_ids"], serde_json::json!([]));
    assert_eq!(payload["latest_job_id_before"], Value::from("12345"));
    assert_eq!(
        payload["latest_pointer_job_id_before"],
        Value::from("12345")
    );
    assert_eq!(payload["latest_job_id_after"], Value::Null);
    assert!(payload["total_bytes_reclaimed"].as_u64().unwrap_or(0) > 0);
    let jobs = payload["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["job_id"], Value::from("12345"));
    assert_eq!(jobs[0]["selected"], Value::from(true));
    assert!(jobs[0]["bytes_reclaimed"].as_u64().unwrap_or(0) > 0);
    assert!(record_path.exists());
    assert!(runtime_dir.exists());
    assert!(latest_path.exists());
}
#[test]
fn clean_deep_reports_and_reaps_orphan_runtime_dirs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);

    let orphan_runtime = cache_dir.join("runtime/99999");
    fs::create_dir_all(orphan_runtime.join("cache")).expect("orphan runtime");
    fs::write(orphan_runtime.join("cache/blob"), "payload").expect("orphan payload");

    let dry_run = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--deep",
            "--dry-run",
            "--disk-usage",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&dry_run);
    let payload: Value = serde_json::from_str(&stdout_text(&dry_run)).expect("clean deep json");
    assert_eq!(payload["dry_run"], Value::from(true));
    assert_eq!(payload["removed_job_ids"], serde_json::json!([]));
    assert_eq!(
        payload["deep"]["cache_dir"],
        Value::from(cache_dir.display().to_string())
    );
    assert_eq!(
        payload["deep"]["orphan_runtime_dirs"][0]["job_id"],
        Value::from("99999")
    );
    assert_eq!(
        payload["deep"]["orphan_runtime_dirs"][0]["selected"],
        Value::from(true)
    );
    assert!(
        payload["deep"]["orphan_runtime_dirs"][0]["bytes_reclaimed"]
            .as_u64()
            .unwrap_or(0)
            > 0
    );
    assert!(orphan_runtime.exists());

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--all",
            "--deep",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean deep json");
    assert_eq!(payload["dry_run"], Value::from(false));
    assert_eq!(
        payload["deep"]["orphan_runtime_dirs"][0]["job_id"],
        Value::from("99999")
    );
    assert!(!orphan_runtime.exists());
}
#[test]
fn clean_uses_recorded_submit_dir_for_runtime_cleanup() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose_root = tmpdir.path().join("repo");
    let submit_root = tmpdir.path().join("submit-dir");
    fs::create_dir_all(&compose_root).expect("compose root");
    fs::create_dir_all(&submit_root).expect("submit root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(&compose_root, &cache_dir);
    let sbatch = write_fake_sbatch(&submit_root);

    let submit = run_cli(
        &submit_root,
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record = load_submission_record(&compose, Some("12345")).expect("record");
    replace_submission_record_for_test(record, |record| record.submitted_at = 1);

    let submit_runtime_dir = submit_root.join(".hpc-compose/12345");
    fs::create_dir_all(submit_runtime_dir.join("logs")).expect("runtime dir");
    fs::write(submit_runtime_dir.join("logs/app.log"), "hello\n").expect("runtime log");

    let clean = run_cli(
        &compose_root,
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["12345"]));
    assert!(!submit_runtime_dir.exists());
    assert!(!compose_root.join(".hpc-compose/jobs/12345.json").exists());
    assert!(!compose_root.join(".hpc-compose/latest.json").exists());
}
#[test]
fn clean_repairs_latest_pointer_and_removes_it_when_no_jobs_remain() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix time")
        .as_secs();

    let mut old_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-old.sbatch"),
        &plan,
        "11111",
    )
    .expect("old record");
    old_record.submitted_at = now.saturating_sub(10 * 86_400);
    write_submission_record(&old_record).expect("write old");

    let mut new_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-new.sbatch"),
        &plan,
        "22222",
    )
    .expect("new record");
    new_record.submitted_at = now.saturating_sub(1);
    write_submission_record(&new_record).expect("write new");

    fs::write(
        latest_record_path_for(&compose),
        serde_json::to_vec_pretty(&old_record).expect("stale latest"),
    )
    .expect("overwrite latest");

    let first_clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "7",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&first_clean);
    let first_payload: Value =
        serde_json::from_str(&stdout_text(&first_clean)).expect("first clean json");
    assert_eq!(
        first_payload["removed_job_ids"],
        serde_json::json!(["11111"])
    );
    assert_eq!(first_payload["latest_job_id_before"], Value::from("22222"));
    assert_eq!(
        first_payload["latest_pointer_job_id_before"],
        Value::from("11111")
    );
    assert_eq!(first_payload["latest_job_id_after"], Value::from("22222"));
    let latest_after_first: Value = serde_json::from_str(
        &fs::read_to_string(latest_record_path_for(&compose)).expect("latest after first"),
    )
    .expect("latest json");
    assert_eq!(latest_after_first["job_id"], Value::from("22222"));

    let second_clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "0",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&second_clean);
    let second_payload: Value =
        serde_json::from_str(&stdout_text(&second_clean)).expect("second clean json");
    assert_eq!(
        second_payload["removed_job_ids"],
        serde_json::json!(["22222"])
    );
    assert_eq!(second_payload["latest_job_id_after"], Value::Null);
    assert!(!latest_record_path_for(&compose).exists());
}
#[test]
fn clean_reports_missing_latest_pointer_separately_from_effective_latest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let plan = runtime_plan(&compose);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("unix time")
        .as_secs();

    let mut old_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-old.sbatch"),
        &plan,
        "11111",
    )
    .expect("old record");
    old_record.submitted_at = now.saturating_sub(10 * 86_400);
    write_submission_record(&old_record).expect("write old");

    let mut new_record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-new.sbatch"),
        &plan,
        "22222",
    )
    .expect("new record");
    new_record.submitted_at = now.saturating_sub(1);
    write_submission_record(&new_record).expect("write new");

    let mut missing_pointer = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("submit-missing.sbatch"),
        &plan,
        "99999",
    )
    .expect("missing pointer record");
    missing_pointer.submitted_at = old_record.submitted_at;
    fs::write(
        latest_record_path_for(&compose),
        serde_json::to_vec_pretty(&missing_pointer).expect("missing latest"),
    )
    .expect("overwrite latest");

    let clean = run_cli(
        tmpdir.path(),
        &[
            "clean",
            "--age",
            "7",
            "--yes",
            "--format",
            "json",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_success(&clean);
    let payload: Value = serde_json::from_str(&stdout_text(&clean)).expect("clean json");
    assert_eq!(payload["removed_job_ids"], serde_json::json!(["11111"]));
    assert_eq!(payload["latest_job_id_before"], Value::from("22222"));
    assert_eq!(
        payload["latest_pointer_job_id_before"],
        Value::from("99999")
    );
    assert_eq!(payload["latest_job_id_after"], Value::from("22222"));

    let latest_after: Value = serde_json::from_str(
        &fs::read_to_string(latest_record_path_for(&compose)).expect("latest after"),
    )
    .expect("latest json");
    assert_eq!(latest_after["job_id"], Value::from("22222"));
}
#[test]
fn clean_requires_strategy_flag() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tmpdir.path().join("compose.yaml");
    fs::write(&compose, "services:\n  app:\n    image: redis:7\n").expect("write");

    let output = run_cli(
        tmpdir.path(),
        &["clean", "-f", compose.to_str().expect("path")],
    );
    assert_failure(&output);
    let err = stderr_text(&output);
    assert!(
        err.contains("--age") || err.contains("--all"),
        "error should mention required flags: {err}"
    );
}
#[test]
fn recovery_hints_preserve_selected_job_and_quoted_context() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let project = tmpdir.path().join("study's files");
    fs::create_dir(&project).expect("project");
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(&project, cache.path());
    let plan = runtime_plan(&compose);
    for job_id in ["12345", "12346"] {
        let record = build_submission_record(
            &compose,
            &project,
            &project.join("job.sbatch"),
            &plan,
            job_id,
        )
        .expect("record");
        write_submission_record(&record).expect("write record");
        let log = &record.service_logs["app"];
        fs::create_dir_all(log.parent().expect("log parent")).expect("log dir");
        fs::write(log, format!("selected run {job_id}\n")).expect("log");
    }
    let settings = tmpdir.path().join("site's settings.toml");
    fs::write(&settings, "version = 1\n[profiles.research]\n").expect("settings");
    let missing = tmpdir.path().join("missing-scheduler");
    let result = run_cli(
        tmpdir.path(),
        &[
            "status",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "12345",
            "--settings-file",
            settings.to_str().expect("settings"),
            "--profile",
            "research",
            "--squeue-bin",
            missing.to_str().expect("missing"),
            "--sacct-bin",
            missing.to_str().expect("missing"),
        ],
    );
    assert_success(&result);
    let stdout = stdout_text(&result);
    let hints = stdout.split("Next:\n").nth(1).expect("next commands");
    let hints = hints.lines().map(str::trim).collect::<Vec<_>>();
    for hint in &hints {
        assert!(hint.contains("--job-id 12345"), "{hint}");
        assert!(hint.contains("--settings-file "), "{hint}");
        assert!(hint.contains("--profile 'research'"), "{hint}");
        assert!(hint.contains("study'\\''s files"), "{hint}");
    }
    assert!(
        hints
            .iter()
            .all(|hint| !hint.starts_with("hpc-compose artifacts")
                && !hint.starts_with("hpc-compose pull"))
    );
    assert!(
        hints
            .iter()
            .any(|hint| hint.starts_with("hpc-compose cancel "))
    );
    assert!(
        hints
            .iter()
            .all(|hint| !hint.starts_with("hpc-compose down "))
    );
    // Execute the supplied read command through a shell, omitting follow so the
    // regression completes. This checks argument boundaries and old-job lookup.
    let log_hint = hints
        .iter()
        .find(|hint| hint.starts_with("hpc-compose logs "))
        .expect("logs hint");
    let args = log_hint
        .strip_prefix("hpc-compose")
        .expect("prefix")
        .strip_suffix(" --follow")
        .expect("follow");
    let binary = bin_path().display().to_string().replace('\'', "'\\''");
    let logs = Command::new("/bin/sh")
        .args(["-c", &format!("exec '{binary}'{args}")])
        .current_dir(tmpdir.path())
        .stdin(Stdio::null())
        .output()
        .expect("run suggested logs");
    assert_success(&logs);
    assert!(stdout_text(&logs).contains("selected run 12345"));
    assert!(!stdout_text(&logs).contains("selected run 12346"));
}
#[test]
fn debug_guidance_distinguishes_unavailable_and_terminal_runs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache.path());
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let missing = tmpdir.path().join("missing-scheduler");
    let completed = tmpdir.path().join("sacct-completed");
    write_script(
        &completed,
        "#!/bin/sh\nprintf 'COMPLETED|N/A|N/A|None\\n'\n",
    );
    let failed = tmpdir.path().join("sacct-failed");
    write_script(
        &failed,
        "#!/bin/sh\nprintf 'FAILED|N/A|N/A|NonZeroExitCode\\n'\n",
    );
    for (sacct, expected_command, expected_note) in [
        (
            &missing,
            "hpc-compose status ",
            "Scheduler state is unavailable",
        ),
        (
            &completed,
            "hpc-compose logs ",
            "no artifact export directory was configured",
        ),
        (
            &failed,
            "hpc-compose debug ",
            "Likely cause: the job failed before any service reported an exit code.",
        ),
    ] {
        let result = run_cli(
            tmpdir.path(),
            &[
                "debug",
                "-f",
                compose.to_str().expect("compose"),
                "--job-id",
                "12345",
                "--service",
                "app",
                "--squeue-bin",
                missing.to_str().expect("missing"),
                "--sacct-bin",
                sacct.to_str().expect("sacct"),
                "--format",
                "json",
            ],
        );
        assert_success(&result);
        assert!(result.stderr.is_empty(), "{}", stderr_text(&result));
        let report: Value = serde_json::from_slice(&result.stdout).expect("single JSON object");
        assert_eq!(report["schema_version"], 1);
        let next = report["summary"]["next_command"]
            .as_str()
            .expect("next command");
        assert!(next.starts_with(expected_command), "{next}");
        assert!(next.contains("--job-id 12345"), "{next}");
        if sacct != &missing {
            assert!(next.contains("--service app"), "{next}");
        }
        let recommendation = report["recommendation"].as_str().expect("recommendation");
        assert!(recommendation.contains(expected_note), "{recommendation}");
        assert!(!recommendation.contains("still active"), "{recommendation}");
    }
}
#[test]
fn cancel_keeps_tracked_metadata_and_logs_while_down_removes_them() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    let submit = run_cli(
        tmpdir.path(),
        &[
            "up",
            "--detach",
            "-f",
            compose.to_str().expect("path"),
            "--enroot-bin",
            enroot.to_str().expect("path"),
            "--srun-bin",
            srun.to_str().expect("path"),
            "--sbatch-bin",
            sbatch.to_str().expect("path"),
        ],
    );
    assert_success(&submit);
    let record_path = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    let log_dir = tmpdir.path().join(".hpc-compose/12345/logs");
    fs::create_dir_all(&log_dir).expect("log dir");
    let service_log = log_dir.join(log_file_name_for_service("app"));
    fs::write(&service_log, "hello from app\n").expect("service log");

    // An explicit, tracked --job-id is clear intent: no prompt, and the job is
    // only stopped — metadata and logs stay for follow-up inspection.
    let cancel = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    let stdout = stdout_text(&cancel);
    assert!(stdout.contains("cancelled job: 12345"), "{stdout}");
    assert!(
        stdout.contains("tracked metadata and logs were kept"),
        "{stdout}"
    );
    assert!(!stdout.contains("removed tracked metadata"), "{stdout}");
    assert_eq!(
        fs::read_to_string(&scancel_log)
            .expect("scancel log")
            .trim(),
        "12345"
    );
    assert!(record_path.exists(), "cancel must keep the tracked record");
    assert!(service_log.exists(), "cancel must keep service logs");

    let logs = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
        ],
    );
    assert_success(&logs);
    assert!(stdout_text(&logs).contains("hello from app"));

    let cancel_json = run_cli(
        tmpdir.path(),
        &[
            "cancel",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--scancel-bin",
            scancel.to_str().expect("path"),
            "--format",
            "json",
        ],
    );
    assert_success(&cancel_json);
    let payload: Value = serde_json::from_str(&stdout_text(&cancel_json)).expect("cancel json");
    assert_eq!(payload["tracking_removed"], Value::from(false));
    assert!(record_path.exists());

    // `down` is the destructive teardown: it requires explicit `--yes` in
    // non-interactive shells and removes tracked metadata and logs.
    let down = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down);
    assert!(stdout_text(&down).contains("removed tracked metadata"));
    assert!(!record_path.exists(), "down must remove the tracked record");
    assert!(
        !tmpdir.path().join(".hpc-compose/12345").exists(),
        "down must remove the runtime root and logs"
    );
    let logs_after = run_cli(
        tmpdir.path(),
        &[
            "logs",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
        ],
    );
    assert_failure(&logs_after);
}
#[test]
fn cancel_untracked_job_id_requires_yes_without_a_terminal() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);
    for command in ["cancel", "down"] {
        let output = run_cli(
            tmpdir.path(),
            &[
                command,
                "-f",
                compose.to_str().expect("path"),
                "--job-id",
                "424242",
                "--scancel-bin",
                scancel.to_str().expect("path"),
            ],
        );
        assert_eq!(output.status.code(), Some(2), "{command}");
        let stderr = stderr_text(&output);
        // The diagnostic renderer may wrap long lines; compare on words.
        let words = stderr
            .replace('│', " ")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(words.contains("requires --yes"), "{command}: {stderr}");
        assert!(
            words.contains("untracked job 424242"),
            "{command}: {stderr}"
        );
        assert!(
            words.contains("tracked metadata: not found"),
            "{command} preview should explain why it prompts: {stderr}"
        );
        assert!(stdout_text(&output).is_empty(), "{command}");
    }
    assert!(
        !scancel_log.exists(),
        "an unconfirmed untracked job id must never reach scancel"
    );
}
#[test]
fn down_tracked_job_id_requires_yes_without_terminal_and_preserves_logs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let plan = runtime_plan(&compose);
    let record = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job.sbatch"),
        &plan,
        "12345",
    )
    .expect("record");
    write_submission_record(&record).expect("write record");
    let record_path = tmpdir.path().join(".hpc-compose/jobs/12345.json");
    let log_path = record.service_logs.get("app").expect("app log").clone();
    fs::create_dir_all(log_path.parent().expect("log dir")).expect("create log dir");
    fs::write(&log_path, "important training output\n").expect("write log");

    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let output = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_eq!(
        output.status.code(),
        Some(2),
        "down --job-id without --yes in non-TTY must exit 2:\nstdout:\n{}\nstderr:\n{}",
        stdout_text(&output),
        stderr_text(&output)
    );
    let stderr = stderr_text(&output);
    let words = stderr
        .replace('│', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    assert!(words.contains("requires --yes"), "{stderr}");
    assert!(
        words.contains("12345")
            && words.contains("will delete: runtime root and logs")
            && words.contains("will delete: tracked metadata"),
        "down must print deletion preview before failing:\n{stderr}"
    );
    assert!(
        !scancel_log.exists(),
        "unconfirmed down must not invoke scancel"
    );
    assert!(
        record_path.is_file(),
        "unconfirmed down must preserve tracked record"
    );
    assert!(
        log_path.is_file(),
        "unconfirmed down must preserve runtime logs"
    );
}
#[test]
fn down_already_finished_job_prints_already_finished_and_skips_scancel() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(tmpdir.path(), cache_root.path());
    let plan = runtime_plan(&compose);

    // Case 1: local backend state.json already marks the job COMPLETED.
    // (For Slurm jobs, local state.json alone is never trusted to skip scancel
    // because a requeued job may still hold a terminal state.json from an
    // earlier attempt; see Case 3 below.)
    let mut record_local_state = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-1.sbatch"),
        &plan,
        "12345",
    )
    .expect("record 1");
    record_local_state.backend = SubmissionBackend::Local;
    write_submission_record(&record_local_state).expect("write record 1");
    let state_path = state_path_for_record(&record_local_state);
    fs::create_dir_all(state_path.parent().expect("state parent")).expect("state dir");
    fs::write(&state_path, r#"{"job_status":"COMPLETED"}"#).expect("write state");

    let scancel_log = tmpdir.path().join("scancel.log");
    let scancel = write_fake_scancel(tmpdir.path(), &scancel_log, true);

    let down_state = run_cli(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&down_state);
    let stdout = stdout_text(&down_state);
    assert!(
        stdout.contains("job 12345 already finished; nothing to cancel"),
        "{stdout}"
    );
    assert!(
        !stdout.contains("cancelled job:"),
        "must not say cancelled job for already-finished job:\n{stdout}"
    );
    assert!(
        !scancel_log.exists(),
        "down on an already-finished job must NOT invoke scancel"
    );
    assert!(
        !tmpdir.path().join(".hpc-compose/jobs/12345.json").exists(),
        "down must still remove tracked metadata"
    );

    // Case 2: no state.json, but scheduler accounting (sacct) reports COMPLETED.
    let record_sacct = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-2.sbatch"),
        &plan,
        "12346",
    )
    .expect("record 2");
    write_submission_record(&record_sacct).expect("write record 2");
    let bin_dir = tmpdir.path().join("fake-slurm-bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let squeue_state = tmpdir.path().join("squeue.empty");
    let sacct_state = tmpdir.path().join("sacct.completed");
    fs::write(&squeue_state, "").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED").expect("sacct state");
    write_fake_squeue(&bin_dir, &squeue_state);
    write_fake_sacct(&bin_dir, &sacct_state);
    let path_env = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );

    let down_sacct = run_cli_with_env(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12346",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
        &[("PATH", path_env.as_str())],
    );
    assert_success(&down_sacct);
    let stdout2 = stdout_text(&down_sacct);
    assert!(
        stdout2.contains("job 12346 already finished; nothing to cancel"),
        "{stdout2}"
    );
    assert!(!stdout2.contains("cancelled job:"), "{stdout2}");
    assert!(
        !scancel_log.exists(),
        "down on a scheduler-terminal job must NOT invoke scancel"
    );

    // Case 3: Slurm job whose local state.json shows COMPLETED from a prior
    // attempt while Slurm (squeue) reports PENDING (requeued) MUST still run scancel.
    let record_requeued = build_submission_record(
        &compose,
        tmpdir.path(),
        &tmpdir.path().join("job-3.sbatch"),
        &plan,
        "12347",
    )
    .expect("record 3");
    write_submission_record(&record_requeued).expect("write record 3");
    let state3_path = state_path_for_record(&record_requeued);
    fs::create_dir_all(state3_path.parent().expect("state3 parent")).expect("state3 dir");
    fs::write(&state3_path, r#"{"job_status":"COMPLETED"}"#).expect("write stale state3");
    let bin_dir3 = tmpdir.path().join("fake-slurm-bin-requeued");
    fs::create_dir_all(&bin_dir3).expect("bin dir 3");
    let squeue3_state = tmpdir.path().join("squeue.pending");
    let sacct3_state = tmpdir.path().join("sacct.empty");
    fs::write(&squeue3_state, "STATE=PENDING\nREASON=Priority\n").expect("squeue3 state");
    fs::write(&sacct3_state, "NONE\n").expect("sacct3 state");
    write_fake_squeue(&bin_dir3, &squeue3_state);
    write_fake_sacct(&bin_dir3, &sacct3_state);
    let path_env3 = format!(
        "{}:{}",
        bin_dir3.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let down_requeued = run_cli_with_env(
        tmpdir.path(),
        &[
            "down",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12347",
            "--yes",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
        &[("PATH", path_env3.as_str())],
    );
    assert_success(&down_requeued);
    assert!(
        scancel_log.exists(),
        "down on a Slurm job with stale terminal state.json but live PENDING status must invoke scancel"
    );
}
#[test]
fn down_graceful_and_cancel_graceful_collect_artifacts_without_scancel() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    write_script(
        &bin_dir.join("srun"),
        "#!/usr/bin/env bash\nwhile (( $# > 0 )); do case \"$1\" in sh|/bin/sh|bash|/bin/bash) exec \"$@\" ;; *) shift ;; esac; done\nexit 0\n",
    );

    let ready_marker = root.join("service.ready");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
name: graceful-demo
runtime:
  backend: host
slurm:
  cache_dir: {cache}
  teardown_grace: 2
  artifacts:
    collect: on_success
    export_dir: results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/result.txt
services:
  worker:
    command: ["bash", "-lc", "echo graceful-payload > \"$$HPC_COMPOSE_JOB_DIR/result.txt\"; touch '{ready}'; trap 'exit 0' TERM; while true; do sleep 0.05; done"]
"#,
            cache = cache_dir.display(),
            ready = ready_marker.display(),
        ),
    );

    // Render script and spawn it as a simulated live Slurm job 66101.
    let script_path = root.join("graceful.sbatch");
    let render = run_cli(
        root,
        &[
            "render",
            "-f",
            compose.to_str().expect("path"),
            "-o",
            script_path.to_str().expect("path"),
        ],
    );
    assert_success(&render);

    let jobs_dir = root.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    let record_json = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "66101",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": script_path.display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-66101.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "worker": root.join(".hpc-compose/66101/logs/worker.log").display().to_string()
        },
        "artifact_export_dir": "results/${SLURM_JOB_ID}",
    });
    let record_str = serde_json::to_string_pretty(&record_json).expect("record");
    fs::write(jobs_dir.join("66101.json"), &record_str).expect("write job record");
    fs::write(root.join(".hpc-compose/latest.json"), &record_str).expect("write latest");

    let mut child = std::process::Command::new("/usr/bin/env")
        .arg("bash")
        .arg(&script_path)
        .current_dir(root)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "66101")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .spawn()
        .expect("spawn job script");

    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !ready_marker.exists() {
        assert!(std::time::Instant::now() < deadline, "worker never started");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    // Fake scancel that MUST NOT be invoked during graceful down.
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, false);

    let down = run_cli_with_env(
        root,
        &[
            "down",
            "--graceful",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "66101",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
        &[("HPC_COMPOSE_GRACEFUL_TIMEOUT_SECONDS", "10")],
    );
    assert_success(&down);

    let child_status = child.wait().expect("wait child");
    assert!(
        child_status.success(),
        "child should exit 0 via graceful stop"
    );
    assert!(
        !scancel_log.exists(),
        "down --graceful must NOT call scancel when supervisor stops cleanly"
    );
    let exported = root.join("results/66101/result.txt");
    assert_eq!(
        fs::read_to_string(&exported)
            .expect("exported artifact")
            .trim(),
        "graceful-payload",
        "down --graceful must wait for collect_artifacts and auto-export before reaping"
    );
    assert!(
        !root.join(".hpc-compose/66101").exists(),
        "down --graceful should reap runtime root after auto-export"
    );

    // Also verify `cancel --graceful` triggers graceful stop without calling scancel
    // and keeps the runtime root intact for post-run inspection.
    let ready_marker_2 = root.join("service2.ready");
    let compose_2 = write_compose(
        root,
        "compose2.yaml",
        &format!(
            r#"
name: graceful-cancel-demo
runtime:
  backend: host
slurm:
  cache_dir: {cache}
  teardown_grace: 2
  artifacts:
    collect: on_success
    export_dir: results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/cancel-result.txt
services:
  worker:
    command: ["bash", "-lc", "echo cancel-payload > \"$$HPC_COMPOSE_JOB_DIR/cancel-result.txt\"; touch '{ready}'; trap 'exit 0' TERM; while true; do sleep 0.05; done"]
"#,
            cache = cache_dir.display(),
            ready = ready_marker_2.display(),
        ),
    );
    let script_path_2 = root.join("graceful-cancel.sbatch");
    let render_2 = run_cli(
        root,
        &[
            "render",
            "-f",
            compose_2.to_str().expect("path"),
            "-o",
            script_path_2.to_str().expect("path"),
        ],
    );
    assert_success(&render_2);
    let record_json_2 = serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "66102",
        "submitted_at": 1_765_000_010u64,
        "compose_file": compose_2.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": script_path_2.display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-66102.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "worker": root.join(".hpc-compose/66102/logs/worker.log").display().to_string()
        },
    });
    fs::write(
        jobs_dir.join("66102.json"),
        serde_json::to_string_pretty(&record_json_2).expect("record 2"),
    )
    .expect("write job record 2");
    let mut child_2 = std::process::Command::new("/usr/bin/env")
        .arg("bash")
        .arg(&script_path_2)
        .current_dir(root)
        .env(
            "PATH",
            format!(
                "{}:{}",
                bin_dir.display(),
                std::env::var("PATH").unwrap_or_default()
            ),
        )
        .env("SLURM_JOB_ID", "66102")
        .env("SLURM_JOB_NODELIST", "node01")
        .env("HPC_COMPOSE_INTERNAL_POLL_SECONDS", "0.05")
        .spawn()
        .expect("spawn job script 2");
    let deadline_2 = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !ready_marker_2.exists() {
        assert!(
            std::time::Instant::now() < deadline_2,
            "worker 2 never started"
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }

    let cancel = run_cli(
        root,
        &[
            "cancel",
            "--graceful",
            "-f",
            compose_2.to_str().expect("path"),
            "--job-id",
            "66102",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ],
    );
    assert_success(&cancel);
    let child_2_status = child_2.wait().expect("wait child 2");
    assert!(
        child_2_status.success(),
        "cancel --graceful should let supervisor exit 0"
    );
    assert!(
        !scancel_log.exists(),
        "cancel --graceful must NOT call scancel"
    );
    assert!(
        root.join(".hpc-compose/66102/control/stopped").is_file(),
        "cancel --graceful must write control/stopped"
    );
    assert!(
        root.join(".hpc-compose/66102/artifacts/manifest.json")
            .is_file(),
        "cancel --graceful must collect artifacts before exiting"
    );
}
#[test]
fn events_debug_archive_status_attention_and_jobs_list_with_status_work_end_to_end() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let archive = root.join("archive");
    let jobs_dir = archive.join(".hpc-compose/jobs");
    let job_dir = archive.join(".hpc-compose/88902");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    fs::create_dir_all(job_dir.join("logs")).expect("logs dir");
    fs::write(job_dir.join("logs/app.log"), "hello app\n").expect("app log");
    fs::write(
        job_dir.join("state.json"),
        r#"{
  "state_schema_version": 1,
  "revision": 3,
  "updated_at_unix": 1700000120,
  "backend": "slurm",
  "job_status": "COMPLETED",
  "lifecycle": "terminal",
  "job_exit_code": 0,
  "job_started_at": 1700000100,
  "job_finished_at": 1700000120,
  "services": [
    {
      "service_name": "app",
      "log_path": ".hpc-compose/88902/logs/app.log",
      "launcher_pid": 0,
      "healthy": true,
      "completed_successfully": true,
      "readiness_configured": true,
      "last_exit_code": 0,
      "started_at": 1700000100,
      "ready_at": 1700000105,
      "finished_at": 1700000120
    }
  ]
}"#,
    )
    .expect("state.json");
    fs::write(
        job_dir.join("events.jsonl"),
        concat!(
            "{\"seq\":1,\"ts_unix\":1700000100,\"attempt\":0,\"kind\":\"job.started\",\"is_resume\":false}\n",
            "{\"seq\":2,\"ts_unix\":1700000101,\"attempt\":0,\"kind\":\"service.started\",\"service\":\"app\",\"log_offset\":0}\n",
            "{\"seq\":3,\"ts_unix\":1700000105,\"attempt\":0,\"kind\":\"service.ready\",\"service\":\"app\",\"log_offset\":10}\n",
            "{\"seq\":4,\"ts_unix\":1700000120,\"attempt\":0,\"kind\":\"job.finished\",\"job_status\":\"COMPLETED\",\"exit_code\":0}\n",
        ),
    )
    .expect("events.jsonl");
    fs::write(
        jobs_dir.join("88902.json"),
        r#"{
  "schema_version": 3,
  "backend": "slurm",
  "kind": "main",
  "job_id": "88902",
  "submitted_at": 1700000090,
  "compose_file": "compose.yaml",
  "submit_dir": ".",
  "script_path": "hpc-compose.sbatch",
  "cache_dir": "cache",
  "batch_log": ".hpc-compose/logs/hpc-compose-88902.out",
  "service_logs": {
    "app": ".hpc-compose/88902/logs/app.log"
  }
}"#,
    )
    .expect("record");

    // 1. Offline events --archive-root --since 1 --format json
    let events_out = run_cli(
        root,
        &[
            "--offline",
            "events",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88902",
            "--since",
            "1",
            "--format",
            "json",
        ],
    );
    assert_success(&events_out);
    let ev_json: Value = serde_json::from_str(&stdout_text(&events_out)).expect("events json");
    assert_eq!(ev_json["schema_version"], 1);
    assert_eq!(ev_json["latest_seq"], 4);
    assert_eq!(ev_json["events"].as_array().map(Vec::len), Some(3));
    assert_eq!(ev_json["events"][1]["log_offset"], 10);

    // 2. Offline status --archive-root carries orthogonal attention & freshness + cursor
    let status_out = run_cli(
        root,
        &[
            "--offline",
            "status",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88902",
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);
    let st_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(st_json["attention"]["level"], "completed");
    assert_eq!(st_json["freshness"]["state"], "live");
    assert_eq!(st_json["freshness"]["cursor"]["seq"], 4);

    // 3. Offline debug --archive-root works without touching Slurm
    let debug_out = run_cli(
        root,
        &[
            "--offline",
            "debug",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--job-id",
            "88902",
            "--format",
            "json",
        ],
    );
    assert_success(&debug_out);
    let dbg_json: Value = serde_json::from_str(&stdout_text(&debug_out)).expect("debug json");
    assert_eq!(dbg_json["tracked"], true);
    assert_eq!(dbg_json["job_id"], "88902");
    assert_eq!(dbg_json["status"]["attention"]["level"], "completed");

    // 4. Local jobs list --with-status batches scheduler probing and populates attention/freshness
    let proj = root.join("proj");
    let compose = proj.join("compose.yaml");
    fs::create_dir_all(&proj).expect("proj");
    fs::write(
        &compose,
        "services:\n  app:\n    image: alpine\n    command: echo hi\n",
    )
    .expect("compose");
    let squeue_state = root.join("squeue-list.state");
    let sacct_state = root.join("sacct-list.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(root, &squeue_state);
    let sacct = write_fake_sacct(root, &sacct_state);
    let proj_jobs_dir = proj.join(".hpc-compose/jobs");
    fs::create_dir_all(&proj_jobs_dir).expect("proj jobs");
    fs::write(
        proj_jobs_dir.join("77001.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "77001",
            "submitted_at": 1700000100,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("run.sbatch"),
            "cache_dir": root.join("cache"),
            "batch_log": proj.join(".hpc-compose/logs/hpc-compose-77001.out"),
            "batch_log_managed": true,
            "service_logs": {
                "app": proj.join(".hpc-compose/77001/logs/app.log")
            }
        })
        .to_string(),
    )
    .expect("write 77001");
    let list_out = run_cli(
        &proj,
        &[
            "jobs",
            "list",
            "--with-status",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            sacct.to_str().expect("sacct"),
        ],
    );
    assert_success(&list_out);
    let list_json: Value = serde_json::from_str(&stdout_text(&list_out)).expect("list json");
    assert_eq!(list_json["jobs"][0]["job_id"], "77001");
    assert_eq!(list_json["jobs"][0]["scheduler_state"], "RUNNING");
    assert_eq!(list_json["jobs"][0]["attention"]["level"], "running");
    assert_eq!(list_json["jobs"][0]["freshness"]["state"], "live");

    // 5. cancel --graceful --timeout rejects invalid duration cleanly
    let bad_timeout = run_cli(
        &proj,
        &[
            "cancel",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "77001",
            "--graceful",
            "--timeout",
            "notaduration",
            "--yes",
        ],
    );
    assert_failure(&bad_timeout);
}
#[test]
fn scoped_selection_down_and_clean_never_target_a_sibling_compose_file() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(root, cache.path());
    let sibling = root.join("sibling.yaml");
    fs::copy(&compose, &sibling).expect("sibling spec");
    let plan = runtime_plan(&compose);
    for (spec, id, submitted) in [
        (&compose, "70101", 1),
        (&compose, "70102", 2),
        (&sibling, "70103", 3),
    ] {
        let mut record =
            build_submission_record(spec, root, &root.join("job.sh"), &plan, id).expect("record");
        record.submitted_at = submitted;
        write_submission_record(&record).expect("write record");
    }

    let clean = run_cli(
        root,
        &[
            "clean",
            "--all",
            "--yes",
            "-f",
            "compose.yaml",
            "--format",
            "json",
        ],
    );
    assert_success(&clean);
    let report: Value = serde_json::from_slice(&clean.stdout).expect("clean report");
    assert_eq!(report["kept_job_ids"], serde_json::json!(["70102"]));
    assert_eq!(report["removed_job_ids"], serde_json::json!(["70101"]));

    let log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &log, true);
    let args = [
        "down",
        "-f",
        "compose.yaml",
        "--yes",
        "--scancel-bin",
        scancel.to_str().unwrap(),
    ];
    assert_success(&run_cli(root, &args));
    assert_eq!(fs::read_to_string(&log).unwrap().trim(), "70102");
    let missing = run_cli(root, &args);
    assert_failure(&missing);
    assert!(stderr_text(&missing).contains("no tracked job "));
    assert_eq!(fs::read_to_string(&log).unwrap().trim(), "70102");
    assert_eq!(
        load_submission_record(&sibling, None).unwrap().job_id,
        "70103"
    );
}
#[test]
fn scoped_selection_main_job_matches_across_status_stats_and_reports() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(root, cache.path());
    let plan = runtime_plan(&compose);
    let sibling = root.join("sibling.yaml");
    fs::copy(&compose, &sibling).expect("sibling spec");
    for (spec, id, submitted, kind) in [
        (&compose, "70201", 1, SubmissionKind::Main),
        (&compose, "70202", 2, SubmissionKind::Run),
        (&compose, "70203", 3, SubmissionKind::Notebook),
        (&sibling, "70204", 4, SubmissionKind::Main),
    ] {
        let mut record = build_submission_record_with_backend_and_options(
            spec,
            root,
            &root.join("job.sh"),
            &plan,
            id,
            SubmissionBackend::Local,
            &SubmissionRecordBuildOptions {
                kind,
                config_snapshot_yaml: Some(
                    "name: sample\nservices:\n  app:\n    image: busybox\n".into(),
                ),
                ..Default::default()
            },
        )
        .expect("record");
        record.submitted_at = submitted;
        write_submission_record(&record).expect("write record");
    }
    for command in ["status", "ps", "stats"] {
        let out = run_cli(root, &[command, "-f", "compose.yaml", "--format", "json"]);
        assert_success(&out);
        let response: Value = serde_json::from_slice(&out.stdout).expect("job output");
        let id = if command == "stats" {
            &response["job_id"]
        } else {
            &response["record"]["job_id"]
        };
        assert_eq!(id, "70201", "{command}");
    }
    let text = run_cli(root, &["stats", "-f", "compose.yaml", "--format", "text"]);
    assert_success(&text);
    assert!(stdout_text(&text).contains("70201"));
    let report = run_cli(
        root,
        &[
            "stats",
            "-f",
            "compose.yaml",
            "--html",
            "run.html",
            "--svg",
            "run.svg",
        ],
    );
    assert_success(&report);
    for path in ["run.html", "run.svg"] {
        let rendered = fs::read_to_string(root.join(path)).expect("rendered report");
        assert!(rendered.contains("Job 70201"), "{path}");
    }
    let explicit = run_cli(
        root,
        &[
            "stats",
            "-f",
            "compose.yaml",
            "--job-id",
            "70203",
            "--format",
            "json",
        ],
    );
    assert_success(&explicit);
    let response: Value = serde_json::from_slice(&explicit.stdout).expect("explicit stats");
    assert_eq!(response["job_id"], "70203");
}
#[test]
fn scoped_selection_offline_reports_do_not_probe_live_slurm() {
    let tmp = tempfile::tempdir().expect("project");
    let root = tmp.path();
    let cache = safe_cache_dir();
    let compose = write_prepare_compose(root, cache.path());
    let record = build_submission_record(
        &compose,
        root,
        &root.join("job.sh"),
        &runtime_plan(&compose),
        "70301",
    )
    .expect("tracked Slurm job");
    write_submission_record(&record).expect("write Slurm record");
    let calls = root.join("scheduler.calls");
    let tool = write_failing_tool(root, "scheduler", &calls);
    let tool = tool.to_str().unwrap();
    let report = run_cli(
        root,
        &[
            "stats",
            "-f",
            "compose.yaml",
            "--squeue-bin",
            tool,
            "--sacct-bin",
            tool,
            "--sstat-bin",
            tool,
            "--html",
            "run.html",
            "--svg",
            "run.svg",
        ],
    );
    assert!(
        !calls.exists(),
        "unexpected scheduler calls: {:?}",
        fs::read_to_string(calls)
    );
    assert_success(&report);
    for path in ["run.html", "run.svg"] {
        assert!(
            fs::read_to_string(root.join(path))
                .unwrap()
                .contains("Job 70301")
        );
    }
}
#[test]
fn cancel_graceful_on_a_queued_job_explains_withdrawal_instead_of_waiting_for_a_supervisor() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
name: queued-demo
runtime:
  backend: host
slurm:
  cache_dir: {cache}
services:
  worker:
    command: ["sleep", "60"]
"#,
            cache = cache_dir.display(),
        ),
    );

    // Tracked Slurm job 66201 is still waiting in the queue, so no
    // supervisor runs that could act on a graceful stop request.
    let jobs_dir = root.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    let record_str = serde_json::to_string_pretty(&serde_json::json!({
        "schema_version": 3,
        "backend": "slurm",
        "kind": "main",
        "job_id": "66201",
        "submitted_at": 1_765_000_000u64,
        "compose_file": compose.display().to_string(),
        "submit_dir": root.display().to_string(),
        "script_path": root.join("hpc-compose.sbatch").display().to_string(),
        "cache_dir": cache_dir.display().to_string(),
        "batch_log": root.join("slurm-66201.out").display().to_string(),
        "batch_log_managed": false,
        "service_logs": {
            "worker": root.join(".hpc-compose/66201/logs/worker.log").display().to_string()
        },
    }))
    .expect("record");
    fs::write(jobs_dir.join("66201.json"), &record_str).expect("write job record");
    fs::write(root.join(".hpc-compose/latest.json"), &record_str).expect("write latest");

    // `cancel` has no --squeue-bin, so the scheduler fakes come first on PATH.
    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "STATE=PENDING\nREASON=Priority\n").expect("squeue state");
    fs::write(&sacct_state, "PENDING\n").expect("sacct state");
    write_fake_squeue(&bin_dir, &squeue_state);
    write_fake_sacct(&bin_dir, &sacct_state);
    let path = format!(
        "{}:{}",
        bin_dir.display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let scancel_log = root.join("scancel.log");
    let scancel = write_fake_scancel(root, &scancel_log, true);

    for (verb, extra) in [("cancel", None), ("down", Some("--no-export"))] {
        let mut args = vec![
            verb,
            "--graceful",
            "--yes",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "66201",
            "--scancel-bin",
            scancel.to_str().expect("path"),
        ];
        args.extend(extra);
        let started = std::time::Instant::now();
        let output = run_cli_with_env(root, &args, &[("PATH", path.as_str())]);
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "{verb} --graceful on a queued job must not wait for a supervisor"
        );
        assert_failure(&output);
        let stderr = stderr_text(&output);
        assert!(
            stderr.contains(
                "job 66201 is still queued (PENDING): no supervisor runs yet to stop it gracefully"
            ),
            "{verb}: {stderr}"
        );
        assert!(
            stderr.contains(&format!("hpc-compose {verb}"))
                && stderr.contains("--job-id 66201` (without --graceful)"),
            "{verb} names the withdrawal command: {stderr}"
        );
        assert!(
            !root.join(".hpc-compose/66201/control").exists(),
            "{verb}: no graceful stop request may be written for a queued job"
        );
        assert!(
            !scancel_log.exists(),
            "{verb}: the queued job is not withdrawn without being asked"
        );
        assert!(
            jobs_dir.join("66201.json").is_file(),
            "{verb}: the tracked record is kept"
        );
    }
}
/// Writes a compose file with one local-image service per name, tracks a
/// local job for it, and gives every service a non-empty log.
fn tracked_job_with_service_logs(dir: &Path, job_id: &str, services: &[&str]) -> PathBuf {
    let image = dir.join("local.sqsh");
    fs::write(&image, "sqsh").expect("image");
    let mut compose = format!(
        "slurm:\n  cache_dir: {}\nservices:\n",
        dir.join("cache").display()
    );
    for service in services {
        compose.push_str(&format!(
            "  {service}:\n    image: {}\n    command: /bin/true\n",
            image.display()
        ));
    }
    let compose = write_compose(dir, "compose.yaml", &compose);
    let plan = runtime_plan(&compose);
    let record = hpc_compose::job::build_submission_record_with_backend(
        &compose,
        dir,
        &dir.join("local.sh"),
        &plan,
        job_id,
        SubmissionBackend::Local,
    )
    .expect("record");
    for (service, log_path) in &record.service_logs {
        fs::create_dir_all(log_path.parent().expect("log parent")).expect("log dir");
        fs::write(log_path, format!("{service} ready\n")).expect("log");
    }
    write_submission_record(&record).expect("write record");
    compose
}
/// Environment variable that allows private tmux server tests to be skipped
/// on a machine without tmux; it takes effect when set to `1`.
const SKIP_TMUX_TESTS_ENV: &str = "HPC_COMPOSE_SKIP_TMUX_TESTS";
/// A tmux server on a private socket inside the test directory, reached
/// through a wrapper passed as `--tmux-bin`. The user's own tmux server is
/// never contacted, and the server is stopped when the guard drops.
#[derive(Debug)]
struct PrivateTmuxServer {
    wrapper: PathBuf,
}
impl PrivateTmuxServer {
    fn start(test_name: &str, dir: &Path) -> Option<Self> {
        let skip_allowed = std::env::var(SKIP_TMUX_TESTS_ENV).is_ok_and(|value| value == "1");
        // Write directly to process stderr rather than `eprintln!`: the test
        // harness suppresses macro output for passing tests, and a skipped
        // check must remain visible.
        Self::start_with("tmux", skip_allowed, &mut std::io::stderr(), test_name, dir)
    }

    fn start_with(
        tmux_program: &str,
        skip_allowed: bool,
        skip_notice: &mut dyn Write,
        test_name: &str,
        dir: &Path,
    ) -> Option<Self> {
        match Command::new(tmux_program).arg("-V").output() {
            Ok(output) if output.status.success() => {}
            Ok(output) => panic!(
                "{test_name}: `{tmux_program} -V` failed (status {:?}): {}",
                output.status.code(),
                stderr_text(&output)
            ),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                if !skip_allowed {
                    panic!(
                        "tmux is required for the private tmux server tests: {test_name} runs \
                         `{tmux_program}`, which was not found on PATH. Install tmux, or set \
                         {SKIP_TMUX_TESTS_ENV}=1 to skip these tests on a machine without it."
                    );
                }
                let _ = writeln!(
                    skip_notice,
                    "skipped {test_name}: tmux (`{tmux_program}`) is not installed and \
                     {SKIP_TMUX_TESTS_ENV}=1 is set, so this private tmux server check did not run"
                );
                return None;
            }
            Err(err) => panic!("{test_name}: failed to start `{tmux_program}`: {err}"),
        }
        let socket = dir.join("tmux.sock");
        let wrapper = dir.join("tmux-private");
        write_script(
            &wrapper,
            &format!(
                "#!/bin/sh\nunset TMUX\nexec {} -S {} -f /dev/null \"$@\"\n",
                shell_quote(tmux_program),
                shell_quote(socket.to_str().expect("socket path"))
            ),
        );
        Some(Self { wrapper })
    }

    fn bin(&self) -> &str {
        self.wrapper.to_str().expect("wrapper path")
    }

    fn query(&self, args: &[&str]) -> String {
        let output = Command::new(&self.wrapper)
            .args(args)
            .output()
            .expect("run private tmux");
        assert!(
            output.status.success(),
            "private tmux query {:?} failed (status {:?}): {}",
            args,
            output.status.code(),
            stderr_text(&output)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }
}
impl Drop for PrivateTmuxServer {
    fn drop(&mut self) {
        let _ = Command::new(&self.wrapper).arg("kill-server").output();
    }
}
fn logs_tmux(cwd: &Path, compose: &Path, tmux_bin: &str, extra: &[&str]) -> std::process::Output {
    let mut args = vec![
        "logs",
        "--tmux",
        "-f",
        compose.to_str().expect("compose path"),
        "--tmux-bin",
        tmux_bin,
        "--no-attach",
    ];
    args.extend_from_slice(extra);
    run_cli(cwd, &args)
}
#[test]
fn logs_tmux_refuses_to_reuse_or_offer_to_stop_a_session_it_did_not_open() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tracked_job_with_service_logs(tmpdir.path(), "local-tmux-foreign", &["api"]);
    // An unrelated session named `analysis` exists and carries no tag.
    let calls_log = tmpdir.path().join("tmux-calls.log");
    let tmux = tmpdir.path().join("tmux-foreign");
    write_script(
        &tmux,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{}'
case "${{1:-}}" in
  -V) echo "tmux 3.4" ;;
  has-session) [ "$3" = "=analysis" ] ;;
esac
"#,
            calls_log.display()
        ),
    );
    let output = logs_tmux(
        tmpdir.path(),
        &compose,
        tmux.to_str().expect("tmux"),
        &["--session", "analysis"],
    );
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(stderr.contains("was not opened by hpc-compose"), "{stderr}");
    assert!(stderr.contains("--session analysis-2"), "{stderr}");
    let printed = format!("{}{stderr}", stdout_text(&output));
    assert!(!printed.contains("kill-session"), "{printed}");
    let calls = fs::read_to_string(calls_log).expect("calls");
    for forbidden in ["new-session", "split-window", "set-option", "kill-session"] {
        assert!(!calls.contains(forbidden), "{forbidden} ran:\n{calls}");
    }
}
#[test]
fn logs_tmux_closes_a_partly_built_dashboard_when_a_pane_cannot_open() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let compose = tracked_job_with_service_logs(
        tmpdir.path(),
        "local-tmux-partial",
        &["api", "cache", "worker"],
    );
    let calls_log = tmpdir.path().join("tmux-calls.log");
    let tmux = tmpdir.path().join("tmux-no-space");
    write_script(
        &tmux,
        &format!(
            r#"#!/bin/bash
printf '%s\n' "$*" >> '{}'
case "${{1:-}}" in
  -V) echo "tmux 3.4" ;;
  has-session) exit 1 ;;
  split-window) echo "no space for new pane" >&2; exit 1 ;;
esac
"#,
            calls_log.display()
        ),
    );
    let output = logs_tmux(tmpdir.path(), &compose, tmux.to_str().expect("tmux"), &[]);
    assert_failure(&output);
    let stderr = stderr_text(&output);
    assert!(stderr.contains("partial session was closed"), "{stderr}");
    assert!(stderr.contains("no space for new pane"), "{stderr}");
    let calls = fs::read_to_string(calls_log).expect("calls");
    assert!(
        calls.contains("kill-session -t =hpc-compose-local-tmux-partial"),
        "{calls}"
    );
}
#[test]
fn logs_tmux_reuses_only_an_identical_dashboard_on_a_private_server() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let Some(server) = PrivateTmuxServer::start(
        "cli_lifecycle::logs_tmux_reuses_only_an_identical_dashboard_on_a_private_server",
        tmpdir.path(),
    ) else {
        return;
    };
    let compose =
        tracked_job_with_service_logs(tmpdir.path(), "local-tmux-reuse", &["cache", "inference"]);
    let cwd = tmpdir.path();
    let session = ["--session", "dash"];
    let open = |extra: &[&str]| {
        let mut args = session.to_vec();
        args.extend_from_slice(extra);
        logs_tmux(cwd, &compose, server.bin(), &args)
    };
    let titles = || {
        server.query(&[
            "list-panes",
            "-s",
            "-t",
            "=dash",
            "-F",
            "#{pane_title}|#{pane_start_command}",
        ])
    };

    let first = open(&["--service", "cache", "--lines", "3"]);
    assert_success(&first);
    let stdout = stdout_text(&first);
    assert!(stdout.contains("tmux session: dash"), "{stdout}");
    assert!(stdout.contains("kill-session -t '=dash'"), "{stdout}");
    let shown = titles();
    assert_eq!(shown.lines().count(), 1, "{shown}");
    assert!(
        shown.starts_with("cache (job local-tmux-reuse)|"),
        "{shown}"
    );
    assert!(shown.contains("tail -n 3 -F"), "{shown}");

    // A different service and tail length under the same name is refused and
    // leaves the existing dashboard as it was.
    let other = open(&["--service", "inference", "--lines", "9"]);
    assert_failure(&other);
    let stderr = stderr_text(&other);
    assert!(
        stderr.contains("already shows other logs (job local-tmux-reuse: cache; last 3 lines)"),
        "{stderr}"
    );
    assert!(
        stderr.contains("this request is for job local-tmux-reuse: inference; last 9 lines"),
        "{stderr}"
    );
    assert!(stderr.contains("--session dash-2"), "{stderr}");
    assert_eq!(titles(), shown);

    // The identical request attaches to the same dashboard without new panes.
    assert_success(&open(&["--service", "cache", "--lines", "3"]));
    assert_eq!(titles(), shown);
}
#[test]
fn logs_tmux_keeps_every_pane_usable_for_many_services_on_a_private_server() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let Some(server) = PrivateTmuxServer::start(
        "cli_lifecycle::logs_tmux_keeps_every_pane_usable_for_many_services_on_a_private_server",
        tmpdir.path(),
    ) else {
        return;
    };
    let services: Vec<String> = (1..=14).map(|n| format!("svc{n:02}")).collect();
    let names: Vec<&str> = services.iter().map(String::as_str).collect();
    let compose = tracked_job_with_service_logs(tmpdir.path(), "local-tmux-many", &names);
    let cwd = tmpdir.path();
    let session = "hpc-compose-local-tmux-many";

    let output = logs_tmux(cwd, &compose, server.bin(), &[]);
    assert_success(&output);
    let panes = server.query(&[
        "list-panes",
        "-s",
        "-t",
        &format!("={session}"),
        "-F",
        "#{window_name}|#{pane_title}|#{pane_width}|#{pane_height}",
    ]);
    let rows: Vec<Vec<&str>> = panes
        .lines()
        .map(|line| line.split('|').collect())
        .collect();
    assert_eq!(rows.len(), 14, "{panes}");
    let mut titled: Vec<&str> = rows.iter().map(|row| row[1]).collect();
    titled.sort_unstable();
    let expected: Vec<String> = services
        .iter()
        .map(|service| format!("{service} (job local-tmux-many)"))
        .collect();
    assert_eq!(titled, expected, "{panes}");
    let mut per_window: BTreeMap<&str, usize> = BTreeMap::new();
    for row in &rows {
        *per_window.entry(row[0]).or_default() += 1;
        let (width, height): (u32, u32) = (row[2].parse().unwrap(), row[3].parse().unwrap());
        assert!(
            width >= 20 && height >= 5,
            "pane too small: {row:?}\n{panes}"
        );
    }
    assert_eq!(
        per_window,
        BTreeMap::from([("logs", 6), ("logs-2", 6), ("logs-3", 2)]),
        "{panes}"
    );

    // An identical request reuses the complete dashboard...
    assert_success(&logs_tmux(cwd, &compose, server.bin(), &[]));
    // ...but once a pane is closed it is reported as incomplete.
    let first_pane = server.query(&[
        "list-panes",
        "-t",
        &format!("={session}:logs"),
        "-F",
        "#{pane_id}",
    ]);
    server.query(&["kill-pane", "-t", first_pane.lines().next().expect("pane")]);
    let incomplete = logs_tmux(cwd, &compose, server.bin(), &[]);
    assert_failure(&incomplete);
    let stderr = stderr_text(&incomplete);
    assert!(stderr.contains("shows 13 of 14 log panes"), "{stderr}");
}
#[test]
fn private_tmux_server_requires_explicit_skip_quotes_socket_and_checks_query_status() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = "hpc-compose-test-tmux-that-is-not-installed";

    let mut notice = Vec::new();
    assert!(
        PrivateTmuxServer::start_with(
            missing,
            true,
            &mut notice,
            "cli_lifecycle::sample_tmux_test",
            tmpdir.path(),
        )
        .is_none(),
        "a missing tmux program is skipped when skipping was explicitly requested"
    );
    let notice = String::from_utf8(notice).expect("utf8");
    assert_eq!(notice.lines().count(), 1, "{notice}");
    assert!(
        notice.starts_with("skipped cli_lifecycle::sample_tmux_test: ")
            && notice.contains("HPC_COMPOSE_SKIP_TMUX_TESTS=1")
            && notice.ends_with('\n'),
        "{notice}"
    );

    let mut notice_on_failure = Vec::new();
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        PrivateTmuxServer::start_with(
            missing,
            false,
            &mut notice_on_failure,
            "cli_lifecycle::sample_tmux_test",
            tmpdir.path(),
        )
    }))
    .expect_err("a missing tmux program fails the test when skipping was not requested");
    assert!(notice_on_failure.is_empty());
    let message = panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| panic.downcast_ref::<&str>().map(|text| text.to_string()))
        .unwrap_or_default();
    for expected in [
        "tmux is required for the private tmux server tests",
        "cli_lifecycle::sample_tmux_test",
        "HPC_COMPOSE_SKIP_TMUX_TESTS=1",
    ] {
        assert!(message.contains(expected), "{expected}: {message}");
    }
    assert_eq!(SKIP_TMUX_TESTS_ENV, "HPC_COMPOSE_SKIP_TMUX_TESTS");

    let quoted_dir = tmpdir.path().join("it's a socket dir");
    fs::create_dir_all(&quoted_dir).expect("quoted dir");
    let fake_tmux = quoted_dir.join("fake-tmux");
    write_script(
        &fake_tmux,
        r#"#!/bin/sh
if [ "${1:-}" = "-V" ]; then
  echo "tmux 3.4"
  exit 0
fi
if [ -n "${TMUX:-}" ]; then
  echo "TMUX must be unset" >&2
  exit 9
fi
if [ "${1:-}" = "-S" ]; then
  sock="$2"
  shift 2
fi
if [ "${1:-}" = "-f" ]; then
  shift 2
fi
case "${1:-}" in
  ok)
    printf 'sock=%s\n' "$sock"
    ;;
  kill-server)
    exit 0
    ;;
  fail)
    echo "simulated tmux failure" >&2
    exit 7
    ;;
esac
"#,
    );
    let mut ignored_notice = Vec::new();
    let server = PrivateTmuxServer::start_with(
        fake_tmux.to_str().expect("fake tmux"),
        false,
        &mut ignored_notice,
        "cli_lifecycle::fake_tmux_test",
        &quoted_dir,
    )
    .expect("fake tmux server");
    let wrapper_text = read_script_body(&server.wrapper);
    assert!(wrapper_text.contains("unset TMUX"), "{wrapper_text}");
    let out = server.query(&["ok"]);
    assert_eq!(
        out.trim(),
        format!("sock={}", quoted_dir.join("tmux.sock").display())
    );
    let query_panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        server.query(&["fail"]);
    }))
    .expect_err("non-zero tmux query status must fail the test");
    let query_msg = query_panic
        .downcast_ref::<String>()
        .cloned()
        .or_else(|| {
            query_panic
                .downcast_ref::<&str>()
                .map(|text| text.to_string())
        })
        .unwrap_or_default();
    assert!(
        query_msg.contains("simulated tmux failure"),
        "expected stderr in panic message: {query_msg}"
    );
}
