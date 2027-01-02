use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use crate::support::*;
use hpc_compose::job::{
    GitProvenance, JobProvenance, SubmissionBackend, SubmissionRecord,
    SubmissionRecordBuildOptions, build_submission_record_with_backend_and_options,
    state_path_for_record, write_submission_record,
};
use serde_json::Value;

#[test]
fn stats_command_reports_live_step_metrics_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("stats-squeue.state");
    let sacct_state = tmpdir.path().join("stats-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("sstat.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.batch|1|00:00:01|1M|1M|cpu=00:00:01
12345.0|1|00:00:10|512M|1G|cpu=00:00:10,gres/gpuutil=65,gres/gpumem=1024M
12345.extern|1|00:00:01|1M|1M|cpu=00:00:01
12345.1|2|00:00:20|256M|512M|cpu=00:00:20
",
    )
    .expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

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

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let stdout = stdout_text(&stats);
    assert!(stdout.starts_with("Job 12345  "), "{stdout}");
    assert_eq!(kv_value(&stdout, "stats source").as_deref(), Some("sstat"));
    assert!(stdout.contains("\nSteps:\n"), "{stdout}");
    let step_rows: Vec<String> = normalized_lines(&stdout)
        .into_iter()
        .filter(|line| line.starts_with("12345."))
        .collect();
    assert!(
        step_rows.iter().any(|row| row.starts_with("12345.0 ")),
        "{stdout}"
    );
    assert!(
        step_rows.iter().any(|row| row.starts_with("12345.1 ")),
        "{stdout}"
    );
    assert!(
        step_rows
            .iter()
            .any(|row| row.split(' ').any(|cell| cell == "65")),
        "GPU utilization must reach the steps table:\n{stdout}"
    );
    assert!(!stdout.contains("12345.batch"));
    assert!(!stdout.contains("12345.extern"));

    let stats_json = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_json);
    let value: Value = serde_json::from_str(&stdout_text(&stats_json)).expect("stats json");
    assert_eq!(value["job_id"], Value::from("12345"));
    assert_eq!(value["available"], Value::from(true));
    assert_eq!(value["source"], Value::from("sstat"));
    assert_eq!(value["record"]["job_id"], Value::from("12345"));
    let steps = value["steps"].as_array().expect("steps");
    assert_eq!(steps.len(), 2);
    assert_eq!(steps[0]["gpu_util"], Value::from("65"));
    assert_eq!(steps[0]["gpu_mem"], Value::from("1024M"));
    // gpu_count is an allocation figure (sacct AllocTRES), not an sstat usage
    // field, so a sstat-sourced step leaves it unset.
    assert_eq!(steps[0]["gpu_count"], Value::Null);
}
#[test]
fn metrics_probe_command_reports_json_without_requiring_native_capabilities() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    let output = run_cli(
        tmpdir.path(),
        &[
            "metrics-probe",
            "--duration-seconds",
            "0",
            "--format",
            "json",
        ],
    );
    assert_success(&output);
    let value: Value = serde_json::from_str(&stdout_text(&output)).expect("metrics probe json");

    assert_eq!(value["schema_version"], Value::from(1));
    assert!(value["capabilities"]["perf_event_open"]["available"].is_boolean());
    assert!(value["capabilities"]["nvml"]["available"].is_boolean());
    assert!(value["capabilities"]["tracepoints"]["selected_tracepoints"].is_array());
    assert!(value["measurements"].is_object());
    assert!(value["recommendation"].is_string());
}
#[test]
fn stats_command_reports_sacct_accounting_outputs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("accounting-squeue.state");
    let sacct_state = tmpdir.path().join("accounting-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let accounting_output = tmpdir.path().join("accounting.output");
    fs::write(
        &accounting_output,
        "\
12345|demo|COMPLETED|0:0|120|4|480|00:01:00|cpu=4,mem=8G,gres/gpu=2|cpu=4,mem=8G|512M|cpu=00:01:00,mem=512M|1|acct|normal|gpu|2026-01-01T00:00:00|2026-01-01T00:02:00
12345.0|app|COMPLETED|0:0|100|4|400|00:01:00|cpu=4,mem=8G,gres/gpu=2|cpu=4,mem=8G|1G|cpu=00:01:00,mem=1G|1|acct|normal|gpu|2026-01-01T00:00:10|2026-01-01T00:01:50
",
    )
    .expect("accounting output");
    let sacct = write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &accounting_output);
    let sstat_output = tmpdir.path().join("accounting-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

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

    let text = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(text_stdout.contains("\nAccounting:\n"), "{text_stdout}");
    // Human text rounds to two decimals and binary units; JSON/CSV keep the
    // full precision checked below.
    for (key, value) in [
        ("source", "sacct"),
        ("allocated cpu hours", "0.13"),
        ("total cpu hours", "0.02"),
        ("allocated gpu hours", "0.07"),
        ("max rss", "1.0 GiB"),
    ] {
        assert_eq!(
            kv_value(&text_stdout, key).as_deref(),
            Some(value),
            "{key}:\n{text_stdout}"
        );
    }

    let json = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("stats json");
    assert_eq!(value["accounting"]["available"], Value::from(true));
    assert_eq!(value["accounting"]["rows"].as_array().unwrap().len(), 2);
    assert_eq!(
        value["accounting"]["summary"]["memory_basis"],
        Value::from("allocation_tres")
    );
    let cpu_hours = value["accounting"]["summary"]["allocated_cpu_hours"]
        .as_f64()
        .expect("allocated cpu hours");
    let consumed = value["accounting"]["summary"]["total_cpu_hours"]
        .as_f64()
        .expect("consumed cpu hours");
    assert!((consumed - 60.0 / 3600.0).abs() < 1e-10);
    assert!((cpu_hours - 0.133_333).abs() < 1e-6, "{cpu_hours}");
    assert_eq!(
        value["accounting"]["summary"]["max_rss_bytes"],
        Value::from(1_073_741_824_u64)
    );

    let csv = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--format",
            "csv",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&csv);
    let csv_stdout = stdout_text(&csv);
    assert!(csv_stdout.contains("job_id,accounting_available,accounting_reason"));
    assert!(csv_stdout.contains("\"12345\",\"true\""));

    let jsonl = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--accounting",
            "--format",
            "jsonl",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&jsonl);
    let jsonl_stdout = stdout_text(&jsonl);
    assert!(jsonl_stdout.contains("\"record_type\":\"accounting_summary\""));
    assert!(jsonl_stdout.contains("\"record_type\":\"accounting_row\""));
}
#[test]
fn stats_accounting_handles_empty_and_failed_sacct() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("accounting-empty-squeue.state");
    let sacct_state = tmpdir.path().join("accounting-empty-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let empty_accounting = tmpdir.path().join("accounting-empty.output");
    fs::write(&empty_accounting, "").expect("empty accounting");
    let sacct = write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &empty_accounting);
    let sstat_output = tmpdir.path().join("accounting-empty-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let empty = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&empty);
    let empty_json: Value = serde_json::from_str(&stdout_text(&empty)).expect("empty json");
    assert_eq!(empty_json["accounting"]["available"], Value::from(false));
    assert!(
        empty_json["accounting"]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no accounting rows")
    );

    let failed_sacct = write_fake_sacct_failure(tmpdir.path());
    let failed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--accounting",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            failed_sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    assert!(stderr_text(&failed).contains("sacct accounting query failed"));
}
#[test]
fn stats_accounting_empty_rows_keep_json_shape_stable() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("accounting-empty-shape-squeue.state");
    let sacct_state = tmpdir.path().join("accounting-empty-shape-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let accounting_output = tmpdir.path().join("accounting-empty-shape.output");
    fs::write(&accounting_output, "").expect("empty accounting");
    let sstat_output = tmpdir.path().join("accounting-empty-shape-sstat.output");
    fs::write(&sstat_output, "").expect("empty sstat");

    let output = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            write_fake_sstat(tmpdir.path(), &sstat_output)
                .to_str()
                .expect("path"),
            "--squeue-bin",
            write_fake_squeue(tmpdir.path(), &squeue_state)
                .to_str()
                .expect("path"),
            "--sacct-bin",
            write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &accounting_output)
                .to_str()
                .expect("path"),
        ],
    );
    assert_success(&output);
    let payload: Value = serde_json::from_str(&stdout_text(&output)).expect("stats json");
    assert_eq!(payload["accounting"]["available"], Value::from(false));
    assert_eq!(payload["accounting"]["source"], Value::from("sacct"));
    assert_eq!(payload["accounting"]["summary"], Value::Null);
    assert_eq!(
        payload["accounting"]["rows"].as_array().map(Vec::len),
        Some(0)
    );
    assert!(
        payload["accounting"]["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no accounting rows")
    );
}
#[test]
fn stats_malformed_sacct_accounting_reports_line_number() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("stats-bad-accounting-squeue.state");
    let sacct_state = tmpdir.path().join("stats-bad-accounting-sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let accounting_output = tmpdir.path().join("stats-bad-accounting.output");
    fs::write(
        &accounting_output,
        "\
JobIDRaw|JobName|State|ExitCode|ElapsedRaw|AllocCPUS|CPUTimeRAW|TotalCPU|AllocTRES|ReqTRES|MaxRSS|TRESUsageInTot|NNodes|Account|QOS|Partition|Start|End
12345|too|short
",
    )
    .expect("accounting output");
    let sacct = write_fake_sacct_accounting(tmpdir.path(), &sacct_state, &accounting_output);
    let sstat_output = tmpdir.path().join("stats-bad-accounting-sstat.output");
    fs::write(&sstat_output, "").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--accounting",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&stats);
    let stderr = stderr_text(&stats);
    assert!(stderr.contains("malformed sacct accounting output on line 2"));
    assert!(stderr.contains("expected 18 fields"));
}
#[test]
fn stats_command_supports_jsonl_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("stats-jsonl-squeue.state");
    let sacct_state = tmpdir.path().join("stats-jsonl-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("stats-jsonl.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.0|1|00:00:10|512M|1G|cpu=00:00:10,gres/gpuutil=65,gres/gpumem=1024M
12345.1|2|00:00:20|256M|512M|cpu=00:00:20
",
    )
    .expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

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

    let stats_jsonl = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "jsonl",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_jsonl);

    let stdout = stdout_text(&stats_jsonl);
    let records = stdout
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("jsonl record"))
        .collect::<Vec<_>>();
    let summary = records
        .iter()
        .find(|record| record["record_type"] == "summary")
        .expect("summary record");
    assert_eq!(summary["job_id"], Value::from("12345"));
    assert_eq!(summary["stats_source"], Value::from("sstat"));
    let steps = records
        .iter()
        .filter(|record| record["record_type"] == "step")
        .collect::<Vec<_>>();
    assert_eq!(steps.len(), 2, "{stdout}");
    assert_eq!(steps[0]["step"]["step_id"], Value::from("12345.0"));
    assert_eq!(steps[1]["step"]["step_id"], Value::from("12345.1"));
    assert!(
        records.iter().all(|record| matches!(
            record["record_type"].as_str(),
            Some("summary" | "note" | "step")
        )),
        "{stdout}"
    );
}
#[test]
fn stats_command_supports_csv_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch(tmpdir.path());
    let squeue_state = tmpdir.path().join("stats-csv-squeue.state");
    let sacct_state = tmpdir.path().join("stats-csv-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("stats-csv.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.0|1|00:00:10|512M|1G|cpu=00:00:10,gres/gpuutil=65,gres/gpumem=1024M
",
    )
    .expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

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

    let stats_csv = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "csv",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_csv);
    let stdout = stdout_text(&stats_csv);
    assert!(stdout.contains("job_id,scheduler_state,scheduler_source,stats_source"));
    assert!(stdout.contains("\"12345\",\"RUNNING\",\"squeue\",\"sstat\""));
}
#[test]
fn stats_command_prefers_sampler_metrics_when_present() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_metrics_compose(tmpdir.path(), &cache_dir);
    let enroot = write_fake_enroot(tmpdir.path());
    let srun = write_fake_srun(tmpdir.path());
    let sbatch = write_fake_sbatch_runs_script(tmpdir.path());
    let squeue_state = tmpdir.path().join("sampler-squeue.state");
    let sacct_state = tmpdir.path().join("sampler-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("sampler-sstat.output");
    fs::write(
        &sstat_output,
        "\
JobID|NTasks|AveCPU|AveRSS|MaxRSS|TRESUsageInAve
12345.0|1|00:00:11|512M|1G|cpu=00:00:11
",
    )
    .expect("sstat output");
    let _runtime_sstat = write_fake_sstat(tmpdir.path(), &sstat_output);
    let stats_sstat_fail = write_fake_sstat_failure(tmpdir.path());
    let gpu_output = tmpdir.path().join("nvidia-smi-gpu.output");
    fs::write(
        &gpu_output,
        "0, GPU-aaaa, NVIDIA H100, 91, 77, 4096, 8192, 55, 220, 300\n",
    )
    .expect("gpu output");
    let gpu_processes = tmpdir.path().join("nvidia-smi-proc.output");
    fs::write(&gpu_processes, "GPU-aaaa, 4242, python, 2048\n").expect("gpu proc output");
    let _nvidia_smi = write_fake_nvidia_smi(tmpdir.path(), &gpu_output, &gpu_processes);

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

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
            "--sstat-bin",
            stats_sstat_fail.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let value: Value = serde_json::from_str(&stdout_text(&stats)).expect("stats json");
    assert_eq!(value["source"], Value::from("sampler"));
    assert_eq!(
        value["sampler"]["gpu"]["gpus"][0]["utilization_gpu"],
        Value::from("91")
    );
    assert_eq!(
        value["sampler"]["gpu"]["processes"][0]["pid"],
        Value::from("4242")
    );
    assert_eq!(value["steps"][0]["step_id"], Value::from("12345.0"));
    assert_eq!(value["steps"][0]["gpu_count"], Value::Null);
    assert_eq!(value["steps"][0]["ave_cpu"], Value::from("00:00:11"));
    assert!(
        value["metrics_dir"]
            .as_str()
            .unwrap_or_default()
            .ends_with("/.hpc-compose/12345/metrics")
    );

    let stats_explicit = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--format",
            "json",
            "--sstat-bin",
            stats_sstat_fail.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_explicit);
    let explicit_value: Value =
        serde_json::from_str(&stdout_text(&stats_explicit)).expect("explicit stats json");
    assert_eq!(explicit_value["source"], Value::from("sampler"));
    assert_eq!(explicit_value["record"]["job_id"], Value::from("12345"));
    assert_eq!(
        explicit_value["sampler"]["gpu"]["processes"][0]["pid"],
        Value::from("4242")
    );
}
#[test]
fn stats_command_supports_explicit_job_id_without_metadata() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("stats-explicit-squeue.state");
    let sacct_state = tmpdir.path().join("stats-explicit-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);
    let sstat_output = tmpdir.path().join("sstat-explicit.output");
    fs::write(&sstat_output, "67890.0|1|00:00:02|64M|128M|cpu=00:00:02\n").expect("sstat output");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let stats_text = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "67890",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats_text);
    assert_eq!(
        stdout_text(&stats_text)
            .matches("GPU accounting metrics are unavailable")
            .count(),
        1
    );

    let stats = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "67890",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_success(&stats);
    let value: Value = serde_json::from_str(&stdout_text(&stats)).expect("stats json");
    assert_eq!(value["job_id"], Value::from("67890"));
    assert_eq!(value["available"], Value::from(true));
    assert!(value["record"].is_null());
}
#[test]
fn stats_command_reports_unavailable_for_pending_and_completed_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let sstat_output = tmpdir.path().join("sstat-empty.output");
    fs::write(&sstat_output, "").expect("empty sstat");
    let sstat = write_fake_sstat(tmpdir.path(), &sstat_output);

    let pending_squeue_state = tmpdir.path().join("pending-squeue.state");
    let pending_sacct_state = tmpdir.path().join("pending-sacct.state");
    fs::write(&pending_squeue_state, "PENDING\n").expect("pending squeue");
    fs::write(&pending_sacct_state, "NONE\n").expect("pending sacct");
    let pending_squeue = write_fake_squeue(tmpdir.path(), &pending_squeue_state);
    let pending_sacct = write_fake_sacct(tmpdir.path(), &pending_sacct_state);
    let pending = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            pending_squeue.to_str().expect("path"),
            "--sacct-bin",
            pending_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&pending);
    let pending_value: Value = serde_json::from_str(&stdout_text(&pending)).expect("pending json");
    assert_eq!(pending_value["available"], Value::from(false));
    assert!(
        pending_value["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("not running yet")
    );

    let completed_squeue_state = tmpdir.path().join("completed-squeue.state");
    let completed_sacct_state = tmpdir.path().join("completed-sacct.state");
    fs::write(&completed_squeue_state, "NONE\n").expect("completed squeue");
    fs::write(&completed_sacct_state, "COMPLETED\n").expect("completed sacct");
    let completed_squeue = write_fake_squeue(tmpdir.path(), &completed_squeue_state);
    let completed_sacct = write_fake_sacct(tmpdir.path(), &completed_sacct_state);
    let completed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "55555",
            "--format",
            "json",
            "--sstat-bin",
            sstat.to_str().expect("path"),
            "--squeue-bin",
            completed_squeue.to_str().expect("path"),
            "--sacct-bin",
            completed_sacct.to_str().expect("path"),
        ],
    );
    assert_success(&completed);
    let completed_value: Value =
        serde_json::from_str(&stdout_text(&completed)).expect("completed json");
    assert_eq!(completed_value["available"], Value::from(false));
    assert!(
        completed_value["reason"]
            .as_str()
            .unwrap_or_default()
            .contains("no longer running")
    );
}
#[test]
fn stats_command_surfaces_sstat_failures_and_malformed_output() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(tmpdir.path(), &cache_dir);
    let squeue_state = tmpdir.path().join("stats-fail-squeue.state");
    let sacct_state = tmpdir.path().join("stats-fail-sacct.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    fs::write(&sacct_state, "NONE\n").expect("sacct state");
    let squeue = write_fake_squeue(tmpdir.path(), &squeue_state);
    let sacct = write_fake_sacct(tmpdir.path(), &sacct_state);

    let sstat_fail = write_fake_sstat_failure(tmpdir.path());
    let failed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "42",
            "--sstat-bin",
            sstat_fail.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&failed);
    assert!(stderr_text(&failed).contains("sstat failed for job 42"));
    assert!(stderr_text(&failed).contains("job accounting unavailable"));

    let malformed_output = tmpdir.path().join("sstat-malformed.output");
    fs::write(&malformed_output, "12345.0|1|00:00:01\n").expect("malformed output");
    let sstat_bad = write_fake_sstat(tmpdir.path(), &malformed_output);
    let malformed = run_cli(
        tmpdir.path(),
        &[
            "stats",
            "-f",
            compose.to_str().expect("path"),
            "--job-id",
            "12345",
            "--sstat-bin",
            sstat_bad.to_str().expect("path"),
            "--squeue-bin",
            squeue.to_str().expect("path"),
            "--sacct-bin",
            sacct.to_str().expect("path"),
        ],
    );
    assert_failure(&malformed);
    assert!(stderr_text(&malformed).contains("malformed sstat output"));
}
#[test]
fn diff_command_reports_compact_resource_and_outcome_changes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");

    let first_snapshot = r#"
name: demo
runtime:
  backend: pyxis
slurm:
  time: "00:10:00"
  cpus_per_task: 2
  mem: 4G
services:
  app:
    image: python:3.10
    command:
      - python
      - train.py
"#;
    let second_snapshot = r#"
name: demo
runtime:
  backend: pyxis
slurm:
  time: "00:20:00"
  cpus_per_task: 4
  mem: 8G
services:
  app:
    image: python:3.11
    command:
      - python
      - train.py
"#;
    let first_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(first_snapshot.to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let second_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(second_snapshot.to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let mut first = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "11111",
        SubmissionBackend::Local,
        &first_options,
    )
    .expect("first record");
    first.submitted_at = 10;
    let mut second = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "22222",
        SubmissionBackend::Local,
        &second_options,
    )
    .expect("second record");
    second.submitted_at = 20;
    first.provenance = Some(JobProvenance {
        tool_version: "0.0.1".to_string(),
        git: Some(GitProvenance {
            sha: "aaaaaaa".to_string(),
            dirty: false,
            branch: Some("main".to_string()),
        }),
        image_refs: std::collections::BTreeMap::new(),
        image_digests: std::collections::BTreeMap::new(),
        staged_inputs: std::collections::BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    second.provenance = Some(JobProvenance {
        tool_version: "0.0.2".to_string(),
        git: Some(GitProvenance {
            sha: "bbbbbbb".to_string(),
            dirty: true,
            branch: Some("main".to_string()),
        }),
        image_refs: std::collections::BTreeMap::new(),
        image_digests: std::collections::BTreeMap::new(),
        staged_inputs: std::collections::BTreeMap::new(),
        source_content_hash: None,
        service_wraps: std::collections::BTreeMap::new(),
    });
    write_submission_record(&first).expect("write first");
    write_submission_record(&second).expect("write second");
    let first_state_path = state_path_for_record(&first);
    let second_state_path = state_path_for_record(&second);
    fs::create_dir_all(first_state_path.parent().unwrap()).expect("first state dir");
    fs::create_dir_all(second_state_path.parent().unwrap()).expect("second state dir");
    fs::write(
        &first_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "FAILED",
            "job_exit_code": 1,
            "supervisor_pid": null,
            "services": [{"service_name": "app", "last_exit_code": 1}]
        }))
        .expect("first state json"),
    )
    .expect("first state");
    fs::write(
        &second_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "supervisor_pid": null,
            "services": [{"service_name": "app", "last_exit_code": 0, "completed_successfully": true}]
        }))
        .expect("second state json"),
    )
    .expect("second state");

    let text = run_cli(tmpdir.path(), &["diff", "11111", "22222"]);
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(text_stdout.contains("11111"));
    assert!(text_stdout.contains("22222"));
    assert!(text_stdout.contains("scheduler.state"));
    assert!(text_stdout.contains("slurm.time"));
    assert!(text_stdout.contains("services.app.image"));

    let json = run_cli(
        tmpdir.path(),
        &["diff", "11111", "22222", "--format", "json"],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("diff json");
    assert_eq!(value["left"]["job_id"], Value::from("11111"));
    assert_eq!(value["right"]["job_id"], Value::from("22222"));
    assert!(
        value["resource_changes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|change| change["path"] == "slurm.time")
    );
    // Provenance pinned on each record (#9) is surfaced as provenance_changes.
    let provenance_changes = value["provenance_changes"]
        .as_array()
        .expect("provenance_changes array");
    assert!(
        provenance_changes
            .iter()
            .any(|change| change["path"] == "provenance.tool_version")
    );
    assert!(
        provenance_changes
            .iter()
            .any(|change| change["path"] == "provenance.git.sha")
    );
    assert!(text_stdout.contains("provenance.tool_version"));

    let third = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "33333",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("third record");
    write_submission_record(&third).expect("write third");
    let missing_snapshot = run_cli(tmpdir.path(), &["diff", "11111", "33333"]);
    assert_success(&missing_snapshot);
    assert!(stdout_text(&missing_snapshot).contains("config snapshot unavailable"));
}
#[test]
fn diff_malformed_config_snapshot_reports_note_and_keeps_outcome_changes() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");

    let left_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some("slurm: [not valid".to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let right_options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(
            "slurm:\n  time: \"00:20:00\"\nservices:\n  app:\n    image: python:3.11\n".to_string(),
        ),
        ..SubmissionRecordBuildOptions::default()
    };
    let mut left = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "44444",
        SubmissionBackend::Local,
        &left_options,
    )
    .expect("left record");
    left.submitted_at = 10;
    let mut right = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "55555",
        SubmissionBackend::Local,
        &right_options,
    )
    .expect("right record");
    right.submitted_at = 20;
    write_submission_record(&left).expect("write left");
    write_submission_record(&right).expect("write right");

    let left_state_path = state_path_for_record(&left);
    let right_state_path = state_path_for_record(&right);
    fs::create_dir_all(left_state_path.parent().unwrap()).expect("left state dir");
    fs::create_dir_all(right_state_path.parent().unwrap()).expect("right state dir");
    fs::write(
        &left_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{"service_name": "app", "last_exit_code": 0, "completed_successfully": true}]
        }))
        .expect("left state json"),
    )
    .expect("left state");
    fs::write(
        &right_state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "FAILED",
            "job_exit_code": 7,
            "services": [{"service_name": "app", "last_exit_code": 7}]
        }))
        .expect("right state json"),
    )
    .expect("right state");

    let diff = run_cli(
        tmpdir.path(),
        &["diff", "44444", "55555", "--format", "json"],
    );
    assert_success(&diff);
    let value: Value = serde_json::from_str(&stdout_text(&diff)).expect("diff json");
    assert!(
        value["notes"]
            .as_array()
            .expect("notes")
            .iter()
            .any(|note| note.as_str().is_some_and(
                |note| note.contains("config snapshot for job 44444 could not be parsed")
            ))
    );
    assert!(
        value["outcome_changes"]
            .as_array()
            .expect("outcome changes")
            .iter()
            .any(|change| change["path"] == "scheduler.state")
    );
    assert!(
        value["outcome_changes"]
            .as_array()
            .expect("outcome changes")
            .iter()
            .any(|change| change["path"] == "services.app.last_exit_code")
    );
}
/// Builds and persists a completed local record with the given config snapshot
/// and a written state file, returning the record so callers can reference it.
fn write_matrix_record(
    compose: &std::path::Path,
    project: &std::path::Path,
    script: &std::path::Path,
    plan: &hpc_compose::runtime_plan::RuntimePlan,
    job_id: &str,
    config_snapshot_yaml: &str,
) -> SubmissionRecord {
    let options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(config_snapshot_yaml.to_string()),
        ..SubmissionRecordBuildOptions::default()
    };
    let record = build_submission_record_with_backend_and_options(
        compose,
        project,
        script,
        plan,
        job_id,
        SubmissionBackend::Local,
        &options,
    )
    .expect("matrix record");
    write_submission_record(&record).expect("write matrix record");
    let state_path = state_path_for_record(&record);
    fs::create_dir_all(state_path.parent().unwrap()).expect("state dir");
    fs::write(
        &state_path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "backend": "local",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{"service_name": "app", "last_exit_code": 0, "completed_successfully": true}]
        }))
        .expect("state json"),
    )
    .expect("write state");
    record
}
#[test]
fn diff_jobs_builds_nway_matrix_text_and_csv() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");

    // Same partition across all three; differing time + per-service image.
    let snapshot = |time: &str, image: &str| {
        format!(
            "name: demo\nslurm:\n  partition: gpu\n  time: \"{time}\"\nservices:\n  app:\n    image: {image}\n",
        )
    };
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "11111",
        &snapshot("00:10:00", "python:3.10"),
    );
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "22222",
        &snapshot("00:20:00", "python:3.11"),
    );
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "33333",
        &snapshot("00:30:00", "python:3.12"),
    );

    // JSON: assert the run columns and a differing row's positionally-aligned cells.
    let json = run_cli(
        tmpdir.path(),
        &[
            "diff",
            "--jobs",
            "11111,22222,33333",
            "--matrix-format",
            "json",
        ],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("matrix json");
    let runs = value["runs"].as_array().expect("runs array");
    assert_eq!(
        runs.iter()
            .map(|run| run["job_id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["11111", "22222", "33333"]
    );
    let rows = value["rows"].as_array().expect("rows array");
    let time_row = rows
        .iter()
        .find(|row| row["path"] == "slurm.time")
        .expect("time row present");
    assert_eq!(time_row["section"], "resources");
    assert_eq!(
        time_row["values"]
            .as_array()
            .unwrap()
            .iter()
            .map(|cell| cell.as_str().unwrap())
            .collect::<Vec<_>>(),
        ["00:10:00", "00:20:00", "00:30:00"]
    );
    // The identical partition field is collapsed (no row).
    assert!(!rows.iter().any(|row| row["path"] == "slurm.partition"));

    // Text: legend lists every run, and differing rows are shown.
    let text = run_cli(tmpdir.path(), &["diff", "--jobs", "11111,22222,33333"]);
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(text_stdout.contains("11111"));
    assert!(text_stdout.contains("22222"));
    assert!(text_stdout.contains("33333"));
    assert!(text_stdout.contains("slurm.time"));
    assert!(text_stdout.contains("services.app.image"));

    // CSV: header is section,field,<job_id>... with quoted cells. The unified
    // `--format` spelling selects it (the JSON call above keeps covering the
    // hidden `--matrix-format` alias).
    let csv = run_cli(
        tmpdir.path(),
        &["diff", "--jobs", "11111,22222,33333", "--format", "csv"],
    );
    assert_success(&csv);
    let csv_stdout = stdout_text(&csv);
    let header = csv_stdout.lines().next().expect("csv header");
    assert_eq!(
        header,
        "\"section\",\"field\",\"11111\",\"22222\",\"33333\""
    );
    assert!(csv_stdout.lines().any(|line| {
        line.starts_with("\"resources\",\"slurm.time\",")
            && line.contains("\"00:10:00\"")
            && line.contains("\"00:30:00\"")
    }));

    // CSV is matrix-only: a pairwise comparison rejects it as a usage error.
    let pairwise_csv = run_cli(
        tmpdir.path(),
        &["diff", "11111", "22222", "--format", "csv"],
    );
    assert_eq!(pairwise_csv.status.code(), Some(2));
    assert!(
        stderr_text(&pairwise_csv).contains("pairwise diff does not support --format csv"),
        "{}",
        stderr_text(&pairwise_csv)
    );
}
#[test]
fn diff_single_job_bails_without_second_id() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    write_matrix_record(
        &compose,
        &project,
        &script,
        &plan,
        "90001",
        "name: demo\nservices:\n  app:\n    image: python:3.10\n",
    );

    // A single positional id (pairwise mode missing its second id) bails clearly.
    let output = run_cli(tmpdir.path(), &["diff", "90001"]);
    assert!(!output.status.success());
    assert!(stderr_text(&output).contains("pairwise diff requires two tracked job ids"));
}
/// Writes the `diff --against-spec` compose fixture: a swappable image tag and
/// an env value interpolated from `$SPEC_DIFF_LR` (default 0.001), so both a
/// file edit and an env-only change can be exercised.
fn write_spec_diff_compose(
    project: &std::path::Path,
    cache_dir: &std::path::Path,
    image: &str,
) -> PathBuf {
    write_compose(
        project,
        "compose.yaml",
        &format!(
            r#"
name: demo
slurm:
  job_name: demo
  time: "00:10:00"
  cache_dir: {cache}
services:
  app:
    image: {image}
    command:
      - python
      - train.py
    environment:
      LEARNING_RATE: "${{SPEC_DIFF_LR:-0.001}}"
"#,
            cache = cache_dir.display(),
        ),
    )
}
/// Mints an effective-config snapshot through the same pipeline `up` uses (the
/// `config` command serializes the identical redacted effective config) and
/// persists it on a tracked record, so `diff --against-spec` compares
/// effective-vs-effective exactly like a real submission.
fn write_spec_diff_record(
    cwd: &std::path::Path,
    compose: &std::path::Path,
    project: &std::path::Path,
    script: &std::path::Path,
    plan: &hpc_compose::runtime_plan::RuntimePlan,
    job_id: &str,
    lr: &str,
) -> SubmissionRecord {
    let config = run_cli_with_env(
        cwd,
        &["config", "-f", compose.to_str().expect("path")],
        &[("SPEC_DIFF_LR", lr)],
    );
    assert_success(&config);
    let snapshot_yaml = stdout_text(&config);
    assert!(
        snapshot_yaml.contains("LEARNING_RATE"),
        "snapshot must carry the interpolated env value:\n{snapshot_yaml}"
    );
    let options = SubmissionRecordBuildOptions {
        config_snapshot_yaml: Some(snapshot_yaml),
        ..SubmissionRecordBuildOptions::default()
    };
    let record = build_submission_record_with_backend_and_options(
        compose,
        project,
        script,
        plan,
        job_id,
        SubmissionBackend::Local,
        &options,
    )
    .expect("spec diff record");
    write_submission_record(&record).expect("write spec diff record");
    record
}
#[test]
fn diff_against_spec_reports_file_and_env_changes_since_snapshot() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_spec_diff_compose(&project, &cache_dir, "python:3.11-slim");
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    write_spec_diff_record(
        tmpdir.path(),
        &compose,
        &project,
        &script,
        &plan,
        "31111",
        "0.001",
    );

    // Untouched file + same env -> explicitly no changes (latest record is
    // resolved without --job-id).
    let clean = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.001")],
    );
    assert_success(&clean);
    assert!(
        stdout_text(&clean).contains("no changes since job 31111"),
        "expected the clean banner, got:\n{}",
        stdout_text(&clean)
    );

    // Edit the compose file (image tag) AND change the env var: both surface,
    // the env change at its resolved path even though the file text for it is
    // untouched.
    write_spec_diff_compose(&project, &cache_dir, "python:3.12-slim");
    let drifted = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--job-id",
            "31111",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_success(&drifted);
    let text = stdout_text(&drifted);
    assert!(text.contains("changes since job 31111"), "got:\n{text}");
    assert!(text.contains("services.app.image"), "got:\n{text}");
    assert!(
        text.contains("python:3.11-slim -> python:3.12-slim"),
        "got:\n{text}"
    );
    assert!(
        text.contains("services.app.environment.LEARNING_RATE"),
        "got:\n{text}"
    );

    // JSON carries the same rows under the versioned diff-spec envelope; left
    // is the past run's snapshot, right is the current spec.
    let json = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_success(&json);
    let value: Value = serde_json::from_str(&stdout_text(&json)).expect("diff-spec json");
    assert_eq!(value["schema_version"], Value::from(1));
    assert_eq!(value["job_id"], Value::from("31111"));
    assert!(
        value["resource_changes"]
            .as_array()
            .expect("resource changes")
            .iter()
            .any(|change| change["path"] == "services.app.image")
    );
    assert!(
        value["config_changes"]
            .as_array()
            .expect("config changes")
            .iter()
            .any(
                |change| change["path"] == "services.app.environment.LEARNING_RATE"
                    && change["left"] == "0.001"
                    && change["right"] == "0.002"
            )
    );
}
#[test]
fn diff_against_spec_fail_on_change_gates_exit_code() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_spec_diff_compose(&project, &cache_dir, "python:3.11-slim");
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    write_spec_diff_record(
        tmpdir.path(),
        &compose,
        &project,
        &script,
        &plan,
        "31112",
        "0.001",
    );

    // No drift -> exit 0 with or without the gate.
    let clean = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--fail-on-change",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.001")],
    );
    assert_success(&clean);
    assert!(stdout_text(&clean).contains("no changes since job 31112"));

    // Drift (env-only change) -> the report still prints on stdout, and the
    // gate fails the command with the generic first-party code 1.
    let gated = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--fail-on-change",
            "-f",
            compose.to_str().expect("path"),
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_failure(&gated);
    assert_eq!(gated.status.code(), Some(1));
    assert!(stdout_text(&gated).contains("services.app.environment.LEARNING_RATE"));
    assert!(stderr_text(&gated).contains("config changed since job 31112"));

    // JSON mode: the full diff-spec envelope is still flushed to stdout before
    // the gate fails the command.
    let gated_json = run_cli_with_env(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--fail-on-change",
            "-f",
            compose.to_str().expect("path"),
            "--format",
            "json",
        ],
        &[("SPEC_DIFF_LR", "0.002")],
    );
    assert_failure(&gated_json);
    assert_eq!(gated_json.status.code(), Some(1));
    let value: Value = serde_json::from_str(&stdout_text(&gated_json)).expect("diff-spec json");
    assert_eq!(value["schema_version"], Value::from(1));
    assert!(
        value["config_changes"]
            .as_array()
            .expect("config changes")
            .iter()
            .any(|change| change["path"] == "services.app.environment.LEARNING_RATE")
    );
}
#[test]
fn diff_against_spec_without_snapshot_bails_cleanly() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_spec_diff_compose(&project, &cache_dir, "python:3.11-slim");
    let plan = runtime_plan(&compose);
    let script = project.join("job.sbatch");
    fs::write(&script, "#!/bin/bash\n").expect("script");
    // A record built without a config snapshot (like `run`-style submissions
    // and pre-snapshot records).
    let record = build_submission_record_with_backend_and_options(
        &compose,
        &project,
        &script,
        &plan,
        "32222",
        SubmissionBackend::Local,
        &SubmissionRecordBuildOptions::default(),
    )
    .expect("record without snapshot");
    write_submission_record(&record).expect("write record");

    let output = run_cli(
        tmpdir.path(),
        &[
            "diff",
            "--against-spec",
            "--job-id",
            "32222",
            "-f",
            compose.to_str().expect("path"),
        ],
    );
    assert_failure(&output);
    assert!(
        stderr_text(&output).contains("has no config snapshot to compare against"),
        "expected the clean no-snapshot bail, got:\n{}",
        stderr_text(&output)
    );
}
struct ArchivedMetricsFixture {
    _tmpdir: tempfile::TempDir,
    archive_root: PathBuf,
    unrelated_cwd: PathBuf,
    missing_bin: PathBuf,
}

impl ArchivedMetricsFixture {
    fn build() -> Self {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let archive_root = tmpdir.path().join("moved-archive");
        let meta_dir = archive_root.join(".hpc-compose");
        let jobs_dir = meta_dir.join("jobs");
        fs::create_dir_all(&jobs_dir).expect("jobs dir");

        struct RunSpec<'a> {
            job_id: &'a str,
            submitted_at: u64,
            started_at: u64,
            ready_at: u64,
            finished_at: u64,
            gpu_util: &'a str,
            gpu_mem: &'a str,
            resumed_broken_symlink: bool,
        }

        let write_run = |spec: RunSpec<'_>| {
            let job_id = spec.job_id;
            let orig_root = format!("/old-cluster/scratch/proj/.hpc-compose/{job_id}");
            let record_json = serde_json::json!({
                "schema_version": 3,
                "backend": "slurm",
                "kind": "main",
                "job_id": job_id,
                "submitted_at": spec.submitted_at,
                "compose_file": "/old-cluster/scratch/proj/compose.yaml",
                "submit_dir": "/old-cluster/scratch/proj",
                "script_path": "/old-cluster/scratch/proj/hpc-compose.sbatch",
                "cache_dir": "/old-cluster/scratch/cache",
                "runtime_root": null,
                "batch_log": format!("/old-cluster/scratch/proj/.hpc-compose/logs/hpc-compose-{job_id}.out"),
                "batch_log_managed": false,
                "service_logs": {
                    "server": format!("{orig_root}/logs/server.log")
                },
                "config_snapshot_yaml": format!("name: bench\nslurm:\n  gpus: 1\nservices:\n  server:\n    image: vllm/vllm-openai@sha256:aaaa\n    environment:\n      TAG: run-{job_id}\n"),
            });
            fs::write(
                jobs_dir.join(format!("{job_id}.json")),
                serde_json::to_string_pretty(&record_json).expect("record json"),
            )
            .expect("write record");

            let job_dir = meta_dir.join(job_id);
            let data_root = if spec.resumed_broken_symlink {
                let attempt_dir = job_dir.join("attempts/2");
                fs::create_dir_all(&attempt_dir).expect("attempt dir");
                #[cfg(unix)]
                {
                    use std::os::unix::fs::symlink;
                    let _ = symlink(
                        "/old-cluster/nonexistent/attempts/2/state.json",
                        job_dir.join("state.json"),
                    );
                    let _ = symlink(
                        "/old-cluster/nonexistent/attempts/2/host.json",
                        job_dir.join("host.json"),
                    );
                    let _ = symlink(
                        "/old-cluster/nonexistent/attempts/2/metrics",
                        job_dir.join("metrics"),
                    );
                    let _ = symlink(
                        "/old-cluster/nonexistent/attempts/2/logs",
                        job_dir.join("logs"),
                    );
                }
                attempt_dir
            } else {
                fs::create_dir_all(&job_dir).expect("job dir");
                job_dir
            };

            let logs_dir = data_root.join("logs");
            let metrics_dir = data_root.join("metrics");
            fs::create_dir_all(&logs_dir).expect("logs dir");
            fs::create_dir_all(&metrics_dir).expect("metrics dir");
            fs::write(
                logs_dir.join("server.log"),
                format!("server ready for {job_id}\n"),
            )
            .expect("write server.log");

            fs::write(
                data_root.join("state.json"),
                serde_json::to_string_pretty(&serde_json::json!({
                    "job_id": job_id,
                    "job_status": "COMPLETED",
                    "job_exit_code": 0,
                    "attempt": if spec.resumed_broken_symlink { 2 } else { 1 },
                    "services": [{
                        "service_name": "server",
                        "step_name": "hpc-compose:server",
                        "healthy": true,
                        "completed_successfully": true,
                        "readiness_configured": true,
                        "last_exit_code": 0,
                        "started_at": spec.started_at,
                        "ready_at": spec.ready_at,
                        "finished_at": spec.finished_at,
                        "stop_reason": "completed_trigger"
                    }]
                }))
                .expect("state json"),
            )
            .expect("write state");

            fs::write(
                data_root.join("host.json"),
                serde_json::to_string_pretty(&serde_json::json!({
                    "schema_version": 1,
                    "captured_at_unix": spec.started_at,
                    "nodelist": "gpu-node01",
                    "node_count": 1,
                    "primary_node": "gpu-node01",
                    "kernel": "6.8.0-generic",
                    "arch": "x86_64",
                    "slurm_version": "slurm 24.05.3",
                    "runtime_backend": "pyxis",
                    "gpus": [{"name": "NVIDIA H100 80GB HBM3", "driver_version": "550.90.07", "memory_total_mib": 81559}]
                }))
                .expect("host json"),
            )
            .expect("write host.json");

            fs::write(
                metrics_dir.join("meta.json"),
                r#"{"sampler_pid": 1, "interval_seconds": 5, "collectors": [{"name":"gpu","enabled":true,"available":true,"last_sampled_at":"2026-12-07T10:00:25Z","coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false,"degraded_ticks":0}}]}"#,
            )
            .expect("write meta.json");
            fs::write(
                metrics_dir.join("gpu.jsonl"),
                format!(
                    concat!(
                        "{{\"sampled_at\":\"2026-12-07T10:00:15Z\",\"node\":\"gpu-node01\",\"index\":\"0\",\"utilization_gpu\":\"{u}\",\"memory_used_mib\":\"{m}\",\"memory_total_mib\":\"81559\"}}\n",
                        "{{\"sampled_at\":\"2026-12-07T10:00:20Z\",\"node\":\"gpu-node01\",\"index\":\"0\",\"utilization_gpu\":\"{u}\",\"memory_used_mib\":\"{m}\",\"memory_total_mib\":\"81559\"}}\n",
                        "{{\"sampled_at\":\"2026-12-07T10:00:25Z\",\"node\":\"gpu-node01\",\"index\":\"0\",\"utilization_gpu\":\"{u}\",\"memory_used_mib\":\"{m}\",\"memory_total_mib\":\"81559\"}}\n"
                    ),
                    u = spec.gpu_util,
                    m = spec.gpu_mem
                ),
            )
            .expect("write gpu.jsonl");
            fs::write(
                metrics_dir.join("coverage.jsonl"),
                format!(
                    concat!(
                        "{{\"ts\":{t1},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                        "{{\"ts\":{t2},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                        "{{\"ts\":{t3},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
                    ),
                    t1 = 1_796_637_615u64,
                    t2 = 1_796_637_620u64,
                    t3 = 1_796_637_625u64,
                ),
            )
            .expect("write coverage.jsonl");
        };

        write_run(RunSpec {
            job_id: "101",
            submitted_at: 1_796_637_600,
            started_at: 1_796_637_610,
            ready_at: 1_796_637_615,
            finished_at: 1_796_637_630,
            gpu_util: "80",
            gpu_mem: "40000",
            resumed_broken_symlink: false,
        });
        write_run(RunSpec {
            job_id: "102",
            submitted_at: 1_796_637_600,
            started_at: 1_796_637_612,
            ready_at: 1_796_637_620,
            finished_at: 1_796_637_642,
            gpu_util: "40",
            gpu_mem: "60000",
            resumed_broken_symlink: true,
        });

        let unrelated_cwd = tmpdir.path().join("unrelated-cwd");
        fs::create_dir_all(&unrelated_cwd).expect("cwd");
        let missing_bin = tmpdir.path().join("definitely-missing-slurm-bin");
        Self {
            _tmpdir: tmpdir,
            archive_root,
            unrelated_cwd,
            missing_bin,
        }
    }

    fn archive_arg(&self) -> &str {
        self.archive_root.to_str().expect("archive path")
    }

    fn missing_arg(&self) -> &str {
        self.missing_bin.to_str().expect("missing bin")
    }
}

#[test]
fn archive_root_offline_status_ps_and_logs_resolve_broken_symlink_attempts() {
    let fixture = ArchivedMetricsFixture::build();

    let status_out = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "status",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "102",
            "--squeue-bin",
            fixture.missing_arg(),
            "--sacct-bin",
            fixture.missing_arg(),
            "--format",
            "json",
        ],
    );
    assert_success(&status_out);
    let status_json: Value = serde_json::from_str(&stdout_text(&status_out)).expect("status json");
    assert_eq!(status_json["scheduler"]["state"], "COMPLETED");
    assert_eq!(status_json["attempt"], 2);
    assert_eq!(status_json["services"][0]["ready_at"], 1_796_637_620);

    let ps_out = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "ps",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "102",
            "--squeue-bin",
            fixture.missing_arg(),
            "--sacct-bin",
            fixture.missing_arg(),
            "--format",
            "json",
        ],
    );
    assert_success(&ps_out);
    let ps_json: Value = serde_json::from_str(&stdout_text(&ps_out)).expect("ps json");
    assert_eq!(ps_json["services"][0]["stop_reason"], "completed_trigger");

    let logs_out = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "logs",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "102",
        ],
    );
    assert_success(&logs_out);
    assert!(stdout_text(&logs_out).contains("server ready for 102"));
}

#[test]
fn archive_root_offline_stats_summary_and_diff_jobs_csv_report_measured_metrics() {
    let fixture = ArchivedMetricsFixture::build();

    let stats_out = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "stats",
            "--summary",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "101",
            "--squeue-bin",
            fixture.missing_arg(),
            "--sacct-bin",
            fixture.missing_arg(),
            "--sstat-bin",
            fixture.missing_arg(),
            "--format",
            "json",
        ],
    );
    assert_success(&stats_out);
    let stats_json: Value = serde_json::from_str(&stdout_text(&stats_out)).expect("stats json");
    assert_eq!(
        stats_json["host_facts"]["gpus"][0]["name"],
        "NVIDIA H100 80GB HBM3"
    );
    assert_eq!(stats_json["summary"]["queue_wait_seconds"], 10);
    assert_eq!(stats_json["summary"]["time_to_ready_seconds"], 5);
    assert_eq!(stats_json["summary"]["wall_seconds"], 20);
    assert_eq!(stats_json["summary"]["peak_gpu_memory_mib"], 40000);
    assert_eq!(stats_json["summary"]["gpu_util_pct"]["mean"], 80.0);

    let stats_text = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "-v",
            "stats",
            "--summary",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "101",
            "--squeue-bin",
            fixture.missing_arg(),
            "--sacct-bin",
            fixture.missing_arg(),
            "--sstat-bin",
            fixture.missing_arg(),
        ],
    );
    assert_success(&stats_text);
    let text = stdout_text(&stats_text);
    assert!(text.contains("Host facts:"), "{text}");
    assert!(text.contains("Summary:"), "{text}");
    assert!(text.contains("NVIDIA H100 80GB HBM3"), "{text}");

    let diff_csv = run_cli(
        &fixture.unrelated_cwd,
        &[
            "--offline",
            "diff",
            "--jobs",
            "101,102",
            "--archive-root",
            fixture.archive_arg(),
            "--squeue-bin",
            fixture.missing_arg(),
            "--sacct-bin",
            fixture.missing_arg(),
            "--format",
            "csv",
        ],
    );
    assert_success(&diff_csv);
    let csv = stdout_text(&diff_csv);
    assert!(
        csv.contains("\"metrics\",\"queue_wait_s\",\"10\",\"12\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"time_to_ready_s\",\"5\",\"8\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"wall_s\",\"20\",\"30\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"gpu_util_mean_pct\",\"80.00\",\"40.00\""),
        "{csv}"
    );
    assert!(
        csv.contains("\"metrics\",\"gpu_mem_peak_mib\",\"40000\",\"60000\""),
        "{csv}"
    );
}

#[test]
fn archive_root_rejects_job_id_traversal_and_mutating_subcommands() {
    let fixture = ArchivedMetricsFixture::build();

    let traversal = run_cli(
        &fixture.unrelated_cwd,
        &[
            "status",
            "--archive-root",
            fixture.archive_arg(),
            "--job-id",
            "../outside",
        ],
    );
    assert_failure(&traversal);

    for subcmd in ["clean", "down", "cancel"] {
        let mutating = run_cli(
            &fixture.unrelated_cwd,
            &[subcmd, "--archive-root", fixture.archive_arg()],
        );
        assert_failure(&mutating);
    }
}

struct RunningJobsInsightFixture {
    _tmpdir: tempfile::TempDir,
    proj: PathBuf,
    squeue_state: PathBuf,
    sacct_state: PathBuf,
    squeue: PathBuf,
    sacct: PathBuf,
}

impl RunningJobsInsightFixture {
    const BASE_UNIX: u64 = 1_796_119_200;

    fn stamp(tick: u64) -> String {
        let offset = tick * 5;
        format!("2026-12-01T10:{:02}:{:02}Z", offset / 60, offset % 60)
    }

    fn build() -> Self {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path();
        let proj = root.join("proj");
        fs::create_dir_all(proj.join(".hpc-compose/jobs")).expect("jobs dir");
        let compose = write_compose(
            &proj,
            "compose.yaml",
            r#"
services:
  api:
    image: alpine
    command: sleep 600
    readiness: { type: tcp, port: 8000 }
  trainer:
    image: alpine
    command: sleep 600
    readiness: { type: log, pattern: "epoch 1" }
    depends_on: { api: { condition: service_healthy } }
  eval:
    image: alpine
    command: sleep 600
    depends_on: { trainer: { condition: service_healthy } }
"#,
        );
        let write_record = |job_id: &str, services: &[&str]| {
            let service_logs: BTreeMap<String, PathBuf> = services
                .iter()
                .map(|name| {
                    (
                        name.to_string(),
                        proj.join(format!(".hpc-compose/{job_id}/logs/{name}.log")),
                    )
                })
                .collect();
            fs::write(
                proj.join(format!(".hpc-compose/jobs/{job_id}.json")),
                serde_json::json!({
                    "schema_version": 3,
                    "backend": "slurm",
                    "kind": "main",
                    "job_id": job_id,
                    "submitted_at": Self::BASE_UNIX - 60,
                    "compose_file": compose,
                    "submit_dir": proj,
                    "script_path": proj.join("run.sbatch"),
                    "cache_dir": root.join("cache"),
                    "batch_log": proj.join(format!(".hpc-compose/logs/hpc-compose-{job_id}.out")),
                    "batch_log_managed": true,
                    "service_logs": service_logs,
                })
                .to_string(),
            )
            .expect("write record");
        };

        write_record("77002", &["api", "trainer", "eval"]);
        let gpu_job = proj.join(".hpc-compose/77002");
        let metrics = gpu_job.join("metrics");
        fs::create_dir_all(&metrics).expect("metrics dir");
        fs::write(
            gpu_job.join("state.json"),
            serde_json::json!({
                "state_schema_version": 1,
                "revision": 9,
                "updated_at_unix": Self::BASE_UNIX + 1_000,
                "backend": "slurm",
                "job_status": "RUNNING",
                "lifecycle": "running",
                "job_started_at": Self::BASE_UNIX,
                "services": [
                    {
                        "service_name": "api",
                        "step_name": "hpc-compose:api",
                        "launcher_pid": 4101,
                        "healthy": true,
                        "readiness_configured": true,
                        "started_at": Self::BASE_UNIX + 1,
                        "ready_at": Self::BASE_UNIX + 4,
                        "nodelist": "node01"
                    },
                    {
                        "service_name": "trainer",
                        "step_name": "hpc-compose:trainer",
                        "launcher_pid": 4102,
                        "healthy": false,
                        "readiness_configured": true,
                        "started_at": Self::BASE_UNIX + 5,
                        "nodelist": "node01"
                    }
                ]
            })
            .to_string(),
        )
        .expect("state.json");
        fs::write(metrics.join("meta.json"), r#"{"interval_seconds": 5}"#).expect("meta.json");
        let gpu_row = |tick: u64, index: u32, util: u32| {
            let row = serde_json::json!({
                "sampled_at": Self::stamp(tick),
                "node": "node01",
                "collector": "nvidia-smi",
                "vendor": "nvidia",
                "device_kind": "gpu",
                "index": index.to_string(),
                "uuid": format!("GPU-node01-{index}"),
                "name": "NVIDIA A100-SXM4-80GB",
                "utilization_gpu": util.to_string(),
                "utilization_memory": "40",
                "memory_used_mib": "40000",
                "memory_total_mib": "81920",
                "temperature_c": "60",
                "power_draw_w": "250.0",
                "power_limit_w": "400.0",
            });
            format!("{row}\n")
        };
        let coverage_row = |tick: u64, collector: &str, observed_nodes: u32| {
            let row = serde_json::json!({
                "sampled_at": Self::stamp(tick),
                "ts": Self::BASE_UNIX + tick * 5,
                "collector": collector,
                "scope": "allocation",
                "expected_nodes": 1,
                "observed_nodes": observed_nodes,
                "degraded": observed_nodes < 1,
            });
            format!("{row}\n")
        };
        let (mut gpu_rows, mut cpu_rows, mut coverage_rows) =
            (String::new(), String::new(), String::new());
        for tick in 1..=200_u64 {
            let busy = tick % 6 < 4;
            gpu_rows.push_str(&gpu_row(tick, 0, if busy { 95 } else { 30 }));
            gpu_rows.push_str(&gpu_row(tick, 1, if busy { 85 } else { 20 }));
            let cpu = serde_json::json!({
                "sampled_at": Self::stamp(tick),
                "node": "node01",
                "cpu_util_pct": 40.0,
                "core_count": 76,
                "loadavg_1m": 12.5,
            });
            cpu_rows.push_str(&format!("{cpu}\n"));
            for collector in ["gpu", "cpu"] {
                coverage_rows.push_str(&coverage_row(tick, collector, 1));
            }
        }
        fs::write(metrics.join("gpu.jsonl"), gpu_rows).expect("gpu.jsonl");
        fs::write(metrics.join("cpu.jsonl"), &cpu_rows).expect("cpu.jsonl");
        fs::write(metrics.join("coverage.jsonl"), coverage_rows).expect("coverage.jsonl");
        let mut process_rows = String::new();
        for (index, pid) in [(0, 4201), (1, 4202)] {
            let row = serde_json::json!({
                "sampled_at": Self::stamp(200),
                "node": "node01",
                "gpu_uuid": format!("GPU-node01-{index}"),
                "pid": pid.to_string(),
                "cgroup": "0::/system.slice/slurmstepd.scope/job_77002/step_1/user/task_0",
            });
            process_rows.push_str(&format!("{row}\n"));
        }
        fs::write(metrics.join("gpu_processes.jsonl"), process_rows).expect("gpu_processes.jsonl");
        fs::write(
            metrics.join("steps.jsonl"),
            concat!(
                "{\"step_id\":\"77002.0\",\"step_name\":\"hpc-compose:api\"}\n",
                "{\"step_id\":\"77002.1\",\"step_name\":\"hpc-compose:trainer\"}\n",
            ),
        )
        .expect("steps.jsonl");

        write_record("77003", &["api"]);
        let cpu_job_metrics = proj.join(".hpc-compose/77003/metrics");
        fs::create_dir_all(&cpu_job_metrics).expect("cpu job metrics dir");
        fs::write(
            cpu_job_metrics.join("meta.json"),
            r#"{"interval_seconds": 5}"#,
        )
        .expect("meta.json");
        let young_cpu_rows: String = cpu_rows
            .lines()
            .take(36)
            .map(|row| format!("{row}\n"))
            .collect();
        fs::write(cpu_job_metrics.join("cpu.jsonl"), young_cpu_rows).expect("cpu.jsonl");

        let mut gapped_gpu_rows = String::new();
        let mut outage_coverage_rows = String::new();
        for tick in 1..=200_u64 {
            let sampled = !(100..=111).contains(&tick);
            if sampled {
                gapped_gpu_rows.push_str(&gpu_row(tick, 0, 90));
            }
            outage_coverage_rows.push_str(&coverage_row(tick, "gpu", u32::from(sampled)));
        }
        for (job_id, records_coverage) in [("77004", true), ("77005", false)] {
            write_record(job_id, &["api"]);
            let metrics = proj.join(format!(".hpc-compose/{job_id}/metrics"));
            fs::create_dir_all(&metrics).expect("metrics dir");
            fs::write(metrics.join("gpu.jsonl"), &gapped_gpu_rows).expect("gpu.jsonl");
            if records_coverage {
                fs::write(
                    metrics.join("meta.json"),
                    serde_json::json!({
                        "interval_seconds": 5,
                        "collectors": [{
                            "name": "gpu",
                            "enabled": true,
                            "available": true,
                            "note": null,
                            "last_sampled_at": Self::stamp(200),
                            "coverage": {
                                "scope": "allocation",
                                "expected_nodes": 1,
                                "observed_nodes": 1,
                                "degraded": false
                            }
                        }]
                    })
                    .to_string(),
                )
                .expect("meta.json");
                fs::write(metrics.join("coverage.jsonl"), &outage_coverage_rows)
                    .expect("coverage.jsonl");
            } else {
                fs::write(metrics.join("meta.json"), r#"{"interval_seconds": 5}"#)
                    .expect("meta.json");
            }
        }

        let squeue_state = root.join("squeue.state");
        let sacct_state = root.join("sacct.state");
        fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
        fs::write(&sacct_state, "NONE\n").expect("sacct state");
        let squeue = write_fake_squeue(root, &squeue_state);
        let sacct = write_fake_sacct(root, &sacct_state);
        Self {
            _tmpdir: tmpdir,
            proj,
            squeue_state,
            sacct_state,
            squeue,
            sacct,
        }
    }

    fn list_with_status(&self) -> Value {
        let out = run_cli(
            &self.proj,
            &[
                "jobs",
                "list",
                "--with-status",
                "--format",
                "json",
                "--squeue-bin",
                self.squeue.to_str().expect("squeue"),
                "--sacct-bin",
                self.sacct.to_str().expect("sacct"),
            ],
        );
        assert_success(&out);
        serde_json::from_str(&stdout_text(&out)).expect("list json")
    }
}

fn find_listed_job<'a>(list_json: &'a Value, job_id: &str) -> &'a Value {
    list_json["jobs"]
        .as_array()
        .expect("jobs")
        .iter()
        .find(|job| job["job_id"] == job_id)
        .unwrap_or_else(|| panic!("job {job_id} is listed"))
}

fn sorted_json_keys(value: &Value) -> Vec<String> {
    let mut keys: Vec<String> = value.as_object().expect("object").keys().cloned().collect();
    keys.sort_unstable();
    keys
}

fn assert_constant_history(history: &Value, slots: usize, expected: u64) {
    let history = history.as_array().expect("history");
    assert_eq!(history.len(), slots);
    assert!(history.iter().all(|slot| slot.as_u64() == Some(expected)));
}

#[test]
fn jobs_list_with_status_reports_gpu_sawtooth_findings_and_service_attribution() {
    let fixture = RunningJobsInsightFixture::build();
    let list_json = fixture.list_with_status();
    let gpu_job = find_listed_job(&list_json, "77002");

    assert_eq!(gpu_job["scheduler_state"], "RUNNING");
    let telemetry = &gpu_job["telemetry"];
    assert_constant_history(&telemetry["gpu_util_history"], 30, 68);
    assert_constant_history(&telemetry["cpu_util_history"], 30, 40);
    assert_eq!(telemetry["history_interval_seconds"], 30);
    assert_eq!(
        telemetry["history_end_unix"],
        RunningJobsInsightFixture::BASE_UNIX + 1_000
    );
    assert_eq!(telemetry["gpu_count"], 2);
    assert_eq!(telemetry["gpu_util_pct"], 90.0);
    assert_eq!(telemetry["telemetry_uptime_pct"], 100.0);
    assert_eq!(telemetry["pattern_window_seconds"], 900);

    let findings = telemetry["pattern_findings"].as_array().expect("findings");
    assert!((1..=6).contains(&findings.len()));
    for finding in findings {
        assert_eq!(
            sorted_json_keys(finding),
            ["id", "severity", "short_summary", "summary", "title"]
        );
        for field in ["id", "severity"] {
            let text = finding[field].as_str().expect("identifier");
            assert!(
                (1..=64).contains(&text.len())
                    && text
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_'),
                "{field}: {text}"
            );
        }
        assert!(
            ["info", "warn", "critical"].contains(&finding["severity"].as_str().expect("severity"))
        );
        let short = finding["short_summary"].as_str().expect("short summary");
        assert!((1..=40).contains(&short.chars().count()), "{short}");
        assert!(finding["title"].as_str().expect("title").chars().count() <= 60);
        assert!(
            finding["summary"]
                .as_str()
                .expect("summary")
                .chars()
                .count()
                <= 400
        );
    }
    let dips = findings
        .iter()
        .find(|finding| finding["id"] == "periodic_dips")
        .expect("the sawtooth is reported");
    assert_eq!(dips["severity"], "warn");
    assert_eq!(dips["short_summary"], "dips to 25% about every 30s");
    assert!(
        findings
            .iter()
            .all(|finding| finding["id"] != "startup_idle" && finding["id"] != "vram_growth")
    );

    let services = gpu_job["services"].as_array().expect("services");
    assert_eq!(
        services
            .iter()
            .map(|service| service["name"].as_str().expect("name"))
            .collect::<Vec<_>>(),
        ["api", "trainer", "eval"]
    );
    let (api, trainer, eval) = (&services[0], &services[1], &services[2]);
    assert_eq!(api["status"], "ready");
    assert_eq!(trainer["status"], "starting");
    assert_eq!(trainer["gpu_count"], 2);
    assert_eq!(trainer["gpu_util_pct"], 90.0);
    assert_eq!(eval["waiting_on"], serde_json::json!(["trainer"]));
    assert_eq!(eval["depends_on"], serde_json::json!(["trainer"]));
    for (service, absent) in [
        (api, ["gpu_count", "gpu_util_pct", "waiting_on"].as_slice()),
        (trainer, ["waiting_on"].as_slice()),
        (eval, ["gpu_count", "gpu_util_pct"].as_slice()),
    ] {
        for key in absent {
            assert!(service.get(key).is_none(), "{}: {key}", service["name"]);
        }
    }
}

#[test]
fn jobs_list_with_status_omits_gpu_fields_for_cpu_only_running_jobs() {
    let fixture = RunningJobsInsightFixture::build();
    let list_json = fixture.list_with_status();
    let cpu_job = find_listed_job(&list_json, "77003");
    let telemetry = &cpu_job["telemetry"];

    assert_constant_history(&telemetry["cpu_util_history"], 6, 40);
    assert_eq!(telemetry["history_interval_seconds"], 30);
    assert_eq!(
        telemetry["history_end_unix"],
        RunningJobsInsightFixture::BASE_UNIX + 180
    );
    assert_eq!(telemetry["pattern_window_seconds"], 180);
    assert_eq!(
        telemetry["cpu_sampled_at_unix"],
        RunningJobsInsightFixture::BASE_UNIX + 180
    );
    assert_eq!(
        sorted_json_keys(telemetry),
        [
            "cpu_sampled_at_unix",
            "cpu_util_history",
            "cpu_util_pct",
            "expected_nodes",
            "history_end_unix",
            "history_interval_seconds",
            "observed_nodes",
            "pattern_window_seconds",
        ]
    );
    for service in cpu_job["services"].as_array().expect("services") {
        for key in ["gpu_count", "gpu_util_pct", "waiting_on"] {
            assert!(service.get(key).is_none(), "{key}");
        }
    }
}

#[test]
fn jobs_list_with_status_distinguishes_reported_and_unreported_telemetry_outages() {
    let fixture = RunningJobsInsightFixture::build();
    let list_json = fixture.list_with_status();
    let finding_ids = |job: &Value| -> Vec<String> {
        job["telemetry"]["pattern_findings"]
            .as_array()
            .map(|findings| {
                findings
                    .iter()
                    .map(|finding| finding["id"].as_str().expect("id").to_string())
                    .collect()
            })
            .unwrap_or_default()
    };
    let attention_kinds = |job: &Value| -> Vec<String> {
        job["attention"]["reasons"]
            .as_array()
            .map(|reasons| {
                reasons
                    .iter()
                    .map(|reason| reason["kind"].as_str().expect("kind").to_string())
                    .collect()
            })
            .unwrap_or_default()
    };

    let unreported = find_listed_job(&list_json, "77005");
    assert_eq!(finding_ids(unreported), ["telemetry_gaps"]);
    assert_eq!(
        unreported["telemetry"]["pattern_findings"][0]["short_summary"],
        "1 gap, 1m unobserved"
    );
    assert!(
        !attention_kinds(unreported)
            .iter()
            .any(|kind| kind.starts_with("coverage_"))
    );

    let reported = find_listed_job(&list_json, "77004");
    assert_eq!(attention_kinds(reported), ["coverage_interrupted_earlier"]);
    assert!(finding_ids(reported).is_empty());
    assert_eq!(reported["telemetry"]["pattern_window_seconds"], 900);
    let uptime = reported["telemetry"]["telemetry_uptime_pct"]
        .as_f64()
        .expect("uptime");
    assert!((uptime - 168.0 * 100.0 / 180.0).abs() < 1e-9, "{uptime}");
    for gapped in [reported, unreported] {
        let history = gapped["telemetry"]["gpu_util_history"]
            .as_array()
            .expect("history");
        assert_eq!(history.len(), 30);
        assert_eq!(history.iter().filter(|slot| slot.is_null()).count(), 1);
        assert!(
            history
                .iter()
                .all(|slot| slot.is_null() || slot.as_u64() == Some(90))
        );
    }
}

#[test]
fn jobs_list_with_status_clears_live_findings_on_requeue_and_bounds_terminal_history() {
    let fixture = RunningJobsInsightFixture::build();

    fs::write(&fixture.squeue_state, "PENDING\n").expect("squeue state");
    let requeued = fixture.list_with_status();
    let requeued_jobs = requeued["jobs"].as_array().expect("jobs");
    assert_eq!(requeued_jobs.len(), 4);
    for job in requeued_jobs {
        assert_eq!(job["scheduler_state"], "PENDING");
        let telemetry = &job["telemetry"];
        assert!(telemetry.get("pattern_findings").is_none());
        assert!(telemetry.get("pattern_window_seconds").is_none());
        assert_eq!(telemetry["history_interval_seconds"], 30);
        for service in job["services"].as_array().expect("services") {
            assert!(service.get("waiting_on").is_none());
        }
    }
    let requeued_trainer = &find_listed_job(&requeued, "77002")["services"][1];
    assert_eq!(requeued_trainer["gpu_count"], 2);

    fs::write(&fixture.squeue_state, "NONE\n").expect("squeue state");
    fs::write(&fixture.sacct_state, "COMPLETED\n").expect("sacct state");
    let finished = fixture.list_with_status();
    let finished_gpu_job = find_listed_job(&finished, "77002");
    assert_eq!(finished_gpu_job["scheduler_terminal"], true);
    let telemetry = &finished_gpu_job["telemetry"];
    assert_eq!(telemetry["gpu_util_pct"], 90.0);
    assert_eq!(telemetry["gpu_count"], 2);
    assert!(telemetry.get("pattern_findings").is_none());
    let history = telemetry["gpu_util_history"].as_array().expect("history");
    assert_eq!(history.len(), 30);
    let unread = history.iter().take_while(|slot| slot.is_null()).count();
    assert!((5..25).contains(&unread), "{unread} unread slots");
    assert!(
        history[unread + 1..]
            .iter()
            .all(|slot| slot.as_u64() == Some(68))
    );
}
#[test]
fn stats_and_diff_by_phase_conserve_canonical_and_declared_phases_across_formats() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let proj = tmpdir.path();
    let compose = write_compose(
        proj,
        "compose.yaml",
        r#"
runtime:
  backend: host
slurm:
  cache_dir: /tmp/cache
services:
  server:
    command: ["bash", "-lc", "sleep 1"]
  client:
    command: ["bash", "-lc", "sleep 1"]
"#,
    );

    let jobs_dir = proj.join(".hpc-compose/jobs");
    fs::create_dir_all(&jobs_dir).expect("jobs dir");

    // Job 88001: canonical built-in phases (no slurm.phases declared).
    let j1_root = proj.join(".hpc-compose/88001");
    fs::create_dir_all(j1_root.join("metrics")).expect("j1 metrics");
    fs::write(
        jobs_dir.join("88001.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "88001",
            "submitted_at": 1_765_100_000u64,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("job1.sbatch"),
            "cache_dir": proj.join("cache"),
            "batch_log": proj.join("hpc-compose-88001.out"),
            "batch_log_managed": false,
            "service_logs": {}
        })
        .to_string(),
    )
    .expect("write 88001.json");
    fs::write(
        j1_root.join("state.json"),
        serde_json::json!({
            "state_schema_version": 1,
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "job_started_at": 1_765_100_010u64,
            "job_finished_at": 1_765_100_055u64,
            "services": [
                {
                    "service_name": "server",
                    "started_at": 1_765_100_010u64,
                    "ready_at": 1_765_100_020u64,
                    "finished_at": 1_765_100_050u64,
                    "stop_reason": "completed_trigger"
                },
                {
                    "service_name": "client",
                    "started_at": 1_765_100_020u64,
                    "finished_at": 1_765_100_045u64,
                    "completed_successfully": true
                }
            ]
        })
        .to_string(),
    )
    .expect("write j1 state");
    fs::write(
        j1_root.join("metrics/meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                { "name": "gpu", "enabled": true, "available": true, "last_sampled_at": "2025-12-07T09:34:10Z" }
            ]
        })
        .to_string(),
    )
    .expect("write j1 meta");
    // Samples at t=10 (idle 2%, 50W), t=20 (busy 80%, 250W), t=50 (busy 80%, 250W).
    fs::write(
        j1_root.join("metrics/gpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"1024\",\"power_draw_w\":\"50.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\",\"power_draw_w\":\"250.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:34:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"80\",\"memory_used_mib\":\"12000\",\"power_draw_w\":\"250.0\"}\n"
        ),
    )
    .expect("write j1 gpu");

    // Job 88002: declared slurm.phases with expect_idle + sub-interval warmup + secondary track: io.
    let j2_root = proj.join(".hpc-compose/88002");
    fs::create_dir_all(j2_root.join("metrics")).expect("j2 metrics");
    let config_snapshot_yaml = r#"
runtime:
  backend: host
slurm:
  cache_dir: /tmp/cache
  phases:
    - name: model_load
      enter: { type: service, service: server, on: started }
      exit: { type: service, service: server, on: healthy }
      expect_idle: [gpu]
    - name: warmup
      enter: { type: marker }
    - name: eval
      enter: { type: marker }
    - name: checkpoint_flush
      track: io
      enter: { type: marker }
      exit: { type: marker }
      expect_idle: [gpu]
services:
  server:
    slurm:
      failure_policy:
        mode: fail_job
"#;
    fs::write(
        jobs_dir.join("88002.json"),
        serde_json::json!({
            "schema_version": 3,
            "backend": "slurm",
            "kind": "main",
            "job_id": "88002",
            "submitted_at": 1_765_100_000u64,
            "compose_file": compose,
            "submit_dir": proj,
            "script_path": proj.join("job2.sbatch"),
            "cache_dir": proj.join("cache"),
            "batch_log": proj.join("hpc-compose-88002.out"),
            "batch_log_managed": false,
            "service_logs": {},
            "config_snapshot_yaml": config_snapshot_yaml
        })
        .to_string(),
    )
    .expect("write 88002.json");
    fs::write(
        j2_root.join("state.json"),
        serde_json::json!({
            "state_schema_version": 1,
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "job_started_at": 1_765_100_010u64,
            "job_finished_at": 1_765_100_050u64,
            "services": [
                { "service_name": "server", "started_at": 1_765_100_010u64, "ready_at": 1_765_100_020u64, "finished_at": 1_765_100_050u64 }
            ]
        })
        .to_string(),
    )
    .expect("write j2 state");
    fs::write(
        j2_root.join("events.jsonl"),
        concat!(
            "{\"seq\":1,\"ts_unix\":1765100010,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"model_load\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"service\"}\n",
            "{\"seq\":2,\"ts_unix\":1765100020,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"model_load\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"service\",\"elapsed_seconds\":10}\n",
            "{\"seq\":3,\"ts_unix\":1765100020,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"warmup\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"marker\"}\n",
            "{\"seq\":4,\"ts_unix\":1765100022,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"warmup\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"implicit\",\"elapsed_seconds\":2}\n",
            "{\"seq\":5,\"ts_unix\":1765100022,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"eval\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"marker\"}\n",
            "{\"seq\":6,\"ts_unix\":1765100030,\"attempt\":0,\"kind\":\"phase.entered\",\"phase\":\"checkpoint_flush\",\"track\":\"io\",\"phase_iteration\":1,\"trigger_type\":\"marker\"}\n",
            "{\"seq\":7,\"ts_unix\":1765100040,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"checkpoint_flush\",\"track\":\"io\",\"phase_iteration\":1,\"trigger_type\":\"marker\",\"elapsed_seconds\":10}\n",
            "{\"seq\":8,\"ts_unix\":1765100050,\"attempt\":0,\"kind\":\"phase.exited\",\"phase\":\"eval\",\"track\":\"main\",\"phase_iteration\":1,\"trigger_type\":\"job_end\",\"elapsed_seconds\":28}\n"
        ),
    )
    .expect("write j2 events");
    fs::write(
        j2_root.join("metrics/meta.json"),
        serde_json::json!({
            "interval_seconds": 5,
            "collectors": [
                { "name": "gpu", "enabled": true, "available": true, "last_sampled_at": "2025-12-07T09:34:10Z" }
            ]
        })
        .to_string(),
    )
    .expect("write j2 meta");
    fs::write(
        j2_root.join("metrics/gpu.jsonl"),
        concat!(
            "{\"sampled_at\":\"2025-12-07T09:33:30Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"1\",\"memory_used_mib\":\"1024\",\"power_draw_w\":\"50.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:40Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"85\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"250.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:50Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"2\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"80.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:34:00Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"260.0\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:34:10Z\",\"node\":\"n0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"90\",\"memory_used_mib\":\"16000\",\"power_draw_w\":\"260.0\"}\n"
        ),
    )
    .expect("write j2 gpu");

    // 1. Canonical built-in stats --by-phase (JSON, Text, CSV, JSONL).
    let s1_json_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88001",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&s1_json_out);
    let s1: Value = serde_json::from_str(&stdout_text(&s1_json_out)).expect("s1 json");
    assert_eq!(s1["phases"]["source"], "canonical_builtin");
    assert_eq!(
        s1["phases"]["conservation"]["conserved_within_tolerance"],
        true
    );
    let pnames: Vec<&str> = s1["phases"]["phases"]
        .as_array()
        .expect("phases")
        .iter()
        .filter_map(|p| p["name"].as_str())
        .collect();
    assert_eq!(
        pnames,
        vec![
            "queue",
            "boot_to_ready",
            "active_run",
            "teardown",
            "unobserved_tail"
        ]
    );

    let s1_csv_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88001",
            "--by-phase",
            "--format",
            "csv",
        ],
    );
    assert_success(&s1_csv_out);
    let csv = stdout_text(&s1_csv_out);
    assert!(csv.starts_with("job_id,phase,track,kind,iterations,"));
    assert!(csv.contains("boot_to_ready"));
    assert!(csv.contains("unobserved_tail"));

    let s1_jsonl_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88001",
            "--by-phase",
            "--format",
            "jsonl",
        ],
    );
    assert_success(&s1_jsonl_out);
    let jsonl = stdout_text(&s1_jsonl_out);
    assert!(jsonl.contains("\"record_type\":\"phase\""));
    assert!(jsonl.contains("\"record_type\":\"phase_conservation\""));

    // 2. Declared phases stats --by-phase: sub-interval warmup withheld + secondary track declared idle.
    let s2_json_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88002",
            "--summary",
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&s2_json_out);
    let s2: Value = serde_json::from_str(&stdout_text(&s2_json_out)).expect("s2 json");
    assert_eq!(s2["phases"]["source"], "declared");
    assert_eq!(
        s2["phases"]["conservation"]["conserved_within_tolerance"],
        true
    );
    let s2_phases = s2["phases"]["phases"].as_array().expect("s2 phases");
    let warmup = s2_phases
        .iter()
        .find(|p| p["name"] == "warmup")
        .expect("warmup");
    assert_eq!(warmup["sub_interval"], true);
    assert!(
        warmup["gpu_energy_wh"].is_null(),
        "sub-interval energy must be null: {warmup}"
    );
    let eval_row = s2_phases
        .iter()
        .find(|p| p["name"] == "eval")
        .expect("eval");
    // During [30, 40], track: io checkpoint_flush has expect_idle: [gpu], so eval's 10s idle is declared!
    assert_eq!(eval_row["declared_idle_gpu_seconds"], 10.0);
    assert_eq!(eval_row["undeclared_idle_gpu_seconds"], 0.0);

    let s2_text_out = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--archive-root",
            proj.to_str().expect("proj"),
            "--job-id",
            "88002",
            "--by-phase",
        ],
    );
    assert_success(&s2_text_out);
    let s2_text = stdout_text(&s2_text_out);
    assert!(s2_text.contains("Phases (declared; sampled every 5s)"));
    assert!(s2_text.contains("— (<5s)"));

    // 3. diff --jobs 88001,88002 --by-phase in JSON, CSV, and Text.
    let diff_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "88001,88002",
            "--by-phase",
            "--archive-root",
            proj.to_str().expect("proj"),
            "--format",
            "json",
        ],
    );
    assert_success(&diff_out);
    let diff_json: Value = serde_json::from_str(&stdout_text(&diff_out)).expect("diff json");
    assert!(
        diff_json["rows"]
            .as_array()
            .expect("rows")
            .iter()
            .any(|r| r["section"] == "phases" && r["path"] == "phases.model_load.duration_seconds"),
        "expected phases section rows in diff --jobs --by-phase: {diff_json}"
    );
    assert_eq!(
        diff_json["phase_summaries"]
            .as_array()
            .expect("phase_summaries")
            .len(),
        2
    );

    let diff_csv_out = run_cli(
        proj,
        &[
            "--offline",
            "diff",
            "--jobs",
            "88001,88002",
            "--by-phase",
            "--archive-root",
            proj.to_str().expect("proj"),
            "--format",
            "csv",
        ],
    );
    assert_success(&diff_csv_out);
    assert!(
        stdout_text(&diff_csv_out).contains("\"phases\",\"phases.eval.duration_seconds\""),
        "diff csv:\n{}",
        stdout_text(&diff_csv_out)
    );
}
#[test]
fn phases_runtime_end_to_end_markers_logs_overrun_and_export_replay() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let proj = tmpdir.path();
    let cache = tmpdir.path().join("cache");
    let compose = write_compose(
        proj,
        "compose.yaml",
        &format!(
            r#"
runtime:
  backend: host
slurm:
  cache_dir: {}
  metrics:
    enabled: false
  phases:
    - name: boot
      enter: {{ type: service, service: app, on: started }}
      exit: {{ type: marker, service: app }}
      warn_after: 1
      expect_idle: [gpu]
    - name: compute
      enter: {{ type: log, service: app, pattern: "^compute: start" }}
      exit: {{ type: log, service: app, pattern: "^compute: done" }}
    - name: flush
      track: io
      enter: {{ type: marker, service: app }}
      exit: {{ type: marker, service: app }}
      expect_idle: [gpu]
services:
  app:
    command:
      - /bin/bash
      - -lc
      - |
        set -euo pipefail
        n=0
        while ! grep -q '"phase.overrun"' "$$HPC_COMPOSE_JOB_DIR/events.jsonl" 2>/dev/null && (( n < 100 )); do
          sleep 0.05
          n=$((n + 1))
        done
        printf '{{"phase":"boot","event":"exit"}}\n' >> "$$HPC_COMPOSE_PHASE_FILE"
        printf '0%%|   |\rcompute: start\n'
        printf '{{"phase":"flush","event":"enter"}}\n' >> "$$HPC_COMPOSE_PHASE_FILE"
        sleep 0.1
        printf '{{"phase":"flush","event":"exit"}}\n' >> "$$HPC_COMPOSE_PHASE_FILE"
        printf 'compute: done\n'
"#,
            cache.display()
        ),
    );

    // Run end-to-end using fake sbatch + fake srun so the real rendered Bash
    // supervisor phase engine executes on both macOS and Linux.
    let bin_dir = tmpdir.path().join("bin");
    fs::create_dir_all(&bin_dir).expect("bin dir");
    let fake_srun = bin_dir.join("srun");
    write_script(
        &fake_srun,
        r#"#!/bin/bash
set -euo pipefail
while (( $# > 0 )); do
  case "$1" in
    --*) shift ;;
    *) break ;;
  esac
done
exec "$@"
"#,
    );
    let fake_sbatch = bin_dir.join("sbatch");
    write_script(
        &fake_sbatch,
        &format!(
            r#"#!/bin/bash
set -euo pipefail
script=""
for arg in "$@"; do
  script="$arg"
done
export PATH="{}:$PATH"
export SLURM_JOB_ID="99001"
export SLURM_JOB_NUM_NODES="1"
export SLURM_JOB_NODELIST="node0"
bash "$script" >/dev/null 2>&1
echo "Submitted batch job 99001"
"#,
            bin_dir.display()
        ),
    );
    let fake_squeue = bin_dir.join("squeue");
    write_script(&fake_squeue, "#!/bin/bash\nexit 0\n");
    let fake_sacct = bin_dir.join("sacct");
    write_script(&fake_sacct, "#!/bin/bash\necho '99001|COMPLETED|0:0'\n");

    let up_out = run_cli(
        proj,
        &[
            "up",
            "--detach",
            "--no-preflight",
            "-f",
            compose.to_str().expect("compose"),
            "--sbatch-bin",
            fake_sbatch.to_str().expect("sbatch"),
            "--srun-bin",
            fake_srun.to_str().expect("srun"),
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
            "--format",
            "json",
        ],
    );
    assert_success(&up_out);
    let up_json: Value = serde_json::from_str(&stdout_text(&up_out)).expect("up json");
    let job_id = up_json["job_id"].as_str().expect("job_id").to_string();
    assert_eq!(job_id, "99001");

    // Verify phase events in events.jsonl (zero raw log text leaked).
    let ev_out = run_cli(
        proj,
        &[
            "events",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            &job_id,
            "--kind",
            "phase.",
            "--format",
            "json",
        ],
    );
    assert_success(&ev_out);
    let ev_json: Value = serde_json::from_str(&stdout_text(&ev_out)).expect("events json");
    let events = ev_json["events"].as_array().expect("events");
    let kinds_and_phases: Vec<(&str, &str)> = events
        .iter()
        .map(|e| {
            (
                e["kind"].as_str().unwrap_or(""),
                e["phase"].as_str().unwrap_or(""),
            )
        })
        .collect();
    assert!(
        kinds_and_phases.contains(&("phase.entered", "boot"))
            && kinds_and_phases.contains(&("phase.overrun", "boot"))
            && kinds_and_phases.contains(&("phase.exited", "boot"))
            && kinds_and_phases.contains(&("phase.entered", "compute"))
            && kinds_and_phases.contains(&("phase.entered", "flush"))
            && kinds_and_phases.contains(&("phase.exited", "flush"))
            && kinds_and_phases.contains(&("phase.exited", "compute")),
        "missing expected phase transitions: {kinds_and_phases:?}\nraw={ev_json}"
    );

    // Export bundle and verify raw phases/ marker files are excluded while --archive-root replays phases cleanly.
    let bundle_dir = proj.join("exported-phases-bundle");
    let exp_out = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "--job-id",
            &job_id,
            "--out",
            bundle_dir.to_str().expect("bundle"),
            "--format",
            "json",
        ],
    );
    assert_success(&exp_out);
    let exp_json: Value = serde_json::from_str(&stdout_text(&exp_out)).expect("export json");
    assert!(
        exp_json["export"]["receipt"]["omissions"]
            .as_array()
            .expect("omissions")
            .iter()
            .any(|o| o["category"] == "phases"),
        "expected phases omission in export receipt: {exp_json}"
    );
    assert!(
        !bundle_dir
            .join(format!(".hpc-compose/{job_id}/phases"))
            .exists()
    );

    let ver_out = run_cli(
        proj,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle"),
            "--format",
            "json",
        ],
    );
    assert_success(&ver_out);

    let replay_stats = run_cli(
        proj,
        &[
            "--offline",
            "stats",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--job-id",
            &job_id,
            "--by-phase",
            "--format",
            "json",
        ],
    );
    assert_success(&replay_stats);
    let replay_json: Value =
        serde_json::from_str(&stdout_text(&replay_stats)).expect("replay json");
    assert_eq!(replay_json["phases"]["source"], "declared");
    assert_eq!(
        replay_json["phases"]["conservation"]["conserved_within_tolerance"],
        true
    );
}
#[test]
fn explicit_spec_comparison_input_contains_only_the_redacted_snapshot_and_identity() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let file = write_compose(
        root,
        "compose.yaml",
        "runtime:\n  backend: host\nservices:\n  app:\n    environment:\n      LABEL: ${secret}\n    command: date\nsecrets:\n  secret:\n    env: TEST_COMPARE_KEY\n",
    );
    let sbatch = write_fake_sbatch(root);
    let submitted = run_cli_with_env(
        root,
        &[
            "up",
            "--detach",
            "--skip-prepare",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().unwrap(),
            "-f",
            file.to_str().unwrap(),
        ],
        &[("TEST_COMPARE_KEY", "private-canary-181")],
    );
    assert_success(&submitted);
    // A prior release could have left a literal under an ordinary label.
    let path = root.join(".hpc-compose/jobs/12345.json");
    let mut stored: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let snapshot = stored["config_snapshot_yaml"].as_str().unwrap();
    stored["config_snapshot_yaml"] = snapshot.replace("date", "historical-canary-555").into();
    assert!(
        stored["config_snapshot_yaml"]
            .as_str()
            .unwrap()
            .contains("historical-canary-555")
    );
    fs::write(&path, serde_json::to_vec(&stored).unwrap()).unwrap();
    let comparison = run_cli_with_env(
        root,
        &[
            "status",
            "-f",
            file.to_str().unwrap(),
            "--for-spec-diff",
            "--job-id",
            "12345",
            "--format",
            "json",
        ],
        &[("TEST_COMPARE_KEY", "changed-canary-666")],
    );
    assert_success(&comparison);
    let json: Value = serde_json::from_slice(&comparison.stdout).unwrap();
    let record = &json["record"];
    assert_eq!(json.as_object().unwrap().len(), 1);
    assert_eq!(record.as_object().unwrap().len(), 3);
    assert_eq!(record["job_id"], "12345");
    assert!(record["submitted_at"].is_number());
    assert!(
        record["comparison_yaml"]
            .as_str()
            .unwrap()
            .contains("<redacted>")
    );
    assert!(!stdout_text(&comparison).contains("canary-"));
}
/// The default text of these commands fits on a small terminal; the rest is
/// one `-v` away.
#[test]
fn default_reports_of_a_finished_job_stay_within_twenty_lines() {
    let fixture = repo_root().join("tests/fixtures/run-receipts");
    let show = |args: &[&str]| {
        let mut all = vec!["--offline"];
        all.extend(args);
        all.extend(["--archive-root", ".", "--job-id", "205"]);
        let output = run_cli(&fixture, &all);
        assert_success(&output);
        stdout_text(&output)
    };
    for command in ["status", "stats", "debug"] {
        let text = show(&[command]);
        assert!(text.lines().count() <= 20, "{command}:\n{text}");
        assert!(
            show(&["-v", command]).lines().count() > text.lines().count(),
            "-v adds to {command}"
        );
    }
    assert_eq!(show(&["stats"]), show(&["stats", "--summary"]));
    let stats = show(&["stats"]);
    assert!(stats.contains("\nRequested vs used:\n"), "{stats}");
    for hidden in ["Host facts:", "Watchdog:", "Telemetry:", "Steps:"] {
        assert!(!stats.contains(hidden), "{hidden}\n{stats}");
    }
}
#[test]
fn archived_stats_defaults_to_summary_csv_offline_accounting_and_window_layout() {
    let fixture = repo_root().join("tests/fixtures/run-receipts");
    let fixture_arg = fixture.to_str().expect("fixture path");

    // Default `stats` on a finished archived job shows Summary first,
    // relabels the post-run GPU snapshot, and renames MEM BANDWIDTH %.
    let default_stats = run_cli(
        &fixture,
        &[
            "--offline",
            "-v",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&default_stats);
    let stats_stdout = stdout_text(&default_stats);
    assert!(stats_stdout.contains("\nSummary:\n"), "{stats_stdout}");
    assert!(
        stats_stdout.contains("Last sample (after the work ended)"),
        "{stats_stdout}"
    );
    assert!(stats_stdout.contains("MEM BANDWIDTH %"), "{stats_stdout}");
    assert!(!stats_stdout.contains("MEM UTIL %"), "{stats_stdout}");
    assert!(!stats_stdout.contains("TRES USAGE"), "{stats_stdout}");
    assert!(
        stats_stdout.contains("from saved files; Slurm not asked"),
        "{stats_stdout}"
    );
    assert!(
        stats_stdout.find("\nSummary:\n") < stats_stdout.find("Last sample (after the work ended)"),
        "{stats_stdout}"
    );

    let summary_csv = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
            "--summary",
            "--format",
            "csv",
        ],
    );
    assert_success(&summary_csv);
    let csv_stdout = stdout_text(&summary_csv);
    assert!(
        csv_stdout.starts_with("metric,value,unit,notes\n"),
        "{csv_stdout}"
    );
    assert!(csv_stdout.contains("\"gpu_energy_wh\""), "{csv_stdout}");

    let offline_acct = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
            "--accounting",
        ],
    );
    assert_success(&offline_acct);
    assert!(
        stdout_text(&offline_acct).contains("accounting needs sacct (not available offline)"),
        "{}",
        stdout_text(&offline_acct)
    );

    let windowed_stats = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
            "--window",
            "1797521200..1797521260",
        ],
    );
    assert_success(&windowed_stats);
    let win_stdout = stdout_text(&windowed_stats);
    assert_eq!(
        kv_value(&win_stdout, "window length").as_deref(),
        Some("1m"),
        "{win_stdout}"
    );
    assert!(kv_value(&win_stdout, "wall time").is_none(), "{win_stdout}");
    assert!(
        kv_value(&win_stdout, "queue wait").is_none(),
        "{win_stdout}"
    );
    assert!(
        kv_value(&win_stdout, "time to ready").is_none(),
        "{win_stdout}"
    );
}

#[test]
fn archived_events_and_debug_format_elapsed_timestamps_and_single_omission_notice() {
    let fixture = repo_root().join("tests/fixtures/run-receipts");
    let fixture_arg = fixture.to_str().expect("fixture path");

    let ev_plain = run_cli(
        &fixture,
        &[
            "--offline",
            "events",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&ev_plain);
    let ev_plain_out = stdout_text(&ev_plain);
    assert!(ev_plain_out.contains("+0:"), "{ev_plain_out}");
    assert!(ev_plain_out.contains("Z"), "{ev_plain_out}");
    assert!(!ev_plain_out.contains("log_offset="), "{ev_plain_out}");

    let ev_verbose = run_cli(
        &fixture,
        &[
            "--offline",
            "-v",
            "events",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&ev_verbose);
    assert!(
        stdout_text(&ev_verbose).contains("log_offset="),
        "{}",
        stdout_text(&ev_verbose)
    );

    let dbg = run_cli(
        &fixture,
        &[
            "--offline",
            "-v",
            "debug",
            "--archive-root",
            fixture_arg,
            "--job-id",
            "205",
        ],
    );
    assert_success(&dbg);
    let dbg_stdout = stdout_text(&dbg);
    assert_eq!(
        dbg_stdout.matches("not part of this export").count(),
        1,
        "the missing logs are explained once:\n{dbg_stdout}"
    );
    assert!(!dbg_stdout.contains("not created yet"), "{dbg_stdout}");
    assert!(
        !dbg_stdout.contains("the job may not have started"),
        "{dbg_stdout}"
    );
    assert!(dbg_stdout.contains("--receipt"), "{dbg_stdout}");
    assert_eq!(
        dbg_stdout.matches("Job 205  ").count(),
        1,
        "debug must not print duplicate job headers:\n{dbg_stdout}"
    );
    assert!(
        !dbg_stdout.contains("Per-service state:"),
        "debug must not duplicate the service table:\n{dbg_stdout}"
    );
}

#[test]
fn archived_diff_renders_exit_status_metrics_and_handles_trailing_jobs_comma() {
    let fixture = repo_root().join("tests/fixtures/run-receipts");
    let fixture_arg = fixture.to_str().expect("fixture path");

    let pair = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--archive-root",
            fixture_arg,
            "194",
            "205",
        ],
    );
    assert_success(&pair);
    let pair_stdout = stdout_text(&pair);
    assert!(pair_stdout.contains("\nExit status:\n"), "{pair_stdout}");
    assert!(!pair_stdout.contains("\nOutcome:\n"), "{pair_stdout}");
    assert!(pair_stdout.contains("\nMetrics:\n"), "{pair_stdout}");
    assert!(pair_stdout.contains("wall time"), "{pair_stdout}");

    let trailing = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--archive-root",
            fixture_arg,
            "--jobs",
            "194,205,",
        ],
    );
    assert_success(&trailing);
    let empty_jobs = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--archive-root",
            fixture_arg,
            "--jobs",
            ",",
        ],
    );
    assert_eq!(empty_jobs.status.code(), Some(2));
    assert!(
        stderr_text(&empty_jobs).contains("--jobs: empty job id after ','"),
        "{}",
        stderr_text(&empty_jobs)
    );
}
