use std::fs;

use crate::support::*;
use hpc_compose::job::{
    SubmissionKind, SubmissionRecordBuildOptions, build_submission_record,
    build_submission_record_with_options, jobs_dir_for, latest_record_path_for,
    load_submission_record, write_submission_record,
};
use serde_json::Value;

fn write_record(
    compose: &std::path::Path,
    submit_dir: &std::path::Path,
    job_id: &str,
    submitted_at: u64,
) {
    fs::create_dir_all(submit_dir).expect("submit dir");
    let plan = runtime_plan(compose);
    let mut record = build_submission_record(
        compose,
        submit_dir,
        &submit_dir.join(format!("{job_id}.sbatch")),
        &plan,
        job_id,
    )
    .expect("record");
    record.submitted_at = submitted_at;
    write_submission_record(&record).expect("write record");
}

fn write_record_with_kind(
    compose: &std::path::Path,
    submit_dir: &std::path::Path,
    job_id: &str,
    kind: SubmissionKind,
    submitted_at: u64,
) {
    fs::create_dir_all(submit_dir).expect("submit dir");
    let plan = runtime_plan(compose);
    let mut record = build_submission_record_with_options(
        compose,
        submit_dir,
        &submit_dir.join(format!("{job_id}.sbatch")),
        &plan,
        job_id,
        &SubmissionRecordBuildOptions {
            kind,
            service_name: (kind == SubmissionKind::Run).then(|| "app".to_string()),
            ..SubmissionRecordBuildOptions::default()
        },
    )
    .expect("record");
    record.submitted_at = submitted_at;
    write_submission_record(&record).expect("write record");
}

#[test]
fn jobs_list_scans_repo_tree_and_recovers_latest_when_pointer_is_missing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    let root = fs::canonicalize(tmpdir.path()).expect("canonical root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project_a = tmpdir.path().join("project-a");
    let project_b = tmpdir.path().join("project-b");
    fs::create_dir_all(&project_a).expect("project a");
    fs::create_dir_all(&project_b).expect("project b");

    let compose_a = write_prepare_compose(&project_a, &cache_dir);
    let compose_b = write_prepare_compose(&project_b, &cache_dir);
    let submit_a = tmpdir.path().join("submit-a");
    let submit_b = tmpdir.path().join("submit-b");

    write_record(&compose_a, &submit_a, "11111", 10);
    write_record(&compose_a, &submit_a, "22222", 20);
    write_record(&compose_b, &submit_b, "33333", 30);

    fs::remove_file(latest_record_path_for(&compose_a)).expect("remove latest");
    let runtime_dir = submit_a.join(".hpc-compose/22222/logs");
    fs::create_dir_all(&runtime_dir).expect("runtime dir");
    fs::write(runtime_dir.join("app.log"), "hello\n").expect("runtime log");

    let text = run_cli(tmpdir.path(), &["jobs", "list"]);
    assert_success(&text);
    let text_stdout = stdout_text(&text);
    assert!(latest_row(&text_stdout, "22222").is_some(), "{text_stdout}");
    assert!(latest_row(&text_stdout, "33333").is_some(), "{text_stdout}");
    assert!(latest_row(&text_stdout, "11111").is_none(), "{text_stdout}");
    assert!(
        has_normalized_line(&text_stdout, "JOB KIND COMPOSE AGE SUBMIT DIR RUNTIME"),
        "{text_stdout}"
    );

    // Bare `jobs` is the same listing as `jobs list`.
    let bare = run_cli(tmpdir.path(), &["jobs"]);
    assert_success(&bare);
    assert_eq!(stdout_text(&bare), text_stdout);

    let json = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    assert_eq!(
        payload["scan_root"],
        Value::from(root.display().to_string())
    );
    let jobs = payload["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 3);

    let job_11111 = jobs
        .iter()
        .find(|job| job["job_id"] == "11111")
        .expect("job 11111");
    let job_22222 = jobs
        .iter()
        .find(|job| job["job_id"] == "22222")
        .expect("job 22222");
    let job_33333 = jobs
        .iter()
        .find(|job| job["job_id"] == "33333")
        .expect("job 33333");

    assert_eq!(job_11111["is_latest"], Value::from(false));
    assert_eq!(job_22222["is_latest"], Value::from(true));
    assert_eq!(job_33333["is_latest"], Value::from(true));
    assert_eq!(job_22222["runtime_job_root_present"], Value::from(true));
    assert_eq!(job_11111["runtime_job_root_present"], Value::from(false));
    assert_eq!(job_22222["disk_usage_bytes"], Value::Null);
}

#[test]
fn jobs_list_marks_latest_independently_by_submission_kind() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record_with_kind(&compose, &submit_dir, "10001", SubmissionKind::Main, 10);
    write_record_with_kind(&compose, &submit_dir, "10002", SubmissionKind::Main, 20);
    write_record_with_kind(&compose, &submit_dir, "20001", SubmissionKind::Run, 15);
    write_record_with_kind(&compose, &submit_dir, "30001", SubmissionKind::Notebook, 12);

    let json = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let jobs = payload["jobs"].as_array().expect("jobs array");
    let by_id = |job_id: &str| {
        jobs.iter()
            .find(|job| job["job_id"] == job_id)
            .unwrap_or_else(|| panic!("missing job {job_id}"))
    };
    assert_eq!(by_id("10001")["is_latest"], Value::from(false));
    assert_eq!(by_id("10002")["is_latest"], Value::from(true));
    assert_eq!(by_id("20001")["is_latest"], Value::from(true));
    assert_eq!(by_id("30001")["is_latest"], Value::from(true));

    let text = run_cli(tmpdir.path(), &["jobs", "list"]);
    assert_success(&text);
    let stdout = stdout_text(&text);
    for (job_id, kind) in [("10002", "main"), ("20001", "run"), ("30001", "notebook")] {
        let row = latest_row(&stdout, job_id).unwrap_or_else(|| panic!("{job_id}:\n{stdout}"));
        assert!(row.contains(&format!(" {job_id} {kind} ")), "{row}");
    }
    assert!(latest_row(&stdout, "10001").is_none(), "{stdout}");
}

#[test]
fn jobs_list_reports_disk_usage_in_json_when_requested() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record(&compose, &submit_dir, "44444", 40);
    let runtime_dir = submit_dir.join(".hpc-compose/44444/logs");
    fs::create_dir_all(&runtime_dir).expect("runtime dir");
    fs::write(runtime_dir.join("app.log"), "hello world\n").expect("runtime log");

    let json = run_cli(
        &project,
        &["jobs", "list", "--disk-usage", "--format", "json"],
    );
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let jobs = payload["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["job_id"], Value::from("44444"));
    assert!(jobs[0]["disk_usage_bytes"].as_u64().unwrap_or(0) > 0);
}

#[test]
fn jobs_list_reports_legacy_runtime_root_and_disk_usage() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record(&compose, &submit_dir, "55556", 50);
    let metadata_root = jobs_dir_for(&compose)
        .parent()
        .expect("metadata root")
        .to_path_buf();
    let legacy_logs = metadata_root.join("55556/logs");
    fs::create_dir_all(&legacy_logs).expect("legacy logs");
    fs::write(legacy_logs.join("app.log"), "legacy runtime\n").expect("legacy log");

    let json = run_cli(
        &project,
        &["jobs", "list", "--disk-usage", "--format", "json"],
    );
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let job = &payload["jobs"].as_array().expect("jobs array")[0];
    assert_eq!(job["job_id"], Value::from("55556"));
    assert_eq!(job["runtime_job_root_present"], Value::from(false));
    assert_eq!(job["legacy_runtime_job_root_present"], Value::from(true));
    assert!(job["disk_usage_bytes"].as_u64().unwrap_or(0) > 0);

    let text = run_cli(&project, &["jobs", "list", "--disk-usage"]);
    assert_success(&text);
    let stdout = stdout_text(&text);
    let row = latest_row(&stdout, "55556").unwrap_or_else(|| panic!("{stdout}"));
    assert!(row.contains(" legacy "), "{row}");
    assert!(row.ends_with(" B") || row.ends_with("iB"), "{row}");
    assert!(
        normalized_lines(&stdout)
            .iter()
            .any(|line| line.ends_with(" RUNTIME DISK"))
    );
}

#[test]
fn jobs_list_reports_disk_usage_in_text_when_requested() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record(&compose, &submit_dir, "55555", 50);
    let runtime_dir = submit_dir.join(".hpc-compose/55555/logs");
    fs::create_dir_all(&runtime_dir).expect("runtime dir");
    fs::write(runtime_dir.join("app.log"), "hello world\n").expect("runtime log");

    let text = run_cli(&project, &["jobs", "list", "--disk-usage"]);
    assert_success(&text);
    let stdout = stdout_text(&text);
    assert!(stdout.starts_with("Tracked jobs in "), "{stdout}");
    let row = latest_row(&stdout, "55555").unwrap_or_else(|| panic!("{stdout}"));
    assert!(row.contains(" runtime "), "{row}");
    assert!(row.ends_with(" B") || row.ends_with("iB"), "{row}");
}

#[test]
fn jobs_list_colors_only_when_the_policy_allows_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    write_record(&compose, &tmpdir.path().join("submit"), "55557", 50);

    let forced = run_cli(&project, &["--color", "always", "jobs", "list"]);
    assert_success(&forced);
    let forced_stdout = stdout_text(&forced);
    assert!(forced_stdout.contains("\u{1b}["), "{forced_stdout:?}");
    // ANSI never shifts columns: stripped output parses like the plain table.
    let stripped = strip_ansi_codes(&forced_stdout);
    assert!(
        has_normalized_line(&stripped, "JOB KIND COMPOSE AGE SUBMIT DIR RUNTIME"),
        "{stripped}"
    );
    assert!(latest_row(&stripped, "55557").is_some(), "{stripped}");

    for args in [
        &["--color", "never", "jobs", "list"][..],
        &["jobs", "list"][..],
    ] {
        // `auto` on a pipe stays plain unless color is forced by the env.
        let plain = run_cli_with_env(&project, args, &[("CLICOLOR_FORCE", "0")]);
        assert_success(&plain);
        let plain_stdout = stdout_text(&plain);
        assert!(
            !plain_stdout.contains('\u{1b}'),
            "{args:?}: {plain_stdout:?}"
        );
        assert!(
            latest_row(&plain_stdout, "55557").is_some(),
            "{plain_stdout}"
        );
    }
}

/// Removes SGR escape sequences (`ESC [ ... m`).
fn strip_ansi_codes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            for next in chars.by_ref() {
                if next == 'm' {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[test]
fn jobs_list_handles_large_record_fixture_without_timing_gate() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    for index in 0..120 {
        write_record(
            &compose,
            &submit_dir,
            &format!("large-{index:03}"),
            1_000 + index,
        );
    }

    let json = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let jobs = payload["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 120);
    assert_eq!(jobs[0]["job_id"], Value::from("large-119"));
    assert_eq!(jobs[119]["job_id"], Value::from("large-000"));
    assert_eq!(jobs[0]["is_latest"], Value::from(true));
    assert_eq!(jobs[119]["is_latest"], Value::from(false));
}

#[test]
fn jobs_list_ignores_stale_latest_pointer() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record(&compose, &submit_dir, "11111", 10);
    write_record(&compose, &submit_dir, "22222", 20);

    let older = load_submission_record(&compose, Some("11111")).expect("older");
    fs::write(
        latest_record_path_for(&compose),
        serde_json::to_vec_pretty(&older).expect("stale latest"),
    )
    .expect("overwrite latest");

    let json = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let jobs = payload["jobs"].as_array().expect("jobs array");
    let older_job = jobs
        .iter()
        .find(|job| job["job_id"] == "11111")
        .expect("older job");
    let newer_job = jobs
        .iter()
        .find(|job| job["job_id"] == "22222")
        .expect("newer job");
    assert_eq!(older_job["is_latest"], Value::from(false));
    assert_eq!(newer_job["is_latest"], Value::from(true));
}

#[test]
fn jobs_list_ignores_corrupt_records_and_reports_valid_jobs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record(&compose, &submit_dir, "11111", 10);
    let jobs_dir = jobs_dir_for(&compose);
    fs::create_dir_all(&jobs_dir).expect("jobs dir exists");
    fs::write(jobs_dir.join("corrupt.json"), "{not json").expect("corrupt record");

    let json = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let jobs = payload["jobs"].as_array().expect("jobs array");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["job_id"], Value::from("11111"));
    let json_stderr = stderr_text(&json);
    let notice: Value = serde_json::from_str(json_stderr.trim()).expect("notice json");
    assert_eq!(notice["schema_version"], Value::from(1));
    assert_eq!(notice["level"], Value::from("warning"));
    assert_eq!(notice["code"], Value::from("corrupt_job_record"));
    assert!(
        notice["message"]
            .as_str()
            .expect("notice message")
            .contains("ignoring corrupt job record")
    );
    assert_eq!(notice["remediation"], Value::Null);
    let notice_message = notice["message"].as_str().expect("notice message");
    assert_eq!(
        json_stderr,
        format!(
            "{{\"schema_version\":1,\"level\":\"warning\",\"code\":\"corrupt_job_record\",\"message\":{},\"remediation\":null}}\n",
            serde_json::to_string(notice_message).expect("notice message JSON")
        )
    );

    let text = run_cli(tmpdir.path(), &["jobs", "list"]);
    assert_success(&text);
    let stdout = stdout_text(&text);
    assert!(stdout.contains("11111"));
    assert!(!stdout.contains("corrupt"));
    assert_eq!(stderr_text(&text), format!("warning: {notice_message}\n"));
}

#[test]
fn jobs_list_ignores_latest_pointer_to_missing_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, &cache_dir);
    let submit_dir = tmpdir.path().join("submit");

    write_record(&compose, &submit_dir, "11111", 10);
    write_record(&compose, &submit_dir, "22222", 20);

    let mut missing = load_submission_record(&compose, Some("11111")).expect("missing pointer");
    missing.job_id = "99999".into();
    fs::write(
        latest_record_path_for(&compose),
        serde_json::to_vec_pretty(&missing).expect("missing latest"),
    )
    .expect("overwrite latest");

    let json = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json);
    let payload: Value = serde_json::from_str(&stdout_text(&json)).expect("jobs json");
    let jobs = payload["jobs"].as_array().expect("jobs array");
    let older_job = jobs
        .iter()
        .find(|job| job["job_id"] == "11111")
        .expect("older job");
    let newer_job = jobs
        .iter()
        .find(|job| job["job_id"] == "22222")
        .expect("newer job");
    assert_eq!(older_job["is_latest"], Value::from(false));
    assert_eq!(newer_job["is_latest"], Value::from(true));
}

/// The whitespace-normalized `jobs list` row for `job_id` when it carries the
/// latest marker (`●` on UTF-8 terminals, `*` otherwise).
fn latest_row(text: &str, job_id: &str) -> Option<String> {
    normalized_lines(text).into_iter().find(|line| {
        line.starts_with(&format!("\u{25cf} {job_id} "))
            || line.starts_with(&format!("* {job_id} "))
    })
}

#[test]
fn up_seals_submitted_script_records_image_digests_and_tracks_lineage() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    let resume_dir = root.join("resume");
    let local_img = root.join("worker.sqsh");
    fs::write(&local_img, b"worker-image-bytes-v1").expect("write image v1");

    let compose = root.join("compose.yaml");
    let spec_v1 = format!(
        "name: lineage-demo\nx-slurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, run-1]\n",
        cache_dir.display(),
        resume_dir.display(),
        local_img.display(),
    );
    fs::write(&compose, &spec_v1).expect("write compose v1");

    let job_counter = root.join("sbatch.counter");
    fs::write(&job_counter, "7000\n").expect("counter");
    let sbatch = root.join("fake-sbatch");
    write_script(
        &sbatch,
        &format!(
            "#!/usr/bin/env bash\nset -euo pipefail\nc=$(cat '{}')\nc=$((c + 1))\necho \"$c\" > '{}'\necho \"Submitted batch job $c\"\n",
            job_counter.display(),
            job_counter.display()
        ),
    );
    let enroot = root.join("fake-enroot");
    write_script(&enroot, "#!/usr/bin/env bash\nexit 0\n");
    let srun = root.join("fake-srun");
    write_script(&srun, "#!/usr/bin/env bash\nexit 0\n");

    let run_up = |extra_args: &[&str]| {
        let mut args = vec![
            "up",
            "-f",
            compose.to_str().expect("compose"),
            "--detach",
            "--no-preflight",
            "--sbatch-bin",
            sbatch.to_str().expect("sbatch"),
            "--enroot-bin",
            enroot.to_str().expect("enroot"),
            "--srun-bin",
            srun.to_str().expect("srun"),
        ];
        args.extend_from_slice(extra_args);
        run_cli(root, &args)
    };

    // 1. First submit seals .hpc-compose/jobs/7001.sbatch, records script_sha256,
    // and records local image artifact_sha256 in provenance.image_digests.
    let first_out = run_up(&[]);
    assert_success(&first_out);
    let rec1 = load_submission_record(&compose, Some("7001")).expect("rec1");
    let archived1 = root.join(".hpc-compose/jobs/7001.sbatch");
    assert!(
        archived1.is_file(),
        "expected sealed script {}",
        archived1.display()
    );
    let script1_bytes = fs::read(&archived1).expect("read archived1");
    assert!(rec1.script_sha256.as_deref().is_some_and(|s| s.len() == 64));
    assert_eq!(
        rec1.archived_script_path.as_deref(),
        Some(archived1.as_path())
    );
    let prov1 = rec1.provenance.as_ref().expect("prov1");
    let digest1 = prov1
        .image_digests
        .get("app")
        .and_then(|d| d.artifact_sha256.clone())
        .expect("app artifact_sha256");
    assert_eq!(digest1.len(), 64);
    assert!(rec1.lineage.is_none());

    // 2. Edit the image bytes and command, then submit again: hpc-compose.sbatch is
    // overwritten, 7001.sbatch stays byte-identical, 7002.sbatch records new bytes/digest,
    // and automatic resume lineage links 7002 -> 7001 (root 7001).
    fs::write(&local_img, b"worker-image-bytes-v2-changed").expect("write image v2");
    fs::write(&compose, spec_v1.replace("run-1", "run-2")).expect("write compose v2");
    let second_out = run_up(&["--allow-resume-changes"]);
    assert_success(&second_out);
    let rec2 = load_submission_record(&compose, Some("7002")).expect("rec2");
    assert_eq!(
        fs::read(&archived1).expect("archived1 intact"),
        script1_bytes,
        "subsequent `up` must never overwrite prior job's sealed .sbatch"
    );
    let archived2 = root.join(".hpc-compose/jobs/7002.sbatch");
    assert!(archived2.is_file());
    assert_ne!(rec1.script_sha256, rec2.script_sha256);
    let digest2 = rec2
        .provenance
        .as_ref()
        .expect("prov2")
        .image_digests
        .get("app")
        .and_then(|d| d.artifact_sha256.clone())
        .expect("app artifact_sha256 v2");
    assert_ne!(digest1, digest2);
    let lineage2 = rec2.lineage.as_ref().expect("automatic resume lineage");
    assert_eq!(lineage2.parent_job_id, "7001");
    assert_eq!(lineage2.root_job_id, "7001");
    assert_eq!(lineage2.relation, hpc_compose::job::LineageRelation::Resume);

    // 3. Explicit --parent-job 7002 --relation derived preserves transitive root 7001.
    let third_out = run_up(&[
        "--allow-resume-changes",
        "--parent-job",
        "7002",
        "--relation",
        "derived",
    ]);
    assert_success(&third_out);
    let rec3 = load_submission_record(&compose, Some("7003")).expect("rec3");
    let lineage3 = rec3.lineage.as_ref().expect("explicit derived lineage");
    assert_eq!(lineage3.parent_job_id, "7002");
    assert_eq!(lineage3.root_job_id, "7001");
    assert_eq!(
        lineage3.relation,
        hpc_compose::job::LineageRelation::Derived
    );

    // 4. `jobs list --lineage` displays the parent-child chain cleanly.
    let list_out = run_cli(root, &["jobs", "list", "--lineage"]);
    assert_success(&list_out);
    let list_text = stdout_text(&list_out);
    assert!(
        list_text.contains("resume <- 7001 (root 7001)"),
        "{list_text}"
    );
    assert!(
        list_text.contains("derived <- 7002 (root 7001)"),
        "{list_text}"
    );

    // 5. `diff 7001 7002` surfaces script_sha256, lineage, and image_digests deltas.
    let diff_out = run_cli(
        root,
        &[
            "diff",
            "-f",
            compose.to_str().expect("compose"),
            "7001",
            "7002",
            "--format",
            "json",
        ],
    );
    assert_success(&diff_out);
    let diff_json: Value = serde_json::from_str(&stdout_text(&diff_out)).expect("diff json");
    let prov_paths: Vec<&str> = diff_json["provenance_changes"]
        .as_array()
        .expect("provenance_changes")
        .iter()
        .filter_map(|c| c["path"].as_str())
        .collect();
    assert!(
        prov_paths.contains(&"provenance.image_digests.app.artifact_sha256"),
        "{prov_paths:?}"
    );
    assert!(prov_paths.contains(&"script_sha256"), "{prov_paths:?}");
    assert!(
        prov_paths.contains(&"lineage.parent_job_id"),
        "{prov_paths:?}"
    );

    // 6. Cleaning old jobs removes their sealed .sbatch files too.
    let clean_out = run_cli(
        root,
        &[
            "clean",
            "-f",
            compose.to_str().expect("compose"),
            "--all",
            "--yes",
        ],
    );
    assert_success(&clean_out);
    assert!(
        !archived1.exists(),
        "clean should remove sealed 7001.sbatch"
    );
    assert!(
        !archived2.exists(),
        "clean should remove sealed 7002.sbatch"
    );
    assert!(
        root.join(".hpc-compose/jobs/7003.sbatch").exists(),
        "clean --all should keep latest job 7003.sbatch"
    );
}
