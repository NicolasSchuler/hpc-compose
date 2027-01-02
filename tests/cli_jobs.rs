use std::fs;
use std::path::{Path, PathBuf};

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
        has_normalized_line(&text_stdout, "JOB NAME STATE AGE WALL DIR"),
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
    for (job_id, suffix) in [
        ("10002", None),
        ("20001", Some("(run)")),
        ("30001", Some("(notebook)")),
    ] {
        let row = latest_row(&stdout, job_id).unwrap_or_else(|| panic!("{job_id}:\n{stdout}"));
        if let Some(tag) = suffix {
            assert!(row.contains(tag), "{row}");
        }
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
    let row = row.trim_end_matches(" latest");
    assert!(row.contains(" submit "), "{row}");
    assert!(row.ends_with(" B") || row.ends_with("iB"), "{row}");
    assert!(
        normalized_lines(&stdout)
            .iter()
            .any(|line| line.ends_with(" DIR DISK"))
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
    let row = row.trim_end_matches(" latest");
    assert!(row.contains(" submit "), "{row}");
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
        has_normalized_line(&stripped, "JOB NAME STATE AGE WALL DIR"),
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

    fs::create_dir_all(&submit_dir).expect("submit dir");
    let plan = runtime_plan(&compose);
    let jobs_dir = jobs_dir_for(&compose);
    fs::create_dir_all(&jobs_dir).expect("jobs dir");
    for index in 0..120u64 {
        let job_id = format!("large-{index:03}");
        let mut record = build_submission_record(
            &compose,
            &submit_dir,
            &submit_dir.join(format!("{job_id}.sbatch")),
            &plan,
            &job_id,
        )
        .expect("record");
        record.submitted_at = 1_000 + index;
        if index + 1 == 120 {
            write_submission_record(&record).expect("write latest record");
        } else {
            let bytes = serde_json::to_vec_pretty(&record).expect("serialize record");
            fs::write(jobs_dir.join(format!("{job_id}.json")), bytes).expect("write record");
        }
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
fn jobs_list_reports_many_unreadable_records_in_one_line() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    for project in ["first", "second"] {
        let jobs_dir = tmpdir.path().join(project).join(".hpc-compose/jobs");
        fs::create_dir_all(&jobs_dir).expect("jobs dir");
        for id in ["1", "2"] {
            fs::write(jobs_dir.join(format!("{id}.json")), "{not json").expect("record");
        }
    }
    let list = run_cli(tmpdir.path(), &["jobs", "list"]);
    assert_success(&list);
    let stderr = stderr_text(&list);
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    assert!(
        stderr.contains("ignoring 4 job records that cannot be read, such as "),
        "{stderr}"
    );
    assert!(
        stdout_text(&list).contains("no tracked jobs yet; preview one with `hpc-compose plan`"),
        "{}",
        stdout_text(&list)
    );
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
/// `latest` marker.
fn latest_row(text: &str, job_id: &str) -> Option<String> {
    normalized_lines(text)
        .into_iter()
        .find(|line| line.starts_with(&format!("{job_id} ")) && line.ends_with(" latest"))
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
        "name: lineage-demo\nslurm:\n  cache_dir: {}\n  resume:\n    path: {}\nservices:\n  app:\n    image: {}\n    command: [echo, run-1]\n",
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

#[test]
fn stats_receipt_badge_open_and_jobs_export_badge_work_end_to_end() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(root, cache_root.path());

    for (job_id, gpu_util, submitted_at) in [
        ("8801", 82_u32, 1_700_000_000_u64),
        ("8802", 91, 1_700_001_000),
    ] {
        write_record(&compose, root, job_id, submitted_at);
        let job_dir = root.join(".hpc-compose").join(job_id);
        fs::create_dir_all(&job_dir).expect("job dir");
        fs::write(
            job_dir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": submitted_at + 10,
                "job_finished_at": submitted_at + 130,
                "job_exit_code": 0,
                "services": [{
                    "service_name": "app",
                    "started_at": submitted_at + 10,
                    "finished_at": submitted_at + 130,
                    "last_exit_code": 0,
                    "completed_successfully": true,
                    "readiness_configured": false
                }]
            })
            .to_string(),
        )
        .expect("state");
        fs::write(
            job_dir.join("host.json"),
            serde_json::json!({
                "schema_version": 1,
                "node_count": 1,
                "gpus": [{"vendor": "nvidia", "name": "NVIDIA RTX 4090", "memory_total_mib": 24564}]
            })
            .to_string(),
        )
        .expect("host.json");
        write_gpu_sampler_output(&job_dir, submitted_at + 10, 0, gpu_util);
    }

    // 1. stats --receipt --receipt-svg --co2-g-per-kwh --badge
    let receipt_svg = root.join("out/receipt.svg");
    let badge_svg = root.join("out/badge.svg");
    let stats_out = run_cli_with_env(
        root,
        &[
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8801",
            "--receipt",
            "--receipt-svg",
            receipt_svg.to_str().expect("receipt_svg"),
            "--co2-g-per-kwh",
            "400",
            "--badge",
            badge_svg.to_str().expect("badge_svg"),
        ],
        &[("LC_ALL", "C.UTF-8"), ("TERM", "xterm-256color")],
    );
    assert_success(&stats_out);
    let receipt_stdout = stdout_text(&stats_out);
    assert!(
        receipt_stdout.contains("HPC-COMPOSE · RUN RECEIPT"),
        "{receipt_stdout}"
    );
    assert!(receipt_stdout.contains("EST. CO2"), "{receipt_stdout}");
    assert!(
        receipt_stdout.contains("NVIDIA RTX 4090"),
        "{receipt_stdout}"
    );
    for heading in [
        "WHAT RAN",
        "WHAT IT COST",
        "HOW MUCH WAS MEASURED",
        "DETAILS",
    ] {
        assert!(receipt_stdout.contains(heading), "{receipt_stdout}");
    }
    assert!(
        receipt_stdout.contains("TELEMETRY UPTIME") && receipt_stdout.contains("GPU UTIL"),
        "{receipt_stdout}"
    );
    let receipt_svg_str = fs::read_to_string(&receipt_svg).expect("read receipt svg");
    assert!(receipt_svg_str.starts_with("<svg ") && receipt_svg_str.contains("SHA256 "));
    assert!(
        receipt_svg_str.contains(">DETAILS<") && receipt_svg_str.contains("<rect width=\"460\""),
        "the default SVG receipt is the full layout on a tinted panel: {receipt_svg_str}"
    );
    let badge_svg_str = fs::read_to_string(&badge_svg).expect("read badge svg");
    assert!(badge_svg_str.starts_with("<svg ") && badge_svg_str.contains("job 8801"));
    assert!(
        badge_svg_str.contains("% uptime") && !badge_svg_str.contains("% obs"),
        "the badge names telemetry uptime like the receipt: {badge_svg_str}"
    );

    // Under TERM=dumb, the terminal receipt degrades cleanly to pure ASCII
    // (`+---` borders and `, ` separator instead of Unicode box drawing / `·`).
    let dumb_out = run_cli_with_env(
        root,
        &[
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8801",
            "--receipt",
        ],
        &[("TERM", "dumb")],
    );
    assert_success(&dumb_out);
    let dumb_stdout = stdout_text(&dumb_out);
    assert!(
        dumb_stdout.is_ascii(),
        "expected pure ASCII receipt under TERM=dumb:\n{dumb_stdout}"
    );
    assert!(
        dumb_stdout.contains("+---") && dumb_stdout.contains("HPC-COMPOSE, RUN RECEIPT"),
        "expected ASCII receipt frame and heading under TERM=dumb:\n{dumb_stdout}"
    );
    assert!(
        !dumb_stdout.contains("HPC-COMPOSE · RUN RECEIPT"),
        "TERM=dumb must not emit Unicode middot:\n{dumb_stdout}"
    );

    // --receipt-layout summary keeps the three headline groups in both
    // renderings; --receipt-backdrop transparent drops the SVG canvas panel.
    let summary_svg = root.join("out/receipt-summary.svg");
    let summary_out = run_cli(
        root,
        &[
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8801",
            "--receipt",
            "--receipt-svg",
            summary_svg.to_str().expect("summary_svg"),
            "--receipt-layout",
            "summary",
            "--receipt-backdrop",
            "transparent",
        ],
    );
    assert_success(&summary_out);
    let summary_stdout = stdout_text(&summary_out);
    assert!(
        summary_stdout.contains("HOW MUCH WAS MEASURED"),
        "{summary_stdout}"
    );
    assert!(
        !summary_stdout.contains("DETAILS") && !summary_stdout.contains("GPU UTIL"),
        "{summary_stdout}"
    );
    let summary_svg_str = fs::read_to_string(&summary_svg).expect("read summary svg");
    assert!(
        summary_svg_str.contains(">HOW MUCH WAS MEASURED<"),
        "{summary_svg_str}"
    );
    assert!(
        !summary_svg_str.contains(">DETAILS<") && !summary_svg_str.contains("<rect width=\"460\""),
        "{summary_svg_str}"
    );

    // The layout needs a receipt to lay out, the backdrop an SVG to sit behind.
    for (flags, missing) in [
        (&["--receipt-layout", "summary"][..], "--receipt"),
        (
            &["--receipt", "--receipt-backdrop", "transparent"][..],
            "--receipt-svg",
        ),
    ] {
        let mut args = vec![
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8801",
        ];
        args.extend_from_slice(flags);
        let rejected = run_cli(root, &args);
        assert_eq!(rejected.status.code(), Some(2), "{flags:?}");
        assert!(
            stderr_text(&rejected).contains(missing),
            "{flags:?}: {}",
            stderr_text(&rejected)
        );
    }

    // Reject negative --co2-g-per-kwh with usage exit code 2.
    let bad_co2 = run_cli(
        root,
        &[
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8801",
            "--receipt",
            "--co2-g-per-kwh=-5",
        ],
    );
    assert_eq!(bad_co2.status.code(), Some(2));

    // 2. stats --open & diff --open with fake HPC_COMPOSE_BROWSER_BIN
    #[cfg(unix)]
    {
        let marker = root.join("opened-urls.log");
        let fake_browser = root.join("fake-browser.sh");
        write_script(
            &fake_browser,
            &format!("#!/bin/sh\necho \"$1\" >> \"{}\"\n", marker.display()),
        );

        let open_stats = run_cli_with_env(
            root,
            &[
                "stats",
                "-f",
                compose.to_str().expect("compose"),
                "--job-id",
                "8801",
                "--open",
            ],
            &[(
                "HPC_COMPOSE_BROWSER_BIN",
                fake_browser.to_str().expect("bin"),
            )],
        );
        assert_success(&open_stats);

        let open_diff = run_cli_with_env(
            root,
            &[
                "diff",
                "-f",
                compose.to_str().expect("compose"),
                "8801",
                "8802",
                "--open",
            ],
            &[(
                "HPC_COMPOSE_BROWSER_BIN",
                fake_browser.to_str().expect("bin"),
            )],
        );
        assert_success(&open_diff);

        let opened = fs::read_to_string(&marker).expect("opened marker");
        let lines: Vec<&str> = opened.lines().collect();
        assert_eq!(lines.len(), 2, "expected 2 browser launches: {opened}");
        for path in lines {
            let html = fs::read_to_string(path).expect("opened html exists");
            assert!(
                html.contains("default-src 'none'"),
                "must be offline CSP report"
            );
            let _ = fs::remove_file(path);
        }
    }

    // 3. jobs export --jobs 8801,8802 --badge --ro-crate + --verify
    let bundle_dir = root.join("exported-bundle");
    let export_out = run_cli(
        root,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().expect("compose"),
            "--jobs",
            "8801,8802",
            "--out",
            bundle_dir.to_str().expect("bundle_dir"),
            "--badge",
            "--ro-crate",
            "--format",
            "json",
        ],
    );
    assert_success(&export_out);
    let export_json: Value = serde_json::from_str(&stdout_text(&export_out)).expect("export json");
    assert_eq!(export_json["export"]["receipt"]["badge_included"], true);
    assert!(export_json["export"]["receipt"]["badge_svg_sha256"].is_string());
    assert!(bundle_dir.join("badge.svg").is_file());
    let ro_crate = fs::read_to_string(bundle_dir.join("ro-crate-metadata.json")).expect("ro-crate");
    assert!(ro_crate.contains("badge.svg"));

    let verify_out = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle_dir"),
        ],
    );
    assert_success(&verify_out);

    // Provenance statement records badge inclusion and RO-Crate uses image/svg+xml.
    let prov = fs::read_to_string(bundle_dir.join("provenance-statement.json"))
        .expect("provenance-statement.json");
    let prov_json: Value = serde_json::from_str(&prov).expect("prov json");
    assert_eq!(
        prov_json["predicate"]["buildDefinition"]["externalParameters"]["badge"],
        true
    );
    assert!(
        ro_crate.contains("image/svg+xml"),
        "RO-Crate must label badge.svg as image/svg+xml: {ro_crate}"
    );

    // Offline stats --receipt works locally without scheduler binaries.
    let offline_receipt = run_cli_with_env(
        root,
        &[
            "--offline",
            "stats",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8801",
            "--receipt",
        ],
        &[("LC_ALL", "C.UTF-8"), ("TERM", "xterm-256color")],
    );
    assert_success(&offline_receipt);
    assert!(stdout_text(&offline_receipt).contains("HPC-COMPOSE · RUN RECEIPT"));

    // Stripping badge_svg_sha256 while badge_included=true fails verification.
    let receipt_path = bundle_dir.join("bundle-receipt.json");
    let orig_receipt = fs::read_to_string(&receipt_path).expect("read receipt");
    let mut tampered_receipt: Value = serde_json::from_str(&orig_receipt).expect("parse receipt");
    tampered_receipt
        .as_object_mut()
        .expect("object")
        .remove("badge_svg_sha256");
    fs::write(
        &receipt_path,
        serde_json::to_string_pretty(&tampered_receipt).expect("serialize"),
    )
    .expect("write tampered receipt");
    let tampered_verify = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle_dir"),
        ],
    );
    assert!(
        !tampered_verify.status.success(),
        "verify must reject bundle-receipt.json with badge_included=true and missing badge_svg_sha256"
    );

    // Restore receipt, tamper badge.svg bytes -> verify must fail.
    fs::write(&receipt_path, &orig_receipt).expect("restore receipt");
    fs::write(bundle_dir.join("badge.svg"), "<svg>tampered</svg>").expect("tamper badge");
    let badge_tamper_verify = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle_dir"),
        ],
    );
    assert!(
        !badge_tamper_verify.status.success(),
        "verify must reject modified badge.svg"
    );
}

#[test]
fn prompt_cli_reads_local_and_bar_cache_fast_and_stays_silent_when_idle() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let empty_bar = root.join("no-bar");

    // 1. Empty workspace with no bar cache -> exit 0, empty stdout.
    let idle = run_cli_with_env(
        root,
        &["prompt"],
        &[(
            "HPC_COMPOSE_BAR_STATE_DIR",
            empty_bar.to_str().expect("bar"),
        )],
    );
    assert_success(&idle);
    assert!(
        stdout_text(&idle).is_empty(),
        "idle prompt must emit 0 bytes"
    );

    // 2. Local active tracked job -> prints GPU utilization segment without Slurm binaries.
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(root, cache_root.path());
    write_record(&compose, root, "8901", 1_700_000_000);
    let job_dir = root.join(".hpc-compose/8901");
    fs::create_dir_all(job_dir.join("metrics")).expect("metrics");
    fs::write(
        job_dir.join("state.json"),
        serde_json::json!({
            "job_status": "running",
            "lifecycle": "running",
            "job_started_at": 1_700_000_010u64,
            "services": []
        })
        .to_string(),
    )
    .expect("state");
    fs::write(
        job_dir.join("metrics/gpu.jsonl"),
        "{\"ts\":1700000100,\"utilization_gpu\":84.0}\n",
    )
    .expect("gpu.jsonl");

    let local_text = run_cli_with_env(
        root,
        &["prompt", "--source", "local"],
        &[(
            "HPC_COMPOSE_BAR_STATE_DIR",
            empty_bar.to_str().expect("bar"),
        )],
    );
    assert_success(&local_text);
    let seg = stdout_text(&local_text);
    assert!(seg.contains("#8901") && seg.contains("84% GPU"), "{seg}");

    let local_json = run_cli_with_env(
        root,
        &["prompt", "--source", "local", "--format", "json"],
        &[(
            "HPC_COMPOSE_BAR_STATE_DIR",
            empty_bar.to_str().expect("bar"),
        )],
    );
    assert_success(&local_json);
    let parsed: Value = serde_json::from_str(&stdout_text(&local_json)).expect("prompt json");
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["active"], true);
    assert_eq!(parsed["job_id"], "8901");

    let tmux_out = run_cli_with_env(
        root,
        &["prompt", "--source", "local", "--format", "tmux", "--ascii"],
        &[(
            "HPC_COMPOSE_BAR_STATE_DIR",
            empty_bar.to_str().expect("bar"),
        )],
    );
    assert_success(&tmux_out);
    assert!(stdout_text(&tmux_out).starts_with("#[fg=green]* ##8901"));
}

#[cfg(unix)]
#[test]
fn watch_line_mode_notify_emits_sanitized_osc_sequence() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(root, cache_root.path());
    write_record(&compose, root, "8955", 1_700_000_000);

    let squeue_state = root.join("squeue.state");
    fs::write(&squeue_state, "RUNNING\n").expect("squeue state");
    let inner_squeue = write_fake_squeue(root, &squeue_state);
    let sacct_state = root.join("sacct.state");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct state");
    let fake_sacct = write_fake_sacct(root, &sacct_state);

    let fake_squeue = root.join("fake-squeue-step");
    write_script(
        &fake_squeue,
        &format!(
            "#!/bin/sh\n\"{}\" \"$@\"\nstatus=$?\nrm -f \"{}\"\nexit $status\n",
            inner_squeue.display(),
            squeue_state.display()
        ),
    );

    let out = run_cli_with_env(
        root,
        &[
            "watch",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "8955",
            "--watch-mode",
            "line",
            "--notify=osc",
            "--squeue-bin",
            fake_squeue.to_str().expect("squeue"),
            "--sacct-bin",
            fake_sacct.to_str().expect("sacct"),
        ],
        &[
            ("HPC_COMPOSE_FORCE_NOTIFY", "1"),
            ("HPC_COMPOSE_INTERNAL_POLL_MS", "20"),
            ("TERM_PROGRAM", "iTerm.app"),
        ],
    );
    assert_success(&out);
    let err_bytes = String::from_utf8_lossy(&out.stderr);
    assert!(
        err_bytes.contains("\x1b]9;") && err_bytes.contains("8955"),
        "expected sanitized OSC 9 notification on stderr: {err_bytes:?}"
    );
}

#[test]
fn jobs_trends_summarizes_local_and_archive_runs_in_text_csv_and_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    fs::create_dir_all(root.join(".git")).expect("git root");
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(root, cache_root.path());
    let plan = runtime_plan(&compose);

    for (job_id, submitted_at, tp_size, gpu_util, loss, tok_s) in [
        ("9201", 1_700_000_000u64, "1", 72.0f64, 1.85f64, 410.0f64),
        ("9202", 1_700_000_600u64, "2", 89.0f64, 1.42f64, 790.0f64),
    ] {
        let mut record = build_submission_record_with_options(
            &compose,
            root,
            &root.join(format!("{job_id}.sbatch")),
            &plan,
            job_id,
            &SubmissionRecordBuildOptions {
                config_snapshot_yaml: Some(format!(
                    "services:\n  app:\n    environment:\n      TP_SIZE: \"{tp_size}\"\n      API_TOKEN: \"<redacted>\"\n"
                )),
                ..SubmissionRecordBuildOptions::default()
            },
        )
        .expect("record");
        record.submitted_at = submitted_at;
        write_submission_record(&record).expect("write record");

        let job_dir = root.join(".hpc-compose").join(job_id);
        fs::create_dir_all(job_dir.join("metrics")).expect("metrics dir");
        fs::write(
            job_dir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": submitted_at + 10,
                "job_finished_at": submitted_at + 130,
                "job_exit_code": 0,
                "services": []
            })
            .to_string(),
        )
        .expect("state");
        fs::write(
            job_dir.join("metrics/meta.json"),
            r#"{"interval_seconds":5,"collectors":["gpu"]}"#,
        )
        .expect("meta");
        let mut gpu = String::new();
        let mut cov = String::new();
        for step in 0..=24 {
            let ts = submitted_at + 10 + step * 5;
            gpu.push_str(&format!(
                "{{\"ts\":{ts},\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":{gpu_util},\"memory_used_mib\":12400,\"memory_total_mib\":24564,\"power_draw_w\":250.0}}\n"
            ));
            cov.push_str(&format!(
                "{{\"ts\":{ts},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n"
            ));
        }
        fs::write(job_dir.join("metrics/gpu.jsonl"), gpu).expect("gpu.jsonl");
        fs::write(job_dir.join("metrics/coverage.jsonl"), cov).expect("coverage.jsonl");
        fs::write(
            job_dir.join("app_metrics.jsonl"),
            format!(
                "{{\"ts\":{},\"metric\":\"loss\",\"value\":{loss},\"direction\":\"lower_is_better\"}}\n{{\"ts\":{},\"metric\":\"tok_s\",\"value\":{tok_s},\"unit\":\"tok/s\",\"direction\":\"higher_is_better\"}}\n",
                submitted_at + 100,
                submitted_at + 100
            ),
        )
        .expect("app_metrics.jsonl");
    }

    let text = run_cli(root, &["--offline", "jobs", "trends"]);
    assert_success(&text);
    let text_out = stdout_text(&text);
    assert!(
        text_out.contains("9201") && text_out.contains("9202"),
        "{text_out}"
    );
    assert!(
        text_out.contains("TP_SIZE=1->2") || text_out.contains("TP_SIZE=1→2"),
        "expected config delta in text trends: {text_out}"
    );
    assert!(
        text_out.contains("loss") && text_out.contains("tok_s"),
        "{text_out}"
    );

    let json = run_cli(root, &["--offline", "jobs", "trends", "--format", "json"]);
    assert_success(&json);
    let parsed: Value = serde_json::from_str(&stdout_text(&json)).expect("trends json");
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["runs"].as_array().map(Vec::len), Some(2));
    assert_eq!(parsed["runs"][0]["job_id"], "9201");
    assert_eq!(parsed["runs"][1]["job_id"], "9202");
    assert!(
        parsed["runs"][1]["config_changes_vs_prev"]
            .as_array()
            .expect("config changes")
            .iter()
            .any(|d| d.as_str().is_some_and(|s| s.contains("TP_SIZE"))),
        "expected TP_SIZE config delta: {parsed}"
    );
    assert_eq!(parsed["runs"][1]["app_metrics"]["loss"]["last"], 1.42);
    assert_eq!(parsed["runs"][1]["app_metrics"]["tok_s"]["last"], 790.0);

    let csv = run_cli(root, &["--offline", "jobs", "trends", "--format", "csv"]);
    assert_success(&csv);
    let csv_out = stdout_text(&csv);
    let csv_lines: Vec<&str> = csv_out.lines().collect();
    assert_eq!(csv_lines.len(), 3, "expected header + 2 rows: {csv_out}");
    assert!(csv_lines[0].starts_with("job_id,submitted_at,"));
    assert!(csv_lines[1].starts_with("9201,"));
    assert!(csv_lines[2].starts_with("9202,"));

    let bundle_dir = root.join("trend-bundle");
    let export = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--jobs",
            "9201,9202",
            "--out",
            bundle_dir.to_str().expect("bundle"),
        ],
    );
    assert_success(&export);

    let archive_json = run_cli(
        root,
        &[
            "--offline",
            "jobs",
            "trends",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--format",
            "json",
        ],
    );
    assert_success(&archive_json);
    let archive_parsed: Value =
        serde_json::from_str(&stdout_text(&archive_json)).expect("archive trends json");
    assert_eq!(archive_parsed["runs"].as_array().map(Vec::len), Some(2));
    assert_eq!(archive_parsed["runs"][0]["job_id"], "9201");
    assert_eq!(archive_parsed["runs"][1]["job_id"], "9202");

    let bad_limit = run_cli(root, &["jobs", "trends", "--limit", "0"]);
    assert_eq!(bad_limit.status.code(), Some(2));
    let huge_limit = run_cli(root, &["jobs", "trends", "--limit", "201"]);
    assert_eq!(huge_limit.status.code(), Some(2));

    #[cfg(unix)]
    {
        use std::os::unix::fs::symlink;
        let outside = tempfile::tempdir().expect("outside");
        let outside_jobs = outside.path().join("jobs");
        fs::create_dir_all(&outside_jobs).expect("outside jobs");
        fs::copy(
            bundle_dir.join(".hpc-compose/jobs/9201.json"),
            outside_jobs.join("9201.json"),
        )
        .expect("copy record");

        let escape_archive = root.join("escape-archive");
        fs::create_dir_all(escape_archive.join(".hpc-compose")).expect("escape meta");
        symlink(&outside_jobs, escape_archive.join(".hpc-compose/jobs")).expect("symlink jobs");
        let escaped = run_cli(
            root,
            &[
                "--offline",
                "jobs",
                "trends",
                "--archive-root",
                escape_archive.to_str().expect("escape"),
                "--format",
                "json",
            ],
        );
        assert!(
            !escaped.status.success(),
            "symlinked archive jobs dir outside archive_root must be rejected"
        );
        let err = stderr_text(&escaped);
        assert!(
            err.contains("archive_record_skipped") && err.contains("escapes archive root"),
            "expected structured archive escape warning on stderr: {err}"
        );
    }
}

#[test]
fn watch_export_cast_writes_deterministic_asciinema_v2_from_archive() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(root, cache_root.path());
    write_record(&compose, root, "9301", 1_700_000_000);

    let job_dir = root.join(".hpc-compose/9301");
    fs::create_dir_all(job_dir.join("metrics")).expect("metrics");
    fs::write(
        job_dir.join("state.json"),
        serde_json::json!({
            "job_status": "completed",
            "lifecycle": "terminal",
            "job_started_at": 1_700_000_010u64,
            "job_finished_at": 1_700_000_130u64,
            "job_exit_code": 0,
            "services": []
        })
        .to_string(),
    )
    .expect("state");
    fs::write(
        job_dir.join("metrics/meta.json"),
        r#"{"interval_seconds":10,"collectors":["gpu"]}"#,
    )
    .expect("meta");
    fs::write(
        job_dir.join("metrics/gpu.jsonl"),
        concat!(
            "{\"ts\":1700000020,\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":45.0,\"memory_used_mib\":8000,\"memory_total_mib\":24564,\"power_draw_w\":180.0}\n",
            "{\"ts\":1700000050,\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":92.0,\"memory_used_mib\":16000,\"memory_total_mib\":24564,\"power_draw_w\":310.0}\n",
            "{\"ts\":1700000090,\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":88.0,\"memory_used_mib\":15800,\"memory_total_mib\":24564,\"power_draw_w\":295.0}\n",
            "{\"ts\":1700000120,\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":15.0,\"memory_used_mib\":4000,\"memory_total_mib\":24564,\"power_draw_w\":110.0}\n"
        ),
    )
    .expect("gpu.jsonl");
    fs::write(
        job_dir.join("metrics/coverage.jsonl"),
        concat!(
            "{\"ts\":1700000020,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1700000050,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1700000090,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n",
            "{\"ts\":1700000120,\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}\n"
        ),
    )
    .expect("coverage.jsonl");

    let bundle_dir = root.join("cast-bundle");
    let export = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--job-id",
            "9301",
            "--out",
            bundle_dir.to_str().expect("bundle"),
        ],
    );
    assert_success(&export);

    let cast_a = root.join("out/run-a.cast");
    let cast_b = root.join("out/run-b.cast");
    let run_a = run_cli(
        root,
        &[
            "--offline",
            "watch",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--export-cast",
            cast_a.to_str().expect("cast a"),
            "--cast-speed",
            "20",
            "--cast-cols",
            "100",
            "--cast-rows",
            "28",
        ],
    );
    assert_success(&run_a);
    let summary_out = stdout_text(&run_a);
    assert!(
        summary_out.contains("Wrote asciinema v2 cast to") && summary_out.contains("100x28"),
        "{summary_out}"
    );

    let run_b = run_cli(
        root,
        &[
            "--offline",
            "watch",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--export-cast",
            cast_b.to_str().expect("cast b"),
            "--cast-speed",
            "20",
            "--cast-cols",
            "100",
            "--cast-rows",
            "28",
        ],
    );
    assert_success(&run_b);

    let bytes_a = fs::read(&cast_a).expect("read cast a");
    let bytes_b = fs::read(&cast_b).expect("read cast b");
    assert_eq!(
        bytes_a, bytes_b,
        "exported .cast must be byte-deterministic"
    );

    let text = String::from_utf8(bytes_a).expect("utf-8 cast");
    let mut lines = text.lines();
    let header: Value =
        serde_json::from_str(lines.next().expect("header line")).expect("header json");
    assert_eq!(header["version"], 2);
    assert_eq!(header["width"], 100);
    assert_eq!(header["height"], 28);

    let mut prev_t = -1.0_f64;
    let mut event_count = 0usize;
    for line in lines {
        let ev: Value = serde_json::from_str(line).expect("event json");
        let arr = ev.as_array().expect("event tuple");
        assert_eq!(arr.len(), 3);
        let t = arr[0].as_f64().expect("timestamp");
        assert!(t >= prev_t, "timestamps must be monotonic: {t} < {prev_t}");
        prev_t = t;
        assert_eq!(arr[1].as_str(), Some("o"));
        event_count += 1;
    }
    assert!(event_count >= 4, "expected replay + final frames");

    let bad_speed = run_cli(
        root,
        &[
            "watch",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--export-cast",
            cast_a.to_str().expect("cast"),
            "--cast-speed",
            "0",
        ],
    );
    assert_eq!(bad_speed.status.code(), Some(2));

    let tiny_speed = run_cli(
        root,
        &[
            "watch",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--export-cast",
            cast_a.to_str().expect("cast"),
            "--cast-speed",
            "1e-308",
        ],
    );
    assert_eq!(tiny_speed.status.code(), Some(2));

    let huge_speed = run_cli(
        root,
        &[
            "watch",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--export-cast",
            cast_a.to_str().expect("cast"),
            "--cast-speed",
            "1001",
        ],
    );
    assert_eq!(huge_speed.status.code(), Some(2));

    let bad_cols = run_cli(
        root,
        &[
            "watch",
            "--archive-root",
            bundle_dir.to_str().expect("bundle"),
            "--export-cast",
            cast_a.to_str().expect("cast"),
            "--cast-cols",
            "10",
        ],
    );
    assert_eq!(bad_cols.status.code(), Some(2));
}

#[test]
fn offline_diff_renders_local_html_and_svg_reports_without_slurm() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let compose = write_prepare_compose(root, cache_root.path());
    write_record(&compose, root, "9401", 1_700_000_000);
    write_record(&compose, root, "9402", 1_700_001_000);

    for (jid, t0, util) in [
        ("9401", 1_700_000_010u64, 70.0),
        ("9402", 1_700_001_010u64, 88.0),
    ] {
        let jdir = root.join(format!(".hpc-compose/{jid}"));
        fs::create_dir_all(jdir.join("metrics")).expect("metrics");
        fs::write(
            jdir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": t0,
                "job_finished_at": t0 + 60,
                "job_exit_code": 0,
                "services": []
            })
            .to_string(),
        )
        .expect("state");
        fs::write(
            jdir.join("metrics/meta.json"),
            r#"{"interval_seconds":10,"collectors":["gpu"]}"#,
        )
        .expect("meta");
        fs::write(
            jdir.join("metrics/gpu.jsonl"),
            format!(
                "{{\"ts\":{},\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":{util},\"memory_used_mib\":8000,\"memory_total_mib\":24564,\"power_draw_w\":200.0}}\n{{\"ts\":{},\"node\":\"n0\",\"index\":\"0\",\"utilization_gpu\":{util},\"memory_used_mib\":8000,\"memory_total_mib\":24564,\"power_draw_w\":200.0}}\n",
                t0 + 10,
                t0 + 50
            ),
        )
        .expect("gpu.jsonl");
    }

    let html_out = root.join("diff-offline.html");
    let svg_out = root.join("diff-offline.svg");
    let out = run_cli(
        root,
        &[
            "--offline",
            "diff",
            "-f",
            compose.to_str().expect("compose"),
            "--jobs",
            "9401,9402",
            "--html",
            html_out.to_str().expect("html"),
            "--svg",
            svg_out.to_str().expect("svg"),
        ],
    );
    assert!(
        out.status.success(),
        "expected --offline diff --html/--svg to succeed locally: stdout={} stderr={}",
        stdout_text(&out),
        stderr_text(&out)
    );
    assert!(
        html_out.is_file()
            && fs::read_to_string(&html_out)
                .unwrap()
                .contains("<!DOCTYPE html>")
    );
    assert!(svg_out.is_file() && fs::read_to_string(&svg_out).unwrap().contains("<svg"));
}

struct SignedRunFixture {
    tmpdir: tempfile::TempDir,
    author_priv: PathBuf,
    author_pub: PathBuf,
    other_pub: PathBuf,
    allowed_signers: PathBuf,
    compose: PathBuf,
}

impl SignedRunFixture {
    fn build() -> Self {
        use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

        let tmp = tempfile::tempdir().expect("tmpdir");
        let root = tmp.path();

        let kp = Ed25519Keypair::from_seed(&[11u8; 32]);
        let author_key = PrivateKey::new(kp.into(), "author@hpc.example").expect("author key");
        let author_priv = root.join("author_ed25519");
        let author_pub = root.join("author_ed25519.pub");
        fs::write(
            &author_priv,
            author_key.to_openssh(LineEnding::LF).expect("priv"),
        )
        .expect("write priv");
        let author_pub_text = author_key.public_key().to_openssh().expect("pub");
        fs::write(&author_pub, format!("{author_pub_text}\n")).expect("write pub");

        let other_kp = Ed25519Keypair::from_seed(&[22u8; 32]);
        let other_key = PrivateKey::new(other_kp.into(), "other@hpc.example").expect("other key");
        let other_pub = root.join("other_ed25519.pub");
        fs::write(
            &other_pub,
            format!(
                "{}\n",
                other_key.public_key().to_openssh().expect("other pub")
            ),
        )
        .expect("write other pub");

        let allowed_signers = root.join("allowed_signers");
        fs::write(
            &allowed_signers,
            format!(
                "author@hpc.example namespaces=\"hpc-compose:bundle:v1,hpc-compose:tarball:v1,hpc-compose:artifact:v1,hpc-compose:container:v1\" {author_pub_text}\n"
            ),
        )
        .expect("write allowed_signers");

        let cache_dir = root.join("cache");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                r#"name: sign-demo
slurm:
  cache_dir: {}
  artifacts:
    export_dir: ./exports
    paths:
      - results/out.txt
services:
  app:
    image: alpine:3.20
    command: ["sh", "-c", "echo ok"]
"#,
                cache_dir.display()
            ),
        )
        .expect("compose");

        let slurm = FakeSlurmCluster::builder(root)
            .sbatch_accept("9501")
            .build();
        let enroot = write_fake_enroot(root);
        let up = run_cli(
            root,
            &[
                "up",
                "-f",
                compose.to_str().unwrap(),
                "--detach",
                "--no-preflight",
                "--enroot-bin",
                enroot.to_str().unwrap(),
                "--sbatch-bin",
                slurm.sbatch_bin().to_str().unwrap(),
            ],
        );
        assert_success(&up);

        let jdir = root.join(".hpc-compose/9501");
        fs::create_dir_all(jdir.join("metrics")).expect("metrics");
        fs::create_dir_all(jdir.join("artifacts/files/results")).expect("artifacts");
        fs::write(
            jdir.join("artifacts/files/results/out.txt"),
            "experiment=42\n",
        )
        .expect("out.txt");
        fs::write(
            jdir.join("artifacts/manifest.json"),
            serde_json::json!({
                "schema_version": 2,
                "job_id": "9501",
                "collect_policy": "always",
                "collected_at": "2026-12-16T00:00:00Z",
                "job_outcome": "completed",
                "declared_source_patterns": ["results/out.txt"],
                "matched_source_paths": ["results/out.txt"],
                "copied_relative_paths": ["results/out.txt"],
                "warnings": [],
                "bundles": {
                    "default": {
                        "declared_source_patterns": ["results/out.txt"],
                        "matched_source_paths": ["results/out.txt"],
                        "copied_relative_paths": ["results/out.txt"],
                        "warnings": []
                    }
                },
                "file_digests": {}
            })
            .to_string(),
        )
        .expect("manifest");
        fs::write(
            jdir.join("state.json"),
            serde_json::json!({
                "job_status": "completed",
                "lifecycle": "terminal",
                "job_started_at": 1_765_000_000u64,
                "job_finished_at": 1_765_000_060u64,
                "job_exit_code": 0,
                "services": []
            })
            .to_string(),
        )
        .expect("state");

        Self {
            tmpdir: tmp,
            author_priv,
            author_pub,
            other_pub,
            allowed_signers,
            compose,
        }
    }

    fn root(&self) -> &Path {
        self.tmpdir.path()
    }

    fn export_signed_bundle(&self, name: &str, tarball: bool) -> (PathBuf, std::process::Output) {
        let signed_dir = self.root().join(name);
        let mut args = vec![
            "jobs",
            "export",
            "-f",
            self.compose.to_str().unwrap(),
            "--job-id",
            "9501",
            "--out",
            signed_dir.to_str().unwrap(),
            "--sign",
            "--sign-key",
            self.author_priv.to_str().unwrap(),
        ];
        if tarball {
            args.push("--tarball");
        }
        let output = run_cli(self.root(), &args);
        assert_success(&output);
        (signed_dir, output)
    }
}

#[test]
fn jobs_export_unsigned_and_signed_bundles_verify_with_key_signers_and_ssh_keygen() {
    let fixture = SignedRunFixture::build();
    let root = fixture.root();

    let unsigned_dir = root.join("bundle-unsigned");
    let exp_unsigned = run_cli(
        root,
        &[
            "jobs",
            "export",
            "-f",
            fixture.compose.to_str().unwrap(),
            "--job-id",
            "9501",
            "--out",
            unsigned_dir.to_str().unwrap(),
        ],
    );
    assert_success(&exp_unsigned);
    let ver_unsigned = run_cli(
        root,
        &["jobs", "export", "--verify", unsigned_dir.to_str().unwrap()],
    );
    assert_success(&ver_unsigned);
    assert!(
        !stdout_text(&ver_unsigned).contains("PRESENT BUT UNVERIFIED"),
        "unsigned bundle without policy must not nag: {}",
        stdout_text(&ver_unsigned)
    );

    let ver_unsigned_strict = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            unsigned_dir.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
        ],
    );
    assert_failure(&ver_unsigned_strict);

    let (signed_dir, exp_signed) = fixture.export_signed_bundle("bundle-signed", true);
    let exp_stdout = stdout_text(&exp_signed);
    assert!(
        exp_stdout.contains("--verify") && exp_stdout.contains("--verify-key"),
        "export --sign should print copy-paste verify command: {exp_stdout}"
    );
    let tarball = root.join("bundle-signed.tar.gz");
    assert!(tarball.is_file(), "tarball must exist");
    assert!(
        root.join("bundle-signed.tar.gz.sha256.sshsig").is_file(),
        "tarball sidecar sig must exist"
    );

    let ver_no_policy = run_cli(
        root,
        &["jobs", "export", "--verify", signed_dir.to_str().unwrap()],
    );
    assert_success(&ver_no_policy);
    assert!(
        stdout_text(&ver_no_policy).contains("PRESENT BUT UNVERIFIED"),
        "signed bundle without policy must report PRESENT BUT UNVERIFIED: {}",
        stdout_text(&ver_no_policy)
    );

    let ver_key_ok = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
            "--format",
            "json",
        ],
    );
    assert_success(&ver_key_ok);
    let ver_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&ver_key_ok)).expect("verify json");
    assert_eq!(ver_json["verify"]["trust"]["signature_status"], "verified");

    let ver_signers_ok = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--allowed-signers",
            fixture.allowed_signers.to_str().unwrap(),
        ],
    );
    assert_success(&ver_signers_ok);

    let ver_tarball_ok = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            tarball.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
        ],
    );
    assert_success(&ver_tarball_ok);

    let ver_wrong_key = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--verify-key",
            fixture.other_pub.to_str().unwrap(),
        ],
    );
    assert_failure(&ver_wrong_key);

    let sig_file = fs::read_dir(signed_dir.join("SIGNATURES"))
        .expect("SIGNATURES dir")
        .map(|e| e.unwrap().path())
        .next()
        .expect("author sig");
    if let Ok(help) = std::process::Command::new("ssh-keygen").arg("-Y").output() {
        let help_txt = format!(
            "{}{}",
            String::from_utf8_lossy(&help.stdout),
            String::from_utf8_lossy(&help.stderr)
        );
        if help_txt.contains("verify") {
            let sums_file = fs::File::open(signed_dir.join("SHA256SUMS")).expect("SHA256SUMS");
            let interop = std::process::Command::new("ssh-keygen")
                .args([
                    "-Y",
                    "verify",
                    "-f",
                    fixture.allowed_signers.to_str().unwrap(),
                    "-I",
                    "author@hpc.example",
                    "-n",
                    "hpc-compose:bundle:v1",
                    "-s",
                    sig_file.to_str().unwrap(),
                ])
                .stdin(sums_file)
                .output()
                .expect("run ssh-keygen -Y verify");
            assert!(
                interop.status.success(),
                "ssh-keygen -Y verify must accept pure-Rust SSHSIG: {}",
                String::from_utf8_lossy(&interop.stderr)
            );
        }
    }
}

#[test]
fn jobs_export_verify_rejects_unlisted_files_symlinks_oversized_sigs_and_tampering() {
    let fixture = SignedRunFixture::build();
    let root = fixture.root();
    let (signed_dir, _) = fixture.export_signed_bundle("bundle-adversarial", false);
    let sig_file = fs::read_dir(signed_dir.join("SIGNATURES"))
        .expect("SIGNATURES dir")
        .map(|e| e.unwrap().path())
        .next()
        .expect("author sig");

    let extra_file = signed_dir.join("injected.txt");
    fs::write(&extra_file, "rogue").expect("write extra");
    let extra_err = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
        ],
    );
    assert_failure(&extra_err);
    fs::remove_file(&extra_file).expect("rm extra");

    #[cfg(unix)]
    {
        let link = signed_dir.join("SIGNATURES/02-trap.sshsig");
        std::os::unix::fs::symlink(&sig_file, &link).expect("symlink");
        let sym_err = run_cli(
            root,
            &[
                "jobs",
                "export",
                "--verify",
                signed_dir.to_str().unwrap(),
                "--verify-key",
                fixture.author_pub.to_str().unwrap(),
            ],
        );
        assert_failure(&sym_err);
        fs::remove_file(&link).expect("rm symlink");
    }

    let huge = signed_dir.join("SIGNATURES/03-huge.sshsig");
    fs::write(&huge, vec![b'X'; 65 * 1024]).expect("write huge");
    let huge_err = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
        ],
    );
    assert_failure(&huge_err);
    fs::remove_file(&huge).expect("rm huge");

    let receipt_path = signed_dir.join("bundle-receipt.json");
    let orig_receipt = fs::read(&receipt_path).expect("read receipt");
    fs::write(&receipt_path, b"{\"tampered\":true}\n").expect("tamper receipt");
    let tamper_err = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
        ],
    );
    assert_failure(&tamper_err);
    fs::write(&receipt_path, orig_receipt).expect("restore receipt");
}

#[test]
fn artifacts_sign_and_verify_reject_cross_namespace_signature_replay_into_bundles() {
    let fixture = SignedRunFixture::build();
    let root = fixture.root();
    let (signed_dir, _) = fixture.export_signed_bundle("bundle-replay-check", false);
    let sig_file = fs::read_dir(signed_dir.join("SIGNATURES"))
        .expect("SIGNATURES dir")
        .map(|e| e.unwrap().path())
        .next()
        .expect("author sig");

    let art_sign = run_cli(
        root,
        &[
            "artifacts",
            "-f",
            fixture.compose.to_str().unwrap(),
            "--job-id",
            "9501",
            "--sign",
            "--sign-key",
            fixture.author_priv.to_str().unwrap(),
        ],
    );
    assert_success(&art_sign);
    let art_ver = run_cli(
        root,
        &[
            "artifacts",
            "--verify",
            root.join("exports").to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
            "--format",
            "json",
        ],
    );
    assert_success(&art_ver);
    let art_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&art_ver)).expect("artifacts verify json");
    assert_eq!(art_json["verified"], true);

    let art_sig_dir = root.join("exports/_hpc-compose/bundles/default.sigs");
    let art_sig = fs::read_dir(&art_sig_dir)
        .expect("artifact sigs")
        .map(|e| e.unwrap().path())
        .next()
        .expect("artifact sig file");
    fs::copy(&art_sig, &sig_file).expect("replay artifact sig into bundle");
    let replay_err = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            signed_dir.to_str().unwrap(),
            "--verify-key",
            fixture.author_pub.to_str().unwrap(),
        ],
    );
    assert_failure(&replay_err);
}

#[test]
fn cache_sign_writes_container_namespace_signature_and_rejects_missing_key() {
    let fixture = SignedRunFixture::build();
    let root = fixture.root();
    let img = root.join("model-base.sqsh");
    fs::write(&img, b"container-bytes").expect("write img");

    let cache_sign = run_cli(
        root,
        &[
            "cache",
            "sign",
            img.to_str().unwrap(),
            "--sign-key",
            fixture.author_priv.to_str().unwrap(),
            "--format",
            "json",
        ],
    );
    assert_success(&cache_sign);
    let cs_json: serde_json::Value =
        serde_json::from_str(&stdout_text(&cache_sign)).expect("cache sign json");
    assert_eq!(cs_json["namespace"], "hpc-compose:container:v1");
    assert!(root.join("model-base.sqsh.sshsig").is_file());

    let missing_key = run_cli(
        root,
        &[
            "cache",
            "sign",
            img.to_str().unwrap(),
            "--sign-key",
            root.join("no-such-key").to_str().unwrap(),
        ],
    );
    assert_failure(&missing_key);
}

#[test]
fn jobs_list_skips_portable_archives_with_single_notice_and_reads_them_with_archive_root() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, cache_root.path());
    write_record(&compose, &project, "1001", 100);

    // Build a portable exported archive with relative paths + bundle-receipt.json.
    let archive = tmpdir.path().join("bundle-out");
    let archive_jobs = archive.join(".hpc-compose/jobs");
    let archive_runtime = archive.join(".hpc-compose/9001");
    fs::create_dir_all(&archive_jobs).expect("archive jobs");
    fs::create_dir_all(&archive_runtime).expect("archive runtime");
    fs::write(archive.join("bundle-receipt.json"), "{}\n").expect("receipt");
    let plan = runtime_plan(&compose);
    let mut portable = build_submission_record(
        &compose,
        &project,
        &project.join("9001.sbatch"),
        &plan,
        "9001",
    )
    .expect("portable");
    portable.submitted_at = 200;
    portable.compose_file = std::path::PathBuf::from("compose.yaml");
    portable.submit_dir = std::path::PathBuf::from(".");
    portable.script_path = std::path::PathBuf::from("hpc-compose.sbatch");
    portable.batch_log = std::path::PathBuf::from(".hpc-compose/logs/hpc-compose-9001.out");
    portable.config_snapshot_yaml =
        Some("name: archived-demo\nslurm:\n  job_name: archive-job\n".into());
    fs::write(
        archive_jobs.join("9001.json"),
        serde_json::to_string_pretty(&portable).expect("serialize"),
    )
    .expect("write portable");
    fs::write(
        archive_runtime.join("state.json"),
        r#"{"job_status":"COMPLETED","job_started_at":1000,"job_finished_at":1180}"#,
    )
    .expect("state");

    // Workspace `jobs list` skips the portable archive cleanly with a single notice and ZERO corrupt warnings.
    let workspace = run_cli(tmpdir.path(), &["jobs", "list"]);
    assert_success(&workspace);
    let ws_stdout = stdout_text(&workspace);
    let ws_stderr = stderr_text(&workspace);
    assert!(ws_stdout.contains("1001"), "{ws_stdout}");
    assert!(!ws_stdout.contains("9001"), "{ws_stdout}");
    assert!(
        !ws_stderr.contains("ignoring corrupt job record"),
        "portable archive must never warn corrupt:\n{ws_stderr}"
    );
    assert!(
        ws_stderr.contains(
            "skipped 1 record(s) in 1 exported archive(s); use --archive-root DIR to inspect"
        ),
        "expected concise archive skip notice:\n{ws_stderr}"
    );

    // Explicit `--archive-root` inspects the portable archive cleanly (text + JSON).
    let archive_text = run_cli(
        tmpdir.path(),
        &[
            "jobs",
            "list",
            "--archive-root",
            archive.to_str().expect("archive"),
        ],
    );
    assert_success(&archive_text);
    let arch_stdout = stdout_text(&archive_text);
    assert!(arch_stdout.contains("9001"), "{arch_stdout}");
    assert!(arch_stdout.contains("archive-job"), "{arch_stdout}");
    assert!(arch_stdout.contains("COMPLETED"), "{arch_stdout}");
    assert!(arch_stdout.contains("3m"), "{arch_stdout}");

    let archive_json = run_cli(
        tmpdir.path(),
        &[
            "jobs",
            "list",
            "--archive-root",
            archive.to_str().expect("archive"),
            "--format",
            "json",
        ],
    );
    assert_success(&archive_json);
    let payload: Value = serde_json::from_str(&stdout_text(&archive_json)).expect("archive json");
    let jobs = payload["jobs"].as_array().expect("jobs");
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0]["job_id"], Value::from("9001"));
    assert_eq!(jobs[0]["display_name"], Value::from("archive-job"));
    assert_eq!(jobs[0]["scheduler_state"], Value::from("COMPLETED"));
    assert_eq!(jobs[0]["wall_elapsed_seconds"], Value::from(180));
}

#[test]
fn jobs_list_defaults_to_limit_20_in_text_and_supports_all_and_explicit_limit() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    let cache_root = safe_cache_dir();
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = write_prepare_compose(&project, cache_root.path());

    for index in 0..25u64 {
        write_record(
            &compose,
            &project,
            &format!("job-{index:02}"),
            1_000 + index,
        );
    }

    // Default text output shows 20 newest jobs and a truncation footer.
    let default_text = run_cli(tmpdir.path(), &["jobs", "list"]);
    assert_success(&default_text);
    let stdout = stdout_text(&default_text);
    assert!(stdout.contains("job-24"), "{stdout}");
    assert!(stdout.contains("job-05"), "{stdout}");
    assert!(!stdout.contains("job-04"), "{stdout}");
    assert!(
        stdout.contains(
            "Showing 20 of 25 tracked jobs (newest first). Pass --all or --limit N to view more."
        ),
        "{stdout}"
    );

    // Explicit `--limit 5` shows 5 newest jobs.
    let limited = run_cli(tmpdir.path(), &["jobs", "list", "--limit", "5"]);
    assert_success(&limited);
    let limited_stdout = stdout_text(&limited);
    assert!(limited_stdout.contains("job-24"), "{limited_stdout}");
    assert!(limited_stdout.contains("job-20"), "{limited_stdout}");
    assert!(!limited_stdout.contains("job-19"), "{limited_stdout}");
    assert!(
        limited_stdout.contains(
            "Showing 5 of 25 tracked jobs (newest first). Pass --all or --limit N to view more."
        ),
        "{limited_stdout}"
    );

    // `--all` shows all 25 jobs with no truncation footer.
    let all = run_cli(tmpdir.path(), &["jobs", "list", "--all"]);
    assert_success(&all);
    let all_stdout = stdout_text(&all);
    assert!(all_stdout.contains("job-24"), "{all_stdout}");
    assert!(all_stdout.contains("job-00"), "{all_stdout}");
    assert!(!all_stdout.contains("Showing "), "{all_stdout}");

    // `--limit 0` is a usage error (exit 2).
    let zero = run_cli(tmpdir.path(), &["jobs", "list", "--limit", "0"]);
    assert_eq!(zero.status.code(), Some(2));

    // `--format json` preserves all 25 by default and honors explicit `--limit 5`.
    let json_default = run_cli(tmpdir.path(), &["jobs", "list", "--format", "json"]);
    assert_success(&json_default);
    let payload: Value = serde_json::from_str(&stdout_text(&json_default)).expect("json");
    assert_eq!(payload["jobs"].as_array().expect("jobs").len(), 25);

    let json_limited = run_cli(
        tmpdir.path(),
        &["jobs", "list", "--limit", "5", "--format", "json"],
    );
    assert_success(&json_limited);
    let payload_lim: Value = serde_json::from_str(&stdout_text(&json_limited)).expect("json");
    let lim_jobs = payload_lim["jobs"].as_array().expect("jobs");
    assert_eq!(lim_jobs.len(), 5);
    assert_eq!(lim_jobs[0]["job_id"], Value::from("job-24"));
    assert_eq!(lim_jobs[4]["job_id"], Value::from("job-20"));
}

#[test]
fn jobs_trends_groups_dissimilar_specs_marks_lower_bounds_and_hides_empty_git_column() {
    let fixture =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let output = run_cli(
        &fixture,
        &[
            "--offline",
            "jobs",
            "trends",
            "--archive-root",
            fixture.to_str().expect("fixture"),
        ],
    );
    assert_success(&output);
    let stdout = stdout_text(&output);
    // Fixture contains two distinct experiments (194 blackout vs 205 phase-eval).
    assert!(stdout.contains("194") && stdout.contains("205"), "{stdout}");
    assert!(
        stdout.contains("1 run):") || stdout.contains("runs):"),
        "expected per-group headings in grouped trends:\n{stdout}"
    );
    assert!(
        stdout.contains("lower bound"),
        "expected lower-bound marker for blackout job 194:\n{stdout}"
    );
    assert!(
        !stdout.contains(" GIT "),
        "empty GIT column must be hidden:\n{stdout}"
    );
    assert!(
        !stdout.contains("ratio"),
        "ratio app metric unit should not print literal 'ratio':\n{stdout}"
    );
}

#[test]
fn stats_receipt_markdown_renders_requested_vs_used_and_margin_for_tracked_archive() {
    let fixture =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let fixture_str = fixture.to_str().expect("fixture");

    let with_receipt = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--job-id",
            "205",
            "--archive-root",
            fixture_str,
            "--receipt",
            "--format",
            "markdown",
        ],
    );
    assert_success(&with_receipt);
    let md = stdout_text(&with_receipt);
    assert!(md.contains("### Run receipt"), "{md}");
    assert!(md.contains("| Metric | Value |"), "{md}");
    assert!(md.contains("#### Requested vs used"), "{md}");
    assert!(
        md.contains("Ended 27m 53s before the 30m limit"),
        "expected time-limit margin sentence in Markdown receipt:\n{md}"
    );

    // Passing `--format markdown` without `--receipt` renders the identical Markdown receipt.
    let without_receipt = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--job-id",
            "205",
            "--archive-root",
            fixture_str,
            "--format",
            "markdown",
        ],
    );
    assert_success(&without_receipt);
    assert_eq!(stdout_text(&without_receipt), md);

    // Combining `--format markdown` with file-writing artifact flags is rejected as a usage error.
    let tmp = tempfile::tempdir().expect("tmpdir");
    let conflict = run_cli(
        &fixture,
        &[
            "--offline",
            "stats",
            "--job-id",
            "205",
            "--archive-root",
            fixture_str,
            "--format",
            "markdown",
            "--html",
            tmp.path().join("report.html").to_str().expect("html"),
        ],
    );
    assert_eq!(conflict.status.code(), Some(2));
}

#[test]
fn jobs_trends_since_totals_and_markdown_render_period_summary_and_gfm_tables() {
    let fixture =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let fixture_str = fixture.to_str().expect("fixture");

    let md_out = run_cli(
        &fixture,
        &[
            "--offline",
            "jobs",
            "trends",
            "--archive-root",
            fixture_str,
            "--since",
            "2020-01-01",
            "--totals",
            "--format",
            "markdown",
        ],
    );
    assert_success(&md_out);
    let md = stdout_text(&md_out);
    assert!(md.contains("# Experiment trends"), "{md}");
    assert!(md.contains("### Period totals (since 2020-01-01)"), "{md}");
    assert!(md.contains("| Metric | Value |"), "{md}");
    assert!(md.contains("| Job | State |"), "{md}");
    assert!(
        md.contains("Includes hpc-compose tracked runs only."),
        "{md}"
    );
    assert!(md.contains("194") && md.contains("205"), "{md}");

    // Future `--since` filters out all tracked runs cleanly and emits zeroed totals in JSON.
    let future_json = run_cli(
        &fixture,
        &[
            "--offline",
            "jobs",
            "trends",
            "--archive-root",
            fixture_str,
            "--since",
            "2099-01-01",
            "--totals",
            "--format",
            "json",
        ],
    );
    assert_success(&future_json);
    let payload: Value = serde_json::from_str(&stdout_text(&future_json)).expect("trends json");
    assert_eq!(payload["runs"].as_array().expect("runs").len(), 0);
    assert_eq!(payload["totals"]["runs"], Value::from(0));
    assert_eq!(
        payload["totals"]["scope_note"],
        Value::from("Includes hpc-compose tracked runs only.")
    );

    // Invalid `--since` exits with usage error code 2.
    let invalid = run_cli(
        &fixture,
        &[
            "--offline",
            "jobs",
            "trends",
            "--archive-root",
            fixture_str,
            "--since",
            "0d",
        ],
    );
    assert_eq!(invalid.status.code(), Some(2));
}

#[test]
fn diff_pairwise_matrix_and_against_spec_render_gfm_markdown_tables() {
    let fixture =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let fixture_str = fixture.to_str().expect("fixture");

    let pairwise = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "194",
            "205",
            "--archive-root",
            fixture_str,
            "--format",
            "markdown",
        ],
    );
    assert_success(&pairwise);
    let pairwise_md = stdout_text(&pairwise);
    assert!(
        pairwise_md.contains("# Comparing jobs 194 -> 205"),
        "{pairwise_md}"
    );
    assert!(
        pairwise_md.contains("| Metric | 194 | 205 | Delta |"),
        "{pairwise_md}"
    );
    assert!(
        pairwise_md.contains("| Field | 194 | 205 |"),
        "{pairwise_md}"
    );

    let matrix = run_cli(
        &fixture,
        &[
            "--offline",
            "diff",
            "--jobs",
            "194,205",
            "--archive-root",
            fixture_str,
            "--format",
            "markdown",
        ],
    );
    assert_success(&matrix);
    let matrix_md = stdout_text(&matrix);
    assert!(
        matrix_md.contains("# Comparing 2 jobs: 194, 205"),
        "{matrix_md}"
    );
    assert!(matrix_md.contains("| Field | 194 | 205 |"), "{matrix_md}");

    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(
        &compose,
        concat!(
            "name: modified-spec\n",
            "slurm:\n",
            "  cache_dir: /shared/cache\n",
            "  time: \"01:00:00\"\n",
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    command: [\"echo\", \"hi\"]\n",
        ),
    )
    .expect("compose");
    let against_spec = run_cli(
        tmp.path(),
        &[
            "--offline",
            "diff",
            "--against-spec",
            "--job-id",
            "205",
            "--archive-root",
            fixture_str,
            "-f",
            compose.to_str().expect("compose"),
            "--format",
            "markdown",
        ],
    );
    assert_success(&against_spec);
    let spec_md = stdout_text(&against_spec);
    assert!(spec_md.contains("# Spec diff against job 205"), "{spec_md}");
    assert!(
        spec_md.contains("| Field | Job 205 | Current spec |"),
        "{spec_md}"
    );
}

#[test]
fn cancel_and_down_graceful_cover_queued_already_stopped_and_timeout() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path();
    let cache_root = safe_cache_dir();
    let cache_dir = cache_root.path().to_path_buf();
    let compose = write_prepare_compose(root, &cache_dir);

    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    let scancel_log = root.join("scancel.log");
    let squeue = write_fake_squeue(&bin_dir, &squeue_state);
    let sacct = write_fake_sacct(&bin_dir, &sacct_state);
    let scancel = write_fake_scancel(&bin_dir, &scancel_log, true);
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults.cache]\ndir = \"{}\"\n[defaults.binaries]\nsqueue = \"{}\"\nsacct = \"{}\"\nscancel = \"{}\"\n",
            cache_dir.display(),
            squeue.display(),
            sacct.display(),
            scancel.display(),
        ),
    )
    .expect("settings");

    // 1. Queued job (PENDING) refuses `cancel --graceful`.
    write_record(&compose, root, "84101", 100);
    fs::write(&squeue_state, "STATE=PENDING\nREASON=Resources\n").expect("pending");
    fs::write(&sacct_state, "PENDING\n").expect("sacct pending");
    let queued = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "cancel",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "84101",
            "--graceful",
            "--yes",
        ],
    );
    assert_failure(&queued);
    let queued_err = stderr_text(&queued);
    assert!(
        queued_err.contains("is still queued (PENDING)")
            && queued_err.contains("without --graceful"),
        "{queued_err}"
    );

    // 2. Already-stopped job (terminal state.json) succeeds with "already finished; nothing to cancel".
    write_record(&compose, root, "84102", 200);
    let jdir_done = root.join(".hpc-compose/84102");
    fs::create_dir_all(jdir_done.join("control")).expect("jdir done");
    fs::write(
        jdir_done.join("state.json"),
        r#"{"job_status":"COMPLETED"}"#,
    )
    .expect("state");
    fs::write(jdir_done.join("control/stopped"), "exit_code=0\n").expect("stopped marker");
    fs::write(&squeue_state, "NONE\n").expect("squeue none");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct completed");
    let already_done = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "cancel",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "84102",
            "--graceful",
            "--yes",
        ],
    );
    assert_success(&already_done);
    assert!(
        stdout_text(&already_done).contains("job 84102 already finished; nothing to cancel"),
        "{}",
        stdout_text(&already_done)
    );

    // 3. Running job with no supervisor response hits graceful timeout:
    //    - `cancel --graceful --timeout 1s` succeeds and notes it is still shutting down.
    //    - `down --graceful --timeout 1s` bails and preserves metadata.
    write_record(&compose, root, "84103", 300);
    write_record(&compose, root, "84104", 301);
    fs::write(&squeue_state, "RUNNING\n").expect("running");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct running");
    let settings_str = settings.to_str().expect("settings");
    let compose_str = compose.to_str().expect("compose");
    let (cancel_timeout, down_timeout) = std::thread::scope(|scope| {
        let cancel_handle = scope.spawn(|| {
            run_cli(
                root,
                &[
                    "--settings-file",
                    settings_str,
                    "cancel",
                    "-f",
                    compose_str,
                    "--job-id",
                    "84103",
                    "--graceful",
                    "--timeout",
                    "1s",
                    "--yes",
                ],
            )
        });
        let down_handle = scope.spawn(|| {
            run_cli(
                root,
                &[
                    "--settings-file",
                    settings_str,
                    "down",
                    "-f",
                    compose_str,
                    "--job-id",
                    "84104",
                    "--graceful",
                    "--timeout",
                    "1s",
                    "--yes",
                ],
            )
        });
        (
            cancel_handle.join().expect("cancel timeout thread"),
            down_handle.join().expect("down timeout thread"),
        )
    });
    assert_success(&cancel_timeout);
    assert!(
        stdout_text(&cancel_timeout).contains("graceful stop requested for job 84103")
            && stdout_text(&cancel_timeout).contains("still shutting down"),
        "{}",
        stdout_text(&cancel_timeout)
    );
    assert_failure(&down_timeout);
    assert!(
        stderr_text(&down_timeout).contains("did not finish teardown within 1s"),
        "{}",
        stderr_text(&down_timeout)
    );
    assert!(
        jobs_dir_for(&compose).join("84104.json").is_file(),
        "down graceful timeout must preserve tracked metadata"
    );
}

#[test]
fn down_auto_exports_artifacts_and_respects_no_export() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    let export_dir = root.join("exported-artifacts");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_img = root.join("app.sqsh");
    fs::write(&local_img, b"sqsh").expect("img");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
version: "2"
name: down-artifacts
slurm:
  cache_dir: {cache}
  artifacts:
    collect: always
    export_dir: {export}
    paths:
      - results/out.txt
services:
  app:
    image: {img}
    command: ["echo", "ok"]
"#,
            cache = cache_dir.display(),
            export = export_dir.display(),
            img = local_img.display(),
        ),
    );

    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    let scancel_log = root.join("scancel.log");
    fs::write(&squeue_state, "NONE\n").expect("squeue none");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct completed");
    let squeue = write_fake_squeue(&bin_dir, &squeue_state);
    let sacct = write_fake_sacct(&bin_dir, &sacct_state);
    let scancel = write_fake_scancel(&bin_dir, &scancel_log, true);
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults.cache]\ndir = \"{}\"\n[defaults.binaries]\nsqueue = \"{}\"\nsacct = \"{}\"\nscancel = \"{}\"\n",
            cache_dir.display(),
            squeue.display(),
            sacct.display(),
            scancel.display(),
        ),
    )
    .expect("settings");

    let seed_job_with_artifact = |job_id: &str, payload: &str| {
        write_record(&compose, root, job_id, 1_700_000_000);
        let jdir = root.join(".hpc-compose").join(job_id);
        fs::create_dir_all(jdir.join("artifacts/payload/results")).expect("artifacts dir");
        fs::write(jdir.join("artifacts/payload/results/out.txt"), payload).expect("write payload");
        fs::write(
            jdir.join("artifacts/manifest.json"),
            serde_json::json!({
                "schema_version": 2,
                "job_id": job_id,
                "collect_policy": "always",
                "collected_at": "2026-12-16T00:00:00Z",
                "job_outcome": "completed",
                "declared_source_patterns": ["results/out.txt"],
                "matched_source_paths": ["results/out.txt"],
                "copied_relative_paths": ["results/out.txt"],
                "warnings": [],
                "bundles": {
                    "default": {
                        "declared_source_patterns": ["results/out.txt"],
                        "matched_source_paths": ["results/out.txt"],
                        "copied_relative_paths": ["results/out.txt"],
                        "warnings": []
                    }
                },
                "file_digests": {}
            })
            .to_string(),
        )
        .expect("write manifest");
    };

    // 1. `down --no-export` skips auto-export and removes tracking metadata.
    seed_job_with_artifact("84201", "skip-me\n");
    let no_export = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "down",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "84201",
            "--no-export",
            "--yes",
        ],
    );
    assert_success(&no_export);
    assert!(
        !export_dir.join("results/out.txt").exists(),
        "--no-export must not create exported artifact dir"
    );
    assert!(!jobs_dir_for(&compose).join("84201.json").exists());

    // 2. `down` without `--no-export` auto-exports collected artifacts before reaping.
    seed_job_with_artifact("84202", "rescued-payload\n");
    let auto_export = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "down",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "84202",
            "--yes",
        ],
    );
    assert_success(&auto_export);
    assert!(
        stderr_text(&auto_export).contains("exported tracked artifacts to"),
        "{}",
        stderr_text(&auto_export)
    );
    let rescued = export_dir.join("results/out.txt");
    assert_eq!(
        fs::read_to_string(&rescued).expect("read rescued artifact"),
        "rescued-payload\n"
    );
    assert!(!jobs_dir_for(&compose).join("84202.json").exists());
}

#[test]
fn jobs_export_redacts_secrets_signs_and_verifies_bundle() {
    use ssh_key::{LineEnding, PrivateKey, private::Ed25519Keypair};

    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_img = root.join("app.sqsh");
    fs::write(&local_img, b"sqsh").expect("img");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
version: "2"
name: export-redact
slurm:
  cache_dir: {cache}
services:
  app:
    image: {img}
    command: ["echo", "ok"]
    environment:
      API_TOKEN: "${{API_TOKEN}}"
"#,
            cache = cache_dir.display(),
            img = local_img.display(),
        ),
    );
    let secret_val = "ghp_superSecretTokenValue1234567890";
    fs::write(root.join(".env"), format!("API_TOKEN={secret_val}\n")).expect(".env");

    // Seed tracked job + service log containing the secret value.
    write_record(&compose, root, "84301", 1_700_000_500);
    let jdir = root.join(".hpc-compose/84301");
    fs::create_dir_all(jdir.join("logs")).expect("logs dir");
    fs::write(
        jdir.join("logs/app.log"),
        format!("connecting with token={secret_val}\ncompleted cleanly\n"),
    )
    .expect("app.log");
    fs::write(jdir.join("state.json"), r#"{"job_status":"COMPLETED"}"#).expect("state");

    // Generate an ephemeral Ed25519 signing keypair.
    let kp = Ed25519Keypair::from_seed(&[42u8; 32]);
    let priv_key = PrivateKey::new(kp.into(), "tester@hpc.example").expect("priv key");
    let priv_path = root.join("sign_ed25519");
    let pub_path = root.join("sign_ed25519.pub");
    fs::write(
        &priv_path,
        priv_key.to_openssh(LineEnding::LF).expect("pem"),
    )
    .expect("write priv");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&priv_path, fs::Permissions::from_mode(0o600)).expect("chmod 600");
    }
    let pub_text = priv_key.public_key().to_openssh().expect("pub");
    fs::write(&pub_path, format!("{pub_text}\n")).expect("write pub");

    let bundle_dir = root.join("bundle");
    let exported = run_cli(
        root,
        &[
            "jobs",
            "export",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "84301",
            "--include-logs",
            "--sign",
            "--sign-key",
            priv_path.to_str().expect("priv"),
            "--out",
            bundle_dir.to_str().expect("out"),
        ],
    );
    assert_success(&exported);
    let exp_out = stdout_text(&exported);
    assert!(
        exp_out.contains("Exported publish-safe bundle"),
        "{exp_out}"
    );
    assert!(exp_out.contains("signature:"), "{exp_out}");

    // Verify secret was redacted from exported log and recorded in redaction-report.json.
    let exported_log = fs::read_to_string(bundle_dir.join(".hpc-compose/84301/logs/app.log"))
        .expect("exported log");
    assert!(!exported_log.contains(secret_val), "{exported_log}");
    assert!(exported_log.contains("completed cleanly"), "{exported_log}");
    let redaction_raw =
        fs::read_to_string(bundle_dir.join("redaction-report.json")).expect("redaction report");
    assert!(!redaction_raw.contains(secret_val));

    // Verify signed bundle in text and JSON modes.
    let verified_text = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle"),
            "--verify-key",
            pub_path.to_str().expect("pub"),
        ],
    );
    assert_success(&verified_text);

    let verified_json = run_cli(
        root,
        &[
            "jobs",
            "export",
            "--verify",
            bundle_dir.to_str().expect("bundle"),
            "--verify-key",
            pub_path.to_str().expect("pub"),
            "--format",
            "json",
        ],
    );
    assert_success(&verified_json);
    let v_payload: Value = serde_json::from_str(&stdout_text(&verified_json)).expect("verify json");
    assert_eq!(v_payload["mode"], "verify");
    assert!(v_payload["verify"].is_object(), "{v_payload}");
}

#[test]
fn jobs_trends_handles_empty_and_multi_run_text_and_json() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let compose = write_prepare_compose(root, &cache_dir);

    // 1. Empty trends (no tracked jobs) in text & JSON.
    let empty_text = run_cli(
        root,
        &["jobs", "trends", "-f", compose.to_str().expect("compose")],
    );
    assert_success(&empty_text);
    let empty_json = run_cli(
        root,
        &[
            "jobs",
            "trends",
            "-f",
            compose.to_str().expect("compose"),
            "--format",
            "json",
        ],
    );
    assert_success(&empty_json);
    let empty_val: Value = serde_json::from_str(&stdout_text(&empty_json)).expect("empty json");
    assert_eq!(empty_val["runs"].as_array().map(Vec::len), Some(0));

    // 2. Multi-run trends with app_metrics.jsonl in text & JSON.
    for (job_id, ts, loss) in [
        ("84401", 1_700_001_000, 1.25),
        ("84402", 1_700_002_000, 0.75),
    ] {
        write_record(&compose, root, job_id, ts);
        let jdir = root.join(".hpc-compose").join(job_id);
        fs::create_dir_all(&jdir).expect("jdir");
        fs::write(
            jdir.join("state.json"),
            serde_json::json!({
                "job_id": job_id,
                "job_status": "COMPLETED",
                "started_at": ts,
                "finished_at": ts + 120,
            })
            .to_string(),
        )
        .expect("state");
        fs::write(
            jdir.join("app_metrics.jsonl"),
            format!("{{\"ts\":{ts},\"name\":\"loss\",\"value\":{loss}}}\n"),
        )
        .expect("app metrics");
    }

    let multi_text = run_cli(
        root,
        &["jobs", "trends", "-f", compose.to_str().expect("compose")],
    );
    assert_success(&multi_text);
    let mt = stdout_text(&multi_text);
    assert!(mt.contains("84401") && mt.contains("84402"), "{mt}");

    let multi_json = run_cli(
        root,
        &[
            "jobs",
            "trends",
            "-f",
            compose.to_str().expect("compose"),
            "--format",
            "json",
        ],
    );
    assert_success(&multi_json);
    let mj: Value = serde_json::from_str(&stdout_text(&multi_json)).expect("multi json");
    assert_eq!(mj["runs"].as_array().map(Vec::len), Some(2));
}

#[test]
fn jobs_list_with_status_caches_and_reuses_terminal_brief() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    fs::create_dir_all(root.join(".git")).expect("git root");
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let compose = write_prepare_compose(root, &cache_dir);

    write_record(&compose, root, "84501", 1_700_003_000);
    let jdir = root.join(".hpc-compose/84501");
    fs::create_dir_all(&jdir).expect("jdir");
    fs::write(
        jdir.join("state.json"),
        serde_json::json!({
            "job_id": "84501",
            "job_status": "COMPLETED",
            "started_at": 1_700_003_000u64,
            "finished_at": 1_700_003_060u64,
            "services": []
        })
        .to_string(),
    )
    .expect("state");

    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    fs::write(&squeue_state, "NONE\n").expect("squeue none");
    fs::write(&sacct_state, "COMPLETED\n").expect("sacct completed");
    let squeue = write_fake_squeue(&bin_dir, &squeue_state);
    let sacct = write_fake_sacct(&bin_dir, &sacct_state);

    // Run 1: probes scheduler and writes cached terminal brief into `.hpc-compose/84501/`.
    let first = run_cli(
        root,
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
    assert_success(&first);
    let first_json: Value = serde_json::from_str(&stdout_text(&first)).expect("first json");
    let first_job = &first_json["jobs"][0];
    assert_eq!(first_job["job_id"], "84501");
    assert_eq!(first_job["scheduler_state"], "COMPLETED");
    let brief_path = jdir.join("brief.json");
    assert!(
        brief_path.is_file(),
        "first --with-status run should persist terminal status brief at {}",
        brief_path.display()
    );

    // Run 2: replace sacct with a failing script — cached brief must satisfy the read without probing.
    let bad_sacct = bin_dir.join("bad-sacct");
    write_script(
        &bad_sacct,
        "#!/bin/sh\necho 'should not probe' >&2\nexit 1\n",
    );
    let second = run_cli(
        root,
        &[
            "jobs",
            "list",
            "--with-status",
            "--format",
            "json",
            "--squeue-bin",
            squeue.to_str().expect("squeue"),
            "--sacct-bin",
            bad_sacct.to_str().expect("bad sacct"),
        ],
    );
    assert_success(&second);
    let second_json: Value = serde_json::from_str(&stdout_text(&second)).expect("second json");
    assert_eq!(second_json["jobs"][0]["scheduler_state"], "COMPLETED");
}

#[test]
fn reach_cli_covers_errors_pending_ssh_config_open_and_loopback_warning() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_img = root.join("app.sqsh");
    fs::write(&local_img, b"sqsh").expect("img");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
version: "2"
name: reach-demo
slurm:
  cache_dir: {cache}
services:
  api:
    image: {img}
    command: ["sleep", "60"]
    readiness:
      type: http
      url: http://127.0.0.1:8080/health
  worker:
    image: {img}
    command: ["sleep", "60"]
"#,
            cache = cache_dir.display(),
            img = local_img.display(),
        ),
    );

    let bin_dir = root.join("bin");
    fs::create_dir_all(&bin_dir).expect("bin");
    let squeue_state = root.join("squeue.state");
    let sacct_state = root.join("sacct.state");
    let squeue = write_fake_squeue(&bin_dir, &squeue_state);
    let sacct = write_fake_sacct(&bin_dir, &sacct_state);
    let ssh_log = root.join("ssh.args");
    let fake_ssh = bin_dir.join("ssh");
    write_script(
        &fake_ssh,
        &format!(
            "#!/bin/sh\nprintf '%s\\n' \"$@\" > '{}'\nexit 0\n",
            ssh_log.display()
        ),
    );
    let settings = root.join("settings.toml");
    fs::write(
        &settings,
        format!(
            "[defaults]\nlogin_host = \"alice@login.cluster.test\"\n[defaults.cache]\ndir = \"{}\"\n[defaults.binaries]\nsqueue = \"{}\"\nsacct = \"{}\"\nssh = \"{}\"\n",
            cache_dir.display(),
            squeue.display(),
            sacct.display(),
            fake_ssh.display(),
        ),
    )
    .expect("settings");

    // Seed pending tracked job 85101 (no compute node yet).
    write_record(&compose, root, "85101", 1_700_004_000);
    fs::write(&squeue_state, "STATE=PENDING\nREASON=Priority\n").expect("pending");
    fs::write(&sacct_state, "PENDING\n").expect("sacct pending");

    // 1. Unknown service gives suggestion.
    let unknown = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "workr",
            "--job-id",
            "85101",
        ],
    );
    assert_failure(&unknown);
    assert!(
        stderr_text(&unknown).contains("is not defined")
            && stderr_text(&unknown).contains("worker"),
        "{}",
        stderr_text(&unknown)
    );

    // 2. Service without TCP/HTTP readiness port requires `--port`.
    let no_port = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "worker",
            "--job-id",
            "85101",
        ],
    );
    assert_failure(&no_port);
    assert!(
        stderr_text(&no_port).contains("pass --port <PORT>"),
        "{}",
        stderr_text(&no_port)
    );

    // 3. Pending job (no compute node): text mode prints guidance; `--open` errors.
    let pending_text = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "api",
            "--job-id",
            "85101",
        ],
    );
    assert_success(&pending_text);
    assert!(
        stdout_text(&pending_text).contains("is not running yet (state: PENDING)"),
        "{}",
        stdout_text(&pending_text)
    );

    let pending_open = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "api",
            "--job-id",
            "85101",
            "--open",
        ],
    );
    assert_failure(&pending_open);
    assert!(
        stderr_text(&pending_open).contains("is not running yet (state: PENDING)"),
        "{}",
        stderr_text(&pending_open)
    );

    // Transition job 85101 to RUNNING on gpu09.
    fs::write(&squeue_state, "RUNNING\n").expect("running");
    fs::write(&sacct_state, "RUNNING\n").expect("sacct running");
    let jdir = root.join(".hpc-compose/85101");
    fs::create_dir_all(&jdir).expect("jdir");
    fs::write(
        jdir.join("state.json"),
        serde_json::json!({
            "job_id": "85101",
            "job_status": "RUNNING",
            "services": [{ "service_name": "api", "nodelist": "gpu09" }]
        })
        .to_string(),
    )
    .expect("state.json");

    // 4. Default text output shows loopback warning and ssh -L command.
    let text_ok = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "api",
            "--job-id",
            "85101",
        ],
    );
    assert_success(&text_ok);
    let text_out = stdout_text(&text_ok);
    assert!(text_out.contains("8080:gpu09:8080"), "{text_out}");
    assert!(
        text_out.contains("readiness check targets loopback (127.0.0.1)"),
        "{text_out}"
    );

    // 5. `--ssh-config` emits copy-pasteable OpenSSH Host block.
    let ssh_cfg = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "api",
            "--job-id",
            "85101",
            "--local-port",
            "18080",
            "--ssh-config",
        ],
    );
    assert_success(&ssh_cfg);
    let cfg_out = stdout_text(&ssh_cfg);
    assert!(cfg_out.contains("Host hpc-api-85101"), "{cfg_out}");
    assert!(cfg_out.contains("HostName gpu09"), "{cfg_out}");
    assert!(cfg_out.contains("User alice"), "{cfg_out}");
    assert!(
        cfg_out.contains("ProxyJump alice@login.cluster.test"),
        "{cfg_out}"
    );
    assert!(
        cfg_out.contains("LocalForward 127.0.0.1:18080 127.0.0.1:8080"),
        "{cfg_out}"
    );

    // 6. `--open` invokes fake ssh with `-N` and `-L` and warns about loopback on stderr.
    let opened = run_cli(
        root,
        &[
            "--settings-file",
            settings.to_str().expect("settings"),
            "reach",
            "-f",
            compose.to_str().expect("compose"),
            "api",
            "--job-id",
            "85101",
            "--open",
        ],
    );
    assert_success(&opened);
    assert!(
        stderr_text(&opened).contains("warning: readiness check targets loopback"),
        "{}",
        stderr_text(&opened)
    );
    let ssh_args = fs::read_to_string(&ssh_log).expect("ssh args");
    assert!(ssh_args.contains("-N\n"), "{ssh_args}");
    assert!(ssh_args.contains("-L\n8080:gpu09:8080\n"), "{ssh_args}");
    assert!(
        ssh_args.contains("alice@login.cluster.test\n"),
        "{ssh_args}"
    );
}

#[test]
fn pull_cli_covers_raw_exported_login_host_and_missing_manifest() {
    let tmpdir = safe_cache_dir();
    let root = tmpdir.path();
    let cache_dir = root.join("cache");
    let export_dir = root.join("exports");
    fs::create_dir_all(&cache_dir).expect("cache");
    let local_img = root.join("app.sqsh");
    fs::write(&local_img, b"sqsh").expect("img");
    let compose = write_compose(
        root,
        "compose.yaml",
        &format!(
            r#"
version: "2"
name: pull-demo
slurm:
  cache_dir: {cache}
  artifacts:
    collect: always
    export_dir: {export}
    paths:
      - results/out.txt
services:
  app:
    image: {img}
    command: ["echo", "ok"]
"#,
            cache = cache_dir.display(),
            export = export_dir.display(),
            img = local_img.display(),
        ),
    );

    let settings_no_host = root.join("settings-no-host.toml");
    fs::write(
        &settings_no_host,
        format!("[defaults.cache]\ndir = \"{}\"\n", cache_dir.display()),
    )
    .expect("settings no host");
    let settings_with_host = root.join("settings-with-host.toml");
    fs::write(
        &settings_with_host,
        format!(
            "[defaults]\nlogin_host = \"alice@login.hpc.edu\"\n[defaults.cache]\ndir = \"{}\"\n",
            cache_dir.display()
        ),
    )
    .expect("settings with host");

    // 1. Missing artifact manifest errors clearly.
    write_record(&compose, root, "85201", 1_700_005_000);
    let missing = run_cli(
        root,
        &[
            "--settings-file",
            settings_no_host.to_str().expect("settings"),
            "pull",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "85201",
        ],
    );
    assert_failure(&missing);
    assert!(
        stderr_text(&missing).contains("tracked artifact manifest does not exist"),
        "{}",
        stderr_text(&missing)
    );

    // Seed collected payload + manifest.
    let jdir = root.join(".hpc-compose/85201");
    fs::create_dir_all(jdir.join("artifacts/payload/results")).expect("payload dir");
    fs::write(
        jdir.join("artifacts/payload/results/out.txt"),
        "hello-pull\n",
    )
    .expect("out.txt");
    fs::write(
        jdir.join("artifacts/manifest.json"),
        serde_json::json!({
            "schema_version": 2,
            "job_id": "85201",
            "collect_policy": "always",
            "collected_at": "2026-12-16T00:00:00Z",
            "job_outcome": "completed",
            "declared_source_patterns": ["results/out.txt"],
            "matched_source_paths": ["results/out.txt"],
            "copied_relative_paths": ["results/out.txt"],
            "warnings": [],
            "bundles": {
                "default": {
                    "declared_source_patterns": ["results/out.txt"],
                    "matched_source_paths": ["results/out.txt"],
                    "copied_relative_paths": ["results/out.txt"],
                    "warnings": []
                }
            },
            "file_digests": {}
        })
        .to_string(),
    )
    .expect("manifest");

    // 2. Raw pull text output without login_host shows placeholder + settings hint.
    let raw_no_host = run_cli(
        root,
        &[
            "--settings-file",
            settings_no_host.to_str().expect("settings"),
            "pull",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "85201",
        ],
    );
    assert_success(&raw_no_host);
    let raw_out = stdout_text(&raw_no_host);
    assert!(raw_out.contains("Pull artifacts"), "{raw_out}");
    assert!(raw_out.contains("<login-node>:"), "{raw_out}");
    assert!(
        raw_out.contains("Set login_host in settings to fill in the cluster host."),
        "{raw_out}"
    );

    // 3. Raw pull text output with login_host fills login host and omits missing-host hint.
    let raw_with_host = run_cli(
        root,
        &[
            "--settings-file",
            settings_with_host.to_str().expect("settings"),
            "pull",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "85201",
        ],
    );
    assert_success(&raw_with_host);
    let host_out = stdout_text(&raw_with_host);
    assert!(host_out.contains("alice@login.hpc.edu:"), "{host_out}");
    assert!(
        !host_out.contains("Set login_host in settings"),
        "{host_out}"
    );

    // 4. Export artifacts, then `pull --exported` prints exported header + checksum verify hint.
    let export_cmd = run_cli(
        root,
        &[
            "--settings-file",
            settings_with_host.to_str().expect("settings"),
            "artifacts",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "85201",
        ],
    );
    assert_success(&export_cmd);

    let pulled_exported = run_cli(
        root,
        &[
            "--settings-file",
            settings_with_host.to_str().expect("settings"),
            "pull",
            "-f",
            compose.to_str().expect("compose"),
            "--job-id",
            "85201",
            "--exported",
            "--into",
            "local-results",
        ],
    );
    assert_success(&pulled_exported);
    let exp_out = stdout_text(&pulled_exported);
    assert!(exp_out.contains("Pull exported artifacts"), "{exp_out}");
    assert!(exp_out.contains("sha256sum -c"), "{exp_out}");
    assert!(exp_out.contains("local-results/"), "{exp_out}");
}

#[test]
fn restart_cli_covers_usage_state_guards_dedup_wait_ack_timeout_and_terminal_bail() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let root = tmpdir.path().join("proj");
    let cache_dir = tmpdir.path().join("cache");
    let home = tmpdir.path().join("home");
    fs::create_dir_all(&root).expect("proj");
    fs::create_dir_all(&cache_dir).expect("cache");
    fs::create_dir_all(&home).expect("home");
    let envs = [("HOME", home.to_str().expect("home"))];

    let img = root.join("app.sqsh");
    fs::write(&img, b"sqsh").expect("img");
    let compose = root.join("compose.yaml");
    fs::write(
        &compose,
        format!(
            "version: \"2\"\nname: restart-cov\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    command: [echo, hi]\n",
            cache_dir.display(),
            img.display()
        ),
    )
    .expect("compose");
    let compose_str = compose.to_str().expect("compose");

    // 1. Usage errors: --all + service, neither --all nor service, and no tracked job
    let both_err = run_cli_with_env(
        &root,
        &["restart", "-f", compose_str, "--all", "app"],
        &envs,
    );
    assert_failure(&both_err);
    assert!(stderr_text(&both_err).contains("cannot combine --all"));

    let empty_err = run_cli_with_env(&root, &["restart", "-f", compose_str], &envs);
    assert_failure(&empty_err);
    assert!(stderr_text(&empty_err).contains("requires one or more SERVICE"));

    let no_job_err = run_cli_with_env(&root, &["restart", "-f", compose_str, "app"], &envs);
    assert_failure(&no_job_err);
    assert!(stderr_text(&no_job_err).contains("no tracked"));

    // Seed tracked jobs: 88102 & 88103 for parallel wait-timeout/terminal-flip checks,
    // and 88101 last so it remains the default latest job.
    write_record(&compose, &root, "88102", 1_700_000_000);
    write_record(&compose, &root, "88103", 1_700_000_001);
    write_record(&compose, &root, "88101", 1_700_000_002);

    let squeue_mode = tmpdir.path().join("sq.mode");
    let fake_squeue = tmpdir.path().join("fake-squeue");
    let fake_squeue_running = tmpdir.path().join("fake-squeue-running");
    let flip_mode = tmpdir.path().join("sq-flip.mode");
    let fake_squeue_flip = tmpdir.path().join("fake-squeue-flip");
    let fake_sacct = tmpdir.path().join("fake-sacct");
    write_script(
        &fake_squeue,
        &format!(
            r#"#!/bin/sh
mode="$(cat '{mode}' 2>/dev/null || echo running)"
case "$mode" in
  pending) echo "PENDING|Resources" ;;
  completed) ;;
  running) echo "RUNNING|None" ;;
esac
exit 0
"#,
            mode = squeue_mode.display()
        ),
    );
    write_script(&fake_squeue_running, "#!/bin/sh\necho 'RUNNING|None'\n");
    fs::write(&flip_mode, "flip_to_failed").expect("flip mode");
    write_script(
        &fake_squeue_flip,
        &format!(
            r#"#!/bin/sh
mode="$(cat '{mode}' 2>/dev/null || echo completed)"
case "$mode" in
  flip_to_failed)
    echo "completed" > '{mode}'
    echo "RUNNING|None" ;;
  *) ;;
esac
exit 0
"#,
            mode = flip_mode.display()
        ),
    );
    write_script(&fake_sacct, "#!/bin/sh\necho 'FAILED|1:0|1|None'\n");
    let sq_str = fake_squeue.to_str().expect("squeue");
    let sq_running_str = fake_squeue_running.to_str().expect("squeue running");
    let sq_flip_str = fake_squeue_flip.to_str().expect("squeue flip");
    let sa_str = fake_sacct.to_str().expect("sacct");

    let (timeout_err, flipped_err) = std::thread::scope(|scope| {
        // 4. --wait timeout (no ack written) on dedicated job 88103
        let timeout_handle = scope.spawn(|| {
            run_cli_with_env(
                &root,
                &[
                    "restart",
                    "-f",
                    compose_str,
                    "--job-id",
                    "88103",
                    "--squeue-bin",
                    sq_running_str,
                    "--sacct-bin",
                    sa_str,
                    "--wait",
                    "--timeout",
                    "1s",
                    "app",
                ],
                &envs,
            )
        });

        // 6. --wait when job enters terminal state during scheduler poll interval (~2s) on 88102
        let flipped_handle = scope.spawn(|| {
            run_cli_with_env(
                &root,
                &[
                    "restart",
                    "-f",
                    compose_str,
                    "--job-id",
                    "88102",
                    "--squeue-bin",
                    sq_flip_str,
                    "--sacct-bin",
                    sa_str,
                    "--wait",
                    "--timeout",
                    "4s",
                    "app",
                ],
                &envs,
            )
        });

        // 2. PENDING and terminal job states are rejected
        fs::write(&squeue_mode, "pending").expect("mode pending");
        let pending_err = run_cli_with_env(
            &root,
            &[
                "restart",
                "-f",
                compose_str,
                "--squeue-bin",
                sq_str,
                "--sacct-bin",
                sa_str,
                "app",
            ],
            &envs,
        );
        assert_failure(&pending_err);
        assert!(stderr_text(&pending_err).contains("still PENDING"));

        fs::write(&squeue_mode, "completed").expect("mode completed");
        let term_err = run_cli_with_env(
            &root,
            &[
                "restart",
                "-f",
                compose_str,
                "--squeue-bin",
                sq_str,
                "--sacct-bin",
                sa_str,
                "app",
            ],
            &envs,
        );
        assert_failure(&term_err);
        assert!(stderr_text(&term_err).contains("already in terminal state"));

        // 3. RUNNING job: --all and duplicate service name dedup
        fs::write(&squeue_mode, "running").expect("mode running");
        let all_ok = run_cli_with_env(
            &root,
            &[
                "restart",
                "-f",
                compose_str,
                "--squeue-bin",
                sq_str,
                "--sacct-bin",
                sa_str,
                "--all",
            ],
            &envs,
        );
        assert_success(&all_ok);

        let dedup_ok = run_cli_with_env(
            &root,
            &[
                "restart",
                "-f",
                compose_str,
                "--squeue-bin",
                sq_str,
                "--sacct-bin",
                sa_str,
                "app",
                "app",
            ],
            &envs,
        );
        assert_success(&dedup_ok);

        // 5. --wait acknowledged in background thread -> Text output
        let restart_dir = root.join(".hpc-compose/88101/control/restart");
        // Clean old request files first so watcher only sees the new request
        if restart_dir.is_dir() {
            for entry in fs::read_dir(&restart_dir)
                .expect("read restart dir")
                .flatten()
            {
                let _ = fs::remove_file(entry.path());
            }
        }
        let watch_dir = restart_dir.clone();
        let acker = std::thread::spawn(move || {
            for _ in 0..200 {
                if let Ok(entries) = fs::read_dir(&watch_dir) {
                    for entry in entries.flatten() {
                        let name = entry.file_name().to_string_lossy().to_string();
                        if let Some(req_id) = name.strip_suffix(".request") {
                            let ack = watch_dir.join(format!("ack-{req_id}"));
                            let _ = fs::write(&ack, "restarted_at=1700000100\n");
                            return;
                        }
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        });
        let ack_ok = run_cli_with_env(
            &root,
            &[
                "restart",
                "-f",
                compose_str,
                "--squeue-bin",
                sq_str,
                "--sacct-bin",
                sa_str,
                "--wait",
                "--timeout",
                "3s",
                "app",
            ],
            &envs,
        );
        acker.join().expect("acker join");
        assert_success(&ack_ok);
        assert!(
            stdout_text(&ack_ok).contains("acknowledged"),
            "{}",
            stdout_text(&ack_ok)
        );

        (
            timeout_handle.join().expect("timeout handle"),
            flipped_handle.join().expect("flipped handle"),
        )
    });

    assert_failure(&timeout_err);
    assert!(stderr_text(&timeout_err).contains("timed out after 1s"));
    assert_failure(&flipped_err);
    assert!(
        stderr_text(&flipped_err).contains("entered terminal state FAILED"),
        "{}",
        stderr_text(&flipped_err)
    );
}

struct LifecycleExtraFixture {
    tmpdir: tempfile::TempDir,
    root: PathBuf,
    cache_dir: PathBuf,
    home: PathBuf,
    compose: PathBuf,
    slurm: FakeSlurmCluster,
    fake_enroot: PathBuf,
}

impl LifecycleExtraFixture {
    fn build() -> Self {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let root = tmpdir.path().join("proj");
        let cache_dir = tmpdir.path().join("cache");
        let home = tmpdir.path().join("home");
        fs::create_dir_all(&root).expect("proj");
        fs::create_dir_all(&cache_dir).expect("cache");
        fs::create_dir_all(&home).expect("home");

        let img = root.join("app.sqsh");
        fs::write(&img, b"sqsh").expect("img");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                "version: \"2\"\nname: lc-extra\nslurm:\n  cache_dir: {}\nservices:\n  app:\n    image: {}\n    readiness:\n      type: http\n      url: http://127.0.0.1:8080/health\n    command: [echo, hi]\n",
                cache_dir.display(),
                img.display()
            ),
        )
        .expect("compose");

        let slurm = FakeSlurmCluster::builder(tmpdir.path())
            .sbatch_accept("88201")
            .job_sacct_timeline("88201", vec![FakeSacctStep::state("FAILED")])
            .build();
        let fake_enroot = write_fake_enroot(tmpdir.path());

        Self {
            tmpdir,
            root,
            cache_dir,
            home,
            compose,
            slurm,
            fake_enroot,
        }
    }

    fn envs(&self) -> [(&str, &str); 1] {
        [("HOME", self.home.to_str().expect("home"))]
    }

    fn compose_str(&self) -> &str {
        self.compose.to_str().expect("compose")
    }

    fn submit_tracked_job(&self) -> std::process::Output {
        let output = run_cli_with_env(
            &self.root,
            &[
                "up",
                "-f",
                self.compose_str(),
                "--detach",
                "--no-preflight",
                "--skip-prepare",
                "--print-endpoints",
                "--format",
                "json",
                "--sbatch-bin",
                self.slurm.sbatch_bin().to_str().expect("sbatch"),
                "--enroot-bin",
                self.fake_enroot.to_str().expect("enroot"),
            ],
            &self.envs(),
        );
        assert_success(&output);
        output
    }
}

#[test]
fn jobs_export_and_trends_reject_missing_out_untracked_jobs_and_bad_archive_root() {
    let fixture = LifecycleExtraFixture::build();
    let envs = fixture.envs();

    let no_out = run_cli_with_env(
        &fixture.root,
        &["jobs", "export", "-f", fixture.compose_str()],
        &envs,
    );
    assert_failure(&no_out);
    assert!(stderr_text(&no_out).contains("jobs export requires --out"));

    let no_job_exp = run_cli_with_env(
        &fixture.root,
        &[
            "jobs",
            "export",
            "-f",
            fixture.compose_str(),
            "--out",
            fixture
                .tmpdir
                .path()
                .join("no-job-exp")
                .to_str()
                .expect("out"),
        ],
        &envs,
    );
    assert_failure(&no_job_exp);
    assert!(stderr_text(&no_job_exp).contains("no tracked"));

    let bad_archive_trends = run_cli_with_env(
        &fixture.root,
        &[
            "jobs",
            "trends",
            "--archive-root",
            fixture
                .tmpdir
                .path()
                .join("missing-archive")
                .to_str()
                .expect("arch"),
        ],
        &envs,
    );
    assert_failure(&bad_archive_trends);
    assert!(stderr_text(&bad_archive_trends).contains("failed to canonicalize archive root"));
}

#[test]
fn up_print_endpoints_and_local_dry_run_report_endpoints_and_next_commands() {
    let fixture = LifecycleExtraFixture::build();
    let envs = fixture.envs();

    let up_ep = fixture.submit_tracked_job();
    let ep_json: Value = serde_json::from_str(&stdout_text(&up_ep)).expect("up json");
    assert!(
        !ep_json["endpoints"]
            .as_array()
            .expect("endpoints")
            .is_empty()
    );
    assert!(
        !ep_json["next_commands"]
            .as_array()
            .expect("next")
            .is_empty()
    );

    let local_dry = run_cli_with_env(
        &fixture.root,
        &[
            "up",
            "-f",
            fixture.compose_str(),
            "--local",
            "--dry-run",
            "--no-preflight",
            "--skip-prepare",
        ],
        &envs,
    );
    #[cfg(target_os = "linux")]
    assert_success(&local_dry);
    #[cfg(not(target_os = "linux"))]
    assert_failure(&local_dry);
}

#[test]
fn jobs_export_supports_missing_job_errors_text_metadata_and_archive_reexport() {
    let fixture = LifecycleExtraFixture::build();
    let envs = fixture.envs();
    fixture.submit_tracked_job();

    let missing_jobs_exp = run_cli_with_env(
        &fixture.root,
        &[
            "jobs",
            "export",
            "-f",
            fixture.compose_str(),
            "--jobs",
            "99999",
            "--out",
            fixture
                .tmpdir
                .path()
                .join("missing-id-exp")
                .to_str()
                .expect("out"),
        ],
        &envs,
    );
    assert_failure(&missing_jobs_exp);
    assert!(stderr_text(&missing_jobs_exp).contains("tracked job '99999' was not found"));

    let text_bundle = fixture.tmpdir.path().join("text-bundle");
    let exp_text = run_cli_with_env(
        &fixture.root,
        &[
            "jobs",
            "export",
            "-f",
            fixture.compose_str(),
            "--ro-crate",
            "--badge",
            "--out",
            text_bundle.to_str().expect("bundle"),
        ],
        &envs,
    );
    assert_success(&exp_text);
    let exp_stdout = stdout_text(&exp_text);
    assert!(exp_stdout.contains("ro-crate:"), "{exp_stdout}");
    assert!(exp_stdout.contains("badge:"), "{exp_stdout}");

    let reexport_bundle = fixture.tmpdir.path().join("reexport-bundle");
    let arch_exp = run_cli_with_env(
        &fixture.root,
        &[
            "jobs",
            "export",
            "--archive-root",
            text_bundle.to_str().expect("bundle"),
            "--jobs",
            "88201",
            "--out",
            reexport_bundle.to_str().expect("reexport"),
        ],
        &envs,
    );
    assert_success(&arch_exp);
}

#[test]
fn cancel_graceful_jobs_list_with_status_limit_and_down_purge_cache_handle_terminal_jobs() {
    let fixture = LifecycleExtraFixture::build();
    let envs = fixture.envs();
    fixture.submit_tracked_job();

    let graceful_untracked = run_cli_with_env(
        &fixture.root,
        &[
            "cancel",
            "-f",
            fixture.compose_str(),
            "--job-id",
            "99988",
            "--graceful",
            "--yes",
            "--scancel-bin",
            fixture.slurm.scancel_bin().to_str().expect("scancel"),
        ],
        &envs,
    );
    assert_failure(&graceful_untracked);
    assert!(stderr_text(&graceful_untracked).contains("--graceful requires tracked job metadata"));

    let jdir = fixture.root.join(".hpc-compose/88201");
    fs::create_dir_all(&jdir).expect("jdir");
    fs::write(jdir.join("app.log"), "starting\nERROR: boom crashed\n").expect("app log");
    fs::write(
        jdir.join("events.jsonl"),
        "{\"ts\":1700000010,\"kind\":\"service_failed\",\"service\":\"app\",\"exit_code\":137,\"signal\":\"SIGKILL\"}\n",
    )
    .expect("events");
    fs::write(
        jdir.join("state.json"),
        serde_json::json!({
            "job_status": "failed",
            "lifecycle": "terminal",
            "job_started_at": 1_700_000_000u64,
            "job_finished_at": 1_700_000_030u64,
            "job_exit_code": 137,
            "services": [{
                "name": "app",
                "status": "failed",
                "last_exit_code": 137
            }]
        })
        .to_string(),
    )
    .expect("state");

    write_record(&fixture.compose, &fixture.root, "88200", 1_699_000_000);
    let list_status = run_cli_with_env(
        &fixture.root,
        &[
            "jobs",
            "list",
            "-f",
            fixture.compose_str(),
            "--with-status",
            "--limit",
            "1",
            "--format",
            "json",
            "--squeue-bin",
            fixture.slurm.squeue_bin().to_str().expect("squeue"),
            "--sacct-bin",
            fixture.slurm.sacct_bin().to_str().expect("sacct"),
        ],
        &envs,
    );
    assert_success(&list_status);
    let list_json: Value = serde_json::from_str(&stdout_text(&list_status)).expect("list json");
    assert_eq!(list_json["jobs"].as_array().expect("jobs").len(), 1);
    assert!(list_json["jobs"][0]["failure"].is_object());

    let mut rec = load_submission_record(&fixture.compose, Some("88201")).expect("load 88201");
    rec.cached_artifacts
        .push(fixture.cache_dir.join("missing-or-unverified.sqsh"));
    fs::write(
        jobs_dir_for(&fixture.compose).join("88201.json"),
        serde_json::to_string_pretty(&rec).expect("serialize 88201"),
    )
    .expect("rewrite 88201");

    let down_text = run_cli_with_env(
        &fixture.root,
        &[
            "down",
            "-f",
            fixture.compose_str(),
            "--job-id",
            "88201",
            "--purge-cache",
            "--yes",
            "--scancel-bin",
            fixture.slurm.scancel_bin().to_str().expect("scancel"),
        ],
        &envs,
    );
    assert_success(&down_text);
    assert!(
        stdout_text(&down_text).contains("already finished; nothing to cancel")
            || stderr_text(&down_text).contains("kept or skipped"),
        "stdout={} stderr={}",
        stdout_text(&down_text),
        stderr_text(&down_text)
    );
}
