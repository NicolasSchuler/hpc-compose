use std::collections::BTreeSet;
use std::fs;
use std::path::Path;

use super::test_fixtures::{self, FixtureRun, write_tracked_job};
use super::{EphemeralStageDir, ReportOutputs, report_cli_command_in_window, write_single_run};

#[test]
fn all_services_ready_anchor_is_withheld_while_a_probed_service_never_became_ready() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_tracked_job(tmp.path(), &FixtureRun::new("77110"));
    let mut model = super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("77110"),
        "bundle",
        false,
    )
    .expect("fixture model");
    let lane = |service: &str, ready_rel_s: Option<f64>| super::series::ReportServiceLane {
        service: service.to_string(),
        status: super::series::ServiceLaneStatus::Running,
        start_rel_s: 0.0,
        ready_rel_s,
        end_rel_s: 60.0,
        exit_code: None,
        restart_count: 0,
        readiness_probe: Some(true),
    };
    model.service_lanes = vec![lane("cache", Some(10.0)), lane("inference", Some(25.0))];
    assert_eq!(
        super::comparison::resolve_anchor_unix(&model, "all_services_ready"),
        Some(model.t0_unix + 25)
    );
    model.service_lanes[1].ready_rel_s = None;
    assert_eq!(
        super::comparison::resolve_anchor_unix(&model, "all_services_ready"),
        None
    );
}

#[test]
fn live_reports_of_the_same_run_are_byte_identical_and_name_no_staging_path() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new("77100");
    run.with_outage = true;
    write_tracked_job(tmp.path(), &run);
    let record = crate::job::load_submission_record_from_archive_root(tmp.path(), Some("77100"))
        .expect("tracked record");
    let out = tempfile::tempdir().expect("output dir");

    // Each render stages its own throwaway bundle under a fresh name.
    let mut pages = Vec::new();
    let mut figures = Vec::new();
    for name in ["first", "second"] {
        let html = out.path().join(format!("{name}.html"));
        let svg = out.path().join(format!("{name}.svg"));
        write_single_run(
            &record,
            None,
            BTreeSet::new(),
            false,
            None,
            ReportOutputs {
                html: Some(&html),
                svg: Some(&svg),
                command: "cmd",
            },
        )
        .expect("live HTML and SVG");
        pages.push(fs::read_to_string(html).unwrap());
        figures.push(fs::read_to_string(svg).unwrap());
    }
    assert!(
        pages[0] == pages[1],
        "live HTML differs between two renders"
    );
    assert!(
        figures[0] == figures[1],
        "live SVG differs between two renders"
    );

    let page = &pages[0];
    assert!(
        !page.contains("hpc-compose-report-"),
        "staging dir name leaked"
    );
    let staging_parent = std::env::temp_dir().display().to_string();
    assert!(
        !page.contains(staging_parent.trim_end_matches('/')),
        "staging dir parent leaked"
    );
    // Paths are stated relative to the placeholder root, and the digest
    // of the throwaway bundle is not offered as a way to verify anything.
    let compose_file = page
        .split_once(r#""compose_file":""#)
        .and_then(|(_, rest)| rest.split_once('"'))
        .map(|(path, _)| path)
        .expect("embedded record names its compose file");
    // The page escapes angle brackets inside its JSON payload.
    let unescaped = compose_file
        .replace(&format!("{}u003c", '\\'), "<")
        .replace(&format!("{}u003e", '\\'), ">");
    assert_eq!(unescaped, "<archive-root>/compose.yaml");
    assert!(!page.contains("bundle_sha256sums_digest"));
}

#[test]
fn live_report_lists_the_logs_of_the_run_with_their_warning_and_error_lines() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new("77101");
    run.failed = true;
    write_tracked_job(tmp.path(), &run);
    let record = crate::job::load_submission_record_from_archive_root(tmp.path(), Some("77101"))
        .expect("tracked record");

    let model = super::load_single_run_model_redacted(&record, None, BTreeSet::new(), false)
        .expect("live model");
    assert!(model.live);
    // The logs were staged with the report: they are listed with their
    // counts, and the error line is quoted.
    let logs: Vec<(&str, Option<usize>, Option<usize>)> = model
        .files_inventory
        .entries
        .iter()
        .filter(|entry| entry.kind == "log")
        .map(|entry| (entry.label.as_str(), entry.error_lines, entry.warning_lines))
        .collect();
    assert_eq!(
        logs,
        [("api", Some(0), Some(0)), ("app", Some(1), Some(0))],
        "{:?}",
        model.files_inventory.entries
    );
    assert_eq!(model.log_findings.len(), 1);
    assert_eq!(model.log_findings[0].label, "app");
    assert_eq!(
        model.log_findings[0].lines[0].text,
        "ERROR CUDA out of memory"
    );
    assert_eq!(model.log_findings[0].lines[0].line_number, 2);
    // Artifacts are never staged for a live report: none is listed, and
    // the page says so (`Artifacts are not listed in a live report`).
    assert!(
        model
            .files_inventory
            .entries
            .iter()
            .all(|entry| entry.kind != "artifact" && entry.kind != "bundle")
    );
    assert!(
        model
            .files_inventory
            .quick_commands
            .iter()
            .any(|(_, command)| command == "hpc-compose artifacts --job-id 77101")
    );
    // A log path names the placeholder root, never the staging directory.
    let payload = serde_json::to_string(&model).expect("payload");
    assert!(
        !payload.contains("hpc-compose-report-"),
        "staging dir name leaked"
    );
}

#[test]
fn live_report_names_the_batch_log_where_the_project_keeps_it() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_tracked_job(tmp.path(), &FixtureRun::new("77102"));
    let mut record =
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("77102"))
            .expect("tracked record");
    // The project keeps the batch log beside the job directories; the
    // staged export files it under the job's own `logs/`.
    let shared_logs = record.submit_dir.join(".hpc-compose/logs");
    fs::create_dir_all(&shared_logs).unwrap();
    record.batch_log = shared_logs.join("hpc-compose-77102.out");
    fs::write(&record.batch_log, "WARNING step timed out\n").unwrap();

    let model = super::load_single_run_model_redacted(&record, None, BTreeSet::new(), false)
        .expect("live model");
    let batch: Vec<(&str, Option<usize>)> = model
        .files_inventory
        .entries
        .iter()
        .filter(|entry| entry.kind == "log" && entry.label == "batch")
        .map(|entry| (entry.relative_path.as_str(), entry.warning_lines))
        .collect();
    assert_eq!(
        batch,
        [(".hpc-compose/logs/hpc-compose-77102.out", Some(1))],
        "{:?}",
        model.files_inventory.entries
    );
    // The service logs sit where the export files them as well.
    assert!(model.files_inventory.entries.iter().any(|entry| {
        entry.label == "app" && entry.relative_path == ".hpc-compose/77102/logs/app.log"
    }));

    // A batch log outside the submit directory keeps the staged spelling
    // rather than an absolute path of this machine.
    let elsewhere = tempfile::tempdir().expect("tempdir");
    record.batch_log = elsewhere.path().join("hpc-compose-77102.out");
    fs::write(&record.batch_log, "WARNING step timed out\n").unwrap();
    let model = super::load_single_run_model_redacted(&record, None, BTreeSet::new(), false)
        .expect("live model");
    let batch: Vec<&str> = model
        .files_inventory
        .entries
        .iter()
        .filter(|entry| entry.kind == "log" && entry.label == "batch")
        .map(|entry| entry.relative_path.as_str())
        .collect();
    assert_eq!(batch, [".hpc-compose/77102/logs/hpc-compose-77102.out"]);
}

#[test]
fn archive_replay_command_names_a_relative_root_as_typed_and_an_absolute_one_by_the_placeholder() {
    let root = std::path::Path::new("/srv/archives/run-7");
    assert_eq!(
        super::report_cli_command(
            "hpc-compose stats --job-id 7 --summary --by-phase --html <FILE>",
            Some(root)
        ),
        "hpc-compose stats --archive-root '<archive-root>' --job-id 7 --summary --by-phase --html <FILE>"
    );
    // A live report is reproduced without the option.
    assert_eq!(
        super::report_cli_command("hpc-compose stats --job-id 7 --html <FILE>", None),
        "hpc-compose stats --job-id 7 --html <FILE>"
    );
    // A command that already names the option is left alone, and a
    // command without arguments still gets it.
    assert_eq!(
        super::report_cli_command("hpc-compose stats --archive-root . --job-id 7", Some(root)),
        "hpc-compose stats --archive-root . --job-id 7"
    );
    assert_eq!(
        super::report_cli_command("hpc-compose stats", Some(root)),
        "hpc-compose stats --archive-root '<archive-root>'"
    );
    // A relative directory is named as typed: the command runs as copied.
    assert_eq!(
        super::report_cli_command(
            "hpc-compose stats --job-id 7 --html <FILE>",
            Some(std::path::Path::new("runs/run 7"))
        ),
        "hpc-compose stats --archive-root 'runs/run 7' --job-id 7 --html <FILE>"
    );
}

#[test]
fn stage_dirs_in_the_system_temp_dir_are_distinct_owner_only_and_removed_on_drop() {
    let first = EphemeralStageDir::create().expect("first stage dir");
    let second = EphemeralStageDir::create().expect("second stage dir");
    assert_ne!(first.path(), second.path());
    for stage in [&first, &second] {
        assert!(stage.path().is_dir());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(stage.path()).unwrap().permissions().mode();
            assert_eq!(mode & 0o077, 0, "group/other must have no access: {mode:o}");
        }
    }
    let paths = [first.path().to_path_buf(), second.path().to_path_buf()];
    drop((first, second));
    assert!(paths.iter().all(|path| !path.exists()));
}

#[cfg(unix)]
#[test]
fn stage_dir_skips_squatted_names_without_reusing_or_deleting_them() {
    let parent = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    // Entries another user could plant ahead of time under predicted names.
    let squatted_dir = parent.path().join("squatted-dir");
    fs::create_dir(&squatted_dir).unwrap();
    fs::write(squatted_dir.join("planted"), "x").unwrap();
    let squatted_link = parent.path().join("squatted-link");
    std::os::unix::fs::symlink(outside.path(), &squatted_link).unwrap();

    let names = ["squatted-dir", "squatted-link", "fresh"].map(String::from);
    let stage = EphemeralStageDir::create_in(parent.path(), names).unwrap();
    assert_eq!(stage.path(), parent.path().join("fresh"));
    drop(stage);

    assert!(squatted_dir.join("planted").is_file());
    assert!(
        fs::symlink_metadata(&squatted_link)
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert!(fs::read_dir(outside.path()).unwrap().next().is_none());
}

#[test]
fn stage_dir_creation_failures_name_the_cause() {
    let parent = tempfile::tempdir().unwrap();
    fs::create_dir(parent.path().join("taken")).unwrap();
    let exhausted = EphemeralStageDir::create_in(parent.path(), ["taken".to_string()])
        .err()
        .expect("every candidate exists");
    assert!(
        exhausted
            .to_string()
            .contains("every candidate name already exists"),
        "{exhausted}"
    );
    let missing_parent = parent.path().join("missing");
    let unwritable = EphemeralStageDir::create_in(&missing_parent, ["stage".to_string()])
        .err()
        .expect("parent does not exist");
    assert!(
        unwritable
            .to_string()
            .contains("failed to create staging dir"),
        "{unwritable}"
    );
}

#[test]
fn report_cli_command_in_window_inserts_window_before_output_flag() {
    let cmd = report_cli_command_in_window(
        "hpc-compose stats --job-id 42 --summary --html out.html",
        Some(Path::new("run-archive")),
        Some((1_765_100_005, 1_765_100_055)),
    );
    assert_eq!(
        cmd,
        "hpc-compose stats --archive-root run-archive --job-id 42 --summary \
         --window 1765100005..1765100055 --html out.html"
    );
    // Never duplicates `--window` when already present.
    assert_eq!(
        report_cli_command_in_window(&cmd, Some(Path::new("run-archive")), Some((1, 2))),
        cmd
    );
}

#[test]
fn write_single_run_in_window_reflects_window_in_html_and_svg() {
    let tmp = tempfile::tempdir().unwrap();
    let run = test_fixtures::FixtureRun::new("42010");
    test_fixtures::write_tracked_job(tmp.path(), &run);
    let record =
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("42010")).unwrap();
    let window = Some((
        test_fixtures::FIXTURE_T0 + 5,
        test_fixtures::FIXTURE_T0 + 35,
    ));
    let html_path = tmp.path().join("windowed.html");
    let svg_path = tmp.path().join("windowed.svg");
    write_single_run(
        &record,
        Some(tmp.path()),
        BTreeSet::new(),
        false,
        window,
        ReportOutputs {
            html: Some(&html_path),
            svg: Some(&svg_path),
            command: "hpc-compose stats --job-id 42010 --summary",
        },
    )
    .unwrap();
    let html_text = fs::read_to_string(&html_path).unwrap();
    let svg_text = fs::read_to_string(&svg_path).unwrap();
    let expected_window = format!(
        "--window {}..{}",
        test_fixtures::FIXTURE_T0 + 5,
        test_fixtures::FIXTURE_T0 + 35
    );
    assert!(
        html_text.contains(&expected_window),
        "HTML missing window flag"
    );
    assert!(
        svg_text.contains(&expected_window),
        "SVG missing window flag"
    );
}

#[test]
fn live_report_and_receipt_redact_sensitive_values_without_bundle_staging() {
    let tmp = tempfile::tempdir().unwrap();
    let mut run = test_fixtures::FixtureRun::new("77199");
    run.failed = true;
    test_fixtures::write_tracked_job(tmp.path(), &run);

    let job_dir = tmp.path().join(".hpc-compose/77199");
    // Inject raw site hostnames, GPU UUIDs, host paths, and a secret canary.
    let canary = "super-secret-live-canary-987654";
    fs::write(
        job_dir.join("host.json"),
        serde_json::json!({
            "schema_version": 1,
            "nodelist": "hkn0101",
            "primary_node": "hkn0101",
            "slurm_version": "25.11.2"
        })
        .to_string(),
    )
    .unwrap();
    let gpu_path = job_dir.join("metrics/gpu.jsonl");
    let gpu_raw = fs::read_to_string(&gpu_path)
        .unwrap()
        .replace("node-01", "hkn0101")
        .replace("gpu-01", "GPU-deadbeef-1234-5678");
    fs::write(&gpu_path, gpu_raw).unwrap();
    let cpu_path = job_dir.join("metrics/cpu.jsonl");
    let cpu_raw = fs::read_to_string(&cpu_path)
        .unwrap()
        .replace("node-01", "hkn0101");
    fs::write(&cpu_path, cpu_raw).unwrap();
    fs::write(
        job_dir.join("logs/app.log"),
        format!(
            "INFO starting on hkn0101\nERROR failed auth token={canary} path=/scratch/alice/secret-run\n"
        ),
    )
    .unwrap();

    let mut record =
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("77199")).unwrap();
    record.cluster_profile = Some("secret-cluster-prof".to_string());
    record.config_snapshot_yaml = Some(format!(
        "name: live-redact\nslurm:\n  account: hk-secret-acct\n  partition: gpu-h100-secret\nservices:\n  app:\n    image: busybox\n    environment:\n      API_TOKEN: {canary}\n"
    ));

    let out = tempfile::tempdir().unwrap();
    let html_path = out.path().join("live.html");
    let secrets = BTreeSet::from([canary.to_string()]);
    let receipt = super::write_single_run_artifacts(
        &record,
        None,
        secrets,
        false,
        None,
        super::SingleRunArtifactOutputs {
            html: Some(&html_path),
            svg: None,
            badge: None,
            receipt_svg: None,
            receipt_stdout: Some(super::ReceiptStdoutFormat::Text(
                super::ReceiptCharset::Unicode,
            )),
            receipt: super::ReceiptOptions::default(),
            command: "hpc-compose stats --job-id 77199",
        },
    )
    .unwrap()
    .expect("receipt text");

    let html = fs::read_to_string(&html_path).unwrap();
    for surface in [html.as_str(), receipt.as_str()] {
        for forbidden in [
            "hkn0101",
            "GPU-deadbeef-1234-5678",
            canary,
            "secret-cluster-prof",
            "hk-secret-acct",
            "gpu-h100-secret",
            "/scratch/alice/secret-run",
        ] {
            assert!(
                !surface.contains(forbidden),
                "live output leaked sensitive token `{forbidden}`"
            );
        }
    }
    assert!(html.contains("node-01"), "expected pseudonymized node-01");
    assert!(html.contains("gpu-01"), "expected pseudonymized gpu-01");
    assert!(html.contains("<redacted>") || html.contains("\\u003credacted\\u003e"));
}
