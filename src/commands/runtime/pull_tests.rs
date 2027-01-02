
use super::*;

#[test]
fn pull_output_preserves_exact_pretty_json_bytes() {
    let output = PullOutput {
        schema_version: 1,
        job_id: "42".to_string(),
        exported: false,
        bundles: Vec::new(),
        login_host: None,
        cluster_path: "<login-node>:/cache/payload".to_string(),
        into: "results".to_string(),
        files: 0,
        bytes: 0,
        suggested_command: "rsync fixture".to_string(),
        ssh_multiplex_hint: String::new(),
    };

    let actual = crate::output::to_pretty_json(&output).expect("serialize pull fixture");
    let expected = r#"{
  "schema_version": 1,
  "job_id": "42",
  "bundles": [],
  "cluster_path": "<login-node>:/cache/payload",
  "into": "results",
  "files": 0,
  "bytes": 0,
  "suggested_command": "rsync fixture",
  "ssh_multiplex_hint": ""
}"#;
    assert_eq!(actual, expected);
    assert!(!actual.ends_with('\n'));
}

#[test]
fn pull_rsync_command_carries_controlmaster_opts_and_otp_note_surface() {
    let (cluster_path, command) =
        pull_rsync_command(Some("login01"), Path::new("/scratch/job/42/artifacts"), ".");
    assert_eq!(cluster_path, "login01:/scratch/job/42/artifacts");
    // The exact ControlMaster triplet — a divergent ControlPath spelling here
    // would silently cost a second OTP prompt (the design's flagged risk).
    assert!(command.contains("ControlMaster=auto"));
    assert!(command.contains("ControlPath=~/.ssh/cm-%r@%h:%p"));
    assert!(command.contains("ControlPersist=10m"));
    assert!(command.starts_with("rsync -avz -e 'ssh "));
    assert!(command.ends_with("login01:/scratch/job/42/artifacts/ ./"));
}

#[test]
fn pull_rsync_command_uses_placeholder_without_login_host() {
    let (cluster_path, command) =
        pull_rsync_command(None, Path::new("/scratch/job/42/artifacts"), "out");
    assert_eq!(cluster_path, "<login-node>:/scratch/job/42/artifacts");
    assert!(command.contains("'<login-node>:/scratch/job/42/artifacts/' out/"));
}

#[test]
fn pull_rsync_command_preserves_shell_argument_boundaries() {
    let payload = Path::new("/scratch/study's results/42/artifacts");
    for into in ["/tmp/laptop's results", "-results"] {
        let (cluster_path, command) = pull_rsync_command(Some("user@login01"), payload, into);
        // Define a shell function that captures argv: no rsync or SSH process
        // can run, even if the command's quoting regresses.
        let captured = std::process::Command::new("/bin/sh")
            .arg("-c")
            .arg(format!("rsync() {{ printf '%s\\000' \"$@\"; }}; {command}"))
            .output()
            .expect("run shell argument capture");
        assert!(
            captured.status.success(),
            "{}",
            String::from_utf8_lossy(&captured.stderr)
        );
        let args = captured.stdout.split(|byte| *byte == 0).collect::<Vec<_>>();
        assert_eq!(args.len(), 7, "one source and one destination: {args:?}");
        assert_eq!(args[0], b"-avz");
        assert_eq!(args[1], b"-e");
        assert_eq!(args[3], b"--");
        assert_eq!(args[4], format!("{cluster_path}/").as_bytes());
        assert_eq!(args[5], format!("{into}/").as_bytes());
    }
}

#[test]
fn verify_exported_provenance_for_job_handles_missing_empty_wrong_mixed_and_matching() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let export_dir = tmp.path().join("exports");

    // 1. Missing _hpc-compose/bundles directory -> error.
    let missing_err = verify_exported_provenance_for_job(&export_dir, "42")
        .expect_err("missing bundles dir must fail");
    assert!(
        missing_err
            .to_string()
            .contains("has not been populated yet for job 42"),
        "{missing_err:#}"
    );

    // 2. Empty directory (plus non-json and malformed json) -> error.
    let bundles_dir = export_dir.join("_hpc-compose/bundles");
    std::fs::create_dir_all(&bundles_dir).expect("mkdir bundles");
    std::fs::write(bundles_dir.join("notes.txt"), "ignore me").expect("txt");
    std::fs::write(bundles_dir.join("broken.json"), "{bad json").expect("broken");
    let empty_err = verify_exported_provenance_for_job(&export_dir, "42")
        .expect_err("empty provenance must fail");
    assert!(
        empty_err
            .to_string()
            .contains("has not been populated yet for job 42"),
        "{empty_err:#}"
    );

    // 3. Wrong job_id only -> error naming other job.
    std::fs::write(bundles_dir.join("default.json"), r#"{"job_id":"99"}"#).expect("wrong");
    let wrong_err =
        verify_exported_provenance_for_job(&export_dir, "42").expect_err("wrong job_id must fail");
    assert!(
        wrong_err
            .to_string()
            .contains("currently holds exports from job(s) 99, not job 42"),
        "{wrong_err:#}"
    );

    // 4. Mixed matching + other job_id -> error naming mixed provenance.
    std::fs::write(bundles_dir.join("extra.json"), r#"{"job_id":"42"}"#).expect("match");
    let mixed_err = verify_exported_provenance_for_job(&export_dir, "42")
        .expect_err("mixed provenance must fail");
    assert!(
        mixed_err
            .to_string()
            .contains("contains mixed provenance from other job(s) (99) alongside job 42"),
        "{mixed_err:#}"
    );

    // 5. Matching job_id only -> Ok(()).
    std::fs::remove_file(bundles_dir.join("default.json")).expect("rm wrong");
    verify_exported_provenance_for_job(&export_dir, "42")
        .expect("matching job provenance should pass");
}

#[test]
fn count_directory_files_and_bytes_counts_nested_trees_and_missing_dirs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    assert_eq!(
        count_directory_files_and_bytes(&tmp.path().join("nope")),
        (0, 0)
    );
    let root = tmp.path().join("tree");
    std::fs::create_dir_all(root.join("sub/deep")).expect("mkdir");
    std::fs::write(root.join("a.bin"), b"12345").expect("a");
    std::fs::write(root.join("sub/b.bin"), b"1234567890").expect("b");
    std::fs::write(root.join("sub/deep/c.bin"), b"xy").expect("c");
    assert_eq!(count_directory_files_and_bytes(&root), (3, 17));
}

#[test]
fn verify_exported_provenance_skips_unreadable_and_missing_job_id_json_entries() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let export_dir = tmp.path().join("exports");
    let bundles_dir = export_dir.join("_hpc-compose/bundles");
    std::fs::create_dir_all(&bundles_dir).expect("mkdir bundles");

    // A subdirectory named `*.json` fails read_to_string and is skipped cleanly.
    std::fs::create_dir(bundles_dir.join("dir.json")).expect("mkdir dir.json");
    // A valid JSON file missing `job_id` is skipped cleanly.
    std::fs::write(bundles_dir.join("no-id.json"), r#"{"bundle":"default"}"#).expect("no-id");
    std::fs::write(bundles_dir.join("good.json"), r#"{"job_id":"77"}"#).expect("good");

    verify_exported_provenance_for_job(&export_dir, "77")
        .expect("valid provenance should ignore unreadable/no-id json entries");
}

#[test]
fn pull_command_covers_raw_exported_json_text_and_error_guards() {
    let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
    std::fs::create_dir_all(&test_root).expect("test root");
    let tmp = tempfile::Builder::new()
        .prefix("pull-unit-")
        .tempdir_in(&test_root)
        .expect("tmpdir");

    let compose = tmp.path().join("compose.yaml");
    std::fs::write(
        &compose,
        format!(
            concat!(
                "name: pull-unit\n",
                "runtime:\n  backend: host\n",
                "slurm:\n",
                "  cache_dir: {}\n",
                "services:\n",
                "  app:\n",
                "    command: [echo, ok]\n",
            ),
            tmp.path().join("cache").display()
        ),
    )
    .expect("write compose");

    let plan = crate::commands::load::load_runtime_plan_from_path(&compose).expect("runtime plan");
    let mut record = hpc_compose::job::repository::build_submission_record(
        &compose,
        tmp.path(),
        &tmp.path().join("hpc-compose.sbatch"),
        &plan,
        "5001",
    )
    .expect("record");
    record.artifact_export_dir = None;
    hpc_compose::job::repository::write_submission_record(&record).expect("write record");

    let mut context = hpc_compose::context::resolve(&hpc_compose::context::ResolveRequest {
        cwd: tmp.path().to_path_buf(),
        compose_file_override: Some(compose.clone()),
        ..Default::default()
    })
    .expect("context");
    context.login_host = None;

    // 1. Missing artifact_export_dir -> error.
    let err_no_export = pull(
        context.clone(),
        Some("5001".into()),
        None,
        false,
        None,
        None,
        Some(OutputFormat::Text),
    )
    .expect_err("missing export_dir must fail");
    assert!(
        err_no_export
            .to_string()
            .contains("slurm.artifacts.export_dir"),
        "{err_no_export:#}"
    );

    // 2. Missing manifest file -> error.
    let mut record = hpc_compose::job::repository::build_submission_record(
        &compose,
        tmp.path(),
        &tmp.path().join("hpc-compose.sbatch"),
        &plan,
        "5002",
    )
    .expect("record 2");
    record.artifact_export_dir = Some(tmp.path().join("exported").display().to_string());
    hpc_compose::job::repository::write_submission_record(&record).expect("write record 2");
    let err_no_manifest = pull(
        context.clone(),
        Some("5002".into()),
        None,
        false,
        None,
        None,
        Some(OutputFormat::Text),
    )
    .expect_err("missing manifest must fail");
    assert!(
        err_no_manifest
            .to_string()
            .contains("tracked artifact manifest does not exist"),
        "{err_no_manifest:#}"
    );

    // 3. Malformed manifest JSON -> parse error.
    let manifest_path = artifact_manifest_path_for_record(&record);
    std::fs::create_dir_all(manifest_path.parent().expect("manifest parent"))
        .expect("mkdir manifest");
    // 3a. Directory at manifest_path fails read_to_string with context.
    std::fs::create_dir(&manifest_path).expect("mkdir manifest dir");
    let err_read_manifest = pull(
        context.clone(),
        Some("5002".into()),
        None,
        false,
        None,
        None,
        Some(OutputFormat::Text),
    )
    .expect_err("directory manifest must fail read");
    assert!(
        err_read_manifest
            .to_string()
            .contains("failed to read artifact manifest"),
        "{err_read_manifest:#}"
    );
    std::fs::remove_dir(&manifest_path).expect("rmdir manifest dir");
    std::fs::write(&manifest_path, "{not valid json").expect("write bad manifest");
    let err_bad_manifest = pull(
        context.clone(),
        Some("5002".into()),
        None,
        false,
        None,
        None,
        Some(OutputFormat::Text),
    )
    .expect_err("malformed manifest must fail");
    assert!(
        err_bad_manifest
            .to_string()
            .contains("failed to parse artifact manifest"),
        "{err_bad_manifest:#}"
    );

    // 4. Valid manifest + payload files -> Text (without login_host) and JSON (with overrides).
    let payload_dir = artifact_payload_dir_for_record(&record);
    std::fs::create_dir_all(&payload_dir).expect("mkdir payload");
    std::fs::write(payload_dir.join("metrics.csv"), b"a,b\n1,2\n").expect("write metrics");
    std::fs::write(payload_dir.join("model.bin"), b"weights").expect("write model");
    let manifest_json = r#"{
  "schema_version": 2,
  "job_id": "5002",
  "collect_policy": "always",
  "collected_at": "2026-01-01T00:00:00Z",
  "job_outcome": "completed",
  "copied_relative_paths": ["metrics.csv"],
  "bundles": {
    "weights": {
      "copied_relative_paths": ["model.bin"]
    }
  }
}"#;
    std::fs::write(&manifest_path, manifest_json).expect("write manifest");

    pull(
        context.clone(),
        Some("5002".into()),
        None,
        false,
        None,
        None,
        Some(OutputFormat::Text),
    )
    .expect("pull raw text");
    pull(
        context.clone(),
        Some("5002".into()),
        Some(PathBuf::from("local-out")),
        false,
        Some("alice@login.cluster".into()),
        Some("-p 2222".into()),
        Some(OutputFormat::Json),
    )
    .expect("pull raw json");

    // 5. Exported mode with matching provenance -> Text and JSON.
    let export_dir = tmp.path().join("exported");
    let bundles_dir = export_dir.join("_hpc-compose/bundles");
    std::fs::create_dir_all(&bundles_dir).expect("mkdir bundles");
    std::fs::write(bundles_dir.join("weights.json"), r#"{"job_id":"5002"}"#)
        .expect("write provenance");
    std::fs::write(export_dir.join("model.bin"), b"weights").expect("write exported model");

    pull(
        context.clone(),
        Some("5002".into()),
        Some(PathBuf::from("exported-out")),
        true,
        Some("alice@login.cluster".into()),
        None,
        Some(OutputFormat::Text),
    )
    .expect("pull exported text");
    pull(
        context,
        Some("5002".into()),
        Some(PathBuf::from("exported-out")),
        true,
        Some("alice@login.cluster".into()),
        None,
        Some(OutputFormat::Json),
    )
    .expect("pull exported json");
}
