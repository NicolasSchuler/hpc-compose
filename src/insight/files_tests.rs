use super::*;

fn record_in(root: &Path) -> SubmissionRecord {
    let logs = root.join(".hpc-compose/7/logs");
    serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "7",
        "submitted_at": 1_000,
        "compose_file": root.join("compose.yaml"),
        "submit_dir": root,
        "script_path": root.join("job.sbatch"),
        "cache_dir": root.join("cache"),
        "batch_log": root.join(".hpc-compose/7/logs/hpc-compose-7.out"),
        "service_logs": {
            "api": logs.join("api.log"),
            "worker": logs.join("worker.log"),
        }
    }))
    .expect("submission record")
}

/// Writes a job tree with logs, telemetry, a script, and one artifact
/// bundle under `root`.
fn write_job(root: &Path) -> SubmissionRecord {
    let job = root.join(".hpc-compose/7");
    fs::create_dir_all(job.join("logs")).unwrap();
    fs::write(
        job.join("logs/api.log"),
        "starting\n\x1b[31mERROR\x1b[0m boom\nTraceback (most recent call last)\nterror is fine\n",
    )
    .unwrap();
    fs::write(job.join("logs/worker.log"), "ok\nwarning: slow\n").unwrap();
    fs::write(job.join("logs/hpc-compose-7.out"), "batch FATAL: oom\n").unwrap();
    fs::create_dir_all(job.join("metrics")).unwrap();
    fs::write(job.join("metrics/gpu.jsonl"), "{}\n").unwrap();
    fs::write(job.join("metrics/meta.json"), "{}").unwrap();
    let payload = job.join("artifacts/payload");
    fs::create_dir_all(payload.join("results")).unwrap();
    fs::write(payload.join("results/a.txt"), "alpha\n").unwrap();
    fs::write(payload.join("results/b.txt"), "bravo!\n").unwrap();
    let manifest = serde_json::json!({
        "schema_version": 4,
        "job_id": "7",
        "collect_policy": "always",
        "collected_at": "2026-12-01T00:00:00Z",
        "job_outcome": "success",
        "copied_relative_paths": ["results"],
        "bundles": {
            "results": { "copied_relative_paths": ["results", "../escape"] }
        },
        "file_digests": {
            "results/a.txt": "2D139E5F0FBA0A4E5E3E9B3E5D3C1F8C0D0B9D2F1F2C3A4B5C6D7E8F9A0B1C2D",
            "results/b.txt": null
        }
    });
    fs::write(
        job.join("artifacts/manifest.json"),
        serde_json::to_string(&manifest).unwrap(),
    )
    .unwrap();
    let script = root.join(".hpc-compose/jobs/7.sbatch");
    fs::create_dir_all(script.parent().unwrap()).unwrap();
    fs::write(&script, "#!/bin/bash\n#SBATCH --job-name=demo\n").unwrap();
    let mut record = record_in(root);
    record.archived_script_path = Some(script);
    record
}

fn entry<'a>(inventory: &'a JobFilesInventory, kind: &str, label: &str) -> &'a JobFileEntry {
    inventory
        .entries
        .iter()
        .find(|e| e.kind == kind && e.label == label)
        .unwrap_or_else(|| panic!("missing {kind}/{label} in {:#?}", inventory.entries))
}

#[test]
fn live_inventory_lists_bundles_artifacts_logs_telemetry_and_script() {
    let tmp = tempfile::tempdir().unwrap();
    let record = write_job(tmp.path());
    let inventory = build_job_files_inventory(&record, None, None);

    // Logs first, then the bundle followed by its files, then telemetry,
    // then the batch script.
    let order: Vec<(&str, &str)> = inventory
        .entries
        .iter()
        .map(|e| (e.kind, e.label.as_str()))
        .collect();
    assert_eq!(
        order,
        [
            ("log", "api"),
            ("log", "worker"),
            ("log", "batch"),
            ("bundle", "results · 2 files"),
            ("artifact", "results/a.txt"),
            ("artifact", "results/b.txt"),
            ("telemetry", "gpu.jsonl"),
            ("telemetry", "meta.json"),
            ("script", "batch script"),
        ]
    );
    assert_eq!(inventory.omitted_artifact_files, 0);

    let bundle = entry(&inventory, "bundle", "results · 2 files");
    assert_eq!(bundle.size_bytes, Some(13));
    assert_eq!(bundle.relative_path, ".hpc-compose/7/artifacts/payload");
    assert_eq!(bundle.bundle.as_deref(), Some("results"));
    assert_eq!(
        bundle.cli_command.as_deref(),
        Some("hpc-compose artifacts --job-id 7 --bundle results --tarball")
    );

    let alpha = entry(&inventory, "artifact", "results/a.txt");
    assert_eq!(
        alpha.sha256.as_deref(),
        Some("2d139e5f0fba0a4e5e3e9b3e5d3c1f8c0d0b9d2f1f2c3a4b5c6d7e8f9a0b1c2d")
    );
    assert_eq!(alpha.size_bytes, Some(6));
    assert_eq!(alpha.bundle.as_deref(), Some("results"));
    assert_eq!(alpha.warning_lines, None);
    assert_eq!(entry(&inventory, "artifact", "results/b.txt").sha256, None);

    let api = entry(&inventory, "log", "api");
    assert_eq!(api.error_lines, Some(2));
    assert_eq!(api.warning_lines, Some(0));
    assert_eq!(api.bundle, None);
    assert_eq!(api.relative_path, ".hpc-compose/7/logs/api.log");
    assert_eq!(api.sha256.as_ref().map(String::len), Some(64));
    assert_eq!(
        api.cli_command.as_deref(),
        Some("hpc-compose logs --job-id 7 --service api --lines 200")
    );
    let worker = entry(&inventory, "log", "worker");
    assert_eq!(
        (worker.error_lines, worker.warning_lines),
        (Some(0), Some(1))
    );
    let batch = entry(&inventory, "log", "batch");
    assert_eq!((batch.error_lines, batch.warning_lines), (Some(1), Some(0)));
    assert!(
        batch
            .cli_command
            .as_deref()
            .is_some_and(|cmd| cmd.starts_with("tail -n 200 /"))
    );

    let gpu = entry(&inventory, "telemetry", "gpu.jsonl");
    assert_eq!(
        gpu.cli_command.as_deref(),
        Some("hpc-compose stats --job-id 7")
    );
    entry(&inventory, "telemetry", "meta.json");
    assert!(
        !inventory.entries.iter().any(|e| e.label == "cpu.jsonl"),
        "absent telemetry files are not listed"
    );
    let script = entry(&inventory, "script", "batch script");
    assert_eq!(script.relative_path, ".hpc-compose/jobs/7.sbatch");

    let labels: Vec<&str> = inventory
        .quick_commands
        .iter()
        .map(|(label, _)| label.as_str())
        .collect();
    assert_eq!(
        labels,
        vec![
            "View logs",
            "Export artifacts",
            "Pull results",
            "Interactive shell"
        ]
    );
    assert_eq!(
        inventory.quick_commands[3].1,
        "hpc-compose shell --job-id 7 --service api"
    );
    assert!(
        inventory
            .quick_commands
            .iter()
            .all(|(_, cmd)| !cmd.contains("--yes"))
    );
}

#[cfg(unix)]
#[test]
fn archive_inventory_stays_inside_the_archive_and_never_shows_absolute_paths() {
    let tmp = tempfile::tempdir().unwrap();
    let archive = tmp.path().join("bundle");
    fs::create_dir_all(&archive).unwrap();
    let record = write_job(&archive);
    // A log that escapes the archive through a symlink must be dropped.
    let outside = tmp.path().join("home-secret.log");
    fs::write(&outside, "ERROR secret\n").unwrap();
    let mut record = record;
    let escape = archive.join(".hpc-compose/7/logs/escape.log");
    std::os::unix::fs::symlink(&outside, &escape).unwrap();
    record.service_logs.insert("escape".to_string(), escape);

    let canonical = fs::canonicalize(&archive).unwrap();
    let inventory = build_job_files_inventory(&record, Some(&canonical), Some("./bundle"));
    assert!(
        inventory
            .entries
            .iter()
            .all(|e| !e.relative_path.starts_with('/') && !e.relative_path.contains("home-secret")),
        "{:#?}",
        inventory.entries
    );
    assert!(!inventory.entries.iter().any(|e| e.label == "escape"));
    assert_eq!(
        entry(&inventory, "log", "api").cli_command.as_deref(),
        Some("hpc-compose logs --archive-root ./bundle --job-id 7 --service api --lines 200")
    );
    assert_eq!(
        entry(&inventory, "log", "batch").cli_command.as_deref(),
        Some("tail -n 200 ./bundle/.hpc-compose/7/logs/hpc-compose-7.out")
    );
    assert_eq!(
        entry(&inventory, "bundle", "results · 2 files").cli_command,
        None
    );
    let labels: Vec<&str> = inventory
        .quick_commands
        .iter()
        .map(|(label, _)| label.as_str())
        .collect();
    assert_eq!(
        labels,
        vec!["View logs", "Verify archive", "Telemetry stats"]
    );
    assert!(
        inventory
            .quick_commands
            .iter()
            .all(|(_, cmd)| !cmd.contains(&tmp.path().to_string_lossy().to_string()))
    );
}

#[test]
fn log_tail_scan_counts_errors_and_warnings_in_one_pass() {
    let tmp = tempfile::tempdir().unwrap();
    let log = tmp.path().join("service.log");
    fs::write(
        &log,
        "INFO start\n\x1b[33mWARNING\x1b[0m slow disk\nlevel=warn retry 1\nERROR boom\n\
         a forewarned line stays quiet\nwarn: again\npanic: gone\n",
    )
    .unwrap();
    assert_eq!(
        count_log_lines_by_severity(&log),
        Some(LogLineCounts {
            errors: 2,
            warnings: 3
        })
    );
    // A line with both tokens counts once, as an error.
    fs::write(&log, "warning: recovered from error\n").unwrap();
    assert_eq!(
        count_log_lines_by_severity(&log),
        Some(LogLineCounts {
            errors: 1,
            warnings: 0
        })
    );
    assert_eq!(
        count_log_lines_by_severity(&tmp.path().join("absent.log")),
        None
    );
}

/// Writes an artifact manifest and payload for job 7 under `root`:
/// `bundles` maps each bundle name to its copied paths, `files` are the
/// collected files.
fn write_artifacts(root: &Path, bundles: &[(&str, &[&str])], files: &[String]) {
    let artifacts = root.join(".hpc-compose/7/artifacts");
    let payload = artifacts.join("payload");
    for file in files {
        let path = payload.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, "x").unwrap();
    }
    let bundles: serde_json::Map<String, serde_json::Value> = bundles
        .iter()
        .map(|(name, copied)| {
            (
                name.to_string(),
                serde_json::json!({ "copied_relative_paths": copied }),
            )
        })
        .collect();
    let digests: serde_json::Map<String, serde_json::Value> = files
        .iter()
        .map(|file| (file.clone(), serde_json::Value::Null))
        .collect();
    let manifest = serde_json::json!({
        "schema_version": 4,
        "job_id": "7",
        "collect_policy": "always",
        "collected_at": "2026-12-01T00:00:00Z",
        "job_outcome": "success",
        "copied_relative_paths": files,
        "bundles": bundles,
        "file_digests": digests
    });
    fs::write(artifacts.join("manifest.json"), manifest.to_string()).unwrap();
}

fn artifact_rows(inventory: &JobFilesInventory) -> Vec<(&str, &str, Option<&str>)> {
    inventory
        .entries
        .iter()
        .map(|e| (e.kind, e.label.as_str(), e.bundle.as_deref()))
        .collect()
}

#[test]
fn artifact_files_follow_the_first_bundle_that_names_them() {
    let tmp = tempfile::tempdir().unwrap();
    let files: Vec<String> = [
        "ckpt-old/x.bin",
        "ckpt/a.bin",
        "ckpt/shared.bin",
        "eval/metrics.json",
        "loose.txt",
    ]
    .map(str::to_string)
    .to_vec();
    write_artifacts(
        tmp.path(),
        &[
            // A copied directory owns everything below it.
            ("checkpoints", &["ckpt"]),
            // `ckpt/shared.bin` is also named here; the first bundle wins.
            ("default", &["eval/metrics.json", "ckpt/shared.bin"]),
        ],
        &files,
    );
    let inventory = build_job_files_inventory(&record_in(tmp.path()), None, None);
    assert_eq!(
        artifact_rows(&inventory),
        [
            ("bundle", "checkpoints · 2 files", Some("checkpoints")),
            ("artifact", "ckpt/a.bin", Some("checkpoints")),
            ("artifact", "ckpt/shared.bin", Some("checkpoints")),
            ("bundle", "default · 2 files", Some("default")),
            ("artifact", "eval/metrics.json", Some("default")),
            // `ckpt-old` only shares a name prefix with `ckpt`.
            ("artifact", "ckpt-old/x.bin", None),
            ("artifact", "loose.txt", None),
        ]
    );
    assert_eq!(inventory.omitted_artifact_files, 0);
}

#[test]
fn artifact_file_cap_applies_in_bundle_order_and_counts_the_rest() {
    let tmp = tempfile::tempdir().unwrap();
    let mut files: Vec<String> = Vec::new();
    for index in 0..40 {
        files.push(format!("b/file-{index:02}.bin"));
        files.push(format!("a/file-{index:02}.bin"));
    }
    // By name the manifest lists these first; bundle order moves the
    // files no bundle names to the end.
    files.extend((0..5).map(|index| format!("0-loose-{index}.txt")));
    write_artifacts(tmp.path(), &[("a", &["a"]), ("b", &["b"])], &files);

    let inventory = build_job_files_inventory(&record_in(tmp.path()), None, None);
    let rows = artifact_rows(&inventory);
    assert_eq!(rows.len(), 2 + MAX_ARTIFACT_FILES);
    assert_eq!(rows[0], ("bundle", "a · 40 files", Some("a")));
    assert!(
        rows[1..41]
            .iter()
            .all(|(kind, label, bundle)| *kind == "artifact"
                && label.starts_with("a/")
                && *bundle == Some("a")),
        "{rows:?}"
    );
    assert_eq!(rows[41], ("bundle", "b · 40 files", Some("b")));
    assert!(
        rows[42..]
            .iter()
            .all(|(kind, label, bundle)| *kind == "artifact"
                && label.starts_with("b/")
                && *bundle == Some("b")),
        "{rows:?}"
    );
    assert_eq!(rows[42].1, "b/file-00.bin");
    assert_eq!(rows[65].1, "b/file-23.bin");
    // 16 files of bundle `b` and the 5 loose files are not listed.
    assert_eq!(inventory.omitted_artifact_files, 21);
}

#[test]
fn custom_formatter_controls_every_hpc_compose_command() {
    let tmp = tempfile::tempdir().unwrap();
    let record = write_job(tmp.path());
    let format = |sub: &str, extra: &[String]| {
        format!(
            "hpc-compose {sub} --remote=me@login --job-id 7 {}",
            extra.join(" ")
        )
        .trim_end()
        .to_string()
    };
    let inventory = build_job_files_inventory_with(&record, None, None, &format);
    assert!(
        inventory
            .quick_commands
            .iter()
            .all(|(_, cmd)| cmd.contains("--remote=me@login"))
    );
    assert!(
        entry(&inventory, "log", "api")
            .cli_command
            .as_deref()
            .is_some_and(|cmd| cmd.contains("--remote=me@login"))
    );
}

#[test]
fn missing_job_tree_yields_only_quick_commands() {
    let tmp = tempfile::tempdir().unwrap();
    let record = record_in(tmp.path());
    let inventory = build_job_files_inventory(&record, None, None);
    assert!(inventory.entries.is_empty());
    assert_eq!(inventory.quick_commands[0].0, "View logs");
}

#[test]
fn payload_children_reject_traversal_and_severity_matches_word_starts() {
    let payload = Path::new("/p");
    assert!(payload_child(payload, "../x").is_none());
    assert!(payload_child(payload, "/etc/passwd").is_none());
    assert!(payload_child(payload, "").is_none());
    assert_eq!(payload_child(payload, "a/b"), Some(PathBuf::from("/p/a/b")));

    assert_eq!(log_severity("[ERROR] boom"), Some(LogSeverity::Error));
    assert_eq!(
        log_severity("thread 'main' panicked"),
        Some(LogSeverity::Error)
    );
    assert_eq!(log_severity("level=warn retrying"), Some(LogSeverity::Warn));
    assert_eq!(log_severity("terror is not a level"), None);
    assert_eq!(
        strip_ansi_sequences("\x1b[1;31mERROR\x1b[0m \x1b]8;;http://x\x07link\x1b]8;;\x1b\\"),
        "ERROR link"
    );
}

#[test]
fn tree_size_enforces_entry_budget_during_enumeration_and_flags_truncation() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("many");
    fs::create_dir_all(dir.join("empty")).unwrap();
    for index in 0..8 {
        fs::write(dir.join(format!("file-{index}.bin")), "abcd").unwrap();
    }

    // Exact budget: root + 8 files + 1 empty subdir = 10 entries -> not truncated.
    let mut exact = 10;
    let (bytes, files, truncated) = tree_size_bounded(&dir, &mut exact);
    assert_eq!((bytes, files, truncated), (32, 8, false));
    assert_eq!(exact, 0);

    // Smaller budget stops mid-directory without buffering remaining children.
    let mut tight = 4;
    let (bytes, files, truncated) = tree_size_bounded(&dir, &mut tight);
    assert!(truncated);
    assert_eq!(tight, 0);
    assert!(files <= 3, "files={files}");
    assert_eq!(bytes, files as u64 * 4);

    // Zero budget immediately flags truncation without touching disk.
    let mut zero = 0;
    assert_eq!(tree_size_bounded(&dir, &mut zero), (0, 0, true));

    // Bundle inventory surfaces `truncated = true` and marks the bundle count as a lower bound.
    let job_tmp = tempfile::tempdir().unwrap();
    let artifact_files: Vec<String> = (0..5)
        .map(|index| format!("results/f{index}.txt"))
        .collect();
    write_artifacts(
        job_tmp.path(),
        &[("results", &["results"])],
        &artifact_files,
    );
    let record = record_in(job_tmp.path());
    let scope = PathScope::new(&record, None, None);
    let format = |sub: &str, extra: &[String]| format!("{sub} {}", extra.join(" "));
    let mut entries = Vec::new();
    let (omitted, truncated) =
        push_artifact_entries_with_walk_limit(&record, &scope, &format, &mut entries, 3);
    assert_eq!(omitted, 0);
    assert!(truncated);
    assert_eq!(entries[0].kind, "bundle");
    assert_eq!(entries[0].label, "results · 2+ files");

    // Normal full walk leaves `truncated = false`.
    let normal = build_job_files_inventory(&record, None, None);
    assert!(!normal.truncated);
    assert_eq!(normal.entries[0].label, "results · 5 files");
}

#[test]
fn telemetry_inventory_includes_all_standard_metrics_files_including_slurm_and_gpu_processes() {
    let tmp = tempfile::tempdir().unwrap();
    let record = record_in(tmp.path());
    let metrics_dir = tmp.path().join(".hpc-compose/7/metrics");
    fs::create_dir_all(&metrics_dir).unwrap();
    for file in MetricsFile::ALL {
        fs::write(file.path_in(&metrics_dir), "{}\n").unwrap();
    }
    let inventory = build_job_files_inventory(&record, None, None);
    let labels: Vec<&str> = inventory
        .entries
        .iter()
        .filter(|e| e.kind == "telemetry")
        .map(|e| e.label.as_str())
        .collect();
    assert_eq!(
        labels,
        vec![
            "gpu.jsonl",
            "gpu_processes.jsonl",
            "cpu.jsonl",
            "slurm.jsonl",
            "coverage.jsonl",
            "meta.json",
        ]
    );
}

#[test]
fn failure_line_and_likely_cause_classifiers_handle_exceptions_zero_errors_and_signals() {
    assert!(line_looks_like_failure_cause("FATAL: disk full"));
    assert!(line_looks_like_failure_cause(
        "torch.OutOfMemoryError: CUDA out of memory"
    ));
    assert!(!line_looks_like_failure_cause("finished with 0 errors"));
    assert!(!line_looks_like_failure_cause("errors=0 warnings=0"));
    assert_eq!(
        best_failure_log_line(&[
            "Traceback (most recent call last):".to_string(),
            "ValueError: bad batch size".to_string(),
        ]),
        Some("ValueError: bad batch size")
    );
    assert_eq!(
        best_failure_log_line(&["Traceback (most recent call last):".to_string()]),
        Some("Traceback (most recent call last):")
    );
    assert_eq!(
        likely_failure_cause(
            "FAILED",
            Some(1),
            None,
            Some("CUDA out of memory"),
            Some("train")
        )
        .as_deref(),
        Some("GPU out of memory")
    );
    assert_eq!(
        likely_failure_cause("OUT_OF_MEMORY", None, None, None, None).as_deref(),
        Some("host out of memory (Slurm OUT_OF_MEMORY)")
    );
    assert_eq!(
        likely_failure_cause("TIMEOUT", None, None, None, None).as_deref(),
        Some("walltime limit reached")
    );
    assert_eq!(
        likely_failure_cause("NODE_FAIL", None, None, None, None).as_deref(),
        Some("node failure")
    );
    assert_eq!(
        likely_failure_cause("PREEMPTED", None, None, None, None).as_deref(),
        Some("preempted by the scheduler")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(137), None, None, None).as_deref(),
        Some("killed by SIGKILL (often out of memory)")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(139), None, None, None).as_deref(),
        Some("segmentation fault (SIGSEGV)")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(143), None, None, None).as_deref(),
        Some("terminated by SIGTERM")
    );
    assert_eq!(
        likely_failure_cause("CANCELLED", None, None, None, None).as_deref(),
        Some("cancelled")
    );
    assert_eq!(
        likely_failure_cause("FAILED", None, None, Some("Traceback:"), Some("api")).as_deref(),
        Some("Python exception in api")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(2), None, None, Some("api")).as_deref(),
        Some("api exited with code 2")
    );
    assert_eq!(
        likely_failure_cause("FAILED", Some(0), None, None, None),
        None
    );

    let tmp = tempfile::tempdir().expect("tmpdir");
    let log = tmp.path().join("svc.log");
    fs::write(&log, "line1\n\x1b[31mERROR: boom\x1b[0m\n").expect("write log");
    assert_eq!(last_error_line(&log).as_deref(), Some("ERROR: boom"));
    assert!(read_tail_lines(&tmp.path().join("missing"), 64).is_empty());
    assert!(read_tail_lines(tmp.path(), 64).is_empty());
}
