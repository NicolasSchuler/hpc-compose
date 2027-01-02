use super::*;

#[cfg(unix)]
#[test]
fn scan_inventory_recursive_skips_unreadable_directories() {
    use std::os::unix::fs::PermissionsExt;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let readable = tmpdir.path().join("readable");
    let blocked = tmpdir.path().join("blocked");
    fs::create_dir_all(&readable).expect("readable");
    fs::create_dir_all(&blocked).expect("blocked");
    let compose = readable.join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let rec = tracked_record(&compose, "7002", 100, "main");
    write_submission_record(&rec).expect("write rec");

    fs::set_permissions(&blocked, fs::Permissions::from_mode(0o000)).expect("chmod 000");
    let result = scan_job_inventory(tmpdir.path(), false);
    // Restore permissions so tempdir cleanup always succeeds.
    let _ = fs::set_permissions(&blocked, fs::Permissions::from_mode(0o755));

    let scan = result.expect("scan must skip unreadable dirs instead of failing");
    assert!(
        scan.jobs.iter().any(|entry| entry.job_id == "7002"),
        "readable job must still be discovered: {:?}",
        scan.jobs
    );
}

#[test]
fn inventory_marks_latest_independently_for_sibling_compose_files_sharing_metadata_root() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let train = tmpdir.path().join("train.yaml");
    let eval = tmpdir.path().join("eval.yaml");
    fs::write(&train, "services: {}\n").expect("train.yaml");
    fs::write(&eval, "services: {}\n").expect("eval.yaml");

    for rec in [
        tracked_record(&train, "100", 10, "main"),
        tracked_record(&train, "101", 20, "main"),
        tracked_record(&eval, "200", 15, "main"),
        tracked_record(&eval, "201", 25, "main"),
        tracked_record(&train, "300", 12, "run"),
    ] {
        write_submission_record(&rec).expect("write rec");
    }

    let metadata_root = metadata_root_for(&train);
    let entries = build_inventory_entries_for_metadata_root(&metadata_root, None, false, 100)
        .expect("inventory entries");
    let is_latest = |job_id: &str| {
        entries
            .iter()
            .find(|entry| entry.job_id == job_id)
            .unwrap_or_else(|| panic!("missing job {job_id}"))
            .is_latest
    };

    assert!(!is_latest("100"));
    assert!(is_latest("101"));
    assert!(!is_latest("200"));
    assert!(is_latest("201"));
    assert!(is_latest("300"));
}

#[cfg(unix)]
#[test]
fn latest_or_attempt_child_bounded_returns_outside_sentinel_for_escaping_attempt_symlink() {
    use std::os::unix::fs::symlink;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let archive = tmpdir.path().join("archive");
    let outside = tmpdir.path().join("outside-secret.json");
    fs::write(&outside, "{\"job_status\":\"COMPLETED\"}\n").expect("outside");

    let job_root = archive.join(".hpc-compose/8001");
    let attempt_dir = job_root.join("attempts/2");
    fs::create_dir_all(&attempt_dir).expect("attempt dir");
    symlink(&outside, attempt_dir.join("state.json")).expect("escaping attempt state");

    let resolved = latest_or_attempt_child_bounded(&job_root, Some(&archive), "state.json");
    assert_eq!(resolved, attempt_dir.join(".outside-archive-state.json"));
}

#[test]
fn portable_archive_records_are_skipped_by_workspace_scan_and_loaded_by_archive_root() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");

    // Real workspace tracked job.
    let project = tmpdir.path().join("project");
    fs::create_dir_all(&project).expect("project");
    let compose = project.join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let live = tracked_record(&compose, "1001", 100, "main");
    write_submission_record(&live).expect("write live");

    // Portable exported archive with relative paths + bundle-receipt.json + state.json.
    let archive = tmpdir.path().join("exported-bundle");
    let archive_jobs = archive.join(".hpc-compose/jobs");
    let archive_runtime = archive.join(".hpc-compose/9001");
    fs::create_dir_all(&archive_jobs).expect("archive jobs");
    fs::create_dir_all(&archive_runtime).expect("archive runtime");
    fs::write(archive.join("bundle-receipt.json"), "{}\n").expect("receipt");
    let mut portable = tracked_record(&compose, "9001", 200, "main");
    portable.compose_file = PathBuf::from("compose.yaml");
    portable.submit_dir = PathBuf::from(".");
    portable.script_path = PathBuf::from("hpc-compose.sbatch");
    portable.batch_log = PathBuf::from(".hpc-compose/logs/hpc-compose-9001.out");
    portable.config_snapshot_yaml =
        Some("name: portable-train\nslurm:\n  job_name: train-9001\n".into());
    portable.requested_walltime = Some(crate::job::model::RequestedWalltime {
        original: "01:00:00".into(),
        seconds: 3_600,
    });
    fs::write(
        archive_jobs.join("9001.json"),
        serde_json::to_string_pretty(&portable).expect("serialize portable"),
    )
    .expect("write portable");
    fs::write(
        archive_runtime.join("state.json"),
        r#"{"job_status":"COMPLETED","job_started_at":1000,"job_finished_at":1240}"#,
    )
    .expect("write archive state");

    // Workspace scan must discover only the real tracked job (skipping portable archive).
    let workspace = scan_job_inventory(tmpdir.path(), false).expect("workspace scan");
    let workspace_ids: Vec<&str> = workspace.jobs.iter().map(|j| j.job_id.as_str()).collect();
    assert_eq!(workspace_ids, vec!["1001"]);

    // Explicit archive scan reads the portable archive cleanly with local metadata.
    let archived =
        scan_job_inventory_from_archive_root(&archive, false).expect("archive root scan");
    assert_eq!(archived.jobs.len(), 1);
    let entry = &archived.jobs[0];
    assert_eq!(entry.job_id, "9001");
    assert_eq!(entry.display_name.as_deref(), Some("train-9001"));
    assert_eq!(entry.scheduler_state.as_deref(), Some("COMPLETED"));
    assert_eq!(entry.scheduler_terminal, Some(true));
    assert_eq!(entry.wall_elapsed_seconds, Some(240));
    assert_eq!(entry.wall_limit_seconds, Some(3_600));
}

#[test]
fn workspace_scan_enforces_depth_cap_prunes_heavy_dirs_and_honors_gitignore() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join(".git")).expect("git root");
    fs::write(tmpdir.path().join(".gitignore"), "ignored_runs/\n").expect("gitignore");

    let seed = |rel_dir: &str, job_id: &str| {
        let dir = tmpdir.path().join(rel_dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let compose = dir.join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let rec = tracked_record(&compose, job_id, 50, "main");
        write_submission_record(&rec).expect("write rec");
    };

    // Shallow normal project (depth 1) -> discovered.
    seed("project-ok", "100");
    // Depth 4 boundary -> discovered.
    seed("d1/d2/d3/d4", "104");
    // Deeper than MAX_SCAN_DEPTH (depth 5) -> pruned.
    seed("d1/d2/d3/d4/d5", "105");
    // Heavy data/artifact/output directories -> pruned.
    seed("datasets/exp", "201");
    seed("checkpoints/run1", "202");
    seed("outputs/exp", "203");
    seed("wandb/run1", "204");
    seed(".cache/exp", "205");
    seed(".build/exp", "206");
    seed("paper/figs", "207");
    // .gitignore'd directory -> pruned.
    seed("ignored_runs/exp", "208");

    let scan = scan_job_inventory(tmpdir.path(), false).expect("scan");
    let ids: BTreeSet<&str> = scan.jobs.iter().map(|j| j.job_id.as_str()).collect();
    assert!(
        ids.contains("100"),
        "shallow project must be found: {ids:?}"
    );
    assert!(
        ids.contains("104"),
        "depth-4 project must be found: {ids:?}"
    );
    for pruned in [
        "105", "201", "202", "203", "204", "205", "206", "207", "208",
    ] {
        assert!(
            !ids.contains(pruned),
            "job {pruned} in pruned/deep dir must not be scanned: {ids:?}"
        );
    }

    // Unrooted cwd (no .git ancestor) also caps traversal depth.
    let unrooted = tempfile::tempdir().expect("unrooted");
    let deep_dir = unrooted.path().join("a/b/c/d/e/f");
    fs::create_dir_all(&deep_dir).expect("deep");
    let deep_compose = deep_dir.join("compose.yaml");
    fs::write(&deep_compose, "services: {}\n").expect("compose");
    write_submission_record(&tracked_record(&deep_compose, "999", 50, "main")).expect("write deep");
    let unrooted_scan = scan_job_inventory(unrooted.path(), false).expect("unrooted scan");
    assert!(
        unrooted_scan.jobs.is_empty(),
        "unrooted scan must respect depth cap: {:?}",
        unrooted_scan.jobs
    );
}

#[test]
fn fast_latest_record_uses_index_and_latest_pointer_and_explains_missing_compose() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    let sibling = tmp.path().join("other.yaml");
    let missing = tmp.path().join("nonexistent.yaml");

    // When no compose file exists and no metadata exists, do not
    // misadvise running `hpc-compose up`.
    let missing_err = load_latest_submission_record(&missing, Some(SubmissionKind::Main))
        .expect_err("missing compose");
    assert!(
        missing_err.to_string().contains("no compose file at "),
        "{missing_err:#}"
    );
    assert!(
        !missing_err.to_string().contains("hpc-compose up"),
        "{missing_err:#}"
    );

    fs::write(&compose, "services: {}\n").expect("compose");
    fs::write(&sibling, "services: {}\n").expect("sibling");
    for i in 1..=25u64 {
        let rec = tracked_record(&compose, &format!("{}", 1000 + i), i, "main");
        write_submission_record(&rec).expect("write record");
    }
    let sib = tracked_record(&sibling, "2001", 30, "main");
    write_submission_record(&sib).expect("write sibling");

    let meta_root = metadata_root_for(&compose);
    // Fast path 1: per-file index finds compose's newest even after sibling
    // overwrote directory-wide `latest.json`.
    let fast = fast_latest_record_for_primary(&meta_root, &compose, Some(SubmissionKind::Main))
        .expect("fast index hit for compose");
    assert_eq!(fast.job_id, "1025");

    // Fast path 2: deleting `latest-index.json` falls back to `latest.json`
    // for the sibling compose file without scanning all records.
    fs::remove_file(meta_root.join(LATEST_INDEX_FILE_NAME)).expect("remove index");
    let fast_sib = fast_latest_record_for_primary(&meta_root, &sibling, Some(SubmissionKind::Main))
        .expect("fast latest.json hit for sibling");
    assert_eq!(fast_sib.job_id, "2001");

    // And `latest_record_for_primary` still finds compose's newest via scan fallback.
    let via_fallback = load_submission_record(&compose, None).expect("fallback scan");
    assert_eq!(via_fallback.job_id, "1025");
}

#[test]
fn protection_scan_walks_heuristic_and_gitignored_dirs_and_errors_at_depth_cap() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmp.path().join(".git")).expect("git root");
    fs::write(tmp.path().join(".gitignore"), "ignored_runs/\n").expect("gitignore");

    let seed = |rel_dir: &str, job_id: &str| {
        let dir = tmp.path().join(rel_dir);
        fs::create_dir_all(&dir).expect("mkdir");
        let compose = dir.join("compose.yaml");
        fs::write(&compose, "services: {}\n").expect("compose");
        let rec = tracked_record(&compose, job_id, 50, "main");
        write_submission_record(&rec).expect("write rec");
        compose
    };

    let main_spec = seed("project", "100");
    seed("outputs/exp", "201");
    seed("paper/exp", "202");
    seed("wandb/exp", "203");
    seed("datasets/exp", "204");
    seed("checkpoints/exp", "205");
    seed("ignored_runs/exp", "206");
    seed("data-pipeline", "207");
    seed("database", "208");

    // Inventory scan keeps pruning exact heavy/ignored dirs, while
    // preserving legitimate project names such as `data-pipeline`/`database`.
    let inv = scan_job_inventory(tmp.path(), false).expect("inventory scan");
    let inv_ids: BTreeSet<&str> = inv.jobs.iter().map(|j| j.job_id.as_str()).collect();
    assert!(inv_ids.contains("100"));
    assert!(inv_ids.contains("207"), "data-pipeline must not be pruned");
    assert!(inv_ids.contains("208"), "database must not be pruned");
    for pruned in ["201", "202", "203", "204", "205", "206"] {
        assert!(
            !inv_ids.contains(pruned),
            "inventory should still prune {pruned}: {inv_ids:?}"
        );
    }

    // Protection scan must discover every tracked submission, including
    // those under heuristic and .gitignore'd directories.
    let protected_ids: BTreeSet<String> = scan_project_records(&main_spec)
        .expect("protection scan")
        .into_iter()
        .map(|rec| rec.job_id)
        .collect();
    for id in [
        "100", "201", "202", "203", "204", "205", "206", "207", "208",
    ] {
        assert!(
            protected_ids.contains(id),
            "protection scan missed {id}: {protected_ids:?}"
        );
    }

    // Reaching MAX_SCAN_DEPTH with a non-pruned deeper directory must fail
    // explicitly in Protection mode rather than silently truncating.
    fs::create_dir_all(tmp.path().join("d1/d2/d3/d4/d5")).expect("deep tree");
    let err = scan_project_records(&main_spec)
        .expect_err("protection scan must error instead of truncating at MAX_SCAN_DEPTH");
    assert!(
        err.to_string().contains("maximum directory depth"),
        "unexpected err: {err:#}"
    );
}

#[test]
fn latest_index_rebuilds_all_kinds_so_kind_agnostic_lookup_never_returns_older_run() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");

    // Seed a newer Main record, then delete `latest-index.json` to simulate
    // a pre-existing `.hpc-compose/` directory created before the index.
    let main_rec = tracked_record(&compose, "5001", 200, "main");
    write_submission_record(&main_rec).expect("write main");
    let meta_root = metadata_root_for(&compose);
    fs::remove_file(meta_root.join(LATEST_INDEX_FILE_NAME)).expect("remove index");

    // Writing an older Run record must rebuild a complete index spanning
    // Main + Run + Notebook instead of seeding a Run-only partial index.
    let run_rec = tracked_record(&compose, "5002", 100, "run");
    write_submission_record(&run_rec).expect("write run");

    let fast_any =
        fast_latest_record_for_primary(&meta_root, &compose, None).expect("complete index hit");
    assert_eq!(fast_any.job_id, "5001");
    assert_eq!(fast_any.kind, SubmissionKind::Main);

    let loaded = load_submission_record(&compose, None).expect("load latest");
    assert_eq!(loaded.job_id, "5001");

    // A hand-written legacy/incomplete index without `complete: true` must
    // never fool `fast_latest_record_for_primary(..., None)`.
    let jobs_dir = meta_root.join(tracked_paths::JOBS_DIR_NAME);
    let (secs, nanos) = path_mtime_stamp(&jobs_dir).expect("mtime");
    write_json(
        &meta_root.join(LATEST_INDEX_FILE_NAME),
        &serde_json::json!({
            "schema_version": LATEST_INDEX_SCHEMA_VERSION,
            "jobs_dir_mtime_secs": secs,
            "jobs_dir_mtime_nanos": nanos,
            "entries": { "run:compose.yaml": "5002" }
        }),
    )
    .expect("write partial legacy index");
    assert!(
        fast_latest_record_for_primary(&meta_root, &compose, None).is_none(),
        "incomplete legacy index must be ignored"
    );
    assert_eq!(
        load_submission_record(&compose, None)
            .expect("scan fallback")
            .job_id,
        "5001"
    );
}

#[test]
fn custom_runtime_root_with_stray_state_file_persists_under_per_job_child_and_preserves_flat_archives()
 {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let custom_runtime = tmp.path().join("shared-runtime");
    fs::create_dir_all(&custom_runtime).expect("runtime root");
    // Stray state.json/metrics directly in custom runtime_root (no record.json).
    fs::write(
        custom_runtime.join(tracked_paths::STATE_FILE_NAME),
        "{\"job_status\":\"COMPLETED\"}\n",
    )
    .expect("stray state");
    fs::create_dir_all(custom_runtime.join(tracked_paths::METRICS_DIR_NAME))
        .expect("stray metrics");

    let mut live = tracked_record(&compose, "77701", 300, "main");
    live.runtime_root = Some(custom_runtime.clone());
    assert_eq!(
        runtime_job_root_for_record(&live),
        custom_runtime.join("77701")
    );
    write_submission_record(&live)
        .expect("live write with stray files in custom runtime_root must succeed");
    remove_submission_record(&live).expect("live removal must not delete custom runtime_root");
    assert!(
        custom_runtime.is_dir(),
        "removal must never delete the shared runtime_root directory"
    );

    // Flat single-job archive (with `record.json` + `state.json`) still resolves flat.
    let archive_dir = tmp.path().join("flat-archive");
    fs::create_dir_all(&archive_dir).expect("archive");
    let mut archived = tracked_record(&archive_dir.join("compose.yaml"), "77702", 400, "main");
    archived.runtime_root = Some(archive_dir.clone());
    write_json(&archive_dir.join("record.json"), &archived).expect("archive record");
    fs::write(
        archive_dir.join(tracked_paths::STATE_FILE_NAME),
        "{\"job_status\":\"COMPLETED\"}\n",
    )
    .expect("archive state");
    assert_eq!(runtime_job_root_for_record(&archived), archive_dir);
}

#[test]
fn archive_root_scan_find_rebase_and_validation_cover_corrupt_duplicates_symlinks_and_flat_dirs() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let outside = tempfile::tempdir().expect("outside");

    // canonical_archive_root: missing path & regular file rejected; dir accepted
    assert!(canonical_archive_root(&tmp.path().join("missing")).is_err());
    let plain_file = tmp.path().join("file.txt");
    fs::write(&plain_file, b"hi").expect("file");
    assert!(canonical_archive_root(&plain_file).is_err());

    // Build multi-layout archive root with:
    // - .hpc-compose/jobs/101.json (valid, submitted_at=100)
    // - .hpc-compose/jobs/corrupt.json (corrupt JSON -> skipped)
    // - jobs/101.json (duplicate job_id -> deduped)
    // - jobs/102.json (valid, submitted_at=300)
    // - sub103/record.json (valid, submitted_at=200)
    // - sub_bad/record.json (corrupt JSON -> skipped)
    let archive = tmp.path().join("archive");
    let meta_jobs = archive.join(".hpc-compose/jobs");
    let direct_jobs = archive.join("jobs");
    let sub103 = archive.join("sub103");
    let sub_bad = archive.join("sub_bad");
    fs::create_dir_all(&meta_jobs).expect("meta_jobs");
    fs::create_dir_all(&direct_jobs).expect("direct_jobs");
    fs::create_dir_all(&sub103).expect("sub103");
    fs::create_dir_all(&sub_bad).expect("sub_bad");

    let r101 = tracked_record(&archive.join("compose.yaml"), "101", 100, "main");
    let r102 = tracked_record(&archive.join("compose.yaml"), "102", 300, "main");
    let mut r103 = tracked_record(&archive.join("compose.yaml"), "103", 200, "main");
    r103.service_logs
        .insert("api".into(), PathBuf::from("/orig/logs/api.log"));
    r103.batch_log = PathBuf::from("/orig/hpc-compose-103.out");

    write_json(&meta_jobs.join("101.json"), &r101).expect("w101");
    fs::write(meta_jobs.join("corrupt.json"), "{bad json").expect("corrupt");
    write_json(&direct_jobs.join("101.json"), &r101).expect("dup101");
    write_json(&direct_jobs.join("102.json"), &r102).expect("w102");
    write_json(&sub103.join("record.json"), &r103).expect("w103");
    fs::write(sub_bad.join("record.json"), "{bad json").expect("corrupt sub");

    #[cfg(unix)]
    {
        let outside_sub = outside.path().join("escaped");
        fs::create_dir_all(&outside_sub).expect("outside_sub");
        write_json(&outside_sub.join("record.json"), &r101).expect("outside rec");
        std::os::unix::fs::symlink(&outside_sub, archive.join("escaped_sub")).expect("symlink sub");
    }

    let canonical = canonical_archive_root(&archive).expect("canonical");

    // read_validated_archive_record: mismatched expected_job_id, dir instead of file, escaping symlink
    let err = read_validated_archive_record(&canonical, &meta_jobs.join("101.json"), Some("999"))
        .expect_err("mismatched job_id must fail");
    assert!(
        format!("{err:#}").contains("not requested job '999'"),
        "{err:#}"
    );
    assert!(read_validated_archive_record(&canonical, &sub103, None).is_err());
    #[cfg(unix)]
    {
        let outside_rec = outside.path().join("escape.json");
        write_json(&outside_rec, &r101).expect("outside rec");
        let sym_rec = meta_jobs.join("escape_sym.json");
        std::os::unix::fs::symlink(&outside_rec, &sym_rec).expect("sym rec");
        assert!(read_validated_archive_record(&canonical, &sym_rec, None).is_err());
    }

    // scan_submission_records_from_archive_root skips corrupt, escaping symlinks, and dedupes 101
    let scanned = scan_submission_records_from_archive_root(&archive).expect("scan archive");
    let ids: BTreeSet<String> = scanned.iter().map(|r| r.job_id.clone()).collect();
    assert_eq!(
        ids,
        BTreeSet::from(["101".to_string(), "102".to_string(), "103".to_string()])
    );

    // find_archive_record(None) sorts by submitted_at descending -> picks 102 (submitted_at=300)
    let (_, newest) = find_archive_record(&canonical, None).expect("find newest");
    assert_eq!(newest.job_id, "102");

    // find_archive_record(Some("missing")) fails
    assert!(find_archive_record(&canonical, Some("missing")).is_err());

    // load_submission_records_from_archive_root loads multiple requested IDs
    let multi = load_submission_records_from_archive_root(
        &archive,
        &["101".to_string(), "102".to_string()],
    )
    .expect("load multi");
    assert_eq!(multi.len(), 2);

    // archive_record_path_for_entry resolves each layout and falls back to .hpc-compose/jobs/<id>.json
    assert_eq!(
        archive_record_path_for_entry(&canonical, "101"),
        canonical.join(".hpc-compose/jobs/101.json")
    );
    assert_eq!(
        archive_record_path_for_entry(&canonical, "102"),
        canonical.join("jobs/102.json")
    );
    assert_eq!(
        archive_record_path_for_entry(&canonical, "999"),
        canonical.join(".hpc-compose/jobs/999.json")
    );

    // Flat single-job archive dir (record.json + state.json at root)
    let flat = tmp.path().join("flat");
    fs::create_dir_all(&flat).expect("mkdir flat");
    assert!(!is_flat_single_job_archive_dir(&flat));
    let r_flat = tracked_record(&flat.join("compose.yaml"), "201", 500, "main");
    write_json(&flat.join("record.json"), &r_flat).expect("flat record");
    assert!(!is_flat_single_job_archive_dir(&flat));
    fs::write(flat.join(tracked_paths::STATE_FILE_NAME), "{}").expect("flat state");
    assert!(is_flat_single_job_archive_dir(&flat));

    let flat_canon = canonical_archive_root(&flat).expect("flat canon");
    assert_eq!(
        archive_record_path_for_entry(&flat_canon, "201"),
        flat_canon.join("record.json")
    );
    // find_archive_record with non-matching job_id against flat record.json fails
    assert!(find_archive_record(&flat_canon, Some("other")).is_err());
    let (flat_rec_path, flat_rec) =
        find_archive_record(&flat_canon, Some("201")).expect("find flat 201");
    let rebased_flat =
        rebase_archive_record(&flat_canon, &flat_rec_path, flat_rec).expect("rebase flat");
    assert_eq!(
        rebased_flat.runtime_root.as_deref(),
        Some(flat_canon.as_path())
    );

    // scan_submission_records_from_archive_root falls back to flat single record
    let flat_scanned = scan_submission_records_from_archive_root(&flat).expect("scan flat");
    assert_eq!(flat_scanned.len(), 1);
    assert_eq!(flat_scanned[0].job_id, "201");

    // Empty archive dir fails find_archive_record
    let empty_arch = tmp.path().join("empty-arch");
    fs::create_dir_all(&empty_arch).expect("empty arch");
    let empty_canon = canonical_archive_root(&empty_arch).expect("empty canon");
    assert!(find_archive_record(&empty_canon, None).is_err());
}

#[test]
fn latest_index_handles_corrupt_index_run_notebook_fast_paths_stale_fallback_and_older_writes() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let meta = metadata_root_for(&compose);

    // Write newer main (200), then older main (100): older write must NOT clobber newer in index
    let newer = tracked_record(&compose, "302", 200, "main");
    let older = tracked_record(&compose, "301", 100, "main");
    write_submission_record(&newer).expect("write newer");
    write_submission_record(&older).expect("write older");
    let fast_main = fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Main))
        .expect("fast main");
    assert_eq!(fast_main.job_id, "302");

    // Run and Notebook fast paths via index
    let run_rec = tracked_record(&compose, "303", 250, "run");
    let nb_rec = tracked_record(&compose, "304", 260, "notebook");
    write_submission_record(&run_rec).expect("write run");
    write_submission_record(&nb_rec).expect("write nb");
    assert_eq!(
        fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Run))
            .expect("fast run")
            .job_id,
        "303"
    );
    assert_eq!(
        fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Notebook))
            .expect("fast notebook")
            .job_id,
        "304"
    );
    assert_eq!(
        fast_latest_record_for_primary(&meta, &compose, None)
            .expect("fast any")
            .job_id,
        "304"
    );

    // Corrupt index file falls back to latest*.json pointer on read when fresh,
    // and returns None (falling back to full scan) when latest*.json is older than jobs/
    let index_path = meta.join(LATEST_INDEX_FILE_NAME);
    fs::write(&index_path, "{corrupt json").expect("corrupt index");
    let recovered_nb =
        fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Notebook));
    assert_eq!(recovered_nb.map(|r| r.job_id), Some("304".to_string()));
    // latest-run.json was written before 304.json updated jobs/ mtime, so fast-path skips it
    // and latest_record_for_primary recovers via full scan.
    let scanned_run = latest_record_for_primary(&compose, Some(SubmissionKind::Run))
        .expect("scan run")
        .expect("some run");
    assert_eq!(scanned_run.job_id, "303");
    // update_latest_index_for_written_record with mismatched pre_write mtime rebuilds index completely
    let newer_run = tracked_record(&compose, "305", 300, "run");
    write_json(&meta.join("jobs/305.json"), &newer_run).expect("raw write 305");
    update_latest_index_for_written_record(&meta, &newer_run, Some((0, 0)));
    assert_eq!(
        fast_latest_record_for_primary(&meta, &compose, Some(SubmissionKind::Run))
            .expect("rebuilt run")
            .job_id,
        "305"
    );

    // rebuild_complete_latest_index_locked with empty slice removes stale index file
    assert!(index_path.is_file());
    rebuild_complete_latest_index_locked(&meta, &[]);
    assert!(!index_path.exists());
}

#[test]
fn wildcard_segment_matches_and_scan_mode_and_validate_direct_job_child_cover_edge_cases() {
    // wildcard_segment_matches: exact, prefix, suffix, a**b, multi-wildcard
    assert!(wildcard_segment_matches("exact", "exact"));
    assert!(!wildcard_segment_matches("exact", "other"));
    assert!(wildcard_segment_matches("pre*", "prefix_ok"));
    assert!(!wildcard_segment_matches("pre*", "nope"));
    assert!(wildcard_segment_matches("*suf", "my_suf"));
    assert!(!wildcard_segment_matches("*suf", "my_suf_x"));
    assert!(wildcard_segment_matches("a**b", "ab"));
    assert!(wildcard_segment_matches("a**b", "a_mid_b"));
    assert!(!wildcard_segment_matches("a**b", "a_mid_c"));
    assert!(wildcard_segment_matches("a*b*c*d", "a1b2c3d"));
    assert!(!wildcard_segment_matches("a*b*c*d", "a1x2c3d"));

    // scan_job_records_with_paths: dir & symlink under Protection vs Inventory
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let meta = metadata_root_for(&compose);
    let jobs = meta.join(tracked_paths::JOBS_DIR_NAME);
    fs::create_dir_all(&jobs).expect("mkdir jobs");
    fs::create_dir_all(jobs.join("dir_as_record.json")).expect("dir.json");
    #[cfg(unix)]
    {
        let target = tmp.path().join("real.json");
        fs::write(&target, "{}").expect("target");
        std::os::unix::fs::symlink(&target, jobs.join("sym_as_record.json")).expect("sym.json");
    }
    let inv = scan_job_records_with_paths(&meta, ScanMode::Inventory).expect("inv ok");
    assert!(inv.records.is_empty());
    assert!(!inv.unreadable.is_empty());
    assert!(scan_job_records_with_paths(&meta, ScanMode::Protection).is_err());

    // validate_direct_job_child
    let rec_path = tmp.path().join("record.json");
    let parent = tmp.path().join("runtime");
    validate_direct_job_child("runtime", &parent.join("42"), &parent, "42", &rec_path)
        .expect("direct child ok");
    assert!(
        validate_direct_job_child("runtime", Path::new("rel/42"), &parent, "42", &rec_path)
            .is_err()
    );
    assert!(
        validate_direct_job_child(
            "runtime",
            &parent.join("42"),
            Path::new("rel"),
            "42",
            &rec_path
        )
        .is_err()
    );
    assert!(
        validate_direct_job_child("runtime", &parent.join("sub/42"), &parent, "42", &rec_path)
            .is_err()
    );
    assert!(
        validate_direct_job_child("runtime", &parent.join("99"), &parent, "42", &rec_path).is_err()
    );
}

#[test]
fn inventory_helpers_protected_images_repo_lookup_and_display_name_extraction() {
    // derive_local_inventory_status
    assert_eq!(derive_local_inventory_status(None), (None, None, None));
    let completed = LocalStateBrief {
        job_status: Some("completed+ extra".into()),
        lifecycle: None,
        job_exit_code: None,
        job_started_at: Some(100),
        job_finished_at: Some(145),
    };
    assert_eq!(
        derive_local_inventory_status(Some(&completed)),
        (Some("COMPLETED".into()), Some(true), Some(45))
    );
    let exit_zero = LocalStateBrief {
        job_status: None,
        lifecycle: None,
        job_exit_code: Some(0),
        job_started_at: None,
        job_finished_at: None,
    };
    assert_eq!(
        derive_local_inventory_status(Some(&exit_zero)),
        (Some("COMPLETED".into()), Some(true), None)
    );
    let exit_fail = LocalStateBrief {
        job_status: None,
        lifecycle: None,
        job_exit_code: Some(2),
        job_started_at: None,
        job_finished_at: None,
    };
    assert_eq!(
        derive_local_inventory_status(Some(&exit_fail)),
        (Some("FAILED".into()), Some(true), None)
    );
    let running = LocalStateBrief {
        job_status: Some("running".into()),
        lifecycle: Some("active".into()),
        job_exit_code: None,
        job_started_at: Some(100),
        job_finished_at: None,
    };
    assert_eq!(
        derive_local_inventory_status(Some(&running)),
        (Some("RUNNING".into()), Some(false), None)
    );
    for (raw, expected_token) in [
        ("OOM", "OOM"),
        ("LAUNCH_FAILED", "LAUNCH_FAILED"),
        ("RECONFIG_FAIL", "RECONFIG_FAIL"),
        ("REVOKED", "REVOKED"),
        ("CANCELLED+ by 42", "CANCELLED"),
    ] {
        let terminal_brief = LocalStateBrief {
            job_status: Some(raw.into()),
            lifecycle: None,
            job_exit_code: None,
            job_started_at: None,
            job_finished_at: None,
        };
        assert_eq!(
            derive_local_inventory_status(Some(&terminal_brief)),
            (Some(expected_token.into()), Some(true), None),
            "expected {raw:?} to classify as terminal via JobState::parse"
        );
    }

    // compare_records: orders by submitted_at then job_id
    let mk_inv = |job_id: &str, submitted_at: u64| JobInventoryEntry {
        compose_file: PathBuf::from("/tmp/compose.yaml"),
        compose_metadata_root: PathBuf::from("/tmp/.hpc-compose"),
        job_id: job_id.to_string(),
        kind: SubmissionKind::Main,
        is_latest: false,
        submitted_at,
        age_seconds: 0,
        submit_dir: PathBuf::from("/tmp"),
        record_path: PathBuf::from("/tmp/.hpc-compose/jobs/1.json"),
        runtime_job_root: PathBuf::from("/tmp/.hpc-compose/1"),
        runtime_job_root_present: false,
        legacy_runtime_job_root: PathBuf::from("/tmp/.hpc-compose/1"),
        legacy_runtime_job_root_present: false,
        runtime_cache_dir: PathBuf::from("/tmp/cache"),
        runtime_cache_dir_present: false,
        batch_log: PathBuf::from("/tmp/out"),
        batch_log_managed: false,
        disk_usage_bytes: None,
        archived_script_path: None,
        lineage: None,
        scheduler_state: None,
        scheduler_terminal: None,
        attention: None,
        freshness: None,
        display_name: None,
        active_phase: None,
        wall_elapsed_seconds: None,
        wall_limit_seconds: None,
        services: Vec::new(),
        telemetry: None,
        failure: None,
    };
    assert_eq!(
        compare_records(&mk_inv("1", 100), &mk_inv("2", 200)),
        Ordering::Less
    );
    assert_eq!(
        compare_records(&mk_inv("10", 100), &mk_inv("20", 100)),
        Ordering::Less
    );
    assert_eq!(
        compare_records(&mk_inv("20", 100), &mk_inv("20", 100)),
        Ordering::Equal
    );

    // protected_image_paths: sibling artifacts + absolute provenance image_refs + legacy cache_dir protection + errors
    let tmp = tempfile::tempdir().expect("tmpdir");
    let compose = tmp.path().join("compose.yaml");
    fs::write(&compose, "services: {}\n").expect("compose");
    let mut r1 = tracked_record(&compose, "401", 100, "main");
    r1.cached_artifacts = vec![tmp.path().join("cache/r1.sqsh")];
    r1.provenance = Some(
        serde_json::from_value(serde_json::json!({
            "tool_version": "0.5.4",
            "image_refs": {
                "local": "/shared/base.sqsh",
                "remote": "docker://pytorch:latest"
            }
        }))
        .expect("provenance"),
    );
    let mut r2 = tracked_record(&compose, "402", 200, "main");
    r2.cached_artifacts = vec![tmp.path().join("cache/r2.sqsh")];
    r2.provenance = None; // legacy record sharing cache_dir
    write_submission_record(&r1).expect("w r1");
    write_submission_record(&r2).expect("w r2");

    let protected = protected_image_paths(&r1).expect("protected");
    assert!(protected.contains(&PathBuf::from("/shared/base.sqsh")));
    assert!(!protected.contains(&PathBuf::from("docker://pytorch:latest")));
    assert!(protected.contains(&tmp.path().join("cache/r2.sqsh")));
    assert!(protected.contains(&tmp.path().join("cache/r1.sqsh")));

    // Modified record fails teardown protection check
    let mut modified_r1 = r1.clone();
    modified_r1.submitted_at = 999;
    assert!(
        protected_image_paths(&modified_r1)
            .expect_err("modified must fail")
            .to_string()
            .contains("changed during teardown")
    );

    // Untracked record fails teardown protection check
    let untracked = tracked_record(&compose, "499", 300, "main");
    assert!(
        protected_image_paths(&untracked)
            .expect_err("untracked must fail")
            .to_string()
            .contains("no longer tracked")
    );

    // find_submission_record_in_repo: unique found, missing error, duplicate error
    let repo = tempfile::tempdir().expect("repo");
    fs::create_dir_all(repo.path().join(".git")).expect("git");
    let sub_a = repo.path().join("a");
    let sub_b = repo.path().join("b");
    fs::create_dir_all(&sub_a).expect("sub_a");
    fs::create_dir_all(&sub_b).expect("sub_b");
    let compose_a = sub_a.join("compose.yaml");
    let compose_b = sub_b.join("compose.yaml");
    fs::write(&compose_a, "services: {}\n").expect("ca");
    fs::write(&compose_b, "services: {}\n").expect("cb");
    write_submission_record(&tracked_record(&compose_a, "801", 100, "main")).expect("w801");
    let found = find_submission_record_in_repo(&sub_b, "801").expect("found in repo");
    assert_eq!(found.job_id, "801");
    assert!(
        find_submission_record_in_repo(&sub_b, "999")
            .expect_err("missing")
            .to_string()
            .contains("no tracked job '999'")
    );
    write_submission_record(&tracked_record(&compose_b, "801", 150, "main")).expect("dup 801");
    assert!(
        find_submission_record_in_repo(&sub_a, "801")
            .expect_err("duplicate")
            .to_string()
            .contains("multiple tracked submissions")
    );

    // extract_display_name_from_snapshot & unquote_yaml_scalar
    assert_eq!(unquote_yaml_scalar(""), None);
    assert_eq!(unquote_yaml_scalar("   "), None);
    assert_eq!(unquote_yaml_scalar("null"), None);
    assert_eq!(unquote_yaml_scalar("~"), None);
    assert_eq!(unquote_yaml_scalar("\"   \""), None);
    assert_eq!(unquote_yaml_scalar("\"train-v1\""), Some("train-v1".into()));
    assert_eq!(unquote_yaml_scalar("'eval-v2'"), Some("eval-v2".into()));
    assert_eq!(unquote_yaml_scalar("plain-name"), Some("plain-name".into()));

    assert_eq!(extract_display_name_from_snapshot(None), None);
    assert_eq!(
        extract_display_name_from_snapshot(Some(
            "# comment\nname: \"top-name\"\nslurm:\n  nested:\n    job_name: ignored-nested\n  job_name: 'preferred-job'\n"
        )),
        Some("preferred-job".into())
    );
    assert_eq!(
        extract_display_name_from_snapshot(Some(
            "name: top-only\nslurm:\n  nodes: 2\nservices:\n  app:\n    job_name: not-slurm\n"
        )),
        Some("top-only".into())
    );
}

#[test]
fn archive_root_layouts_rebasing_and_inventory_disk_usage_cover_all_fallbacks() {
    let tmp = tempfile::tempdir().expect("tmpdir");

    // 1. Flat single-job archive with include_disk_usage=true, artifacts/payload, resume_dir,
    //    cache_dir under submit_dir, batch_log in submit_dir, and archived script in job root.
    let flat = tmp.path().join("flat-rich");
    fs::create_dir_all(flat.join("artifacts/payload")).expect("payload");
    fs::create_dir_all(flat.join("resume-data")).expect("resume");
    fs::create_dir_all(flat.join("my-cache")).expect("cache");
    fs::write(flat.join("state.json"), r#"{"job_status":"COMPLETED"}"#).expect("state");
    fs::write(flat.join("401.sbatch"), "#!/bin/bash\necho ok\n").expect("sbatch");
    fs::write(flat.join("hpc-compose-401.out"), "batch output\n").expect("batch log");

    let mut flat_rec = tracked_record(
        &PathBuf::from("/orig/proj/compose.yaml"),
        "401",
        100,
        "main",
    );
    flat_rec.submit_dir = PathBuf::from("/orig/proj");
    flat_rec.cache_dir = PathBuf::from("/orig/proj/my-cache");
    flat_rec.resume_dir = Some(PathBuf::from("/orig/proj/resume-data"));
    flat_rec.batch_log = PathBuf::from("/orig/proj/hpc-compose-401.out");
    flat_rec
        .service_logs
        .insert("api".into(), PathBuf::from("/")); // invalid filename -> fallback
    flat_rec.compose_file = PathBuf::from("/"); // invalid filename -> fallback compose.yaml
    write_json(&flat.join("record.json"), &flat_rec).expect("write flat record");

    let rebased = load_submission_record_from_archive_root(&flat, Some("401")).expect("load flat");
    let flat_canon = canonical_archive_root(&flat).expect("canon flat");
    assert_eq!(rebased.compose_file, flat_canon.join("compose.yaml"));
    assert_eq!(rebased.cache_dir, flat_canon.join("my-cache"));
    assert_eq!(rebased.resume_dir, Some(flat_canon.join("resume-data")));
    assert_eq!(rebased.batch_log, flat_canon.join("hpc-compose-401.out"));
    assert_eq!(
        rebased.archived_script_path,
        Some(flat_canon.join("401.sbatch"))
    );
    assert_eq!(rebased.script_path, flat_canon.join("401.sbatch"));
    assert_eq!(
        rebased.artifact_export_dir.as_deref(),
        Some(
            flat_canon
                .join("artifacts/payload")
                .to_string_lossy()
                .as_ref()
        )
    );
    assert!(
        rebased
            .service_logs
            .get("api")
            .is_some_and(|p| p.ends_with("api.log"))
    );

    let flat_inv = scan_job_inventory_from_archive_root(&flat, true).expect("flat inv");
    assert_eq!(flat_inv.jobs.len(), 1);
    assert!(flat_inv.jobs[0].disk_usage_bytes.is_some());

    // 2. Archive with `latest.json` at root, `<id>/record.json`, external cache/resume cleared,
    //    missing artifacts payload clearing artifact_export_dir, and non-dir `jobs` file skipped.
    let arch2 = tmp.path().join("arch2");
    fs::create_dir_all(arch2.join("402")).expect("mkdir 402");
    fs::write(arch2.join("jobs"), b"not-a-directory").expect("file named jobs");
    let mut r402 = tracked_record(
        &PathBuf::from("/elsewhere/compose.yaml"),
        "402",
        200,
        "main",
    );
    r402.submit_dir = PathBuf::from("/elsewhere");
    r402.cache_dir = PathBuf::from("/other-fs/cache");
    r402.resume_dir = Some(PathBuf::from("/other-fs/resume"));
    r402.artifact_export_dir = Some("/other-fs/exports".into());
    r402.batch_log = PathBuf::from("/");
    write_json(&arch2.join("402/record.json"), &r402).expect("write 402/record.json");
    write_json(&arch2.join("latest.json"), &r402).expect("write latest.json");

    let loaded_latest = load_submission_record_from_archive_root(&arch2, None).expect("latest");
    let arch2_canon = canonical_archive_root(&arch2).expect("canon arch2");
    assert_eq!(loaded_latest.job_id, "402");
    assert_eq!(loaded_latest.cache_dir, arch2_canon.join(".cache"));
    assert_eq!(loaded_latest.resume_dir, None);
    assert_eq!(loaded_latest.artifact_export_dir, None);
    assert_eq!(loaded_latest.archived_script_path, None);
    assert!(loaded_latest.batch_log.ends_with("hpc-compose-402.out"));

    // Explicit job_id finds `<id>/record.json`.
    let loaded_by_id =
        load_submission_record_from_archive_root(&arch2, Some("402")).expect("load 402");
    assert_eq!(loaded_by_id.job_id, "402");

    // 3. Archive with `.hpc-compose/latest.json`, `.hpc-compose/<id>/record.json`, and
    //    escaping symlinked `jobs` directory skipped with warning.
    let arch3 = tmp.path().join("arch3");
    fs::create_dir_all(arch3.join(".hpc-compose/403")).expect("mkdir .hpc-compose/403");
    let r403 = tracked_record(&arch3.join("compose.yaml"), "403", 300, "main");
    write_json(&arch3.join(".hpc-compose/403/record.json"), &r403).expect("write 403");
    write_json(&arch3.join(".hpc-compose/latest.json"), &r403).expect("write meta latest");
    let loaded_meta_latest =
        load_submission_record_from_archive_root(&arch3, None).expect("meta latest");
    assert_eq!(loaded_meta_latest.job_id, "403");
    let loaded_meta_id =
        load_submission_record_from_archive_root(&arch3, Some("403")).expect("meta id");
    assert_eq!(loaded_meta_id.job_id, "403");

    #[cfg(unix)]
    {
        let outside = tmp.path().join("outside-jobs");
        fs::create_dir_all(&outside).expect("outside jobs");
        write_json(&outside.join("999.json"), &r403).expect("outside 999");
        std::os::unix::fs::symlink(&outside, arch3.join("jobs")).expect("symlink jobs");
        // Scanning skips the escaping jobs symlink and falls back cleanly to latest.json.
        let scanned = scan_submission_records_from_archive_root(&arch3).expect("scan arch3");
        assert_eq!(scanned.len(), 1);
        assert_eq!(scanned[0].job_id, "403");
    }
}
