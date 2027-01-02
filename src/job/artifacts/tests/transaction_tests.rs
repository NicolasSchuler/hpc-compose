use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
#[cfg(unix)]
use std::time::Duration;

use super::super::export::{
    export_artifacts_with_commit_failure, export_artifacts_with_staging_failure,
    write_bundle_checksums,
};
use super::super::transaction::{
    ArtifactExportTransaction, artifact_export_lock_path, copy_path_recursive,
    remove_existing_destination, validate_destination_parent, validate_manifest_relative_path,
    validate_payload_source,
};
use super::super::*;
use super::*;

#[test]
fn export_artifacts_failures_restore_previous_complete_export() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics payload");
    fs::create_dir_all(payload_dir.join("logs")).expect("logs payload");
    fs::write(payload_dir.join("metrics/meta.json"), b"old metrics\n").expect("metrics");
    fs::write(payload_dir.join("logs/app.log"), b"old log\n").expect("log");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([
        (
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec!["metrics/meta.json".into()],
                warnings: Vec::new(),
            },
        ),
        (
            "logs".into(),
            ArtifactBundleManifest {
                declared_source_patterns: Vec::new(),
                matched_source_paths: Vec::new(),
                copied_relative_paths: vec!["logs/app.log".into()],
                warnings: Vec::new(),
            },
        ),
    ]);
    write_artifact_manifest(&record, &manifest);

    let export_dir = resolve_export_dir(
        &record.compose_file,
        record.artifact_export_dir.as_deref().expect("export dir"),
        &record.job_id,
    );
    fs::create_dir_all(&export_dir).expect("export dir");
    fs::write(export_dir.join("unrelated.txt"), b"leave me alone\n").expect("unrelated");
    let options = ArtifactExportOptions {
        selected_bundles: Vec::new(),
        tarball: true,
    };
    export_artifacts(&record.compose_file, Some("12345"), &options)
        .expect("initial complete export");
    let previous = snapshot_tree(&export_dir);

    fs::write(payload_dir.join("metrics/meta.json"), b"new metrics\n").expect("metrics");
    fs::write(payload_dir.join("metrics/new.json"), b"brand new\n").expect("new metrics");
    fs::write(payload_dir.join("logs/app.log"), b"new log\n").expect("log");
    manifest
        .bundles
        .get_mut("default")
        .expect("default bundle")
        .copied_relative_paths
        .push("metrics/new.json".into());
    write_artifact_manifest(&record, &manifest);

    let staging_error =
        export_artifacts_with_staging_failure(&record.compose_file, Some("12345"), &options, 1)
            .expect_err("staging failure must propagate");
    assert!(format!("{staging_error:#}").contains("injected artifact export staging failure"));
    assert_eq!(
        snapshot_tree(&export_dir),
        previous,
        "staging failure changed the previous export"
    );
    assert_no_transaction_debris(&export_dir);

    // Nine targets are published: two default payloads, two tarballs, two
    // checksum sidecars, two provenance files, and one named-bundle payload.
    // Exercise rollback at the start, after publishing the new path, and near the end.
    for fail_after in [0, 2, 4, 6, 8] {
        let error = export_artifacts_with_commit_failure(
            &record.compose_file,
            Some("12345"),
            &options,
            fail_after,
        )
        .expect_err("commit failure must propagate");
        assert!(format!("{error:#}").contains("injected artifact export commit failure"));
        assert_eq!(
            snapshot_tree(&export_dir),
            previous,
            "failed commit after {fail_after} publishes changed the previous export"
        );
        assert_no_transaction_debris(&export_dir);
    }
}

#[test]
fn export_artifacts_rejects_manifest_bundle_name_path_traversal() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(&payload_dir).expect("payload dir");
    fs::write(payload_dir.join("data.txt"), b"payload").expect("payload");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "../../outside".into(),
        ArtifactBundleManifest {
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: vec!["data.txt".into()],
            warnings: Vec::new(),
        },
    )]);
    write_artifact_manifest(&record, &manifest);

    let error = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("bundle traversal must be rejected");
    assert!(error.to_string().contains("bundle name must match"));
    assert!(!tmpdir.path().join("outside").exists());
}

#[test]
fn export_artifacts_rejects_payload_target_overlapping_lock_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(&payload_dir).expect("payload dir");
    fs::write(payload_dir.join(".hpc-compose-export.lock"), b"payload").expect("payload");
    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "default".into(),
        ArtifactBundleManifest {
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: vec![".hpc-compose-export.lock".into()],
            warnings: Vec::new(),
        },
    )]);
    write_artifact_manifest(&record, &manifest);

    let error = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("lock target must be reserved");
    assert!(
        error
            .to_string()
            .contains("reserved for export serialization")
    );
}

#[cfg(unix)]
#[test]
fn artifact_export_lock_serializes_exporters_and_retains_its_inode() {
    use std::os::unix::fs::MetadataExt;
    use std::sync::mpsc;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(&payload_dir).expect("payload dir");
    fs::write(payload_dir.join("data.txt"), b"payload").expect("payload");
    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "default".into(),
        ArtifactBundleManifest {
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: vec!["data.txt".into()],
            warnings: Vec::new(),
        },
    )]);
    write_artifact_manifest(&record, &manifest);

    let export_dir = resolve_export_dir(
        &record.compose_file,
        record.artifact_export_dir.as_deref().expect("export dir"),
        &record.job_id,
    );
    fs::create_dir_all(&export_dir).expect("export dir");
    let lock_path = artifact_export_lock_path(&export_dir);
    let first = crate::secure_io::acquire_flock_strict(
        &lock_path,
        crate::secure_io::LockKind::Exclusive,
        Duration::from_secs(1),
    )
    .expect("first lock");
    let inode = fs::metadata(&lock_path).expect("lock metadata").ino();

    let compose_file = record.compose_file.clone();
    let (sender, receiver) = mpsc::channel();
    let exporter = std::thread::spawn(move || {
        sender
            .send(export_artifacts(
                &compose_file,
                Some("12345"),
                &ArtifactExportOptions::default(),
            ))
            .expect("send export result");
    });
    assert!(
        receiver.recv_timeout(Duration::from_millis(100)).is_err(),
        "second exporter must wait while the stable lock is held"
    );
    drop(first);

    receiver
        .recv_timeout(Duration::from_secs(5))
        .expect("export result after unlock")
        .expect("serialized export");
    exporter.join().expect("export thread");
    assert_eq!(
        fs::metadata(&lock_path).expect("lock metadata").ino(),
        inode,
        "exporters must reuse the same lock inode"
    );
    assert!(lock_path.exists(), "lock file must be retained");
}

#[test]
fn export_artifacts_rejects_manifest_paths_that_escape_payload_root() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(&payload_dir).expect("payload dir");
    fs::write(tmpdir.path().join("outside.txt"), "outside").expect("outside");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "default".into(),
        ArtifactBundleManifest {
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: vec!["../outside.txt".into()],
            warnings: Vec::new(),
        },
    )]);
    write_artifact_manifest(&record, &manifest);

    let err = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("manifest path traversal");
    assert!(
        err.to_string()
            .contains("must stay within the payload root")
    );
}

#[cfg(unix)]
#[test]
fn export_artifacts_rejects_destination_parent_symlink_escape() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("logs")).expect("payload logs");
    fs::write(payload_dir.join("logs/app.log"), "inside").expect("payload log");

    let outside = tmpdir.path().join("outside");
    fs::create_dir_all(&outside).expect("outside");
    let export_logs = tmpdir.path().join("results/12345/logs");
    fs::create_dir_all(export_logs.parent().expect("export parent")).expect("export parent");
    std::os::unix::fs::symlink(&outside, &export_logs).expect("destination symlink");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "default".into(),
        ArtifactBundleManifest {
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: vec!["logs/app.log".into()],
            warnings: Vec::new(),
        },
    )]);
    write_artifact_manifest(&record, &manifest);

    let err = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("destination symlink escape");
    assert!(format!("{err:#}").contains("resolves outside"));
    assert!(!outside.join("app.log").exists());
}

#[test]
fn copy_path_recursive_copies_files_and_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let src_dir = tmpdir.path().join("src");
    fs::create_dir_all(src_dir.join("sub")).expect("sub");
    fs::write(src_dir.join("a.txt"), "hello").expect("a");
    fs::write(src_dir.join("sub/b.txt"), "world").expect("b");

    let dest = tmpdir.path().join("dest");
    copy_path_recursive(&src_dir, &dest).expect("copy");
    assert!(dest.join("a.txt").exists());
    assert!(dest.join("sub/b.txt").exists());
    assert_eq!(
        fs::read_to_string(dest.join("a.txt")).expect("read"),
        "hello"
    );
}

#[test]
fn remove_existing_destination_handles_missing_path() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let missing = tmpdir.path().join("does-not-exist");
    remove_existing_destination(&missing).expect("no error for missing");
}

#[test]
fn remove_existing_destination_removes_file() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let file = tmpdir.path().join("file.txt");
    fs::write(&file, "x").expect("write");
    remove_existing_destination(&file).expect("remove");
    assert!(!file.exists());
}

#[test]
fn remove_existing_destination_removes_directory() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let dir = tmpdir.path().join("subdir");
    fs::create_dir_all(&dir).expect("dir");
    fs::write(dir.join("inner.txt"), "x").expect("write");
    remove_existing_destination(&dir).expect("remove");
    assert!(!dir.exists());
}

#[test]
fn transaction_register_entry_validate_final_target_checksums_and_path_validators() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let export_dir = tmp.path().join("export");
    fs::create_dir_all(&export_dir).expect("mkdir export");
    let mut tx = ArtifactExportTransaction::new(&export_dir).expect("tx");

    // validate_final_target: equal to export_dir, outside export_dir, overlapping tx.root(), overlapping lock path
    assert!(tx.validate_final_target(&export_dir).is_err());
    assert!(
        tx.validate_final_target(&tmp.path().join("outside.txt"))
            .is_err()
    );
    assert!(tx.validate_final_target(&tx.root().join("inner")).is_err());
    let lock_path = artifact_export_lock_path(&export_dir);
    assert!(tx.validate_final_target(&lock_path).is_err());

    // register_entry: staged path outside tx.root() rejected
    let valid_target = export_dir.join("outputs/model.bin");
    assert!(
        tx.register(tmp.path().join("rogue-staged"), valid_target.clone())
            .is_err()
    );

    // register_entry: valid payload registered, duplicate non-generated updates staged_path
    let s1 = tx.root().join("s1");
    let s2 = tx.root().join("s2");
    tx.register(s1, valid_target.clone()).expect("register 1");
    tx.register(s2.clone(), valid_target.clone())
        .expect("register duplicate non-generated updates staged_path");
    assert_eq!(tx.entries.len(), 1);
    assert_eq!(tx.entries[0].staged_path, s2);

    // register_generated collides with exact same path
    let s3 = tx.root().join("s3");
    let err = tx
        .register_generated(s3, valid_target.clone())
        .expect_err("exact collision with generated path must fail");
    assert!(
        format!("{err:#}").contains("collides with generated export path"),
        "{err:#}"
    );

    // register_generated collides with ancestor/descendant path
    let s4 = tx.root().join("s4");
    let err = tx
        .register_generated(s4, export_dir.join("outputs"))
        .expect_err("ancestor collision with generated path must fail");
    assert!(
        format!("{err:#}").contains("collides with generated export path"),
        "{err:#}"
    );
    drop(tx);

    // write_bundle_checksums rejects newlines in entry.relative_path, provenance path, and tarball path
    let cksum_path = tmp.path().join("cksums/test.sha256");
    let bad_entry = ArtifactEntryMetadata {
        relative_path: "bad\nname.bin".into(),
        entry_type: "file".into(),
        size_bytes: Some(1),
        sha256: Some("a".repeat(64)),
        link_target: None,
    };
    let err = write_bundle_checksums(&cksum_path, "default", &[bad_entry], None, &"b".repeat(64))
        .expect_err("newline in relative_path must fail");
    assert!(format!("{err:#}").contains("contains a newline"), "{err:#}");

    let err = write_bundle_checksums(&cksum_path, "bad\nbundle", &[], None, &"b".repeat(64))
        .expect_err("newline in bundle_name must fail");
    assert!(format!("{err:#}").contains("contains a newline"), "{err:#}");

    // Non-default bundle prefixes with bundles/<name>/ and skips non-file/missing-sha entries
    let entries = vec![
        ArtifactEntryMetadata {
            relative_path: "dir".into(),
            entry_type: "directory".into(),
            size_bytes: None,
            sha256: None,
            link_target: None,
        },
        ArtifactEntryMetadata {
            relative_path: "sub\\file.bin".into(),
            entry_type: "file".into(),
            size_bytes: Some(4),
            sha256: Some("c".repeat(64)),
            link_target: None,
        },
    ];
    write_bundle_checksums(
        &cksum_path,
        "eval",
        &entries,
        Some(&"d".repeat(64)),
        &"e".repeat(64),
    )
    .expect("write eval checksums");
    let written = fs::read_to_string(&cksum_path).expect("read cksum");
    assert!(written.contains("bundles/eval/sub/file.bin"));
    assert!(written.contains("_hpc-compose/bundles/eval.json"));
    assert!(written.contains("eval.tar.gz"));

    // validate_manifest_relative_path
    assert!(validate_manifest_relative_path("").is_err());
    assert!(validate_manifest_relative_path("   ").is_err());
    assert!(validate_manifest_relative_path("a\0b").is_err());
    assert!(validate_manifest_relative_path("/abs/path").is_err());
    assert!(validate_manifest_relative_path("./foo").is_err());
    assert!(validate_manifest_relative_path("a/../b").is_err());
    assert_eq!(
        validate_manifest_relative_path("dir/model.bin").unwrap(),
        PathBuf::from("dir/model.bin")
    );

    // validate_payload_source
    let payload_dir = tmp.path().join("payload");
    let outside_dir = tmp.path().join("outside");
    fs::create_dir_all(&payload_dir).expect("mkdir payload");
    fs::create_dir_all(&outside_dir).expect("mkdir outside");
    let inside_file = payload_dir.join("ok.txt");
    let outside_file = outside_dir.join("escape.txt");
    fs::write(&inside_file, b"ok").expect("write inside");
    fs::write(&outside_file, b"escape").expect("write outside");
    validate_payload_source(&payload_dir, &inside_file).expect("inside file ok");
    assert!(validate_payload_source(&payload_dir, &outside_file).is_err());
    #[cfg(unix)]
    {
        let link_in_payload = payload_dir.join("sym.txt");
        std::os::unix::fs::symlink(&outside_file, &link_in_payload).expect("symlink");
        validate_payload_source(&payload_dir, &link_in_payload)
            .expect("symlink whose parent is inside payload_dir is validated via parent");
    }

    // validate_destination_parent
    validate_destination_parent(&export_dir, &export_dir.join("nested/a.bin"))
        .expect("inside export_dir ok");
    assert!(validate_destination_parent(&export_dir, &outside_file).is_err());
    #[cfg(unix)]
    {
        let escape_dir = export_dir.join("escape_link");
        std::os::unix::fs::symlink(&outside_dir, &escape_dir).expect("escape symlink");
        assert!(
            validate_destination_parent(&export_dir, &escape_dir.join("sub/file.bin")).is_err()
        );
    }
}
