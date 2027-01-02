use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};

use crate::job::file_digest::sha256_file;

use super::super::export::{bundle_export_dir, collect_bundle_metadata, resolve_selected_bundles};
use super::super::*;
use super::*;

#[test]
fn normalized_bundles_preserves_empty_and_legacy_top_level_fields() {
    let empty = artifact_manifest("12345");
    assert!(empty.normalized_bundles().is_empty());

    let mut legacy = artifact_manifest("12345");
    legacy.declared_source_patterns = vec!["/hpc-compose/job/metrics/**".into()];
    legacy.matched_source_paths = vec!["/hpc-compose/job/metrics/meta.json".into()];
    legacy.copied_relative_paths = vec!["metrics/meta.json".into()];
    legacy.warnings = vec!["legacy warning".into()];

    let bundles = legacy.normalized_bundles();
    let default = bundles.get("default").expect("default bundle");
    assert_eq!(
        default.declared_source_patterns,
        vec!["/hpc-compose/job/metrics/**".to_string()]
    );
    assert_eq!(
        default.matched_source_paths,
        vec!["/hpc-compose/job/metrics/meta.json".to_string()]
    );
    assert_eq!(
        default.copied_relative_paths,
        vec!["metrics/meta.json".to_string()]
    );
    assert_eq!(default.warnings, vec!["legacy warning".to_string()]);
}

#[test]
fn export_artifacts_rejects_newer_manifest_schema() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let mut manifest = artifact_manifest("12345");
    manifest.schema_version = ARTIFACT_MANIFEST_SCHEMA_VERSION + 1;
    write_artifact_manifest(&record, &manifest);

    let err = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("newer manifest schema");
    assert!(
        err.to_string()
            .contains("newer than this hpc-compose build supports")
    );
}

#[test]
fn export_artifacts_dedupes_selected_bundle_and_reports_missing_payloads() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("logs")).expect("logs dir");
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
    fs::write(payload_dir.join("logs/app.log"), "ready\n").expect("log");
    fs::write(payload_dir.join("metrics/meta.json"), "{}\n").expect("metrics");

    let mut log_paths = vec!["logs/app.log".to_string(), "logs/missing.log".to_string()];
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("app.log", payload_dir.join("logs/latest")).expect("symlink");
        log_paths.push("logs/latest".to_string());
    }

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([
        (
            "default".into(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
                matched_source_paths: vec!["/hpc-compose/job/metrics/meta.json".into()],
                copied_relative_paths: vec!["metrics/meta.json".into()],
                warnings: Vec::new(),
            },
        ),
        (
            "logs".into(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
                matched_source_paths: vec!["/hpc-compose/job/logs/app.log".into()],
                copied_relative_paths: log_paths,
                warnings: vec!["preexisting bundle warning".into()],
            },
        ),
    ]);
    write_artifact_manifest(&record, &manifest);

    let report = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions {
            selected_bundles: vec!["logs".into(), "logs".into()],
            tarball: true,
        },
    )
    .expect("export");

    assert_eq!(report.selected_bundles, vec!["logs".to_string()]);
    assert_eq!(report.bundles.len(), 1);
    assert!(report.export_dir.join("bundles/logs/logs/app.log").exists());
    assert!(!report.export_dir.join("metrics/meta.json").exists());
    assert!(report.tarball_paths[0].exists());
    assert!(
        report
            .warnings
            .iter()
            .any(|warning| warning.contains("collected payload path"))
    );
    assert!(
        report.bundles[0]
            .warnings
            .iter()
            .any(|warning| warning.contains("preexisting bundle warning"))
    );

    let provenance: serde_json::Value = serde_json::from_str(
        &fs::read_to_string(&report.bundles[0].provenance_path).expect("provenance"),
    )
    .expect("provenance json");
    assert_eq!(provenance["bundle"], serde_json::json!("logs"));
    assert_eq!(provenance["attempt"], serde_json::json!(2));
    assert_eq!(provenance["is_resume"], serde_json::json!(true));

    #[cfg(unix)]
    assert!(report.bundles[0].files.iter().any(|entry| {
        entry.relative_path == "logs/latest"
            && entry.entry_type == "symlink"
            && entry.link_target.as_deref() == Some("app.log")
    }));
}

#[test]
fn resolve_selected_bundles_deduplicates_requested_names() {
    let bundles = BTreeMap::from([(
        "logs".to_string(),
        ArtifactBundleManifest {
            declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/logs/app.log".into()],
            copied_relative_paths: vec!["logs/app.log".into()],
            warnings: Vec::new(),
        },
    )]);
    let selected = resolve_selected_bundles(
        &bundles,
        &["logs".to_string(), "logs".to_string(), "logs".to_string()],
    )
    .expect("select deduped");
    assert_eq!(selected, vec!["logs"]);
}

#[test]
fn resolve_export_dir_handles_absolute_and_relative() {
    let compose = Path::new("/project/compose.yaml");
    assert_eq!(
        resolve_export_dir(compose, "/shared/results/${SLURM_JOB_ID}", "42"),
        PathBuf::from("/shared/results/42")
    );
    assert_eq!(
        resolve_export_dir(compose, "./results", "42"),
        PathBuf::from("/project/results")
    );
}

#[test]
fn resolve_export_dir_replaces_job_id_placeholder() {
    let compose = Path::new("/project/compose.yaml");
    let result = resolve_export_dir(compose, "/out/${SLURM_JOB_ID}/artifacts", "123");
    assert_eq!(result, PathBuf::from("/out/123/artifacts"));
}

#[test]
fn bundle_export_dir_defaults_to_root_for_default_bundle() {
    assert_eq!(
        bundle_export_dir(Path::new("/export"), "default"),
        PathBuf::from("/export")
    );
    assert_eq!(
        bundle_export_dir(Path::new("/export"), "checkpoints"),
        PathBuf::from("/export/bundles/checkpoints")
    );
}

#[test]
fn resolve_selected_bundles_returns_all_when_empty() {
    let bundles = BTreeMap::from([
        (
            "default".to_string(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/a".into()],
                matched_source_paths: vec!["/a".into()],
                copied_relative_paths: vec!["a".into()],
                warnings: Vec::new(),
            },
        ),
        (
            "logs".to_string(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/b".into()],
                matched_source_paths: vec!["/b".into()],
                copied_relative_paths: vec!["b".into()],
                warnings: Vec::new(),
            },
        ),
    ]);
    let selected = resolve_selected_bundles(&bundles, &[]).expect("select all");
    assert_eq!(selected, vec!["default", "logs"]);
}

#[test]
fn resolve_selected_bundles_filters_to_requested() {
    let bundles = BTreeMap::from([
        (
            "default".to_string(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/a".into()],
                matched_source_paths: vec!["/a".into()],
                copied_relative_paths: vec!["a".into()],
                warnings: Vec::new(),
            },
        ),
        (
            "logs".to_string(),
            ArtifactBundleManifest {
                declared_source_patterns: vec!["/b".into()],
                matched_source_paths: vec!["/b".into()],
                copied_relative_paths: vec!["b".into()],
                warnings: Vec::new(),
            },
        ),
    ]);
    let selected = resolve_selected_bundles(&bundles, &["logs".to_string()]).expect("select");
    assert_eq!(selected, vec!["logs"]);
}

#[test]
fn resolve_selected_bundles_rejects_unknown_bundle() {
    let bundles = BTreeMap::new();
    let err =
        resolve_selected_bundles(&bundles, &["missing".to_string()]).expect_err("unknown bundle");
    assert_eq!(err.to_string(), "artifact bundle 'missing' not found");
}

#[test]
fn collect_bundle_metadata_lists_files_and_directories() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::write(tmpdir.path().join("a.txt"), "aaa").expect("a");
    fs::create_dir_all(tmpdir.path().join("sub")).expect("sub");
    fs::write(tmpdir.path().join("sub/b.txt"), "bbb").expect("b");

    let files =
        collect_bundle_metadata(tmpdir.path(), &["a.txt".into(), "sub".into()]).expect("collect");
    let paths: Vec<&str> = files.iter().map(|f| f.relative_path.as_str()).collect();
    assert!(paths.contains(&"a.txt"));
    assert!(paths.contains(&"sub"));
    assert!(paths.contains(&"sub/b.txt"));
    let file_entry = files
        .iter()
        .find(|f| f.relative_path == "a.txt")
        .expect("a.txt");
    assert_eq!(file_entry.entry_type, "file");
    assert!(file_entry.size_bytes.is_some());
    assert!(file_entry.sha256.is_some());
}

#[cfg(unix)]
#[test]
fn collect_bundle_metadata_records_symlinks_and_skips_missing_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    fs::create_dir_all(tmpdir.path().join("logs")).expect("logs dir");
    fs::write(tmpdir.path().join("logs/app.log"), "ready\n").expect("log");
    std::os::unix::fs::symlink("app.log", tmpdir.path().join("logs/latest")).expect("symlink");

    let files = collect_bundle_metadata(
        tmpdir.path(),
        &[
            "logs/latest".into(),
            "logs/missing.log".into(),
            "logs/app.log".into(),
        ],
    )
    .expect("metadata");

    assert_eq!(files.len(), 2);
    let symlink = files
        .iter()
        .find(|entry| entry.relative_path == "logs/latest")
        .expect("symlink entry");
    assert_eq!(symlink.entry_type, "symlink");
    assert_eq!(symlink.link_target.as_deref(), Some("app.log"));
    assert!(symlink.sha256.is_none());

    let file = files
        .iter()
        .find(|entry| entry.relative_path == "logs/app.log")
        .expect("file entry");
    assert_eq!(file.entry_type, "file");
    assert_eq!(file.size_bytes, Some(6));
    assert!(file.sha256.is_some());
}

#[test]
fn export_artifacts_does_not_bleed_stale_files_and_emits_sha256_sidecar() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("metrics")).expect("metrics dir");
    fs::write(payload_dir.join("metrics/stale.json"), b"old stale\n").expect("stale");
    fs::write(payload_dir.join("metrics/keep.json"), b"v1\n").expect("keep v1");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "default".into(),
        ArtifactBundleManifest {
            declared_source_patterns: vec!["/hpc-compose/job/metrics/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/metrics".into()],
            copied_relative_paths: vec!["metrics".into()],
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
    fs::write(export_dir.join("unrelated.txt"), b"preserve me\n").expect("unrelated");

    let options = ArtifactExportOptions {
        selected_bundles: Vec::new(),
        tarball: true,
    };
    export_artifacts(&record.compose_file, Some("12345"), &options).expect("first export");
    assert!(export_dir.join("metrics/stale.json").exists());

    // Second run: stale.json is gone, keep.json updated, new.json added.
    fs::remove_file(payload_dir.join("metrics/stale.json")).expect("remove stale");
    fs::write(payload_dir.join("metrics/keep.json"), b"v2\n").expect("keep v2");
    fs::write(payload_dir.join("metrics/new.json"), b"fresh\n").expect("new");

    let report =
        export_artifacts(&record.compose_file, Some("12345"), &options).expect("second export");
    assert!(
        !export_dir.join("metrics/stale.json").exists(),
        "stale file from prior export must not bleed into re-exported directory"
    );
    assert_eq!(
        fs::read_to_string(export_dir.join("unrelated.txt")).expect("unrelated"),
        "preserve me\n"
    );
    assert_eq!(
        fs::read_to_string(export_dir.join("metrics/keep.json")).expect("keep v2"),
        "v2\n"
    );
    assert_eq!(
        fs::read_to_string(export_dir.join("metrics/new.json")).expect("new"),
        "fresh\n"
    );

    let bundle = &report.bundles[0];
    assert!(
        !bundle
            .files
            .iter()
            .any(|entry| entry.relative_path == "metrics/stale.json")
    );
    assert!(bundle.checksum_path.exists());
    let tarball_path = bundle.tarball_path.as_ref().expect("tarball path");
    let tarball_sha = bundle.tarball_sha256.as_deref().expect("tarball sha256");
    assert_eq!(tarball_sha, sha256_file(tarball_path).expect("tar sha"));

    // Verify .sha256 sidecar format and digests relative to export_dir.
    let sidecar = fs::read_to_string(&bundle.checksum_path).expect("read sidecar");
    let lines: Vec<&str> = sidecar.lines().collect();
    assert_eq!(lines.len(), 4);
    for line in lines {
        let (hex_sha, rel) = line.split_once("  ").expect("two-space sha256sum format");
        assert_eq!(
            hex_sha,
            sha256_file(&export_dir.join(rel)).expect("recompute sidecar target")
        );
    }
    assert!(sidecar.contains("  _hpc-compose/bundles/default.json\n"));
    assert!(sidecar.contains("  metrics/keep.json\n"));
    assert!(sidecar.contains("  metrics/new.json\n"));
    assert!(sidecar.contains(&format!("{tarball_sha}  default.tar.gz\n")));

    // Verify tarball does not contain stale.json.
    let tar_file = File::open(tarball_path).expect("open tarball");
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(tar_file));
    let archived_paths: Vec<String> = archive
        .entries()
        .expect("tar entries")
        .map(|e| {
            e.expect("entry")
                .path()
                .expect("path")
                .to_string_lossy()
                .into_owned()
        })
        .collect();
    assert!(!archived_paths.iter().any(|p| p.contains("stale.json")));
    assert!(archived_paths.iter().any(|p| p == "metrics/keep.json"));
    assert!(archived_paths.iter().any(|p| p == "metrics/new.json"));

    // Provenance carries checksum_path and tarball_sha256.
    let provenance: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&bundle.provenance_path).expect("provenance"))
            .expect("provenance json");
    assert_eq!(provenance["tarball_sha256"], serde_json::json!(tarball_sha));
    assert_eq!(
        provenance["checksum_path"],
        serde_json::json!(bundle.checksum_path)
    );
}

#[cfg(unix)]
#[test]
fn export_artifacts_preserves_symlinks_in_tarball_without_dereferencing() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = artifact_record(tmpdir.path(), "12345");
    let payload_dir = artifact_payload_dir_for_record(&record);
    fs::create_dir_all(payload_dir.join("logs")).expect("logs dir");
    fs::write(payload_dir.join("logs/app.log"), b"ready\n").expect("log");
    std::os::unix::fs::symlink("app.log", payload_dir.join("logs/latest")).expect("symlink");
    std::os::unix::fs::symlink(
        "/nonexistent/outside-target",
        payload_dir.join("logs/dangling"),
    )
    .expect("dangling symlink");

    let mut manifest = artifact_manifest("12345");
    manifest.bundles = BTreeMap::from([(
        "logs".into(),
        ArtifactBundleManifest {
            declared_source_patterns: vec!["/hpc-compose/job/logs/**".into()],
            matched_source_paths: vec!["/hpc-compose/job/logs".into()],
            copied_relative_paths: vec!["logs".into()],
            warnings: Vec::new(),
        },
    )]);
    write_artifact_manifest(&record, &manifest);

    let report = export_artifacts(
        &record.compose_file,
        Some("12345"),
        &ArtifactExportOptions {
            selected_bundles: Vec::new(),
            tarball: true,
        },
    )
    .expect("export");
    let bundle = &report.bundles[0];
    let tarball_path = bundle.tarball_path.as_ref().expect("tarball");

    let tar_file = File::open(tarball_path).expect("open tarball");
    let mut archive = tar::Archive::new(flate2::read::GzDecoder::new(tar_file));
    let mut symlinks = BTreeMap::new();
    for entry in archive.entries().expect("entries") {
        let entry = entry.expect("entry");
        let path = entry.path().expect("path").to_string_lossy().into_owned();
        if entry.header().entry_type() == tar::EntryType::Symlink {
            let target = entry
                .link_name()
                .expect("link name")
                .expect("some target")
                .to_string_lossy()
                .into_owned();
            symlinks.insert(path, target);
        }
    }
    assert_eq!(
        symlinks.get("logs/latest").map(String::as_str),
        Some("app.log")
    );
    assert_eq!(
        symlinks.get("logs/dangling").map(String::as_str),
        Some("/nonexistent/outside-target")
    );

    // Named bundle .sha256 sidecar uses bundles/<name>/ prefix and omits symlinks.
    let sidecar = fs::read_to_string(&bundle.checksum_path).expect("sidecar");
    assert!(sidecar.contains("  bundles/logs/logs/app.log\n"));
    assert!(sidecar.contains("  logs.tar.gz\n"));
    assert!(!sidecar.contains("latest"));
    assert!(!sidecar.contains("dangling"));
}

#[test]
fn export_artifacts_rejects_missing_export_dir_missing_manifest_mismatched_job_id_and_empty_bundle()
{
    let tmpdir = tempfile::tempdir().expect("tmpdir");

    // 1. Missing artifact_export_dir on tracked submission record.
    let mut no_dir = artifact_record(tmpdir.path(), "50001");
    no_dir.artifact_export_dir = None;
    crate::job::metadata_io::write_json(
        &crate::job::record::jobs_dir_for(&no_dir.compose_file).join("50001.json"),
        &no_dir,
    )
    .expect("overwrite record");
    let err = export_artifacts(
        &no_dir.compose_file,
        Some("50001"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("missing export_dir must fail");
    assert!(
        err.to_string()
            .contains("does not include slurm.artifacts.export_dir"),
        "got: {err:#}"
    );

    // 2. Missing manifest.json for tracked job.
    let missing_manifest = artifact_record(tmpdir.path(), "50002");
    let err = export_artifacts(
        &missing_manifest.compose_file,
        Some("50002"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("missing manifest must fail");
    assert!(
        err.to_string()
            .contains("tracked artifact manifest does not exist"),
        "got: {err:#}"
    );

    // 3. Manifest job_id mismatch.
    let wrong_id_rec = artifact_record(tmpdir.path(), "50003");
    let wrong_manifest = artifact_manifest("99999");
    write_artifact_manifest(&wrong_id_rec, &wrong_manifest);
    let err = export_artifacts(
        &wrong_id_rec.compose_file,
        Some("50003"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("mismatched manifest job_id must fail");
    assert!(
        err.to_string().contains("does not match tracked job"),
        "got: {err:#}"
    );

    // 4. Empty bundle name in manifest rejected.
    let empty_bundle_rec = artifact_record(tmpdir.path(), "50004");
    let mut bad_bundle_manifest = artifact_manifest("50004");
    bad_bundle_manifest.bundles.insert(
        String::new(),
        ArtifactBundleManifest {
            declared_source_patterns: Vec::new(),
            matched_source_paths: Vec::new(),
            copied_relative_paths: Vec::new(),
            warnings: Vec::new(),
        },
    );
    write_artifact_manifest(&empty_bundle_rec, &bad_bundle_manifest);
    let err = export_artifacts(
        &empty_bundle_rec.compose_file,
        Some("50004"),
        &ArtifactExportOptions::default(),
    )
    .expect_err("empty bundle name must fail");
    assert!(
        err.to_string().contains("bundle name must match"),
        "got: {err:#}"
    );
}

#[test]
fn count_directory_files_and_bytes_and_checksums_skip_unhashed_files() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    assert_eq!(
        super::super::export::count_directory_files_and_bytes(&tmpdir.path().join("absent")),
        (0, 0)
    );

    let root = tmpdir.path().join("tree");
    fs::create_dir_all(root.join("sub")).expect("mkdir");
    fs::write(root.join("a.bin"), vec![1u8; 10]).expect("a");
    fs::write(root.join("sub/b.bin"), vec![2u8; 25]).expect("b");
    #[cfg(unix)]
    {
        let outside = tmpdir.path().join("big.bin");
        fs::write(&outside, vec![3u8; 4096]).expect("outside");
        std::os::unix::fs::symlink(&outside, root.join("link")).expect("symlink");
        let (files, bytes) = super::super::export::count_directory_files_and_bytes(&root);
        let link_len = fs::symlink_metadata(root.join("link")).expect("meta").len();
        assert_eq!(files, 3);
        assert_eq!(bytes, 35 + link_len);
    }
    #[cfg(not(unix))]
    {
        let (files, bytes) = super::super::export::count_directory_files_and_bytes(&root);
        assert_eq!(files, 2);
        assert_eq!(bytes, 35);
    }

    // write_bundle_checksums skips file entries with sha256: None.
    let cksum_path = tmpdir.path().join("skip.sha256");
    let entries = vec![ArtifactEntryMetadata {
        relative_path: "unhashed.bin".into(),
        entry_type: "file".into(),
        size_bytes: Some(5),
        sha256: None,
        link_target: None,
    }];
    super::super::export::write_bundle_checksums(
        &cksum_path,
        "default",
        &entries,
        None,
        &"a".repeat(64),
    )
    .expect("write checksums");
    let content = fs::read_to_string(&cksum_path).expect("read");
    assert!(!content.contains("unhashed.bin"));
    assert!(content.contains("_hpc-compose/bundles/default.json"));
}
