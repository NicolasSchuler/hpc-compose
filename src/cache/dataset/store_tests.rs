use std::fs;

use super::super::manifest::sidecar_manifest_path_for_suffix;
use super::*;
use crate::cache::CacheEntryKind;

fn dataset_spec() -> StagedInputSpec {
    StagedInputSpec::new(
        StagedInputKind::Dataset,
        "hf://org/cifar10",
        Some("v1".into()),
    )
}

fn staging_directories(cache_dir: &Path, kind: StagedInputKind) -> Vec<PathBuf> {
    let parent = cache_dir.join(kind.as_dir_segment());
    let Ok(entries) = fs::read_dir(parent) else {
        return Vec::new();
    };
    entries
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.contains(".staging."))
        })
        .collect()
}

#[test]
fn ensure_staged_input_refuses_to_replace_unproven_directory() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let cache = tmp.path();
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(cache, StagedInputKind::Dataset, &key);

    // Simulate an interrupted build: the staged dir exists with partial
    // contents but no COMPLETE sidecar.
    fs::create_dir_all(&dir).expect("partial dir");
    fs::write(dir.join("partial.tmp"), b"half").expect("partial file");
    assert!(!sidecar_manifest_path_for_suffix(&dir, "dataset").is_file());

    let err = ensure_staged_input(cache, &spec, |_dest| {
        panic!("an unproven final directory must not be overwritten");
    })
    .expect_err("unproven directory must fail safely");
    assert!(format!("{err:#}").contains("refusing to replace"));
    assert_eq!(
        fs::read(dir.join("partial.tmp")).expect("original remains"),
        b"half"
    );
}

#[test]
fn missing_tracking_sidecar_is_rebuilt_from_completion_record() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let (dir, _) = ensure_staged_input(tmp.path(), &spec, |dest| {
        fs::write(dest.join("data.bin"), b"payload").expect("payload");
        Ok(StagedInputProof {
            content_digest: Some("sha256:payload".into()),
        })
    })
    .expect("build");
    let sidecar = sidecar_manifest_path_for_suffix(&dir, "dataset");
    fs::remove_file(&sidecar).expect("remove rebuildable sidecar");

    let (_, action) = ensure_staged_input(tmp.path(), &spec, |_dest| {
        panic!("published completion record must be reused");
    })
    .expect("reuse and heal");
    assert_eq!(action, StagedInputAction::Reused);
    let manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
    assert_eq!(manifest.content_digest.as_deref(), Some("sha256:payload"));
}

#[test]
fn matching_legacy_sidecar_migrates_exact_completion_without_materializing() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);
    fs::create_dir_all(&dir).expect("legacy staged dir");
    fs::write(dir.join("legacy.bin"), b"legacy-payload").expect("legacy payload");
    crate::cache::upsert_dataset_manifest(
        &dir,
        CacheEntryKind::Dataset,
        &key,
        &spec.uri,
        spec.revision.as_deref(),
        Some("sha256:legacy"),
    )
    .expect("legacy sidecar");

    let mut materialized = false;
    let (actual_dir, action) = ensure_staged_input(tmp.path(), &spec, |_dest| {
        materialized = true;
        Ok(StagedInputProof::default())
    })
    .expect("migrate legacy entry");

    assert_eq!(actual_dir, dir);
    assert_eq!(action, StagedInputAction::Reused);
    assert!(!materialized, "legacy migration must not rebuild payload");
    assert_eq!(
        fs::read(dir.join("legacy.bin")).expect("preserved legacy payload"),
        b"legacy-payload"
    );
    let completion =
        fs::read_to_string(dir.join(STAGED_COMPLETE_MARKER)).expect("migrated completion record");
    assert_eq!(
        completion,
        format!(
            concat!(
                "{{\n",
                "  \"format_version\": 1,\n",
                "  \"kind\": \"dataset\",\n",
                "  \"cache_key\": \"{}\",\n",
                "  \"uri\": \"hf://org/cifar10\",\n",
                "  \"revision\": \"v1\",\n",
                "  \"content_digest\": \"sha256:legacy\"\n",
                "}}"
            ),
            key
        )
    );
    let sidecar = sidecar_manifest_path_for_suffix(&dir, "dataset");
    let manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
    assert_eq!(manifest.content_digest.as_deref(), Some("sha256:legacy"));
}

#[test]
fn mismatched_legacy_sidecar_fails_without_materializing_or_mutating_payload() {
    for field in ["kind", "cache_key", "uri", "revision"] {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let spec = dataset_spec();
        let key = dataset_cache_key(&spec);
        let dir = staged_input_dir(tmp.path(), spec.kind, &key);
        fs::create_dir_all(&dir).expect("legacy staged dir");
        fs::write(dir.join("legacy.bin"), b"legacy-payload").expect("legacy payload");
        crate::cache::upsert_dataset_manifest(
            &dir,
            CacheEntryKind::Dataset,
            &key,
            &spec.uri,
            spec.revision.as_deref(),
            Some("sha256:legacy"),
        )
        .expect("legacy sidecar");
        let sidecar = sidecar_manifest_path_for_suffix(&dir, "dataset");
        let mut manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
        match field {
            "kind" => manifest.kind = CacheEntryKind::Model,
            "cache_key" => manifest.cache_key = "different-key".into(),
            "uri" => manifest.uri = Some("hf://org/other".into()),
            "revision" => manifest.revision = Some("v2".into()),
            _ => unreachable!(),
        }
        fs::write(
            &sidecar,
            serde_json::to_string_pretty(&manifest).expect("serialize mismatched sidecar"),
        )
        .expect("write mismatched sidecar");

        let mut materialized = false;
        let error = ensure_staged_input(tmp.path(), &spec, |_dest| {
            materialized = true;
            Ok(StagedInputProof::default())
        })
        .expect_err("mismatched legacy metadata must fail");

        assert_eq!(
            error.to_string(),
            format!(
                "legacy staged-input manifest {} does not match its expected cache key",
                sidecar.display()
            ),
            "field={field}"
        );
        assert!(!materialized, "field={field}");
        assert_eq!(
            fs::read(dir.join("legacy.bin")).expect("preserved legacy payload"),
            b"legacy-payload",
            "field={field}"
        );
        assert!(!dir.join(STAGED_COMPLETE_MARKER).exists(), "field={field}");
    }
}

#[test]
fn completion_json_preserves_null_fields_and_has_no_trailing_newline() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = StagedInputSpec::new(StagedInputKind::Dataset, "local://fixture", None);
    let key = dataset_cache_key(&spec);
    let (dir, action) = ensure_staged_input(tmp.path(), &spec, |dest| {
        fs::write(dest.join("data.bin"), b"payload").expect("payload");
        Ok(StagedInputProof::default())
    })
    .expect("build staged input");
    assert_eq!(action, StagedInputAction::Built);

    let completion =
        fs::read_to_string(dir.join(STAGED_COMPLETE_MARKER)).expect("completion record");
    assert_eq!(
        completion,
        format!(
            concat!(
                "{{\n",
                "  \"format_version\": 1,\n",
                "  \"kind\": \"dataset\",\n",
                "  \"cache_key\": \"{}\",\n",
                "  \"uri\": \"local://fixture\",\n",
                "  \"revision\": null,\n",
                "  \"content_digest\": null\n",
                "}}"
            ),
            key
        )
    );
    assert!(!completion.ends_with('\n'));
}

#[test]
fn materializer_failure_preserves_cause_and_removes_staging_directory() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);

    let error = ensure_staged_input(tmp.path(), &spec, |_dest| {
        Err(std::io::Error::other("fixture materializer failed").into())
    })
    .expect_err("materializer failure");

    assert_eq!(
        format!("{error:#}"),
        "staged-input materialization failed: fixture materializer failed"
    );
    assert!(error.downcast_ref::<std::io::Error>().is_some());
    assert!(!dir.exists());
    assert!(staging_directories(tmp.path(), spec.kind).is_empty());
}

#[test]
fn completion_write_failure_removes_staging_directory_and_leaves_no_final_entry() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);
    let mut temp_dir = None;

    let error = ensure_staged_input(tmp.path(), &spec, |dest| {
        temp_dir = Some(dest.to_path_buf());
        fs::create_dir(dest.join(STAGED_COMPLETE_MARKER)).expect("completion-marker obstruction");
        Ok(StagedInputProof::default())
    })
    .expect_err("completion write must fail");

    let marker = temp_dir
        .expect("materializer destination")
        .join(STAGED_COMPLETE_MARKER);
    assert_eq!(
        error.to_string(),
        format!("failed to write {}", marker.display())
    );
    assert!(!dir.exists());
    assert!(!marker.parent().expect("staging directory").exists());
    assert!(staging_directories(tmp.path(), spec.kind).is_empty());
}

#[test]
fn sidecar_failure_after_publication_preserves_generation_and_recovers_on_reuse() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);
    let sidecar = sidecar_manifest_path_for_suffix(&dir, "dataset");

    let error = ensure_staged_input(tmp.path(), &spec, |dest| {
        fs::write(dest.join("data.bin"), b"published-payload").expect("payload");
        fs::write(&sidecar, b"{not-json").expect("corrupt sidecar after legacy check");
        Ok(StagedInputProof {
            content_digest: Some("sha256:published".into()),
        })
    })
    .expect_err("sidecar refresh must fail after publication");

    assert_eq!(error.to_string(), "failed to refresh staged-input manifest");
    let detail = format!("{error:#}");
    assert!(
        detail.contains("failed to parse"),
        "unexpected error: {detail}"
    );
    assert!(detail.contains(&sidecar.display().to_string()));
    assert_eq!(
        fs::read(dir.join("data.bin")).expect("published payload survives"),
        b"published-payload"
    );
    assert!(dir.join(STAGED_COMPLETE_MARKER).is_file());

    fs::remove_file(&sidecar).expect("remove corrupt projection");
    let (reused_dir, action) = ensure_staged_input(tmp.path(), &spec, |_dest| {
        panic!("published completion must be reused")
    })
    .expect("recover sidecar from published completion");
    assert_eq!(reused_dir, dir);
    assert_eq!(action, StagedInputAction::Reused);
    let manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
    assert_eq!(manifest.content_digest.as_deref(), Some("sha256:published"));
}

#[test]
fn rename_loss_preserves_unproven_destination_and_cleans_losing_staging_dir() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);

    let error = ensure_staged_input(tmp.path(), &spec, |dest| {
        fs::write(dest.join("loser.bin"), b"loser").expect("losing payload");
        fs::create_dir_all(&dir).expect("concurrent destination");
        fs::write(dir.join("winner.partial"), b"winner").expect("winner payload");
        Ok(StagedInputProof {
            content_digest: Some("sha256:loser".into()),
        })
    })
    .expect_err("unproven concurrent destination must not be reused");

    assert_eq!(
        error.to_string(),
        format!(
            "failed to publish staged dir {}; destination exists without valid completion metadata",
            dir.display()
        )
    );
    assert_eq!(
        fs::read(dir.join("winner.partial")).expect("winner preserved"),
        b"winner"
    );
    assert!(!dir.join(STAGED_COMPLETE_MARKER).exists());
    assert!(staging_directories(tmp.path(), spec.kind).is_empty());
}

#[test]
fn rename_loss_preserves_empty_unproven_destination_and_cleans_losing_staging_dir() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);

    let error = ensure_staged_input(tmp.path(), &spec, |dest| {
        fs::write(dest.join("loser.bin"), b"loser").expect("losing payload");
        fs::create_dir_all(&dir).expect("concurrent empty destination");
        Ok(StagedInputProof {
            content_digest: Some("sha256:loser".into()),
        })
    })
    .expect_err("an empty concurrent destination must not be replaced");

    assert_eq!(
        error.to_string(),
        format!(
            "failed to publish staged dir {}; destination exists without valid completion metadata",
            dir.display()
        )
    );
    assert!(dir.is_dir(), "concurrent destination is preserved");
    assert_eq!(
        fs::read_dir(&dir).expect("preserved destination").count(),
        0,
        "losing payload must not replace the empty destination"
    );
    assert!(staging_directories(tmp.path(), spec.kind).is_empty());
}

#[test]
fn concurrent_builders_converge_on_one_payload_and_proof() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let cache = Arc::new(tmp.path().to_path_buf());
    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for label in ["a", "b"] {
        let cache = Arc::clone(&cache);
        let barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            ensure_staged_input(&cache, &dataset_spec(), |dest| {
                fs::write(dest.join("winner"), label).expect("write candidate");
                barrier.wait();
                Ok(StagedInputProof {
                    content_digest: Some(format!("digest-{label}")),
                })
            })
            .expect("concurrent ensure")
        }));
    }
    let results: Vec<_> = handles
        .into_iter()
        .map(|handle| handle.join().expect("builder thread"))
        .collect();
    assert_eq!(
        results
            .iter()
            .filter(|(_, action)| *action == StagedInputAction::Built)
            .count(),
        1
    );
    assert_eq!(
        results
            .iter()
            .filter(|(_, action)| *action == StagedInputAction::Reused)
            .count(),
        1
    );

    let dir = &results[0].0;
    let winner = fs::read_to_string(dir.join("winner")).expect("winner payload");
    let completion = read_staged_completion(dir)
        .expect("read completion")
        .expect("completion exists");
    let sidecar = sidecar_manifest_path_for_suffix(dir, "dataset");
    let manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
    let expected = format!("digest-{winner}");
    assert_eq!(
        completion.content_digest.as_deref(),
        Some(expected.as_str())
    );
    assert_eq!(manifest.content_digest.as_deref(), Some(expected.as_str()));
}

#[test]
fn read_and_load_staged_completion_reject_corrupt_unreadable_and_mismatched_records() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();
    let key = dataset_cache_key(&spec);
    let dir = staged_input_dir(tmp.path(), spec.kind, &key);
    fs::create_dir_all(&dir).expect("mkdir staged dir");

    // 1. Corrupt completion JSON surfaces parse error.
    fs::write(dir.join(STAGED_COMPLETE_MARKER), b"{bad json").expect("write corrupt");
    let parse_err =
        read_staged_completion(&dir).expect_err("corrupt completion record must fail to parse");
    assert!(
        parse_err.to_string().contains("failed to parse"),
        "{parse_err:#}"
    );

    // 2. Directory obstructing completion marker surfaces non-NotFound read error.
    fs::remove_file(dir.join(STAGED_COMPLETE_MARKER)).expect("rm corrupt");
    fs::create_dir(dir.join(STAGED_COMPLETE_MARKER)).expect("mkdir marker");
    let read_err =
        read_staged_completion(&dir).expect_err("directory at completion marker must fail to read");
    assert!(
        read_err.to_string().contains("failed to read"),
        "{read_err:#}"
    );
    fs::remove_dir(dir.join(STAGED_COMPLETE_MARKER)).expect("rmdir marker");

    // 3. Mismatched completion fields fail `ensure_staged_input` without materializing.
    let mismatch_cases = [
        (
            "format_version",
            serde_json::json!({
                "format_version": 99,
                "kind": "dataset",
                "cache_key": key,
                "uri": spec.uri,
                "revision": spec.revision,
                "content_digest": null,
            }),
        ),
        (
            "kind",
            serde_json::json!({
                "format_version": 1,
                "kind": "model",
                "cache_key": key,
                "uri": spec.uri,
                "revision": spec.revision,
                "content_digest": null,
            }),
        ),
        (
            "cache_key",
            serde_json::json!({
                "format_version": 1,
                "kind": "dataset",
                "cache_key": "wrong-key",
                "uri": spec.uri,
                "revision": spec.revision,
                "content_digest": null,
            }),
        ),
        (
            "uri",
            serde_json::json!({
                "format_version": 1,
                "kind": "dataset",
                "cache_key": key,
                "uri": "hf://org/other",
                "revision": spec.revision,
                "content_digest": null,
            }),
        ),
        (
            "revision",
            serde_json::json!({
                "format_version": 1,
                "kind": "dataset",
                "cache_key": key,
                "uri": spec.uri,
                "revision": "v2",
                "content_digest": null,
            }),
        ),
    ];

    for (label, record) in mismatch_cases {
        fs::write(
            dir.join(STAGED_COMPLETE_MARKER),
            serde_json::to_vec(&record).expect("serialize record"),
        )
        .expect("write mismatched completion");
        let err = ensure_staged_input(tmp.path(), &spec, |_| {
            panic!("mismatched completion ({label}) must not invoke materializer")
        })
        .expect_err("mismatched completion must fail");
        assert!(
            err.to_string()
                .contains("has completion metadata for a different input"),
            "case={label}: {err:#}"
        );
    }
}

#[test]
fn ensure_staged_input_handles_parent_failure_missing_temp_and_deterministic_winner() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec = dataset_spec();

    // 1. Cache root blocked by regular file triggers ENOTDIR during completion check;
    //    a read-only cache root passes the NotFound checks and fails parent creation.
    let blocking_file = tmp.path().join("cache-is-file");
    fs::write(&blocking_file, b"x").expect("write blocking file");
    let enotdir_err =
        ensure_staged_input(&blocking_file, &spec, |_| Ok(StagedInputProof::default()))
            .expect_err("file cache root must fail");
    assert!(
        enotdir_err.to_string().contains("failed to read"),
        "{enotdir_err:#}"
    );

    #[cfg(unix)]
    // SAFETY: `geteuid()` has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        use std::os::unix::fs::PermissionsExt;

        let ro_cache = tmp.path().join("ro-cache");
        fs::create_dir_all(&ro_cache).expect("mkdir ro cache");
        fs::set_permissions(&ro_cache, fs::Permissions::from_mode(0o555)).expect("chmod ro");
        let parent_err = ensure_staged_input(&ro_cache, &spec, |_| Ok(StagedInputProof::default()))
            .expect_err("read-only cache root must fail parent creation");
        fs::set_permissions(&ro_cache, fs::Permissions::from_mode(0o755)).expect("restore perms");
        assert!(
            parent_err.to_string().contains("failed to create"),
            "{parent_err:#}"
        );
    }

    // 2. If `materialize` leaves `temp` missing (unpublishable) while `dir` does
    //    not exist, `rename_dir_noreplace` hits the non-existent-destination error branch.
    let missing_temp_cache = tmp.path().join("missing-temp-cache");
    let publish_err = ensure_staged_input(&missing_temp_cache, &spec, |dest| {
        fs::remove_dir_all(dest).expect("remove staging temp");
        Ok(StagedInputProof::default())
    })
    .expect_err("missing staging dir must fail completion write or publish");
    assert!(
        publish_err.to_string().contains("failed to write")
            || publish_err.to_string().contains("failed to publish"),
        "{publish_err:#}"
    );

    // 3. Deterministic concurrent winner: destination appears with a valid
    //    completion record during materialization; loser reuses winner's proof
    //    and cleans its own staging directory.
    let race_cache = tmp.path().join("race-cache");
    let key = dataset_cache_key(&spec);
    let final_dir = staged_input_dir(&race_cache, spec.kind, &key);
    let (reused_dir, action) = ensure_staged_input(&race_cache, &spec, |dest| {
        fs::write(dest.join("loser.bin"), b"loser").expect("write loser");
        fs::create_dir_all(&final_dir).expect("create concurrent winner dir");
        fs::write(final_dir.join("winner.bin"), b"winner").expect("write winner");
        let winner_completion = StagedInputCompletion::new(
            &spec,
            &key,
            &StagedInputProof {
                content_digest: Some("sha256:winner-proof".into()),
            },
        );
        write_staged_completion(&final_dir, &winner_completion).expect("write winner completion");
        Ok(StagedInputProof {
            content_digest: Some("sha256:loser-proof".into()),
        })
    })
    .expect("valid concurrent winner must be reused");
    assert_eq!(reused_dir, final_dir);
    assert_eq!(action, StagedInputAction::Reused);
    assert!(staging_directories(&race_cache, spec.kind).is_empty());
    let sidecar = sidecar_manifest_path_for_suffix(&final_dir, "dataset");
    let manifest = crate::cache::manifest::read_staged_manifest_for_test(&sidecar);
    assert_eq!(
        manifest.content_digest.as_deref(),
        Some("sha256:winner-proof")
    );

    // 4. Corrupt legacy sidecar fails migration cleanly without materializing.
    let corrupt_legacy_cache = tmp.path().join("corrupt-legacy-cache");
    let legacy_dir = staged_input_dir(&corrupt_legacy_cache, spec.kind, &key);
    fs::create_dir_all(&legacy_dir).expect("mkdir legacy dir");
    let legacy_sidecar = sidecar_manifest_path_for_suffix(&legacy_dir, "dataset");
    fs::write(&legacy_sidecar, b"{broken-legacy-json").expect("write corrupt sidecar");
    let err = ensure_staged_input(&corrupt_legacy_cache, &spec, |_| {
        panic!("corrupt legacy sidecar must not materialize")
    })
    .expect_err("corrupt legacy sidecar must error");
    assert!(
        format!("{err:#}").contains("failed to parse"),
        "unexpected error: {err:#}"
    );
}

#[cfg(any(target_vendor = "apple", target_os = "linux"))]
#[test]
fn rename_dir_noreplace_rejects_paths_with_interior_nul_bytes_and_missing_source() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let tmp = tempfile::tempdir().expect("tmpdir");
    let bad_src = Path::new(OsStr::from_bytes(b"/tmp/bad\0src"));
    let ok_dst = tmp.path().join("dst");
    let err = rename_dir_noreplace(bad_src, &ok_dst).expect_err("NUL source must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

    let ok_src = tmp.path().join("src");
    let bad_dst = Path::new(OsStr::from_bytes(b"/tmp/bad\0dst"));
    let err = rename_dir_noreplace(&ok_src, bad_dst).expect_err("NUL destination must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);

    let missing_err = rename_dir_noreplace(&tmp.path().join("nonexistent"), &ok_dst)
        .expect_err("missing source must fail");
    assert_eq!(missing_err.kind(), std::io::ErrorKind::NotFound);
}
