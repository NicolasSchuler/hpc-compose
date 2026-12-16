use std::fs;

use super::*;
use crate::planner::{ExecutionSpec, ImageSource, PreparedImageSpec, ServicePlacement};
use crate::runtime_plan::{RuntimeService, base_image_path_for_backend};
use crate::spec::{ServiceFailurePolicy, ServiceSlurmConfig};

fn runtime_service() -> RuntimeService {
    RuntimeService {
        read_only: false,
        name: "svc".into(),
        runtime_image: PathBuf::from("/shared/cache/prepared/svc.sqsh"),
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: Some(PreparedImageSpec {
            commands: vec!["apt-get update".into()],
            mounts: vec!["/host:/mnt".into()],
            env: vec![("A".into(), "B".into())],
            root: true,
            force_rebuild: true,
        }),
        source: ImageSource::Remote("docker://registry.scc.kit.edu#proj/app:latest".into()),
    }
}

#[test]
fn writes_and_reads_prepared_manifest() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("prepared.sqsh");
    fs::write(&artifact, "x").expect("artifact");
    let service = runtime_service();
    upsert_prepared_manifest(
        &artifact,
        &service.name,
        &service.source,
        "cache-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("manifest");
    let manifest = read_manifest(&artifact).expect("read");
    assert_eq!(manifest.kind, CacheEntryKind::Prepared);
    assert!(manifest.service_names.contains(&"svc".to_string()));
    assert_eq!(manifest.registry.as_deref(), Some("registry.scc.kit.edu"));
}

#[test]
fn concurrent_writes_never_produce_torn_manifest() {
    use std::sync::Arc;
    use std::thread;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = Arc::new(tmpdir.path().join("shared.sqsh"));
    fs::write(artifact.as_ref(), "x").expect("artifact");
    let source = ImageSource::Remote("docker://redis:7".into());

    // Many threads hammer the same manifest path; an atomic rename guarantees
    // every reader (and the final state) always sees a complete JSON file.
    let mut handles = Vec::new();
    for index in 0..16 {
        let artifact = Arc::clone(&artifact);
        let source = source.clone();
        handles.push(thread::spawn(move || {
            for round in 0..20 {
                upsert_base_manifest(
                    &artifact,
                    &format!("svc-{index}-{round}"),
                    &source,
                    "shared-key",
                )
                .expect("upsert");
                // Concurrently read the manifest back; with a non-atomic write
                // this would intermittently observe a torn, unparseable file.
                if manifest_path_for(&artifact).exists() {
                    read_manifest(&artifact).expect("manifest parses cleanly");
                }
            }
        }));
    }
    for handle in handles {
        handle.join().expect("thread");
    }

    let manifest = read_manifest(&artifact).expect("final manifest parses");
    assert_eq!(manifest.kind, CacheEntryKind::Base);
    assert_eq!(manifest.cache_key, "shared-key");
    assert_eq!(manifest.registry.as_deref(), Some("registry-1.docker.io"));
    assert!(!manifest.service_names.is_empty());

    // No temp files should be left behind in the cache dir.
    let leftovers: Vec<_> = fs::read_dir(tmpdir.path())
        .expect("read dir")
        .filter_map(|entry| entry.ok())
        .filter(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.contains(".tmp."))
        })
        .collect();
    assert!(leftovers.is_empty(), "stray temp manifests: {leftovers:?}");
}

// The advisory lock around the read-modify-write must serialize concurrent
// upserts so that EVERY distinct service name survives. Without the lock,
// interleaved load/modify/write sequences silently drop names. (Proves
// local-FS behavior only; flock may be a no-op on some networked mounts.)
#[test]
fn concurrent_upserts_do_not_lose_service_names() {
    use std::sync::Arc;
    use std::thread;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = Arc::new(tmpdir.path().join("shared.sqsh"));
    fs::write(artifact.as_ref(), "x").expect("artifact");
    let source = ImageSource::Remote("docker://redis:7".into());

    const WRITERS: usize = 24;
    let mut handles = Vec::new();
    for index in 0..WRITERS {
        let artifact = Arc::clone(&artifact);
        let source = source.clone();
        handles.push(thread::spawn(move || {
            upsert_base_manifest(&artifact, &format!("svc-{index:02}"), &source, "shared-key")
                .expect("upsert");
        }));
    }
    for handle in handles {
        handle.join().expect("thread");
    }

    let manifest = read_manifest(&artifact).expect("final manifest");
    let expected: Vec<String> = (0..WRITERS).map(|i| format!("svc-{i:02}")).collect();
    assert_eq!(
        manifest.service_names, expected,
        "every concurrent upsert's service name must survive (no lost updates)"
    );
}

#[test]
fn prune_empty_parents_stops_at_cache_root_and_nonempty_dirs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = tmpdir.path();

    // An empty nested chain is removed entirely, but never the cache root.
    let nested = cache.join("base/registry/img");
    fs::create_dir_all(&nested).expect("nested");
    prune_empty_parents(cache, Some(&nested));
    assert!(!nested.exists());
    assert!(!cache.join("base/registry").exists());
    assert!(!cache.join("base").exists());
    assert!(cache.exists(), "cache root must never be removed");

    // A non-empty parent halts the walk.
    let occupied = cache.join("keep/here");
    fs::create_dir_all(&occupied).expect("occupied");
    fs::write(cache.join("keep/file"), "x").expect("file");
    prune_empty_parents(cache, Some(&occupied));
    assert!(!occupied.exists());
    assert!(cache.join("keep").exists(), "non-empty parent kept");
}

#[test]
fn pruning_preserves_permanent_manifest_lock_inode() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("old.sqsh");
    fs::write(&artifact, "x").expect("artifact");
    let source = ImageSource::Remote("docker://redis:7".into());
    upsert_base_manifest(&artifact, "svc", &source, "old-key").expect("manifest");
    let lock = manifest_lock_path_for(&artifact);
    assert!(lock.is_file(), "upsert provisions permanent lock sidecar");

    let result = prune_by_age(tmpdir.path(), 0).expect("prune");
    assert_eq!(result.removed, vec![artifact.clone()]);
    assert!(!artifact.exists());
    assert!(
        lock.is_file(),
        "prune must not unlink the inode used by concurrent lockers"
    );
}

#[test]
fn prune_revalidates_after_concurrent_manifest_upsert() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().to_path_buf();
    let artifact = cache_dir.join("old.sqsh");
    fs::write(&artifact, "fresh artifact").expect("artifact");
    let source = ImageSource::Remote("docker://redis:7".into());
    upsert_base_manifest(&artifact, "old-service", &source, "same-key").expect("seed");
    let mut stale = read_manifest(&artifact).expect("seed manifest");
    stale.created_at = 0;
    stale.last_used_at = 0;
    write_manifest(&stale).expect("age manifest");

    let writer_locked = Arc::new(Barrier::new(2));
    let allow_writer = Arc::new(Barrier::new(2));
    let selected_for_prune = Arc::new(Barrier::new(2));

    let writer_artifact = artifact.clone();
    let writer_source = source.clone();
    let writer_locked_thread = Arc::clone(&writer_locked);
    let allow_writer_thread = Arc::clone(&allow_writer);
    let writer = thread::spawn(move || {
        with_manifest_lock(&writer_artifact, || {
            writer_locked_thread.wait();
            allow_writer_thread.wait();
            upsert_base_manifest_locked(
                &writer_artifact,
                "fresh-service",
                &writer_source,
                "same-key",
            )?;
            Ok(())
        })
        .expect("writer upsert");
    });
    writer_locked.wait();

    let prune_cache = cache_dir.clone();
    let selected_for_prune_thread = Arc::clone(&selected_for_prune);
    let pruner = thread::spawn(move || {
        prune_by_age_with_hook(&prune_cache, 1, |_| {
            selected_for_prune_thread.wait();
        })
        .expect("prune")
    });
    selected_for_prune.wait();
    allow_writer.wait();

    writer.join().expect("writer thread");
    let result = pruner.join().expect("pruner thread");
    assert!(result.removed.is_empty(), "fresh entry must be revalidated");
    assert!(artifact.is_file(), "prune deleted the refreshed artifact");
    let manifest = read_manifest(&artifact).expect("fresh manifest remains");
    assert!(
        manifest
            .service_names
            .contains(&"fresh-service".to_string())
    );
    assert!(manifest.last_used_at > 0);
}

#[test]
fn prune_waits_for_an_in_flight_image_build_before_revalidating() {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache_dir = tmpdir.path().to_path_buf();
    let artifact = cache_dir.join("old.sqsh");
    fs::write(&artifact, "old artifact").expect("artifact");
    let source = ImageSource::Remote("docker://redis:7".into());
    upsert_base_manifest(&artifact, "old-service", &source, "same-key").expect("seed");
    let mut stale = read_manifest(&artifact).expect("seed manifest");
    stale.created_at = 0;
    stale.last_used_at = 0;
    write_manifest(&stale).expect("age manifest");

    let build_lock = acquire_image_artifact_build_lock(&artifact).expect("build lock");
    let (selected_tx, selected_rx) = mpsc::channel();
    let (allow_prune_tx, allow_prune_rx) = mpsc::channel();
    let (finished_tx, finished_rx) = mpsc::channel();
    let prune_cache = cache_dir.clone();
    let pruner = thread::spawn(move || {
        let result = prune_by_age_with_hook(&prune_cache, 1, |_| {
            selected_tx.send(()).expect("selected");
            allow_prune_rx.recv().expect("allow prune");
        });
        finished_tx.send(()).expect("finished");
        result
    });

    selected_rx.recv().expect("prune selected stale entry");
    allow_prune_tx.send(()).expect("release prune hook");
    let completed_while_build_locked = finished_rx.recv_timeout(Duration::from_millis(250)).is_ok();

    fs::write(&artifact, "fresh artifact").expect("publish fresh artifact");
    let mut refreshed = upsert_base_manifest(&artifact, "fresh-service", &source, "same-key")
        .expect("refresh manifest");
    refreshed.created_at = unix_timestamp_now().saturating_add(60);
    refreshed.last_used_at = refreshed.created_at;
    write_manifest(&refreshed).expect("publish refreshed manifest");
    drop(build_lock);

    let result = pruner.join().expect("pruner thread").expect("prune");
    assert!(
        !completed_while_build_locked,
        "prune must wait for the artifact build lock"
    );
    assert!(
        result.removed.is_empty(),
        "prune must revalidate after the builder commits"
    );
    assert_eq!(
        fs::read_to_string(&artifact).expect("artifact remains"),
        "fresh artifact"
    );
    assert_eq!(
        read_manifest(&artifact)
            .expect("manifest remains")
            .service_names,
        vec!["fresh-service".to_string(), "old-service".to_string()]
    );
}

#[test]
fn prepared_manifest_upsert_self_heals_a_corrupt_sidecar() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("prepared.sqsh");
    fs::write(&artifact, "complete artifact").expect("artifact");
    fs::write(manifest_path_for(&artifact), "{not json").expect("corrupt manifest");
    let service = runtime_service();

    let manifest = upsert_prepared_manifest(
        &artifact,
        &service.name,
        &service.source,
        "prepared-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("replace corrupt sidecar after a successful build");

    assert_eq!(manifest.kind, CacheEntryKind::Prepared);
    assert_eq!(manifest.cache_key, "prepared-key");
    assert_eq!(manifest.artifact_path, artifact.display().to_string());
    assert_eq!(
        read_manifest(&artifact).expect("repaired sidecar").kind,
        CacheEntryKind::Prepared
    );
}

#[test]
fn prepared_manifest_upsert_resets_an_incompatible_kind() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("prepared.sqsh");
    fs::write(&artifact, "complete artifact").expect("artifact");
    let service = runtime_service();
    upsert_base_manifest(&artifact, "stale-base", &service.source, "prepared-key")
        .expect("wrong-kind sidecar");

    let manifest = upsert_prepared_manifest(
        &artifact,
        &service.name,
        &service.source,
        "prepared-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("replace incompatible sidecar after a successful build");

    assert_eq!(manifest.kind, CacheEntryKind::Prepared);
    assert_eq!(manifest.service_names, vec![service.name]);
    assert_eq!(
        read_manifest(&artifact).expect("repaired sidecar").kind,
        CacheEntryKind::Prepared
    );
}

#[test]
fn prune_unused_removes_non_referenced_artifacts() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let keep = tmpdir.path().join("keep.sqsh");
    let drop = tmpdir.path().join("drop.sqsh");
    fs::write(&keep, "k").expect("keep");
    fs::write(&drop, "d").expect("drop");
    let service = runtime_service();
    upsert_prepared_manifest(
        &keep,
        &service.name,
        &service.source,
        "keep-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("keep manifest");
    upsert_prepared_manifest(
        &drop,
        "other",
        &service.source,
        "drop-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("drop manifest");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: tmpdir.path().to_path_buf(),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: crate::spec::SlurmConfig::default(),
        ordered_services: vec![RuntimeService {
            runtime_image: keep.clone(),
            ..service
        }],
    };
    let result = prune_all_unused(tmpdir.path(), &plan).expect("prune");
    assert_eq!(result.removed, vec![drop.clone()]);
    assert!(keep.exists());
    assert!(!drop.exists());
}

/// Spells an absolute path relative to the current directory without
/// changing it (tests run in parallel, so `set_current_dir` is off limits).
fn relative_to_cwd(absolute: &Path) -> PathBuf {
    let cwd = std::env::current_dir().expect("cwd");
    let mut relative = PathBuf::new();
    for _ in cwd.components().skip(1) {
        relative.push("..");
    }
    relative.push(absolute.strip_prefix("/").expect("absolute path"));
    relative
}

fn seed_prepared(path: &Path, service: &RuntimeService, key: &str) {
    fs::write(path, key).expect("artifact");
    upsert_prepared_manifest(
        path,
        &service.name,
        &service.source,
        key,
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("manifest");
}

fn plan_referencing(cache_dir: &Path, images: &[PathBuf]) -> RuntimePlan {
    RuntimePlan {
        name: "demo".into(),
        cache_dir: cache_dir.to_path_buf(),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: crate::spec::SlurmConfig::default(),
        ordered_services: images
            .iter()
            .map(|image| RuntimeService {
                runtime_image: image.clone(),
                ..runtime_service()
            })
            .collect(),
    }
}

#[test]
fn all_unused_prune_matches_references_across_relative_and_symlinked_cache_dirs() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let real_cache = tmpdir.path().join("real-cache");
    fs::create_dir_all(&real_cache).expect("cache dir");
    let service = runtime_service();
    let keep = real_cache.join("keep.sqsh");
    let drop = real_cache.join("drop.sqsh");
    seed_prepared(&keep, &service, "keep-key");
    seed_prepared(&drop, &service, "drop-key");
    // The plan names the artifact through an absolute path; the user passes
    // `--cache-dir` as a relative spelling of the same directory.
    let plan = plan_referencing(&real_cache, std::slice::from_ref(&keep));
    let relative_cache = relative_to_cwd(&real_cache);
    assert!(relative_cache.is_relative());
    let preview = plan_prune_all_unused(&relative_cache, &plan).expect("plan relative");
    assert_eq!(
        preview.artifact_paths(),
        vec![relative_cache.join("drop.sqsh")],
        "the referenced artifact must not be classified as unused"
    );

    // A symlinked spelling on the referencing side resolves the same way.
    #[cfg(unix)]
    {
        let link = tmpdir.path().join("cache-link");
        std::os::unix::fs::symlink(&real_cache, &link).expect("symlink");
        let plan = plan_referencing(&link, &[link.join("keep.sqsh")]);
        let preview = plan_prune_all_unused(&real_cache, &plan).expect("plan symlink");
        assert_eq!(preview.artifact_paths(), vec![drop.clone()]);
    }

    let result = execute_prune_plan(&preview).expect("execute");
    assert_eq!(result.removed, vec![relative_cache.join("drop.sqsh")]);
    assert!(keep.exists(), "referenced artifact survives");
    assert!(!drop.exists());
}

#[test]
fn executing_a_prune_plan_deletes_only_the_previewed_candidates() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let service = runtime_service();
    let stale = tmpdir.path().join("stale.sqsh");
    seed_prepared(&stale, &service, "stale-key");
    let plan = plan_referencing(tmpdir.path(), &[]);

    let unused_preview = plan_prune_all_unused(tmpdir.path(), &plan).expect("plan unused");
    let age_preview = plan_prune_by_age(tmpdir.path(), 0).expect("plan age");
    assert_eq!(unused_preview.artifact_paths(), vec![stale.clone()]);
    assert_eq!(age_preview.artifact_paths(), vec![stale.clone()]);

    // Created while the user reads the confirmation prompt: it matches both
    // criteria, but it was never shown, so it must not be deleted.
    let fresh = tmpdir.path().join("fresh.sqsh");
    seed_prepared(&fresh, &service, "fresh-key");

    let result = execute_prune_plan(&unused_preview).expect("execute unused");
    assert_eq!(result.removed, vec![stale.clone()]);
    assert!(!stale.exists());
    assert!(
        fresh.exists(),
        "artifact created after the preview survives"
    );

    // The age preview's only candidate is gone already; re-checking under the
    // lock skips it instead of failing or deleting something else.
    let result = execute_prune_plan(&age_preview).expect("execute age");
    assert!(result.removed.is_empty());
    assert!(fresh.exists());
}

#[test]
fn scan_cache_derives_artifact_path_from_manifest_location() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("safe.sqsh");
    let outside = tmpdir.path().join("outside.sqsh");
    fs::write(&artifact, "safe").expect("artifact");
    fs::write(&outside, "outside").expect("outside");
    let manifest = CacheEntryManifest {
        kind: CacheEntryKind::Prepared,
        artifact_path: outside.display().to_string(),
        service_names: vec!["svc".into()],
        cache_key: "safe-key".into(),
        source_image: "docker://redis:7".into(),
        registry: Some("registry-1.docker.io".into()),
        prepare_commands: Vec::new(),
        prepare_env: Vec::new(),
        prepare_root: Some(true),
        prepare_mounts: Vec::new(),
        force_rebuild_due_to_mounts: false,
        created_at: 1,
        last_used_at: 1,
        tool_version: env!("CARGO_PKG_VERSION").into(),
        uri: None,
        revision: None,
        content_digest: None,
        registry_digest: None,
        base_content_digest: None,
        prepare_recipe_sha256: None,
        verification: None,
    };
    fs::write(
        manifest_path_for(&artifact),
        serde_json::to_vec_pretty(&manifest).expect("manifest"),
    )
    .expect("write manifest");

    let pruned = prune_by_age(tmpdir.path(), 0).expect("prune");
    assert_eq!(pruned.removed, vec![artifact.clone()]);
    assert!(!artifact.exists());
    assert!(outside.exists());
}

#[test]
fn base_manifest_touch_and_load_cover_additional_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("base.sqsh");
    fs::write(&artifact, "x").expect("artifact");
    let source = ImageSource::Remote("docker://redis:7".into());
    assert_eq!(
        manifest_path_for(&artifact),
        tmpdir.path().join("base.sqsh.json")
    );

    let first = upsert_base_manifest(&artifact, "svc-a", &source, "base-key").expect("first");
    assert_eq!(first.kind, CacheEntryKind::Base);
    assert_eq!(first.registry.as_deref(), Some("registry-1.docker.io"));

    let second = upsert_base_manifest(&artifact, "svc-b", &source, "base-key").expect("second");
    assert!(second.service_names.contains(&"svc-a".to_string()));
    assert!(second.service_names.contains(&"svc-b".to_string()));

    touch_manifest(&artifact).expect("touch");
    let loaded = load_manifest_if_exists(&artifact)
        .expect("load")
        .expect("manifest");
    assert_eq!(loaded.cache_key, "base-key");
    touch_manifest(&tmpdir.path().join("missing-touch.sqsh")).expect("touch missing");
    assert!(
        load_manifest_if_exists(&tmpdir.path().join("missing.sqsh"))
            .expect("missing")
            .is_none()
    );
}

#[test]
fn scan_cache_and_prune_by_age_cover_empty_and_recent_paths() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    assert!(scan_cache(tmpdir.path()).expect("empty").is_empty());
    assert!(
        scan_cache(&tmpdir.path().join("does-not-exist"))
            .expect("missing dir")
            .is_empty()
    );
    let recent_artifact = tmpdir.path().join("recent.sqsh");
    fs::write(&recent_artifact, "x").expect("recent");
    let service = runtime_service();
    upsert_prepared_manifest(
        &recent_artifact,
        &service.name,
        &service.source,
        "recent-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("manifest");

    let scanned = scan_cache(tmpdir.path()).expect("scan");
    assert_eq!(scanned.len(), 1);
    let pruned = prune_by_age(tmpdir.path(), 1).expect("prune");
    assert!(pruned.removed.is_empty());
    assert!(recent_artifact.exists());

    let nested = tmpdir.path().join("nested");
    fs::create_dir_all(&nested).expect("nested");
    fs::write(nested.join("note.txt"), "ignore").expect("note");
    let old_artifact = nested.join("old.sqsh");
    fs::write(&old_artifact, "x").expect("old");
    upsert_prepared_manifest(
        &old_artifact,
        &service.name,
        &service.source,
        "old-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("old manifest");
    let old_manifest_path = manifest_path_for(&old_artifact);
    let mut old_manifest: CacheEntryManifest =
        serde_json::from_str(&fs::read_to_string(&old_manifest_path).expect("read old manifest"))
            .expect("parse old manifest");
    old_manifest.created_at = 1;
    old_manifest.last_used_at = 1;
    fs::write(
        &old_manifest_path,
        serde_json::to_vec_pretty(&old_manifest).expect("serialize old manifest"),
    )
    .expect("rewrite old manifest");

    let scanned = scan_cache(tmpdir.path()).expect("scan nested");
    assert_eq!(scanned.len(), 2);
    let pruned = prune_by_age(tmpdir.path(), 0).expect("prune old");
    assert!(pruned.removed.contains(&old_artifact));
    assert!(!old_artifact.exists());
    assert!(!old_manifest_path.exists());
}

#[test]
fn cache_key_registry_and_reference_helpers_cover_remaining_branches() {
    let service = runtime_service();
    let base_key = cache_key_for_service(&service, CacheEntryKind::Base);
    let prepared_key = cache_key_for_service(&service, CacheEntryKind::Prepared);
    assert!(base_key.starts_with("base:docker://"));
    assert!(prepared_key.contains("prepared"));
    assert_eq!(
        parse_remote_registry(&ImageSource::Remote("docker://redis:7".into())),
        Some("registry-1.docker.io".into())
    );
    assert_eq!(
        parse_remote_registry(&ImageSource::LocalSqsh(PathBuf::from("/tmp/local.sqsh"))),
        None
    );

    let local_service = RuntimeService {
        read_only: false,
        name: "local".into(),
        runtime_image: PathBuf::from("/tmp/local.sqsh"),
        execution: ExecutionSpec::Shell("echo hi".into()),
        environment: Vec::new(),
        volumes: Vec::new(),
        working_dir: None,
        wrap: None,
        depends_on: Vec::new(),
        readiness: None,
        assertions: None,
        failure_policy: ServiceFailurePolicy::default(),
        placement: ServicePlacement::default(),
        slurm: ServiceSlurmConfig::default(),
        prepare: None,
        source: ImageSource::LocalSqsh(PathBuf::from("/tmp/local.sqsh")),
    };
    assert_eq!(
        cache_key_for_service(&local_service, CacheEntryKind::Prepared),
        ""
    );

    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: PathBuf::from("/shared/cache"),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: crate::spec::SlurmConfig::default(),
        ordered_services: vec![service.clone(), local_service.clone()],
    };
    let referenced = referenced_artifacts(&plan);
    let expected = HashSet::from([
        service.runtime_image.clone(),
        base_image_path_for_backend(&plan.cache_dir, &service, plan.runtime.backend),
        local_service.runtime_image.clone(),
    ]);
    assert_eq!(referenced, expected);
}

#[test]
fn read_and_scan_errors_are_reported() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("broken.sqsh");
    let manifest = manifest_path_for(&artifact);
    let read_err = read_manifest(&artifact).expect_err("missing manifest");
    assert!(read_err.to_string().contains("failed to read"));
    fs::write(&manifest, "{not json").expect("broken manifest");
    let err = read_manifest(&artifact).expect_err("broken");
    assert!(err.to_string().contains("failed to parse"));
    let err = scan_cache(tmpdir.path()).expect_err("scan broken");
    assert!(err.to_string().contains("failed to parse"));
}

#[test]
fn scan_cache_ignores_unrelated_json_files() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let runtime_dir = tmpdir.path().join("runtime/job-123");
    fs::create_dir_all(&runtime_dir).expect("runtime dir");
    fs::write(runtime_dir.join("state.json"), "{\"status\":\"ok\"}").expect("state");

    let artifact = tmpdir.path().join("keep.sqsh");
    fs::write(&artifact, "x").expect("artifact");
    let service = runtime_service();
    upsert_prepared_manifest(
        &artifact,
        &service.name,
        &service.source,
        "keep-key",
        service.prepare.as_ref().expect("prepare"),
    )
    .expect("manifest");

    let scanned = scan_cache(tmpdir.path()).expect("scan");
    assert_eq!(scanned.len(), 1);
    assert_eq!(scanned[0].artifact_path, artifact.display().to_string());
}

// --- staged-input (CAS) manifest integration ---

use crate::cache::dataset::{
    StagedInputKind, StagedInputProof, StagedInputSpec, dataset_cache_key, ensure_staged_input,
    staged_input_dir,
};

fn seed_staged(cache_dir: &Path, kind: StagedInputKind, uri: &str) -> PathBuf {
    let spec = StagedInputSpec::new(kind, uri, Some("v1".into()));
    let (dir, _action) = ensure_staged_input(cache_dir, &spec, |dest| {
        fs::write(dest.join("payload.bin"), b"data").expect("payload");
        // A model snapshot's config.json must never be mistaken for a manifest.
        fs::write(dest.join("config.json"), b"{}").expect("config");
        Ok(StagedInputProof {
            content_digest: Some("sha256:abc".into()),
        })
    })
    .expect("seed staged");
    dir
}

#[test]
fn scan_cache_discovers_dataset_and_model_sidecars() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = tmpdir.path();
    let ds_dir = seed_staged(cache, StagedInputKind::Dataset, "hf://org/cifar10");
    let md_dir = seed_staged(cache, StagedInputKind::Model, "hf://org/llm");

    let scanned = scan_cache(cache).expect("scan");
    assert_eq!(scanned.len(), 2, "both staged sidecars discovered");

    let dataset = scanned
        .iter()
        .find(|m| m.kind == CacheEntryKind::Dataset)
        .expect("dataset entry");
    // The artifact path points at the staged DIRECTORY, not a phantom file.
    assert_eq!(dataset.artifact_path, ds_dir.display().to_string());
    assert!(Path::new(&dataset.artifact_path).is_dir());
    assert_eq!(dataset.uri.as_deref(), Some("hf://org/cifar10"));
    assert_eq!(dataset.revision.as_deref(), Some("v1"));
    assert_eq!(dataset.content_digest.as_deref(), Some("sha256:abc"));

    let model = scanned
        .iter()
        .find(|m| m.kind == CacheEntryKind::Model)
        .expect("model entry");
    assert_eq!(model.artifact_path, md_dir.display().to_string());
    assert!(Path::new(&model.artifact_path).is_dir());

    // The inner config.json inside a staged dir must NOT be parsed as a manifest.
    assert!(
        !scanned
            .iter()
            .any(|m| m.artifact_path.ends_with("config.json")),
        "scan_cache must not descend into staged-input dirs"
    );
}

#[test]
fn cache_entry_kind_unknown_round_trips() {
    // An unrecognized kind from a newer tool deserializes to Unknown and
    // re-serializes without panicking.
    let raw = r#"{
        "kind": "some_future_kind",
        "artifact_path": "/cache/x.sqsh",
        "service_names": [],
        "cache_key": "k",
        "source_image": "docker://redis:7",
        "registry": null,
        "prepare_commands": [],
        "prepare_env": [],
        "prepare_root": null,
        "prepare_mounts": [],
        "force_rebuild_due_to_mounts": false,
        "created_at": 1,
        "last_used_at": 1,
        "tool_version": "9.9.9"
    }"#;
    let manifest: CacheEntryManifest = serde_json::from_str(raw).expect("parse unknown kind");
    assert_eq!(manifest.kind, CacheEntryKind::Unknown);
    let reserialized = serde_json::to_string(&manifest).expect("reserialize");
    let round: CacheEntryManifest =
        serde_json::from_str(&reserialized).expect("re-parse unknown kind");
    assert_eq!(round.kind, CacheEntryKind::Unknown);
}

#[test]
fn staged_manifest_public_wrappers_preserve_paths_kinds_and_exact_json() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cases = [
        (CacheEntryKind::Dataset, "dataset", "dataset"),
        (CacheEntryKind::Model, "model", "model"),
        (CacheEntryKind::Source, "source", "source"),
        // Unsupported staged-manifest kinds retain the historical dataset
        // suffix fallback so misuse remains deterministic and scannable.
        (CacheEntryKind::Unknown, "unknown", "dataset"),
    ];

    for (kind, kind_json, suffix) in cases {
        let label = kind_json;
        let staged_dir = tmpdir.path().join(format!("{label}-entry"));
        fs::create_dir(&staged_dir).expect("staged dir");
        let cache_key = format!("{label}-key");
        let uri = format!("fixture://{label}");
        let revision = format!("{label}-revision");
        let digest = format!("sha256:{label}");

        let manifest = upsert_dataset_manifest(
            &staged_dir,
            kind.clone(),
            &cache_key,
            &uri,
            Some(&revision),
            Some(&digest),
        )
        .expect("upsert staged manifest through public wrapper");
        let sidecar = staged_dir.with_file_name(format!("{label}-entry.{suffix}.json"));
        let raw = fs::read_to_string(&sidecar).expect("staged sidecar");
        let staged_dir_json = serde_json::to_string(&staged_dir.display().to_string())
            .expect("serialize staged path");
        assert_eq!(manifest.kind, kind);
        assert_eq!(manifest.artifact_path, staged_dir.display().to_string());
        assert_eq!(manifest.cache_key, cache_key);
        assert_eq!(manifest.source_image, uri);
        assert_eq!(manifest.uri.as_deref(), Some(uri.as_str()));
        assert_eq!(manifest.revision.as_deref(), Some(revision.as_str()));
        assert_eq!(manifest.content_digest.as_deref(), Some(digest.as_str()));
        assert_eq!(manifest.created_at, manifest.last_used_at);
        assert_eq!(
            raw,
            format!(
                concat!(
                    "{{\n",
                    "  \"kind\": \"{}\",\n",
                    "  \"artifact_path\": {},\n",
                    "  \"service_names\": [],\n",
                    "  \"cache_key\": \"{}\",\n",
                    "  \"source_image\": \"{}\",\n",
                    "  \"registry\": null,\n",
                    "  \"prepare_commands\": [],\n",
                    "  \"prepare_env\": [],\n",
                    "  \"prepare_root\": null,\n",
                    "  \"prepare_mounts\": [],\n",
                    "  \"force_rebuild_due_to_mounts\": false,\n",
                    "  \"created_at\": {},\n",
                    "  \"last_used_at\": {},\n",
                    "  \"tool_version\": \"{}\",\n",
                    "  \"uri\": \"{}\",\n",
                    "  \"revision\": \"{}\",\n",
                    "  \"content_digest\": \"{}\"\n",
                    "}}"
                ),
                kind_json,
                staged_dir_json,
                cache_key,
                uri,
                manifest.created_at,
                manifest.last_used_at,
                env!("CARGO_PKG_VERSION"),
                uri,
                revision,
                digest,
            )
        );

        let mut seeded: CacheEntryManifest =
            serde_json::from_str(&raw).expect("parse staged sidecar");
        seeded.last_used_at = 0;
        fs::write(
            &sidecar,
            serde_json::to_string_pretty(&seeded).expect("serialize seeded manifest"),
        )
        .expect("seed old last-used timestamp");
        touch_dataset_manifest(&staged_dir, kind).expect("touch through public wrapper");
        let touched_raw = fs::read_to_string(&sidecar).expect("touched staged sidecar");
        let touched: CacheEntryManifest =
            serde_json::from_str(&touched_raw).expect("parse touched staged sidecar");
        assert_eq!(touched.created_at, manifest.created_at);
        assert!(touched.last_used_at > 0);
        seeded.last_used_at = touched.last_used_at;
        assert_eq!(
            touched_raw,
            serde_json::to_string_pretty(&seeded).expect("serialize expected touched manifest")
        );
    }
}

#[test]
fn cache_manifest_optional_fields_omitted_when_none() {
    // A Base manifest with no staged-input fields must serialize byte-for-byte
    // identically to the pre-CAS layout (no uri/revision/content_digest keys).
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("base.sqsh");
    let manifest = new_base_manifest(
        &artifact,
        &ImageSource::Remote("docker://redis:7".into()),
        "base-key",
    );
    let json = serde_json::to_string_pretty(&manifest).expect("serialize base manifest");
    assert!(
        !json.contains("\"uri\""),
        "uri key must be omitted when None"
    );
    assert!(
        !json.contains("\"revision\""),
        "revision key must be omitted when None"
    );
    assert!(
        !json.contains("\"content_digest\""),
        "content_digest key must be omitted when None"
    );
    // And it still parses (no required-field break for old/new readers).
    let parsed: CacheEntryManifest = serde_json::from_str(&json).expect("reparse");
    assert_eq!(parsed.kind, CacheEntryKind::Base);
    assert_eq!(parsed.uri, None);
}

#[test]
fn old_base_manifest_without_new_fields_still_loads() {
    // Simulate an on-disk manifest written by a pre-CAS tool version: it has
    // none of the new optional fields. It must deserialize cleanly.
    let raw = r#"{
        "kind": "base",
        "artifact_path": "/cache/base/redis.sqsh",
        "service_names": ["svc"],
        "cache_key": "base:docker://redis:7:0.1.0",
        "source_image": "docker://redis:7",
        "registry": "registry-1.docker.io",
        "prepare_commands": [],
        "prepare_env": [],
        "prepare_root": null,
        "prepare_mounts": [],
        "force_rebuild_due_to_mounts": false,
        "created_at": 100,
        "last_used_at": 200,
        "tool_version": "0.1.0"
    }"#;
    let manifest: CacheEntryManifest = serde_json::from_str(raw).expect("parse old manifest");
    assert_eq!(manifest.kind, CacheEntryKind::Base);
    assert_eq!(manifest.uri, None);
    assert_eq!(manifest.revision, None);
    assert_eq!(manifest.content_digest, None);
}

#[test]
fn prune_by_age_and_prune_all_unused_remove_staged_input_dirs() {
    // prune --age 0 removes a staged dir via remove_dir_all. Its permanent
    // advisory lock remains, so the kind-segment parent remains too.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = tmpdir.path();
    let ds_dir = seed_staged(cache, StagedInputKind::Dataset, "hf://org/cifar10");
    assert!(ds_dir.is_dir());
    let sidecar = dataset::sidecar_manifest_path_for_suffix(&ds_dir, "dataset");
    let lock = manifest_lock_path_for(&ds_dir);
    assert!(sidecar.is_file());
    assert!(lock.is_file());

    let pruned = prune_by_age(cache, 0).expect("prune age 0");
    assert_eq!(pruned.removed, vec![ds_dir.clone()]);
    assert!(!ds_dir.exists(), "staged dir removed via remove_dir_all");
    assert!(!sidecar.exists(), "sidecar removed");
    assert!(lock.is_file(), "permanent lock sidecar retained");
    assert!(
        cache.join("datasets").exists(),
        "lock keeps parent nonempty"
    );
    assert!(cache.exists(), "cache root never removed");

    // prune --all-unused removes a staged dir not referenced by the plan.
    let md_dir = seed_staged(cache, StagedInputKind::Model, "hf://org/llm");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: cache.to_path_buf(),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: crate::spec::SlurmConfig::default(),
        ordered_services: Vec::new(),
    };
    let pruned = prune_all_unused(cache, &plan).expect("prune unused");
    assert_eq!(pruned.removed, vec![md_dir.clone()]);
    assert!(!md_dir.exists());
}

#[test]
fn prune_all_unused_retains_hf_referenced_staged_dir() {
    // A staged dir referenced by an hf:// stage_in must survive --all-unused.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = tmpdir.path();
    let referenced = seed_staged(cache, StagedInputKind::Model, "hf://org/keep");
    let orphan = seed_staged(cache, StagedInputKind::Model, "hf://org/drop");
    let plan = RuntimePlan {
        name: "demo".into(),
        cache_dir: cache.to_path_buf(),
        runtime: crate::spec::RuntimeConfig::default(),
        slurm: crate::spec::SlurmConfig {
            stage_in: vec![crate::spec::StageInConfig {
                from: None,
                to: "/weights".into(),
                mode: crate::spec::StageMode::Copy,
                hf: Some(crate::spec::HfStageSource {
                    repo: "org/keep".into(),
                    revision: "v1".into(),
                    kind: crate::spec::HfStageKind::Model,
                }),
            }],
            ..crate::spec::SlurmConfig::default()
        },
        ordered_services: Vec::new(),
    };
    let pruned = prune_all_unused(cache, &plan).expect("prune unused");
    assert_eq!(
        pruned.removed,
        vec![orphan.clone()],
        "only the unreferenced staged dir is reaped"
    );
    assert!(referenced.is_dir(), "hf-referenced staged dir retained");
    assert!(!orphan.exists());
}

#[test]
fn scan_cache_lists_cluster_marker_only_staged_dir() {
    // A cluster-side hf:// download leaves only the in-dir completion marker
    // (no sibling sidecar); it must still be visible to `cache list`/`prune`.
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = tmpdir.path();
    let model_dir = cache.join("models").join("deadbeefcafe0000");
    fs::create_dir_all(&model_dir).expect("model dir");
    fs::write(model_dir.join(dataset::HF_COMPLETE_MARKER), b"").expect("marker");
    // The payload's own config.json must NOT be mistaken for a manifest.
    fs::write(model_dir.join("config.json"), b"{}").expect("inner config");

    let manifests = scan_cache(cache).expect("scan");
    assert_eq!(manifests.len(), 1, "one synthesized entry: {manifests:?}");
    assert_eq!(manifests[0].kind, CacheEntryKind::Model);
    assert_eq!(manifests[0].artifact_path, model_dir.display().to_string());
}

#[test]
fn prune_removes_marker_only_staged_entries() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let cache = tmpdir.path();

    let cas_dir = seed_staged(cache, StagedInputKind::Dataset, "hf://org/cifar10");
    let cas_sidecar = dataset::sidecar_manifest_path_for_suffix(&cas_dir, "dataset");
    fs::remove_file(&cas_sidecar).expect("remove rebuildable sidecar");
    assert!(cas_dir.join(dataset::STAGED_COMPLETE_MARKER).is_file());

    let hf_dir = cache.join("models").join("deadbeefcafe0000");
    fs::create_dir_all(&hf_dir).expect("hf dir");
    fs::write(hf_dir.join(dataset::HF_COMPLETE_MARKER), b"").expect("hf marker");

    let result = prune_by_age(cache, 0).expect("prune marker-only entries");
    assert!(result.removed.contains(&cas_dir));
    assert!(result.removed.contains(&hf_dir));
    assert!(!cas_dir.exists(), "CAS completion-only entry removed");
    assert!(!hf_dir.exists(), "HF marker-only entry removed");
}

#[test]
fn scan_cache_reports_corrupt_staged_completion_record() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let dir = seed_staged(tmpdir.path(), StagedInputKind::Dataset, "hf://org/cifar10");
    let marker = dir.join(dataset::STAGED_COMPLETE_MARKER);
    fs::write(&marker, b"{not-json").expect("corrupt marker");

    let error = scan_cache(tmpdir.path()).expect_err("corrupt completion must be visible");
    let detail = format!("{error:#}");
    assert!(detail.contains("failed to parse"), "{detail}");
    assert!(detail.contains(dataset::STAGED_COMPLETE_MARKER), "{detail}");
}

#[test]
fn staged_input_key_matches_module_layout() {
    let cache = Path::new("/shared/cache");
    let spec = StagedInputSpec::new(StagedInputKind::Dataset, "hf://org/x", None);
    let key = dataset_cache_key(&spec);
    assert_eq!(
        staged_input_dir(cache, StagedInputKind::Dataset, &key),
        cache.join("datasets").join(&key)
    );
}

#[test]
fn scan_cache_and_prune_track_source_snapshots() {
    // A source snapshot staged via the CAS is discovered by scan_cache as a
    // Source entry pointing at the staged DIRECTORY, and is prunable. Guards
    // the discovery/label touch points patched for CacheEntryKind::Source.
    let tmp = tempfile::tempdir().expect("tmp");
    let work = tmp.path().join("work");
    let cache = tmp.path().join("cache");
    fs::create_dir_all(work.join("src")).expect("work dir");
    fs::write(work.join("src/main.rs"), b"fn main() {}").expect("src");

    let snap = crate::cache::source::stage_source(&work, &cache).expect("stage");

    let scanned = scan_cache(&cache).expect("scan");
    assert_eq!(scanned.len(), 1, "one source entry discovered: {scanned:?}");
    assert_eq!(scanned[0].kind, CacheEntryKind::Source);
    assert_eq!(scanned[0].artifact_path, snap.dir.display().to_string());
    assert!(Path::new(&scanned[0].artifact_path).is_dir());
    // The inner source file must NOT be parsed as (or descended into for) a manifest.
    assert!(
        !scanned.iter().any(|m| m.artifact_path.ends_with("main.rs")),
        "scan must not descend into the source snapshot dir"
    );

    let pruned = prune_by_age(&cache, 0).expect("prune");
    assert_eq!(pruned.removed, vec![snap.dir.clone()]);
    assert!(!snap.dir.exists(), "source snapshot dir removed");
    assert!(
        !dataset::sidecar_manifest_path_for_suffix(&snap.dir, "source").exists(),
        "source sidecar removed"
    );
}

#[test]
fn prune_reaps_empty_transient_scratch_dirs_without_touching_active_ones() {
    let tmp = tempfile::tempdir().expect("tmp");
    let cache = tmp.path().join("cache");
    let stale_enroot = cache.join("enroot/tmp/hpc-compose-enroot-999991");
    let stale_sif = cache.join("enroot/tmp/hpc-compose-sif-sandbox-999992");
    let stale_data = cache.join("enroot/tmp/hpc-compose-enroot-data-999991");
    let active_enroot = cache.join("enroot/tmp/hpc-compose-enroot-999993");
    let reserved = [
        "hpc-compose-enroot-999991-1234-0",
        "hpc-compose-enroot-data-999991-1234-1",
        "hpc-compose-sif-sandbox-999991-1234-2",
        "hpc-compose-enroot-custom",
    ]
    .map(|name| cache.join("enroot/tmp").join(name));
    for path in &reserved {
        fs::create_dir_all(path).expect("empty scratch");
    }
    fs::create_dir_all(&stale_enroot).expect("stale enroot");
    fs::create_dir_all(&stale_sif).expect("stale sif");
    fs::create_dir_all(&stale_data).expect("stale data");
    fs::create_dir_all(&active_enroot).expect("active enroot");
    fs::write(active_enroot.join("in-flight"), b"busy").expect("active marker");

    prune_by_age(&cache, 30).expect("prune");

    assert!(!stale_enroot.exists(), "empty enroot scratch dir reaped");
    assert!(!stale_sif.exists(), "empty sif sandbox dir reaped");
    assert!(!stale_data.exists(), "empty enroot data dir reaped");
    for path in &reserved {
        assert!(path.is_dir(), "reserved or unrelated directory {path:?}");
    }
    assert!(
        active_enroot.join("in-flight").is_file(),
        "non-empty concurrent scratch dir must not be removed"
    );
}

#[cfg(unix)]
#[test]
fn tracked_image_purge_preserves_replaced_files_symlinks_and_directories() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("cache");
    let images = cache.join("base");
    fs::create_dir_all(&images).unwrap();
    let key = "a".repeat(64);
    let image = images.join("aaaaaaaaaaaaaaaa-demo.sqsh");
    let outside = dir.path().join("input.sqsh");
    fs::write(&image, "image").unwrap();
    fs::write(&outside, "user").unwrap();
    upsert_base_manifest(&image, "app", &ImageSource::Remote("demo".into()), &key).unwrap();
    let plan = TrackedImagePurge::plan(&cache, std::slice::from_ref(&image), &[]).unwrap();
    assert_eq!(plan.paths(), std::slice::from_ref(&image));
    // A replacement root can contain byte-identical images and sidecars.
    let original = dir.path().join("original");
    let replacement = dir.path().join("replacement");
    fs::create_dir_all(replacement.join("base")).unwrap();
    for path in [&image, &manifest_path_for(&image)] {
        fs::copy(path, replacement.join(path.strip_prefix(&cache).unwrap())).unwrap();
    }
    fs::rename(&cache, &original).unwrap();
    symlink(&replacement, &cache).unwrap();
    assert!(plan.execute(&[]).unwrap().is_empty());
    assert!(image.is_file());
    fs::remove_file(&cache).unwrap();
    fs::rename(&original, &cache).unwrap();
    fs::write(&image, "user").unwrap();
    assert!(plan.execute(&[]).unwrap().is_empty());
    assert_eq!(fs::read_to_string(&image).unwrap(), "user");
    fs::remove_file(&image).unwrap();
    symlink(&outside, &image).unwrap();
    assert!(plan.execute(&[]).unwrap().is_empty());
    assert!(image.is_symlink());
    fs::remove_file(&image).unwrap();
    fs::create_dir(&image).unwrap();
    fs::write(image.join("payload"), "user").unwrap();
    assert!(plan.execute(&[]).unwrap().is_empty());
    assert!(image.join("payload").is_file());
    assert!(outside.is_file());
}

#[test]
fn stage_source_excludes_nested_generated_state_under_custom_hpc_compose_dir() {
    let tmp = tempfile::tempdir().expect("tmp");
    let work = tmp.path().join("work");
    let cache = tmp.path().join("cache");

    let write_rel = |rel: &str, body: &[u8]| {
        let path = work.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("mkdir");
        }
        fs::write(path, body).expect("write");
    };

    write_rel("src/main.rs", b"fn main() {}");
    write_rel(".hpc-compose/settings.toml", b"profile = \"dev\"\n");
    write_rel(".hpc-compose/custom/notes.txt", b"authored");
    write_rel(
        ".hpc-compose/custom/.hpc-compose/settings.toml",
        b"profile = \"nested\"\n",
    );
    write_rel(".hpc-compose/custom/.hpc-compose/jobs/123.json", b"{}");
    write_rel(".hpc-compose/.hpc-compose/jobs/456.json", b"{}");
    write_rel(".hpc-compose/custom/.hpc-compose/98765/state.json", b"{}");
    write_rel(".hpc-compose/custom/.hpc-compose/latest.json", b"{}");

    let snap = crate::cache::source::stage_source(&work, &cache).expect("stage");

    for kept in [
        "src/main.rs",
        ".hpc-compose/settings.toml",
        ".hpc-compose/custom/notes.txt",
        ".hpc-compose/custom/.hpc-compose/settings.toml",
    ] {
        assert!(
            snap.dir.join(kept).is_file(),
            "authored path '{kept}' should be kept in snapshot"
        );
    }
    for excluded in [
        ".hpc-compose/custom/.hpc-compose/jobs/123.json",
        ".hpc-compose/.hpc-compose/jobs/456.json",
        ".hpc-compose/custom/.hpc-compose/98765/state.json",
        ".hpc-compose/custom/.hpc-compose/latest.json",
    ] {
        assert!(
            !snap.dir.join(excluded).exists(),
            "nested generated path '{excluded}' must be excluded from snapshot"
        );
    }
}

#[test]
fn prepared_manifest_rebuild_clears_stale_base_content_digest_when_absent() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let artifact = tmpdir.path().join("prepared.sqsh");
    fs::write(&artifact, b"first-build").expect("write artifact");
    let source = ImageSource::Remote("docker://python:3.12".into());
    let prepare = PreparedImageSpec {
        root: false,
        commands: vec!["pip install numpy".into()],
        env: vec![("PIP_NO_CACHE_DIR".into(), "1".into())],
        mounts: Vec::new(),
        force_rebuild: false,
    };

    let first = upsert_prepared_manifest_with_digest(
        &artifact,
        "trainer",
        &source,
        "prep-key",
        &prepare,
        Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
        true,
    )
    .expect("first upsert");
    assert_eq!(
        first.base_content_digest.as_deref(),
        Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );

    // Non-recomputing metadata touch without a base digest retains the recorded one.
    let touched = upsert_prepared_manifest_with_digest(
        &artifact, "trainer", &source, "prep-key", &prepare, None, false,
    )
    .expect("touch upsert");
    assert_eq!(
        touched.base_content_digest.as_deref(),
        Some("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
    );

    // Rebuilding without a known base digest must clear the stale value rather than carrying it over.
    let rebuilt = upsert_prepared_manifest_with_digest(
        &artifact, "trainer", &source, "prep-key", &prepare, None, true,
    )
    .expect("rebuild upsert");
    assert_eq!(rebuilt.base_content_digest, None);
    assert!(rebuilt.prepare_recipe_sha256.is_some());
}
