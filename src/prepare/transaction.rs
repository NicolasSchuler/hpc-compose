//! Locking and atomic staging/publication transactions for image artifacts.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};

use super::options::{ArtifactAction, ArtifactStatus, PrepareReporter};
use crate::cache::{
    CacheEntryKind, acquire_image_artifact_build_lock_with_wait_notice,
    image_artifact_is_committed, touch_manifest_returning_digests,
    upsert_base_manifest_with_digest, upsert_prepared_manifest_with_digest,
};
use crate::planner::PreparedImageSpec;
use crate::runtime_plan::{RuntimePlan, RuntimeService};
use crate::time_util::unix_timestamp_nanos;
use crate::tracked_paths::artifact_digest_cache_path;

/// Persisted `(path, size, mtime, dev, ino, ctime) -> sha256` cache sidecar
/// written alongside prepared container artifacts so `runtime.verify.at_launch`
/// can reuse the digest without re-hashing unchanged multi-GB images on every
/// render (`PERF-17`).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct ArtifactDigestCacheEntry {
    path: String,
    size_bytes: u64,
    mtime_secs: u64,
    mtime_nanos: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dev: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ino: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ctime_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ctime_nanos: Option<i64>,
    sha256: String,
}

fn artifact_mtime(meta: &fs::Metadata) -> Option<(u64, u32)> {
    let modified = meta.modified().ok()?;
    let dur = modified.duration_since(std::time::UNIX_EPOCH).ok()?;
    Some((dur.as_secs(), dur.subsec_nanos()))
}

fn artifact_unix_identity(
    meta: &fs::Metadata,
) -> (Option<u64>, Option<u64>, Option<i64>, Option<i64>) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (
            Some(meta.dev()),
            Some(meta.ino()),
            Some(meta.ctime()),
            Some(meta.ctime_nsec()),
        )
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        (None, None, None, None)
    }
}

fn canonical_or_display_path(path: &Path) -> String {
    fs::canonicalize(path)
        .unwrap_or_else(|_| path.to_path_buf())
        .display()
        .to_string()
}

pub(super) fn write_artifact_digest_cache(target: &Path, sha256: &str) {
    if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return;
    }
    let Ok(meta) = fs::metadata(target) else {
        return;
    };
    if !meta.is_file() {
        return;
    }
    let Some((mtime_secs, mtime_nanos)) = artifact_mtime(&meta) else {
        return;
    };
    let (dev, ino, ctime_secs, ctime_nanos) = artifact_unix_identity(&meta);
    let entry = ArtifactDigestCacheEntry {
        path: canonical_or_display_path(target),
        size_bytes: meta.len(),
        mtime_secs,
        mtime_nanos,
        dev,
        ino,
        ctime_secs,
        ctime_nanos,
        sha256: sha256.to_ascii_lowercase(),
    };
    if let Ok(bytes) = serde_json::to_vec(&entry) {
        let cache_path = artifact_digest_cache_path(target);
        let _ = crate::secure_io::write_atomic(&cache_path, &bytes, true);
    }
}

fn remove_artifact_digest_cache_if_exists(target: &Path) {
    let cache_path = artifact_digest_cache_path(target);
    let _ = fs::remove_file(cache_path);
}

/// Phase reported while another hpc-compose process holds the build lock for
/// the same image artifact.
pub(super) const WAITING_FOR_BUILD_LOCK_PHASE: &str = "waiting for another hpc-compose build";

/// How long a contended build lock stays silent before prepare reports that it
/// is waiting for another hpc-compose build of the same artifact.
const BUILD_LOCK_NOTICE_AFTER: Duration = Duration::from_secs(2);

/// Acquires the per-artifact build lock, reporting a waiting phase for
/// `service` when another process keeps it busy for more than a moment, and
/// mapping a Ctrl-C during the wait to an interrupted error.
fn acquire_build_lock_reporting_wait(
    target: &Path,
    service: &str,
    reporter: &dyn PrepareReporter,
) -> Result<crate::secure_io::StrictFlockGuard> {
    acquire_build_lock_reporting_wait_after(target, service, reporter, BUILD_LOCK_NOTICE_AFTER)
}

fn acquire_build_lock_reporting_wait_after(
    target: &Path,
    service: &str,
    reporter: &dyn PrepareReporter,
    notice_after: Duration,
) -> Result<crate::secure_io::StrictFlockGuard> {
    let on_wait = || reporter.step_started(service, WAITING_FOR_BUILD_LOCK_PHASE);
    let notice = crate::secure_io::LockWaitNotice {
        after: notice_after,
        notify: &on_wait,
    };
    acquire_image_artifact_build_lock_with_wait_notice(target, Some(notice)).map_err(|err| {
        if crate::interrupt::is_interrupted() {
            crate::interrupt::InterruptedError::new(
                "prepare",
                format!("stopped waiting for the image build lock of service '{service}'"),
            )
            .into()
        } else {
            err
        }
    })
}

pub(super) fn create_cache_dirs(plan: &RuntimePlan) -> Result<()> {
    for path in [
        plan.cache_dir.join("base"),
        plan.cache_dir.join("prepared"),
        plan.cache_dir.join("datasets"),
        plan.cache_dir.join("models"),
        plan.cache_dir.join("enroot/cache"),
        plan.cache_dir.join("enroot/data"),
        plan.cache_dir.join("enroot/tmp"),
    ] {
        fs::create_dir_all(&path).context(format!(
            "failed to create cache directory {}",
            path.display()
        ))?;
    }
    Ok(())
}

/// Reserve a fresh, owner-only directory. A PID in the prefix is useful for
/// diagnostics but is not unique across login nodes or overlapping calls.
pub(super) fn create_private_scratch_dir(prefix: &Path) -> Result<PathBuf> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    ensure_parent_dir(prefix)?;
    let mut builder = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    for _ in 0..32 {
        let sequence = SEQUENCE.fetch_add(1, Ordering::Relaxed);
        let mut candidate = prefix.as_os_str().to_os_string();
        candidate.push(format!("-{}-{sequence}", unix_timestamp_nanos()));
        let path = PathBuf::from(candidate);
        match builder.create(&path) {
            Ok(()) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => {
                return Err(error).with_context(|| {
                    format!(
                        "failed to create private preparation directory {}",
                        path.display()
                    )
                });
            }
        }
    }
    bail!(
        "could not reserve a private preparation directory with prefix {}",
        prefix.display()
    )
}

pub(super) fn ensure_parent_dir(path: &Path) -> Result<()> {
    let parent = path.parent().context(format!(
        "path '{}' does not have a parent directory",
        path.display()
    ))?;
    fs::create_dir_all(parent).context(format!("failed to create {}", parent.display()))?;
    Ok(())
}

pub(super) struct BaseArtifactOutcome {
    pub(super) action: ArtifactAction,
    pub(super) artifact_sha256: Option<String>,
    pub(super) registry_digest: Option<String>,
    pub(super) verification: Option<crate::trust::ContainerVerificationReceipt>,
}

/// Checks that a reused cached artifact on disk still matches the SHA-256
/// digest recorded in its committed sidecar manifest (and any prior
/// verification receipt). Must be called while holding the per-artifact build
/// lock so a concurrent tamper or partial write cannot pass unnoticed.
fn verify_cached_artifact_integrity_locked(
    target: &Path,
    expected_content_digest: Option<&str>,
    existing_verification: Option<&crate::trust::ContainerVerificationReceipt>,
    expected_trust_root_sha256: Option<&str>,
) -> Result<String> {
    let actual_sha256 = crate::cache::sha256_artifact_file(target).with_context(|| {
        format!(
            "cached container artifact '{}' is missing or unreadable during integrity check",
            target.display()
        )
    })?;
    if let Some(expected) = expected_content_digest
        && !expected.is_empty()
        && actual_sha256 != expected
    {
        bail!(
            "cached container artifact '{}' failed integrity check under lock: expected sha256 {expected}, found {actual_sha256} (artifact was modified after import; run `hpc-compose prepare --force-rebuild` or remove the tampered cache entry)",
            target.display()
        );
    }
    if let Some(receipt) = existing_verification {
        if !receipt.verified_artifact_sha256.is_empty()
            && actual_sha256 != receipt.verified_artifact_sha256
        {
            bail!(
                "cached container artifact '{}' does not match its recorded verification receipt: expected sha256 {}, found {actual_sha256}",
                target.display(),
                receipt.verified_artifact_sha256
            );
        }
        if let (Some(expected_root), Some(recorded_root)) = (
            expected_trust_root_sha256,
            receipt.trust_root_sha256.as_deref(),
        ) && expected_root != recorded_root
        {
            bail!(
                "cached container artifact '{}' was verified against a different trust root (recorded {recorded_root}, active policy requires {expected_root}); re-run with `--force-rebuild` or update `runtime.verify.key`",
                target.display()
            );
        }
    }
    Ok(actual_sha256)
}

pub(super) struct BaseArtifactTransaction<'a> {
    pub(super) target: &'a Path,
    pub(super) service: &'a RuntimeService,
    pub(super) cache_key: &'a str,
    pub(super) force_rebuild: bool,
    pub(super) verify_cache_integrity: bool,
    pub(super) expected_trust_root_sha256: Option<&'a str>,
    pub(super) reporter: &'a dyn PrepareReporter,
}

pub(super) fn run_base_artifact_transaction(
    tx: &BaseArtifactTransaction<'_>,
    refreshed: &mut HashSet<PathBuf>,
    build: impl FnOnce(&Path) -> Result<()>,
) -> Result<BaseArtifactOutcome> {
    let target = tx.target;
    let service = tx.service;
    let cache_key = tx.cache_key;
    let force_rebuild = tx.force_rebuild;
    let verify_cache_integrity = tx.verify_cache_integrity;
    let expected_trust_root_sha256 = tx.expected_trust_root_sha256;
    let reporter = tx.reporter;
    ensure_parent_dir(target)?;
    let _build_lock = acquire_build_lock_reporting_wait(target, &service.name, reporter)?;
    let committed = image_artifact_is_committed(target, CacheEntryKind::Base, cache_key);
    let needs_build = !committed || (force_rebuild && !refreshed.contains(target));
    let action = if needs_build {
        crate::cache::remove_manifest_if_exists(target)?;
        remove_artifact_digest_cache_if_exists(target);
        build_and_publish_artifact(target, build)?;
        refreshed.insert(target.to_path_buf());
        ArtifactAction::Built
    } else {
        ArtifactAction::Reused
    };
    let had_existing_digest = !needs_build
        && crate::cache::load_manifest_if_exists(target)
            .ok()
            .flatten()
            .and_then(|manifest| manifest.content_digest)
            .is_some();
    let manifest = upsert_base_manifest_with_digest(
        target,
        &service.name,
        &service.source,
        cache_key,
        needs_build,
    )?;
    let verified_sha = if !needs_build && verify_cache_integrity {
        Some(verify_cached_artifact_integrity_locked(
            target,
            manifest.content_digest.as_deref(),
            manifest.verification.as_ref(),
            expected_trust_root_sha256,
        )?)
    } else {
        None
    };
    if let Some(sha) = verified_sha.as_deref() {
        write_artifact_digest_cache(target, sha);
    } else if (needs_build || !had_existing_digest)
        && let Some(sha) = manifest.content_digest.as_deref()
    {
        write_artifact_digest_cache(target, sha);
    }
    Ok(BaseArtifactOutcome {
        action,
        artifact_sha256: manifest.content_digest,
        registry_digest: manifest.registry_digest,
        verification: manifest.verification,
    })
}

pub(super) struct PreparedArtifactTransaction<'a> {
    pub(super) service: &'a RuntimeService,
    pub(super) prepare: &'a PreparedImageSpec,
    pub(super) cache_key: &'a str,
    pub(super) base_artifact_sha256: Option<&'a str>,
    pub(super) force_rebuild: bool,
    pub(super) verify_cache_integrity: bool,
    pub(super) expected_trust_root_sha256: Option<&'a str>,
    pub(super) reporter: &'a dyn PrepareReporter,
}

pub(super) fn run_prepared_artifact_transaction(
    tx: &PreparedArtifactTransaction<'_>,
    build: impl FnOnce(&Path) -> Result<()>,
) -> Result<ArtifactStatus> {
    let service = tx.service;
    let prepare = tx.prepare;
    let cache_key = tx.cache_key;
    let base_artifact_sha256 = tx.base_artifact_sha256;
    let force_rebuild = tx.force_rebuild;
    let reporter = tx.reporter;
    let forced_by_mounts = prepare.force_rebuild;
    ensure_parent_dir(&service.runtime_image)?;
    let _build_lock =
        acquire_build_lock_reporting_wait(&service.runtime_image, &service.name, reporter)?;
    let committed =
        image_artifact_is_committed(&service.runtime_image, CacheEntryKind::Prepared, cache_key);
    let should_rebuild = force_rebuild || forced_by_mounts || !committed;
    if should_rebuild {
        crate::cache::remove_manifest_if_exists(&service.runtime_image)?;
        remove_artifact_digest_cache_if_exists(&service.runtime_image);
        build_and_publish_artifact(&service.runtime_image, build)?;
        let note = if force_rebuild {
            Some("rebuilt because --force/--force-rebuild was requested".to_string())
        } else if forced_by_mounts {
            Some("rebuilt because prepare.mounts are present".to_string())
        } else {
            None
        };
        let manifest = upsert_prepared_manifest_with_digest(
            &service.runtime_image,
            &service.name,
            &service.source,
            cache_key,
            prepare,
            base_artifact_sha256,
            true,
        )?;
        if let Some(sha) = manifest.content_digest.as_deref() {
            write_artifact_digest_cache(&service.runtime_image, sha);
        }
        Ok(ArtifactStatus {
            path: service.runtime_image.clone(),
            action: ArtifactAction::Built,
            note,
            artifact_sha256: manifest.content_digest,
            registry_digest: manifest.registry_digest,
            base_artifact_sha256: manifest.base_content_digest,
            prepare_recipe_sha256: manifest.prepare_recipe_sha256,
            verification: manifest.verification,
        })
    } else {
        let had_existing_digest = crate::cache::load_manifest_if_exists(&service.runtime_image)
            .ok()
            .flatten()
            .and_then(|manifest| manifest.content_digest)
            .is_some();
        let digests = touch_manifest_returning_digests(&service.runtime_image)?;
        let verified_sha = if tx.verify_cache_integrity {
            Some(verify_cached_artifact_integrity_locked(
                &service.runtime_image,
                digests.content_digest.as_deref(),
                digests.verification.as_ref(),
                tx.expected_trust_root_sha256,
            )?)
        } else {
            None
        };
        if let Some(sha) = verified_sha.as_deref() {
            write_artifact_digest_cache(&service.runtime_image, sha);
        } else if !had_existing_digest && let Some(sha) = digests.content_digest.as_deref() {
            write_artifact_digest_cache(&service.runtime_image, sha);
        }
        Ok(ArtifactStatus {
            path: service.runtime_image.clone(),
            action: ArtifactAction::Reused,
            note: None,
            artifact_sha256: digests.content_digest,
            registry_digest: digests.registry_digest,
            base_artifact_sha256: digests
                .base_content_digest
                .or_else(|| base_artifact_sha256.map(str::to_string)),
            prepare_recipe_sha256: digests
                .prepare_recipe_sha256
                .or_else(|| Some(crate::cache::compute_prepare_recipe_sha256(prepare))),
            verification: digests.verification,
        })
    }
}

/// Runs an external image build against a unique sibling staging path and only
/// exposes its output at `target` after the tool exits successfully.
fn build_and_publish_artifact(
    target: &Path,
    build: impl FnOnce(&Path) -> Result<()>,
) -> Result<()> {
    ensure_parent_dir(target)?;
    let staging = temporary_artifact_staging_path(target);
    if fs::symlink_metadata(&staging).is_ok() {
        bail!(
            "refusing to reuse pre-existing image staging path {}",
            staging.display()
        );
    }
    let build_result = build(&staging);
    if let Err(error) = build_result {
        let _ = fs::remove_file(&staging);
        return Err(error);
    }

    let metadata = fs::symlink_metadata(&staging).with_context(|| {
        format!(
            "image build succeeded but did not produce staging artifact {}",
            staging.display()
        )
    })?;
    if !metadata.file_type().is_file() {
        let _ = fs::remove_file(&staging);
        bail!(
            "image build staging output '{}' is not a regular file",
            staging.display()
        );
    }
    if let Err(error) = fs::rename(&staging, target) {
        let _ = fs::remove_file(&staging);
        return Err(error).with_context(|| {
            format!(
                "failed to atomically publish image artifact {} to {}",
                staging.display(),
                target.display()
            )
        });
    }
    Ok(())
}

/// Collision-resistant sibling path that preserves the final extension because
/// some image tools infer their output format from `.sqsh`/`.sif`.
pub(super) fn temporary_artifact_staging_path(target: &Path) -> PathBuf {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = unix_timestamp_nanos();
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let stem = target
        .file_stem()
        .and_then(|value| value.to_str())
        .unwrap_or("artifact");
    let extension = target
        .extension()
        .and_then(|value| value.to_str())
        .map(|value| format!(".{value}"))
        .unwrap_or_default();
    target.with_file_name(format!(
        ".{stem}.hpc-compose-stage-{}-{nanos}-{seq}{extension}",
        std::process::id()
    ))
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::sync::mpsc;
    use std::time::Duration;

    use super::*;

    /// Records waiting phases and releases the competing builder's lock as
    /// soon as the waiting phase is reported.
    struct ReleasingReporter {
        started: RefCell<Vec<(String, String)>>,
        release: mpsc::Sender<()>,
    }

    impl PrepareReporter for ReleasingReporter {
        fn step_started(&self, service: &str, phase: &str) {
            self.started
                .borrow_mut()
                .push((service.to_string(), phase.to_string()));
            let _ = self.release.send(());
        }
    }

    fn hold_build_lock(target: &Path) -> (mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let held = crate::cache::acquire_image_artifact_build_lock(target).expect("first builder");
        let (release, released) = mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            let _held = held;
            let _ = released.recv_timeout(Duration::from_secs(10));
        });
        (release, holder)
    }

    #[test]
    fn build_lock_wait_reports_waiting_phase_while_another_builder_holds_it() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let target = tmpdir.path().join("base/app.sqsh");
        ensure_parent_dir(&target).expect("parent");
        let (release, holder) = hold_build_lock(&target);
        let reporter = ReleasingReporter {
            started: RefCell::new(Vec::new()),
            release,
        };

        let guard = acquire_build_lock_reporting_wait_after(
            &target,
            "app",
            &reporter,
            Duration::from_millis(50),
        )
        .expect("lock acquired after the other builder released it");
        holder.join().expect("holder thread");
        assert_eq!(
            reporter.started.borrow().as_slice(),
            [("app".to_string(), WAITING_FOR_BUILD_LOCK_PHASE.to_string())]
        );
        drop(guard);

        // An uncontended lock never reports a wait.
        let (release, _released) = mpsc::channel();
        let quiet = ReleasingReporter {
            started: RefCell::new(Vec::new()),
            release,
        };
        let _guard =
            acquire_build_lock_reporting_wait_after(&target, "app", &quiet, Duration::ZERO)
                .expect("uncontended lock");
        assert!(quiet.started.borrow().is_empty());
    }

    #[test]
    fn build_lock_wait_stops_with_interrupted_error_on_ctrl_c() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let target = tmpdir.path().join("base/app.sqsh");
        ensure_parent_dir(&target).expect("parent");
        let held = crate::cache::acquire_image_artifact_build_lock(&target).expect("first builder");
        let (release, _released) = mpsc::channel();
        let reporter = ReleasingReporter {
            started: RefCell::new(Vec::new()),
            release,
        };

        let _interrupt = crate::interrupt::test_support::SimulatedInterrupt::start();
        let err = acquire_build_lock_reporting_wait_after(
            &target,
            "app",
            &reporter,
            Duration::from_secs(60),
        )
        .expect_err("Ctrl-C must stop the wait");
        let interrupted = err
            .downcast_ref::<crate::interrupt::InterruptedError>()
            .expect("interrupted error");
        assert_eq!(interrupted.phase, "prepare");
        assert!(interrupted.detail.contains("'app'"), "{interrupted}");
        drop(held);
    }

    fn dummy_service(runtime_image: PathBuf) -> RuntimeService {
        RuntimeService {
            read_only: false,
            name: "app".to_string(),
            runtime_image,
            execution: crate::planner::ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: crate::spec::ServiceFailurePolicy::default(),
            placement: crate::planner::ServicePlacement::default(),
            slurm: crate::spec::ServiceSlurmConfig::default(),
            prepare: None,
            source: crate::planner::ImageSource::Remote("docker://alpine:3.20".to_string()),
        }
    }

    #[test]
    fn digest_cache_records_unix_identity_at_0600_and_never_stamps_unverified_reuse() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let target = tmpdir.path().join("base/app.sqsh");
        let service = dummy_service(target.clone());
        let cache_key = "a".repeat(64);
        let mut refreshed = HashSet::new();
        let reporter = super::super::options::NoopPrepareReporter;

        // 1. Fresh build writes the digest cache sidecar with 0600 mode and Unix identity fields.
        let base_tx = BaseArtifactTransaction {
            target: &target,
            service: &service,
            cache_key: &cache_key,
            force_rebuild: false,
            verify_cache_integrity: false,
            expected_trust_root_sha256: None,
            reporter: &reporter,
        };
        let built = run_base_artifact_transaction(&base_tx, &mut refreshed, |staging| {
            fs::write(staging, b"original-image-bytes").expect("write staging");
            Ok(())
        })
        .expect("initial build");
        assert_eq!(built.action, ArtifactAction::Built);
        let original_sha = built.artifact_sha256.expect("built sha");

        let cache_path = artifact_digest_cache_path(&target);
        assert!(cache_path.is_file(), "fresh build must write digest cache");
        let entry: ArtifactDigestCacheEntry =
            serde_json::from_slice(&fs::read(&cache_path).expect("read cache")).expect("parse");
        assert_eq!(entry.sha256, original_sha);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let target_meta = fs::metadata(&target).expect("target meta");
            assert_eq!(entry.dev, Some(target_meta.dev()));
            assert_eq!(entry.ino, Some(target_meta.ino()));
            assert_eq!(entry.ctime_secs, Some(target_meta.ctime()));
            assert_eq!(entry.ctime_nanos, Some(target_meta.ctime_nsec()));
            let cache_mode = fs::metadata(&cache_path)
                .expect("cache meta")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(cache_mode, 0o600, "digest cache sidecar must be 0o600");
        }

        // 2. Remove the sidecar and tamper with the on-disk image; an unverified
        //    reuse MUST NOT stamp the old unverified manifest digest onto the
        //    tampered file's new metadata.
        fs::remove_file(&cache_path).expect("remove cache");
        fs::write(&target, b"tampered-image-bytes-longer").expect("tamper target");
        let reused = run_base_artifact_transaction(&base_tx, &mut refreshed, |_| {
            panic!("must not rebuild on reuse")
        })
        .expect("unverified reuse");
        assert_eq!(reused.action, ArtifactAction::Reused);
        assert!(
            !cache_path.exists(),
            "unverified reuse must never stamp an unverified manifest digest onto disk metadata"
        );

        // 3. Verified reuse (`verify_cache_integrity = true`) detects the tampering
        //    and refuses to write the sidecar; restoring the bytes lets verified
        //    reuse succeed and refresh the digest cache sidecar.
        let verified_tx = BaseArtifactTransaction {
            verify_cache_integrity: true,
            ..base_tx
        };
        let tamper_err = run_base_artifact_transaction(&verified_tx, &mut refreshed, |_| {
            panic!("must not rebuild")
        })
        .err()
        .expect("verified reuse must catch tampering");
        assert!(tamper_err.to_string().contains("failed integrity check"));
        assert!(!cache_path.exists());

        fs::write(&target, b"original-image-bytes").expect("restore original bytes");
        let verified = run_base_artifact_transaction(&verified_tx, &mut refreshed, |_| {
            panic!("must not rebuild")
        })
        .expect("verified reuse after restore");
        assert_eq!(verified.action, ArtifactAction::Reused);
        assert!(
            cache_path.is_file(),
            "verified reuse should write fresh digest cache"
        );

        // 4. Prepared artifact unverified reuse likewise never stamps an old digest
        //    onto tampered disk bytes.
        let prepared_img = tmpdir.path().join("prepared/app.sqsh");
        let prep_spec = PreparedImageSpec {
            commands: vec!["echo prep".to_string()],
            mounts: Vec::new(),
            env: Vec::new(),
            root: false,
            force_rebuild: false,
        };
        let mut prep_service = dummy_service(prepared_img.clone());
        prep_service.prepare = Some(prep_spec.clone());
        let prep_tx = PreparedArtifactTransaction {
            service: &prep_service,
            prepare: &prep_spec,
            cache_key: &cache_key,
            base_artifact_sha256: Some(&original_sha),
            force_rebuild: false,
            verify_cache_integrity: false,
            expected_trust_root_sha256: None,
            reporter: &reporter,
        };
        let prep_built = run_prepared_artifact_transaction(&prep_tx, |staging| {
            fs::write(staging, b"prepared-bytes").expect("write prepared staging");
            Ok(())
        })
        .expect("build prepared");
        assert_eq!(prep_built.action, ArtifactAction::Built);
        let prep_cache = artifact_digest_cache_path(&prepared_img);
        assert!(prep_cache.is_file());

        fs::remove_file(&prep_cache).expect("remove prepared cache");
        fs::write(&prepared_img, b"tampered-prepared-bytes").expect("tamper prepared");
        let prep_reused = run_prepared_artifact_transaction(&prep_tx, |_| {
            panic!("must not rebuild prepared on reuse")
        })
        .expect("unverified prepared reuse");
        assert_eq!(prep_reused.action, ArtifactAction::Reused);
        assert!(
            !prep_cache.exists(),
            "unverified prepared reuse must not stamp an unverified digest onto disk metadata"
        );
    }
}
