//! Read-only cache state derived from the artifacts visible at observation time.

use std::path::Path;

use super::manifest::{CacheEntryKind, image_artifact_is_committed};
use crate::planner::ImageSource;
use crate::runtime_plan::{RuntimeService, base_image_cache_key, prepared_image_cache_key};
use crate::spec::RuntimeBackend;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ArtifactPresence {
    Present,
    Missing,
}

impl ArtifactPresence {
    pub(crate) fn is_present(self) -> bool {
        matches!(self, Self::Present)
    }

    pub(crate) fn cache_state_label(self) -> &'static str {
        match self {
            Self::Present => "cache hit",
            Self::Missing => "cache miss",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReuseExpectation {
    RebuildOnPrepare,
    CacheHit,
    CacheMiss,
    LocalImagePresent,
    LocalImageMissing,
    HostRuntime,
}

impl ReuseExpectation {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::RebuildOnPrepare => "rebuild on prepare",
            Self::CacheHit => "cache hit",
            Self::CacheMiss => "cache miss",
            Self::LocalImagePresent => "local image present",
            Self::LocalImageMissing => "local image missing",
            Self::HostRuntime => "host runtime",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RebuildReason {
    PrepareMountsPresent,
    RuntimeArtifactUncommitted,
}

impl RebuildReason {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::PrepareMountsPresent => "prepare.mounts are present",
            Self::RuntimeArtifactUncommitted => "runtime cache artifact is missing or uncommitted",
        }
    }
}

pub(crate) fn artifact_presence(path: &Path) -> ArtifactPresence {
    if path.is_file() {
        ArtifactPresence::Present
    } else {
        ArtifactPresence::Missing
    }
}

pub(crate) fn base_image_presence(path: &Path, service: &RuntimeService) -> ArtifactPresence {
    if image_artifact_is_committed(path, CacheEntryKind::Base, &base_image_cache_key(service)) {
        ArtifactPresence::Present
    } else {
        ArtifactPresence::Missing
    }
}

/// Whether the image needed for launch is ready. Direct local inputs have no
/// cache sidecar. A prepared image only needs its own commit marker to run.
pub(crate) fn runtime_image_ready(service: &RuntimeService, backend: RuntimeBackend) -> bool {
    if let Some(prepare) = &service.prepare {
        // Avoid re-reading a large local image for an obvious cache miss.
        if !service.runtime_image.is_file() {
            return false;
        }
        return image_artifact_is_committed(
            &service.runtime_image,
            CacheEntryKind::Prepared,
            &prepared_image_cache_key(service, prepare, backend),
        );
    }
    match &service.source {
        ImageSource::LocalSqsh(path) | ImageSource::LocalSif(path) => path.is_file(),
        ImageSource::Remote(_) => base_image_presence(&service.runtime_image, service).is_present(),
        ImageSource::Host => true,
    }
}

pub(crate) fn reuse_expectation(
    service: &RuntimeService,
    backend: RuntimeBackend,
) -> ReuseExpectation {
    if service
        .prepare
        .as_ref()
        .is_some_and(|prepare| prepare.force_rebuild)
    {
        return ReuseExpectation::RebuildOnPrepare;
    }
    let ready = runtime_image_ready(service, backend);
    match (&service.source, &service.prepare) {
        (ImageSource::Host, _) => ReuseExpectation::HostRuntime,
        (ImageSource::LocalSqsh(_) | ImageSource::LocalSif(_), None) => {
            if ready {
                ReuseExpectation::LocalImagePresent
            } else {
                ReuseExpectation::LocalImageMissing
            }
        }
        _ if ready => ReuseExpectation::CacheHit,
        _ => ReuseExpectation::CacheMiss,
    }
}

pub(crate) fn rebuild_reason(
    service: &RuntimeService,
    expectation: ReuseExpectation,
) -> Option<RebuildReason> {
    service.prepare.as_ref()?;
    match expectation {
        ReuseExpectation::RebuildOnPrepare => Some(RebuildReason::PrepareMountsPresent),
        ReuseExpectation::CacheMiss => Some(RebuildReason::RuntimeArtifactUncommitted),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;

    use super::*;
    use crate::cache::manifest::{upsert_base_manifest, upsert_prepared_manifest};
    use crate::planner::{ExecutionSpec, PreparedImageSpec, ServicePlacement};
    use crate::spec::{ServiceFailurePolicy, ServiceSlurmConfig};

    fn runtime_service(
        source: ImageSource,
        runtime_image: PathBuf,
        prepare: Option<PreparedImageSpec>,
    ) -> RuntimeService {
        RuntimeService {
            read_only: false,
            name: "service".into(),
            runtime_image,
            execution: ExecutionSpec::Shell("true".into()),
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
            prepare,
            source,
        }
    }

    fn commit_prepared(service: &RuntimeService) {
        let prepare = service.prepare.as_ref().expect("prepare");
        upsert_prepared_manifest(
            &service.runtime_image,
            &service.name,
            &service.source,
            &prepared_image_cache_key(service, prepare, RuntimeBackend::Pyxis),
            prepare,
        )
        .expect("prepared manifest");
    }

    fn prepare(force_rebuild: bool) -> PreparedImageSpec {
        PreparedImageSpec {
            commands: vec!["true".into()],
            mounts: if force_rebuild {
                vec!["/host:/mnt".into()]
            } else {
                Vec::new()
            },
            env: Vec::new(),
            root: true,
            force_rebuild,
        }
    }

    #[test]
    fn artifact_presence_requires_a_file_and_preserves_labels() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let path = tmpdir.path().join("artifact.sqsh");

        let missing = artifact_presence(&path);
        assert_eq!(missing, ArtifactPresence::Missing);
        assert!(!missing.is_present());
        assert_eq!(missing.cache_state_label(), "cache miss");

        fs::write(&path, "artifact").expect("artifact");
        let present = artifact_presence(&path);
        assert_eq!(present, ArtifactPresence::Present);
        assert!(present.is_present());
        assert_eq!(present.cache_state_label(), "cache hit");
    }

    #[test]
    fn reuse_expectation_preserves_prepare_source_and_runtime_precedence() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let present = tmpdir.path().join("present.sqsh");
        let missing = tmpdir.path().join("missing.sqsh");
        fs::write(&present, "artifact").expect("artifact");

        let forced = runtime_service(
            ImageSource::Remote("docker://example/image:tag".into()),
            missing.clone(),
            Some(prepare(true)),
        );
        assert_eq!(
            reuse_expectation(&forced, RuntimeBackend::Pyxis),
            ReuseExpectation::RebuildOnPrepare
        );

        let prepared = runtime_service(
            ImageSource::LocalSif(missing.clone()),
            present.clone(),
            Some(prepare(false)),
        );
        assert_eq!(
            reuse_expectation(&prepared, RuntimeBackend::Pyxis),
            ReuseExpectation::CacheMiss
        );
        commit_prepared(&prepared);
        assert_eq!(
            reuse_expectation(&prepared, RuntimeBackend::Pyxis),
            ReuseExpectation::CacheHit
        );

        let local_present = runtime_service(
            ImageSource::LocalSqsh(present.clone()),
            missing.clone(),
            None,
        );
        assert_eq!(
            reuse_expectation(&local_present, RuntimeBackend::Pyxis),
            ReuseExpectation::LocalImagePresent
        );

        let local_missing = runtime_service(
            ImageSource::LocalSif(missing.clone()),
            present.clone(),
            None,
        );
        assert_eq!(
            reuse_expectation(&local_missing, RuntimeBackend::Pyxis),
            ReuseExpectation::LocalImageMissing
        );

        let remote = runtime_service(
            ImageSource::Remote("docker://example/image:tag".into()),
            present.clone(),
            None,
        );
        assert_eq!(
            reuse_expectation(&remote, RuntimeBackend::Pyxis),
            ReuseExpectation::CacheMiss
        );
        upsert_base_manifest(
            &remote.runtime_image,
            &remote.name,
            &remote.source,
            &base_image_cache_key(&remote),
        )
        .expect("base manifest");
        assert_eq!(
            reuse_expectation(&remote, RuntimeBackend::Pyxis),
            ReuseExpectation::CacheHit
        );

        let host = runtime_service(ImageSource::Host, present, None);
        assert_eq!(
            reuse_expectation(&host, RuntimeBackend::Pyxis),
            ReuseExpectation::HostRuntime
        );
    }

    #[test]
    fn rebuild_reason_observes_only_nonforced_prepared_runtime_artifacts() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let present = tmpdir.path().join("present.sqsh");
        let missing = tmpdir.path().join("missing.sqsh");
        fs::write(&present, "artifact").expect("artifact");

        let unprepared = runtime_service(ImageSource::Host, missing.clone(), None);
        assert_eq!(
            rebuild_reason(
                &unprepared,
                reuse_expectation(&unprepared, RuntimeBackend::Pyxis)
            ),
            None
        );

        let forced = runtime_service(
            ImageSource::Remote("docker://example/image:tag".into()),
            missing.clone(),
            Some(prepare(true)),
        );
        assert_eq!(
            rebuild_reason(&forced, reuse_expectation(&forced, RuntimeBackend::Pyxis)),
            Some(RebuildReason::PrepareMountsPresent)
        );

        let missing_runtime = runtime_service(
            ImageSource::Remote("docker://example/image:tag".into()),
            missing,
            Some(prepare(false)),
        );
        assert_eq!(
            rebuild_reason(
                &missing_runtime,
                reuse_expectation(&missing_runtime, RuntimeBackend::Pyxis)
            ),
            Some(RebuildReason::RuntimeArtifactUncommitted)
        );

        let cached = runtime_service(
            ImageSource::Remote("docker://example/image:tag".into()),
            present,
            Some(prepare(false)),
        );
        commit_prepared(&cached);
        assert_eq!(
            rebuild_reason(&cached, reuse_expectation(&cached, RuntimeBackend::Pyxis)),
            None
        );
    }
}
