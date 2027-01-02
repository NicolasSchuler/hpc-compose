//! Runtime-ready plan model and deterministic artifact path derivation.

use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};

use schemars::JsonSchema;
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::domain::{
    MountParts, artifact_cache_key, artifact_filename_token, short_digest_prefix, split_mount_parts,
};
use crate::planner::{
    ExecutionSpec, ImageSource, Plan, PlannedService, PreparedImageSpec, ServicePlacement,
};
use crate::spec::{
    ReadinessSpec, RuntimeBackend, RuntimeConfig, ServiceAssertSpec, ServiceDependency,
    ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig,
};

/// A plan with concrete runtime image paths for every service.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RuntimePlan {
    /// Application name derived from the spec or its parent directory.
    pub name: String,
    /// Shared cache root directory used for imported and prepared artifacts.
    pub cache_dir: PathBuf,
    /// Resolved container runtime backend and verification settings.
    pub runtime: RuntimeConfig,
    /// Allocation-level Slurm configuration for the job.
    pub slurm: SlurmConfig,
    /// Services in topological start order with concrete artifact paths.
    pub ordered_services: Vec<RuntimeService>,
}

/// A runtime-ready service entry with resolved image artifact paths.
#[derive(Debug, Clone, Serialize, JsonSchema)]
pub struct RuntimeService {
    /// Service name as declared under `services:`.
    pub name: String,
    /// Resolved container image artifact path (or host placeholder for host mode).
    pub runtime_image: PathBuf,
    /// Normalized command or entrypoint execution form.
    pub execution: ExecutionSpec,
    /// Optional command wrapper prefix argv prepended to the service command.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrap: Option<Vec<String>>,
    /// Resolved environment variable key-value pairs passed to the service.
    pub environment: Vec<(String, String)>,
    /// Normalized bind-mount specifications (`src:dst[:mode]`).
    pub volumes: Vec<String>,
    /// Optional working directory inside the container or host step.
    pub working_dir: Option<String>,
    /// Whether the container root filesystem is mounted read-only.
    #[serde(default, skip_serializing_if = "is_false")]
    pub read_only: bool,
    /// Normalized service startup/readiness/completion dependencies.
    pub depends_on: Vec<ServiceDependency>,
    /// Optional readiness probe evaluated before downstream services start.
    pub readiness: Option<ReadinessSpec>,
    /// Optional post-run output assertions for this service.
    pub assertions: Option<ServiceAssertSpec>,
    /// Normalized failure-handling policy applied when the service exits non-zero.
    pub failure_policy: ServiceFailurePolicy,
    /// Resolved node placement within the Slurm allocation.
    pub placement: ServicePlacement,
    /// Per-service Slurm overrides and hooks.
    pub slurm: ServiceSlurmConfig,
    /// Optional image preparation recipe materialized before job launch.
    pub prepare: Option<PreparedImageSpec>,
    /// Origin of the base image (remote OCI reference, local artifact, or host).
    pub source: ImageSource,
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// Returns whether this service permits job-level scratch when it is configured.
pub(crate) fn service_allows_configured_scratch(service: &RuntimeService) -> bool {
    service
        .slurm
        .scratch
        .as_ref()
        .and_then(|scratch| scratch.enabled)
        .unwrap_or(true)
}

/// Fingerprint sentinel recorded when a prepared local image cannot be opened or read.
const UNAVAILABLE_LOCAL_IMAGE_FINGERPRINT: &str = "sha256:unavailable";

/// Converts a normalized [`Plan`] into a runtime plan with cache artifact paths.
///
/// Prepared local images and locally readable `prepare.mounts` sources are
/// content-fingerprinted immediately before their service is derived; when all
/// `prepare.mounts` sources can be fingerprinted locally, `force_rebuild` is
/// cleared so unchanged mounted inputs reuse the prepared cache artifact.
#[must_use]
pub fn build_runtime_plan(plan: &Plan) -> RuntimePlan {
    build_runtime_plan_with_fingerprinters(
        plan,
        fingerprint_local_image,
        fingerprint_all_prepare_mounts,
    )
}

/// Converts a normalized [`Plan`] into a runtime plan using an explicit local
/// image fingerprinting callback.
///
/// The callback is invoked only for services that define `prepare` over a local
/// `.sqsh` or `.sif` source image. Locally readable `prepare.mounts` sources
/// are content-fingerprinted identically to [`build_runtime_plan`] so cache
/// keys and [`PreparedImageSpec::force_rebuild`] match the production path.
#[must_use]
pub fn build_runtime_plan_with_fingerprinter<F>(
    plan: &Plan,
    fingerprint_local_image_fn: F,
) -> RuntimePlan
where
    F: FnMut(&Path) -> String,
{
    build_runtime_plan_with_fingerprinters(
        plan,
        fingerprint_local_image_fn,
        fingerprint_all_prepare_mounts,
    )
}

/// Pure, non-I/O runtime-plan projection for static analysis (`lint`, `validate`,
/// `doctor readiness`) that neither opens local container images nor walks
/// `prepare.mounts` on disk.
#[must_use]
pub(crate) fn build_runtime_plan_without_io(plan: &Plan) -> RuntimePlan {
    build_runtime_plan_with_fingerprinters(plan, |_| String::new(), |_| None)
}

fn build_runtime_plan_with_fingerprinters<F, M>(
    plan: &Plan,
    mut fingerprint_local_image_fn: F,
    mut fingerprint_mounts_fn: M,
) -> RuntimePlan
where
    F: FnMut(&Path) -> String,
    M: FnMut(&[String]) -> Option<Vec<String>>,
{
    RuntimePlan {
        name: plan.name.clone(),
        cache_dir: plan.cache_dir.clone(),
        runtime: plan.runtime.clone(),
        slurm: plan.slurm.clone(),
        ordered_services: plan
            .ordered_services
            .iter()
            .map(|service| {
                let local_image_fingerprint =
                    prepared_local_image_fingerprint_with(service, &mut fingerprint_local_image_fn);
                let mount_fingerprints = service
                    .prepare
                    .as_ref()
                    .and_then(|prepare| fingerprint_mounts_fn(&prepare.mounts));
                derive_runtime_service_with_mounts(
                    plan,
                    service,
                    local_image_fingerprint.as_deref(),
                    mount_fingerprints.as_deref(),
                )
            })
            .collect(),
    }
}

#[cfg(test)]
fn derive_runtime_service(
    plan: &Plan,
    service: &PlannedService,
    local_image_fingerprint: Option<&str>,
) -> RuntimeService {
    derive_runtime_service_with_mounts(plan, service, local_image_fingerprint, None)
}

fn derive_runtime_service_with_mounts(
    plan: &Plan,
    service: &PlannedService,
    local_image_fingerprint: Option<&str>,
    mount_fingerprints: Option<&[String]>,
) -> RuntimeService {
    // Exhaustive destructuring (zero `..` wildcards) ensures every new
    // `PlannedService` field fails compilation here until forwarded into
    // `RuntimeService` or explicitly ignored.
    let PlannedService {
        name,
        image,
        execution,
        wrap,
        environment,
        volumes,
        working_dir,
        read_only,
        depends_on,
        readiness,
        assertions,
        failure_policy,
        placement,
        slurm,
        prepare,
    } = service;
    let mut prepare = prepare.clone();
    if let Some(ref mut prep) = prepare
        && !prep.mounts.is_empty()
        && mount_fingerprints.is_some()
    {
        prep.force_rebuild = false;
    }
    RuntimeService {
        name: name.clone(),
        runtime_image: runtime_image_path(
            plan,
            service,
            local_image_fingerprint,
            mount_fingerprints,
        ),
        execution: execution.clone(),
        wrap: wrap.clone(),
        environment: environment.clone(),
        volumes: volumes.clone(),
        working_dir: working_dir.clone(),
        read_only: *read_only,
        depends_on: depends_on.clone(),
        readiness: readiness.clone(),
        assertions: assertions.clone(),
        failure_policy: failure_policy.clone(),
        placement: placement.clone(),
        slurm: slurm.clone(),
        prepare,
        source: image.clone(),
    }
}

/// Returns the cache location used for a service's imported base image under
/// the Pyxis backend.
#[deprecated(note = "use base_image_path_for_backend instead")]
#[must_use]
pub fn base_image_path(cache_dir: &Path, service: &RuntimeService) -> PathBuf {
    base_image_path_from_source_for_backend(cache_dir, &service.source, RuntimeBackend::Pyxis)
}

/// Returns the cache location used for a service's imported base image under a
/// specific runtime backend.
#[must_use]
pub fn base_image_path_for_backend(
    cache_dir: &Path,
    service: &RuntimeService,
    backend: RuntimeBackend,
) -> PathBuf {
    base_image_path_from_source_for_backend(cache_dir, &service.source, backend)
}

fn base_image_path_from_source_for_backend(
    cache_dir: &Path,
    source: &ImageSource,
    backend: RuntimeBackend,
) -> PathBuf {
    let key = base_image_cache_key_from_source(source);
    let extension = image_artifact_extension(source, backend);
    cache_dir.join("base").join(format!(
        "{}-{}.{}",
        short_digest_prefix(&key),
        artifact_filename_token(&image_label(source)),
        extension
    ))
}

fn runtime_image_path(
    plan: &Plan,
    service: &PlannedService,
    local_image_fingerprint: Option<&str>,
    mount_fingerprints: Option<&[String]>,
) -> PathBuf {
    let extension = image_artifact_extension(&service.image, plan.runtime.backend);
    match (&service.image, &service.prepare) {
        (ImageSource::LocalSqsh(path), None) => path.clone(),
        (ImageSource::LocalSif(path), None) => path.clone(),
        (ImageSource::Host, _) => PathBuf::new(),
        (ImageSource::Remote(_), None) => base_image_path_from_source_for_backend(
            &plan.cache_dir,
            &service.image,
            plan.runtime.backend,
        ),
        (_, Some(prepare)) => plan.cache_dir.join("prepared").join(format!(
            "{}-{}.{}",
            short_digest_prefix(&prepared_image_cache_key_parts(
                &service.image,
                prepare,
                plan.runtime.backend,
                local_image_fingerprint,
                mount_fingerprints,
            )),
            artifact_filename_token(&service.name),
            extension
        )),
    }
}

#[cfg(test)]
pub(crate) fn prepared_image_cache_key_from_plan(
    service: &PlannedService,
    prepare: &PreparedImageSpec,
    backend: RuntimeBackend,
) -> String {
    let local_image_fingerprint = local_image_fingerprint_for_source(&service.image);
    let mount_fingerprints = fingerprint_all_prepare_mounts(&prepare.mounts);
    prepared_image_cache_key_parts(
        &service.image,
        prepare,
        backend,
        local_image_fingerprint.as_deref(),
        mount_fingerprints.as_deref(),
    )
}

pub(crate) fn prepared_image_cache_key(
    service: &RuntimeService,
    prepare: &PreparedImageSpec,
    backend: RuntimeBackend,
) -> String {
    let local_image_fingerprint = local_image_fingerprint_for_source(&service.source);
    let mount_fingerprints = fingerprint_all_prepare_mounts(&prepare.mounts);
    prepared_image_cache_key_parts(
        &service.source,
        prepare,
        backend,
        local_image_fingerprint.as_deref(),
        mount_fingerprints.as_deref(),
    )
}

fn prepared_image_cache_key_parts(
    source: &ImageSource,
    prepare: &PreparedImageSpec,
    backend: RuntimeBackend,
    local_image_fingerprint: Option<&str>,
    mount_fingerprints: Option<&[String]>,
) -> String {
    // Keep variable-length sections distinct. A command such as "MODE=fast"
    // must never hash like an environment assignment for the previous command.
    // Path bytes also preserve non-UTF-8 local filenames without lossy conversion.
    let source = match source {
        ImageSource::LocalSqsh(path) => ("sqsh", path.as_os_str().as_encoded_bytes()),
        ImageSource::LocalSif(path) => ("sif", path.as_os_str().as_encoded_bytes()),
        ImageSource::Remote(remote) => ("remote", remote.as_bytes()),
        ImageSource::Host => ("host", b"".as_slice()),
    };
    let recipe = serde_json::to_string(&(
        backend.as_str(),
        source,
        local_image_fingerprint,
        &prepare.commands,
        &prepare.mounts,
        mount_fingerprints,
        &prepare.env,
        prepare.root,
    ))
    .expect("prepared recipe contains only strings, bytes, arrays and booleans");
    artifact_cache_key(&["prepared", env!("CARGO_PKG_VERSION"), &recipe])
}

const MAX_MOUNT_FINGERPRINT_FILES: usize = 4_096;
const MAX_MOUNT_FINGERPRINT_BYTES: u64 = 256 * 1024 * 1024;
const MOUNT_HASH_DOMAIN: &[u8] = b"hpc-compose-prepare-mount-v1\0";

/// Returns exact SHA-256 content digests for every `prepare.mounts` entry when
/// `mounts` is non-empty and every host source exists locally and fits within
/// the fast-fingerprint safety bounds. Returns `None` when `mounts` is empty or
/// any mount source is missing, unreadable, or oversized (preserving the
/// conservative rebuild-on-prepare fallback).
fn fingerprint_all_prepare_mounts(mounts: &[String]) -> Option<Vec<String>> {
    if mounts.is_empty() {
        return None;
    }
    let mut digests = Vec::with_capacity(mounts.len());
    for mount in mounts {
        let MountParts::HostContainer { host, .. } = split_mount_parts(mount) else {
            return None;
        };
        digests.push(fingerprint_prepare_mount_path(Path::new(host.trim()))?);
    }
    Some(digests)
}

fn fingerprint_prepare_mount_path(host_path: &Path) -> Option<String> {
    // A bind mount exposes its target. Hash that content even if the spelling
    // of the link never changes. Broken links and cycles force a rebuild.
    let host_path = host_path.canonicalize().ok()?;
    let host_path = host_path.as_path();
    let meta = fs::symlink_metadata(host_path).ok()?;
    let file_type = meta.file_type();
    let mut hasher = Sha256::new();
    hasher.update(MOUNT_HASH_DOMAIN);

    if file_type.is_file() {
        if meta.len() > MAX_MOUNT_FINGERPRINT_BYTES {
            return None;
        }
        hasher.update(if mount_entry_is_exec(&meta) {
            b"x\0"
        } else {
            b"f\0"
        });
        hasher.update(meta.len().to_le_bytes());
        stream_file_into_hasher(host_path, &mut hasher, MAX_MOUNT_FINGERPRINT_BYTES)?;
        return Some(format!("sha256:{}", hex::encode(hasher.finalize())));
    }

    if !file_type.is_dir() {
        return None;
    }

    enum MountWalkEntryKind {
        Dir,
        Symlink,
        File { len: u64, is_exec: bool },
    }

    hasher.update(b"dir\0");
    let mut entries: Vec<(String, PathBuf, MountWalkEntryKind)> = Vec::new();
    let mut total_bytes: u64 = 0;
    let mut stack = vec![host_path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let listing = fs::read_dir(&dir).ok()?;
        for entry in listing {
            let entry = entry.ok()?;
            let abs = entry.path();
            let entry_meta = fs::symlink_metadata(&abs).ok()?;
            let entry_type = entry_meta.file_type();
            let rel = abs
                .strip_prefix(host_path)
                .ok()?
                .to_str()?
                .replace('\\', "/");
            if entry_type.is_dir() {
                entries.push((rel, abs.clone(), MountWalkEntryKind::Dir));
                if entries.len() > MAX_MOUNT_FINGERPRINT_FILES {
                    return None;
                }
                stack.push(abs);
            } else if entry_type.is_symlink() {
                // In-tree targets are hashed by the same bounded walk. We
                // cannot account for external or unresolved targets safely.
                if !abs.canonicalize().ok()?.starts_with(host_path) {
                    return None;
                }
                entries.push((rel, abs, MountWalkEntryKind::Symlink));
                if entries.len() > MAX_MOUNT_FINGERPRINT_FILES {
                    return None;
                }
            } else if entry_type.is_file() {
                let len = entry_meta.len();
                total_bytes = total_bytes.checked_add(len)?;
                if total_bytes > MAX_MOUNT_FINGERPRINT_BYTES {
                    return None;
                }
                let is_exec = mount_entry_is_exec(&entry_meta);
                entries.push((rel, abs, MountWalkEntryKind::File { len, is_exec }));
                if entries.len() > MAX_MOUNT_FINGERPRINT_FILES {
                    return None;
                }
            } else {
                return None;
            }
        }
    }
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    for (rel, abs, kind) in entries {
        hasher.update(rel.as_bytes());
        hasher.update([0]);
        match kind {
            MountWalkEntryKind::Dir => {
                hasher.update(b"d\0");
            }
            MountWalkEntryKind::Symlink => {
                let target = fs::read_link(&abs).ok()?;
                hasher.update(b"l\0");
                hasher.update(target.as_os_str().as_encoded_bytes());
                hasher.update([0]);
            }
            MountWalkEntryKind::File { len, is_exec } => {
                hasher.update(if is_exec { b"x\0" } else { b"f\0" });
                hasher.update(len.to_le_bytes());
                let streamed = stream_file_into_hasher(&abs, &mut hasher, len)?;
                if streamed != len {
                    return None;
                }
            }
        }
    }

    Some(format!("sha256:{}", hex::encode(hasher.finalize())))
}

fn stream_file_into_hasher(path: &Path, hasher: &mut Sha256, max_bytes: u64) -> Option<u64> {
    let mut file = File::open(path).ok()?;
    let mut buffer = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        let read = file.read(&mut buffer).ok()?;
        if read == 0 {
            break;
        }
        total = total.checked_add(read as u64)?;
        if total > max_bytes {
            return None;
        }
        hasher.update(&buffer[..read]);
    }
    Some(total)
}

#[cfg(unix)]
fn mount_entry_is_exec(meta: &fs::Metadata) -> bool {
    use std::os::unix::fs::PermissionsExt;
    meta.permissions().mode() & 0o111 != 0
}

#[cfg(not(unix))]
fn mount_entry_is_exec(_meta: &fs::Metadata) -> bool {
    false
}

fn prepared_local_image_fingerprint_with<F>(
    service: &PlannedService,
    fingerprint: &mut F,
) -> Option<String>
where
    F: FnMut(&Path) -> String,
{
    service.prepare.as_ref()?;
    match &service.image {
        ImageSource::LocalSqsh(path) | ImageSource::LocalSif(path) => Some(fingerprint(path)),
        ImageSource::Remote(_) | ImageSource::Host => None,
    }
}

fn local_image_fingerprint_for_source(source: &ImageSource) -> Option<String> {
    match source {
        ImageSource::LocalSqsh(path) | ImageSource::LocalSif(path) => {
            Some(fingerprint_local_image(path))
        }
        ImageSource::Remote(_) | ImageSource::Host => None,
    }
}

/// Returns an exact, streaming content fingerprint for a local image.
///
/// Prepared-image paths are derived before prepare performs its normal source
/// validation, so this helper stays infallible. A missing/unreadable path gets
/// [`UNAVAILABLE_LOCAL_IMAGE_FINGERPRINT`] and prepare later reports the actionable
/// filesystem error.
#[must_use]
fn fingerprint_local_image(path: &Path) -> String {
    let Ok(mut file) = File::open(path) else {
        return UNAVAILABLE_LOCAL_IMAGE_FINGERPRINT.to_string();
    };
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        match file.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => hasher.update(&buffer[..read]),
            Err(_) => return UNAVAILABLE_LOCAL_IMAGE_FINGERPRINT.to_string(),
        }
    }
    format!("sha256:{}", hex::encode(hasher.finalize()))
}

pub(crate) fn base_image_cache_key(service: &RuntimeService) -> String {
    base_image_cache_key_from_source(&service.source)
}

fn base_image_cache_key_from_source(source: &ImageSource) -> String {
    let image_key = match source {
        ImageSource::LocalSqsh(path) | ImageSource::LocalSif(path) => {
            path.to_string_lossy().into_owned()
        }
        ImageSource::Remote(remote) => remote.clone(),
        ImageSource::Host => "host".to_string(),
    };
    artifact_cache_key(&["base", image_key.as_str(), env!("CARGO_PKG_VERSION")])
}

fn image_artifact_extension(source: &ImageSource, backend: RuntimeBackend) -> &'static str {
    match source {
        ImageSource::LocalSif(_) => "sif",
        ImageSource::Remote(_) if backend.uses_sif() => "sif",
        ImageSource::Remote(_) | ImageSource::LocalSqsh(_) => "sqsh",
        ImageSource::Host => "host",
    }
}

pub(crate) fn image_label(source: &ImageSource) -> String {
    match source {
        ImageSource::LocalSqsh(path) | ImageSource::LocalSif(path) => path
            .file_stem()
            .and_then(|stem| stem.to_str())
            .unwrap_or("local-image")
            .to_string(),
        ImageSource::Remote(remote) => remote
            .rsplit('/')
            .next()
            .unwrap_or(remote.as_str())
            .replace(':', "-"),
        ImageSource::Host => "host".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::planner::{ExecutionSpec, ServicePlacement};
    use crate::spec::{
        RuntimeConfig, ServiceFailurePolicy, ServiceScratchConfig, ServiceSlurmConfig, SlurmConfig,
    };

    fn prepared_spec() -> PreparedImageSpec {
        PreparedImageSpec {
            commands: vec!["echo prepare".into()],
            mounts: vec!["/shared/input:/input:ro".into()],
            env: vec![("MODE".into(), "test".into())],
            root: true,
            force_rebuild: false,
        }
    }

    fn planned_service(
        name: &str,
        image: ImageSource,
        prepare: Option<PreparedImageSpec>,
    ) -> PlannedService {
        PlannedService {
            read_only: false,
            name: name.into(),
            wrap: None,
            image,
            execution: ExecutionSpec::ImageDefault,
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare,
        }
    }

    fn plan(cache_dir: PathBuf, ordered_services: Vec<PlannedService>) -> Plan {
        Plan {
            name: "runtime-paths".into(),
            project_dir: cache_dir.parent().unwrap_or(&cache_dir).to_path_buf(),
            spec_path: cache_dir.join("compose.yaml"),
            runtime: RuntimeConfig::default(),
            cache_dir,
            slurm: SlurmConfig::default(),
            ordered_services,
        }
    }

    #[test]
    fn service_allows_configured_scratch_preserves_default_true_truth_table() {
        let plan = plan(
            PathBuf::from("/cache"),
            vec![planned_service("scratch", ImageSource::Host, None)],
        );
        let mut service = derive_runtime_service(&plan, &plan.ordered_services[0], None);

        for (scratch, expected) in [
            (None, true),
            (Some(ServiceScratchConfig { enabled: None }), true),
            (
                Some(ServiceScratchConfig {
                    enabled: Some(true),
                }),
                true,
            ),
            (
                Some(ServiceScratchConfig {
                    enabled: Some(false),
                }),
                false,
            ),
        ] {
            service.slurm.scratch = scratch;
            assert_eq!(service_allows_configured_scratch(&service), expected);
        }
    }

    #[test]
    fn prepared_runtime_paths_preserve_exact_artifact_filename_tokens() {
        let cache_dir = PathBuf::from("/shared/cache");
        for &(service_name, expected_token) in crate::domain::ARTIFACT_FILENAME_TOKEN_CASES {
            let plan = plan(
                cache_dir.clone(),
                vec![planned_service(
                    service_name,
                    ImageSource::Remote("docker://redis:7".into()),
                    Some(prepared_spec()),
                )],
            );
            let service = &plan.ordered_services[0];
            let key = prepared_image_cache_key_from_plan(
                service,
                service.prepare.as_ref().expect("prepare"),
                plan.runtime.backend,
            );

            assert_eq!(
                build_runtime_plan(&plan).ordered_services[0].runtime_image,
                cache_dir.join("prepared").join(format!(
                    "{}-{expected_token}.sqsh",
                    short_digest_prefix(&key)
                )),
                "service name {service_name:?}"
            );
        }
    }

    #[test]
    fn prepared_local_image_key_and_path_are_stable_and_content_sensitive() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let image = tmpdir.path().join("base.sqsh");
        fs::write(&image, b"image bytes v1").expect("write local image");
        let prepared = prepared_spec();
        let plan = plan(
            tmpdir.path().join("cache"),
            vec![planned_service(
                "local-app",
                ImageSource::LocalSqsh(image.clone()),
                Some(prepared.clone()),
            )],
        );

        let service = &plan.ordered_services[0];
        let first_key = prepared_image_cache_key_from_plan(
            service,
            service.prepare.as_ref().expect("prepare"),
            plan.runtime.backend,
        );
        let first_path = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();

        fs::write(&image, b"image bytes v1").expect("rewrite identical local image");
        let identical_key = prepared_image_cache_key_from_plan(
            service,
            service.prepare.as_ref().expect("prepare"),
            plan.runtime.backend,
        );
        let identical_path = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        assert_eq!(identical_key, first_key);
        assert_eq!(identical_path, first_path);
        assert_eq!(
            first_path,
            plan.cache_dir.join("prepared").join(format!(
                "{}-local-app.sqsh",
                short_digest_prefix(&first_key)
            ))
        );

        fs::write(&image, b"image bytes v2").expect("change local image");
        let changed_key = prepared_image_cache_key_from_plan(
            service,
            service.prepare.as_ref().expect("prepare"),
            plan.runtime.backend,
        );
        let changed_path = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        assert_ne!(changed_key, first_key);
        assert_ne!(changed_path, first_path);
        assert_eq!(
            changed_path,
            plan.cache_dir.join("prepared").join(format!(
                "{}-local-app.sqsh",
                short_digest_prefix(&changed_key)
            ))
        );
    }

    #[test]
    fn pure_service_derivation_uses_the_injected_local_image_fingerprint() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("not-read-by-pure-core.sqsh");
        let prepared = prepared_spec();
        let plan = plan(
            tmpdir.path().join("cache"),
            vec![planned_service(
                "local-app",
                ImageSource::LocalSqsh(missing.clone()),
                Some(prepared),
            )],
        );

        let runtime_service =
            derive_runtime_service(&plan, &plan.ordered_services[0], Some("sha256:injected"));
        let expected_key = prepared_image_cache_key_parts(
            &ImageSource::LocalSqsh(missing.clone()),
            &prepared_spec(),
            RuntimeBackend::Pyxis,
            Some("sha256:injected"),
            None,
        );

        assert_eq!(
            runtime_service.runtime_image,
            plan.cache_dir.join("prepared").join(format!(
                "{}-local-app.sqsh",
                short_digest_prefix(&expected_key)
            ))
        );
    }

    #[test]
    fn missing_prepared_local_image_uses_stable_unavailable_fingerprint() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("missing.sqsh");
        let prepared = prepared_spec();
        let plan = plan(
            tmpdir.path().join("cache"),
            vec![planned_service(
                "missing-app",
                ImageSource::LocalSqsh(missing.clone()),
                Some(prepared.clone()),
            )],
        );
        let service = &plan.ordered_services[0];

        assert_eq!(
            fingerprint_local_image(&missing),
            UNAVAILABLE_LOCAL_IMAGE_FINGERPRINT
        );
        let expected_key = prepared_image_cache_key_parts(
            &ImageSource::LocalSqsh(missing.clone()),
            &prepared_spec(),
            RuntimeBackend::Pyxis,
            Some("sha256:unavailable"),
            None,
        );
        let first_key = prepared_image_cache_key_from_plan(
            service,
            service.prepare.as_ref().expect("prepare"),
            plan.runtime.backend,
        );
        let second_key = prepared_image_cache_key_from_plan(
            service,
            service.prepare.as_ref().expect("prepare"),
            plan.runtime.backend,
        );
        assert_eq!(first_key, expected_key);
        assert_eq!(second_key, expected_key);

        let expected_path = plan.cache_dir.join("prepared").join(format!(
            "{}-missing-app.sqsh",
            short_digest_prefix(&expected_key)
        ));
        assert_eq!(
            build_runtime_plan(&plan).ordered_services[0].runtime_image,
            expected_path
        );
    }

    #[test]
    fn remote_and_host_runtime_image_paths_use_their_respective_keys() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let remote = ImageSource::Remote("docker://redis:7".into());
        let plan = plan(
            tmpdir.path().join("cache"),
            vec![
                planned_service("remote", remote.clone(), None),
                planned_service("remote-prepared", remote, Some(prepared_spec())),
                planned_service("host", ImageSource::Host, None),
            ],
        );
        let runtime = build_runtime_plan(&plan);

        let remote_base_key =
            artifact_cache_key(&["base", "docker://redis:7", env!("CARGO_PKG_VERSION")]);
        assert_eq!(
            runtime.ordered_services[0].runtime_image,
            plan.cache_dir.join("base").join(format!(
                "{}-redis-7.sqsh",
                short_digest_prefix(&remote_base_key)
            ))
        );

        let prepared = plan.ordered_services[1].prepare.as_ref().expect("prepare");
        let remote_prepared_key = prepared_image_cache_key_from_plan(
            &plan.ordered_services[1],
            prepared,
            plan.runtime.backend,
        );
        assert_eq!(
            runtime.ordered_services[1].runtime_image,
            plan.cache_dir.join("prepared").join(format!(
                "{}-remote-prepared.sqsh",
                short_digest_prefix(&remote_prepared_key)
            ))
        );
        assert_eq!(runtime.ordered_services[2].runtime_image, PathBuf::new());
    }

    #[test]
    fn build_runtime_plan_with_fingerprinter_invokes_callback_only_for_prepared_local_images() {
        let local_prepared = PathBuf::from("/images/local-prepared.sqsh");
        let local_unprepared = PathBuf::from("/images/local-unprepared.sqsh");
        let plan = plan(
            PathBuf::from("/shared/cache"),
            vec![
                planned_service(
                    "local-prepared",
                    ImageSource::LocalSqsh(local_prepared.clone()),
                    Some(prepared_spec()),
                ),
                planned_service(
                    "local-unprepared",
                    ImageSource::LocalSqsh(local_unprepared),
                    None,
                ),
                planned_service(
                    "remote-prepared",
                    ImageSource::Remote("docker://redis:7".into()),
                    Some(prepared_spec()),
                ),
                planned_service("host", ImageSource::Host, None),
            ],
        );

        let mut fingerprinted_paths = Vec::new();
        let runtime = build_runtime_plan_with_fingerprinter(&plan, |path| {
            fingerprinted_paths.push(path.to_path_buf());
            "sha256:injected-digest".to_string()
        });

        assert_eq!(fingerprinted_paths, vec![local_prepared.clone()]);
        let expected_key = prepared_image_cache_key_parts(
            &ImageSource::LocalSqsh(local_prepared.clone()),
            &prepared_spec(),
            RuntimeBackend::Pyxis,
            Some("sha256:injected-digest"),
            None,
        );
        assert_eq!(
            runtime.ordered_services[0].runtime_image,
            plan.cache_dir.join("prepared").join(format!(
                "{}-local-prepared.sqsh",
                short_digest_prefix(&expected_key)
            ))
        );
    }

    #[test]
    fn prepared_key_preserves_recipe_boundaries() {
        let image = ImageSource::Remote("docker://example/tool:1".into());
        let key = |commands: &[&str], mounts: &[&str], env: &[(&str, &str)]| {
            let prepare = PreparedImageSpec {
                commands: commands.iter().map(|s| s.to_string()).collect(),
                mounts: mounts.iter().map(|s| s.to_string()).collect(),
                env: env
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                root: true,
                force_rebuild: false,
            };
            prepared_image_cache_key_parts(&image, &prepare, RuntimeBackend::Pyxis, None, None)
        };
        assert_ne!(
            key(&["make", "MODE=fast"], &[], &[]),
            key(&["make"], &[], &[("MODE", "fast")])
        );
        assert_ne!(
            key(&["make", "/src:/app"], &[], &[]),
            key(&["make"], &["/src:/app"], &[])
        );
    }

    #[cfg(unix)]
    #[test]
    fn prepare_mount_symlinks_track_the_target_or_force_a_rebuild() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().expect("tmpdir");
        let file = tmp.path().join("input");
        let link = tmp.path().join("linked-input");
        fs::write(&file, "first").expect("input");
        symlink(&file, &link).expect("mount symlink");
        let mounted = |path: &Path| {
            let mut prepare = prepared_spec();
            prepare.mounts = vec![format!("{}:/input", path.display())];
            prepare.force_rebuild = true;
            build_runtime_plan(&plan(
                tmp.path().join("cache"),
                vec![planned_service(
                    "app",
                    ImageSource::Remote("docker://example/image".into()),
                    Some(prepare),
                )],
            ))
            .ordered_services
            .remove(0)
        };
        let first = mounted(&link);
        fs::write(&file, "other").expect("change target");
        let second = mounted(&link);
        assert_ne!(first.runtime_image, second.runtime_image);
        assert!(!second.prepare.expect("prepare").force_rebuild);

        let dir = tmp.path().join("tree");
        fs::create_dir(&dir).expect("mount dir");
        symlink(&file, dir.join("external")).expect("link outside tree");
        assert!(mounted(&dir).prepare.expect("prepare").force_rebuild);
        let broken = tmp.path().join("broken");
        symlink(&broken, &broken).expect("loop");
        assert!(mounted(&broken).prepare.expect("prepare").force_rebuild);
    }

    #[test]
    fn prepare_mounts_fingerprint_local_file_symlink_and_directory_contents() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cache_dir = tmpdir.path().join("cache");
        let req = tmpdir.path().join("requirements.txt");
        fs::write(&req, b"click==8.1.7\n").expect("write req");
        let deps = tmpdir.path().join("deps");
        fs::create_dir_all(deps.join("wheels")).expect("deps dir");
        fs::write(deps.join("wheels/pkg.whl"), b"wheel-v1").expect("wheel");
        #[cfg(unix)]
        std::os::unix::fs::symlink("wheels/pkg.whl", deps.join("latest.whl")).expect("symlink");

        let make_plan = |mounts: Vec<String>| {
            plan(
                cache_dir.clone(),
                vec![planned_service(
                    "app",
                    ImageSource::Remote("docker://python:3.11-slim".into()),
                    Some(PreparedImageSpec {
                        commands: vec!["pip install /deps/wheels/pkg.whl".into()],
                        mounts,
                        env: Vec::new(),
                        root: true,
                        force_rebuild: true,
                    }),
                )],
            )
        };

        let mounts = vec![
            format!("{}:/tmp/requirements.txt:ro", req.display()),
            format!("{}:/deps", deps.display()),
        ];
        let first = build_runtime_plan(&make_plan(mounts.clone()));
        let first_service = &first.ordered_services[0];
        assert!(
            !first_service
                .prepare
                .as_ref()
                .expect("prepare")
                .force_rebuild,
            "locally readable prepare.mounts should clear force_rebuild"
        );

        let repeated = build_runtime_plan(&make_plan(mounts.clone()));
        assert_eq!(
            repeated.ordered_services[0].runtime_image,
            first_service.runtime_image
        );

        fs::write(&req, b"click==8.1.8\n").expect("update req");
        let after_file_change = build_runtime_plan(&make_plan(mounts.clone()));
        assert_ne!(
            after_file_change.ordered_services[0].runtime_image,
            first_service.runtime_image
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = fs::metadata(&req).expect("meta").permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&req, perms).expect("chmod");
            let after_exec_flip = build_runtime_plan(&make_plan(mounts.clone()));
            assert_ne!(
                after_exec_flip.ordered_services[0].runtime_image,
                after_file_change.ordered_services[0].runtime_image
            );
        }

        fs::write(deps.join("wheels/pkg.whl"), b"wheel-v2").expect("update dir file");
        let after_dir_change = build_runtime_plan(&make_plan(mounts));
        assert_ne!(
            after_dir_change.ordered_services[0].runtime_image,
            after_file_change.ordered_services[0].runtime_image
        );

        let missing_mount = vec![format!(
            "{}:/deps",
            tmpdir.path().join("absent-cluster-path").display()
        )];
        let fallback = build_runtime_plan(&make_plan(missing_mount));
        assert!(
            fallback.ordered_services[0]
                .prepare
                .as_ref()
                .expect("prepare")
                .force_rebuild,
            "missing mount source must retain conservative rebuild-on-prepare"
        );
    }

    #[test]
    fn build_runtime_plan_with_fingerprinter_matches_build_runtime_plan_for_prepare_mounts() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let cache_dir = tmpdir.path().join("cache");
        let local_image = tmpdir.path().join("base.sqsh");
        fs::write(&local_image, b"local squashfs payload").expect("write local image");
        let req = tmpdir.path().join("requirements.txt");
        fs::write(&req, b"numpy==2.0.0\n").expect("write req");
        let mounts = vec![format!("{}:/tmp/requirements.txt:ro", req.display())];

        let plan = plan(
            cache_dir,
            vec![
                planned_service(
                    "remote-mounted",
                    ImageSource::Remote("docker://python:3.11-slim".into()),
                    Some(PreparedImageSpec {
                        commands: vec!["pip install -r /tmp/requirements.txt".into()],
                        mounts: mounts.clone(),
                        env: Vec::new(),
                        root: true,
                        force_rebuild: true,
                    }),
                ),
                planned_service(
                    "local-mounted",
                    ImageSource::LocalSqsh(local_image.clone()),
                    Some(PreparedImageSpec {
                        commands: vec!["pip install -r /tmp/requirements.txt".into()],
                        mounts,
                        env: Vec::new(),
                        root: true,
                        force_rebuild: true,
                    }),
                ),
            ],
        );

        let expected = build_runtime_plan(&plan);
        let with_custom = build_runtime_plan_with_fingerprinter(&plan, fingerprint_local_image);

        for (lhs, rhs) in expected
            .ordered_services
            .iter()
            .zip(with_custom.ordered_services.iter())
        {
            assert_eq!(lhs.runtime_image, rhs.runtime_image, "service {}", lhs.name);
            assert_eq!(
                lhs.prepare.as_ref().expect("prepare").force_rebuild,
                rhs.prepare.as_ref().expect("prepare").force_rebuild,
                "force_rebuild for service {}",
                lhs.name
            );
            assert!(
                !rhs.prepare.as_ref().expect("prepare").force_rebuild,
                "readable prepare.mounts must clear force_rebuild for service {}",
                lhs.name
            );
        }

        // Updating the mounted file must change the derived prepared path under
        // build_runtime_plan_with_fingerprinter identically to build_runtime_plan.
        fs::write(&req, b"numpy==2.1.0\n").expect("update req");
        let updated_expected = build_runtime_plan(&plan);
        let updated_custom = build_runtime_plan_with_fingerprinter(&plan, fingerprint_local_image);
        assert_ne!(
            updated_custom.ordered_services[0].runtime_image,
            with_custom.ordered_services[0].runtime_image
        );
        assert_eq!(
            updated_custom.ordered_services[0].runtime_image,
            updated_expected.ordered_services[0].runtime_image
        );
        assert_eq!(
            updated_custom.ordered_services[1].runtime_image,
            updated_expected.ordered_services[1].runtime_image
        );
    }
}
