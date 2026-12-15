//! Backend-specific container runtime preparation strategies.

use std::cell::Cell;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Result, bail};

use super::options::{
    ENROOT_TEMP_DIR_ENV, NVIDIA_HOOK_DISABLED, PrepareOptions, PrepareReporter, enroot_data_dir,
    enroot_env, enroot_scratch_prefix, resolved_enroot_temp_dir, sif_cache_env,
    sif_sandbox_root_dir,
};
use super::stream::{
    StreamCtx, is_missing_image_error, is_stale_handle_error, run_container_command,
};
use super::transaction::{create_cache_dirs, create_private_scratch_dir};
use crate::domain::artifact_filename_token;
use crate::planner::{ImageSource, PreparedImageSpec};
use crate::runtime_plan::{RuntimePlan, RuntimeService, base_image_path_for_backend};
use crate::spec::RuntimeBackend;
use crate::time_util::unix_timestamp_nanos;

/// One-time hint shown before a remote image import/build. Kept out of the
/// phase text so live progress rows stay short enough for an 80-column terminal.
const FIRST_IMPORT_HINT: &str = "the first import of an image may take several minutes";
/// One-time hint shown before unpacking a base image into a prepare rootfs.
const UNSQUASH_HINT: &str = "unpacking the base image for prepare commands may take a minute";

/// Local image classification produced by a container prepare backend.
pub(super) enum LocalImageMatch<'a> {
    /// Local image format supported directly by this backend.
    Supported {
        path: &'a Path,
        direct_note: &'static str,
    },
    /// Local image format incompatible with this backend.
    Unsupported { message: String },
}

/// Strategy encapsulating backend-specific base import and prepared image build steps.
pub(super) trait ContainerPrepareBackend {
    fn match_local_image<'a>(&self, service: &'a RuntimeService) -> Option<LocalImageMatch<'a>>;
    fn missing_local_image_error(&self, service: &RuntimeService, path: &Path) -> String;
    fn direct_base_note(&self) -> &'static str;
    fn import_base_image(
        &self,
        service: &RuntimeService,
        remote: &str,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()>;
    fn build_prepared_image(
        &self,
        service: &RuntimeService,
        prepare: &PreparedImageSpec,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()>;
}

/// Pyxis/Enroot prepare backend producing `.sqsh` base and prepared images.
pub(super) struct PyxisBackend<'a> {
    cache_dir: &'a Path,
    enroot_bin: &'a str,
    keep_failed_prep: bool,
    verbose: bool,
    disable_nvidia_hook: bool,
    temp_dir: PathBuf,
    data_dir: PathBuf,
    owns_data_dir: bool,
    failed: Cell<bool>,
    envs: Vec<(String, String)>,
}

impl Drop for PyxisBackend<'_> {
    fn drop(&mut self) {
        if self.keep_failed_prep && self.failed.get() {
            return;
        }
        let _ = fs::remove_dir_all(&self.temp_dir);
        if self.owns_data_dir {
            let _ = fs::remove_dir_all(&self.data_dir);
        }
    }
}

impl<'a> PyxisBackend<'a> {
    pub(super) fn initialize(plan: &'a RuntimePlan, options: &'a PrepareOptions) -> Result<Self> {
        super::options::ensure_binary_available(
            &options.enroot_bin,
            "Enroot is required for up/run; install it or pass a valid enroot binary path",
        )?;
        create_cache_dirs(plan)?;
        // Use an hpc-compose-owned, per-prepare subdirectory of the resolved temp
        // dir as ENROOT_TEMP_PATH so the stale-handle retry can clean it without ever
        // touching the user's other files (the resolved dir may be a shared location
        // like /tmp) or a concurrent run's in-flight extraction.
        let resolved_temp = resolved_enroot_temp_dir(plan, options);
        let temp_dir = create_private_scratch_dir(&enroot_scratch_prefix(&resolved_temp))?;
        // When the extraction scratch is redirected node-local (to dodge slow/ESTALE
        // shared-FS extraction), put the transient prepare rootfs (ENROOT_DATA_PATH,
        // where `enroot create` unsquashes the image) node-local alongside it so the
        // `unsquashfs` is fast too. The persistent layer cache stays on the shared cache.
        let data_dir = enroot_data_dir(&resolved_temp, &plan.cache_dir);
        let owns_data_dir = data_dir != plan.cache_dir.join("enroot/data");
        let data_dir = if owns_data_dir {
            create_private_scratch_dir(&data_dir).inspect_err(|_| {
                // Initialization failed before Drop can take responsibility.
                let _ = fs::remove_dir(&temp_dir);
            })?
        } else {
            data_dir
        };
        let disable_nvidia_hook = !options.effective_gpu_hook();
        let envs = enroot_env(&plan.cache_dir, &data_dir, &temp_dir, disable_nvidia_hook);
        Ok(Self {
            cache_dir: &plan.cache_dir,
            enroot_bin: &options.enroot_bin,
            keep_failed_prep: options.keep_failed_prep,
            verbose: options.effective_verbose(),
            disable_nvidia_hook,
            temp_dir,
            data_dir,
            owns_data_dir,
            failed: Cell::new(false),
            envs,
        })
    }

    fn run_prepare_sequence(
        &self,
        service: &RuntimeService,
        prepare: &PreparedImageSpec,
        rootfs_name: &str,
        base_image: &Path,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()> {
        let _ = remove_rootfs(
            self.enroot_bin,
            &self.envs,
            rootfs_name,
            reporter,
            &service.name,
            self.verbose,
        );

        reporter.step_notice(&service.name, UNSQUASH_HINT);
        run_container_command(
            self.enroot_bin,
            &self.envs,
            vec![
                "create".to_string(),
                "--force".to_string(),
                "--name".to_string(),
                rootfs_name.to_string(),
                base_image.display().to_string(),
            ],
            &format!("create prepare rootfs for service '{}'", service.name),
            &StreamCtx {
                reporter,
                service: &service.name,
                phase: "creating prepare rootfs",
                target: None,
            },
            self.verbose,
        )?;

        for (index, command) in prepare.commands.iter().enumerate() {
            let mut args = vec!["start".to_string()];
            if prepare.root {
                args.push("--root".to_string());
            }
            args.push("--rw".to_string());
            for mount in &prepare.mounts {
                args.push("--mount".to_string());
                args.push(mount.clone());
            }
            // Disable the NVIDIA hook for CPU-only prepare on the login node (before
            // the user's prepare.env, so an explicit override there still wins).
            if self.disable_nvidia_hook {
                args.push("--env".to_string());
                args.push(format!("NVIDIA_VISIBLE_DEVICES={NVIDIA_HOOK_DISABLED}"));
            }
            for (key, value) in &prepare.env {
                args.push("--env".to_string());
                args.push(format!("{key}={value}"));
            }
            args.push(rootfs_name.to_string());
            args.push("/bin/sh".to_string());
            args.push("-lc".to_string());
            args.push(command.clone());

            run_container_command(
                self.enroot_bin,
                &self.envs,
                args,
                &format!("run prepare command for service '{}'", service.name),
                &StreamCtx {
                    reporter,
                    service: &service.name,
                    phase: &format!(
                        "running prepare step {}/{}",
                        index + 1,
                        prepare.commands.len()
                    ),
                    target: None,
                },
                self.verbose,
            )
            .map_err(|err| enrich_prepare_mount_error(err, prepare, &service.name))?;
        }

        run_container_command(
            self.enroot_bin,
            &self.envs,
            vec![
                "export".to_string(),
                "--force".to_string(),
                "--output".to_string(),
                staging.display().to_string(),
                rootfs_name.to_string(),
            ],
            &format!("export prepared image for service '{}'", service.name),
            &StreamCtx {
                reporter,
                service: &service.name,
                phase: "exporting prepared image",
                target: Some(staging),
            },
            self.verbose,
        )?;

        Ok(())
    }
}

impl ContainerPrepareBackend for PyxisBackend<'_> {
    fn match_local_image<'a>(&self, service: &'a RuntimeService) -> Option<LocalImageMatch<'a>> {
        match &service.source {
            ImageSource::LocalSqsh(path) => Some(LocalImageMatch::Supported {
                path,
                direct_note: "uses local .sqsh directly",
            }),
            ImageSource::LocalSif(path) => Some(LocalImageMatch::Unsupported {
                message: format!(
                    "service '{}' references SIF image '{}', but runtime.backend=pyxis requires Enroot-compatible images",
                    service.name,
                    path.display()
                ),
            }),
            ImageSource::Remote(_) | ImageSource::Host => None,
        }
    }

    fn missing_local_image_error(&self, service: &RuntimeService, path: &Path) -> String {
        format!(
            "service '{}' references local image '{}', but the path does not exist or is not a regular file",
            service.name,
            path.display()
        )
    }

    fn direct_base_note(&self) -> &'static str {
        "base cache artifact is used directly at runtime"
    }

    fn import_base_image(
        &self,
        service: &RuntimeService,
        remote: &str,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()> {
        let result = import_base_image_with_verbose(
            self.enroot_bin,
            &self.envs,
            remote,
            staging,
            &self.temp_dir,
            &service.name,
            reporter,
            self.verbose,
        );
        if result.is_err() {
            self.failed.set(true);
        }
        result
    }

    fn build_prepared_image(
        &self,
        service: &RuntimeService,
        prepare: &PreparedImageSpec,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()> {
        let rootfs_name = temporary_rootfs_name(service);
        let base_image = match &service.source {
            ImageSource::LocalSqsh(path) => path.clone(),
            ImageSource::Remote(_) => {
                base_image_path_for_backend(self.cache_dir, service, RuntimeBackend::Pyxis)
            }
            ImageSource::LocalSif(_) | ImageSource::Host => unreachable!("validated by backend"),
        };

        let cleanup_result = self.run_prepare_sequence(
            service,
            prepare,
            &rootfs_name,
            &base_image,
            staging,
            reporter,
        );

        match cleanup_result {
            Ok(()) => {
                remove_rootfs(
                    self.enroot_bin,
                    &self.envs,
                    &rootfs_name,
                    reporter,
                    &service.name,
                    self.verbose,
                )?;
                Ok(())
            }
            Err(err) => {
                self.failed.set(true);
                if !self.keep_failed_prep {
                    let _ = remove_rootfs(
                        self.enroot_bin,
                        &self.envs,
                        &rootfs_name,
                        reporter,
                        &service.name,
                        self.verbose,
                    );
                }
                Err(err)
            }
        }
    }
}

/// Apptainer/Singularity prepare backend producing `.sif` base and prepared images.
pub(super) struct SifBackend<'a> {
    cache_dir: &'a Path,
    backend: RuntimeBackend,
    runtime_bin: &'a str,
    keep_failed_prep: bool,
    verbose: bool,
    sandbox_root: PathBuf,
    owns_sandbox_root: bool,
    failed: Cell<bool>,
    env: Vec<(String, String)>,
}

impl Drop for SifBackend<'_> {
    fn drop(&mut self) {
        if self.keep_failed_prep && self.failed.get() {
            return;
        }
        if self.owns_sandbox_root {
            let _ = fs::remove_dir_all(&self.sandbox_root);
        }
    }
}

impl<'a> SifBackend<'a> {
    pub(super) fn initialize(plan: &'a RuntimePlan, options: &'a PrepareOptions) -> Result<Self> {
        let Some(runtime_bin) = plan
            .runtime
            .backend
            .select_sif_binary(&options.apptainer_bin, &options.singularity_bin)
        else {
            bail!(
                "internal error: backend '{}' is not a SIF runtime",
                plan.runtime.backend.as_str()
            );
        };
        super::options::ensure_binary_available(
            runtime_bin,
            &format!(
                "{runtime_bin} is required for runtime.backend={}; install it or pass the matching binary path",
                plan.runtime.backend.as_str()
            ),
        )?;
        create_cache_dirs(plan)?;
        let resolved_temp = resolved_enroot_temp_dir(plan, options);
        let sandbox_root = sif_sandbox_root_dir(&resolved_temp, &plan.cache_dir);
        let owns_sandbox_root = sandbox_root != plan.cache_dir.join("prepared");
        let sif_env = sif_cache_env(plan, options);
        for (_, dir) in &sif_env {
            fs::create_dir_all(dir).map_err(|err| {
                anyhow::Error::new(err)
                    .context(format!("failed to create Apptainer cache directory {dir}"))
            })?;
        }
        let sandbox_root = if owns_sandbox_root {
            create_private_scratch_dir(&sandbox_root)?
        } else {
            sandbox_root
        };
        Ok(Self {
            cache_dir: &plan.cache_dir,
            backend: plan.runtime.backend,
            runtime_bin,
            keep_failed_prep: options.keep_failed_prep,
            verbose: options.effective_verbose(),
            sandbox_root,
            owns_sandbox_root,
            failed: Cell::new(false),
            env: sif_env,
        })
    }

    fn run_prepare_sequence(
        &self,
        service: &RuntimeService,
        prepare: &PreparedImageSpec,
        sandbox: &Path,
        base_image: &Path,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()> {
        let _ = fs::remove_dir_all(sandbox);
        let mut build_args = vec![
            "build".to_string(),
            "--force".to_string(),
            "--sandbox".to_string(),
        ];
        if prepare.root {
            build_args.push("--fakeroot".to_string());
        }
        build_args.push(sandbox.display().to_string());
        build_args.push(base_image.display().to_string());
        run_container_command(
            self.runtime_bin,
            &self.env,
            build_args,
            &format!("create prepare sandbox for service '{}'", service.name),
            &StreamCtx {
                reporter,
                service: &service.name,
                phase: "creating prepare sandbox",
                target: None,
            },
            self.verbose,
        )?;

        for (index, command) in prepare.commands.iter().enumerate() {
            let mut args = vec!["exec".to_string(), "--writable".to_string()];
            if prepare.root {
                args.push("--fakeroot".to_string());
            }
            for mount in &prepare.mounts {
                args.push("--bind".to_string());
                args.push(mount.clone());
            }
            for (key, value) in &prepare.env {
                args.push("--env".to_string());
                args.push(format!("{key}={value}"));
            }
            args.push(sandbox.display().to_string());
            args.push("/bin/sh".to_string());
            args.push("-lc".to_string());
            args.push(command.clone());
            run_container_command(
                self.runtime_bin,
                &self.env,
                args,
                &format!("run prepare command for service '{}'", service.name),
                &StreamCtx {
                    reporter,
                    service: &service.name,
                    phase: &format!(
                        "running prepare step {}/{}",
                        index + 1,
                        prepare.commands.len()
                    ),
                    target: None,
                },
                self.verbose,
            )
            .map_err(|err| enrich_prepare_mount_error(err, prepare, &service.name))?;
        }

        let mut export_args = vec!["build".to_string(), "--force".to_string()];
        if prepare.root {
            export_args.push("--fakeroot".to_string());
        }
        export_args.push(staging.display().to_string());
        export_args.push(sandbox.display().to_string());
        run_container_command(
            self.runtime_bin,
            &self.env,
            export_args,
            &format!("export prepared SIF for service '{}'", service.name),
            &StreamCtx {
                reporter,
                service: &service.name,
                phase: "exporting prepared SIF",
                target: Some(staging),
            },
            self.verbose,
        )
    }
}

impl ContainerPrepareBackend for SifBackend<'_> {
    fn match_local_image<'a>(&self, service: &'a RuntimeService) -> Option<LocalImageMatch<'a>> {
        match &service.source {
            ImageSource::LocalSif(path) => Some(LocalImageMatch::Supported {
                path,
                direct_note: "uses local .sif directly",
            }),
            ImageSource::LocalSqsh(path) => Some(LocalImageMatch::Unsupported {
                message: format!(
                    "service '{}' references Enroot image '{}', but runtime.backend={} requires SIF images",
                    service.name,
                    path.display(),
                    self.backend.as_str()
                ),
            }),
            ImageSource::Remote(_) | ImageSource::Host => None,
        }
    }

    fn missing_local_image_error(&self, service: &RuntimeService, path: &Path) -> String {
        format!(
            "service '{}' references local SIF image '{}', but the path does not exist or is not a regular file",
            service.name,
            path.display()
        )
    }

    fn direct_base_note(&self) -> &'static str {
        "base SIF cache artifact is used directly at runtime"
    }

    fn import_base_image(
        &self,
        service: &RuntimeService,
        remote: &str,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()> {
        let canonical = canonicalize_sif_remote_ref(remote);
        reporter.step_notice(&service.name, FIRST_IMPORT_HINT);
        let result = run_container_command(
            self.runtime_bin,
            &self.env,
            [
                "build".to_string(),
                "--force".to_string(),
                staging.display().to_string(),
                canonical.clone(),
            ],
            &format!("build base SIF for service '{}'", service.name),
            &StreamCtx {
                reporter,
                service: &service.name,
                phase: &format!("building {canonical}"),
                target: Some(staging),
            },
            self.verbose,
        );
        if result.is_err() {
            self.failed.set(true);
        }
        result
    }

    fn build_prepared_image(
        &self,
        service: &RuntimeService,
        prepare: &PreparedImageSpec,
        staging: &Path,
        reporter: &dyn PrepareReporter,
    ) -> Result<()> {
        let sandbox = temporary_sandbox_path(&self.sandbox_root, service);
        let base_image = match &service.source {
            ImageSource::LocalSif(path) => path.clone(),
            ImageSource::Remote(_) => {
                base_image_path_for_backend(self.cache_dir, service, self.backend)
            }
            ImageSource::LocalSqsh(_) | ImageSource::Host => unreachable!("validated by backend"),
        };

        let cleanup_result =
            self.run_prepare_sequence(service, prepare, &sandbox, &base_image, staging, reporter);
        match cleanup_result {
            Ok(()) => {
                let _ = fs::remove_dir_all(&sandbox);
                Ok(())
            }
            Err(err) => {
                self.failed.set(true);
                if !self.keep_failed_prep {
                    let _ = fs::remove_dir_all(&sandbox);
                }
                Err(err)
            }
        }
    }
}

fn remove_rootfs(
    enroot_bin: &str,
    envs: &[(String, String)],
    rootfs_name: &str,
    reporter: &dyn PrepareReporter,
    service: &str,
    verbose: bool,
) -> Result<()> {
    run_container_command(
        enroot_bin,
        envs,
        vec![
            "remove".to_string(),
            "--force".to_string(),
            rootfs_name.to_string(),
        ],
        "remove temporary prepare rootfs",
        &StreamCtx::quiet(reporter, service),
        verbose,
    )
}

pub(super) fn temporary_rootfs_name(service: &RuntimeService) -> String {
    // Collision-resistant across concurrent prepares of the same service: a
    // whole-second timestamp alone let two processes derive the same name and
    // clobber each other via `enroot create/remove --force`. Mix in the pid,
    // sub-second nanos, and a per-process counter. The name is transient, so
    // widening it has no downstream cost.
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let nanos = unix_timestamp_nanos();
    let seq = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    format!(
        "hpc-compose-{}-{}-{}-{}",
        artifact_filename_token(&service.name),
        std::process::id(),
        nanos,
        seq
    )
}

fn temporary_sandbox_path(sandbox_root: &Path, service: &RuntimeService) -> PathBuf {
    sandbox_root.join(format!("{}.sandbox", temporary_rootfs_name(service)))
}

/// Imports a base image, streaming live progress, with a single retry on a
/// clean temp directory when the failure looks like a stale-NFS-handle error,
/// and a targeted remediation appended on final failure.
#[allow(clippy::too_many_arguments)]
pub(super) fn import_base_image_with_verbose(
    enroot_bin: &str,
    envs: &[(String, String)],
    remote: &str,
    base_path: &Path,
    temp_dir: &Path,
    service: &str,
    reporter: &dyn PrepareReporter,
    verbose: bool,
) -> Result<()> {
    let import = |reporter: &dyn PrepareReporter| {
        run_container_command(
            enroot_bin,
            envs,
            [
                "import".to_string(),
                "-o".to_string(),
                base_path.display().to_string(),
                remote.to_string(),
            ],
            &format!("import base image for service '{service}'"),
            &StreamCtx {
                reporter,
                service,
                phase: &format!("importing {remote}"),
                target: Some(base_path),
            },
            verbose,
        )
    };

    reporter.step_notice(service, FIRST_IMPORT_HINT);
    match import(reporter) {
        Ok(()) => Ok(()),
        Err(err) if is_stale_handle_error(&err) && !crate::interrupt::is_interrupted() => {
            // Likely a transient stale handle or a stale partial temp dir from an
            // interrupted import; clean the scratch tree and try once more.
            reporter.step_notice(
                service,
                &format!(
                    "{service}: stale file handle during import; cleaning temp dir and retrying once"
                ),
            );
            clean_enroot_temp_dir(temp_dir);
            import(reporter).map_err(|err| enrich_import_error(err, temp_dir))
        }
        Err(err) => Err(enrich_import_error(err, temp_dir)),
    }
}

/// Appends targeted remediation to an import failure: either a stale-handle issue
/// on the extraction filesystem, or a registry reference that could not be pulled.
fn enrich_import_error(err: anyhow::Error, temp_dir: &Path) -> anyhow::Error {
    if is_stale_handle_error(&err) {
        return err.context(format!(
            "enroot's temporary extraction directory ({}) is on a filesystem that cannot sustain \
             image extraction (stale file handle / squashfs read error). Point it at fast \
             node-local storage: set x-slurm.enroot_temp_dir (compose), cache.enroot_temp_dir \
             (settings), or {ENROOT_TEMP_DIR_ENV} to e.g. /tmp/$USER-hpc-compose-enroot. The \
             final image and layer cache stay on the shared cache. Also remove any stale temp \
             dirs left by interrupted imports.",
            temp_dir.display()
        ));
    }
    if is_missing_image_error(&err) {
        return err.context(
            "the container image could not be pulled — the tag may not exist or the registry \
             requires authentication. Verify the reference exists before submitting, e.g. \
             `skopeo inspect docker://<image>` or `docker manifest inspect <image>`. \
             `hpc-compose lint` (HPC007) flags mutable/`latest` tags but cannot confirm a tag \
             actually exists on the registry.",
        );
    }
    err
}

/// Appends a diagnostic listing the active prepare bind mounts when a prepare
/// command fails. Surfaces the common failure mode where a mount source on a
/// network/shared filesystem breaks at prepare time (made more likely by a
/// node-local enroot scratch dir), and points at the dependency-only pattern.
fn enrich_prepare_mount_error(
    err: anyhow::Error,
    prepare: &PreparedImageSpec,
    service: &str,
) -> anyhow::Error {
    if prepare.mounts.is_empty() {
        return err;
    }
    err.context(format!(
        "prepare command for service '{service}' failed with bind mounts active ({}). If a mount \
         source is on a network/shared filesystem it can fail at prepare time (especially with a \
         node-local enroot scratch dir). Prefer a dependency-only prepare — install dependencies \
         into the image and mount your source as a runtime volume instead of a prepare.mounts entry \
         — or ensure the mount source is reachable and stable on the prepare host.",
        prepare.mounts.join(", ")
    ))
}

/// Best-effort removal of leftover enroot extraction artifacts (e.g. `*/rootfs`
/// trees from an interrupted import) inside hpc-compose's private scratch
/// subdir. Callers MUST pass an hpc-compose-owned directory (see
/// [`super::transaction::create_private_scratch_dir`]), never a user-shared path, because every entry is
/// removed. Never fails the caller; the directory itself is preserved.
fn clean_enroot_temp_dir(temp_dir: &Path) {
    let Ok(entries) = fs::read_dir(temp_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            let _ = fs::remove_dir_all(&path);
        } else {
            let _ = fs::remove_file(&path);
        }
    }
}

/// Converts Enroot's `scheme://registry#repo` separator to the standard
/// `scheme://registry/repo` syntax accepted by Apptainer and Singularity.
pub(super) fn canonicalize_sif_remote_ref(remote: &str) -> String {
    let Some((scheme, rest)) = remote.split_once("://") else {
        return remote.to_string();
    };
    if let Some((registry, repo)) = rest.split_once('#')
        && !registry.is_empty()
        && !repo.is_empty()
    {
        return format!(
            "{scheme}://{}/{}",
            registry.trim_end_matches('/'),
            repo.trim_start_matches('/')
        );
    }
    remote.to_string()
}
