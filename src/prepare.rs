//! Runtime artifact preparation for container and host backends.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;

use anyhow::{Result, bail};

use crate::cache::{sha256_artifact_file, touch_manifest};
use crate::planner::ImageSource;
use crate::runtime_plan::{
    RuntimePlan, base_image_cache_key, base_image_path_for_backend, prepared_image_cache_key,
};
#[cfg(test)]
use crate::runtime_plan::{RuntimeService, base_image_path, build_runtime_plan};
use crate::spec::RuntimeBackend;

mod backend;
mod options;
mod stream;
mod transaction;

use backend::{ContainerPrepareBackend, LocalImageMatch, PyxisBackend, SifBackend};
use transaction::{
    PreparedArtifactTransaction, run_base_artifact_transaction, run_prepared_artifact_transaction,
};

use options::NoopPrepareReporter;
pub use options::{
    ArtifactAction, ArtifactStatus, ENROOT_TEMP_DIR_ENV, PREPARE_VERBOSE_ENV, PrepareOptions,
    PrepareReporter, PrepareSummary, ServicePrepareResult, prepare_verbose_enabled,
    resolve_enroot_temp_dir,
};

/// Imports and prepares any missing runtime artifacts for the given plan.
///
/// Equivalent to [`prepare_runtime_plan_with_reporter`] with a no-op reporter;
/// kept for callers that do not render sub-progress.
pub fn prepare_runtime_plan(
    plan: &RuntimePlan,
    options: &PrepareOptions,
) -> Result<PrepareSummary> {
    prepare_runtime_plan_with_reporter(plan, options, &NoopPrepareReporter)
}

/// Imports and prepares any missing runtime artifacts, forwarding live
/// sub-progress (image import phases, tool output, byte counts) to `reporter`.
pub fn prepare_runtime_plan_with_reporter(
    plan: &RuntimePlan,
    options: &PrepareOptions,
    reporter: &dyn PrepareReporter,
) -> Result<PrepareSummary> {
    match plan.runtime.backend {
        RuntimeBackend::Pyxis => {
            let backend = PyxisBackend::initialize(plan, options)?;
            prepare_container_runtime_plan(plan, options, reporter, &backend)
        }
        RuntimeBackend::Apptainer | RuntimeBackend::Singularity => {
            let backend = SifBackend::initialize(plan, options)?;
            prepare_container_runtime_plan(plan, options, reporter, &backend)
        }
        RuntimeBackend::Host => prepare_host_runtime_plan(plan),
    }
}

fn prepare_container_runtime_plan<B: ContainerPrepareBackend>(
    plan: &RuntimePlan,
    options: &PrepareOptions,
    reporter: &dyn PrepareReporter,
    backend: &B,
) -> Result<PrepareSummary> {
    let mut summary = PrepareSummary::default();
    let mut refreshed_base_images = HashSet::new();
    let mut local_image_digests: HashMap<PathBuf, Option<String>> = HashMap::new();

    for service in &plan.ordered_services {
        let mut result = ServicePrepareResult {
            service_name: service.name.clone(),
            base_image: None,
            runtime_image: ArtifactStatus {
                path: service.runtime_image.clone(),
                action: ArtifactAction::Present,
                note: None,
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
            },
        };

        let (is_local, base_artifact_sha256) = if let Some(local_match) =
            backend.match_local_image(service)
        {
            match local_match {
                LocalImageMatch::Supported { path, direct_note } => {
                    if !path.is_file() {
                        bail!("{}", backend.missing_local_image_error(service, path));
                    }
                    let artifact_sha256 = local_image_digests
                        .entry(path.to_path_buf())
                        .or_insert_with(|| sha256_artifact_file(path))
                        .clone();
                    let base_sha = artifact_sha256.clone();
                    result.runtime_image = ArtifactStatus {
                        path: path.to_path_buf(),
                        action: ArtifactAction::Present,
                        note: Some(direct_note.to_string()),
                        artifact_sha256,
                        registry_digest: None,
                        base_artifact_sha256: None,
                        prepare_recipe_sha256: None,
                    };
                    (true, base_sha)
                }
                LocalImageMatch::Unsupported { message } => bail!("{message}"),
            }
        } else {
            match &service.source {
                ImageSource::Remote(remote) => {
                    let base_path =
                        base_image_path_for_backend(&plan.cache_dir, service, plan.runtime.backend);
                    let base_cache_key = base_image_cache_key(service);
                    let base_outcome = run_base_artifact_transaction(
                        &base_path,
                        service,
                        &base_cache_key,
                        options.force_rebuild,
                        &mut refreshed_base_images,
                        reporter,
                        |staging| backend.import_base_image(service, remote, staging, reporter),
                    )?;
                    let base_sha = base_outcome.artifact_sha256.clone();
                    result.base_image = Some(ArtifactStatus {
                        path: base_path.clone(),
                        action: base_outcome.action,
                        note: None,
                        artifact_sha256: base_outcome.artifact_sha256.clone(),
                        registry_digest: base_outcome.registry_digest.clone(),
                        base_artifact_sha256: None,
                        prepare_recipe_sha256: None,
                    });
                    if service.prepare.is_none() {
                        result.runtime_image = ArtifactStatus {
                            path: base_path,
                            action: base_outcome.action,
                            note: Some(backend.direct_base_note().to_string()),
                            artifact_sha256: base_outcome.artifact_sha256,
                            registry_digest: base_outcome.registry_digest,
                            base_artifact_sha256: None,
                            prepare_recipe_sha256: None,
                        };
                    }
                    (false, base_sha)
                }
                ImageSource::Host => unreachable!("host backend handled before container prepare"),
                ImageSource::LocalSqsh(_) | ImageSource::LocalSif(_) => {
                    unreachable!("handled by backend.match_local_image")
                }
            }
        };

        let Some(prepare) = &service.prepare else {
            if !is_local {
                touch_manifest(&service.runtime_image)?;
            }
            report_settled_runtime_image(reporter, &result);
            summary.services.push(result);
            continue;
        };

        let prepared_cache_key = prepared_image_cache_key(service, prepare, plan.runtime.backend);
        result.runtime_image = run_prepared_artifact_transaction(
            &PreparedArtifactTransaction {
                service,
                prepare,
                cache_key: &prepared_cache_key,
                base_artifact_sha256: base_artifact_sha256.as_deref(),
                force_rebuild: options.force_rebuild,
                reporter,
            },
            |staging| backend.build_prepared_image(service, prepare, staging, reporter),
        )?;
        report_settled_runtime_image(reporter, &result);
        summary.services.push(result);
    }

    Ok(summary)
}

/// Tells the reporter as soon as a service's final runtime artifact was built or
/// came straight from the cache, so live progress marks it done without waiting
/// for the summary and never blames it for a later service's failure. Local
/// images used as-is need no image work and report nothing.
fn report_settled_runtime_image(reporter: &dyn PrepareReporter, result: &ServicePrepareResult) {
    match result.runtime_image.action {
        ArtifactAction::Built => reporter.step_completed(&result.service_name),
        ArtifactAction::Reused => reporter.step_reused(&result.service_name),
        ArtifactAction::Present => {}
    }
}

fn prepare_host_runtime_plan(plan: &RuntimePlan) -> Result<PrepareSummary> {
    let mut summary = PrepareSummary::default();
    for service in &plan.ordered_services {
        summary.services.push(ServicePrepareResult {
            service_name: service.name.clone(),
            base_image: None,
            runtime_image: ArtifactStatus {
                path: PathBuf::new(),
                action: ArtifactAction::Present,
                note: Some("host runtime does not use image artifacts".to_string()),
                artifact_sha256: None,
                registry_digest: None,
                base_artifact_sha256: None,
                prepare_recipe_sha256: None,
            },
        });
    }
    Ok(summary)
}

#[cfg(test)]
use backend::{canonicalize_sif_remote_ref, import_base_image_with_verbose, temporary_rootfs_name};
#[cfg(test)]
use options::{
    PREPARE_GPU_ENV, enroot_data_dir, enroot_env, ensure_binary_available, gpu_flag_enabled,
    prepare_gpu_enabled, sif_cache_defaults, sif_sandbox_root_dir,
};
#[cfg(test)]
use std::path::Path;
#[cfg(test)]
use stream::{
    StreamCtx, StreamFailureSignals, for_each_line_lossy, is_missing_image_error,
    is_stale_handle_error, run_container_command, run_streamed_command,
    run_streamed_command_with_verbose,
};
#[cfg(test)]
use transaction::{create_cache_dirs, ensure_parent_dir, temporary_artifact_staging_path};

#[cfg(test)]
mod tests;
