//! Normalization from parsed spec into an execution plan.

mod deps;
mod model;
mod normalize;
mod placement;

use std::collections::BTreeMap;
use std::env;
use std::path::Path;

use anyhow::{Context, Result, bail};

use crate::spec::ComposeSpec;
use crate::spec_error::mark_spec_validation_error;

pub use model::{
    ExecutionSpec, ImageSource, Plan, PlanOptions, PlannedService, PreparedImageSpec,
    ServicePlacement, ServicePlacementMode,
};
pub use normalize::apply_resource_profile_defaults;

/// Builds a normalized plan from a validated compose spec.
///
/// # Errors
///
/// Returns an error when the compose file path cannot be normalized, the spec
/// violates semantic validation rules, or service dependencies and placement
/// cannot be resolved into one supported Slurm allocation plan.
pub fn build_plan(spec_path: &Path, spec: ComposeSpec) -> Result<Plan> {
    build_plan_with_options(spec_path, spec, PlanOptions::default())
}

/// Builds a normalized plan with explicit planning options.
///
/// # Errors
///
/// Returns an error when the compose file path cannot be normalized, the spec
/// violates semantic validation rules, or service dependencies and placement
/// cannot be resolved into one supported Slurm allocation plan.
pub fn build_plan_with_options(
    spec_path: &Path,
    spec: ComposeSpec,
    options: PlanOptions,
) -> Result<Plan> {
    // Every rejection in the planner is a semantic spec-validation failure
    // (undefined dependency, missing image, unsatisfiable geometry, ...), so it
    // must classify as an invalid spec (exit 2) exactly like failures at the
    // `ComposeSpec` load boundary, not as a generic exit-1 error.
    build_plan_with_options_inner(spec_path, spec, options).map_err(mark_spec_validation_error)
}

fn build_plan_with_options_inner(
    spec_path: &Path,
    mut spec: ComposeSpec,
    options: PlanOptions,
) -> Result<Plan> {
    normalize::apply_resource_profile_defaults(&mut spec.slurm, &options.resource_profiles)?;
    // Enforcement chokepoint: run the full spec validation + normalization here,
    // not just the slurm sub-check. `ComposeSpec` has all-public fields and a
    // derived `Deserialize`, so a serde-constructed or hand-built spec can reach
    // the planner without ever going through `load`. Validating here guarantees
    // every invariant the renderer assumes holds regardless of how the spec was
    // built. `validate` is idempotent, so re-running it after `load` already
    // validated (the CLI path) is a harmless no-op.
    spec.validate()?;
    let spec_path = if options.allow_missing_spec_path {
        crate::path_util::absolute_path(
            spec_path,
            options
                .project_dir_override
                .as_deref()
                .unwrap_or_else(|| Path::new(".")),
        )
    } else {
        normalize::normalize_existing_path(spec_path)?
    };
    let project_dir = options
        .project_dir_override
        .clone()
        .or_else(|| spec_path.parent().map(Path::to_path_buf))
        .context("compose file must have a parent directory")?;

    let name = if let Some(job_name) = spec.slurm.job_name.clone() {
        job_name
    } else if let Some(spec_name) = spec.name.clone() {
        spec_name
    } else {
        "hpc-compose".to_string()
    };

    if spec.services.is_empty() {
        bail!("spec must define at least one service");
    }

    let home_dir = options
        .home_dir
        .as_deref()
        .map(|path| path.to_string_lossy().into_owned())
        .or_else(|| env::var("HOME").ok());

    let cache_dir = normalize::resolve_cache_dir_with_home(
        &spec.slurm,
        &project_dir,
        options.cache_dir_default.as_deref(),
        home_dir.as_deref(),
    )?;

    let mut planned_services = BTreeMap::new();
    for (name, service) in &spec.services {
        let depends_on = service.depends_on.entries()?;
        let environment = service.environment.to_pairs()?;
        let host_mpi_environment = service
            .slurm
            .mpi
            .as_ref()
            .and_then(|mpi| mpi.host_mpi.as_ref())
            .map(|host_mpi| host_mpi.env.to_pairs())
            .transpose()?
            .unwrap_or_default();
        let host_mpi_bind_paths = service
            .slurm
            .mpi
            .as_ref()
            .and_then(|mpi| mpi.host_mpi.as_ref())
            .map(|host_mpi| host_mpi.bind_paths.len())
            .unwrap_or_default();
        if !spec.runtime.backend.supports_bind_mounts() && !service.volumes.is_empty() {
            bail!(
                "service '{name}' uses volumes with runtime.backend=host; host runtime does not apply container bind mounts"
            );
        }
        if !spec.runtime.backend.supports_bind_mounts() && host_mpi_bind_paths > 0 {
            bail!(
                "service '{name}' uses x-slurm.mpi.host_mpi.bind_paths with runtime.backend=host; host runtime does not apply container bind mounts"
            );
        }
        let mut volumes = Vec::with_capacity(service.volumes.len());
        for mount in &service.volumes {
            let mount =
                normalize::normalize_mount_with_home(mount, &project_dir, home_dir.as_deref())?;
            normalize::ensure_runtime_mount_destination_allowed(name, &mount)?;
            volumes.push(mount);
        }
        if let Some(host_mpi) = service
            .slurm
            .mpi
            .as_ref()
            .and_then(|mpi| mpi.host_mpi.as_ref())
        {
            for mount in &host_mpi.bind_paths {
                let mount =
                    normalize::normalize_mount_with_home(mount, &project_dir, home_dir.as_deref())?;
                normalize::ensure_runtime_mount_destination_allowed(name, &mount)?;
                volumes.push(mount);
            }
        }
        let mut environment = environment;
        environment.extend(host_mpi_environment);
        let working_dir = service.working_dir.clone();
        let execution = normalize::build_execution(
            service.entrypoint.as_ref(),
            service.command.as_ref(),
            working_dir.as_deref(),
            name,
        )?;
        if spec.runtime.backend.is_host() && matches!(execution, ExecutionSpec::ImageDefault) {
            bail!(
                "service '{name}' uses runtime.backend=host without an explicit command or entrypoint"
            );
        }
        if !spec.runtime.backend.supports_container_hooks() && service.slurm.has_container_hook() {
            bail!(
                "service '{name}' uses a container-context x-slurm prologue/epilogue hook with runtime.backend=host"
            );
        }
        if matches!(execution, ExecutionSpec::ImageDefault) && service.slurm.has_container_hook() {
            bail!(
                "service '{name}' uses a container-context x-slurm prologue/epilogue hook without an explicit command or entrypoint; define one so hpc-compose can wrap it"
            );
        }
        let image = normalize::normalize_image_with_home(
            service.image.as_deref(),
            spec.runtime.backend,
            &project_dir,
            name,
            home_dir.as_deref(),
        )?;
        let prepare = normalize::normalize_prepare_with_home(
            service.runtime.prepare.clone(),
            service.enroot.prepare.clone(),
            spec.runtime.backend,
            &project_dir,
            name,
            home_dir.as_deref(),
        )?;
        let failure_policy = service.slurm.normalized_failure_policy(name)?;

        planned_services.insert(
            name.clone(),
            PlannedService {
                name: name.clone(),
                image,
                execution,
                environment,
                volumes,
                working_dir,
                depends_on,
                readiness: service.readiness.clone(),
                assertions: service.assertions.clone(),
                failure_policy,
                placement: ServicePlacement {
                    mode: ServicePlacementMode::PrimaryNode,
                    nodes: 1,
                    ntasks: Some(1),
                    ntasks_per_node: None,
                    pin_to_primary_node: false,
                    node_indices: None,
                    exclude_indices: Vec::new(),
                    allow_overlap: false,
                },
                slurm: service.slurm.clone(),
                prepare,
            },
        );
    }

    placement::assign_service_placements(&spec.slurm, &mut planned_services)?;

    deps::validate_dependency_conditions(&planned_services)?;
    let ordered_names = deps::topo_sort(&planned_services)?;
    let mut ordered_services = Vec::with_capacity(ordered_names.len());
    for name in ordered_names {
        ordered_services.push(
            planned_services
                .get(&name)
                .cloned()
                .expect("service exists"),
        );
    }

    Ok(Plan {
        name,
        project_dir,
        spec_path,
        runtime: spec.runtime,
        cache_dir,
        slurm: spec.slurm,
        ordered_services,
    })
}

/// Returns a user-facing issue for cache paths that violate cluster policy.
#[must_use]
pub fn cache_path_policy_issue(path: &Path) -> Option<String> {
    crate::path_util::cache_path_policy_issue(path)
}

/// Returns a user-facing issue when a resolved `x-slurm.runtime_root` override
/// points at a node-local path, which would hide per-job logs and state from
/// compute nodes. Only explicit overrides are policed; the default
/// `<submit_dir>/.hpc-compose` layout mirrors the submit directory and is
/// governed by the submission environment.
#[must_use]
pub fn runtime_root_policy_issue(path: &Path) -> Option<String> {
    crate::path_util::runtime_root_policy_issue(path)
}

/// Extracts the registry hostname used by a remote image reference.
#[must_use]
pub fn registry_host_for_remote(remote: &str) -> String {
    crate::domain::registry_host_for_remote(remote)
}

#[cfg(test)]
mod tests;
