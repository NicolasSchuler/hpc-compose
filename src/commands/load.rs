//! Input-loading adapters shared across commands.
//!
//! These helpers discover cluster metadata from a resolved compose-file
//! location or turn a compose file on disk into a [`Plan`], [`RuntimePlan`], or
//! [`EffectiveComposeConfig`] via the planner/prepare pipeline. They are
//! orchestration concerns (not presentation), so they live in the commands
//! layer rather than the output module.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use anyhow::Result;
use hpc_compose::cluster::ClusterProfile;
use hpc_compose::context::{ResolvedContext, ResourceProfile};
use hpc_compose::planner::{Plan, PlanOptions, build_plan_with_options};
use hpc_compose::prepare::PrepareOptions;
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::{ComposeSpec, EffectiveComposeConfig, OverlayProvenance};

#[derive(Clone)]
pub(crate) struct LoadRequest<'a> {
    pub(crate) paths: Vec<PathBuf>,
    pub(crate) vars: &'a BTreeMap<String, String>,
    pub(crate) cache_dir_default: Option<&'a Path>,
    pub(crate) resource_profiles: &'a BTreeMap<String, ResourceProfile>,
}

impl<'a> LoadRequest<'a> {
    pub(crate) fn from_context(context: &'a ResolvedContext) -> Self {
        Self {
            paths: context.effective_compose_files(),
            vars: &context.interpolation_vars,
            cache_dir_default: Some(&context.cache_dir.value),
            resource_profiles: &context.resource_profiles,
        }
    }

    pub(crate) fn with_paths(mut self, paths: Vec<PathBuf>) -> Self {
        self.paths = paths;
        self
    }

    pub(crate) fn primary_path(&self) -> &Path {
        self.paths
            .first()
            .map(PathBuf::as_path)
            .unwrap_or_else(|| Path::new("compose.yaml"))
    }
}

pub(crate) struct LoadedSubmission {
    pub(crate) effective_config: EffectiveComposeConfig,
    pub(crate) runtime_plan: RuntimePlan,
}

pub(crate) fn prepare_options(
    context: &ResolvedContext,
    keep_failed_prep: bool,
    force_rebuild: bool,
) -> PrepareOptions {
    PrepareOptions {
        enroot_bin: context.binaries.enroot.value.clone(),
        apptainer_bin: context.binaries.apptainer.value.clone(),
        singularity_bin: context.binaries.singularity.value.clone(),
        keep_failed_prep,
        force_rebuild,
        enroot_temp_dir: context.enroot_temp_dir.clone(),
        ..PrepareOptions::default()
    }
}

pub(crate) fn load_discovered_cluster_profile(
    context: &ResolvedContext,
) -> Result<Option<ClusterProfile>> {
    if let Some(configured) = context.cluster_profile.as_deref() {
        return Ok(Some(hpc_compose::cluster::load_cluster_profile(
            configured,
        )?));
    }
    let start = context
        .compose_file
        .value
        .parent()
        .unwrap_or_else(|| Path::new("."));
    hpc_compose::cluster::load_discovered_cluster_profile(start)
}

#[cfg(test)]
pub(crate) fn load_plan_from_path(path: &Path) -> Result<Plan> {
    let spec = ComposeSpec::load(path)?;
    hpc_compose::planner::build_plan(path, spec)
}

#[cfg(test)]
pub(crate) fn load_runtime_plan_from_path(path: &Path) -> Result<RuntimePlan> {
    let plan = load_plan_from_path(path)?;
    Ok(build_runtime_plan(&plan))
}

fn load_spec_and_plan_with_provenance(
    request: &LoadRequest<'_>,
) -> Result<(ComposeSpec, Plan, OverlayProvenance)> {
    let (spec, provenance) = ComposeSpec::load_many_with_provenance(&request.paths, request.vars)?;
    let plan = build_plan_with_options(
        request.primary_path(),
        spec.clone(),
        PlanOptions {
            cache_dir_default: request.cache_dir_default.map(Path::to_path_buf),
            resource_profiles: request.resource_profiles.clone(),
            ..PlanOptions::default()
        },
    )?;
    Ok((spec, plan, provenance))
}

fn load_spec_and_plan(request: LoadRequest<'_>) -> Result<(ComposeSpec, Plan)> {
    let (spec, plan, _) = load_spec_and_plan_with_provenance(&request)?;
    Ok((spec, plan))
}

pub(crate) fn load_plan_with_provenance(
    request: LoadRequest<'_>,
) -> Result<(Plan, OverlayProvenance)> {
    let (_, plan, provenance) = load_spec_and_plan_with_provenance(&request)?;
    Ok((plan, provenance))
}

fn effective_config_from_spec_and_plan(
    mut spec: ComposeSpec,
    plan: &Plan,
) -> Result<EffectiveComposeConfig> {
    spec.slurm = plan.slurm.clone();
    let normalized_policies = plan
        .ordered_services
        .iter()
        .map(|service| (service.name.clone(), service.failure_policy.clone()))
        .collect::<BTreeMap<_, _>>();
    spec.effective_config(&plan.cache_dir, &normalized_policies)
}

pub(crate) fn load_plan(request: LoadRequest<'_>) -> Result<Plan> {
    let (_, plan) = load_spec_and_plan(request)?;
    Ok(plan)
}

pub(crate) fn load_runtime_plan(request: LoadRequest<'_>) -> Result<RuntimePlan> {
    let plan = load_plan(request)?;
    Ok(build_runtime_plan(&plan))
}

pub(crate) fn load_plan_and_runtime(request: LoadRequest<'_>) -> Result<(Plan, RuntimePlan)> {
    let plan = load_plan(request)?;
    let runtime_plan = build_runtime_plan(&plan);
    Ok((plan, runtime_plan))
}

pub(crate) fn load_effective_config(request: LoadRequest<'_>) -> Result<EffectiveComposeConfig> {
    let (spec, plan) = load_spec_and_plan(request)?;
    effective_config_from_spec_and_plan(spec, &plan)
}

pub(crate) fn load_effective_config_with_spec_cache_dir(
    request: LoadRequest<'_>,
) -> Result<(EffectiveComposeConfig, Option<String>)> {
    let (spec, plan) = load_spec_and_plan(request)?;
    let explicit_cache_dir = spec.slurm.cache_dir.clone();
    let effective = effective_config_from_spec_and_plan(spec, &plan)?;
    Ok((effective, explicit_cache_dir))
}

pub(crate) fn load_submission_inputs(request: LoadRequest<'_>) -> Result<LoadedSubmission> {
    let (spec, plan) = load_spec_and_plan(request)?;
    let effective_config = effective_config_from_spec_and_plan(spec, &plan)?;
    let runtime_plan = build_runtime_plan(&plan);
    Ok(LoadedSubmission {
        effective_config,
        runtime_plan,
    })
}

pub(crate) fn run_static_preflight(
    plan: &RuntimePlan,
    profile: Option<&ClusterProfile>,
    inspect_submission_environment: bool,
) -> crate::diagnostics::Report {
    crate::lint::run_static_report(plan, profile, inspect_submission_environment)
}

pub(crate) fn run_preflight_with_static(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    inspect_submission_environment: bool,
) -> crate::diagnostics::Report {
    run_preflight_with_static_reporting(
        plan,
        options,
        inspect_submission_environment,
        &crate::preflight::NoopFsProbeReporter,
    )
}

fn run_preflight_with_static_reporting(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    inspect_submission_environment: bool,
    fs_probe_reporter: &dyn crate::preflight::FsProbeReporter,
) -> crate::diagnostics::Report {
    let mut report = run_static_preflight(
        plan,
        options.cluster_profile.as_ref(),
        inspect_submission_environment,
    );
    let host = crate::preflight::run_with_fs_probe_reporter(plan, options, fs_probe_reporter);
    report.items = host.items;
    report
}

pub(crate) fn run_preflight_checks(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
) -> crate::diagnostics::Report {
    run_preflight_with_static(plan, options, options.require_submit_tools)
}

/// [`run_preflight_checks`], reporting `--fs-probes` progress to `reporter`.
pub(crate) fn run_preflight_checks_reporting_fs_probes(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    reporter: &dyn crate::preflight::FsProbeReporter,
) -> crate::diagnostics::Report {
    run_preflight_with_static_reporting(plan, options, options.require_submit_tools, reporter)
}
