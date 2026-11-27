//! Input-loading adapters shared across commands.
//!
//! These helpers discover cluster metadata from a resolved compose-file
//! location or turn a compose file on disk into a [`Plan`], [`RuntimePlan`], or
//! [`EffectiveComposeConfig`] via the planner/prepare pipeline. They are
//! orchestration concerns (not presentation), so they live in the commands
//! layer rather than the output module.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::Result;
use hpc_compose::cluster::ClusterProfile;
use hpc_compose::context::{ResolvedContext, ResourceProfile};
use hpc_compose::planner::{Plan, PlanOptions, build_plan_with_options};
use hpc_compose::prepare::PrepareOptions;
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::{ComposeSpec, EffectiveComposeConfig};

#[derive(Clone, Copy)]
pub(crate) struct LoadRequest<'a> {
    pub(crate) path: &'a Path,
    pub(crate) vars: &'a BTreeMap<String, String>,
    pub(crate) cache_dir_default: Option<&'a Path>,
    pub(crate) resource_profiles: &'a BTreeMap<String, ResourceProfile>,
}

impl<'a> LoadRequest<'a> {
    pub(crate) fn from_context(context: &'a ResolvedContext) -> Self {
        Self {
            path: &context.compose_file.value,
            vars: &context.interpolation_vars,
            cache_dir_default: Some(&context.cache_dir.value),
            resource_profiles: &context.resource_profiles,
        }
    }

    pub(crate) fn with_path(mut self, path: &'a Path) -> Self {
        self.path = path;
        self
    }

    pub(crate) fn with_vars(mut self, vars: &'a BTreeMap<String, String>) -> Self {
        self.vars = vars;
        self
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
        huggingface_cli_bin: context.huggingface_cli_bin.clone(),
        keep_failed_prep,
        force_rebuild,
        enroot_temp_dir: context.enroot_temp_dir.clone(),
        ..PrepareOptions::default()
    }
}

pub(crate) fn load_discovered_cluster_profile(
    context: &ResolvedContext,
) -> Result<Option<ClusterProfile>> {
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

fn load_spec_and_plan(request: LoadRequest<'_>) -> Result<(ComposeSpec, Plan)> {
    let spec = ComposeSpec::load_with_interpolation_vars(request.path, request.vars)?;
    let plan = build_plan_with_options(
        request.path,
        spec.clone(),
        PlanOptions {
            cache_dir_default: request.cache_dir_default.map(Path::to_path_buf),
            resource_profiles: request.resource_profiles.clone(),
            ..PlanOptions::default()
        },
    )?;
    Ok((spec, plan))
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

pub(crate) fn load_submission_inputs(request: LoadRequest<'_>) -> Result<LoadedSubmission> {
    let (spec, plan) = load_spec_and_plan(request)?;
    let effective_config = effective_config_from_spec_and_plan(spec, &plan)?;
    let runtime_plan = build_runtime_plan(&plan);
    Ok(LoadedSubmission {
        effective_config,
        runtime_plan,
    })
}

/// Rebuilds a runtime plan from the effective configuration persisted with a
/// submission record. The snapshot is already interpolated and has resource
/// profile/cache defaults resolved, so it must not be combined with today's
/// context values.
pub(crate) fn load_runtime_plan_from_effective_snapshot(
    original_path: &Path,
    snapshot_yaml: &str,
) -> Result<RuntimePlan> {
    let spec = ComposeSpec::load_effective_snapshot_from_str(original_path, snapshot_yaml)?;
    let project_dir = original_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let plan = build_plan_with_options(
        original_path,
        spec,
        PlanOptions {
            allow_missing_spec_path: true,
            project_dir_override: Some(project_dir),
            ..PlanOptions::default()
        },
    )?;
    Ok(build_runtime_plan(&plan))
}

pub(crate) fn run_static_preflight(
    plan: &RuntimePlan,
    profile: Option<&ClusterProfile>,
    inspect_submission_environment: bool,
    rules: &crate::rules::RuleSelection,
) -> crate::diagnostics::Report {
    crate::lint::run_static_report(plan, profile, inspect_submission_environment, rules)
}

pub(crate) fn run_preflight_with_static(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    inspect_submission_environment: bool,
    rules: &crate::rules::RuleSelection,
) -> crate::diagnostics::Report {
    let mut report = run_static_preflight(
        plan,
        options.cluster_profile.as_ref(),
        inspect_submission_environment,
        rules,
    );
    let host = crate::preflight::run(plan, options);
    report.items = host.items;
    report
}

pub(crate) fn run_preflight_checks(
    plan: &RuntimePlan,
    options: &crate::preflight::Options,
    rules: &crate::rules::RuleSelection,
) -> crate::diagnostics::Report {
    run_preflight_with_static(plan, options, options.require_submit_tools, rules)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn effective_snapshot(cache_dir: &Path, service_suffix: &str) -> String {
        format!(
            r#"name: historical
x-slurm:
  cache_dir: {:?}
services:
  app:
    image: docker://alpine:3.20
    command: ["true"]
{}
"#,
            cache_dir.display().to_string(),
            service_suffix
        )
    }

    #[test]
    fn effective_snapshot_preserves_literal_dollar_expressions() {
        let tmpdir = tempfile::tempdir().expect("tempdir");
        let original_path = tmpdir.path().join("compose.yaml");
        std::fs::write(&original_path, "services: {}\n").expect("placeholder compose");
        let snapshot = effective_snapshot(
            tmpdir.path(),
            "    environment:\n      HISTORICAL_LITERAL: $HOME",
        );

        let plan = load_runtime_plan_from_effective_snapshot(&original_path, &snapshot)
            .expect("an already-interpolated snapshot must not be interpolated again");

        assert_eq!(plan.name, "historical");
        assert_eq!(plan.ordered_services.len(), 1);
        assert!(
            plan.ordered_services[0]
                .environment
                .iter()
                .any(|(name, value)| name == "HISTORICAL_LITERAL" && value == "$HOME")
        );
    }

    #[test]
    fn effective_snapshot_does_not_require_original_compose_file() {
        let tmpdir = tempfile::tempdir().expect("tempdir");
        let missing_path = tmpdir.path().join("deleted-compose.yaml");
        let snapshot = effective_snapshot(tmpdir.path(), "");

        let plan = load_runtime_plan_from_effective_snapshot(&missing_path, &snapshot)
            .expect("persisted snapshot must survive removal of the original compose file");

        assert_eq!(plan.name, "historical");
        assert_eq!(plan.ordered_services[0].name, "app");
    }
}
