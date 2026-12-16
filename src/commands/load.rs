//! Input-loading adapters shared across commands.
//!
//! These helpers discover cluster metadata from a resolved compose-file
//! location or turn a compose file on disk into a [`Plan`], [`RuntimePlan`], or
//! [`EffectiveComposeConfig`] via the planner/prepare pipeline. They are
//! orchestration concerns (not presentation), so they live in the commands
//! layer rather than the output module.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use hpc_compose::cluster::ClusterProfile;
use hpc_compose::context::{ResolvedContext, ResourceProfile};
use hpc_compose::planner::{Plan, PlanOptions, build_plan_with_options};
use hpc_compose::prepare::PrepareOptions;
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::{
    CommandSpec, ComposeInput, ComposeSpec, EffectiveComposeConfig, OverlayProvenance, ResolvedSpec,
};

/// Parsed CLI `--wrap <[SERVICE=]ARGV>` override.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WrapOverride {
    /// Target service name, or `None` when applied to all services.
    pub(crate) service: Option<String>,
    /// Tokenized wrapper argv.
    pub(crate) argv: Vec<String>,
}

/// Parses one CLI `--wrap <[SERVICE=]ARGV>` flag value.
///
/// Treats the prefix before `=` as a service name only when `=` appears before
/// any whitespace and the prefix is non-empty, does not start with `-`, and
/// contains no `/`, `'`, or `"`. This ensures global wrappers with flag
/// values such as `--wrap "nsys profile --trace=cuda,nvtx"` are never mistaken
/// for service-scoped overrides.
pub(crate) fn parse_wrap_override(raw: &str) -> Result<WrapOverride> {
    if raw.contains('\n') || raw.contains('\r') {
        bail!("--wrap must be a single-line wrapper command");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("--wrap must contain at least one wrapper token");
    }
    let (service, argv_raw) = split_service_wrap_target(trimmed);
    let argv = crate::shell_quote::split_wrap_words(argv_raw)
        .map_err(|err| anyhow::anyhow!("invalid --wrap value '{raw}': {err}"))?;
    let Some(program) = argv.first() else {
        bail!("--wrap must contain at least one wrapper token");
    };
    if program.trim().is_empty() {
        bail!("--wrap program name must not be empty");
    }
    if program.starts_with('-') {
        bail!(
            "--wrap starts with '{program}', which srun would parse as its own option; start --wrap with the wrapper executable (for example `nsys profile ...`)"
        );
    }
    Ok(WrapOverride {
        service: service.map(str::to_string),
        argv,
    })
}

/// Parses a slice of repeatable CLI `--wrap` flags.
pub(crate) fn parse_wrap_overrides(raw: &[String]) -> Result<Vec<WrapOverride>> {
    raw.iter().map(|entry| parse_wrap_override(entry)).collect()
}

fn split_service_wrap_target(raw: &str) -> (Option<&str>, &str) {
    let Some(eq_idx) = raw.find('=') else {
        return (None, raw);
    };
    let prefix = &raw[..eq_idx];
    if prefix.is_empty()
        || prefix.starts_with('-')
        || prefix
            .chars()
            .any(|ch| ch.is_whitespace() || matches!(ch, '/' | '\'' | '"'))
    {
        return (None, raw);
    }
    (Some(prefix), &raw[eq_idx + 1..])
}

/// Applies parsed CLI `--wrap` overrides onto `spec` in precedence order:
/// service-scoped CLI `--wrap <svc>=...` > global CLI `--wrap ...` > YAML `wrap:`.
pub(crate) fn apply_wrap_overrides(
    spec: &mut ComposeSpec,
    overrides: &[WrapOverride],
) -> Result<()> {
    if overrides.is_empty() {
        return Ok(());
    }
    let service_names: Vec<&str> = spec.services.keys().map(String::as_str).collect();
    let mut global_wrap: Option<&[String]> = None;
    let mut per_service: BTreeMap<&str, &[String]> = BTreeMap::new();
    for entry in overrides {
        match entry.service.as_deref() {
            Some(name) => {
                if !spec.services.contains_key(name) {
                    bail!(
                        "{}",
                        crate::suggest::unknown_name("--wrap service", name, &service_names)
                    );
                }
                per_service.insert(name, &entry.argv);
            }
            None => {
                global_wrap = Some(&entry.argv);
            }
        }
    }
    for (name, service) in &mut spec.services {
        if let Some(argv) = per_service.get(name.as_str()).copied().or(global_wrap) {
            service.wrap = Some(CommandSpec::Vec(argv.to_vec()));
            service
                .resolved_wrap_argv(name)
                .with_context(|| format!("invalid --wrap override for service '{name}'"))?;
        }
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) struct LoadRequest<'a> {
    input: ComposeInput,
    vars: &'a BTreeMap<String, String>,
    cache_dir_default: Option<&'a Path>,
    resource_profiles: &'a BTreeMap<String, ResourceProfile>,
    wrap_overrides: Vec<WrapOverride>,
}

impl<'a> LoadRequest<'a> {
    pub(crate) fn from_context(context: &'a ResolvedContext) -> Self {
        let paths = context.effective_compose_files();
        let input = context
            .compose_input
            .as_ref()
            .filter(|input| input.paths() == paths)
            .cloned()
            .unwrap_or_else(|| ComposeInput::capture(&paths));
        Self::with_input(context, input)
    }

    fn with_input(context: &'a ResolvedContext, input: ComposeInput) -> Self {
        Self {
            input,
            vars: &context.interpolation_vars,
            cache_dir_default: Some(&context.cache_dir.value),
            resource_profiles: &context.resource_profiles,
            wrap_overrides: Vec::new(),
        }
    }

    pub(crate) fn with_wrap_overrides(mut self, raw: &[String]) -> Result<Self> {
        self.wrap_overrides = parse_wrap_overrides(raw)?;
        Ok(self)
    }

    pub(crate) fn reload(context: &'a ResolvedContext) -> Self {
        Self::with_input(
            context,
            ComposeInput::capture(&context.effective_compose_files()),
        )
    }

    pub(crate) fn verify_unchanged(&self) -> Result<()> {
        self.input.verify_unchanged()
    }

    pub(crate) fn resolve_spec(&self) -> Result<ResolvedSpec> {
        self.input.resolve(self.vars)
    }

    pub(crate) fn referenced_variables(&self) -> std::collections::BTreeSet<String> {
        self.input.referenced_variables(self.vars)
    }

    /// Build the plan only after interpolating and applying any overrides.
    /// The planner applies resource defaults and checks the final geometry.
    fn resolve_with_overrides(
        self,
        apply: impl FnOnce(&mut crate::spec::SlurmConfig),
    ) -> Result<(ResolvedSpec, Plan)> {
        let mut resolved = self.resolve_spec()?;
        apply_wrap_overrides(&mut resolved.spec, &self.wrap_overrides)?;
        let mut executable = resolved.spec.clone();
        apply(&mut executable.slurm);
        let plan = build_plan_with_options(
            &self.input.paths()[0],
            executable,
            PlanOptions {
                cache_dir_default: self.cache_dir_default.map(Path::to_path_buf),
                resource_profiles: self.resource_profiles.clone(),
                ..PlanOptions::default()
            },
        )?;
        Ok((resolved, plan))
    }

    pub(crate) fn resolve(self) -> Result<(ResolvedSpec, Plan)> {
        self.resolve_with_overrides(|_| {})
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
        cosign_bin: context.binaries.cosign.value.clone(),
        container_verify_key: context.trust.container_verify_key.clone(),
        default_verify_policy: context.trust.containers,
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

/// Static checks inspect service definitions and allocation metadata only.
/// Do not open local images or recursively fingerprint preparation mounts.
/// Keep this projection out of rendering, cache inspection and execution.
pub(crate) fn analysis_plan(plan: &Plan) -> RuntimePlan {
    crate::runtime_plan::build_runtime_plan_with_fingerprinter(plan, |_| String::new())
}

pub(crate) fn load_plan_with_provenance(
    request: LoadRequest<'_>,
) -> Result<(Plan, OverlayProvenance)> {
    let (resolved, plan) = request.resolve()?;
    Ok((plan, resolved.provenance))
}

pub(crate) fn effective_config_from_spec_and_plan(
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
    let (_, plan) = request.resolve()?;
    Ok(plan)
}

pub(crate) fn load_runtime_plan(request: LoadRequest<'_>) -> Result<RuntimePlan> {
    let plan = load_plan(request)?;
    Ok(build_runtime_plan(&plan))
}

pub(crate) fn load_effective_config(request: LoadRequest<'_>) -> Result<EffectiveComposeConfig> {
    let (resolved, plan) = request.resolve()?;
    effective_config_from_spec_and_plan(resolved.spec, &plan)
}

pub(crate) fn load_effective_config_with_spec_cache_dir(
    request: LoadRequest<'_>,
) -> Result<(EffectiveComposeConfig, Option<String>)> {
    let (resolved, plan) = request.resolve()?;
    let explicit_cache_dir = resolved.spec.slurm.cache_dir.clone();
    let effective = effective_config_from_spec_and_plan(resolved.spec, &plan)?;
    Ok((effective, explicit_cache_dir))
}

pub(crate) fn load_submission_inputs(request: LoadRequest<'_>) -> Result<LoadedSubmission> {
    load_submission_with_overrides(request, |_| {})
}

/// Apply invocation-specific settings once, before deriving either the
/// persisted effective configuration or the executable runtime plan.
pub(crate) fn load_submission_with_overrides(
    request: LoadRequest<'_>,
    apply: impl FnOnce(&mut crate::spec::SlurmConfig),
) -> Result<LoadedSubmission> {
    let (resolved, plan) = request.resolve_with_overrides(apply)?;
    let effective_config = effective_config_from_spec_and_plan(resolved.spec, &plan)?;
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

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;
    use crate::context::{ResolveRequest, resolve_with_compose_files};

    #[test]
    fn static_checks_do_not_depend_on_the_contents_of_local_images_or_build_mounts() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let compose = root.join("compose.yaml");
        let image = root.join("base.sqsh");
        let mount = root.join("input");
        fs::write(
            &compose,
            r#"
services:
  app:
    image: ./base.sqsh
    command: echo hello
    prepare:
      commands: [echo]
      mounts: ["./input:/input:ro"]
"#,
        )
        .unwrap();
        fs::write(&image, "first image").unwrap();
        fs::write(&mount, "first input").unwrap();
        let plan = load_plan_from_path(&compose).unwrap();
        let diagnostic = analysis_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        let first = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        fs::write(&image, "different image").unwrap();
        let second = build_runtime_plan(&plan).ordered_services[0]
            .runtime_image
            .clone();
        assert_ne!(first, second);
        assert_eq!(
            diagnostic,
            analysis_plan(&plan).ordered_services[0].runtime_image
        );
        fs::write(&mount, "different input").unwrap();
        assert_ne!(
            second,
            build_runtime_plan(&plan).ordered_services[0].runtime_image
        );
        assert_eq!(
            diagnostic,
            analysis_plan(&plan).ordered_services[0].runtime_image
        );
    }

    #[test]
    fn one_overlay_read_feeds_secrets_provenance_variables_and_the_execution_request() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let base = root.join("compose.yaml");
        let overlay = root.join("overlay.yaml");
        let template = root.join("template.yaml");
        let primary = "extends: template.yaml\nservices:\n  app:\n    image: alpine:3.20\n";
        fs::write(&base, primary).unwrap();
        fs::write(&template, "services:\n  app:\n    command: echo hello\n").unwrap();
        fs::write(root.join("secret"), "a-private-input").unwrap();
        fs::write(
            &overlay,
            r#"
secrets:
  MESSAGE: {file: secret}
services:
  app:
    environment:
      VALUE: ${MESSAGE}
      DEFAULT: ${HPC_TEST_UNUSED_CAPTURE:-fallback}
"#,
        )
        .unwrap();
        let context = resolve_with_compose_files(
            &ResolveRequest {
                cwd: root.to_owned(),
                ..Default::default()
            },
            &[base.clone(), overlay.clone()],
        )
        .unwrap();
        for path in [&base, &template, &overlay] {
            fs::write(path, "services: [").unwrap();
        }
        let request = LoadRequest::from_context(&context);
        assert!(request.verify_unchanged().is_err());
        let (resolved, plan) = request.clone().resolve().unwrap();
        assert_eq!(resolved.primary_text.as_ref(), primary);
        assert!(resolved.referenced.contains("MESSAGE"));
        assert!(
            resolved
                .missing_defaults
                .contains("HPC_TEST_UNUSED_CAPTURE")
        );
        assert_eq!(
            resolved
                .provenance
                .source_file_for("services.app.environment.VALUE"),
            Some(overlay.as_path())
        );
        assert!(context.secret_values().contains("a-private-input"));
        assert!(
            plan.ordered_services[0]
                .environment
                .contains(&("VALUE".into(), "a-private-input".into()))
        );
        let submission = load_submission_with_overrides(request.clone(), |slurm| {
            slurm.time = Some("00:02:00".into())
        })
        .unwrap();
        assert_eq!(
            submission.effective_config.slurm.time,
            submission.runtime_plan.slurm.time
        );
        assert!(load_effective_config(request).unwrap().slurm.time.is_none());
        assert!(LoadRequest::reload(&context).resolve().is_err());
    }

    #[test]
    fn malformed_overlay_preserves_original_diagnostics_until_a_fresh_load() {
        let temp = tempfile::tempdir().unwrap();
        let compose = temp.path().join("compose.yaml");
        fs::write(&compose, "services: [").unwrap();
        let context = resolve_with_compose_files(
            &ResolveRequest {
                cwd: temp.path().to_owned(),
                ..Default::default()
            },
            std::slice::from_ref(&compose),
        )
        .unwrap();
        fs::write(&compose, "services:\n  app:\n    image: alpine:3.20\n").unwrap();
        let error = load_plan(LoadRequest::from_context(&context)).expect_err("original YAML");
        assert!(format!("{error:#}").contains("failed to parse YAML"));
        assert_eq!(crate::exit::exit_code_for(&error), 2);
        let request = LoadRequest::reload(&context);
        assert!(load_plan(request.clone()).is_ok());
        let invalid =
            load_submission_with_overrides(request, |slurm| slurm.time = Some("1h".into()));
        let error = invalid.err().expect("invalid override");
        assert_eq!(crate::exit::exit_code_for(&error), 2);
        assert!(error.to_string().contains("Slurm time"));
    }
}
