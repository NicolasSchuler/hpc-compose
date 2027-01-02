//! `hpc-compose inspect`, `hpc-compose config`, and `hpc-compose context`
//! authoring inspection commands.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{DependencyOutputFormat, OutputFormat};
use hpc_compose::context::{ResolvedContext, ResolvedValue, ValueSource};
use hpc_compose::job::repository::{jobs_dir_for, metadata_root_for};
use hpc_compose::runtime_plan::build_runtime_plan;

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output::spec::{ContextOutput, ContextRuntimePaths};
use crate::output::{self, common as output_common};

/// Options for `hpc-compose inspect`.
pub(crate) struct InspectOptions {
    pub(crate) verbose: bool,
    pub(crate) tree: bool,
    pub(crate) dependencies: bool,
    pub(crate) dependencies_format: DependencyOutputFormat,
    pub(crate) wrap: Vec<String>,
    pub(crate) format: Option<OutputFormat>,
}

/// Options for `hpc-compose config`.
pub(crate) struct ConfigCommandOptions {
    pub(crate) format: Option<OutputFormat>,
    pub(crate) variables: bool,
    pub(crate) show_values: bool,
}

/// Resolved interpolation variables together with their human-readable text
/// provenance labels and stable JSON wire provenance names.
pub(super) struct ScopedVarsResult {
    pub(super) variables: BTreeMap<String, String>,
    pub(super) text_sources: BTreeMap<String, String>,
    pub(super) json_sources: BTreeMap<String, String>,
}

/// Maps [`ValueSource`] to its canonical JSON wire string, matching the
/// `#[serde(rename_all = "snake_case")]` representation used by `context --format json`.
pub(super) fn value_source_wire_name(source: ValueSource) -> &'static str {
    match source {
        ValueSource::Cli => "cli",
        ValueSource::Profile => "profile",
        ValueSource::Defaults => "defaults",
        ValueSource::Compose => "compose",
        ValueSource::Builtin => "builtin",
        ValueSource::ProcessEnv => "process_env",
        ValueSource::Secret => "secret",
    }
}

pub(crate) fn inspect(context: ResolvedContext, options: InspectOptions) -> Result<()> {
    let InspectOptions {
        verbose,
        tree,
        dependencies,
        dependencies_format,
        wrap,
        format,
    } = options;
    let plan =
        load::load_plan(load::LoadRequest::from_context(&context).with_wrap_overrides(&wrap)?)?;
    if dependencies {
        let output_format = output_common::resolve_output_format(format);
        if output_format == OutputFormat::Json && dependencies_format == DependencyOutputFormat::Dot
        {
            bail!(
                "inspect --dependencies --format json cannot be combined with --dependencies-format dot"
            );
        }
        let graph = crate::output::build_dependency_graph(&plan);
        match output_format {
            OutputFormat::Json => {
                println!(
                    "{}",
                    crate::output::to_pretty_json(&graph)
                        .context("failed to serialize dependency graph output")?
                );
            }
            OutputFormat::Text => match dependencies_format {
                DependencyOutputFormat::Text => crate::output::print_dependency_graph_text(&graph)
                    .context("failed to write dependency graph output")?,
                DependencyOutputFormat::Dot => crate::output::print_dependency_graph_dot(&graph)
                    .context("failed to write dependency graph DOT output")?,
            },
        }
        return Ok(());
    }
    let runtime_plan = build_runtime_plan(&plan);
    let secret_values = context.secret_values();

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            let inspection = output::PlanInspection::new(&runtime_plan, &secret_values);
            if tree {
                output::print_plan_inspect_tree(&plan, &inspection)
                    .context("failed to write tree output")?;
            } else if verbose {
                let cluster_profile = load_discovered_cluster_profile(&context)?;
                output::print_plan_inspect_verbose_with_profile(
                    &plan,
                    &inspection,
                    cluster_profile.as_ref(),
                )
                .context("failed to write inspect output")?;
            } else {
                output::print_plan_inspect(&inspection)
                    .context("failed to write inspect output")?;
            }
        }
        OutputFormat::Json => {
            let runtime_plan =
                crate::redaction::redacted_json_value(&runtime_plan, &secret_values, false)
                    .context("failed to serialize inspect output")?;
            println!(
                "{}",
                crate::output::to_pretty_json(&runtime_plan)
                    .context("failed to serialize inspect output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn config(context: ResolvedContext, options: ConfigCommandOptions) -> Result<()> {
    let ConfigCommandOptions {
        format,
        variables,
        show_values,
    } = options;
    let output_format = output_common::resolve_output_format(format);
    let request = load::LoadRequest::from_context(&context);
    if variables {
        request.validate_paths()?;
        match request.clone().resolve() {
            Ok((input, _plan)) => {
                let (vars, sources) = scoped_interpolation_vars(
                    &context.interpolation_vars,
                    &context.interpolation_var_sources,
                    &input.referenced,
                    show_values,
                );
                match output_format {
                    OutputFormat::Text => output::print_interpolation_vars(&vars, &sources)
                        .context("failed to write variables output")?,
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            crate::output::to_pretty_json(&output::InterpolationVarsOutput {
                                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                                variables: vars,
                                sources: sources
                                    .iter()
                                    .map(|(k, v)| (
                                        k.clone(),
                                        value_source_wire_name(*v).to_string()
                                    ))
                                    .collect(),
                            })
                            .context("failed to serialize variables output")?
                        );
                    }
                }
                return Ok(());
            }
            Err(err) if is_missing_variable_error(&err) => {
                // List all referenced variables, marking required missing ones
                // as `<missing>` while distinguishing optional defaulted
                // variables (`${OPT:-default}`) instead of aborting on the
                // first unset variable.
                let referenced = request.referenced_variables();
                let required_missing = request.missing_required_variables();
                let scoped = scoped_interpolation_vars_with_missing(
                    &context.interpolation_vars,
                    &context.interpolation_var_sources,
                    &referenced,
                    &required_missing,
                    show_values,
                );
                match output_format {
                    OutputFormat::Text => output::print_interpolation_vars_with_labels(
                        &scoped.variables,
                        &scoped.text_sources,
                    )
                    .context("failed to write variables output")?,
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            crate::output::to_pretty_json(&output::InterpolationVarsOutput {
                                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                                variables: scoped.variables,
                                sources: scoped.json_sources,
                            })
                            .context("failed to serialize variables output")?
                        );
                    }
                }
                return Ok(());
            }
            Err(err) => return Err(err),
        }
    }
    let (input, plan) = request.resolve()?;
    let mut config = load::effective_config_from_spec_and_plan(input.spec, &plan)?;
    // Redact sensitive service env values before any output. Secrets declared
    // via the top-level `secrets:` block (ValueSource::Secret) and any value
    // matching a resolved secret are hidden unless --show-values is passed.
    let secret_values = context.secret_values();
    for service in config.services.values_mut() {
        service.environment =
            crate::redaction::redact_env_map(&service.environment, &secret_values, show_values);
    }
    let rendered = format_config_output(&config, &secret_values, show_values, output_format)?;
    print!("{rendered}");
    Ok(())
}

pub(super) fn format_config_output(
    config: &hpc_compose::spec::EffectiveComposeConfig,
    secret_values: &BTreeSet<String>,
    show_values: bool,
    output_format: OutputFormat,
) -> Result<String> {
    match output_format {
        OutputFormat::Text => {
            let redacted_config =
                crate::redaction::redacted_yaml_value(config, secret_values, show_values)
                    .context("failed to serialize config output")?;
            serde_norway::to_string(&redacted_config).context("failed to serialize config output")
        }
        OutputFormat::Json => {
            let redacted_config =
                crate::redaction::redacted_json_value(config, secret_values, show_values)
                    .context("failed to serialize config output")?;
            let json = crate::output::to_pretty_json(&redacted_config)
                .context("failed to serialize config output")?;
            Ok(format!("{json}\n"))
        }
    }
}

pub(super) fn is_missing_variable_error(err: &anyhow::Error) -> bool {
    err.chain().any(|cause| {
        cause
            .downcast_ref::<hpc_compose::spec_error::SpecError>()
            .is_some_and(|spec_err| {
                matches!(
                    spec_err,
                    hpc_compose::spec_error::SpecError::MissingVariable { .. }
                        | hpc_compose::spec_error::SpecError::RequiredVariableUnset { .. }
                )
            })
    })
}

fn redact_scoped_value(
    key: &str,
    value: &str,
    source: ValueSource,
    secret_values: &BTreeSet<String>,
    show_values: bool,
) -> String {
    let origin = if source == ValueSource::Secret {
        crate::redaction::ValueOrigin::DeclaredSecret
    } else {
        crate::redaction::ValueOrigin::Standard
    };
    crate::redaction::redact_value(key, value, origin, secret_values, show_values)
}

pub(super) fn scoped_interpolation_vars_with_missing(
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
    referenced: &BTreeSet<String>,
    required_missing: &BTreeSet<String>,
    show_values: bool,
) -> ScopedVarsResult {
    let secret_values = crate::context::secret_value_set(vars, sources);
    let mut scoped_vars = BTreeMap::new();
    let mut text_sources = BTreeMap::new();
    let mut json_sources = BTreeMap::new();
    for key in referenced {
        if required_missing.contains(key) {
            scoped_vars.insert(key.clone(), "<missing>".to_string());
            text_sources.insert(key.clone(), "missing".to_string());
            json_sources.insert(key.clone(), "missing".to_string());
            continue;
        }
        match vars.get(key) {
            Some(value) => {
                let source = sources.get(key).copied().unwrap_or(ValueSource::Builtin);
                let redacted = redact_scoped_value(key, value, source, &secret_values, show_values);
                scoped_vars.insert(key.clone(), redacted);
                text_sources.insert(key.clone(), output::value_source_label(source).to_string());
                json_sources.insert(key.clone(), value_source_wire_name(source).to_string());
            }
            None => {
                scoped_vars.insert(key.clone(), "<default>".to_string());
                text_sources.insert(key.clone(), "default".to_string());
                json_sources.insert(key.clone(), "default".to_string());
            }
        }
    }
    ScopedVarsResult {
        variables: scoped_vars,
        text_sources,
        json_sources,
    }
}

/// Resolves the enroot prepare temp dir for display, tracking which layer won.
pub(super) fn resolve_enroot_temp_display(
    spec_value: Option<&str>,
    settings_value: Option<&str>,
    cache_dir: &std::path::Path,
) -> ResolvedValue<PathBuf> {
    let env_value = std::env::var(hpc_compose::prepare::ENROOT_TEMP_DIR_ENV).ok();
    let env_ref = env_value.as_deref().filter(|raw| !raw.trim().is_empty());
    let spec_ref = spec_value.filter(|raw| !raw.trim().is_empty());
    let settings_ref = settings_value.filter(|raw| !raw.trim().is_empty());
    let value =
        hpc_compose::prepare::resolve_enroot_temp_dir(env_ref, spec_ref, settings_ref, cache_dir);
    let source = if env_ref.is_some() {
        ValueSource::ProcessEnv
    } else if spec_ref.is_some() {
        ValueSource::Compose
    } else if settings_ref.is_some() {
        ValueSource::Defaults
    } else {
        ValueSource::Builtin
    };
    ResolvedValue { value, source }
}

pub(crate) fn context(
    context: ResolvedContext,
    format: Option<OutputFormat>,
    show_values: bool,
) -> Result<()> {
    let compose_dir = context
        .compose_file
        .value
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .to_path_buf();
    let current_submit_dir = context.cwd.clone();
    let request = load::LoadRequest::from_context(&context);
    let loaded = request.clone().resolve();
    let referenced = match &loaded {
        Ok((input, _)) => input.referenced.clone(),
        Err(_) => request.referenced_variables(),
    };
    let (
        cache_dir,
        spec_enroot_temp,
        plan_cache_dir,
        runtime_root,
        resume_dir,
        artifact_export_dir,
        compose_load_error,
    ) = match loaded {
        Ok((_, plan)) => (
            Some(ResolvedValue {
                value: plan.cache_dir.clone(),
                source: if plan.slurm.cache_dir.is_some() {
                    ValueSource::Compose
                } else {
                    context.cache_dir.source
                },
            }),
            plan.slurm.enroot_temp_dir.clone(),
            plan.cache_dir.clone(),
            plan.slurm.runtime_root.clone(),
            plan.slurm.resume_dir().map(|value| ResolvedValue {
                value: PathBuf::from(value),
                source: ValueSource::Compose,
            }),
            plan.slurm
                .artifacts
                .as_ref()
                .and_then(|artifacts| artifacts.export_dir.clone())
                .map(|value| ResolvedValue {
                    value,
                    source: ValueSource::Compose,
                }),
            None,
        ),
        Err(err) => (
            None,
            None,
            context.cache_dir.value.clone(),
            None,
            None,
            None,
            Some(format!("{err:#}")),
        ),
    };
    let enroot_temp_dir = resolve_enroot_temp_display(
        spec_enroot_temp.as_deref(),
        context.enroot_temp_dir.as_deref(),
        &plan_cache_dir,
    );
    let runtime_paths = ContextRuntimePaths {
        compose_dir: compose_dir.clone(),
        current_submit_dir: current_submit_dir.clone(),
        default_script_path: crate::path_util::default_script_path(&context.compose_file.value),
        runtime_job_root_pattern: crate::tracked_paths::resolve_runtime_root(
            &current_submit_dir,
            runtime_root.as_deref(),
        )
        .join("{job_id}")
        .display()
        .to_string(),
        cache_dir,
        enroot_temp_dir,
        resume_dir,
        artifact_export_dir,
        metadata_root: ResolvedValue {
            value: metadata_root_for(&context.compose_file.value),
            source: ValueSource::Builtin,
        },
        jobs_dir: ResolvedValue {
            value: jobs_dir_for(&context.compose_file.value),
            source: ValueSource::Builtin,
        },
    };
    let effective_files = context.effective_compose_files();
    let (interpolation_vars, interpolation_var_sources) = scoped_interpolation_vars(
        &context.interpolation_vars,
        &context.interpolation_var_sources,
        &referenced,
        show_values,
    );
    let output = ContextOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        cwd: context.cwd,
        settings_path: context.settings_path,
        settings_base_dir: context.settings_base_dir,
        selected_profile: context.selected_profile,
        login_host: context.login_host,
        remote_dir: context.remote_dir,
        ssh_opts: context.ssh_opts,
        cluster_profile: context.cluster_profile,
        compose_file: context.compose_file,
        compose_files: if effective_files.len() > 1 {
            effective_files
        } else {
            Vec::new()
        },
        binaries: context.binaries,
        interpolation_vars,
        interpolation_var_sources,
        compose_load_error,
        runtime_paths,
    };

    match output_common::resolve_output_format(format) {
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output)
                    .context("failed to serialize context output")?
            );
        }
        OutputFormat::Text => {
            output::print_context_output(&output).context("failed to write context output")?;
        }
    }
    Ok(())
}

fn scoped_interpolation_vars(
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
    referenced: &BTreeSet<String>,
    show_values: bool,
) -> (BTreeMap<String, String>, BTreeMap<String, ValueSource>) {
    let secret_values = crate::context::secret_value_set(vars, sources);
    let mut scoped_vars = BTreeMap::new();
    let mut scoped_sources = BTreeMap::new();
    for key in referenced {
        let Some(value) = vars.get(key) else {
            continue;
        };
        let source = sources.get(key).copied().unwrap_or(ValueSource::Builtin);
        let redacted = redact_scoped_value(key, value, source, &secret_values, show_values);
        scoped_vars.insert(key.clone(), redacted);
        scoped_sources.insert(key.clone(), source);
    }
    (scoped_vars, scoped_sources)
}
