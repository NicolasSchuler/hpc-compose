//! Static spec authoring, validation, linting, planning, rendering,
//! provenance explanation, preparation, and preflight commands.

use anyhow::{Context, Result};
use hpc_compose::cli::{OutputFormat, SchemaKind};
use hpc_compose::context::ResolvedContext;
use hpc_compose::term;

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output::{self, common as output_common};

mod explain;
mod inspect_config;
mod lint;
mod migrate;
mod plan;
mod prepare_preflight;
#[cfg(test)]
mod tests;

pub(crate) use self::explain::explain;
pub(crate) use self::inspect_config::{
    ConfigCommandOptions, InspectOptions, config, context, inspect,
};
pub(crate) use self::lint::{LintOptions, lint};
pub(crate) use self::plan::{PlanCommandOptions, RenderCommandOptions, plan, render};
pub(crate) use self::prepare_preflight::{
    PreflightCommandOptions, PrepareCommandOptions, preflight, prepare,
};

/// Options for `hpc-compose validate`.
pub(crate) struct ValidateCommandOptions {
    pub(crate) strict_env: bool,
    pub(crate) quiet: bool,
    pub(crate) format: Option<OutputFormat>,
}

pub(crate) fn schema(
    kind: Option<SchemaKind>,
    output: Option<String>,
    modeline: bool,
) -> Result<()> {
    if modeline {
        let line = format!("{}\n", hpc_compose::schema::schema_modeline());
        super::write_stdout_ignoring_broken_pipe(
            line.as_bytes(),
            "failed to write schema modeline to stdout",
        )?;
        return Ok(());
    }
    if let Some(command) = output {
        let json = crate::output::contract::output_schema_json(&command).ok_or_else(|| {
            hpc_compose::exit::UsageError::new(format!(
                "unknown output schema '{command}'; known commands: {}",
                crate::output::contract::output_schema_commands().join(", ")
            ))
        })?;
        super::write_stdout_ignoring_broken_pipe(
            json.as_bytes(),
            "failed to write output schema to stdout",
        )?;
        if !json.ends_with('\n') {
            super::write_stdout_ignoring_broken_pipe(
                b"\n",
                "failed to write output schema newline to stdout",
            )?;
        }
        return Ok(());
    }
    let json = match kind {
        Some(SchemaKind::Settings) => hpc_compose::schema::settings_schema_json(),
        _ => hpc_compose::schema::schema_json(),
    };
    super::write_stdout_ignoring_broken_pipe(json.as_bytes(), "failed to write schema to stdout")?;
    if !json.ends_with('\n') {
        super::write_stdout_ignoring_broken_pipe(
            b"\n",
            "failed to write schema newline to stdout",
        )?;
    }
    Ok(())
}

pub(super) fn check_strict_env(input: &crate::spec::ResolvedSpec, strict_env: bool) -> Result<()> {
    if strict_env && !input.missing_defaults.is_empty() {
        return Err(hpc_compose::exit::UsageError::new(format!(
            "strict env validation failed; missing variables consumed default fallbacks: {}",
            input
                .missing_defaults
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(", ")
        ))
        .into());
    }
    Ok(())
}

pub(crate) fn validate(context: ResolvedContext, options: ValidateCommandOptions) -> Result<()> {
    let ValidateCommandOptions {
        strict_env,
        quiet,
        format,
    } = options;
    let (input, plan) = load::LoadRequest::from_context(&context).resolve()?;
    let cluster_warnings = load_discovered_cluster_profile(&context)?
        .map(|profile| {
            profile
                .validate_runtime_plan(&load::analysis_plan(&plan))
                .into_iter()
                .map(|warning| warning.message)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    check_strict_env(&input, strict_env)?;
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            println!("{}", term::styled_success("spec is valid"));
            for warning in &cluster_warnings {
                hpc_compose::diagnostics::warn(warning);
            }
            if !quiet {
                output::print_next_steps(&output::validate_next_commands(
                    None,
                    &output::command_context_args(&context, &context.compose_file.value),
                ));
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::build_validate_output(
                    &plan,
                    cluster_warnings
                ))
                .context("failed to serialize validate output")?
            );
        }
    }
    Ok(())
}
