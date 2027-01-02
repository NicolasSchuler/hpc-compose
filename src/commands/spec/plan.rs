//! `hpc-compose render` and `hpc-compose plan` command orchestration and
//! planning hint generation.

use std::path::PathBuf;

use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::planner::ImageSource;
use hpc_compose::render::{RenderOptions, render_script_with_options};
use hpc_compose::runtime_plan::build_runtime_plan;
use hpc_compose::term;

use super::check_strict_env;
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output::spec::{PlanHint, PlanOutput};
use crate::output::{self, common as output_common};

/// Options for `hpc-compose render`.
pub(crate) struct RenderCommandOptions {
    pub(crate) output_path: Option<PathBuf>,
    pub(crate) annotate: bool,
    pub(crate) wrap: Vec<String>,
    pub(crate) format: Option<OutputFormat>,
}

/// Options for `hpc-compose plan`.
pub(crate) struct PlanCommandOptions {
    pub(crate) strict_env: bool,
    pub(crate) verbose: bool,
    pub(crate) tree: bool,
    pub(crate) show_script: bool,
    pub(crate) annotate: bool,
    pub(crate) explain: bool,
    pub(crate) wrap: Vec<String>,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) quiet: bool,
}

pub(crate) fn render(context: ResolvedContext, options: RenderCommandOptions) -> Result<()> {
    let RenderCommandOptions {
        output_path,
        annotate,
        wrap,
        format,
    } = options;
    let plan =
        load::load_plan(load::LoadRequest::from_context(&context).with_wrap_overrides(&wrap)?)?;
    let runtime_plan = build_runtime_plan(&plan);
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let script = render_script_with_options(
        &runtime_plan,
        &RenderOptions {
            apptainer_bin: context.binaries.apptainer.value.clone(),
            singularity_bin: context.binaries.singularity.value.clone(),
            huggingface_cli_bin: context.huggingface_cli_bin.clone(),
            cluster_profile,
            runtime_root: None,
            annotate,
        },
    )?;
    if let Some(path) = output_path.as_ref() {
        // The rendered script can carry resolved `secrets:` values literally in
        // its launch_env, so it must be owner-only like every real-submission
        // path (secrets.md promises mode 0600). Plain fs::write would leave it
        // group/world-readable on a shared cluster filesystem.
        crate::secure_io::write(path, &script, true)
            .with_context(|| format!("failed to write rendered script to {}", path.display()))?;
    }
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            if let Some(path) = output_path {
                println!("{}", path.display());
                let style = term::StyleContext::stderr();
                eprintln!(
                    "{}",
                    style.muted(
                        "note: rendered script contains #SBATCH directives, per-service launchers, and the generated runtime supervisor (inspect with 'hpc-compose explain --field <field>')"
                    )
                );
            } else {
                print!("{script}");
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::RenderOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    compose_file: plan.spec_path,
                    output_path,
                    script,
                })
                .context("failed to serialize render output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn plan(context: ResolvedContext, options: PlanCommandOptions) -> Result<()> {
    let PlanCommandOptions {
        strict_env,
        verbose,
        tree,
        show_script,
        annotate,
        explain,
        wrap,
        format,
        quiet,
    } = options;
    let (input, plan) = load::LoadRequest::from_context(&context)
        .with_wrap_overrides(&wrap)?
        .resolve()?;
    check_strict_env(&input, strict_env)?;
    let runtime_plan = build_runtime_plan(&plan);

    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let cluster_warnings = cluster_profile
        .as_ref()
        .map(|profile| {
            profile
                .validate_runtime_plan(&runtime_plan)
                .into_iter()
                .map(|warning| warning.message)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let script = if show_script {
        Some(render_script_with_options(
            &runtime_plan,
            &RenderOptions {
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                cluster_profile: cluster_profile.clone(),
                runtime_root: None,
                annotate,
            },
        )?)
    } else {
        None
    };
    let command_context = output::command_context_args(&context, &context.compose_file.value);

    // Every output path must redact resolved secret values, mirroring `inspect`.
    // Only the rendered script (`--show-script`, `script` field) is exempt: it is
    // the submission artifact and is documented to carry secrets literally (see the
    // comment in `render` about the 0600 script write).
    let inspection = output::PlanInspection::new(&runtime_plan, &context.secret_values());
    let workspace_name = context.workspace.as_ref().and_then(|ws| ws.name.as_deref());
    let explanations = build_plan_hints(
        &inspection,
        &cluster_warnings,
        &command_context,
        workspace_name,
    );

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            println!("{}", term::styled_success("spec is valid"));
            for warning in &cluster_warnings {
                hpc_compose::diagnostics::warn(warning);
            }
            if tree {
                output::print_plan_inspect_tree(&plan, &inspection)
                    .context("failed to write tree output")?;
            } else if verbose {
                output::print_plan_inspect_verbose_with_profile(
                    &plan,
                    &inspection,
                    cluster_profile.as_ref(),
                )
                .context("failed to write plan output")?;
            } else {
                output::print_plan_inspect(&inspection).context("failed to write plan output")?;
            }
            if let Some(script) = script.as_deref() {
                println!();
                println!("{}", term::styled_section_header("Rendered script:"));
                print!("{script}");
            }
            if explain {
                print_plan_hints(&explanations);
            } else if !quiet {
                output::print_next_steps(&plan_next_commands(&command_context));
            }
        }
        OutputFormat::Json => {
            let effective_files = context.effective_compose_files();
            let compose_files = if effective_files.len() > 1 {
                effective_files
            } else {
                Vec::new()
            };
            println!(
                "{}",
                crate::output::to_pretty_json(&PlanOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    valid: true,
                    compose_file: plan.spec_path,
                    compose_files,
                    runtime_plan: inspection.display,
                    cluster_warnings,
                    explanations,
                    script,
                })
                .context("failed to serialize plan output")?
            );
        }
    }
    Ok(())
}

pub(super) fn build_plan_hints(
    inspection: &output::PlanInspection,
    cluster_warnings: &[String],
    command_context: &str,
    workspace_name: Option<&str>,
) -> Vec<PlanHint> {
    let runtime_plan = &inspection.display;
    let mut hints = Vec::new();
    for warning in cluster_warnings {
        hints.push(PlanHint {
            level: "warn",
            message: format!("cluster profile warning: {warning}"),
        });
    }
    if let Some(info) = hpc_compose::lint::detect_missing_complete_on(runtime_plan) {
        let servers = info.servers_label();
        let clients = info.clients_label();
        let wait_clause = info.wait_clause();
        let message = match info.unambiguous_driver.as_deref() {
            Some(driver) => format!(
                "{servers} has an observable readiness probe and no slurm.complete_on; after {clients} finishes, the allocation will keep running {wait_clause}. Add `slurm.complete_on: {driver}` (or run `hpc-compose lint --fix{command_context}`)"
            ),
            None => format!(
                "{servers} has an observable readiness probe and no slurm.complete_on; after {clients} finishes, the allocation will keep running {wait_clause}. Add `slurm.complete_on` listing the driving client service(s) ({})",
                info.sink_services.join(", ")
            ),
        };
        hints.push(PlanHint {
            level: "warn",
            message,
        });
    }
    if cache_looks_home_local(&runtime_plan.cache_dir) {
        let (message, remediation) =
            load::cache_dir_home_advice(&runtime_plan.cache_dir, false, workspace_name);
        hints.push(PlanHint {
            level: "warn",
            message: format!("{message} ({remediation})"),
        });
    }
    if runtime_plan.slurm.resume_dir().is_some() {
        hints.push(PlanHint {
            level: "info",
            message: "resume is configured; hpc-compose will compare the effective config with the previous tracked submission".to_string(),
        });
    }
    if runtime_plan.slurm.artifacts.is_some() {
        hints.push(PlanHint {
            level: "info",
            message: format!("artifact collection is configured; use `hpc-compose artifacts{command_context}` after the run to export bundles"),
        });
    }
    for service in &runtime_plan.ordered_services {
        if inspection.reuse_for(service) == crate::cache::observation::ReuseExpectation::CacheMiss {
            hints.push(PlanHint {
                level: "info",
                message: format!(
                    "service '{}' has a missing or uncommitted runtime artifact that prepare will rebuild",
                    service.name
                ),
            });
        }
        if service
            .prepare
            .as_ref()
            .is_some_and(|prepare| prepare.force_rebuild)
        {
            hints.push(PlanHint {
                level: "info",
                message: format!(
                    "service '{}' rebuilds on prepare because prepare.mounts are present",
                    service.name
                ),
            });
        }
        if matches!(&service.source, ImageSource::Remote(image) if is_docker_hub_remote(image)) {
            hints.push(PlanHint {
                level: "info",
                message: format!(
                    "service '{}' pulls from Docker Hub; anonymous pulls may be rate-limited",
                    service.name
                ),
            });
        }
    }
    if crate::platform::is_macos() {
        hints.push(PlanHint {
            level: "next",
            message: format!(
                "inspect with `hpc-compose plan --show-script{command_context}`; run `hpc-compose up{command_context}` from a Linux Slurm login node (macOS is authoring-only)"
            ),
        });
    } else {
        hints.push(PlanHint {
            level: "next",
            message: format!("command: hpc-compose up{command_context}"),
        });
    }
    hints
}

pub(super) fn is_docker_hub_remote(remote: &str) -> bool {
    let host = crate::domain::registry_host_for_remote(remote);
    host.eq_ignore_ascii_case("docker.io")
        || host.eq_ignore_ascii_case("index.docker.io")
        || host.eq_ignore_ascii_case("registry-1.docker.io")
}

pub(super) fn cache_looks_home_local(path: &std::path::Path) -> bool {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .is_some_and(|home| path.starts_with(home))
}

/// The `Next:` block after a plain `plan`: preview the submission, then run it.
/// (`plan --explain` prints the fuller hint list instead.)
fn plan_next_commands(command_context: &str) -> Vec<String> {
    vec![
        format!("hpc-compose up --dry-run{command_context}"),
        format!("hpc-compose up{command_context} # submits one Slurm job and may consume quota"),
    ]
}

pub(super) fn print_plan_hints(hints: &[PlanHint]) {
    if hints.is_empty() {
        return;
    }
    println!();
    println!("{}", term::styled_section_header("Plan hints:"));
    for hint in hints {
        let label = match hint.level {
            "warn" => term::styled_warning("warn"),
            "next" => term::styled_success("next"),
            _ => term::styled_dim(hint.level),
        };
        println!("- {label}: {}", hint.message);
    }
}
