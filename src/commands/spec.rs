use std::fs;
use std::io::{self, Write};
use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{DependencyOutputFormat, OutputFormat, SchemaKind};
use hpc_compose::context::{ResolvedContext, ResolvedValue, ValueSource};
use hpc_compose::job::{
    SchedulerOptions, StatsOptions, build_rightsize_report, jobs_dir_for, load_submission_record,
    metadata_root_for,
};
use hpc_compose::lint::{LintFinding, LintLevel};
use hpc_compose::lint_fix::{self, AppliedFix};
use hpc_compose::planner::ImageSource;
use hpc_compose::preflight::Options as PreflightOptions;
use hpc_compose::prepare::{PrepareOptions, prepare_runtime_plan_with_reporter};
use hpc_compose::render::{
    ProvenanceSpan, RenderOptions, render_script_annotated, render_script_with_options,
};
use hpc_compose::runtime_plan::{RuntimePlan, build_runtime_plan};
use hpc_compose::spec::{missing_defaulted_variables, referenced_variables};
use hpc_compose::term;

use crate::commands::load::{self, load_discovered_cluster_profile};
pub(crate) use crate::output::spec::{
    ContextOutput, ContextRuntimePaths, ExplainEntry, ExplainOutput, LintOutput, PlanHint,
    PlanOutput, ScanOutput, ScanScriptOutput,
};
use crate::output::{self, common as output_common, spec as output_spec};
use crate::progress::{PrepareProgress, ProgressReporter};
use crate::rules::RuleSelection;

pub(crate) fn schema(kind: Option<SchemaKind>, output: Option<String>) -> Result<()> {
    if let Some(command) = output {
        let json = crate::output::contract::output_schema_json(&command).ok_or_else(|| {
            hpc_compose::exit::UsageError::new(format!(
                "unknown output schema '{command}'; known commands: {}",
                crate::output::contract::output_schema_commands().join(", ")
            ))
        })?;
        let mut stdout = io::stdout();
        stdout
            .write_all(json.as_bytes())
            .context("failed to write output schema to stdout")?;
        if !json.ends_with('\n') {
            stdout
                .write_all(b"\n")
                .context("failed to write output schema newline to stdout")?;
        }
        return Ok(());
    }
    let json = match kind {
        Some(SchemaKind::Settings) => hpc_compose::schema::settings_schema_json(),
        _ => hpc_compose::schema::schema_json(),
    };
    let mut stdout = io::stdout();
    stdout
        .write_all(json.as_bytes())
        .context("failed to write schema to stdout")?;
    if !json.ends_with('\n') {
        stdout
            .write_all(b"\n")
            .context("failed to write schema newline to stdout")?;
    }
    Ok(())
}

pub(crate) fn validate(
    context: ResolvedContext,
    strict_env: bool,
    quiet: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let plan = load::load_plan_with_interpolation_vars_cache_default_and_resource_profiles(
        &context.compose_file.value,
        &context.interpolation_vars,
        Some(&context.cache_dir.value),
        &context.resource_profiles,
    )?;
    let runtime_plan = build_runtime_plan(&plan);
    let cluster_warnings = load_discovered_cluster_profile(&context)?
        .map(|profile| {
            profile
                .validate_runtime_plan(&runtime_plan)
                .into_iter()
                .map(|warning| warning.message)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if strict_env {
        let missing =
            missing_defaulted_variables(&context.compose_file.value, &context.interpolation_vars)?;
        if !missing.is_empty() {
            return Err(hpc_compose::exit::UsageError::new(format!(
                "strict env validation failed; missing variables consumed default fallbacks: {}",
                missing.into_iter().collect::<Vec<_>>().join(", ")
            ))
            .into());
        }
    }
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
                crate::output::to_pretty_json(&output_spec::build_validate_output(
                    &plan,
                    cluster_warnings
                ))
                .context("failed to serialize validate output")?
            );
        }
    }
    Ok(())
}

/// Command-line options of `hpc-compose lint`.
pub(crate) struct LintOptions {
    pub strict_env: bool,
    pub allow_warnings: bool,
    pub fix: bool,
    pub dry_run: bool,
    /// `--select`: replaces `[lint].select` when non-empty.
    pub select: Vec<String>,
    /// `--ignore`: adds to `[lint].ignore`.
    pub ignore: Vec<String>,
}

pub(crate) fn lint(
    context: ResolvedContext,
    options: LintOptions,
    format: Option<OutputFormat>,
    verbose: bool,
) -> Result<()> {
    let LintOptions {
        strict_env,
        allow_warnings,
        fix,
        dry_run,
        select,
        ignore,
    } = options;
    let selection = hpc_compose::rules::RuleSelection::new(&context.lint, &select, &ignore)
        .map_err(|error| hpc_compose::exit::UsageError::new(format!("{error:#}")))?;
    let (plan, runtime_plan) =
        load::load_plan_and_runtime_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        )?;
    if strict_env {
        let missing =
            missing_defaulted_variables(&context.compose_file.value, &context.interpolation_vars)?;
        if !missing.is_empty() {
            return Err(hpc_compose::exit::UsageError::new(format!(
                "strict env validation failed; missing variables consumed default fallbacks: {}",
                missing.into_iter().collect::<Vec<_>>().join(", ")
            ))
            .into());
        }
    }
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let original_text = fs::read_to_string(&context.compose_file.value).with_context(|| {
        format!(
            "failed to read {} for lint",
            context.compose_file.value.display()
        )
    })?;
    let analysis = hpc_compose::lint::analyze_plan(&plan, &runtime_plan, cluster_profile.as_ref());
    let mut limitations = analysis.limitations;
    let mut limitation_details = analysis.limitation_details;
    let mut findings = hpc_compose::lint::select_findings(analysis.findings, &selection);
    lint_fix::restrict_fixes_to_leaf_source(
        &context.compose_file.value,
        &original_text,
        &plan,
        &context.interpolation_vars,
        &mut findings,
    )?;
    let fixable_count = findings.iter().filter(|f| f.fix.is_some()).count();

    let mut displayed_findings = findings;
    let mut applied_fixes: Vec<AppliedFix> = Vec::new();
    let mut dry_run_diff: Option<String> = None;

    if fix && fixable_count > 0 {
        let fixable: Vec<_> = displayed_findings
            .iter()
            .filter_map(|finding| finding.fix.clone())
            .collect();
        let (new_text, applied) = lint_fix::apply_fixes(&original_text, &fixable)
            .context("lint --fix could not apply a fix safely")?;
        lint_fix::validate_rewrite(
            &context.compose_file.value,
            &new_text,
            &plan,
            &context.interpolation_vars,
        )?;
        applied_fixes = applied;
        if dry_run {
            dry_run_diff = Some(output_spec::unified_diff(&original_text, &new_text));
        } else {
            crate::secure_io::write_atomic_preserving_mode(
                &context.compose_file.value,
                new_text.as_bytes(),
                false,
            )
            .with_context(|| {
                format!(
                    "failed to write fixes to {}",
                    context.compose_file.value.display()
                )
            })?;
            // Safety gate: reload the spec to confirm the rewrite is still
            // valid and to refresh findings. Roll back on any failure.
            let reload = load::load_plan_and_runtime_with_interpolation_vars_cache_default_and_resource_profiles(
                &context.compose_file.value,
                &context.interpolation_vars,
                Some(&context.cache_dir.value),
                &context.resource_profiles,
            )
            .and_then(|(plan2, runtime_plan2)| {
                let mut analysis_after = hpc_compose::lint::analyze_plan(
                    &plan2,
                    &runtime_plan2,
                    cluster_profile.as_ref(),
                );
                analysis_after.findings = hpc_compose::lint::select_findings(
                    std::mem::take(&mut analysis_after.findings),
                    &selection,
                );
                lint_fix::restrict_fixes_to_leaf_source(
                    &context.compose_file.value,
                    &new_text,
                    &plan2,
                    &context.interpolation_vars,
                    &mut analysis_after.findings,
                )?;
                Ok(analysis_after)
            });
            match reload {
                Ok(analysis_after) => {
                    displayed_findings = analysis_after.findings;
                    limitations = analysis_after.limitations;
                    limitation_details = analysis_after.limitation_details;
                }
                Err(err) => {
                    crate::secure_io::write_atomic_preserving_mode(
                        &context.compose_file.value,
                        original_text.as_bytes(),
                        false,
                    )
                    .with_context(|| {
                        format!(
                            "failed to restore original compose file after --fix validation failure at {}",
                            context.compose_file.value.display()
                        )
                    })?;
                    bail!(
                        "lint --fix failed post-write validation; restored the original file. Error: {err:#}"
                    );
                }
            }
        }
    }

    let warning_count = displayed_findings
        .iter()
        .filter(|finding| finding.level == LintLevel::Warning)
        .count();
    let error_count = displayed_findings
        .iter()
        .filter(|finding| finding.level == LintLevel::Error)
        .count();
    let passed = error_count == 0 && (allow_warnings || warning_count == 0);

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            print_lint_findings(&displayed_findings, passed);
            if !limitations.is_empty() {
                println!(
                    "Limitations: {} categories of undetermined comparisons, not counted as passed; use -v or --format json for details.",
                    limitations.len()
                );
                if verbose {
                    for limitation in &limitations {
                        println!("- {limitation}");
                    }
                    for detail in &limitation_details {
                        println!("- {}", detail.render());
                    }
                }
            }
            print_fix_summary(fix, dry_run, &applied_fixes, dry_run_diff.as_deref());
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&LintOutput {
                    schema_version: crate::output::spec::LINT_SCHEMA_VERSION,
                    passed,
                    compose_file: plan.spec_path,
                    warning_count,
                    error_count,
                    fixable_count,
                    findings: displayed_findings,
                    limitations,
                    limitation_details,
                    applied_fixes,
                })
                .context("failed to serialize lint output")?
            );
        }
    }

    if !passed {
        // Lint findings failed the gate: exit 4 so CI can distinguish advisory
        // findings from a spec error (2) or a generic failure (1).
        return Err(crate::exit::LintFindingsError::new(warning_count, error_count).into());
    }
    Ok(())
}

fn print_fix_summary(fix: bool, dry_run: bool, applied: &[AppliedFix], diff: Option<&str>) {
    if !fix {
        return;
    }
    if dry_run {
        if let Some(diff) = diff {
            println!();
            println!(
                "{}",
                term::styled_section_header("Proposed changes (--dry-run):")
            );
            print!("{diff}");
        } else {
            println!();
            println!(
                "{}",
                term::styled_success("lint --fix: no changes proposed")
            );
        }
        return;
    }
    if applied.is_empty() {
        return;
    }
    println!();
    println!(
        "{}",
        term::styled_success(&format!(
            "Applied {} fix(es) to the compose file:",
            applied.len()
        ))
    );
    for fix in applied {
        println!("- {} [{}]: {}", fix.service, fix.code, fix.description);
    }
    println!(
        "{}",
        term::styled_dim("re-run `hpc-compose lint -f <file>` to confirm remaining findings")
    );
}

/// `scan` options beyond the scripts, kind and format.
pub(crate) struct ScanOptions {
    pub allow_warnings: bool,
    /// `--select`: rules to report (all when empty).
    pub select: Vec<String>,
    /// `--ignore`: rules not to report.
    pub ignore: Vec<String>,
}

/// Checks plain batch or driver scripts with the shell-text analyzer.
pub(crate) fn scan(
    scripts: &[PathBuf],
    kind: hpc_compose::cli::ScanKindArg,
    options: ScanOptions,
    format: Option<OutputFormat>,
) -> Result<()> {
    use hpc_compose::cli::ScanKindArg;
    use hpc_compose::shell_scan::{Allocation, Outcome, ScriptKind, has_directives};

    let selection = RuleSelection::new(
        &crate::context::LintSettings::default(),
        &options.select,
        &options.ignore,
    )?;
    let enabled = |code: &str| {
        selection.is_enabled(
            &crate::rules::FindingKey {
                code,
                legacy_code: None,
            },
            None,
        )
    };
    let mut reports = Vec::new();
    for path in scripts {
        let text = fs::read_to_string(path)
            .with_context(|| format!("failed to read script {}", path.display()))?;
        let kind = match kind {
            ScanKindArg::Batch => ScriptKind::Batch,
            ScanKindArg::Driver => ScriptKind::Driver,
            ScanKindArg::Auto if has_directives(&text) => ScriptKind::Batch,
            ScanKindArg::Auto => ScriptKind::Driver,
        };
        let (findings, results) =
            hpc_compose::shell_scan::scan_with_outcomes(&text, kind, &Allocation::default());
        let findings = findings
            .into_iter()
            .filter(|finding| enabled(&finding.code))
            .map(|finding| {
                LintFinding::warning(
                    &finding.code,
                    finding.message,
                    None,
                    Some(format!("line {}", finding.line)),
                    finding.recommendation,
                )
            })
            .collect::<Vec<_>>();
        reports.push(ScanScriptOutput {
            path: path.clone(),
            kind,
            rules: results
                .into_iter()
                .filter(|result| enabled(&result.code))
                .collect(),
            findings: hpc_compose::lint::apply_rule_codes(findings),
        });
    }
    let finding_count = reports
        .iter()
        .map(|report| report.findings.len())
        .sum::<usize>();
    let passed = finding_count == 0 || options.allow_warnings;
    match output::resolve_output_format(format) {
        OutputFormat::Text => {
            for report in &reports {
                println!(
                    "{}",
                    term::styled_section_header(&format!("{}:", report.path.display()))
                );
                if report.findings.is_empty() {
                    println!("{}", term::styled_success("no findings"));
                } else {
                    print_lint_findings(&report.findings, false);
                }
                let undetermined = report
                    .rules
                    .iter()
                    .filter(|result| result.outcome == Outcome::Undetermined)
                    .map(|result| result.code.as_str())
                    .collect::<Vec<_>>();
                if !undetermined.is_empty() {
                    println!(
                        "{}",
                        term::styled_dim(&format!(
                            "undetermined (the script runs code that is not read; --format json lists why): {}",
                            undetermined.join(", ")
                        ))
                    );
                }
            }
        }
        OutputFormat::Json => println!(
            "{}",
            crate::output::to_pretty_json(&ScanOutput {
                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                passed,
                finding_count,
                scripts: reports,
            })
            .context("failed to serialize scan output")?
        ),
    }
    if !passed {
        return Err(crate::exit::LintFindingsError::new(finding_count, 0).into());
    }
    Ok(())
}

fn print_lint_findings(findings: &[LintFinding], passed: bool) {
    if findings.is_empty() {
        println!("{}", term::styled_success("spec passed lint"));
        return;
    }
    for finding in findings {
        let level = match finding.level {
            LintLevel::Warning => term::styled_warning("WARN"),
            LintLevel::Error => term::styled_error("ERROR"),
        };
        let code = finding.display_code();
        if let Some(service) = finding.service.as_deref() {
            println!("{level} {code} service={service}: {}", finding.message);
        } else {
            println!("{level} {code}: {}", finding.message);
        }
        if let Some(rule) = &finding.catalog {
            println!(
                "  rule: {} ({} {}; {})",
                rule.name,
                rule.mechanism,
                rule.mechanism_name,
                rule.consequences.join(", ")
            );
        }
        if let Some(field) = finding.field.as_deref() {
            println!("  field: {field}");
        }
        if let Some(recommendation) = finding.recommendation.as_deref() {
            println!("  recommendation: {recommendation}");
        }
        if let Some(rule) = &finding.catalog {
            println!("  practice: {}", rule.practice);
            if let Some(benign) = &rule.benign {
                println!("  benign when: {benign}");
            }
        }
    }
    if passed {
        println!(
            "{}",
            term::styled_success("lint passed with allowed warnings")
        );
    }
}

pub(crate) fn render(
    context: ResolvedContext,
    output_path: Option<PathBuf>,
    annotate: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let plan = load::load_plan_with_interpolation_vars_cache_default_and_resource_profiles(
        &context.compose_file.value,
        &context.interpolation_vars,
        Some(&context.cache_dir.value),
        &context.resource_profiles,
    )?;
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
            } else {
                print!("{script}");
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output_spec::RenderOutput {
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

#[allow(clippy::too_many_arguments)]
pub(crate) fn plan(
    context: ResolvedContext,
    strict_env: bool,
    verbose: bool,
    tree: bool,
    show_script: bool,
    annotate: bool,
    explain: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let (plan, runtime_plan) =
        load::load_plan_and_runtime_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        )?;
    if strict_env {
        let missing =
            missing_defaulted_variables(&context.compose_file.value, &context.interpolation_vars)?;
        if !missing.is_empty() {
            return Err(hpc_compose::exit::UsageError::new(format!(
                "strict env validation failed; missing variables consumed default fallbacks: {}",
                missing.into_iter().collect::<Vec<_>>().join(", ")
            ))
            .into());
        }
    }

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
    let explanations = build_plan_hints(
        &runtime_plan,
        &cluster_warnings,
        &output::command_context_args(&context, &context.compose_file.value),
    );

    // Every output path must redact resolved secret values, mirroring `inspect`.
    // Only the rendered script (`--show-script`, `script` field) is exempt: it is
    // the submission artifact and is documented to carry secrets literally (see the
    // comment near the top of this module about the 0600 script write).
    let secret_values = context.secret_values();
    let redacted_runtime_plan =
        crate::redaction::redacted_runtime_plan(&runtime_plan, &secret_values, false);

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            println!("{}", term::styled_success("spec is valid"));
            for warning in &cluster_warnings {
                hpc_compose::diagnostics::warn(warning);
            }
            if tree {
                output_spec::print_plan_inspect_tree(&plan, &redacted_runtime_plan)
                    .context("failed to write tree output")?;
            } else if verbose {
                output_spec::print_plan_inspect_verbose_with_profile(
                    &plan,
                    &redacted_runtime_plan,
                    cluster_profile.as_ref(),
                )
                .context("failed to write plan output")?;
            } else {
                output_spec::print_plan_inspect(&redacted_runtime_plan)
                    .context("failed to write plan output")?;
            }
            if let Some(script) = script.as_deref() {
                println!();
                println!("{}", term::styled_section_header("Rendered script:"));
                print!("{script}");
            }
            if explain {
                print_plan_hints(&explanations);
            }
        }
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&PlanOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    valid: true,
                    compose_file: plan.spec_path,
                    runtime_plan: redacted_runtime_plan,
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

fn build_plan_hints(
    runtime_plan: &RuntimePlan,
    cluster_warnings: &[String],
    command_context: &str,
) -> Vec<PlanHint> {
    let mut hints = Vec::new();
    for warning in cluster_warnings {
        hints.push(PlanHint {
            level: "warn",
            message: format!("cluster profile warning: {warning}"),
        });
    }
    if cache_looks_home_local(&runtime_plan.cache_dir) {
        hints.push(PlanHint {
            level: "warn",
            message: format!(
                "cache directory '{}' appears to be under HOME; use shared storage if compute nodes cannot see this path",
                runtime_plan.cache_dir.display()
            ),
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
        if matches!(service.source, ImageSource::Remote(_)) && !service.runtime_image.exists() {
            hints.push(PlanHint {
                level: "info",
                message: format!(
                    "service '{}' will import or prepare a missing runtime artifact during prepare",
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
        if matches!(&service.source, ImageSource::Remote(image) if image.contains("docker.io") || !image.contains('/'))
        {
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

fn cache_looks_home_local(path: &std::path::Path) -> bool {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .is_some_and(|home| path.starts_with(home))
}

fn print_plan_hints(hints: &[PlanHint]) {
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

pub(crate) fn explain(
    context: ResolvedContext,
    field: Option<String>,
    line: Option<usize>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let plan = load::load_plan_with_interpolation_vars_cache_default_and_resource_profiles(
        &context.compose_file.value,
        &context.interpolation_vars,
        Some(&context.cache_dir.value),
        &context.resource_profiles,
    )?;
    let runtime_plan = build_runtime_plan(&plan);
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    // Render exactly the preview script that `render` and `plan --show-script`
    // print (`runtime_root: None`, no annotation comments), so span line
    // numbers match those outputs one-to-one. A submitted .sbatch can differ:
    // submission paths bake absolute runtime paths into the script.
    let (script, spans) = render_script_annotated(
        &runtime_plan,
        &RenderOptions {
            apptainer_bin: context.binaries.apptainer.value.clone(),
            singularity_bin: context.binaries.singularity.value.clone(),
            huggingface_cli_bin: context.huggingface_cli_bin.clone(),
            cluster_profile,
            runtime_root: None,
            annotate: false,
        },
    )?;
    let script_lines: Vec<&str> = script.lines().collect();

    let (selected, echo_lines): (Vec<&ProvenanceSpan>, bool) = if let Some(field) = field.as_deref()
    {
        (select_spans_for_field(&spans, field)?, true)
    } else if let Some(line) = line {
        if line == 0 || line > script_lines.len() {
            bail!(
                "line {line} is out of range; the rendered preview script has {} lines",
                script_lines.len()
            );
        }
        let matches: Vec<_> = spans
            .iter()
            .filter(|span| span.start_line <= line && line <= span.end_line)
            .collect();
        if matches.is_empty() {
            bail!(
                "script line {line} is not mapped to a spec field; provenance covers SBATCH \
                 directives, feature-block sections, service launch functions, readiness gates, \
                 and dependency waits (run `explain` without --line for the full map)"
            );
        }
        (matches, true)
    } else {
        (spans.iter().collect(), false)
    };

    // `plan` leaves only the rendered script itself unredacted (it is the
    // submission artifact); `explain` output is a diagnostic surface, so every
    // echoed fragment is scrubbed like `runtime_plan` diagnostics are.
    let secret_values = context.secret_values();
    let entries: Vec<ExplainEntry> = selected
        .into_iter()
        .map(|span| ExplainEntry {
            source: span.source.clone(),
            section: span.section.clone(),
            start_line: span.start_line,
            end_line: span.end_line,
            lines: if echo_lines {
                script_lines[span.start_line - 1..span.end_line]
                    .iter()
                    .map(|text| {
                        crate::redaction::redact_freeform_string(text, &secret_values, false)
                    })
                    .collect()
            } else {
                Vec::new()
            },
        })
        .collect();

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => print_explain_entries(&entries, echo_lines),
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&ExplainOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    compose_file: plan.spec_path,
                    entries,
                })
                .context("failed to serialize explain output")?
            );
        }
    }
    Ok(())
}

/// Selects the spans matching a `--field` query: exact source matches win;
/// otherwise prefix matches are returned. Fails with the list of available
/// sources when nothing matches.
fn select_spans_for_field<'a>(
    spans: &'a [ProvenanceSpan],
    field: &str,
) -> Result<Vec<&'a ProvenanceSpan>> {
    let exact: Vec<_> = spans.iter().filter(|span| span.source == field).collect();
    if !exact.is_empty() {
        return Ok(exact);
    }
    let prefixed: Vec<_> = spans
        .iter()
        .filter(|span| span.source.starts_with(field))
        .collect();
    if !prefixed.is_empty() {
        return Ok(prefixed);
    }
    let mut sources: Vec<_> = spans.iter().map(|span| span.source.as_str()).collect();
    sources.sort_unstable();
    sources.dedup();
    bail!(
        "no rendered lines map to spec field '{field}'; available sources:\n  {}",
        sources.join("\n  ")
    );
}

fn print_explain_entries(entries: &[ExplainEntry], echo_lines: bool) {
    if echo_lines {
        for (index, entry) in entries.iter().enumerate() {
            if index > 0 {
                println!();
            }
            let section = entry
                .section
                .as_deref()
                .map(|section| format!(" [{section}]"))
                .unwrap_or_default();
            let noun = if entry.start_line == entry.end_line {
                "line"
            } else {
                "lines"
            };
            println!(
                "{} ({noun} {}){section}",
                entry.source,
                format_line_range(entry.start_line, entry.end_line)
            );
            for (offset, text) in entry.lines.iter().enumerate() {
                println!("  {:>5}  {text}", entry.start_line + offset);
            }
        }
        return;
    }
    let lines_width = entries
        .iter()
        .map(|entry| format_line_range(entry.start_line, entry.end_line).len())
        .chain(std::iter::once("LINES".len()))
        .max()
        .unwrap_or(0);
    let source_width = entries
        .iter()
        .map(|entry| entry.source.len())
        .chain(std::iter::once("SOURCE".len()))
        .max()
        .unwrap_or(0);
    println!(
        "{:<lines_width$}  {:<source_width$}  SECTION",
        "LINES", "SOURCE"
    );
    for entry in entries {
        println!(
            "{:<lines_width$}  {:<source_width$}  {}",
            format_line_range(entry.start_line, entry.end_line),
            entry.source,
            entry.section.as_deref().unwrap_or("-")
        );
    }
}

fn format_line_range(start_line: usize, end_line: usize) -> String {
    if start_line == end_line {
        start_line.to_string()
    } else {
        format!("{start_line}-{end_line}")
    }
}

pub(crate) fn prepare(
    context: ResolvedContext,
    keep_failed_prep: bool,
    force: bool,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let output_format = output_common::resolve_output_format(format);
    let runtime_plan =
        load::load_runtime_plan_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        )?;
    let prepare_progress =
        PrepareProgress::new(&runtime_plan, !quiet && output_format == OutputFormat::Text);
    let summary = prepare_progress.run("Preparing runtime artifacts", || {
        prepare_runtime_plan_with_reporter(
            &runtime_plan,
            &PrepareOptions {
                enroot_bin: context.binaries.enroot.value.clone(),
                apptainer_bin: context.binaries.apptainer.value.clone(),
                singularity_bin: context.binaries.singularity.value.clone(),
                huggingface_cli_bin: context.huggingface_cli_bin.clone(),
                keep_failed_prep,
                force_rebuild: force,
                enroot_temp_dir: context.enroot_temp_dir.clone(),
            },
            &prepare_progress,
        )
    })?;
    prepare_progress.finish_from_summary(&summary);
    match output_format {
        OutputFormat::Text if !quiet => {
            output_spec::print_prepare_summary(&summary);
            output::print_next_steps(&output::ready_to_run_next_commands(
                None,
                &output::command_context_args(&context, &context.compose_file.value),
            ));
        }
        OutputFormat::Text => {}
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::PrepareOutput::new(summary))
                    .context("failed to serialize prepare output")?
            );
        }
    }
    Ok(())
}

pub(crate) fn preflight(
    context: ResolvedContext,
    strict: bool,
    verbose: bool,
    fs_probes: bool,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
    let output_format = output_common::resolve_output_format(format);
    let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
    let runtime_plan =
        load::load_runtime_plan_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        )?;
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let rules = RuleSelection::from_settings(&context.lint)?;
    let report = progress.run_checked_result(
        "Running preflight checks",
        || {
            Ok::<_, anyhow::Error>(load::run_preflight_checks(
                &runtime_plan,
                &PreflightOptions {
                    enroot_bin: context.binaries.enroot.value.clone(),
                    apptainer_bin: context.binaries.apptainer.value.clone(),
                    singularity_bin: context.binaries.singularity.value.clone(),
                    sbatch_bin: context.binaries.sbatch.value.clone(),
                    scancel_bin: context.binaries.scancel.value.clone(),
                    srun_bin: context.binaries.srun.value.clone(),
                    scontrol_bin: context.binaries.scontrol.value.clone(),
                    require_submit_tools: true,
                    skip_prepare: false,
                    fs_probes,
                    fs_probe_timeout: PreflightOptions::default().fs_probe_timeout,
                    cluster_profile,
                },
                &rules,
            ))
        },
        |report| report.has_errors(),
    )?;
    match output_format {
        OutputFormat::Text
            if !quiet || report.has_errors() || (strict && report.has_warnings()) =>
        {
            output_spec::print_report(&report, verbose)
        }
        OutputFormat::Text => {}
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&output::contract::PreflightOutput::new(
                    report.grouped(),
                ))
                .context("failed to serialize preflight report")?
            );
        }
    }
    if report.has_errors() {
        // The environment is not ready for a run: exit 3.
        return Err(crate::exit::EnvironmentError::new("preflight failed").into());
    }
    if strict && report.has_warnings() {
        return Err(crate::exit::EnvironmentError::new("preflight reported warnings").into());
    }
    // Reached only on a clean pass; point at the run.
    if output_format == OutputFormat::Text && !quiet {
        output::print_next_steps(&output::ready_to_run_next_commands(
            None,
            &output::command_context_args(&context, &context.compose_file.value),
        ));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn inspect(
    context: ResolvedContext,
    verbose: bool,
    tree: bool,
    rightsize: bool,
    dependencies: bool,
    dependencies_format: DependencyOutputFormat,
    job_id: Option<String>,
    format: Option<OutputFormat>,
) -> Result<()> {
    let (plan, runtime_plan) =
        load::load_plan_and_runtime_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        )?;
    if rightsize {
        let record = load_submission_record(&context.compose_file.value, job_id.as_deref())
            .with_context(|| {
                if let Some(job_id) = job_id.as_deref() {
                    format!(
                        "inspect --rightsize requires tracked submission metadata for job {job_id}; run hpc-compose up --detach -f {} first",
                        context.compose_file.value.display()
                    )
                } else {
                    format!(
                        "inspect --rightsize requires tracked submission metadata; run hpc-compose up --detach -f {} first",
                        context.compose_file.value.display()
                    )
                }
            })?;
        let report = build_rightsize_report(
            &runtime_plan,
            &record,
            &StatsOptions {
                scheduler: SchedulerOptions {
                    squeue_bin: context.binaries.squeue.value.clone(),
                    sacct_bin: context.binaries.sacct.value.clone(),
                },
                sstat_bin: context.binaries.sstat.value.clone(),
                accounting: false,
            },
        )?;
        match output_common::resolve_output_format(format) {
            OutputFormat::Text => output_spec::print_rightsize_report(&report)
                .context("failed to write rightsize output")?,
            OutputFormat::Json => {
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output::contract::RightsizeOutput::new(report))
                        .context("failed to serialize rightsize output")?
                );
            }
        }
        return Ok(());
    }
    if dependencies {
        let output_format = output_common::resolve_output_format(format);
        if output_format == OutputFormat::Json && dependencies_format == DependencyOutputFormat::Dot
        {
            bail!(
                "inspect --dependencies --format json cannot be combined with --dependencies-format dot"
            );
        }
        let graph = crate::output::build_dependency_graph(&plan, &runtime_plan);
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
    let secret_values = context.secret_values();
    let redacted_runtime_plan =
        crate::redaction::redacted_runtime_plan(&runtime_plan, &secret_values, false);

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            if tree {
                output_spec::print_plan_inspect_tree(&plan, &redacted_runtime_plan)
                    .context("failed to write tree output")?;
            } else if verbose {
                let cluster_profile = load_discovered_cluster_profile(&context)?;
                if cluster_profile.is_some() {
                    output_spec::print_plan_inspect_verbose_with_profile(
                        &plan,
                        &redacted_runtime_plan,
                        cluster_profile.as_ref(),
                    )
                    .context("failed to write inspect output")?;
                } else {
                    output_spec::print_plan_inspect_verbose(&plan, &redacted_runtime_plan)
                        .context("failed to write inspect output")?;
                }
            } else {
                output_spec::print_plan_inspect(&redacted_runtime_plan)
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

pub(crate) fn config(
    context: ResolvedContext,
    format: Option<OutputFormat>,
    variables: bool,
    show_values: bool,
) -> Result<()> {
    let mut config =
        load::load_effective_config_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        )?;
    // Redact sensitive service env values before any output. Secrets declared
    // via the top-level `secrets:` block (ValueSource::Secret) and any value
    // matching a resolved secret are hidden unless --show-values is passed.
    let secret_values = context.secret_values();
    for service in config.services.values_mut() {
        service.environment =
            crate::redaction::redact_env_map(&service.environment, &secret_values, show_values);
    }
    let output_format = output_common::resolve_output_format(format);
    if variables {
        let referenced =
            referenced_variables(&context.compose_file.value, &context.interpolation_vars)?;
        let (vars, sources) = scoped_interpolation_vars(
            &context.interpolation_vars,
            &context.interpolation_var_sources,
            &referenced,
            show_values,
        );
        match output_format {
            OutputFormat::Text => output_spec::print_interpolation_vars(&vars, &sources),
            OutputFormat::Json => {
                println!(
                    "{}",
                    crate::output::to_pretty_json(&output_spec::InterpolationVarsOutput {
                        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                        variables: vars,
                        sources: sources
                            .iter()
                            .map(|(k, v)| (k.clone(), format!("{v:?}").to_lowercase()))
                            .collect(),
                    })
                    .context("failed to serialize variables output")?
                );
            }
        }
        return Ok(());
    }
    match output_format {
        OutputFormat::Text => {
            let redacted_config =
                crate::redaction::redacted_yaml_value(&config, &secret_values, show_values)
                    .context("failed to serialize config output")?;
            print!(
                "{}",
                serde_norway::to_string(&redacted_config)
                    .context("failed to serialize config output")?
            );
        }
        OutputFormat::Json => {
            let redacted_config =
                crate::redaction::redacted_json_value(&config, &secret_values, show_values)
                    .context("failed to serialize config output")?;
            println!(
                "{}",
                crate::output::to_pretty_json(&redacted_config)
                    .context("failed to serialize config output")?
            );
        }
    }
    Ok(())
}

/// Resolves the enroot prepare temp dir for display, tracking which layer won.
fn resolve_enroot_temp_display(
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
    let (cache_dir, spec_enroot_temp, plan_cache_dir, resume_dir, artifact_export_dir, compose_load_error) =
        match load::load_plan_and_runtime_with_interpolation_vars_cache_default_and_resource_profiles(
            &context.compose_file.value,
            &context.interpolation_vars,
            Some(&context.cache_dir.value),
            &context.resource_profiles,
        ) {
            Ok((plan, runtime_plan)) => (
                Some(ResolvedValue {
                    value: runtime_plan.cache_dir.clone(),
                    source: if plan.slurm.cache_dir.is_some() {
                        ValueSource::Compose
                    } else {
                        context.cache_dir.source
                    },
                }),
                runtime_plan.slurm.enroot_temp_dir.clone(),
                runtime_plan.cache_dir.clone(),
                runtime_plan.slurm.resume_dir().map(|value| ResolvedValue {
                    value: PathBuf::from(value),
                    source: ValueSource::Compose,
                }),
                runtime_plan
                    .slurm
                    .artifacts
                    .as_ref()
                    .and_then(|artifacts| artifacts.export_dir.clone())
                    .map(|value| ResolvedValue {
                        value,
                        source: ValueSource::Compose,
                    }),
                None,
            ),
            Err(err) => (None, None, context.cache_dir.value.clone(), None, None, Some(format!("{err:#}"))),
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
        runtime_job_root_pattern: current_submit_dir
            .join(crate::tracked_paths::METADATA_DIR_NAME)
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
    let referenced = referenced_variables(&context.compose_file.value, &context.interpolation_vars)
        .unwrap_or_default();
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
        compose_file: context.compose_file,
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
            println!(
                "{}",
                term::styled_label("cwd", &output.cwd.display().to_string())
            );
            println!(
                "{}",
                term::styled_label(
                    "settings file",
                    &output
                        .settings_path
                        .as_ref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| "<none>".to_string())
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "settings base dir",
                    &output
                        .settings_base_dir
                        .as_ref()
                        .map(|p| p.display().to_string())
                        .unwrap_or_else(|| "<none>".to_string())
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "profile",
                    output
                        .selected_profile
                        .as_deref()
                        .unwrap_or("<none (builtin defaults)>")
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "compose file",
                    &format!(
                        "{} ({:?})",
                        output.compose_file.value.display(),
                        output.compose_file.source
                    )
                )
            );
            if let Some(error) = output.compose_load_error.as_deref() {
                println!(
                    "{}",
                    term::styled_label("compose load error", &term::styled_error(error))
                );
            }
            println!(
                "{}",
                term::styled_label(
                    "compose dir",
                    &output.runtime_paths.compose_dir.display().to_string()
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "current submit dir",
                    &output
                        .runtime_paths
                        .current_submit_dir
                        .display()
                        .to_string()
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "default script path",
                    &output
                        .runtime_paths
                        .default_script_path
                        .display()
                        .to_string()
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "runtime job root pattern",
                    &output.runtime_paths.runtime_job_root_pattern
                )
            );
            println!(
                "{}",
                term::styled_label(
                    "binaries",
                    &format!(
                        "enroot={} ({:?}) sbatch={} ({:?}) srun={} ({:?}) squeue={} ({:?}) sacct={} ({:?}) sstat={} ({:?}) scancel={} ({:?}) sshare={} ({:?}) sprio={} ({:?})",
                        output.binaries.enroot.value,
                        output.binaries.enroot.source,
                        output.binaries.sbatch.value,
                        output.binaries.sbatch.source,
                        output.binaries.srun.value,
                        output.binaries.srun.source,
                        output.binaries.squeue.value,
                        output.binaries.squeue.source,
                        output.binaries.sacct.value,
                        output.binaries.sacct.source,
                        output.binaries.sstat.value,
                        output.binaries.sstat.source,
                        output.binaries.scancel.value,
                        output.binaries.scancel.source,
                        output.binaries.sshare.value,
                        output.binaries.sshare.source,
                        output.binaries.sprio.value,
                        output.binaries.sprio.source,
                    )
                )
            );
            println!("{}:", term::styled_section_header("runtime paths"));
            if let Some(cache_dir) = &output.runtime_paths.cache_dir {
                println!(
                    "  {}",
                    term::styled_label(
                        "cache dir",
                        &format!("{} ({:?})", cache_dir.value.display(), cache_dir.source)
                    )
                );
            } else {
                println!("  {}", term::styled_label("cache dir", "<unavailable>"));
            }
            println!(
                "  {}",
                term::styled_label(
                    "enroot temp dir",
                    &format!(
                        "{} ({:?})",
                        output.runtime_paths.enroot_temp_dir.value.display(),
                        output.runtime_paths.enroot_temp_dir.source
                    )
                )
            );
            if let Some(resume) = &output.runtime_paths.resume_dir {
                println!(
                    "  {}",
                    term::styled_label(
                        "resume dir",
                        &format!("{} ({:?})", resume.value.display(), resume.source)
                    )
                );
            }
            if let Some(export) = &output.runtime_paths.artifact_export_dir {
                println!(
                    "  {}",
                    term::styled_label(
                        "artifact export dir",
                        &format!("{} ({:?})", export.value, export.source)
                    )
                );
            }
            println!(
                "  {}",
                term::styled_label(
                    "metadata root",
                    &format!(
                        "{} ({:?})",
                        output.runtime_paths.metadata_root.value.display(),
                        output.runtime_paths.metadata_root.source
                    )
                )
            );
            println!(
                "  {}",
                term::styled_label(
                    "jobs dir",
                    &format!(
                        "{} ({:?})",
                        output.runtime_paths.jobs_dir.value.display(),
                        output.runtime_paths.jobs_dir.source
                    )
                )
            );
            println!("{}:", term::styled_section_header("interpolation vars"));
            for (key, value) in &output.interpolation_vars {
                let source = output
                    .interpolation_var_sources
                    .get(key)
                    .copied()
                    .unwrap_or(ValueSource::Builtin);
                println!(
                    "  {}={}",
                    term::styled_bold(key),
                    term::styled_dim(&format!("{value} ({source:?})"))
                );
            }
        }
    }
    Ok(())
}

fn scoped_interpolation_vars(
    vars: &std::collections::BTreeMap<String, String>,
    sources: &std::collections::BTreeMap<String, ValueSource>,
    referenced: &std::collections::BTreeSet<String>,
    show_values: bool,
) -> (
    std::collections::BTreeMap<String, String>,
    std::collections::BTreeMap<String, ValueSource>,
) {
    let secret_values = crate::context::secret_value_set(vars, sources);
    let mut scoped_vars = std::collections::BTreeMap::new();
    let mut scoped_sources = std::collections::BTreeMap::new();
    for key in referenced {
        let Some(value) = vars.get(key) else {
            continue;
        };
        let source = sources.get(key).copied().unwrap_or(ValueSource::Builtin);
        let redacted =
            crate::redaction::redact_value(key, value, Some(source), &secret_values, show_values);
        scoped_vars.insert(key.clone(), redacted);
        scoped_sources.insert(key.clone(), source);
    }
    (scoped_vars, scoped_sources)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::collections::BTreeMap;
    use std::env;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use hpc_compose::context::{ResolvedBinaries, ResolvedContext};

    fn normalize_pretty_field(
        document: &str,
        field: &str,
        nested_document: &str,
        marker: &str,
    ) -> String {
        let mut lines = nested_document.lines();
        let first = lines.next().expect("nested JSON has a first line");
        let indented = std::iter::once(first.to_string())
            .chain(lines.map(|line| format!("  {line}")))
            .collect::<Vec<_>>()
            .join("\n");
        let needle = format!("  \"{field}\": {indented}");
        assert!(document.contains(&needle), "missing nested field {field}");
        document.replacen(&needle, &format!("  \"{field}\": \"{marker}\""), 1)
    }

    fn fixture_binaries() -> ResolvedBinaries {
        let resolved = |value: &str| ResolvedValue {
            value: value.to_string(),
            source: ValueSource::Builtin,
        };
        ResolvedBinaries {
            enroot: resolved("enroot"),
            apptainer: resolved("apptainer"),
            singularity: resolved("singularity"),
            salloc: resolved("salloc"),
            sbatch: resolved("sbatch"),
            srun: resolved("srun"),
            scontrol: resolved("scontrol"),
            sinfo: resolved("sinfo"),
            squeue: resolved("squeue"),
            sacct: resolved("sacct"),
            sstat: resolved("sstat"),
            scancel: resolved("scancel"),
            sshare: resolved("sshare"),
            sprio: resolved("sprio"),
            ssh: resolved("ssh"),
            rsync: resolved("rsync"),
        }
    }

    #[test]
    fn spec_outputs_preserve_exact_pretty_json_bytes() {
        let lint = LintOutput {
            schema_version: 1,
            passed: true,
            compose_file: PathBuf::from("compose.yaml"),
            warning_count: 0,
            error_count: 0,
            fixable_count: 0,
            findings: Vec::new(),
            limitations: Vec::new(),
            limitation_details: Vec::new(),
            applied_fixes: Vec::new(),
        };
        let actual = crate::output::to_pretty_json(&lint).expect("serialize lint fixture");
        let expected = r#"{
  "schema_version": 1,
  "passed": true,
  "compose_file": "compose.yaml",
  "warning_count": 0,
  "error_count": 0,
  "fixable_count": 0,
  "findings": [],
  "limitations": []
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));

        let runtime_plan = RuntimePlan {
            name: "demo".to_string(),
            cache_dir: PathBuf::from("cache"),
            runtime: Default::default(),
            slurm: Default::default(),
            ordered_services: Vec::new(),
        };
        let runtime_plan_json =
            crate::output::to_pretty_json(&runtime_plan).expect("serialize runtime plan fixture");
        let plan = PlanOutput {
            schema_version: 1,
            valid: true,
            compose_file: PathBuf::from("compose.yaml"),
            runtime_plan,
            cluster_warnings: Vec::new(),
            explanations: vec![PlanHint {
                level: "info",
                message: "ready".to_string(),
            }],
            script: None,
        };
        let actual = crate::output::to_pretty_json(&plan).expect("serialize plan fixture");
        assert!(!actual.ends_with('\n'));
        let actual = normalize_pretty_field(
            &actual,
            "runtime_plan",
            &runtime_plan_json,
            "<runtime-plan>",
        );
        let expected = r#"{
  "schema_version": 1,
  "valid": true,
  "compose_file": "compose.yaml",
  "runtime_plan": "<runtime-plan>",
  "cluster_warnings": [],
  "explanations": [
    {
      "level": "info",
      "message": "ready"
    }
  ],
  "script": null
}"#;
        assert_eq!(actual, expected);

        let explain = ExplainOutput {
            schema_version: 1,
            compose_file: PathBuf::from("compose.yaml"),
            entries: vec![ExplainEntry {
                source: "x-slurm.mem".to_string(),
                section: None,
                start_line: 3,
                end_line: 4,
                lines: Vec::new(),
            }],
        };
        let actual = crate::output::to_pretty_json(&explain).expect("serialize explain fixture");
        let expected = r#"{
  "schema_version": 1,
  "compose_file": "compose.yaml",
  "entries": [
    {
      "source": "x-slurm.mem",
      "section": null,
      "start_line": 3,
      "end_line": 4,
      "lines": []
    }
  ]
}"#;
        assert_eq!(actual, expected);
        assert!(!actual.ends_with('\n'));

        let binaries = fixture_binaries();
        let binaries_json =
            crate::output::to_pretty_json(&binaries).expect("serialize binaries fixture");
        let context = ContextOutput {
            schema_version: 1,
            cwd: PathBuf::from("workspace"),
            settings_path: None,
            settings_base_dir: None,
            selected_profile: None,
            compose_file: ResolvedValue {
                value: PathBuf::from("compose.yaml"),
                source: ValueSource::Cli,
            },
            binaries,
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            compose_load_error: None,
            runtime_paths: ContextRuntimePaths {
                compose_dir: PathBuf::from("."),
                current_submit_dir: PathBuf::from("workspace"),
                default_script_path: PathBuf::from("hpc-compose.sbatch"),
                runtime_job_root_pattern: "workspace/.hpc-compose/{job_id}".to_string(),
                cache_dir: None,
                enroot_temp_dir: ResolvedValue {
                    value: PathBuf::from("cache/enroot/tmp"),
                    source: ValueSource::Builtin,
                },
                resume_dir: None,
                artifact_export_dir: None,
                metadata_root: ResolvedValue {
                    value: PathBuf::from(".hpc-compose"),
                    source: ValueSource::Builtin,
                },
                jobs_dir: ResolvedValue {
                    value: PathBuf::from(".hpc-compose/jobs"),
                    source: ValueSource::Builtin,
                },
            },
        };
        let actual = crate::output::to_pretty_json(&context).expect("serialize context fixture");
        assert!(!actual.ends_with('\n'));
        let actual = normalize_pretty_field(&actual, "binaries", &binaries_json, "<binaries>");
        let expected = r#"{
  "schema_version": 1,
  "cwd": "workspace",
  "settings_path": null,
  "settings_base_dir": null,
  "selected_profile": null,
  "compose_file": {
    "value": "compose.yaml",
    "source": "cli"
  },
  "binaries": "<binaries>",
  "interpolation_vars": {},
  "interpolation_var_sources": {},
  "compose_load_error": null,
  "runtime_paths": {
    "compose_dir": ".",
    "current_submit_dir": "workspace",
    "default_script_path": "hpc-compose.sbatch",
    "runtime_job_root_pattern": "workspace/.hpc-compose/{job_id}",
    "cache_dir": null,
    "enroot_temp_dir": {
      "value": "cache/enroot/tmp",
      "source": "builtin"
    },
    "resume_dir": null,
    "artifact_export_dir": null,
    "metadata_root": {
      "value": ".hpc-compose",
      "source": "builtin"
    },
    "jobs_dir": {
      "value": ".hpc-compose/jobs",
      "source": "builtin"
    }
  }
}"#;
        assert_eq!(actual, expected);
    }

    fn write_script(path: &std::path::Path, body: &str) {
        fs::write(path, body).expect("script");
        let mut perms = fs::metadata(path).expect("metadata").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).expect("chmod");
    }

    fn write_compose(root: &std::path::Path) -> PathBuf {
        let local_image = root.join("local.sqsh");
        fs::write(&local_image, "sqsh").expect("local image");
        let cache_dir = root.join("cache");
        fs::create_dir_all(&cache_dir).expect("cache dir");
        let compose = root.join("compose.yaml");
        fs::write(
            &compose,
            format!(
                r#"
name: command-demo
x-slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
                cache_dir.display(),
                local_image.display()
            ),
        )
        .expect("compose");
        compose
    }

    fn write_remote_compose(root: &std::path::Path) -> PathBuf {
        let cache_dir = root.join("cache-remote");
        fs::create_dir_all(&cache_dir).expect("remote cache dir");
        let compose = root.join("compose-remote.yaml");
        fs::write(
            &compose,
            format!(
                r#"
name: remote-demo
x-slurm:
  cache_dir: {}
services:
  app:
    image: redis:7
    command: /bin/true
"#,
                cache_dir.display()
            ),
        )
        .expect("remote compose");
        compose
    }

    fn write_context_compose(root: &std::path::Path) -> PathBuf {
        let local_image = root.join("context.sqsh");
        fs::write(&local_image, "sqsh").expect("context image");
        let cache_dir = root.join("cache-context");
        fs::create_dir_all(&cache_dir).expect("context cache");
        let compose = root.join("compose-context.yaml");
        fs::write(
            &compose,
            format!(
                r#"
name: context-demo
x-slurm:
  cache_dir: {}
  resume:
    path: /shared/runs/demo
  artifacts:
    export_dir: ./results/${{SLURM_JOB_ID}}
    paths:
      - /hpc-compose/job/logs/**
services:
  app:
    image: {}
    command: /bin/true
"#,
                cache_dir.display(),
                local_image.display()
            ),
        )
        .expect("context compose");
        compose
    }

    fn write_missing_image_compose(root: &std::path::Path) -> PathBuf {
        let cache_dir = root.join("cache-missing");
        fs::create_dir_all(&cache_dir).expect("missing cache");
        let compose = root.join("compose-missing.yaml");
        fs::write(
            &compose,
            format!(
                r#"
name: missing-demo
x-slurm:
  cache_dir: {}
services:
  app:
    image: {}
    command: /bin/true
"#,
                cache_dir.display(),
                root.join("missing.sqsh").display()
            ),
        )
        .expect("missing compose");
        compose
    }

    fn binaries(root: &std::path::Path) -> ResolvedBinaries {
        let enroot = root.join("enroot");
        let sbatch = root.join("sbatch");
        let srun = root.join("srun");
        write_script(&enroot, "#!/bin/bash\nexit 0\n");
        write_script(&sbatch, "#!/bin/bash\nexit 0\n");
        write_script(
            &srun,
            "#!/bin/bash\nif [ \"$1\" = \"--help\" ]; then echo '--container-image'; fi\nexit 0\n",
        );
        let resolved = |value: &std::path::Path| ResolvedValue {
            value: value.display().to_string(),
            source: ValueSource::Cli,
        };
        ResolvedBinaries {
            enroot: resolved(&enroot),
            apptainer: ResolvedValue {
                value: "apptainer".to_string(),
                source: ValueSource::Builtin,
            },
            singularity: ResolvedValue {
                value: "singularity".to_string(),
                source: ValueSource::Builtin,
            },
            salloc: ResolvedValue {
                value: "salloc".to_string(),
                source: ValueSource::Builtin,
            },
            sbatch: resolved(&sbatch),
            srun: resolved(&srun),
            scontrol: ResolvedValue {
                value: "scontrol".to_string(),
                source: ValueSource::Builtin,
            },
            sinfo: ResolvedValue {
                value: "sinfo".to_string(),
                source: ValueSource::Builtin,
            },
            squeue: ResolvedValue {
                value: "squeue".to_string(),
                source: ValueSource::Builtin,
            },
            sacct: ResolvedValue {
                value: "sacct".to_string(),
                source: ValueSource::Builtin,
            },
            sstat: ResolvedValue {
                value: "sstat".to_string(),
                source: ValueSource::Builtin,
            },
            scancel: ResolvedValue {
                value: "scancel".to_string(),
                source: ValueSource::Builtin,
            },
            sshare: ResolvedValue {
                value: "sshare".to_string(),
                source: ValueSource::Builtin,
            },
            sprio: ResolvedValue {
                value: "sprio".to_string(),
                source: ValueSource::Builtin,
            },
            ssh: ResolvedValue {
                value: "ssh".to_string(),
                source: ValueSource::Builtin,
            },
            rsync: ResolvedValue {
                value: "rsync".to_string(),
                source: ValueSource::Builtin,
            },
        }
    }

    fn context_for(compose: &std::path::Path, root: &std::path::Path) -> ResolvedContext {
        ResolvedContext {
            cwd: root.to_path_buf(),
            settings_path: None,
            settings_base_dir: None,
            selected_profile: None,
            compose_file: ResolvedValue {
                value: compose.to_path_buf(),
                source: ValueSource::Cli,
            },
            cache_dir: ResolvedValue {
                value: root.join(".cache/hpc-compose"),
                source: ValueSource::Builtin,
            },
            login_host: None,
            login_user: None,
            enroot_temp_dir: None,
            workspace: None,
            resource_profiles: BTreeMap::new(),
            binaries: binaries(root),
            huggingface_cli_bin: "huggingface-cli".to_string(),
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            watch: Default::default(),
            lint: Default::default(),
        }
    }

    fn write_test_cluster_profile(root: &std::path::Path, name: &str) -> PathBuf {
        let path = root.join(".hpc-compose/cluster.toml");
        fs::create_dir_all(path.parent().expect("cluster profile parent"))
            .expect("create cluster profile parent");
        fs::write(
            &path,
            format!("schema_version = 1\n[site]\nname = \"{name}\"\n"),
        )
        .expect("write cluster profile");
        path
    }

    #[test]
    fn resolved_context_cluster_profile_discovery_uses_compose_parent_and_nearest_error() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let project = tmpdir.path().join("project");
        let compose_dir = project.join("nested");
        let unrelated_cwd = tmpdir.path().join("cwd");
        fs::create_dir_all(&compose_dir).expect("create compose directory");
        fs::create_dir_all(&unrelated_cwd).expect("create unrelated cwd");
        let compose = compose_dir.join("compose.yaml");
        let context = context_for(&compose, &unrelated_cwd);

        write_test_cluster_profile(&unrelated_cwd, "cwd-only");
        assert!(
            load_discovered_cluster_profile(&context)
                .expect("missing compose-parent profile is optional")
                .is_none(),
            "discovery must not fall back to ResolvedContext.cwd"
        );

        write_test_cluster_profile(&project, "compose-parent");
        let discovered = load_discovered_cluster_profile(&context)
            .expect("discover compose-parent profile")
            .expect("compose-parent profile");
        assert_eq!(discovered.site.name.as_deref(), Some("compose-parent"));

        let nearest_path = compose_dir.join(".hpc-compose/cluster.toml");
        fs::create_dir_all(nearest_path.parent().expect("nearest profile parent"))
            .expect("create nearest profile parent");
        fs::write(&nearest_path, "schema_version = [\n").expect("write malformed profile");
        let error = load_discovered_cluster_profile(&context)
            .expect_err("malformed nearest profile must block the valid ancestor");
        assert_eq!(
            error.to_string(),
            format!("failed to parse cluster profile {}", nearest_path.display())
        );
    }

    fn tempdir_in_repo() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("hpc-compose-spec-command-tests-")
            .tempdir_in(env::current_dir().expect("cwd"))
            .expect("tmpdir")
    }

    #[test]
    fn command_wrappers_cover_json_and_text_paths() {
        let tmpdir = tempdir_in_repo();
        let compose = write_compose(tmpdir.path());
        let resolved_context = context_for(&compose, tmpdir.path());

        validate(
            resolved_context.clone(),
            false,
            false,
            Some(OutputFormat::Json),
        )
        .expect("validate json");
        render(
            resolved_context.clone(),
            None,
            false,
            Some(OutputFormat::Json),
        )
        .expect("render json");
        render(
            resolved_context.clone(),
            Some(tmpdir.path().join("rendered.sbatch")),
            false,
            Some(OutputFormat::Json),
        )
        .expect("render file json");
        prepare(
            resolved_context.clone(),
            false,
            true,
            Some(OutputFormat::Json),
            false,
        )
        .expect("prepare json");
        preflight(
            resolved_context.clone(),
            false,
            true,
            false,
            Some(OutputFormat::Json),
            false,
        )
        .expect("preflight json");
        inspect(
            resolved_context.clone(),
            false,
            false,
            false,
            false,
            DependencyOutputFormat::Text,
            None,
            Some(OutputFormat::Json),
        )
        .expect("inspect json");
        context(resolved_context.clone(), Some(OutputFormat::Json), false).expect("context json");
        context(resolved_context, None, false).expect("context text");
    }

    #[test]
    fn context_succeeds_when_compose_cannot_be_loaded() {
        let tmpdir = tempdir_in_repo();
        let missing = tmpdir.path().join("missing.yaml");
        let resolved_context = context_for(&missing, tmpdir.path());
        context(resolved_context.clone(), Some(OutputFormat::Json), false).expect("context json");
        context(resolved_context, None, false).expect("context text");
    }

    #[test]
    fn render_preflight_and_context_cover_error_and_optional_text_paths() {
        let tmpdir = tempdir_in_repo();
        let compose = write_compose(tmpdir.path());
        let resolved_context = context_for(&compose, tmpdir.path());

        let render_err = render(
            resolved_context.clone(),
            Some(tmpdir.path().join("missing/output/rendered.sbatch")),
            false,
            None,
        )
        .expect_err("render should report write failures");
        assert!(
            render_err
                .to_string()
                .contains("failed to write rendered script")
        );

        let remote_compose = write_remote_compose(tmpdir.path());
        let strict_warning_context = context_for(&remote_compose, tmpdir.path());
        let strict_warning = preflight(strict_warning_context, true, false, false, None, false)
            .expect_err("warnings");
        assert!(
            strict_warning
                .to_string()
                .contains("preflight reported warnings")
        );

        let missing_compose = write_missing_image_compose(tmpdir.path());
        let missing_context = context_for(&missing_compose, tmpdir.path());
        let preflight_err = preflight(missing_context, false, false, false, None, false)
            .expect_err("missing image");
        assert!(preflight_err.to_string().contains("preflight failed"));

        let context_compose = write_context_compose(tmpdir.path());
        let mut context_with_vars = context_for(&context_compose, tmpdir.path());
        context_with_vars
            .interpolation_vars
            .insert("EXTRA_VAR".into(), "value".into());
        context_with_vars
            .interpolation_var_sources
            .insert("EXTRA_VAR".into(), ValueSource::Profile);
        context(context_with_vars, None, false).expect("context text with optional fields");
    }

    #[test]
    fn validate_render_and_inspect_cover_additional_text_and_strict_env_paths() {
        let tmpdir = tempdir_in_repo();
        let compose = write_compose(tmpdir.path());
        let resolved_context = context_for(&compose, tmpdir.path());

        validate(resolved_context.clone(), false, false, None).expect("validate text");
        render(
            resolved_context.clone(),
            Some(tmpdir.path().join("rendered-text.sbatch")),
            false,
            None,
        )
        .expect("render text");
        inspect(
            resolved_context,
            true,
            false,
            false,
            false,
            DependencyOutputFormat::Text,
            None,
            None,
        )
        .expect("inspect verbose text");

        let strict_compose = tmpdir.path().join("compose-strict.yaml");
        fs::create_dir_all(tmpdir.path().join("cache-strict")).expect("strict cache");
        fs::write(
            &strict_compose,
            format!(
                r#"
name: strict-demo
x-slurm:
  cache_dir: {}
services:
  app:
    image: redis:7
    command: ["/bin/sh", "-lc", "echo ${{NEEDS_DEFAULT:-fallback}}"]
"#,
                tmpdir.path().join("cache-strict").display()
            ),
        )
        .expect("strict compose");
        let strict_context = context_for(&strict_compose, tmpdir.path());
        let strict_err = validate(strict_context, true, false, Some(OutputFormat::Json))
            .expect_err("strict env");
        assert!(
            strict_err
                .to_string()
                .contains("strict env validation failed")
        );
    }
}
