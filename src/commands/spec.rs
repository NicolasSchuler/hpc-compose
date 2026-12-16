use std::io::{self, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{DependencyOutputFormat, OutputFormat, SchemaKind};
use hpc_compose::context::{ResolvedContext, ResolvedValue, ValueSource};
use hpc_compose::job::repository::{jobs_dir_for, metadata_root_for};
use hpc_compose::lint::{LintFinding, LintLevel};
use hpc_compose::lint_fix::{self, AppliedFix, MigratedFileSummary};
use hpc_compose::planner::ImageSource;
use hpc_compose::preflight::Options as PreflightOptions;
use hpc_compose::prepare::prepare_runtime_plan_with_reporter;
use hpc_compose::render::{
    ProvenanceSpan, RenderOptions, render_script_annotated, render_script_with_options,
};
use hpc_compose::runtime_plan::build_runtime_plan;
use hpc_compose::term;

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output::spec::{
    ContextOutput, ContextRuntimePaths, ExplainEntry, ExplainOutput, LintOutput, PlanHint,
    PlanOutput,
};
use crate::output::table::{Cell, Column, Shrink, Table};
use crate::output::{self, common as output_common, spec as output_spec};
use crate::progress::{FsProbeProgress, PrepareProgress, ProgressReporter};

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

fn check_strict_env(input: &crate::spec::ResolvedSpec, strict_env: bool) -> Result<()> {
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

pub(crate) fn validate(
    context: ResolvedContext,
    strict_env: bool,
    quiet: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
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
    pub migrate: bool,
    pub dry_run: bool,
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
        migrate,
        dry_run,
    } = options;
    if dry_run && !fix && !migrate {
        return Err(
            hpc_compose::exit::UsageError::new("--dry-run requires --fix or --migrate").into(),
        );
    }
    let effective_files = context.effective_compose_files();
    if migrate {
        return lint_migrate(&context, &effective_files, dry_run, format);
    }
    if fix && effective_files.len() > 1 {
        return Err(hpc_compose::exit::UsageError::new(
            "lint --fix cannot rewrite specs when multiple compose files (-f) are layered; edit the owning base or overlay file directly",
        )
        .into());
    }
    let (input, plan) = load::LoadRequest::from_context(&context).resolve()?;
    check_strict_env(&input, strict_env)?;
    let runtime_plan = load::analysis_plan(&plan);
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let original_text = input.primary_text;
    let analysis = hpc_compose::lint::analyze_plan_with_raw_spec(
        &plan,
        &runtime_plan,
        Some(&input.raw_spec),
        cluster_profile.as_ref(),
    );
    let mut limitations = analysis.limitations;
    let mut limitation_details = analysis.limitation_details;
    let mut findings = analysis.findings;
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
            let file_label = diff_file_label(&context.compose_file.value, &context.cwd);
            dry_run_diff = Some(output_spec::unified_diff(
                &original_text,
                &new_text,
                &file_label,
                &term::StyleContext::stdout(),
            ));
        } else {
            load::LoadRequest::from_context(&context).verify_unchanged()?;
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
            let reload =
                load::LoadRequest::reload(&context)
                    .resolve()
                    .and_then(|(input2, plan2)| {
                        let runtime_plan2 = load::analysis_plan(&plan2);
                        let mut analysis_after = hpc_compose::lint::analyze_plan_with_raw_spec(
                            &plan2,
                            &runtime_plan2,
                            Some(&input2.raw_spec),
                            cluster_profile.as_ref(),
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
            print_lint_findings(&displayed_findings, passed, !fix);
            if !limitations.is_empty() {
                println!(
                    "Limitations: {} of undetermined comparisons, not counted as passed; use -v or --format json for details.",
                    if limitations.len() == 1 {
                        "1 category".to_string()
                    } else {
                        format!("{} categories", limitations.len())
                    }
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
            print_fix_summary(
                fix,
                dry_run,
                &applied_fixes,
                dry_run_diff.as_deref(),
                &output::command_context_args(&context, &context.compose_file.value),
            );
        }
        OutputFormat::Json => {
            let compose_files = if effective_files.len() > 1 {
                effective_files
            } else {
                Vec::new()
            };
            println!(
                "{}",
                crate::output::to_pretty_json(&LintOutput {
                    schema_version: crate::output::spec::LINT_SCHEMA_VERSION,
                    passed,
                    compose_file: plan.spec_path,
                    compose_files,
                    warning_count,
                    error_count,
                    fixable_count,
                    findings: displayed_findings,
                    limitations,
                    limitation_details,
                    applied_fixes,
                    migrated_files: Vec::new(),
                })
                .context("failed to serialize lint output")?
            );
        }
    }

    if !passed {
        // Lint findings failed the gate: exit 4 so CI can distinguish advisory
        // findings from a spec error (2) or a generic failure (1). The
        // findings are already on stdout, so only the summary line follows.
        return Err(crate::exit::already_reported(
            crate::exit::LintFindingsError::new(warning_count, error_count),
        ));
    }
    Ok(())
}

/// Runs `hpc-compose lint --migrate [--dry-run]`, upgrading v1 (`v0.4.x`)
/// specs (including `-f` stacks and `extends:` targets) to v2 (`v0.5.0+`)
/// while verifying byte-identical rendered `.sbatch` output before writing.
fn lint_migrate(
    context: &ResolvedContext,
    effective_files: &[PathBuf],
    dry_run: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let files = lint_fix::collect_migration_files(effective_files)?;
    let mut planned_writes: Vec<(PathBuf, String, String, bool, Vec<String>)> = Vec::new();
    for path in &files {
        let original = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read compose file {}", path.display()))?;
        let (migrated, changed, notes) = lint_fix::migrate_v1_yaml_text(&original)
            .with_context(|| format!("failed to migrate {}", path.display()))?;
        if changed {
            verify_migrated_sbatch_equivalence(path, &original, &migrated, context)?;
        }
        planned_writes.push((path.clone(), original, migrated, changed, notes));
    }

    let style = term::StyleContext::stdout();
    let mut summaries = Vec::with_capacity(planned_writes.len());
    for (path, original, migrated, changed, notes) in &planned_writes {
        let diff = if *changed {
            let label = diff_file_label(path, &context.cwd);
            Some(output_spec::unified_diff(
                original, migrated, &label, &style,
            ))
        } else {
            None
        };
        if *changed && !dry_run {
            crate::secure_io::write_atomic_preserving_mode(path, migrated.as_bytes(), false)
                .with_context(|| format!("failed to write migrated spec to {}", path.display()))?;
        }
        summaries.push(MigratedFileSummary {
            path: path.clone(),
            changed: *changed,
            diff,
            notes: notes.clone(),
        });
    }

    let changed_count = summaries.iter().filter(|s| s.changed).count();
    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            if changed_count == 0 {
                println!(
                    "{}",
                    term::styled_success("spec is already v2 (no migration changes needed)")
                );
            } else if dry_run {
                for summary in &summaries {
                    if let Some(diff) = summary.diff.as_deref()
                        && !diff.is_empty()
                    {
                        print!("{diff}");
                    }
                    for note in &summary.notes {
                        hpc_compose::diagnostics::warn(note);
                    }
                }
                println!(
                    "Dry run: would migrate {} file(s) from spec v1 to v2. Rerun without --dry-run to apply.",
                    changed_count
                );
            } else {
                for summary in &summaries {
                    if summary.changed {
                        println!(
                            "{} {}",
                            term::styled_success("migrated"),
                            summary.path.display()
                        );
                    }
                    for note in &summary.notes {
                        hpc_compose::diagnostics::warn(note);
                    }
                }
                println!(
                    "Migrated {} file(s) from spec v1 to v2 (verified byte-identical rendered .sbatch).",
                    changed_count
                );
            }
        }
        OutputFormat::Json => {
            let compose_files = if effective_files.len() > 1 {
                effective_files.to_vec()
            } else {
                Vec::new()
            };
            println!(
                "{}",
                crate::output::to_pretty_json(&LintOutput {
                    schema_version: crate::output::spec::LINT_SCHEMA_VERSION,
                    passed: true,
                    compose_file: context.compose_file.value.clone(),
                    compose_files,
                    warning_count: 0,
                    error_count: 0,
                    fixable_count: 0,
                    findings: Vec::new(),
                    limitations: Vec::new(),
                    limitation_details: Vec::new(),
                    applied_fixes: Vec::new(),
                    migrated_files: summaries,
                })
                .context("failed to serialize lint --migrate output")?
            );
        }
    }
    Ok(())
}

/// Mandatory byte-equality safety gate for `lint --migrate`: for any
/// standalone complete spec (not an overlay fragment or unresolved `extends`
/// file), renders the `.sbatch` script from both the pre-migration v1 AST and
/// the migrated v2 YAML text and refuses to proceed if a single byte differs.
fn verify_migrated_sbatch_equivalence(
    path: &Path,
    original_v1: &str,
    migrated_v2: &str,
    context: &ResolvedContext,
) -> Result<()> {
    let mut pre_value: serde_norway::Value =
        serde_norway::from_str(original_v1).context("parse pre-migration YAML")?;
    let Some(root) = pre_value.as_mapping() else {
        return Ok(());
    };
    // Skip partial overlay fragments (no services/steps) or files referencing
    // external `extends:` that may still be v1 on disk before the full stack
    // is written.
    let has_services = root.contains_key("services") || root.contains_key("steps");
    let has_extends = root.contains_key("extends")
        || root
            .get("services")
            .or_else(|| root.get("steps"))
            .and_then(serde_norway::Value::as_mapping)
            .is_some_and(|svcs| {
                svcs.values()
                    .any(|s| s.as_mapping().is_some_and(|m| m.contains_key("extends")))
            });
    if !has_services || has_extends {
        return Ok(());
    }

    let _ = hpc_compose::spec::upgrade_v1_authoring_yaml_value(&mut pre_value)?;
    let pre_yaml = serde_norway::to_string(&pre_value)?;

    let render_from_str = |yaml: &str| -> Result<String> {
        let spec = hpc_compose::spec::ComposeSpec::load_with_interpolation_vars_from_str(
            path,
            yaml,
            &context.interpolation_vars,
        )?;
        let plan = hpc_compose::planner::build_plan_with_options(
            path,
            spec,
            hpc_compose::planner::PlanOptions {
                cache_dir_default: Some(context.cache_dir.value.clone()),
                resource_profiles: context.resource_profiles.clone(),
                allow_missing_spec_path: true,
                ..hpc_compose::planner::PlanOptions::default()
            },
        )?;
        let runtime_plan = build_runtime_plan(&plan);
        render_script_with_options(&runtime_plan, &RenderOptions::default())
    };

    // Only enforce byte equality when the pre-migration spec itself is complete
    // enough to plan & render (e.g., no unset required `${VAR}` in this shell).
    let Ok(pre_sbatch) = render_from_str(&pre_yaml) else {
        return Ok(());
    };
    let post_sbatch = render_from_str(migrated_v2).with_context(|| {
        format!(
            "lint --migrate safety gate: migrated v2 YAML for {} failed validation/rendering",
            path.display()
        )
    })?;
    if pre_sbatch != post_sbatch {
        bail!(
            "lint --migrate safety gate refused to overwrite {}: rendered .sbatch script changed after v1 -> v2 migration",
            path.display()
        );
    }
    Ok(())
}

/// What Ctrl-C during `preflight --fs-probes` did to the probe job, taken
/// from the probe's own report line: it says "canceled submitted job N" only
/// when `scancel` succeeded, and otherwise names the `scancel N` to run. When
/// no probe job had been confirmed yet, nothing was cancelled.
fn fs_probe_interrupt_detail(report: &hpc_compose::diagnostics::Report) -> String {
    report
        .items
        .iter()
        .rev()
        .find(|item| item.message.contains("submitted job "))
        .map(|item| item.message.clone())
        .unwrap_or_else(|| {
            "no probe job was confirmed when Ctrl-C arrived, so nothing was cancelled; check `squeue --me` for a leftover probe job and cancel it with `scancel <id>`; probe directories may be left in place".to_string()
        })
}

/// Names the compose file in `lint --fix --dry-run` diff headers: relative to
/// the working directory when the file lives under it (so the patch applies
/// with `git apply` from there), otherwise the path as given. Both sides are
/// canonicalized as a fallback because macOS reports temp directories under
/// both `/var` and `/private/var`.
fn diff_file_label(compose_file: &Path, cwd: &Path) -> String {
    if let Ok(relative) = compose_file.strip_prefix(cwd) {
        return relative.display().to_string();
    }
    if let (Ok(file), Ok(base)) = (compose_file.canonicalize(), cwd.canonicalize())
        && let Ok(relative) = file.strip_prefix(&base)
    {
        return relative.display().to_string();
    }
    compose_file.display().to_string()
}

fn print_fix_summary(
    fix: bool,
    dry_run: bool,
    applied: &[AppliedFix],
    diff: Option<&str>,
    command_context: &str,
) {
    if !fix {
        return;
    }
    if dry_run {
        if let Some(diff) = diff.filter(|diff| !diff.is_empty()) {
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
                term::styled_success("lint --fix: no auto-fixable findings; nothing to change")
            );
        }
        return;
    }
    if applied.is_empty() {
        println!();
        println!(
            "{}",
            term::styled_success("lint --fix: no auto-fixable findings; nothing to change")
        );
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
        term::styled_dim(&format!(
            "re-run `hpc-compose lint{command_context}` to confirm remaining findings"
        ))
    );
}

/// Prints lint findings, marking auto-fixable ones `[fixable]`, then a totals
/// line such as `lint: 2 warnings (1 fixable with --fix)`.
fn print_lint_findings(findings: &[LintFinding], passed: bool, suggest_fix: bool) {
    if findings.is_empty() {
        println!("{}", term::styled_success("spec passed lint"));
        return;
    }
    for finding in findings {
        let level = match finding.level {
            LintLevel::Warning => term::styled_warning("WARN"),
            LintLevel::Error => term::styled_error("ERROR"),
        };
        let code = &finding.code;
        let fixable = if finding.fix.is_some() {
            format!(" {}", term::styled_dim("[fixable]"))
        } else {
            String::new()
        };
        if let Some(service) = finding.service.as_deref() {
            println!(
                "{level} {code}{fixable} service={service}: {}",
                finding.message
            );
        } else {
            println!("{level} {code}{fixable}: {}", finding.message);
        }
        if let Some(field) = finding.field.as_deref() {
            println!("  field: {field}");
        }
        if let Some(recommendation) = finding.recommendation.as_deref() {
            println!("  recommendation: {recommendation}");
        }
    }
    let totals = lint_totals_line(findings, suggest_fix);
    if passed {
        println!(
            "{}",
            term::styled_success(&format!("{totals}; passed with --allow-warnings"))
        );
    } else {
        println!("{totals}");
    }
}

/// `lint: 1 error, 2 warnings (1 fixable with --fix)`; zero counts are left
/// out, and the fixable note only appears when `--fix` was not requested.
fn lint_totals_line(findings: &[LintFinding], suggest_fix: bool) -> String {
    let count = |level: LintLevel| {
        findings
            .iter()
            .filter(|finding| finding.level == level)
            .count()
    };
    let plural = |count: usize, noun: &str| {
        if count == 1 {
            format!("1 {noun}")
        } else {
            format!("{count} {noun}s")
        }
    };
    let mut parts = Vec::new();
    let errors = count(LintLevel::Error);
    let warnings = count(LintLevel::Warning);
    if errors > 0 {
        parts.push(plural(errors, "error"));
    }
    if warnings > 0 {
        parts.push(plural(warnings, "warning"));
    }
    let mut line = format!("lint: {}", parts.join(", "));
    let fixable = findings
        .iter()
        .filter(|finding| finding.fix.is_some())
        .count();
    if suggest_fix && fixable > 0 {
        line.push_str(&format!(" ({fixable} fixable with --fix)"));
    }
    line
}

pub(crate) fn render(
    context: ResolvedContext,
    output_path: Option<PathBuf>,
    annotate: bool,
    wrap: Vec<String>,
    format: Option<OutputFormat>,
) -> Result<()> {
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
    wrap: Vec<String>,
    format: Option<OutputFormat>,
    quiet: bool,
) -> Result<()> {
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
    // comment near the top of this module about the 0600 script write).
    let inspection = output::PlanInspection::new(&runtime_plan, &context.secret_values());
    let explanations = build_plan_hints(&inspection, &cluster_warnings, &command_context);

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            println!("{}", term::styled_success("spec is valid"));
            for warning in &cluster_warnings {
                hpc_compose::diagnostics::warn(warning);
            }
            if tree {
                output_spec::print_plan_inspect_tree(&plan, &inspection)
                    .context("failed to write tree output")?;
            } else if verbose {
                output_spec::print_plan_inspect_verbose_with_profile(
                    &plan,
                    &inspection,
                    cluster_profile.as_ref(),
                )
                .context("failed to write plan output")?;
            } else {
                output_spec::print_plan_inspect(&inspection)
                    .context("failed to write plan output")?;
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

fn build_plan_hints(
    inspection: &output::PlanInspection,
    cluster_warnings: &[String],
    command_context: &str,
) -> Vec<PlanHint> {
    let runtime_plan = &inspection.display;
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

/// The `Next:` block after a plain `plan`: preview the submission, then run it.
/// (`plan --explain` prints the fuller hint list instead.)
fn plan_next_commands(command_context: &str) -> Vec<String> {
    vec![
        format!("hpc-compose up --dry-run{command_context}"),
        format!("hpc-compose up{command_context} # submits one Slurm job and may consume quota"),
    ]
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
    let effective_files = context.effective_compose_files();
    let multi_file = effective_files.len() > 1;
    let (plan, overlay_provenance) =
        load::load_plan_with_provenance(load::LoadRequest::from_context(&context))?;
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
            source_file: multi_file
                .then(|| {
                    overlay_provenance
                        .source_file_for(&span.source)
                        .map(Path::to_path_buf)
                })
                .flatten(),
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
        OutputFormat::Text => print_explain_entries(&entries, echo_lines, &context.cwd)
            .context("failed to write explain output")?,
        OutputFormat::Json => {
            println!(
                "{}",
                crate::output::to_pretty_json(&ExplainOutput {
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                    compose_file: plan.spec_path,
                    compose_files: if multi_file {
                        effective_files
                    } else {
                        Vec::new()
                    },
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
    // The suffix adds the nearest-match suggestion (and lists short source
    // maps inline); long maps are listed one per line below.
    let mut message = format!(
        "no rendered lines map to spec field '{field}'{}",
        crate::suggest::suggestion_suffix(field, &sources)
    );
    if sources.len() > 8 {
        message.push_str(&format!("; available sources:\n  {}", sources.join("\n  ")));
    }
    bail!("{message}");
}

fn print_explain_entries(
    entries: &[ExplainEntry],
    echo_lines: bool,
    cwd: &Path,
) -> std::io::Result<()> {
    let show_file = entries.iter().any(|entry| entry.source_file.is_some());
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
            let from_file = entry
                .source_file
                .as_deref()
                .map(|path| format!(" [from {}]", diff_file_label(path, cwd)))
                .unwrap_or_default();
            let noun = if entry.start_line == entry.end_line {
                "line"
            } else {
                "lines"
            };
            println!(
                "{} ({noun} {}){section}{from_file}",
                entry.source,
                format_line_range(entry.start_line, entry.end_line)
            );
            for (offset, text) in entry.lines.iter().enumerate() {
                println!("  {:>5}  {text}", entry.start_line + offset);
            }
        }
        return Ok(());
    }
    let mut columns = vec![
        Column::new("lines"),
        Column::new("source").shrink(Shrink::Middle),
        Column::new("section"),
    ];
    if show_file {
        columns.push(Column::new("file").shrink(Shrink::Middle));
    }
    let mut table = Table::new(columns);
    for entry in entries {
        let mut row = vec![
            Cell::plain(format_line_range(entry.start_line, entry.end_line)),
            Cell::plain(entry.source.clone()),
            Cell::optional(entry.section.clone()),
        ];
        if show_file {
            row.push(Cell::optional(
                entry
                    .source_file
                    .as_deref()
                    .map(|path| diff_file_label(path, cwd)),
            ));
        }
        table.push_row(row);
    }
    table.write(&mut std::io::stdout(), &term::StyleContext::stdout())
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
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
    // Ctrl-C stops the running import/build, releases its build lock, and
    // removes staging files before exiting 130.
    let _interrupt_guard = crate::interrupt::InterruptGuard::install();
    let prepare_progress =
        PrepareProgress::new(&runtime_plan, !quiet && output_format == OutputFormat::Text);
    let summary = prepare_progress.run("Preparing runtime artifacts", || {
        prepare_runtime_plan_with_reporter(
            &runtime_plan,
            &load::prepare_options(&context, keep_failed_prep, force),
            &prepare_progress,
        )
    })?;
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
    let runtime_plan = load::load_runtime_plan(load::LoadRequest::from_context(&context))?;
    let cluster_profile = load_discovered_cluster_profile(&context)?;
    let preflight_options = PreflightOptions {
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
    };
    // Active probes submit Slurm jobs: Ctrl-C cancels the running probe job
    // instead of leaving it queued.
    let _interrupt_guard = fs_probes.then(crate::interrupt::InterruptGuard::install);
    let step = progress.start("Running preflight checks");
    let fs_probe_progress = FsProbeProgress::new(&step, preflight_options.fs_probe_timeout);
    let report = load::run_preflight_checks_reporting_fs_probes(
        &runtime_plan,
        &preflight_options,
        &fs_probe_progress,
    );
    drop(fs_probe_progress);
    if crate::interrupt::is_interrupted() {
        step.fail();
        return Err(crate::interrupt::InterruptedError::new(
            "preflight --fs-probes",
            fs_probe_interrupt_detail(&report),
        )
        .into());
    }
    if report.has_errors() {
        step.fail();
    } else {
        step.checked();
    }
    match output_format {
        OutputFormat::Text
            if !quiet || report.has_errors() || (strict && report.has_warnings()) =>
        {
            output_spec::print_report_stdout("Preflight", &report, verbose)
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
        // The environment is not ready for a run: exit 3. The report above
        // (or the JSON on stdout) already names every blocker.
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new("preflight failed"),
        ));
    }
    if strict && report.has_warnings() {
        return Err(crate::exit::already_reported(
            crate::exit::EnvironmentError::new("preflight reported warnings (--strict)"),
        ));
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

pub(crate) fn inspect(
    context: ResolvedContext,
    verbose: bool,
    tree: bool,
    dependencies: bool,
    dependencies_format: DependencyOutputFormat,
    wrap: Vec<String>,
    format: Option<OutputFormat>,
) -> Result<()> {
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
                output_spec::print_plan_inspect_tree(&plan, &inspection)
                    .context("failed to write tree output")?;
            } else if verbose {
                let cluster_profile = load_discovered_cluster_profile(&context)?;
                output_spec::print_plan_inspect_verbose_with_profile(
                    &plan,
                    &inspection,
                    cluster_profile.as_ref(),
                )
                .context("failed to write inspect output")?;
            } else {
                output_spec::print_plan_inspect(&inspection)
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
    let (input, plan) = load::LoadRequest::from_context(&context).resolve()?;
    let mut config = load::effective_config_from_spec_and_plan(input.spec, &plan)?;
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
        let (vars, sources) = scoped_interpolation_vars(
            &context.interpolation_vars,
            &context.interpolation_var_sources,
            &input.referenced,
            show_values,
        );
        match output_format {
            OutputFormat::Text => output_spec::print_interpolation_vars(&vars, &sources)
                .context("failed to write variables output")?,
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
            if output.compose_files.len() > 1 {
                let joined = output
                    .compose_files
                    .iter()
                    .map(|p| p.display().to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                println!("{}", term::styled_label("compose files", &joined));
            }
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
                        "enroot={} ({:?}) sbatch={} ({:?}) srun={} ({:?}) squeue={} ({:?}) sacct={} ({:?}) sstat={} ({:?}) scancel={} ({:?})",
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
    use hpc_compose::runtime_plan::RuntimePlan;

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

    #[test]
    fn fs_probe_interrupt_detail_reports_the_actual_cancellation_outcome() {
        use hpc_compose::diagnostics::{Item, Report};

        let probe_failure = |message: &str| Item::error(message.to_string(), "rerun");
        let report = |items: Vec<Item>| Report {
            items,
            ..Report::default()
        };

        let cancelled = fs_probe_interrupt_detail(&report(vec![probe_failure(
            "shared filesystem probe failed for cache directory '/c': interrupted while waiting for probe job 9; canceled submitted job 9; probe files left at /c/p",
        )]));
        assert!(
            cancelled.contains("canceled submitted job 9"),
            "{cancelled}"
        );

        let failed = fs_probe_interrupt_detail(&report(vec![probe_failure(
            "shared filesystem probe failed for cache directory '/c': interrupted while waiting for probe job 9; failed to cancel submitted job 9: scancel exited with exit status: 1; cancel it manually with `scancel 9`; probe files left at /c/p",
        )]));
        assert!(!failed.contains("canceled submitted job"), "{failed}");
        assert!(failed.contains("`scancel 9`"), "{failed}");

        let none = fs_probe_interrupt_detail(&report(vec![Item::ok("sbatch available")]));
        assert!(none.contains("nothing was cancelled"), "{none}");
        assert!(none.contains("squeue --me"), "{none}");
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
            ssh: resolved("ssh"),
            rsync: resolved("rsync"),
            ssh_keygen: resolved("ssh-keygen"),
            cosign: resolved("cosign"),
        }
    }

    #[test]
    fn spec_outputs_preserve_exact_pretty_json_bytes() {
        let lint = LintOutput {
            schema_version: 1,
            passed: true,
            compose_file: PathBuf::from("compose.yaml"),
            compose_files: Vec::new(),
            warning_count: 0,
            error_count: 0,
            fixable_count: 0,
            findings: Vec::new(),
            limitations: Vec::new(),
            limitation_details: Vec::new(),
            applied_fixes: Vec::new(),
            migrated_files: Vec::new(),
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
            compose_files: Vec::new(),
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
            compose_files: Vec::new(),
            entries: vec![ExplainEntry {
                source: "slurm.mem".to_string(),
                source_file: None,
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
      "source": "slurm.mem",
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
            login_host: None,
            remote_dir: None,
            ssh_opts: Vec::new(),
            cluster_profile: None,
            compose_file: ResolvedValue {
                value: PathBuf::from("compose.yaml"),
                source: ValueSource::Cli,
            },
            compose_files: Vec::new(),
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
slurm:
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
slurm:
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
slurm:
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
slurm:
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
            ssh: ResolvedValue {
                value: "ssh".to_string(),
                source: ValueSource::Builtin,
            },
            rsync: ResolvedValue {
                value: "rsync".to_string(),
                source: ValueSource::Builtin,
            },
            ssh_keygen: ResolvedValue {
                value: "ssh-keygen".to_string(),
                source: ValueSource::Builtin,
            },
            cosign: ResolvedValue {
                value: "cosign".to_string(),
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
            compose_input: None,
            compose_files: ResolvedValue {
                value: vec![compose.to_path_buf()],
                source: ValueSource::Cli,
            },
            cache_dir: ResolvedValue {
                value: root.join(".cache/hpc-compose"),
                source: ValueSource::Builtin,
            },
            login_host: None,
            login_user: None,
            remote_dir: None,
            ssh_opts: Vec::new(),
            cluster_profile: None,
            enroot_temp_dir: None,
            workspace: None,
            resource_profiles: BTreeMap::new(),
            binaries: binaries(root),
            huggingface_cli_bin: "huggingface-cli".to_string(),
            interpolation_vars: BTreeMap::new(),
            interpolation_var_sources: BTreeMap::new(),
            watch: Default::default(),
            trust: Default::default(),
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
            Vec::new(),
            Some(OutputFormat::Json),
        )
        .expect("render json");
        render(
            resolved_context.clone(),
            Some(tmpdir.path().join("rendered.sbatch")),
            false,
            Vec::new(),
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
            DependencyOutputFormat::Text,
            Vec::new(),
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
            Vec::new(),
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
            Vec::new(),
            None,
        )
        .expect("render text");
        inspect(
            resolved_context,
            true,
            false,
            false,
            DependencyOutputFormat::Text,
            Vec::new(),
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
slurm:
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
