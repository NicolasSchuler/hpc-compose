//! `hpc-compose lint` static analysis, auto-fix application, and reporting.

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::lint::{LintFinding, LintLevel};
use hpc_compose::lint_fix::{self, AppliedFix};
use hpc_compose::term;

use super::check_strict_env;
use super::migrate::lint_migrate;
use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output::spec::LintOutput;
use crate::output::{self, common as output_common, spec as output_spec};

/// Command-line options of `hpc-compose lint`.
pub(crate) struct LintOptions {
    pub(crate) strict_env: bool,
    pub(crate) allow_warnings: bool,
    pub(crate) fix: bool,
    pub(crate) migrate: bool,
    pub(crate) dry_run: bool,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) verbose: bool,
}

pub(crate) fn lint(context: ResolvedContext, options: LintOptions) -> Result<()> {
    let LintOptions {
        strict_env,
        allow_warnings,
        fix,
        migrate,
        dry_run,
        format,
        verbose,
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
    let fix_scope = if effective_files.len() > 1 {
        hpc_compose::lint::LintFixScope::MultiFile
    } else {
        hpc_compose::lint::LintFixScope::SingleFile
    };
    let analysis = hpc_compose::lint::analyze_plan_for_scope(
        &plan,
        &runtime_plan,
        Some(&input.raw_spec),
        cluster_profile.as_ref(),
        fix_scope,
    );
    let mut limitations = analysis.limitations;
    let mut limitation_details = analysis.limitation_details;
    let mut findings = analysis.findings;
    let (planned_fixes, mut fixable_indices) =
        if fix_scope == hpc_compose::lint::LintFixScope::MultiFile {
            (Vec::new(), std::collections::BTreeSet::new())
        } else {
            lint_fix::plan_leaf_fixes(
                &context.compose_file.value,
                &original_text,
                &plan,
                &runtime_plan,
                &context.interpolation_vars,
                &mut findings,
            )?
        };
    let fixable_count = fixable_indices.len();

    let mut displayed_findings = findings;
    let mut applied_fixes: Vec<AppliedFix> = Vec::new();
    let mut dry_run_diff: Option<String> = None;

    if fix && !planned_fixes.is_empty() {
        let (new_text, applied) = lint_fix::apply_fix_actions(&original_text, &planned_fixes)
            .context("lint --fix could not apply a fix safely")?;
        lint_fix::validate_rewrite(
            &context.compose_file.value,
            &new_text,
            &plan,
            &context.interpolation_vars,
        )?;
        applied_fixes = applied;
        if dry_run {
            let file_label =
                crate::path_util::relative_display_path(&context.compose_file.value, &context.cwd);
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
                        let (_, remaining_fixable) = lint_fix::plan_leaf_fixes(
                            &context.compose_file.value,
                            &new_text,
                            &plan2,
                            &runtime_plan2,
                            &context.interpolation_vars,
                            &mut analysis_after.findings,
                        )?;
                        Ok((analysis_after, remaining_fixable))
                    });
            match reload {
                Ok((analysis_after, remaining_fixable)) => {
                    displayed_findings = analysis_after.findings;
                    limitations = analysis_after.limitations;
                    limitation_details = analysis_after.limitation_details;
                    fixable_indices = remaining_fixable;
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
    let dry_run_resolves_blocking = fix
        && dry_run
        && !planned_fixes.is_empty()
        && displayed_findings.iter().enumerate().all(|(idx, finding)| {
            let blocking = finding.level == LintLevel::Error
                || (!allow_warnings && finding.level == LintLevel::Warning);
            !blocking || fixable_indices.contains(&idx)
        });

    match output_common::resolve_output_format(format) {
        OutputFormat::Text => {
            print_lint_findings(&displayed_findings, &fixable_indices, passed, !fix);
            if verbose && !limitations.is_empty() {
                println!(
                    "Limitations: {} of undetermined comparisons, not counted as passed.",
                    if limitations.len() == 1 {
                        "1 category".to_string()
                    } else {
                        format!("{} categories", limitations.len())
                    }
                );
                for limitation in &limitations {
                    println!("- {limitation}");
                }
                for detail in &limitation_details {
                    println!("- {}", detail.render());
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
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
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

    if !passed && !dry_run_resolves_blocking {
        // Lint findings failed the gate: exit 4 so CI can distinguish advisory
        // findings from a spec error (2) or a generic failure (1). The
        // findings are already on stdout, so only the summary line follows.
        return Err(crate::exit::already_reported(
            crate::exit::LintFindingsError::new(warning_count, error_count),
        ));
    }
    Ok(())
}

pub(super) fn print_fix_summary(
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
fn print_lint_findings(
    findings: &[LintFinding],
    fixable_indices: &std::collections::BTreeSet<usize>,
    passed: bool,
    suggest_fix: bool,
) {
    if findings.is_empty() {
        println!("{}", term::styled_success("spec passed lint"));
        return;
    }
    for (index, finding) in findings.iter().enumerate() {
        let level = match finding.level {
            LintLevel::Warning => term::styled_warning("WARN"),
            LintLevel::Error => term::styled_error("ERROR"),
        };
        let code = &finding.code;
        let fixable = if fixable_indices.contains(&index) {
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
    let totals = lint_totals_line(findings, fixable_indices.len(), suggest_fix);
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
pub(super) fn lint_totals_line(
    findings: &[LintFinding],
    fixable: usize,
    suggest_fix: bool,
) -> String {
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
    if suggest_fix && fixable > 0 {
        line.push_str(&format!(" ({fixable} fixable with --fix)"));
    }
    line
}
