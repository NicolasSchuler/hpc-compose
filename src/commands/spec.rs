use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use hpc_compose::cli::{DependencyOutputFormat, OutputFormat, SchemaKind};
use hpc_compose::context::{ResolvedContext, ResolvedValue, ValueSource};
use hpc_compose::job::repository::{jobs_dir_for, metadata_root_for};
use hpc_compose::lint::{LintFinding, LintLevel};
use hpc_compose::lint_fix::{self, AppliedFix, MigratedFileSummary};
use hpc_compose::planner::ImageSource;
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

/// Clears auto-fix metadata on multi-file `-f` stacks where `lint --fix`
/// cannot rewrite a single leaf file safely.
fn clear_multi_file_fix_metadata(findings: &mut [LintFinding]) {
    for finding in findings {
        if finding.fix.take().is_some()
            && let Some(rec) = finding.recommendation.as_mut()
        {
            let note = "Run `lint --fix` on the owning base or overlay file directly.";
            if let Some(prefix) =
                rec.strip_suffix(" `lint --fix` writes the current default for you.")
            {
                *rec = format!("{prefix} {note}");
            } else if !rec.contains("owning base or overlay file") {
                rec.push(' ');
                rec.push_str(note);
            }
        }
    }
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
    let (planned_fixes, mut fixable_indices) = if effective_files.len() > 1 {
        clear_multi_file_fix_metadata(&mut findings);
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

fn backup_path_for_v1_migration(path: &Path) -> PathBuf {
    let mut bak_os = path.as_os_str().to_os_string();
    bak_os.push(".v1.bak");
    PathBuf::from(bak_os)
}

fn rollback_migration_writes(written_files: &[(&Path, &str)], created_backups: &[PathBuf]) {
    for &(path, original) in written_files.iter().rev() {
        let _ = crate::secure_io::write_atomic_preserving_mode(path, original.as_bytes(), false);
    }
    for backup in created_backups.iter().rev() {
        let _ = std::fs::remove_file(backup);
    }
}

/// Applies planned v1 -> v2 migration writes atomically across all changed
/// files, re-verifying original bytes before writing, creating `.v1.bak`
/// backups exclusively matching the source file's mode, and rolling back all
/// prior writes if any file fails.
fn apply_migration_writes(
    planned_writes: &[(PathBuf, String, lint_fix::MigrationOutcome)],
) -> Result<Vec<Option<PathBuf>>> {
    // Re-verify every changed file on disk matches the bytes we planned from.
    for (path, original, outcome) in planned_writes {
        if !outcome.changed {
            continue;
        }
        let current = std::fs::read(path).with_context(|| {
            format!(
                "failed to re-read {} before applying lint --migrate",
                path.display()
            )
        })?;
        if current != original.as_bytes() {
            bail!(
                "{} changed on disk while planning lint --migrate; aborting without modifying files",
                path.display()
            );
        }
    }

    let mut written_files: Vec<(&Path, &str)> = Vec::new();
    let mut created_backups: Vec<PathBuf> = Vec::new();
    let mut backups_by_file: Vec<Option<PathBuf>> = Vec::with_capacity(planned_writes.len());

    for (path, original, outcome) in planned_writes {
        if !outcome.changed {
            backups_by_file.push(None);
            continue;
        }
        let backup_path = if outcome.lost_comments_or_anchors {
            let backup_path = backup_path_for_v1_migration(path);
            if let Err(err) = crate::secure_io::write_new_file_matching_source_mode(
                path.as_path(),
                backup_path.as_path(),
                original.as_bytes(),
            ) {
                rollback_migration_writes(&written_files, &created_backups);
                if err.kind() == std::io::ErrorKind::AlreadyExists {
                    bail!(
                        "refusing to overwrite existing v1 backup {} before lossy migration; move or remove it and retry",
                        backup_path.display()
                    );
                }
                return Err(err).with_context(|| {
                    format!(
                        "failed to write v1 backup before lossy migration to {}",
                        backup_path.display()
                    )
                });
            }
            created_backups.push(backup_path.clone());
            Some(backup_path)
        } else {
            None
        };

        if let Err(err) =
            crate::secure_io::write_atomic_preserving_mode(path, outcome.text.as_bytes(), false)
        {
            rollback_migration_writes(&written_files, &created_backups);
            return Err(err)
                .with_context(|| format!("failed to write migrated spec to {}", path.display()));
        }
        written_files.push((path.as_path(), original.as_str()));
        backups_by_file.push(backup_path);
    }

    Ok(backups_by_file)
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
    let mut planned_writes = Vec::new();
    for path in &files {
        let original = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read compose file {}", path.display()))?;
        let outcome = lint_fix::migrate_v1_yaml_text_detailed(&original)
            .with_context(|| format!("failed to migrate {}", path.display()))?;
        if outcome.changed {
            verify_migrated_sbatch_equivalence(path, &original, &outcome.text, context)?;
        }
        planned_writes.push((path.clone(), original, outcome));
    }

    let backups_by_file = if dry_run {
        vec![None; planned_writes.len()]
    } else {
        apply_migration_writes(&planned_writes)?
    };

    let style = term::StyleContext::stdout();
    let mut summaries = Vec::with_capacity(planned_writes.len());
    for ((path, original, outcome), backup_path) in planned_writes.iter().zip(backups_by_file) {
        let diff = if outcome.changed {
            let label = crate::path_util::relative_display_path(path, &context.cwd);
            Some(output_spec::unified_diff(
                original,
                &outcome.text,
                &label,
                &style,
            ))
        } else {
            None
        };
        let mut notes = outcome.notes.clone();
        if let Some(backup_path) = backup_path {
            notes.push(format!(
                "wrote original v1 backup to {} because non-header comments or anchors could not be preserved",
                backup_path.display()
            ));
        }
        summaries.push(MigratedFileSummary {
            path: path.clone(),
            changed: outcome.changed,
            diff,
            notes,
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
fn lint_totals_line(findings: &[LintFinding], fixable: usize, suggest_fix: bool) -> String {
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

fn is_docker_hub_remote(remote: &str) -> bool {
    let host = crate::domain::registry_host_for_remote(remote);
    host.eq_ignore_ascii_case("docker.io")
        || host.eq_ignore_ascii_case("index.docker.io")
        || host.eq_ignore_ascii_case("registry-1.docker.io")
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
    let default_flags: Vec<bool> = selected
        .iter()
        .map(|span| {
            span.source.starts_with("slurm.")
                && overlay_provenance.source_file_for(&span.source).is_none()
        })
        .collect();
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
        OutputFormat::Text => print_explain_entries(
            &entries,
            &default_flags,
            echo_lines,
            &context.cwd,
            script_lines.len(),
        )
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
    default_flags: &[bool],
    echo_lines: bool,
    cwd: &Path,
    total_lines: usize,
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
                .map(|path| {
                    format!(
                        " [from {}]",
                        crate::path_util::relative_display_path(path, cwd)
                    )
                })
                .unwrap_or_default();
            let default_tag = if default_flags.get(index).copied().unwrap_or(false) {
                " (default)"
            } else {
                ""
            };
            let noun = if entry.start_line == entry.end_line {
                "line"
            } else {
                "lines"
            };
            println!(
                "{}{default_tag} ({noun} {}){section}{from_file}",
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
    let style = term::StyleContext::stdout();
    let mut table = Table::new(columns);
    let mut prev_end = 0_usize;
    let mut mapped_lines = std::collections::BTreeSet::new();
    for (index, entry) in entries.iter().enumerate() {
        // Surface large unmapped spans as the generated runtime supervisor so
        // readers see why the rendered script is longer than their spec (`CLI-34`).
        if prev_end > 0 && entry.start_line > prev_end + 50 {
            let gap_start = prev_end + 1;
            let gap_end = entry.start_line - 1;
            let mut gap_row = vec![
                Cell::muted(format_line_range(gap_start, gap_end)),
                Cell::muted("hpc-compose runtime supervisor (not from your spec)"),
                Cell::muted("runtime supervisor"),
            ];
            if show_file {
                gap_row.push(Cell::muted("—"));
            }
            table.push_row(gap_row);
        }
        for line_no in entry.start_line..=entry.end_line {
            mapped_lines.insert(line_no);
        }
        prev_end = prev_end.max(entry.end_line);
        let source_cell = if default_flags.get(index).copied().unwrap_or(false) {
            Cell::plain(format!("{} (default)", entry.source))
        } else {
            Cell::plain(entry.source.clone())
        };
        let mut row = vec![
            Cell::plain(format_line_range(entry.start_line, entry.end_line)),
            source_cell,
            Cell::optional(entry.section.clone()),
        ];
        if show_file {
            row.push(Cell::optional(
                entry
                    .source_file
                    .as_deref()
                    .map(|path| crate::path_util::relative_display_path(path, cwd)),
            ));
        }
        table.push_row(row);
    }
    let mut stdout = std::io::stdout();
    table.write(&mut stdout, &style)?;
    if total_lines > 0 {
        writeln!(
            stdout,
            "{}",
            style.muted(&format!(
                "note: your spec maps {} of {} lines (#SBATCH header + service launchers); remaining lines are the generated runtime supervisor (use 'hpc-compose explain --field <field>' to inspect specific lines)",
                mapped_lines.len(),
                total_lines
            ))
        )?;
    }
    Ok(())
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
    let prepare_opts = load::prepare_options(&context, keep_failed_prep, force, false);
    let prepare_progress = PrepareProgress::new(
        &runtime_plan,
        !quiet && output_format == OutputFormat::Text,
        prepare_opts.effective_verbose(),
    );
    let summary = prepare_progress.run("Preparing runtime artifacts", || {
        prepare_runtime_plan_with_reporter(&runtime_plan, &prepare_opts, &prepare_progress)
    })?;
    match output_format {
        OutputFormat::Text if !quiet => {
            if output_spec::print_prepare_summary(&summary) == 0 {
                println!(
                    "{}",
                    hpc_compose::term::StyleContext::stdout()
                        .muted("No container images to prepare for this runtime.")
                );
            }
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
    let preflight_options =
        load::preflight_options(&context, true, false, fs_probes, cluster_profile);
    // Active probes submit Slurm jobs: Ctrl-C cancels the running probe job
    // instead of leaving it queued.
    let _interrupt_guard = fs_probes.then(crate::interrupt::InterruptGuard::install);
    let step = progress.start("Running preflight checks");
    let fs_probe_progress = FsProbeProgress::new(&step, preflight_options.fs_probe_timeout);
    let report = load::run_preflight_checks_reporting_fs_probes_for_context(
        &runtime_plan,
        &context,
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
        let command_context = output::command_context_args(&context, &context.compose_file.value);
        if crate::platform::is_macos() && context.binaries.sbatch.source == ValueSource::Builtin {
            let login = context
                .login_host
                .as_deref()
                .filter(|host| !host.trim().is_empty())
                .unwrap_or("<login-host>");
            output::print_next_steps(&[
                format!("hpc-compose up --remote={login}{command_context}"),
                format!("hpc-compose plan{command_context}"),
            ]);
        } else {
            output::print_next_steps(&output::ready_to_run_next_commands(None, &command_context));
        }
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
            Err(err) if is_missing_variable_error(&err) => {
                // List all referenced variables, marking required missing ones
                // as `<missing>` while distinguishing optional defaulted
                // variables (`${OPT:-default}`) instead of aborting on the
                // first unset variable.
                let referenced = request.referenced_variables();
                let required_missing = request.missing_required_variables();
                let (vars, text_sources, json_sources) = scoped_interpolation_vars_with_missing(
                    &context.interpolation_vars,
                    &context.interpolation_var_sources,
                    &referenced,
                    &required_missing,
                    show_values,
                );
                match output_format {
                    OutputFormat::Text => {
                        output::print_interpolation_vars_with_labels(&vars, &text_sources)
                            .context("failed to write variables output")?
                    }
                    OutputFormat::Json => {
                        println!(
                            "{}",
                            crate::output::to_pretty_json(&output_spec::InterpolationVarsOutput {
                                schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
                                variables: vars,
                                sources: json_sources,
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

fn format_config_output(
    config: &hpc_compose::spec::EffectiveComposeConfig,
    secret_values: &std::collections::BTreeSet<String>,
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

fn is_missing_variable_error(err: &anyhow::Error) -> bool {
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

fn scoped_interpolation_vars_with_missing(
    vars: &std::collections::BTreeMap<String, String>,
    sources: &std::collections::BTreeMap<String, ValueSource>,
    referenced: &std::collections::BTreeSet<String>,
    required_missing: &std::collections::BTreeSet<String>,
    show_values: bool,
) -> (
    std::collections::BTreeMap<String, String>,
    std::collections::BTreeMap<String, String>,
    std::collections::BTreeMap<String, String>,
) {
    let secret_values = crate::context::secret_value_set(vars, sources);
    let mut scoped_vars = std::collections::BTreeMap::new();
    let mut text_sources = std::collections::BTreeMap::new();
    let mut json_sources = std::collections::BTreeMap::new();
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
                let redacted = crate::redaction::redact_value(
                    key,
                    value,
                    Some(source),
                    &secret_values,
                    show_values,
                );
                scoped_vars.insert(key.clone(), redacted);
                text_sources.insert(key.clone(), output::value_source_label(source).to_string());
                json_sources.insert(key.clone(), format!("{source:?}").to_lowercase());
            }
            None => {
                scoped_vars.insert(key.clone(), "<default>".to_string());
                text_sources.insert(key.clone(), "default".to_string());
                json_sources.insert(key.clone(), "default".to_string());
            }
        }
    }
    (scoped_vars, text_sources, json_sources)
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
            output::print_context_output(&output).context("failed to write context output")?;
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

    #[test]
    fn render_writes_owner_only_script_file_and_reports_missing_parent_dir() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = write_compose(tmpdir.path());
        let resolved_context = context_for(&compose, tmpdir.path());

        let out_path = tmpdir.path().join("rendered.sbatch");
        render(
            resolved_context.clone(),
            Some(out_path.clone()),
            false,
            Vec::new(),
            Some(OutputFormat::Json),
        )
        .expect("render to file");
        let rendered = fs::read_to_string(&out_path).expect("read rendered script");
        assert!(rendered.starts_with("#!/bin/bash"), "{rendered}");
        assert!(rendered.contains("#SBATCH --job-name="), "{rendered}");
        assert_eq!(
            fs::metadata(&out_path)
                .expect("script metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600,
            "rendered scripts must be written owner-only (0600)"
        );

        let render_err = render(
            resolved_context,
            Some(tmpdir.path().join("missing/output/rendered.sbatch")),
            false,
            Vec::new(),
            None,
        )
        .expect_err("render should report write failures");
        assert!(
            render_err
                .to_string()
                .contains("failed to write rendered script"),
            "{render_err:#}"
        );
    }

    #[test]
    fn preflight_strict_rejects_warnings_and_missing_local_image_fails_with_environment_error() {
        // Place the fixture outside `/tmp` so Linux preflight does not flag
        // `slurm.cache_dir` as node-local `/tmp` storage.
        let test_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".tmp/hpc-compose-tests");
        fs::create_dir_all(&test_root).expect("test root");
        let tmpdir = tempfile::Builder::new()
            .prefix("spec-preflight-")
            .tempdir_in(&test_root)
            .expect("tmpdir");

        let compose = write_compose(tmpdir.path());
        let clean_context = context_for(&compose, tmpdir.path());
        preflight(
            clean_context,
            false,
            true,
            false,
            Some(OutputFormat::Json),
            false,
        )
        .expect("clean local spec passes preflight");

        let remote_compose = write_remote_compose(tmpdir.path());
        let strict_warning_context = context_for(&remote_compose, tmpdir.path());
        let strict_warning = preflight(strict_warning_context, true, false, false, None, false)
            .expect_err("warnings fail under --strict");
        assert!(
            strict_warning
                .to_string()
                .contains("preflight reported warnings"),
            "{strict_warning:#}"
        );
        assert_eq!(
            crate::exit::exit_code_for(&strict_warning),
            crate::exit::ExitCode::Environment.code()
        );

        let missing_compose = write_missing_image_compose(tmpdir.path());
        let missing_context = context_for(&missing_compose, tmpdir.path());
        let preflight_err = preflight(missing_context, false, false, false, None, false)
            .expect_err("missing image must block preflight");
        assert!(
            preflight_err.to_string().contains("preflight failed"),
            "{preflight_err:#}"
        );
        assert_eq!(
            crate::exit::exit_code_for(&preflight_err),
            crate::exit::ExitCode::Environment.code()
        );
    }

    #[test]
    fn validate_strict_env_fails_when_missing_var_falls_back_to_default() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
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
        validate(strict_context.clone(), false, true, None)
            .expect("default fallback succeeds without --strict-env");
        let strict_err = validate(strict_context, true, false, Some(OutputFormat::Json))
            .expect_err("strict env must reject fallback consumption");
        assert!(
            strict_err
                .to_string()
                .contains("strict env validation failed"),
            "{strict_err:#}"
        );
        assert_eq!(
            crate::exit::exit_code_for(&strict_err),
            crate::exit::ExitCode::Usage.code()
        );
    }

    #[test]
    fn context_handles_missing_compose_and_optional_paths_without_failing() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let missing = tmpdir.path().join("missing.yaml");
        let missing_context = context_for(&missing, tmpdir.path());
        context(missing_context.clone(), Some(OutputFormat::Json), false)
            .expect("context json tolerates missing compose");
        context(missing_context, None, false).expect("context text tolerates missing compose");

        let context_compose = write_context_compose(tmpdir.path());
        let mut context_with_vars = context_for(&context_compose, tmpdir.path());
        context_with_vars
            .interpolation_vars
            .insert("EXTRA_VAR".into(), "value".into());
        context_with_vars
            .interpolation_var_sources
            .insert("EXTRA_VAR".into(), ValueSource::Profile);
        context(context_with_vars, None, false)
            .expect("context text renders optional paths and variables");
    }

    #[test]
    fn schema_modeline_prints_yaml_language_server_header() {
        schema(None, None, true).expect("schema --modeline succeeds");
        assert!(
            hpc_compose::schema::schema_modeline().starts_with("# yaml-language-server: $schema="),
            "unexpected modeline: {}",
            hpc_compose::schema::schema_modeline()
        );
    }

    #[test]
    fn config_variables_distinguishes_required_missing_from_optional_defaults() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("missing-vars.yaml");
        fs::write(
            &compose,
            r#"
name: vars-demo
services:
  app:
    image: alpine:3.20
    environment:
      SET_ONE: ${SET_ONE}
      MISSING_A: ${MISSING_A}
      MISSING_B: ${MISSING_B:?please set B}
      OPT_DEFAULT: ${OPT_DEFAULT:-fallback}
      OPT_UNSET: ${OPT_UNSET-other}
      BOTH_OPT: ${BOTH:-fallback}
      BOTH_REQ: ${BOTH}
    command: [echo, hi]
"#,
        )
        .expect("write compose");
        let mut resolved_context = context_for(&compose, tmpdir.path());
        resolved_context
            .interpolation_vars
            .insert("SET_ONE".into(), "ok".into());
        resolved_context
            .interpolation_var_sources
            .insert("SET_ONE".into(), ValueSource::ProcessEnv);

        let request = load::LoadRequest::from_context(&resolved_context);
        let err = request.clone().resolve().err().expect("unresolved vars");
        assert!(is_missing_variable_error(&err), "{err:#}");
        let referenced = request.referenced_variables();
        let required_missing = request.missing_required_variables();
        let (vars, text_sources, json_sources) = scoped_interpolation_vars_with_missing(
            &resolved_context.interpolation_vars,
            &resolved_context.interpolation_var_sources,
            &referenced,
            &required_missing,
            false,
        );
        assert_eq!(vars.get("SET_ONE").map(String::as_str), Some("ok"));
        assert_eq!(vars.get("MISSING_A").map(String::as_str), Some("<missing>"));
        assert_eq!(vars.get("MISSING_B").map(String::as_str), Some("<missing>"));
        assert_eq!(vars.get("BOTH").map(String::as_str), Some("<missing>"));
        assert_eq!(
            vars.get("OPT_DEFAULT").map(String::as_str),
            Some("<default>"),
            "optional defaulted variable must not be labeled <missing>"
        );
        assert_eq!(
            vars.get("OPT_UNSET").map(String::as_str),
            Some("<default>"),
            "optional unset-default variable must not be labeled <missing>"
        );
        assert_eq!(
            text_sources.get("MISSING_A").map(String::as_str),
            Some("missing")
        );
        assert_eq!(
            json_sources.get("MISSING_B").map(String::as_str),
            Some("missing")
        );
        assert_eq!(
            text_sources.get("OPT_DEFAULT").map(String::as_str),
            Some("default")
        );
        assert_eq!(
            json_sources.get("OPT_DEFAULT").map(String::as_str),
            Some("default")
        );
    }

    #[test]
    fn lint_fix_dry_run_exits_four_when_unfixable_warnings_remain() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("unfixable.yaml");
        fs::write(
            &compose,
            r#"
slurm:
  time: "00:10:00"
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client_a:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: echo a
  client_b:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: echo b
"#,
        )
        .expect("write compose");
        let resolved_context = context_for(&compose, tmpdir.path());
        let err = lint(
            resolved_context,
            LintOptions {
                strict_env: false,
                allow_warnings: false,
                fix: true,
                migrate: false,
                dry_run: true,
            },
            Some(OutputFormat::Json),
            false,
        )
        .expect_err("lint --fix --dry-run must fail when unfixable warnings remain");
        assert_eq!(
            hpc_compose::exit::exit_code_for(&err),
            4,
            "unfixable warnings under --fix --dry-run must exit 4: {err:#}"
        );
    }

    #[test]
    fn multi_file_lint_skips_leaf_fix_planning_without_false_extends_errors() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let base = tmpdir.path().join("base.yaml");
        let overlay = tmpdir.path().join("overlay.yaml");
        fs::write(
            &base,
            "slurm:\n  time: '00:10:00'\nservices:\n  redis:\n    image: redis:7\n    readiness:\n      type: sleep\n      duration: 1\n",
        )
        .expect("base");
        fs::write(
            &overlay,
            "services:\n  app:\n    image: redis:7\n    depends_on:\n      - redis\n",
        )
        .expect("overlay");

        let ctx = hpc_compose::context::resolve_with_compose_files(
            &hpc_compose::context::ResolveRequest {
                cwd: tmpdir.path().to_path_buf(),
                profile: None,
                settings_file: None,
                compose_file_override: None,
                binary_overrides: Default::default(),
                huggingface_cli_bin: None,
            },
            &[base.clone(), overlay.clone()],
        )
        .expect("resolve multi-file context");

        let (input, plan) = load::LoadRequest::from_context(&ctx)
            .resolve()
            .expect("resolve multi-file plan");
        let runtime_plan = load::analysis_plan(&plan);
        let mut analysis = hpc_compose::lint::analyze_plan_with_raw_spec(
            &plan,
            &runtime_plan,
            Some(&input.raw_spec),
            None,
        );
        assert!(
            analysis.findings.iter().any(|f| f.fix.is_some()),
            "precondition: merged stack has a finding with SuggestedFix"
        );
        clear_multi_file_fix_metadata(&mut analysis.findings);
        assert!(
            analysis.findings.iter().all(|f| f.fix.is_none()),
            "multi-file lint must clear finding.fix"
        );
        assert!(
            analysis.findings.iter().all(|f| {
                f.recommendation
                    .as_deref()
                    .is_none_or(|r| !r.contains("after resolving extends"))
            }),
            "multi-file lint must not emit false extends errors: {:?}",
            analysis.findings
        );
        assert!(
            analysis.findings.iter().any(|f| {
                f.recommendation
                    .as_deref()
                    .is_some_and(|r| r.contains("owning base or overlay file"))
            }),
            "multi-file lint should point users to the owning file: {:?}",
            analysis.findings
        );

        // Multi-file lint with --allow-warnings must also run end-to-end cleanly.
        lint(
            ctx,
            LintOptions {
                strict_env: false,
                allow_warnings: true,
                fix: false,
                migrate: false,
                dry_run: false,
            },
            Some(OutputFormat::Json),
            false,
        )
        .expect("multi-file lint succeeds");
    }

    #[cfg(unix)]
    #[test]
    fn apply_migration_writes_checks_unchanged_preserves_mode_and_rolls_back_on_failure() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let first = tmpdir.path().join("first.yaml");
        let second = tmpdir.path().join("second.yaml");
        let orig_first = "version: \"1\"\nx-slurm:\n  # comment\n  time: \"00:10:00\"\n";
        let orig_second = "version: \"1\"\nx-slurm:\n  # comment 2\n  time: \"00:15:00\"\n";
        fs::write(&first, orig_first).expect("write first");
        fs::write(&second, orig_second).expect("write second");
        fs::set_permissions(&first, fs::Permissions::from_mode(0o600)).expect("chmod first");

        // 1. Mid-flight disk change aborts before modifying any file.
        let planned_stale = vec![(
            first.clone(),
            "stale-bytes".to_string(),
            lint_fix::MigrationOutcome {
                text: "version: \"2\"\n".to_string(),
                changed: true,
                lost_comments_or_anchors: false,
                notes: Vec::new(),
            },
        )];
        let err = apply_migration_writes(&planned_stale)
            .expect_err("changed file on disk must abort migration");
        assert!(err.to_string().contains("changed on disk"), "{err:#}");
        assert_eq!(fs::read_to_string(&first).unwrap(), orig_first);

        // 2. Pre-existing `.v1.bak` on second file refuses to clobber and rolls
        //    back first file + removes first file's newly created `.v1.bak`.
        let second_bak = backup_path_for_v1_migration(&second);
        fs::write(&second_bak, "precious-existing-backup").expect("write existing bak");
        let planned_pair = vec![
            (
                first.clone(),
                orig_first.to_string(),
                lint_fix::MigrationOutcome {
                    text: "version: \"2\"\nslurm:\n  time: \"00:10:00\"\n".to_string(),
                    changed: true,
                    lost_comments_or_anchors: true,
                    notes: Vec::new(),
                },
            ),
            (
                second.clone(),
                orig_second.to_string(),
                lint_fix::MigrationOutcome {
                    text: "version: \"2\"\nslurm:\n  time: \"00:15:00\"\n".to_string(),
                    changed: true,
                    lost_comments_or_anchors: true,
                    notes: Vec::new(),
                },
            ),
        ];
        let err = apply_migration_writes(&planned_pair)
            .expect_err("pre-existing .v1.bak must not be overwritten");
        assert!(
            err.to_string()
                .contains("refusing to overwrite existing v1 backup"),
            "{err:#}"
        );
        assert_eq!(
            fs::read_to_string(&first).unwrap(),
            orig_first,
            "first file must be rolled back to original contents"
        );
        assert!(
            !backup_path_for_v1_migration(&first).exists(),
            "newly created backup for rolled-back first file must be removed"
        );
        assert_eq!(
            fs::read_to_string(&second_bak).unwrap(),
            "precious-existing-backup",
            "pre-existing .v1.bak must stay untouched"
        );

        // 3. Removing conflicting backup lets migration succeed and keeps 0600 on `.v1.bak`.
        fs::remove_file(&second_bak).expect("remove existing bak");
        let backups = apply_migration_writes(&planned_pair).expect("migration succeeds");
        let first_bak = backups[0].as_ref().expect("first backup path");
        let bak_mode = fs::metadata(first_bak)
            .expect("bak meta")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(
            bak_mode, 0o600,
            "backup of 0600 compose file must keep 0600 mode"
        );
    }

    #[test]
    fn prepare_and_inspect_accept_local_image_spec() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = write_compose(tmpdir.path());
        let resolved_context = context_for(&compose, tmpdir.path());
        prepare(
            resolved_context.clone(),
            false,
            true,
            Some(OutputFormat::Json),
            false,
        )
        .expect("prepare json");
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
    }

    #[test]
    fn build_plan_hints_covers_every_warning_info_and_next_branch() {
        use hpc_compose::planner::{ExecutionSpec, PreparedImageSpec, ServicePlacement};
        use hpc_compose::runtime_plan::RuntimeService;
        use hpc_compose::spec::{
            ArtifactsConfig, DependencyCondition, ReadinessSpec, ServiceDependency,
            ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig, SpecDuration,
        };

        let make_svc = |name: &str,
                        source: ImageSource,
                        runtime_image: PathBuf,
                        prepare: Option<PreparedImageSpec>| RuntimeService {
            read_only: false,
            name: name.into(),
            runtime_image,
            execution: ExecutionSpec::Shell("echo hi".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare,
            source,
        };

        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("/tmp"));
        let home_cache = home.join(".cache/hpc-compose-test-hints");

        // Case 1: unambiguous complete_on driver + home-local cache + resume + artifacts
        //         + CacheMiss + force_rebuild + Docker Hub remote image + cluster warning
        let mut server = make_svc(
            "api",
            ImageSource::Remote("docker.io/library/python:3.12".into()),
            home_cache.join("api.sqsh"),
            Some(PreparedImageSpec {
                commands: vec!["pip install flask".into()],
                env: Vec::new(),
                mounts: vec!["/data:/data".into()],
                root: false,
                force_rebuild: true,
            }),
        );
        server.readiness = Some(ReadinessSpec::Tcp {
            host: None,
            port: 8000,
            timeout: Some(SpecDuration(30)),
        });

        let mut client = make_svc(
            "bench",
            ImageSource::Remote("alpine:3.19".into()),
            home_cache.join("bench.sqsh"),
            None,
        );
        client.depends_on.push(ServiceDependency {
            name: "api".into(),
            condition: DependencyCondition::ServiceHealthy,
            implicit: false,
        });

        let mut slurm = SlurmConfig {
            resume: Some(hpc_compose::spec::ResumeConfig {
                path: "/scratch/resume".into(),
            }),
            artifacts: Some(ArtifactsConfig {
                paths: vec!["out/**".into()],
                ..ArtifactsConfig::default()
            }),
            ..SlurmConfig::default()
        };
        slurm.cache_dir = Some(home_cache.display().to_string());

        let plan = RuntimePlan {
            name: "hints-demo".into(),
            cache_dir: home_cache.clone(),
            runtime: crate::spec::RuntimeConfig::default(),
            slurm,
            ordered_services: vec![server.clone(), client.clone()],
        };
        let inspection = output::PlanInspection::new(&plan, &std::collections::BTreeSet::new());
        let hints = build_plan_hints(
            &inspection,
            &["partition gpu not found".to_string()],
            " -f compose.yaml",
            Some("my-ws"),
        );

        let messages: Vec<&str> = hints.iter().map(|h| h.message.as_str()).collect();
        assert!(
            messages
                .iter()
                .any(|m| m.contains("cluster profile warning: partition gpu not found")),
            "{messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.contains("Add `slurm.complete_on: bench`")),
            "{messages:?}"
        );
        assert!(
            messages.iter().any(|m| m.contains("resume is configured")),
            "{messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.contains("artifact collection is configured")),
            "{messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.contains("missing or uncommitted runtime artifact")),
            "{messages:?}"
        );
        assert!(
            messages
                .iter()
                .any(|m| m.contains("rebuilds on prepare because prepare.mounts are present")),
            "{messages:?}"
        );
        assert!(
            messages.iter().any(|m| m.contains("pulls from Docker Hub")),
            "{messages:?}"
        );
        assert!(
            hints.iter().any(|h| h.level == "next"),
            "expected a next hint: {hints:?}"
        );
        if std::env::var_os("HOME").is_some() {
            assert!(
                cache_looks_home_local(&home_cache),
                "expected home-local cache detection"
            );
        }

        // Case 2: ambiguous complete_on (two client sinks depending on server)
        let mut client2 = client.clone();
        client2.name = "eval".into();
        let plan_ambiguous = RuntimePlan {
            ordered_services: vec![server, client, client2],
            ..plan
        };
        let insp_amb =
            output::PlanInspection::new(&plan_ambiguous, &std::collections::BTreeSet::new());
        let amb_hints = build_plan_hints(&insp_amb, &[], "", None);
        assert!(
            amb_hints
                .iter()
                .any(|h| h.message.contains("listing the driving client service(s)")),
            "{amb_hints:?}"
        );

        // Exercise print_plan_hints on empty and populated slices
        print_plan_hints(&[]);
        print_plan_hints(&hints);
    }

    #[test]
    fn resolve_enroot_temp_display_tracks_all_precedence_layers() {
        let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
        let env_key = hpc_compose::prepare::ENROOT_TEMP_DIR_ENV;
        let saved = std::env::var_os(env_key);
        let cache_dir = Path::new("/scratch/cache");

        // SAFETY: serialized via env_lock() for test-only env mutation.
        unsafe {
            std::env::set_var(env_key, "/env/tmp");
        }
        let from_env = resolve_enroot_temp_display(Some("/spec/tmp"), Some("/cfg/tmp"), cache_dir);
        assert_eq!(from_env.source, ValueSource::ProcessEnv);
        assert_eq!(from_env.value, PathBuf::from("/env/tmp"));

        unsafe {
            std::env::set_var(env_key, "   ");
        }
        let from_spec = resolve_enroot_temp_display(Some("/spec/tmp"), Some("/cfg/tmp"), cache_dir);
        assert_eq!(from_spec.source, ValueSource::Compose);
        assert_eq!(from_spec.value, PathBuf::from("/spec/tmp"));

        let from_settings = resolve_enroot_temp_display(Some("  "), Some("/cfg/tmp"), cache_dir);
        assert_eq!(from_settings.source, ValueSource::Defaults);
        assert_eq!(from_settings.value, PathBuf::from("/cfg/tmp"));

        let from_builtin = resolve_enroot_temp_display(None, Some(""), cache_dir);
        assert_eq!(from_builtin.source, ValueSource::Builtin);

        unsafe {
            match saved {
                Some(val) => std::env::set_var(env_key, val),
                None => std::env::remove_var(env_key),
            }
        }
    }

    #[test]
    fn apply_migration_writes_skips_unchanged_files_and_handles_lossless_writes() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let unchanged = tmpdir.path().join("v2.yaml");
        let lossless = tmpdir.path().join("v1.yaml");
        fs::write(&unchanged, "version: \"2\"\n").expect("write v2");
        fs::write(&lossless, "version: \"1\"\n").expect("write v1");

        let planned = vec![
            (
                unchanged.clone(),
                "version: \"2\"\n".to_string(),
                lint_fix::MigrationOutcome {
                    text: "version: \"2\"\n".to_string(),
                    changed: false,
                    lost_comments_or_anchors: false,
                    notes: Vec::new(),
                },
            ),
            (
                lossless.clone(),
                "version: \"1\"\n".to_string(),
                lint_fix::MigrationOutcome {
                    text: "version: \"2\"\n".to_string(),
                    changed: true,
                    lost_comments_or_anchors: false,
                    notes: Vec::new(),
                },
            ),
        ];

        let backups = apply_migration_writes(&planned).expect("lossless migration");
        assert_eq!(backups, vec![None, None]);
        assert!(!backup_path_for_v1_migration(&lossless).exists());
        assert_eq!(fs::read_to_string(&lossless).unwrap(), "version: \"2\"\n");
    }

    #[test]
    fn spec_command_helpers_cover_explain_field_selection_lint_totals_and_multi_file_fix_clearing()
    {
        use crate::findings::SuggestedFix;
        use hpc_compose::lint::{LintFinding, LintLevel};

        // clear_multi_file_fix_metadata
        let mut findings = vec![
            LintFinding {
                code: "HPC001".into(),
                level: LintLevel::Warning,
                service: Some("app".into()),
                field: Some("services.app.depends_on".into()),
                message: "implicit condition".into(),
                recommendation: Some(
                    "Make it explicit. `lint --fix` writes the current default for you.".into(),
                ),
                fix: Some(SuggestedFix::DependsOnCondition {
                    service: "app".into(),
                    dependency: "db".into(),
                    condition: "service_started".into(),
                }),
            },
            LintFinding {
                code: "HPC020".into(),
                level: LintLevel::Error,
                service: None,
                field: None,
                message: "missing complete_on".into(),
                recommendation: Some("Add slurm.complete_on.".into()),
                fix: Some(SuggestedFix::DependsOnCondition {
                    service: "client".into(),
                    dependency: "api".into(),
                    condition: "service_healthy".into(),
                }),
            },
        ];
        clear_multi_file_fix_metadata(&mut findings);
        assert!(findings.iter().all(|f| f.fix.is_none()));
        assert!(
            findings[0]
                .recommendation
                .as_deref()
                .unwrap()
                .contains("owning base or overlay file")
        );
        assert!(
            findings[1]
                .recommendation
                .as_deref()
                .unwrap()
                .contains("owning base or overlay file")
        );

        // lint_totals_line
        assert_eq!(
            lint_totals_line(&findings, 1, true),
            "lint: 1 error, 1 warning (1 fixable with --fix)"
        );
        assert_eq!(
            lint_totals_line(&findings, 2, false),
            "lint: 1 error, 1 warning"
        );

        // format_line_range & relative_display_path
        assert_eq!(format_line_range(5, 5), "5");
        assert_eq!(format_line_range(5, 9), "5-9");
        assert_eq!(
            crate::path_util::relative_display_path(
                Path::new("/a/b/compose.yaml"),
                Path::new("/a/b")
            ),
            "compose.yaml"
        );
        assert_eq!(
            crate::path_util::relative_display_path(
                Path::new("/other/compose.yaml"),
                Path::new("/a/b")
            ),
            "/other/compose.yaml"
        );

        // Docker Hub detection delegates to domain::registry_host_for_remote
        for docker_hub in [
            "docker://ubuntu:24.04",
            "docker://library/ubuntu:24.04",
            "docker://myorg/app:1",
            "docker://docker.io/library/python:3.12",
            "docker://docker.io#library/python:3.12",
            "docker://index.docker.io/library/python:3.12",
            "docker://registry-1.docker.io/library/python:3.12",
            "alpine:3.19",
        ] {
            assert!(
                is_docker_hub_remote(docker_hub),
                "expected Docker Hub host for {docker_hub:?}"
            );
        }
        for other_registry in [
            "docker://ghcr.io/org/app:1",
            "docker://nvcr.io#nvidia/pytorch:24.08",
            "docker://mirror.docker.io.example/app:1",
            "docker://localhost:5000/app:latest",
        ] {
            assert!(
                !is_docker_hub_remote(other_registry),
                "expected non-Docker Hub host for {other_registry:?}"
            );
        }

        // select_spans_for_field: exact, prefix, and >8 available sources error
        let spans: Vec<ProvenanceSpan> = (0..10)
            .map(|i| ProvenanceSpan {
                source: format!("slurm.field_{i}"),
                section: Some("sbatch".into()),
                start_line: i + 1,
                end_line: i + 1,
            })
            .collect();
        let exact = select_spans_for_field(&spans, "slurm.field_1").expect("exact");
        assert_eq!(exact.len(), 1);
        let prefix = select_spans_for_field(&spans, "slurm.field_").expect("prefix");
        assert_eq!(prefix.len(), 10);
        let err = select_spans_for_field(&spans, "slurm.nope").expect_err("unknown field");
        assert!(err.to_string().contains("available sources:"), "{err:#}");

        // print_fix_summary branches
        print_fix_summary(false, false, &[], None, "");
        print_fix_summary(true, true, &[], None, "");
        print_fix_summary(true, false, &[], None, "");
        print_fix_summary(
            true,
            false,
            &[AppliedFix {
                service: "app".into(),
                field: "services.app.depends_on".into(),
                code: "HPC001",
                description: "explicit condition".into(),
            }],
            None,
            " -f compose.yaml",
        );
    }

    #[test]
    fn build_plan_hints_detects_docker_hub_via_registry_host_for_remote() {
        use hpc_compose::planner::{ExecutionSpec, ServicePlacement};
        use hpc_compose::runtime_plan::{RuntimePlan, RuntimeService};
        use hpc_compose::spec::{ServiceFailurePolicy, ServiceSlurmConfig, SlurmConfig};

        let make_remote_svc = |name: &str, remote: &str| RuntimeService {
            read_only: false,
            name: name.into(),
            runtime_image: PathBuf::from(format!("/shared/cache/{name}.sqsh")),
            execution: ExecutionSpec::Shell("echo hi".into()),
            environment: Vec::new(),
            volumes: Vec::new(),
            working_dir: None,
            wrap: None,
            depends_on: Vec::new(),
            readiness: None,
            assertions: None,
            failure_policy: ServiceFailurePolicy::default(),
            placement: ServicePlacement::default(),
            slurm: ServiceSlurmConfig::default(),
            prepare: None,
            source: ImageSource::Remote(remote.into()),
        };

        let plan = RuntimePlan {
            name: "docker-hub-hints".into(),
            cache_dir: PathBuf::from("/shared/cache"),
            runtime: crate::spec::RuntimeConfig::default(),
            slurm: SlurmConfig::default(),
            ordered_services: vec![
                make_remote_svc("ubuntu", "docker://ubuntu:24.04"),
                make_remote_svc("mirror", "docker://mirror.docker.io.example/app:1"),
            ],
        };
        let inspection = output::PlanInspection::new(&plan, &std::collections::BTreeSet::new());
        let hints = build_plan_hints(&inspection, &[], "", None);
        assert!(
            hints
                .iter()
                .any(|h| h.message.contains("service 'ubuntu' pulls from Docker Hub")),
            "expected Docker Hub hint for docker://ubuntu:24.04: {hints:?}"
        );
        assert!(
            hints
                .iter()
                .all(|h| !h.message.contains("service 'mirror' pulls from Docker Hub")),
            "unexpected Docker Hub hint for mirror domain: {hints:?}"
        );
    }

    #[test]
    fn config_command_preserves_enroot_temp_dir_in_yaml_and_json_output() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        fs::write(
            &compose,
            format!(
                r#"
name: enroot-temp-demo
services:
  app:
    image: alpine:3.20
    command: [echo, hi]
slurm:
  cache_dir: {}
  enroot_temp_dir: /tmp/${{USER}}-enroot-scratch
"#,
                tmpdir.path().join("cache").display()
            ),
        )
        .expect("write compose");

        let mut resolved_context = context_for(&compose, tmpdir.path());
        resolved_context
            .interpolation_vars
            .insert("USER".into(), "alice".into());
        resolved_context
            .interpolation_var_sources
            .insert("USER".into(), ValueSource::ProcessEnv);

        let (input, plan) = load::LoadRequest::from_context(&resolved_context)
            .resolve()
            .expect("resolve spec");
        let effective =
            load::effective_config_from_spec_and_plan(input.spec, &plan).expect("effective config");
        let secret_values = resolved_context.secret_values();

        let json_rendered =
            format_config_output(&effective, &secret_values, false, OutputFormat::Json)
                .expect("render config json");
        let json_payload: serde_json::Value =
            serde_json::from_str(&json_rendered).expect("valid config json");
        assert_eq!(
            json_payload["slurm"]["enroot_temp_dir"],
            serde_json::json!("/tmp/alice-enroot-scratch")
        );

        let yaml_rendered =
            format_config_output(&effective, &secret_values, false, OutputFormat::Text)
                .expect("render config yaml");
        let yaml_payload: serde_norway::Value =
            serde_norway::from_str(&yaml_rendered).expect("valid config yaml");
        assert_eq!(
            yaml_payload["slurm"]["enroot_temp_dir"].as_str(),
            Some("/tmp/alice-enroot-scratch")
        );

        // Also execute the full command handler for both output formats.
        config(
            resolved_context.clone(),
            Some(OutputFormat::Json),
            false,
            false,
        )
        .expect("config json command");
        config(resolved_context, Some(OutputFormat::Text), false, false)
            .expect("config text command");
    }
}
