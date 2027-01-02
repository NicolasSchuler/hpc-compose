//! `hpc-compose lint --migrate` spec v1-to-v2 upgrade workflow.

use std::path::PathBuf;

use anyhow::{Context, Result};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::lint_fix::{self, MigratedFileSummary};
use hpc_compose::term;

use crate::output::spec::LintOutput;
use crate::output::{common as output_common, spec as output_spec};

pub(super) fn lint_migrate(
    context: &ResolvedContext,
    effective_files: &[PathBuf],
    dry_run: bool,
    format: Option<OutputFormat>,
) -> Result<()> {
    let files = lint_fix::collect_migration_files(effective_files)?;
    let equivalence_ctx = lint_fix::MigrationEquivalenceContext {
        cache_dir: &context.cache_dir.value,
        interpolation_vars: &context.interpolation_vars,
        resource_profiles: &context.resource_profiles,
    };
    let mut planned_writes = Vec::new();
    for path in &files {
        let original = std::fs::read_to_string(path)
            .with_context(|| format!("failed to read compose file {}", path.display()))?;
        let outcome = lint_fix::migrate_v1_yaml_text_detailed(&original)
            .with_context(|| format!("failed to migrate {}", path.display()))?;
        if outcome.changed {
            lint_fix::verify_migrated_sbatch_equivalence(
                path,
                &original,
                &outcome.text,
                &equivalence_ctx,
            )?;
        }
        planned_writes.push(lint_fix::PlannedMigrationWrite {
            path: path.clone(),
            original,
            outcome,
        });
    }

    let backups_by_file = if dry_run {
        vec![None; planned_writes.len()]
    } else {
        lint_fix::apply_migration_writes(&planned_writes)?
    };

    let style = term::StyleContext::stdout();
    let mut summaries = Vec::with_capacity(planned_writes.len());
    for (entry, backup_path) in planned_writes.iter().zip(backups_by_file) {
        let diff = if entry.outcome.changed {
            let label = crate::path_util::relative_display_path(&entry.path, &context.cwd);
            Some(output_spec::unified_diff(
                &entry.original,
                &entry.outcome.text,
                &label,
                &style,
            ))
        } else {
            None
        };
        let mut notes = entry.outcome.notes.clone();
        if let Some(backup_path) = backup_path {
            notes.push(format!(
                "wrote original v1 backup to {} because non-header comments or anchors could not be preserved",
                backup_path.display()
            ));
        }
        summaries.push(MigratedFileSummary {
            path: entry.path.clone(),
            changed: entry.outcome.changed,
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
                    schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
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
