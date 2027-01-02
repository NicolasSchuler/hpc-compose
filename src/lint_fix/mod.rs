//! Surgical, comment-preserving rewrites for `lint --fix` and `lint --migrate`.
//!
//! The editor works line-by-line so that every byte outside the rewritten
//! block is preserved verbatim, including comments, blank lines, and author
//! formatting. A safety gate re-parses the result before any file is written,
//! so a botched rewrite never reaches disk.
//!
//! Implicit `depends_on` edges (`HPC006`) and unambiguous `slurm.complete_on`
//! insertions (`HPC020`) are auto-fixable via [`SuggestedFix`]. Other findings
//! (including path-related findings) stay advisory (see `src/lint/`).

mod complete_on;
mod depends_on;
mod migrate;
#[cfg(test)]
mod tests;
mod yaml_scan;

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};

use crate::findings::{RULE_HPC006, RULE_HPC020};
use crate::lint::{LintFinding, SuggestedFix};
use crate::planner::Plan;
use crate::runtime_plan::RuntimePlan;
use crate::spec::ComposeSpec;

use complete_on::rewrite_slurm_complete_on;
use depends_on::{
    SourceFixability, index_services, locate_depends_on_indexed, rewrite_depends_on_condition,
    rewrite_depends_on_slice, source_fixability,
};
use yaml_scan::block_end_line;

pub(crate) use migrate::{
    MigratedFileSummary, MigrationEquivalenceContext, PlannedMigrationWrite,
    apply_migration_writes, collect_migration_files, migrate_v1_yaml_text_detailed,
    verify_migrated_sbatch_equivalence,
};

/// Removes fix metadata for inherited edges and rewrites that cannot preserve
/// resolved dependencies in the compose file that `lint --fix` can edit.
///
/// Applies all locally rewriteable candidates into one combined buffer and
/// validates ONCE, bisecting only if the combined validation fails (avoiding
/// O(N^2) per-finding full spec re-validations on large service graphs).
///
/// # Errors
///
/// Returns an error if the leaf source cannot be parsed as YAML.
pub(crate) fn restrict_fixes_to_leaf_source(
    path: &Path,
    text: &str,
    plan: &Plan,
    vars: &BTreeMap<String, String>,
    findings: &mut [LintFinding],
) -> Result<()> {
    let source: serde_norway::Value =
        serde_norway::from_str(text).context("failed to parse compose source for lint fixes")?;

    let mut local_candidates: Vec<(usize, String, String, String)> = Vec::new();
    for (idx, finding) in findings.iter_mut().enumerate() {
        match &finding.fix {
            Some(SuggestedFix::DependsOnCondition {
                service,
                dependency,
                condition,
            }) => {
                let status = source_fixability(&source, service, dependency)?;
                let service_name = service.clone();
                match status {
                    SourceFixability::Local => {
                        local_candidates.push((
                            idx,
                            service_name,
                            dependency.clone(),
                            condition.clone(),
                        ));
                    }
                    other => apply_non_fixable_status(finding, &service_name, other),
                }
            }
            Some(SuggestedFix::CompleteOn { service }) => {
                let driver = service.clone();
                let rewrite_valid = rewrite_slurm_complete_on(text, &driver)
                    .ok()
                    .flatten()
                    .is_some_and(|outcome| {
                        validate_rewrite_with_complete_on(
                            path,
                            &outcome.new_text,
                            plan,
                            vars,
                            Some(&driver),
                        )
                        .is_ok()
                    });
                if !rewrite_valid {
                    finding.fix = None;
                    finding.recommendation = Some(format!(
                        "Add `slurm.complete_on: {driver}` so the supervisor stops persistent companion service(s) once '{driver}' finishes; lint --fix cannot safely rewrite this slurm block automatically."
                    ));
                }
            }
            None => {}
        }
    }

    if local_candidates.is_empty() {
        return Ok(());
    }

    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    let service_index = index_services(&lines);

    // Group local candidates by service so each service's `depends_on` block is
    // checked once on its small local slice instead of cloning the full file.
    let mut per_service: BTreeMap<String, Vec<(usize, String, String)>> = BTreeMap::new();
    for (idx, service, dependency, condition) in local_candidates {
        per_service
            .entry(service)
            .or_default()
            .push((idx, dependency, condition));
    }

    let mut rewriteable: Vec<CandidateDependsOnFix> = Vec::new();
    let mut unsupported_indices: Vec<usize> = Vec::new();

    for (service, edges) in per_service {
        let Ok(block) = locate_depends_on_indexed(&lines, &service_index, &service) else {
            unsupported_indices.extend(edges.into_iter().map(|(idx, _, _)| idx));
            continue;
        };
        let block_end = block_end_line(&lines, block.depends_on_idx, block.depends_on_indent);
        let mut working_slice: String = lines[block.depends_on_idx..block_end].concat();
        let mut service_changed = false;
        for (idx, dependency, condition) in edges {
            match rewrite_depends_on_slice(
                &working_slice,
                block.depends_on_indent,
                &dependency,
                &condition,
            ) {
                Ok(Some(updated)) => {
                    working_slice = updated;
                    service_changed = true;
                    rewriteable.push(CandidateDependsOnFix {
                        finding_idx: idx,
                        service: service.clone(),
                        dependency,
                        condition,
                    });
                }
                Ok(None) if service_changed => {
                    // Already made explicit by an earlier edge in the same
                    // list-form `depends_on` block.
                    rewriteable.push(CandidateDependsOnFix {
                        finding_idx: idx,
                        service: service.clone(),
                        dependency,
                        condition,
                    });
                }
                Ok(None) | Err(_) => unsupported_indices.push(idx),
            }
        }
    }

    for idx in unsupported_indices {
        let Some(SuggestedFix::DependsOnCondition { service, .. }) = &findings[idx].fix else {
            continue;
        };
        let service_name = service.clone();
        apply_non_fixable_status(
            &mut findings[idx],
            &service_name,
            SourceFixability::UnsupportedSource,
        );
    }

    if rewriteable.is_empty() {
        return Ok(());
    }

    let mut unsafe_indices = BTreeSet::new();
    validate_candidates_batched(
        path,
        &lines,
        &service_index,
        plan,
        vars,
        &rewriteable,
        &mut unsafe_indices,
    );

    for idx in unsafe_indices {
        let Some(SuggestedFix::DependsOnCondition { service, .. }) = &findings[idx].fix else {
            continue;
        };
        let service_name = service.clone();
        apply_non_fixable_status(
            &mut findings[idx],
            &service_name,
            SourceFixability::UnsafeRewrite,
        );
    }

    Ok(())
}

struct CandidateDependsOnFix {
    finding_idx: usize,
    service: String,
    dependency: String,
    condition: String,
}

fn apply_non_fixable_status(finding: &mut LintFinding, service: &str, status: SourceFixability) {
    match status {
        SourceFixability::Local => {}
        SourceFixability::Inherited => {
            finding.fix = None;
            finding.recommendation = Some(format!(
                "Declare the condition explicitly in the source depends_on block for service '{service}' (in its extends source); this inherited edge cannot be changed by lint --fix on the current file."
            ));
        }
        SourceFixability::UnsafeRewrite => {
            finding.fix = None;
            finding.recommendation = Some(format!(
                "Make the condition explicit in the source depends_on declarations for service '{service}' while preserving its resolved dependencies; lint --fix cannot safely rewrite this block after resolving extends."
            ));
        }
        SourceFixability::UnsupportedSource => {
            finding.fix = None;
            finding.recommendation = Some(format!(
                "Declare the condition explicitly in service '{service}'; lint --fix cannot safely rewrite this depends_on source shape."
            ));
        }
    }
}

/// Applies all `candidates` in one O(text.len()) splice pass and validates the
/// combined spec ONCE. If validation fails, recursively bisects `candidates` to
/// isolate only the failing edit(s).
fn validate_candidates_batched(
    path: &Path,
    lines: &[&str],
    service_index: &BTreeMap<String, usize>,
    plan: &Plan,
    vars: &BTreeMap<String, String>,
    candidates: &[CandidateDependsOnFix],
    unsafe_indices: &mut BTreeSet<usize>,
) {
    if candidates.is_empty() {
        return;
    }
    if let Ok(combined) = apply_candidates_single_pass(lines, service_index, candidates)
        && validate_rewrite(path, &combined, plan, vars).is_ok()
    {
        return;
    }
    if candidates.len() == 1 {
        unsafe_indices.insert(candidates[0].finding_idx);
        return;
    }
    let mid = candidates.len() / 2;
    validate_candidates_batched(
        path,
        lines,
        service_index,
        plan,
        vars,
        &candidates[..mid],
        unsafe_indices,
    );
    validate_candidates_batched(
        path,
        lines,
        service_index,
        plan,
        vars,
        &candidates[mid..],
        unsafe_indices,
    );
}

fn apply_candidates_single_pass(
    lines: &[&str],
    service_index: &BTreeMap<String, usize>,
    candidates: &[CandidateDependsOnFix],
) -> Result<String> {
    let mut by_service: BTreeMap<&str, Vec<&CandidateDependsOnFix>> = BTreeMap::new();
    for candidate in candidates {
        by_service
            .entry(candidate.service.as_str())
            .or_default()
            .push(candidate);
    }

    let mut splices: Vec<(usize, usize, String)> = Vec::with_capacity(by_service.len());
    for (service, group) in by_service {
        let block = locate_depends_on_indexed(lines, service_index, service)?;
        let block_end = block_end_line(lines, block.depends_on_idx, block.depends_on_indent);
        let mut working: String = lines[block.depends_on_idx..block_end].concat();
        let mut changed = false;
        for item in group {
            if let Some(updated) = rewrite_depends_on_slice(
                &working,
                block.depends_on_indent,
                &item.dependency,
                &item.condition,
            )? {
                working = updated;
                changed = true;
            }
        }
        if changed {
            splices.push((block.depends_on_idx, block_end, working));
        }
    }

    if splices.is_empty() {
        return Ok(lines.concat());
    }
    splices.sort_by_key(|(start, _, _)| *start);
    let mut out = String::new();
    let mut cursor = 0usize;
    for (start, end, replacement) in splices {
        for line in &lines[cursor..start] {
            out.push_str(line);
        }
        out.push_str(&replacement);
        cursor = end;
    }
    for line in &lines[cursor..] {
        out.push_str(line);
    }
    Ok(out)
}

/// Plans all safe, leaf-local fixes for `findings`, returning the ordered
/// [`SuggestedFix`] actions and the finding indices that are fixable.
///
/// # Errors
///
/// Returns an error if the leaf source cannot be parsed as YAML.
pub(crate) fn plan_leaf_fixes(
    path: &Path,
    text: &str,
    plan: &Plan,
    _runtime_plan: &RuntimePlan,
    vars: &BTreeMap<String, String>,
    findings: &mut [LintFinding],
) -> Result<(Vec<SuggestedFix>, BTreeSet<usize>)> {
    restrict_fixes_to_leaf_source(path, text, plan, vars, findings)?;
    let mut actions = Vec::new();
    let mut fixable_indices = BTreeSet::new();

    for (idx, finding) in findings.iter().enumerate() {
        if let Some(fix) = &finding.fix {
            fixable_indices.insert(idx);
            actions.push(fix.clone());
        }
    }

    Ok((actions, fixable_indices))
}

/// Validates a proposed rewrite before preview or publication. Making an
/// implicit condition explicit may change how `extends` merges a list, so
/// parse the in-memory root and compare resolved edge names and conditions.
///
/// # Errors
///
/// Returns an error if the rewrite is invalid or changes resolved services or
/// dependency names or conditions.
pub(crate) fn validate_rewrite(
    path: &Path,
    text: &str,
    plan: &Plan,
    vars: &BTreeMap<String, String>,
) -> Result<()> {
    validate_rewrite_with_complete_on(path, text, plan, vars, None)
}

fn validate_rewrite_with_complete_on(
    path: &Path,
    text: &str,
    plan: &Plan,
    vars: &BTreeMap<String, String>,
    expected_complete_on: Option<&str>,
) -> Result<()> {
    let rewritten = ComposeSpec::load_with_interpolation_vars_from_str(path, text, vars)
        .context("lint --fix produced an invalid spec")?;
    ensure!(
        rewritten.services.len() == plan.ordered_services.len(),
        "lint --fix would change the resolved services"
    );
    if let Some(driver) = expected_complete_on {
        ensure!(
            rewritten.slurm.complete_on_services() == [driver],
            "lint --fix did not set slurm.complete_on to '{driver}'"
        );
    }
    for service in &plan.ordered_services {
        let rewritten_service = rewritten
            .services
            .get(&service.name)
            .context("lint --fix would remove a resolved service")?;
        let mut before = service
            .depends_on
            .iter()
            .map(|edge| (edge.name.clone(), edge.condition))
            .collect::<Vec<_>>();
        let mut after = rewritten_service
            .depends_on
            .entries()?
            .into_iter()
            .map(|edge| (edge.name, edge.condition))
            .collect::<Vec<_>>();
        before.sort_by(|a, b| a.0.cmp(&b.0));
        after.sort_by(|a, b| a.0.cmp(&b.0));
        ensure!(
            before == after,
            "lint --fix would change resolved dependencies for service '{}'",
            service.name
        );
    }
    Ok(())
}

/// A fix that was successfully applied to the source text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct AppliedFix {
    /// Lint rule code that produced the fix.
    pub code: &'static str,
    /// Service owning the rewritten field.
    pub service: String,
    /// Dotted spec field that was rewritten.
    pub field: String,
    /// One-line human description of the change.
    pub description: String,
}

/// Applies every fixable [`SuggestedFix`] to *text* sequentially, returning the
/// rewritten text and a description of each applied fix.
///
/// # Errors
///
/// Returns an error if any individual fix cannot locate its target or refuses
/// to produce a valid rewrite.
#[cfg(test)]
pub(crate) fn apply_fixes(text: &str, fixes: &[SuggestedFix]) -> Result<(String, Vec<AppliedFix>)> {
    apply_fix_actions(text, fixes)
}

/// Applies every planned [`SuggestedFix`] to *text* sequentially, returning the
/// rewritten text and a description of each applied fix.
///
/// Each individual rewrite is idempotent, so overlapping fixes (for example
/// multiple implicit edges inside one list-form `depends_on`) collapse
/// cleanly. This function only edits the in-memory text; the caller is
/// responsible for writing the result and running the post-write safety gate.
///
/// # Errors
///
/// Returns an error if any individual fix cannot locate its target or refuses
/// to produce a valid rewrite.
pub(crate) fn apply_fix_actions(
    text: &str,
    actions: &[SuggestedFix],
) -> Result<(String, Vec<AppliedFix>)> {
    let mut current = text.to_string();
    let mut applied = Vec::new();
    for action in actions {
        match action {
            SuggestedFix::DependsOnCondition {
                service,
                dependency,
                condition,
            } => match rewrite_depends_on_condition(&current, service, dependency, condition)? {
                Some(outcome) => {
                    current = outcome.new_text;
                    applied.push(AppliedFix {
                        code: RULE_HPC006.code,
                        service: service.clone(),
                        field: format!("services.{service}.depends_on.{dependency}"),
                        description: format!(
                            "made depends_on condition explicit: {dependency} -> {condition}"
                        ),
                    });
                }
                None => { /* already explicit; idempotent no-op */ }
            },
            SuggestedFix::CompleteOn { service } => {
                if let Some(outcome) = rewrite_slurm_complete_on(&current, service)? {
                    current = outcome.new_text;
                    applied.push(AppliedFix {
                        code: RULE_HPC020.code,
                        service: service.clone(),
                        field: "slurm.complete_on".to_string(),
                        description: format!("set slurm.complete_on to {service}"),
                    });
                }
            }
        }
    }
    Ok((current, applied))
}
