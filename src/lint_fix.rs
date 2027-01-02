//! Surgical, comment-preserving rewrites for `lint --fix`.
//!
//! The editor works line-by-line so that every byte outside the rewritten
//! block is preserved verbatim, including comments, blank lines, and author
//! formatting. A safety gate re-parses the result before any file is written,
//! so a botched rewrite never reaches disk.
//!
//! Implicit `depends_on` edges (`HPC006`) and unambiguous `slurm.complete_on`
//! insertions (`HPC020`) are auto-fixable via [`SuggestedFix`]. Other findings
//! (including path-related findings) stay advisory (see `src/lint/mod.rs`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::findings::{RULE_HPC006, RULE_HPC020};
use crate::lint::{LintFinding, SuggestedFix};
use crate::planner::{Plan, PlanOptions, build_plan_with_options};
use crate::render::{RenderOptions, render_script_with_options};
use crate::runtime_plan::{RuntimePlan, build_runtime_plan};
use crate::spec::{
    ComposeSpec, DependsOnSpec, DurationPathSegment, DurationSiblingGuard, ResourceProfile,
    V1_DURATION_RENAMES, contains_interpolation_reference, upgrade_v1_authoring_yaml_value,
    visit_duration_mappings_mut,
};

enum SourceFixability {
    Local,
    Inherited,
    UnsafeRewrite,
    UnsupportedSource,
}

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

fn index_services(lines: &[&str]) -> BTreeMap<String, usize> {
    let mut index = BTreeMap::new();
    let Some(services_idx) = find_top_key(lines, &["services", "steps"]) else {
        return index;
    };
    let services_indent = indent_of(lines[services_idx]);
    let Some(child_indent) = first_child_indent(lines, services_idx, services_indent) else {
        return index;
    };
    for (idx, line) in lines.iter().enumerate().skip(services_idx + 1) {
        if is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= services_indent {
            break;
        }
        if indent == child_indent
            && let Some((spelling, _)) = mapping_key_parts(line)
        {
            let name = if spelling.starts_with(['\'', '"']) {
                serde_norway::from_str::<String>(spelling).unwrap_or_else(|_| spelling.to_string())
            } else {
                spelling.to_string()
            };
            index.entry(name).or_insert(idx);
        }
    }
    index
}

fn locate_depends_on_indexed(
    lines: &[&str],
    service_index: &BTreeMap<String, usize>,
    service: &str,
) -> Result<DependsOnBlock> {
    let service_idx = service_index
        .get(service)
        .copied()
        .with_context(|| format!("could not locate service '{service}'"))?;
    let service_indent = indent_of(lines[service_idx]);
    let depends_on_idx = find_child_mapping_entry(lines, service_idx, service_indent, "depends_on")
        .with_context(|| format!("service '{service}' has no depends_on block to rewrite"))?;
    let depends_on_indent = indent_of(lines[depends_on_idx]);
    Ok(DependsOnBlock {
        depends_on_idx,
        depends_on_indent,
    })
}

fn rewrite_depends_on_slice(
    slice_text: &str,
    depends_on_indent: usize,
    dependency: &str,
    condition: &str,
) -> Result<Option<String>> {
    let slice_lines: Vec<&str> = slice_text.split_inclusive('\n').collect();
    if slice_lines.is_empty() {
        bail!("depends_on slice is empty");
    }
    let block = DependsOnBlock {
        depends_on_idx: 0,
        depends_on_indent,
    };
    let inline = inline_value_after_key(slice_lines[0], "depends_on");
    let outcome = if let Some(value) = inline {
        if value.trim() == "!override" {
            rewrite_block(&slice_lines, &block, dependency, condition)?
        } else {
            rewrite_inline(&slice_lines, &block, &value, dependency, condition)?
        }
    } else {
        rewrite_block(&slice_lines, &block, dependency, condition)?
    };
    Ok(outcome.map(|o| o.new_text))
}

fn source_fixability(
    source: &serde_norway::Value,
    service: &str,
    dependency: &str,
) -> Result<SourceFixability> {
    let key = |value: &str| serde_norway::Value::String(value.to_string());
    let Some(root) = source.as_mapping() else {
        return Ok(SourceFixability::Inherited);
    };
    let services = root
        .get(key("services"))
        .or_else(|| root.get(key("steps")))
        .and_then(serde_norway::Value::as_mapping);
    let declared = services
        .and_then(|services| services.get(key(service)))
        .and_then(serde_norway::Value::as_mapping)
        .and_then(|service| service.get(key("depends_on")));
    let Some(declared) = declared else {
        return Ok(SourceFixability::Inherited);
    };
    let unwrapped = match declared {
        serde_norway::Value::Tagged(tagged) => {
            if tagged.tag == "!reset" {
                return Ok(SourceFixability::Inherited);
            }
            &tagged.value
        }
        other => other,
    };
    let depends_on: DependsOnSpec = serde_norway::from_value(unwrapped.clone())
        .context("failed to inspect leaf depends_on for lint fixes")?;
    let local_edges = depends_on.entries()?;
    if !local_edges.iter().any(|edge| edge.name == dependency) {
        return Ok(SourceFixability::Inherited);
    }
    Ok(SourceFixability::Local)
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

/// Surgically inserts `complete_on: <driver>` under top-level `slurm:` (or
/// appends a `slurm:` block when absent), preserving all surrounding lines and
/// comments byte-for-byte. Returns `Ok(None)` when `slurm.complete_on` is
/// already set (idempotent).
fn rewrite_slurm_complete_on(text: &str, driver: &str) -> Result<Option<RewriteOutcome>> {
    let source: serde_norway::Value = serde_norway::from_str(text)
        .context("failed to parse compose source for complete_on fix")?;
    if source
        .as_mapping()
        .and_then(|root| root.get("slurm"))
        .and_then(serde_norway::Value::as_mapping)
        .is_some_and(|slurm| slurm.contains_key("complete_on"))
    {
        return Ok(None);
    }

    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    if lines.is_empty() {
        bail!("compose source is empty");
    }
    let rendered_driver = render_yaml_key(driver);

    if let Some(slurm_idx) = find_top_key(&lines, &["slurm"]) {
        let slurm_indent = indent_of(lines[slurm_idx]);
        if let Some(inline_val) = inline_value_after_key(lines[slurm_idx], "slurm") {
            if inline_val.trim() == "{}" {
                let (key_spelling, after_colon) =
                    mapping_key_parts(lines[slurm_idx]).context("missing slurm key")?;
                let (_, trailing) = split_trailing_comment(after_colon.trim_start());
                let comment = trailing.unwrap_or("");
                let indent = " ".repeat(slurm_indent);
                let child_indent = " ".repeat(slurm_indent + 2);
                let replacement = format!(
                    "{indent}{key_spelling}:{comment}\n{child_indent}complete_on: {rendered_driver}\n"
                );
                let new_text = splice(&lines, slurm_idx, slurm_idx + 1, &replacement);
                return Ok(Some(RewriteOutcome { new_text }));
            }
            bail!("cannot safely insert complete_on into inline flow slurm mapping");
        }
        let child_indent =
            first_child_indent(&lines, slurm_idx, slurm_indent).unwrap_or(slurm_indent + 2);
        let block_end = block_end_line(&lines, slurm_idx, slurm_indent);
        let mut insert_idx = block_end;
        while insert_idx > slurm_idx + 1 && is_blank_or_comment(lines[insert_idx - 1]) {
            insert_idx -= 1;
        }
        let prefix = if insert_idx > 0 && !lines[insert_idx - 1].ends_with('\n') {
            "\n"
        } else {
            ""
        };
        let child_indent_str = " ".repeat(child_indent);
        let insertion = format!("{prefix}{child_indent_str}complete_on: {rendered_driver}\n");
        let new_text = splice(&lines, insert_idx, insert_idx, &insertion);
        return Ok(Some(RewriteOutcome { new_text }));
    }

    let mut new_text = text.to_string();
    if !new_text.ends_with('\n') {
        new_text.push('\n');
    }
    new_text.push_str(&format!("slurm:\n  complete_on: {rendered_driver}\n"));
    Ok(Some(RewriteOutcome { new_text }))
}

#[derive(Debug)]
struct RewriteOutcome {
    new_text: String,
}

/// Locates `services.<service>.depends_on` and makes the `<dependency>` edge's
/// condition explicit. Returns `Ok(None)` when the edge is already explicit
/// (idempotent).
///
/// # Errors
///
/// Returns an error if the `depends_on` block cannot be located or has a shape
/// the editor does not understand.
fn rewrite_depends_on_condition(
    text: &str,
    service: &str,
    dependency: &str,
    condition: &str,
) -> Result<Option<RewriteOutcome>> {
    let lines: Vec<&str> = text.split_inclusive('\n').collect();
    if lines.is_empty() {
        bail!("compose source is empty");
    }
    let block = locate_depends_on(&lines, service)?;

    let inline = inline_value_after_key(lines[block.depends_on_idx], "depends_on");
    if let Some(value) = inline {
        if value.trim() == "!override" {
            return rewrite_block(&lines, &block, dependency, condition);
        }
        return rewrite_inline(&lines, &block, &value, dependency, condition);
    }

    rewrite_block(&lines, &block, dependency, condition)
}

/// Located positions for a service's `depends_on:` block.
struct DependsOnBlock {
    depends_on_idx: usize,
    depends_on_indent: usize,
}

fn locate_depends_on(lines: &[&str], service: &str) -> Result<DependsOnBlock> {
    let services_idx = find_top_key(lines, &["services", "steps"])
        .context("could not find a top-level 'services' (or 'steps') mapping")?;
    let services_indent = indent_of(lines[services_idx]);

    let service_idx = find_child_mapping_entry(lines, services_idx, services_indent, service)
        .with_context(|| format!("could not locate service '{service}'"))?;
    let service_indent = indent_of(lines[service_idx]);

    let depends_on_idx = find_child_mapping_entry(lines, service_idx, service_indent, "depends_on")
        .with_context(|| format!("service '{service}' has no depends_on block to rewrite"))?;
    let depends_on_indent = indent_of(lines[depends_on_idx]);

    Ok(DependsOnBlock {
        depends_on_idx,
        depends_on_indent,
    })
}

/// Returns the value text following `key:` on the same line, when present.
///
/// For `depends_on: [a, b]` this returns `"[a, b]"`; for `depends_on:` (empty)
/// it returns `None`.
fn inline_value_after_key(line: &str, key: &str) -> Option<String> {
    let (spelling, after) = mapping_key_parts(line)?;
    if !mapping_key_matches(spelling, key) {
        return None;
    }
    let rest = after.trim_start();
    // Strip a trailing comment so `depends_on: [a] # note` -> "[a]".
    let rest = strip_trailing_comment(rest);
    if rest.is_empty() {
        None
    } else {
        Some(rest.to_string())
    }
}

fn strip_trailing_comment(value: &str) -> &str {
    split_trailing_comment(value).0
}

/// Splits a YAML value slice into `(trimmed_value, trailing_comment_with_spacing)`
/// without touching `#` inside single- or double-quoted strings.
fn split_trailing_comment(value: &str) -> (&str, Option<&str>) {
    let without_newline = value.strip_suffix('\n').unwrap_or(value);
    let without_newline = without_newline
        .strip_suffix('\r')
        .unwrap_or(without_newline);
    let bytes = without_newline.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut prev = b' ';
    for (idx, &byte) in bytes.iter().enumerate() {
        match byte {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single && !in_double && (prev == b' ' || prev == b'\t') => {
                let value_end = without_newline[..idx].trim_end().len();
                return (
                    &without_newline[..value_end],
                    Some(&without_newline[value_end..]),
                );
            }
            _ => {}
        }
        prev = byte;
    }
    (without_newline.trim_end(), None)
}

fn rewrite_inline(
    lines: &[&str],
    block: &DependsOnBlock,
    value: &str,
    dependency: &str,
    condition: &str,
) -> Result<Option<RewriteOutcome>> {
    let (tag_header, body) = if let Some(rest) = value.strip_prefix("!override")
        && rest.starts_with(char::is_whitespace)
    {
        (" !override", rest.trim_start())
    } else {
        ("", value)
    };
    let parsed = parse_depends_on_value(body)?;
    if edge_already_explicit(&parsed, dependency, condition) {
        return Ok(None);
    }
    let line = lines[block.depends_on_idx];
    let (key_spelling, after_colon) =
        mapping_key_parts(line).context("missing depends_on key spelling")?;
    let (_, trailing_comment) = split_trailing_comment(after_colon.trim_start());
    let comment = trailing_comment.unwrap_or("");
    let indent = " ".repeat(block.depends_on_indent);
    let header = format!("{indent}{key_spelling}:{tag_header}{comment}\n");
    let children = render_mapping_block(
        &parsed,
        dependency,
        condition,
        block.depends_on_indent + 2,
        &BTreeMap::new(),
        &BTreeMap::new(),
    );
    let replacement = format!("{header}{children}");
    let new_text = splice(
        lines,
        block.depends_on_idx,
        block.depends_on_idx + 1,
        &replacement,
    );
    Ok(Some(RewriteOutcome { new_text }))
}

fn rewrite_block(
    lines: &[&str],
    block: &DependsOnBlock,
    dependency: &str,
    condition: &str,
) -> Result<Option<RewriteOutcome>> {
    let parent_indent = block.depends_on_indent;
    let child_indent = match first_child_indent(lines, block.depends_on_idx, parent_indent) {
        Some(indent) => indent,
        None => bail!("depends_on block has no indented children"),
    };

    let block_end = block_end_line(lines, block.depends_on_idx, parent_indent);
    let child_lines = &lines[block.depends_on_idx + 1..block_end];

    if child_lines
        .iter()
        .any(|line| line.trim_start().starts_with("- "))
    {
        // Sequence (list) form: must convert the whole block to mapping form,
        // preserving both standalone comment lines and trailing inline comments
        // on sequence items where possible.
        let parsed = parse_depends_on_children(child_lines)?;
        if edge_already_explicit(&parsed, dependency, condition) {
            return Ok(None);
        }
        let (leading_comments, item_comments) = extract_sequence_item_annotations(child_lines);
        let rebuilt = render_mapping_block(
            &parsed,
            dependency,
            condition,
            child_indent,
            &leading_comments,
            &item_comments,
        );
        let new_text = splice(lines, block.depends_on_idx + 1, block_end, &rebuilt);
        return Ok(Some(RewriteOutcome { new_text }));
    }

    // Mapping form: insert a condition under the target entry if missing.
    rewrite_block_mapping(lines, block, child_indent, block_end, dependency, condition)
}

fn extract_sequence_item_annotations(
    child_lines: &[&str],
) -> (BTreeMap<String, String>, BTreeMap<String, String>) {
    let mut leading_comments: BTreeMap<String, String> = BTreeMap::new();
    let mut inline_comments: BTreeMap<String, String> = BTreeMap::new();
    let mut pending_leading = String::new();
    for &line in child_lines {
        if is_blank_or_comment(line) {
            pending_leading.push_str(line);
            if !line.ends_with('\n') {
                pending_leading.push('\n');
            }
            continue;
        }
        let trimmed = line.trim_start();
        let Some(rest) = trimmed.strip_prefix("- ") else {
            continue;
        };
        let (raw_item, trailing_comment) = split_trailing_comment(rest.trim_start());
        let item_name = if raw_item.starts_with(['\'', '"']) {
            serde_norway::from_str::<String>(raw_item).ok()
        } else {
            (!raw_item.is_empty()).then(|| raw_item.to_string())
        };
        if let Some(name) = item_name {
            if !pending_leading.is_empty() {
                leading_comments
                    .entry(name.clone())
                    .or_default()
                    .push_str(&pending_leading);
                pending_leading.clear();
            }
            if let Some(comment) = trailing_comment {
                inline_comments.insert(name, comment.to_string());
            }
        }
    }
    (leading_comments, inline_comments)
}

fn rewrite_block_mapping(
    lines: &[&str],
    block: &DependsOnBlock,
    child_indent: usize,
    block_end: usize,
    dependency: &str,
    condition: &str,
) -> Result<Option<RewriteOutcome>> {
    let entry_idx = (block.depends_on_idx + 1..block_end)
        .find(|&idx| is_mapping_entry(lines[idx], child_indent, dependency))
        .with_context(|| format!("could not find depends_on entry '{dependency}' to rewrite"))?;

    // Is there already a `condition:` child directly under this entry?
    let entry_indent = indent_of(lines[entry_idx]);
    let entry_block_end = block_end_line(lines, entry_idx, entry_indent);
    for &line in &lines[entry_idx + 1..entry_block_end] {
        if is_blank_or_comment(line) {
            continue;
        }
        if indent_of(line) <= entry_indent {
            break;
        }
        if line.trim_start().starts_with("condition:") {
            return Ok(None); // already explicit
        }
    }

    // Determine whether the entry line has an inline value (e.g. `redis: {}`
    // or `redis: {condition: x}`). If so, regenerate via parse to keep things
    // valid; otherwise insert a `condition:` child line.
    let entry_line = lines[entry_idx];
    let (entry_key, after_colon) =
        mapping_key_parts(entry_line).context("missing dependency key")?;
    let inline = inline_value_after_key(entry_line, dependency);
    if let Some(value) = inline {
        let parsed = parse_depends_on_value(&format!("{{{entry_key}: {value}}}"))
            .or_else(|_| parse_depends_on_value(&value))
            .context("failed to parse inline depends_on entry")?;
        if edge_already_explicit(&parsed, dependency, condition) {
            return Ok(None);
        }
        let (_, trailing_comment) = split_trailing_comment(after_colon.trim_start());
        let new_entry = render_single_entry(entry_key, condition, entry_indent, trailing_comment);
        let new_text = splice(lines, entry_idx, entry_idx + 1, &new_entry);
        return Ok(Some(RewriteOutcome { new_text }));
    }

    let prefix = if !lines[entry_idx].ends_with('\n') {
        "\n"
    } else {
        ""
    };
    let indent_str = " ".repeat(entry_indent + 2);
    let new_child_line = format!("{prefix}{indent_str}condition: {condition}\n");
    let new_text = splice(lines, entry_idx + 1, entry_idx + 1, &new_child_line);
    Ok(Some(RewriteOutcome { new_text }))
}

/// Parses a standalone depends_on value (inline or reconstructed children).
fn parse_depends_on_value(value: &str) -> Result<DependsOnSpec> {
    let wrapped = format!("depends_on: {value}\n");
    let doc: serde_norway::Value = serde_norway::from_str(&wrapped)
        .with_context(|| format!("failed to parse depends_on value '{value}'"))?;
    let mapping_value = doc
        .get("depends_on")
        .cloned()
        .unwrap_or(serde_norway::Value::Null);
    let spec: DependsOnSpec = serde_norway::from_value(mapping_value)
        .context("failed to deserialize depends_on value")?;
    Ok(spec)
}

fn parse_depends_on_children(child_lines: &[&str]) -> Result<DependsOnSpec> {
    let mut joined = String::from("depends_on:\n");
    for line in child_lines {
        joined.push_str(line);
    }
    let doc: serde_norway::Value =
        serde_norway::from_str(&joined).context("failed to parse depends_on children")?;
    let value = doc
        .get("depends_on")
        .cloned()
        .unwrap_or(serde_norway::Value::Null);
    let spec: DependsOnSpec =
        serde_norway::from_value(value).context("failed to deserialize depends_on children")?;
    Ok(spec)
}

/// Returns true when *dependency* already carries *condition* explicitly.
fn edge_already_explicit(parsed: &DependsOnSpec, dependency: &str, condition: &str) -> bool {
    let Ok(entries) = parsed.entries() else {
        return false;
    };
    entries.iter().any(|edge| {
        edge.name == dependency && !edge.implicit && edge.condition.as_str() == condition
    })
}

fn render_mapping_block(
    parsed: &DependsOnSpec,
    target: &str,
    target_condition: &str,
    child_indent: usize,
    leading_comments: &BTreeMap<String, String>,
    item_comments: &BTreeMap<String, String>,
) -> String {
    let entries = parsed.entries().unwrap_or_default();
    let indent = " ".repeat(child_indent);
    let inner = " ".repeat(child_indent + 2);
    let mut out = String::new();
    for edge in entries {
        if let Some(leading) = leading_comments.get(&edge.name) {
            out.push_str(leading);
        }
        let condition = if edge.name == target {
            target_condition.to_string()
        } else {
            edge.condition.as_str().to_string()
        };
        let comment = item_comments
            .get(&edge.name)
            .map(String::as_str)
            .unwrap_or("");
        out.push_str(&format!(
            "{indent}{}:{comment}\n",
            render_yaml_key(&edge.name)
        ));
        out.push_str(&format!("{inner}condition: {condition}\n"));
    }
    out
}

fn render_single_entry(
    key_spelling: &str,
    condition: &str,
    entry_indent: usize,
    trailing_comment: Option<&str>,
) -> String {
    let indent = " ".repeat(entry_indent);
    let inner = " ".repeat(entry_indent + 2);
    let comment = trailing_comment.unwrap_or("");
    format!("{indent}{key_spelling}:{comment}\n{inner}condition: {condition}\n")
}

fn render_yaml_key(name: &str) -> String {
    let simple = name.starts_with(|ch: char| ch.is_ascii_alphabetic() || ch == '_')
        && name
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        && !matches!(
            name.to_ascii_lowercase().as_str(),
            "true" | "false" | "null" | "yes" | "no" | "on" | "off"
        );
    if simple {
        name.to_string()
    } else {
        serde_json::to_string(name).expect("string key serializes as JSON")
    }
}

/// Replace `lines[start..end)` with the given replacement text (which may span
/// multiple lines), preserving the rest of the buffer byte-for-byte.
fn splice(lines: &[&str], start: usize, end: usize, replacement: &str) -> String {
    let mut out = String::new();
    for line in &lines[..start] {
        out.push_str(line);
    }
    out.push_str(replacement);
    for line in &lines[end..] {
        out.push_str(line);
    }
    out
}

// --- line-scanning helpers ------------------------------------------------

fn indent_of(line: &str) -> usize {
    line.bytes().take_while(|byte| *byte == b' ').count()
}

fn is_blank_or_comment(line: &str) -> bool {
    let trimmed = line.trim();
    trimmed.is_empty() || trimmed.starts_with('#')
}

fn find_top_key(lines: &[&str], keys: &[&str]) -> Option<usize> {
    let mut min_indent = usize::MAX;
    let mut found = None;
    for (idx, line) in lines.iter().enumerate() {
        if is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent > min_indent {
            continue;
        }
        let matches_key = mapping_key_parts(line)
            .is_some_and(|(spelling, _)| keys.iter().any(|key| mapping_key_matches(spelling, key)));
        if matches_key && indent < min_indent {
            min_indent = indent;
            found = Some(idx);
        }
    }
    found
}

/// Finds a child mapping entry named *key* whose key sits at an indent greater
/// than `parent_indent`, scanning the parent's block.
fn find_child_mapping_entry(
    lines: &[&str],
    parent_idx: usize,
    parent_indent: usize,
    key: &str,
) -> Option<usize> {
    let child_indent = first_child_indent(lines, parent_idx, parent_indent)?;
    for (idx, line) in lines.iter().enumerate() {
        if idx <= parent_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            break;
        }
        if indent == child_indent && is_key_line(line, key) {
            return Some(idx);
        }
    }
    None
}

fn is_key_line(line: &str, key: &str) -> bool {
    mapping_key_parts(line).is_some_and(|(spelling, _)| mapping_key_matches(spelling, key))
}

fn is_mapping_entry(line: &str, expected_indent: usize, key: &str) -> bool {
    indent_of(line) == expected_indent && is_key_line(line, key)
}

/// Finds a mapping key and the text after its separator, retaining the key's
/// original spelling so quoted dependency names survive a rewrite.
fn mapping_key_parts(line: &str) -> Option<(&str, &str)> {
    let trimmed = line.trim_start();
    let bytes = trimmed.as_bytes();
    let first = *bytes.first()?;
    let key_end = if first == b'\'' {
        let mut index = 1;
        loop {
            if *bytes.get(index)? == b'\'' {
                if bytes.get(index + 1) == Some(&b'\'') {
                    index += 2;
                } else {
                    break index + 1;
                }
            } else {
                index += 1;
            }
        }
    } else if first == b'"' {
        let mut index = 1;
        let mut escaped = false;
        loop {
            let byte = *bytes.get(index)?;
            if escaped {
                escaped = false;
            } else if byte == b'\\' {
                escaped = true;
            } else if byte == b'"' {
                break index + 1;
            }
            index += 1;
        }
    } else {
        bytes.iter().enumerate().find_map(|(index, byte)| {
            (*byte == b':'
                && bytes
                    .get(index + 1)
                    .is_none_or(|next| next.is_ascii_whitespace()))
            .then_some(index)
        })?
    };
    let rest = trimmed.get(key_end..)?;
    let spaces = rest.len() - rest.trim_start_matches([' ', '\t']).len();
    let after_colon = rest.get(spaces..)?.strip_prefix(':')?;
    let spelling = trimmed.get(..key_end)?.trim_end();
    (!spelling.is_empty()).then_some((spelling, after_colon))
}

fn mapping_key_matches(spelling: &str, expected: &str) -> bool {
    if spelling.starts_with(['\'', '"']) {
        serde_norway::from_str::<String>(spelling).is_ok_and(|parsed| parsed == expected)
    } else {
        spelling == expected
    }
}

fn first_child_indent(lines: &[&str], parent_idx: usize, parent_indent: usize) -> Option<usize> {
    for (idx, line) in lines.iter().enumerate() {
        if idx <= parent_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            return None;
        }
        return Some(indent);
    }
    None
}

/// Returns the exclusive end line index of the block that starts at
/// `start_idx` (whose key indent is `parent_indent`), excluding any trailing
/// blank or comment lines separating this block from the next key or EOF.
fn block_end_line(lines: &[&str], start_idx: usize, parent_indent: usize) -> usize {
    let mut end = lines.len();
    for (idx, line) in lines.iter().enumerate() {
        if idx <= start_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            end = idx;
            break;
        }
    }
    while end > start_idx + 1 && is_blank_or_comment(lines[end - 1]) {
        end -= 1;
    }
    end
}

/// Summary of one file examined by `hpc-compose lint --migrate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub(crate) struct MigratedFileSummary {
    /// Path to the compose file.
    pub path: PathBuf,
    /// `true` when the file required v1 -> v2 changes.
    pub changed: bool,
    /// Unified diff (populated under `--dry-run` or when changed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<String>,
    /// Advisory migration notes (for example skipped `command -> script` rewrites).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

/// Collects all files in an ordered `-f` stack plus any referenced relative or
/// absolute `extends:` targets in deterministic order without cycles.
///
/// # Errors
///
/// Returns an error if any root file cannot be read.
pub(crate) fn collect_migration_files(root_files: &[PathBuf]) -> Result<Vec<PathBuf>> {
    let mut ordered = Vec::new();
    let mut visited = BTreeSet::new();

    fn visit(
        path: &Path,
        ordered: &mut Vec<PathBuf>,
        visited: &mut BTreeSet<PathBuf>,
    ) -> Result<()> {
        let key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        if !visited.insert(key) {
            return Ok(());
        }
        let raw = fs::read_to_string(path)
            .with_context(|| format!("failed to read compose file {}", path.display()))?;
        if let Ok(doc) = serde_norway::from_str::<serde_norway::Value>(&raw)
            && let Some(root) = doc.as_mapping()
        {
            if let Some(ext) = root.get("extends").and_then(serde_norway::Value::as_str) {
                let target = resolve_relative_extends(path, ext);
                if target.exists() {
                    visit(&target, ordered, visited)?;
                }
            }
            for collection in ["services", "steps"] {
                if let Some(svcs) = root
                    .get(collection)
                    .and_then(serde_norway::Value::as_mapping)
                {
                    for svc in svcs.values() {
                        if let Some(ext) = svc.get("extends") {
                            let file_opt = if let Some(s) = ext.as_str() {
                                (s.ends_with(".yaml")
                                    || s.ends_with(".yml")
                                    || s.contains('/')
                                    || s.contains('\\'))
                                .then_some(s)
                            } else {
                                ext.get("file").and_then(serde_norway::Value::as_str)
                            };
                            if let Some(file) = file_opt {
                                let target = resolve_relative_extends(path, file);
                                if target.exists() {
                                    visit(&target, ordered, visited)?;
                                }
                            }
                        }
                    }
                }
            }
        }
        ordered.push(path.to_path_buf());
        Ok(())
    }

    for file in root_files {
        visit(file, &mut ordered, &mut visited)?;
    }
    Ok(ordered)
}

fn resolve_relative_extends(current: &Path, raw: &str) -> PathBuf {
    let p = Path::new(raw);
    if p.is_absolute() {
        p.to_path_buf()
    } else {
        current.parent().unwrap_or_else(|| Path::new(".")).join(p)
    }
}

/// Detailed result of migrating a v1 (`v0.4.x`) compose YAML document to v2.
#[derive(Debug, Clone)]
pub(crate) struct MigrationOutcome {
    /// Migrated YAML text (or original when unchanged).
    pub(crate) text: String,
    /// `true` when the file required v1 -> v2 changes.
    pub(crate) changed: bool,
    /// Advisory migration notes (skipped `command -> script`, lost comments/anchors, etc.).
    pub(crate) notes: Vec<String>,
    /// `true` when the AST fallback dropped non-header comments or YAML anchors.
    pub(crate) lost_comments_or_anchors: bool,
}

/// One planned v1 -> v2 file migration ready to be written atomically.
#[derive(Debug, Clone)]
pub(crate) struct PlannedMigrationWrite {
    /// Destination compose YAML path.
    pub(crate) path: PathBuf,
    /// Exact file contents observed when the migration was planned.
    pub(crate) original: String,
    /// Computed v1 -> v2 migration result.
    pub(crate) outcome: MigrationOutcome,
}

/// Planning context required to verify byte-identical rendered `.sbatch`
/// scripts across a v1 -> v2 migration.
pub(crate) struct MigrationEquivalenceContext<'a> {
    /// Resolved default cache directory for planning.
    pub(crate) cache_dir: &'a Path,
    /// Active interpolation variables for loading specs.
    pub(crate) interpolation_vars: &'a BTreeMap<String, String>,
    /// Active resource profiles from settings.
    pub(crate) resource_profiles: &'a BTreeMap<String, ResourceProfile>,
}

/// Returns the sibling `.v1.bak` backup path used before a lossy v1 -> v2 write.
#[must_use]
pub(crate) fn backup_path_for_v1_migration(path: &Path) -> PathBuf {
    let mut bak_os = path.as_os_str().to_os_string();
    bak_os.push(".v1.bak");
    PathBuf::from(bak_os)
}

fn rollback_migration_writes(written_files: &[(&Path, &str)], created_backups: &[PathBuf]) {
    for &(path, original) in written_files.iter().rev() {
        let _ = crate::secure_io::write_atomic_preserving_mode(path, original.as_bytes(), false);
    }
    for backup in created_backups.iter().rev() {
        let _ = fs::remove_file(backup);
    }
}

/// Applies planned v1 -> v2 migration writes atomically across all changed
/// files, re-verifying original bytes before writing, creating `.v1.bak`
/// backups exclusively matching the source file's mode, and rolling back all
/// prior writes if any file fails.
///
/// # Errors
///
/// Returns an error if any changed file was modified on disk since planning, if
/// a `.v1.bak` backup already exists for a lossy migration, or if writing fails.
pub(crate) fn apply_migration_writes(
    planned_writes: &[PlannedMigrationWrite],
) -> Result<Vec<Option<PathBuf>>> {
    // Re-verify every changed file on disk matches the bytes we planned from.
    for entry in planned_writes {
        if !entry.outcome.changed {
            continue;
        }
        let current = fs::read(&entry.path).with_context(|| {
            format!(
                "failed to re-read {} before applying lint --migrate",
                entry.path.display()
            )
        })?;
        if current != entry.original.as_bytes() {
            bail!(
                "{} changed on disk while planning lint --migrate; aborting without modifying files",
                entry.path.display()
            );
        }
    }

    let mut written_files: Vec<(&Path, &str)> = Vec::new();
    let mut created_backups: Vec<PathBuf> = Vec::new();
    let mut backups_by_file: Vec<Option<PathBuf>> = Vec::with_capacity(planned_writes.len());

    for entry in planned_writes {
        if !entry.outcome.changed {
            backups_by_file.push(None);
            continue;
        }
        let backup_path = if entry.outcome.lost_comments_or_anchors {
            let backup_path = backup_path_for_v1_migration(&entry.path);
            if let Err(err) = crate::secure_io::write_new_file_matching_source_mode(
                entry.path.as_path(),
                backup_path.as_path(),
                entry.original.as_bytes(),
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

        if let Err(err) = crate::secure_io::write_atomic_preserving_mode(
            &entry.path,
            entry.outcome.text.as_bytes(),
            false,
        ) {
            rollback_migration_writes(&written_files, &created_backups);
            return Err(err).with_context(|| {
                format!("failed to write migrated spec to {}", entry.path.display())
            });
        }
        written_files.push((entry.path.as_path(), entry.original.as_str()));
        backups_by_file.push(backup_path);
    }

    Ok(backups_by_file)
}

/// Mandatory byte-equality safety gate for `lint --migrate`: for any
/// standalone complete spec (not an overlay fragment or unresolved `extends`
/// file), renders the `.sbatch` script from both the pre-migration v1 AST and
/// the migrated v2 YAML text and refuses to proceed if a single byte differs.
///
/// # Errors
///
/// Returns an error if the pre-migration YAML fails to parse, if the migrated
/// v2 YAML fails validation/rendering, or if the rendered `.sbatch` scripts differ.
pub(crate) fn verify_migrated_sbatch_equivalence(
    path: &Path,
    original_v1: &str,
    migrated_v2: &str,
    ctx: &MigrationEquivalenceContext<'_>,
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

    let _ = upgrade_v1_authoring_yaml_value(&mut pre_value)?;
    let pre_yaml = serde_norway::to_string(&pre_value)?;

    let render_from_str = |yaml: &str| -> Result<String> {
        let spec =
            ComposeSpec::load_with_interpolation_vars_from_str(path, yaml, ctx.interpolation_vars)?;
        let plan = build_plan_with_options(
            path,
            spec,
            PlanOptions {
                cache_dir_default: Some(ctx.cache_dir.to_path_buf()),
                resource_profiles: ctx.resource_profiles.clone(),
                allow_missing_spec_path: true,
                ..PlanOptions::default()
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

/// Migrates a v1 (`v0.4.x`) compose YAML document string to v2 (`v0.5.0+`),
/// preserving comments and author formatting wherever possible.
///
/// When the AST fallback must run and non-header comments or YAML anchors exist,
/// records an explicit warning in `notes` and sets `lost_comments_or_anchors`.
///
/// # Errors
///
/// Returns an error if the source YAML is malformed or contains a v1
/// `healthcheck:` that cannot be converted automatically.
pub(crate) fn migrate_v1_yaml_text_detailed(original: &str) -> Result<MigrationOutcome> {
    let mut parsed: serde_norway::Value =
        serde_norway::from_str(original).context("failed to parse YAML for lint --migrate")?;
    let mut notes = Vec::new();

    // Check if the AST has any v1 constructs or eligible `command -> script` rewrites.
    let mut ast_upgraded = parsed.clone();
    let has_v1_ast = upgrade_v1_authoring_yaml_value(&mut ast_upgraded)?;
    let has_script_candidate = upgrade_sh_lc_commands_to_script(&mut ast_upgraded, &mut notes);

    if !has_v1_ast && !has_script_candidate {
        return Ok(MigrationOutcome {
            text: original.to_string(),
            changed: false,
            notes: Vec::new(),
            lost_comments_or_anchors: false,
        });
    }

    // Attempt surgical, comment-preserving line-level rewrite first when the
    // document does not contain complex structural conversions (x-env.env
    // merging into existing slurm, healthcheck translation, or flow-style
    // legacy keys) that are cleaner via AST upgrade.
    if let Some(surgical) = try_surgical_v1_migration(original)
        && let Ok(mut check_doc) = serde_norway::from_str::<serde_norway::Value>(&surgical)
    {
        let still_v1 = upgrade_v1_authoring_yaml_value(&mut check_doc).unwrap_or(true);
        let mut check_notes = Vec::new();
        let still_script = upgrade_sh_lc_commands_to_script(&mut check_doc, &mut check_notes);
        if !still_v1 && !still_script && check_doc == ast_upgraded {
            let changed = surgical != original;
            return Ok(MigrationOutcome {
                text: surgical,
                changed,
                notes,
                lost_comments_or_anchors: false,
            });
        }
    }

    // Fallback: preserve leading file header comments verbatim, then serialize
    // the upgraded v2 AST with readable durations and quoted HH:MM:SS times.
    let leading_comments = extract_leading_comments(original);
    let body_after_header = &original[leading_comments.len()..];
    let (lost_comments, lost_anchors) = count_non_header_comments_and_anchors(body_after_header);
    let lost_comments_or_anchors = lost_comments > 0 || lost_anchors > 0;
    if lost_comments_or_anchors {
        let lost_desc = match (lost_comments, lost_anchors) {
            (c, a) if c > 0 && a > 0 => format!(
                "{c} comment{} and {a} anchor{}",
                if c == 1 { "" } else { "s" },
                if a == 1 { "" } else { "s" },
            ),
            (c, 0) => format!("{c} comment{}", if c == 1 { "" } else { "s" }),
            (0, a) => format!("{a} anchor{}", if a == 1 { "" } else { "s" }),
            _ => unreachable!(),
        };
        notes.push(format!(
            "{lost_desc} outside the file header were not preserved during AST migration; review the diff or use --dry-run"
        ));
    }

    let _ = upgrade_v1_authoring_yaml_value(&mut parsed)?;
    let _ = upgrade_sh_lc_commands_to_script(&mut parsed, &mut Vec::new());
    format_durations_in_migrated_ast(&mut parsed);
    let body = serde_norway::to_string(&parsed).context("failed to serialize migrated v2 YAML")?;
    let body = quote_sexagesimal_time_lines(&body);
    let mut migrated = String::with_capacity(leading_comments.len() + body.len());
    migrated.push_str(&leading_comments);
    migrated.push_str(&body);
    let changed = migrated != original;
    Ok(MigrationOutcome {
        text: migrated,
        changed,
        notes,
        lost_comments_or_anchors,
    })
}

/// Counts YAML comments and anchors/merge keys appearing outside the file
/// header, ignoring `#` and `&` inside quoted strings and block scalars.
fn count_non_header_comments_and_anchors(body: &str) -> (usize, usize) {
    let mut comments = 0usize;
    let mut anchors = 0usize;
    let mut block_scalar_indent: Option<usize> = None;

    for line in body.lines() {
        let trimmed = line.trim();
        if let Some(parent_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent_of(line) > parent_indent {
                continue;
            }
            block_scalar_indent = None;
        }
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.starts_with('#') {
            comments += 1;
            continue;
        }

        let bytes = line.as_bytes();
        let mut in_single = false;
        let mut in_double = false;
        let mut escaped = false;
        let mut prev = b' ';
        let mut comment_start = line.len();
        let mut idx = 0;

        while idx < bytes.len() {
            let byte = bytes[idx];
            if in_double {
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    in_double = false;
                }
                prev = byte;
                idx += 1;
                continue;
            }
            if in_single {
                if byte == b'\'' {
                    if bytes.get(idx + 1) == Some(&b'\'') {
                        idx += 2;
                        prev = b'\'';
                        continue;
                    }
                    in_single = false;
                }
                prev = byte;
                idx += 1;
                continue;
            }
            match byte {
                b'"' => in_double = true,
                b'\'' => in_single = true,
                b'#' if prev == b' ' || prev == b'\t' => {
                    comments += 1;
                    comment_start = idx;
                    break;
                }
                b'&' if matches!(prev, b' ' | b'\t' | b'[' | b',' | b'{' | b':')
                    && bytes.get(idx + 1).is_some_and(|next| {
                        !next.is_ascii_whitespace()
                            && !matches!(next, b',' | b'[' | b']' | b'{' | b'}')
                    }) =>
                {
                    anchors += 1;
                }
                _ => {}
            }
            prev = byte;
            idx += 1;
        }

        let code_part = line[..comment_start].trim_end();
        if line_opens_block_scalar(code_part) {
            block_scalar_indent = Some(indent_of(line));
        }
    }

    (comments, anchors)
}

fn line_opens_block_scalar(code_part: &str) -> bool {
    let trimmed = code_part.trim_end();
    let Some(last_token) = trimmed.split_whitespace().last() else {
        return false;
    };
    let indicator = last_token.strip_prefix(':').unwrap_or(last_token);
    let mut chars = indicator.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !matches!(first, '|' | '>') {
        return false;
    }
    chars.all(|ch| matches!(ch, '-' | '+' | '1'..='9'))
}

/// Keeps double quotes around unquoted colon-separated Slurm `time:` values
/// (`HH:MM:SS`, `MM:SS`, `D-HH:MM:SS`) emitted by `serde_norway` so YAML 1.1
/// parsers never misinterpret them as base-60 sexagesimal integers.
fn quote_sexagesimal_time_lines(yaml: &str) -> String {
    let mut out = String::with_capacity(yaml.len() + 16);
    let mut block_scalar_indent: Option<usize> = None;

    for line in yaml.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some(parent_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent_of(line) > parent_indent {
                out.push_str(line);
                continue;
            }
            block_scalar_indent = None;
        }

        let newline = if line.ends_with("\r\n") {
            "\r\n"
        } else if line.ends_with('\n') {
            "\n"
        } else {
            ""
        };
        let without_nl = &line[..line.len() - newline.len()];

        if let Some((spelling, after_colon)) = mapping_key_parts(without_nl)
            && mapping_key_matches(spelling, "time")
        {
            let (raw_val, trailing_comment) = split_trailing_comment(after_colon.trim_start());
            if !raw_val.is_empty()
                && !raw_val.starts_with(['"', '\''])
                && raw_val.contains(':')
                && raw_val
                    .bytes()
                    .all(|b| b.is_ascii_digit() || b == b':' || b == b'-')
            {
                let indent = " ".repeat(indent_of(without_nl));
                let comment = trailing_comment.unwrap_or("");
                out.push_str(&format!(
                    "{indent}{spelling}: \"{raw_val}\"{comment}{newline}"
                ));
                continue;
            }
        }

        if line_opens_block_scalar(split_trailing_comment(without_nl).0) {
            block_scalar_indent = Some(indent_of(without_nl));
        }
        out.push_str(line);
    }

    out
}

fn extract_leading_comments(text: &str) -> String {
    let mut out = String::new();
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            out.push_str(line);
        } else {
            break;
        }
    }
    out
}

/// Converts `command: ["/bin/sh", "-lc", body]` to `script: |` ONLY when
/// `entrypoint` is unset and `body` has zero single-`$` submit-host variable
/// references (unescaping `$$` -> `$`).
fn upgrade_sh_lc_commands_to_script(
    doc: &mut serde_norway::Value,
    notes: &mut Vec<String>,
) -> bool {
    let Some(services) = doc
        .as_mapping_mut()
        .and_then(|root| root.get_mut("services"))
        .and_then(serde_norway::Value::as_mapping_mut)
    else {
        return false;
    };
    let mut changed = false;
    for (name_val, svc_val) in services.iter_mut() {
        let svc_name = name_val.as_str().unwrap_or("<service>");
        let Some(svc) = svc_val.as_mapping_mut() else {
            continue;
        };
        if svc.contains_key("entrypoint") || svc.contains_key("script") {
            continue;
        }
        let body_opt = svc
            .get("command")
            .and_then(serde_norway::Value::as_sequence)
            .and_then(|seq| {
                if seq.len() == 3
                    && seq[0].as_str() == Some("/bin/sh")
                    && seq[1].as_str() == Some("-lc")
                {
                    seq[2].as_str().map(ToString::to_string)
                } else {
                    None
                }
            });
        let Some(body) = body_opt else {
            continue;
        };
        if !body.contains('\n') && !body.contains("$$") {
            continue;
        }
        if contains_interpolation_reference(&body) {
            notes.push(format!(
                "service '{svc_name}': kept command: [\"/bin/sh\", \"-lc\", ...] because body contains submit-host ${{VAR}} interpolation"
            ));
            continue;
        }
        let unescaped = body.replace("$$", "$");
        svc.remove("command");
        svc.insert(
            serde_norway::Value::String("script".into()),
            serde_norway::Value::String(unescaped),
        );
        changed = true;
    }
    changed
}

/// Formats integer duration values in a migrated v2 AST into readable
/// `<n>h`/`<n>m`/`<n>s` strings using [`V1_DURATION_RENAMES`].
fn format_durations_in_migrated_ast(doc: &mut serde_norway::Value) {
    fn format_secs(secs: u64) -> serde_norway::Value {
        if secs == 0 {
            return serde_norway::Value::Number(0_u64.into());
        }
        if secs.is_multiple_of(3_600) {
            serde_norway::Value::String(format!("{}h", secs / 3_600))
        } else if secs.is_multiple_of(60) {
            serde_norway::Value::String(format!("{}m", secs / 60))
        } else {
            serde_norway::Value::String(format!("{secs}s"))
        }
    }

    for entry in V1_DURATION_RENAMES {
        visit_duration_mappings_mut(doc, entry.parent_path, &mut |map| {
            let guard_ok = entry.guard.is_none_or(|guard| {
                map.get(guard.key).and_then(serde_norway::Value::as_str) == Some(guard.value)
            });
            if guard_ok
                && let Some(v) = map.get_mut(entry.v2_key)
                && let Some(secs) = v.as_u64()
            {
                *v = format_secs(secs);
            }
        });
    }
}

fn scalar_matches_value(after_colon: &str, expected: &str) -> bool {
    let (raw_val, _) = split_trailing_comment(after_colon.trim_start());
    if raw_val == expected {
        return true;
    }
    raw_val.starts_with(['\'', '"'])
        && serde_norway::from_str::<String>(raw_val).is_ok_and(|parsed| parsed == expected)
}

fn block_has_sibling_value(
    lines: &[&str],
    parent_idx: usize,
    parent_indent: usize,
    child_indent: usize,
    guard: DurationSiblingGuard,
) -> bool {
    let end = block_end_line(lines, parent_idx, parent_indent);
    for line in &lines[(parent_idx + 1)..end] {
        if is_blank_or_comment(line) || indent_of(line) != child_indent {
            continue;
        }
        let without_nl = line.trim_end_matches(['\r', '\n']);
        if let Some((spelling, after_colon)) = mapping_key_parts(without_nl)
            && mapping_key_matches(spelling, guard.key)
            && scalar_matches_value(after_colon, guard.value)
        {
            return true;
        }
    }
    false
}

fn match_surgical_duration_rename(
    lines: &[&str],
    indent: usize,
    without_nl: &str,
    key_stack: &[(usize, usize, String)],
) -> Option<(&'static str, &'static str)> {
    let (spelling, _) = mapping_key_parts(without_nl)?;
    for entry in V1_DURATION_RENAMES {
        if spelling != entry.v1_key {
            continue;
        }
        if let Some(guard) = entry.guard {
            let Some(DurationPathSegment::Key(expected_parent)) = entry.parent_path.last() else {
                continue;
            };
            let Some(&(parent_indent, parent_idx, ref parent_key)) = key_stack.last() else {
                continue;
            };
            if parent_key != expected_parent
                || !block_has_sibling_value(lines, parent_idx, parent_indent, indent, guard)
            {
                continue;
            }
        }
        return Some((entry.v1_key, entry.v2_key));
    }
    None
}

/// Fast comment-preserving surgical line rewriter for common block-style v1
/// YAML files. Returns `None` if the file contains structural forms that need
/// AST fallback (`x-env`, `healthcheck`, `after_job`, `notify.email`, etc.).
fn try_surgical_v1_migration(original: &str) -> Option<String> {
    let lines: Vec<&str> = original.split_inclusive('\n').collect();
    let mut out = String::with_capacity(original.len());
    let mut block_scalar_indent: Option<usize> = None;
    let mut key_stack: Vec<(usize, usize, String)> = Vec::new();
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        let indent = indent_of(line);

        if let Some(parent_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent > parent_indent {
                out.push_str(line);
                i += 1;
                continue;
            }
            block_scalar_indent = None;
        }

        if is_blank_or_comment(line) {
            out.push_str(line);
            i += 1;
            continue;
        }

        while key_stack
            .last()
            .is_some_and(|(top_indent, _, _)| *top_indent >= indent)
        {
            key_stack.pop();
        }

        // Complex structural forms fall back to AST serialization so we never
        // risk corrupting indentation or semantics.
        if trimmed.starts_with("x-env:")
            || trimmed.starts_with("healthcheck:")
            || trimmed.starts_with("after_job:")
            || trimmed.starts_with("dependency: singleton")
            || trimmed.starts_with("dependency: \"singleton\"")
            || trimmed.starts_with("dependency: 'singleton'")
        {
            return None;
        }

        // Flatten `email:` under `notify:` by dedenting its children.
        if trimmed == "email:" {
            let mut j = i + 1;
            let mut child_indent: Option<usize> = None;
            while j < lines.len() {
                let next_trimmed = lines[j].trim();
                if next_trimmed.is_empty() || next_trimmed.starts_with('#') {
                    j += 1;
                    continue;
                }
                let next_indent = indent_of(lines[j]);
                if next_indent <= indent {
                    break;
                }
                if child_indent.is_none() {
                    child_indent = Some(next_indent);
                }
                j += 1;
            }
            let dedent = child_indent? - indent;
            for child_line in &lines[(i + 1)..j] {
                if child_line.trim().is_empty() {
                    out.push_str(child_line);
                } else if child_line.len() >= dedent
                    && child_line.as_bytes()[..dedent].iter().all(|b| *b == b' ')
                {
                    out.push_str(&child_line[dedent..]);
                } else {
                    out.push_str(child_line);
                }
            }
            i = j;
            continue;
        }

        // Drop `version: "1"` / `version: '1'` / `version: 1` at root.
        if indent == 0
            && (trimmed == "version: \"1\"" || trimmed == "version: '1'" || trimmed == "version: 1")
        {
            i += 1;
            continue;
        }

        // Drop `launcher: srun` under `mpi:`.
        if trimmed == "launcher: srun"
            || trimmed == "launcher: \"srun\""
            || trimmed == "launcher: 'srun'"
        {
            i += 1;
            continue;
        }

        // Flatten `x-runtime:` / `x-enroot:` blocks that only wrap `prepare:`.
        if trimmed == "x-runtime:" || trimmed == "x-enroot:" {
            let mut j = i + 1;
            let mut child_indent: Option<usize> = None;
            let mut first_key_is_prepare = false;
            while j < lines.len() {
                let next_trimmed = lines[j].trim();
                if next_trimmed.is_empty() || next_trimmed.starts_with('#') {
                    j += 1;
                    continue;
                }
                let next_indent = indent_of(lines[j]);
                if next_indent <= indent {
                    break;
                }
                if let Some(expected_child) = child_indent {
                    if next_indent == expected_child {
                        // Sibling key under x-runtime/x-enroot -> fall back to AST.
                        return None;
                    }
                } else {
                    child_indent = Some(next_indent);
                    first_key_is_prepare = next_trimmed.starts_with("prepare:");
                }
                j += 1;
            }
            if !first_key_is_prepare {
                return None;
            }
            let dedent = child_indent? - indent;
            for child_line in &lines[(i + 1)..j] {
                if child_line.trim().is_empty() {
                    out.push_str(child_line);
                } else if child_line.len() >= dedent
                    && child_line.as_bytes()[..dedent].iter().all(|b| *b == b' ')
                {
                    out.push_str(&child_line[dedent..]);
                } else {
                    out.push_str(child_line);
                }
            }
            i = j;
            continue;
        }

        // Top-level `steps:` -> `services:`.
        if indent == 0 && trimmed.starts_with("steps:") {
            key_stack.push((indent, i, "services".to_string()));
            out.push_str(&line.replacen("steps:", "services:", 1));
            i += 1;
            continue;
        }

        // `x-slurm:` -> `slurm:`
        if trimmed.starts_with("x-slurm:") {
            key_stack.push((indent, i, "slurm".to_string()));
            out.push_str(&line.replacen("x-slurm:", "slurm:", 1));
            i += 1;
            continue;
        }

        let without_nl = line.trim_end_matches(['\r', '\n']);

        // Duration key renames driven by `V1_DURATION_RENAMES` (preserving value and comments).
        if let Some((old_key, new_key)) =
            match_surgical_duration_rename(&lines, indent, without_nl, &key_stack)
            && let Some(rest) = line[indent..].strip_prefix(old_key)
        {
            out.push_str(&line[..indent]);
            out.push_str(new_key);
            out.push_str(rest);
            i += 1;
            continue;
        }

        if line_opens_block_scalar(split_trailing_comment(without_nl).0) {
            block_scalar_indent = Some(indent);
        } else if let Some((spelling, _)) = mapping_key_parts(without_nl) {
            let key_name = if spelling.starts_with(['\'', '"']) {
                serde_norway::from_str::<String>(spelling).unwrap_or_else(|_| spelling.to_string())
            } else {
                spelling.to_string()
            };
            key_stack.push((indent, i, key_name));
        }

        out.push_str(line);
        i += 1;
    }

    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fix(text: &str, service: &str, dependency: &str, condition: &str) -> String {
        rewrite_depends_on_condition(text, service, dependency, condition)
            .expect("rewrite")
            .expect("changed")
            .new_text
    }

    #[test]
    fn block_list_form_converts_to_explicit_mapping() {
        let input = "services:\n  app:\n    image: redis:7\n    depends_on:\n      - redis\n      - cache\n";
        let out = fix(input, "app", "redis", "service_started");
        assert!(out.contains("redis:\n        condition: service_started"));
        assert!(out.contains("cache:\n        condition: service_started"));
        // The list form is gone.
        assert!(!out.contains("- redis"));
        assert!(!out.contains("- cache"));
    }

    #[test]
    fn inline_list_form_converts_to_block_mapping_and_preserves_trailing_comment() {
        let input = "services:\n  app:\n    image: redis:7\n    depends_on: [redis, cache]   # wait for deps\n";
        let out = fix(input, "app", "redis", "service_started");
        assert_eq!(
            out,
            "services:\n  app:\n    image: redis:7\n    depends_on:   # wait for deps\n      redis:\n        condition: service_started\n      cache:\n        condition: service_started\n"
        );
    }

    #[test]
    fn block_list_and_inline_entry_preserve_trailing_comments() {
        let list_input =
            "services:\n  app:\n    depends_on:\n      - redis  # wait for redis\n      - cache\n";
        let list_out = fix(list_input, "app", "redis", "service_started");
        assert_eq!(
            list_out,
            "services:\n  app:\n    depends_on:\n      redis:  # wait for redis\n        condition: service_started\n      cache:\n        condition: service_started\n"
        );

        let map_input = "services:\n  app:\n    depends_on:\n      redis: {}  # empty mapping\n";
        let map_out = fix(map_input, "app", "redis", "service_started");
        assert_eq!(
            map_out,
            "services:\n  app:\n    depends_on:\n      redis:  # empty mapping\n        condition: service_started\n"
        );
    }

    #[test]
    fn complete_on_rewrite_inserts_into_existing_or_new_slurm_block() {
        let with_slurm = "slurm:\n  time: \"00:10:00\"\n\nservices:\n  server:\n    image: redis:7\n  client:\n    image: python:3.11\n";
        let out = rewrite_slurm_complete_on(with_slurm, "client")
            .expect("rewrite")
            .expect("changed")
            .new_text;
        assert_eq!(
            out,
            "slurm:\n  time: \"00:10:00\"\n  complete_on: client\n\nservices:\n  server:\n    image: redis:7\n  client:\n    image: python:3.11\n"
        );
        assert!(
            rewrite_slurm_complete_on(&out, "client")
                .expect("idempotent")
                .is_none()
        );

        let without_slurm =
            "services:\n  server:\n    image: redis:7\n  client:\n    image: python:3.11\n";
        let out_new = rewrite_slurm_complete_on(without_slurm, "client")
            .expect("rewrite")
            .expect("changed")
            .new_text;
        assert!(out_new.ends_with("slurm:\n  complete_on: client\n"));
    }

    #[test]
    fn ast_migration_quotes_sexagesimal_times_and_warns_on_lost_comments_and_anchors() {
        let v1 = r#"# Header stays
version: "1"
x-slurm:
  time: "00:15:00"
  # GPU settings comment
  after_job: "12345"
services:
  base: &defaults
    image: python:3.11-slim
    command: ["python", "-V"]
  worker:
    image: python:3.11-slim # inline comment
    script: |
      # comment inside script stays and is not counted as lost YAML comment
      echo ok
"#;
        let outcome = migrate_v1_yaml_text_detailed(v1).expect("migrate");
        assert!(outcome.changed);
        assert!(outcome.lost_comments_or_anchors);
        assert!(
            outcome.text.contains("time: \"00:15:00\""),
            "HH:MM:SS time must remain quoted:\n{}",
            outcome.text
        );
        assert!(
            outcome
                .notes
                .iter()
                .any(|note| note.contains("2 comments and 1 anchor outside the file header")),
            "expected comment+anchor loss note, got: {:?}",
            outcome.notes
        );
    }

    #[test]
    fn block_mapping_without_condition_inserts_condition() {
        let input = "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis: {}\n      cache:\n        condition: service_healthy\n";
        let out = fix(input, "app", "redis", "service_started");
        assert!(out.contains("redis:\n        condition: service_started"));
        // cache is left untouched.
        assert!(out.contains("cache:\n        condition: service_healthy"));
    }

    #[test]
    fn already_explicit_edge_is_noop() {
        let input = "services:\n  app:\n    image: redis:7\n    depends_on:\n      redis:\n        condition: service_started\n";
        let outcome =
            rewrite_depends_on_condition(input, "app", "redis", "service_started").expect("ok");
        assert!(outcome.is_none());
    }

    #[test]
    fn comments_outside_block_are_preserved_byte_for_byte() {
        let input = "# top comment\nservices:\n  # leading comment\n  app: # inline svc\n    image: redis:7\n    depends_on:\n      - redis\n  redis:\n    image: redis:7\n# trailing\n";
        let out = fix(input, "app", "redis", "service_started");
        assert!(out.contains("# top comment"));
        assert!(out.contains("# leading comment"));
        assert!(out.contains("# inline svc"));
        assert!(out.contains("# trailing"));
        assert!(out.contains("  redis:\n    image: redis:7"));
    }

    #[test]
    fn preserves_steps_alias() {
        let input = "steps:\n  app:\n    depends_on:\n      - redis\n";
        let out = fix(input, "app", "redis", "service_started");
        assert!(out.contains("redis:\n        condition: service_started"));
    }

    #[test]
    fn missing_service_bails() {
        let input = "services:\n  app:\n    depends_on:\n      - redis\n";
        let err = rewrite_depends_on_condition(input, "missing", "redis", "service_started")
            .expect_err("should fail");
        assert!(
            err.to_string()
                .contains("could not locate service 'missing'")
        );
    }

    #[test]
    fn missing_depends_on_bails() {
        let input = "services:\n  app:\n    image: redis:7\n";
        let err = rewrite_depends_on_condition(input, "app", "redis", "service_started")
            .expect_err("should fail");
        assert!(err.to_string().contains("no depends_on block"));
    }

    #[test]
    fn apply_fixes_dedups_overlapping_edges() {
        let input = "services:\n  app:\n    depends_on:\n      - redis\n      - cache\n";
        let fixes = vec![
            SuggestedFix::DependsOnCondition {
                service: "app".into(),
                dependency: "redis".into(),
                condition: "service_started".into(),
            },
            SuggestedFix::DependsOnCondition {
                service: "app".into(),
                dependency: "cache".into(),
                condition: "service_started".into(),
            },
        ];
        let (text, applied) = apply_fixes(input, &fixes).expect("apply");
        // The list->map conversion makes every edge explicit in a single edit,
        // so the second fix is an idempotent no-op.
        assert!(text.contains("redis:\n        condition: service_started"));
        assert!(text.contains("cache:\n        condition: service_started"));
        assert_eq!(applied.len(), 1);
    }

    #[test]
    fn idempotent_on_second_run() {
        let input = "services:\n  app:\n    depends_on:\n      - redis\n";
        let once = fix(input, "app", "redis", "service_started");
        let outcome =
            rewrite_depends_on_condition(&once, "app", "redis", "service_started").expect("ok");
        assert!(outcome.is_none(), "second run must be a no-op");
    }

    #[test]
    fn strip_trailing_comment_handles_quotes() {
        assert_eq!(strip_trailing_comment("[a, b]  # note"), "[a, b]");
        assert_eq!(strip_trailing_comment("[a, b]"), "[a, b]");
        assert_eq!(strip_trailing_comment("value # not yaml"), "value");
    }

    #[test]
    fn inline_mapping_entry_with_condition_is_already_explicit_noop() {
        let input =
            "services:\n  app:\n    depends_on:\n      redis: {condition: service_started}\n";
        let outcome =
            rewrite_depends_on_condition(input, "app", "redis", "service_started").expect("ok");
        assert!(
            outcome.is_none(),
            "inline flow mapping with explicit condition must be treated as already fixed"
        );
    }

    #[test]
    fn restrict_fixes_to_leaf_source_handles_100_service_chain_rapidly() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let path = tmp.path().join("compose.yaml");
        let mut yaml =
            String::from("runtime:\n  backend: host\nservices:\n  s0:\n    command: [\"true\"]\n");
        for i in 1..100 {
            yaml.push_str(&format!(
                "  s{i}:\n    command: [\"true\"]\n    depends_on:\n      - s{}\n",
                i - 1
            ));
        }
        fs::write(&path, &yaml).expect("write 100-service spec");

        let vars = BTreeMap::new();
        let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, &yaml, &vars)
            .expect("load 100-service spec");
        let plan = crate::planner::build_plan(&path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let mut analysis =
            crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

        let hpc006_count = analysis
            .findings
            .iter()
            .filter(|f| f.code == RULE_HPC006.code)
            .count();
        assert_eq!(hpc006_count, 99);

        let started = std::time::Instant::now();
        restrict_fixes_to_leaf_source(&path, &yaml, &plan, &vars, &mut analysis.findings)
            .expect("restrict fixes");
        let elapsed = started.elapsed();

        let still_fixable = analysis
            .findings
            .iter()
            .filter(|f| f.code == RULE_HPC006.code && f.fix.is_some())
            .count();
        assert_eq!(
            still_fixable, 99,
            "all 99 chain edges should remain fixable"
        );
        assert!(
            elapsed < std::time::Duration::from_millis(200),
            "100-service chain batch fixability check took {elapsed:?} (expected < 200ms)"
        );
    }

    #[test]
    fn restrict_fixes_bisects_single_unsafe_edge_while_keeping_safe_ones() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let leaf_path = tmp.path().join("compose.yaml");
        let leaf_yaml = r#"
runtime:
  backend: host
services:
  dep_a:
    command: ["true"]
  safe_one:
    command: ["true"]
    depends_on:
      - dep_a
  unsafe_svc:
    command: ["true"]
    depends_on:
      - dep_a
  safe_two:
    command: ["true"]
    depends_on:
      - dep_a
"#;
        fs::write(&leaf_path, leaf_yaml).expect("write leaf");

        let vars = BTreeMap::new();
        let spec = ComposeSpec::load_with_interpolation_vars_from_str(&leaf_path, leaf_yaml, &vars)
            .expect("load leaf");
        let plan = crate::planner::build_plan(&leaf_path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let mut analysis =
            crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

        // Give `unsafe_svc` a candidate fix that would alter its resolved
        // condition so combined batch validation fails and bisection must
        // isolate `unsafe_svc` while keeping `safe_one` and `safe_two` fixable.
        if let Some(SuggestedFix::DependsOnCondition { condition, .. }) = analysis
            .findings
            .iter_mut()
            .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("unsafe_svc"))
            .and_then(|f| f.fix.as_mut())
        {
            *condition = "service_completed_successfully".to_string();
        } else {
            panic!("missing HPC006 finding for unsafe_svc");
        }

        restrict_fixes_to_leaf_source(&leaf_path, leaf_yaml, &plan, &vars, &mut analysis.findings)
            .expect("restrict");

        for safe_name in ["safe_one", "safe_two"] {
            let safe = analysis
                .findings
                .iter()
                .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some(safe_name))
                .unwrap_or_else(|| panic!("{safe_name} finding"));
            assert!(
                safe.fix.is_some(),
                "{safe_name} must stay fixable after bisect"
            );
        }

        let unsafe_edge = analysis
            .findings
            .iter()
            .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("unsafe_svc"))
            .expect("unsafe_svc finding");
        assert!(
            unsafe_edge.fix.is_none(),
            "unsafe_svc must be isolated and downgraded by bisect"
        );
        assert!(
            unsafe_edge
                .recommendation
                .as_deref()
                .is_some_and(|rec| rec.contains("after resolving extends")),
            "expected unsafe rewrite recommendation, got {:?}",
            unsafe_edge.recommendation
        );
    }

    #[test]
    fn list_rewrite_preserves_inner_and_trailing_comments_and_blank_lines() {
        let input = concat!(
            "services:\n",
            "  app:\n",
            "    image: python:3.11\n",
            "    depends_on:\n",
            "      # wait for primary store\n",
            "      - redis  # inline redis note\n",
            "      # wait for cache too\n",
            "      - cache\n",
            "\n",
            "  # comment before the next service\n",
            "  redis:\n",
            "    image: redis:7\n",
        );
        let out = fix(input, "app", "redis", "service_started");
        let expected = concat!(
            "services:\n",
            "  app:\n",
            "    image: python:3.11\n",
            "    depends_on:\n",
            "      # wait for primary store\n",
            "      redis:  # inline redis note\n",
            "        condition: service_started\n",
            "      # wait for cache too\n",
            "      cache:\n",
            "        condition: service_started\n",
            "\n",
            "  # comment before the next service\n",
            "  redis:\n",
            "    image: redis:7\n",
        );
        assert_eq!(out, expected);

        // Trailing comment at EOF after a list-form depends_on must survive too.
        let eof_comment = concat!(
            "services:\n",
            "  app:\n",
            "    depends_on:\n",
            "      - redis\n",
            "\n",
            "# eof comment\n",
        );
        let eof_out = fix(eof_comment, "app", "redis", "service_started");
        assert!(
            eof_out.ends_with("        condition: service_started\n\n# eof comment\n"),
            "trailing blank/comment at EOF lost:\n{eof_out}"
        );
    }

    #[test]
    fn block_mapping_rewrite_at_eof_without_trailing_newline_produces_valid_yaml() {
        let input = "services:\n  app:\n    depends_on:\n      redis:";
        let out = fix(input, "app", "redis", "service_started");
        assert_eq!(
            out,
            "services:\n  app:\n    depends_on:\n      redis:\n        condition: service_started\n"
        );
        let parsed: serde_norway::Value =
            serde_norway::from_str(&out).expect("rewritten EOF YAML must parse cleanly");
        assert_eq!(
            parsed["services"]["app"]["depends_on"]["redis"]["condition"].as_str(),
            Some("service_started")
        );
    }

    #[test]
    fn ast_migration_formats_all_v1_integer_duration_fields_to_human_strings() {
        let v1 = r#"version: "1"
x-slurm:
  time: "01:00:00"
  after_job: "12345"
  teardown_grace_seconds: 90
  signal:
    name: USR1
    at_seconds: 120
  metrics:
    enabled: true
    interval_seconds: 30
  watchdog:
    enabled: true
    grace_period_seconds: 3600
    gpu:
      window_seconds: 180
    cpu:
      window_seconds: 45
  artifacts:
    digest_timeout_seconds: 300
  phases:
    - name: warmup
      enter: "app:started"
      min_seconds: 60
      expect_seconds: 7200
      warn_after_seconds: 15
      watchdog:
        gpu:
          window_seconds: 90
        cpu:
          window_seconds: 0
services:
  app:
    image: python:3.12
    readiness:
      type: sleep
      timeout_seconds: 45
      duration: 10
    assert:
      max_duration_seconds: 600
    x-slurm:
      failure_policy:
        mode: restart_on_failure
        backoff_seconds: 15
        window_seconds: 600
"#;
        let outcome = migrate_v1_yaml_text_detailed(v1).expect("migrate v1 durations");
        assert!(outcome.changed);
        let parsed: serde_norway::Value =
            serde_norway::from_str(&outcome.text).expect("migrated yaml parses");
        assert_eq!(parsed["slurm"]["teardown_grace"].as_str(), Some("90s"));
        assert_eq!(parsed["slurm"]["signal"]["at"].as_str(), Some("2m"));
        assert_eq!(parsed["slurm"]["metrics"]["interval"].as_str(), Some("30s"));
        assert_eq!(
            parsed["slurm"]["watchdog"]["grace_period"].as_str(),
            Some("1h")
        );
        assert_eq!(
            parsed["slurm"]["watchdog"]["gpu"]["window"].as_str(),
            Some("3m")
        );
        assert_eq!(
            parsed["slurm"]["watchdog"]["cpu"]["window"].as_str(),
            Some("45s")
        );
        assert_eq!(
            parsed["slurm"]["artifacts"]["digest_timeout"].as_str(),
            Some("5m")
        );
        let phase = &parsed["slurm"]["phases"][0];
        assert_eq!(phase["min"].as_str(), Some("1m"));
        assert_eq!(phase["expect"].as_str(), Some("2h"));
        assert_eq!(phase["warn_after"].as_str(), Some("15s"));
        assert_eq!(phase["watchdog"]["gpu"]["window"].as_str(), Some("90s"));
        assert_eq!(phase["watchdog"]["cpu"]["window"].as_u64(), Some(0));

        let app = &parsed["services"]["app"];
        assert_eq!(app["readiness"]["timeout"].as_str(), Some("45s"));
        assert_eq!(app["readiness"]["duration"].as_str(), Some("10s"));
        assert_eq!(app["assert"]["max_duration"].as_str(), Some("10m"));
        assert_eq!(
            app["slurm"]["failure_policy"]["backoff"].as_str(),
            Some("15s")
        );
        assert_eq!(
            app["slurm"]["failure_policy"]["window"].as_str(),
            Some("10m")
        );
    }

    #[test]
    fn restrict_fixes_to_leaf_source_handles_multi_edge_inherited_and_flow_unsupported_sources() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let base_path = tmp.path().join("base.yaml");
        fs::write(
            &base_path,
            r#"runtime:
  backend: host
services:
  dep_a:
    command: ["true"]
  dep_b:
    command: ["true"]
  inherited_svc:
    command: ["true"]
    depends_on:
      - dep_a
"#,
        )
        .expect("write base");

        let leaf_path = tmp.path().join("compose.yaml");
        let leaf_yaml = r#"extends: base.yaml
services:
  multi:
    command: ["true"]
    depends_on:
      - dep_a
      - dep_b
  flow_svc: {command: ["true"], depends_on: [dep_a]}
"#;
        fs::write(&leaf_path, leaf_yaml).expect("write leaf");

        let vars = BTreeMap::new();
        let spec = ComposeSpec::load_with_interpolation_vars_from_str(&leaf_path, leaf_yaml, &vars)
            .expect("load leaf");
        let plan = crate::planner::build_plan(&leaf_path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let mut analysis =
            crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

        restrict_fixes_to_leaf_source(&leaf_path, leaf_yaml, &plan, &vars, &mut analysis.findings)
            .expect("restrict");

        // Multi-edge service keeps both findings fixable (second edge hits `Ok(None) if service_changed`).
        let multi_fixable = analysis
            .findings
            .iter()
            .filter(|f| {
                f.code == RULE_HPC006.code
                    && f.service.as_deref() == Some("multi")
                    && f.fix.is_some()
            })
            .count();
        assert_eq!(multi_fixable, 2);

        // Inherited edge is downgraded with Inherited recommendation.
        let inherited = analysis
            .findings
            .iter()
            .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("inherited_svc"))
            .expect("inherited finding");
        assert!(inherited.fix.is_none());
        assert!(
            inherited
                .recommendation
                .as_deref()
                .is_some_and(|r| r.contains("extends source")),
            "{:?}",
            inherited.recommendation
        );

        // Flow-style service cannot be located line-by-line -> downgraded as UnsupportedSource.
        let flow = analysis
            .findings
            .iter()
            .find(|f| f.code == RULE_HPC006.code && f.service.as_deref() == Some("flow_svc"))
            .expect("flow finding");
        assert!(flow.fix.is_none());
        assert!(
            flow.recommendation
                .as_deref()
                .is_some_and(|r| r.contains("cannot safely rewrite this depends_on source shape")),
            "{:?}",
            flow.recommendation
        );
    }

    #[test]
    fn collect_migration_files_resolves_top_service_mapping_absolute_and_cyclic_extends() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let sub = tmp.path().join("sub");
        fs::create_dir_all(&sub).expect("mkdir sub");

        let abs_shared = sub.join("abs-shared.yaml");
        let helper = tmp.path().join("helper.yaml");
        let base = tmp.path().join("base.yaml");
        let leaf = tmp.path().join("leaf.yaml");

        // Create a cycle: base -> leaf -> base, plus service string file, mapping {file, service}, and absolute path.
        fs::write(&abs_shared, "services:\n  tpl:\n    image: alpine:3.20\n").expect("write abs");
        fs::write(
            &helper,
            format!(
                "steps:\n  worker:\n    extends:\n      file: {}\n      service: tpl\n",
                abs_shared.display()
            ),
        )
        .expect("write helper");
        fs::write(
            &base,
            "extends: leaf.yaml\nservices:\n  svc:\n    extends: helper.yaml\n  local_ref:\n    extends: svc\n",
        )
        .expect("write base");
        fs::write(
            &leaf,
            "extends: base.yaml\nservices:\n  app:\n    image: alpine:3.20\n",
        )
        .expect("write leaf");

        let collected = collect_migration_files(std::slice::from_ref(&leaf)).expect("collect");
        assert_eq!(collected.len(), 4, "collected: {collected:?}");
        // Dependencies come before their dependents; cycle terminates cleanly.
        assert_eq!(collected.last(), Some(&leaf));
        assert!(collected.contains(&abs_shared));
        assert!(collected.contains(&helper));
        assert!(collected.contains(&base));

        // resolve_relative_extends handles both absolute and relative paths.
        assert_eq!(
            resolve_relative_extends(&leaf, abs_shared.to_str().unwrap()),
            abs_shared
        );
        assert_eq!(
            resolve_relative_extends(&leaf, "helper.yaml"),
            tmp.path().join("helper.yaml")
        );
    }

    #[test]
    fn rewrite_slurm_complete_on_covers_empty_map_comment_flow_error_eof_and_empty_input() {
        // Inline `slurm: {}` with trailing comment expands cleanly.
        let empty_map = "slurm: {}  # placeholder\nservices:\n  driver:\n    image: alpine:3.20\n";
        let out_empty = rewrite_slurm_complete_on(empty_map, "driver")
            .expect("ok")
            .expect("changed")
            .new_text;
        assert_eq!(
            out_empty,
            "slurm:  # placeholder\n  complete_on: driver\nservices:\n  driver:\n    image: alpine:3.20\n"
        );

        // Inline flow mapping with entries refuses unsafe insertion.
        let flow = "slurm: {time: \"00:10:00\"}\nservices:\n  driver:\n    image: alpine:3.20\n";
        let err_flow = rewrite_slurm_complete_on(flow, "driver").expect_err("flow refused");
        assert!(err_flow.to_string().contains("inline flow slurm mapping"));

        // Missing `slurm:` without trailing newline appends newline + block.
        let no_nl = "services:\n  driver:\n    image: alpine:3.20";
        let out_no_nl = rewrite_slurm_complete_on(no_nl, "driver")
            .expect("ok")
            .expect("changed")
            .new_text;
        assert_eq!(
            out_no_nl,
            "services:\n  driver:\n    image: alpine:3.20\nslurm:\n  complete_on: driver\n"
        );

        // Existing `slurm:` block at EOF without trailing newline inserts newline before key.
        let slurm_eof =
            "services:\n  driver:\n    image: alpine:3.20\nslurm:\n  time: \"00:05:00\"";
        let out_eof = rewrite_slurm_complete_on(slurm_eof, "driver")
            .expect("ok")
            .expect("changed")
            .new_text;
        assert_eq!(
            out_eof,
            "services:\n  driver:\n    image: alpine:3.20\nslurm:\n  time: \"00:05:00\"\n  complete_on: driver\n"
        );

        // Empty source errors cleanly.
        let err_empty = rewrite_slurm_complete_on("", "driver").expect_err("empty source");
        assert!(err_empty.to_string().contains("compose source is empty"));
    }

    #[test]
    fn plan_leaf_fixes_uses_suggested_fix_complete_on_and_clears_unrewritable_flow_slurm() {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let vars = BTreeMap::new();

        // Block-style slurm: keeps SuggestedFix::CompleteOn and applies cleanly.
        let block_path = tmp.path().join("block.yaml");
        let block_yaml = r#"slurm:
  time: "00:10:00"
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: python -c "print('done')"
"#;
        fs::write(&block_path, block_yaml).expect("write block");
        let spec =
            ComposeSpec::load_with_interpolation_vars_from_str(&block_path, block_yaml, &vars)
                .expect("load block");
        let plan = crate::planner::build_plan(&block_path, spec).expect("plan");
        let runtime_plan = crate::runtime_plan::build_runtime_plan(&plan);
        let mut analysis =
            crate::lint::analyze_plan_with_raw_spec(&plan, &runtime_plan, None, None);

        let (actions, indices) = plan_leaf_fixes(
            &block_path,
            block_yaml,
            &plan,
            &runtime_plan,
            &vars,
            &mut analysis.findings,
        )
        .expect("plan block fixes");
        assert_eq!(
            actions,
            vec![SuggestedFix::CompleteOn {
                service: "client".to_string(),
            }]
        );
        assert_eq!(indices.len(), 1);
        let hpc020 = analysis
            .findings
            .iter()
            .find(|f| f.code == RULE_HPC020.code)
            .expect("HPC020");
        assert_eq!(
            hpc020.fix,
            Some(SuggestedFix::CompleteOn {
                service: "client".to_string(),
            })
        );
        let (rewritten, applied) = apply_fix_actions(block_yaml, &actions).expect("apply");
        assert!(rewritten.contains("  complete_on: client\n"));
        assert_eq!(applied.len(), 1);
        assert_eq!(applied[0].code, RULE_HPC020.code);

        // Inline flow `slurm: { ... }` cannot be rewritten safely -> fix cleared and recommendation updated.
        let flow_path = tmp.path().join("flow.yaml");
        let flow_yaml = r#"slurm: {time: "00:10:00"}
services:
  server:
    image: python:3.11-slim
    command: python -m http.server 8000
    readiness:
      type: tcp
      port: 8000
  client:
    image: python:3.11-slim
    depends_on:
      server:
        condition: service_healthy
    command: python -c "print('done')"
"#;
        fs::write(&flow_path, flow_yaml).expect("write flow");
        let flow_spec =
            ComposeSpec::load_with_interpolation_vars_from_str(&flow_path, flow_yaml, &vars)
                .expect("load flow");
        let flow_plan = crate::planner::build_plan(&flow_path, flow_spec).expect("plan flow");
        let flow_runtime = crate::runtime_plan::build_runtime_plan(&flow_plan);
        let mut flow_analysis =
            crate::lint::analyze_plan_with_raw_spec(&flow_plan, &flow_runtime, None, None);

        let (flow_actions, flow_indices) = plan_leaf_fixes(
            &flow_path,
            flow_yaml,
            &flow_plan,
            &flow_runtime,
            &vars,
            &mut flow_analysis.findings,
        )
        .expect("plan flow fixes");
        assert!(flow_actions.is_empty());
        assert!(flow_indices.is_empty());
        let flow_hpc020 = flow_analysis
            .findings
            .iter()
            .find(|f| f.code == RULE_HPC020.code)
            .expect("flow HPC020");
        assert_eq!(flow_hpc020.fix, None);
        assert!(
            flow_hpc020
                .recommendation
                .as_deref()
                .is_some_and(|r| !r.contains("can write this for you")
                    && r.contains("cannot safely rewrite")),
            "{:?}",
            flow_hpc020.recommendation
        );
    }

    #[test]
    fn surgical_v1_migration_handles_notify_email_version_launcher_x_runtime_and_fallbacks() {
        let surgical_v1 = r#"# keep header
version: "1"
x-slurm:
  teardown_grace_seconds: 30
  notify:
    email:
      # mail comment
      to: ops@hpc.example
steps:
  app:
    image: python:3.12
    x-runtime:
      # prep comment
      prepare:
        commands:
          - pip install torch
    x-slurm:
      mpi:
        type: pmix
        launcher: srun
"#;
        let out = try_surgical_v1_migration(surgical_v1).expect("surgical succeeded");
        assert!(!out.contains("version:"));
        assert!(!out.contains("launcher:"));
        assert!(!out.contains("x-runtime:"));
        assert!(!out.contains("x-slurm:"));
        assert!(!out.contains("steps:"));
        assert!(!out.contains("email:"));
        assert!(out.contains("services:"));
        assert!(out.contains("teardown_grace: 30"));
        assert!(out.contains("    to: ops@hpc.example"));
        assert!(out.contains("    prepare:"));
        assert!(out.contains("# mail comment"));
        assert!(out.contains("# prep comment"));

        // Also drop single-quoted/unquoted version: 1 and quoted launcher: "srun" / 'srun', plus x-enroot: prepare.
        let variants = "version: 1\nservices:\n  app:\n    x-enroot:\n      prepare:\n        commands: [\"true\"]\n    x-slurm:\n      mpi:\n        type: pmix\n        launcher: 'srun'\n";
        let out_v = try_surgical_v1_migration(variants).expect("surgical variants");
        assert!(!out_v.contains("version:"));
        assert!(!out_v.contains("launcher:"));
        assert!(!out_v.contains("x-enroot:"));
        assert!(out_v.contains("    prepare:"));

        // Sibling key under x-runtime: or non-prepare first key falls back to None.
        let sibling = "services:\n  app:\n    x-runtime:\n      prepare:\n        commands: [\"true\"]\n      other: 1\n";
        assert!(try_surgical_v1_migration(sibling).is_none());
        let non_prepare = "services:\n  app:\n    x-enroot:\n      extra: 1\n";
        assert!(try_surgical_v1_migration(non_prepare).is_none());

        // Structural legacy constructs fall back to AST (None).
        for fallback_snippet in [
            "x-env:\n  modules: [cuda]\nservices:\n  app:\n    image: alpine\n",
            "services:\n  app:\n    image: alpine\n    healthcheck:\n      test: [\"CMD\", \"true\"]\n",
            "x-slurm:\n  after_job: \"10\"\nservices:\n  app:\n    image: alpine\n",
            "x-slurm:\n  dependency: singleton\nservices:\n  app:\n    image: alpine\n",
            "x-slurm:\n  dependency: \"singleton\"\nservices:\n  app:\n    image: alpine\n",
            "x-slurm:\n  dependency: 'singleton'\nservices:\n  app:\n    image: alpine\n",
        ] {
            assert!(
                try_surgical_v1_migration(fallback_snippet).is_none(),
                "expected fallback for:\n{fallback_snippet}"
            );
        }

        // Clean v2 document reports changed = false.
        let clean_v2 = "services:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n";
        let unchanged = migrate_v1_yaml_text_detailed(clean_v2).expect("v2 noop");
        assert!(!unchanged.changed);
        assert!(!unchanged.lost_comments_or_anchors);
    }

    #[test]
    fn surgical_v1_migration_renames_sleep_readiness_seconds_while_preserving_comments_and_other_contexts()
     {
        let v1 = r#"# keep header
version: "1"
steps:
  server_a:
    image: python:3.12
    environment:
      seconds: "keep-env-key"
    script: |
      # literal inside block scalar must not be rewritten
      timeout_seconds: 99
      seconds: 5
    readiness:
      type: sleep
      # keep sleep comment
      seconds: 10  # inline wait note
      timeout_seconds: 30
  server_b:
    image: python:3.12
    readiness:
      # seconds before type still matches sibling guard
      seconds: 20
      type: "sleep"
"#;
        let outcome = migrate_v1_yaml_text_detailed(v1).expect("migrate sleep readiness");
        assert!(outcome.changed);
        assert!(
            !outcome.lost_comments_or_anchors,
            "expected surgical comment-preserving migration, notes: {:?}\n{}",
            outcome.notes, outcome.text
        );
        assert!(outcome.text.contains("# keep sleep comment"));
        assert!(outcome.text.contains("duration: 10  # inline wait note"));
        assert!(outcome.text.contains("timeout: 30"));
        assert!(
            outcome
                .text
                .contains("# seconds before type still matches sibling guard")
        );
        assert!(outcome.text.contains("duration: 20"));
        // Unrelated env key and block scalar payload stay untouched.
        assert!(outcome.text.contains("      seconds: \"keep-env-key\""));
        assert!(outcome.text.contains("      timeout_seconds: 99"));
        assert!(outcome.text.contains("      seconds: 5"));

        // Multi-line quoted continuation lines starting with tabs or multi-byte
        // Unicode whitespace before a duration-like token must never panic or
        // corrupt the line.
        let multiline_quoted = concat!(
            "version: \"1\"\n",
            "x-slurm:\n",
            "  teardown_grace_seconds: 30\n",
            "services:\n",
            "  app:\n",
            "    image: alpine:3.20\n",
            "    environment:\n",
            "      NOTE: \"line one\n",
            "      \t\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}at_seconds: 5\"\n",
        );
        let quoted_outcome =
            migrate_v1_yaml_text_detailed(multiline_quoted).expect("multiline quoted migration");
        assert!(quoted_outcome.changed);
        assert!(quoted_outcome.text.contains("teardown_grace: 30"));
        assert!(
            quoted_outcome
                .text
                .contains("\t\u{00a0}\u{00a0}\u{00a0}\u{00a0}\u{00a0}at_seconds: 5\"")
        );
    }

    #[test]
    fn count_non_header_comments_and_anchors_ignores_quotes_and_block_scalars() {
        let body = r#"
# full-line comment 1
services:
  base: &defaults
    image: "python:3.12 # not a comment &not_anchor \"escaped\""
    working_dir: '/tmp/it''s # not a comment &not_anchor'
    script: |
      # inside block scalar
      echo &not_anchor
  worker:
    <<: *defaults
    command: ["true"] # inline comment 2
    env: &env_anchor {A: "1"}
"#;
        assert_eq!(count_non_header_comments_and_anchors(body), (2, 2));

        // Anchors-only and comment-only singular messages during AST fallback.
        let anchors_only = "x-slurm:\n  after_job: \"42\"\nservices:\n  a: &a\n    image: alpine:3.20\n  b:\n    <<: *a\n";
        let out_a = migrate_v1_yaml_text_detailed(anchors_only).expect("migrate anchors");
        assert!(out_a.lost_comments_or_anchors);
        assert!(
            out_a
                .notes
                .iter()
                .any(|n| n.contains("1 anchor outside the file header")),
            "{:?}",
            out_a.notes
        );

        let comment_only = "x-slurm:\n  after_job: \"42\"\n  # one note\nservices:\n  a:\n    image: alpine:3.20\n";
        let out_c = migrate_v1_yaml_text_detailed(comment_only).expect("migrate comment");
        assert!(out_c.lost_comments_or_anchors);
        assert!(
            out_c
                .notes
                .iter()
                .any(|n| n.contains("1 comment outside the file header")),
            "{:?}",
            out_c.notes
        );
    }

    #[test]
    fn single_dollar_detection_and_sh_lc_command_to_script_upgrade() {
        assert!(contains_interpolation_reference("echo $FOO"));
        assert!(contains_interpolation_reference("echo ${BAR:-1}"));
        assert!(contains_interpolation_reference("echo $_UNDERSCORE"));
        assert!(contains_interpolation_reference("$$ESCAPED then $REAL"));
        assert!(!contains_interpolation_reference("echo $$FOO $${BAR}"));
        assert!(!contains_interpolation_reference("echo $1 $$ plain"));

        let yaml = r#"services:
  upgraded:
    image: alpine:3.20
    command: ["/bin/sh", "-lc", "echo $$HOME\necho done"]
  kept_submit_var:
    image: alpine:3.20
    command: ["/bin/sh", "-lc", "echo $SUBMIT_VAR\necho done"]
  kept_single_line:
    image: alpine:3.20
    command: ["/bin/sh", "-lc", "echo plain"]
  kept_with_entrypoint:
    image: alpine:3.20
    entrypoint: ["/bin/sh"]
    command: ["/bin/sh", "-lc", "echo $$HOME\necho done"]
"#;
        let mut doc: serde_norway::Value = serde_norway::from_str(yaml).expect("parse");
        let mut notes = Vec::new();
        assert!(upgrade_sh_lc_commands_to_script(&mut doc, &mut notes));
        assert_eq!(
            doc["services"]["upgraded"]["script"].as_str(),
            Some("echo $HOME\necho done")
        );
        assert!(doc["services"]["upgraded"].get("command").is_none());
        assert!(doc["services"]["kept_submit_var"].get("script").is_none());
        assert!(doc["services"]["kept_single_line"].get("script").is_none());
        assert!(
            doc["services"]["kept_with_entrypoint"]
                .get("script")
                .is_none()
        );
        assert!(
            notes
                .iter()
                .any(|n| n.contains("kept_submit_var") && n.contains("submit-host")),
            "{notes:?}"
        );
    }

    #[test]
    fn quote_sexagesimal_time_lines_quotes_unquoted_times_and_skips_block_scalars() {
        let input = concat!(
            "slurm:\n",
            "  time: 01:30:00  # walltime\r\n",
            "  already_dq:\n",
            "    time: \"00:10:00\"\n",
            "  already_sq:\n",
            "    time: '00:10:00'\n",
            "  days:\n",
            "    time: 1-02:30:00\n",
            "services:\n",
            "  app:\n",
            "    script: |-\n",
            "      time: 05:00:00\n",
            "    other:\n",
            "      time: 12:34",
        );
        let out = quote_sexagesimal_time_lines(input);
        assert!(
            out.contains("  time: \"01:30:00\"  # walltime\r\n"),
            "{out}"
        );
        assert!(out.contains("    time: \"00:10:00\"\n"), "{out}");
        assert!(out.contains("    time: '00:10:00'\n"), "{out}");
        assert!(out.contains("    time: \"1-02:30:00\"\n"), "{out}");
        // Inside block scalar must remain unquoted.
        assert!(out.contains("      time: 05:00:00\n"), "{out}");
        // EOF without trailing newline still quoted cleanly.
        assert!(out.ends_with("      time: \"12:34\""), "{out}");
    }

    #[cfg(unix)]
    #[test]
    fn apply_migration_writes_checks_unchanged_preserves_mode_and_rolls_back_on_failure() {
        use std::os::unix::fs::PermissionsExt;

        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let first = tmpdir.path().join("first.yaml");
        let second = tmpdir.path().join("second.yaml");
        let orig_first = "version: \"1\"\nx-slurm:\n  # comment\n  time: \"00:10:00\"\n";
        let orig_second = "version: \"1\"\nx-slurm:\n  # comment 2\n  time: \"00:15:00\"\n";
        fs::write(&first, orig_first).expect("write first");
        fs::write(&second, orig_second).expect("write second");
        fs::set_permissions(&first, fs::Permissions::from_mode(0o600)).expect("chmod first");

        // 1. Mid-flight disk change aborts before modifying any file.
        let planned_stale = vec![PlannedMigrationWrite {
            path: first.clone(),
            original: "stale-bytes".to_string(),
            outcome: MigrationOutcome {
                text: "version: \"2\"\n".to_string(),
                changed: true,
                lost_comments_or_anchors: false,
                notes: Vec::new(),
            },
        }];
        let err = apply_migration_writes(&planned_stale)
            .expect_err("changed file on disk must abort migration");
        assert!(err.to_string().contains("changed on disk"), "{err:#}");
        assert_eq!(fs::read_to_string(&first).unwrap(), orig_first);

        // 2. Pre-existing `.v1.bak` on second file refuses to clobber and rolls
        //    back first file + removes first file's newly created `.v1.bak`.
        let second_bak = backup_path_for_v1_migration(&second);
        fs::write(&second_bak, "precious-existing-backup").expect("write existing bak");
        let planned_pair = vec![
            PlannedMigrationWrite {
                path: first.clone(),
                original: orig_first.to_string(),
                outcome: MigrationOutcome {
                    text: "version: \"2\"\nslurm:\n  time: \"00:10:00\"\n".to_string(),
                    changed: true,
                    lost_comments_or_anchors: true,
                    notes: Vec::new(),
                },
            },
            PlannedMigrationWrite {
                path: second.clone(),
                original: orig_second.to_string(),
                outcome: MigrationOutcome {
                    text: "version: \"2\"\nslurm:\n  time: \"00:15:00\"\n".to_string(),
                    changed: true,
                    lost_comments_or_anchors: true,
                    notes: Vec::new(),
                },
            },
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
    fn apply_migration_writes_skips_unchanged_files_and_handles_lossless_writes() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let unchanged = tmpdir.path().join("v2.yaml");
        let lossless = tmpdir.path().join("v1.yaml");
        fs::write(&unchanged, "version: \"2\"\n").expect("write v2");
        fs::write(&lossless, "version: \"1\"\n").expect("write v1");

        let planned = vec![
            PlannedMigrationWrite {
                path: unchanged.clone(),
                original: "version: \"2\"\n".to_string(),
                outcome: MigrationOutcome {
                    text: "version: \"2\"\n".to_string(),
                    changed: false,
                    lost_comments_or_anchors: false,
                    notes: Vec::new(),
                },
            },
            PlannedMigrationWrite {
                path: lossless.clone(),
                original: "version: \"1\"\n".to_string(),
                outcome: MigrationOutcome {
                    text: "version: \"2\"\n".to_string(),
                    changed: true,
                    lost_comments_or_anchors: false,
                    notes: Vec::new(),
                },
            },
        ];

        let backups = apply_migration_writes(&planned).expect("lossless migration");
        assert_eq!(backups, vec![None, None]);
        assert!(!backup_path_for_v1_migration(&lossless).exists());
        assert_eq!(fs::read_to_string(&lossless).unwrap(), "version: \"2\"\n");
    }

    #[test]
    fn verify_migrated_sbatch_equivalence_accepts_identical_and_rejects_drift() {
        let tmpdir = tempfile::tempdir().expect("tmpdir");
        let compose = tmpdir.path().join("compose.yaml");
        let cache = tmpdir.path().join("cache");
        let vars = BTreeMap::new();
        let profiles = BTreeMap::new();
        let ctx = MigrationEquivalenceContext {
            cache_dir: &cache,
            interpolation_vars: &vars,
            resource_profiles: &profiles,
        };

        let original_v1 = r#"version: "1"
name: demo
x-slurm:
  time: "00:10:00"
services:
  app:
    image: alpine:3.20
    command: [echo, hello]
"#;
        let outcome = migrate_v1_yaml_text_detailed(original_v1).expect("migrate");
        assert!(outcome.changed);
        verify_migrated_sbatch_equivalence(&compose, original_v1, &outcome.text, &ctx)
            .expect("identical rendered sbatch must pass");

        let drifted_v2 = outcome.text.replace("00:10:00", "00:20:00");
        let err = verify_migrated_sbatch_equivalence(&compose, original_v1, &drifted_v2, &ctx)
            .expect_err("drifted rendered sbatch must be rejected");
        assert!(
            err.to_string().contains("rendered .sbatch script changed"),
            "{err:#}"
        );

        // Overlay fragments without services are skipped cleanly.
        let overlay = "x-slurm:\n  time: \"00:10:00\"\n";
        verify_migrated_sbatch_equivalence(
            &compose,
            overlay,
            "slurm:\n  time: \"00:20:00\"\n",
            &ctx,
        )
        .expect("partial overlay skips equivalence check");
    }
}
