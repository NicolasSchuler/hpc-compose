//! Surgical, comment-preserving rewrites for `lint --fix`.
//!
//! The editor works line-by-line so that every byte outside the rewritten
//! `depends_on` block is preserved verbatim, including comments, blank lines,
//! and author formatting. A safety gate re-parses the result before any file
//! is written, so a botched rewrite never reaches disk.
//!
//! Only `depends_on` edges are auto-fixable today. Path-related findings are
//! advisory (see `src/lint/mod.rs`).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};

use crate::lint::{LintFinding, SuggestedFix};
use crate::planner::Plan;
use crate::spec::{ComposeSpec, DependsOnSpec, upgrade_v1_authoring_yaml_value};

enum SourceFixability {
    Local,
    Inherited,
    UnsafeRewrite,
    UnsupportedSource,
}

/// Removes fix metadata for inherited edges and rewrites that cannot preserve
/// resolved dependencies in the compose file that `lint --fix` can edit.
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
    for finding in findings {
        let Some(SuggestedFix::DependsOnCondition {
            service,
            dependency,
            condition,
        }) = &finding.fix
        else {
            continue;
        };
        let mut status = source_fixability(&source, service, dependency)?;
        if matches!(status, SourceFixability::Local) {
            status = match rewrite_depends_on_condition(text, service, dependency, condition) {
                Ok(Some(outcome)) => {
                    if validate_rewrite(path, &outcome.new_text, plan, vars).is_ok() {
                        SourceFixability::Local
                    } else {
                        SourceFixability::UnsafeRewrite
                    }
                }
                _ => SourceFixability::UnsupportedSource,
            };
        }
        let service = service.clone();
        match status {
            SourceFixability::Local => continue,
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
    Ok(())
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
    let rewritten = ComposeSpec::load_with_interpolation_vars_from_str(path, text, vars)
        .context("lint --fix produced an invalid spec")?;
    ensure!(
        rewritten.services.len() == plan.ordered_services.len(),
        "lint --fix would change the resolved services"
    );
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
/// Each individual rewrite is idempotent, so overlapping fixes (for example
/// multiple implicit edges inside one list-form `depends_on`) collapse
/// cleanly. This function only edits the in-memory text; the caller is
/// responsible for writing the result and running the post-write safety gate.
///
/// # Errors
///
/// Returns an error if any individual fix cannot locate its target or refuses
/// to produce a valid rewrite.
pub(crate) fn apply_fixes(text: &str, fixes: &[SuggestedFix]) -> Result<(String, Vec<AppliedFix>)> {
    let mut current = text.to_string();
    let mut applied = Vec::new();
    for fix in fixes {
        let SuggestedFix::DependsOnCondition {
            service,
            dependency,
            condition,
        } = fix;
        match rewrite_depends_on_condition(&current, service, dependency, condition)? {
            Some(outcome) => {
                current = outcome.new_text;
                applied.push(AppliedFix {
                    code: "HPC006",
                    service: service.clone(),
                    field: format!("services.{service}.depends_on.{dependency}"),
                    description: format!(
                        "made depends_on condition explicit: {dependency} -> {condition}"
                    ),
                });
            }
            None => { /* already explicit; idempotent no-op */ }
        }
    }
    Ok((current, applied))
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
    // Naive but conservative: a `#` preceded by whitespace starts a comment.
    // Flow collections rarely contain ` # ` inside a single line, so this is
    // safe for the inline forms we emit/parse here.
    let bytes = value.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut prev = b' ';
    for (idx, &byte) in bytes.iter().enumerate() {
        match byte {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            b'#' if !in_single && !in_double && (prev == b' ' || prev == b'\t') => {
                return value[..idx].trim_end();
            }
            _ => {}
        }
        prev = byte;
    }
    value.trim_end()
}

fn rewrite_inline(
    lines: &[&str],
    block: &DependsOnBlock,
    value: &str,
    dependency: &str,
    condition: &str,
) -> Result<Option<RewriteOutcome>> {
    let (tag_prefix, body) = if let Some(rest) = value.strip_prefix("!override")
        && rest.starts_with(char::is_whitespace)
    {
        ("!override ", rest.trim_start())
    } else {
        ("", value)
    };
    let parsed = parse_depends_on_value(body)?;
    if edge_already_explicit(&parsed, dependency, condition) {
        return Ok(None);
    }
    let new_value = format!(
        "{tag_prefix}{}",
        rebuild_as_explicit_mapping(&parsed, dependency, condition)
    );
    let new_text = emit_inline_replacement(lines, block, &new_value);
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
        // Sequence (list) form: must convert the whole block to mapping form.
        let parsed = parse_depends_on_children(child_lines)?;
        if edge_already_explicit(&parsed, dependency, condition) {
            return Ok(None);
        }
        let rebuilt = render_mapping_block(&parsed, dependency, condition, child_indent);
        let new_text = splice(lines, block.depends_on_idx + 1, block_end, &rebuilt);
        return Ok(Some(RewriteOutcome { new_text }));
    }

    // Mapping form: insert a condition under the target entry if missing.
    rewrite_block_mapping(lines, block, child_indent, block_end, dependency, condition)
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
    let (entry_key, _) = mapping_key_parts(entry_line).context("missing dependency key")?;
    let inline = inline_value_after_key(entry_line, dependency);
    if let Some(value) = inline {
        let parsed = parse_depends_on_value(&format!("{{{entry_key}: {value}}}"))
            .or_else(|_| parse_depends_on_value(&value))
            .context("failed to parse inline depends_on entry")?;
        if edge_already_explicit(&parsed, dependency, condition) {
            return Ok(None);
        }
        let new_entry = render_single_entry(entry_key, condition, entry_indent);
        let new_text = splice(lines, entry_idx, entry_idx + 1, &new_entry);
        return Ok(Some(RewriteOutcome { new_text }));
    }

    let indent_str = " ".repeat(entry_indent + 2);
    let new_child_line = format!("{indent_str}condition: {condition}\n");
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

/// Renders the whole depends_on mapping in explicit block form. The target
/// edge gets *condition*; other edges keep their existing condition or become
/// explicit `service_started` when they were implicit (unavoidable when
/// converting from list form).
fn rebuild_as_explicit_mapping(
    parsed: &DependsOnSpec,
    target: &str,
    target_condition: &str,
) -> String {
    let entries = parsed.entries().unwrap_or_default();
    let mut out = String::from("{");
    let mut first = true;
    for edge in entries {
        if !first {
            out.push_str(", ");
        }
        first = false;
        let condition = if edge.name == target {
            target_condition.to_string()
        } else {
            edge.condition.as_str().to_string()
        };
        out.push_str(&format!(
            "{}: {{condition: {condition}}}",
            render_yaml_key(&edge.name)
        ));
    }
    out.push('}');
    out
}

fn render_mapping_block(
    parsed: &DependsOnSpec,
    target: &str,
    target_condition: &str,
    child_indent: usize,
) -> String {
    let entries = parsed.entries().unwrap_or_default();
    let indent = " ".repeat(child_indent);
    let inner = " ".repeat(child_indent + 2);
    let mut out = String::new();
    for edge in entries {
        let condition = if edge.name == target {
            target_condition.to_string()
        } else {
            edge.condition.as_str().to_string()
        };
        out.push_str(&format!("{indent}{}:\n", render_yaml_key(&edge.name)));
        out.push_str(&format!("{inner}condition: {condition}\n"));
    }
    out
}

fn render_single_entry(key_spelling: &str, condition: &str, entry_indent: usize) -> String {
    let indent = " ".repeat(entry_indent);
    let inner = " ".repeat(entry_indent + 2);
    format!("{indent}{key_spelling}:\n{inner}condition: {condition}\n")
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

fn emit_inline_replacement(lines: &[&str], block: &DependsOnBlock, new_value: &str) -> String {
    let indent = " ".repeat(block.depends_on_indent);
    let new_line = format!("{indent}depends_on: {new_value}\n");
    splice(
        lines,
        block.depends_on_idx,
        block.depends_on_idx + 1,
        &new_line,
    )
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
/// `start_idx` (whose key indent is `parent_indent`).
fn block_end_line(lines: &[&str], start_idx: usize, parent_indent: usize) -> usize {
    for (idx, line) in lines.iter().enumerate() {
        if idx <= start_idx || is_blank_or_comment(line) {
            continue;
        }
        let indent = indent_of(line);
        if indent <= parent_indent {
            return idx;
        }
    }
    lines.len()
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

/// Migrates a v1 (`v0.4.x`) compose YAML document string to v2 (`v0.5.0+`),
/// preserving comments and author formatting wherever possible.
///
/// Returns `(migrated_text, changed, notes)`.
///
/// # Errors
///
/// Returns an error if the source YAML is malformed or contains a v1
/// `healthcheck:` that cannot be converted automatically.
pub(crate) fn migrate_v1_yaml_text(original: &str) -> Result<(String, bool, Vec<String>)> {
    let mut parsed: serde_norway::Value =
        serde_norway::from_str(original).context("failed to parse YAML for lint --migrate")?;
    let mut notes = Vec::new();

    // Check if the AST has any v1 constructs or eligible `command -> script` rewrites.
    let mut ast_upgraded = parsed.clone();
    let has_v1_ast = upgrade_v1_authoring_yaml_value(&mut ast_upgraded)?;
    let has_script_candidate = upgrade_sh_lc_commands_to_script(&mut ast_upgraded, &mut notes);

    if !has_v1_ast && !has_script_candidate {
        return Ok((original.to_string(), false, Vec::new()));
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
            return Ok((surgical, changed, notes));
        }
    }

    // Fallback: preserve leading file header comments verbatim, then serialize
    // the upgraded v2 AST with readable durations.
    let leading_comments = extract_leading_comments(original);
    let _ = upgrade_v1_authoring_yaml_value(&mut parsed)?;
    let _ = upgrade_sh_lc_commands_to_script(&mut parsed, &mut Vec::new());
    format_durations_in_migrated_ast(&mut parsed);
    let body = serde_norway::to_string(&parsed).context("failed to serialize migrated v2 YAML")?;
    let mut migrated = String::with_capacity(leading_comments.len() + body.len());
    migrated.push_str(&leading_comments);
    migrated.push_str(&body);
    let changed = migrated != original;
    Ok((migrated, changed, notes))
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
        if has_single_dollar_var_reference(&body) {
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

/// Returns `true` when `text` contains any unescaped `$NAME` or `${...}`
/// reference (ignoring `$$` escaped dollar pairs).
fn has_single_dollar_var_reference(text: &str) -> bool {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                i += 2;
                continue;
            }
            if i + 1 < bytes.len()
                && (bytes[i + 1] == b'{'
                    || bytes[i + 1].is_ascii_alphabetic()
                    || bytes[i + 1] == b'_')
            {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// Formats integer duration values in a migrated v2 AST into readable
/// `<n>h`/`<n>m`/`<n>s` strings.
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

    fn rewrite_key(map: &mut serde_norway::Mapping, k: &str) {
        if let Some(v) = map.get_mut(k)
            && let Some(secs) = v.as_u64()
        {
            *v = format_secs(secs);
        }
    }

    let Some(root) = doc.as_mapping_mut() else {
        return;
    };
    if let Some(slurm) = root
        .get_mut("slurm")
        .and_then(serde_norway::Value::as_mapping_mut)
    {
        rewrite_key(slurm, "teardown_grace");
        if let Some(signal) = slurm
            .get_mut("signal")
            .and_then(serde_norway::Value::as_mapping_mut)
        {
            rewrite_key(signal, "at");
        }
        if let Some(metrics) = slurm
            .get_mut("metrics")
            .and_then(serde_norway::Value::as_mapping_mut)
        {
            rewrite_key(metrics, "interval");
        }
        if let Some(wd) = slurm
            .get_mut("watchdog")
            .and_then(serde_norway::Value::as_mapping_mut)
        {
            rewrite_key(wd, "grace_period");
            for sub in ["gpu", "cpu"] {
                if let Some(res) = wd
                    .get_mut(sub)
                    .and_then(serde_norway::Value::as_mapping_mut)
                {
                    rewrite_key(res, "window");
                }
            }
        }
        if let Some(artifacts) = slurm
            .get_mut("artifacts")
            .and_then(serde_norway::Value::as_mapping_mut)
        {
            rewrite_key(artifacts, "digest_timeout");
        }
        if let Some(phases) = slurm
            .get_mut("phases")
            .and_then(serde_norway::Value::as_sequence_mut)
        {
            for phase in phases {
                if let Some(pm) = phase.as_mapping_mut() {
                    rewrite_key(pm, "min");
                    rewrite_key(pm, "expect");
                    rewrite_key(pm, "warn_after");
                    if let Some(wd) = pm
                        .get_mut("watchdog")
                        .and_then(serde_norway::Value::as_mapping_mut)
                    {
                        for sub in ["gpu", "cpu"] {
                            if let Some(res) = wd
                                .get_mut(sub)
                                .and_then(serde_norway::Value::as_mapping_mut)
                            {
                                rewrite_key(res, "window");
                            }
                        }
                    }
                }
            }
        }
    }
    if let Some(services) = root
        .get_mut("services")
        .and_then(serde_norway::Value::as_mapping_mut)
    {
        for svc in services.values_mut() {
            let Some(sm) = svc.as_mapping_mut() else {
                continue;
            };
            if let Some(rd) = sm
                .get_mut("readiness")
                .and_then(serde_norway::Value::as_mapping_mut)
            {
                rewrite_key(rd, "timeout");
                rewrite_key(rd, "duration");
            }
            if let Some(asrt) = sm
                .get_mut("assert")
                .and_then(serde_norway::Value::as_mapping_mut)
            {
                rewrite_key(asrt, "max_duration");
            }
            if let Some(fp) = sm
                .get_mut("slurm")
                .and_then(serde_norway::Value::as_mapping_mut)
                .and_then(|s| s.get_mut("failure_policy"))
                .and_then(serde_norway::Value::as_mapping_mut)
            {
                rewrite_key(fp, "backoff");
                rewrite_key(fp, "window");
            }
        }
    }
}

/// Fast comment-preserving surgical line rewriter for common block-style v1
/// YAML files. Returns `None` if the file contains structural forms that need
/// AST fallback (`x-env`, `healthcheck`, `after_job`, `notify.email`, etc.).
fn try_surgical_v1_migration(original: &str) -> Option<String> {
    let lines: Vec<&str> = original.split_inclusive('\n').collect();
    let mut out = String::with_capacity(original.len());
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();
        let indent = line.len() - line.trim_start_matches(' ').len();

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
                let next_indent = lines[j].len() - lines[j].trim_start_matches(' ').len();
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
                let next_indent = lines[j].len() - lines[j].trim_start_matches(' ').len();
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
            out.push_str(&line.replacen("steps:", "services:", 1));
            i += 1;
            continue;
        }

        // `x-slurm:` -> `slurm:`
        if trimmed.starts_with("x-slurm:") {
            out.push_str(&line.replacen("x-slurm:", "slurm:", 1));
            i += 1;
            continue;
        }

        // Duration key renames (preserving value and comments).
        let mut rewritten = None;
        for (old_key, new_key) in [
            ("teardown_grace_seconds:", "teardown_grace:"),
            ("at_seconds:", "at:"),
            ("interval_seconds:", "interval:"),
            ("grace_period_seconds:", "grace_period:"),
            ("window_seconds:", "window:"),
            ("digest_timeout_seconds:", "digest_timeout:"),
            ("min_seconds:", "min:"),
            ("expect_seconds:", "expect:"),
            ("warn_after_seconds:", "warn_after:"),
            ("timeout_seconds:", "timeout:"),
            ("max_duration_seconds:", "max_duration:"),
            ("backoff_seconds:", "backoff:"),
        ] {
            if trimmed.starts_with(old_key) {
                rewritten = Some(line.replacen(old_key, new_key, 1));
                break;
            }
        }
        if let Some(updated_line) = rewritten {
            out.push_str(&updated_line);
            i += 1;
            continue;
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
    fn inline_list_form_converts_to_inline_mapping() {
        let input = "services:\n  app:\n    image: redis:7\n    depends_on: [redis, cache]\n";
        let out = fix(input, "app", "redis", "service_started");
        assert!(out.contains("depends_on: {redis: {condition: service_started},"));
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
}
