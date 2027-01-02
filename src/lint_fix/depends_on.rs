//! Surgical, comment-preserving `depends_on` rewrites for `HPC006` auto-fixes.

use std::collections::BTreeMap;

use anyhow::{Context, Result, bail};

use crate::spec::DependsOnSpec;

use super::yaml_scan::{
    RewriteOutcome, block_end_line, find_child_mapping_entry, find_top_key, first_child_indent,
    indent_of, inline_value_after_key, is_blank_or_comment, is_mapping_entry, mapping_key_parts,
    render_yaml_key, splice, split_trailing_comment,
};

pub(super) enum SourceFixability {
    Local,
    Inherited,
    UnsafeRewrite,
    UnsupportedSource,
}

/// Located positions for a service's `depends_on:` block.
pub(super) struct DependsOnBlock {
    pub(super) depends_on_idx: usize,
    pub(super) depends_on_indent: usize,
}

pub(super) fn index_services(lines: &[&str]) -> BTreeMap<String, usize> {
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

pub(super) fn locate_depends_on_indexed(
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

pub(super) fn rewrite_depends_on_slice(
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

pub(super) fn source_fixability(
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

/// Locates `services.<service>.depends_on` and makes the `<dependency>` edge's
/// condition explicit. Returns `Ok(None)` when the edge is already explicit
/// (idempotent).
///
/// # Errors
///
/// Returns an error if the `depends_on` block cannot be located or has a shape
/// the editor does not understand.
pub(super) fn rewrite_depends_on_condition(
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
