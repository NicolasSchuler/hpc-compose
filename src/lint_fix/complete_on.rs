//! Surgical insertion of `slurm.complete_on` for `HPC020` auto-fixes.

use anyhow::{Context, Result, bail};

use super::yaml_scan::{
    RewriteOutcome, block_end_line, find_top_key, first_child_indent, indent_of,
    inline_value_after_key, is_blank_or_comment, mapping_key_parts, render_yaml_key, splice,
    split_trailing_comment,
};

/// Surgically inserts `complete_on: <driver>` under top-level `slurm:` (or
/// appends a `slurm:` block when absent), preserving all surrounding lines and
/// comments byte-for-byte. Returns `Ok(None)` when `slurm.complete_on` is
/// already set (idempotent).
pub(super) fn rewrite_slurm_complete_on(
    text: &str,
    driver: &str,
) -> Result<Option<RewriteOutcome>> {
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
