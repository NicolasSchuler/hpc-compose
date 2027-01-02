//! `hpc-compose explain` bidirectional spec-field-to-script provenance mapping.

use std::io::Write;
use std::path::Path;

use anyhow::{Context, Result, bail};
use hpc_compose::cli::OutputFormat;
use hpc_compose::context::ResolvedContext;
use hpc_compose::render::{ProvenanceSpan, RenderOptions, render_script_annotated};
use hpc_compose::runtime_plan::build_runtime_plan;
use hpc_compose::term;

use crate::commands::load::{self, load_discovered_cluster_profile};
use crate::output::common as output_common;
use crate::output::spec::{ExplainEntry, ExplainOutput};
use crate::output::table::{Cell, Column, Shrink, Table};

/// Maximum number of provenance sources listed inline in a `--field` miss error
/// before switching to a multi-line listing.
const MAX_INLINE_EXPLAIN_SOURCES: usize = 8;

/// Minimum unmapped gap (in script lines) surfaced as the generated runtime
/// supervisor row in the full `explain` table.
const SUPERVISOR_GAP_MIN_LINES: usize = 50;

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
pub(super) fn select_spans_for_field<'a>(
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
    if sources.len() > MAX_INLINE_EXPLAIN_SOURCES {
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
        // readers see why the rendered script is longer than their spec.
        if prev_end > 0 && entry.start_line > prev_end + SUPERVISOR_GAP_MIN_LINES {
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

pub(super) fn format_line_range(start_line: usize, end_line: usize) -> String {
    if start_line == end_line {
        start_line.to_string()
    } else {
        format!("{start_line}-{end_line}")
    }
}
