//! Resolved context and interpolation variable table renderers for
//! `hpc-compose context` and `hpc-compose vars`.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::PathBuf;

use crate::context::{ResolvedValue, ValueSource};
use crate::term::StyleContext;

use super::super::layout::{write_empty_state, write_kv_block, write_section};
use super::super::spec::ContextOutput;
use super::super::table::{Cell, Column, Shrink, Table};

pub(crate) fn print_interpolation_vars(
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> io::Result<()> {
    write_interpolation_vars(&mut io::stdout(), &StyleContext::stdout(), vars, sources)
}

pub(crate) fn print_interpolation_vars_with_labels(
    vars: &BTreeMap<String, String>,
    source_labels: &BTreeMap<String, String>,
) -> io::Result<()> {
    write_interpolation_vars_with_labels(
        &mut io::stdout(),
        &StyleContext::stdout(),
        vars,
        source_labels,
    )
}

pub(in crate::output) fn write_interpolation_vars(
    writer: &mut impl Write,
    style: &StyleContext,
    vars: &BTreeMap<String, String>,
    sources: &BTreeMap<String, ValueSource>,
) -> io::Result<()> {
    let source_labels: BTreeMap<String, String> = vars
        .keys()
        .map(|key| {
            let label = sources
                .get(key)
                .map_or("unknown", |source| value_source_label(*source));
            (key.clone(), label.to_string())
        })
        .collect();
    write_interpolation_vars_with_labels(writer, style, vars, &source_labels)
}

fn write_interpolation_vars_with_labels(
    writer: &mut impl Write,
    style: &StyleContext,
    vars: &BTreeMap<String, String>,
    source_labels: &BTreeMap<String, String>,
) -> io::Result<()> {
    if vars.is_empty() {
        return write_empty_state(
            writer,
            style,
            0,
            "the compose file references no interpolation variables",
        );
    }
    let mut table = Table::new(vec![
        Column::new("variable"),
        Column::new("value").shrink(Shrink::End),
        Column::new("source"),
    ]);
    for (key, value) in vars {
        let source_label = source_labels
            .get(key)
            .map(String::as_str)
            .unwrap_or("unknown");
        let missing = value == "<missing>" || source_label == "missing";
        table.push_row(vec![
            Cell::heading(key.as_str()),
            if missing {
                Cell::warning(value.as_str())
            } else {
                Cell::plain(value.as_str())
            },
            if missing {
                Cell::warning(source_label)
            } else {
                Cell::muted(source_label)
            },
        ]);
    }
    table.write(writer, style)
}

/// Human label for where an interpolation value came from.
pub(crate) fn value_source_label(source: ValueSource) -> &'static str {
    match source {
        ValueSource::Cli => "cli flag",
        ValueSource::Profile => "settings profile",
        ValueSource::Defaults => "settings defaults",
        ValueSource::Compose => "compose .env",
        ValueSource::Builtin => "built-in default",
        ValueSource::ProcessEnv => "environment",
        ValueSource::Secret => "secret",
    }
}

/// Short lower-case provenance tag used in `context` text output.
fn value_source_short_label(source: ValueSource) -> &'static str {
    match source {
        ValueSource::Cli => "cli",
        ValueSource::Profile => "profile",
        ValueSource::Defaults => "defaults",
        ValueSource::Compose => "compose",
        ValueSource::Builtin => "builtin",
        ValueSource::ProcessEnv => "env",
        ValueSource::Secret => "secret",
    }
}

fn format_resolved_value(value: &str, source: ValueSource, style: &StyleContext) -> String {
    format!(
        "{value}  {}",
        style.muted(&format!("({})", value_source_short_label(source)))
    )
}

fn format_resolved_path(value: &ResolvedValue<PathBuf>, style: &StyleContext) -> String {
    format_resolved_value(&value.value.display().to_string(), value.source, style)
}

/// Renders `hpc-compose context` in aligned `Settings`, `Compose`, `Paths`,
/// `Binaries`, and `Interpolation vars` blocks.
pub(crate) fn print_context_output(output: &ContextOutput) -> io::Result<()> {
    write_context_output(&mut io::stdout(), &StyleContext::stdout(), output)
}

pub(in crate::output) fn write_context_output(
    writer: &mut impl Write,
    style: &StyleContext,
    output: &ContextOutput,
) -> io::Result<()> {
    writeln!(writer, "{}", style.heading("Settings:"))?;
    let mut settings_rows = vec![
        ("cwd", output.cwd.display().to_string()),
        (
            "settings file",
            output
                .settings_path
                .as_ref()
                .map(|p| p.display().to_string())
                .unwrap_or_else(|| style.muted("none")),
        ),
    ];
    if let Some(base) = &output.settings_base_dir {
        settings_rows.push(("settings base dir", base.display().to_string()));
    }
    settings_rows.push((
        "profile",
        output
            .selected_profile
            .clone()
            .unwrap_or_else(|| style.muted("none (builtin defaults)")),
    ));
    if let Some(login_host) = &output.login_host {
        let host_text = match &output.selected_profile {
            Some(profile) => format!(
                "{login_host}  {}",
                style.muted(&format!("(profile {profile})"))
            ),
            None => login_host.clone(),
        };
        settings_rows.push(("login host", host_text));
    } else {
        settings_rows.push(("login host", style.muted("none")));
    }
    if let Some(remote_dir) = &output.remote_dir {
        settings_rows.push(("remote dir", remote_dir.clone()));
    }
    if let Some(cluster_profile) = &output.cluster_profile {
        settings_rows.push(("cluster profile", cluster_profile.display().to_string()));
    }
    write_kv_block(writer, style, 2, &settings_rows)?;

    write_section(writer, style, "Compose")?;
    let mut compose_rows = vec![(
        "compose file",
        format_resolved_path(&output.compose_file, style),
    )];
    if output.compose_files.len() > 1 {
        let joined = output
            .compose_files
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        compose_rows.push(("compose files", joined));
    }
    if let Some(error) = output.compose_load_error.as_deref() {
        compose_rows.push(("load error", style.danger(error)));
    }
    write_kv_block(writer, style, 2, &compose_rows)?;

    write_section(writer, style, "Paths")?;
    let paths = &output.runtime_paths;
    let mut path_rows = vec![
        ("compose dir", paths.compose_dir.display().to_string()),
        ("submit dir", paths.current_submit_dir.display().to_string()),
        ("script", paths.default_script_path.display().to_string()),
        ("runtime job root", paths.runtime_job_root_pattern.clone()),
        (
            "cache dir",
            paths
                .cache_dir
                .as_ref()
                .map(|c| format_resolved_path(c, style))
                .unwrap_or_else(|| style.muted("unavailable")),
        ),
        (
            "enroot temp dir",
            format_resolved_path(&paths.enroot_temp_dir, style),
        ),
    ];
    if let Some(resume) = &paths.resume_dir {
        path_rows.push(("resume dir", format_resolved_path(resume, style)));
    }
    if let Some(export) = &paths.artifact_export_dir {
        path_rows.push((
            "artifact export",
            format_resolved_value(&export.value, export.source, style),
        ));
    }
    path_rows.push((
        "metadata root",
        format_resolved_path(&paths.metadata_root, style),
    ));
    path_rows.push(("jobs dir", format_resolved_path(&paths.jobs_dir, style)));
    write_kv_block(writer, style, 2, &path_rows)?;

    write_section(writer, style, "Binaries")?;
    let b = &output.binaries;
    let binary_rows = [
        ("enroot", &b.enroot),
        ("apptainer", &b.apptainer),
        ("singularity", &b.singularity),
        ("sbatch", &b.sbatch),
        ("srun", &b.srun),
        ("squeue", &b.squeue),
        ("sacct", &b.sacct),
        ("sstat", &b.sstat),
        ("scancel", &b.scancel),
        ("scontrol", &b.scontrol),
        ("ssh", &b.ssh),
        ("rsync", &b.rsync),
    ]
    .into_iter()
    .map(|(name, resolved)| {
        (
            name,
            format_resolved_value(&resolved.value, resolved.source, style),
        )
    })
    .collect::<Vec<_>>();
    write_kv_block(writer, style, 2, &binary_rows)?;

    write_section(writer, style, "Interpolation vars")?;
    if output.interpolation_vars.is_empty() {
        writeln!(writer, "  {}", style.muted("none"))?;
    } else {
        let var_rows: Vec<(String, String)> = output
            .interpolation_vars
            .iter()
            .map(|(key, value)| {
                let source = output
                    .interpolation_var_sources
                    .get(key)
                    .copied()
                    .unwrap_or(ValueSource::Builtin);
                (key.clone(), format_resolved_value(value, source, style))
            })
            .collect();
        write_kv_block(writer, style, 2, &var_rows)?;
    }
    Ok(())
}
