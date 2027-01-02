//! Service-table, array-task, and `ps` snapshot renderers for tracked runs.

use std::io::{self, Write};

use crate::job::{
    ArrayStatusSnapshot, PsServiceRow, PsSnapshot, StatusSnapshot, SubmissionRecord,
    scheduler_source_label,
};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::super::hints::{
    DiagnosisContext, diagnose_tracked_run, diagnosis_next_command_for_context,
};
use super::super::layout::{
    PLACEHOLDER, value_or_placeholder, write_empty_state, write_kv_block, write_section,
    write_verdict_line,
};
use super::super::table::{Cell, Column, Shrink, Table};

/// Prints `ps`; `diagnosis_context` enables the likely-cause/fix lines as in
/// status output.
pub(crate) fn print_ps_snapshot(
    snapshot: &PsSnapshot,
    verbose: bool,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    write_ps_snapshot(
        &mut io::stdout(),
        &StyleContext::stdout(),
        snapshot,
        verbose,
        diagnosis_context,
    )
}

/// Orders service rows in topological dependency order (matching `plan`) using
/// the tracked config snapshot, preserving original order as tie-breaker.
pub(super) fn ordered_service_rows<'a>(
    record: &SubmissionRecord,
    services: &'a [PsServiceRow],
) -> Vec<&'a PsServiceRow> {
    if services.len() <= 1 {
        return services.iter().collect();
    }
    let names: Vec<String> = services
        .iter()
        .map(|row| row.service_name.clone())
        .collect();
    let graph = crate::insight::service_graph::build_service_graph(record, &names);
    let position = |name: &str| {
        graph
            .nodes
            .iter()
            .position(|node| node.name == name)
            .unwrap_or(usize::MAX)
    };
    let mut ordered: Vec<&PsServiceRow> = services.iter().collect();
    ordered.sort_by_key(|row| position(&row.service_name));
    ordered
}

/// Writes the `Services:` table (running and finished jobs alike) followed by
/// per-service detail blocks for non-default failure policies, assertions,
/// and multi-node placement.
pub(super) fn write_status_services(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &StatusSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Services")?;
    if snapshot.services.is_empty() {
        return write_empty_state(writer, style, 2, "no service state recorded yet");
    }
    let ordered = ordered_service_rows(&snapshot.record, &snapshot.services);
    let mut table = Table::new(vec![
        Column::new("service"),
        Column::new("status"),
        Column::new("ready"),
        Column::new("exit").right(),
        Column::new("restarts").right(),
        Column::new("duration").right(),
    ])
    .indent(2);
    for service in &ordered {
        table.push_row(vec![
            Cell::plain(service.service_name.as_str()),
            service_status_cell(service),
            readiness_cell(service, snapshot.scheduler.terminal),
            exit_code_cell_for_service(service),
            restarts_cell(service),
            Cell::optional(service.duration_seconds.map(format_duration_human)),
        ]);
    }
    table.write(writer, style)?;
    for service in &ordered {
        let details = status_service_details(style, service);
        if details.is_empty() {
            continue;
        }
        writeln!(writer)?;
        writeln!(writer, "  {}", style.heading(&service.service_name))?;
        write_kv_block(writer, style, 4, &details)?;
    }
    Ok(())
}

/// Service status cell that presents intentional `complete_on` / teardown stops
/// cleanly instead of a raw failure-looking status.
fn service_status_cell(service: &PsServiceRow) -> Cell {
    match service.stop_reason.as_deref() {
        Some("completed_trigger" | "complete_on") => Cell::muted("stopped by complete_on"),
        Some("graceful_stop") => Cell::muted("stopped (graceful)"),
        Some("cleanup") => Cell::muted("stopped (cleanup)"),
        _ => Cell::service_status(service.status.as_deref().unwrap_or("unknown")),
    }
}

/// Readiness outcome for one service, shared across `status` and `ps`:
/// `passed`, `failed` (a finished job whose launcher reported it never became
/// healthy), `waiting` (running job still probing), `unchecked` (a finished
/// job with a configured probe but no recorded health result, so there is no
/// evidence either way), or the placeholder when no readiness check is
/// configured or known.
pub(in crate::output) fn readiness_cell(service: &PsServiceRow, terminal: bool) -> Cell {
    if service.readiness_configured == Some(false) {
        return Cell::placeholder();
    }
    let configured = service.readiness_configured == Some(true);
    match service.healthy {
        Some(true) => Cell::success("passed"),
        Some(false) if terminal => Cell::danger("failed"),
        None if configured && terminal => Cell::muted("unchecked"),
        _ if configured && !terminal => Cell::warning("waiting"),
        _ => Cell::placeholder(),
    }
}

/// Exit code cell that renders intentional supervisor stops (`0` or `SIGTERM`
/// from `complete_on` / teardown) cleanly while keeping crash and forced-kill
/// codes (`1`, `137`, `139`, etc.) highlighted as danger instead of masking
/// them as expected.
pub(in crate::output) fn exit_code_cell_for_service(service: &PsServiceRow) -> Cell {
    if service.stop_reason.is_some() {
        return match service.last_exit_code {
            Some(0) => Cell::plain("0"),
            Some(143) => Cell::muted("SIGTERM (expected)"),
            Some(code) => Cell::danger(code.to_string()),
            None => Cell::placeholder(),
        };
    }
    match service.last_exit_code {
        Some(0) => Cell::plain("0"),
        Some(code) => Cell::danger(code.to_string()),
        None => Cell::placeholder(),
    }
}

/// `count/max` when a restart budget exists, otherwise the bare count.
/// When manual restarts push the total above the automatic failure-restart
/// limit, displays `count (max auto max)` instead of a misleading `4/3`.
fn restarts_cell(service: &PsServiceRow) -> Cell {
    match (service.restart_count, service.max_restarts) {
        (Some(count), Some(max)) if max > 0 => {
            if count > max {
                Cell::plain(format!("{count} (max auto {max})"))
            } else {
                Cell::plain(format!("{count}/{max}"))
            }
        }
        (Some(count), _) => Cell::plain(count.to_string()),
        (None, _) => Cell::placeholder(),
    }
}

fn status_service_details(
    style: &StyleContext,
    service: &PsServiceRow,
) -> Vec<(&'static str, String)> {
    let mut details = Vec::new();
    if let Some(mode) = service
        .failure_policy_mode
        .as_deref()
        .filter(|mode| *mode != "fail_job")
    {
        let window = match (
            mode,
            service.window_seconds,
            service.max_restarts_in_window,
            service.restart_failures_in_window,
        ) {
            ("restart_on_failure", Some(window), Some(max), Some(failures)) => {
                format!(", {failures}/{max} failures in {window}s window")
            }
            _ => String::new(),
        };
        details.push(("failure policy", format!("{mode}{window}")));
    }
    if let Some(assertions) = &service.assertions
        && (assertions.configured || assertions.status.as_deref() != Some("none"))
    {
        let status = assertions.status.as_deref().unwrap_or("unknown");
        let mut text = format!(
            "{}  exit_code={} artifacts_contain={} duration={}/{}s",
            style.service_status(status),
            value_or_placeholder(assertions.expected_exit_code),
            assertions
                .artifacts_contain
                .as_deref()
                .unwrap_or(PLACEHOLDER),
            value_or_placeholder(assertions.duration_seconds),
            value_or_placeholder(assertions.max_duration_seconds),
        );
        for failure in &assertions.failures {
            text.push('\n');
            text.push_str(&format!("{} {failure}", style.danger(style.glyph_fail())));
        }
        details.push(("assertions", text));
    }
    if let Some(mode) = service.placement_mode.as_deref()
        && (mode != "primary_node" || service.nodes.is_some_and(|nodes| nodes > 1))
    {
        details.push((
            "placement",
            format!(
                "{mode} nodes={} ntasks={} ntasks_per_node={} nodelist={}",
                value_or_placeholder(service.nodes),
                value_or_placeholder(service.ntasks),
                value_or_placeholder(service.ntasks_per_node),
                service.nodelist.as_deref().unwrap_or(PLACEHOLDER),
            ),
        ));
    }
    details
}

pub(in crate::output) fn write_array_status(
    writer: &mut impl Write,
    style: &StyleContext,
    array: &ArrayStatusSnapshot,
) -> io::Result<()> {
    write_section(writer, style, "Array tasks")?;
    let mut pairs = vec![(
        "parent job",
        format!(
            "{}{}",
            array.parent_job_id,
            array
                .filtered_task_id
                .map(|task| format!(" (task {task})"))
                .unwrap_or_default()
        ),
    )];
    if let Some(reason) = &array.reason {
        pairs.push(("note", reason.clone()));
    }
    let counts = if array.state_counts.is_empty() {
        style.muted("none")
    } else {
        array
            .state_counts
            .iter()
            .map(|(state, count)| format!("{}={count}", style.scheduler_state(state)))
            .collect::<Vec<_>>()
            .join(" ")
    };
    pairs.push(("counts", counts));
    if let Some(rerun) = &array.rerun_array {
        pairs.push((
            "rerun failed",
            format!("slurm.array: \"{rerun}\" (or sbatch --array={rerun})"),
        ));
    }
    write_kv_block(writer, style, 2, &pairs)?;
    if array.tasks.is_empty() {
        return write_empty_state(writer, style, 2, "no array tasks reported");
    }
    writeln!(writer)?;
    let mut table = Table::new(vec![
        Column::new("task").right(),
        Column::new("state"),
        Column::new("source"),
        Column::new("exit"),
        Column::new("elapsed").right(),
        Column::new("reason").shrink(Shrink::End),
    ])
    .indent(2);
    for task in &array.tasks {
        table.push_row(vec![
            Cell::plain(
                task.task_id
                    .map(|value| value.to_string())
                    .unwrap_or_else(|| task.job_id_raw.clone()),
            ),
            Cell::scheduler_state(task.state.as_str()),
            Cell::muted(scheduler_source_label(task.source)),
            Cell::optional(task.exit_code.clone()),
            Cell::optional(task.elapsed.clone()),
            Cell::optional(task.reason.clone()),
        ]);
    }
    table.write(writer, style)
}

pub(in crate::output) fn write_ps_snapshot(
    writer: &mut impl Write,
    style: &StyleContext,
    snapshot: &PsSnapshot,
    verbose: bool,
    diagnosis_context: Option<DiagnosisContext<'_>>,
) -> io::Result<()> {
    let attempt = snapshot.attempt.map(|attempt| format!("attempt {attempt}"));
    write_verdict_line(
        writer,
        style,
        &snapshot.record.job_id,
        &snapshot.scheduler.state,
        Some(scheduler_source_label(snapshot.scheduler.source)),
        attempt.as_deref(),
    )?;
    if let Some(reason) = snapshot
        .queue_diagnostics
        .as_ref()
        .and_then(|queue| queue.pending_reason.as_deref())
    {
        write_kv_block(
            writer,
            style,
            2,
            &[("pending reason", style.warning(reason))],
        )?;
    }
    let failed = PsServiceRow::first_failed(&snapshot.services);
    if let Some(diagnosis_context) = diagnosis_context
        && let Some(diagnosis) = diagnose_tracked_run(
            snapshot.scheduler.attributed_state(),
            failed,
            snapshot.queue_diagnostics.as_ref(),
            &snapshot.record.job_id,
            diagnosis_context,
        )
    {
        let service = failed.map(|service| service.service_name.as_str());
        let mut rows = vec![
            ("likely cause", diagnosis.likely_cause),
            ("fix", diagnosis.fix),
        ];
        if let Some(next) = diagnosis_next_command_for_context(
            diagnosis.next_step,
            diagnosis_context,
            &snapshot.record.job_id,
            service,
        ) {
            rows.push(("next", next));
        }
        write_kv_block(writer, style, 2, &rows)?;
    }
    writeln!(writer)?;
    if snapshot.services.is_empty() {
        write_empty_state(writer, style, 2, "no service state recorded yet")?;
    } else {
        let ordered = ordered_service_rows(&snapshot.record, &snapshot.services);
        let mut columns = vec![
            Column::new("service"),
            Column::new("step").shrink(Shrink::End),
            Column::new("pid").right(),
            Column::new("ready"),
            Column::new("status"),
            Column::new("restarts").right(),
            Column::new("exit").right(),
        ];
        if verbose {
            columns.push(Column::new("log").shrink(Shrink::Middle));
        }
        let mut table = Table::new(columns).indent(2);
        for service in ordered {
            let mut row = vec![
                Cell::plain(service.service_name.as_str()),
                Cell::optional(service.step_name.clone()),
                Cell::optional(service.launcher_pid.map(|pid| pid.to_string())),
                readiness_cell(service, snapshot.scheduler.terminal),
                service_status_cell(service),
                restarts_cell(service),
                exit_code_cell_for_service(service),
            ];
            if verbose {
                row.push(Cell::muted(service.path.display().to_string()));
            }
            table.push_row(row);
        }
        table.write(writer, style)?;
    }
    writeln!(writer)?;
    writeln!(
        writer,
        "  {} {}",
        style.muted("logs:"),
        snapshot.log_dir.display()
    )
}
