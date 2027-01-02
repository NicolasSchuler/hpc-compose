//! Lifecycle event timeline renderer for `hpc-compose events`.

use std::io::{self, Write};

use crate::job::{JobEvent, JobEventsReport};
use crate::term::StyleContext;
use crate::time_util::format_duration_human;

use super::super::table::{Cell, Column, Table};

pub(crate) fn print_events_report(report: &JobEventsReport, verbose: bool) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    write_events_report(&mut stdout, &StyleContext::stdout(), report, verbose)
}

fn format_relative_elapsed(seconds: u64) -> String {
    if seconds < 3_600 {
        format!("+{}:{:02}", seconds / 60, seconds % 60)
    } else {
        format!(
            "+{}:{:02}:{:02}",
            seconds / 3_600,
            (seconds % 3_600) / 60,
            seconds % 60
        )
    }
}

fn format_utc_clock(unix_secs: u64) -> String {
    let sod = unix_secs % 86_400;
    format!(
        "{:02}:{:02}:{:02}Z",
        sod / 3_600,
        (sod % 3_600) / 60,
        sod % 60
    )
}

fn describe_event(ev: &JobEvent) -> String {
    let svc = ev.service.as_deref();
    let phase = ev.phase.as_deref();
    let mut desc = match ev.kind.as_str() {
        "job.started" => "job started".to_string(),
        "job.requeued" => "job requeued".to_string(),
        "job.graceful_stop_requested" => "graceful stop requested".to_string(),
        "job.complete_on_triggered" => match svc {
            Some(name) => format!("complete_on triggered by {name}"),
            None => "complete_on triggered".to_string(),
        },
        "job.signal_received" => match ev.signal.as_deref() {
            Some(sig) => format!("signal {sig} received"),
            None => "signal received".to_string(),
        },
        "job.signal_forwarded" => match ev.signal.as_deref() {
            Some(sig) => format!("signal {sig} forwarded"),
            None => "signal forwarded".to_string(),
        },
        "job.stage_out_failed" => "stage-out failed".to_string(),
        "job.finished" => {
            let mut parts = vec!["job finished".to_string()];
            if let Some(status) = ev.job_status.as_deref() {
                parts.push(status.to_string());
            }
            if let Some(code) = ev.exit_code {
                parts.push(format!("(exit {code})"));
            }
            parts.join(" ")
        }
        "service.started" => match svc {
            Some(name) => format!("{name} started"),
            None => "service started".to_string(),
        },
        "service.ready" => match svc {
            Some(name) => format!("{name} ready"),
            None => "service ready".to_string(),
        },
        "service.readiness_failed" => match svc {
            Some(name) => format!("{name} readiness failed"),
            None => "service readiness failed".to_string(),
        },
        "service.restart_requested" => match svc {
            Some(name) => format!("{name} restart requested"),
            None => "service restart requested".to_string(),
        },
        "service.backoff" => {
            let base = match svc {
                Some(name) => format!("{name} backoff"),
                None => "service backoff".to_string(),
            };
            match ev.backoff_seconds {
                Some(secs) => format!("{base} ({})", format_duration_human(secs)),
                None => base,
            }
        }
        "service.restarted" => match svc {
            Some(name) => format!("{name} restarted"),
            None => "service restarted".to_string(),
        },
        "service.exited" => {
            let mut base = match svc {
                Some(name) => format!("{name} exited"),
                None => "service exited".to_string(),
            };
            let mut details = Vec::new();
            if let Some(code) = ev.exit_code {
                details.push(format!("exit {code}"));
            }
            if let Some(reason) = ev.stop_reason.as_deref() {
                details.push(reason.to_string());
            }
            if !details.is_empty() {
                base.push_str(&format!(" ({})", details.join(", ")));
            }
            base
        }
        "phase.entered" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} started"),
                None => "phase started".to_string(),
            };
            if let Some(track) = ev.track.as_deref().filter(|t| *t != "main") {
                base.push_str(&format!(" [{track}]"));
            }
            base
        }
        "phase.exited" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} ended"),
                None => "phase ended".to_string(),
            };
            if let Some(elapsed) = ev.elapsed_seconds {
                base.push_str(&format!(" ({})", format_duration_human(elapsed)));
            }
            base
        }
        "phase.overrun" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} overrun"),
                None => "phase overrun".to_string(),
            };
            if let Some(elapsed) = ev.elapsed_seconds {
                base.push_str(&format!(" ({})", format_duration_human(elapsed)));
            }
            base
        }
        "phase.too_short" => {
            let mut base = match phase {
                Some(name) => format!("phase {name} too short"),
                None => "phase too short".to_string(),
            };
            if let Some(elapsed) = ev.elapsed_seconds {
                base.push_str(&format!(" ({})", format_duration_human(elapsed)));
            }
            base
        }
        other => {
            let mut base = other.to_string();
            if let Some(name) = svc {
                base.push_str(&format!(" {name}"));
            }
            if let Some(name) = phase {
                base.push_str(&format!(" {name}"));
            }
            base
        }
    };
    if let Some(node) = ev.node.as_deref() {
        desc.push_str(&format!(" on {node}"));
    }
    desc
}

pub(in crate::output) fn write_events_report(
    writer: &mut impl Write,
    style: &StyleContext,
    report: &JobEventsReport,
    verbose: bool,
) -> io::Result<()> {
    writeln!(
        writer,
        "Job {} events ({})",
        report.job_id,
        report.events_path.display()
    )?;
    if !report.present {
        writeln!(writer, "  (events.jsonl not present)")?;
        return Ok(());
    }
    if report.events.is_empty() {
        writeln!(
            writer,
            "  (no matching events; latest_seq={})",
            report.latest_seq
        )?;
        return Ok(());
    }
    let t0 = report.events.first().map(|ev| ev.ts_unix).unwrap_or(0);
    let mut rows = Vec::with_capacity(report.events.len());
    let mut prev_ts: Option<u64> = None;
    for ev in &report.events {
        let rel = format_relative_elapsed(ev.ts_unix.saturating_sub(t0));
        let clock = format_utc_clock(ev.ts_unix);
        let delta = match prev_ts {
            Some(prev) => format!(
                "(+{})",
                format_duration_human(ev.ts_unix.saturating_sub(prev))
            ),
            None => String::new(),
        };
        prev_ts = Some(ev.ts_unix);
        let desc = describe_event(ev);
        let meta = if verbose {
            let mut parts = vec![
                format!("#{:03}", ev.seq),
                format!("ts={}", ev.ts_unix),
                format!("attempt={}", ev.attempt),
            ];
            if let Some(offset) = ev.log_offset {
                parts.push(format!("log_offset={offset}"));
            }
            format!("[{}]", parts.join(" "))
        } else {
            String::new()
        };
        rows.push((rel, clock, delta, desc, meta));
    }
    let has_delta = rows.iter().any(|(_, _, delta, _, _)| !delta.is_empty());
    let mut columns = vec![Column::new("").right(), Column::new("")];
    if has_delta {
        columns.push(Column::new("").right());
    }
    columns.push(Column::new(""));
    if verbose {
        columns.push(Column::new(""));
    }
    let mut table = Table::new(columns).indent(2);
    for (rel, clock, delta, desc, meta) in rows {
        let mut cells = vec![Cell::plain(rel), Cell::muted(clock)];
        if has_delta {
            cells.push(Cell::muted(delta));
        }
        cells.push(Cell::plain(desc));
        if verbose {
            cells.push(Cell::muted(meta));
        }
        table.push_row(cells);
    }
    table.write(writer, style)?;
    if report.truncated {
        writeln!(
            writer,
            "  (output truncated; latest_seq={})",
            report.latest_seq
        )?;
    }
    if report.skipped_jsonl_lines > 0 {
        writeln!(
            writer,
            "  note: skipped {} malformed line(s) in events.jsonl",
            report.skipped_jsonl_lines
        )?;
    }
    Ok(())
}
