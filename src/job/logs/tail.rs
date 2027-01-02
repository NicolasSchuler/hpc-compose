//! Service log selection, bounded tail reading, UTF-8-safe cursor streaming,
//! and stream sink traits.

use std::fs::{self, File};
#[cfg(test)]
use std::io::Write;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use regex::Regex;

use crate::job::model::{SchedulerSource, SubmissionRecord};
#[cfg(test)]
use crate::job::scheduler::scheduler_source_label;
use crate::time_util::system_time_to_unix;

/// Presentation sink receiving streamed service logs and grouped per-service
/// section headers from [`super::stream_logs_with_archive_mode`].
pub(crate) trait LogStreamSink {
    /// Writes a standalone informational line (for example, an archive-mode
    /// notice when no service logs were exported).
    fn write_notice_line(&mut self, line: &str) -> Result<()>;
    /// Starts one grouped per-service section in non-following multi-service mode.
    fn write_service_section_header(
        &mut self,
        service: &str,
        line_count: usize,
        first_section: bool,
    ) -> Result<()>;
    /// Writes one unprefixed body line inside a grouped per-service section.
    fn write_section_line(&mut self, line: &str) -> Result<()>;
    /// Writes one interleaved or followed line tagged with its `service`.
    fn write_prefixed_line(&mut self, service: &str, line: &str) -> Result<()>;
    /// Flushes buffered output to the underlying stream.
    fn flush(&mut self) -> Result<()>;
}

/// Presentation and transition-alert sink receiving line-mode watch events from
/// [`super::watch_submission_with_sink`].
pub(crate) trait WatchStreamSink: LogStreamSink {
    /// Announces that watching `job_id` has begun.
    fn on_watch_start(&mut self, job_id: &str);
    /// Reports a scheduler state or source transition.
    fn on_scheduler_state(&mut self, state: &str, source: SchedulerSource, detail: Option<&str>);
    /// Writes updated queue diagnostic lines.
    fn on_queue_diagnostics(&mut self, lines: &[String]) -> Result<()>;
    /// Reports an updated walltime progress percentage and summary.
    fn on_walltime_progress(&mut self, percent: u64, summary: &str);
    /// Returns `true` when the sink wants per-poll service readiness and
    /// failure signals for terminal notifications.
    fn wants_transition_signals(&self) -> bool {
        false
    }
    /// Delivers a scheduler/service transition snapshot to a notifier.
    fn on_transition_signal(
        &mut self,
        _state: &str,
        _terminal: bool,
        _failed: bool,
        _all_ready: bool,
        _alert: Option<&str>,
    ) {
    }
}

/// Unstyled writer-backed implementation of [`LogStreamSink`] and
/// [`WatchStreamSink`] for plain streaming and unit tests.
#[cfg(test)]
pub(crate) struct PlainLogSink<W: Write> {
    pub(super) writer: W,
}

#[cfg(test)]
impl<W: Write> PlainLogSink<W> {
    /// Wraps any [`Write`] destination in an unstyled log/watch sink.
    pub(crate) fn new(writer: W) -> Self {
        Self { writer }
    }

    pub(super) fn into_inner(self) -> W {
        self.writer
    }
}

#[cfg(test)]
impl<W: Write> LogStreamSink for PlainLogSink<W> {
    fn write_notice_line(&mut self, line: &str) -> Result<()> {
        writeln!(self.writer, "{line}").context("failed to write log output")
    }

    fn write_service_section_header(
        &mut self,
        service: &str,
        line_count: usize,
        first_section: bool,
    ) -> Result<()> {
        if !first_section {
            writeln!(self.writer).context("failed to write log output")?;
        }
        let noun = if line_count == 1 { "line" } else { "lines" };
        writeln!(self.writer, "-- {service} ({line_count} {noun}) --")
            .context("failed to write log output")
    }

    fn write_section_line(&mut self, line: &str) -> Result<()> {
        writeln!(self.writer, "{line}").context("failed to write log output")
    }

    fn write_prefixed_line(&mut self, service: &str, line: &str) -> Result<()> {
        writeln!(self.writer, "[{service}] {line}").context("failed to write log output")
    }

    fn flush(&mut self) -> Result<()> {
        self.writer.flush().context("failed to flush log output")
    }
}

#[cfg(test)]
impl<W: Write> WatchStreamSink for PlainLogSink<W> {
    fn on_watch_start(&mut self, job_id: &str) {
        let _ = writeln!(self.writer, "watching job {job_id}...");
    }

    fn on_scheduler_state(&mut self, state: &str, source: SchedulerSource, detail: Option<&str>) {
        let _ = writeln!(
            self.writer,
            "scheduler state: {state} ({})",
            scheduler_source_label(source)
        );
        if let Some(detail) = detail {
            let _ = writeln!(self.writer, "note: {detail}");
        }
        let _ = self.writer.flush();
    }

    fn on_queue_diagnostics(&mut self, lines: &[String]) -> Result<()> {
        for line in lines {
            writeln!(self.writer, "{line}").context("failed to write queue diagnostics")?;
        }
        self.writer
            .flush()
            .context("failed to flush queue diagnostics")
    }

    fn on_walltime_progress(&mut self, percent: u64, summary: &str) {
        let _ = writeln!(self.writer, "walltime: {percent}% {summary}");
        let _ = self.writer.flush();
    }
}

#[derive(Debug, Clone)]
pub(in crate::job) struct LogCursor {
    pub(in crate::job) service_name: String,
    pub(in crate::job) path: PathBuf,
    pub(in crate::job) offset: u64,
    pub(in crate::job) pending: Vec<u8>,
}

pub(super) const MAX_PENDING_LOG_LINE_BYTES: usize = 64 * 1024;

/// Options for printing tracked service logs.
#[derive(Debug, Clone, Default)]
pub struct LogPrintOptions {
    /// Optional service to select from the tracked service log map.
    pub service: Option<String>,
    /// Number of trailing lines to print before follow mode begins.
    pub lines: usize,
    /// Continue printing appended log output until interrupted.
    pub follow: bool,
    /// Optional Rust regex pattern applied to raw log lines.
    pub grep: Option<String>,
    /// Optional coarse lower bound based on the log file modification time.
    pub since_seconds: Option<u64>,
}

/// Resolve the ordered service log paths selected for a tracked submission.
pub fn selected_service_logs(
    record: &SubmissionRecord,
    service: Option<&str>,
) -> Result<Vec<(String, PathBuf)>> {
    if let Some(service) = service {
        let path = record.service_logs.get(service).cloned().with_context(|| {
            let available: Vec<&str> = record.service_logs.keys().map(String::as_str).collect();
            crate::suggest::unknown_name_in(
                "service",
                service,
                &format!("tracked job {}", record.job_id),
                &available,
            )
        })?;
        return Ok(vec![(service.to_string(), path)]);
    }
    let mut selected = Vec::with_capacity(record.service_logs.len());
    for (name, path) in &record.service_logs {
        selected.push((name.clone(), path.clone()));
    }
    Ok(selected)
}

#[cfg(test)]
pub(super) fn emit_initial_tail(
    selected: &[(String, PathBuf)],
    lines: usize,
    writer: &mut impl Write,
) -> Result<()> {
    let mut sink = PlainLogSink::new(writer);
    let _ = emit_initial_tail_filtered(selected, lines, None, None, &mut sink)?;
    Ok(())
}

/// Emits non-following multi-service logs grouped into one clean section per
/// service so chatty and quiet services are not interleaved by arbitrary line
/// index.
pub(super) fn emit_grouped_initial_tail_filtered(
    selected: &[(String, PathBuf)],
    lines: usize,
    grep: Option<&Regex>,
    since_cutoff: Option<u64>,
    sink: &mut dyn LogStreamSink,
) -> Result<()> {
    let tailed = selected
        .iter()
        .map(|(service, path)| {
            let lines = if log_file_is_recent_enough(path, since_cutoff) {
                tail_lines(path, lines)?
                    .into_iter()
                    .filter(|line| grep.is_none_or(|grep| grep.is_match(line)))
                    .collect::<Vec<_>>()
            } else {
                Vec::new()
            };
            Ok((service.clone(), lines))
        })
        .collect::<Result<Vec<_>>>()?;
    let mut emitted_section = false;
    for (service, svc_lines) in &tailed {
        if svc_lines.is_empty() {
            continue;
        }
        sink.write_service_section_header(service, svc_lines.len(), !emitted_section)?;
        emitted_section = true;
        for line in svc_lines {
            sink.write_section_line(line)?;
        }
    }
    Ok(())
}

pub(super) fn emit_initial_tail_filtered(
    selected: &[(String, PathBuf)],
    lines: usize,
    grep: Option<&Regex>,
    since_cutoff: Option<u64>,
    sink: &mut dyn LogStreamSink,
) -> Result<Vec<LogCursor>> {
    let mut tailed = Vec::with_capacity(selected.len());
    let mut cursors = Vec::with_capacity(selected.len());
    for (service, path) in selected {
        let (svc_lines, end_offset) = if log_file_is_recent_enough(path, since_cutoff) {
            let (raw_lines, end_offset) = tail_lines_with_end_offset(path, lines)?;
            let filtered = raw_lines
                .into_iter()
                .filter(|line| grep.is_none_or(|grep| grep.is_match(line)))
                .collect::<Vec<_>>();
            (filtered, end_offset)
        } else {
            let offset = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            (Vec::new(), offset)
        };
        tailed.push((service.clone(), svc_lines));
        cursors.push(LogCursor {
            service_name: service.clone(),
            path: path.clone(),
            offset: end_offset,
            pending: Vec::new(),
        });
    }
    let max_len = tailed
        .iter()
        .map(|(_, lines)| lines.len())
        .max()
        .unwrap_or(0);
    for index in 0..max_len {
        for (service, lines) in &tailed {
            if let Some(line) = lines.get(index) {
                sink.write_prefixed_line(service, line)?;
            }
        }
    }
    Ok(cursors)
}

fn log_file_is_recent_enough(path: &Path, since_cutoff: Option<u64>) -> bool {
    let Some(since_cutoff) = since_cutoff else {
        return true;
    };
    fs::metadata(path)
        .ok()
        .and_then(|metadata| metadata.modified().ok())
        .and_then(system_time_to_unix)
        .is_some_and(|updated_at| updated_at >= since_cutoff)
}

#[cfg(test)]
pub(super) fn build_cursors(selected: &[(String, PathBuf)]) -> Vec<LogCursor> {
    let mut cursors = Vec::with_capacity(selected.len());
    for (service_name, path) in selected {
        let offset = match fs::metadata(path) {
            Ok(meta) => meta.len(),
            Err(_) => 0,
        };
        cursors.push(LogCursor {
            service_name: service_name.clone(),
            path: path.clone(),
            offset,
            pending: Vec::new(),
        });
    }
    cursors
}

#[cfg(test)]
pub(super) fn drain_log_cursors(
    cursors: &mut [LogCursor],
    writer: &mut impl Write,
) -> Result<bool> {
    let mut sink = PlainLogSink::new(writer);
    drain_log_cursors_filtered(cursors, None, &mut sink)
}

pub(super) fn drain_log_cursors_filtered(
    cursors: &mut [LogCursor],
    grep: Option<&Regex>,
    sink: &mut dyn LogStreamSink,
) -> Result<bool> {
    let mut emitted = false;
    for cursor in cursors {
        for line in read_new_lines(cursor)? {
            if grep.is_some_and(|grep| !grep.is_match(&line)) {
                continue;
            }
            sink.write_prefixed_line(&cursor.service_name, &line)?;
            emitted = true;
        }
    }
    Ok(emitted)
}

pub(super) fn flush_pending_cursor_line(cursor: &mut LogCursor) -> Option<String> {
    let mut pending = std::mem::take(&mut cursor.pending);
    while pending.last() == Some(&b'\r') {
        pending.pop();
    }
    (!pending.is_empty()).then(|| String::from_utf8_lossy(&pending).into_owned())
}

pub(super) fn flush_pending_cursors_filtered(
    cursors: &mut [LogCursor],
    grep: Option<&Regex>,
    sink: &mut dyn LogStreamSink,
) -> Result<bool> {
    let mut emitted = false;
    for cursor in cursors {
        if let Some(line) = flush_pending_cursor_line(cursor) {
            if grep.is_some_and(|grep| !grep.is_match(&line)) {
                continue;
            }
            sink.write_prefixed_line(&cursor.service_name, &line)?;
            emitted = true;
        }
    }
    Ok(emitted)
}

/// Finds a byte index `<= max_len` that does not split a trailing multi-byte
/// UTF-8 codepoint (walking back at most 3 bytes for an incomplete UTF-8 lead
/// sequence).
pub(super) fn utf8_safe_split_point(bytes: &[u8], max_len: usize) -> usize {
    let limit = max_len.min(bytes.len());
    if limit == 0 {
        return 0;
    }
    let inspect_start = limit.saturating_sub(4);
    match std::str::from_utf8(&bytes[inspect_start..limit]) {
        Ok(_) => limit,
        Err(err) => {
            if err.error_len().is_none() {
                let split = inspect_start + err.valid_up_to();
                if split > 0 { split } else { limit }
            } else {
                limit
            }
        }
    }
}

pub(crate) fn read_new_lines(cursor: &mut LogCursor) -> Result<Vec<String>> {
    let Ok(mut file) = File::open(&cursor.path) else {
        return Ok(Vec::new());
    };
    let len = file
        .metadata()
        .context(format!(
            "failed to read metadata for {}",
            cursor.path.display()
        ))?
        .len();
    if cursor.offset > len {
        cursor.offset = 0;
        cursor.pending.clear();
    }
    if cursor.offset == len {
        return Ok(Vec::new());
    }

    file.seek(SeekFrom::Start(cursor.offset))
        .context(format!("failed to seek {}", cursor.path.display()))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .context(format!("failed to read {}", cursor.path.display()))?;
    cursor.offset = cursor.offset.saturating_add(bytes.len() as u64);

    let mut combined = std::mem::take(&mut cursor.pending);
    combined.extend_from_slice(&bytes);
    let mut lines = Vec::new();

    if combined.is_empty() {
        return Ok(lines);
    }

    let mut line_start = 0usize;
    let mut idx = 0usize;
    while idx < combined.len() {
        match combined[idx] {
            b'\n' => {
                let line_end = if idx > line_start && combined[idx - 1] == b'\r' {
                    idx - 1
                } else {
                    idx
                };
                lines.push(String::from_utf8_lossy(&combined[line_start..line_end]).into_owned());
                line_start = idx + 1;
                idx += 1;
            }
            b'\r' => {
                if idx + 1 < combined.len() {
                    if combined[idx + 1] == b'\n' {
                        // Let the `\n` branch emit this `\r\n` line cleanly.
                        idx += 1;
                    } else {
                        // Standalone `\r` progress update followed by more bytes.
                        lines
                            .push(String::from_utf8_lossy(&combined[line_start..idx]).into_owned());
                        line_start = idx + 1;
                        idx += 1;
                    }
                } else {
                    // Trailing `\r` at buffer end may be the start of `\r\n`
                    // split across polls; retain it in `cursor.pending`.
                    break;
                }
            }
            _ => idx += 1,
        }
    }

    let mut remaining = &combined[line_start..];
    while remaining.len() > MAX_PENDING_LOG_LINE_BYTES {
        let split = utf8_safe_split_point(remaining, MAX_PENDING_LOG_LINE_BYTES);
        let chunk = remaining[..split]
            .strip_suffix(b"\r")
            .unwrap_or(&remaining[..split]);
        lines.push(String::from_utf8_lossy(chunk).into_owned());
        remaining = &remaining[split..];
    }
    cursor.pending = remaining.to_vec();

    Ok(lines)
}

pub(crate) fn tail_lines(path: &Path, lines: usize) -> Result<Vec<String>> {
    tail_lines_with_end_offset(path, lines).map(|(collected, _)| collected)
}

pub(super) fn tail_lines_with_end_offset(path: &Path, lines: usize) -> Result<(Vec<String>, u64)> {
    if fs::metadata(path).is_ok_and(|meta| !meta.is_file()) {
        bail!("expected a regular log file: {}", path.display());
    }
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok((Vec::new(), 0)),
        Err(err) => {
            return Err(err).with_context(|| format!("failed to open {}", path.display()));
        }
    };
    let file_len = file
        .metadata()
        .with_context(|| format!("failed to read metadata for {}", path.display()))?
        .len();
    if lines == 0 || file_len == 0 {
        return Ok((Vec::new(), file_len));
    }

    const TAIL_CHUNK_SIZE: u64 = 16 * 1024;
    let mut position = file_len;
    let mut newline_count = 0usize;
    let mut chunks = Vec::new();
    while position > 0 && newline_count <= lines {
        let read_len = position.min(TAIL_CHUNK_SIZE) as usize;
        position -= read_len as u64;
        let mut chunk = vec![0_u8; read_len];
        file.seek(SeekFrom::Start(position))
            .with_context(|| format!("failed to seek {}", path.display()))?;
        file.read_exact(&mut chunk)
            .with_context(|| format!("failed to read {}", path.display()))?;
        newline_count += chunk.iter().filter(|byte| **byte == b'\n').count();
        chunks.push(chunk);
    }

    let total_len = chunks.iter().map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(total_len);
    for chunk in chunks.iter().rev() {
        bytes.extend_from_slice(chunk);
    }
    let raw = String::from_utf8_lossy(&bytes);
    let mut collected = raw.lines().map(|line| line.to_string()).collect::<Vec<_>>();
    if collected.len() > lines {
        collected.drain(0..(collected.len() - lines));
    }
    Ok((collected, file_len))
}
