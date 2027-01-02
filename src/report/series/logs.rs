//! Bounded, directory-confined log excerpt extraction and tail warning/error
//! scanning for single-run reports.

use std::collections::BTreeSet;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use crate::insight::files::{LogSeverity, log_severity, strip_ansi_sequences};
use crate::job::{JobEvent, ServiceRuntimeStateFile, SubmissionRecord, log_dir_for_record};

use super::model::{ReportLogExcerpt, ReportLogFindingLine, ReportLogFindings};

/// Bytes of context read on each side of an event's log offset.
pub(super) const LOG_EXCERPT_RADIUS_BYTES: usize = 256;
/// How far an excerpt may grow to start and end on a line boundary.
pub(super) const LOG_EXCERPT_LINE_SEARCH_BYTES: usize = 2048;
/// Longest line an excerpt shows before it is cut with an ellipsis.
const LOG_EXCERPT_MAX_LINE_CHARS: usize = 400;
/// Warning and error lines are looked for in the last 4 MiB of a log: the
/// stretch the files inventory counts them over, so the listed lines are
/// among the counted ones.
pub(super) const LOG_FINDING_SCAN_TAIL_BYTES: u64 = 4 * 1024 * 1024;
/// Warning and error lines listed per log.
const LOG_FINDING_LINES_PER_LOG: usize = 5;

/// Log excerpts around the byte offsets the run's lifecycle events name.
///
/// The service name of an event is text from `events.jsonl`, which for an
/// archive replay somebody else wrote. A name is followed only when it can
/// name nothing but a file directly inside the log directory
/// ([`is_plain_log_name`]) and, where the record or the runtime state lists
/// the services of the run, is one of them; the file it names is read only
/// through [`confined_file`], inside the log directory.
pub(super) fn build_log_excerpts(
    record: &SubmissionRecord,
    runtime_state: Option<&ServiceRuntimeStateFile>,
    canonical_root: &Path,
    live: bool,
    events: &[JobEvent],
) -> Vec<ReportLogExcerpt> {
    let log_dir_raw = log_dir_for_record(record);
    let Some(log_dir) = (if live {
        fs::canonicalize(&log_dir_raw)
            .ok()
            .filter(|dir| dir.is_dir())
    } else {
        confined_dir(&log_dir_raw, canonical_root)
    }) else {
        return Vec::new();
    };
    let mut known_services: BTreeSet<&str> =
        record.service_logs.keys().map(String::as_str).collect();
    known_services.extend(
        runtime_state
            .iter()
            .flat_map(|state| state.services.iter())
            .map(|service| service.service_name.as_str()),
    );
    let mut seen = BTreeSet::new();
    let mut excerpts = Vec::new();
    for ev in events {
        let (Some(svc), Some(offset)) = (ev.service.as_deref(), ev.log_offset) else {
            continue;
        };
        if !is_plain_log_name(svc) || !(known_services.is_empty() || known_services.contains(svc)) {
            continue;
        }
        if !seen.insert((svc.to_string(), offset)) || excerpts.len() >= 24 {
            continue;
        }
        let Some(log_path) = confined_file(&log_dir.join(format!("{svc}.log")), &log_dir) else {
            continue;
        };
        let Some(window) = LogWindow::read_around(&log_path, offset) else {
            continue;
        };
        let lines = window.whole_lines_around(offset);
        if !lines.is_empty() {
            excerpts.push(ReportLogExcerpt {
                service: svc.to_string(),
                log_offset: offset,
                lines,
            });
        }
    }
    excerpts
}

/// True when `name` can name nothing but an entry directly inside a
/// directory: not empty, no path separator, no `..`, and not the directory
/// itself.
pub(super) fn is_plain_log_name(name: &str) -> bool {
    !name.is_empty() && name != "." && !name.contains(['/', '\\', '\0']) && !name.contains("..")
}

/// The canonical form of the directory `dir`, when it lies inside
/// `canonical_root`: the directory a report may open files of the run in.
pub(super) fn confined_dir(dir: &Path, canonical_root: &Path) -> Option<PathBuf> {
    let canonical = fs::canonicalize(dir).ok()?;
    (canonical.starts_with(canonical_root) && canonical.is_dir()).then_some(canonical)
}

/// The one way a report opens a file whose content it shows (a log, the
/// annotations) or digests: the canonical path of `path`, and only when that
/// is a regular file directly inside `canonical_dir` (see [`confined_dir`]).
///
/// Such a path is built from what the archive says (the record, the events),
/// and an archive replayed here may be somebody else's. Neither a name that
/// climbs out of the directory nor a symlink planted in it may lead to a file
/// elsewhere: its text would land in a report people publish.
pub(super) fn confined_file(path: &Path, canonical_dir: &Path) -> Option<PathBuf> {
    let canonical = fs::canonicalize(path).ok()?;
    (canonical.parent() == Some(canonical_dir) && canonical.is_file()).then_some(canonical)
}

/// The stretch of a log an excerpt is cut from: at most
/// [`LOG_EXCERPT_RADIUS_BYTES`] plus [`LOG_EXCERPT_LINE_SEARCH_BYTES`] on each
/// side of a byte offset, so a log is never read whole for six lines.
pub(super) struct LogWindow {
    pub(super) bytes: Vec<u8>,
    /// Position of `bytes[0]` in the log.
    start_in_log: u64,
    /// Length of the whole log.
    log_len: u64,
}

impl LogWindow {
    /// Reads the stretch of the log at `path` around byte `offset`.
    pub(super) fn read_around(path: &Path, offset: u64) -> Option<Self> {
        let mut file = fs::File::open(path).ok()?;
        let log_len = file.metadata().ok()?.len();
        let reach = (LOG_EXCERPT_RADIUS_BYTES + LOG_EXCERPT_LINE_SEARCH_BYTES) as u64;
        let pos = offset.min(log_len);
        let start_in_log = pos.saturating_sub(reach);
        let end_in_log = pos.saturating_add(reach).min(log_len);
        file.seek(SeekFrom::Start(start_in_log)).ok()?;
        let mut bytes = Vec::with_capacity((end_in_log - start_in_log) as usize);
        file.take(end_in_log - start_in_log)
            .read_to_end(&mut bytes)
            .ok()?;
        Some(Self {
            bytes,
            start_in_log,
            log_len,
        })
    }

    /// A whole log held in memory.
    #[cfg(test)]
    pub(super) fn whole(bytes: &[u8]) -> Self {
        Self {
            bytes: bytes.to_vec(),
            start_in_log: 0,
            log_len: bytes.len() as u64,
        }
    }

    /// Up to six lines around byte `offset` of the log, each a whole line:
    /// the window of [`LOG_EXCERPT_RADIUS_BYTES`] on each side grows to the
    /// nearest line boundaries. Where no boundary lies within
    /// [`LOG_EXCERPT_LINE_SEARCH_BYTES`], the line is cut and says so with an
    /// ellipsis. Terminal escape sequences are removed.
    pub(super) fn whole_lines_around(&self, offset: u64) -> Vec<String> {
        let bytes = self.bytes.as_slice();
        let starts_the_log = self.start_in_log == 0;
        let ends_the_log = self.start_in_log + bytes.len() as u64 >= self.log_len;
        let pos =
            (offset.min(self.log_len).saturating_sub(self.start_in_log) as usize).min(bytes.len());
        let window_start = pos.saturating_sub(LOG_EXCERPT_RADIUS_BYTES);
        let window_end = (pos + LOG_EXCERPT_RADIUS_BYTES).min(bytes.len());

        // Grow backwards to the start of the line the window begins in.
        let search_from = window_start.saturating_sub(LOG_EXCERPT_LINE_SEARCH_BYTES);
        let (start, cut_at_start) = match bytes[search_from..window_start]
            .iter()
            .rposition(|&byte| byte == b'\n')
        {
            Some(newline) => (search_from + newline + 1, false),
            None if search_from == 0 && starts_the_log => (0, false),
            None => (window_start, true),
        };
        // Grow forwards to the end of the line the window ends in.
        let search_to = (window_end + LOG_EXCERPT_LINE_SEARCH_BYTES).min(bytes.len());
        let (end, cut_at_end) = if window_end > 0 && bytes[window_end - 1] == b'\n' {
            (window_end, false)
        } else {
            match bytes[window_end..search_to]
                .iter()
                .position(|&byte| byte == b'\n')
            {
                Some(newline) => (window_end + newline, false),
                None if search_to == bytes.len() && ends_the_log => (bytes.len(), false),
                None => (window_end, true),
            }
        };
        if end <= start {
            return Vec::new();
        }
        excerpt_lines(bytes, start, end, pos, cut_at_start, cut_at_end)
    }
}

/// The lines of `bytes[start..end]` nearest to `pos`, at most six, without
/// terminal escape sequences and marked where a line was cut.
fn excerpt_lines(
    bytes: &[u8],
    start: usize,
    end: usize,
    pos: usize,
    cut_at_start: bool,
    cut_at_end: bool,
) -> Vec<String> {
    let text = String::from_utf8_lossy(&bytes[start..end]);
    let mut lines: Vec<String> = text
        .lines()
        .map(|line| shorten_log_line(&strip_ansi_sequences(line)))
        .collect();
    if cut_at_start && let Some(first) = lines.first_mut() {
        first.insert(0, '…');
    }
    if cut_at_end && let Some(last) = lines.last_mut() {
        last.push('…');
    }
    // Keep the lines nearest to the offset: the last of those before it and
    // the first of those after.
    let before = String::from_utf8_lossy(&bytes[start..pos.max(start)])
        .lines()
        .count();
    let first_kept = before.saturating_sub(3).min(lines.len().saturating_sub(6));
    lines.into_iter().skip(first_kept).take(6).collect()
}

/// Cuts an over-long log line and marks the cut with an ellipsis.
fn shorten_log_line(line: &str) -> String {
    if line.chars().count() <= LOG_EXCERPT_MAX_LINE_CHARS {
        return line.to_string();
    }
    let mut shortened: String = line.chars().take(LOG_EXCERPT_MAX_LINE_CHARS - 1).collect();
    shortened.push('…');
    shortened
}

/// Lists the first warning and error lines of every log exported with the
/// bundle, with their line numbers. Logs are opened only through
/// [`confined_file`]: a service log inside the log directory, the boundary
/// [`build_log_excerpts`] keeps too, and the batch log inside the directory
/// the record names for it. So the text is whatever the export left in the
/// bundle; a report whose bundle holds no logs lists nothing.
pub(super) fn build_log_findings(
    record: &SubmissionRecord,
    canonical_root: &Path,
    live: bool,
) -> Vec<ReportLogFindings> {
    let log_dir_raw = log_dir_for_record(record);
    let log_dir = if live {
        fs::canonicalize(&log_dir_raw)
            .ok()
            .filter(|dir| dir.is_dir())
    } else {
        confined_dir(&log_dir_raw, canonical_root)
    };
    let batch_dir = record.batch_log.parent().and_then(|dir| {
        if live {
            fs::canonicalize(dir).ok().filter(|d| d.is_dir())
        } else {
            confined_dir(dir, canonical_root)
        }
    });
    let mut logs: Vec<(&str, &Path, Option<&PathBuf>)> = record
        .service_logs
        .iter()
        .map(|(service, path)| (service.as_str(), path.as_path(), log_dir.as_ref()))
        .collect();
    logs.push(("batch", record.batch_log.as_path(), batch_dir.as_ref()));
    logs.into_iter()
        .filter_map(|(label, path, dir)| {
            let canonical = confined_file(path, dir?)?;
            let findings = scan_log_findings(label, &canonical)?;
            (!findings.lines.is_empty()).then_some(findings)
        })
        .collect()
}

/// Scans the last [`LOG_FINDING_SCAN_TAIL_BYTES`] of one log for warning and
/// error lines. When the file fits within the tail window, lines keep exact
/// 1-based line numbers; larger files seek directly to the tail in O(1) I/O
/// and record `line_number = 0`.
pub(super) fn scan_log_findings(label: &str, path: &Path) -> Option<ReportLogFindings> {
    let mut file = fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(LOG_FINDING_SCAN_TAIL_BYTES);

    let starts_on_line_boundary = if start > 0 {
        file.seek(SeekFrom::Start(start - 1)).ok()?;
        let mut prev = [0_u8; 1];
        file.read_exact(&mut prev).ok()?;
        prev[0] == b'\n'
    } else {
        true
    };
    let mut bytes = Vec::with_capacity((len - start) as usize);
    file.take(LOG_FINDING_SCAN_TAIL_BYTES)
        .read_to_end(&mut bytes)
        .ok()?;

    let text = String::from_utf8_lossy(&bytes);
    let mut errors: Vec<(usize, ReportLogFindingLine)> = Vec::new();
    let mut warnings: Vec<(usize, ReportLogFindingLine)> = Vec::new();
    let (mut error_lines, mut warning_lines) = (0_usize, 0_usize);
    for (index, line) in text.lines().enumerate() {
        // Drop the leading line only when the tail started mid-line; a line
        // beginning cleanly after `\n` is complete and must not be discarded.
        if start > 0 && index == 0 && !starts_on_line_boundary {
            continue;
        }
        let plain = strip_ansi_sequences(line);
        let (severity, kept, count) = match log_severity(&plain) {
            Some(severity @ LogSeverity::Error) => (severity, &mut errors, &mut error_lines),
            Some(severity @ LogSeverity::Warn) => (severity, &mut warnings, &mut warning_lines),
            None => continue,
        };
        *count += 1;
        if kept.len() < LOG_FINDING_LINES_PER_LOG {
            kept.push((
                index,
                ReportLogFindingLine {
                    line_number: if start == 0 { index as u64 + 1 } else { 0 },
                    severity,
                    text: shorten_log_line(plain.trim_end()),
                },
            ));
        }
    }
    let mut indexed = errors;
    let room = LOG_FINDING_LINES_PER_LOG.saturating_sub(indexed.len());
    indexed.extend(warnings.into_iter().take(room));
    indexed.sort_by_key(|(idx, _)| *idx);
    let lines = indexed.into_iter().map(|(_, line)| line).collect();
    Some(ReportLogFindings {
        label: label.to_string(),
        lines,
        error_lines,
        warning_lines,
    })
}
