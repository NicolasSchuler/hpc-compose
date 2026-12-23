//! Bounded incremental log reads and shared search semantics.

use super::text::{
    has_visible_text, pad_line, sanitize_log_line, sanitize_log_segment, sanitize_plain_text,
    strip_ansi,
};
use super::widgets::{Glyphs, ellipsize_middle};
use crate::job::observations::PsServiceRow;
use crate::term::StyleContext;
use anyhow::{Context, Result};
use std::fs::File;
use std::io;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use unicode_width::UnicodeWidthStr;

/// Lines retained per log view (selected service or merged view).
pub(super) const DEFAULT_LOG_RING_CAPACITY: usize = 2000;

/// An unterminated tail longer than this is committed as a line so a progress
/// bar that never prints a newline cannot grow memory without bound.
pub(super) const MAX_PENDING_LOG_BYTES: usize = 64 * 1024;
/// Upper bound on bytes read from one log file per tail tick.
const MAX_LOG_READ_BYTES: u64 = 4 * 1024 * 1024;
/// Upper bound on bytes read from the end of a log to seed a view (or the
/// exit tail), independent of the line count, so a log without newlines or
/// one rewritten only with `\r` is never loaded in full.
pub(super) const MAX_SEED_BYTES: u64 = 512 * 1024;

/// Keeps only what the pending bytes of an unterminated line still need, so a
/// progress bar updated thousands of times without a newline stays small: the
/// live segment after the final `\r` and, while that segment shows nothing (a
/// bare `\r`, or an erase such as `\r\x1b[K`), the newest earlier segment with
/// visible text, which [`sanitize_log_line`] then displays.
pub(super) fn compact_pending(pending: &mut Vec<u8>) {
    let Some(last_cr) = pending.iter().rposition(|byte| *byte == b'\r') else {
        return;
    };
    let live = last_cr + 1;
    if segment_bytes_visible(&pending[live..]) {
        pending.drain(..live);
        return;
    }
    let mut end = last_cr;
    let visible = loop {
        let start = pending[..end]
            .iter()
            .rposition(|byte| *byte == b'\r')
            .map_or(0, |index| index + 1);
        if segment_bytes_visible(&pending[start..end]) {
            break Some(start..end);
        }
        if start == 0 {
            break None;
        }
        end = start - 1;
    };
    let mut compacted = Vec::new();
    if let Some(range) = visible {
        compacted.extend_from_slice(&pending[range]);
        compacted.push(b'\r');
    }
    compacted.extend_from_slice(&pending[live..]);
    *pending = compacted;
}

fn segment_bytes_visible(segment: &[u8]) -> bool {
    has_visible_text(&sanitize_log_segment(&String::from_utf8_lossy(segment)))
}

/// Why a followed log restarted from its beginning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LogRestart {
    /// A different file now sits at the path (rotation, an atomic rename,
    /// or the path vanished and came back).
    Replaced,
    /// The same file shrank below what was already read, or its start was
    /// rewritten in place (copy-and-truncate rotation).
    Truncated,
}

impl LogRestart {
    /// The marker line the log view shows where the new content starts.
    pub(super) fn marker(self) -> &'static str {
        match self {
            Self::Replaced => "--- log file replaced; following the new file from its start ---",
            Self::Truncated => {
                "--- log file truncated or rewritten; reading it again from its start ---"
            }
        }
    }
}

/// Output of one incremental read of a log file.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct TailRead {
    /// Newly completed, sanitized lines.
    pub(super) lines: Vec<String>,
    /// Sanitized preview of the unterminated tail, if any.
    pub(super) partial: Option<String>,
    /// Set when this read started over at the beginning of the file; the
    /// lines then come from the new content.
    pub(super) restarted: Option<LogRestart>,
}

/// Device and inode of a file, which change when another file is renamed
/// over the path even if its size matches what was already read.
#[cfg(unix)]
fn file_identity(meta: &std::fs::Metadata) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt;
    Some((meta.dev(), meta.ino()))
}

#[cfg(not(unix))]
fn file_identity(_meta: &std::fs::Metadata) -> Option<(u64, u64)> {
    None
}

/// Incremental reader for one append-only log file.
#[derive(Debug, Clone)]
pub(super) struct LogTail {
    pub(super) path: PathBuf,
    pub(super) offset: u64,
    pub(super) pending: Vec<u8>,
    /// Identity of the file the offset belongs to; kept while the path is
    /// missing so a file that comes back is read as a new one.
    identity: Option<(u64, u64)>,
    /// The file's first bytes as last read: a different start at the same
    /// or a larger size means the file was rewritten in place.
    head: Vec<u8>,
}

/// Leading bytes compared to notice a log rewritten in place.
const LOG_HEAD_BYTES: usize = 64;

/// The first `len` bytes of `file` (fewer at its end).
fn read_head(file: &mut File, len: usize) -> io::Result<Vec<u8>> {
    file.seek(SeekFrom::Start(0))?;
    let mut head = Vec::with_capacity(len);
    file.by_ref().take(len as u64).read_to_end(&mut head)?;
    Ok(head)
}

impl LogTail {
    pub(super) fn new(path: PathBuf) -> Self {
        Self {
            path,
            offset: 0,
            pending: Vec::new(),
            identity: None,
            head: Vec::new(),
        }
    }

    /// Reads bytes appended since the last poll. A different file at the path
    /// (rotation or an atomic replace, even one of equal size) or a file that
    /// shrank restarts from the beginning, dropping any partial line, and
    /// says so in [`TailRead::restarted`]; a missing file is not an error.
    pub(super) fn poll(&mut self) -> Result<TailRead> {
        if self.path.as_os_str().is_empty() {
            return Ok(TailRead::default());
        }
        match std::fs::metadata(&self.path) {
            Ok(meta) if meta.is_file() => {}
            Ok(_) => {
                // Never open FIFOs, sockets, device nodes, or directories on the UI thread.
                self.offset = 0;
                self.pending.clear();
                self.head.clear();
                return Ok(TailRead::default());
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.offset = 0;
                self.pending.clear();
                self.head.clear();
                return Ok(TailRead::default());
            }
            Err(err) => {
                return Err(err).with_context(|| {
                    format!("failed to read metadata for {}", self.path.display())
                });
            }
        }
        let mut file = match File::open(&self.path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                self.offset = 0;
                self.pending.clear();
                self.head.clear();
                return Ok(TailRead::default());
            }
            Err(err) => {
                return Err(err).with_context(|| format!("failed to open {}", self.path.display()));
            }
        };
        let meta = file
            .metadata()
            .with_context(|| format!("failed to read metadata for {}", self.path.display()))?;
        let len = meta.len();
        let identity = file_identity(&meta);
        let mut restarted = None;
        if self.identity.is_some() && identity != self.identity {
            restarted = Some(LogRestart::Replaced);
        } else {
            // Shorter than what was read, or a different start: truncated
            // or rewritten in place.
            let rewritten = len < self.offset
                || (!self.head.is_empty()
                    && read_head(&mut file, self.head.len())
                        .with_context(|| format!("failed to read {}", self.path.display()))?
                        != self.head);
            if rewritten {
                restarted = Some(LogRestart::Truncated);
            }
        }
        self.identity = identity;
        if restarted.is_some() {
            self.offset = 0;
            self.pending.clear();
            self.head.clear();
        }
        if len > self.offset {
            let to_read = (len - self.offset).min(MAX_LOG_READ_BYTES);
            file.seek(SeekFrom::Start(self.offset))
                .with_context(|| format!("failed to seek {}", self.path.display()))?;
            let mut chunk = Vec::with_capacity(to_read as usize);
            file.by_ref()
                .take(to_read)
                .read_to_end(&mut chunk)
                .with_context(|| format!("failed to read {}", self.path.display()))?;
            self.offset += chunk.len() as u64;
            self.pending.extend_from_slice(&chunk);
        }
        let head_len = LOG_HEAD_BYTES.min(usize::try_from(self.offset).unwrap_or(usize::MAX));
        if self.head.len() < head_len {
            self.head = read_head(&mut file, head_len)
                .with_context(|| format!("failed to read {}", self.path.display()))?;
        }
        let mut read = self.drain_pending();
        read.restarted = restarted;
        Ok(read)
    }

    fn drain_pending(&mut self) -> TailRead {
        let mut lines = Vec::new();
        if let Some(last_newline) = self.pending.iter().rposition(|byte| *byte == b'\n') {
            let complete: Vec<u8> = self.pending.drain(..=last_newline).collect();
            for raw in complete[..complete.len() - 1].split(|byte| *byte == b'\n') {
                lines.push(sanitize_log_line(&String::from_utf8_lossy(raw)));
            }
        }
        compact_pending(&mut self.pending);
        if self.pending.len() > MAX_PENDING_LOG_BYTES {
            lines.push(sanitize_log_line(&String::from_utf8_lossy(&self.pending)));
            self.pending.clear();
        }
        let partial = (!self.pending.is_empty())
            .then(|| sanitize_log_line(&String::from_utf8_lossy(&self.pending)))
            .filter(|line| !line.is_empty());
        TailRead {
            lines,
            partial,
            restarted: None,
        }
    }
}

/// Seeds a view with the last `max_lines` complete lines of `path`, reading at
/// most [`MAX_SEED_BYTES`] from its end.
///
/// The returned tail sits at EOF with any unterminated final line already
/// pending (compacted and bounded), so a live progress bar keeps updating in
/// place instead of being frozen in the seed, and tailing never re-reads the
/// file from the start, even when it contains no newline at all. When the
/// byte bound skipped older content the requested lines would have covered,
/// the first seeded line says so.
pub(super) fn seed_log_tail(path: &Path, max_lines: usize) -> Result<(Vec<String>, LogTail)> {
    let mut tail = LogTail::new(path.to_path_buf());
    if path.as_os_str().is_empty() {
        return Ok((Vec::new(), tail));
    }
    match std::fs::metadata(path) {
        Ok(meta) if meta.is_file() => {}
        Ok(_) => return Ok((Vec::new(), tail)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), tail)),
        Err(err) => {
            return Err(err)
                .with_context(|| format!("failed to read metadata for {}", path.display()));
        }
    }
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok((Vec::new(), tail)),
        Err(err) => return Err(err).with_context(|| format!("failed to open {}", path.display())),
    };
    let meta = file
        .metadata()
        .with_context(|| format!("failed to read metadata for {}", path.display()))?;
    tail.identity = file_identity(&meta);
    let len = meta.len();
    if len == 0 {
        return Ok((Vec::new(), tail));
    }
    const CHUNK: u64 = 16 * 1024;
    let floor = len.saturating_sub(MAX_SEED_BYTES);
    let mut position = len;
    let mut newlines = 0usize;
    let mut chunks = Vec::new();
    while position > floor && newlines <= max_lines {
        let read_len = (position - floor).min(CHUNK);
        position -= read_len;
        let mut chunk = vec![0u8; read_len as usize];
        file.seek(SeekFrom::Start(position))
            .with_context(|| format!("failed to seek {}", path.display()))?;
        file.read_exact(&mut chunk)
            .with_context(|| format!("failed to read {}", path.display()))?;
        newlines += chunk.iter().filter(|byte| **byte == b'\n').count();
        chunks.push(chunk);
    }
    let mut bytes = Vec::with_capacity((len - position) as usize);
    for chunk in chunks.iter().rev() {
        bytes.extend_from_slice(chunk);
    }
    let (mut lines, partial) = match bytes.iter().rposition(|byte| *byte == b'\n') {
        Some(index) => {
            let mut lines = bytes[..index]
                .split(|byte| *byte == b'\n')
                .map(|raw| sanitize_log_line(&String::from_utf8_lossy(raw)))
                .collect::<Vec<_>>();
            if position > 0 && !lines.is_empty() {
                // The first segment may start mid-line.
                lines.remove(0);
            }
            (lines, &bytes[index + 1..])
        }
        None => (Vec::new(), &bytes[..]),
    };
    if lines.len() > max_lines {
        lines.drain(..lines.len() - max_lines);
    }
    // Stopping at the byte bound before finding enough newlines means older
    // content (possibly the start of the pending line) was never read.
    if position > 0 && newlines <= max_lines && max_lines > 0 {
        lines.insert(
            0,
            format!(
                "\u{2026} older output not shown: seeded from the last {} KiB of this log",
                MAX_SEED_BYTES / 1024
            ),
        );
    }
    tail.offset = len;
    tail.pending = bounded_pending(partial);
    Ok((lines, tail))
}

/// Reads the newest `max_lines` lines of `path` from its end, including an
/// unterminated final line, within the same byte bound as [`seed_log_tail`].
/// Returns `None` when the file cannot be read.
pub(super) fn read_log_suffix(path: &Path, max_lines: usize) -> Option<Vec<String>> {
    let (mut lines, mut tail) = seed_log_tail(path, max_lines).ok()?;
    let rest = tail.drain_pending();
    lines.extend(rest.lines);
    lines.extend(rest.partial);
    let start = lines.len().saturating_sub(max_lines);
    Some(lines.split_off(start))
}

/// Compacts an unterminated line for [`LogTail::pending`] and keeps at most
/// its newest [`MAX_PENDING_LOG_BYTES`], cut at a UTF-8 character boundary.
fn bounded_pending(partial: &[u8]) -> Vec<u8> {
    let mut pending = partial.to_vec();
    compact_pending(&mut pending);
    if pending.len() > MAX_PENDING_LOG_BYTES {
        let mut start = pending.len() - MAX_PENDING_LOG_BYTES;
        while start < pending.len() && pending[start] & 0xC0 == 0x80 {
            start += 1;
        }
        pending.drain(..start);
    }
    pending
}

/// Fixed-capacity line buffer. Lines are appended to a `Vec` and the front is
/// trimmed in amortized batches, so the visible window is always a contiguous
/// slice of exactly the newest `capacity` lines.
#[derive(Debug, Clone)]
pub(super) struct LogRing {
    pub(super) lines: Vec<String>,
    pub(super) capacity: usize,
}

impl LogRing {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            lines: Vec::new(),
            capacity: capacity.max(1),
        }
    }

    /// Appends a line and returns how many old lines left the visible window.
    pub(super) fn push(&mut self, line: String) -> usize {
        let before = self.len();
        self.lines.push(line);
        let slack = self.capacity / 4 + 1;
        if self.lines.len() > self.capacity + slack {
            let excess = self.lines.len() - self.capacity;
            self.lines.drain(..excess);
        }
        (before + 1).saturating_sub(self.len())
    }

    pub(super) fn lines(&self) -> &[String] {
        let excess = self.lines.len().saturating_sub(self.capacity);
        &self.lines[excess..]
    }

    pub(super) fn len(&self) -> usize {
        self.lines.len().min(self.capacity)
    }
}

/// What one tail tick changed in a log view.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct TailUpdate {
    pub(super) new_lines: usize,
    pub(super) evicted: usize,
    pub(super) partials_before: usize,
    pub(super) partials_after: usize,
    partial_changed: bool,
    pub(super) error: Option<String>,
}

impl TailUpdate {
    pub(super) fn changed(&self) -> bool {
        self.new_lines > 0 || self.partial_changed || self.partials_before != self.partials_after
    }
}

/// Live log view for the selected service.
#[derive(Debug, Clone)]
pub(super) struct ServiceLog {
    pub(super) service_name: String,
    pub(super) path: PathBuf,
    pub(super) tail: LogTail,
    pub(super) ring: LogRing,
    pub(super) partial: Option<String>,
}

impl ServiceLog {
    pub(super) fn seed(row: Option<&PsServiceRow>, seed_lines: usize) -> Self {
        let capacity = seed_lines.max(DEFAULT_LOG_RING_CAPACITY);
        let (service_name, path) = match row {
            Some(row) => (row.service_name.clone(), row.path.clone()),
            None => (String::new(), PathBuf::new()),
        };
        let (lines, tail) = seed_log_tail(&path, seed_lines)
            .unwrap_or_else(|_| (Vec::new(), LogTail::new(path.clone())));
        let mut ring = LogRing::new(capacity);
        for line in lines {
            ring.push(line);
        }
        let mut log = Self {
            service_name,
            path,
            tail,
            ring,
            partial: None,
        };
        // Pick up an unterminated tail immediately.
        let _ = log.poll();
        log
    }

    /// Re-seeds when the selected service or its log path changed; returns
    /// whether it did.
    pub(super) fn reseed_if_needed(
        &mut self,
        row: Option<&PsServiceRow>,
        seed_lines: usize,
    ) -> bool {
        let matches = match row {
            Some(row) => self.service_name == row.service_name && self.path == row.path,
            None => self.service_name.is_empty(),
        };
        if !matches {
            *self = Self::seed(row, seed_lines);
        }
        !matches
    }

    pub(super) fn poll(&mut self) -> TailUpdate {
        let partials_before = usize::from(self.partial.is_some());
        match self.tail.poll() {
            Ok(read) => {
                let mut update = TailUpdate {
                    partials_before,
                    ..TailUpdate::default()
                };
                let marker = read.restarted.map(|restart| restart.marker().to_string());
                for line in marker.into_iter().chain(read.lines) {
                    update.evicted += self.ring.push(line);
                    update.new_lines += 1;
                }
                update.partial_changed = self.partial != read.partial;
                self.partial = read.partial;
                update.partials_after = usize::from(self.partial.is_some());
                update
            }
            Err(err) => TailUpdate {
                partials_before,
                partials_after: partials_before,
                error: Some(format!("{err:#}")),
                ..TailUpdate::default()
            },
        }
    }

    /// The newest `count` lines, including the live partial line.
    pub(super) fn last_lines(&self, count: usize) -> Vec<String> {
        let mut lines = self.ring.lines().to_vec();
        if let Some(partial) = &self.partial {
            lines.push(partial.clone());
        }
        let start = lines.len().saturating_sub(count);
        lines.split_off(start)
    }
}

/// One source feeding the merged all-services view.
#[derive(Debug, Clone)]
struct AllLogSource {
    name: String,
    /// The distinct label its lines carry (`distr…worker-a`).
    label: String,
    /// Position in the job's name order, which picks the prefix color.
    index: usize,
    tail: LogTail,
    partial: Option<String>,
}

/// Widest service label in the merged view's line prefix.
const MAX_LOG_LABEL_WIDTH: usize = 16;

/// Labels for the merged view's line prefixes, at most `width` cells and
/// distinct from each other: a long name keeps its start and its
/// distinguishing end (`distr…worker-a`); names that still collide are
/// numbered by their place in the service list (`3:distr…orker`).
pub(super) fn distinct_service_labels(names: &[&str], width: usize, g: &Glyphs) -> Vec<String> {
    let width = width.max(1);
    let mut labels = names
        .iter()
        .map(|name| ellipsize_middle(&sanitize_plain_text(name), width, g))
        .collect::<Vec<_>>();
    let duplicated = labels
        .iter()
        .map(|label| labels.iter().filter(|other| *other == label).count() > 1)
        .collect::<Vec<_>>();
    for (index, label) in labels.iter_mut().enumerate() {
        if duplicated[index] {
            let number = format!("{}:", index + 1);
            let room = width.saturating_sub(number.len()).max(1);
            *label = format!(
                "{number}{}",
                ellipsize_middle(&sanitize_plain_text(names[index]), room, g)
            );
        }
    }
    labels
}

/// Merged, arrival-ordered log view across every tracked service. Built only
/// while the `All` view is open. Historical seed lines are grouped per
/// service; everything tailed afterwards is interleaved in arrival order.
#[derive(Debug, Clone)]
pub(super) struct AllLogs {
    sources: Vec<AllLogSource>,
    paths: Vec<PathBuf>,
    pub(super) ring: LogRing,
    pub(super) partials: Vec<String>,
    prefix_width: usize,
}

impl AllLogs {
    pub(super) fn build(
        services: &[PsServiceRow],
        seed_lines: usize,
        style: &StyleContext,
    ) -> Self {
        let g = Glyphs::for_style(style);
        let names = services
            .iter()
            .map(|service| service.service_name.as_str())
            .collect::<Vec<_>>();
        let longest = names
            .iter()
            .map(|name| UnicodeWidthStr::width(*name))
            .max()
            .unwrap_or(0);
        let labels = distinct_service_labels(&names, longest.min(MAX_LOG_LABEL_WIDTH), &g);
        let prefix_width = labels
            .iter()
            .map(|label| UnicodeWidthStr::width(label.as_str()))
            .max()
            .unwrap_or(0);
        // Rows follow the dependency graph; the color index is the name order
        // that `logs`, `watch`, and `dev` use, so a service has one color.
        let mut ordered = names.clone();
        ordered.sort_unstable();
        let mut ring = LogRing::new(seed_lines.max(DEFAULT_LOG_RING_CAPACITY));
        let mut sources = Vec::with_capacity(services.len());
        let mut seeded = false;
        for (service, label) in services.iter().zip(labels) {
            let name = service.service_name.as_str();
            let index = ordered.partition_point(|other| *other < name);
            let prefix = padded_log_prefix(style, &label, index, prefix_width);
            let (lines, tail) = seed_log_tail(&service.path, seed_lines)
                .unwrap_or_else(|_| (Vec::new(), LogTail::new(service.path.clone())));
            for line in lines {
                seeded = true;
                ring.push(format!("{prefix} {line}"));
            }
            sources.push(AllLogSource {
                name: service.service_name.clone(),
                label,
                index,
                tail,
                partial: None,
            });
        }
        if seeded {
            // Seeded history is grouped per service; adjacency above this
            // line says nothing about which service wrote first.
            ring.push(ALL_LOGS_ORDER_MARKER.to_string());
        }
        let mut all = Self {
            sources,
            paths: services
                .iter()
                .map(|service| service.path.clone())
                .collect(),
            ring,
            partials: Vec::new(),
            prefix_width,
        };
        let _ = all.poll(style);
        all
    }

    /// Whether this merged view still matches the tracked services.
    pub(super) fn tracks(&self, services: &[PsServiceRow]) -> bool {
        self.sources.len() == services.len()
            && self.sources.iter().zip(&self.paths).zip(services).all(
                |((source, path), service)| {
                    source.name == service.service_name && *path == service.path
                },
            )
    }

    /// Visible cells taken by the `[service]` prefix on every merged line.
    pub(super) fn prefix_cells(&self) -> usize {
        self.prefix_width + 3
    }

    pub(super) fn poll(&mut self, style: &StyleContext) -> TailUpdate {
        let mut update = TailUpdate {
            partials_before: self.partials.len(),
            ..TailUpdate::default()
        };
        for source in &mut self.sources {
            match source.tail.poll() {
                Ok(read) => {
                    let prefix =
                        padded_log_prefix(style, &source.label, source.index, self.prefix_width);
                    let marker = read.restarted.map(|restart| restart.marker().to_string());
                    for line in marker.into_iter().chain(read.lines) {
                        update.evicted += self.ring.push(format!("{prefix} {line}"));
                        update.new_lines += 1;
                    }
                    source.partial = read.partial;
                }
                Err(err) => {
                    if update.error.is_none() {
                        update.error =
                            Some(format!("{}: {err:#}", sanitize_plain_text(&source.name)));
                    }
                }
            }
        }
        let partials = self
            .sources
            .iter()
            .filter_map(|source| {
                source.partial.as_deref().map(|partial| {
                    let prefix =
                        padded_log_prefix(style, &source.label, source.index, self.prefix_width);
                    format!("{prefix} {partial}")
                })
            })
            .collect::<Vec<_>>();
        update.partial_changed = partials != self.partials;
        self.partials = partials;
        update.partials_after = self.partials.len();
        update
    }
}

/// Separates the merged view's seeded history, grouped per service, from
/// the lines that follow in the order they arrived.
pub(super) const ALL_LOGS_ORDER_MARKER: &str = "--- above: recent lines per service; below: new lines as each poll read them, not time-sorted ---";

/// `[label]` padded to the widest label, in the color of the service at
/// `index`. `label` is already sanitized and fitted by
/// [`distinct_service_labels`].
fn padded_log_prefix(style: &StyleContext, label: &str, index: usize, width: usize) -> String {
    pad_line(&style.service_log_prefix_indexed(label, index), width + 2)
}

pub(super) fn log_line_at<'a>(
    lines: &'a [String],
    partials: &'a [String],
    index: usize,
) -> &'a str {
    if index < lines.len() {
        &lines[index]
    } else {
        partials
            .get(index - lines.len())
            .map(String::as_str)
            .unwrap_or("")
    }
}

pub(super) fn line_matches_query(line: &str, query: &str) -> bool {
    !query.is_empty()
        && strip_ansi(line)
            .to_ascii_lowercase()
            .contains(&query.to_ascii_lowercase())
}

/// Counts log lines containing `query` (case-insensitive, ignoring colors).
pub(super) fn count_log_matches(lines: &[String], query: &str) -> usize {
    if query.is_empty() {
        return 0;
    }
    lines
        .iter()
        .filter(|line| line_matches_query(line, query))
        .count()
}
