//! Line-aligned, byte- and line-bounded scrubbed log window reader.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{Context, Result, bail};

use crate::policy::{MAX_LOG_WINDOW_BYTES, MAX_LOG_WINDOW_LINES};

use super::scrub::scrub_sensitive_log_text;

const LINE_SCAN_CHUNK_BYTES: usize = 8_192;
const LOG_WINDOW_CHUNK_BYTES: usize = 4_096;

pub(super) struct LogWindow {
    pub(super) lines: Vec<String>,
    pub(super) bytes_read: u64,
    pub(super) next_offset: u64,
}

fn advance_past_line(file: &mut File, start_offset: u64) -> Result<u64> {
    file.seek(SeekFrom::Start(start_offset))?;
    let mut pos = start_offset;
    let mut chunk = [0u8; LINE_SCAN_CHUNK_BYTES];
    loop {
        match file.read(&mut chunk) {
            Ok(0) => return Ok(pos),
            Ok(n) => {
                if let Some(rel_nl) = chunk[..n].iter().position(|&b| b == b'\n') {
                    let next_pos = pos + (rel_nl as u64) + 1;
                    file.seek(SeekFrom::Start(next_pos))?;
                    return Ok(next_pos);
                }
                pos += n as u64;
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }
}

pub(super) fn read_bounded_log_window(
    path: &Path,
    offset: u64,
    max_lines: usize,
) -> Result<LogWindow> {
    let mut file =
        File::open(path).with_context(|| format!("failed to open log {}", path.display()))?;
    let meta = file.metadata()?;
    if !meta.is_file() {
        bail!(
            "policy violation: path '{}' is not a regular file",
            path.display()
        );
    }
    let file_len = meta.len();
    if offset >= file_len {
        return Ok(LogWindow {
            lines: Vec::new(),
            bytes_read: 0,
            next_offset: offset,
        });
    }

    // Align to a true line boundary so callers can never seek mid-line past a
    // secret prefix (`HF_TOKEN=hf_`, `PASSWORD=`, etc.) to defeat line scrubbing.
    let aligned_offset = if offset > 0 {
        file.seek(SeekFrom::Start(offset - 1))?;
        let mut prev = [0u8; 1];
        let prev_read = loop {
            match file.read(&mut prev) {
                Ok(n) => break n,
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(err.into()),
            }
        };
        if prev_read == 0 {
            return Ok(LogWindow {
                lines: Vec::new(),
                bytes_read: 0,
                next_offset: offset,
            });
        }
        if prev[0] != b'\n' {
            advance_past_line(&mut file, offset)?
        } else {
            offset
        }
    } else {
        0
    };

    let mut buf = Vec::with_capacity(MAX_LOG_WINDOW_BYTES.min(LOG_WINDOW_CHUNK_BYTES));
    let mut chunk = [0u8; LOG_WINDOW_CHUNK_BYTES];
    let mut hit_eof = false;
    while buf.len() < MAX_LOG_WINDOW_BYTES {
        let want = (MAX_LOG_WINDOW_BYTES - buf.len()).min(chunk.len());
        match file.read(&mut chunk[..want]) {
            Ok(0) => {
                hit_eof = true;
                break;
            }
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err.into()),
        }
    }

    let limit = max_lines.min(MAX_LOG_WINDOW_LINES);
    let mut lines = Vec::new();
    let mut pos = 0usize;
    let mut next_offset: Option<u64> = None;
    while pos < buf.len() && lines.len() < limit {
        if let Some(rel_nl) = buf[pos..].iter().position(|&b| b == b'\n') {
            let line_end = pos + rel_nl;
            let raw_slice = if line_end > pos && buf[line_end - 1] == b'\r' {
                &buf[pos..line_end - 1]
            } else {
                &buf[pos..line_end]
            };
            lines.push(scrub_sensitive_log_text(&String::from_utf8_lossy(
                raw_slice,
            )));
            pos = line_end + 1;
        } else {
            // Trailing unterminated slice: emit at EOF, or when a single line exceeds
            // MAX_LOG_WINDOW_BYTES emit the scrubbed prefix and advance past the
            // rest of that line so callers never get a mid-line continuation offset.
            if hit_eof {
                let raw_slice = if buf.ends_with(b"\r") {
                    &buf[pos..buf.len() - 1]
                } else {
                    &buf[pos..]
                };
                lines.push(scrub_sensitive_log_text(&String::from_utf8_lossy(
                    raw_slice,
                )));
                pos = buf.len();
            } else if lines.is_empty() {
                let raw_slice = if buf.ends_with(b"\r") {
                    &buf[pos..buf.len() - 1]
                } else {
                    &buf[pos..]
                };
                lines.push(scrub_sensitive_log_text(&String::from_utf8_lossy(
                    raw_slice,
                )));
                next_offset = Some(advance_past_line(
                    &mut file,
                    aligned_offset + buf.len() as u64,
                )?);
            }
            break;
        }
    }
    let next_offset = next_offset.unwrap_or(aligned_offset + pos as u64);
    let bytes_read = next_offset.saturating_sub(offset);
    Ok(LogWindow {
        lines,
        bytes_read,
        next_offset,
    })
}
