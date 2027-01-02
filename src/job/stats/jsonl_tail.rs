//! Reverse-chunk JSONL tail reading and same-second key deduplication for
//! sampler telemetry streams.

use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use anyhow::{Context, Result};
use serde::Deserialize;

pub(super) const JSONL_TAIL_CHUNK_SIZE: u64 = 64 * 1024;
/// Tail chunks a [`TailReadBudget::Bounded`] read may take from one file.
pub(super) const JSONL_BOUNDED_TAIL_CHUNKS: usize = 4;

/// How far a tail reader may go back in a sampler file to find one complete
/// timestamp group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TailReadBudget {
    /// Reads back to the start of the file when it must, and numbers lines
    /// from the start of the file so a parse error names its line. That
    /// numbering scans everything before the tail once: right for a command
    /// a user runs on one job.
    WholeFile,
    /// Reads at most [`JSONL_BOUNDED_TAIL_CHUNKS`] chunks from the end of the
    /// file and never anything before them; lines are numbered from the start
    /// of that tail. A group that is not complete inside the budget is
    /// reported as absent, never cut. For surfaces that poll every tracked
    /// job.
    Bounded,
}

impl TailReadBudget {
    /// True when no further chunk may be read after `chunks_read`.
    fn exhausted(self, chunks_read: usize) -> bool {
        self == Self::Bounded && chunks_read >= JSONL_BOUNDED_TAIL_CHUNKS
    }
}

#[derive(Debug, Deserialize)]
struct JsonlSampleProbe {
    sampled_at: String,
}

#[derive(Debug, Clone)]
pub(super) struct JsonlSampleLine {
    /// Byte offset where the suffix buffer started in the source file; used
    /// lazily to compute exact 1-based line numbers only when a parse error
    /// occurs.
    start_offset: u64,
    /// 1-based line offset within the decoded suffix buffer.
    suffix_line_number: usize,
    budget: TailReadBudget,
    pub(super) text: String,
    pub(super) sampled_at: String,
}

impl JsonlSampleLine {
    pub(super) fn error_line_number(&self, path: &Path) -> usize {
        match self.budget {
            TailReadBudget::WholeFile => {
                count_newlines_before(path, self.start_offset).unwrap_or(0)
                    + self.suffix_line_number
            }
            TailReadBudget::Bounded => self.suffix_line_number,
        }
    }
}

pub(super) struct DecodedJsonlSuffix {
    pub(super) lines: Vec<JsonlSampleLine>,
    pub(super) skipped: usize,
}

pub(super) fn latest_ordered_jsonl_group(
    path: &Path,
    budget: TailReadBudget,
) -> Result<(Vec<JsonlSampleLine>, usize)> {
    if !path.exists() {
        return Ok((Vec::new(), 0));
    }
    let mut file = File::open(path).context(format!("failed to read {}", path.display()))?;
    let mut position = file
        .metadata()
        .context(format!("failed to stat {}", path.display()))?
        .len();
    if position == 0 {
        return Ok((Vec::new(), 0));
    }
    let mut chunks = Vec::new();
    let mut last_skipped = 0usize;

    while position > 0 {
        let read_len = position.min(JSONL_TAIL_CHUNK_SIZE);
        position -= read_len;
        file.seek(SeekFrom::Start(position))
            .context(format!("failed to seek {}", path.display()))?;
        let mut chunk = vec![0_u8; read_len as usize];
        file.read_exact(&mut chunk)
            .context(format!("failed to read {}", path.display()))?;
        #[cfg(test)]
        if budget == TailReadBudget::Bounded {
            crate::job::polling::track_read(path, read_len, chunks.is_empty());
        }
        chunks.push(chunk);

        let decoded = decode_ordered_jsonl_suffix(position, &chunks, budget);
        last_skipped = decoded.skipped;
        if let Some(latest) = decoded.lines.last() {
            let latest_sampled_at = latest.sampled_at.as_str();
            let mut group_start = decoded.lines.len() - 1;
            while group_start > 0 && decoded.lines[group_start - 1].sampled_at == latest_sampled_at
            {
                group_start -= 1;
            }
            if group_start > 0 || position == 0 {
                return Ok((decoded.lines[group_start..].to_vec(), decoded.skipped));
            }
        }
        if budget.exhausted(chunks.len()) {
            break;
        }
    }

    Ok((Vec::new(), last_skipped))
}

pub(super) fn ordered_jsonl_group_for_timestamp(
    path: &Path,
    sampled_at: &str,
    budget: TailReadBudget,
) -> Result<(Vec<JsonlSampleLine>, usize)> {
    if !path.exists() {
        return Ok((Vec::new(), 0));
    }
    let mut file = File::open(path).context(format!("failed to read {}", path.display()))?;
    let mut position = file
        .metadata()
        .context(format!("failed to stat {}", path.display()))?
        .len();
    if position == 0 {
        return Ok((Vec::new(), 0));
    }
    let mut chunks = Vec::new();
    let mut last_skipped = 0usize;

    while position > 0 {
        let read_len = position.min(JSONL_TAIL_CHUNK_SIZE);
        position -= read_len;
        file.seek(SeekFrom::Start(position))
            .context(format!("failed to seek {}", path.display()))?;
        let mut chunk = vec![0_u8; read_len as usize];
        file.read_exact(&mut chunk)
            .context(format!("failed to read {}", path.display()))?;
        #[cfg(test)]
        if budget == TailReadBudget::Bounded {
            crate::job::polling::track_read(path, read_len, chunks.is_empty());
        }
        chunks.push(chunk);

        let decoded = decode_ordered_jsonl_suffix(position, &chunks, budget);
        last_skipped = decoded.skipped;
        if let Some(group_end) = decoded
            .lines
            .iter()
            .rposition(|line| line.sampled_at == sampled_at)
        {
            let mut group_start = group_end;
            while group_start > 0 && decoded.lines[group_start - 1].sampled_at == sampled_at {
                group_start -= 1;
            }
            if group_start > 0 || position == 0 {
                return Ok((
                    decoded.lines[group_start..=group_end].to_vec(),
                    decoded.skipped,
                ));
            }
        } else if decoded
            .lines
            .last()
            .is_some_and(|line| line.sampled_at.as_str() < sampled_at)
        {
            // The sampler appends monotonically timestamped groups. If the
            // newest process row is older than the GPU sample, no process rows
            // were collected for that sample.
            return Ok((Vec::new(), decoded.skipped));
        }
        if budget.exhausted(chunks.len()) {
            break;
        }
    }

    Ok((Vec::new(), last_skipped))
}

pub(super) fn decode_ordered_jsonl_suffix(
    start_offset: u64,
    chunks_from_tail: &[Vec<u8>],
    budget: TailReadBudget,
) -> DecodedJsonlSuffix {
    let total_len = chunks_from_tail.iter().map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(total_len);
    for chunk in chunks_from_tail.iter().rev() {
        bytes.extend_from_slice(chunk);
    }

    let mut suffix_first_line = 1usize;
    if start_offset > 0 {
        let Some(newline_index) = bytes.iter().position(|byte| *byte == b'\n') else {
            return DecodedJsonlSuffix {
                lines: Vec::new(),
                skipped: 0,
            };
        };
        bytes.drain(..=newline_index);
        suffix_first_line += 1;
    }

    let mut lines = Vec::new();
    let mut skipped = 0usize;
    for (offset, raw_line) in bytes.split(|&byte| byte == b'\n').enumerate() {
        let raw_line = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if raw_line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let suffix_line_number = suffix_first_line + offset;
        let Ok(text) = std::str::from_utf8(raw_line) else {
            skipped += 1;
            continue;
        };
        let line = text.trim();
        match serde_json::from_str::<JsonlSampleProbe>(line) {
            Ok(row) => {
                lines.push(JsonlSampleLine {
                    start_offset,
                    suffix_line_number,
                    budget,
                    text: line.to_string(),
                    sampled_at: row.sampled_at,
                });
            }
            Err(_) => {
                skipped += 1;
            }
        }
    }
    DecodedJsonlSuffix { lines, skipped }
}

fn count_newlines_before(path: &Path, byte_len: u64) -> Result<usize> {
    if byte_len == 0 {
        return Ok(0);
    }
    let mut file = File::open(path).context(format!("failed to read {}", path.display()))?;
    let mut remaining = byte_len;
    let mut count = 0;
    let mut buffer = [0_u8; 8192];
    while remaining > 0 {
        let limit = buffer.len().min(remaining as usize);
        let read = file
            .read(&mut buffer[..limit])
            .context(format!("failed to read {}", path.display()))?;
        if read == 0 {
            break;
        }
        count += buffer[..read].iter().filter(|byte| **byte == b'\n').count();
        remaining -= read as u64;
    }
    Ok(count)
}

/// Keeps the last row of each key, at the position of its first row; rows
/// without a key are all kept.
///
/// The sampler stamps rows to the second. Two ticks that fall into the same
/// second, typically the last periodic one and the final one at teardown,
/// therefore form a single timestamp group that holds every device and process
/// twice. Reporting them as they are would double the GPU count of a node.
pub(super) fn keep_last_row_per_key<T, K: Ord>(
    rows: Vec<T>,
    key: impl Fn(&T) -> Option<K>,
) -> Vec<T> {
    let mut kept: Vec<T> = Vec::with_capacity(rows.len());
    let mut position_of: BTreeMap<K, usize> = BTreeMap::new();
    for row in rows {
        let Some(row_key) = key(&row) else {
            kept.push(row);
            continue;
        };
        match position_of.get(&row_key) {
            Some(&position) => kept[position] = row,
            None => {
                position_of.insert(row_key, kept.len());
                kept.push(row);
            }
        }
    }
    kept
}
