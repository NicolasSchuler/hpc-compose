//! Bounded trailing-byte readers for local `metrics/gpu.jsonl`,
//! `metrics/cpu.jsonl`, and `events.jsonl` prompt summaries.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use serde::Deserialize;

const METRICS_TAIL_READ_BYTES: u64 = 16 * 1024;
const EVENTS_TAIL_READ_BYTES: u64 = 8 * 1024;

pub(super) fn read_tail_string(path: &Path, max_bytes: u64) -> Option<String> {
    let sym = fs::symlink_metadata(path).ok()?;
    if !sym.file_type().is_file() {
        return None;
    }
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let start = len.saturating_sub(max_bytes);
    if start > 0 {
        file.seek(SeekFrom::Start(start)).ok()?;
    }
    let mut buf = Vec::with_capacity(len.saturating_sub(start).min(max_bytes) as usize);
    file.take(max_bytes).read_to_end(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf);
    if start > 0 {
        // Discard partial first line after mid-file seek.
        text.split_once('\n').map(|(_, rest)| rest.to_string())
    } else {
        Some(text.into_owned())
    }
}

pub(super) fn parse_tail_timestamp(sampled_at: Option<&str>, ts: Option<u64>) -> Option<u64> {
    if let Some(raw) = sampled_at {
        let trimmed = raw.trim();
        if let Some(unix) = crate::time_util::parse_rfc3339_utc_unix(trimmed) {
            return Some(unix);
        }
        if let Ok(unix) = trimmed.parse::<u64>() {
            return Some(unix);
        }
    }
    ts
}

pub(super) fn parse_tail_f64(value: Option<&serde_json::Value>) -> Option<f64> {
    match value? {
        serde_json::Value::Number(n) => n.as_f64().filter(|v| v.is_finite() && *v >= 0.0),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite() && *v >= 0.0),
        _ => None,
    }
}

#[derive(Deserialize)]
struct GpuTailRow {
    #[serde(default)]
    sampled_at: Option<String>,
    #[serde(default)]
    ts: Option<u64>,
    #[serde(default)]
    utilization_gpu: Option<serde_json::Value>,
}

pub(super) fn read_latest_gpu_util_pct(path: &Path) -> Option<(u64, f64)> {
    let tail = read_tail_string(path, METRICS_TAIL_READ_BYTES)?;
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for line in tail.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(row) = serde_json::from_str::<GpuTailRow>(trimmed)
            && let (Some(ts), Some(util)) = (
                parse_tail_timestamp(row.sampled_at.as_deref(), row.ts),
                parse_tail_f64(row.utilization_gpu.as_ref()),
            )
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    let (&latest_ts, latest_vals) = by_ts.iter().next_back()?;
    if latest_vals.is_empty() {
        return None;
    }
    Some((
        latest_ts,
        latest_vals.iter().sum::<f64>() / latest_vals.len() as f64,
    ))
}

#[derive(Deserialize)]
struct CpuTailRow {
    #[serde(default)]
    sampled_at: Option<String>,
    #[serde(default)]
    ts: Option<u64>,
    #[serde(default)]
    utilization_cpu: Option<serde_json::Value>,
    #[serde(default)]
    cpu_util_pct: Option<serde_json::Value>,
}

pub(super) fn read_latest_cpu_util_pct(path: &Path) -> Option<(u64, f64)> {
    let tail = read_tail_string(path, METRICS_TAIL_READ_BYTES)?;
    let mut by_ts: BTreeMap<u64, Vec<f64>> = BTreeMap::new();
    for line in tail.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(row) = serde_json::from_str::<CpuTailRow>(trimmed)
            && let (Some(ts), Some(util)) = (
                parse_tail_timestamp(row.sampled_at.as_deref(), row.ts),
                parse_tail_f64(row.utilization_cpu.as_ref())
                    .or_else(|| parse_tail_f64(row.cpu_util_pct.as_ref())),
            )
        {
            by_ts.entry(ts).or_default().push(util);
        }
    }
    let (&latest_ts, latest_vals) = by_ts.iter().next_back()?;
    if latest_vals.is_empty() {
        return None;
    }
    Some((
        latest_ts,
        latest_vals.iter().sum::<f64>() / latest_vals.len() as f64,
    ))
}

#[derive(Deserialize)]
struct EventTailRow {
    #[serde(default)]
    kind: String,
    #[serde(default)]
    phase: Option<String>,
}

pub(super) fn read_active_phase(path: &Path) -> Option<String> {
    let tail = read_tail_string(path, EVENTS_TAIL_READ_BYTES)?;
    let mut active: Option<String> = None;
    for line in tail.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(row) = serde_json::from_str::<EventTailRow>(trimmed) else {
            continue;
        };
        match row.kind.as_str() {
            "phase.entered" => {
                if let Some(name) = row.phase.filter(|p| !p.trim().is_empty()) {
                    active = Some(name);
                }
            }
            "phase.exited" => {
                if active.as_deref() == row.phase.as_deref() {
                    active = None;
                }
            }
            "job.finished" => {
                active = None;
            }
            _ => {}
        }
    }
    active
}
