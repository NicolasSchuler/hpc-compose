//! Slurm job-array task probing, table parsing, and failed-index rerun range
//! compression.

use std::collections::BTreeMap;
use std::process::Command;

use anyhow::{Context, Result, bail};

use crate::job::model::{JobState, SchedulerSource, SubmissionRecord, normalize_scheduler_state};
use crate::job::scheduler_command::{SchedulerCommandError, run_scheduler_command};

use super::state::{
    format_walltime_duration, normalize_scheduler_metadata, normalize_scheduler_state_field,
};
use super::{ArrayStatusSnapshot, ArrayTaskStatus, SchedulerOptions};

/// Builds a merged Slurm array task snapshot from live queue and accounting probes.
pub fn build_array_status_snapshot(
    record: &SubmissionRecord,
    requested_job_id: Option<&str>,
    options: &SchedulerOptions,
) -> Result<ArrayStatusSnapshot> {
    let (parent_job_id, filtered_task_id) =
        normalize_array_job_id(requested_job_id.unwrap_or(&record.job_id));
    let mut unavailable = Vec::new();
    let mut by_key = BTreeMap::<String, ArrayTaskStatus>::new();

    match probe_sacct_array_tasks(
        &parent_job_id,
        filtered_task_id,
        &options.sacct_bin,
        record.slurm_array.as_deref(),
    )? {
        ArrayProbeResult::Rows(rows) => {
            for row in rows {
                by_key.insert(array_task_key(&row), row);
            }
        }
        ArrayProbeResult::Unavailable(reason) => unavailable.push(reason),
    }
    match probe_squeue_array_tasks(&parent_job_id, filtered_task_id, &options.squeue_bin)? {
        ArrayProbeResult::Rows(rows) => {
            for row in rows {
                by_key.insert(array_task_key(&row), row);
            }
        }
        ArrayProbeResult::Unavailable(reason) => unavailable.push(reason),
    }

    let mut tasks = by_key.into_values().collect::<Vec<_>>();
    tasks.sort_by(|left, right| {
        left.task_id
            .cmp(&right.task_id)
            .then_with(|| left.job_id_raw.cmp(&right.job_id_raw))
    });
    let mut state_counts = BTreeMap::new();
    for task in &tasks {
        *state_counts.entry(task.state.clone()).or_insert(0) += 1;
    }

    let available = !tasks.is_empty();
    let reason = if available {
        if record.slurm_array.is_none() {
            Some(
                "tracked record does not include original slurm.array metadata; rows are scheduler-observed"
                    .to_string(),
            )
        } else {
            None
        }
    } else if !unavailable.is_empty() {
        Some(format!(
            "array task status is not available: {}",
            unavailable.join("; ")
        ))
    } else if record.slurm_array.is_none() {
        Some(
            "no array task rows found; tracked record does not include original slurm.array metadata"
                .to_string(),
        )
    } else {
        Some(format!(
            "no array task rows found for slurm.array={}",
            record.slurm_array.as_deref().unwrap_or("<unknown>")
        ))
    };

    let rerun_array = failed_array_indices(&tasks);
    Ok(ArrayStatusSnapshot {
        available,
        reason,
        parent_job_id,
        filtered_task_id,
        tasks,
        state_counts,
        rerun_array,
    })
}

/// Task indices that ended without completing (failed, timed out, out of
/// memory, cancelled, node failure), compressed into an `--array` range list
/// such as `3,7-9`.
pub(super) fn failed_array_indices(tasks: &[ArrayTaskStatus]) -> Option<String> {
    let mut indices = tasks
        .iter()
        .filter(|task| {
            let state = JobState::parse(&task.state);
            state.is_terminal() && !state.is_success()
        })
        .filter_map(|task| task.task_id)
        .collect::<Vec<_>>();
    indices.sort_unstable();
    indices.dedup();
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for index in indices {
        match ranges.last_mut() {
            Some((_, end)) if end.checked_add(1) == Some(index) => *end = index,
            _ => ranges.push((index, index)),
        }
    }
    (!ranges.is_empty()).then(|| {
        ranges
            .iter()
            .map(|(start, end)| {
                if start == end {
                    start.to_string()
                } else {
                    format!("{start}-{end}")
                }
            })
            .collect::<Vec<_>>()
            .join(",")
    })
}

pub(super) enum ArrayProbeResult {
    Rows(Vec<ArrayTaskStatus>),
    Unavailable(String),
}

/// Parses multi-column `squeue --array -h -o "%i|%T|%M|%R"` table output.
pub(in crate::job) fn parse_squeue_array_tasks_output(
    stdout: &str,
    parent_job_id: &str,
    filtered_task_id: Option<u32>,
) -> Result<Vec<ArrayTaskStatus>> {
    let mut rows = Vec::new();
    for line in stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields.len() != 4 {
            bail!("failed to parse squeue --array row '{line}': expected 4 pipe-separated fields");
        }
        let task_id = parse_array_task_id(fields[0], parent_job_id);
        if filtered_task_id.is_some() && task_id != filtered_task_id {
            continue;
        }
        rows.push(ArrayTaskStatus {
            task_id,
            job_id_raw: fields[0].to_string(),
            state: normalize_scheduler_state(fields[1]),
            exit_code: None,
            elapsed_seconds: None,
            elapsed: normalize_scheduler_metadata(fields[2]),
            reason: normalize_scheduler_metadata(fields[3]),
            source: SchedulerSource::Squeue,
        });
    }
    Ok(rows)
}

pub(super) fn probe_squeue_array_tasks(
    parent_job_id: &str,
    filtered_task_id: Option<u32>,
    binary: &str,
) -> Result<ArrayProbeResult> {
    let mut command = Command::new(binary);
    command.args(["--array", "-h", "-j", parent_job_id, "-o", "%i|%T|%M|%R"]);
    let output = match run_scheduler_command(&mut command, "squeue", binary) {
        Ok(output) => output,
        Err(err) => match err {
            SchedulerCommandError::Unavailable(err) => {
                return Ok(ArrayProbeResult::Unavailable(err.detail().to_string()));
            }
            SchedulerCommandError::Io(err) => {
                return Err(err).with_context(|| format!("failed to execute '{binary}'"));
            }
        },
    };
    if !output.status.success() {
        bail!(
            "squeue --array failed: {}",
            command_failure_detail(&output.stdout, &output.stderr)
        );
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    Ok(ArrayProbeResult::Rows(parse_squeue_array_tasks_output(
        &stdout,
        parent_job_id,
        filtered_task_id,
    )?))
}

/// Parses multi-column
/// `sacct --array -n -X --parsable2 --format=JobID,State,ExitCode,ElapsedRaw`
/// table output.
pub(in crate::job) fn parse_sacct_array_tasks_output(
    stdout: &str,
    parent_job_id: &str,
    filtered_task_id: Option<u32>,
    slurm_array: Option<&str>,
) -> Result<Vec<ArrayTaskStatus>> {
    let mut rows = Vec::new();
    for line in stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields.len() != 4 {
            bail!("failed to parse sacct --array row '{line}': expected 4 pipe-separated fields");
        }
        let task_id = parse_array_task_id(fields[0], parent_job_id);
        if filtered_task_id.is_some() && task_id != filtered_task_id {
            continue;
        }
        rows.push(ArrayTaskStatus {
            task_id,
            job_id_raw: fields[0].to_string(),
            state: normalize_scheduler_state_field(fields[1])
                .unwrap_or_else(|| normalize_scheduler_state(fields[1])),
            exit_code: normalize_scheduler_metadata(fields[2]),
            elapsed_seconds: fields[3].parse::<u64>().ok(),
            elapsed: fields[3].parse::<u64>().ok().map(format_walltime_duration),
            reason: slurm_array.map(|array| format!("array={array}")),
            source: SchedulerSource::Sacct,
        });
    }
    Ok(rows)
}

pub(super) fn probe_sacct_array_tasks(
    parent_job_id: &str,
    filtered_task_id: Option<u32>,
    binary: &str,
    slurm_array: Option<&str>,
) -> Result<ArrayProbeResult> {
    let mut command = Command::new(binary);
    command.args([
        "--array",
        "-n",
        "-X",
        "-j",
        parent_job_id,
        "--parsable2",
        "--format=JobID,State,ExitCode,ElapsedRaw",
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", binary) {
        Ok(output) => output,
        Err(err) => match err {
            SchedulerCommandError::Unavailable(err) => {
                return Ok(ArrayProbeResult::Unavailable(err.detail().to_string()));
            }
            SchedulerCommandError::Io(err) => {
                return Err(err).with_context(|| format!("failed to execute '{binary}'"));
            }
        },
    };
    if !output.status.success() {
        bail!(
            "sacct --array failed: {}",
            command_failure_detail(&output.stdout, &output.stderr)
        );
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    Ok(ArrayProbeResult::Rows(parse_sacct_array_tasks_output(
        &stdout,
        parent_job_id,
        filtered_task_id,
        slurm_array,
    )?))
}

fn normalize_array_job_id(job_id: &str) -> (String, Option<u32>) {
    let Some((parent, task)) = job_id.split_once('_') else {
        return (job_id.to_string(), None);
    };
    (parent.to_string(), task.parse::<u32>().ok())
}

fn parse_array_task_id(raw_job_id: &str, parent_job_id: &str) -> Option<u32> {
    let suffix = raw_job_id.strip_prefix(parent_job_id)?;
    let suffix = suffix.strip_prefix('_')?;
    suffix
        .split_once('.')
        .map_or(suffix, |(task, _)| task)
        .parse::<u32>()
        .ok()
}

fn array_task_key(row: &ArrayTaskStatus) -> String {
    match row.task_id {
        Some(task_id) => format!("task:{task_id:010}"),
        None => format!("raw:{}", row.job_id_raw),
    }
}

pub(super) fn command_failure_detail(stdout: &[u8], stderr: &[u8]) -> String {
    let stderr = String::from_utf8_lossy(stderr).trim().to_string();
    if !stderr.is_empty() {
        return stderr;
    }
    let stdout = String::from_utf8_lossy(stdout).trim().to_string();
    if stdout.is_empty() {
        "command exited with non-zero status".to_string()
    } else {
        stdout
    }
}
