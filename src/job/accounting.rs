//! Slurm `sacct` accounting queries, parsing, and grant-report rollups.

use std::collections::BTreeMap;
use std::process::Command;

use anyhow::{Context, Result, bail};
use serde::Serialize;

use crate::memory::parse_memory_bytes;

use super::analytics::{parse_tres_map, parse_u64, tres_gpu_count, tres_memory_bytes};
use super::model::{SubmissionBackend, SubmissionRecord};
use super::scheduler_command::{SchedulerCommandError, run_scheduler_command};

/// Slurm accounting data returned by `stats --accounting`.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct AccountingSnapshot {
    /// Whether `sacct` returned accounting data for the job.
    pub available: bool,
    /// Explanation when accounting data is unavailable.
    pub reason: Option<String>,
    /// Accounting data source identifier (such as `"sacct"` or `"local"`).
    pub source: String,
    /// Aggregated CPU, GPU, and memory usage totals across allocation rows.
    pub summary: Option<AccountingSummary>,
    /// Parsed `sacct` rows for the allocation and its job steps.
    pub rows: Vec<AccountingRow>,
}

/// Grant-report friendly accounting rollup.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct AccountingSummary {
    /// Allocated CPU capacity multiplied by wall duration, in CPU-hours.
    pub allocated_cpu_hours: Option<f64>,
    /// Consumed CPU time reported by `TotalCPU` across allocation rows, in CPU-hours.
    pub total_cpu_hours: Option<f64>,
    /// Allocated GPU count multiplied by wall duration, in GPU-hours.
    pub allocated_gpu_hours: Option<f64>,
    /// Allocated or requested memory bytes multiplied by elapsed seconds.
    pub allocated_memory_byte_seconds: Option<f64>,
    /// Highest `MaxRSS` memory footprint observed across all accounting rows, in bytes.
    pub max_rss_bytes: Option<u64>,
    /// Source of memory capacity (`"allocation_tres"`, `"requested_tres"`, or `"unavailable"`).
    pub memory_basis: String,
}

/// One parsed `sacct` row.
#[derive(Debug, Clone, Serialize, PartialEq, schemars::JsonSchema)]
pub struct AccountingRow {
    /// Raw Slurm job or step identifier (`JobIDRaw`).
    pub job_id_raw: String,
    /// Slurm job or step name (`JobName`).
    pub job_name: String,
    /// Slurm accounting state (`State`).
    pub state: String,
    /// Slurm exit status pair (`ExitCode`, e.g. `0:0`).
    pub exit_code: String,
    /// Elapsed wall duration in seconds (`ElapsedRaw`).
    pub elapsed_raw_seconds: Option<u64>,
    /// Number of allocated CPUs (`AllocCPUS`).
    pub alloc_cpus: Option<u64>,
    /// Allocated CPU-seconds (`CPUTimeRAW`).
    pub cpu_time_raw_seconds: Option<u64>,
    /// Consumed CPU time in seconds (`TotalCPU`).
    pub total_cpu_seconds: Option<u64>,
    /// Raw allocated TRES string (`AllocTRES`).
    pub alloc_tres: String,
    /// Raw requested TRES string (`ReqTRES`).
    pub req_tres: String,
    /// Parsed key-value map of allocated TRES entries.
    pub alloc_tres_map: BTreeMap<String, String>,
    /// Parsed key-value map of requested TRES entries.
    pub req_tres_map: BTreeMap<String, String>,
    /// Maximum resident set size in bytes (`MaxRSS`).
    pub max_rss_bytes: Option<u64>,
    /// Raw total TRES usage string (`TRESUsageInTot`).
    pub tres_usage_in_tot: String,
    /// Parsed key-value map of total TRES usage entries.
    pub tres_usage_in_tot_map: BTreeMap<String, String>,
    /// Number of allocated nodes (`NNodes`).
    pub nnodes: Option<u64>,
    /// Slurm billing account (`Account`), if reported.
    pub account: Option<String>,
    /// Slurm quality of service (`QOS`), if reported.
    pub qos: Option<String>,
    /// Slurm partition (`Partition`), if reported.
    pub partition: Option<String>,
    /// UTC job or step start timestamp (`Start`), if reported.
    pub start: Option<String>,
    /// UTC job or step end timestamp (`End`), if reported.
    pub end: Option<String>,
}

const SACCT_ACCOUNTING_FORMAT: &str = "JobIDRaw,JobName,State,ExitCode,ElapsedRaw,AllocCPUS,CPUTimeRAW,TotalCPU,AllocTRES,ReqTRES,MaxRSS,TRESUsageInTot,NNodes,Account,QOS,Partition,Start,End";

pub(super) fn build_accounting_snapshot(
    job_id: &str,
    record: Option<&SubmissionRecord>,
    sacct_bin: &str,
) -> Result<AccountingSnapshot> {
    if record.is_some_and(|record| record.backend == SubmissionBackend::Local) {
        return Ok(AccountingSnapshot {
            available: false,
            reason: Some("Slurm accounting is unavailable for locally launched jobs".to_string()),
            source: "local".to_string(),
            summary: None,
            rows: Vec::new(),
        });
    }

    let mut command = Command::new(sacct_bin);
    // `run_scheduler_command` pins TZ=UTC and SLURM_TIME_FORMAT, so the Start
    // and End bounds below are UTC like the sampler timestamps.
    command.args([
        "-n",
        "-j",
        job_id,
        "--parsable2",
        "--noconvert",
        &format!("--format={SACCT_ACCOUNTING_FORMAT}"),
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", sacct_bin) {
        Ok(output) => output,
        Err(SchedulerCommandError::Unavailable(err)) => {
            return Ok(AccountingSnapshot {
                available: false,
                reason: Some(err.detail().to_string()),
                source: "sacct".to_string(),
                summary: None,
                rows: Vec::new(),
            });
        }
        Err(SchedulerCommandError::Io(err)) => {
            return Err(err).with_context(|| format!("failed to execute '{sacct_bin}'"));
        }
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        if detail.is_empty() {
            bail!("sacct accounting query failed for job {job_id}");
        }
        bail!("sacct accounting query failed for job {job_id}: {detail}");
    }

    let rows = parse_sacct_accounting_output(&String::from_utf8_lossy(&output.stdout))?;
    if rows.is_empty() {
        return Ok(AccountingSnapshot {
            available: false,
            reason: Some("sacct returned no accounting rows for this job".to_string()),
            source: "sacct".to_string(),
            summary: None,
            rows,
        });
    }
    let summary = summarize_accounting_rows(job_id, &rows);
    Ok(AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: Some(summary),
        rows,
    })
}

pub(super) fn parse_sacct_accounting_output(stdout: &str) -> Result<Vec<AccountingRow>> {
    let mut rows = Vec::new();
    for (index, raw_line) in stdout.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields
            .first()
            .is_some_and(|field| field.eq_ignore_ascii_case("JobIDRaw"))
        {
            continue;
        }
        if fields.len() != 18 {
            bail!(
                "malformed sacct accounting output on line {}: expected 18 fields, found {}",
                index + 1,
                fields.len()
            );
        }
        let alloc_tres_map = parse_tres_map(fields[8])
            .context(format!("failed to parse AllocTRES for row '{}'", fields[0]))?;
        let req_tres_map = parse_tres_map(fields[9])
            .context(format!("failed to parse ReqTRES for row '{}'", fields[0]))?;
        let tres_usage_in_tot_map = parse_tres_map(fields[11]).context(format!(
            "failed to parse TRESUsageInTot for row '{}'",
            fields[0]
        ))?;
        rows.push(AccountingRow {
            job_id_raw: fields[0].to_string(),
            job_name: fields[1].to_string(),
            state: fields[2].to_string(),
            exit_code: fields[3].to_string(),
            elapsed_raw_seconds: parse_u64(Some(fields[4])),
            alloc_cpus: parse_u64(Some(fields[5])),
            cpu_time_raw_seconds: parse_u64(Some(fields[6])),
            total_cpu_seconds: parse_slurm_accounting_duration(fields[7]),
            alloc_tres: fields[8].to_string(),
            req_tres: fields[9].to_string(),
            alloc_tres_map,
            req_tres_map,
            max_rss_bytes: parse_memory_bytes(fields[10]),
            tres_usage_in_tot: fields[11].to_string(),
            tres_usage_in_tot_map,
            nnodes: parse_u64(Some(fields[12])),
            account: optional_string(fields[13]),
            qos: optional_string(fields[14]),
            partition: optional_string(fields[15]),
            start: optional_string(fields[16]),
            end: optional_string(fields[17]),
        });
    }
    Ok(rows)
}

fn summarize_accounting_rows(job_id: &str, rows: &[AccountingRow]) -> AccountingSummary {
    let allocation_rows = rows
        .iter()
        .filter(|row| is_allocation_row(job_id, &row.job_id_raw))
        .collect::<Vec<_>>();
    let primary_rows = if allocation_rows.is_empty() {
        rows.iter().collect::<Vec<_>>()
    } else {
        allocation_rows
    };

    let allocated_cpu_seconds = sum_optional_f64(primary_rows.iter().filter_map(|row| {
        match (row.alloc_cpus, row.elapsed_raw_seconds) {
            (Some(cpus), Some(elapsed)) => Some((cpus as f64) * (elapsed as f64)),
            _ => row.cpu_time_raw_seconds.map(|seconds| seconds as f64),
        }
    }));
    // CPUTimeRAW measures allocated capacity. Only TotalCPU measures
    // consumption. A partial sum would understate usage across array tasks.
    let total_cpu_seconds = primary_rows
        .iter()
        .map(|row| row.total_cpu_seconds.map(|seconds| seconds as f64))
        .reduce(|total, next| Some(total? + next?))
        .flatten();
    let allocated_gpu_seconds = sum_optional_f64(primary_rows.iter().filter_map(|row| {
        let elapsed = row.elapsed_raw_seconds?;
        let gpus =
            tres_gpu_count(&row.alloc_tres_map).or_else(|| tres_gpu_count(&row.req_tres_map))?;
        Some((gpus as f64) * (elapsed as f64))
    }));
    let mut memory_basis = "allocation_tres".to_string();
    let mut memory_values = primary_rows
        .iter()
        .filter_map(|row| {
            let elapsed = row.elapsed_raw_seconds?;
            let bytes = tres_memory_bytes(&row.alloc_tres_map)?;
            Some((bytes as f64) * (elapsed as f64))
        })
        .collect::<Vec<_>>();
    if memory_values.is_empty() {
        memory_basis = "requested_tres".to_string();
        memory_values = primary_rows
            .iter()
            .filter_map(|row| {
                let elapsed = row.elapsed_raw_seconds?;
                let bytes = tres_memory_bytes(&row.req_tres_map)?;
                Some((bytes as f64) * (elapsed as f64))
            })
            .collect::<Vec<_>>();
    }
    if memory_values.is_empty() {
        memory_basis = "unavailable".to_string();
    }
    let allocated_memory_byte_seconds = sum_optional_f64(memory_values);
    let max_rss_bytes = rows.iter().filter_map(|row| row.max_rss_bytes).max();

    AccountingSummary {
        allocated_cpu_hours: allocated_cpu_seconds.map(seconds_to_hours),
        total_cpu_hours: total_cpu_seconds.map(seconds_to_hours),
        allocated_gpu_hours: allocated_gpu_seconds.map(seconds_to_hours),
        allocated_memory_byte_seconds,
        max_rss_bytes,
        memory_basis,
    }
}

fn is_allocation_row(job_id: &str, row_job_id: &str) -> bool {
    row_job_id == job_id || (!row_job_id.contains('.') && !row_job_id.contains('_'))
}

fn sum_optional_f64(values: impl IntoIterator<Item = f64>) -> Option<f64> {
    let mut seen = false;
    let mut total = 0.0;
    for value in values {
        seen = true;
        total += value;
    }
    seen.then_some(total)
}

fn seconds_to_hours(seconds: f64) -> f64 {
    seconds / 3_600.0
}

fn parse_slurm_accounting_duration(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("unknown") {
        return None;
    }
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(seconds);
    }
    let without_fraction = trimmed.split('.').next().unwrap_or(trimmed);
    let (days, time) = match without_fraction.split_once('-') {
        Some((days, time)) => (days.parse::<u64>().ok()?, time),
        None => (0, without_fraction),
    };
    let parts = time
        .split(':')
        .map(|part| part.parse::<u64>().ok())
        .collect::<Option<Vec<_>>>()?;
    let seconds = match parts.as_slice() {
        [minutes, seconds] => minutes.saturating_mul(60).saturating_add(*seconds),
        [hours, minutes, seconds] => hours
            .saturating_mul(3_600)
            .saturating_add(minutes.saturating_mul(60))
            .saturating_add(*seconds),
        _ => return None,
    };
    Some(days.saturating_mul(86_400).saturating_add(seconds))
}

fn optional_string(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("unknown")).then(|| trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accounting_duration_parser_accepts_forms_without_range_rules() {
        assert_eq!(parse_slurm_accounting_duration("90"), Some(90));
        assert_eq!(parse_slurm_accounting_duration("01:30"), Some(90));
        assert_eq!(parse_slurm_accounting_duration("1:02:03"), Some(3723));
        // day-HH:MM:SS form.
        assert_eq!(parse_slurm_accounting_duration("1-00:00:00"), Some(86_400));
        // Fractional seconds are stripped.
        assert_eq!(parse_slurm_accounting_duration("00:01.500"), Some(1));
        assert_eq!(parse_slurm_accounting_duration(""), None);
        assert_eq!(parse_slurm_accounting_duration("unknown"), None);
        // The accounting parser does NOT apply spec walltime range rules, so
        // out-of-range fields still parse.
        assert_eq!(parse_slurm_accounting_duration("00:90"), Some(90));
    }

    #[test]
    fn parse_sacct_accounting_output_and_rollup() {
        let rows = parse_sacct_accounting_output(
            "\
12345|demo|COMPLETED|0:0|120|4|480|00:01:00|cpu=4,mem=8G,gres/gpu=2|cpu=4,mem=8G|512M|cpu=00:04:00,mem=512M|1|acct|normal|gpu|2026-01-01T00:00:00|2026-01-01T00:02:00
12345.0|app|COMPLETED|0:0|100|4|200|00:03:20|cpu=4,mem=8G,gres/gpu=2|cpu=4,mem=8G|1G|cpu=00:03:20,mem=1G|1|acct|normal|gpu|2026-01-01T00:00:10|2026-01-01T00:01:50
",
        )
        .expect("rows");
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].alloc_tres_map["gres/gpu"], "2");
        assert_eq!(rows[1].max_rss_bytes, Some(1_024_u64.pow(3)));

        let summary = summarize_accounting_rows("12345", &rows);
        assert_eq!(summary.allocated_cpu_hours, Some(480.0 / 3_600.0));
        assert_eq!(summary.total_cpu_hours, Some(60.0 / 3_600.0));
        let mut missing = rows.clone();
        missing[0].total_cpu_seconds = None;
        assert_eq!(
            summarize_accounting_rows("12345", &missing).total_cpu_hours,
            None
        );
        assert_eq!(summary.allocated_gpu_hours, Some(240.0 / 3_600.0));
        assert_eq!(
            summary.allocated_memory_byte_seconds,
            Some((8.0 * 1_024.0 * 1_024.0 * 1_024.0) * 120.0)
        );
        assert_eq!(summary.max_rss_bytes, Some(1_024_u64.pow(3)));
        assert_eq!(summary.memory_basis, "allocation_tres");
    }
}
