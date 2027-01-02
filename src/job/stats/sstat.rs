//! Live Slurm `sstat` command probing and tabular step-metrics parsing.

use std::collections::BTreeMap;
use std::process::Command;

use anyhow::{Context, Result, bail};

use crate::job::analytics::{find_tres_value, parse_tres_map};
use crate::job::scheduler_command::{SchedulerCommandError, run_scheduler_command};
use crate::job::telemetry::StepStats;

pub(crate) fn probe_step_stats(job_id: &str, binary: &str) -> Result<Vec<StepStats>> {
    let mut command = Command::new(binary);
    command.args([
        "--allsteps",
        "--jobs",
        job_id,
        "--parsable2",
        "--noconvert",
        // AllocTRES is a sacct (allocation) field that sstat rejects
        // ("Invalid field requested"); sstat reports live step usage only.
        // Allocation is sourced from accounting/the plan instead.
        "--format=JobID,NTasks,AveCPU,AveRSS,MaxRSS,TRESUsageInAve",
    ]);
    let output = run_scheduler_command(&mut command, "sstat", binary)
        .map_err(SchedulerCommandError::into_anyhow)
        .with_context(|| format!("failed to execute '{binary}'"))?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let stdout = String::from_utf8_lossy(&output.stdout).trim().to_string();
        let detail = if !stderr.is_empty() { stderr } else { stdout };
        if detail.is_empty() {
            bail!("sstat failed for job {job_id}");
        }
        bail!("sstat failed for job {job_id}: {detail}");
    }

    parse_sstat_output(job_id, &String::from_utf8_lossy(&output.stdout))
}

pub(crate) fn parse_sstat_output(job_id: &str, stdout: &str) -> Result<Vec<StepStats>> {
    let mut steps = Vec::new();

    for (index, raw_line) in stdout.lines().enumerate() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }

        let fields = line.split('|').map(str::trim).collect::<Vec<_>>();
        if fields
            .first()
            .is_some_and(|field| field.eq_ignore_ascii_case("JobID"))
        {
            continue;
        }
        if fields.len() != 6 {
            bail!(
                "malformed sstat output on line {}: expected 6 fields, found {}",
                index + 1,
                fields.len()
            );
        }

        let step_id = fields[0];
        if !is_numbered_step(job_id, step_id) {
            continue;
        }

        // sstat reports live step usage only; allocation (AllocTRES) is a sacct
        // field, so alloc_tres / gpu_count are left empty here and resolved from
        // accounting downstream.
        let usage_tres_in_ave_map = parse_tres_map(fields[5]).context(format!(
            "failed to parse TRESUsageInAve for step '{step_id}'"
        ))?;
        steps.push(StepStats {
            step_id: step_id.to_string(),
            ntasks: fields[1].to_string(),
            ave_cpu: fields[2].to_string(),
            ave_rss: fields[3].to_string(),
            max_rss: fields[4].to_string(),
            alloc_tres: String::new(),
            tres_usage_in_ave: fields[5].to_string(),
            gpu_count: None,
            gpu_util: find_tres_value(&usage_tres_in_ave_map, "gres/gpuutil"),
            gpu_mem: find_tres_value(&usage_tres_in_ave_map, "gres/gpumem"),
            alloc_tres_map: BTreeMap::new(),
            usage_tres_in_ave_map,
        });
    }

    Ok(steps)
}

pub(super) fn is_numbered_step(job_id: &str, step_id: &str) -> bool {
    let Some(suffix) = step_id
        .strip_prefix(job_id)
        .and_then(|rest| rest.strip_prefix('.'))
    else {
        return false;
    };
    !suffix.is_empty() && suffix.chars().all(|ch| ch.is_ascii_digit())
}
