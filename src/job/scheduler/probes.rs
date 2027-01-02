//! Single-job, session-cached, and batched `squeue` and `sacct` scheduler
//! probes, table parsers, and status assembly.

use std::collections::BTreeMap;
use std::process::Command;

use crate::job::model::{JobState, SchedulerSource};
use crate::job::scheduler_command::run_scheduler_command;

use super::state::{
    attributed_state_field, build_scheduler_status, is_terminal_state,
    normalize_scheduler_metadata, normalize_scheduler_state_field, state_attribution_matches,
};
use super::{QueueDiagnostics, SchedulerOptions, SchedulerStatus};

#[derive(Debug, Clone, Default)]
pub(in crate::job) struct QueueDiagnosticsProbe {
    pub(super) state: Option<String>,
    /// The raw state text when Slurm appended an attribution to it, such as
    /// sacct's `CANCELLED by 43`; `state` keeps only the first token.
    pub(super) attributed_state: Option<String>,
    pub(super) pending_reason: Option<String>,
    pub(super) eligible_time: Option<String>,
    pub(super) start_time: Option<String>,
}

pub(super) enum QueueProbeResult {
    Probe(Option<QueueDiagnosticsProbe>),
    Unavailable(String),
}

/// Probes scheduler state using `squeue` first and `sacct` as fallback.
///
/// This returns only the state (no queue diagnostics), so sacct is skipped
/// whenever squeue already resolved a live state — no user-visible field is
/// derived from the discarded sacct probe in that case.
pub fn probe_scheduler_status(job_id: &str, options: &SchedulerOptions) -> SchedulerStatus {
    probe_status_components_inner(job_id, options, false).0
}

/// Probes scheduler state and any live `squeue` queue diagnostics without
/// spawning an extra `sacct` call when `squeue` already resolved a live state.
pub(in crate::job) fn probe_scheduler_status_live_components(
    job_id: &str,
    options: &SchedulerOptions,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    probe_status_components_inner(job_id, options, false)
}

/// Probes scheduler state and returns queue-facing diagnostics when available.
pub fn probe_scheduler_status_with_queue_diagnostics(
    job_id: &str,
    options: &SchedulerOptions,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    probe_status_components(job_id, options)
}

/// Session-scoped scheduler probe for long-running watch loops.
///
/// Calls `sacct` at most once while `squeue` reports a live state so the
/// immutable `eligible_time` diagnostic can be cached for the session, then
/// skips `sacct` on subsequent live ticks and only invokes it again once
/// `squeue` no longer lists the job or reports a terminal state.
#[derive(Debug, Default, Clone)]
pub(in crate::job) struct WatchSchedulerProbe {
    sacct_eligible_probed: bool,
    cached_eligible_time: Option<String>,
}

impl WatchSchedulerProbe {
    pub(in crate::job) fn new() -> Self {
        Self::default()
    }

    pub(in crate::job) fn probe(
        &mut self,
        job_id: &str,
        options: &SchedulerOptions,
    ) -> (SchedulerStatus, Option<QueueDiagnostics>) {
        let need_initial_sacct = !self.sacct_eligible_probed;
        let (status, mut diagnostics) =
            probe_status_components_inner(job_id, options, need_initial_sacct);
        if need_initial_sacct {
            if status.source != SchedulerSource::LocalOnly {
                self.sacct_eligible_probed = true;
                self.cached_eligible_time =
                    diagnostics.as_ref().and_then(|d| d.eligible_time.clone());
            }
        } else if let Some(cached) = self.cached_eligible_time.clone() {
            match diagnostics.as_mut() {
                Some(diag) if diag.eligible_time.is_none() => {
                    diag.eligible_time = Some(cached);
                }
                None => {
                    diagnostics = Some(QueueDiagnostics {
                        pending_reason: None,
                        eligible_time: Some(cached),
                        start_time: None,
                    });
                }
                _ => {}
            }
        }
        (status, diagnostics)
    }
}

/// Parses the first non-empty pipe-delimited `squeue -h -o "%T|%r|%S"` row.
pub(in crate::job) fn parse_squeue_queue_diagnostics_output(
    stdout: &str,
) -> Option<QueueDiagnosticsProbe> {
    let row = stdout
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    let mut fields = row.split('|').map(str::trim);
    let raw_state = fields.next();
    let state = raw_state.and_then(normalize_scheduler_state_field);
    let attributed_state = raw_state.and_then(attributed_state_field);
    let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
    let start_time = fields.next().and_then(normalize_scheduler_metadata);
    Some(QueueDiagnosticsProbe {
        state,
        attributed_state,
        pending_reason,
        start_time,
        ..QueueDiagnosticsProbe::default()
    })
}

pub(super) fn probe_squeue_queue_diagnostics_result(
    job_id: &str,
    binary: &str,
) -> QueueProbeResult {
    let mut command = Command::new(binary);
    command.args(["-h", "-j", job_id, "-o", "%T|%r|%S"]);
    let output = match run_scheduler_command(&mut command, "squeue", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return QueueProbeResult::Unavailable(detail),
            None => return QueueProbeResult::Probe(None),
        },
    };
    if !output.status.success() {
        return QueueProbeResult::Probe(None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    QueueProbeResult::Probe(parse_squeue_queue_diagnostics_output(&stdout))
}

/// Parses the first non-empty pipe-delimited
/// `sacct -n -X --format=State,Eligible,Start,Reason --parsable2` row.
pub(in crate::job) fn parse_sacct_queue_diagnostics_output(
    stdout: &str,
) -> Option<QueueDiagnosticsProbe> {
    let row = stdout
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())?;
    let mut fields = row.split('|').map(str::trim);
    let raw_state = fields.next();
    let state = raw_state.and_then(normalize_scheduler_state_field);
    let attributed_state = raw_state.and_then(attributed_state_field);
    let eligible_time = fields.next().and_then(normalize_scheduler_metadata);
    let start_time = fields.next().and_then(normalize_scheduler_metadata);
    let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
    Some(QueueDiagnosticsProbe {
        state,
        attributed_state,
        pending_reason,
        eligible_time,
        start_time,
    })
}

pub(super) fn probe_sacct_queue_diagnostics_result(job_id: &str, binary: &str) -> QueueProbeResult {
    let mut command = Command::new(binary);
    command.args([
        "-n",
        "-X",
        "-j",
        job_id,
        "--format=State,Eligible,Start,Reason",
        "--parsable2",
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return QueueProbeResult::Unavailable(detail),
            None => return QueueProbeResult::Probe(None),
        },
    };
    if !output.status.success() {
        return QueueProbeResult::Probe(None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    QueueProbeResult::Probe(parse_sacct_queue_diagnostics_output(&stdout))
}

pub(in crate::job) fn probe_status_components(
    job_id: &str,
    options: &SchedulerOptions,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    // The status/watch surfaces render sacct-sourced queue diagnostics
    // (eligible time) even for live jobs, so this entry point always probes
    // sacct to keep that output intact.
    probe_status_components_inner(job_id, options, true)
}

fn probe_status_components_inner(
    job_id: &str,
    options: &SchedulerOptions,
    always_probe_sacct: bool,
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    let (squeue, squeue_unavailable) =
        match probe_squeue_queue_diagnostics_result(job_id, &options.squeue_bin) {
            QueueProbeResult::Probe(probe) => (probe, None),
            QueueProbeResult::Unavailable(reason) => (None, Some(reason)),
        };
    let (sacct, sacct_unavailable) =
        if always_probe_sacct || squeue_state_needs_sacct(squeue.as_ref()) {
            match probe_sacct_queue_diagnostics_result(job_id, &options.sacct_bin) {
                QueueProbeResult::Probe(probe) => (probe, None),
                QueueProbeResult::Unavailable(reason) => (None, Some(reason)),
            }
        } else {
            (None, None)
        };
    let unavailable = [squeue_unavailable, sacct_unavailable]
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    assemble_status_components(squeue.as_ref(), sacct.as_ref(), &unavailable)
}

/// Assembles the raw `(SchedulerStatus, QueueDiagnostics)` pair from an optional
/// squeue probe (authoritative for live jobs) and sacct probe (authoritative for
/// terminal accounting). A job resolved by neither yields the shared
/// "scheduler state is unavailable" status.
pub(in crate::job) fn assemble_status_components(
    squeue: Option<&QueueDiagnosticsProbe>,
    sacct: Option<&QueueDiagnosticsProbe>,
    unavailable: &[String],
) -> (SchedulerStatus, Option<QueueDiagnostics>) {
    let mut scheduler = scheduler_status_from_probe(squeue, SchedulerSource::Squeue)
        .or_else(|| scheduler_status_from_probe(sacct, SchedulerSource::Sacct))
        .unwrap_or_else(|| SchedulerStatus {
            state: JobState::Unknown.as_str().to_string(),
            source: SchedulerSource::LocalOnly,
            terminal: false,
            failed: false,
            detail: Some(if unavailable.is_empty() {
                "scheduler state is unavailable because squeue/sacct could not determine this job"
                    .to_string()
            } else {
                format!(
                    "scheduler state is not available: {}",
                    unavailable.join("; ")
                )
            }),
        });
    // squeue's `%T` never carries the `by <uid>` attribution; sacct's State
    // does, so keep it when both report the same state.
    if scheduler.detail.is_none() {
        scheduler.detail = sacct
            .and_then(|probe| probe.attributed_state.clone())
            .filter(|raw| state_attribution_matches(raw, &scheduler.state));
    }
    let queue_diagnostics = build_status_queue_diagnostics(&scheduler, squeue, sacct);
    (scheduler, queue_diagnostics)
}

/// Returns `true` when sacct is still required after a squeue probe: squeue
/// reports live (queued/running) jobs, so any state it returns that is not
/// terminal is authoritative and lets us skip sacct. When squeue is empty (job
/// left the queue) or the state is terminal, accounting remains authoritative.
fn squeue_state_needs_sacct(squeue: Option<&QueueDiagnosticsProbe>) -> bool {
    match squeue.and_then(|probe| probe.state.as_deref()) {
        Some(state) => is_terminal_state(state),
        None => true,
    }
}

/// Batched raw scheduler probe. Issues ONE squeue for every job id and, only for
/// the jobs squeue did not resolve to a live state, ONE sacct. Returns the same
/// raw `(SchedulerStatus, Option<QueueDiagnostics>)` pair `probe_scheduler_status`
/// / `probe_status_components` yield per job (before reconciliation). A job id
/// absent from all probe output maps to the same "scheduler state is unavailable"
/// status the single-job probe produces.
///
/// sacct is gated here (skipped for jobs squeue already reports as live):
/// batched callers such as `diff --jobs` never render the sacct-only
/// `eligible_time` diagnostic, so gating is output-neutral for them.
pub fn probe_scheduler_status_many(
    job_ids: &[&str],
    options: &SchedulerOptions,
) -> BTreeMap<String, (SchedulerStatus, Option<QueueDiagnostics>)> {
    let mut result = BTreeMap::new();
    if job_ids.is_empty() {
        return result;
    }
    // Preserve order while de-duplicating for the comma-joined `-j` list.
    let mut unique = Vec::new();
    for id in job_ids {
        if !unique.contains(id) {
            unique.push(*id);
        }
    }

    let (squeue_map, squeue_unavailable) = probe_squeue_batch(&unique, &options.squeue_bin);
    let squeue_resolved: BTreeMap<&str, QueueDiagnosticsProbe> = unique
        .iter()
        .copied()
        .filter_map(|id| lookup_batch_probe(&squeue_map, id).map(|probe| (id, probe)))
        .collect();
    let sacct_ids = unique
        .iter()
        .copied()
        .filter(|id| squeue_state_needs_sacct(squeue_resolved.get(id)))
        .collect::<Vec<_>>();
    let (sacct_map, sacct_unavailable) = if sacct_ids.is_empty() {
        (BTreeMap::new(), None)
    } else {
        probe_sacct_batch(&sacct_ids, &options.sacct_bin)
    };

    for id in unique {
        let unavailable = [squeue_unavailable.clone(), sacct_unavailable.clone()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        let sacct_probe = lookup_batch_probe(&sacct_map, id);
        let components =
            assemble_status_components(squeue_resolved.get(id), sacct_probe.as_ref(), &unavailable);
        result.insert(id.to_string(), components);
    }
    result
}

/// Priority rank for aggregating multiple Slurm array task rows under one
/// tracked parent job ID: active running > other active non-terminal >
/// pending > failed terminal > completed > unknown.
pub(super) fn array_probe_state_rank(probe: &QueueDiagnosticsProbe) -> u8 {
    let Some(state) = probe.state.as_deref() else {
        return 0;
    };
    let parsed = JobState::parse(state);
    if parsed == JobState::Running {
        5
    } else if !parsed.is_terminal() && parsed != JobState::Pending && parsed != JobState::Unknown {
        4
    } else if parsed == JobState::Pending {
        3
    } else if parsed.is_terminal() && !parsed.is_success() {
        2
    } else if parsed.is_success() {
        1
    } else {
        0
    }
}

pub(super) fn merge_array_probes(
    mut current: QueueDiagnosticsProbe,
    candidate: &QueueDiagnosticsProbe,
) -> QueueDiagnosticsProbe {
    if array_probe_state_rank(candidate) > array_probe_state_rank(&current) {
        let fallback_eligible = current.eligible_time;
        let fallback_start = current.start_time;
        let fallback_reason = current.pending_reason;
        current = candidate.clone();
        if current.eligible_time.is_none() {
            current.eligible_time = fallback_eligible;
        }
        if current.start_time.is_none() {
            current.start_time = fallback_start;
        }
        if current.pending_reason.is_none() {
            current.pending_reason = fallback_reason;
        }
    } else {
        if current.eligible_time.is_none() {
            current.eligible_time = candidate.eligible_time.clone();
        }
        if current.start_time.is_none() {
            current.start_time = candidate.start_time.clone();
        }
        if current.pending_reason.is_none() {
            current.pending_reason = candidate.pending_reason.clone();
        }
        if current.attributed_state.is_none() && current.state == candidate.state {
            current.attributed_state = candidate.attributed_state.clone();
        }
    }
    current
}

/// Resolves a tracked job ID from a batched probe table, falling back to
/// aggregating array task rows whose prefix before `_` equals `job_id`
/// (e.g. `123_1`, `123_[2-4]`) when no exact row exists.
fn lookup_batch_probe(
    map: &BTreeMap<String, QueueDiagnosticsProbe>,
    job_id: &str,
) -> Option<QueueDiagnosticsProbe> {
    if let Some(exact) = map.get(job_id) {
        return Some(exact.clone());
    }
    let array_prefix = format!("{job_id}_");
    let mut aggregated: Option<QueueDiagnosticsProbe> = None;
    for (row_id, probe) in map.range(array_prefix.clone()..) {
        if !row_id.starts_with(&array_prefix) {
            break;
        }
        aggregated = Some(match aggregated {
            None => probe.clone(),
            Some(current) => merge_array_probes(current, probe),
        });
    }
    aggregated
}

/// Parses multi-column batched `squeue -h -o "%i|%T|%r|%S"` table output.
pub(in crate::job) fn parse_squeue_batch_output(
    stdout: &str,
) -> BTreeMap<String, QueueDiagnosticsProbe> {
    let mut probes_by_job_id = BTreeMap::new();
    for line in stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let mut fields = line.split('|').map(str::trim);
        let Some(job_id) = fields.next().filter(|id| !id.is_empty()) else {
            continue;
        };
        let raw_state = fields.next();
        let state = raw_state.and_then(normalize_scheduler_state_field);
        let attributed_state = raw_state.and_then(attributed_state_field);
        let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
        let start_time = fields.next().and_then(normalize_scheduler_metadata);
        probes_by_job_id
            .entry(job_id.to_string())
            .or_insert(QueueDiagnosticsProbe {
                state,
                attributed_state,
                pending_reason,
                start_time,
                ..QueueDiagnosticsProbe::default()
            });
    }
    probes_by_job_id
}

pub(super) fn probe_squeue_batch(
    job_ids: &[&str],
    binary: &str,
) -> (BTreeMap<String, QueueDiagnosticsProbe>, Option<String>) {
    let joined = job_ids.join(",");
    let mut command = Command::new(binary);
    command.args(["-h", "-j", &joined, "-o", "%i|%T|%r|%S"]);
    let output = match run_scheduler_command(&mut command, "squeue", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return (BTreeMap::new(), Some(detail)),
            None => return (BTreeMap::new(), None),
        },
    };
    if !output.status.success() {
        return (BTreeMap::new(), None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    (parse_squeue_batch_output(&stdout), None)
}

/// Parses multi-column batched
/// `sacct -n -X --format=JobID,State,Eligible,Start,Reason --parsable2` output.
pub(in crate::job) fn parse_sacct_batch_output(
    stdout: &str,
) -> BTreeMap<String, QueueDiagnosticsProbe> {
    let mut probes_by_job_id = BTreeMap::new();
    for line in stdout
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        let mut fields = line.split('|').map(str::trim);
        let Some(job_id) = fields.next().filter(|id| !id.is_empty()) else {
            continue;
        };
        let raw_state = fields.next();
        let state = raw_state.and_then(normalize_scheduler_state_field);
        let attributed_state = raw_state.and_then(attributed_state_field);
        let eligible_time = fields.next().and_then(normalize_scheduler_metadata);
        let start_time = fields.next().and_then(normalize_scheduler_metadata);
        let pending_reason = fields.next().and_then(normalize_scheduler_metadata);
        probes_by_job_id
            .entry(job_id.to_string())
            .or_insert(QueueDiagnosticsProbe {
                state,
                attributed_state,
                pending_reason,
                eligible_time,
                start_time,
            });
    }
    probes_by_job_id
}

pub(super) fn probe_sacct_batch(
    job_ids: &[&str],
    binary: &str,
) -> (BTreeMap<String, QueueDiagnosticsProbe>, Option<String>) {
    let joined = job_ids.join(",");
    let mut command = Command::new(binary);
    command.args([
        "-n",
        "-X",
        "-j",
        &joined,
        "--format=JobID,State,Eligible,Start,Reason",
        "--parsable2",
    ]);
    let output = match run_scheduler_command(&mut command, "sacct", binary) {
        Ok(output) => output,
        Err(err) => match err.unavailable_detail() {
            Some(detail) => return (BTreeMap::new(), Some(detail)),
            None => return (BTreeMap::new(), None),
        },
    };
    if !output.status.success() {
        return (BTreeMap::new(), None);
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    (parse_sacct_batch_output(&stdout), None)
}

pub(super) fn build_status_queue_diagnostics(
    scheduler: &SchedulerStatus,
    squeue: Option<&QueueDiagnosticsProbe>,
    sacct: Option<&QueueDiagnosticsProbe>,
) -> Option<QueueDiagnostics> {
    let pending_reason = if JobState::parse(&scheduler.state) == JobState::Pending {
        squeue
            .and_then(|probe| probe.pending_reason.clone())
            .or_else(|| {
                match sacct
                    .and_then(|probe| probe.state.as_deref())
                    .map(JobState::parse)
                {
                    Some(JobState::Pending) => sacct.and_then(|probe| probe.pending_reason.clone()),
                    _ => None,
                }
            })
    } else {
        None
    };
    let diagnostics = QueueDiagnostics {
        pending_reason,
        eligible_time: sacct.and_then(|probe| probe.eligible_time.clone()),
        start_time: squeue
            .and_then(|probe| probe.start_time.clone())
            .or_else(|| sacct.and_then(|probe| probe.start_time.clone())),
    };
    (diagnostics.pending_reason.is_some()
        || diagnostics.eligible_time.is_some()
        || diagnostics.start_time.is_some())
    .then_some(diagnostics)
}

pub(super) fn scheduler_status_from_probe(
    probe: Option<&QueueDiagnosticsProbe>,
    source: SchedulerSource,
) -> Option<SchedulerStatus> {
    let probe = probe?;
    let mut status = build_scheduler_status(probe.state.clone()?, source);
    status.detail = probe
        .attributed_state
        .clone()
        .filter(|raw| state_attribution_matches(raw, &status.state));
    Some(status)
}
