//! Smoke-test and synthetic preemption-test CLI handlers (`hpc-compose test`).

mod dev_cluster;
mod preemption;
mod wait;

#[cfg(test)]
mod tests;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};

use crate::cli::OutputFormat;
use crate::context::ResolvedContext;
use crate::interrupt::{InterruptGuard, InterruptedError};
use crate::job::lifecycle::acquire_up_invocation_lock;
use crate::job::observations::{
    SchedulerOptions, StatusSnapshot, build_status_snapshot, parse_compact_duration_for_flag,
};
use crate::job::repository::{SubmissionBackend, SubmissionRecord};
use crate::output;
use crate::output::runtime::{
    PreemptionTestSummary, SmokePhase, SmokeTestMode, SmokeTestOutput, print_smoke_output,
};
use crate::progress::{ProgressReporter, WaitProgress};
use crate::spec::{SignalConfig, parse_slurm_time_limit};

use super::common::PrepareFlags;
use super::local::{LocalPrepareOptions, prepare_local_launch, start_prepared_local_launch};
use super::submission::{
    AcceptedJob, SlurmPrepareOptions, prepare_slurm_submission, submit_prepared_slurm_submission,
};
use dev_cluster::{DevClusterSmokeOptions, smoke_test_via_dev_cluster};
#[cfg(test)]
pub(super) use preemption::{evaluate_preemption_snapshot, validate_preemption_contract};
use preemption::{
    preemption_signal_target, requeue_preemption_job, send_preemption_signal,
    wait_for_preemption_attempt_until, wait_for_preemption_ready_until,
};
use wait::{
    SmokeWaitOutcome, manual_smoke_cancel_command, sleep_with_progress,
    wait_for_smoke_terminal_until,
};
#[cfg(test)]
pub(super) use wait::{cancel_smoke_job, evaluate_smoke_snapshot};

/// Validated execution mode for `hpc-compose test`.
#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum SmokeMode {
    Local,
    Submit { time: String, dev_cluster: bool },
    Preemption { time: String, grace_seconds: u64 },
}

impl SmokeMode {
    /// Validates mutually exclusive execution mode flags and associated durations.
    pub(crate) fn from_cli_flags(
        local: bool,
        submit: bool,
        dev_cluster: bool,
        preemption: bool,
        time: String,
        preemption_grace: Option<String>,
    ) -> Result<Self> {
        let usage =
            |message: &str| -> Result<Self> { Err(crate::exit::UsageError::new(message).into()) };
        if dev_cluster && !submit {
            return usage("test --dev-cluster requires --submit");
        }
        let mode_count = [local, submit, preemption]
            .into_iter()
            .filter(|enabled| *enabled)
            .count();
        if mode_count != 1 {
            return usage(
                "test requires exactly one execution mode; choose --local, --submit, or --preemption",
            );
        }
        if preemption_grace.is_some() && !preemption {
            return usage("--preemption-grace is only valid with test --preemption");
        }
        if dev_cluster && preemption {
            return usage("test --dev-cluster is only valid with test --submit smoke tests");
        }
        if submit || preemption {
            parse_slurm_time_limit(&time).context("test --time is invalid")?;
        }
        if local {
            return Ok(Self::Local);
        }
        if submit {
            return Ok(Self::Submit { time, dev_cluster });
        }
        let grace_seconds = match preemption_grace {
            Some(value) => parse_compact_duration_for_flag(&value, "--preemption-grace")
                .context("test --preemption-grace is invalid")?,
            None => 10,
        };
        Ok(Self::Preemption {
            time,
            grace_seconds,
        })
    }
}

/// Options for `hpc-compose test`.
#[derive(Debug, Clone)]
pub(crate) struct SmokeTestOptions {
    pub(crate) mode: SmokeMode,
    pub(crate) timeout: String,
    pub(crate) script_out: Option<PathBuf>,
    pub(crate) wrap: Vec<String>,
    pub(crate) flags: PrepareFlags,
    pub(crate) format: Option<OutputFormat>,
    pub(crate) quiet: bool,
}

pub(crate) fn smoke_test(context: ResolvedContext, options: SmokeTestOptions) -> Result<()> {
    let SmokeTestOptions {
        mode: smoke_mode,
        timeout,
        script_out,
        wrap,
        flags,
        format,
        quiet,
    } = options;
    let timeout_seconds = parse_compact_duration_for_flag(&timeout, "--timeout")
        .context("test --timeout is invalid")?;
    let output_format = output::resolve_output_format(format);
    if let SmokeMode::Submit {
        ref time,
        dev_cluster: true,
    } = smoke_mode
    {
        return smoke_test_via_dev_cluster(
            &context,
            DevClusterSmokeOptions {
                time,
                timeout: &timeout,
                script_out,
                wrap: &wrap,
                flags,
                output_format,
                quiet,
            },
        );
    }
    let _up_lock = acquire_up_invocation_lock(&context.compose_file.value)?;
    // Ctrl-C unwinds cleanly; once a job exists it is cancelled (below) so a
    // smoke test never leaves work behind on the cluster.
    let _interrupt_guard = InterruptGuard::install();
    let scheduler_options = SchedulerOptions {
        squeue_bin: context.binaries.squeue.value.clone(),
        sacct_bin: context.binaries.sacct.value.clone(),
    };

    let (preemption, preemption_grace_seconds) = match &smoke_mode {
        SmokeMode::Preemption { grace_seconds, .. } => (true, Some(*grace_seconds)),
        SmokeMode::Local | SmokeMode::Submit { .. } => (false, None),
    };

    let (backend, record, script_path, preemption_signal) = match smoke_mode {
        SmokeMode::Local => {
            let prepared = prepare_local_launch(
                &context,
                LocalPrepareOptions {
                    script_out,
                    wrap: &wrap,
                    flags,
                    output_format,
                    quiet,
                    dev_reload: false,
                },
                |_| Ok(()),
            )?;
            let outcome = start_prepared_local_launch(&prepared)?;
            (
                SubmissionBackend::Local,
                outcome.record,
                prepared.script_path.clone(),
                None,
            )
        }
        SmokeMode::Submit { time, .. } | SmokeMode::Preemption { time, .. } => {
            let prepared = prepare_slurm_submission(
                &context,
                SlurmPrepareOptions {
                    script_out,
                    time_override: Some(time),
                    wrap: &wrap,
                    flags,
                    watch: false,
                    allow_resume_changes: false,
                    output_format,
                    quiet,
                },
                |plan| {
                    if preemption {
                        preemption::validate_preemption_contract(plan)?;
                    }
                    Ok(())
                },
            )?;
            let progress = ProgressReporter::new(!quiet && output_format == OutputFormat::Text);
            let outcome = submit_prepared_slurm_submission(&context, &prepared, &progress)?;
            let record = require_tracked_smoke_submission(outcome.tracked_submission.as_ref())?;
            (
                SubmissionBackend::Slurm,
                record,
                prepared.script_path.clone(),
                prepared.runtime_plan.slurm.signal.clone(),
            )
        }
    };

    let mode = if preemption {
        SmokeTestMode::Preemption
    } else {
        SmokeTestMode::Smoke
    };
    let show_progress = !quiet && output_format == OutputFormat::Text;
    let label = match mode {
        SmokeTestMode::Smoke => "smoke test",
        SmokeTestMode::Preemption => "preemption test",
    };
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    let wait_progress = WaitProgress::new(
        show_progress,
        format!("{label} job {}", record.job_id),
        Some(Duration::from_secs(timeout_seconds)),
    );
    let waited = run_smoke_phases(SmokePhaseInputs {
        context: &context,
        record: &record,
        scheduler_options: &scheduler_options,
        preemption,
        preemption_signal: preemption_signal.as_ref(),
        preemption_grace_seconds,
        deadline,
        progress: &wait_progress,
    });
    let SmokePhaseResult {
        snapshot,
        timed_out,
        mut phases,
        preemption_summary,
    } = match waited {
        Ok(result) => result,
        Err(err) => {
            wait_progress.finish(false);
            if err.downcast_ref::<InterruptedError>().is_some() {
                let cancelled = wait::cancel_smoke_job(&context, &record, "was interrupted");
                let detail = if cancelled {
                    format!("cancelled {label} job {}", record.job_id)
                } else {
                    format!(
                        "could not confirm that {label} job {} was cancelled; cancel it with {}",
                        record.job_id,
                        manual_smoke_cancel_command(&context, &record)
                    )
                };
                return Err(InterruptedError::new("test", detail).into());
            }
            return Err(err);
        }
    };
    wait_progress.finish(!timed_out);
    drop(wait_progress);
    if timed_out {
        wait::cancel_smoke_job(&context, &record, "timed out");
    }
    let mut evaluation = if preemption {
        preemption::evaluate_preemption_snapshot(&snapshot)
    } else {
        wait::evaluate_smoke_snapshot(&snapshot)
    };
    if timed_out {
        let timeout_reason = format!("{label} timed out after {timeout_seconds}s");
        evaluation.ok = false;
        evaluation.failure_reason = Some(match evaluation.failure_reason {
            Some(reason) => format!("{timeout_reason}; {reason}"),
            None => timeout_reason,
        });
    }
    phases.push(SmokePhase {
        name: "terminal",
        status: if timed_out { "timeout" } else { "ok" },
    });
    phases.push(SmokePhase {
        name: "evaluate",
        status: if evaluation.ok { "ok" } else { "failed" },
    });
    let evaluation_ok = evaluation.ok;
    let evaluation_failure_reason = evaluation.failure_reason.clone();
    let report = SmokeTestOutput {
        schema_version: crate::output::OUTPUT_SCHEMA_VERSION,
        mode,
        ok: evaluation_ok,
        backend,
        compose_file: record.compose_file.clone(),
        job_id: record.job_id.clone(),
        script_path,
        timeout_seconds,
        preemption: preemption_summary,
        phases,
        services: evaluation.services,
        failure_reason: evaluation.failure_reason,
    };
    print_smoke_output(output_format, &report)?;
    if !evaluation_ok {
        bail!(
            "{}",
            evaluation_failure_reason.unwrap_or_else(|| "smoke test failed".to_string())
        );
    }
    Ok(())
}

struct SmokePhaseInputs<'a> {
    context: &'a ResolvedContext,
    record: &'a SubmissionRecord,
    scheduler_options: &'a SchedulerOptions,
    preemption: bool,
    preemption_signal: Option<&'a SignalConfig>,
    preemption_grace_seconds: Option<u64>,
    deadline: Instant,
    progress: &'a WaitProgress,
}

struct SmokePhaseResult {
    snapshot: StatusSnapshot,
    timed_out: bool,
    phases: Vec<SmokePhase>,
    preemption_summary: Option<PreemptionTestSummary>,
}

/// Drives a submitted smoke or preemption test until the job ends, the
/// deadline passes, or Ctrl-C (an interrupted error the caller turns into a
/// cancellation).
fn run_smoke_phases(inputs: SmokePhaseInputs<'_>) -> Result<SmokePhaseResult> {
    let SmokePhaseInputs {
        context,
        record,
        scheduler_options,
        preemption,
        preemption_signal,
        preemption_grace_seconds,
        deadline,
        progress,
    } = inputs;
    let mut phases = vec![SmokePhase {
        name: "launch",
        status: "ok",
    }];
    let mut preemption_summary = None;
    let (snapshot, timed_out) = if preemption {
        let (ready_snapshot, ready_outcome) =
            wait_for_preemption_ready_until(record, scheduler_options, deadline, progress)?;
        phases.push(SmokePhase {
            name: "running",
            status: match ready_outcome {
                SmokeWaitOutcome::TimedOut => "timeout",
                SmokeWaitOutcome::ConditionMet => "ok",
                SmokeWaitOutcome::Terminal => "failed",
            },
        });
        if ready_outcome != SmokeWaitOutcome::ConditionMet {
            (ready_snapshot, ready_outcome == SmokeWaitOutcome::TimedOut)
        } else {
            let signal = preemption_signal.context("test --preemption requires slurm.signal")?;
            progress.set_phase(format!("sending {}", signal.name.as_str()));
            send_preemption_signal(context, record, signal)?;
            phases.push(SmokePhase {
                name: "signal",
                status: "ok",
            });
            let grace_seconds = preemption_grace_seconds.unwrap_or(10);
            let remaining_before_grace = deadline.saturating_duration_since(Instant::now());
            preemption_summary = Some(PreemptionTestSummary {
                signal: signal.name.as_str().to_string(),
                signal_target: preemption_signal_target(signal.shell),
                grace_seconds,
                observed_attempt: None,
                observed_is_resume: None,
            });
            progress.set_phase(format!("grace period ({grace_seconds}s)"));
            if remaining_before_grace < Duration::from_secs(grace_seconds) {
                sleep_with_progress(remaining_before_grace, progress)?;
                (
                    build_status_snapshot(
                        &record.compose_file,
                        Some(&record.job_id),
                        scheduler_options,
                    )?,
                    true,
                )
            } else {
                sleep_with_progress(Duration::from_secs(grace_seconds), progress)?;
                progress.set_phase("requeueing");
                requeue_preemption_job(context, record)?;
                phases.push(SmokePhase {
                    name: "requeue",
                    status: "ok",
                });
                let (attempt_snapshot, attempt_outcome) = wait_for_preemption_attempt_until(
                    record,
                    scheduler_options,
                    deadline,
                    progress,
                )?;
                phases.push(SmokePhase {
                    name: "attempt_2",
                    status: match attempt_outcome {
                        SmokeWaitOutcome::TimedOut => "timeout",
                        SmokeWaitOutcome::ConditionMet => "ok",
                        SmokeWaitOutcome::Terminal => "failed",
                    },
                });
                if let Some(summary) = &mut preemption_summary {
                    summary.observed_attempt = attempt_snapshot.attempt;
                    summary.observed_is_resume = attempt_snapshot.is_resume;
                }
                if attempt_outcome != SmokeWaitOutcome::ConditionMet {
                    (
                        attempt_snapshot,
                        attempt_outcome == SmokeWaitOutcome::TimedOut,
                    )
                } else {
                    let (terminal_snapshot, terminal_outcome) = wait_for_smoke_terminal_until(
                        record,
                        scheduler_options,
                        deadline,
                        progress,
                    )?;
                    (
                        terminal_snapshot,
                        terminal_outcome == SmokeWaitOutcome::TimedOut,
                    )
                }
            }
        }
    } else {
        let (terminal_snapshot, terminal_outcome) =
            wait_for_smoke_terminal_until(record, scheduler_options, deadline, progress)?;
        (
            terminal_snapshot,
            terminal_outcome == SmokeWaitOutcome::TimedOut,
        )
    };
    Ok(SmokePhaseResult {
        snapshot,
        timed_out,
        phases,
        preemption_summary,
    })
}

fn require_tracked_smoke_submission(
    tracked_submission: Option<&AcceptedJob>,
) -> Result<SubmissionRecord> {
    match tracked_submission {
        Some(job) if job.persisted => Ok(job.record.clone()),
        Some(job) => bail!(
            "smoke test submission accepted job {}, but tracking metadata could not be written. Check `squeue -j {}` or cancel with `scancel {}` before resubmitting",
            job.record.job_id,
            job.record.job_id,
            job.record.job_id
        ),
        None => bail!(
            "smoke test submission was not trackable; sbatch output did not include a job id. Check `squeue --me` before resubmitting"
        ),
    }
}
