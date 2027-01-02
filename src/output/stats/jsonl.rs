//! Structured JSONL stream DTOs and writer for `hpc-compose stats --format jsonl`.

use std::io::{self, Write};
use std::path::Path;

use serde::Serialize;

use crate::job::{
    AccountingRow, AccountingSnapshot, AccountingSummary, CollectorCoverage, CpuNodeSample,
    CpuSummary, FirstFailure, GpuDeviceSample, GpuProcessSample, HostFacts,
    PhaseConservationSummary, PhaseSourceKind, PhaseTelemetryRow, RunTelemetrySummary,
    StatsSnapshot, StepStats, WatchdogObservation, WatchdogSnapshot, scheduler_source_label,
};

use super::super::common::OUTPUT_SCHEMA_VERSION;

/// Closed internally tagged record emitted by `hpc-compose stats --format jsonl`.
#[derive(Debug, Serialize, schemars::JsonSchema)]
#[serde(tag = "record_type", rename_all = "snake_case")]
pub(crate) enum StatsJsonlRecord<'a> {
    /// Run-level summary record emitted first in every `stats --format jsonl` stream.
    Summary {
        schema_version: u32,
        job_id: &'a str,
        scheduler_state: &'a str,
        scheduler_source: &'static str,
        stats_source: &'a str,
        available: bool,
        reason: Option<&'a str>,
        metrics_dir: Option<&'a Path>,
        attempt: Option<u32>,
        is_resume: Option<bool>,
        resume_dir: Option<&'a Path>,
        first_failure: Option<&'a FirstFailure>,
        accounting: Option<&'a AccountingSnapshot>,
    },
    /// Slurm accounting availability and rollup summary (`stats --accounting`).
    AccountingSummary {
        job_id: &'a str,
        available: bool,
        reason: Option<&'a str>,
        source: &'a str,
        summary: Option<&'a AccountingSummary>,
    },
    /// One parsed `sacct` accounting row.
    AccountingRow {
        job_id: &'a str,
        row: &'a AccountingRow,
    },
    /// Captured compute-host hardware and software facts.
    HostFacts {
        job_id: &'a str,
        host_facts: &'a HostFacts,
    },
    /// Integrated run-level telemetry rollup (`stats --summary`).
    TelemetrySummary {
        job_id: &'a str,
        summary: &'a RunTelemetrySummary,
    },
    /// One phase-attributed telemetry row (`stats --by-phase`).
    Phase {
        job_id: &'a str,
        phase: &'a PhaseTelemetryRow,
    },
    /// Energy and walltime conservation summary across phases.
    PhaseConservation {
        job_id: &'a str,
        source: PhaseSourceKind,
        sampler_interval_seconds: u64,
        conservation: &'a PhaseConservationSummary,
    },
    /// Advisory diagnostic note attached to the stats snapshot.
    Note { job_id: &'a str, message: &'a str },
    /// Advisory watchdog status snapshot.
    Watchdog {
        job_id: &'a str,
        watchdog: &'a WatchdogSnapshot,
    },
    /// One individual watchdog observation row.
    WatchdogObservation {
        job_id: &'a str,
        observation: &'a WatchdogObservation,
    },
    /// Availability and node coverage of one metrics collector.
    Collector {
        job_id: &'a str,
        name: &'a str,
        enabled: bool,
        available: bool,
        note: Option<&'a str>,
        last_sampled_at: Option<&'a str>,
        coverage: Option<&'a CollectorCoverage>,
    },
    /// One latest sampled GPU device row.
    GpuDevice {
        job_id: &'a str,
        sampled_at: &'a str,
        device: &'a GpuDeviceSample,
    },
    /// One latest sampled GPU process row.
    GpuProcess {
        job_id: &'a str,
        sampled_at: &'a str,
        process: &'a GpuProcessSample,
    },
    /// One latest sampled host CPU node row.
    CpuNode {
        job_id: &'a str,
        sampled_at: &'a str,
        node: &'a CpuNodeSample,
    },
    /// Cross-node rollup of the latest host CPU sample.
    CpuSummary {
        job_id: &'a str,
        sampled_at: &'a str,
        summary: &'a CpuSummary,
    },
    /// One Slurm step statistics row (`sstat` or `sacct`).
    Step {
        job_id: &'a str,
        scheduler_state: &'a str,
        scheduler_source: &'static str,
        stats_source: &'a str,
        step: &'a StepStats,
    },
}

pub(crate) fn write_stats_snapshot_jsonl(
    writer: &mut impl Write,
    snapshot: &StatsSnapshot,
) -> io::Result<()> {
    let job_id = snapshot.job_id.as_str();
    let scheduler_state = snapshot.scheduler.state.as_str();
    let scheduler_source = scheduler_source_label(snapshot.scheduler.source);
    let stats_source = snapshot.source.as_str();

    write_jsonl_record(
        writer,
        &StatsJsonlRecord::Summary {
            schema_version: OUTPUT_SCHEMA_VERSION,
            job_id,
            scheduler_state,
            scheduler_source,
            stats_source,
            available: snapshot.available,
            reason: snapshot.reason.as_deref(),
            metrics_dir: snapshot.metrics_dir.as_deref(),
            attempt: snapshot.attempt,
            is_resume: snapshot.is_resume,
            resume_dir: snapshot.resume_dir.as_deref(),
            first_failure: snapshot.first_failure.as_ref(),
            accounting: snapshot.accounting.as_ref(),
        },
    )?;
    if let Some(accounting) = &snapshot.accounting {
        write_jsonl_record(
            writer,
            &StatsJsonlRecord::AccountingSummary {
                job_id,
                available: accounting.available,
                reason: accounting.reason.as_deref(),
                source: accounting.source.as_str(),
                summary: accounting.summary.as_ref(),
            },
        )?;
        for row in &accounting.rows {
            write_jsonl_record(writer, &StatsJsonlRecord::AccountingRow { job_id, row })?;
        }
    }
    if let Some(host_facts) = &snapshot.host_facts {
        write_jsonl_record(writer, &StatsJsonlRecord::HostFacts { job_id, host_facts })?;
    }
    if let Some(summary) = &snapshot.summary {
        write_jsonl_record(
            writer,
            &StatsJsonlRecord::TelemetrySummary { job_id, summary },
        )?;
    }
    if let Some(phases) = &snapshot.phases {
        for phase in &phases.phases {
            write_jsonl_record(writer, &StatsJsonlRecord::Phase { job_id, phase })?;
        }
        write_jsonl_record(
            writer,
            &StatsJsonlRecord::PhaseConservation {
                job_id,
                source: phases.source,
                sampler_interval_seconds: phases.sampler_interval_seconds,
                conservation: &phases.conservation,
            },
        )?;
    }
    for note in &snapshot.notes {
        write_jsonl_record(
            writer,
            &StatsJsonlRecord::Note {
                job_id,
                message: note.as_str(),
            },
        )?;
    }
    if let Some(watchdog) = &snapshot.watchdog {
        write_jsonl_record(writer, &StatsJsonlRecord::Watchdog { job_id, watchdog })?;
        for observation in &watchdog.observations {
            write_jsonl_record(
                writer,
                &StatsJsonlRecord::WatchdogObservation {
                    job_id,
                    observation,
                },
            )?;
        }
    }
    if let Some(sampler) = &snapshot.sampler {
        for collector in &sampler.collectors {
            write_jsonl_record(
                writer,
                &StatsJsonlRecord::Collector {
                    job_id,
                    name: collector.name.as_str(),
                    enabled: collector.enabled,
                    available: collector.available,
                    note: collector.note.as_deref(),
                    last_sampled_at: collector.last_sampled_at.as_deref(),
                    coverage: collector.coverage.as_ref(),
                },
            )?;
        }
        if let Some(gpu) = &sampler.gpu {
            let sampled_at = gpu.sampled_at.as_str();
            for device in &gpu.gpus {
                write_jsonl_record(
                    writer,
                    &StatsJsonlRecord::GpuDevice {
                        job_id,
                        sampled_at,
                        device,
                    },
                )?;
            }
            for process in &gpu.processes {
                write_jsonl_record(
                    writer,
                    &StatsJsonlRecord::GpuProcess {
                        job_id,
                        sampled_at,
                        process,
                    },
                )?;
            }
        }
        if let Some(cpu) = &sampler.cpu {
            let sampled_at = cpu.sampled_at.as_str();
            for node in &cpu.nodes {
                write_jsonl_record(
                    writer,
                    &StatsJsonlRecord::CpuNode {
                        job_id,
                        sampled_at,
                        node,
                    },
                )?;
            }
            write_jsonl_record(
                writer,
                &StatsJsonlRecord::CpuSummary {
                    job_id,
                    sampled_at,
                    summary: &cpu.summary,
                },
            )?;
        }
    }
    for step in &snapshot.steps {
        write_jsonl_record(
            writer,
            &StatsJsonlRecord::Step {
                job_id,
                scheduler_state,
                scheduler_source,
                stats_source,
                step,
            },
        )?;
    }
    Ok(())
}

fn write_jsonl_record(writer: &mut impl Write, record: &StatsJsonlRecord<'_>) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, record).map_err(io::Error::other)?;
    writeln!(writer)
}
