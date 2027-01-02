//! Exhaustive live redaction for telemetry summaries, phase reports, host
//! facts, sampler snapshots, step stats, and Slurm accounting snapshots.

use crate::job::{
    AccountingRow, AccountingSnapshot, AccountingSummary, CollectorStatus, CpuNodeSample,
    CpuSnapshot, CpuSummary, GpuDeviceSample, GpuNodeSummary, GpuSnapshot, HostFacts, HostGpuFact,
    PhaseConservationSummary, PhaseTelemetryReport, PhaseTelemetryRow, RunTelemetrySummary,
    SamplerSnapshot, SlurmSamplerSnapshot, StepStats,
};
use crate::redaction::RedactKind;

use super::context::RedactCtx;
use super::records::redact_collector_coverage;

pub(super) fn redact_run_telemetry_summary(summary: &mut RunTelemetrySummary) {
    let RunTelemetrySummary {
        observed_seconds: _,
        uncovered_seconds: _,
        coverage_ratio: _,
        allocation_evidence: _,
        cpu_util_pct: _,
        gpu_util_pct: _,
        peak_gpu_memory_mib: _,
        peak_fleet_gpu_memory_mib: _,
        idle_gpu_seconds: _,
        idle_gpu_threshold_pct: _,
        idle_gpu_basis: _,
        gpu_energy_joules: _,
        gpu_energy_wh: _,
        gpu_power_mean_w: _,
        gpu_power_paired_wall_seconds: _,
        gpu_energy_basis: _,
        queue_wait_seconds: _,
        time_to_ready_seconds: _,
        wall_seconds: _,
        parsed_jsonl_lines: _,
        skipped_jsonl_lines: _,
        unobserved_tail_seconds: _,
        unobserved_tail_known: _,
        summarized_attempt: _,
        total_attempts: _,
        attempt_scope: _,
    } = summary;
}

pub(super) fn redact_phase_telemetry_report(
    phases: &mut PhaseTelemetryReport,
    ctx: &mut RedactCtx<'_>,
) {
    let PhaseTelemetryReport {
        source: _,
        sampler_interval_seconds: _,
        phases: rows,
        conservation:
            PhaseConservationSummary {
                wall_seconds_total: _,
                main_track_duration_seconds: _,
                unattributed_duration_seconds: _,
                idle_gpu_seconds_total: _,
                main_track_idle_gpu_seconds: _,
                declared_idle_gpu_seconds_total: _,
                undeclared_idle_gpu_seconds_total: _,
                unattributed_idle_gpu_seconds: _,
                idle_gpu_residual_seconds: _,
                gpu_energy_wh_total: _,
                main_track_gpu_energy_wh: _,
                unattributed_gpu_energy_wh: _,
                withheld_sub_interval_gpu_energy_wh: _,
                partial_coverage_residual_gpu_energy_wh: _,
                conserved_within_tolerance: _,
            },
    } = phases;
    for row in rows.iter_mut() {
        redact_phase_telemetry_row(row, ctx);
    }
}

fn redact_phase_telemetry_row(row: &mut PhaseTelemetryRow, ctx: &mut RedactCtx<'_>) {
    let PhaseTelemetryRow {
        name,
        track,
        kind: _,
        iteration_count: _,
        expected_count: _,
        start_unix: _,
        end_unix: _,
        not_before_unix: _,
        boundary_uncertainty_seconds: _,
        boundary_energy_uncertainty_wh: _,
        active: _,
        overrun: _,
        too_short: _,
        expect_seconds: _,
        warn_after_seconds: _,
        min_seconds: _,
        expect_idle: _,
        duration_seconds: _,
        observed_seconds: _,
        uncovered_seconds: _,
        coverage_ratio: _,
        degraded_coverage: _,
        unobserved: _,
        sub_interval: _,
        cpu_util_pct: _,
        gpu_util_pct: _,
        peak_gpu_memory_mib: _,
        idle_gpu_seconds: _,
        declared_idle_gpu_seconds: _,
        undeclared_idle_gpu_seconds: _,
        gpu_energy_joules: _,
        gpu_energy_wh: _,
        gpu_power_mean_w: _,
    } = row;
    ctx.scrub(name);
    ctx.scrub(track);
}

pub(super) fn redact_host_facts(facts: &mut HostFacts, ctx: &mut RedactCtx<'_>) {
    let HostFacts {
        schema_version: _,
        captured_at_unix: _,
        nodelist,
        node_count: _,
        primary_node,
        kernel,
        arch,
        slurm_version,
        runtime_backend,
        runtime_version,
        gpus,
    } = facts;
    if let Some(raw_nodelist) = nodelist.as_deref() {
        *nodelist = Some(ctx.redactor.pseudonymize_nodelist(raw_nodelist));
    }
    if let Some(raw_primary) = primary_node.as_deref() {
        *primary_node = Some(ctx.redactor.pseudonymize_hostname(raw_primary));
    }
    ctx.scrub_opt(kernel);
    ctx.scrub_opt(arch);
    ctx.scrub_opt(slurm_version);
    ctx.scrub_opt(runtime_backend);
    ctx.scrub_opt(runtime_version);
    for gpu in gpus.iter_mut() {
        let HostGpuFact {
            vendor,
            name,
            driver_version,
            memory_total_mib: _,
            mig_mode,
            mig_profile,
        } = gpu;
        ctx.scrub_opt(vendor);
        ctx.scrub_opt(name);
        ctx.scrub_opt(driver_version);
        ctx.scrub_opt(mig_mode);
        ctx.scrub_opt(mig_profile);
    }
}

pub(super) fn redact_sampler_snapshot(sampler: &mut SamplerSnapshot, ctx: &mut RedactCtx<'_>) {
    let SamplerSnapshot {
        interval_seconds: _,
        collectors,
        gpu,
        slurm,
        cpu,
    } = sampler;
    for col in collectors.iter_mut() {
        let CollectorStatus {
            name: _,
            enabled: _,
            available: _,
            note,
            last_sampled_at: _,
            coverage,
        } = col;
        ctx.scrub_opt(note);
        if let Some(cov) = coverage.as_mut() {
            redact_collector_coverage(cov, ctx);
        }
    }
    if let Some(GpuSnapshot {
        sampled_at: _,
        nodes,
        gpus,
        processes,
    }) = gpu.as_mut()
    {
        for GpuNodeSummary {
            node,
            gpu_count: _,
            avg_utilization_gpu: _,
            memory_used_mib: _,
            memory_total_mib: _,
            power_draw_w: _,
            power_limit_w: _,
        } in nodes.iter_mut()
        {
            if let Some(raw_node) = node.as_deref() {
                *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
            }
        }
        for dev in gpus.iter_mut() {
            redact_gpu_device_sample(dev, ctx);
        }
        // Match the publish bundle allowlist (which excludes
        // `gpu_processes.jsonl`) so host OS PIDs and process command names
        // never leak into live-rendered reports.
        processes.clear();
    }
    if let Some(SlurmSamplerSnapshot {
        sampled_at: _,
        steps,
    }) = slurm.as_mut()
    {
        for step in steps.iter_mut() {
            redact_step_stats(step, ctx);
        }
    }
    if let Some(CpuSnapshot {
        sampled_at: _,
        nodes,
        summary:
            CpuSummary {
                node_count: _,
                mean_util_pct: _,
                max_util_pct: _,
                total_core_count: _,
            },
    }) = cpu.as_mut()
    {
        for CpuNodeSample {
            node,
            cpu_util_pct: _,
            core_count: _,
            loadavg_1m: _,
        } in nodes.iter_mut()
        {
            if let Some(raw_node) = node.as_deref() {
                *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
            }
        }
    }
}

fn redact_gpu_device_sample(dev: &mut GpuDeviceSample, ctx: &mut RedactCtx<'_>) {
    let GpuDeviceSample {
        node,
        rank: _,
        local_rank: _,
        service,
        collector: _,
        vendor: _,
        device_kind: _,
        parent_uuid,
        mig_gi_id: _,
        mig_ci_id: _,
        mig_profile: _,
        index: _,
        uuid,
        name,
        utilization_gpu: _,
        utilization_memory: _,
        memory_used_mib: _,
        memory_total_mib: _,
        temperature_c: _,
        power_draw_w: _,
        power_limit_w: _,
    } = dev;
    if let Some(raw_node) = node.as_deref() {
        *node = Some(ctx.redactor.pseudonymize_hostname(raw_node));
    }
    if let Some(raw_parent) = parent_uuid.as_deref() {
        *parent_uuid = Some(ctx.redactor.pseudonymize_gpu_uuid(raw_parent));
    }
    if let Some(raw_uuid) = uuid.as_deref() {
        *uuid = Some(ctx.redactor.pseudonymize_gpu_uuid(raw_uuid));
    }
    ctx.scrub_opt(name);
    ctx.scrub_opt(service);
}

pub(super) fn redact_step_stats(step: &mut StepStats, ctx: &mut RedactCtx<'_>) {
    let StepStats {
        step_id: _,
        ntasks: _,
        ave_cpu: _,
        ave_rss: _,
        max_rss: _,
        alloc_tres,
        tres_usage_in_ave,
        alloc_tres_map,
        usage_tres_in_ave_map,
        gpu_count: _,
        gpu_util: _,
        gpu_mem: _,
    } = step;
    ctx.scrub(alloc_tres);
    ctx.scrub(tres_usage_in_ave);
    for val in alloc_tres_map.values_mut() {
        ctx.scrub(val);
    }
    for val in usage_tres_in_ave_map.values_mut() {
        ctx.scrub(val);
    }
}

pub(super) fn redact_accounting_snapshot(
    accounting: &mut AccountingSnapshot,
    ctx: &mut RedactCtx<'_>,
) {
    let AccountingSnapshot {
        available: _,
        reason,
        source: _,
        summary,
        rows,
    } = accounting;
    ctx.scrub_opt(reason);
    if let Some(AccountingSummary {
        allocated_cpu_hours: _,
        total_cpu_hours: _,
        allocated_gpu_hours: _,
        allocated_memory_byte_seconds: _,
        max_rss_bytes: _,
        memory_basis: _,
    }) = summary.as_mut()
    {
        // Numeric accounting totals; non-sensitive.
    }
    for row in rows.iter_mut() {
        redact_accounting_row(row, ctx);
    }
}

fn redact_accounting_row(row: &mut AccountingRow, ctx: &mut RedactCtx<'_>) {
    let AccountingRow {
        job_id_raw: _,
        job_name,
        state,
        exit_code: _,
        elapsed_raw_seconds: _,
        alloc_cpus: _,
        cpu_time_raw_seconds: _,
        total_cpu_seconds: _,
        alloc_tres,
        req_tres,
        alloc_tres_map,
        req_tres_map,
        max_rss_bytes: _,
        tres_usage_in_tot,
        tres_usage_in_tot_map,
        nnodes: _,
        account,
        qos,
        partition,
        start: _,
        end: _,
    } = row;
    ctx.scrub(job_name);
    ctx.scrub(state);
    ctx.scrub(alloc_tres);
    ctx.scrub(req_tres);
    ctx.scrub(tres_usage_in_tot);
    for val in alloc_tres_map.values_mut() {
        ctx.scrub(val);
    }
    for val in req_tres_map.values_mut() {
        ctx.scrub(val);
    }
    for val in tres_usage_in_tot_map.values_mut() {
        ctx.scrub(val);
    }
    if let Some(raw_acct) = account.as_deref() {
        *account = Some(
            ctx.redactor
                .pseudonymize_identifier(RedactKind::Account, raw_acct),
        );
    }
    if let Some(raw_qos) = qos.as_deref() {
        *qos = Some(
            ctx.redactor
                .pseudonymize_identifier(RedactKind::Qos, raw_qos),
        );
    }
    if let Some(raw_part) = partition.as_deref() {
        *partition = Some(
            ctx.redactor
                .pseudonymize_identifier(RedactKind::Partition, raw_part),
        );
    }
}
