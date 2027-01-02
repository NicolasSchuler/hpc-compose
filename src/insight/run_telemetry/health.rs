//! Run-level health verdicts, sampling-adequacy evaluation, CPU utilization
//! breakdowns, and CPU-only job detection shared across presentation surfaces.

use serde::Serialize;

use crate::job::{
    AllocationEvidence, GpuDeviceSampleRow, HostFacts, JobState, SubmissionRecord,
    is_undersampled_for_energy,
};
use crate::time_util::format_duration_human;

use super::{AlignedTick, SamplingSummary, round2, round4};

/// Unified semantic health tone for a run across HTML, receipt, badge, SVG, and
/// `watch` TUI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunHealthTone {
    /// Run is still queued or executing (`◐`).
    Progressing,
    /// Run completed with adequate evidence and no major GPU waste findings (`✓`).
    Healthy,
    /// Run completed with a major warning: unused/mostly-idle GPU, unmeasured
    /// run, telemetry uptime below 95%, or partial node scope (`▲`).
    Warning,
    /// Run ended in a failed or interrupted terminal state (`✗`).
    Failed,
}

/// Inputs to the single shared [`derive_run_health`] reducer.
#[derive(Debug, Clone, Default)]
pub(crate) struct RunHealthInput<'a> {
    /// Scheduler state string (e.g. `"COMPLETED"`, `"FAILED"`, `"RUNNING"`).
    pub(crate) scheduler_state: &'a str,
    /// Whether the job reached a terminal state.
    pub(crate) terminal: bool,
    /// Whether the scheduler or supervisor marked the run failed.
    pub(crate) failed: bool,
    /// Optional concise failure detail (e.g. `"client exit 1"`).
    pub(crate) failure_detail: Option<String>,
    /// Whether metrics sampling was configured/enabled for this run.
    pub(crate) metrics_enabled: bool,
    /// Whether the job is CPU-only (no GPUs requested and none on host).
    #[allow(dead_code)]
    pub(crate) cpu_only_job: bool,
    /// Floored telemetry uptime percentage (`0.0..=100.0`), or `None` when unmeasured.
    pub(crate) telemetry_uptime_pct: Option<f64>,
    /// Allocation evidence class from `RunTelemetrySummary` / `totals_evidence`.
    pub(crate) allocation_evidence: Option<AllocationEvidence>,
    /// Unobserved seconds in the run (if known).
    pub(crate) unobserved_seconds: Option<f64>,
    /// Optional major wasted-GPU / unused-GPU diagnostic summary (e.g. `"GPU never used"`,
    /// `"GPU mostly idle"`), populated from pattern findings by
    /// [`super::LoadedRunTelemetry::run_health`].
    pub(crate) major_gpu_waste_reason: Option<String>,
    /// Explicit flag for major wasted-GPU findings when no custom label is passed.
    pub(crate) has_major_waste_finding: bool,
}

/// Unified health verdict shared by HTML, receipt, badge, SVG, and TUI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct RunHealth {
    /// Semantic tone (`Progressing`, `Healthy`, `Warning`, `Failed`).
    pub(crate) tone: RunHealthTone,
    /// Canonical UTF-8 verdict glyph: `"✓"`, `"▲"`, `"✗"`, or `"◐"`.
    pub(crate) glyph: &'static str,
    /// ASCII fallback glyph: `"+"`, `"!"`, `"x"`, or `"o"`.
    pub(crate) ascii_glyph: &'static str,
    /// Concise verdict label (e.g. `"COMPLETED"`, `"FAILED · client exit 1"`,
    /// `"COMPLETED · not measured"`, `"COMPLETED · partly measured (71%)"`,
    /// `"COMPLETED · GPU never used"`).
    pub(crate) short_reason: String,
    /// Whether a prominent amber warning banner should be rendered (true ONLY
    /// for `Warning` states; `Complete` runs with a small unobserved tail never
    /// get an amber banner).
    pub(crate) show_warning_banner: bool,
    /// Plain-language evidence summary matching `allocation_evidence`.
    pub(crate) evidence_label: String,
}

/// Derives the single shared [`RunHealth`] verdict from terminal state,
/// telemetry coverage/evidence, and major GPU waste diagnostics.
#[must_use]
pub(crate) fn derive_run_health(input: &RunHealthInput<'_>) -> RunHealth {
    let parsed_state = JobState::parse(input.scheduler_state);
    let state_token = input
        .scheduler_state
        .split_whitespace()
        .next()
        .unwrap_or_default()
        .trim_end_matches('+')
        .to_ascii_uppercase();
    let is_terminal = input.terminal || parsed_state.is_terminal();
    let is_failed = input.failed || (parsed_state.is_terminal() && !parsed_state.is_success());

    let format_pct = |pct: f64| -> String {
        if (pct - pct.round()).abs() < 0.05 {
            format!("{pct:.0}%")
        } else {
            format!("{pct:.1}%")
        }
    };

    let evidence_label = match (
        input.allocation_evidence,
        input.telemetry_uptime_pct,
        input.unobserved_seconds,
    ) {
        (Some(AllocationEvidence::PartialNodeScope), Some(pct), _) => {
            format!("partial node coverage ({} measured)", format_pct(pct))
        }
        (Some(AllocationEvidence::PartialNodeScope), None, _) => {
            "partial node coverage".to_string()
        }
        (Some(AllocationEvidence::LowerBound), Some(pct), _) if pct <= 0.0 => {
            "no telemetry recorded for this run".to_string()
        }
        (Some(AllocationEvidence::LowerBound), Some(pct), _) => {
            format!(
                "measured {} of the run · totals are lower bounds",
                format_pct(pct)
            )
        }
        (Some(AllocationEvidence::LowerBound), None, _) => "totals are lower bounds".to_string(),
        (Some(AllocationEvidence::Complete), Some(pct), Some(unobs)) if unobs >= 1.0 => {
            format!(
                "measured {} of the run (last {} not measured)",
                format_pct(pct),
                format_duration_human(unobs.round() as u64)
            )
        }
        (Some(AllocationEvidence::Complete), _, _) => "complete (no gaps)".to_string(),
        (None, Some(pct), _) if pct <= 0.0 => "no telemetry recorded for this run".to_string(),
        (None, Some(pct), _) => format!("measured {} of the run", format_pct(pct)),
        (None, None, _) if input.metrics_enabled => {
            "no telemetry recorded for this run".to_string()
        }
        (None, None, _) => "metrics were off for this run".to_string(),
    };

    if is_failed {
        let label = if state_token.is_empty() {
            "FAILED".to_string()
        } else {
            state_token
        };
        let short_reason = match input
            .failure_detail
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(detail) => format!("{label} · {detail}"),
            None => label,
        };
        return RunHealth {
            tone: RunHealthTone::Failed,
            glyph: "✗",
            ascii_glyph: "x",
            short_reason,
            show_warning_banner: false,
            evidence_label,
        };
    }

    if !is_terminal {
        let label = if state_token.is_empty() {
            "RUNNING".to_string()
        } else {
            state_token
        };
        return RunHealth {
            tone: RunHealthTone::Progressing,
            glyph: "◐",
            ascii_glyph: "o",
            short_reason: label,
            show_warning_banner: false,
            evidence_label,
        };
    }

    if input.has_major_waste_finding || input.major_gpu_waste_reason.is_some() {
        let waste_label = input
            .major_gpu_waste_reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GPU unused");
        return RunHealth {
            tone: RunHealthTone::Warning,
            glyph: "▲",
            ascii_glyph: "!",
            short_reason: format!("COMPLETED · {waste_label}"),
            show_warning_banner: true,
            evidence_label,
        };
    }

    let unmeasured = input.telemetry_uptime_pct.is_some_and(|pct| pct <= 0.0)
        || (input.metrics_enabled && input.telemetry_uptime_pct.is_none());
    if unmeasured {
        return RunHealth {
            tone: RunHealthTone::Warning,
            glyph: "▲",
            ascii_glyph: "!",
            short_reason: "COMPLETED · not measured".to_string(),
            show_warning_banner: true,
            evidence_label,
        };
    }

    let partial_scope = input.allocation_evidence == Some(AllocationEvidence::PartialNodeScope);
    let low_uptime = input.telemetry_uptime_pct.is_some_and(|pct| pct < 95.0);
    if partial_scope || low_uptime {
        let short_reason = match input.telemetry_uptime_pct {
            Some(pct) => format!("COMPLETED · partly measured ({})", format_pct(pct)),
            None => "COMPLETED · partly measured".to_string(),
        };
        return RunHealth {
            tone: RunHealthTone::Warning,
            glyph: "▲",
            ascii_glyph: "!",
            short_reason,
            show_warning_banner: true,
            evidence_label,
        };
    }

    RunHealth {
        tone: RunHealthTone::Healthy,
        glyph: "✓",
        ascii_glyph: "+",
        short_reason: "COMPLETED".to_string(),
        show_warning_banner: false,
        evidence_label,
    }
}

/// Qualitative sampling-adequacy tier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SamplingAdequacyTier {
    /// Sampling cadence is dense relative to run duration and load swings.
    Good,
    /// Sampling is too coarse for a short or bursty run; short bursts can be
    /// missed and integrated energy/idle totals may drift substantially.
    Coarse,
    /// No telemetry samples were recorded.
    Insufficient,
}

/// Assessment of whether the sampling interval resolved the run's dynamics.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub(crate) struct SamplingAdequacy {
    pub(crate) tier: SamplingAdequacyTier,
    pub(crate) sample_count: usize,
    pub(crate) interval_seconds: u64,
    pub(crate) wall_seconds: Option<u64>,
    pub(crate) interval_to_wall_ratio: Option<f64>,
    pub(crate) too_few_samples: bool,
    pub(crate) rapid_burst_aliasing: bool,
    pub(crate) rapid_swing_reversals: usize,
    pub(crate) reversal_rate: f64,
    pub(crate) warning: Option<String>,
    /// Honest totals label: `"complete (no gaps)"` (never `"exact"`),
    /// `"lower bounds"`, or `"partial node coverage"`.
    pub(crate) totals_quality_label: &'static str,
}

/// Evaluates whether the sampler cadence was fine enough to resolve a run's
/// bursts and duration, and returns honest non-"exact" totals wording.
#[must_use]
pub(crate) fn assess_sampling_adequacy(
    ticks: &[AlignedTick],
    sampling: &SamplingSummary,
    wall_seconds: Option<u64>,
    allocation_evidence: Option<AllocationEvidence>,
) -> SamplingAdequacy {
    let totals_quality_label = match allocation_evidence {
        Some(AllocationEvidence::PartialNodeScope) => "partial node coverage",
        Some(AllocationEvidence::LowerBound) => "lower bounds",
        Some(AllocationEvidence::Complete) | None => "complete (no gaps)",
    };

    let sample_count = sampling.sample_count;
    let interval_seconds = sampling.nominal_dt_s.max(1);
    let interval_to_wall_ratio = wall_seconds
        .filter(|&w| w > 0)
        .map(|w| round4(interval_seconds as f64 / w as f64));

    if sample_count == 0 {
        return SamplingAdequacy {
            tier: SamplingAdequacyTier::Insufficient,
            sample_count: 0,
            interval_seconds,
            wall_seconds,
            interval_to_wall_ratio,
            too_few_samples: true,
            rapid_burst_aliasing: false,
            rapid_swing_reversals: 0,
            reversal_rate: 0.0,
            warning: Some("No telemetry samples were recorded for this run.".to_string()),
            totals_quality_label,
        };
    }

    // Count sharp direction reversals (>= 20 pp up-then-down or down-then-up)
    // across consecutive primary utilization readings.
    let gpu_series: Vec<f64> = ticks.iter().filter_map(|t| t.gpu_util_mean_pct).collect();
    let series: Vec<f64> = if !gpu_series.is_empty() {
        gpu_series
    } else {
        ticks.iter().filter_map(|t| t.cpu_util_mean_pct).collect()
    };
    let deltas: Vec<f64> = series.windows(2).map(|pair| pair[1] - pair[0]).collect();
    let mut rapid_swing_reversals = 0usize;
    let mut transition_pairs = 0usize;
    for pair in deltas.windows(2) {
        transition_pairs += 1;
        if pair[0].abs() >= 20.0 && pair[1].abs() >= 20.0 && pair[0] * pair[1] < 0.0 {
            rapid_swing_reversals += 1;
        }
    }
    let reversal_rate = if transition_pairs > 0 {
        round4(rapid_swing_reversals as f64 / transition_pairs as f64)
    } else {
        0.0
    };

    let too_few_samples = is_undersampled_for_energy(sample_count, interval_seconds, wall_seconds);
    let rapid_burst_aliasing =
        rapid_swing_reversals >= 6 && reversal_rate >= 0.35 && interval_seconds > 1;

    let (tier, warning) = if too_few_samples {
        let suggested_interval = if interval_seconds > 5 { "5s" } else { "1s" };
        let wall_phrase = wall_seconds
            .filter(|&w| w > 0)
            .map(|w| format!(" for a {} job", format_duration_human(w)))
            .unwrap_or_default();
        (
            SamplingAdequacyTier::Coarse,
            Some(format!(
                "Only {sample_count} sample{} (every {interval_seconds}s){wall_phrase}: short bursts can be missed and energy or idle totals may be off by tens of percent. Use metrics.interval: {suggested_interval} for short jobs.",
                if sample_count == 1 { "" } else { "s" }
            )),
        )
    } else if rapid_burst_aliasing {
        (
            SamplingAdequacyTier::Coarse,
            Some(format!(
                "Utilization swung sharply ({rapid_swing_reversals} reversals across {sample_count} samples every {interval_seconds}s): short bursts may alias against the sampling interval. Use metrics.interval: 1s for bursty runs."
            )),
        )
    } else {
        (SamplingAdequacyTier::Good, None)
    };

    SamplingAdequacy {
        tier,
        sample_count,
        interval_seconds,
        wall_seconds,
        interval_to_wall_ratio,
        too_few_samples,
        rapid_burst_aliasing,
        rapid_swing_reversals,
        reversal_rate,
        warning,
        totals_quality_label,
    }
}

/// Distinguishes node-wide `/proc/stat` CPU utilization from job-level Slurm
/// step CPU utilization.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub(crate) struct CpuUtilizationBreakdown {
    /// Mean node-wide `/proc/stat` CPU utilization across all host cores (%).
    pub(crate) node_cpu_util_pct: Option<f64>,
    /// Total observed host core count across nodes (from `cpu.jsonl`).
    pub(crate) node_core_count: Option<u64>,
    /// Explicit label for the node-wide CPU figure (`"node CPU (all N cores)"`
    /// when `node_core_count` is known, else `"node CPU"`).
    pub(crate) node_cpu_label: String,
    /// Job-level CPU utilization (% of requested cores), from Slurm step `ave_cpu`.
    pub(crate) job_cpu_util_pct: Option<f64>,
    /// Average busy cores consumed by the job's Slurm steps (`total_cpu_s / elapsed_s`).
    pub(crate) job_busy_cores: Option<f64>,
    /// Requested CPU cores for the job (from `AllocTRES` or config snapshot).
    pub(crate) requested_cpus: Option<u64>,
    /// Total step CPU seconds accumulated across steps.
    pub(crate) total_step_cpu_seconds: Option<f64>,
}

/// Formats the honest label for node-wide `/proc/stat` CPU.
#[must_use]
pub(crate) fn node_cpu_label(core_count: Option<u64>) -> String {
    match core_count {
        Some(1) => "node CPU (all 1 core)".to_string(),
        Some(n) if n > 1 => format!("node CPU (all {n} cores)"),
        _ => "node CPU".to_string(),
    }
}

/// Derives both node-wide and job-level CPU utilization figures.
#[must_use]
pub(crate) fn derive_cpu_breakdown(
    node_cpu_util_pct: Option<f64>,
    node_core_count: Option<u64>,
    total_step_cpu_seconds: Option<f64>,
    elapsed_seconds: Option<u64>,
    requested_cpus: Option<u64>,
) -> CpuUtilizationBreakdown {
    let job_busy_cores = match (total_step_cpu_seconds, elapsed_seconds) {
        (Some(cpu_s), Some(elapsed)) if elapsed > 0 => Some(round2(cpu_s / elapsed as f64)),
        _ => None,
    };
    let job_cpu_util_pct = match (total_step_cpu_seconds, elapsed_seconds, requested_cpus) {
        (Some(cpu_s), Some(elapsed), Some(req)) if elapsed > 0 && req > 0 => {
            Some(round2((cpu_s / elapsed as f64 / req as f64) * 100.0))
        }
        _ => None,
    };
    CpuUtilizationBreakdown {
        node_cpu_util_pct,
        node_core_count,
        node_cpu_label: node_cpu_label(node_core_count),
        job_cpu_util_pct,
        job_busy_cores,
        requested_cpus,
        total_step_cpu_seconds: total_step_cpu_seconds.map(round2),
    }
}

/// Returns `true` when the job did not request GPUs (per its config snapshot),
/// host facts list no GPUs, and no GPU telemetry rows were recorded.
#[must_use]
pub(crate) fn is_cpu_only_job(
    record: &SubmissionRecord,
    host_facts: Option<&HostFacts>,
    gpu_rows: &[GpuDeviceSampleRow],
) -> bool {
    if !gpu_rows.is_empty() {
        return false;
    }
    let requested_gpu = record
        .config_snapshot_yaml
        .as_deref()
        .and_then(crate::spec::EffectiveComposeConfig::snapshot_requests_gpu);
    let host_has_gpus = host_facts.is_some_and(|facts| !facts.gpus.is_empty());
    requested_gpu == Some(false) && !host_has_gpus
}
