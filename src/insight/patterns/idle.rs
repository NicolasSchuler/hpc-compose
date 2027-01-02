//! GPU idle-time pattern detectors: completely unused GPUs, mostly-idle GPUs,
//! startup idle spans, and end-of-run idle spans.

use crate::job::measurements::credited_stretch_f64;
use crate::memory::format_memory_mib;

use super::summary::{ShortSummaryFacts, human_duration, short_summary};
use super::{Context, DevicePoint, PatternFinding, PatternSeverity, PatternTick, mean, percentile};

/// Startup idle must last at least this long to be reported.
const STARTUP_IDLE_MIN_SECONDS: f64 = 10.0;
/// ...and cover at least this share of the run span (unless absolute GPU-seconds
/// lost exceeds [`STARTUP_IDLE_LONG_RUN_MIN_GPU_SECONDS`]).
const STARTUP_IDLE_MIN_SPAN_FRACTION: f64 = 0.10;
/// Startup idle must waste at least this many GPU-seconds to reach `Warn`
/// severity (preventing a 10 s startup on a 100 s run from ranking as the top
/// issue above larger end-of-run idle spans or telemetry gaps).
const STARTUP_IDLE_WARN_MIN_GPU_SECONDS: f64 = 60.0;
/// On long runs, startup idle above this many GPU-seconds is still reported
/// even when its share of the total run span is below 10%.
const STARTUP_IDLE_LONG_RUN_MIN_GPU_SECONDS: f64 = 600.0;
/// Startup idle above this share of the run span (and above the GPU-seconds
/// warning floor) is critical.
const STARTUP_IDLE_CRITICAL_SPAN_FRACTION: f64 = 0.50;
/// Minimum undeclared idle duration at the end of a run to report
/// `gpu_idle_at_end`.
const END_IDLE_MIN_SECONDS: f64 = 20.0;
/// Minimum share of the run span for `gpu_idle_at_end` (unless absolute
/// GPU-seconds lost reaches [`END_IDLE_LONG_RUN_MIN_GPU_SECONDS`]).
const END_IDLE_MIN_SPAN_FRACTION: f64 = 0.10;
/// Minimum GPU-seconds lost for `gpu_idle_at_end` to trigger on a long run
/// regardless of span fraction.
const END_IDLE_LONG_RUN_MIN_GPU_SECONDS: f64 = 300.0;
/// Minimum GPU-seconds lost for `gpu_idle_at_end` to reach `Warn` severity.
const END_IDLE_WARN_MIN_GPU_SECONDS: f64 = 30.0;
/// Minimum share of observed GPU time that must be undeclared-idle for
/// `gpu_mostly_idle`.
const MOSTLY_IDLE_MIN_OBSERVED_FRACTION: f64 = 0.50;
/// Minimum absolute undeclared idle duration (seconds) that satisfies the
/// duration clause of `gpu_mostly_idle` (5 minutes).
const MOSTLY_IDLE_MIN_DURATION_SECONDS: f64 = 300.0;
/// Minimum GPU-seconds lost before `gpu_mostly_idle` triggers.
const MOSTLY_IDLE_MIN_GPU_SECONDS: f64 = 60.0;
/// Minimum resident VRAM (MiB) treated as meaningful memory held while idle.
const SIGNIFICANT_IDLE_VRAM_MIB: f64 = 100.0;
/// Minimum resident VRAM (MiB) called out explicitly on end-of-run idle.
const SIGNIFICANT_END_IDLE_VRAM_MIB: f64 = 256.0;

/// Detects a GPU run where every observed GPU sample (both fleet mean and
/// per-device readings) remained at or below the idle threshold.
/// Ranked Critical and above telemetry findings. Multi-GPU runs where one
/// device is active while siblings stay idle fall through to
/// [`super::imbalance::detect_gpu_imbalance`] (`gpu_unused_devices`).
pub(super) fn detect_gpu_never_used(
    context: &Context<'_>,
    devices: &[DevicePoint],
) -> Option<(PatternFinding, f64)> {
    let totals = context.observed_gpu_totals()?;
    let any_device_busy = devices.iter().any(|point| {
        point.rel_s.is_finite()
            && point.util_pct.is_finite()
            && point.util_pct > context.idle_threshold_pct
    });
    if totals.any_busy
        || any_device_busy
        || totals.observed_ticks < 2
        || totals.undeclared_idle_s < context.interval
    {
        return None;
    }
    let dur = human_duration(totals.undeclared_idle_s);
    let summary = match totals.peak_vram_mib {
        Some(vram) if vram >= SIGNIFICANT_IDLE_VRAM_MIB => format!(
            "The GPU did no work: {:.0}% busy for the whole {dur}, while holding {} of memory. \
             Check that your code uses the GPU (e.g. `torch.cuda.is_available()`), or drop `gpus:`.",
            totals.mean_util_pct,
            format_memory_mib(vram)
        ),
        Some(vram) => format!(
            "The GPU did no work: {:.0}% busy for the whole {dur} (peak memory {}). \
             Check that your code uses the GPU (e.g. `torch.cuda.is_available()`), or drop `gpus:`.",
            totals.mean_util_pct,
            format_memory_mib(vram)
        ),
        None => format!(
            "The GPU did no work: {:.0}% busy for the whole {dur}. \
             Check that your code uses the GPU (e.g. `torch.cuda.is_available()`), or drop `gpus:`.",
            totals.mean_util_pct
        ),
    };
    let mut evidence = vec![
        ("idle".to_string(), dur),
        (
            "mean util".to_string(),
            format!("{:.0}%", totals.mean_util_pct),
        ),
        (
            "idle threshold".to_string(),
            format!("<= {:.0}%", context.idle_threshold_pct),
        ),
    ];
    if let Some(vram) = totals.peak_vram_mib {
        evidence.push(("peak memory".to_string(), format_memory_mib(vram)));
    }
    if totals.declared_idle_s > 0.0 {
        evidence.push((
            "declared idle".to_string(),
            format!("{} excluded", human_duration(totals.declared_idle_s)),
        ));
    }
    if let Some(power) = totals.idle_power_w {
        evidence.push((
            "idle power".to_string(),
            match totals.idle_power_limit_w {
                Some(limit) => format!("{power:.0} W of {limit:.0} W"),
                None => format!("{power:.0} W"),
            },
        ));
    }
    let gpu_seconds_lost = totals.undeclared_idle_s * context.device_count as f64;
    Some((
        PatternFinding {
            id: "gpu_never_used".to_string(),
            severity: PatternSeverity::Critical,
            title: "GPU never used".to_string(),
            short_summary: short_summary(ShortSummaryFacts::GpuNeverUsed {
                duration_seconds: totals.undeclared_idle_s,
            }),
            summary,
            window_rel_s: Some((totals.first_observed, totals.last_observed)),
            evidence,
        },
        gpu_seconds_lost,
    ))
}

/// Detects a GPU run that was undeclared-idle for at least half of observed GPU
/// time and either >= 5 minutes or >= 50% of the run, without duplicating a
/// startup-idle or end-of-run-idle finding that already explains the bulk of
/// the idle time.
pub(super) fn detect_gpu_mostly_idle(
    context: &Context<'_>,
    startup_gpu_s: f64,
    end_gpu_s: f64,
) -> Option<(PatternFinding, f64)> {
    let totals = context.observed_gpu_totals()?;
    if !totals.any_busy {
        return None;
    }
    let span = context.span();
    let observed_frac = totals.undeclared_idle_s / totals.observed_s;
    let span_frac = if span > 0.0 {
        totals.undeclared_idle_s / span
    } else {
        0.0
    };
    let gpu_seconds_lost = totals.undeclared_idle_s * context.device_count as f64;
    if observed_frac < MOSTLY_IDLE_MIN_OBSERVED_FRACTION
        || gpu_seconds_lost < MOSTLY_IDLE_MIN_GPU_SECONDS
        || (totals.undeclared_idle_s < MOSTLY_IDLE_MIN_DURATION_SECONDS
            && span_frac < MOSTLY_IDLE_MIN_OBSERVED_FRACTION)
    {
        return None;
    }
    // Suppress when a more specific startup-idle or end-of-run-idle finding
    // already accounts for at least 80% of the undeclared idle GPU-seconds.
    if startup_gpu_s >= 0.80 * gpu_seconds_lost || end_gpu_s >= 0.80 * gpu_seconds_lost {
        return None;
    }
    let severity =
        if observed_frac >= 0.75 || totals.undeclared_idle_s >= MOSTLY_IDLE_MIN_DURATION_SECONDS {
            PatternSeverity::Critical
        } else {
            PatternSeverity::Warn
        };
    let dur = human_duration(totals.undeclared_idle_s);
    let mut evidence = vec![
        ("undeclared idle".to_string(), dur.clone()),
        (
            "share of observed".to_string(),
            format!("{:.0}%", observed_frac * 100.0),
        ),
        (
            "idle threshold".to_string(),
            format!("<= {:.0}%", context.idle_threshold_pct),
        ),
    ];
    if totals.declared_idle_s > 0.0 {
        evidence.push((
            "declared idle".to_string(),
            format!("{} excluded", human_duration(totals.declared_idle_s)),
        ));
    }
    Some((
        PatternFinding {
            id: "gpu_mostly_idle".to_string(),
            severity,
            title: "GPU mostly idle".to_string(),
            short_summary: short_summary(ShortSummaryFacts::GpuMostlyIdle {
                idle_seconds: totals.undeclared_idle_s,
                idle_pct: observed_frac * 100.0,
            }),
            summary: format!(
                "The GPU was idle for {dur} ({:.0}% of observed GPU time, excluding planned idle). \
                 Check for CPU or I/O bottlenecks, data loading stalls, or wait periods holding \
                 the GPU allocation.",
                observed_frac * 100.0
            ),
            window_rel_s: Some((totals.first_observed, totals.last_observed)),
            evidence,
        },
        gpu_seconds_lost,
    ))
}

/// Detects a significant undeclared idle span after the last busy sample
/// through the end of the job, noting when GPU memory remained allocated.
pub(super) fn detect_gpu_idle_at_end(
    context: &Context<'_>,
    activation: Option<f64>,
) -> Option<(PatternFinding, f64)> {
    let _activation = activation?;
    let last_busy_idx = context
        .ticks
        .iter()
        .rposition(|tick| context.is_busy(tick))?;
    let last_busy_s = context.ticks[last_busy_idx].rel_s;
    let first_idle_idx = ((last_busy_idx + 1)..context.ticks.len()).find(|&idx| {
        Context::observed_util(&context.ticks[idx])
            .is_some_and(|util| util <= context.idle_threshold_pct)
    })?;
    let first_idle_s = context.ticks[first_idle_idx].rel_s;
    let last_observed_s = context
        .ticks
        .iter()
        .rev()
        .find(|tick| Context::observed_util(tick).is_some())?
        .rel_s;
    let span = context.span();
    if span <= 0.0 || last_observed_s <= first_idle_s || first_idle_s <= last_busy_s {
        return None;
    }

    let mut idle = 0.0;
    let mut declared = 0.0;
    for pair in context.ticks[first_idle_idx..].windows(2) {
        let left = &pair[0];
        let right = &pair[1];
        let Some(util) = Context::observed_util(left) else {
            continue;
        };
        if util > context.idle_threshold_pct {
            continue;
        }
        let credited = credited_stretch_f64(right.rel_s - left.rel_s, context.interval);
        if credited <= 0.0 {
            continue;
        }
        idle += credited;
        declared += context.declared_overlap(left.rel_s, left.rel_s + credited);
    }
    if idle <= 0.0 {
        return None;
    }
    let undeclared = (idle - declared).max(0.0);
    let fraction = undeclared / span;
    let gpu_seconds_lost = undeclared * context.device_count as f64;
    if undeclared < END_IDLE_MIN_SECONDS
        || (fraction < END_IDLE_MIN_SPAN_FRACTION
            && gpu_seconds_lost < END_IDLE_LONG_RUN_MIN_GPU_SECONDS)
    {
        return None;
    }
    let severity = if fraction >= STARTUP_IDLE_CRITICAL_SPAN_FRACTION
        && gpu_seconds_lost >= STARTUP_IDLE_WARN_MIN_GPU_SECONDS
    {
        PatternSeverity::Critical
    } else if gpu_seconds_lost >= END_IDLE_WARN_MIN_GPU_SECONDS {
        PatternSeverity::Warn
    } else {
        PatternSeverity::Info
    };

    let trailing_vrams: Vec<f64> = context.ticks[first_idle_idx..]
        .iter()
        .filter(|tick| !tick.is_gap && !tick.partial_coverage)
        .filter_map(|tick| tick.vram_used_mib.filter(|v| v.is_finite() && *v >= 0.0))
        .collect();
    let held_vram_mib =
        percentile(&trailing_vrams, 50.0).filter(|&mib| mib >= SIGNIFICANT_END_IDLE_VRAM_MIB);

    let dur = human_duration(undeclared);
    let summary = match held_vram_mib {
        Some(vram) => format!(
            "The GPU sat idle for the last {dur} of the job ({:.0}% of the run) while still \
             holding {} of memory. Check for post-processing, checkpoint writing, or a process \
             that hung after GPU work finished.",
            fraction * 100.0,
            format_memory_mib(vram)
        ),
        None => format!(
            "The GPU sat idle for the last {dur} of the job ({:.0}% of the run) after GPU work \
             finished. Check for slow teardown, post-processing, or artifact staging holding the \
             allocation.",
            fraction * 100.0
        ),
    };
    let mut evidence = vec![
        ("idle at end".to_string(), dur),
        (
            "share of run".to_string(),
            format!("{:.0}%", fraction * 100.0),
        ),
        (
            "idle threshold".to_string(),
            format!("<= {:.0}%", context.idle_threshold_pct),
        ),
    ];
    if let Some(vram) = held_vram_mib {
        evidence.push(("memory held".to_string(), format_memory_mib(vram)));
    }
    if declared > 0.0 {
        evidence.push((
            "declared idle".to_string(),
            format!("{} excluded", human_duration(declared)),
        ));
    }
    Some((
        PatternFinding {
            id: "gpu_idle_at_end".to_string(),
            severity,
            title: "GPU idle at end".to_string(),
            short_summary: short_summary(ShortSummaryFacts::GpuIdleAtEnd {
                idle_seconds: undeclared,
            }),
            summary,
            window_rel_s: Some((first_idle_s, last_observed_s)),
            evidence,
        },
        gpu_seconds_lost,
    ))
}

pub(super) fn detect_startup_idle(
    context: &Context<'_>,
    activation: Option<f64>,
) -> Option<(PatternFinding, f64)> {
    let activation = activation?;
    let first_observed = context
        .ticks
        .iter()
        .find(|tick| Context::observed_util(tick).is_some())?
        .rel_s;
    let span = context.span();
    if span <= 0.0 || activation <= first_observed {
        return None;
    }
    // Credit only observed pre-activation intervals under the sampler-stall
    // rule (`dt > 2 * interval` credits at most one interval), so an
    // unobserved gap before activation never reads as startup idle.
    let mut idle = 0.0;
    let mut declared = 0.0;
    for pair in context.ticks.windows(2) {
        let left = &pair[0];
        let right = &pair[1];
        if left.rel_s < first_observed || left.rel_s >= activation {
            continue;
        }
        if Context::observed_util(left).is_none() {
            continue;
        }
        let seg_end = right.rel_s.min(activation);
        let credited = credited_stretch_f64(seg_end - left.rel_s, context.interval);
        if credited <= 0.0 {
            continue;
        }
        let credited_end = left.rel_s + credited;
        idle += credited;
        declared += context.declared_overlap(left.rel_s, credited_end);
    }
    if idle <= 0.0 {
        return None;
    }
    let undeclared = (idle - declared).max(0.0);
    let fraction = undeclared / span;
    let gpu_seconds_lost = undeclared * context.device_count as f64;
    if undeclared < STARTUP_IDLE_MIN_SECONDS
        || (fraction < STARTUP_IDLE_MIN_SPAN_FRACTION
            && gpu_seconds_lost < STARTUP_IDLE_LONG_RUN_MIN_GPU_SECONDS)
    {
        return None;
    }
    let severity = if gpu_seconds_lost < STARTUP_IDLE_WARN_MIN_GPU_SECONDS {
        PatternSeverity::Info
    } else if fraction >= STARTUP_IDLE_CRITICAL_SPAN_FRACTION {
        PatternSeverity::Critical
    } else {
        PatternSeverity::Warn
    };
    let mut evidence = vec![
        ("idle".to_string(), human_duration(undeclared)),
        (
            "share of run".to_string(),
            format!("{:.0}%", fraction * 100.0),
        ),
        (
            "idle threshold".to_string(),
            format!("<= {:.0}%", context.idle_threshold_pct),
        ),
    ];
    if declared > 0.0 {
        evidence.push((
            "declared idle".to_string(),
            format!("{} excluded", human_duration(declared)),
        ));
    }
    let idle_ticks: Vec<&PatternTick> = context
        .ticks
        .iter()
        .filter(|tick| tick.rel_s >= first_observed && tick.rel_s < activation && !tick.is_gap)
        .collect();
    if let Some(power) = mean(idle_ticks.iter().filter_map(|tick| tick.power_w)) {
        let limit = mean(idle_ticks.iter().filter_map(|tick| tick.power_limit_w));
        evidence.push((
            "idle power".to_string(),
            match limit {
                Some(limit) => format!("{power:.0} W of {limit:.0} W"),
                None => format!("{power:.0} W"),
            },
        ));
    }
    Some((
        PatternFinding {
            id: "startup_idle".to_string(),
            severity,
            title: "Slow GPU start".to_string(),
            short_summary: short_summary(ShortSummaryFacts::StartupIdle {
                idle_seconds: undeclared,
            }),
            summary: format!(
                "GPUs stayed idle for {} ({:.0}% of the run) before utilization rose \
                 above {:.0}%; model loading, data staging, or compilation held the allocation.",
                human_duration(undeclared),
                fraction * 100.0,
                context.idle_threshold_pct
            ),
            window_rel_s: Some((first_observed, activation)),
            evidence,
        },
        gpu_seconds_lost,
    ))
}
