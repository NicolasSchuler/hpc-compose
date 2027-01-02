//! Thermal-printer "Run Receipt" rendered in plain terminal text
//! (`stats --receipt`, and at the end of an attached `up` / `watch`) and as a
//! deterministic offline SVG card (`stats --receipt-svg <FILE>`).
//!
//! The body answers three questions in a fixed order: what ran, what it
//! cost, and how much of the run was measured. The [`ReceiptLayout::Full`]
//! layout then appends utilization details and application metrics.
//!
//! All measurements come from [`SingleRunReportModel`] and respect
//! [`TotalsEvidence`]: integrated energy and idle GPU time carry a `≥` lower-bound
//! prefix whenever telemetry has gaps, the gap is named in words under the
//! telemetry uptime, and carbon estimates (`--co2-g-per-kwh`) are strictly
//! opt-in with the caller's grid intensity printed alongside.
//!
//! [`TotalsEvidence`]: super::series::TotalsEvidence

use std::fmt::Write as _;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use crate::design_tokens::{ThemePalette, design_tokens};
use crate::insight::files::strip_ansi_sequences;
use crate::insight::patterns::PatternSeverity;
use crate::insight::run_telemetry::{RunHealthTone, SamplingAdequacyTier, format_mib_as_gib};
use crate::job::{AllocationEvidence, JobState, PhaseSourceKind, format_uptime_pct_floor};

use super::series::{
    ARCHIVE_ROOT_PLACEHOLDER, ReportServiceLane, ServiceLaneStatus, SingleRunReportModel,
    WINDOW_LABEL_SEPARATOR, format_duration_short, format_energy_wh, run_health_for_model,
    sampling_adequacy_for_model,
};
#[cfg(test)]
use super::xml::escape_xml_inline;
use super::xml::{XmlWriter, is_bidi_control};
use crate::time_util::format_gpu_time;

const TEXT_INNER_WIDTH: usize = 50;

/// Group heading above the services of the run.
const GROUP_WHAT_RAN: &str = "WHAT RAN";
/// Group heading above wall time, energy and idle time.
const GROUP_WHAT_IT_COST: &str = "WHAT IT COST";
/// Group heading above the telemetry uptime and its gap sentence.
const GROUP_HOW_MUCH_WAS_MEASURED: &str = "HOW MUCH WAS MEASURED";
/// Group heading above requested vs used time, host memory, and GPU memory (full layout only).
const GROUP_REQUESTED_VS_USED: &str = "REQUESTED vs USED";
/// Group heading above utilization, memory and power (full layout only).
const GROUP_DETAILS: &str = "DETAILS";

/// How much of the run a receipt shows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ReceiptLayout {
    /// Every group: what ran, what it cost, how much was measured, the
    /// utilization details, application metrics and the findings headline.
    #[default]
    Full,
    /// The three headline groups only, set in larger type on the SVG card so
    /// it stays legible when shown small. The findings headline appears only
    /// when a finding is a warning or worse.
    Summary,
}

/// What an SVG receipt draws behind its paper card.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ReceiptBackdrop {
    /// A tinted rounded panel, so the off-white paper stands out on a white
    /// page.
    #[default]
    Tinted,
    /// Nothing: the paper card sits directly on whatever is behind the image.
    Transparent,
}

/// Options shared by the text and the SVG receipt renderer.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub(crate) struct ReceiptOptions {
    /// Opt-in grid carbon intensity (gCO2/kWh) for an estimated-CO2 row.
    pub(crate) co2_g_per_kwh: Option<f64>,
    /// Which groups the receipt shows.
    pub(crate) layout: ReceiptLayout,
    /// What the SVG card sits on. The text receipt ignores it.
    pub(crate) backdrop: ReceiptBackdrop,
}

/// Which characters the text receipt is drawn with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum ReceiptCharset {
    /// Box-drawing rules and status glyphs.
    #[default]
    Unicode,
    /// ASCII only, for a locale or terminal that cannot show the glyphs
    /// (`LC_ALL=C`, `TERM=dumb`). Text the run itself supplied, such as a
    /// service name, is kept as recorded.
    Ascii,
}

/// Most services `WHAT RAN` lists before it counts the rest.
const MAX_SERVICE_LINES: usize = 8;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ReceiptVerdict {
    Completed,
    Failed,
    Running,
    Partial,
}

/// Closed set of metric row labels printed on terminal, SVG, and Markdown receipts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReceiptMetricLabel {
    WallTime,
    GpuTime,
    CpuTime,
    GpuEnergy,
    GpuIdle,
    EstCo2GpuOnly,
    TelemetryUptime,
    Time,
    Memory,
    GpuMemory,
    Sampling,
    GpuUtil,
    CpuUtil,
    PeakVram,
    PeakPower,
}

impl ReceiptMetricLabel {
    const fn receipt_label(self) -> &'static str {
        match self {
            Self::WallTime => "WALL TIME",
            Self::GpuTime => "GPU TIME",
            Self::CpuTime => "CPU TIME",
            Self::GpuEnergy => "GPU ENERGY",
            Self::GpuIdle => "GPU IDLE",
            Self::EstCo2GpuOnly => "EST. CO2 (GPU only)",
            Self::TelemetryUptime => "TELEMETRY UPTIME",
            Self::Time => "TIME",
            Self::Memory => "MEMORY",
            Self::GpuMemory => "GPU MEMORY",
            Self::Sampling => "SAMPLING",
            Self::GpuUtil => "GPU UTIL",
            Self::CpuUtil => "CPU UTIL",
            Self::PeakVram => "PEAK VRAM",
            Self::PeakPower => "PEAK POWER",
        }
    }

    const fn markdown_label(self) -> &'static str {
        match self {
            Self::WallTime => "Wall time",
            Self::GpuTime => "GPU time",
            Self::CpuTime => "CPU time",
            Self::GpuEnergy => "GPU energy",
            Self::GpuIdle => "GPU idle",
            Self::EstCo2GpuOnly => "Est. CO2 (GPU only)",
            Self::TelemetryUptime => "Telemetry uptime",
            Self::Time => "Time",
            Self::Memory => "Memory",
            Self::GpuMemory => "GPU memory",
            Self::Sampling => "Sampling",
            Self::GpuUtil => "GPU util",
            Self::CpuUtil => "CPU util",
            Self::PeakVram => "Peak VRAM",
            Self::PeakPower => "Peak power",
        }
    }
}

#[derive(Debug, Clone)]
struct ReceiptRow {
    label: ReceiptMetricLabel,
    value: String,
    /// Optional indented sub-line rendered beneath the row when a breakdown
    /// would overflow a single fixed-width receipt row.
    note: Option<String>,
    /// Draws `note` in the caution colour on SVG when true (e.g., time limit hit).
    note_caution: bool,
}

impl ReceiptRow {
    fn new(label: ReceiptMetricLabel, value: String) -> Self {
        Self {
            label,
            value,
            note: None,
            note_caution: false,
        }
    }

    fn with_note(label: ReceiptMetricLabel, value: String, note: String) -> Self {
        Self {
            label,
            value,
            note: Some(note),
            note_caution: false,
        }
    }

    fn with_caution_note(label: ReceiptMetricLabel, value: String, note: String) -> Self {
        Self {
            label,
            value,
            note: Some(note),
            note_caution: true,
        }
    }
}

/// How a service ended, which decides the colour of its mark.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum ServiceTone {
    /// Exited successfully.
    Succeeded,
    /// Exited with an error.
    Failed,
    /// Still up when the recorded evidence ends.
    Active,
    /// Stopped on purpose, or never started: neither a success nor a failure.
    Neutral,
}

#[derive(Debug, Clone)]
struct ReceiptServiceLine {
    glyph: &'static str,
    name: String,
    detail: String,
    tone: ServiceTone,
}

/// One `WHAT RAN` line from the lane status the timeline computed, so a
/// service that was stopped on purpose (a `complete_on` companion killed with
/// a signal) is not read as failed from its exit code.
fn service_line(lane: &ReportServiceLane) -> ReceiptServiceLine {
    let duration = format_duration_short((lane.end_rel_s - lane.start_rel_s).max(0.0));
    let (glyph, tone, mut detail) = match lane.status {
        ServiceLaneStatus::Failed => (
            "✗",
            ServiceTone::Failed,
            match lane.exit_code.filter(|&code| code != 0) {
                Some(code) => format!("exit {code} · {duration}"),
                None => duration,
            },
        ),
        ServiceLaneStatus::Exited => ("✓", ServiceTone::Succeeded, duration),
        ServiceLaneStatus::Stopped => ("■", ServiceTone::Neutral, format!("stopped · {duration}")),
        ServiceLaneStatus::NotStarted => ("○", ServiceTone::Neutral, "not started".to_string()),
        ServiceLaneStatus::Running | ServiceLaneStatus::Ready => {
            ("●", ServiceTone::Active, duration)
        }
    };
    if lane.restart_count > 0 && lane.status != ServiceLaneStatus::NotStarted {
        let _ = write!(detail, " · {}r", lane.restart_count);
    }
    ReceiptServiceLine {
        glyph,
        name: lane.service.clone(),
        detail,
        tone,
    }
}

/// What the findings line states, which decides its colour.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum FindingsTone {
    /// Telemetry was checked and nothing worse than a note was found.
    Clear,
    /// A finding is a warning or worse.
    Warn,
    /// There were no samples to check.
    Unchecked,
}

#[derive(Debug, Clone)]
struct ReceiptAppMetricLine {
    name: String,
    value: String,
}

/// One sentence under the telemetry uptime that says in words what the
/// number leaves out.
#[derive(Debug, Clone)]
struct ReceiptNote {
    text: String,
    /// The note qualifies the totals (a gap or a partly observed allocation)
    /// and is drawn in the caution colour.
    caution: bool,
}

#[derive(Debug, Clone)]
struct ReceiptView {
    title: String,
    job_id: String,
    run_time_label: String,
    /// The analysis window (`--window`), on its own line under the run time.
    window_line: Option<String>,
    hardware_line: String,
    verdict: ReceiptVerdict,
    status_label: String,
    /// Optional unified health detail line when `RunHealth::short_reason` adds
    /// context beyond `status_label` (e.g. `COMPLETED · not measured`,
    /// `COMPLETED · partly measured (71%)`, `COMPLETED · GPU never used`,
    /// `FAILED · client exit 1`).
    health_detail: Option<String>,
    /// `WHAT RAN`.
    services: Vec<ReceiptServiceLine>,
    /// Services beyond [`MAX_SERVICE_LINES`], counted instead of listed.
    services_overflow: Option<ReceiptNote>,
    /// `WHAT IT COST`.
    cost_rows: Vec<ReceiptRow>,
    /// `HOW MUCH WAS MEASURED`.
    measured_rows: Vec<ReceiptRow>,
    measured_note: Option<ReceiptNote>,
    /// Sampling-adequacy caution when sampling was too coarse for the run (`ANA-03`).
    sampling_note: Option<ReceiptNote>,
    /// `REQUESTED vs USED` (full layout only, `FEAT-02` + `FEAT-16`).
    requested_vs_used_rows: Vec<ReceiptRow>,
    /// `DETAILS` (full layout only).
    detail_rows: Vec<ReceiptRow>,
    gpu_util_mean_pct: Option<f64>,
    gpu_util_p95_pct: Option<f64>,
    app_metrics: Vec<ReceiptAppMetricLine>,
    /// Up to two finding headline lines (`ANA-16`).
    findings_lines: Vec<String>,
    findings_tone: FindingsTone,
    dataset_short: String,
    bundle_short: Option<String>,
    script_short: Option<String>,
    tool_version: String,
}

fn build_receipt_view(model: &SingleRunReportModel, co2_g_per_kwh: Option<f64>) -> ReceiptView {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let health = run_health_for_model(model);
    let adequacy = sampling_adequacy_for_model(model);
    let state_raw = snapshot.scheduler.state.trim();
    let status_upper = if state_raw.is_empty() {
        health
            .short_reason
            .split(" · ")
            .next()
            .unwrap_or("UNKNOWN")
            .to_string()
    } else {
        state_raw.to_ascii_uppercase()
    };
    let verdict = match health.tone {
        RunHealthTone::Healthy => ReceiptVerdict::Completed,
        RunHealthTone::Failed => ReceiptVerdict::Failed,
        RunHealthTone::Progressing => ReceiptVerdict::Running,
        RunHealthTone::Warning => ReceiptVerdict::Partial,
    };
    let health_detail = (health.short_reason != status_upper)
        .then(|| format!("{} {}", health.glyph, health.short_reason));
    let has_critical_or_warn = model.diagnostics.iter().any(|d| {
        matches!(
            d.severity,
            PatternSeverity::Warn | PatternSeverity::Critical
        )
    });
    let sampler_ran = snapshot.sampler.is_some() || model.sampling.sample_count > 0;
    let uptime_pct = model
        .sampling
        .telemetry_uptime_pct
        .filter(|pct| sampler_ran && model.sampling.sample_count > 0 && pct.is_finite());

    // Hardware line: nodes + GPU count & model from host_facts.
    let node_count = snapshot
        .host_facts
        .as_ref()
        .and_then(|h| h.node_count)
        .filter(|&n| n > 0)
        .map(|n| n as usize)
        .unwrap_or_else(|| model.expected_nodes.max(1));
    let gpu_facts = snapshot
        .host_facts
        .as_ref()
        .map(|h| h.gpus.as_slice())
        .unwrap_or(&[]);
    // GPUs of the whole allocation, when the evidence states them.
    let gpu_count = if model.cpu_only_job {
        None
    } else if !gpu_facts.is_empty() {
        Some(gpu_facts.len().saturating_mul(node_count))
    } else if !model.device_heatmap.is_empty() {
        Some(model.device_heatmap.len())
    } else {
        None
    };
    let hardware_line = if !gpu_facts.is_empty() {
        let model_name = gpu_facts
            .first()
            .and_then(|g| g.name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("GPU");
        let per_node = gpu_facts.len();
        let total_gpus = per_node.saturating_mul(node_count);
        format!(
            "{node_count} {} · {total_gpus}x {model_name}",
            if node_count == 1 { "node" } else { "nodes" }
        )
    } else if !model.device_heatmap.is_empty() {
        let gpus = model.device_heatmap.len();
        format!(
            "{node_count} {} · {gpus} GPU{}",
            if node_count == 1 { "node" } else { "nodes" },
            if gpus == 1 { "" } else { "s" }
        )
    } else {
        format!(
            "{node_count} {} · CPU",
            if node_count == 1 { "node" } else { "nodes" }
        )
    };

    // WHAT RAN. Past the limit, failed services are listed first and the rest
    // are counted, so a failure is never among the lines left out.
    let lanes = &model.service_lanes;
    let is_failed = |lane: &ReportServiceLane| lane.status == ServiceLaneStatus::Failed;
    let (services, services_overflow): (Vec<ReceiptServiceLine>, Option<ReceiptNote>) =
        if lanes.len() <= MAX_SERVICE_LINES {
            (lanes.iter().map(service_line).collect(), None)
        } else {
            let mut ordered: Vec<&ReportServiceLane> = lanes.iter().collect();
            ordered.sort_by_key(|lane| !is_failed(lane));
            let hidden = &ordered[MAX_SERVICE_LINES..];
            let hidden_failed = hidden.iter().filter(|lane| is_failed(lane)).count();
            let text = if hidden_failed > 0 {
                format!("+{} more ({hidden_failed} failed)", hidden.len())
            } else {
                format!("+{} more", hidden.len())
            };
            (
                ordered[..MAX_SERVICE_LINES]
                    .iter()
                    .map(|lane| service_line(lane))
                    .collect(),
                Some(ReceiptNote {
                    text,
                    caution: hidden_failed > 0,
                }),
            )
        };

    // WHAT IT COST.
    let mut cost_rows = Vec::new();
    cost_rows.push(ReceiptRow::new(
        ReceiptMetricLabel::WallTime,
        model
            .wall_seconds
            .map(format_duration_short)
            .unwrap_or_else(|| "—".to_string()),
    ));

    if let (Some(gpus), Some(wall_s)) = (
        gpu_count.filter(|&n| n > 0),
        model.wall_seconds.filter(|w| w.is_finite() && *w > 0.0),
    ) {
        let gpu_hours = (gpus as f64 * wall_s) / 3600.0;
        cost_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::GpuTime,
            format!(
                "{gpus} GPU{} × {} = {gpu_hours:.2} GPU-h",
                if gpus == 1 { "" } else { "s" },
                format_duration_short(wall_s)
            ),
        ));
    }

    // CLI-31: show booked CPU core-hours alongside wall time using the job's
    // requested/allocated CPU count (never the whole physical node's core count).
    let allocated_cpus = model
        .requested_cpus
        .or_else(|| {
            snapshot
                .steps
                .iter()
                .filter_map(|step| {
                    step.alloc_tres_map
                        .get("cpu")
                        .and_then(|v| v.parse::<u64>().ok())
                })
                .max()
        })
        .filter(|&n| n > 0);
    if let (Some(cpus), Some(wall_s)) = (
        allocated_cpus,
        model.wall_seconds.filter(|w| w.is_finite() && *w > 0.0),
    ) {
        let core_hours = (cpus as f64 * wall_s) / 3600.0;
        let formatted_hours = if core_hours < 0.1 {
            format!("{core_hours:.3}")
        } else {
            format!("{core_hours:.2}")
        };
        cost_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::CpuTime,
            format!(
                "{cpus} CPU{} × {} = {formatted_hours} core-h",
                if cpus == 1 { "" } else { "s" },
                format_duration_short(wall_s)
            ),
        ));
    } else if let Some(core_hours) = snapshot
        .accounting
        .as_ref()
        .and_then(|acc| acc.summary.as_ref())
        .and_then(|sum| sum.allocated_cpu_hours)
        .filter(|h| h.is_finite() && *h > 0.0)
    {
        let formatted_hours = if core_hours < 0.1 {
            format!("{core_hours:.3}")
        } else {
            format!("{core_hours:.2}")
        };
        cost_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::CpuTime,
            format!("{formatted_hours} core-h"),
        ));
    }

    let energy_wh = summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|v| v.is_finite());
    if let Some(wh) = energy_wh {
        let energy_str = match model.totals_evidence.gpu_energy {
            AllocationEvidence::Complete => format_energy_wh(wh),
            AllocationEvidence::LowerBound => format!("≥ {}", format_energy_wh(wh)),
            AllocationEvidence::PartialNodeScope => "— (partial scope)".to_string(),
        };
        cost_rows.push(ReceiptRow::new(ReceiptMetricLabel::GpuEnergy, energy_str));
    }

    let uncovered_s = summary.map_or(0.0, |s| s.uncovered_seconds).max(0.0);

    // Idle time the run declared as planned (`expect_idle` phases such as a
    // model load), split into planned and unplanned parts (`ANA-13`, `ANA-28`).
    let declared_idle_s = snapshot
        .phases
        .as_ref()
        .filter(|phases| phases.source == PhaseSourceKind::Declared)
        .and_then(|phases| phases.conservation.declared_idle_gpu_seconds_total)
        .filter(|v| v.is_finite() && *v >= 0.5);
    let idle_gpu_s = summary
        .and_then(|s| s.idle_gpu_seconds)
        .filter(|v| v.is_finite());
    if let Some(idle_s) = idle_gpu_s {
        // Idle time is summed over GPUs. With one GPU that is wall time; with
        // several it is GPU time and is stated in that unit, as `stats` does.
        let idle_amount = |gpu_seconds: f64| {
            if gpu_count == Some(1) {
                format_duration_short(gpu_seconds)
            } else {
                format_gpu_time(gpu_seconds)
            }
        };
        let planned_unplanned = declared_idle_s.map(|declared| {
            let planned = declared.min(idle_s);
            let unplanned = (idle_s - planned).max(0.0);
            format!(
                "{} planned · {} unplanned",
                idle_amount(planned),
                idle_amount(unplanned)
            )
        });
        let make_idle_row = |prefix: &str| {
            let base = format!("{prefix}{}", idle_amount(idle_s));
            if let Some(ref detail) = planned_unplanned {
                let inline = format!("{base} ({detail})");
                if UnicodeWidthStr::width(ReceiptMetricLabel::GpuIdle.receipt_label())
                    + 2
                    + UnicodeWidthStr::width(inline.as_str())
                    <= TEXT_INNER_WIDTH
                {
                    ReceiptRow::new(ReceiptMetricLabel::GpuIdle, inline)
                } else {
                    ReceiptRow::with_note(ReceiptMetricLabel::GpuIdle, base, detail.clone())
                }
            } else {
                ReceiptRow::new(ReceiptMetricLabel::GpuIdle, base)
            }
        };
        let idle_row = match model.totals_evidence.idle_gpu {
            AllocationEvidence::Complete => make_idle_row(""),
            AllocationEvidence::LowerBound if idle_s < 0.5 => {
                // `GPU IDLE ≥ 0s` on partial coverage says nothing (`ANA-28`).
                let text = match uptime_pct {
                    Some(pct) => {
                        let floored = format_uptime_pct_floor(pct, uncovered_s);
                        let pct_s = if (floored - floored.round()).abs() < 0.05 {
                            format!("{floored:.0}%")
                        } else {
                            format!("{floored:.1}%")
                        };
                        format!("unknown (only {pct_s} measured)")
                    }
                    None => "unknown (partial telemetry)".to_string(),
                };
                ReceiptRow::new(ReceiptMetricLabel::GpuIdle, text)
            }
            AllocationEvidence::LowerBound => make_idle_row("≥ "),
            AllocationEvidence::PartialNodeScope => {
                ReceiptRow::new(ReceiptMetricLabel::GpuIdle, "— (partial scope)".to_string())
            }
        };
        cost_rows.push(idle_row);
    }

    if let Some(intensity) = co2_g_per_kwh.filter(|v| v.is_finite() && *v >= 0.0) {
        let co2_str = match (energy_wh, model.totals_evidence.gpu_energy) {
            (Some(wh), AllocationEvidence::Complete) => {
                let grams = (wh / 1000.0) * intensity;
                format!("{} @ {intensity:.0} g/kWh", format_co2_grams(grams))
            }
            (Some(wh), AllocationEvidence::LowerBound) => {
                let grams = (wh / 1000.0) * intensity;
                format!("≥ {} @ {intensity:.0} g/kWh", format_co2_grams(grams))
            }
            _ => "— (energy unavailable)".to_string(),
        };
        cost_rows.push(ReceiptRow::new(ReceiptMetricLabel::EstCo2GpuOnly, co2_str));
    }

    // HOW MUCH WAS MEASURED.
    let uptime_str = match uptime_pct {
        Some(pct) => format!("{:.1}%", format_uptime_pct_floor(pct, uncovered_s)),
        None => "—".to_string(),
    };
    let measured_rows = vec![ReceiptRow::new(
        ReceiptMetricLabel::TelemetryUptime,
        uptime_str,
    )];
    let has_totals = energy_wh.is_some() || idle_gpu_s.is_some();
    let evidence = [
        model.totals_evidence.gpu_energy,
        model.totals_evidence.idle_gpu,
    ];
    let not_measured = || {
        if uncovered_s >= 0.5 {
            format!("{} not measured", format_duration_short(uncovered_s))
        } else {
            "telemetry had gaps".to_string()
        }
    };
    let measured_note = if model.sampling.sample_count == 0 && !model.metrics_enabled {
        Some(ReceiptNote {
            text: "metrics were off for this run".to_string(),
            caution: false,
        })
    } else if uptime_pct.is_none() {
        Some(ReceiptNote {
            text: "no telemetry recorded for this run".to_string(),
            caution: true,
        })
    } else if evidence.contains(&AllocationEvidence::PartialNodeScope) {
        Some(ReceiptNote {
            text: if has_totals {
                "partial node coverage · totals not stated".to_string()
            } else {
                "partial node coverage".to_string()
            },
            caution: true,
        })
    } else if evidence.contains(&AllocationEvidence::LowerBound) {
        Some(ReceiptNote {
            text: if has_totals {
                format!("{} · totals are lower bounds", not_measured())
            } else {
                not_measured()
            },
            caution: true,
        })
    } else if uptime_pct.is_some_and(|pct| pct < 95.0) {
        Some(ReceiptNote {
            text: not_measured(),
            caution: true,
        })
    } else if uncovered_s >= 0.5 {
        // Complete evidence with a short unobserved tail: honest plain note,
        // never "lower bounds" or "partial node coverage" (`ANA-02`).
        Some(ReceiptNote {
            text: format!(
                "last {} after sampler stopped",
                format_duration_short(uncovered_s)
            ),
            caution: false,
        })
    } else {
        None
    };

    let sampling_note = (adequacy.tier == SamplingAdequacyTier::Coarse)
        .then(|| adequacy.warning.clone())
        .flatten()
        .map(|text| ReceiptNote {
            text,
            caution: true,
        });

    // DETAILS.
    let mut detail_rows = Vec::new();
    if uptime_pct.is_some() {
        detail_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::Sampling,
            format!("every {}s", model.sampling.nominal_dt_s),
        ));
    }
    let gpu_mean = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite());
    // Time-weighted p95 matching `stats` and HTML (`ANA-12`).
    let gpu_p95 = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.p95)
        .or(model.percentiles.gpu_p95)
        .filter(|v| v.is_finite());
    if gpu_mean.is_some() || gpu_p95.is_some() {
        let mean_s = gpu_mean.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        let p95_s = gpu_p95.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        detail_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::GpuUtil,
            format!("{mean_s} mean · {p95_s} p95"),
        ));
    } else if let Some(cpu_mean) = summary
        .and_then(|s| s.cpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite())
    {
        let p95_s = summary
            .and_then(|s| s.cpu_util_pct.as_ref())
            .and_then(|u| u.p95)
            .or(model.percentiles.cpu_p95)
            .filter(|v| v.is_finite())
            .map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        detail_rows.push(ReceiptRow::new(
            ReceiptMetricLabel::CpuUtil,
            format!("{cpu_mean:.1}% mean · {p95_s} p95"),
        ));
    }

    // Single-step MiB -> GiB formatting to avoid double rounding (`ANA-12`).
    let peak_vram_mib = model
        .percentiles
        .vram_used_peak_mib
        .or_else(|| model.percentiles.vram_used_peak_gib.map(|g| g * 1024.0))
        .or_else(|| {
            summary
                .and_then(|s| s.peak_gpu_memory_mib)
                .map(|m| m as f64)
        })
        .filter(|v| v.is_finite() && *v >= 0.0);
    let total_vram_mib = model
        .percentiles
        .vram_total_mib
        .or_else(|| model.percentiles.vram_total_gib.map(|g| g * 1024.0))
        .or_else(|| {
            if model.totals_evidence.gpu_energy == AllocationEvidence::PartialNodeScope
                && node_count > 1
            {
                return None;
            }
            let sum: u64 = gpu_facts.iter().filter_map(|g| g.memory_total_mib).sum();
            let total = sum.saturating_mul(node_count as u64);
            (total > 0).then_some(total as f64)
        })
        .filter(|v| v.is_finite() && *v > 0.0);

    // REQUESTED vs USED (`FEAT-02` + `FEAT-16`, rendered in full layout only).
    let mut requested_vs_used_rows = Vec::new();
    let wall_for_limit = if model.analysis_window_unix.is_some() {
        model.job_wall_seconds
    } else {
        model.wall_seconds
    }
    .filter(|w| w.is_finite() && *w >= 0.0);
    if let (Some(wall_s), Some(req_s)) = (
        wall_for_limit,
        model.requested_walltime_s.filter(|&s| s > 0),
    ) {
        let wall_u64 = wall_s.round() as u64;
        let pct = ((wall_s / req_s as f64) * 100.0).round() as u64;
        let value = format!(
            "{} of {} ({pct}%)",
            format_duration_short(wall_s),
            format_duration_short(req_s as f64)
        );
        let is_timeout = status_upper == "TIMEOUT"
            || state_raw
                .split_whitespace()
                .next()
                .is_some_and(|tok| tok.trim_end_matches('+').eq_ignore_ascii_case("TIMEOUT"));
        let is_terminal =
            snapshot.scheduler.terminal || JobState::parse(&snapshot.scheduler.state).is_terminal();
        let row = if is_timeout || wall_s >= req_s as f64 {
            ReceiptRow::with_caution_note(
                ReceiptMetricLabel::Time,
                value,
                "Hit the time limit".to_string(),
            )
        } else if is_terminal
            && req_s > wall_u64
            && (req_s - wall_u64) >= 60
            && (wall_s / req_s as f64) <= 0.80
        {
            let diff_s = req_s - wall_u64;
            ReceiptRow::with_note(
                ReceiptMetricLabel::Time,
                value,
                format!(
                    "Ended {} before the {} limit",
                    format_duration_short(diff_s as f64),
                    format_duration_short(req_s as f64)
                ),
            )
        } else {
            ReceiptRow::new(ReceiptMetricLabel::Time, value)
        };
        requested_vs_used_rows.push(row);
    }
    if let (Some(peak_mib), Some(req_mib)) = (
        model.peak_rss_mib.filter(|&m| m > 0),
        model.requested_memory_mib.filter(|&m| m > 0),
    ) {
        let pct = ((peak_mib as f64 / req_mib as f64) * 100.0).round() as u64;
        let value = if peak_mib < 1024 && req_mib < 1024 {
            format!("{peak_mib} of {req_mib} MiB peak ({pct}%)")
        } else {
            format!(
                "{} of {} GiB peak ({pct}%)",
                format_mib_as_gib(peak_mib as f64, 1),
                format_mib_as_gib(req_mib as f64, 1)
            )
        };
        requested_vs_used_rows.push(ReceiptRow::new(ReceiptMetricLabel::Memory, value));
    }
    if !model.cpu_only_job
        && let (Some(used_mib), Some(tot_mib)) = (peak_vram_mib, total_vram_mib)
    {
        let pct = ((used_mib / tot_mib) * 100.0).round() as u64;
        let value = if used_mib < 1024.0 && tot_mib < 1024.0 {
            format!(
                "{:.0} of {:.0} MiB ({pct}%)",
                used_mib.round(),
                tot_mib.round()
            )
        } else {
            format!(
                "{} of {} GiB ({pct}%)",
                format_mib_as_gib(used_mib, 1),
                format_mib_as_gib(tot_mib, 1)
            )
        };
        requested_vs_used_rows.push(ReceiptRow::new(ReceiptMetricLabel::GpuMemory, value));
    }

    if let Some(used_mib) = peak_vram_mib {
        let used_s = format_mib_as_gib(used_mib, 1);
        let vram_str = match total_vram_mib {
            Some(tot_mib) => format!("{used_s} / {} GiB", format_mib_as_gib(tot_mib, 1)),
            None => format!("{used_s} GiB"),
        };
        detail_rows.push(ReceiptRow::new(ReceiptMetricLabel::PeakVram, vram_str));
    }

    if let Some(power_peak) = model.percentiles.power_peak.filter(|v| v.is_finite()) {
        let power_str = match model.percentiles.power_limit_w.filter(|v| v.is_finite()) {
            Some(limit)
                if limit > 0.0 && power_peak >= limit * 0.99 && power_peak <= limit * 1.05 =>
            {
                format!("{limit:.0} W (at the {limit:.0} W cap)")
            }
            Some(limit) if limit > 0.0 => format!("{power_peak:.0} / {limit:.0} W"),
            _ => format!("{power_peak:.0} W"),
        };
        detail_rows.push(ReceiptRow::new(ReceiptMetricLabel::PeakPower, power_str));
    }

    let app_metrics = model
        .app_metrics
        .iter()
        .take(5)
        .map(|series| {
            let unit_suffix = series
                .unit
                .as_deref()
                .map(str::trim)
                .filter(|u| !u.is_empty())
                .map(|u| format!(" {u}"))
                .unwrap_or_default();
            let val_s = if series.count <= 1 {
                format!("{}{unit_suffix}", format_compact_float(series.last))
            } else {
                format!(
                    "{}{unit_suffix} [{}–{}]",
                    format_compact_float(series.last),
                    format_compact_float(series.min),
                    format_compact_float(series.max),
                )
            };
            ReceiptAppMetricLine {
                name: series.name.clone(),
                value: val_s,
            }
        })
        .collect();

    let coarse_sampling = adequacy.tier == SamplingAdequacyTier::Coarse;
    let findings_tone = if has_critical_or_warn || coarse_sampling {
        FindingsTone::Warn
    } else if model.diagnostics.is_empty() && model.sampling.sample_count == 0 {
        FindingsTone::Unchecked
    } else {
        FindingsTone::Clear
    };
    let sev_glyph = |sev: PatternSeverity| match sev {
        PatternSeverity::Critical => "✗",
        PatternSeverity::Warn => "▲",
        PatternSeverity::Info => "·",
    };
    let findings_lines = if findings_tone == FindingsTone::Unchecked {
        vec![if model.metrics_enabled {
            "· Not enough telemetry to check for anomalies".to_string()
        } else {
            "· Metrics were off for this run".to_string()
        }]
    } else if model.diagnostics.is_empty() {
        if coarse_sampling {
            vec![format!(
                "▲ Coarse sampling (every {}s) · bursts may be missed",
                adequacy.interval_seconds
            )]
        } else {
            vec!["✓ No telemetry anomalies detected".to_string()]
        }
    } else if model.diagnostics.len() == 1 {
        let top = &model.diagnostics[0];
        vec![format!("{} {}", sev_glyph(top.severity), top.title)]
    } else if model.diagnostics.len() == 2 {
        // List up to two finding titles explicitly instead of collapsing the
        // second into `(+1 more)` (`ANA-16`).
        let first = &model.diagnostics[0];
        let second = &model.diagnostics[1];
        vec![
            format!("{} {}", sev_glyph(first.severity), first.title),
            format!("{} {}", sev_glyph(second.severity), second.title),
        ]
    } else {
        let first = &model.diagnostics[0];
        let second = &model.diagnostics[1];
        vec![
            format!("{} {}", sev_glyph(first.severity), first.title),
            format!(
                "{} {} (+{} more)",
                sev_glyph(second.severity),
                second.title,
                model.diagnostics.len() - 2
            ),
        ]
    };

    let dataset_short = short_hex(&model.dataset_sha256, 16);
    let bundle_short = model
        .bundle_sha256sums_digest
        .as_deref()
        .map(|d| short_hex(d, 16));
    let script_short = model
        .chain_of_custody
        .as_ref()
        .and_then(|c| c.script_sha256.as_deref())
        .map(|d| short_hex(d, 16));

    // Under `--window` the model's label carries the window after the run
    // time; the receipt gives it a line of its own so it is never cut.
    let (run_time_label, window_line) = match model
        .analysis_window_unix
        .and_then(|_| model.run_time_label.split_once(WINDOW_LABEL_SEPARATOR))
    {
        Some((run_time, window)) => (run_time.to_string(), Some(format!("window {window}"))),
        None => (model.run_time_label.clone(), None),
    };

    ReceiptView {
        title: model.display_name.clone(),
        job_id: model.job_id.clone(),
        run_time_label,
        window_line,
        hardware_line,
        verdict,
        status_label: status_upper,
        health_detail,
        services,
        services_overflow,
        cost_rows,
        measured_rows,
        measured_note,
        sampling_note,
        requested_vs_used_rows,
        detail_rows,
        gpu_util_mean_pct: gpu_mean,
        gpu_util_p95_pct: gpu_p95,
        app_metrics,
        findings_lines,
        findings_tone,
        dataset_short,
        bundle_short,
        script_short,
        tool_version: model.tool_version.clone(),
    }
}

fn short_hex(hex: &str, max_chars: usize) -> String {
    hex.chars().take(max_chars).collect()
}

fn format_co2_grams(grams: f64) -> String {
    if grams >= 1000.0 {
        format!("{:.2} kg", grams / 1000.0)
    } else if grams >= 10.0 {
        format!("{grams:.0} g")
    } else {
        format!("{grams:.1} g")
    }
}

fn wrap_note_lines(text: &str, max_width: usize) -> Vec<String> {
    let clean = sanitize_inline(text);
    if clean.is_empty() || max_width == 0 {
        return Vec::new();
    }
    let mut lines = Vec::new();
    let mut current = String::new();
    for word in clean.split_whitespace() {
        let cur_w = UnicodeWidthStr::width(current.as_str());
        let word_w = UnicodeWidthStr::width(word);
        let needed = if current.is_empty() {
            word_w
        } else {
            cur_w + 1 + word_w
        };
        if !current.is_empty() && needed > max_width {
            lines.push(std::mem::take(&mut current));
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(word);
    }
    if !current.is_empty() {
        lines.push(current);
    }
    lines
}

fn format_compact_float(value: f64) -> String {
    let abs = value.abs();
    if abs >= 100.0 {
        format!("{value:.1}")
    } else if abs >= 10.0 || abs == 0.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

fn sanitize_inline(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\t' | '\n' | '\r' => out.push(' '),
            c if c.is_control() || is_bidi_control(c) => {}
            _ => out.push(ch),
        }
    }
    out
}

fn truncate_chars(text: &str, max_chars: usize) -> String {
    let clean = sanitize_inline(text);
    let count = clean.chars().count();
    if count <= max_chars {
        return clean;
    }
    if max_chars <= 1 {
        return "…".to_string();
    }
    let mut out: String = clean.chars().take(max_chars - 1).collect();
    out.push('…');
    out
}

fn truncate_display_width(text: &str, max_width: usize) -> String {
    let clean = sanitize_inline(text);
    if UnicodeWidthStr::width(clean.as_str()) <= max_width {
        return clean;
    }
    if max_width == 0 {
        return String::new();
    }
    if max_width == 1 {
        return "…".to_string();
    }
    let budget = max_width - 1;
    let mut out = String::new();
    let mut used = 0usize;
    for ch in clean.chars() {
        let w = UnicodeWidthChar::width(ch).unwrap_or(0);
        if used + w > budget {
            break;
        }
        out.push(ch);
        used += w;
    }
    out.push('…');
    out
}

/// The fixed-width box of the text receipt in one character set.
struct TextBox {
    charset: ReceiptCharset,
}

impl TextBox {
    /// Removes control characters and, in ASCII, replaces the receipt's own
    /// glyphs. Replacements can be wider (`≥` becomes `>=`), so this runs
    /// before any width is measured.
    fn clean(&self, text: &str) -> String {
        let clean = sanitize_inline(text);
        if self.charset == ReceiptCharset::Unicode {
            return clean;
        }
        let mut out = String::with_capacity(clean.len());
        for ch in clean.replace(" · ", ", ").chars() {
            match ch {
                '✓' => out.push('+'),
                '✗' => out.push('x'),
                '▲' => out.push('!'),
                '◐' => out.push('~'),
                '●' => out.push('*'),
                '■' => out.push('#'),
                '○' => out.push('o'),
                '×' => out.push('x'),
                '≥' => out.push_str(">="),
                '·' | '–' | '—' => out.push('-'),
                _ => out.push(ch),
            }
        }
        out
    }

    /// Cuts `text` to `max_width` display columns.
    fn fit(&self, text: &str, max_width: usize) -> String {
        let cut = truncate_display_width(text, max_width);
        match self.charset {
            ReceiptCharset::Unicode => cut,
            ReceiptCharset::Ascii => cut.replace('…', "~"),
        }
    }

    fn side(&self) -> char {
        match self.charset {
            ReceiptCharset::Unicode => '│',
            ReceiptCharset::Ascii => '|',
        }
    }

    fn rule(&self, out: &mut String, left: char, fill: char, right: char) {
        let (left, fill, right) = match self.charset {
            ReceiptCharset::Unicode => (left, fill, right),
            ReceiptCharset::Ascii => ('+', '-', '+'),
        };
        out.push(left);
        out.extend(std::iter::repeat_n(fill, TEXT_INNER_WIDTH + 2));
        out.push(right);
        out.push('\n');
    }

    fn top(&self, out: &mut String) {
        self.rule(out, '┌', '─', '┐');
    }

    fn divider(&self, out: &mut String) {
        self.rule(out, '├', '╌', '┤');
    }

    fn bottom(&self, out: &mut String) {
        self.rule(out, '└', '─', '┘');
    }

    fn line(&self, out: &mut String, inner: &str) {
        let trimmed = self.fit(&self.clean(inner), TEXT_INNER_WIDTH);
        let width = UnicodeWidthStr::width(trimmed.as_str());
        let pad = TEXT_INNER_WIDTH.saturating_sub(width);
        let side = self.side();
        let _ = writeln!(out, "{side} {trimmed}{} {side}", " ".repeat(pad));
    }

    fn kv_line(&self, out: &mut String, left: &str, right: &str) {
        let clean_left = self.clean(left);
        let clean_right = self.clean(right);
        let side = self.side();
        let l_w = UnicodeWidthStr::width(clean_left.as_str());
        let r_w = UnicodeWidthStr::width(clean_right.as_str());
        if l_w + r_w + 2 <= TEXT_INNER_WIDTH {
            let gap = TEXT_INNER_WIDTH - l_w - r_w;
            let _ = writeln!(
                out,
                "{side} {clean_left}{}{clean_right} {side}",
                " ".repeat(gap)
            );
            return;
        }
        // Preserve right-hand identifiers and values (e.g. `job #<id>`, badges,
        // numeric measurements) by truncating `left` first; only truncate `right`
        // if it alone leaves fewer than 4 display columns for `left` + 2-space gap.
        let max_right = TEXT_INNER_WIDTH.saturating_sub(6);
        let r_fit = if r_w > max_right {
            self.fit(&clean_right, max_right)
        } else {
            clean_right
        };
        let r_fit_w = UnicodeWidthStr::width(r_fit.as_str());
        let avail_l = TEXT_INNER_WIDTH.saturating_sub(r_fit_w + 2);
        let l_fit = self.fit(&clean_left, avail_l);
        let l_fit_w = UnicodeWidthStr::width(l_fit.as_str());
        let gap = TEXT_INNER_WIDTH.saturating_sub(l_fit_w + r_fit_w);
        let _ = writeln!(out, "{side} {l_fit}{}{r_fit} {side}", " ".repeat(gap));
    }

    /// A sentence under a row, indented while it fits the box.
    fn note_line(&self, out: &mut String, text: &str) {
        let indented = format!("  {}", self.clean(text));
        if UnicodeWidthStr::width(indented.as_str()) <= TEXT_INNER_WIDTH {
            self.line(out, &indented);
        } else {
            self.line(out, text);
        }
    }
}

#[cfg(test)]
#[must_use]
fn render_receipt_text(model: &SingleRunReportModel, options: &ReceiptOptions) -> String {
    render_receipt_text_in(model, options, ReceiptCharset::Unicode)
}

/// Renders the run receipt as a fixed-width terminal box in `charset`
/// (`stats --receipt` and the end of an attached `up` / `watch`).
#[must_use]
pub(crate) fn render_receipt_text_in(
    model: &SingleRunReportModel,
    options: &ReceiptOptions,
    charset: ReceiptCharset,
) -> String {
    let view = build_receipt_view(model, options.co2_g_per_kwh);
    let full = options.layout == ReceiptLayout::Full;
    let text_box = TextBox { charset };
    let mut out = String::with_capacity(1536);

    text_box.top(&mut out);
    let badge = match view.verdict {
        ReceiptVerdict::Completed => format!("✓ {}", view.status_label),
        ReceiptVerdict::Failed => format!("✗ {}", view.status_label),
        ReceiptVerdict::Running => format!("◐ {}", view.status_label),
        ReceiptVerdict::Partial => format!("▲ {}", view.status_label),
    };
    text_box.kv_line(&mut out, "HPC-COMPOSE · RUN RECEIPT", &badge);
    if let Some(detail) = &view.health_detail {
        text_box.line(&mut out, detail);
    }
    text_box.divider(&mut out);
    text_box.kv_line(&mut out, &view.title, &format!("job #{}", view.job_id));
    text_box.line(&mut out, &view.run_time_label);
    if let Some(window) = &view.window_line {
        text_box.line(&mut out, window);
    }
    text_box.line(&mut out, &view.hardware_line);

    if !view.services.is_empty() {
        text_box.divider(&mut out);
        text_box.line(&mut out, GROUP_WHAT_RAN);
        for svc in &view.services {
            let left = format!("{} {}", svc.glyph, svc.name);
            text_box.kv_line(&mut out, &left, &svc.detail);
        }
        if let Some(overflow) = &view.services_overflow {
            text_box.note_line(&mut out, &overflow.text);
        }
    }

    text_box.divider(&mut out);
    text_box.line(&mut out, GROUP_WHAT_IT_COST);
    for row in &view.cost_rows {
        text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
        if let Some(note) = &row.note {
            text_box.note_line(&mut out, note);
        }
    }

    text_box.divider(&mut out);
    text_box.line(&mut out, GROUP_HOW_MUCH_WAS_MEASURED);
    for row in &view.measured_rows {
        text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
    }
    if let Some(note) = &view.measured_note {
        text_box.note_line(&mut out, &note.text);
    }
    if let Some(note) = &view.sampling_note {
        for wrapped in wrap_note_lines(&note.text, TEXT_INNER_WIDTH.saturating_sub(2)) {
            text_box.note_line(&mut out, &wrapped);
        }
    }

    if full {
        if !view.requested_vs_used_rows.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, GROUP_REQUESTED_VS_USED);
            for row in &view.requested_vs_used_rows {
                text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
                if let Some(note) = &row.note {
                    text_box.note_line(&mut out, note);
                }
            }
        }
        if !view.detail_rows.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, GROUP_DETAILS);
            for row in &view.detail_rows {
                text_box.kv_line(&mut out, row.label.receipt_label(), &row.value);
                if let Some(note) = &row.note {
                    text_box.note_line(&mut out, note);
                }
            }
        }
        if !view.app_metrics.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, "APP METRICS (app-reported)");
            for metric in &view.app_metrics {
                text_box.kv_line(&mut out, &metric.name, &metric.value);
            }
        }
    }

    if full || view.findings_tone == FindingsTone::Warn {
        text_box.divider(&mut out);
        for line in &view.findings_lines {
            text_box.line(&mut out, line);
        }
    }

    text_box.divider(&mut out);
    text_box.kv_line(&mut out, "EVIDENCE HASH", &view.dataset_short);
    if let Some(bundle) = &view.bundle_short {
        text_box.kv_line(&mut out, "BUNDLE SHA-256", bundle);
    }
    let replay_target = format_replay_target(model);
    text_box.line(
        &mut out,
        &format!("replay: hpc-compose stats --archive-root {replay_target}"),
    );
    text_box.kv_line(&mut out, "HPC-COMPOSE", &format!("v{}", view.tool_version));
    text_box.bottom(&mut out);
    out
}

fn format_replay_target(model: &SingleRunReportModel) -> String {
    if model.live
        || model.archive_label == ARCHIVE_ROOT_PLACEHOLDER
        || model.archive_label.trim().is_empty()
    {
        "<dir>".to_string()
    } else {
        crate::shell_quote::quote_if_needed_for_display(&model.archive_label)
    }
}

/// Generates a crisp serrated thermal-paper receipt outline path.
fn receipt_paper_path(x: f64, y: f64, w: f64, h: f64) -> String {
    let tooth_w = 10.0;
    let tooth_h = 5.0;
    let teeth = (w / tooth_w).round().max(4.0) as usize;
    let step = w / teeth as f64;
    let mut d = String::with_capacity(teeth * 28);
    let _ = write!(d, "M {x:.1} {:.1}", y + tooth_h);
    for i in 0..teeth {
        let mid_x = x + (i as f64 + 0.5) * step;
        let end_x = x + (i as f64 + 1.0) * step;
        let _ = write!(d, " L {mid_x:.1} {y:.1} L {end_x:.1} {:.1}", y + tooth_h);
    }
    let bottom_inner = y + h - tooth_h;
    let _ = write!(d, " L {:.1} {bottom_inner:.1}", x + w);
    for i in (0..teeth).rev() {
        let mid_x = x + (i as f64 + 0.5) * step;
        let start_x = x + (i as f64) * step;
        let _ = write!(
            d,
            " L {mid_x:.1} {:.1} L {start_x:.1} {bottom_inner:.1}",
            y + h
        );
    }
    d.push_str(" Z");
    d
}

/// Deterministic 1D visual barcode bars from hex digest bytes.
fn render_barcode_rects(hex: &str, x: f64, y: f64, width: f64, height: f64, fill: &str) -> String {
    let mut weights: Vec<f64> = Vec::with_capacity(hex.len() * 3 + 4);
    weights.extend([2.0, 1.0, 2.0]);
    for ch in hex.chars() {
        let nib = ch.to_digit(16).unwrap_or(5);
        weights.push(1.0 + (nib & 0x3) as f64 * 0.75);
        weights.push(1.0 + ((nib >> 2) & 0x3) as f64 * 0.75);
    }
    weights.extend([2.0, 1.0, 2.0]);
    let total_units: f64 = weights.iter().sum();
    let scale = width / total_units.max(1.0);
    let mut cursor = x;
    let mut out = String::new();
    for (idx, w_unit) in weights.iter().enumerate() {
        let bar_w = w_unit * scale;
        if idx % 2 == 0 {
            let _ = writeln!(
                out,
                "  <rect x=\"{cursor:.2}\" y=\"{y:.1}\" width=\"{:.2}\" height=\"{height:.1}\" fill=\"{fill}\" rx=\"0.4\"/>",
                bar_w.max(0.8)
            );
        }
        cursor += bar_w;
    }
    out
}

/// Width of the whole SVG canvas, in user units.
const SVG_OUTER_W: f64 = 460.0;
/// Left edge of the paper card.
const SVG_CARD_X: f64 = 20.0;
/// Top edge of the paper card.
const SVG_CARD_Y: f64 = 16.0;
/// Width of the paper card.
const SVG_CARD_W: f64 = 420.0;
/// Left edge of the text column.
const SVG_LEFT_X: f64 = SVG_CARD_X + 24.0;
/// Right edge of the text column.
const SVG_RIGHT_X: f64 = SVG_CARD_X + SVG_CARD_W - 24.0;
/// Width of the text column.
const SVG_INNER_W: f64 = SVG_RIGHT_X - SVG_LEFT_X;
/// Advance of one display column in the monospace stack, in em.
const MONO_ADVANCE_EM: f64 = 0.6;
/// Conservative advance of one display column of bold sans text, in em.
const SANS_BOLD_ADVANCE_EM: f64 = 0.6;
/// Conservative advance of one display column of regular sans text, in em.
const SANS_ADVANCE_EM: f64 = 0.55;
/// A row never shrinks its type below this fraction; past it, text is cut.
const MIN_ROW_SHRINK: f64 = 0.75;

/// Type sizes and vertical rhythm of one SVG receipt layout.
struct SvgScale {
    /// Card top to the baseline of the eyebrow line.
    top_lead: f64,
    eyebrow: f64,
    pill_font: f64,
    pill_h: f64,
    pill_max_w: f64,
    /// Longest scheduler state the pill shows before truncating.
    pill_status_chars: usize,
    title: f64,
    /// Long titles shrink to this size before they are truncated.
    title_min: f64,
    title_lead: f64,
    job_tag: f64,
    meta: f64,
    meta_min: f64,
    meta_lead: f64,
    hardware: f64,
    hardware_lead: f64,
    /// Last header baseline to the first divider.
    header_tail: f64,
    heading: f64,
    heading_spacing: f64,
    /// Divider to the baseline of the group heading under it.
    heading_lead: f64,
    row_label: f64,
    row_value: f64,
    row_value_weight: u16,
    row_pitch: f64,
    /// Last baseline of a group to the divider that closes it.
    group_tail: f64,
    /// Distance between the service glyph and the service name.
    glyph_column: f64,
    note: f64,
    note_lead: f64,
    finding: f64,
    finding_lead: f64,
    leader_stroke: f64,
    leader_gap: f64,
    barcode_h: f64,
    hash: f64,
    hash_lead: f64,
    foot: f64,
    foot_lead: f64,
    /// Last footer baseline to the bottom edge of the card.
    bottom_pad: f64,
}

const SVG_SCALE_FULL: SvgScale = SvgScale {
    top_lead: 34.0,
    eyebrow: 10.0,
    pill_font: 10.5,
    pill_h: 20.0,
    pill_max_w: 168.0,
    pill_status_chars: 18,
    title: 17.0,
    title_min: 15.0,
    title_lead: 34.0,
    job_tag: 12.5,
    meta: 10.5,
    meta_min: 9.0,
    meta_lead: 20.0,
    hardware: 11.0,
    hardware_lead: 16.0,
    header_tail: 15.0,
    heading: 9.5,
    heading_spacing: 0.8,
    heading_lead: 18.0,
    row_label: 10.5,
    row_value: 11.5,
    row_value_weight: 600,
    row_pitch: 21.0,
    group_tail: 13.0,
    glyph_column: 14.0,
    note: 10.0,
    note_lead: 15.0,
    finding: 11.0,
    finding_lead: 22.0,
    leader_stroke: 1.1,
    leader_gap: 4.0,
    barcode_h: 22.0,
    hash: 9.5,
    hash_lead: 14.0,
    foot: 9.5,
    foot_lead: 18.0,
    bottom_pad: 24.0,
};

/// Larger type so the card stays legible when the 460-unit-wide image is
/// shown at roughly 300 px.
const SVG_SCALE_SUMMARY: SvgScale = SvgScale {
    top_lead: 38.0,
    eyebrow: 12.5,
    pill_font: 12.0,
    pill_h: 24.0,
    pill_max_w: 140.0,
    pill_status_chars: 13,
    title: 26.0,
    title_min: 19.0,
    title_lead: 46.0,
    job_tag: 15.0,
    meta: 15.0,
    meta_min: 12.5,
    meta_lead: 27.0,
    hardware: 14.5,
    hardware_lead: 22.0,
    header_tail: 19.0,
    heading: 13.0,
    heading_spacing: 1.4,
    heading_lead: 26.0,
    row_label: 19.0,
    row_value: 19.0,
    row_value_weight: 700,
    row_pitch: 31.0,
    group_tail: 18.0,
    glyph_column: 23.0,
    note: 13.5,
    note_lead: 21.0,
    finding: 14.0,
    finding_lead: 27.0,
    leader_stroke: 1.7,
    leader_gap: 6.0,
    barcode_h: 26.0,
    hash: 12.0,
    hash_lead: 18.0,
    foot: 11.5,
    foot_lead: 20.0,
    bottom_pad: 28.0,
};

/// Formats a size attribute without trailing zeros (`19`, `10.5`, `17.48`).
fn px(value: f64) -> String {
    let fixed = format!("{value:.2}");
    fixed
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}

/// Display columns of `text` once control characters are removed.
fn display_columns(text: &str) -> f64 {
    UnicodeWidthStr::width(sanitize_inline(text).as_str()) as f64
}

/// Largest size in `min..=max` at which `columns` of text fit `avail`.
fn fit_size(columns: f64, advance_em: f64, avail: f64, min: f64, max: f64) -> f64 {
    if columns <= 0.0 {
        return max;
    }
    (avail / (columns * advance_em)).clamp(min, max)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TextAnchor {
    Start,
    Middle,
    End,
}

/// Presentation attributes of one SVG text element.
struct TextStyle<'a> {
    family: &'a str,
    size: f64,
    weight: u16,
    fill: &'a str,
    anchor: TextAnchor,
    letter_spacing: f64,
}

impl<'a> TextStyle<'a> {
    fn new(family: &'a str, size: f64, fill: &'a str) -> Self {
        Self {
            family,
            size,
            weight: 400,
            fill,
            anchor: TextAnchor::Start,
            letter_spacing: 0.0,
        }
    }

    fn weight(mut self, weight: u16) -> Self {
        self.weight = weight;
        self
    }

    fn anchor(mut self, anchor: TextAnchor) -> Self {
        self.anchor = anchor;
        self
    }

    fn letter_spacing(mut self, letter_spacing: f64) -> Self {
        self.letter_spacing = letter_spacing;
        self
    }
}

/// Appends one text element; `content` and attributes are escaped here.
fn push_text(out: &mut String, x: f64, y: f64, style: &TextStyle<'_>, content: &str) {
    let x_attr = format!("{x:.1}");
    let y_attr = format!("{y:.1}");
    let size_attr = px(style.size);
    let weight_attr = (style.weight != 400).then(|| style.weight.to_string());
    let spacing_attr = (style.letter_spacing > 0.0).then(|| px(style.letter_spacing));
    let mut xml = XmlWriter::new(out);
    let mut el = xml.open("  ", "text");
    el.attr("x", &x_attr).attr("y", &y_attr);
    match style.anchor {
        TextAnchor::Start => {}
        TextAnchor::Middle => {
            el.attr("text-anchor", "middle");
        }
        TextAnchor::End => {
            el.attr("text-anchor", "end");
        }
    }
    el.attr("font-family", style.family)
        .attr("font-size", &size_attr);
    if let Some(weight) = &weight_attr {
        el.attr("font-weight", weight);
    }
    if let Some(spacing) = &spacing_attr {
        el.attr("letter-spacing", spacing);
    }
    el.attr("fill", style.fill).finish_text(content, true);
}

/// One label tied to its right-aligned value by a dotted leader.
struct LeaderRow<'a> {
    /// A glyph drawn in its own column before the label (service status).
    glyph: Option<(&'a str, &'a str)>,
    label: &'a str,
    label_fill: &'a str,
    label_weight: u16,
    value: &'a str,
}

/// The body of an SVG receipt, drawn top to bottom below the header.
struct SvgBody<'a> {
    out: String,
    /// Baseline of the last text line, or the last divider.
    y: f64,
    scale: &'a SvgScale,
    pal: &'a ThemePalette,
    mono: &'a str,
    sans: &'a str,
}

impl SvgBody<'_> {
    /// Closes the current group with a dashed rule.
    fn divider(&mut self, tail: f64, stroke: &str) {
        self.y += tail;
        let _ = writeln!(
            self.out,
            "  <line x1=\"{SVG_LEFT_X:.1}\" y1=\"{y:.1}\" x2=\"{SVG_RIGHT_X:.1}\" y2=\"{y:.1}\" stroke=\"{stroke}\" stroke-width=\"1\" stroke-dasharray=\"3 3\"/>",
            y = self.y
        );
    }

    /// Opens a group: a dashed rule and the group heading under it.
    fn group(&mut self, heading: &str) {
        let pal = self.pal;
        self.divider(self.scale.group_tail, &pal.neutrals.border_hairline);
        self.y += self.scale.heading_lead;
        let style = TextStyle::new(self.mono, self.scale.heading, &pal.neutrals.text_muted)
            .weight(700)
            .letter_spacing(self.scale.heading_spacing);
        push_text(&mut self.out, SVG_LEFT_X, self.y, &style, heading);
    }

    fn leader_row(&mut self, row: &LeaderRow<'_>) {
        let scale = self.scale;
        let pal = self.pal;
        self.y += scale.row_pitch;
        let indent = if row.glyph.is_some() {
            scale.glyph_column
        } else {
            0.0
        };
        let label_advance = scale.row_label * MONO_ADVANCE_EM;
        let value_advance = scale.row_value * MONO_ADVANCE_EM;
        let min_gap = scale.row_label * 1.2;
        let avail = SVG_INNER_W - indent - min_gap;

        // Cut only what cannot fit at the smallest type, the label first.
        let room = avail / MIN_ROW_SHRINK;
        let value_budget = ((room - 4.0 * label_advance) / value_advance)
            .floor()
            .max(1.0) as usize;
        let value = truncate_display_width(row.value, value_budget);
        let value_columns = UnicodeWidthStr::width(value.as_str()) as f64;
        let label_budget = ((room - value_columns * value_advance) / label_advance)
            .floor()
            .max(1.0) as usize;
        let label = truncate_display_width(row.label, label_budget);
        let label_columns = UnicodeWidthStr::width(label.as_str()) as f64;

        let natural = label_columns * label_advance + value_columns * value_advance;
        let shrink = if natural > avail {
            avail / natural
        } else {
            1.0
        };
        let label_size = scale.row_label * shrink;
        let value_size = scale.row_value * shrink;
        let label_x = SVG_LEFT_X + indent;

        if let Some((glyph, fill)) = row.glyph {
            let style = TextStyle::new(self.mono, label_size, fill).weight(700);
            push_text(&mut self.out, SVG_LEFT_X, self.y, &style, glyph);
        }
        let label_style =
            TextStyle::new(self.mono, label_size, row.label_fill).weight(row.label_weight);
        push_text(&mut self.out, label_x, self.y, &label_style, &label);

        let leader_pad = scale.row_label * 0.45;
        let leader_x1 = label_x + label_columns * label_advance * shrink + leader_pad;
        let leader_x2 = SVG_RIGHT_X - value_columns * value_advance * shrink - leader_pad;
        if leader_x2 - leader_x1 >= scale.leader_gap * 3.0 {
            let _ = writeln!(
                self.out,
                "  <line x1=\"{leader_x1:.1}\" y1=\"{ly:.1}\" x2=\"{leader_x2:.1}\" y2=\"{ly:.1}\" stroke=\"{}\" stroke-width=\"{}\" stroke-dasharray=\"0.1 {}\" stroke-linecap=\"round\"/>",
                pal.neutrals.border_control,
                px(scale.leader_stroke),
                px(scale.leader_gap),
                ly = self.y - label_size * 0.3
            );
        }

        let value_style = TextStyle::new(self.mono, value_size, &pal.neutrals.text_primary)
            .weight(scale.row_value_weight)
            .anchor(TextAnchor::End);
        push_text(&mut self.out, SVG_RIGHT_X, self.y, &value_style, &value);
    }

    fn rows(&mut self, rows: &[ReceiptRow]) {
        let pal = self.pal;
        for row in rows {
            self.leader_row(&LeaderRow {
                glyph: None,
                label: row.label.receipt_label(),
                label_fill: &pal.neutrals.text_secondary,
                label_weight: 600,
                value: &row.value,
            });
            if let Some(note) = &row.note {
                self.note(&ReceiptNote {
                    text: note.clone(),
                    caution: row.note_caution,
                });
            }
        }
    }

    fn services(&mut self, services: &[ReceiptServiceLine]) {
        let pal = self.pal;
        for svc in services {
            let glyph_fill = match svc.tone {
                ServiceTone::Failed => pal.attention.action_required.label.as_str(),
                ServiceTone::Succeeded | ServiceTone::Active => {
                    pal.attention.healthy.label.as_str()
                }
                ServiceTone::Neutral => pal.neutrals.text_secondary.as_str(),
            };
            self.leader_row(&LeaderRow {
                glyph: Some((svc.glyph, glyph_fill)),
                label: &svc.name,
                label_fill: &pal.neutrals.text_primary,
                label_weight: 400,
                value: &svc.detail,
            });
        }
    }

    /// A sentence under a row (the telemetry uptime, or the service list),
    /// shrunk to one line.
    fn note(&mut self, note: &ReceiptNote) {
        self.y += self.scale.note_lead;
        let pal = self.pal;
        let fill = if note.caution {
            pal.attention.degraded.label.as_str()
        } else {
            pal.neutrals.text_muted.as_str()
        };
        let size = fit_size(
            display_columns(&note.text),
            SANS_ADVANCE_EM,
            SVG_INNER_W,
            self.scale.note * 0.7,
            self.scale.note,
        );
        let style = TextStyle::new(self.sans, size, fill).weight(600);
        push_text(
            &mut self.out,
            SVG_LEFT_X,
            self.y,
            &style,
            &sanitize_inline(&note.text),
        );
    }

    /// GPU utilization gauge: the bar is the mean, the tick is the p95.
    fn gauge(&mut self, mean_pct: f64, p95_pct: Option<f64>) {
        let pal = self.pal;
        let track_h = 8.0;
        let bar_y = self.y + 10.0;
        let fill_w = (SVG_INNER_W * mean_pct.clamp(0.0, 100.0) / 100.0).max(2.0);
        let _ = writeln!(
            self.out,
            "  <rect x=\"{SVG_LEFT_X:.1}\" y=\"{bar_y:.1}\" width=\"{SVG_INNER_W:.1}\" height=\"{track_h:.1}\" rx=\"4\" fill=\"{}\"/>",
            pal.neutrals.surface_inset
        );
        let _ = writeln!(
            self.out,
            "  <rect x=\"{SVG_LEFT_X:.1}\" y=\"{bar_y:.1}\" width=\"{fill_w:.1}\" height=\"{track_h:.1}\" rx=\"4\" fill=\"{}\"/>",
            pal.telemetry.useful_compute
        );
        if let Some(p95) = p95_pct.filter(|v| v.is_finite()) {
            let p95_x = SVG_LEFT_X + SVG_INNER_W * (p95.clamp(0.0, 100.0) / 100.0);
            let _ = writeln!(
                self.out,
                "  <line x1=\"{p95_x:.1}\" y1=\"{:.1}\" x2=\"{p95_x:.1}\" y2=\"{:.1}\" stroke=\"{}\" stroke-width=\"1.5\"/>",
                bar_y - 2.0,
                bar_y + track_h + 2.0,
                pal.neutrals.text_primary
            );
        }
        self.y = bar_y + 20.0;
        let style = TextStyle::new(self.sans, 9.5, &pal.neutrals.text_muted);
        push_text(
            &mut self.out,
            SVG_LEFT_X,
            self.y,
            &style,
            "GPU utilization gauge (bar = mean, tick = p95)",
        );
    }
}

/// Renders the run receipt as a deterministic, self-contained SVG paper card
/// (`stats --receipt-svg <FILE>`).
#[must_use]
pub(crate) fn render_receipt_svg(model: &SingleRunReportModel, options: &ReceiptOptions) -> String {
    let view = build_receipt_view(model, options.co2_g_per_kwh);
    let full = options.layout == ReceiptLayout::Full;
    let scale = if full {
        &SVG_SCALE_FULL
    } else {
        &SVG_SCALE_SUMMARY
    };
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let sans = tokens.typography.sans.as_str();
    let mono = tokens.typography.mono.as_str();

    let (pill_bg, pill_fg, pill_glyph) = match view.verdict {
        ReceiptVerdict::Completed => (
            pal.attention.healthy.banner_tint.as_str(),
            pal.attention.healthy.label.as_str(),
            tokens.glyphs.completed.unicode.as_str(),
        ),
        ReceiptVerdict::Failed => (
            pal.attention.action_required.banner_tint.as_str(),
            pal.attention.action_required.label.as_str(),
            tokens.glyphs.action_required.unicode.as_str(),
        ),
        ReceiptVerdict::Running => (
            pal.freshness.auth_required.banner_tint.as_str(),
            pal.freshness.auth_required.banner_label.as_str(),
            tokens.glyphs.progressing.unicode.as_str(),
        ),
        ReceiptVerdict::Partial => (
            pal.attention.degraded.banner_tint.as_str(),
            pal.attention.degraded.label.as_str(),
            tokens.glyphs.degraded.unicode.as_str(),
        ),
    };

    // Header: eyebrow and status pill, title and job id, time, hardware.
    let mut header = String::with_capacity(2048);
    let top_y = SVG_CARD_Y + scale.top_lead;
    let eyebrow_style = TextStyle::new(mono, scale.eyebrow, &pal.neutrals.text_secondary)
        .weight(700)
        .letter_spacing(1.2);
    push_text(
        &mut header,
        SVG_LEFT_X,
        top_y,
        &eyebrow_style,
        "HPC-COMPOSE · RUN RECEIPT",
    );
    let pill_status = truncate_chars(&view.status_label, scale.pill_status_chars);
    let pill_text = format!("{pill_glyph} {pill_status}");
    let pill_w = (pill_text.chars().count() as f64 * scale.pill_font * 0.65 + scale.pill_h * 0.9)
        .clamp(scale.pill_h * 3.7, scale.pill_max_w);
    let pill_x = SVG_RIGHT_X - pill_w;
    let _ = writeln!(
        header,
        "  <rect x=\"{pill_x:.1}\" y=\"{:.1}\" width=\"{pill_w:.1}\" height=\"{}\" rx=\"{}\" fill=\"{pill_bg}\"/>",
        top_y - scale.pill_h * 0.7,
        px(scale.pill_h),
        px(scale.pill_h / 2.0)
    );
    let pill_style = TextStyle::new(sans, scale.pill_font, pill_fg)
        .weight(700)
        .anchor(TextAnchor::Middle);
    push_text(
        &mut header,
        pill_x + pill_w / 2.0,
        top_y,
        &pill_style,
        &pill_text,
    );

    // The job id is never cut: the title shrinks, then truncates, to make room.
    let title_y = top_y + scale.title_lead;
    let job_tag = format!("job #{}", sanitize_inline(&view.job_id));
    let job_tag_w = display_columns(&job_tag) * scale.job_tag * MONO_ADVANCE_EM;
    let title_avail = (SVG_INNER_W - job_tag_w - 16.0).max(60.0);
    let title_size = fit_size(
        display_columns(&view.title),
        SANS_BOLD_ADVANCE_EM,
        title_avail,
        scale.title_min,
        scale.title,
    );
    let title_budget = (title_avail / (title_size * SANS_BOLD_ADVANCE_EM))
        .floor()
        .max(4.0) as usize;
    let title_style = TextStyle::new(sans, title_size, &pal.neutrals.text_primary).weight(700);
    push_text(
        &mut header,
        SVG_LEFT_X,
        title_y,
        &title_style,
        &truncate_display_width(&view.title, title_budget),
    );
    let job_style = TextStyle::new(mono, scale.job_tag, &pal.neutrals.text_secondary)
        .weight(600)
        .anchor(TextAnchor::End);
    push_text(&mut header, SVG_RIGHT_X, title_y, &job_style, &job_tag);

    let time_y = title_y + scale.meta_lead;
    let time_size = fit_size(
        display_columns(&view.run_time_label),
        MONO_ADVANCE_EM,
        SVG_INNER_W,
        scale.meta_min,
        scale.meta,
    );
    let time_budget = (SVG_INNER_W / (time_size * MONO_ADVANCE_EM)).floor() as usize;
    let time_style = TextStyle::new(mono, time_size, &pal.neutrals.text_secondary);
    push_text(
        &mut header,
        SVG_LEFT_X,
        time_y,
        &time_style,
        &truncate_display_width(&view.run_time_label, time_budget),
    );

    // The analysis window keeps its own line, shrunk before it is ever cut.
    let mut last_meta_y = time_y;
    if let Some(window) = &view.window_line {
        last_meta_y += scale.meta_lead * 0.8;
        let window_size = fit_size(
            display_columns(window),
            MONO_ADVANCE_EM,
            SVG_INNER_W,
            scale.meta_min * 0.8,
            scale.meta,
        );
        let window_budget = (SVG_INNER_W / (window_size * MONO_ADVANCE_EM)).floor() as usize;
        let window_style = TextStyle::new(mono, window_size, &pal.neutrals.text_secondary);
        push_text(
            &mut header,
            SVG_LEFT_X,
            last_meta_y,
            &window_style,
            &truncate_display_width(window, window_budget),
        );
    }

    let hw_y = last_meta_y + scale.hardware_lead;
    let hw_budget = (SVG_INNER_W / (scale.hardware * SANS_ADVANCE_EM)).floor() as usize;
    let hw_style = TextStyle::new(sans, scale.hardware, &pal.neutrals.text_muted);
    push_text(
        &mut header,
        SVG_LEFT_X,
        hw_y,
        &hw_style,
        &truncate_display_width(&view.hardware_line, hw_budget),
    );
    let mut last_header_y = hw_y;
    if let Some(detail) = &view.health_detail {
        last_header_y += scale.note_lead;
        let detail_size = fit_size(
            display_columns(detail),
            SANS_ADVANCE_EM,
            SVG_INNER_W,
            scale.note * 0.75,
            scale.note,
        );
        let detail_budget = (SVG_INNER_W / (detail_size * SANS_ADVANCE_EM)).floor() as usize;
        let detail_style = TextStyle::new(sans, detail_size, pill_fg).weight(700);
        push_text(
            &mut header,
            SVG_LEFT_X,
            last_header_y,
            &detail_style,
            &truncate_display_width(detail, detail_budget),
        );
    }

    // Body: the three headline groups, then the details in the full layout.
    let mut body = SvgBody {
        out: String::with_capacity(6144),
        y: last_header_y + scale.header_tail - scale.group_tail,
        scale,
        pal,
        mono,
        sans,
    };
    if !view.services.is_empty() {
        body.group(GROUP_WHAT_RAN);
        body.services(&view.services);
        if let Some(overflow) = &view.services_overflow {
            body.note(overflow);
        }
    }
    body.group(GROUP_WHAT_IT_COST);
    body.rows(&view.cost_rows);
    body.group(GROUP_HOW_MUCH_WAS_MEASURED);
    body.rows(&view.measured_rows);
    if let Some(note) = &view.measured_note {
        body.note(note);
    }
    if let Some(note) = &view.sampling_note {
        let wrap_cols = (SVG_INNER_W / (scale.note * SANS_ADVANCE_EM))
            .floor()
            .max(28.0) as usize;
        for line in wrap_note_lines(&note.text, wrap_cols) {
            body.note(&ReceiptNote {
                text: line,
                caution: note.caution,
            });
        }
    }
    if full {
        if !view.requested_vs_used_rows.is_empty() {
            body.group(GROUP_REQUESTED_VS_USED);
            body.rows(&view.requested_vs_used_rows);
        }
        let gauge_mean = view.gpu_util_mean_pct.filter(|v| v.is_finite());
        if !view.detail_rows.is_empty() || gauge_mean.is_some() {
            body.group(GROUP_DETAILS);
            body.rows(&view.detail_rows);
            if let Some(mean_pct) = gauge_mean {
                body.gauge(mean_pct, view.gpu_util_p95_pct);
            }
        }
        if !view.app_metrics.is_empty() {
            body.group("APP METRICS (APP-REPORTED)");
            for metric in &view.app_metrics {
                body.leader_row(&LeaderRow {
                    glyph: None,
                    label: &metric.name,
                    label_fill: &pal.neutrals.text_secondary,
                    label_weight: 400,
                    value: &metric.value,
                });
            }
        }
    }
    if full || view.findings_tone == FindingsTone::Warn {
        body.divider(scale.group_tail, &pal.neutrals.border_hairline);
        let finding_fill = match view.findings_tone {
            FindingsTone::Warn => pal.attention.degraded.label.as_str(),
            FindingsTone::Clear => pal.attention.healthy.label.as_str(),
            FindingsTone::Unchecked => pal.neutrals.text_muted.as_str(),
        };
        let finding_budget = (SVG_INNER_W / (scale.finding * SANS_ADVANCE_EM)).floor() as usize;
        let finding_style = TextStyle::new(sans, scale.finding, finding_fill).weight(600);
        for (idx, line) in view.findings_lines.iter().enumerate() {
            body.y += if idx == 0 {
                scale.finding_lead
            } else {
                scale.note_lead
            };
            push_text(
                &mut body.out,
                SVG_LEFT_X,
                body.y,
                &finding_style,
                &truncate_display_width(line, finding_budget),
            );
        }
    }

    // Footer: barcode and digests that identify the dataset behind the card.
    body.divider(scale.group_tail, &pal.neutrals.border_control);
    let barcode_y = body.y + 16.0;
    let barcode_w = 290.0;
    let center_x = SVG_CARD_X + SVG_CARD_W / 2.0;
    body.out.push_str(&render_barcode_rects(
        &view.dataset_short,
        center_x - barcode_w / 2.0,
        barcode_y,
        barcode_w,
        scale.barcode_h,
        &pal.neutrals.text_primary,
    ));
    let hash_y = barcode_y + scale.barcode_h + scale.hash_lead;
    let spaced_hex = view
        .dataset_short
        .as_bytes()
        .chunks(4)
        .filter_map(|chunk| std::str::from_utf8(chunk).ok())
        .collect::<Vec<_>>()
        .join(" ");
    let hash_style = TextStyle::new(mono, scale.hash, &pal.neutrals.text_secondary)
        .anchor(TextAnchor::Middle)
        .letter_spacing(1.1);
    push_text(
        &mut body.out,
        center_x,
        hash_y,
        &hash_style,
        &format!("SHA256 {spaced_hex}"),
    );
    let foot_y = hash_y + scale.foot_lead;
    let foot_meta = match &view.bundle_short {
        Some(bundle) => format!("bundle {bundle} · hpc-compose v{}", view.tool_version),
        None => format!("offline replay · hpc-compose v{}", view.tool_version),
    };
    let foot_style =
        TextStyle::new(sans, scale.foot, &pal.neutrals.text_muted).anchor(TextAnchor::Middle);
    push_text(&mut body.out, center_x, foot_y, &foot_style, &foot_meta);

    let card_h = foot_y + scale.bottom_pad - SVG_CARD_Y;
    let outer_h = SVG_CARD_Y + card_h + 18.0;
    let paper_path = receipt_paper_path(SVG_CARD_X, SVG_CARD_Y, SVG_CARD_W, card_h);

    let mut svg = String::with_capacity(header.len() + body.out.len() + 2048);
    let width_attr = format!("{SVG_OUTER_W:.0}");
    let height_attr = format!("{outer_h:.0}");
    let view_box = format!("0 0 {SVG_OUTER_W:.0} {outer_h:.0}");
    let aria_label = format!("hpc-compose run receipt for job {}", view.job_id);
    let title_text = format!(
        "hpc-compose Run Receipt — {} (job #{})",
        view.title, view.job_id
    );
    {
        let mut xml = XmlWriter::new(&mut svg);
        xml.open("", "svg")
            .attr("xmlns", "http://www.w3.org/2000/svg")
            .attr("width", &width_attr)
            .attr("height", &height_attr)
            .attr("viewBox", &view_box)
            .attr("role", "img")
            .attr("aria-label", &aria_label)
            .finish_open();
        xml.text_element("  ", "title", &[], &title_text, true);
    }
    let _ = writeln!(svg, "  <defs>");
    let _ = writeln!(
        svg,
        "    <filter id=\"receipt-shadow\" x=\"-6%\" y=\"-4%\" width=\"112%\" height=\"110%\">"
    );
    let _ = writeln!(
        svg,
        "      <feDropShadow dx=\"0\" dy=\"2\" stdDeviation=\"4\" flood-color=\"#1D1D1F\" flood-opacity=\"0.08\"/>"
    );
    let _ = writeln!(svg, "    </filter>");
    let _ = writeln!(svg, "  </defs>");
    let _ = writeln!(
        svg,
        "  <style>text {{ font-variant-numeric: tabular-nums; }}</style>"
    );
    if options.backdrop == ReceiptBackdrop::Tinted {
        let _ = writeln!(
            svg,
            "  <rect width=\"{SVG_OUTER_W:.0}\" height=\"{outer_h:.0}\" fill=\"{}\" rx=\"10\"/>",
            pal.neutrals.surface_base
        );
    }
    let _ = writeln!(
        svg,
        "  <path d=\"{paper_path}\" fill=\"#FCFBF8\" stroke=\"{}\" stroke-width=\"1\" filter=\"url(#receipt-shadow)\"/>",
        pal.neutrals.border_hairline
    );
    svg.push_str(&header);
    svg.push_str(&body.out);
    svg.push_str("</svg>\n");
    svg
}

fn sanitize_md_inline(text: &str) -> String {
    sanitize_inline(&strip_ansi_sequences(text))
}

fn escape_md_cell(text: &str) -> String {
    let clean = sanitize_md_inline(text);
    let mut out = String::with_capacity(clean.len());
    for ch in clean.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '|' => out.push_str("\\|"),
            '<' => out.push_str("&lt;"),
            _ => out.push(ch),
        }
    }
    out
}

fn push_md_table(out: &mut String, heading: &str, rows: &[(String, String)]) {
    if rows.is_empty() {
        return;
    }
    let _ = writeln!(out, "\n#### {heading}\n");
    out.push_str("| Metric | Value |\n");
    out.push_str("| --- | --- |\n");
    for (metric, value) in rows {
        let _ = writeln!(
            out,
            "| {} | {} |",
            escape_md_cell(metric),
            escape_md_cell(value)
        );
    }
}

/// Renders the run receipt as deterministic GitHub-flavored Markdown suitable
/// for pasting into PRs, issues, or lab chats (`FEAT-17`).
#[must_use]
pub(crate) fn render_receipt_markdown(
    model: &SingleRunReportModel,
    options: ReceiptOptions,
) -> String {
    let view = build_receipt_view(model, options.co2_g_per_kwh);
    let full = options.layout == ReceiptLayout::Full;
    let mut out = String::with_capacity(1536);

    let _ = writeln!(
        out,
        "### Run receipt — {} (Job {}, {})",
        sanitize_md_inline(&view.title),
        sanitize_md_inline(&view.job_id),
        sanitize_md_inline(&view.status_label)
    );

    let mut subtitle_parts = vec![sanitize_md_inline(&view.run_time_label)];
    if let Some(window) = &view.window_line {
        subtitle_parts.push(sanitize_md_inline(window));
    }
    subtitle_parts.push(sanitize_md_inline(&view.hardware_line));
    subtitle_parts.push(format!(
        "evidence `{}`",
        sanitize_md_inline(&view.dataset_short)
    ));
    if let Some(bundle) = &view.bundle_short {
        subtitle_parts.push(format!("bundle `{}`", sanitize_md_inline(bundle)));
    }
    if let Some(script) = &view.script_short {
        subtitle_parts.push(format!("script `{}`", sanitize_md_inline(script)));
    }
    let _ = writeln!(out, "\n{}", subtitle_parts.join(" · "));

    if let Some(detail) = &view.health_detail {
        let _ = writeln!(out, "\n> {}", sanitize_md_inline(detail));
    }

    if !view.services.is_empty() {
        let mut ran_rows: Vec<(String, String)> = view
            .services
            .iter()
            .map(|svc| (format!("{} {}", svc.glyph, svc.name), svc.detail.clone()))
            .collect();
        if let Some(overflow) = &view.services_overflow {
            ran_rows.push(("…".to_string(), overflow.text.clone()));
        }
        push_md_table(&mut out, "What ran", &ran_rows);
    }

    let format_receipt_rows = |rows: &[ReceiptRow]| -> Vec<(String, String)> {
        rows.iter()
            .map(|row| {
                let value = match &row.note {
                    Some(note) => format!("{} — {note}", row.value),
                    None => row.value.clone(),
                };
                (row.label.markdown_label().to_string(), value)
            })
            .collect()
    };

    let cost_rows = format_receipt_rows(&view.cost_rows);
    push_md_table(&mut out, "What it cost", &cost_rows);

    let mut measured_rows: Vec<(String, String)> = view
        .measured_rows
        .iter()
        .enumerate()
        .map(|(idx, row)| {
            let value = if idx == 0 {
                match &view.measured_note {
                    Some(note) => format!("{} ({})", row.value, note.text),
                    None => row.value.clone(),
                }
            } else {
                row.value.clone()
            };
            (row.label.markdown_label().to_string(), value)
        })
        .collect();
    if let Some(note) = &view.sampling_note {
        measured_rows.push(("Sampling note".to_string(), note.text.clone()));
    }
    push_md_table(&mut out, "How much was measured", &measured_rows);

    if full {
        let req_rows = format_receipt_rows(&view.requested_vs_used_rows);
        push_md_table(&mut out, "Requested vs used", &req_rows);

        let detail_rows = format_receipt_rows(&view.detail_rows);
        push_md_table(&mut out, "Details", &detail_rows);

        if !view.app_metrics.is_empty() {
            let app_rows: Vec<(String, String)> = view
                .app_metrics
                .iter()
                .map(|m| (m.name.clone(), m.value.clone()))
                .collect();
            push_md_table(&mut out, "Application metrics (app-reported)", &app_rows);
        }
    }

    if full || view.findings_tone == FindingsTone::Warn {
        out.push('\n');
        for line in &view.findings_lines {
            let _ = writeln!(out, "- {}", sanitize_md_inline(line));
        }
    }

    let replay_target = format_replay_target(model);
    let _ = writeln!(
        out,
        "\n*Replay: `hpc-compose stats --archive-root {}` · hpc-compose v{}*",
        sanitize_md_inline(&replay_target),
        sanitize_md_inline(&view.tool_version)
    );
    out
}

#[cfg(test)]
mod tests {
    use super::super::series::load_single_run_model_from_archive_with_options;
    use super::super::test_fixtures::{FixtureRun, write_tracked_job};
    use super::*;
    use crate::insight::patterns::PatternFinding;

    const SUMMARY: ReceiptOptions = ReceiptOptions {
        co2_g_per_kwh: None,
        layout: ReceiptLayout::Summary,
        backdrop: ReceiptBackdrop::Tinted,
    };

    fn fixture_model(job_id: &str, gpus: usize) -> SingleRunReportModel {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut run = FixtureRun::new(job_id);
        run.gpus = gpus;
        write_tracked_job(tmp.path(), &run);
        load_single_run_model_from_archive_with_options(tmp.path(), Some(job_id), "bundle", false)
            .expect("load model")
    }

    fn warn_finding(title: &str) -> PatternFinding {
        PatternFinding {
            id: "startup_idle".to_string(),
            severity: PatternSeverity::Warn,
            title: title.to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: Vec::new(),
        }
    }

    /// Byte offsets of the group headings, in the order they must appear.
    fn heading_offsets(rendered: &str, headings: &[&str]) -> Vec<usize> {
        headings
            .iter()
            .map(|heading| {
                rendered
                    .find(heading)
                    .unwrap_or_else(|| panic!("missing heading {heading:?} in:\n{rendered}"))
            })
            .collect()
    }

    fn assert_box_lines_keep_width(text: &str) {
        let expected_w = TEXT_INNER_WIDTH + 4;
        for line in text.lines() {
            assert_eq!(
                UnicodeWidthStr::width(line),
                expected_w,
                "every box line must keep exact display width: {line:?}"
            );
        }
    }

    #[test]
    fn receipt_groups_rows_under_what_ran_cost_and_measured_headings() {
        let model = fixture_model("98100", 1);
        let headings = [
            "WHAT RAN",
            "WHAT IT COST",
            "HOW MUCH WAS MEASURED",
            "DETAILS",
        ];

        let text = render_receipt_text(&model, &ReceiptOptions::default());
        let offsets = heading_offsets(&text, &headings);
        assert!(offsets.is_sorted(), "headings out of order:\n{text}");
        let between = |from: &str, to: &str| {
            let start = text.find(from).expect("from heading");
            let end = text.find(to).expect("to heading");
            &text[start..end]
        };
        let ran = between("WHAT RAN", "WHAT IT COST");
        assert!(ran.contains("api") && ran.contains("app"), "{text}");
        let cost = between("WHAT IT COST", "HOW MUCH WAS MEASURED");
        assert!(cost.contains("WALL TIME"), "{text}");
        assert!(cost.contains("GPU ENERGY"), "{text}");
        assert!(cost.contains("GPU IDLE"), "{text}");
        let measured = between("HOW MUCH WAS MEASURED", "DETAILS");
        assert!(measured.contains("TELEMETRY UPTIME"), "{text}");
        let details = &text[text.find("DETAILS").expect("details")..];
        assert!(details.contains("GPU UTIL"), "{text}");
        assert!(details.contains("PEAK VRAM"), "{text}");
        assert!(details.contains("PEAK POWER"), "{text}");
        assert!(
            !text.contains("COVERAGE") && !text.contains("IDLE GPU"),
            "the receipt uses one term per measurement:\n{text}"
        );
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &ReceiptOptions::default());
        let offsets = heading_offsets(
            &svg,
            &[
                ">WHAT RAN<",
                ">WHAT IT COST<",
                ">HOW MUCH WAS MEASURED<",
                ">DETAILS<",
            ],
        );
        assert!(offsets.is_sorted(), "headings out of order:\n{svg}");
        assert!(svg.contains(">TELEMETRY UPTIME<"), "{svg}");
        assert!(svg.contains(">GPU IDLE<"), "{svg}");
        assert!(svg.contains("GPU utilization gauge"), "{svg}");
        assert!(
            svg.contains("stroke-dasharray=\"0.1 4\" stroke-linecap=\"round\""),
            "rows must be tied to their values by dotted leaders:\n{svg}"
        );
    }

    #[test]
    fn receipt_respects_lower_bound_energy_and_explicit_co2_opt_in() {
        let mut model = fixture_model("98101", 2);
        if let Some(summary) = model.stats_output.inner.summary.as_mut() {
            summary.gpu_energy_wh = Some(180.0);
        }
        model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;

        let text_no_co2 = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(text_no_co2.contains("HPC-COMPOSE · RUN RECEIPT"));
        assert!(text_no_co2.contains("≥ 180.0 Wh"), "{text_no_co2}");
        assert!(
            !text_no_co2.contains("EST. CO2"),
            "CO2 must be omitted unless explicitly opted in"
        );

        let with_co2 = ReceiptOptions {
            co2_g_per_kwh: Some(400.0),
            ..ReceiptOptions::default()
        };
        let text_co2 = render_receipt_text(&model, &with_co2);
        assert!(text_co2.contains("EST. CO2 (GPU only)"), "{text_co2}");
        assert!(text_co2.contains("≥ 72 g @ 400 g/kWh"), "{text_co2}");
        assert!(text_co2.contains("GPU TIME"), "{text_co2}");
        assert!(text_co2.contains("2 GPUs × 1m = 0.03 GPU-h"), "{text_co2}");

        let svg = render_receipt_svg(&model, &with_co2);
        assert!(svg.starts_with("<svg "));
        assert!(svg.contains("role=\"img\""));
        assert!(svg.contains("SHA256 "));
        assert!(svg.contains("EST. CO2 (GPU only)"));
        assert!(svg.contains("≥ 72 g @ 400 g/kWh"));
        let stripped = svg.replace("http://www.w3.org/2000/svg", "");
        assert!(!stripped.contains("http://") && !stripped.contains("https://"));
    }

    #[test]
    fn receipt_names_a_telemetry_gap_in_words_and_marks_totals_as_lower_bounds() {
        let mut model = fixture_model("98103", 1);
        {
            let summary = model
                .stats_output
                .inner
                .summary
                .as_mut()
                .expect("fixture summary");
            summary.gpu_energy_wh = Some(2.97);
            summary.idle_gpu_seconds = Some(46.0);
            summary.uncovered_seconds = 29.0;
        }
        model.sampling.telemetry_uptime_pct = Some(71.25);
        model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;
        model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text(&model, &options);
            assert!(text.contains("71.2%"), "{text}");
            assert!(
                text.contains("29s not measured · totals are lower bounds"),
                "{text}"
            );
            assert!(text.contains("≥ 2.97 Wh"), "{text}");
            assert!(text.contains("≥ 46s"), "{text}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(
                svg.contains("29s not measured · totals are lower bounds"),
                "{svg}"
            );
            assert!(svg.contains("≥ 2.97 Wh"), "{svg}");
            assert!(svg.contains("≥ 46s"), "{svg}");
        }
    }

    #[test]
    fn receipt_states_no_totals_when_the_allocation_was_only_partly_observed() {
        let mut model = fixture_model("98104", 1);
        model.totals_evidence.gpu_energy = AllocationEvidence::PartialNodeScope;
        model.totals_evidence.idle_gpu = AllocationEvidence::PartialNodeScope;

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text(&model, &options);
            assert!(
                text.contains("partial node coverage · totals not stated"),
                "{text}"
            );
            assert!(text.contains("— (partial scope)"), "{text}");
            assert!(!text.contains("lower bounds"), "{text}");
            assert!(!text.contains('≥'), "{text}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(
                svg.contains("partial node coverage · totals not stated"),
                "{svg}"
            );
        }
    }

    #[test]
    fn receipt_splits_gpu_idle_into_total_and_declared_expected_part() {
        let mut model = fixture_model("98105", 1);
        model
            .stats_output
            .inner
            .summary
            .as_mut()
            .expect("fixture summary")
            .idle_gpu_seconds = Some(45.0);
        let undeclared = render_receipt_text(&model, &SUMMARY);
        {
            let phases = model
                .stats_output
                .inner
                .phases
                .as_mut()
                .expect("fixture phases");
            phases.source = PhaseSourceKind::Declared;
            phases.conservation.declared_idle_gpu_seconds_total = Some(37.0);
        }

        let text = render_receipt_text(&model, &SUMMARY);
        assert!(text.contains("45s (37s planned · 8s unplanned)"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains(">45s (37s planned · 8s unplanned)<"), "{svg}");

        model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
        let lower_bound = render_receipt_text(&model, &SUMMARY);
        assert!(
            lower_bound.contains("≥ 45s (37s planned · 8s unplanned)"),
            "{lower_bound}"
        );

        // The planned part never exceeds the total it is a part of.
        if let Some(phases) = model.stats_output.inner.phases.as_mut() {
            phases.conservation.declared_idle_gpu_seconds_total = Some(90.0);
        }
        let capped = render_receipt_text(&model, &SUMMARY);
        assert!(
            capped.contains("≥ 45s (45s planned · 0s unplanned)"),
            "{capped}"
        );

        assert!(
            !undeclared.contains("planned"),
            "a run without declared idle keeps the plain total:\n{undeclared}"
        );
    }

    #[test]
    fn summary_receipt_omits_details_and_shows_findings_only_when_they_warn() {
        let mut model = fixture_model("98106", 1);
        model.diagnostics.clear();

        let text = render_receipt_text(&model, &SUMMARY);
        let offsets = heading_offsets(
            &text,
            &["WHAT RAN", "WHAT IT COST", "HOW MUCH WAS MEASURED"],
        );
        assert!(offsets.is_sorted(), "{text}");
        for absent in [
            "REQUESTED vs USED",
            "DETAILS",
            "GPU UTIL",
            "PEAK VRAM",
            "PEAK POWER",
            "APP METRICS",
            "No telemetry anomalies",
        ] {
            assert!(
                !text.contains(absent),
                "summary must omit {absent}:\n{text}"
            );
        }
        assert!(text.contains("EVIDENCE HASH"), "{text}");
        assert!(
            text.contains("replay: hpc-compose stats --archive-root"),
            "{text}"
        );
        assert_box_lines_keep_width(&text);

        // CLI-31: CPU-only runs display booked CPU core-hours (never whole-node cores).
        let mut cpu_model = fixture_model("98109", 0);
        cpu_model.cpu_only_job = true;
        cpu_model.requested_cpus = Some(4);
        cpu_model.wall_seconds = Some(3600.0);
        if let Some(sampler) = cpu_model.stats_output.inner.sampler.as_mut()
            && let Some(cpu) = sampler.cpu.as_mut()
        {
            cpu.summary.total_core_count = Some(32);
        }
        let cpu_text = render_receipt_text(&cpu_model, &SUMMARY);
        assert!(cpu_text.contains("CPU TIME"), "{cpu_text}");
        assert!(cpu_text.contains("4 CPUs"), "{cpu_text}");
        assert!(!cpu_text.contains("32 CPUs"), "{cpu_text}");
        assert!(cpu_text.contains("core-h"), "{cpu_text}");
        assert_box_lines_keep_width(&cpu_text);

        let svg = render_receipt_svg(&model, &SUMMARY);
        for absent in [
            ">REQUESTED vs USED<",
            ">DETAILS<",
            "GPU utilization gauge",
            "No telemetry anomalies",
        ] {
            assert!(!svg.contains(absent), "summary must omit {absent}:\n{svg}");
        }
        assert!(svg.contains("SHA256 "), "{svg}");
        assert!(
            svg.contains("font-size=\"19\" font-weight=\"700\""),
            "summary values are set in large bold type:\n{svg}"
        );
        assert!(
            svg.contains("stroke-dasharray=\"0.1 6\" stroke-linecap=\"round\""),
            "summary rows keep their dotted leaders:\n{svg}"
        );

        let full = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(full.contains("✓ No telemetry anomalies detected"), "{full}");

        model.diagnostics.push(warn_finding("Slow GPU start"));
        let text = render_receipt_text(&model, &SUMMARY);
        assert!(text.contains("▲ Slow GPU start"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains("▲ Slow GPU start"), "{svg}");
    }

    #[test]
    fn receipt_of_a_run_without_telemetry_says_nothing_was_measured() {
        let mut model = fixture_model("98109", 1);
        model.stats_output.inner.sampler = None;
        model.metrics_enabled = true;
        model.sampling.sample_count = 0;
        model.sampling.telemetry_uptime_pct = Some(0.0);
        model.supports_allocation_conclusions = false;
        model.diagnostics.clear();
        {
            let summary = model
                .stats_output
                .inner
                .summary
                .as_mut()
                .expect("fixture summary");
            summary.gpu_energy_wh = None;
            summary.idle_gpu_seconds = None;
            summary.uncovered_seconds = 60.0;
        }

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text(&model, &options);
            // Unified RunHealth (VIS-1): 0% telemetry NEVER gets green ✓ on receipt.
            assert!(
                text.contains("▲ COMPLETED"),
                "an unmeasured run must warn rather than show green ✓:\n{text}"
            );
            assert!(text.contains("▲ COMPLETED · not measured"), "{text}");
            assert!(!text.contains("✓ COMPLETED"), "{text}");
            assert!(
                text.contains("no telemetry recorded for this run"),
                "{text}"
            );
            assert!(
                !text.contains("0.0%") && !text.contains("not observed"),
                "a sampler that never ran has no uptime to state:\n{text}"
            );
            assert!(text.contains("WALL TIME"), "{text}");
            assert!(!text.contains("SAMPLING"), "{text}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(svg.contains("▲ COMPLETED · not measured"), "{svg}");
            assert!(
                svg.contains(">no telemetry recorded for this run<"),
                "{svg}"
            );
        }

        // When metrics were off (`metrics_enabled: false`), say so plainly (`ANA-28`).
        model.metrics_enabled = false;
        let off_text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(
            off_text.contains("metrics were off for this run"),
            "{off_text}"
        );
    }

    #[test]
    fn service_stopped_on_purpose_is_shown_as_stopped_not_failed_or_succeeded() {
        let mut model = fixture_model("98110", 1);
        {
            // A `complete_on` companion killed with SIGTERM, and a service
            // that never started.
            let lanes = &mut model.service_lanes;
            lanes[0].service = "vllm".to_string();
            lanes[0].status = ServiceLaneStatus::Stopped;
            lanes[0].exit_code = Some(143);
            lanes[1].service = "idle-sidecar".to_string();
            lanes[1].status = ServiceLaneStatus::NotStarted;
            lanes[1].exit_code = None;
        }

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text(&model, &options);
            let line = |name: &str| {
                text.lines()
                    .find(|line| line.contains(name))
                    .unwrap_or_else(|| panic!("no line for {name}:\n{text}"))
            };
            let stopped = line("vllm");
            assert!(stopped.contains("■ vllm"), "{stopped}");
            assert!(stopped.contains("stopped · "), "{stopped}");
            assert!(
                !stopped.contains('✗') && !stopped.contains('✓') && !stopped.contains("exit 143"),
                "an intentional stop is neither a failure nor a success: {stopped}"
            );
            let never = line("idle-sidecar");
            assert!(never.contains("○ idle-sidecar"), "{never}");
            assert!(never.contains("not started"), "{never}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            let palette = &design_tokens().palettes.light;
            for glyph in ["■", "○"] {
                let drawn = svg
                    .lines()
                    .find(|line| line.contains(&format!(">{glyph}</text>")))
                    .unwrap_or_else(|| panic!("no {glyph} mark:\n{svg}"));
                assert!(
                    !drawn.contains(palette.attention.healthy.label.as_str())
                        && !drawn.contains(palette.attention.action_required.label.as_str()),
                    "a neutral mark is neither green nor red: {drawn}"
                );
            }
        }
    }

    #[test]
    fn receipt_lists_failed_services_first_and_counts_those_it_leaves_out() {
        let mut model = fixture_model("98111", 1);
        let template = model.service_lanes[0].clone();
        model.service_lanes = (1..=10)
            .map(|index| ReportServiceLane {
                service: format!("svc-{index:02}"),
                status: if index >= 9 {
                    ServiceLaneStatus::Failed
                } else {
                    ServiceLaneStatus::Exited
                },
                exit_code: Some(if index >= 9 { 137 } else { 0 }),
                ..template.clone()
            })
            .collect();

        let text = render_receipt_text(&model, &SUMMARY);
        assert!(
            text.contains("✗ svc-09") && text.contains("✗ svc-10"),
            "{text}"
        );
        assert!(
            text.find("✗ svc-10") < text.find("✓ svc-01"),
            "failed services lead the list:\n{text}"
        );
        assert!(text.contains("+2 more"), "{text}");
        assert!(
            !text.contains("failed)"),
            "no hidden service failed:\n{text}"
        );
        assert_box_lines_keep_width(&text);
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains(">+2 more<"), "{svg}");

        for lane in &mut model.service_lanes {
            lane.status = ServiceLaneStatus::Failed;
            lane.exit_code = Some(1);
        }
        let text = render_receipt_text(&model, &SUMMARY);
        assert!(text.contains("+2 more (2 failed)"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains(">+2 more (2 failed)<"), "{svg}");

        model.service_lanes.truncate(MAX_SERVICE_LINES);
        let text = render_receipt_text(&model, &SUMMARY);
        assert!(!text.contains(" more"), "{text}");
    }

    #[test]
    fn gpu_idle_is_stated_in_gpu_time_when_the_run_had_several_gpus() {
        let idle_row = |gpus: usize| {
            let mut model = fixture_model("98112", gpus);
            model
                .stats_output
                .inner
                .summary
                .as_mut()
                .expect("fixture summary")
                .idle_gpu_seconds = Some(180.0);
            model.totals_evidence.idle_gpu = AllocationEvidence::Complete;
            let phases = model
                .stats_output
                .inner
                .phases
                .as_mut()
                .expect("fixture phases");
            phases.source = PhaseSourceKind::Declared;
            phases.conservation.declared_idle_gpu_seconds_total = Some(148.0);
            render_receipt_text(&model, &SUMMARY)
        };
        let one_gpu = idle_row(1);
        let one_gpu_line = one_gpu
            .lines()
            .find(|line| line.contains("GPU IDLE"))
            .expect("GPU IDLE row");
        assert!(
            one_gpu_line.contains("3m (2m 28s planned · 32s unplanned)"),
            "{one_gpu_line}"
        );
        let four_gpus = idle_row(4);
        let four_gpus_line = four_gpus
            .lines()
            .find(|line| line.contains("GPU IDLE"))
            .expect("GPU IDLE row");
        assert!(
            four_gpus_line.contains("3 GPU-min")
                && four_gpus.contains("2 GPU-min planned · 32 GPU-s unplanned"),
            "GPU-seconds of several GPUs are not wall time and must not truncate:\n{four_gpus}"
        );
    }

    #[test]
    fn windowed_receipt_states_the_window_on_a_line_of_its_own() {
        let mut model = fixture_model("98113", 1);
        let run_time = model.run_time_label.clone();
        let window = "+01:00:50–+02:02:40 (1h 01m)";
        model.analysis_window_unix = Some((model.t0_unix + 50, model.t0_unix + 160));
        model.run_time_label = format!("{run_time}{WINDOW_LABEL_SEPARATOR}{window}");

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text(&model, &options);
            let lines: Vec<&str> = text.lines().collect();
            let at = lines
                .iter()
                .position(|line| line.contains(&format!("window {window}")))
                .unwrap_or_else(|| panic!("no window line:\n{text}"));
            assert!(lines[at - 1].contains(run_time.as_str()), "{text}");
            assert!(!text.contains("win…"), "{text}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(svg.contains(&format!(">window {window}</text>")), "{svg}");
            assert!(svg.contains(&format!(">{run_time}</text>")), "{svg}");
        }
    }

    #[test]
    fn receipt_without_samples_does_not_claim_that_no_anomalies_were_found() {
        let mut model = fixture_model("98114", 1);
        model.diagnostics.clear();
        let checked = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(
            checked.contains("✓ No telemetry anomalies detected"),
            "{checked}"
        );

        // The sampler started but left no samples to check.
        model.sampling.sample_count = 0;
        let text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(!text.contains("No telemetry anomalies"), "{text}");
        assert!(
            text.contains("· Not enough telemetry to check for anomalies"),
            "{text}"
        );
        let svg = render_receipt_svg(&model, &ReceiptOptions::default());
        let line = svg
            .lines()
            .find(|line| line.contains("Not enough telemetry to check"))
            .unwrap_or_else(|| panic!("no findings line:\n{svg}"));
        assert!(
            !line.contains(
                design_tokens()
                    .palettes
                    .light
                    .attention
                    .healthy
                    .label
                    .as_str()
            ),
            "an unchecked run is not drawn in the all-clear colour: {line}"
        );
    }

    #[test]
    fn caution_verdict_always_comes_with_the_sentence_that_explains_it() {
        let mut model = fixture_model("98115", 1);
        model.diagnostics.clear();
        model.totals_evidence.gpu_energy = AllocationEvidence::Complete;
        model.totals_evidence.idle_gpu = AllocationEvidence::Complete;
        model.sampling.telemetry_uptime_pct = Some(100.0);
        // Coverage was degraded somewhere in the run, but the totals shown are
        // complete: nothing on the receipt would explain a caution.
        model.supports_allocation_conclusions = false;
        let text = render_receipt_text(&model, &SUMMARY);
        assert!(text.contains("✓ COMPLETED"), "{text}");
        assert!(!text.contains('▲'), "{text}");

        // Low uptime with complete evidence is a caution, and is explained.
        model.sampling.telemetry_uptime_pct = Some(90.0);
        model
            .stats_output
            .inner
            .summary
            .as_mut()
            .expect("fixture summary")
            .uncovered_seconds = 12.0;
        let text = render_receipt_text(&model, &SUMMARY);
        assert!(text.contains("▲ COMPLETED"), "{text}");
        assert!(text.contains("12s not measured"), "{text}");
        assert!(!text.contains("lower bounds"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains(">12s not measured<"), "{svg}");
    }

    #[test]
    fn ascii_receipt_draws_no_box_characters_and_keeps_every_line_the_same_width() {
        let mut model = fixture_model("98116", 1);
        model.sampling.telemetry_uptime_pct = Some(80.0);
        model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;
        model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
        model.display_name = format!("a-title-{}", "longer-".repeat(10));

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text_in(&model, &options, ReceiptCharset::Ascii);
            assert!(text.is_ascii(), "{text}");
            assert!(text.contains("| HPC-COMPOSE, RUN RECEIPT"), "{text}");
            assert!(text.contains("! COMPLETED |"), "{text}");
            assert!(text.contains(">= "), "{text}");
            assert!(
                text.contains("~  "),
                "a cut title ends in an ASCII mark:\n{text}"
            );
            let widths: std::collections::BTreeSet<usize> = text.lines().map(str::len).collect();
            assert_eq!(
                widths.into_iter().collect::<Vec<_>>(),
                [TEXT_INNER_WIDTH + 4],
                "{text}"
            );
        }
    }

    #[test]
    fn receipt_enforces_waste_verdict_two_findings_single_round_vram_power_cap_and_zero_idle_unknown()
     {
        let mut model = fixture_model("98118", 1);
        // Two findings: show both titles instead of `(+1 more)` (`ANA-16`).
        model.diagnostics = vec![
            PatternFinding {
                id: "gpu_never_used".to_string(),
                severity: PatternSeverity::Warn,
                title: "GPU never used".to_string(),
                short_summary: String::new(),
                summary: String::new(),
                window_rel_s: None,
                evidence: Vec::new(),
            },
            warn_finding("Telemetry gaps"),
        ];
        // Time-weighted p95 from summary beats unweighted percentiles (`ANA-12`).
        if let Some(summary) = model.stats_output.inner.summary.as_mut() {
            if let Some(util) = summary.gpu_util_pct.as_mut() {
                util.p95 = Some(99.0);
            }
            summary.idle_gpu_seconds = Some(0.0);
            summary.uncovered_seconds = 36.0;
        }
        model.percentiles.gpu_p95 = Some(98.2);
        // Single-step MiB -> GiB: 21042 MiB = 20.5488 GiB -> 20.5 GiB (not 20.6, `ANA-12`).
        model.percentiles.vram_used_peak_mib = Some(21_042.0);
        model.percentiles.vram_used_peak_gib = Some(20.55);
        model.percentiles.vram_total_mib = Some(24_564.0);
        // Transient power overshoot at cap (`ANA-28`).
        model.percentiles.power_peak = Some(451.0);
        model.percentiles.power_limit_w = Some(450.0);
        // Partial coverage + 0s idle -> "unknown (only 40% measured)" (`ANA-28`).
        model.sampling.telemetry_uptime_pct = Some(40.0);
        model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;

        let text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(text.contains("▲ COMPLETED"), "{text}");
        assert!(text.contains("▲ COMPLETED · GPU never used"), "{text}");
        assert!(!text.contains("✓ COMPLETED"), "{text}");
        assert!(text.contains("▲ GPU never used"), "{text}");
        assert!(text.contains("▲ Telemetry gaps"), "{text}");
        assert!(!text.contains("(+1 more)"), "{text}");
        assert!(text.contains("99.0% p95"), "{text}");
        assert!(text.contains("20.5 / 24.0 GiB"), "{text}");
        assert!(text.contains("450 W (at the 450 W cap)"), "{text}");
        assert!(text.contains("unknown (only 40% measured)"), "{text}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &ReceiptOptions::default());
        assert!(svg.contains("▲ GPU never used"), "{svg}");
        assert!(svg.contains("▲ Telemetry gaps"), "{svg}");
        assert!(!svg.contains("(+1 more)"), "{svg}");
        assert!(svg.contains("20.5 / 24.0 GiB"), "{svg}");
        assert!(svg.contains("450 W (at the 450 W cap)"), "{svg}");
        assert!(svg.contains("unknown (only 40% measured)"), "{svg}");
    }

    #[test]
    fn receipt_strips_bidirectional_controls_from_recorded_names() {
        let mut model = fixture_model("98117", 1);
        model.display_name = "run-\u{202E}live\u{202C}-\u{2066}x\u{2069}\u{200F}".to_string();
        model.service_lanes[0].service = "svc\u{202E}cvs".to_string();
        let is_bidi = |c: char| matches!(c, '\u{061C}' | '\u{200E}' | '\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}');

        let text = render_receipt_text(&model, &SUMMARY);
        assert!(!text.chars().any(is_bidi), "{text:?}");
        assert!(text.contains("run-live-x"), "{text}");
        assert!(text.contains("svccvs"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(!svg.chars().any(is_bidi), "{svg:?}");
    }

    #[test]
    fn transparent_backdrop_drops_only_the_canvas_panel() {
        let model = fixture_model("98107", 1);
        let is_backdrop = |line: &&str| line.starts_with("  <rect width=\"460\"");
        for layout in [ReceiptLayout::Full, ReceiptLayout::Summary] {
            let tinted = render_receipt_svg(
                &model,
                &ReceiptOptions {
                    layout,
                    ..ReceiptOptions::default()
                },
            );
            let transparent = render_receipt_svg(
                &model,
                &ReceiptOptions {
                    layout,
                    backdrop: ReceiptBackdrop::Transparent,
                    ..ReceiptOptions::default()
                },
            );
            assert_eq!(tinted.lines().filter(is_backdrop).count(), 1, "{tinted}");
            let without_backdrop: String = tinted
                .lines()
                .filter(|line| !is_backdrop(line))
                .flat_map(|line| [line, "\n"])
                .collect();
            assert_eq!(without_backdrop, transparent);
            assert!(transparent.contains("fill=\"#FCFBF8\""), "{transparent}");
        }
    }

    #[test]
    fn receipt_preserves_job_id_on_long_titles_unicode_and_strips_xml_controls() {
        let mut model = fixture_model("98102", 1);
        model.display_name =
            "very-long-experiment-title-exceeding-fifty-display-columns-\u{0000}\u{001b}[31m日本語"
                .to_string();
        model.stats_output.inner.scheduler.state =
            "SUPER_LONG_CUSTOM_SCHEDULER_STATE_NAME_OVERFLOW".to_string();
        if let Some(hf) = model.stats_output.inner.host_facts.as_mut() {
            hf.node_count = Some(0);
        }
        if let Some(summary) = model.stats_output.inner.summary.as_mut()
            && let Some(gpu) = summary.gpu_util_pct.as_mut()
        {
            gpu.mean = Some(f64::NAN);
        }
        if let Some(lane) = model.service_lanes.first_mut() {
            lane.service = format!("a-service-name-{}", "far-longer-".repeat(12));
        }

        for options in [ReceiptOptions::default(), SUMMARY] {
            let text = render_receipt_text(&model, &options);
            assert!(
                text.contains("job #98102"),
                "long display_name must never truncate job id:\n{text}"
            );
            assert!(
                text.contains("1 node"),
                "node_count=0 must fall back to expected_nodes.max(1):\n{text}"
            );
            assert!(
                !text.chars().any(|c| c != '\n' && c.is_control()),
                "text receipt must strip control chars:\n{text:?}"
            );
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(
                !svg.chars().any(|c| c != '\n' && c.is_control()),
                "SVG receipt must strip XML-illegal control characters"
            );
            assert!(
                !svg.contains("NaN"),
                "non-finite GPU util must not emit NaN geometry:\n{svg}"
            );
            assert!(svg.contains(">job #98102<"), "{svg}");
            let drawn_line = |prefix: &str| {
                svg.lines()
                    .find(|line| line.starts_with("  <text") && line.contains(prefix))
                    .unwrap_or_else(|| panic!("no text line with {prefix:?}:\n{svg}"))
            };
            let title = drawn_line(">very-long-experiment-");
            assert!(
                title.contains("…</text>") && !title.contains("columns-"),
                "a long title is cut to leave room for the job id: {title}"
            );
            let service = drawn_line(">a-service-name-");
            assert!(
                service.contains("…</text>"),
                "a long service name is cut before it reaches its value: {service}"
            );
        }
    }

    #[test]
    fn svg_rows_shrink_their_type_to_keep_label_and_value_on_one_line() {
        let model = fixture_model("98108", 1);
        let options = ReceiptOptions {
            co2_g_per_kwh: Some(400.0),
            ..SUMMARY
        };
        let svg = render_receipt_svg(&model, &options);
        let co2_label = svg
            .lines()
            .find(|line| line.contains(">EST. CO2 (GPU only)<"))
            .expect("CO2 row");
        let size: f64 = co2_label
            .split("font-size=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .and_then(|raw| raw.parse().ok())
            .expect("font size");
        let value_columns = svg
            .lines()
            .find(|line| line.contains("g/kWh<"))
            .and_then(|line| line.split('>').nth(1))
            .and_then(|rest| rest.split('<').next())
            .map(UnicodeWidthStr::width)
            .expect("CO2 value");
        let row_width =
            ("EST. CO2 (GPU only)".len() + value_columns) as f64 * size * MONO_ADVANCE_EM;
        assert!(
            row_width < SVG_INNER_W,
            "label and value must fit the {SVG_INNER_W}-unit column at {size}px: {row_width}"
        );
        assert!(
            size >= SVG_SCALE_SUMMARY.row_label * MIN_ROW_SHRINK,
            "{size}"
        );
    }

    #[test]
    fn full_receipt_renders_requested_vs_used_and_early_finish_note_for_job_205_while_summary_stays_compact()
     {
        let fixture_root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
        let model = load_single_run_model_from_archive_with_options(
            &fixture_root,
            Some("205"),
            "tests/fixtures/run-receipts",
            false,
        )
        .expect("load job 205");

        let full_text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(full_text.contains("REQUESTED vs USED"), "{full_text}");
        assert!(full_text.contains("TIME"), "{full_text}");
        assert!(full_text.contains("2m 07s of 30m (7%)"), "{full_text}");
        assert!(
            full_text.contains("Ended 27m 53s before the 30m limit"),
            "{full_text}"
        );
        assert!(
            full_text.contains("21.5 of 48.0 GiB peak (45%)"),
            "{full_text}"
        );
        assert!(full_text.contains("20.5 of 24.0 GiB (86%)"), "{full_text}");
        let offsets = heading_offsets(
            &full_text,
            &[
                "WHAT RAN",
                "WHAT IT COST",
                "HOW MUCH WAS MEASURED",
                "REQUESTED vs USED",
                "DETAILS",
            ],
        );
        assert!(offsets.is_sorted(), "{full_text}");
        assert_box_lines_keep_width(&full_text);

        let full_ascii =
            render_receipt_text_in(&model, &ReceiptOptions::default(), ReceiptCharset::Ascii);
        assert!(full_ascii.is_ascii(), "{full_ascii}");
        assert!(full_ascii.contains("REQUESTED vs USED"), "{full_ascii}");
        assert!(full_ascii.contains("2m 07s of 30m (7%)"), "{full_ascii}");
        assert!(
            full_ascii.contains("Ended 27m 53s before the 30m limit"),
            "{full_ascii}"
        );
        assert_box_lines_keep_width(&full_ascii);

        let full_svg = render_receipt_svg(&model, &ReceiptOptions::default());
        assert!(full_svg.contains(">REQUESTED vs USED<"), "{full_svg}");
        assert!(full_svg.contains(">2m 07s of 30m (7%)<"), "{full_svg}");
        assert!(
            full_svg.contains(">Ended 27m 53s before the 30m limit<"),
            "{full_svg}"
        );
        assert!(
            full_svg.contains(">21.5 of 48.0 GiB peak (45%)<"),
            "{full_svg}"
        );
        assert!(full_svg.contains(">20.5 of 24.0 GiB (86%)<"), "{full_svg}");

        // Summary layout stays crisp and omits REQUESTED vs USED.
        let summary_text = render_receipt_text(&model, &SUMMARY);
        assert!(
            !summary_text.contains("REQUESTED vs USED"),
            "{summary_text}"
        );
        assert!(
            !summary_text.contains("Ended 27m 53s before the 30m limit"),
            "{summary_text}"
        );
        let summary_svg = render_receipt_svg(&model, &SUMMARY);
        assert!(
            !summary_svg.contains(">REQUESTED vs USED<"),
            "{summary_svg}"
        );
    }

    #[test]
    fn requested_vs_used_time_note_handles_timeout_running_and_near_limit_runs() {
        let mut model = fixture_model("98120", 1);
        model.requested_walltime_s = Some(1_800);
        model.wall_seconds = Some(1_800.0);
        model.stats_output.inner.scheduler.state = "TIMEOUT".to_string();
        model.stats_output.inner.scheduler.terminal = true;
        model.stats_output.inner.scheduler.failed = true;

        let timeout_text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(timeout_text.contains("30m of 30m (100%)"), "{timeout_text}");
        assert!(
            timeout_text.contains("Hit the time limit"),
            "{timeout_text}"
        );
        assert_box_lines_keep_width(&timeout_text);
        let timeout_svg = render_receipt_svg(&model, &ReceiptOptions::default());
        assert!(
            timeout_svg.contains(">Hit the time limit<"),
            "{timeout_svg}"
        );
        let caution_fill = design_tokens()
            .palettes
            .light
            .attention
            .degraded
            .label
            .as_str();
        let hit_line = timeout_svg
            .lines()
            .find(|line| line.contains(">Hit the time limit<"))
            .expect("timeout note line");
        assert!(hit_line.contains(caution_fill), "{hit_line}");

        // Close to limit (85% used -> > 80%): no early-finish note.
        model.stats_output.inner.scheduler.state = "COMPLETED".to_string();
        model.stats_output.inner.scheduler.failed = false;
        model.wall_seconds = Some(1_530.0);
        let near_text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(near_text.contains("25m 30s of 30m (85%)"), "{near_text}");
        assert!(!near_text.contains("before the"), "{near_text}");
        assert!(!near_text.contains("Hit the time limit"), "{near_text}");

        // Running job: never claims "Ended ... before the ... limit".
        model.stats_output.inner.scheduler.state = "RUNNING".to_string();
        model.stats_output.inner.scheduler.terminal = false;
        model.wall_seconds = Some(120.0);
        let running_text = render_receipt_text(&model, &ReceiptOptions::default());
        assert!(running_text.contains("2m of 30m (7%)"), "{running_text}");
        assert!(!running_text.contains("Ended "), "{running_text}");
    }

    #[test]
    fn render_receipt_markdown_produces_valid_gfm_preserves_lower_bounds_escapes_pipes_and_handles_minimal_runs()
     {
        let fixture_root =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
        let job205 = load_single_run_model_from_archive_with_options(
            &fixture_root,
            Some("205"),
            "tests/fixtures/run-receipts",
            false,
        )
        .expect("load job 205");

        let md = render_receipt_markdown(&job205, ReceiptOptions::default());
        assert!(
            md.starts_with("### Run receipt — bench-phase-eval (Job 205, COMPLETED)\n"),
            "{md}"
        );
        assert!(md.contains("1 node · 1x NVIDIA GeForce RTX 4090"), "{md}");
        assert!(md.contains("bundle `6e9b3824dc570cf2`"), "{md}");
        assert!(md.contains("script `7cbf9118270e114a`"), "{md}");
        for section in [
            "#### What ran",
            "#### What it cost",
            "#### How much was measured",
            "#### Requested vs used",
            "#### Details",
            "#### Application metrics (app-reported)",
        ] {
            assert!(md.contains(section), "missing {section} in:\n{md}");
        }
        assert!(
            md.contains("| Time | 2m 07s of 30m (7%) — Ended 27m 53s before the 30m limit |"),
            "{md}"
        );
        assert!(
            md.contains("| Memory | 21.5 of 48.0 GiB peak (45%) |"),
            "{md}"
        );
        assert!(
            md.contains("| GPU memory | 20.5 of 24.0 GiB (86%) |"),
            "{md}"
        );
        assert!(!md.contains('\u{001b}'), "no raw ANSI escapes:\n{md}");

        // Every GFM table row must start & end with `|` and contain exactly 3 unescaped pipes.
        let count_unescaped_pipes = |line: &str| {
            let mut count = 0usize;
            let mut escaped = false;
            for ch in line.chars() {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '|' {
                    count += 1;
                }
            }
            count
        };
        for line in md.lines().filter(|l| l.starts_with('|')) {
            assert!(line.ends_with('|'), "malformed GFM row: {line}");
            assert_eq!(count_unescaped_pipes(line), 3, "malformed GFM row: {line}");
        }

        // Degraded run preserves ≥ lower bounds and escapes `|` + strips ANSI in names.
        let mut gapped = fixture_model("98121", 1);
        gapped.display_name = "exp-\u{001b}[31mred\u{001b}[0m".to_string();
        gapped.service_lanes[0].service = "svc|pipe".to_string();
        if let Some(summary) = gapped.stats_output.inner.summary.as_mut() {
            summary.gpu_energy_wh = Some(12.3);
            summary.idle_gpu_seconds = Some(20.0);
            summary.uncovered_seconds = 15.0;
        }
        gapped.sampling.telemetry_uptime_pct = Some(75.0);
        gapped.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;
        gapped.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
        let mut custom_metric = job205.app_metrics[0].clone();
        custom_metric.name = "metric|a\u{001b}[32m".to_string();
        custom_metric.unit = Some("tok/s".to_string());
        custom_metric.count = 1;
        custom_metric.last = 42.0;
        gapped.app_metrics.push(custom_metric);
        let gapped_md = render_receipt_markdown(&gapped, ReceiptOptions::default());
        assert!(gapped_md.contains("exp-red (Job 98121"), "{gapped_md}");
        assert!(!gapped_md.contains("\u{001b}"), "{gapped_md}");
        assert!(!gapped_md.contains("[31m"), "{gapped_md}");
        assert!(gapped_md.contains("svc\\|pipe"), "{gapped_md}");
        assert!(gapped_md.contains("metric\\|a"), "{gapped_md}");
        assert!(
            gapped_md.contains("| GPU energy | ≥ 12.3 Wh |"),
            "{gapped_md}"
        );
        assert!(gapped_md.contains("| GPU idle | ≥ 20s |"), "{gapped_md}");
        assert!(
            gapped_md.contains("15s not measured · totals are lower bounds"),
            "{gapped_md}"
        );
        for line in gapped_md.lines().filter(|l| l.starts_with('|')) {
            assert_eq!(count_unescaped_pipes(line), 3, "pipe broke GFM row: {line}");
        }

        // Minimal / empty run (no services, no telemetry, no requested limits, no app metrics).
        let mut minimal = fixture_model("98122", 0);
        minimal.service_lanes.clear();
        minimal.app_metrics.clear();
        minimal.diagnostics.clear();
        minimal.requested_walltime_s = None;
        minimal.requested_memory_mib = None;
        minimal.peak_rss_mib = None;
        minimal.percentiles.vram_used_peak_mib = None;
        minimal.percentiles.vram_used_peak_gib = None;
        minimal.percentiles.vram_total_mib = None;
        minimal.percentiles.vram_total_gib = None;
        minimal.percentiles.power_peak = None;
        minimal.cpu_only_job = true;
        minimal.metrics_enabled = false;
        minimal.sampling.sample_count = 0;
        minimal.sampling.telemetry_uptime_pct = None;
        minimal.stats_output.inner.sampler = None;
        if let Some(summary) = minimal.stats_output.inner.summary.as_mut() {
            summary.gpu_util_pct = None;
            summary.cpu_util_pct = None;
            summary.gpu_energy_wh = None;
            summary.idle_gpu_seconds = None;
            summary.peak_gpu_memory_mib = None;
        }
        let min_md = render_receipt_markdown(&minimal, ReceiptOptions::default());
        assert!(min_md.contains("### Run receipt — "), "{min_md}");
        assert!(!min_md.contains("#### What ran"), "{min_md}");
        assert!(!min_md.contains("#### Requested vs used"), "{min_md}");
        assert!(!min_md.contains("#### Application metrics"), "{min_md}");
        assert!(min_md.contains("#### What it cost"), "{min_md}");
        assert!(min_md.contains("#### How much was measured"), "{min_md}");
        assert!(min_md.contains("metrics were off for this run"), "{min_md}");
    }

    #[test]
    fn receipt_replay_target_handles_placeholder_and_quotes_paths_and_truncates_svg_health_detail()
    {
        // 1. Placeholder archive label maps cleanly to `<dir>` in text and Markdown receipts.
        let mut placeholder = fixture_model("98130", 1);
        placeholder.live = false;
        placeholder.archive_label = super::super::series::ARCHIVE_ROOT_PLACEHOLDER.to_string();
        let placeholder_text =
            render_receipt_text_in(&placeholder, &SUMMARY, ReceiptCharset::Unicode);
        assert!(
            placeholder_text.contains("replay: hpc-compose stats --archive-root <dir>"),
            "{placeholder_text}"
        );
        assert!(
            !placeholder_text.contains(super::super::series::ARCHIVE_ROOT_PLACEHOLDER),
            "{placeholder_text}"
        );
        let placeholder_md = render_receipt_markdown(&placeholder, SUMMARY);
        assert!(
            placeholder_md.contains("`hpc-compose stats --archive-root <dir>`"),
            "{placeholder_md}"
        );

        // 2. Non-placeholder archive labels with whitespace are shell-quoted.
        let mut spaced = fixture_model("98131", 1);
        spaced.live = false;
        spaced.archive_label = "my run".to_string();
        let spaced_text = render_receipt_text_in(&spaced, &SUMMARY, ReceiptCharset::Unicode);
        assert!(
            spaced_text.contains("replay: hpc-compose stats --archive-root 'my run'"),
            "{spaced_text}"
        );
        spaced.archive_label = "my archive/run 1".to_string();
        let spaced_md = render_receipt_markdown(&spaced, SUMMARY);
        assert!(
            spaced_md.contains("`hpc-compose stats --archive-root 'my archive/run 1'`"),
            "{spaced_md}"
        );

        // 3. Overlong SVG health_detail is truncated to fit SVG_INNER_W.
        let mut long_health = fixture_model("98132", 1);
        let long_service = "very-long-service-name-".repeat(8);
        long_health.stats_output.inner.scheduler.state = "FAILED".to_string();
        long_health.stats_output.inner.scheduler.failed = true;
        long_health.stats_output.inner.scheduler.terminal = true;
        long_health.stats_output.inner.first_failure = Some(crate::job::FirstFailure {
            service: long_service.clone(),
            exit_code: 1,
            at_unix: None,
            node: None,
            rank: None,
        });
        let svg = render_receipt_svg(&long_health, &SUMMARY);
        assert!(
            !svg.contains(&long_service),
            "overlong health_detail must be truncated to fit receipt SVG width"
        );
        assert!(
            svg.contains('…'),
            "truncated health_detail should include ellipsis"
        );
    }

    #[test]
    fn build_receipt_view_running_cpu_hours_memory_mib_caution_notes_and_many_diagnostics() {
        // 1. Running verdict + alloc_tres_map["cpu"] (<0.1 core-h) + MiB memory/VRAM + >=3 diagnostics + wrapped notes.
        let mut model = fixture_model("98140", 1);
        model.stats_output.inner.scheduler.state = "RUNNING".to_string();
        model.stats_output.inner.scheduler.terminal = false;
        model.stats_output.inner.scheduler.failed = false;
        model.wall_seconds = Some(60.0);
        model.requested_walltime_s = Some(60); // wall_s >= req_s -> caution note "Hit the time limit"
        model.requested_cpus = None;
        model.stats_output.inner.steps = vec![crate::job::StepStats {
            step_id: "98140.0".to_string(),
            ntasks: "1".to_string(),
            ave_cpu: String::new(),
            ave_rss: String::new(),
            max_rss: String::new(),
            alloc_tres: String::new(),
            tres_usage_in_ave: String::new(),
            alloc_tres_map: std::collections::BTreeMap::from([(
                "cpu".to_string(),
                "2".to_string(),
            )]),
            usage_tres_in_ave_map: std::collections::BTreeMap::new(),
            gpu_count: None,
            gpu_util: None,
            gpu_mem: None,
        }];
        model.peak_rss_mib = Some(512);
        model.requested_memory_mib = Some(1000);
        model.percentiles.vram_used_peak_mib = Some(256.0);
        model.percentiles.vram_total_mib = Some(512.0);
        model.bundle_sha256sums_digest = Some("abcdef0123456789".repeat(4));
        model.sampling.nominal_dt_s = 30;
        model.sampling.sample_count = 2;
        model.diagnostics = vec![
            PatternFinding {
                id: "crit_1".to_string(),
                severity: PatternSeverity::Critical,
                title: "GPU memory exhaustion".to_string(),
                short_summary: String::new(),
                summary: String::new(),
                window_rel_s: None,
                evidence: Vec::new(),
            },
            warn_finding("Startup idle stretch"),
            PatternFinding {
                id: "info_1".to_string(),
                severity: PatternSeverity::Info,
                title: "Short checkpoint pause".to_string(),
                short_summary: String::new(),
                summary: String::new(),
                window_rel_s: None,
                evidence: Vec::new(),
            },
            warn_finding("Second idle warning"),
        ];

        let view = build_receipt_view(&model, Some(300.0));
        assert_eq!(view.verdict, ReceiptVerdict::Running);
        assert!(
            view.cost_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::CpuTime
                    && r.value.contains("2 CPUs")
                    && r.value.contains("0.033 core-h")),
            "{:?}",
            view.cost_rows
        );
        assert!(
            view.requested_vs_used_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::Time
                    && r.note_caution
                    && r.note.as_deref() == Some("Hit the time limit")),
            "{:?}",
            view.requested_vs_used_rows
        );
        assert!(
            view.requested_vs_used_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::Memory
                    && r.value == "512 of 1000 MiB peak (51%)"),
            "{:?}",
            view.requested_vs_used_rows
        );
        assert!(
            view.requested_vs_used_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::GpuMemory
                    && r.value == "256 of 512 MiB (50%)"),
            "{:?}",
            view.requested_vs_used_rows
        );
        assert_eq!(
            view.findings_lines,
            vec![
                "✗ GPU memory exhaustion".to_string(),
                "▲ Startup idle stretch (+2 more)".to_string(),
            ]
        );

        // Full layout SVG and text (Unicode + ASCII) for Running verdict + wrapped sampling note.
        let full_opts = ReceiptOptions {
            co2_g_per_kwh: Some(300.0),
            layout: ReceiptLayout::Full,
            backdrop: ReceiptBackdrop::Tinted,
        };
        let svg = render_receipt_svg(&model, &full_opts);
        assert!(svg.contains("◐ RUNNING"), "{svg}");
        assert!(svg.contains("Hit the time limit"), "{svg}");
        assert!(svg.contains("every 30s"), "{svg}");

        let text_uni = render_receipt_text_in(&model, &full_opts, ReceiptCharset::Unicode);
        assert_box_lines_keep_width(&text_uni);
        assert!(text_uni.contains("◐ RUNNING"), "{text_uni}");
        assert!(text_uni.contains("BUNDLE SHA-256"), "{text_uni}");
        assert!(text_uni.contains("Hit the time limit"), "{text_uni}");

        let text_ascii = render_receipt_text_in(&model, &full_opts, ReceiptCharset::Ascii);
        assert_box_lines_keep_width(&text_ascii);
        assert!(text_ascii.contains("~ RUNNING"), "{text_ascii}");

        // 2. alloc_tres_map["cpu"] >= 0.1 core-h and accounting.summary.allocated_cpu_hours (<0.1 and >=0.1).
        model.wall_seconds = Some(1800.0); // 2 CPUs * 0.5h = 1.00 core-h
        let view_ge = build_receipt_view(&model, None);
        assert!(
            view_ge
                .cost_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::CpuTime && r.value.contains("1.00 core-h")),
            "{:?}",
            view_ge.cost_rows
        );

        model.stats_output.inner.steps.clear();
        model.stats_output.inner.accounting = Some(crate::job::AccountingSnapshot {
            available: true,
            reason: None,
            source: "sacct".to_string(),
            summary: Some(crate::job::AccountingSummary {
                allocated_cpu_hours: Some(0.045),
                total_cpu_hours: None,
                allocated_gpu_hours: None,
                allocated_memory_byte_seconds: None,
                max_rss_bytes: None,
                memory_basis: "none".to_string(),
            }),
            rows: Vec::new(),
        });
        let view_acc_small = build_receipt_view(&model, None);
        assert!(
            view_acc_small
                .cost_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::CpuTime && r.value == "0.045 core-h"),
            "{:?}",
            view_acc_small.cost_rows
        );

        model.stats_output.inner.accounting = Some(crate::job::AccountingSnapshot {
            available: true,
            reason: None,
            source: "sacct".to_string(),
            summary: Some(crate::job::AccountingSummary {
                allocated_cpu_hours: Some(4.25),
                total_cpu_hours: None,
                allocated_gpu_hours: None,
                allocated_memory_byte_seconds: None,
                max_rss_bytes: None,
                memory_basis: "none".to_string(),
            }),
            rows: Vec::new(),
        });
        let view_acc_big = build_receipt_view(&model, None);
        assert!(
            view_acc_big
                .cost_rows
                .iter()
                .any(|r| r.label == ReceiptMetricLabel::CpuTime && r.value == "4.25 core-h"),
            "{:?}",
            view_acc_big.cost_rows
        );
    }

    #[test]
    fn receipt_helpers_wrap_note_escape_xml_ascii_clean_and_markdown_labels() {
        // 1. wrap_note_lines: empty, width 0, multi-word, single overlong word.
        assert!(wrap_note_lines("", 20).is_empty());
        assert!(wrap_note_lines("   \t\n ", 20).is_empty());
        assert!(wrap_note_lines("hello world", 0).is_empty());
        assert_eq!(
            wrap_note_lines("one two three four", 9),
            vec!["one two", "three", "four"]
        );
        assert_eq!(
            wrap_note_lines("supercalifragilistic end", 8),
            vec!["supercalifragilistic", "end"]
        );

        // 2. escape_xml_inline: XML entities, whitespace normalization, control/bidi/noncharacter stripping.
        assert_eq!(
            escape_xml_inline("a & b < c > \"d\" 'e'\t\n\r\u{202E}\u{0007}\u{FFFE}\u{FFFF}"),
            "a &amp; b &lt; c &gt; &quot;d&quot; &#39;e&#39;   "
        );

        // 3. TextBox::clean in Unicode vs ASCII (covering ◐, ●, ■, ○, ×, ≥, ·, –, —).
        let uni = TextBox {
            charset: ReceiptCharset::Unicode,
        };
        let ascii = TextBox {
            charset: ReceiptCharset::Ascii,
        };
        let glyphs = "✓ ✗ ▲ ◐ ● ■ ○ × ≥ 1 · 2 – 3 — 4";
        assert_eq!(uni.clean(glyphs), glyphs);
        assert_eq!(ascii.clean(glyphs), "+ x ! ~ * # o x >= 1, 2 - 3 - 4");

        // 4. ReceiptMetricLabel mapping & escape_md_cell.
        for (metric, expected_receipt, expected_md) in [
            (ReceiptMetricLabel::WallTime, "WALL TIME", "Wall time"),
            (ReceiptMetricLabel::GpuTime, "GPU TIME", "GPU time"),
            (ReceiptMetricLabel::CpuTime, "CPU TIME", "CPU time"),
            (ReceiptMetricLabel::GpuEnergy, "GPU ENERGY", "GPU energy"),
            (ReceiptMetricLabel::GpuIdle, "GPU IDLE", "GPU idle"),
            (
                ReceiptMetricLabel::EstCo2GpuOnly,
                "EST. CO2 (GPU only)",
                "Est. CO2 (GPU only)",
            ),
            (
                ReceiptMetricLabel::TelemetryUptime,
                "TELEMETRY UPTIME",
                "Telemetry uptime",
            ),
            (ReceiptMetricLabel::Time, "TIME", "Time"),
            (ReceiptMetricLabel::Memory, "MEMORY", "Memory"),
            (ReceiptMetricLabel::GpuMemory, "GPU MEMORY", "GPU memory"),
            (ReceiptMetricLabel::Sampling, "SAMPLING", "Sampling"),
            (ReceiptMetricLabel::GpuUtil, "GPU UTIL", "GPU util"),
            (ReceiptMetricLabel::CpuUtil, "CPU UTIL", "CPU util"),
            (ReceiptMetricLabel::PeakVram, "PEAK VRAM", "Peak VRAM"),
            (ReceiptMetricLabel::PeakPower, "PEAK POWER", "Peak power"),
        ] {
            assert_eq!(metric.receipt_label(), expected_receipt);
            assert_eq!(metric.markdown_label(), expected_md);
        }
        assert_eq!(escape_md_cell(r"a\b|c<d"), r"a\\b\|c&lt;d");

        // 5. render_receipt_markdown full layout with window, bundle, script, sampling note, and notes on rows.
        let mut md_model = fixture_model("98141", 1);
        md_model.analysis_window_unix = Some((1000, 1060));
        md_model.run_time_label = format!(
            "2025-12-07 · 09:33–09:34 UTC{}00:10–00:50",
            super::super::series::WINDOW_LABEL_SEPARATOR
        );
        md_model.bundle_sha256sums_digest = Some("1234567890abcdef".repeat(4));
        md_model.requested_walltime_s = Some(600);
        md_model.job_wall_seconds = Some(60.0);
        md_model.sampling.nominal_dt_s = 30;
        md_model.sampling.sample_count = 2;
        let md = render_receipt_markdown(
            &md_model,
            ReceiptOptions {
                co2_g_per_kwh: Some(250.0),
                layout: ReceiptLayout::Full,
                backdrop: ReceiptBackdrop::Tinted,
            },
        );
        assert!(md.contains("window 00:10–00:50"), "{md}");
        assert!(md.contains("bundle `1234567890abcdef`"), "{md}");
        assert!(md.contains("| Sampling note |"), "{md}");
        assert!(md.contains("Ended 9m before the 10m limit"), "{md}");
        assert!(md.contains("#### Details"), "{md}");
    }
}
