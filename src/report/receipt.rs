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
use crate::insight::patterns::PatternSeverity;
use crate::job::{AllocationEvidence, PhaseSourceKind, format_uptime_pct_floor};

use super::series::{
    LANE_NOT_STARTED, ReportServiceLane, SingleRunReportModel, WINDOW_LABEL_SEPARATOR,
    format_duration_short, format_energy_wh,
};
use crate::time_util::format_gpu_time;

const TEXT_INNER_WIDTH: usize = 50;

/// Group heading above the services of the run.
const GROUP_WHAT_RAN: &str = "WHAT RAN";
/// Group heading above wall time, energy and idle time.
const GROUP_WHAT_IT_COST: &str = "WHAT IT COST";
/// Group heading above the telemetry uptime and its gap sentence.
const GROUP_HOW_MUCH_WAS_MEASURED: &str = "HOW MUCH WAS MEASURED";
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

#[derive(Debug, Clone)]
struct ReceiptRow {
    label: String,
    value: String,
}

impl ReceiptRow {
    fn new(label: &str, value: String) -> Self {
        Self {
            label: label.to_string(),
            value,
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
    let (glyph, tone, mut detail) = match lane.status.as_str() {
        "failed" => (
            "✗",
            ServiceTone::Failed,
            match lane.exit_code.filter(|&code| code != 0) {
                Some(code) => format!("exit {code} · {duration}"),
                None => duration,
            },
        ),
        "exited" => ("✓", ServiceTone::Succeeded, duration),
        "stopped" => ("■", ServiceTone::Neutral, format!("stopped · {duration}")),
        LANE_NOT_STARTED => ("○", ServiceTone::Neutral, "not started".to_string()),
        _ => ("●", ServiceTone::Active, duration),
    };
    if lane.restart_count > 0 && lane.status != LANE_NOT_STARTED {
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
    /// `WHAT RAN`.
    services: Vec<ReceiptServiceLine>,
    /// Services beyond [`MAX_SERVICE_LINES`], counted instead of listed.
    services_overflow: Option<ReceiptNote>,
    /// `WHAT IT COST`.
    cost_rows: Vec<ReceiptRow>,
    /// `HOW MUCH WAS MEASURED`.
    measured_rows: Vec<ReceiptRow>,
    measured_note: Option<ReceiptNote>,
    /// `DETAILS` (full layout only).
    detail_rows: Vec<ReceiptRow>,
    gpu_util_mean_pct: Option<f64>,
    gpu_util_p95_pct: Option<f64>,
    app_metrics: Vec<ReceiptAppMetricLine>,
    findings_headline: String,
    findings_tone: FindingsTone,
    dataset_short: String,
    bundle_short: Option<String>,
    tool_version: String,
}

fn build_receipt_view(model: &SingleRunReportModel, co2_g_per_kwh: Option<f64>) -> ReceiptView {
    let snapshot = &model.stats_output.inner;
    let summary = snapshot.summary.as_ref();
    let state_raw = snapshot.scheduler.state.trim();
    let status_upper = if state_raw.is_empty() {
        "UNKNOWN".to_string()
    } else {
        state_raw.to_ascii_uppercase()
    };
    let has_critical_or_warn = model.diagnostics.iter().any(|d| {
        matches!(
            d.severity,
            PatternSeverity::Warn | PatternSeverity::Critical
        )
    });
    // A run whose sampler left nothing (metrics were off) has no uptime to
    // state: zero percent would read as a sampler that failed, and there are
    // no totals for the verdict to qualify.
    let sampler_ran = snapshot.sampler.is_some() || model.sampling.sample_count > 0;
    let uptime_pct = model
        .sampling
        .telemetry_uptime_pct
        .filter(|pct| sampler_ran && pct.is_finite());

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
    let gpu_count = if !gpu_facts.is_empty() {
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
    let is_failed = |lane: &ReportServiceLane| lane.status == "failed";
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
        "WALL TIME",
        model
            .wall_seconds
            .map(format_duration_short)
            .unwrap_or_else(|| "—".to_string()),
    ));

    let energy_wh = summary
        .and_then(|s| s.gpu_energy_wh)
        .filter(|v| v.is_finite());
    if let Some(wh) = energy_wh {
        let energy_str = match model.totals_evidence.gpu_energy {
            AllocationEvidence::Complete => format_energy_wh(wh),
            AllocationEvidence::LowerBound => format!("≥ {}", format_energy_wh(wh)),
            AllocationEvidence::PartialNodeScope => "— (partial scope)".to_string(),
        };
        cost_rows.push(ReceiptRow::new("GPU ENERGY", energy_str));
    }

    // Idle time the run declared as expected (`expect_idle` phases such as a
    // model load), so the total is not read as waste.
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
        let expected = declared_idle_s
            .map(|declared| format!(" · {} expected", idle_amount(declared.min(idle_s))))
            .unwrap_or_default();
        let idle_str = match model.totals_evidence.idle_gpu {
            AllocationEvidence::Complete => {
                format!("{}{expected}", idle_amount(idle_s))
            }
            AllocationEvidence::LowerBound => {
                format!("≥ {}{expected}", idle_amount(idle_s))
            }
            AllocationEvidence::PartialNodeScope => "— (partial scope)".to_string(),
        };
        cost_rows.push(ReceiptRow::new("GPU IDLE", idle_str));
    }

    if let Some(intensity) = co2_g_per_kwh.filter(|v| v.is_finite() && *v >= 0.0) {
        let co2_str = match (energy_wh, model.totals_evidence.gpu_energy) {
            (Some(wh), AllocationEvidence::Complete) => {
                let grams = (wh / 1000.0) * intensity;
                format!("{} (@ {intensity:.0} g/kWh)", format_co2_grams(grams))
            }
            (Some(wh), AllocationEvidence::LowerBound) => {
                let grams = (wh / 1000.0) * intensity;
                format!("≥ {} (@ {intensity:.0} g/kWh)", format_co2_grams(grams))
            }
            _ => "— (energy unavailable)".to_string(),
        };
        cost_rows.push(ReceiptRow::new("EST. CO2", co2_str));
    }

    // HOW MUCH WAS MEASURED.
    let uncovered_s = summary.map_or(0.0, |s| s.uncovered_seconds).max(0.0);
    let uptime_str = match uptime_pct {
        Some(pct) => format!("{:.1}%", format_uptime_pct_floor(pct, uncovered_s)),
        None => "—".to_string(),
    };
    let measured_rows = vec![ReceiptRow::new("TELEMETRY UPTIME", uptime_str)];
    let has_totals = energy_wh.is_some() || idle_gpu_s.is_some();
    let evidence = [
        model.totals_evidence.gpu_energy,
        model.totals_evidence.idle_gpu,
    ];
    let not_observed = || {
        if uncovered_s >= 0.5 {
            format!("{} not observed", format_duration_short(uncovered_s))
        } else {
            "telemetry had gaps".to_string()
        }
    };
    // The sentence and the `▲` verdict come from this one decision, so the
    // verdict never appears without the line that explains it.
    let measured_note = if sampler_ran && evidence.contains(&AllocationEvidence::PartialNodeScope) {
        Some(ReceiptNote {
            text: if has_totals {
                "allocation partly observed · totals not stated".to_string()
            } else {
                "allocation partly observed".to_string()
            },
            caution: true,
        })
    } else if sampler_ran && evidence.contains(&AllocationEvidence::LowerBound) {
        Some(ReceiptNote {
            text: if has_totals {
                format!("{} · totals are lower bounds", not_observed())
            } else {
                not_observed()
            },
            caution: true,
        })
    } else if uptime_pct.is_some_and(|pct| pct < 95.0) {
        Some(ReceiptNote {
            text: not_observed(),
            caution: true,
        })
    } else if uptime_pct.is_none() {
        Some(ReceiptNote {
            text: "no telemetry recorded for this run".to_string(),
            caution: false,
        })
    } else {
        None
    };
    let verdict = if snapshot.scheduler.failed {
        ReceiptVerdict::Failed
    } else if !snapshot.scheduler.terminal {
        ReceiptVerdict::Running
    } else if measured_note.as_ref().is_some_and(|note| note.caution) {
        ReceiptVerdict::Partial
    } else {
        ReceiptVerdict::Completed
    };

    // DETAILS.
    let mut detail_rows = Vec::new();
    if uptime_pct.is_some() {
        detail_rows.push(ReceiptRow::new(
            "SAMPLING",
            format!("every {}s", model.sampling.nominal_dt_s),
        ));
    }
    let gpu_mean = summary
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite());
    let gpu_p95 = model
        .percentiles
        .gpu_p95
        .or_else(|| {
            summary
                .and_then(|s| s.gpu_util_pct.as_ref())
                .and_then(|u| u.p95)
        })
        .filter(|v| v.is_finite());
    if gpu_mean.is_some() || gpu_p95.is_some() {
        let mean_s = gpu_mean.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        let p95_s = gpu_p95.map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        detail_rows.push(ReceiptRow::new(
            "GPU UTIL",
            format!("{mean_s} mean · {p95_s} p95"),
        ));
    } else if let Some(cpu_mean) = summary
        .and_then(|s| s.cpu_util_pct.as_ref())
        .and_then(|u| u.mean)
        .filter(|v| v.is_finite())
    {
        let p95_s = model
            .percentiles
            .cpu_p95
            .filter(|v| v.is_finite())
            .map_or_else(|| "—".to_string(), |v| format!("{v:.1}%"));
        detail_rows.push(ReceiptRow::new(
            "CPU UTIL",
            format!("{cpu_mean:.1}% mean · {p95_s} p95"),
        ));
    }

    if let Some(used_gib) = model
        .percentiles
        .vram_used_peak_gib
        .filter(|v| v.is_finite())
    {
        let vram_str = match model.percentiles.vram_total_gib.filter(|v| v.is_finite()) {
            Some(total_gib) if total_gib > 0.0 => {
                format!("{used_gib:.1} / {total_gib:.1} GiB")
            }
            _ => format!("{used_gib:.1} GiB"),
        };
        detail_rows.push(ReceiptRow::new("PEAK VRAM", vram_str));
    }

    if let Some(power_peak) = model.percentiles.power_peak.filter(|v| v.is_finite()) {
        let power_str = match model.percentiles.power_limit_w.filter(|v| v.is_finite()) {
            Some(limit) if limit > 0.0 => format!("{power_peak:.0} / {limit:.0} W"),
            _ => format!("{power_peak:.0} W"),
        };
        detail_rows.push(ReceiptRow::new("PEAK POWER", power_str));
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

    let findings_tone = if has_critical_or_warn {
        FindingsTone::Warn
    } else if model.diagnostics.is_empty() && model.sampling.sample_count == 0 {
        FindingsTone::Unchecked
    } else {
        FindingsTone::Clear
    };
    let findings_headline = if findings_tone == FindingsTone::Unchecked {
        "· Not enough telemetry to check for anomalies".to_string()
    } else if model.diagnostics.is_empty() {
        "✓ No telemetry anomalies detected".to_string()
    } else {
        let top = &model.diagnostics[0];
        let glyph = match top.severity {
            PatternSeverity::Critical => "✗",
            PatternSeverity::Warn => "▲",
            PatternSeverity::Info => "·",
        };
        if model.diagnostics.len() == 1 {
            format!("{glyph} {}", top.title)
        } else {
            format!(
                "{glyph} {} (+{} more)",
                top.title,
                model.diagnostics.len() - 1
            )
        }
    };

    let dataset_short = short_hex(&model.dataset_sha256, 16);
    let bundle_short = model
        .bundle_sha256sums_digest
        .as_deref()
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
        services,
        services_overflow,
        cost_rows,
        measured_rows,
        measured_note,
        detail_rows,
        gpu_util_mean_pct: gpu_mean,
        gpu_util_p95_pct: gpu_p95,
        app_metrics,
        findings_headline,
        findings_tone,
        dataset_short,
        bundle_short,
        tool_version: model.tool_version.clone(),
    }
}

fn short_hex(hex: &str, max_chars: usize) -> String {
    hex.chars().take(max_chars).collect()
}

fn format_co2_grams(grams: f64) -> String {
    if grams >= 1000.0 {
        format!("{:.2} kg CO2", grams / 1000.0)
    } else if grams >= 10.0 {
        format!("{grams:.0} g CO2")
    } else {
        format!("{grams:.1} g CO2")
    }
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

/// Bidirectional formatting characters, which can make recorded text (a
/// service or job name) display in a different order than it is stored.
fn is_bidi_control(ch: char) -> bool {
    matches!(
        ch,
        '\u{061C}' | '\u{200E}' | '\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}'
    )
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
        text_box.kv_line(&mut out, &row.label, &row.value);
    }

    text_box.divider(&mut out);
    text_box.line(&mut out, GROUP_HOW_MUCH_WAS_MEASURED);
    for row in &view.measured_rows {
        text_box.kv_line(&mut out, &row.label, &row.value);
    }
    if let Some(note) = &view.measured_note {
        text_box.note_line(&mut out, &note.text);
    }

    if full {
        if !view.detail_rows.is_empty() {
            text_box.divider(&mut out);
            text_box.line(&mut out, GROUP_DETAILS);
            for row in &view.detail_rows {
                text_box.kv_line(&mut out, &row.label, &row.value);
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
        text_box.line(&mut out, &view.findings_headline);
    }

    text_box.divider(&mut out);
    text_box.kv_line(&mut out, "DATASET SHA-256", &view.dataset_short);
    if let Some(bundle) = &view.bundle_short {
        text_box.kv_line(&mut out, "BUNDLE SHA-256", bundle);
    }
    text_box.kv_line(
        &mut out,
        "REPRODUCIBLE OFFLINE",
        &format!("v{}", view.tool_version),
    );
    text_box.bottom(&mut out);
    out
}

fn escape_xml(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            '\t' | '\n' | '\r' => out.push(' '),
            c if c.is_control() || is_bidi_control(c) || matches!(c, '\u{FFFE}' | '\u{FFFF}') => {}
            _ => out.push(ch),
        }
    }
    out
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

/// Appends one text element; `content` is escaped here.
fn push_text(out: &mut String, x: f64, y: f64, style: &TextStyle<'_>, content: &str) {
    let _ = write!(out, "  <text x=\"{x:.1}\" y=\"{y:.1}\"");
    match style.anchor {
        TextAnchor::Start => {}
        TextAnchor::Middle => out.push_str(" text-anchor=\"middle\""),
        TextAnchor::End => out.push_str(" text-anchor=\"end\""),
    }
    let _ = write!(
        out,
        " font-family=\"{}\" font-size=\"{}\"",
        style.family,
        px(style.size)
    );
    if style.weight != 400 {
        let _ = write!(out, " font-weight=\"{}\"", style.weight);
    }
    if style.letter_spacing > 0.0 {
        let _ = write!(out, " letter-spacing=\"{}\"", px(style.letter_spacing));
    }
    let _ = writeln!(
        out,
        " fill=\"{}\">{}</text>",
        style.fill,
        escape_xml(content)
    );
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
                label: &row.label,
                label_fill: &pal.neutrals.text_secondary,
                label_weight: 600,
                value: &row.value,
            });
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

    // Body: the three headline groups, then the details in the full layout.
    let mut body = SvgBody {
        out: String::with_capacity(6144),
        y: hw_y + scale.header_tail - scale.group_tail,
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
    if full {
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
        body.y += scale.finding_lead;
        let finding_fill = match view.findings_tone {
            FindingsTone::Warn => pal.attention.degraded.label.as_str(),
            FindingsTone::Clear => pal.attention.healthy.label.as_str(),
            FindingsTone::Unchecked => pal.neutrals.text_muted.as_str(),
        };
        let finding_budget = (SVG_INNER_W / (scale.finding * SANS_ADVANCE_EM)).floor() as usize;
        let finding_style = TextStyle::new(sans, scale.finding, finding_fill).weight(600);
        push_text(
            &mut body.out,
            SVG_LEFT_X,
            body.y,
            &finding_style,
            &truncate_display_width(&view.findings_headline, finding_budget),
        );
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
        None => format!("reproducible offline · hpc-compose v{}", view.tool_version),
    };
    let foot_style =
        TextStyle::new(sans, scale.foot, &pal.neutrals.text_muted).anchor(TextAnchor::Middle);
    push_text(&mut body.out, center_x, foot_y, &foot_style, &foot_meta);

    let card_h = foot_y + scale.bottom_pad - SVG_CARD_Y;
    let outer_h = SVG_CARD_Y + card_h + 18.0;
    let paper_path = receipt_paper_path(SVG_CARD_X, SVG_CARD_Y, SVG_CARD_W, card_h);

    let mut svg = String::with_capacity(header.len() + body.out.len() + 2048);
    let _ = writeln!(
        svg,
        "<svg xmlns=\"http://www.w3.org/2000/svg\" width=\"{SVG_OUTER_W:.0}\" height=\"{outer_h:.0}\" viewBox=\"0 0 {SVG_OUTER_W:.0} {outer_h:.0}\" role=\"img\" aria-label=\"hpc-compose run receipt for job {}\">",
        escape_xml(&view.job_id)
    );
    let _ = writeln!(
        svg,
        "  <title>hpc-compose Run Receipt — {} (job #{})</title>",
        escape_xml(&view.title),
        escape_xml(&view.job_id)
    );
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::insight::patterns::PatternFinding;
    use crate::report::series::load_single_run_model_from_archive_with_options;
    use crate::report::test_fixtures::{FixtureRun, write_tracked_job};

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
        assert!(text_no_co2.contains("≥ 180 Wh"), "{text_no_co2}");
        assert!(
            !text_no_co2.contains("EST. CO2"),
            "CO2 must be omitted unless explicitly opted in"
        );

        let with_co2 = ReceiptOptions {
            co2_g_per_kwh: Some(400.0),
            ..ReceiptOptions::default()
        };
        let text_co2 = render_receipt_text(&model, &with_co2);
        assert!(text_co2.contains("EST. CO2"), "{text_co2}");
        assert!(text_co2.contains("≥ 72 g CO2 (@ 400 g/kWh)"), "{text_co2}");

        let svg = render_receipt_svg(&model, &with_co2);
        assert!(svg.starts_with("<svg "));
        assert!(svg.contains("role=\"img\""));
        assert!(svg.contains("SHA256 "));
        assert!(svg.contains("≥ 72 g CO2 (@ 400 g/kWh)"));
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
                text.contains("29s not observed · totals are lower bounds"),
                "{text}"
            );
            assert!(text.contains("≥ 2.97 Wh"), "{text}");
            assert!(text.contains("≥ 46s"), "{text}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(
                svg.contains("29s not observed · totals are lower bounds"),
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
                text.contains("allocation partly observed · totals not stated"),
                "{text}"
            );
            assert!(text.contains("— (partial scope)"), "{text}");
            assert!(!text.contains("lower bounds"), "{text}");
            assert!(!text.contains('≥'), "{text}");
            assert_box_lines_keep_width(&text);

            let svg = render_receipt_svg(&model, &options);
            assert!(
                svg.contains("allocation partly observed · totals not stated"),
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
        assert!(text.contains("45s · 37s expected"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains(">45s · 37s expected<"), "{svg}");

        model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
        let lower_bound = render_receipt_text(&model, &SUMMARY);
        assert!(
            lower_bound.contains("≥ 45s · 37s expected"),
            "{lower_bound}"
        );

        // The expected part never exceeds the total it is a part of.
        if let Some(phases) = model.stats_output.inner.phases.as_mut() {
            phases.conservation.declared_idle_gpu_seconds_total = Some(90.0);
        }
        let capped = render_receipt_text(&model, &SUMMARY);
        assert!(capped.contains("≥ 45s · 45s expected"), "{capped}");

        assert!(
            !undeclared.contains("expected"),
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
        assert!(text.contains("DATASET SHA-256"), "{text}");
        assert!(text.contains("REPRODUCIBLE OFFLINE"), "{text}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &SUMMARY);
        for absent in [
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
            assert!(
                text.contains("✓ COMPLETED"),
                "a finished run without telemetry is not a partial one:\n{text}"
            );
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
            assert!(
                svg.contains(">no telemetry recorded for this run<"),
                "{svg}"
            );
        }
    }

    #[test]
    fn service_stopped_on_purpose_is_shown_as_stopped_not_failed_or_succeeded() {
        let mut model = fixture_model("98110", 1);
        {
            // A `complete_on` companion killed with SIGTERM, and a service
            // that never started.
            let lanes = &mut model.service_lanes;
            lanes[0].service = "vllm".to_string();
            lanes[0].status = "stopped".to_string();
            lanes[0].exit_code = Some(143);
            lanes[1].service = "idle-sidecar".to_string();
            lanes[1].status = LANE_NOT_STARTED.to_string();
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
                status: if index >= 9 { "failed" } else { "exited" }.to_string(),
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
            lane.status = "failed".to_string();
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
                .lines()
                .find(|line| line.contains("GPU IDLE"))
                .expect("GPU IDLE row")
                .to_string()
        };
        let one_gpu = idle_row(1);
        assert!(one_gpu.contains("3m · 2m 28s expected"), "{one_gpu}");
        let four_gpus = idle_row(4);
        assert!(
            four_gpus.contains("3 GPU-min · 2 GPU-min expected"),
            "GPU-seconds of several GPUs are not wall time: {four_gpus}"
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
        assert!(text.contains("12s not observed"), "{text}");
        assert!(!text.contains("lower bounds"), "{text}");
        let svg = render_receipt_svg(&model, &SUMMARY);
        assert!(svg.contains(">12s not observed<"), "{svg}");
    }

    #[test]
    fn ascii_receipt_draws_no_box_characters_and_keeps_every_line_the_same_width() {
        let mut model = fixture_model("98116", 1);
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
            .find(|line| line.contains(">EST. CO2<"))
            .expect("CO2 row");
        let size: f64 = co2_label
            .split("font-size=\"")
            .nth(1)
            .and_then(|rest| rest.split('"').next())
            .and_then(|raw| raw.parse().ok())
            .expect("font size");
        let value_columns = svg
            .lines()
            .find(|line| line.contains("g/kWh)<"))
            .and_then(|line| line.split('>').nth(1))
            .and_then(|rest| rest.split('<').next())
            .map(UnicodeWidthStr::width)
            .expect("CO2 value");
        let row_width = ("EST. CO2".len() + value_columns) as f64 * size * MONO_ADVANCE_EM;
        assert!(
            row_width < SVG_INNER_W,
            "label and value must fit the {SVG_INNER_W}-unit column at {size}px: {row_width}"
        );
        assert!(
            size >= SVG_SCALE_SUMMARY.row_label * MIN_ROW_SHRINK,
            "{size}"
        );
    }
}
