//! Shared data model, options, and inline text-fitting helpers for run
//! receipts (terminal text, SVG paper card, and Markdown).

use std::fmt::Write as _;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::super::series::{
    ARCHIVE_ROOT_PLACEHOLDER, ReportServiceLane, ServiceLaneStatus, SingleRunReportModel,
    format_duration_short,
};
use super::super::xml::is_bidi_control;

pub(super) const TEXT_INNER_WIDTH: usize = 50;

/// Group heading above the services of the run.
pub(super) const GROUP_WHAT_RAN: &str = "WHAT RAN";
/// Group heading above wall time, energy and idle time.
pub(super) const GROUP_WHAT_IT_COST: &str = "WHAT IT COST";
/// Group heading above the telemetry uptime and its gap sentence.
pub(super) const GROUP_HOW_MUCH_WAS_MEASURED: &str = "HOW MUCH WAS MEASURED";
/// Group heading above requested vs used time, host memory, and GPU memory (full layout only).
pub(super) const GROUP_REQUESTED_VS_USED: &str = "REQUESTED vs USED";
/// Group heading above utilization, memory and power (full layout only).
pub(super) const GROUP_DETAILS: &str = "DETAILS";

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
pub(super) const MAX_SERVICE_LINES: usize = 8;

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(super) enum ReceiptVerdict {
    Completed,
    Failed,
    Running,
    Partial,
}

/// Closed set of metric row labels printed on terminal, SVG, and Markdown receipts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ReceiptMetricLabel {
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
    pub(super) const fn receipt_label(self) -> &'static str {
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

    pub(super) const fn markdown_label(self) -> &'static str {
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
pub(super) struct ReceiptRow {
    pub(super) label: ReceiptMetricLabel,
    pub(super) value: String,
    /// Optional indented sub-line rendered beneath the row when a breakdown
    /// would overflow a single fixed-width receipt row.
    pub(super) note: Option<String>,
    /// Draws `note` in the caution colour on SVG when true (e.g., time limit hit).
    pub(super) note_caution: bool,
}

impl ReceiptRow {
    pub(super) fn new(label: ReceiptMetricLabel, value: String) -> Self {
        Self {
            label,
            value,
            note: None,
            note_caution: false,
        }
    }

    pub(super) fn with_note(label: ReceiptMetricLabel, value: String, note: String) -> Self {
        Self {
            label,
            value,
            note: Some(note),
            note_caution: false,
        }
    }

    pub(super) fn with_caution_note(
        label: ReceiptMetricLabel,
        value: String,
        note: String,
    ) -> Self {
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
pub(super) enum ServiceTone {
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
pub(super) struct ReceiptServiceLine {
    pub(super) glyph: &'static str,
    pub(super) name: String,
    pub(super) detail: String,
    pub(super) tone: ServiceTone,
}

/// One `WHAT RAN` line from the lane status the timeline computed, so a
/// service that was stopped on purpose (a `complete_on` companion killed with
/// a signal) is not read as failed from its exit code.
pub(super) fn service_line(lane: &ReportServiceLane) -> ReceiptServiceLine {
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
pub(super) enum FindingsTone {
    /// Telemetry was checked and nothing worse than a note was found.
    Clear,
    /// A finding is a warning or worse.
    Warn,
    /// There were no samples to check.
    Unchecked,
}

#[derive(Debug, Clone)]
pub(super) struct ReceiptAppMetricLine {
    pub(super) name: String,
    pub(super) value: String,
}

/// One sentence under the telemetry uptime that says in words what the
/// number leaves out.
#[derive(Debug, Clone)]
pub(super) struct ReceiptNote {
    pub(super) text: String,
    /// The note qualifies the totals (a gap or a partly observed allocation)
    /// and is drawn in the caution colour.
    pub(super) caution: bool,
}

#[derive(Debug, Clone)]
pub(super) struct ReceiptView {
    pub(super) title: String,
    pub(super) job_id: String,
    pub(super) run_time_label: String,
    /// The analysis window (`--window`), on its own line under the run time.
    pub(super) window_line: Option<String>,
    pub(super) hardware_line: String,
    pub(super) verdict: ReceiptVerdict,
    pub(super) status_label: String,
    /// Optional unified health detail line when `RunHealth::short_reason` adds
    /// context beyond `status_label` (e.g. `COMPLETED · not measured`,
    /// `COMPLETED · partly measured (71%)`, `COMPLETED · GPU never used`,
    /// `FAILED · client exit 1`).
    pub(super) health_detail: Option<String>,
    /// `WHAT RAN`.
    pub(super) services: Vec<ReceiptServiceLine>,
    /// Services beyond [`MAX_SERVICE_LINES`], counted instead of listed.
    pub(super) services_overflow: Option<ReceiptNote>,
    /// `WHAT IT COST`.
    pub(super) cost_rows: Vec<ReceiptRow>,
    /// `HOW MUCH WAS MEASURED`.
    pub(super) measured_rows: Vec<ReceiptRow>,
    pub(super) measured_note: Option<ReceiptNote>,
    /// Sampling-adequacy caution when sampling was too coarse for the run.
    pub(super) sampling_note: Option<ReceiptNote>,
    /// `REQUESTED vs USED` (full layout only).
    pub(super) requested_vs_used_rows: Vec<ReceiptRow>,
    /// `DETAILS` (full layout only).
    pub(super) detail_rows: Vec<ReceiptRow>,
    pub(super) gpu_util_mean_pct: Option<f64>,
    pub(super) gpu_util_p95_pct: Option<f64>,
    pub(super) app_metrics: Vec<ReceiptAppMetricLine>,
    /// Up to two finding headline lines.
    pub(super) findings_lines: Vec<String>,
    pub(super) findings_tone: FindingsTone,
    pub(super) dataset_short: String,
    pub(super) bundle_short: Option<String>,
    pub(super) script_short: Option<String>,
    pub(super) tool_version: String,
}

pub(super) fn short_hex(hex: &str, max_chars: usize) -> String {
    hex.chars().take(max_chars).collect()
}

pub(super) fn format_co2_grams(grams: f64) -> String {
    if grams >= 1000.0 {
        format!("{:.2} kg", grams / 1000.0)
    } else if grams >= 10.0 {
        format!("{grams:.0} g")
    } else {
        format!("{grams:.1} g")
    }
}

pub(super) fn wrap_note_lines(text: &str, max_width: usize) -> Vec<String> {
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

pub(super) fn format_compact_float(value: f64) -> String {
    let abs = value.abs();
    if abs >= 100.0 {
        format!("{value:.1}")
    } else if abs >= 10.0 || abs == 0.0 {
        format!("{value:.2}")
    } else {
        format!("{value:.3}")
    }
}

pub(super) fn sanitize_inline(text: &str) -> String {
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

pub(super) fn truncate_chars(text: &str, max_chars: usize) -> String {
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

pub(super) fn truncate_display_width(text: &str, max_width: usize) -> String {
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

pub(super) fn format_replay_target(model: &SingleRunReportModel) -> String {
    if model.live
        || model.archive_label == ARCHIVE_ROOT_PLACEHOLDER
        || model.archive_label.trim().is_empty()
    {
        "<dir>".to_string()
    } else {
        crate::shell_quote::quote_if_needed_for_display(&model.archive_label)
    }
}
