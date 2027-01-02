//! Shared deterministic Rust SVG figure writer powering both CLI `--svg`
//! figure export and the offline HTML report's `"Export Paper Figure (SVG)"`
//! and `@media print` output (single code path for paper figures and artifact).

use std::fmt::Write as _;

use crate::design_tokens::{DesignTokens, ThemePalette, design_tokens};
use crate::domain::middle_ellipsis;
use crate::insight::run_telemetry::{
    AlignedTick, CoverageWindow, RunHealthTone, SamplingAdequacyTier,
};
use crate::job::{AllocationEvidence, format_uptime_pct_floor};

use super::comparison::{
    AggregateSummaryKind, CROWDED_RUN_COUNT, ComparisonReportModel, GroupMeanSeries,
    MIN_RUNS_PER_LEVEL_FOR_CI, MetricAggregate, OverlayMetricKind, RunInclusionStatus, fixed,
};
use super::series::{
    ReportPhaseBand, ReportServiceLane, ServiceLaneStatus, SingleRunReportModel, TotalsEvidence,
    format_duration_short, format_energy_wh, merge_outage_windows, run_health_for_model,
    sampling_adequacy_for_model,
};
use super::xml::{XmlWriter, escape_xml_text as xml_escape};

const SVG_WIDTH: f64 = 720.0;
const PAD_LEFT: f64 = 62.0;
const PAD_RIGHT: f64 = 24.0;
const PLOT_W: f64 = SVG_WIDTH - PAD_LEFT - PAD_RIGHT;

/// Computes clean round-number axis ticks using `{1, 2, 2.5, 5} * 10^n` steps.
pub(crate) fn nice_ticks(max_val: f64, target_steps: usize) -> (f64, Vec<f64>) {
    let steps = target_steps.max(2) as f64;
    let raw_max = if max_val.is_finite() && max_val > 0.0 {
        max_val
    } else {
        1.0
    };
    let rough = raw_max / steps;
    let exp = rough.log10().floor();
    let mag = 10.0_f64.powf(exp);
    let norm = rough / mag;
    let step = if norm <= 1.0 {
        1.0 * mag
    } else if norm <= 2.0 {
        2.0 * mag
    } else if norm <= 2.5 {
        2.5 * mag
    } else if norm <= 5.0 {
        5.0 * mag
    } else {
        10.0 * mag
    };
    let ceil = (raw_max / step).ceil().max(1.0) * step;
    let mut ticks = Vec::new();
    let mut v = 0.0;
    while v <= ceil + step * 1e-6 && ticks.len() < 12 {
        ticks.push(if v.abs() < 1e-9 { 0.0 } else { v });
        v += step;
    }
    (ceil, ticks)
}

/// Horizontal mapping of a single-run figure's time axis: where the plot
/// starts (after the label column), how wide it is, and the seconds it spans.
#[derive(Debug, Clone, Copy)]
struct TimeScale {
    left: f64,
    width: f64,
    span_s: f64,
}

impl TimeScale {
    /// A plot from `left` to the right padding of the figure.
    fn from_left(left: f64, span_s: f64) -> Self {
        Self {
            left,
            width: SVG_WIDTH - PAD_RIGHT - left,
            span_s,
        }
    }

    fn x(self, rel_s: f64) -> f64 {
        self.left + self.width * (rel_s / self.span_s).clamp(0.0, 1.0)
    }

    fn right(self) -> f64 {
        self.left + self.width
    }
}

/// Advance of one character of the 11 px monospace label font.
const MONO_CHAR_W: f64 = 6.6;
/// Widest service name the label column grows to; a longer name keeps its
/// start and its end around an ellipsis.
const SERVICE_LABEL_MAX_W: f64 = 110.0;
/// Space between a label and the plot, plus the left margin of the figure.
const LABEL_GUTTER: f64 = 14.0;
/// Vertical distance between two panels (holds the title of the lower one).
const PANEL_GAP: f64 = 30.0;

/// Longest service label, in characters, that fits [`SERVICE_LABEL_MAX_W`].
fn service_label_max_chars() -> usize {
    (SERVICE_LABEL_MAX_W / MONO_CHAR_W).floor() as usize
}

/// Left edge of the plot: the label column holds the longest service name up
/// to [`SERVICE_LABEL_MAX_W`], and never less than the y-axis labels need.
fn plot_left(model: &SingleRunReportModel, show_lanes: bool) -> f64 {
    if !show_lanes {
        return PAD_LEFT;
    }
    let longest = model
        .service_lanes
        .iter()
        .map(|lane| lane.service.chars().count())
        .max()
        .unwrap_or(0);
    let label_w = (longest as f64 * MONO_CHAR_W).min(SERVICE_LABEL_MAX_W);
    (label_w + LABEL_GUTTER).max(PAD_LEFT)
}

/// Strips a delimiter-terminated shared prefix (such as `s3-lmeval-` or `s1b-`)
/// from a group of level labels when at least one label exceeds `budget` chars,
/// returning the shortened labels and the stripped prefix (if any).
fn shorten_level_labels(labels: &[&str], budget: usize) -> (Vec<String>, Option<String>) {
    if labels.len() < 2 || labels.iter().all(|l| l.chars().count() <= budget) {
        return (labels.iter().map(|s| (*s).to_string()).collect(), None);
    }
    let first = labels[0];
    let mut common_bytes = first.len();
    for label in &labels[1..] {
        common_bytes = first
            .char_indices()
            .zip(label.char_indices())
            .take_while(|((_, a), (_, b))| a == b)
            .last()
            .map_or(0, |((idx, ch), _)| idx + ch.len_utf8())
            .min(common_bytes);
    }
    let prefix_candidate = &first[..common_bytes];
    let cut = prefix_candidate
        .rfind(['-', '_', '/', ':', '.'])
        .map(|pos| pos + 1)
        .unwrap_or(0);
    if cut >= 2 && labels.iter().all(|l| l.len() > cut) {
        let prefix = first[..cut].to_string();
        let shortened = labels.iter().map(|l| l[cut..].to_string()).collect();
        return (shortened, Some(prefix));
    }
    (labels.iter().map(|s| (*s).to_string()).collect(), None)
}

/// Computes whether the comparison strip-plot x-axis needs angled labels and
/// compact `n=k` formatting for `groups` inside `panel_w`, plus the bottom
/// footer height below the baseline.
fn level_panel_axis_layout(
    groups: &[LevelGroup<'_>],
    panel_w: f64,
) -> (Vec<String>, Option<String>, bool, bool, f64) {
    let column_w = panel_w / groups.len().max(1) as f64;
    let horiz_budget = ((column_w - 4.0) / MONO_CHAR_W).floor().max(0.0) as usize;
    let raw: Vec<&str> = groups.iter().map(|g| g.label.as_str()).collect();
    let (short_labels, stripped_prefix) = shorten_level_labels(&raw, horiz_budget);
    let angled = groups.len() >= 4
        || short_labels
            .iter()
            .any(|l| l.chars().count() > horiz_budget.max(4));
    let compact_n = column_w < 44.0;
    let footer_h = if angled { 98.0 } else { 56.0 };
    (short_labels, stripped_prefix, angled, compact_n, footer_h)
}

/// The longest of a phase's labels that fits `max_chars`: name with duration
/// and energy, name with duration, or the name alone (cut if even that is
/// too long).
#[cfg(test)]
fn phase_label(band: &ReportPhaseBand, max_chars: usize) -> String {
    scoped_phase_label(band, &band.name, EnergyScope::Total, max_chars)
}

/// How a phase total may be stated: as a total, as a lower bound (the phase
/// has stretches without telemetry), or as what the observed GPUs used (the
/// allocation never reported as a whole).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EnergyScope {
    Total,
    LowerBound,
    ObservedGpus,
}

/// Display name of a phase: the built-in phases read as plain stages, a
/// startup that never completed says so. Declared phases keep their name.
fn phase_display_name(name: &str, startup_incomplete: bool) -> &str {
    match name {
        "queue" => "Queue",
        "boot_to_ready" if startup_incomplete => "Startup (never all ready)",
        "boot_to_ready" => "Startup",
        "active_run" => "Workload",
        "teardown" => "Teardown",
        "unobserved_tail" => "Unobserved tail",
        other => other,
    }
}

/// [`EnergyScope`] of one phase band of `model`.
fn phase_energy_scope(model: &SingleRunReportModel, band: &ReportPhaseBand) -> EnergyScope {
    // A run with gaps but every node reporting is a lower bound, not a part.
    let some_nodes_only = !model.supports_allocation_conclusions
        && model.sampling.observed_nodes > 0
        && model.sampling.observed_nodes < model.expected_nodes;
    if model.totals_evidence.gpu_energy == AllocationEvidence::PartialNodeScope || some_nodes_only {
        return EnergyScope::ObservedGpus;
    }
    let bounded = model
        .stats_output
        .inner
        .phases
        .as_ref()
        .and_then(|phases| {
            phases
                .phases
                .iter()
                .find(|row| row.track == band.track && row.name == band.name)
        })
        .is_some_and(|row| row.uncovered_seconds > 0.0 || row.degraded_coverage);
    if bounded {
        EnergyScope::LowerBound
    } else {
        EnergyScope::Total
    }
}

/// The longest of a phase's labels that fits `max_chars`, with the phase
/// shown as `name` and its energy stated by `scope`.
fn scoped_phase_label(
    band: &ReportPhaseBand,
    name: &str,
    scope: EnergyScope,
    max_chars: usize,
) -> String {
    let name = if band.overrun {
        format!("▲ {name}")
    } else {
        name.to_string()
    };
    let duration = format_duration_short(band.duration_seconds);
    let with_duration = format!("{name} · {duration}");
    let with_energy = band.gpu_energy_wh.map(|wh| match scope {
        EnergyScope::Total => format!("{with_duration} · {}", format_energy_wh(wh)),
        EnergyScope::LowerBound => format!("{with_duration} · ≥{}", format_energy_wh(wh)),
        EnergyScope::ObservedGpus => {
            format!("{with_duration} · {} observed GPUs", format_energy_wh(wh))
        }
    });
    with_energy
        .into_iter()
        .chain([with_duration])
        .find(|label| label.chars().count() <= max_chars)
        .unwrap_or_else(|| truncate_label(&name, max_chars))
}

/// How the figure words one allocation-wide total of an evidence class.
fn evidence_phrase(class: AllocationEvidence) -> &'static str {
    match class {
        AllocationEvidence::Complete => "complete (no gaps)",
        AllocationEvidence::LowerBound => "lower bound",
        AllocationEvidence::PartialNodeScope => "not stated (partial node coverage)",
    }
}

/// States the evidence class of the two allocation-wide totals of a run.
fn evidence_caption(evidence: TotalsEvidence) -> String {
    if evidence.gpu_energy != evidence.idle_gpu {
        return format!(
            "GPU energy: {} · idle GPU time: {}",
            evidence_phrase(evidence.gpu_energy),
            evidence_phrase(evidence.idle_gpu)
        );
    }
    match evidence.gpu_energy {
        AllocationEvidence::Complete => "GPU energy and idle GPU time: complete (no gaps)",
        AllocationEvidence::LowerBound => "GPU energy and idle GPU time: lower bounds",
        AllocationEvidence::PartialNodeScope => {
            "GPU energy and idle GPU time: not stated (partial node coverage)"
        }
    }
    .to_string()
}

/// Caption of the single-run figure: when the run happened and how far its
/// totals are supported, then what the sampler could and could not resolve.
fn figure_caption(model: &SingleRunReportModel, max_chars: usize) -> Vec<String> {
    let has_totals = model
        .stats_output
        .inner
        .summary
        .as_ref()
        .is_some_and(|summary| {
            summary.gpu_energy_wh.is_some() || summary.idle_gpu_seconds.is_some()
        });
    let first = if has_totals {
        format!(
            "{} · {}",
            model.run_time_label,
            evidence_caption(model.totals_evidence)
        )
    } else {
        model.run_time_label.clone()
    };
    let adequacy = sampling_adequacy_for_model(model);
    let coarse = (adequacy.tier == SamplingAdequacyTier::Coarse)
        .then_some(adequacy.warning)
        .flatten();
    std::iter::once(first)
        .chain(sampling_caption(model))
        .chain(coarse)
        .flat_map(|text| wrap_words(&text, max_chars, 2))
        .collect()
}

/// Renders a deterministic, standalone, publication-grade vector SVG figure
/// for a single run: phases and service lanes above GPU %, VRAM, power and
/// CPU panels on one time axis, with a GPU-state track that marks where
/// telemetry was missing or partial.
#[must_use]
pub(crate) fn render_single_run_svg(model: &SingleRunReportModel, cli_command: &str) -> String {
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let span_s = (model.t_end_unix.saturating_sub(model.t0_unix) as f64).max(1.0);
    let show_lanes = model.service_lanes.len() >= 2;
    let scale = TimeScale::from_left(plot_left(model, show_lanes), span_s);
    let left = scale.left;
    let text_max_chars = (scale.width / PLOT_W * SUBTITLE_MAX_CHARS as f64).floor() as usize;

    let summary = model.stats_output.inner.summary.as_ref();
    let unobserved_s = summary.map_or(0.0, |s| s.uncovered_seconds);
    let null = tokens.typography.null_placeholder.as_str();
    let cov_pct = summary
        .and_then(|s| s.coverage_ratio)
        .map(|r| format!("{:.1}%", format_uptime_pct_floor(r * 100.0, unobserved_s)))
        .unwrap_or_else(|| null.to_string());
    let evidence = model.totals_evidence;
    let health = run_health_for_model(model);
    let energy_text = match (summary.and_then(|s| s.gpu_energy_wh), evidence.gpu_energy) {
        (None, _) => null.to_string(),
        (Some(_), AllocationEvidence::PartialNodeScope) => {
            evidence_phrase(AllocationEvidence::PartialNodeScope).to_string()
        }
        (Some(wh), AllocationEvidence::LowerBound) => format!(
            "{}{}",
            tokens.telemetry_glyphs.lower_bound_prefix.unicode,
            format_energy_opt(Some(wh))
        ),
        (Some(wh), AllocationEvidence::Complete) => format_energy_opt(Some(wh)),
    };
    let state_raw = model.stats_output.inner.scheduler.state.as_str();
    let state_known = !state_raw.is_empty() && !state_raw.eq_ignore_ascii_case("unknown");

    let has_secondary_track = model.phase_bands.iter().any(|b| b.track != "main");
    let startup_incomplete = model
        .service_lanes
        .iter()
        .any(|lane| lane.readiness_probe == Some(true) && lane.ready_rel_s.is_none());
    let subtitle_lines = wrap_words(&model.verdict_sentence, text_max_chars, 2);
    let header_h = 13.0 * subtitle_lines.len().saturating_sub(1) as f64;
    let phase_y = 54.0 + header_h;
    let phase_h = if model.phase_bands.is_empty() {
        0.0
    } else if has_secondary_track {
        32.0
    } else {
        22.0
    };
    let lanes_y = phase_y + if phase_h > 0.0 { phase_h + 12.0 } else { 4.0 };
    let lanes_h = LANE_PITCH * model.service_lanes.len() as f64;
    let gpu_y = if show_lanes {
        lanes_y + lanes_h + 22.0
    } else if phase_h > 0.0 {
        phase_y + phase_h + 16.0
    } else {
        64.0 + header_h
    };
    let gpu_h = 100.0;
    let has_vram = model.ticks.iter().any(|t| t.vram_used_mib.is_some());
    let vram_y = gpu_y + gpu_h + PANEL_GAP;
    let vram_h = 58.0;
    let pwr_y = if has_vram {
        vram_y + vram_h + PANEL_GAP
    } else {
        vram_y
    };
    let pwr_h = 76.0;
    let cpu_y = pwr_y + pwr_h + PANEL_GAP;
    let cpu_h = 58.0;
    let track_y = cpu_y + cpu_h + 16.0;
    let track_h = 8.0;
    let axis_y = track_y + track_h + 16.0;
    let legend_y = axis_y + 34.0;
    let has_gpu_samples = model.ticks.iter().any(|t| {
        t.gpu_util_mean_pct.is_some() || t.gpu_power_total_w.is_some() || t.vram_used_mib.is_some()
    });
    let has_gpu_coverage = model
        .coverage_windows
        .iter()
        .any(|w| w.collector == "gpu" && w.observed_fraction > 0.0);
    let cpu_only = !has_gpu_samples && !has_gpu_coverage;
    // Min..max spread across GPUs behind the mean line; a single GPU (or GPUs
    // in lockstep) has no spread, so it keeps the gradient area instead.
    let has_spread = model.ticks.iter().any(|t| {
        matches!((t.gpu_util_min_pct, t.gpu_util_max_pct), (Some(lo), Some(hi)) if hi - lo > 0.5)
    });
    let legend = single_run_legend(
        pal,
        has_spread,
        !model.partial_telemetry.is_empty() || !model.cpu_telemetry_gaps.partial.is_empty(),
        cpu_only,
        UtilizationShown::of(model),
    );
    let legend_rows = legend_row_count(&legend, scale.width);
    let caption_y = legend_y + 22.0 + LEGEND_ROW_PITCH * (legend_rows - 1) as f64;
    let caption_lines = figure_caption(model, text_max_chars);
    let svg_height = caption_y + 13.0 * caption_lines.len() as f64;

    let title = format!("hpc-compose run {} telemetry & phase figure", model.job_id);
    let desc = format!(
        "{}: telemetry uptime {cov_pct}, GPU energy {energy_text}",
        figure_title(model)
    );
    let job_ids = [model.job_id.as_str()];
    let mut svg = String::with_capacity(24_576);
    write_svg_open(
        &mut svg,
        tokens,
        &SvgDocumentSpec::full_width(
            svg_height,
            &title,
            &desc,
            &job_ids,
            &model.dataset_sha256,
            cli_command,
        ),
    );
    // Hatch patterns and area gradients belong to the single-run figure alone;
    // leaving them out of the comparison figures avoids duplicate `<defs>` IDs
    // when a comparison page embeds both figures.
    let vram_color = tokens
        .comparison_series
        .first()
        .map_or(pal.neutrals.text_primary.as_str(), |s| s.light.as_str());
    let pitch = tokens.hatch.pitch_pt;
    let partial_pitch = pitch * 1.75;
    let _ = writeln!(
        svg,
        r#"  <defs>
    <pattern id="hpc-hatch-unobserved" width="{pitch:.1}" height="{pitch:.1}" patternTransform="rotate({ang})" patternUnits="userSpaceOnUse">
      <rect width="{pitch:.1}" height="{pitch:.1}" fill="{hbg}"/>
      <line x1="{half:.1}" y1="0" x2="{half:.1}" y2="{pitch:.1}" stroke="{hfg}" stroke-width="{hsw:.1}"/>
    </pattern>
    <linearGradient id="hpc-grad-gpu" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="{gpu}" stop-opacity="0.20"/>
      <stop offset="100%" stop-color="{gpu}" stop-opacity="0.01"/>
    </linearGradient>
    <linearGradient id="hpc-grad-pwr" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="{pwr}" stop-opacity="0.18"/>
      <stop offset="100%" stop-color="{pwr}" stop-opacity="0.01"/>
    </linearGradient>
    <pattern id="hpc-hatch-partial" width="{partial_pitch:.1}" height="{partial_pitch:.1}" patternTransform="rotate({ang})" patternUnits="userSpaceOnUse">
      <rect width="{partial_pitch:.1}" height="{partial_pitch:.1}" fill="{card}"/>
      <line x1="{partial_half:.1}" y1="0" x2="{partial_half:.1}" y2="{partial_pitch:.1}" stroke="{hfg}" stroke-width="{partial_hsw:.1}"/>
    </pattern>
    <linearGradient id="hpc-grad-vram" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0%" stop-color="{vram_color}" stop-opacity="0.16"/>
      <stop offset="100%" stop-color="{vram_color}" stop-opacity="0.01"/>
    </linearGradient>
  </defs>"#,
        half = pitch * 0.5,
        partial_half = partial_pitch * 0.5,
        ang = tokens.hatch.angle_deg,
        hbg = pal.telemetry.not_observed_bg,
        hfg = pal.telemetry.not_observed_hatch,
        hsw = tokens.hatch.stroke_width_pt,
        partial_hsw = tokens.hatch.stroke_width_pt * 2.0,
        gpu = pal.telemetry.useful_compute,
        pwr = pal.telemetry.power_energy,
        card = pal.neutrals.surface_card,
    );

    // Line 1: bold title and the unified RunHealth pill (`VIS-1`, `ANA-01`, `ANA-02`).
    let (p_bg, p_fg) = match health.tone {
        RunHealthTone::Failed => (
            pal.attention.action_required.banner_tint.as_str(),
            pal.attention.action_required.label.as_str(),
        ),
        RunHealthTone::Healthy => (
            pal.attention.healthy.banner_tint.as_str(),
            pal.attention.healthy.label.as_str(),
        ),
        RunHealthTone::Warning => (
            pal.attention.degraded.banner_tint.as_str(),
            pal.attention.degraded.label.as_str(),
        ),
        RunHealthTone::Progressing => (
            pal.freshness.auth_required.banner_tint.as_str(),
            pal.freshness.auth_required.banner_label.as_str(),
        ),
    };
    const PILL_CHAR_W: f64 = 6.6;
    const PILL_PAD_W: f64 = 16.0;
    const PILL_MAX_W: f64 = 260.0;
    let pill_max_chars = ((PILL_MAX_W - PILL_PAD_W) / PILL_CHAR_W).round() as usize;
    let pill_label = truncate_label(
        &format!("{} {}", health.glyph, health.short_reason),
        pill_max_chars,
    );
    let pill_w = if state_known {
        (pill_label.chars().count() as f64 * PILL_CHAR_W + PILL_PAD_W).clamp(52.0, PILL_MAX_W)
    } else {
        0.0
    };
    let title_max_chars = ((scale.width - pill_w - 10.0) / TITLE_CHAR_W).floor() as usize;
    let title_str = fitted_figure_title(model, title_max_chars);
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="22" class="title">{title}</text>"#,
        title = xml_escape(&title_str),
    );
    if state_known {
        let pill_x = left + (title_str.chars().count() as f64) * TITLE_CHAR_W + 10.0;
        let _ = writeln!(
            svg,
            r#"  <rect x="{pill_x:.1}" y="9" width="{pill_w:.1}" height="17" rx="8.5" fill="{p_bg}"/>"#,
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="21" text-anchor="middle" class="pill" fill="{p_fg}">{st}</text>"#,
            tx = pill_x + pill_w * 0.5,
            st = xml_escape(&pill_label),
        );
    }

    // Line 2 (and 3): the one-sentence verdict, wrapped at word boundaries.
    for (idx, line) in subtitle_lines.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = 40.0 + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }

    // Continuous neutral phase zebra bands & subtle vertical boundaries across all panels.
    let zebra_top = if phase_h > 0.0 { phase_y } else { gpu_y };
    let zebra_h = (track_y - 4.0) - zebra_top;
    let main_bands: Vec<_> = model
        .phase_bands
        .iter()
        .filter(|b| b.track == "main")
        .collect();
    for (idx, band) in main_bands.iter().enumerate() {
        let x0 = scale.x(band.start_rel_s);
        let x1 = scale.x(band.end_rel_s).max(x0 + 1.0);
        if idx % 2 == 1 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{zebra_top:.1}" width="{w:.1}" height="{zebra_h:.1}" fill="{ink}" fill-opacity="0.028"/>"#,
                w = x1 - x0,
                ink = pal.neutrals.text_primary,
            );
        }
        if idx > 0 {
            let _ = writeln!(
                svg,
                r#"  <line x1="{x0:.1}" y1="{zebra_top:.1}" x2="{x0:.1}" y2="{yb:.1}" stroke="{ink}" stroke-opacity="0.12" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                yb = zebra_top + zebra_h,
                ink = pal.neutrals.text_primary,
            );
        }
    }

    // Panel 1: Neutral Phase Lane (position means phase; colour reserved for status/overrun).
    if phase_h > 0.0 {
        let _ = writeln!(
            svg,
            r#"  <text x="{lx:.1}" y="{ly:.1}" text-anchor="end" class="axis">Phases</text>"#,
            lx = left - 8.0,
            ly = phase_y + 13.0,
        );
        for band in &model.phase_bands {
            let x0 = scale.x(band.start_rel_s);
            let x1 = scale.x(band.end_rel_s).max(x0 + 1.5);
            let w = (x1 - x0).max(1.5);
            if band.track == "main" {
                if band.overrun {
                    let _ = writeln!(
                        svg,
                        r#"  <rect x="{x0:.1}" y="{uy:.1}" width="{w:.1}" height="2.2" rx="1" fill="{c}"/>"#,
                        uy = phase_y + 17.5,
                        c = pal.attention.degraded.fill,
                    );
                }
                if w >= 34.0 {
                    let max_chars = ((w - 8.0) / MONO_CHAR_W).max(1.0) as usize;
                    let lbl_color = if band.overrun {
                        pal.attention.degraded.label.as_str()
                    } else {
                        pal.neutrals.text_primary.as_str()
                    };
                    let _ = writeln!(
                        svg,
                        r#"  <text x="{tx:.1}" y="{ty:.1}" class="phase-lbl" fill="{lbl_color}">{lbl}</text>"#,
                        tx = x0 + 4.0,
                        ty = phase_y + 13.0,
                        lbl = xml_escape(&scoped_phase_label(
                            band,
                            phase_display_name(&band.name, startup_incomplete),
                            phase_energy_scope(model, band),
                            max_chars
                        )),
                    );
                }
            } else {
                let sy = phase_y + 22.0;
                let _ = writeln!(
                    svg,
                    r#"  <rect x="{x0:.1}" y="{sy:.1}" width="{w:.1}" height="6" rx="2" fill="{c}" fill-opacity="0.28" stroke="{c}" stroke-width="0.6"/>"#,
                    c = pal.freshness.auth_required.glyph_fill,
                );
            }
        }
    }

    if show_lanes {
        draw_service_lanes(&mut svg, pal, model, scale, lanes_y);
    }

    let outage_spans = outage_span_tuples(&model.coverage_windows);
    let partial_spans: Vec<(f64, f64)> = model
        .partial_telemetry
        .iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect();

    // Panel 2: GPU Compute Utilization (%) — open horizontal grid, gapped gradient fill.
    let gpu_plot = PlotBox {
        scale,
        y: gpu_y,
        h: gpu_h,
        y_max: 100.0,
    };
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(left, gpu_y, gpu_h),
        &GridSpec {
            title: "GPU %",
            ticks: &[0.0, 50.0, 100.0],
            y_max: 100.0,
            unit: "%",
        },
    );
    // Subtle undeclared idle wash + crisp top callout bar (no heavy 4-sided box).
    let idle_spans = collect_undeclared_idle_spans(model);
    for &(s0, s1) in &idle_spans {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let rw = x1 - x0;
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{gpu_y:.1}" width="{rw:.1}" height="{gpu_h:.1}" fill="{fill}" fill-opacity="0.13"/>"#,
                fill = pal.telemetry.undeclared_idle,
            );
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{gpu_y:.1}" width="{rw:.1}" height="2.2" fill="{fill}"/>"#,
                fill = pal.telemetry.undeclared_idle,
            );
        }
    }
    draw_outage_hatches(&mut svg, pal, &outage_spans, scale, gpu_y, gpu_h, true);
    draw_partial_hatches(&mut svg, pal, &partial_spans, scale, gpu_y, gpu_h);
    if has_spread {
        let band = build_band_path(&model.ticks, scale, gpu_y, gpu_h, 100.0);
        if !band.is_empty() {
            let _ = writeln!(
                svg,
                r#"  <path d="{band}" fill="{c}" fill-opacity="0.16" stroke="none"/>"#,
                c = pal.telemetry.useful_compute,
            );
        }
    } else {
        let gpu_area = build_gapped_area_path(&model.ticks, |t| t.gpu_util_mean_pct, gpu_plot);
        if !gpu_area.is_empty() {
            let _ = writeln!(
                svg,
                r#"  <path d="{gpu_area}" fill="url(#hpc-grad-gpu)" stroke="none"/>"#,
            );
        }
    }
    draw_series_line(
        &mut svg,
        &model.ticks,
        |t| t.gpu_util_mean_pct,
        gpu_plot,
        &pal.telemetry.useful_compute,
        "1.8",
    );

    // Panel 3: GPU memory in use across the fleet (GiB) against its capacity.
    if has_vram {
        let vram_gib = |t: &AlignedTick| t.vram_used_mib.map(|mib| mib / 1024.0);
        let capacity_gib = model.percentiles.vram_total_gib.filter(|gib| *gib > 0.0);
        let max_used = model
            .ticks
            .iter()
            .filter_map(vram_gib)
            .fold(1.0_f64, f64::max);
        let (vram_ceil, vram_ticks) = nice_ticks(max_used.max(capacity_gib.unwrap_or(0.0)), 3);
        let vram_plot = PlotBox {
            scale,
            y: vram_y,
            h: vram_h,
            y_max: vram_ceil,
        };
        draw_open_panel_grid(
            &mut svg,
            pal,
            PanelBounds::open(left, vram_y, vram_h),
            &GridSpec {
                title: "VRAM GiB",
                ticks: &vram_ticks,
                y_max: vram_ceil,
                unit: "G",
            },
        );
        draw_outage_hatches(&mut svg, pal, &outage_spans, scale, vram_y, vram_h, false);
        draw_partial_hatches(&mut svg, pal, &partial_spans, scale, vram_y, vram_h);
        let vram_area = build_gapped_area_path(&model.ticks, vram_gib, vram_plot);
        if !vram_area.is_empty() {
            let _ = writeln!(
                svg,
                r#"  <path d="{vram_area}" fill="url(#hpc-grad-vram)" stroke="none"/>"#,
            );
        }
        if let Some(capacity) = capacity_gib {
            let cy = vram_plot.map_y(capacity);
            let _ = writeln!(
                svg,
                r#"  <line x1="{left:.1}" y1="{cy:.1}" x2="{x2:.1}" y2="{cy:.1}" stroke="{c}" stroke-width="0.8" stroke-dasharray="4,3"/>"#,
                x2 = scale.right(),
                c = pal.neutrals.text_secondary,
            );
            // Named on the title row: inside the panel the label would sit
            // on the top grid line or on the series.
            let _ = writeln!(
                svg,
                r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="end" class="axis-sub">dashed: capacity {capacity:.0} GiB</text>"#,
                tx = scale.right(),
                ty = vram_y - 6.0,
            );
        }
        draw_series_line(
            &mut svg,
            &model.ticks,
            vram_gib,
            vram_plot,
            vram_color,
            "1.8",
        );
    }

    // Panel 4: Separate GPU Power (W) panel (NEVER dual y-axis; preserves "Power W" title).
    let max_power = model
        .ticks
        .iter()
        .filter_map(|t| t.gpu_power_total_w)
        .fold(10.0_f64, f64::max);
    let (pwr_ceil, pwr_ticks) = nice_ticks(max_power * 1.12, 3);
    let pwr_plot = PlotBox {
        scale,
        y: pwr_y,
        h: pwr_h,
        y_max: pwr_ceil,
    };
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(left, pwr_y, pwr_h),
        &GridSpec {
            title: "Power W",
            ticks: &pwr_ticks,
            y_max: pwr_ceil,
            unit: "W",
        },
    );
    draw_outage_hatches(&mut svg, pal, &outage_spans, scale, pwr_y, pwr_h, false);
    draw_partial_hatches(&mut svg, pal, &partial_spans, scale, pwr_y, pwr_h);
    let pwr_area = build_gapped_area_path(&model.ticks, |t| t.gpu_power_total_w, pwr_plot);
    if !pwr_area.is_empty() {
        let _ = writeln!(
            svg,
            r#"  <path d="{pwr_area}" fill="url(#hpc-grad-pwr)" stroke="none"/>"#,
        );
    }
    draw_series_line(
        &mut svg,
        &model.ticks,
        |t| t.gpu_power_total_w,
        pwr_plot,
        &pal.telemetry.power_energy,
        "1.8",
    );

    // Panel 5: CPU Utilization (%) — solid neutral stroke (dashes reserved for boundaries).
    let cpu_plot = PlotBox {
        scale,
        y: cpu_y,
        h: cpu_h,
        y_max: 100.0,
    };
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(left, cpu_y, cpu_h),
        &GridSpec {
            title: "CPU %",
            ticks: &[0.0, 50.0, 100.0],
            y_max: 100.0,
            unit: "%",
        },
    );
    // The CPU panel is hatched by the CPU collector's own gaps, never by a
    // gap of the GPU collector alone. A CPU gap the GPU panel already labels
    // (one column of hatches through the figure) carries no second label.
    let overlaps = |span: &(f64, f64), others: &[(f64, f64)]| {
        others
            .iter()
            .any(|other| other.0 < span.1 && other.1 > span.0)
    };
    let cpu_outage_spans: Vec<(f64, f64)> = model
        .cpu_telemetry_gaps
        .outages
        .iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect();
    let cpu_shared_outages: Vec<(f64, f64)> = cpu_outage_spans
        .iter()
        .copied()
        .filter(|span| overlaps(span, &outage_spans))
        .collect();
    let cpu_own_outages: Vec<(f64, f64)> = cpu_outage_spans
        .iter()
        .copied()
        .filter(|span| !overlaps(span, &outage_spans))
        .collect();
    let cpu_partial_spans: Vec<(f64, f64)> = model
        .cpu_telemetry_gaps
        .partial
        .iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect();
    draw_outage_hatches(
        &mut svg,
        pal,
        &cpu_shared_outages,
        scale,
        cpu_y,
        cpu_h,
        false,
    );
    draw_outage_hatches(&mut svg, pal, &cpu_own_outages, scale, cpu_y, cpu_h, true);
    draw_partial_hatches(&mut svg, pal, &cpu_partial_spans, scale, cpu_y, cpu_h);
    draw_series_line(
        &mut svg,
        &model.ticks,
        |t| t.cpu_util_mean_pct,
        cpu_plot,
        &pal.neutrals.text_secondary,
        "1.35",
    );

    // Panel 6: 8px GPU-state track. Observed stretches are useful compute
    // unless a declared-idle phase or an undeclared idle span covers them;
    // partially observed and unobserved stretches are stamped last, so
    // neither ever reads as idle or as useful.
    let _ = writeln!(
        svg,
        r#"  <text x="{lx:.1}" y="{ly:.1}" text-anchor="end" class="axis">State</text>"#,
        lx = left - 8.0,
        ly = track_y + 7.5,
    );
    // Never paint an empty coverage track green: start with the unobserved
    // hatch and fill only explicitly observed stretches.
    let track_base = "url(#hpc-hatch-unobserved)";
    let track_seg = |svg: &mut String, s0: f64, s1: f64, fill: &str| {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{track_y:.1}" width="{rw:.1}" height="{track_h:.1}" fill="{fill}"/>"#,
                rw = x1 - x0,
            );
        }
    };
    let _ = writeln!(
        svg,
        r#"  <rect x="{left:.1}" y="{track_y:.1}" width="{w:.1}" height="{track_h:.1}" rx="3" fill="{track_base}"/>"#,
        w = scale.width,
    );
    // Observed stretches start neutral; only measured utilization above the
    // idle threshold turns them to the "above idle" colour.
    let observed_fill = if cpu_only {
        pal.neutrals.text_secondary.as_str()
    } else {
        pal.neutrals.border_control.as_str()
    };
    for (s0, s1) in merge_observed_spans(&model.coverage_windows) {
        track_seg(&mut svg, s0, s1, observed_fill);
    }
    if !cpu_only {
        for (s0, s1) in collect_above_idle_spans(model) {
            track_seg(&mut svg, s0, s1, &pal.telemetry.useful_compute);
        }
        // Intersect expected-idle phases with actually measured idle GPU spans
        // so active GPU compute inside a declared-idle phase is not masked.
        for (s0, s1) in collect_declared_idle_spans(model) {
            track_seg(&mut svg, s0, s1, &pal.telemetry.declared_idle);
        }
        for &(s0, s1) in &idle_spans {
            track_seg(&mut svg, s0, s1, &pal.telemetry.undeclared_idle);
        }
    }
    for &(s0, s1) in &partial_spans {
        track_seg(&mut svg, s0, s1, "url(#hpc-hatch-partial)");
    }
    for &(s0, s1) in &outage_spans {
        track_seg(&mut svg, s0, s1, "url(#hpc-hatch-unobserved)");
    }

    // Under an analysis window the axis keeps the run's own clock.
    let (clock_offset_s, clock_span_s) = match model.run_span_unix {
        Some((run_start, run_end)) => (
            model.t0_unix.saturating_sub(run_start) as f64,
            run_end.saturating_sub(run_start) as f64,
        ),
        None => (0.0, scale.span_s),
    };
    draw_dual_time_axis(
        &mut svg,
        scale,
        axis_y,
        model.t0_unix,
        clock_offset_s,
        clock_span_s,
    );
    draw_single_run_legend(&mut svg, pal, &legend, scale, legend_y);
    for (idx, line) in caption_lines.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = caption_y + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    svg.push_str("</svg>\n");
    svg
}

/// Longest subtitle line, in characters, that fits the 720 pt figure.
const SUBTITLE_MAX_CHARS: usize = 104;
/// Vertical pitch of one service swimlane.
const LANE_PITCH: f64 = 12.0;
/// Estimated advance of one character of the 14 px title.
const TITLE_CHAR_W: f64 = 8.4;
/// Vertical pitch of two legend rows.
const LEGEND_ROW_PITCH: f64 = 15.0;

/// `<display name> · Job <id>`, or just `Job <id>` when the run has no name.
fn figure_title(model: &SingleRunReportModel) -> String {
    let job = format!("Job {}", model.job_id);
    if model.display_name.is_empty() || model.display_name == job {
        job
    } else {
        format!("{} · {job}", model.display_name)
    }
}

/// [`figure_title`] in at most `max_chars`: a long run name loses its middle,
/// the job id is never shortened.
fn fitted_figure_title(model: &SingleRunReportModel, max_chars: usize) -> String {
    let title = figure_title(model);
    let job = format!("Job {}", model.job_id);
    if title == job || title.chars().count() <= max_chars {
        return title;
    }
    let name_room = max_chars.saturating_sub(job.chars().count() + 3).max(3);
    format!(
        "{} · {job}",
        middle_ellipsis(&model.display_name, name_room)
    )
}

/// Greedy word wrap into at most `max_lines` lines of `max_chars`; the last
/// line is truncated with an ellipsis when text remains.
fn wrap_words(text: &str, max_chars: usize, max_lines: usize) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut words = text.split_whitespace().peekable();
    while let Some(word) = words.next() {
        let candidate_len =
            current.chars().count() + usize::from(!current.is_empty()) + word.chars().count();
        if !current.is_empty() && candidate_len > max_chars {
            if lines.len() + 1 == max_lines {
                let rest: Vec<&str> = std::iter::once(word).chain(words.by_ref()).collect();
                current = truncate_label(&format!("{current} {}", rest.join(" ")), max_chars);
                break;
            }
            lines.push(std::mem::take(&mut current));
        }
        if !current.is_empty() {
            current.push(' ');
        }
        current.push_str(word);
    }
    if !current.is_empty() {
        lines.push(truncate_label(&current, max_chars));
    }
    lines
}

/// Two caption lines stating what the sampler could and could not resolve,
/// aligned with `allocation_evidence` (`ANA-02`, `ANA-13`, `ANA-28`).
fn sampling_caption(model: &SingleRunReportModel) -> [String; 2] {
    let sampling = &model.sampling;
    if sampling.sample_count == 0 && !model.metrics_enabled {
        return [
            "Metrics were off for this run · clock times UTC".to_string(),
            observed_nodes_text(sampling.observed_nodes, model.expected_nodes),
        ];
    }
    let unobserved_s = model
        .stats_output
        .inner
        .summary
        .as_ref()
        .map_or(0.0, |s| s.uncovered_seconds);
    let null = &design_tokens().typography.null_placeholder;
    let median = if sampling.sample_count >= 2 {
        format!("median {:.1}s, ", sampling.median_dt_s)
    } else {
        String::new()
    };
    let floored_uptime = sampling
        .telemetry_uptime_pct
        .map(|pct| format_uptime_pct_floor(pct, unobserved_s));
    let uptime = floored_uptime
        .map(|pct| format!("{pct:.1}%"))
        .unwrap_or_else(|| null.clone());
    let evidence = [
        model.totals_evidence.gpu_energy,
        model.totals_evidence.idle_gpu,
    ];
    let gap_text = if evidence.contains(&AllocationEvidence::PartialNodeScope) {
        if unobserved_s >= 0.5 {
            format!(
                "partial node coverage ({} not measured)",
                crate::time_util::format_duration_human(unobserved_s.round() as u64)
            )
        } else {
            "partial node coverage".to_string()
        }
    } else if evidence.contains(&AllocationEvidence::LowerBound) {
        if sampling.largest_gap_s > 0.0 {
            format!(
                "largest gap {}",
                crate::time_util::format_duration_human(sampling.largest_gap_s.round() as u64)
            )
        } else if unobserved_s >= 0.5 {
            format!(
                "{} not measured",
                crate::time_util::format_duration_human(unobserved_s.round() as u64)
            )
        } else {
            "telemetry had gaps".to_string()
        }
    } else if unobserved_s >= 0.5 {
        format!(
            "last {} after sampler stopped",
            crate::time_util::format_duration_human(unobserved_s.round() as u64)
        )
    } else {
        "no gaps".to_string()
    };
    [
        format!(
            "Sampled every {}s ({median}{} samples) · changes shorter than {:.0}s can be missed · clock times UTC",
            sampling.nominal_dt_s, sampling.sample_count, sampling.nyquist_period_s
        ),
        format!(
            "Measured {uptime} of the run · {gap_text} · {}",
            observed_nodes_text(sampling.observed_nodes, model.expected_nodes)
        ),
    ]
}

/// `2/2 nodes observed`, or `3 nodes observed` when more nodes reported than
/// the spec declared (the expected count is unknown for some archives).
fn observed_nodes_text(observed: usize, expected: usize) -> String {
    if expected >= observed.max(1) {
        format!("{observed}/{expected} nodes observed")
    } else {
        format!(
            "{observed} node{} observed",
            if observed == 1 { "" } else { "s" }
        )
    }
}

/// Closed min..max band path per contiguous run of ticks with both bounds.
fn build_band_path(ticks: &[AlignedTick], scale: TimeScale, y: f64, h: f64, y_max: f64) -> String {
    let to_y = |v: f64| y + h * (1.0 - (v / y_max.max(1e-9)).clamp(0.0, 1.0));
    let mut d = String::new();
    let mut seg: Vec<(f64, f64, f64)> = Vec::new();
    let flush = |out: &mut String, seg: &mut Vec<(f64, f64, f64)>| {
        if seg.len() >= 2 {
            for (i, (x, hi, _)) in seg.iter().enumerate() {
                let cmd = if i == 0 { 'M' } else { 'L' };
                let _ = write!(out, "{cmd}{x:.1},{hi:.1} ");
            }
            for (x, _, lo) in seg.iter().rev() {
                let _ = write!(out, "L{x:.1},{lo:.1} ");
            }
            out.push_str("Z ");
        }
        seg.clear();
    };
    for t in ticks {
        match (t.gpu_util_min_pct, t.gpu_util_max_pct) {
            (Some(lo), Some(hi)) => seg.push((scale.x(t.rel_s), to_y(hi), to_y(lo))),
            _ => flush(&mut d, &mut seg),
        }
    }
    flush(&mut d, &mut seg);
    d
}

/// Compact service swimlanes: pale boot-to-ready segment, solid ready
/// segment, and a ✗ with the exit code where a service failed. A service
/// that declares no readiness probe is solid from its start: it runs, it
/// never "becomes ready". A service that never started has an empty lane
/// and says so; a probed service that never reported ready stays pale.
fn draw_service_lanes(
    svg: &mut String,
    pal: &ThemePalette,
    model: &SingleRunReportModel,
    scale: TimeScale,
    y: f64,
) {
    let _ = writeln!(
        svg,
        r#"  <text x="{x:.1}" y="{ty:.1}" class="panel-title">Services</text>"#,
        x = scale.left,
        ty = y - 4.0,
    );
    let any_without_probe = model
        .service_lanes
        .iter()
        .any(ReportServiceLane::runs_without_readiness_probe);
    let any_failed = model
        .service_lanes
        .iter()
        .any(|lane| lane.status == ServiceLaneStatus::Failed);
    let job_ended =
        model.stats_output.inner.scheduler.terminal || model.stats_output.inner.scheduler.failed;
    let not_started_text = if job_ended {
        "never started"
    } else {
        "not started yet"
    };
    let any_not_started = model
        .service_lanes
        .iter()
        .any(|lane| lane.status == ServiceLaneStatus::NotStarted);
    let mut key = String::from("light: starting · dark: ready");
    if any_without_probe {
        key.push_str(", or running (no readiness probe)");
    }
    if any_failed {
        key.push_str(" · ✗ failed");
    }
    if any_not_started {
        let _ = write!(key, " · ○ {not_started_text}");
    }
    let _ = writeln!(
        svg,
        r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="end" class="axis-sub">{key}</text>"#,
        tx = scale.right(),
        ty = y - 4.0,
        key = xml_escape(&key),
    );
    for (idx, lane) in model.service_lanes.iter().enumerate() {
        let ly = y + 4.0 + LANE_PITCH * idx as f64;
        let _ = writeln!(
            svg,
            r#"  <text x="{lx:.1}" y="{ty:.1}" text-anchor="end" class="axis">{name}</text>"#,
            lx = scale.left - 8.0,
            ty = ly + 7.0,
            name = xml_escape(&middle_ellipsis(&lane.service, service_label_max_chars())),
        );
        if lane.status == ServiceLaneStatus::NotStarted {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{ly:.1}" width="{w:.1}" height="8" fill="none" stroke="{bd}" stroke-width="0.5" stroke-dasharray="2,2"/>"#,
                x0 = scale.left,
                w = scale.width,
                bd = pal.neutrals.border_control,
            );
            let _ = writeln!(
                svg,
                r#"  <text x="{tx:.1}" y="{ty:.1}" class="callout" fill="{c}">○ {not_started_text}</text>"#,
                tx = scale.left + 4.0,
                ty = ly + 7.5,
                c = pal.neutrals.text_secondary,
            );
            continue;
        }
        // Times outside an analysis window clamp to its edges.
        let x0 = scale.x(lane.start_rel_s);
        let x_end = scale.x(lane.end_rel_s).max(x0 + 1.0);
        let never_ready = lane.readiness_probe == Some(true) && lane.ready_rel_s.is_none();
        let x_ready = if lane.runs_without_readiness_probe() {
            x0
        } else {
            lane.ready_rel_s
                .map(|r| scale.x(r).clamp(x0, x_end))
                .unwrap_or(x_end)
        };
        if x_ready > x0 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{ly:.1}" width="{w:.1}" height="8" fill="{c}" stroke="{bd}" stroke-width="0.5"/>"#,
                w = x_ready - x0,
                c = pal.neutrals.border_hairline,
                bd = pal.neutrals.border_control,
            );
        }
        let failed = lane.status == ServiceLaneStatus::Failed;
        if x_end > x_ready {
            let fill = if failed {
                pal.neutrals.text_secondary.as_str()
            } else {
                pal.telemetry.useful_compute.as_str()
            };
            let _ = writeln!(
                svg,
                r#"  <rect x="{x_ready:.1}" y="{ly:.1}" width="{w:.1}" height="8" fill="{fill}"/>"#,
                w = x_end - x_ready,
            );
        }
        let mut note = String::new();
        if failed {
            note.push('✗');
            if let Some(code) = lane.exit_code {
                let _ = write!(note, " exit {code}");
            }
        }
        if never_ready {
            let _ = write!(
                note,
                "{}never ready",
                if note.is_empty() { "" } else { " · " }
            );
        }
        if lane.restart_count > 0 {
            let _ = write!(
                note,
                "{}↻{}",
                if note.is_empty() { "" } else { " " },
                lane.restart_count
            );
        }
        if !note.is_empty() {
            let right_room = scale.right() - x_end;
            let (tx, anchor, halo) = if right_room >= 60.0 {
                (x_end + 4.0, "start", false)
            } else {
                (x_end - 4.0, "end", true)
            };
            let color = if failed {
                pal.attention.action_required.label.as_str()
            } else {
                pal.neutrals.text_secondary.as_str()
            };
            let halo_attr = if halo {
                format!(
                    r#" paint-order="stroke" stroke="{bg}" stroke-width="3" stroke-linejoin="round""#,
                    bg = pal.neutrals.surface_base
                )
            } else {
                String::new()
            };
            let _ = writeln!(
                svg,
                r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="{anchor}" class="callout" fill="{color}"{halo_attr}>{note}</text>"#,
                ty = ly + 7.5,
                note = xml_escape(&note),
            );
        }
    }
}

/// Seconds between time-axis ticks: the first "clock-friendly" step giving at
/// most `target` intervals.
fn nice_time_step(span_s: f64, target: usize) -> f64 {
    const STEPS: [f64; 20] = [
        1.0, 2.0, 5.0, 10.0, 15.0, 20.0, 30.0, 60.0, 120.0, 300.0, 600.0, 900.0, 1200.0, 1800.0,
        3600.0, 7200.0, 10800.0, 21600.0, 43200.0, 86400.0,
    ];
    let rough = span_s.max(1.0) / target.max(1) as f64;
    STEPS
        .iter()
        .copied()
        .find(|step| *step >= rough)
        .unwrap_or_else(|| (rough / 86400.0).ceil() * 86400.0)
}

/// `+MM:SS` (or `+H:MM:SS` for spans of an hour or more).
fn format_rel_clock(seconds: f64, span_s: f64) -> String {
    let total = seconds.max(0.0).round() as u64;
    if span_s >= 3600.0 {
        format!(
            "+{}:{:02}:{:02}",
            total / 3600,
            (total % 3600) / 60,
            total % 60
        )
    } else {
        format!("+{:02}:{:02}", total / 60, total % 60)
    }
}

/// `HH:MM:SS` UTC wall-clock time of a Unix timestamp.
fn format_utc_clock(unix: u64) -> String {
    let day = unix % 86_400;
    format!("{:02}:{:02}:{:02}", day / 3600, (day % 3600) / 60, day % 60)
}

/// Two-line time axis: elapsed time in the run's clock (`offset_s` after the
/// run's start at the plot's left edge, formatted for a run of `clock_span_s`)
/// above the UTC clock time.
fn draw_dual_time_axis(
    svg: &mut String,
    scale: TimeScale,
    y: f64,
    t0_unix: u64,
    offset_s: f64,
    clock_span_s: f64,
) {
    let step = nice_time_step(scale.span_s, 6);
    let mut t = 0.0;
    while t <= scale.span_s + 1e-6 {
        let x = scale.x(t);
        let anchor = if x > scale.right() - 24.0 {
            "end"
        } else {
            "middle"
        };
        let _ = writeln!(
            svg,
            r#"  <text x="{x:.1}" y="{y:.1}" text-anchor="{anchor}" class="axis">{rel}</text>"#,
            rel = format_rel_clock(t + offset_s, clock_span_s.max(scale.span_s)),
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{x:.1}" y="{y2:.1}" text-anchor="{anchor}" class="axis-sub">{clock}</text>"#,
            y2 = y + 12.0,
            clock = format_utc_clock(t0_unix + t as u64),
        );
        t += step;
    }
}

/// Longest legend entry of the comparison figure: a group name with its run
/// count, or a factor level.
const LEGEND_LABEL_CHARS: usize = 40;

/// Renders a deterministic, standalone, publication-grade vector SVG figure
/// for a multi-run comparison (`diff --svg` and multi-run HTML report): the
/// verdict as subtitle, a phase-aligned GPU % overlay colored by factor level
/// (thin run traces, thick level means), and three small panels (wall time,
/// GPU energy, GPU utilization) that show every run, the level mean, and a
/// 95 % CI from three runs per level or the observed range below that. From
/// [`CROWDED_RUN_COUNT`] runs on only the means are colored, and runs without
/// a factor are told apart by the model's `run_grouping`.
#[must_use]
pub(crate) fn render_comparison_svg(model: &ComparisonReportModel, cli_command: &str) -> String {
    let tokens = design_tokens();
    let pal = &tokens.palettes.light;
    let included_n = model
        .run_inclusions
        .iter()
        .filter(|r| r.included_by_default)
        .count();
    let total_m = model.run_inclusions.len();
    let factor_short = model.factor_name.as_deref();
    let groups = level_groups(model);
    let caption = level_panel_caption(model, &groups);

    let means = overlay_means(model);
    let grouped = !means.is_empty();
    let crowded = total_m >= CROWDED_RUN_COUNT;
    let compact_factor_labels = factor_short.is_some_and(|f| {
        model
            .overlay
            .factor_levels
            .iter()
            .any(|level| f.chars().count() + 1 + level.chars().count() > 16)
    });
    let format_series_label = |level: &str| -> String {
        match factor_short {
            Some(factor) if !compact_factor_labels => format!("{factor}={level}"),
            _ => level.to_string(),
        }
    };
    let mut legend: Vec<(String, usize, bool)> = if model.run_grouping.is_some() {
        groups
            .iter()
            .map(|g| {
                let name = middle_ellipsis(&g.label, 28);
                let label = format!("{name} · {}", run_count_label(g.runs.len()));
                (label, g.series_index, true)
            })
            .collect()
    } else if grouped {
        model
            .overlay
            .factor_levels
            .iter()
            .enumerate()
            .map(|(idx, level)| (format_series_label(level), idx, true))
            .collect()
    } else {
        model
            .run_inclusions
            .iter()
            .enumerate()
            .map(|(idx, run)| (run.job_id.clone(), idx, run.included_by_default))
            .collect()
    };
    if grouped && model.run_inclusions.iter().any(|r| !r.included_by_default) {
        legend.push(("not counted".to_string(), 0, false));
    }
    let legend_max_x = if grouped {
        SVG_WIDTH - PAD_RIGHT - 196.0
    } else {
        SVG_WIDTH - PAD_RIGHT
    };
    let mut legend_positions: Vec<(f64, usize)> = Vec::with_capacity(legend.len());
    let mut lx = PAD_LEFT;
    let mut legend_row = 0usize;
    for (label, _, _) in &legend {
        let advance = (label.chars().count().min(LEGEND_LABEL_CHARS) as f64 * 6.6 + 34.0).max(80.0);
        if lx > PAD_LEFT && lx + advance > legend_max_x {
            legend_row += 1;
            lx = PAD_LEFT;
        }
        legend_positions.push((lx, legend_row));
        lx += advance;
    }
    let legend_rows = legend_row + 1;

    let panel_w = (PLOT_W - 2.0 * LEVEL_PANEL_GAP) / LEVEL_PANEL_METRICS.len() as f64;
    let (_, _, _, _, level_footer_h) = level_panel_axis_layout(&groups, panel_w);

    let headline_lines = wrap_words(&model.verdict.headline, SUBTITLE_MAX_CHARS, 3);
    let meta_y = 40.0 + 13.0 * headline_lines.len() as f64;
    let legend_y = meta_y + 20.0;
    let ov_y = legend_y + 22.0 + LEGEND_ROW_PITCH * (legend_rows - 1) as f64;
    let ov_h = 150.0;
    let ov_axis_y = ov_y + ov_h + 16.0;
    let level_y = ov_axis_y + 44.0;
    let level_axis_y = level_y + LEVEL_PANEL_H;
    let caption_y = level_axis_y + level_footer_h;
    // The overlay shows GPU %, so a note about another trace has no place.
    let mut notes: Vec<String> = model
        .overlay
        .overlap_notes
        .iter()
        .filter(|note| note.metric == OverlayMetricKind::GpuUtilPct)
        .take(2)
        .map(|note| note.text.clone())
        .collect();
    let abbreviated = panel_w / (groups.len().max(1) as f64) < NOT_COMPARABLE_W;
    let any_not_comparable = LEVEL_PANEL_METRICS.iter().any(|metric| {
        groups
            .iter()
            .any(|g| level_aggregate(model, g, metric).is_some_and(|a| !a.comparable))
    });
    if abbreviated && any_not_comparable {
        notes.push("n/c: the runs of this group are not comparable in this metric.".to_string());
    }
    if let Some(warn) = &model.non_comparable_warning {
        notes.push(format!("Note: {warn}."));
    }
    if let Some(warn) = &model.sampling_interval_warning {
        notes.push(format!("Note: {warn}."));
    }
    if let Some(driver) = &model.phase_driver_summary {
        notes.push(driver.clone());
    }
    if !model.overlay.missing_anchor_job_ids.is_empty() {
        let missing = &model.overlay.missing_anchor_job_ids;
        let which = if missing.len() < CROWDED_RUN_COUNT {
            missing.join(", ")
        } else {
            run_count_label(missing.len())
        };
        notes.push(format!(
            "Omitted from overlay (missing {}): {which}.",
            anchor_phrase(&model.overlay.anchor_label),
        ));
    }
    let notes: Vec<String> = notes
        .iter()
        .flat_map(|note| wrap_words(note, SUBTITLE_MAX_CHARS, 2))
        .collect();
    let svg_height = caption_y + 13.0 * (caption.len() + notes.len()) as f64 + 1.0;

    let job_refs: Vec<&str> = model.job_ids.iter().map(String::as_str).collect();
    let doc_title = format!(
        "hpc-compose comparison of {total_m} runs: {}",
        model.workload_name
    );
    let doc_desc = format!(
        "{} {included_n} of {total_m} runs counted; traces resampled every {} s.",
        model.verdict.headline, model.overlay.resample_interval_seconds
    );
    let mut svg = String::with_capacity(18_432);
    write_svg_open(
        &mut svg,
        tokens,
        &SvgDocumentSpec::full_width(
            svg_height,
            &doc_title,
            &doc_desc,
            &job_refs,
            &model.dataset_sha256,
            cli_command,
        ),
    );

    // Header: what was compared, the verdict sentence, then the run facts.
    let title = match factor_short {
        Some(factor) => format!("{} · comparison by {factor}", model.workload_name),
        None => format!("{} · comparison of {total_m} runs", model.workload_name),
    };
    let _ = writeln!(
        svg,
        r#"  <text x="{PAD_LEFT:.1}" y="22" class="title">{t}</text>"#,
        t = xml_escape(&middle_ellipsis(&title, 72)),
    );
    for (idx, line) in headline_lines.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{PAD_LEFT:.1}" y="{ty:.1}" class="label">{line}</text>"#,
            ty = 40.0 + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    let mut facts = vec![format!("{included_n} of {total_m} runs counted")];
    if !model.run_date_range.is_empty() {
        facts.push(model.run_date_range.clone());
    }
    facts.push(format!(
        "traces aligned at {}, resampled every {} s",
        anchor_phrase(&model.overlay.anchor_label),
        model.overlay.resample_interval_seconds
    ));
    let _ = writeln!(
        svg,
        r#"  <text x="{PAD_LEFT:.1}" y="{meta_y:.1}" class="meta">{sub}</text>"#,
        sub = xml_escape(&facts.join("  ·  ")),
    );

    // Legend: one entry per factor level (or per run without a factor), wrapped
    // cleanly across rows instead of clipping after the first row.
    for ((label, idx, included), &(item_x, row)) in legend.iter().zip(legend_positions.iter()) {
        let row_y = legend_y + LEGEND_ROW_PITCH * row as f64;
        let series_tok = &tokens.comparison_series[idx % tokens.comparison_series.len()];
        let color = if *included {
            series_tok.light.as_str()
        } else {
            pal.neutrals.text_muted.as_str()
        };
        let _ = writeln!(
            svg,
            r#"  <line x1="{item_x:.1}" y1="{ly:.1}" x2="{x2:.1}" y2="{ly:.1}" stroke="{color}" stroke-width="{sw:.1}"{dash}/>"#,
            ly = row_y - 3.5,
            x2 = item_x + 16.0,
            sw = if *included { 2.4 } else { 1.2 },
            dash = series_dash_attr(*included, &series_tok.dash),
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{row_y:.1}" class="axis">{lbl}</text>"#,
            tx = item_x + 20.0,
            lbl = xml_escape(&truncate_label(label, LEGEND_LABEL_CHARS)),
        );
    }
    if grouped {
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{legend_y:.1}" text-anchor="end" class="axis-sub">{key}</text>"#,
            tx = SVG_WIDTH - PAD_RIGHT,
            key = match (crowded, model.run_grouping.is_some()) {
                (false, _) => "thick: level mean · thin: runs",
                (true, false) => "thick: level mean · grey: runs",
                (true, true) => "thick: group mean · grey: runs",
            },
        );
    }

    // Top panel: phase-aligned GPU % overlay.
    let span_s = model
        .overlay
        .grid_rel_s
        .last()
        .copied()
        .unwrap_or(1.0)
        .max(1.0);
    draw_open_panel_grid(
        &mut svg,
        pal,
        PanelBounds::open(PAD_LEFT, ov_y, ov_h),
        &GridSpec {
            title: "GPU %",
            ticks: &[0.0, 25.0, 50.0, 75.0, 100.0],
            y_max: 100.0,
            unit: "%",
        },
    );
    let level_of = |run_idx: usize, value: Option<&String>| -> usize {
        value
            .and_then(|v| model.overlay.factor_levels.iter().position(|l| l == v))
            .unwrap_or(run_idx)
    };
    for (idx, run) in model.overlay.runs.iter().enumerate() {
        let orig_idx = model
            .run_inclusions
            .iter()
            .position(|r| r.job_id == run.job_id)
            .unwrap_or(idx);
        let series_tok = &tokens.comparison_series
            [level_of(orig_idx, run.factor_value.as_ref()) % tokens.comparison_series.len()];
        let (color, stroke_w, stroke_op) = match (run.included_by_default, grouped) {
            (false, _) => (pal.neutrals.text_muted.as_str(), 1.1, 0.45),
            // Past a handful of runs colored traces mix to one brown mat.
            (true, true) if crowded => (pal.neutrals.text_muted.as_str(), 0.8, 0.35),
            (true, true) => (series_tok.light.as_str(), 1.0, 0.55),
            (true, false) => (series_tok.light.as_str(), 1.8, 1.0),
        };
        let dash_attr = if grouped && run.included_by_default {
            String::new()
        } else {
            series_dash_attr(run.included_by_default, &series_tok.dash)
        };
        let (d, last_pt) = overlay_path(
            &run.gpu_util_pct,
            &model.overlay.grid_rel_s,
            span_s,
            ov_y,
            ov_h,
        );
        if d.is_empty() {
            continue;
        }
        let _ = writeln!(
            svg,
            r#"  <path d="{d}" fill="none" stroke="{color}" stroke-width="{stroke_w:.1}" stroke-opacity="{stroke_op:.2}" stroke-linejoin="round" stroke-linecap="round"{dash_attr}/>"#,
        );
        if !grouped && let Some((ex, ey)) = last_pt {
            if run.included_by_default {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{ex:.1}" cy="{ey:.1}" r="2.6" fill="{color}"/>"#
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{ex:.1}" cy="{ey:.1}" r="2.6" fill="{bg}" stroke="{color}" stroke-width="1.2"/>"#,
                    bg = pal.neutrals.surface_card,
                );
            }
        }
    }
    // Level means: a light halo under all of them keeps a dashed mean line
    // readable over the thin runs in grayscale (means that coincide still
    // show through each other's dash gaps), and each line is named at its end.
    let mean_paths: Vec<_> = means
        .iter()
        .map(|mean| {
            let (d, last_pt) = overlay_path(
                &mean.gpu_util_pct,
                &model.overlay.grid_rel_s,
                span_s,
                ov_y,
                ov_h,
            );
            (mean, d, last_pt)
        })
        .filter(|(_, d, _)| !d.is_empty())
        .collect();
    for (_, d, _) in &mean_paths {
        let _ = writeln!(
            svg,
            r#"  <path d="{d}" fill="none" stroke="{bg}" stroke-width="5.2" stroke-linejoin="round" stroke-linecap="round"/>"#,
            bg = pal.neutrals.surface_card,
        );
    }
    let mut end_labels: Vec<(f64, f64, String)> = Vec::new();
    for (mean, d, last_pt) in mean_paths {
        let series_tok =
            &tokens.comparison_series[mean.series_index % tokens.comparison_series.len()];
        let _ = writeln!(
            svg,
            r#"  <path d="{d}" fill="none" stroke="{c}" stroke-width="2.4" stroke-linejoin="round" stroke-linecap="round"{dash}/>"#,
            c = series_tok.light,
            dash = series_dash_attr(true, &series_tok.dash),
        );
        if let Some((ex, ey)) = last_pt {
            let _ = writeln!(
                svg,
                r#"  <circle cx="{ex:.1}" cy="{ey:.1}" r="3" fill="{c}"/>"#,
                c = series_tok.light,
            );
            end_labels.push((ex, ey, format_series_label(&mean.factor_level)));
        }
    }
    draw_end_labels(&mut svg, pal, end_labels, ov_y, ov_h);
    draw_rel_time_axis(&mut svg, span_s, ov_axis_y);
    let _ = writeln!(
        svg,
        r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="end" class="axis-sub">{lbl}</text>"#,
        tx = SVG_WIDTH - PAD_RIGHT,
        ty = ov_axis_y + 13.0,
        lbl = xml_escape(&format!(
            "time since {}",
            anchor_phrase(&model.overlay.anchor_label)
        )),
    );

    // Three level panels on one row: the same levels, colors and zero-based
    // axes in each, so the three metrics read as one comparison.
    for (idx, metric) in LEVEL_PANEL_METRICS.iter().enumerate() {
        let panel_left = PAD_LEFT + idx as f64 * (panel_w + LEVEL_PANEL_GAP);
        draw_level_panel(
            &mut svg,
            tokens,
            model,
            &groups,
            metric,
            PanelBounds {
                left: panel_left,
                right: panel_left + panel_w,
                top: level_y,
                height: LEVEL_PANEL_H,
            },
        );
    }

    for (idx, line) in caption.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{PAD_LEFT:.1}" y="{ty:.1}" class="meta">{cap}</text>"#,
            ty = caption_y + 13.0 * idx as f64,
            cap = xml_escape(line),
        );
    }
    for (idx, note) in notes.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{PAD_LEFT:.1}" y="{ty:.1}" class="meta">{n}</text>"#,
            ty = caption_y + 13.0 * (caption.len() + idx) as f64,
            n = xml_escape(note),
        );
    }
    svg.push_str("</svg>\n");
    svg
}

/// Width of the one-column comparison figure, in SVG units.
const COLUMN_SVG_WIDTH: f64 = 340.0;
/// Printed width of the one-column figure: one column of a two-column ACM
/// page, at which its 11-unit text prints at 7.8 pt.
pub(crate) const COLUMN_FIGURE_WIDTH_MM: f64 = 85.0;
/// Longest text line of the one-column figure, in characters.
const COLUMN_TEXT_MAX_CHARS: usize = 54;
/// Vertical pitch of one level row of the one-column figure.
const COLUMN_ROW_PITCH: f64 = 26.0;
/// Advance of one character of the 10-unit secondary text.
const SUB_CHAR_W: f64 = 6.0;

/// Target interval count for the vertical value axes of the full figure.
const FULL_AXIS_TARGET_INTERVALS: usize = 4;
/// Target interval count for the narrow horizontal value axes of the
/// one-column figure, keeping 2–3 intervals readable without crowding.
const COLUMN_AXIS_TARGET_INTERVALS: usize = 2;
/// Minimum empty space (in SVG units) between adjacent horizontal tick labels
/// in the one-column figure.
const COLUMN_TICK_MIN_GUTTER: f64 = 6.0;

/// Renders the comparison as a figure for one column of a two-column page:
/// the verdict, then for each verdict metric one row per factor level with
/// its runs, the level mean and its interval, and the caption with the
/// number of runs per level and the interval rule. It leaves out the
/// telemetry over time, which needs the width of the full figure.
pub(crate) fn render_comparison_column_svg(
    model: &ComparisonReportModel,
    cli_command: &str,
) -> String {
    let tokens = design_tokens();
    let width = COLUMN_SVG_WIDTH;
    let left = 8.0;
    let right = width - 8.0;
    let included_n = model
        .run_inclusions
        .iter()
        .filter(|r| r.included_by_default)
        .count();
    let total_m = model.run_inclusions.len();
    let factor_short = model.factor_name.as_deref();
    let groups = level_groups(model);
    let caption = level_panel_caption_lines(
        model,
        &groups,
        COLUMN_TEXT_MAX_CHARS,
        (3, 6),
        COLUMN_AXIS_TARGET_INTERVALS,
    );

    let title = match factor_short {
        Some(factor) => format!("{} · by {factor}", model.workload_name),
        None => format!("{} · {total_m} runs", model.workload_name),
    };
    let headline = wrap_words(&model.verdict.headline, COLUMN_TEXT_MAX_CHARS, 7);
    let mut facts = vec![format!("{included_n} of {total_m} runs counted")];
    if !model.run_date_range.is_empty() {
        facts.push(model.run_date_range.clone());
    }
    let facts = wrap_words(&facts.join(" · "), COLUMN_TEXT_MAX_CHARS, 2);
    let labels: Vec<String> = groups
        .iter()
        .map(|g| match factor_short {
            Some(factor) => format!("{factor}={}", g.label),
            None => g.label.clone(),
        })
        .collect();
    let label_chars = labels
        .iter()
        .map(|l| l.chars().count())
        .max()
        .unwrap_or(4)
        .clamp(6, 16);
    // The column also holds the run count and the reference mark under the
    // level name.
    let sub_w = if model.factor_name.is_some() {
        "n = 99 · reference".chars().count() as f64 * SUB_CHAR_W
    } else {
        "n = 99".chars().count() as f64 * SUB_CHAR_W
    };
    let plot_left = left + (label_chars as f64 * MONO_CHAR_W).max(sub_w) + 10.0;
    // Reserve space for the widest right-aligned mean value plus a gap after
    // the plot edge, floored at 50 units so typical figures keep the standard
    // column geometry.
    let max_value_chars = LEVEL_PANEL_METRICS
        .iter()
        .flat_map(|metric| {
            groups.iter().filter_map(|group| {
                let agg = level_aggregate(model, group, metric)?;
                let (mean, _) = level_interval(agg);
                mean.map(|m| level_value_label(m, agg.lower_bound).chars().count())
            })
        })
        .max()
        .unwrap_or(0);
    let value_col_w = (max_value_chars as f64 * MONO_CHAR_W + 10.0)
        .max(50.0)
        .min((right - plot_left - 40.0).max(50.0));
    let plot = (plot_left, right - value_col_w);

    let header_h = 36.0 + 13.0 * (headline.len() + facts.len()) as f64;
    let panel_h = 30.0 + COLUMN_ROW_PITCH * groups.len() as f64;
    let caption_y = header_h + 16.0 + (panel_h + 14.0) * LEVEL_PANEL_METRICS.len() as f64;
    let height = caption_y + 13.0 * caption.len() as f64;

    let job_refs: Vec<&str> = model.job_ids.iter().map(String::as_str).collect();
    let doc_title = format!(
        "hpc-compose comparison of {total_m} runs: {}",
        model.workload_name
    );
    let doc_desc = format!(
        "{} {included_n} of {total_m} runs counted.",
        model.verdict.headline
    );
    let mut svg = String::with_capacity(12_288);
    write_svg_frame(
        &mut svg,
        tokens,
        &SvgDocumentSpec {
            width,
            width_mm: COLUMN_FIGURE_WIDTH_MM,
            height,
            title: &doc_title,
            desc: &doc_desc,
            job_ids: &job_refs,
            dataset_sha256: &model.dataset_sha256,
            cli_command,
        },
    );
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="18" class="title">{t}</text>"#,
        t = xml_escape(&middle_ellipsis(
            &title,
            ((right - left) / TITLE_CHAR_W) as usize
        )),
    );
    for (idx, line) in headline.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="label">{line}</text>"#,
            ty = 36.0 + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    for (idx, line) in facts.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = 36.0 + 13.0 * (headline.len() + idx) as f64,
            line = xml_escape(line),
        );
    }
    for (idx, metric) in LEVEL_PANEL_METRICS.iter().enumerate() {
        let top = header_h + 16.0 + (panel_h + 14.0) * idx as f64;
        draw_level_rows(
            &mut svg,
            tokens,
            model,
            &groups,
            &labels,
            metric,
            ColumnRowBounds {
                panel: PanelBounds {
                    left,
                    right,
                    top,
                    height: panel_h,
                },
                plot_left: plot.0,
                plot_right: plot.1,
            },
        );
    }
    for (idx, line) in caption.iter().enumerate() {
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="meta">{line}</text>"#,
            ty = caption_y + 13.0 * idx as f64,
            line = xml_escape(line),
        );
    }
    svg.push_str("</svg>\n");
    svg
}

/// Horizontal and vertical placement of one column-figure row band.
#[derive(Debug, Clone, Copy)]
struct ColumnRowBounds {
    panel: PanelBounds,
    plot_left: f64,
    plot_right: f64,
}

/// Draws one metric of the one-column figure: its title, then a row per
/// level with the level name and run count, the runs as dots (hollow when
/// not counted), the mean as a diamond on a capped bar (95 % CI) or a dotted
/// bar (observed range), and the mean as a number; the value axis below.
fn draw_level_rows(
    svg: &mut String,
    tokens: &DesignTokens,
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    labels: &[String],
    metric: &LevelPanelMetric,
    bounds: ColumnRowBounds,
) {
    let pal = &tokens.palettes.light;
    let left = bounds.panel.left;
    let right = bounds.panel.right;
    let top = bounds.panel.top;
    let (plot_left, plot_right) = (bounds.plot_left, bounds.plot_right);
    let LevelPanelAxis { floor, ceil, ticks } =
        level_panel_axis_with_intervals(model, groups, metric, COLUMN_AXIS_TARGET_INTERVALS);
    let to_x = |value: f64| {
        plot_left
            + (plot_right - plot_left)
                * ((value - floor) / (ceil - floor).max(1e-9)).clamp(0.0, 1.0)
    };
    let rows_top = top + 8.0;
    let rows_bottom = rows_top + COLUMN_ROW_PITCH * groups.len() as f64;
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="{top:.1}" class="panel-title">{t}</text>"#,
        t = xml_escape(&level_panel_title(model, groups, metric)),
    );
    let tick_step = tick_spacing(&ticks);
    let tick_layout: Vec<(f64, String, f64)> = ticks
        .iter()
        .map(|&tick| {
            let px = to_x(tick);
            let lbl = format_tick_num_with_step(tick, "", tick_step);
            let half_w = lbl.chars().count() as f64 * SUB_CHAR_W * 0.5;
            (px, lbl, half_w)
        })
        .collect();
    let last_left = tick_layout
        .last()
        .map_or(f64::INFINITY, |&(px, _, half_w)| px - half_w);
    let mut prev_right: Option<f64> = None;
    for (idx, (&tick, (px, lbl, half_w))) in ticks.iter().zip(&tick_layout).enumerate() {
        let zero = tick.abs() < 1e-9;
        let _ = writeln!(
            svg,
            r#"  <line x1="{px:.1}" y1="{rows_top:.1}" x2="{px:.1}" y2="{rows_bottom:.1}" stroke="{stroke}" stroke-width="{sw}"/>"#,
            stroke = if zero {
                pal.neutrals.border_control.as_str()
            } else {
                pal.neutrals.border_hairline.as_str()
            },
            sw = if zero { "0.9" } else { "0.7" },
        );
        let left_edge = px - half_w;
        let right_edge = px + half_w;
        let is_interior = idx > 0 && idx + 1 < tick_layout.len();
        let fits_prev = prev_right.is_none_or(|pr| left_edge >= pr + COLUMN_TICK_MIN_GUTTER);
        let fits_last = !is_interior || right_edge + COLUMN_TICK_MIN_GUTTER <= last_left;
        if fits_prev && fits_last {
            let _ = writeln!(
                svg,
                r#"  <text x="{px:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">{lbl}</text>"#,
                ty = rows_bottom + 11.0,
                lbl = xml_escape(lbl),
            );
            prev_right = Some(right_edge);
        }
    }
    let reference = groups.iter().position(|g| g.counted() > 0);
    for (row, group) in groups.iter().enumerate() {
        let cy = rows_top + COLUMN_ROW_PITCH * (row as f64 + 0.5);
        let series_tok =
            &tokens.comparison_series[group.series_index % tokens.comparison_series.len()];
        let color = series_tok.light.as_str();
        let label_chars = ((plot_left - left - 10.0) / MONO_CHAR_W) as usize;
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="axis">{lbl}</text>"#,
            ty = cy - 1.0,
            lbl = xml_escape(&middle_ellipsis(&labels[row], label_chars)),
        );
        let agg = level_aggregate(model, group, metric);
        let counted = agg.map_or_else(|| group.counted(), |a| a.included_count);
        let mut sub = format!("n = {counted}");
        if model.factor_name.is_some() && reference == Some(row) {
            sub.push_str(" · reference");
        }
        let _ = writeln!(
            svg,
            r#"  <text x="{left:.1}" y="{ty:.1}" class="axis-sub">{sub}</text>"#,
            ty = cy + 9.0,
        );
        let dots: Vec<(&RunInclusionStatus, f64)> = group
            .runs
            .iter()
            .filter_map(|run| Some((*run, to_x((metric.value)(run)?))))
            .collect();
        let offsets: Vec<f64> = if group.runs.len() >= CROWDED_RUN_COUNT {
            let places: Vec<f64> = dots.iter().map(|dot| dot.1).collect();
            beeswarm_offsets(&places, 5.2, 5.2)
        } else {
            (0..dots.len())
                .map(|i| (i % 3) as f64 * 1.6 - 1.6)
                .collect()
        };
        for (&(run, dx), offset) in dots.iter().zip(&offsets) {
            let dy = cy - 4.0 + offset;
            if run.included_by_default {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{dx:.1}" cy="{dy:.1}" r="2.6" fill="{color}" fill-opacity="0.85"/>"#,
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{dx:.1}" cy="{dy:.1}" r="2.6" fill="{bg}" stroke="{c}" stroke-width="1.1"/>"#,
                    bg = pal.neutrals.surface_card,
                    c = pal.neutrals.text_muted,
                );
            }
        }
        let Some(agg) = agg else {
            continue;
        };
        let (mean, interval) = level_interval(agg);
        let by = cy + 5.0;
        if let Some((lo, hi)) = interval {
            let (x_lo, x_hi) = (to_x(lo.clamp(floor, ceil)), to_x(hi.clamp(floor, ceil)));
            if agg.summary_kind == AggregateSummaryKind::Ci95 {
                let mut d = format!("M{x_lo:.1},{by:.1} H{x_hi:.1}");
                if lo >= floor - 1e-9 {
                    let _ = write!(d, " M{x_lo:.1},{:.1} V{:.1}", by - 3.0, by + 3.0);
                }
                if hi <= ceil + 1e-9 {
                    let _ = write!(d, " M{x_hi:.1},{:.1} V{:.1}", by - 3.0, by + 3.0);
                }
                let _ = writeln!(
                    svg,
                    r#"  <path d="{d}" fill="none" stroke="{color}" stroke-width="1.4"/>"#,
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <line x1="{x_lo:.1}" y1="{by:.1}" x2="{x_hi:.1}" y2="{by:.1}" stroke="{color}" stroke-width="1.4" stroke-dasharray="2,2"/>"#,
                );
            }
        }
        if let Some(mean) = mean {
            let mx = to_x(mean);
            let _ = writeln!(
                svg,
                r#"  <polygon points="{mx:.1},{t:.1} {r:.1},{by:.1} {mx:.1},{b:.1} {l:.1},{by:.1}" fill="{c}" stroke="{bg}" stroke-width="0.8"/>"#,
                t = by - 3.8,
                r = mx + 3.8,
                b = by + 3.8,
                l = mx - 3.8,
                c = pal.neutrals.text_primary,
                bg = pal.neutrals.surface_card,
            );
            let _ = writeln!(
                svg,
                r#"  <text x="{right:.1}" y="{ty:.1}" text-anchor="end" class="label">{v}</text>"#,
                ty = cy + 3.5,
                v = xml_escape(&level_value_label(mean, agg.lower_bound)),
            );
        } else if !agg.comparable {
            let _ = writeln!(
                svg,
                r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">not comparable</text>"#,
                cx = (plot_left + plot_right) / 2.0,
                ty = cy + 3.5,
            );
        }
    }
}

/// Names each level-mean line next to its last point, after it where there is
/// room and before it otherwise, moving labels apart that would overlap in 2D.
fn draw_end_labels(
    svg: &mut String,
    pal: &ThemePalette,
    labels: Vec<(f64, f64, String)>,
    plot_y: f64,
    plot_h: f64,
) {
    struct PlacedEndLabel {
        tx: f64,
        anchor: &'static str,
        x_lo: f64,
        x_hi: f64,
        ty: f64,
        text: String,
    }

    let min_y = plot_y + 9.0;
    let max_y = (plot_y + plot_h - 2.0).max(min_y);
    let min_gap = 13.5;

    let mut placed: Vec<PlacedEndLabel> = labels
        .into_iter()
        .filter(|(ex, ey, _)| ex.is_finite() && ey.is_finite())
        .map(|(ex, ey, raw)| {
            let text = truncate_label(&raw, 20);
            let width = text.chars().count() as f64 * MONO_CHAR_W;
            let (tx, anchor, x_lo, x_hi) = if ex + 6.0 + width <= SVG_WIDTH - 2.0 {
                let tx = ex + 6.0;
                (tx, "start", tx - 2.0, tx + width + 2.0)
            } else {
                let tx = ex - 6.0;
                (tx, "end", tx - width - 2.0, tx + 2.0)
            };
            PlacedEndLabel {
                tx,
                anchor,
                x_lo,
                x_hi,
                ty: (ey + 3.5).clamp(min_y, max_y),
                text,
            }
        })
        .collect();

    placed.sort_by(|a, b| {
        a.ty.total_cmp(&b.ty)
            .then_with(|| a.x_lo.total_cmp(&b.x_lo))
    });

    // Forward pass: push overlapping neighbors downward.
    for i in 0..placed.len() {
        for j in 0..i {
            let x_overlap = placed[i].x_lo < placed[j].x_hi && placed[j].x_lo < placed[i].x_hi;
            if x_overlap && placed[i].ty - placed[j].ty < min_gap {
                placed[i].ty = placed[j].ty + min_gap;
            }
        }
    }
    // Clamp bottom and backward pass: pull overlapping neighbors upward so every
    // label stays cleanly inside [min_y, max_y] without colliding.
    for item in &mut placed {
        item.ty = item.ty.min(max_y);
    }
    for i in (0..placed.len()).rev() {
        for j in (i + 1)..placed.len() {
            let x_overlap = placed[i].x_lo < placed[j].x_hi && placed[j].x_lo < placed[i].x_hi;
            if x_overlap && placed[j].ty - placed[i].ty < min_gap {
                placed[i].ty = (placed[j].ty - min_gap).max(min_y);
            }
        }
    }

    for item in placed {
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{ty:.1}" text-anchor="{anchor}" class="axis" stroke="{bg}" stroke-width="3" stroke-linejoin="round" paint-order="stroke">{t}</text>"#,
            tx = item.tx,
            ty = item.ty,
            anchor = item.anchor,
            bg = pal.neutrals.surface_card,
            t = xml_escape(&item.text),
        );
    }
}

/// Narrowest column of a level panel that has room for "not comparable";
/// narrower ones say "n/c", which a note under the figure spells out.
const NOT_COMPARABLE_W: f64 = 88.0;
/// Plot height of the level panels of the comparison figure.
const LEVEL_PANEL_H: f64 = 118.0;
/// Space between two level panels; it holds the tick labels of the right one.
const LEVEL_PANEL_GAP: f64 = 54.0;

/// One metric of the level panels.
struct LevelPanelMetric {
    metric: &'static str,
    title: &'static str,
    /// Fixed axis maximum, for a metric with a natural one.
    axis_max: Option<f64>,
    value: fn(&RunInclusionStatus) -> Option<f64>,
}

/// The metrics of the level panels, left to right: the ones the verdict is
/// decided on.
const LEVEL_PANEL_METRICS: [LevelPanelMetric; 3] = [
    LevelPanelMetric {
        metric: "wall_seconds",
        title: "Wall time (s)",
        axis_max: None,
        value: |r| r.wall_seconds,
    },
    LevelPanelMetric {
        metric: "gpu_energy_wh",
        title: "GPU energy (Wh)",
        axis_max: None,
        value: |r| r.gpu_energy_wh,
    },
    LevelPanelMetric {
        metric: "gpu_util_mean_pct",
        title: "GPU utilization (%)",
        axis_max: Some(100.0),
        value: |r| r.gpu_util_mean_pct,
    },
];

/// The title of a level panel. When a level's total of the metric is a lower
/// bound (a counted run has telemetry gaps), the title says the plotted
/// totals are the observed ones, as the page's tiles do.
fn level_panel_title(
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    metric: &LevelPanelMetric,
) -> String {
    let lower_bound = groups
        .iter()
        .any(|g| level_aggregate(model, g, metric).is_some_and(|a| a.lower_bound));
    if !lower_bound {
        return metric.title.to_string();
    }
    let mut chars = metric.title.chars();
    let first = chars.next().unwrap_or_default();
    let rest = chars.as_str();
    // "GPU energy" keeps its acronym; "Wall time" reads "observed wall time".
    if rest.starts_with(|c: char| c.is_uppercase()) {
        format!("Observed {}", metric.title)
    } else {
        format!("Observed {}{rest}", first.to_lowercase())
    }
}

/// One column of a level panel: the runs of one factor level, or every run
/// when the comparison has no primary factor.
struct LevelGroup<'a> {
    /// Tick label under the column: the level value.
    label: String,
    /// `group_label` of the aggregates of this column.
    aggregate_key: String,
    /// Color index (position of the level).
    series_index: usize,
    runs: Vec<&'a RunInclusionStatus>,
}

impl LevelGroup<'_> {
    fn counted(&self) -> usize {
        self.runs.iter().filter(|r| r.included_by_default).count()
    }
}

/// Mean traces the overlay draws thick: of the color groups, or of the levels
/// of the primary factor.
fn overlay_means(model: &ComparisonReportModel) -> &[GroupMeanSeries] {
    match &model.run_grouping {
        Some(grouping) => &grouping.means,
        None => &model.overlay.group_means,
    }
}

/// Aggregates of the columns of the level panels, found by their
/// `aggregate_key`.
fn panel_aggregates(model: &ComparisonReportModel) -> &[MetricAggregate] {
    match &model.run_grouping {
        Some(grouping) => &grouping.aggregates,
        None => &model.aggregates,
    }
}

/// What the columns of the level panels differ in, if there are several.
fn level_axis_name(model: &ComparisonReportModel) -> Option<&str> {
    let grouping = model.run_grouping.as_ref().filter(|g| g.levels.len() > 1);
    model
        .factor_name
        .as_deref()
        .or(grouping.map(|g| g.label.as_str()))
}

/// `1 run`, `12 runs`.
fn run_count_label(count: usize) -> String {
    format!("{count} run{}", if count == 1 { "" } else { "s" })
}

/// Sideways offsets that keep dots of diameter `dot` at the given positions
/// along the value axis from covering each other: each dot takes the free
/// place nearest the middle, and where `max_offset` leaves none, the place
/// with the most room. The report page draws its strips by the same rule.
fn beeswarm_offsets(positions: &[f64], dot: f64, max_offset: f64) -> Vec<f64> {
    let mut order: Vec<usize> = (0..positions.len()).collect();
    order.sort_by(|&a, &b| positions[a].total_cmp(&positions[b]).then(a.cmp(&b)));
    let step = dot / 2.0;
    let steps = (max_offset / step).floor().max(0.0) as i32;
    let mut offsets = vec![0.0; positions.len()];
    for (rank, &idx) in order.iter().enumerate() {
        let mut best = (f64::NEG_INFINITY, 0.0);
        for candidate in (0..=steps).flat_map(|k| [f64::from(k) * step, f64::from(-k) * step]) {
            let room = order[..rank]
                .iter()
                .map(|&other| {
                    let along = positions[idx] - positions[other];
                    let across = candidate - offsets[other];
                    (along * along + across * across).sqrt()
                })
                .fold(f64::INFINITY, f64::min);
            if room > best.0 + 1e-9 {
                best = (room, candidate);
            }
            if room >= dot - 1e-9 {
                break;
            }
        }
        offsets[idx] = best.1;
    }
    offsets
}

/// The columns of the level panels, in first-appearance order of the levels.
fn level_groups(model: &ComparisonReportModel) -> Vec<LevelGroup<'_>> {
    if let Some(grouping) = &model.run_grouping {
        return grouping
            .levels
            .iter()
            .enumerate()
            .map(|(idx, level)| LevelGroup {
                label: level.clone(),
                aggregate_key: format!("factor={level}"),
                series_index: idx,
                runs: model
                    .run_inclusions
                    .iter()
                    .zip(&grouping.level_by_run)
                    .filter(|(_, at)| **at == idx)
                    .map(|(run, _)| run)
                    .collect(),
            })
            .collect();
    }
    if model.overlay.factor_levels.is_empty() {
        return vec![LevelGroup {
            label: "all runs".to_string(),
            aggregate_key: "all included runs".to_string(),
            series_index: 0,
            runs: model.run_inclusions.iter().collect(),
        }];
    }
    model
        .overlay
        .factor_levels
        .iter()
        .enumerate()
        .map(|(idx, level)| LevelGroup {
            label: level.clone(),
            aggregate_key: format!("factor={level}"),
            series_index: idx,
            runs: model
                .run_inclusions
                .iter()
                .filter(|r| r.factor_value.as_ref() == Some(level))
                .collect(),
        })
        .collect()
}

/// Mean and interval a level panel draws for one aggregate: the 95 % CI of
/// the mean from three counted runs, the observed range for two, the single
/// value for one, and nothing for an aggregate that is not comparable.
fn level_interval(agg: &MetricAggregate) -> (Option<f64>, Option<(f64, f64)>) {
    if !agg.comparable {
        return (None, None);
    }
    match agg.summary_kind {
        AggregateSummaryKind::Ci95 => (
            agg.mean,
            agg.mean
                .zip(agg.ci95_half_width)
                .map(|(m, h)| (m - h, m + h)),
        ),
        AggregateSummaryKind::RangeOnly => (agg.mean, agg.min.zip(agg.max)),
        AggregateSummaryKind::IndividualOnly | AggregateSummaryKind::NotComparable => {
            (agg.mean, None)
        }
    }
}

/// A mean as a level panel labels it: three significant digits at most.
fn level_value_label(value: f64, lower_bound: bool) -> String {
    let decimals = if value.abs() >= 100.0 {
        0
    } else if value.abs() >= 10.0 {
        1
    } else {
        2
    };
    format!(
        "{}{}",
        if lower_bound { "≥ " } else { "" },
        fixed(value, decimals)
    )
}

/// The aggregate of `metric` for one level, if the model has one.
fn level_aggregate<'m>(
    model: &'m ComparisonReportModel,
    group: &LevelGroup<'_>,
    metric: &LevelPanelMetric,
) -> Option<&'m MetricAggregate> {
    panel_aggregates(model)
        .iter()
        .find(|a| a.metric == metric.metric && a.group_label == group.aggregate_key)
}

/// Value axis of one level panel: its lowest and highest value and the ticks.
#[derive(Debug, Clone, PartialEq)]
struct LevelPanelAxis {
    floor: f64,
    ceil: f64,
    ticks: Vec<f64>,
}

/// The value axis of a level panel. It covers the runs, the level means and
/// the interval ends, with headroom above for the value label. The panels
/// show positions (dots, a diamond, an interval), not lengths from zero, so
/// the axis starts at zero only when zero is close to the data anyway;
/// otherwise it starts just below the smallest value, and a 95 % interval of
/// a few per cent stays visible instead of shrinking to a pixel.
fn level_panel_axis(
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    metric: &LevelPanelMetric,
) -> LevelPanelAxis {
    level_panel_axis_with_intervals(model, groups, metric, FULL_AXIS_TARGET_INTERVALS)
}

fn level_panel_axis_with_intervals(
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    metric: &LevelPanelMetric,
    target_intervals: usize,
) -> LevelPanelAxis {
    let observed_values: Vec<f64> =
        groups
            .iter()
            .flat_map(|g| g.runs.iter().filter_map(|r| (metric.value)(r)))
            .chain(groups.iter().filter_map(|g| {
                level_aggregate(model, g, metric).and_then(|a| level_interval(a).0)
            }))
            .filter(|v| v.is_finite())
            .collect();
    let non_negative = observed_values.iter().all(|&v| v >= 0.0);
    let clamp_interval = |v: f64| {
        let v = if non_negative { v.max(0.0) } else { v };
        match metric.axis_max {
            Some(max) => v.min(max),
            None => v,
        }
    };
    let values: Vec<f64> = observed_values
        .into_iter()
        .chain(
            groups
                .iter()
                .filter_map(|g| level_aggregate(model, g, metric).and_then(|a| level_interval(a).1))
                .flat_map(|(lo, hi)| [clamp_interval(lo), clamp_interval(hi)]),
        )
        .filter(|v| v.is_finite())
        .collect();
    level_axis_for_values_with_intervals(&values, metric.axis_max, target_intervals)
}

/// The value axis for the marks `values` of a panel whose values never exceed
/// `axis_max` (100 for a percentage); see [`level_panel_axis`].
#[cfg(test)]
fn level_axis_for_values(values: &[f64], axis_max: Option<f64>) -> LevelPanelAxis {
    level_axis_for_values_with_intervals(values, axis_max, FULL_AXIS_TARGET_INTERVALS)
}

fn level_axis_for_values_with_intervals(
    values: &[f64],
    axis_max: Option<f64>,
    target_intervals: usize,
) -> LevelPanelAxis {
    let (low, high) = if values.is_empty() {
        (0.0, 1.0)
    } else {
        let (raw_lo, raw_hi) = min_max_f64(values);
        let hi = match axis_max {
            Some(max) => raw_hi.min(max),
            None => raw_hi,
        };
        let lo = raw_lo.min(hi);
        (lo, hi)
    };
    let span = (high - low).max(high.abs() * 0.05).max(1e-9);
    // Headroom above for the value label, a little room below the lowest mark.
    let mut top = high + span * 0.35;
    let mut bottom = low - span * 0.25;
    if low >= 0.0 && (bottom < 0.0 || bottom <= top * 0.3) {
        bottom = 0.0;
    }
    if let Some(max) = axis_max {
        top = top.min(max);
    }
    if top <= bottom {
        if let Some(max) = axis_max {
            top = max;
            bottom = (max - span).max(0.0);
        } else {
            top = bottom + span;
        }
    }
    let step = nice_step((top - bottom) / target_intervals.max(1) as f64);
    let mut floor = (bottom / step).floor() * step;
    let mut ceil = (top / step).ceil() * step;
    if let Some(max) = axis_max {
        ceil = ceil.min(max);
    }
    if ceil <= floor {
        if let Some(max) = axis_max
            && ceil >= max
        {
            floor = (ceil - step).max(0.0);
        } else {
            ceil = floor + step;
        }
    }
    let count = (((ceil - floor) / step).round() as usize).clamp(1, 11);
    let ticks = (0..=count)
        .map(|i| {
            let tick = floor + i as f64 * step;
            if tick.abs() < step * 1e-9 { 0.0 } else { tick }
        })
        .collect();
    LevelPanelAxis { floor, ceil, ticks }
}

/// Smallest and largest of `values` (which must not be empty).
fn min_max_f64(values: &[f64]) -> (f64, f64) {
    values
        .iter()
        .fold((f64::INFINITY, f64::NEG_INFINITY), |(lo, hi), &v| {
            (lo.min(v), hi.max(v))
        })
}

/// A round step (1, 2, 2.5 or 5 times a power of ten) at least `rough`.
fn nice_step(rough: f64) -> f64 {
    let rough = if rough.is_finite() && rough > 0.0 {
        rough
    } else {
        1.0
    };
    let mag = 10.0_f64.powf(rough.log10().floor());
    let norm = rough / mag;
    let factor = if norm <= 1.0 {
        1.0
    } else if norm <= 2.0 {
        2.0
    } else if norm <= 2.5 {
        2.5
    } else if norm <= 5.0 {
        5.0
    } else {
        10.0
    };
    factor * mag
}

/// Draws one level panel: for each level the runs as dots (hollow when not
/// counted), the mean of the counted runs as a diamond, and next to it a
/// capped bar for a 95 % CI or a dotted bar for an observed range.
fn draw_level_panel(
    svg: &mut String,
    tokens: &DesignTokens,
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    metric: &LevelPanelMetric,
    bounds: PanelBounds,
) {
    let left = bounds.left;
    let y = bounds.top;
    let width = bounds.width();
    let pal = &tokens.palettes.light;
    let aggregate = |group: &LevelGroup<'_>| level_aggregate(model, group, metric);
    let LevelPanelAxis { floor, ceil, ticks } = level_panel_axis(model, groups, metric);
    let to_y = |value: f64| {
        y + LEVEL_PANEL_H * (1.0 - ((value - floor) / (ceil - floor).max(1e-9)).clamp(0.0, 1.0))
    };

    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="{ty:.1}" class="panel-title">{t}</text>"#,
        ty = y - 8.0,
        t = xml_escape(&level_panel_title(model, groups, metric)),
    );
    let tick_step = tick_spacing(&ticks);
    for &tick in &ticks {
        let py = to_y(tick);
        let zero = tick.abs() < 1e-9;
        let _ = writeln!(
            svg,
            r#"  <line x1="{left:.1}" y1="{py:.1}" x2="{x2:.1}" y2="{py:.1}" stroke="{stroke}" stroke-width="{sw}"/>"#,
            x2 = left + width,
            stroke = if zero {
                pal.neutrals.border_control.as_str()
            } else {
                pal.neutrals.border_hairline.as_str()
            },
            sw = if zero { "0.9" } else { "0.7" },
        );
        let _ = writeln!(
            svg,
            r#"  <text x="{lx:.1}" y="{ty:.1}" text-anchor="end" class="axis">{lbl}</text>"#,
            lx = left - 6.0,
            ty = py + 3.5,
            lbl = xml_escape(&format_tick_num_with_step(tick, "", tick_step)),
        );
    }

    let column_w = width / groups.len().max(1) as f64;
    let (display_labels, stripped_prefix, angled, compact_n, _) =
        level_panel_axis_layout(groups, width);
    for (col, group) in groups.iter().enumerate() {
        let cx = left + column_w * (col as f64 + 0.5);
        let series_tok =
            &tokens.comparison_series[group.series_index % tokens.comparison_series.len()];
        let color = series_tok.light.as_str();
        let dots_x = cx - 7.0;
        let dots: Vec<(&RunInclusionStatus, f64)> = group
            .runs
            .iter()
            .filter_map(|run| Some((*run, to_y((metric.value)(run)?))))
            .collect();
        let offsets: Vec<f64> = if group.runs.len() >= CROWDED_RUN_COUNT {
            let heights: Vec<f64> = dots.iter().map(|dot| dot.1).collect();
            beeswarm_offsets(&heights, 6.4, (column_w / 2.0 - 14.0).clamp(3.5, 32.0))
        } else {
            (0..dots.len())
                .map(|i| (i % 3) as f64 * 3.5 - 3.5)
                .collect()
        };
        // The bar clears the widest place of the dots.
        let bar_x = dots_x + offsets.iter().copied().fold(3.5, f64::max) + 10.5;
        let mut top = y + LEVEL_PANEL_H;
        for (&(run, dy), offset) in dots.iter().zip(&offsets) {
            let dx = dots_x + offset;
            top = top.min(dy);
            if run.included_by_default {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{dx:.1}" cy="{dy:.1}" r="3.2" fill="{color}" fill-opacity="0.85"/>"#,
                );
            } else {
                let _ = writeln!(
                    svg,
                    r#"  <circle cx="{dx:.1}" cy="{dy:.1}" r="3.2" fill="{bg}" stroke="{c}" stroke-width="1.3"/>"#,
                    bg = pal.neutrals.surface_card,
                    c = pal.neutrals.text_muted,
                );
            }
        }
        let agg = aggregate(group);
        if let Some(agg) = agg {
            let (mean, interval) = level_interval(agg);
            if let Some((lo, hi)) = interval {
                let lo_clipped = lo < floor - 1e-9;
                let hi_clipped = hi > ceil + 1e-9;
                let (y_lo, y_hi) = (to_y(lo.clamp(floor, ceil)), to_y(hi.clamp(floor, ceil)));
                top = top.min(y_hi);
                if agg.summary_kind == AggregateSummaryKind::Ci95 {
                    let l = bar_x - 4.0;
                    let r = bar_x + 4.0;
                    let mut d = format!("M{bar_x:.1},{y_hi:.1} V{y_lo:.1}");
                    // Omit a flat cap when the CI extends past the plotted axis
                    // bound so clipped intervals are visually distinct.
                    if !hi_clipped {
                        let _ = write!(d, " M{l:.1},{y_hi:.1} H{r:.1}");
                    }
                    if !lo_clipped {
                        let _ = write!(d, " M{l:.1},{y_lo:.1} H{r:.1}");
                    }
                    let _ = writeln!(
                        svg,
                        r#"  <path d="{d}" fill="none" stroke="{color}" stroke-width="1.6"/>"#,
                    );
                } else {
                    let _ = writeln!(
                        svg,
                        r#"  <line x1="{bar_x:.1}" y1="{y_hi:.1}" x2="{bar_x:.1}" y2="{y_lo:.1}" stroke="{color}" stroke-width="1.6" stroke-dasharray="2,2"/>"#,
                    );
                }
            }
            if let Some(mean) = mean {
                let my = to_y(mean);
                top = top.min(my - 4.5);
                let _ = writeln!(
                    svg,
                    r#"  <polygon points="{bar_x:.1},{t:.1} {r:.1},{my:.1} {bar_x:.1},{b:.1} {l:.1},{my:.1}" fill="{c}" stroke="{bg}" stroke-width="0.8"/>"#,
                    t = my - 4.5,
                    r = bar_x + 4.5,
                    b = my + 4.5,
                    l = bar_x - 4.5,
                    c = pal.neutrals.text_primary,
                    bg = pal.neutrals.surface_card,
                );
                let _ = writeln!(
                    svg,
                    r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="label">{v}</text>"#,
                    ty = (top - 6.0).max(y + 9.0),
                    v = xml_escape(&level_value_label(mean, agg.lower_bound)),
                );
            } else if !agg.comparable {
                let _ = writeln!(
                    svg,
                    r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">{text}</text>"#,
                    // Above the dots, or below them where there is no room.
                    ty = if top - 6.0 >= y + 9.0 {
                        top - 6.0
                    } else {
                        dots.iter().map(|dot| dot.1).fold(y, f64::max) + 16.0
                    },
                    text = if column_w < NOT_COMPARABLE_W {
                        "n/c"
                    } else {
                        "not comparable"
                    },
                );
            }
        }
        let displayed_n = agg.map_or_else(|| group.counted(), |a| a.included_count);
        let short_label = display_labels
            .get(col)
            .map(String::as_str)
            .unwrap_or(group.label.as_str());
        if angled {
            let n_text = if compact_n {
                format!("n={displayed_n}")
            } else {
                format!("n = {displayed_n}")
            };
            let n_style = if compact_n { r#" font-size="8.5""# } else { "" };
            let _ = writeln!(
                svg,
                r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub"{n_style}>{n_text}</text>"#,
                ty = y + LEVEL_PANEL_H + 11.0,
            );
            let ax = cx + 2.0;
            let ay = y + LEVEL_PANEL_H + 23.0;
            let _ = writeln!(
                svg,
                r#"  <text x="{ax:.1}" y="{ay:.1}" text-anchor="end" transform="rotate(-32 {ax:.1} {ay:.1})" class="axis">{lbl}</text>"#,
                lbl = xml_escape(&middle_ellipsis(short_label, 14)),
            );
        } else {
            let _ = writeln!(
                svg,
                r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis">{lbl}</text>"#,
                ty = y + LEVEL_PANEL_H + 14.0,
                lbl = xml_escape(&middle_ellipsis(
                    short_label,
                    ((column_w / MONO_CHAR_W) as usize).clamp(4, 22)
                )),
            );
            let _ = writeln!(
                svg,
                r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">n = {displayed_n}</text>"#,
                ty = y + LEVEL_PANEL_H + 26.0,
            );
        }
    }
    if let Some(factor) = level_axis_name(model) {
        let axis_caption = match stripped_prefix.as_deref() {
            Some(prefix) => format!("{factor} ({prefix}*)"),
            None => factor.to_string(),
        };
        let _ = writeln!(
            svg,
            r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="axis-sub">{lbl}</text>"#,
            cx = left + width * 0.5,
            ty = y + LEVEL_PANEL_H + if angled { 82.0 } else { 39.0 },
            lbl = xml_escape(&middle_ellipsis(&axis_caption, (width / 6.0) as usize)),
        );
    }
}

/// Caption of the level panels: the number of counted runs per level, the
/// evidence rule behind the bars, and what the marks mean. Never more than
/// the data supports: a level with fewer than three counted runs has a range,
/// not a confidence interval.
fn level_panel_caption(model: &ComparisonReportModel, groups: &[LevelGroup<'_>]) -> Vec<String> {
    level_panel_caption_lines(
        model,
        groups,
        SUBTITLE_MAX_CHARS,
        (2, 3),
        FULL_AXIS_TARGET_INTERVALS,
    )
}

/// [`level_panel_caption`] wrapped at `max_chars`, with at most `lines.0`
/// lines for the counts and `lines.1` for the rule and the marks.
fn level_panel_caption_lines(
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    max_chars: usize,
    lines: (usize, usize),
    target_intervals: usize,
) -> Vec<String> {
    let (count_lines, rule_lines) = lines;
    let min_runs = MIN_RUNS_PER_LEVEL_FOR_CI;
    let factor = model.factor_name.as_deref();
    let counts: Vec<String> = groups
        .iter()
        .map(|g| {
            let name = match factor {
                Some(factor) => format!("{factor}={}", g.label),
                None => g.label.clone(),
            };
            format!(
                "{name}: {} of {}",
                g.counted(),
                run_count_label(g.runs.len())
            )
        })
        .collect();
    let drawn_aggregates: Vec<&MetricAggregate> = LEVEL_PANEL_METRICS
        .iter()
        .flat_map(|metric| {
            groups
                .iter()
                .filter_map(|g| level_aggregate(model, g, metric))
        })
        .collect();
    let with_ci = if drawn_aggregates.is_empty() {
        groups.iter().filter(|g| g.counted() >= min_runs).count()
    } else {
        drawn_aggregates
            .iter()
            .filter(|a| a.comparable && a.summary_kind == AggregateSummaryKind::Ci95)
            .count()
    };
    let with_range = if drawn_aggregates.is_empty() {
        groups
            .iter()
            .filter(|g| (2..min_runs).contains(&g.counted()))
            .count()
    } else {
        drawn_aggregates
            .iter()
            .filter(|a| a.comparable && a.summary_kind == AggregateSummaryKind::RangeOnly)
            .count()
    };
    let rule = match (with_ci, with_range) {
        (0, 0) => {
            "No bars: a level needs 2 counted runs for a range and 3 for a 95 % CI.".to_string()
        }
        (_, 0) => format!(
            "Capped bars: 95 % Student-t CI of the level mean ({min_runs} or more counted runs)."
        ),
        (0, _) => format!(
            "Dotted bars: observed range (fewer than {min_runs} counted runs per level, so no CI)."
        ),
        _ => format!(
            "Capped bars: 95 % Student-t CI of the level mean ({min_runs} or more counted runs). \
             Dotted bars: observed range (fewer runs, so no CI)."
        ),
    };
    // A level with one counted run beside levels with bars is drawn without one.
    let single = if drawn_aggregates.is_empty() {
        groups.iter().any(|g| g.counted() == 1)
    } else {
        drawn_aggregates
            .iter()
            .any(|a| a.comparable && a.included_count == 1)
    };
    let rule = if single && with_ci + with_range > 0 {
        format!("{rule} One counted run: no bar.")
    } else {
        rule
    };
    let mut marks = "Diamond: mean of the counted runs. Dots: runs".to_string();
    if model.run_inclusions.iter().any(|r| !r.included_by_default) {
        marks.push_str("; hollow: not counted");
    }
    marks.push('.');
    let lower_bound = LEVEL_PANEL_METRICS.iter().any(|metric| {
        groups
            .iter()
            .any(|g| level_aggregate(model, g, metric).is_some_and(|a| a.lower_bound))
    });
    if lower_bound {
        marks.push_str(" ≥: a counted run has telemetry gaps, so the total is a lower bound.");
    }
    // A cut value axis must never pass for one that starts at zero.
    if LEVEL_PANEL_METRICS.iter().any(|metric| {
        level_panel_axis_with_intervals(model, groups, metric, target_intervals).floor > 0.0
    }) {
        marks.push_str(" Value axes start at zero only where 0 is marked.");
    }
    let mut lines = wrap_words(
        &format!("n per level: {}.", counts.join(" · ")),
        max_chars,
        count_lines,
    );
    lines.extend(wrap_words(
        &format!("{rule} {marks}"),
        max_chars,
        rule_lines,
    ));
    lines
}

/// Gapped overlay path on the shared grid plus its last drawn point.
fn overlay_path(
    values: &[Option<f64>],
    grid_rel_s: &[f64],
    span_s: f64,
    y: f64,
    h: f64,
) -> (String, Option<(f64, f64)>) {
    let mut d = String::new();
    let mut pen_down = false;
    let mut last_pt = None;
    for (i, val) in values.iter().enumerate() {
        match (val, grid_rel_s.get(i)) {
            (Some(v), Some(&rel)) => {
                let x = map_x(rel, span_s);
                let py = y + h * (1.0 - (*v / 100.0).clamp(0.0, 1.0));
                let cmd = if pen_down { 'L' } else { 'M' };
                let _ = write!(d, "{cmd}{x:.1},{py:.1} ");
                pen_down = true;
                last_pt = Some((x, py));
            }
            _ => pen_down = false,
        }
    }
    (d, last_pt)
}

/// Whether `tick` falls in a stretch only some nodes reported, which says
/// nothing about the fleet.
fn tick_in_partial_span(model: &SingleRunReportModel, tick: &AlignedTick) -> bool {
    model
        .partial_telemetry
        .iter()
        .any(|span| tick.ts_unix >= span.start_unix && tick.ts_unix < span.end_unix)
}

/// Whether `tick` falls in a phase that declares its GPUs idle.
fn tick_in_declared_idle_phase(model: &SingleRunReportModel, tick: &AlignedTick) -> bool {
    model
        .phase_bands
        .iter()
        .any(|b| b.expect_idle_gpu && tick.ts_unix >= b.start_unix && tick.ts_unix < b.end_unix)
}

/// Stretches from one tick to the next where the earlier tick satisfies
/// `keep`, adjacent stretches merged.
fn collect_tick_spans(
    model: &SingleRunReportModel,
    keep: impl Fn(&AlignedTick) -> bool,
) -> Vec<(f64, f64)> {
    let mut spans: Vec<(f64, f64)> = Vec::new();
    for pair in model.ticks.windows(2) {
        if !keep(&pair[0]) {
            continue;
        }
        match spans.last_mut() {
            Some((_, end)) if (*end - pair[0].rel_s).abs() <= 1e-6 => *end = pair[1].rel_s,
            _ => spans.push((pair[0].rel_s, pair[1].rel_s)),
        }
    }
    spans
}

/// Stretches in which the observed GPUs sat at or below the idle threshold
/// inside a phase that declares them idle. Partly reported ticks never count.
fn collect_declared_idle_spans(model: &SingleRunReportModel) -> Vec<(f64, f64)> {
    collect_tick_spans(model, |tick| {
        tick.gpu_util_mean_pct
            .is_some_and(|util| util <= model.idle_threshold_pct)
            && tick_in_declared_idle_phase(model, tick)
            && !tick_in_partial_span(model, tick)
    })
}

/// Stretches in which the observed GPUs sat at or below the idle threshold
/// outside every declared-idle phase. A tick that only some nodes reported
/// ([`SingleRunReportModel::partial_telemetry`]) says nothing about the fleet
/// being idle, so it never starts or extends such a stretch.
fn collect_undeclared_idle_spans(model: &SingleRunReportModel) -> Vec<(f64, f64)> {
    collect_tick_spans(model, |tick| {
        tick.gpu_util_mean_pct
            .is_some_and(|util| util <= model.idle_threshold_pct)
            && !tick_in_declared_idle_phase(model, tick)
            && !tick_in_partial_span(model, tick)
    })
}

/// Stretches in which GPU utilization was read and stayed above the idle
/// threshold, from ticks the whole fleet reported. Only these are painted in
/// the "above idle" colour: power or memory readings alone say nothing about
/// compute.
fn collect_above_idle_spans(model: &SingleRunReportModel) -> Vec<(f64, f64)> {
    collect_tick_spans(model, |tick| {
        tick.gpu_util_mean_pct
            .is_some_and(|util| util > model.idle_threshold_pct)
            && !tick_in_partial_span(model, tick)
    })
}

fn series_dash_attr(included: bool, dash: &[u16]) -> String {
    if !included {
        return r#" stroke-dasharray="2,3""#.to_string();
    }
    if dash.is_empty() {
        return String::new();
    }
    let joined = dash
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(",");
    format!(r#" stroke-dasharray="{joined}""#)
}

/// Printed width of a full-width (720-unit) figure: the text width of a
/// two-column ACM page, at which its 11-unit text prints at 7.7 pt.
pub(crate) const FULL_FIGURE_WIDTH_MM: f64 = 178.0;

/// Type size, in points, at which `units` of figure text print when a figure
/// `width` units wide is placed `width_mm` wide.
#[cfg(test)]
fn printed_points(units: f64, width: f64, width_mm: f64) -> f64 {
    units * width_mm / width / 25.4 * 72.0
}

/// Shared document geometry and provenance metadata for opening an SVG figure.
struct SvgDocumentSpec<'a> {
    width: f64,
    width_mm: f64,
    height: f64,
    title: &'a str,
    desc: &'a str,
    job_ids: &'a [&'a str],
    dataset_sha256: &'a str,
    cli_command: &'a str,
}

impl<'a> SvgDocumentSpec<'a> {
    fn full_width(
        height: f64,
        title: &'a str,
        desc: &'a str,
        job_ids: &'a [&'a str],
        dataset_sha256: &'a str,
        cli_command: &'a str,
    ) -> Self {
        Self {
            width: SVG_WIDTH,
            width_mm: FULL_FIGURE_WIDTH_MM,
            height,
            title,
            desc,
            job_ids,
            dataset_sha256,
            cli_command,
        }
    }
}

/// Rectangular panel bounds in SVG coordinates.
#[derive(Debug, Clone, Copy)]
struct PanelBounds {
    left: f64,
    right: f64,
    top: f64,
    height: f64,
}

impl PanelBounds {
    fn open(left: f64, top: f64, height: f64) -> Self {
        Self {
            left,
            right: SVG_WIDTH - PAD_RIGHT,
            top,
            height,
        }
    }

    fn width(self) -> f64 {
        self.right - self.left
    }
}

/// Axis ticks and title for an open horizontal-grid telemetry panel.
struct GridSpec<'a> {
    title: &'a str,
    ticks: &'a [f64],
    y_max: f64,
    unit: &'a str,
}

/// Time-and-value coordinate box shared by gapped series paths and endpoint markers.
#[derive(Debug, Clone, Copy)]
struct PlotBox {
    scale: TimeScale,
    y: f64,
    h: f64,
    y_max: f64,
}

impl PlotBox {
    fn map_y(self, value: f64) -> f64 {
        self.y + self.h * (1.0 - (value / self.y_max.max(1e-9)).clamp(0.0, 1.0))
    }
}

fn write_svg_open(svg: &mut String, tokens: &DesignTokens, spec: &SvgDocumentSpec<'_>) {
    write_svg_frame(svg, tokens, spec);
}

/// Opens a figure `spec.width` units wide whose printed width is `spec.width_mm`
/// mm, so a document that places it at its own size prints the text at the size
/// the figure was laid out for.
fn write_svg_frame(svg: &mut String, tokens: &DesignTokens, spec: &SvgDocumentSpec<'_>) {
    let width = spec.width;
    let width_mm = spec.width_mm;
    let height = spec.height;
    let height_mm = height * width_mm / width;
    let pal = &tokens.palettes.light;
    let meta_json = serde_json::json!({
        "tool": "hpc-compose",
        "tool_version": env!("CARGO_PKG_VERSION"),
        "cli_command": spec.cli_command,
        "job_ids": spec.job_ids,
        "dataset_sha256": spec.dataset_sha256,
        "design_tokens_schema_version": tokens.schema_version,
    })
    .to_string();
    let _ = writeln!(
        svg,
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{width_mm:.0}mm" height="{height_mm:.1}mm" viewBox="0 0 {width:.0} {height:.0}" role="img">"#
    );
    {
        let mut xml = XmlWriter::new(svg);
        xml.text_element("  ", "title", &[], spec.title, false);
        xml.text_element("  ", "desc", &[], spec.desc, false);
        xml.text_element("  ", "metadata", &[], &meta_json, false);
    }
    let _ = writeln!(
        svg,
        r#"  <style>
    .bg {{ fill: {card}; }}
    .title {{ font-family: {sans}; font-size: 14px; font-weight: 600; fill: {tp}; letter-spacing: -0.01em; }}
    .panel-title {{ font-family: {sans}; font-size: 11px; font-weight: 600; fill: {tp}; }}
    .pill {{ font-family: {sans}; font-size: 11px; font-weight: 600; }}
    .phase-lbl {{ font-family: {mono}; font-size: 11px; font-variant-numeric: tabular-nums; }}
    .meta {{ font-family: {sans}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {ts}; }}
    .axis {{ font-family: {mono}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {ts}; }}
    .axis-sub {{ font-family: {mono}; font-size: 10px; font-variant-numeric: tabular-nums; fill: {tm}; }}
    .label {{ font-family: {sans}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {tp}; }}
    .callout {{ font-family: {mono}; font-size: 11px; font-variant-numeric: tabular-nums; fill: {ts}; }}
  </style>"#,
        card = pal.neutrals.surface_card,
        sans = tokens.typography.sans,
        mono = tokens.typography.mono,
        tp = pal.neutrals.text_primary,
        ts = pal.neutrals.text_secondary,
        tm = pal.neutrals.text_muted,
    );
    let _ = writeln!(
        svg,
        r#"  <rect x="0" y="0" width="{width:.0}" height="{height:.0}" class="bg"/>"#
    );
}

fn draw_open_panel_grid(
    svg: &mut String,
    pal: &ThemePalette,
    bounds: PanelBounds,
    grid: &GridSpec<'_>,
) {
    let left = bounds.left;
    let y = bounds.top;
    let h = bounds.height;
    let _ = writeln!(
        svg,
        r#"  <text x="{left:.1}" y="{ty:.1}" class="panel-title">{lbl}</text>"#,
        ty = y - 6.0,
        lbl = xml_escape(grid.title),
    );
    let lx = left - 8.0;
    let x2 = bounds.right;
    let step = tick_spacing(grid.ticks);
    for &t in grid.ticks {
        let py = y + h * (1.0 - (t / grid.y_max.max(1e-9)).clamp(0.0, 1.0));
        let is_zero = t.abs() < 1e-9;
        let stroke = if is_zero {
            pal.neutrals.border_control.as_str()
        } else {
            pal.neutrals.border_hairline.as_str()
        };
        let sw = if is_zero { "0.9" } else { "0.7" };
        let _ = writeln!(
            svg,
            r#"  <line x1="{left:.1}" y1="{py:.1}" x2="{x2:.1}" y2="{py:.1}" stroke="{stroke}" stroke-width="{sw}"/>"#,
        );
        let lbl = format_tick_num_with_step(t, grid.unit, step);
        let _ = writeln!(
            svg,
            r#"  <text x="{lx:.1}" y="{ty:.1}" text-anchor="end" class="axis">{lbl}</text>"#,
            ty = py + 3.5,
            lbl = xml_escape(&lbl),
        );
    }
}

fn tick_spacing(ticks: &[f64]) -> Option<f64> {
    ticks
        .windows(2)
        .map(|w| (w[1] - w[0]).abs())
        .filter(|d| d.is_finite() && *d > 1e-9)
        .reduce(f64::min)
}

#[cfg(test)]
fn format_tick_num(val: f64, unit: &str) -> String {
    format_tick_num_with_step(val, unit, None)
}

fn format_tick_num_with_step(val: f64, unit: &str, step: Option<f64>) -> String {
    if (val - val.round()).abs() < 1e-6 {
        return format!("{:.0}{unit}", val.round());
    }
    let decimals = match step {
        Some(s) if (s * 10.0 - (s * 10.0).round()).abs() < 1e-6 => 1,
        Some(s) if (s * 100.0 - (s * 100.0).round()).abs() < 1e-6 => 2,
        Some(s) if s < 0.01 => 3,
        _ => 1,
    };
    format!("{val:.decimals$}{unit}")
}

/// Merged stretches in which no node was observed, reusing
/// [`merge_outage_windows`].
fn outage_span_tuples(windows: &[CoverageWindow]) -> Vec<(f64, f64)> {
    merge_outage_windows(windows)
        .into_iter()
        .map(|span| (span.start_rel_s, span.end_rel_s))
        .collect()
}

/// Merged stretches in which at least one node was observed.
fn merge_observed_spans(windows: &[CoverageWindow]) -> Vec<(f64, f64)> {
    let mut spans: Vec<(f64, f64)> = Vec::new();
    for w in windows {
        if w.observed_fraction > 0.0 && w.end_rel_s > w.start_rel_s {
            if let Some(last) = spans.last_mut()
                && (last.1 - w.start_rel_s).abs() <= 1e-6
            {
                last.1 = last.1.max(w.end_rel_s);
                continue;
            }
            spans.push((w.start_rel_s, w.end_rel_s));
        }
    }
    spans
}

/// Sparse hatch with dashed edges over every stretch only some nodes
/// reported: the series inside it are not the fleet's.
fn draw_partial_hatches(
    svg: &mut String,
    pal: &ThemePalette,
    spans: &[(f64, f64)],
    scale: TimeScale,
    y: f64,
    h: f64,
) {
    for &(s0, s1) in spans {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{y:.1}" width="{rw:.1}" height="{h:.1}" fill="url(#hpc-hatch-partial)" opacity="0.6"/>"#,
                rw = x1 - x0,
            );
            for x in [x0, x1] {
                let _ = writeln!(
                    svg,
                    r#"  <line x1="{x:.1}" y1="{y:.1}" x2="{x:.1}" y2="{yb:.1}" stroke="{bd}" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                    yb = y + h,
                    bd = pal.neutrals.border_control,
                );
            }
        }
    }
}

/// Dense hatch with dashed edges over every unobserved stretch, with a
/// `no telemetry` pill where one fits.
fn draw_outage_hatches(
    svg: &mut String,
    pal: &ThemePalette,
    spans: &[(f64, f64)],
    scale: TimeScale,
    y: f64,
    h: f64,
    with_label: bool,
) {
    for &(s0, s1) in spans {
        let x0 = scale.x(s0);
        let x1 = scale.x(s1);
        if x1 > x0 {
            let rw = x1 - x0;
            let _ = writeln!(
                svg,
                r#"  <rect x="{x0:.1}" y="{y:.1}" width="{rw:.1}" height="{h:.1}" fill="url(#hpc-hatch-unobserved)" opacity="0.45"/>"#,
            );
            let _ = writeln!(
                svg,
                r#"  <line x1="{x0:.1}" y1="{y:.1}" x2="{x0:.1}" y2="{yb:.1}" stroke="{bd}" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                yb = y + h,
                bd = pal.neutrals.border_control,
            );
            let _ = writeln!(
                svg,
                r#"  <line x1="{x1:.1}" y1="{y:.1}" x2="{x1:.1}" y2="{yb:.1}" stroke="{bd}" stroke-width="0.8" stroke-dasharray="2,2"/>"#,
                yb = y + h,
                bd = pal.neutrals.border_control,
            );
            if with_label {
                let dur = (s1 - s0).max(0.0);
                let full_lbl = format!(
                    "no telemetry · {}",
                    crate::time_util::format_duration_human(dur.round() as u64)
                );
                let full_w = full_lbl.chars().count() as f64 * 6.4 + 12.0;
                let pill_spec = if rw >= full_w + 6.0 {
                    Some((full_lbl, full_w))
                } else if rw >= 94.0 {
                    Some(("no telemetry".to_string(), 88.0))
                } else {
                    None
                };
                if let Some((lbl, pw)) = pill_spec {
                    let cx = x0 + rw * 0.5;
                    let _ = writeln!(
                        svg,
                        r#"  <rect x="{px:.1}" y="{py:.1}" width="{pw:.1}" height="16" rx="4" fill="{bg}" stroke="{bd}" stroke-width="0.6"/>"#,
                        px = cx - pw * 0.5,
                        py = y + 6.0,
                        bg = pal.neutrals.surface_card,
                        bd = pal.neutrals.border_hairline,
                    );
                    let _ = writeln!(
                        svg,
                        r#"  <text x="{cx:.1}" y="{ty:.1}" text-anchor="middle" class="callout">{lbl}</text>"#,
                        ty = y + 17.5,
                        lbl = xml_escape(&lbl),
                    );
                }
            }
        }
    }
}

fn build_gapped_path<F>(ticks: &[AlignedTick], extract: F, plot: PlotBox) -> String
where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    let mut d = String::new();
    let mut pen_down = false;
    for t in ticks {
        if let Some(v) = extract(t) {
            let px = plot.scale.x(t.rel_s);
            let py = plot.map_y(v);
            let cmd = if pen_down { 'L' } else { 'M' };
            let _ = write!(d, "{cmd}{px:.1},{py:.1} ");
            pen_down = true;
        } else {
            pen_down = false;
        }
    }
    d
}

fn build_gapped_area_path<F>(ticks: &[AlignedTick], extract: F, plot: PlotBox) -> String
where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    let y_base = plot.y + plot.h;
    let mut d = String::new();
    let mut seg: Vec<(f64, f64)> = Vec::new();
    let flush = |out: &mut String, pts: &mut Vec<(f64, f64)>| {
        if pts.len() >= 2 {
            let first_x = pts[0].0;
            let last_x = pts[pts.len() - 1].0;
            let _ = write!(out, "M{first_x:.1},{y_base:.1} ");
            for &(px, py) in pts.iter() {
                let _ = write!(out, "L{px:.1},{py:.1} ");
            }
            let _ = write!(out, "L{last_x:.1},{y_base:.1} Z ");
        }
        pts.clear();
    };
    for t in ticks {
        if let Some(v) = extract(t) {
            let px = plot.scale.x(t.rel_s);
            let py = plot.map_y(v);
            seg.push((px, py));
        } else {
            flush(&mut d, &mut seg);
        }
    }
    flush(&mut d, &mut seg);
    d
}

fn draw_gap_endpoint_dots<F>(
    svg: &mut String,
    ticks: &[AlignedTick],
    extract: F,
    plot: PlotBox,
    color: &str,
) where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    for (idx, t) in ticks.iter().enumerate() {
        let Some(v) = extract(t) else {
            continue;
        };
        let has_left = idx > 0 && extract(&ticks[idx - 1]).is_some();
        let has_right = idx + 1 < ticks.len() && extract(&ticks[idx + 1]).is_some();
        let prev_missing = idx > 0 && extract(&ticks[idx - 1]).is_none();
        let next_missing = idx + 1 < ticks.len() && extract(&ticks[idx + 1]).is_none();
        let isolated = !has_left && !has_right;
        if isolated || (has_left && next_missing) || (has_right && prev_missing) {
            let px = plot.scale.x(t.rel_s);
            let py = plot.map_y(v);
            let _ = writeln!(
                svg,
                r#"  <circle cx="{px:.1}" cy="{py:.1}" r="2.3" fill="{color}"/>"#,
            );
        }
    }
}

/// One series of a panel: a line that breaks where a value is missing, with
/// a dot at every end that borders such a break.
fn draw_series_line<F>(
    svg: &mut String,
    ticks: &[AlignedTick],
    extract: F,
    plot: PlotBox,
    color: &str,
    stroke_width: &str,
) where
    F: Fn(&AlignedTick) -> Option<f64>,
{
    let path = build_gapped_path(ticks, &extract, plot);
    if !path.is_empty() {
        let _ = writeln!(
            svg,
            r#"  <path d="{path}" fill="none" stroke="{color}" stroke-width="{stroke_width}" stroke-linejoin="round" stroke-linecap="round"/>"#,
        );
    }
    draw_gap_endpoint_dots(svg, ticks, &extract, plot, color);
}

/// Elapsed-time axis (`+MM:SS`) for overlays aligned on an anchor.
fn draw_rel_time_axis(svg: &mut String, span_s: f64, y: f64) {
    let step = nice_time_step(span_s, 6);
    let mut t = 0.0;
    while t <= span_s + 1e-6 {
        let x = map_x(t, span_s);
        let anchor = if x > SVG_WIDTH - PAD_RIGHT - 24.0 {
            "end"
        } else {
            "middle"
        };
        let _ = writeln!(
            svg,
            r#"  <text x="{x:.1}" y="{y:.1}" text-anchor="{anchor}" class="axis">{rel}</text>"#,
            rel = format_rel_clock(t, span_s),
        );
        t += step;
    }
}

/// `phase:train` → `train start`; `job_start` → `job start`.
fn anchor_phrase(anchor: &str) -> String {
    match anchor.strip_prefix("phase:") {
        Some(phase) => format!("{phase} start"),
        None => anchor.replace('_', " "),
    }
}

/// What a legend entry's swatch shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LegendSwatch<'a> {
    /// A filled square in a colour, or in a hatch pattern (`url(#...)`).
    Fill(&'a str),
    /// The pale min..max band behind the GPU mean line.
    Spread,
}

/// One entry of the single-run legend. The telemetry-quality entries (how
/// much of the allocation was observed) move to a second row together when
/// the legend does not fit one row.
#[derive(Debug, Clone, Copy)]
struct LegendEntry<'a> {
    swatch: LegendSwatch<'a>,
    label: &'static str,
    telemetry_quality: bool,
}

impl LegendEntry<'_> {
    /// Horizontal room of the entry: swatch, label and the gap after it.
    fn advance(&self) -> f64 {
        self.label.chars().count() as f64 * 6.4 + 28.0
    }
}

/// Legend of the single-run figure. The panels name their own series, so the
/// legend explains only the states of the GPU panel and of the state track.
fn single_run_legend(
    pal: &ThemePalette,
    with_spread: bool,
    with_partial: bool,
    cpu_only: bool,
    utilization: UtilizationShown,
) -> Vec<LegendEntry<'_>> {
    let state = |fill, label| LegendEntry {
        swatch: LegendSwatch::Fill(fill),
        label,
        telemetry_quality: false,
    };
    let quality = |fill, label| LegendEntry {
        swatch: LegendSwatch::Fill(fill),
        label,
        telemetry_quality: true,
    };
    if cpu_only {
        let mut entries = vec![state(&pal.neutrals.text_secondary, "CPU observed (no GPU)")];
        if with_partial {
            entries.push(quality("url(#hpc-hatch-partial)", "Partial telemetry"));
        }
        entries.push(quality("url(#hpc-hatch-unobserved)", "Not observed"));
        return entries;
    }
    if utilization == UtilizationShown::Never {
        let mut entries = vec![state(
            &pal.neutrals.border_control,
            "GPU observed, utilization not reported",
        )];
        if with_partial {
            entries.push(quality("url(#hpc-hatch-partial)", "Partial telemetry"));
        }
        entries.push(quality("url(#hpc-hatch-unobserved)", "Not observed"));
        return entries;
    }
    let mut entries = vec![state(&pal.telemetry.useful_compute, "Above idle threshold")];
    if with_spread {
        entries.push(LegendEntry {
            swatch: LegendSwatch::Spread,
            label: "GPU min–max",
            telemetry_quality: false,
        });
    }
    entries.push(state(&pal.telemetry.declared_idle, "Planned idle"));
    entries.push(state(&pal.telemetry.undeclared_idle, "Unplanned idle"));
    if utilization == UtilizationShown::WithUnreadStretches {
        entries.push(state(
            &pal.neutrals.border_control,
            "No utilization reading",
        ));
    }
    if with_partial {
        entries.push(quality("url(#hpc-hatch-partial)", "Partial telemetry"));
    }
    entries.push(quality("url(#hpc-hatch-unobserved)", "Not observed"));
    entries
}

/// How much of the observed run has a GPU utilization reading, which decides
/// the state-track legend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UtilizationShown {
    /// Every observed stretch has one.
    Throughout,
    /// Some observed stretches have only power or memory readings.
    WithUnreadStretches,
    /// No tick has one: the GPUs reported power or memory only.
    Never,
}

impl UtilizationShown {
    fn of(model: &SingleRunReportModel) -> Self {
        if !model.ticks.iter().any(|t| t.gpu_util_mean_pct.is_some()) {
            return Self::Never;
        }
        let observed = merge_observed_spans(&model.coverage_windows);
        let unread = model.ticks.windows(2).any(|pair| {
            let tick = &pair[0];
            tick.gpu_util_mean_pct.is_none()
                && !tick_in_partial_span(model, tick)
                && observed
                    .iter()
                    .any(|&(s0, s1)| tick.rel_s >= s0 && tick.rel_s < s1)
        });
        if unread {
            Self::WithUnreadStretches
        } else {
            Self::Throughout
        }
    }
}

/// Lays out `entries` into rows within `[left, left + width]`, returning
/// `(row_index, x)` for each entry in order.
///
/// Entries stay on one row when they all fit. Otherwise, entries wrap greedily
/// onto a new row whenever an entry would overflow `left + width`, and the
/// first telemetry-quality entry also starts a new row when preceding entries
/// are already placed on the current row.
fn layout_single_run_legend(
    entries: &[LegendEntry<'_>],
    left: f64,
    width: f64,
) -> Vec<(usize, f64)> {
    // The trailing gap after the last entry needs no room.
    let total: f64 = entries.iter().map(LegendEntry::advance).sum::<f64>() - 15.0;
    let wrapped = total > width + 1e-9;
    let mut positions = Vec::with_capacity(entries.len());
    let mut row = 0usize;
    let mut rel_x = 0.0;
    let mut started_quality = false;
    for entry in entries {
        let break_for_quality =
            wrapped && entry.telemetry_quality && !started_quality && rel_x > 0.0;
        let overflow = rel_x > 0.0 && rel_x + entry.advance() - 15.0 > width + 1e-9;
        if break_for_quality || overflow {
            row += 1;
            rel_x = 0.0;
        }
        if entry.telemetry_quality {
            started_quality = true;
        }
        positions.push((row, left + rel_x));
        rel_x += entry.advance();
    }
    positions
}

/// Rows the legend takes in a plot of `width`.
fn legend_row_count(entries: &[LegendEntry<'_>], width: f64) -> usize {
    layout_single_run_legend(entries, 0.0, width)
        .last()
        .map_or(1, |&(row, _)| row + 1)
}

fn draw_single_run_legend(
    svg: &mut String,
    pal: &ThemePalette,
    entries: &[LegendEntry<'_>],
    scale: TimeScale,
    y: f64,
) {
    for (entry, (row, x)) in
        entries
            .iter()
            .zip(layout_single_run_legend(entries, scale.left, scale.width))
    {
        let row_y = y + LEGEND_ROW_PITCH * row as f64;
        let ry = row_y - 7.5;
        match entry.swatch {
            LegendSwatch::Spread => {
                let _ = writeln!(
                    svg,
                    r#"  <rect x="{x:.1}" y="{ry:.1}" width="9" height="9" rx="2" fill="{c}" fill-opacity="0.16" stroke="{c}" stroke-width="0.7"/>"#,
                    c = pal.telemetry.useful_compute,
                );
            }
            LegendSwatch::Fill(fill) => {
                let is_amber = fill == pal.telemetry.undeclared_idle;
                let bd = if is_amber {
                    pal.attention
                        .degraded
                        .keyline
                        .as_deref()
                        .unwrap_or(&pal.neutrals.border_control)
                } else {
                    pal.neutrals.border_control.as_str()
                };
                let _ = writeln!(
                    svg,
                    r#"  <rect x="{x:.1}" y="{ry:.1}" width="9" height="9" rx="2" fill="{fill}" stroke="{bd}" stroke-width="0.7"/>"#,
                );
            }
        }
        let _ = writeln!(
            svg,
            r#"  <text x="{tx:.1}" y="{row_y:.1}" class="label">{lbl}</text>"#,
            tx = x + 13.0,
            lbl = xml_escape(entry.label),
        );
    }
}

fn map_x(rel_s: f64, span_s: f64) -> f64 {
    PAD_LEFT + PLOT_W * (rel_s / span_s).clamp(0.0, 1.0)
}

fn format_energy_opt(wh: Option<f64>) -> String {
    wh.map_or_else(
        || design_tokens().typography.null_placeholder.clone(),
        format_energy_wh,
    )
}

fn truncate_label(s: &str, max_chars: usize) -> String {
    if max_chars < 3 || s.chars().count() <= max_chars {
        return s.to_string();
    }
    let keep = max_chars.saturating_sub(1);
    let prefix: String = s.chars().take(keep).collect();
    format!("{prefix}…")
}

#[cfg(test)]
#[path = "svg_tests.rs"]
mod tests;
