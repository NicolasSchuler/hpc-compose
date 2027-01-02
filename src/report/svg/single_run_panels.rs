//! Single-run figure titles, captions, phase labels, service swimlanes,
//! GPU-state span collectors, and legend layout helpers.

use std::fmt::Write as _;

use crate::design_tokens::{ThemePalette, design_tokens};
use crate::domain::middle_ellipsis;
use crate::insight::run_telemetry::{AlignedTick, SamplingAdequacyTier};
use crate::job::{AllocationEvidence, format_uptime_pct_floor};

use super::super::series::{
    ReportPhaseBand, ReportServiceLane, ServiceLaneStatus, SingleRunReportModel, TotalsEvidence,
    format_duration_short, format_energy_wh, sampling_adequacy_for_model,
};
use super::super::xml::escape_xml_text as xml_escape;
use super::primitives::{
    LANE_PITCH, LEGEND_ROW_PITCH, TimeScale, merge_observed_spans, service_label_max_chars,
    truncate_label, wrap_words,
};

#[cfg(test)]
pub(super) fn phase_label(band: &ReportPhaseBand, max_chars: usize) -> String {
    scoped_phase_label(band, &band.name, EnergyScope::Total, max_chars)
}

/// How a phase total may be stated: as a total, as a lower bound (the phase
/// has stretches without telemetry), or as what the observed GPUs used (the
/// allocation never reported as a whole).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EnergyScope {
    Total,
    LowerBound,
    ObservedGpus,
}

/// Display name of a phase: the built-in phases read as plain stages, a
/// startup that never completed says so. Declared phases keep their name.
pub(super) fn phase_display_name(name: &str, startup_incomplete: bool) -> &str {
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
pub(super) fn phase_energy_scope(
    model: &SingleRunReportModel,
    band: &ReportPhaseBand,
) -> EnergyScope {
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
pub(super) fn scoped_phase_label(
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
pub(super) fn evidence_phrase(class: AllocationEvidence) -> &'static str {
    match class {
        AllocationEvidence::Complete => "complete (no gaps)",
        AllocationEvidence::LowerBound => "lower bound",
        AllocationEvidence::PartialNodeScope => "not stated (partial node coverage)",
    }
}

/// States the evidence class of the two allocation-wide totals of a run.
pub(super) fn evidence_caption(evidence: TotalsEvidence) -> String {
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
pub(super) fn figure_caption(model: &SingleRunReportModel, max_chars: usize) -> Vec<String> {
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

pub(super) fn figure_title(model: &SingleRunReportModel) -> String {
    let job = format!("Job {}", model.job_id);
    if model.display_name.is_empty() || model.display_name == job {
        job
    } else {
        format!("{} · {job}", model.display_name)
    }
}

/// [`figure_title`] in at most `max_chars`: a long run name loses its middle,
/// the job id is never shortened.
pub(super) fn fitted_figure_title(model: &SingleRunReportModel, max_chars: usize) -> String {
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

/// Two caption lines stating what the sampler could and could not resolve,
/// aligned with `allocation_evidence`.
pub(super) fn sampling_caption(model: &SingleRunReportModel) -> [String; 2] {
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
pub(super) fn observed_nodes_text(observed: usize, expected: usize) -> String {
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
pub(super) fn build_band_path(
    ticks: &[AlignedTick],
    scale: TimeScale,
    y: f64,
    h: f64,
    y_max: f64,
) -> String {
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
pub(super) fn draw_service_lanes(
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
pub(super) fn collect_declared_idle_spans(model: &SingleRunReportModel) -> Vec<(f64, f64)> {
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
pub(super) fn collect_undeclared_idle_spans(model: &SingleRunReportModel) -> Vec<(f64, f64)> {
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
pub(super) fn collect_above_idle_spans(model: &SingleRunReportModel) -> Vec<(f64, f64)> {
    collect_tick_spans(model, |tick| {
        tick.gpu_util_mean_pct
            .is_some_and(|util| util > model.idle_threshold_pct)
            && !tick_in_partial_span(model, tick)
    })
}

/// What a legend entry's swatch shows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LegendSwatch<'a> {
    /// A filled square in a colour, or in a hatch pattern (`url(#...)`).
    Fill(&'a str),
    /// The pale min..max band behind the GPU mean line.
    Spread,
}

/// One entry of the single-run legend. The telemetry-quality entries (how
/// much of the allocation was observed) move to a second row together when
/// the legend does not fit one row.
#[derive(Debug, Clone, Copy)]
pub(super) struct LegendEntry<'a> {
    pub(super) swatch: LegendSwatch<'a>,
    pub(super) label: &'static str,
    telemetry_quality: bool,
}

impl LegendEntry<'_> {
    /// Horizontal room of the entry: swatch, label and the gap after it.
    pub(super) fn advance(&self) -> f64 {
        self.label.chars().count() as f64 * 6.4 + 28.0
    }
}

/// Legend of the single-run figure. The panels name their own series, so the
/// legend explains only the states of the GPU panel and of the state track.
pub(super) fn single_run_legend(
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
pub(super) enum UtilizationShown {
    /// Every observed stretch has one.
    Throughout,
    /// Some observed stretches have only power or memory readings.
    WithUnreadStretches,
    /// No tick has one: the GPUs reported power or memory only.
    Never,
}

impl UtilizationShown {
    pub(super) fn of(model: &SingleRunReportModel) -> Self {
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
pub(super) fn layout_single_run_legend(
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
pub(super) fn legend_row_count(entries: &[LegendEntry<'_>], width: f64) -> usize {
    layout_single_run_legend(entries, 0.0, width)
        .last()
        .map_or(1, |&(row, _)| row + 1)
}

pub(super) fn draw_single_run_legend(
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
