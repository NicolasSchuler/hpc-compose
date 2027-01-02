//! Factor-level dot/interval panels, beeswarm jittering, axis scaling, and
//! level-panel captions shared by full-width and column comparison figures.

use std::fmt::Write as _;

use crate::design_tokens::DesignTokens;
use crate::domain::middle_ellipsis;

use super::super::comparison::{
    AggregateSummaryKind, CROWDED_RUN_COUNT, ComparisonReportModel, GroupMeanSeries,
    MIN_RUNS_PER_LEVEL_FOR_CI, MetricAggregate, RunInclusionStatus, fixed,
};
use super::super::xml::escape_xml_text as xml_escape;
use super::primitives::{
    FULL_AXIS_TARGET_INTERVALS, MONO_CHAR_W, PanelBounds, SUBTITLE_MAX_CHARS,
    format_tick_num_with_step, min_max_f64, nice_step, tick_spacing, wrap_words,
};

/// Strips a delimiter-terminated shared prefix (such as `s3-lmeval-` or `s1b-`)
/// from a group of level labels when at least one label exceeds `budget` chars,
/// returning the shortened labels and the stripped prefix (if any).
pub(super) fn shorten_level_labels(
    labels: &[&str],
    budget: usize,
) -> (Vec<String>, Option<String>) {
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
pub(super) fn level_panel_axis_layout(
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

/// Narrowest column of a level panel that has room for "not comparable";
/// narrower ones say "n/c", which a note under the figure spells out.
pub(super) const NOT_COMPARABLE_W: f64 = 88.0;
/// Plot height of the level panels of the comparison figure.
pub(super) const LEVEL_PANEL_H: f64 = 118.0;
/// Space between two level panels; it holds the tick labels of the right one.
pub(super) const LEVEL_PANEL_GAP: f64 = 54.0;

/// One metric of the level panels.
pub(super) struct LevelPanelMetric {
    pub(super) metric: &'static str,
    pub(super) title: &'static str,
    /// Fixed axis maximum, for a metric with a natural one.
    pub(super) axis_max: Option<f64>,
    pub(super) value: fn(&RunInclusionStatus) -> Option<f64>,
}

/// The metrics of the level panels, left to right: the ones the verdict is
/// decided on.
pub(super) const LEVEL_PANEL_METRICS: [LevelPanelMetric; 3] = [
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
pub(super) fn level_panel_title(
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
pub(super) struct LevelGroup<'a> {
    /// Tick label under the column: the level value.
    pub(super) label: String,
    /// `group_label` of the aggregates of this column.
    pub(super) aggregate_key: String,
    /// Color index (position of the level).
    pub(super) series_index: usize,
    pub(super) runs: Vec<&'a RunInclusionStatus>,
}

impl LevelGroup<'_> {
    pub(super) fn counted(&self) -> usize {
        self.runs.iter().filter(|r| r.included_by_default).count()
    }
}

/// Mean traces the overlay draws thick: of the color groups, or of the levels
/// of the primary factor.
pub(super) fn overlay_means(model: &ComparisonReportModel) -> &[GroupMeanSeries] {
    match &model.run_grouping {
        Some(grouping) => &grouping.means,
        None => &model.overlay.group_means,
    }
}

/// Aggregates of the columns of the level panels, found by their
/// `aggregate_key`.
pub(super) fn panel_aggregates(model: &ComparisonReportModel) -> &[MetricAggregate] {
    match &model.run_grouping {
        Some(grouping) => &grouping.aggregates,
        None => &model.aggregates,
    }
}

/// What the columns of the level panels differ in, if there are several.
pub(super) fn level_axis_name(model: &ComparisonReportModel) -> Option<&str> {
    let grouping = model.run_grouping.as_ref().filter(|g| g.levels.len() > 1);
    model
        .factor_name
        .as_deref()
        .or(grouping.map(|g| g.label.as_str()))
}

/// `1 run`, `12 runs`.
pub(super) fn run_count_label(count: usize) -> String {
    format!("{count} run{}", if count == 1 { "" } else { "s" })
}

/// Sideways offsets that keep dots of diameter `dot` at the given positions
/// along the value axis from covering each other: each dot takes the free
/// place nearest the middle, and where `max_offset` leaves none, the place
/// with the most room. The report page draws its strips by the same rule.
pub(super) fn beeswarm_offsets(positions: &[f64], dot: f64, max_offset: f64) -> Vec<f64> {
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
pub(super) fn level_groups(model: &ComparisonReportModel) -> Vec<LevelGroup<'_>> {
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
pub(super) fn level_interval(agg: &MetricAggregate) -> (Option<f64>, Option<(f64, f64)>) {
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
pub(super) fn level_value_label(value: f64, lower_bound: bool) -> String {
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
pub(super) fn level_aggregate<'m>(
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
pub(super) struct LevelPanelAxis {
    pub(super) floor: f64,
    pub(super) ceil: f64,
    pub(super) ticks: Vec<f64>,
}

/// The value axis of a level panel. It covers the runs, the level means and
/// the interval ends, with headroom above for the value label. The panels
/// show positions (dots, a diamond, an interval), not lengths from zero, so
/// the axis starts at zero only when zero is close to the data anyway;
/// otherwise it starts just below the smallest value, and a 95 % interval of
/// a few per cent stays visible instead of shrinking to a pixel.
pub(super) fn level_panel_axis(
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
    metric: &LevelPanelMetric,
) -> LevelPanelAxis {
    level_panel_axis_with_intervals(model, groups, metric, FULL_AXIS_TARGET_INTERVALS)
}

pub(super) fn level_panel_axis_with_intervals(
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
pub(super) fn level_axis_for_values(values: &[f64], axis_max: Option<f64>) -> LevelPanelAxis {
    level_axis_for_values_with_intervals(values, axis_max, FULL_AXIS_TARGET_INTERVALS)
}

pub(super) fn level_axis_for_values_with_intervals(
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

/// Draws one level panel: for each level the runs as dots (hollow when not
/// counted), the mean of the counted runs as a diamond, and next to it a
/// capped bar for a 95 % CI or a dotted bar for an observed range.
pub(super) fn draw_level_panel(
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
pub(super) fn level_panel_caption(
    model: &ComparisonReportModel,
    groups: &[LevelGroup<'_>],
) -> Vec<String> {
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
pub(super) fn level_panel_caption_lines(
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
