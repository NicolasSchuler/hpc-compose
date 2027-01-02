//! Finished-run and live node coverage tracks for the telemetry panel.

use super::series::{CellKind, ChartView, paint_cells, resample_span};
use crate::insight::run_telemetry::{best_observed_fraction, window_is_partial};
use crate::term::StyleContext;
use crate::watch_ui::telemetry::{FinishedRun, TelemetryTickSample};
use crate::watch_ui::widgets::RenderStyle;

/// Horizontal column geometry shared by finished and live NODES tracks.
#[derive(Debug, Clone, Copy)]
pub(super) struct TrackGeometry {
    pub(super) plot_cells: usize,
    pub(super) widen: usize,
    pub(super) total_cells: usize,
}

/// Collector cadence and primary-source configuration for a live NODES track.
#[derive(Debug, Clone, Copy)]
pub(super) struct LiveTrackConfig {
    pub(super) gpu_primary: bool,
    pub(super) nominal_interval: u64,
    pub(super) resample_interval: u64,
}

/// Renders the finished-run NODES track directly from `run.coverage_windows`,
/// matching the HTML report's coverage timeline, left-aligned across
/// `geom.plot_cells * geom.widen` with trailing blank padding up to
/// `geom.total_cells`.
pub(super) fn render_finished_nodes_track(
    run: &FinishedRun,
    start_unix: u64,
    span: f64,
    geom: TrackGeometry,
    rs: RenderStyle<'_>,
) -> (String, bool) {
    let best = best_observed_fraction(&run.coverage_windows);
    let slots = if geom.widen > 1 {
        geom.plot_cells
    } else {
        geom.plot_cells * 2
    };
    let slot_width = (span / slots as f64).max(f64::EPSILON);
    let chart_end = start_unix as f64 + span;
    let nominal = run.headline.interval_seconds.max(1) as f64;
    let last_idx = run.coverage_windows.len().saturating_sub(1);
    let mut coverage_slots = Vec::with_capacity(geom.plot_cells * geom.widen * 2);
    for slot in 0..slots {
        let slot_lo = start_unix as f64 + slot as f64 * slot_width;
        let slot_hi = slot_lo + slot_width;
        let mut covered = 0.0f64;
        let mut has_partial = false;
        for (idx, window) in run.coverage_windows.iter().enumerate() {
            if window.observed_fraction <= 0.0 {
                continue;
            }
            let w_start = window.start_unix as f64;
            let mut w_end = window.end_unix as f64;
            // Extend the final window over <= 1 nominal interval of chart-end
            // rounding slack when it reaches `t_end_unix`, so a 100%-covered
            // run does not get a spurious trailing hatch cell.
            if idx == last_idx
                && window.end_unix >= run.t_end_unix
                && chart_end <= (window.end_unix as f64 + nominal)
            {
                w_end = w_end.max(chart_end);
            }
            if w_end <= slot_lo || w_start >= slot_hi {
                continue;
            }
            let overlap = (w_end.min(slot_hi) - w_start.max(slot_lo)).max(0.0);
            if overlap > 0.0 {
                covered += overlap;
                if window_is_partial(window, best) {
                    has_partial = true;
                }
            }
        }
        let uncovered = (slot_width - covered).max(0.0);
        let level = if covered <= 1e-6 || (uncovered > 1e-6 && uncovered >= slot_width * 0.5) {
            None
        } else if has_partial || uncovered >= nominal {
            Some(1.0)
        } else {
            Some(2.0)
        };
        if geom.widen > 1 {
            coverage_slots.extend(std::iter::repeat_n(level, geom.widen * 2));
        } else {
            coverage_slots.push(level);
        }
    }
    paint_coverage(&coverage_slots, geom.total_cells, rs)
}

/// Renders the live NODES track from history samples, ignoring standalone
/// staggered CPU-only ticks on GPU-primary runs when a GPU tick exists strictly
/// closer than `cfg.nominal_interval`, left-aligned across
/// `geom.plot_cells * geom.widen` with trailing blank padding up to
/// `geom.total_cells`.
pub(super) fn render_live_nodes_track(
    samples: &[TelemetryTickSample],
    view: &ChartView<'_>,
    cfg: LiveTrackConfig,
    geom: TrackGeometry,
    rs: RenderStyle<'_>,
) -> (String, bool) {
    let nominal = cfg.nominal_interval.max(1) as f64;
    let gpu_offsets: Vec<f64> = if cfg.gpu_primary {
        samples
            .iter()
            .zip(&view.offsets)
            .filter_map(|(sample, &offset)| sample.has_gpu_reading().then_some(offset))
            .collect()
    } else {
        Vec::new()
    };
    let mut filtered_offsets = Vec::with_capacity(samples.len());
    let mut coverage = Vec::with_capacity(samples.len());
    for (sample, &offset) in samples.iter().zip(&view.offsets) {
        if cfg.gpu_primary && !sample.has_gpu_reading() && sample.cpu_util_pct.is_some() {
            // Skip staggered standalone CPU-only ticks when a GPU tick exists
            // strictly within `< nominal_interval`; real GPU outages at
            // `>= nominal_interval` remain visible as gaps.
            let pos = gpu_offsets.partition_point(|&gpu_off| gpu_off < offset);
            let near_left = pos
                .checked_sub(1)
                .is_some_and(|idx| (offset - gpu_offsets[idx]).abs() < nominal);
            let near_right = gpu_offsets
                .get(pos)
                .is_some_and(|&gpu_off| (gpu_off - offset).abs() < nominal);
            if near_left || near_right {
                continue;
            }
        }
        filtered_offsets.push(offset);
        coverage.push(Some(if sample.primary_missing(cfg.gpu_primary) {
            0.0
        } else if sample.is_partial() {
            1.0
        } else {
            2.0
        }));
    }
    let coverage_slots = if geom.widen > 1 {
        resample_span(
            &filtered_offsets,
            &coverage,
            cfg.resample_interval.max(1),
            view.span,
            geom.plot_cells,
        )
        .into_iter()
        .flat_map(|level| std::iter::repeat_n(level, geom.widen * 2))
        .collect()
    } else {
        resample_span(
            &filtered_offsets,
            &coverage,
            cfg.resample_interval.max(1),
            view.span,
            geom.plot_cells * 2,
        )
    };
    paint_coverage(&coverage_slots, geom.total_cells, rs)
}

/// Draws coverage levels, two per cell (2 observed, 1 partial, `None` not
/// observed), as the NODES track, and says whether any cell is partial. A
/// cell is only as observed as its worse half: a half without readings makes
/// the whole cell read not observed.
fn paint_coverage(
    levels: &[Option<f64>],
    total_cells: usize,
    rs: RenderStyle<'_>,
) -> (String, bool) {
    let g = rs.glyphs;
    let cells = levels
        .chunks(2)
        .map(|halves| {
            let worst = halves
                .iter()
                .try_fold(f64::INFINITY, |worst, level| level.map(|l| worst.min(l)));
            match worst {
                Some(level) if level >= 2.0 => (CellKind::Observed, g.hbar),
                Some(level) if level >= 1.0 => (CellKind::Partial, g.shade),
                _ => (CellKind::CoverageGap, g.hatch),
            }
        })
        .collect::<Vec<_>>();
    let any_partial = cells.iter().any(|(kind, _)| *kind == CellKind::Partial);
    let track = paint_cells(&cells, total_cells, StyleContext::muted, rs.style);
    (track, any_partial)
}
