//! Comparison SVG, column comparison SVG, end-label collision, and primitives tests.

use crate::design_tokens::design_tokens;
use crate::insight::run_telemetry::{AlignedTick, CoverageWindow};

use super::super::super::comparison::{AggregateSummaryKind, MetricAggregate, OverlayMetricKind};
use super::super::super::test_fixtures::{FixtureRun, write_tracked_job};
use super::super::comparison::{overlay_path, render_comparison_svg};
use super::super::comparison_column::{
    COLUMN_FIGURE_WIDTH_MM, COLUMN_SVG_WIDTH, COLUMN_TICK_MIN_GUTTER, SUB_CHAR_W,
    render_comparison_column_svg,
};
use super::super::level_panels::{
    level_groups, level_interval, level_panel_caption, level_value_label, shorten_level_labels,
};
use super::super::primitives::{
    FULL_FIGURE_WIDTH_MM, MONO_CHAR_W, PAD_LEFT, PLOT_W, SVG_WIDTH, TimeScale, anchor_phrase,
    draw_end_labels, draw_outage_hatches, format_energy_opt, format_rel_clock, format_tick_num,
    format_utc_clock, nice_ticks, nice_time_step, outage_span_tuples, printed_points,
    series_dash_attr, truncate_label, wrap_words,
};
use super::super::single_run_panels::{build_band_path, observed_nodes_text};

#[test]
fn svg_helpers_cover_outage_pills_nice_ticks_and_aggregate_captions() {
    // Cover all nice_ticks step buckets and degenerate inputs.
    let (c0, t0) = nice_ticks(0.0, 3);
    assert!(c0 >= 1.0 && !t0.is_empty());
    for val in [3.0, 5.5, 7.2, 13.0, 27.0] {
        let (ceil, ticks) = nice_ticks(val, 3);
        assert!(ceil >= val && ticks.len() >= 2);
    }
    assert_eq!(format_tick_num(2.5, " Wh"), "2.5 Wh");
    assert_eq!(format_energy_opt(Some(150.0)), "150.0 Wh");
    assert_eq!(format_energy_opt(Some(4.25)), "4.25 Wh");
    assert_eq!(truncate_label("abcdefghij", 5), "abcd\u{2026}");
    assert_eq!(series_dash_attr(false, &[]), r#" stroke-dasharray="2,3""#);
    assert_eq!(series_dash_attr(true, &[]), "");
    assert_eq!(
        series_dash_attr(true, &[6, 3]),
        r#" stroke-dasharray="6,3""#
    );

    // Cover wide, medium, narrow, and merged outage spans.
    let pal = &design_tokens().palettes.light;
    let mk = |s: f64, e: f64| CoverageWindow {
        start_unix: s as u64,
        end_unix: e as u64,
        start_rel_s: s,
        end_rel_s: e,
        observed_fraction: 0.0,
        collector: "gpu".to_string(),
        scope: "unknown".to_string(),
        degraded: true,
        reason: Some("timeout".to_string()),
    };
    let scale = TimeScale::from_left(PAD_LEFT, 100.0);
    let hatches = |windows: &[CoverageWindow]| {
        let mut svg = String::new();
        draw_outage_hatches(
            &mut svg,
            pal,
            &outage_span_tuples(windows),
            scale,
            10.0,
            80.0,
            true,
        );
        svg
    };
    assert!(hatches(&[mk(0.0, 20.0), mk(20.0, 40.0)]).contains("no telemetry · 40s"));
    assert!(hatches(&[mk(0.0, 90.0)]).contains("no telemetry · 1m 30s"));
    assert!(hatches(&[mk(0.0, 16.0)]).contains(">no telemetry<"));
    assert!(!hatches(&[mk(0.0, 5.0)]).contains("no telemetry"));
    // A stretch some nodes reported is no outage.
    let mut half_observed = mk(0.0, 40.0);
    half_observed.observed_fraction = 0.5;
    assert!(outage_span_tuples(&[half_observed]).is_empty());

    // What a level panel draws for an aggregate: a CI from three runs,
    // a range for two, the value alone for one, nothing when the runs
    // are not comparable.
    let base_agg = MetricAggregate {
        metric: "gpu_energy_wh".to_string(),
        unit: "Wh".to_string(),
        group_label: "all".to_string(),
        included_count: 3,
        total_count: 4,
        comparable: true,
        not_comparable_reason: None,
        summary_kind: AggregateSummaryKind::Ci95,
        mean: Some(10.0),
        std_dev: Some(0.6),
        ci95_half_width: Some(1.5),
        min: Some(8.0),
        max: Some(12.0),
        lower_bound: false,
    };
    assert_eq!(level_interval(&base_agg), (Some(10.0), Some((8.5, 11.5))));
    let mut range_agg = base_agg.clone();
    range_agg.summary_kind = AggregateSummaryKind::RangeOnly;
    assert_eq!(level_interval(&range_agg), (Some(10.0), Some((8.0, 12.0))));
    let mut indiv_agg = base_agg.clone();
    indiv_agg.summary_kind = AggregateSummaryKind::IndividualOnly;
    assert_eq!(level_interval(&indiv_agg), (Some(10.0), None));
    let mut nc_agg = base_agg;
    nc_agg.comparable = false;
    assert_eq!(level_interval(&nc_agg), (None, None));
    assert_eq!(level_value_label(1456.33, false), "1456");
    assert_eq!(level_value_label(64.93, false), "64.9");
    assert_eq!(level_value_label(3.456, true), "≥ 3.46");
}

#[test]
fn comparison_figure_groups_runs_by_factor_level_and_keeps_caption_contract() {
    let tmp = tempfile::tempdir().expect("tempdir");
    for (job_id, gpu_model, tp_size, failed, power_w) in [
        ("92001", "NVIDIA A100-80GB", "1", false, 200.0),
        ("92002", "NVIDIA A100-80GB", "2", false, 240.0),
        ("92003", "NVIDIA H100-80GB", "2", false, 280.0),
        ("92004", "NVIDIA A100-80GB", "2", true, 210.0),
    ] {
        let mut run = FixtureRun::new(job_id);
        run.gpu_model = gpu_model.to_string();
        run.tp_size = tp_size.to_string();
        run.failed = failed;
        run.with_outage = failed;
        run.power_w = power_w;
        write_tracked_job(tmp.path(), &run);
    }
    let ids: Vec<String> = ["92001", "92002", "92003", "92004"]
        .iter()
        .map(|s| s.to_string())
        .collect();
    let model = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("load comparison model");
    let svg = render_comparison_svg(&model, "hpc-compose diff --svg");
    assert!(svg.contains(">fixture-bench · comparison by TP_SIZE</text>"));
    // The verdict sentence is the subtitle, wrapped, and names the
    // confounder; no separate confounder pill repeats it.
    assert!(svg.contains(">Wall time is "), "{svg}");
    assert!(svg.contains("the GPU model also differs"), "{svg}");
    assert!(!svg.contains("confounder"), "{svg}");
    assert!(svg.contains("3 of 4 runs counted  ·  2025-12-07 UTC  ·  traces aligned at eval start, resampled every 5 s"));
    // Three panels, one per verdict metric, with the same levels.
    for title in ["Wall time (s)", "GPU energy (Wh)", "GPU utilization (%)"] {
        assert!(
            svg.contains(&format!(r#"class="panel-title">{title}</text>"#)),
            "{title}"
        );
    }
    assert_eq!(svg.matches(r#"class="axis-sub">TP_SIZE</text>"#).count(), 3);
    assert_eq!(svg.matches(r#"class="axis-sub">n = 1</text>"#).count(), 3);
    assert_eq!(svg.matches(r#"class="axis-sub">n = 2</text>"#).count(), 3);
    // The caption states n per level and the evidence rule: two counted
    // runs give a range, and no confidence interval is claimed.
    assert!(svg.contains(">n per level: TP_SIZE=1: 1 of 1 run · TP_SIZE=2: 2 of 3 runs.</text>"));
    assert!(
        svg.contains(
            "Dotted bars: observed range (fewer than 3 counted runs per level, so no CI)."
        )
    );
    assert!(!svg.contains("95 % Student-t CI"), "{svg}");
    assert!(svg.contains("hollow: not counted"));
    // The level with one counted run has no bar, and the caption says so.
    let caption = level_panel_caption(&model, &level_groups(&model)).join(" ");
    assert!(caption.contains("One counted run: no bar."), "{caption}");
    assert!(
        svg.contains(r#"stroke-dasharray="2,2""#),
        "range bars are dotted"
    );
    assert!(svg.contains(">not counted</text>"));
    assert!(svg.contains("have identical GPU % traces"));
    assert!(
        svg.contains("stroke-width=\"2.4\""),
        "level mean traces are drawn thick"
    );
    assert!(!svg.contains("style=\""));
    assert!(!svg.to_lowercase().contains("coverage"), "{svg}");

    // Three counted runs in a level give that level a capped CI bar, and
    // the caption says which bar is which.
    let mut third = FixtureRun::new("92005");
    third.tp_size = "2".to_string();
    third.power_w = 250.0;
    write_tracked_job(tmp.path(), &third);
    let mut five = ids.clone();
    five.push("92005".to_string());
    let with_ci = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &five,
        Some("services.app.environment.TP_SIZE"),
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("load 5-run comparison model");
    let svg = render_comparison_svg(&with_ci, "hpc-compose diff --svg");
    assert!(svg.contains(">n per level: TP_SIZE=1: 1 of 1 run · TP_SIZE=2: 3 of 4 runs.</text>"));
    assert!(
        svg.contains("Capped bars: 95 % Student-t CI of the level mean (3 or more counted runs).")
    );
    assert!(!svg.contains("Dotted bars"), "{svg}");

    // Without a factor (a requested path that does not differ selects
    // none) the panels show one column of all runs and the legend lists
    // the runs.
    let unfactored = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.image"),
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("load unfactored comparison model");
    assert!(unfactored.selected_factor.is_none());
    let groups = level_groups(&unfactored);
    assert_eq!(groups.len(), 1);
    assert_eq!((groups[0].runs.len(), groups[0].counted()), (4, 3));
    let svg = render_comparison_svg(&unfactored, "hpc-compose diff --svg");
    assert!(svg.contains(">fixture-bench · comparison of 4 runs</text>"));
    // The figure says which factor was asked for and why it is unusable.
    assert!(
        svg.contains(">The runs are described but not compared: --factor services.app.image"),
        "{svg}"
    );
    assert!(svg.contains("has the same value in every run."), "{svg}");
    assert!(svg.contains(">n per level: all runs: 3 of 4 runs.</text>"));
    assert!(svg.contains(">92004</text>"), "the legend lists every run");
    let caption = level_panel_caption(&unfactored, &groups).join(" ");
    assert!(!caption.contains("One counted run"), "{caption}");
}

#[test]
fn comparison_figures_print_at_paper_column_widths_with_legible_text_and_observed_totals() {
    let tmp = tempfile::tempdir().expect("tempdir");
    for (job_id, tp_size, power_w) in [
        ("93001", "1", 200.0),
        ("93002", "1", 210.0),
        ("93003", "1", 205.0),
        ("93004", "2", 240.0),
        ("93005", "2", 250.0),
        ("93006", "2", 245.0),
    ] {
        let mut run = FixtureRun::new(job_id);
        run.tp_size = tp_size.to_string();
        run.power_w = power_w;
        write_tracked_job(tmp.path(), &run);
    }
    let ids: Vec<String> = (93001..=93006).map(|id| id.to_string()).collect();
    let mut model = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("load 6-run comparison model");
    let full = render_comparison_svg(&model, "hpc-compose diff --svg");
    let column = render_comparison_column_svg(&model, "hpc-compose diff --svg");
    let smallest_font = |svg: &str| {
        svg.split("font-size: ")
            .skip(1)
            .filter_map(|rest| rest.split("px").next()?.parse::<f64>().ok())
            .fold(f64::INFINITY, f64::min)
    };
    for (svg, units, width_mm) in [
        (&full, SVG_WIDTH, FULL_FIGURE_WIDTH_MM),
        (&column, COLUMN_SVG_WIDTH, COLUMN_FIGURE_WIDTH_MM),
    ] {
        assert!(
            svg.contains(&format!(r#"width="{width_mm:.0}mm""#)),
            "{width_mm} mm: {svg}"
        );
        assert!(
            svg.contains(&format!(r#"viewBox="0 0 {units:.0} "#)),
            "{svg}"
        );
        let points = printed_points(smallest_font(svg), units, width_mm);
        assert!(
            points >= 7.0,
            "{width_mm} mm figure prints {points:.1} pt text"
        );
    }
    for title in ["Wall time (s)", "GPU energy (Wh)", "GPU utilization (%)"] {
        assert!(column.contains(&format!(r#"class="panel-title">{title}</text>"#)));
    }
    assert_eq!(column.matches(">n = 3 · reference</text>").count(), 3);

    for aggregate in model
        .aggregates
        .iter_mut()
        .filter(|a| a.metric == "gpu_energy_wh")
    {
        aggregate.lower_bound = true;
    }
    for svg in [
        render_comparison_svg(&model, "hpc-compose diff --svg"),
        render_comparison_column_svg(&model, "hpc-compose diff --svg"),
    ] {
        assert!(
            svg.contains(r#"class="panel-title">Observed GPU energy (Wh)</text>"#),
            "{svg}"
        );
        assert!(svg.contains(r#"class="panel-title">Wall time (s)</text>"#));
    }
}

#[test]
fn figure_text_helpers_wrap_label_and_format_clock_times() {
    assert_eq!(wrap_words("short text", 20, 2), ["short text"]);
    assert_eq!(
        wrap_words("alpha beta gamma delta", 11, 2),
        ["alpha beta", "gamma delta"]
    );
    let clipped = wrap_words("one two three four five six", 9, 2);
    assert_eq!(clipped[0], "one two");
    assert!(clipped[1].ends_with('…') && clipped[1].chars().count() <= 9);
    assert!(wrap_words("", 10, 2).is_empty());

    assert_eq!(nice_time_step(60.0, 6), 10.0);
    assert_eq!(nice_time_step(3.0, 6), 1.0);
    assert_eq!(nice_time_step(7200.0, 6), 1200.0);
    assert_eq!(nice_time_step(1_000_000.0, 6), 172_800.0);
    assert_eq!(format_rel_clock(75.0, 600.0), "+01:15");
    assert_eq!(format_rel_clock(3725.0, 7200.0), "+1:02:05");
    assert_eq!(format_utc_clock(1_765_100_000), "09:33:20");
    assert_eq!(observed_nodes_text(2, 2), "2/2 nodes observed");
    assert_eq!(observed_nodes_text(2, 1), "2 nodes observed");
    assert_eq!(observed_nodes_text(1, 0), "1 node observed");
    assert_eq!(anchor_phrase("phase:train"), "train start");
    assert_eq!(anchor_phrase("all_services_ready"), "all services ready");

    let tick = |rel: f64, lo: Option<f64>, hi: Option<f64>| AlignedTick {
        bucket: None,
        ts_unix: rel as u64,
        rel_s: rel,
        gpu_util_mean_pct: lo,
        gpu_util_min_pct: lo,
        gpu_util_max_pct: hi,
        vram_used_mib: None,
        gpu_power_total_w: None,
        cpu_util_mean_pct: None,
    };
    let band = build_band_path(
        &[
            tick(0.0, Some(10.0), Some(50.0)),
            tick(5.0, Some(20.0), Some(60.0)),
            tick(10.0, None, None),
            tick(15.0, Some(30.0), Some(70.0)),
            tick(20.0, Some(30.0), Some(90.0)),
        ],
        TimeScale::from_left(PAD_LEFT, 20.0),
        0.0,
        100.0,
        100.0,
    );
    assert_eq!(band.matches('Z').count(), 2);

    let (d, last) = overlay_path(
        &[Some(50.0), None, Some(100.0)],
        &[0.0, 5.0, 10.0],
        10.0,
        0.0,
        100.0,
    );
    assert_eq!(d.matches('M').count(), 2);
    assert_eq!(last, Some((PAD_LEFT + PLOT_W, 0.0)));
}

#[test]
fn end_labels_at_bottom_stay_inside_plot_frame_and_keep_spacing() {
    let pal = &design_tokens().palettes.light;
    let plot_y = 100.0;
    let plot_h = 132.0;
    let bottom_y = plot_y + plot_h;
    let labels = vec![
        (690.0, bottom_y, "TP=1".to_string()),
        (690.0, bottom_y, "TP=2".to_string()),
        (690.0, bottom_y, "TP=4".to_string()),
        (690.0, bottom_y, "TP=8".to_string()),
    ];
    let mut svg = String::new();
    draw_end_labels(&mut svg, pal, labels, plot_y, plot_h);
    let ys: Vec<f64> = svg
        .lines()
        .filter(|l| l.contains("<text "))
        .map(|l| {
            l.split("y=\"")
                .nth(1)
                .expect("y attr")
                .split('"')
                .next()
                .expect("y val")
                .parse::<f64>()
                .expect("y f64")
        })
        .collect();
    assert_eq!(ys.len(), 4, "{svg}");
    for &y in &ys {
        assert!(
            y >= plot_y + 9.0 - 1e-6 && y <= plot_y + plot_h - 2.0 + 1e-6,
            "end label y={y} escaped plot frame [{}, {}]",
            plot_y + 9.0,
            plot_y + plot_h - 2.0
        );
    }
    for pair in ys.windows(2) {
        assert!(
            pair[1] - pair[0] >= 11.0 - 1e-6,
            "stacked end labels collided: {ys:?}"
        );
    }
}

#[test]
fn comparison_column_svg_keeps_large_values_and_horizontal_ticks_non_overlapping() {
    let tmp = tempfile::tempdir().expect("tempdir");
    for (idx, (id, tp)) in [
        ("94201", "1"),
        ("94202", "1"),
        ("94203", "1"),
        ("94204", "2"),
        ("94205", "2"),
        ("94206", "2"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut run = FixtureRun::new(id);
        run.tp_size = tp.to_string();
        run.power_w = if tp == "1" { 200.0 } else { 150.0 } + (idx % 3) as f64;
        write_tracked_job(tmp.path(), &run);
    }
    let ids: Vec<String> = (94201..=94206).map(|id| id.to_string()).collect();
    let mut model = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("load comparison model");
    for (idx, inc) in model.run_inclusions.iter_mut().enumerate() {
        let bump = (idx % 3) as f64 * 1_500.0;
        if inc.factor_value.as_deref() == Some("1") {
            inc.wall_seconds = Some(125_000.0 + bump);
            inc.gpu_energy_wh = Some(1_250_000.0 + bump * 10.0);
        } else {
            inc.wall_seconds = Some(152_000.0 + bump);
            inc.gpu_energy_wh = Some(1_520_000.0 + bump * 10.0);
        }
    }
    for agg in &mut model.aggregates {
        if agg.metric == "wall_seconds" {
            let base = if agg.group_label == "1" {
                126_500.0
            } else {
                153_500.0
            };
            agg.mean = Some(base);
            agg.ci95_half_width = Some(2_000.0);
            agg.min = Some(base - 1_500.0);
            agg.max = Some(base + 1_500.0);
        } else if agg.metric == "gpu_energy_wh" {
            let base = if agg.group_label == "1" {
                1_265_000.0
            } else {
                1_535_000.0
            };
            agg.mean = Some(base);
            agg.ci95_half_width = Some(20_000.0);
            agg.min = Some(base - 15_000.0);
            agg.max = Some(base + 15_000.0);
            agg.lower_bound = true;
        }
    }
    let svg = render_comparison_column_svg(&model, "hpc-compose diff --svg");
    assert!(
        !svg.contains("<defs>"),
        "column comparison figure must emit no single-run <defs>"
    );

    let mut ticks_by_y: std::collections::BTreeMap<i64, Vec<(f64, String)>> =
        std::collections::BTreeMap::new();
    for line in svg
        .lines()
        .filter(|l| l.contains(r#"text-anchor="middle" class="axis-sub">"#))
    {
        let x: f64 = line
            .split("x=\"")
            .nth(1)
            .expect("x")
            .split('"')
            .next()
            .expect("x val")
            .parse()
            .expect("x f64");
        let y: f64 = line
            .split("y=\"")
            .nth(1)
            .expect("y")
            .split('"')
            .next()
            .expect("y val")
            .parse()
            .expect("y f64");
        let text = line
            .split("class=\"axis-sub\">")
            .nth(1)
            .expect("text start")
            .split("</text>")
            .next()
            .expect("text end")
            .to_string();
        ticks_by_y
            .entry((y * 10.0).round() as i64)
            .or_default()
            .push((x, text));
    }
    assert_eq!(ticks_by_y.len(), 3, "three metric panels expected: {svg}");
    for mut row in ticks_by_y.into_values() {
        row.sort_by(|a, b| a.0.total_cmp(&b.0));
        assert!(row.len() >= 2, "at least 2 tick labels expected: {row:?}");
        for pair in row.windows(2) {
            let prev_right = pair[0].0 + pair[0].1.chars().count() as f64 * SUB_CHAR_W * 0.5;
            let next_left = pair[1].0 - pair[1].1.chars().count() as f64 * SUB_CHAR_W * 0.5;
            assert!(
                next_left >= prev_right + COLUMN_TICK_MIN_GUTTER - 0.2,
                "horizontal tick labels overlap: {:?} vs {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    let max_grid_x = svg
        .lines()
        .filter(|l| l.contains("<line x1=\""))
        .map(|l| {
            l.split("x1=\"")
                .nth(1)
                .expect("x1")
                .split('"')
                .next()
                .expect("x1 val")
                .parse::<f64>()
                .expect("x1 f64")
        })
        .fold(0.0_f64, f64::max);
    let right_labels: Vec<(f64, String)> = svg
        .lines()
        .filter(|l| l.contains(r#"text-anchor="end" class="label">"#))
        .map(|l| {
            let x: f64 = l
                .split("x=\"")
                .nth(1)
                .expect("x")
                .split('"')
                .next()
                .expect("x val")
                .parse()
                .expect("x f64");
            let text = l
                .split("class=\"label\">")
                .nth(1)
                .expect("label start")
                .split("</text>")
                .next()
                .expect("label end")
                .to_string();
            (x, text)
        })
        .collect();
    assert_eq!(right_labels.len(), 6, "{svg}");
    for (x, text) in &right_labels {
        assert!(
            *x <= COLUMN_SVG_WIDTH,
            "right label {text:?} x={x} exceeds {COLUMN_SVG_WIDTH}"
        );
        let approx_left = x - text.chars().count() as f64 * MONO_CHAR_W;
        assert!(
            approx_left > max_grid_x,
            "right label {text:?} (left≈{approx_left:.1}) overlaps plot_right={max_grid_x:.1}"
        );
    }
}

#[test]
fn shorten_level_labels_strips_shared_prefix_and_end_labels_resolve_2d_overlaps() {
    let (s3, pref3) =
        shorten_level_labels(&["s3-lmeval-4000", "s3-lmeval-500", "s3-lmeval-full"], 8);
    assert_eq!(s3, vec!["4000", "500", "full"]);
    assert_eq!(pref3.as_deref(), Some("s3-lmeval-"));

    let (s1b, pref1b) = shorten_level_labels(
        &[
            "s1b-bursty-1s",
            "s1b-bursty-30s",
            "s1b-steady-1s",
            "s1b-steady-30s",
        ],
        4,
    );
    assert_eq!(
        s1b,
        vec!["bursty-1s", "bursty-30s", "steady-1s", "steady-30s"]
    );
    assert_eq!(pref1b.as_deref(), Some("s1b-"));

    // Short numeric labels stay unchanged when they already fit.
    let (nums, pref_num) = shorten_level_labels(&["1", "2"], 8);
    assert_eq!(nums, vec!["1", "2"]);
    assert_eq!(pref_num, None);

    // Horizontally disjoint end-labels stay at their true y; overlapping
    // ones separate by at least 13.5 units.
    let pal = &design_tokens().palettes.light;
    let mut svg = String::new();
    draw_end_labels(
        &mut svg,
        pal,
        vec![
            (200.0, 150.0, "steady-5s".to_string()),
            (640.0, 220.0, "bursty-1s".to_string()),
            (640.0, 220.0, "bursty-5s".to_string()),
        ],
        100.0,
        132.0,
    );
    assert!(svg.contains(">steady-5s</text>"), "{svg}");
    assert!(svg.contains(">bursty-1s</text>"), "{svg}");
    assert!(svg.contains(">bursty-5s</text>"), "{svg}");
    let mut bursty_ys: Vec<f64> = svg
        .lines()
        .filter(|l| l.contains(">bursty-"))
        .map(|l| {
            l.split("y=\"")
                .nth(1)
                .expect("y")
                .split('"')
                .next()
                .expect("y val")
                .parse::<f64>()
                .expect("y f64")
        })
        .collect();
    bursty_ys.sort_by(f64::total_cmp);
    assert_eq!(bursty_ys.len(), 2);
    assert!(
        bursty_ys[1] - bursty_ys[0] >= 13.5 - 1e-6,
        "horizontally overlapping end labels must separate by >=13.5: {bursty_ys:?}"
    );
}

#[test]
fn crowded_figure_colors_groups_and_leaves_out_notes_about_other_traces() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut ids = Vec::new();
    for i in 0..8 {
        let id = (96001 + i).to_string();
        // A second difference besides the name, so neither is the factor.
        let run = FixtureRun {
            tp_size: (i % 2 + 1).to_string(),
            ..FixtureRun::new(&id)
        };
        write_tracked_job(tmp.path(), &run);
        if i >= 5 {
            let path = tmp.path().join(format!(".hpc-compose/jobs/{id}.json"));
            let raw = std::fs::read_to_string(&path).expect("record");
            std::fs::write(&path, raw.replace("fixture-bench", "other-bench")).expect("rename");
        }
        ids.push(id);
    }
    let mut model = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        None,
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("comparison");
    for (metric, label) in [
        (OverlayMetricKind::GpuUtilPct, "gpu_util_pct"),
        (OverlayMetricKind::VramUsedGib, "vram_used_gib"),
    ] {
        model
            .overlay
            .overlap_notes
            .push(super::super::super::comparison::OverlapNote {
                metric,
                text: format!("note about {label}"),
            });
    }
    model.overlay.overlap_notes.rotate_right(2);
    let svg = render_comparison_svg(&model, "hpc-compose diff");
    assert!(svg.contains(">fixture-bench · 5 runs</text>"), "{svg}");
    assert!(svg.contains(">other-bench · 3 runs</text>"));
    assert!(svg.contains("thick: group mean · grey: runs"));
    assert!(svg.contains("note about gpu_util_pct"));
    assert!(!svg.contains("vram_used_gib"));
}
