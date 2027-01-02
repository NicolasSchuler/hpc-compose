use crate::design_tokens::design_tokens;
use crate::domain::middle_ellipsis;
use crate::insight::run_telemetry::{AlignedTick, CoverageWindow};
use crate::job::AllocationEvidence;

use super::super::comparison::{AggregateSummaryKind, MetricAggregate, OverlayMetricKind};
use super::super::series::{
    PartialTelemetrySpan, ReportPhaseBand, ReportServiceLane, ServiceLaneStatus,
    SingleRunReportModel, TotalsEvidence,
};
use super::super::xml::escape_xml_text as xml_escape;
use super::comparison::{overlay_path, render_comparison_svg};
use super::comparison_column::{
    COLUMN_FIGURE_WIDTH_MM, COLUMN_SVG_WIDTH, COLUMN_TICK_MIN_GUTTER, SUB_CHAR_W,
    render_comparison_column_svg,
};
use super::level_panels::{
    LEVEL_PANEL_H, beeswarm_offsets, level_axis_for_values, level_groups, level_interval,
    level_panel_caption, level_value_label, shorten_level_labels,
};
use super::primitives::{
    FULL_FIGURE_WIDTH_MM, MONO_CHAR_W, PAD_LEFT, PAD_RIGHT, PLOT_W, PlotBox, SVG_WIDTH, TimeScale,
    anchor_phrase, build_gapped_area_path, build_gapped_path, draw_end_labels,
    draw_gap_endpoint_dots, draw_outage_hatches, format_energy_opt, format_rel_clock,
    format_tick_num, format_tick_num_with_step, format_utc_clock, nice_ticks, nice_time_step,
    outage_span_tuples, plot_left, printed_points, series_dash_attr, service_label_max_chars,
    truncate_label, wrap_words,
};
use super::single_run::render_single_run_svg;
use super::single_run_panels::{
    EnergyScope, UtilizationShown, build_band_path, collect_undeclared_idle_spans,
    draw_single_run_legend, evidence_caption, fitted_figure_title, layout_single_run_legend,
    legend_row_count, observed_nodes_text, phase_display_name, phase_label, sampling_caption,
    scoped_phase_label, single_run_legend,
};

#[test]
fn level_panel_axis_follows_the_data_so_a_narrow_interval_stays_visible() {
    // GPU energy of two levels about 2 % apart, with 95 % CIs of ±4 Wh:
    // a zero-based axis drew each CI about 6 px tall in a 118 px panel.
    let energy = [143.1, 150.3, 146.6, 150.4, 146.2, 153.2, 146.7, 149.9];
    let axis = level_axis_for_values(&energy, None);
    assert!(axis.floor > 0.0, "{axis:?}");
    assert!(axis.floor <= 143.1 && axis.ceil >= 153.2, "{axis:?}");
    assert_eq!(axis.ticks.first(), Some(&axis.floor));
    assert_eq!(axis.ticks.last(), Some(&axis.ceil));
    let ci_px = LEVEL_PANEL_H * 7.2 / (axis.ceil - axis.floor);
    assert!(
        ci_px > 25.0,
        "a 7.2 Wh interval is {ci_px:.1} px tall: {axis:?}"
    );

    // Zero stays the floor when it is close to the data anyway.
    let near_zero = level_axis_for_values(&[2.0, 9.0, 12.0], None);
    assert_eq!(near_zero.floor, 0.0, "{near_zero:?}");
    assert_eq!(near_zero.ticks.first(), Some(&0.0));

    // A percentage never runs past 100, and a single value still has a range.
    let util = level_axis_for_values(&[96.0, 99.5], Some(100.0));
    assert!(util.ceil <= 100.0 && util.floor < 96.0, "{util:?}");
    let single = level_axis_for_values(&[1056.0], None);
    assert!(single.floor < 1056.0 && single.ceil > 1056.0, "{single:?}");
    assert!(single.ticks.len() >= 2, "{single:?}");
    let empty = level_axis_for_values(&[], None);
    assert!(empty.ceil > empty.floor, "{empty:?}");
}

#[test]
fn nice_ticks_produces_clean_round_steps() {
    let (ceil_w, ticks_w) = nice_ticks(335.0, 3);
    assert!(ceil_w >= 335.0);
    assert_eq!(ticks_w[0], 0.0);
    assert!(ticks_w.len() >= 3);
    let (ceil_s, ticks_s) = nice_ticks(120.0, 5);
    assert!((ceil_s - 125.0).abs() < 1e-6 || (ceil_s - 120.0).abs() < 1e-6);
    assert_eq!(ticks_s[0], 0.0);
}

#[test]
fn gapped_path_and_area_break_across_outage_nulls_and_escape_xml() {
    let ticks = vec![
        AlignedTick {
            bucket: None,
            ts_unix: 100,
            rel_s: 0.0,
            gpu_util_mean_pct: Some(80.0),
            gpu_util_min_pct: Some(80.0),
            gpu_util_max_pct: Some(80.0),
            vram_used_mib: Some(4096.0),
            gpu_power_total_w: Some(250.0),
            cpu_util_mean_pct: Some(50.0),
        },
        AlignedTick {
            bucket: None,
            ts_unix: 105,
            rel_s: 5.0,
            gpu_util_mean_pct: Some(85.0),
            gpu_util_min_pct: Some(85.0),
            gpu_util_max_pct: Some(85.0),
            vram_used_mib: Some(4096.0),
            gpu_power_total_w: Some(255.0),
            cpu_util_mean_pct: Some(52.0),
        },
        AlignedTick {
            bucket: None,
            ts_unix: 110,
            rel_s: 10.0,
            gpu_util_mean_pct: None,
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            vram_used_mib: None,
            gpu_power_total_w: None,
            cpu_util_mean_pct: None,
        },
        AlignedTick {
            bucket: None,
            ts_unix: 120,
            rel_s: 20.0,
            gpu_util_mean_pct: Some(90.0),
            gpu_util_min_pct: Some(90.0),
            gpu_util_max_pct: Some(90.0),
            vram_used_mib: Some(4096.0),
            gpu_power_total_w: Some(260.0),
            cpu_util_mean_pct: Some(60.0),
        },
        AlignedTick {
            bucket: None,
            ts_unix: 125,
            rel_s: 25.0,
            gpu_util_mean_pct: Some(92.0),
            gpu_util_min_pct: Some(92.0),
            gpu_util_max_pct: Some(92.0),
            vram_used_mib: Some(4096.0),
            gpu_power_total_w: Some(265.0),
            cpu_util_mean_pct: Some(61.0),
        },
    ];
    let plot = PlotBox {
        scale: TimeScale::from_left(PAD_LEFT, 25.0),
        y: 88.0,
        h: 108.0,
        y_max: 100.0,
    };
    let d = build_gapped_path(&ticks, |t| t.gpu_util_mean_pct, plot);
    // Must have TWO `M` move commands because of the middle null gap (never bridging!).
    assert_eq!(d.matches('M').count(), 2);
    let area = build_gapped_area_path(&ticks, |t| t.gpu_util_mean_pct, plot);
    assert_eq!(area.matches('Z').count(), 2);
    assert_eq!(xml_escape("a<b>&\"'"), "a&lt;b&gt;&amp;&quot;&#39;");
    assert_eq!(format_energy_opt(Some(1234.0)), "1.23 kWh");
    assert_eq!(format_energy_opt(Some(42.5)), "42.5 Wh");
    assert_eq!(format_energy_opt(None), "\u{2014}");

    let _ = (
        CoverageWindow {
            start_unix: 100,
            end_unix: 110,
            start_rel_s: 0.0,
            end_rel_s: 10.0,
            observed_fraction: 0.0,
            collector: "gpu".to_string(),
            scope: "unknown".to_string(),
            degraded: true,
            reason: Some("timeout".to_string()),
        },
        ReportPhaseBand {
            name: "eval".to_string(),
            track: "main".to_string(),
            start_unix: 100,
            end_unix: 120,
            start_rel_s: 0.0,
            end_rel_s: 20.0,
            expect_idle_gpu: false,
            expect_idle_cpu: false,
            gpu_energy_wh: Some(1.4),
            duration_seconds: 20.0,
            overrun: false,
        },
    );
}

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

use super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};

/// The two-GPU fixture run as a report model.
fn fixture_model(job_id: &str, with_outage: bool) -> SingleRunReportModel {
    let tmp = tempfile::tempdir().unwrap();
    let mut run = FixtureRun::new(job_id);
    run.gpus = 2;
    run.with_outage = with_outage;
    write_tracked_job(tmp.path(), &run);
    super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some(job_id),
        "bundle",
        false,
    )
    .unwrap()
}

#[test]
fn single_run_figure_shows_spread_lanes_dual_axis_and_sampling_caption() {
    let model = fixture_model("91001", true);
    let svg = render_single_run_svg(&model, "hpc-compose stats --svg out.svg");
    assert_eq!(
        svg,
        render_single_run_svg(&model, "hpc-compose stats --svg out.svg")
    );
    assert!(svg.contains(">fixture-bench · Job 91001</text>"));
    assert!(svg.contains(">Services</text>"));
    assert!(svg.contains(">GPU min–max</text>"));
    assert!(svg.contains(">+00:00</text>") && svg.contains(">+01:00</text>"));
    assert!(svg.contains(">09:33:20</text>"));
    assert!(svg.contains(
        ">Sampled every 5s (median 5.0s, 9 samples) · changes shorter than 10s can be missed"
    ));
    assert!(svg.contains("Measured "));
    assert!(svg.contains("Power W") && svg.contains("id=\"hpc-hatch-unobserved\""));
    assert!(!svg.contains("style=\""), "no inline style attributes");
    // The verdict sentence is the subtitle.
    assert!(svg.contains("class=\"meta\">Completed in 1m;"));

    // The largest gap reads as a duration, like every other surface.
    let mut model = model;
    assert_eq!(model.sampling.largest_gap_s, 20.0);
    assert!(sampling_caption(&model)[1].contains(" · largest gap 20s · "));
    model.sampling.largest_gap_s = 90.0;
    assert!(sampling_caption(&model)[1].contains(" · largest gap 1m 30s · "));
    model.sampling.largest_gap_s = 3_725.0;
    assert!(sampling_caption(&model)[1].contains(" · largest gap 1h 02m · "));
    model.sampling.largest_gap_s = 0.0;
    assert!(
        sampling_caption(&model)[1].contains(" not measured · "),
        "{}",
        sampling_caption(&model)[1]
    );
    assert!(!sampling_caption(&model)[1].contains("partial node coverage"));
    // PartialNodeScope uses "partial node coverage"; Complete with a short
    // tail uses "last Xs after sampler stopped".
    model.totals_evidence.gpu_energy = AllocationEvidence::PartialNodeScope;
    assert!(
        sampling_caption(&model)[1].contains(" · partial node coverage ("),
        "{}",
        sampling_caption(&model)[1]
    );
    model.totals_evidence.gpu_energy = AllocationEvidence::Complete;
    model.totals_evidence.idle_gpu = AllocationEvidence::Complete;
    if let Some(summary) = model.stats_output.inner.summary.as_mut() {
        summary.uncovered_seconds = 4.0;
    }
    assert!(
        sampling_caption(&model)[1].contains(" · last 4s after sampler stopped · "),
        "{}",
        sampling_caption(&model)[1]
    );
    let clean = fixture_model("91001c", false);
    assert!(
        sampling_caption(&clean)[1].contains(" · no gaps · "),
        "{}",
        sampling_caption(&clean)[1]
    );
}

#[test]
fn single_run_figure_puts_vram_between_gpu_and_power_and_dates_its_caption() {
    let mut model = fixture_model("91002", true);
    let svg = render_single_run_svg(&model, "hpc-compose stats --svg out.svg");
    let at = |needle: &str| {
        svg.find(needle)
            .unwrap_or_else(|| panic!("{needle} is missing from the figure"))
    };
    assert!(at(">GPU %</text>") < at(">VRAM GiB</text>"));
    assert!(at(">VRAM GiB</text>") < at(">Power W</text>"));
    // Two 80 GiB cards: the capacity line is named on the title row.
    assert!(svg.contains(">dashed: capacity 160 GiB</text>"));
    assert!(svg.contains("url(#hpc-grad-vram)"));
    // The caption opens with the UTC date of the run and the evidence
    // class of its totals; a phase label carries the duration.
    assert!(svg.contains(
        "class=\"meta\">2025-12-07 · 09:33:20–09:34:20 UTC · 1m · GPU energy and idle GPU time: lower bounds</text>"
    ));
    assert!(svg.contains(">model_load · 15s</text>"));
    assert!(svg.contains(">eval · 45s · "));
    // The series are named by their panels, the legend by the states.
    assert!(!svg.contains(">Power (W)</text>") && !svg.contains(">CPU %</text>\n  <rect"));
    assert!(!svg.contains("Partial telemetry"));

    // A run without VRAM samples has no VRAM panel.
    for tick in &mut model.ticks {
        tick.vram_used_mib = None;
    }
    let svg = render_single_run_svg(&model, "hpc-compose stats --svg out.svg");
    assert!(!svg.contains(">VRAM GiB</text>") && svg.contains(">Power W</text>"));
}

#[test]
fn single_run_figure_fits_long_service_names_and_marks_partial_and_probe_less_stretches() {
    let mut model = fixture_model("91003", false);
    model.service_lanes[0].service = "inference-gateway".to_string();
    model.service_lanes[1].ready_rel_s = None;
    model.service_lanes[1].readiness_probe = Some(false);
    // GPUs "idle" while only one of two nodes reported: no idle evidence.
    for tick in &mut model.ticks {
        if (30.0..40.0).contains(&tick.rel_s) {
            tick.gpu_util_mean_pct = Some(0.0);
        }
    }
    let idle_without_partial_window = collect_undeclared_idle_spans(&model);
    assert!(idle_without_partial_window.contains(&(30.0, 40.0)));
    model.partial_telemetry.push(PartialTelemetrySpan {
        start_unix: FIXTURE_T0 + 30,
        end_unix: FIXTURE_T0 + 40,
        start_rel_s: 30.0,
        end_rel_s: 40.0,
        observed_nodes: 1,
        expected_nodes: 2,
    });
    let idle = collect_undeclared_idle_spans(&model);
    assert!(
        idle.iter()
            .all(|&(start, end)| end <= 30.0 || start >= 40.0),
        "a partially observed stretch is never undeclared idle: {idle:?}"
    );

    let svg = render_single_run_svg(&model, "hpc-compose stats --svg out.svg");
    // The label column grows to the 110 pt cap; the name keeps both ends.
    assert_eq!(plot_left(&model, true), 124.0);
    let label_line = svg
        .lines()
        .find(|line| line.contains(">inferenc…gateway</text>"))
        .expect("the long service name is drawn with a middle ellipsis");
    assert!(label_line.trim_start().starts_with("<text x=\"116.0\" "));
    assert!(label_line.contains("text-anchor=\"end\""));
    assert!(svg.contains("<text x=\"124.0\" y=\"22\" class=\"title\">"));
    // Only the service with a readiness probe has a pale starting stretch.
    assert_eq!(svg.matches("stroke-width=\"0.5\"").count(), 1);
    assert!(svg.contains("dark: ready, or running (no readiness probe)</text>"));
    // Sparse hatch in the three GPU-fed panels, the state track and the
    // legend, whose telemetry-quality entries take a second row. The CPU
    // panel stays clear: only the GPU collector missed a node.
    assert_eq!(svg.matches("fill=\"url(#hpc-hatch-partial)\"").count(), 5);
    assert!(svg.contains(">Partial telemetry</text>"));
    // Once the CPU collector missed the node too, its panel is hatched.
    let cpu_span = model.partial_telemetry[0].clone();
    model.cpu_telemetry_gaps.partial.push(cpu_span);
    let svg_cpu_partial = render_single_run_svg(&model, "hpc-compose stats --svg out.svg");
    assert_eq!(
        svg_cpu_partial
            .matches("fill=\"url(#hpc-hatch-partial)\"")
            .count(),
        6
    );
    let legend = single_run_legend(
        &design_tokens().palettes.light,
        true,
        true,
        false,
        UtilizationShown::Throughout,
    );
    assert_eq!(legend_row_count(&legend, SVG_WIDTH - PAD_RIGHT - 124.0), 2);
    assert_eq!(legend_row_count(&legend[..4], PLOT_W), 1);

    // Short names keep the standard column.
    model.service_lanes[0].service = "api".to_string();
    assert_eq!(plot_left(&model, true), PAD_LEFT);
}

#[test]
fn figure_labels_keep_both_ends_of_long_names_and_never_shorten_the_job_id() {
    assert_eq!(middle_ellipsis("short", 16), "short");
    assert_eq!(middle_ellipsis("inference-gateway", 16), "inferenc…gateway");
    assert_eq!(middle_ellipsis("abcdefghij", 5), "ab…ij");
    assert_eq!(service_label_max_chars(), 16);

    let mut model = fixture_model("91004", false);
    assert_eq!(fitted_figure_title(&model, 60), "fixture-bench · Job 91004");
    model.display_name = "llama3-70b-lora-two-node-rank-64-sweep".to_string();
    let fitted = fitted_figure_title(&model, 30);
    assert_eq!(fitted, "llama3-70…64-sweep · Job 91004");
    assert!(fitted.chars().count() <= 30);

    let band = ReportPhaseBand {
        name: "train".to_string(),
        track: "main".to_string(),
        start_unix: 100,
        end_unix: 2380,
        start_rel_s: 0.0,
        end_rel_s: 2280.0,
        expect_idle_gpu: false,
        expect_idle_cpu: false,
        gpu_energy_wh: Some(1388.05),
        duration_seconds: 2280.0,
        overrun: false,
    };
    assert_eq!(phase_label(&band, 40), "train · 38m · 1.39 kWh");
    assert_eq!(phase_label(&band, 20), "train · 38m");
    assert_eq!(phase_label(&band, 8), "train");
    let overrun = ReportPhaseBand {
        overrun: true,
        gpu_energy_wh: None,
        ..band
    };
    assert_eq!(phase_label(&overrun, 40), "▲ train · 38m");
    assert_eq!(phase_label(&overrun, 5), "▲ tr…");

    let class = |gpu_energy, idle_gpu| {
        evidence_caption(TotalsEvidence {
            gpu_energy,
            idle_gpu,
        })
    };
    assert_eq!(
        class(AllocationEvidence::Complete, AllocationEvidence::Complete),
        "GPU energy and idle GPU time: complete (no gaps)"
    );
    assert_eq!(
        class(
            AllocationEvidence::PartialNodeScope,
            AllocationEvidence::PartialNodeScope
        ),
        "GPU energy and idle GPU time: not stated (partial node coverage)"
    );
    assert_eq!(
        class(
            AllocationEvidence::LowerBound,
            AllocationEvidence::PartialNodeScope
        ),
        "GPU energy: lower bound · idle GPU time: not stated (partial node coverage)"
    );
}

#[test]
fn comparison_figure_groups_runs_by_factor_level_and_keeps_caption_contract() {
    let tmp = tempfile::tempdir().unwrap();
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
    let model = super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::series::ReportSource::Archive("bundle"),
    )
    .unwrap();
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
    let with_ci = super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &five,
        Some("services.app.environment.TP_SIZE"),
        super::super::series::ReportSource::Archive("bundle"),
    )
    .unwrap();
    let svg = render_comparison_svg(&with_ci, "hpc-compose diff --svg");
    assert!(svg.contains(">n per level: TP_SIZE=1: 1 of 1 run · TP_SIZE=2: 3 of 4 runs.</text>"));
    assert!(
        svg.contains("Capped bars: 95 % Student-t CI of the level mean (3 or more counted runs).")
    );
    assert!(!svg.contains("Dotted bars"), "{svg}");

    // Without a factor (a requested path that does not differ selects
    // none) the panels show one column of all runs and the legend lists
    // the runs.
    let unfactored = super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.image"),
        super::super::series::ReportSource::Archive("bundle"),
    )
    .unwrap();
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
    let tmp = tempfile::tempdir().unwrap();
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
    let mut model = super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::series::ReportSource::Archive("bundle"),
    )
    .unwrap();
    let full = render_comparison_svg(&model, "hpc-compose diff --svg");
    let column = render_comparison_column_svg(&model, "hpc-compose diff --svg");
    // Each figure states its printed width, and its smallest text stays at
    // or above 7 pt there: two-column text width for the full figure, one
    // column for the narrow one.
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
    // The narrow figure keeps the three level panels, with n and the
    // reference level per row.
    for title in ["Wall time (s)", "GPU energy (Wh)", "GPU utilization (%)"] {
        assert!(column.contains(&format!(r#"class="panel-title">{title}</text>"#)));
    }
    assert_eq!(column.matches(">n = 3 · reference</text>").count(), 3);

    // A level whose energy total is a lower bound has its panel titled
    // with the observed total; the other panels keep their titles.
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
fn phase_labels_name_the_stage_and_state_the_scope_of_their_energy() {
    let band = ReportPhaseBand {
        name: "boot_to_ready".to_string(),
        track: "main".to_string(),
        start_unix: 0,
        end_unix: 300,
        start_rel_s: 0.0,
        end_rel_s: 300.0,
        expect_idle_gpu: false,
        expect_idle_cpu: false,
        gpu_energy_wh: Some(102.0),
        duration_seconds: 300.0,
        overrun: false,
    };
    let label = |name: &str, scope| scoped_phase_label(&band, name, scope, 80);
    assert_eq!(phase_display_name("boot_to_ready", false), "Startup");
    assert_eq!(
        phase_display_name("boot_to_ready", true),
        "Startup (never all ready)"
    );
    assert_eq!(phase_display_name("active_run", false), "Workload");
    assert_eq!(phase_display_name("train", true), "train");
    assert_eq!(
        label("Startup", EnergyScope::Total),
        "Startup · 5m · 102.0 Wh"
    );
    assert_eq!(
        label("Startup", EnergyScope::LowerBound),
        "Startup · 5m · ≥102.0 Wh"
    );
    assert_eq!(
        label("Startup", EnergyScope::ObservedGpus),
        "Startup · 5m · 102.0 Wh observed GPUs"
    );
}

#[test]
fn never_started_service_gets_an_empty_lane_and_power_only_runs_claim_no_activity() {
    let mut model = fixture_model("91091", false);
    model.service_lanes = vec![
        ReportServiceLane {
            service: "inference".to_string(),
            status: ServiceLaneStatus::Failed,
            start_rel_s: 5.0,
            ready_rel_s: None,
            end_rel_s: 40.0,
            exit_code: Some(137),
            restart_count: 0,
            readiness_probe: Some(true),
        },
        ReportServiceLane {
            service: "benchmark".to_string(),
            status: ServiceLaneStatus::NotStarted,
            start_rel_s: 60.0,
            ready_rel_s: None,
            end_rel_s: 60.0,
            exit_code: None,
            restart_count: 0,
            readiness_probe: Some(false),
        },
    ];
    let svg = render_single_run_svg(&model, "hpc-compose stats --svg run.svg");
    assert!(svg.contains("✗ exit 137 · never ready</text>"), "{svg}");
    assert!(svg.contains("○ never started</text>"), "{svg}");
    // Declared phases keep their names.
    assert!(svg.contains(">eval · 45s · 5.00 Wh</text>"), "{svg}");
    assert!(svg.contains(">Above idle threshold</text>"));

    // GPUs that reported power but no utilization are observed, not busy.
    for tick in &mut model.ticks {
        tick.gpu_util_mean_pct = None;
        tick.gpu_util_min_pct = None;
        tick.gpu_util_max_pct = None;
    }
    let svg = render_single_run_svg(&model, "hpc-compose stats --svg run.svg");
    assert!(svg.contains(">GPU observed, utilization not reported</text>"));
    assert!(!svg.contains(">Above idle threshold</text>"));
}

#[test]
fn xml_escape_strips_xml10_illegal_control_and_noncharacter_codepoints() {
    let escaped = xml_escape("a\0b\x07c\x1Bd\t\n\re\x7f\u{009B}\u{202E}\u{FFFE}\u{FFFF}<&>\"'");
    assert_eq!(escaped, "abcd\t\n\re&lt;&amp;&gt;&quot;&#39;");
}

#[test]
fn svg_handles_cpu_only_track_isolated_points_axis_bounds_and_fractional_ticks() {
    // CPU-only run does not paint "Useful GPU" and never paints empty coverage green.
    let mut cpu_only = fixture_model("91090", false);
    for tick in &mut cpu_only.ticks {
        tick.gpu_util_mean_pct = None;
        tick.gpu_util_min_pct = None;
        tick.gpu_util_max_pct = None;
        tick.gpu_power_total_w = None;
        tick.vram_used_mib = None;
    }
    for cw in &mut cpu_only.coverage_windows {
        cw.collector = "cpu".to_string();
    }
    let svg = render_single_run_svg(&cpu_only, "hpc-compose stats --svg cpu.svg");
    assert!(svg.contains(">CPU observed (no GPU)</text>"));
    assert!(!svg.contains(">Useful GPU</text>"));

    // Isolated staggered points render a circle mark instead of vanishing.
    let ticks = vec![
        AlignedTick {
            bucket: None,
            ts_unix: 0,
            rel_s: 0.0,
            gpu_util_mean_pct: None,
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            vram_used_mib: None,
            gpu_power_total_w: None,
            cpu_util_mean_pct: None,
        },
        AlignedTick {
            bucket: None,
            ts_unix: 5,
            rel_s: 5.0,
            gpu_util_mean_pct: Some(50.0),
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            vram_used_mib: None,
            gpu_power_total_w: None,
            cpu_util_mean_pct: None,
        },
        AlignedTick {
            bucket: None,
            ts_unix: 10,
            rel_s: 10.0,
            gpu_util_mean_pct: None,
            gpu_util_min_pct: None,
            gpu_util_max_pct: None,
            vram_used_mib: None,
            gpu_power_total_w: None,
            cpu_util_mean_pct: None,
        },
    ];
    let mut isolated_svg = String::new();
    draw_gap_endpoint_dots(
        &mut isolated_svg,
        &ticks,
        |t| t.gpu_util_mean_pct,
        PlotBox {
            scale: TimeScale::from_left(PAD_LEFT, 10.0),
            y: 0.0,
            h: 100.0,
            y_max: 100.0,
        },
        "#007A59",
    );
    assert!(isolated_svg.contains("<circle "), "{isolated_svg}");

    // Axis bounds keep ceil > floor even when values cluster at axis_max.
    let tight = level_axis_for_values(&[100.0, 100.0, 100.0], Some(100.0));
    assert!(tight.ceil > tight.floor, "{tight:?}");

    // Fractional tick labels derive precision from tick spacing.
    assert_eq!(format_tick_num_with_step(0.25, "", Some(0.25)), "0.25");
    assert_eq!(format_tick_num_with_step(0.5, "", Some(0.25)), "0.50");
    assert_eq!(format_tick_num_with_step(1.0, "", Some(0.25)), "1");
}

#[test]
fn single_run_legend_wraps_without_overflowing_svg_width() {
    let pal = &design_tokens().palettes.light;
    // Five state items + two telemetry-quality items = 7 entries.
    let legend = single_run_legend(
        pal,
        true,
        true,
        false,
        UtilizationShown::WithUnreadStretches,
    );
    assert_eq!(legend.len(), 7);
    for left in [PAD_LEFT, 124.0] {
        let scale = TimeScale::from_left(left, 60.0);
        let layout = layout_single_run_legend(&legend, scale.left, scale.width);
        assert_eq!(
            legend_row_count(&legend, scale.width),
            layout.last().unwrap().0 + 1
        );
        let min_rows = if left > PAD_LEFT { 3 } else { 2 };
        assert!(
            legend_row_count(&legend, scale.width) >= min_rows,
            "5 state entries + quality row must wrap cleanly at left={left}"
        );
        for (entry, &(_, x)) in legend.iter().zip(&layout) {
            let right_edge = x + entry.advance() - 15.0;
            assert!(
                right_edge <= scale.right() + 1e-6 && right_edge <= SVG_WIDTH,
                "entry {:?} at x={x} overflows right edge ({right_edge} > {})",
                entry.label,
                scale.right()
            );
        }
        let mut svg = String::new();
        draw_single_run_legend(&mut svg, pal, &legend, scale, 400.0);
        for line in svg.lines().filter(|l| l.contains("<text ")) {
            let tx: f64 = line
                .split("x=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let label = line
                .split("class=\"label\">")
                .nth(1)
                .unwrap()
                .split("</text>")
                .next()
                .unwrap();
            let approx_right = tx + label.chars().count() as f64 * 6.4;
            assert!(
                approx_right <= SVG_WIDTH,
                "rendered legend text {label:?} at x={tx} overflows SVG_WIDTH ({approx_right})"
            );
        }
    }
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
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .parse::<f64>()
                .unwrap()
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
    let tmp = tempfile::tempdir().unwrap();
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
    let mut model = super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::series::ReportSource::Archive("bundle"),
    )
    .unwrap();
    // Scale wall time and GPU energy to large multi-day values (>= 125,000)
    // with a lower-bound mark to exercise dynamic right-column width and
    // horizontal tick label spacing.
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

    // Group horizontal tick labels (`text-anchor="middle" class="axis-sub"`)
    // by their y coordinate (one row per metric panel) and verify every pair
    // preserves at least the minimum gutter.
    let mut ticks_by_y: std::collections::BTreeMap<i64, Vec<(f64, String)>> =
        std::collections::BTreeMap::new();
    for line in svg
        .lines()
        .filter(|l| l.contains(r#"text-anchor="middle" class="axis-sub">"#))
    {
        let x: f64 = line
            .split("x=\"")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let y: f64 = line
            .split("y=\"")
            .nth(1)
            .unwrap()
            .split('"')
            .next()
            .unwrap()
            .parse()
            .unwrap();
        let text = line
            .split("class=\"axis-sub\">")
            .nth(1)
            .unwrap()
            .split("</text>")
            .next()
            .unwrap()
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

    // Verify right-column value labels stay inside COLUMN_SVG_WIDTH (340.0)
    // and clear the rightmost vertical gridline (`plot_right`).
    let max_grid_x = svg
        .lines()
        .filter(|l| l.contains("<line x1=\""))
        .map(|l| {
            l.split("x1=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .parse::<f64>()
                .unwrap()
        })
        .fold(0.0_f64, f64::max);
    let right_labels: Vec<(f64, String)> = svg
        .lines()
        .filter(|l| l.contains(r#"text-anchor="end" class="label">"#))
        .map(|l| {
            let x: f64 = l
                .split("x=\"")
                .nth(1)
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let text = l
                .split("class=\"label\">")
                .nth(1)
                .unwrap()
                .split("</text>")
                .next()
                .unwrap()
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
                .unwrap()
                .split('"')
                .next()
                .unwrap()
                .parse::<f64>()
                .unwrap()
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
fn beeswarm_keeps_dots_apart_until_the_room_runs_out() {
    // Equal values fan out from the middle; a lone value stays on it.
    assert_eq!(
        beeswarm_offsets(&[10.0, 10.0, 50.0, 10.0], 6.0, 30.0),
        [0.0, 6.0, 0.0, -6.0]
    );
    let crowded = beeswarm_offsets(&[1.0; 40], 6.0, 12.0);
    assert!(crowded.iter().all(|offset| offset.abs() <= 12.0));
    assert!(beeswarm_offsets(&[], 6.0, 12.0).is_empty());
}

#[test]
fn a_phase_label_is_never_cut_inside_a_number() {
    let band = ReportPhaseBand {
        name: "model_load".to_string(),
        track: "main".to_string(),
        start_unix: 100,
        end_unix: 159,
        start_rel_s: 0.0,
        end_rel_s: 59.0,
        expect_idle_gpu: false,
        expect_idle_cpu: false,
        gpu_energy_wh: Some(0.873),
        duration_seconds: 59.0,
        overrun: false,
    };
    let full = phase_label(&band, 80);
    let numbers: Vec<&str> = full
        .split(|c: char| !c.is_ascii_digit() && c != '.')
        .filter(|part| !part.is_empty())
        .collect();
    for max_chars in 3..=full.chars().count() {
        let label = phase_label(&band, max_chars);
        assert!(label.chars().count() <= max_chars, "{label}");
        for part in label
            .split(|c: char| !c.is_ascii_digit() && c != '.')
            .filter(|part| !part.is_empty())
        {
            assert!(numbers.contains(&part), "{label} cuts a number of {full}");
        }
    }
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
    let mut model = super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        None,
        super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("comparison");
    for (metric, label) in [
        (OverlayMetricKind::GpuUtilPct, "gpu_util_pct"),
        (OverlayMetricKind::VramUsedGib, "vram_used_gib"),
    ] {
        model
            .overlay
            .overlap_notes
            .push(super::super::comparison::OverlapNote {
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

#[test]
fn long_health_pill_label_is_truncated_to_fit_pill_width() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_tracked_job(tmp.path(), &FixtureRun::new("96101"));
    let mut model = super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("96101"),
        "bundle",
        false,
    )
    .expect("single run model");
    let long_service = "very-long-microservice-name-exceeding-pill-budget";
    model.stats_output.inner.scheduler.state = "FAILED".to_string();
    model.stats_output.inner.scheduler.failed = true;
    model.stats_output.inner.scheduler.terminal = true;
    model.stats_output.inner.first_failure = Some(crate::job::FirstFailure {
        service: long_service.to_string(),
        exit_code: 137,
        at_unix: None,
        node: None,
        rank: None,
    });

    let svg = render_single_run_svg(&model, "hpc-compose stats");
    let pill_marker = r#"class="pill""#;
    let pill_line = svg
        .lines()
        .find(|line| line.contains(pill_marker))
        .expect("pill text element");
    let pill_text = pill_line
        .split_once('>')
        .map(|(_, rest)| rest)
        .and_then(|rest| rest.strip_suffix("</text>"))
        .expect("pill inner text");
    assert!(
        pill_text.ends_with('…'),
        "overlong pill label should be truncated with ellipsis: {pill_text}"
    );
    assert!(
        pill_text.chars().count() <= 37,
        "pill label must fit within 260px budget (<=37 chars), got {} chars: {pill_text}",
        pill_text.chars().count()
    );
    assert!(
        !pill_text.contains(long_service),
        "untruncated service name must not overflow pill rect: {pill_text}"
    );
}
