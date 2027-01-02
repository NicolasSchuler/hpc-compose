//! Single-run SVG figure, legend layout, phase-label, and XML escaping tests.

use crate::design_tokens::design_tokens;
use crate::domain::middle_ellipsis;
use crate::insight::run_telemetry::{AlignedTick, CoverageWindow};
use crate::job::AllocationEvidence;

use super::super::super::series::{
    PartialTelemetrySpan, ReportPhaseBand, ReportServiceLane, ServiceLaneStatus, TotalsEvidence,
};
use super::super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::super::super::xml::escape_xml_text as xml_escape;
use super::super::level_panels::level_axis_for_values;
use super::super::primitives::{
    PAD_LEFT, PAD_RIGHT, PLOT_W, PlotBox, SVG_WIDTH, TimeScale, build_gapped_area_path,
    build_gapped_path, draw_gap_endpoint_dots, format_energy_opt, format_tick_num_with_step,
    nice_ticks, plot_left, service_label_max_chars,
};
use super::super::single_run::render_single_run_svg;
use super::super::single_run_panels::{
    EnergyScope, UtilizationShown, collect_undeclared_idle_spans, draw_single_run_legend,
    evidence_caption, fitted_figure_title, layout_single_run_legend, legend_row_count,
    phase_display_name, phase_label, sampling_caption, scoped_phase_label, single_run_legend,
};
use super::fixture_model;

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
            layout.last().expect("layout").0 + 1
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
                .expect("x attr")
                .split('"')
                .next()
                .expect("x value")
                .parse()
                .expect("x f64");
            let label = line
                .split("class=\"label\">")
                .nth(1)
                .expect("label start")
                .split("</text>")
                .next()
                .expect("label end");
            let approx_right = tx + label.chars().count() as f64 * 6.4;
            assert!(
                approx_right <= SVG_WIDTH,
                "rendered legend text {label:?} at x={tx} overflows SVG_WIDTH ({approx_right})"
            );
        }
    }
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
fn long_health_pill_label_is_truncated_to_fit_pill_width() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_tracked_job(tmp.path(), &FixtureRun::new("96101"));
    let mut model = super::super::super::series::load_single_run_model_from_archive_with_options(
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
