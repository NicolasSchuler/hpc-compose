//! Factor-level dot/interval panel, axis scaling, beeswarm jitter, label
//! shortening, and caption edge-case tests.

use crate::design_tokens::design_tokens;

use super::super::super::comparison::{
    AggregateSummaryKind, CROWDED_RUN_COUNT, ComparisonReportModel, MetricAggregate,
};
use super::super::super::test_fixtures::{FixtureRun, write_tracked_job};
use super::super::level_panels::{
    LEVEL_PANEL_H, LEVEL_PANEL_METRICS, beeswarm_offsets, draw_level_panel, level_axis_for_values,
    level_axis_name, level_groups, level_panel_axis_layout, level_panel_axis_with_intervals,
    level_panel_caption_lines, level_panel_title, overlay_means, panel_aggregates,
    shorten_level_labels,
};
use super::super::primitives::{FULL_AXIS_TARGET_INTERVALS, PanelBounds};

fn load_base_comparison_model() -> ComparisonReportModel {
    let tmp = tempfile::tempdir().expect("tempdir");
    for (id, tp) in [("97001", "1"), ("97002", "2")] {
        let mut run = FixtureRun::new(id);
        run.tp_size = tp.to_string();
        write_tracked_job(tmp.path(), &run);
    }
    let ids = vec!["97001".to_string(), "97002".to_string()];
    super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("load base comparison model")
}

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
fn shorten_level_labels_handles_delimiters_short_cuts_single_label_and_exact_prefix_match() {
    // Single label exceeding budget stays unchanged.
    assert_eq!(
        shorten_level_labels(&["very-long-single-label"], 4),
        (vec!["very-long-single-label".to_string()], None)
    );

    // Shared prefix with no delimiter is not split mid-word.
    assert_eq!(
        shorten_level_labels(&["alphabetagamma1", "alphabetagamma2"], 4),
        (
            vec!["alphabetagamma1".to_string(), "alphabetagamma2".to_string()],
            None
        )
    );

    // Leading single-character delimiter (`cut == 1 < 2`) is not stripped.
    assert_eq!(
        shorten_level_labels(&["-longlabel1", "-longlabel2"], 4),
        (
            vec!["-longlabel1".to_string(), "-longlabel2".to_string()],
            None
        )
    );

    // If any label equals the shared prefix exactly, stripping would empty it, so keep originals.
    assert_eq!(
        shorten_level_labels(&["exp-", "exp-longname"], 4),
        (vec!["exp-".to_string(), "exp-longname".to_string()], None)
    );

    // Alternate delimiters (`_`, `/`, `:`, `.`) strip shared prefixes cleanly.
    for (labels, expected_short, expected_prefix) in [
        (["run_stage_a", "run_stage_b"], ["a", "b"], "run_stage_"),
        (["gpu/a100", "gpu/h100"], ["a100", "h100"], "gpu/"),
        (["cfg:fast", "cfg:slow"], ["fast", "slow"], "cfg:"),
        (["v1.alpha", "v1.beta"], ["alpha", "beta"], "v1."),
    ] {
        let (short, pref) = shorten_level_labels(&labels, 3);
        assert_eq!(short, expected_short);
        assert_eq!(pref.as_deref(), Some(expected_prefix));
    }
}

#[test]
fn level_panel_axis_handles_negative_values_clamped_axis_max_and_interval_clamping() {
    // Negative values keep a negative floor and normalize near-zero ticks cleanly to 0.0.
    let neg = level_axis_for_values(&[-12.5, -4.0, 2.0], None);
    assert!(neg.floor < -12.5, "{neg:?}");
    assert!(neg.ceil > 2.0, "{neg:?}");
    assert!(neg.ticks.iter().all(|t| t.is_finite()));

    // Values exceeding axis_max clamp to axis_max while keeping ceil > floor.
    let above_max = level_axis_for_values(&[105.0, 110.0], Some(100.0));
    assert_eq!(above_max.ceil, 100.0, "{above_max:?}");
    assert!(above_max.floor < above_max.ceil, "{above_max:?}");

    // All-zero values keep floor == 0.0 and positive ceil.
    let zeros = level_axis_for_values(&[0.0, 0.0], None);
    assert_eq!(zeros.floor, 0.0, "{zeros:?}");
    assert!(zeros.ceil > 0.0, "{zeros:?}");

    // level_panel_axis_with_intervals handles both negative observed values (unclamped
    // lower CI) and non-negative percentage values whose CI extends past 100%.
    let mut model = load_base_comparison_model();
    model.run_inclusions[0].wall_seconds = Some(-5.0);
    model.run_inclusions[1].wall_seconds = Some(10.0);
    model.aggregates.push(MetricAggregate {
        metric: "wall_seconds".to_string(),
        unit: "s".to_string(),
        group_label: "factor=1".to_string(),
        included_count: 3,
        total_count: 3,
        comparable: true,
        not_comparable_reason: None,
        summary_kind: AggregateSummaryKind::Ci95,
        mean: Some(-5.0),
        std_dev: Some(1.0),
        ci95_half_width: Some(3.0),
        min: Some(-6.0),
        max: Some(-4.0),
        lower_bound: false,
    });
    let groups = level_groups(&model);
    let wall_axis = level_panel_axis_with_intervals(
        &model,
        &groups,
        &LEVEL_PANEL_METRICS[0],
        FULL_AXIS_TARGET_INTERVALS,
    );
    assert!(wall_axis.floor <= -8.0, "{wall_axis:?}");

    model.run_inclusions[0].gpu_util_mean_pct = Some(98.0);
    model.run_inclusions[1].gpu_util_mean_pct = Some(99.0);
    for agg in &mut model.aggregates {
        if agg.metric == "gpu_util_mean_pct" {
            agg.summary_kind = AggregateSummaryKind::Ci95;
            agg.mean = Some(98.0);
            agg.ci95_half_width = Some(15.0);
        }
    }
    let util_groups = level_groups(&model);
    let util_axis = level_panel_axis_with_intervals(
        &model,
        &util_groups,
        &LEVEL_PANEL_METRICS[2],
        FULL_AXIS_TARGET_INTERVALS,
    );
    assert!(util_axis.ceil <= 100.0, "{util_axis:?}");
}

#[test]
fn level_panel_title_lowercases_non_acronym_and_preserves_acronym_for_lower_bounds() {
    let mut model = load_base_comparison_model();
    let groups = level_groups(&model);
    assert_eq!(
        level_panel_title(&model, &groups, &LEVEL_PANEL_METRICS[0]),
        "Wall time (s)"
    );
    assert_eq!(
        level_panel_title(&model, &groups, &LEVEL_PANEL_METRICS[1]),
        "GPU energy (Wh)"
    );

    for agg in &mut model.aggregates {
        agg.lower_bound = true;
    }
    let groups = level_groups(&model);
    assert_eq!(
        level_panel_title(&model, &groups, &LEVEL_PANEL_METRICS[0]),
        "Observed wall time (s)"
    );
    assert_eq!(
        level_panel_title(&model, &groups, &LEVEL_PANEL_METRICS[1]),
        "Observed GPU energy (Wh)"
    );
    assert_eq!(
        level_panel_title(&model, &groups, &LEVEL_PANEL_METRICS[2]),
        "Observed GPU utilization (%)"
    );
}

#[test]
fn draw_level_panel_renders_crowded_beeswarm_clipped_ci_not_comparable_and_angled_compact_labels() {
    let mut model = load_base_comparison_model();
    let template = model.run_inclusions[0].clone();
    model.factor_name = Some("CONFIG".to_string());
    let levels = [
        "exp-lvl1", "exp-lvl2", "exp-lvl3", "exp-lvl4", "exp-lvl5", "exp-lvl6",
    ];
    model.overlay.factor_levels = levels.iter().map(|s| (*s).to_string()).collect();
    model.run_inclusions.clear();

    // Level 1: crowded (>= CROWDED_RUN_COUNT) with both included and excluded (hollow) runs.
    for i in 0..CROWDED_RUN_COUNT {
        let mut run = template.clone();
        run.job_id = format!("crowded-{i}");
        run.factor_value = Some("exp-lvl1".to_string());
        run.included_by_default = i != 0;
        run.gpu_util_mean_pct = Some(60.0 + (i % 2) as f64);
        model.run_inclusions.push(run);
    }
    // Levels 2..=6: one or two runs each.
    for (idx, level) in levels.iter().enumerate().skip(1) {
        let mut run = template.clone();
        run.job_id = format!("lvl-{idx}");
        run.factor_value = Some((*level).to_string());
        run.included_by_default = true;
        run.gpu_util_mean_pct = Some(match idx {
            1 => 99.0,
            2 => 95.0,
            3 => 100.0, // right at the top of the panel to exercise below-dot placement
            4 => 40.0,
            _ => 50.0,
        });
        model.run_inclusions.push(run);
    }

    let make_agg = |level: &str,
                    comparable: bool,
                    summary_kind: AggregateSummaryKind,
                    mean: Option<f64>,
                    ci: Option<f64>,
                    min: Option<f64>,
                    max: Option<f64>| MetricAggregate {
        metric: "gpu_util_mean_pct".to_string(),
        unit: "%".to_string(),
        group_label: format!("factor={level}"),
        included_count: 3,
        total_count: 3,
        comparable,
        not_comparable_reason: (!comparable).then(|| "gap".to_string()),
        summary_kind,
        mean,
        std_dev: Some(2.0),
        ci95_half_width: ci,
        min,
        max,
        lower_bound: false,
    };

    // Level 1: normal Ci95; Level 2: Ci95 clipped on BOTH ends (lo < 0, hi > 100);
    // Level 3: Ci95 clipped on top only; Level 4: not comparable; Level 5: RangeOnly;
    // Level 6: intentionally no aggregate (falls back to group.counted()).
    model.aggregates = vec![
        make_agg(
            "exp-lvl1",
            true,
            AggregateSummaryKind::Ci95,
            Some(60.5),
            Some(4.0),
            Some(60.0),
            Some(61.0),
        ),
        make_agg(
            "exp-lvl2",
            true,
            AggregateSummaryKind::Ci95,
            Some(50.0),
            Some(65.0),
            Some(10.0),
            Some(99.0),
        ),
        make_agg(
            "exp-lvl3",
            true,
            AggregateSummaryKind::Ci95,
            Some(95.0),
            Some(12.0),
            Some(90.0),
            Some(99.0),
        ),
        make_agg(
            "exp-lvl4",
            false,
            AggregateSummaryKind::NotComparable,
            None,
            None,
            None,
            None,
        ),
        make_agg(
            "exp-lvl5",
            true,
            AggregateSummaryKind::RangeOnly,
            Some(40.0),
            None,
            Some(35.0),
            Some(45.0),
        ),
    ];

    let groups = level_groups(&model);
    let (short_labels, stripped_prefix, angled, compact_n, footer_h) =
        level_panel_axis_layout(&groups, 210.0);
    assert_eq!(stripped_prefix.as_deref(), Some("exp-"));
    assert_eq!(short_labels[0], "lvl1");
    assert!(angled);
    assert!(compact_n, "6 columns in 210px => column_w=35 < 44");
    assert_eq!(footer_h, 98.0);

    let tokens = design_tokens();
    let mut narrow_svg = String::new();
    draw_level_panel(
        &mut narrow_svg,
        tokens,
        &model,
        &groups,
        &LEVEL_PANEL_METRICS[2],
        PanelBounds {
            left: 50.0,
            top: 40.0,
            right: 260.0, // width = 210 => column_w = 35 < 44 and < NOT_COMPARABLE_W (88)
            height: LEVEL_PANEL_H,
        },
    );
    // Compact angled n labels, rotated labels, stripped-prefix axis caption,
    // abbreviated "n/c", dotted range bar, and a doubly-clipped CI path with no H caps.
    assert!(
        narrow_svg.contains(r#"font-size="8.5">n=3</text>"#),
        "{narrow_svg}"
    );
    assert!(
        narrow_svg.contains(r#"font-size="8.5">n=1</text>"#),
        "{narrow_svg}"
    );
    assert!(narrow_svg.contains("rotate(-32 "), "{narrow_svg}");
    assert!(
        narrow_svg.contains(">CONFIG (exp-*)</text>"),
        "{narrow_svg}"
    );
    assert!(narrow_svg.contains(">n/c</text>"), "{narrow_svg}");
    assert!(
        narrow_svg.contains(r#"stroke-dasharray="2,2""#),
        "{narrow_svg}"
    );
    let clipped_paths: Vec<&str> = narrow_svg
        .lines()
        .filter(|line| line.contains("<path d=\"M"))
        .collect();
    assert!(
        clipped_paths.iter().any(|line| !line.contains(" H")),
        "a doubly clipped CI bar must omit both flat caps: {clipped_paths:?}"
    );
    assert!(
        clipped_paths
            .iter()
            .any(|line| line.matches(" H").count() == 1),
        "a single-side clipped CI bar must draw only one flat cap: {clipped_paths:?}"
    );

    // Wide panel with 4+ columns (>= 44px each, >= 88px each for "not comparable"):
    // angled == true, compact_n == false (`n = 3`), full "not comparable" text below top dot.
    let mut wide_svg = String::new();
    draw_level_panel(
        &mut wide_svg,
        tokens,
        &model,
        &groups,
        &LEVEL_PANEL_METRICS[2],
        PanelBounds {
            left: 50.0,
            top: 40.0,
            right: 650.0, // width = 600 => column_w = 100 >= NOT_COMPARABLE_W (88)
            height: LEVEL_PANEL_H,
        },
    );
    assert!(wide_svg.contains(">not comparable</text>"), "{wide_svg}");
    assert!(wide_svg.contains(">n = 3</text>"), "{wide_svg}");
    assert!(!wide_svg.contains(r#"font-size="8.5""#), "{wide_svg}");
}

#[test]
fn level_panel_caption_and_grouping_cover_empty_aggregates_mixed_bars_no_bars_and_grouping_axis() {
    // 1. Crowded multi-experiment comparison builds RunGrouping automatically;
    //    exercise level_axis_name, overlay_means, panel_aggregates, and level_groups
    //    for both multi-level and single-level RunGrouping.
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut ids = Vec::new();
    for i in 0..8 {
        let id = (97101 + i).to_string();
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
    let mut crowded = super::super::super::comparison::load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        None,
        super::super::super::series::ReportSource::Archive("bundle"),
    )
    .expect("crowded comparison");
    assert!(crowded.run_grouping.is_some());
    assert!(level_axis_name(&crowded).is_some());
    assert!(!overlay_means(&crowded).is_empty());
    assert!(!panel_aggregates(&crowded).is_empty());
    assert_eq!(level_groups(&crowded).len(), 2);

    // Single-level RunGrouping reports no multi-level axis name.
    let grouping = crowded.run_grouping.as_mut().expect("grouping");
    grouping.levels.truncate(1);
    grouping.level_by_run.fill(0);
    assert_eq!(level_axis_name(&crowded), None);

    let mut model = load_base_comparison_model();
    let template = model.run_inclusions[0].clone();

    // 2. Caption with empty aggregates and all single-run levels => "No bars" without
    //    appending "One counted run: no bar.".
    model.run_grouping = None;
    model.factor_name = Some("TP".to_string());
    model.overlay.factor_levels = vec!["1".to_string(), "2".to_string()];
    model.run_inclusions = vec![
        {
            let mut r = template.clone();
            r.factor_value = Some("1".to_string());
            r.included_by_default = true;
            r.wall_seconds = Some(100.0);
            r
        },
        {
            let mut r = template.clone();
            r.factor_value = Some("2".to_string());
            r.included_by_default = true;
            r.wall_seconds = Some(120.0);
            r
        },
    ];
    model.aggregates.clear();
    let groups = level_groups(&model);
    let no_bars =
        level_panel_caption_lines(&model, &groups, 200, (2, 4), FULL_AXIS_TARGET_INTERVALS)
            .join(" ");
    assert!(
        no_bars.contains("No bars: a level needs 2 counted runs for a range and 3 for a 95 % CI."),
        "{no_bars}"
    );
    assert!(!no_bars.contains("One counted run: no bar."), "{no_bars}");
    assert!(
        no_bars.contains("Value axes start at zero only where 0 is marked."),
        "{no_bars}"
    );

    // 3. Empty aggregates fallback with mixed 3-run (CI), 2-run (range), and 1-run levels.
    model.overlay.factor_levels = vec!["a".to_string(), "b".to_string(), "c".to_string()];
    model.run_inclusions.clear();
    for (lvl, count) in [("a", 3usize), ("b", 2), ("c", 1)] {
        for idx in 0..count {
            let mut r = template.clone();
            r.job_id = format!("{lvl}-{idx}");
            r.factor_value = Some(lvl.to_string());
            r.included_by_default = true;
            model.run_inclusions.push(r);
        }
    }
    let mixed_groups = level_groups(&model);
    let mixed_empty_agg = level_panel_caption_lines(
        &model,
        &mixed_groups,
        200,
        (2, 5),
        FULL_AXIS_TARGET_INTERVALS,
    )
    .join(" ");
    assert!(
        mixed_empty_agg.contains("Capped bars: 95 % Student-t CI"),
        "{mixed_empty_agg}"
    );
    assert!(
        mixed_empty_agg.contains("Dotted bars: observed range"),
        "{mixed_empty_agg}"
    );
    assert!(
        mixed_empty_agg.contains("One counted run: no bar."),
        "{mixed_empty_agg}"
    );

    // 4. Populated aggregates with mixed Ci95 + RangeOnly + lower_bound == true.
    model.aggregates = vec![
        MetricAggregate {
            metric: "wall_seconds".to_string(),
            unit: "s".to_string(),
            group_label: "factor=a".to_string(),
            included_count: 3,
            total_count: 3,
            comparable: true,
            not_comparable_reason: None,
            summary_kind: AggregateSummaryKind::Ci95,
            mean: Some(100.0),
            std_dev: Some(2.0),
            ci95_half_width: Some(4.0),
            min: Some(98.0),
            max: Some(102.0),
            lower_bound: true,
        },
        MetricAggregate {
            metric: "wall_seconds".to_string(),
            unit: "s".to_string(),
            group_label: "factor=b".to_string(),
            included_count: 2,
            total_count: 2,
            comparable: true,
            not_comparable_reason: None,
            summary_kind: AggregateSummaryKind::RangeOnly,
            mean: Some(110.0),
            std_dev: None,
            ci95_half_width: None,
            min: Some(108.0),
            max: Some(112.0),
            lower_bound: false,
        },
        MetricAggregate {
            metric: "wall_seconds".to_string(),
            unit: "s".to_string(),
            group_label: "factor=c".to_string(),
            included_count: 1,
            total_count: 1,
            comparable: true,
            not_comparable_reason: None,
            summary_kind: AggregateSummaryKind::IndividualOnly,
            mean: Some(120.0),
            std_dev: None,
            ci95_half_width: None,
            min: Some(120.0),
            max: Some(120.0),
            lower_bound: false,
        },
    ];
    let mixed_pop_groups = level_groups(&model);
    let mixed_pop = level_panel_caption_lines(
        &model,
        &mixed_pop_groups,
        240,
        (2, 6),
        FULL_AXIS_TARGET_INTERVALS,
    )
    .join(" ");
    assert!(
        mixed_pop.contains("≥: a counted run has telemetry gaps, so the total is a lower bound."),
        "{mixed_pop}"
    );
    assert!(
        mixed_pop.contains("Capped bars:") && mixed_pop.contains("Dotted bars:"),
        "{mixed_pop}"
    );

    // 5. Empty-aggregate fallback for range-only `(0, >0)` and CI-only `(>0, 0)` captions.
    model.aggregates.clear();
    model.overlay.factor_levels = vec!["r1".to_string()];
    model.run_inclusions = (0..2)
        .map(|idx| {
            let mut r = template.clone();
            r.job_id = format!("range-{idx}");
            r.factor_value = Some("r1".to_string());
            r.included_by_default = true;
            r
        })
        .collect();
    let range_only_groups = level_groups(&model);
    let range_only_cap = level_panel_caption_lines(
        &model,
        &range_only_groups,
        240,
        (2, 4),
        FULL_AXIS_TARGET_INTERVALS,
    )
    .join(" ");
    assert!(
        range_only_cap.contains("Dotted bars: observed range")
            && !range_only_cap.contains("Capped bars:"),
        "{range_only_cap}"
    );

    let mut third = template;
    third.job_id = "ci-2".to_string();
    third.factor_value = Some("r1".to_string());
    third.included_by_default = true;
    model.run_inclusions.push(third);
    let ci_only_groups = level_groups(&model);
    let ci_only_cap = level_panel_caption_lines(
        &model,
        &ci_only_groups,
        240,
        (2, 4),
        FULL_AXIS_TARGET_INTERVALS,
    )
    .join(" ");
    assert!(
        ci_only_cap.contains("Capped bars: 95 % Student-t CI")
            && !ci_only_cap.contains("Dotted bars:"),
        "{ci_only_cap}"
    );
}
