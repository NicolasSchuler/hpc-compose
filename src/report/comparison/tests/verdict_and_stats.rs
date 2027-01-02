use std::fs;
use std::path::Path;

use crate::job::AllocationEvidence;

use super::super::super::series::ReportSource;
use super::super::super::test_fixtures::{FixtureRun, write_tracked_job};
use super::super::factors::{FactorGroups, pair_sampling_warning};
use super::super::load_comparison_model_from_archive;
use super::super::model::{
    AggregateSummaryKind, FactorHint, FactorRole, IntervalKind, MetricContrast, PctIntervalMethod,
    RejectedFactor, RunInclusionStatus, VerdictId, VerdictStatus, fixed, signed,
};
use super::super::stats::{
    compute_metric_aggregate, log_ratio_welch_ci95_pct, metric_contrast, metric_specs,
    student_t_975,
};
use super::super::verdict::{
    VerdictInputs, build_verdict, describe_contrast, excludes_zero, interval_phrase,
    no_factor_verdict, runs_to_add,
};
use super::{TP, analyze, few, level_run, matrix_row, mk_inc, separated, two_candidates};

#[test]
fn contrasts_pick_welch_range_or_single_pair_and_report_effect_sizes() {
    let spec = &metric_specs()[0].spec;
    // 3 vs 3: Welch interval and Hedges' g.
    let welch = metric_contrast(
        spec,
        ("a", &[10.0, 12.0, 14.0]),
        ("b", &[5.0, 6.0, 7.0]),
        false,
    )
    .unwrap();
    assert_eq!(welch.interval_kind, IntervalKind::WelchCi95);
    assert_eq!((welch.mean_base, welch.mean_treat), (12.0, 6.0));
    assert_eq!(welch.delta_pct, Some(-50.0));
    assert_eq!(welch.speedup_x, Some(2.0));
    assert_eq!((welch.runs_to_add_base, welch.runs_to_add_treat), (0, 0));
    // se² = 4/3 + 1/3 = 5/3; df = (5/3)² / ((1/3)²/2 + (4/3)²/2) = 50/17 ≈ 2.94,
    // floored to t(2).
    let half = student_t_975(2) * (5.0_f64 / 3.0).sqrt();
    assert!((welch.interval_low.unwrap() - (-6.0 - half)).abs() < 1e-3);
    assert!((welch.interval_high.unwrap() - (-6.0 + half)).abs() < 1e-3);
    // Log-ratio Welch 95 % CI on strictly positive values respects
    // denominator variance and stays above −100 %.
    assert_eq!(
        welch.pct_interval_method,
        Some(PctIntervalMethod::LogRatioWelch)
    );
    let (expected_lo_pct, expected_hi_pct) =
        log_ratio_welch_ci95_pct(&[10.0, 12.0, 14.0], &[5.0, 6.0, 7.0]).unwrap();
    assert!((welch.interval_low_pct.unwrap() - expected_lo_pct).abs() < 1e-3);
    assert!((welch.interval_high_pct.unwrap() - expected_hi_pct).abs() < 1e-3);
    assert!(welch.interval_low_pct.unwrap() > -100.0);
    // Pooled sd = sqrt((2·4 + 2·1)/4) = 1.5811; J = 1 − 3/15 = 0.8.
    let g = 0.8 * -6.0 / 2.5_f64.sqrt();
    assert!((welch.hedges_g.unwrap() - g).abs() < 1e-3);

    let constant = metric_contrast(spec, ("a", &[3.0; 3]), ("b", &[3.0; 3]), false).unwrap();
    assert_eq!(
        (constant.interval_low, constant.interval_high),
        (Some(0.0), Some(0.0))
    );
    assert_eq!(constant.hedges_g, None, "zero pooled variance");
    // Identical runs give no interval to speak of, and the sentence says so.
    assert_eq!(
        interval_phrase(&constant).as_deref(),
        Some("95 % CI 0.0 % with no spread between runs")
    );
    let shifted = metric_contrast(spec, ("a", &[4.0; 3]), ("b", &[3.0; 3]), false).unwrap();
    assert_eq!(
        interval_phrase(&shifted).as_deref(),
        Some("95 % CI −25.0 % with no spread between runs")
    );

    let range = metric_contrast(spec, ("a", &[10.0, 20.0]), ("b", &[12.0]), true).unwrap();
    assert_eq!(range.interval_kind, IntervalKind::PairwiseRange);
    assert_eq!(
        (range.interval_low, range.interval_high),
        (Some(-8.0), Some(2.0))
    );
    assert_eq!((range.runs_to_add_base, range.runs_to_add_treat), (1, 2));
    assert_eq!(range.hedges_g, None);
    assert!(range.confounded);
    assert_eq!(
        interval_phrase(&range).as_deref(),
        Some("range −53.3 … +13.3 %")
    );
    assert_eq!(
        runs_to_add(&range, "TP").as_deref(),
        Some("1 TP=a run and 2 TP=b runs")
    );
    assert_eq!(runs_to_add(&welch, "TP"), None);
    assert!(
        interval_phrase(&welch).unwrap().starts_with("95 % CI −"),
        "{:?}",
        interval_phrase(&welch)
    );

    let energy = &metric_specs()[1].spec;
    let pair = metric_contrast(energy, ("a", &[0.0]), ("b", &[4.0]), false).unwrap();
    assert_eq!(pair.interval_kind, IntervalKind::SinglePair);
    assert_eq!((pair.interval_low, pair.interval_high), (None, None));
    assert_eq!(pair.delta_pct, None, "zero baseline has no relative change");
    assert_eq!(pair.speedup_x, None, "energy is not a duration");
    assert_eq!(interval_phrase(&pair), None);
    assert!(metric_contrast(spec, ("a", &[]), ("b", &[1.0]), false).is_none());

    // A metric that is itself a percentage states percentage points, and
    // Hedges' g is hidden below 3 runs per group.
    let util = &metric_specs()[2].spec;
    let points = metric_contrast(util, ("a", &[40.0, 42.0]), ("b", &[63.0, 65.0]), false).unwrap();
    assert_eq!(points.hedges_g, None);
    assert_eq!(
        interval_phrase(&points).as_deref(),
        Some("range +21.0 … +25.0 pp")
    );
    assert_eq!(
        describe_contrast(&points),
        "GPU utilization: 41.00 → 64.00 % (+23.0 pp), range +21.00 … +25.00 pp"
    );

    let line = describe_contrast(&welch);
    assert!(
        line.starts_with("Wall time: 12.00 → 6.00 s (−50.0 %), 95 % CI −"),
        "{line}"
    );
    assert!(describe_contrast(&range).ends_with(", range −8.00 … +2.00 s"));
    assert!(describe_contrast(&pair).ends_with(", single pair"));
    let bound = MetricContrast {
        lower_bound: true,
        ..pair.clone()
    };
    assert!(
        describe_contrast(&bound).starts_with("GPU energy: ≥ 0.00 → ≥ 4.00 Wh"),
        "{}",
        describe_contrast(&bound)
    );
}

#[test]
fn numbers_round_halves_away_from_zero_and_carry_typographic_signs() {
    assert_eq!(fixed(0.25, 1), "0.3");
    assert_eq!(fixed(-0.25, 1), "-0.3");
    assert_eq!(fixed(-0.04, 1), "0.0", "no negative zero");
    assert_eq!(fixed(95.0, 0), "95");
    assert_eq!(fixed(1059.5, 2), "1059.50");
    assert_eq!(signed(-27.25, 1), "−27.3");
    assert_eq!(signed(2.0, 1), "+2.0");
    assert_eq!(signed(-0.04, 1), "0.0");
    assert_eq!(signed(0.0, 2), "0.00");
}

#[test]
fn verdict_names_what_is_missing_when_nothing_can_be_compared() {
    let lonely = [
        level_run("1", "1", 10.0, true),
        RunInclusionStatus {
            exclusion_reasons: vec!["job did not complete (FAILED)".to_string()],
            ..level_run("2", "2", 9.0, false)
        },
    ];
    let v = analyze(TP, &lonely, &[]).verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::TooFewRuns, VerdictStatus::Inconclusive)
    );
    assert_eq!(
        v.headline,
        "Too few runs to compare: 1 of 2 is counted, and at least two are needed."
    );
    assert_eq!(v.reasons, ["2: job did not complete (FAILED)"]);

    let pair = [
        level_run("1", "1", 10.0, true),
        level_run("2", "2", 9.0, true),
    ];
    let v = analyze(None, &pair, &[]).verdict;
    assert_eq!(v.id, VerdictId::NoFactor);
    assert_eq!(
        v.headline,
        "No primary factor is selected, so the runs are described but not compared."
    );
    assert_eq!(
        v.detail,
        "2 config/resource settings differ (services.app.environment.TP and services.app.image); choose one with --factor to compare its levels."
    );

    let same = [
        level_run("1", "1", 10.0, true),
        level_run("2", "1", 9.0, true),
    ];
    let v = analyze(TP, &same, &[]).verdict;
    assert_eq!(v.id, VerdictId::SingleLevel);
    assert_eq!(
        v.headline,
        "Every counted run uses the same TP, so there is nothing to compare."
    );

    let mut blank = few();
    for run in &mut blank {
        run.wall_seconds = None;
        run.gpu_energy_wh = None;
        run.gpu_util_mean_pct = None;
    }
    let v = analyze(TP, &blank, &[]).verdict;
    assert_eq!(v.id, VerdictId::NoMetrics);
    assert!(v.headline.contains("missing for at least one TP level"));
}

#[test]
fn verdict_is_significant_only_with_a_welch_interval_that_excludes_zero() {
    // Wall time and GPU energy are clearly apart, GPU utilization is the
    // same in every run: the mixed case, stated metric by metric.
    let analysis = analyze(TP, &separated(), &[]);
    let v = &analysis.verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::Significant, VerdictStatus::Significant)
    );
    assert_eq!(
        v.headline,
        "TP=2 lowers wall time by 50.0 % compared with TP=1 (95 % CI −55.3 … −44.1 %; 3 runs \
         per level)."
    );
    assert_eq!(
        v.detail,
        "GPU energy also differs; GPU utilization shows no clear difference (its 95 % CI \
         includes zero)."
    );
    assert_eq!(v.reasons.len(), 3, "one evidence line per verdict metric");
    assert!(v.reasons[0].starts_with("Wall time: 100.00 → 50.00 s (−50.0 %), 95 % CI −"));
    assert!(
        analysis
            .contrasts
            .iter()
            .all(|c| c.interval_kind == IntervalKind::WelchCi95)
    );

    // With a Welch interval on every metric and none excluding zero the
    // sentence says so and claims nothing.
    let overlapping = [
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 120.0, true),
        level_run("3", "1", 80.0, true),
        level_run("4", "2", 101.0, true),
        level_run("5", "2", 121.0, true),
        level_run("6", "2", 79.0, true),
    ];
    let v = analyze(TP, &overlapping, &[]).verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::NoDifference, VerdictStatus::NoDifference)
    );
    assert_eq!(
        v.headline,
        "No clear difference between TP=2 and TP=1: the 95 % Welch intervals for wall time, \
         GPU energy and GPU utilization include zero (3 runs per level)."
    );
}

#[test]
fn verdict_states_the_range_and_the_runs_to_add_below_three_runs_per_level() {
    let v = analyze(TP, &few(), &[]).verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::RangeOnly, VerdictStatus::Inconclusive)
    );
    assert_eq!(
        v.headline,
        "Wall time is 51.0 % lower with TP=2 than with TP=1 in these runs (range −52.9 … \
         −49.0 %; 1 vs 2 runs)."
    );
    assert_eq!(
        v.detail,
        "Too few runs for a 95 % CI: add 1 TP=1 run and 2 TP=2 runs."
    );
    assert!(!v.headline.contains("CI"), "no interval is claimed");

    // Three runs in one level are not enough either: both need three.
    let uneven = [
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 104.0, true),
        level_run("3", "1", 102.0, true),
        level_run("4", "2", 50.0, true),
        level_run("5", "2", 52.0, true),
    ];
    let analysis = analyze(TP, &uneven, &[]);
    assert_eq!(analysis.verdict.id, VerdictId::RangeOnly);
    assert_eq!(
        analysis.verdict.detail,
        "Too few runs for a 95 % CI: add 1 TP=2 run."
    );
    assert!(
        analysis
            .contrasts
            .iter()
            .all(|c| c.interval_kind == IntervalKind::PairwiseRange)
    );

    let pair = [
        level_run("1", "1", 100.0, true),
        level_run("2", "2", 50.0, true),
    ];
    let v = analyze(TP, &pair, &[]).verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::SinglePair, VerdictStatus::Inconclusive)
    );
    assert_eq!(
        v.headline,
        "Wall time is 50.0 % lower with TP=2 than with TP=1 in this one pair of runs."
    );
    assert_eq!(
        v.detail,
        "One run per level shows a difference, not how certain it is: add 2 TP=1 runs and 2 \
         TP=2 runs for a 95 % CI."
    );
}

#[test]
fn verdict_with_many_confounders_names_two_and_lists_all_in_reading_order() {
    // Outcome rows first in the matrix, then telemetry, settings,
    // resources and hardware: the sentence names the hardware and the
    // resources first, and the reasons keep every row.
    let split = |a: &'static str, b: &'static str| [Some(a), Some(a), Some(b)];
    let mut rows = Vec::new();
    for i in 0..20 {
        let path = format!("services.worker-{i:02}.status");
        rows.push(matrix_row("outcome", &path, &split("COMPLETED", "FAILED")));
    }
    rows.push(matrix_row("evidence", "sampler", &split("5", "10")));
    for i in 0..10 {
        let path = format!("services.app.environment.OPT_{i}");
        rows.push(matrix_row("config", &path, &split("a", "b")));
    }
    rows.push(matrix_row("host", "host.gpu_model", &split("A100", "H100")));
    rows.push(matrix_row("resources", "x-slurm.gpus", &split("1", "4")));
    let analysis = analyze(TP, &few(), &rows);
    let v = &analysis.verdict;
    assert_eq!(v.id, VerdictId::Confounded);
    assert!(
        v.headline.contains(
            ", but the GPU model, x-slurm.gpus and 31 other recorded fields also differ \
             between the two groups, "
        ),
        "{}",
        v.headline
    );
    assert!(v.headline.chars().count() < 300, "{}", v.headline);
    assert!(
        v.detail.starts_with(
            "To attribute it, compare runs that share the same GPU model, x-slurm.gpus and \
             the 31 other recorded fields listed."
        ),
        "{}",
        v.detail
    );
    assert_eq!(v.reasons.len(), 33);
    assert!(v.reasons[0].starts_with("GPU model: "), "{:?}", v.reasons);
    assert!(
        v.reasons[1].starts_with("x-slurm.gpus: "),
        "{:?}",
        v.reasons
    );
    assert!(v.reasons[2].starts_with("OPT_0: "), "{:?}", v.reasons);
    assert!(
        v.reasons[32].starts_with("services.worker-19.status: "),
        "{:?}",
        v.reasons
    );
}

#[test]
fn verdict_names_a_confounder_once_and_never_calls_a_confounded_difference_significant() {
    // A setting that differs between the levels confounds them.
    let gpu = matrix_row(
        "host",
        "host.gpu_model",
        &[Some("A100"), Some("A100"), Some("H100")],
    );
    let analysis = analyze(TP, &few(), &[gpu]);
    assert!(analysis.contrasts.iter().all(|c| c.confounded));
    let v = &analysis.verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::Confounded, VerdictStatus::Confounded)
    );
    assert_eq!(
        v.headline,
        "Wall time is 51.0 % lower with TP=2 than with TP=1 in these runs (range −52.9 … \
         −49.0 %; 1 vs 2 runs), but the GPU model also differs between the two groups, so \
         the difference cannot be attributed to TP alone."
    );
    assert_eq!(
        v.detail,
        "To attribute it, compare runs that share the same GPU model. For a 95 % CI, also \
         add 1 TP=1 run and 2 TP=2 runs."
    );
    assert_eq!(v.reasons, ["GPU model: 3 = H100 · others = A100"]);
    assert_eq!(analysis.confounder_count, 1);

    // Even a Welch interval far from zero is not called significant
    // while another setting differs between the levels.
    let split = matrix_row(
        "host",
        "host.gpu_model",
        &[
            Some("A100"),
            Some("A100"),
            Some("A100"),
            Some("H100"),
            Some("H100"),
            Some("H100"),
        ],
    );
    let v = analyze(TP, &separated(), &[split]).verdict;
    assert_eq!(
        (v.id, v.status),
        (VerdictId::Confounded, VerdictStatus::Confounded)
    );
    assert!(
        v.headline.starts_with(
            "Wall time is 50.0 % lower with TP=2 than with TP=1 in these runs (95 % CI −55.3 \
             … −44.1 %; 3 runs per level), but the GPU model also differs"
        ),
        "{}",
        v.headline
    );
    assert_eq!(
        v.detail,
        "To attribute it, compare runs that share the same GPU model."
    );

    // A raw spec path reads without an article; two confounders are
    // joined in one sentence, hardware before workload settings.
    let image = matrix_row(
        "config",
        "services.app.image",
        &[Some("a:1"), Some("a:1"), Some("a:2")],
    );
    let kernel = matrix_row(
        "host",
        "host.kernel",
        &[Some("6.8"), Some("6.8"), Some("6.9")],
    );
    let v = analyze(TP, &few(), &[image, kernel]).verdict;
    assert!(
        v.headline.contains(
            ", but the kernel and services.app.image also differ between the two groups, "
        ),
        "{}",
        v.headline
    );
    assert_eq!(v.reasons.len(), 2);

    // The same mix in every level is balanced, not confounding.
    let balanced_runs = [
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 104.0, true),
        level_run("3", "2", 50.0, true),
        level_run("4", "2", 52.0, true),
    ];
    let balanced = matrix_row(
        "host",
        "host.kernel",
        &[Some("6.8"), Some("6.9"), Some("6.8"), Some("6.9")],
    );
    let analysis = analyze(TP, &balanced_runs, &[balanced]);
    assert!(analysis.contrasts.iter().all(|c| !c.confounded));
    assert_eq!(analysis.verdict.id, VerdictId::RangeOnly);
    assert_eq!(
        analysis.confounder_count, 1,
        "listed, but not between groups"
    );
    assert!(!analysis.confounders[0].differs_between_groups);
}

#[test]
fn statistical_guardrails_enforce_n3_ci_n2_range_and_unequal_uptime() {
    let energy = &metric_specs()[1];
    // n = 2 -> range only, NEVER ci95.
    let r1 = mk_inc("1", 1.0, 10.0, true);
    let r2 = mk_inc("2", 1.0, 14.0, true);
    let agg2 = compute_metric_aggregate(energy, "all", &[&r1, &r2], 2);
    assert_eq!(agg2.summary_kind, AggregateSummaryKind::RangeOnly);
    assert!(agg2.ci95_half_width.is_none());
    assert_eq!(agg2.min, Some(10.0));
    assert_eq!(agg2.max, Some(14.0));
    assert!(!agg2.lower_bound);

    // n = 3 -> exact t(0.975, 2) = 4.302653 95% CI.
    let r3 = mk_inc("3", 1.0, 12.0, true);
    let agg3 = compute_metric_aggregate(energy, "all", &[&r1, &r2, &r3], 4);
    assert_eq!(agg3.summary_kind, AggregateSummaryKind::Ci95);
    assert_eq!(agg3.included_count, 3);
    assert_eq!(agg3.total_count, 4);
    // s = 2.0, ci95 = 4.302653 * 2.0 / sqrt(3) = 4.968276
    let expected_ci = 4.302_653 * 2.0 / 3.0_f64.sqrt();
    assert!((agg3.ci95_half_width.unwrap() - expected_ci).abs() < 0.001);

    // Telemetry uptime more than 5 percentage points apart on an
    // integrated total -> not comparable.
    let r_partial = mk_inc("4", 0.60, 8.0, true);
    let agg_uneq = compute_metric_aggregate(energy, "all", &[&r1, &r_partial], 2);
    assert!(!agg_uneq.comparable);
    assert_eq!(agg_uneq.summary_kind, AggregateSummaryKind::NotComparable);
    assert_eq!(
        agg_uneq.not_comparable_reason.as_deref(),
        Some("not comparable (telemetry uptime differs: 60.0 … 100.0 %)")
    );
    // Exactly 5 points apart is still comparable.
    let r_edge = mk_inc("5", 0.95, 8.0, true);
    assert!(compute_metric_aggregate(energy, "all", &[&r1, &r_edge], 2).comparable);
    // Wall time is no integrated total: uptime does not matter.
    let wall = &metric_specs()[0];
    assert!(compute_metric_aggregate(wall, "all", &[&r1, &r_partial], 2).comparable);

    // A lower-bound total marks the aggregate.
    let bound = RunInclusionStatus {
        gpu_energy_evidence: AllocationEvidence::LowerBound,
        ..mk_inc("6", 0.97, 9.0, true)
    };
    assert!(compute_metric_aggregate(energy, "all", &[&r1, &bound], 2).lower_bound);
    assert!(!compute_metric_aggregate(wall, "all", &[&r1, &bound], 2).lower_bound);

    // Large df asymptotic accuracy check (df = 60 -> ~2.0003).
    assert!((student_t_975(60) - 2.0003).abs() < 0.001);
    assert!(student_t_975(0).is_nan());

    // n = 0 and n = 1 individual_only paths.
    let agg0 = compute_metric_aggregate(energy, "all", &[], 2);
    assert_eq!(agg0.summary_kind, AggregateSummaryKind::IndividualOnly);
    assert!(agg0.mean.is_none());

    let agg1 = compute_metric_aggregate(energy, "all", &[&r1], 2);
    assert_eq!(agg1.summary_kind, AggregateSummaryKind::IndividualOnly);
    assert_eq!(agg1.mean, Some(10.0));

    // Unknown uptime on an uptime-sensitive metric fails closed when k >= 2.
    let r_unknown = RunInclusionStatus {
        coverage_ratio: None,
        ..mk_inc("7", 1.0, 12.0, true)
    };
    let agg_unknown = compute_metric_aggregate(energy, "all", &[&r1, &r_unknown], 2);
    assert!(!agg_unknown.comparable);
    assert_eq!(
        agg_unknown.summary_kind,
        AggregateSummaryKind::NotComparable
    );
    assert!(
        agg_unknown
            .not_comparable_reason
            .as_deref()
            .is_some_and(|r| r.contains("uptime unknown")),
        "{:?}",
        agg_unknown.not_comparable_reason
    );
}

#[test]
fn lower_bound_verdict_three_level_confounders_tiny_diff_mixed_n_and_uptime_suppression() {
    // 1. Lower-bound energy never claims "lowers GPU energy" and preserves per-level bounds.
    let mut lb_runs = vec![
        RunInclusionStatus {
            wall_seconds: Some(100.0),
            gpu_energy_wh: Some(50.0),
            gpu_energy_evidence: AllocationEvidence::Complete,
            ..level_run("1", "1", 100.0, true)
        },
        RunInclusionStatus {
            wall_seconds: Some(100.0),
            gpu_energy_wh: Some(52.0),
            gpu_energy_evidence: AllocationEvidence::Complete,
            ..level_run("2", "1", 100.0, true)
        },
        RunInclusionStatus {
            wall_seconds: Some(100.0),
            gpu_energy_wh: Some(48.0),
            gpu_energy_evidence: AllocationEvidence::Complete,
            ..level_run("3", "1", 100.0, true)
        },
        RunInclusionStatus {
            wall_seconds: Some(100.0),
            gpu_energy_wh: Some(30.0),
            gpu_energy_evidence: AllocationEvidence::LowerBound,
            coverage_ratio: Some(0.97),
            ..level_run("4", "2", 100.0, true)
        },
        RunInclusionStatus {
            wall_seconds: Some(100.0),
            gpu_energy_wh: Some(31.0),
            gpu_energy_evidence: AllocationEvidence::LowerBound,
            coverage_ratio: Some(0.97),
            ..level_run("5", "2", 100.0, true)
        },
        RunInclusionStatus {
            wall_seconds: Some(100.0),
            gpu_energy_wh: Some(29.0),
            gpu_energy_evidence: AllocationEvidence::LowerBound,
            coverage_ratio: Some(0.97),
            ..level_run("6", "2", 100.0, true)
        },
    ];
    let analysis = analyze(TP, &lb_runs, &[]);
    let energy_c = analysis
        .contrasts
        .iter()
        .find(|c| c.metric == "gpu_energy_wh")
        .unwrap();
    assert!(energy_c.lower_bound);
    assert!(!energy_c.base_lower_bound);
    assert!(energy_c.treat_lower_bound);
    assert!(
        describe_contrast(energy_c).starts_with("GPU energy: 50.00 → ≥ 30.00 Wh"),
        "{}",
        describe_contrast(energy_c)
    );
    assert!(
        analysis.verdict.headline.contains("Observed GPU energy is")
            && analysis
                .verdict
                .headline
                .contains("lower-bound telemetry, so total GPU energy cannot be ordered"),
        "{}",
        analysis.verdict.headline
    );
    assert!(!analysis.verdict.headline.contains("lowers GPU energy"));

    // 2. Uptime-sensitive contrasts are suppressed when uptime is incomparable.
    lb_runs[3].coverage_ratio = None;
    let suppressed = analyze(TP, &lb_runs, &[]);
    assert!(
        !suppressed
            .contrasts
            .iter()
            .any(|c| c.metric == "gpu_energy_wh" || c.metric == "idle_gpu_seconds")
    );

    // 3. 3-level comparison: confounder isolated to level 3 does not leak into (1, 2) verdict.
    let three_levels = vec![
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 102.0, true),
        level_run("3", "1", 98.0, true),
        level_run("4", "2", 60.0, true),
        level_run("5", "2", 62.0, true),
        level_run("6", "2", 58.0, true),
        level_run("7", "3", 40.0, true),
        level_run("8", "3", 42.0, true),
        level_run("9", "3", 38.0, true),
    ];
    let rows = vec![
        matrix_row(
            "host",
            "host.gpu_driver",
            &[
                Some("570"),
                Some("570"),
                Some("570"),
                Some("570"),
                Some("570"),
                Some("570"),
                Some("565"),
                Some("565"),
                Some("565"),
            ],
        ),
        matrix_row(
            "host",
            "host.gpu_model",
            &[
                Some("A100"),
                Some("A100"),
                Some("A100"),
                Some("H100"),
                Some("H100"),
                Some("H100"),
                Some("A100"),
                Some("A100"),
                Some("A100"),
            ],
        ),
    ];
    let three_a = analyze(TP, &three_levels, &rows);
    assert_eq!(three_a.verdict.id, VerdictId::Confounded);
    assert!(
        three_a.verdict.headline.contains("GPU model"),
        "{}",
        three_a.verdict.headline
    );
    assert!(
        !three_a.verdict.headline.contains("GPU driver"),
        "level 3 driver confounder leaked into (1, 2): {}",
        three_a.verdict.headline
    );

    // 4. Tiny negative significant diff (-0.04%) never says "raises ... by 0.0 %".
    let tiny_neg = vec![
        level_run("1", "1", 1000.0, true),
        level_run("2", "1", 1000.0, true),
        level_run("3", "1", 1000.0, true),
        level_run("4", "2", 999.6, true),
        level_run("5", "2", 999.6, true),
        level_run("6", "2", 999.6, true),
    ];
    let tiny_a = analyze(TP, &tiny_neg, &[]);
    assert!(
        tiny_a
            .verdict
            .headline
            .contains("lowers wall time by < 0.1 %"),
        "{}",
        tiny_a.verdict.headline
    );

    // 5. Mixed sample-count prose: 3v3 wall time (no diff) + 1v1 GPU util never prints
    //    "add ." or "95 % CI includes zero" for a single-pair metric.
    let mut mixed = vec![
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 120.0, true),
        level_run("3", "1", 80.0, true),
        level_run("4", "2", 101.0, true),
        level_run("5", "2", 121.0, true),
        level_run("6", "2", 79.0, true),
    ];
    for (idx, run) in mixed.iter_mut().enumerate() {
        run.gpu_energy_wh = None;
        if idx != 0 && idx != 3 {
            run.gpu_util_mean_pct = None;
        }
    }
    let mixed_a = analyze(TP, &mixed, &[]);
    assert_eq!(mixed_a.verdict.id, VerdictId::NoDifference);
    assert!(
        !mixed_a.verdict.detail.contains("add ."),
        "{}",
        mixed_a.verdict.detail
    );
    assert!(
        mixed_a
            .verdict
            .detail
            .contains("too few runs for a 95 % CI"),
        "{}",
        mixed_a.verdict.detail
    );
}

#[test]
fn log_ratio_welch_ci_respects_denominator_variance_and_hides_hedges_g_below_three() {
    let wall = &metric_specs()[0].spec;
    // High-variance n = 3 positive runs: linear scaling would allow
    // nonsensical < -100 % lower bounds, while log-ratio Welch stays > -100 %.
    let high_var = metric_contrast(
        wall,
        ("a", &[10.0, 15.0, 25.0]),
        ("b", &[4.0, 5.0, 6.0]),
        false,
    )
    .unwrap();
    assert_eq!(
        high_var.pct_interval_method,
        Some(PctIntervalMethod::LogRatioWelch)
    );
    assert!(
        high_var.interval_low_pct.unwrap() > -100.0,
        "{:?}",
        high_var.interval_low_pct
    );

    // Zero value falls back cleanly to linear_approx.
    let with_zero = metric_contrast(
        wall,
        ("a", &[10.0, 12.0, 14.0]),
        ("b", &[0.0, 1.0, 2.0]),
        false,
    )
    .unwrap();
    assert_eq!(
        with_zero.pct_interval_method,
        Some(PctIntervalMethod::LinearApprox)
    );

    // n = 2 per group hides Hedges' g.
    let n2 = metric_contrast(wall, ("a", &[10.0, 12.0]), ("b", &[5.0, 6.0]), false).unwrap();
    assert_eq!(n2.hedges_g, None);
}

#[test]
fn comparison_accepts_script_sha256_and_redacted_fingerprints_and_warns_when_hidden() {
    // 1. no_factor_verdict never says bare "No config or resource setting differs"
    //    when snapshots were export-redacted or script_sha256 differs.
    let v_redacted = no_factor_verdict(FactorHint {
        candidates: &[],
        rejected: None,
        has_redacted_snapshots: true,
        script_sha256_differs: true,
    });
    assert!(
        v_redacted.detail.contains("redacted export fields")
            && v_redacted.detail.contains("--factor script_sha256"),
        "{}",
        v_redacted.detail
    );
    assert!(
        !v_redacted
            .detail
            .contains("No config or resource setting differs")
    );

    // 2. --factor script_sha256 and --factor services.app.environment (fingerprint alias)
    //    both work on exported-style records.
    let tmp = tempfile::tempdir().unwrap();
    for (id, sha, fp) in [
        ("98301", "a".repeat(64), "<redacted:1111aaaa>"),
        ("98302", "b".repeat(64), "<redacted:2222bbbb>"),
    ] {
        let run = FixtureRun::new(id);
        write_tracked_job(tmp.path(), &run);
        let path = tmp.path().join(format!(".hpc-compose/jobs/{id}.json"));
        let mut rec: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        rec["script_sha256"] = serde_json::json!(sha);
        rec["config_snapshot_yaml"] = serde_json::json!(format!(
            "version: \"2\"\nname: fixture-bench\nservices:\n  app:\n    image: busybox\nredacted_fingerprints:\n  services.app.environment: \"{fp}\"\n"
        ));
        fs::write(&path, serde_json::to_string_pretty(&rec).unwrap()).unwrap();
    }
    let ids = ["98301".to_string(), "98302".to_string()];
    let by_script = load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("script_sha256"),
        ReportSource::Archive("bundle"),
    )
    .unwrap();
    assert_eq!(by_script.selected_factor.as_deref(), Some("script_sha256"));
    assert!(by_script.has_redacted_snapshots);
    assert!(by_script.script_sha256_differs);

    let by_fp_alias = load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment"),
        ReportSource::Archive("bundle"),
    )
    .unwrap();
    assert_eq!(
        by_fp_alias.selected_factor.as_deref(),
        Some("redacted_fingerprints.services.app.environment")
    );
    let fp_row = by_fp_alias
        .factor_rows
        .iter()
        .find(|r| r.path == "redacted_fingerprints.services.app.environment")
        .unwrap();
    assert_eq!(fp_row.role, FactorRole::PrimaryFactor);
    assert_eq!(fp_row.label, "app.environment (redacted fingerprint)");
}

#[test]
fn excludes_zero_requires_same_sign_agreement_between_arithmetic_and_log_ratio_intervals_in_rust_and_js()
 {
    // Bimodal counterexample where arithmetic mean(treat) < mean(base)
    // (`30 < 50.5`, arithmetic CI strictly negative) while geometric
    // mean(treat) > geom_mean(base) (`30 > 10`, log-ratio CI strictly positive).
    let mut base = vec![1.0_f64; 15];
    base.extend(std::iter::repeat_n(100.0_f64, 15));
    let treat = vec![30.0_f64; 30];

    let wall = &metric_specs()[0].spec;
    let contrast =
        metric_contrast(wall, ("base", &base), ("treat", &treat), false).expect("bimodal contrast");
    assert_eq!(contrast.interval_kind, IntervalKind::WelchCi95);
    assert!(
        contrast.interval_high.is_some_and(|hi| hi < 0.0),
        "expected strictly negative arithmetic CI: {contrast:?}"
    );
    assert!(
        contrast.interval_low_pct.is_some_and(|lo| lo > 0.0),
        "expected strictly positive log-ratio pct CI: {contrast:?}"
    );
    assert!(
        !excludes_zero(&contrast),
        "opposite-sign arithmetic and log-ratio CIs must not exclude zero: {contrast:?}"
    );

    // Same-sign positive and negative intervals still exclude zero, and
    // single-interval fallbacks keep working cleanly.
    let mut same_pos = contrast.clone();
    same_pos.interval_low = Some(1.0);
    same_pos.interval_high = Some(5.0);
    same_pos.interval_low_pct = Some(2.0);
    same_pos.interval_high_pct = Some(10.0);
    assert!(excludes_zero(&same_pos));

    let mut same_neg = contrast.clone();
    same_neg.interval_low = Some(-5.0);
    same_neg.interval_high = Some(-1.0);
    same_neg.interval_low_pct = Some(-10.0);
    same_neg.interval_high_pct = Some(-2.0);
    assert!(excludes_zero(&same_neg));

    let mut abs_only = same_neg.clone();
    abs_only.interval_low_pct = None;
    abs_only.interval_high_pct = None;
    assert!(excludes_zero(&abs_only));

    // Verify exact JS parity in `src/report/assets/ports/comparison_stats.js::excludesZero`.
    let skip_allowed = std::env::var("HPC_COMPOSE_SKIP_NODE_TESTS").is_ok_and(|value| value == "1");
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let ports_paths: Vec<String> = [
        "src/report/assets/ports/format.js",
        "src/report/assets/ports/integrator.js",
        "src/report/assets/ports/comparison_factors.js",
        "src/report/assets/ports/comparison_stats.js",
    ]
    .iter()
    .map(|rel| manifest_dir.join(rel).to_string_lossy().into_owned())
    .collect();
    let ports_json = serde_json::to_string(&ports_paths).expect("ports paths json");
    let contrast_json = serde_json::to_string(&contrast).expect("contrast json");
    let same_pos_json = serde_json::to_string(&same_pos).expect("same_pos json");
    let same_neg_json = serde_json::to_string(&same_neg).expect("same_neg json");
    let abs_only_json = serde_json::to_string(&abs_only).expect("abs_only json");
    let script = format!(
        concat!(
            "const fs = require('fs');\n",
            "const vm = require('vm');\n",
            "const ctx = {{}};\n",
            "for (const p of {ports}) {{\n",
            "  vm.runInNewContext(fs.readFileSync(p, 'utf8'), ctx);\n",
            "}}\n",
            "const cases = [\n",
            "  ['bimodal', {bimodal}, false],\n",
            "  ['same_pos', {same_pos}, true],\n",
            "  ['same_neg', {same_neg}, true],\n",
            "  ['abs_only', {abs_only}, true],\n",
            "];\n",
            "for (const [name, c, want] of cases) {{\n",
            "  const got = ctx.excludesZero(c);\n",
            "  if (got !== want) throw new Error(name + ': expected ' + want + ', got ' + got);\n",
            "}}\n",
        ),
        ports = ports_json,
        bimodal = contrast_json,
        same_pos = same_pos_json,
        same_neg = same_neg_json,
        abs_only = abs_only_json,
    );
    match std::process::Command::new("node")
        .arg("-e")
        .arg(&script)
        .output()
    {
        Ok(out) => assert!(
            out.status.success(),
            "JS excludesZero parity check failed:\n{}",
            String::from_utf8_lossy(&out.stderr)
        ),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound && skip_allowed => {
            use std::io::Write as _;
            let _ = writeln!(
                std::io::stderr(),
                "skipped report::comparison::tests::excludes_zero_requires_same_sign_agreement_between_arithmetic_and_log_ratio_intervals_in_rust_and_js: \
                 Node.js (`node`) is not installed and HPC_COMPOSE_SKIP_NODE_TESTS=1 is set"
            );
        }
        Err(err) => panic!("failed to run node for excludesZero parity check: {err}"),
    }
}

#[test]
fn cpu_only_short_runs_three_level_partial_undersampling_and_mixed_interval_precedence() {
    let rows_2 = [matrix_row(
        "config",
        "services.app.environment.TP",
        &[Some("1"), Some("2")],
    )];

    // 1. Short CPU-only / GPU-less runs (4 samples, 5s, 15s wall, NO GPU metrics):
    //    must NOT emit sampling_interval_warning or withheld verdict detail.
    let mut cpu_runs = vec![
        level_run("901", "1", 15.0, true),
        level_run("902", "2", 12.0, true),
    ];
    for r in &mut cpu_runs {
        r.evidence.sampler_interval_seconds = Some(5);
        r.evidence.wall_seconds = Some(15);
        r.evidence.sample_count = Some(4);
        r.gpu_energy_wh = None;
        r.gpu_util_mean_pct = None;
        r.idle_gpu_seconds = None;
    }
    let cpu_analysis = analyze(Some("services.app.environment.TP"), &cpu_runs, &rows_2);
    assert_eq!(cpu_analysis.sampling_interval_warning, None);
    assert!(
        !cpu_analysis.verdict.detail.contains("withheld")
            && !cpu_analysis
                .verdict
                .detail
                .contains("too few telemetry samples"),
        "CPU-only verdict must not claim GPU contrasts were withheld: {}",
        cpu_analysis.verdict.detail
    );
    for metric in ["gpu_energy_wh", "gpu_util_mean_pct", "idle_gpu_seconds"] {
        let agg = cpu_analysis
            .aggregates
            .iter()
            .find(|a| a.metric == metric && a.group_label == "all included runs")
            .expect("gpu aggregate");
        assert!(
            agg.comparable,
            "CPU-only {metric} aggregate must not be marked not_comparable: {agg:?}"
        );
        assert_eq!(agg.included_count, 0);
    }

    // 2. 3-level partial undersampling: TP=1 (31 samples), TP=2 (25 samples),
    //    TP=4 (7 samples). Global warning fires for the header pill, but the
    //    TP=2 vs TP=1 verdict and GPU contrasts are NOT contradicted by TP=4.
    let mk_gpu_run = |id: &str, tp: &str, wall: f64, samples: usize, wh: f64, util: f64| {
        let mut r = level_run(id, tp, wall, true);
        r.evidence.sampler_interval_seconds = Some(5);
        r.evidence.wall_seconds = Some(wall as u64);
        r.evidence.sample_count = Some(samples);
        r.gpu_energy_wh = Some(wh);
        r.gpu_util_mean_pct = Some(util);
        r.idle_gpu_seconds = Some(10.0);
        r
    };
    let partial_runs = vec![
        mk_gpu_run("911", "1", 150.0, 31, 45.0, 60.0),
        mk_gpu_run("912", "1", 152.0, 31, 46.0, 61.0),
        mk_gpu_run("913", "1", 148.0, 31, 44.0, 59.0),
        mk_gpu_run("914", "2", 120.0, 25, 32.0, 82.0),
        mk_gpu_run("915", "2", 121.0, 25, 33.0, 83.0),
        mk_gpu_run("916", "2", 119.0, 25, 31.0, 81.0),
        mk_gpu_run("917", "4", 30.0, 7, 9.0, 90.0),
    ];
    let rows_3 = [matrix_row(
        "config",
        "services.app.environment.TP",
        &[
            Some("1"),
            Some("1"),
            Some("1"),
            Some("2"),
            Some("2"),
            Some("2"),
            Some("4"),
        ],
    )];
    let partial = analyze(Some("services.app.environment.TP"), &partial_runs, &rows_3);
    assert_eq!(
        partial.sampling_interval_warning.as_deref(),
        Some(
            "too few telemetry samples (7 samples, every 5s): energy and idle time are not comparable"
        )
    );
    assert!(
        partial
            .contrasts
            .iter()
            .any(|c| c.metric == "gpu_energy_wh" && c.treatment_level == "2"),
        "TP=2 vs TP=1 GPU energy contrast must be kept"
    );
    assert!(
        !partial
            .contrasts
            .iter()
            .any(|c| c.metric == "gpu_energy_wh" && c.treatment_level == "4"),
        "TP=4 vs TP=1 GPU energy contrast must be withheld"
    );
    assert_eq!(partial.verdict.id, VerdictId::Significant);
    assert!(
        !partial.verdict.detail.contains("were withheld")
            && !partial.verdict.detail.contains("7 samples"),
        "TP=2 vs TP=1 verdict must not be contradicted by TP=4: {}",
        partial.verdict.detail
    );

    // 3. Mixed-interval precedence (5s/27 vs 30s/6) & 1 adequate vs 1 undersampled at same interval.
    let mut mixed_runs = vec![
        mk_gpu_run("921", "1", 135.0, 27, 40.0, 65.0),
        mk_gpu_run("922", "2", 150.0, 6, 30.0, 50.0),
    ];
    mixed_runs[1].evidence.sampler_interval_seconds = Some(30);
    let mixed = analyze(Some("services.app.environment.TP"), &mixed_runs, &rows_2);
    assert_eq!(
        mixed.sampling_interval_warning.as_deref(),
        Some(
            "measured with different sampling (5s vs 30s): energy and idle time are not comparable"
        )
    );
    assert!(
        mixed.verdict.detail.contains("5s vs 30s"),
        "{}",
        mixed.verdict.detail
    );

    let one_short_runs = vec![
        mk_gpu_run("923", "1", 135.0, 27, 40.0, 65.0),
        mk_gpu_run("924", "2", 25.0, 6, 8.0, 50.0),
    ];
    let one_short = analyze(
        Some("services.app.environment.TP"),
        &one_short_runs,
        &rows_2,
    );
    assert_eq!(
        one_short.sampling_interval_warning.as_deref(),
        Some(
            "too few telemetry samples (6 samples, every 5s): energy and idle time are not comparable"
        )
    );
    assert!(
        !one_short
            .contrasts
            .iter()
            .any(|c| c.metric == "gpu_energy_wh")
    );
}

#[test]
fn verdict_and_no_factor_verdict_cover_singular_plural_underpowered_confounded_and_sampling() {
    // 1. no_factor_verdict variants.
    let v_redacted_script = no_factor_verdict(FactorHint {
        candidates: &[],
        rejected: None,
        has_redacted_snapshots: true,
        script_sha256_differs: true,
    });
    assert!(v_redacted_script.detail.contains("redacted export fields"));
    assert!(v_redacted_script.detail.contains("--factor script_sha256"));

    let v_redacted_only = no_factor_verdict(FactorHint {
        candidates: &[],
        rejected: None,
        has_redacted_snapshots: true,
        script_sha256_differs: false,
    });
    assert!(v_redacted_only.detail.contains("omitted during export"));

    let v_script_only = no_factor_verdict(FactorHint {
        candidates: &[],
        rejected: None,
        has_redacted_snapshots: false,
        script_sha256_differs: true,
    });
    assert!(
        v_script_only
            .detail
            .contains("rendered script SHA-256 differs")
    );

    let v_identical = no_factor_verdict(FactorHint {
        candidates: &[],
        rejected: None,
        has_redacted_snapshots: false,
        script_sha256_differs: false,
    });
    assert!(
        v_identical
            .detail
            .contains("No config or resource setting differs")
    );

    let rejected = RejectedFactor {
        path: "slurm.foo".to_string(),
        reason: "is not set in any of the runs".to_string(),
    };
    let two = ["a".to_string(), "b".to_string()];
    let v_n_rejected = no_factor_verdict(FactorHint {
        candidates: &two,
        rejected: Some(&rejected),
        has_redacted_snapshots: false,
        script_sha256_differs: false,
    });
    assert!(v_n_rejected.detail.contains("The 2 settings that differ"));
    let v_n_unrejected = no_factor_verdict(FactorHint {
        candidates: &two,
        rejected: None,
        has_redacted_snapshots: false,
        script_sha256_differs: false,
    });
    assert!(
        v_n_unrejected
            .detail
            .contains("2 config/resource settings differ")
    );

    // 2. build_verdict: singular & plural underpowered + confounded_others (both significant and no_difference).
    let mk_contrast =
        |metric: &str, prose: &str, kind: IntervalKind, sig: bool, conf: bool| MetricContrast {
            metric: metric.to_string(),
            label: prose.to_string(),
            prose_label: prose.to_string(),
            unit: "s".to_string(),
            baseline_level: "1".to_string(),
            treatment_level: "2".to_string(),
            n_base: if kind == IntervalKind::WelchCi95 {
                3
            } else {
                2
            },
            n_treat: if kind == IntervalKind::WelchCi95 {
                3
            } else {
                2
            },
            mean_base: 100.0,
            mean_treat: if sig { 50.0 } else { 99.0 },
            delta_pct: Some(if sig { -50.0 } else { -1.0 }),
            speedup_x: Some(if sig { 2.0 } else { 1.01 }),
            interval_kind: kind,
            interval_low: Some(if sig { -60.0 } else { -10.0 }),
            interval_high: Some(if sig { -40.0 } else { 8.0 }),
            interval_low_pct: Some(if sig { -60.0 } else { -10.0 }),
            interval_high_pct: Some(if sig { -40.0 } else { 8.0 }),
            pct_interval_method: None,
            runs_to_add_base: if kind == IntervalKind::WelchCi95 {
                0
            } else {
                1
            },
            runs_to_add_treat: if kind == IntervalKind::WelchCi95 {
                0
            } else {
                1
            },
            hedges_g: None,
            lower_bound: false,
            base_lower_bound: false,
            treat_lower_bound: false,
            confounded: conf,
        };
    let runs = separated();
    let sel = vec![true; runs.len()];
    let groups = FactorGroups::new(&runs, &sel);

    let sig_singular = build_verdict(&VerdictInputs {
        selected_factor: TP,
        factor_hint: two_candidates(),
        inclusions: &runs,
        selection: &sel,
        groups: &groups,
        contrasts: &[
            mk_contrast(
                "wall_seconds",
                "wall time",
                IntervalKind::WelchCi95,
                true,
                false,
            ),
            mk_contrast(
                "gpu_energy_wh",
                "GPU energy",
                IntervalKind::PairwiseRange,
                false,
                false,
            ),
            mk_contrast(
                "gpu_util_mean_pct",
                "GPU utilization",
                IntervalKind::WelchCi95,
                false,
                true,
            ),
        ],
        confounders: &[],
        confounder_rows: &[],
        factor_consequence_labels: &[],
    });
    assert_eq!(sig_singular.id, VerdictId::Significant);
    assert!(sig_singular.detail.contains("has too few runs"));
    assert!(sig_singular.detail.contains("is confounded"));

    let sig_plural = build_verdict(&VerdictInputs {
        selected_factor: TP,
        factor_hint: two_candidates(),
        inclusions: &runs,
        selection: &sel,
        groups: &groups,
        contrasts: &[
            mk_contrast(
                "wall_seconds",
                "wall time",
                IntervalKind::WelchCi95,
                true,
                false,
            ),
            mk_contrast(
                "gpu_energy_wh",
                "GPU energy",
                IntervalKind::PairwiseRange,
                false,
                false,
            ),
            mk_contrast(
                "gpu_util_mean_pct",
                "GPU utilization",
                IntervalKind::PairwiseRange,
                false,
                false,
            ),
        ],
        confounders: &[],
        confounder_rows: &[],
        factor_consequence_labels: &[],
    });
    assert!(sig_plural.detail.contains("have too few runs"));

    let sig_plural_conf = build_verdict(&VerdictInputs {
        selected_factor: TP,
        factor_hint: two_candidates(),
        inclusions: &runs,
        selection: &sel,
        groups: &groups,
        contrasts: &[
            mk_contrast(
                "wall_seconds",
                "wall time",
                IntervalKind::WelchCi95,
                true,
                false,
            ),
            mk_contrast(
                "gpu_energy_wh",
                "GPU energy",
                IntervalKind::WelchCi95,
                false,
                true,
            ),
            mk_contrast(
                "gpu_util_mean_pct",
                "GPU utilization",
                IntervalKind::WelchCi95,
                false,
                true,
            ),
        ],
        confounders: &[],
        confounder_rows: &[],
        factor_consequence_labels: &[],
    });
    assert!(sig_plural_conf.detail.contains("are confounded"));

    let nodiff_singular = build_verdict(&VerdictInputs {
        selected_factor: TP,
        factor_hint: two_candidates(),
        inclusions: &runs,
        selection: &sel,
        groups: &groups,
        contrasts: &[
            mk_contrast(
                "wall_seconds",
                "wall time",
                IntervalKind::WelchCi95,
                false,
                false,
            ),
            mk_contrast(
                "gpu_energy_wh",
                "GPU energy",
                IntervalKind::PairwiseRange,
                false,
                false,
            ),
            mk_contrast(
                "gpu_util_mean_pct",
                "GPU utilization",
                IntervalKind::WelchCi95,
                false,
                true,
            ),
        ],
        confounders: &[],
        confounder_rows: &[],
        factor_consequence_labels: &[],
    });
    assert_eq!(nodiff_singular.id, VerdictId::NoDifference);
    assert!(nodiff_singular.detail.contains("has too few runs"));
    assert!(nodiff_singular.detail.contains("is confounded"));

    let nodiff_plural = build_verdict(&VerdictInputs {
        selected_factor: TP,
        factor_hint: two_candidates(),
        inclusions: &runs,
        selection: &sel,
        groups: &groups,
        contrasts: &[
            mk_contrast(
                "wall_seconds",
                "wall time",
                IntervalKind::WelchCi95,
                false,
                false,
            ),
            mk_contrast(
                "gpu_energy_wh",
                "GPU energy",
                IntervalKind::WelchCi95,
                false,
                true,
            ),
            mk_contrast(
                "gpu_util_mean_pct",
                "GPU utilization",
                IntervalKind::WelchCi95,
                false,
                true,
            ),
        ],
        confounders: &[],
        confounder_rows: &[],
        factor_consequence_labels: &[],
    });
    assert_eq!(nodiff_plural.id, VerdictId::NoDifference);
    assert!(nodiff_plural.detail.contains("are confounded"));

    // 3. analyze_selection & pair_sampling_warning when selected_factor is a sampling interval
    //    and >= 2 GPU levels are active (intervals omitted from evidence so fallback branch runs).
    let mut s_runs = vec![
        level_run("s1", "5", 100.0, true),
        level_run("s2", "30", 100.0, true),
    ];
    for r in &mut s_runs {
        r.evidence.sampler_interval_seconds = None;
        r.evidence.sample_count = None;
    }
    let s_rows = [matrix_row(
        "config",
        "slurm.metrics.interval",
        &[Some("5"), Some("30")],
    )];
    let s_analysis = analyze(Some("slurm.metrics.interval"), &s_runs, &s_rows);
    assert_eq!(
        s_analysis.sampling_interval_warning.as_deref(),
        Some("measured with different sampling (5 vs 30): energy and idle time are not comparable")
    );
    let pair_warn = pair_sampling_warning(
        &[&s_runs[0]],
        &[&s_runs[1]],
        "5",
        "30",
        Some("slurm.metrics.interval"),
    );
    assert_eq!(
        pair_warn.as_deref(),
        Some("measured with different sampling (5 vs 30): energy and idle time are not comparable")
    );
}
