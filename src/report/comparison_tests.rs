use super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::*;

/// Measurement evidence of a cleanly observed single-node run: 1000 s of
/// wall time sampled every 5 s.
fn clean_evidence() -> RunMeasurementEvidence {
    RunMeasurementEvidence {
        telemetry_uptime_ratio: Some(1.0),
        wall_seconds: Some(1000),
        sampler_interval_seconds: Some(5),
        sample_count: Some(200),
        unobserved_tail_seconds: Some(0),
        parsed_jsonl_lines: Some(2000),
        skipped_jsonl_lines: Some(0),
        collectors: vec![collector("gpu", 1, 1, false, Some(0))],
    }
}

fn collector(
    name: &str,
    expected: u32,
    observed: u32,
    degraded: bool,
    ticks: Option<u64>,
) -> CollectorMeasurementEvidence {
    CollectorMeasurementEvidence {
        collector: name.to_string(),
        scope: "allocation".to_string(),
        expected_nodes: expected,
        observed_nodes: observed,
        degraded,
        degraded_ticks: ticks,
    }
}

fn mk_inc(job_id: &str, cov: f64, wh: f64, included: bool) -> RunInclusionStatus {
    RunInclusionStatus {
        job_id: job_id.to_string(),
        factor_value: Some("tp2".to_string()),
        included_by_default: included,
        exclusion_reasons: Vec::new(),
        coverage_ratio: Some(cov),
        supports_allocation_conclusions: true,
        expected_nodes: 1,
        observed_nodes: 1,
        scheduler_state: Some("COMPLETED".to_string()),
        gpu_energy_evidence: AllocationEvidence::Complete,
        idle_gpu_evidence: AllocationEvidence::Complete,
        gpu_energy_wh: Some(wh),
        gpu_util_mean_pct: Some(80.0),
        idle_gpu_seconds: Some(5.0),
        wall_seconds: Some(100.0),
        time_to_ready_s: Some(10.0),
        peak_vram_gib: Some(4.0),
        evidence: RunMeasurementEvidence {
            telemetry_uptime_ratio: Some(cov),
            ..clean_evidence()
        },
    }
}

/// Included (or excluded) run at `level` with the given wall time.
fn level_run(job_id: &str, level: &str, wall: f64, included: bool) -> RunInclusionStatus {
    RunInclusionStatus {
        factor_value: Some(level.to_string()),
        wall_seconds: Some(wall),
        gpu_energy_wh: Some(wall / 10.0),
        gpu_util_mean_pct: Some(80.0),
        ..mk_inc(job_id, 1.0, 0.0, included)
    }
}

fn matrix_row(section: &str, path: &str, values: &[Option<&str>]) -> JobMatrixRow {
    JobMatrixRow {
        section: section.to_string(),
        path: path.to_string(),
        values: values.iter().map(|v| v.map(str::to_string)).collect(),
    }
}

/// Two config settings that differ, as `--factor` hints.
fn two_candidates() -> FactorHint<'static> {
    static PATHS: std::sync::LazyLock<[String; 2]> = std::sync::LazyLock::new(|| {
        [
            "services.app.environment.TP".to_string(),
            "services.app.image".to_string(),
        ]
    });
    FactorHint {
        candidates: PATHS.as_slice(),
        rejected: None,
        has_redacted_snapshots: false,
        script_sha256_differs: false,
    }
}

/// Analysis of the runs counted by default.
fn analyze(
    factor: Option<&str>,
    inclusions: &[RunInclusionStatus],
    rows: &[JobMatrixRow],
) -> SelectionAnalysis {
    let selection: Vec<bool> = inclusions.iter().map(|r| r.included_by_default).collect();
    analyze_selection(rows, factor, two_candidates(), inclusions, &selection)
}

const TP: Option<&str> = Some("services.app.environment.TP");

/// Three runs per level whose wall times are clearly apart.
fn separated() -> Vec<RunInclusionStatus> {
    vec![
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 102.0, true),
        level_run("3", "1", 98.0, true),
        level_run("4", "2", 50.0, true),
        level_run("5", "2", 52.0, true),
        level_run("6", "2", 48.0, true),
    ]
}

/// Two runs of level 1 and one of level 2.
fn few() -> Vec<RunInclusionStatus> {
    vec![
        level_run("1", "1", 100.0, true),
        level_run("2", "1", 104.0, true),
        level_run("3", "2", 50.0, true),
    ]
}

#[test]
fn four_run_archive_isolates_gpu_model_confounder_and_aligns_on_longest_phase() {
    let tmp = tempfile::tempdir().unwrap();
    let runs = [
        ("88001", "NVIDIA A100-80GB", "1", false, 200.0),
        ("88002", "NVIDIA A100-80GB", "2", false, 240.0),
        ("88003", "NVIDIA H100-80GB", "2", false, 280.0),
        ("88004", "NVIDIA A100-80GB", "2", true, 210.0),
    ];
    for (job_id, gpu_model, tp_size, failed, power_w) in runs {
        let mut run = FixtureRun::new(job_id);
        run.gpu_model = gpu_model.to_string();
        run.tp_size = tp_size.to_string();
        run.failed = failed;
        run.with_outage = failed;
        run.power_w = power_w;
        write_tracked_job(tmp.path(), &run);
    }
    let job_ids: Vec<String> = runs.iter().map(|r| r.0.to_string()).collect();
    let factor = "services.app.environment.TP_SIZE";
    let model = load_comparison_model_from_archive(
        tmp.path(),
        &job_ids,
        Some(factor),
        ReportSource::Archive("bundle"),
    )
    .unwrap();

    assert_eq!(model.workload_name, "fixture-bench");
    assert_eq!(model.run_date_range, "2025-12-07 UTC");
    assert_eq!(model.factor_name.as_deref(), Some("TP_SIZE"));
    assert!(!model.live);
    assert_eq!(model.archive_label, "bundle");

    let included: Vec<bool> = model
        .run_inclusions
        .iter()
        .map(|r| r.included_by_default)
        .collect();
    assert_eq!(included, [true, true, true, false]);
    assert_eq!(model.run_inclusions[0].peak_vram_gib, Some(4.0));
    assert_eq!(model.run_inclusions[0].time_to_ready_s, Some(10.0));
    let left_out = &model.run_inclusions[3];
    assert!(
        left_out
            .exclusion_reasons
            .contains(&"job did not complete (FAILED)".to_string()),
        "{:?}",
        left_out.exclusion_reasons
    );
    assert!(
        left_out
            .exclusion_reasons
            .iter()
            .any(|reason| reason.starts_with("telemetry uptime ")
                && reason.ends_with(" % is below the 95 % needed")),
        "{:?}",
        left_out.exclusion_reasons
    );
    // The numbers behind the evidence rows travel with every run.
    let evidence = &model.run_inclusions[0].evidence;
    assert_eq!(evidence.sampler_interval_seconds, Some(5));
    assert_eq!(evidence.wall_seconds, Some(60));
    assert!(evidence.collectors.iter().any(|c| c.collector == "gpu"));

    assert_eq!(model.confounder_count, 1, "{:?}", model.confounders);
    let confounder = &model.confounders[0];
    assert_eq!(confounder.path, "host.gpu_model");
    assert_eq!(confounder.plain_label, "GPU model");
    assert!(
        confounder.values_summary.starts_with("88003 = "),
        "{}",
        confounder.values_summary
    );
    assert!(confounder.values_summary.contains(" · others = "));
    assert!(confounder.differs_between_groups);
    assert!(model.excluded_only_field_count >= 1);
    assert!(model.identical_field_count >= 1);
    let primary = model.factor_rows.iter().find(|r| r.path == factor).unwrap();
    assert_eq!(primary.role, FactorRole::PrimaryFactor);
    assert_eq!(primary.label, "TP_SIZE");
    assert!(primary.differs_among_included);
    // The outage of the run left out shows in rows that differ only
    // through it; among the counted runs they are measurement quality.
    let uptime = model
        .factor_rows
        .iter()
        .find(|r| r.section == "evidence" && r.path == "coverage_ratio")
        .unwrap();
    assert_eq!(uptime.label, "telemetry uptime");
    assert_eq!(uptime.role, FactorRole::MeasurementQuality);
    assert!(uptime.differs_only_via_excluded);

    let wall = model
        .contrasts
        .iter()
        .find(|c| c.metric == "wall_seconds")
        .unwrap();
    // The lowest level is the reference, although TP_SIZE=2 has more runs.
    assert_eq!(
        (wall.baseline_level.as_str(), wall.treatment_level.as_str()),
        ("1", "2")
    );
    assert_eq!((wall.n_base, wall.n_treat), (1, 2));
    assert_eq!((wall.runs_to_add_base, wall.runs_to_add_treat), (2, 1));
    assert_eq!(wall.interval_kind, IntervalKind::PairwiseRange);
    assert!(wall.confounded);
    assert_eq!(model.contrasts.len(), 6);

    assert_eq!(model.verdict.id, VerdictId::Confounded);
    assert_eq!(model.verdict.status, VerdictStatus::Confounded);
    assert!(
        model.verdict.headline.starts_with("Wall time is ")
            && model
                .verdict
                .headline
                .contains(", but the GPU model also differs between the two groups, so the ")
            && model
                .verdict
                .headline
                .ends_with(" cannot be attributed to TP_SIZE alone."),
        "{}",
        model.verdict.headline
    );
    assert_eq!(model.verdict.reasons.len(), 1);
    assert!(model.verdict.reasons[0].starts_with("GPU model: 88003 = "));

    let overlay = &model.overlay;
    assert_eq!(overlay.anchor_label, "phase:eval");
    assert_eq!(
        overlay.available_anchors,
        [
            "job_start",
            "all_services_ready",
            "phase:model_load",
            "phase:eval"
        ]
    );
    assert_eq!(overlay.factor_levels, ["1", "2"]);
    assert_eq!(overlay.group_means.len(), 2);
    let tp2 = &overlay.group_means[1];
    assert_eq!((tp2.factor_level.as_str(), tp2.series_index), ("2", 1));
    assert_eq!(tp2.gpu_power_w[0], Some(260.0), "mean of 240 W and 280 W");
    assert_eq!(overlay.runs[0].vram_used_gib[0], Some(4.0));
    assert!(
        overlay.overlap_notes.iter().any(|n| n.text
            == "Runs 88001, 88002, and 88003 have identical GPU % traces; their lines overlap."),
        "{:?}",
        overlay.overlap_notes
    );
    assert!(
        !overlay
            .overlap_notes
            .iter()
            .any(|n| n.metric == OverlayMetricKind::GpuPowerW)
    );

    // Aggregates keep their contract.
    let energy = model
        .aggregates
        .iter()
        .find(|a| a.metric == "gpu_energy_wh" && a.group_label == "all included runs")
        .unwrap();
    assert_eq!((energy.included_count, energy.total_count), (3, 4));
    assert_eq!(energy.summary_kind, AggregateSummaryKind::Ci95);
    assert!(!energy.lower_bound);
    let per_level: Vec<&str> = model
        .aggregates
        .iter()
        .filter(|a| a.metric == "wall_seconds")
        .map(|a| a.group_label.as_str())
        .collect();
    assert_eq!(per_level, ["all included runs", "factor=1", "factor=2"]);

    // The matrix names no path of the rendering machine.
    let root = tmp.path().to_string_lossy().to_string();
    let payload = serde_json::to_string(&model).unwrap();
    assert!(!payload.contains(&root), "the archive path leaked");
    assert_eq!(
        model.diff_matrix_output.inner.runs[0].compose_file,
        Path::new("<archive-root>/compose.yaml")
    );
}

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
    // Hedges' g is hidden below 3 runs per group (ANA-13 / ANA-30).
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
fn reference_level_is_the_lowest_counted_level_whatever_the_job_order_or_run_counts() {
    let sorted = |levels: &[&str]| {
        let mut levels: Vec<String> = levels.iter().map(|l| l.to_string()).collect();
        sort_factor_levels(&mut levels);
        levels
    };
    assert_eq!(sorted(&["8", "1", "10", "2"]), ["1", "2", "8", "10"]);
    assert_eq!(sorted(&["b", "a", "10"]), ["10", "a", "b"]);
    assert_eq!(
        sorted(&["2.", "0.5", "-1", ".5"]),
        ["-1", ".5", "0.5", "2."]
    );
    assert_eq!(sorted(&["1e3", "2"]), ["1e3", "2"], "not plain: by text");

    // TP=2 comes first in the job list and has more runs; TP=1 is still
    // the reference.
    let runs = [
        level_run("1", "2", 50.0, true),
        level_run("2", "2", 52.0, true),
        level_run("3", "2", 51.0, true),
        level_run("4", "1", 100.0, true),
        level_run("5", "1", 104.0, true),
    ];
    let pair = |selection: &[bool]| {
        analyze_selection(&[], TP, two_candidates(), &runs, selection)
            .contrasts
            .first()
            .map(|c| (c.baseline_level.clone(), c.treatment_level.clone()))
    };
    let one_vs_two = Some(("1".to_string(), "2".to_string()));
    assert_eq!(pair(&[true; 5]), one_vs_two);
    // Leaving runs out of either level keeps the reference.
    assert_eq!(pair(&[true, true, true, true, false]), one_vs_two);
    assert_eq!(pair(&[false, false, true, true, true]), one_vs_two);
    // Without a counted TP=1 run nothing is compared.
    assert_eq!(pair(&[true, true, true, false, false]), None);
}

#[test]
fn a_requested_factor_that_cannot_split_the_runs_is_named_with_the_reason() {
    let tmp = tempfile::tempdir().unwrap();
    for (id, tp) in [("94001", "1"), ("94002", "1"), ("94003", "2")] {
        let mut run = FixtureRun::new(id);
        run.tp_size = tp.to_string();
        write_tracked_job(tmp.path(), &run);
    }
    let records = |ids: &[&str]| {
        let ids: Vec<String> = ids.iter().map(|id| id.to_string()).collect();
        load_submission_records_from_archive_root(tmp.path(), &ids).unwrap()
    };
    let model = |records: &[SubmissionRecord], factor: &str| {
        comparison_from_records(
            tmp.path(),
            records,
            Some(factor),
            ReportSource::Archive("bundle"),
        )
        .unwrap()
    };
    const TP_SIZE: &str = "services.app.environment.TP_SIZE";

    // The second run sets no environment at all: only the group differs.
    let mut unset = records(&["94001", "94002"]);
    let config = unset[1].config_snapshot_yaml.take().unwrap();
    unset[1].config_snapshot_yaml =
        Some(config.replace("    environment:\n      TP_SIZE: \"1\"\n", ""));
    let m = model(&unset, TP_SIZE);
    assert_eq!(m.selected_factor, None);
    assert_eq!(m.candidate_factors, ["services.app.environment"]);
    let rejected = m.rejected_factor.as_ref().unwrap();
    assert_eq!(rejected.path, TP_SIZE);
    assert_eq!(
        rejected.reason,
        "is not set in job 94002 and has one value in the other runs"
    );
    assert_eq!(m.verdict.id, VerdictId::NoFactor);
    assert_eq!(
        m.verdict.headline,
        "The runs are described but not compared: --factor services.app.environment.TP_SIZE \
         is not set in job 94002 and has one value in the other runs."
    );
    assert_eq!(
        m.verdict.detail,
        "The one setting that differs is services.app.environment."
    );
    assert!(!m.verdict.detail.contains("--factor"));

    // The same value everywhere, and a path no run sets.
    let same = records(&["94001", "94002"]);
    let m = model(&same, TP_SIZE);
    assert_eq!(
        m.rejected_factor.as_ref().unwrap().reason,
        "has the same value in every run"
    );
    assert_eq!(
        m.verdict.detail,
        "No config or resource setting differs across the runs."
    );
    let m = model(&same, "services.app.environment.TP_SIZ");
    assert_eq!(
        m.rejected_factor.as_ref().unwrap().reason,
        "is not set in any of the runs"
    );

    // A group of settings points at its differing field; a valid
    // factor is not rejected.
    let split = records(&["94001", "94003"]);
    let m = model(&split, "services.app.environment");
    assert_eq!(
        m.rejected_factor.as_ref().unwrap().reason,
        "is a group of settings; compare by one of its fields, such as \
         services.app.environment.TP_SIZE"
    );
    let m = model(&split, TP_SIZE);
    assert_eq!(m.selected_factor.as_deref(), Some(TP_SIZE));
    assert!(m.rejected_factor.is_none());
    let json = serde_json::to_value(&m).unwrap();
    assert!(json.get("rejected_factor").is_none());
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
fn unobserved_tail_tolerance_is_two_intervals_or_one_percent_of_wall_time() {
    let run =
        |tail: Option<u64>, interval: Option<u64>, wall: Option<u64>| RunMeasurementEvidence {
            unobserved_tail_seconds: tail,
            sampler_interval_seconds: interval,
            wall_seconds: wall,
            ..clean_evidence()
        };
    let within = |evidence: &RunMeasurementEvidence| {
        measurement_within_tolerance("unobserved_tail_s", &[evidence])
    };
    // Two sampling intervals of 30 s outweigh 1 % of 1000 s.
    assert!(within(&run(Some(60), Some(30), Some(1000))), "on the limit");
    assert!(!within(&run(Some(61), Some(30), Some(1000))), "just beyond");
    // 1 % of 2000 s outweighs two intervals of 5 s.
    assert!(within(&run(Some(20), Some(5), Some(2000))), "on the limit");
    assert!(!within(&run(Some(21), Some(5), Some(2000))), "just beyond");
    // No tail needs no further facts; a tail does, and an unknown tail
    // is never within tolerance.
    assert!(within(&run(Some(0), None, None)));
    assert!(!within(&run(Some(3), None, None)));
    assert!(within(&run(Some(3), Some(5), None)));
    assert!(!within(&run(None, Some(5), Some(1000))));
    // One run beyond the limit decides for the set.
    assert!(!measurement_within_tolerance(
        "unobserved_tail_s",
        &[
            &run(Some(2), Some(5), Some(1000)),
            &run(Some(40), Some(5), Some(1000))
        ]
    ));
}

#[test]
fn telemetry_uptime_tolerance_is_a_spread_of_five_percentage_points() {
    let run = |ratio: Option<f64>| RunMeasurementEvidence {
        telemetry_uptime_ratio: ratio,
        ..clean_evidence()
    };
    let within = |a: Option<f64>, b: Option<f64>| {
        measurement_within_tolerance("coverage_ratio", &[&run(a), &run(b)])
    };
    assert!(within(Some(1.0), Some(0.95)), "exactly on the limit");
    assert!(
        !within(Some(1.0), Some(0.94999)),
        "do not round across the limit"
    );
    assert!(!within(Some(1.0), Some(0.9499)), "just beyond");
    assert!(within(Some(0.97), Some(0.99)));
    assert!(!within(Some(1.0), None), "unknown uptime");
    assert!(uptime_spread_within_tolerance(0.95, 1.0));
    assert!(!uptime_spread_within_tolerance(0.9499, 1.0));
}

#[test]
fn skipped_line_tolerance_is_one_per_thousand_parsed_lines() {
    let run = |skipped: Option<u64>, parsed: Option<u64>| RunMeasurementEvidence {
        skipped_jsonl_lines: skipped,
        parsed_jsonl_lines: parsed,
        ..clean_evidence()
    };
    let within = |evidence: &RunMeasurementEvidence| {
        measurement_within_tolerance("skipped_jsonl_lines", &[evidence])
    };
    assert!(within(&run(Some(2), Some(2000))), "exactly 0.1 %");
    assert!(!within(&run(Some(3), Some(2000))), "just beyond");
    assert!(within(&run(Some(0), Some(0))));
    assert!(!within(&run(Some(1), Some(0))));
    assert!(!within(&run(None, Some(2000))), "unknown count");
    assert!(!within(&run(Some(1), None)), "unknown total");
}

#[test]
fn degraded_time_tolerance_is_five_percent_of_wall_time() {
    // 1000 s of wall time sampled every 5 s: 10 degraded ticks are 50 s.
    let run = |degraded: bool, ticks: Option<u64>| RunMeasurementEvidence {
        collectors: vec![collector("gpu", 1, 1, degraded, ticks)],
        ..clean_evidence()
    };
    for path in [
        "gpu.degraded",
        "gpu.degraded_ticks",
        "gpu.supports_allocation_conclusions",
    ] {
        let within =
            |evidence: &RunMeasurementEvidence| measurement_within_tolerance(path, &[evidence]);
        assert!(within(&run(true, Some(10))), "{path}: exactly 5 %");
        assert!(!within(&run(true, Some(11))), "{path}: just beyond");
        assert!(within(&run(false, Some(0))), "{path}");
        assert!(within(&run(false, None)), "{path}");
        assert!(
            !within(&run(true, None)),
            "{path}: degraded for an unknown time"
        );
        assert!(
            !within(&run(true, Some(0))),
            "{path}: degraded for an unknown time"
        );
        // The run has no such collector: unknown.
        assert!(
            !measurement_within_tolerance(
                path.replace("gpu", "cpu").as_str(),
                &[&run(false, Some(0))]
            ),
            "{path}"
        );
        // Without the interval or the wall time the degraded time is unknown.
        let no_interval = RunMeasurementEvidence {
            sampler_interval_seconds: None,
            ..run(true, Some(1))
        };
        assert!(!within(&no_interval), "{path}");
    }

    // The fixture outage the brief names: 36 ticks of 5 s in 1046 s.
    let outage = RunMeasurementEvidence {
        wall_seconds: Some(1046),
        collectors: vec![collector("gpu", 1, 1, true, Some(36))],
        ..clean_evidence()
    };
    assert!(!measurement_within_tolerance("gpu.degraded", &[&outage]));
}

#[test]
fn node_scope_rows_are_tolerated_only_when_every_node_was_observed() {
    let run = |expected: u32, observed: u32, scope: &str| RunMeasurementEvidence {
        collectors: vec![CollectorMeasurementEvidence {
            scope: scope.to_string(),
            ..collector("gpu", expected, observed, false, Some(0))
        }],
        ..clean_evidence()
    };
    let within = |path: &str, evidence: &RunMeasurementEvidence| {
        measurement_within_tolerance(path, &[evidence])
    };
    assert!(within("gpu.nodes", &run(2, 2, "allocation")));
    assert!(!within("gpu.nodes", &run(2, 1, "allocation")));
    assert!(within(
        "gpu.supports_allocation_conclusions",
        &run(2, 2, "allocation")
    ));
    assert!(!within(
        "gpu.supports_allocation_conclusions",
        &run(2, 1, "allocation")
    ));
    assert!(!within(
        "gpu.supports_allocation_conclusions",
        &run(2, 2, "batch_node")
    ));
    assert!(!within(
        "gpu.supports_allocation_conclusions",
        &run(1, 1, "batch_node")
    ));
    assert!(within(
        "gpu.supports_allocation_conclusions",
        &run(1, 1, "unknown")
    ));
    // The scope itself, the requeue attempt and unknown fields have no
    // rule: they stay confounders.
    for path in ["gpu.scope", "attempt_scope", "gpu.something_new", "odd"] {
        assert!(!within(path, &run(1, 1, "allocation")), "{path}");
    }
}

#[test]
fn measurement_noise_is_no_confounder_and_a_difference_beyond_tolerance_is() {
    let mut runs = separated();
    // Tails of 2 s, 3 s, none and 1 s on runs sampled every 5 s.
    for (run, tail) in runs.iter_mut().zip([2, 3, 0, 1, 0, 1]) {
        run.evidence.unobserved_tail_seconds = Some(tail);
    }
    let tails = matrix_row(
        "evidence",
        "unobserved_tail_s",
        &[Some("2"), Some("3"), None, Some("1"), None, Some("1")],
    );
    let analysis = analyze(TP, &runs, std::slice::from_ref(&tails));
    assert_eq!(analysis.factor_rows[0].role, FactorRole::MeasurementQuality);
    assert_eq!(
        analysis.factor_rows[0].note.as_deref(),
        Some("within measurement tolerance")
    );
    assert!(analysis.factor_rows[0].differs_among_included);
    assert_eq!(analysis.confounder_count, 0);
    assert_eq!(analysis.measurement_tolerance_count, 1);
    assert_eq!(analysis.verdict.id, VerdictId::Significant);
    assert!(analysis.contrasts.iter().all(|c| !c.confounded));

    // A tail of 40 s on one run of level 2 is beyond max(10 s, 1 % of
    // 1000 s): the row is a confounder and blocks the verdict.
    runs[5].evidence.unobserved_tail_seconds = Some(40);
    let long_tail = matrix_row(
        "evidence",
        "unobserved_tail_s",
        &[Some("2"), Some("3"), None, Some("1"), None, Some("40")],
    );
    let analysis = analyze(TP, &runs, std::slice::from_ref(&long_tail));
    assert_eq!(
        analysis.factor_rows[0].role,
        FactorRole::UncontrolledConfounder
    );
    assert_eq!(analysis.confounders[0].plain_label, "unobserved tail");
    assert_eq!(analysis.measurement_tolerance_count, 0);
    assert_eq!(analysis.verdict.id, VerdictId::Confounded);
    assert!(
        analysis
            .verdict
            .headline
            .contains(", but the unobserved tail also differs between the two groups, "),
        "{}",
        analysis.verdict.headline
    );

    // Leaving that run out: the rest is within tolerance again, and the
    // row differs only through the run left out.
    let selection = [true, true, true, true, true, false];
    let reduced = analyze_selection(&[long_tail], TP, two_candidates(), &runs, &selection);
    assert_eq!(reduced.factor_rows[0].role, FactorRole::MeasurementQuality);
    assert_eq!(reduced.confounder_count, 0);
    assert_eq!(reduced.verdict.id, VerdictId::RangeOnly);
    assert_eq!(
        reduced.verdict.detail,
        "Too few runs for a 95 % CI: add 1 TP=2 run."
    );
    assert_eq!(
        reduced
            .aggregates
            .iter()
            .find(|a| a.metric == "wall_seconds" && a.group_label == "factor=2")
            .map(|a| (a.included_count, a.total_count, a.summary_kind)),
        Some((2, 3, AggregateSummaryKind::RangeOnly))
    );
}

#[test]
fn a_run_is_left_out_for_low_or_unknown_uptime_partial_node_scope_or_failure_only() {
    let facts = InclusionFacts {
        telemetry_uptime_ratio: Some(0.97),
        gpu_energy_evidence: AllocationEvidence::LowerBound,
        idle_gpu_evidence: AllocationEvidence::LowerBound,
        observed_nodes: 2,
        expected_nodes: 2,
        completed: true,
        scheduler_state: "COMPLETED",
    };
    // A two-node run with a past gap and 97 % uptime counts: its totals
    // are lower bounds, not a reason to leave it out.
    assert_eq!(default_exclusion_reasons(&facts), Vec::<String>::new());
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: Some(0.95),
            ..facts
        }),
        Vec::<String>::new(),
        "95 % is enough"
    );
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: Some(0.9499),
            ..facts
        }),
        ["telemetry uptime 94.9 % is below the 95 % needed"]
    );
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: Some(0.85),
            ..facts
        }),
        ["telemetry uptime 85.0 % is below the 95 % needed"]
    );
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: None,
            ..facts
        }),
        ["telemetry uptime unknown"]
    );
    // A run that saw one node of two.
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            gpu_energy_evidence: AllocationEvidence::PartialNodeScope,
            idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
            observed_nodes: 1,
            ..facts
        }),
        ["only 1 of 2 nodes was observed"]
    );
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
            observed_nodes: 2,
            expected_nodes: 4,
            ..facts
        }),
        ["only 2 of 4 nodes were observed"]
    );
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            idle_gpu_evidence: AllocationEvidence::PartialNodeScope,
            ..facts
        }),
        ["telemetry did not observe the whole allocation"]
    );
    assert_eq!(
        default_exclusion_reasons(&InclusionFacts {
            telemetry_uptime_ratio: Some(0.5),
            completed: false,
            scheduler_state: "FAILED",
            ..facts
        }),
        [
            "telemetry uptime 50.0 % is below the 95 % needed",
            "job did not complete (FAILED)"
        ]
    );
}

/// Rewrites a written fixture job as a two-node run of one GPU per node
/// sampled every 5 s for 60 s. `node_two_reports` says at which offsets
/// `node-02` reported.
fn rewrite_as_two_node_run(root: &Path, job_id: &str, node_two_reports: fn(u64) -> bool) {
    let meta = root.join(".hpc-compose");
    let record_path = meta.join("jobs").join(format!("{job_id}.json"));
    let record = fs::read_to_string(&record_path).unwrap();
    assert!(record.contains("x-slurm:\\n  complete_on"));
    fs::write(
        &record_path,
        record.replace(
            "x-slurm:\\n  complete_on",
            "x-slurm:\\n  nodes: 2\\n  complete_on",
        ),
    )
    .unwrap();
    let metrics_dir = meta.join(job_id).join("metrics");
    let iso = |offset: u64| {
        let total = 20 + offset;
        format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60)
    };
    let ever = (0..=60_u64).step_by(5).any(node_two_reports);
    let always = (0..=60_u64).step_by(5).all(node_two_reports);
    let mut gpu_lines = String::new();
    let mut coverage_lines = String::new();
    for step in (0..=60_u64).step_by(5) {
        let both = node_two_reports(step);
        coverage_lines.push_str(&format!(
            "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":2,\
             \"observed_nodes\":{},\"degraded\":{}}}\n",
            FIXTURE_T0 + step,
            if both { 2 } else { 1 },
            !both
        ));
        for (node, uuid) in [("node-01", "gpu-01"), ("node-02", "gpu-02")] {
            if node == "node-02" && !both {
                continue;
            }
            gpu_lines.push_str(&format!(
                "{{\"sampled_at\":\"{}\",\"node\":\"{node}\",\"index\":\"0\",\"uuid\":\"{uuid}\",\
                 \"utilization_gpu\":\"80\",\"memory_used_mib\":\"4096\",\
                 \"memory_total_mib\":\"81920\",\"power_draw_w\":\"200.0\",\
                 \"power_limit_w\":\"400.0\"}}\n",
                iso(step)
            ));
        }
    }
    let meta_json = serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "gpu", "enabled": true, "available": true,
            "coverage": {
                "scope": "allocation",
                "expected_nodes": 2,
                "observed_nodes": if ever { 2 } else { 1 },
                "degraded": !always,
                "notes": []
            }
        }]
    });
    fs::write(metrics_dir.join("meta.json"), meta_json.to_string()).unwrap();
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage_lines).unwrap();
}

#[test]
fn a_two_node_run_with_a_past_gap_counts_and_a_run_that_saw_one_node_does_not() {
    let tmp = tempfile::tempdir().unwrap();
    for (job_id, tp_size) in [("91001", "1"), ("91002", "2"), ("91003", "2")] {
        let mut run = FixtureRun::new(job_id);
        run.tp_size = tp_size.to_string();
        write_tracked_job(tmp.path(), &run);
    }
    // 91001: both nodes throughout. 91002: node-02 silent for one tick.
    // 91003: node-02 never reported.
    rewrite_as_two_node_run(tmp.path(), "91001", |_| true);
    rewrite_as_two_node_run(tmp.path(), "91002", |step| step != 30);
    rewrite_as_two_node_run(tmp.path(), "91003", |_| false);
    let job_ids: Vec<String> = ["91001", "91002", "91003"].map(str::to_string).to_vec();
    let model = load_comparison_model_from_archive(
        tmp.path(),
        &job_ids,
        Some("services.app.environment.TP_SIZE"),
        ReportSource::Archive("bundle"),
    )
    .unwrap();
    let [clean, gap, half] = &model.run_inclusions[..] else {
        panic!("three runs expected");
    };

    assert!(clean.included_by_default, "{:?}", clean.exclusion_reasons);
    assert_eq!(clean.gpu_energy_evidence, AllocationEvidence::Complete);

    // Every node was observed, with a gap: the run counts, its totals
    // are lower bounds and say so.
    assert_eq!((gap.expected_nodes, gap.observed_nodes), (2, 2));
    assert!(
        gap.coverage_ratio
            .is_some_and(|ratio| (0.95..1.0).contains(&ratio)),
        "{:?}",
        gap.coverage_ratio
    );
    assert!(!gap.supports_allocation_conclusions, "the gap is on record");
    assert_eq!(gap.gpu_energy_evidence, AllocationEvidence::LowerBound);
    assert!(gap.included_by_default, "{:?}", gap.exclusion_reasons);
    assert!(gap.gpu_energy_wh.is_some());
    let energy = model
        .aggregates
        .iter()
        .find(|a| a.metric == "gpu_energy_wh" && a.group_label == "all included runs")
        .unwrap();
    assert_eq!(energy.included_count, 2);
    assert!(
        energy.lower_bound,
        "the aggregate is marked as a lower bound"
    );
    let contrast = model
        .contrasts
        .iter()
        .find(|c| c.metric == "gpu_energy_wh")
        .unwrap();
    assert!(contrast.lower_bound);
    assert!(
        !model
            .contrasts
            .iter()
            .find(|c| c.metric == "wall_seconds")
            .unwrap()
            .lower_bound
    );

    // The tick on which node-02 was silent breaks the fleet power and
    // VRAM traces of the overlay instead of drawing half the fleet as a
    // dip.
    let gap_trace = &model.overlay.runs[1];
    assert_eq!(gap_trace.job_id, "91002");
    for trace in [&gap_trace.gpu_power_w, &gap_trace.vram_used_gib] {
        let drawn: Vec<f64> = trace.iter().flatten().copied().collect();
        assert!(
            drawn.len() >= 2 && drawn.iter().all(|v| *v == drawn[0]),
            "{trace:?}"
        );
        let first = trace.iter().position(Option::is_some).unwrap();
        let last = trace.iter().rposition(Option::is_some).unwrap();
        assert!(trace[first..=last].contains(&None), "{trace:?}");
    }
    assert_eq!(gap_trace.gpu_power_w.iter().flatten().next(), Some(&400.0));

    // One node of two was never observed: left out, and no total stated.
    assert!(!half.included_by_default);
    assert_eq!(
        half.gpu_energy_evidence,
        AllocationEvidence::PartialNodeScope
    );
    assert_eq!(half.idle_gpu_evidence, AllocationEvidence::PartialNodeScope);
    assert!(
        half.exclusion_reasons
            .contains(&"only 1 of 2 nodes was observed".to_string()),
        "{:?}",
        half.exclusion_reasons
    );
    assert_eq!(half.gpu_energy_wh, None);
    assert_eq!(half.idle_gpu_seconds, None);
    assert_eq!(half.peak_vram_gib, None);
    assert!(clean.peak_vram_gib.is_some());
    assert!(gap.peak_vram_gib.is_some());
}

#[test]
fn matrix_helpers_classify_differences_and_label_fields() {
    let inc = [true, true, false];
    assert_eq!(
        row_difference(
            &[Some("a".into()), Some("b".into()), Some("b".into())],
            &inc
        ),
        (true, false)
    );
    assert_eq!(
        row_difference(
            &[Some("a".into()), Some("a".into()), Some("b".into())],
            &inc
        ),
        (false, true)
    );
    assert_eq!(
        row_difference(&[Some("a".into()), None, Some("a".into())], &inc),
        (true, false),
        "a missing value differs from a present one"
    );
    assert_eq!(
        row_difference(&vec![Some("a".into()); 3], &inc),
        (false, false)
    );

    for (section, path, label) in [
        ("host", "host.slurm_version", "Slurm version"),
        ("evidence", "coverage_ratio", "telemetry uptime"),
        ("evidence", "gpu.nodes", "GPU collector nodes observed"),
        ("evidence", "cpu.scope", "CPU collector scope"),
        (
            "evidence",
            "gpu.supports_allocation_conclusions",
            "GPU collector allocation-wide evidence",
        ),
        ("evidence", "odd", "odd"),
        ("outcome", "scheduler.state", "scheduler state"),
        ("config", "services.app.image", "services.app.image"),
        (
            "config",
            "services.vllm-server.environment.TP_SIZE",
            "TP_SIZE",
        ),
        ("metrics", "wall_s", "wall time (s)"),
        ("metrics", "something_new", "something_new"),
        (
            "phases",
            "phases.eval.coverage_ratio",
            "eval · telemetry uptime (ratio)",
        ),
        (
            "phases",
            "phases.(unattributed).gpu_energy_wh",
            "(unattributed) · GPU energy (Wh)",
        ),
        ("provenance", "script_sha256", "rendered script SHA-256"),
        (
            "provenance",
            "provenance.image_digests.eval.prepare_recipe_sha256",
            "eval prepare recipe SHA-256",
        ),
        (
            "provenance",
            "provenance.image_digests.eval.artifact_sha256",
            "eval container image SHA-256",
        ),
        (
            "provenance",
            "provenance.image_digests.eval.base_artifact_sha256",
            "eval base image SHA-256",
        ),
    ] {
        assert_eq!(plain_field_label(section, path), label, "{section} {path}");
    }

    let runs = [
        level_run("1", "x", 1.0, true),
        level_run("2", "x", 1.0, true),
        level_run("3", "x", 1.0, false),
    ];
    let selection = [true, true, false];
    let spread = [Some("6.8".to_string()), None, Some("6.9".to_string())];
    assert_eq!(
        summarize_included_values(&spread, &runs, &selection),
        "1 = 6.8 · 2 = —"
    );
    let long = "v".repeat(50);
    let long_row = [Some(long.clone()), Some(long), None];
    let summary = summarize_included_values(&long_row, &runs, &selection);
    assert!(
        summary.starts_with("others = vvvv") && summary.ends_with('…'),
        "{summary}"
    );

    // Roles that do not depend on the counted runs.
    let role = |section: &str, path: &str, factor: Option<&str>| {
        classify_matrix_row(
            &matrix_row(section, path, &[Some("a"), Some("b")]),
            factor,
            &[],
        )
        .0
    };
    assert_eq!(role("config", "tp", Some("tp")), FactorRole::PrimaryFactor);
    assert_eq!(role("metrics", "wall_s", None), FactorRole::MetricOutcome);
    assert_eq!(
        role("outcome", "submitted_at", None),
        FactorRole::ExpectedVariation
    );
    assert_eq!(
        role("outcome", "scheduler_state", None),
        FactorRole::UncontrolledConfounder
    );
    assert_eq!(
        role("provenance", "submitted_script_sha256", None),
        FactorRole::ExpectedVariation
    );
    assert_eq!(
        role("provenance", "git_sha", None),
        FactorRole::UncontrolledConfounder
    );
    assert_eq!(
        role("host", "nodelist", None),
        FactorRole::ExpectedVariation
    );
    assert_eq!(
        role("host", "gpu_models", None),
        FactorRole::UncontrolledConfounder
    );
    assert_eq!(
        role("config", "services.app.image", None),
        FactorRole::UncontrolledConfounder
    );
    // A measurement-quality row follows the tolerance rules.
    assert_eq!(
        role("evidence", "gpu.scope", None),
        FactorRole::UncontrolledConfounder
    );
    assert_eq!(
        classify_matrix_row(
            &matrix_row("evidence", "coverage_ratio", &[Some("1.00"), Some("0.97")]),
            None,
            &[&clean_evidence()],
        )
        .0,
        FactorRole::MeasurementQuality
    );
}

#[test]
fn matrix_paths_under_the_archive_root_are_relabelled() {
    let mut matrix = JobMatrixReport {
        runs: Vec::new(),
        rows: vec![matrix_row(
            "config",
            "services.app.volumes",
            &[Some("/data/run-7/bundle/cache:/cache"), None],
        )],
        phase_summaries: Vec::new(),
        notes: vec!["status unavailable: /data/run-7/bundle/x is missing".to_string()],
        evidence: Vec::new(),
    };
    relabel_matrix_archive_root_paths(&mut matrix, &[Path::new("/data/run-7/bundle")]);
    assert_eq!(
        matrix.rows[0].values,
        [Some("<archive-root>/cache:/cache".to_string()), None]
    );
    assert_eq!(
        matrix.notes,
        ["status unavailable: <archive-root>/x is missing"]
    );
}

#[test]
fn overlay_helpers_order_phases_pick_anchor_and_note_overlaps() {
    let phase = |name: &str, runs: &[usize], duration: f64| SharedPhase {
        name: name.to_string(),
        run_indices: runs.to_vec(),
        mean_duration_s: duration,
    };
    assert_eq!(default_anchor(&[], &[true, true]), "job_start");
    let framing = [phase("boot_to_ready", &[0, 1], 30.0)];
    assert_eq!(
        default_anchor(&framing, &[true, true]),
        "phase:boot_to_ready"
    );
    let mixed = [
        phase("boot_to_ready", &[0, 1], 300.0),
        phase("warmup", &[0, 1], 20.0),
        phase("train", &[0, 1], 20.0),
        phase("eval", &[0], 900.0),
    ];
    assert_eq!(
        default_anchor(&mixed, &[true, true]),
        "phase:warmup",
        "active, shared by every included run, earliest on ties"
    );

    let overlay_run = |id: &str, util: Vec<Option<f64>>| AlignedOverlayRun {
        job_id: id.to_string(),
        included_by_default: true,
        factor_value: None,
        anchor_unix: 0,
        gpu_util_pct: util,
        gpu_power_w: vec![None, None],
        vram_used_gib: vec![Some(1.0), None],
    };
    let notes = overlap_notes(&[
        overlay_run("a", vec![Some(1.0), Some(2.0)]),
        overlay_run("b", vec![Some(1.0), Some(2.0)]),
        overlay_run("c", vec![Some(3.0), Some(2.0)]),
    ]);
    assert_eq!(
        notes,
        [OverlapNote {
            metric: OverlayMetricKind::GpuUtilPct,
            text: "Runs a and b have identical GPU % traces; their lines overlap.".to_string(),
        }]
    );
    assert_eq!(
        mean_trace(&[&vec![Some(1.0), None], &vec![Some(3.0), None]], 2),
        [Some(2.0), None]
    );
    // A point one run lacks has no mean: "mean of 2 runs" is never one run.
    assert_eq!(
        mean_trace(&[&vec![Some(1.0), Some(5.0)], &vec![Some(3.0), None]], 2),
        [Some(2.0), None]
    );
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
fn reject_duplicate_job_ids_blocks_repeated_runs_before_loading() {
    let dupes = ["101", "101", "102", "102", "101"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    let err = reject_duplicate_job_ids(&dupes).unwrap_err();
    assert!(
        err.to_string().contains("duplicate job IDs: 101, 102"),
        "{err}"
    );
    let unique = ["101", "102", "103"]
        .into_iter()
        .map(String::from)
        .collect::<Vec<_>>();
    assert!(reject_duplicate_job_ids(&unique).is_ok());
}

#[test]
fn explicit_factor_rejects_measured_outcome_rows_and_completing_is_excluded() {
    let tmp = tempfile::tempdir().unwrap();
    let mut r1 = FixtureRun::new("92001");
    r1.tp_size = "1".to_string();
    r1.power_w = 200.0;
    let mut r2 = FixtureRun::new("92002");
    r2.tp_size = "2".to_string();
    r2.power_w = 260.0;
    write_tracked_job(tmp.path(), &r1);
    write_tracked_job(tmp.path(), &r2);

    let ids = vec!["92001".to_string(), "92002".to_string()];
    let err = load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("gpu_energy_wh"),
        ReportSource::Archive("bundle"),
    )
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("not an eligible config or resource setting"),
        "{err}"
    );

    // COMPLETING is non-terminal and must be excluded by default.
    let state_path = tmp.path().join(".hpc-compose/92002/state.json");
    let raw = fs::read_to_string(&state_path).unwrap();
    let mut state: serde_json::Value = serde_json::from_str(&raw).unwrap();
    state["job_status"] = serde_json::json!("COMPLETING");
    fs::write(&state_path, serde_json::to_string_pretty(&state).unwrap()).unwrap();
    let model = load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        ReportSource::Archive("bundle"),
    )
    .unwrap();
    assert!(model.run_inclusions[0].included_by_default);
    assert!(!model.run_inclusions[1].included_by_default);
    assert!(
        model.run_inclusions[1]
            .exclusion_reasons
            .iter()
            .any(|r| r.contains("job did not complete (COMPLETING)")),
        "{:?}",
        model.run_inclusions[1].exclusion_reasons
    );
}

#[test]
fn h15_lower_bound_verdict_three_level_confounders_tiny_diff_mixed_n_and_uptime_suppression() {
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
fn long_overlay_preserves_every_observation_span_and_explicit_breaks() {
    use crate::insight::run_telemetry::{RunTelemetryInput, derive_run_telemetry};
    use crate::job::GpuDeviceSampleRow;

    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("93999"));
    let mut run = super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93999"),
        "bundle",
        false,
    )
    .unwrap();
    run.phase_bands.clear();
    let template: GpuDeviceSampleRow = serde_json::from_value(serde_json::json!({
        "sampled_at": "",
        "node": "host", "index": "0", "utilization_gpu": "80",
        "power_draw_w": "200", "memory_used_mib": "4096"
    }))
    .unwrap();
    let mut samples: Vec<GpuDeviceSampleRow> = (0..60_000)
        .map(|i| {
            let (date, clock) = utc_date_and_clock(FIXTURE_T0 + 5 * i);
            let mut row = template.clone();
            row.sampled_at = format!("{date}T{clock}Z");
            row
        })
        .collect();
    let mut render = |rows: &[GpuDeviceSampleRow], last_s| {
        run.t_end_unix = FIXTURE_T0 + last_s;
        let telemetry = derive_run_telemetry(&RunTelemetryInput {
            gpu_rows: rows,
            cpu_rows: &[],
            coverage_events: &[],
            t0_unix: FIXTURE_T0,
            t_end_unix: run.t_end_unix,
            interval_seconds: 5,
            sampler_interval_seconds: Some(5),
            coverage_ratio: None,
            declared_idle_gpu_windows: &[],
        });
        run.ticks = telemetry.ticks;
        let overlay = build_phase_aligned_overlay(
            std::slice::from_ref(&run),
            &[level_run("93999", "1", last_s as f64, true)],
            &["1".into()],
        );
        (overlay, telemetry.percentiles)
    };
    for (count, spacing, points) in [(50_000, 63, 3970), (50_001, 63, 3970), (60_000, 75, 4001)] {
        let end = (count as u64 - 1) * 5;
        let (overlay, _) = render(&samples[..count], end);
        assert_eq!(overlay.sampler_interval_seconds, 5);
        assert_eq!(overlay.resample_interval_seconds, spacing);
        assert_eq!(overlay.grid_rel_s.len(), points);
        assert_eq!(overlay.grid_rel_s.last(), Some(&(end as f64)));
        let trace = &overlay.runs[0];
        assert!(
            trace.gpu_util_pct.iter().all(|v| *v == Some(80.0)),
            "{count}"
        );
        assert!(trace.gpu_power_w.iter().all(|v| *v == Some(200.0)));
        assert!(trace.vram_used_gib.iter().all(|v| *v == Some(4.0)));
    }

    // A single-sample spike survives aggregation. A 20 s break between
    // observations falls entirely between two regular points on the grid.
    samples[100].utilization_gpu = Some("100".into());
    samples[100].power_draw_w = Some("500".into());
    samples.drain(30_001..30_004);
    let (overlay, metrics) = render(&samples, 299_995);
    assert_eq!(metrics.gpu_peak, Some(100.0));
    assert_eq!(metrics.power_peak, Some(500.0));
    let gap = overlay
        .grid_rel_s
        .iter()
        .position(|&t| t == 150_010.0)
        .unwrap();
    let trace = &overlay.runs[0];
    assert_eq!(
        &trace.gpu_util_pct[gap - 1..=gap + 1],
        &[Some(80.0), None, Some(80.0)]
    );
    assert_eq!(trace.gpu_power_w[gap], None);
    assert_eq!(trace.vram_used_gib[gap], None);

    // A CPU measurement on the same tick removes the all-empty marker.
    // The coverage event alone must preserve the GPU break.
    let tick = run.ticks.iter_mut().find(|t| t.is_gap_marker()).unwrap();
    tick.cpu_util_mean_pct = Some(45.0);
    let mut outage = run.coverage_windows[0].clone();
    outage.start_unix = FIXTURE_T0 + 150_010;
    outage.end_unix = FIXTURE_T0 + 150_020;
    outage.observed_fraction = 0.0;
    run.coverage_windows = vec![outage];
    let cpu_continues = build_phase_aligned_overlay(
        &[run],
        &[level_run("93999", "1", 299_995.0, true)],
        &["1".into()],
    );
    assert_eq!(cpu_continues.grid_rel_s, overlay.grid_rel_s);
    assert_eq!(cpu_continues.runs, overlay.runs);
}

#[test]
fn overlay_traces_stop_at_each_run_end_and_level_means_only_where_every_run_has_a_value() {
    let tmp = tempfile::tempdir().unwrap();
    for id in ["93101", "93102"] {
        write_tracked_job(tmp.path(), &FixtureRun::new(id));
    }
    let load = |id: &str| {
        let mut run = super::super::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some(id),
            "bundle",
            false,
        )
        .unwrap();
        run.phase_bands.clear();
        run
    };
    let long = load("93101");
    let mut short = load("93102");
    // The second run ends 30 s after it starts: its last sample is at
    // +30 s, within one sampler interval of +35 s.
    short.t_end_unix = short.t0_unix + 30;
    let end = short.t_end_unix;
    short.ticks.retain(|tick| tick.ts_unix <= end);
    let overlay = build_phase_aligned_overlay(
        &[long, short],
        &[
            level_run("93101", "1", 60.0, true),
            level_run("93102", "1", 30.0, true),
        ],
        &["1".into()],
    );
    assert_eq!(overlay.anchor_label, "job_start");
    let after_end: Vec<usize> = overlay
        .grid_rel_s
        .iter()
        .enumerate()
        .filter(|(_, t)| **t > 30.0)
        .map(|(i, _)| i)
        .collect();
    assert!(!after_end.is_empty());
    let short_trace = &overlay.runs[1];
    assert!(
        after_end
            .iter()
            .all(|&i| short_trace.gpu_util_pct[i].is_none()
                && short_trace.gpu_power_w[i].is_none()
                && short_trace.vram_used_gib[i].is_none()),
        "{:?}",
        short_trace.gpu_util_pct
    );
    // The longer run goes on, but the mean of the level's two runs ends
    // with the shorter one.
    assert!(overlay.runs[0].gpu_util_pct[after_end[0]].is_some());
    let mean = &overlay.group_means[0];
    assert!(after_end.iter().all(|&i| mean.gpu_util_pct[i].is_none()));
    let at_30 = overlay.grid_rel_s.iter().position(|&t| t == 30.0).unwrap();
    assert!(mean.gpu_util_pct[at_30].is_some());
}

#[test]
fn phase_aligned_overlay_excludes_runs_missing_anchor_filters_main_track_and_covers_long_spans() {
    let tmp = tempfile::tempdir().unwrap();
    let r1 = FixtureRun::new("93001");
    let r2 = FixtureRun::new("93002");
    write_tracked_job(tmp.path(), &r1);
    write_tracked_job(tmp.path(), &r2);
    let mut m1 = super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93001"),
        "bundle",
        false,
    )
    .unwrap();
    let mut m2 = super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93002"),
        "bundle",
        false,
    )
    .unwrap();

    // Secondary track band with same name must not match `phase:eval`.
    m2.phase_bands.retain(|b| b.name != "eval");
    m2.phase_bands.push(super::super::series::ReportPhaseBand {
        name: "eval".to_string(),
        track: "background".to_string(),
        start_unix: m2.t0_unix + 10,
        end_unix: m2.t0_unix + 50,
        start_rel_s: 10.0,
        end_rel_s: 50.0,
        expect_idle_gpu: false,
        expect_idle_cpu: false,
        gpu_energy_wh: None,
        duration_seconds: 40.0,
        overrun: false,
    });
    assert!(resolve_anchor_unix(&m1, "phase:eval").is_some());
    assert_eq!(resolve_anchor_unix(&m2, "phase:eval"), None);

    // Long run > 20,000 s spans full duration without truncating at 20,000 s.
    m1.t_end_unix = m1.t0_unix + 40_000;
    let r3 = FixtureRun::new("93003");
    write_tracked_job(tmp.path(), &r3);
    let m3 = super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93003"),
        "bundle",
        false,
    )
    .unwrap();
    // `m1` and `m3` are included and share `phase:eval`, while `m2` (not
    // included) lacks main-track `eval`: `m2` must be excluded from
    // `overlay.runs` and listed in `missing_anchor_job_ids`.
    let inc1 = level_run("93001", "1", 40_000.0, true);
    let inc2 = level_run("93002", "2", 60.0, false);
    let inc3 = level_run("93003", "2", 60.0, true);
    let overlay = build_phase_aligned_overlay(
        &[m1, m2, m3],
        &[inc1, inc2, inc3],
        &["1".into(), "2".into()],
    );
    assert_eq!(overlay.anchor_label, "phase:eval");
    assert_eq!(overlay.missing_anchor_job_ids, ["93002"]);
    assert_eq!(overlay.runs.len(), 2);
    assert!(
        overlay.grid_rel_s.last().copied().unwrap_or(0.0) >= 39_900.0,
        "overlay truncated at {:?}",
        overlay.grid_rel_s.last()
    );
}

#[test]
fn unbucketed_50k_overlay_breaks_power_and_vram_across_short_partial_coverage_stretch() {
    use crate::insight::run_telemetry::{RunTelemetryInput, derive_run_telemetry};
    use crate::job::{CollectorCoverageScope, CoverageEvent, GpuDeviceSampleRow};

    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("93998"));
    let mut run = super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93998"),
        "bundle",
        false,
    )
    .unwrap();
    run.phase_bands.clear();

    let count: usize = 50_000;
    let last_s = (count as u64 - 1) * 5;
    let samples: Vec<GpuDeviceSampleRow> = (0..count as u64)
        .map(|i| {
            let (date, clock) = utc_date_and_clock(FIXTURE_T0 + 5 * i);
            serde_json::from_value(serde_json::json!({
                "sampled_at": format!("{date}T{clock}Z"),
                "node": "host", "index": "0", "utilization_gpu": "80",
                "power_draw_w": "200", "memory_used_mib": "4096"
            }))
            .unwrap()
        })
        .collect();
    // Regular grid spacing for 249,995 s is 63 s, so 63,000 s and 63,063 s
    // are adjacent regular grid points. Place a 15 s partial-node stretch
    // strictly between them at 63,020..=63,030 s.
    let coverage_events: Vec<CoverageEvent> = (0..count as u64)
        .map(|i| {
            let rel = 5 * i;
            let partial = (63_020..=63_030).contains(&rel);
            CoverageEvent {
                ts: FIXTURE_T0 + rel,
                collector: "gpu".to_string(),
                scope: CollectorCoverageScope::Allocation,
                expected_nodes: 2,
                observed_nodes: if partial { 1 } else { 2 },
                degraded: partial,
                reason: None,
            }
        })
        .collect();

    run.t_end_unix = FIXTURE_T0 + last_s;
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        gpu_rows: &samples,
        cpu_rows: &[],
        coverage_events: &coverage_events,
        t0_unix: FIXTURE_T0,
        t_end_unix: run.t_end_unix,
        interval_seconds: 5,
        sampler_interval_seconds: Some(5),
        coverage_ratio: None,
        declared_idle_gpu_windows: &[],
    });
    assert!(
        !telemetry.prebucketed,
        "50,000 samples must stay unbucketed"
    );
    run.ticks = telemetry.ticks;
    run.coverage_windows = telemetry.coverage_windows;

    let overlay = build_phase_aligned_overlay(
        &[run],
        &[level_run("93998", "1", last_s as f64, true)],
        &["1".into()],
    );
    assert_eq!(overlay.resample_interval_seconds, 63);
    // Only the transition tick at 63,020 s is added to the 3,970 regular points.
    assert_eq!(overlay.grid_rel_s.len(), 3971);
    let at_break = overlay
        .grid_rel_s
        .iter()
        .position(|&t| t == 63_020.0)
        .expect("partial-coverage transition inserted into grid");
    assert_eq!(overlay.grid_rel_s[at_break - 1], 63_000.0);
    assert_eq!(overlay.grid_rel_s[at_break + 1], 63_063.0);
    let trace = &overlay.runs[0];
    assert_eq!(
        &trace.gpu_util_pct[at_break - 1..=at_break + 1],
        &[Some(80.0), Some(80.0), Some(80.0)]
    );
    assert_eq!(
        &trace.gpu_power_w[at_break - 1..=at_break + 1],
        &[Some(200.0), None, Some(200.0)]
    );
    assert_eq!(
        &trace.vram_used_gib[at_break - 1..=at_break + 1],
        &[Some(4.0), None, Some(4.0)]
    );
}

#[test]
fn measurement_within_tolerance_handles_u64_max_without_overflow() {
    let huge_tail_ok = RunMeasurementEvidence {
        unobserved_tail_seconds: Some(u64::MAX),
        sampler_interval_seconds: Some(u64::MAX),
        wall_seconds: Some(u64::MAX),
        ..clean_evidence()
    };
    assert!(measurement_within_tolerance(
        "unobserved_tail_s",
        &[&huge_tail_ok]
    ));

    let huge_tail_fail = RunMeasurementEvidence {
        unobserved_tail_seconds: Some(u64::MAX),
        sampler_interval_seconds: Some(1),
        wall_seconds: Some(u64::MAX),
        ..clean_evidence()
    };
    assert!(!measurement_within_tolerance(
        "unobserved_tail_s",
        &[&huge_tail_fail]
    ));

    let huge_skipped_fail = RunMeasurementEvidence {
        skipped_jsonl_lines: Some(u64::MAX),
        parsed_jsonl_lines: Some(u64::MAX),
        ..clean_evidence()
    };
    assert!(!measurement_within_tolerance(
        "skipped_jsonl_lines",
        &[&huge_skipped_fail]
    ));

    let huge_degraded_fail = RunMeasurementEvidence {
        sampler_interval_seconds: Some(u64::MAX),
        wall_seconds: Some(u64::MAX),
        collectors: vec![collector("gpu", 1, 1, true, Some(u64::MAX))],
        ..clean_evidence()
    };
    assert!(!measurement_within_tolerance(
        "gpu.degraded_ticks",
        &[&huge_degraded_fail]
    ));

    let huge_wall_ok = RunMeasurementEvidence {
        sampler_interval_seconds: Some(5),
        wall_seconds: Some(u64::MAX),
        collectors: vec![collector("gpu", 1, 1, true, Some(1))],
        ..clean_evidence()
    };
    assert!(measurement_within_tolerance(
        "gpu.degraded_ticks",
        &[&huge_wall_ok]
    ));
}

#[test]
fn comparison_model_omits_unrendered_single_run_payloads() {
    let tmp = tempfile::tempdir().unwrap();
    for (id, tp) in [("94101", "1"), ("94102", "2")] {
        let mut run = FixtureRun::new(id);
        run.tp_size = tp.to_string();
        write_tracked_job(tmp.path(), &run);
    }
    let ids = ["94101".to_string(), "94102".to_string()];
    let model = load_comparison_model_from_archive(
        tmp.path(),
        &ids,
        Some("services.app.environment.TP_SIZE"),
        ReportSource::Archive("bundle"),
    )
    .unwrap();
    assert_eq!(model.workload_name, "fixture-bench");
    let serialized = serde_json::to_value(&model).unwrap();
    for run in serialized["runs"].as_array().unwrap() {
        for omitted in [
            "integrator",
            "log_excerpts",
            "log_findings",
            "device_heatmap",
            "service_graph",
            "diagnostics",
        ] {
            assert!(
                run.get(omitted).is_none(),
                "comparison run unexpectedly serialized `{omitted}`"
            );
        }
        assert!(run["ticks"].as_array().is_some_and(|t| !t.is_empty()));
        assert!(run["stats_output"]["summary"].is_object());
    }
}

#[test]
fn ana06_runtime_backend_and_script_consequences_do_not_confound_verdict() {
    let runs = [
        level_run("221", "apptainer", 112.0, true),
        level_run("222", "apptainer", 113.0, true),
        level_run("223", "pyxis", 127.0, true),
        level_run("224", "pyxis", 126.0, true),
    ];
    let rows = [
        matrix_row(
            "config",
            "runtime.backend",
            &[
                Some("apptainer"),
                Some("apptainer"),
                Some("pyxis"),
                Some("pyxis"),
            ],
        ),
        matrix_row(
            "host",
            "host.runtime_backend",
            &[
                Some("apptainer"),
                Some("apptainer"),
                Some("pyxis"),
                Some("pyxis"),
            ],
        ),
        matrix_row(
            "host",
            "host.runtime_version",
            &[
                Some("apptainer 1.3.4"),
                Some("apptainer 1.3.4"),
                Some("enroot 3.5.0"),
                Some("enroot 3.5.0"),
            ],
        ),
        matrix_row(
            "provenance",
            "script_sha256",
            &[Some("aaa"), Some("aaa"), Some("bbb"), Some("bbb")],
        ),
        matrix_row(
            "provenance",
            "provenance.image_digests.vllm.artifact_sha256",
            &[Some("sif1"), Some("sif1"), Some("sqsh1"), Some("sqsh1")],
        ),
        matrix_row(
            "config",
            "name",
            &[
                Some("vllm-apptainer"),
                Some("vllm-apptainer"),
                Some("vllm-pyxis"),
                Some("vllm-pyxis"),
            ],
        ),
        matrix_row(
            "config",
            "slurm.job_name",
            &[
                Some("vllm-a"),
                Some("vllm-a"),
                Some("vllm-p"),
                Some("vllm-p"),
            ],
        ),
    ];

    let analysis = analyze(Some("runtime.backend"), &runs, &rows);
    assert_eq!(analysis.confounder_count, 0, "{:?}", analysis.confounders);
    assert_eq!(analysis.verdict.id, VerdictId::RangeOnly);
    assert!(
        !analysis
            .verdict
            .detail
            .contains("share the same container runtime"),
        "{}",
        analysis.verdict.detail
    );
    assert!(
        analysis
            .verdict
            .detail
            .contains("differ as a result of this choice; no uncontrolled setting differs"),
        "{}",
        analysis.verdict.detail
    );

    // Real confounders (e.g. registry digest or GPU model) must STILL confound.
    let mut with_real = rows.to_vec();
    with_real.push(matrix_row(
        "provenance",
        "provenance.image_digests.vllm.registry_digest",
        &[
            Some("sha256:111"),
            Some("sha256:111"),
            Some("sha256:222"),
            Some("sha256:222"),
        ],
    ));
    let confounded = analyze(Some("runtime.backend"), &runs, &with_real);
    assert_eq!(confounded.confounder_count, 1);
    assert_eq!(confounded.verdict.id, VerdictId::Confounded);
    assert!(
        confounded.verdict.headline.contains("vllm registry digest"),
        "{}",
        confounded.verdict.headline
    );
}

#[test]
fn ana07_sampling_interval_mismatch_withholds_integrated_telemetry_but_keeps_wall_time() {
    let mut runs = vec![
        level_run("175", "5s", 120.0, true),
        level_run("182", "5s", 121.0, true),
        level_run("187", "5s", 119.0, true),
        level_run("178", "30s", 120.0, true),
        level_run("180", "30s", 121.0, true),
        level_run("189", "30s", 119.0, true),
    ];
    // Bursty 30 s runs under-measure energy by ~30% and util by ~14 pp.
    for r in &mut runs[..3] {
        r.evidence.sampler_interval_seconds = Some(5);
        r.gpu_energy_wh = Some(9.3);
        r.gpu_util_mean_pct = Some(52.0);
        r.idle_gpu_seconds = Some(60.0);
    }
    for r in &mut runs[3..] {
        r.evidence.sampler_interval_seconds = Some(30);
        r.gpu_energy_wh = Some(6.3);
        r.gpu_util_mean_pct = Some(38.0);
        r.idle_gpu_seconds = Some(100.0);
    }
    let rows = [
        matrix_row(
            "config",
            "slurm.metrics.interval",
            &[
                Some("5s"),
                Some("5s"),
                Some("5s"),
                Some("30s"),
                Some("30s"),
                Some("30s"),
            ],
        ),
        matrix_row(
            "provenance",
            "script_sha256",
            &[
                Some("aaa"),
                Some("aaa"),
                Some("aaa"),
                Some("bbb"),
                Some("bbb"),
                Some("bbb"),
            ],
        ),
    ];

    let analysis = analyze(Some("slurm.metrics.interval"), &runs, &rows);
    assert_eq!(analysis.confounder_count, 0, "{:?}", analysis.confounders);
    assert!(
        analysis
            .contrasts
            .iter()
            .any(|c| c.metric == "wall_seconds"),
        "wall time must remain comparable"
    );
    for withheld in ["gpu_energy_wh", "idle_gpu_seconds", "gpu_util_mean_pct"] {
        assert!(
            !analysis.contrasts.iter().any(|c| c.metric == withheld),
            "sampling-sensitive contrast `{withheld}` must be withheld"
        );
        let agg = analysis
            .aggregates
            .iter()
            .find(|a| a.metric == withheld && a.group_label == "all included runs")
            .unwrap();
        assert!(
            !agg.comparable,
            "{withheld} aggregate must be not_comparable"
        );
        assert_eq!(agg.summary_kind, AggregateSummaryKind::NotComparable);
        assert!(
            agg.not_comparable_reason
                .as_deref()
                .is_some_and(|r| r.contains("5s vs 30s")),
            "{:?}",
            agg.not_comparable_reason
        );
    }
    assert_eq!(analysis.verdict.id, VerdictId::NoDifference);
    assert!(
        analysis
            .sampling_interval_warning
            .as_deref()
            .is_some_and(|w| w.contains("5s vs 30s")),
        "{:?}",
        analysis.sampling_interval_warning
    );
    assert!(
        analysis.verdict.detail.contains("5s vs 30s")
            && analysis
                .verdict
                .detail
                .contains("wall time remains comparable"),
        "{}",
        analysis.verdict.detail
    );
}

#[test]
fn undersampled_same_interval_runs_block_energy_comparisons_while_5s_runs_remain_comparable() {
    // Two 30s runs with 6 samples each (like fidelity-*-30s jobs 178 & 180)
    // must withhold energy, idle time, and GPU utilization while keeping wall time.
    let mut coarse_runs = vec![
        level_run("178", "1", 132.0, true),
        level_run("180", "2", 131.0, true),
    ];
    for r in &mut coarse_runs {
        r.evidence.sampler_interval_seconds = Some(30);
        r.evidence.wall_seconds = Some(132);
        r.evidence.sample_count = Some(6);
        r.gpu_energy_wh = Some(6.3);
        r.gpu_util_mean_pct = Some(38.0);
        r.idle_gpu_seconds = Some(90.0);
    }
    let rows = [matrix_row(
        "config",
        "services.app.environment.TP",
        &[Some("1"), Some("2")],
    )];
    let coarse = analyze(Some("services.app.environment.TP"), &coarse_runs, &rows);
    assert!(
        coarse.contrasts.iter().any(|c| c.metric == "wall_seconds"),
        "wall time must remain comparable for undersampled runs"
    );
    for withheld in ["gpu_energy_wh", "idle_gpu_seconds", "gpu_util_mean_pct"] {
        assert!(
            !coarse.contrasts.iter().any(|c| c.metric == withheld),
            "undersampled contrast `{withheld}` must be withheld"
        );
        for group_label in ["all included runs", "factor=1", "factor=2"] {
            let agg = coarse
                .aggregates
                .iter()
                .find(|a| a.metric == withheld && a.group_label == group_label)
                .unwrap_or_else(|| panic!("missing aggregate {withheld} / {group_label}"));
            assert!(
                !agg.comparable,
                "{withheld} ({group_label}) must be not_comparable"
            );
            assert_eq!(agg.summary_kind, AggregateSummaryKind::NotComparable);
            assert_eq!(
                agg.not_comparable_reason.as_deref(),
                Some(
                    "too few telemetry samples (6 samples, every 30s): energy and idle time are not comparable"
                )
            );
        }
    }
    assert_eq!(
        coarse.sampling_interval_warning.as_deref(),
        Some(
            "too few telemetry samples (6 samples, every 30s): energy and idle time are not comparable"
        )
    );
    assert!(
        coarse
            .verdict
            .detail
            .contains("Too few telemetry samples (6 samples, every 30s)")
            && coarse
                .verdict
                .detail
                .contains("wall time remains comparable"),
        "{}",
        coarse.verdict.detail
    );

    // Two 5s runs with 27 samples each (wall 135s -> 5/135 = 0.037 < 0.15)
    // must remain comparable for GPU energy, idle time, and GPU utilization.
    let mut fine_runs = vec![
        level_run("175", "1", 135.0, true),
        level_run("182", "2", 136.0, true),
    ];
    for r in &mut fine_runs {
        r.evidence.sampler_interval_seconds = Some(5);
        r.evidence.wall_seconds = Some(135);
        r.evidence.sample_count = Some(27);
        r.gpu_energy_wh = Some(9.3);
        r.gpu_util_mean_pct = Some(52.0);
        r.idle_gpu_seconds = Some(60.0);
    }
    let fine = analyze(Some("services.app.environment.TP"), &fine_runs, &rows);
    assert_eq!(fine.sampling_interval_warning, None);
    for metric in [
        "wall_seconds",
        "gpu_energy_wh",
        "idle_gpu_seconds",
        "gpu_util_mean_pct",
    ] {
        assert!(
            fine.contrasts.iter().any(|c| c.metric == metric),
            "5s 27-sample runs must allow `{metric}` contrast"
        );
    }

    // Interval-to-wall ratio >= 0.15 also blocks even if sample_count is >= 11.
    let mut ratio_runs = fine_runs.clone();
    for r in &mut ratio_runs {
        r.evidence.sampler_interval_seconds = Some(30);
        r.evidence.wall_seconds = Some(180);
        r.evidence.sample_count = Some(15);
    }
    let ratio_blocked = analyze(Some("services.app.environment.TP"), &ratio_runs, &rows);
    assert!(
        ratio_blocked
            .sampling_interval_warning
            .as_deref()
            .is_some_and(|w| w.contains("too few telemetry samples (15 samples, every 30s)")),
        "{:?}",
        ratio_blocked.sampling_interval_warning
    );
    assert!(
        !ratio_blocked
            .contrasts
            .iter()
            .any(|c| c.metric == "gpu_energy_wh")
    );
}

#[test]
fn ana18_teardown_only_anchor_falls_back_to_job_start_and_ci_legend_reflects_group_sizes() {
    let phase = |name: &str, runs: &[usize], duration: f64| SharedPhase {
        name: name.to_string(),
        run_indices: runs.to_vec(),
        mean_duration_s: duration,
    };
    let teardown_only = [
        phase("teardown", &[0, 1], 4.0),
        phase("unobserved_tail", &[0, 1], 2.0),
        phase("queue", &[0, 1], 10.0),
    ];
    assert_eq!(default_anchor(&teardown_only, &[true, true]), "job_start");

    // Dynamic CI legend reflects actual group sizes.
    let one_each = [
        level_run("1", "a", 10.0, true),
        level_run("2", "b", 12.0, true),
    ];
    let a1 = analyze(TP, &one_each, &[]);
    assert!(
        a1.ci_legend.contains("1 run per group") && a1.ci_legend.contains("need 3"),
        "{}",
        a1.ci_legend
    );
    let a_few = analyze(TP, &few(), &[]);
    assert!(
        a_few.ci_legend.contains("observed range") && a_few.ci_legend.contains("1–2 runs"),
        "{}",
        a_few.ci_legend
    );
    let a_sep = analyze(TP, &separated(), &[]);
    assert_eq!(a_sep.ci_legend, "bar: 95 % CI (3 runs per group)");

    // Different spec names / disjoint services emit non_comparable_warning.
    let tmp = tempfile::tempdir().unwrap();
    let mut r1 = FixtureRun::new("98101");
    r1.tp_size = "1".to_string();
    write_tracked_job(tmp.path(), &r1);
    let mut r2 = FixtureRun::new("98102");
    r2.tp_size = "2".to_string();
    write_tracked_job(tmp.path(), &r2);
    let p2 = tmp.path().join(".hpc-compose/jobs/98102.json");
    let raw2 = fs::read_to_string(&p2).unwrap();
    fs::write(&p2, raw2.replace("fixture-bench", "other-project")).unwrap();
    let ids = ["98101".to_string(), "98102".to_string()];
    let model =
        load_comparison_model_from_archive(tmp.path(), &ids, None, ReportSource::Archive("bundle"))
            .unwrap();
    assert!(
        model.non_comparable_warning.as_deref().is_some_and(|w| w
            .contains("different projects/specs")
            && w.contains("different workloads")),
        "{:?}",
        model.non_comparable_warning
    );
}

/// Writes one fixture run per `(job, name, tp_size, power)`.
fn write_named_runs(root: &Path, runs: &[(&str, &str, &str, f64)]) -> Vec<String> {
    for (job_id, name, tp_size, power_w) in runs {
        let mut run = FixtureRun::new(job_id);
        run.tp_size = (*tp_size).to_string();
        run.power_w = *power_w;
        write_tracked_job(root, &run);
        let path = root.join(format!(".hpc-compose/jobs/{job_id}.json"));
        let raw = fs::read_to_string(&path).unwrap();
        fs::write(&path, raw.replace("fixture-bench", name)).unwrap();
    }
    runs.iter().map(|run| run.0.to_string()).collect()
}

#[test]
fn a_selection_of_several_experiments_is_split_and_one_run_per_name_is_not() {
    let tmp = tempfile::tempdir().unwrap();
    let ids = write_named_runs(
        tmp.path(),
        &[
            ("95001", "Eval Sweep", "1", 200.0),
            ("95002", "overhead", "1", 210.0),
            ("95003", "Eval Sweep", "2", 220.0),
            ("95004", "overhead", "1", 230.0),
            ("95005", "eval-sweep", "1", 230.0),
        ],
    );
    let load = |ids: &[String], factor| {
        load_comparison_model_from_archive(tmp.path(), ids, factor, ReportSource::Archive("bundle"))
            .unwrap()
    };
    let model = load(&ids, None);
    let groups: Vec<(&str, &str, &[usize])> = model
        .experiment_groups
        .iter()
        .map(|g| (g.slug.as_str(), g.name.as_str(), g.run_indices.as_slice()))
        .collect();
    assert_eq!(
        groups,
        [
            ("eval-sweep", "Eval Sweep", &[0_usize, 2][..]),
            ("overhead", "overhead", &[1, 3]),
            ("eval-sweep-2", "eval-sweep", &[4]),
        ]
    );
    // The outer model keeps every run in order; an inner one names its
    // runs and leaves their telemetry to the outer model.
    assert_eq!(model.job_ids, ids);
    assert_eq!(model.runs.len(), 5);
    let sweep = &model.experiment_groups[0].model;
    assert_eq!(sweep.job_ids, ["95001", "95003"]);
    assert!(sweep.runs.is_empty());
    let json = serde_json::to_value(sweep).unwrap();
    assert!(json.get("runs").is_none());
    // Its result is the one a comparison of only those runs gives.
    let alone = load(&sweep.job_ids, None);
    assert_eq!(sweep.selected_factor, alone.selected_factor);
    assert_eq!(sweep.verdict, alone.verdict);
    assert_eq!(sweep.aggregates, alone.aggregates);
    assert_eq!(sweep.overlay, alone.overlay);
    assert!(alone.experiment_groups.is_empty());

    // A factor the reader names compares across names, and one run per
    // name is one comparison.
    let by_factor = load(&ids, Some("services.app.environment.TP_SIZE"));
    assert!(by_factor.experiment_groups.is_empty());
    let one_each = load(&["95001".to_string(), "95002".to_string()], None);
    assert!(one_each.experiment_groups.is_empty());
}

#[test]
fn an_experiment_sharing_only_teardown_is_aligned_at_job_start() {
    let tmp = tempfile::tempdir().unwrap();
    let ids = write_named_runs(
        tmp.path(),
        &[
            ("95101", "one", "1", 200.0),
            ("95102", "one", "1", 210.0),
            ("95103", "two", "1", 220.0),
            ("95104", "two", "1", 230.0),
        ],
    );
    let mut model =
        load_comparison_model_from_archive(tmp.path(), &ids, None, ReportSource::Archive("bundle"))
            .unwrap();
    for band in model.runs.iter_mut().flat_map(|r| &mut r.phase_bands) {
        if band.name == "eval" {
            band.name = "teardown".to_string();
        } else {
            band.track = "nested".to_string();
        }
    }
    attach_experiment_groups(&mut model);
    for group in &model.experiment_groups {
        assert_eq!(group.model.overlay.anchor_label, "job_start");
    }
}

#[test]
fn many_runs_without_a_factor_are_grouped_by_the_setting_that_splits_them() {
    let row = |section: &str, path: &str, values: &[&str]| {
        let values: Vec<Option<&str>> = values.iter().copied().map(Some).collect();
        matrix_row(section, path, &values)
    };
    let rows = [
        row("provenance", "script_sha256", &["a", "a", "b", "b"]),
        row("config", "services.app.seed", &["1", "2", "3", "4"]),
        row("config", "slurm.watchdog", &["on", "on", "off", "off"]),
        row("resources", "runtime.backend", &["x", "x", "y", "y"]),
        row("resources", "slurm.mem", &["1G", "1G", "2G", "2G"]),
    ];
    let (chosen, values) = grouping_setting(&rows).expect("a splitting setting");
    assert_eq!(chosen.path, "runtime.backend");
    assert_eq!(values, ["x", "x", "y", "y"]);
    assert!(grouping_setting(&rows[..2]).is_none(), "one run per value");

    let tmp = tempfile::tempdir().unwrap();
    let job_ids: Vec<String> = (0..CROWDED_RUN_COUNT)
        .map(|i| (95201 + i).to_string())
        .collect();
    let named: Vec<(&str, &str, &str, f64)> = job_ids
        .iter()
        .map(|id| (id.as_str(), "fixture-bench", "1", 200.0))
        .collect();
    let ids = write_named_runs(tmp.path(), &named);
    let load = |ids: &[String]| {
        load_comparison_model_from_archive(tmp.path(), ids, None, ReportSource::Archive("bundle"))
            .unwrap()
    };
    let grouping = load(&ids).run_grouping.expect("crowded without a factor");
    assert_eq!(grouping.levels, ["all runs"]);
    assert_eq!(grouping.level_by_run, vec![0; CROWDED_RUN_COUNT]);
    assert_eq!(grouping.means.len(), 1);
    assert!(load(&ids[1..]).run_grouping.is_none(), "one run fewer");
}

#[test]
fn ana19_phase_deltas_identify_which_phase_drove_wall_time_change() {
    let tmp = tempfile::tempdir().unwrap();
    for (id, tp) in [("98201", "apptainer"), ("98202", "pyxis")] {
        let mut run = FixtureRun::new(id);
        run.tp_size = tp.to_string();
        write_tracked_job(tmp.path(), &run);
    }
    let load = |id: &str| {
        super::super::series::load_single_run_model_from_archive_with_options(
            tmp.path(),
            Some(id),
            "bundle",
            false,
        )
        .unwrap()
    };
    let mut r_app = load("98201");
    let mut r_pyx = load("98202");
    for band in &mut r_app.phase_bands {
        if band.name == "model_load" {
            band.duration_seconds = 44.0;
            band.gpu_energy_wh = Some(1.1);
        } else if band.name == "eval" {
            band.duration_seconds = 52.5;
            band.gpu_energy_wh = Some(4.0);
        }
    }
    for band in &mut r_pyx.phase_bands {
        if band.name == "model_load" {
            band.duration_seconds = 58.5;
            band.gpu_energy_wh = Some(1.6);
        } else if band.name == "eval" {
            band.duration_seconds = 51.0;
            band.gpu_energy_wh = Some(3.9);
        }
    }
    let inc = [
        level_run("98201", "apptainer", 112.0, true),
        level_run("98202", "pyxis", 126.5, true),
    ];
    let sel = [true, true];
    let groups = FactorGroups::new(&inc, &sel);
    let deltas = build_phase_deltas(
        &[r_app, r_pyx],
        &inc,
        &sel,
        &groups,
        Some("runtime.backend"),
    );
    let ml = deltas.iter().find(|d| d.phase == "model_load").unwrap();
    assert_eq!(
        (ml.mean_base_s, ml.mean_treat_s, ml.delta_s),
        (44.0, 58.5, 14.5)
    );
    assert_eq!(ml.share_of_wall_delta_pct, Some(100.0));
    assert_eq!(ml.energy_delta_wh, Some(0.5));
    let ev = deltas.iter().find(|d| d.phase == "eval").unwrap();
    assert_eq!(ev.delta_s, -1.5);
    let summary = summarize_phase_driver(&deltas).unwrap();
    assert!(
        summary.contains("model_load") && summary.contains("+14.5 s"),
        "{summary}"
    );
}

#[test]
fn ana30_log_ratio_welch_ci_respects_denominator_variance_and_hides_hedges_g_below_three() {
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
fn ana04_comparison_accepts_script_sha256_and_redacted_fingerprints_and_warns_when_hidden() {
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

    // Verify exact JS parity in `src/report/assets/ports.js::excludesZero`.
    let skip_allowed = std::env::var("HPC_COMPOSE_SKIP_NODE_TESTS").is_ok_and(|value| value == "1");
    let ports_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/report/assets/ports.js");
    let contrast_json = serde_json::to_string(&contrast).expect("contrast json");
    let same_pos_json = serde_json::to_string(&same_pos).expect("same_pos json");
    let same_neg_json = serde_json::to_string(&same_neg).expect("same_neg json");
    let abs_only_json = serde_json::to_string(&abs_only).expect("abs_only json");
    let script = format!(
        concat!(
            "const fs = require('fs');\n",
            "const vm = require('vm');\n",
            "const ctx = {{}};\n",
            "vm.runInNewContext(fs.readFileSync({ports:?}, 'utf8'), ctx);\n",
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
        ports = ports_path.to_str().expect("utf8 path"),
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
fn plain_field_label_and_factor_consequence_note_and_experiment_slug_cover_all_branches() {
    // Table test for plain_field_label across host, evidence, metrics, phases, config, provenance.
    let cases = [
        ("host", "host.gpu_model", "GPU model"),
        ("host", "host.gpu_count", "GPU count"),
        ("host", "host.gpu_vendor", "GPU vendor"),
        ("host", "host.gpu_driver", "GPU driver"),
        ("host", "host.gpu_memory_mib", "GPU memory"),
        ("host", "host.gpu_mig_mode", "MIG mode"),
        ("host", "host.gpu_mig_profile", "MIG profile"),
        ("host", "host.node_count", "node count"),
        ("host", "host.nodelist", "node list"),
        ("host", "host.arch", "CPU architecture"),
        ("host", "host.kernel", "kernel"),
        ("host", "host.slurm_version", "Slurm version"),
        ("host", "host.runtime_backend", "container runtime"),
        ("host", "host.runtime_version", "container runtime version"),
        ("outcome", "scheduler.state", "scheduler state"),
        ("outcome", "scheduler.failed", "job failure"),
        ("outcome", "first_failure.service", "first failing service"),
        (
            "outcome",
            "first_failure.exit_code",
            "first failure exit code",
        ),
        ("evidence", "coverage_ratio", "telemetry uptime"),
        ("evidence", "attempt_scope", "requeue attempt scope"),
        ("evidence", "unobserved_tail_s", "unobserved tail"),
        ("evidence", "skipped_jsonl_lines", "skipped telemetry lines"),
        ("evidence", "gpu.nodes", "GPU collector nodes observed"),
        (
            "evidence",
            "gpu.degraded_ticks",
            "GPU collector degraded samples",
        ),
        (
            "evidence",
            "gpu.supports_allocation_conclusions",
            "GPU collector allocation-wide evidence",
        ),
        ("evidence", "cpu.custom", "CPU collector custom"),
        ("metrics", "queue_wait_s", "queue wait (s)"),
        ("metrics", "time_to_ready_s", "time to ready (s)"),
        ("metrics", "wall_s", "wall time (s)"),
        ("metrics", "duration_seconds", "duration (s)"),
        ("metrics", "cpu_util_mean_pct", "CPU utilization (mean %)"),
        ("metrics", "gpu_util_mean_pct", "GPU utilization (mean %)"),
        ("metrics", "gpu_mem_peak_mib", "peak GPU memory (MiB)"),
        ("metrics", "idle_gpu_s", "idle GPU time (GPU-s)"),
        (
            "metrics",
            "declared_idle_gpu_seconds",
            "declared idle GPU time (GPU-s)",
        ),
        (
            "metrics",
            "undeclared_idle_gpu_seconds",
            "undeclared idle GPU time (GPU-s)",
        ),
        ("metrics", "observed_s", "observed time (s)"),
        ("metrics", "uncovered_s", "unobserved time (s)"),
        ("metrics", "coverage_ratio", "telemetry uptime (ratio)"),
        ("metrics", "gpu_energy_j", "GPU energy (J)"),
        ("metrics", "gpu_energy_wh", "GPU energy (Wh)"),
        ("metrics", "gpu_power_mean_w", "mean GPU power (W)"),
        (
            "phases",
            "phases.train.step.duration_seconds",
            "train.step · duration (s)",
        ),
        (
            "config",
            "redacted_fingerprints.services.app.env",
            "app.env (redacted fingerprint)",
        ),
        (
            "config",
            "services.app.environment.BATCH_SIZE",
            "BATCH_SIZE",
        ),
        ("config", "services.app.wrap", "app profiler wrapper"),
        ("provenance", "script_sha256", "rendered script SHA-256"),
        (
            "provenance",
            "submitted_script_sha256",
            "rendered script SHA-256",
        ),
        (
            "provenance",
            "effective_config_sha256",
            "effective config SHA-256",
        ),
        (
            "provenance",
            "provenance.tool_version",
            "hpc-compose version",
        ),
        ("provenance", "provenance.git.sha", "Git commit"),
        (
            "provenance",
            "provenance.git.dirty",
            "Git working tree dirty",
        ),
        ("provenance", "provenance.git.branch", "Git branch"),
        (
            "provenance",
            "provenance.source_content_hash",
            "source content SHA-256",
        ),
        (
            "provenance",
            "provenance.image_digests.app.artifact_sha256",
            "app container image SHA-256",
        ),
        (
            "provenance",
            "provenance.image_digests.app.registry_digest",
            "app registry digest",
        ),
        (
            "provenance",
            "provenance.image_digests.app.base_artifact_sha256",
            "app base image SHA-256",
        ),
        (
            "provenance",
            "provenance.image_digests.app.prepare_recipe_sha256",
            "app prepare recipe SHA-256",
        ),
        (
            "provenance",
            "provenance.service_wraps.app.label",
            "app profiler wrapper",
        ),
        (
            "provenance",
            "provenance.service_wraps.app.argv_sha256",
            "app profiler wrapper argv SHA-256",
        ),
        (
            "provenance",
            "provenance.image_refs.app",
            "app image reference",
        ),
        (
            "provenance",
            "provenance.unknown_field",
            "provenance.unknown_field",
        ),
    ];
    for (section, path, expected) in cases {
        assert_eq!(
            plain_field_label(section, path),
            expected,
            "section={section} path={path}"
        );
    }

    // factor_consequence_note branches.
    let r = |section: &str, path: &str| matrix_row(section, path, &[Some("a"), Some("b")]);
    assert_eq!(
        factor_consequence_note(&r("provenance", "script_sha256"), None),
        None
    );
    assert_eq!(
        factor_consequence_note(
            &r("provenance", "effective_config_sha256"),
            Some("slurm.gpus")
        ),
        Some("follows from the chosen factor")
    );
    assert_eq!(
        factor_consequence_note(
            &r("provenance", "provenance.image_digests.app.artifact_sha256"),
            Some("runtime.backend")
        ),
        Some("follows from runtime.backend (image artifact format)")
    );
    assert_eq!(
        factor_consequence_note(
            &r(
                "provenance",
                "provenance.image_digests.app.base_artifact_sha256"
            ),
            Some("slurm.runtime.backend")
        ),
        Some("follows from runtime.backend (image artifact format)")
    );
    assert_eq!(
        factor_consequence_note(
            &r("provenance", "provenance.service_wraps.app.label"),
            Some("services.app.wrap")
        ),
        Some("follows from the chosen profiler wrapper")
    );
    assert_eq!(
        factor_consequence_note(
            &r("provenance", "provenance.git.sha"),
            Some("runtime.backend")
        ),
        None
    );
    assert_eq!(
        factor_consequence_note(&r("host", "host.runtime_backend"), Some("runtime.backend")),
        Some("follows from runtime.backend")
    );
    assert_eq!(
        factor_consequence_note(&r("host", "host.runtime_version"), Some("runtime.backend")),
        Some("follows from runtime.backend")
    );
    assert_eq!(
        factor_consequence_note(&r("host", "host.kernel"), Some("runtime.backend")),
        None
    );
    assert_eq!(
        factor_consequence_note(&r("config", "slurm.job_name"), Some("slurm.gpus")),
        Some("cosmetic job label")
    );
    assert_eq!(
        factor_consequence_note(&r("config", "services.app.image"), Some("slurm.gpus")),
        None
    );
    assert_eq!(
        factor_consequence_note(&r("metrics", "wall_s"), Some("slurm.gpus")),
        None
    );

    // experiment_slug: empty/punctuation, reserved "all", collisions.
    let mut taken: Vec<ExperimentGroup> = Vec::new();
    assert_eq!(experiment_slug("!!!", &taken), "experiment");
    assert_eq!(experiment_slug("All", &taken), "all-runs");
    assert_eq!(
        experiment_slug("Train / Batch-64", &taken),
        "train-batch-64"
    );

    let tmp = tempfile::tempdir().unwrap();
    let r1 = FixtureRun::new("88101");
    let r2 = FixtureRun::new("88102");
    write_tracked_job(tmp.path(), &r1);
    write_tracked_job(tmp.path(), &r2);
    let recs = vec![
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("88101")).unwrap(),
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("88102")).unwrap(),
    ];
    let dummy_model_1 =
        comparison_from_records(tmp.path(), &recs, None, ReportSource::Archive("a")).unwrap();
    let dummy_model_2 =
        comparison_from_records(tmp.path(), &recs, None, ReportSource::Archive("a")).unwrap();
    taken.push(ExperimentGroup {
        slug: "train".to_string(),
        name: "Train".to_string(),
        run_indices: vec![0],
        model: dummy_model_1,
    });
    assert_eq!(experiment_slug("Train", &taken), "train-2");
    taken.push(ExperimentGroup {
        slug: "train-2".to_string(),
        name: "Train 2".to_string(),
        run_indices: vec![1],
        model: dummy_model_2,
    });
    assert_eq!(experiment_slug("Train", &taken), "train-3");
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

#[test]
fn comparison_from_records_factor_rejection_reason_and_build_run_grouping() {
    let tmp = tempfile::tempdir().unwrap();
    let f1 = FixtureRun::new("88201");
    let f2 = FixtureRun::new("88202");
    write_tracked_job(tmp.path(), &f1);
    write_tracked_job(tmp.path(), &f2);
    let mut recs = vec![
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("88201")).unwrap(),
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("88202")).unwrap(),
    ];

    // 1. --factor script_sha256 when absent in all runs.
    for r in &mut recs {
        r.script_sha256 = None;
    }
    let absent = comparison_from_records(
        tmp.path(),
        &recs,
        Some("script_sha256"),
        ReportSource::Archive("a"),
    )
    .unwrap();
    assert_eq!(
        absent.rejected_factor.as_ref().map(|r| r.reason.as_str()),
        Some("is not set in any of the runs")
    );

    // 2. --factor script_sha256 when identical across all runs.
    for r in &mut recs {
        r.script_sha256 = Some("deadbeef".to_string());
    }
    let identical = comparison_from_records(
        tmp.path(),
        &recs,
        Some("script_sha256"),
        ReportSource::Archive("a"),
    )
    .unwrap();
    assert_eq!(
        identical
            .rejected_factor
            .as_ref()
            .map(|r| r.reason.as_str()),
        Some("has the same value in every run")
    );

    // 3. --factor on an outcome metric bails with clear message.
    let err = comparison_from_records(
        tmp.path(),
        &recs,
        Some("wall_seconds"),
        ReportSource::Archive("a"),
    )
    .unwrap_err();
    assert!(
        err.to_string().contains("measured outcome metric"),
        "{err:#}"
    );

    // 4. factor_rejection_reason: >3 unset jobs, 1 unset job, group of settings, all same, none set.
    let mk_rec = |id: &str, yaml: Option<&str>| {
        let mut r = recs[0].clone();
        r.job_id = id.to_string();
        r.config_snapshot_yaml = yaml.map(str::to_string);
        r
    };
    let with_val = Some(
        "version: \"2\"\nslurm:\n  partition: gpu\nservices:\n  app:\n    image: alpine:3.20\n    command: [\"true\"]\n",
    );
    let five_recs = vec![
        mk_rec("j1", None),
        mk_rec("j2", None),
        mk_rec("j3", None),
        mk_rec("j4", None),
        mk_rec("j5", with_val),
    ];
    assert_eq!(
        factor_rejection_reason(&five_recs, "slurm.partition", &[]),
        "is not set in jobs j1, j2, j3 and 1 more and has one value in the other runs"
    );
    assert_eq!(
        factor_rejection_reason(
            &[mk_rec("j1", None), mk_rec("j2", with_val)],
            "slurm.partition",
            &[]
        ),
        "is not set in job j1 and has one value in the other runs"
    );
    assert_eq!(
        factor_rejection_reason(
            &[mk_rec("j1", with_val), mk_rec("j2", with_val)],
            "slurm",
            &["slurm.gpus".to_string()]
        ),
        "is a group of settings; compare by one of its fields, such as slurm.gpus"
    );
    assert_eq!(
        factor_rejection_reason(&[mk_rec("j1", with_val)], "slurm.partition", &[]),
        "has the same value in every run"
    );
    assert_eq!(
        factor_rejection_reason(&[mk_rec("j1", None)], "slurm.missing", &[]),
        "is not set in any of the runs"
    );

    // 5. build_run_grouping: multiple experiments, alphabetic setting, numeric setting, fallback "all runs".
    let mut model = identical;
    let overlay = PhaseAlignedOverlay {
        anchor_label: "job_start".to_string(),
        available_anchors: Vec::new(),
        sampler_interval_seconds: 5,
        resample_interval_seconds: 5,
        grid_rel_s: Vec::new(),
        factor_levels: Vec::new(),
        runs: Vec::new(),
        group_means: Vec::new(),
        overlap_notes: Vec::new(),
        missing_anchor_job_ids: Vec::new(),
    };
    let sel = vec![true; model.runs.len()];
    // Single experiment, no differing setting -> "runs" / "all runs".
    let grp_all = build_run_grouping(&[], &model.runs, &model.run_inclusions, &sel, &overlay);
    assert_eq!(grp_all.label, "runs");
    assert_eq!(grp_all.levels, vec!["all runs"]);

    // Numeric setting -> "gpus=2", "gpus=4".
    // grouping_setting requires >=2 runs per level; build a 4-run archive model.
    let f3 = FixtureRun::new("88203");
    let f4 = FixtureRun::new("88204");
    write_tracked_job(tmp.path(), &f3);
    write_tracked_job(tmp.path(), &f4);
    let four_recs = vec![
        recs[0].clone(),
        recs[1].clone(),
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("88203")).unwrap(),
        crate::job::load_submission_record_from_archive_root(tmp.path(), Some("88204")).unwrap(),
    ];
    let four_model =
        comparison_from_records(tmp.path(), &four_recs, None, ReportSource::Archive("a")).unwrap();
    let four_sel = vec![true; four_model.runs.len()];
    let num_rows = [matrix_row(
        "resources",
        "slurm.gpus",
        &[Some("4"), Some("4"), Some("2"), Some("2")],
    )];
    let grp_num = build_run_grouping(
        &num_rows,
        &four_model.runs,
        &four_model.run_inclusions,
        &four_sel,
        &overlay,
    );
    assert_eq!(grp_num.label, "gpus");
    assert_eq!(grp_num.levels, vec!["gpus=2", "gpus=4"]);

    // Alphabetic setting -> bare level names.
    let alpha_rows = [matrix_row(
        "resources",
        "runtime.backend",
        &[
            Some("pyxis"),
            Some("pyxis"),
            Some("apptainer"),
            Some("apptainer"),
        ],
    )];
    let grp_alpha = build_run_grouping(
        &alpha_rows,
        &four_model.runs,
        &four_model.run_inclusions,
        &four_sel,
        &overlay,
    );
    assert_eq!(grp_alpha.levels, vec!["apptainer", "pyxis"]);

    // Multiple experiments -> "experiment".
    model.runs[0].display_name = "exp-alpha".to_string();
    model.runs[1].display_name = "exp-beta".to_string();
    let grp_exp = build_run_grouping(&[], &model.runs, &model.run_inclusions, &sel, &overlay);
    assert_eq!(grp_exp.label, "experiment");
    assert_eq!(grp_exp.levels, vec!["exp-alpha", "exp-beta"]);
}
