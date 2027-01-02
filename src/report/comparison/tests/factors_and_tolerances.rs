use std::fs;
use std::path::Path;

use crate::job::{
    AllocationEvidence, JobMatrixReport, SubmissionRecord,
    load_submission_records_from_archive_root,
};

use super::super::super::series::ReportSource;
use super::super::super::test_fixtures::{FixtureRun, write_tracked_job};
use super::super::experiments::{analyze_selection, relabel_matrix_archive_root_paths};
use super::super::factors::{
    InclusionFacts, classify_matrix_row, default_exclusion_reasons, measurement_within_tolerance,
    plain_field_label, row_difference, sort_factor_levels, summarize_included_values,
    uptime_spread_within_tolerance,
};
use super::super::model::{
    AggregateSummaryKind, CollectorMeasurementEvidence, FactorRole, IntervalKind,
    OverlayMetricKind, RunMeasurementEvidence, VerdictId, VerdictStatus,
};
use super::super::{
    comparison_from_records, load_comparison_model_from_archive, reject_duplicate_job_ids,
};
use super::{
    TP, analyze, clean_evidence, collector, level_run, matrix_row, rewrite_as_two_node_run,
    separated, two_candidates,
};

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
fn runtime_backend_and_script_consequences_do_not_confound_verdict() {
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
fn sampling_interval_mismatch_withholds_integrated_telemetry_but_keeps_wall_time() {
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
