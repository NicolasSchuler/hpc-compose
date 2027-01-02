use std::fs;

use crate::time_util::utc_date_and_clock;

use super::super::super::series::ReportSource;
use super::super::super::test_fixtures::{FIXTURE_T0, FixtureRun, write_tracked_job};
use super::super::experiments::{
    attach_experiment_groups, build_run_grouping, experiment_slug, grouping_setting,
};
use super::super::factors::{
    FactorGroups, factor_consequence_note, factor_rejection_reason, plain_field_label,
};
use super::super::model::{
    AlignedOverlayRun, CROWDED_RUN_COUNT, ExperimentGroup, OverlapNote, OverlayMetricKind,
    PhaseAlignedOverlay,
};
use super::super::overlay::{
    SharedPhase, build_phase_aligned_overlay, default_anchor, mean_trace, overlap_notes,
    resolve_anchor_unix,
};
use super::super::stats::{build_phase_deltas, summarize_phase_driver};
use super::super::{comparison_from_records, load_comparison_model_from_archive};
use super::{TP, analyze, few, level_run, matrix_row, separated, write_named_runs};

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
fn long_overlay_preserves_every_observation_span_and_explicit_breaks() {
    use crate::insight::run_telemetry::{RunTelemetryInput, derive_run_telemetry};
    use crate::job::GpuDeviceSampleRow;

    let tmp = tempfile::tempdir().unwrap();
    write_tracked_job(tmp.path(), &FixtureRun::new("93999"));
    let mut run = super::super::super::series::load_single_run_model_from_archive_with_options(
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
        let mut run = super::super::super::series::load_single_run_model_from_archive_with_options(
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
    let mut m1 = super::super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93001"),
        "bundle",
        false,
    )
    .unwrap();
    let mut m2 = super::super::super::series::load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("93002"),
        "bundle",
        false,
    )
    .unwrap();

    // Secondary track band with same name must not match `phase:eval`.
    m2.phase_bands.retain(|b| b.name != "eval");
    m2.phase_bands
        .push(super::super::super::series::ReportPhaseBand {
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
    let m3 = super::super::super::series::load_single_run_model_from_archive_with_options(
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
    let mut run = super::super::super::series::load_single_run_model_from_archive_with_options(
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
fn teardown_only_anchor_falls_back_to_job_start_and_ci_legend_reflects_group_sizes() {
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
fn phase_deltas_identify_which_phase_drove_wall_time_change() {
    let tmp = tempfile::tempdir().unwrap();
    for (id, tp) in [("98201", "apptainer"), ("98202", "pyxis")] {
        let mut run = FixtureRun::new(id);
        run.tp_size = tp.to_string();
        write_tracked_job(tmp.path(), &run);
    }
    let load = |id: &str| {
        super::super::super::series::load_single_run_model_from_archive_with_options(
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
