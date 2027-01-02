use std::fs;

use super::super::coverage::integrate_coverage;
use super::super::{
    AllocationEvidence, TelemetryView, coverage_event_credited_seconds, credited_sample_pair,
    summarize_series,
};
use super::{
    TEN_MINUTE_STALL_SAMPLES, TEN_MINUTE_STALL_TICKS, complete_gpu_tick, coverage_tick,
    one_stalled_node_samples, sample_record, sampler_meta, write_sampler_interval, write_stall_run,
};
use crate::job::sampler_protocol::RecordedTelemetry;
use crate::job::telemetry::{CollectorCoverageScope, CoverageEvent};
use crate::job::{load_runtime_state_bounded, summarize_run_telemetry};

#[test]
fn a_ten_minute_sampler_stall_between_complete_ticks_counts_as_unobserved() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9150", 1_765_100_000);
    let job_root = tmpdir.path().join(".hpc-compose/9150");
    let metrics_dir = job_root.join("metrics");
    fs::create_dir_all(&metrics_dir).expect("metrics dir");
    fs::write(
        job_root.join("state.json"),
        serde_json::json!({
            "backend": "slurm",
            "job_status": "COMPLETED",
            "job_exit_code": 0,
            "services": [{
                "service_name": "app",
                "started_at": 1_765_100_000u64,
                "finished_at": 1_765_100_620u64,
                "completed_successfully": true
            }]
        })
        .to_string(),
    )
    .expect("state");
    // Complete ticks every 5 s, except that the sampler recorded nothing
    // between +10 s and +610 s.
    let coverage: String = [0u64, 5, 10, 610, 615, 620]
            .into_iter()
            .map(|offset| {
                format!(
                    "{{\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
                    1_765_100_000u64 + offset
                )
            })
            .collect();
    fs::write(metrics_dir.join("coverage.jsonl"), coverage).expect("coverage.jsonl");

    // Without sampler metadata nothing says how long a tick speaks for,
    // so the whole stretch stays with the tick before it.
    let without_interval = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(without_interval.wall_seconds, Some(620));
    assert_eq!(without_interval.observed_seconds, 620.0);
    assert_eq!(without_interval.uncovered_seconds, 0.0);
    assert_eq!(without_interval.coverage_ratio, Some(1.0));

    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({ "interval_seconds": 5, "collectors": [] }).to_string(),
    )
    .expect("meta.json");
    let summary = summarize_run_telemetry(&record).expect("summary");
    // Five ticks account for one interval each (25 s); the tick before
    // the hole accounts for 5 of its 600 s.
    assert_eq!(summary.observed_seconds, 25.0);
    assert_eq!(summary.uncovered_seconds, 595.0);
    assert_eq!(summary.coverage_ratio, Some(25.0 / 620.0));
    // Every tick was complete, but nobody observed the stalled stretch,
    // so the run's totals are lower bounds once the interval is known.
    assert_eq!(
        without_interval.allocation_evidence,
        Some(AllocationEvidence::Complete)
    );
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn a_ten_minute_stall_counts_one_interval_at_the_sample_before_it() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(
        tmpdir.path(),
        "9160",
        &TEN_MINUTE_STALL_SAMPLES,
        &TEN_MINUTE_STALL_TICKS,
        620,
    );
    write_sampler_interval(&record, 5);
    let summary = summarize_run_telemetry(&record).expect("summary");
    // Energy, pair by pair:
    //   [0, 5]      0.5 * (100 + 120) * 5 =  550 J
    //   [5, 10]     0.5 * (120 + 200) * 5 =  800 J
    //   [10, 610]   stalled: 200 W * 5 s  = 1000 J  (a trapezoid to the
    //               400 W sample would add 0.5 * 600 * 600 = 180 000 J)
    //   [610, 615]  0.5 * (400 + 300) * 5 = 1750 J
    //   [615, 620]  0.5 * (300 + 300) * 5 = 1500 J
    // 5600 J = 1.5556 Wh over 5 * 5 = 25 observed device-seconds: 224 W.
    assert_eq!(summary.gpu_energy_joules, Some(5600.0));
    assert_eq!(summary.gpu_energy_wh, Some(1.5556));
    assert_eq!(summary.gpu_power_mean_w, Some(224.0));
    assert_eq!(
        summary.gpu_energy_basis.as_deref(),
        Some("trapezoidal_power_draw_w_covered (1 physical GPU(s), 5 intervals, outage_excluded)")
    );
    // Idle: 5 s + 5 s before the stall, one interval for the idle sample
    // at +10 s (not the 600 s up to the next sample), none after it.
    assert_eq!(summary.idle_gpu_seconds, Some(15.0));
    assert_eq!(
        summary.idle_gpu_basis.as_deref(),
        Some(
            "observed_gpu_intervals (util <= 5%, per-device time-weighted across 1 GPU(s) and 5 intervals)"
        )
    );
    // Telemetry uptime: five ticks account for 5 s each.
    assert_eq!(summary.observed_seconds, 25.0);
    assert_eq!(summary.uncovered_seconds, 595.0);
    assert_eq!(summary.coverage_ratio, Some(25.0 / 620.0));
    // H1: GPU utilization weights the stalled stretch by one interval (5 s),
    // not the raw 600 s delta: (2*15 + 90*10) / 25 = 37.2%, p95 = 90.0%.
    let gpu_util = summary.gpu_util_pct.expect("gpu util");
    assert_eq!(gpu_util.mean, Some(37.2));
    assert_eq!(gpu_util.p95, Some(90.0));
}

#[test]
fn without_a_recorded_sampler_interval_a_long_sample_pair_is_integrated_whole() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(
        tmpdir.path(),
        "9161",
        &TEN_MINUTE_STALL_SAMPLES,
        &TEN_MINUTE_STALL_TICKS,
        620,
    );
    // No `meta.json`: nothing says how long a sample speaks for.
    let summary = summarize_run_telemetry(&record).expect("summary");
    // 550 + 800 + 0.5 * (200 + 400) * 600 + 1750 + 1500 = 184 600 J
    // = 51.2778 Wh over 620 device-seconds: 297.74 W.
    assert_eq!(summary.gpu_energy_joules, Some(184_600.0));
    assert_eq!(summary.gpu_energy_wh, Some(51.2778));
    assert_eq!(summary.gpu_power_mean_w, Some(297.74));
    assert_eq!(
        summary.gpu_energy_basis.as_deref(),
        Some("trapezoidal_power_draw_w_covered (1 physical GPU(s), 5 intervals)")
    );
    // The three idle samples hold for 5 + 5 + 600 s.
    assert_eq!(summary.idle_gpu_seconds, Some(610.0));
    assert_eq!(summary.observed_seconds, 620.0);
    assert_eq!(summary.uncovered_seconds, 0.0);
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::Complete)
    );
}

#[test]
fn a_sample_pair_exactly_two_intervals_apart_is_not_a_stall() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(
        tmpdir.path(),
        "9162",
        &[
            (0, "n0", "GPU-0", 2, 100.0),
            (5, "n0", "GPU-0", 2, 100.0),
            (15, "n0", "GPU-0", 90, 300.0),
            (20, "n0", "GPU-0", 90, 300.0),
        ],
        &[
            (0, 1, 1, false),
            (5, 1, 1, false),
            (15, 1, 1, false),
            (20, 1, 1, false),
        ],
        20,
    );
    write_sampler_interval(&record, 5);
    let summary = summarize_run_telemetry(&record).expect("summary");
    // [0, 5] 500 J; [5, 15] is 10 s = two intervals, still a trapezoid:
    // 0.5 * (100 + 300) * 10 = 2000 J (a stall would count 100 W * 5 s);
    // [15, 20] 1500 J. 4000 J over 20 device-seconds: 200 W.
    assert_eq!(summary.gpu_energy_joules, Some(4000.0));
    assert_eq!(summary.gpu_power_mean_w, Some(200.0));
    assert_eq!(
        summary.gpu_energy_basis.as_deref(),
        Some("trapezoidal_power_draw_w_covered (1 physical GPU(s), 3 intervals)")
    );
    // Idle samples at +0 s and +5 s hold for 5 s and the whole 10 s.
    assert_eq!(summary.idle_gpu_seconds, Some(15.0));
    assert_eq!(summary.observed_seconds, 20.0);
    assert_eq!(summary.uncovered_seconds, 0.0);
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::Complete)
    );
}

/// Two nodes with one GPU each, ticks every 5 s for a minute. `n0`

#[test]
fn a_stall_on_one_node_leaves_the_node_that_kept_reporting_untouched() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // Every tick claims both nodes, so only the spacing of the samples of
    // `n1` shows that it was not observed.
    let complete_ticks: Vec<_> = (0..=12u64).map(|step| (step * 5, 2, 2, false)).collect();
    let record = write_stall_run(
        tmpdir.path(),
        "9163",
        &one_stalled_node_samples(),
        &complete_ticks,
        60,
    );
    write_sampler_interval(&record, 5);
    let summary = summarize_run_telemetry(&record).expect("summary");
    // n0: 100 W over twelve 5 s pairs                      = 6000 J
    // n1: [0, 5]    0.5 * (200 + 200) * 5                  = 1000 J
    //     [5, 10]   0.5 * (200 + 240) * 5                  = 1100 J
    //     [10, 50]  stalled (40 s > 10 s): 240 W * 5 s     = 1200 J
    //               (a trapezoid would add 0.5 * 640 * 40 = 12 800 J)
    //     [50, 55]  2000 J, [55, 60] 2000 J
    // 13 300 J = 3.6944 Wh over 60 + 25 device-seconds: 156.47 W.
    assert_eq!(summary.gpu_energy_joules, Some(13_300.0));
    assert_eq!(summary.gpu_energy_wh, Some(3.6944));
    assert_eq!(summary.gpu_power_mean_w, Some(156.47));
    assert_eq!(
        summary.gpu_energy_basis.as_deref(),
        Some("trapezoidal_power_draw_w_covered (2 physical GPU(s), 17 intervals, outage_excluded)")
    );
    // n0 is never idle; n1 is idle for 5 + 5 s and one interval of the
    // stalled pair (not the 40 s up to its next sample).
    assert_eq!(summary.idle_gpu_seconds, Some(15.0));
    // The ticks themselves were regular and complete.
    assert_eq!(summary.observed_seconds, 60.0);
    assert_eq!(summary.uncovered_seconds, 0.0);
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound),
        "a device that went unobserved for a stretch makes the totals lower bounds"
    );
}

#[test]
fn a_stall_the_ticks_recorded_as_a_missing_node_stays_with_the_node_gap_rule() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    // The ticks from +15 s to +45 s say one of two nodes was missing:
    // the per-node gap rule drops the pair of `n1` around them whole, as
    // it did before the stall rule existed.
    let ticks: Vec<_> = (0..=12u64)
        .map(|step| {
            let missing = (3..=9).contains(&step);
            (step * 5, 2, if missing { 1 } else { 2 }, missing)
        })
        .collect();
    let record = write_stall_run(
        tmpdir.path(),
        "9164",
        &one_stalled_node_samples(),
        &ticks,
        60,
    );
    // n0 6000 J; n1 1000 + 1100 + 2000 + 2000 = 6100 J, nothing for
    // [10, 50]. 12 100 J over 60 + 20 device-seconds: 151.25 W.
    let without_interval = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(without_interval.gpu_energy_joules, Some(12_100.0));
    assert_eq!(without_interval.gpu_power_mean_w, Some(151.25));
    assert_eq!(without_interval.idle_gpu_seconds, Some(10.0));

    write_sampler_interval(&record, 5);
    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(summary.gpu_energy_joules, Some(12_100.0));
    assert_eq!(summary.gpu_power_mean_w, Some(151.25));
    assert_eq!(summary.idle_gpu_seconds, Some(10.0));
    // Seven ticks observed half the allocation for 5 s each.
    assert_eq!(summary.observed_seconds, 42.5);
    assert_eq!(summary.uncovered_seconds, 17.5);
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn a_stalled_run_is_a_lower_bound_and_its_phase_is_not_fully_observed() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = write_stall_run(
        tmpdir.path(),
        "9165",
        &TEN_MINUTE_STALL_SAMPLES,
        &TEN_MINUTE_STALL_TICKS,
        620,
    );
    write_sampler_interval(&record, 5);
    let summary = summarize_run_telemetry(&record).expect("summary");
    assert_eq!(
        summary.allocation_evidence,
        Some(AllocationEvidence::LowerBound)
    );

    let runtime_state = load_runtime_state_bounded(&record, None);
    let report = crate::job::phases::build_phase_telemetry_report_bounded(
        &record,
        runtime_state.as_ref(),
        None,
        (None, None),
        Some(&summary),
        None,
        false,
    )
    .expect("phase report");
    // The phase that spans the stall observed 25 of its 620 s, exactly
    // what the run summary reports, and its energy and idle time add up
    // to the run totals.
    let stalled_phase = report
        .phases
        .iter()
        .find(|phase| {
            phase.start_unix.is_some_and(|start| start <= 1_765_100_010)
                && phase.end_unix.is_some_and(|end| end >= 1_765_100_610)
        })
        .expect("a phase spans the stall");
    assert_eq!(stalled_phase.duration_seconds, 620.0);
    assert_eq!(stalled_phase.observed_seconds, 25.0);
    assert_eq!(stalled_phase.uncovered_seconds, 595.0);
    assert_eq!(stalled_phase.coverage_ratio, Some(25.0 / 620.0));
    assert!(stalled_phase.degraded_coverage);
    assert_eq!(stalled_phase.gpu_energy_joules, Some(5600.0));
    assert_eq!(stalled_phase.idle_gpu_seconds, Some(15.0));
    assert!(report.conservation.conserved_within_tolerance);
    assert_eq!(report.conservation.idle_gpu_residual_seconds, Some(0.0));
    assert_eq!(
        report.conservation.partial_coverage_residual_gpu_energy_wh,
        Some(0.0)
    );
}

#[test]
fn regular_ticks_integrate_identically_with_and_without_a_sampler_interval() {
    // A full tick, a half-observed tick, an outage tick and jitter of up
    // to two intervals: no stretch is longer than two intervals.
    let mut events = Vec::new();
    for (offset, observed, degraded) in [
        (0u64, 2u32, false),
        (5, 2, false),
        (10, 1, true),
        (15, 0, true),
        (20, 2, false),
        (30, 2, false),
        (37, 2, false),
        (40, 2, false),
    ] {
        events.push(CoverageEvent {
            ts: 1_765_100_000 + offset,
            ..coverage_tick(
                "gpu",
                CollectorCoverageScope::Allocation,
                2,
                observed,
                degraded,
            )
        });
    }
    let mut samples = RecordedTelemetry {
        coverage_events: events,
        meta: Some(sampler_meta(5)),
        ..RecordedTelemetry::default()
    };
    let with_interval = integrate_coverage(&TelemetryView::new(&samples, None), &[], &[], Some(45));
    samples.meta = None;
    let without_interval =
        integrate_coverage(&TelemetryView::new(&samples, None), &[], &[], Some(45));
    assert_eq!(
        (with_interval.0.to_bits(), with_interval.1.to_bits()),
        (without_interval.0.to_bits(), without_interval.1.to_bits())
    );
    // 5 + 5 + 2.5 + 0 + 10 + 7 + 3 observed; 2.5 + 5 uncovered, plus the
    // 5 s of wall time after the last tick.
    assert_eq!((with_interval.0, with_interval.1), (32.5, 12.5));
}

#[test]
fn a_stalled_stretch_is_credited_one_interval_at_the_fraction_of_its_tick() {
    assert_eq!(coverage_event_credited_seconds(5, Some(5)), 5);
    assert_eq!(coverage_event_credited_seconds(10, Some(5)), 10);
    assert_eq!(coverage_event_credited_seconds(11, Some(5)), 5);
    assert_eq!(coverage_event_credited_seconds(600, Some(5)), 5);
    assert_eq!(coverage_event_credited_seconds(600, None), 600);
    assert_eq!(coverage_event_credited_seconds(600, Some(0)), 600);
    // The same threshold for a pair of device samples: where the earlier
    // sample stops counting, and whether the pair is a stalled stretch.
    assert_eq!(credited_sample_pair(100, 110, Some(5)), (110, false));
    assert_eq!(credited_sample_pair(100, 111, Some(5)), (105, true));
    assert_eq!(credited_sample_pair(100, 700, Some(5)), (105, true));
    assert_eq!(credited_sample_pair(100, 700, None), (700, false));
    assert_eq!(credited_sample_pair(100, 100, Some(5)), (100, false));

    // A half-observed tick before a stall: half of one interval observed,
    // the other half and the whole rest of the stretch not.
    let events = vec![
        CoverageEvent {
            ts: 1_765_100_000,
            ..coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 1, true)
        },
        complete_gpu_tick(1_765_100_100),
        complete_gpu_tick(1_765_100_105),
    ];
    let samples = RecordedTelemetry {
        coverage_events: events,
        meta: Some(sampler_meta(5)),
        ..RecordedTelemetry::default()
    };
    let integrated = integrate_coverage(&TelemetryView::new(&samples, None), &[], &[], None);
    assert_eq!((integrated.0, integrated.1), (7.5, 97.5));
}

#[test]
fn windowed_utilization_without_a_sampled_interval_in_the_window_is_withheld() {
    // Readings at 0 s and 5 s, then a gap until 100 s: a window over the
    // gap that ends on the 100 s reading saw no sampled interval.
    let series = [(0, 80.0), (5, 80.0), (100, 50.0), (105, 50.0)];
    assert_eq!(summarize_series(&series, Some(5), Some((20, 100))), None);
    // The whole run and a window with sampled intervals keep their values.
    assert!(summarize_series(&series, Some(5), None).is_some());
    let around = summarize_series(&series, Some(5), Some((0, 5))).expect("sampled window");
    assert_eq!(around.mean, Some(80.0));
}
