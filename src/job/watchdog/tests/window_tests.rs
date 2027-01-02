use std::collections::BTreeMap;

use crate::job::telemetry::{CollectorCoverage, CollectorCoverageScope};

use super::super::classify::{
    classify_resource_window, classify_resource_window_at, evaluation_window_start_unix,
    suppress_unsafe_idle_conclusion,
};
use super::super::*;
use super::*;

#[test]
fn gpu_classifier_distinguishes_idle_and_resident_idle() {
    let samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.5, Some(5.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(0.4, Some(5.0))),
    ]);
    let idle = classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
    assert_eq!(idle.status, WatchdogStatus::Warning);
    assert_eq!(idle.classification, WatchdogClassification::Idle);

    let resident = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.5, Some(60.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(0.4, Some(60.0))),
    ]);
    let resident = classify_resource_window(WatchdogResource::Gpu, &policy(), &resident, Some(60));
    assert_eq!(resident.status, WatchdogStatus::Warning);
    assert_eq!(
        resident.classification,
        WatchdogClassification::ResidentIdle
    );
}

#[test]
fn gpu_classifier_uses_compute_not_memory_bandwidth() {
    let samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.0, Some(1.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0))),
    ]);
    let observation =
        classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
    assert_eq!(observation.classification, WatchdogClassification::Idle);
    assert_eq!(observation.memory_resident_pct, Some(1.0));
}

#[test]
fn cpu_classifier_distinguishes_wrapper_and_high_memory() {
    let low_memory = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(1.0, Some(3.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(1.0, Some(3.0))),
    ]);
    let wrapper = classify_resource_window(WatchdogResource::Cpu, &policy(), &low_memory, Some(60));
    assert_eq!(wrapper.classification, WatchdogClassification::WrapperStuck);

    let high_memory = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(1.0, Some(70.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(1.0, Some(70.0))),
    ]);
    let io_wait =
        classify_resource_window(WatchdogResource::Cpu, &policy(), &high_memory, Some(60));
    assert_eq!(io_wait.classification, WatchdogClassification::IoWaitLike);
}

#[test]
fn classifier_waits_for_sustained_window() {
    let samples = BTreeMap::from([("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0)))]);
    let observation =
        classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
    assert_eq!(observation.status, WatchdogStatus::Pending);
    assert_eq!(
        observation.classification,
        WatchdogClassification::InsufficientWindow
    );
}

#[test]
fn degraded_multi_node_coverage_suppresses_idle_classification() {
    let samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.0, Some(1.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0))),
    ]);
    let raw = classify_resource_window(WatchdogResource::Gpu, &policy(), &samples, Some(60));
    assert_eq!(raw.classification, WatchdogClassification::Idle);
    let coverage = CollectorCoverage {
        scope: CollectorCoverageScope::BatchNode,
        expected_nodes: 4,
        observed_nodes: 1,
        degraded: true,
        currently_degraded: None,
        degraded_ticks: Some(1),
        reason: Some("fanout failed".into()),
    };

    let suppressed = suppress_unsafe_idle_conclusion(raw, &coverage, 4, None);

    assert_eq!(suppressed.status, WatchdogStatus::Unavailable);
    assert_eq!(
        suppressed.classification,
        WatchdogClassification::MissingComputeSignal
    );
    assert!(suppressed.message.contains("batch node only"));
    assert!(suppressed.message.contains("cannot support"));
}

#[test]
fn evaluation_window_starts_at_the_oldest_selected_sample() {
    let samples = (0..=IDLE_RUN_LAST_OFFSET_SECONDS)
        .step_by(10)
        .map(|offset| {
            (
                format!("2026-04-10T10:{:02}:{:02}Z", offset / 60, offset % 60),
                sample(0.0, None),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(
        evaluation_window_start_unix(&samples, 120, Some(10), None),
        Some(idle_run_start_unix() + 190)
    );
    assert_eq!(
        evaluation_window_start_unix(&BTreeMap::new(), 120, Some(10), None),
        None
    );
}

#[test]
fn uninterrupted_run_raises_the_idle_warning() {
    assert_idle_warning_stands(&classify_two_node_idle_gpu_run(IdleGpuRun::without_gaps()));
}

#[test]
fn coverage_gap_that_ended_before_the_window_no_longer_blocks_the_idle_warning() {
    assert_idle_warning_stands(&classify_two_node_idle_gpu_run(IdleGpuRun::with_gap_at(50)));
}

#[test]
fn gap_in_the_last_tick_before_the_window_does_not_block_the_idle_warning() {
    // The tick stamped at offset 180 is the last one before the window.
    // Its event lands as late as it can: one second before the samples of
    // the next tick, which open the window at offset 190.
    let run = IdleGpuRun {
        gap_event_delay_seconds: 9,
        ..IdleGpuRun::with_gap_at(180)
    };
    assert_idle_warning_stands(&classify_two_node_idle_gpu_run(run));
}

#[test]
fn gap_in_the_first_tick_of_the_window_blocks_the_idle_warning() {
    // The tick stamped at offset 190 opens the window; its event counts
    // even when it lands in the same second as the tick's samples.
    for gap_event_delay_seconds in [0, 1] {
        let run = IdleGpuRun {
            gap_event_delay_seconds,
            ..IdleGpuRun::with_gap_at(190)
        };
        assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(run));
    }
}

#[test]
fn coverage_gap_inside_the_window_still_blocks_the_idle_warning() {
    assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(IdleGpuRun::with_gap_at(
        250,
    )));
}

#[test]
fn gap_in_the_newest_tick_blocks_the_idle_warning_even_when_its_event_lands_late() {
    // The newest samples are stamped at offset 300. When node02 times
    // out, the tick's event lands more than one sampling interval (10 s)
    // after that timestamp.
    for gap_event_delay_seconds in [1, 12] {
        let run = IdleGpuRun {
            gap_event_delay_seconds,
            ..IdleGpuRun::with_gap_at(IDLE_RUN_LAST_OFFSET_SECONDS)
        };
        assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(run));
    }
}

#[test]
fn tick_without_samples_after_the_newest_sample_blocks_the_idle_warning() {
    // Every recorded sample is complete and idle, but the collector found
    // no telemetry at all on the tick after the newest sample, so the
    // samples no longer describe the allocation's current state.
    let run = IdleGpuRun {
        trailing_tick_without_samples: true,
        ..IdleGpuRun::without_gaps()
    };
    assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(run));
}

#[test]
fn runs_without_coverage_events_keep_the_run_wide_coverage_rule() {
    // Without per-tick events nothing says when the interruption
    // happened, so the sampler's sticky run-wide flag decides.
    let interrupted = IdleGpuRun {
        with_coverage_events: false,
        ..IdleGpuRun::with_gap_at(50)
    };
    assert_idle_warning_blocked(&classify_two_node_idle_gpu_run(interrupted));

    let uninterrupted = IdleGpuRun {
        with_coverage_events: false,
        ..IdleGpuRun::without_gaps()
    };
    assert_idle_warning_stands(&classify_two_node_idle_gpu_run(uninterrupted));
}

#[test]
fn live_watchdog_treats_stale_samples_as_insufficient_recent_data() {
    let samples = BTreeMap::from([
        ("2026-04-10T10:00:00Z".to_string(), sample(0.0, Some(1.0))),
        ("2026-04-10T10:01:00Z".to_string(), sample(0.0, Some(1.0))),
    ]);
    let newest = parse_scheduler_timestamp("2026-04-10T10:01:00Z").unwrap();

    // Fresh (30s old, <= max(3*60, 60) = 180s) -> warns normally.
    let fresh = classify_resource_window_at(
        WatchdogResource::Gpu,
        &policy(),
        &samples,
        Some(60),
        Some(newest + 30),
    );
    assert_eq!(fresh.status, WatchdogStatus::Warning);

    // Stale (300s old, > max(3*60, 60) = 180s) -> Pending / InsufficientWindow.
    let stale = classify_resource_window_at(
        WatchdogResource::Gpu,
        &policy(),
        &samples,
        Some(60),
        Some(newest + 300),
    );
    assert_eq!(stale.status, WatchdogStatus::Pending);
    assert_eq!(
        stale.classification,
        WatchdogClassification::InsufficientWindow
    );
    assert!(stale.message.contains("stale"), "{}", stale.message);
}
