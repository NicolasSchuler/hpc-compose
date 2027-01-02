use super::*;

#[test]
fn collector_coverage_distinguishes_complete_fallback_unavailable_and_legacy() {
    let complete = CollectorCoverage {
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: 4,
        observed_nodes: 4,
        degraded: false,
        currently_degraded: None,
        degraded_ticks: None,
        reason: None,
    };
    assert!(complete.supports_allocation_conclusions(4));
    assert_eq!(complete.warning("gpu"), None);

    let fallback = CollectorCoverage {
        scope: CollectorCoverageScope::BatchNode,
        expected_nodes: 4,
        observed_nodes: 1,
        degraded: true,
        currently_degraded: None,
        degraded_ticks: Some(1),
        reason: Some("multi-node GPU fanout failed through srun".into()),
    };
    assert!(!fallback.supports_allocation_conclusions(4));
    assert_eq!(
        fallback.warning("gpu").as_deref(),
        Some("TELEMETRY DEGRADED: GPU covers batch node only (1/4)")
    );

    let unavailable = CollectorCoverage {
        scope: CollectorCoverageScope::Unknown,
        expected_nodes: 4,
        observed_nodes: 0,
        degraded: true,
        currently_degraded: None,
        degraded_ticks: Some(1),
        reason: Some("nvidia-smi unavailable".into()),
    };
    assert_eq!(
        unavailable.warning("gpu").as_deref(),
        Some("TELEMETRY DEGRADED: GPU telemetry is unavailable (0/4)")
    );

    let unknown_scope = CollectorCoverage {
        scope: CollectorCoverageScope::Unknown,
        expected_nodes: 4,
        observed_nodes: 2,
        degraded: true,
        currently_degraded: None,
        degraded_ticks: None,
        reason: None,
    };
    assert_eq!(
        unknown_scope.warning("gpu").as_deref(),
        Some("TELEMETRY DEGRADED: GPU node scope is unknown (2/4)")
    );

    let sticky_degraded = CollectorCoverage {
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: 2,
        observed_nodes: 2,
        degraded: true,
        currently_degraded: None,
        degraded_ticks: Some(1),
        reason: Some("sampler_timeout".into()),
    };
    // No per-tick events (legacy run): the run-wide flag cannot tell
    // whether the collector recovered, so the wording says "during the run".
    assert_eq!(
        sticky_degraded.warning("cpu").as_deref(),
        Some("TELEMETRY DEGRADED: CPU telemetry was interrupted during the run (2/2)")
    );
    assert_eq!(
        sticky_degraded.live_warning("cpu"),
        sticky_degraded.warning("cpu")
    );
    for warning in [
        fallback.warning("gpu"),
        unavailable.warning("gpu"),
        unknown_scope.warning("gpu"),
        sticky_degraded.warning("cpu"),
    ] {
        let warning = warning.expect("warning");
        assert!(
            !warning.to_ascii_lowercase().contains("coverage"),
            "user-facing warnings name telemetry, not coverage: {warning}"
        );
    }

    let legacy: CollectorStatus = serde_json::from_str(
        r#"{"name":"gpu","enabled":true,"available":true,"note":null,"last_sampled_at":"2026-04-05T10:00:00Z"}"#,
    )
    .expect("legacy collector metadata");
    assert!(legacy.coverage.is_none());
    let synthesized = effective_collector_coverage(&[legacy], "gpu", 4);
    assert_eq!(synthesized.scope, CollectorCoverageScope::Unknown);
    assert!(synthesized.degraded);
    assert!(!synthesized.supports_allocation_conclusions(4));
}

#[test]
fn collector_coverage_summaries_are_deterministic() {
    let status = |name: &str, enabled: bool| CollectorStatus {
        name: name.to_string(),
        enabled,
        available: true,
        note: None,
        last_sampled_at: None,
        coverage: Some(CollectorCoverage {
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 4,
            observed_nodes: 1,
            degraded: true,
            currently_degraded: None,
            degraded_ticks: Some(1),
            reason: None,
        }),
    };

    let summaries = collector_coverage_summaries(
        &[
            status("gpu", true),
            status("cpu", true),
            status("gpu", false),
        ],
        4,
    );

    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.collector.as_str())
            .collect::<Vec<_>>(),
        vec!["cpu", "gpu"]
    );
}

fn two_node_coverage_event(
    ts: u64,
    collector: &str,
    observed_nodes: u32,
    degraded: bool,
) -> CoverageEvent {
    CoverageEvent {
        ts,
        collector: collector.to_string(),
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: 2,
        observed_nodes,
        degraded,
        reason: degraded.then(|| "sampler_timeout".to_string()),
    }
}

fn two_node_collector(name: &str) -> CollectorStatus {
    CollectorStatus {
        name: name.to_string(),
        enabled: true,
        available: true,
        note: None,
        last_sampled_at: None,
        coverage: Some(CollectorCoverage {
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            currently_degraded: None,
            degraded_ticks: None,
            reason: None,
        }),
    }
}

fn reconciled_coverage(name: &str, events: &[CoverageEvent]) -> CollectorCoverage {
    let mut collectors = vec![two_node_collector(name)];
    reconcile_coverage_with_events(&mut collectors, events);
    collectors
        .remove(0)
        .coverage
        .expect("reconciled collector keeps its coverage")
}

#[test]
fn coverage_event_is_incomplete_flags_missing_or_unscoped_nodes() {
    let complete = two_node_coverage_event(100, "cpu", 2, false);
    assert!(!coverage_event_is_incomplete(&complete));
    assert!(coverage_event_is_incomplete(&two_node_coverage_event(
        100, "cpu", 2, true
    )));
    assert!(coverage_event_is_incomplete(&two_node_coverage_event(
        100, "cpu", 1, false
    )));
    assert!(coverage_event_is_incomplete(&two_node_coverage_event(
        100, "cpu", 0, false
    )));
    let unscoped = CoverageEvent {
        scope: CollectorCoverageScope::Unknown,
        ..complete.clone()
    };
    assert!(coverage_event_is_incomplete(&unscoped));
    let single_node_unscoped = CoverageEvent {
        scope: CollectorCoverageScope::Unknown,
        expected_nodes: 1,
        observed_nodes: 1,
        ..complete
    };
    assert!(!coverage_event_is_incomplete(&single_node_unscoped));
}

#[test]
fn currently_degraded_needs_three_clean_ticks_while_degraded_stays_sticky() {
    let mut events = vec![
        two_node_coverage_event(100, "cpu", 1, true),
        two_node_coverage_event(110, "cpu", 2, false),
        two_node_coverage_event(120, "cpu", 2, false),
    ];
    let after_two_clean_ticks = reconciled_coverage("cpu", &events);
    assert!(after_two_clean_ticks.degraded);
    assert_eq!(after_two_clean_ticks.degraded_ticks, Some(1));
    assert_eq!(after_two_clean_ticks.currently_degraded, Some(true));
    assert!(after_two_clean_ticks.is_currently_degraded());

    events.push(two_node_coverage_event(130, "cpu", 2, false));
    let after_three_clean_ticks = reconciled_coverage("cpu", &events);
    assert!(
        after_three_clean_ticks.degraded,
        "run-wide degradation stays sticky after recovery"
    );
    assert_eq!(after_three_clean_ticks.degraded_ticks, Some(1));
    assert_eq!(
        after_three_clean_ticks.reason.as_deref(),
        Some("sampler_timeout")
    );
    assert_eq!(after_three_clean_ticks.currently_degraded, Some(false));
    assert!(!after_three_clean_ticks.is_currently_degraded());

    events.push(two_node_coverage_event(140, "cpu", 1, false));
    let after_unflagged_partial_tick = reconciled_coverage("cpu", &events);
    assert_eq!(
        after_unflagged_partial_tick.currently_degraded,
        Some(true),
        "a tick that misses a node counts as incomplete even without the degraded flag"
    );
}

#[test]
fn currently_degraded_is_false_when_every_tick_was_complete() {
    let events = vec![
        two_node_coverage_event(100, "cpu", 2, false),
        two_node_coverage_event(110, "cpu", 2, false),
    ];
    let coverage = reconciled_coverage("cpu", &events);
    assert!(!coverage.degraded);
    assert_eq!(coverage.degraded_ticks, None);
    assert_eq!(coverage.currently_degraded, Some(false));

    let mut without_coverage = two_node_collector("cpu");
    without_coverage.coverage = None;
    let mut collectors = vec![without_coverage];
    reconcile_coverage_with_events(&mut collectors, &events);
    assert_eq!(
        collectors[0].coverage, None,
        "clean ticks do not invent coverage for collectors without metadata"
    );
}

#[test]
fn reconcile_creates_coverage_with_current_state_for_collectors_without_metadata() {
    let mut without_coverage = two_node_collector("gpu");
    without_coverage.coverage = None;
    let mut collectors = vec![without_coverage];
    reconcile_coverage_with_events(
        &mut collectors,
        &[
            two_node_coverage_event(100, "gpu", 0, true),
            two_node_coverage_event(110, "gpu", 2, false),
        ],
    );
    let coverage = collectors[0].coverage.as_ref().expect("created coverage");
    assert_eq!(coverage.scope, CollectorCoverageScope::Unknown);
    assert!(coverage.degraded);
    assert_eq!(coverage.degraded_ticks, Some(1));
    assert_eq!(coverage.reason.as_deref(), Some("sampler_timeout"));
    assert_eq!(coverage.currently_degraded, Some(true));
}

#[test]
fn currently_degraded_falls_back_to_degraded_without_coverage_events() {
    let other_collector_only = [two_node_coverage_event(100, "gpu", 1, true)];
    for events in [&[][..], &other_collector_only[..]] {
        let clean = reconciled_coverage("cpu", events);
        assert_eq!(clean.currently_degraded, None);
        assert!(!clean.is_currently_degraded());
    }

    let mut legacy_degraded = two_node_collector("cpu");
    if let Some(coverage) = legacy_degraded.coverage.as_mut() {
        coverage.degraded = true;
    }
    let mut collectors = vec![legacy_degraded];
    reconcile_coverage_with_events(&mut collectors, &[]);
    let coverage = collectors[0].coverage.as_ref().expect("coverage");
    assert_eq!(coverage.currently_degraded, None);
    assert!(coverage.is_currently_degraded());
}

#[test]
fn live_warning_clears_after_recovery_while_warning_reports_the_earlier_gap() {
    let mut events = vec![
        two_node_coverage_event(100, "cpu", 1, true),
        two_node_coverage_event(110, "cpu", 2, false),
        two_node_coverage_event(120, "cpu", 2, false),
    ];
    let still_recovering = reconciled_coverage("cpu", &events);
    assert_eq!(
        still_recovering.live_warning("cpu").as_deref(),
        Some("TELEMETRY DEGRADED: CPU telemetry was interrupted in the latest samples (2/2)")
    );

    events.push(two_node_coverage_event(130, "cpu", 2, false));
    let recovered = reconciled_coverage("cpu", &events);
    assert_eq!(recovered.live_warning("cpu"), None);
    assert_eq!(
        recovered.warning("cpu").as_deref(),
        Some("TELEMETRY GAPS: CPU telemetry was interrupted earlier (2/2 nodes reporting)")
    );
    assert_eq!(
        recovered.confidence_note("cpu").as_deref(),
        Some(
            "TELEMETRY GAPS: CPU telemetry was interrupted earlier (2/2 nodes reporting): sampler_timeout"
        )
    );

    let batch_node_only = CollectorCoverage {
        scope: CollectorCoverageScope::BatchNode,
        expected_nodes: 4,
        observed_nodes: 1,
        degraded: true,
        currently_degraded: Some(false),
        degraded_ticks: Some(1),
        reason: None,
    };
    assert_eq!(
        batch_node_only.live_warning("gpu").as_deref(),
        Some("TELEMETRY DEGRADED: GPU covers batch node only (1/4)")
    );
}

#[test]
fn coverage_complete_since_ignores_earlier_ticks_and_has_no_upper_bound() {
    let mut events = vec![
        two_node_coverage_event(100, "gpu", 1, true),
        two_node_coverage_event(110, "gpu", 2, false),
        two_node_coverage_event(115, "cpu", 0, true),
        two_node_coverage_event(120, "gpu", 2, false),
    ];
    assert_eq!(
        coverage_complete_since(&events, "gpu", 101, 2),
        Some(true),
        "the gap at 100 ended before the start"
    );
    assert_eq!(
        coverage_complete_since(&events, "gpu", 100, 2),
        Some(false),
        "the start is inclusive"
    );
    assert_eq!(coverage_complete_since(&events, "gpu", 121, 2), None);
    assert_eq!(coverage_complete_since(&events, "cpu", 101, 2), Some(false));
    assert_eq!(coverage_complete_since(&events, "mem", 0, 2), None);

    // A later incomplete tick always counts, however late its event lands.
    events.push(two_node_coverage_event(100_000, "gpu", 1, false));
    assert_eq!(coverage_complete_since(&events, "gpu", 101, 2), Some(false));
}

#[test]
fn coverage_complete_since_requires_the_expected_allocation_size() {
    // The sampler believed in a two-node allocation and saw both nodes.
    let events = [two_node_coverage_event(100, "gpu", 2, false)];
    assert_eq!(coverage_complete_since(&events, "gpu", 100, 2), Some(true));
    assert_eq!(coverage_complete_since(&events, "gpu", 100, 1), Some(true));
    assert_eq!(
        coverage_complete_since(&events, "gpu", 100, 4),
        Some(false),
        "two observed nodes cannot speak for a four-node allocation"
    );
}

#[test]
fn unflagged_partial_and_batch_node_ticks_and_spec_expected_nodes_update_current_degradation() {
    let multi_batch = CoverageEvent {
        ts: 100,
        collector: "gpu".into(),
        scope: CollectorCoverageScope::BatchNode,
        expected_nodes: 2,
        observed_nodes: 2,
        degraded: false,
        reason: None,
    };
    assert!(coverage_event_is_incomplete(&multi_batch));

    // Unflagged partial tick must increment degraded_ticks and set sticky degraded.
    let unflagged_partial = vec![two_node_coverage_event(100, "gpu", 1, false)];
    let reconciled = reconciled_coverage("gpu", &unflagged_partial);
    assert!(reconciled.degraded);
    assert_eq!(reconciled.degraded_ticks, Some(1));
    assert_eq!(reconciled.currently_degraded, Some(true));
    assert!(reconciled.is_incomplete_now());

    // Spec expecting more nodes than observed flips currently_degraded to Some(true).
    let mut collector = two_node_collector("gpu");
    if let Some(cov) = collector.coverage.as_mut() {
        cov.expected_nodes = 1;
        cov.observed_nodes = 1;
        cov.currently_degraded = Some(false);
    }
    let eff = effective_collector_coverage(&[collector], "gpu", 4);
    assert!(eff.degraded);
    assert_eq!(eff.currently_degraded, Some(true));
    assert!(eff.is_incomplete_now());
}

#[test]
fn coverage_complete_in_range_ignores_events_outside_bounds() {
    let events = vec![
        two_node_coverage_event(90, "gpu", 1, true),
        two_node_coverage_event(100, "gpu", 2, false),
        two_node_coverage_event(120, "gpu", 2, false),
        two_node_coverage_event(150, "gpu", 1, true),
    ];
    // Late teardown degradation at ts=150 does not invalidate [100, 120].
    assert_eq!(
        coverage_complete_in_range(&events, "gpu", 100, 120, 2),
        Some(true)
    );
    // Degradation inside [100, 150] returns Some(false).
    assert_eq!(
        coverage_complete_in_range(&events, "gpu", 100, 150, 2),
        Some(false)
    );
    // Range with no events returns None.
    assert_eq!(
        coverage_complete_in_range(&events, "gpu", 125, 145, 2),
        None
    );
}

#[test]
fn visit_telemetry_jsonl_bounded_enforces_symlinks_boundaries_and_caps() {
    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct Row {
        n: u64,
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let root = tmp.path().join("archive");
    let outside = tmp.path().join("outside");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    let file = root.join("rows.jsonl");
    let content = "{\"n\":1}\nnot-json\n{\"n\":2}\n{\"n\":3}\n";
    std::fs::write(&file, content).unwrap();

    // Full bounded read counts visited rows, skips malformed lines, and records telemetry_io.
    let _ = telemetry_io::take();
    let mut seen = Vec::new();
    let res = visit_telemetry_jsonl_bounded::<Row, _>(
        &file,
        Some(&root),
        MAX_BOUNDED_TELEMETRY_BYTES,
        MAX_BOUNDED_TELEMETRY_LINES,
        |row| seen.push(row.n),
    );
    assert_eq!(res, Some((3, 1, false)));
    assert_eq!(seen, vec![1, 2, 3]);
    let reads = telemetry_io::take();
    assert_eq!(reads.opened, vec![file.clone()]);
    assert_eq!(reads.bytes, content.len());

    // Line cap stops cleanly and marks truncated.
    let mut capped_lines = Vec::new();
    let res = visit_telemetry_jsonl_bounded::<Row, _>(&file, Some(&root), 4096, 2, |row| {
        capped_lines.push(row.n)
    });
    assert_eq!(res, Some((1, 1, true)));
    assert_eq!(capped_lines, vec![1]);

    // Byte cap drops torn trailing line and marks truncated.
    let mut capped_bytes = Vec::new();
    let res = visit_telemetry_jsonl_bounded::<Row, _>(&file, Some(&root), 12, 100, |row| {
        capped_bytes.push(row.n)
    });
    assert_eq!(res, Some((1, 0, true)));
    assert_eq!(capped_bytes, vec![1]);

    // Rejects directories and outside-archive files.
    assert_eq!(
        visit_telemetry_jsonl_bounded::<Row, _>(&root, None, 4096, 100, |_| {}),
        None
    );
    let ext = outside.join("ext.jsonl");
    std::fs::write(&ext, "{\"n\":9}\n").unwrap();
    assert_eq!(
        visit_telemetry_jsonl_bounded::<Row, _>(&ext, Some(&root), 4096, 100, |_| {}),
        None
    );

    // Rejects symlinks even in live mode (`archive_boundary == None`).
    #[cfg(unix)]
    {
        let link = root.join("link.jsonl");
        std::os::unix::fs::symlink(&file, &link).unwrap();
        assert_eq!(
            visit_telemetry_jsonl_bounded::<Row, _>(&link, None, 4096, 100, |_| {}),
            None
        );
        assert_eq!(
            visit_telemetry_jsonl_bounded::<Row, _>(&link, Some(&root), 4096, 100, |_| {}),
            None
        );
    }
}

#[test]
fn parse_telemetry_jsonl_bytes_skips_malformed_and_invalid_utf8_lines() {
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Row {
        n: u32,
    }
    let mut payload = b"{\"n\":1}\nnot-json\n\n".to_vec();
    payload.extend_from_slice(&[0xff, 0xfe, b'\n']);
    payload.extend_from_slice(b"{\"n\":2}");
    let (rows, skipped) = parse_telemetry_jsonl_bytes::<Row>(&payload);
    assert_eq!(rows, vec![Row { n: 1 }, Row { n: 2 }]);
    assert_eq!(skipped, 2);
}
