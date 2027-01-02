use super::super::rollup::{classify_allocation_evidence, resolve_attempt_disclosure};
use super::super::{AllocationEvidence, all_services_ready_at, readiness_never_completed};
use super::{coverage_tick, gpu_rows_on, sample_record, unnamed_gpu_rows};
use crate::job::runtime_state::ServiceRuntimeStateFile;
use crate::job::telemetry::CollectorCoverageScope;

#[test]
fn allocation_evidence_is_complete_when_every_node_reported_every_tick() {
    let events = vec![
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
    ];
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1"]), None, false),
        Some(AllocationEvidence::Complete)
    );
}

#[test]
fn allocation_evidence_is_a_lower_bound_when_some_ticks_missed_a_node() {
    let events = vec![
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 1, true),
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
    ];
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1"]), None, false),
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn allocation_evidence_is_partial_when_the_allocation_was_never_fully_observed() {
    let batch_node_only =
        vec![coverage_tick("gpu", CollectorCoverageScope::BatchNode, 2, 1, true); 3];
    assert_eq!(
        classify_allocation_evidence(&batch_node_only, &gpu_rows_on(&["n0"]), None, false),
        Some(AllocationEvidence::PartialNodeScope)
    );

    let complete_ticks = vec![coverage_tick(
        "gpu",
        CollectorCoverageScope::Allocation,
        2,
        2,
        false,
    )];
    assert_eq!(
        classify_allocation_evidence(&complete_ticks, &gpu_rows_on(&["n0", "n0"]), None, false),
        Some(AllocationEvidence::PartialNodeScope),
        "GPU rows from one of two nodes cannot support allocation-wide totals"
    );
}

#[test]
fn single_node_allocation_with_a_gap_is_a_lower_bound() {
    let events = vec![
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false),
        coverage_tick("gpu", CollectorCoverageScope::Unknown, 1, 0, true),
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false),
    ];
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0"]), None, false),
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn healthy_single_node_allocation_is_complete() {
    // What the sampler writes for a healthy single-node tick.
    let events = vec![coverage_tick("gpu", CollectorCoverageScope::Allocation, 1, 1, false); 3];
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0"]), None, false),
        Some(AllocationEvidence::Complete)
    );
    // Rows of older samplers carry no node name; they are still one node.
    assert_eq!(
        classify_allocation_evidence(&events, &unnamed_gpu_rows(2), None, false),
        Some(AllocationEvidence::Complete)
    );
}

#[test]
fn single_node_allocation_that_was_never_observed_is_partial() {
    // What the sampler writes on every tick of an unavailable collector.
    let never_observed = vec![coverage_tick("gpu", CollectorCoverageScope::Unknown, 1, 0, true); 3];
    assert_eq!(
        classify_allocation_evidence(&never_observed, &[], None, false),
        Some(AllocationEvidence::PartialNodeScope),
        "a node that never reported cannot support even a lower bound"
    );
}

#[test]
fn gpu_rows_naming_more_nodes_than_expected_are_not_partial() {
    let events = vec![coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false); 2];
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1", "n2"]), None, false),
        Some(AllocationEvidence::Complete)
    );
}

#[test]
fn unnamed_gpu_rows_never_make_up_for_a_missing_node() {
    let events = vec![coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false); 2];
    let mut named_and_unnamed = gpu_rows_on(&["n0"]);
    named_and_unnamed.extend(unnamed_gpu_rows(1));
    assert_eq!(
        classify_allocation_evidence(&events, &named_and_unnamed, None, false),
        Some(AllocationEvidence::PartialNodeScope),
        "rows from n0 plus unnamed rows name one node of two"
    );

    let mut both_named_and_unnamed = gpu_rows_on(&["n0", "n1"]);
    both_named_and_unnamed.extend(unnamed_gpu_rows(1));
    assert_eq!(
        classify_allocation_evidence(&events, &both_named_and_unnamed, None, false),
        Some(AllocationEvidence::Complete)
    );

    assert_eq!(
        classify_allocation_evidence(&events, &unnamed_gpu_rows(4), None, false),
        Some(AllocationEvidence::PartialNodeScope),
        "unnamed rows alone count as one node of two"
    );
}

#[test]
fn cpu_only_run_is_classified_from_its_cpu_events() {
    // `collectors: [cpu]`: no `gpu` events and no GPU rows at all.
    let healthy = vec![coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 2, false); 3];
    assert_eq!(
        classify_allocation_evidence(&healthy, &[], None, false),
        Some(AllocationEvidence::Complete)
    );

    let batch_node_only =
        vec![coverage_tick("cpu", CollectorCoverageScope::BatchNode, 2, 1, true); 3];
    assert_eq!(
        classify_allocation_evidence(&batch_node_only, &[], None, false),
        Some(AllocationEvidence::PartialNodeScope)
    );
}

#[test]
fn unavailable_gpu_collector_of_a_cpu_only_node_does_not_decide() {
    // Default collectors on a node without GPUs: every `gpu` tick is
    // unavailable while the `cpu` collector reports every tick.
    let mut events = vec![coverage_tick("gpu", CollectorCoverageScope::Unknown, 1, 0, true); 3];
    events.extend(vec![
        coverage_tick(
            "cpu",
            CollectorCoverageScope::Allocation,
            1,
            1,
            false
        );
        3
    ]);
    assert_eq!(
        classify_allocation_evidence(&events, &[], None, false),
        Some(AllocationEvidence::Complete)
    );

    // A `gpu` collector that reported at least once still decides.
    events.push(coverage_tick(
        "gpu",
        CollectorCoverageScope::Allocation,
        1,
        1,
        false,
    ));
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0"]), None, false),
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn allocation_evidence_is_absent_without_coverage_events() {
    assert_eq!(
        classify_allocation_evidence(&[], &gpu_rows_on(&["n0"]), None, false),
        None
    );
    assert_eq!(classify_allocation_evidence(&[], &[], None, false), None);
}

#[test]
fn allocation_evidence_prefers_gpu_events_then_the_collector_with_most_events() {
    let events = vec![
        coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 1, true),
        coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 2, false),
        coverage_tick("gpu", CollectorCoverageScope::Allocation, 2, 2, false),
    ];
    assert_eq!(
        classify_allocation_evidence(&events, &gpu_rows_on(&["n0", "n1"]), None, false),
        Some(AllocationEvidence::Complete)
    );

    let without_gpu_events = vec![
        coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 1, true),
        coverage_tick("cpu", CollectorCoverageScope::Allocation, 2, 2, false),
        coverage_tick("mem", CollectorCoverageScope::Allocation, 2, 2, false),
    ];
    assert_eq!(
        classify_allocation_evidence(&without_gpu_events, &[], None, false),
        Some(AllocationEvidence::LowerBound)
    );
}

#[test]
fn all_services_ready_waits_for_every_probed_service() {
    use crate::job::runtime_state::ServiceRuntimeStateEntry;
    let entry = |name: &str, probe: Option<bool>, ready_at: Option<u64>| ServiceRuntimeStateEntry {
        service_name: name.to_string(),
        readiness_configured: probe,
        ready_at,
        ..ServiceRuntimeStateEntry::default()
    };
    let all_ready = ServiceRuntimeStateFile {
        services: vec![
            entry("cache", Some(true), Some(1_010)),
            entry("inference", Some(true), Some(1_025)),
            entry("benchmark", Some(false), None),
        ],
        ..ServiceRuntimeStateFile::default()
    };
    assert!(!readiness_never_completed(&all_ready));
    assert_eq!(all_services_ready_at(&all_ready), Some(1_025));

    let stuck = ServiceRuntimeStateFile {
        services: vec![
            entry("cache", Some(true), Some(1_010)),
            entry("inference", Some(true), None),
        ],
        ..ServiceRuntimeStateFile::default()
    };
    assert!(readiness_never_completed(&stuck));
    assert_eq!(all_services_ready_at(&stuck), None);
}

#[test]
fn resolve_attempt_disclosure_distinguishes_requeue_from_single_attempt() {
    let tmpdir = tempfile::tempdir().expect("tmpdir");
    let record = sample_record(tmpdir.path(), "9100", 1_765_093_590);
    let single = ServiceRuntimeStateFile {
        attempt: Some(0),
        is_resume: Some(false),
        ..ServiceRuntimeStateFile::default()
    };
    assert_eq!(
        resolve_attempt_disclosure(&record, Some(&single), None),
        None
    );

    let legacy_one = ServiceRuntimeStateFile {
        attempt: Some(1),
        is_resume: Some(false),
        ..ServiceRuntimeStateFile::default()
    };
    assert_eq!(
        resolve_attempt_disclosure(&record, Some(&legacy_one), None),
        None
    );

    let resumed_export = ServiceRuntimeStateFile {
        attempt: Some(1),
        is_resume: Some(true),
        ..ServiceRuntimeStateFile::default()
    };
    assert_eq!(
        resolve_attempt_disclosure(&record, Some(&resumed_export), None),
        Some((2, 2))
    );
}
