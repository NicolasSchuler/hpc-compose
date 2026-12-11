//! Tracking, status inspection, log streaming, metrics, and artifact export
//! for submitted jobs.

// The broad fixture suite in `job/tests.rs` intentionally exercises the
// public facade as a whole. Keep its support imports test-only so production
// submodules cannot acquire dependencies through the parent namespace.
#[cfg(test)]
use crate::tracked_paths;
#[cfg(test)]
use std::fs;

mod accounting;
mod analytics;
mod annotations;
mod artifacts;
mod attention;
mod batch_log;
mod bundle;
mod checkpoints;
mod cleanup;
mod config_snapshot;
mod diff;
mod events;
mod file_digest;
mod history;
mod logs;
mod metadata_io;
mod metrics_probe;
mod model;
mod phases;
mod provenance;
mod ps;
mod record;
mod runtime_state;
mod sampler_protocol;
mod scheduler;
mod scheduler_command;
mod stats;
mod status;
mod telemetry;
mod telemetry_summary;
mod verify;
mod watchdog;

#[cfg(test)]
use artifacts::{copy_path_recursive, remove_existing_destination};
#[cfg(test)]
use checkpoints::audit_attempt_history;
#[cfg(test)]
use logs::read_new_lines;
#[cfg(test)]
use model::SUBMISSION_SCHEMA_VERSION;
#[cfg(test)]
use sampler_protocol::step_from_slurm_sample_row;
#[cfg(test)]
use stats::{load_sampler_snapshot, parse_sstat_output, probe_step_stats};

pub use accounting::{AccountingRow, AccountingSnapshot, AccountingSummary};
pub use annotations::{
    ANNOTATION_SCHEMA_VERSION, AnnotationCitation, AnnotationDraftArtifact, AnnotationKind,
    AnnotationToolCallReceipt, AnnotationVerification, DraftArtifactKind, DraftCacheKey,
    JobAnnotationRecord, ProvenanceClass, append_annotation_jsonl, load_annotations_jsonl,
    verify_annotation_numbers_by_reference,
};
pub use artifacts::{
    ArtifactBundleManifest, ArtifactEntryMetadata, ArtifactExportOptions, ArtifactExportReport,
    ArtifactManifest, BundleExportReport, artifact_manifest_path_for_record,
    artifact_payload_dir_for_record, artifacts_dir_for_record, export_artifacts,
    resolve_export_dir,
};
pub use attention::{
    AttentionFirstFailure, AttentionLevel, AttentionReason, AttentionSummary, EventCursor,
    FreshnessLevel, FreshnessSummary, LIVE_STATE_STALE_AFTER_SECONDS,
};
pub use bundle::{
    BUNDLE_EXPORT_POLICY_VERSION, BUNDLE_RECEIPT_SCHEMA_VERSION, BundleOmission,
    BundleReportGenerator, JobBundleReceiptEntry, REDACTION_REPORT_SCHEMA_VERSION, RedactionReport,
    RedactionSummary, RunBundleExportOptions, RunBundleExportReport, RunBundleReceipt,
    RunBundleVerifyReport, build_bundle_tarball_no_clobber, export_run_bundle, verify_run_bundle,
};
pub use cleanup::{
    CleanupJobReport, CleanupMode, CleanupReport, DeepCleanupDetails, OrphanRuntimeDirReport,
    build_cleanup_report, build_deep_cleanup_report, run_cleanup_report, run_deep_cleanup_report,
};
pub(crate) use config_snapshot::effective_config_snapshot_yaml;
pub use diff::{
    JobDiffChange, JobDiffReport, JobDiffServiceStatus, JobDiffSide, JobMatrixReport, JobMatrixRow,
    JobMatrixRun, JobMatrixRunPhases, SpecDiffOptions, SpecDiffReport, build_job_diff_report,
    build_job_diff_report_with_archive_mode, build_job_matrix_report,
    build_job_matrix_report_with_archive_mode, build_job_matrix_report_with_options,
    build_spec_diff_report, build_spec_diff_report_with_options,
};
pub use events::{JobEvent, JobEventsQuery, JobEventsReport, load_job_events_bounded};
pub use file_digest::sha256_bytes;
pub(crate) use file_digest::sha256_file;
pub use history::submission_history_advice;
pub use logs::parse_compact_duration_for_flag;
pub use logs::{
    LogPrintOptions, NoopQueueWaitReporter, QueueWaitReporter, QueueWaitUpdate, WatchOutcome,
    parse_log_since_duration, parse_queue_warn_after_duration, pending_queue_warning_message,
    print_logs, queue_backoff_interval, queue_diagnostic_lines, selected_service_logs,
    translate_pending_reason, wait_for_job_start, watch_submission,
};
pub(crate) use logs::{poll_interval as logs_poll_interval, tail_lines};
pub use metrics_probe::{
    MetricsProbeOptions, MetricsProbeReport, build_metrics_probe_report,
    serialize_metrics_probe_report, validate_metrics_probe_options,
};
pub use model::{
    JobLineage, LineageRelation, RequestedWalltime, SchedulerSource, SubmissionBackend,
    SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
};
// Declared phases of a record, for the declared-idle windows `insight` derives.
pub(crate) use phases::load_declared_phases_for_record;
pub use phases::{
    LivePhaseOverlayItem, LivePhaseStrip, LivePhaseStripItem, LivePhaseStripItemState,
    PhaseConservationSummary, PhaseSourceKind, PhaseTelemetryReport, PhaseTelemetryRow,
    build_phase_telemetry_report_bounded_in_window,
};
pub use provenance::{GitProvenance, JobProvenance, ResolvedImageDigest, collect_provenance};
pub use ps::{
    PsSnapshot, build_ps_snapshot, build_ps_snapshot_from_record, build_ps_snapshot_with_status,
    ps_snapshot_from_status,
};
pub use record::{
    InventoryFailureBrief, InventoryPatternFindingBrief, InventoryServiceBrief,
    InventoryTelemetryBrief, JobInventoryEntry, JobInventoryScan,
    active_job_runtime_dir_for_record, build_submission_record,
    build_submission_record_with_backend, build_submission_record_with_backend_and_options,
    build_submission_record_with_options, events_path_for_record, find_submission_record_in_repo,
    is_regular_file_within_boundary, jobs_dir_for, latest_notebook_record_path_for,
    latest_record_path_for, latest_run_record_path_for, load_submission_record,
    load_submission_record_from_archive_root, load_submission_record_optional,
    load_submission_records_from_archive_root, log_dir_for_record, metadata_root_for,
    persist_submission_record, remove_submission_record, runtime_job_root_for_record,
    scan_job_inventory, scan_job_records, state_path_for_record, write_submission_record,
    write_submission_record_with_script_bytes,
};
pub use runtime_state::{
    AssertionStatus, FailurePolicyMode, FirstFailure, LifecycleStage, ServiceRuntimeAssertionState,
    ServiceRuntimeStateEntry, ServiceRuntimeStateFile, ServiceStatus, StopReason,
    load_runtime_state, load_runtime_state_bounded, try_load_runtime_state,
};
pub use sampler_protocol::load_collector_coverage_summaries;
pub(crate) use sampler_protocol::{CpuSampleRow, GpuDeviceSampleRow};
pub(crate) use scheduler::pid_is_running;
pub(crate) use scheduler::reconcile_scheduler_status;
pub use scheduler::{
    ArrayStatusSnapshot, ArrayTaskStatus, BatchLogStatus, JobState, PsServiceRow, QueueDiagnostics,
    SchedulerOptions, SchedulerStatus, ServiceAssertionStatus, ServiceLogStatus, WalltimeProgress,
    build_array_status_snapshot, format_walltime_duration, format_walltime_summary,
    parse_scheduler_timestamp, probe_scheduler_status, probe_scheduler_status_many,
    probe_scheduler_status_with_queue_diagnostics, resolve_job_start_unix,
    runtime_state_is_terminal, scheduler_source_label, walltime_progress,
    walltime_progress_percent,
};
pub(crate) use scheduler::{ScancelFailure, cancel_job};
pub(crate) use stats::summarize_gpu_rows;
pub use stats::{
    CpuNodeSample, CpuSnapshot, CpuSummary, GpuDeviceSample, GpuNodeSummary, GpuProcessSample,
    GpuSnapshot, SamplerSnapshot, ServiceGpuAttribution, SlurmSamplerSnapshot, StatsOptions,
    StatsSnapshot, build_stats_snapshot, build_stats_snapshot_from_record,
    build_stats_snapshot_from_record_bounded, build_stats_snapshot_with_status,
    latest_service_gpu_attribution,
};
pub use status::{
    StatusSnapshot, StatusVerificationCheck, StatusVerificationReport, build_status_snapshot,
    build_status_snapshot_from_record, build_status_snapshot_with_array,
    build_status_snapshot_with_status,
};
pub use telemetry::{
    CollectorCoverage, CollectorCoverageScope, CollectorCoverageSummary, CollectorStatus,
    CoverageEvent, HostFacts, HostGpuFact, StepStats, collector_coverage_summaries,
    host_facts_path_for_record, load_coverage_events, load_host_facts, metrics_dir_for_record,
    telemetry_coverage_warnings,
};
pub(crate) use telemetry::{
    expected_nodes_for_record, expected_nodes_for_record_with_mode, load_coverage_events_bounded,
    metrics_dir_for_record_bounded,
};
pub use telemetry_summary::{
    AllocationEvidence, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, RunTelemetrySummary,
    UtilizationSummary, allocation_totals_evidence, format_uptime_pct_floor,
    summarize_run_telemetry,
};
// `time_util` is private to the library crate, so the readable-duration
// formatter is re-exported here for the binary's command modules.
pub use crate::time_util::format_duration_human;
// Shared MIG-slice check and sampler-stall rule for modules outside `job`.
pub(crate) use telemetry_summary::{coverage_event_credited_seconds, is_mig_slice_row};
pub use verify::build_status_verification_report;
pub use watchdog::{
    WatchdogClassification, WatchdogObservation, WatchdogResource, WatchdogSnapshot, WatchdogStatus,
};

#[cfg(test)]
mod tests;
