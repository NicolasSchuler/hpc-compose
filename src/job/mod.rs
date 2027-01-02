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
mod app_metrics;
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
mod inventory_brief;
mod invocation_lock;
mod local_supervisor;
mod logs;
mod measurement;
mod metadata_io;
mod metrics_probe;
mod model;
mod observation;
mod phases;
mod polling;
mod provenance;
mod ps;
mod record;
mod runtime_state;
mod sampler_protocol;
mod scheduler;
mod scheduler_command;
mod stats;
mod status;
mod submission_provenance;
mod telemetry;
mod telemetry_summary;
mod trends;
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

/// Build, persist and locate submission records and their provenance.
pub mod repository {
    pub(crate) use super::config_snapshot::effective_config_snapshot_yaml;
    pub use super::config_snapshot::{
        TypedConfigSnapshot, TypedDependsOnEntry, TypedDeployReservations, TypedDeployResources,
        TypedDeploySnapshot, TypedDeviceReservation, TypedHealthcheckSnapshot,
        TypedHealthcheckTest, TypedPlacementSnapshot, TypedPortSnapshot, TypedReadinessSnapshot,
        TypedServiceSlurmSnapshot, TypedServiceSnapshot, TypedSlurmSnapshot,
    };
    pub use super::file_digest::sha256_bytes;
    pub(crate) use super::file_digest::sha256_file;
    #[cfg(test)]
    pub(crate) use super::file_digest::take_hash_reads;
    pub use super::model::{
        JobLineage, LineageRelation, RequestedWalltime, SchedulerSource, SubmissionBackend,
        SubmissionKind, SubmissionRecord, SubmissionRecordBuildOptions,
    };
    pub use super::provenance::{
        GitProvenance, JobProvenance, ResolvedImageDigest, ServiceWrapProvenance,
        collect_provenance, service_wrap_provenance, wrap_tool_label,
    };
    pub use super::record::{
        InventoryFailureBrief, InventoryPatternFindingBrief, InventoryServiceBrief,
        InventoryTelemetryBrief, JobInventoryEntry, JobInventoryScan,
        SubmissionRecordLocationError, active_job_runtime_dir_for_record, build_submission_record,
        build_submission_record_with_backend, build_submission_record_with_backend_and_options,
        build_submission_record_with_options, events_path_for_record,
        find_submission_record_in_repo, is_regular_file_within_boundary, jobs_dir_for,
        latest_notebook_record_path_for, latest_record_path_for, latest_run_record_path_for,
        load_submission_record, load_submission_record_from_archive_root,
        load_submission_record_optional, load_submission_records_from_archive_root,
        log_dir_for_record, metadata_root_for, persist_submission_record, remove_submission_record,
        runtime_job_root_for_record, scan_job_inventory, scan_job_inventory_from_archive_root,
        scan_job_records, scan_submission_records_from_archive_root, state_path_for_record,
        write_submission_record, write_submission_record_with_script_bytes,
    };
    pub(crate) use super::record::{
        find_submission_record_by_id, load_latest_submission_record, no_tracked_job_message,
        protected_image_paths, scan_project_records,
    };
    pub(crate) use super::submission_provenance::{
        attach_resolved_artifact_provenance, collect_submit_provenance, diff_lines,
        previous_resume_main_submission, requested_walltime, resolve_submission_lineage,
        tracked_cached_artifacts,
    };
    #[cfg(test)]
    pub(crate) use super::submission_provenance::{
        attach_submit_source_snapshot, compare_submission_recency, image_refs_from_plan,
        legacy_snapshot_has_resume,
    };
}

/// Observe live or recorded job state, scheduler evidence, events and logs.
pub mod observations {
    pub use super::accounting::{AccountingRow, AccountingSnapshot, AccountingSummary};
    pub use super::events::{
        JobEvent, JobEventsQuery, JobEventsReport, KNOWN_EVENT_KINDS, load_job_events_bounded,
    };
    #[cfg(test)]
    pub(crate) use super::inventory_brief::{
        BRIEF_CACHE_FILE_NAME, BRIEF_CACHE_SCHEMA_VERSION, CachedInventoryBrief, brief_cache_path,
        snapshot_enables_requeue,
    };
    pub(crate) use super::inventory_brief::{
        apply_cached_brief, entry_is_locally_known_terminal, entry_is_terminal_after_enrichment,
        format_event_link, try_load_cached_terminal_brief, try_write_cached_terminal_brief,
        wall_elapsed_seconds,
    };
    #[cfg(test)]
    pub(crate) use super::logs::PlainLogSink;
    pub use super::logs::parse_compact_duration_for_flag;
    pub use super::logs::{
        LogPrintOptions, NoopQueueWaitReporter, QueueWaitReporter, QueueWaitUpdate, WatchOutcome,
        parse_log_since_duration, parse_queue_warn_after_duration, pending_queue_warning_message,
        queue_backoff_interval, queue_diagnostic_lines, selected_service_logs,
        translate_pending_reason, wait_for_job_start, watch_running_backoff_interval,
    };
    pub(crate) use super::logs::{
        LogStreamSink, WatchStreamSink, poll_interval as logs_poll_interval,
        stream_logs_with_archive_mode, tail_lines, watch_submission_with_sink,
    };
    pub(crate) use super::observation::JobObservation;
    pub(crate) use super::polling::{
        FleetMetrics, MetricsTail, STATUS_GPU_HISTORY_LEN, history_slot_seconds,
    };
    #[cfg(test)]
    pub(crate) use super::polling::{
        STATUS_METRICS_TAIL_INITIAL_BYTES, STATUS_METRICS_TAIL_MAX_BYTES,
        metrics_latest_tick_window_seconds, metrics_line_timestamp, metrics_tail_window_seconds,
        read_metrics_tail,
    };
    pub(crate) use super::ps::build_ps_snapshot_from_observation;
    pub use super::ps::{
        PsSnapshot, build_ps_snapshot, build_ps_snapshot_from_record,
        build_ps_snapshot_with_status, ps_snapshot_from_status,
    };
    pub use super::runtime_state::{
        AssertionStatus, FailurePolicyMode, FirstFailure, LifecycleStage,
        ServiceRuntimeAssertionState, ServiceRuntimeStateEntry, ServiceRuntimeStateFile,
        ServiceStatus, StopReason, load_runtime_state, load_runtime_state_bounded,
        try_load_runtime_state,
    };
    pub(crate) use super::scheduler::reconcile_scheduler_status;
    pub use super::scheduler::{
        ArrayStatusSnapshot, ArrayTaskStatus, BatchLogStatus, JobState, PsServiceRow,
        QueueDiagnostics, SchedulerOptions, SchedulerStatus, ServiceAssertionStatus,
        ServiceLogStatus, WalltimeProgress, build_array_status_snapshot, format_walltime_duration,
        format_walltime_summary, parse_scheduler_timestamp, probe_scheduler_status,
        probe_scheduler_status_many, probe_scheduler_status_with_queue_diagnostics,
        resolve_job_start_unix, runtime_state_is_terminal, scheduler_source_label,
        walltime_progress, walltime_progress_percent,
    };
    pub(crate) use super::status::build_inventory_snapshot;
    pub use super::status::{
        StatusSnapshot, StatusVerificationCheck, StatusVerificationReport, build_status_snapshot,
        build_status_snapshot_from_record, build_status_snapshot_with_array,
        build_status_snapshot_with_status,
    };
}

/// Read sampler evidence, aggregate metrics and attribute measurements to phases.
pub mod measurements {
    pub(crate) use super::measurement::MeasuredRun;
    pub use super::measurement::summarize_run_telemetry;
    pub use super::metrics_probe::{
        MetricsProbeOptions, MetricsProbeReport, build_metrics_probe_report,
        serialize_metrics_probe_report, validate_metrics_probe_options,
    };
    // Declared phases of a record, for the declared-idle windows `insight` derives.
    pub(crate) use super::app_metrics::{AppMetricSeries, load_app_metrics_for_record};
    pub use super::phases::{
        LivePhaseOverlayItem, LivePhaseStrip, LivePhaseStripItem, LivePhaseStripItemState,
        PhaseConservationSummary, PhaseSourceKind, PhaseTelemetryReport, PhaseTelemetryRow,
    };
    pub(crate) use super::phases::{load_declared_phases_for_record, reconstruct_phase_strip};
    pub use super::sampler_protocol::load_collector_coverage_summaries;
    pub(crate) use super::sampler_protocol::{
        CURRENT_SAMPLER_PROTOCOL, CpuSampleRow, DeviceKind, GpuDeviceSampleRow, MigCoveredParents,
        RecordedTelemetry, SlurmPeakRss, dedup_tick_gpu_rows, estimated_step_rss_bytes,
        fleet_gpu_util_mean, scan_slurm_jsonl_peak_rss_bounded,
    };
    pub use super::stats::{
        CpuNodeSample, CpuSnapshot, CpuSummary, GpuDeviceSample, GpuNodeSummary, GpuProcessSample,
        GpuSnapshot, SamplerSnapshot, ServiceGpuAttribution, SlurmSamplerSnapshot, StatsOptions,
        StatsSnapshot, build_stats_snapshot, build_stats_snapshot_from_record,
        build_stats_snapshot_from_record_bounded, build_stats_snapshot_with_status,
        latest_service_gpu_attribution,
    };
    pub(crate) use super::stats::{
        build_untracked_stats_snapshot, latest_service_gpu_attribution_from_rows,
        live_stats_from_observation, stats_from_measurement, summarize_gpu_rows,
    };
    pub use super::telemetry::{
        CollectorCoverage, CollectorCoverageScope, CollectorCoverageSummary, CollectorStatus,
        CoverageEvent, HostFacts, HostGpuFact, StepStats, collector_coverage_summaries,
        host_facts_path_for_record, load_coverage_events, load_host_facts, metrics_dir_for_record,
        telemetry_coverage_warnings,
    };
    pub(crate) use super::telemetry::{expected_nodes_for_record, metrics_dir_for_record_bounded};
    #[cfg(test)]
    pub(crate) use super::telemetry::{read_telemetry_jsonl, telemetry_io};
    pub use super::telemetry_summary::{
        AllocationEvidence, DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, RunTelemetrySummary,
        UtilizationSummary, allocation_totals_evidence, format_uptime_pct_floor,
    };
    // Shared MIG-slice check, sampler-stall rule, coverage-fraction/quantile
    // math, and sampling-adequacy thresholds for modules outside `job`.
    pub(crate) use super::telemetry_summary::{
        MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO, MIN_COMPARABLE_SAMPLE_COUNT,
        SAMPLER_STALL_INTERVAL_MULTIPLIER, coverage_event_credited_seconds,
        coverage_event_observed_fraction, credited_stretch_f64, format_coverage_ratio,
        is_mig_slice_row, is_undersampled_for_energy, primary_collector_sample_count,
        time_weighted_quantile, undersampled_comparison_reason,
    };
}

/// Interpret, verify and compare observed runs, including their first failure.
pub mod diagnosis {
    pub use super::attention::{
        AttentionFirstFailure, AttentionLevel, AttentionReason, AttentionSummary, EventCursor,
        FreshnessLevel, FreshnessSummary, LIVE_STATE_STALE_AFTER_SECONDS,
    };
    pub use super::diff::{
        JobDiffChange, JobDiffMetricChange, JobDiffReport, JobDiffServiceStatus, JobDiffSide,
        JobMatrixReport, JobMatrixRow, JobMatrixRun, JobMatrixRunEvidence, JobMatrixRunPhases,
        SpecDiffOptions, SpecDiffReport, build_job_diff_report,
        build_job_diff_report_with_archive_mode, build_job_matrix_report,
        build_job_matrix_report_with_archive_mode, build_job_matrix_report_with_options,
        build_spec_diff_report, build_spec_diff_report_with_options, remote_comparison_yaml,
    };
    pub(crate) use super::diff::{build_job_matrix_and_project, is_structural_shell_drift_path};
    pub use super::history::submission_history_advice;
    pub use super::trends::{
        JobTrendAppMetric, JobTrendEntry, JobTrendGroup, JobTrendSparkline, JobTrendsOptions,
        JobTrendsPeriodOptions, JobTrendsReport, JobTrendsTotals, MAX_TREND_RUNS,
        build_job_trends_report, build_job_trends_report_with_period, parse_since_cutoff,
    };
    pub(crate) use super::verify::build_status_snapshot_with_verification;
    pub use super::verify::build_status_verification_report;
    pub use super::watchdog::{
        WatchdogClassification, WatchdogObservation, WatchdogResource, WatchdogSnapshot,
        WatchdogStatus,
    };
}

/// Cancel jobs and plan or execute cleanup of their tracked resources.
pub mod lifecycle {
    pub use super::cleanup::{
        CleanupJobReport, CleanupMode, CleanupReport, DeepCleanupDetails, OrphanRuntimeDirReport,
        build_cleanup_report, build_deep_cleanup_report, run_cleanup_report,
        run_deep_cleanup_report,
    };
    pub(crate) use super::invocation_lock::{UpInvocationLock, acquire_up_invocation_lock};
    #[cfg(test)]
    pub(crate) use super::invocation_lock::{
        reclaim_stale_up_invocation_lock, up_invocation_lock_is_stale, up_invocation_lock_path,
        up_invocation_reclaim_lock_path,
    };
    #[cfg(test)]
    pub(crate) use super::local_supervisor::{
        LocalSupervisorProcess, active_local_supervisor, inspect_local_supervisor, kill_pid,
        kill_pid_if_running, local_runtime_state_is_terminal, stop_inspected_supervisor,
    };
    pub(crate) use super::local_supervisor::{
        generate_local_job_id, rollback_local_tracking, spawn_local_supervisor,
        stop_local_supervisor, write_local_runtime_state_stub,
    };
    pub(crate) use super::scheduler::pid_is_running;
    pub(crate) use super::scheduler::{
        ScancelFailure, WithdrawOutcome, cancel_job, withdraw_queued_job,
    };
}

/// Export and verify artifacts, annotated runs and portable archives.
pub mod archives {
    pub use super::annotations::{
        ANNOTATION_SCHEMA_VERSION, AnnotationCitation, AnnotationDraftArtifact, AnnotationKind,
        AnnotationToolCallReceipt, AnnotationVerification, DraftArtifactKind, DraftCacheKey,
        JobAnnotationRecord, ProvenanceClass, append_annotation_jsonl, load_annotations_jsonl,
        verify_annotation_numbers_by_reference,
    };
    pub use super::artifacts::{
        ArtifactBundleManifest, ArtifactBundleVerifyEntry, ArtifactEntryMetadata,
        ArtifactExportOptions, ArtifactExportReport, ArtifactManifest, ArtifactVerifyReport,
        BundleExportReport, artifact_manifest_path_for_record, artifact_payload_dir_for_record,
        artifacts_dir_for_record, export_artifacts, resolve_export_dir,
        verify_exported_artifacts_with_trust,
    };
    pub(crate) use super::artifacts::{
        count_directory_files_and_bytes, sign_exported_artifact_bundles,
        verify_exported_provenance_for_job,
    };
    pub(crate) use super::bundle::export_run_bundle_with_signing;
    pub use super::bundle::{
        BUNDLE_EXPORT_POLICY_VERSION, BUNDLE_RECEIPT_SCHEMA_VERSION, BundleOmission,
        BundleReportGenerator, JobBundleReceiptEntry, REDACTION_REPORT_SCHEMA_VERSION,
        RedactionReport, RedactionSummary, RunBundleExportOptions, RunBundleExportReport,
        RunBundleReceipt, RunBundleVerifyReport, build_bundle_tarball_no_clobber,
        export_run_bundle, verify_run_bundle, verify_run_bundle_with_trust,
    };
}

// Keep the flat library surface for existing consumers. Application code
// imports from the groups above, while job implementations use siblings.
pub use crate::time_util::format_duration_human;
pub use {
    archives::*, diagnosis::*, lifecycle::*, measurements::*, observations::*, repository::*,
};

#[cfg(test)]
mod tests;
