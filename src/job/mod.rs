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

#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing {
    use std::collections::BTreeMap;
    use std::io::Cursor;
    use std::path::{Path, PathBuf};

    use super::accounting::parse_sacct_accounting_output;
    use super::app_metrics::parse_app_metrics_sidecar_str;
    use super::events::{JobEventsQuery, parse_job_events_reader};
    use super::model::{SubmissionBackend, SubmissionKind, SubmissionRecord};
    use super::runtime_state::ServiceRuntimeStateFile;
    use super::sampler_protocol::{RecordedTelemetry, step_from_slurm_sample_row};
    use super::scheduler::{
        assemble_status_components, parse_sacct_array_tasks_output, parse_sacct_batch_output,
        parse_sacct_queue_diagnostics_output, parse_squeue_array_tasks_output,
        parse_squeue_batch_output, parse_squeue_queue_diagnostics_output,
    };
    use super::stats::{parse_sstat_output, summarize_in_memory_gpu_and_steps};
    use super::telemetry::{HostFacts, collector_coverage_summaries, telemetry_coverage_warnings};
    use super::telemetry_summary::{
        TelemetryView, allocation_totals_evidence, summarize_observations,
    };

    const RECORD_SEP: u8 = 0x1e;

    fn in_memory_synthetic_record() -> SubmissionRecord {
        let virtual_root = PathBuf::from("/nonexistent-in-memory-fuzz");
        SubmissionRecord {
            schema_version: 3,
            backend: SubmissionBackend::Slurm,
            kind: SubmissionKind::Main,
            job_id: "fuzz1".to_string(),
            submitted_at: 1_700_000_000,
            compose_file: virtual_root.join("compose.yaml"),
            overlay_files: Vec::new(),
            submit_dir: virtual_root.clone(),
            script_path: virtual_root.join("hpc-compose.sbatch"),
            cache_dir: virtual_root.join("cache"),
            runtime_root: Some(PathBuf::from(".hpc-compose")),
            batch_log: virtual_root.join(".hpc-compose/fuzz1/logs/hpc-compose-fuzz1.out"),
            batch_log_managed: true,
            service_logs: BTreeMap::new(),
            artifact_export_dir: None,
            resume_dir: None,
            service_name: None,
            command_override: None,
            requested_walltime: None,
            slurm_array: None,
            config_snapshot_yaml: None,
            cached_artifacts: Vec::new(),
            provenance: None,
            script_sha256: None,
            archived_script_path: None,
            lineage: None,
            cluster_profile: None,
        }
    }

    /// Exercises all 11 sampler/runtime JSON & JSONL parsers and downstream
    /// telemetry rollups, GPU process attribution, app-metrics summarization,
    /// and event filtering completely in memory without writing to disk.
    pub fn fuzz_sampler_jsonl(data: &[u8]) {
        let mut sections = data.split(|&b| b == RECORD_SEP);
        let gpu = sections.next().unwrap_or(data);
        let cpu = sections.next().unwrap_or(b"");
        let slurm = sections.next().unwrap_or(b"");
        let coverage = sections.next().unwrap_or(b"");
        let meta = sections.next().unwrap_or(b"");
        let gpu_procs = sections.next().unwrap_or(b"");
        let steps = sections.next().unwrap_or(b"");
        let host = sections.next().unwrap_or(b"");
        let app_metrics = sections.next().unwrap_or(b"");
        let events = sections.next().unwrap_or(b"");
        let state = sections.next().unwrap_or(b"");

        let telemetry = RecordedTelemetry::from_in_memory_bytes(meta, gpu, cpu, coverage, slurm);
        let host_facts = serde_json::from_slice::<HostFacts>(host).ok();
        let runtime_state = serde_json::from_slice::<ServiceRuntimeStateFile>(state).ok();

        let mut events_cursor = Cursor::new(events);
        let _ = parse_job_events_reader(
            "fuzz1",
            PathBuf::from("events.jsonl"),
            &mut events_cursor,
            &JobEventsQuery::default(),
            None,
            false,
        );

        let app_metrics_text = String::from_utf8_lossy(app_metrics);
        let _ = parse_app_metrics_sidecar_str(&app_metrics_text, 1_700_000_000, 60.0, None);

        if let Some(meta) = telemetry.meta.as_ref() {
            let summaries = collector_coverage_summaries(&meta.collectors, 1);
            let _ = telemetry_coverage_warnings(&summaries);
        }

        if let Some(slurm_data) = telemetry.slurm.as_ref() {
            for row in &slurm_data.rows {
                let _ = step_from_slurm_sample_row(row.clone());
            }
        }

        let _ = summarize_in_memory_gpu_and_steps(
            "fuzz1",
            steps,
            gpu_procs,
            &telemetry.gpu_rows,
            runtime_state.as_ref(),
        );

        let record = in_memory_synthetic_record();
        let view = TelemetryView::new(&telemetry, None);
        let rollup = summarize_observations(
            &record,
            runtime_state.as_ref(),
            host_facts.as_ref(),
            (None, None),
            Some(Path::new("/nonexistent-in-memory-fuzz")),
            &view,
            None,
        );
        let _ = allocation_totals_evidence(rollup.summary.as_ref(), true);
    }

    /// Exercises all multi-column `squeue`, `sacct`, and `sstat` table parsers
    /// as well as `SubmissionRecord` JSON deserialization completely in memory.
    pub fn fuzz_scheduler_tables(data: &[u8]) {
        let raw = String::from_utf8_lossy(data);
        let squeue_single = parse_squeue_queue_diagnostics_output(&raw);
        let sacct_single = parse_sacct_queue_diagnostics_output(&raw);
        let _ = assemble_status_components(squeue_single.as_ref(), sacct_single.as_ref(), &[]);

        let _ = parse_squeue_array_tasks_output(&raw, "12345", None);
        let _ = parse_squeue_array_tasks_output(&raw, "12345", Some(0));
        let _ = parse_sacct_array_tasks_output(&raw, "12345", None, Some("0-3"));
        let _ = parse_sacct_array_tasks_output(&raw, "12345", Some(1), None);

        let squeue_batch = parse_squeue_batch_output(&raw);
        let sacct_batch = parse_sacct_batch_output(&raw);
        for (job_id, probe) in &squeue_batch {
            let _ = assemble_status_components(Some(probe), sacct_batch.get(job_id), &[]);
        }

        let _ = parse_sacct_accounting_output(&raw);
        let _ = parse_sstat_output("12345", &raw);
        let _ = serde_json::from_slice::<SubmissionRecord>(data);

        let mut sections = data.split(|&b| b == RECORD_SEP);
        if let Some(s1) = sections.next()
            && let Some(s2) = sections.next()
        {
            let sq = parse_squeue_queue_diagnostics_output(&String::from_utf8_lossy(s1));
            let sa = parse_sacct_queue_diagnostics_output(&String::from_utf8_lossy(s2));
            let _ = assemble_status_components(sq.as_ref(), sa.as_ref(), &[]);
            if let Some(s3) = sections.next() {
                let _ = parse_sacct_accounting_output(&String::from_utf8_lossy(s3));
            }
            if let Some(s4) = sections.next() {
                let _ = parse_sstat_output("12345", &String::from_utf8_lossy(s4));
            }
            if let Some(s5) = sections.next() {
                let _ = serde_json::from_slice::<SubmissionRecord>(s5);
            }
        }
    }
}

#[cfg(test)]
mod tests;
