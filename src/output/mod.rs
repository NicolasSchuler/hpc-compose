use anyhow::{Context, Result};
use serde::Serialize;

pub(crate) mod cache;
pub(crate) mod common;
pub(crate) mod contract;
pub(crate) mod diagnostics;
pub(crate) mod doctor;
mod hints;
mod inspect;
mod jobs;
pub(crate) mod layout;
pub(crate) mod logs;
mod remote;
pub(crate) mod runtime;
pub(crate) mod spec;
mod stats;
mod status;
mod submit;
pub(crate) mod table;
pub(crate) mod trends;
mod workspace;

pub(crate) use cache::{CacheInspectReport, CachePruneReport, CacheSignReport};
pub(crate) use common::{resolve_output_format, resolve_stats_output_format};
pub(crate) use hints::{
    DiagnosisContext, HintContext, JobStage, archive_inspect_next_commands,
    archive_inspect_next_commands_for_snapshot, command_context_args, diagnose_tracked_run,
    diagnosis_next_command, diagnosis_next_command_for_context, inspect_next_commands_for_state,
    job_id_hint_for_record, print_next_steps, ready_to_run_next_commands, submit_next_commands,
    validate_next_commands,
};
pub(crate) use inspect::{
    DependencyGraphOutput, InterpolationVarsOutput, PlanInspection, RenderOutput, ValidateOutput,
    build_dependency_graph, build_validate_output, print_context_output,
    print_dependency_graph_dot, print_dependency_graph_text, print_interpolation_vars,
    print_interpolation_vars_with_labels, print_plan_inspect, print_plan_inspect_tree,
    print_plan_inspect_verbose_with_profile, print_report, print_report_stdout, value_source_label,
};
use jobs::yes_no;
pub(crate) use jobs::{
    job_matrix_csv, print_cleanup_report, print_job_diff_markdown, print_job_diff_report,
    print_job_inventory_scan_with_total, print_job_matrix_markdown, print_job_matrix_report,
    print_spec_diff_markdown, print_spec_diff_report, resolve_diff_matrix_format,
};
pub(crate) use remote::{
    print_remote_login_output, print_remote_logout_output, print_remote_status_output,
};
pub(crate) use stats::{
    StatsTextContext, print_stats_snapshot, print_stats_snapshot_with_context,
    write_stats_snapshot_csv_with_window, write_stats_snapshot_jsonl,
};
pub(crate) use status::{
    StatusView, print_artifact_export_report, print_events_report, print_ps_snapshot,
    print_status_view, write_no_logs,
};
pub(crate) use submit::{
    CancelOutput, SubmitOutput, SubmitResult, artifact_export_configured, build_submit_endpoints,
    echo_sbatch_stdout, finish_watch, print_allocation_summary, print_detach_summary,
    print_dry_run_result, print_prepare_summary, print_submit_result,
};
pub(crate) use trends::{job_trends_csv, print_job_trends_markdown, print_job_trends_report};
pub(crate) use workspace::{
    WorkspaceAllocateOutput, WorkspaceExtendOutput, WorkspaceReleaseOutput, WorkspaceStatusOutput,
};

#[cfg(test)]
use cache::{
    CacheArtifactInspect, CacheInspectService, print_cache_inspect, print_prune_result,
    source_image_display,
};
#[cfg(test)]
pub(crate) use hints::inspect_next_commands;
#[cfg(test)]
use hints::{submit_next_commands_for_record, write_run_diagnosis};
#[cfg(test)]
use inspect::{
    dot_escape, execution_form_label, format_dependencies, format_service_step_geometry,
    readiness_description, service_names, shell_quote_arg, write_interpolation_vars,
    write_plan_inspect, write_plan_inspect_tree, write_plan_inspect_verbose,
};
#[cfg(test)]
use jobs::{
    csv_field, print_job_inventory_scan, runtime_presence_label, write_cleanup_report,
    write_job_diff_report, write_job_inventory_scan, write_job_inventory_scan_with_total,
    write_job_matrix_report,
};
#[cfg(test)]
use layout::{format_age_seconds, format_decimal};
#[cfg(test)]
use remote::{write_remote_logout_output, write_remote_status_output};
#[cfg(test)]
use stats::{
    format_optional_f64, format_tres_map, write_stats_snapshot, write_stats_snapshot_csv,
    write_stats_snapshot_with_context,
};
#[cfg(test)]
use status::{
    exit_code_cell_for_service, print_status_snapshot, readiness_cell, write_array_status,
    write_artifact_export_report, write_events_report, write_ps_snapshot, write_status_snapshot,
    write_watchdog_snapshot,
};
#[cfg(test)]
use submit::{
    allocation_summary_rows, detach_summary_lines, failed_service_hint, write_dry_run_result,
    write_submit_result,
};

/// Version stamped into every owned command output DTO's `schema_version`
/// field. Bump only on a breaking (removal/rename) change to any such output;
/// see `docs/src/json-output-stability.md`. Envelopes over foreign/persisted
/// types carry their own per-type constant in `contract`.
pub(crate) const OUTPUT_SCHEMA_VERSION: u32 = 1;

/// Serializes a command output value using the stable human-readable JSON
/// formatting shared by every `--format json` handler.
pub(crate) fn to_pretty_json<T: Serialize>(value: &T) -> Result<String> {
    serde_json::to_string_pretty(value).context("failed to serialize JSON output")
}

#[cfg(test)]
mod tests;
