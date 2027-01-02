//! Terminal text, Markdown, CSV, JSONL, and versioned JSON output formatters.

pub(crate) mod cache;
pub(crate) mod common;
pub(crate) mod contract;
pub(crate) mod diagnostics;
pub(crate) mod doctor;
mod hints;
mod inspect;
mod jobs;
pub(crate) mod json;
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

pub(crate) use common::{
    OUTPUT_SCHEMA_VERSION, resolve_output_format, resolve_stats_output_format,
};
pub(crate) use hints::{
    DiagnosisContext, HintContext, JobStage, archive_inspect_next_commands,
    archive_inspect_next_commands_for_snapshot, command_context_args, diagnose_tracked_run,
    diagnosis_next_command, diagnosis_next_command_for_context, inspect_next_commands_for_state,
    job_id_hint_for_record, print_next_steps, ready_to_run_next_commands, submit_next_commands,
    validate_next_commands,
};
pub(crate) use inspect::{
    InterpolationVarsOutput, PlanInspection, RenderOutput, build_dependency_graph,
    build_validate_output, print_context_output, print_dependency_graph_dot,
    print_dependency_graph_text, print_interpolation_vars, print_interpolation_vars_with_labels,
    print_plan_inspect, print_plan_inspect_tree, print_plan_inspect_verbose_with_profile,
    print_report, print_report_stdout, value_source_label,
};
pub(crate) use jobs::{
    job_matrix_csv, print_cleanup_report, print_job_diff_markdown, print_job_diff_report,
    print_job_inventory_scan_with_total, print_job_matrix_markdown, print_job_matrix_report,
    print_spec_diff_markdown, print_spec_diff_report, resolve_diff_matrix_format,
};
pub(crate) use json::to_pretty_json;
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
pub(crate) use hints::inspect_next_commands;

#[cfg(test)]
mod tests;
