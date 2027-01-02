//! Runtime command handlers organized by single-purpose command modules.
//!
//! Cross-cutting helpers live in Layer-0 leaves (`common`, `resources`,
//! `secrets`, `tmux`, `notebook_promote`, `prompt`) and staged pipeline
//! helpers (`pipeline`, `submission`, `local`) so command modules import
//! sibling-directly with no facade back-edges.

mod common;
pub(crate) mod notebook;
pub(crate) mod notebook_promote;
mod pipeline;
mod resources;
mod submission;

// Command-family submodules.
mod artifacts;
mod cancel;
mod clean;
pub(crate) mod debug;
mod dev;
mod diff;
mod exec;
mod jobs;
mod local;
mod logs_events;
pub(crate) mod prompt;
pub(crate) mod pull;
pub(crate) mod reach;
mod remote;
#[cfg(test)]
mod remote_tests;
mod restart;
mod run_receipt;
mod secrets;
mod smoke_test;
mod stats;
mod status;
mod tmux;
mod up;

pub(crate) use crate::remote::{
    RemoteFollowupTarget, RemoteHostCaptureOutcome, apply_login_user,
    effective_remote_ssh_opts_for_context, resolve_remote_host, run_remote_host_command_capture,
    ssh_opts_string_with_extra,
};
pub(crate) use artifacts::{ArtifactsOptions, artifacts, artifacts_verify};
pub(crate) use cancel::{
    CancelMode, CancelTarget, TeardownOptions, cancel, cancel_confirmation_action,
    cancel_confirmation_details,
};
pub(crate) use clean::{
    CleanOptions, build_clean_report, clean_confirmation_details, finish_clean,
};
pub(crate) use common::{
    DiffOutputFormat, JobsExportAction, JobsExportCliOptions, MetricsOverrides, PrepareFlags,
};
pub(crate) use debug::{DebugOptions, debug};
pub(crate) use dev::{DevOptions, dev};
pub(crate) use diff::{DiffMatrixOptions, DiffOptions, diff, diff_against_spec, diff_matrix};
pub(crate) use exec::{
    RunEphemeralOptions, RunServiceOptions, RunWatchOptions, alloc, run_ephemeral, run_service,
    shell, shell_service,
};
pub(crate) use jobs::{
    JobsListOptions, JobsTrendsCliOptions, jobs_export, jobs_list_all_profiles,
    jobs_list_with_options, jobs_trends,
};
pub(crate) use logs_events::{EventsOptions, LogsOptions, LogsTmuxOptions, events, logs};
pub(crate) use notebook::{NotebookKind, NotebookLaunchOptions, notebook};
pub(crate) use pull::pull;
pub(crate) use reach::{
    ReachMode, ReachOptions, ReachPorts, reach_with_options, remote_reach_with_options,
};
pub(crate) use remote::{
    FollowupAdjustments, RemoteUpOptions, WatchRemoteForwarding, maybe_remote_followup,
    print_comparison_input, remote_diff_against_spec, remote_followup, remote_followup_to,
    remote_jobs_export, remote_login, remote_logout, remote_status, remote_up,
};
pub(crate) use resources::ResourceCliOptions;
pub(crate) use restart::{RestartCliOptions, restart};
pub(crate) use run_receipt::EndOfRunReceipt;
pub(crate) use smoke_test::{SmokeMode, SmokeTestOptions, smoke_test};
pub(crate) use stats::{StatsCommandOptions, StatsRenderOptions, metrics_probe, stats};
pub(crate) use status::{StatusOptions, WatchCommandOptions, ps, status_with_offline, watch};
pub(crate) use up::{UpOptions, WatchOptions, up};

#[cfg(test)]
mod tests;
