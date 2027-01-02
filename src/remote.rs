//! Layer-2 SSH/rsync transport, ControlMaster session management, staging,
//! remote binary probing/installation, and non-interactive command capture.
//!
//! Submodules form a strict acyclic DAG with zero CLI or presentation imports:
//!
//! - Layer 0 leaves: `ssh_opts`, `probe_cache`, `relay`, `command`
//! - Layer 1: `transport` (depends only on `ssh_opts`)
//! - Layer 2: `staging`, `install`
//! - Layer 3: `sync`, `capture`, `session`

mod capture;
mod command;
mod install;
mod probe_cache;
mod relay;
mod session;
mod ssh_opts;
mod staging;
mod sync;
#[cfg(test)]
mod tests;
mod transport;

pub(crate) use capture::{
    RemoteHostCaptureOutcome, SSH_REMOTE_CAPTURE_TIMEOUT, prepare_followup_ssh_opts,
    run_remote_host_command_capture, run_remote_host_command_capture_with_options,
};
pub(crate) use command::{
    FollowupArgRewrite, FollowupEnvDefaults, RemoteCommandBuilder,
    build_remote_command_many_with_env, combine_remote_env_prefix, format_remote_ssh_preview,
    forwarded_global_flags, rewrite_followup_args_many, validate_forwarded_job_id,
};
pub(crate) use install::{
    InstallPolicy, REMOTE_INSTALL_ENV, RemoteInstallEvent, ensure_remote_binary, format_version,
    manual_install_hint, parse_version, probe_remote_binary, resolve_install_policy,
};
pub(crate) use relay::run_delegate_capturing_job_id;
pub(crate) use session::{
    close_remote_session, open_remote_login_session, probe_remote_session_status,
    resolve_remote_session_targets,
};
pub(crate) use ssh_opts::{
    CONTROL_MASTER_SSH_OPTS, OTP_MULTIPLEX_NOTE, control_master_opts_str, ssh_forward_command,
    ssh_forward_command_with_opts, ssh_opts_string_with_extra,
};
pub(crate) use staging::{
    LocalStagingGuard, REMOTE_USER_ENV, RemoteFollowupTarget, RemoteStagingGuard, apply_login_user,
    remote_stage_path_with_base, remote_stage_root, resolve_remote_host,
    stage_relative_compose_files, validate_remote_destination,
};
pub(crate) use sync::{
    RsyncProgress, build_rsync_args, build_rsync_ssh_transport, choose_rsync_progress,
    parse_rsync_deletions, remote_deletion_details, remote_protect_filters_for_spec,
    rendered_script_protect_filter, rsync_preview_args, rsync_supports_info_progress2,
    run_live_rsync, without_rsync_delete,
};
pub(crate) use transport::{
    RemoteUnreachableReason, TimedCommandOutput, build_base_ssh_args, build_interactive_ssh_args,
    child_status_result, effective_remote_ssh_opts_for_context, ensure_control_master_dir,
    run_command_output_with_timeout,
};
