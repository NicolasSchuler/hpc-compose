//! Thin CLI orchestration for remote cluster delegation and SSH ControlMaster
//! session commands (`up --remote`, `remote status|login|logout`, remote
//! follow-ups, `diff --remote --against-spec`, and `jobs export --remote`).
//!
//! All non-presentation SSH/rsync transport, staging, probing, capture, and
//! session mechanics live in Layer-2 [`crate::remote`].

mod export;
mod followup;
mod session;
mod spec_diff;
mod up;

#[cfg(test)]
mod tests;

pub(crate) use export::remote_jobs_export;
pub(crate) use followup::{
    FollowupAdjustments, WatchRemoteForwarding, maybe_remote_followup, remote_followup,
    remote_followup_to, run_remote_followup_capture,
};
pub(crate) use session::{remote_login, remote_logout, remote_status};
pub(crate) use spec_diff::{print_comparison_input, remote_diff_against_spec};
pub(crate) use up::{RemoteUpOptions, remote_up};
