//! Fail-closed 0-packet 2FA fetch guard, keepalive policy enforcement,
//! `audit.jsonl` command logger, and `hpc-compose --format json` poller.
//!
//! Prior-art attribution (MIT License): adapts the local `ssh -O check` +
//! `ProxyCommand=/usr/bin/false` guard pattern from SlurmHUD and command audit
//! log + explicit keepalive cap pattern from SlurmBar.

mod mux;
mod next_command;
mod parse;
mod poll;
#[cfg(test)]
mod tests;
mod wire;

pub use crate::process::{AuditLogEntry, redact_ssh_argv};
pub use crate::shell::{FAIL_CLOSED_MUX_SSH_OPTS, build_fail_closed_ssh_opts, split_shell_words};
pub use parse::parse_jobs_list_payload;
pub use poll::{
    PollOutcome, keepalive_allows_poll, poll_all_projects, poll_all_projects_with_lock,
};
