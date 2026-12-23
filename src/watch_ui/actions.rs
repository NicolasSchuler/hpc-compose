//! Control requests, command hints and clipboard actions.

use super::input::{CopyKey, WatchKey};
use crate::job::observations::{JobState, SchedulerStatus};
use crate::job::repository::{SubmissionBackend, SubmissionRecord, runtime_job_root_for_record};
use crate::output::HintContext;
use crate::shell_quote::quote_if_needed_for_display;
#[cfg(not(test))]
use anyhow::Context;
use anyhow::Result;
#[cfg(not(test))]
use std::io::{self, Write};
use std::path::PathBuf;

/// How `c` can end the job in its current state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StopMode {
    /// The job's supervisor runs and reads control requests.
    Graceful,
    /// The job is queued: it has no supervisor, and a control request would
    /// be deleted when it starts. Only Slurm can take it out of the queue.
    Withdraw,
    /// Neither applies yet; says why.
    NotYet(&'static str),
}

/// The one rule for what `c` and `r` may do, shared by the footer, the help,
/// the prompt and the check right before sending.
pub(super) fn stop_mode(record: &SubmissionRecord, scheduler: &SchedulerStatus) -> StopMode {
    if record.backend == SubmissionBackend::Local {
        return StopMode::Graceful;
    }
    match JobState::parse(&scheduler.state) {
        JobState::Configuring => StopMode::NotYet("the job is starting; try again once it runs"),
        JobState::WaitingForScheduler => {
            StopMode::NotYet("Slurm does not list the job yet; try again in a moment")
        }
        state if state.is_queued() => StopMode::Withdraw,
        _ => StopMode::Graceful,
    }
}

/// Whether a service can be restarted: only a running supervisor reads the
/// request.
pub(super) fn restart_supported(record: &SubmissionRecord, scheduler: &SchedulerStatus) -> bool {
    stop_mode(record, scheduler) == StopMode::Graceful
}

/// Writes a file-based restart request for `service` under the job's shared
/// control directory (`<job_root>/control`, or `dev-control` for `hpc-compose dev`).
pub(super) fn request_service_restart(record: &SubmissionRecord, service: &str) -> Result<PathBuf> {
    let job_root = runtime_job_root_for_record(record);
    let control_dir = crate::runtime_control::control_dir_for_job_root(
        &job_root,
        record.backend == SubmissionBackend::Local,
    );
    crate::runtime_control::write_restart_request(&control_dir, [service])
}

/// The command a copy-menu key puts on the clipboard, with a short label
/// for the notice. Log lines are copied by the session, not here.
/// Whether a copy-menu command only works against a live job (it reads
/// from the cluster or opens a shell in the allocation).
pub(super) fn copy_key_is_live_only(key: CopyKey) -> bool {
    matches!(key, CopyKey::Artifacts | CopyKey::Pull | CopyKey::Shell)
}

pub(super) fn copy_menu_command(
    key: CopyKey,
    record: &SubmissionRecord,
    service: Option<&str>,
    hint_context: &HintContext,
    archive_mode: bool,
) -> Result<(String, &'static str), &'static str> {
    let job_id = Some(record.job_id.as_str());
    let live_only = |text: String, label| {
        if archive_mode {
            Err("archive replay: live cluster actions disabled")
        } else {
            Ok((text, label))
        }
    };
    let hint = |key| command_hint_for_key_with_context(key, record, service, hint_context);
    match key {
        CopyKey::Logs => Ok((hint(WatchKey::LogsHint), "logs command")),
        CopyKey::Stats => Ok((hint(WatchKey::StatsHint), "stats command")),
        CopyKey::Debug => Ok((hint(WatchKey::DebugHint), "debug command")),
        CopyKey::Artifacts => live_only(
            hint_context.format_command("artifacts", job_id, &["--tarball".to_string()]),
            "artifacts command",
        ),
        CopyKey::Pull => live_only(
            hint_context.format_command("pull", job_id, &[]),
            "pull command",
        ),
        CopyKey::Shell => match service {
            None => Err("shell: no service selected"),
            Some(_) => live_only(hint(WatchKey::ShellHint), "shell command"),
        },
        CopyKey::LogLine => Err("log lines are copied from the log pane"),
        CopyKey::Cancel => Err("copy menu closed"),
    }
}

pub(super) fn command_hint_for_key_with_context(
    key: WatchKey,
    record: &SubmissionRecord,
    selected_service: Option<&str>,
    hint_context: &HintContext,
) -> String {
    match key {
        WatchKey::DebugHint => hint_context.format_command("debug", Some(&record.job_id), &[]),
        WatchKey::LogsHint => {
            let mut extra = Vec::new();
            if let Some(service) = selected_service {
                extra.push("--service".to_string());
                extra.push(quote_if_needed_for_display(service));
            }
            extra.push("--lines".to_string());
            extra.push("200".to_string());
            hint_context.format_command("logs", Some(&record.job_id), &extra)
        }
        WatchKey::StatsHint => hint_context.format_command("stats", Some(&record.job_id), &[]),
        WatchKey::ExportHint => {
            if hint_context.archive_root.is_some() {
                hint_context.format_command(
                    "status",
                    Some(&record.job_id),
                    &["--verify".to_string()],
                )
            } else {
                let mut extra = vec![
                    "--jobs".to_string(),
                    quote_if_needed_for_display(&record.job_id),
                    "--out".to_string(),
                    quote_if_needed_for_display(&format!("./export-{}", record.job_id)),
                ];
                if let Some(remote) = hint_context.remote.as_deref() {
                    let mut parts = vec![
                        "hpc-compose".to_string(),
                        "jobs".to_string(),
                        "export".to_string(),
                        format!("--remote={}", quote_if_needed_for_display(remote)),
                    ];
                    parts.append(&mut extra);
                    parts.join(" ")
                } else {
                    let mut parts = vec![
                        "hpc-compose".to_string(),
                        "jobs".to_string(),
                        "export".to_string(),
                    ];
                    parts.append(&mut extra);
                    parts.join(" ")
                }
            }
        }
        WatchKey::ShellHint => {
            let mut extra = Vec::new();
            if let Some(service) = selected_service {
                extra.push("--service".to_string());
                extra.push(quote_if_needed_for_display(service));
            }
            hint_context.format_command("shell", Some(&record.job_id), &extra)
        }
        _ => String::new(),
    }
}

#[cfg(test)]
pub(super) fn command_hint_for_key(
    key: WatchKey,
    record: &SubmissionRecord,
    selected_service: Option<&str>,
) -> String {
    let ctx = HintContext::from_record(record);
    command_hint_for_key_with_context(key, record, selected_service, &ctx)
}

/// Standard base64 encoding with padding. Inlined to avoid a dependency for the
/// single OSC 52 use site.
pub(super) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Builds an OSC 52 "set clipboard" escape sequence. Modern terminals (and tmux
/// with `set-clipboard on`) honor this even over SSH, so it needs no host-side
/// clipboard tool.
pub(super) fn osc52_sequence(text: &str) -> String {
    format!("\u{1b}]52;c;{}\u{7}", base64_encode(text.as_bytes()))
}

/// Copies `text` to the system clipboard via OSC 52. The escape is out-of-band
/// (no cursor movement or visible output), so it is safe to emit mid-frame.
#[cfg(not(test))]
pub(super) fn copy_to_clipboard(text: &str) -> Result<()> {
    let mut stdout = io::stdout();
    write!(stdout, "{}", osc52_sequence(text)).context("failed to write clipboard sequence")?;
    stdout.flush().context("failed to flush clipboard sequence")
}

#[cfg(test)]
pub(super) fn copy_to_clipboard(text: &str) -> Result<()> {
    let _ = osc52_sequence(text);
    Ok(())
}
