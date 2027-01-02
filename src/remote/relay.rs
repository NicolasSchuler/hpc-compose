//! Relay delegated remote process output while retaining the scheduler
//! submission acknowledgement.

use crate::domain::extract_human_sbatch_job_id;
use anyhow::{Context, Result};
use std::io::{self, Read, Write};
use std::process::{Command, Stdio};

/// Runs the delegated `up` over ssh, relaying its stdout and stderr back live
/// while capturing the submitted job id so the follow-up hints can carry the
/// real id instead of a `<job-id>` placeholder. The id comes from the remote
/// result line (`✓ Job <id> submitted`, `+ Job <id> submitted` in ASCII mode)
/// or from raw sbatch chatter (`Submitted batch job <id>`), which the remote
/// `up` echoes on stderr; a stdout match wins over a stderr one.
pub(crate) fn run_delegate_capturing_job_id(
    ssh_bin: &str,
    ssh_args: &[String],
) -> Result<(std::process::ExitStatus, Option<String>)> {
    let mut child = Command::new(ssh_bin)
        .args(ssh_args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("failed to run ssh")?;
    let stderr_relay = child
        .stderr
        .take()
        .map(|pipe| std::thread::spawn(move || relay_capturing_job_id(pipe, io::stderr())));
    let stdout_job_id = match child.stdout.take() {
        Some(pipe) => relay_capturing_job_id(pipe, io::stdout())
            .context("failed to read delegated hpc-compose output")?,
        None => None,
    };
    let stderr_job_id = stderr_relay
        .and_then(|handle| handle.join().ok())
        .and_then(Result::ok)
        .flatten();
    let status = child.wait().context("failed to wait for delegated ssh")?;
    Ok((status, stdout_job_id.or(stderr_job_id)))
}

/// Upper bound on the bytes of one line retained for job-id scanning; the
/// relay itself forwards every byte regardless.
const DELEGATE_SCAN_LINE_BYTES: usize = 16 * 1024;

/// Forwards `pipe` to `sink` chunk by chunk (so remote progress without a
/// trailing newline still appears promptly) and returns the first job id
/// found on a complete line.
fn relay_capturing_job_id(mut pipe: impl Read, mut sink: impl Write) -> io::Result<Option<String>> {
    let mut job_id = None;
    let mut line = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let read = match pipe.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => read,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        };
        let _ = sink.write_all(&chunk[..read]);
        let _ = sink.flush();
        for &byte in &chunk[..read] {
            if byte == b'\n' {
                if job_id.is_none() {
                    job_id = delegated_job_id_from_line(&String::from_utf8_lossy(&line));
                }
                line.clear();
            } else if line.len() < DELEGATE_SCAN_LINE_BYTES {
                line.push(byte);
            }
        }
    }
    if job_id.is_none() && !line.is_empty() {
        job_id = delegated_job_id_from_line(&String::from_utf8_lossy(&line));
    }
    Ok(job_id)
}

/// Extracts a Slurm job id from one line of delegated `up` output: the legacy
/// `Submitted batch job <digits>` (anywhere in the line) or the result line
/// `Job <digits> submitted`, optionally led by a status glyph and wrapped in
/// ANSI color codes.
pub(super) fn delegated_job_id_from_line(line: &str) -> Option<String> {
    let plain = strip_ansi_escapes(line);
    if let Some(job_id) = extract_human_sbatch_job_id(&plain) {
        return Some(job_id.to_string());
    }
    let tokens = plain.split_whitespace().collect::<Vec<_>>();
    let start = match tokens.first() {
        Some(&"Job") => 0,
        Some(glyph) if !glyph.chars().any(|ch| ch.is_ascii_alphanumeric()) => 1,
        _ => return None,
    };
    match tokens.get(start..start + 3) {
        Some(["Job", id, "submitted"])
            if !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Some((*id).to_string())
        }
        _ => None,
    }
}

/// Removes ANSI CSI escape sequences (`ESC [ ... final-byte`) from `text`.
fn strip_ansi_escapes(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
            continue;
        }
        out.push(ch);
    }
    out
}
