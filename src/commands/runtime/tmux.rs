use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};
use hpc_compose::job::{SubmissionRecord, selected_service_logs};

fn shell_quote_for_tmux_command(value: &Path) -> String {
    let raw = value.to_string_lossy();
    crate::shell_quote::quote_always_with_backslash_apostrophe(&raw)
}

fn ensure_tmux_available(tmux_bin: &str) -> Result<()> {
    let output = Command::new(tmux_bin)
        .arg("-V")
        .output()
        .with_context(|| format!("failed to execute tmux binary '{tmux_bin}'"))?;
    if !output.status.success() {
        bail!(
            "tmux binary '{}' is not usable: {}",
            tmux_bin,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(())
}

fn tmux_session_exists(tmux_bin: &str, session: &str) -> bool {
    Command::new(tmux_bin)
        .args(["has-session", "-t", session])
        .status()
        .is_ok_and(|status| status.success())
}

fn run_tmux(tmux_bin: &str, args: &[&str]) -> Result<()> {
    let output = Command::new(tmux_bin)
        .args(args)
        .output()
        .with_context(|| format!("failed to execute tmux binary '{tmux_bin}'"))?;
    if output.status.success() {
        return Ok(());
    }
    bail!(
        "tmux command failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
}

fn run_tmux_capture(tmux_bin: &str, args: &[&str]) -> Result<String> {
    let output = Command::new(tmux_bin)
        .args(args)
        .output()
        .with_context(|| format!("failed to execute tmux binary '{tmux_bin}'"))?;
    if output.status.success() {
        return Ok(String::from_utf8_lossy(&output.stdout).trim().to_string());
    }
    bail!(
        "tmux command failed: {}",
        String::from_utf8_lossy(&output.stderr).trim()
    );
}

pub(crate) fn tmux_tail_command(path: &Path, lines: usize) -> String {
    format!("tail -n {lines} -F {}", shell_quote_for_tmux_command(path))
}

pub(crate) fn open_tmux_dashboard(
    record: &SubmissionRecord,
    service: Option<&str>,
    tmux_bin: &str,
    session: Option<String>,
    no_attach: bool,
    lines: usize,
) -> Result<String> {
    ensure_tmux_available(tmux_bin)?;
    let selected = selected_service_logs(record, service)?;
    if selected.is_empty() {
        bail!(
            "tracked job {} does not contain any service logs",
            record.job_id
        );
    }
    let session_name = session.unwrap_or_else(|| format!("hpc-compose-{}", record.job_id));
    if !tmux_session_exists(tmux_bin, &session_name) {
        let mut services = selected.iter();
        let (first_service, first_log) = services.next().expect("checked non-empty");
        let first_cmd = tmux_tail_command(first_log, lines);
        run_tmux(
            tmux_bin,
            &[
                "new-session",
                "-d",
                "-s",
                &session_name,
                "-n",
                "logs",
                &first_cmd,
            ],
        )?;
        run_tmux(
            tmux_bin,
            &[
                "select-pane",
                "-t",
                &format!("{session_name}:0.0"),
                "-T",
                first_service,
            ],
        )?;
        for (service_name, log_path) in services {
            let command = tmux_tail_command(log_path, lines);
            let pane_id = run_tmux_capture(
                tmux_bin,
                &[
                    "split-window",
                    "-t",
                    &format!("{session_name}:0"),
                    "-d",
                    "-P",
                    "-F",
                    "#{pane_id}",
                    &command,
                ],
            )?;
            let target = if pane_id.is_empty() {
                format!("{session_name}:0")
            } else {
                pane_id
            };
            run_tmux(
                tmux_bin,
                &["select-pane", "-t", &target, "-T", service_name],
            )?;
        }
        run_tmux(
            tmux_bin,
            &["select-layout", "-t", &format!("{session_name}:0"), "tiled"],
        )?;
    }
    if !no_attach {
        let status = Command::new(tmux_bin)
            .args(["attach-session", "-t", &session_name])
            .status()
            .with_context(|| format!("failed to execute tmux binary '{tmux_bin}'"))?;
        if !status.success() {
            bail!("tmux attach-session failed with exit status {status}");
        }
    }
    Ok(session_name)
}
