use std::path::Path;
use std::process::Command;

use anyhow::{Context, Result, bail};
use hpc_compose::job::{SubmissionRecord, selected_service_logs};

use crate::term::StyleContext;

fn shell_quote_for_tmux_command(value: &Path) -> String {
    let raw = value.to_string_lossy();
    crate::shell_quote::quote_always_with_backslash_apostrophe(&raw)
}

/// Exact-match tmux target for `session` (`=name`), so `hpc-compose-12` never
/// resolves to `hpc-compose-123` by tmux's prefix matching.
pub(crate) fn session_target(session: &str) -> String {
    format!("={session}")
}

/// Exact-match target for the current window and active pane of `session`
/// (`=name:`). Leaving the window and pane empty keeps the target valid for
/// users who set `base-index` or `pane-base-index` to 1.
fn session_window_target(session: &str) -> String {
    format!("={session}:")
}

/// Whether this process already runs inside a tmux client, where a nested
/// `attach-session` fails and `switch-client` must be used instead.
fn inside_tmux() -> bool {
    std::env::var_os("TMUX").is_some_and(|value| !value.is_empty())
}

/// tmux subcommand that brings the dashboard session to the foreground.
fn client_subcommand(inside_tmux: bool) -> &'static str {
    if inside_tmux {
        "switch-client"
    } else {
        "attach-session"
    }
}

/// Full tmux argv that brings `session` to the foreground.
fn client_args(session: &str, inside_tmux: bool) -> [String; 3] {
    [
        client_subcommand(inside_tmux).to_string(),
        "-t".to_string(),
        session_target(session),
    ]
}

/// tmux argv that labels every pane border with its service title.
fn pane_border_option_args(session: &str) -> [[String; 6]; 2] {
    let target = session_window_target(session);
    [
        ("pane-border-status", "top"),
        ("pane-border-format", " #{pane_title} "),
    ]
    .map(|(name, value)| ["set-option", "-w", "-t", target.as_str(), name, value].map(String::from))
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
        .args(["has-session", "-t", &session_target(session)])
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

/// Shows each pane's service title on its border. Best effort: tmux before
/// 2.3 lacks these options, and the dashboard still works without them.
fn label_pane_borders(tmux_bin: &str, session: &str) {
    for args in pane_border_option_args(session) {
        let _ = run_tmux(tmux_bin, &args.each_ref().map(String::as_str));
    }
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
        let window_target = session_window_target(&session_name);
        let mut services = selected.iter();
        let (first_service, first_log) = services.next().expect("checked non-empty");
        let first_cmd = tmux_tail_command(first_log, lines);
        // `new-session -s` takes a plain name; every later target is exact.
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
        label_pane_borders(tmux_bin, &session_name);
        run_tmux(
            tmux_bin,
            &["select-pane", "-t", &window_target, "-T", first_service],
        )?;
        for (service_name, log_path) in services {
            let command = tmux_tail_command(log_path, lines);
            let pane_id = run_tmux_capture(
                tmux_bin,
                &[
                    "split-window",
                    "-t",
                    &window_target,
                    "-d",
                    "-P",
                    "-F",
                    "#{pane_id}",
                    &command,
                ],
            )?;
            let target = if pane_id.is_empty() {
                window_target.clone()
            } else {
                pane_id
            };
            run_tmux(
                tmux_bin,
                &["select-pane", "-t", &target, "-T", service_name],
            )?;
        }
        run_tmux(tmux_bin, &["select-layout", "-t", &window_target, "tiled"])?;
    }
    if !no_attach {
        let args = client_args(&session_name, inside_tmux());
        let status = Command::new(tmux_bin)
            .args(&args)
            .status()
            .with_context(|| format!("failed to execute tmux binary '{tmux_bin}'"))?;
        if !status.success() {
            bail!("tmux {} failed with exit status {status}", args[0]);
        }
    }
    Ok(session_name)
}

/// Lines printed under `logs --tmux --no-attach`: the session name plus
/// copy-pasteable attach (or switch, when already inside tmux), detach, and
/// stop hints. Commands stay unstyled so they can be copied verbatim.
fn detached_dashboard_lines(
    tmux_bin: &str,
    session: &str,
    inside_tmux: bool,
    style: &StyleContext,
) -> Vec<String> {
    let tmux = crate::shell_quote::quote_if_needed_for_display(tmux_bin);
    let target = crate::shell_quote::quote(&session_target(session));
    let (open_label, open_command) = if inside_tmux {
        ("switch:", format!("{tmux} switch-client -t {target}"))
    } else {
        ("attach:", format!("{tmux} attach -t {target}"))
    };
    vec![
        format!("tmux session: {session}"),
        format!("  {} {open_command}", style.muted(open_label)),
        format!(
            "  {} Ctrl-b d {}",
            style.muted("detach:"),
            style.muted("(your tmux prefix, then d)")
        ),
        format!(
            "  {}   {tmux} kill-session -t {target}",
            style.muted("stop:")
        ),
    ]
}

/// Prints the session name and attach/detach/stop hints for a dashboard
/// opened with `--no-attach`.
pub(crate) fn print_detached_dashboard_hints(tmux_bin: &str, session: &str) {
    for line in detached_dashboard_lines(tmux_bin, session, inside_tmux(), &StyleContext::stdout())
    {
        println!("{line}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_targets_use_exact_match_prefix() {
        assert_eq!(session_target("hpc-compose-12"), "=hpc-compose-12");
        assert_eq!(session_window_target("custom"), "=custom:");
    }

    #[test]
    fn client_args_switch_inside_tmux_and_attach_outside() {
        assert_eq!(
            client_args("hpc-compose-12", false),
            ["attach-session", "-t", "=hpc-compose-12"].map(String::from)
        );
        assert_eq!(
            client_args("hpc-compose-12", true),
            ["switch-client", "-t", "=hpc-compose-12"].map(String::from)
        );
    }

    #[test]
    fn pane_border_options_show_service_titles_on_the_session_window() {
        assert_eq!(
            pane_border_option_args("demo"),
            [
                [
                    "set-option",
                    "-w",
                    "-t",
                    "=demo:",
                    "pane-border-status",
                    "top"
                ],
                [
                    "set-option",
                    "-w",
                    "-t",
                    "=demo:",
                    "pane-border-format",
                    " #{pane_title} ",
                ],
            ]
            .map(|args| args.map(String::from))
        );
    }

    #[test]
    fn detached_hints_quote_the_exact_target_for_copy_paste() {
        let style = StyleContext::plain();
        assert_eq!(
            detached_dashboard_lines("tmux", "hpc-compose-12", false, &style),
            vec![
                "tmux session: hpc-compose-12".to_string(),
                "  attach: tmux attach -t '=hpc-compose-12'".to_string(),
                "  detach: Ctrl-b d (your tmux prefix, then d)".to_string(),
                "  stop:   tmux kill-session -t '=hpc-compose-12'".to_string(),
            ]
        );
        let nested = detached_dashboard_lines("/opt/tmux bin/tmux", "custom", true, &style);
        assert_eq!(
            nested[1],
            "  switch: '/opt/tmux bin/tmux' switch-client -t '=custom'"
        );
        assert_eq!(
            nested[3],
            "  stop:   '/opt/tmux bin/tmux' kill-session -t '=custom'"
        );
    }
}
