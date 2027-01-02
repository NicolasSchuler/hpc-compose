//! Detached tmux session creation and log-pane dashboard helpers.

use std::path::{Path, PathBuf};
use std::process::Command;

use crate::job::{observations::selected_service_logs, repository::SubmissionRecord};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::term::StyleContext;

/// tmux user option that marks a session as an hpc-compose log dashboard and
/// records what it shows, so a later request reuses only an identical one.
const DASHBOARD_TAG_OPTION: &str = "@hpc-compose-dashboard";

/// Most log panes one dashboard window holds. More services open further
/// windows (`logs-2`, `logs-3`, ...) instead of splitting panes until tmux runs
/// out of space or every pane is too small to read.
const MAX_PANES_PER_WINDOW: usize = 6;

/// What a dashboard session shows: one tracked job's selected service logs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct DashboardIdentity {
    job_id: String,
    compose_file: PathBuf,
    services: Vec<String>,
    lines: usize,
}

impl DashboardIdentity {
    fn new(record: &SubmissionRecord, selected: &[(String, PathBuf)], lines: usize) -> Self {
        Self {
            job_id: record.job_id.clone(),
            compose_file: record.compose_file.clone(),
            services: selected.iter().map(|(name, _)| name.clone()).collect(),
            lines,
        }
    }

    fn tag(&self) -> String {
        serde_json::to_string(self).expect("dashboard identity serializes")
    }

    fn from_tag(raw: &str) -> Option<Self> {
        serde_json::from_str(raw.trim()).ok()
    }

    /// `job 12345: api, worker; last 100 lines`.
    fn describe(&self) -> String {
        format!(
            "job {}: {}; last {} lines",
            self.job_id,
            self.services.join(", "),
            self.lines
        )
    }

    /// Pane title naming both the service and its job.
    fn pane_title(&self, service: &str) -> String {
        format!("{service} (job {})", self.job_id)
    }
}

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

/// tmux argv that labels every pane border of `window` with its pane title.
fn pane_border_option_args(window: &str) -> [[String; 6]; 2] {
    [
        ("pane-border-status", "top"),
        ("pane-border-format", " #{pane_title} "),
    ]
    .map(|(name, value)| ["set-option", "-w", "-t", window, name, value].map(String::from))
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
        .output()
        .is_ok_and(|output| output.status.success())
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
    format!(
        "tail -n {lines} -F -- {}",
        shell_quote_for_tmux_command(path)
    )
}

/// Shows each pane's title on its border. Best effort: tmux before 2.3 lacks
/// these options, and the dashboard still works without them.
fn label_pane_borders(tmux_bin: &str, window: &str) {
    for args in pane_border_option_args(window) {
        let _ = run_tmux(tmux_bin, &args.each_ref().map(String::as_str));
    }
}

/// The dashboard identity recorded on `session`, or `None` when the session
/// carries no readable hpc-compose tag (it was not opened by hpc-compose).
fn read_dashboard_identity(tmux_bin: &str, session: &str) -> Option<DashboardIdentity> {
    let raw = run_tmux_capture(
        tmux_bin,
        &[
            "show-options",
            "-q",
            "-v",
            "-t",
            &session_window_target(session),
            DASHBOARD_TAG_OPTION,
        ],
    )
    .ok()?;
    DashboardIdentity::from_tag(&raw)
}

/// Number of panes across every window of `session`.
fn session_pane_count(tmux_bin: &str, session: &str) -> Result<usize> {
    let panes = run_tmux_capture(
        tmux_bin,
        &[
            "list-panes",
            "-s",
            "-t",
            &session_target(session),
            "-F",
            "#{pane_id}",
        ],
    )?;
    Ok(panes.lines().filter(|line| !line.trim().is_empty()).count())
}

/// The first `NAME-2`, `NAME-3`, ... that no tmux session uses yet.
fn unused_session_name(tmux_bin: &str, session: &str) -> String {
    (2..10)
        .map(|n| format!("{session}-{n}"))
        .find(|candidate| !tmux_session_exists(tmux_bin, candidate))
        .unwrap_or_else(|| format!("{session}-new"))
}

/// Reuses an existing session only when hpc-compose opened it for exactly the
/// requested logs and every pane is still open. Anything else is refused
/// without touching the session, and only a session hpc-compose opened is
/// ever offered for closing.
fn ensure_session_is_reusable(
    tmux_bin: &str,
    session: &str,
    requested: &DashboardIdentity,
) -> Result<()> {
    let tmux = crate::shell_quote::quote_if_needed_for_display(tmux_bin);
    let target = crate::shell_quote::quote(&session_target(session));
    let alternative = unused_session_name(tmux_bin, session);
    let Some(existing) = read_dashboard_identity(tmux_bin, session) else {
        bail!(
            "tmux session '{session}' already exists and was not opened by hpc-compose, so it is left untouched; \
             choose another name, for example --session {alternative}"
        );
    };
    if existing != *requested {
        let same_view = existing.job_id == requested.job_id
            && existing.services == requested.services
            && existing.lines == requested.lines;
        let shown = if same_view {
            format!(
                "{} from {}",
                existing.describe(),
                existing.compose_file.display()
            )
        } else {
            existing.describe()
        };
        let wanted = if same_view {
            format!(
                "{} from {}",
                requested.describe(),
                requested.compose_file.display()
            )
        } else {
            requested.describe()
        };
        bail!(
            "tmux session '{session}' already shows other logs ({shown}); this request is for {wanted}. \
             Attach to the existing dashboard with `{tmux} attach -t {target}`, close it with \
             `{tmux} kill-session -t {target}`, or open this one under another name with --session {alternative}"
        );
    }
    let panes = session_pane_count(tmux_bin, session)?;
    if panes != requested.services.len() {
        bail!(
            "tmux session '{session}' shows {panes} of {} log panes ({}); some were closed or the dashboard \
             was never finished. Close it with `{tmux} kill-session -t {target}` and run the command again, \
             or choose another name with --session {alternative}",
            requested.services.len(),
            requested.describe()
        );
    }
    Ok(())
}

/// `(window id, pane id)` printed by `-P -F '#{window_id} #{pane_id}'`, with
/// `fallback` for either part a tmux build does not report.
fn window_and_pane(printed: &str, fallback: &str) -> (String, String) {
    let mut ids = printed.split_whitespace();
    let window = ids.next().unwrap_or(fallback).to_string();
    let pane = ids.next().map_or_else(|| window.clone(), str::to_string);
    (window, pane)
}

/// Opens one window per [`MAX_PANES_PER_WINDOW`] services, one tailing pane per
/// service, re-tiling after every split so no pane runs out of space.
fn populate_dashboard(
    tmux_bin: &str,
    session: &str,
    identity: &DashboardIdentity,
    selected: &[(String, PathBuf)],
    lines: usize,
    first_window: (String, String),
) -> Result<()> {
    run_tmux(
        tmux_bin,
        &[
            "set-option",
            "-t",
            &session_window_target(session),
            DASHBOARD_TAG_OPTION,
            &identity.tag(),
        ],
    )?;
    let mut first_window = Some(first_window);
    for (window_number, services) in selected.chunks(MAX_PANES_PER_WINDOW).enumerate() {
        let (first_service, first_log) = &services[0];
        let (window, first_pane) = match first_window.take() {
            Some(ids) => ids,
            None => {
                let name = format!("logs-{}", window_number + 1);
                let printed = run_tmux_capture(
                    tmux_bin,
                    &[
                        "new-window",
                        "-d",
                        "-t",
                        &session_window_target(session),
                        "-n",
                        &name,
                        "-P",
                        "-F",
                        "#{window_id} #{pane_id}",
                        &tmux_tail_command(first_log, lines),
                    ],
                )?;
                window_and_pane(&printed, &format!("={session}:{name}"))
            }
        };
        label_pane_borders(tmux_bin, &window);
        run_tmux(
            tmux_bin,
            &[
                "select-pane",
                "-t",
                &first_pane,
                "-T",
                &identity.pane_title(first_service),
            ],
        )?;
        // Split the newest pane so panes keep the service order on screen.
        let mut last_pane = first_pane;
        for (service_name, log_path) in &services[1..] {
            let pane_id = run_tmux_capture(
                tmux_bin,
                &[
                    "split-window",
                    "-t",
                    &last_pane,
                    "-d",
                    "-P",
                    "-F",
                    "#{pane_id}",
                    &tmux_tail_command(log_path, lines),
                ],
            )?;
            if !pane_id.is_empty() {
                last_pane = pane_id;
            }
            run_tmux(
                tmux_bin,
                &[
                    "select-pane",
                    "-t",
                    &last_pane,
                    "-T",
                    &identity.pane_title(service_name),
                ],
            )?;
            run_tmux(tmux_bin, &["select-layout", "-t", &window, "tiled"])?;
        }
        run_tmux(tmux_bin, &["select-layout", "-t", &window, "tiled"])?;
    }
    Ok(())
}

/// Creates the dashboard session. When any later step fails, the partly
/// built session (which this call created) is closed again so a retry never
/// finds an incomplete dashboard.
fn create_dashboard(
    tmux_bin: &str,
    session: &str,
    identity: &DashboardIdentity,
    selected: &[(String, PathBuf)],
    lines: usize,
) -> Result<()> {
    let (_, first_log) = &selected[0];
    // `new-session -s` takes a plain name; every later target is exact.
    let printed = run_tmux_capture(
        tmux_bin,
        &[
            "new-session",
            "-d",
            "-s",
            session,
            "-n",
            "logs",
            "-P",
            "-F",
            "#{window_id} #{pane_id}",
            &tmux_tail_command(first_log, lines),
        ],
    )?;
    let first_window = window_and_pane(&printed, &session_window_target(session));
    if let Err(err) = populate_dashboard(tmux_bin, session, identity, selected, lines, first_window)
    {
        let _ = run_tmux(tmux_bin, &["kill-session", "-t", &session_target(session)]);
        return Err(err.context(format!(
            "failed to open all {} log panes in tmux session '{session}'; the partial session was closed \
             (pass --service to show fewer logs)",
            selected.len()
        )));
    }
    Ok(())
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
    let identity = DashboardIdentity::new(record, &selected, lines);
    let session_name = session.unwrap_or_else(|| format!("hpc-compose-{}", record.job_id));
    if tmux_session_exists(tmux_bin, &session_name) {
        ensure_session_is_reusable(tmux_bin, &session_name, &identity)?;
    } else {
        create_dashboard(tmux_bin, &session_name, &identity, &selected, lines)?;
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
            pane_border_option_args("=demo:"),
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
    fn dashboard_identity_round_trips_through_the_session_tag() {
        let identity = DashboardIdentity {
            job_id: "12345".to_string(),
            compose_file: PathBuf::from("/work/app/compose.yaml"),
            services: vec!["api".to_string(), "worker".to_string()],
            lines: 100,
        };
        assert_eq!(
            DashboardIdentity::from_tag(&format!("{}\n", identity.tag())),
            Some(identity.clone())
        );
        assert_eq!(DashboardIdentity::from_tag(""), None);
        assert_eq!(DashboardIdentity::from_tag("someone else's value"), None);
        assert_eq!(
            identity.describe(),
            "job 12345: api, worker; last 100 lines"
        );
        assert_eq!(identity.pane_title("api"), "api (job 12345)");
    }

    #[test]
    fn printed_window_and_pane_ids_fall_back_to_the_exact_session_target() {
        assert_eq!(
            window_and_pane("@3 %7\n", "=demo:"),
            ("@3".to_string(), "%7".to_string())
        );
        assert_eq!(
            window_and_pane("", "=demo:"),
            ("=demo:".to_string(), "=demo:".to_string())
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
