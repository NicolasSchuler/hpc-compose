//! Concrete outbound notification sink helpers (`macos`, `tmux`, `notify-send`,
//! `ntfy`, `shell_hook`) invoked with bounded wall-clock timeouts and per-host
//! escaping.

use std::process::Command;
use std::time::Duration;

use anyhow::Result;

use crate::config::validate_ntfy_url;
use crate::process::{TimedOutput, run_command_with_timeout};
use crate::sanitize::{escape_pango_markup, escape_tmux_text, sanitize_remote_text};

use super::types::{
    AlertEvent, DispatchContext, DispatchReport, SinkBinaries, SinkTimeouts, released_alert,
    sanitize_alert_event,
};

/// Upper bound in seconds (a `curl --max-time` value) for one ntfy request.
pub(super) const NTFY_TIMEOUT_SECS: u64 = 15;
/// Hard wall-clock cap for external notification sinks (`terminal-notifier`,
/// `osascript`, `tmux`, `notify-send`, `shell_hook`).
pub(super) const SINK_TIMEOUT: Duration = Duration::from_secs(15);
/// Hard wall-clock cap for `curl` (strictly above [`NTFY_TIMEOUT_SECS`] so
/// `curl` exits cleanly on its own timeout first).
pub(super) const NTFY_HARD_TIMEOUT: Duration = Duration::from_secs(NTFY_TIMEOUT_SECS + 5);

/// Formats a value as a double-quoted `curl --config -` parameter so secrets,
/// URLs, headers, and bodies never appear in argv / `ps`.
pub(super) fn curl_config_quote(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' | '\r' => out.push(' '),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn record_sink_result(
    sink: &str,
    result: std::io::Result<TimedOutput>,
    failed_sinks: &mut Vec<String>,
) {
    let problem = match result {
        Ok(out) if out.timed_out => Some("timed out".to_string()),
        Ok(out) if out.status.is_some_and(|s| s.success()) => None,
        Ok(out) => Some(format!(
            "exited with {}",
            out.status
                .and_then(|s| s.code())
                .map_or_else(|| "a signal".to_string(), |c| c.to_string())
        )),
        Err(err) => Some(format!("could not start: {err}")),
    };
    if let Some(problem) = problem {
        eprintln!("hpc-compose-bar: alert sink {sink} {problem}");
        failed_sinks.push(sink.to_string());
    }
}

/// Shared per-alert delivery context passed to each concrete sink helper.
struct SinkCall<'a> {
    bins: &'a SinkBinaries,
    ev: &'a AlertEvent,
    key: &'a str,
    timeout: Duration,
}

/// Concrete sink 1: native macOS notifications (`terminal-notifier` with
/// parameterized `osascript` fallback). Returns `true` when delivered directly.
fn deliver_macos(call: &SinkCall<'_>, report: &mut DispatchReport) -> bool {
    let title = call.ev.title.as_str();
    let body = call.ev.body.as_str();
    // terminal-notifier reads option values through `NSUserDefaults`,
    // which misreads a value that starts with `-`, `[`, `(`, `{`, or
    // `"`. It strips one leading backslash from every value, so the
    // prefix makes any text unambiguous without changing what is shown.
    let mut tn = Command::new(&call.bins.terminal_notifier);
    tn.args([
        "-title",
        &format!("\\{title}"),
        "-message",
        &format!("\\{body}"),
        "-group",
        call.key,
        "-sender",
        "com.apple.Terminal",
    ]);
    let sent = run_command_with_timeout(tn, None, false, call.timeout)
        .is_ok_and(|out| !out.timed_out && out.status.is_some_and(|s| s.success()));
    let delivered = if sent {
        true
    } else {
        let script = "on run argv\ndisplay notification (item 2 of argv) with title (item 1 of argv)\nend run";
        let mut osa = Command::new(&call.bins.osascript);
        osa.args(["-e", script, "--", title, body]);
        run_command_with_timeout(osa, None, false, call.timeout)
            .is_ok_and(|out| !out.timed_out && out.status.is_some_and(|s| s.success()))
    };
    report.sink_invocations += 1;
    delivered
}

/// Concrete sink 2: terminal multiplexer alert (`tmux display-message`).
fn deliver_tmux(call: &SinkCall<'_>, report: &mut DispatchReport, failed_sinks: &mut Vec<String>) {
    // `display-message` expands `#` formats (`#(…)` runs a command)
    // and `%` time conversions; `--` keeps a message that starts with
    // `-` from being read as an option.
    let message = escape_tmux_text(&format!("{}: {}", call.ev.title, call.ev.body));
    let mut tmux = Command::new(&call.bins.tmux);
    tmux.args(["display-message", "--", &message]);
    record_sink_result(
        "tmux",
        run_command_with_timeout(tmux, None, false, call.timeout),
        failed_sinks,
    );
    report.sink_invocations += 1;
}

/// Concrete sink 3: Linux desktop notifications (`notify-send`).
fn deliver_notify_send(
    call: &SinkCall<'_>,
    report: &mut DispatchReport,
    failed_sinks: &mut Vec<String>,
) {
    // Notification servers render notify-send text as Pango markup;
    // `--` keeps a title that starts with `-` from being read as an option.
    let urgency = if call.ev.urgent { "critical" } else { "normal" };
    let mut ns = Command::new(&call.bins.notify_send);
    ns.args([
        "--app-name=hpc-compose-bar",
        &format!("--urgency={urgency}"),
        "--",
        &escape_pango_markup(&call.ev.title),
        &escape_pango_markup(&call.ev.body),
    ]);
    record_sink_result(
        "notify-send",
        run_command_with_timeout(ns, None, false, call.timeout),
        failed_sinks,
    );
    report.sink_invocations += 1;
}

/// Concrete sink 4: laptop-outbound `ntfy` push via `curl --config -`.
fn deliver_ntfy(
    call: &SinkCall<'_>,
    url: &str,
    report: &mut DispatchReport,
    failed_sinks: &mut Vec<String>,
) {
    if validate_ntfy_url(url).is_err() {
        return;
    }
    let priority = if call.ev.urgent { "high" } else { "default" };
    // Pass URL, headers, and body via `--config -` on stdin so private
    // ntfy topic URLs/tokens never appear in `ps` / `/proc/<pid>/cmdline`,
    // and use `data-raw` so a leading `@` never reads a local file.
    let curl_cfg = format!(
        "url = {}\nheader = {}\nheader = {}\nheader = {}\ndata-raw = {}\n",
        curl_config_quote(url.trim()),
        curl_config_quote(&format!("Title: {}", call.ev.title)),
        curl_config_quote(&format!("Priority: {priority}")),
        curl_config_quote(&format!("X-Tag: {}", call.key)),
        curl_config_quote(&call.ev.body),
    );
    let max_time = NTFY_TIMEOUT_SECS.to_string();
    let mut curl = Command::new(&call.bins.curl);
    curl.args([
        "--proto",
        "=https",
        "--tlsv1.2",
        "--max-time",
        &max_time,
        "-fsS",
        "-X",
        "POST",
        "--config",
        "-",
    ]);
    record_sink_result(
        "ntfy",
        run_command_with_timeout(curl, Some(curl_cfg.as_bytes()), false, call.timeout),
        failed_sinks,
    );
    report.sink_invocations += 1;
}

/// Concrete sink 5: argv-only custom local shell hook with env vars + JSON stdin.
fn deliver_shell_hook(
    call: &SinkCall<'_>,
    hook: &[String],
    report: &mut DispatchReport,
    failed_sinks: &mut Vec<String>,
) -> Result<()> {
    let Some((prog, fixed_args)) = hook.split_first() else {
        return Ok(());
    };
    let payload = serde_json::to_string(call.ev)?;
    let mut cmd = Command::new(prog);
    cmd.args(fixed_args)
        .env("HPC_COMPOSE_ALERT_JOB_ID", &call.ev.job_id)
        .env("HPC_COMPOSE_ALERT_PROFILE", &call.ev.profile)
        .env("HPC_COMPOSE_ALERT_KIND", &call.ev.kind)
        .env("HPC_COMPOSE_ALERT_DEDUP_KEY", call.key);
    let result = run_command_with_timeout(cmd, Some(payload.as_bytes()), false, call.timeout);
    if result.is_ok() {
        report.sink_invocations += 1;
    }
    record_sink_result("shell_hook", result, failed_sinks);
    Ok(())
}

/// Delivers one prepared batch of alerts across all enabled concrete sinks and
/// appends non-macOS-delivered releases into `report.released_alerts`.
pub(super) fn deliver_dispatch_batch(
    dispatch_batch: Vec<(String, AlertEvent)>,
    ctx: &DispatchContext<'_>,
    timeouts: SinkTimeouts,
    report: &mut DispatchReport,
) -> Result<()> {
    let DispatchContext {
        sinks,
        now_unix,
        bins,
        ..
    } = *ctx;
    let SinkTimeouts {
        sink: sink_timeout,
        ntfy: ntfy_timeout,
    } = timeouts;
    for (raw_key, raw_ev) in dispatch_batch {
        report.dispatched_events += 1;
        let ev = sanitize_alert_event(&raw_ev);
        let key = sanitize_remote_text(&raw_key);
        let sink_call = SinkCall {
            bins,
            ev: &ev,
            key: &key,
            timeout: sink_timeout,
        };

        let macos_desktop_delivered = if sinks.macos {
            deliver_macos(&sink_call, report)
        } else {
            false
        };

        let mut failed_sinks: Vec<String> = Vec::new();
        if sinks.terminal {
            deliver_tmux(&sink_call, report, &mut failed_sinks);
        }
        if sinks.linux_notify {
            deliver_notify_send(&sink_call, report, &mut failed_sinks);
        }
        if let Some(url) = sinks.ntfy_url.as_deref() {
            let ntfy_call = SinkCall {
                timeout: ntfy_timeout,
                ..sink_call
            };
            deliver_ntfy(&ntfy_call, url, report, &mut failed_sinks);
        }
        if let Some(hook) = sinks.shell_hook.as_ref() {
            deliver_shell_hook(&sink_call, hook, report, &mut failed_sinks)?;
        }
        if sinks.macos && !macos_desktop_delivered {
            // The macOS app may still post it from `banner_alerts`.
            eprintln!("hpc-compose-bar: alert sink macos could not post the notification");
            failed_sinks.push("macos".to_string());
        }
        // Only hand the alert to `snapshot.banner_alerts` (the macOS menu-bar
        // app's native banner feed) when this poll did NOT already deliver a
        // macOS desktop notification directly, preventing duplicate banners.
        if !macos_desktop_delivered {
            report.released_alerts.push(released_alert(
                &key,
                &ev,
                &ev.title,
                &ev.body,
                now_unix,
                failed_sinks,
            ));
        }
    }
    Ok(())
}
