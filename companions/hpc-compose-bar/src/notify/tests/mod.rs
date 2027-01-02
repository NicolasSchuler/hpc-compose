//! Shared test helpers and topical unit test submodules for `notify`.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use crate::config::{NotificationSinksConfig, QuietHoursConfig};
use crate::fetch_guard::PollOutcome;
use crate::snapshot::{
    AlertTransition, SessionTransition, SessionTransitionKind, demo_snapshot, read_snapshot,
    retain_banner_alerts, write_snapshot_atomic,
};
#[cfg(unix)]
use crate::test_support::write_test_script;

use super::ledger::LEDGER_FILE;
use super::*;

mod dispatch;
mod ledger;
mod sinks;

fn write_recorder(dir: &Path, name: &str, log_path: &Path) -> String {
    let bin = dir.join(name);
    let script = format!(
        "#!/bin/sh\nprintf '%s:%s\\n' '{}' \"$*\" >> '{}'\n",
        name,
        log_path.display()
    );
    write_test_script(&bin, &script);
    bin.display().to_string()
}

/// Fake sink binary that logs each argument on its own line, so an
/// argument containing a newline would show up as an extra line.
fn write_arg_recorder(dir: &Path, name: &str) -> (String, PathBuf) {
    let bin = dir.join(name);
    let log = dir.join(format!("{name}.args"));
    let script = format!(
        "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done >> '{}'\n",
        log.display()
    );
    write_test_script(&bin, &script);
    (bin.display().to_string(), log)
}

/// Fake sink binary that logs each argument on its own line AND captures
/// stdin into a separate file (used for `curl --config -` verification).
fn write_arg_and_stdin_recorder(dir: &Path, name: &str) -> (String, PathBuf, PathBuf) {
    let bin = dir.join(name);
    let args_log = dir.join(format!("{name}.args"));
    let stdin_log = dir.join(format!("{name}.stdin"));
    let script = format!(
        "#!/bin/sh\nfor arg in \"$@\"; do printf '%s\\n' \"$arg\"; done >> '{}'\ncat >> '{}'\n",
        args_log.display(),
        stdin_log.display()
    );
    write_test_script(&bin, &script);
    (bin.display().to_string(), args_log, stdin_log)
}

/// Fake shell hook that logs the JSON payload it reads, one per line.
fn write_stdin_recorder(dir: &Path, name: &str) -> (String, PathBuf) {
    let bin = dir.join(name);
    let log = dir.join(format!("{name}.stdin"));
    let script = format!("#!/bin/sh\n{{ cat; echo; }} >> '{}'\n", log.display());
    write_test_script(&bin, &script);
    (bin.display().to_string(), log)
}

fn read_lines(log: &Path) -> Vec<String> {
    fs::read_to_string(log)
        .unwrap_or_default()
        .lines()
        .map(str::to_string)
        .collect()
}

const DAYTIME: u16 = 14 * 60;
const NIGHT: u16 = 23 * 60;

fn job_event(kind: &str, urgent: bool, at_unix: u64) -> AlertEvent {
    AlertEvent {
        profile: "haicore".to_string(),
        job_cluster: None,
        job_id: "4242140".to_string(),
        attempt: 0,
        kind: kind.to_string(),
        title: format!("triton-resnet50-2node {kind}"),
        body: "1 of 2 nodes reporting telemetry · job 4242140".to_string(),
        urgent,
        array_master_id: None,
        at_unix,
        login_host: None,
    }
}

/// `job_event` for another job, titled `"{name} {kind}"`.
fn named_job_event(job_id: &str, name: &str, kind: &str, at_unix: u64) -> AlertEvent {
    AlertEvent {
        job_id: job_id.to_string(),
        title: format!("{name} {kind}"),
        body: format!("{name} · job {job_id}"),
        ..job_event(kind, false, at_unix)
    }
}

fn session_event(kind: SessionTransitionKind, at_unix: u64) -> AlertEvent {
    alert_event_from_session_transition(&SessionTransition {
        profile: "haicore".to_string(),
        login_host: "researcher@haicore.example".to_string(),
        kind,
        summary: "sign-in needed · 2 jobs not updating".to_string(),
        at_unix,
        affected_jobs: 2,
    })
}

/// What a poll observed when the state each of `events` reports holds
/// and no other state does.
fn holding(events: &[&AlertEvent]) -> ObservedStates {
    ObservedStates {
        holding: events
            .iter()
            .map(|ev| (ev.subject(), ev.kind.clone()))
            .collect(),
        unobserved: BTreeSet::new(),
        snoozed_until: BTreeMap::new(),
    }
}

/// Dispatches `events` at `now` under the default 22:00-07:00 quiet
/// hours, for a poll that observed exactly the states they report.
fn dispatch_at(
    state: &Path,
    sinks: &NotificationSinksConfig,
    minute: u16,
    now: u64,
    events: &[AlertEvent],
    bins: &SinkBinaries,
) -> DispatchReport {
    let quiet = QuietHoursConfig::default();
    let observed = holding(&events.iter().collect::<Vec<_>>());
    dispatch_alerts(
        &DispatchContext {
            state_dir: state,
            sinks,
            quiet: &quiet,
            minute_of_day: minute,
            now_unix: now,
            wake_coalesce: false,
            bins,
        },
        events,
        &observed,
    )
    .unwrap()
}

/// A state directory whose only sink is a recorded `tmux`, driven with a
/// fake clock (`minute` of day and `now`) under the default quiet hours.
struct Fixture {
    state: PathBuf,
    log: PathBuf,
    sinks: NotificationSinksConfig,
    bins: SinkBinaries,
    _tmp: tempfile::TempDir,
}

impl Fixture {
    fn new() -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("sinks.log");
        Self {
            state: tmp.path().join("state"),
            bins: SinkBinaries {
                tmux: write_recorder(tmp.path(), "tmux", &log),
                ..SinkBinaries::default()
            },
            sinks: NotificationSinksConfig {
                terminal: true,
                ..NotificationSinksConfig::default()
            },
            log,
            _tmp: tmp,
        }
    }

    fn dispatch(
        &self,
        minute: u16,
        now: u64,
        wake_coalesce: bool,
        events: &[AlertEvent],
        observed: &ObservedStates,
    ) -> DispatchReport {
        let quiet = QuietHoursConfig::default();
        dispatch_alerts(
            &DispatchContext {
                state_dir: &self.state,
                sinks: &self.sinks,
                quiet: &quiet,
                minute_of_day: minute,
                now_unix: now,
                wake_coalesce,
                bins: &self.bins,
            },
            events,
            observed,
        )
        .unwrap()
    }

    /// A poll that detected `events` and observed exactly their states.
    fn send(&self, minute: u16, now: u64, events: &[AlertEvent]) -> DispatchReport {
        let observed = holding(&events.iter().collect::<Vec<_>>());
        self.dispatch(minute, now, false, events, &observed)
    }

    /// A poll that detected nothing new and observed `observed`.
    fn poll(&self, minute: u16, now: u64, observed: &ObservedStates) -> DispatchReport {
        self.dispatch(minute, now, false, &[], observed)
    }

    /// One line per alert the sink received, oldest first.
    fn delivered(&self) -> Vec<String> {
        read_lines(&self.log)
    }
}

fn ledger_values(state: &Path) -> Vec<serde_json::Value> {
    fs::read_to_string(state.join(LEDGER_FILE))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn suppression_reasons(state: &Path) -> Vec<Option<String>> {
    ledger_values(state)
        .iter()
        .map(|v| v["suppressed"].as_str().map(str::to_string))
        .collect()
}

/// Ledger entries that still hold an alert back.
fn waiting_entries(state: &Path) -> usize {
    ledger_values(state)
        .iter()
        .filter(|v| v.get("deferred").is_some())
        .count()
}

const EVENING: u16 = 21 * 60 + 50;
/// 22:10, inside the default quiet hours.
const LATE_EVENING: u16 = 22 * 60 + 10;
/// 07:00, when the default quiet hours end.
const MORNING: u16 = 7 * 60;

/// A job whose degradation was delivered at 21:50 (second 1 000) and
/// whose recovery was held back by quiet hours at 22:10 (second 2 200).
/// Returns the recovery; 07:00 is second 34 000.
fn recovery_held_back_at_night() -> (Fixture, AlertEvent) {
    let fx = Fixture::new();
    let degraded = fx.send(EVENING, 1_000, &[job_event("job.degraded", false, 1_000)]);
    assert_eq!(degraded.dispatched_events, 1);
    let recovered = job_event("job.recovered", false, 2_200);
    let night = fx.send(LATE_EVENING, 2_200, std::slice::from_ref(&recovered));
    assert_eq!(
        (
            night.dispatched_events,
            night.quiet_suppressed_events,
            night.quiet_recovery_events
        ),
        (0, 1, 0)
    );
    assert!(night.released_alerts.is_empty());
    assert_eq!(waiting_entries(&fx.state), 1);
    (fx, recovered)
}

/// Kinds of the alerts the ledger still holds back, oldest first.
fn waiting_kinds(state: &Path) -> Vec<String> {
    ledger_values(state)
        .iter()
        .filter(|v| v.get("deferred").is_some())
        .map(|v| v["kind"].as_str().unwrap().to_string())
        .collect()
}

fn polled(
    state: &Path,
    now: u64,
    jobs: Vec<AlertTransition>,
    sessions: Vec<SessionTransition>,
) -> PollOutcome {
    let earlier = read_snapshot(state)
        .map(|previous| previous.banner_alerts)
        .unwrap_or_default();
    let mut snapshot = demo_snapshot(now);
    snapshot.banner_alerts = retain_banner_alerts(&[], &earlier, now);
    write_snapshot_atomic(state, &snapshot).unwrap();
    PollOutcome {
        snapshot,
        new_transitions: jobs,
        new_session_transitions: sessions,
    }
}

fn snapshot_json(state: &Path) -> serde_json::Value {
    serde_json::from_str(&fs::read_to_string(state.join("snapshot.json")).unwrap()).unwrap()
}

struct ArgSinks {
    sinks: NotificationSinksConfig,
    bins: SinkBinaries,
    macos: PathBuf,
    tmux: PathBuf,
    notify_send: PathBuf,
    curl: PathBuf,
    curl_stdin: PathBuf,
}

impl ArgSinks {
    fn new(dir: &Path) -> Self {
        let (terminal_notifier, macos) = write_arg_recorder(dir, "terminal-notifier");
        let (tmux_bin, tmux) = write_arg_recorder(dir, "tmux");
        let (notify_send_bin, notify_send) = write_arg_recorder(dir, "notify-send");
        let (curl_bin, curl, curl_stdin) = write_arg_and_stdin_recorder(dir, "curl");
        Self {
            sinks: NotificationSinksConfig {
                macos: true,
                terminal: true,
                linux_notify: true,
                ntfy_url: Some("https://ntfy.example/hpc".to_string()),
                shell_hook: None,
            },
            bins: SinkBinaries {
                terminal_notifier,
                osascript: "/nonexistent/osascript".to_string(),
                tmux: tmux_bin,
                notify_send: notify_send_bin,
                curl: curl_bin,
            },
            macos,
            tmux,
            notify_send,
            curl,
            curl_stdin,
        }
    }

    /// The arguments one sink received, one per line.
    fn args(log: &Path) -> Vec<String> {
        let raw = fs::read_to_string(log).unwrap();
        assert!(!raw.contains('\x1b'), "terminal escape reached a sink");
        raw.lines().map(str::to_string).collect()
    }

    fn clear_logs(&self) {
        for log in [
            &self.macos,
            &self.tmux,
            &self.notify_send,
            &self.curl,
            &self.curl_stdin,
        ] {
            let _ = fs::remove_file(log);
        }
    }
}

/// No raw `<` or `>`, and every `&` starts an entity.
fn assert_pango_safe(markup: &str) {
    assert!(!markup.contains(['<', '>']), "raw markup in {markup:?}");
    for (at, _) in markup.match_indices('&') {
        let rest = &markup[at..];
        assert!(
            ["&amp;", "&lt;", "&gt;"]
                .iter()
                .any(|e| rest.starts_with(e)),
            "bare & in {markup:?}"
        );
    }
}
