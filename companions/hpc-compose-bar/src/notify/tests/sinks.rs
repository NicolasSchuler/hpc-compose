use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::config::{BarConfig, NotificationSinksConfig, QuietHoursConfig};
use crate::fs_lock::{lock_file_exclusive, open_private_append};
use crate::snapshot::{AlertTransition, BarSnapshot, TransitionKind, read_snapshot};
#[cfg(unix)]
use crate::test_support::write_test_script;

use super::super::dispatch::dispatch_alerts_inner;
use super::super::ledger::ARRAY_RATE_LIMIT;
use super::super::schedule::{local_minute_of_day_at, parse_hhmm};
use super::super::sinks::{NTFY_TIMEOUT_SECS, curl_config_quote};
use super::super::*;
use super::{
    ArgSinks, DAYTIME, assert_pango_safe, dispatch_at, job_event, named_job_event, polled,
    read_lines, write_arg_recorder, write_recorder,
};

#[test]
fn array_failure_is_delivered_before_its_completed_siblings_and_tells_their_tally() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let sinks = NotificationSinksConfig::default();
    let bins = SinkBinaries::default();
    let task = |n: u32, kind: TransitionKind, urgent: bool| {
        alert_event_from_transition(&AlertTransition {
            job_id: format!("501_{n}"),
            display_name: "sweep".to_string(),
            profile: Some("gpu".to_string()),
            remote: Some("u@login.example".to_string()),
            kind,
            summary: if urgent {
                "OUT_OF_MEMORY · exit 137".to_string()
            } else {
                "COMPLETED cleanly".to_string()
            },
            at_unix: 1_000,
            urgent,
        })
    };
    // Nine completions detected before the failure of task 9.
    let mut events: Vec<AlertEvent> = (0..9)
        .map(|n| task(n, TransitionKind::Completed, false))
        .collect();
    events.push(task(9, TransitionKind::Failed, true));

    let report = dispatch_at(&state, &sinks, DAYTIME, 1_000, &events, &bins);
    let released = &report.released_alerts;
    assert_eq!(released.len(), ARRAY_RATE_LIMIT, "{released:?}");
    assert_eq!(released[0].kind, "job.failed", "{released:?}");
    assert_eq!(
        released[0].body,
        "OUT_OF_MEMORY · exit 137 · job 501_9 · gpu on login.example · array 501: 1 failed, 9 completed"
    );
    assert!(released.iter().skip(1).all(|a| a.kind == "job.completed"));
    assert_eq!(report.rate_limited_events, 7);

    // Completions already delivered never use up a later failure's room.
    let later = [task(8, TransitionKind::Failed, true)];
    let report = dispatch_at(&state, &sinks, DAYTIME, 1_010, &later, &bins);
    assert_eq!(report.released_alerts.len(), 1, "{report:?}");
    assert_eq!(report.released_alerts[0].kind, "job.failed");
}

#[test]
fn a_sink_that_fails_is_named_on_the_released_alert() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let failing_tmux = tmp.path().join("tmux");
    write_test_script(&failing_tmux, "#!/bin/sh\nexit 1\n");
    let bins = SinkBinaries {
        tmux: failing_tmux.display().to_string(),
        notify_send: tmp.path().join("missing-notify-send").display().to_string(),
        ..SinkBinaries::default()
    };
    let sinks = NotificationSinksConfig {
        terminal: true,
        linux_notify: true,
        ..NotificationSinksConfig::default()
    };
    let report = dispatch_at(
        &state,
        &sinks,
        DAYTIME,
        1_000,
        &[job_event("job.failed", true, 1_000)],
        &bins,
    );
    assert_eq!(report.released_alerts.len(), 1);
    assert_eq!(
        report.released_alerts[0].failed_sinks,
        ["tmux", "notify-send"]
    );
}

#[test]
fn alert_reaches_all_five_sinks_once_and_a_replay_is_deduplicated() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let log = tmp.path().join("sinks.log");
    let curl_stdin = tmp.path().join("curl.stdin");
    let curl_bin = tmp.path().join("curl");
    write_test_script(
        &curl_bin,
        &format!(
            "#!/bin/sh\nprintf 'curl:%s\\n' \"$*\" >> '{}'\ncat >> '{}'\n",
            log.display(),
            curl_stdin.display()
        ),
    );
    let bins = SinkBinaries {
        terminal_notifier: write_recorder(tmp.path(), "terminal-notifier", &log),
        osascript: write_recorder(tmp.path(), "osascript", &log),
        tmux: write_recorder(tmp.path(), "tmux", &log),
        notify_send: write_recorder(tmp.path(), "notify-send", &log),
        curl: curl_bin.display().to_string(),
    };
    let hook = write_recorder(tmp.path(), "hook", &log);
    let sinks = NotificationSinksConfig {
        macos: true,
        terminal: true,
        linux_notify: true,
        ntfy_url: Some("https://ntfy.example/hpc".to_string()),
        shell_hook: Some(vec![hook, "--flag".to_string()]),
    };
    let ev = AlertEvent {
        job_id: "4242137".to_string(),
        title: "Job 4242137 failed".to_string(),
        body: "server exited 137".to_string(),
        ..job_event("job.failed", true, 1_000)
    };
    let r1 = dispatch_at(
        &state,
        &sinks,
        DAYTIME,
        1_000,
        std::slice::from_ref(&ev),
        &bins,
    );
    assert_eq!(r1.dispatched_events, 1);
    assert_eq!(r1.sink_invocations, 5);

    // Second identical dispatch is deduplicated by the fsynced ledger.
    let r2 = dispatch_at(&state, &sinks, DAYTIME, 1_010, &[ev], &bins);
    assert_eq!(r2.dispatched_events, 0);
    assert_eq!(r2.deduplicated_events, 1);

    let recorded = read_lines(&log);
    assert_eq!(recorded.len(), 5, "one call per sink: {recorded:?}");
    for sink in [
        "terminal-notifier:",
        "tmux:display-message -- Job 4242137 failed: server exited 137",
        "notify-send:",
        "curl:",
        "hook:--flag",
    ] {
        assert!(
            recorded.iter().any(|line| line.starts_with(sink)),
            "{sink} missing in {recorded:?}"
        );
    }
    let curl_line = recorded
        .iter()
        .find(|line| line.starts_with("curl:"))
        .unwrap();
    assert!(curl_line.contains("--config -"), "{curl_line}");
    assert!(
        !curl_line.contains("https://ntfy.example/hpc"),
        "ntfy URL must not appear in argv/ps: {curl_line}"
    );
    let curl_cfg = fs::read_to_string(&curl_stdin).unwrap();
    assert!(
        curl_cfg.contains("url = \"https://ntfy.example/hpc\""),
        "{curl_cfg}"
    );
    assert!(curl_cfg.contains("header = \"X-Tag:"), "{curl_cfg}");
    assert!(
        !recorded.iter().any(|line| line.starts_with("osascript:")),
        "the fallback is unused while terminal-notifier works"
    );
}

#[test]
fn quiet_hours_wrap_midnight_and_disable_cleanly() {
    let quiet = QuietHoursConfig::default();
    assert!(is_quiet_minute(&quiet, 23 * 60));
    assert!(is_quiet_minute(&quiet, 6 * 60 + 59));
    assert!(!is_quiet_minute(&quiet, 7 * 60));
    assert!(!is_quiet_minute(&quiet, 14 * 60));
    let disabled = QuietHoursConfig {
        enabled: false,
        ..QuietHoursConfig::default()
    };
    assert!(!is_quiet_minute(&disabled, 23 * 60));
}

#[test]
fn transitions_become_distinct_ledger_events_and_desktop_sinks_can_be_skipped() {
    let base = AlertTransition {
        job_id: "4242137_3".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        profile: Some("haicore".to_string()),
        remote: None,
        kind: TransitionKind::Failed,
        summary: "OUT_OF_MEMORY · exit 137 (SIGKILL) · vllm-server on node-01".to_string(),
        at_unix: 1_000,
        urgent: true,
    };
    let failed = alert_event_from_transition(&base);
    assert_eq!(failed.kind, "job.failed");
    assert_eq!(failed.title, "vllm-qwen25-72b-tp4 failed");
    assert!(failed.body.ends_with("· job 4242137_3 · haicore"));
    assert!(failed.urgent);
    assert_eq!(failed.array_master_id.as_deref(), Some("4242137"));
    assert_eq!(failed.at_unix, 1_000);

    let degraded = AlertTransition {
        kind: TransitionKind::Degraded,
        urgent: false,
        ..base.clone()
    };
    let needs_action = AlertTransition {
        urgent: true,
        ..degraded.clone()
    };
    let (d, n) = (
        alert_event_from_transition(&degraded),
        alert_event_from_transition(&needs_action),
    );
    assert_eq!(n.title, "vllm-qwen25-72b-tp4 needs action");
    assert_ne!(compute_dedup_key(&d), compute_dedup_key(&n));

    let recovered = alert_event_from_transition(&AlertTransition {
        kind: TransitionKind::Recovered,
        urgent: true,
        ..base.clone()
    });
    assert_eq!(recovered.kind, "job.recovered");
    assert_eq!(recovered.title, "vllm-qwen25-72b-tp4 recovered");
    assert!(!recovered.urgent, "recoveries are never urgent");

    // Episode kinds key on the episode start. Stable job keys now include
    // the host, so a legacy profile-only key cannot silence another job.
    let later = |t: &AlertTransition| {
        alert_event_from_transition(&AlertTransition {
            at_unix: 2_000,
            ..t.clone()
        })
    };
    assert_ne!(compute_dedup_key(&d), compute_dedup_key(&later(&degraded)));
    assert_ne!(
        compute_dedup_key(&n),
        compute_dedup_key(&later(&needs_action))
    );
    // A failure is an episode too: the same job failing again after it
    // ran (requeued, restarted) is a new alert, while a replay of the
    // same failure keeps its key.
    assert_ne!(compute_dedup_key(&failed), compute_dedup_key(&later(&base)));
    assert_eq!(
        compute_dedup_key(&failed),
        compute_dedup_key(&alert_event_from_transition(&base))
    );
    let legacy: String = Sha256::digest(b"haicore|4242137_3|0|job.failed")
        .iter()
        .take(12)
        .map(|b| format!("{b:02x}"))
        .collect();
    assert_ne!(compute_dedup_key(&failed), legacy);
    let remote_job = |host: &str| {
        alert_event_from_transition(&AlertTransition {
            remote: Some(host.into()),
            ..base.clone()
        })
    };
    let (first, second) = (remote_job("cluster-a"), remote_job("cluster-b"));
    assert_eq!(first.profile, second.profile);
    assert_ne!(first.subject(), second.subject());
    assert_ne!(compute_dedup_key(&first), compute_dedup_key(&second));

    let local = AlertTransition {
        profile: None,
        job_id: "9".to_string(),
        ..base
    };
    let local = alert_event_from_transition(&local);
    assert_eq!(
        (local.profile.as_str(), local.array_master_id),
        ("local", None)
    );

    let all = NotificationSinksConfig {
        macos: true,
        terminal: true,
        linux_notify: true,
        ntfy_url: Some("https://ntfy.example/hpc".to_string()),
        shell_hook: None,
    };
    let app_poll = sinks_for_poll(&all, false);
    assert!(!app_poll.macos && !app_poll.linux_notify);
    assert!(app_poll.terminal && app_poll.ntfy_url.is_some());
    assert_eq!(sinks_for_poll(&all, true), all);
    assert_eq!(parse_hhmm("07:05"), Some(425));
    assert_eq!(parse_hhmm("24:00"), None);
}

#[test]
fn hostile_alert_text_is_escaped_for_tmux_and_notify_send_and_neutral_elsewhere() {
    const HOSTILE: &str = "evil | bash=rm # <b>&\nparam9=x\x1b[31m 5%H";
    const NEUTRAL: &str = "evil | bash=rm # <b>& param9=x[31m 5%H";
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let recorders = ArgSinks::new(tmp.path());
    let ev = AlertEvent {
        title: format!("{HOSTILE} failed"),
        body: format!("{HOSTILE} · job 4242140"),
        ..job_event("job.failed", true, 1_000)
    };
    let report = dispatch_at(
        &state,
        &recorders.sinks,
        DAYTIME,
        1_000,
        &[ev],
        &recorders.bins,
    );
    assert_eq!(report.sink_invocations, 4);

    // One line per argument: the remote newline never split an argument.
    let notify = ArgSinks::args(&recorders.notify_send);
    assert_eq!(notify.len(), 5, "{notify:?}");
    for text in &notify[3..] {
        assert_pango_safe(text);
        assert!(text.contains("evil | bash=rm # &lt;b&gt;&amp; param9=x[31m 5%H"));
    }

    // No `#` format and no `%` time conversion is left for tmux to expand.
    let tmux = ArgSinks::args(&recorders.tmux);
    assert_eq!(tmux.len(), 3, "{tmux:?}");
    assert!(!tmux[2].contains('#'), "{:?}", tmux[2]);
    assert!(tmux[2].starts_with("evil | bash=rm ＃ <b>& param9=x[31m 5%%H failed: "));
    assert!(!tmux[2].replace("%%", "").contains('%'), "{:?}", tmux[2]);

    let macos = ArgSinks::args(&recorders.macos);
    assert_eq!(macos.len(), 8, "{macos:?}");
    assert_eq!(
        macos[1],
        format!("\\{NEUTRAL} failed"),
        "plain-text banners stay neutral"
    );
    assert_eq!(macos[3], format!("\\{NEUTRAL} · job 4242140"));

    let curl_args = ArgSinks::args(&recorders.curl);
    assert!(
        !curl_args.iter().any(|a| a.contains("ntfy.example")),
        "URL must stay out of curl argv: {curl_args:?}"
    );
    let curl_cfg = fs::read_to_string(&recorders.curl_stdin).unwrap();
    assert!(!curl_cfg.contains('\x1b'));
    assert!(
        curl_cfg.contains(&format!(
            "header = {}",
            curl_config_quote(&format!("Title: {NEUTRAL} failed"))
        )),
        "{curl_cfg}"
    );
    assert!(
        curl_cfg.contains(&format!(
            "data-raw = {}",
            curl_config_quote(&format!("{NEUTRAL} · job 4242140"))
        )),
        "{curl_cfg}"
    );
}

#[test]
fn alert_text_that_looks_like_an_option_or_a_file_reference_reaches_every_sink_as_text() {
    // (job name, failure summary): the title starts with the name and
    // the body with the summary.
    let cases = [
        ("--help", "@/etc/passwd"),
        ("-t0", "-d @secrets.txt"),
        ("[draft] eval", "{exit = 1;}"),
        ("(retry)", "\"quoted\""),
    ];
    let tmp = tempfile::tempdir().unwrap();
    let recorders = ArgSinks::new(tmp.path());
    for (index, (name, summary)) in cases.into_iter().enumerate() {
        recorders.clear_logs();
        let ev = alert_event_from_transition(&AlertTransition {
            job_id: format!("70{index}"),
            display_name: name.to_string(),
            profile: Some("haicore".to_string()),
            remote: None,
            kind: TransitionKind::Failed,
            summary: summary.to_string(),
            at_unix: 1_000,
            urgent: true,
        });
        let (title, body) = (ev.title.clone(), ev.body.clone());
        assert!(title.starts_with(name) && body.starts_with(summary));
        let (title, body) = (title.as_str(), body.as_str());
        let message = format!("{title}: {body}");
        let (escaped_title, escaped_body) = (format!("\\{title}"), format!("\\{body}"));
        let key = compute_dedup_key(&ev);
        let report = dispatch_at(
            &tmp.path().join(format!("state-{index}")),
            &recorders.sinks,
            DAYTIME,
            1_000,
            &[ev],
            &recorders.bins,
        );
        assert_eq!(report.sink_invocations, 4);

        // tmux and notify-send: nothing after `--` is an option.
        assert_eq!(
            ArgSinks::args(&recorders.tmux),
            ["display-message", "--", message.as_str()],
            "tmux for {name:?}"
        );
        assert_eq!(
            ArgSinks::args(&recorders.notify_send),
            [
                "--app-name=hpc-compose-bar",
                "--urgency=critical",
                "--",
                title,
                body
            ],
            "notify-send for {name:?}"
        );

        // terminal-notifier: every value starts with the backslash it
        // strips, so none starts with `-`, `[`, `(`, `{`, or `"`.
        assert_eq!(
            ArgSinks::args(&recorders.macos),
            [
                "-title",
                escaped_title.as_str(),
                "-message",
                escaped_body.as_str(),
                "-group",
                key.as_str(),
                "-sender",
                "com.apple.Terminal"
            ],
            "terminal-notifier for {name:?}"
        );

        // curl: URL, headers, and body go via `--config -` on stdin so
        // private topic secrets never appear in argv / `ps`, and `data-raw`
        // never reads a file for a leading `@`.
        let curl = ArgSinks::args(&recorders.curl);
        assert_eq!(&curl[..3], ["--proto", "=https", "--tlsv1.2"]);
        let timeout = curl.iter().position(|arg| arg == "--max-time").unwrap();
        assert_eq!(curl[timeout + 1], NTFY_TIMEOUT_SECS.to_string());
        assert_eq!(&curl[curl.len() - 2..], ["--config", "-"]);
        assert!(
            !curl
                .iter()
                .any(|arg| matches!(arg.as_str(), "-d" | "--data" | "--data-binary" | "-H")),
            "{curl:?}"
        );
        assert!(
            !curl.iter().any(|arg| arg.contains("ntfy.example")),
            "ntfy URL must not appear in curl argv: {curl:?}"
        );
        let curl_cfg = fs::read_to_string(&recorders.curl_stdin).unwrap();
        assert!(
            curl_cfg.contains("url = \"https://ntfy.example/hpc\""),
            "curl config for {name:?}: {curl_cfg}"
        );
        assert!(
            curl_cfg.contains(&format!("data-raw = {}", curl_config_quote(body))),
            "curl config for {name:?}: {curl_cfg}"
        );
        assert!(
            curl_cfg.contains(&format!(
                "header = {}",
                curl_config_quote(&format!("X-Tag: {key}"))
            )),
            "curl config for {name:?}: {curl_cfg}"
        );
    }
}

#[test]
fn macos_fallback_passes_alert_text_as_arguments_after_the_end_of_options() {
    let tmp = tempfile::tempdir().unwrap();
    let (osascript, log) = write_arg_recorder(tmp.path(), "osascript");
    let bins = SinkBinaries {
        terminal_notifier: "/nonexistent/terminal-notifier".to_string(),
        osascript,
        ..SinkBinaries::default()
    };
    let sinks = NotificationSinksConfig {
        macos: true,
        ..NotificationSinksConfig::default()
    };
    let ev = AlertEvent {
        title: "--help failed".to_string(),
        body: "-e 'do shell script \"id\"'".to_string(),
        ..job_event("job.failed", true, 1_000)
    };
    dispatch_at(
        &tmp.path().join("state"),
        &sinks,
        DAYTIME,
        1_000,
        &[ev],
        &bins,
    );
    let args = read_lines(&log);
    // `-e`, the three-line script, `--`, then title and body.
    assert_eq!(args.len(), 7, "{args:?}");
    assert_eq!(args[0], "-e");
    assert_eq!(
        &args[4..],
        ["--", "--help failed", "-e 'do shell script \"id\"'"]
    );
}

#[test]
fn shell_hook_sanitizes_all_fields_and_kills_hung_hook_on_timeout() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let env_log = tmp.path().join("hook.env");
    let stdin_log = tmp.path().join("hook.stdin");
    let hook = tmp.path().join("hook");
    write_test_script(
        &hook,
        &format!(
            "#!/bin/sh\nprintf 'JOB=%s\\nPROF=%s\\nKIND=%s\\nKEY=%s\\n' \"$HPC_COMPOSE_ALERT_JOB_ID\" \"$HPC_COMPOSE_ALERT_PROFILE\" \"$HPC_COMPOSE_ALERT_KIND\" \"$HPC_COMPOSE_ALERT_DEDUP_KEY\" > '{}'\ncat > '{}'\n",
            env_log.display(),
            stdin_log.display()
        ),
    );

    let sinks = NotificationSinksConfig {
        shell_hook: Some(vec![hook.display().to_string()]),
        ..NotificationSinksConfig::default()
    };
    let hostile = AlertEvent {
        job_cluster: None,
        profile: "haicore\n\x1b[31m\u{202e}x".to_string(),
        job_id: "42\r\n99".to_string(),
        attempt: 0,
        kind: "job.failed\nINJECT".to_string(),
        title: "bad\r\ntitle".to_string(),
        body: "bad\u{202e}body".to_string(),
        urgent: true,
        array_master_id: None,
        at_unix: 1_000,
        login_host: Some("u@host\n\x07".to_string()),
    };
    let r = dispatch_at(
        &state,
        &sinks,
        DAYTIME,
        1_000,
        &[hostile],
        &SinkBinaries::default(),
    );
    assert_eq!(r.sink_invocations, 1);

    let env_raw = fs::read_to_string(&env_log).unwrap();
    assert_eq!(
        env_raw.lines().count(),
        4,
        "no CR/LF injection in env: {env_raw:?}"
    );
    assert!(!env_raw.contains('\x1b') && !env_raw.contains('\u{202e}'));

    let payload: AlertEvent =
        serde_json::from_str(&fs::read_to_string(&stdin_log).unwrap()).unwrap();
    for field in [
        payload.profile.as_str(),
        payload.job_id.as_str(),
        payload.kind.as_str(),
        payload.title.as_str(),
        payload.body.as_str(),
        payload.login_host.as_deref().unwrap_or(""),
    ] {
        assert!(
            !field.chars().any(|c| c.is_control() || c == '\u{202e}'),
            "unsanitized field: {field:?}"
        );
    }

    // Hung shell_hook is killed and reaped within timeout.
    let hung = tmp.path().join("hung-hook");
    write_test_script(&hung, "#!/bin/sh\nsleep 30\n");
    let hung_sinks = NotificationSinksConfig {
        shell_hook: Some(vec![hung.display().to_string()]),
        ..NotificationSinksConfig::default()
    };
    let t0 = Instant::now();
    let hung_state = tmp.path().join("state-hung");
    let default_quiet = QuietHoursConfig::default();
    let default_bins = SinkBinaries::default();
    let (r_hung, _) = dispatch_alerts_inner(
        &DispatchContext {
            state_dir: &hung_state,
            sinks: &hung_sinks,
            quiet: &default_quiet,
            minute_of_day: DAYTIME,
            now_unix: 2_000,
            wake_coalesce: false,
            bins: &default_bins,
        },
        &[named_job_event("500", "hung", "job.failed", 2_000)],
        &ObservedStates::default(),
        SinkTimeouts {
            sink: Duration::from_millis(120),
            ntfy: Duration::from_millis(120),
        },
    )
    .unwrap();
    assert_eq!(r_hung.sink_invocations, 1);
    assert!(t0.elapsed() < Duration::from_secs(5));
}

#[cfg(unix)]
#[test]
fn dispatch_and_record_persists_banner_alerts_before_external_sinks_run() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let snapshot_copy = tmp.path().join("snapshot-mid-hook.json");
    let hook = tmp.path().join("failing-hook");
    // Copy snapshot.json while the external hook is executing, then fail
    // so we also verify failed_sinks is written back afterward.
    write_test_script(
        &hook,
        &format!(
            "#!/bin/sh\ncp '{}' '{}'\nexit 1\n",
            state.join("snapshot.json").display(),
            snapshot_copy.display()
        ),
    );

    let failed = AlertTransition {
        job_id: "4242137".to_string(),
        display_name: "vllm-qwen25-72b-tp4".to_string(),
        profile: Some("haicore".to_string()),
        remote: None,
        kind: TransitionKind::Failed,
        summary: "OUT_OF_MEMORY".to_string(),
        at_unix: 1_700_000_000,
        urgent: true,
    };
    let mut outcome = polled(&state, 1_700_000_000, vec![failed], Vec::new());
    let mut config = BarConfig::default();
    config.quiet_hours.enabled = false;
    config.notifications.shell_hook = Some(vec![hook.display().to_string()]);

    let default_bins = SinkBinaries::default();
    let report = dispatch_and_record_poll_alerts(
        &PollAlertContext {
            config: &config,
            state_dir: &state,
            local_minute: Some(DAYTIME),
            desktop: false,
            bins: &default_bins,
        },
        &mut outcome,
    )
    .unwrap();

    // Mid-hook snapshot ALREADY had the banner alert durably written.
    let mid_hook: BarSnapshot =
        serde_json::from_str(&fs::read_to_string(&snapshot_copy).unwrap()).unwrap();
    assert_eq!(mid_hook.banner_alerts.len(), 1);
    assert_eq!(mid_hook.banner_alerts[0].id, report.released_alerts[0].id);
    assert_eq!(mid_hook.banner_alerts[0].kind, "job.failed");
    assert!(mid_hook.banner_alerts[0].failed_sinks.is_empty());

    // Final snapshot on disk records the hook failure in failed_sinks without duplicating the alert.
    let final_snap = read_snapshot(&state).unwrap();
    assert_eq!(final_snap.banner_alerts.len(), 1);
    assert_eq!(final_snap.banner_alerts[0].id, report.released_alerts[0].id);
    assert_eq!(
        final_snap.banner_alerts[0].failed_sinks,
        vec!["shell_hook".to_string()]
    );
}

#[cfg(unix)]
#[test]
fn record_snooze_annotation_enforces_private_mode_locking_and_path_safety() {
    use std::os::unix::fs::symlink;
    use std::time::Duration;

    let tmp = tempfile::tempdir().unwrap();
    let job_root = tmp.path().join("job-4242");

    // Creating a fresh annotation creates job_root at 0o700 and annotations.jsonl at 0o600.
    record_snooze_annotation(&job_root, "4242", 1_700_000_000, 1_700_001_800).unwrap();
    let ann_path = job_root.join("annotations.jsonl");
    let dir_mode = fs::metadata(&job_root).unwrap().permissions().mode() & 0o777;
    let file_mode = fs::metadata(&ann_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(dir_mode, 0o700, "newly created job_root must be owner-only");
    assert_eq!(file_mode, 0o600, "annotations.jsonl must be 0o600");

    // Loosening permissions on an existing annotations.jsonl is tightened back to 0o600 on append.
    fs::set_permissions(&ann_path, fs::Permissions::from_mode(0o644)).unwrap();
    record_snooze_annotation(&job_root, "4242", 1_700_000_060, 1_700_003_600).unwrap();
    let tightened_mode = fs::metadata(&ann_path).unwrap().permissions().mode() & 0o777;
    assert_eq!(
        tightened_mode, 0o600,
        "existing annotations.jsonl must be tightened to 0o600"
    );
    let lines: Vec<serde_json::Value> = fs::read_to_string(&ann_path)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["id"], "snooze-4242-1700000000");
    assert_eq!(lines[0]["kind"], "snooze");
    assert_eq!(lines[0]["snooze_until_unix"], 1_700_001_800);
    assert_eq!(lines[1]["id"], "snooze-4242-1700000060");

    // Advisory flock serializes writers: holding LOCK_EX blocks a concurrent append until released.
    let holder = open_private_append(&ann_path).unwrap();
    lock_file_exclusive(&holder, &ann_path, "test lock").unwrap();
    let (tx, rx) = mpsc::channel();
    let locked_root = job_root.clone();
    let writer = std::thread::spawn(move || {
        record_snooze_annotation(&locked_root, "4242", 1_700_000_120, 1_700_005_400).unwrap();
        tx.send(()).unwrap();
    });
    assert!(
        rx.recv_timeout(Duration::from_millis(80)).is_err(),
        "record_snooze_annotation must block while advisory lock is held"
    );
    drop(holder);
    rx.recv_timeout(Duration::from_secs(5))
        .expect("writer completes once advisory lock is released");
    writer.join().unwrap();
    assert_eq!(fs::read_to_string(&ann_path).unwrap().lines().count(), 3);

    // Reject unsafe paths and invalid job IDs.
    assert!(record_snooze_annotation(Path::new(""), "4242", 1, 2).is_err());
    assert!(
        record_snooze_annotation(&tmp.path().join("a/../escape"), "4242", 1, 2).is_err(),
        "must reject '..' traversal"
    );
    assert!(
        record_snooze_annotation(&tmp.path().join("bad\npath"), "4242", 1, 2).is_err(),
        "must reject control characters"
    );
    assert!(
        record_snooze_annotation(&job_root, "../evil", 1, 2).is_err(),
        "must reject invalid job_id"
    );

    let file_as_dir = tmp.path().join("not-a-dir");
    fs::write(&file_as_dir, "plain").unwrap();
    assert!(record_snooze_annotation(&file_as_dir, "4242", 1, 2).is_err());

    let symlink_root = tmp.path().join("symlink-root");
    symlink(&job_root, &symlink_root).unwrap();
    assert!(
        record_snooze_annotation(&symlink_root, "4242", 1, 2).is_err(),
        "must refuse symlink job_root"
    );
    let trailing_slash_symlink = PathBuf::from(format!("{}/", symlink_root.display()));
    assert!(
        record_snooze_annotation(&trailing_slash_symlink, "4242", 1, 2).is_err(),
        "must refuse symlink job_root even with trailing slash"
    );

    let victim_dir = tmp.path().join("victim-job");
    fs::create_dir_all(&victim_dir).unwrap();
    let outside_target = tmp.path().join("outside.txt");
    fs::write(&outside_target, "untouched").unwrap();
    symlink(&outside_target, victim_dir.join("annotations.jsonl")).unwrap();
    assert!(
        record_snooze_annotation(&victim_dir, "4242", 1, 2).is_err(),
        "must refuse symlink annotations.jsonl"
    );
    assert_eq!(fs::read_to_string(&outside_target).unwrap(), "untouched");

    let broken_link_dir = tmp.path().join("broken-link-job");
    fs::create_dir_all(&broken_link_dir).unwrap();
    symlink(
        tmp.path().join("does-not-exist"),
        broken_link_dir.join("annotations.jsonl"),
    )
    .unwrap();
    assert!(
        record_snooze_annotation(&broken_link_dir, "4242", 1, 2).is_err(),
        "must refuse broken symlink annotations.jsonl"
    );

    let dir_as_ann = tmp.path().join("dir-as-ann");
    fs::create_dir_all(dir_as_ann.join("annotations.jsonl")).unwrap();
    assert!(
        record_snooze_annotation(&dir_as_ann, "4242", 1, 2).is_err(),
        "must refuse directory at annotations.jsonl"
    );
}

#[cfg(unix)]
#[test]
fn local_minute_of_day_uses_in_process_localtime_r_with_valid_minutes() {
    let now_min = local_minute_of_day().expect("localtime_r returns local minute");
    assert!(now_min < 24 * 60, "out of range: {now_min}");

    // Mid-January timestamp (well clear of any DST transition): adding 60s
    // advances local minute of day by exactly 1 modulo 1440.
    let base_unix: i64 = 1_768_478_400; // 2026-01-15T12:00:00Z
    let m0 = local_minute_of_day_at(base_unix).expect("base timestamp");
    let m1 = local_minute_of_day_at(base_unix + 60).expect("base + 60s");
    let m60 = local_minute_of_day_at(base_unix + 3_600).expect("base + 1h");
    assert_eq!(m1, (m0 + 1) % (24 * 60));
    assert_eq!(m60, (m0 + 60) % (24 * 60));
}
