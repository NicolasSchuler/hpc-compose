use std::sync::atomic::Ordering;

use crate::design_tokens::design_tokens;

use super::notify::{
    OscDialect, OscEnvHints, detect_osc_dialect_from_env, format_terminal_notification,
    sanitize_notification_text,
};
use super::style::{
    COLOR_POLICY, ColorEnvProbe, OutputStream, auto_detect_color_with_terminal_state,
    clicolor_disabled, clicolor_force_active, no_color_requested, unicode_allowed_for_locales,
    unicode_for_terminal_state,
};
use super::*;

const ESC: &str = "\u{1b}[";

fn with_color_policy<T>(policy: ColorPolicy, action: impl FnOnce() -> T) -> T {
    with_test_color_policy(policy, action)
}

/// Convenience wrapper for the common case in these tests: no `NO_COLOR`,
/// no CLICOLOR overrides.
fn detect(stream: OutputStream, term: Option<&str>, stdout_tty: bool, stderr_tty: bool) -> bool {
    auto_detect_color_with_terminal_state(
        stream,
        ColorEnvProbe {
            term,
            stdout_is_terminal: stdout_tty,
            stderr_is_terminal: stderr_tty,
            ..ColorEnvProbe::default()
        },
    )
}

#[test]
fn unrecognized_color_policy_values_decode_to_auto() {
    // The process-wide default (and any corrupt value) must defer to tty
    // detection rather than forcing ANSI into pipes before the CLI applies
    // `--color`.
    with_color_policy(ColorPolicy::Never, || {
        COLOR_POLICY.store(u8::MAX, Ordering::Relaxed);
        assert_eq!(current_color_policy(), ColorPolicy::Auto);
    });
}

#[test]
fn unicode_locale_resolution_honors_posix_precedence() {
    assert!(!unicode_allowed_for_locales(
        Some("C"),
        Some("en_US.UTF-8"),
        Some("en_US.UTF-8")
    ));
    assert!(!unicode_allowed_for_locales(
        None,
        Some("C"),
        Some("en_US.UTF-8")
    ));
    assert!(unicode_allowed_for_locales(
        Some("C.UTF-8"),
        Some("C"),
        Some("C")
    ));
    assert!(unicode_allowed_for_locales(
        Some(""),
        Some(""),
        Some("en_US.Utf-8")
    ));
    assert!(!unicode_allowed_for_locales(None, None, None));
}

#[test]
fn glyph_selection_depends_on_locale_and_term_not_on_no_color() {
    // UTF-8 locale on a capable terminal draws glyphs...
    assert!(unicode_for_terminal_state(true, Some("xterm-256color")));
    assert!(unicode_for_terminal_state(true, None));
    // ...TERM=dumb or a non-UTF-8 locale falls back to ASCII...
    assert!(!unicode_for_terminal_state(true, Some("dumb")));
    assert!(!unicode_for_terminal_state(false, Some("xterm-256color")));
    // ...and color being off (NO_COLOR, --color never) changes nothing:
    // the glyph decision takes no color input at all, and a colorless
    // context still renders UTF-8 glyphs.
    let colorless_unicode = StyleContext::for_test(false, true);
    assert_eq!(colorless_unicode.glyph_ok(), "\u{2713}");
    assert_eq!(colorless_unicode.badge_ok(), "\u{2713} OK");
    assert!(!colorless_unicode.badge_ok().contains(ESC));
    let colored_ascii = StyleContext::for_test(true, false);
    assert_eq!(colored_ascii.glyph_ok(), "+");
    assert!(colored_ascii.badge_ok().contains(ESC));

    let vt = StyleContext::for_virtual_terminal(true, true, 120);
    assert!(vt.color());
    assert!(vt.unicode());
    assert_eq!(vt.max_width(), Some(120));
    let vt_ascii = vt.with_unicode(false);
    assert!(!vt_ascii.unicode());
}

#[test]
fn ascii_and_unicode_glyphs_have_equal_display_width() {
    use unicode_width::UnicodeWidthStr;
    let unicode = StyleContext::for_test(false, true);
    let ascii = StyleContext::for_test(false, false);
    let pairs = [
        (unicode.glyph_ok(), ascii.glyph_ok()),
        (unicode.glyph_fail(), ascii.glyph_fail()),
        (unicode.glyph_warn(), ascii.glyph_warn()),
        (unicode.glyph_active(), ascii.glyph_active()),
        (unicode.glyph_waiting(), ascii.glyph_waiting()),
        (unicode.glyph_rule(), ascii.glyph_rule()),
        (unicode.glyph_tree_branch(), ascii.glyph_tree_branch()),
        (unicode.glyph_tree_last(), ascii.glyph_tree_last()),
        (unicode.glyph_tree_pipe(), ascii.glyph_tree_pipe()),
        (unicode.glyph_cached(), ascii.glyph_cached()),
        (unicode.glyph_separator(), ascii.glyph_separator()),
        (unicode.glyph_dash(), ascii.glyph_dash()),
    ];
    for (wide, narrow) in pairs {
        assert_eq!(wide.width(), narrow.width(), "{wide:?} vs {narrow:?}");
    }
}

#[test]
fn no_color_requires_a_non_empty_value() {
    assert!(!no_color_requested(None));
    assert!(!no_color_requested(Some("".into())));
    assert!(no_color_requested(Some("1".into())));
    assert!(no_color_requested(Some("0".into())));
}

#[test]
fn auto_color_detection_tracks_each_stream_independently() {
    assert!(detect(
        OutputStream::Stdout,
        Some("xterm-256color"),
        true,
        false,
    ));
    assert!(!detect(
        OutputStream::Stdout,
        Some("xterm-256color"),
        false,
        true,
    ));
    assert!(detect(
        OutputStream::Stderr,
        Some("xterm-256color"),
        false,
        true,
    ));
    assert!(!detect(
        OutputStream::Stderr,
        Some("xterm-256color"),
        true,
        false,
    ));
}

#[test]
fn stdout_and_stderr_contexts_resolve_independently() {
    // With an explicit policy both streams agree; under `auto` each stream
    // consults only its own tty state (pinned above). The contexts must
    // also never share a width source.
    with_color_policy(ColorPolicy::Always, || {
        assert!(StyleContext::stdout().color());
        assert!(StyleContext::stderr().color());
    });
    with_color_policy(ColorPolicy::Never, || {
        assert!(!StyleContext::stdout().color());
        assert!(!StyleContext::stderr().color());
    });
    assert_ne!(
        StyleContext::stdout().width,
        StyleContext::stderr().width,
        "each context must measure its own stream"
    );
    assert_eq!(StyleContext::plain().max_width(), None);
    assert_eq!(
        StyleContext::for_test(false, false)
            .with_fixed_width(40)
            .max_width(),
        Some(40)
    );
}

#[test]
fn auto_color_detection_respects_no_color_and_dumb_term() {
    assert!(!auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            no_color: true,
            term: Some("xterm-256color"),
            stdout_is_terminal: true,
            stderr_is_terminal: true,
            ..ColorEnvProbe::default()
        },
    ));
    assert!(!detect(OutputStream::Stderr, Some("dumb"), true, true,));
}

#[test]
fn clicolor_env_parsing_follows_spec() {
    // CLICOLOR_FORCE active for any non-"0" value; inactive when unset or "0".
    assert!(clicolor_force_active(Some("1".into())));
    assert!(clicolor_force_active(Some("yes".into())));
    assert!(!clicolor_force_active(Some("0".into())));
    assert!(!clicolor_force_active(None));

    // CLICOLOR disables only for the exact value "0".
    assert!(clicolor_disabled(Some("0".into())));
    assert!(!clicolor_disabled(Some("1".into())));
    assert!(!clicolor_disabled(None));
}

#[test]
fn clicolor_force_enables_color_when_not_a_tty() {
    // CLICOLOR_FORCE forces color on even without a terminal...
    assert!(auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            clicolor_force: true,
            term: Some("xterm-256color"),
            ..ColorEnvProbe::default()
        },
    ));
    // ...and even under TERM=dumb.
    assert!(auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            clicolor_force: true,
            term: Some("dumb"),
            ..ColorEnvProbe::default()
        },
    ));
}

#[test]
fn clicolor_zero_disables_color_on_a_tty() {
    assert!(!auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            clicolor_off: true,
            term: Some("xterm-256color"),
            stdout_is_terminal: true,
            stderr_is_terminal: true,
            ..ColorEnvProbe::default()
        },
    ));
}

/// Pins the full precedence order documented on
/// `auto_detect_color_with_terminal_state`.
#[test]
fn color_precedence_order_is_pinned() {
    // 1. NO_COLOR wins over CLICOLOR_FORCE.
    assert!(!auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            no_color: true,
            clicolor_force: true,
            term: Some("xterm-256color"),
            stdout_is_terminal: true,
            stderr_is_terminal: true,
            ..ColorEnvProbe::default()
        },
    ));
    // 2. CLICOLOR_FORCE wins over TERM=dumb, not-a-tty, and CLICOLOR=0.
    assert!(auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            clicolor_force: true,
            clicolor_off: true,
            term: Some("dumb"),
            ..ColorEnvProbe::default()
        },
    ));
    // 3. TERM=dumb wins over a live tty and CLICOLOR (non-force).
    assert!(!auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            term: Some("dumb"),
            stdout_is_terminal: true,
            stderr_is_terminal: true,
            ..ColorEnvProbe::default()
        },
    ));
    // 4. not-a-tty wins over CLICOLOR=0 being absent (still off).
    assert!(!detect(
        OutputStream::Stdout,
        Some("xterm-256color"),
        false, // not a tty
        false,
    ));
    // 5. CLICOLOR=0 disables an otherwise-colorable tty.
    assert!(!auto_detect_color_with_terminal_state(
        OutputStream::Stdout,
        ColorEnvProbe {
            clicolor_off: true,
            term: Some("xterm-256color"),
            stdout_is_terminal: true,
            stderr_is_terminal: true,
            ..ColorEnvProbe::default()
        },
    ));
    // 6. Default: tty with no overrides -> color on.
    assert!(detect(
        OutputStream::Stdout,
        Some("xterm-256color"),
        true,
        true,
    ));
}

#[test]
fn osc_dialect_detection_respects_terminal_env_hints() {
    assert_eq!(
        detect_osc_dialect_from_env(OscEnvHints {
            kitty: true,
            ..OscEnvHints::default()
        }),
        OscDialect::Osc777
    );
    assert_eq!(
        detect_osc_dialect_from_env(OscEnvHints {
            wt_session: true,
            ..OscEnvHints::default()
        }),
        OscDialect::Osc9
    );
    assert_eq!(
        detect_osc_dialect_from_env(OscEnvHints {
            term_program: Some("iTerm.app"),
            ..OscEnvHints::default()
        }),
        OscDialect::Osc9
    );
    assert_eq!(
        detect_osc_dialect_from_env(OscEnvHints {
            term_program: Some("WezTerm"),
            ..OscEnvHints::default()
        }),
        OscDialect::Osc777
    );
    assert_eq!(
        detect_osc_dialect_from_env(OscEnvHints::default()),
        OscDialect::Osc9
    );
}

#[test]
fn semantic_tokens_emit_ansi_only_when_color_is_enabled() {
    let colored = StyleContext::for_test(true, false);
    let plain = StyleContext::for_test(false, false);
    let tokens: [fn(&StyleContext, &str) -> String; 11] = [
        StyleContext::heading,
        StyleContext::muted,
        StyleContext::success,
        StyleContext::info,
        StyleContext::warning,
        StyleContext::danger,
        StyleContext::highlight,
        StyleContext::metric_gpu,
        StyleContext::metric_vram,
        StyleContext::metric_power,
        StyleContext::metric_cpu,
    ];
    for token in tokens {
        assert!(token(&colored, "x").contains(ESC));
        assert_eq!(token(&plain, "x"), "x");
        // Empty text never produces dangling escape sequences.
        assert_eq!(token(&colored, ""), "");
    }
    assert_eq!(colored.success("ok"), "\u{1b}[32mok\u{1b}[39m");
    assert_eq!(colored.heading("H"), "\u{1b}[1mH\u{1b}[0m");
    assert_eq!(colored.muted("m"), "\u{1b}[2mm\u{1b}[0m");
    // One hue per telemetry series, matching the HTML report.
    assert!(colored.metric_gpu("x").starts_with("\u{1b}[32m"));
    assert!(colored.metric_vram("x").starts_with("\u{1b}[34m"));
    assert!(colored.metric_power("x").starts_with("\u{1b}[35m"));
    assert!(colored.metric_cpu("x").starts_with("\u{1b}[2m"));
}

#[test]
fn badges_keep_their_progress_words_and_action_glyphs() {
    let ascii = StyleContext::for_test(false, false);
    assert_eq!(ascii.badge_done(), "done");
    assert_eq!(ascii.badge_run(), "run");
    assert_eq!(ascii.badge_fail(), "fail");
    assert_eq!(ascii.badge_checked(), "checked");
    assert_eq!(ascii.badge_ok(), "OK");
    assert_eq!(ascii.badge_build(), "BUILD");
    assert_eq!(ascii.badge_reuse(), "REUSE");
    let unicode = StyleContext::for_test(false, true);
    assert_eq!(unicode.badge_build(), "\u{25cf} BUILD");
    assert_eq!(unicode.badge_reuse(), "\u{25d0} REUSE");
    let colored = StyleContext::for_test(true, false);
    for badge in [
        colored.badge_done(),
        colored.badge_run(),
        colored.badge_fail(),
        colored.badge_checked(),
        colored.badge_ok(),
        colored.badge_build(),
        colored.badge_reuse(),
    ] {
        assert!(badge.contains("\u{1b}[1m"), "badges are bold: {badge:?}");
    }
}

#[test]
fn scheduler_states_classify_the_full_slurm_vocabulary() {
    let colored = StyleContext::for_test(true, false);
    let green = "\u{1b}[32m";
    let cyan = "\u{1b}[36m";
    let yellow = "\u{1b}[33m";
    let red = "\u{1b}[31m";
    for (state, color) in [
        ("RUNNING", green),
        ("COMPLETED", cyan),
        ("PENDING", yellow),
        ("CONFIGURING", yellow),
        ("COMPLETING", yellow),
        ("SUSPENDED", yellow),
        ("CANCELLED", yellow),
        ("CANCELLED by 1234", yellow),
        ("PREEMPTED", yellow),
        ("FAILED", red),
        ("TIMEOUT", red),
        ("OUT_OF_MEMORY", red),
        ("OOM", red),
        ("NODE_FAIL", red),
        ("BOOT_FAIL", red),
        ("DEADLINE", red),
        ("LAUNCH_FAILED", red),
        ("RECONFIG_FAIL", red),
        ("REVOKED", red),
        ("running", green),
    ] {
        let styled = colored.scheduler_state(state);
        assert!(
            styled.starts_with(color),
            "{state} should be styled with {color:?}, got {styled:?}"
        );
        assert!(styled.contains(state));
    }
    // Unknown and local pseudo states stay unstyled and carry no verdict.
    for state in ["STAGING", "WAITING_FOR_ACCOUNTING", "unknown", ""] {
        assert_eq!(colored.scheduler_state(state), state);
        assert_eq!(colored.scheduler_state_glyph(state), None);
    }
    assert_eq!(
        classify_scheduler_state("CANCELLED+"),
        SchedulerTone::Interrupted
    );
    let unicode = StyleContext::for_test(false, true);
    assert_eq!(
        unicode.scheduler_state_glyph("RUNNING").as_deref(),
        Some("\u{25cf}")
    );
    assert_eq!(
        unicode.scheduler_state_glyph("COMPLETED").as_deref(),
        Some("\u{2713}")
    );
    assert_eq!(
        unicode.scheduler_state_glyph("PENDING").as_deref(),
        Some("\u{25cb}")
    );
    assert_eq!(
        unicode.scheduler_state_glyph("PREEMPTED").as_deref(),
        Some("\u{25b2}")
    );
    assert_eq!(
        unicode.scheduler_state_glyph("OUT_OF_MEMORY").as_deref(),
        Some("\u{2717}")
    );
}

#[test]
fn service_status_and_log_prefixes_use_distinct_palettes() {
    let colored = StyleContext::for_test(true, false);
    assert!(colored.service_status("ready").starts_with("\u{1b}[32m"));
    assert!(colored.service_status("passed").starts_with("\u{1b}[32m"));
    assert!(
        colored
            .service_status("completed")
            .starts_with("\u{1b}[36m")
    );
    assert!(colored.service_status("queued").starts_with("\u{1b}[33m"));
    assert!(
        colored
            .service_status("restarting")
            .starts_with("\u{1b}[33m")
    );
    assert!(colored.service_status("exited").starts_with("\u{1b}[36m"));
    assert!(colored.service_status("failed").starts_with("\u{1b}[31m"));
    assert!(colored.service_status("unknown").starts_with("\u{1b}[2m"));
    assert_eq!(colored.service_status("custom"), "custom");

    // Log prefixes never use the green/yellow/red status hues.
    for service in ["api", "db", "worker", "trainer", "redis", "x", "svc/name"] {
        let prefix = colored.service_log_prefix(service);
        for status_hue in ["\u{1b}[32m", "\u{1b}[33m", "\u{1b}[31m"] {
            assert!(!prefix.contains(status_hue), "{service}: {prefix:?}");
        }
        assert!(prefix.starts_with('[') && prefix.ends_with(']'));
    }
    assert_eq!(
        StyleContext::for_test(false, true).service_log_prefix("api"),
        "[api]"
    );
}

#[test]
fn the_first_six_services_get_distinct_log_prefix_styles() {
    let colored = StyleContext::for_test(true, false);
    // `client` and `server` hash to the same hue.
    let escape = |prefix: String, name: &str| prefix.replace(name, "");
    assert_eq!(
        escape(colored.service_log_prefix("client"), "client"),
        escape(colored.service_log_prefix("server"), "server"),
    );
    assert_ne!(
        escape(colored.service_log_prefix_indexed("server", 0), "server"),
        escape(colored.service_log_prefix_indexed("client", 1), "client"),
    );
    let styles = (0..6)
        .map(|index| colored.service_log_prefix_indexed("svc", index))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(styles.len(), 6, "{styles:?}");
    for prefix in &styles {
        for status_hue in ["\u{1b}[32m", "\u{1b}[33m", "\u{1b}[31m"] {
            assert!(!prefix.contains(status_hue), "{prefix:?}");
        }
    }
    assert_eq!(
        colored.service_log_prefix_indexed("svc", 6),
        colored.service_log_prefix_indexed("svc", 0)
    );
    assert_eq!(
        StyleContext::for_test(false, true).service_log_prefix_indexed("api", 3),
        "[api]"
    );
}

#[test]
fn legacy_helpers_delegate_to_the_stream_bound_context() {
    with_color_policy(ColorPolicy::Always, || {
        assert!(styled_success("ok").contains(ESC));
        assert!(styled_warning("warn").contains(ESC));
        assert!(styled_error("err").contains(ESC));
        assert!(styled_dim("dim").contains(ESC));
        assert!(styled_bold("bold").contains(ESC));
        assert!(styled_label("key", "value").contains(ESC));
        assert!(styled_action_ok().contains(ESC));
        assert!(styled_action_build().contains(ESC));
        assert!(styled_action_reuse().contains(ESC));
        assert!(styled_section_header("Header").contains(ESC));
        assert!(styled_note("note").contains(ESC));
    });

    with_color_policy(ColorPolicy::Never, || {
        assert_eq!(styled_success("ok"), "ok");
        assert_eq!(styled_warning("warn"), "warn");
        assert_eq!(styled_error("err"), "err");
        assert_eq!(styled_dim("dim"), "dim");
        assert_eq!(styled_bold("bold"), "bold");
        assert_eq!(styled_label("key", "value"), "key: value");
        assert_eq!(styled_section_header("Header"), "Header");
        assert_eq!(styled_note("note"), "note");
        // Action badges keep the locale-selected glyph without color.
        assert!(styled_action_ok().ends_with("OK"));
        assert!(!styled_action_ok().contains(ESC));
    });
}

#[test]
fn terminal_notifications_sanitize_control_chars_support_tmux_and_deduplicate_edges() {
    assert_eq!(
        TerminalNotificationMode::from_env_str(Some("1")),
        TerminalNotificationMode::Auto
    );
    assert_eq!(
        TerminalNotificationMode::from_env_str(Some("osc")),
        TerminalNotificationMode::Osc
    );
    assert_eq!(
        TerminalNotificationMode::from_env_str(Some("bell")),
        TerminalNotificationMode::Bell
    );
    assert_eq!(
        TerminalNotificationMode::from_env_str(Some("off")),
        TerminalNotificationMode::Off
    );
    assert_eq!(
        TerminalNotificationMode::resolve(Some(TerminalNotificationMode::Bell)),
        TerminalNotificationMode::Bell
    );
    assert_eq!(TerminalNotificationMode::Auto.as_cli_str(), "auto");
    assert_eq!(TerminalNotificationMode::Osc.as_cli_str(), "osc");
    assert_eq!(TerminalNotificationMode::Bell.as_cli_str(), "bell");
    assert_eq!(TerminalNotificationMode::Off.as_cli_str(), "off");
    assert_eq!(
        remote_notify_env_prefix(TerminalNotificationMode::Off),
        None
    );

    let osc777 = format_terminal_notification(
        "Job\x1b]0;evil;14",
        "ok\x07\nline2",
        TerminalNotificationMode::Osc,
        OscDialect::Osc777,
        false,
    )
    .expect("osc777");
    assert_eq!(osc777, "\x1b]777;notify;Job]0,evil,14;ok line2\x07");

    let osc9_empty_body = format_terminal_notification(
        "Job 14",
        "",
        TerminalNotificationMode::Auto,
        OscDialect::Osc9,
        false,
    )
    .expect("osc9 empty body");
    assert_eq!(osc9_empty_body, "\x1b]9;Job 14\x07\x07");

    let tmux_osc9 = format_terminal_notification(
        "Job 14",
        "COMPLETED",
        TerminalNotificationMode::Osc,
        OscDialect::Osc9,
        true,
    )
    .expect("tmux osc9");
    assert!(tmux_osc9.starts_with("\x1bPtmux;\x1b\x1b]9;Job 14: COMPLETED\x07\x1b\\"));

    assert_eq!(
        format_terminal_notification(
            "Job 14",
            "x",
            TerminalNotificationMode::Bell,
            OscDialect::Osc9,
            false,
        )
        .as_deref(),
        Some("\x07")
    );
    assert!(
        format_terminal_notification(
            "Job 14",
            "x",
            TerminalNotificationMode::Off,
            OscDialect::Osc9,
            false,
        )
        .is_none()
    );

    let mut notifier = JobTransitionNotifier::new(TerminalNotificationMode::Auto, "14");
    assert!(
        notifier
            .observe("PENDING", false, false, false, None)
            .is_none()
    );
    assert!(
        notifier
            .observe("PENDING", false, false, false, None)
            .is_none()
    );
    let running = notifier
        .observe("RUNNING", false, false, false, None)
        .expect("PENDING -> RUNNING edge");
    assert!(running.0.contains("running"));
    assert!(
        notifier
            .observe("RUNNING", false, false, false, None)
            .is_none()
    );
    let ready = notifier
        .observe("RUNNING", false, false, true, None)
        .expect("ready edge");
    assert!(ready.0.contains("ready"));
    let alert = notifier
        .observe("RUNNING", false, false, true, Some("GPU idle 10m"))
        .expect("attention edge");
    assert!(alert.1.contains("GPU idle"));
    assert!(
        notifier
            .observe("RUNNING", false, false, true, Some("GPU idle 10m"))
            .is_none()
    );
    let done = notifier
        .observe("COMPLETED", true, false, true, None)
        .expect("terminal edge");
    assert!(done.0.contains("completed"));
    assert!(
        notifier
            .observe("COMPLETED", true, false, true, None)
            .is_none()
    );

    // Fresh submission notifier fires even if the job is already RUNNING or COMPLETED on poll 1.
    let mut fast_done =
        JobTransitionNotifier::for_new_submission(TerminalNotificationMode::Auto, "15");
    let done_fast = fast_done
        .observe("COMPLETED", true, false, false, None)
        .expect("fast completion on first poll must notify");
    assert!(done_fast.0.contains("completed"));

    // PENDING -> CONFIGURING -> RUNNING still triggers the allocation-started edge once.
    let mut cfg_notifier =
        JobTransitionNotifier::for_new_submission(TerminalNotificationMode::Auto, "16");
    assert!(
        cfg_notifier
            .observe("CONFIGURING", false, false, false, None)
            .is_none()
    );
    let started = cfg_notifier
        .observe("RUNNING", false, false, false, None)
        .expect("CONFIGURING -> RUNNING must notify");
    assert!(started.0.contains("running"));
    assert!(
        cfg_notifier
            .observe("RUNNING", false, false, false, None)
            .is_none()
    );

    // Off-mode notifier does not emit or mutate anything on notify_on_change.
    let mut off_notifier =
        JobTransitionNotifier::for_new_submission(TerminalNotificationMode::Off, "17");
    off_notifier.notify_on_change("FAILED", true, true, false, None);

    // Long payloads are capped at 256 chars.
    let huge = "a".repeat(400);
    assert_eq!(sanitize_notification_text(&huge).chars().count(), 256);
}

#[test]
fn remote_notify_env_prefix_and_emit_respect_forced_env_vars() {
    struct EnvRestore(Vec<(&'static str, Option<std::ffi::OsString>)>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: serialized via `crate::test_support::env_lock()`.
            unsafe {
                for (key, val) in &self.0 {
                    match val {
                        Some(v) => std::env::set_var(key, v),
                        None => std::env::remove_var(key),
                    }
                }
            }
        }
    }

    let _lock = crate::test_support::env_lock().lock().expect("env lock");
    let keys = [
        "HPC_COMPOSE_FORCE_NOTIFY",
        "HPC_COMPOSE_NOTIFY_DIALECT",
        "HPC_COMPOSE_NOTIFY_TMUX",
        "HPC_COMPOSE_NOTIFY",
    ];
    let _restore = EnvRestore(
        keys.iter()
            .map(|&k| (k, std::env::var_os(k)))
            .collect::<Vec<_>>(),
    );
    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var("HPC_COMPOSE_FORCE_NOTIFY", "1");
        std::env::set_var("HPC_COMPOSE_NOTIFY_DIALECT", "osc777");
        std::env::set_var("HPC_COMPOSE_NOTIFY_TMUX", "1");
        std::env::set_var("HPC_COMPOSE_NOTIFY", "osc");
    }

    assert_eq!(
        TerminalNotificationMode::resolve(None),
        TerminalNotificationMode::Osc
    );
    assert_eq!(
        remote_notify_env_prefix(TerminalNotificationMode::Auto).as_deref(),
        Some(
            "env HPC_COMPOSE_FORCE_NOTIFY=1 HPC_COMPOSE_NOTIFY_DIALECT=osc777 HPC_COMPOSE_NOTIFY_TMUX=1"
        )
    );

    // SAFETY: serialized via `env_lock()`.
    unsafe {
        std::env::set_var("HPC_COMPOSE_NOTIFY_DIALECT", "osc9");
        std::env::set_var("HPC_COMPOSE_NOTIFY_TMUX", "0");
    }
    assert_eq!(
        remote_notify_env_prefix(TerminalNotificationMode::Osc).as_deref(),
        Some(
            "env HPC_COMPOSE_FORCE_NOTIFY=1 HPC_COMPOSE_NOTIFY_DIALECT=osc9 HPC_COMPOSE_NOTIFY_TMUX=0"
        )
    );

    // Exercise notify_on_change end-to-end emission with forced notification.
    let mut notifier =
        JobTransitionNotifier::for_new_submission(TerminalNotificationMode::Osc, "99");
    notifier.notify_on_change("FAILED", true, true, false, None);
}

#[test]
fn a_highlight_survives_dimmed_text_inside_it() {
    let style = StyleContext::for_test(true, true);
    let row = style.highlight(&format!("a {} b", style.muted("dim")));
    let after = row.split("dim").nth(1).expect("text after the dimmed part");
    assert!(after.starts_with("\u{1b}[0m\u{1b}[7m b"), "{row:?}");
    let short_reset = style.highlight("a \u{1b}[m b");
    assert!(
        short_reset.contains("\u{1b}[m\u{1b}[7m b"),
        "{short_reset:?}"
    );
}

#[test]
fn classify_scheduler_state_accepts_status_symbols_and_rejects_arbitrary_prefixes() {
    let unicode = StyleContext::for_test(false, true);
    let ascii = StyleContext::for_test(false, false);
    for (state, tone) in [
        ("RUNNING", SchedulerTone::Running),
        ("COMPLETED", SchedulerTone::Completed),
        ("PENDING", SchedulerTone::Waiting),
        ("CANCELLED", SchedulerTone::Interrupted),
        ("FAILED", SchedulerTone::Failed),
    ] {
        assert_eq!(classify_scheduler_state(state), tone);
        let uni_sym = unicode
            .scheduler_state_symbol(state)
            .expect("unicode symbol");
        assert_eq!(
            classify_scheduler_state(&format!("{uni_sym} {state}")),
            tone
        );
        let asc_sym = ascii.scheduler_state_symbol(state).expect("ascii symbol");
        assert_eq!(
            classify_scheduler_state(&format!("{asc_sym} {state}")),
            tone
        );
    }
    assert_eq!(classify_scheduler_state("a FAILED"), SchedulerTone::Other);
}

#[test]
fn status_and_telemetry_glyphs_match_design_tokens() {
    let tokens = design_tokens();
    let unicode = StyleContext::for_test(false, true);
    let ascii = StyleContext::for_test(false, false);

    assert_eq!(unicode.glyph_ok(), tokens.glyphs.completed.unicode);
    assert_eq!(ascii.glyph_ok(), tokens.glyphs.completed.ascii);
    assert_eq!(unicode.glyph_fail(), tokens.glyphs.action_required.unicode);
    assert_eq!(ascii.glyph_fail(), tokens.glyphs.action_required.ascii);
    assert_eq!(unicode.glyph_warn(), tokens.glyphs.degraded.unicode);
    assert_eq!(ascii.glyph_warn(), tokens.glyphs.degraded.ascii);
    assert_eq!(unicode.glyph_active(), tokens.glyphs.healthy.unicode);
    assert_eq!(ascii.glyph_active(), tokens.glyphs.healthy.ascii);
    assert_eq!(
        unicode.glyph_waiting(),
        tokens.glyphs.healthy.select_hollow(true)
    );
    assert_eq!(
        ascii.glyph_waiting(),
        tokens.glyphs.healthy.select_hollow(false)
    );
    assert_eq!(unicode.glyph_cached(), tokens.glyphs.progressing.unicode);
    assert_eq!(ascii.glyph_cached(), tokens.glyphs.progressing.ascii);
    assert_eq!(unicode.glyph_dash(), tokens.typography.null_placeholder);
    assert_eq!(ascii.glyph_dash(), "-");

    assert_eq!(
        unicode.glyph_useful_compute(),
        tokens.telemetry_glyphs.useful_compute.unicode
    );
    assert_eq!(
        ascii.glyph_useful_compute(),
        tokens.telemetry_glyphs.useful_compute.ascii
    );
    assert_eq!(
        unicode.glyph_declared_idle(),
        tokens.telemetry_glyphs.declared_idle.unicode
    );
    assert_eq!(
        ascii.glyph_declared_idle(),
        tokens.telemetry_glyphs.declared_idle.ascii
    );
    assert_eq!(
        unicode.glyph_not_observed(),
        tokens.telemetry_glyphs.not_observed.unicode
    );
    assert_eq!(
        ascii.glyph_not_observed(),
        tokens.telemetry_glyphs.not_observed.ascii
    );
    assert_eq!(
        unicode.glyph_lower_bound(),
        tokens.telemetry_glyphs.lower_bound_prefix.unicode
    );
    assert_eq!(
        ascii.glyph_lower_bound(),
        tokens.telemetry_glyphs.lower_bound_prefix.ascii
    );
}
