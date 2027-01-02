use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

use super::layout::{
    LiveField, SERVICE_NAME_COLUMN, SERVICE_ROW_OVERHEAD, first_fitting_layout, middle_ellipsis,
    service_bar_message, service_message_budget, service_name_column, take_columns,
    take_last_columns, truncate_line, truncate_to_width,
};
use super::prepare::{ServiceProgress, ServiceState};
use super::test_hooks::TestProgressEnv;
use super::wait::{FsProbeLine, fs_probe_live_message, wait_live_message};
use super::*;
use crate::job::{
    QueueDiagnostics, QueueWaitReporter, QueueWaitUpdate, SchedulerSource, SchedulerStatus,
};
use crate::memory::format_binary_bytes;
use crate::planner::build_plan;
use crate::preflight::FsProbeReporter;
use crate::prepare::{
    ArtifactAction, ArtifactStatus, PREPARE_VERBOSE_ENV, PrepareReporter, PrepareSummary,
    ServicePrepareResult,
};
use crate::runtime_plan::{RuntimePlan, build_runtime_plan};
use crate::spec::ComposeSpec;

#[test]
fn resolve_progress_mode_covers_tty_ci_term_and_no_color() {
    use ProgressMode::{Hidden, Plain, Spinner};
    let xterm = Some("xterm-256color");
    // (enabled, tty, TERM, CI, NO_COLOR) -> mode
    let cases = [
        ((true, true, xterm, None, None), Spinner),
        ((true, false, xterm, None, None), Plain),
        ((true, true, xterm, None, Some("1")), Plain),
        ((true, true, xterm, None, Some("")), Spinner),
        ((true, true, Some("dumb"), None, None), Plain),
        ((true, true, None, None, None), Plain),
        ((true, true, Some(""), None, None), Plain),
        ((true, true, xterm, Some("true"), None), Plain),
        ((true, true, xterm, Some(""), None), Spinner),
        ((false, true, xterm, None, None), Hidden),
        ((false, false, Some("dumb"), Some("1"), Some("1")), Hidden),
    ];
    for ((enabled, tty, term, ci, no_color), expected) in cases {
        assert_eq!(
            resolve_progress_mode(enabled, tty, term, ci, no_color),
            expected,
            "enabled={enabled} tty={tty} TERM={term:?} CI={ci:?} NO_COLOR={no_color:?}"
        );
    }
}

#[test]
fn progress_reporter_run_result_covers_success_and_failure() {
    let hidden = ProgressReporter {
        mode: ProgressMode::Hidden,
        step: None,
    };
    let ok = hidden
        .run_result("ok", || -> Result<_, &'static str> { Ok(7) })
        .expect("success result");
    assert_eq!(ok, 7);
    let err = hidden
        .run_result("err", || -> Result<(), &'static str> { Err("boom") })
        .expect_err("failure result");
    assert_eq!(err, "boom");
    assert!(!hidden.enabled());
}

#[test]
fn progress_step_helpers_cover_plain_spinner_and_hidden_paths() {
    let plain = ProgressStep::new(ProgressMode::Plain, None, "plain".into());
    assert!(plain.pb.is_none());
    assert!(!plain.finished);
    plain.finish();

    // Unit tests never run on a terminal, so a requested spinner is hidden
    // by indicatif and must demote to plain lines instead of vanishing.
    let spinner = ProgressStep::new(ProgressMode::Spinner, None, "spinner".into());
    if spinner.pb.is_none() {
        assert_eq!(spinner.mode, ProgressMode::Plain);
    }
    spinner.fail();

    let hidden = ProgressStep::new(ProgressMode::Hidden, None, "hidden".into());
    hidden.finish();
}

#[test]
fn completion_lines_keep_plain_badges_and_use_glyphs_for_spinners() {
    let style = StyleContext::for_test(false, true);
    let step = Some(StepIndex { index: 3, total: 5 });
    let elapsed = Duration::from_millis(1_500);
    assert_eq!(
        completion_line(
            &style,
            ProgressMode::Plain,
            Outcome::Done,
            step,
            "Rendering",
            elapsed
        ),
        "[done] Rendering (1.5s)"
    );
    assert_eq!(
        completion_line(
            &style,
            ProgressMode::Plain,
            Outcome::Failed,
            None,
            "Submit",
            elapsed
        ),
        "[fail] Submit (1.5s)"
    );
    assert_eq!(
        completion_line(
            &style,
            ProgressMode::Plain,
            Outcome::Checked,
            None,
            "Preflight",
            elapsed
        ),
        "[checked] Preflight (1.5s)"
    );
    assert_eq!(
        completion_line(
            &style,
            ProgressMode::Spinner,
            Outcome::Done,
            step,
            "Rendering",
            elapsed
        ),
        "\u{2713} [3/5] Rendering (1.5s)"
    );
    let ascii = StyleContext::for_test(false, false);
    assert_eq!(
        completion_line(
            &ascii,
            ProgressMode::Spinner,
            Outcome::Failed,
            None,
            "Submit",
            elapsed
        ),
        "x Submit (1.5s)"
    );
}

#[test]
fn format_elapsed_covers_subsecond_seconds_and_minutes() {
    assert_eq!(format_elapsed(Duration::from_millis(345)), "345ms");
    assert_eq!(format_elapsed(Duration::from_millis(1500)), "1.5s");
    assert_eq!(format_elapsed(Duration::from_secs(125)), "2m05s");
}

#[test]
fn elapsed_compact_uses_whole_units() {
    assert_eq!(format_elapsed_compact(Duration::from_millis(999)), "0s");
    assert_eq!(format_elapsed_compact(Duration::from_secs(14)), "14s");
    assert_eq!(format_elapsed_compact(Duration::from_secs(125)), "2m05s");
    assert_eq!(format_elapsed_compact(Duration::from_secs(3_725)), "1h02m");
}

#[test]
fn plain_heartbeats_follow_30s_then_minutely_then_five_minute_cadence() {
    let mut beats = Vec::new();
    let mut previous = None;
    for _ in 0..14 {
        let next = next_heartbeat(previous);
        beats.push(next.as_secs());
        previous = Some(next);
    }
    assert_eq!(
        beats,
        vec![
            30, 90, 150, 210, 270, 330, 390, 450, 510, 570, 630, 930, 1230, 1530
        ]
    );

    let start = Instant::now();
    let mut heartbeat = Heartbeat {
        started: start,
        last: None,
        fixed_interval: None,
    };
    assert_eq!(heartbeat.due(start + Duration::from_secs(29)), None);
    assert!(heartbeat.due(start + Duration::from_secs(31)).is_some());
    assert_eq!(heartbeat.due(start + Duration::from_secs(60)), None);
    assert!(heartbeat.due(start + Duration::from_secs(91)).is_some());
}

#[test]
fn heartbeat_after_a_long_pause_fires_once_instead_of_catching_up() {
    let start = Instant::now();
    let mut heartbeat = Heartbeat {
        started: start,
        last: None,
        fixed_interval: None,
    };
    let resumed = start + Duration::from_secs(20 * 60);
    assert_eq!(heartbeat.due(resumed), Some(Duration::from_secs(20 * 60)));
    for later in [1, 60, 299] {
        assert_eq!(
            heartbeat.due(resumed + Duration::from_secs(later)),
            None,
            "no catch-up beat {later}s after the resumed one"
        );
    }
    assert!(heartbeat.due(resumed + Duration::from_secs(300)).is_some());

    let interval = Duration::from_millis(100);
    let mut fixed = Heartbeat {
        started: start,
        last: None,
        fixed_interval: Some(interval),
    };
    let resumed = start + 50 * interval;
    assert!(fixed.due(resumed).is_some());
    assert_eq!(fixed.due(resumed + Duration::from_millis(1)), None);
    assert_eq!(
        fixed.due(resumed + interval - Duration::from_millis(1)),
        None
    );
    assert!(fixed.due(resumed + interval).is_some());
}

#[test]
fn truncate_to_width_never_exceeds_narrow_widths() {
    let ascii = StyleContext::for_test(false, false);
    let unicode = StyleContext::for_test(false, true);
    assert_eq!(truncate_to_width(&ascii, "importing", 2), "..");
    assert_eq!(truncate_to_width(&ascii, "importing", 4), "i...");
    assert_eq!(truncate_to_width(&unicode, "importing", 0), "");
    assert_eq!(truncate_to_width(&unicode, "importing", 1), "\u{2026}");
    for style in [&ascii, &unicode] {
        for text in [
            "importing docker://pytorch",
            "数据数据数据数据",
            "3.0 GiB written",
        ] {
            for width in 0..=32 {
                let cut = truncate_to_width(style, text, width);
                assert!(cut.width() <= width, "{cut:?} is wider than {width}");
            }
        }
    }
}

#[test]
fn service_bar_message_fits_every_narrow_budget_and_keeps_bytes_longest() {
    let long_phase = "importing docker://registry.example.org/team/image:2026.12";
    let long_line = "Fetching image layer sha256:0123456789abcdef (37/112)";
    for style in [
        StyleContext::for_test(false, true),
        StyleContext::for_test(false, false),
    ] {
        for (phase, line, bytes) in [
            (long_phase, long_line, 3 * 1024 * 1024 * 1024),
            (long_phase, "", 2048),
            (long_phase, long_line, 0),
            ("", "", 0),
            ("数据数据数据数据", "", 512 * 1024 * 1024),
        ] {
            let written = (bytes > 0).then(|| format!("{} written", format_binary_bytes(bytes)));
            for budget in 0..=80 {
                let message = service_bar_message(&style, phase, line, bytes, Some(budget));
                assert!(
                    message.width() <= budget,
                    "{message:?} is {} columns, budget {budget}",
                    message.width()
                );
                if let Some(written) = &written
                    && written.width() <= budget
                {
                    assert!(
                        message.contains(written.as_str()),
                        "bytes dropped at budget {budget}: {message:?}"
                    );
                }
                let size = format_binary_bytes(bytes);
                if bytes > 0 && size.width() <= budget {
                    assert!(
                        message.contains(size.as_str()),
                        "size dropped at budget {budget}: {message:?}"
                    );
                }
            }
        }
    }
}

fn hidden_prepare_progress(names: &[&str]) -> PrepareProgress {
    let services = names
        .iter()
        .map(|name| ServiceProgress {
            name: (*name).to_string(),
            bar: None,
            phase: String::new(),
            line: String::new(),
            bytes: 0,
            started: None,
            ended: None,
            state: ServiceState::Waiting,
            heartbeat: Heartbeat::new(),
        })
        .collect();
    PrepareProgress {
        mode: ProgressMode::Hidden,
        step: None,
        style: StyleContext::for_test(false, false),
        multi: None,
        header: None,
        services: RefCell::new(services),
        active: Cell::new(None),
        notices: RefCell::new(HashSet::new()),
    }
}

fn service_states(progress: &PrepareProgress) -> Vec<(String, ServiceState)> {
    progress
        .services
        .borrow()
        .iter()
        .map(|service| (service.name.clone(), service.state))
        .collect()
}

#[test]
fn prepare_failure_after_a_service_settles_is_not_blamed_on_that_service() {
    use ServiceState::{Built, Cached, Failed, Waiting};

    // `worker` fails before reporting any event of its own.
    let progress = hidden_prepare_progress(&["api", "worker"]);
    let result = progress.run("Preparing images", || {
        progress.step_started("api", "importing docker://api");
        progress.step_completed("api");
        Err(anyhow::anyhow!("worker image is missing"))
    });
    assert!(result.is_err());
    assert_eq!(
        service_states(&progress),
        [("api".to_string(), Built), ("worker".to_string(), Waiting)]
    );

    let progress = hidden_prepare_progress(&["api", "worker"]);
    let result = progress.run("Preparing images", || {
        progress.step_started("api", "waiting for another hpc-compose build");
        progress.step_reused("api");
        Err(anyhow::anyhow!("worker image is missing"))
    });
    assert!(result.is_err());
    assert_eq!(
        service_states(&progress),
        [("api".to_string(), Cached), ("worker".to_string(), Waiting)]
    );

    // The service still running when prepare fails is the one blamed.
    let progress = hidden_prepare_progress(&["api", "worker"]);
    let result = progress.run("Preparing images", || {
        progress.step_started("api", "importing docker://api");
        progress.step_completed("api");
        progress.step_started("worker", "importing docker://worker");
        Err(anyhow::anyhow!("worker import failed"))
    });
    assert!(result.is_err());
    assert_eq!(
        service_states(&progress),
        [("api".to_string(), Built), ("worker".to_string(), Failed)]
    );
}

#[test]
fn service_bar_message_never_bakes_in_elapsed_time() {
    let style = StyleContext::for_test(false, true);
    assert_eq!(service_bar_message(&style, "", "", 0, None), "waiting");
    assert_eq!(
        service_bar_message(&style, "importing docker://pytorch", "", 0, None),
        "importing docker://pytorch"
    );
    assert_eq!(
        service_bar_message(
            &style,
            "importing docker://pytorch",
            "Parsing layer 3/12",
            512 * 1024 * 1024,
            None,
        ),
        "importing docker://pytorch \u{b7} 512.0 MiB written \u{b7} Parsing layer 3/12"
    );
    let ascii = StyleContext::for_test(false, false);
    assert_eq!(
        service_bar_message(&ascii, "exporting", "", 2048, None),
        "exporting - 2.0 KiB written"
    );
}

#[test]
fn service_rows_fit_80_columns_with_bytes_and_elapsed_visible() {
    let style = StyleContext::for_test(false, true);
    let budget = service_message_budget(80);
    assert_eq!(budget, 80 - SERVICE_ROW_OVERHEAD);
    let long_phase =
        "importing docker://registry.example.org/team/very-long-image-name:2026.12-cuda12.4";
    let long_line = "Fetching image layer sha256:0123456789abcdef0123456789abcdef (37/112)";
    for (phase, line, bytes) in [
        (long_phase, long_line, 3 * 1024 * 1024 * 1024),
        (long_phase, "", 0),
        ("importing docker://vllm", long_line, 1024 * 1024),
        ("exporting prepared image", "", 0),
    ] {
        let message = service_bar_message(&style, phase, line, bytes, Some(budget));
        assert!(
            message.width() <= budget,
            "{message:?} is {} columns, budget {budget}",
            message.width()
        );
        if bytes > 0 {
            assert!(message.contains("written"), "bytes dropped: {message:?}");
        }
        // The full row (indent, name column, message, elapsed column)
        // fits on 80 columns, so the right-pinned elapsed is never cut.
        let row = format!("    {:<14} {message} {:>6}", "trainer", "12m05s");
        assert!(row.width() <= 80, "row overflows: {row:?}");
        assert!(row.ends_with("12m05s"));
    }
}

#[test]
fn middle_ellipsis_keeps_both_ends_and_never_exceeds_width() {
    let unicode = StyleContext::for_test(false, true);
    let ascii = StyleContext::for_test(false, false);
    let worker = "distributed-evaluation-long-context-tensor-parallel-worker-17";
    assert_eq!(
        middle_ellipsis(&unicode, worker, 14),
        "distri\u{2026}rker-17"
    );
    assert_eq!(middle_ellipsis(&ascii, worker, 14), "distr...ker-17");
    assert_eq!(middle_ellipsis(&unicode, "cache", 14), "cache");
    for style in [&unicode, &ascii] {
        for text in [
            worker,
            "/cluster/shared/data",
            "\u{6570}\u{636e}\u{6570}\u{636e}\u{6570}",
        ] {
            for width in 0..=24 {
                let cut = middle_ellipsis(style, text, width);
                assert!(cut.width() <= width, "{cut:?} is wider than {width}");
            }
        }
    }
}

#[test]
fn take_last_columns_and_middle_ellipsis_respect_variation_selectors_and_combining_marks() {
    let unicode = StyleContext::for_test(false, true);
    let ascii = StyleContext::for_test(false, false);

    // Warning sign + emoji variation selector renders 2 columns wide even
    // though each scalar's individual width sums to 1 + 0 = 1.
    let emoji = "x\u{26A0}\u{FE0F}";
    assert_eq!(take_last_columns(emoji, 0), "");
    assert_eq!(take_last_columns(emoji, 1), "");
    assert_eq!(take_last_columns(emoji, 2), "\u{26A0}\u{FE0F}");
    assert_eq!(take_last_columns(emoji, 3), emoji);

    // Combining acute accent must never become the leading char of a suffix.
    let combining = "a\u{0301}bc";
    assert_eq!(take_last_columns(combining, 0), "");
    assert_eq!(take_last_columns(combining, 1), "c");
    assert_eq!(take_last_columns(combining, 2), "bc");
    assert_eq!(take_last_columns(combining, 3), combining);
    assert_eq!(middle_ellipsis(&unicode, "xxa\u{0301}bc", 4), "x\u{2026}bc");

    // Single-pass `take_columns` preserves whole grapheme clusters and wide glyphs.
    assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 0), "");
    assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 1), "");
    assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 2), "\u{26A0}\u{FE0F}");
    assert_eq!(take_columns("\u{26A0}\u{FE0F}x", 3), "\u{26A0}\u{FE0F}x");
    assert_eq!(take_columns(combining, 1), "a\u{0301}");
    assert_eq!(take_columns("漢字abc", 3), "漢");
    assert_eq!(take_columns("漢字abc", 4), "漢字");
    let large = "a".repeat(20_000);
    assert_eq!(take_columns(&large, 128).len(), 128);

    for text in [emoji, combining, "xxa\u{0301}bc"] {
        for width in 0..=10 {
            let suffix = take_last_columns(text, width);
            assert!(
                suffix.width() <= width,
                "suffix {suffix:?} of {text:?} exceeds width {width}"
            );
            assert_ne!(
                suffix.chars().next().and_then(UnicodeWidthChar::width),
                Some(0),
                "suffix {suffix:?} of {text:?} must not start with a zero-width scalar"
            );
            for style in [&unicode, &ascii] {
                let cut = middle_ellipsis(style, text, width);
                assert!(
                    cut.width() <= width,
                    "{cut:?} of {text:?} is wider than {width}"
                );
            }
        }
    }
}

#[test]
fn long_service_names_keep_bytes_and_elapsed_on_an_80_column_row() {
    for style in [
        StyleContext::for_test(false, true),
        StyleContext::for_test(false, false),
    ] {
        let name = service_name_column(
            &style,
            "distributed-evaluation-long-context-tensor-parallel-worker-01",
        );
        assert_eq!(name.width(), SERVICE_NAME_COLUMN);
        assert!(name.ends_with("-01"), "{name:?}");
        let message = service_bar_message(
            &style,
            "importing docker://registry.example.org/team/very-long-image-name:2026.12",
            "Fetching layer sha256:0123456789abcdef (37/112)",
            1536 * 1024 * 1024,
            Some(service_message_budget(80)),
        );
        let row = format!("    {name:<14} {message} {:>6}", "12m05s");
        assert!(row.width() <= 80, "row overflows: {row:?}");
        assert!(row.contains("1.5 GiB written"), "{row:?}");
        assert!(row.ends_with("12m05s"), "{row:?}");
    }
}

#[test]
fn wait_line_keeps_time_left_whole_at_40_80_and_120_columns() {
    for style in [
        StyleContext::for_test(false, true),
        StyleContext::for_test(false, false),
    ] {
        for width in [40, 80, 120] {
            let message = wait_live_message(
                &style,
                "MPI smoke probe",
                "job 90300252 running",
                Some("44s left"),
                Some(width),
            );
            // The spinner row: glyph, space, message, space, elapsed.
            let row = format!("| {message} {:>6}", "59m59s");
            assert!(row.width() <= width, "{width}: {row:?}");
            assert!(message.ends_with("44s left"), "{width}: {message:?}");
            assert!(
                message.contains("job 90300252 running"),
                "{width}: {message:?}"
            );
            if width >= 80 {
                assert!(message.starts_with("MPI smoke probe"), "{message:?}");
            }
        }
    }
    // Piped output keeps every field whole.
    let style = StyleContext::for_test(false, true);
    assert_eq!(
        wait_live_message(&style, "MPI smoke probe", "queued", Some("44s left"), None),
        "MPI smoke probe \u{b7} queued \u{b7} 44s left"
    );
}

#[test]
fn fs_probe_line_keeps_job_and_time_left_with_a_long_shared_path() {
    let probe = "fs probe 1/3: cache";
    let path = "/cluster/shared/experiments/long-context-window/reproducibility/inputs";
    for style in [
        StyleContext::for_test(false, true),
        StyleContext::for_test(false, false),
    ] {
        for width in [40, 80, 120] {
            let message = fs_probe_live_message(
                &style,
                &FsProbeLine {
                    step_prefix: "[1/5] ",
                    step_message: "Running preflight checks",
                    probe,
                    path,
                    job_id: Some("90300250"),
                    remaining: "44s left",
                },
                Some(width),
            );
            let row = format!("| [1/5] {message} {:>6}", "59m59s");
            assert!(row.width() <= width, "{width}: {row:?}");
            assert!(
                message.ends_with("job 90300250 \u{b7} 44s left")
                    || message.ends_with("job 90300250 - 44s left"),
                "{width}: {message:?}"
            );
            if width >= 80 {
                assert!(
                    message.contains("fs probe 1/3: cache /cluster"),
                    "{message:?}"
                );
                assert!(message.contains("/inputs"), "{message:?}");
            }
            if width >= 120 {
                assert!(
                    message.starts_with("Running preflight checks"),
                    "{message:?}"
                );
            }
        }
    }
}

#[test]
fn pipeline_stepper_numbers_steps_and_renders_overview() {
    let stepper = PipelineStepper {
        mode: ProgressMode::Plain,
        steps: vec![
            ("preflight", "preflight".to_string()),
            ("prepare", "prepare (2 images)".to_string()),
            ("render", "render".to_string()),
            ("submit", "submit".to_string()),
        ],
    };
    assert_eq!(
        stepper.step("render"),
        Some(StepIndex { index: 3, total: 4 })
    );
    assert_eq!(stepper.step("watch"), None);
    assert_eq!(step_prefix(stepper.step("prepare")), "[2/4] ");
    assert_eq!(step_prefix(None), "");
    assert_eq!(
        stepper.overview(&StyleContext::for_test(false, false)),
        "preflight -> prepare (2 images) -> render -> submit"
    );
    assert_eq!(
        stepper.overview(&StyleContext::for_test(false, true)),
        "preflight \u{2192} prepare (2 images) \u{2192} render \u{2192} submit"
    );
}

fn plan_from_yaml(yaml: &str) -> RuntimePlan {
    let tmpdir = tempfile::tempdir().expect("tempdir");
    let path = tmpdir.path().join("compose.yaml");
    std::fs::write(&path, yaml).expect("write compose yaml");
    let spec = ComposeSpec::load_with_interpolation_vars_from_str(&path, yaml, &BTreeMap::new())
        .expect("parse compose yaml");
    let plan = build_plan(&path, spec).expect("build plan");
    build_runtime_plan(&plan)
}

fn remote_services_plan(names: &[&str]) -> RuntimePlan {
    let mut yaml =
        String::from("name: progress-test\nslurm:\n  cache_dir: /shared/cache\nservices:\n");
    for name in names {
        yaml.push_str(&format!(
            "  {name}:\n    image: alpine:3.20\n    command: /bin/true\n"
        ));
    }
    plan_from_yaml(&yaml)
}

fn make_service_result(name: &str, action: ArtifactAction) -> ServicePrepareResult {
    ServicePrepareResult {
        service_name: name.to_string(),
        base_image: None,
        runtime_image: ArtifactStatus {
            path: PathBuf::from(format!("/shared/cache/{name}.sqsh")),
            action,
            note: None,
            artifact_sha256: None,
            registry_digest: None,
            base_artifact_sha256: None,
            prepare_recipe_sha256: None,
            verification: None,
        },
    }
}

#[test]
fn buffered_term_spinner_is_visible_and_drives_prepare_progress_modes() {
    let host_plan = plan_from_yaml(
        "name: host-plan\nruntime:\n  backend: host\nslurm:\n  cache_dir: /shared/cache\nservices:\n  app:\n    command: /bin/true\n",
    );
    assert_eq!(image_work_count(&host_plan), 0);

    let plan = remote_services_plan(&["api", "worker", "sidecar"]);
    assert_eq!(image_work_count(&plan), 3);

    // Spinner mode with BufferedTerm: non-hidden MultiProgress + live rows + persistent lines.
    {
        let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let step = Some(StepIndex { index: 2, total: 4 });
        let progress = PrepareProgress::new_with_step(&plan, true, step, false);
        assert_eq!(progress.mode, ProgressMode::Spinner);
        assert!(progress.multi.is_some());
        assert!(progress.header.is_some());

        let summary = progress
            .run("Preparing runtime artifacts", || {
                progress.step_started("api", "importing docker://api");
                progress.step_output("api", &"x".repeat(140));
                progress.step_bytes("api", 2 * 1024 * 1024);
                progress.step_notice("api", "retrying manifest lookup");
                progress.step_notice("api", "retrying manifest lookup"); // deduplicated
                progress.tick();
                // Switching to `worker` automatically settles `api` as Built.
                progress.step_started("worker", "importing docker://worker");
                progress.step_output("worker", "Downloading layer 2/5");
                progress.step_bytes("worker", 512 * 1024);
                progress.step_reused("sidecar");
                progress.step_reused("sidecar"); // idempotent
                progress.step_started("unknown-svc", "ignored in spinner");
                progress.step_output("unknown-svc", "ignored");
                progress.step_bytes("unknown-svc", 42);
                Ok(PrepareSummary {
                    services: vec![
                        make_service_result("api", ArtifactAction::Built),
                        make_service_result("worker", ArtifactAction::Built),
                        make_service_result("sidecar", ArtifactAction::Reused),
                        make_service_result("local", ArtifactAction::Present),
                        make_service_result("ghost", ArtifactAction::Built),
                    ],
                })
            })
            .expect("prepare spinner run");
        assert_eq!(summary.services.len(), 5);
        let output = env.captured();
        assert!(output.contains("api built"), "{output}");
        assert!(output.contains("worker built"), "{output}");
        assert!(output.contains("sidecar cached"), "{output}");
        assert!(
            output.contains("note: retrying manifest lookup"),
            "{output}"
        );
    }

    // Spinner mode with failure blames active service and clears live rows on drop.
    {
        let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let progress = PrepareProgress::new(&plan, true, false);
        let err = progress
            .run("Preparing runtime artifacts", || {
                progress.step_started("api", "importing docker://api");
                Err(anyhow::anyhow!("import failed"))
            })
            .expect_err("expected prepare failure");
        assert!(err.to_string().contains("import failed"));
        assert!(env.captured().contains("api failed"));
    }

    // Spinner mode with > MAX_IDLE_ROWS (7 services) creates bars lazily on step_started,
    // and 0-image plan uses step_style header.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let zero_progress = PrepareProgress::new(&host_plan, true, false);
        assert_eq!(zero_progress.mode, ProgressMode::Spinner);
        zero_progress.clear_live_rows();

        let many_plan = remote_services_plan(&["s1", "s2", "s3", "s4", "s5", "s6", "s7"]);
        let many_progress = PrepareProgress::new(&many_plan, true, false);
        assert_eq!(many_progress.mode, ProgressMode::Spinner);
        assert!(
            many_progress
                .services
                .borrow()
                .iter()
                .all(|s| s.bar.is_none())
        );
        many_progress.step_started("s1", "importing");
        assert!(many_progress.services.borrow()[0].bar.is_some());
        many_progress.step_completed("s1");
    }

    // Spinner requested without a visible draw target demotes to Plain.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
        let demoted = PrepareProgress::new(&plan, true, false);
        assert_eq!(demoted.mode, ProgressMode::Plain);
    }

    // Plain mode with forced-due heartbeats, notices, unknown service, and finish_from_summary.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
        let plain = PrepareProgress::new(&plan, true, false);
        assert_eq!(plain.mode, ProgressMode::Plain);
        let _ = plain.run("Preparing runtime artifacts", || {
            plain.step_started("unknown-svc", "probing");
            plain.step_started("api", "importing docker://api");
            plain.services.borrow_mut()[0].heartbeat.started =
                Instant::now() - Duration::from_secs(60);
            plain.step_output("api", "layer 1");
            plain.services.borrow_mut()[0].heartbeat.started =
                Instant::now() - Duration::from_secs(120);
            plain.services.borrow_mut()[0].heartbeat.last = None;
            plain.step_bytes("api", 4096);
            plain.tick();
            plain.step_notice("api", "plain notice");
            plain.step_completed("api");
            plain.step_started("worker", "building");
            Err(anyhow::anyhow!("plain failure"))
        });
    }

    // Hidden mode suppresses notices and heartbeats cleanly.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
        let hidden = PrepareProgress::new(&plan, false, false);
        assert_eq!(hidden.mode, ProgressMode::Hidden);
        hidden.step_started("api", "importing");
        hidden.step_notice("api", "suppressed");
        hidden.tick();
        hidden.step_reused("api");
    }
}

#[test]
fn prepare_progress_demotes_spinner_to_plain_from_explicit_verbose_without_reading_env() {
    struct EnvRestore(Option<std::ffi::OsString>);
    impl Drop for EnvRestore {
        fn drop(&mut self) {
            // SAFETY: caller holds `crate::test_support::env_lock()`.
            unsafe {
                match &self.0 {
                    Some(val) => std::env::set_var(PREPARE_VERBOSE_ENV, val),
                    None => std::env::remove_var(PREPARE_VERBOSE_ENV),
                }
            }
        }
    }

    let _env_guard = crate::test_support::env_lock().lock().expect("env lock");
    let _restore = EnvRestore(std::env::var_os(PREPARE_VERBOSE_ENV));
    // SAFETY: serialized via `env_lock()`.
    unsafe { std::env::remove_var(PREPARE_VERBOSE_ENV) };

    let plan = remote_services_plan(&["api"]);

    // Explicit verbose=true demotes Spinner -> Plain even with the env var unset,
    // and does not touch the process environment.
    {
        let _progress_env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let progress = PrepareProgress::new(&plan, true, true);
        assert_eq!(progress.mode, ProgressMode::Plain);
        assert!(progress.multi.is_none());

        let stepped = PrepareProgress::new_with_step(
            &plan,
            true,
            Some(StepIndex { index: 2, total: 4 }),
            true,
        );
        assert_eq!(stepped.mode, ProgressMode::Plain);
        assert!(stepped.multi.is_none());

        let hidden = PrepareProgress::new(&plan, false, true);
        assert_eq!(hidden.mode, ProgressMode::Hidden);
    }
    assert_eq!(std::env::var_os(PREPARE_VERBOSE_ENV), None);

    // Explicit verbose=false keeps Spinner even when the env var is set, proving
    // PrepareProgress relies strictly on the caller-supplied verbose flag.
    // SAFETY: serialized via `env_lock()`.
    unsafe { std::env::set_var(PREPARE_VERBOSE_ENV, "1") };
    {
        let _progress_env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let spinner = PrepareProgress::new(&plan, true, false);
        assert_eq!(spinner.mode, ProgressMode::Spinner);
        assert!(spinner.multi.is_some());
    }
}

#[test]
fn queue_wait_progress_drives_plain_hidden_and_spinner_transitions() {
    let pending_status = SchedulerStatus {
        state: "PENDING".to_string(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: Some("waiting in partition gpu".to_string()),
    };
    let known_diag = QueueDiagnostics {
        pending_reason: Some("Resources".to_string()),
        eligible_time: Some("2026-01-01T00:00:00".to_string()),
        start_time: Some("2026-01-01T00:05:00".to_string()),
    };
    let unknown_diag = QueueDiagnostics {
        pending_reason: Some("CustomSiteHold".to_string()),
        eligible_time: None,
        start_time: None,
    };
    let running_status = SchedulerStatus {
        state: "RUNNING".to_string(),
        source: SchedulerSource::Squeue,
        terminal: false,
        failed: false,
        detail: None,
    };
    let failed_status = SchedulerStatus {
        state: "FAILED".to_string(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: true,
        detail: None,
    };
    let completed_status = SchedulerStatus {
        state: "COMPLETED".to_string(),
        source: SchedulerSource::Sacct,
        terminal: true,
        failed: false,
        detail: None,
    };

    // Spinner mode with BufferedTerm.
    {
        let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let queue = QueueWaitProgress::new(true, Some(StepIndex { index: 4, total: 5 }));
        assert_eq!(queue.last_state(), "PENDING");
        queue.on_waiting("42001");
        assert!(queue.pb.borrow().is_some());

        let update_known = QueueWaitUpdate {
            job_id: "42001",
            status: &pending_status,
            diagnostics: Some(&known_diag),
            waited: Duration::from_secs(12),
        };
        queue.on_state_change(&update_known);
        assert_eq!(queue.last_state(), "PENDING");
        let msg_known = queue.live_message(&update_known);
        assert!(msg_known.contains("Resources"), "{msg_known}");
        assert!(
            msg_known.contains("est. start 2026-01-01T00:05:00"),
            "{msg_known}"
        );

        let update_unknown = QueueWaitUpdate {
            job_id: "42001",
            status: &pending_status,
            diagnostics: Some(&unknown_diag),
            waited: Duration::from_secs(20),
        };
        queue.on_reason_change(&update_unknown);
        let msg_unknown = queue.live_message(&update_unknown);
        assert!(msg_unknown.contains("CustomSiteHold"), "{msg_unknown}");

        queue.on_tick(&update_unknown);
        queue.on_pending_warning("job 42001 still queued");
        queue.on_state_change(&QueueWaitUpdate {
            job_id: "42001",
            status: &running_status,
            diagnostics: None,
            waited: Duration::from_secs(35),
        });
        assert_eq!(queue.last_state(), "RUNNING");
        queue.on_done(&running_status);
        assert!(queue.pb.borrow().is_none());
        // Second on_done is a no-op once spinner is taken.
        queue.on_done(&running_status);

        // Also cover on_done for terminal Completed, Failed, and Drop cleanup.
        let q_done = QueueWaitProgress::new(true, None);
        q_done.on_waiting("42002");
        q_done.on_done(&completed_status);

        let q_fail = QueueWaitProgress::new(true, None);
        q_fail.on_waiting("42003");
        q_fail.on_done(&failed_status);

        let q_drop = QueueWaitProgress::new(true, None);
        q_drop.on_waiting("42004");
        drop(q_drop);

        assert!(env.captured().contains("waiting for job 42001 to start..."));
    }

    // Spinner mode with hidden target falls back to line output.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
        let fallback = QueueWaitProgress::new(true, None);
        fallback.on_waiting("42005");
        assert!(fallback.pb.borrow().is_none());
    }

    // Plain mode with due heartbeats (with and without pending_reason) and warnings.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
        let plain = QueueWaitProgress::new(true, None);
        plain.on_waiting("42006");
        let update_reason = QueueWaitUpdate {
            job_id: "42006",
            status: &pending_status,
            diagnostics: Some(&known_diag),
            waited: Duration::from_secs(45),
        };
        plain.on_state_change(&update_reason);
        plain.on_reason_change(&update_reason);
        let mut hb = plain.heartbeat.get();
        hb.started = Instant::now() - Duration::from_secs(60);
        plain.heartbeat.set(hb);
        plain.on_tick(&update_reason);
        plain.on_pending_warning("still waiting in queue");
        plain.on_done(&running_status);
    }

    // Hidden mode updates last_state but prints nothing.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
        let hidden = QueueWaitProgress::new(false, None);
        hidden.on_waiting("42007");
        let update = QueueWaitUpdate {
            job_id: "42007",
            status: &running_status,
            diagnostics: Some(&known_diag),
            waited: Duration::from_secs(5),
        };
        hidden.on_state_change(&update);
        hidden.on_reason_change(&update);
        hidden.on_tick(&update);
        hidden.on_pending_warning("suppressed");
        hidden.on_done(&running_status);
        assert_eq!(hidden.last_state(), "RUNNING");
    }
}

#[test]
fn wait_progress_fs_probe_counted_and_reporter_cover_all_modes() {
    // WaitProgress across Spinner, Spinner-fallback, Plain, and Hidden.
    {
        let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let wait = WaitProgress::new(true, "smoke test job 99", Some(Duration::from_secs(30)));
        assert_eq!(wait.mode, ProgressMode::Spinner);
        assert!(wait.pb.is_some());
        wait.set_phase("waiting for services");
        wait.set_phase("waiting for services"); // same phase triggers tick()
        wait.tick();
        wait.println("    service ready");
        wait.finish(true);
        wait.finish(false); // idempotent after first finish

        let wait_drop = WaitProgress::new(true, "unterminated wait", None);
        wait_drop.set_phase("polling");
        drop(wait_drop);
        assert!(env.captured().contains("service ready"));
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
        let demoted = WaitProgress::new(true, "demoted wait", Some(Duration::from_secs(10)));
        assert_eq!(demoted.mode, ProgressMode::Plain);
        demoted.finish(false);
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
        let plain = WaitProgress::new(true, "plain wait", Some(Duration::from_secs(60)));
        // Trigger heartbeat while phase is empty (uses label).
        let mut hb = plain.heartbeat.get();
        hb.started = Instant::now() - Duration::from_secs(60);
        plain.heartbeat.set(hb);
        plain.tick();
        plain.set_phase("waiting for job");
        // Trigger heartbeat with active phase.
        let mut hb = plain.heartbeat.get();
        hb.started = Instant::now() - Duration::from_secs(60);
        plain.heartbeat.set(hb);
        plain.tick();
        plain.println("plain detail");
        plain.finish(true);
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
        let hidden = WaitProgress::new(false, "hidden wait", None);
        hidden.set_phase("ignored");
        hidden.tick();
        hidden.println("ignored");
        hidden.finish(true);
    }

    // FsProbeProgress across Spinner, Plain (with heartbeat), and Hidden.
    {
        let env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let step = ProgressStep::new(
            ProgressMode::Spinner,
            Some(StepIndex { index: 1, total: 4 }),
            "Running preflight checks".into(),
        );
        assert_eq!(step.mode, ProgressMode::Spinner);
        step.note("checking shared filesystems");
        let probe = FsProbeProgress::new(&step, Duration::from_secs(60));
        probe.probe_started(1, 2, "cache", Path::new("/shared/cache"));
        probe.probe_submitted("55001");
        probe.probe_waiting();
        step.checked();
        assert!(env.captured().contains("submitted probe job 55001"));

        let cleared = ProgressStep::new(ProgressMode::Spinner, None, "clearing".into());
        cleared.clear();
        let dropped = ProgressStep::new(ProgressMode::Spinner, None, "dropping".into());
        drop(dropped);
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
        let step = ProgressStep::new(ProgressMode::Plain, None, "Running preflight".into());
        let probe = FsProbeProgress::new(&step, Duration::from_secs(60));
        probe.probe_started(1, 1, "work", Path::new("/shared/work"));
        let mut hb = probe.heartbeat.get();
        hb.started = Instant::now() - Duration::from_secs(60);
        probe.heartbeat.set(hb);
        probe.probe_waiting();
        probe.probe_submitted("55002");
        let mut hb = probe.heartbeat.get();
        hb.started = Instant::now() - Duration::from_secs(60);
        probe.heartbeat.set(hb);
        probe.probe_waiting();
        step.finish();
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
        let step = ProgressStep::new(ProgressMode::Hidden, None, "Hidden preflight".into());
        let probe = FsProbeProgress::new(&step, Duration::from_secs(30));
        probe.probe_started(1, 1, "cache", Path::new("/shared/cache"));
        probe.probe_submitted("55003");
        probe.probe_waiting();
        step.note("suppressed");
        step.clear();
    }

    // CountedProgress across Spinner, Spinner-fallback, Plain, and Hidden.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        let counted = CountedProgress::new(true, "Doctor checks", 2);
        assert_eq!(counted.mode, ProgressMode::Spinner);
        counted.start_item("slurm");
        counted.start_item("enroot");
        counted.finish(true);
        counted.finish(false); // idempotent

        let dropped = CountedProgress::new(true, "Dropped checks", 1);
        dropped.start_item("check");
        drop(dropped);
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, false);
        let demoted = CountedProgress::new(true, "Demoted checks", 1);
        assert_eq!(demoted.mode, ProgressMode::Plain);
        demoted.finish(false);
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Plain, false);
        let plain = CountedProgress::new(true, "Plain checks", 1);
        plain.start_item("only");
        plain.finish(true);
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
        let hidden = CountedProgress::new(false, "Hidden checks", 1);
        hidden.start_item("only");
        hidden.finish(true);
    }

    // ProgressReporter + PipelineStepper methods across modes.
    {
        let _env = TestProgressEnv::enter(ProgressMode::Spinner, true);
        assert!(ProgressReporter::interactive(true));
        assert!(!ProgressReporter::interactive(false));
        let stepper = PipelineStepper::new(
            true,
            vec![
                ("preflight", "preflight".to_string()),
                ("submit", "submit".to_string()),
            ],
        );
        stepper.print_overview();
        let reporter = ProgressReporter::new(true).with_step(stepper.step("preflight"));
        assert!(reporter.enabled());
        let pass = reporter
            .run_checked_result(
                "Checking",
                || -> Result<bool, &'static str> { Ok(false) },
                |failed| *failed,
            )
            .expect("checked pass");
        assert!(!pass);
        let fail_val = reporter
            .run_checked_result(
                "Checking fail",
                || -> Result<bool, &'static str> { Ok(true) },
                |failed| *failed,
            )
            .expect("checked fail");
        assert!(fail_val);
        let err = reporter
            .run_checked_result(
                "Checking err",
                || -> Result<bool, &'static str> { Err("io") },
                |failed| *failed,
            )
            .expect_err("checked err");
        assert_eq!(err, "io");
    }
    {
        let _env = TestProgressEnv::enter(ProgressMode::Hidden, false);
        let hidden_stepper = PipelineStepper::new(false, vec![("only", "only".to_string())]);
        assert_eq!(hidden_stepper.step("only"), None);
        hidden_stepper.print_overview();
    }
}

#[test]
fn first_fitting_layout_and_style_helpers_cover_shrinking_fallback_and_empty() {
    let unicode = StyleContext::for_test(true, true);
    let ascii = StyleContext::for_test(false, false);

    assert_eq!(tick_interval(&unicode), UTF8_TICK_INTERVAL);
    assert_eq!(tick_interval(&ascii), ASCII_TICK_INTERVAL);
    let _colored = spinner_style(&unicode, "{spinner:.cyan} {msg}", "{spinner} {msg}");
    let _plain = spinner_style(&ascii, "{spinner:.cyan} {msg}", "{spinner} {msg}");

    // Exact fit on first layout without shrinking.
    let exact = first_fitting_layout(
        &ascii,
        vec![vec![
            LiveField::whole("job 1"),
            LiveField::shrinkable("running", 4),
        ]],
        3,
        20,
    );
    assert_eq!(exact, vec!["job 1", "running"]);

    // Shrinks shrinkable_after while keeping prefix intact.
    let shrunk = first_fitting_layout(
        &ascii,
        vec![vec![LiveField::shrinkable_after(
            "probe: ",
            "/cluster/shared/very/long/path",
            10,
        )]],
        3,
        20,
    );
    assert_eq!(shrunk.len(), 1);
    assert!(shrunk[0].starts_with("probe: "), "{shrunk:?}");
    assert!(shrunk[0].len() <= 20, "{shrunk:?}");

    // Falls back to second layout when first cannot fit even at min_columns.
    let fallback = first_fitting_layout(
        &unicode,
        vec![
            vec![
                LiveField::whole("long fixed prefix"),
                LiveField::shrinkable("abcdefghijklmnop", 12),
            ],
            vec![LiveField::whole("short")],
        ],
        3,
        10,
    );
    assert_eq!(fallback, vec!["short"]);

    // Returns empty when no layout fits.
    let none = first_fitting_layout(
        &unicode,
        vec![vec![LiveField::whole("too wide for budget")]],
        3,
        5,
    );
    assert!(none.is_empty());

    // truncate_line leaves <=100 columns intact and respects the stream's ASCII/UTF-8 ellipsis.
    let exact_100 = "a".repeat(100);
    assert_eq!(truncate_line(&unicode, &exact_100), exact_100);
    assert_eq!(truncate_line(&ascii, &exact_100), exact_100);
    let over = "b".repeat(120);
    let cut_unicode = truncate_line(&unicode, &over);
    assert_eq!(cut_unicode.width(), 100);
    assert!(cut_unicode.ends_with('\u{2026}'));
    let cut_ascii = truncate_line(&ascii, &over);
    assert_eq!(cut_ascii.width(), 100);
    assert!(cut_ascii.ends_with("..."));
    assert!(!cut_ascii.contains('\u{2026}'));
}
