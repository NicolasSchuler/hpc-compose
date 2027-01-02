use unicode_width::UnicodeWidthStr;

use crate::design_tokens::design_tokens;
use crate::insight::patterns::PatternSeverity;
use crate::job::{AllocationEvidence, PhaseSourceKind};

use super::super::series::{
    ReportServiceLane, ServiceLaneStatus, SingleRunReportModel, WINDOW_LABEL_SEPARATOR,
    load_single_run_model_from_archive_with_options,
};
use super::super::test_fixtures::{FixtureRun, write_tracked_job};
use super::super::xml::escape_xml_inline;
use super::markdown::{escape_md_cell, render_receipt_markdown};
use super::model::{
    MAX_SERVICE_LINES, ReceiptBackdrop, ReceiptCharset, ReceiptLayout, ReceiptMetricLabel,
    ReceiptOptions, ReceiptVerdict, TEXT_INNER_WIDTH, wrap_note_lines,
};
use super::svg::{
    MIN_ROW_SHRINK, MONO_ADVANCE_EM, SVG_INNER_W, SVG_SCALE_SUMMARY, render_receipt_svg,
};
use super::text::{TextBox, render_receipt_text, render_receipt_text_in};
use super::view::build_receipt_view;
use crate::insight::patterns::PatternFinding;

const SUMMARY: ReceiptOptions = ReceiptOptions {
    co2_g_per_kwh: None,
    layout: ReceiptLayout::Summary,
    backdrop: ReceiptBackdrop::Tinted,
};

fn fixture_model(job_id: &str, gpus: usize) -> SingleRunReportModel {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new(job_id);
    run.gpus = gpus;
    write_tracked_job(tmp.path(), &run);
    load_single_run_model_from_archive_with_options(tmp.path(), Some(job_id), "bundle", false)
        .expect("load model")
}

fn warn_finding(title: &str) -> PatternFinding {
    PatternFinding {
        id: "startup_idle".to_string(),
        severity: PatternSeverity::Warn,
        title: title.to_string(),
        short_summary: String::new(),
        summary: String::new(),
        window_rel_s: None,
        evidence: Vec::new(),
    }
}

/// Byte offsets of the group headings, in the order they must appear.
fn heading_offsets(rendered: &str, headings: &[&str]) -> Vec<usize> {
    headings
        .iter()
        .map(|heading| {
            rendered
                .find(heading)
                .unwrap_or_else(|| panic!("missing heading {heading:?} in:\n{rendered}"))
        })
        .collect()
}

fn assert_box_lines_keep_width(text: &str) {
    let expected_w = TEXT_INNER_WIDTH + 4;
    for line in text.lines() {
        assert_eq!(
            UnicodeWidthStr::width(line),
            expected_w,
            "every box line must keep exact display width: {line:?}"
        );
    }
}

#[test]
fn receipt_groups_rows_under_what_ran_cost_and_measured_headings() {
    let model = fixture_model("98100", 1);
    let headings = [
        "WHAT RAN",
        "WHAT IT COST",
        "HOW MUCH WAS MEASURED",
        "DETAILS",
    ];

    let text = render_receipt_text(&model, &ReceiptOptions::default());
    let offsets = heading_offsets(&text, &headings);
    assert!(offsets.is_sorted(), "headings out of order:\n{text}");
    let between = |from: &str, to: &str| {
        let start = text.find(from).expect("from heading");
        let end = text.find(to).expect("to heading");
        &text[start..end]
    };
    let ran = between("WHAT RAN", "WHAT IT COST");
    assert!(ran.contains("api") && ran.contains("app"), "{text}");
    let cost = between("WHAT IT COST", "HOW MUCH WAS MEASURED");
    assert!(cost.contains("WALL TIME"), "{text}");
    assert!(cost.contains("GPU ENERGY"), "{text}");
    assert!(cost.contains("GPU IDLE"), "{text}");
    let measured = between("HOW MUCH WAS MEASURED", "DETAILS");
    assert!(measured.contains("TELEMETRY UPTIME"), "{text}");
    let details = &text[text.find("DETAILS").expect("details")..];
    assert!(details.contains("GPU UTIL"), "{text}");
    assert!(details.contains("PEAK VRAM"), "{text}");
    assert!(details.contains("PEAK POWER"), "{text}");
    assert!(
        !text.contains("COVERAGE") && !text.contains("IDLE GPU"),
        "the receipt uses one term per measurement:\n{text}"
    );
    assert_box_lines_keep_width(&text);

    let svg = render_receipt_svg(&model, &ReceiptOptions::default());
    let offsets = heading_offsets(
        &svg,
        &[
            ">WHAT RAN<",
            ">WHAT IT COST<",
            ">HOW MUCH WAS MEASURED<",
            ">DETAILS<",
        ],
    );
    assert!(offsets.is_sorted(), "headings out of order:\n{svg}");
    assert!(svg.contains(">TELEMETRY UPTIME<"), "{svg}");
    assert!(svg.contains(">GPU IDLE<"), "{svg}");
    assert!(svg.contains("GPU utilization gauge"), "{svg}");
    assert!(
        svg.contains("stroke-dasharray=\"0.1 4\" stroke-linecap=\"round\""),
        "rows must be tied to their values by dotted leaders:\n{svg}"
    );
}

#[test]
fn receipt_respects_lower_bound_energy_and_explicit_co2_opt_in() {
    let mut model = fixture_model("98101", 2);
    if let Some(summary) = model.stats_output.inner.summary.as_mut() {
        summary.gpu_energy_wh = Some(180.0);
    }
    model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;

    let text_no_co2 = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(text_no_co2.contains("HPC-COMPOSE · RUN RECEIPT"));
    assert!(text_no_co2.contains("≥ 180.0 Wh"), "{text_no_co2}");
    assert!(
        !text_no_co2.contains("EST. CO2"),
        "CO2 must be omitted unless explicitly opted in"
    );

    let with_co2 = ReceiptOptions {
        co2_g_per_kwh: Some(400.0),
        ..ReceiptOptions::default()
    };
    let text_co2 = render_receipt_text(&model, &with_co2);
    assert!(text_co2.contains("EST. CO2 (GPU only)"), "{text_co2}");
    assert!(text_co2.contains("≥ 72 g @ 400 g/kWh"), "{text_co2}");
    assert!(text_co2.contains("GPU TIME"), "{text_co2}");
    assert!(text_co2.contains("2 GPUs × 1m = 0.03 GPU-h"), "{text_co2}");

    let svg = render_receipt_svg(&model, &with_co2);
    assert!(svg.starts_with("<svg "));
    assert!(svg.contains("role=\"img\""));
    assert!(svg.contains("SHA256 "));
    assert!(svg.contains("EST. CO2 (GPU only)"));
    assert!(svg.contains("≥ 72 g @ 400 g/kWh"));
    let stripped = svg.replace("http://www.w3.org/2000/svg", "");
    assert!(!stripped.contains("http://") && !stripped.contains("https://"));
}

#[test]
fn receipt_names_a_telemetry_gap_in_words_and_marks_totals_as_lower_bounds() {
    let mut model = fixture_model("98103", 1);
    {
        let summary = model
            .stats_output
            .inner
            .summary
            .as_mut()
            .expect("fixture summary");
        summary.gpu_energy_wh = Some(2.97);
        summary.idle_gpu_seconds = Some(46.0);
        summary.uncovered_seconds = 29.0;
    }
    model.sampling.telemetry_uptime_pct = Some(71.25);
    model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;
    model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text(&model, &options);
        assert!(text.contains("71.2%"), "{text}");
        assert!(
            text.contains("29s not measured · totals are lower bounds"),
            "{text}"
        );
        assert!(text.contains("≥ 2.97 Wh"), "{text}");
        assert!(text.contains("≥ 46s"), "{text}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &options);
        assert!(
            svg.contains("29s not measured · totals are lower bounds"),
            "{svg}"
        );
        assert!(svg.contains("≥ 2.97 Wh"), "{svg}");
        assert!(svg.contains("≥ 46s"), "{svg}");
    }
}

#[test]
fn receipt_states_no_totals_when_the_allocation_was_only_partly_observed() {
    let mut model = fixture_model("98104", 1);
    model.totals_evidence.gpu_energy = AllocationEvidence::PartialNodeScope;
    model.totals_evidence.idle_gpu = AllocationEvidence::PartialNodeScope;

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text(&model, &options);
        assert!(
            text.contains("partial node coverage · totals not stated"),
            "{text}"
        );
        assert!(text.contains("— (partial scope)"), "{text}");
        assert!(!text.contains("lower bounds"), "{text}");
        assert!(!text.contains('≥'), "{text}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &options);
        assert!(
            svg.contains("partial node coverage · totals not stated"),
            "{svg}"
        );
    }
}

#[test]
fn receipt_splits_gpu_idle_into_total_and_declared_expected_part() {
    let mut model = fixture_model("98105", 1);
    model
        .stats_output
        .inner
        .summary
        .as_mut()
        .expect("fixture summary")
        .idle_gpu_seconds = Some(45.0);
    let undeclared = render_receipt_text(&model, &SUMMARY);
    {
        let phases = model
            .stats_output
            .inner
            .phases
            .as_mut()
            .expect("fixture phases");
        phases.source = PhaseSourceKind::Declared;
        phases.conservation.declared_idle_gpu_seconds_total = Some(37.0);
    }

    let text = render_receipt_text(&model, &SUMMARY);
    assert!(text.contains("45s (37s planned · 8s unplanned)"), "{text}");
    let svg = render_receipt_svg(&model, &SUMMARY);
    assert!(svg.contains(">45s (37s planned · 8s unplanned)<"), "{svg}");

    model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
    let lower_bound = render_receipt_text(&model, &SUMMARY);
    assert!(
        lower_bound.contains("≥ 45s (37s planned · 8s unplanned)"),
        "{lower_bound}"
    );

    // The planned part never exceeds the total it is a part of.
    if let Some(phases) = model.stats_output.inner.phases.as_mut() {
        phases.conservation.declared_idle_gpu_seconds_total = Some(90.0);
    }
    let capped = render_receipt_text(&model, &SUMMARY);
    assert!(
        capped.contains("≥ 45s (45s planned · 0s unplanned)"),
        "{capped}"
    );

    assert!(
        !undeclared.contains("planned"),
        "a run without declared idle keeps the plain total:\n{undeclared}"
    );
}

#[test]
fn summary_receipt_omits_details_and_shows_findings_only_when_they_warn() {
    let mut model = fixture_model("98106", 1);
    model.diagnostics.clear();

    let text = render_receipt_text(&model, &SUMMARY);
    let offsets = heading_offsets(
        &text,
        &["WHAT RAN", "WHAT IT COST", "HOW MUCH WAS MEASURED"],
    );
    assert!(offsets.is_sorted(), "{text}");
    for absent in [
        "REQUESTED vs USED",
        "DETAILS",
        "GPU UTIL",
        "PEAK VRAM",
        "PEAK POWER",
        "APP METRICS",
        "No telemetry anomalies",
    ] {
        assert!(
            !text.contains(absent),
            "summary must omit {absent}:\n{text}"
        );
    }
    assert!(text.contains("EVIDENCE HASH"), "{text}");
    assert!(
        text.contains("replay: hpc-compose stats --archive-root"),
        "{text}"
    );
    assert_box_lines_keep_width(&text);

    // CPU-only runs display booked CPU core-hours (never whole-node cores).
    let mut cpu_model = fixture_model("98109", 0);
    cpu_model.cpu_only_job = true;
    cpu_model.requested_cpus = Some(4);
    cpu_model.wall_seconds = Some(3600.0);
    if let Some(sampler) = cpu_model.stats_output.inner.sampler.as_mut()
        && let Some(cpu) = sampler.cpu.as_mut()
    {
        cpu.summary.total_core_count = Some(32);
    }
    let cpu_text = render_receipt_text(&cpu_model, &SUMMARY);
    assert!(cpu_text.contains("CPU TIME"), "{cpu_text}");
    assert!(cpu_text.contains("4 CPUs"), "{cpu_text}");
    assert!(!cpu_text.contains("32 CPUs"), "{cpu_text}");
    assert!(cpu_text.contains("core-h"), "{cpu_text}");
    assert_box_lines_keep_width(&cpu_text);

    let svg = render_receipt_svg(&model, &SUMMARY);
    for absent in [
        ">REQUESTED vs USED<",
        ">DETAILS<",
        "GPU utilization gauge",
        "No telemetry anomalies",
    ] {
        assert!(!svg.contains(absent), "summary must omit {absent}:\n{svg}");
    }
    assert!(svg.contains("SHA256 "), "{svg}");
    assert!(
        svg.contains("font-size=\"19\" font-weight=\"700\""),
        "summary values are set in large bold type:\n{svg}"
    );
    assert!(
        svg.contains("stroke-dasharray=\"0.1 6\" stroke-linecap=\"round\""),
        "summary rows keep their dotted leaders:\n{svg}"
    );

    let full = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(full.contains("✓ No telemetry anomalies detected"), "{full}");

    model.diagnostics.push(warn_finding("Slow GPU start"));
    let text = render_receipt_text(&model, &SUMMARY);
    assert!(text.contains("▲ Slow GPU start"), "{text}");
    let svg = render_receipt_svg(&model, &SUMMARY);
    assert!(svg.contains("▲ Slow GPU start"), "{svg}");
}

#[test]
fn receipt_of_a_run_without_telemetry_says_nothing_was_measured() {
    let mut model = fixture_model("98109", 1);
    model.stats_output.inner.sampler = None;
    model.metrics_enabled = true;
    model.sampling.sample_count = 0;
    model.sampling.telemetry_uptime_pct = Some(0.0);
    model.supports_allocation_conclusions = false;
    model.diagnostics.clear();
    {
        let summary = model
            .stats_output
            .inner
            .summary
            .as_mut()
            .expect("fixture summary");
        summary.gpu_energy_wh = None;
        summary.idle_gpu_seconds = None;
        summary.uncovered_seconds = 60.0;
    }

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text(&model, &options);
        // Unified RunHealth: 0% telemetry NEVER gets green ✓ on receipt.
        assert!(
            text.contains("▲ COMPLETED"),
            "an unmeasured run must warn rather than show green ✓:\n{text}"
        );
        assert!(text.contains("▲ COMPLETED · not measured"), "{text}");
        assert!(!text.contains("✓ COMPLETED"), "{text}");
        assert!(
            text.contains("no telemetry recorded for this run"),
            "{text}"
        );
        assert!(
            !text.contains("0.0%") && !text.contains("not observed"),
            "a sampler that never ran has no uptime to state:\n{text}"
        );
        assert!(text.contains("WALL TIME"), "{text}");
        assert!(!text.contains("SAMPLING"), "{text}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &options);
        assert!(svg.contains("▲ COMPLETED · not measured"), "{svg}");
        assert!(
            svg.contains(">no telemetry recorded for this run<"),
            "{svg}"
        );
    }

    // When metrics were off (`metrics_enabled: false`), say so plainly.
    model.metrics_enabled = false;
    let off_text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(
        off_text.contains("metrics were off for this run"),
        "{off_text}"
    );
}

#[test]
fn service_stopped_on_purpose_is_shown_as_stopped_not_failed_or_succeeded() {
    let mut model = fixture_model("98110", 1);
    {
        // A `complete_on` companion killed with SIGTERM, and a service
        // that never started.
        let lanes = &mut model.service_lanes;
        lanes[0].service = "vllm".to_string();
        lanes[0].status = ServiceLaneStatus::Stopped;
        lanes[0].exit_code = Some(143);
        lanes[1].service = "idle-sidecar".to_string();
        lanes[1].status = ServiceLaneStatus::NotStarted;
        lanes[1].exit_code = None;
    }

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text(&model, &options);
        let line = |name: &str| {
            text.lines()
                .find(|line| line.contains(name))
                .unwrap_or_else(|| panic!("no line for {name}:\n{text}"))
        };
        let stopped = line("vllm");
        assert!(stopped.contains("■ vllm"), "{stopped}");
        assert!(stopped.contains("stopped · "), "{stopped}");
        assert!(
            !stopped.contains('✗') && !stopped.contains('✓') && !stopped.contains("exit 143"),
            "an intentional stop is neither a failure nor a success: {stopped}"
        );
        let never = line("idle-sidecar");
        assert!(never.contains("○ idle-sidecar"), "{never}");
        assert!(never.contains("not started"), "{never}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &options);
        let palette = &design_tokens().palettes.light;
        for glyph in ["■", "○"] {
            let drawn = svg
                .lines()
                .find(|line| line.contains(&format!(">{glyph}</text>")))
                .unwrap_or_else(|| panic!("no {glyph} mark:\n{svg}"));
            assert!(
                !drawn.contains(palette.attention.healthy.label.as_str())
                    && !drawn.contains(palette.attention.action_required.label.as_str()),
                "a neutral mark is neither green nor red: {drawn}"
            );
        }
    }
}

#[test]
fn receipt_lists_failed_services_first_and_counts_those_it_leaves_out() {
    let mut model = fixture_model("98111", 1);
    let template = model.service_lanes[0].clone();
    model.service_lanes = (1..=10)
        .map(|index| ReportServiceLane {
            service: format!("svc-{index:02}"),
            status: if index >= 9 {
                ServiceLaneStatus::Failed
            } else {
                ServiceLaneStatus::Exited
            },
            exit_code: Some(if index >= 9 { 137 } else { 0 }),
            ..template.clone()
        })
        .collect();

    let text = render_receipt_text(&model, &SUMMARY);
    assert!(
        text.contains("✗ svc-09") && text.contains("✗ svc-10"),
        "{text}"
    );
    assert!(
        text.find("✗ svc-10") < text.find("✓ svc-01"),
        "failed services lead the list:\n{text}"
    );
    assert!(text.contains("+2 more"), "{text}");
    assert!(
        !text.contains("failed)"),
        "no hidden service failed:\n{text}"
    );
    assert_box_lines_keep_width(&text);
    let svg = render_receipt_svg(&model, &SUMMARY);
    assert!(svg.contains(">+2 more<"), "{svg}");

    for lane in &mut model.service_lanes {
        lane.status = ServiceLaneStatus::Failed;
        lane.exit_code = Some(1);
    }
    let text = render_receipt_text(&model, &SUMMARY);
    assert!(text.contains("+2 more (2 failed)"), "{text}");
    let svg = render_receipt_svg(&model, &SUMMARY);
    assert!(svg.contains(">+2 more (2 failed)<"), "{svg}");

    model.service_lanes.truncate(MAX_SERVICE_LINES);
    let text = render_receipt_text(&model, &SUMMARY);
    assert!(!text.contains(" more"), "{text}");
}

#[test]
fn gpu_idle_is_stated_in_gpu_time_when_the_run_had_several_gpus() {
    let idle_row = |gpus: usize| {
        let mut model = fixture_model("98112", gpus);
        model
            .stats_output
            .inner
            .summary
            .as_mut()
            .expect("fixture summary")
            .idle_gpu_seconds = Some(180.0);
        model.totals_evidence.idle_gpu = AllocationEvidence::Complete;
        let phases = model
            .stats_output
            .inner
            .phases
            .as_mut()
            .expect("fixture phases");
        phases.source = PhaseSourceKind::Declared;
        phases.conservation.declared_idle_gpu_seconds_total = Some(148.0);
        render_receipt_text(&model, &SUMMARY)
    };
    let one_gpu = idle_row(1);
    let one_gpu_line = one_gpu
        .lines()
        .find(|line| line.contains("GPU IDLE"))
        .expect("GPU IDLE row");
    assert!(
        one_gpu_line.contains("3m (2m 28s planned · 32s unplanned)"),
        "{one_gpu_line}"
    );
    let four_gpus = idle_row(4);
    let four_gpus_line = four_gpus
        .lines()
        .find(|line| line.contains("GPU IDLE"))
        .expect("GPU IDLE row");
    assert!(
        four_gpus_line.contains("3 GPU-min")
            && four_gpus.contains("2 GPU-min planned · 32 GPU-s unplanned"),
        "GPU-seconds of several GPUs are not wall time and must not truncate:\n{four_gpus}"
    );
}

#[test]
fn windowed_receipt_states_the_window_on_a_line_of_its_own() {
    let mut model = fixture_model("98113", 1);
    let run_time = model.run_time_label.clone();
    let window = "+01:00:50–+02:02:40 (1h 01m)";
    model.analysis_window_unix = Some((model.t0_unix + 50, model.t0_unix + 160));
    model.run_time_label = format!("{run_time}{WINDOW_LABEL_SEPARATOR}{window}");

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text(&model, &options);
        let lines: Vec<&str> = text.lines().collect();
        let at = lines
            .iter()
            .position(|line| line.contains(&format!("window {window}")))
            .unwrap_or_else(|| panic!("no window line:\n{text}"));
        assert!(lines[at - 1].contains(run_time.as_str()), "{text}");
        assert!(!text.contains("win…"), "{text}");
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &options);
        assert!(svg.contains(&format!(">window {window}</text>")), "{svg}");
        assert!(svg.contains(&format!(">{run_time}</text>")), "{svg}");
    }
}

#[test]
fn receipt_without_samples_does_not_claim_that_no_anomalies_were_found() {
    let mut model = fixture_model("98114", 1);
    model.diagnostics.clear();
    let checked = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(
        checked.contains("✓ No telemetry anomalies detected"),
        "{checked}"
    );

    // The sampler started but left no samples to check.
    model.sampling.sample_count = 0;
    let text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(!text.contains("No telemetry anomalies"), "{text}");
    assert!(
        text.contains("· Not enough telemetry to check for anomalies"),
        "{text}"
    );
    let svg = render_receipt_svg(&model, &ReceiptOptions::default());
    let line = svg
        .lines()
        .find(|line| line.contains("Not enough telemetry to check"))
        .unwrap_or_else(|| panic!("no findings line:\n{svg}"));
    assert!(
        !line.contains(
            design_tokens()
                .palettes
                .light
                .attention
                .healthy
                .label
                .as_str()
        ),
        "an unchecked run is not drawn in the all-clear colour: {line}"
    );
}

#[test]
fn caution_verdict_always_comes_with_the_sentence_that_explains_it() {
    let mut model = fixture_model("98115", 1);
    model.diagnostics.clear();
    model.totals_evidence.gpu_energy = AllocationEvidence::Complete;
    model.totals_evidence.idle_gpu = AllocationEvidence::Complete;
    model.sampling.telemetry_uptime_pct = Some(100.0);
    // Coverage was degraded somewhere in the run, but the totals shown are
    // complete: nothing on the receipt would explain a caution.
    model.supports_allocation_conclusions = false;
    let text = render_receipt_text(&model, &SUMMARY);
    assert!(text.contains("✓ COMPLETED"), "{text}");
    assert!(!text.contains('▲'), "{text}");

    // Low uptime with complete evidence is a caution, and is explained.
    model.sampling.telemetry_uptime_pct = Some(90.0);
    model
        .stats_output
        .inner
        .summary
        .as_mut()
        .expect("fixture summary")
        .uncovered_seconds = 12.0;
    let text = render_receipt_text(&model, &SUMMARY);
    assert!(text.contains("▲ COMPLETED"), "{text}");
    assert!(text.contains("12s not measured"), "{text}");
    assert!(!text.contains("lower bounds"), "{text}");
    let svg = render_receipt_svg(&model, &SUMMARY);
    assert!(svg.contains(">12s not measured<"), "{svg}");
}

#[test]
fn ascii_receipt_draws_no_box_characters_and_keeps_every_line_the_same_width() {
    let mut model = fixture_model("98116", 1);
    model.sampling.telemetry_uptime_pct = Some(80.0);
    model.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;
    model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
    model.display_name = format!("a-title-{}", "longer-".repeat(10));

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text_in(&model, &options, ReceiptCharset::Ascii);
        assert!(text.is_ascii(), "{text}");
        assert!(text.contains("| HPC-COMPOSE, RUN RECEIPT"), "{text}");
        assert!(text.contains("! COMPLETED |"), "{text}");
        assert!(text.contains(">= "), "{text}");
        assert!(
            text.contains("~  "),
            "a cut title ends in an ASCII mark:\n{text}"
        );
        let widths: std::collections::BTreeSet<usize> = text.lines().map(str::len).collect();
        assert_eq!(
            widths.into_iter().collect::<Vec<_>>(),
            [TEXT_INNER_WIDTH + 4],
            "{text}"
        );
    }
}

#[test]
fn receipt_enforces_waste_verdict_two_findings_single_round_vram_power_cap_and_zero_idle_unknown() {
    let mut model = fixture_model("98118", 1);
    // Two findings: show both titles instead of `(+1 more)`.
    model.diagnostics = vec![
        PatternFinding {
            id: "gpu_never_used".to_string(),
            severity: PatternSeverity::Warn,
            title: "GPU never used".to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: Vec::new(),
        },
        warn_finding("Telemetry gaps"),
    ];
    // Time-weighted p95 from summary beats unweighted percentiles.
    if let Some(summary) = model.stats_output.inner.summary.as_mut() {
        if let Some(util) = summary.gpu_util_pct.as_mut() {
            util.p95 = Some(99.0);
        }
        summary.idle_gpu_seconds = Some(0.0);
        summary.uncovered_seconds = 36.0;
    }
    model.percentiles.gpu_p95 = Some(98.2);
    // Single-step MiB -> GiB: 21042 MiB = 20.5488 GiB -> 20.5 GiB (not 20.6).
    model.percentiles.vram_used_peak_mib = Some(21_042.0);
    model.percentiles.vram_used_peak_gib = Some(20.55);
    model.percentiles.vram_total_mib = Some(24_564.0);
    // Transient power overshoot at cap.
    model.percentiles.power_peak = Some(451.0);
    model.percentiles.power_limit_w = Some(450.0);
    // Partial coverage + 0s idle -> "unknown (only 40% measured)".
    model.sampling.telemetry_uptime_pct = Some(40.0);
    model.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;

    let text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(text.contains("▲ COMPLETED"), "{text}");
    assert!(text.contains("▲ COMPLETED · GPU never used"), "{text}");
    assert!(!text.contains("✓ COMPLETED"), "{text}");
    assert!(text.contains("▲ GPU never used"), "{text}");
    assert!(text.contains("▲ Telemetry gaps"), "{text}");
    assert!(!text.contains("(+1 more)"), "{text}");
    assert!(text.contains("99.0% p95"), "{text}");
    assert!(text.contains("20.5 / 24.0 GiB"), "{text}");
    assert!(text.contains("450 W (at the 450 W cap)"), "{text}");
    assert!(text.contains("unknown (only 40% measured)"), "{text}");
    assert_box_lines_keep_width(&text);

    let svg = render_receipt_svg(&model, &ReceiptOptions::default());
    assert!(svg.contains("▲ GPU never used"), "{svg}");
    assert!(svg.contains("▲ Telemetry gaps"), "{svg}");
    assert!(!svg.contains("(+1 more)"), "{svg}");
    assert!(svg.contains("20.5 / 24.0 GiB"), "{svg}");
    assert!(svg.contains("450 W (at the 450 W cap)"), "{svg}");
    assert!(svg.contains("unknown (only 40% measured)"), "{svg}");
}

#[test]
fn receipt_strips_bidirectional_controls_from_recorded_names() {
    let mut model = fixture_model("98117", 1);
    model.display_name = "run-\u{202E}live\u{202C}-\u{2066}x\u{2069}\u{200F}".to_string();
    model.service_lanes[0].service = "svc\u{202E}cvs".to_string();
    let is_bidi = |c: char| matches!(c, '\u{061C}' | '\u{200E}' | '\u{200F}' | '\u{202A}'..='\u{202E}' | '\u{2066}'..='\u{2069}');

    let text = render_receipt_text(&model, &SUMMARY);
    assert!(!text.chars().any(is_bidi), "{text:?}");
    assert!(text.contains("run-live-x"), "{text}");
    assert!(text.contains("svccvs"), "{text}");
    let svg = render_receipt_svg(&model, &SUMMARY);
    assert!(!svg.chars().any(is_bidi), "{svg:?}");
}

#[test]
fn transparent_backdrop_drops_only_the_canvas_panel() {
    let model = fixture_model("98107", 1);
    let is_backdrop = |line: &&str| line.starts_with("  <rect width=\"460\"");
    for layout in [ReceiptLayout::Full, ReceiptLayout::Summary] {
        let tinted = render_receipt_svg(
            &model,
            &ReceiptOptions {
                layout,
                ..ReceiptOptions::default()
            },
        );
        let transparent = render_receipt_svg(
            &model,
            &ReceiptOptions {
                layout,
                backdrop: ReceiptBackdrop::Transparent,
                ..ReceiptOptions::default()
            },
        );
        assert_eq!(tinted.lines().filter(is_backdrop).count(), 1, "{tinted}");
        let without_backdrop: String = tinted
            .lines()
            .filter(|line| !is_backdrop(line))
            .flat_map(|line| [line, "\n"])
            .collect();
        assert_eq!(without_backdrop, transparent);
        assert!(transparent.contains("fill=\"#FCFBF8\""), "{transparent}");
    }
}

#[test]
fn receipt_preserves_job_id_on_long_titles_unicode_and_strips_xml_controls() {
    let mut model = fixture_model("98102", 1);
    model.display_name =
        "very-long-experiment-title-exceeding-fifty-display-columns-\u{0000}\u{001b}[31m日本語"
            .to_string();
    model.stats_output.inner.scheduler.state =
        "SUPER_LONG_CUSTOM_SCHEDULER_STATE_NAME_OVERFLOW".to_string();
    if let Some(hf) = model.stats_output.inner.host_facts.as_mut() {
        hf.node_count = Some(0);
    }
    if let Some(summary) = model.stats_output.inner.summary.as_mut()
        && let Some(gpu) = summary.gpu_util_pct.as_mut()
    {
        gpu.mean = Some(f64::NAN);
    }
    if let Some(lane) = model.service_lanes.first_mut() {
        lane.service = format!("a-service-name-{}", "far-longer-".repeat(12));
    }

    for options in [ReceiptOptions::default(), SUMMARY] {
        let text = render_receipt_text(&model, &options);
        assert!(
            text.contains("job #98102"),
            "long display_name must never truncate job id:\n{text}"
        );
        assert!(
            text.contains("1 node"),
            "node_count=0 must fall back to expected_nodes.max(1):\n{text}"
        );
        assert!(
            !text.chars().any(|c| c != '\n' && c.is_control()),
            "text receipt must strip control chars:\n{text:?}"
        );
        assert_box_lines_keep_width(&text);

        let svg = render_receipt_svg(&model, &options);
        assert!(
            !svg.chars().any(|c| c != '\n' && c.is_control()),
            "SVG receipt must strip XML-illegal control characters"
        );
        assert!(
            !svg.contains("NaN"),
            "non-finite GPU util must not emit NaN geometry:\n{svg}"
        );
        assert!(svg.contains(">job #98102<"), "{svg}");
        let drawn_line = |prefix: &str| {
            svg.lines()
                .find(|line| line.starts_with("  <text") && line.contains(prefix))
                .unwrap_or_else(|| panic!("no text line with {prefix:?}:\n{svg}"))
        };
        let title = drawn_line(">very-long-experiment-");
        assert!(
            title.contains("…</text>") && !title.contains("columns-"),
            "a long title is cut to leave room for the job id: {title}"
        );
        let service = drawn_line(">a-service-name-");
        assert!(
            service.contains("…</text>"),
            "a long service name is cut before it reaches its value: {service}"
        );
    }
}

#[test]
fn svg_rows_shrink_their_type_to_keep_label_and_value_on_one_line() {
    let model = fixture_model("98108", 1);
    let options = ReceiptOptions {
        co2_g_per_kwh: Some(400.0),
        ..SUMMARY
    };
    let svg = render_receipt_svg(&model, &options);
    let co2_label = svg
        .lines()
        .find(|line| line.contains(">EST. CO2 (GPU only)<"))
        .expect("CO2 row");
    let size: f64 = co2_label
        .split("font-size=\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .and_then(|raw| raw.parse().ok())
        .expect("font size");
    let value_columns = svg
        .lines()
        .find(|line| line.contains("g/kWh<"))
        .and_then(|line| line.split('>').nth(1))
        .and_then(|rest| rest.split('<').next())
        .map(UnicodeWidthStr::width)
        .expect("CO2 value");
    let row_width = ("EST. CO2 (GPU only)".len() + value_columns) as f64 * size * MONO_ADVANCE_EM;
    assert!(
        row_width < SVG_INNER_W,
        "label and value must fit the {SVG_INNER_W}-unit column at {size}px: {row_width}"
    );
    assert!(
        size >= SVG_SCALE_SUMMARY.row_label * MIN_ROW_SHRINK,
        "{size}"
    );
}

#[test]
fn full_receipt_renders_requested_vs_used_and_early_finish_note_for_job_205_while_summary_stays_compact()
 {
    let fixture_root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let model = load_single_run_model_from_archive_with_options(
        &fixture_root,
        Some("205"),
        "tests/fixtures/run-receipts",
        false,
    )
    .expect("load job 205");

    let full_text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(full_text.contains("REQUESTED vs USED"), "{full_text}");
    assert!(full_text.contains("TIME"), "{full_text}");
    assert!(full_text.contains("2m 07s of 30m (7%)"), "{full_text}");
    assert!(
        full_text.contains("Ended 27m 53s before the 30m limit"),
        "{full_text}"
    );
    assert!(
        full_text.contains("21.5 of 48.0 GiB peak (45%)"),
        "{full_text}"
    );
    assert!(full_text.contains("20.5 of 24.0 GiB (86%)"), "{full_text}");
    let offsets = heading_offsets(
        &full_text,
        &[
            "WHAT RAN",
            "WHAT IT COST",
            "HOW MUCH WAS MEASURED",
            "REQUESTED vs USED",
            "DETAILS",
        ],
    );
    assert!(offsets.is_sorted(), "{full_text}");
    assert_box_lines_keep_width(&full_text);

    let full_ascii =
        render_receipt_text_in(&model, &ReceiptOptions::default(), ReceiptCharset::Ascii);
    assert!(full_ascii.is_ascii(), "{full_ascii}");
    assert!(full_ascii.contains("REQUESTED vs USED"), "{full_ascii}");
    assert!(full_ascii.contains("2m 07s of 30m (7%)"), "{full_ascii}");
    assert!(
        full_ascii.contains("Ended 27m 53s before the 30m limit"),
        "{full_ascii}"
    );
    assert_box_lines_keep_width(&full_ascii);

    let full_svg = render_receipt_svg(&model, &ReceiptOptions::default());
    assert!(full_svg.contains(">REQUESTED vs USED<"), "{full_svg}");
    assert!(full_svg.contains(">2m 07s of 30m (7%)<"), "{full_svg}");
    assert!(
        full_svg.contains(">Ended 27m 53s before the 30m limit<"),
        "{full_svg}"
    );
    assert!(
        full_svg.contains(">21.5 of 48.0 GiB peak (45%)<"),
        "{full_svg}"
    );
    assert!(full_svg.contains(">20.5 of 24.0 GiB (86%)<"), "{full_svg}");

    // Summary layout stays crisp and omits REQUESTED vs USED.
    let summary_text = render_receipt_text(&model, &SUMMARY);
    assert!(
        !summary_text.contains("REQUESTED vs USED"),
        "{summary_text}"
    );
    assert!(
        !summary_text.contains("Ended 27m 53s before the 30m limit"),
        "{summary_text}"
    );
    let summary_svg = render_receipt_svg(&model, &SUMMARY);
    assert!(
        !summary_svg.contains(">REQUESTED vs USED<"),
        "{summary_svg}"
    );
}

#[test]
fn requested_vs_used_time_note_handles_timeout_running_and_near_limit_runs() {
    let mut model = fixture_model("98120", 1);
    model.requested_walltime_s = Some(1_800);
    model.wall_seconds = Some(1_800.0);
    model.stats_output.inner.scheduler.state = "TIMEOUT".to_string();
    model.stats_output.inner.scheduler.terminal = true;
    model.stats_output.inner.scheduler.failed = true;

    let timeout_text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(timeout_text.contains("30m of 30m (100%)"), "{timeout_text}");
    assert!(
        timeout_text.contains("Hit the time limit"),
        "{timeout_text}"
    );
    assert_box_lines_keep_width(&timeout_text);
    let timeout_svg = render_receipt_svg(&model, &ReceiptOptions::default());
    assert!(
        timeout_svg.contains(">Hit the time limit<"),
        "{timeout_svg}"
    );
    let caution_fill = design_tokens()
        .palettes
        .light
        .attention
        .degraded
        .label
        .as_str();
    let hit_line = timeout_svg
        .lines()
        .find(|line| line.contains(">Hit the time limit<"))
        .expect("timeout note line");
    assert!(hit_line.contains(caution_fill), "{hit_line}");

    // Close to limit (85% used -> > 80%): no early-finish note.
    model.stats_output.inner.scheduler.state = "COMPLETED".to_string();
    model.stats_output.inner.scheduler.failed = false;
    model.wall_seconds = Some(1_530.0);
    let near_text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(near_text.contains("25m 30s of 30m (85%)"), "{near_text}");
    assert!(!near_text.contains("before the"), "{near_text}");
    assert!(!near_text.contains("Hit the time limit"), "{near_text}");

    // Running job: never claims "Ended ... before the ... limit".
    model.stats_output.inner.scheduler.state = "RUNNING".to_string();
    model.stats_output.inner.scheduler.terminal = false;
    model.wall_seconds = Some(120.0);
    let running_text = render_receipt_text(&model, &ReceiptOptions::default());
    assert!(running_text.contains("2m of 30m (7%)"), "{running_text}");
    assert!(!running_text.contains("Ended "), "{running_text}");
}

#[test]
fn render_receipt_markdown_produces_valid_gfm_preserves_lower_bounds_escapes_pipes_and_handles_minimal_runs()
 {
    let fixture_root =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run-receipts");
    let job205 = load_single_run_model_from_archive_with_options(
        &fixture_root,
        Some("205"),
        "tests/fixtures/run-receipts",
        false,
    )
    .expect("load job 205");

    let md = render_receipt_markdown(&job205, ReceiptOptions::default());
    assert!(
        md.starts_with("### Run receipt — bench-phase-eval (Job 205, COMPLETED)\n"),
        "{md}"
    );
    assert!(md.contains("1 node · 1x NVIDIA GeForce RTX 4090"), "{md}");
    assert!(md.contains("bundle `6e9b3824dc570cf2`"), "{md}");
    assert!(md.contains("script `7cbf9118270e114a`"), "{md}");
    for section in [
        "#### What ran",
        "#### What it cost",
        "#### How much was measured",
        "#### Requested vs used",
        "#### Details",
        "#### Application metrics (app-reported)",
    ] {
        assert!(md.contains(section), "missing {section} in:\n{md}");
    }
    assert!(
        md.contains("| Time | 2m 07s of 30m (7%) — Ended 27m 53s before the 30m limit |"),
        "{md}"
    );
    assert!(
        md.contains("| Memory | 21.5 of 48.0 GiB peak (45%) |"),
        "{md}"
    );
    assert!(
        md.contains("| GPU memory | 20.5 of 24.0 GiB (86%) |"),
        "{md}"
    );
    assert!(!md.contains('\u{001b}'), "no raw ANSI escapes:\n{md}");

    // Every GFM table row must start & end with `|` and contain exactly 3 unescaped pipes.
    let count_unescaped_pipes = |line: &str| {
        let mut count = 0usize;
        let mut escaped = false;
        for ch in line.chars() {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '|' {
                count += 1;
            }
        }
        count
    };
    for line in md.lines().filter(|l| l.starts_with('|')) {
        assert!(line.ends_with('|'), "malformed GFM row: {line}");
        assert_eq!(count_unescaped_pipes(line), 3, "malformed GFM row: {line}");
    }

    // Degraded run preserves ≥ lower bounds and escapes `|` + strips ANSI in names.
    let mut gapped = fixture_model("98121", 1);
    gapped.display_name = "exp-\u{001b}[31mred\u{001b}[0m".to_string();
    gapped.service_lanes[0].service = "svc|pipe".to_string();
    if let Some(summary) = gapped.stats_output.inner.summary.as_mut() {
        summary.gpu_energy_wh = Some(12.3);
        summary.idle_gpu_seconds = Some(20.0);
        summary.uncovered_seconds = 15.0;
    }
    gapped.sampling.telemetry_uptime_pct = Some(75.0);
    gapped.totals_evidence.gpu_energy = AllocationEvidence::LowerBound;
    gapped.totals_evidence.idle_gpu = AllocationEvidence::LowerBound;
    let mut custom_metric = job205.app_metrics[0].clone();
    custom_metric.name = "metric|a\u{001b}[32m".to_string();
    custom_metric.unit = Some("tok/s".to_string());
    custom_metric.count = 1;
    custom_metric.last = 42.0;
    gapped.app_metrics.push(custom_metric);
    let gapped_md = render_receipt_markdown(&gapped, ReceiptOptions::default());
    assert!(gapped_md.contains("exp-red (Job 98121"), "{gapped_md}");
    assert!(!gapped_md.contains("\u{001b}"), "{gapped_md}");
    assert!(!gapped_md.contains("[31m"), "{gapped_md}");
    assert!(gapped_md.contains("svc\\|pipe"), "{gapped_md}");
    assert!(gapped_md.contains("metric\\|a"), "{gapped_md}");
    assert!(
        gapped_md.contains("| GPU energy | ≥ 12.3 Wh |"),
        "{gapped_md}"
    );
    assert!(gapped_md.contains("| GPU idle | ≥ 20s |"), "{gapped_md}");
    assert!(
        gapped_md.contains("15s not measured · totals are lower bounds"),
        "{gapped_md}"
    );
    for line in gapped_md.lines().filter(|l| l.starts_with('|')) {
        assert_eq!(count_unescaped_pipes(line), 3, "pipe broke GFM row: {line}");
    }

    // Minimal / empty run (no services, no telemetry, no requested limits, no app metrics).
    let mut minimal = fixture_model("98122", 0);
    minimal.service_lanes.clear();
    minimal.app_metrics.clear();
    minimal.diagnostics.clear();
    minimal.requested_walltime_s = None;
    minimal.requested_memory_mib = None;
    minimal.peak_rss_mib = None;
    minimal.percentiles.vram_used_peak_mib = None;
    minimal.percentiles.vram_used_peak_gib = None;
    minimal.percentiles.vram_total_mib = None;
    minimal.percentiles.vram_total_gib = None;
    minimal.percentiles.power_peak = None;
    minimal.cpu_only_job = true;
    minimal.metrics_enabled = false;
    minimal.sampling.sample_count = 0;
    minimal.sampling.telemetry_uptime_pct = None;
    minimal.stats_output.inner.sampler = None;
    if let Some(summary) = minimal.stats_output.inner.summary.as_mut() {
        summary.gpu_util_pct = None;
        summary.cpu_util_pct = None;
        summary.gpu_energy_wh = None;
        summary.idle_gpu_seconds = None;
        summary.peak_gpu_memory_mib = None;
    }
    let min_md = render_receipt_markdown(&minimal, ReceiptOptions::default());
    assert!(min_md.contains("### Run receipt — "), "{min_md}");
    assert!(!min_md.contains("#### What ran"), "{min_md}");
    assert!(!min_md.contains("#### Requested vs used"), "{min_md}");
    assert!(!min_md.contains("#### Application metrics"), "{min_md}");
    assert!(min_md.contains("#### What it cost"), "{min_md}");
    assert!(min_md.contains("#### How much was measured"), "{min_md}");
    assert!(min_md.contains("metrics were off for this run"), "{min_md}");
}

#[test]
fn receipt_replay_target_handles_placeholder_and_quotes_paths_and_truncates_svg_health_detail() {
    // 1. Placeholder archive label maps cleanly to `<dir>` in text and Markdown receipts.
    let mut placeholder = fixture_model("98130", 1);
    placeholder.live = false;
    placeholder.archive_label = super::super::series::ARCHIVE_ROOT_PLACEHOLDER.to_string();
    let placeholder_text = render_receipt_text_in(&placeholder, &SUMMARY, ReceiptCharset::Unicode);
    assert!(
        placeholder_text.contains("replay: hpc-compose stats --archive-root <dir>"),
        "{placeholder_text}"
    );
    assert!(
        !placeholder_text.contains(super::super::series::ARCHIVE_ROOT_PLACEHOLDER),
        "{placeholder_text}"
    );
    let placeholder_md = render_receipt_markdown(&placeholder, SUMMARY);
    assert!(
        placeholder_md.contains("`hpc-compose stats --archive-root <dir>`"),
        "{placeholder_md}"
    );

    // 2. Non-placeholder archive labels with whitespace are shell-quoted.
    let mut spaced = fixture_model("98131", 1);
    spaced.live = false;
    spaced.archive_label = "my run".to_string();
    let spaced_text = render_receipt_text_in(&spaced, &SUMMARY, ReceiptCharset::Unicode);
    assert!(
        spaced_text.contains("replay: hpc-compose stats --archive-root 'my run'"),
        "{spaced_text}"
    );
    spaced.archive_label = "my archive/run 1".to_string();
    let spaced_md = render_receipt_markdown(&spaced, SUMMARY);
    assert!(
        spaced_md.contains("`hpc-compose stats --archive-root 'my archive/run 1'`"),
        "{spaced_md}"
    );

    // 3. Overlong SVG health_detail is truncated to fit SVG_INNER_W.
    let mut long_health = fixture_model("98132", 1);
    let long_service = "very-long-service-name-".repeat(8);
    long_health.stats_output.inner.scheduler.state = "FAILED".to_string();
    long_health.stats_output.inner.scheduler.failed = true;
    long_health.stats_output.inner.scheduler.terminal = true;
    long_health.stats_output.inner.first_failure = Some(crate::job::FirstFailure {
        service: long_service.clone(),
        exit_code: 1,
        at_unix: None,
        node: None,
        rank: None,
    });
    let svg = render_receipt_svg(&long_health, &SUMMARY);
    assert!(
        !svg.contains(&long_service),
        "overlong health_detail must be truncated to fit receipt SVG width"
    );
    assert!(
        svg.contains('…'),
        "truncated health_detail should include ellipsis"
    );
}

#[test]
fn build_receipt_view_running_cpu_hours_memory_mib_caution_notes_and_many_diagnostics() {
    // 1. Running verdict + alloc_tres_map["cpu"] (<0.1 core-h) + MiB memory/VRAM + >=3 diagnostics + wrapped notes.
    let mut model = fixture_model("98140", 1);
    model.stats_output.inner.scheduler.state = "RUNNING".to_string();
    model.stats_output.inner.scheduler.terminal = false;
    model.stats_output.inner.scheduler.failed = false;
    model.wall_seconds = Some(60.0);
    model.requested_walltime_s = Some(60); // wall_s >= req_s -> caution note "Hit the time limit"
    model.requested_cpus = None;
    model.stats_output.inner.steps = vec![crate::job::StepStats {
        step_id: "98140.0".to_string(),
        ntasks: "1".to_string(),
        ave_cpu: String::new(),
        ave_rss: String::new(),
        max_rss: String::new(),
        alloc_tres: String::new(),
        tres_usage_in_ave: String::new(),
        alloc_tres_map: std::collections::BTreeMap::from([("cpu".to_string(), "2".to_string())]),
        usage_tres_in_ave_map: std::collections::BTreeMap::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
    }];
    model.peak_rss_mib = Some(512);
    model.requested_memory_mib = Some(1000);
    model.percentiles.vram_used_peak_mib = Some(256.0);
    model.percentiles.vram_total_mib = Some(512.0);
    model.bundle_sha256sums_digest = Some("abcdef0123456789".repeat(4));
    model.sampling.nominal_dt_s = 30;
    model.sampling.sample_count = 2;
    model.diagnostics = vec![
        PatternFinding {
            id: "crit_1".to_string(),
            severity: PatternSeverity::Critical,
            title: "GPU memory exhaustion".to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: Vec::new(),
        },
        warn_finding("Startup idle stretch"),
        PatternFinding {
            id: "info_1".to_string(),
            severity: PatternSeverity::Info,
            title: "Short checkpoint pause".to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: Vec::new(),
        },
        warn_finding("Second idle warning"),
    ];

    let view = build_receipt_view(&model, Some(300.0));
    assert_eq!(view.verdict, ReceiptVerdict::Running);
    assert!(
        view.cost_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::CpuTime
                && r.value.contains("2 CPUs")
                && r.value.contains("0.033 core-h")),
        "{:?}",
        view.cost_rows
    );
    assert!(
        view.requested_vs_used_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::Time
                && r.note_caution
                && r.note.as_deref() == Some("Hit the time limit")),
        "{:?}",
        view.requested_vs_used_rows
    );
    assert!(
        view.requested_vs_used_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::Memory
                && r.value == "512 of 1000 MiB peak (51%)"),
        "{:?}",
        view.requested_vs_used_rows
    );
    assert!(
        view.requested_vs_used_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::GpuMemory && r.value == "256 of 512 MiB (50%)"),
        "{:?}",
        view.requested_vs_used_rows
    );
    assert_eq!(
        view.findings_lines,
        vec![
            "✗ GPU memory exhaustion".to_string(),
            "▲ Startup idle stretch (+2 more)".to_string(),
        ]
    );

    // Full layout SVG and text (Unicode + ASCII) for Running verdict + wrapped sampling note.
    let full_opts = ReceiptOptions {
        co2_g_per_kwh: Some(300.0),
        layout: ReceiptLayout::Full,
        backdrop: ReceiptBackdrop::Tinted,
    };
    let svg = render_receipt_svg(&model, &full_opts);
    assert!(svg.contains("◐ RUNNING"), "{svg}");
    assert!(svg.contains("Hit the time limit"), "{svg}");
    assert!(svg.contains("every 30s"), "{svg}");

    let text_uni = render_receipt_text_in(&model, &full_opts, ReceiptCharset::Unicode);
    assert_box_lines_keep_width(&text_uni);
    assert!(text_uni.contains("◐ RUNNING"), "{text_uni}");
    assert!(text_uni.contains("BUNDLE SHA-256"), "{text_uni}");
    assert!(text_uni.contains("Hit the time limit"), "{text_uni}");

    let text_ascii = render_receipt_text_in(&model, &full_opts, ReceiptCharset::Ascii);
    assert_box_lines_keep_width(&text_ascii);
    assert!(text_ascii.contains("~ RUNNING"), "{text_ascii}");

    // 2. alloc_tres_map["cpu"] >= 0.1 core-h and accounting.summary.allocated_cpu_hours (<0.1 and >=0.1).
    model.wall_seconds = Some(1800.0); // 2 CPUs * 0.5h = 1.00 core-h
    let view_ge = build_receipt_view(&model, None);
    assert!(
        view_ge
            .cost_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::CpuTime && r.value.contains("1.00 core-h")),
        "{:?}",
        view_ge.cost_rows
    );

    model.stats_output.inner.steps.clear();
    model.stats_output.inner.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: Some(crate::job::AccountingSummary {
            allocated_cpu_hours: Some(0.045),
            total_cpu_hours: None,
            allocated_gpu_hours: None,
            allocated_memory_byte_seconds: None,
            max_rss_bytes: None,
            memory_basis: "none".to_string(),
        }),
        rows: Vec::new(),
    });
    let view_acc_small = build_receipt_view(&model, None);
    assert!(
        view_acc_small
            .cost_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::CpuTime && r.value == "0.045 core-h"),
        "{:?}",
        view_acc_small.cost_rows
    );

    model.stats_output.inner.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: Some(crate::job::AccountingSummary {
            allocated_cpu_hours: Some(4.25),
            total_cpu_hours: None,
            allocated_gpu_hours: None,
            allocated_memory_byte_seconds: None,
            max_rss_bytes: None,
            memory_basis: "none".to_string(),
        }),
        rows: Vec::new(),
    });
    let view_acc_big = build_receipt_view(&model, None);
    assert!(
        view_acc_big
            .cost_rows
            .iter()
            .any(|r| r.label == ReceiptMetricLabel::CpuTime && r.value == "4.25 core-h"),
        "{:?}",
        view_acc_big.cost_rows
    );
}

#[test]
fn receipt_helpers_wrap_note_escape_xml_ascii_clean_and_markdown_labels() {
    // 1. wrap_note_lines: empty, width 0, multi-word, single overlong word.
    assert!(wrap_note_lines("", 20).is_empty());
    assert!(wrap_note_lines("   \t\n ", 20).is_empty());
    assert!(wrap_note_lines("hello world", 0).is_empty());
    assert_eq!(
        wrap_note_lines("one two three four", 9),
        vec!["one two", "three", "four"]
    );
    assert_eq!(
        wrap_note_lines("supercalifragilistic end", 8),
        vec!["supercalifragilistic", "end"]
    );

    // 2. escape_xml_inline: XML entities, whitespace normalization, control/bidi/noncharacter stripping.
    assert_eq!(
        escape_xml_inline("a & b < c > \"d\" 'e'\t\n\r\u{202E}\u{0007}\u{FFFE}\u{FFFF}"),
        "a &amp; b &lt; c &gt; &quot;d&quot; &#39;e&#39;   "
    );

    // 3. TextBox::clean in Unicode vs ASCII (covering ◐, ●, ■, ○, ×, ≥, ·, –, —).
    let uni = TextBox {
        charset: ReceiptCharset::Unicode,
    };
    let ascii = TextBox {
        charset: ReceiptCharset::Ascii,
    };
    let glyphs = "✓ ✗ ▲ ◐ ● ■ ○ × ≥ 1 · 2 – 3 — 4";
    assert_eq!(uni.clean(glyphs), glyphs);
    assert_eq!(ascii.clean(glyphs), "+ x ! ~ * # o x >= 1, 2 - 3 - 4");

    // 4. ReceiptMetricLabel mapping & escape_md_cell.
    for (metric, expected_receipt, expected_md) in [
        (ReceiptMetricLabel::WallTime, "WALL TIME", "Wall time"),
        (ReceiptMetricLabel::GpuTime, "GPU TIME", "GPU time"),
        (ReceiptMetricLabel::CpuTime, "CPU TIME", "CPU time"),
        (ReceiptMetricLabel::GpuEnergy, "GPU ENERGY", "GPU energy"),
        (ReceiptMetricLabel::GpuIdle, "GPU IDLE", "GPU idle"),
        (
            ReceiptMetricLabel::EstCo2GpuOnly,
            "EST. CO2 (GPU only)",
            "Est. CO2 (GPU only)",
        ),
        (
            ReceiptMetricLabel::TelemetryUptime,
            "TELEMETRY UPTIME",
            "Telemetry uptime",
        ),
        (ReceiptMetricLabel::Time, "TIME", "Time"),
        (ReceiptMetricLabel::Memory, "MEMORY", "Memory"),
        (ReceiptMetricLabel::GpuMemory, "GPU MEMORY", "GPU memory"),
        (ReceiptMetricLabel::Sampling, "SAMPLING", "Sampling"),
        (ReceiptMetricLabel::GpuUtil, "GPU UTIL", "GPU util"),
        (ReceiptMetricLabel::CpuUtil, "CPU UTIL", "CPU util"),
        (ReceiptMetricLabel::PeakVram, "PEAK VRAM", "Peak VRAM"),
        (ReceiptMetricLabel::PeakPower, "PEAK POWER", "Peak power"),
    ] {
        assert_eq!(metric.receipt_label(), expected_receipt);
        assert_eq!(metric.markdown_label(), expected_md);
    }
    assert_eq!(escape_md_cell(r"a\b|c<d"), r"a\\b\|c&lt;d");

    // 5. render_receipt_markdown full layout with window, bundle, script, sampling note, and notes on rows.
    let mut md_model = fixture_model("98141", 1);
    md_model.analysis_window_unix = Some((1000, 1060));
    md_model.run_time_label = format!(
        "2025-12-07 · 09:33–09:34 UTC{}00:10–00:50",
        super::super::series::WINDOW_LABEL_SEPARATOR
    );
    md_model.bundle_sha256sums_digest = Some("1234567890abcdef".repeat(4));
    md_model.requested_walltime_s = Some(600);
    md_model.job_wall_seconds = Some(60.0);
    md_model.sampling.nominal_dt_s = 30;
    md_model.sampling.sample_count = 2;
    let md = render_receipt_markdown(
        &md_model,
        ReceiptOptions {
            co2_g_per_kwh: Some(250.0),
            layout: ReceiptLayout::Full,
            backdrop: ReceiptBackdrop::Tinted,
        },
    );
    assert!(md.contains("window 00:10–00:50"), "{md}");
    assert!(md.contains("bundle `1234567890abcdef`"), "{md}");
    assert!(md.contains("| Sampling note |"), "{md}");
    assert!(md.contains("Ended 9m before the 10m limit"), "{md}");
    assert!(md.contains("#### Details"), "{md}");
}
