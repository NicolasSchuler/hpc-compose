use super::super::test_fixtures::{FixtureRun, write_tracked_job};
use super::*;

#[test]
fn run_badge_renders_offline_svg_with_semantic_token_and_never_truncates_job_id() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let mut run = FixtureRun::new("2026121599999");
    run.gpus = 2;
    write_tracked_job(tmp.path(), &run);
    let mut model = load_single_run_model_from_archive_with_options(
        tmp.path(),
        Some("2026121599999"),
        "bundle",
        false,
    )
    .expect("load model");
    let svg = render_run_badge_svg(&model);
    assert!(svg.starts_with("<svg "));
    assert!(svg.contains("role=\"img\""));
    assert!(svg.contains("job 2026121599999"), "{svg}");
    assert!(svg.contains("% GPU"), "{svg}");
    assert!(
        svg.contains("#007A59"),
        "healthy badge should use Okabe-Ito healthy token: {svg}"
    );
    let stripped = svg.replace("http://www.w3.org/2000/svg", "");
    assert!(!stripped.contains("http://") && !stripped.contains("https://"));

    model.stats_output.inner.scheduler.failed = true;
    model.stats_output.inner.scheduler.state = "FAILED".to_string();
    let failed_svg = render_run_badge_svg(&model);
    assert!(failed_svg.contains("FAILED"), "{failed_svg}");
    assert!(
        failed_svg.contains("#B34E00"),
        "failed badge should use action_required token: {failed_svg}"
    );
}

#[test]
fn badge_strips_xml_control_chars_and_falls_back_when_live_state_is_empty() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let run = FixtureRun::new("98103");
    write_tracked_job(tmp.path(), &run);
    let mut model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("98103"), "bundle", false)
            .expect("load model");
    model.job_id = "98103\u{0000}\u{001b}[31m\u{007f}\u{009b}\u{202e}".to_string();
    model.stats_output.inner.scheduler.terminal = false;
    model.stats_output.inner.scheduler.failed = false;
    model.stats_output.inner.scheduler.state.clear();
    model.stats_output.inner.summary = None;

    let svg = render_run_badge_svg(&model);
    assert!(
        !svg.chars().any(|c| c != '\n' && c.is_control()),
        "SVG badge must strip XML-illegal control characters"
    );
    assert!(
        !svg.contains('\u{202e}'),
        "SVG badge must strip Unicode bidi overrides"
    );
    assert!(
        svg.contains("font-family=\"SF Pro, -apple-system, BlinkMacSystemFont, Inter, &#39;Noto Sans&#39;, system-ui, sans-serif\""),
        "SVG badge must escape font-family attributes: {svg}"
    );
    assert!(
        svg.contains("RUNNING"),
        "non-terminal badge with empty state must fall back to RUNNING: {svg}"
    );
}

#[test]
fn badge_follows_unified_run_health_for_wasted_gpu_unmeasured_and_short_tail() {
    let tmp = tempfile::tempdir().expect("tempdir");
    write_tracked_job(tmp.path(), &FixtureRun::new("98104"));
    let mut model =
        load_single_run_model_from_archive_with_options(tmp.path(), Some("98104"), "bundle", false)
            .expect("load model");
    let pal = &design_tokens().palettes.light;

    // Complete run with 96.8% uptime and 4s tail stays healthy (green ✓).
    model.diagnostics.clear();
    model.totals_evidence.gpu_energy = crate::job::AllocationEvidence::Complete;
    model.totals_evidence.idle_gpu = crate::job::AllocationEvidence::Complete;
    model.sampling.telemetry_uptime_pct = Some(96.85);
    if let Some(summary) = model.stats_output.inner.summary.as_mut() {
        summary.uncovered_seconds = 4.0;
    }
    let tail_svg = render_run_badge_svg(&model);
    assert!(tail_svg.contains("✓ job 98104"), "{tail_svg}");
    assert!(tail_svg.contains(pal.attention.healthy.label.as_str()));

    // Wasted GPU finding downgrades badge to amber ▲ (never green ✓).
    model
        .diagnostics
        .push(crate::insight::patterns::PatternFinding {
            id: "gpu_never_used".to_string(),
            severity: crate::insight::patterns::PatternSeverity::Warn,
            title: "GPU never used".to_string(),
            short_summary: String::new(),
            summary: String::new(),
            window_rel_s: None,
            evidence: Vec::new(),
        });
    let wasted_svg = render_run_badge_svg(&model);
    assert!(wasted_svg.contains("▲ job 98104"), "{wasted_svg}");
    assert!(wasted_svg.contains("GPU never used"), "{wasted_svg}");
    assert!(wasted_svg.contains(pal.attention.degraded.label.as_str()));

    // Unmeasured run (0% telemetry) gets amber ▲ and "not measured".
    model.diagnostics.clear();
    model.sampling.sample_count = 0;
    model.sampling.telemetry_uptime_pct = Some(0.0);
    let unmeasured_svg = render_run_badge_svg(&model);
    assert!(unmeasured_svg.contains("▲ job 98104"), "{unmeasured_svg}");
    assert!(unmeasured_svg.contains("not measured"), "{unmeasured_svg}");
    assert!(unmeasured_svg.contains(pal.attention.degraded.label.as_str()));
}
