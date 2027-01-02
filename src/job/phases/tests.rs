use proptest::prelude::*;

use crate::job::sampler_protocol::{GpuDeviceSampleRow, RecordedTelemetry, SamplerMetaFile};
use crate::job::telemetry::{CollectorCoverageScope, CoverageEvent};
use crate::job::telemetry_summary::{
    DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT, RunTelemetrySummary, TelemetryView, round2, round4,
};
use crate::time_util::parse_rfc3339_utc_unix;

use super::integrate::{
    PhaseIntegrationInput, integrate_phase_telemetry, integrate_phase_telemetry_in_window,
};
use super::intervals::{
    build_cpu_node_series, integrate_phase_coverage, merge_intervals, peak_gpu_memory_in_intervals,
    summarize_cpu_in_intervals, summarize_weighted,
};
use super::live::{
    build_live_phase_strip_bounded, build_phase_watchdog_context,
    live_phase_strip_and_signals_from_timeline,
};
use super::timeline::{
    PhaseCandidate, ResolvedJobBounds, build_canonical_candidates, reconstruct_declared_timeline,
};
use super::*;

fn format_utc_rfc3339(ts: u64) -> String {
    crate::time_util::format_unix_rfc3339_utc(ts)
}

fn gpu_row(ts: u64, node: &str, uuid: &str, util: f64, power_w: f64) -> GpuDeviceSampleRow {
    GpuDeviceSampleRow {
        sampled_at: format_utc_rfc3339(ts),
        node: Some(node.to_string()),
        rank: None,
        local_rank: None,
        service: None,
        collector: Some("gpu".to_string()),
        vendor: Some("nvidia".to_string()),
        device_kind: Some("physical".to_string()),
        parent_uuid: None,
        mig_gi_id: None,
        mig_ci_id: None,
        mig_profile: None,
        index: Some("0".to_string()),
        uuid: Some(uuid.to_string()),
        name: Some("NVIDIA A100".to_string()),
        utilization_gpu: Some(format!("{util:.1}")),
        utilization_memory: None,
        memory_used_mib: Some("4096".to_string()),
        memory_total_mib: Some("81920".to_string()),
        temperature_c: None,
        power_draw_w: Some(format!("{power_w:.2}")),
        power_limit_w: Some("400.0".to_string()),
    }
}

#[test]
fn startup_that_never_completed_spans_the_observed_run_with_no_workload() {
    let interval = |cands: &[PhaseCandidate], name: &str| {
        cands
            .iter()
            .find(|c| c.name == name)
            .map(|c| c.intervals.clone())
            .unwrap_or_default()
    };
    let bounds = ResolvedJobBounds {
        submitted_at: Some(960),
        alloc_start: Some(1_000),
        ready_at: None,
        startup_incomplete: true,
        teardown_start: None,
        last_observed_ts: Some(1_295),
        job_end: Some(1_300),
    };
    let cands = build_canonical_candidates(&bounds);
    assert_eq!(interval(&cands, "boot_to_ready"), vec![(1_000, 1_295)]);
    // No workload phase begins: it has zero length.
    assert_eq!(interval(&cands, "active_run"), vec![(1_295, 1_295)]);
    assert_eq!(interval(&cands, "unobserved_tail"), vec![(1_295, 1_300)]);

    // With readiness complete the workload starts at the ready time.
    let ready = ResolvedJobBounds {
        ready_at: Some(1_025),
        startup_incomplete: false,
        ..bounds
    };
    let cands = build_canonical_candidates(&ready);
    assert_eq!(interval(&cands, "boot_to_ready"), vec![(1_000, 1_025)]);
    assert_eq!(interval(&cands, "active_run"), vec![(1_025, 1_295)]);
}

#[test]
fn linear_interpolation_conserves_energy_across_split_boundary() {
    // Single pair [100, 110] ramping linearly from 100W to 200W.
    // Whole interval energy = 0.5 * (100 + 200) * 10 = 1500 J = 0.4167 Wh.
    // Split at t = 104 (phase_a = [100, 104], phase_b = [104, 110]).
    // At t = 104, p(104) = 140W.
    // phase_a = 0.5 * (100 + 140) * 4 = 480 J.
    // phase_b = 0.5 * (140 + 200) * 6 = 1020 J.
    // Sum = 480 + 1020 = 1500 J exact!
    let rows = vec![
        gpu_row(100, "n0", "GPU-0", 0.0, 100.0),
        gpu_row(110, "n0", "GPU-0", 90.0, 200.0),
    ];
    let cands = vec![
        PhaseCandidate::builtin("phase_a", 100, 104, false),
        PhaseCandidate::builtin("phase_b", 104, 110, false),
    ];
    let report = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &cands,
        expect_idle_gpu_union: &[(100, 104)], // phase_a expects idle GPU
        allocation: (Some(100), Some(110)),
        sampler_interval_seconds: 1, // sampler interval 1s so neither phase is sub-interval
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &[],
        meta: None,
        run_summary: None,
    });
    assert!(report.conservation.conserved_within_tolerance);
    assert_eq!(report.phases[0].gpu_energy_joules, Some(480.0));
    assert_eq!(report.phases[1].gpu_energy_joules, Some(1020.0));
    // Left-sample-hold util at t=100 is 0% (idle): 4s declared in phase_a, 6s undeclared in phase_b.
    assert_eq!(report.phases[0].declared_idle_gpu_seconds, Some(4.0));
    assert_eq!(report.phases[0].undeclared_idle_gpu_seconds, Some(0.0));
    assert_eq!(report.phases[1].declared_idle_gpu_seconds, Some(0.0));
    assert_eq!(report.phases[1].undeclared_idle_gpu_seconds, Some(6.0));
}

fn complete_gpu_tick(ts: u64) -> CoverageEvent {
    CoverageEvent {
        ts,
        collector: "gpu".to_string(),
        scope: CollectorCoverageScope::Allocation,
        expected_nodes: 1,
        observed_nodes: 1,
        degraded: false,
        reason: None,
    }
}

fn sampler_meta(interval_seconds: u64) -> SamplerMetaFile {
    serde_json::from_value(serde_json::json!({
        "interval_seconds": interval_seconds,
        "collectors": []
    }))
    .expect("sampler meta")
}

#[test]
fn phases_around_a_sampler_stall_count_one_interval_of_it_and_are_not_fully_observed() {
    // One GPU sampled every 5 s, silent between +10 s and +610 s; every
    // tick that exists is complete. `load` ends in the middle of the
    // stall, `serve` starts there.
    let base = 1_765_100_000u64;
    let offsets = [0u64, 5, 10, 610, 615, 620];
    let rows: Vec<GpuDeviceSampleRow> = offsets
        .iter()
        .zip([
            (2.0, 100.0),
            (2.0, 120.0),
            (2.0, 200.0),
            (90.0, 400.0),
            (90.0, 300.0),
            (90.0, 300.0),
        ])
        .map(|(offset, (util, power))| gpu_row(base + offset, "n0", "GPU-0", util, power))
        .collect();
    let ticks: Vec<CoverageEvent> = offsets
        .iter()
        .map(|offset| complete_gpu_tick(base + offset))
        .collect();
    let cands = vec![
        PhaseCandidate::builtin("load", base, base + 300, false),
        PhaseCandidate::builtin("serve", base + 300, base + 620, false),
    ];
    let integrate = |meta: Option<&SamplerMetaFile>| {
        integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &[],
            allocation: (Some(base), Some(base + 620)),
            sampler_interval_seconds: 5,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &ticks,
            meta,
            run_summary: None,
        })
    };

    let meta = sampler_meta(5);
    let report = integrate(Some(&meta));
    let (load, serve) = (&report.phases[0], &report.phases[1]);
    // Uptime: the ticks at +0, +5 and +10 s account for 5 s each, the
    // rest of `load` (285 s) and the first 310 s of `serve` for nothing.
    assert_eq!(
        (load.observed_seconds, load.uncovered_seconds),
        (15.0, 285.0)
    );
    assert_eq!(load.coverage_ratio, Some(0.05));
    assert_eq!(
        (serve.observed_seconds, serve.uncovered_seconds),
        (10.0, 310.0)
    );
    assert_eq!(serve.coverage_ratio, Some(10.0 / 320.0));
    // Energy: 550 + 800 J before the stall and 200 W * 5 s for the
    // stalled pair in `load`; 1750 + 1500 J in `serve`.
    assert_eq!(load.gpu_energy_joules, Some(2350.0));
    assert_eq!(serve.gpu_energy_joules, Some(3250.0));
    // Idle: 5 + 5 s and one interval of the stalled pair, all in `load`.
    assert_eq!(load.idle_gpu_seconds, Some(15.0));
    assert_eq!(serve.idle_gpu_seconds, Some(0.0));

    // Without a recorded interval the pair is integrated whole: the
    // 200 W to 400 W ramp crosses 296.67 W at the phase boundary.
    let report = integrate(None);
    let (load, serve) = (&report.phases[0], &report.phases[1]);
    assert_eq!(load.coverage_ratio, Some(1.0));
    assert_eq!(serve.coverage_ratio, Some(1.0));
    // 550 + 800 + 0.5 * (200 + 296.67) * 290 = 73 366.67 J
    assert_eq!(load.gpu_energy_joules, Some(73_366.67));
    // 0.5 * (296.67 + 400) * 310 + 1750 + 1500 = 111 233.33 J
    assert_eq!(serve.gpu_energy_joules, Some(111_233.33));
    assert_eq!(load.idle_gpu_seconds, Some(300.0));
    assert_eq!(serve.idle_gpu_seconds, Some(310.0));
}

#[test]
fn sub_interval_phase_withholds_energy_while_conserving_total() {
    let rows = vec![
        gpu_row(100, "n0", "GPU-0", 80.0, 200.0),
        gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
    ];
    // phase_a is 2s (< 5s sampler interval) -> sub_interval: true, energy: None.
    let cands = vec![
        PhaseCandidate::builtin("short_warmup", 100, 102, false),
        PhaseCandidate::builtin("eval", 102, 110, false),
    ];
    let report = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &cands,
        expect_idle_gpu_union: &[],
        allocation: (Some(100), Some(110)),
        sampler_interval_seconds: 5,
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &[],
        meta: None,
        run_summary: None,
    });
    assert!(report.phases[0].sub_interval);
    assert_eq!(report.phases[0].gpu_energy_wh, None);
    assert_eq!(report.phases[1].gpu_energy_joules, Some(1600.0));
    assert!(
        report
            .conservation
            .withheld_sub_interval_gpu_energy_wh
            .is_some_and(|w| (w - (400.0 / 3600.0)).abs() < 1e-4)
    );
    assert!(report.conservation.conserved_within_tolerance);
}

proptest! {
    #[test]
    fn proptest_disjoint_main_phases_conserve_duration_idle_and_energy(
        deltas in prop::collection::vec(1u64..15, 2..12),
        utils in prop::collection::vec(0u32..100, 3..13),
        powers in prop::collection::vec(20u32..400, 3..13),
        cuts in prop::collection::vec(0u64..120, 1..5),
        expect_idle_first in any::<bool>(),
    ) {
        let base = 1_765_100_000u64;
        let mut ts = base;
        let mut rows = Vec::new();
        let count = deltas.len() + 1;
        for i in 0..count {
            let u = f64::from(utils[i % utils.len()]);
            let p = f64::from(powers[i % powers.len()]);
            rows.push(gpu_row(ts, "n0", "GPU-0", u, p));
            if i < deltas.len() {
                ts += deltas[i];
            }
        }
        let span = ts - base;
        let mut sorted_cuts: Vec<u64> = cuts.into_iter().map(|c| base + (c % span.max(1))).collect();
        sorted_cuts.sort_unstable();
        sorted_cuts.dedup();

        let mut boundaries = vec![base];
        boundaries.extend(sorted_cuts.into_iter().filter(|&c| c > base && c < ts));
        boundaries.push(ts);

        let mut cands = Vec::new();
        let mut idle_union = Vec::new();
        for (idx, w) in boundaries.windows(2).enumerate() {
            let mut c = PhaseCandidate::builtin(&format!("p{idx}"), w[0], w[1], false);
            if idx == 0 && expect_idle_first {
                c.expect_idle = vec![PhaseIdleResource::Gpu];
                idle_union.push((w[0], w[1]));
            }
            cands.push(c);
        }
        // Also add an overlapping secondary track that must NOT double-count main totals.
        let mut overlay = PhaseCandidate::builtin("checkpoint_flush", base, base + (span / 2).max(1), false);
        overlay.track = "io".to_string();
        overlay.expect_idle = vec![PhaseIdleResource::Gpu];
        idle_union.push((base, base + (span / 2).max(1)));
        cands.push(overlay);

        // Compute exact whole-run truth directly from rows.
        let mut truth_joules = 0.0_f64;
        let mut truth_idle = 0.0_f64;
        for pair in rows.windows(2) {
            let t0 = parse_rfc3339_utc_unix(&pair[0].sampled_at).unwrap();
            let t1 = parse_rfc3339_utc_unix(&pair[1].sampled_at).unwrap();
            let dt = (t1 - t0) as f64;
            let p0 = pair[0].power_draw_w.as_deref().unwrap().parse::<f64>().unwrap();
            let p1 = pair[1].power_draw_w.as_deref().unwrap().parse::<f64>().unwrap();
            let u0 = pair[0].utilization_gpu.as_deref().unwrap().parse::<f64>().unwrap();
            truth_joules += 0.5 * (p0 + p1) * dt;
            if u0 <= DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT {
                truth_idle += dt;
            }
        }

        let idle_union_merged = merge_intervals(&idle_union);
        let report = integrate_phase_telemetry(&PhaseIntegrationInput {
            source: PhaseSourceKind::Declared,
            candidates: &cands,
            expect_idle_gpu_union: &idle_union_merged,
            allocation: (Some(base), Some(ts)),
            sampler_interval_seconds: 5,
            gpu_rows: &rows,
            cpu_rows: &[],
            coverage_events: &[],
            meta: None,
            run_summary: None,
        });

        // Duration conservation.
        let main_dur = report.conservation.main_track_duration_seconds
            + report.conservation.unattributed_duration_seconds;
        prop_assert!((main_dur - span as f64).abs() <= 0.05);

        // Idle conservation (declared + undeclared == truth_idle).
        let decl = report.conservation.declared_idle_gpu_seconds_total.unwrap_or(0.0);
        let undecl = report.conservation.undeclared_idle_gpu_seconds_total.unwrap_or(0.0);
        prop_assert!(((decl + undecl) - truth_idle).abs() <= 0.05);

        // Energy conservation (main + unattributed + withheld == truth_wh).
        let recon_wh = report.conservation.main_track_gpu_energy_wh.unwrap_or(0.0)
            + report.conservation.unattributed_gpu_energy_wh.unwrap_or(0.0)
            + report.conservation.withheld_sub_interval_gpu_energy_wh.unwrap_or(0.0);
        prop_assert!((recon_wh - (truth_joules / 3600.0)).abs() <= 0.002);
        prop_assert!(report.conservation.conserved_within_tolerance);
    }
}

#[test]
fn live_phase_strip_and_watchdog_context_cover_overruns_too_short_and_overlays() {
    use crate::job::events::JobEvent;
    use crate::spec::{
        PhaseServiceEvent, PhaseTriggerSpec, PhaseWatchdogOverride, WatchdogResourceConfig,
    };

    let declared = vec![
        PhaseSpec {
            name: "model_load".to_string(),
            track: None,
            enter: PhaseTriggerSpec::Marker { service: None },
            exit: None,
            expect_idle: vec![PhaseIdleResource::Gpu, PhaseIdleResource::Cpu],
            expect: Some(crate::spec::SpecDuration(30)),
            warn_after: Some(crate::spec::SpecDuration(60)),
            min: Some(crate::spec::SpecDuration(10)),
            repeat: false,
            expect_count: None,
            watchdog: None,
        },
        PhaseSpec {
            name: "eval".to_string(),
            track: None,
            enter: PhaseTriggerSpec::Service {
                service: "client".to_string(),
                on: PhaseServiceEvent::Started,
            },
            exit: None,
            expect_idle: vec![PhaseIdleResource::Gpu],
            expect: Some(crate::spec::SpecDuration(20)),
            warn_after: Some(crate::spec::SpecDuration(40)),
            min: None,
            repeat: false,
            expect_count: None,
            watchdog: Some(PhaseWatchdogOverride {
                gpu: Some(WatchdogResourceConfig {
                    window: Some(crate::spec::SpecDuration(15)),
                    compute_below_pct: Some(5),
                    memory_resident_above_pct: None,
                }),
                cpu: None,
            }),
        },
        PhaseSpec {
            name: "cleanup".to_string(),
            track: None,
            enter: PhaseTriggerSpec::Marker { service: None },
            exit: None,
            expect_idle: Vec::new(),
            expect: None,
            warn_after: None,
            min: None,
            repeat: false,
            expect_count: None,
            watchdog: None,
        },
        PhaseSpec {
            name: "checkpoint_flush".to_string(),
            track: Some("io".to_string()),
            enter: PhaseTriggerSpec::Marker { service: None },
            exit: None,
            expect_idle: vec![PhaseIdleResource::Cpu],
            expect: None,
            warn_after: Some(crate::spec::SpecDuration(15)),
            min: None,
            repeat: true,
            expect_count: Some(2),
            watchdog: None,
        },
    ];

    let mk = |seq: u64, ts_unix: u64, kind: &str, phase: Option<&str>, track: Option<&str>| {
        let mut val = serde_json::json!({
            "seq": seq,
            "ts_unix": ts_unix,
            "attempt": 1,
            "kind": kind,
            "not_before_unix": ts_unix.saturating_sub(3),
        });
        if let Some(p) = phase {
            val["phase"] = serde_json::json!(p);
        }
        if let Some(t) = track {
            val["track"] = serde_json::json!(t);
        }
        serde_json::from_value::<JobEvent>(val).expect("job event")
    };

    let mut too_short_ev = mk(
        3,
        1_005,
        "phase.too_short",
        Some("model_load"),
        Some("main"),
    );
    too_short_ev.elapsed_seconds = Some(5);
    too_short_ev.min_seconds = Some(10);

    let events = vec![
        mk(1, 1_000, "phase.entered", Some("model_load"), Some("main")),
        mk(2, 1_005, "phase.exited", Some("model_load"), Some("main")),
        too_short_ev,
        mk(4, 1_005, "phase.entered", Some("eval"), Some("main")),
        mk(
            5,
            1_010,
            "phase.entered",
            Some("checkpoint_flush"),
            Some("io"),
        ),
        mk(
            6,
            1_030,
            "phase.overrun",
            Some("checkpoint_flush"),
            Some("io"),
        ),
        mk(7, 1_015, "phase.entered", Some("ad_hoc"), Some("aux")),
        mk(8, 1_020, "phase.entered", Some("ad_hoc"), Some("aux")),
        mk(9, 1_025, "phase.exited", Some("ad_hoc"), Some("aux")),
    ];

    // Non-terminal reconstruction at now=1060 triggers overrun on active `eval` (>= 40s).
    let live = reconstruct_declared_timeline(&declared, &events, 1_060, false);
    let eval_entry = live.entries.iter().find(|e| e.name == "eval").unwrap();
    assert!(eval_entry.active);
    assert!(eval_entry.overrun);
    let ad_hoc = live.entries.iter().find(|e| e.name == "ad_hoc").unwrap();
    assert_eq!(ad_hoc.intervals.len(), 2);
    assert!(ad_hoc.max_boundary_uncertainty >= 3);

    // Terminal reconstruction closes active phases.
    let term = reconstruct_declared_timeline(&declared, &events, 1_060, true);
    assert!(term.entries.iter().all(|e| !e.active));

    // Exercise build_live_phase_strip_bounded & build_phase_watchdog_context on disk.
    let tmp = tempfile::tempdir().expect("tmpdir");
    let spec_path = tmp.path().join("compose.yaml");
    std::fs::write(
        &spec_path,
        r#"services:
  client:
    image: busybox
    command: ["sh", "-c", "true"]
slurm:
  phases:
    - name: model_load
      enter: { type: marker }
      min: 10
      expect_idle: [gpu, cpu]
    - name: eval
      enter: { type: service, service: client, on: started }
      warn_after: 40
      expect_idle: [gpu]
      watchdog:
        gpu:
          window: 15
          compute_below_pct: 5
    - name: cleanup
      enter: { type: marker }
    - name: checkpoint_flush
      track: io
      enter: { type: marker }
      warn_after: 15
      expect_idle: [cpu]
"#,
    )
    .expect("write spec");
    let job_root = tmp.path().join("1");
    std::fs::create_dir_all(&job_root).expect("mkdir job_root");
    let events_body: String = events
        .iter()
        .map(|e| format!("{}\n", serde_json::to_string(e).unwrap()))
        .collect();
    std::fs::write(job_root.join("events.jsonl"), events_body).expect("write events");

    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "1",
        "submitted_at": 1_000,
        "compose_file": spec_path,
        "submit_dir": tmp.path(),
        "script_path": tmp.path().join("job.sbatch"),
        "cache_dir": tmp.path().join("cache"),
        "runtime_root": tmp.path(),
        "batch_log": tmp.path().join("batch.out"),
        "service_logs": {}
    }))
    .expect("submission record");

    let (strip, signals) =
        build_live_phase_strip_bounded(Some(&spec_path), &record, None, false, 1_060, false, None);
    let strip = strip.expect("phase strip");
    assert!(
        strip
            .main_phases
            .iter()
            .any(|p| p.name == "model_load" && p.state == LivePhaseStripItemState::Completed)
    );
    assert!(
        strip
            .main_phases
            .iter()
            .any(|p| p.name == "eval" && p.state == LivePhaseStripItemState::Overrun)
    );
    assert!(
        strip
            .main_phases
            .iter()
            .any(|p| p.name == "cleanup" && p.state == LivePhaseStripItemState::Pending)
    );
    assert_eq!(strip.active_overlays.len(), 1);
    assert_eq!(strip.active_overlays[0].name, "checkpoint_flush");
    assert!(strip.active_overlays[0].overrun);
    assert_eq!(signals.too_short_phases.len(), 1);
    assert_eq!(signals.active_overruns.len(), 2);

    // Once the job is terminal, the finished `eval` phase keeps its overrun
    // marker instead of collapsing into a plain completed chip, and its
    // duration freezes at `terminal_end_unix` even if `now_unix` advances.
    let (terminal_strip, terminal_signals) = build_live_phase_strip_bounded(
        Some(&spec_path),
        &record,
        None,
        false,
        9_999,
        true,
        Some(1_060),
    );
    let terminal_strip = terminal_strip.expect("terminal phase strip");
    let state_of = |name: &str| {
        terminal_strip
            .main_phases
            .iter()
            .find(|p| p.name == name)
            .map(|p| p.state)
    };
    assert_eq!(
        state_of("eval"),
        Some(LivePhaseStripItemState::CompletedOverrun)
    );
    assert_eq!(
        state_of("model_load"),
        Some(LivePhaseStripItemState::Completed)
    );
    assert_eq!(state_of("cleanup"), Some(LivePhaseStripItemState::Pending));
    assert!(terminal_signals.active_overruns.is_empty());
    assert_eq!(
        serde_json::to_value(LivePhaseStripItemState::CompletedOverrun).unwrap(),
        serde_json::json!("completed_overrun")
    );

    let wd_ctx = build_phase_watchdog_context(&spec_path, &record, 1_060);
    assert_eq!(wd_ctx.active_expect_idle_gpu_phase.as_deref(), Some("eval"));
    assert_eq!(
        wd_ctx.active_expect_idle_cpu_phase.as_deref(),
        Some("checkpoint_flush")
    );
    assert_eq!(wd_ctx.active_main_phase_entered_at, Some(1_005));
    assert!(wd_ctx.active_watchdog_override.is_some());
    assert!(!wd_ctx.expect_idle_gpu_intervals.is_empty());
    assert!(!wd_ctx.expect_idle_cpu_intervals.is_empty());
}

#[test]
fn cpu_coverage_windows_and_legacy_meta_fallback_integrate_honestly() {
    use crate::job::sampler_protocol::{CpuSampleRow, SamplerMetaFile};
    use crate::job::telemetry::CoverageEvent;

    let base = 1_700_000_000_u64;
    let cpu_rows: Vec<CpuSampleRow> = vec![
        serde_json::from_value(serde_json::json!({
            "sampled_at": format_utc_rfc3339(base),
            "node": "node01",
            "cpu_util_pct": 20.0
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "sampled_at": format_utc_rfc3339(base + 10),
            "node": "node01",
            "cpu_util_pct": 60.0
        }))
        .unwrap(),
        serde_json::from_value(serde_json::json!({
            "sampled_at": "not-a-timestamp",
            "node": "node01",
            "cpu_util_pct": 99.0
        }))
        .unwrap(),
    ];
    let cpu_by_node = build_cpu_node_series(&cpu_rows);
    let cpu_summary =
        summarize_cpu_in_intervals(&cpu_by_node, &[(base, base + 10)]).expect("cpu summary");
    assert_eq!(cpu_summary.min, Some(20.0));
    assert_eq!(cpu_summary.max, Some(60.0));
    assert!(summarize_cpu_in_intervals(&cpu_by_node, &[]).is_none());

    // Single-point fallback in summarize_weighted (zero total weight, sample_count > 0).
    let single_pt =
        summarize_cpu_in_intervals(&cpu_by_node, &[(base, base)]).expect("single-point");
    assert_eq!(single_pt.mean, Some(20.0));

    // Multi-collector coverage windows with full + degraded + unknown scope.
    let cov_events = vec![
        CoverageEvent {
            ts: base,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            reason: None,
        },
        CoverageEvent {
            ts: base + 10,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::BatchNode,
            expected_nodes: 2,
            observed_nodes: 1,
            degraded: true,
            reason: Some("fanout".to_string()),
        },
        CoverageEvent {
            ts: base + 20,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Unknown,
            expected_nodes: 2,
            observed_nodes: 0,
            degraded: true,
            reason: Some("timeout".to_string()),
        },
        CoverageEvent {
            ts: base + 30,
            collector: "gpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            reason: None,
        },
        CoverageEvent {
            ts: base,
            collector: "cpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            reason: None,
        },
        CoverageEvent {
            ts: base + 30,
            collector: "cpu".to_string(),
            scope: CollectorCoverageScope::Allocation,
            expected_nodes: 2,
            observed_nodes: 2,
            degraded: false,
            reason: None,
        },
    ];
    let samples = RecordedTelemetry {
        coverage_events: cov_events,
        ..RecordedTelemetry::default()
    };
    let view = TelemetryView::new(&samples, None);
    let windows = view.coverage_windows();
    assert_eq!(windows.len(), 3);
    let (obs, unc) =
        integrate_phase_coverage(&[(base, base + 30)], 30.0, windows, None).expect("cov");
    assert!((obs - 15.0).abs() < 1e-6);
    assert!((unc - 15.0).abs() < 1e-6);
    // Without coverage windows or collector coverage metadata, coverage is unknown (None).
    assert_eq!(
        integrate_phase_coverage(&[(base, base + 30)], 30.0, &[], None),
        None
    );

    // Legacy fallback using SamplerMetaFile when coverage.jsonl is absent.
    let meta: SamplerMetaFile = serde_json::from_value(serde_json::json!({
        "interval_seconds": 5,
        "collectors": [{
            "name": "gpu",
            "enabled": true,
            "available": true,
            "coverage": {
                "scope": "batch_node",
                "expected_nodes": 2,
                "observed_nodes": 1,
                "degraded": true,
                "notes": []
            }
        }]
    }))
    .expect("sampler meta");
    let (legacy_obs, legacy_unc) =
        integrate_phase_coverage(&[(base, base + 20)], 20.0, &[], Some(&meta)).expect("legacy cov");
    assert!((legacy_obs - 10.0).abs() < 1e-6);
    assert!((legacy_unc - 10.0).abs() < 1e-6);

    // Peak GPU memory extraction ignores invalid timestamps and respects intervals.
    let mut gpu = gpu_row(base + 5, "node01", "GPU-1", 80.0, 200.0);
    gpu.memory_used_mib = Some("4096".to_string());
    let mut bad_row = gpu_row(base + 5, "node01", "GPU-1", 80.0, 200.0);
    bad_row.sampled_at = "invalid".to_string();
    bad_row.memory_used_mib = Some("9999".to_string());
    assert_eq!(
        peak_gpu_memory_in_intervals(&[gpu, bad_row], &[(base, base + 10)]),
        Some(4096)
    );
    assert_eq!(peak_gpu_memory_in_intervals(&[], &[]), None);
}

#[test]
fn conservation_rejects_inconsistent_energy_and_overlapping_main_durations() {
    let rows = vec![
        gpu_row(100, "n0", "GPU-0", 80.0, 200.0),
        gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
    ];
    // True energy = 2000 J = 0.5556 Wh.
    let cands = vec![
        PhaseCandidate::builtin("p1", 100, 105, false),
        PhaseCandidate::builtin("p2", 105, 110, false),
    ];
    let mut bogus_summary = RunTelemetrySummary {
        observed_seconds: 10.0,
        uncovered_seconds: 0.0,
        coverage_ratio: Some(1.0),
        allocation_evidence: None,
        cpu_util_pct: None,
        gpu_util_pct: None,
        peak_gpu_memory_mib: None,
        peak_fleet_gpu_memory_mib: None,
        idle_gpu_seconds: Some(0.0),
        idle_gpu_threshold_pct: DEFAULT_IDLE_GPU_UTIL_THRESHOLD_PCT,
        idle_gpu_basis: None,
        gpu_energy_joules: Some(36_000.0),
        gpu_energy_wh: Some(10.0), // deliberately inconsistent with 0.5556 Wh!
        gpu_power_mean_w: Some(200.0),
        gpu_power_paired_wall_seconds: None,
        gpu_energy_basis: None,
        queue_wait_seconds: None,
        time_to_ready_seconds: None,
        wall_seconds: Some(10),
        parsed_jsonl_lines: 2,
        skipped_jsonl_lines: 0,
        unobserved_tail_seconds: None,
        unobserved_tail_known: true,
        summarized_attempt: None,
        total_attempts: None,
        attempt_scope: None,
    };
    let bad_energy = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &cands,
        expect_idle_gpu_union: &[],
        allocation: (Some(100), Some(110)),
        sampler_interval_seconds: 1,
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &[],
        meta: None,
        run_summary: Some(&bogus_summary),
    });
    assert!(
        !bad_energy.conservation.conserved_within_tolerance,
        "deliberately inconsistent total Wh MUST fail conservation"
    );

    // Over-attributed energy (computed 0.5556 Wh > reported 0.1 Wh) also fails.
    bogus_summary.gpu_energy_wh = Some(0.1);
    let over_attr = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &cands,
        expect_idle_gpu_union: &[],
        allocation: (Some(100), Some(110)),
        sampler_interval_seconds: 1,
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &[],
        meta: None,
        run_summary: Some(&bogus_summary),
    });
    assert!(!over_attr.conservation.conserved_within_tolerance);

    // Overlapping main-track candidates fail duration consistency.
    bogus_summary.gpu_energy_wh = Some(0.5556);
    let overlapping = vec![
        PhaseCandidate::builtin("p1", 100, 108, false),
        PhaseCandidate::builtin("p2", 104, 110, false),
    ];
    let bad_dur = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &overlapping,
        expect_idle_gpu_union: &[],
        allocation: (Some(100), Some(110)),
        sampler_interval_seconds: 1,
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &[],
        meta: None,
        run_summary: Some(&bogus_summary),
    });
    assert!(!bad_dur.conservation.conserved_within_tolerance);
}

#[test]
fn peer_closing_repeat_overrun_reset_archive_freeze_and_zero_weight_mean() {
    use crate::spec::PhaseTriggerSpec;

    let declared = vec![
        PhaseSpec {
            name: "step_a".to_string(),
            track: None,
            enter: PhaseTriggerSpec::Marker { service: None },
            exit: None,
            expect_idle: Vec::new(),
            expect: None,
            warn_after: Some(crate::spec::SpecDuration(10)),
            min: None,
            repeat: true,
            expect_count: Some(2),
            watchdog: None,
        },
        PhaseSpec {
            name: "step_b".to_string(),
            track: None,
            enter: PhaseTriggerSpec::Marker { service: None },
            exit: None,
            expect_idle: Vec::new(),
            expect: None,
            warn_after: None,
            min: None,
            repeat: false,
            expect_count: None,
            watchdog: None,
        },
    ];
    let mk = |seq: u64, ts_unix: u64, kind: &str, phase: &str| {
        serde_json::from_value::<JobEvent>(serde_json::json!({
            "seq": seq,
            "ts_unix": ts_unix,
            "attempt": 0,
            "kind": kind,
            "phase": phase,
            "track": "main"
        }))
        .expect("event")
    };
    // Iteration 1 of step_a enters at 1000 and overruns at 1015; step_b enters at 1020
    // without explicit step_a exit (must close step_a at 1020!); iteration 2 of step_a
    // enters at 1030 (must close step_b at 1030 and NOT immediately raise active overrun!).
    let events = vec![
        mk(1, 1_000, "phase.entered", "step_a"),
        mk(2, 1_015, "phase.overrun", "step_a"),
        mk(3, 1_020, "phase.entered", "step_b"),
        mk(4, 1_030, "phase.entered", "step_a"),
    ];
    let tl = reconstruct_declared_timeline(&declared, &events, 1_033, false);
    let step_a = tl.entries.iter().find(|e| e.name == "step_a").unwrap();
    let step_b = tl.entries.iter().find(|e| e.name == "step_b").unwrap();
    assert_eq!(step_a.intervals, vec![(1_000, 1_020), (1_030, 1_033)]);
    assert_eq!(step_b.intervals, vec![(1_020, 1_030)]);
    assert!(!step_b.active);
    assert!(step_a.active);
    assert!(step_a.overrun, "historical overrun preserved");
    assert!(
        !step_a.current_overrun,
        "fresh iteration must not inherit active overrun"
    );

    // Archive mode freezes elapsed time at recorded event timestamp, ignoring live now=9999.
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "2",
        "submitted_at": 1_000,
        "compose_file": tmp.path().join("compose.yaml"),
        "submit_dir": tmp.path(),
        "script_path": tmp.path().join("job.sbatch"),
        "cache_dir": tmp.path().join("cache"),
        "runtime_root": tmp.path(),
        "batch_log": tmp.path().join("batch.out"),
        "service_logs": {}
    }))
    .expect("record");
    let (strip, signals) =
        build_live_phase_strip_from_events(None, &record, &events, true, 9_999, false, Some(1_033));
    let strip = strip.expect("archive strip");
    let item_a = strip
        .main_phases
        .iter()
        .find(|p| p.name == "step_a")
        .unwrap();
    assert_eq!(item_a.state, LivePhaseStripItemState::Active);
    assert_eq!(item_a.elapsed_seconds, Some(3));
    assert!(signals.active_overruns.is_empty());

    // Zero-weight fallback in summarize_weighted uses arithmetic mean, not midrange.
    let zero_wt = summarize_weighted(Vec::new(), 0.0, 100.0, vec![0.0, 0.0, 0.0, 100.0])
        .expect("zero weight summary");
    assert_eq!(zero_wt.mean, Some(25.0));
    assert_eq!(zero_wt.p95, Some(100.0));

    // Window clipping in integrate_phase_telemetry_in_window clips phases and energy cleanly.
    let rows = vec![
        gpu_row(100, "n0", "GPU-0", 80.0, 100.0),
        gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
        gpu_row(120, "n0", "GPU-0", 80.0, 200.0),
    ];
    let cands = vec![
        PhaseCandidate::builtin("p1", 105, 110, false),
        PhaseCandidate::builtin("p2", 110, 115, false),
    ];
    let samples = RecordedTelemetry {
        gpu_rows: rows,
        ..RecordedTelemetry::default()
    };
    let win_report = integrate_phase_telemetry_in_window(
        PhaseSourceKind::Declared,
        &cands,
        &[],
        (Some(105), Some(115)),
        1,
        &TelemetryView::new(&samples, Some((105, 115))),
        None,
    );
    assert_eq!(win_report.phases.len(), 2);
    assert_eq!(win_report.phases[0].gpu_energy_joules, Some(875.0));
    assert_eq!(win_report.phases[1].gpu_energy_joules, Some(1000.0));
    assert!(win_report.conservation.conserved_within_tolerance);
    // No coverage windows & no collector coverage metadata => coverage_ratio is None.
    assert_eq!(win_report.phases[0].coverage_ratio, None);
}

#[test]
fn open_run_with_empty_services_uses_observed_until_and_conserves() {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let record: SubmissionRecord = serde_json::from_value(serde_json::json!({
        "schema_version": 1,
        "job_id": "606",
        "submitted_at": 90,
        "compose_file": tmp.path().join("compose.yaml"),
        "submit_dir": tmp.path(),
        "script_path": tmp.path().join("job.sbatch"),
        "cache_dir": tmp.path().join("cache"),
        "runtime_root": tmp.path(),
        "batch_log": tmp.path().join("batch.out"),
        "service_logs": {}
    }))
    .expect("record");

    // Open run with job_started_at set, empty services list, telemetry samples
    // through t=130, and a newer observation cutoff at t=140.
    let runtime_state = ServiceRuntimeStateFile {
        updated_at_unix: Some(140),
        job_started_at: Some(100),
        job_finished_at: None,
        services: Vec::new(),
        ..ServiceRuntimeStateFile::default()
    };
    let samples = RecordedTelemetry {
        gpu_rows: vec![
            gpu_row(100, "n0", "GPU-0", 80.0, 200.0),
            gpu_row(110, "n0", "GPU-0", 80.0, 200.0),
            gpu_row(120, "n0", "GPU-0", 80.0, 200.0),
            gpu_row(130, "n0", "GPU-0", 80.0, 200.0),
        ],
        ..RecordedTelemetry::default()
    };
    let view = TelemetryView::new(&samples, None);
    let rollup = crate::job::telemetry_summary::summarize_observations(
        &record,
        Some(&runtime_state),
        None,
        (None, None),
        None,
        &view,
        Some(140),
    );
    let summary = rollup.summary.as_ref().expect("run summary");
    assert_eq!(summary.wall_seconds, Some(40));

    let report = phase_report_from_observations(&PhaseObservationInput {
        record: &record,
        runtime_state: Some(&runtime_state),
        host_facts: None,
        scheduler_bounds: (None, None),
        run_summary: Some(summary),
        archive_mode: true,
        view: &view,
        events: &[],
        observed_until: Some(140),
    })
    .expect("phase report");
    assert_eq!(report.conservation.wall_seconds_total, Some(40));
    assert!(
        report.conservation.conserved_within_tolerance,
        "open run with empty services must conserve with run summary: {:?}",
        report.conservation
    );
}

#[test]
fn zero_second_phase_duration_normalizes_negative_zero() {
    assert!(!round2(-0.0).is_sign_negative());
    assert!(!round4(-0.0).is_sign_negative());
    let json = serde_json::to_string(&round2(-0.0)).expect("json");
    assert_eq!(json, "0.0");
}

#[test]
fn unobserved_teardown_phase_withholds_gpu_util_instead_of_emitting_zero() {
    // Mirror job 205: active_run [100, 120] observed at 100..=120 with a 0%
    // boundary sample right at t=120, followed by teardown [120, 124] with
    // zero coverage (sampler stopped at 120).
    let base = 1_765_100_100u64;
    let rows = vec![
        gpu_row(base, "n0", "GPU-0", 90.0, 300.0),
        gpu_row(base + 5, "n0", "GPU-0", 90.0, 300.0),
        gpu_row(base + 10, "n0", "GPU-0", 85.0, 280.0),
        gpu_row(base + 15, "n0", "GPU-0", 80.0, 260.0),
        gpu_row(base + 20, "n0", "GPU-0", 0.0, 45.0),
    ];
    let cov = vec![
        complete_gpu_tick(base),
        complete_gpu_tick(base + 5),
        complete_gpu_tick(base + 10),
        complete_gpu_tick(base + 15),
        complete_gpu_tick(base + 20),
    ];
    let meta = sampler_meta(5);
    let cands = vec![
        PhaseCandidate::builtin("eval", base, base + 20, false),
        PhaseCandidate::builtin("teardown", base + 20, base + 24, false),
    ];
    let report = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &cands,
        expect_idle_gpu_union: &[],
        allocation: (Some(base), Some(base + 24)),
        sampler_interval_seconds: 5,
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &cov,
        meta: Some(&meta),
        run_summary: None,
    });
    let eval = report.phases.iter().find(|p| p.name == "eval").unwrap();
    let teardown = report.phases.iter().find(|p| p.name == "teardown").unwrap();
    assert!(!eval.unobserved);
    assert!(eval.gpu_util_pct.is_some());
    assert!(teardown.unobserved, "teardown must be unobserved");
    assert_eq!(teardown.coverage_ratio, Some(0.0));
    assert_eq!(
        teardown.gpu_util_pct, None,
        "unobserved teardown phase must withhold gpu_util_pct instead of emitting 0.0% from boundary sample"
    );
    assert_eq!(teardown.peak_gpu_memory_mib, None);
    assert!(report.conservation.conserved_within_tolerance);

    // Even without coverage.jsonl, a teardown phase with only a boundary
    // sample at its start timestamp (no interior samples or covered pairs)
    // must withhold gpu_util_pct.
    let no_cov_report = integrate_phase_telemetry(&PhaseIntegrationInput {
        source: PhaseSourceKind::Declared,
        candidates: &cands,
        expect_idle_gpu_union: &[],
        allocation: (Some(base), Some(base + 24)),
        sampler_interval_seconds: 5,
        gpu_rows: &rows,
        cpu_rows: &[],
        coverage_events: &[],
        meta: None,
        run_summary: None,
    });
    let teardown_no_cov = no_cov_report
        .phases
        .iter()
        .find(|p| p.name == "teardown")
        .unwrap();
    assert!(teardown_no_cov.unobserved);
    assert_eq!(teardown_no_cov.gpu_util_pct, None);
}

#[test]
fn reconstruct_phase_strip_preseeds_upcoming_event_phases_filters_attempts_and_matches_live() {
    let mk_ev = |seq: u64,
                 ts_unix: u64,
                 attempt: u32,
                 kind: &str,
                 phase: &str,
                 track: Option<&str>,
                 warn_after: Option<u64>| JobEvent {
        seq,
        ts_unix,
        attempt,
        kind: kind.to_string(),
        service: None,
        log_offset: None,
        exit_code: None,
        signal: None,
        stop_reason: None,
        job_status: None,
        node: None,
        phase: Some(phase.to_string()),
        track: track.map(str::to_string),
        phase_iteration: None,
        not_before_unix: None,
        trigger_type: None,
        elapsed_seconds: None,
        warn_after_seconds: warn_after,
        min_seconds: None,
        request_id: None,
        restart_count: None,
        failure_restart_count: None,
        backoff_seconds: None,
        backoff_until_unix: None,
        is_resume: None,
    };

    let events = vec![
        // Prior attempt 0 phase should be excluded when filtering to attempt 1.
        mk_ev(1, 900, 0, "phase.entered", "stale_attempt", None, None),
        mk_ev(2, 1000, 1, "phase.entered", "load", None, Some(15)),
        mk_ev(3, 1020, 1, "phase.entered", "train", None, Some(60)),
        mk_ev(4, 1025, 1, "phase.entered", "ckpt", Some("io"), None),
        mk_ev(5, 1040, 1, "phase.exited", "ckpt", Some("io"), None),
        mk_ev(6, 1050, 1, "phase.exited", "train", None, None),
    ];

    // At cursor 1010 (attempt 1): `load` is Active, upcoming `train` is Pending,
    // and attempt 0's `stale_attempt` is absent.
    let early =
        reconstruct_phase_strip(&[], &events, Some(1), 1010, false).expect("strip at cursor 1010");
    assert!(
        early.main_phases.iter().all(|p| p.name != "stale_attempt"),
        "attempt filter must exclude earlier attempt phases"
    );
    assert_eq!(early.main_phases.len(), 2);
    assert_eq!(early.main_phases[0].name, "load");
    assert_eq!(early.main_phases[0].state, LivePhaseStripItemState::Active);
    assert_eq!(early.main_phases[0].elapsed_seconds, Some(10));
    assert_eq!(early.main_phases[1].name, "train");
    assert_eq!(early.main_phases[1].state, LivePhaseStripItemState::Pending);
    assert_eq!(early.main_phases[1].elapsed_seconds, None);
    assert!(early.active_overlays.is_empty());

    // At cursor 1030: `load` completed with overrun (20s >= 15s), `train` is Active,
    // and non-main overlay `ckpt` is active on track `io`.
    let mid =
        reconstruct_phase_strip(&[], &events, Some(1), 1030, false).expect("strip at cursor 1030");
    assert_eq!(
        mid.main_phases[0].state,
        LivePhaseStripItemState::CompletedOverrun
    );
    assert_eq!(mid.main_phases[0].elapsed_seconds, Some(20));
    assert_eq!(mid.main_phases[1].state, LivePhaseStripItemState::Active);
    assert_eq!(mid.main_phases[1].elapsed_seconds, Some(10));
    assert_eq!(mid.active_overlays.len(), 1);
    assert_eq!(mid.active_overlays[0].track, "io");
    assert_eq!(mid.active_overlays[0].name, "ckpt");
    assert_eq!(mid.active_overlays[0].elapsed_seconds, 5);

    // At terminal end (1050), replay strip matches live timeline reconstruction identically.
    let att1_events: Vec<JobEvent> = events
        .iter()
        .filter(|ev| ev.attempt == 1)
        .cloned()
        .collect();
    let terminal_replay =
        reconstruct_phase_strip(&[], &events, Some(1), 1050, true).expect("terminal replay strip");
    let timeline = reconstruct_declared_timeline(&[], &att1_events, 1050, true);
    let (live_strip, _) = live_phase_strip_and_signals_from_timeline(&timeline, 1050);
    assert_eq!(terminal_replay, live_strip);
}
