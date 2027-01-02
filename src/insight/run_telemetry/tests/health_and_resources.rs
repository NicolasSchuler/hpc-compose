use super::*;

#[test]
fn derive_run_health_covers_every_verdict_class() {
    // Active / running job.
    let active = derive_run_health(&RunHealthInput {
        scheduler_state: "RUNNING",
        terminal: false,
        failed: false,
        ..Default::default()
    });
    assert_eq!(active.tone, RunHealthTone::Progressing);
    assert_eq!(active.glyph, "◐");
    assert!(!active.show_warning_banner);

    // Failed job with failure detail.
    let failed = derive_run_health(&RunHealthInput {
        scheduler_state: "FAILED",
        terminal: true,
        failed: true,
        failure_detail: Some("client exit 1".to_string()),
        ..Default::default()
    });
    assert_eq!(failed.tone, RunHealthTone::Failed);
    assert_eq!(failed.glyph, "✗");
    assert_eq!(failed.short_reason, "FAILED · client exit 1");
    assert!(!failed.show_warning_banner);

    // Completed job whose GPU was never used -> Warning (never green).
    let wasted = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        telemetry_uptime_pct: Some(100.0),
        allocation_evidence: Some(AllocationEvidence::Complete),
        major_gpu_waste_reason: Some("GPU never used".to_string()),
        ..Default::default()
    });
    assert_eq!(wasted.tone, RunHealthTone::Warning);
    assert_eq!(wasted.glyph, "▲");
    assert_eq!(wasted.short_reason, "COMPLETED · GPU never used");
    assert!(wasted.show_warning_banner);

    // Completed job with explicit waste flag and no custom reason string.
    let wasted_flag = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        telemetry_uptime_pct: Some(100.0),
        allocation_evidence: Some(AllocationEvidence::Complete),
        has_major_waste_finding: true,
        ..Default::default()
    });
    assert_eq!(wasted_flag.tone, RunHealthTone::Warning);
    assert_eq!(wasted_flag.glyph, "▲");
    assert!(wasted_flag.show_warning_banner);

    // Completed job with metrics enabled and 0% / None telemetry -> not measured.
    let unmeasured = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        telemetry_uptime_pct: Some(0.0),
        ..Default::default()
    });
    assert_eq!(unmeasured.tone, RunHealthTone::Warning);
    assert_eq!(unmeasured.glyph, "▲");
    assert_eq!(unmeasured.short_reason, "COMPLETED · not measured");
    assert!(unmeasured.show_warning_banner);

    // Completed job with metrics disabled -> healthy, no warning.
    let metrics_off = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: false,
        telemetry_uptime_pct: None,
        ..Default::default()
    });
    assert_eq!(metrics_off.tone, RunHealthTone::Healthy);
    assert_eq!(metrics_off.glyph, "✓");
    assert_eq!(metrics_off.short_reason, "COMPLETED");
    assert!(!metrics_off.show_warning_banner);

    // Completed job with uptime < 95% -> Warning.
    let low_uptime = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        telemetry_uptime_pct: Some(71.0),
        allocation_evidence: Some(AllocationEvidence::LowerBound),
        ..Default::default()
    });
    assert_eq!(low_uptime.tone, RunHealthTone::Warning);
    assert_eq!(low_uptime.glyph, "▲");
    assert_eq!(low_uptime.short_reason, "COMPLETED · partly measured (71%)");
    assert!(low_uptime.show_warning_banner);

    // Completed job with PartialNodeScope even at 98% uptime -> Warning.
    let partial_scope = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        telemetry_uptime_pct: Some(98.0),
        allocation_evidence: Some(AllocationEvidence::PartialNodeScope),
        ..Default::default()
    });
    assert_eq!(partial_scope.tone, RunHealthTone::Warning);
    assert_eq!(partial_scope.glyph, "▲");
    assert_eq!(
        partial_scope.short_reason,
        "COMPLETED · partly measured (98%)"
    );
    assert!(partial_scope.show_warning_banner);

    // Complete run with small unobserved tail and >= 95% uptime -> Healthy, no amber banner.
    let healthy_tail = derive_run_health(&RunHealthInput {
        scheduler_state: "COMPLETED",
        terminal: true,
        metrics_enabled: true,
        telemetry_uptime_pct: Some(98.5),
        allocation_evidence: Some(AllocationEvidence::Complete),
        unobserved_seconds: Some(4.0),
        ..Default::default()
    });
    assert_eq!(healthy_tail.tone, RunHealthTone::Healthy);
    assert_eq!(healthy_tail.glyph, "✓");
    assert_eq!(healthy_tail.short_reason, "COMPLETED");
    assert!(!healthy_tail.show_warning_banner);
    assert!(!healthy_tail.evidence_label.contains("exact"));
}

#[test]
fn sampling_adequacy_flags_coarse_short_and_bursty_runs_and_never_calls_totals_exact() {
    let mk_tick = |idx: u64, interval: u64, util: f64| AlignedTick {
        bucket: None,
        ts_unix: T0 + idx * interval,
        rel_s: (idx * interval) as f64,
        gpu_util_mean_pct: Some(util),
        gpu_util_min_pct: Some(util),
        gpu_util_max_pct: Some(util),
        vram_used_mib: Some(4096.0),
        gpu_power_total_w: Some(200.0),
        cpu_util_mean_pct: None,
    };
    let mk_sampling = |sample_count: usize, interval_seconds: u64| SamplingSummary {
        nominal_dt_s: interval_seconds,
        median_dt_s: interval_seconds as f64,
        max_dt_s: interval_seconds as f64,
        nyquist_period_s: (interval_seconds * 2) as f64,
        largest_gap_s: 0.0,
        telemetry_uptime_pct: Some(100.0),
        sample_count,
        observed_nodes: 1,
    };

    // Shared undersampling helper boundaries (`MIN_COMPARABLE_SAMPLE_COUNT = 11`,
    // `MAX_COMPARABLE_INTERVAL_TO_WALL_RATIO = 0.15`).
    assert!(is_undersampled_for_energy(10, 5, Some(500)));
    assert!(!is_undersampled_for_energy(11, 5, Some(500)));
    assert!(is_undersampled_for_energy(20, 15, Some(100)));
    assert!(!is_undersampled_for_energy(27, 5, Some(135)));
    assert!(is_undersampled_for_energy(6, 30, Some(132)));

    // Short coarse run (5 samples at 5s over 25s -> interval/wall = 20% >= 15%).
    let short_ticks: Vec<AlignedTick> = (0..5).map(|i| mk_tick(i, 5, 80.0)).collect();
    let short = assess_sampling_adequacy(
        &short_ticks,
        &mk_sampling(5, 5),
        Some(25),
        Some(AllocationEvidence::Complete),
    );
    assert_eq!(short.tier, SamplingAdequacyTier::Coarse);
    assert!(short.too_few_samples);
    assert!(!short.rapid_burst_aliasing);
    assert!(short.warning.is_some());
    assert_eq!(short.totals_quality_label, "complete (no gaps)");
    assert!(!short.totals_quality_label.contains("exact"));

    // 30s 6-sample run (e.g., fidelity-*-30s) has too_few_samples = true.
    let thirty_s_ticks: Vec<AlignedTick> = (0..6).map(|i| mk_tick(i, 30, 50.0)).collect();
    let thirty_s = assess_sampling_adequacy(
        &thirty_s_ticks,
        &mk_sampling(6, 30),
        Some(132),
        Some(AllocationEvidence::Complete),
    );
    assert_eq!(thirty_s.tier, SamplingAdequacyTier::Coarse);
    assert!(thirty_s.too_few_samples);
    assert!(!thirty_s.rapid_burst_aliasing);

    // Bursty 5s 27-sample run has too_few_samples = false, rapid_burst_aliasing = true.
    let burst_ticks: Vec<AlignedTick> = (0..27)
        .map(|i| mk_tick(i, 5, if i % 2 == 0 { 95.0 } else { 5.0 }))
        .collect();
    let bursty = assess_sampling_adequacy(
        &burst_ticks,
        &mk_sampling(27, 5),
        Some(135),
        Some(AllocationEvidence::Complete),
    );
    assert_eq!(bursty.tier, SamplingAdequacyTier::Coarse);
    assert!(!bursty.too_few_samples);
    assert!(bursty.rapid_burst_aliasing);
    assert!(bursty.rapid_swing_reversals >= 6);
    assert!(
        bursty
            .warning
            .as_deref()
            .is_some_and(|w| w.contains("reversals") && w.contains("alias")),
        "unexpected bursty warning: {:?}",
        bursty.warning
    );

    // Dense smooth run -> Good, no warning, non-"exact" totals label.
    let smooth_ticks: Vec<AlignedTick> = (0..60).map(|i| mk_tick(i, 1, 85.0)).collect();
    let good = assess_sampling_adequacy(
        &smooth_ticks,
        &mk_sampling(60, 1),
        Some(60),
        Some(AllocationEvidence::Complete),
    );
    assert_eq!(good.tier, SamplingAdequacyTier::Good);
    assert!(!good.too_few_samples);
    assert!(!good.rapid_burst_aliasing);
    assert_eq!(good.warning, None);
    assert_eq!(good.totals_quality_label, "complete (no gaps)");

    // 0-sample run -> Insufficient.
    let empty = assess_sampling_adequacy(
        &[],
        &mk_sampling(0, 5),
        Some(60),
        Some(AllocationEvidence::LowerBound),
    );
    assert_eq!(empty.tier, SamplingAdequacyTier::Insufficient);
    assert!(empty.too_few_samples);
    assert!(!empty.rapid_burst_aliasing);
    assert!(empty.warning.is_some());
    assert_eq!(empty.totals_quality_label, "lower bounds");

    let partial = assess_sampling_adequacy(
        &smooth_ticks,
        &mk_sampling(60, 1),
        Some(60),
        Some(AllocationEvidence::PartialNodeScope),
    );
    assert_eq!(partial.totals_quality_label, "partial node coverage");
}

#[test]
fn peak_vram_uses_single_rounding_and_percentiles_match_time_weighted_summary() {
    // 21042 MiB / 1024 = 20.548828... GiB -> single rounding to 1 decimal
    // MUST yield "20.5", NOT "20.6" (which old round2(20.55) -> {:.1} produced).
    assert_eq!(format_mib_as_gib(21042.0, 1), "20.5");
    let single_tick = vec![AlignedTick {
        bucket: None,
        ts_unix: T0,
        rel_s: 0.0,
        gpu_util_mean_pct: Some(50.0),
        gpu_util_min_pct: Some(50.0),
        gpu_util_max_pct: Some(50.0),
        vram_used_mib: Some(21042.0),
        gpu_power_total_w: Some(200.0),
        cpu_util_mean_pct: None,
    }];
    let pcts = build_metric_percentiles(&single_tick, &BTreeMap::new(), Some(5));
    assert_eq!(pcts.vram_used_peak_mib, Some(21042.0));
    assert_eq!(format!("{:.1}", pcts.vram_used_peak_gib.unwrap()), "20.5");

    // Irregular-cadence GPU series: long 20s stretches at 20% and one brief
    // 1s spike at 99%. Time-weighted p95 in `run_telemetry` must match
    // `RunTelemetrySummary::gpu_util_pct.p95`.
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let record = write_run_with_an_outage_and_a_missed_stretch(&root, "4247");
    let job_dir = root.join(".hpc-compose/4247");
    let metrics_dir = job_dir.join("metrics");
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": T0 + 61,
        "backend": "slurm",
        "job_status": "completed",
        "lifecycle": "terminal",
        "job_started_at": T0,
        "job_finished_at": T0 + 61,
        "services": [{
            "service_name": "app",
            "started_at": T0,
            "finished_at": T0 + 61,
            "completed_successfully": true,
            "last_exit_code": 0
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "sampler_protocol": 1,
            "interval_seconds": 20,
            "collectors": [{
                "name": "gpu",
                "enabled": true,
                "available": true,
                "coverage": {
                    "scope": "allocation",
                    "expected_nodes": 1,
                    "observed_nodes": 1,
                    "degraded": false,
                    "notes": []
                }
            }]
        })
        .to_string(),
    )
    .unwrap();
    let samples = [(0_u64, 20), (20, 20), (40, 20), (60, 99), (61, 20)];
    let mut gpu_lines = String::new();
    let mut cov_lines = String::new();
    for (offset, util) in samples {
        gpu_lines.push_str(&format!(
            "{{\"sampled_at\":\"{}\",\"node\":\"node-01\",\"index\":\"0\",\"uuid\":\"gpu-01\",\
             \"utilization_gpu\":\"{util}\",\"memory_used_mib\":\"21042\",\"memory_total_mib\":\"81920\",\
             \"power_draw_w\":\"200.0\",\"power_limit_w\":\"400.0\"}}\n",
            iso(offset)
        ));
        cov_lines.push_str(&format!(
            "{{\"sampled_at\":\"{}\",\"ts\":{},\"collector\":\"gpu\",\"scope\":\"allocation\",\
             \"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
            iso(offset),
            T0 + offset
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), gpu_lines).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), cov_lines).unwrap();

    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    let summary_p95 = loaded
        .snapshot
        .summary
        .as_ref()
        .and_then(|s| s.gpu_util_pct.as_ref())
        .and_then(|d| d.p95)
        .expect("summary gpu p95");
    let rt_p95 = loaded
        .telemetry
        .percentiles
        .gpu_p95
        .expect("run_telemetry gpu p95");
    assert!(
        (rt_p95 - summary_p95).abs() <= 0.05,
        "run_telemetry time-weighted gpu_p95 ({rt_p95}) must match summary ({summary_p95})"
    );
    assert_eq!(
        format!(
            "{:.1}",
            loaded.telemetry.percentiles.vram_used_peak_gib.unwrap()
        ),
        "20.5"
    );
}

#[test]
fn cpu_breakdown_distinguishes_node_wide_proc_stat_from_slurm_job_cpu() {
    assert_eq!(node_cpu_label(Some(32)), "node CPU (all 32 cores)");
    assert_eq!(node_cpu_label(None), "node CPU");

    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, "4248");
    record.config_snapshot_yaml = Some(
        "name: cpu-breakdown\nslurm:\n  cpus_per_task: 4\nservices:\n  app:\n    image: busybox\n"
            .to_string(),
    );
    let job_dir = root.join(".hpc-compose/4248");
    let metrics_dir = job_dir.join("metrics");
    let state = serde_json::json!({
        "state_schema_version": 1,
        "revision": 2,
        "updated_at_unix": T0 + 20,
        "backend": "slurm",
        "job_status": "completed",
        "lifecycle": "terminal",
        "job_started_at": T0,
        "job_finished_at": T0 + 20,
        "services": [{
            "service_name": "app",
            "started_at": T0,
            "finished_at": T0 + 20,
            "completed_successfully": true,
            "last_exit_code": 0
        }]
    });
    fs::write(job_dir.join("state.json"), state.to_string()).unwrap();
    fs::write(metrics_dir.join("gpu.jsonl"), "").unwrap();
    fs::write(
        metrics_dir.join("cpu.jsonl"),
        format!(
            "{{\"sampled_at\":\"{}\",\"node\":\"node-01\",\"cpu_util_pct\":6.25,\"core_count\":32}}\n\
             {{\"sampled_at\":\"{}\",\"node\":\"node-01\",\"cpu_util_pct\":6.25,\"core_count\":32}}\n",
            iso(0),
            iso(20)
        ),
    )
    .unwrap();
    fs::write(
        metrics_dir.join("slurm.jsonl"),
        format!(
            "{{\"sampled_at\":\"{}\",\"step_id\":\"4248.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:00\",\"alloc_tres\":\"cpu=4,mem=8G\"}}\n\
             {{\"sampled_at\":\"{}\",\"step_id\":\"4248.0\",\"ntasks\":\"1\",\"ave_cpu\":\"00:00:40\",\"alloc_tres\":\"cpu=4,mem=8G\"}}\n",
            iso(0),
            iso(20)
        ),
    )
    .unwrap();
    fs::write(
        metrics_dir.join("coverage.jsonl"),
        format!(
            "{{\"sampled_at\":\"{}\",\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n\
             {{\"sampled_at\":\"{}\",\"ts\":{},\"collector\":\"cpu\",\"scope\":\"allocation\",\"expected_nodes\":1,\"observed_nodes\":1,\"degraded\":false}}\n",
            iso(0),
            T0,
            iso(20),
            T0 + 20
        ),
    )
    .unwrap();
    fs::write(
        metrics_dir.join("meta.json"),
        serde_json::json!({
            "sampler_protocol": 1,
            "interval_seconds": 20,
            "collectors": [
                {
                    "name": "gpu",
                    "enabled": true,
                    "available": false,
                    "coverage": {
                        "scope": "unknown",
                        "expected_nodes": 1,
                        "observed_nodes": 0,
                        "degraded": true,
                        "notes": []
                    }
                },
                {
                    "name": "cpu",
                    "enabled": true,
                    "available": true,
                    "coverage": {
                        "scope": "allocation",
                        "expected_nodes": 1,
                        "observed_nodes": 1,
                        "degraded": false,
                        "notes": []
                    }
                }
            ]
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        job_dir.join("host.json"),
        serde_json::json!({
            "schema_version": 1,
            "gpus": []
        })
        .to_string(),
    )
    .unwrap();

    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    // Node-wide `/proc/stat` CPU vs job-level Slurm step CPU.
    assert_eq!(loaded.cpu_breakdown.node_core_count, Some(32));
    assert_eq!(
        loaded.cpu_breakdown.node_cpu_label,
        "node CPU (all 32 cores)"
    );
    assert_eq!(loaded.cpu_breakdown.requested_cpus, Some(4));
    assert_eq!(loaded.cpu_breakdown.job_busy_cores, Some(2.0));
    assert_eq!(loaded.cpu_breakdown.job_cpu_util_pct, Some(50.0));
    // CPU-only job must not be marked degraded due to missing GPU collector.
    assert!(loaded.cpu_only_job);
    assert_eq!(loaded.totals_evidence().0, AllocationEvidence::Complete);
    let health = loaded.run_health(None);
    assert_eq!(health.tone, RunHealthTone::Healthy);
    assert_eq!(health.glyph, "✓");
    assert!(!health.show_warning_banner);
}

#[test]
fn multinode_staggered_timestamps_use_min_per_node_count_and_wall_override_drives_adequacy() {
    // 4 nodes × 8 staggered timestamps = 32 global distinct timestamps,
    // but each node only recorded 8 samples (< 11 -> Coarse / too_few_samples).
    let mut gpu_rows = Vec::new();
    for node_idx in 0..4_u64 {
        for tick in 0..8_u64 {
            gpu_rows.push(gpu_row(
                &iso(tick * 30 + node_idx),
                &format!("gpu-{node_idx:02}"),
                &format!("GPU-{node_idx}"),
                "80",
            ));
        }
    }
    let derived = derive_run_telemetry(&RunTelemetryInput {
        gpu_rows: &gpu_rows,
        cpu_rows: &[],
        coverage_events: &[],
        t0_unix: T0,
        t_end_unix: T0 + 213,
        interval_seconds: 30,
        sampler_interval_seconds: Some(30),
        coverage_ratio: Some(1.0),
        declared_idle_gpu_windows: &[],
    });
    assert_eq!(derived.sampling.observed_nodes, 4);
    assert_eq!(derived.sampling.sample_count, 8);
    let adequacy = assess_sampling_adequacy(
        &derived.ticks,
        &derived.sampling,
        Some(213),
        Some(AllocationEvidence::Complete),
    );
    assert_eq!(adequacy.tier, SamplingAdequacyTier::Coarse);
    assert!(adequacy.too_few_samples);
    assert_eq!(adequacy.sample_count, 8);

    // Live-mode authoritative wall_seconds override: 15 samples every 30s
    // has sample_count >= 11, so without wall_seconds it would look Good,
    // whereas overriding wall_seconds to Some(180) (30/180 >= 0.15) flags Coarse.
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    let job_id = "88401";
    let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, job_id);
    record.config_snapshot_yaml =
        Some("name: live-override\nservices:\n  app:\n    image: app:1\n".into());
    let job_dir = root.join(".hpc-compose").join(job_id);
    let metrics_dir = job_dir.join("metrics");
    let mut live_gpu = String::new();
    for tick in 0..15_u64 {
        let total = 20 + tick * 30;
        let at = format!("2025-12-07T09:{:02}:{:02}Z", 33 + total / 60, total % 60);
        live_gpu.push_str(&format!(
            "{{\"sampled_at\":\"{at}\",\"node\":\"gpu-00\",\"index\":\"0\",\"uuid\":\"GPU-0\",\"utilization_gpu\":\"75\",\"memory_used_mib\":\"4096\",\"memory_total_mib\":\"24564\",\"power_draw_w\":\"200.0\",\"power_limit_w\":\"450.0\"}}\n"
        ));
    }
    fs::write(metrics_dir.join("gpu.jsonl"), live_gpu).unwrap();
    fs::write(metrics_dir.join("coverage.jsonl"), "").unwrap();
    fs::write(
        metrics_dir.join("meta.json"),
        r#"{"interval_seconds":30,"collectors":[{"name":"gpu","enabled":true,"available":true,"coverage":{"scope":"allocation","expected_nodes":1,"observed_nodes":1,"degraded":false}}]}"#,
    )
    .unwrap();

    let mut loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    // Simulate live snapshot where offline state.json lacked wall_seconds.
    if let Some(summary) = loaded.snapshot.summary.as_mut() {
        summary.wall_seconds = None;
    }
    let without_override = loaded.sampling_adequacy_with_wall_seconds(None);
    assert_eq!(without_override.tier, SamplingAdequacyTier::Good);
    assert!(!without_override.too_few_samples);

    let with_override = loaded.sampling_adequacy_with_wall_seconds(Some(180));
    assert_eq!(with_override.tier, SamplingAdequacyTier::Coarse);
    assert!(with_override.too_few_samples);
    assert_eq!(with_override.wall_seconds, Some(180));
}

#[test]
fn requested_vs_used_metrics_explicitly_off_and_work_end_unix_cover_fallbacks_and_symlinks() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let root = fs::canonicalize(tmp.path()).expect("canon");
    let job_id = "88910";
    let mut record = write_run_with_an_outage_and_a_missed_stretch(&root, job_id);
    record.config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  nodes: 2\n  time: \"01:30:00\"\n  mem: 8G\n  metrics:\n    enabled: false\nservices:\n  app:\n    image: busybox\n"
            .to_string(),
    );
    let metrics_dir = root.join(".hpc-compose").join(job_id).join("metrics");
    fs::write(
        metrics_dir.join("slurm.jsonl"),
        concat!(
            "{\"sampled_at\":\"2025-12-07T09:33:20Z\",\"step_id\":\"88910.0\",\"ntasks\":\"2\",\"ave_rss\":\"512M\",\"max_rss\":\"768M\"}\n",
            "{\"sampled_at\":\"2025-12-07T09:33:20.000Z\",\"step_id\":\"88910.1\",\"ntasks\":\"1\",\"ave_rss\":\"256M\",\"max_rss\":\"512M\"}\n"
        ),
    )
    .unwrap();

    let loaded = load_run_telemetry(&record, Some(&root)).unwrap();
    assert!(metrics_explicitly_off(&loaded.snapshot));

    // Explicit boolean shorthand `slurm.metrics: false` also returns true.
    let mut bool_off = loaded.snapshot.clone();
    bool_off.record.as_mut().unwrap().config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  metrics: false\nservices:\n  app:\n    image: busybox\n"
            .to_string(),
    );
    assert!(metrics_explicitly_off(&bool_off));

    let mut enabled_snap = loaded.snapshot.clone();
    enabled_snap.record.as_mut().unwrap().config_snapshot_yaml = Some(
        "version: \"2\"\nslurm:\n  metrics:\n    enabled: true\nservices:\n  app:\n    image: busybox\n"
            .to_string(),
    );
    assert!(!metrics_explicitly_off(&enabled_snap));

    // `LoadedRunTelemetry::requested_vs_used` uses in-memory slurm rows without disk re-reads,
    // and matches `derive_requested_vs_used` scanning `slurm.jsonl` boundedly.
    let from_loaded = loaded.requested_vs_used(true, None);
    let from_disk = derive_requested_vs_used(
        &loaded.snapshot,
        &RequestedVsUsedOptions {
            gpu_covers_allocation: true,
            cpu_only_job: false,
            expected_nodes: Some(2),
            archive_boundary: Some(&root),
            window: None,
            scan_slurm_jsonl: true,
            preloaded_slurm_peak: None,
        },
    );
    assert_eq!(from_loaded, from_disk);
    assert_eq!(from_loaded.requested_walltime_seconds, Some(5_400));
    // 8 GiB/node × 2 nodes = 16384 MiB.
    assert_eq!(from_loaded.requested_memory_mib, Some(16_384));
    // 1024 MiB (512M × 2) + 512 MiB = 1536 MiB across 2 concurrent steps.
    assert_eq!(from_loaded.peak_rss_mib, Some(1_536));
    assert_eq!(from_loaded.peak_rss_step_count, Some(2));

    // Clearing `metrics_dir` skips disk `slurm.jsonl` scans even while `record` is populated,
    // falling back to `snapshot.steps`; snapshot-only mode (`scan_slurm_jsonl: false`) takes
    // `max(accounting, steps)`.
    let mut no_dir = loaded.snapshot.clone();
    no_dir.metrics_dir = None;
    no_dir.accounting = None;
    no_dir.steps = vec![crate::job::StepStats {
        step_id: "88910.0".to_string(),
        ntasks: "2".to_string(),
        ave_cpu: "00:00:10".to_string(),
        ave_rss: "256M".to_string(),
        max_rss: "100M".to_string(),
        alloc_tres: String::new(),
        tres_usage_in_ave: String::new(),
        gpu_count: None,
        gpu_util: None,
        gpu_mem: None,
        alloc_tres_map: BTreeMap::new(),
        usage_tres_in_ave_map: BTreeMap::new(),
    }];
    let from_steps = derive_requested_vs_used(
        &no_dir,
        &RequestedVsUsedOptions {
            gpu_covers_allocation: true,
            cpu_only_job: false,
            expected_nodes: Some(2),
            archive_boundary: Some(&root),
            window: None,
            scan_slurm_jsonl: true,
            preloaded_slurm_peak: None,
        },
    );
    assert_eq!(from_steps.peak_rss_mib, Some(512));
    assert_eq!(from_steps.peak_rss_step_count, Some(1));

    no_dir.accounting = Some(crate::job::AccountingSnapshot {
        available: true,
        reason: None,
        source: "sacct".to_string(),
        summary: Some(crate::job::AccountingSummary {
            allocated_cpu_hours: None,
            total_cpu_hours: None,
            allocated_gpu_hours: None,
            allocated_memory_byte_seconds: None,
            max_rss_bytes: Some(128 * 1024 * 1024),
            memory_basis: "max_rss".to_string(),
        }),
        rows: Vec::new(),
    });
    let snapshot_only = derive_requested_vs_used(
        &no_dir,
        &RequestedVsUsedOptions {
            gpu_covers_allocation: true,
            cpu_only_job: false,
            expected_nodes: Some(2),
            archive_boundary: Some(&root),
            window: None,
            scan_slurm_jsonl: false,
            preloaded_slurm_peak: None,
        },
    );
    assert_eq!(snapshot_only.peak_rss_mib, Some(512));
    assert_eq!(snapshot_only.peak_rss_step_count, Some(1));

    // `work_end_unix` prioritizes phase teardown -> active_run -> state non-stopped -> job_finished_at,
    // honoring `snapshot.metrics_dir` even when `snapshot.record` is present.
    let mut synth = loaded.snapshot.clone();
    synth.phases = None;
    let state_path = root.join(".hpc-compose").join(job_id).join("state.json");
    fs::write(
        &state_path,
        r#"{"job_status":"COMPLETED","job_finished_at":3000,"services":[{"service_name":"worker","finished_at":2900},{"service_name":"sidecar","finished_at":2950,"stop_reason":"teardown"}]}"#,
    )
    .unwrap();
    assert_eq!(work_end_unix(&synth, None, Some(&root)), Some(2900));

    // Symlinked `state.json` adjacent to `metrics_dir` is rejected cleanly without falling back.
    #[cfg(unix)]
    {
        let target = root.join("real-state.json");
        fs::rename(&state_path, &target).unwrap();
        std::os::unix::fs::symlink(&target, &state_path).unwrap();
        assert_eq!(work_end_unix(&synth, None, Some(&root)), None);
    }
}
