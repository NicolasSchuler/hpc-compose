use super::*;

#[test]
fn prebucketing_triggers_deterministically_above_threshold() {
    // Two samples 30 s apart at a 5 s interval: one explicit gap marker,
    // no pre-bucketing.
    let small = vec![
        gpu_row(&iso(0), "node-01", "gpu-01", "80"),
        gpu_row(&iso(30), "node-01", "gpu-01", "90"),
    ];
    let aligned = build_aligned_ticks(&small, &[], &[], T0, 5, Some(5));
    assert!(!aligned.prebucketed);
    assert_eq!(aligned.raw_tick_count, 2);
    assert_eq!(aligned.ticks.len(), 3);
    assert!(aligned.ticks[1].gpu_util_mean_pct.is_none());
    assert!(aligned.ticks[1].gpu_power_total_w.is_none());

    // One sample per second for longer than the threshold: the series is
    // bucketed, and the detectors run with the bucket spacing.
    let count = PREBUCKET_TICK_THRESHOLD as u64 + 50;
    let long: Vec<GpuDeviceSampleRow> = (0..count)
        .map(|second| {
            let at = format!(
                "2025-12-07T{:02}:{:02}:{:02}Z",
                second / 3600,
                second / 60 % 60,
                second % 60
            );
            gpu_row(&at, "node-01", "gpu-01", "50")
        })
        .collect();
    let first_unix = parse_rfc3339_utc_unix("2025-12-07T00:00:00Z").unwrap();
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        t0_unix: first_unix,
        ..input(&long, first_unix + count - 1, 1)
    });
    assert!(telemetry.prebucketed);
    assert_eq!(telemetry.raw_tick_count, count as usize);
    let stride = count as usize / PREBUCKET_TARGET_BUCKETS;
    assert_eq!(telemetry.ticks.len(), (count as usize).div_ceil(stride));
    assert_eq!(telemetry.pattern_interval_seconds, stride as u64);
    assert_eq!(telemetry.ticks[0].gpu_util_mean_pct, Some(50.0));
    // The sampling summary still describes the raw samples.
    assert_eq!(telemetry.sampling.sample_count, count as usize);
    assert_eq!(telemetry.sampling.median_dt_s, 1.0);
}

#[test]
fn gpu_only_outage_preserves_cpu_continuity_while_bridged_outage_inserts_gap() {
    // Case 1: GPU-only outage at +10s..+20s while CPU keeps sampling every 5s.
    let gpu_rows: Vec<GpuDeviceSampleRow> = [(0, 80), (5, 85), (25, 90)]
        .into_iter()
        .map(|(offset, util)| gpu_row(&iso(offset), "node-01", "gpu-01", &util.to_string()))
        .collect();
    let cpu_rows: Vec<CpuSampleRow> = (0..=25_u64)
        .step_by(5)
        .map(|offset| {
            serde_json::from_value(serde_json::json!({
                "sampled_at": iso(offset),
                "node": "node-01",
                "cpu_util_pct": 45.0
            }))
            .unwrap()
        })
        .collect();
    let cov = vec![coverage_window(10.0, 25.0, 0.0)];
    let aligned = build_aligned_ticks(&gpu_rows, &cpu_rows, &cov, T0, 5, Some(5));
    assert!(!aligned.prebucketed);
    let ticks = aligned.ticks;
    assert_eq!(ticks.len(), 6, "no synthetic null ticks should chop 5s CPU");
    assert!(ticks.iter().all(|t| t.cpu_util_mean_pct == Some(45.0)));
    assert!(ticks[2].gpu_util_mean_pct.is_none());
    assert!(ticks[3].gpu_util_mean_pct.is_none());
    assert!(ticks[4].gpu_util_mean_pct.is_none());
    let reduced = prebucket_aligned_ticks(&ticks, 6, &cov, 1.0, 2);
    assert_eq!(reduced.len(), 3);
    assert!(reduced.iter().all(|t| t.cpu_util_mean_pct == Some(45.0)));
    assert_eq!(reduced[1].gpu_util_mean_pct, None);
    assert_eq!(reduced[1].bucket.unwrap().start_unix, T0 + 10);
    assert_eq!(reduced[1].bucket.unwrap().end_unix, T0 + 20);

    // Case 2: Sub-threshold outage between two adjacent GPU ticks still inserts a None marker.
    let adj_gpu = vec![
        gpu_row(&iso(0), "node-01", "gpu-01", "80"),
        gpu_row(&iso(5), "node-01", "gpu-01", "85"),
    ];
    let short_cov = vec![coverage_window(1.0, 4.0, 0.0)];
    let adj_ticks = build_aligned_ticks(&adj_gpu, &[], &short_cov, T0, 5, Some(5)).ticks;
    assert_eq!(adj_ticks.len(), 3);
    assert!(adj_ticks[1].gpu_util_mean_pct.is_none());
}

#[test]
fn pattern_inputs_flag_cpu_only_ticks_as_gaps_only_far_from_gpu_samples() {
    let tick = |ts: u64, gpu: Option<f64>, cpu: Option<f64>| AlignedTick {
        bucket: None,
        ts_unix: ts,
        rel_s: ts.saturating_sub(1000) as f64,
        gpu_util_mean_pct: gpu,
        gpu_util_min_pct: gpu,
        gpu_util_max_pct: gpu,
        vram_used_mib: None,
        gpu_power_total_w: None,
        cpu_util_mean_pct: cpu,
    };
    let ticks = vec![
        tick(1000, Some(50.0), Some(10.0)),
        tick(1002, None, Some(10.0)), // CPU off the GPU cadence: dropped
        tick(1005, Some(50.0), None),
        tick(1010, None, Some(10.0)), // GPU outage, one interval after 1005: gap
        tick(1015, None, Some(10.0)), // one interval before 1020: gap
        tick(1017, None, None),       // explicit marker: dropped
        tick(1020, Some(50.0), Some(10.0)),
    ];
    let mut capacity = BTreeMap::new();
    capacity.insert(
        1000,
        FleetCapacity {
            vram_total_mib: Some(81920.0),
            power_limit_w: Some(400.0),
        },
    );
    let devices = vec![DeviceSeries {
        node: "node-01".to_string(),
        device: "gpu-01".to_string(),
        name: "GPU 3".to_string(),
        index: Some(3),
        samples: vec![(1000, 50.0), (1005, 50.0)],
    }];
    let (pattern_ticks, points) = build_pattern_inputs(&ticks, &capacity, &devices, &[], 1000, 5);
    let summary: Vec<(f64, bool)> = pattern_ticks.iter().map(|t| (t.rel_s, t.is_gap)).collect();
    assert_eq!(
        summary,
        [
            (0.0, false),
            (5.0, false),
            (10.0, true),
            (15.0, true),
            (20.0, false)
        ]
    );
    assert_eq!(pattern_ticks[0].vram_total_mib, Some(81920.0));
    assert_eq!(pattern_ticks[1].power_limit_w, None);
    assert!(pattern_ticks.iter().all(|t| !t.partial_coverage));
    assert_eq!(points.len(), 2);
    assert_eq!(points[1].rel_s, 5.0);
    // Every reading carries the key, the display name and the index
    // number of its series.
    assert!(points.iter().all(|point| {
        point.device == "gpu-01" && point.name == "GPU 3" && point.index == Some(3)
    }));

    // CPU-only runs keep every observed tick and never mark gaps.
    let cpu_only = vec![tick(1000, None, Some(5.0)), tick(1005, None, Some(6.0))];
    let (cpu_ticks, _) = build_pattern_inputs(&cpu_only, &BTreeMap::new(), &[], &[], 1000, 5);
    assert_eq!(cpu_ticks.len(), 2);
    assert!(cpu_ticks.iter().all(|t| !t.is_gap));
    assert_eq!(median_tick_spacing(&ticks), Some(3));
    assert_eq!(median_tick_spacing(&ticks[..1]), None);
}

#[test]
fn pattern_inputs_mark_ticks_that_fewer_nodes_reported_than_the_best_covered_windows() {
    let ticks: Vec<AlignedTick> = (0..=25_u64)
        .step_by(5)
        .map(|offset| AlignedTick {
            bucket: None,
            ts_unix: T0 + offset,
            rel_s: offset as f64,
            gpu_util_mean_pct: Some(50.0),
            gpu_util_min_pct: Some(50.0),
            gpu_util_max_pct: Some(50.0),
            vram_used_mib: Some(1024.0),
            gpu_power_total_w: Some(100.0),
            cpu_util_mean_pct: None,
        })
        .collect();
    let flags = |windows: &[CoverageWindow]| -> Vec<bool> {
        build_pattern_inputs(&ticks, &BTreeMap::new(), &[], windows, T0, 5)
            .0
            .iter()
            .map(|tick| tick.partial_coverage)
            .collect()
    };

    // One of two nodes stops reporting from +10 s to +20 s.
    let dip = [
        coverage_window(0.0, 10.0, 1.0),
        coverage_window(10.0, 20.0, 0.5),
        coverage_window(20.0, 25.0, 1.0),
    ];
    assert_eq!(flags(&dip), [false, false, true, true, false, false]);

    // A recorded outage is no partial coverage, and neither is a run
    // observed on the same share of its nodes throughout.
    let outage = [
        coverage_window(0.0, 10.0, 1.0),
        coverage_window(10.0, 20.0, 0.0),
        coverage_window(20.0, 25.0, 1.0),
    ];
    assert_eq!(flags(&outage), [false; 6]);
    assert_eq!(flags(&[coverage_window(0.0, 25.0, 0.5)]), [false; 6]);
    assert_eq!(flags(&[]), [false; 6]);

    // Never fully observed, with a dip below the usual share.
    let never_full = [
        coverage_window(0.0, 15.0, 0.6667),
        coverage_window(15.0, 25.0, 0.3333),
    ];
    assert_eq!(flags(&never_full), [false, false, false, true, true, true]);
}

#[test]
fn one_node_dropping_out_does_not_hide_growing_gpu_memory() {
    // Two nodes, 60 ticks; each GPU leaks 25 MiB per tick. From +125 s
    // to +150 s only node-01 reports.
    let dip = |index: u64| (25..=30).contains(&index);
    let mut gpu_rows = Vec::new();
    let mut coverage_events: Vec<CoverageEvent> = Vec::new();
    for index in 0..60_u64 {
        let at = iso(index * 5);
        for node in ["node-01", "node-02"] {
            if node == "node-02" && dip(index) {
                continue;
            }
            let mut row = gpu_row(&at, node, "gpu-0", "90");
            row.memory_used_mib = Some((10_000 + 25 * index).to_string());
            gpu_rows.push(row);
        }
        coverage_events.push(
            serde_json::from_value(serde_json::json!({
                "ts": T0 + index * 5,
                "collector": "gpu",
                "scope": "allocation",
                "expected_nodes": 2,
                "observed_nodes": if dip(index) { 1 } else { 2 },
                "degraded": dip(index)
            }))
            .unwrap(),
        );
    }
    let run = |coverage_events: &[CoverageEvent]| {
        derive_run_telemetry(&RunTelemetryInput {
            coverage_events,
            ..input(&gpu_rows, T0 + 295, 5)
        })
    };

    let telemetry = run(&coverage_events);
    let growth = telemetry
        .findings
        .iter()
        .find(|finding| finding.id == "vram_growth")
        .expect("growth reported from the fully observed ticks");
    assert!(
        growth
            .evidence
            .contains(&("growth".to_string(), "19.5 → 22.4 GiB".to_string())),
        "{:?}",
        growth.evidence
    );

    // Without coverage events nothing says the dip is a missing node, and
    // the halved sums hide the leak.
    let unmarked = run(&[]);
    assert!(unmarked.findings.iter().all(|f| f.id != "vram_growth"));
}

#[test]
fn mig_capacity_and_device_series_skip_covered_parents() {
    let at = iso(0);
    let mut parent = gpu_row(&at, "node-01", "GPU-P", "40");
    parent.memory_total_mib = Some("81920".to_string());
    parent.power_limit_w = Some("400".to_string());
    let mut slice: GpuDeviceSampleRow = gpu_row(&at, "node-01", "MIG-1", "70");
    slice.device_kind = Some("mig".to_string());
    slice.parent_uuid = Some("GPU-P".to_string());
    let plain = gpu_row(&at, "node-02", "", "20");
    let rows = vec![parent, slice, plain];

    let capacity = fleet_capacity_by_ts(&rows);
    let cap = capacity.values().next().copied().unwrap();
    // Slice (40960) + node-02 GPU (40960); the covered parent is skipped.
    assert_eq!(cap.vram_total_mib, Some(81920.0));
    // Parent (400) + node-02 GPU (300); the slice carries no board power.
    assert_eq!(cap.power_limit_w, Some(700.0));

    let series = build_device_series(&rows);
    let keys: Vec<(&str, &str)> = series
        .iter()
        .map(|s| (s.node.as_str(), s.device.as_str()))
        .collect();
    assert_eq!(keys, [("node-01", "MIG-1"), ("node-02", "gpu:0")]);
    // No row records an index: the slice is named after its board's
    // key, and the device without index and UUID is GPU 0.
    let names: Vec<&str> = series.iter().map(|s| s.name.as_str()).collect();
    assert_eq!(names, ["GPU-P slice 0", "GPU 0"]);

    // The fleet series replaces the parent's readings by the slice's:
    // utilization (70 + 20) / 2, memory 1024 + 1024, power 100 + 100.
    let ticks = build_aligned_ticks(&rows, &[], &[], T0, 5, Some(5)).ticks;
    assert_eq!(ticks.len(), 1);
    assert_eq!(ticks[0].gpu_util_mean_pct, Some(45.0));
    assert_eq!(ticks[0].gpu_util_min_pct, Some(20.0));
    assert_eq!(ticks[0].vram_used_mib, Some(2048.0));
    assert_eq!(ticks[0].gpu_power_total_w, Some(200.0));
}

#[test]
fn duplicate_same_second_gpu_rows_do_not_double_count_capacity_or_power() {
    let at = iso(0);
    let mut first = gpu_row(&at, "node-01", "GPU-0", "0");
    first.memory_used_mib = Some("626".to_string());
    first.memory_total_mib = Some("24564".to_string());
    first.power_draw_w = Some("257.06".to_string());
    first.power_limit_w = Some("450.00".to_string());
    let mut second = first.clone();
    second.power_draw_w = Some("122.31".to_string());
    let rows = vec![first, second];

    let capacity = fleet_capacity_by_ts(&rows);
    let cap = capacity.values().next().copied().unwrap();
    assert_eq!(cap.vram_total_mib, Some(24564.0));
    assert_eq!(cap.power_limit_w, Some(450.0));

    let build = build_aligned_ticks(&rows, &[], &[], T0, 1, Some(1));
    assert_eq!(build.ticks.len(), 1);
    assert_eq!(build.ticks[0].vram_used_mib, Some(626.0));
    assert_eq!(build.ticks[0].gpu_power_total_w, Some(122.31));
    assert_eq!(build.percentiles.power_limit_w, Some(450.0));
    assert_eq!(build.percentiles.vram_total_gib, Some(23.9883));
    assert_eq!(build.percentiles.vram_used_peak_gib, Some(0.6113));
    assert_eq!(build.percentiles.vram_total_mib, Some(24564.0));
    assert_eq!(build.percentiles.vram_used_peak_mib, Some(626.0));
}

#[test]
fn mig_slices_as_the_sampler_writes_them_count_their_parent_exactly_once() {
    // gpu01: the parent still reports utilization. gpu02: MIG mode hides
    // the parent's utilization, as `nvidia-smi` does on real hardware.
    // Either way the slices carry no metrics of their own.
    let mut rows = Vec::new();
    for offset in [0, 5] {
        let at = iso(offset);
        rows.push(sampler_physical_row(
            &at,
            "gpu01",
            "GPU-aaaa-0000",
            Some("40"),
            "20480",
        ));
        rows.push(sampler_mig_row(
            &at,
            "gpu01",
            "GPU-aaaa-0000",
            "MIG-1111-0000",
        ));
        rows.push(sampler_mig_row(
            &at,
            "gpu01",
            "GPU-aaaa-0000",
            "MIG-2222-0000",
        ));
        rows.push(sampler_physical_row(
            &at,
            "gpu02",
            "GPU-bbbb-0000",
            None,
            "10240",
        ));
        rows.push(sampler_mig_row(
            &at,
            "gpu02",
            "GPU-bbbb-0000",
            "MIG-3333-0000",
        ));
    }
    assert!(rows.iter().filter(|row| is_mig_slice_row(row)).count() == 6);

    let telemetry = derive_run_telemetry(&input(&rows, T0 + 5, 5));

    // Fleet series: each physical GPU counts once, never zero times and
    // never once per slice.
    assert_eq!(telemetry.ticks.len(), 2);
    for tick in &telemetry.ticks {
        assert_eq!(tick.gpu_util_mean_pct, Some(40.0));
        assert_eq!(tick.gpu_util_min_pct, Some(40.0));
        assert_eq!(tick.gpu_util_max_pct, Some(40.0));
        assert_eq!(tick.vram_used_mib, Some(30720.0));
        assert_eq!(tick.gpu_power_total_w, Some(371.0));
    }
    assert_eq!(
        telemetry.fleet_capacity.get(&T0).copied(),
        Some(FleetCapacity {
            vram_total_mib: Some(163_840.0),
            power_limit_w: Some(800.0),
        })
    );

    // Device series: one per physical GPU, none for the value-less slices.
    // A MIG-enabled board is named by its own index like any board.
    assert_eq!(
        telemetry.device_series,
        [
            DeviceSeries {
                node: "gpu01".to_string(),
                device: "GPU-aaaa-0000".to_string(),
                name: "GPU 0".to_string(),
                index: Some(0),
                samples: vec![(T0, 40.0), (T0 + 5, 40.0)],
            },
            DeviceSeries {
                node: "gpu02".to_string(),
                device: "GPU-bbbb-0000".to_string(),
                name: "GPU 0".to_string(),
                index: Some(0),
                samples: Vec::new(),
            },
        ]
    );
    assert_eq!(telemetry.sampling.observed_nodes, 2);
    assert_eq!(telemetry.sampling.sample_count, 2);

    // Both boards are MIG-enabled: slices name them as their parent. The
    // slices are counted once each, however many samples name them.
    assert_eq!(
        telemetry.mig_boards,
        [
            MigBoard {
                node: "gpu01".to_string(),
                device: "GPU-aaaa-0000".to_string(),
                slices_by_profile: vec![("3g.40gb".to_string(), 2)],
            },
            MigBoard {
                node: "gpu02".to_string(),
                device: "GPU-bbbb-0000".to_string(),
                slices_by_profile: vec![("3g.40gb".to_string(), 1)],
            },
        ]
    );
}

#[test]
fn mig_boards_count_distinct_slices_per_profile_and_need_a_named_parent() {
    let at = iso(0);
    let slice = |parent: Option<&str>, uuid: &str, profile: Option<&str>| {
        let mut row = sampler_mig_row(&at, "gpu01", "GPU-P", uuid);
        row.parent_uuid = parent.map(str::to_string);
        row.mig_profile = profile.map(str::to_string);
        row
    };
    let rows = vec![
        sampler_physical_row(&at, "gpu01", "GPU-P", None, "1024"),
        // A physical GPU nobody names as a parent is no MIG board.
        sampler_physical_row(&at, "gpu01", "GPU-Q", Some("50"), "1024"),
        slice(Some("GPU-P"), "MIG-b", Some("1g.10gb")),
        slice(Some("GPU-P"), "MIG-a", Some("3g.40gb")),
        slice(Some("GPU-P"), "MIG-c", Some("1g.10gb")),
        // The profile of a slice may be missing from one of its rows, or
        // from all of them.
        slice(Some("GPU-P"), "MIG-c", None),
        slice(Some("GPU-P"), "MIG-d", Some("  ")),
        // A slice that names no parent describes no board.
        slice(None, "MIG-e", Some("3g.40gb")),
        slice(Some(" "), "MIG-f", Some("3g.40gb")),
    ];
    assert_eq!(
        build_mig_boards(&rows),
        [MigBoard {
            node: "gpu01".to_string(),
            device: "GPU-P".to_string(),
            slices_by_profile: vec![("1g.10gb".to_string(), 2), ("3g.40gb".to_string(), 1)],
        }]
    );
    assert!(build_mig_boards(&rows[..2]).is_empty());
}

#[test]
fn physical_gpu_count_counts_a_mig_board_once_and_skips_orphan_slices() {
    let at = iso(0);
    let mut rows = vec![
        sampler_physical_row(&at, "node01", "GPU-a", Some("80"), "1024"),
        sampler_physical_row(&at, "node01", "GPU-b", None, "1024"),
        // GPU-b is MIG-enabled: its two slices are that one board.
        sampler_mig_row(&at, "node01", "GPU-b", "MIG-b-0"),
        sampler_mig_row(&at, "node01", "GPU-b", "MIG-b-1"),
        // The same UUID on another node is another board.
        sampler_physical_row(&at, "node02", "GPU-a", Some("70"), "1024"),
        // A board that only its slices report still counts once.
        sampler_mig_row(&at, "node02", "GPU-c", "MIG-c-0"),
        sampler_mig_row(&at, "node02", "GPU-c", "MIG-c-1"),
    ];
    assert_eq!(physical_gpu_count(&rows), 4);
    // A slice that names no parent sits on an unknown board.
    rows.push(sampler_mig_row(&at, "node02", " ", "MIG-x-0"));
    assert_eq!(physical_gpu_count(&rows), 4);
    assert_eq!(physical_gpu_count(&[]), 0);
}

#[test]
fn a_gpu_is_named_by_its_index_else_by_its_key_and_never_gpu_alone() {
    const UUID: &str = "GPU-5d3c2a1b-8f3e-4a8c-9d1e-6789abcdef01";
    let name = |index: Option<&str>, uuid: Option<&str>| {
        let row = indexed_row(0, "haicn0302", index, uuid, "50");
        device_display_name(row.index.as_deref(), &device_key_for_row(&row))
    };

    // With an index: the index, whatever the UUID is.
    assert_eq!(name(Some("2"), Some(UUID)), "GPU 2");
    assert_eq!(name(Some("2"), Some("gpu-07")), "GPU 2");
    assert_eq!(name(Some("2"), None), "GPU 2");
    assert_eq!(name(Some(" 10 "), Some("")), "GPU 10");
    // Without an index: the UUID, or the pseudonym of an export.
    assert_eq!(name(None, Some(UUID)), UUID);
    assert_eq!(name(Some("  "), Some("gpu-07")), "gpu-07");
    // With neither, the key is `gpu:0`.
    assert_eq!(name(None, None), "GPU 0");
    assert_eq!(name(Some(""), Some("")), "GPU 0");
    // The key of a device without a UUID names its index itself.
    assert_eq!(device_display_name(None, "idx:3"), "GPU 3");

    // The identity is untouched by any of this.
    let key = |index: Option<&str>, uuid: Option<&str>| {
        device_key_for_row(&indexed_row(0, "haicn0302", index, uuid, "50"))
    };
    assert_eq!(key(Some("2"), Some(UUID)), UUID);
    assert_eq!(key(Some("2"), None), "idx:2");
    assert_eq!(key(None, None), "gpu:0");

    assert_eq!(device_index_number(Some("9")), Some(9));
    assert_eq!(device_index_number(Some(" 10 ")), Some(10));
    assert_eq!(device_index_number(Some("")), None);
    assert_eq!(device_index_number(Some("1:0")), None);
    assert_eq!(device_index_number(None), None);
}

#[test]
fn device_series_are_listed_by_index_number_and_keep_the_first_recorded_index() {
    let rows = vec![
        // On node-01 the UUIDs sort in the reverse order of the indices.
        indexed_row(0, "node-02", Some("0"), Some("GPU-00000000-aaaa"), "50"),
        indexed_row(0, "node-01", Some("10"), Some("GPU-11111111-aaaa"), "50"),
        indexed_row(0, "node-01", Some("9"), Some("GPU-22222222-aaaa"), "50"),
        indexed_row(0, "node-01", Some("2"), Some("GPU-99999999-aaaa"), "50"),
        // No row of this device records an index.
        indexed_row(0, "node-01", None, Some("GPU-33333333-aaaa"), "50"),
        // The rows of this device disagree: the first non-empty index
        // names it.
        indexed_row(0, "node-01", Some(""), Some("GPU-44444444-aaaa"), "50"),
        indexed_row(5, "node-01", Some("3"), Some("GPU-44444444-aaaa"), "50"),
        indexed_row(10, "node-01", Some("7"), Some("GPU-44444444-aaaa"), "50"),
    ];
    let series = build_device_series(&rows);
    let listed: Vec<(&str, &str, Option<u64>, &str)> = series
        .iter()
        .map(|s| (s.node.as_str(), s.name.as_str(), s.index, s.device.as_str()))
        .collect();
    assert_eq!(
        listed,
        [
            ("node-01", "GPU 2", Some(2), "GPU-99999999-aaaa"),
            ("node-01", "GPU 3", Some(3), "GPU-44444444-aaaa"),
            ("node-01", "GPU 9", Some(9), "GPU-22222222-aaaa"),
            // As a number: 10 comes after 9.
            ("node-01", "GPU 10", Some(10), "GPU-11111111-aaaa"),
            // Without an index: last on its node, named by its key.
            ("node-01", "GPU-33333333-aaaa", None, "GPU-33333333-aaaa"),
            ("node-02", "GPU 0", Some(0), "GPU-00000000-aaaa"),
        ]
    );
    // The rows of one device stay one series, whatever index they state.
    assert_eq!(series[1].samples.len(), 3);
}

#[test]
fn uneven_gpu_finding_names_the_device_by_node_and_index_on_real_uuids() {
    // (node, index, UUID as NVIDIA reports it). Within a node the UUIDs
    // are in no index order.
    const FLEET: [(&str, &str, &str); 8] = [
        ("haicn0301", "0", "GPU-e66a7d6a-9b8c-4d7e-a6f5-123456789abc"),
        ("haicn0301", "1", "GPU-a828197f-3c1d-4e5f-8a90-0123456789ab"),
        ("haicn0301", "2", "GPU-6c420054-7d6e-4f5a-8b9c-3456789abcde"),
        ("haicn0301", "3", "GPU-47579a8b-1f2e-4c3d-b4a5-23456789abcd"),
        ("haicn0302", "0", "GPU-ff35e575-2a3b-4c4d-9e5f-456789abcdef"),
        ("haicn0302", "1", "GPU-6b8548a8-5c6d-4e7f-8091-56789abcdef0"),
        ("haicn0302", "2", "GPU-5d3c2a1b-8f3e-4a8c-9d1e-6789abcdef01"),
        ("haicn0302", "3", "GPU-2578929d-0a1b-4c2d-8e3f-789abcdef012"),
    ];
    let mut rows = Vec::new();
    for tick in 0..24_u64 {
        for (node, index, uuid) in FLEET {
            let util = if (node, index) == ("haicn0302", "2") {
                "58"
            } else {
                "89"
            };
            rows.push(indexed_row(tick * 5, node, Some(index), Some(uuid), util));
        }
    }
    let telemetry = derive_run_telemetry(&input(&rows, T0 + 115, 5));

    let finding = telemetry
        .findings
        .iter()
        .find(|finding| finding.id == "gpu_imbalance")
        .expect("uneven GPU utilization reported");
    assert_eq!(
        finding.summary,
        "haicn0302 GPU 2 averages 58%, 31 pp below the median GPU (89%); the typical spread \
         across GPUs is 31 pp. Check data sharding, rank placement, or a straggling node."
    );
    assert!(
        finding
            .evidence
            .contains(&("lagging".to_string(), "haicn0302 GPU 2".to_string())),
        "{:?}",
        finding.evidence
    );
    assert_eq!(
        finding.short_summary,
        "haicn0302 GPU 2 runs 31 pp below median"
    );
    for finding in &telemetry.findings {
        let text = format!("{finding:?}");
        assert!(!text.contains("GPU-"), "a device key is shown: {text}");
    }

    // The series and the per-device means are in index order, each still
    // keyed by its UUID.
    let expected: Vec<(&str, String, &str)> = FLEET
        .iter()
        .map(|(node, index, uuid)| (*node, format!("GPU {index}"), *uuid))
        .collect();
    let series: Vec<(&str, String, &str)> = telemetry
        .device_series
        .iter()
        .map(|s| (s.node.as_str(), s.name.clone(), s.device.as_str()))
        .collect();
    assert_eq!(series, expected);
    let means: Vec<(&str, String, &str)> = telemetry
        .device_active_means
        .iter()
        .map(|m| (m.node.as_str(), m.name.clone(), m.device.as_str()))
        .collect();
    assert_eq!(means, expected);
}

#[test]
fn mig_slices_that_report_utilization_are_named_after_their_board() {
    let at = iso(0);
    let physical = |index: &str, uuid: &str, util: Option<&str>| {
        let mut row = sampler_physical_row(&at, "gpu01", uuid, util, "1024");
        row.index = Some(index.to_string());
        row
    };
    let slice = |parent: Option<&str>, uuid: &str, index: &str| {
        let mut row = sampler_mig_row(&at, "gpu01", "GPU-P", uuid);
        row.parent_uuid = parent.map(str::to_string);
        row.index = Some(index.to_string());
        row.utilization_gpu = Some("60".to_string());
        row
    };
    let rows = vec![
        physical("0", "GPU-zzzz", Some("80")),
        // GPU 1 is MIG-enabled; the sampler lists its slices in this
        // order.
        physical("1", "GPU-P", None),
        slice(Some("GPU-P"), "MIG-zzzz", "1:0"),
        slice(Some("GPU-P"), "MIG-aaaa", "1:1"),
        physical("2", "GPU-aaaa", Some("80")),
        // A slice that names no board cannot be named after one.
        slice(None, "MIG-orphan", "3:0"),
    ];
    let series = build_device_series(&rows);
    let listed: Vec<(&str, Option<u64>, &str)> = series
        .iter()
        .map(|s| (s.name.as_str(), s.index, s.device.as_str()))
        .collect();
    assert_eq!(
        listed,
        [
            ("GPU 0", Some(0), "GPU-zzzz"),
            // The slices stand in for their board, at its place in the
            // list. They share its index number, so their keys decide
            // which of them comes first.
            ("GPU 1 slice 1", Some(1), "MIG-aaaa"),
            ("GPU 1 slice 0", Some(1), "MIG-zzzz"),
            ("GPU 2", Some(2), "GPU-aaaa"),
            ("MIG-orphan", None, "MIG-orphan"),
        ]
    );

    // The board itself is named by its index like any other board.
    let board_only = build_device_series(&rows[..2]);
    assert_eq!(
        board_only
            .iter()
            .map(|s| (s.name.as_str(), s.device.as_str()))
            .collect::<Vec<_>>(),
        [("GPU 0", "GPU-zzzz"), ("GPU 1", "GPU-P")]
    );
}

#[test]
fn fleet_percentiles_use_individual_observations() {
    let ticks = vec![AlignedTick {
        bucket: None,
        ts_unix: T0,
        rel_s: 0.0,
        gpu_util_mean_pct: Some(50.0),
        gpu_util_min_pct: None,
        gpu_util_max_pct: None,
        gpu_power_total_w: Some(200.0),
        vram_used_mib: Some(4096.0),
        cpu_util_mean_pct: Some(25.0),
    }];
    let pcts = build_metric_percentiles(&ticks, &BTreeMap::new(), None);
    assert_eq!(pcts.vram_used_peak_gib, Some(4.0));
    assert_eq!(pcts.gpu_peak, Some(50.0));
    assert_eq!(pcts.cpu_peak, Some(25.0));
    assert_eq!(pcts.power_peak, Some(200.0));
}

#[test]
fn prebucketing_preserves_explicit_gaps_full_res_peak_vram_and_partial_coverage() {
    let sample_tick = |offset: u64, util: Option<f64>, vram: Option<f64>| AlignedTick {
        bucket: None,
        ts_unix: T0 + offset,
        rel_s: offset as f64,
        gpu_util_mean_pct: util,
        gpu_util_min_pct: util,
        gpu_util_max_pct: util,
        vram_used_mib: vram,
        gpu_power_total_w: util.map(|_| 200.0),
        cpu_util_mean_pct: None,
    };
    let gap_marker = |offset: u64| AlignedTick {
        bucket: None,
        ts_unix: T0 + offset,
        rel_s: offset as f64,
        gpu_util_mean_pct: None,
        gpu_util_min_pct: None,
        gpu_util_max_pct: None,
        vram_used_mib: None,
        gpu_power_total_w: None,
        cpu_util_mean_pct: None,
    };

    // Two contiguous runs separated by an explicit gap marker, plus a
    // VRAM-only tick (must NOT be classified as a gap marker).
    let mut raw = Vec::new();
    for i in 0..6_u64 {
        raw.push(sample_tick(i * 5, Some(80.0), Some(10_000.0)));
    }
    raw.push(gap_marker(50));
    for i in 0..5_u64 {
        raw.push(sample_tick(80 + i * 5, Some(70.0), Some(12_000.0)));
    }
    raw.push(sample_tick(105, None, Some(15_000.0)));
    assert!(!raw.last().unwrap().is_gap_marker());

    // Partial coverage covers only [0, 10) -> first bucket's midpoint is at
    // +5 s (or +10 s if stride=3), so bucket 0 MUST stay partial.
    let windows = [
        coverage_window(0.0, 5.0, 0.5),
        coverage_window(5.0, 120.0, 1.0),
    ];
    let bucketed = prebucket_aligned_ticks(&raw, 12, &windows, 1.0, 4);
    // Stride = (12 / 4).max(2) = 3:
    // run 1 (6 ticks) -> 2 buckets, explicit gap marker verbatim, run 2 (6 ticks) -> 2 buckets.
    assert_eq!(bucketed.len(), 5);
    assert!(bucketed[2].is_gap_marker());
    assert_eq!(bucketed[2].ts_unix, T0 + 50);
    // Bucket 0 covers raw ticks [0, 5, 10] with midpoint at +5 s (full coverage),
    // yet raw tick at +0 s was partial, so partial_coverage is preserved!
    assert!(bucketed[0].bucket.unwrap().partial_coverage);
    assert!(!bucketed[1].bucket.unwrap().partial_coverage);
    assert_eq!(bucketed[0].gpu_power_total_w, None);
    assert_eq!(bucketed[0].vram_used_mib, None);
    let (pattern_ticks, _) =
        build_pattern_inputs(&bucketed, &BTreeMap::new(), &[], &windows, T0, 15);
    assert!(pattern_ticks[0].partial_coverage);
    assert!(!pattern_ticks[1].partial_coverage);

    // Full-resolution peak VRAM survives pre-bucketing above 50k ticks.
    let count = PREBUCKET_TICK_THRESHOLD as u64 + 20;
    let spike_second = 1_000_u64;
    let long: Vec<GpuDeviceSampleRow> = (0..count)
        .map(|second| {
            let at = format!(
                "2025-12-07T{:02}:{:02}:{:02}Z",
                second / 3600,
                second / 60 % 60,
                second % 60
            );
            let mut row = gpu_row(&at, "node-01", "gpu-01", "60");
            if second == spike_second {
                row.memory_used_mib = Some("75000".to_string());
            }
            row
        })
        .collect();
    let first_unix = parse_rfc3339_utc_unix("2025-12-07T00:00:00Z").unwrap();
    let telemetry = derive_run_telemetry(&RunTelemetryInput {
        t0_unix: first_unix,
        ..input(&long, first_unix + count - 1, 1)
    });
    assert!(telemetry.prebucketed);
    assert_eq!(telemetry.percentiles.vram_used_peak_gib, Some(73.2422));
    assert_eq!(telemetry.percentiles.vram_used_peak_mib, Some(75000.0));
    let bucketed_max = telemetry
        .ticks
        .iter()
        .filter_map(|t| t.vram_used_mib)
        .reduce(f64::max)
        .unwrap();
    assert!(
        bucketed_max < 75_000.0,
        "bucketed series averages spikes ({bucketed_max}), while full-res peak preserves 75000"
    );
}

#[test]
fn mig_deduplication_matches_across_fractional_timestamps_and_partial_slices() {
    let at_z = iso(0);
    let at_ms = at_z.replace('Z', ".000Z");

    let build_rows = |slice_ts: &str| -> Vec<GpuDeviceSampleRow> {
        let mut parent = gpu_row(&at_z, "node-01", "GPU-P", "95");
        parent.memory_used_mib = Some("70000".to_string());
        parent.memory_total_mib = Some("81920".to_string());
        parent.power_draw_w = Some("280".to_string());
        parent.power_limit_w = Some("400".to_string());

        // Slice 0 carries utilization only; Slice 1 carries memory_used only.
        let mut slice_util = gpu_row(slice_ts, "node-01", "MIG-0", "40");
        slice_util.device_kind = Some("mig".to_string());
        slice_util.parent_uuid = Some("GPU-P".to_string());
        slice_util.memory_used_mib = None;
        slice_util.memory_total_mib = None;

        let mut slice_mem = gpu_row(slice_ts, "node-01", "MIG-1", "N/A");
        slice_mem.device_kind = Some("mig".to_string());
        slice_mem.parent_uuid = Some("GPU-P".to_string());
        slice_mem.memory_used_mib = Some("15000".to_string());
        slice_mem.memory_total_mib = None;

        let plain = gpu_row(&at_z, "node-02", "", "60");
        vec![parent, slice_util, slice_mem, plain]
    };

    let uniform = derive_run_telemetry(&input(&build_rows(&at_z), T0 + 5, 5));
    let fractional = derive_run_telemetry(&input(&build_rows(&at_ms), T0 + 5, 5));

    assert_eq!(fractional.ticks, uniform.ticks);
    assert_eq!(fractional.fleet_capacity, uniform.fleet_capacity);
    assert_eq!(fractional.device_series, uniform.device_series);
    assert_eq!(fractional.ticks.len(), 1);
    // Mean util = (40 + 60) / 2 = 50 (parent 95% excluded even with :00.000Z slice).
    assert_eq!(fractional.ticks[0].gpu_util_mean_pct, Some(50.0));
    // VRAM used = 15000 (slice_mem) + 1024 (plain) = 16024.
    assert_eq!(fractional.ticks[0].vram_used_mib, Some(16_024.0));
    // VRAM total retains parent 81920 + plain 40960 because neither slice reported capacity.
    assert_eq!(
        fractional.fleet_capacity.get(&T0).copied(),
        Some(FleetCapacity {
            vram_total_mib: Some(122_880.0),
            power_limit_w: Some(700.0),
        })
    );
    // Device series skips covered physical parent GPU-P and value-less MIG-1.
    let device_keys: Vec<(&str, &str)> = fractional
        .device_series
        .iter()
        .map(|d| (d.node.as_str(), d.device.as_str()))
        .collect();
    assert_eq!(device_keys, [("node-01", "MIG-0"), ("node-02", "gpu:0")]);
}
