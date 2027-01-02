use super::summary::{SHORT_SUMMARY_MAX_CHARS, ShortSummaryFacts, middle_ellipsis, short_summary};
use super::*;

const DT: u64 = 5;
const IDLE: f64 = 5.0;

fn tick(index: usize, util: f64) -> PatternTick {
    PatternTick {
        rel_s: (index as u64 * DT) as f64,
        gpu_util_pct: Some(util),
        vram_used_mib: Some(20_000.0),
        vram_total_mib: Some(80_000.0),
        power_w: Some(300.0),
        power_limit_w: Some(700.0),
        is_gap: false,
        partial_coverage: false,
    }
}

fn series(utils: &[f64]) -> Vec<PatternTick> {
    utils
        .iter()
        .enumerate()
        .map(|(i, util)| tick(i, *util))
        .collect()
}

fn ids(findings: &[PatternFinding]) -> Vec<&str> {
    findings.iter().map(|f| f.id.as_str()).collect()
}

fn find<'a>(findings: &'a [PatternFinding], id: &str) -> &'a PatternFinding {
    findings
        .iter()
        .find(|f| f.id == id)
        .unwrap_or_else(|| panic!("missing {id} in {:?}", ids(findings)))
}

fn evidence<'a>(finding: &'a PatternFinding, label: &str) -> &'a str {
    finding
        .evidence
        .iter()
        .find(|(key, _)| key == label)
        .map(|(_, value)| value.as_str())
        .unwrap_or_else(|| panic!("missing evidence {label} in {:?}", finding.evidence))
}

fn steady(count: usize, util: f64) -> Vec<f64> {
    vec![util; count]
}

#[test]
fn startup_idle_reports_seconds_share_and_idle_power() {
    // 12 idle ticks (60 s) then 48 busy ticks: 60 s of a 295 s run.
    let mut utils = steady(12, 1.0);
    utils.extend(steady(48, 90.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    let finding = find(&findings, "startup_idle");
    assert_eq!(finding.severity, PatternSeverity::Warn);
    assert_eq!(evidence(finding, "idle"), "1m");
    assert_eq!(evidence(finding, "share of run"), "20%");
    assert_eq!(evidence(finding, "idle power"), "300 W of 700 W");
    assert_eq!(finding.window_rel_s, Some((0.0, 60.0)));
    // The sentence states the duration the way the evidence and the
    // one-line form do.
    assert!(
        finding
            .summary
            .starts_with("GPUs stayed idle for 1m (20% of the run) before utilization rose"),
        "{}",
        finding.summary
    );
    assert_eq!(finding.short_summary, "GPUs idle for the first 1m");
}

#[test]
fn startup_idle_states_idle_and_declared_idle_as_durations() {
    // 25 idle ticks (125 s) then busy; the first 60 s are a declared idle
    // phase, which leaves 65 s of undeclared idle.
    let mut utils = steady(25, 1.0);
    utils.extend(steady(48, 90.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[(0.0, 60.0)]);
    let finding = find(&findings, "startup_idle");
    assert_eq!(evidence(finding, "idle"), "1m 05s");
    assert_eq!(evidence(finding, "declared idle"), "1m excluded");
    assert!(
        finding
            .summary
            .starts_with("GPUs stayed idle for 1m 05s (18% of the run) "),
        "{}",
        finding.summary
    );
    assert_eq!(finding.short_summary, "GPUs idle for the first 1m 05s");
}

#[test]
fn startup_idle_is_critical_when_it_dominates_and_silent_when_short_or_declared() {
    let mut utils = steady(40, 0.0);
    utils.extend(steady(20, 80.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert_eq!(
        find(&findings, "startup_idle").severity,
        PatternSeverity::Critical
    );

    // 5 s of idle is below the 10 s floor.
    let mut utils = steady(1, 0.0);
    utils.extend(steady(59, 80.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"startup_idle"));

    // 15 s of idle in a 595 s run is under 10% of the span.
    let mut utils = steady(3, 0.0);
    utils.extend(steady(117, 80.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"startup_idle"));

    // A declared `model_load` idle phase covering the startup is expected.
    let mut utils = steady(12, 1.0);
    utils.extend(steady(48, 90.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[(0.0, 60.0)]);
    assert!(!ids(&findings).contains(&"startup_idle"));

    // One busy blip does not count as activation; two consecutive ticks do.
    let mut utils = steady(6, 0.0);
    utils.push(90.0);
    utils.extend(steady(5, 0.0));
    utils.extend(steady(48, 90.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert_eq!(evidence(find(&findings, "startup_idle"), "idle"), "1m");
}

#[test]
fn periodic_dips_estimate_the_period_swing_and_nyquist_limit() {
    // Busy for 4 ticks, starved for 2: a 30 s sawtooth at Δt = 5 s.
    let utils: Vec<f64> = (0..72)
        .map(|i| if i % 6 < 4 { 95.0 } else { 30.0 })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    let finding = find(&findings, "periodic_dips");
    assert_eq!(evidence(finding, "period"), "~30s");
    assert_eq!(evidence(finding, "swing"), "30–95%");
    assert_eq!(
        evidence(finding, "resolution"),
        "periods < 10s (2×Δt) unresolvable"
    );
    assert!(finding.summary.contains("every 30s"));
    assert!(
        finding
            .summary
            .contains("Periods shorter than 10s (2×Δt) cannot be resolved"),
        "{}",
        finding.summary
    );
}

#[test]
fn periodic_dips_state_the_period_as_a_duration_in_every_form() {
    // Busy for 8 ticks, starved for 4: a 60 s sawtooth at Δt = 5 s. The
    // sentence, the evidence and the one-line form state the same period.
    let utils: Vec<f64> = (0..144)
        .map(|i| if i % 12 < 8 { 95.0 } else { 30.0 })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    let finding = find(&findings, "periodic_dips");
    assert_eq!(evidence(finding, "period"), "~1m");
    assert!(
        finding.summary.contains("% about every 1m, a sawtooth"),
        "{}",
        finding.summary
    );
    assert_eq!(finding.short_summary, "dips to 30% about every 1m");

    // 13 ticks per period: 65 s, with the seconds padded.
    let utils: Vec<f64> = (0..156)
        .map(|i| if i % 13 < 9 { 95.0 } else { 30.0 })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    let finding = find(&findings, "periodic_dips");
    assert_eq!(evidence(finding, "period"), "~1m 05s");
    assert!(
        finding.summary.contains("% about every 1m 05s, a sawtooth"),
        "{}",
        finding.summary
    );
    assert_eq!(finding.short_summary, "dips to 30% about every 1m 05s");

    // A 45 s sampling interval resolves no period under 1m 30s.
    let ticks: Vec<PatternTick> = (0..72)
        .map(|i| PatternTick {
            rel_s: (i * 45) as f64,
            ..tick(i, if i % 6 < 4 { 95.0 } else { 30.0 })
        })
        .collect();
    let findings = analyze_telemetry_patterns(&ticks, &[], 45, IDLE, &[]);
    let finding = find(&findings, "periodic_dips");
    assert_eq!(evidence(finding, "period"), "~4m 30s");
    assert_eq!(
        evidence(finding, "resolution"),
        "periods < 1m 30s (2×Δt) unresolvable"
    );
    assert!(
        finding
            .summary
            .contains("Periods shorter than 1m 30s (2×Δt) cannot be resolved"),
        "{}",
        finding.summary
    );
}

#[test]
fn periodic_dips_ignore_flat_noisy_drifting_and_short_series() {
    // Flat utilization.
    let findings = analyze_telemetry_patterns(&series(&steady(60, 92.0)), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"periodic_dips"));

    // Periodic but shallow (swing below 18 pp).
    let utils: Vec<f64> = (0..72)
        .map(|i| if i % 6 < 4 { 95.0 } else { 85.0 })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"periodic_dips"));

    // A slow monotonic ramp correlates with itself but has no period.
    let utils: Vec<f64> = (0..60).map(|i| 20.0 + i as f64).collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"periodic_dips"));

    // Pseudo-random jitter with a wide swing but no repeating structure.
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let utils: Vec<f64> = (0..90)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            40.0 + (state % 600) as f64 / 10.0
        })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"periodic_dips"));

    // Too few steady-state ticks for two full periods.
    let utils = [95.0, 30.0, 95.0, 30.0, 95.0];
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"periodic_dips"));
}

/// One reading of the device a sampler recorded under `index` on `node`.
/// Its key is the index, so two devices never share one in these tests.
fn point(rel_s: f64, node: &str, index: &str, util_pct: f64) -> DevicePoint {
    DevicePoint {
        rel_s,
        node: node.to_string(),
        device: index.to_string(),
        name: format!("GPU {index}"),
        index: index.parse().ok(),
        util_pct,
    }
}

fn device_points(per_device: &[(&str, &str, f64)], ticks: usize) -> Vec<DevicePoint> {
    (0..ticks)
        .flat_map(|i| {
            per_device
                .iter()
                .map(move |(node, index, util)| point((i as u64 * DT) as f64, node, index, *util))
        })
        .collect()
}

#[test]
fn gpu_imbalance_names_the_lagging_device_and_spread() {
    let devices = device_points(
        &[
            ("node01", "0", 92.0),
            ("node01", "1", 90.0),
            ("node02", "0", 91.0),
            ("node02", "1", 55.0),
        ],
        20,
    );
    let findings = analyze_telemetry_patterns(&series(&steady(20, 85.0)), &devices, DT, IDLE, &[]);
    let finding = find(&findings, "gpu_imbalance");
    assert_eq!(evidence(finding, "lagging"), "node02 GPU 1");
    assert_eq!(evidence(finding, "lag"), "36 pp below median");
    assert_eq!(evidence(finding, "median spread"), "37 pp");
    assert_eq!(evidence(finding, "ticks over 20 pp"), "100%");
    assert_eq!(evidence(finding, "devices"), "4");
    assert!(
        finding
            .summary
            .starts_with("node02 GPU 1 averages 55%, 36 pp below the median GPU ("),
        "{}",
        finding.summary
    );
}

#[test]
fn gpu_imbalance_names_a_device_by_its_display_name_and_never_by_its_key() {
    // Two nodes with four GPUs each, keyed by UUIDs of the length NVIDIA
    // reports. GPU 2 of the second node lags.
    const UUIDS: [&str; 8] = [
        "GPU-a828197f-3c1d-4e5f-8a90-0123456789ab",
        "GPU-e66a7d6a-9b8c-4d7e-a6f5-123456789abc",
        "GPU-47579a8b-1f2e-4c3d-b4a5-23456789abcd",
        "GPU-6c420054-7d6e-4f5a-8b9c-3456789abcde",
        "GPU-ff35e575-2a3b-4c4d-9e5f-456789abcdef",
        "GPU-6b8548a8-5c6d-4e7f-8091-56789abcdef0",
        "GPU-1356caa1-8f3e-4a8c-9d1e-6789abcdef01",
        "GPU-2578929d-0a1b-4c2d-8e3f-789abcdef012",
    ];
    let devices: Vec<DevicePoint> = (0..20)
        .flat_map(|tick| {
            UUIDS.iter().enumerate().map(move |(position, uuid)| {
                let (node, index) = if position < 4 {
                    ("haicn0301", position)
                } else {
                    ("haicn0302", position - 4)
                };
                DevicePoint {
                    rel_s: (tick * DT) as f64,
                    node: node.to_string(),
                    device: uuid.to_string(),
                    name: format!("GPU {index}"),
                    index: Some(index as u64),
                    util_pct: if position == 6 { 58.0 } else { 89.0 },
                }
            })
        })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&steady(20, 85.0)), &devices, DT, IDLE, &[]);
    let finding = find(&findings, "gpu_imbalance");
    assert_eq!(
        finding.summary,
        "haicn0302 GPU 2 averages 58%, 31 pp below the median GPU (89%); the typical spread \
         across GPUs is 31 pp. Check data sharding, rank placement, or a straggling node."
    );
    assert_eq!(evidence(finding, "lagging"), "haicn0302 GPU 2");
    assert_eq!(
        finding.short_summary,
        "haicn0302 GPU 2 runs 31 pp below median"
    );
    let text = format!("{finding:?}");
    assert!(!text.contains("GPU-"), "a device key is shown: {text}");

    // A job on one node whose sampler recorded no node name.
    let unnamed: Vec<DevicePoint> = devices
        .iter()
        .filter(|point| point.node == "haicn0302")
        .cloned()
        .map(|point| DevicePoint {
            node: String::new(),
            ..point
        })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&steady(20, 85.0)), &unnamed, DT, IDLE, &[]);
    let finding = find(&findings, "gpu_imbalance");
    assert!(
        finding.summary.starts_with("GPU 2 averages 58%, "),
        "{}",
        finding.summary
    );
    assert_eq!(evidence(finding, "lagging"), "GPU 2");
    assert_eq!(finding.short_summary, "GPU 2 runs 31 pp below median");
}

#[test]
fn devices_are_listed_by_node_then_index_number_then_key() {
    use std::cmp::Ordering;

    // (node, key, index number), given out of order.
    let given: [(&str, &str, Option<u64>); 8] = [
        ("node-02", "GPU-b", Some(0)),
        ("node-01", "GPU-z", None),
        ("node-01", "GPU-k", Some(10)),
        ("node-01", "GPU-a", None),
        ("node-01", "GPU-m", Some(9)),
        ("node-01", "GPU-y", Some(2)),
        // Two devices that claim one index stay apart, in key order.
        ("node-01", "GPU-x", Some(2)),
        ("node-01", "GPU-q", Some(0)),
    ];
    let devices: Vec<DevicePoint> = (0..20)
        .flat_map(|tick| {
            given.iter().map(move |(node, key, index)| DevicePoint {
                rel_s: (tick * DT) as f64,
                node: node.to_string(),
                device: key.to_string(),
                name: index.map_or_else(|| key.to_string(), |index| format!("GPU {index}")),
                index: *index,
                util_pct: 80.0,
            })
        })
        .collect();
    let means = device_active_means(&series(&steady(20, 80.0)), &devices, IDLE, &[]);
    let listed: Vec<(&str, &str)> = means
        .iter()
        .map(|mean| (mean.node.as_str(), mean.name.as_str()))
        .collect();
    assert_eq!(
        listed,
        [
            ("node-01", "GPU 0"),
            ("node-01", "GPU 2"),
            ("node-01", "GPU 2"),
            ("node-01", "GPU 9"),
            // As a number, not as text: 10 comes after 9.
            ("node-01", "GPU 10"),
            // Without an index: after the others, by key.
            ("node-01", "GPU-a"),
            ("node-01", "GPU-z"),
            ("node-02", "GPU 0"),
        ]
    );
    assert_eq!(
        means[1..3]
            .iter()
            .map(|mean| mean.device.as_str())
            .collect::<Vec<_>>(),
        ["GPU-x", "GPU-y"]
    );
    assert!(means.iter().all(|mean| mean.sample_count == 20));

    // Two devices tie for the lowest mean: the one listed first is named
    // (GPU 9, although the key of GPU 10 sorts before its key).
    let mut tied = devices.clone();
    for point in &mut tied {
        if matches!(point.index, Some(9 | 10)) {
            point.util_pct = 40.0;
        }
    }
    let findings = analyze_telemetry_patterns(&series(&steady(20, 80.0)), &tied, DT, IDLE, &[]);
    assert_eq!(
        evidence(find(&findings, "gpu_imbalance"), "lagging"),
        "node-01 GPU 9"
    );

    let order = device_listing_order;
    assert_eq!(
        order(("n", Some(9), "b"), ("n", Some(10), "a")),
        Ordering::Less
    );
    assert_eq!(
        order(("n", Some(99), "a"), ("n", None, "a")),
        Ordering::Less
    );
    assert_eq!(order(("n", None, "a"), ("n", None, "b")), Ordering::Less);
    assert_eq!(
        order(("a", None, "z"), ("b", Some(0), "a")),
        Ordering::Less,
        "the node comes first"
    );
    assert_eq!(
        order(("n", Some(1), "a"), ("n", Some(1), "a")),
        Ordering::Equal
    );
}

#[test]
fn gpu_imbalance_triggers_on_alternating_spread_without_a_lagging_mean() {
    // Two GPUs trade places every tick: equal means, 40 pp spread.
    let devices: Vec<DevicePoint> = (0..20)
        .flat_map(|i| {
            let (a, b) = if i % 2 == 0 {
                (90.0, 50.0)
            } else {
                (50.0, 90.0)
            };
            [
                point((i * DT) as f64, "n", "0", a),
                point((i * DT) as f64, "n", "1", b),
            ]
        })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&steady(20, 70.0)), &devices, DT, IDLE, &[]);
    let finding = find(&findings, "gpu_imbalance");
    assert_eq!(evidence(finding, "ticks over 20 pp"), "100%");
    assert_eq!(evidence(finding, "median spread"), "40 pp");
    assert_eq!(evidence(finding, "devices"), "2");
    assert!(
        finding
            .evidence
            .iter()
            .all(|(k, _)| k != "lagging" && k != "lag"),
        "spread-only imbalance must not blame a lagging device: {:?}",
        finding.evidence
    );
    assert!(
        finding.summary.starts_with(
            "GPUs differed by more than 20 percentage points in 100% of active samples"
        ),
        "{}",
        finding.summary
    );
}

#[test]
fn gpu_imbalance_needs_two_devices_and_a_real_gap() {
    let single = device_points(&[("node01", "0", 40.0)], 20);
    let findings = analyze_telemetry_patterns(&series(&steady(20, 40.0)), &single, DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"gpu_imbalance"));

    let balanced = device_points(
        &[
            ("node01", "0", 90.0),
            ("node01", "1", 84.0),
            ("node02", "0", 88.0),
        ],
        20,
    );
    let findings = analyze_telemetry_patterns(&series(&steady(20, 88.0)), &balanced, DT, IDLE, &[]);
    assert!(!ids(&findings).contains(&"gpu_imbalance"));

    // Idle-but-unequal devices inside a declared idle phase do not count.
    let idle = device_points(&[("n", "0", 0.0), ("n", "1", 60.0)], 20);
    let findings = analyze_telemetry_patterns(
        &series(&steady(20, 30.0)),
        &idle,
        DT,
        IDLE,
        &[(0.0, 1_000.0)],
    );
    assert!(!ids(&findings).contains(&"gpu_imbalance"));
}

fn with_vram(utils: &[f64], vram: impl Fn(usize) -> f64) -> Vec<PatternTick> {
    utils
        .iter()
        .enumerate()
        .map(|(i, util)| PatternTick {
            vram_used_mib: Some(vram(i)),
            ..tick(i, *util)
        })
        .collect()
}

#[test]
fn vram_growth_reports_a_steady_leak_with_robust_slope() {
    // +50 MiB per 5 s tick = 600 MiB/min, monotonic.
    let ticks = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let finding = find(&findings, "vram_growth");
    assert_eq!(evidence(finding, "slope"), "600 MiB/min");
    assert_eq!(evidence(finding, "monotonic"), "yes");
    assert_eq!(evidence(finding, "growth"), "19.5 → 22.4 GiB");
    assert_eq!(evidence(finding, "share of VRAM"), "3.7% of 78.1 GiB");
    assert!(
        finding.summary.starts_with(
            "GPU memory grew from 19.5 to 22.4 GiB at about 600 MiB/min after warm-up \
             (3.7% of VRAM); "
        ),
        "{}",
        finding.summary
    );

    // Non-monotonic but large growth (>= 5% of VRAM) with one outlier.
    let ticks = with_vram(&steady(60, 90.0), |i| {
        if i == 30 {
            10_000.0
        } else {
            20_000.0 + 100.0 * i as f64
        }
    });
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let finding = find(&findings, "vram_growth");
    assert_eq!(evidence(finding, "monotonic"), "no");
    assert_eq!(evidence(finding, "slope"), "1.2 GiB/min");
}

#[test]
fn vram_growth_prints_memory_in_gib_from_one_gib_on_and_in_mib_below() {
    let growth_of = |vram: &dyn Fn(usize) -> f64, total_mib: f64| {
        let ticks: Vec<PatternTick> = with_vram(&steady(60, 90.0), vram)
            .into_iter()
            .map(|tick| PatternTick {
                vram_total_mib: Some(total_mib),
                ..tick
            })
            .collect();
        let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
        find(&findings, "vram_growth").clone()
    };

    // Eight 80 GiB devices: 462097 MiB growing by 96 MiB per 5 s tick.
    let fleet = growth_of(&|i| 462_097.0 + 96.0 * i as f64, 655_360.0);
    assert_eq!(evidence(&fleet, "slope"), "1.1 GiB/min");
    assert_eq!(evidence(&fleet, "growth"), "451.3 → 456.8 GiB");
    assert_eq!(evidence(&fleet, "share of VRAM"), "0.9% of 640 GiB");
    assert!(
        fleet.summary.starts_with(
            "GPU memory grew from 451.3 to 456.8 GiB at about 1.1 GiB/min after warm-up \
             (0.9% of VRAM); "
        ),
        "{}",
        fleet.summary
    );
    assert_eq!(fleet.short_summary, "GPU memory +1.1 GiB/min");

    // Under one GiB everything stays in MiB.
    let small = growth_of(&|i| 300.0 + 10.0 * i as f64, 1_000.0);
    assert_eq!(evidence(&small, "slope"), "120 MiB/min");
    assert_eq!(evidence(&small, "growth"), "300 → 890 MiB");
    assert_eq!(evidence(&small, "share of VRAM"), "59.0% of 1000 MiB");
    assert!(
        small
            .summary
            .starts_with("GPU memory grew from 300 to 890 MiB at about 120 MiB/min after "),
        "{}",
        small.summary
    );
    assert_eq!(small.short_summary, "GPU memory +120 MiB/min");

    // Growth that crosses one GiB names both units.
    let crossing = growth_of(&|i| 900.0 + 5.0 * i as f64, 81_920.0);
    assert_eq!(evidence(&crossing, "growth"), "900 MiB → 1.2 GiB");
    assert_eq!(evidence(&crossing, "share of VRAM"), "0.4% of 80 GiB");
    assert!(
        crossing
            .summary
            .starts_with("GPU memory grew from 900 MiB to 1.2 GiB at about 60 MiB/min after "),
        "{}",
        crossing.summary
    );
}

#[test]
fn vram_growth_ignores_flat_shrinking_slow_and_warmup_allocations() {
    let flat = with_vram(&steady(60, 90.0), |_| 30_000.0);
    assert!(!ids(&analyze_telemetry_patterns(&flat, &[], DT, IDLE, &[])).contains(&"vram_growth"));

    let shrinking = with_vram(&steady(60, 90.0), |i| 30_000.0 - 10.0 * i as f64);
    assert!(
        !ids(&analyze_telemetry_patterns(&shrinking, &[], DT, IDLE, &[])).contains(&"vram_growth")
    );

    // Monotonic, but 0.5 MiB per 5 s tick is 6 MiB/min, under the
    // 10 MiB/min floor.
    let slow = with_vram(&steady(60, 90.0), |i| 30_000.0 + 0.5 * i as f64);
    assert!(!ids(&analyze_telemetry_patterns(&slow, &[], DT, IDLE, &[])).contains(&"vram_growth"));

    // Model weights loading during startup idle is not steady-state growth.
    let mut utils = steady(10, 0.0);
    utils.extend(steady(50, 90.0));
    let warmup = with_vram(
        &utils,
        |i| if i < 10 { 2_000.0 * i as f64 } else { 40_000.0 },
    );
    assert!(
        !ids(&analyze_telemetry_patterns(&warmup, &[], DT, IDLE, &[])).contains(&"vram_growth")
    );
}

#[test]
fn vram_growth_survives_the_release_at_shutdown_and_ends_at_the_last_active_tick() {
    // 50 busy ticks leaking 50 MiB each, then 10 idle ticks after the
    // process exited and returned its memory.
    let mut utils = steady(50, 90.0);
    utils.extend(steady(10, 0.0));
    let ticks = with_vram(&utils, |i| {
        if i < 50 {
            20_000.0 + 50.0 * i as f64
        } else {
            500.0
        }
    });
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let finding = find(&findings, "vram_growth");
    assert_eq!(evidence(finding, "growth"), "19.5 → 21.9 GiB");
    assert_eq!(evidence(finding, "slope"), "600 MiB/min");
    assert_eq!(evidence(finding, "monotonic"), "yes");
    assert_eq!(finding.window_rel_s, Some((0.0, 245.0)));

    // A flat run that releases its memory at shutdown stays silent.
    let flat = with_vram(&utils, |i| if i < 50 { 30_000.0 } else { 500.0 });
    assert!(!ids(&analyze_telemetry_patterns(&flat, &[], DT, IDLE, &[])).contains(&"vram_growth"));
}

/// Marks `range` as observed on one of two nodes: half the fleet's memory
/// in use and half its capacity.
fn one_node_missing(ticks: &mut [PatternTick], range: std::ops::Range<usize>, flagged: bool) {
    for tick in &mut ticks[range] {
        tick.vram_used_mib = tick.vram_used_mib.map(|used| used / 2.0);
        tick.vram_total_mib = tick.vram_total_mib.map(|total| total / 2.0);
        tick.partial_coverage = flagged;
    }
}

#[test]
fn vram_growth_skips_ticks_that_only_part_of_the_fleet_reported() {
    // Flat memory use; one of two nodes stops reporting mid-run.
    let mut dip = with_vram(&steady(60, 90.0), |_| 40_000.0);
    one_node_missing(&mut dip, 25..31, true);
    assert!(!ids(&analyze_telemetry_patterns(&dip, &[], DT, IDLE, &[])).contains(&"vram_growth"));

    // Flat memory use; one node reports late. Read as a fleet-wide sum,
    // the first half of the run would look like 20 GiB of growth.
    let mut late_node = with_vram(&steady(60, 90.0), |_| 40_000.0);
    one_node_missing(&mut late_node, 0..30, true);
    assert!(
        !ids(&analyze_telemetry_patterns(&late_node, &[], DT, IDLE, &[])).contains(&"vram_growth")
    );
    let mut unflagged = with_vram(&steady(60, 90.0), |_| 40_000.0);
    one_node_missing(&mut unflagged, 0..30, false);
    assert!(
        ids(&analyze_telemetry_patterns(&unflagged, &[], DT, IDLE, &[])).contains(&"vram_growth"),
        "without the coverage flag the same series reads as growth"
    );

    // A real leak with the same mid-run dip is still reported, from the
    // fully observed ticks alone.
    let mut leak = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
    one_node_missing(&mut leak, 25..31, true);
    let findings = analyze_telemetry_patterns(&leak, &[], DT, IDLE, &[]);
    let finding = find(&findings, "vram_growth");
    assert_eq!(evidence(finding, "slope"), "600 MiB/min");
    assert_eq!(evidence(finding, "monotonic"), "yes");
    assert_eq!(evidence(finding, "growth"), "19.5 → 22.4 GiB");
    assert_eq!(evidence(finding, "share of VRAM"), "3.7% of 78.1 GiB");
    let mut unflagged_leak = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
    one_node_missing(&mut unflagged_leak, 25..31, false);
    assert!(
        !ids(&analyze_telemetry_patterns(
            &unflagged_leak,
            &[],
            DT,
            IDLE,
            &[]
        ))
        .contains(&"vram_growth"),
        "without the coverage flag the dip hides the leak"
    );
}

#[test]
fn imbalance_finding_quotes_the_shared_active_window_mean() {
    // 10 idle ticks, 40 active ticks (GPU 0 at 90 %, GPU 1 at 50 %), then
    // 10 idle ticks at shutdown.
    let active = |i: usize| (10..50).contains(&i);
    let utils: Vec<f64> = (0..60)
        .map(|i| if active(i) { 70.0 } else { 1.0 })
        .collect();
    let ticks = series(&utils);
    let devices: Vec<DevicePoint> = (0..60)
        .flat_map(|i| {
            let (first, second) = if active(i) { (90.0, 50.0) } else { (1.0, 1.0) };
            [("0", first), ("1", second)]
                .map(|(index, util_pct)| point((i as u64 * DT) as f64, "n", index, util_pct))
        })
        .collect();

    let means = device_active_means(&ticks, &devices, IDLE, &[]);
    let summary: Vec<(&str, &str, &str, f64, f64, usize)> = means
        .iter()
        .map(|m| {
            (
                m.node.as_str(),
                m.device.as_str(),
                m.name.as_str(),
                m.mean_pct,
                m.p95_pct,
                m.sample_count,
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("n", "0", "GPU 0", 90.0, 90.0, 40),
            ("n", "1", "GPU 1", 50.0, 50.0, 40)
        ]
    );

    let findings = analyze_telemetry_patterns(&ticks, &devices, DT, IDLE, &[]);
    let finding = find(&findings, "gpu_imbalance");
    assert_eq!(evidence(finding, "lagging"), "n GPU 1");
    let lagging = means.iter().find(|m| m.device == "1").unwrap();
    assert!(
        finding
            .summary
            .starts_with(&format!("n GPU 1 averages {:.0}%, ", lagging.mean_pct)),
        "{}",
        finding.summary
    );
    assert_eq!(evidence(finding, "lag"), "20 pp below median");
    // The finding covers the active window, not the idle head and tail.
    assert_eq!(finding.window_rel_s, Some((50.0, 245.0)));
}

#[test]
fn device_active_means_drop_declared_idle_and_non_finite_readings() {
    let ticks = series(&steady(20, 80.0));
    let mut devices = device_points(&[("n", "0", 80.0), ("n", "1", 40.0)], 20);
    // The first 10 ticks (0 s..45 s) lie in a declared idle phase.
    for point in devices.iter_mut().filter(|p| p.rel_s < 50.0) {
        point.util_pct = 10.0;
    }
    devices.push(point(60.0, "n", "0", f64::NAN));
    let means = device_active_means(&ticks, &devices, IDLE, &[(0.0, 45.0)]);
    assert_eq!(means.len(), 2);
    assert_eq!((means[0].mean_pct, means[0].sample_count), (80.0, 10));
    assert_eq!((means[1].mean_pct, means[1].sample_count), (40.0, 10));

    // A fleet that never becomes active has no active window: the mean
    // covers every reading of the run.
    let idle_ticks = series(&steady(20, 2.0));
    let idle_devices = device_points(&[("n", "0", 3.0), ("n", "1", 1.0)], 20);
    let idle_means = device_active_means(&idle_ticks, &idle_devices, IDLE, &[]);
    assert_eq!(
        idle_means.iter().map(|m| m.mean_pct).collect::<Vec<_>>(),
        [3.0, 1.0]
    );
    assert!(device_active_means(&ticks, &[], IDLE, &[]).is_empty());
}

#[test]
fn telemetry_gaps_merge_spans_and_count_missing_ticks() {
    let mut ticks = series(&steady(60, 90.0));
    for tick in &mut ticks[10..14] {
        tick.is_gap = true; // 4 ticks: 50 s..70 s, closed by the tick at 70 s
    }
    ticks[30].is_gap = true; // a single 5 s gap is below 2×Δt
    ticks.retain(|tick| !(200.0..=240.0).contains(&tick.rel_s)); // 200..240 never written
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let finding = find(&findings, "telemetry_gaps");
    assert_eq!(evidence(finding, "gaps"), "2");
    // Durations go through `format_duration_human` (`1m 05s`, not `65s`),
    // and the offset is a clock reading into the run.
    assert_eq!(evidence(finding, "total"), "1m 05s");
    assert_eq!(evidence(finding, "largest"), "45s at +03:20");
    assert_eq!(
        finding.summary,
        "2 gaps without samples totalling 1m 05s (22% of the run); the largest lasted 45s. \
         Conclusions about those windows are not supported."
    );
    assert_eq!(finding.window_rel_s, Some((200.0, 245.0)));
    assert_eq!(finding.severity, PatternSeverity::Warn);

    // In a run of an hour or more the offset carries the hour.
    let mut long_run = series(&steady(800, 90.0));
    long_run.retain(|tick| !(3700.0..=3790.0).contains(&tick.rel_s));
    let findings = analyze_telemetry_patterns(&long_run, &[], DT, IDLE, &[]);
    let finding = find(&findings, "telemetry_gaps");
    assert_eq!(evidence(finding, "total"), "1m 35s");
    assert_eq!(evidence(finding, "largest"), "1m 35s at +1:01:40");

    let clean = series(&steady(60, 90.0));
    assert!(
        !ids(&analyze_telemetry_patterns(&clean, &[], DT, IDLE, &[])).contains(&"telemetry_gaps")
    );
}

#[test]
fn short_summaries_state_each_detectors_numbers_within_forty_characters() {
    use ShortSummaryFacts as Facts;

    assert_eq!(
        short_summary(Facts::StartupIdle {
            idle_seconds: 252.0
        }),
        "GPUs idle for the first 4m 12s"
    );
    assert_eq!(
        short_summary(Facts::PeriodicDips {
            low_pct: 45.2,
            period_seconds: 60.0
        }),
        "dips to 45% about every 1m"
    );
    assert_eq!(
        short_summary(Facts::LaggingGpu {
            node: "node-02",
            name: "GPU 2",
            lag_pp: 30.4
        }),
        "node-02 GPU 2 runs 30 pp below median"
    );
    assert_eq!(
        short_summary(Facts::GpuSpread {
            wide_tick_fraction: 0.4
        }),
        "GPUs over 20 pp apart in 40% of ticks"
    );
    assert_eq!(
        short_summary(Facts::VramGrowth {
            slope_mib_per_min: 1152.3
        }),
        "GPU memory +1.1 GiB/min"
    );
    assert_eq!(
        short_summary(Facts::VramGrowth {
            slope_mib_per_min: 599.6
        }),
        "GPU memory +600 MiB/min"
    );
    // Two units pad the minor one; the phrase is the same in the long
    // summary and in the evidence.
    assert_eq!(
        short_summary(Facts::StartupIdle { idle_seconds: 65.0 }),
        "GPUs idle for the first 1m 05s"
    );
    assert_eq!(
        short_summary(Facts::PeriodicDips {
            low_pct: 34.0,
            period_seconds: 3_900.0
        }),
        "dips to 34% about every 1h 05m"
    );
    assert_eq!(
        short_summary(Facts::TelemetryGaps {
            count: 3,
            total_seconds: 113.0
        }),
        "3 gaps, 1m 53s unobserved"
    );
    assert_eq!(
        short_summary(Facts::TelemetryGaps {
            count: 1,
            total_seconds: 45.0
        }),
        "1 gap, 45s unobserved"
    );

    // The longest phrases a run can produce still fit: with two-digit
    // and with padded one-digit minor units, and with memory in MiB and
    // in GiB.
    let longest = [
        short_summary(Facts::StartupIdle {
            idle_seconds: 400.0 * 86_400.0 + 23.0 * 3_600.0,
        }),
        short_summary(Facts::StartupIdle {
            idle_seconds: 400.0 * 86_400.0 + 3.0 * 3_600.0,
        }),
        short_summary(Facts::PeriodicDips {
            low_pct: 100.0,
            period_seconds: 86_399.0,
        }),
        short_summary(Facts::PeriodicDips {
            low_pct: 100.0,
            period_seconds: 23.0 * 3_600.0 + 5.0 * 60.0,
        }),
        short_summary(Facts::GpuSpread {
            wide_tick_fraction: 1.0,
        }),
        short_summary(Facts::VramGrowth {
            slope_mib_per_min: 9_999_999.0,
        }),
        short_summary(Facts::VramGrowth {
            slope_mib_per_min: 1_023.0,
        }),
        short_summary(Facts::TelemetryGaps {
            count: 99_999,
            total_seconds: 400.0 * 86_400.0 + 23.0 * 3_600.0,
        }),
        short_summary(Facts::TelemetryGaps {
            count: 99_999,
            total_seconds: 400.0 * 86_400.0 + 3.0 * 3_600.0,
        }),
    ];
    assert_eq!(longest[1], "GPUs idle for the first 400d 03h");
    assert_eq!(longest[3], "dips to 100% about every 23h 05m");
    assert_eq!(longest[5], "GPU memory +9765.6 GiB/min");
    assert_eq!(longest[6], "GPU memory +1023 MiB/min");
    assert_eq!(longest[8], "99999 gaps, 400d 03h unobserved");
    for phrase in longest {
        assert!(
            phrase.chars().count() <= SHORT_SUMMARY_MAX_CHARS,
            "{phrase}"
        );
        assert!(!phrase.contains('…'), "{phrase}");
        assert!(!phrase.ends_with('.'), "{phrase}");
    }
}

#[test]
fn short_summary_shortens_the_node_and_never_the_gpu_index_or_the_numbers() {
    const LONG_NODE: &str = "gpu-node-0123.cluster.example.org";
    let lagging = |node: &str, name: &str, lag_pp: f64| {
        short_summary(ShortSummaryFacts::LaggingGpu { node, name, lag_pp })
    };

    // What fits is not touched.
    assert_eq!(
        lagging("haicn0302", "GPU 2", 31.0),
        "haicn0302 GPU 2 runs 31 pp below median"
    );

    // A long node name loses its middle; `GPU <index>` and the lag stay.
    let long_node = lagging(LONG_NODE, "GPU 2", 30.0);
    assert_eq!(long_node, "gpu-n….org GPU 2 runs 30 pp below median");
    assert_eq!(long_node.chars().count(), SHORT_SUMMARY_MAX_CHARS);
    let widest = lagging(LONG_NODE, "GPU 10", 100.0);
    assert_eq!(widest, "gpu-…org GPU 10 runs 100 pp below median");
    assert_eq!(widest.chars().count(), SHORT_SUMMARY_MAX_CHARS);

    // A device without a recorded index is named by its UUID, which is
    // too long to stay whole: the node keeps its name while the UUID
    // keeps a readable share.
    let long_device = lagging("haicn0302", "GPU-1356caa1-12", 30.0);
    assert_eq!(long_device, "haicn0302 GPU…12 runs 30 pp below median");
    assert_eq!(long_device.chars().count(), SHORT_SUMMARY_MAX_CHARS);

    // A long node and a full UUID are both shortened; the lag is intact.
    let both = lagging(LONG_NODE, "GPU-5d6f7a2e-1b3c-4d5e-8f90-123456789abc", 100.0);
    assert_eq!(both, "gpu-….org GP…bc runs 100 pp below median");
    assert_eq!(both.chars().count(), SHORT_SUMMARY_MAX_CHARS);

    // Without a recorded node only the device is named.
    assert_eq!(lagging("", "GPU 3", 15.0), "GPU 3 runs 15 pp below median");
    assert_eq!(device_on_node("", "GPU 3"), "GPU 3");
    assert_eq!(device_on_node("node-02", "GPU 2"), "node-02 GPU 2");

    assert_eq!(middle_ellipsis("abcdefghij", 10), "abcdefghij");
    assert_eq!(middle_ellipsis("abcdefghij", 6), "abc…ij");
    assert_eq!(middle_ellipsis("abcdefghij", 1), "…");
    assert_eq!(middle_ellipsis("abcdefghij", 0), "");
    assert_eq!(middle_ellipsis("knoten-äöü-07", 8), "knot…-07");
}

#[test]
fn every_detector_fills_its_short_summary_from_its_own_numbers() {
    // 12 idle ticks (60 s) before the GPUs start.
    let mut utils = steady(12, 1.0);
    utils.extend(steady(48, 90.0));
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    let startup = find(&findings, "startup_idle");
    assert_eq!(startup.short_summary, "GPUs idle for the first 1m");
    assert!(startup.needs_run_start());

    // A 30 s sawtooth between 30 % and 95 %.
    let utils: Vec<f64> = (0..72)
        .map(|i| if i % 6 < 4 { 95.0 } else { 30.0 })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    let dips = find(&findings, "periodic_dips");
    assert_eq!(dips.short_summary, "dips to 30% about every 30s");
    assert!(!dips.needs_run_start());

    // One device 36 pp below the median device.
    let devices = device_points(
        &[
            ("node01", "0", 92.0),
            ("node01", "1", 90.0),
            ("node02", "0", 91.0),
            ("node02", "1", 55.0),
        ],
        20,
    );
    let findings = analyze_telemetry_patterns(&series(&steady(20, 85.0)), &devices, DT, IDLE, &[]);
    let imbalance = find(&findings, "gpu_imbalance");
    assert_eq!(
        imbalance.short_summary,
        "node02 GPU 1 runs 36 pp below median"
    );
    assert!(!imbalance.needs_run_start());

    // Two GPUs trading places: no lagging mean, a wide spread every tick.
    let trading: Vec<DevicePoint> = (0..20)
        .flat_map(|i| {
            let (a, b) = if i % 2 == 0 {
                (90.0, 50.0)
            } else {
                (50.0, 90.0)
            };
            [("0", a), ("1", b)]
                .map(|(index, util_pct)| point((i * DT) as f64, "n", index, util_pct))
        })
        .collect();
    let findings = analyze_telemetry_patterns(&series(&steady(20, 70.0)), &trading, DT, IDLE, &[]);
    assert_eq!(
        find(&findings, "gpu_imbalance").short_summary,
        "GPUs over 20 pp apart in 100% of ticks"
    );

    // +50 MiB per 5 s tick.
    let ticks = with_vram(&steady(60, 90.0), |i| 20_000.0 + 50.0 * i as f64);
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let growth = find(&findings, "vram_growth");
    assert_eq!(growth.short_summary, "GPU memory +600 MiB/min");
    assert!(growth.needs_run_start());

    // Two gaps of 20 s and 45 s.
    let mut ticks = series(&steady(60, 90.0));
    for tick in &mut ticks[10..14] {
        tick.is_gap = true;
    }
    ticks.retain(|tick| !(200.0..=240.0).contains(&tick.rel_s));
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let gaps = find(&findings, "telemetry_gaps");
    assert_eq!(gaps.short_summary, "2 gaps, 1m 05s unobserved");
    assert!(!gaps.needs_run_start());

    for finding in &findings {
        assert!(
            finding.short_summary.chars().count() <= SHORT_SUMMARY_MAX_CHARS,
            "{}",
            finding.short_summary
        );
    }
}

#[test]
fn findings_are_ordered_by_severity_and_empty_input_is_quiet() {
    assert!(analyze_telemetry_patterns(&[], &[], DT, IDLE, &[]).is_empty());
    // 44 idle ticks with 2 gap ticks leave 210 s observed idle of 415 s (> 50% -> Critical).
    let mut utils = steady(44, 0.0);
    utils.extend((0..40).map(|i| if i % 6 < 4 { 95.0 } else { 30.0 }));
    let mut ticks = series(&utils);
    ticks[2].is_gap = true;
    ticks[3].is_gap = true;
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    assert_eq!(findings[0].id, "startup_idle");
    assert_eq!(findings[0].severity, PatternSeverity::Critical);
    let severities: Vec<PatternSeverity> = findings.iter().map(|f| f.severity).collect();
    let mut sorted = severities.clone();
    sorted.sort_by(|a, b| b.cmp(a));
    assert_eq!(severities, sorted);
}

#[test]
fn startup_idle_does_not_credit_unobserved_gaps_or_sampler_stalls() {
    // Two idle ticks (0 s, 5 s), then a 500 s sampler blackout, then busy
    // from 505 s through 600 s: only 10 s of idle was actually observed.
    let mut stalled = vec![tick(0, 1.0), tick(1, 1.0)];
    for step in (505..=600).step_by(DT as usize) {
        stalled.push(PatternTick {
            rel_s: step as f64,
            ..tick(0, 90.0)
        });
    }
    let findings = analyze_telemetry_patterns(&stalled, &[], DT, IDLE, &[]);
    assert!(
        !ids(&findings).contains(&"startup_idle"),
        "stall must not count as startup idle: {findings:?}"
    );

    // Explicit `is_gap` ticks before activation are also excluded.
    let mut gapped = series(&steady(60, 1.0));
    for item in &mut gapped[2..40] {
        item.is_gap = true;
    }
    for item in &mut gapped[40..] {
        item.gpu_util_pct = Some(90.0);
    }
    let findings = analyze_telemetry_patterns(&gapped, &[], DT, IDLE, &[]);
    assert!(
        !ids(&findings).contains(&"startup_idle"),
        "explicit gap ticks must not count as startup idle: {findings:?}"
    );
}

#[test]
fn periodic_dips_do_not_compress_gaps_and_stay_bounded_on_long_runs() {
    // Repeating 2-high / 2-low bursts separated by 60 s gaps: compressing
    // out the gaps would synthesize a fake 20 s sawtooth.
    let mut gapped = Vec::new();
    for burst in 0..8_u64 {
        let base = burst * 80;
        for (offset, util) in [(0, 95.0), (5, 95.0), (10, 25.0), (15, 25.0)] {
            gapped.push(PatternTick {
                rel_s: (base + offset) as f64,
                ..tick(0, util)
            });
        }
    }
    let findings = analyze_telemetry_patterns(&gapped, &[], DT, IDLE, &[]);
    assert!(
        !ids(&findings).contains(&"periodic_dips"),
        "gaps must not be compressed into fake periodicity: {findings:?}"
    );

    // A long run above `PERIODIC_MAX_POINTS` still resolves short periods
    // (30 s at 5 s interval) without aliasing or quadratic blow-up.
    let long_short_period: Vec<PatternTick> = (0..4_500_usize)
        .map(|i| tick(i, if i % 6 < 4 { 95.0 } else { 30.0 }))
        .collect();
    let findings = analyze_telemetry_patterns(&long_short_period, &[], DT, IDLE, &[]);
    let dips = find(&findings, "periodic_dips");
    assert_eq!(evidence(dips, "period"), "~30s");

    // A long run above `PERIODIC_MAX_POINTS` also resolves long periods
    // (900 s at 1 s interval) through the downsampled pass.
    let long_slow_period: Vec<PatternTick> = (0..4_500_usize)
        .map(|i| PatternTick {
            rel_s: i as f64,
            ..tick(0, if i % 900 < 600 { 95.0 } else { 30.0 })
        })
        .collect();
    let findings = analyze_telemetry_patterns(&long_slow_period, &[], 1, IDLE, &[]);
    let dips = find(&findings, "periodic_dips");
    assert_eq!(evidence(dips, "period"), "~15m");
}

#[test]
fn telemetry_gaps_detects_blackout_immediately_preceding_a_gap_tick() {
    // Observed at 0, 5, 10; missing 15..105; single `is_gap` tick at 110;
    // observed again at 115..150. The blackout [15, 115] must not be hidden.
    let mut ticks = vec![tick(0, 90.0), tick(1, 90.0), tick(2, 90.0)];
    ticks.push(PatternTick {
        rel_s: 110.0,
        is_gap: true,
        ..tick(0, 0.0)
    });
    for step in (115..=150).step_by(DT as usize) {
        ticks.push(PatternTick {
            rel_s: step as f64,
            ..tick(0, 90.0)
        });
    }
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    let gaps = find(&findings, "telemetry_gaps");
    assert_eq!(evidence(gaps, "gaps"), "1");
    assert_eq!(evidence(gaps, "total"), "1m 40s");
    assert_eq!(gaps.window_rel_s, Some((15.0, 115.0)));

    // Same when the blackout precedes a trailing `is_gap` tick at the end.
    let trailing = vec![
        tick(0, 90.0),
        tick(1, 90.0),
        PatternTick {
            rel_s: 105.0,
            is_gap: true,
            ..tick(0, 0.0)
        },
    ];
    let findings = analyze_telemetry_patterns(&trailing, &[], DT, IDLE, &[]);
    let gaps = find(&findings, "telemetry_gaps");
    assert_eq!(gaps.window_rel_s, Some((10.0, 110.0)));
}

#[test]
fn gpu_never_used_fires_and_ranks_first_for_idle_and_unused_gpu_runs() {
    // Mirror synth/idle-gpu: 30 min (1800 s), 0% util, 19.5 GiB (19968 MiB) VRAM held,
    // plus a telemetry gap to confirm GpuNeverUsed ranks #1 above telemetry findings.
    let mut idle_gpu_ticks: Vec<PatternTick> = (0..=360)
        .map(|i| PatternTick {
            rel_s: (i as u64 * DT) as f64,
            gpu_util_pct: Some(0.0),
            vram_used_mib: Some(19_968.0),
            vram_total_mib: Some(24_564.0),
            power_w: Some(45.0),
            power_limit_w: Some(450.0),
            is_gap: false,
            partial_coverage: false,
        })
        .collect();
    // Inject a 60 s telemetry gap in the middle so telemetry_gaps also fires.
    for t in &mut idle_gpu_ticks[100..112] {
        t.is_gap = true;
        t.gpu_util_pct = None;
    }
    let findings = analyze_telemetry_patterns(&idle_gpu_ticks, &[], DT, IDLE, &[]);
    assert_eq!(findings[0].id, "gpu_never_used", "{findings:?}");
    assert_eq!(findings[0].severity, PatternSeverity::Critical);
    assert!(
        findings[0].summary.contains("The GPU did no work: 0% busy")
            && findings[0]
                .summary
                .contains("while holding 19.5 GiB of memory")
            && findings[0].summary.contains("torch.cuda.is_available()")
            && findings[0].summary.contains("drop `gpus:`"),
        "{}",
        findings[0].summary
    );
    assert!(findings[0].short_summary.chars().count() <= SHORT_SUMMARY_MAX_CHARS);
    assert!(
        findings.iter().any(|f| f.id == "telemetry_gaps"),
        "telemetry_gaps should still be reported below gpu_never_used: {findings:?}"
    );

    // Mirror synth/unused-gpu: 30 min, 0% util, 1 MiB VRAM.
    let unused_gpu_ticks: Vec<PatternTick> = (0..=360)
        .map(|i| PatternTick {
            rel_s: (i as u64 * DT) as f64,
            gpu_util_pct: Some(0.0),
            vram_used_mib: Some(1.0),
            vram_total_mib: Some(24_564.0),
            power_w: Some(25.0),
            power_limit_w: Some(450.0),
            is_gap: false,
            partial_coverage: false,
        })
        .collect();
    let findings = analyze_telemetry_patterns(&unused_gpu_ticks, &[], DT, IDLE, &[]);
    assert_eq!(findings[0].id, "gpu_never_used", "{findings:?}");
    assert_eq!(findings[0].severity, PatternSeverity::Critical);
    assert!(
        findings[0]
            .summary
            .contains("The GPU did no work: 0% busy for the whole 30m")
            && findings[0].summary.contains("1 MiB"),
        "{}",
        findings[0].summary
    );

    // CPU-only run (no observed GPU samples) must NEVER trigger gpu_never_used.
    let cpu_only: Vec<PatternTick> = (0..=60)
        .map(|i| PatternTick {
            rel_s: (i as u64 * DT) as f64,
            gpu_util_pct: None,
            vram_used_mib: None,
            vram_total_mib: None,
            power_w: None,
            power_limit_w: None,
            is_gap: false,
            partial_coverage: false,
        })
        .collect();
    assert!(analyze_telemetry_patterns(&cpu_only, &[], DT, IDLE, &[]).is_empty());
}

#[test]
fn gpu_mostly_idle_fires_on_intermittent_waste_and_ranks_above_telemetry_gaps() {
    // 10 min run (120 ticks at 5s): intermittent short busy bursts (20% busy, 80% idle)
    // plus a 60 s telemetry gap.
    let mut ticks: Vec<PatternTick> = (0..=120)
        .map(|i| {
            let busy = (i % 15) < 3;
            tick(i, if busy { 85.0 } else { 0.0 })
        })
        .collect();
    for t in &mut ticks[50..62] {
        t.is_gap = true;
        t.gpu_util_pct = None;
    }
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    assert_eq!(findings[0].id, "gpu_mostly_idle", "{findings:?}");
    assert_eq!(findings[0].severity, PatternSeverity::Critical);
    assert!(findings[0].short_summary.chars().count() <= SHORT_SUMMARY_MAX_CHARS);
    assert!(findings.iter().any(|f| f.id == "telemetry_gaps"));
}

#[test]
fn unused_gpus_on_four_gpu_run_names_busy_and_idle_devices_plainly() {
    // Mirror synth/uneven-4gpu: GPU 0 at 97%, GPUs 1-3 at 0%.
    let devices = device_points(
        &[
            ("node-01", "0", 97.0),
            ("node-01", "1", 0.0),
            ("node-01", "2", 0.0),
            ("node-01", "3", 0.0),
        ],
        40,
    );
    let findings = analyze_telemetry_patterns(&series(&steady(40, 24.25)), &devices, DT, IDLE, &[]);
    assert_eq!(findings[0].id, "gpu_unused_devices", "{findings:?}");
    assert_eq!(findings[0].severity, PatternSeverity::Critical);
    assert!(
        !ids(&findings).contains(&"gpu_imbalance"),
        "unused-GPUs finding replaces generic gpu_imbalance: {findings:?}"
    );
    let summary = &findings[0].summary;
    assert!(
        summary.contains("3 of 4 GPUs did no work (GPU 1-3 at 0%); only GPU 0 was busy (97%).")
            && summary.contains("request `gpus: 1`")
            && summary.contains("torchrun"),
        "{summary}"
    );
    for jargon in ["median mean", "ticks", " pp"] {
        assert!(
            !summary.contains(jargon),
            "unexpected jargon '{jargon}' in summary: {summary}"
        );
    }
    assert_eq!(findings[0].short_summary, "3 of 4 GPUs did no work");
}

#[test]
fn gpu_idle_at_end_and_gpu_seconds_ranking_outrank_short_startup_idle() {
    // Mirror job 194: 10 s startup idle (ticks 0..2), busy 10..30 s, gap 35..60 s,
    // then 0% idle from 65..100 s (35 s) holding 594 MiB VRAM.
    let mut ticks = Vec::new();
    for step in (0..=100).step_by(5) {
        let (util, vram, is_gap) = if step < 10 {
            (Some(0.0), Some(1.0), false)
        } else if step <= 30 {
            (Some(100.0), Some(1200.0), false)
        } else if step <= 60 {
            (None, None, true)
        } else {
            (Some(0.0), Some(594.0), false)
        };
        ticks.push(PatternTick {
            rel_s: step as f64,
            gpu_util_pct: util,
            vram_used_mib: vram,
            vram_total_mib: Some(24_564.0),
            power_w: Some(40.0),
            power_limit_w: Some(450.0),
            is_gap,
            partial_coverage: false,
        });
    }
    let findings = analyze_telemetry_patterns(&ticks, &[], DT, IDLE, &[]);
    assert_eq!(findings[0].id, "gpu_idle_at_end", "{findings:?}");
    assert_eq!(findings[0].severity, PatternSeverity::Warn);
    assert!(
        findings[0]
            .summary
            .contains("The GPU sat idle for the last 35s of the job")
            && findings[0].summary.contains("594 MiB"),
        "{}",
        findings[0].summary
    );
    // 10 s startup is below the 60 GPU-s warning floor, so it is demoted to Info
    // and never ranks above end-of-run idle or telemetry gaps.
    let startup = find(&findings, "startup_idle");
    assert_eq!(startup.severity, PatternSeverity::Info);
    assert_eq!(findings[1].id, "telemetry_gaps");
    assert_eq!(findings[2].id, "startup_idle");

    // When both startup_idle and gpu_idle_at_end exceed 60 GPU-s (both Warn),
    // the one losing more GPU-seconds ranks first.
    let mut utils = steady(13, 0.0); // 65 s startup idle
    utils.extend(steady(67, 90.0)); // 335 s busy
    utils.extend(steady(41, 0.0)); // 200 s idle at end
    let findings = analyze_telemetry_patterns(&series(&utils), &[], DT, IDLE, &[]);
    assert_eq!(findings[0].id, "gpu_idle_at_end", "{findings:?}");
    assert_eq!(findings[1].id, "startup_idle", "{findings:?}");
}

#[test]
fn single_gpu_bound_multi_gpu_run_below_fleet_mean_threshold_reports_unused_devices_not_never_used()
{
    // 8 GPUs where GPU 0 runs at 30% and GPUs 1..7 stay at 0%: fleet mean is
    // 3.75% (<= 5% idle threshold), yet GPU 0 is clearly busy. Must NOT emit
    // `gpu_never_used` and must instead fall through to `gpu_unused_devices`.
    let mut ticks = Vec::new();
    let mut devices = Vec::new();
    for step in 0..=40 {
        let rel_s = (step * 5) as f64;
        ticks.push(PatternTick {
            rel_s,
            gpu_util_pct: Some(3.75),
            vram_used_mib: Some(4096.0),
            vram_total_mib: Some(81_920.0),
            power_w: Some(150.0),
            power_limit_w: Some(400.0),
            is_gap: false,
            partial_coverage: false,
        });
        for gpu_idx in 0..8u64 {
            devices.push(DevicePoint {
                rel_s,
                node: "node-01".to_string(),
                device: format!("GPU-{gpu_idx}"),
                name: format!("GPU {gpu_idx}"),
                index: Some(gpu_idx),
                util_pct: if gpu_idx == 0 { 30.0 } else { 0.0 },
            });
        }
    }
    let findings = analyze_telemetry_patterns(&ticks, &devices, DT, IDLE, &[]);
    assert!(
        !findings.iter().any(|f| f.id == "gpu_never_used"),
        "active single-GPU-bound multi-GPU run must not trigger gpu_never_used: {findings:?}"
    );
    let unused = find(&findings, "gpu_unused_devices");
    assert_eq!(unused.severity, PatternSeverity::Critical);
    assert!(
        unused.summary.contains("7 of 8 GPUs did no work"),
        "{}",
        unused.summary
    );
}
